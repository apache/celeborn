/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.celeborn.service.deploy.worker

import java.io.File
import java.lang.management.ManagementFactory
import java.lang.reflect.InvocationTargetException
import java.nio.file.{Files, Paths}
import java.util
import java.util.{HashSet => JHashSet}
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import scala.collection.JavaConverters._
import scala.concurrent.Future
import scala.reflect.ClassTag

import org.junit.Assert
import org.mockito.{ArgumentCaptor, ArgumentMatchers, MockedConstruction, Mockito}
import org.mockito.MockedConstruction.MockInitializer
import org.mockito.Mockito.mockConstruction
import org.mockito.MockitoSugar._
import org.mockito.invocation.InvocationOnMock
import org.mockito.stubbing.Answer
import org.scalatest.BeforeAndAfterEach
import org.scalatest.concurrent.Eventually
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.time.{Seconds, Span}

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.client.MasterClient
import org.apache.celeborn.common.decommission.DecommissionSignalChecker
import org.apache.celeborn.common.exception.CelebornException
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.meta.{ReduceFileMeta, WorkerInfo}
import org.apache.celeborn.common.protocol._
import org.apache.celeborn.common.protocol.message.ControlMessages.{CheckForApplicationTimeOut, CommitFilesResponse, HeartbeatFromWorker, HeartbeatFromWorkerResponse, OneWayMessageResponse, ReportWorkerDecommission, ReportWorkerUnavailable}
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.quota.ResourceConsumption
import org.apache.celeborn.common.rpc.{RpcAddress, RpcCallContext, RpcEndpointRef, RpcEnv, RpcTimeout}
import org.apache.celeborn.common.util.{CelebornExitKind, JavaUtils, ShutdownHookManager, ShutdownHookTestUtils, ThreadUtils, Utils}
import org.apache.celeborn.service.deploy.MiniClusterFeature
import org.apache.celeborn.service.deploy.worker.decommission.{AlwaysDecommissionSignalChecker, CountingDecommissionSignalChecker, DecommissionSignalMonitor, NotADecommissionSignalChecker, PolledDecommissionSignalChecker}
import org.apache.celeborn.service.deploy.worker.storage.{LocalFileReservation, PartitionDataWriter, StorageManager}

class WorkerSuite extends AnyFunSuite with BeforeAndAfterEach with MiniClusterFeature {
  private var worker: Worker = _
  private val conf = new CelebornConf()
  private val workerArgs = new WorkerArguments(Array(), conf)

  override def beforeEach(): Unit = {
    assert(null == worker)
    conf.set(s"${CelebornConf.WORKER_DISK_MONITOR_CHECKLIST.key}", "readwrite")
  }

  override def afterEach(): Unit = {
    if (null != worker) {
      worker.rpcEnv.shutdown()
      worker.stop(CelebornExitKind.EXIT_IMMEDIATELY)
      worker = null
    }
  }

  test("application timeout sends only safe cleanup targets across rolling upgrades") {
    val (master, workers) = setupMiniClusterWithRandomPorts(workerNum = 1)
    try {
      val currentWorker = workers.head
      val storage = currentWorker.storageManager
      val user = UserIdentifier("tenant", "user")
      val waitForCleanup = Eventually.timeout(Span(15, Seconds))
      val workingDir = Files.createDirectories(storage.healthyLocalWorkingDirs().head.toPath)
      def pendingFile(key: String): java.nio.file.Path = {
        val (appId, shuffleId) = Utils.splitShuffleKey(key)
        val file = workingDir.resolve(util.UUID.randomUUID().toString)
        val info = new LocalFileReservation(
          user,
          false,
          new ReduceFileMeta(conf.shuffleChunkSize),
          file.toString,
          storage.localDisksSnapshot().find(_.dirs.contains(workingDir.toFile)).get,
          workingDir.toFile,
          storage.localFileLocks.shuffle(workingDir.toFile, appId, shuffleId))
        storage.keepUndeletedDiscardedFile(StorageManager.DiscardedFile(key, info))
        file
      }

      val legacyId = "legacy:batch"
      val validId = "valid-app"
      val legacyKey = Utils.makeShuffleKey(legacyId, 1)
      val validKey = Utils.makeShuffleKey(validId, 1)
      val legacyFile = pendingFile(legacyKey)
      val validFile = pendingFile(validKey)
      Seq(legacyId, validId).foreach { id =>
        master.statusSystem.registeredAppAndShuffles.put(
          id,
          new JHashSet[Integer](util.Collections.singleton(Int.box(1))))
        master.statusSystem.appHeartbeatTime.put(id, System.currentTimeMillis())
      }
      val info = currentWorker.workerInfo
      val heartbeat = HeartbeatFromWorker(
        info.host,
        info.rpcPort,
        info.pushPort,
        info.fetchPort,
        info.replicatePort,
        Seq.empty,
        util.Collections.emptyMap[UserIdentifier, ResourceConsumption](),
        Set(legacyKey, validKey).asJava,
        highWorkload = false,
        workerStatus = currentWorker.workerStatusManager.currentWorkerStatus)
      assert(master.self.askSync[HeartbeatFromWorkerResponse](heartbeat).expiredShuffleKeys.isEmpty)
      Seq(legacyId, validId).foreach(id => master.statusSystem.appHeartbeatTime.put(id, 0L))
      master.self.send(CheckForApplicationTimeOut)
      Eventually.eventually(waitForCleanup) {
        assert(!master.statusSystem.registeredAppAndShuffles.containsKey(legacyId))
        assert(!master.statusSystem.registeredAppAndShuffles.containsKey(validId))
      }
      val reply = master.self.askSync[HeartbeatFromWorkerResponse](heartbeat)
      assert(reply.expiredShuffleKeys.asScala == Set(validKey))
      currentWorker.handleHeartbeatResponse(reply)
      Eventually.eventually(waitForCleanup) { assert(!Files.exists(validFile)) }
      assert(Files.exists(legacyFile))

      // An older Master can include both identifiers in the same reply.
      val nextFile = pendingFile(validKey)
      val mixed = new JHashSet[String](Set(legacyKey, validKey).asJava)
      currentWorker.handleHeartbeatResponse(HeartbeatFromWorkerResponse(mixed, registered = true))
      Eventually.eventually(waitForCleanup) { assert(!Files.exists(nextFile)) }
      // Local shutdown can also call storage cleanup without a Master reply.
      storage.cleanupExpiredShuffleKey(mixed, cleanDB = false)
      assert(Files.exists(legacyFile))
      val pendingValid = pendingFile(validKey)
      storage.cleanupExpiredAppDirs(0L)
      assert(Files.exists(legacyFile))
      assert(!Files.exists(pendingValid))
    } finally {
      shutdownMiniCluster()
    }
  }

  test("clean up") {
    val tmpFile =
      Files.createTempDirectory(Paths.get("/tmp"), "celeborn" + System.currentTimeMillis())
    conf.set(CelebornConf.WORKER_STORAGE_DIRS.key, tmpFile.toString)
    worker = new Worker(conf, workerArgs)

    val pl1 = new PartitionLocation(0, 0, "12", 0, 0, 0, 0, PartitionLocation.Mode.PRIMARY)
    val pl2 = new PartitionLocation(1, 0, "12", 0, 0, 0, 0, PartitionLocation.Mode.REPLICA)

    worker.storageManager.createPartitionDataWriter(
      "1",
      1,
      pl1,
      100000,
      PartitionSplitMode.SOFT,
      PartitionType.REDUCE,
      true,
      new UserIdentifier("1", "2"))
    worker.storageManager.createPartitionDataWriter(
      "2",
      2,
      pl2,
      100000,
      PartitionSplitMode.SOFT,
      PartitionType.REDUCE,
      true,
      new UserIdentifier("1", "2"))

    Assert.assertEquals(1, worker.storageManager.workingDirWriters.values().size())
    val expiredShuffleKeys = new JHashSet[String]()
    val shuffleKey1 = "1-1"
    val shuffleKey2 = "2-2"
    expiredShuffleKeys.add(shuffleKey1)
    expiredShuffleKeys.add(shuffleKey2)
    worker.cleanup(
      expiredShuffleKeys,
      ThreadUtils.newDaemonCachedThreadPool(
        "worker-clean-expired-shuffle-keys",
        conf.workerCleanThreads))
    Thread.sleep(3000)
    worker.storageManager.workingDirWriters.values().asScala.map(t => assert(t.size() == 0))
  }

  test("flush filewriters") {
    conf.set(CelebornConf.WORKER_STORAGE_DIRS.key, "/tmp")
    worker = new Worker(conf, workerArgs)
    val dir = new File("/tmp")
    val allWriters = new util.HashSet[PartitionDataWriter]()
    val map = JavaUtils.newConcurrentHashMap[String, PartitionDataWriter]()
    worker.storageManager.workingDirWriters.put(dir, map)
    worker.storageManager.workingDirWriters.asScala.foreach { case (_, writers) =>
      writers.synchronized {
        // Filter out FileWriter that already has IOException to avoid printing too many error logs
        allWriters.addAll(writers.values().asScala.filter(_.getException == null).asJavaCollection)
      }
    }
    Assert.assertEquals(0, allWriters.size())

    val fileWriter = mock[PartitionDataWriter]
    when(fileWriter.getException).thenReturn(null)
    map.put("1", fileWriter)
    worker.storageManager.workingDirWriters.asScala.foreach { case (_, writers) =>
      writers.synchronized {
        // Filter out FileWriter that already has IOException to avoid printing too many error logs
        allWriters.addAll(writers.values().asScala.filter(_.getException == null).asJavaCollection)
      }
    }
    Assert.assertEquals(1, allWriters.size())
  }

  test("remove expired unavailable peers") {
    conf.set(CelebornConf.WORKER_STORAGE_DIRS.key, "/tmp")
    conf.set(CelebornConf.WORKER_REPLICATE_FAST_FAIL_DURATION.key, "100ms")
    worker = new Worker(conf, workerArgs)
    val expiredPeer =
      new WorkerInfo("expired", 1, 2, 3, 4, -1, new util.HashMap(), null)
    val activePeer =
      new WorkerInfo("active", 5, 6, 7, 8, -1, new util.HashMap(), null)
    val currentTime = System.currentTimeMillis()
    worker.unavailablePeers.put(expiredPeer, currentTime - 101)
    worker.unavailablePeers.put(activePeer, currentTime)

    worker.removeExpiredUnavailablePeers(currentTime)

    assert(!worker.unavailablePeers.containsKey(expiredPeer))
    assert(worker.unavailablePeers.containsKey(activePeer))

    worker.removeExpiredUnavailablePeers(currentTime + 101)

    assert(worker.unavailablePeers.isEmpty)
  }

  test("handle top resource consumption") {
    conf.set(CelebornConf.WORKER_STORAGE_DIRS.key, "/tmp")
    conf.set(CelebornConf.METRICS_WORKER_APP_TOP_RESOURCE_CONSUMPTION_COUNT, 5)
    worker = new Worker(conf, workerArgs)
    val userIdentifier = new UserIdentifier("default", "celeborn")
    worker.handleTopAppResourceConsumption(Map(userIdentifier -> ResourceConsumption(
      1024,
      1,
      0,
      0,
      Map("app1" -> ResourceConsumption(1024, 1, 0, 0)).asJava)).asJava)
    assert(worker.resourceConsumptionSource.gauges().size == 2)
    worker.handleTopAppResourceConsumption(Map(userIdentifier -> ResourceConsumption(
      1024,
      1,
      0,
      0,
      Map("app2" -> ResourceConsumption(1024, 1, 0, 0)).asJava)).asJava)
    assert(worker.resourceConsumptionSource.gauges().size == 2)
    worker.handleTopAppResourceConsumption(Map.empty[UserIdentifier, ResourceConsumption].asJava)
    assert(worker.resourceConsumptionSource.gauges().size == 0)
  }

  test("only gauge hdfs metrics if HDFS storage enabled") {
    conf.set(CelebornConf.WORKER_STORAGE_DIRS.key, "/tmp")
    conf.set(CelebornConf.ACTIVE_STORAGE_TYPES.key, "HDD,HDFS")
    conf.set(CelebornConf.HDFS_DIR.key, "hdfs://localhost:9000/test")

    worker = new Worker(conf, workerArgs)
    val userIdentifier = new UserIdentifier("default", "celeborn")
    worker.handleTopAppResourceConsumption(Map(userIdentifier -> ResourceConsumption(
      1024,
      1,
      0,
      0,
      Map("app1" -> ResourceConsumption(1024, 1, 0, 0)).asJava)).asJava)
    assert(worker.resourceConsumptionSource.gauges().size == 4)
  }

  test("test checkCommitTimeout in controller") {
    conf.set(CelebornConf.WORKER_STORAGE_DIRS.key, "/tmp")
    conf.set(CelebornConf.WORKER_SHUFFLE_COMMIT_TIMEOUT.key, "1000")
    worker = new Worker(conf, workerArgs)
    val controller = worker.controller
    controller.init(worker)
    val shuffleCommitInfos = controller.shuffleCommitInfos
    val shuffleCommitTime = controller.shuffleCommitTime
    ThreadUtils.shutdown(worker.controller.commitFinishedChecker)
    shuffleCommitInfos.clear()
    shuffleCommitTime.clear()

    val shuffleKey = "1"
    val context = mock[RpcCallContext]
    shuffleCommitInfos.putIfAbsent(
      shuffleKey,
      JavaUtils.newConcurrentHashMap[Long, CommitInfo]())
    val epochCommitMap = shuffleCommitInfos.get(shuffleKey)
    val primaryIds = List("0", "1", "2", "3")
    val replicaIds = List("4", "5", "6", "7")
    val epoch0: Long = 0
    val epoch1: Long = 1
    val epoch2: Long = 2
    val epoch3: Long = 3
    val startWaitTime = System.currentTimeMillis()

    // update an INPROCESS commitInfo
    val response0 = CommitFilesResponse(
      null,
      List.empty.asJava,
      List.empty.asJava,
      primaryIds.asJava,
      replicaIds.asJava)
    epochCommitMap.putIfAbsent(epoch0, new CommitInfo(response0, CommitInfo.COMMIT_INPROCESS))

    val commitInfo0 = epochCommitMap.get(epoch0)
    commitInfo0.synchronized {
      shuffleCommitTime.putIfAbsent(
        shuffleKey,
        JavaUtils.newConcurrentHashMap[Long, (Long, RpcCallContext)]())
      val epochWaitTimeMap = shuffleCommitTime.get(shuffleKey)
      epochWaitTimeMap.put(epoch0, (startWaitTime, context))
    }

    assert(shuffleCommitTime.get(shuffleKey).get(epoch0)._1 == startWaitTime)
    assert(epochCommitMap.get(epoch0).status == CommitInfo.COMMIT_INPROCESS)

    // update an INPROCESS commitInfo
    val response1 = CommitFilesResponse(
      null,
      List.empty.asJava,
      List.empty.asJava,
      primaryIds.asJava,
      replicaIds.asJava)
    epochCommitMap.putIfAbsent(epoch1, new CommitInfo(response1, CommitInfo.COMMIT_INPROCESS))

    val commitInfo1 = epochCommitMap.get(epoch1)
    commitInfo1.synchronized {
      shuffleCommitTime.putIfAbsent(
        shuffleKey,
        JavaUtils.newConcurrentHashMap[Long, (Long, RpcCallContext)]())
      val epochWaitTimeMap = shuffleCommitTime.get(shuffleKey)
      epochWaitTimeMap.put(epoch1, (startWaitTime, context))
    }

    assert(shuffleCommitTime.get(shuffleKey).get(epoch1)._1 == startWaitTime)
    assert(epochCommitMap.get(epoch1).status == CommitInfo.COMMIT_INPROCESS)

    // update an FINISHED commitInfo
    val response2 = CommitFilesResponse(
      StatusCode.SUCCESS,
      primaryIds.asJava,
      replicaIds.asJava,
      List.empty.asJava,
      List.empty.asJava)
    epochCommitMap.put(epoch2, new CommitInfo(response2, CommitInfo.COMMIT_FINISHED))

    val commitInfo2 = epochCommitMap.get(epoch2)
    commitInfo2.synchronized {
      shuffleCommitTime.putIfAbsent(
        shuffleKey,
        JavaUtils.newConcurrentHashMap[Long, (Long, RpcCallContext)]())
      val epochWaitTimeMap = shuffleCommitTime.get(shuffleKey)
      // epoch2 is already timeout
      epochWaitTimeMap.put(epoch2, (startWaitTime, context))
    }

    assert(shuffleCommitTime.get(shuffleKey).get(epoch2)._1 == startWaitTime)
    assert(epochCommitMap.get(epoch2).status == CommitInfo.COMMIT_FINISHED)

    // add a new shuffleKey2 to shuffleCommitTime but not to shuffleCommitInfos
    val shuffleKey2 = "2"
    shuffleCommitTime.putIfAbsent(
      shuffleKey2,
      JavaUtils.newConcurrentHashMap[Long, (Long, RpcCallContext)]())
    shuffleCommitTime.get(shuffleKey2).put(epoch0, (startWaitTime, context))
    assert(shuffleCommitTime.containsKey(shuffleKey2))
    assert(!shuffleCommitInfos.containsKey(shuffleKey2))

    // add an epoch to shuffleCommitTime but not to shuffleCommitInfos
    shuffleCommitTime.get(shuffleKey).put(epoch3, (startWaitTime, context))
    assert(shuffleCommitTime.get(shuffleKey).get(epoch3)._1 == startWaitTime)
    assert(!shuffleCommitInfos.get(shuffleKey).containsKey(epoch3))

    // update status of epoch1 to FINISHED
    epochCommitMap.get(epoch1).status = CommitInfo.COMMIT_FINISHED
    assert(epochCommitMap.get(epoch1).status == CommitInfo.COMMIT_FINISHED)

    // first timeout check
    controller.checkCommitTimeout(shuffleCommitTime)
    assert(epochCommitMap.get(epoch0).status == CommitInfo.COMMIT_INPROCESS)

    // shuffleCommitTime will be removed when shuffleCommitInfos contains no shuffleKey
    assert(!shuffleCommitTime.containsKey(shuffleKey2))
    assert(!shuffleCommitInfos.containsKey(shuffleKey2))

    // epoch will be removed when shuffleCommitInfos contains no epoch
    assert(!shuffleCommitTime.get(shuffleKey).containsKey(epoch3))

    // FINISHED status of epoch1 will be removed from shuffleCommitTime
    assert(shuffleCommitTime.get(shuffleKey).get(epoch1) == null)

    // timeout after 1000 ms
    Thread.sleep(2000)
    controller.checkCommitTimeout(shuffleCommitTime)

    // remove epoch0 in shuffleCommitTime when timeout
    assert(shuffleCommitTime.get(shuffleKey).get(epoch0) == null)
    assert(epochCommitMap.get(epoch0).status == CommitInfo.COMMIT_FINISHED)
    assert(epochCommitMap.get(epoch0).response.status == StatusCode.COMMIT_FILE_EXCEPTION)

    // timeout but SUCCESS epoch2 can reply
    assert(shuffleCommitTime.get(shuffleKey).get(epoch2) == null)
    assert(epochCommitMap.get(epoch2).response.status == StatusCode.SUCCESS)
  }

  test("CELEBORN-2447: heartbeat reporting not-registered clears the master-view flag " +
    "before re-registering") {
    conf.set(CelebornConf.WORKER_STORAGE_DIRS.key, "/tmp")
    // Recorded at the moment the re-registration RPC is issued, so the test asserts the
    // ordering of the flag clear rather than only its final value.
    val flagWhenReRegistering = new AtomicBoolean(true)
    val mockInitializer = {
      // Old syntax needed for scala 2.11
      new MockInitializer[MasterClient] {
        override def prepare(instance: MasterClient, context: MockedConstruction.Context): Unit = {
          val answer = new Answer[PbRegisterWorkerResponse] {
            override def answer(invocation: InvocationOnMock): PbRegisterWorkerResponse = {
              flagWhenReRegistering.set(worker.registeredInMasterView.get())
              PbRegisterWorkerResponse.newBuilder().setSuccess(true).build()
            }
          }
          Mockito.doAnswer(answer)
            .when(instance)
            .askSync(
              ArgumentMatchers.any(classOf[PbRegisterWorker]),
              ArgumentMatchers.eq(classOf[PbRegisterWorkerResponse]))
        }
      }
    }
    val mockedMasterClient = mockConstruction(classOf[MasterClient], mockInitializer)
    try {
      worker = new Worker(conf, workerArgs)
      worker.registered.set(true)
      assert(worker.registeredInMasterView.get())

      // WorkerEventType.None keeps doTransition a no-op; other events spawn an exit thread.
      worker.handleHeartbeatResponse(
        HeartbeatFromWorkerResponse(new JHashSet[String](), registered = false))

      assert(!flagWhenReRegistering.get(), "master-view flag must be cleared before re-registering")
      // `registered` gates RPC serving and must survive the re-registration.
      assert(worker.registered.get())
      // Re-registration succeeded, so readiness is restored.
      assert(worker.registeredInMasterView.get())
    } finally {
      mockedMasterClient.close()
    }
  }

  test("CELEBORN-2257: Properly reports remote disks on worker registration") {
    val mockInitializer = {
      // Old syntax needed for scala 2.11
      new MockInitializer[MasterClient] {
        override def prepare(instance: MasterClient, context: MockedConstruction.Context): Unit = {
          doReturn(PbRegisterWorkerResponse
            .newBuilder()
            .setSuccess(true)
            .build())
            .when(instance)
            .askSync(
              ArgumentMatchers.any(classOf[PbRegisterWorker]),
              ArgumentMatchers.eq(classOf[PbRegisterWorkerResponse]))
        }
      }
    }
    val mockedMasterClient = mockConstruction(classOf[MasterClient], mockInitializer)
    val argCaptor = ArgumentCaptor.forClass(classOf[PbRegisterWorker])
    val workerConf: Map[String, String] = Map(
      CelebornConf.ACTIVE_STORAGE_TYPES.key -> "HDFS",
      CelebornConf.HDFS_DIR.key -> "file:///")
    setupMiniClusterWithRandomPorts(workerNum = 1, workerConf = workerConf);

    try {
      val createdMocks = mockedMasterClient.constructed();
      assert(createdMocks.size() == 1)
      verify(createdMocks.get(0), timeout(5000).atLeast(1))
        .askSync(argCaptor.capture(), ArgumentMatchers.eq(classOf[PbRegisterWorkerResponse]))
      val registrationMessage = argCaptor.getValue;

      Assert.assertEquals(2, registrationMessage.getDisksCount)
      val maybeS3DiskInfo = registrationMessage
        .getDisksList.asScala
        .find(diskInfo => diskInfo.getStorageType == StorageInfo.Type.HDFS.getValue)
      assert(maybeS3DiskInfo.nonEmpty)
    } catch {
      case e: Throwable => throw e;
    } finally {
      shutdownMiniCluster()
      mockedMasterClient.close()
    }
  }

  test("worker initialization starts polling the decommission signal checker") {
    val mockInitializer = new MockInitializer[MasterClient] {
      override def prepare(instance: MasterClient, context: MockedConstruction.Context): Unit = {
        doReturn(PbRegisterWorkerResponse.newBuilder().setSuccess(true).build())
          .when(instance)
          .askSync(
            ArgumentMatchers.any(classOf[PbRegisterWorker]),
            ArgumentMatchers.eq(classOf[PbRegisterWorkerResponse]))
      }
    }
    val mockedMasterClient = mockConstruction(classOf[MasterClient], mockInitializer)
    try {
      val (_, workers) = setupMiniClusterWithRandomPorts(
        workerConf = Map(
          CelebornConf.WORKER_DECOMMISSION_SIGNAL_CHECKER.key ->
            classOf[PolledDecommissionSignalChecker].getName,
          CelebornConf.WORKER_DECOMMISSION_SIGNAL_CHECK_INTERVAL.key -> "100ms"),
        workerNum = 1)
      val checker = workers.head.decommissionSignalMonitor.checker
        .asInstanceOf[PolledDecommissionSignalChecker]
      assert(checker.polled.await(30, TimeUnit.SECONDS), "initialize() never started the monitor")
    } finally {
      shutdownMiniCluster()
      mockedMasterClient.close()
    }
  }

  test("worker fails fast on an invalid decommission signal checker") {
    val key = CelebornConf.WORKER_DECOMMISSION_SIGNAL_CHECKER.key
    val tmpFile =
      Files.createTempDirectory(Paths.get("/tmp"), "celeborn" + System.currentTimeMillis())
    conf.set(CelebornConf.WORKER_STORAGE_DIRS.key, tmpFile.toString)
    try {
      worker = new Worker(conf, workerArgs)
      Seq("does.not.Exist", classOf[NotADecommissionSignalChecker].getName).foreach {
        className =>
          conf.set(key, className)
          // initialize() creates the monitor first, so this fails startup before registration.
          val e = intercept[CelebornException](worker.initialize())
          assert(e.getMessage.contains(key))
          assert(e.getMessage.contains(className))
      }
    } finally {
      conf.unset(key)
    }
  }

  test("an invalid signal check interval fails before the checker is constructed") {
    val key = CelebornConf.WORKER_DECOMMISSION_SIGNAL_CHECKER.key
    val intervalKey = CelebornConf.WORKER_DECOMMISSION_SIGNAL_CHECK_INTERVAL.key
    val tmpFile =
      Files.createTempDirectory(Paths.get("/tmp"), "celeborn" + System.currentTimeMillis())
    conf.set(CelebornConf.WORKER_STORAGE_DIRS.key, tmpFile.toString)
    try {
      worker = new Worker(conf, workerArgs)
      conf.set(key, classOf[CountingDecommissionSignalChecker].getName)
      conf.set(intervalKey, "0ms")
      CountingDecommissionSignalChecker.constructed.set(0)
      val e = intercept[IllegalArgumentException](worker.createDecommissionSignalMonitor())
      assert(e.getMessage.contains(intervalKey))
      assert(CountingDecommissionSignalChecker.constructed.get == 0)
      assert(worker.decommissionSignalMonitor == null)
    } finally {
      conf.unset(key)
      conf.unset(intervalKey)
    }
  }

  // Records which exit report each master call carried. Unless `realShutdownHooks` is set, keeps
  // the decommission timeout off the JVM-wide shutdown hooks.
  private def withExitReports(
      body: ConcurrentLinkedQueue[String] => Unit,
      realShutdownHooks: Boolean = false,
      onDecommissionReport: () => Unit = () => ()): Unit = {
    val reports = new ConcurrentLinkedQueue[String]()
    val record = new Answer[AnyRef] {
      override def answer(invocation: InvocationOnMock): AnyRef = {
        val message = invocation.getArgument[AnyRef](0)
        reports.add(message.getClass.getSimpleName)
        if (message.isInstanceOf[ReportWorkerDecommission]) {
          onDecommissionReport()
        }
        null
      }
    }
    val mockInitializer = new MockInitializer[MasterClient] {
      override def prepare(instance: MasterClient, context: MockedConstruction.Context): Unit = {
        Mockito.doAnswer(record).when(instance).askSync(
          ArgumentMatchers.any(classOf[ReportWorkerDecommission]),
          ArgumentMatchers.anyString(),
          ArgumentMatchers.any[Class[AnyRef]]())
        Mockito.doAnswer(record).when(instance).askSync(
          ArgumentMatchers.any(classOf[PbWorkerLost]),
          ArgumentMatchers.any[Class[AnyRef]]())
      }
    }
    val mockedMasterClient = mockConstruction(classOf[MasterClient], mockInitializer)
    val mockedHooks =
      if (realShutdownHooks) None else Some(Mockito.mockStatic(classOf[ShutdownHookManager]))
    try {
      mockedHooks.foreach(_.when[ShutdownHookManager](() => ShutdownHookManager.get())
        .thenReturn(mock[ShutdownHookManager]))
      val tmpFile =
        Files.createTempDirectory(Paths.get("/tmp"), "celeborn" + System.currentTimeMillis())
      conf.set(CelebornConf.WORKER_STORAGE_DIRS.key, tmpFile.toString)
      worker = new Worker(conf, workerArgs)
      worker.workerStatusManager.systemExitAction = () => ()
      worker.workerStatusManager.init(worker)
      body(reports)
    } finally {
      mockedHooks.foreach(_.close())
      mockedMasterClient.close()
    }
  }

  private def startShutdownHook(): (Thread, AtomicReference[Throwable]) = {
    val failure = new AtomicReference[Throwable]()
    val hook = new Thread(new Runnable {
      override def run(): Unit =
        try {
          worker.runShutdownHook()
        } catch {
          case t: Throwable => failure.set(t)
        }
    })
    hook.setDaemon(true)
    hook.start()
    (hook, failure)
  }

  test("a decommission signal that lands as the shutdown hook starts sets the hook's exit path") {
    withExitReports { reports =>
      val statusManager = worker.workerStatusManager
      var hook: Thread = null
      statusManager.synchronized {
        hook = startShutdownHook()._1
        // Let the hook block on the status manager's lock, then signal in that window.
        val threads = ManagementFactory.getThreadMXBean
        val deadline = System.currentTimeMillis() + 10000
        while (threads.getThreadInfo(hook.getId).getLockOwnerId != Thread.currentThread().getId &&
          System.currentTimeMillis() < deadline) {
          Thread.sleep(10)
        }
        assert(threads.getThreadInfo(hook.getId).getLockOwnerId == Thread.currentThread().getId)
        statusManager.doTransition(WorkerEventType.Decommission)
      }
      hook.join(30000)
      assert(!hook.isAlive)
      assert(statusManager.exitEventType == WorkerEventType.Decommission)
      assert(statusManager.getWorkerState() == PbWorkerStatus.State.Exit)
      assert(!reports.contains(classOf[PbWorkerLost].getSimpleName), reports)
    }
  }

  // Pauses until another thread blocks on the lock that this thread holds.
  private def awaitBlockedOnMyLock(): Unit = {
    val threads = ManagementFactory.getThreadMXBean
    val me = Thread.currentThread().getId
    def blocked: Boolean =
      threads.getThreadInfo(threads.getAllThreadIds).exists(t =>
        t != null && t.getLockOwnerId == me)
    val deadline = System.currentTimeMillis() + 10000
    while (!blocked && System.currentTimeMillis() < deadline) {
      Thread.sleep(10)
    }
    assert(blocked)
  }

  test("a signal that lands as shutdown starts gets the decommission timeout, not the original") {
    val intervalKey = CelebornConf.WORKER_DECOMMISSION_CHECK_INTERVAL.key
    val timeoutKey = CelebornConf.WORKER_DECOMMISSION_FORCE_EXIT_TIMEOUT.key
    conf.set(intervalKey, "100ms")
    conf.set(timeoutKey, "20s")
    val shuffleKey = "1-1"
    val savedTimeouts = ShutdownHookTestUtils.saveTimeouts()
    try {
      withExitReports(
        { _ =>
          val hook = worker.shutdownHook
          try {
            ShutdownHookTestUtils.setTimeout(hook, 1000)
            worker.storageManager.memoryFileInfos.put(shuffleKey, JavaUtils.newConcurrentHashMap())
            val completed = new AtomicReference[java.lang.Boolean]()
            val runner = new Thread(new Runnable {
              override def run(): Unit =
                completed.set(ShutdownHookTestUtils.runRegisteredHook(hook))
            })
            runner.setDaemon(true)
            val statusManager = worker.workerStatusManager
            statusManager.synchronized {
              runner.start()
              // The hook starts while the signal holds the status manager's lock.
              awaitBlockedOnMyLock()
              statusManager.doTransition(WorkerEventType.Decommission)
            }
            // A wait on the original 1s timeout cancels the drain, and the runner returns. The
            // shuffle key holds the drain, so a runner still alive at 2s is waiting on the 20s one.
            runner.join(2000)
            assert(runner.isAlive, s"the hook ended at the original timeout: ${completed.get}")
            assert(statusManager.getWorkerState() == PbWorkerStatus.State.InDecommission)
            worker.storageManager.memoryFileInfos.remove(shuffleKey)
            runner.join(30000)
            assert(!runner.isAlive)
            assert(completed.get == java.lang.Boolean.TRUE)
            assert(statusManager.exitEventType == WorkerEventType.Decommission)
            assert(statusManager.getWorkerState() == PbWorkerStatus.State.Exit)
          } finally {
            worker.storageManager.memoryFileInfos.remove(shuffleKey)
            ShutdownHookManager.get().removeShutdownHook(hook)
          }
        },
        realShutdownHooks = true)
    } finally {
      savedTimeouts.close()
      conf.unset(intervalKey)
      conf.unset(timeoutKey)
    }
  }

  test("the shutdown hook claims its exit mode so a later signal can't change it") {
    withExitReports { reports =>
      val statusManager = worker.workerStatusManager
      assert(statusManager.claimShutdownExit() == WorkerEventType.Immediately)
      assert(statusManager.getWorkerState() == PbWorkerStatus.State.InExit)
      statusManager.doTransition(WorkerEventType.Decommission)
      assert(statusManager.exitEventType == WorkerEventType.Immediately)
      assert(statusManager.getWorkerState() == PbWorkerStatus.State.InExit)
      assert(statusManager.claimShutdownExit() == WorkerEventType.Immediately)
      worker.exitImmediately()
      assert(statusManager.getWorkerState() == PbWorkerStatus.State.Exit)
      assert(reports.contains(classOf[PbWorkerLost].getSimpleName))
      assert(!reports.contains(classOf[ReportWorkerDecommission].getSimpleName), reports)
    }
  }

  test("the shutdown hook closes the checker even when the drain is interrupted") {
    val intervalKey = CelebornConf.WORKER_DECOMMISSION_CHECK_INTERVAL.key
    conf.set(intervalKey, "1h")
    val shuffleKey = "1-1"
    try {
      withExitReports { _ =>
        val closed = new CountDownLatch(1)
        worker.decommissionSignalMonitor = new DecommissionSignalMonitor(
          new DecommissionSignalChecker {
            override def shouldDecommission(): Boolean = false
            override def close(): Unit = closed.countDown()
          },
          60000,
          () => false)
        worker.storageManager.memoryFileInfos.put(shuffleKey, JavaUtils.newConcurrentHashMap())
        worker.workerStatusManager.doTransition(WorkerEventType.Decommission)
        val (hook, failure) = startShutdownHook()
        val deadline = System.currentTimeMillis() + 10000
        def inDrain: Boolean = hook.getState == Thread.State.TIMED_WAITING &&
          hook.getStackTrace.exists(_.getMethodName == "decommissionWorker")
        while (!inDrain && System.currentTimeMillis() < deadline) {
          Thread.sleep(10)
        }
        assert(inDrain)
        // ShutdownHookManager interrupts a hook that runs past its timeout.
        hook.interrupt()
        hook.join(10000)
        assert(!hook.isAlive)
        assert(failure.get.isInstanceOf[InterruptedException], failure.get)
        assert(closed.await(5, TimeUnit.SECONDS))
      }
    } finally {
      if (worker != null) {
        worker.storageManager.memoryFileInfos.remove(shuffleKey)
      }
      conf.unset(intervalKey)
    }
  }

  test("the shutdown hook closes the checker while a decommission report is still blocked") {
    val reportStarted = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val savedTimeouts = ShutdownHookTestUtils.saveTimeouts()
    try {
      withExitReports(
        { reports =>
          val hook = worker.shutdownHook
          try {
            val closes = new AtomicInteger()
            worker.decommissionSignalMonitor = new DecommissionSignalMonitor(
              new DecommissionSignalChecker {
                override def shouldDecommission(): Boolean = false
                override def close(): Unit = closes.incrementAndGet()
              },
              60000,
              () => false)
            val statusManager = worker.workerStatusManager
            // A master-driven DecommissionThenIdle whose ReportWorkerDecommission never returns
            // during this shutdown.
            val heartbeatEvent = new Thread(new Runnable {
              override def run(): Unit =
                statusManager.doTransition(WorkerEventType.DecommissionThenIdle)
            })
            heartbeatEvent.setDaemon(true)
            heartbeatEvent.start()
            assert(reportStarted.await(30, TimeUnit.SECONDS))

            // SIGTERM now. A hook stuck on the status manager's lock times out and never reaches
            // its finally, so the checker stays open.
            ShutdownHookTestUtils.setTimeout(hook, 30000)
            val hookCompleted = ShutdownHookTestUtils.runRegisteredHook(hook)
            val evidence = s"hookCompleted=$hookCompleted, " +
              s"state=${statusManager.getWorkerState()}, reports=$reports, closes=${closes.get}"
            assert(hookCompleted, evidence)
            assert(closes.get == 1, evidence)
            assert(reportStarted.getCount == 0 && heartbeatEvent.isAlive, evidence)
          } finally {
            release.countDown()
            ShutdownHookManager.get().removeShutdownHook(hook)
          }
        },
        realShutdownHooks = true,
        onDecommissionReport = () => {
          reportStarted.countDown()
          release.await()
        })
    } finally {
      savedTimeouts.close()
    }
  }

  test("a signal that loses to the shutdown hook is not reported as triggered") {
    withExitReports { _ =>
      val statusManager = worker.workerStatusManager
      // The hook claims the exit mode while the checker is answering.
      val monitor = worker.newDecommissionSignalMonitor(
        new DecommissionSignalChecker {
          override def shouldDecommission(): Boolean = {
            statusManager.claimShutdownExit()
            true
          }
        },
        60000)
      try {
        monitor.checkOnce()
        assert(statusManager.exitEventType == WorkerEventType.Immediately)
        assert(!monitor.isTriggered)
      } finally {
        monitor.stop()
      }
    }
  }

  test("decommission signal triggers the Worker DECOMMISSION exit path") {
    val key = CelebornConf.WORKER_DECOMMISSION_SIGNAL_CHECKER.key
    val timeoutKey = CelebornConf.WORKER_DECOMMISSION_FORCE_EXIT_TIMEOUT.key
    val tmpFile =
      Files.createTempDirectory(Paths.get("/tmp"), "celeborn" + System.currentTimeMillis())
    conf.set(CelebornConf.WORKER_STORAGE_DIRS.key, tmpFile.toString)
    conf.set(key, classOf[AlwaysDecommissionSignalChecker].getName)
    conf.set(timeoutKey, "30s")
    // exit("DECOMMISSION") sets the timeout of every JVM-wide shutdown hook, so use a mock.
    val shutdownHooks = mock[ShutdownHookManager]
    val mockedHooks = Mockito.mockStatic(classOf[ShutdownHookManager])
    try {
      mockedHooks.when[ShutdownHookManager](() => ShutdownHookManager.get())
        .thenReturn(shutdownHooks)
      worker = new Worker(conf, workerArgs)
      worker.workerStatusManager.systemExitAction = () => ()
      worker.createDecommissionSignalMonitor()
      worker.workerStatusManager.init(worker)
      worker.decommissionSignalMonitor.checkOnce()
      assert(worker.decommissionSignalMonitor.isTriggered)
      assert(worker.workerStatusManager.getWorkerState() == PbWorkerStatus.State.InDecommission)
      assert(worker.workerStatusManager.exitEventType == WorkerEventType.Decommission)
      Mockito.verify(shutdownHooks).updateTimeout(30000L, TimeUnit.MILLISECONDS)
    } finally {
      mockedHooks.close()
      conf.unset(key)
      conf.unset(timeoutKey)
    }
  }

  test("every exit path rejects new writes before the blocking master report") {
    val tmpFile =
      Files.createTempDirectory(Paths.get("/tmp"), "celeborn" + System.currentTimeMillis())
    conf.set(CelebornConf.WORKER_STORAGE_DIRS.key, tmpFile.toString)
    var shutdownWhenReported: Option[Boolean] = None
    val recordShutdown = new Answer[AnyRef] {
      override def answer(invocation: InvocationOnMock): AnyRef = {
        shutdownWhenReported = Some(worker.shutdown.get())
        null
      }
    }
    val mockInitializer = new MockInitializer[MasterClient] {
      override def prepare(instance: MasterClient, context: MockedConstruction.Context): Unit = {
        Mockito.doAnswer(recordShutdown).when(instance).askSync(
          ArgumentMatchers.any(classOf[ReportWorkerDecommission]),
          ArgumentMatchers.anyString(),
          ArgumentMatchers.any[Class[AnyRef]]())
        Mockito.doAnswer(recordShutdown).when(instance).askSync(
          ArgumentMatchers.any(classOf[ReportWorkerUnavailable]),
          ArgumentMatchers.any[Class[AnyRef]]())
        Mockito.doAnswer(recordShutdown).when(instance).askSync(
          ArgumentMatchers.any(classOf[PbWorkerLost]),
          ArgumentMatchers.any[Class[AnyRef]]())
      }
    }
    val mockedMasterClient = mockConstruction(classOf[MasterClient], mockInitializer)
    try {
      Seq[Worker => Unit](_.decommissionWorker(), _.shutdownGracefully(), _.exitImmediately())
        .foreach { exitPath =>
          afterEach()
          shutdownWhenReported = None
          worker = new Worker(conf, workerArgs)
          exitPath(worker)
          assert(shutdownWhenReported.contains(true))
          assert(worker.workerStatusManager.getWorkerState() == PbWorkerStatus.State.Exit)
        }
    } finally {
      mockedMasterClient.close()
    }
  }

  // The report's call id must stay below the id of the Normal heartbeat that follows a
  // Recommission, or a master that orders reports against heartbeats by call id still counts it.
  test("a decommission report held up past a Recommission is numbered before the next heartbeat") {
    withRealMasterClient { (reachedMaster, reportReached, releaseReport) =>
      val status = worker.workerStatusManager
      val reporter = startThread("test-decommission-reporter") {
        status.doTransition(WorkerEventType.DecommissionThenIdle)
      }
      assert(reportReached.await(30, TimeUnit.SECONDS))
      status.doTransition(WorkerEventType.Recommission)
      assert(status.getWorkerState() == PbWorkerStatus.State.Normal)

      assertReportNumberedBeforeNextHeartbeat(reachedMaster, releaseReport, reporter)
    }
  }

  test("a Recommission that arrives during the DecommissionThenIdle transition waits for the " +
    "report to be numbered") {
    withRealMasterClient { (reachedMaster, reportReached, releaseReport) =>
      val inTransition = new CountDownLatch(1)
      val leaveTransition = new CountDownLatch(1)
      val held = new AtomicBoolean()
      val status = new WorkerStatusManager(conf)
      val spied = spy(worker)
      // transitionState reads it while holding the status manager's lock, right after the state
      // changes to InDecommissionThenIdle.
      Mockito.doAnswer(new Answer[WorkerInfo] {
        override def answer(invocation: InvocationOnMock): WorkerInfo = {
          if (status.getWorkerState() == PbWorkerStatus.State.InDecommissionThenIdle &&
            held.compareAndSet(false, true)) {
            inTransition.countDown()
            assert(leaveTransition.await(30, TimeUnit.SECONDS))
          }
          worker.workerInfo
        }
      }).when(spied).workerInfo
      status.systemExitAction = () => ()
      status.init(spied)

      val reporter = startThread("test-decommission-reporter") {
        status.doTransition(WorkerEventType.DecommissionThenIdle)
      }
      assert(inTransition.await(30, TimeUnit.SECONDS))
      val recommission = startThread("test-recommission") {
        status.doTransition(WorkerEventType.Recommission)
      }
      while (recommission.getState != Thread.State.BLOCKED && recommission.isAlive) {
        Thread.`yield`()
      }
      assert(recommission.getState == Thread.State.BLOCKED)
      leaveTransition.countDown()
      assert(reportReached.await(30, TimeUnit.SECONDS))
      recommission.join(30000)
      assert(!recommission.isAlive)
      assert(status.getWorkerState() == PbWorkerStatus.State.Normal)

      assertReportNumberedBeforeNextHeartbeat(reachedMaster, releaseReport, reporter)
    }
  }

  private def startThread(name: String)(body: => Unit): Thread = {
    val thread = new Thread(
      new Runnable {
        override def run(): Unit = body
      },
      name)
    thread.setDaemon(true)
    thread.start()
    thread
  }

  private def assertReportNumberedBeforeNextHeartbeat(
      reachedMaster: ConcurrentLinkedQueue[String],
      releaseReport: CountDownLatch,
      reporter: Thread): Unit = {
    // The worker's next heartbeat, which carries Normal, draws its call id from this counter.
    val heartbeatCallId = MasterClient.decodeRequestId(MasterClient.genRequestId())._2.longValue()
    releaseReport.countDown()
    reporter.join(30000)
    assert(!reporter.isAlive)
    val reports = reachedMaster.asScala.toList
    assert(reports.size == 1, s"reports that reached the master: $reports")
    val reportCallId = Option(MasterClient.decodeRequestId(reports.head)).map(_._2.longValue())
    assert(
      reportCallId.exists(_ < heartbeatCallId),
      s"report ${reports.head} is not numbered below the next heartbeat's call id " +
        s"$heartbeatCallId, so the master would count it after the Recommission")
  }

  // Builds the worker on a real MasterClient over a mocked RpcEnv, so request ids are drawn as in
  // production. Passes the request ids of the decommission reports that reached the master, and a
  // gate that holds each report before it enters the MasterClient.
  private def withRealMasterClient(
      body: (ConcurrentLinkedQueue[String], CountDownLatch, CountDownLatch) => Unit): Unit = {
    val reachedMaster = new ConcurrentLinkedQueue[String]()
    val reportReached = new CountDownLatch(1)
    val releaseReport = new CountDownLatch(1)
    val endpointRef = mock[RpcEndpointRef]
    Mockito.doAnswer(new Answer[AnyRef] {
      override def answer(invocation: InvocationOnMock): AnyRef = {
        invocation.getArgument[AnyRef](0) match {
          case report: ReportWorkerDecommission => reachedMaster.add(report.requestId)
          case _ =>
        }
        Future.successful(OneWayMessageResponse)
      }
    }).when(endpointRef).ask[AnyRef](ArgumentMatchers.any(), ArgumentMatchers.any[RpcTimeout]())(
      ArgumentMatchers.any[ClassTag[AnyRef]]())
    val rpcEnv = mock[RpcEnv]
    when(rpcEnv.setupEndpointRef(ArgumentMatchers.any[RpcAddress](), ArgumentMatchers.anyString()))
      .thenReturn(endpointRef)
    val clientConf = new CelebornConf(false)
      .set(CelebornConf.HA_ENABLED.key, "false")
      .set(CelebornConf.MASTER_ENDPOINTS.key, "localhost:9097")
    val realClient = new MasterClient(rpcEnv, clientConf, true)
    val delegate = new Answer[AnyRef] {
      override def answer(invocation: InvocationOnMock): AnyRef = {
        if (invocation.getArguments.headOption.exists(_.isInstanceOf[ReportWorkerDecommission])) {
          reportReached.countDown()
          assert(releaseReport.await(30, TimeUnit.SECONDS))
        }
        try {
          invocation.getMethod.invoke(realClient, invocation.getArguments: _*)
        } catch {
          case e: InvocationTargetException => throw e.getCause
        }
      }
    }
    val mockedMasterClient =
      mockConstruction(classOf[MasterClient], Mockito.withSettings().defaultAnswer(delegate))
    val mockedHooks = Mockito.mockStatic(classOf[ShutdownHookManager])
    try {
      mockedHooks.when[ShutdownHookManager](() => ShutdownHookManager.get())
        .thenReturn(mock[ShutdownHookManager])
      val tmpFile =
        Files.createTempDirectory(Paths.get("/tmp"), "celeborn" + System.currentTimeMillis())
      conf.set(CelebornConf.WORKER_STORAGE_DIRS.key, tmpFile.toString)
      worker = new Worker(conf, workerArgs)
      worker.workerStatusManager.systemExitAction = () => ()
      worker.workerStatusManager.init(worker)
      body(reachedMaster, reportReached, releaseReport)
    } finally {
      releaseReport.countDown()
      mockedHooks.close()
      mockedMasterClient.close()
    }
  }
}
