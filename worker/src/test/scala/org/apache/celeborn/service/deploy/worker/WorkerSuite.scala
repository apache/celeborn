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

import java.io.{File, IOException}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.util
import java.util.{HashSet => JHashSet}
import java.util.concurrent.{ConcurrentHashMap, CountDownLatch, FutureTask, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.JavaConverters._

import io.netty.buffer.Unpooled
import io.netty.util.{HashedWheelTimer, Timeout, TimerTask}
import org.junit.Assert
import org.mockito.{ArgumentCaptor, ArgumentMatchers, MockedConstruction, Mockito}
import org.mockito.MockedConstruction.MockInitializer
import org.mockito.Mockito.mockConstruction
import org.mockito.MockitoSugar._
import org.mockito.invocation.InvocationOnMock
import org.mockito.stubbing.Answer
import org.roaringbitmap.RoaringBitmap
import org.scalatest.BeforeAndAfterEach
import org.scalatest.concurrent.Eventually
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.time.{Seconds, Span}

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.client.MasterClient
import org.apache.celeborn.common.exception.CelebornException
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.meta.{DiskFileInfo, ReduceFileMeta, WorkerInfo}
import org.apache.celeborn.common.protocol._
import org.apache.celeborn.common.protocol.message.ControlMessages.{CheckForApplicationTimeOut, CommitFiles, CommitFilesResponse, HeartbeatFromWorker, HeartbeatFromWorkerResponse, ReportWorkerDecommission, ReportWorkerUnavailable}
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.quota.ResourceConsumption
import org.apache.celeborn.common.rpc.RpcCallContext
import org.apache.celeborn.common.util.{CelebornExitKind, JavaUtils, ThreadUtils, Utils}
import org.apache.celeborn.service.deploy.MiniClusterFeature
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
        workerStatus = currentWorker.workerStatusManager.currentWorkerStatus,
        registrationId = info.registrationId)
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
      currentWorker.handleHeartbeatResponse(
        HeartbeatFromWorkerResponse(mixed, registered = true, registrationId = ""))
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
    epochCommitMap.putIfAbsent(epoch0, new CommitInfo)

    val commitInfo0 = epochCommitMap.get(epoch0)
    commitInfo0.synchronized {
      commitInfo0.progress = new CommitFilesProgress(primaryIds.asJava, replicaIds.asJava, 1L)
      commitInfo0.status = CommitInfo.COMMIT_INPROCESS
      shuffleCommitTime.putIfAbsent(
        shuffleKey,
        JavaUtils.newConcurrentHashMap[Long, (Long, RpcCallContext)]())
      val epochWaitTimeMap = shuffleCommitTime.get(shuffleKey)
      epochWaitTimeMap.put(epoch0, (startWaitTime, context))
    }

    assert(shuffleCommitTime.get(shuffleKey).get(epoch0)._1 == startWaitTime)
    assert(epochCommitMap.get(epoch0).status == CommitInfo.COMMIT_INPROCESS)

    // update an INPROCESS commitInfo
    epochCommitMap.putIfAbsent(epoch1, new CommitInfo)

    val commitInfo1 = epochCommitMap.get(epoch1)
    commitInfo1.synchronized {
      commitInfo1.progress = new CommitFilesProgress(primaryIds.asJava, replicaIds.asJava, 1L)
      commitInfo1.status = CommitInfo.COMMIT_INPROCESS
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
    epochCommitMap.put(epoch2, new CommitInfo)

    val commitInfo2 = epochCommitMap.get(epoch2)
    commitInfo2.synchronized {
      commitInfo2.response = response2
      commitInfo2.status = CommitInfo.COMMIT_FINISHED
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
    commitInfo1.synchronized {
      commitInfo1.response = response2
      commitInfo1.status = CommitInfo.COMMIT_FINISHED
      commitInfo1.progress = null
    }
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
    assert(epochCommitMap.get(epoch0).status == CommitInfo.COMMIT_INPROCESS)
    assert(epochCommitMap.get(epoch0).response == null)

    // timeout but SUCCESS epoch2 can reply
    assert(shuffleCommitTime.get(shuffleKey).get(epoch2) == null)
    assert(epochCommitMap.get(epoch2).response.status == StatusCode.SUCCESS)
  }

  test("the Worker endpoint is initialized before registration but stays closed on rejection") {
    val clients = mockConstruction(classOf[MasterClient])
    try {
      worker = createWorker(Map(CelebornConf.WORKER_REGISTER_TIMEOUT.key -> "1s"))
      val master = clients.constructed().get(0)
      doReturn(PbRegisterWorkerResponse.getDefaultInstance)
        .when(master)
        .askSync(
          ArgumentMatchers.any(classOf[PbRegisterWorker]),
          ArgumentMatchers.eq(classOf[PbRegisterWorkerResponse]))

      intercept[CelebornException](worker.initialize())
      assert(worker.initialized.get())
      assert(worker.controller.self != null)
      assert(!worker.controller.checkRegistered())
      assert(!worker.healthCheck()._1)
    } finally {
      clients.close()
    }
  }

  test("CELEBORN-2447: heartbeat reporting not-registered clears the master-view flag " +
    "before re-registering") {
    conf.set(CelebornConf.WORKER_STORAGE_DIRS.key, "/tmp")
    // Recorded at the moment the re-registration RPC is issued, so the test asserts the
    // ordering of the flag clear rather than only its final value.
    val flagWhenReRegistering = new AtomicBoolean(true)
    val firstAttempt = new AtomicBoolean(true)
    val mockInitializer = {
      // Old syntax needed for scala 2.11
      new MockInitializer[MasterClient] {
        override def prepare(instance: MasterClient, context: MockedConstruction.Context): Unit = {
          val answer = new Answer[PbRegisterWorkerResponse] {
            override def answer(invocation: InvocationOnMock): PbRegisterWorkerResponse = {
              flagWhenReRegistering.set(worker.registeredInMasterView.get())
              PbRegisterWorkerResponse.newBuilder().setSuccess(
                !firstAttempt.getAndSet(false)).build()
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
      worker.workerInfo.registrationId = "old-registration"
      worker.registered.set(true)
      assert(worker.registeredInMasterView.get())

      // WorkerEventType.None keeps doTransition a no-op; other events spawn an exit thread.
      worker.handleHeartbeatResponse(
        HeartbeatFromWorkerResponse(
          new JHashSet[String](),
          registered = false,
          registrationId = "other"))
      assert(worker.workerInfo.registrationId == "old-registration")
      worker.handleHeartbeatResponse(
        HeartbeatFromWorkerResponse(
          new JHashSet[String](),
          registered = false,
          registrationId = worker.workerInfo.registrationId))

      assert(!flagWhenReRegistering.get(), "master-view flag must be cleared before re-registering")
      val registration = ArgumentCaptor.forClass(classOf[PbRegisterWorker])
      verify(mockedMasterClient.constructed().get(0), Mockito.times(2))
        .askSync(registration.capture(), ArgumentMatchers.eq(classOf[PbRegisterWorkerResponse]))
      assert(worker.workerInfo.registrationId.nonEmpty && worker.workerInfo.registrationId != "old-registration")
      registration.getAllValues.asScala.foreach { request =>
        assert(request.getRegistrationId == worker.workerInfo.registrationId)
      }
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

  test("commit failure replies and releases slots before retry") {
    val workerConf = new CelebornConf().set(CelebornConf.WORKER_STORAGE_DIRS.key, "/tmp")
    worker = new Worker(workerConf, new WorkerArguments(Array(), workerConf))
    val controller = worker.controller
    controller.init(worker)
    val shuffleKey = "app-1"
    val mountPoint = worker.workerInfo.diskInfos.values().asScala.head.mountPoint
    val fileWriter = mock[PartitionDataWriter]
    when(fileWriter.getLocalMountPoint).thenReturn(mountPoint)
    when(fileWriter.close()).thenThrow(new IllegalStateException("commit failed"))
    val locations: Seq[PartitionLocation] =
      Seq(PartitionLocation.Mode.PRIMARY, PartitionLocation.Mode.REPLICA).map { mode =>
        val location = new PartitionLocation(0, 0, "localhost", 0, 0, 0, 0, mode)
        location.getStorageInfo.setMountPoint(mountPoint)
        new WorkingPartition(location, fileWriter)
      }
    controller.partitionLocationInfo.addPrimaryPartitions(shuffleKey, List(locations.head).asJava)
    controller.partitionLocationInfo.addReplicaPartitions(shuffleKey, List(locations.last).asJava)
    worker.workerInfo.allocateSlots(shuffleKey, Map(mountPoint -> Integer.valueOf(2)).asJava)
    assert(worker.workerInfo.usedSlots() == 2)

    val ids = List("0-0").asJava
    val request = CommitFiles("app", 1, ids, ids, Array(0), 0L)
    val before = worker.workerSource.getCounterCount(WorkerSource.COMMIT_FILES_FAIL_COUNT)
    val context = mock[RpcCallContext]
    controller.receiveAndReply(context)(request)

    val responseCaptor = ArgumentCaptor.forClass(classOf[CommitFilesResponse])
    verify(context, timeout(5000)).reply(responseCaptor.capture())
    val response = responseCaptor.getValue
    assert(response.status == StatusCode.COMMIT_FILE_EXCEPTION)
    assert(response.failedPrimaryIds == ids)
    assert(response.failedReplicaIds == ids)
    assert(controller.partitionLocationInfo.isEmpty)
    assert(worker.workerInfo.usedSlots() == 0)
    assert(
      worker.workerSource.getCounterCount(WorkerSource.COMMIT_FILES_FAIL_COUNT) - before == 1L)

    val retryContext = mock[RpcCallContext]
    controller.receiveAndReply(retryContext)(request)
    verify(retryContext).reply(response)
    assert(worker.workerInfo.usedSlots() == 0)
    assert(
      worker.workerSource.getCounterCount(WorkerSource.COMMIT_FILES_FAIL_COUNT) - before == 2L)
    verify(fileWriter, times(2)).close()
  }

  test("commit timeout preserves progress for waiting and completed retries") {
    val workerConf = new CelebornConf()
      .set(CelebornConf.WORKER_STORAGE_DIRS.key, "/tmp")
      .set(CelebornConf.WORKER_COMMIT_THREADS.key, "1")
      .set(CelebornConf.ESTIMATED_PARTITION_SIZE_MIN_SIZE.key, "1b")
    worker = new Worker(workerConf, new WorkerArguments(Array(), workerConf))
    val controller = worker.controller
    controller.init(worker)
    ThreadUtils.shutdown(controller.commitFinishedChecker)
    controller.timer = mock[HashedWheelTimer]
    val commitTimeout = mock[Timeout]
    doReturn(commitTimeout).when(controller.timer).newTimeout(
      ArgumentMatchers.any(classOf[TimerTask]),
      ArgumentMatchers.anyLong(),
      ArgumentMatchers.any(classOf[TimeUnit]))

    val shuffleKey = "app-1"
    val mountPoint = worker.workerInfo.diskInfos.values().asScala.head.mountPoint
    val writers = Seq.fill(5)(mock[PartitionDataWriter])
    val locations: Seq[PartitionLocation] = writers.zipWithIndex.map { case (writer, id) =>
      val mode = if (id < 2) PartitionLocation.Mode.PRIMARY else PartitionLocation.Mode.REPLICA
      val location = new PartitionLocation(id, 0, "localhost", 0, 0, 0, 0, mode)
      location.getStorageInfo.setMountPoint(mountPoint)
      when(writer.getLocalMountPoint).thenReturn(mountPoint)
      when(writer.getStorageInfo).thenReturn(location.getStorageInfo)
      val fileInfo = worker.storageManager.createMemoryFileInfo(
        "app",
        1,
        location.getFileName,
        UserIdentifier("tenant", "user"),
        PartitionType.REDUCE,
        partitionSplitEnabled = false)
      when(writer.getCurrentFileInfo).thenReturn(fileInfo)
      worker.storageManager.registerMemoryPartitionWriter(writer, fileInfo)
      new WorkingPartition(location, writer)
    }
    when(writers(0).close()).thenReturn(10L)
    when(writers(2).close()).thenReturn(20L)
    val bitmap = RoaringBitmap.bitmapOf(0)
    when(writers(0).getMapIdBitMap).thenReturn(bitmap)
    when(writers(3).close()).thenReturn(30L)
    val publishing = new CountDownLatch(1)
    val unblock = new CountDownLatch(1)
    Mockito.doAnswer(new Answer[RoaringBitmap] {
      override def answer(invocation: InvocationOnMock): RoaringBitmap = {
        publishing.countDown()
        assert(unblock.await(30, TimeUnit.SECONDS))
        bitmap
      }
    }).when(writers(3)).getMapIdBitMap
    val cleaning = new CountDownLatch(1)
    val finishCleanup = new CountDownLatch(1)
    Mockito.doAnswer(new Answer[Unit] {
      override def answer(invocation: InvocationOnMock): Unit = {
        cleaning.countDown()
        finishCleanup.await(30, TimeUnit.SECONDS)
      }
    }).when(writers(4)).destroy(ArgumentMatchers.any(classOf[IOException]))
    controller.partitionLocationInfo.addPrimaryPartitions(shuffleKey, locations.take(2).asJava)
    controller.partitionLocationInfo.addReplicaPartitions(shuffleKey, locations.drop(2).asJava)
    worker.workerInfo.allocateSlots(shuffleKey, Map(mountPoint -> Integer.valueOf(5)).asJava)
    val primaryIds = List("0-0", "1-0").asJava
    val replicaIds = List("2-0", "3-0", "4-0").asJava
    val request = CommitFiles("app", 1, primaryIds, replicaIds, Array(0), 0L)
    val context = mock[RpcCallContext]

    try {
      controller.receiveAndReply(context)(request)
      // Pause 3 between reading its storage info and publishing its complete result.
      // Partitions 0/2 are committed, 1 is empty and 4 remains queued.
      assert(publishing.await(5, TimeUnit.SECONDS))
      assert(controller.commitThreadPool.getQueue.size() == 1)
      val otherTask = new FutureTask[Unit](() => ())
      controller.commitThreadPool.execute(otherTask)
      val waitingContext = mock[RpcCallContext]
      controller.receiveAndReply(waitingContext)(request)
      controller.shuffleCommitTime.get(shuffleKey).put(
        0L,
        (System.currentTimeMillis() - controller.shuffleCommitTimeout, waitingContext))
      controller.checkCommitTimeout(controller.shuffleCommitTime)
      val captor = ArgumentCaptor.forClass(classOf[CommitFilesResponse])
      verify(waitingContext).reply(captor.capture())
      val response = captor.getValue
      assert(response.status == StatusCode.COMMIT_FILE_EXCEPTION)
      assert(response.committedPrimaryIds == List("0-0").asJava)
      assert(response.committedReplicaIds == List("2-0").asJava)
      assert(response.failedPrimaryIds.isEmpty)
      assert(response.failedReplicaIds == List("3-0", "4-0").asJava)
      assert(response.committedPrimaryStorageInfos.keySet() == Set("0-0").asJava)
      assert(response.committedReplicaStorageInfos.keySet() == Set("2-0").asJava)
      assert(response.committedPrimaryStorageInfos.get("0-0") == locations(0).getStorageInfo)
      assert(response.committedReplicaStorageInfos.get("2-0") == locations(2).getStorageInfo)
      assert(response.committedMapIdBitMap.get("0-0") == bitmap)
      assert(response.totalWritten == 30L && response.fileCount == 2)
      val commitInfo = controller.shuffleCommitInfos.get(shuffleKey).get(0L)
      assert(commitInfo.status == CommitInfo.COMMIT_INPROCESS)
      assert(commitInfo.progress.requestedPrimaryIds == primaryIds)
      assert(commitInfo.progress.requestedReplicaIds == replicaIds)
      assert(commitInfo.response == null)
      assert(worker.workerInfo.usedSlots() == 5)
      verify(context, never).reply(ArgumentMatchers.any())

      val timerTask = ArgumentCaptor.forClass(classOf[TimerTask])
      verify(controller.timer).newTimeout(
        timerTask.capture(),
        ArgumentMatchers.eq(controller.shuffleCommitTimeout),
        ArgumentMatchers.eq(TimeUnit.MILLISECONDS))
      timerTask.getValue.run(commitTimeout)
      assert(cleaning.await(5, TimeUnit.SECONDS))
      verify(context, timeout(5000)).reply(response)
      val otherReply = new FutureTask[Unit](() => ())
      controller.asyncReplyPool.execute(otherReply)
      otherReply.get(5, TimeUnit.SECONDS)
      assert(controller.commitThreadPool.getQueue.asScala.toList == List(otherTask))
      verify(writers(4)).destroy(ArgumentMatchers.any(classOf[IOException]))
      assert(worker.storageManager.getFileInfo(shuffleKey, locations(4).getFileName) == null)
      writers.take(4).foreach { writer =>
        verify(writer, never).destroy(ArgumentMatchers.any(classOf[IOException]))
      }
      verify(commitTimeout).cancel()
      assert(controller.partitionLocationInfo.isEmpty)
      assert(worker.workerInfo.usedSlots() == 0)
      assert(commitInfo.status == CommitInfo.COMMIT_FINISHED)
      assert(commitInfo.response == response)
      assert(commitInfo.progress == null)

      // A late completion must not mutate the cached response or execute a queued commit.
      unblock.countDown()
      otherTask.get(5, TimeUnit.SECONDS)
      ThreadUtils.shutdown(controller.commitThreadPool)
      val retryContext = mock[RpcCallContext]
      controller.receiveAndReply(retryContext)(request)
      verify(retryContext).reply(response)
      assert(response.committedReplicaIds == List("2-0").asJava)
      assert(response.totalWritten == 30L && response.fileCount == 2)
      verify(writers(4), never).close()
    } finally {
      unblock.countDown()
      finishCleanup.countDown()
      ThreadUtils.shutdown(worker.cleanThreadPool)
    }
  }

  test("duplicate epoch completion preserves the owner's committed file") {
    val storageDir = Files.createTempDirectory("celeborn-commit-epoch-race")
    val workerConf = new CelebornConf()
      .set(CelebornConf.WORKER_STORAGE_DIRS.key, storageDir.toString)
      .set(CelebornConf.WORKER_COMMIT_THREADS.key, "1")
    worker = new Worker(workerConf, new WorkerArguments(Array(), workerConf))
    val controller = worker.controller
    controller.init(worker)
    ThreadUtils.shutdown(controller.commitFinishedChecker)
    controller.timer = mock[HashedWheelTimer]
    val timeoutTasks = new util.ArrayList[TimerTask]()
    val timeouts = new util.ArrayList[Timeout]()
    Mockito.when(controller.timer.newTimeout(
      ArgumentMatchers.any(classOf[TimerTask]),
      ArgumentMatchers.anyLong(),
      ArgumentMatchers.any(classOf[TimeUnit]))).thenAnswer(new Answer[Timeout] {
      override def answer(invocation: InvocationOnMock): Timeout = {
        timeoutTasks.add(invocation.getArgument[TimerTask](0))
        val timeout = mock[Timeout]
        timeouts.add(timeout)
        timeout
      }
    })

    val shuffleKey = "app-1"
    val location =
      new PartitionLocation(0, 0, "localhost", 0, 0, 0, 0, PartitionLocation.Mode.PRIMARY)
    val writer = worker.storageManager.createPartitionDataWriter(
      "app",
      1,
      location,
      100000,
      PartitionSplitMode.SOFT,
      PartitionType.REDUCE,
      false,
      UserIdentifier("tenant", "user"),
      false,
      false)
    val payload = "published partition data".getBytes(StandardCharsets.UTF_8)
    writer.incrementPendingWrites()
    writer.write(Unpooled.wrappedBuffer(payload))
    // Keep a pending write so epoch A blocks in close until the test releases it.
    writer.incrementPendingWrites()
    val workingPartition = new WorkingPartition(location, writer)
    val released = new AtomicBoolean(false)
    def releasePendingWrite(): Unit = {
      if (released.compareAndSet(false, true)) {
        writer.decrementPendingWrites()
      }
    }
    controller.partitionLocationInfo.addPrimaryPartitions(
      shuffleKey,
      List(workingPartition.asInstanceOf[PartitionLocation]).asJava)
    val mountPoint = workingPartition.getStorageInfo.getMountPoint
    assert(mountPoint != null)
    worker.workerInfo.allocateSlots(shuffleKey, Map(mountPoint -> Integer.valueOf(1)).asJava)

    val ids = List("0-0").asJava
    val request = CommitFiles("app", 1, ids, List.empty[String].asJava, Array(0), 0L)
    val epochAContext = mock[RpcCallContext]
    val blockerStarted = new CountDownLatch(1)
    val releaseBlocker = new CountDownLatch(1)
    val blockerDone = new CountDownLatch(1)
    try {
      controller.receiveAndReply(epochAContext)(request)
      val waitFor = Eventually.timeout(Span(15, Seconds))
      Eventually.eventually(waitFor) {
        assert(controller.commitThreadPool.getActiveCount == 1)
      }
      assert(timeoutTasks.size() == 1)

      // Keep the commit thread busy past epoch A's completion, as in the original race.
      controller.commitThreadPool.execute(new Runnable {
        override def run(): Unit = {
          blockerStarted.countDown()
          releaseBlocker.await(30, TimeUnit.SECONDS)
          blockerDone.countDown()
        }
      })
      val epochBContext = mock[RpcCallContext]
      controller.receiveAndReply(epochBContext)(request.copy(epoch = 1L))
      // Epoch B waits for A's result; it no longer owns a writer task that it could roll back.
      assert(controller.commitThreadPool.getQueue.size() == 1)
      assert(timeoutTasks.size() == 2)

      // B observes A's result without another writer task or cleanup of its own.
      releasePendingWrite()
      val epochACaptor = ArgumentCaptor.forClass(classOf[CommitFilesResponse])
      verify(epochAContext, timeout(5000)).reply(epochACaptor.capture())
      val epochAResponse = epochACaptor.getValue
      assert(epochAResponse.status == StatusCode.SUCCESS)
      assert(epochAResponse.committedPrimaryIds == ids)
      assert(blockerStarted.await(5, TimeUnit.SECONDS))
      assert(controller.commitThreadPool.getQueue.isEmpty)
      assert(controller.partitionLocationInfo.isEmpty)

      val committedFileInfo = worker.storageManager.getFileInfo(
        shuffleKey,
        workingPartition.getFileName)
      assert(committedFileInfo != null)
      val committedFile = committedFileInfo.asInstanceOf[DiskFileInfo].getFile
      assert(Files.exists(committedFile.toPath))
      assert(java.util.Arrays.equals(Files.readAllBytes(committedFile.toPath), payload))

      val cleanupCompleted = controller.cleanThreadPool.getCompletedTaskCount
      val epochBCaptor = ArgumentCaptor.forClass(classOf[CommitFilesResponse])
      verify(epochBContext, timeout(5000)).reply(epochBCaptor.capture())
      assert(epochBCaptor.getValue.status == StatusCode.SUCCESS)
      assert(epochBCaptor.getValue.committedPrimaryIds == ids)
      verify(timeouts.get(1)).cancel()
      assert(controller.cleanThreadPool.getCompletedTaskCount == cleanupCompleted)

      // The published fileInfo and committed contents must remain intact.
      assert(
        worker.storageManager.getFileInfo(shuffleKey, workingPartition.getFileName)
          eq committedFileInfo)
      assert(Files.exists(committedFile.toPath))
      assert(java.util.Arrays.equals(Files.readAllBytes(committedFile.toPath), payload))
    } finally {
      releasePendingWrite()
      releaseBlocker.countDown()
      blockerDone.await(5, TimeUnit.SECONDS)
      ThreadUtils.shutdown(worker.cleanThreadPool)
    }
  }

  test("duplicate epoch shares owner result while owner is committing") {
    val storageDir = Files.createTempDirectory("celeborn-duplicate-commit")
    val workerConf = new CelebornConf()
      .set(CelebornConf.WORKER_STORAGE_DIRS.key, storageDir.toString)
      .set(CelebornConf.WORKER_COMMIT_THREADS.key, "2")
    worker = new Worker(workerConf, new WorkerArguments(Array(), workerConf))
    val controller = worker.controller
    controller.init(worker)
    ThreadUtils.shutdown(controller.commitFinishedChecker)
    controller.timer = mock[HashedWheelTimer]
    Mockito.when(controller.timer.newTimeout(
      ArgumentMatchers.any(classOf[TimerTask]),
      ArgumentMatchers.anyLong(),
      ArgumentMatchers.any(classOf[TimeUnit]))).thenReturn(mock[Timeout])

    val shuffleKey = "app-1"
    val location =
      new PartitionLocation(0, 0, "localhost", 0, 0, 0, 0, PartitionLocation.Mode.PRIMARY)
    val writer = worker.storageManager.createPartitionDataWriter(
      "app",
      1,
      location,
      100000,
      PartitionSplitMode.SOFT,
      PartitionType.REDUCE,
      false,
      UserIdentifier("tenant", "user"),
      false,
      false)
    val payload = "shared committed partition".getBytes(StandardCharsets.UTF_8)
    writer.incrementPendingWrites()
    writer.write(Unpooled.wrappedBuffer(payload))
    writer.incrementPendingWrites()
    val workingPartition = new WorkingPartition(location, writer)
    val released = new AtomicBoolean(false)
    def releasePendingWrite(): Unit = {
      if (released.compareAndSet(false, true)) {
        writer.decrementPendingWrites()
      }
    }
    controller.partitionLocationInfo.addPrimaryPartitions(
      shuffleKey,
      List(workingPartition.asInstanceOf[PartitionLocation]).asJava)
    val mountPoint = workingPartition.getStorageInfo.getMountPoint
    assert(mountPoint != null)
    worker.workerInfo.allocateSlots(shuffleKey, Map(mountPoint -> Integer.valueOf(1)).asJava)

    val ids = List("0-0").asJava
    val request = CommitFiles("app", 1, ids, List.empty[String].asJava, Array(0), 0L)
    val epochAContext = mock[RpcCallContext]
    val epochBContext = mock[RpcCallContext]
    try {
      controller.receiveAndReply(epochAContext)(request)
      Eventually.eventually(Eventually.timeout(Span(15, Seconds))) {
        assert(controller.commitThreadPool.getActiveCount == 1)
      }
      // Epoch B is handled while epoch A's commit is still in progress.
      controller.receiveAndReply(epochBContext)(request.copy(epoch = 1L))
      assert(!workingPartition.isOwner(1L))
      assert(workingPartition.isOwner(0L))
      assert(controller.commitThreadPool.getActiveCount == 1)
      // A duplicate epoch must not release the owner's resources while it is closing.
      assert(worker.workerInfo.usedSlots() == 1)
      assert(
        controller.partitionLocationInfo.getPrimaryLocation(shuffleKey, "0-0") eq workingPartition)
      verify(epochBContext, never).reply(ArgumentMatchers.any())

      releasePendingWrite()
      val epochACaptor = ArgumentCaptor.forClass(classOf[CommitFilesResponse])
      val epochBCaptor = ArgumentCaptor.forClass(classOf[CommitFilesResponse])
      Eventually.eventually(Eventually.timeout(Span(15, Seconds))) {
        verify(epochAContext).reply(epochACaptor.capture())
        verify(epochBContext).reply(epochBCaptor.capture())
        val epochAResponse = epochACaptor.getValue
        val epochBResponse = epochBCaptor.getValue
        assert(epochAResponse.status == StatusCode.SUCCESS)
        assert(epochBResponse.status == StatusCode.SUCCESS)
        assert(epochAResponse.committedPrimaryIds == ids)
        assert(epochBResponse.committedPrimaryIds == ids)
        assert(epochBResponse.committedPrimaryStorageInfos.keySet() == Set("0-0").asJava)
        assert(worker.workerInfo.usedSlots() == 0)
        assert(controller.partitionLocationInfo.isEmpty)
      }
      val committedFileInfo = worker.storageManager.getFileInfo(
        shuffleKey,
        workingPartition.getFileName)
      assert(committedFileInfo != null)
      val committedFile = committedFileInfo.asInstanceOf[DiskFileInfo].getFile
      assert(Files.exists(committedFile.toPath))
      assert(java.util.Arrays.equals(Files.readAllBytes(committedFile.toPath), payload))
    } finally {
      releasePendingWrite()
      ThreadUtils.shutdown(controller.commitThreadPool)
      ThreadUtils.shutdown(worker.cleanThreadPool)
    }
  }

  test("duplicate epoch timeout does not cancel or delete the owner's commit") {
    val storageDir = Files.createTempDirectory("celeborn-duplicate-timeout")
    val workerConf = new CelebornConf()
      .set(CelebornConf.WORKER_STORAGE_DIRS.key, storageDir.toString)
      .set(CelebornConf.WORKER_COMMIT_THREADS.key, "2")
    worker = new Worker(workerConf, new WorkerArguments(Array(), workerConf))
    val controller = worker.controller
    controller.init(worker)
    ThreadUtils.shutdown(controller.commitFinishedChecker)
    val timeoutTasks = captureCommitTimeouts(controller)

    val shuffleKey = "app-1"
    val location =
      new PartitionLocation(0, 0, "localhost", 0, 0, 0, 0, PartitionLocation.Mode.PRIMARY)
    val writer = worker.storageManager.createPartitionDataWriter(
      "app",
      1,
      location,
      100000,
      PartitionSplitMode.SOFT,
      PartitionType.REDUCE,
      false,
      UserIdentifier("tenant", "user"),
      false,
      false)
    val payload = "owner commit after duplicate timeout".getBytes(StandardCharsets.UTF_8)
    writer.incrementPendingWrites()
    writer.write(Unpooled.wrappedBuffer(payload))
    writer.incrementPendingWrites()
    val workingPartition = new WorkingPartition(location, writer)
    val released = new AtomicBoolean(false)
    def releasePendingWrite(): Unit = {
      if (released.compareAndSet(false, true)) {
        writer.decrementPendingWrites()
      }
    }
    controller.partitionLocationInfo.addPrimaryPartitions(
      shuffleKey,
      List(workingPartition.asInstanceOf[PartitionLocation]).asJava)
    val mountPoint = workingPartition.getStorageInfo.getMountPoint
    worker.workerInfo.allocateSlots(shuffleKey, Map(mountPoint -> Integer.valueOf(1)).asJava)

    val ids = List("0-0").asJava
    val request = CommitFiles("app", 1, ids, List.empty[String].asJava, Array(0), 0L)
    val epochAContext = mock[RpcCallContext]
    val epochBContext = mock[RpcCallContext]
    try {
      controller.receiveAndReply(epochAContext)(request)
      Eventually.eventually(Eventually.timeout(Span(15, Seconds))) {
        assert(controller.commitThreadPool.getActiveCount == 1)
      }
      controller.receiveAndReply(epochBContext)(request.copy(epoch = 1L))
      assert(timeoutTasks.size() == 2)

      // Cancel B while A has not yet completed its physical commit.
      timeoutTasks.get(1).run(mock[Timeout])
      val epochBCaptor = ArgumentCaptor.forClass(classOf[CommitFilesResponse])
      verify(epochBContext, timeout(5000)).reply(epochBCaptor.capture())
      assert(epochBCaptor.getValue.status == StatusCode.COMMIT_FILE_EXCEPTION)
      assert(epochBCaptor.getValue.failedPrimaryIds == ids)
      assert(worker.workerInfo.usedSlots() == 1)
      assert(
        controller.partitionLocationInfo.getPrimaryLocation(shuffleKey, "0-0") eq workingPartition)
      verify(epochAContext, never).reply(ArgumentMatchers.any())

      // A's close still runs to completion and publishes its result after B has timed out.
      releasePendingWrite()
      val epochACaptor = ArgumentCaptor.forClass(classOf[CommitFilesResponse])
      verify(epochAContext, timeout(5000)).reply(epochACaptor.capture())
      assert(epochACaptor.getValue.status == StatusCode.SUCCESS)
      assert(epochACaptor.getValue.committedPrimaryIds == ids)
      assert(worker.workerInfo.usedSlots() == 0)
      assert(controller.partitionLocationInfo.isEmpty)

      val fileInfo = worker.storageManager.getFileInfo(shuffleKey, workingPartition.getFileName)
      assert(fileInfo != null)
      val file = fileInfo.asInstanceOf[DiskFileInfo].getFile
      assert(Files.exists(file.toPath))
      assert(java.util.Arrays.equals(Files.readAllBytes(file.toPath), payload))
    } finally {
      releasePendingWrite()
      ThreadUtils.shutdown(controller.commitThreadPool)
      ThreadUtils.shutdown(worker.cleanThreadPool)
    }
  }

  test("owner timeout does not publish a late success to a waiting duplicate") {
    val controller = initCommitTest(2)
    val timeoutTasks = captureCommitTimeouts(controller)
    val shuffleKey = "app-1"
    val writer = mock[PartitionDataWriter]
    val workingPartition =
      registerCommitWriters(controller, Seq(writer)).head.asInstanceOf[WorkingPartition]
    val mountPoint = workingPartition.getStorageInfo.getMountPoint
    val closeStarted = new CountDownLatch(1)
    val continueClose = new CountDownLatch(1)
    Mockito.doAnswer(blockedClose(closeStarted, continueClose)).when(writer).close()
    worker.workerInfo.allocateSlots(shuffleKey, Map(mountPoint -> Integer.valueOf(1)).asJava)
    val ids = List("0-0").asJava
    val request = newCommitFilesRequest(0L).copy(primaryIds = ids)
    val ownerContext = mock[RpcCallContext]
    val duplicateContext = mock[RpcCallContext]
    try {
      controller.receiveAndReply(ownerContext)(request)
      assert(closeStarted.await(5, TimeUnit.SECONDS))
      controller.receiveAndReply(duplicateContext)(request.copy(epoch = 1L))
      assert(timeoutTasks.size() == 2)
      verify(ownerContext, never).reply(ArgumentMatchers.any())
      verify(duplicateContext, never).reply(ArgumentMatchers.any())
      assert(worker.workerInfo.usedSlots() == 1)
      assert(
        controller.partitionLocationInfo.getPrimaryLocation(shuffleKey, "0-0") eq workingPartition)

      timeoutTasks.get(0).run(mock[Timeout])
      val ownerResponse = ArgumentCaptor.forClass(classOf[CommitFilesResponse])
      verify(ownerContext, timeout(5000)).reply(ownerResponse.capture())
      assert(ownerResponse.getValue.status == StatusCode.COMMIT_FILE_EXCEPTION)
      assert(ownerResponse.getValue.failedPrimaryIds == ids)

      continueClose.countDown()
      // Wait for close to return and its late result to be discarded before checking the duplicate.
      ThreadUtils.shutdown(controller.commitThreadPool)
      assert(workingPartition.getCommitResult.join() == WriterCommitResult.Failed)
      val duplicateResponse = ArgumentCaptor.forClass(classOf[CommitFilesResponse])
      verify(duplicateContext, timeout(5000)).reply(duplicateResponse.capture())
      // The duplicate shares the failed writer result. It did not time out, so unlike the owner,
      // its failure is PARTIAL_SUCCESS rather than COMMIT_FILE_EXCEPTION.
      assert(duplicateResponse.getValue.status == StatusCode.PARTIAL_SUCCESS)
      assert(duplicateResponse.getValue.committedPrimaryIds.isEmpty)
      assert(duplicateResponse.getValue.failedPrimaryIds == ids)
      assert(controller.partitionLocationInfo.isEmpty)
      assert(worker.workerInfo.usedSlots() == 0)
    } finally {
      continueClose.countDown()
      ThreadUtils.shutdown(controller.commitThreadPool)
    }
  }

  Seq(
    ("no progress", Nil, Nil, List("0", "1")),
    ("empty and unfinished", Nil, List("0"), List("1")),
    ("committed and unfinished", List("0"), Nil, List("1")),
    ("all empty", Nil, List("0", "1"), Nil),
    ("all committed", List("0", "1"), Nil, Nil),
    ("committed and empty", List("0"), List("1"), Nil)).foreach {
    case (name, committed, empty, failed) =>
      test(s"commit response: $name") {
        val requested = List("0", "1").asJava
        val progress = new CommitFilesProgress(requested, requested, 1L)
        committed.foreach { id =>
          val partition = CommittedPartition(new StorageInfo(), RoaringBitmap.bitmapOf(0), 10L)
          progress.committedPrimaryPartitions.put(id, partition)
          progress.committedReplicaPartitions.put(id, partition)
        }
        progress.emptyFilePrimaryIds.addAll(empty.asJava)
        progress.emptyFileReplicaIds.addAll(empty.asJava)
        Seq(StatusCode.PARTIAL_SUCCESS, StatusCode.COMMIT_FILE_EXCEPTION).foreach { status =>
          val response = progress.buildResponse(status)
          val expectedStatus = if (failed.isEmpty) StatusCode.SUCCESS else status
          assert(response.status == expectedStatus)
          assert(response.committedPrimaryIds.asScala.toSet == committed.toSet)
          assert(response.committedReplicaIds.asScala.toSet == committed.toSet)
          assert(response.failedPrimaryIds == failed.asJava)
          assert(response.failedReplicaIds == failed.asJava)
          assert(response.committedPrimaryStorageInfos.keySet() == committed.toSet.asJava)
          assert(response.committedReplicaStorageInfos.keySet() == committed.toSet.asJava)
          assert(response.committedMapIdBitMap.keySet() == committed.toSet.asJava)
          assert(response.totalWritten == committed.size * 20L)
          assert(response.fileCount == committed.size * 2)
        }
      }
  }

  private def initCommitTest(commitThreads: Int = 2, sampleMetrics: Boolean = false): Controller = {
    val workerConf = new CelebornConf()
      .set(CelebornConf.WORKER_STORAGE_DIRS.key, "/tmp")
      .set(CelebornConf.WORKER_COMMIT_THREADS.key, commitThreads.toString)
    if (sampleMetrics) {
      workerConf.set(CelebornConf.METRICS_SAMPLE_RATE.key, "1.0")
    }
    worker = new Worker(workerConf, new WorkerArguments(Array(), workerConf))
    val controller = worker.controller
    controller.init(worker)
    ThreadUtils.shutdown(controller.commitFinishedChecker)
    controller
  }

  private def newCommitFilesRequest(epoch: Long): CommitFiles = {
    CommitFiles(
      "app",
      1,
      List.empty[String].asJava,
      List.empty[String].asJava,
      Array.empty[Int],
      epoch)
  }

  private def newInProcessCommitInfo(
      controller: Controller,
      shuffleKey: String,
      epoch: Long): CommitInfo = {
    val commitInfo = new CommitInfo
    commitInfo.status = CommitInfo.COMMIT_INPROCESS
    commitInfo.progress =
      new CommitFilesProgress(List.empty[String].asJava, List.empty[String].asJava, 0L)
    val epochCommitMap = JavaUtils.newConcurrentHashMap[Long, CommitInfo]()
    epochCommitMap.put(epoch, commitInfo)
    controller.shuffleCommitInfos.put(shuffleKey, epochCommitMap)
    commitInfo
  }

  private def registerExpiredWaiter(
      controller: Controller,
      shuffleKey: String,
      epoch: Long,
      context: RpcCallContext): ConcurrentHashMap[Long, (Long, RpcCallContext)] = {
    val epochWaitTimeMap = JavaUtils.newConcurrentHashMap[Long, (Long, RpcCallContext)]()
    controller.shuffleCommitTime.put(shuffleKey, epochWaitTimeMap)
    epochWaitTimeMap.put(
      epoch,
      (System.currentTimeMillis() - controller.shuffleCommitTimeout - 1000, context))
    epochWaitTimeMap
  }

  private def finishCommit(commitInfo: CommitInfo): Unit = {
    commitInfo.synchronized {
      commitInfo.response = CommitFilesResponse(
        StatusCode.SUCCESS,
        List.empty[String].asJava,
        List.empty[String].asJava,
        List.empty[String].asJava,
        List.empty[String].asJava)
      commitInfo.status = CommitInfo.COMMIT_FINISHED
    }
  }

  test("checkCommitTimeout keeps a newer waiter when a retry replaces the observed one") {
    val controller = initCommitTest(2)
    val shuffleKey = "app-1"
    val epoch = 0L
    val oldContext = mock[RpcCallContext]
    val newContext = mock[RpcCallContext]
    val priorContext = mock[RpcCallContext]
    val request = newCommitFilesRequest(epoch)
    val commitInfo = newInProcessCommitInfo(controller, shuffleKey, epoch)
    val epochWaitTimeMap = registerExpiredWaiter(controller, shuffleKey, epoch, oldContext)
    controller.receiveAndReply(priorContext)(request)
    val checkerThread =
      new Thread(() => controller.checkCommitTimeout(controller.shuffleCommitTime))
    try {
      commitInfo.synchronized {
        checkerThread.start()
        Eventually.eventually(Eventually.timeout(Span(5, Seconds))) {
          assert(checkerThread.getState == Thread.State.BLOCKED)
        }
        // Register the retry while the checker is blocked on the lock after reading oldContext.
        controller.receiveAndReply(newContext)(request)
      }
      checkerThread.join(5000)
      assert(!checkerThread.isAlive)

      val remainingWaiter = epochWaitTimeMap.get(epoch)
      assert(remainingWaiter != null)
      assert(remainingWaiter._2 eq newContext)
      assert(commitInfo.replacedWaiters.size() == 2)
      verify(oldContext, never).reply(ArgumentMatchers.any())
      verify(newContext, never).reply(ArgumentMatchers.any())
      verify(priorContext, never).reply(ArgumentMatchers.any())

      finishCommit(commitInfo)
      controller.checkCommitTimeout(controller.shuffleCommitTime)

      val response = ArgumentCaptor.forClass(classOf[CommitFilesResponse])
      Seq(oldContext, newContext, priorContext).foreach { context =>
        verify(context).reply(response.capture())
        assert(response.getValue.status == StatusCode.SUCCESS)
      }
      assert(commitInfo.replacedWaiters.isEmpty)
      assert(epochWaitTimeMap.isEmpty)
    } finally {
      checkerThread.interrupt()
      checkerThread.join(5000)
    }
  }

  test("CommitFilesFailCount counts every waiter receiving a failed timeout response") {
    val controller = initCommitTest(2)
    val shuffleKey = "app-1"
    val epoch = 0L
    val oldContext = mock[RpcCallContext]
    val priorContext = mock[RpcCallContext]
    val newContext = mock[RpcCallContext]
    val request = newCommitFilesRequest(epoch).copy(
      primaryIds = List("0").asJava,
      mapAttempts = Array(0))
    val commitInfo = newInProcessCommitInfo(controller, shuffleKey, epoch)
    commitInfo.progress =
      new CommitFilesProgress(List("0").asJava, List.empty[String].asJava, 0L)
    val epochWaitTimeMap = registerExpiredWaiter(controller, shuffleKey, epoch, oldContext)
    controller.receiveAndReply(priorContext)(request)
    controller.receiveAndReply(newContext)(request)
    assert(commitInfo.replacedWaiters.size() == 2)
    val before = worker.workerSource.getCounterCount(WorkerSource.COMMIT_FILES_FAIL_COUNT)

    controller.checkCommitTimeout(controller.shuffleCommitTime)

    val response = ArgumentCaptor.forClass(classOf[CommitFilesResponse])
    Seq(oldContext, priorContext, newContext).foreach { context =>
      verify(context).reply(response.capture())
    }
    assert(response.getAllValues.asScala.forall(_.status == StatusCode.COMMIT_FILE_EXCEPTION))
    assert(
      worker.workerSource.getCounterCount(WorkerSource.COMMIT_FILES_FAIL_COUNT) -
        before == 3L)
    assert(commitInfo.replacedWaiters.isEmpty)
    assert(epochWaitTimeMap.isEmpty)
  }

  test("CommitFilesFailCount counts once when one file fails and another times out") {
    val controller = initCommitTest(1)
    controller.timer = mock[HashedWheelTimer]
    val timeoutTask = captureCommitTimeout(controller)
    val shuffleKey = "app-1"
    val writers = Seq.fill(2)(mock[PartitionDataWriter])
    registerCommitWriters(controller, writers)
    when(writers.head.close()).thenThrow(new IOException("boom"))
    val closeStarted = new CountDownLatch(1)
    val blockClose = new CountDownLatch(1)
    Mockito.doAnswer(blockedClose(closeStarted, blockClose)).when(writers(1)).close()
    val mountPoint = worker.workerInfo.diskInfos.values().asScala.head.mountPoint
    worker.workerInfo.allocateSlots(shuffleKey, Map(mountPoint -> Integer.valueOf(2)).asJava)
    val before = worker.workerSource.getCounterCount(WorkerSource.COMMIT_FILES_FAIL_COUNT)
    val context = mock[RpcCallContext]
    try {
      val request = newCommitFilesRequest(0L).copy(primaryIds = List("0-0", "1-0").asJava)
      controller.receiveAndReply(context)(request)
      // One commit thread: by the time the second file starts, the IOException was handled.
      assert(closeStarted.await(5, TimeUnit.SECONDS))
      timeoutTask.getValue.run(mock[Timeout])
      val captor = ArgumentCaptor.forClass(classOf[CommitFilesResponse])
      verify(context, timeout(5000)).reply(captor.capture())
      assert(captor.getValue.status == StatusCode.COMMIT_FILE_EXCEPTION)
      assert(captor.getValue.failedPrimaryIds == List("0-0", "1-0").asJava)
      assert(
        worker.workerSource.getCounterCount(WorkerSource.COMMIT_FILES_FAIL_COUNT) -
          before == 1L)
    } finally {
      blockClose.countDown()
      ThreadUtils.shutdown(controller.commitThreadPool)
    }
  }

  test("commit timeout does not close queued files while the reply thread is blocked") {
    val controller = initCommitTest(1)
    controller.timer = mock[HashedWheelTimer]
    val timeoutTask = captureCommitTimeout(controller)

    val shuffleKey = "app-1"
    val writers = Seq.fill(2)(mock[PartitionDataWriter])
    val locations = registerCommitWriters(controller, writers)
    val mountPoint = locations.head.getStorageInfo.getMountPoint
    when(writers(1).close()).thenReturn(10L)
    val queuedFileInfo = worker.storageManager.createMemoryFileInfo(
      "app",
      1,
      locations(1).getFileName,
      UserIdentifier("tenant", "user"),
      PartitionType.REDUCE,
      partitionSplitEnabled = false)
    when(writers(1).getCurrentFileInfo).thenReturn(queuedFileInfo)
    worker.storageManager.registerMemoryPartitionWriter(writers(1), queuedFileInfo)
    val closeStarted = new CountDownLatch(1)
    val finishClose = new CountDownLatch(1)
    Mockito.doAnswer(blockedClose(closeStarted, finishClose)).when(writers(0)).close()
    worker.workerInfo.allocateSlots(shuffleKey, Map(mountPoint -> Integer.valueOf(2)).asJava)

    val replyStarted = new CountDownLatch(1)
    val releaseReply = new CountDownLatch(1)
    controller.asyncReplyPool.execute(new Runnable {
      override def run(): Unit = {
        replyStarted.countDown()
        releaseReply.await(30, TimeUnit.SECONDS)
      }
    })
    val context = mock[RpcCallContext]
    try {
      assert(replyStarted.await(5, TimeUnit.SECONDS))
      val request = newCommitFilesRequest(0L).copy(primaryIds = List("0-0", "1-0").asJava)
      controller.receiveAndReply(context)(request)
      // Partition 0 is already closing; partition 1 is still queued behind it.
      assert(closeStarted.await(5, TimeUnit.SECONDS))
      timeoutTask.getValue.run(mock[Timeout])
      finishClose.countDown()
      Eventually.eventually(Eventually.timeout(Span(5, Seconds))) {
        assert(controller.commitThreadPool.getQueue.isEmpty)
        assert(controller.commitThreadPool.getActiveCount == 0)
      }
      verify(writers(1), never).close()

      releaseReply.countDown()
      val responseCaptor = ArgumentCaptor.forClass(classOf[CommitFilesResponse])
      verify(context, timeout(5000)).reply(responseCaptor.capture())
      val response = responseCaptor.getValue
      assert(response.status == StatusCode.COMMIT_FILE_EXCEPTION)
      assert(response.committedPrimaryIds == List("0-0").asJava)
      assert(response.failedPrimaryIds == List("1-0").asJava)
      verify(writers(1), timeout(5000)).destroy(ArgumentMatchers.any(classOf[IOException]))
      verify(writers(0), never).destroy(ArgumentMatchers.any(classOf[IOException]))
      assert(controller.partitionLocationInfo.isEmpty)
      assert(worker.workerInfo.usedSlots() == 0)
    } finally {
      finishClose.countDown()
      releaseReply.countDown()
      ThreadUtils.shutdown(controller.commitThreadPool)
      ThreadUtils.shutdown(worker.cleanThreadPool)
    }
  }

  test("CommitFilesFailCount counts once when a location is missing") {
    val controller = initCommitTest(2)
    val shuffleKey = "app-1"
    val location =
      new PartitionLocation(0, 0, "localhost", 0, 0, 0, 0, PartitionLocation.Mode.PRIMARY)
    location.getStorageInfo.setMountPoint(
      worker.workerInfo.diskInfos.values().asScala.head.mountPoint)
    controller.partitionLocationInfo.addPrimaryPartitions(shuffleKey, List(location).asJava)
    val before = worker.workerSource.getCounterCount(WorkerSource.COMMIT_FILES_FAIL_COUNT)
    val context = mock[RpcCallContext]
    controller.receiveAndReply(context)(CommitFiles(
      "app",
      1,
      List("missing").asJava,
      List.empty[String].asJava,
      Array(0),
      0L))
    val captor = ArgumentCaptor.forClass(classOf[CommitFilesResponse])
    verify(context).reply(captor.capture())
    assert(captor.getValue.status == StatusCode.PARTIAL_SUCCESS)
    assert(captor.getValue.failedPrimaryIds == List("missing").asJava)
    assert(
      worker.workerSource.getCounterCount(WorkerSource.COMMIT_FILES_FAIL_COUNT) -
        before == 1L)
  }

  test("CommitFilesTime tracks overlapping commits from different epochs of the same shuffle") {
    val controller = initCommitTest(2, sampleMetrics = true)
    val timeoutTasks = captureCommitTimeouts(controller)

    val shuffleKey = "app-1"
    val writers = Seq.fill(2)(mock[PartitionDataWriter])
    val locations = registerCommitWriters(controller, writers)
    val mountPoint = locations.head.getStorageInfo.getMountPoint
    val epochACloseStarted = new CountDownLatch(1)
    val epochBCloseStarted = new CountDownLatch(1)
    val releaseEpochAClose = new CountDownLatch(1)
    val releaseEpochBClose = new CountDownLatch(1)
    Mockito.doAnswer(blockedClose(epochACloseStarted, releaseEpochAClose)).when(writers(0)).close()
    Mockito.doAnswer(blockedClose(epochBCloseStarted, releaseEpochBClose)).when(writers(1)).close()
    worker.workerInfo.allocateSlots(shuffleKey, Map(mountPoint -> Integer.valueOf(2)).asJava)

    def commitFilesTimerCount(): Long =
      worker.workerSource.timers()
        .find(_.name == WorkerSource.COMMIT_FILES_TIME).get.timer.getCount

    val before = commitFilesTimerCount()
    val failuresBefore = worker.workerSource.getCounterCount(WorkerSource.COMMIT_FILES_FAIL_COUNT)
    val epochAContext = mock[RpcCallContext]
    val epochBContext = mock[RpcCallContext]
    val epochAResponse = ArgumentCaptor.forClass(classOf[CommitFilesResponse])
    val epochBResponse = ArgumentCaptor.forClass(classOf[CommitFilesResponse])
    try {
      controller.receiveAndReply(epochAContext)(newCommitFilesRequest(0L).copy(primaryIds =
        List("0-0").asJava))
      assert(epochACloseStarted.await(5, TimeUnit.SECONDS))
      controller.receiveAndReply(epochBContext)(newCommitFilesRequest(1L).copy(primaryIds =
        List("1-0").asJava))
      assert(epochBCloseStarted.await(5, TimeUnit.SECONDS))
      assert(timeoutTasks.size() == 2)

      // A times out while B is still closing; each epoch must stop only its own timer.
      timeoutTasks.get(0).run(mock[Timeout])
      verify(epochAContext, timeout(5000)).reply(epochAResponse.capture())
      assert(epochAResponse.getValue.status == StatusCode.COMMIT_FILE_EXCEPTION)
      Eventually.eventually(Eventually.timeout(Span(15, Seconds))) {
        assert(commitFilesTimerCount() - before == 1L)
      }
      assert(
        worker.workerSource.getCounterCount(WorkerSource.COMMIT_FILES_FAIL_COUNT) -
          failuresBefore == 1L)
      verify(epochBContext, never).reply(ArgumentMatchers.any())
      releaseEpochBClose.countDown()
      verify(epochBContext, timeout(5000)).reply(epochBResponse.capture())
      assert(epochBResponse.getValue.status == StatusCode.SUCCESS)
      Eventually.eventually(Eventually.timeout(Span(15, Seconds))) {
        assert(commitFilesTimerCount() - before == 2L)
      }
      assert(
        worker.workerSource.getCounterCount(WorkerSource.COMMIT_FILES_FAIL_COUNT) -
          failuresBefore == 1L)
    } finally {
      releaseEpochAClose.countDown()
      releaseEpochBClose.countDown()
      ThreadUtils.shutdown(controller.commitThreadPool)
    }
  }

  private def captureCommitTimeout(controller: Controller): ArgumentCaptor[TimerTask] = {
    val timeoutTask = ArgumentCaptor.forClass(classOf[TimerTask])
    doReturn(mock[Timeout]).when(controller.timer).newTimeout(
      timeoutTask.capture(),
      ArgumentMatchers.anyLong(),
      ArgumentMatchers.any(classOf[TimeUnit]))
    timeoutTask
  }

  private def captureCommitTimeouts(controller: Controller): util.ArrayList[TimerTask] = {
    controller.timer = mock[HashedWheelTimer]
    val timeoutTasks = new util.ArrayList[TimerTask]()
    Mockito.when(controller.timer.newTimeout(
      ArgumentMatchers.any(classOf[TimerTask]),
      ArgumentMatchers.anyLong(),
      ArgumentMatchers.any(classOf[TimeUnit]))).thenAnswer(new Answer[Timeout] {
      override def answer(invocation: InvocationOnMock): Timeout = {
        timeoutTasks.add(invocation.getArgument[TimerTask](0))
        mock[Timeout]
      }
    })
    timeoutTasks
  }

  private def registerCommitWriters(
      controller: Controller,
      writers: Seq[PartitionDataWriter],
      mountPoint: String): Seq[PartitionLocation] = {
    val locations: Seq[PartitionLocation] = writers.zipWithIndex.map { case (writer, id) =>
      val location =
        new PartitionLocation(id, 0, "localhost", 0, 0, 0, 0, PartitionLocation.Mode.PRIMARY)
      location.getStorageInfo.setMountPoint(mountPoint)
      when(writer.getLocalMountPoint).thenReturn(mountPoint)
      when(writer.getStorageInfo).thenReturn(location.getStorageInfo)
      when(writer.getMapIdBitMap).thenReturn(RoaringBitmap.bitmapOf(0))
      new WorkingPartition(location, writer): PartitionLocation
    }
    controller.partitionLocationInfo.addPrimaryPartitions("app-1", locations.asJava)
    locations
  }

  private def registerCommitWriters(
      controller: Controller,
      writers: Seq[PartitionDataWriter]): Seq[PartitionLocation] =
    registerCommitWriters(
      controller,
      writers,
      worker.workerInfo.diskInfos.values().asScala.head.mountPoint)

  private def blockedClose(closeStarted: CountDownLatch, release: CountDownLatch): Answer[Long] =
    new Answer[Long] {
      override def answer(invocation: InvocationOnMock): Long = {
        closeStarted.countDown()
        assert(release.await(30, TimeUnit.SECONDS))
        10L
      }
    }

}
