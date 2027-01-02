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

package org.apache.celeborn.service.deploy.master

import java.io.IOException
import java.nio.file.Files
import java.util
import java.util.concurrent.{CompletableFuture, ConcurrentHashMap, CountDownLatch, Future}

import scala.collection.JavaConverters._

import org.apache.hadoop.fs.{FileSystem, Path}
import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.{mock, never, timeout, verify, verifyNoMoreInteractions, when}
import org.mockito.invocation.InvocationOnMock
import org.mockito.stubbing.Answer
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach}
import org.scalatest.concurrent.Eventually
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.time.{Seconds, Span}

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.meta.{DiskInfo, WorkerInfo}
import org.apache.celeborn.common.network.client.{RpcResponseCallback, TransportClient}
import org.apache.celeborn.common.protocol.{PbApplicationMetaRequest, PbCheckForWorkerTimeout, PbRegisterWorker, PbRequestWorkers, PbRequestWorkersResponse}
import org.apache.celeborn.common.protocol.StorageInfo
import org.apache.celeborn.common.protocol.message.ControlMessages.{ApplicationLostResponse, RequestSlots, RequestSlotsResponse, ReviseLostShuffles}
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.quota.ResourceConsumption
import org.apache.celeborn.common.rpc.{RpcAddress, RpcCallContext}
import org.apache.celeborn.common.rpc.netty.{NettyRpcEnv, RemoteNettyRpcCallContext}
import org.apache.celeborn.common.util.{CelebornExitKind, PbSerDeUtils, ThreadUtils}
import org.apache.celeborn.service.deploy.master.clustermeta.SingleMasterMetaManager

class MasterSuite extends AnyFunSuite
  with BeforeAndAfterAll
  with BeforeAndAfterEach
  with MasterClusterFeature {

  test("reject invalid application identifiers before scheduling application cleanup") {
    val master = mock(classOf[Master], org.mockito.Mockito.CALLS_REAL_METHODS)
    Seq(null, "", ".", "..", "../outside", "/outside", "app/child", "app\\child", "file:outside")
      .foreach { appId =>
        intercept[IllegalArgumentException] {
          master.handleApplicationLost(contextForClient(null), appId, "request")
        }
      }
  }

  test("application timeout retires recovered IDs and cleans only valid application directories") {
    val storageDir = "hdfs://test/warehouse"
    val conf = new CelebornConf(false)
      .set(CelebornConf.ACTIVE_STORAGE_TYPES.key, "HDFS")
      .set(CelebornConf.HDFS_DIR.key, storageDir)
    val workingDir = new Path(storageDir, conf.workerWorkingDir)
    val fs = mock(classOf[FileSystem])
    when(fs.exists(workingDir)).thenReturn(true)
    val master = mock(classOf[Master], org.mockito.Mockito.CALLS_REAL_METHODS)
    when(master.conf).thenReturn(conf)
    val statusSystem =
      new SingleMasterMetaManager(null, conf, null, mock(classOf[ApplicationMetricsSource]))
    when(master.statusSystem).thenReturn(statusSystem)
    val quota = mock(classOf[org.apache.celeborn.service.deploy.master.quota.QuotaManager])
    val executor = new java.util.concurrent.ThreadPoolExecutor(
      1,
      1,
      0L,
      java.util.concurrent.TimeUnit.MILLISECONDS,
      new java.util.concurrent.LinkedBlockingQueue[Runnable]()) {
      override def submit(task: Runnable): Future[_] = {
        task.run()
        CompletableFuture.completedFuture(null)
      }
    }
    def field(name: String, value: AnyRef): Unit = setField(master, name, value)
    field("nonEagerHandler", executor)
    field("dfsCleaner", executor)
    field("quotaManager", quota)
    field("workersAssignedToApp", new java.util.concurrent.ConcurrentHashMap[String, Object]())
    field("remoteStorageDirs", conf.remoteStorageDirs)
    field("hadoopFs", util.Collections.singletonMap(StorageInfo.Type.HDFS, fs))
    val validId = "app-1"
    val expiredIds = Seq("", "legacy:batch", "../old-app", validId)
    expiredIds.foreach { appId =>
      statusSystem.appHeartbeatTime.put(appId, 0L)
      statusSystem.registeredAppAndShuffles.put(
        appId,
        new java.util.HashSet[Integer](java.util.Arrays.asList(Int.box(1))))
    }
    val timeoutApps = classOf[Master].getDeclaredMethods
      .find(_.getName.endsWith("timeoutDeadApplications")).get
    timeoutApps.setAccessible(true)
    try {
      timeoutApps.invoke(master)
      assert(statusSystem.appHeartbeatTime.isEmpty)
      assert(statusSystem.registeredAppAndShuffles.isEmpty)
      timeoutApps.invoke(master)
      verify(fs).exists(workingDir)
      verify(fs).delete(new Path(workingDir, validId), true)
      verifyNoMoreInteractions(fs)
      expiredIds.foreach { appId =>
        verify(quota).handleAppLost(appId)
        verify(master).handleApplicationLost(
          org.mockito.ArgumentMatchers.isNull[RpcCallContext](),
          org.mockito.ArgumentMatchers.eq(appId),
          org.mockito.ArgumentMatchers.anyString())
      }
    } finally executor.shutdownNow()
  }

  test("an application that ends does not wait for DFS") {
    val conf = new CelebornConf(false)
      .set(CelebornConf.ACTIVE_STORAGE_TYPES.key, "HDFS")
      .set(CelebornConf.HDFS_DIR.key, "hdfs://test/warehouse")
    val responding = new CountDownLatch(1)
    val hanging = mock(classOf[FileSystem])
    when(hanging.exists(any[Path]())).thenAnswer(new Answer[Boolean] {
      override def answer(invocation: InvocationOnMock): Boolean = {
        responding.await()
        true
      }
    })
    val failing = mock(classOf[FileSystem])
    when(failing.exists(any[Path]())).thenThrow(new IOException("Connection refused"))
    val handler = ThreadUtils.newDaemonFixedThreadPool(1, "master-suite-handler")
    val cleaner = ThreadUtils.newDaemonFixedThreadPool(2, "master-suite-cleaner")
    try {
      Seq(hanging, failing).foreach { fs =>
        val master = mock(classOf[Master], org.mockito.Mockito.CALLS_REAL_METHODS)
        when(master.conf).thenReturn(conf)
        when(master.statusSystem).thenReturn(
          new SingleMasterMetaManager(null, conf, null, mock(classOf[ApplicationMetricsSource])))
        setField(master, "nonEagerHandler", handler)
        setField(master, "dfsCleaner", cleaner)
        setField(
          master,
          "quotaManager",
          mock(classOf[org.apache.celeborn.service.deploy.master.quota.QuotaManager]))
        setField(master, "workersAssignedToApp", new ConcurrentHashMap[String, Object]())
        setField(master, "remoteStorageDirs", conf.remoteStorageDirs)
        setField(master, "hadoopFs", util.Collections.singletonMap(StorageInfo.Type.HDFS, fs))
        val context = mock(classOf[RpcCallContext])
        master.handleApplicationLost(context, "app-1", "request")
        verify(context, timeout(10000)).reply(ApplicationLostResponse(StatusCode.SUCCESS))
      }
      // The cleanup still happens.
      responding.countDown()
      verify(hanging, timeout(10000)).delete(
        new Path(new Path("hdfs://test/warehouse", conf.workerWorkingDir), "app-1"),
        true)
    } finally {
      responding.countDown()
      handler.shutdownNow()
      cleaner.shutdownNow()
    }
  }

  test("a queued DFS cleanup keeps the directory of an application that is registered again") {
    val conf = new CelebornConf(false)
      .set(CelebornConf.ACTIVE_STORAGE_TYPES.key, "HDFS")
      .set(CelebornConf.HDFS_DIR.key, "hdfs://test/warehouse")
    val appDir = new Path(new Path("hdfs://test/warehouse", conf.workerWorkingDir), "app-1")
    val fs = mock(classOf[FileSystem])
    when(fs.exists(any[Path]())).thenReturn(true)
    val handler = ThreadUtils.newDaemonFixedThreadPool(1, "master-suite-handler")
    val cleaner = ThreadUtils.newDaemonFixedThreadPool(1, "master-suite-cleaner")
    val cleanerHeld = new CountDownLatch(1)
    try {
      val master = mock(classOf[Master], org.mockito.Mockito.CALLS_REAL_METHODS)
      val statusSystem =
        new SingleMasterMetaManager(null, conf, null, mock(classOf[ApplicationMetricsSource]))
      when(master.conf).thenReturn(conf)
      when(master.statusSystem).thenReturn(statusSystem)
      setField(master, "nonEagerHandler", handler)
      setField(master, "dfsCleaner", cleaner)
      setField(
        master,
        "quotaManager",
        mock(classOf[org.apache.celeborn.service.deploy.master.quota.QuotaManager]))
      setField(master, "workersAssignedToApp", new ConcurrentHashMap[String, Object]())
      setField(master, "remoteStorageDirs", conf.remoteStorageDirs)
      setField(master, "hadoopFs", util.Collections.singletonMap(StorageInfo.Type.HDFS, fs))
      def register(shuffleId: Int): Unit =
        statusSystem.handleRequestSlots(
          s"app-1-$shuffleId",
          "host",
          new util.HashMap[String, util.Map[String, Integer]](),
          s"request-$shuffleId")
      def end(): Unit = {
        val context = mock(classOf[RpcCallContext])
        master.handleApplicationLost(context, "app-1", "request")
        verify(context, timeout(10000)).reply(ApplicationLostResponse(StatusCode.SUCCESS))
      }
      def awaitCleaner(): Unit = {
        // The reply is sent before the cleanup is queued, so wait for both threads.
        handler.submit(new Runnable { override def run(): Unit = () }).get()
        cleaner.submit(new Runnable { override def run(): Unit = () }).get()
      }

      register(1)
      cleaner.submit(new Runnable { override def run(): Unit = cleanerHeld.await() })
      end()
      register(2)
      cleanerHeld.countDown()
      awaitCleaner()
      verify(fs, never()).delete(any[Path](), any[Boolean]())

      // The directory is deleted when the application ends for good.
      end()
      awaitCleaner()
      verify(fs).delete(appDir, true)
    } finally {
      cleanerHeld.countDown()
      handler.shutdownNow()
      cleaner.shutdownNow()
    }
  }

  test("the DFS cleanup stops before the file systems are closed") {
    withRetryOnPortBindException { () =>
      val conf = new CelebornConf()
        .set(CelebornConf.HA_ENABLED.key, "false")
        .set(CelebornConf.HA_MASTER_RATIS_STORAGE_DIR.key, getTmpDir())
        .set(CelebornConf.MASTER_HTTP_HOST.key, "127.0.0.1")
        .set(CelebornConf.MASTER_HTTP_PORT.key, selectRandomPort().toString)
      val args = Array("-h", "localhost", "-p", selectRandomPort().toString)
      val master = new Master(conf, new MasterArguments(args, conf))
      try {
        val field = classOf[Master].getDeclaredFields.find(_.getName.endsWith("dfsCleaner")).get
        field.setAccessible(true)
        val cleaner = field.get(master).asInstanceOf[java.util.concurrent.ExecutorService]
        val started = new CountDownLatch(1)
        val interrupted = new CountDownLatch(1)
        cleaner.submit(new Runnable {
          override def run(): Unit = {
            started.countDown()
            try Thread.sleep(60000)
            catch { case _: InterruptedException => interrupted.countDown() }
          }
        })
        started.await()
        val closedAfterCleaner =
          new java.util.concurrent.atomic.AtomicReference[java.lang.Boolean]()
        val fs = mock(classOf[FileSystem])
        when(fs.close()).thenAnswer(new Answer[Unit] {
          override def answer(invocation: InvocationOnMock): Unit =
            closedAfterCleaner.set(cleaner.isShutdown)
        })
        setField(master, "hadoopFs", util.Collections.singletonMap(StorageInfo.Type.HDFS, fs))
        // onStart runs on the dispatcher, and onStop skips the cleanup before it.
        val threadsStarted =
          classOf[Master].getDeclaredFields.find(_.getName.endsWith("threadsStarted")).get
        threadsStarted.setAccessible(true)
        Eventually.eventually(Eventually.timeout(Span(30, Seconds))) {
          assert(threadsStarted.getBoolean(master))
        }
        master.onStop()
        assert(closedAfterCleaner.get() == java.lang.Boolean.TRUE)
        assert(interrupted.await(10, java.util.concurrent.TimeUnit.SECONDS))
      } finally {
        master.stop(CelebornExitKind.EXIT_IMMEDIATELY)
        master.rpcEnv.shutdown()
      }
    }
  }

  private def setField(master: Master, name: String, value: AnyRef): Unit = {
    val field = classOf[Master].getDeclaredFields.find(x =>
      x.getName == name || x.getName.endsWith("$$" + name)).get
    field.setAccessible(true)
    field.set(master, value)
  }

  // Builds a remote call context whose connection is authenticated as `clientId`;
  // null models a connection when authentication is disabled or an internal worker connection.
  private def contextForClient(clientId: String): RemoteNettyRpcCallContext = {
    val client = mock(classOf[TransportClient])
    when(client.getClientId).thenReturn(clientId)
    new RemoteNettyRpcCallContext(
      mock(classOf[NettyRpcEnv]),
      mock(classOf[RpcResponseCallback]),
      RpcAddress("localhost", 1234),
      client)
  }

  private def requestWorkers(
      master: Master,
      request: PbRequestWorkers): PbRequestWorkersResponse = {
    val context = mock(classOf[RpcCallContext])
    val captor = ArgumentCaptor.forClass(classOf[Any])
    master.handleRequestWorkers(context, request)
    verify(context).reply(captor.capture())
    captor.getValue.asInstanceOf[PbRequestWorkersResponse]
  }

  def getTmpDir(): String = {
    val tmpDir = Files.createTempDirectory(null).toFile
    tmpDir.deleteOnExit()
    tmpDir.getAbsolutePath
  }

  test("test single node startup functionality") {
    withRetryOnPortBindException { () =>
      val conf = new CelebornConf()
      val randomMasterPort = selectRandomPort()
      val randomHttpPort = selectRandomPort()
      conf.set(CelebornConf.HA_ENABLED.key, "false")
      conf.set(CelebornConf.HA_MASTER_RATIS_STORAGE_DIR.key, getTmpDir())
      conf.set(CelebornConf.WORKER_STORAGE_DIRS.key, getTmpDir())
      conf.set(CelebornConf.METRICS_ENABLED.key, "true")
      conf.set(CelebornConf.MASTER_HTTP_HOST.key, "127.0.0.1")
      conf.set(CelebornConf.MASTER_HTTP_PORT.key, randomHttpPort.toString)

      val args = Array("-h", "localhost", "-p", randomMasterPort.toString)

      val masterArgs = new MasterArguments(args, conf)
      val master = new Master(conf, masterArgs)
      ThreadUtils.newThread(
        new Runnable {
          override def run(): Unit = {
            master.initialize()
          }
        },
        "master-init-thread").start()
      Thread.sleep(5000L)
      master.stop(CelebornExitKind.EXIT_IMMEDIATELY)
      master.rpcEnv.shutdown()
    }
  }

  test("test dedicated internal port receives") {
    withRetryOnPortBindException { () =>
      val conf = new CelebornConf()
      val randomMasterPort = selectRandomPort()
      val randomHttpPort = selectRandomPort()
      val randomInternalPort = selectRandomPort()
      conf.set(CelebornConf.HA_ENABLED.key, "false")
      conf.set(CelebornConf.HA_MASTER_RATIS_STORAGE_DIR.key, getTmpDir())
      conf.set(CelebornConf.WORKER_STORAGE_DIRS.key, getTmpDir())
      conf.set(CelebornConf.METRICS_ENABLED.key, "true")
      conf.set(CelebornConf.INTERNAL_PORT_ENABLED.key, "true")
      conf.set(CelebornConf.MASTER_HTTP_PORT.key, randomHttpPort.toString)

      val args = Array(
        "-h",
        "localhost",
        "-p",
        randomMasterPort.toString,
        "--internal-port",
        randomInternalPort.toString)

      val masterArgs = new MasterArguments(args, conf)
      val master = new Master(conf, masterArgs)
      ThreadUtils.newThread(
        new Runnable {
          override def run(): Unit = {
            master.initialize()
          }
        },
        "master-init-thread").start()
      Thread.sleep(5000L)
      master.receive.applyOrElse(
        PbCheckForWorkerTimeout.newBuilder().build(),
        (_: Any) => fail("Unexpected message"))
      master.internalRpcEndpoint.receive.applyOrElse(
        PbCheckForWorkerTimeout.newBuilder().build(),
        (_: Any) => fail("Unexpected message"))

      master.internalRpcEndpoint.receiveAndReply(
        mock(classOf[org.apache.celeborn.common.rpc.RpcCallContext])).applyOrElse(
        PbRegisterWorker.newBuilder().build(),
        (_: Any) => fail("Unexpected message"))
      master.stop(CelebornExitKind.EXIT_IMMEDIATELY)
      master.rpcEnv.shutdown()
      master.internalRpcEnvInUse.shutdown()
    }
  }

  test("test master worker host allow and deny pattern") {
    val conf = new CelebornConf()
    val randomMasterPort = selectRandomPort()
    val randomHttpPort = selectRandomPort()
    conf.set(CelebornConf.HA_ENABLED.key, "false")
    conf.set(CelebornConf.HA_MASTER_RATIS_STORAGE_DIR.key, getTmpDir())
    conf.set(CelebornConf.WORKER_STORAGE_DIRS.key, getTmpDir())
    conf.set(CelebornConf.METRICS_ENABLED.key, "true")
    conf.set(CelebornConf.MASTER_HTTP_HOST.key, "127.0.0.1")
    conf.set(CelebornConf.MASTER_HTTP_PORT.key, randomHttpPort.toString)
    conf.set(CelebornConf.ALLOW_WORKER_HOST_PATTERN.key, ".*\\.k8s\\.io$")
    conf.set(CelebornConf.DENY_WORKER_HOST_PATTERN.key, "^deny\\.k8s\\.io$")

    val args = Array("-h", "localhost", "-p", randomMasterPort.toString)

    val masterArgs = new MasterArguments(args, conf)
    var master = new Master(conf, masterArgs)
    assert(master.workerHostAllowedToRegister("test.k8s.io"))
    assert(!master.workerHostAllowedToRegister("test.k8s.io.com"))
    assert(!master.workerHostAllowedToRegister("test.example.com"))
    assert(!master.workerHostAllowedToRegister("deny.k8s.io"))
    master.rpcEnv.shutdown()

    conf.unset(CelebornConf.ALLOW_WORKER_HOST_PATTERN)
    master = new Master(conf, masterArgs)
    assert(master.workerHostAllowedToRegister("test.k8s.io"))
    assert(master.workerHostAllowedToRegister("test.k8s.io.com"))
    assert(master.workerHostAllowedToRegister("test.example.com"))
    assert(!master.workerHostAllowedToRegister("deny.k8s.io"))
    master.rpcEnv.shutdown()

    conf.unset(CelebornConf.DENY_WORKER_HOST_PATTERN)
    master = new Master(conf, masterArgs)
    assert(master.workerHostAllowedToRegister("test.k8s.io"))
    assert(master.workerHostAllowedToRegister("test.k8s.io.com"))
    assert(master.workerHostAllowedToRegister("test.example.com"))
    assert(master.workerHostAllowedToRegister("deny.k8s.io"))
    master.rpcEnv.shutdown()
  }

  test("handleRequestSlots replies WORKER_EXCLUDED and does not throw when no workers available") {
    val conf = new CelebornConf()
    val randomMasterPort = selectRandomPort()
    val randomHttpPort = selectRandomPort()
    conf.set(CelebornConf.HA_ENABLED.key, "false")
    conf.set(CelebornConf.MASTER_HTTP_HOST.key, "127.0.0.1")
    conf.set(CelebornConf.MASTER_HTTP_PORT.key, randomHttpPort.toString)

    val args = Array("-h", "localhost", "-p", randomMasterPort.toString)
    val masterArgs = new MasterArguments(args, conf)
    val master = new Master(conf, masterArgs)

    // No workers registered — availableWorkers is empty
    val requestSlots = RequestSlots(
      "app1",
      0,
      new util.ArrayList[Integer](),
      "localhost",
      shouldReplicate = false,
      shouldRackAware = false,
      new UserIdentifier("tenant", "user"),
      maxWorkers = 0,
      availableStorageTypes = 0)

    val context = mock(classOf[RpcCallContext])
    val captor = ArgumentCaptor.forClass(classOf[Any])

    // Should not throw IllegalArgumentException
    master.handleRequestSlots(context, requestSlots)

    verify(context).reply(captor.capture())
    val response = captor.getValue.asInstanceOf[RequestSlotsResponse]
    assert(response.status === StatusCode.WORKER_EXCLUDED)

    master.rpcEnv.shutdown()
  }

  test("handleRequestWorkers returns one failure when no workers are available") {
    val conf = new CelebornConf()
    conf.set(CelebornConf.HA_ENABLED.key, "false")
    conf.set(CelebornConf.MASTER_HTTP_PORT.key, selectRandomPort().toString)
    val masterArgs = new MasterArguments(
      Array("-h", "localhost", "-p", selectRandomPort().toString),
      conf)
    val master = new Master(conf, masterArgs)
    val request = PbRequestWorkers.newBuilder()
      .setApplicationId("app1")
      .setUserIdentifier(
        PbSerDeUtils.toPbUserIdentifier(new UserIdentifier("tenant", "user")))
      .setMaxWorkers(10)
      .build()
    val response = requestWorkers(master, request)
    assert(StatusCode.fromValue(response.getStatus) === StatusCode.WORKER_EXCLUDED)
    assert(response.getWorkersCount === 0)
    master.rpcEnv.shutdown()
  }

  test("handleRequestWorkers applies limits without allocating slots") {
    val conf = new CelebornConf()
    conf.set(CelebornConf.HA_ENABLED.key, "false")
    conf.set(CelebornConf.MASTER_HTTP_PORT.key, selectRandomPort().toString)
    conf.set(CelebornConf.MASTER_SPLIT_SLOT_ASSIGN_MAX_WORKERS.key, "2")
    val masterArgs = new MasterArguments(
      Array("-h", "localhost", "-p", selectRandomPort().toString),
      conf)
    val master = new Master(conf, masterArgs)
    val workers = (1 to 4).map { index =>
      val worker =
        new WorkerInfo(s"host$index", 1000 + index, 2000 + index, 3000 + index, 4000 + index)
      worker.networkLocation = s"/rack-$index"
      worker
    }
    master.statusSystem.availableWorkers.addAll(workers.asJava)
    val registeredShufflesBefore = master.statusSystem.registeredAppAndShuffles.size()
    val request = PbRequestWorkers.newBuilder()
      .setApplicationId("app1")
      .setUserIdentifier(
        PbSerDeUtils.toPbUserIdentifier(new UserIdentifier("tenant", "user")))
      .setMaxWorkers(3)
      .setAvailableStorageTypes(StorageInfo.MEMORY_MASK)
      .build()
    val response = requestWorkers(master, request)
    val responseWorkers =
      response.getWorkersList.asScala.map(PbSerDeUtils.fromPbWorkerInfo).toSet
    assert(StatusCode.fromValue(response.getStatus) === StatusCode.SUCCESS)
    assert(responseWorkers.size === 2)
    assert(responseWorkers.subsetOf(workers.toSet))
    val networkLocationsByHost = workers.map(worker => worker.host -> worker.networkLocation).toMap
    response.getWorkersList.asScala.foreach { worker =>
      assert(worker.getNetworkLocation === networkLocationsByHost(worker.getHost))
    }
    assert(master.statusSystem.registeredAppAndShuffles.size() === registeredShufflesBefore)

    val defaultLimitResponse = requestWorkers(master, request.toBuilder.setMaxWorkers(0).build())
    assert(StatusCode.fromValue(defaultLimitResponse.getStatus) === StatusCode.SUCCESS)
    assert(defaultLimitResponse.getWorkersCount === 2)

    val singleWorkerResponse = requestWorkers(master, request.toBuilder.setMaxWorkers(1).build())
    assert(StatusCode.fromValue(singleWorkerResponse.getStatus) === StatusCode.SUCCESS)
    assert(singleWorkerResponse.getWorkersCount === 1)

    val replicatedResponse = requestWorkers(
      master,
      request.toBuilder
        .setMaxWorkers(1)
        .setShouldReplicate(true)
        .build())
    assert(StatusCode.fromValue(replicatedResponse.getStatus) === StatusCode.SUCCESS)
    assert(replicatedResponse.getWorkersCount === 2)

    val excludedWorkers = workers.take(3)
    val excludedResponse = requestWorkers(
      master,
      request.toBuilder
        .addAllExcludedWorkerSet(
          excludedWorkers.map(PbSerDeUtils.toPbWorkerInfo(_, true, true)).asJava)
        .build())
    assert(StatusCode.fromValue(excludedResponse.getStatus) === StatusCode.SUCCESS)
    assert(
      excludedResponse.getWorkersList.asScala.map(PbSerDeUtils.fromPbWorkerInfo).toSet ===
        workers.drop(3).toSet)

    val partialReplicaResponse = requestWorkers(
      master,
      request.toBuilder
        .setShouldReplicate(true)
        .addAllExcludedWorkerSet(
          excludedWorkers.map(PbSerDeUtils.toPbWorkerInfo(_, true, true)).asJava)
        .build())
    assert(
      StatusCode.fromValue(partialReplicaResponse.getStatus) ===
        StatusCode.SUCCESS)
    assert(partialReplicaResponse.getWorkersCount === 1)

    val taggedResponse =
      requestWorkers(master, request.toBuilder.setTagsExpr("missing-tag").build())
    assert(StatusCode.fromValue(taggedResponse.getStatus) === StatusCode.WORKER_EXCLUDED)
    assert(taggedResponse.getWorkersCount === 0)

    master.rpcEnv.shutdown()
  }

  test("handleRequestWorkers applies storage eligibility") {
    val conf = new CelebornConf()
    conf.set(CelebornConf.HA_ENABLED.key, "false")
    conf.set(CelebornConf.MASTER_HTTP_PORT.key, selectRandomPort().toString)
    val masterArgs = new MasterArguments(
      Array("-h", "localhost", "-p", selectRandomPort().toString),
      conf)
    val master = new Master(conf, masterArgs)

    def workerWithDisk(host: String, port: Int): WorkerInfo = {
      val disk = new DiskInfo("/disk", 1024L, 0L, 0L, 0L, StorageInfo.Type.HDD)
      val disks = new util.HashMap[String, DiskInfo]()
      disks.put(disk.mountPoint, disk)
      new WorkerInfo(
        host,
        port,
        port + 1,
        port + 2,
        port + 3,
        port + 4,
        disks,
        new util.HashMap[UserIdentifier, ResourceConsumption]())
    }

    val diskWorker = workerWithDisk("disk", 1000)
    val disklessWorker = new WorkerInfo("diskless", 2000, 2001, 2002, 2003)
    val workers = Seq(diskWorker, disklessWorker)
    master.statusSystem.availableWorkers.addAll(workers.asJava)

    val request = PbRequestWorkers.newBuilder()
      .setApplicationId("app1")
      .setUserIdentifier(
        PbSerDeUtils.toPbUserIdentifier(new UserIdentifier("tenant", "user")))
      .setMaxWorkers(10)
      .build()

    val localResponse = requestWorkers(
      master,
      request.toBuilder
        .setAvailableStorageTypes(StorageInfo.LOCAL_DISK_MASK)
        .build())
    assert(StatusCode.fromValue(localResponse.getStatus) === StatusCode.SUCCESS)
    assert(localResponse.getWorkersList.asScala.map(_.getHost).toSet === Set(diskWorker.host))

    val noLocalDiskResponse = requestWorkers(
      master,
      request.toBuilder
        .setAvailableStorageTypes(StorageInfo.LOCAL_DISK_MASK)
        .addExcludedWorkerSet(PbSerDeUtils.toPbWorkerInfo(diskWorker, true, true))
        .build())
    assert(StatusCode.fromValue(noLocalDiskResponse.getStatus) === StatusCode.SLOT_NOT_AVAILABLE)
    assert(noLocalDiskResponse.getWorkersCount === 0)

    val remoteResponse = requestWorkers(
      master,
      request.toBuilder
        .setAvailableStorageTypes(StorageInfo.HDFS_MASK)
        .build())
    assert(StatusCode.fromValue(remoteResponse.getStatus) === StatusCode.SUCCESS)
    assert(remoteResponse.getWorkersList.asScala.map(_.getHost).toSet === workers.map(_.host).toSet)

    val mixedResponse = requestWorkers(
      master,
      request.toBuilder
        .setAvailableStorageTypes(StorageInfo.MEMORY_MASK | StorageInfo.LOCAL_DISK_MASK)
        .build())
    assert(StatusCode.fromValue(mixedResponse.getStatus) === StatusCode.SUCCESS)
    assert(mixedResponse.getWorkersList.asScala.map(_.getHost).toSet === Set(diskWorker.host))

    master.rpcEnv.shutdown()
  }

  test("PbApplicationMetaRequest rejects a caller requesting another application's secret") {
    val conf = new CelebornConf()
    val randomMasterPort = selectRandomPort()
    val randomHttpPort = selectRandomPort()
    conf.set(CelebornConf.HA_ENABLED.key, "false")
    conf.set(CelebornConf.MASTER_HTTP_HOST.key, "127.0.0.1")
    conf.set(CelebornConf.MASTER_HTTP_PORT.key, randomHttpPort.toString)

    val args = Array("-h", "localhost", "-p", randomMasterPort.toString)
    val masterArgs = new MasterArguments(args, conf)
    val master = new Master(conf, masterArgs)

    val request = PbApplicationMetaRequest.newBuilder().setAppId("victim-app").build()
    val unhandled = (_: Any) => fail("PbApplicationMetaRequest was not handled")

    try {
      // An application authenticated as "attacker-app" on the external port must not
      // be able to read "victim-app"'s secret.
      val e = intercept[IllegalStateException] {
        master.receiveAndReply(contextForClient("attacker-app")).applyOrElse(request, unhandled)
      }
      assert(e.getMessage.contains("not authorized for application victim-app"))

      // A worker carries no client id, so the guard is a no-op and the request is served.
      master.receiveAndReply(contextForClient(null)).applyOrElse(request, unhandled)
    } finally {
      master.rpcEnv.shutdown()
    }
  }

  test("PbReviseLostShuffles authorizes application metadata changes") {
    val conf = new CelebornConf()
    val randomMasterPort = selectRandomPort()
    val randomHttpPort = selectRandomPort()
    conf.set(CelebornConf.HA_ENABLED.key, "false")
    conf.set(CelebornConf.MASTER_HTTP_HOST.key, "127.0.0.1")
    conf.set(CelebornConf.MASTER_HTTP_PORT.key, randomHttpPort.toString)

    val args = Array("-h", "localhost", "-p", randomMasterPort.toString)
    val masterArgs = new MasterArguments(args, conf)
    val master = new Master(conf, masterArgs)

    val victimApp = "revise-victim-app"
    val ownRequest = ReviseLostShuffles(
      victimApp,
      util.Arrays.asList[Integer](1),
      "own-request")
    val crossAppRequest = ReviseLostShuffles(
      victimApp,
      util.Arrays.asList[Integer](2),
      "cross-app-request")
    val authDisabledApp = "auth-disabled-app"
    val authDisabledRequest = ReviseLostShuffles(
      authDisabledApp,
      util.Arrays.asList[Integer](3),
      "auth-disabled-request")
    val unhandled = (_: Any) => fail("PbReviseLostShuffles was not handled")

    try {
      master.receiveAndReply(contextForClient(victimApp)).applyOrElse(ownRequest, unhandled)
      val victimShuffles = master.statusSystem.registeredAppAndShuffles.get(victimApp)
      assert(victimShuffles.size() == 1)
      assert(victimShuffles.contains(1))

      val e = intercept[IllegalStateException] {
        master.receiveAndReply(contextForClient("attacker-app"))
          .applyOrElse(crossAppRequest, unhandled)
      }
      assert(e.getMessage.contains(s"not authorized for application $victimApp"))
      assert(victimShuffles.size() == 1)
      assert(!victimShuffles.contains(2))

      // Authentication-disabled connections have no client id, so existing behavior is preserved.
      master.receiveAndReply(contextForClient(null)).applyOrElse(authDisabledRequest, unhandled)
      val authDisabledShuffles =
        master.statusSystem.registeredAppAndShuffles.get(authDisabledApp)
      assert(authDisabledShuffles.size() == 1)
      assert(authDisabledShuffles.contains(3))
    } finally {
      master.rpcEnv.shutdown()
    }
  }
}
