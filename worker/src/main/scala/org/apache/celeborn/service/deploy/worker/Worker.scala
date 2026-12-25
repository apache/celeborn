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
import java.util
import java.util.{HashSet => JHashSet, Locale, Map => JMap, UUID}
import java.util.concurrent._
import java.util.concurrent.atomic.{AtomicBoolean, AtomicIntegerArray}
import java.util.function.LongSupplier

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

import com.google.common.annotations.VisibleForTesting
import io.netty.util.HashedWheelTimer

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.CelebornConf._
import org.apache.celeborn.common.client.MasterClient
import org.apache.celeborn.common.decommission.DecommissionSignalChecker
import org.apache.celeborn.common.exception.CelebornException
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.meta.{DiskInfo, WorkerInfo, WorkerPartitionLocationInfo}
import org.apache.celeborn.common.metrics.{MetricsSystem, WorkerStats}
import org.apache.celeborn.common.metrics.source.{JVMCPUSource, JVMSource, ResourceConsumptionSource, Role, SystemMiscSource, ThreadPoolSource}
import org.apache.celeborn.common.network.{CelebornRackResolver, TransportContext}
import org.apache.celeborn.common.network.protocol.TransportMessagesHelper
import org.apache.celeborn.common.network.sasl.SaslServerBootstrap
import org.apache.celeborn.common.network.server.{TransportServer, TransportServerBootstrap}
import org.apache.celeborn.common.network.util.TransportConf
import org.apache.celeborn.common.protocol.{PartitionType, PbRegisterWorkerResponse, PbWorkerLostResponse, RpcNameConstants, TransportModuleConstants, WorkerEventType}
import org.apache.celeborn.common.protocol.PbWorkerStatus.State
import org.apache.celeborn.common.protocol.message.ControlMessages._
import org.apache.celeborn.common.quota.ResourceConsumption
import org.apache.celeborn.common.rpc._
import org.apache.celeborn.common.rpc.{RpcSecurityContextBuilder, ServerSaslContextBuilder}
import org.apache.celeborn.common.util.{CelebornExitKind, CollectionUtils, JavaUtils, ShutdownHookManager, SignalUtils, ThreadUtils, Utils}
// Can Remove this if celeborn don't support scala211 in future
import org.apache.celeborn.common.util.FunctionConverter._
import org.apache.celeborn.server.common.{HttpService, Service}
import org.apache.celeborn.service.deploy.worker.congestcontrol.CongestionController
import org.apache.celeborn.service.deploy.worker.decommission.DecommissionSignalMonitor
import org.apache.celeborn.service.deploy.worker.memory.{ChannelsLimiter, MemoryManager}
import org.apache.celeborn.service.deploy.worker.memory.MemoryManager.ServingState
import org.apache.celeborn.service.deploy.worker.metrics.{ScaleMetricCollector, ScaleMetricCollectorContext}
import org.apache.celeborn.service.deploy.worker.monitor.JVMQuake
import org.apache.celeborn.service.deploy.worker.profiler.JVMProfiler
import org.apache.celeborn.service.deploy.worker.storage.{PartitionFilesSorter, StorageManager}

private[celeborn] class Worker(
    override val conf: CelebornConf,
    val workerArgs: WorkerArguments)
  extends HttpService with Logging {

  @volatile private var stopped = false

  override def serviceName: String = Service.WORKER

  override val metricsSystem: MetricsSystem =
    MetricsSystem.createMetricsSystem(serviceName, conf)
  val workerSource = new WorkerSource(conf)
  val resourceConsumptionSource =
    new ResourceConsumptionSource(conf, Role.WORKER)
  private val threadPoolSource = ThreadPoolSource(conf, Role.WORKER)
  private val jvmSource = new JVMSource(conf, Role.WORKER)
  private val jvmCpuSource = new JVMCPUSource(conf, Role.WORKER)
  private val systemMiscSource = new SystemMiscSource(conf, Role.WORKER)
  metricsSystem.registerSource(workerSource)
  metricsSystem.registerSource(threadPoolSource)
  metricsSystem.registerSource(resourceConsumptionSource)
  metricsSystem.registerSource(jvmSource)
  metricsSystem.registerSource(jvmCpuSource)
  metricsSystem.registerSource(systemMiscSource)

  private val topAppResourceConsumptionCount = conf.metricsWorkerAppTopResourceConsumptionCount
  private val topAppResourceConsumptionBytesWrittenThreshold =
    conf.metricsWorkerAppTopResourceConsumptionBytesWrittenThreshold
  private val topApplicationUserIdentifiers =
    JavaUtils.newConcurrentHashMap[String, UserIdentifier]()

  val workerStatusManager = new WorkerStatusManager(conf)
  // Created at the start of initialize() so a failing constructor never leaks the checker, while a
  // misconfigured checker still fails startup before the worker registers with the master.
  @volatile private[worker] var decommissionSignalMonitor: DecommissionSignalMonitor = _
  private val authEnabled = conf.authEnabled
  private val secretRegistry = new WorkerSecretRegistryImpl(conf.workerApplicationRegistryCacheSize)

  private val hasHDFSStorage = conf.hasHDFSStorage
  private val hasS3Storage = conf.hasS3Storage
  private val hasOssStorage = conf.hasOssStorage

  if (conf.logCelebornConfEnabled) {
    logInfo(getConf)
  }

  val rpcEnv: RpcEnv =
    if (!authEnabled) {
      RpcEnv.create(
        RpcNameConstants.WORKER_SYS,
        TransportModuleConstants.RPC_SERVICE_MODULE,
        workerArgs.host,
        workerArgs.port,
        conf,
        Math.min(64, Math.max(4, Runtime.getRuntime.availableProcessors())),
        Role.WORKER,
        None,
        Some(workerSource))
    } else {
      val externalSecurityContext = new RpcSecurityContextBuilder()
        .withServerSaslContext(
          new ServerSaslContextBuilder()
            .withAddRegistrationBootstrap(false)
            .withSecretRegistry(secretRegistry).build()).build()
      logInfo(
        s"Secure port enabled ${workerArgs.port} for secured RPC.")
      RpcEnv.create(
        RpcNameConstants.WORKER_SYS,
        TransportModuleConstants.RPC_SERVICE_MODULE,
        workerArgs.host,
        workerArgs.port,
        conf,
        Math.max(64, Runtime.getRuntime.availableProcessors()),
        Role.WORKER,
        Some(externalSecurityContext),
        Some(workerSource))
    }
  metricsSystem.registerSource(rpcEnv.rpcSource())

  private[worker] var internalRpcEnvInUse =
    if (!conf.internalPortEnabled) {
      rpcEnv
    } else {
      RpcEnv.create(
        RpcNameConstants.WORKER_INTERNAL_SYS,
        TransportModuleConstants.RPC_SERVICE_MODULE,
        workerArgs.host,
        workerArgs.internalPort,
        conf,
        Math.min(64, Math.max(4, Runtime.getRuntime.availableProcessors())),
        Role.WORKER,
        None,
        Some(workerSource))
    }

  private val host = rpcEnv.address.host
  private val rpcPort = rpcEnv.address.port
  private val internalPort = internalRpcEnvInUse.address.port
  Utils.checkHost(host)

  private val WORKER_SHUTDOWN_PRIORITY = 100
  val shutdown = new AtomicBoolean(false)
  private val gracefulShutdown = conf.workerGracefulShutdown
  if (gracefulShutdown) {
    var checkPortMap = Map(
      WORKER_RPC_PORT -> conf.workerRpcPort,
      WORKER_FETCH_PORT -> conf.workerFetchPort,
      WORKER_PUSH_PORT -> conf.workerPushPort,
      WORKER_REPLICATE_PORT -> conf.workerReplicatePort)
    if (conf.internalPortEnabled) {
      checkPortMap += (WORKER_INTERNAL_PORT -> conf.workerInternalPort)
    }
    assert(
      !checkPortMap.values.exists(_ == 0),
      "If enable graceful shutdown, the worker should use non-zero port. " +
        s"${checkPortMap.map { case (k, v) => k.key + "=" + v }.mkString(", ")}")
    try {
      val recoverRoot = new File(conf.workerGracefulShutdownRecoverPath)
      if (!recoverRoot.exists()) {
        logInfo(s"Recover root path ${conf.workerGracefulShutdownRecoverPath} does not exists, create it first.")
        recoverRoot.mkdirs()
      }
    } catch {
      case e: Exception =>
        logError("Check or create recover root path failed: ", e)
        throw e
    }
  }

  val storageManager = new StorageManager(conf, workerSource)

  val memoryManager: MemoryManager = MemoryManager.initialize(conf, storageManager, workerSource)
  memoryManager.registerMemoryListener(storageManager)

  private val scaleMetricCollector =
    if (conf.scaleMetricsEnabled) {
      Some(Utils.instantiateClassWithCelebornConf[ScaleMetricCollector](
        conf.scaleMetricCollectorClassName,
        conf))
    } else {
      None
    }

  val partitionsSorter = new PartitionFilesSorter(memoryManager, conf, workerSource)

  if (conf.workerCongestionControlEnabled) {
    CongestionController.initialize(
      workerSource,
      conf.workerCongestionControlSampleTimeWindowSeconds.toInt,
      conf,
      configService)
  }

  val controller = new Controller(rpcEnv, conf, metricsSystem, workerSource)

  // Visible for testing
  private[worker] var internalRpcEndpoint: RpcEndpoint = _
  private var internalRpcEndpointRef: RpcEndpointRef = _
  if (conf.internalPortEnabled) {
    internalRpcEndpoint = new InternalRpcEndpoint(internalRpcEnvInUse, conf, secretRegistry)
    internalRpcEndpointRef = internalRpcEnvInUse.setupEndpoint(
      RpcNameConstants.WORKER_INTERNAL_EP,
      internalRpcEndpoint)
  }

  val pushDataHandler = new PushDataHandler(workerSource)
  private val (pushServerTransportContext, pushServer) = {
    val closeIdleConnections = conf.workerCloseIdleConnections
    val numThreads = conf.workerPushIoThreads.getOrElse(storageManager.totalFlusherThread)
    val transportConf =
      Utils.fromCelebornConf(conf, TransportModuleConstants.PUSH_MODULE, numThreads)
    val pushServerLimiter = new ChannelsLimiter(TransportModuleConstants.PUSH_MODULE, conf)
    val transportContext: TransportContext =
      new TransportContext(
        transportConf,
        pushDataHandler,
        closeIdleConnections,
        pushServerLimiter,
        conf.workerPushHeartbeatEnabled,
        workerSource)
    try {
      (
        transportContext,
        transportContext.createServer(conf.workerPushPort, getServerBootstraps(transportConf)))
    } catch {
      case e: Throwable if NonFatal(e) || e.isInstanceOf[LinkageError] =>
        Utils.tryLogNonFatalError { transportContext.close() }
        throw e
    }
  }

  val replicateHandler = new PushDataHandler(workerSource)
  val (replicateTransportContext, replicateServer, replicateClientFactory) = {
    val closeIdleConnections = conf.workerCloseIdleConnections
    val numThreads =
      conf.workerReplicateIoThreads.getOrElse(storageManager.totalFlusherThread)
    val transportConf =
      Utils.fromCelebornConf(conf, TransportModuleConstants.REPLICATE_MODULE, numThreads)
    val replicateLimiter = new ChannelsLimiter(TransportModuleConstants.REPLICATE_MODULE, conf)
    val transportContext: TransportContext =
      new TransportContext(
        transportConf,
        replicateHandler,
        closeIdleConnections,
        replicateLimiter,
        false,
        workerSource)
    var server: TransportServer = null
    try {
      server = transportContext.createServer(conf.workerReplicatePort)
      val factory = transportContext.createClientFactory()
      (transportContext, server, factory)
    } catch {
      case e: Throwable if NonFatal(e) || e.isInstanceOf[LinkageError] =>
        if (server != null) {
          Utils.tryLogNonFatalError { server.close() }
        }
        Utils.tryLogNonFatalError { transportContext.close() }
        throw e
    }
  }

  var fetchHandler: FetchHandler = _
  private val (fetchServerTransportContext, fetchServer) = {
    val closeIdleConnections = conf.workerCloseIdleConnections
    val numThreads = conf.workerFetchIoThreads.getOrElse(storageManager.totalFlusherThread)
    val transportConf =
      Utils.fromCelebornConf(conf, TransportModuleConstants.FETCH_MODULE, numThreads)
    fetchHandler = new FetchHandler(conf, transportConf, workerSource)
    val transportContext: TransportContext =
      new TransportContext(
        transportConf,
        fetchHandler,
        closeIdleConnections,
        conf.workerFetchHeartbeatEnabled,
        workerSource,
        conf.metricsCollectCriticalEnabled)
    try {
      (
        transportContext,
        transportContext.createServer(conf.workerFetchPort, getServerBootstraps(transportConf)))
    } catch {
      case e: Throwable if NonFatal(e) || e.isInstanceOf[LinkageError] =>
        Utils.tryLogNonFatalError { transportContext.close() }
        throw e
    }
  }

  private val pushPort = pushServer.getPort
  assert(pushPort > 0, "worker push bind port should be positive")

  private val fetchPort = fetchServer.getPort
  assert(fetchPort > 0, "worker fetch bind port should be positive")

  private val replicatePort = replicateServer.getPort
  assert(replicatePort > 0, "worker replica bind port should be positive")

  storageManager.updateDiskInfos()
  storageManager.startDeviceMonitor()

  private val diskInfos = storageManager
    .allDisksSnapshot()
    .map { diskInfo => diskInfo.mountPoint -> diskInfo }
    .toMap.asJava

  val workerInfo =
    new WorkerInfo(
      host,
      rpcPort,
      pushPort,
      fetchPort,
      replicatePort,
      internalPort,
      diskInfos,
      JavaUtils.newConcurrentHashMap[UserIdentifier, ResourceConsumption])

  // whether this Worker registered to Master successfully
  val registered = new AtomicBoolean(false)

  // Whether the master still knows about this worker, per the last heartbeat response. This is
  // separate from `registered`, which gates RPC serving and stays true across a re-registration
  // so that clients can keep fetching data this worker still holds.
  val registeredInMasterView = new AtomicBoolean(true)

  // Whether `initialize()` finished wiring up the push/fetch/replicate handlers and the
  // controller endpoint. Registration alone is not enough to serve traffic, see the health check.
  val initialized = new AtomicBoolean(false)
  val shuffleMapperAttempts: ConcurrentHashMap[String, AtomicIntegerArray] =
    JavaUtils.newConcurrentHashMap[String, AtomicIntegerArray]()
  val shufflePartitionType: ConcurrentHashMap[String, PartitionType] =
    JavaUtils.newConcurrentHashMap[String, PartitionType]
  var shufflePushDataTimeout: ConcurrentHashMap[String, Long] =
    JavaUtils.newConcurrentHashMap[String, Long]
  val partitionLocationInfo = new WorkerPartitionLocationInfo

  val shuffleCommitInfos: ConcurrentHashMap[String, ConcurrentHashMap[Long, CommitInfo]] =
    JavaUtils.newConcurrentHashMap[String, ConcurrentHashMap[Long, CommitInfo]]()

  val shuffleCommitTime
      : ConcurrentHashMap[String, ConcurrentHashMap[Long, (Long, RpcCallContext)]] =
    JavaUtils.newConcurrentHashMap[String, ConcurrentHashMap[Long, (Long, RpcCallContext)]]()

  private val masterClient = new MasterClient(internalRpcEnvInUse, conf, true)
  secretRegistry.initialize(masterClient)

  private val rackResolver = new CelebornRackResolver(conf)
  private val networkLocation = rackResolver.resolve(host).getNetworkLocation

  // (workerInfo -> last connect timeout timestamp)
  val unavailablePeers: ConcurrentHashMap[WorkerInfo, Long] =
    JavaUtils.newConcurrentHashMap[WorkerInfo, Long]()

  // Threads
  private val forwardMessageScheduler: ScheduledExecutorService =
    ThreadUtils.newDaemonSingleThreadScheduledExecutor("worker-forward-message-scheduler")
  private var sendHeartbeatTask: ScheduledFuture[_] = _
  private var checkFastFailTask: ScheduledFuture[_] = _

  val replicateThreadPool: ThreadPoolExecutor =
    ThreadUtils.newDaemonCachedThreadPool("worker-data-replicator", conf.workerReplicateThreads)
  val commitThreadPool: ThreadPoolExecutor =
    ThreadUtils.newDaemonCachedThreadPool("worker-files-committer", conf.workerCommitThreads)
  val commitFinishedChecker: ScheduledExecutorService =
    ThreadUtils.newDaemonSingleThreadScheduledExecutor("worker-commit-checker")
  val cleanThreadPool: ThreadPoolExecutor =
    ThreadUtils.newDaemonCachedThreadPool(
      "worker-expired-shuffle-cleaner",
      conf.workerCleanThreads)
  val asyncReplyPool: ScheduledExecutorService =
    ThreadUtils.newDaemonSingleThreadScheduledExecutor("worker-rpc-async-replier")
  val deferredPartitionOperationPool: ThreadPoolExecutor = ThreadUtils.newDaemonCachedThreadPool(
    "worker-deferred-partition-operation",
    math.max(2, Runtime.getRuntime.availableProcessors()))
  var createWriterThreadPool: ThreadPoolExecutor = _
  val timer = new HashedWheelTimer(ThreadUtils.namedSingleThreadFactory("worker-timer"))

  // Configs
  private val heartbeatInterval = conf.workerHeartbeatTimeout / 4
  private val replicaFastFailDuration = conf.workerReplicateFastFailDuration

  private val cleanTaskQueue = new LinkedBlockingQueue[JHashSet[String]]
  var cleaner: ExecutorService =
    ThreadUtils.newDaemonSingleThreadExecutor("worker-expired-shuffle-cleaner")

  private var jvmProfiler: JVMProfiler = _
  if (conf.workerJvmProfilerEnabled) {
    jvmProfiler = new JVMProfiler(conf)
    jvmProfiler.start()
  }

  private var jvmQuake: JVMQuake = _
  if (conf.workerJvmQuakeEnabled) {
    jvmQuake = JVMQuake.create(conf, workerInfo.toUniqueId.replace(":", "-"))
    jvmQuake.start()
  }

  private val messagesHelper: TransportMessagesHelper = new TransportMessagesHelper()

  workerSource.addGauge(WorkerSource.REGISTERED_SHUFFLE_COUNT) { () =>
    workerInfo.getShuffleKeySet.size
  }
  workerSource.addGauge(WorkerSource.RUNNING_APPLICATION_COUNT) { () =>
    workerInfo.getApplicationIdSet.size
  }
  workerSource.addGauge(WorkerSource.SORT_MEMORY) { () =>
    memoryManager.getSortMemoryCounter.get()
  }
  workerSource.addGauge(WorkerSource.PENDING_SORT_TASKS) { () =>
    partitionsSorter.getPendingSortTaskCount
  }
  workerSource.addGauge(WorkerSource.SORTING_FILES) { () =>
    partitionsSorter.getSortingCount
  }
  workerSource.addGauge(WorkerSource.SORTED_FILES) { () =>
    partitionsSorter.getSortedCount
  }
  workerSource.addGauge(WorkerSource.SORTED_FILE_SIZE) { () =>
    partitionsSorter.getSortedSize
  }
  workerSource.addGauge(WorkerSource.DISK_BUFFER) { () =>
    memoryManager.getDiskBufferCounter.get()
  }
  workerSource.addGauge(WorkerSource.NETTY_MEMORY) { () =>
    memoryManager.getNettyUsedDirectMemory
  }
  workerSource.addGauge(WorkerSource.BUFFER_STREAM_READ_BUFFER) { () =>
    memoryManager.getReadBufferCounter
  }
  workerSource.addGauge(WorkerSource.READ_BUFFER_DISPATCHER_REQUESTS_LENGTH) { () =>
    memoryManager.dispatchRequestsLength
  }
  workerSource.addGauge(WorkerSource.READ_BUFFER_ALLOCATED_COUNT) { () =>
    memoryManager.getAllocatedReadBuffers
  }
  workerSource.addGauge(WorkerSource.AVAILABLE_READ_BUFFER) { () =>
    memoryManager.availableReadBuffer
  }
  workerSource.addGauge(WorkerSource.READ_BUFFER_USAGE_RATIO) { () =>
    memoryManager.readBufferUsageRatio
  }
  workerSource.addGauge(WorkerSource.MEMORY_FILE_STORAGE_SIZE) { () =>
    memoryManager.getMemoryFileStorageCounter
  }
  workerSource.addGauge(WorkerSource.DIRECT_MEMORY_USAGE_RATIO) { () =>
    memoryManager.workerMemoryUsageRatio()
  }
  workerSource.addGauge(WorkerSource.EVICTED_FILE_COUNT) { () =>
    storageManager.evictedFileCount.get()
  }
  workerSource.addGauge(WorkerSource.EVICTED_LOCAL_FILE_COUNT) { () =>
    storageManager.evictedLocalFileCount.get()
  }
  workerSource.addGauge(WorkerSource.EVICTED_DFS_FILE_COUNT) { () =>
    storageManager.evictedDfsFileCount.get()
  }
  workerSource.addGauge(WorkerSource.MEMORY_STORAGE_FILE_COUNT) { () =>
    storageManager.memoryWriters.size()
  }

  workerSource.addGauge(WorkerSource.ACTIVE_SHUFFLE_SIZE) { () =>
    storageManager.getActiveShuffleSize
  }
  workerSource.addGauge(WorkerSource.ACTIVE_SHUFFLE_FILE_COUNT) { () =>
    storageManager.getActiveShuffleFileCount
  }
  workerSource.addGauge(WorkerSource.PAUSE_PUSH_DATA_TIME) { () =>
    memoryManager.getPausePushDataTime
  }
  workerSource.addGauge(WorkerSource.PAUSE_PUSH_DATA_AND_REPLICATE_TIME) { () =>
    memoryManager.getPausePushDataAndReplicateTime
  }
  workerSource.addGauge(WorkerSource.PAUSE_PUSH_DATA_STATUS) { () =>
    memoryManager.getPushPausedStatus
  }
  workerSource.addGauge(WorkerSource.PAUSE_PUSH_DATA_AND_REPLICATE_STATUS) { () =>
    memoryManager.getPushAndReplicatePausedStatus
  }
  workerSource.addGauge(WorkerSource.PAUSE_PUSH_DATA_COUNT) { () =>
    memoryManager.getPausePushDataCounter
  }
  workerSource.addGauge(WorkerSource.PAUSE_PUSH_DATA_AND_REPLICATE_COUNT) { () =>
    memoryManager.getPausePushDataAndReplicateCounter
  }
  workerSource.addGauge(WorkerSource.IS_HIGH_WORKLOAD) { () =>
    if (highWorkload) {
      1
    } else {
      0
    }
  }
  workerSource.addGauge(WorkerSource.ACTIVE_SLOTS_COUNT) { () =>
    workerInfo.usedSlots()
  }
  workerSource.addGauge(WorkerSource.IS_DECOMMISSIONING_WORKER) { () =>
    if (shutdown.get() && (workerStatusManager.currentWorkerStatus.getState == State.InDecommission ||
        workerStatusManager.currentWorkerStatus.getState == State.InDecommissionThenIdle)) {
      1
    } else {
      0
    }
  }
  // Unreleased shuffle count when worker is decommissioning
  workerSource.addGauge(WorkerSource.UNRELEASED_SHUFFLE_COUNT) { () =>
    if (shutdown.get() && (workerStatusManager.currentWorkerStatus.getState == State.InDecommission ||
        workerStatusManager.currentWorkerStatus.getState == State.InDecommissionThenIdle)) {
      storageManager.shuffleKeySet().size
    } else {
      0
    }
  }
  // Unreleased partition location count when worker is restarting
  workerSource.addGauge(WorkerSource.UNRELEASED_PARTITION_LOCATION_COUNT) { () =>
    if (shutdown.get()) {
      partitionLocationCount(partitionLocationInfo.primaryPartitionLocations) +
        partitionLocationCount(partitionLocationInfo.replicaPartitionLocations)
    } else {
      0
    }
  }
  workerSource.addGauge(WorkerSource.CLEAN_TASK_QUEUE_SIZE) { () =>
    cleanTaskQueue.size()
  }

  private def highWorkload: Boolean = {
    (
      memoryManager.currentServingState,
      Option(CongestionController.instance()),
      conf.workerActiveConnectionMax) match {
      case (_, Some(instance), _) if instance.isOverHighWatermark => true
      case (ServingState.PUSH_AND_REPLICATE_PAUSED, _, _) => true
      case (ServingState.PUSH_PAUSED, _, _) => true
      case (_, _, Some(activeConnectionMax)) =>
        workerSource.getCounterCount(WorkerSource.ACTIVE_CONNECTION_COUNT) >= activeConnectionMax
      case _ => false
    }
  }

  private def partitionLocationCount(
      partitionLocations: WorkerPartitionLocationInfo#PartitionInfo): Int = {
    partitionLocations.values().asScala.map(_.size()).sum
  }

  private def heartbeatToMaster(): Unit = {
    val activeShuffleKeys = new JHashSet[String]()
    activeShuffleKeys.addAll(partitionLocationInfo.shuffleKeySet)
    activeShuffleKeys.addAll(storageManager.shuffleKeySet())
    storageManager.updateDiskInfos()
    val currentDiskMap = storageManager.allDisksSnapshot().map { disk =>
      disk.mountPoint -> disk
    }.toMap.asJava
    val diskInfos = workerInfo.updateThenGetDiskInfos(currentDiskMap).asScala.values.toSeq
    workerStatusManager.checkIfNeedTransitionStatus()
    val workerStats: Option[WorkerStats] =
      try {
        scaleMetricCollector.flatMap(_.currentWorkerStats())
      } catch {
        case NonFatal(e) =>
          logWarning("Failed to read worker scaling metrics", e)
          None
      }
    val response = masterClient.askSync[HeartbeatFromWorkerResponse](
      HeartbeatFromWorker(
        host,
        rpcPort,
        pushPort,
        fetchPort,
        replicatePort,
        diskInfos,
        handleResourceConsumption(),
        activeShuffleKeys,
        highWorkload,
        workerStatusManager.currentWorkerStatus,
        workerStats,
        registrationId = workerInfo.registrationId),
      classOf[HeartbeatFromWorkerResponse])
    handleHeartbeatResponse(response)
  }

  private[worker] def handleHeartbeatResponse(response: HeartbeatFromWorkerResponse): Unit = {
    if (response.registrationId.nonEmpty && response.registrationId != workerInfo.registrationId) {
      return
    }
    if (!response.expiredShuffleKeys.isEmpty) {
      // A Master being upgraded may still report legacy identifiers as expired.
      val expired = new JHashSet[String](response.expiredShuffleKeys)
      expired.removeIf(key => Utils.parseShuffleKeyForCleanup(key).isEmpty)
      if (!expired.isEmpty) {
        expired.asScala.foreach(workerInfo.releaseSlots)
        cleanTaskQueue.put(expired)
      }
    }

    val workerEvent = response.workerEvent
    workerStatusManager.doTransition(workerEvent)
    if (!response.registered) {
      logError("Worker not registered in master, clean expired shuffle data and register again.")
      registeredInMasterView.set(false)
      try {
        registerWithMaster()
      } catch {
        case e: Throwable =>
          logError("Re-register worker failed after worker lost.", e)
          // Register to master failed then stop server
          System.exit(-1)
      }
    }
  }

  private[worker] def createDecommissionSignalMonitor(): Unit = {
    // Validate the interval first, so a bad value can't leave a constructed checker unclosed.
    val intervalMs = conf.workerDecommissionSignalCheckInterval
    decommissionSignalMonitor =
      newDecommissionSignalMonitor(DecommissionSignalMonitor.createChecker(conf), intervalMs)
  }

  private[worker] def newDecommissionSignalMonitor(
      checker: DecommissionSignalChecker,
      intervalMs: Long): DecommissionSignalMonitor = {
    // Same transition as the REST DECOMMISSION request. The status manager ignores it once the
    // worker is exiting, so the signal counts as triggered only if this call was accepted.
    new DecommissionSignalMonitor(
      checker,
      intervalMs,
      () => workerStatusManager.doTransition(WorkerEventType.Decommission, None))
  }

  override def initialize(): Unit = {
    createDecommissionSignalMonitor()
    // Exit requests can arrive as soon as the HTTP server or heartbeats start.
    workerStatusManager.init(this)
    super.initialize()
    logInfo(s"Starting Worker $host:$pushPort:$fetchPort:$replicatePort" +
      s" with ${workerInfo.diskInfos} slots.")
    registerWithMaster()
    scaleMetricCollector.foreach(_.init(new ScaleMetricCollectorContext(
      memoryManager,
      storageManager)))

    // start heartbeat
    sendHeartbeatTask = forwardMessageScheduler.scheduleWithFixedDelay(
      new Runnable {
        override def run(): Unit = Utils.tryLogNonFatalError { heartbeatToMaster() }
      },
      heartbeatInterval,
      heartbeatInterval,
      TimeUnit.MILLISECONDS)

    checkFastFailTask = forwardMessageScheduler.scheduleWithFixedDelay(
      new Runnable {
        override def run(): Unit = Utils.tryLogNonFatalError {
          removeExpiredUnavailablePeers(System.currentTimeMillis())
        }
      },
      0,
      replicaFastFailDuration,
      TimeUnit.MILLISECONDS)

    cleaner.submit(new Runnable {
      override def run(): Unit = {
        while (true) {
          val expiredShuffleKeys = cleanTaskQueue.take()
          try {
            cleanup(expiredShuffleKeys, cleanThreadPool)
          } catch {
            case e: Throwable =>
              logError("Cleanup failed", e)
          }
        }
      }
    })

    if (conf.workerCreateWriterParallelEnabled) {
      createWriterThreadPool =
        ThreadUtils.newDaemonFixedThreadPool(
          conf.workerCreateWriterParallelThreads,
          "worker-writer-creator")
    }

    pushDataHandler.init(this)
    replicateHandler.init(this)
    fetchHandler.init(this)
    decommissionSignalMonitor.start()

    controller.init(this)
    rpcEnv.setupEndpoint(RpcNameConstants.WORKER_EP, controller)
    initialized.set(true)

    logInfo("Worker started.")
    rpcEnv.awaitTermination()
    if (conf.internalPortEnabled) {
      internalRpcEnvInUse.awaitTermination()
    }
  }

  override def stop(exitKind: Int): Unit = {
    if (!stopped) {
      logInfo("Stopping Worker.")

      scaleMetricCollector.foreach(collector => Utils.tryLogNonFatalError(collector.stop()))

      if (jvmProfiler != null) {
        jvmProfiler.stop()
      }
      if (jvmQuake != null) {
        jvmQuake.stop()
      }
      if (decommissionSignalMonitor != null) {
        decommissionSignalMonitor.stop()
      }
      if (sendHeartbeatTask != null) {
        if (exitKind == CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN) {
          sendHeartbeatTask.cancel(false)
        } else {
          sendHeartbeatTask.cancel(true)
        }
        sendHeartbeatTask = null
      }
      if (checkFastFailTask != null) {
        if (exitKind == CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN) {
          checkFastFailTask.cancel(false)
        } else {
          checkFastFailTask.cancel(true)
        }
        checkFastFailTask = null
      }
      deferredPartitionOperationPool.shutdown()
      if (exitKind == CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN) {
        forwardMessageScheduler.shutdown()
        replicateThreadPool.shutdown()
        commitThreadPool.shutdown()
        commitFinishedChecker.shutdown();
        asyncReplyPool.shutdown()
        if (createWriterThreadPool != null) {
          createWriterThreadPool.shutdown()
        }
      } else {
        forwardMessageScheduler.shutdownNow()
        replicateThreadPool.shutdownNow()
        commitThreadPool.shutdownNow()
        commitFinishedChecker.shutdownNow();
        asyncReplyPool.shutdownNow()
        if (createWriterThreadPool != null) {
          createWriterThreadPool.shutdownNow()
        }
      }
      workerSource.appActiveConnections.clear()
      partitionsSorter.close(exitKind)
      storageManager.close(exitKind)
      memoryManager.close()
      Option(CongestionController.instance()).foreach(_.close())

      masterClient.close()
      replicateServer.shutdown(exitKind)
      fetchServer.shutdown(exitKind)
      pushServer.shutdown(exitKind)
      replicateClientFactory.close()
      replicateTransportContext.close()
      fetchServerTransportContext.close()
      pushServerTransportContext.close()
      metricsSystem.stop()
      if (conf.internalPortEnabled) {
        internalRpcEnvInUse.stop(internalRpcEndpointRef)
      }
      messagesHelper.close()
      super.stop(exitKind)

      logInfo("Worker is stopped.")
      stopped = true
    }
  }

  private def registerWithMaster(): Unit = {
    workerInfo.registrationId = UUID.randomUUID().toString
    var registerTimeout = conf.registerWorkerTimeout
    val interval = 2000
    var exception: Throwable = null
    while (registerTimeout > 0) {
      val resp =
        try {
          masterClient.askSync[PbRegisterWorkerResponse](
            RegisterWorker(
              host,
              rpcPort,
              pushPort,
              fetchPort,
              replicatePort,
              internalPort,
              networkLocation,
              // Use WorkerInfo's diskInfo since re-register when heartbeat return not-registered,
              // StorageManager have update the disk info.
              workerInfo.diskInfos.asScala.toMap,
              handleResourceConsumption().asScala.toMap,
              MasterClient.genRequestId(),
              workerInfo.registrationId),
            classOf[PbRegisterWorkerResponse])
        } catch {
          case throwable: Throwable =>
            logWarning(
              s"Register worker to master failed, will retry after ${Utils.msDurationToString(interval)}",
              throwable)
            workerSource.incCounter(WorkerSource.REGISTER_WITH_MASTER_FAIL_COUNT)
            exception = throwable
            null
        }
      // Register successfully
      if (null != resp && resp.getSuccess) {
        registered.set(true)
        registeredInMasterView.set(true)
        logInfo("Register worker successfully.")
        return
      }
      // Register failed, sleep and retry
      Thread.sleep(interval)
      registerTimeout = registerTimeout - interval
    }
    // If worker register still failed after retry, throw exception to stop worker process
    throw new CelebornException("Register worker failed.", exception)
  }

  private def handleResourceConsumption(): util.Map[UserIdentifier, ResourceConsumption] = {
    val resourceConsumptionSnapshot = storageManager.userResourceConsumptionSnapshot().asJava
    workerInfo.updateThenGetUserResourceConsumption(resourceConsumptionSnapshot)
    resourceConsumptionSnapshot.asScala.foreach { case (userIdentifier, _) =>
      gaugeResourceConsumption(userIdentifier)
    }
    if (topAppResourceConsumptionCount > 0) {
      handleTopAppResourceConsumption(resourceConsumptionSnapshot)
    }
    resourceConsumptionSnapshot
  }

  def handleTopAppResourceConsumption(userResourceConsumptions: util.Map[
    UserIdentifier,
    ResourceConsumption]): Unit = {
    // Remove application top resource consumption gauges to refresh top resource consumption metrics.
    removeAppResourceConsumption(topApplicationUserIdentifiers.keySet().asScala)
    // Top resource consumption is determined by total bytes written across all storage types.
    userResourceConsumptions.asScala.filter { case (_, resourceConsumption) =>
      CollectionUtils.isNotEmpty(resourceConsumption.subResourceConsumptions)
    }.flatMap { case (userIdentifier, resourceConsumption) =>
      resourceConsumption.subResourceConsumptions.asScala.map { case (appId, appConsumption) =>
        (appId, userIdentifier, appConsumption)
      }
    }.toSeq
      .sortBy { case (_, _, appConsumption) =>
        appConsumption.diskBytesWritten + appConsumption.hdfsBytesWritten +
          appConsumption.s3BytesWritten + appConsumption.ossBytesWritten
      }
      .reverse
      .take(topAppResourceConsumptionCount).foreach {
        case (appId, userIdentifier, appConsumption) =>
          if (appConsumption.diskBytesWritten + appConsumption.hdfsBytesWritten +
              appConsumption.s3BytesWritten + appConsumption.ossBytesWritten >=
              topAppResourceConsumptionBytesWrittenThreshold) {
            topApplicationUserIdentifiers.put(appId, userIdentifier)
            gaugeResourceConsumption(userIdentifier, appId, appConsumption)
          } else {
            return
          }
      }
  }

  private def gaugeResourceConsumption(
      userIdentifier: UserIdentifier,
      applicationId: String = null,
      resourceConsumption: ResourceConsumption = null): Unit = {
    var resourceConsumptionLabel = userIdentifier.toMap
    if (applicationId != null)
      resourceConsumptionLabel += (resourceConsumptionSource.applicationLabel -> applicationId)
    resourceConsumptionSource.addGauge(
      ResourceConsumptionSource.DISK_FILE_COUNT,
      resourceConsumptionLabel) { () =>
      computeResourceConsumption(userIdentifier, resourceConsumption).diskFileCount
    }
    resourceConsumptionSource.addGauge(
      ResourceConsumptionSource.DISK_BYTES_WRITTEN,
      resourceConsumptionLabel) { () =>
      computeResourceConsumption(userIdentifier, resourceConsumption).diskBytesWritten
    }
    if (hasHDFSStorage) {
      resourceConsumptionSource.addGauge(
        ResourceConsumptionSource.HDFS_FILE_COUNT,
        resourceConsumptionLabel) { () =>
        computeResourceConsumption(userIdentifier, resourceConsumption).hdfsFileCount
      }
      resourceConsumptionSource.addGauge(
        ResourceConsumptionSource.HDFS_BYTES_WRITTEN,
        resourceConsumptionLabel) { () =>
        computeResourceConsumption(userIdentifier, resourceConsumption).hdfsBytesWritten
      }
    }
    if (hasS3Storage) {
      resourceConsumptionSource.addGauge(
        ResourceConsumptionSource.S3_FILE_COUNT,
        resourceConsumptionLabel) { () =>
        computeResourceConsumption(userIdentifier, resourceConsumption).s3FileCount
      }
      resourceConsumptionSource.addGauge(
        ResourceConsumptionSource.S3_BYTES_WRITTEN,
        resourceConsumptionLabel) { () =>
        computeResourceConsumption(userIdentifier, resourceConsumption).s3BytesWritten
      }
    }
    if (hasOssStorage) {
      resourceConsumptionSource.addGauge(
        ResourceConsumptionSource.OSS_FILE_COUNT,
        resourceConsumptionLabel) { () =>
        computeResourceConsumption(userIdentifier, resourceConsumption).ossFileCount
      }
      resourceConsumptionSource.addGauge(
        ResourceConsumptionSource.OSS_BYTES_WRITTEN,
        resourceConsumptionLabel) { () =>
        computeResourceConsumption(userIdentifier, resourceConsumption).ossBytesWritten
      }
    }
  }

  private def computeResourceConsumption(
      userIdentifier: UserIdentifier,
      resourceConsumption: ResourceConsumption = null): ResourceConsumption = {
    if (resourceConsumption == null) {
      workerInfo.userResourceConsumption.getOrDefault(
        userIdentifier,
        ResourceConsumption(0, 0, 0, 0))
    } else {
      resourceConsumption
    }
  }

  @VisibleForTesting
  def cleanup(expiredShuffleKeys: JHashSet[String], threadPool: ThreadPoolExecutor): Unit =
    synchronized {
      val expiredApplicationIds = new JHashSet[String]()
      expiredShuffleKeys.asScala.foreach { shuffleKey =>
        partitionLocationInfo.removeShuffle(shuffleKey)
        shufflePartitionType.remove(shuffleKey)
        shufflePushDataTimeout.remove(shuffleKey)
        shuffleMapperAttempts.remove(shuffleKey)
        shuffleCommitInfos.remove(shuffleKey)
        shuffleCommitTime.remove(shuffleKey)
        workerInfo.releaseSlots(shuffleKey)
        val applicationId = Utils.splitShuffleKey(shuffleKey)._1
        if (!workerInfo.getApplicationIdSet.contains(applicationId)) {
          expiredApplicationIds.add(applicationId)
          secretRegistry.unregister(applicationId)
        }
        logInfo(s"Cleaned up expired shuffle $shuffleKey")
      }
      partitionsSorter.cleanup(expiredShuffleKeys)
      fetchHandler.cleanupExpiredShuffleKey(expiredShuffleKeys)
      threadPool.execute(new Runnable {
        override def run(): Unit = {
          removeAppResourceConsumption(expiredApplicationIds.asScala)
          removeAppActiveConnection(expiredApplicationIds)
          workerSource.sample(
            WorkerSource.CLEAN_EXPIRED_SHUFFLE_KEYS_TIME,
            s"cleanExpiredShuffleKeys-${UUID.randomUUID()}") {
            storageManager.cleanupExpiredShuffleKey(expiredShuffleKeys)
          }
        }
      })
    }

  private[worker] def removeExpiredUnavailablePeers(currentTime: Long): Unit = {
    unavailablePeers.entrySet().forEach { entry: JMap.Entry[WorkerInfo, Long] =>
      if (currentTime - entry.getValue > replicaFastFailDuration) {
        unavailablePeers.remove(entry.getKey)
      }
    }
  }

  private def removeAppResourceConsumption(applicationIds: Iterable[String]): Unit = {
    applicationIds.foreach { applicationId => removeAppResourceConsumption(applicationId) }
  }

  private def removeAppResourceConsumption(applicationId: String): Unit = {
    val userIdentifier = topApplicationUserIdentifiers.remove(applicationId)
    if (userIdentifier != null) {
      removeAppResourceConsumption(
        userIdentifier.toMap + (resourceConsumptionSource.applicationLabel -> applicationId))
    }
  }

  private def removeAppResourceConsumption(resourceConsumptionLabel: Map[String, String]): Unit = {
    resourceConsumptionSource.removeGauge(
      ResourceConsumptionSource.DISK_FILE_COUNT,
      resourceConsumptionLabel)
    resourceConsumptionSource.removeGauge(
      ResourceConsumptionSource.DISK_BYTES_WRITTEN,
      resourceConsumptionLabel)
    if (hasHDFSStorage) {
      resourceConsumptionSource.removeGauge(
        ResourceConsumptionSource.HDFS_FILE_COUNT,
        resourceConsumptionLabel)
      resourceConsumptionSource.removeGauge(
        ResourceConsumptionSource.HDFS_BYTES_WRITTEN,
        resourceConsumptionLabel)
    }
    if (hasS3Storage) {
      resourceConsumptionSource.removeGauge(
        ResourceConsumptionSource.S3_FILE_COUNT,
        resourceConsumptionLabel)
      resourceConsumptionSource.removeGauge(
        ResourceConsumptionSource.S3_BYTES_WRITTEN,
        resourceConsumptionLabel)
    }
    if (hasOssStorage) {
      resourceConsumptionSource.removeGauge(
        ResourceConsumptionSource.OSS_FILE_COUNT,
        resourceConsumptionLabel)
      resourceConsumptionSource.removeGauge(
        ResourceConsumptionSource.OSS_BYTES_WRITTEN,
        resourceConsumptionLabel)
    }
  }

  private def removeAppActiveConnection(applicationIds: JHashSet[String]): Unit = {
    workerSource.removeAppActiveConnection(applicationIds)
  }

  override def getWorkerInfo: String = {
    val sb = new StringBuilder
    sb.append("====================== WorkerInfo of Worker ===========================\n")
    sb.append(workerInfo.toString()).append("\n")
    sb.toString()
  }

  override def getApplicationList: String = {
    val sb = new StringBuilder
    sb.append("================= LifecycleManager Application List ======================\n")
    workerInfo.getApplicationIdSet.asScala.foreach { appId =>
      sb.append(s"$appId\n")
    }
    sb.toString()
  }

  override def getShuffleList: String = {
    val sb = new StringBuilder
    sb.append("======================= Shuffle Key List ============================\n")
    storageManager.shuffleKeySet().asScala.foreach { shuffleKey =>
      sb.append(s"$shuffleKey\n")
    }
    sb.toString()
  }

  override def isShutdown: String = {
    val sb = new StringBuilder
    sb.append("========================= Worker Shutdown ==========================\n")
    sb.append(shutdown.get()).append("\n")
    sb.toString()
  }

  override def isDecommissioning: String = {
    val sb = new StringBuilder
    sb.append("========================= Worker Decommission ==========================\n")
    sb.append(
      shutdown.get() && (workerStatusManager.currentWorkerStatus.getState == State.InDecommission ||
        workerStatusManager.currentWorkerStatus.getState == State.InDecommissionThenIdle))
      .append("\n")
    sb.toString()
  }

  override def isRegistered: String = {
    val sb = new StringBuilder
    sb.append("========================= Worker Registered ==========================\n")
    sb.append(registered.get()).append("\n")
    sb.toString()
  }

  override def healthCheck(): HandleResponse = {
    val state = workerStatusManager.currentWorkerStatus.getState
    if (!initialized.get()) {
      // The HTTP server starts and registration completes before the push/fetch handlers and the
      // controller endpoint are set up, so a probe in that interval must not report healthy.
      (false, "worker is still initializing")
    } else if (!registered.get() || !registeredInMasterView.get()) {
      (false, "worker is not registered with master")
    } else if (state != State.Normal) {
      // Only workers in Normal state are selected when the master offers slots, see
      // AbstractMetaManager#isWorkerAvailable.
      (false, s"worker state is $state instead of ${State.Normal}")
    } else {
      (true, "")
    }
  }

  override def listPartitionLocationInfo: String = {
    val sb = new StringBuilder
    sb.append("==================== Partition Location Info =========================\n")
    sb.append(partitionLocationInfo.toString).append("\n")
    sb.toString()
  }

  override def getUnavailablePeers: String = {
    val sb = new StringBuilder
    sb.append("==================== Unavailable Peers of Worker =====================\n")
    unavailablePeers.asScala.foreach { case (peer, time) =>
      sb.append(s"${peer.toUniqueId.padTo(50, " ").mkString}${Utils.formatTimestamp(time)}\n")
    }
    sb.toString()
  }

  @volatile private var effectiveDecommissionTimeoutMs: Long =
    conf.workerDecommissionForceExitTimeout

  private[worker] def decommissionTimeoutMs: Long = effectiveDecommissionTimeoutMs

  // ShutdownHookManager reads this once, right before the worker hook runs. It claims the exit
  // mode, so a decommission that arrives later can't change the timeout or the exit path.
  private[worker] def shutdownHookTimeoutMs: Long =
    workerStatusManager.claimShutdownExit() match {
      case WorkerEventType.Decommission => decommissionTimeoutMs
      case _ => ShutdownHookManager.getShutdownTimeout(conf)
    }

  // Called under the status manager's lock, only for an accepted decommission request.
  private[worker] def configureDecommissionTimeout(timeoutMs: Option[Long]): Unit = {
    val effectiveTimeoutMs = timeoutMs.getOrElse(conf.workerDecommissionForceExitTimeout)
    effectiveDecommissionTimeoutMs = effectiveTimeoutMs
    logInfo(s"Worker decommission with forceExitTimeout=${effectiveTimeoutMs}ms " +
      s"(source=${if (timeoutMs.isDefined) "exit API" else "config"}).")
  }

  override def exit(exitType: String): String = exit(exitType, null)

  override def exit(exitType: String, timeout: String): String = {
    exitType.toUpperCase(Locale.ROOT) match {
      case "DECOMMISSION" =>
        val overrideMs: Option[Long] =
          if (timeout != null && timeout.nonEmpty) {
            try {
              val ms = Utils.timeStringAsMs(timeout)
              if (ms > 0) Some(ms)
              else {
                logWarning(s"Invalid exit timeout '$timeout', falling back to config. " +
                  "Use a positive duration like 600s / 30m / 1h.")
                None
              }
            } catch {
              case NonFatal(e) =>
                logWarning(
                  s"Unparseable exit timeout '$timeout', falling back to config. " +
                    "Use a positive duration like 600s / 30m / 1h.",
                  e)
                None
            }
          } else {
            None
          }
        workerStatusManager.doTransition(WorkerEventType.Decommission, overrideMs)
      case "GRACEFUL" =>
        workerStatusManager.doTransition(WorkerEventType.Graceful)
      case "IMMEDIATELY" =>
        workerStatusManager.doTransition(WorkerEventType.Immediately)
      case _ =>
        workerStatusManager.doTransition(workerStatusManager.exitEventType)
    }
    val sb = new StringBuilder
    sb.append("============================ Exit Worker =============================\n")
    sb.append(s"Exit worker by $exitType triggered: \n")
    sb.append(workerInfo.toString()).append("\n")
    sb.toString()
  }

  def shutdownGracefully(): Unit = {
    // During shutdown, to avoid allocate slots in this worker,
    // add this worker to master's excluded list. When restart, register worker will
    // make master remove this worker from excluded list.
    logInfo("Worker start to shutdown gracefully")
    if (workerStatusManager.currentWorkerStatus.getState != State.InGraceFul) {
      workerStatusManager.transitionState(State.InGraceFul)
    }
    // Reject new writes before the master report, which can block on retries.
    shutdown.set(true)
    try {
      masterClient.askSync(
        ReportWorkerUnavailable(List(workerInfo).asJava),
        OneWayMessageResponse.getClass)
    } catch {
      case e: Throwable =>
        logError(
          s"Fail report to master, need wait PartitionLocation auto release: \n$partitionLocationInfo",
          e)
    }
    val interval = conf.workerGracefulShutdownCheckSlotsFinishedInterval
    val timeout = conf.workerGracefulShutdownCheckSlotsFinishedTimeoutMs
    var waitTimes = 0

    def waitTime: Long = waitTimes * interval

    while (!partitionLocationInfo.isEmpty && waitTime + interval < timeout) {
      Thread.sleep(interval)
      waitTimes += 1
      logWarning(
        s"Wait partitionLocation empty, current ${partitionLocationInfo.toStringSimplified}")
    }
    if (partitionLocationInfo.isEmpty) {
      logInfo(s"Waiting for all PartitionLocation released cost ${waitTime}ms.")
    } else {
      logWarning(s"Waiting for all PartitionLocation release cost ${waitTime}ms, " +
        s"unreleased PartitionLocation: \n$partitionLocationInfo")
    }

    workerStatusManager.transitionState(State.Exit)
  }

  def sendWorkerDecommissionToMaster(): Unit = {
    try {
      masterClient.askSync(
        ReportWorkerDecommission(List(workerInfo).asJava),
        OneWayMessageResponse.getClass)
    } catch {
      case e: Throwable =>
        logError(
          s"Fail report to master, need wait registered shuffle expired: " +
            s"\n${storageManager.shuffleKeySet().asScala.mkString("[", ", ", "]")}",
          e)
    }
  }

  def decommissionWorker(): Unit = {
    logInfo("Worker start to decommission")
    // Starts before the master report, so a slow master can't push the drain past the timeout.
    val start = System.nanoTime()
    val deadline = start + TimeUnit.MILLISECONDS.toNanos(decommissionTimeoutMs)
    if (workerStatusManager.currentWorkerStatus.getState != State.InDecommission) {
      workerStatusManager.transitionState(State.InDecommission)
    }
    // Reject new writes before the master report, which can block on retries.
    shutdown.set(true)
    sendWorkerDecommissionToMaster()
    val interval = conf.workerDecommissionCheckInterval
    val intervalNs = TimeUnit.MILLISECONDS.toNanos(interval)
    while (!storageManager.shuffleKeySet().isEmpty && System.nanoTime() + intervalNs < deadline) {
      Thread.sleep(interval)
    }

    val waitTime = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)
    val unreleasedShuffleKeys = storageManager.shuffleKeySet()
    if (unreleasedShuffleKeys.isEmpty) {
      logInfo(s"Waiting for all shuffle expired cost ${waitTime}ms.")
    } else {
      logWarning(s"Waiting for all shuffle expired cost ${waitTime}ms, " +
        s"unreleased shuffle: \n${unreleasedShuffleKeys.asScala.mkString("[", ", ", "]")}")
    }
    workerStatusManager.transitionState(State.Exit)
  }

  def exitImmediately(): Unit = {
    // During shutdown, to avoid allocate slots in this worker,
    // add this worker to master's excluded list. When restart, register worker will
    // make master remove this worker from excluded list.
    logInfo("Worker start to exit immediately")
    if (workerStatusManager.currentWorkerStatus.getState != State.InExit) {
      workerStatusManager.transitionState(State.InExit)
    }
    // Reject new writes before the master report, which can block on retries.
    shutdown.set(true)
    try {
      masterClient.askSync[PbWorkerLostResponse](
        WorkerLost(
          host,
          rpcPort,
          pushPort,
          fetchPort,
          replicatePort,
          MasterClient.genRequestId(),
          workerInfo.registrationId),
        classOf[PbWorkerLostResponse])
    } catch {
      case e: Throwable =>
        logError(
          s"Fail report to master, need wait PartitionLocation auto release: \n$partitionLocationInfo",
          e)
    }
    workerStatusManager.transitionState(State.Exit)
  }

  private[worker] def runShutdownHook(): Unit = {
    logInfo("Shutdown hook called.")
    try {
      val exitMode = workerStatusManager.claimShutdownExit()
      exitMode match {
        case WorkerEventType.Graceful =>
          shutdownGracefully()
        case WorkerEventType.Decommission =>
          decommissionWorker()
        case _ =>
          exitImmediately()
      }

      if (exitMode == WorkerEventType.Graceful) {
        stop(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      } else {
        stop(CelebornExitKind.EXIT_IMMEDIATELY)
      }
    } finally {
      // ShutdownHookManager interrupts a hook that times out, which can end the drain early and
      // skip stop(). The checker still gets closed. The monitor stops only once.
      val monitor = decommissionSignalMonitor
      if (monitor != null) {
        monitor.stop()
      }
    }
  }

  private[worker] val shutdownHook: Runnable = ThreadUtils.newThread(
    new Runnable {
      override def run(): Unit = runShutdownHook()
    },
    "worker-shutdown-hook-thread")

  ShutdownHookManager.get().addShutdownHook(
    shutdownHook,
    WORKER_SHUTDOWN_PRIORITY,
    new LongSupplier {
      override def getAsLong: Long = shutdownHookTimeoutMs
    },
    TimeUnit.MILLISECONDS)

  @VisibleForTesting
  def getPushFetchServerPort: (Int, Int) = (pushPort, fetchPort)

  def getServerBootstraps(transportConf: TransportConf)
      : java.util.List[TransportServerBootstrap] = {
    val serverBootstraps = new java.util.ArrayList[TransportServerBootstrap]()
    if (authEnabled) {
      serverBootstraps.add(new SaslServerBootstrap(
        transportConf,
        secretRegistry))
    }
    serverBootstraps
  }
}

private[deploy] object Worker extends Logging {
  def main(args: Array[String]): Unit = {
    SignalUtils.registerLogger(log)
    val conf = new CelebornConf
    val workerArgs = new WorkerArguments(args, conf)
    // There are many entries for setting the master address, and we should unify the entries as
    // much as possible. Therefore, if the user manually specifies the address of the Master when
    // starting the Worker, we should set it in the parameters and automatically calculate what the
    // address of the Master should be used in the end.
    workerArgs.master.foreach { master =>
      conf.set(MASTER_ENDPOINTS.key, RpcAddress.fromCelebornURL(master).hostPort)
    }

    try {
      val worker = new Worker(conf, workerArgs)
      worker.initialize()
    } catch {
      case e: Throwable =>
        logError("Initialize worker failed.", e)
        System.exit(-1)
    }

  }
}
