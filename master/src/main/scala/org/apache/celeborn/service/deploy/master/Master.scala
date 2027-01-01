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
import java.net.BindException
import java.util
import java.util.{Map => JMap}
import java.util.Collections
import java.util.concurrent.{ExecutorService, ScheduledFuture, ThreadLocalRandom, TimeUnit}
import java.util.concurrent.atomic.AtomicReference
import java.util.function.ToLongFunction

import scala.collection.JavaConverters._
import scala.util.Random
import scala.util.control.NonFatal

import com.google.common.annotations.VisibleForTesting
import org.apache.commons.lang3.function.FailableConsumer
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.ratis.proto.RaftProtos
import org.apache.ratis.proto.RaftProtos.RaftPeerRole

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.client.MasterClient
import org.apache.celeborn.common.exception.CelebornException
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.meta.{DiskInfo, WorkerInfo, WorkerStatus}
import org.apache.celeborn.common.metrics.{ClientMetric, MetricsSystem, MetricType, WorkerStats}
import org.apache.celeborn.common.metrics.source.{JVMCPUSource, JVMSource, ResourceConsumptionSource, Role, SystemMiscSource, ThreadPoolSource}
import org.apache.celeborn.common.network.CelebornRackResolver
import org.apache.celeborn.common.network.protocol.{TransportMessage, TransportMessagesHelper}
import org.apache.celeborn.common.protocol._
import org.apache.celeborn.common.protocol.message.ControlMessages._
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.quota.ResourceConsumption
import org.apache.celeborn.common.rpc._
import org.apache.celeborn.common.rpc.{RpcSecurityContextBuilder, ServerSaslContextBuilder}
import org.apache.celeborn.common.util.{CelebornExitKind, CelebornHadoopUtils, JavaUtils, PbSerDeUtils, ShutdownHookManager, SignalUtils, ThreadUtils, Utils}
import org.apache.celeborn.server.common.{HttpService, Service}
import org.apache.celeborn.service.deploy.master.audit.ShuffleAuditLogger
import org.apache.celeborn.service.deploy.master.clustermeta.SingleMasterMetaManager
import org.apache.celeborn.service.deploy.master.clustermeta.ha.{HAHelper, HAMasterMetaManager, HARaftServer, MetaHandler}
import org.apache.celeborn.service.deploy.master.quota.QuotaManager
import org.apache.celeborn.service.deploy.master.scale.ScaleManager
import org.apache.celeborn.service.deploy.master.slotsalloc.{SlotsAllocator, SlotsAssignStrategyManager}
import org.apache.celeborn.service.deploy.master.tags.TagsManager

private[celeborn] class Master(
    override val conf: CelebornConf,
    val masterArgs: MasterArguments)
  extends HttpService with RpcEndpoint with Logging {

  @volatile private var stopping = false
  @volatile private var stopped = false

  override def serviceName: String = Service.MASTER

  override val metricsSystem: MetricsSystem =
    MetricsSystem.createMetricsSystem(serviceName, conf)
  // init and register master metrics
  private val resourceConsumptionSource =
    new ResourceConsumptionSource(conf, Role.MASTER)
  private val threadPoolSource = ThreadPoolSource(conf, Role.MASTER)
  private[master] val masterSource = new MasterSource(conf)
  private val jvmSource = new JVMSource(conf, Role.MASTER)
  private val jvmCpuSource = new JVMCPUSource(conf, Role.MASTER)
  private val systemMiscSource = new SystemMiscSource(conf, Role.MASTER)

  metricsSystem.registerSource(resourceConsumptionSource)
  metricsSystem.registerSource(masterSource)
  metricsSystem.registerSource(threadPoolSource)
  metricsSystem.registerSource(jvmSource)
  metricsSystem.registerSource(jvmCpuSource)
  metricsSystem.registerSource(systemMiscSource)

  private val bindPreferIP: Boolean = conf.bindPreferIP
  private val authEnabled = conf.authEnabled
  private val haEnabled = conf.haEnabled
  private val secretRegistry = new MasterSecretRegistryImpl(bindPreferIP)
  private val sendApplicationMetaThreads = conf.masterSendApplicationMetaThreads
  // Send ApplicationMeta to workers
  private var sendApplicationMetaExecutor: ExecutorService = _
  private val masterPersistWorkerNetworkLocation = conf.masterPersistWorkerNetworkLocation
  PbSerDeUtils.setMasterPersistWorkerNetworkLocation(masterPersistWorkerNetworkLocation)

  if (conf.logCelebornConfEnabled) {
    logInfo(getConf)
  }

  private var scaleManager: Option[ScaleManager] =
    conf.get(CelebornConf.SCALE_MANAGER_CLASS_NAME).map { className =>
      val instance = Utils.instantiateClassWithCelebornConf[AnyRef](className, conf)
      instance match {
        case manager: ScaleManager => manager
        case _ =>
          throw new IllegalArgumentException(
            s"${CelebornConf.SCALE_MANAGER_CLASS_NAME.key} class $className must implement " +
              classOf[ScaleManager].getName)
      }
    }

  override val rpcEnv: RpcEnv =
    if (!authEnabled) {
      RpcEnv.create(
        RpcNameConstants.MASTER_SYS,
        TransportModuleConstants.RPC_SERVICE_MODULE,
        masterArgs.host,
        masterArgs.port,
        conf,
        Math.max(64, Runtime.getRuntime.availableProcessors()),
        Role.MASTER,
        None,
        None)
    } else {
      val externalSecurityContext = new RpcSecurityContextBuilder()
        .withServerSaslContext(
          new ServerSaslContextBuilder()
            .withAddRegistrationBootstrap(true)
            .withSecretRegistry(secretRegistry).build()).build()
      logInfo(
        s"Secure port enabled ${masterArgs.port} for secured RPC.")
      RpcEnv.create(
        RpcNameConstants.MASTER_SYS,
        TransportModuleConstants.RPC_SERVICE_MODULE,
        masterArgs.host,
        masterArgs.port,
        conf,
        Math.max(64, Runtime.getRuntime.availableProcessors()),
        Role.MASTER,
        Some(externalSecurityContext),
        None)
    }
  metricsSystem.registerSource(rpcEnv.rpcSource())

  // Visible for testing
  private[master] var internalRpcEnvInUse: RpcEnv =
    if (!conf.internalPortEnabled) {
      rpcEnv
    } else {
      logInfo(
        s"Internal port enabled, using internal port ${masterArgs.internalPort} for internal RPC.")
      RpcEnv.create(
        RpcNameConstants.MASTER_INTERNAL_SYS,
        TransportModuleConstants.RPC_SERVICE_MODULE,
        masterArgs.host,
        masterArgs.internalPort,
        conf,
        Math.max(64, Runtime.getRuntime.availableProcessors()),
        Role.MASTER,
        None,
        None)
    }

  private val rackResolver = new CelebornRackResolver(conf)
  private[celeborn] val statusSystem =
    if (haEnabled) {
      val sys = new HAMasterMetaManager(internalRpcEnvInUse, conf, rackResolver)
      val handler = new MetaHandler(sys)
      try {
        handler.setUpMasterRatisServer(conf, masterArgs.masterClusterInfo.get)
      } catch {
        case ioe: IOException =>
          if (ioe.getCause.isInstanceOf[BindException]) {
            val msg = s"HA port ${sys.getRatisServer.getRaftPort} of Ratis Server is occupied, " +
              s"Master process will stop. Please refer to configuration doc to modify the HA port " +
              s"in config file for each node."
            logError(msg, ioe)
            System.exit(1)
          } else {
            logError("Face unexpected IO exception during starting Ratis server", ioe)
          }
      }
      sys
    } else {
      new SingleMasterMetaManager(internalRpcEnvInUse, conf, rackResolver)
    }
  metricsSystem.registerSource(statusSystem.applicationMetricsSource())
  secretRegistry.setMetadataHandler(statusSystem)

  // Threads
  private val forwardMessageThread =
    ThreadUtils.newDaemonSingleThreadScheduledExecutor("master-message-forwarder")
  private var checkForWorkerTimeoutTask: ScheduledFuture[_] = _
  private var checkForApplicationTimeOutTask: ScheduledFuture[_] = _
  private var checkForUnavailableWorkerTimeOutTask: ScheduledFuture[_] = _
  private var checkForDFSRemnantDirsTimeOutTask: ScheduledFuture[_] = _
  private val nonEagerHandler = ThreadUtils.newDaemonCachedThreadPool("master-noneager-handler", 64)

  // Config constants
  private val workerHeartbeatTimeoutMs = conf.workerHeartbeatTimeout
  private val appHeartbeatTimeoutMs = conf.appHeartbeatTimeoutMs
  private val workerUnavailableInfoExpireTimeoutMs = conf.workerUnavailableInfoExpireTimeout
  private val allowWorkerHostPattern = conf.allowWorkerHostPattern
  private val denyWorkerHostPattern = conf.denyWorkerHostPattern

  private val dfsExpireDirsTimeoutMS = conf.dfsExpireDirsTimeoutMS
  private val remoteStorageDirs = conf.remoteStorageDirs
  private val masterClientMetricsEnabled = conf.masterClientMetricsEnabled

  private val quotaManager = new QuotaManager(
    statusSystem,
    masterSource,
    resourceConsumptionSource,
    conf,
    configService)
  private val tagsManager = new TagsManager(Option(configService))

  private val slotsAssignMaxWorkers = conf.masterSlotAssignMaxWorkers
  private val splitSlotAssignMaxWorkers = conf.masterSplitSlotAssignMaxWorkers
  private val slotsAssignMinWorkers = conf.masterSlotAssignMinWorkers
  private val slotsAssignExtraSlots = conf.masterSlotAssignExtraSlots
  private val slotsAssignStrategyManager =
    new SlotsAssignStrategyManager(conf, configService)

  private val estimatedPartitionSizeUpdaterInitialDelay =
    conf.estimatedPartitionSizeUpdaterInitialDelay
  private val estimatedPartitionSizeForEstimationUpdateInterval =
    conf.estimatedPartitionSizeForEstimationUpdateInterval
  private val partitionSizeUpdateService =
    ThreadUtils.newDaemonSingleThreadScheduledExecutor("master-partition-size-updater")
  partitionSizeUpdateService.scheduleWithFixedDelay(
    new Runnable {
      override def run(): Unit = {
        executeWithLeaderChecker(
          null, {
            statusSystem.handleUpdatePartitionSize()
            logInfo(s"Cluster estimate partition size ${Utils.bytesToString(statusSystem.estimatedPartitionSize)}")
          })
      }
    },
    estimatedPartitionSizeUpdaterInitialDelay,
    estimatedPartitionSizeForEstimationUpdateInterval,
    TimeUnit.MILLISECONDS)
  private val slotsAssignInterruptionAware = conf.masterSlotAssignInterruptionAware
  private val slotsAssignInterruptionAwareThreshold =
    conf.masterSlotsAssignInterruptionAwareThreshold

  private var hadoopFs: util.Map[StorageInfo.Type, FileSystem] = _
  masterSource.addGauge(MasterSource.REGISTERED_SHUFFLE_COUNT) { () =>
    statusSystem.registeredShuffleCount
  }
  masterSource.addGauge(MasterSource.WORKER_COUNT) { () => statusSystem.workersMap.size }
  masterSource.addGauge(MasterSource.LOST_WORKER_COUNT) { () => statusSystem.lostWorkers.size }
  masterSource.addGauge(MasterSource.EXCLUDED_WORKER_COUNT) { () =>
    statusSystem.excludedWorkers.size + statusSystem.manuallyExcludedWorkers.size
  }
  masterSource.addGauge(MasterSource.MANUALLY_EXCLUDED_WORKER_COUNT) { () =>
    statusSystem.manuallyExcludedWorkers.size
  }
  masterSource.addGauge(MasterSource.AVAILABLE_WORKER_COUNT) { () =>
    statusSystem.availableWorkers.size()
  }
  masterSource.addGauge(MasterSource.SHUTDOWN_WORKER_COUNT) { () =>
    statusSystem.shutdownWorkers.size
  }
  masterSource.addGauge(MasterSource.RUNNING_APPLICATION_COUNT) { () =>
    statusSystem.appHeartbeatTime.size
  }
  masterSource.addGauge(MasterSource.PARTITION_SIZE) { () => statusSystem.estimatedPartitionSize }
  masterSource.addGauge(MasterSource.ACTIVE_SHUFFLE_SIZE) { () =>
    statusSystem.workersMap.values().parallelStream()
      .mapToLong(new ToLongFunction[WorkerInfo]() {
        override def applyAsLong(value: WorkerInfo): Long =
          value.userResourceConsumption.values().parallelStream()
            .mapToLong(new ToLongFunction[ResourceConsumption]() {
              override def applyAsLong(value: ResourceConsumption): Long = value.diskBytesWritten
            }).sum()
      }).sum()
  }
  masterSource.addGauge(MasterSource.ACTIVE_SHUFFLE_FILE_COUNT) { () =>
    statusSystem.workersMap.values().parallelStream()
      .mapToLong(new ToLongFunction[WorkerInfo]() {
        override def applyAsLong(value: WorkerInfo): Long =
          value.userResourceConsumption.values().parallelStream()
            .mapToLong(new ToLongFunction[ResourceConsumption]() {
              override def applyAsLong(value: ResourceConsumption): Long = value.diskFileCount
            }).sum()
      }).sum()
  }

  masterSource.addGauge(MasterSource.SHUFFLE_TOTAL_COUNT) { () =>
    statusSystem.shuffleTotalCount.sum()
  }

  masterSource.addGauge(MasterSource.APPLICATION_TOTAL_COUNT) { () =>
    statusSystem.applicationTotalCount.sum()
  }

  masterSource.addGauge(MasterSource.SHUFFLE_FALLBACK_COUNT) { () =>
    statusSystem.shuffleFallbackCounts.values().asScala.map(_.longValue()).sum
  }

  masterSource.addGauge(MasterSource.APPLICATION_FALLBACK_COUNT) { () =>
    statusSystem.applicationFallbackCounts.values().asScala.map(_.longValue()).sum
  }

  masterSource.addGauge(MasterSource.DEVICE_CELEBORN_TOTAL_CAPACITY) { () =>
    statusSystem.workersMap.values().asScala.toList.map(_.totalSpace()).sum
  }

  masterSource.addGauge(MasterSource.DEVICE_CELEBORN_FREE_CAPACITY) { () =>
    statusSystem.availableWorkers.asScala.toList.map(_.totalActualUsableSpace()).sum
  }

  masterSource.addGauge(MasterSource.IS_ACTIVE_MASTER) { () => isMasterActive }

  masterSource.addGauge(MasterSource.DECOMMISSION_WORKER_COUNT) { () =>
    statusSystem.decommissionWorkers.size()
  }

  if (haEnabled) {
    masterSource.addGauge(MasterSource.RATIS_APPLY_COMPLETED_INDEX) { () =>
      getRatisApplyCompletedIndex
    }
    masterSource.addGauge(MasterSource.RATIS_APPLY_LAG) { () =>
      getRatisApplyLag
    }
    masterSource.addGauge(MasterSource.RATIS_PENDING_SUBMIT_COUNT) { () =>
      getRatisPendingSubmitCount
    }
    masterSource.addGauge(MasterSource.RATIS_OLDEST_PENDING_SUBMIT_AGE_MS) { () =>
      getRatisOldestPendingSubmitAgeMs
    }
    masterSource.addGauge(MasterSource.RATIS_SUBMIT_TIMEOUT_COUNT) { () =>
      getRatisSubmitTimeoutCount
    }
    HARaftServer.StepDownReason.values().foreach { reason =>
      masterSource.addGauge(
        MasterSource.RATIS_LEADER_STEP_DOWN_COUNT,
        Map(MasterSource.STEP_DOWN_REASON_LABEL -> reason.label())) { () =>
        getRatisLeaderStepDownCount(reason)
      }
    }
  }

  private val lifecycleLock = new Object
  private var threadsStarted = false
  private var threadsStopped = false
  rpcEnv.setupEndpoint(RpcNameConstants.MASTER_EP, this)
  // Visible for testing
  private[master] var internalRpcEndpoint: RpcEndpoint = _
  private var internalRpcEndpointRef: RpcEndpointRef = _
  if (conf.internalPortEnabled) {
    internalRpcEndpoint = new InternalRpcEndpoint(this, internalRpcEnvInUse, conf)
    internalRpcEndpointRef = internalRpcEnvInUse.setupEndpoint(
      RpcNameConstants.MASTER_INTERNAL_EP,
      internalRpcEndpoint)
  }

  // Maintains the mapping for the workers assigned to each application
  private val workersAssignedToApp
      : util.concurrent.ConcurrentHashMap[String, util.Set[WorkerInfo]] =
    JavaUtils.newConcurrentHashMap[String, util.Set[WorkerInfo]]()

  private val messagesHelper: TransportMessagesHelper = new TransportMessagesHelper()

  // start threads to check timeout for workers and applications
  override def onStart(): Unit = lifecycleLock.synchronized {
    if (threadsStarted || threadsStopped) {
      return
    }
    threadsStarted = true
    if (authEnabled) {
      sendApplicationMetaExecutor = ThreadUtils.newDaemonFixedThreadPool(
        sendApplicationMetaThreads,
        "send-application-meta")
    }

    checkForWorkerTimeoutTask = scheduleCheckTask(workerHeartbeatTimeoutMs, pbCheckForWorkerTimeout)
    checkForApplicationTimeOutTask =
      scheduleCheckTask(appHeartbeatTimeoutMs / 2, CheckForApplicationTimeOut)

    if (workerUnavailableInfoExpireTimeoutMs > 0) {
      checkForUnavailableWorkerTimeOutTask = scheduleCheckTask(
        workerUnavailableInfoExpireTimeoutMs / 2,
        CheckForWorkerUnavailableInfoTimeout)
    }

    if (remoteStorageDirs.isDefined) {
      checkForDFSRemnantDirsTimeOutTask =
        scheduleCheckTask(dfsExpireDirsTimeoutMS, CheckForDFSExpiredDirsTimeout)
    }

    if (!stopping) {
      scaleManager.foreach { manager =>
        try {
          manager.init(statusSystem)
          if (!stopping) {
            manager.start()
          }
        } catch {
          case NonFatal(e) =>
            logError(
              s"Failed to start ScaleManager ${manager.getClass.getName}. Autoscaling is disabled.",
              e)
            stopScaleManager()
        }
      }
    }
  }

  private def stopScaleManager(): Unit = {
    scaleManager.foreach { manager =>
      scaleManager = None
      Utils.tryLogNonFatalError(manager.stop())
    }
  }

  private def scheduleCheckTask[T](timeoutMS: Long, message: T): ScheduledFuture[_] = {
    forwardMessageThread.scheduleWithFixedDelay(
      new Runnable {
        override def run(): Unit = Utils.tryLogNonFatalError {
          self.send(message)
        }
      },
      timeoutMS,
      timeoutMS,
      TimeUnit.MILLISECONDS)
  }

  override def onStop(): Unit = lifecycleLock.synchronized {
    if (threadsStopped) {
      return
    }
    threadsStopped = true
    if (!threadsStarted) {
      stopScaleManager()
      return
    }
    logInfo("Stopping Celeborn Master.")

    stopScaleManager()

    Option(checkForWorkerTimeoutTask).foreach(_.cancel(true))
    Option(checkForUnavailableWorkerTimeOutTask).foreach(_.cancel(true))
    Option(checkForApplicationTimeOutTask).foreach(_.cancel(true))
    Option(checkForDFSRemnantDirsTimeOutTask).foreach(_.cancel(true))
    forwardMessageThread.shutdownNow()
    rackResolver.stop()
    if (authEnabled) {
      sendApplicationMetaExecutor.shutdownNow()
    }
    messagesHelper.close()

    metricsSystem.stop()
    if (hadoopFs != null) {
      hadoopFs.asScala.foreach {
        case (storageType, fs) =>
          if (fs != null) {
            try {
              fs.close()
            } catch {
              case t: Throwable =>
                logError(s"Close $storageType FileSystem ${fs.getUri} failed.", t)
            }
          }
      }
    }
    logInfo("Celeborn Master is stopped.")
  }

  override def onDisconnected(address: RpcAddress): Unit = {
    // The disconnected client could've been either a worker or an app; remove whichever it was
    logDebug(s"Client $address got disassociated.")
  }

  def executeWithLeaderChecker[T](context: RpcCallContext, f: => T): Unit = {
    if (HAHelper.checkShouldProcess(context, statusSystem, bindPreferIP)) {
      try {
        f
      } catch {
        case e: Exception =>
          val sendFailureFn: FailableConsumer[IOException, IOException] =
            if (context != null) {
              new FailableConsumer[IOException, IOException] {
                override def accept(io: IOException): Unit = context.sendFailure(io)
              }
            } else {
              new FailableConsumer[IOException, IOException] {
                override def accept(io: IOException): Unit = ()
              }
            }
          HAHelper.sendFailure(
            sendFailureFn,
            HAHelper.getRatisServer(statusSystem),
            e,
            bindPreferIP)
      }
    }
  }

  // Authentication requires a dedicated internal port. Its service traffic and local management
  // calls remain trusted; external callers may only use the existing application operations.
  override def authorize(origin: RpcMessageOrigin, message: Any): Unit = {
    if (authEnabled && !origin.isLocal &&
      !origin.receivingRpcEnv.contains(internalRpcEnvInUse)) {
      if (!origin.receivingRpcEnv.contains(rpcEnv)) {
        throw new SecurityException("Master RPC request has no recognized receiver origin.")
      }
      if (!Master.ExternalApplicationOperations.exists(_.isInstance(message))) {
        throw new SecurityException(
          s"External Master RPC is not authorized to handle ${message.getClass.getSimpleName}.")
      }
    }
  }

  override def receive: PartialFunction[Any, Unit] = {
    case _: PbCheckForWorkerTimeout =>
      executeWithLeaderChecker(null, timeoutDeadWorkers())
    case CheckForWorkerUnavailableInfoTimeout =>
      executeWithLeaderChecker(null, timeoutWorkerUnavailableInfos())
    case CheckForApplicationTimeOut =>
      executeWithLeaderChecker(null, timeoutDeadApplications())
    case CheckForDFSExpiredDirsTimeout =>
      executeWithLeaderChecker(null, checkAndCleanExpiredAppDirsOnDFS())
    case pb: PbWorkerLost =>
      val host = pb.getHost
      val rpcPort = pb.getRpcPort
      val pushPort = pb.getPushPort
      val fetchPort = pb.getFetchPort
      val replicatePort = pb.getReplicatePort
      val requestId = pb.getRequestId
      logDebug(s"Received worker lost $host:$rpcPort:$pushPort:$fetchPort:$replicatePort.")
      executeWithLeaderChecker(
        null,
        handleWorkerLost(
          null,
          host,
          rpcPort,
          pushPort,
          fetchPort,
          replicatePort,
          pb.getRegistrationId,
          requestId))
  }

  override def receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit] = {
    case RegisterApplicationInfo(appId, userIdentifier, extraInfo, requestId) =>
      logDebug(
        s"Received RegisterApplicationInfo request for app $appId/$userIdentifier/$extraInfo.")
      checkAuth(context, appId)
      executeWithLeaderChecker(
        context,
        handleRegisterApplicationInfo(context, appId, userIdentifier, extraInfo, requestId))
    case HeartbeatFromApplication(
          appId,
          totalWritten,
          fileCount,
          shuffleCount,
          applicationCount,
          shuffleFallbackCounts,
          applicationFallbackCounts,
          needCheckedWorkerList,
          requestId,
          shouldResponse,
          clientMetrics,
          metricLabels,
          terminal) =>
      logDebug(s"Received heartbeat from app $appId")
      checkAuth(context, appId)
      executeWithLeaderChecker(
        context,
        handleHeartbeatFromApplication(
          context,
          appId,
          totalWritten,
          fileCount,
          shuffleCount,
          applicationCount,
          shuffleFallbackCounts,
          applicationFallbackCounts,
          needCheckedWorkerList,
          requestId,
          shouldResponse,
          clientMetrics,
          metricLabels,
          terminal))

    case pbRegisterWorker: PbRegisterWorker =>
      val requestId = pbRegisterWorker.getRequestId
      val host = pbRegisterWorker.getHost
      val rpcPort = pbRegisterWorker.getRpcPort
      val pushPort = pbRegisterWorker.getPushPort
      val fetchPort = pbRegisterWorker.getFetchPort
      val replicatePort = pbRegisterWorker.getReplicatePort
      val internalPort = pbRegisterWorker.getInternalPort
      val networkLocation = pbRegisterWorker.getNetworkLocation
      val disks = pbRegisterWorker.getDisksList.asScala
        .map { pbDiskInfo => pbDiskInfo.getMountPoint -> PbSerDeUtils.fromPbDiskInfo(pbDiskInfo) }
        .toMap.asJava
      val userResourceConsumption =
        PbSerDeUtils.fromPbUserResourceConsumption(pbRegisterWorker.getUserResourceConsumptionMap)

      logDebug(s"Received RegisterWorker request $requestId, $host:$pushPort:$replicatePort" +
        s" $disks.")
      executeWithLeaderChecker(
        context,
        handleRegisterWorker(
          context,
          host,
          rpcPort,
          pushPort,
          fetchPort,
          replicatePort,
          internalPort,
          networkLocation,
          disks,
          userResourceConsumption,
          requestId,
          pbRegisterWorker.getRegistrationId))

    case requestSlots @ RequestSlots(applicationId, _, _, _, _, _, _, _, _, _, _, _, _) =>
      logTrace(s"Received RequestSlots request $requestSlots.")
      checkAuth(context, applicationId)
      executeWithLeaderChecker(context, handleRequestSlots(context, requestSlots))

    case requestWorkers: PbRequestWorkers =>
      logTrace(s"Received RequestWorkers request $requestWorkers.")
      checkAuth(context, requestWorkers.getApplicationId)
      executeWithLeaderChecker(context, handleRequestWorkers(context, requestWorkers))

    case pb: PbBatchUnregisterShuffles =>
      val applicationId = pb.getAppId
      val shuffleIds = pb.getShuffleIdsList.asScala.toList
      val requestId = pb.getRequestId
      logDebug(s"Received BatchUnregisterShuffle request $requestId, $applicationId, $shuffleIds")
      checkAuth(context, applicationId)
      executeWithLeaderChecker(
        context,
        batchHandleUnregisterShuffles(context, applicationId, shuffleIds, requestId))

    case pb: PbUnregisterShuffle =>
      val applicationId = pb.getAppId
      val shuffleId = pb.getShuffleId
      val requestId = pb.getRequestId
      logDebug(s"Received UnregisterShuffle request $requestId, $applicationId, $shuffleId")
      checkAuth(context, applicationId)
      executeWithLeaderChecker(
        context,
        handleUnregisterShuffle(context, applicationId, shuffleId, requestId))

    case ApplicationLost(appId, requestId) =>
      logDebug(
        s"Received ApplicationLost request $requestId, $appId from ${context.senderAddress}.")
      checkAuth(context, appId)
      executeWithLeaderChecker(context, handleApplicationLost(context, appId, requestId))

    case HeartbeatFromWorker(
          host,
          rpcPort,
          pushPort,
          fetchPort,
          replicatePort,
          disks,
          userResourceConsumption,
          activeShuffleKey,
          highWorkload,
          workerStatus,
          workerStats,
          requestId,
          registrationId) =>
      logDebug(s"Received heartbeat from" +
        s" worker $host:$rpcPort:$pushPort:$fetchPort:$replicatePort with $disks.")
      val targetWorker = new WorkerInfo(host, rpcPort, pushPort, fetchPort, replicatePort)
      val statsRef =
        Option(statusSystem.prepareWorkerStatsUpdate(targetWorker, registrationId))
      executeWithLeaderChecker(
        context,
        handleHeartbeatFromWorker(
          context,
          targetWorker,
          statsRef,
          disks,
          userResourceConsumption,
          activeShuffleKey,
          highWorkload,
          workerStatus,
          workerStats,
          registrationId,
          requestId))

    case ReportWorkerUnavailable(failedWorkers: util.List[WorkerInfo], requestId: String) =>
      executeWithLeaderChecker(
        context,
        handleReportNodeUnavailable(context, failedWorkers, requestId))

    case ReportWorkerDecommission(workers: util.List[WorkerInfo], requestId: String) =>
      executeWithLeaderChecker(
        context,
        handleWorkerDecommission(context, workers, requestId))

    case pb: PbReviseLostShuffles =>
      checkAuth(context, pb.getAppId)
      executeWithLeaderChecker(
        context,
        handleReviseLostShuffle(context, pb.getAppId, pb.getLostShufflesList, pb.getRequestId))

    case pb: PbWorkerExclude =>
      val workersToAdd = new util.ArrayList[WorkerInfo](pb.getWorkersToAddList
        .asScala.map(PbSerDeUtils.fromPbWorkerInfo).toList.asJava)
      val workersToRemove = new util.ArrayList[WorkerInfo](pb.getWorkersToRemoveList
        .asScala.map(PbSerDeUtils.fromPbWorkerInfo).toList.asJava)

      executeWithLeaderChecker(
        context,
        handleWorkerExclude(
          context,
          workersToAdd,
          workersToRemove,
          pb.getRequestId))

    case pb: PbWorkerLost =>
      val host = pb.getHost
      val rpcPort = pb.getRpcPort
      val pushPort = pb.getPushPort
      val fetchPort = pb.getFetchPort
      val replicatePort = pb.getReplicatePort
      val requestId = pb.getRequestId
      logInfo(s"Received worker lost $host:$rpcPort:$pushPort:$fetchPort:$replicatePort.")
      executeWithLeaderChecker(
        context,
        handleWorkerLost(
          context,
          host,
          rpcPort,
          pushPort,
          fetchPort,
          replicatePort,
          pb.getRegistrationId,
          requestId))

    case CheckQuota(userIdentifier) =>
      executeWithLeaderChecker(context, handleCheckQuota(userIdentifier, context))

    case _: PbCheckWorkersAvailable =>
      executeWithLeaderChecker(context, handleCheckWorkersAvailable(context))

    case pb: PbWorkerEventRequest =>
      val workers = new util.ArrayList[WorkerInfo](pb.getWorkersList
        .asScala.map(PbSerDeUtils.fromPbWorkerInfo).toList.asJava)
      executeWithLeaderChecker(
        context,
        handleWorkerEvent(
          pb.getRequestId,
          pb.getWorkerEventType.getNumber,
          workers,
          context))

    case pb: PbApplicationMetaRequest =>
      // Workers fetch application meta over the internal channel, where no client id
      // is set. Identifier validation still applies; the identity check also rejects
      // an external application that asks for another application's secret.
      checkAuth(context, pb.getAppId)
      executeWithLeaderChecker(context, handleRequestForApplicationMeta(context, pb))

    case pb: PbRemoveWorkersUnavailableInfo =>
      val unavailableWorkers = new util.ArrayList[WorkerInfo](pb.getWorkerInfoList
        .asScala.map(PbSerDeUtils.fromPbWorkerInfo).toList.asJava)
      executeWithLeaderChecker(
        context,
        handleRemoveWorkersUnavailableInfos(context, unavailableWorkers, pb.getRequestId))
  }

  private def timeoutDeadWorkers(): Unit = {
    val currentTime = System.currentTimeMillis()
    // Need increase timeout deadline to avoid long time leader election period
    if (HAHelper.getWorkerTimeoutDeadline(statusSystem) > currentTime) {
      return
    }

    statusSystem.workersMap.values().asScala.foreach { worker =>
      if (worker.lastHeartbeat < currentTime - workerHeartbeatTimeoutMs
        && !statusSystem.workerLostEvents.contains(worker)) {
        logWarning(s"Worker ${worker.readableAddress()} timeout! Trigger WorkerLost event.")
        // trigger WorkerLost event
        self.send(WorkerLost(
          worker.host,
          worker.rpcPort,
          worker.pushPort,
          worker.fetchPort,
          worker.replicatePort,
          MasterClient.genRequestId(),
          worker.registrationId))
      }
    }
  }

  private def timeoutWorkerUnavailableInfos(): Unit = {
    val currentTime = System.currentTimeMillis()
    // Need increase timeout deadline to avoid long time leader election period
    if (HAHelper.getWorkerTimeoutDeadline(statusSystem) > currentTime) {
      return
    }

    val unavailableInfoTimeoutWorkers = statusSystem.lostWorkers.asScala.filter {
      case (_, lostTime) => currentTime - lostTime > workerUnavailableInfoExpireTimeoutMs
    }.keySet.toSeq

    if (!unavailableInfoTimeoutWorkers.isEmpty) {
      val handleResponse = removeWorkersUnavailableInfo(unavailableInfoTimeoutWorkers)
      logDebug(s"Remove unavailable info for workers response: $handleResponse")
    }
  }

  private def timeoutDeadApplications(): Unit = {
    val currentTime = System.currentTimeMillis()
    // Need increase timeout deadline to avoid long time leader election period
    if (HAHelper.getAppTimeoutDeadline(statusSystem) > currentTime) {
      return
    }
    statusSystem.appHeartbeatTime.asScala.foreach { case (appId, heartbeatTime) =>
      if (heartbeatTime < currentTime - appHeartbeatTimeoutMs) {
        logWarning(s"Application $appId timeout, trigger applicationLost event.")
        val requestId = MasterClient.genRequestId()
        handleApplicationLost(null, appId, requestId)
      }
    }
  }

  private def registrationIdForLog(id: String): String =
    if (id.isEmpty) "<empty>" else id

  private def handleHeartbeatFromWorker(
      context: RpcCallContext,
      targetWorker: WorkerInfo,
      statsRef: Option[AtomicReference[WorkerStats]],
      disks: Seq[DiskInfo],
      userResourceConsumption: util.Map[UserIdentifier, ResourceConsumption],
      activeShuffleKeys: util.Set[String],
      highWorkload: Boolean,
      workerStatus: WorkerStatus,
      workerStats: Option[WorkerStats],
      registrationId: String,
      requestId: String): Unit = {
    val registration = Option(statusSystem.workersMap.get(targetWorker.toUniqueId))
      .filter(_.registrationId == registrationId)
    if (registration.isEmpty) {
      logWarning(
        s"Ignoring heartbeat for unknown registration ${registrationIdForLog(registrationId)} " +
          s"of worker ${targetWorker.toUniqueId}.")
    } else {
      statusSystem.handleWorkerHeartbeat(
        targetWorker.host,
        targetWorker.rpcPort,
        targetWorker.pushPort,
        targetWorker.fetchPort,
        targetWorker.replicatePort,
        disks.map { disk => disk.mountPoint -> disk }.toMap.asJava,
        userResourceConsumption,
        System.currentTimeMillis(),
        highWorkload,
        workerStatus,
        registrationId,
        requestId)
      // Later admissions, membership changes and leadership changes detach this reference.
      statsRef.foreach(_.set(workerStats.orNull))
    }

    val expiredShuffleKeys = new util.HashSet[String]
    // Older workers use these keys to build deletion paths without validating the application ID.
    for {
      shuffleKey <- activeShuffleKeys.asScala
      (appId, shuffleId) <- Utils.parseShuffleKeyForCleanup(shuffleKey)
    } {
      val shuffleIds = statusSystem.registeredAppAndShuffles.get(appId)
      if (shuffleIds == null || !shuffleIds.contains(shuffleId)) {
        expiredShuffleKeys.add(shuffleKey)
      }
    }
    ShuffleAuditLogger.batchAudit(
      expiredShuffleKeys.asScala.mkString(","),
      "EXPIRE",
      Seq(s"worker=${targetWorker.toUniqueId}"))

    val response = statusSystem.workersMap.synchronized {
      val current = registration.exists(_ eq statusSystem.workersMap.get(targetWorker.toUniqueId))
      val event = if (current) Option(statusSystem.workerEventInfos.get(targetWorker)) else None
      HeartbeatFromWorkerResponse(
        expiredShuffleKeys,
        current,
        event.map(_.getEventType).getOrElse(WorkerEventType.None),
        registrationId)
    }
    context.reply(response)
  }

  private def handleReviseLostShuffle(
      context: RpcCallContext,
      appId: String,
      lostShuffles: java.util.List[Integer],
      requestId: String) = {
    try {
      logInfo(s"Handle lost shuffles for ${appId} ${lostShuffles} ")
      statusSystem.handleReviseLostShuffles(appId, lostShuffles, requestId);
      ShuffleAuditLogger.batchAudit(
        lostShuffles.asScala.map { shuffleId =>
          Utils.makeShuffleKey(appId, shuffleId)
        }.mkString(","),
        "REVIVE")
      if (context != null) {
        context.reply(ReviseLostShufflesResponse(true, ""))
      }
    } catch {
      // Let the leader checker return a retryable failure.
      case e: Exception if HAHelper.isSubmitTimeout(e) => throw e
      case e: Exception =>
        context.reply(ReviseLostShufflesResponse(false, e.getMessage))
    }
  }

  private def handleWorkerExclude(
      context: RpcCallContext,
      workersToAdd: util.List[WorkerInfo],
      workersToRemove: util.List[WorkerInfo],
      requestId: String): Unit = {
    statusSystem.handleWorkerExclude(workersToAdd, workersToRemove, requestId)
    if (context != null) {
      context.reply(WorkerExcludeResponse(true))
    }
  }

  private def handleWorkerLost(
      context: RpcCallContext,
      host: String,
      rpcPort: Int,
      pushPort: Int,
      fetchPort: Int,
      replicatePort: Int,
      registrationId: String,
      requestId: String): Unit = {
    val targetWorker = new WorkerInfo(
      host,
      rpcPort,
      pushPort,
      fetchPort,
      replicatePort,
      -1,
      new util.HashMap[String, DiskInfo](),
      JavaUtils.newConcurrentHashMap[UserIdentifier, ResourceConsumption]())
    val worker: WorkerInfo = statusSystem.workersMap.get(targetWorker.toUniqueId)
    if (worker == null) {
      logWarning(s"Unknown worker $host:$rpcPort:$pushPort:$fetchPort:$replicatePort" +
        s" for WorkerLost handler!")
    } else if (worker.registrationId == registrationId) {
      statusSystem.handleWorkerLost(
        host,
        rpcPort,
        pushPort,
        fetchPort,
        replicatePort,
        registrationId,
        requestId)
    } else {
      logWarning(
        s"Ignoring WorkerLost for worker ${targetWorker.toUniqueId} " +
          s"(incoming registrationId=${registrationIdForLog(registrationId)}, " +
          s"current registrationId=${registrationIdForLog(worker.registrationId)}).")
    }
    if (context != null) {
      context.reply(WorkerLostResponse(true))
    }
  }

  def handleRegisterWorker(
      context: RpcCallContext,
      host: String,
      rpcPort: Int,
      pushPort: Int,
      fetchPort: Int,
      replicatePort: Int,
      internalPort: Int,
      networkLocation: String,
      disks: util.Map[String, DiskInfo],
      userResourceConsumption: util.Map[UserIdentifier, ResourceConsumption],
      requestId: String,
      registrationId: String): Unit = {
    val workerToRegister =
      new WorkerInfo(
        host,
        rpcPort,
        pushPort,
        fetchPort,
        replicatePort,
        internalPort,
        disks,
        userResourceConsumption)

    if (!workerHostAllowedToRegister(host)) {
      val msg =
        s"Worker ${workerToRegister.readableAddress} is not allowed to register due to host" +
          s" does not match the allow worker host pattern: ${allowWorkerHostPattern.orNull} " +
          s" or match the deny worker host pattern: ${denyWorkerHostPattern.orNull}."
      logError(msg)
      context.reply(RegisterWorkerResponse(false, msg))
      return
    }

    val previous = Option(statusSystem.workersMap.get(workerToRegister.toUniqueId))
    if (registrationId.nonEmpty && previous.exists(_.registrationId == registrationId)) {
      context.reply(RegisterWorkerResponse(true, ""))
      return
    }

    val message =
      if (previous.isDefined) {
        logWarning(
          s"Receive RegisterWorker while worker $workerToRegister already exists, re-register.")
        "Worker in snapshot, re-register."
      } else if (statusSystem.workerLostEvents.remove(workerToRegister)) {
        logWarning(s"Receive RegisterWorker while worker $workerToRegister in workerLostEvents.")
        "Worker in workerLostEvents, re-register."
      } else {
        ""
      }
    statusSystem.handleRegisterWorker(
      host,
      rpcPort,
      pushPort,
      fetchPort,
      replicatePort,
      internalPort,
      networkLocation,
      disks,
      userResourceConsumption,
      registrationId,
      requestId)
    logInfo(s"Registered worker $workerToRegister.")
    context.reply(RegisterWorkerResponse(true, message))
  }

  @VisibleForTesting
  def workerHostAllowedToRegister(workerHost: String): Boolean = {

    val allow = allowWorkerHostPattern match {
      case Some(allowPattern) => allowPattern.pattern.matcher(workerHost).matches()
      case None => true
    }

    if (!allow) return false

    denyWorkerHostPattern match {
      case Some(denyPattern) => !denyPattern.pattern.matcher(workerHost).matches()
      case None => true
    }
  }

  def handleRequestSlots(context: RpcCallContext, requestSlots: RequestSlots): Unit = {
    val numReducers = requestSlots.partitionIdList.size()
    val shuffleKey = Utils.makeShuffleKey(requestSlots.applicationId, requestSlots.shuffleId)

    var availableWorkers = workersAvailable(requestSlots.excludedWorkerSet)
    if (conf.tagsEnabled) {
      availableWorkers = tagsManager.getTaggedWorkers(
        requestSlots.userIdentifier,
        requestSlots.tagsExpr,
        availableWorkers)
    }

    val numAvailableWorkers = availableWorkers.size()

    if (numAvailableWorkers == 0) {
      logError(s"Offer slots for $shuffleKey failed due to all workers are excluded!")
      masterSource.incRequestSlotsFailed(StatusCode.WORKER_EXCLUDED)
      context.reply(
        RequestSlotsResponse(StatusCode.WORKER_EXCLUDED, new WorkerResource(), requestSlots.packed))
      return
    }

    val selectedWorkers = selectWorkers(
      availableWorkers,
      requestSlots.maxWorkers,
      slotsAssignMaxWorkers,
      requestSlots.shouldReplicate)
    // offer slots
    val slots =
      masterSource.sample(MasterSource.OFFER_SLOTS_TIME, s"offerSlots-${Random.nextInt()}") {
        statusSystem.workersMap.synchronized {
          SlotsAllocator.offerSlots(
            selectedWorkers,
            requestSlots.partitionIdList,
            requestSlots.shouldReplicate,
            requestSlots.shouldRackAware,
            requestSlots.availableStorageTypes,
            slotsAssignInterruptionAware,
            slotsAssignInterruptionAwareThreshold,
            slotsAssignStrategyManager.getStrategy)
        }
      }

    if (log.isDebugEnabled()) {
      val distributions = SlotsAllocator.slotsToDiskAllocations(slots)
      logDebug(
        s"allocate slots for shuffle $shuffleKey ${slots.asScala.map(m => m._1.toUniqueId -> m._2)}" +
          s" distributions: ${distributions.asScala.map(m => m._1.toUniqueId -> m._2)}")
    }

    // reply false if offer slots failed
    if (slots == null || slots.isEmpty) {
      logError(s"Offer slots for $numReducers reducers of $shuffleKey failed!")
      masterSource.incRequestSlotsFailed(StatusCode.SLOT_NOT_AVAILABLE)
      context.reply(RequestSlotsResponse(
        StatusCode.SLOT_NOT_AVAILABLE,
        new WorkerResource(),
        requestSlots.packed))
      return
    }

    // register shuffle success, update status
    statusSystem.handleRequestSlots(
      shuffleKey,
      requestSlots.hostname,
      Utils.getSlotsPerDisk(slots.asInstanceOf[WorkerResource])
        .asScala.map { case (worker, slots) => worker.toUniqueId -> slots }.asJava,
      requestSlots.requestId)
    val primaryLocationsByType = slots.values.asScala
      .flatMap(entry => entry._1.asScala) // ._1 extracts the primary location
      .groupBy(l => l.getStorageInfo.getType)
      .mapValues(locations => locations.size)
    var offerSlotsMsg = s"Successfully offered slots for $numReducers reducers of $shuffleKey" +
      s" on ${slots.size()} workers, primary types: $primaryLocationsByType"
    val workersNotSelected = availableWorkers.asScala.filter(!slots.containsKey(_))
    val offerSlotsExtraSize = Math.min(
      Math.max(
        slotsAssignExtraSlots,
        slotsAssignMinWorkers - slots.size()),
      workersNotSelected.size)
    if (offerSlotsExtraSize > 0) {
      var index = Random.nextInt(workersNotSelected.size)
      (1 to offerSlotsExtraSize).foreach(_ => {
        slots.put(
          workersNotSelected(index),
          (new util.ArrayList[PartitionLocation](), new util.ArrayList[PartitionLocation]()))
        index = (index + 1) % workersNotSelected.size
      })
      offerSlotsMsg += s", offered $offerSlotsExtraSize extra slots"
    }
    logInfo(offerSlotsMsg + ".")

    ShuffleAuditLogger.audit(
      shuffleKey,
      "OFFER_SLOTS",
      Seq(
        s"numReducers=$numReducers",
        s"workerNum=${slots.size()}",
        s"extraSlots=$offerSlotsExtraSize"))

    if (authEnabled) {
      pushApplicationMetaToWorkers(requestSlots.applicationId, slots.keySet())
    }
    context.reply(RequestSlotsResponse(
      StatusCode.SUCCESS,
      slots.asInstanceOf[WorkerResource],
      requestSlots.packed))
  }

  private def selectWorkers(
      candidates: util.List[WorkerInfo],
      numSelectMax: Int,
      numAssignMax: Int,
      shouldReplicate: Boolean): util.List[WorkerInfo] = {
    val numCandidates = candidates.size()
    if (numCandidates == 0) {
      return Collections.emptyList()
    }

    val numWorkers = Math.min(
      Math.max(
        if (shouldReplicate) 2 else 1,
        if (numSelectMax <= 0) numAssignMax
        else Math.min(numAssignMax, numSelectMax)),
      numCandidates)
    val startIndex = ThreadLocalRandom.current().nextInt(numCandidates)
    val selectedWorkers = new util.ArrayList[WorkerInfo](numWorkers)
    selectedWorkers.addAll(candidates.subList(
      startIndex,
      Math.min(numCandidates, startIndex + numWorkers)))
    if (startIndex + numWorkers > numCandidates) {
      selectedWorkers.addAll(candidates.subList(
        0,
        startIndex + numWorkers - numCandidates))
    }
    selectedWorkers
  }

  def handleRequestWorkers(context: RpcCallContext, requestWorkers: PbRequestWorkers): Unit = {

    val excludedWorkerSet =
      requestWorkers.getExcludedWorkerSetList.asScala
        .map(PbSerDeUtils.fromPbWorkerInfo)
        .toSet
    var availableWorkers = workersAvailable(excludedWorkerSet)
    if (conf.tagsEnabled) {
      availableWorkers = tagsManager.getTaggedWorkers(
        PbSerDeUtils.fromPbUserIdentifier(requestWorkers.getUserIdentifier),
        requestWorkers.getTagsExpr,
        availableWorkers)
    }
    if (availableWorkers.isEmpty) {
      logWarning(
        s"Offer workers for ${requestWorkers.getApplicationId} failed due to no available workers.")
      context.reply(PbRequestWorkersResponse.newBuilder()
        .setStatus(StatusCode.WORKER_EXCLUDED.getValue)
        .build())
      return
    }

    val candidates = new util.ArrayList[WorkerInfo]()
    availableWorkers.asScala
      .filter { worker =>
        !StorageInfo.localDiskAvailable(requestWorkers.getAvailableStorageTypes) ||
        worker.haveDisk
      }
      .foreach(candidates.add)
    val selectedWorkers = selectWorkers(
      candidates,
      requestWorkers.getMaxWorkers,
      splitSlotAssignMaxWorkers,
      requestWorkers.getShouldReplicate)
    if (selectedWorkers.isEmpty) {
      logWarning(
        s"Offer workers for ${requestWorkers.getApplicationId} failed due to no eligible workers.")
      context.reply(PbRequestWorkersResponse.newBuilder()
        .setStatus(StatusCode.SLOT_NOT_AVAILABLE.getValue)
        .build())
      return
    }

    if (authEnabled) {
      pushApplicationMetaToWorkers(requestWorkers.getApplicationId, selectedWorkers)
    }
    context.reply(PbRequestWorkersResponse.newBuilder()
      .setStatus(StatusCode.SUCCESS.getValue)
      .addAllWorkers(
        selectedWorkers.asScala.map { worker =>
          PbSerDeUtils.toPbWorkerInfo(worker, true, true).toBuilder
            .setNetworkLocation(worker.networkLocation)
            .build()
        }.asJava)
      .build())
  }

  def pushApplicationMetaToWorkers(
      applicationId: String,
      workers: util.Collection[WorkerInfo]): Unit = {
    // Pass application registration information to the workers
    val pbApplicationMeta = PbApplicationMeta.newBuilder()
      .setAppId(applicationId)
      .setSecret(secretRegistry.getSecretKey(applicationId))
      .build()
    val transportMessage =
      new TransportMessage(MessageType.APPLICATION_META, pbApplicationMeta.toByteArray)
    val workerSet = workersAssignedToApp.computeIfAbsent(
      applicationId,
      new util.function.Function[String, util.Set[WorkerInfo]] {
        override def apply(key: String): util.Set[WorkerInfo] =
          util.Collections.newSetFromMap(JavaUtils.newConcurrentHashMap[
            WorkerInfo,
            java.lang.Boolean]())
      })
    workers.asScala.foreach { worker =>
      // The app meta info is send to a Worker only if it wasn't previously sent.
      if (workerSet.add(worker)) {
        sendApplicationMetaExecutor.submit(new Runnable {
          override def run(): Unit = {
            logDebug(s"Sending app registration info to ${worker.host}:${worker.internalPort}")
            internalRpcEnvInUse.setupEndpointRef(
              RpcAddress.apply(worker.host, worker.internalPort),
              RpcNameConstants.WORKER_INTERNAL_EP).send(transportMessage)
          }
        })
      }
    }
  }

  def handleUnregisterShuffle(
      context: RpcCallContext,
      applicationId: String,
      shuffleId: Int,
      requestId: String): Unit = {
    val shuffleKey = Utils.makeShuffleKey(applicationId, shuffleId)
    statusSystem.handleUnRegisterShuffle(shuffleKey, requestId)
    logInfo(s"Unregister shuffle $shuffleKey")
    ShuffleAuditLogger.audit(shuffleKey, "UNREGISTER")
    context.reply(UnregisterShuffleResponse(StatusCode.SUCCESS))
  }

  def batchHandleUnregisterShuffles(
      context: RpcCallContext,
      applicationId: String,
      shuffleIds: List[Integer],
      requestId: String): Unit = {
    val shuffleKeys =
      shuffleIds.map(shuffleId => Utils.makeShuffleKey(applicationId, shuffleId)).asJava
    statusSystem.handleBatchUnRegisterShuffles(shuffleKeys, requestId)
    logInfo(s"BatchUnregister shuffle $shuffleKeys")
    ShuffleAuditLogger.batchAudit(shuffleKeys.asScala.mkString(","), "BATCH_UNREGISTER")
    context.reply(BatchUnregisterShuffleResponse(StatusCode.SUCCESS, shuffleIds.asJava))
  }

  private def handleReportNodeUnavailable(
      context: RpcCallContext,
      failedWorkers: util.List[WorkerInfo],
      requestId: String): Unit = {
    logInfo(s"Receive ReportNodeFailure $failedWorkers, current excluded workers" +
      s"${statusSystem.excludedWorkers}")
    statusSystem.handleReportWorkerUnavailable(failedWorkers, requestId)
    context.reply(OneWayMessageResponse)
  }

  private def handleWorkerDecommission(
      context: RpcCallContext,
      workers: util.List[WorkerInfo],
      requestId: String): Unit = {
    logInfo(s"Receive ReportWorkerDecommission $workers, current decommission workers" +
      s"${statusSystem.excludedWorkers}")
    statusSystem.handleReportWorkerDecommission(workers, requestId)
    context.reply(OneWayMessageResponse)
  }

  def handleApplicationLost(context: RpcCallContext, appId: String, requestId: String): Unit = {
    val validStorageId =
      try {
        Utils.validateApplicationId(appId)
        true
      } catch {
        case e: IllegalArgumentException if context == null =>
          logWarning("Retiring an application with an invalid recovered storage identifier.", e)
          false
      }
    nonEagerHandler.submit(new Runnable {
      // The caller's leader check has already returned, so failures must be reported from here.
      override def run(): Unit = executeWithLeaderChecker(
        context, {
          workersAssignedToApp.remove(appId)
          statusSystem.handleAppLost(appId, requestId)
          quotaManager.handleAppLost(appId)
          logInfo(s"Removed application $appId")
          if (validStorageId && remoteStorageDirs.isDefined) {
            checkAndCleanExpiredAppDirsOnDFS(appId)
          }
          if (context != null) {
            context.reply(ApplicationLostResponse(StatusCode.SUCCESS))
          }
        })
    })
  }

  private def checkAndCleanExpiredAppDirsOnDFS(expiredDir: String = ""): Unit = {
    if (expiredDir.nonEmpty) {
      Utils.validateApplicationId(expiredDir)
    }
    if (hadoopFs == null) {
      try {
        hadoopFs = CelebornHadoopUtils.getHadoopFS(conf)
      } catch {
        case e: Exception =>
          logError("Celeborn initialize DFS failed.", e)
          throw e
      }
    }
    remoteStorageDirs.foreach(_.foreach {
      case (_, dir) => processDir(dir, expiredDir)
    })
  }

  private def processDir(dfsDir: String, expiredDir: String): Unit = {
    val dfsWorkPath = new Path(dfsDir, conf.workerWorkingDir)
    hadoopFs.asScala.map(_._2).filter(_.exists(dfsWorkPath)).foreach { fs =>
      if (expiredDir.nonEmpty) {
        val dirToDelete = new Path(dfsWorkPath, expiredDir)
        // delete specific app dir on application lost
        CelebornHadoopUtils.deleteDFSPathOrLogError(fs, dirToDelete, true)
      } else {
        val iter = fs.listStatusIterator(dfsWorkPath)
        while (iter.hasNext && isMasterActive == 1) {
          val fileStatus = iter.next()
          if (!statusSystem.appHeartbeatTime.containsKey(fileStatus.getPath.getName)) {
            CelebornHadoopUtils.deleteDFSPathOrLogError(fs, fileStatus.getPath, true)
          }
        }

      }
    }
  }

  private def gaugeShuffleFallbackCounts(): Unit = {
    statusSystem.shuffleFallbackCounts.keySet().asScala.foreach { fallbackPolicy =>
      masterSource.addGauge(
        MasterSource.SHUFFLE_FALLBACK_COUNT,
        Map("fallbackPolicy" -> fallbackPolicy)) { () =>
        Option(statusSystem.shuffleFallbackCounts.get(fallbackPolicy)).getOrElse(0L)
      }
    }
  }

  private def handleRegisterApplicationInfo(
      context: RpcCallContext,
      appId: String,
      userIdentifier: UserIdentifier,
      extraInfo: JMap[String, String],
      requestId: String): Unit = {
    statusSystem.handleRegisterApplicationInfo(appId, userIdentifier, extraInfo, requestId)
    context.reply(OneWayMessageResponse)
  }

  private def handleHeartbeatFromApplication(
      context: RpcCallContext,
      appId: String,
      totalWritten: Long,
      fileCount: Long,
      shuffleCount: Long,
      applicationCount: Long,
      shuffleFallbackCounts: util.Map[String, java.lang.Long],
      applicationFallbackCounts: util.Map[String, java.lang.Long],
      needCheckedWorkerList: util.List[WorkerInfo],
      requestId: String,
      shouldResponse: Boolean,
      clientMetrics: util.Map[String, ClientMetric],
      metricLabels: util.Map[String, String],
      terminal: Boolean): Unit = {
    val (clientGauges, clientCounters, clientMetricLabels) =
      if (masterClientMetricsEnabled && !metricLabels.isEmpty) {
        val gauges = new util.HashMap[String, java.lang.Long]()
        val counters = new util.HashMap[String, java.lang.Long]()
        clientMetrics.asScala.foreach { case (name, metric) =>
          metric.metricType match {
            case MetricType.Gauge => gauges.put(name, metric.value)
            case MetricType.Counter => counters.put(name, metric.value)
          }
        }
        (gauges, counters, metricLabels)
      } else {
        (
          Collections.emptyMap[String, java.lang.Long](),
          Collections.emptyMap[String, java.lang.Long](),
          Collections.emptyMap[String, String]())
      }
    val applyHeartbeat: (
        String,
        Long,
        Long,
        Long,
        Long,
        util.Map[String, java.lang.Long],
        util.Map[String, java.lang.Long],
        Long,
        util.Map[String, java.lang.Long],
        util.Map[String, java.lang.Long],
        util.Map[String, String],
        String) => Unit =
      if (terminal) statusSystem.handleTerminalAppHeartbeat _
      else statusSystem.handleAppHeartbeat _
    applyHeartbeat(
      appId,
      totalWritten,
      fileCount,
      shuffleCount,
      applicationCount,
      shuffleFallbackCounts,
      applicationFallbackCounts,
      System.currentTimeMillis(),
      clientGauges,
      clientCounters,
      clientMetricLabels,
      requestId)

    gaugeShuffleFallbackCounts()
    val unknownWorkers = needCheckedWorkerList.asScala.filterNot(w =>
      statusSystem.workersMap.containsKey(w.toUniqueId)).asJava
    if (shouldResponse) {
      // UserResourceConsumption and DiskInfo are eliminated from WorkerInfo
      // during serialization of HeartbeatFromApplicationResponse
      val appRelatedShuffles =
        statusSystem.registeredAppAndShuffles.getOrDefault(appId, Collections.emptySet())
      context.reply(HeartbeatFromApplicationResponse(
        StatusCode.SUCCESS,
        new util.ArrayList(
          (statusSystem.excludedWorkers.asScala ++ statusSystem.manuallyExcludedWorkers.asScala).asJava),
        unknownWorkers,
        new util.ArrayList[WorkerInfo](
          (statusSystem.shutdownWorkers.asScala ++ statusSystem.decommissionWorkers.asScala).asJava),
        new util.ArrayList(appRelatedShuffles),
        quotaManager.checkApplicationQuotaStatus(appId)))
    } else {
      context.reply(OneWayMessageResponse)
    }
  }

  private def handleRemoveWorkersUnavailableInfos(
      context: RpcCallContext,
      unavailableWorkers: util.List[WorkerInfo],
      requestId: String): Unit = {
    statusSystem.handleRemoveWorkersUnavailableInfo(unavailableWorkers, requestId)
    if (context != null) {
      context.reply(RemoveWorkersUnavailableInfoResponse(true))
    }
  }

  private[master] def handleCheckQuota(
      userIdentifier: UserIdentifier,
      context: RpcCallContext): Unit = {
    if (conf.quotaEnabled) {
      context.reply(quotaManager.checkUserQuotaStatus(userIdentifier))
    } else {
      context.reply(CheckQuotaResponse(true, ""))
    }
  }

  private def handleCheckWorkersAvailable(context: RpcCallContext): Unit = {
    context.reply(CheckWorkersAvailableResponse(!statusSystem.availableWorkers.isEmpty))
  }

  private def handleWorkerEvent(
      requestId: String,
      workerEventTypeValue: Int,
      workers: util.List[WorkerInfo],
      context: RpcCallContext): Unit = {
    statusSystem.handleWorkerEvent(workerEventTypeValue, workers, requestId)
    context.reply(PbWorkerEventResponse.newBuilder().setSuccess(true).build())
  }

  private def workersAvailable(
      tmpExcludedWorkerList: Set[WorkerInfo] = Set.empty): util.List[WorkerInfo] = {
    if (tmpExcludedWorkerList.isEmpty) {
      new util.ArrayList[WorkerInfo](statusSystem.availableWorkers)
    } else {
      val availableWorkers = new util.HashSet(statusSystem.availableWorkers)
      tmpExcludedWorkerList.foreach(availableWorkers.remove)
      new util.ArrayList[WorkerInfo](availableWorkers)
    }
  }

  private def handleRequestForApplicationMeta(
      context: RpcCallContext,
      pb: PbApplicationMetaRequest): Unit = {
    val appId = pb.getAppId
    logDebug(s"Handling request for application meta info $appId.")
    val secret = secretRegistry.getSecretKey(appId)
    if (secret == null) {
      logWarning(s"Could not find the application meta of $appId.")
      context.sendFailure(new CelebornException(s"$appId is not registered."))
    } else {
      val pbApplicationMeta = PbApplicationMeta.newBuilder()
        .setAppId(appId)
        .setSecret(secret)
        .build()
      val transportMessage =
        new TransportMessage(MessageType.APPLICATION_META, pbApplicationMeta.toByteArray)
      context.reply(transportMessage)
    }
  }

  override def getMasterGroupInfo: String = {
    val sb = new StringBuilder
    sb.append("====================== Master Group INFO ==============================\n")
    sb.append(getMasterGroupInfoInternal)
    sb.toString()
  }

  private def getWorkers: String = {
    statusSystem.workersMap.values().asScala.mkString("\n")
  }

  override def handleWorkerEvent(
      workerEventType: WorkerEventType,
      workers: Seq[WorkerInfo]): HandleResponse = {
    val sb = new StringBuilder()
    try {
      val workerEventResponse = self.askSync[PbWorkerEventResponse](WorkerEventRequest(
        workers.asJava,
        workerEventType,
        MasterClient.genRequestId()))
      if (workerEventResponse.getSuccess) {
        sb.append(
          s"handle $workerEventType for ${workers.map(_.readableAddress()).mkString(",")} successfully")
      } else {
        sb.append(
          s"handle $workerEventType for ${workers.map(_.readableAddress).mkString(",")} failed")
      }
      workerEventResponse.getSuccess -> sb.toString()
    } catch {
      case e: Throwable =>
        val message =
          s"handle $workerEventType for ${workers.map(_.readableAddress()).mkString(
            ",")} failed, message: ${e.getMessage}"
        logError(message, e)
        sb.append(message)
        false -> sb.toString()
    }
  }

  override def updateInterruptionNotice(workerInterruptionNotices: Map[String, Long])
      : HandleResponse = {
    try {
      statusSystem.workersMap.values().asScala.foreach { workerInfo =>
        workerInterruptionNotices.get(workerInfo.toUniqueId) match {
          case Some(update) => workerInfo.nextInterruptionNotice = update
          case None => workerInfo.nextInterruptionNotice = Long.MaxValue
        }
      }
      true -> "updateInterruptionNotice successful."
    } catch {
      case e: Throwable =>
        val errorMessage =
          s"updateInterruptionNotice for ${workerInterruptionNotices.keys.mkString(",")}" +
            s" failed, message: ${e.getMessage}"
        logError(errorMessage, e)
        false -> errorMessage
    }
  }

  override def getWorkerInfo: String = {
    val sb = new StringBuilder
    sb.append("====================== Workers Info in Master =========================\n")
    sb.append(getWorkers)
    sb.toString()
  }

  override def getLostWorkers: String = {
    val sb = new StringBuilder
    sb.append("======================= Lost Workers in Master ========================\n")
    statusSystem.lostWorkers.asScala.toSeq.sortBy(_._2).foreach { case (worker, time) =>
      sb.append(s"${worker.toUniqueId.padTo(50, " ").mkString}${Utils.formatTimestamp(time)}\n")
    }
    sb.toString()
  }

  override def getShutdownWorkers: String = {
    val sb = new StringBuilder
    sb.append("===================== Shutdown Workers in Master ======================\n")
    statusSystem.shutdownWorkers.asScala.foreach { worker =>
      sb.append(s"${worker.toUniqueId}\n")
    }
    sb.toString()
  }

  override def getDecommissionWorkers: String = {
    val sb = new StringBuilder
    sb.append("===================== Decommission Workers in Master ======================\n")
    statusSystem.decommissionWorkers.asScala.foreach { worker =>
      sb.append(s"${worker.toUniqueId}\n")
    }
    sb.toString()
  }

  override def getExcludedWorkers: String = {
    val sb = new StringBuilder
    sb.append("===================== Excluded Workers in Master ======================\n")
    (statusSystem.excludedWorkers.asScala ++ statusSystem.manuallyExcludedWorkers.asScala).foreach {
      worker => sb.append(s"${worker.toUniqueId}\n")
    }
    sb.toString()
  }

  override def getHostnameList: String = {
    val sb = new StringBuilder
    sb.append("================= LifecycleManager Hostname List ======================\n")
    statusSystem.hostnameSet.asScala.foreach { host =>
      sb.append(s"$host\n")
    }
    sb.toString()
  }

  override def getApplicationList: String = {
    val sb = new StringBuilder
    sb.append("================= LifecycleManager Application List ======================\n")
    statusSystem.appHeartbeatTime.asScala.toSeq.sortBy(_._2).foreach { case (appId, time) =>
      sb.append(s"${appId.padTo(40, " ").mkString}${Utils.formatTimestamp(time)}\n")
    }
    sb.toString()
  }

  override def getShuffleList: String = {
    val sb = new StringBuilder
    sb.append("======================= Shuffle Key List ============================\n")
    statusSystem.registeredAppAndShuffles.asScala.foreach { shuffleKey =>
      val appId = shuffleKey._1
      shuffleKey._2.asScala.foreach { id =>
        sb.append(s"$appId-${id}\n")
      }
    }
    sb.toString()
  }

  def unregisterShuffles(
      applicationId: String,
      shuffleIds: util.List[Integer]): HandleResponse = {
    val shuffleKeys =
      shuffleIds.asScala.map(Utils.makeShuffleKey(applicationId, _)).mkString(", ")
    val response = self.askSync[PbBatchUnregisterShuffleResponse](
      BatchUnregisterShuffles(applicationId, shuffleIds, MasterClient.genRequestId()))
    val status = StatusCode.fromValue(response.getStatus)
    val success = status == StatusCode.SUCCESS
    if (success) {
      (success, s"Unregistered shuffles $shuffleKeys.")
    } else {
      (success, s"Failed to unregister shuffles $shuffleKeys: $status.")
    }
  }

  override def exclude(
      addWorkers: Seq[WorkerInfo],
      removeWorkers: Seq[WorkerInfo]): HandleResponse = {
    val sb = new StringBuilder
    val workerExcludeResponse = self.askSync[PbWorkerExcludeResponse](WorkerExclude(
      addWorkers.asJava,
      removeWorkers.asJava,
      MasterClient.genRequestId()))
    if (workerExcludeResponse.getSuccess) {
      sb.append(
        s"Excluded workers add ${addWorkers.map(_.readableAddress).mkString(
          ",")} and remove ${removeWorkers.map(_.readableAddress).mkString(",")} successfully.\n")
    } else {
      sb.append(
        s"Failed to Exclude workers add ${addWorkers.map(_.readableAddress).mkString(
          ",")} and remove ${removeWorkers.map(_.readableAddress).mkString(",")}.\n")
    }
    val unknownExcludedWorkers =
      (addWorkers ++ removeWorkers).filterNot(w =>
        statusSystem.workersMap.containsKey(w.toUniqueId))
    if (unknownExcludedWorkers.nonEmpty) {
      sb.append(
        s"Unknown workers ${unknownExcludedWorkers.map(_.readableAddress).mkString(",")}." +
          s" Currently total ${statusSystem.manuallyExcludedWorkers.size()}" +
          s" workers excluded manually in Master.")
    }
    workerExcludeResponse.getSuccess -> sb.toString()
  }

  def removeWorkersUnavailableInfo(unavailableWorkers: Seq[WorkerInfo]): HandleResponse = {
    val removeWorkersUnavailableInfoResponse =
      self.askSync[PbRemoveWorkersUnavailableInfoResponse](RemoveWorkersUnavailableInfo(
        unavailableWorkers.asJava,
        MasterClient.genRequestId()))
    if (removeWorkersUnavailableInfoResponse.getSuccess) {
      true -> s"Remove unavailable info for workers ${unavailableWorkers.map(_.readableAddress).mkString(",")} successfully."
    } else {
      false -> s"Failed to remove unavailable info for workers ${unavailableWorkers.map(
        _.readableAddress).mkString(",")}."
    }
  }

  private[master] def isMasterActive: Int = {
    // use int rather than bool for better monitoring on dashboard
    val isActive =
      if (haEnabled) {
        if (statusSystem.asInstanceOf[HAMasterMetaManager].getRatisServer.isLeader) {
          1
        } else {
          0
        }
      } else {
        1
      }
    isActive
  }

  private def getMasterGroupInfoInternal: String = {
    if (haEnabled) {
      val sb = new StringBuilder
      val groupInfo = statusSystem.asInstanceOf[HAMasterMetaManager].getRatisServer.getGroupInfo
      sb.append(s"group id: ${groupInfo.getGroup.getGroupId.getUuid}\n")

      def getLeader(roleInfo: RaftProtos.RoleInfoProto): RaftProtos.RaftPeerProto = {
        if (roleInfo == null) {
          return null
        }
        if (roleInfo.getRole == RaftPeerRole.LEADER) {
          return roleInfo.getSelf
        }
        val followerInfo = roleInfo.getFollowerInfo
        if (followerInfo == null) {
          return null
        }
        followerInfo.getLeaderInfo.getId
      }

      val leader = getLeader(groupInfo.getRoleInfoProto)
      if (leader == null) {
        sb.append("leader not found\n")
      } else {
        sb.append(s"leader info: ${leader.getId.toStringUtf8}(${leader.getAddress})\n\n")
      }
      sb.append(groupInfo.getCommitInfos)
      sb.append("\n")
      sb.toString()
    } else {
      "HA is not enabled"
    }
  }

  private def getRatisServer: HARaftServer = {
    if (haEnabled) {
      statusSystem.asInstanceOf[HAMasterMetaManager].getRatisServer
    } else {
      null
    }
  }

  private def getRatisApplyCompletedIndex: Long = {
    val ratisServer = getRatisServer
    if (ratisServer != null) {
      ratisServer.getMasterStateMachine.getLastAppliedTermIndex.getIndex
    } else {
      0
    }
  }

  private def getRatisApplyLag: Long = {
    val ratisServer = statusSystem.asInstanceOf[HAMasterMetaManager].getRatisServer
    if (ratisServer != null) {
      try {
        val committed = ratisServer.getLastCommittedIndex
        val applied = ratisServer.getMasterStateMachine.getLastFullyAppliedIndex
        math.max(0L, committed - applied)
      } catch {
        case e: Exception =>
          logDebug("Failed to get Ratis commit index.", e)
          0L
      }
    } else {
      0L
    }
  }

  private def getRatisPendingSubmitCount: Int = {
    val ratisServer = getRatisServer
    if (ratisServer != null) {
      ratisServer.getPendingSubmitCount
    } else {
      0
    }
  }

  private def getRatisOldestPendingSubmitAgeMs: Long = {
    val ratisServer = getRatisServer
    if (ratisServer != null) {
      ratisServer.getOldestPendingSubmitAgeMs
    } else {
      0L
    }
  }

  private def getRatisSubmitTimeoutCount: Long = {
    val ratisServer = getRatisServer
    if (ratisServer != null) {
      ratisServer.getSubmitTimeoutCount
    } else {
      0L
    }
  }

  private def getRatisLeaderStepDownCount(reason: HARaftServer.StepDownReason): Long = {
    val ratisServer = getRatisServer
    if (ratisServer != null) {
      ratisServer.getStepDownCount(reason)
    } else {
      0L
    }
  }

  override def healthCheck(): HandleResponse = {
    val ratisServer = getRatisServer
    // Without automatic step-down a stall is only reported through metrics and logs, so that a
    // liveness probe does not restart leaders one after another while shared storage is slow.
    if (ratisServer != null && ratisServer.isLeaderStalled &&
      ratisServer.isLeaderProgressCheckEnabled && ratisServer.isLeader) {
      (false, ratisServer.getLeaderStallReason)
    } else {
      super.healthCheck()
    }
  }

  override def getWorkerEventInfo(): String = {
    val sb = new StringBuilder
    sb.append("======================= Workers Event in Master ========================\n")
    statusSystem.workerEventInfos.asScala.foreach { case (worker, workerEventInfo) =>
      sb.append(s"${worker.toUniqueId.padTo(50, " ").mkString}$workerEventInfo\n")
    }
    sb.toString()
  }

  override def initialize(): Unit = {
    super.initialize()
    logInfo("Master started.")

    // SIGTERM triggers leadership transfer (in stop()) then immediate HTTP/RPC teardown.
    // EXIT_IMMEDIATELY is intentional: once Raft leadership is transferred and RPC is
    // stopped, there is no need to drain HTTP connections.
    ShutdownHookManager.get().addShutdownHook(
      ThreadUtils.newThread(
        new Runnable {
          override def run(): Unit = {
            logInfo("Shutdown hook called for Master.")
            stop(CelebornExitKind.EXIT_IMMEDIATELY)
          }
        },
        "master-shutdown-hook-thread"),
      100,
      conf.haMasterGracefulShutdownTimeoutMs,
      java.util.concurrent.TimeUnit.MILLISECONDS)

    rpcEnv.awaitTermination()
    if (conf.internalPortEnabled) {
      internalRpcEnvInUse.awaitTermination()
    }
  }

  override def stop(exitKind: Int): Unit = synchronized {
    if (!stopped) {
      stopping = true
      logInfo("Stopping Master")
      // Transfer Raft leadership before shutting down so other masters can
      // immediately take over without waiting for heartbeat timeout.
      val transferLeadership = conf.haMasterGracefulShutdownEnabled
      statusSystem match {
        case ha: HAMasterMetaManager =>
          val heartbeatAggregator = ha.getHeartbeatAggregator
          if (heartbeatAggregator != null) {
            try {
              heartbeatAggregator.stop()
            } catch {
              case e: Exception =>
                logError("Failed to stop heartbeat aggregator during Master shutdown.", e)
            }
          }
          val ratisServer = ha.getRatisServer
          if (ratisServer != null) {
            try {
              ratisServer.stop(transferLeadership)
            } catch {
              case e: Exception =>
                logError("Failed to stop Raft server during Master shutdown.", e)
            }
          }
        case _ => // single-master mode, no Raft server to stop
      }
      rpcEnv.stop(self)
      if (conf.internalPortEnabled) {
        internalRpcEnvInUse.stop(internalRpcEndpointRef)
      }
      super.stop(exitKind)
      logInfo("Master stopped.")
      stopped = true
    }
  }
}

private[deploy] object Master extends Logging {
  // Keep this allowlist in sync when adding application messages to the external Master RPC endpoint.
  private val ExternalApplicationOperations: Set[Class[_]] = Set(
    classOf[RegisterApplicationInfo],
    classOf[HeartbeatFromApplication],
    classOf[RequestSlots],
    classOf[PbRequestWorkers],
    classOf[PbBatchUnregisterShuffles],
    classOf[PbUnregisterShuffle],
    classOf[ApplicationLost],
    classOf[PbReviseLostShuffles],
    classOf[CheckQuota],
    classOf[PbCheckWorkersAvailable],
    classOf[PbApplicationMetaRequest])

  def main(args: Array[String]): Unit = {
    SignalUtils.registerLogger(log)
    val conf = new CelebornConf()
    val masterArgs = new MasterArguments(args, conf)
    try {
      val master = new Master(conf, masterArgs)
      master.initialize()
    } catch {
      case e: Throwable =>
        logError("Initialize master failed.", e)
        System.exit(-1)
    }
  }
}
