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

package org.apache.celeborn.client

import java.lang.{Byte => JByte}
import java.nio.ByteBuffer
import java.security.SecureRandom
import java.util
import java.util.{function, List => JList}
import java.util.concurrent._
import java.util.concurrent.atomic.{AtomicInteger, LongAdder}
import java.util.function.{BiConsumer, BiFunction, Consumer}

import scala.collection.JavaConverters._
import scala.collection.generic.CanBuildFrom
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.Duration
import scala.util.Random
import scala.util.control.NonFatal

import com.google.common.annotations.VisibleForTesting
import com.google.common.cache.{Cache, CacheBuilder}

import org.apache.celeborn.client.LifecycleManager.{ShuffleAllocatedWorkers, ShuffleFailedWorkers}
import org.apache.celeborn.client.listener.{ExcludedWorkersListener, MapperEndCallback, PartitionReviveListener, ShuffleAssignmentListener, ShuffleCommitListener, ShuffleMappingListener, WorkerStatusListener}
import org.apache.celeborn.client.listener.ShuffleMappingListener.FetchStatus
import org.apache.celeborn.common.{CelebornConf, CommitMetadata}
import org.apache.celeborn.common.CelebornConf.ACTIVE_STORAGE_TYPES
import org.apache.celeborn.common.client.{ApplicationInfoProvider, MasterClient}
import org.apache.celeborn.common.identity.{IdentityProvider, UserIdentifier}
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.meta.{ApplicationMeta, ShufflePartitionLocationInfo, WorkerInfo}
import org.apache.celeborn.common.metrics.ClientMetric
import org.apache.celeborn.common.metrics.source.Role
import org.apache.celeborn.common.network.protocol.{SerdeVersion, TransportMessagesHelper}
import org.apache.celeborn.common.network.sasl.registration.RegistrationInfo
import org.apache.celeborn.common.protocol._
import org.apache.celeborn.common.protocol.RpcNameConstants.WORKER_EP
import org.apache.celeborn.common.protocol.message.ControlMessages._
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.rpc._
import org.apache.celeborn.common.rpc.{ClientSaslContextBuilder, RpcSecurityContext, RpcSecurityContextBuilder}
import org.apache.celeborn.common.rpc.netty.{LocalNettyRpcCallContext, RemoteNettyRpcCallContext}
import org.apache.celeborn.common.util.{JavaUtils, PbSerDeUtils, ThreadUtils, Utils}
// Can Remove this if celeborn don't support scala211 in future
import org.apache.celeborn.common.util.FunctionConverter._
import org.apache.celeborn.common.util.ThreadUtils.awaitResult
import org.apache.celeborn.common.util.Utils.UNKNOWN_APP_SHUFFLE_ID
import org.apache.celeborn.common.write.LocationPushFailedBatches

object LifecycleManager {
  // shuffle id -> partition id -> partition locations
  type ShuffleFileGroups =
    ConcurrentHashMap[Int, ConcurrentHashMap[Integer, util.Set[PartitionLocation]]]
  // shuffle id -> partition uniqueId -> PushFailedBatch set
  type ShufflePushFailedBatches =
    ConcurrentHashMap[Int, util.HashMap[String, LocationPushFailedBatches]]
  type ShuffleAllocatedWorkers =
    ConcurrentHashMap[Int, ConcurrentHashMap[String, ShufflePartitionLocationInfo]]
  type ShuffleFailedWorkers = ConcurrentHashMap[WorkerInfo, (StatusCode, Long)]

  // Push failures caused by the replica, which count against the replica worker.
  private val replicaReviveCauses = Set(
    StatusCode.PUSH_DATA_WRITE_FAIL_REPLICA,
    StatusCode.PUSH_DATA_CREATE_CONNECTION_FAIL_REPLICA,
    StatusCode.PUSH_DATA_CONNECTION_EXCEPTION_REPLICA,
    StatusCode.PUSH_DATA_TIMEOUT_REPLICA,
    StatusCode.PUSH_DATA_FAIL_NON_CRITICAL_CAUSE_REPLICA,
    StatusCode.PUSH_DATA_REPLICA_WORKER_EXCLUDED,
    StatusCode.REPLICATE_DATA_FAILED)
}

class LifecycleManager(val appUniqueId: String, val conf: CelebornConf) extends RpcEndpoint
  with Logging {

  Utils.validateApplicationId(appUniqueId)

  private val lifecycleHost = Utils.localHostName(conf)

  private val shuffleExpiredCheckIntervalMs = conf.shuffleExpiredCheckIntervalMs
  private val slotsAssignMaxWorkers = conf.clientSlotAssignMaxWorkers
  private val pushReplicateEnabled = conf.clientPushReplicateEnabled
  private val pushRackAwareEnabled = conf.clientReserveSlotsRackAwareEnabled
  private val partitionSplitThreshold = conf.shufflePartitionSplitThreshold
  private val partitionSplitMode = conf.shufflePartitionSplitMode
  // shuffle id -> partition type
  private val shufflePartitionType = JavaUtils.newConcurrentHashMap[Int, PartitionType]()
  private val rangeReadFilter = conf.shuffleRangeReadFilterEnabled
  private val unregisterShuffleTime = JavaUtils.newConcurrentHashMap[Int, Long]()

  val registeredShuffle = ConcurrentHashMap.newKeySet[Int]()
  val shuffleCount = new LongAdder()
  val applicationCount = new LongAdder()
  val shuffleFallbackCounts = JavaUtils.newConcurrentHashMap[String, java.lang.Long]()
  val applicationFallbackCounts = JavaUtils.newConcurrentHashMap[String, java.lang.Long]()
  // maintain each shuffle's map relation of WorkerInfo and partition location
  val shuffleAllocatedWorkers = new ShuffleAllocatedWorkers
  // shuffle id -> (partitionId -> newest PartitionLocation)
  val latestPartitionLocation =
    JavaUtils.newConcurrentHashMap[Int, ConcurrentHashMap[Int, PartitionLocation]]()
  private val userIdentifier: UserIdentifier = IdentityProvider.instantiate(conf).provide()
  private val availableStorageTypes = conf.availableStorageTypes
  private val storageTypes =
    conf.get(ACTIVE_STORAGE_TYPES).split(",").map(StorageInfo.Type.valueOf).toList
  // app shuffle id -> LinkedHashMap of (app shuffle identifier, (shuffle id, fetch status))
  private val shuffleIdMapping = JavaUtils.newConcurrentHashMap[
    Int,
    scala.collection.mutable.LinkedHashMap[String, (Int, Boolean)]]()
  private val celebornShuffleIdToAppShuffleIdMap = JavaUtils.newConcurrentHashMap[Int, Integer]()
  // Partial-read integrity failures must survive physical shuffle generations. Spark can retain
  // successful sibling task results when rerunning a stage, including results from corrupt data.
  private val failedIntegrityShuffles = JavaUtils.newConcurrentHashMap[Int, String]()
  private val shuffleIdGenerator = new AtomicInteger(0)
  // Only without replication: with it a file on a failed disk still has its peer.
  private val invalidateDataLostShufflesEnabled =
    conf.clientStageRerunInvalidateDataLostShufflesEnabled && !pushReplicateEnabled
  private val checkLostShufflesAskTimeout = conf.clientRpcCheckLostShufflesAskTimeout
  // app shuffle id -> whether shuffle is determinate, rerun of a indeterminate shuffle gets different result
  private val appShuffleDeterminateMap = JavaUtils.newConcurrentHashMap[Int, Boolean]();

  private val rpcCacheSize = conf.clientRpcCacheSize
  private val rpcCacheConcurrencyLevel = conf.clientRpcCacheConcurrencyLevel
  private val rpcCacheExpireTime = conf.clientRpcCacheExpireTime
  private val rpcMaxRetires = conf.clientRpcMaxRetries
  private val rpcAskTimeoutMs = conf.rpcAskTimeout.duration.toMillis

  private val batchRemoveExpiredShufflesEnabled = conf.batchHandleRemoveExpiredShufflesEnabled

  private val excludedWorkersFilter = conf.registerShuffleFilterExcludedWorkerEnabled

  private val dynamicResourceUpdateTime = conf.clientShuffleDynamicResourceUpdateTime
  private val endpointReadyWorkersRefreshLock = new Object
  private var endpointReadyWorkersRefreshInProgress = false
  private var lastEndpointReadyWorkersRefreshAttemptTime = 0L

  private val registerShuffleResponseRpcCache: Cache[Int, ByteBuffer] = CacheBuilder.newBuilder()
    .concurrencyLevel(rpcCacheConcurrencyLevel)
    .expireAfterAccess(rpcCacheExpireTime, TimeUnit.MILLISECONDS)
    .maximumSize(rpcCacheSize)
    .build().asInstanceOf[Cache[Int, ByteBuffer]]

  private val clientTagsExpr = conf.tagsExpr
  private val mockDestroyFailure = conf.testMockDestroySlotsFailure
  private val authEnabled = conf.authEnabledOnClient
  private var applicationMeta: ApplicationMeta = _
  @VisibleForTesting
  def workerSnapshots(shuffleId: Int): util.Map[String, ShufflePartitionLocationInfo] =
    shuffleAllocatedWorkers.get(shuffleId)

  @VisibleForTesting
  def getUnregisterShuffleTime(): ConcurrentHashMap[Int, Long] =
    unregisterShuffleTime

  val newMapFunc: function.Function[Int, ConcurrentHashMap[Int, PartitionLocation]] =
    new util.function.Function[Int, ConcurrentHashMap[Int, PartitionLocation]]() {
      override def apply(s: Int): ConcurrentHashMap[Int, PartitionLocation] = {
        JavaUtils.newConcurrentHashMap[Int, PartitionLocation]()
      }
    }

  def updateLatestPartitionLocations(
      shuffleId: Int,
      locations: util.List[PartitionLocation]): Unit = {
    val map = latestPartitionLocation.computeIfAbsent(shuffleId, newMapFunc)
    locations.asScala.foreach(location => map.put(location.getId, location))
    invalidateLatestMaxLocsCache(shuffleId)
  }

  case class RegisterCallContext(context: RpcCallContext, partitionId: Int = -1) {
    def reply(response: RegisterShuffleResponse) = {
      context.reply(response)
    }
  }

  // register shuffle request waiting for response
  private val registeringShuffleRequest =
    JavaUtils.newConcurrentHashMap[Int, util.Set[RegisterCallContext]]()

  // Threads
  private val forwardMessageThread =
    ThreadUtils.newDaemonSingleThreadScheduledExecutor("master-message-forwarder")
  private var checkForShuffleRemoval: ScheduledFuture[_] = _
  val rpcSharedThreadPool =
    ThreadUtils.newDaemonCachedThreadPool(
      "celeborn-client-lifecycle-manager-shared-rpc-pool",
      conf.clientRpcSharedThreads,
      30)
  val ec = ExecutionContext.fromExecutor(rpcSharedThreadPool)
  private val replicaReleasePool =
    ThreadUtils.newDaemonCachedThreadPool("celeborn-client-lifecycle-manager-replica-release", 4)

  // init driver celeborn LifecycleManager rpc service
  override val rpcEnv: RpcEnv = RpcEnv.create(
    RpcNameConstants.LIFECYCLE_MANAGER_SYS,
    TransportModuleConstants.RPC_LIFECYCLEMANAGER_MODULE,
    lifecycleHost,
    conf.shuffleManagerPort,
    conf,
    Role.CLIENT,
    None)
  rpcEnv.setupEndpoint(RpcNameConstants.LIFECYCLE_MANAGER_EP, this)

  logInfo(s"Starting LifecycleManager on ${rpcEnv.address}")

  private var masterRpcEnvInUse = rpcEnv
  private var workerRpcEnvInUse = rpcEnv
  if (authEnabled) {
    logInfo(s"Authentication is enabled; setting up master and worker RPC environments")
    val appSecret = createSecret()
    applicationMeta = ApplicationMeta(appUniqueId, appSecret)
    val registrationInfo = new RegistrationInfo()
    masterRpcEnvInUse =
      RpcEnv.create(
        RpcNameConstants.LIFECYCLE_MANAGER_MASTER_SYS,
        TransportModuleConstants.RPC_SERVICE_MODULE,
        lifecycleHost,
        0,
        conf,
        Role.CLIENT,
        createRpcSecurityContext(
          appSecret,
          addClientRegistrationBootstrap = true,
          Some(registrationInfo)))
    workerRpcEnvInUse =
      RpcEnv.create(
        RpcNameConstants.LIFECYCLE_MANAGER_WORKER_SYS,
        TransportModuleConstants.RPC_SERVICE_MODULE,
        lifecycleHost,
        0,
        conf,
        Role.CLIENT,
        createRpcSecurityContext(appSecret))
  }

  private val masterClient = new MasterClient(masterRpcEnvInUse, conf, false)
  private val clientMetricsEnabled = conf.metricsSystemEnable && conf.clientMetricsEnabled
  val clientSource: Option[CelebornClientSource] =
    if (clientMetricsEnabled) Some(new CelebornClientSource(conf)) else None

  val commitManager = new CommitManager(appUniqueId, conf, this)
  val workerStatusTracker = new WorkerStatusTracker(conf, this)
  clientSource.foreach { source =>
    source.addGauge(CelebornClientSource.ACTIVE_SHUFFLE_COUNT) { () =>
      registeredShuffle.size
    }
    source.addGauge(CelebornClientSource.EXCLUDED_WORKER_COUNT) { () =>
      workerStatusTracker.excludedWorkers.size
    }
    source.addGauge(CelebornClientSource.SHUTTING_WORKER_COUNT) { () =>
      workerStatusTracker.shuttingWorkers.size
    }
  }
  private val heartbeater =
    new ApplicationHeartbeater(
      appUniqueId,
      conf,
      masterClient,
      () => {
        commitManager.commitMetrics() ->
          (shuffleCount.sumThenReset(), applicationCount.sumThenReset(), resetFallbackCounts(
            shuffleFallbackCounts), resetFallbackCounts(applicationFallbackCounts))
      },
      workerStatusTracker,
      registeredShuffle,
      reason => cancelAllActiveStages(reason),
      () =>
        clientSource.map(_.getMetricsSnapshot().asJava)
          .getOrElse(java.util.Collections.emptyMap[String, ClientMetric]()))

  private[client] def incClientCounter(name: String, value: Long = 1L): Unit = {
    clientSource.foreach(_.incCounter(name, value))
  }

  private def resetFallbackCounts(counts: ConcurrentHashMap[String, java.lang.Long])
      : Map[String, java.lang.Long] = {
    val fallbackCounts = new util.HashMap[String, java.lang.Long]()
    counts.keys().asScala.foreach { key =>
      Option(counts.remove(key)).filter(_ > 0).foreach(fallbackCounts.put(key, _))
    }
    fallbackCounts.asScala.toMap
  }
  private val changePartitionManager = new ChangePartitionManager(conf, this)
  private val releasePartitionManager = new ReleasePartitionManager(conf, this)

  private val messagesHelper: TransportMessagesHelper = new TransportMessagesHelper()

  private def registerApplicationInfo(): Unit = {
    Utils.tryLogNonFatalError {
      val extraInfo = ApplicationInfoProvider.instantiate(conf)
        .provide() + (CelebornConf.QUOTA_INTERRUPT_SHUFFLE_ENABLED.key -> conf.quotaInterruptShuffleEnabled.toString)
      masterClient.send(RegisterApplicationInfo(
        appUniqueId,
        userIdentifier,
        extraInfo.asJava))
    }
  }

  // Since method `onStart` is executed when `rpcEnv.setupEndpoint` is executed, and
  // `masterClient` is initialized after `rpcEnv` is initialized, if method `onStart` contains
  // a reference to `masterClient`, there may be cases where `masterClient` is null when
  // `masterClient` is called. Therefore, it's necessary to uniformly execute the initialization
  // method at the end of the construction of the class to perform the initialization operations.
  private def initialize(): Unit = {
    registerApplicationInfo()
    // noinspection ConvertExpressionToSAM
    commitManager.start()
    heartbeater.start()
    changePartitionManager.start()
    releasePartitionManager.start()
  }

  override def onStart(): Unit = {
    // noinspection ConvertExpressionToSAM
    checkForShuffleRemoval = forwardMessageThread.scheduleWithFixedDelay(
      new Runnable {
        override def run(): Unit = Utils.tryLogNonFatalError {
          self.send(RemoveExpiredShuffle)
        }
      },
      shuffleExpiredCheckIntervalMs,
      shuffleExpiredCheckIntervalMs,
      TimeUnit.MILLISECONDS)
  }

  override def onStop(): Unit = {
    checkForShuffleRemoval.cancel(true)
    ThreadUtils.shutdown(forwardMessageThread)

    commitManager.stop()
    changePartitionManager.stop()
    releasePartitionManager.stop()
    ThreadUtils.shutdown(replicaReleasePool)
    heartbeater.stop()

    masterClient.close()
    if (rpcEnv != null) {
      rpcEnv.shutdown()
      rpcEnv.awaitTermination()
    }
    if (authEnabled) {
      if (masterRpcEnvInUse != null) {
        masterRpcEnvInUse.shutdown()
        masterRpcEnvInUse.awaitTermination()
      }
      if (workerRpcEnvInUse != null) {
        workerRpcEnvInUse.shutdown()
        workerRpcEnvInUse.awaitTermination()
      }
    }
    messagesHelper.close()
  }

  /**
   * Creates security context for external RPC endpoint.
   */
  def createRpcSecurityContext(
      appSecret: String,
      addClientRegistrationBootstrap: Boolean = false,
      registrationInfo: Option[RegistrationInfo] = None): Option[RpcSecurityContext] = {
    val clientSaslContextBuilder = new ClientSaslContextBuilder()
      .withAddRegistrationBootstrap(addClientRegistrationBootstrap)
      .withAppId(appUniqueId)
      .withSaslUser(appUniqueId)
      .withSaslPassword(appSecret)
    if (registrationInfo.isDefined) {
      clientSaslContextBuilder.withRegistrationInfo(registrationInfo.get)
    }
    val rpcSecurityContext = new RpcSecurityContextBuilder()
      .withClientSaslContext(clientSaslContextBuilder.build()).build()
    Some(rpcSecurityContext)
  }

  def getUserIdentifier: UserIdentifier = {
    userIdentifier
  }

  def getHost: String = {
    lifecycleHost
  }

  def getPort: Int = {
    rpcEnv.address.port
  }

  private val partitionType = conf.shufflePartitionType

  def getPartitionType(shuffleId: Int): PartitionType = {
    shufflePartitionType.getOrDefault(shuffleId, partitionType)
  }

  override def receive: PartialFunction[Any, Unit] = {
    case RemoveExpiredShuffle =>
      removeExpiredShuffle()
    case StageEnd(shuffleId) =>
      logInfo(s"Received StageEnd request, shuffleId $shuffleId.")
      handleStageEnd(shuffleId)
  }

  override def receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit] = {
    case RegisterShuffle(shuffleId, numMappers, numPartitions, serdeVersion) =>
      logDebug(s"Received RegisterShuffle request, " +
        s"$shuffleId, $numMappers, $numPartitions.")
      offerAndReserveSlots(
        RegisterCallContext(context),
        serdeVersion,
        shuffleId,
        numMappers,
        numPartitions)

    case pb: PbRegisterMapPartitionTask =>
      val shuffleId = pb.getShuffleId
      val numMappers = pb.getNumMappers
      val mapId = pb.getMapId
      val attemptId = pb.getAttemptId
      val partitionId = pb.getPartitionId
      val isSegmentGranularityVisible = pb.getIsSegmentGranularityVisible
      logDebug(s"Received Register map partition task request, " +
        s"$shuffleId, $numMappers, $mapId, $attemptId, $partitionId, $isSegmentGranularityVisible.")
      shufflePartitionType.putIfAbsent(shuffleId, PartitionType.MAP)
      offerAndReserveSlots(
        RegisterCallContext(context, partitionId),
        // Use V1 as this is only supported in java
        SerdeVersion.V1,
        shuffleId,
        numMappers,
        numMappers,
        partitionId,
        isSegmentGranularityVisible)

    case Revive(shuffleId, mapIds, reviveRequests, serdeVersion) =>
      val partitionIds = new util.ArrayList[Integer]()
      val epochs = new util.ArrayList[Integer]()
      val oldPartitions = new util.ArrayList[PartitionLocation]()
      val causes = new util.ArrayList[StatusCode]()
      (0 until reviveRequests.size()).foreach { idx =>
        val request = reviveRequests.get(idx)
        partitionIds.add(request.partitionId)
        epochs.add(request.epoch)
        oldPartitions.add(request.loc)
        causes.add(request.cause)
      }
      logDebug(s"Received Revive request, number of partitions ${partitionIds.size()}")
      handleRevive(
        context,
        shuffleId,
        mapIds,
        partitionIds,
        epochs,
        oldPartitions,
        causes,
        serdeVersion)

    case pb: PbPartitionSplit =>
      val shuffleId = pb.getShuffleId
      val partitionId = pb.getPartitionId
      val epoch = pb.getEpoch
      val oldPartition = PbSerDeUtils.fromPbPartitionLocation(pb.getOldPartition)
      logTrace(s"Received split request, " +
        s"$shuffleId, $partitionId, $epoch, $oldPartition")
      changePartitionManager.handleRequestPartitionLocation(
        // TODO: this message is not supported in cppClient yet.
        ChangeLocationsCallContext(context, 1, SerdeVersion.V1),
        shuffleId,
        partitionId,
        epoch,
        oldPartition,
        isSegmentGranularityVisible = commitManager.isSegmentGranularityVisible(shuffleId))

    case MapperEnd(
          shuffleId,
          mapId,
          attemptId,
          numMappers,
          partitionId,
          pushFailedBatch,
          numPartitions,
          crc32PerPartition,
          bytesWrittenPerPartition,
          serdeVersion,
          metrics) =>
      logTrace(s"Received MapperEnd TaskEnd request, " +
        s"${Utils.makeMapKey(shuffleId, mapId, attemptId)}")
      val partitionType = getPartitionType(shuffleId)
      partitionType match {
        case PartitionType.REDUCE =>
          handleMapperEnd(
            context,
            shuffleId,
            mapId,
            attemptId,
            numMappers,
            pushFailedBatch,
            numPartitions,
            crc32PerPartition,
            bytesWrittenPerPartition,
            serdeVersion,
            metrics)
        case PartitionType.MAP =>
          handleMapPartitionEnd(
            context,
            shuffleId,
            mapId,
            attemptId,
            partitionId,
            numMappers,
            numPartitions,
            crc32PerPartition,
            bytesWrittenPerPartition,
            serdeVersion)
        case _ =>
          throw new UnsupportedOperationException(s"Not support $partitionType yet")
      }

    case pb: ReadReducerPartitionEnd =>
      val partitionType = getPartitionType(pb.shuffleId)
      partitionType match {
        // Map partitions reuse this reducer-named RPC/handler; for MAP, partitionId is the map
        // partition id and [startMapIndex, endMapIndex] is the consumed subpartition range.
        case PartitionType.REDUCE | PartitionType.MAP =>
          handleReducerPartitionEnd(
            context,
            pb.shuffleId,
            pb.partitionId,
            pb.startMapIndex,
            pb.endMapIndex,
            pb.crc32,
            pb.bytesWritten)
        case _ =>
          throw new UnsupportedOperationException(s"Not support $partitionType yet")
      }

    case GetReducerFileGroup(
          shuffleId: Int,
          isSegmentGranularityVisible: Boolean,
          serdeVersion: SerdeVersion) =>
      logDebug(
        s"Received GetShuffleFileGroup request for shuffleId $shuffleId, isSegmentGranularityVisible $isSegmentGranularityVisible")
      handleGetReducerFileGroup(context, shuffleId, isSegmentGranularityVisible, serdeVersion)

    case pb: PbGetStageEnd =>
      val shuffleId = pb.getShuffleId
      logDebug(s"Received GetStageEnd request for shuffleId $shuffleId")
      handleGetStageEnd(context, shuffleId)

    case pb: PbGetShuffleId =>
      val appShuffleId = pb.getAppShuffleId
      val appShuffleIdentifier = pb.getAppShuffleIdentifier
      val isWriter = pb.getIsShuffleWriter
      val isBarrierStage = pb.getIsBarrierStage
      logDebug(s"Received GetShuffleId request, appShuffleId $appShuffleId " +
        s"appShuffleIdentifier $appShuffleIdentifier isWriter $isWriter isBarrier $isBarrierStage.")
      handleGetShuffleIdForApp(
        context,
        appShuffleId,
        appShuffleIdentifier,
        isWriter,
        isBarrierStage)

    case pb: PbReportShuffleFetchFailure =>
      val appShuffleId = pb.getAppShuffleId
      val shuffleId = pb.getShuffleId
      val taskId = pb.getTaskId
      logDebug(s"Received ReportShuffleFetchFailure request, appShuffleId $appShuffleId shuffleId $shuffleId taskId $taskId")
      handleReportShuffleFetchFailure(context, appShuffleId, shuffleId, taskId)

    case pb: PbReportBarrierStageAttemptFailure =>
      val appShuffleId = pb.getAppShuffleId
      val appShuffleIdentifier = pb.getAppShuffleIdentifier
      logDebug(s"Received ReportBarrierStageAttemptFailure request, appShuffleId $appShuffleId, " +
        s"appShuffleIdentifier $appShuffleIdentifier")
      handleReportBarrierStageAttemptFailure(context, appShuffleId, appShuffleIdentifier)

    case pb: PbApplicationMetaRequest =>
      logDebug(s"Received request for meta info ${pb.getAppId}.")
      if (applicationMeta == null) {
        context.sendFailure(
          new IllegalArgumentException("Application meta is not initialized for this app."))
      } else {
        context.reply(PbSerDeUtils.toPbApplicationMeta(applicationMeta))
      }
  }

  private def handleReducerPartitionEnd(
      context: RpcCallContext,
      shuffleId: Int,
      partitionId: Int,
      startMapIndex: Int,
      endMapIndex: Int,
      crc32: Int,
      bytesWritten: Long): Unit = {
    val (isValid, errorMessage) = integrityFailureForShuffle(shuffleId) match {
      case Some(error) => (false, error)
      case None =>
        val result = commitManager.finishPartition(
          shuffleId,
          partitionId,
          startMapIndex,
          endMapIndex,
          new CommitMetadata(crc32, bytesWritten))
        // MAP readers also use finite ranges, but validate each subpartition range independently.
        if (!result._1 && endMapIndex != Integer.MAX_VALUE &&
          getPartitionType(shuffleId) == PartitionType.REDUCE) {
          if (failedIntegrityShuffles.putIfAbsent(shuffleId, result._2) == null) {
            reportIntegrityFailure(shuffleId)
          }
        }
        result
    }
    var response: PbReadReducerPartitionEndResponse = null
    if (isValid) {
      response =
        PbReadReducerPartitionEndResponse.newBuilder().setStatus(
          StatusCode.SUCCESS.getValue).build()
    } else {
      response = PbReadReducerPartitionEndResponse.newBuilder().setStatus(
        StatusCode.READ_REDUCER_PARTITION_END_FAILED.getValue).setErrorMsg(errorMessage).build()
    }
    context.reply(response)
  }

  private def integrityFailure(
      shuffleIds: mutable.LinkedHashMap[String, (Int, Boolean)]): Option[String] = {
    // Healthy applications do not scan shuffle mappings or allocate failure state per task.
    if (failedIntegrityShuffles.isEmpty) {
      None
    } else {
      shuffleIds.synchronized {
        shuffleIds.valuesIterator
          .map { case (shuffleId, _) => failedIntegrityShuffles.get(shuffleId) }
          .find(_ != null)
      }
    }
  }

  private def integrityFailureForShuffle(shuffleId: Int): Option[String] = {
    if (failedIntegrityShuffles.isEmpty) {
      None
    } else {
      Option(failedIntegrityShuffles.get(shuffleId)).orElse {
        shuffleIdMapping.values().asScala.flatMap { shuffleIds =>
          shuffleIds.synchronized {
            if (shuffleIds.valuesIterator.exists(_._1 == shuffleId)) {
              integrityFailure(shuffleIds)
            } else {
              None
            }
          }
        }.take(1).toList.headOption
      }
    }
  }

  def setupEndpoints(
      workers: util.Set[WorkerInfo],
      shuffleId: Int,
      connectFailedWorkers: ShuffleFailedWorkers): Unit = {
    val futures = new util.LinkedList[(Future[RpcEndpointRef], WorkerInfo)]()
    workers.asScala foreach { workerInfo =>
      val future = workerRpcEnvInUse.asyncSetupEndpointRefByAddr(RpcEndpointAddress(
        RpcAddress.apply(workerInfo.host, workerInfo.rpcPort),
        WORKER_EP))
      futures.add((future, workerInfo))
    }

    var timeout = rpcAskTimeoutMs
    val delta = 50
    while (timeout > 0 && !futures.isEmpty) {
      val iter = futures.iterator
      while (iter.hasNext) {
        val (future, workerInfo) = iter.next()
        if (future.isCompleted) {
          future.value.get match {
            case scala.util.Success(endpointRef) =>
              workerInfo.endpoint = endpointRef
            case scala.util.Failure(e) =>
              logError(
                s"Init rpc client failed for $shuffleId on $workerInfo during reserve slots.",
                e)
              connectFailedWorkers.put(
                workerInfo,
                (StatusCode.WORKER_UNRESPONSIVE, System.currentTimeMillis()))
          }
          iter.remove()
        }
      }

      if (!futures.isEmpty) {
        Thread.sleep(delta)
        timeout -= delta
      }
    }
    if (!futures.isEmpty) {
      val iter = futures.iterator()
      while (iter.hasNext) {
        val (_, workerInfo) = iter.next()
        logError(s"Init rpc client failed for $shuffleId on $workerInfo during reserve slots, reason: Timeout.")
        connectFailedWorkers.put(
          workerInfo,
          (StatusCode.WORKER_UNRESPONSIVE, System.currentTimeMillis()))
      }
    }
  }

  private def offerAndReserveSlots(
      context: RegisterCallContext,
      serdeVersion: SerdeVersion,
      shuffleId: Int,
      numMappers: Int,
      numPartitions: Int,
      partitionId: Int = -1,
      isSegmentGranularityVisible: Boolean = false): Unit = {
    val partitionType = getPartitionType(shuffleId)
    registeringShuffleRequest.synchronized {
      if (registeringShuffleRequest.containsKey(shuffleId)) {
        // If same request already exists in the registering request list for the same shuffle,
        // just register and return.
        logDebug(s"[handleRegisterShuffle] request for shuffle $shuffleId exists, just register")
        registeringShuffleRequest.get(shuffleId).add(context)
        return
      } else {
        // If shuffle is registered, reply this shuffle's partition location and return.
        // Else add this request to registeringShuffleRequest.
        if (registeredShuffle.contains(shuffleId)) {
          val rpcContext: RpcCallContext = context.context
          partitionType match {
            case PartitionType.MAP =>
              processMapTaskReply(
                shuffleId,
                rpcContext,
                serdeVersion,
                partitionId,
                getLatestLocs(shuffleId, p => p.getId == partitionId))
            case PartitionType.REDUCE =>
              if (rpcContext.isInstanceOf[LocalNettyRpcCallContext]) {
                context.reply(RegisterShuffleResponse(
                  StatusCode.SUCCESS,
                  getLatestLocs(shuffleId, _ => true),
                  serdeVersion))
              } else {
                val cachedMsg = registerShuffleResponseRpcCache.get(
                  shuffleId,
                  new Callable[ByteBuffer]() {
                    override def call(): ByteBuffer = {
                      rpcContext.asInstanceOf[RemoteNettyRpcCallContext].nettyEnv.serialize(
                        RegisterShuffleResponse(
                          StatusCode.SUCCESS,
                          getLatestLocs(shuffleId, _ => true),
                          serdeVersion))
                    }
                  })
                rpcContext.asInstanceOf[RemoteNettyRpcCallContext].callback.onSuccess(cachedMsg)
              }
            case _ =>
              throw new UnsupportedOperationException(s"Not support $partitionType yet")
          }
          return
        }

        logInfo(s"New shuffle request, shuffleId $shuffleId, partitionType: $partitionType " +
          s"numMappers: $numMappers, numReducers: $numPartitions.")
        val set = new util.HashSet[RegisterCallContext]()
        set.add(context)
        registeringShuffleRequest.put(shuffleId, set)
      }
    }

    def getLatestLocs(
        shuffleId: Int,
        partitionLocationFilter: PartitionLocation => Boolean): Array[PartitionLocation] = {
      workerSnapshots(shuffleId)
        .values()
        .asScala
        .flatMap(
          _.getAllPrimaryLocationsWithMaxEpoch()
        ) // get the partition with latest epoch of each worker
        .foldLeft(Map.empty[Int, PartitionLocation]) { (partitionLocationMap, partitionLocation) =>
          partitionLocationMap.get(partitionLocation.getId) match {
            case Some(existing) if existing.getEpoch >= partitionLocation.getEpoch =>
              partitionLocationMap
            case _ => partitionLocationMap + (partitionLocation.getId -> partitionLocation)
          }
        } // get the partition with latest epoch of all the partitions
        .values
        .filter(partitionLocationFilter)
        .toArray
    }

    def processMapTaskReply(
        shuffleId: Int,
        context: RpcCallContext,
        serdeVersion: SerdeVersion,
        partitionId: Int,
        partitionLocations: Array[PartitionLocation]): Unit = {
      // if any partition location resource exist just reply
      if (partitionLocations.size > 0) {
        context.reply(RegisterShuffleResponse(StatusCode.SUCCESS, partitionLocations, serdeVersion))
      } else {
        // request new resource for this task
        changePartitionManager.handleRequestPartitionLocation(
          ApplyNewLocationCallContext(context, serdeVersion),
          shuffleId,
          partitionId,
          -1,
          null,
          isSegmentGranularityVisible = commitManager.isSegmentGranularityVisible(shuffleId))
      }
    }

    // Reply to all RegisterShuffle request for current shuffle id.
    def replyRegisterShuffle(response: RegisterShuffleResponse): Unit = {
      registeringShuffleRequest.synchronized {
        val serializedMsg: Option[ByteBuffer] = partitionType match {
          case PartitionType.REDUCE =>
            context.context match {
              case remoteContext: RemoteNettyRpcCallContext =>
                if (response.status == StatusCode.SUCCESS) {
                  Option(remoteContext.nettyEnv.serialize(
                    response))
                } else {
                  Option.empty
                }

              case _ => Option.empty
            }
          case _ => Option.empty
        }

        val locations = response.partitionLocations

        registeringShuffleRequest.asScala
          .get(shuffleId)
          .foreach(_.asScala.foreach(context => {
            partitionType match {
              case PartitionType.MAP =>
                if (response.status == StatusCode.SUCCESS) {
                  val partitionLocations = locations.filter(_.getId == context.partitionId)
                  processMapTaskReply(
                    shuffleId,
                    context.context,
                    serdeVersion,
                    context.partitionId,
                    partitionLocations)
                } else {
                  // when register not success, need reply origin response,
                  // otherwise will lost original exception message
                  context.reply(response)
                }
              case PartitionType.REDUCE =>
                if (context.context.isInstanceOf[
                    LocalNettyRpcCallContext] || response.status != StatusCode.SUCCESS) {
                  context.reply(response)
                } else {
                  registerShuffleResponseRpcCache.put(shuffleId, serializedMsg.get)
                  context.context.asInstanceOf[RemoteNettyRpcCallContext].callback.onSuccess(
                    serializedMsg.get)
                }
              case _ =>
                throw new UnsupportedOperationException(s"Not support $partitionType yet")
            }
          }))
        registeringShuffleRequest.remove(shuffleId)
      }
    }

    // First, request to get allocated slots from Primary
    val ids = new util.ArrayList[Integer](numPartitions)
    (0 until numPartitions).foreach(idx => ids.add(Integer.valueOf(idx)))
    val res = requestMasterRequestSlotsWithRetry(shuffleId, ids)

    res.status match {
      case StatusCode.REQUEST_FAILED =>
        logInfo(s"OfferSlots RPC request failed for $shuffleId!")
        replyRegisterShuffle(RegisterShuffleResponse(
          StatusCode.REQUEST_FAILED,
          Array.empty,
          serdeVersion))
        return
      case StatusCode.SLOT_NOT_AVAILABLE =>
        logInfo(s"OfferSlots for $shuffleId failed!")
        replyRegisterShuffle(RegisterShuffleResponse(
          StatusCode.SLOT_NOT_AVAILABLE,
          Array.empty,
          serdeVersion))
        return
      case StatusCode.SUCCESS =>
        logDebug(s"OfferSlots for $shuffleId Success!Slots Info: ${res.workerResource}")
      case StatusCode.WORKER_EXCLUDED =>
        logInfo(s"OfferSlots for $shuffleId failed due to all workers be excluded!")
        replyRegisterShuffle(RegisterShuffleResponse(
          StatusCode.WORKER_EXCLUDED,
          Array.empty,
          serdeVersion))
        return
      case _ => // won't happen
        throw new UnsupportedOperationException()
    }

    // Reserve slots for each PartitionLocation. When response status is SUCCESS, WorkerResource
    // won't be empty since primary will reply SlotNotAvailable status when reserved slots is empty.
    val slots = res.workerResource
    val candidatesWorkers = new util.HashSet(slots.keySet())
    val connectFailedWorkers = new ShuffleFailedWorkers()

    // Second, for each worker, try to initialize the endpoint.
    setupEndpoints(slots.keySet(), shuffleId, connectFailedWorkers)
    candidatesWorkers.removeAll(connectFailedWorkers.asScala.keys.toList.asJava)
    workerStatusTracker.recordWorkerFailure(connectFailedWorkers)
    // If newly allocated from primary and can setup endpoint success, LifecycleManager should remove worker from
    // the excluded worker list to improve the accuracy of the list.
    workerStatusTracker.removeFromExcludedWorkers(candidatesWorkers)

    // Third, for each slot, LifecycleManager should ask Worker to reserve the slot
    // and prepare the pushing data env.
    val reserveSlotsSuccess =
      reserveSlotsWithRetry(
        shuffleId,
        candidatesWorkers,
        slots,
        updateEpoch = false,
        isSegmentGranularityVisible)

    // If reserve slots failed, clear allocated resources, reply ReserveSlotFailed and return.
    if (!reserveSlotsSuccess) {
      logError(s"reserve buffer for $shuffleId failed, reply to all.")
      replyRegisterShuffle(RegisterShuffleResponse(
        StatusCode.RESERVE_SLOTS_FAILED,
        Array.empty,
        serdeVersion))
    } else {
      if (log.isDebugEnabled()) {
        logDebug(s"ReserveSlots for $shuffleId success with details:$slots!")
      }
      // Forth, register shuffle success, update status
      val allocatedWorkers =
        JavaUtils.newConcurrentHashMap[String, ShufflePartitionLocationInfo]()
      slots.asScala.foreach { case (workerInfo, (primaryLocations, replicaLocations)) =>
        val partitionLocationInfo = new ShufflePartitionLocationInfo(workerInfo)
        partitionLocationInfo.addPrimaryPartitions(primaryLocations)
        updateLatestPartitionLocations(shuffleId, primaryLocations)
        partitionLocationInfo.addReplicaPartitions(replicaLocations)
        allocatedWorkers.put(workerInfo.toUniqueId, partitionLocationInfo)
      }
      workerStatusTracker.addEndpointReadyWorkers(candidatesWorkers.asScala.toSet)
      shuffleAllocatedWorkers.put(shuffleId, allocatedWorkers)
      registeredShuffle.add(shuffleId)
      incClientCounter(CelebornClientSource.REGISTERED_SHUFFLE_COUNT)
      commitManager.registerShuffle(
        shuffleId,
        numMappers,
        isSegmentGranularityVisible,
        numPartitions)

      // Fifth, reply the allocated partition location to ShuffleClient.
      logInfo(s"Handle RegisterShuffle Success for $shuffleId.")
      val allPrimaryPartitionLocations = slots.asScala.flatMap(_._2._1.asScala).toArray
      replyRegisterShuffle(RegisterShuffleResponse(
        StatusCode.SUCCESS,
        allPrimaryPartitionLocations,
        serdeVersion))
      reportShuffleAssignment(shuffleId, slots)
    }
  }

  private def reportShuffleAssignment(shuffleId: Int, slots: WorkerResource): Unit = {
    shuffleAssignmentListener.foreach { listener =>
      val workerSlots = new util.HashMap[String, Integer]()
      slots.asScala.foreach { case (workerInfo, (primaryLocations, replicaLocations)) =>
        val numSlots = primaryLocations.size + replicaLocations.size
        if (numSlots > 0) {
          workerSlots.put(workerInfo.toUniqueId, numSlots)
        }
      }
      try {
        listener.onShuffleAssigned(
          shuffleId,
          celebornShuffleIdToAppShuffleIdMap.getOrDefault(shuffleId, shuffleId),
          workerSlots)
      } catch {
        case NonFatal(e) =>
          logWarning(s"Failed to report the slot assignment of shuffle $shuffleId.", e)
      }
    }
  }

  private[client] def onShuffleCommitted(
      shuffleId: Int,
      commitFilesTimeMs: Long,
      committed: ShuffleCommittedInfo,
      primaryLocations: util.Collection[PartitionLocation],
      dataLost: Boolean): Unit = {
    try {
      shuffleCommitListener.foreach { listener =>
        // A late split can advance latestPartitionLocation after the commit requests were built.
        val latestEpochs = mutable.HashMap.empty[Int, Int]
        primaryLocations.asScala.foreach { location =>
          val id = location.getId
          latestEpochs(id) = math.max(latestEpochs.getOrElse(id, -1), location.getEpoch)
        }
        val epochs = latestEpochs.values
        listener.onShuffleCommitted(
          shuffleId,
          commitFilesTimeMs,
          committed.currentShuffleFileCount.sum(),
          committed.currentShuffleWritten.sum(),
          if (epochs.isEmpty) -1 else epochs.min,
          if (epochs.isEmpty) -1 else epochs.max,
          dataLost)
      }
    } catch {
      case NonFatal(e) => logWarning(s"Failed to report the commit of shuffle $shuffleId.", e)
    } finally {
      // Retries skip this completed stage even if the commit listener was interrupted.
      reportStageEnd(shuffleId)
      // Keep the workers for reruns and speculative tasks, but release the partition locations.
      workerSnapshots(shuffleId).values().asScala.foreach { locations =>
        locations.removeAllPrimaryPartitions()
        locations.removeAllReplicaPartitions()
      }
    }
  }

  private[client] def reportPartitionRevives(
      shuffleId: Int,
      requests: Array[ChangePartitionRequest]): Unit = {
    partitionReviveListener.foreach { listener =>
      val workerRevives = new util.HashMap[String, util.Map[StatusCode, Integer]]()
      requests.foreach { request =>
        // Requests without a cause or an old location do not come from Revive.
        for (cause <- request.causes; oldPartition <- Option(request.oldPartition)) {
          val location =
            if (LifecycleManager.replicaReviveCauses.contains(cause) && oldPartition.hasPeer) {
              oldPartition.getPeer
            } else {
              oldPartition
            }
          val causes = workerRevives.computeIfAbsent(
            location.getWorker.toUniqueId,
            _ => new util.HashMap[StatusCode, Integer]())
          causes.put(cause, causes.getOrDefault(cause, 0) + 1)
        }
      }
      if (!workerRevives.isEmpty) {
        try {
          listener.onPartitionsRevived(
            shuffleId,
            celebornShuffleIdToAppShuffleIdMap.getOrDefault(shuffleId, shuffleId),
            workerRevives)
        } catch {
          case NonFatal(e) =>
            logWarning(s"Failed to report the partition revives of shuffle $shuffleId.", e)
        }
      }
    }
  }

  private def handleRevive(
      context: RpcCallContext,
      shuffleId: Int,
      mapIds: util.List[Integer],
      partitionIds: util.List[Integer],
      oldEpochs: util.List[Integer],
      oldPartitions: util.List[PartitionLocation],
      causes: util.List[StatusCode],
      serdeVersion: SerdeVersion): Unit = {
    val contextWrapper =
      ChangeLocationsCallContext(context, partitionIds.size(), serdeVersion)
    // If shuffle not registered, reply ShuffleNotRegistered and return
    if (!registeredShuffle.contains(shuffleId)) {
      logError(s"[handleRevive] shuffle $shuffleId not registered!")
      contextWrapper.reply(
        -1,
        StatusCode.SHUFFLE_UNREGISTERED,
        None,
        false)
      return
    }
    logDebug(
      s"[handleRevive] shuffle $shuffleId, $mapIds, $partitionIds, $oldEpochs, $oldPartitions, $causes")
    if (commitManager.isStageEnd(shuffleId)) {
      logError(s"[handleRevive] shuffle $shuffleId stage ended!")
      contextWrapper.reply(
        -1,
        StatusCode.STAGE_ENDED,
        None,
        false)
      return
    }

    mapIds.asScala.foreach { mapId =>
      if (commitManager.isMapperEnded(shuffleId, mapId)) {
        logWarning(s"[handleRevive] Mapper ended, mapId $mapId, ended attemptId ${commitManager.getMapperAttempts(
          shuffleId)(mapId)}, shuffleId $shuffleId")
        contextWrapper.markMapperEnd(mapId)
      }
    }

    (0 until partitionIds.size()).foreach { idx =>
      changePartitionManager.handleRequestPartitionLocation(
        contextWrapper,
        shuffleId,
        partitionIds.get(idx),
        oldEpochs.get(idx),
        oldPartitions.get(idx),
        Some(causes.get(idx)),
        commitManager.isSegmentGranularityVisible(shuffleId))
    }
  }

  private def handleMapperEnd(
      context: RpcCallContext,
      shuffleId: Int,
      mapId: Int,
      attemptId: Int,
      numMappers: Int,
      pushFailedBatches: util.Map[String, LocationPushFailedBatches],
      numPartitions: Int,
      crc32PerPartition: Array[Int],
      bytesWrittenPerPartition: Array[Long],
      serdeVersion: SerdeVersion,
      metrics: MapperMetrics): Unit = {

    val (mapperAttemptFinishedSuccess, allMapperFinished) =
      commitManager.finishMapperAttempt(
        shuffleId,
        mapId,
        attemptId,
        numMappers,
        pushFailedBatches = pushFailedBatches,
        numPartitions = numPartitions,
        crc32PerPartition = crc32PerPartition,
        bytesWrittenPerPartition = bytesWrittenPerPartition)
    // finishMapperAttempt accepts at most one attempt per mapId, so the callback fires
    // exactly once per accepted attempt and no extra dedup is needed.
    if (mapperAttemptFinishedSuccess) {
      mapperEndCallback.foreach(_.onMapperEnd(shuffleId, mapId, attemptId, metrics))
    }
    if (mapperAttemptFinishedSuccess && allMapperFinished) {
      // last mapper finished. call mapper end
      logInfo(s"Last MapperEnd, call StageEnd with shuffleKey:" +
        s"shuffleId $shuffleId.")
      self.send(StageEnd(shuffleId))
    }

    // reply success
    context.reply(MapperEndResponse(StatusCode.SUCCESS, serdeVersion))
  }

  private def handleGetReducerFileGroup(
      context: RpcCallContext,
      shuffleId: Int,
      isSegmentGranularityVisible: Boolean,
      serdeVersion: SerdeVersion): Unit = {
    // If isSegmentGranularityVisible is set to true, the downstream reduce task may start early than upstream map task, e.g. flink hybrid shuffle.
    // Under these circumstances, there's a possibility that the shuffle might not yet be registered when the downstream reduce task send GetReduceFileGroup request,
    // so we shouldn't send a SHUFFLE_NOT_REGISTERED response directly, should enqueue this request to pending list, and response to the downstream reduce task the ReduceFileGroup when the upstream map task register shuffle done
    if (!registeredShuffle.contains(shuffleId) && !isSegmentGranularityVisible) {
      logWarning(s"[handleGetReducerFileGroup] shuffle $shuffleId not registered, maybe no shuffle data within this stage.")
      context.reply(GetReducerFileGroupResponse(
        StatusCode.SHUFFLE_UNREGISTERED,
        JavaUtils.newConcurrentHashMap(),
        Array.empty,
        serdeVersion = serdeVersion))
      return
    }
    commitManager.handleGetReducerFileGroup(context, shuffleId, serdeVersion)
  }

  private def handleGetStageEnd(context: RpcCallContext, shuffleId: Int): Unit = {
    commitManager.handleGetStageEnd(context, shuffleId)
  }

  private def handleGetShuffleIdForApp(
      context: RpcCallContext,
      appShuffleId: Int,
      appShuffleIdentifier: String,
      isWriter: Boolean,
      isBarrierStage: Boolean): Unit = {
    val shuffleIds =
      if (isWriter) {
        shuffleIdMapping.computeIfAbsent(
          appShuffleId,
          new function.Function[
            Int,
            scala.collection.mutable.LinkedHashMap[String, (Int, Boolean)]]() {
            override def apply(id: Int)
                : scala.collection.mutable.LinkedHashMap[String, (Int, Boolean)] = {
              val newShuffleId = shuffleIdGenerator.getAndIncrement()
              logInfo(s"generate new shuffleId $newShuffleId for appShuffleId $appShuffleId appShuffleIdentifier $appShuffleIdentifier")
              celebornShuffleIdToAppShuffleIdMap.put(newShuffleId, appShuffleId)
              scala.collection.mutable.LinkedHashMap(appShuffleIdentifier -> (newShuffleId, true))
            }
          })
      } else {
        shuffleIdMapping.get(appShuffleId)
      }

    if (shuffleIds == null) {
      logWarning(s"unknown appShuffleId $appShuffleId, maybe no shuffle data for this shuffle")
      val pbGetShuffleIdResponse =
        PbGetShuffleIdResponse.newBuilder().setShuffleId(UNKNOWN_APP_SHUFFLE_ID).setSuccess(
          true).build()
      context.reply(pbGetShuffleIdResponse)
      return
    }

    def areAllMapTasksEnd(shuffleId: Int): Boolean = {
      commitManager.areAllMapperAttemptsFinished(shuffleId)
    }

    def reportWriterMapping(shuffleId: Int): Unit = {
      if (shuffleMappingListener != null) {
        reportShuffleMapping(appShuffleId, appShuffleIdentifier, shuffleId, fetchStatus(shuffleId))
      }
    }

    shuffleIds.synchronized {
      if (integrityFailure(shuffleIds).isDefined) {
        context.reply(PbGetShuffleIdResponse.newBuilder()
          .setShuffleId(UNKNOWN_APP_SHUFFLE_ID)
          .setSuccess(false)
          .build())
        return
      }
      if (isWriter) {
        shuffleIds.get(appShuffleIdentifier) match {
          case Some((shuffleId, available)) =>
            if (available) {
              reportWriterMapping(shuffleId)
            }
            val pbGetShuffleIdResponse =
              PbGetShuffleIdResponse.newBuilder().setShuffleId(shuffleId).setSuccess(true).build()
            context.reply(pbGetShuffleIdResponse)
          case None =>
            Option(appShuffleDeterminateMap.get(appShuffleId)).map { determinate =>
              val candidateShuffle =
                // For barrier stages, all tasks are re-executed when it is re-run : similar to indeterminate stage.
                // So if a barrier stage is getting reexecuted, previous stage/attempt needs to
                // be cleaned up as it is entirely unusuable
                if (determinate && !isBarrierStage && !isCelebornSkewShuffleOrChildShuffle(
                    appShuffleId))
                  shuffleIds.values.toSeq.reverse.find(e => e._2 == true)
                else
                  None

              val shuffleId: Integer =
                if (determinate && candidateShuffle.isDefined) {
                  val id = candidateShuffle.get._1
                  logInfo(s"reuse existing shuffleId $id for appShuffleId $appShuffleId appShuffleIdentifier $appShuffleIdentifier")
                  id
                } else {
                  // this branch means it is a redo of previous write stage
                  if (isBarrierStage) {
                    // unregister previous shuffle(s) which are still valid
                    val mapUpdates = shuffleIds.filter(_._2._2).map { kv =>
                      unregisterShuffle(kv._2._1)
                      kv._1 -> (kv._2._1, false)
                    }
                    shuffleIds ++= mapUpdates
                  }
                  val newShuffleId = shuffleIdGenerator.getAndIncrement()
                  logInfo(s"generate new shuffleId $newShuffleId for appShuffleId $appShuffleId appShuffleIdentifier $appShuffleIdentifier")
                  celebornShuffleIdToAppShuffleIdMap.put(newShuffleId, appShuffleId)
                  validateCelebornShuffleIdForClean.foreach(callback =>
                    callback.accept(appShuffleIdentifier))
                  shuffleIds.put(appShuffleIdentifier, (newShuffleId, true))
                  newShuffleId
                }
              reportWriterMapping(shuffleId)
              val pbGetShuffleIdResponse =
                PbGetShuffleIdResponse.newBuilder().setShuffleId(shuffleId).setSuccess(true).build()
              context.reply(pbGetShuffleIdResponse)
            }.orElse(
              throw new UnsupportedOperationException(
                s"unexpected! unknown appShuffleId $appShuffleId when checking shuffle deterministic level"))
        }
      } else {
        shuffleIds.values.filter(v => v._2).map(v => v._1).toSeq.reverse.find(
          areAllMapTasksEnd) match {
          case Some(celebornShuffleId) =>
            val pbGetShuffleIdResponse = {
              logDebug(
                s"get shuffleId $celebornShuffleId for appShuffleId $appShuffleId appShuffleIdentifier $appShuffleIdentifier isWriter $isWriter")
              PbGetShuffleIdResponse.newBuilder().setShuffleId(celebornShuffleId).setSuccess(
                true).build()
            }
            context.reply(pbGetShuffleIdResponse)
          case None =>
            val pbGetShuffleIdResponse = {
              logInfo(
                s"there is no finished map stage associated with appShuffleId $appShuffleId")
              PbGetShuffleIdResponse.newBuilder().setShuffleId(UNKNOWN_APP_SHUFFLE_ID).setSuccess(
                false).build()
            }
            context.reply(pbGetShuffleIdResponse)
        }
      }
    }
  }

  private def handleReportShuffleFetchFailure(
      context: RpcCallContext,
      appShuffleId: Int,
      shuffleId: Int,
      taskId: Long): Unit = {

    val shuffleIds = shuffleIdMapping.get(appShuffleId)
    if (shuffleIds == null) {
      throw new UnsupportedOperationException(s"unexpected! unknown appShuffleId $appShuffleId")
    }
    var ret = true
    var invalidated = false
    shuffleIds.synchronized {
      if (integrityFailure(shuffleIds).isDefined) {
        // A FetchFailed would allow Spark to keep results from corrupt sibling tasks.
        // Return false so the reader surfaces the validation error as a task failure.
        context.reply(PbReportShuffleFetchFailureResponse.newBuilder()
          .setSuccess(false)
          .build())
        return
      }
      shuffleIds.find(e => e._2._1 == shuffleId) match {
        case Some((appShuffleIdentifier, (shuffleId, true))) =>
          if (invokeReportTaskShuffleFetchFailurePreCheck(taskId)) {
            logInfo(s"handle fetch failure for appShuffleId $appShuffleId shuffleId $shuffleId")
            incClientCounter(CelebornClientSource.SHUFFLE_FETCH_FAILURE_COUNT)
            ret = invokeAppShuffleTrackerCallback(appShuffleId)
            if (ret) incClientCounter(CelebornClientSource.STAGE_RERUN_COUNT)
            shuffleIds.put(appShuffleIdentifier, (shuffleId, false))
            reportShuffleMapping(
              appShuffleId,
              appShuffleIdentifier,
              shuffleId,
              FetchStatus.UNAVAILABLE)
            // Only the report which invalidates the shuffle triggers the batch invalidation,
            // and only when the callback succeeded: otherwise the reader does not throw
            // FetchFailedException and no stage is resubmitted.
            invalidated = ret
          } else {
            logInfo(
              s"Ignoring fetch failure from appShuffleIdentifier $appShuffleIdentifier shuffleId $shuffleId taskId $taskId")
            ret = false
          }
        case Some((appShuffleIdentifier, (shuffleId, false))) =>
          logInfo(
            s"Ignoring fetch failure from appShuffleIdentifier $appShuffleIdentifier shuffleId $shuffleId, " +
              "fetch failure is already reported and handled by other reader")
        case None => throw new UnsupportedOperationException(
            s"unexpected! unknown shuffleId $shuffleId for appShuffleId $appShuffleId")
      }
    }

    // Must run before replying: the reader throws FetchFailedException once it gets the reply,
    // and the map outputs of the other lost shuffles have to be unregistered before Spark
    // resubmits the failed stage, so that all of them are recomputed in the same resubmission.
    // Runs outside of the lock above, only one shuffleIds lock is held at a time.
    if (invalidated && invalidateDataLostShufflesEnabled) {
      // Step 1, find the shuffles lost after their commit: ask the workers for shuffles with
      // files on a failed disk.
      checkLostShufflesOnWorkers(shuffleId)
      // Step 2, invalidate every shuffle known to be lost, by step 1 or since its commit.
      invalidateOtherDataLostShuffles(appShuffleId)
    }

    val pbReportShuffleFetchFailureResponse =
      PbReportShuffleFetchFailureResponse.newBuilder().setSuccess(ret).build()
    context.reply(pbReportShuffleFetchFailureResponse)
  }

  /**
   * Invalidates all the other shuffles of this application whose data is already known to be lost
   * (commit files reported lost partitions, a worker reported their files on a failed disk, or
   * the shuffle is allocated on an unknown worker when
   * celeborn.client.shuffleDataLostOnUnknownWorker.enabled is on), in the same way a reported
   * fetch failure does. Without this, a reduce stage depending on N lost shuffles fails N times,
   * one per lost shuffle, and is aborted once spark.stage.maxConsecutiveAttempts is reached.
   *
   * Only shuffles whose stage has ended are considered: invalidating a shuffle that is still
   * being written would leave its map outputs split across two celeborn shuffle ids.
   *
   * Indeterminate shuffles are left alone: recomputing one produces different data, so every
   * stage which already consumed it has to be rolled back. Spark only does that when it handles
   * a FetchFailed of that very shuffle, unregistering its map outputs here would let finished
   * tasks keep results computed from the old data. They are still invalidated one by one when a
   * reader reports them.
   */
  private def invalidateOtherDataLostShuffles(reportedAppShuffleId: Int): Unit = {
    shuffleIdMapping.asScala.foreach { case (otherAppShuffleId, otherShuffleIds) =>
      if (otherAppShuffleId != reportedAppShuffleId &&
        appShuffleDeterminateMap.getOrDefault(otherAppShuffleId, false)) {
        try {
          otherShuffleIds.synchronized {
            // shuffles with an integrity failure must surface it as a task failure instead
            if (integrityFailure(otherShuffleIds).isEmpty) {
              val lostShuffles = otherShuffleIds.filter { case (_, (shuffleId, valid)) =>
                valid && isEndedShuffleDataLost(shuffleId)
              }.toSeq
              if (lostShuffles.nonEmpty) {
                val lostShuffleIds = lostShuffles.map(_._2._1).mkString(",")
                if (invokeAppShuffleTrackerCallback(otherAppShuffleId)) {
                  lostShuffles.foreach { case (appShuffleIdentifier, (shuffleId, _)) =>
                    otherShuffleIds.put(appShuffleIdentifier, (shuffleId, false))
                    reportShuffleMapping(
                      otherAppShuffleId,
                      appShuffleIdentifier,
                      shuffleId,
                      FetchStatus.UNAVAILABLE)
                  }
                  logInfo(s"Invalidated data lost shuffle(s) $lostShuffleIds of appShuffleId " +
                    s"$otherAppShuffleId together with fetch failure of appShuffleId " +
                    s"$reportedAppShuffleId")
                } else {
                  // keep them valid, they will be handled when a reader reports fetch failure
                  logWarning(s"Failed to invalidate data lost shuffle(s) $lostShuffleIds of " +
                    s"appShuffleId $otherAppShuffleId")
                }
              }
            }
          }
        } catch {
          case t: Throwable =>
            logWarning(s"Failed to check data lost shuffles of appShuffleId $otherAppShuffleId", t)
        }
      }
    }
  }

  /**
   * Asks the workers hosting the shuffle which failed to be fetched which other ended shuffles of
   * this application have committed files on a failed disk, and marks them as data lost. This
   * covers data lost after a successful commit (e.g. a disk failed afterwards), which
   * LifecycleManager can not know by itself: only the worker knows which disk a file is on.
   *
   * Best effort: workers are asked concurrently, those which fail or do not answer within the
   * timeout are skipped.
   */
  private def checkLostShufflesOnWorkers(reportedShuffleId: Int): Unit = {
    val reportedShuffleWorkers = shuffleAllocatedWorkers.get(reportedShuffleId)
    if (reportedShuffleWorkers == null) {
      return
    }
    val futures = reportedShuffleWorkers.asScala.toSeq.flatMap { case (workerId, locationInfo) =>
      val worker = locationInfo.workerInfo
      try {
        val candidates = shuffleAllocatedWorkers.asScala.collect {
          case (shuffleId, workers)
              if workers.containsKey(workerId) && registeredShuffle.contains(shuffleId) &&
                commitManager.isStageEnd(shuffleId) &&
                !commitManager.getCommitHandler(shuffleId).isStageDataLost(shuffleId) =>
            shuffleId
        }.toSeq
        if (worker.endpoint == null || candidates.isEmpty) {
          None
        } else {
          val request = PbCheckLostShuffles.newBuilder()
            .setApplicationId(appUniqueId)
            .addAllShuffleIds(candidates.map(id => Integer.valueOf(id)).asJava)
            .build()
          val future =
            worker.endpoint.ask[PbCheckLostShufflesResponse](request, checkLostShufflesAskTimeout)
          Some((worker, candidates.toSet, future))
        }
      } catch {
        case t: Throwable =>
          logWarning(s"Failed to ask worker ${worker.readableAddress()} for lost shuffles", t)
          None
      }
    }
    futures.foreach { case (worker, candidates, future) =>
      try {
        // all workers were asked at the same time and every ask fails by itself after the
        // timeout, so waiting for them one by one takes about one timeout in total
        val response = checkLostShufflesAskTimeout.awaitResult(future, worker.endpoint.address)
        if (response.getStatus == StatusCode.SUCCESS.getValue) {
          // only trust the answer for the shuffles which were asked
          val lostShuffleIds =
            response.getLostShuffleIdsList.asScala.map(_.intValue()).filter(candidates.contains)
          if (lostShuffleIds.nonEmpty) {
            logWarning(s"Worker ${worker.readableAddress()} reports committed files of " +
              s"shuffle(s) ${lostShuffleIds.mkString(",")} on failed disk(s), mark them as " +
              "data lost")
            lostShuffleIds.foreach { shuffleId =>
              commitManager.getCommitHandler(shuffleId).markStageDataLost(shuffleId)
            }
          }
        } else {
          logWarning(s"Worker ${worker.readableAddress()} failed to check lost shuffles, " +
            s"status ${response.getStatus}")
        }
      } catch {
        case t: Throwable =>
          logWarning(
            s"Failed to get lost shuffles from worker ${worker.readableAddress()}, skip it",
            t)
      }
    }
  }

  private def isEndedShuffleDataLost(shuffleId: Int): Boolean = {
    registeredShuffle.contains(shuffleId) &&
    commitManager.isStageEnd(shuffleId) &&
    commitManager.getCommitHandler(shuffleId).isStageDataLost(shuffleId)
  }

  private def handleReportBarrierStageAttemptFailure(
      context: RpcCallContext,
      appShuffleId: Int,
      appShuffleIdentifier: String): Unit = {

    val shuffleIds = shuffleIdMapping.get(appShuffleId)
    if (shuffleIds == null) {
      throw new UnsupportedOperationException(s"unexpected! unknown appShuffleId $appShuffleId")
    }
    var ret = true
    shuffleIds.synchronized {
      shuffleIds.get(appShuffleIdentifier) match {
        case Some((shuffleId, true)) =>
          ret = invokeAppShuffleTrackerCallback(appShuffleId)
          if (ret) incClientCounter(CelebornClientSource.STAGE_RERUN_COUNT)
          unregisterShuffle(shuffleId)
          shuffleIds.put(appShuffleIdentifier, (shuffleId, false))
        case Some((shuffleId, false)) =>
          // older entry, already handled
          logInfo(
            s"Ignoring failure from barrier task for appShuffleIdentifier $appShuffleIdentifier " +
              s"shuffleId $shuffleId for appShuffleId $appShuffleId, already handled")
        case None =>
          throw new UnsupportedOperationException(
            s"unexpected! unknown appShuffleId $appShuffleId for appShuffleIdentifier = $appShuffleIdentifier")
      }
    }
    val pbReportBarrierStageAttemptFailureResponse =
      PbReportBarrierStageAttemptFailureResponse.newBuilder().setSuccess(ret).build()
    context.reply(pbReportBarrierStageAttemptFailureResponse)
  }

  private def invokeAppShuffleTrackerCallback(appShuffleId: Int): Boolean = {
    appShuffleTrackerCallback match {
      case Some(callback) =>
        try {
          callback.accept(appShuffleId)
          true
        } catch {
          case t: Throwable =>
            logError("Failed to invoke appShuffleTrackerCallback.", t)
            false
        }
      case None =>
        throw new UnsupportedOperationException(
          "unexpected! appShuffleTrackerCallback is not registered")
    }
  }

  private def invokeReportTaskShuffleFetchFailurePreCheck(taskId: Long): Boolean = {
    reportTaskShuffleFetchFailurePreCheck match {
      case Some(preCheck) =>
        try {
          preCheck.apply(taskId)
        } catch {
          case t: Throwable =>
            logError(s"Error preChecking the shuffle fetch failure reported by task: $taskId", t)
            false
        }
      case None => true
    }
  }

  private def isCelebornSkewShuffleOrChildShuffle(appShuffleId: Int): Boolean = {
    celebornSkewShuffleCheckCallback match {
      case Some(skewShuffleCallback) =>
        skewShuffleCallback.apply(appShuffleId)
      case None => false
    }
  }

  private def handleStageEnd(shuffleId: Int): Unit = {
    // check whether shuffle has registered
    if (!registeredShuffle.contains(shuffleId)) {
      logInfo(s"[handleStageEnd]" +
        s"$shuffleId not registered, maybe no shuffle data within this stage.")
      // record in stageEndShuffleSet
      commitManager.setStageEnd(shuffleId)
      reportStageEnd(shuffleId)
      return
    }

    commitManager.tryFinalCommit(shuffleId)
  }

  private def handleMapPartitionEnd(
      context: RpcCallContext,
      shuffleId: Int,
      mapId: Int,
      attemptId: Int,
      partitionId: Int,
      numMappers: Int,
      numPartitions: Int,
      crc32PerPartition: Array[Int],
      bytesWrittenPerPartition: Array[Long],
      serdeVersion: SerdeVersion): Unit = {
    def reply(result: Boolean): Unit = {
      val message =
        s"to handle MapPartitionEnd for ${Utils.makeMapKey(shuffleId, mapId, attemptId)}, " +
          s"$partitionId.";
      result match {
        case true => // if already committed by another try
          logDebug(s"Succeed $message")
          context.reply(MapperEndResponse(StatusCode.SUCCESS, serdeVersion))
        case false =>
          logError(s"Failed $message, reply ${StatusCode.SHUFFLE_DATA_LOST}.")
          context.reply(MapperEndResponse(StatusCode.SHUFFLE_DATA_LOST, serdeVersion))
      }
    }

    val (mapperAttemptFinishedSuccess, _) =
      commitManager.finishMapperAttempt(
        shuffleId,
        mapId,
        attemptId,
        numMappers,
        partitionId,
        numPartitions = numPartitions,
        crc32PerPartition = crc32PerPartition,
        bytesWrittenPerPartition = bytesWrittenPerPartition)
    reply(mapperAttemptFinishedSuccess)
  }

  def unregisterShuffle(shuffleId: Int): Unit = {
    unregisterShuffle(shuffleId, notifyUnavailable = true)
  }

  private def unregisterShuffle(shuffleId: Int, notifyUnavailable: Boolean): Unit = {
    if (getPartitionType(shuffleId) == PartitionType.REDUCE) {
      // if StageEnd has not been handled, trigger StageEnd
      if (!commitManager.isStageEnd(shuffleId)) {
        logInfo(s"Call StageEnd before Unregister Shuffle $shuffleId.")
        // try call stage end
        handleStageEnd(shuffleId)
        // wait stage end
        val (isTimeOut, cost) = commitManager.waitStageEnd(shuffleId)
        if (isTimeOut) {
          logError(s"[handleUnregisterShuffle] trigger StageEnd Timeout! $shuffleId.")
        } else {
          logInfo(s"[handleUnregisterShuffle] Wait for handleStageEnd complete costs ${cost}ms")
        }
      }
    }
    val appShuffleId = celebornShuffleIdToAppShuffleIdMap.remove(shuffleId)
    // add shuffleKey to delay shuffle removal set
    unregisterShuffleTime.put(shuffleId, System.currentTimeMillis())
    if (appShuffleId != null && notifyUnavailable && shuffleMappingListener != null) {
      val shuffleIds = shuffleIdMapping.get(appShuffleId)
      if (shuffleIds == null) {
        reportShuffleMapping(appShuffleId, "", shuffleId, FetchStatus.UNAVAILABLE)
      } else {
        shuffleIds.synchronized {
          if (shuffleIds.valuesIterator.find(_._1 == shuffleId).forall(_._2)) {
            reportShuffleMapping(appShuffleId, "", shuffleId, FetchStatus.UNAVAILABLE)
          }
        }
      }
    }

    logInfo(s"Unregister for $shuffleId success.")
  }

  def unregisterAppShuffle(appShuffleId: Int, hasMapping: Boolean): Unit = {
    logInfo(s"Unregister appShuffleId $appShuffleId starts...")
    val wasRegistered = appShuffleDeterminateMap.keySet().remove(appShuffleId)
    if (hasMapping) {
      val shuffleIds = shuffleIdMapping.remove(appShuffleId)
      if (shuffleIds != null) {
        shuffleIds.synchronized {
          shuffleIds.valuesIterator.foreach { case (shuffleId, available) =>
            unregisterShuffle(shuffleId, notifyUnavailable = available)
            failedIntegrityShuffles.remove(shuffleId)
            unregisterShuffleCallback.foreach(c => c.accept(shuffleId))
          }
        }
      }
    } else {
      unregisterShuffle(appShuffleId)
      if (wasRegistered) {
        reportShuffleMapping(appShuffleId, "", appShuffleId, FetchStatus.UNAVAILABLE)
      }
      failedIntegrityShuffles.remove(appShuffleId)
    }
  }

  /* ========================================================== *
   |        END OF EVENT HANDLER                                |
   * ========================================================== */

  /**
   * After getting WorkerResource, LifecycleManger needs to ask each Worker to
   * reserve corresponding slot and prepare push data env in Worker side.
   *
   * @param shuffleId     Application shuffle id
   * @param slots         WorkerResource to reserve slots
   * @return List of reserving slot failed workers
   */
  private def reserveSlots(
      shuffleId: Int,
      slots: WorkerResource,
      isSegmentGranularityVisible: Boolean = false): util.List[WorkerInfo] = {
    val reserveSlotFailedWorkers = new ShuffleFailedWorkers()
    val failureInfos = new util.concurrent.CopyOnWriteArrayList[String]()
    val workerPartitionLocations = slots.asScala.filter(p => !p._2._1.isEmpty || !p._2._2.isEmpty)

    val (locsWithNullEndpoint, locs) = workerPartitionLocations.partition(_._1.endpoint == null)
    val futures = new LinkedBlockingQueue[(Future[ReserveSlotsResponse], WorkerInfo)]()
    val outFutures = locs.map { case (workerInfo, (primaryLocations, replicaLocations)) =>
      Future {
        val future = workerInfo.endpoint.ask[ReserveSlotsResponse](
          ReserveSlots(
            appUniqueId,
            shuffleId,
            primaryLocations,
            replicaLocations,
            partitionSplitThreshold,
            partitionSplitMode,
            getPartitionType(shuffleId),
            rangeReadFilter,
            userIdentifier,
            conf.pushDataTimeoutMs,
            partitionSplitEnabled = true,
            isSegmentGranularityVisible = isSegmentGranularityVisible))
        futures.add((future, workerInfo))
      }(ec)
    }
    val cbf =
      implicitly[
        CanBuildFrom[mutable.Iterable[Future[Boolean]], Boolean, mutable.Iterable[Boolean]]]
    val futureSeq = Future.sequence(outFutures)(cbf, ec)
    awaitResult(futureSeq, Duration.Inf)

    var timeout = rpcAskTimeoutMs
    val delta = 50
    while (timeout >= 0 && !futures.isEmpty) {
      val iter = futures.iterator()
      while (iter.hasNext) {
        val (future, workerInfo) = iter.next()
        if (future.isCompleted) {
          future.value.get match {
            case scala.util.Success(res) =>
              if (res.status.equals(StatusCode.SUCCESS)) {
                logDebug(s"Successfully allocated " +
                  s"partitions buffer for shuffleId $shuffleId" +
                  s" from worker ${workerInfo.readableAddress()}.")
              } else {
                failureInfos.add(s"[reserveSlots] Failed to" +
                  s" reserve buffers for shuffleId $shuffleId" +
                  s" from worker ${workerInfo.readableAddress()}. Reason: ${res.reason}")
                reserveSlotFailedWorkers.put(workerInfo, (res.status, System.currentTimeMillis()))
              }
            case scala.util.Failure(e) =>
              failureInfos.add(s"[reserveSlots] Failed to" +
                s" reserve buffers for shuffleId $shuffleId" +
                s" from worker ${workerInfo.readableAddress()}. Reason: $e")
              reserveSlotFailedWorkers.put(
                workerInfo,
                (StatusCode.REQUEST_FAILED, System.currentTimeMillis()))
          }
          iter.remove()
        }
      }

      if (!futures.isEmpty) {
        Thread.sleep(delta)
      }
      timeout = timeout - delta
    }

    val iter = futures.iterator()
    while (iter.hasNext) {
      val futureStatus = iter.next()
      val workerInfo = futureStatus._2
      failureInfos.add(s"[reserveSlots] Failed to" +
        s" reserve buffers for shuffleId $shuffleId" +
        s" from worker ${workerInfo.readableAddress()}. Reason: Timeout")
      reserveSlotFailedWorkers.put(
        workerInfo,
        (StatusCode.REQUEST_FAILED, System.currentTimeMillis()))
      iter.remove()
    }

    locsWithNullEndpoint.foreach { case (workerInfo, (_, _)) =>
      failureInfos.add(s"[reserveSlots] Failed to" +
        s" reserve buffers for shuffleId $shuffleId" +
        s" from worker ${workerInfo.readableAddress()}. Reason: null endpoint")
      reserveSlotFailedWorkers.put(
        workerInfo,
        (StatusCode.REQUEST_FAILED, System.currentTimeMillis()))
    }

    if (failureInfos.asScala.nonEmpty) {
      logError(s"Aggregated error of reserveSlots for " +
        s"shuffleId $shuffleId " +
        s"failure:${failureInfos.asScala.foldLeft("")((x, y) => s"$x \n $y")}")
    }
    workerStatusTracker.recordWorkerFailure(reserveSlotFailedWorkers)
    new util.ArrayList[WorkerInfo](reserveSlotFailedWorkers.asScala.keys.toList.asJava)
  }

  /**
   * When enabling replicate, if one of the partition location reserve slots failed,
   * LifecycleManager also needs to release another corresponding partition location.
   * To release the corresponding partition location, LifecycleManager should:
   *   1. Remove the peer partition location of failed partition location from slots.
   *   2. Request the Worker to destroy the slot's FileWriter.
   *   3. Request the Primary to release the worker slots status.
   *
   * @param shuffleId                shuffle id
   * @param slots                    allocated WorkerResource
   * @param failedPartitionLocations reserve slot failed partition location
   */
  private def releasePartitionLocation(
      shuffleId: Int,
      slots: WorkerResource,
      failedPartitionLocations: mutable.HashMap[Int, PartitionLocation],
      releasePeer: Boolean = false): Unit = {
    val destroyResource = new WorkerResource
    failedPartitionLocations.values
      .flatMap { partition => if (releasePeer) Option(partition.getPeer) else Option(partition) }
      .foreach { partition =>
        var destroyWorkerInfo = partition.getWorker
        val workerInfoWithRpcRef = slots.keySet().asScala.find(_.equals(destroyWorkerInfo))
          .getOrElse {
            logWarning(s"Cannot find workInfo for $shuffleId from previous success workResource:" +
              s" ${destroyWorkerInfo.readableAddress()}, init according to partition info")
            try {
              if (!workerStatusTracker.workerExcluded(destroyWorkerInfo)) {
                destroyWorkerInfo.endpoint = workerRpcEnvInUse.setupEndpointRef(
                  RpcAddress.apply(destroyWorkerInfo.host, destroyWorkerInfo.rpcPort),
                  WORKER_EP)
              } else {
                logInfo(
                  s"${destroyWorkerInfo.toUniqueId} is unavailable, set destroyWorkerInfo to null")
                destroyWorkerInfo = null
              }
            } catch {
              case t: Throwable =>
                logError(
                  s"Init rpc client failed for $shuffleId on ${destroyWorkerInfo.readableAddress()} during release peer partition.",
                  t)
                destroyWorkerInfo = null
            }
            destroyWorkerInfo
          }
        if (slots.containsKey(workerInfoWithRpcRef)) {
          val (primaryPartitionLocations, replicaPartitionLocations) =
            slots.get(workerInfoWithRpcRef)
          partition.getMode match {
            case PartitionLocation.Mode.PRIMARY =>
              primaryPartitionLocations.remove(partition)
              destroyResource.computeIfAbsent(workerInfoWithRpcRef, newLocationFunc)
                ._1.add(partition)
            case PartitionLocation.Mode.REPLICA =>
              replicaPartitionLocations.remove(partition)
              destroyResource.computeIfAbsent(workerInfoWithRpcRef, newLocationFunc)
                ._2.add(partition)
          }
          if (primaryPartitionLocations.isEmpty && replicaPartitionLocations.isEmpty) {
            slots.remove(workerInfoWithRpcRef)
          }
        }
      }
    if (!destroyResource.isEmpty) {
      destroySlotsWithRetry(shuffleId, destroyResource)
      val msg = destroyResource.asScala.map(entry =>
        s"${entry._1.endpoint}, ${entry._2._1.asScala.map(
          _.getUniqueId)}, ${entry._2._2.asScala.map(_.getUniqueId)}")
      logWarning(s"Destroyed partitions for reserve buffer failed workers " +
        s"shuffleId $shuffleId, $msg")
    }
  }

  /**
   * Collect all allocated partition locations on reserving slot failed workers
   * and remove failed worker's partition locations from total slots.
   * For each reduce id, we only need to maintain one of the pair locations
   * even if enabling replicate. If Celeborn wants to release the failed partition location,
   * the corresponding peers will be handled in [[releasePartitionLocation]]
   *
   * @param reserveFailedWorkers reserve slot failed WorkerInfo list of slots
   * @param slots                the slots tried to reserve a slot
   * @return reserving slot failed partition locations
   */
  def getFailedPartitionLocations(
      reserveFailedWorkers: util.List[WorkerInfo],
      slots: WorkerResource): mutable.HashMap[Int, PartitionLocation] = {
    val failedPartitionLocations = new mutable.HashMap[Int, PartitionLocation]()
    reserveFailedWorkers.asScala.foreach { workerInfo =>
      val (failedPrimaryLocations, failedReplicaLocations) = slots.get(workerInfo)
      if (null != failedPrimaryLocations) {
        failedPrimaryLocations.asScala.foreach { failedPrimaryLocation =>
          failedPartitionLocations += (failedPrimaryLocation.getId -> failedPrimaryLocation)
        }
      }
      if (null != failedReplicaLocations) {
        failedReplicaLocations.asScala.foreach { failedReplicaLocation =>
          val partitionId = failedReplicaLocation.getId
          if (!failedPartitionLocations.contains(partitionId)) {
            failedPartitionLocations += (partitionId -> failedReplicaLocation)
          }
        }
      }
    }
    failedPartitionLocations
  }

  /**
   * Reserve buffers with retry, retry on another node will cause slots to be inconsistent.
   *
   * @param shuffleId     shuffle id
   * @param candidates    working worker list
   * @param slots         the total allocated worker resources that need to be applied for the slot
   * @return If reserve all slots success
   */
  def reserveSlotsWithRetry(
      shuffleId: Int,
      candidates: util.HashSet[WorkerInfo],
      slots: WorkerResource,
      updateEpoch: Boolean = true,
      isSegmentGranularityVisible: Boolean = false): Boolean = {
    var requestSlots = slots
    val reserveSlotsMaxRetries = conf.clientReserveSlotsMaxRetries
    val reserveSlotsRetryWait = conf.clientReserveSlotsRetryWait
    var retryTimes = 1
    var noAvailableSlots = false
    var success = false
    while (retryTimes <= reserveSlotsMaxRetries && !success && !noAvailableSlots) {
      if (retryTimes > 1) {
        Thread.sleep(reserveSlotsRetryWait)
      }
      // reserve buffers
      logInfo(s"Try reserve slots for $shuffleId for $retryTimes times.")
      val reserveFailedWorkers = reserveSlots(shuffleId, requestSlots, isSegmentGranularityVisible)
      if (reserveFailedWorkers.isEmpty) {
        success = true
      } else {
        // Should remove failed workers from candidates during retry to avoid reallocate in failed workers.
        candidates.removeAll(reserveFailedWorkers)
        // Find out all failed partition locations and remove failed worker's partition location
        // from slots.
        val failedPartitionLocations =
          getFailedPartitionLocations(reserveFailedWorkers, slots)
        // When enable replicate, if one of the partition location reserve slots failed, we also
        // need to release another corresponding partition location and remove it from slots.
        if (failedPartitionLocations.nonEmpty && !slots.isEmpty) {
          releasePartitionLocation(shuffleId, slots, failedPartitionLocations)
        }
        if (pushReplicateEnabled && failedPartitionLocations.nonEmpty && !slots.isEmpty) {
          releasePartitionLocation(shuffleId, slots, failedPartitionLocations, true)
        }
        if (retryTimes < reserveSlotsMaxRetries) {
          // get retryCandidates resource and retry reserve buffer
          val retryCandidates = new util.HashSet(slots.keySet())
          // add candidates to avoid revive action passed in slots only 2 worker
          retryCandidates.addAll(candidates)
          // remove excluded workers from retryCandidates
          retryCandidates.removeAll(
            workerStatusTracker.excludedWorkers.keys().asScala.toList.asJava)
          retryCandidates.removeAll(workerStatusTracker.shuttingWorkers.asScala.toList.asJava)
          if (retryCandidates.size < 1 || (pushReplicateEnabled && retryCandidates.size < 2)) {
            logError(s"Retry reserve slots for $shuffleId failed caused by not enough slots.")
            noAvailableSlots = true
          } else {
            // Only when the LifecycleManager needs to retry reserve slots again, re-allocate slots
            // and put the new allocated slots to the total slots, the re-allocated slots won't be
            // duplicated with existing partition locations.
            requestSlots = reallocateSlotsFromCandidates(
              failedPartitionLocations.values.toList,
              retryCandidates.asScala.toList,
              updateEpoch)
            requestSlots.asScala.foreach {
              case (workerInfo, (retryPrimaryLocs, retryReplicaLocs)) =>
                val (primaryPartitionLocations, replicaPartitionLocations) =
                  slots.computeIfAbsent(workerInfo, newLocationFunc)
                primaryPartitionLocations.addAll(retryPrimaryLocs)
                replicaPartitionLocations.addAll(retryReplicaLocs)
            }
          }
        } else {
          logError(s"Try reserve slots for $shuffleId failed after $reserveSlotsMaxRetries retry.")
        }
      }
      retryTimes += 1
    }
    // if failed after retry, destroy all allocated buffers
    if (!success) {
      // Reserve slot failed workers' partition location and corresponding peer partition location
      // has been removed from slots by call [[getFailedPartitionLocations]] and
      // [[releasePartitionLocation]]. Now in the slots are all the successful partition
      // locations.
      logWarning(s"Reserve buffers for $shuffleId still fail after retrying, clear buffers.")
      incClientCounter(CelebornClientSource.RESERVE_SLOTS_FAILURE_COUNT)
      destroySlotsWithRetry(shuffleId, slots)
    } else {
      logInfo(s"Reserve buffer success for shuffleId $shuffleId")
    }
    success
  }

  val newLocationFunc =
    new util.function.Function[WorkerInfo, (JList[PartitionLocation], JList[PartitionLocation])] {
      override def apply(w: WorkerInfo): (JList[PartitionLocation], JList[PartitionLocation]) =
        (new util.LinkedList[PartitionLocation](), new util.LinkedList[PartitionLocation]())
    }

  /**
   * Allocate a new primary/replica PartitionLocation pair from the current WorkerInfo list.
   *
   * @param oldEpochId Current partition reduce location last epoch id
   * @param candidates WorkerInfo list can be used to offer worker slots
   * @param slots      Current WorkerResource
   */
  def allocateFromCandidates(
      id: Int,
      oldEpochId: Int,
      candidates: List[WorkerInfo],
      slots: WorkerResource,
      updateEpoch: Boolean = true): Unit = {

    def isOnSameRack(primaryIndex: Int, replicaIndex: Int): Boolean = {
      candidates(primaryIndex).networkLocation.equals(candidates(replicaIndex).networkLocation)
    }

    val primaryIndex = Random.nextInt(candidates.size)
    val primaryLocation = new PartitionLocation(
      id,
      if (updateEpoch) oldEpochId + 1 else oldEpochId,
      candidates(primaryIndex).host,
      candidates(primaryIndex).rpcPort,
      candidates(primaryIndex).pushPort,
      candidates(primaryIndex).fetchPort,
      candidates(primaryIndex).replicatePort,
      PartitionLocation.Mode.PRIMARY,
      null,
      new StorageInfo("", storageTypes.head, availableStorageTypes),
      null)
    if (pushReplicateEnabled) {
      var replicaIndex = (primaryIndex + 1) % candidates.size
      while (pushRackAwareEnabled && isOnSameRack(primaryIndex, replicaIndex)
        && replicaIndex != primaryIndex) {
        replicaIndex = (replicaIndex + 1) % candidates.size
      }
      // If one turn no suitable peer, then just use the next worker.
      if (replicaIndex == primaryIndex) {
        replicaIndex = (primaryIndex + 1) % candidates.size
      }
      val replicaLocation = new PartitionLocation(
        id,
        if (updateEpoch) oldEpochId + 1 else oldEpochId,
        candidates(replicaIndex).host,
        candidates(replicaIndex).rpcPort,
        candidates(replicaIndex).pushPort,
        candidates(replicaIndex).fetchPort,
        candidates(replicaIndex).replicatePort,
        PartitionLocation.Mode.REPLICA,
        primaryLocation,
        new StorageInfo("", storageTypes.head, availableStorageTypes),
        null)
      primaryLocation.setPeer(replicaLocation)
      val primaryAndReplicaPairs = slots.computeIfAbsent(candidates(replicaIndex), newLocationFunc)
      primaryAndReplicaPairs._2.add(replicaLocation)
    }

    val primaryAndReplicaPairs = slots.computeIfAbsent(candidates(primaryIndex), newLocationFunc)
    primaryAndReplicaPairs._1.add(primaryLocation)
  }

  private def reallocateSlotsFromCandidates(
      oldPartitions: List[PartitionLocation],
      candidates: List[WorkerInfo],
      updateEpoch: Boolean = true): WorkerResource = {
    val slots = new WorkerResource()
    oldPartitions.foreach { partition =>
      allocateFromCandidates(partition.getId, partition.getEpoch, candidates, slots, updateEpoch)
    }
    slots
  }

  case class DestroyFutureWithStatus(
      var future: Future[DestroyWorkerSlotsResponse],
      message: DestroyWorkerSlots,
      endpoint: RpcEndpointRef,
      var retryTimes: Int,
      var startTime: Long)

  /** Best-effort: a failed or rejected release only leaves the replica until shuffle expiry. */
  private[client] def releaseReplicaSlotsAsync(
      shuffleId: Int,
      replicaSlots: WorkerResource): Unit = {
    try {
      replicaReleasePool.submit(new Runnable {
        override def run(): Unit = Utils.tryLogNonFatalError {
          destroySlotsWithRetry(shuffleId, replicaSlots)
        }
      })
    } catch {
      case NonFatal(e) =>
        logWarning(s"Skip releasing committed replicas for shuffle $shuffleId.", e)
    }
  }

  /**
   * For the slots that need to be destroyed, LifecycleManager will ask the corresponding worker
   * to destroy related FileWriter.
   *
   * @param shuffleId      shuffle id
   * @param slotsToDestroy worker resource to be destroyed
   * @return destroy failed primary and replica location unique id
   */
  def destroySlotsWithRetry(
      shuffleId: Int,
      slotsToDestroy: WorkerResource): Unit = {
    val shuffleKey = Utils.makeShuffleKey(appUniqueId, shuffleId)

    def retryDestroy(status: DestroyFutureWithStatus, currentTime: Long): Unit = {
      status.retryTimes += 1
      status.startTime = currentTime
      // mock failure if mockDestroyFailure is true and this is not the last retry
      status.message.mockFailure =
        status.message.mockFailure && (status.retryTimes != rpcMaxRetires)
      status.future =
        status.endpoint.ask[DestroyWorkerSlotsResponse](status.message)
    }

    val startTime = System.currentTimeMillis()
    val futures = new util.LinkedList[DestroyFutureWithStatus]()
    slotsToDestroy.asScala.filter(_._1.endpoint != null).foreach {
      case (workerInfo, (primaryLocations, replicaLocations)) =>
        val primaryIds = primaryLocations.asScala.map(_.getUniqueId).asJava
        val replicaIds = replicaLocations.asScala.map(_.getUniqueId).asJava
        val destroy = DestroyWorkerSlots(shuffleKey, primaryIds, replicaIds, mockDestroyFailure)
        val future = workerInfo.endpoint.ask[DestroyWorkerSlotsResponse](destroy)
        futures.add(DestroyFutureWithStatus(future, destroy, workerInfo.endpoint, 1, startTime))
    }

    val timeout = rpcAskTimeoutMs
    var remainingTime = timeout * rpcMaxRetires
    val delta = 50
    while (remainingTime > 0 && !futures.isEmpty) {
      val currentTime = System.currentTimeMillis()
      val iter = futures.iterator()
      while (iter.hasNext) {
        val futureWithStatus = iter.next()
        val message = futureWithStatus.message
        val retryTimes = futureWithStatus.retryTimes
        if (futureWithStatus.future.isCompleted) {
          futureWithStatus.future.value.get match {
            case scala.util.Success(res) =>
              if (res.status != StatusCode.SUCCESS && retryTimes < rpcMaxRetires) {
                logError(
                  s"Request $message to ${futureWithStatus.endpoint} return ${res.status} for $shuffleKey $retryTimes/$rpcMaxRetires, " +
                    "will retry.")
                retryDestroy(futureWithStatus, currentTime)
              } else {
                if (res.status != StatusCode.SUCCESS && retryTimes == rpcMaxRetires) {
                  logError(
                    s"Request $message to ${futureWithStatus.endpoint} return ${res.status} for $shuffleKey $retryTimes/$rpcMaxRetires, " +
                      "will not retry.")
                }
                iter.remove()
              }
            case scala.util.Failure(e) =>
              if (retryTimes < rpcMaxRetires) {
                logError(
                  s"Request $message to ${futureWithStatus.endpoint} failed $retryTimes/$rpcMaxRetires for $shuffleKey, reason: $e, " +
                    "will retry.")
                retryDestroy(futureWithStatus, currentTime)
              } else {
                if (retryTimes == rpcMaxRetires) {
                  logError(
                    s"Request $message to ${futureWithStatus.endpoint} failed $retryTimes/$rpcMaxRetires for $shuffleKey, reason: $e, " +
                      "will not retry.")
                }
                iter.remove()
              }
          }
        } else if (currentTime - futureWithStatus.startTime > timeout) {
          if (retryTimes < rpcMaxRetires) {
            logError(
              s"Request $message to ${futureWithStatus.endpoint} failed $retryTimes/$rpcMaxRetires for $shuffleKey, reason: Timeout, " +
                "will retry.")
            retryDestroy(futureWithStatus, currentTime)
          } else {
            if (retryTimes == rpcMaxRetires) {
              logError(
                s"Request $message to ${futureWithStatus.endpoint} failed $retryTimes/$rpcMaxRetires for $shuffleKey, reason: Timeout, " +
                  "will retry.")
            }
            iter.remove()
          }
        }
      }

      if (!futures.isEmpty) {
        Thread.sleep(delta)
        remainingTime -= delta
      }
    }
    futures.clear()
  }

  private def removeExpiredShuffle(): Unit = {
    val currentTime = System.currentTimeMillis()
    val shuffleIdsToRemove = new ArrayBuffer[Integer]
    unregisterShuffleTime.keys().asScala.foreach { shuffleId =>
      if (unregisterShuffleTime.get(shuffleId) < currentTime - shuffleExpiredCheckIntervalMs) {
        shuffleIdsToRemove += shuffleId
        // clear for the shuffle
        registeredShuffle.remove(shuffleId)
        registeringShuffleRequest.remove(shuffleId)
        shuffleAllocatedWorkers.remove(shuffleId)
        latestPartitionLocation.remove(shuffleId)
        commitManager.removeExpiredShuffle(shuffleId)
        changePartitionManager.removeExpiredShuffle(shuffleId)
        invalidatedBroadcastGetReducerFileGroupResponse(shuffleId)
      }
    }

    if (shuffleIdsToRemove.nonEmpty) {
      logInfo(s"Clear shuffleIds: (${shuffleIdsToRemove.mkString(", ")}).")
      if (!batchRemoveExpiredShufflesEnabled) {
        shuffleIdsToRemove.foreach { shuffleId =>
          val unregisterShuffleResponse = requestMasterUnregisterShuffle(
            UnregisterShuffle(appUniqueId, shuffleId, MasterClient.genRequestId()))
          // if unregister shuffle not success, wait next turn
          if (StatusCode.SUCCESS == StatusCode.fromValue(unregisterShuffleResponse.getStatus)) {
            unregisterShuffleTime.remove(shuffleId)
          }
        }
      } else {
        val unregisterShuffleResponse = batchRequestMasterUnregisterShuffles(
          BatchUnregisterShuffles(
            appUniqueId,
            shuffleIdsToRemove.asJava,
            MasterClient.genRequestId()))
        if (StatusCode.SUCCESS == StatusCode.fromValue(unregisterShuffleResponse.getStatus)) {
          shuffleIdsToRemove.foreach { shuffleId: Integer =>
            unregisterShuffleTime.remove(shuffleId)
          }
        }
      }
    }
  }

  def requestMasterRequestSlotsWithRetry(
      shuffleId: Int,
      ids: util.ArrayList[Integer]): RequestSlotsResponse = {
    val excludedWorkerSet = currentExcludedWorkerSet
    // UserResourceConsumption and DiskInfo are eliminated from WorkerInfo
    // during serialization of RequestSlots
    val req =
      RequestSlots(
        appUniqueId,
        shuffleId,
        ids,
        lifecycleHost,
        pushReplicateEnabled,
        pushRackAwareEnabled,
        userIdentifier,
        slotsAssignMaxWorkers,
        availableStorageTypes,
        excludedWorkerSet,
        true,
        clientTagsExpr)
    val res = requestMasterRequestSlots(req)
    val finalRes =
      if (res.status != StatusCode.SUCCESS) {
        requestMasterRequestSlots(req)
      } else {
        res
      }
    if (finalRes.status != StatusCode.SUCCESS) {
      incClientCounter(CelebornClientSource.REQUEST_SLOTS_FAILURE_COUNT)
    }
    finalRes
  }

  private def syncEndpointReadyWorkers(
      shuffleId: Int,
      workersFromMaster: Set[WorkerInfo]): Unit = {
    val currentEndpointReadyWorkers = workerStatusTracker.endpointReadyWorkers
    val workersToRemove = currentEndpointReadyWorkers.diff(workersFromMaster)
    val workersToConnect = workersFromMaster.diff(currentEndpointReadyWorkers)
    val connectFailedWorkers = new ShuffleFailedWorkers()
    setupEndpoints(workersToConnect.asJava, shuffleId, connectFailedWorkers)
    workerStatusTracker.recordWorkerFailure(connectFailedWorkers)

    val connectedWorkers = workersToConnect.diff(connectFailedWorkers.asScala.keySet)
    workerStatusTracker.addEndpointReadyWorkers(connectedWorkers)
    workerStatusTracker.removeEndpointReadyWorkers(workersToRemove)
  }

  private[client] def refreshEndpointReadyWorkersFromMaster(shuffleId: Int): Unit = {
    val shouldRefresh = endpointReadyWorkersRefreshLock.synchronized {
      var waitedForRefresh = false
      val waitDeadline = System.currentTimeMillis() + rpcAskTimeoutMs
      var remainingWaitTime = rpcAskTimeoutMs
      while (endpointReadyWorkersRefreshInProgress && remainingWaitTime > 0) {
        // Reuse the in-flight result instead of letting this revive observe an incomplete pool.
        waitedForRefresh = true
        try {
          endpointReadyWorkersRefreshLock.wait(remainingWaitTime)
        } catch {
          case _: InterruptedException =>
            Thread.currentThread().interrupt()
            return
        }
        remainingWaitTime = waitDeadline - System.currentTimeMillis()
      }
      if (endpointReadyWorkersRefreshInProgress) {
        logWarning(
          s"Timed out after ${rpcAskTimeoutMs}ms waiting for the in-flight endpoint-ready " +
            "workers refresh; continue using the current worker pool.")
      }

      val currentTime = System.currentTimeMillis()
      val refreshIntervalElapsed = lastEndpointReadyWorkersRefreshAttemptTime == 0L ||
        currentTime - lastEndpointReadyWorkersRefreshAttemptTime >= dynamicResourceUpdateTime
      if (!waitedForRefresh && refreshIntervalElapsed) {
        endpointReadyWorkersRefreshInProgress = true
        true
      } else {
        false
      }
    }
    if (!shouldRefresh) {
      return
    }

    try {
      val requestWorkersRes = requestMasterRequestWorkersWithRetry()
      StatusCode.fromValue(requestWorkersRes.getStatus) match {
        case StatusCode.REQUEST_FAILED =>
          logInfo("ChangePartition requestWorkers RPC request failed.")
        case StatusCode.SUCCESS =>
          val availableWorkers =
            requestWorkersRes.getWorkersList.asScala.map { pbWorkerInfo =>
              val workerInfo = PbSerDeUtils.fromPbWorkerInfo(pbWorkerInfo)
              if (pbWorkerInfo.getNetworkLocation.nonEmpty) {
                workerInfo.networkLocation = pbWorkerInfo.getNetworkLocation
              }
              workerInfo
            }.toSet
          syncEndpointReadyWorkers(shuffleId, availableWorkers)
          logDebug(
            s"ChangePartition requestWorkers succeeded with workers " +
              s"$availableWorkers.")
        case StatusCode.WORKER_EXCLUDED =>
          syncEndpointReadyWorkers(shuffleId, Set.empty)
          logInfo(s"Offer workers for appId $appUniqueId shuffleId $shuffleId failed.")
        case StatusCode.SLOT_NOT_AVAILABLE =>
          syncEndpointReadyWorkers(shuffleId, Set.empty)
          logInfo(
            s"No eligible workers are available for appId $appUniqueId shuffleId $shuffleId.")
        case status =>
          logWarning(
            s"ChangePartition requestWorkers failed with status $status.")
      }
    } finally {
      endpointReadyWorkersRefreshLock.synchronized {
        lastEndpointReadyWorkersRefreshAttemptTime = System.currentTimeMillis()
        endpointReadyWorkersRefreshInProgress = false
        endpointReadyWorkersRefreshLock.notifyAll()
      }
    }
  }

  private def requestMasterRequestWorkersWithRetry(): PbRequestWorkersResponse = {
    val excludedWorkerSet = currentExcludedWorkerSet
    val req = PbRequestWorkers.newBuilder()
      .setApplicationId(appUniqueId)
      .setUserIdentifier(PbSerDeUtils.toPbUserIdentifier(userIdentifier))
      .setMaxWorkers(slotsAssignMaxWorkers)
      .setTagsExpr(clientTagsExpr)
      .setShouldReplicate(pushReplicateEnabled)
      .setAvailableStorageTypes(availableStorageTypes)
      .addAllExcludedWorkerSet(excludedWorkerSet.map(
        PbSerDeUtils.toPbWorkerInfo(_, true, true)).asJava)
      .build()
    val res = requestMasterRequestWorkers(req)
    if (StatusCode.fromValue(res.getStatus) == StatusCode.REQUEST_FAILED) {
      requestMasterRequestWorkers(req)
    } else {
      res
    }
  }

  private def currentExcludedWorkerSet: Set[WorkerInfo] = {
    if (excludedWorkersFilter) {
      workerStatusTracker.excludedWorkers.asScala.keys.toSet
    } else {
      Set.empty
    }
  }

  private def requestMasterRequestWorkers(
      message: PbRequestWorkers): PbRequestWorkersResponse = {
    try {
      masterClient.askSync[PbRequestWorkersResponse](
        message,
        classOf[PbRequestWorkersResponse])
    } catch {
      case e: Exception =>
        logError("AskSync request workers failed.", e)
        PbRequestWorkersResponse.newBuilder()
          .setStatus(StatusCode.REQUEST_FAILED.getValue)
          .build()
    }
  }

  private def requestMasterRequestSlots(message: RequestSlots): RequestSlotsResponse = {
    val shuffleKey = Utils.makeShuffleKey(message.applicationId, message.shuffleId)
    try {
      masterClient.askSync[RequestSlotsResponse](message, classOf[RequestSlotsResponse])
    } catch {
      case e: Exception =>
        logError(s"AskSync RegisterShuffle for $shuffleKey failed.", e)
        RequestSlotsResponse(StatusCode.REQUEST_FAILED, new WorkerResource(), message.packed)
    }
  }

  private def requestWorkerReserveSlots(
      endpoint: RpcEndpointRef,
      message: ReserveSlots): ReserveSlotsResponse = {
    val shuffleKey = Utils.makeShuffleKey(message.applicationId, message.shuffleId)
    try {
      endpoint.askSync[ReserveSlotsResponse](message, conf.clientRpcReserveSlotsRpcTimeout)
    } catch {
      case e: Exception =>
        val msg =
          s"Exception when askSync worker(${endpoint.address}) ReserveSlots for $shuffleKey " +
            s"on worker $endpoint."
        logError(msg, e)
        ReserveSlotsResponse(StatusCode.REQUEST_FAILED, msg + s" ${e.getMessage}")
    }
  }

  private def requestMasterUnregisterShuffle(message: PbUnregisterShuffle)
      : PbUnregisterShuffleResponse = {
    try {
      masterClient.askSync[PbUnregisterShuffleResponse](
        message,
        classOf[PbUnregisterShuffleResponse])
    } catch {
      case e: Exception =>
        logError(s"AskSync UnregisterShuffle for ${message.getShuffleId} failed.", e)
        UnregisterShuffleResponse(StatusCode.REQUEST_FAILED)
    }
  }

  private def batchRequestMasterUnregisterShuffles(message: PbBatchUnregisterShuffles)
      : PbBatchUnregisterShuffleResponse = {
    try {
      logInfo(s"AskSync BatchUnregisterShuffle for ${message.getShuffleIdsList}")
      masterClient.askSync[PbBatchUnregisterShuffleResponse](
        message,
        classOf[PbBatchUnregisterShuffleResponse])
    } catch {
      case e: Exception =>
        logError(s"AskSync BatchUnregisterShuffle for ${message.getShuffleIdsList} failed.", e)
        BatchUnregisterShuffleResponse(StatusCode.REQUEST_FAILED)
    }
  }

  def checkQuota(): CheckQuotaResponse = {
    try {
      masterClient.askSync[CheckQuotaResponse](
        CheckQuota(userIdentifier),
        classOf[CheckQuotaResponse])
    } catch {
      case e: Exception =>
        val msg = s"AskSync Cluster check quota for $userIdentifier failed."
        logError(msg, e)
        CheckQuotaResponse(false, msg)
    }
  }

  def checkWorkersAvailable(): PbCheckWorkersAvailableResponse = {
    try {
      masterClient.askSync[PbCheckWorkersAvailableResponse](
        CheckWorkersAvailable(),
        classOf[PbCheckWorkersAvailableResponse])
    } catch {
      case e: Exception =>
        val msg = s"AskSync Cluster check workers available for $userIdentifier failed."
        logError(msg, e)
        CheckWorkersAvailableResponse(false)
    }
  }

  // Once a partition is released, it will never be needed anymore
  def releasePartition(shuffleId: Int, partitionId: Int): Unit = {
    commitManager.releasePartitionResource(shuffleId, partitionId)
    val partitionLocation = latestPartitionLocation.get(shuffleId)
    if (partitionLocation != null) {
      partitionLocation.remove(partitionId)
    }

    releasePartitionManager.releasePartition(shuffleId, partitionId)
  }

  def getAllocatedWorkers(): Set[WorkerInfo] = {
    shuffleAllocatedWorkers.asScala.values.flatMap(_.values().asScala.map(_.workerInfo)).toSet
  }

  // delegate workerStatusTracker to register listener
  def registerWorkerStatusListener(workerStatusListener: WorkerStatusListener): Unit = {
    workerStatusTracker.registerWorkerStatusListener(workerStatusListener)
  }

  @volatile private var reportTaskShuffleFetchFailurePreCheck
      : Option[java.util.function.Function[java.lang.Long, Boolean]] = None
  def registerReportTaskShuffleFetchFailurePreCheck(preCheck: java.util.function.Function[
    java.lang.Long,
    Boolean]): Unit = {
    reportTaskShuffleFetchFailurePreCheck = Some(preCheck)
  }

  @volatile private var appShuffleTrackerCallback: Option[Consumer[Integer]] = None
  def registerShuffleTrackerCallback(callback: Consumer[Integer]): Unit = {
    appShuffleTrackerCallback = Some(callback)
  }

  // expecting celeborn shuffle id and application shuffle identifier
  @volatile private var validateCelebornShuffleIdForClean: Option[Consumer[String]] =
    None
  def registerValidateCelebornShuffleIdForCleanCallback(
      callback: Consumer[String]): Unit = {
    validateCelebornShuffleIdForClean = Some(callback)
  }

  @volatile private var unregisterShuffleCallback: Option[Consumer[Integer]] = None
  def registerUnregisterShuffleCallback(callback: Consumer[Integer]): Unit = {
    unregisterShuffleCallback = Some(callback)
  }

  @volatile private var mapperEndCallback: Option[MapperEndCallback] = None
  def registerMapperEndCallback(callback: MapperEndCallback): Unit = {
    mapperEndCallback = Some(callback)
  }

  def registerAppShuffleDeterminate(appShuffleId: Int, determinate: Boolean): Unit = {
    appShuffleDeterminateMap.put(appShuffleId, determinate)
  }

  @volatile private var cancelShuffleCallback: Option[BiConsumer[Integer, String]] = None
  def registerCancelShuffleCallback(callback: BiConsumer[Integer, String]): Unit = {
    cancelShuffleCallback = Some(callback)
  }

  @volatile private var broadcastGetReducerFileGroupResponseCallback
      : Option[java.util.function.BiFunction[Integer, GetReducerFileGroupResponse, Array[Byte]]] =
    None
  def registerBroadcastGetReducerFileGroupResponseCallback(call: java.util.function.BiFunction[
    Integer,
    GetReducerFileGroupResponse,
    Array[Byte]]): Unit = {
    broadcastGetReducerFileGroupResponseCallback = Some(call)
  }

  @volatile private var cachedBroadcastGetReducerFileGroupResponseCallback
      : Option[function.Function[Integer, Array[Byte]]] =
    None
  def registerCachedBroadcastGetReducerFileGroupResponseCallback(
      call: function.Function[Integer, Array[Byte]]): Unit = {
    cachedBroadcastGetReducerFileGroupResponseCallback = Some(call)
  }

  @volatile private var invalidatedBroadcastCallback: Option[Consumer[Integer]] =
    None
  def registerInvalidatedBroadcastCallback(call: Consumer[Integer]): Unit = {
    invalidatedBroadcastCallback = Some(call)
  }

  def invalidateLatestMaxLocsCache(shuffleId: Int): Unit = {
    registerShuffleResponseRpcCache.invalidate(shuffleId)
  }

  @volatile private var celebornSkewShuffleCheckCallback
      : Option[function.Function[Integer, Boolean]] = None
  def registerCelebornSkewShuffleCheckCallback(callback: function.Function[Integer, Boolean])
      : Unit = {
    celebornSkewShuffleCheckCallback = Some(callback)
  }

  @volatile private var shuffleMappingListener: ShuffleMappingListener = _
  def registerShuffleMappingListener(listener: ShuffleMappingListener): Unit = {
    shuffleMappingListener = listener
  }

  private[client] def hasShuffleMappingListener: Boolean = shuffleMappingListener != null

  private def reportIntegrityFailure(shuffleId: Int): Unit = {
    if (shuffleMappingListener != null && !conf.clientStageRerunEnabled) {
      reportShuffleMapping(shuffleId, "", shuffleId, FetchStatus.UNAVAILABLE)
    } else if (shuffleMappingListener != null) {
      val mapping = Option(celebornShuffleIdToAppShuffleIdMap.get(shuffleId))
        .flatMap(appShuffleId =>
          Option(shuffleIdMapping.get(appShuffleId)).map(appShuffleId.intValue() -> _))
        .orElse(shuffleIdMapping.asScala.iterator.find { case (_, shuffleIds) =>
          shuffleIds.synchronized {
            shuffleIds.valuesIterator.exists(_._1 == shuffleId)
          }
        })
      mapping.foreach { case (appShuffleId, shuffleIds) =>
        shuffleIds.synchronized {
          shuffleIds.valuesIterator.map(_._1).toList.distinct.foreach(id =>
            reportShuffleMapping(appShuffleId, "", id, FetchStatus.UNAVAILABLE))
        }
      }
    }
  }

  private def fetchStatus(shuffleId: Int): FetchStatus = {
    if (!commitManager.isStageEnd(shuffleId)) FetchStatus.PENDING
    else if (commitManager.isFinalCommitDataLost(shuffleId)) FetchStatus.SHUFFLE_DATA_LOST
    else FetchStatus.AVAILABLE
  }

  private def reportStageEnd(shuffleId: Int): Unit = {
    if (shuffleMappingListener == null) return
    if (!conf.clientStageRerunEnabled) {
      if (appShuffleDeterminateMap.containsKey(shuffleId) &&
        !failedIntegrityShuffles.containsKey(shuffleId)) {
        reportShuffleMapping(shuffleId, "", shuffleId, fetchStatus(shuffleId))
      }
    } else {
      for {
        appShuffleId <- Option(celebornShuffleIdToAppShuffleIdMap.get(shuffleId))
        shuffleIds <- Option(shuffleIdMapping.get(appShuffleId))
      } {
        shuffleIds.synchronized {
          if (integrityFailure(shuffleIds).isEmpty &&
            shuffleIds.valuesIterator.contains((shuffleId, true))) {
            reportShuffleMapping(appShuffleId, "", shuffleId, fetchStatus(shuffleId))
          }
        }
      }
    }
  }

  private[client] def reportReducerFileGroupResponse(
      shuffleId: Int,
      info: ShuffleCommittedInfo,
      sequence: Long,
      dataLost: Boolean): Unit = {
    if (shuffleMappingListener == null) return
    info.synchronized {
      if (sequence > info.lastAcceptedReducerResponseSequence &&
        (commitManager.committedPartitionInfo.get(shuffleId) eq info)) {
        info.lastAcceptedReducerResponseSequence = sequence
        if (info.reportedReducerDataLost != dataLost) {
          info.reportedReducerDataLost = dataLost
          val appId =
            if (conf.clientStageRerunEnabled) {
              Option(celebornShuffleIdToAppShuffleIdMap.get(shuffleId)).map(_.intValue())
            } else {
              if (appShuffleDeterminateMap.containsKey(shuffleId)) Some(shuffleId) else None
            }
          appId.foreach { id =>
            val status = if (dataLost) FetchStatus.SHUFFLE_DATA_LOST else FetchStatus.AVAILABLE
            reportShuffleMapping(id, "", shuffleId, status, fromReducerResponse = true)
          }
        }
      }
    }
  }

  private def reportShuffleMapping(
      appShuffleId: Int,
      appShuffleIdentifier: String,
      shuffleId: Int,
      status: FetchStatus,
      fromReducerResponse: Boolean = false): Unit = {
    val listener = shuffleMappingListener
    if (listener != null) {
      try {
        if (fromReducerResponse) {
          listener.onReducerFileGroupResponse(appShuffleId, shuffleId, status)
        } else {
          listener.onShuffleMapped(appShuffleId, appShuffleIdentifier, shuffleId, status)
        }
      } catch {
        case NonFatal(e) => logWarning(s"Failed to report shuffle mapping for $appShuffleId", e)
      }
    }
  }

  @volatile private var shuffleAssignmentListener: Option[ShuffleAssignmentListener] = None
  def registerShuffleAssignmentListener(listener: ShuffleAssignmentListener): Unit = {
    shuffleAssignmentListener = Some(listener)
  }

  @volatile private var shuffleCommitListener: Option[ShuffleCommitListener] = None
  def registerShuffleCommitListener(listener: ShuffleCommitListener): Unit = {
    shuffleCommitListener = Some(listener)
  }

  @volatile private var partitionReviveListener: Option[PartitionReviveListener] = None
  def registerPartitionReviveListener(listener: PartitionReviveListener): Unit = {
    partitionReviveListener = Some(listener)
  }

  def registerExcludedWorkersListener(listener: ExcludedWorkersListener): Unit = {
    workerStatusTracker.registerExcludedWorkersListener(listener)
  }

  // Initialize at the end of LifecycleManager construction.
  initialize()

  /**
   * A convenient method to stop [[RpcEndpoint]].
   */
  override def stop(): Unit = {
    heartbeater.stop()
    clientSource.foreach(_.stop())
    super.stop()
  }

  private def createSecret(): String = {
    val bits = 256
    val rnd = new SecureRandom()
    val secretBytes = new Array[Byte](bits / JByte.SIZE)
    rnd.nextBytes(secretBytes)
    JavaUtils.bytesToString(ByteBuffer.wrap(secretBytes))
  }

  def cancelAllActiveStages(reason: String): Unit = cancelShuffleCallback match {
    case Some(c) =>
      shuffleAllocatedWorkers
        .asScala
        .keys
        .filter(!commitManager.isStageEnd(_))
        .flatMap(shuffleId =>
          Option(celebornShuffleIdToAppShuffleIdMap.get(shuffleId)).map(_.intValue()))
        .toSet
        .foreach((shuffleId: Int) => c.accept(shuffleId, reason))
    case _ =>
  }

  def broadcastGetReducerFileGroupResponse(
      shuffleId: Int,
      response: GetReducerFileGroupResponse): Option[Array[Byte]] = {
    broadcastGetReducerFileGroupResponseCallback match {
      case Some(c) => Option(c.apply(shuffleId, response))
      case _ => None
    }
  }

  def cachedBroadcastGetReducerFileGroupResponse(shuffleId: Int): Option[Array[Byte]] = {
    cachedBroadcastGetReducerFileGroupResponseCallback match {
      case Some(c) => Option(c.apply(shuffleId))
      case _ => None
    }
  }

  private def invalidatedBroadcastGetReducerFileGroupResponse(shuffleId: Int): Unit = {
    invalidatedBroadcastCallback match {
      case Some(c) => c.accept(shuffleId)
      case _ =>
    }
  }

  def computeFallbackCounts(
      fallbackCounts: ConcurrentHashMap[String, java.lang.Long],
      fallbackPolicy: String): Unit = {
    fallbackCounts.compute(
      fallbackPolicy,
      new BiFunction[String, java.lang.Long, java.lang.Long] {
        override def apply(k: String, v: java.lang.Long): java.lang.Long = {
          if (v == null) 1L else v + 1L
        }
      })
  }

  def getShuffleIdMapping = shuffleIdMapping
}
