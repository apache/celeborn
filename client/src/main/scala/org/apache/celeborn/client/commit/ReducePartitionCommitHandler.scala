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

package org.apache.celeborn.client.commit

import java.nio.ByteBuffer
import java.util
import java.util.concurrent.{Callable, ConcurrentHashMap, ScheduledExecutorService, ThreadPoolExecutor, TimeUnit}
import java.util.function

import scala.collection.JavaConverters._
import scala.collection.mutable

import com.google.common.annotations.VisibleForTesting
import com.google.common.base.Preconditions.checkState
import com.google.common.cache.{Cache, CacheBuilder}
import com.google.common.collect.Sets

import org.apache.celeborn.client.{CelebornClientSource, ClientUtils, LifecycleManager, ShuffleCommittedInfo, WorkerStatusTracker}
import org.apache.celeborn.client.CommitManager.CommittedPartitionInfo
import org.apache.celeborn.client.LifecycleManager.{ShuffleAllocatedWorkers, ShuffleFailedWorkers}
import org.apache.celeborn.common.{CelebornConf, CommitMetadata}
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.meta.ShufflePartitionLocationInfo
import org.apache.celeborn.common.network.protocol.SerdeVersion
import org.apache.celeborn.common.protocol.{PartitionLocation, PartitionType, PbGetStageEndResponse}
import org.apache.celeborn.common.protocol.message.ControlMessages
import org.apache.celeborn.common.protocol.message.ControlMessages.GetReducerFileGroupResponse
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.rpc.RpcCallContext
import org.apache.celeborn.common.rpc.netty.{LocalNettyRpcCallContext, RemoteNettyRpcCallContext}
import org.apache.celeborn.common.util.JavaUtils
import org.apache.celeborn.common.write.LocationPushFailedBatches

/**
 * This commit handler is for ReducePartition ShuffleType, which means that a Reduce Partition contains all data
 * produced by all upstream MapTasks, and data in a Reduce Partition would only be consumed by one ReduceTask. If the
 * ReduceTask has multiple inputs, each will be a ReducePartition
 *
 * @see [[org.apache.celeborn.common.protocol.PartitionType.REDUCE]]
 */
class ReducePartitionCommitHandler(
    appUniqueId: String,
    conf: CelebornConf,
    shuffleAllocatedWorkers: ShuffleAllocatedWorkers,
    committedPartitionInfo: CommittedPartitionInfo,
    workerStatusTracker: WorkerStatusTracker,
    sharedRpcPool: ThreadPoolExecutor,
    commitRetryScheduler: ScheduledExecutorService,
    lifecycleManager: LifecycleManager)
  extends CommitHandler(
    appUniqueId,
    conf,
    committedPartitionInfo,
    workerStatusTracker,
    sharedRpcPool,
    commitRetryScheduler)
  with Logging {

  override protected def onCommitFilesFailure(): Unit =
    lifecycleManager.incClientCounter(CelebornClientSource.COMMIT_FILES_FAILURE_COUNT)

  class MultiSerdeVersionRpcContext(val ctx: RpcCallContext, val serdeVersion: SerdeVersion) {}

  private val getReducerFileGroupRequest =
    JavaUtils.newConcurrentHashMap[Int, util.Set[MultiSerdeVersionRpcContext]]()
  private[celeborn] val dataLostShuffleSet = ConcurrentHashMap.newKeySet[Int]()
  private val stageEndShuffleSet = ConcurrentHashMap.newKeySet[Int]()
  private val inProcessStageEndShuffleSet = ConcurrentHashMap.newKeySet[Int]()
  private val shuffleMapperAttempts = JavaUtils.newConcurrentHashMap[Int, Array[Int]]()
  // TODO: Move this to native Int -> Int Map
  private val shuffleToCompletedMappers = JavaUtils.newConcurrentHashMap[Int, Int]()
  private val shuffleIdLocks = JavaUtils.newConcurrentHashMap[Int, Object]()

  private val stageEndTimeout = conf.clientPushStageEndTimeout
  private val mockShuffleLost = conf.testMockShuffleLost
  private val mockShuffleLostShuffle = conf.testMockShuffleLostShuffle.toSet

  private val rpcCacheSize = conf.clientRpcCacheSize
  private val rpcCacheConcurrencyLevel = conf.clientRpcCacheConcurrencyLevel
  private val rpcCacheExpireTime = conf.clientRpcCacheExpireTime

  private val shuffleIntegrityCheckEnabled = conf.clientShuffleIntegrityCheckEnabled
  // partitionId-shuffleId -> number of mappers that have written to this reducer (partition + shuffle)
  private val commitMetadataForReducer =
    JavaUtils.newConcurrentHashMap[Integer, Array[CommitMetadata]]
  private val skewPartitionCompletenessValidator =
    JavaUtils.newConcurrentHashMap[Int, PartitionCompletenessValidator]()

  private val getReducerFileGroupResponseBroadcastEnabled = conf.getReducerFileGroupBroadcastEnabled
  private val getReducerFileGroupResponseBroadcastMiniSize =
    conf.getReducerFileGroupBroadcastMiniSize

  // noinspection UnstableApiUsage
  private val getReducerFileGroupRpcCache: Cache[Int, ByteBuffer] = CacheBuilder.newBuilder()
    .concurrencyLevel(rpcCacheConcurrencyLevel)
    .expireAfterAccess(rpcCacheExpireTime, TimeUnit.MILLISECONDS)
    .maximumSize(rpcCacheSize)
    .build().asInstanceOf[Cache[Int, ByteBuffer]]

  private val newShuffleId2PushFailedBatchMapFunc
      : function.Function[Int, util.HashMap[String, LocationPushFailedBatches]] =
    new util.function.Function[Int, util.HashMap[String, LocationPushFailedBatches]]() {
      override def apply(s: Int): util.HashMap[String, LocationPushFailedBatches] = {
        new util.HashMap[String, LocationPushFailedBatches]()
      }
    }

  private val uniqueId2PushFailedBatchMapFunc
      : function.Function[String, LocationPushFailedBatches] =
    new util.function.Function[String, LocationPushFailedBatches]() {
      override def apply(s: String): LocationPushFailedBatches = {
        new LocationPushFailedBatches()
      }
    }

  private val shuffleIdLocksRegisterFunc = new util.function.Function[Int, Object] {
    override def apply(key: Int): Object = new Object()
  }

  override def getPartitionType(): PartitionType = {
    PartitionType.REDUCE
  }

  override def isStageEnd(shuffleId: Int): Boolean = {
    stageEndShuffleSet.contains(shuffleId)
  }

  override def isStageEndOrInProcess(shuffleId: Int): Boolean = {
    inProcessStageEndShuffleSet.contains(shuffleId) ||
    stageEndShuffleSet.contains(shuffleId)
  }

  override private[client] def isFinalCommitDataLost(shuffleId: Int): Boolean =
    dataLostShuffleSet.contains(shuffleId)

  override def isStageDataLost(shuffleId: Int): Boolean = {
    if (mockShuffleLost) {
      mockShuffleLostShuffle.contains(shuffleId)
    } else {
      isFinalCommitDataLost(shuffleId) || isStageDataLostInUnknownWorker(shuffleId)
    }
  }

  override def markStageDataLost(shuffleId: Int): Unit = {
    if (dataLostShuffleSet.add(shuffleId) && lifecycleManager != null) {
      lifecycleManager.incClientCounter(CelebornClientSource.SHUFFLE_DATA_LOST_COUNT)
    }
  }

  private def isStageDataLostInUnknownWorker(shuffleId: Int): Boolean = {
    if (conf.clientShuffleDataLostOnUnknownWorkerEnabled && !conf.clientPushReplicateEnabled) {
      val allocatedWorkers = shuffleAllocatedWorkers.get(shuffleId)
      if (allocatedWorkers != null) {
        return workerStatusTracker.excludedWorkers.asScala.exists {
          case (workerId, (status, _)) =>
            status == StatusCode.WORKER_UNKNOWN &&
              allocatedWorkers.containsKey(workerId.toUniqueId)
        }
      }
    }
    false
  }

  override def isPartitionInProcess(shuffleId: Int, partitionId: Int): Boolean = {
    isStageEndOrInProcess(shuffleId)
  }

  override def setStageEnd(shuffleId: Int): Unit = {
    getReducerFileGroupRequest synchronized {
      stageEndShuffleSet.add(shuffleId)
    }

    val requests = getReducerFileGroupRequest.remove(shuffleId)
    // Set empty HashSet during register shuffle.
    // In case of stage with no shuffle data, register shuffle will not be called,
    // so here we still need to check null.
    if (requests != null && !requests.isEmpty) {
      requests.asScala.foreach(replyGetReducerFileGroup(_, shuffleId))
    }
  }

  override def removeExpiredShuffle(shuffleId: Int): Unit = {
    dataLostShuffleSet.remove(shuffleId)
    stageEndShuffleSet.remove(shuffleId)
    inProcessStageEndShuffleSet.remove(shuffleId)
    shuffleMapperAttempts.remove(shuffleId)
    shuffleToCompletedMappers.remove(shuffleId)
    shuffleIdLocks.remove(shuffleId)
    commitMetadataForReducer.remove(shuffleId)
    skewPartitionCompletenessValidator.remove(shuffleId)
    getReducerFileGroupRpcCache.invalidate(shuffleId)
    super.removeExpiredShuffle(shuffleId)
  }

  override def tryFinalCommit(
      shuffleId: Int,
      recordWorkerFailure: ShuffleFailedWorkers => Unit): Boolean = {
    // Claim the shuffle before checking completion so a racing commit cannot finish
    // and clear its in-process marker between the check and the claim.
    if (!inProcessStageEndShuffleSet.add(shuffleId)) {
      logWarning(s"[handleStageEnd] Shuffle $shuffleId is in process!")
      return false
    }

    try {
      if (isStageEnd(shuffleId)) {
        logInfo(s"[handleStageEnd] Shuffle $shuffleId already ended!")
        return false
      }

      // ask allLocations workers holding partitions to commit files
      val allocatedWorkers = shuffleAllocatedWorkers.get(shuffleId)
      val shuffleCommittedInfo = committedPartitionInfo.get(shuffleId)
      val (dataLost, commitResult, commitFilesTimeMs) =
        handleFinalCommitFiles(shuffleId, allocatedWorkers, shuffleCommittedInfo)
      recordWorkerFailure(commitResult.commitFilesFailedWorkers)
      if (!dataLost) {
        logInfo(s"Succeed to handle stageEnd for $shuffleId.")
      } else {
        logError(s"Failed to handle stageEnd for $shuffleId, lost file!")
        if (dataLostShuffleSet.add(shuffleId) && lifecycleManager != null) {
          lifecycleManager.incClientCounter(CelebornClientSource.SHUFFLE_DATA_LOST_COUNT)
        }
      }

      // setStageEnd marks the shuffle complete before replying to waiting reducers.
      // Finalize both the commit and fetch status even if a reply throws.
      try {
        setStageEnd(shuffleId)
      } finally {
        lifecycleManager.onShuffleCommitted(
          shuffleId,
          commitFilesTimeMs,
          shuffleCommittedInfo,
          commitResult.primaryPartitionLocationMap.values(),
          dataLost)
      }
      true
    } finally {
      // Clear the in-process marker even if the commit threw, so stage-end can be retried
      // instead of parking every GetReducerFileGroup until the RPC timeout.
      inProcessStageEndShuffleSet.remove(shuffleId)
    }
  }

  private def handleFinalCommitFiles(
      shuffleId: Int,
      allocatedWorkers: util.Map[String, ShufflePartitionLocationInfo],
      shuffleCommittedInfo: ShuffleCommittedInfo): (Boolean, CommitResult, Long) = {
    // commit files
    val commitFilesStart = System.nanoTime()
    val parallelCommitResult = parallelCommitFiles(shuffleId, allocatedWorkers, None)
    val commitFilesTimeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - commitFilesStart)

    // check all inflight request complete
    waitInflightRequestComplete(shuffleCommittedInfo)

    // check data lost
    val dataLost = checkDataLost(
      shuffleId,
      shuffleCommittedInfo.failedPrimaryPartitionIds,
      shuffleCommittedInfo.failedReplicaPartitionIds)

    // collect result
    if (!dataLost) {
      collectResultAndReleaseHdfsReplicas(
        shuffleId,
        shuffleCommittedInfo,
        getPartitionUniqueIds(shuffleCommittedInfo.committedPrimaryIds),
        getPartitionUniqueIds(shuffleCommittedInfo.committedReplicaIds),
        parallelCommitResult,
        allocatedWorkers,
        lifecycleManager.releaseReplicaSlotsAsync(shuffleId, _))
    }

    (dataLost, parallelCommitResult, commitFilesTimeMs)
  }

  override def getUnhandledPartitionLocations(
      shuffleId: Int,
      shuffleCommittedInfo: ShuffleCommittedInfo): mutable.Set[PartitionLocation] = {
    shuffleCommittedInfo.unhandledPartitionLocations.asScala.filterNot { partitionLocation =>
      shuffleCommittedInfo.handledPartitionLocations.contains(partitionLocation)
    }
  }

  private def waitInflightRequestComplete(shuffleCommittedInfo: ShuffleCommittedInfo): Unit = {
    while (shuffleCommittedInfo.allInFlightCommitRequestNum.get() > 0) {
      Thread.sleep(1000)
    }
  }

  private def getPartitionUniqueIds(ids: ConcurrentHashMap[Int, util.List[String]])
      : util.Iterator[String] = {
    ids.asScala.flatMap(_._2.asScala).toIterator.asJava
  }

  /**
   * For reduce partition shuffle type If shuffle registered and corresponding map finished, reply true.
   * For map partition shuffle type always return false
   * reduce partition type
   *
   * @param shuffleId
   * @param mapId
   * @return
   */
  override def isMapperEnded(shuffleId: Int, mapId: Int): Boolean = {
    shuffleMapperAttempts.containsKey(shuffleId) && shuffleMapperAttempts.get(shuffleId)(
      mapId) != -1
  }

  override def getMapperAttempts(shuffleId: Int): Array[Int] = {
    shuffleMapperAttempts.get(shuffleId)
  }

  @VisibleForTesting
  private[commit] def getReducerCommitMetadata(shuffleId: Int): Array[CommitMetadata] = {
    commitMetadataForReducer.get(shuffleId)
  }

  override def areAllMapperAttemptsFinished(shuffleId: Int): Boolean = {
    val attempts = shuffleMapperAttempts.get(shuffleId)
    if (null != attempts) {
      attempts.length == shuffleToCompletedMappers.get(shuffleId)
    } else {
      false
    }
  }

  private val valueIncrementFunction = new function.BiFunction[Int, Int, Int]() {
    override def apply(key: Int, value: Int): Int = {
      value + 1
    }
  }

  override def finishMapperAttempt(
      shuffleId: Int,
      mapId: Int,
      attemptId: Int,
      numMappers: Int,
      partitionId: Int,
      pushFailedBatches: util.Map[String, LocationPushFailedBatches],
      recordWorkerFailure: ShuffleFailedWorkers => Unit,
      numPartitions: Int,
      crc32PerPartition: Array[Int],
      bytesWrittenPerPartition: Array[Long]): (Boolean, Boolean) = {
    val shuffleLock = shuffleIdLocks.computeIfAbsent(shuffleId, shuffleIdLocksRegisterFunc)
    val (mapperAttemptFinishedSuccess, allMapperFinished) = shuffleLock.synchronized {
      if (getMapperAttempts(shuffleId) == null) {
        logDebug(s"[handleMapperEnd] $shuffleId not registered, create one.")
        initMapperAttempts(shuffleId, numMappers, numPartitions)
      }

      val attempts = shuffleMapperAttempts.get(shuffleId)
      if (attempts(mapId) < 0) {
        // Aggregate metadata under the shuffle lock before publishing mapper completion.
        // Otherwise another MapperEnd can finish the stage or acknowledge a duplicate
        // while this mapper's integrity metadata is still incomplete.
        if (shuffleIntegrityCheckEnabled) {
          val commitMetadataArray = commitMetadataForReducer.get(shuffleId)
          checkState(
            commitMetadataArray != null,
            "commitMetadataArray can only be null if shuffleId %s is not registered!",
            shuffleId)
          for (i <- 0 until numPartitions) {
            if (bytesWrittenPerPartition(i) != 0) {
              commitMetadataArray(i).addCommitData(
                crc32PerPartition(i),
                bytesWrittenPerPartition(i))
            }
          }
        }
        attempts(mapId) = attemptId
        // increment completed mappers
        val completedMappers =
          shuffleToCompletedMappers.compute(shuffleId, valueIncrementFunction)

        if (null != pushFailedBatches && !pushFailedBatches.isEmpty) {
          val pushFailedBatchesMap = shufflePushFailedBatches.computeIfAbsent(
            shuffleId,
            newShuffleId2PushFailedBatchMapFunc)
          for ((partitionUniqId, locationPushFailedBatches) <- pushFailedBatches.asScala) {
            val partitionPushFailedBatches = pushFailedBatchesMap.computeIfAbsent(
              partitionUniqId,
              uniqueId2PushFailedBatchMapFunc)
            partitionPushFailedBatches.merge(locationPushFailedBatches)
          }
        }
        // Mapper with this attemptId finished, also check all other mapper finished or not.
        (true, completedMappers == attempts.length)
      } else {
        // Mapper with another attemptId finished, skip this request
        (false, false)
      }
    }
    if (!mapperAttemptFinishedSuccess) {
      val another = shuffleMapperAttempts.get(shuffleId)(mapId)
      logInfo(
        s"Skip mapper $mapId (attempt $attemptId) for shuffle $shuffleId, another attempt $another already completed")
    }
    (mapperAttemptFinishedSuccess, allMapperFinished)
  }

  override def registerShuffle(
      shuffleId: Int,
      numMappers: Int,
      isSegmentGranularityVisible: Boolean,
      numPartitions: Int): Unit = {
    super.registerShuffle(shuffleId, numMappers, isSegmentGranularityVisible, numPartitions)
    getReducerFileGroupRequest.put(shuffleId, new util.HashSet[MultiSerdeVersionRpcContext]())
    initMapperAttempts(shuffleId, numMappers, numPartitions)
  }

  override def finishPartition(
      shuffleId: Int,
      partitionId: Int,
      startMapIndex: Int,
      endMapIndex: Int,
      actualCommitMetadata: CommitMetadata): (Boolean, String) = {
    logDebug(s"finish Partition call: shuffleId: $shuffleId, " +
      s"partitionId: $partitionId, " +
      s"startMapIndex: $startMapIndex " +
      s"endMapIndex: $endMapIndex, " +
      s"actualCommitMetadata: $actualCommitMetadata")
    val map = commitMetadataForReducer.get(shuffleId)
    checkState(
      map != null,
      "CommitMetadata map cannot be null for a registered shuffleId: %d",
      shuffleId)
    val expectedCommitMetadata = map(partitionId)
    if (endMapIndex == Integer.MAX_VALUE) {
      // complete partition available
      val bool = CommitMetadata.checkCommitMetadata(actualCommitMetadata, expectedCommitMetadata)
      var message = ""
      if (!bool) {
        message =
          s"CommitMetadata mismatch for shuffleId: $shuffleId partitionId: $partitionId expected: $expectedCommitMetadata actual: $actualCommitMetadata"
      } else {
        logInfo(
          s"CommitMetadata matched for shuffleID : $shuffleId, partitionId: $partitionId expected: $expectedCommitMetadata actual: $actualCommitMetadata")
      }
      return (bool, message)
    }

    val splitSkewPartitionWithoutMapRange =
      ClientUtils.readSkewPartitionWithoutMapRange(conf, startMapIndex, endMapIndex)

    val validator = skewPartitionCompletenessValidator.computeIfAbsent(
      shuffleId,
      new java.util.function.Function[Int, PartitionCompletenessValidator] {
        override def apply(key: Int): PartitionCompletenessValidator =
          new PartitionCompletenessValidator()
      })
    validator.validateSubPartition(
      partitionId,
      startMapIndex,
      endMapIndex,
      actualCommitMetadata,
      expectedCommitMetadata,
      shuffleMapperAttempts.get(shuffleId).length,
      splitSkewPartitionWithoutMapRange)
  }

  private def initMapperAttempts(shuffleId: Int, numMappers: Int, numPartitions: Int): Unit = {
    val shuffleLock = shuffleIdLocks.computeIfAbsent(shuffleId, shuffleIdLocksRegisterFunc)
    shuffleLock.synchronized {
      if (!shuffleMapperAttempts.containsKey(shuffleId)) {
        val attempts = new Array[Int](numMappers)
        util.Arrays.fill(attempts, -1)
        shuffleMapperAttempts.put(shuffleId, attempts)
        shuffleToCompletedMappers.put(shuffleId, 0)
      }
      if (shuffleIntegrityCheckEnabled) {
        commitMetadataForReducer.put(shuffleId, Array.fill(numPartitions)(new CommitMetadata()))
      }
    }
  }

  private def replyGetReducerFileGroup(
      context: MultiSerdeVersionRpcContext,
      shuffleId: Int): Unit = {
    replyGetReducerFileGroup(context.ctx, shuffleId, context.serdeVersion)
  }

  private def replyGetReducerFileGroup(
      context: RpcCallContext,
      shuffleId: Int,
      serdeVersion: SerdeVersion): Unit = {
    val info =
      if (lifecycleManager.hasShuffleMappingListener) committedPartitionInfo.get(shuffleId)
      else null
    if (info == null) {
      sendReducerFileGroupResponse(context, shuffleId, serdeVersion, isStageDataLost(shuffleId))
    } else {
      val (sequence, dataLost) = info.synchronized {
        val dataLost = isStageDataLost(shuffleId)
        info.reducerResponseSequence += 1
        (info.reducerResponseSequence, dataLost)
      }
      sendReducerFileGroupResponse(context, shuffleId, serdeVersion, dataLost)
      lifecycleManager.reportReducerFileGroupResponse(shuffleId, info, sequence, dataLost)
    }
  }

  private def sendReducerFileGroupResponse(
      context: RpcCallContext,
      shuffleId: Int,
      serdeVersion: SerdeVersion,
      dataLost: Boolean): Unit = {
    if (dataLost) {
      context.reply(
        GetReducerFileGroupResponse(
          StatusCode.SHUFFLE_DATA_LOST,
          JavaUtils.newConcurrentHashMap(),
          Array.empty,
          new util.HashSet[Integer]()))
    } else {
      // LocalNettyRpcCallContext is for the UTs
      if (context.isInstanceOf[LocalNettyRpcCallContext]) {
        var response = GetReducerFileGroupResponse(
          StatusCode.SUCCESS,
          reducerFileGroupsMap.getOrDefault(shuffleId, JavaUtils.newConcurrentHashMap()),
          getMapperAttempts(shuffleId),
          serdeVersion = serdeVersion)

        // only check whether broadcast enabled for the UTs
        if (getReducerFileGroupResponseBroadcastEnabled) {
          response = broadcastGetReducerFileGroup(shuffleId, response)
        }

        context.reply(response)
      } else {
        val nettyEnv = context.asInstanceOf[RemoteNettyRpcCallContext].nettyEnv
        val cachedMsg = getReducerFileGroupRpcCache.get(
          shuffleId,
          new Callable[ByteBuffer]() {
            override def call(): ByteBuffer = {
              // Reuse a live broadcast before building anything
              reusableBroadcast(shuffleId) match {
                case Some(broadcastBytes) =>
                  logInfo(s"Shuffle $shuffleId reuses the live GetReducerFileGroupResponse" +
                    s" broadcast of ${broadcastBytes.length} bytes.")
                  return nettyEnv.serialize(GetReducerFileGroupResponse(
                    StatusCode.SUCCESS,
                    broadcast = broadcastBytes,
                    serdeVersion = serdeVersion))
                case None =>
              }

              val returnedMsg = GetReducerFileGroupResponse(
                StatusCode.SUCCESS,
                reducerFileGroupsMap.getOrDefault(shuffleId, JavaUtils.newConcurrentHashMap()),
                getMapperAttempts(shuffleId),
                pushFailedBatches =
                  shufflePushFailedBatches.getOrDefault(
                    shuffleId,
                    new util.HashMap[String, LocationPushFailedBatches]()),
                serdeVersion = serdeVersion)

              // Size the payload that is sent, not a throwaway serialization of the response.
              val transportMsg = ControlMessages.toTransportMessage(returnedMsg)
              val responseSize = transportMsg.getPayload.length
              logInfo(s"Shuffle $shuffleId GetReducerFileGroupResponse size $responseSize")

              if (getReducerFileGroupResponseBroadcastEnabled &&
                responseSize >= getReducerFileGroupResponseBroadcastMiniSize) {
                val broadcastMsg = broadcastGetReducerFileGroup(shuffleId, returnedMsg)
                if (broadcastMsg ne returnedMsg) {
                  val serializedBroadcastMsg = nettyEnv.serialize(broadcastMsg)
                  logInfo(s"Shuffle $shuffleId GetReducerFileGroupResponse size" +
                    s" $responseSize reached the broadcast threshold" +
                    s" $getReducerFileGroupResponseBroadcastMiniSize," +
                    s" the broadcast response size is ${serializedBroadcastMsg.capacity()}.")
                  serializedBroadcastMsg
                } else {
                  nettyEnv.serialize(transportMsg)
                }
              } else {
                nettyEnv.serialize(transportMsg)
              }
            }
          })
        context.asInstanceOf[RemoteNettyRpcCallContext].callback.onSuccess(cachedMsg)
      }
    }
  }

  private def reusableBroadcast(shuffleId: Int): Option[Array[Byte]] = {
    if (getReducerFileGroupResponseBroadcastEnabled) {
      lifecycleManager.cachedBroadcastGetReducerFileGroupResponse(shuffleId).filter(_.nonEmpty)
    } else {
      None
    }
  }

  private def broadcastGetReducerFileGroup(
      shuffleId: Int,
      response: GetReducerFileGroupResponse): GetReducerFileGroupResponse = {
    lifecycleManager.broadcastGetReducerFileGroupResponse(shuffleId, response) match {
      case Some(broadcastBytes) if broadcastBytes.nonEmpty =>
        GetReducerFileGroupResponse(
          response.status,
          broadcast = broadcastBytes,
          serdeVersion = response.serdeVersion)
      case _ => response
    }
  }

  override def handleGetReducerFileGroup(
      context: RpcCallContext,
      shuffleId: Int,
      serdeVersion: SerdeVersion): Unit = {
    // Quick return for ended stage, avoid occupy sync lock.
    if (isStageEnd(shuffleId)) {
      replyGetReducerFileGroup(context, shuffleId, serdeVersion)
    } else {
      getReducerFileGroupRequest.synchronized {
        // If setStageEnd() called after isStageEnd and before got lock, should reply here.
        if (isStageEnd(shuffleId)) {
          replyGetReducerFileGroup(context, shuffleId, serdeVersion)
        } else {
          getReducerFileGroupRequest.get(shuffleId).add(new MultiSerdeVersionRpcContext(
            context,
            serdeVersion))
        }
      }
    }
  }

  override def handleGetStageEnd(context: RpcCallContext, shuffleId: Int): Unit = {
    context.reply(PbGetStageEndResponse.newBuilder().setStageEnd(isStageEnd(shuffleId)).build())
  }

  override def waitStageEnd(shuffleId: Int): (Boolean, Long) = {
    var timeout = stageEndTimeout
    val delta = 100
    while (!isStageEnd(shuffleId) && timeout > 0) {
      Thread.sleep(delta)
      timeout = timeout - delta
    }

    (timeout <= 0, stageEndTimeout - timeout)
  }
}
