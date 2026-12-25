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

import java.util.{ArrayDeque, ArrayList => jArrayList, HashMap => jHashMap, List => jList}
import java.util.concurrent.ConcurrentHashMap

import scala.collection.JavaConverters._

import org.roaringbitmap.RoaringBitmap

import org.apache.celeborn.common.protocol.StorageInfo
import org.apache.celeborn.common.protocol.message.ControlMessages.CommitFilesResponse
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.rpc.RpcCallContext
import org.apache.celeborn.common.util.JavaUtils
import org.apache.celeborn.service.deploy.worker.WriterCommitResult.{Committed, Empty, Failed}

class CommitInfo {
  var status: Int = CommitInfo.COMMIT_NOTSTARTED
  // Populated only when the original request finishes; read under this CommitInfo's lock.
  var response: CommitFilesResponse = _
  // Accessed under this CommitInfo's lock and cleared when the original request finishes.
  private[worker] var progress: CommitFilesProgress = _
  // Waiters replaced by a newer retry for the same epoch; guarded by this CommitInfo's lock.
  private[worker] val replacedWaiters = new ArrayDeque[RpcCallContext]()

  // All methods below must be called under this CommitInfo's monitor.
  private[worker] def registerWaiter(
      epochWaitTimeMap: ConcurrentHashMap[Long, (Long, RpcCallContext)],
      epoch: Long,
      context: RpcCallContext,
      startTime: Long): Unit = {
    val previous = epochWaitTimeMap.putIfAbsent(epoch, (startTime, context))
    if (previous != null) {
      // Drop a previous retry of this context so it cannot be replied twice.
      removeReplacedWaiter(context)
      if (previous._2 ne context) {
        replacedWaiters.add(previous._2)
        // Keep the earliest deadline while replacing the waiter observed by the checker.
        epochWaitTimeMap.put(epoch, (previous._1, context))
      }
    }
  }

  private def removeReplacedWaiter(context: RpcCallContext): Unit = {
    val iterator = replacedWaiters.iterator()
    while (iterator.hasNext) {
      if (iterator.next() eq context) {
        iterator.remove()
      }
    }
  }

  private[worker] def drainWaiters(current: RpcCallContext): jList[RpcCallContext] = {
    val waiters = new jArrayList[RpcCallContext]()
    waiters.add(current)
    waiters.addAll(replacedWaiters)
    replacedWaiters.clear()
    waiters
  }
}

object CommitInfo {
  val COMMIT_NOTSTARTED: Int = 0
  val COMMIT_INPROCESS: Int = 1
  val COMMIT_FINISHED: Int = 2
}

private[worker] case class CommittedPartition(
    storageInfo: StorageInfo,
    mapIdBitMap: RoaringBitmap,
    bytes: Long)

sealed private[worker] trait WriterCommitResult
private[worker] object WriterCommitResult {
  final case class Committed(partition: CommittedPartition) extends WriterCommitResult
  case object Empty extends WriterCommitResult
  case object Failed extends WriterCommitResult
}

private[worker] class CommitFilesProgress(
    val requestedPrimaryIds: jList[String],
    val requestedReplicaIds: jList[String],
    minPartitionSizeToEstimate: Long) {
  val committedPrimaryPartitions = JavaUtils.newConcurrentHashMap[String, CommittedPartition]()
  val committedReplicaPartitions = JavaUtils.newConcurrentHashMap[String, CommittedPartition]()
  val emptyFilePrimaryIds = ConcurrentHashMap.newKeySet[String]()
  val emptyFileReplicaIds = ConcurrentHashMap.newKeySet[String]()
  val failedPrimaryIds = ConcurrentHashMap.newKeySet[String]()
  val failedReplicaIds = ConcurrentHashMap.newKeySet[String]()

  def recordResult(
      partitionId: String,
      result: WriterCommitResult,
      isPrimary: Boolean): Unit = result match {
    case Committed(partition) =>
      val committedPartitions =
        if (isPrimary) committedPrimaryPartitions else committedReplicaPartitions
      committedPartitions.put(partitionId, partition)
    case Empty =>
      val emptyFileIds = if (isPrimary) emptyFilePrimaryIds else emptyFileReplicaIds
      emptyFileIds.add(partitionId)
    case Failed =>
      val failedIds = if (isPrimary) failedPrimaryIds else failedReplicaIds
      failedIds.add(partitionId)
  }

  def buildResponse(failureStatus: StatusCode): CommitFilesResponse = {
    // A running commit can still finish after cancellation. Snapshot complete records once,
    // so IDs, metadata and size estimates always describe the same committed partitions.
    val committedPrimaries = committedPrimaryPartitions.asScala.toMap
    val committedReplicas = committedReplicaPartitions.asScala.toMap
    val emptyPrimaries = emptyFilePrimaryIds.asScala.toSet
    val emptyReplicas = emptyFileReplicaIds.asScala.toSet
    val failedPrimaries = requestedPrimaryIds.asScala.filterNot { id =>
      committedPrimaries.contains(id) || emptyPrimaries.contains(id)
    }.asJava
    val failedReplicas = requestedReplicaIds.asScala.filterNot { id =>
      committedReplicas.contains(id) || emptyReplicas.contains(id)
    }.asJava

    val status =
      if (failedPrimaries.isEmpty && failedReplicas.isEmpty) {
        StatusCode.SUCCESS
      } else {
        failureStatus
      }
    val committedPartitions = committedPrimaries.toVector ++ committedReplicas.toVector
    val partitionSizes = committedPartitions.map(_._2.bytes).filter(_ >= minPartitionSizeToEstimate)
    val mapIdBitMaps = committedPartitions.flatMap { case (id, partition) =>
      Option(partition.mapIdBitMap).map(id -> _)
    }.toMap
    CommitFilesResponse(
      status,
      new jArrayList[String](committedPrimaries.keySet.asJava),
      new jArrayList[String](committedReplicas.keySet.asJava),
      failedPrimaries,
      failedReplicas,
      new jHashMap[String, StorageInfo](committedPrimaries.map { case (id, p) =>
        id -> p.storageInfo
      }.asJava),
      new jHashMap[String, StorageInfo](committedReplicas.map { case (id, p) =>
        id -> p.storageInfo
      }.asJava),
      new jHashMap[String, RoaringBitmap](mapIdBitMaps.asJava),
      partitionSizes.sum,
      partitionSizes.size)
  }
}
