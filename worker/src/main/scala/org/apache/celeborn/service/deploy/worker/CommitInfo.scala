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

import java.util.{ArrayList => jArrayList, HashMap => jHashMap, List => jList}
import java.util.concurrent.ConcurrentHashMap

import scala.collection.JavaConverters._

import org.roaringbitmap.RoaringBitmap

import org.apache.celeborn.common.protocol.StorageInfo
import org.apache.celeborn.common.protocol.message.ControlMessages.CommitFilesResponse
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.util.JavaUtils
import org.apache.celeborn.service.deploy.worker.WriterCommitResult.{Committed, Empty, Failed}

class CommitInfo {
  var status: Int = CommitInfo.COMMIT_NOTSTARTED
  // Populated only when the original request finishes; read under this CommitInfo's lock.
  var response: CommitFilesResponse = _
  // Accessed under this CommitInfo's lock and cleared when the original request finishes.
  private[worker] var progress: CommitFilesProgress = _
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
    val failedPrimaries =
      if (failureStatus == StatusCode.COMMIT_FILE_EXCEPTION) {
        requestedPrimaryIds.asScala.filterNot { id =>
          committedPrimaries.contains(id) || emptyFilePrimaryIds.contains(id)
        }.asJava
      } else {
        new jArrayList[String](failedPrimaryIds)
      }
    val failedReplicas =
      if (failureStatus == StatusCode.COMMIT_FILE_EXCEPTION) {
        requestedReplicaIds.asScala.filterNot { id =>
          committedReplicas.contains(id) || emptyFileReplicaIds.contains(id)
        }.asJava
      } else {
        new jArrayList[String](failedReplicaIds)
      }
    // Keep COMMIT_FILE_EXCEPTION for timeout failures to preserve client worker exclusion.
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
