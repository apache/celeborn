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

import java.util.{ArrayList => jArrayList, HashMap => jHashMap, HashSet => jHashSet, List => jList}
import java.util.concurrent.{ConcurrentHashMap, LinkedBlockingQueue}

import scala.collection.JavaConverters._

import org.roaringbitmap.RoaringBitmap

import org.apache.celeborn.common.protocol.StorageInfo
import org.apache.celeborn.common.protocol.message.ControlMessages.CommitFilesResponse
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.util.JavaUtils

class CommitInfo(
    val requestedPrimaryIds: jList[String],
    val requestedReplicaIds: jList[String]) {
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

private[worker] class CommitFilesProgress {
  val committedPrimaryIds = ConcurrentHashMap.newKeySet[String]()
  val committedReplicaIds = ConcurrentHashMap.newKeySet[String]()
  val emptyFilePrimaryIds = ConcurrentHashMap.newKeySet[String]()
  val emptyFileReplicaIds = ConcurrentHashMap.newKeySet[String]()
  val failedPrimaryIds = ConcurrentHashMap.newKeySet[String]()
  val failedReplicaIds = ConcurrentHashMap.newKeySet[String]()
  val committedPrimaryStorageInfos = JavaUtils.newConcurrentHashMap[String, StorageInfo]()
  val committedReplicaStorageInfos = JavaUtils.newConcurrentHashMap[String, StorageInfo]()
  val committedMapIdBitMap = JavaUtils.newConcurrentHashMap[String, RoaringBitmap]()
  val partitionSizeList = new LinkedBlockingQueue[Long]()

  def buildResponse(
      primaryIds: jList[String],
      replicaIds: jList[String],
      failureStatus: StatusCode): CommitFilesResponse = {
    // Cancellation does not interrupt running CompletableFutures. Derive failed IDs from the
    // same committed snapshots returned below, so an in-flight partition cannot go unreported.
    val committedPrimaries = new jHashSet[String](committedPrimaryIds)
    val committedReplicas = new jHashSet[String](committedReplicaIds)
    val failedPrimaries =
      if (failureStatus == StatusCode.COMMIT_FILE_EXCEPTION) {
        primaryIds.asScala.filterNot { id =>
          committedPrimaries.contains(id) || emptyFilePrimaryIds.contains(id)
        }.asJava
      } else {
        new jArrayList[String](failedPrimaryIds)
      }
    val failedReplicas =
      if (failureStatus == StatusCode.COMMIT_FILE_EXCEPTION) {
        replicaIds.asScala.filterNot { id =>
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
    val partitionSizes = partitionSizeList.asScala.toVector
    CommitFilesResponse(
      status,
      new jArrayList[String](committedPrimaries),
      new jArrayList[String](committedReplicas),
      failedPrimaries,
      failedReplicas,
      new jHashMap[String, StorageInfo](committedPrimaryStorageInfos),
      new jHashMap[String, StorageInfo](committedReplicaStorageInfos),
      new jHashMap[String, RoaringBitmap](committedMapIdBitMap),
      partitionSizes.sum,
      partitionSizes.size)
  }
}
