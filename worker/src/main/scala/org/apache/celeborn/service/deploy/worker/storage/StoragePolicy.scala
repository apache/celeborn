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

package org.apache.celeborn.service.deploy.worker.storage

import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ListBuffer

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.exception.CelebornIOException
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.meta.{DiskFileInfo, FileInfo}
import org.apache.celeborn.common.metrics.source.AbstractSource
import org.apache.celeborn.common.protocol.{PartitionLocation, PartitionType, StorageInfo}
import org.apache.celeborn.common.util.ExceptionUtils
import org.apache.celeborn.service.deploy.worker.memory.MemoryManager

class StoragePolicy(conf: CelebornConf, storageManager: StorageManager, source: AbstractSource)
  extends Logging {
  private val createFileOrder: Option[List[String]] = conf.workerStoragePolicyCreateFilePolicy
  private val evictFileOrder: Option[Map[String, List[String]]] =
    conf.workerStoragePolicyEvictFilePolicy
  private val memoryFileStorageReplicaEnabled: Boolean =
    conf.workerMemoryFileStorageReplicaEnabled

  /**
   * Returns null when there is no evict policy for the storage type of `celebornFile`. An eviction
   * is retried while the memory pressure lasts, so its failures are not logged here, but left to
   * the caller.
   *
   * @throws CelebornIOException when no storage in the evict policy is available, or when the
   *                             creation is interrupted. Its cause is the first failure, and the
   *                             other failures are suppressed.
   */
  @throws[CelebornIOException]
  def getEvictedFileWriter(
      celebornFile: TierWriterBase,
      partitionDataWriterContext: PartitionDataWriterContext,
      numPendingWrites: AtomicInteger,
      notifier: FlushNotifier): TierWriterBase = {
    val storageType = celebornFile.storageType.name()
    // Never evict a file to its own storage type, e.g. MEMORY to MEMORY.
    val evictOrder: Option[List[String]] = evictFileOrder
      .flatMap(policy => policy.get(storageType))
      .map(_.filterNot(StorageInfo.fromStrToType(_) == celebornFile.storageType))
      .filter(_.nonEmpty)
    evictOrder match {
      case Some(orderList) =>
        createFileWriter(
          partitionDataWriterContext,
          numPendingWrites,
          notifier,
          Some(orderList),
          true)
      case None =>
        logDebug(s"Create evict file failed for ${partitionDataWriterContext.getPartitionLocation} - no policy for $storageType")
        null
    }
  }

  def createFileWriter(
      partitionDataWriterContext: PartitionDataWriterContext,
      numPendingWrites: AtomicInteger,
      notifier: FlushNotifier): TierWriterBase = {
    createFileWriter(
      partitionDataWriterContext: PartitionDataWriterContext,
      numPendingWrites: AtomicInteger,
      notifier: FlushNotifier,
      createFileOrder)
  }

  def createFileWriter(
      partitionDataWriterContext: PartitionDataWriterContext,
      numPendingWrites: AtomicInteger,
      notifier: FlushNotifier,
      order: Option[List[String]] = createFileOrder,
      evict: Boolean = false): TierWriterBase = {
    logDebug(
      s"create file for ${partitionDataWriterContext.getShuffleKey} ${partitionDataWriterContext.getPartitionLocation.getFileName}")
    val location = partitionDataWriterContext.getPartitionLocation
    if (location == null) {
      throw new IllegalStateException(
        "Partition data writer context can not have null partition location")
    }

    def getPartitionMetaHandler(fileInfo: FileInfo) = {
      partitionDataWriterContext.getPartitionType match {
        case PartitionType.REDUCE =>
          new ReducePartitionMetaHandler(partitionDataWriterContext.isRangeReadFilter, fileInfo)
        case PartitionType.MAP =>
          if (partitionDataWriterContext.isSegmentGranularityVisible) {
            new SegmentMapPartitionMetaHandler(
              fileInfo.asInstanceOf[DiskFileInfo],
              notifier)
          } else {
            new MapPartitionMetaHandler(
              fileInfo.asInstanceOf[DiskFileInfo],
              notifier)
          }
      }
    }

    // The callers of an eviction report its failures, see getEvictedFileWriter.
    def logFailure(msg: => String, e: Throwable = null): Unit = {
      if (evict) {
        logDebug(msg, e)
      } else {
        logError(msg, e)
      }
    }

    // The first failure is the cause of the exception thrown when no file can be created, and the
    // other failures are suppressed by it.
    var firstFailure: Exception = null
    val otherFailures = ListBuffer[Exception]()

    // A location's storage type is the client's hint (for example, the HDD default of
    // celeborn.storage.availableTypes on revived or split locations), and need not be
    // a backend this worker's creation policy allows.
    val locationTypeInPolicy =
      order.exists(_.contains(location.getStorageInfo.getType.name()))

    def tryCreateFileByType(storageInfoType: StorageInfo.Type): TierWriterBase = {
      val locationType = location.getStorageInfo.getType
      // A MEMORY allocation hint does not identify a disk backend, and a hint outside the
      // creation policy names a backend the worker does not create files on. In both
      // cases, create the file on the backend selected by the storage policy.
      val overrideType =
        if (evict || locationType == StorageInfo.Type.MEMORY || !locationTypeInPolicy) {
          storageInfoType
        } else {
          locationType
        }
      try {
        storageInfoType match {
          case StorageInfo.Type.MEMORY =>
            if (!memoryFileStorageReplicaEnabled
              && location.getMode == PartitionLocation.Mode.REPLICA) {
              logDebug(s"Skip memory file for replica ${partitionDataWriterContext.getShuffleKey} ${partitionDataWriterContext.getPartitionLocation.getFileName}")
              null
            } else if (location.getStorageInfo.memoryAvailable() && MemoryManager.instance().memoryFileStorageAvailable()) {
              logDebug(s"Create memory file for ${partitionDataWriterContext.getShuffleKey} ${partitionDataWriterContext.getPartitionLocation.getFileName}")
              val memoryFileInfo = storageManager.createMemoryFileInfo(
                partitionDataWriterContext.getAppId,
                partitionDataWriterContext.getShuffleId,
                location.getFileName,
                partitionDataWriterContext.getUserIdentifier,
                partitionDataWriterContext.getPartitionType,
                partitionDataWriterContext.isPartitionSplitEnabled)
              val metaHandler = getPartitionMetaHandler(memoryFileInfo)
              new MemoryTierWriter(
                conf,
                metaHandler,
                numPendingWrites,
                notifier,
                source,
                memoryFileInfo,
                storageInfoType,
                partitionDataWriterContext,
                storageManager)
            } else {
              logWarning(
                s"Not creating ${storageInfoType} file from ${location.getStorageInfo.getType} for ${partitionDataWriterContext.getShuffleKey} ${partitionDataWriterContext.getPartitionLocation.getFileName}")
              null
            }
          case StorageInfo.Type.HDD | StorageInfo.Type.SSD | StorageInfo.Type.HDFS | StorageInfo.Type.OSS | StorageInfo.Type.S3 =>
            if (storageManager.localOrDfsStorageAvailable) {
              logDebug(
                s"create non-memory file type $storageInfoType (evict=$evict, override=$overrideType) for ${partitionDataWriterContext.getShuffleKey} ${partitionDataWriterContext.getPartitionLocation.getFileName}")
              val (flusher, diskFileInfo, workingDir) = storageManager.createDiskFile(
                location,
                partitionDataWriterContext.getAppId,
                partitionDataWriterContext.getShuffleId,
                location.getFileName,
                partitionDataWriterContext.getUserIdentifier,
                partitionDataWriterContext.getPartitionType,
                partitionDataWriterContext.isPartitionSplitEnabled,
                overrideType)
              var metaHandler: PartitionMetaHandler = null
              try {
                partitionDataWriterContext.setWorkingDir(workingDir)
                metaHandler = getPartitionMetaHandler(diskFileInfo)
                if (flusher.isInstanceOf[LocalFlusher]
                  && location.getStorageInfo.localDiskAvailable()) {
                  new LocalTierWriter(
                    conf,
                    metaHandler,
                    numPendingWrites,
                    notifier,
                    flusher,
                    source,
                    diskFileInfo,
                    diskFileInfo.getStorageType,
                    partitionDataWriterContext,
                    storageManager)
                } else {
                  new DfsTierWriter(
                    conf,
                    metaHandler,
                    numPendingWrites,
                    notifier,
                    flusher,
                    source,
                    diskFileInfo,
                    diskFileInfo.getStorageType,
                    partitionDataWriterContext,
                    storageManager)
                }
              } catch {
                case t: Throwable =>
                  val cleanup = new CleanupSteps
                  if (metaHandler != null) cleanup.attempt(metaHandler.beforeDestroy())
                  cleanup.attempt(storageManager.discardCreatedDiskFile(
                    partitionDataWriterContext.getShuffleKey,
                    location.getFileName,
                    diskFileInfo))
                  cleanup.addSuppressedTo(t)
                  throw t
              }
            } else {
              logFailure(
                s"CANNOT create non-memory file for ${partitionDataWriterContext.getShuffleKey} ${partitionDataWriterContext.getPartitionLocation.getFileName} because localOrDfsStorageAvailable is false")
              null
            }
        }
      } catch {
        case e: Exception =>
          val msg =
            s"create celeborn file for storage $storageInfoType failed for ${partitionDataWriterContext.getShuffleKey} ${partitionDataWriterContext.getPartitionLocation.getFileName}"
          // A DFS writer wraps an InterruptedException in a RuntimeException, and an interrupted
          // cleanup only restores the interrupt status. Either way, do not try the next storage type.
          if (ExceptionUtils.findInterruptedException(e) != null
            || Thread.currentThread().isInterrupted) {
            Thread.currentThread().interrupt()
            throw new CelebornIOException(s"Interrupted, $msg", e)
          }
          logFailure(msg, e)
          if (firstFailure == null) {
            firstFailure = e
          } else {
            otherFailures += e
          }
          null
      }
    }

    // the fallback order is MEMORY -> LOCAL -> DFS
    if (order.isEmpty) {
      throw new CelebornIOException("Create file order can not be empty, check your configs")
    }

    val tryCreateFileTypeIndex =
      if (evict) {
        0
      } else {
        // keep the old behavior, always try to use memory if worker
        // has configured to use memory storage, because slots allocator
        // will not allocate slots on memory storage
        if (order.exists(_.contains(StorageInfo.Type.MEMORY.name()))) {
          order.get.indexOf(StorageInfo.Type.MEMORY.name())
        } else if (location.getStorageInfo.getType == StorageInfo.Type.MEMORY
          || !locationTypeInPolicy) {
          // The worker may exclude the location's type from its creation policy,
          // for example a MEMORY hint, or an HDD hint on a worker whose policy is
          // SSD only. Start with the first configured backend.
          0
        } else {
          order.get.indexOf(
            partitionDataWriterContext.getPartitionLocation.getStorageInfo.getType.name())
        }
      }

    val maxSize = order.get.length
    val firstIndex = tryCreateFileTypeIndex
    for (i <- firstIndex until maxSize) {
      val storageStr = order.get(i)
      val storageInfoType = StorageInfo.fromStrToType(storageStr)
      val file = tryCreateFileByType(storageInfoType)
      if (file != null) {
        return file
      }
    }

    logFailure(
      s"Could not create file for storage type ${location.getStorageInfo.getType}, tried ${order.get} firstIndex $firstIndex for ${partitionDataWriterContext.getShuffleKey} ${partitionDataWriterContext.getPartitionLocation.getFileName}")

    val failure = new CelebornIOException(
      s"Create file failed for context ${partitionDataWriterContext.toString}, tried ${order.get} firstIndex $firstIndex",
      firstFailure)
    for (otherFailure <- otherFailures) {
      failure.addSuppressed(otherFailure)
    }
    throw failure
  }
}
