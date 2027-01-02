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

import java.io.{File, IOException}
import java.nio.charset.StandardCharsets
import java.nio.file.{FileAlreadyExistsException, Files, LinkOption, Paths}
import java.util
import java.util.concurrent.{ConcurrentHashMap, RejectedExecutionException, ScheduledExecutorService, ThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import java.util.function.{BiConsumer, IntUnaryOperator}

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.concurrent.duration._
import scala.util.control.NonFatal

import com.google.common.annotations.VisibleForTesting
import com.google.common.collect.{ConcurrentHashMultiset, MapMaker}
import io.netty.buffer.ByteBufAllocator
import org.apache.commons.io.FileUtils
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.hadoop.fs.permission.FsPermission

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.meta.{DeviceInfo, DiskFileInfo, DiskInfo, DiskStatus, FileInfo, FileMeta, MapFileMeta, MemoryFileInfo, ReduceFileMeta, TimeWindow}
import org.apache.celeborn.common.metrics.source.{AbstractSource, ThreadPoolSource}
import org.apache.celeborn.common.network.util.{NettyUtils, TransportConf}
import org.apache.celeborn.common.protocol.{PartitionLocation, PartitionSplitMode, PartitionType, StorageInfo}
import org.apache.celeborn.common.protocol.StorageInfo.Type
import org.apache.celeborn.common.quota.ResourceConsumption
import org.apache.celeborn.common.util.{CelebornExitKind, CelebornHadoopUtils, CollectionUtils, DiskUtils, JavaUtils, PbSerDeUtils, ThreadUtils, Utils}
import org.apache.celeborn.service.deploy.worker._
import org.apache.celeborn.service.deploy.worker.memory.MemoryManager
import org.apache.celeborn.service.deploy.worker.memory.MemoryManager.MemoryPressureListener
import org.apache.celeborn.service.deploy.worker.shuffledb.{DB, DBBackend, DBProvider}
import org.apache.celeborn.service.deploy.worker.storage.StorageManager.{canClean, hadoopFs, DiscardedFile}

final private[worker] class StorageManager(conf: CelebornConf, workerSource: AbstractSource)
  extends ShuffleRecoverHelper with DeviceObserver with Logging with MemoryPressureListener {
  // fileInfos and partitionDataWriters are one to one mapping
  // mount point -> file writer
  val workingDirWriters =
    JavaUtils.newConcurrentHashMap[File, ConcurrentHashMap[String, PartitionDataWriter]]()
  val hdfsWriters = JavaUtils.newConcurrentHashMap[String, PartitionDataWriter]()
  val s3Writers = JavaUtils.newConcurrentHashMap[String, PartitionDataWriter]()
  val ossWriters = JavaUtils.newConcurrentHashMap[String, PartitionDataWriter]()
  val memoryWriters = JavaUtils.newConcurrentHashMap[MemoryFileInfo, PartitionDataWriter]()
  // (shuffleKey->(filename->DiskFileInfo))
  private val diskFileInfos =
    JavaUtils.newConcurrentHashMap[String, ConcurrentHashMap[String, DiskFileInfo]]()

  // Only files that were unavailable at restart need a check on access. Weak identity keys
  // follow the original metadata through replacement, release and shuffle expiry.
  private val pendingLocalChecks =
    new MapMaker().weakKeys().makeMap[DiskFileInfo, java.nio.file.Path]()

  // Count each disk shuffle once, including distinct keys sharing a directory on a
  // case-insensitive volume. A queued delete need not scan every active shuffle.
  private val activeShuffleDirectories = ConcurrentHashMultiset.create[String]()

  // (filePath->DiscardedFile) discarded files that could not be deleted. Deleted again before
  // their path is reused, or when their shuffle expires.
  @VisibleForTesting
  private[storage] val undeletedDiscardedFiles =
    JavaUtils.newConcurrentHashMap[String, DiscardedFile]()

  // (shuffleKey->(filename->MemoryFileInfo))
  val memoryFileInfos =
    JavaUtils.newConcurrentHashMap[String, ConcurrentHashMap[String, MemoryFileInfo]]()

  val hasHDFSStorage = conf.hasHDFSStorage
  val hasS3Storage = conf.hasS3Storage
  val hasOssStorage = conf.hasOssStorage
  val remoteStorageDirs = conf.remoteStorageDirs

  val storageExpireDirTimeout = conf.workerStorageExpireDirTimeout
  val storagePolicy = new StoragePolicy(conf, this, workerSource)

  val diskReserveSize = conf.workerDiskReserveSize
  val diskReserveRatio = conf.workerDiskReserveRatio
  var s3MultipartUploadHandlerSharedState: AutoCloseable = _

  // (deviceName -> deviceInfo) and (mount point -> diskInfo)
  val (deviceInfos, diskInfos) = {
    val workingDirInfos =
      conf.workerBaseDirs.map { case (workdir, maxSpace, flusherThread, storageType) =>
        (new File(workdir, conf.workerWorkingDir), maxSpace, flusherThread, storageType)
      }

    if (workingDirInfos.size <= 0 && remoteStorageDirs.isEmpty) {
      throw new IOException("Empty working directory configuration!")
    }

    DeviceInfo.getDeviceAndDiskInfos(workingDirInfos, conf)
  }
  val mountPoints = new util.HashSet[String](diskInfos.keySet())

  val remoteDiskInfos: Option[Set[DiskInfo]] = remoteStorageDirs.flatMap { dirs =>
    val diskInfoSet = dirs.map { case (storageInfoType, _) =>
      new DiskInfo(storageInfoType.name, Long.MaxValue, 999999, 999999, 0, storageInfoType)
    }
    if (diskInfoSet.nonEmpty) Some(diskInfoSet) else None
  }

  def localDisksSnapshot(): List[DiskInfo] = {
    diskInfos.synchronized {
      val disks = new util.ArrayList[DiskInfo](diskInfos.values())
      disks.asScala.toList
    }
  }

  def allDisksSnapshot(): List[DiskInfo] = {
    localDisksSnapshot() ++ remoteDiskInfos.getOrElse(Nil)
  }

  def healthyLocalWorkingDirs(): List[File] =
    localDisksSnapshot().filter(_.isHealthy).flatMap(_.dirs)

  private val applicationDirectoryLock = new Object
  private[worker] val localFileLocks = new LocalFileReservation.Locks
  private val activeAppFileCreations = mutable.Map.empty[String, Int]
  // Leave most of the reservation timeout for creating the file writers.
  private val applicationDirectoryWaitNanos = TimeUnit.MILLISECONDS.toNanos(math.min(
    1000L,
    math.min(
      conf.clientRpcReserveSlotsRpcTimeout.duration.toMillis,
      conf.workerCreateWriterParallelTimeout) / 4))
  @VisibleForTesting
  private[storage] val applicationDirectoryCleanup =
    new ApplicationDirectoryCleanup(applicationDirectoryLock)

  private val diskOperators: ConcurrentHashMap[String, ThreadPoolExecutor] = {
    val cleaners = JavaUtils.newConcurrentHashMap[String, ThreadPoolExecutor]()
    localDisksSnapshot().foreach {
      diskInfo =>
        cleaners.put(
          diskInfo.mountPoint,
          ThreadUtils.newDaemonCachedThreadPool(
            s"worker-disk-${diskInfo.mountPoint}-cleaner",
            conf.workerDiskCleanThreads))
    }
    cleaners
  }

  val tmpDiskInfos = JavaUtils.newConcurrentHashMap[String, DiskInfo]()
  localDisksSnapshot().foreach { diskInfo =>
    tmpDiskInfos.put(diskInfo.mountPoint, diskInfo)
  }
  private val deviceMonitor =
    DeviceMonitor.createDeviceMonitor(conf, this, deviceInfos, tmpDiskInfos, workerSource)

  val storageBufferAllocator: ByteBufAllocator =
    NettyUtils.getByteBufAllocator(new TransportConf("StorageManager", conf), workerSource, true)

  // (mountPoint -> LocalFlusher)
  private val (
    localFlushers: ConcurrentHashMap[String, LocalFlusher],
    _totalLocalFlusherThread: Int) = {
    val flushers = JavaUtils.newConcurrentHashMap[String, LocalFlusher]()
    var totalThread = 0
    localDisksSnapshot().foreach { diskInfo =>
      if (!flushers.containsKey(diskInfo.mountPoint)) {
        val flusher = new LocalFlusher(
          workerSource,
          deviceMonitor,
          diskInfo.threadCount,
          storageBufferAllocator,
          conf.workerPushMaxComponents,
          diskInfo.mountPoint,
          diskInfo.storageType,
          diskInfo.flushTimeMetrics,
          conf.workerFlusherBufferSize)
        flushers.put(diskInfo.mountPoint, flusher)
        totalThread = totalThread + diskInfo.threadCount
      }
    }
    (flushers, totalThread)
  }

  val hdfsDir = conf.hdfsDir
  val s3Dir = conf.s3Dir
  val ossDir = conf.ossDir
  val hdfsPermission = new FsPermission("755")
  val (hdfsFlusher, _totalHdfsFlusherThread) =
    if (hasHDFSStorage) {
      logInfo(s"Initialize HDFS support with path $hdfsDir")
      try {
        StorageManager.hadoopFs = CelebornHadoopUtils.getHadoopFS(conf)
      } catch {
        case e: Exception =>
          logError("Celeborn initialize HDFS failed.", e)
          throw e
      }
      (
        Some(new HdfsFlusher(
          workerSource,
          conf.workerHdfsFlusherThreads,
          storageBufferAllocator,
          conf.workerPushMaxComponents,
          conf.workerFlushReuseCopyBufferEnabled,
          conf.workerHdfsFlusherBufferSize)),
        conf.workerHdfsFlusherThreads)
    } else {
      (None, 0)
    }

  val (s3Flusher, _totalS3FlusherThread) =
    if (hasS3Storage) {
      logInfo(s"Initialize S3 support with path $s3Dir")
      try {
        StorageManager.hadoopFs = CelebornHadoopUtils.getHadoopFS(conf)
      } catch {
        case e: Exception =>
          logError("Celeborn initialize S3 failed.", e)
          throw e
      }
      (
        Some(new S3Flusher(
          workerSource,
          conf.workerS3FlusherThreads,
          storageBufferAllocator,
          conf.workerPushMaxComponents,
          conf.workerFlushReuseCopyBufferEnabled,
          conf.workerS3FlusherBufferSize)),
        conf.workerS3FlusherThreads)
    } else {
      (None, 0)
    }

  val (ossFlusher, _totalOssFlusherThread) =
    if (hasOssStorage) {
      logInfo(s"Initialize OSS support with path $ossDir")
      try {
        StorageManager.hadoopFs = CelebornHadoopUtils.getHadoopFS(conf)
      } catch {
        case e: Exception =>
          logError("Celeborn initialize OSS failed.", e)
          throw e
      }
      (
        Some(new OssFlusher(
          workerSource,
          conf.workerOssFlusherThreads,
          storageBufferAllocator,
          conf.workerPushMaxComponents,
          conf.workerFlushReuseCopyBufferEnabled,
          conf.workerOssFlusherBufferSize)),
        conf.workerOssFlusherThreads)
    } else {
      (None, 0)
    }

  def totalFlusherThread: Int =
    _totalLocalFlusherThread + _totalHdfsFlusherThread + _totalS3FlusherThread + _totalOssFlusherThread

  val activeTypes = conf.availableStorageTypes

  lazy val localOrDfsStorageAvailable: Boolean = {
    StorageInfo.OSSAvailable(activeTypes) || StorageInfo.S3Available(activeTypes) ||
    StorageInfo.HDFSAvailable(activeTypes) || StorageInfo.localDiskAvailable(activeTypes) ||
    hdfsDir.nonEmpty || !diskInfos.isEmpty || s3Dir.nonEmpty || ossDir.nonEmpty
  }

  override def notifyError(mountPoint: String, diskStatus: DiskStatus): Unit = this.synchronized {
    if (diskStatus == DiskStatus.CRITICAL_ERROR) {
      logInfo(s"Disk $mountPoint faces critical error, will remove its disk operator.")
      val operator = diskOperators.remove(mountPoint)
      ThreadPoolSource.unregisterSource(s"worker-disk-$mountPoint-cleaner")
      if (operator != null) {
        operator.shutdown()
      }
    }
  }

  override def notifyHealthy(mountPoint: String): Unit = this.synchronized {
    if (!diskOperators.containsKey(mountPoint)) {
      diskOperators.put(
        mountPoint,
        ThreadUtils.newDaemonCachedThreadPool(
          s"worker-disk-$mountPoint-cleaner",
          conf.workerDiskCleanThreads))
    }
  }

  private val counter = new AtomicInteger()
  private val counterOperator = new IntUnaryOperator() {
    override def applyAsInt(operand: Int): Int = {
      val dirs = healthyLocalWorkingDirs()
      if (dirs.nonEmpty) {
        (operand + 1) % dirs.length
      } else 0
    }
  }

  // shuffleKey -> (fileName -> file info)
  private val RECOVERY_FILE_NAME_PREFIX = "recovery"
  private var RECOVERY_FILE_NAME = "recovery.ldb"
  private var db: DB = _
  private var saveCommittedFileInfosExecutor: ScheduledExecutorService = _
  private val saveCommittedFileInfoBySyncMethod =
    conf.workerGracefulShutdownSaveCommittedFileInfoSync
  private val saveCommittedFileInfoInterval =
    conf.workerGracefulShutdownSaveCommittedFileInfoInterval
  private val dbDeleteFailurePolicy =
    conf.workerGracefulShutdownDbDeleteFailurePolicy
  @VisibleForTesting
  private[storage] val committedFileInfos =
    JavaUtils.newConcurrentHashMap[String, ConcurrentHashMap[String, DiskFileInfo]]()
  // Serialize saves and deletions for one DB key without holding a writer or registration lock.
  private val checkpointLocks = new MapMaker().weakValues().makeMap[String, Object]()

  // ShuffleClient can fetch data from a restarted worker only
  // when the worker's fetching port is stable.
  val workerGracefulShutdown = conf.workerGracefulShutdown
  if (workerGracefulShutdown) {
    try {
      val dbBackend = DBBackend.byName(conf.workerGracefulShutdownRecoverDbBackend)
      RECOVERY_FILE_NAME = dbBackend.fileName(RECOVERY_FILE_NAME_PREFIX)
      val recoverFile = new File(conf.workerGracefulShutdownRecoverPath, RECOVERY_FILE_NAME)
      this.db = DBProvider.initDB(dbBackend, recoverFile, CURRENT_VERSION, workerSource, conf)
      reloadAndCleanFileInfos(this.db)
      if (!pendingLocalChecks.isEmpty) {
        logWarning(s"Deferring validation of ${pendingLocalChecks.size()} unavailable local shuffle files until read.")
      }
    } catch {
      case e: Exception =>
        throw new IllegalStateException(
          "Failed to initialize db for recovery during graceful worker shutdown.",
          e)
    }
    saveCommittedFileInfosExecutor =
      ThreadUtils.newDaemonSingleThreadScheduledExecutor(
        "worker-storage-manager-committed-fileinfo-saver")
    saveCommittedFileInfosExecutor.scheduleWithFixedDelay(
      new Runnable {
        override def run(): Unit = {
          if (!committedFileInfos.isEmpty) {
            logInfo(s"Save committed fileinfo with ${committedFileInfos.size()} shuffle keys")
            committedFileInfos.keySet().asScala.foreach { shuffleKey =>
              persistCheckpoint(shuffleKey, saveCommittedFileInfoBySyncMethod)
            }
          }
        }
      },
      saveCommittedFileInfoInterval,
      saveCommittedFileInfoInterval,
      TimeUnit.MILLISECONDS)
  }
  cleanupExpiredAppDirs(System.currentTimeMillis() - storageExpireDirTimeout)
  if (!checkIfWorkingDirCleaned) {
    logWarning(
      "Worker still has residual files in the working directory before registering with Master, " +
        "please refer to the configuration document to increase " +
        s"${CelebornConf.WORKER_CHECK_FILE_CLEAN_TIMEOUT.key}.")
  } else {
    logInfo("Successfully remove all files under working directory.")
  }

  private def reloadAndCleanFileInfos(db: DB): Unit = {
    if (db != null) {
      val cache = JavaUtils.newConcurrentHashMap[String, UserIdentifier]()
      val roots = localDisksSnapshot().flatMap(_.dirs).toSet
      val itr = db.iterator
      try {
        val prefix = SHUFFLE_KEY_PREFIX + ";"
        itr.seek(prefix.getBytes(StandardCharsets.UTF_8))
        while (itr.hasNext) {
          val entry = itr.next
          val key = new String(entry.getKey, StandardCharsets.UTF_8)
          if (!key.startsWith(prefix)) return
          val shuffleKey = parseDbShuffleKey(key)
          try {
            Utils.parseShuffleKeyForCleanup(shuffleKey) match {
              case Some((appId, shuffleId)) =>
                val files = PbSerDeUtils.fromPbFileInfoMap(entry.getValue, cache, mountPoints)
                files.asScala.foreach { case (name, info) =>
                  try checkRecoveredFile(roots, appId, shuffleId, name, info)
                  catch {
                    case NonFatal(e) =>
                      files.remove(name)
                      logWarning(s"Skipping file $name while recovering shuffle $shuffleKey.", e)
                  }
                }
                if (!files.isEmpty) {
                  activeShuffleDirectories.add(LocalFileReservation.directoryName(shuffleKey))
                  diskFileInfos.put(shuffleKey, files)
                  // New reservations are visible to the Worker before they are committed.
                  committedFileInfos.put(shuffleKey, new ConcurrentHashMap(files))
                }
              case None =>
                logWarning("Skipping a recovered shuffle with an invalid storage identifier.")
            }
            db.delete(entry.getKey)
          } catch {
            case NonFatal(e) => logError(s"Reload DB: $shuffleKey failed.", e)
          }
        }
      } finally itr.close()
    }
  }

  // Rebuild the same target as createDiskFile. A checkpoint cannot select a different
  // storage root, application, shuffle or partition, even if that path exists.
  private def checkRecoveredFile(
      roots: Set[File],
      appId: String,
      shuffleId: Int,
      name: String,
      info: DiskFileInfo): Unit = {
    Utils.validateShuffleFileName(name)
    if (info.isDFS) {
      val base = info.getStorageType match {
        case Type.HDFS if hasHDFSStorage => hdfsDir
        case Type.S3 if hasS3Storage => s3Dir
        case Type.OSS if hasOssStorage => ossDir
        case _ => throw new IOException("Unconfigured shuffle storage backend")
      }
      val dir = new Path(new Path(base, conf.workerWorkingDir), s"$appId/$shuffleId")
      if (info.getFilePath != new Path(dir, name).toString) {
        throw new IOException("Unexpected remote shuffle file path")
      }
    } else {
      val path = info.getFile.toPath
      if (!path.isAbsolute || path.getNameCount < 3) {
        throw new IOException("Invalid local shuffle file path")
      }
      val root = path.getParent.getParent.getParent
      if (!roots.contains(root.toFile) ||
        info.getFilePath != root.resolve(appId).resolve(shuffleId.toString).resolve(
          name).toString) {
        throw new IOException("Unexpected local shuffle file path")
      }
      info.setLocalStorageRoot(root)
      try LocalShuffleFileOperations.checkRecoveredFile(root, info)
      catch {
        case invalid: LocalShuffleFileOperations.InvalidStoragePathException => throw invalid
        case e: IOException =>
          // Keep the original checkpoint and expiry tracking when the disk is unavailable.
          pendingLocalChecks.put(info, root)
          logDebug(s"Deferring validation of ${info.getFilePath} until it is read.", e)
      }
    }
  }

  // The map may have been replaced since the saver enumerated its keys or expiry detached the
  // previous writers. Consult the current entry after taking the per-shuffle checkpoint lock.
  private def persistCheckpoint(
      shuffleKey: String,
      sync: Boolean,
      expired: Boolean = false): Unit = {
    checkpointLocks.computeIfAbsent(shuffleKey, _ => new Object).synchronized {
      val files = committedFileInfos.get(shuffleKey)
      if (files != null) {
        try db.put(dbShuffleKey(shuffleKey), PbSerDeUtils.toPbFileInfoMap(files), sync)
        catch {
          case NonFatal(e) if expired =>
            // Keep the replacement for the next save and continue cleaning the batch.
            logError(s"Failed to save the replacement checkpoint for shuffle $shuffleKey", e)
        }
      } else if (expired) {
        try db.delete(dbShuffleKey(shuffleKey))
        catch {
          case e: Exception =>
            logError(s"Failed to delete DB entry for shuffle key $shuffleKey", e)
            handleDbDeleteFailure(e, shuffleKey)
        }
      }
    }
  }

  def saveAllCommittedFileInfosToDB(): Unit = {
    saveCommittedFileInfosExecutor.shutdown()
    // save committed fileinfo to DB should be done within the time of saveCommittedFileInfoInterval
    saveCommittedFileInfosExecutor.awaitTermination(saveCommittedFileInfoInterval, MILLISECONDS)
    // graceful shutdown might be timed out, persist all committed fileinfos to DB
    // final flush write through
    committedFileInfos.keySet().asScala.foreach { shuffleKey =>
      try {
        persistCheckpoint(shuffleKey, sync = true)
      } catch {
        case exception: Exception =>
          logError(s"Update FileInfos into DB: $shuffleKey failed.", exception)
      }
    }
  }

  def saveAllMemoryStorageFileInfosToDB(): Unit = {
    for (writer <- memoryWriters.asScala) {
      Utils.tryLogNonFatalError(writer._2.evict(false))
    }
  }

  private def getNextIndex = counter.getAndUpdate(counterOperator)

  private val diskFileInfoMapFunc =
    new java.util.function.Function[String, ConcurrentHashMap[String, DiskFileInfo]]() {
      override def apply(key: String): ConcurrentHashMap[String, DiskFileInfo] = {
        activeShuffleDirectories.add(LocalFileReservation.directoryName(key))
        JavaUtils.newConcurrentHashMap()
      }
    }

  // Publish the file in the same per-key operation that selects its map. Expiry cannot
  // detach that map between lookup and insertion. All file I/O stays outside compute.
  private def registerDiskFile(key: String, name: String, info: DiskFileInfo): Unit = {
    diskFileInfos.compute(
      key,
      (_, current) => {
        val files = if (current != null) current else diskFileInfoMapFunc.apply(key)
        files.put(name, info)
        files
      })
  }

  private def detachDiskFiles(key: String): ConcurrentHashMap[String, DiskFileInfo] = {
    var removed: ConcurrentHashMap[String, DiskFileInfo] = null
    diskFileInfos.computeIfPresent(
      key,
      (_, files) => {
        removed = files
        if (workerGracefulShutdown) committedFileInfos.remove(key)
        null
      })
    removed
  }

  private val memoryFileInfoMapFunc =
    new java.util.function.Function[String, ConcurrentHashMap[String, MemoryFileInfo]]() {
      override def apply(key: String): ConcurrentHashMap[String, MemoryFileInfo] =
        JavaUtils.newConcurrentHashMap()
    }

  private val workingDirWriterListFunc =
    new java.util.function.Function[File, ConcurrentHashMap[String, PartitionDataWriter]]() {
      override def apply(t: File): ConcurrentHashMap[String, PartitionDataWriter] =
        JavaUtils.newConcurrentHashMap[String, PartitionDataWriter]()
    }

  @VisibleForTesting
  val evictedFileCount = new AtomicLong
  val evictedLocalFileCount = new AtomicLong
  val evictedDfsFileCount = new AtomicLong

  @throws[IOException]
  def createPartitionDataWriter(
      appId: String,
      shuffleId: Int,
      location: PartitionLocation,
      splitThreshold: Long,
      splitMode: PartitionSplitMode,
      partitionType: PartitionType,
      rangeReadFilter: Boolean,
      userIdentifier: UserIdentifier): PartitionDataWriter = {
    createPartitionDataWriter(
      appId,
      shuffleId,
      location,
      splitThreshold,
      splitMode,
      partitionType,
      rangeReadFilter,
      userIdentifier,
      true,
      isSegmentGranularityVisible = false)
  }

  def ensureS3MultipartUploaderSharedState(): Unit = this.synchronized {
    if (s3MultipartUploadHandlerSharedState != null)
      return

    val s3HadoopFs: FileSystem = hadoopFs.get(StorageInfo.Type.S3)
    if (s3HadoopFs == null)
      throw new IllegalStateException("S3 is not configured")

    val uri = s3HadoopFs.getUri
    val bucketName = uri.getHost
    logInfo(s"Creating S3 client for $uri, bucketName is $bucketName")
    s3MultipartUploadHandlerSharedState = TierWriterHelper.getS3MultipartUploadHandlerSharedState(
      s3HadoopFs,
      bucketName,
      conf.s3MultiplePartUploadMaxRetries,
      conf.s3MultiplePartUploadBaseDelay,
      conf.s3MultiplePartUploadMaxBackoff)
  }

  // Shuffles whose directory was created on S3.
  private val s3ShuffleDirectories = ConcurrentHashMap.newKeySet[String]()

  /**
   * Ensure that the directory for the Shuffle exists.
   * Call this only for a file that goes to S3. The request can take very long if S3 does not
   * respond, and shuffles on other storage must not wait for it.
   * It sends one request for each shuffle, and not for each location. It is not synchronized, as
   * the worst case is that we send a little bit more requests to S3.
   */
  def ensureS3DirectoryForShuffleKey(appId: String, shuffleId: Int): Unit = {
    Utils.validateApplicationId(appId)

    ensureS3MultipartUploaderSharedState()

    val shuffleKey = Utils.makeShuffleKey(appId, shuffleId)
    if (s3ShuffleDirectories.contains(shuffleKey)) {
      return
    }
    val shuffleDir =
      new Path(new Path(s3Dir, conf.workerWorkingDir), s"$appId/$shuffleId")
    logDebug(s"Creating S3 directory at $shuffleDir");
    FileSystem.mkdirs(
      StorageManager.hadoopFs.get(StorageInfo.Type.S3),
      shuffleDir,
      hdfsPermission)
    s3ShuffleDirectories.add(shuffleKey)
  }

  @throws[IOException]
  def createPartitionDataWriter(
      appId: String,
      shuffleId: Int,
      location: PartitionLocation,
      splitThreshold: Long,
      splitMode: PartitionSplitMode,
      partitionType: PartitionType,
      rangeReadFilter: Boolean,
      userIdentifier: UserIdentifier,
      partitionSplitEnabled: Boolean,
      isSegmentGranularityVisible: Boolean): PartitionDataWriter = {
    if (healthyLocalWorkingDirs().isEmpty && remoteStorageDirs.isEmpty) {
      throw new IOException("No available working dirs!")
    }
    val partitionDataWriterContext = new PartitionDataWriterContext(
      splitThreshold,
      splitMode,
      rangeReadFilter,
      location,
      appId,
      shuffleId,
      userIdentifier,
      partitionType,
      partitionSplitEnabled,
      isSegmentGranularityVisible)

    val writer =
      try {
        new PartitionDataWriter(
          this,
          workerSource,
          conf,
          deviceMonitor,
          partitionDataWriterContext)
      } catch {
        case e: Exception =>
          logError("Create partition data writer failed", e)
          throw e
      }
    writer
  }

  def registerMemoryPartitionWriter(writer: PartitionDataWriter, fileInfo: MemoryFileInfo): Unit = {
    memoryWriters.put(fileInfo, writer)
  }

  def unregisterMemoryPartitionWriterAndFileInfo(
      fileInfo: MemoryFileInfo,
      shuffleKey: String,
      fileName: String): Unit = {
    memoryWriters.remove(fileInfo)
    val map = memoryFileInfos.get(shuffleKey)
    if (map != null) {
      // A replacement may already be registered under the same name.
      map.remove(fileName, fileInfo)
    }
  }

  def registerDiskFilePartitionWriter(
      writer: PartitionDataWriter,
      workingDir: File,
      fileInfo: DiskFileInfo): Unit = {
    if (fileInfo.isHdfs) {
      hdfsWriters.put(fileInfo.getFilePath, writer)
      return
    }
    if (fileInfo.isS3) {
      s3Writers.put(fileInfo.getFilePath, writer)
      return
    }
    if (fileInfo.isOSS) {
      ossWriters.put(fileInfo.getFilePath, writer)
      return
    }
    deviceMonitor.registerFileWriter(writer, fileInfo.getFilePath)
    workingDirWriters.computeIfAbsent(workingDir, workingDirWriterListFunc).put(
      fileInfo.getFilePath,
      writer)
  }

  /**
   * Undoes createDiskFile and registerDiskFilePartitionWriter for a file that a memory file failed
   * to be evicted to. The writer is still registered as a memory writer.
   */
  def unregisterDiskFilePartitionWriter(
      writer: PartitionDataWriter,
      workingDir: File,
      shuffleKey: String,
      fileName: String,
      fileInfo: DiskFileInfo): Unit = {
    val shuffleDiskFileInfos = diskFileInfos.get(shuffleKey)
    if (shuffleDiskFileInfos != null) {
      shuffleDiskFileInfos.remove(fileName, fileInfo)
    }
    if (fileInfo.isHdfs) {
      hdfsWriters.remove(fileInfo.getFilePath, writer)
    } else if (fileInfo.isS3) {
      s3Writers.remove(fileInfo.getFilePath, writer)
    } else if (fileInfo.isOSS) {
      ossWriters.remove(fileInfo.getFilePath, writer)
    } else {
      // The writer still has its memory file, so it is unregistered by the path of this file.
      deviceMonitor.unregisterFileWriter(writer, fileInfo.getFilePath)
      val writers = workingDirWriters.get(workingDir)
      if (writers != null) {
        writers.remove(fileInfo.getFilePath, writer)
      }
    }
  }

  /** Undoes createDiskFile for a file that no writer took: forgets the file and deletes it. */
  def discardCreatedDiskFile(
      shuffleKey: String,
      fileName: String,
      fileInfo: DiskFileInfo): Unit = {
    val shuffleDiskFileInfos = diskFileInfos.get(shuffleKey)
    if (shuffleDiskFileInfos != null) {
      shuffleDiskFileInfos.remove(fileName, fileInfo)
    }
    DiscardedFile(shuffleKey, fileInfo).deleteOrKeep(this)
  }

  def keepUndeletedDiscardedFile(entry: DiscardedFile): Unit = {
    undeletedDiscardedFiles.put(entry.fileInfo.getFilePath, entry)
  }

  // Never make a shared flusher or creator wait for the shuffle cleanup lock. Keep the entry
  // available for same-name reuse and expiry even if the disk cleaner has stopped.
  private[storage] def deferRollback(entry: DiscardedFile): Unit = {
    val path = entry.fileInfo.getFilePath
    undeletedDiscardedFiles.putIfAbsent(path, entry)
    LocalFileReservation.requireReservation(entry.fileInfo).afterIndexClose {
      val cleaner = diskOperators.get(DeviceInfo.getMountPoint(path, mountPoints))
      if (cleaner != null) {
        try cleaner.execute(() => Utils.tryLogNonFatalError(retryDelete(path, entry)))
        catch {
          case _: RejectedExecutionException =>
            logDebug(s"Disk cleaner stopped before rolling back $path")
        }
      }
    }
  }

  private def retryDeleteDiscardedFile(path: String): Unit = {
    val entry = undeletedDiscardedFiles.get(path)
    if (entry != null && !entry.fileInfo.isDFS) {
      try retryDelete(path, entry)
      catch {
        case NonFatal(e) => throw new FileAlreadyExistsException(path).initCause(e)
      }
    }
  }

  private def retryDelete(path: String, entry: DiscardedFile): Unit = {
    // Keep the reservation for a later sweep or same-name retry after the disk recovers.
    if (entry.fileInfo.isDFS) {
      entry.synchronized {
        // Claim a shared path only once at expiry. Another Worker may reuse it afterwards.
        if (undeletedDiscardedFiles.remove(path, entry)) entry.delete()
      }
    } else {
      val mountPoint = DeviceInfo.getMountPoint(path, mountPoints)
      if (!canClean(diskInfos.get(mountPoint))) return
      LocalFileReservation.requireReservation(entry.fileInfo).withRetryCleanup {
        if ((undeletedDiscardedFiles.get(path) eq entry) && canClean(diskInfos.get(mountPoint))) {
          entry.delete()
          undeletedDiscardedFiles.remove(path, entry)
        }
      }
    }
  }

  private def retryDiscardedFiles(shouldRetry: DiscardedFile => Boolean): Unit = {
    undeletedDiscardedFiles.asScala.foreach { case (path, entry) =>
      if (shouldRetry(entry)) {
        try retryDelete(path, entry)
        catch {
          case NonFatal(e) if entry.fileInfo.isDFS =>
            logWarning(s"Failed to delete discarded file $path at shuffle expiry.", e)
          case NonFatal(e) => logDebug(s"Discarded file $path still pending cleanup.", e)
        }
      }
    }
  }

  def getFileInfo(shuffleKey: String, fileName: String): FileInfo = {
    val info = registeredFileInfo(shuffleKey, fileName)
    info match {
      case disk: DiskFileInfo
          if workerGracefulShutdown && !disk.isInstanceOf[LocalFileReservation] =>
        val root = pendingLocalChecks.get(disk)
        if (root != null) {
          try LocalShuffleFileOperations.checkRecoveredFile(root, disk)
          catch {
            case e: LocalShuffleFileOperations.InvalidStoragePathException =>
              logWarning(s"Rejected recovered shuffle file ${disk.getFilePath}: ${e.getMessage}")
              return null
            case e: IOException =>
              logDebug(s"Cannot validate recovered shuffle file ${disk.getFilePath}.", e)
              return null
          }
          // Expiry or a new writer can replace the entry while the disk check is in progress.
          if (registeredFileInfo(shuffleKey, fileName) ne disk) return null
          pendingLocalChecks.remove(disk)
        }
      case _ =>
    }
    info
  }

  private def registeredFileInfo(
      shuffleKey: String,
      fileName: String): FileInfo = {
    val memoryShuffleMap = memoryFileInfos.get(shuffleKey)
    if (memoryShuffleMap != null) {
      val memoryFileInfo = memoryShuffleMap.get(fileName)
      if (memoryFileInfo != null) {
        return memoryFileInfo
      }
    }

    getDiskFileInfo(shuffleKey, fileName)
  }

  private[storage] def getDiskFileInfo(shuffleKey: String, fileName: String): DiskFileInfo = {
    val files = diskFileInfos.get(shuffleKey)
    if (files == null) null else files.get(fileName)
  }

  // The writer ignores delete failures and is destroyed only once, so check and retry here.
  private def ensureDfsFileDeleted(info: DiskFileInfo): Unit = {
    val fs = StorageManager.hadoopFs.get(info.getStorageType)
    val paths = Seq(
      info.getDfsPath,
      info.getDfsWriterSuccessPath,
      info.getDfsIndexPath,
      info.getDfsSortedPath)
    if (paths.exists(fs.exists)) {
      info.deleteAllFiles(fs)
      val remaining = paths.filter(fs.exists)
      if (remaining.nonEmpty) {
        logWarning(s"Failed to delete $remaining, keeping them for retry or shuffle expiry.")
        throw new IOException(s"Failed to delete $remaining")
      }
    }
  }

  private def removeFileInfo(shuffleKey: String, fileName: String): FileInfo = {
    val memoryShuffleMap = memoryFileInfos.get(shuffleKey)
    if (memoryShuffleMap != null) {
      val memoryFileInfo = memoryShuffleMap.remove(fileName)
      if (memoryFileInfo != null) {
        return memoryFileInfo
      }
    }

    var removed: DiskFileInfo = null
    diskFileInfos.computeIfPresent(
      shuffleKey,
      (_, files) => {
        removed = files.remove(fileName)
        if (workerGracefulShutdown && removed != null) {
          val committed = committedFileInfos.get(shuffleKey)
          if (committed != null) committed.remove(fileName, removed)
        }
        files
      })
    removed
  }

  def getFetchTimeMetric(file: File): TimeWindow = {
    if (diskInfos != null) {
      val diskInfo = diskInfos.get(DeviceInfo.getMountPoint(file.getAbsolutePath, diskInfos))
      if (diskInfo != null) {
        diskInfo.fetchTimeMetrics
      } else null
    } else null
  }

  def shuffleKeySet(): util.HashSet[String] = {
    val hashSet = new util.HashSet[String]()
    hashSet.addAll(diskFileInfos.keySet())
    // A shuffle can live only in memory files; decommission and graceful shutdown wait on it too.
    hashSet.addAll(memoryFileInfos.keySet())
    hashSet
  }

  def cleanFile(shuffleKey: String, fileName: String): Unit = {
    registeredFileInfo(shuffleKey, fileName) match {
      case info: DiskFileInfo if info.isHdfs =>
        // Untrack only after the delete succeeds, so a retry or shuffle expiry can still delete it.
        cleanFileInternal(shuffleKey, info, failOnHdfsDeleteError = true)
        removeFileInfo(shuffleKey, fileName)
      case _ =>
        cleanFileInternal(shuffleKey, removeFileInfo(shuffleKey, fileName))
    }
  }

  private[worker] def rollbackPartitionWriter(
      shuffleKey: String,
      fileName: String,
      writer: PartitionDataWriter): Unit = writer.synchronized {
    // Use the writer's current tier and only clean up the file owned by this reservation.
    if (registeredFileInfo(shuffleKey, fileName) eq writer.getCurrentFileInfo) {
      cleanFile(shuffleKey, fileName)
    }
  }

  def cleanFileInternal(
      shuffleKey: String,
      fileInfo: FileInfo,
      failOnHdfsDeleteError: Boolean = false): Boolean = {
    if (fileInfo == null) return false
    var isDfsExpired = false
    fileInfo match {
      case info: DiskFileInfo if pendingLocalChecks.containsKey(info) => return false
      case info: DiskFileInfo =>
        if (info.isHdfs) {
          isDfsExpired = true
          val hdfsFileWriter = hdfsWriters.remove(info.getFilePath)
          if (hdfsFileWriter != null) {
            hdfsFileWriter.destroy(new IOException(
              s"Destroy FileWriter $hdfsFileWriter caused by shuffle $shuffleKey expired."))
          }
          if (failOnHdfsDeleteError) ensureDfsFileDeleted(info)
        } else if (info.isS3) {
          isDfsExpired = true
          val s3FileWriter = s3Writers.get(info.getFilePath)
          if (s3FileWriter != null) {
            s3FileWriter.destroy(new IOException(
              s"Destroy FileWriter $s3FileWriter caused by shuffle $shuffleKey expired."))
            s3Writers.remove(info.getFilePath)
          }
        } else if (info.isOSS) {
          isDfsExpired = true
          val ossFileWriter = ossWriters.get(info.getFilePath)
          if (ossFileWriter != null) {
            ossFileWriter.destroy(new IOException(
              s"Destroy FileWriter $ossFileWriter caused by shuffle $shuffleKey expired."))
            ossWriters.remove(info.getFilePath)
          }
        } else if (info.isInstanceOf[LocalFileReservation]) {
          val workingDir =
            info.getFile.getParentFile.getParentFile.getParentFile
          val writers = workingDirWriters.get(workingDir)
          if (writers != null) {
            val fileWriter = writers.get(info.getFilePath)
            // A replacement can register at the same path. Construction and eviction install
            // the disk tier under the writer monitor after registering the writer.
            if (fileWriter != null && fileWriter.synchronized(fileWriter.getDiskFileInfo eq info)) {
              fileWriter.destroy(new IOException(
                s"Destroy FileWriter $fileWriter caused by shuffle $shuffleKey expired."))
              writers.remove(info.getFilePath, fileWriter)
            }
          }
        }
      case mInfo: MemoryFileInfo =>
        val memoryWriter = memoryWriters.remove(mInfo)
        if (memoryWriter != null) {
          memoryWriter.destroy(new IOException(
            s"Destroy FileWriter $memoryWriter caused by shuffle $shuffleKey expired."))
        }
        // A file without a registered writer still owns its buffer.
        StorageManager.releaseMemoryFile(mInfo)
      case _ =>
    }

    isDfsExpired
  }

  def cleanupExpiredShuffleKey(
      expiredShuffleKeys: util.HashSet[String],
      cleanDB: Boolean = true): Unit = {
    for {
      shuffleKey <- expiredShuffleKeys.asScala
      (appId, shuffleId) <- Utils.parseShuffleKeyForCleanup(shuffleKey)
    } {
      logInfo(s"Cleanup expired shuffle $shuffleKey.")
      s3ShuffleDirectories.remove(shuffleKey)
      retryDiscardedFiles(_.shuffleKey == shuffleKey)
      val removedFileInfos = detachDiskFiles(shuffleKey)
      if (removedFileInfos != null) {
        activeShuffleDirectories.remove(LocalFileReservation.directoryName(shuffleKey))
        val expireStorageTypes = mutable.Set[StorageInfo.Type]()
        removedFileInfos.asScala.foreach {
          case (_, fileInfo) =>
            if (cleanFileInternal(shuffleKey, fileInfo)) {
              expireStorageTypes.add(fileInfo.getStorageType)
            }
        }
        localDisksSnapshot().filter(canClean).foreach { diskInfo =>
          Option(diskOperators.get(diskInfo.mountPoint)).foreach { executor =>
            diskInfo.dirs.foreach(dir =>
              deleteShuffleDirectory(dir, appId, shuffleId, diskInfo, executor))
          }
        }
        expireStorageTypes.foreach(storageType => {
          try {
            val dir =
              if (storageType == StorageInfo.Type.HDFS) hdfsDir
              else if (storageType == StorageInfo.Type.OSS) ossDir
              else s3Dir
            StorageManager.hadoopFs.get(storageType).delete(
              new Path(new Path(dir, conf.workerWorkingDir), s"$appId/$shuffleId"),
              true)
          } catch {
            case e: Exception => logWarning(s"Clean expired $storageType shuffle failed.", e)
          }
        })
        if (workerGracefulShutdown && cleanDB) {
          persistCheckpoint(shuffleKey, saveCommittedFileInfoBySyncMethod, expired = true)
        }
      }
      if (memoryFileInfos.containsKey(shuffleKey)) {
        val memoryFileMaps = memoryFileInfos.remove(shuffleKey)
        memoryFileMaps.asScala.foreach(u => cleanFileInternal(shuffleKey, u._2))
      }
    }
  }

  @VisibleForTesting
  private[storage] val storageScheduler =
    ThreadUtils.newDaemonSingleThreadScheduledExecutor("worker-storage-manager-scheduler")

  // Disk operators may already be stopped. Keep writer cleanup independent of slow channel
  // closes on the same mount, and isolate both queues from failures on other mounts.
  private val deviceCleanupPools = new ConcurrentHashMap[String, ThreadPoolExecutor]()

  private def deferCleanup(name: String, task: Runnable): Unit = {
    val pool = deviceCleanupPools.computeIfAbsent(
      name,
      prefix => ThreadUtils.newDaemonCachedThreadPool(prefix, 2))
    if (storageScheduler.isShutdown) ThreadPoolSource.unregisterSource(name)
    pool.execute(() => Utils.tryLogNonFatalError(task.run()))
  }

  private[storage] def deferWriterCleanup(mount: String, task: Runnable): Unit =
    deferCleanup(s"worker-writer-cleanup-$mount", task)

  private[storage] def deferClose(mount: String, task: Runnable): Unit =
    deferCleanup(s"worker-storage-file-closer-$mount", task)

  storageScheduler.scheduleWithFixedDelay(
    new Runnable {
      override def run(): Unit = {
        try {
          // Clean up dirs which it's application is expired.
          cleanupExpiredAppDirs(System.currentTimeMillis() - storageExpireDirTimeout)
        } catch {
          case exception: Exception =>
            logWarning(s"Cleanup expired shuffle data exception: ${exception.getMessage}")
        }
      }
    },
    0,
    30,
    TimeUnit.MINUTES)

  private[worker] def cleanupExpiredAppDirs(expireDuration: Long): Unit = {
    // Expired shuffles are no longer reported in heartbeats. Retry their failed rollbacks here.
    retryDiscardedFiles(entry =>
      !entry.fileInfo.isDFS && !diskFileInfos.containsKey(entry.shuffleKey) &&
        Utils.parseShuffleKeyForCleanup(entry.shuffleKey).isDefined)
    val candidates = localDisksSnapshot()
      .filter(canClean)
      .flatMap { diskInfo =>
        Option(diskOperators.get(diskInfo.mountPoint)).toList.flatMap { executor =>
          diskInfo.dirs.flatMap(dir => Option(dir.listFiles()).toList.flatten)
            .filter(dir =>
              Files.isDirectory(dir.toPath, LinkOption.NOFOLLOW_LINKS) &&
                dir.lastModified() < expireDuration)
            .map(dir => (dir, executor))
        }
      }
    applicationDirectoryCleanup.submit(
      candidates,
      expireDuration,
      shuffleKeySet().asScala.iterator.map(key => Utils.splitShuffleKey(key)._1).toSet ++
        activeAppFileCreations.keySet) { dir =>
      localFileLocks.withApplicationCleanup(dir.getParentFile, dir.getName) {
        deleteDirectoryWithRetry(dir.getParentFile, dir)
      }
    }
  }

  private def availableLocalWorkingDir(
      appId: String,
      suggestedMountPoint: String,
      dirs: List[File]): File = {
    val preferred = dirs(getNextIndex % dirs.size)
    if (!applicationDirectoryCleanup.isDeleting(new File(preferred, appId))) preferred
    else {
      // Refresh health on every wake-up. A disk can fail while its directory is being deleted.
      def candidates: List[File] = {
        val healthyDirs = healthyLocalWorkingDirs()
        (dirs.filter(healthyDirs.contains) ++ healthyDirs).distinct.map(dir => new File(dir, appId))
      }
      applicationDirectoryCleanup.awaitAvailableDirectory(candidates, applicationDirectoryWaitNanos)
        .map(_.getParentFile)
        .getOrElse {
          if (healthyLocalWorkingDirs().isEmpty) {
            throw new IOException(s"No available disks! suggested mountPoint $suggestedMountPoint")
          }
          throw new IOException(
            s"Timed out waiting for a local working directory for $appId during cleanup")
        }
    }
  }

  private def startApplicationFileCreation(appId: String): Unit =
    applicationDirectoryLock.synchronized {
      applicationDirectoryCleanup.cancelPending(appId)
      activeAppFileCreations(appId) = activeAppFileCreations.getOrElse(appId, 0) + 1
    }

  private def finishApplicationFileCreation(appId: String): Unit =
    applicationDirectoryLock.synchronized {
      val remaining = activeAppFileCreations(appId) - 1
      if (remaining == 0) activeAppFileCreations -= appId
      else activeAppFileCreations(appId) = remaining
    }

  private def withApplicationFileCreation[T](appId: String)(create: => T): T = {
    startApplicationFileCreation(appId)
    try create
    finally finishApplicationFileCreation(appId)
  }

  private def registerRemoteFile(
      appId: String,
      shuffleKey: String,
      fileName: String,
      fileInfo: DiskFileInfo): Unit = applicationDirectoryLock.synchronized {
    applicationDirectoryCleanup.cancelPending(appId)
    registerDiskFile(shuffleKey, fileName, fileInfo)
  }

  private def deleteShuffleDirectory(
      root: File,
      appId: String,
      shuffleId: Int,
      disk: DiskInfo,
      threadPool: ThreadPoolExecutor): Unit = {
    val dir = new File(root, s"$appId/$shuffleId")
    try threadPool.execute(new Runnable {
      override def run(): Unit = {
        try {
          // Skip unused roots without creating a working directory to acquire its lock.
          if (!canClean(disk) || !Files.isDirectory(
              dir.getParentFile.toPath,
              LinkOption.NOFOLLOW_LINKS)) return
          localFileLocks.shuffle(root, appId, shuffleId).withCleanup {
            // A new reservation can win the lock before an old cleanup task runs.
            val key = LocalFileReservation.directoryName(Utils.makeShuffleKey(appId, shuffleId))
            if (canClean(disk) && !activeShuffleDirectories.contains(key)) {
              deleteDirectoryWithRetry(root, dir)
            }
          }
        } catch {
          case NonFatal(e) => logWarning(s"Failed to clean shuffle directory $dir", e)
        }
      }
    })
    catch {
      case e: RejectedExecutionException =>
        logDebug(s"Disk cleaner stopped before scheduling cleanup for $dir.", e)
    }
  }

  private def deleteDirectoryWithRetry(root: File, dir: File): Unit = {
    var retryCount = 0
    var deleteSuccess = false
    while (!deleteSuccess && retryCount <= 3) {
      try {
        if (LocalShuffleFileOperations.cleanupDirectoryExists(root.toPath, dir.toPath)) {
          FileUtils.deleteDirectory(dir)
        }
        // FileUtils also returns normally when it cannot traverse a parent directory.
        if (!Files.notExists(dir.toPath, LinkOption.NOFOLLOW_LINKS)) {
          throw new IOException(s"Cannot confirm deletion of $dir")
        }
        deleteSuccess = true
      } catch {
        case e: LocalShuffleFileOperations.InvalidStoragePathException =>
          logWarning(s"Skipping invalid cleanup directory $dir.", e)
          return
        case e: IOException =>
          retryCount += 1
          if (retryCount > 3) logWarning(s"Failed to delete directory $dir", e)
      }
    }
    // Once the directory is gone, a retry could refer to an unrelated new reservation.
    if (deleteSuccess && !undeletedDiscardedFiles.isEmpty) {
      val directory = dir.toPath.toAbsolutePath
      undeletedDiscardedFiles.asScala.foreach { case (path, entry) =>
        if (!entry.fileInfo.isDFS && entry.fileInfo.getFile.toPath.startsWith(directory)) {
          undeletedDiscardedFiles.remove(path, entry)
        }
      }
    }
  }

  private def checkIfWorkingDirCleaned: Boolean = {
    var retryTimes = 0
    val workerCheckFileCleanTimeout = conf.workerCheckFileCleanTimeout
    val appIds = shuffleKeySet().asScala.map(key =>
      LocalFileReservation.directoryName(Utils.splitShuffleKey(key)._1))
    while (retryTimes < conf.workerCheckFileCleanMaxRetries) {
      val localCleaned =
        !localDisksSnapshot().filter(_.status != DiskStatus.IO_HANG).exists { diskInfo =>
          diskInfo.dirs.exists {
            case workingDir if workingDir.exists() =>
              // Don't check appDirs that store information in the fileInfos
              // An unavailable disk must not abort startup after loading the other checkpoints.
              Option(workingDir.listFiles()).exists(_.exists(appDir =>
                Files.isDirectory(appDir.toPath, LinkOption.NOFOLLOW_LINKS) &&
                  !appIds.contains(LocalFileReservation.directoryName(appDir.getName))))
            case _ =>
              false
          }
        }
      val dfsCleaned = hadoopFs == null || hadoopFs.asScala.forall {
        case (storageType, fs) =>
          val dfsDir =
            if (storageType == StorageInfo.Type.HDFS)
              hdfsDir
            else if (storageType == StorageInfo.Type.OSS) ossDir
            else s3Dir
          try {
            val dfsWorkPath = new Path(dfsDir, conf.workerWorkingDir)
            // DFS path not exist when first time initialize
            !fs.exists(dfsWorkPath) || !fs.listFiles(dfsWorkPath, false).hasNext
          } catch {
            case t: Throwable =>
              // When DFS is not accessible, assume it's cleaned
              logError("checkIfWorkingDirCleaned failed.", t)
              true
          }
        case _ =>
          true
      }
      if (localCleaned && dfsCleaned) {
        return true
      }
      retryTimes += 1
      if (retryTimes < conf.workerCheckFileCleanMaxRetries) {
        logInfo(s"Working directory's files have not been cleaned up completely, " +
          s"will start ${retryTimes + 1}th attempt after $workerCheckFileCleanTimeout milliseconds.")
      }
      Thread.sleep(workerCheckFileCleanTimeout)
    }
    false
  }

  def close(exitKind: Int): Unit = {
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
    if (db != null) {
      if (exitKind == CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN) {
        try {
          saveAllMemoryStorageFileInfosToDB()
          saveAllCommittedFileInfosToDB()
          db.close()
        } catch {
          case exception: Exception =>
            logError("Store recover data to DB failed.", exception)
        }
      } else {
        if (db != null) {
          db.close()
          new File(conf.workerGracefulShutdownRecoverPath, RECOVERY_FILE_NAME).delete()
        }
      }
    }
    if (CollectionUtils.isNotEmpty(diskOperators)) {
      if (exitKind != CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN) {
        cleanupExpiredShuffleKey(shuffleKeySet(), false)
      }
      ThreadUtils.parmap(
        diskOperators.asScala.toMap,
        "ShutdownDiskOperators",
        diskOperators.size()) { entry =>
        ThreadUtils.shutdown(
          entry._2,
          conf.workerGracefulShutdownFlusherShutdownTimeoutMs.milliseconds)
      }
    }
    if (null != deviceMonitor) {
      deviceMonitor.close()
    }
    storageScheduler.shutdown()
    // A final writer cleanup can still submit a close. Let these daemon threads time out
    // after draining, but release the metrics references to their pools.
    deviceCleanupPools.keySet().asScala.foreach(ThreadPoolSource.unregisterSource)

    if (s3MultipartUploadHandlerSharedState != null)
      s3MultipartUploadHandlerSharedState.close()
  }

  private def flushFileWriters(): Unit = {
    workingDirWriters.forEach(new BiConsumer[File, ConcurrentHashMap[String, PartitionDataWriter]] {
      override def accept(
          t: File,
          writers: ConcurrentHashMap[String, PartitionDataWriter]): Unit = {
        flushOnMemoryPressure(writers)
      }
    })
    flushOnMemoryPressure(hdfsWriters)
    flushOnMemoryPressure(s3Writers, sealUnflushable = true)
    flushOnMemoryPressure(ossWriters, sealUnflushable = true)
  }

  // S3 and OSS writers being closed by sealInBackground.
  private val sealingWriters = ConcurrentHashMap.newKeySet[PartitionDataWriter]()
  private lazy val sealPool = ThreadUtils.newDaemonCachedThreadPool("worker-dfs-sealer", 8)

  private def flushOnMemoryPressure(
      writers: ConcurrentHashMap[String, PartitionDataWriter],
      sealUnflushable: Boolean = false): Unit = {
    writers.forEach(new BiConsumer[String, PartitionDataWriter] {
      override def accept(file: String, writer: PartitionDataWriter): Unit = {
        if (writer.getException == null) {
          try {
            writer.flushOnMemoryPressure()
            if (sealUnflushable && writer.holdsUnflushablePart && pushesPaused()) {
              sealInBackground(writer)
            }
          } catch {
            case t: Throwable =>
              logError(
                s"FileWrite of $writer faces unexpected exception when flush on memory pressure.",
                t)
          }
        } else {
          logWarning(s"Skip flushOnMemoryPressure because ${writer.getFlusher} " +
            s"has error: ${writer.getException.getMessage}")
        }
      }
    })
  }

  @VisibleForTesting
  private[storage] var pushesPaused: () => Boolean =
    () => MemoryManager.instance.servingState != MemoryManager.ServingState.NONE_PAUSED

  // A buffer below the minimum part size stays in memory until the file is closed. With pushes
  // paused no push can fill it, so close the file off the trim thread to release the memory.
  private def sealInBackground(writer: PartitionDataWriter): Unit = {
    if (sealingWriters.add(writer)) {
      try {
        sealPool.submit(new Runnable {
          override def run(): Unit = {
            try {
              if (writer.sealIfUnflushable()) {
                logInfo(s"Closed $writer under memory pressure, its buffer is below the " +
                  "minimum part size. Its pushes get HARD_SPLIT from now on.")
              }
            } catch {
              case t: Throwable => logError(s"Failed to close $writer under memory pressure.", t)
            } finally {
              sealingWriters.remove(writer)
            }
          }
        })
      } catch {
        case e: RejectedExecutionException =>
          sealingWriters.remove(writer)
          logWarning(s"Cannot close $writer under memory pressure.", e)
      }
    }
  }

  override def onPause(moduleName: String): Unit = {}

  override def onResume(moduleName: String): Unit = {}

  override def onTrim(): Unit = {
    logInfo(s"Trigger ${this.getClass.getCanonicalName} trim action")
    try {
      flushFileWriters()
      Thread.sleep(conf.workerDirectMemoryTrimFlushWaitInterval)
    } catch {
      case e: Exception =>
        logError(s"Trigger ${this.getClass.getCanonicalName} trim failed.", e)
    }
  }

  def updateDiskInfos(): Unit = this.synchronized {
    localDisksSnapshot()
      .filter(diskInfo =>
        diskInfo.status != DiskStatus.IO_HANG && diskInfo.status != DiskStatus.READ_OR_WRITE_FAILURE)
      .foreach {
        diskInfo =>
          val totalUsage = diskInfo.dirs.map { dir =>
            val writers = workingDirWriters.get(dir)
            if (writers != null) {
              writers.synchronized {
                writers.values.asScala.iterator.map { writer =>
                  val info = writer.getDiskFileInfo
                  if (info == null) 0L else info.getFileLength
                }.sum
              }
            } else {
              0
            }
          }.sum

          try {
            val (fileSystemReportedUsableSpace, fileSystemReportedTotalSpace) =
              getFileSystemReportedSpace(diskInfo.mountPoint)
            val actualReserveSize =
              DiskUtils.getActualReserveSize(
                fileSystemReportedTotalSpace,
                diskReserveSize,
                diskReserveRatio)
            val workingDirUsableSpace =
              Math.min(
                diskInfo.configuredUsableSpace - totalUsage,
                fileSystemReportedUsableSpace - actualReserveSize)
            val usableSpace = Math.max(workingDirUsableSpace, 0)
            logDebug(
              s"Update diskInfo:${diskInfo.mountPoint} workingDirUsableSpace:$workingDirUsableSpace fileMeta:$fileSystemReportedUsableSpace " +
                s"configuredUsableSpace:${diskInfo.configuredUsableSpace} totalUsage:$totalUsage totalSpace:$fileSystemReportedTotalSpace " +
                s"actualReserveSize:$actualReserveSize usableSpace:$usableSpace")
            diskInfo.setUsableSpace(usableSpace)
            diskInfo.setTotalSpace(fileSystemReportedTotalSpace)
          } catch {
            case t: Throwable =>
              logError(s"Update diskInfo:${diskInfo.mountPoint} failed.", t)
          }
          diskInfo.updateFlushTime()
          diskInfo.updateFetchTime()
      }
    logInfo(s"Updated diskInfos:\n${localDisksSnapshot().mkString("\n")}")
  }

  def getFileSystemReportedSpace(mountPoint: String): (Long, Long) = {
    val fileStore = Files.getFileStore(Paths.get(mountPoint))
    val fileSystemReportedUsableSpace = fileStore.getUsableSpace
    val fileSystemReportedTotalSpace = fileStore.getTotalSpace
    (fileSystemReportedUsableSpace, fileSystemReportedTotalSpace)
  }

  def userResourceConsumptionSnapshot(): Map[UserIdentifier, ResourceConsumption] = {
    diskFileInfos.synchronized {
      // shuffleId -> (fileName -> fileInfo)
      diskFileInfos
        .asScala
        .toList
        .flatMap { case (shuffleKey, fileInfoMaps) =>
          // userIdentifier -> fileInfo
          fileInfoMaps.values().asScala.map { fileInfo =>
            (fileInfo.getUserIdentifier, (Utils.splitShuffleKey(shuffleKey)._1, fileInfo))
          }
        }
        // userIdentifier -> List((userIdentifier, (applicationId, fileInfo))))
        .groupBy(_._1)
        .mapValues { userWithFileInfoList =>
          // collect resource consumed by each user on this worker
          val subResourceConsumption = userWithFileInfoList.map(_._2).groupBy(_._1).map {
            case (applicationId, appWithFileInfoList) =>
              (applicationId, resourceConsumption(appWithFileInfoList.map(_._2)))
          }
          subResourceConsumption.values.foldLeft(ResourceConsumption(0, 0, 0, 0))(_ add _)
            .withSubResourceConsumptions(subResourceConsumption.asJava)
        }.toMap
    }
  }

  def resourceConsumption(
      fileInfos: List[DiskFileInfo],
      subResourceConsumptions: util.Map[String, ResourceConsumption] = null)
      : ResourceConsumption = {
    val diskFileInfos = fileInfos.filter(!_.isDFS)
    val hdfsFileInfos = fileInfos.filter(_.isHdfs)
    val s3FileInfos = fileInfos.filter(_.isS3)
    val ossFileInfos = fileInfos.filter(_.isOSS)
    ResourceConsumption(
      diskFileInfos.map(_.getFileLength).sum,
      diskFileInfos.size,
      hdfsFileInfos.map(_.getFileLength).sum,
      hdfsFileInfos.size,
      subResourceConsumptions,
      s3FileInfos.map(_.getFileLength).sum,
      s3FileInfos.size,
      ossFileInfos.map(_.getFileLength).sum,
      ossFileInfos.size)
  }

  def notifyFileInfoCommitted(
      shuffleKey: String,
      fileName: String,
      fileInfo: DiskFileInfo): Unit = {
    if (workerGracefulShutdown) {
      // A close can finish after expiry or after a new writer has reused this name.
      diskFileInfos.computeIfPresent(
        shuffleKey,
        (_, files) => {
          if (files.get(fileName) eq fileInfo) {
            committedFileInfos.computeIfAbsent(
              shuffleKey,
              _ => JavaUtils.newConcurrentHashMap[String, DiskFileInfo]()).put(fileName, fileInfo)
          }
          files
        })
    }
  }

  def getActiveShuffleSize: Long = {
    diskFileInfos.values().asScala.map(_.values().asScala.map(_.getFileLength).sum).sum
  }

  def getActiveShuffleFileCount: Long = {
    diskFileInfos.asScala.values.map(_.size()).sum
  }

  def createFile(
      partitionDataWriterContext: PartitionDataWriterContext,
      useMemoryShuffle: Boolean): (MemoryFileInfo, Flusher, DiskFileInfo, File) = {
    logDebug(
      s"create file for ${partitionDataWriterContext.getShuffleKey} ${partitionDataWriterContext.getPartitionLocation.getFileName}")
    val location = partitionDataWriterContext.getPartitionLocation
    if (useMemoryShuffle
      && location.getStorageInfo.memoryAvailable()
      && MemoryManager.instance().memoryFileStorageAvailable()) {
      logDebug(s"Create memory file for ${partitionDataWriterContext.getShuffleKey} ${partitionDataWriterContext.getPartitionLocation.getFileName}")
      (
        createMemoryFileInfo(
          partitionDataWriterContext.getAppId,
          partitionDataWriterContext.getShuffleId,
          location.getFileName,
          partitionDataWriterContext.getUserIdentifier,
          partitionDataWriterContext.getPartitionType,
          partitionDataWriterContext.isPartitionSplitEnabled),
        null,
        null,
        null)
    } else if (location.getStorageInfo.localDiskAvailable() || location.getStorageInfo.HDFSAvailable()
      || location.getStorageInfo.S3Available() || location.getStorageInfo.OSSAvailable()) {
      logDebug(s"create non-memory file for ${partitionDataWriterContext.getShuffleKey} ${partitionDataWriterContext.getPartitionLocation.getFileName}")
      val createDiskFileResult = createDiskFile(
        location,
        partitionDataWriterContext.getAppId,
        partitionDataWriterContext.getShuffleId,
        location.getFileName,
        partitionDataWriterContext.getUserIdentifier,
        partitionDataWriterContext.getPartitionType,
        partitionDataWriterContext.isPartitionSplitEnabled)
      (null, createDiskFileResult._1, createDiskFileResult._2, createDiskFileResult._3)
    } else {
      (null, null, null, null)
    }
  }

  def createMemoryFileInfo(
      appId: String,
      shuffleId: Int,
      fileName: String,
      userIdentifier: UserIdentifier,
      partitionType: PartitionType,
      partitionSplitEnabled: Boolean): MemoryFileInfo = withApplicationFileCreation(appId) {
    val fileMeta = partitionType match {
      case PartitionType.REDUCE =>
        new ReduceFileMeta(conf.shuffleChunkSize)
      case PartitionType.MAP =>
        new MapFileMeta()
    }
    val shuffleKey = Utils.makeShuffleKey(appId, shuffleId)
    val memoryFileInfo =
      new MemoryFileInfo(
        userIdentifier,
        partitionSplitEnabled,
        fileMeta)
    logDebug(s"create memory file for ${shuffleKey} ${fileName} and put it int memoryFileInfos")
    memoryFileInfos.computeIfAbsent(shuffleKey, memoryFileInfoMapFunc).put(
      fileName,
      memoryFileInfo)
    memoryFileInfo
  }

  /**
   * @return (Flusher,DiskFileInfo,workingDir)
   */
  def createDiskFile(
      location: PartitionLocation,
      appId: String,
      shuffleId: Int,
      fileName: String,
      userIdentifier: UserIdentifier,
      partitionType: PartitionType,
      partitionSplitEnabled: Boolean,
      overrideStorageType: StorageInfo.Type = null): (Flusher, DiskFileInfo, File) = {
    Utils.validateApplicationId(appId)
    Utils.validateShuffleFileName(fileName)
    val suggestedMountPoint = location.getStorageInfo.getMountPoint

    val storageType =
      if (overrideStorageType != null)
        overrideStorageType
      else location.getStorageInfo.getType

    var retryCount = 0
    var exception: IOException = null
    val shuffleKey = Utils.makeShuffleKey(appId, shuffleId)
    while (retryCount < conf.workerCreateWriterMaxAttempts) {
      val diskInfo = diskInfos.get(suggestedMountPoint)
      val dirs =
        if (diskInfo != null && diskInfo.isHealthy) {
          diskInfo.dirs
        } else {
          if (suggestedMountPoint.isEmpty) {
            logDebug(s"Location suggestedMountPoint is not set, return all healthy working dirs.")
          } else if (diskInfo == null) {
            // DEBUG, as an eviction retries every few milliseconds. The device monitor logs disk errors.
            logDebug(s"Disk info not found for suggestedMountPoint $suggestedMountPoint, return all healthy " +
              s"working dirs.")
          } else {
            logDebug(s"Disk(${diskInfo.mountPoint}) unavailable for $suggestedMountPoint, return all healthy" +
              s" working dirs.")
          }
          healthyLocalWorkingDirs()
        }
      if (dirs.isEmpty && hdfsFlusher.isEmpty && s3Flusher.isEmpty && ossFlusher.isEmpty) {
        throw new IOException(s"No available disks! suggested mountPoint $suggestedMountPoint")
      }

      if (storageType == Type.HDFS && location.getStorageInfo.HDFSAvailable()) {
        val shuffleDir =
          new Path(new Path(hdfsDir, conf.workerWorkingDir), s"$appId/$shuffleId")
        FileSystem.mkdirs(
          StorageManager.hadoopFs.get(StorageInfo.Type.HDFS),
          shuffleDir,
          hdfsPermission)
        val hdfsFilePath = new Path(shuffleDir, fileName).toString
        val hdfsFileInfo = new DiskFileInfo(
          userIdentifier,
          partitionSplitEnabled,
          getFileMeta(partitionType, s"hdfs", conf.shuffleChunkSize),
          hdfsFilePath,
          StorageInfo.Type.HDFS)
        registerRemoteFile(appId, shuffleKey, fileName, hdfsFileInfo)
        return (hdfsFlusher.get, hdfsFileInfo, null)
      } else if (storageType == Type.S3 && location.getStorageInfo.S3Available()) {
        val shuffleDir =
          new Path(new Path(s3Dir, conf.workerWorkingDir), s"$appId/$shuffleId")
        ensureS3DirectoryForShuffleKey(appId, shuffleId)
        val s3FilePath = new Path(shuffleDir, fileName).toString
        val s3FileInfo = new DiskFileInfo(
          userIdentifier,
          partitionSplitEnabled,
          new ReduceFileMeta(conf.shuffleChunkSize),
          s3FilePath,
          StorageInfo.Type.S3)
        registerRemoteFile(appId, shuffleKey, fileName, s3FileInfo)
        return (s3Flusher.get, s3FileInfo, null)
      } else if (storageType == Type.OSS && location.getStorageInfo.OSSAvailable()) {
        val shuffleDir =
          new Path(new Path(ossDir, conf.workerWorkingDir), s"$appId/$shuffleId")
        FileSystem.mkdirs(
          StorageManager.hadoopFs.get(StorageInfo.Type.OSS),
          shuffleDir,
          hdfsPermission)
        val ossFilePath = new Path(shuffleDir, fileName).toString
        val ossFileInfo = new DiskFileInfo(
          userIdentifier,
          partitionSplitEnabled,
          new ReduceFileMeta(conf.shuffleChunkSize),
          ossFilePath,
          StorageInfo.Type.OSS)
        registerRemoteFile(appId, shuffleKey, fileName, ossFileInfo)
        return (ossFlusher.get, ossFileInfo, null)
      } else if (dirs.nonEmpty && location.getStorageInfo.localDiskAvailable()) {
        startApplicationFileCreation(appId)
        try {
          val dir = availableLocalWorkingDir(appId, suggestedMountPoint, dirs)
          val mountPoint = DeviceInfo.getMountPoint(dir.getAbsolutePath, mountPoints)
          val file = new File(new File(dir, s"$appId/$shuffleId"), fileName)
          val filePath = file.getAbsolutePath
          try {
            retryDeleteDiscardedFile(filePath)
            val fileMeta = getFileMeta(partitionType, mountPoint, conf.shuffleChunkSize)
            val directory = localFileLocks.shuffle(dir, appId, shuffleId)
            val reserved = directory.withReservation {
              // A retry can skip an unavailable disk. Don't let an old rollback claim
              // the name of a new file if the disk recovers before we get the lock.
              if (undeletedDiscardedFiles.containsKey(filePath)) {
                throw new FileAlreadyExistsException(filePath, null, "Rollback still pending")
              }
              // The selected disk may have failed while we waited for cleanup.
              Option(diskInfos.get(mountPoint)).filter(d => d.synchronized(d.isHealthy)).map {
                disk =>
                  val info = new LocalFileReservation(
                    userIdentifier,
                    partitionSplitEnabled,
                    fileMeta,
                    filePath,
                    disk,
                    dir,
                    directory)
                  registerDiskFile(shuffleKey, fileName, info)
                  info
              }
            }
            reserved match {
              case Some(info) =>
                logInfo(s"created file at $filePath")
                return (localFlushers.get(mountPoint), info, dir)
              case None =>
                exception =
                  new IOException(s"Disk $mountPoint became unavailable during reservation")
            }
          } catch {
            // StoragePolicy logs the failure, or aggregates it for an eviction.
            case fe: FileAlreadyExistsException =>
              logDebug("Failed to create fileWriter because of existed file", fe)
              throw fe
            case invalid: LocalShuffleFileOperations.InvalidStoragePathException => throw invalid
            case interrupted: InterruptedException => throw interrupted
            case t: Throwable =>
              logDebug(
                s"Create FileWriter for ${file.getAbsolutePath} of mount $mountPoint " +
                  s"failed, report to DeviceMonitor",
                t)
              deviceMonitor.reportNonCriticalError(
                mountPoint,
                new IOException(t),
                DiskStatus.READ_OR_WRITE_FAILURE)
              throw t
          }
        } finally finishApplicationFileCreation(appId)
      } else {
        exception = new IOException("No storage available for location:" + location.toString)
      }
      retryCount += 1
    }
    throw exception
  }

  def startDeviceMonitor(): Unit = {
    deviceMonitor.startCheck()
  }

  private def getFileMeta(
      partitionType: PartitionType,
      mountPoint: String,
      chunkSize: Long): FileMeta = {
    partitionType match {
      case PartitionType.REDUCE => new ReduceFileMeta(chunkSize)
      case PartitionType.MAP =>
        val mapFileMeta = new MapFileMeta()
        if (mountPoint != null) {
          mapFileMeta.setMountPoint(mountPoint)
        }
        mapFileMeta
    }
  }

  private def handleDbDeleteFailure(exception: Exception, shuffleKey: String): Unit = {
    dbDeleteFailurePolicy match {
      case "EXIT" =>
        logError("Triggering graceful shutdown due to DB delete failure")
        System.exit(-1)
      case "IGNORE" =>
        logWarning(s"DB delete failed for shuffle key $shuffleKey, but ignoring error and continuing execution")
      case "THROW" | _ =>
        throw exception
    }
  }
}

object StorageManager extends Logging {

  /** Releases the buffer of a memory file and its bytes in the memory file storage, only once. */
  private[storage] def releaseMemoryFile(fileInfo: MemoryFileInfo): Unit = {
    val releasedBytes = fileInfo.releaseMemoryBuffers()
    Option(MemoryManager.instance()).foreach(_.releaseMemoryFileStorage(releasedBytes))
  }

  private[storage] def canClean(disk: DiskInfo): Boolean =
    disk != null && disk.synchronized {
      disk.status == DiskStatus.HEALTHY || disk.status == DiskStatus.HIGH_DISK_USAGE
    }

  var hadoopFs: util.Map[StorageInfo.Type, FileSystem] = _

  final private[worker] case class DiscardedFile(shuffleKey: String, fileInfo: DiskFileInfo) {
    def deleteOrKeep(manager: StorageManager, failOnError: Boolean = true): Unit = fileInfo match {
      case local: LocalFileReservation =>
        // A creator or a device notification may be waiting for this writer.
        if (Thread.currentThread().isInterrupted || !canClean(local.disk) ||
          !local.tryRollback(deleteNow(manager, failOnError))) {
          manager.deferRollback(this)
        }
      case _ => synchronized(deleteNow(manager, failOnError))
    }

    private def deleteNow(manager: StorageManager, failOnError: Boolean): Unit = {
      try delete()
      catch {
        case NonFatal(e) =>
          manager.keepUndeletedDiscardedFile(this)
          val path = e match {
            case fs: java.nio.file.FileSystemException if fs.getFile != null => fs.getFile
            case _ => fileInfo.getFilePath
          }
          logWarning(s"Failed to delete discarded file $path, will retry later.", e)
          if (failOnError) throw new IOException(s"Failed to delete discarded file $path", e)
      }
    }

    def delete(): Unit = {
      if (fileInfo.isDFS) {
        val fs = hadoopFs.get(fileInfo.getStorageType)
        fileInfo.deleteAllFiles(fs)
        if (fs.exists(fileInfo.getDfsPath)) {
          throw new IOException(s"Failed to delete discarded file ${fileInfo.getFilePath}")
        }
      } else {
        LocalFileReservation.requireReservation(fileInfo).deleteOwnedFiles()
      }
    }
  }
}
