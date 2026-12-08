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
import java.nio.file.{FileAlreadyExistsException, Files, Paths}
import java.util
import java.util.concurrent.{ConcurrentHashMap, Executor, ScheduledExecutorService, ThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import java.util.function.{BiConsumer, IntUnaryOperator}

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.concurrent.duration._
import scala.util.control.NonFatal

import com.google.common.annotations.VisibleForTesting
import io.netty.buffer.ByteBufAllocator
import org.apache.commons.io.FileUtils
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.hadoop.fs.permission.FsPermission

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.exception.CelebornException
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.meta.{DeviceInfo, DiskFileInfo, DiskInfo, DiskStatus, FileInfo, FileMeta, MapFileMeta, MemoryFileInfo, ReduceFileMeta, TimeWindow}
import org.apache.celeborn.common.metrics.source.{AbstractSource, ThreadPoolSource}
import org.apache.celeborn.common.network.util.{NettyUtils, TransportConf}
import org.apache.celeborn.common.protocol.{PartitionLocation, PartitionSplitMode, PartitionType, StorageInfo}
import org.apache.celeborn.common.protocol.StorageInfo.Type
import org.apache.celeborn.common.quota.ResourceConsumption
import org.apache.celeborn.common.util.{CelebornExitKind, CelebornHadoopUtils, CollectionUtils, DiskUtils, JavaUtils, PbSerDeUtils, SecureLocalFileOperations, ThreadUtils, Utils}
import org.apache.celeborn.common.util.SecureLocalFileOperations.InvalidStoragePathException
import org.apache.celeborn.service.deploy.worker._
import org.apache.celeborn.service.deploy.worker.memory.MemoryManager
import org.apache.celeborn.service.deploy.worker.memory.MemoryManager.MemoryPressureListener
import org.apache.celeborn.service.deploy.worker.shuffledb.{DB, DBBackend, DBProvider}
import org.apache.celeborn.service.deploy.worker.storage.StorageManager.{hadoopFs, UndeletedFile}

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

  private val diskFileInfoMapFunc =
    new java.util.function.Function[String, ConcurrentHashMap[String, DiskFileInfo]]() {
      override def apply(key: String): ConcurrentHashMap[String, DiskFileInfo] =
        JavaUtils.newConcurrentHashMap()
    }

  // (filePath->UndeletedFile) discarded files that could not be deleted. Deleted again before
  // their path is reused, or when their shuffle expires.
  private val undeletedDiscardedFiles =
    JavaUtils.newConcurrentHashMap[String, UndeletedFile]()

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

  private val configuredWorkingDirs = conf.workerBaseDirs.map {
    case (workdir, maxSpace, flusherThread, storageType) =>
      (new File(workdir, conf.workerWorkingDir), maxSpace, flusherThread, storageType)
  }

  private val unavailableAtStartup = mutable.ListBuffer.empty[File]
  private val recoveryOnlyDirs = ConcurrentHashMap.newKeySet[File]()
  private val pendingLocalCleanups = ConcurrentHashMap.newKeySet[(String, File)]()
  private val pendingDfsCleanups = ConcurrentHashMap.newKeySet[(String, StorageInfo.Type)]()

  private def checkWorkingDirectory(root: java.nio.file.Path): Unit = {
    SecureLocalFileOperations.checkStorageDirectory(root)
    if (!Files.isWritable(root) || !Files.isExecutable(root)) {
      throw new IOException(s"Working directory $root is not writable and searchable")
    }
  }

  // (deviceName -> deviceInfo) and (mount point -> diskInfo)
  val (deviceInfos, diskInfos) = {
    if (configuredWorkingDirs.isEmpty && remoteStorageDirs.forall(_.isEmpty)) {
      throw new IOException("Empty working directory configuration!")
    }

    var unsupportedProvider
        : Option[SecureLocalFileOperations.UnsupportedStorageDirectoryException] =
      None
    val usableDirs = configuredWorkingDirs.filter { case (dir, _, _, _) =>
      try {
        checkWorkingDirectory(Files.createDirectories(dir.toPath))
        true
      } catch {
        case e: SecureLocalFileOperations.UnsupportedStorageDirectoryException =>
          if (unsupportedProvider.isEmpty) unsupportedProvider = Some(e)
          unavailableAtStartup += dir
          logWarning(s"Excluding unsupported local working directory $dir.", e)
          false
        case e: IOException =>
          unavailableAtStartup += dir
          logWarning(s"Excluding unavailable local working directory $dir.", e)
          false
      }
    }
    if (usableDirs.isEmpty && remoteStorageDirs.forall(_.isEmpty)) {
      unsupportedProvider.foreach(e => throw e)
      throw new IOException("No usable worker storage directories")
    }
    DeviceInfo.getDeviceAndDiskInfos(usableDirs, conf)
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
  private val localRootAliases = JavaUtils.newConcurrentHashMap[String, File]()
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
  // Keep unreadable checkpoints in committedFileInfos. Only validated entries enter diskFileInfos.
  private class PendingRecovery(
      files: ConcurrentHashMap[String, DiskFileInfo],
      expiredAtStartup: Boolean) {
    val remaining = new ConcurrentHashMap[String, DiskFileInfo](files)
    @volatile var expired = expiredAtStartup
  }
  private val pendingRecovery = JavaUtils.newConcurrentHashMap[String, PendingRecovery]()

  private def expiredRecoveryKey(key: String): Array[Byte] =
    s"EXPIRED-SHUFFLE-KEY;$key".getBytes(StandardCharsets.UTF_8)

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
            committedFileInfos.asScala.foreach { case (shuffleKey, files) =>
              saveCommittedShuffle(shuffleKey, files, saveCommittedFileInfoBySyncMethod)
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
      val itr = db.iterator
      try {
        itr.seek(SHUFFLE_KEY_PREFIX.getBytes(StandardCharsets.UTF_8))
        while (itr.hasNext) {
          val entry = itr.next
          if (!isDbShuffleKey(entry.getKey)) return
          try {
            val shuffleKey = parseDbShuffleKey(entry.getKey)
            val files = PbSerDeUtils.fromPbFileInfoMap(entry.getValue, cache, mountPoints)
            val pending = new PendingRecovery(files, db.get(expiredRecoveryKey(shuffleKey)) != null)
            val initialSize = files.size()
            committedFileInfos.put(shuffleKey, files)
            pendingRecovery.put(shuffleKey, pending)
            recoverPendingFiles(shuffleKey, pending, files)
            if (files.isEmpty) finishShuffleCleanup(shuffleKey, cleanDB = true)
            else if (files.size() != initialSize)
              saveCommittedShuffle(shuffleKey, files, sync = true)
          } catch {
            case scala.util.control.NonFatal(e) =>
              logError("Failed to reload a shuffle recovery entry.", e)
          }
        }
      } finally itr.close()
    }
  }

  private def recoverPendingFiles(
      key: String,
      pending: PendingRecovery,
      committed: ConcurrentHashMap[String, DiskFileInfo]): Unit = {
    val (appId, shuffleId) = Utils.splitShuffleKey(key)
    pending.remaining.asScala.foreach { case (name, info) =>
      try {
        validateRecoveredFile(appId, shuffleId, name, info)
        committed.synchronized {
          if (pending.remaining.remove(name, info) && (committed.get(name) eq info)) {
            val previous =
              diskFileInfos.computeIfAbsent(key, diskFileInfoMapFunc).putIfAbsent(name, info)
            if (previous != null && (previous ne info)) committed.remove(name, info)
          }
        }
      } catch {
        case e: IOException if !e.isInstanceOf[InvalidStoragePathException] =>
          logDebug(s"Deferring recovery of $name in $key until its storage is available.", e)
        case NonFatal(e) =>
          committed.synchronized {
            pending.remaining.remove(name, info)
            committed.remove(name, info)
          }
          logWarning(s"Skipping invalid file $name while recovering shuffle $key.", e)
      }
    }
    committed.synchronized {
      if (pending.remaining.isEmpty && !pending.expired) pendingRecovery.remove(key, pending)
    }
  }

  private def retryPendingRecovery(): Unit = {
    pendingRecovery.asScala.foreach { case (key, pending) =>
      Option(committedFileInfos.get(key)).foreach { committed =>
        recoverPendingFiles(key, pending, committed)
        if (pending.expired) {
          cleanupExpiredShuffleKey(new util.HashSet[String](util.Collections.singleton(key)))
        } else if (committed.isEmpty) {
          finishShuffleCleanup(key, cleanDB = true)
        }
      }
    }
  }

  private def saveCommittedShuffle(
      key: String,
      files: ConcurrentHashMap[String, DiskFileInfo],
      sync: Boolean): Unit = files.synchronized {
    // A periodic checkpoint that overlaps expiry must not recreate a deleted DB entry.
    if (committedFileInfos.get(key) eq files) {
      db.put(dbShuffleKey(key), PbSerDeUtils.toPbFileInfoMap(files), sync)
    }
  }

  def saveAllCommittedFileInfosToDB(): Unit = {
    saveCommittedFileInfosExecutor.shutdown()
    // save committed fileinfo to DB should be done within the time of saveCommittedFileInfoInterval
    saveCommittedFileInfosExecutor.awaitTermination(saveCommittedFileInfoInterval, MILLISECONDS)
    // graceful shutdown might be timed out, persist all committed fileinfos to DB
    // final flush write through
    committedFileInfos.asScala.foreach { case (shuffleKey, files) =>
      try {
        // K8s container might gone
        saveCommittedShuffle(shuffleKey, files, sync = true)
        logDebug(s"Update FileInfos into DB: $shuffleKey -> $files")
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

  private def localWorkingDirectory(file: File, recovering: Boolean = false): File = {
    val root = file.toPath.toAbsolutePath.normalize().getParent.getParent.getParent
    val disks = localDisksSnapshot()
    val dirs = disks.flatMap(_.dirs)
    val known = Option(localRootAliases.get(root.toString)).filter(dirs.contains)
      .orElse(dirs.find(_.toPath.toAbsolutePath.normalize() == root))
    known match {
      case Some(dir) =>
        if (recovering && disks.exists(d =>
            d.dirs.contains(dir) && d.status == DiskStatus.IO_HANG)) {
          throw new IOException(s"Storage directory $dir is unavailable")
        }
        dir
      case None if recoveryOnlyDirs.contains(root.toFile) => root.toFile
      case None if recovering =>
        // DeviceInfo canonicalizes usable directories. Only a configured directory excluded at
        // startup can become available for old reads and cleanup without getting a new writer.
        var unavailable: Option[IOException] = None
        val found = unavailableAtStartup.exists { dir =>
          try dir.toPath.toRealPath() == root
          catch {
            case e: IOException =>
              unavailable = Some(e)
              false
          }
        }
        if (found) {
          recoveryOnlyDirs.add(root.toFile)
          root.toFile
        } else {
          unavailable.foreach(e => throw e)
          throw new InvalidStoragePathException("File does not belong to a configured local root")
        }
      case None =>
        throw new InvalidStoragePathException("File does not belong to a configured local root")
    }
  }

  private def validateRecoveredFile(
      appId: String,
      shuffleId: Int,
      fileName: String,
      info: DiskFileInfo,
      requireFileExists: Boolean = true,
      localRoot: Option[File] = None): Unit = {
    Utils.validateApplicationId(fileName)
    if (info.isDFS) {
      val base = info.getStorageType match {
        case StorageInfo.Type.HDFS if hdfsFlusher.isDefined => hdfsDir
        case StorageInfo.Type.S3 if s3Flusher.isDefined => s3Dir
        case StorageInfo.Type.OSS if ossFlusher.isDefined => ossDir
        case _ => throw new InvalidStoragePathException(
            "Recovered file uses an unconfigured storage backend")
      }
      val expected =
        new Path(new Path(new Path(base, conf.workerWorkingDir), s"$appId/$shuffleId"), fileName)
      if (info.getFilePath != expected.toString) {
        throw new InvalidStoragePathException(
          "Recovered DFS file does not belong to its application and shuffle")
      }
    } else {
      val dir = localRoot.getOrElse(localWorkingDirectory(info.getFile, recovering = true))
      val actual = info.getFile.toPath.toAbsolutePath
      val root = dir.toPath.toRealPath()
      val expected = root.resolve(appId)
        .resolve(shuffleId.toString).resolve(fileName)
      if (actual != expected) {
        throw new InvalidStoragePathException(
          "Recovered local file does not belong to its application and shuffle")
      }
      if (requireFileExists) {
        try SecureLocalFileOperations.validateFile(root, actual)
        catch {
          case missing: java.nio.file.NoSuchFileException if info.isReduceFileMeta =>
            try SecureLocalFileOperations.validateFile(root, Paths.get(info.getSortedPath))
            catch { case _: java.nio.file.NoSuchFileException => throw missing }
            SecureLocalFileOperations.validateFile(root, Paths.get(info.getIndexPath))
            info.getReduceFileMeta.setSorted()
        }
        if (info.getFileMeta.isInstanceOf[MapFileMeta]) {
          SecureLocalFileOperations.validateFile(root, Paths.get(info.getIndexPath))
        }
      } else SecureLocalFileOperations.validatePathForDeletion(root, actual)
      info.setLocalStorageRoot(root)
      localRootAliases.put(root.toString, dir)
    }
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

  /**
   * Ensure that the directory for the Shuffle exists.
   * This method is not synchronized because from the protocol it is not expected
   * to have more than one reserveSlots running for a given shuffleId.
   * Also running the method concurrently should not make any harm, the worst case
   * is that we send a little bit more requests to S3
   */
  def ensureS3DirectoryForShuffleKey(appId: String, shuffleId: Int): Unit = {
    Utils.validateApplicationId(appId)

    ensureS3MultipartUploaderSharedState()

    val shuffleDir =
      new Path(new Path(s3Dir, conf.workerWorkingDir), s"$appId/$shuffleId")
    logDebug(s"Creating S3 directory at $shuffleDir");
    FileSystem.mkdirs(
      StorageManager.hadoopFs.get(StorageInfo.Type.S3),
      shuffleDir,
      hdfsPermission)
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
    Utils.validateApplicationId(appId)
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
      map.remove(fileName)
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
      fileInfo: DiskFileInfo,
      deleteCompanionFiles: Boolean = true): Unit = {
    val shuffleDiskFileInfos = diskFileInfos.get(shuffleKey)
    if (shuffleDiskFileInfos != null) {
      shuffleDiskFileInfos.remove(fileName, fileInfo)
    }
    if (!StorageManager.deleteDiscardedFiles(fileInfo, deleteCompanionFiles)) {
      keepUndeletedDiscardedFile(shuffleKey, fileInfo, deleteCompanionFiles)
      throw new IOException(s"Failed to delete discarded file ${fileInfo.getFilePath}")
    }
  }

  def keepUndeletedDiscardedFile(
      shuffleKey: String,
      fileInfo: DiskFileInfo,
      deleteCompanionFiles: Boolean = true): Unit = {
    logWarning(s"Failed to delete discarded file ${fileInfo.getFilePath}, will retry later.")
    undeletedDiscardedFiles.put(
      fileInfo.getFilePath,
      UndeletedFile(shuffleKey, fileInfo, deleteCompanionFiles))
  }

  /** Returns true if the tracked discarded file is now deleted. */
  private def retryDeleteDiscardedFile(filePath: String): Boolean = {
    val undeleted = undeletedDiscardedFiles.get(filePath)
    if (undeleted == null || !StorageManager.deleteDiscardedFiles(
        undeleted.fileInfo,
        undeleted.deleteCompanionFiles)) {
      return false
    }
    undeletedDiscardedFiles.remove(filePath, undeleted)
    true
  }

  private def deleteDiscardedFilesOfShuffle(shuffleKey: String): Unit = {
    undeletedDiscardedFiles.asScala.foreach { case (path, undeleted) =>
      if (undeleted.shuffleKey == shuffleKey && undeletedDiscardedFiles.remove(path, undeleted)) {
        if (!StorageManager.deleteDiscardedFiles(
            undeleted.fileInfo,
            undeleted.deleteCompanionFiles)) {
          logWarning(s"Failed to delete discarded file $path of expired shuffle $shuffleKey.")
        }
      }
    }
  }

  def getFileInfo(
      shuffleKey: String,
      fileName: String): FileInfo = {
    val pending = pendingRecovery.get(shuffleKey)
    if (pending != null && pending.expired) return null
    val memoryShuffleMap = memoryFileInfos.get(shuffleKey)
    if (memoryShuffleMap != null) {
      val memoryFileInfo = memoryShuffleMap.get(fileName)
      if (memoryFileInfo != null) {
        return memoryFileInfo
      }
    }

    val diskShuffleMap = diskFileInfos.get(shuffleKey)
    if (diskShuffleMap != null) {
      val diskFileInfo = diskShuffleMap.get(fileName)
      if (diskFileInfo != null) {
        return diskFileInfo
      }
    }

    null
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

    val diskShuffleMap = diskFileInfos.get(shuffleKey)
    if (diskShuffleMap != null) {
      if (workerGracefulShutdown) {
        val committedFileInfoMap = committedFileInfos.get(shuffleKey)
        if (committedFileInfoMap != null) {
          committedFileInfoMap.remove(fileName)
        }
      }
      return diskShuffleMap.remove(fileName)
    }

    null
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
    hashSet.addAll(pendingRecovery.keySet())
    // A shuffle can live only in memory files; decommission and graceful shutdown wait on it too.
    hashSet.addAll(memoryFileInfos.keySet())
    hashSet
  }

  def cleanFile(shuffleKey: String, fileName: String): Unit = {
    val info = getFileInfo(shuffleKey, fileName)
    info match {
      case disk: DiskFileInfo =>
        val (appId, shuffleId) = Utils.splitShuffleKey(shuffleKey)
        Utils.validateApplicationId(appId)
        validateRecoveredFile(
          appId,
          shuffleId,
          fileName,
          disk,
          requireFileExists = false,
          localRoot = if (disk.isDFS) None else Some(localWorkingDirectory(disk.getFile)))
        cleanFileInternal(shuffleKey, disk, failOnHdfsDeleteError = true)
        removeFileInfo(shuffleKey, fileName)
      case _ => cleanFileInternal(shuffleKey, removeFileInfo(shuffleKey, fileName))
    }
  }

  private[worker] def rollbackPartitionWriter(
      shuffleKey: String,
      fileName: String,
      writer: PartitionDataWriter): Unit = writer.synchronized {
    // Use the writer's current tier and only clean up the file owned by this reservation.
    if (getFileInfo(shuffleKey, fileName) eq writer.getCurrentFileInfo) {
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
        } else {
          val workingDir = localWorkingDirectory(info.getFile)
          val writers = workingDirWriters.get(workingDir)
          if (writers != null) {
            val fileWriter = writers.get(info.getFilePath)
            if (fileWriter != null) {
              fileWriter.destroy(new IOException(
                s"Destroy FileWriter $fileWriter caused by shuffle $shuffleKey expired."))
              writers.remove(info.getFilePath)
            }
          }
          info.deleteLocalFiles()
        }
      case mInfo: MemoryFileInfo =>
        val memoryWriter = memoryWriters.remove(mInfo)
        if (memoryWriter != null) {
          memoryWriter.destroy(new IOException(
            s"Destroy FileWriter $memoryWriter caused by shuffle $shuffleKey expired."))
        }
      case _ =>
    }

    isDfsExpired
  }

  private def finishShuffleCleanup(shuffleKey: String, cleanDB: Boolean): Unit = {
    def noFilesLeft: Boolean = {
      val files = diskFileInfos.get(shuffleKey)
      val pending = pendingRecovery.get(shuffleKey)
      (files == null || files.isEmpty) && (pending == null || pending.remaining.isEmpty)
    }
    def forgetFiles(): Unit = {
      Option(diskFileInfos.get(shuffleKey)).filter(_.isEmpty).foreach(diskFileInfos.remove(
        shuffleKey,
        _))
      pendingRecovery.remove(shuffleKey)
    }
    val committed = committedFileInfos.get(shuffleKey)
    if (committed == null) {
      if (noFilesLeft) forgetFiles()
    } else committed.synchronized {
      if ((committedFileInfos.get(shuffleKey) eq committed) && noFilesLeft) {
        if (cleanDB) {
          try {
            db.delete(dbShuffleKey(shuffleKey))
            if (pendingRecovery.containsKey(shuffleKey)) db.delete(expiredRecoveryKey(shuffleKey))
          } catch {
            case e: Exception =>
              logError(s"Failed to delete DB entry for shuffle key $shuffleKey", e)
              handleDbDeleteFailure(e, shuffleKey)
              return
          }
        }
        forgetFiles()
        committedFileInfos.remove(shuffleKey, committed)
      }
    }
  }

  private def cleanupLocalShuffle(
      shuffleKey: String,
      appId: String,
      shuffleId: Int,
      dir: File,
      operator: Executor,
      files: ConcurrentHashMap[String, DiskFileInfo],
      cleanDB: Boolean): Unit = {
    val key = (shuffleKey, dir)
    if (operator == null || !pendingLocalCleanups.add(key)) return
    try {
      operator.execute(new Runnable {
        override def run(): Unit = {
          try {
            val root = dir.toPath.toRealPath()
            val localFiles = files.asScala.iterator.filter { case (_, info) =>
              !info.isDFS && info.getLocalStorageRoot == root
            }.toList
            if (localFiles.nonEmpty) {
              localFiles.foreach { case (name, info) =>
                validateRecoveredFile(
                  appId,
                  shuffleId,
                  name,
                  info,
                  requireFileExists = false,
                  localRoot = Some(dir))
              }
              localFiles.foreach { case (_, info) => cleanFileInternal(shuffleKey, info) }
              deleteDirectoryWithRetry(dir, new File(dir, s"$appId/$shuffleId"))
              localFiles.foreach { case (name, info) =>
                forgetCleanedFile(shuffleKey, files, name, info)
              }
              finishShuffleCleanup(shuffleKey, cleanDB)
            }
          } catch {
            case NonFatal(e) =>
              logWarning("Retaining shuffle metadata after local cleanup failed.", e)
          } finally pendingLocalCleanups.remove(key)
        }
      })
    } catch {
      case NonFatal(e) =>
        pendingLocalCleanups.remove(key)
        logWarning(s"Unable to schedule cleanup of shuffle $shuffleKey on $dir.", e)
    }
  }

  private def forgetCleanedFile(
      shuffleKey: String,
      files: ConcurrentHashMap[String, DiskFileInfo],
      name: String,
      info: DiskFileInfo): Unit = {
    files.remove(name, info)
    Option(committedFileInfos.get(shuffleKey)).foreach(_.remove(name, info))
  }

  def cleanupExpiredShuffleKey(
      expiredShuffleKeys: util.HashSet[String],
      cleanDB: Boolean = true): Unit = {
    expiredShuffleKeys.asScala.foreach { shuffleKey =>
      try {
        val (appId, shuffleId) = Utils.splitShuffleKey(shuffleKey)
        Utils.validateApplicationId(appId)
        logInfo(s"Cleanup expired shuffle $shuffleKey.")
        if (cleanDB) {
          Option(committedFileInfos.get(shuffleKey)).foreach { committed =>
            committed.synchronized {
              val pending = pendingRecovery.get(shuffleKey)
              if (pending != null && !pending.expired) {
                // Keep the expiry decision across a restart while a volume is unavailable.
                db.put(expiredRecoveryKey(shuffleKey), Array.emptyByteArray, true)
                pending.expired = true
              }
            }
          }
        }
        deleteDiscardedFilesOfShuffle(shuffleKey)
        val memoryFiles = memoryFileInfos.remove(shuffleKey)
        if (memoryFiles != null) {
          memoryFiles.asScala.foreach { case (_, info) =>
            cleanFileInternal(shuffleKey, info)
            MemoryManager.instance().releaseMemoryFileStorage(info.releaseMemoryBuffers())
          }
        }
        val files = diskFileInfos.get(shuffleKey)
        if (files != null) {
          val dfsFiles =
            files.asScala.iterator.filter(_._2.isDFS).toList.groupBy(_._2.getStorageType)
          dfsFiles.foreach { case (backend, entries) =>
            val key = (shuffleKey, backend)
            if (pendingDfsCleanups.add(key)) {
              try {
                entries.foreach { case (name, info) =>
                  validateRecoveredFile(appId, shuffleId, name, info)
                }
                entries.foreach { case (_, info) => cleanFileInternal(shuffleKey, info) }
                val fs = StorageManager.hadoopFs.get(backend)
                val dir = entries.head._2.getDfsPath.getParent
                if (!fs.delete(dir, true) && fs.exists(dir))
                  throw new IOException(s"Failed to delete $dir")
                entries.foreach { case (name, info) =>
                  forgetCleanedFile(shuffleKey, files, name, info)
                }
              } catch {
                case NonFatal(e) =>
                  logWarning(s"Unable to clean shuffle $shuffleKey on $backend.", e)
              } finally pendingDfsCleanups.remove(key)
            }
          }
          val localRoots =
            files.values().asScala.iterator.filterNot(_.isDFS).map(_.getLocalStorageRoot).toSet
          if (localRoots.nonEmpty) {
            localDisksSnapshot().filter(disk =>
              disk.status == DiskStatus.HEALTHY || disk.status == DiskStatus.HIGH_DISK_USAGE)
              .foreach { disk =>
                disk.dirs.foreach { dir =>
                  if (localRoots.contains(dir.toPath.toAbsolutePath.normalize())) {
                    cleanupLocalShuffle(
                      shuffleKey,
                      appId,
                      shuffleId,
                      dir,
                      diskOperators.get(disk.mountPoint),
                      files,
                      cleanDB)
                  }
                }
              }
            recoveryOnlyDirs.asScala.filter(dir => localRoots.contains(dir.toPath)).foreach { dir =>
              cleanupLocalShuffle(
                shuffleKey,
                appId,
                shuffleId,
                dir,
                storageScheduler,
                files,
                cleanDB)
            }
          }
        }
        finishShuffleCleanup(shuffleKey, cleanDB)
      } catch {
        case scala.util.control.NonFatal(e) =>
          logWarning("Skipping cleanup for an invalid shuffle identifier.", e)
      }
    }
  }

  private val storageScheduler =
    ThreadUtils.newDaemonSingleThreadScheduledExecutor("worker-storage-manager-scheduler")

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

  if (!pendingRecovery.isEmpty) {
    storageScheduler.scheduleWithFixedDelay(
      () => Utils.tryLogNonFatalError(retryPendingRecovery()),
      saveCommittedFileInfoInterval,
      saveCommittedFileInfoInterval,
      TimeUnit.MILLISECONDS)
  }

  private[storage] def cleanupExpiredAppDirs(expireDuration: Long): Unit = {
    val candidates = localDisksSnapshot()
      .filter(diskInfo =>
        diskInfo.status == DiskStatus.HEALTHY
          || diskInfo.status == DiskStatus.HIGH_DISK_USAGE)
      .flatMap { diskInfo =>
        Option(diskOperators.get(diskInfo.mountPoint)).toList.flatMap { executor =>
          diskInfo.dirs.flatMap(dir => Option(dir.listFiles()).toList.flatten)
            .filter(_.lastModified() < expireDuration)
            .map(dir => (dir, executor))
        }
      }
    applicationDirectoryCleanup.submit(
      candidates,
      expireDuration,
      shuffleKeySet().asScala.iterator.map(key => Utils.splitShuffleKey(key)._1).toSet ++
        activeAppFileCreations.keySet)(dir => deleteDirectoryWithRetry(dir.getParentFile, dir))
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
    diskFileInfos.computeIfAbsent(shuffleKey, diskFileInfoMapFunc).put(fileName, fileInfo)
  }

  private def deleteDirectoryWithRetry(workingDir: File, dir: File): Unit = {
    var retryCount = 0
    while (true) {
      try {
        SecureLocalFileOperations.deleteDirectory(workingDir.toPath, dir.toPath)
        return
      } catch {
        case e: IOException =>
          if (retryCount >= 3) throw e
          retryCount += 1
      }
    }
  }

  private def checkIfWorkingDirCleaned: Boolean = {
    var retryTimes = 0
    val workerCheckFileCleanTimeout = conf.workerCheckFileCleanTimeout
    val appIds = shuffleKeySet().asScala.map(key => Utils.splitShuffleKey(key)._1)
    while (retryTimes < conf.workerCheckFileCleanMaxRetries) {
      val localCleaned =
        !localDisksSnapshot().filter(_.status != DiskStatus.IO_HANG).exists { diskInfo =>
          diskInfo.dirs.exists {
            case workingDir if workingDir.exists() =>
              // Don't check appDirs that store information in the fileInfos
              workingDir.listFiles().exists(appDir => !appIds.contains(appDir.getName))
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

  private def stopDiskOperators(): Unit = {
    if (CollectionUtils.isNotEmpty(diskOperators)) {
      ThreadUtils.parmap(
        diskOperators.asScala.toMap,
        "ShutdownDiskOperators",
        diskOperators.size()) {
        case (_, executor) =>
          ThreadUtils.shutdown(
            executor,
            conf.workerGracefulShutdownFlusherShutdownTimeoutMs.milliseconds)
      }
    }
  }

  def close(exitKind: Int): Unit = {
    val graceful = exitKind == CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN
    ThreadUtils.shutdown(
      storageScheduler,
      conf.workerGracefulShutdownFlusherShutdownTimeoutMs.milliseconds)
    if (graceful) stopDiskOperators()
    else if (saveCommittedFileInfosExecutor != null)
      ThreadUtils.shutdown(saveCommittedFileInfosExecutor)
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
      if (graceful) {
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
    if (!graceful && CollectionUtils.isNotEmpty(diskOperators)) {
      cleanupExpiredShuffleKey(shuffleKeySet(), cleanDB = false)
      stopDiskOperators()
    }
    if (null != deviceMonitor) {
      deviceMonitor.close()
    }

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
    flushOnMemoryPressure(s3Writers)
    flushOnMemoryPressure(ossWriters)
  }

  private def flushOnMemoryPressure(writers: ConcurrentHashMap[String, PartitionDataWriter])
      : Unit = {
    writers.forEach(new BiConsumer[String, PartitionDataWriter] {
      override def accept(file: String, writer: PartitionDataWriter): Unit = {
        if (writer.getException == null) {
          try {
            writer.flushOnMemoryPressure()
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
                writers.values.asScala.map(_.getDiskFileInfo.getFileLength).sum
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
      committedFileInfos.computeIfAbsent(shuffleKey, diskFileInfoMapFunc).put(fileName, fileInfo)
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
    Utils.validateApplicationId(appId)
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
    Utils.validateApplicationId(fileName)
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

      // Identifier validation above also protects DFS paths; canonical containment is local-only.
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
        // directory has been prepared by ensureS3DirectoryForShuffleKey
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
          val shuffleDir = new File(dir, s"$appId/$shuffleId")
          val file = new File(shuffleDir, fileName)
          try {
            // Resolve the configured root once so a discarded file uses the same
            // key when its safe creation is retried through a working-directory alias.
            Files.createDirectories(dir.toPath)
            val workingRoot = dir.toPath.toRealPath()
            val target = workingRoot.resolve(appId).resolve(shuffleId.toString).resolve(fileName)
            def createFile(): String =
              SecureLocalFileOperations.createFile(workingRoot, appId, shuffleId, fileName).toString
            val filePath =
              try {
                createFile()
              } catch {
                case _: FileAlreadyExistsException if retryDeleteDiscardedFile(target.toString) =>
                  createFile()
              }
            localRootAliases.put(workingRoot.toString, dir)
            val fileMeta = getFileMeta(partitionType, mountPoint, conf.shuffleChunkSize)
            val storageType = diskInfos.get(mountPoint).storageType
            val diskFileInfo = new DiskFileInfo(
              userIdentifier,
              partitionSplitEnabled,
              fileMeta,
              filePath,
              storageType)
            diskFileInfo.setLocalStorageRoot(workingRoot)
            logInfo(s"created file at $filePath")
            diskFileInfos.computeIfAbsent(shuffleKey, diskFileInfoMapFunc).put(
              fileName,
              diskFileInfo)
            return (
              localFlushers.get(mountPoint),
              diskFileInfo,
              dir)
          } catch {
            // StoragePolicy logs the failure, or aggregates it for an eviction.
            case invalid: SecureLocalFileOperations.InvalidStoragePathException =>
              throw invalid
            case fe: FileAlreadyExistsException =>
              logDebug("Failed to create fileWriter because of existed file", fe)
              throw fe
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
  var hadoopFs: util.Map[StorageInfo.Type, FileSystem] = _

  private case class UndeletedFile(
      shuffleKey: String,
      fileInfo: DiskFileInfo,
      deleteCompanionFiles: Boolean)

  /** Returns true if the data file is gone. */
  def deleteDiscardedFiles(
      fileInfo: DiskFileInfo,
      deleteCompanionFiles: Boolean = true): Boolean = {
    try {
      if (fileInfo.isDFS) {
        val fs = hadoopFs.get(fileInfo.getStorageType)
        if (deleteCompanionFiles) fileInfo.deleteAllFiles(fs)
        else fs.delete(fileInfo.getDfsPath, false)
        !fs.exists(fileInfo.getDfsPath)
      } else if (!deleteCompanionFiles) {
        SecureLocalFileOperations.deleteFile(
          fileInfo.getLocalStorageRoot,
          Paths.get(fileInfo.getFilePath))
        true
      } else {
        // deleteAllFiles logs local deletion failures, so confirm the data file is gone.
        fileInfo.deleteAllFiles(null)
        !fileInfo.getFile.exists()
      }
    } catch {
      case NonFatal(e) =>
        logWarning(s"Failed to delete discarded file ${fileInfo.getFilePath}", e)
        false
    }
  }
}
