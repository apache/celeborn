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
import java.nio.file.{FileAlreadyExistsException, Files, NoSuchFileException, Path => LocalPath, Paths}
import java.util
import java.util.concurrent.{ConcurrentHashMap, ScheduledExecutorService, ThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import java.util.function.{BiConsumer, IntUnaryOperator}

import scala.collection.JavaConverters._
import scala.collection.mutable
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
import org.apache.celeborn.common.protocol.{PartitionLocation, PartitionSplitMode, PartitionType, PbFileInfoMap, StorageInfo}
import org.apache.celeborn.common.protocol.StorageInfo.Type
import org.apache.celeborn.common.quota.ResourceConsumption
import org.apache.celeborn.common.util.{CelebornExitKind, CelebornHadoopUtils, DiskUtils, JavaUtils, PbSerDeUtils, SecureLocalFileOperations, ThreadUtils, Utils}
import org.apache.celeborn.common.util.SecureLocalFileOperations.InvalidStoragePathException
import org.apache.celeborn.service.deploy.worker._
import org.apache.celeborn.service.deploy.worker.memory.MemoryManager
import org.apache.celeborn.service.deploy.worker.memory.MemoryManager.MemoryPressureListener
import org.apache.celeborn.service.deploy.worker.shuffledb.{DB, DBBackend, DBProvider}
import org.apache.celeborn.service.deploy.worker.storage.StorageManager.hadoopFs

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

  private val unavailableAtStartup = mutable.ArrayBuffer.empty[File]
  // Only recovery and cleanup consult these directories. Disk slots and writers use diskInfos.
  private val recoveryOnlyDirs = JavaUtils.newConcurrentHashMap[File, File]()

  private def checkWorkingDirectory(root: LocalPath): Unit = {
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

  private val cleanupLock = new Object
  private val remoteCleanupExecutors: Map[StorageInfo.Type, ThreadPoolExecutor] =
    remoteStorageDirs.map { dirs =>
      val threadsPerBackend = 4 / dirs.size
      dirs.iterator.map { case (backend, _) =>
        backend -> ThreadUtils.newDaemonFixedThreadPool(
          threadsPerBackend,
          s"worker-$backend-shuffle-cleanup")
      }.toMap
    }.getOrElse(Map.empty)
  private val recoveryCleanupExecutor =
    ThreadUtils.newDaemonFixedThreadPool(1, "worker-recovered-directory-cleanup")
  // A directory stays pending after a failure. A true value means its task is queued or running.
  private class ShuffleCleanup(val dirs: mutable.Map[File, Boolean], var cleanDB: Boolean) {
    val runningBackends = mutable.Set.empty[StorageInfo.Type]
  }
  private val shuffleCleanups = mutable.Map.empty[String, ShuffleCleanup]
  private val releasedLocalDirs = mutable.Map.empty[String, mutable.Set[File]]
  // Writers may hold their own monitor during eviction. Creation must not acquire cleanupLock,
  // which expiry holds when it detaches and destroys memory writers.
  private val creationLock = new Object
  private val activeFileCreations = mutable.Map.empty[String, Int]
  private val expiringShuffles = mutable.Map.empty[String, Boolean]
  private var allowShutdownEviction = false
  private var recoveryDbClosing = false
  private var closeAfterRemoteCleanup: Option[() => Unit] = None
  private val retiringOperators = mutable.Set.empty[ThreadPoolExecutor]
  private var stoppingCleanups = false
  private val closeLock = new Object
  private var closed = false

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

  override def notifyError(mountPoint: String, diskStatus: DiskStatus): Unit =
    cleanupLock.synchronized {
      if (!stoppingCleanups && diskStatus == DiskStatus.CRITICAL_ERROR) {
        logInfo(s"Disk $mountPoint faces critical error, will remove its disk operator.")
        val operator = diskOperators.remove(mountPoint)
        ThreadPoolSource.unregisterSource(s"worker-disk-$mountPoint-cleaner")
        if (operator != null) {
          operator.shutdown()
          retiringOperators.retain(pool => !pool.isTerminated)
          retiringOperators += operator
        }
      }
    }

  override def notifyHealthy(mountPoint: String): Unit = cleanupLock.synchronized {
    if (!stoppingCleanups && !diskOperators.containsKey(mountPoint)) {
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
  private val pendingRecovery =
    JavaUtils.newConcurrentHashMap[String, ConcurrentHashMap[String, DiskFileInfo]]()

  // Keep the original file list until cleanup completes. This marker fences recovery at restart.
  private def expiredRecoveryKey(shuffleKey: String): Array[Byte] =
    s"EXPIRED-SHUFFLE-KEY;$shuffleKey".getBytes(StandardCharsets.UTF_8)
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
          recoveryKeys.foreach { shuffleKey =>
            Utils.tryLogNonFatalError(saveCommittedShuffle(
              shuffleKey,
              saveCommittedFileInfoBySyncMethod))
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
    val users = mutable.Map.empty[(String, String), UserIdentifier]
    val itr = db.iterator
    try {
      itr.seek(SHUFFLE_KEY_PREFIX.getBytes(StandardCharsets.UTF_8))
      while (itr.hasNext) {
        val entry = itr.next
        if (!isDbShuffleKey(entry.getKey)) return
        try {
          val shuffleKey = parseDbShuffleKey(entry.getKey)
          val (appId, shuffleId) = Utils.splitShuffleKey(shuffleKey)
          val expired = db.get(expiredRecoveryKey(shuffleKey)) != null
          val recovered = JavaUtils.newConcurrentHashMap[String, DiskFileInfo]()
          val pending = JavaUtils.newConcurrentHashMap[String, DiskFileInfo]()
          val persisted = PbFileInfoMap.parseFrom(entry.getValue).getValuesMap
          persisted.asScala.foreach {
            case (fileName, pbInfo) =>
              try {
                val user = pbInfo.getUserIdentifier
                val tenant = user.getTenantId
                val name = user.getName
                require(tenant.nonEmpty && name.nonEmpty, "Missing recovered tenant or user name")
                val info = PbSerDeUtils.fromPbFileInfo(
                  pbInfo,
                  users.getOrElseUpdate((tenant, name), UserIdentifier(tenant, name)))
                if (info.getFileMeta.isInstanceOf[MapFileMeta]) {
                  info.setMountPoint(DeviceInfo.getMountPoint(info.getFilePath, mountPoints))
                }
                try {
                  validateRecoveredFile(
                    appId,
                    shuffleId,
                    fileName,
                    info,
                    requireFileExists = !expired)
                  if (expired) pending.put(fileName, info)
                  else recovered.put(fileName, info)
                } catch {
                  case e @ (_: InvalidStoragePathException | _: NoSuchFileException) => throw e
                  case e: IOException =>
                    pending.put(fileName, info)
                    logWarning(s"Deferring recovery of $fileName in $shuffleKey.", e)
                }
              } catch {
                case NonFatal(e) =>
                  logWarning(s"Skipping file $fileName while recovering shuffle $shuffleKey.", e)
              }
          }
          if (!recovered.isEmpty) {
            diskFileInfos.put(shuffleKey, recovered)
            committedFileInfos.put(shuffleKey, new ConcurrentHashMap(recovered))
          }
          if (!pending.isEmpty) {
            pendingRecovery.put(shuffleKey, pending)
            if (expired) expiringShuffles.update(shuffleKey, true)
          }
          // Replace only records with discarded entries. Leave recoverable records durable
          // across a second restart even before the first periodic checkpoint.
          if (expired && pending.isEmpty) {
            deleteRecoveryRecord(shuffleKey)
          } else if (!expired && recovered.size() + pending.size() != persisted.size()) {
            saveCommittedShuffle(shuffleKey, sync = true)
          }
        } catch {
          case NonFatal(e) => logError("Failed to reload a shuffle recovery entry.", e)
        }
      }
    } finally itr.close()
  }

  private def recoveryKeys: Set[String] =
    committedFileInfos.keySet().asScala.toSet ++ pendingRecovery.keySet().asScala

  private def retryPendingRecovery(): Unit = {
    unavailableAtStartup.foreach { dir =>
      try {
        // An offline mount may leave an empty directory. Never create one here.
        val root = dir.toPath.toRealPath()
        checkWorkingDirectory(root)
        recoveryOnlyDirs.put(dir, root.toFile)
      } catch {
        case e: IOException =>
          recoveryOnlyDirs.remove(dir)
          logDebug(s"Working directory $dir is still unavailable for recovery.", e)
      }
    }
    val expired = new util.HashSet[String]()
    pendingRecovery.asScala.foreach { case (shuffleKey, files) =>
      creationLock.synchronized { expiringShuffles.get(shuffleKey) } match {
        case Some(true) if !files.isEmpty => expired.add(shuffleKey)
        case None => retryPendingShuffle(shuffleKey, files)
        case _ =>
      }
    }
    if (!expired.isEmpty) cleanupLock.synchronized {
      if (!stoppingCleanups) {
        val stillExpired = creationLock.synchronized {
          expired.asScala.filter(key => expiringShuffles.get(key).contains(true)).toSet
        }
        scheduleShuffleCleanup(new util.HashSet[String](stillExpired.asJava), cleanDB = true)
      }
    }
  }

  private def retryPendingShuffle(
      shuffleKey: String,
      files: ConcurrentHashMap[String, DiskFileInfo]): Unit = {
    val (appId, shuffleId) = Utils.splitShuffleKey(shuffleKey)
    files.asScala.foreach { case (fileName, info) =>
      val recovered =
        try {
          validateRecoveredFile(appId, shuffleId, fileName, info)
          Some(true)
        } catch {
          case _: InvalidStoragePathException | _: NoSuchFileException => Some(false)
          case e: IOException =>
            logDebug(s"Recovery of $fileName in $shuffleKey is still pending.", e)
            None
        }
      recovered.foreach { valid =>
        cleanupLock.synchronized {
          val expiring = creationLock.synchronized { expiringShuffles.contains(shuffleKey) }
          if (!stoppingCleanups && !expiring &&
            (pendingRecovery.get(shuffleKey) eq files) &&
            (files.get(fileName) eq info)) {
            if (valid) {
              val present = diskFileInfos.computeIfAbsent(shuffleKey, diskFileInfoMapFunc)
                .putIfAbsent(fileName, info)
              if (present == null) {
                committedFileInfos.computeIfAbsent(shuffleKey, diskFileInfoMapFunc)
                  .put(fileName, info)
              }
            }
            files.remove(fileName, info)
            // Keep the empty map until the next checkpoint replaces the old DB value.
          }
        }
      }
    }
  }

  // All writes after startup run on the recovery DB executor. Expiry can queue a delete while
  // a checkpoint is writing, and the delete runs after that checkpoint without blocking cleanup.
  private def saveCommittedShuffle(key: String, sync: Boolean): Unit = {
    val pendingFiles = cleanupLock.synchronized {
      val expired = creationLock.synchronized { expiringShuffles.get(key).contains(true) }
      if (expired) None else Some(Option(pendingRecovery.get(key)))
    }
    pendingFiles.foreach { pending =>
      val snapshot = JavaUtils.newConcurrentHashMap[String, DiskFileInfo]()
      // Retry publishes a committed entry before removing it from pendingRecovery.
      pending.foreach(snapshot.putAll)
      Option(committedFileInfos.get(key)).foreach(snapshot.putAll)
      if (snapshot.isEmpty) db.delete(dbShuffleKey(key))
      else db.put(dbShuffleKey(key), PbSerDeUtils.toPbFileInfoMap(snapshot), sync)
      pending.filter(_.isEmpty).foreach(pendingRecovery.remove(key, _))
    }
  }

  @VisibleForTesting
  def saveAllCommittedFileInfosToDB(): Unit = {
    val task = cleanupLock.synchronized {
      saveCommittedFileInfosExecutor.submit(new Runnable {
        override def run(): Unit = saveFinalRecoverySnapshot()
      })
    }
    task.get()
  }

  private def saveFinalRecoverySnapshot(): Unit = recoveryKeys.foreach { key =>
    Utils.tryLogNonFatalError(saveCommittedShuffle(key, sync = true))
  }

  def saveAllMemoryStorageFileInfosToDB(): Unit = {
    for (writer <- memoryWriters.asScala) {
      Utils.tryLogNonFatalError(writer._2.evict(false))
    }
  }

  private def getNextIndex = counter.getAndUpdate(counterOperator)

  private def localWorkingDirectory(file: File, recovering: Boolean = false): File = {
    val path = file.toPath.toAbsolutePath.normalize()
    if (path.getNameCount < 3) throw new InvalidStoragePathException("Invalid local shuffle path")
    val root = path.getParent.getParent.getParent
    val disks = localDisksSnapshot()
    val dirs =
      if (recovering) {
        disks.filter(disk =>
          disk.status == DiskStatus.HEALTHY || disk.status == DiskStatus.HIGH_DISK_USAGE)
          .flatMap(_.dirs)
      } else {
        disks.flatMap(_.dirs)
      }
    Option(localRootAliases.get(root.toString)).filter(dirs.contains)
      .orElse(dirs.find(_.toPath.toAbsolutePath.normalize() == root))
      .orElse(Option(root.toFile).filter(recoveryOnlyDirs.containsValue))
      .orElse(if (recovering) Some(recoveredWorkingDirectory(root, dirs)) else None)
      .getOrElse(throw new InvalidStoragePathException(
        "File does not belong to a configured local root"))
  }

  private def recoveredWorkingDirectory(root: LocalPath, usableDirs: List[File]): File = {
    var unavailable: Option[IOException] = None
    val configured = configuredWorkingDirs.iterator.map(_._1)
    configured.find { dir =>
      if (dir.toPath.toAbsolutePath.normalize() == root) true
      else {
        try dir.toPath.toRealPath() == root
        catch {
          case e: IOException =>
            unavailable = Some(e)
            false
        }
      }
    } match {
      case Some(dir) if usableDirs.contains(dir) => dir
      case Some(dir) => throw new IOException(s"Configured storage directory is unavailable: $dir")
      case None =>
        unavailable.foreach(e =>
          throw new IOException("Cannot resolve a configured storage root", e))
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
        case _ =>
          throw new InvalidStoragePathException(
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
      val root =
        try dir.toPath.toRealPath()
        catch {
          case e: NoSuchFileException =>
            throw new IOException(s"Configured storage directory is unavailable: $dir", e)
        }
      val expected = root.resolve(appId)
        .resolve(shuffleId.toString).resolve(fileName)
      if (actual != expected) {
        throw new InvalidStoragePathException(
          "Recovered local file does not belong to its application and shuffle")
      }
      if (requireFileExists) {
        def present(path: String): Boolean = {
          try {
            SecureLocalFileOperations.validateFile(root, Paths.get(path))
            true
          } catch {
            case _: NoSuchFileException => false
          }
        }
        try {
          SecureLocalFileOperations.validateFile(root, actual)
        } catch {
          case missing: NoSuchFileException =>
            if (info.isReduceFileMeta && present(info.getSortedPath)) {
              // The sorter can retire the original once the sorted data and its index are ready.
              SecureLocalFileOperations.validateFile(root, Paths.get(info.getIndexPath))
              info.getReduceFileMeta.setSorted()
            } else if (present(info.getIndexPath)) {
              throw missing
            } else {
              // An unmounted volume can leave a usable but empty directory at the same path.
              // Keep the checkpoint until an artifact reappears or the shuffle expires.
              throw new IOException(s"No partition files are visible for $actual", missing)
            }
        }
        if (info.getFileMeta.isInstanceOf[MapFileMeta]) {
          SecureLocalFileOperations.validateFile(root, Paths.get(info.getIndexPath))
        }
        if (workerGracefulShutdown) {
          info.setLocalStorageRootKey(SecureLocalFileOperations.storageDirectoryKey(root))
        }
      } else {
        SecureLocalFileOperations.validatePathForDeletion(root, actual)
      }
      info.setLocalStorageRoot(root)
      localRootAliases.put(root.toString, dir)
    }
  }

  private val diskFileInfoMapFunc =
    new java.util.function.Function[String, ConcurrentHashMap[String, DiskFileInfo]]() {
      override def apply(key: String): ConcurrentHashMap[String, DiskFileInfo] =
        JavaUtils.newConcurrentHashMap()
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

  def getFileInfo(
      shuffleKey: String,
      fileName: String): FileInfo = {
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
        val localDir = if (disk.isDFS) None else Some(localWorkingDirectory(disk.getFile))
        validateRecoveredFile(
          appId,
          shuffleId,
          fileName,
          disk,
          requireFileExists = false,
          localRoot = localDir)
        cleanFileInternal(shuffleKey, disk, failOnHdfsDeleteError = true)
        cleanupLock.synchronized {
          val files = diskFileInfos.get(shuffleKey)
          if (files != null && files.remove(fileName, disk)) {
            if (!shuffleCleanups.contains(shuffleKey)) {
              localDir.foreach(dir =>
                releasedLocalDirs.getOrElseUpdate(shuffleKey, mutable.Set.empty) += dir)
            }
            Option(committedFileInfos.get(shuffleKey)).foreach(_.remove(fileName, disk))
          }
        }
      case _ => cleanFileInternal(shuffleKey, removeFileInfo(shuffleKey, fileName))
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
    val files = diskFileInfos.get(shuffleKey)
    val pending = pendingRecovery.get(shuffleKey)
    val cleanup = shuffleCleanups.get(shuffleKey)
    if ((files == null || files.isEmpty) &&
      (pending == null || pending.isEmpty) &&
      cleanup.forall(state => state.dirs.isEmpty && state.runningBackends.isEmpty)) {
      shuffleCleanups.remove(shuffleKey)
      releasedLocalDirs.remove(shuffleKey)
      if (files != null) diskFileInfos.remove(shuffleKey, files)
      if (pending != null) pendingRecovery.remove(shuffleKey, pending)
      if (workerGracefulShutdown) {
        committedFileInfos.remove(shuffleKey)
        if (!recoveryDbClosing && (cleanDB || cleanup.exists(_.cleanDB))) {
          saveCommittedFileInfosExecutor.execute(() => deleteRecoveryRecord(shuffleKey))
        }
      }
      creationLock.synchronized { expiringShuffles.remove(shuffleKey) }
    }
  }

  private def deleteRecoveryRecord(shuffleKey: String): Unit = {
    try {
      db.delete(dbShuffleKey(shuffleKey))
      db.delete(expiredRecoveryKey(shuffleKey))
    } catch {
      case e: Exception =>
        logError(s"Failed to delete DB entry for shuffle key $shuffleKey", e)
        handleDbDeleteFailure(e, shuffleKey)
    }
  }

  private def cleanupEligible(disk: DiskInfo): Boolean = {
    val status = disk.status
    status == DiskStatus.HEALTHY || status == DiskStatus.HIGH_DISK_USAGE
  }

  private def localFileRoot(info: DiskFileInfo): Option[LocalPath] = {
    val path = info.getFile.toPath.toAbsolutePath.normalize()
    if (path.getNameCount < 3) None else Some(path.getParent.getParent.getParent)
  }

  private def scheduleLocalCleanup(
      shuffleKey: String,
      appId: String,
      shuffleId: Int,
      files: ConcurrentHashMap[String, DiskFileInfo],
      pending: Option[ConcurrentHashMap[String, DiskFileInfo]],
      cleanup: ShuffleCleanup,
      dir: File,
      operator: ThreadPoolExecutor,
      eligible: => Boolean,
      recoveryOnly: Boolean = false): Unit = {
    val dirs = cleanup.dirs
    if (operator == null || !dirs.get(dir).contains(false)) return
    dirs(dir) = true
    try operator.execute(new Runnable {
      override def run(): Unit = {
        if (!eligible) {
          cleanupLock.synchronized { dirs(dir) = false }
          return
        }
        try {
          val root = dir.toPath.toRealPath()
          if (recoveryOnly) {
            if (root != dir.toPath) throw new IOException(s"Recovered directory changed: $dir")
            checkWorkingDirectory(root)
          }
          def atRoot(catalog: ConcurrentHashMap[String, DiskFileInfo]) =
            catalog.asScala.iterator.filter { case (_, info) =>
              !info.isDFS && localFileRoot(info).contains(root)
            }.toList
          val localFiles = atRoot(files)
          val pendingFiles = pending.toList.flatMap(atRoot)
          val shuffleDir = new File(dir, s"$appId/$shuffleId")
          (localFiles ++ pendingFiles).foreach { case (name, info) =>
            validateRecoveredFile(
              appId,
              shuffleId,
              name,
              info,
              requireFileExists = false,
              localRoot = Some(dir))
          }
          val shuffleDirExists =
            if (pendingFiles.nonEmpty) {
              val rootKeys = pendingFiles.map(_._2.getLocalStorageRootKey).distinct
              val expectedRootKey = if (rootKeys.size == 1) rootKeys.head else ""
              SecureLocalFileOperations.shuffleDirectoryExistsForCleanup(
                root,
                appId,
                shuffleId,
                expectedRootKey)
            } else {
              true
            }
          localFiles.foreach { case (_, info) => cleanFileInternal(shuffleKey, info) }
          if (shuffleDirExists) deleteDirectoryWithRetry(dir, shuffleDir)
          cleanupLock.synchronized {
            localFiles.foreach { case (name, info) => files.remove(name, info) }
            pending.foreach(catalog =>
              pendingFiles.foreach { case (name, info) => catalog.remove(name, info) })
            dirs.remove(dir)
            finishShuffleCleanup(shuffleKey, cleanup.cleanDB)
          }
        } catch {
          case NonFatal(e) =>
            cleanupLock.synchronized { dirs(dir) = false }
            logWarning(s"Retaining shuffle $shuffleKey for another cleanup on $dir.", e)
        }
      }
    })
    catch {
      case NonFatal(e) =>
        dirs(dir) = false
        logWarning(s"Unable to schedule cleanup of shuffle $shuffleKey on $dir.", e)
    }
  }

  private def cleanRemoteShuffle(
      shuffleKey: String,
      appId: String,
      shuffleId: Int,
      files: ConcurrentHashMap[String, DiskFileInfo],
      pending: Option[ConcurrentHashMap[String, DiskFileInfo]],
      cleanup: ShuffleCleanup,
      backend: StorageInfo.Type,
      fs: FileSystem,
      entries: List[(String, DiskFileInfo)],
      wholeShuffleExpired: Boolean): Unit = {
    var deleted = false
    try {
      entries.foreach { case (name, info) => validateRecoveredFile(appId, shuffleId, name, info) }
      entries.foreach { case (_, info) => cleanFileInternal(shuffleKey, info) }
      if (wholeShuffleExpired) {
        val dir = entries.head._2.getDfsPath.getParent
        if (!fs.delete(dir, true) && fs.exists(dir)) {
          throw new IOException(s"Failed to delete shuffle directory $dir")
        }
      } else {
        // Worker shutdown owns individual partition files, not the shared shuffle directory.
        entries.foreach { case (_, info) => ensureDfsFileDeleted(info) }
      }
      deleted = true
    } catch {
      case NonFatal(e) => logWarning(s"Unable to clean shuffle $shuffleKey on $backend.", e)
    } finally {
      val closeResources = cleanupLock.synchronized {
        cleanup.runningBackends -= backend
        if (deleted) entries.foreach { case (name, info) =>
          files.remove(name, info)
          pending.foreach(_.remove(name, info))
        }
        try finishShuffleCleanup(shuffleKey, cleanup.cleanDB)
        finally cleanupLock.notifyAll()
        if (closeAfterRemoteCleanup.isDefined && !remoteCleanupRunning) {
          val close = closeAfterRemoteCleanup
          closeAfterRemoteCleanup = None
          close
        } else None
      }
      closeResources.foreach(_())
    }
  }

  private def remoteCleanupRunning: Boolean =
    shuffleCleanups.values.exists(_.runningBackends.nonEmpty)

  def cleanupExpiredShuffleKey(
      expiredShuffleKeys: util.HashSet[String],
      cleanDB: Boolean = true): Unit = cleanupLock.synchronized {
    if (!stoppingCleanups) scheduleShuffleCleanup(expiredShuffleKeys, cleanDB)
  }

  private def scheduleShuffleCleanup(
      expiredShuffleKeys: util.HashSet[String],
      cleanDB: Boolean,
      wholeShuffleExpired: Boolean = true): Unit = {
    expiredShuffleKeys.asScala.foreach { shuffleKey =>
      try {
        val (appId, shuffleId) = Utils.splitShuffleKey(shuffleKey)
        Utils.validateApplicationId(appId)
        val (creatingFile, removeCheckpoint) = creationLock.synchronized {
          val deleteCheckpoint = cleanDB || expiringShuffles.get(shuffleKey).contains(true)
          expiringShuffles.update(shuffleKey, deleteCheckpoint)
          (activeFileCreations.contains(shuffleKey), deleteCheckpoint)
        }
        // The next heartbeat retries any expiry deferred by an in-flight registration.
        if (!creatingFile) {
          val pending = Option(pendingRecovery.get(shuffleKey)).filterNot(_.isEmpty)
          val memoryFiles = memoryFileInfos.remove(shuffleKey)
          if (memoryFiles != null) {
            memoryFiles.asScala.foreach { case (_, info) =>
              cleanFileInternal(shuffleKey, info)
              MemoryManager.instance().releaseMemoryFileStorage(info.releaseMemoryBuffers())
            }
          }
          val active = Option(diskFileInfos.get(shuffleKey))
          if (active.isDefined || pending.isDefined) {
            val files = active.getOrElse(JavaUtils.newConcurrentHashMap[String, DiskFileInfo]())
            val disks = localDisksSnapshot()
            val eligible = disks.filter(cleanupEligible)
            val registeredDirs = disks.flatMap(_.dirs)
            val recoveryDirs = recoveryOnlyDirs.values().asScala.toSet -- registeredDirs
            val released = releasedLocalDirs.get(shuffleKey).toList.flatten
            lazy val tracked = (files.values().asScala.iterator ++
              pending.iterator.flatMap(_.values().asScala.iterator))
              .filterNot(_.isDFS)
              .flatMap(localFileRoot)
              .map(root => Option(localRootAliases.get(root.toString)).getOrElse(root.toFile))
              .toSet ++ released
            val cleanup = shuffleCleanups.getOrElseUpdate(
              shuffleKey, {
                val targets =
                  if (tracked.nonEmpty)
                    eligible.flatMap(_.dirs) ++ registeredDirs.filter(dir =>
                      tracked(dir) || tracked(dir.toPath.toAbsolutePath.normalize().toFile))
                  else if (active.isDefined && files.isEmpty) registeredDirs
                  else Nil
                val releasedRecoveryDirs = released.filterNot(registeredDirs.contains)
                new ShuffleCleanup(
                  mutable.Map((targets ++ releasedRecoveryDirs).map(_ -> false): _*),
                  cleanDB = false)
              })
            if (removeCheckpoint && !cleanup.cleanDB) {
              if (workerGracefulShutdown && pending.isDefined) {
                saveCommittedFileInfosExecutor.execute(() =>
                  Utils.tryLogNonFatalError {
                    db.put(expiredRecoveryKey(shuffleKey), Array.emptyByteArray, true)
                  })
              }
              cleanup.cleanDB = true
            }
            eligible.foreach { disk =>
              val operator = diskOperators.get(disk.mountPoint)
              disk.dirs.foreach(dir =>
                scheduleLocalCleanup(
                  shuffleKey,
                  appId,
                  shuffleId,
                  files,
                  pending,
                  cleanup,
                  dir,
                  operator,
                  cleanupEligible(disk)))
            }
            recoveryDirs.foreach { dir =>
              // A root may become available after the shuffle was marked expired. Only
              // schedule work there for known old files, or after the last one was released.
              if (tracked(dir)) cleanup.dirs.getOrElseUpdate(dir, false)
              scheduleLocalCleanup(
                shuffleKey,
                appId,
                shuffleId,
                files,
                pending,
                cleanup,
                dir,
                recoveryCleanupExecutor,
                recoveryOnlyDirs.containsValue(dir),
                recoveryOnly = true)
            }
            val entries = (files.asScala.iterator ++ pending.iterator.flatMap(_.asScala.iterator))
              .filter(_._2.isDFS).toList.groupBy(_._2.getStorageType)
            entries.foreach {
              case (backend, entries) if cleanup.runningBackends.add(backend) =>
                val fs = Option(hadoopFs).map(_.get(backend)).orNull
                try remoteCleanupExecutors(backend).execute(() =>
                  cleanRemoteShuffle(
                    shuffleKey,
                    appId,
                    shuffleId,
                    files,
                    pending,
                    cleanup,
                    backend,
                    fs,
                    entries,
                    wholeShuffleExpired))
                catch {
                  case NonFatal(e) =>
                    cleanup.runningBackends -= backend
                    logWarning(s"Unable to schedule cleanup of shuffle $shuffleKey on $backend.", e)
                }
              case _ =>
            }
          }
          finishShuffleCleanup(shuffleKey, removeCheckpoint)
        }
      } catch {
        case NonFatal(e) => logWarning(s"Unable to prepare cleanup for shuffle $shuffleKey.", e)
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

  if (workerGracefulShutdown && !pendingRecovery.isEmpty) {
    storageScheduler.scheduleWithFixedDelay(
      () => Utils.tryLogNonFatalError(retryPendingRecovery()),
      saveCommittedFileInfoInterval,
      saveCommittedFileInfoInterval,
      TimeUnit.MILLISECONDS)
  }

  private def cleanupExpiredAppDirs(expireDuration: Long): Unit = {
    val diskInfoAndAppDirs = localDisksSnapshot()
      .filter(diskInfo =>
        diskInfo.status == DiskStatus.HEALTHY
          || diskInfo.status == DiskStatus.HIGH_DISK_USAGE)
      .map(diskInfo =>
        (diskInfo, diskInfo.dirs.filter(_.exists).flatMap(_.listFiles())))
    val appIds = shuffleKeySet().asScala.map(key => Utils.splitShuffleKey(key)._1)

    diskInfoAndAppDirs.foreach { case (diskInfo, appDirs) =>
      appDirs.foreach { appDir =>
        // Don't delete shuffleKey's data that exist correct shuffle file info.
        if (!appIds.contains(appDir.getName) && appDir.lastModified() < expireDuration) {
          val threadPool = diskOperators.get(diskInfo.mountPoint)
          deleteDirectory(appDir, threadPool)
          logInfo(s"Delete expired app dir $appDir.")
        }
      }
    }
  }

  private def deleteDirectory(dir: File, threadPool: ThreadPoolExecutor): Unit = {
    // Resolve and open application components on the disk executor, including every retry.
    threadPool.submit(new Runnable {
      override def run(): Unit = {
        try deleteDirectoryWithRetry(dir.getParentFile, dir)
        catch {
          case NonFatal(e) =>
            logWarning("Unable to safely delete application data.", e)
        }
      }
    })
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

  // New registrations have been fenced. Start cleanup on idle shuffles while writers finish
  // registering their files, including the first file of a previously untracked shuffle.
  private def cleanupOnWorkerExit(deadline: Long): Unit = {
    def schedule(keys: util.HashSet[String]): Unit = cleanupLock.synchronized {
      scheduleShuffleCleanup(keys, cleanDB = false, wholeShuffleExpired = false)
    }
    val inFlight = creationLock.synchronized { activeFileCreations.keySet.toSet }
    val idle = shuffleKeySet()
    idle.removeAll(inFlight.asJava)
    schedule(idle)
    if (inFlight.nonEmpty) {
      creationLock.synchronized {
        var remaining = deadline - System.nanoTime()
        while (activeFileCreations.nonEmpty && remaining > 0) {
          TimeUnit.NANOSECONDS.timedWait(creationLock, remaining)
          remaining = deadline - System.nanoTime()
        }
        if (activeFileCreations.nonEmpty) {
          logWarning(s"File creation still in progress at worker shutdown for " +
            s"${activeFileCreations.size} shuffles.")
        }
      }
      schedule(new util.HashSet[String](inFlight.asJava))
    }
  }

  def close(exitKind: Int): Unit = closeLock.synchronized {
    if (closed) return
    val graceful = exitKind == CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN
    storageScheduler.shutdownNow()
    val timeout = conf.workerGracefulShutdownFlusherShutdownTimeoutMs
    val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeout)
    cleanupLock.synchronized {
      creationLock.synchronized {
        stoppingCleanups = true
        allowShutdownEviction = graceful && db != null
      }
    }
    if (!graceful) cleanupOnWorkerExit(deadline)
    remoteCleanupExecutors.values.foreach(_.shutdown())
    val operators = cleanupLock.synchronized {
      val pools =
        diskOperators.values().asScala.toSet ++ retiringOperators + recoveryCleanupExecutor
      pools.foreach(_.shutdown())
      pools
    }
    val disksDrained =
      operators.forall(_.awaitTermination(deadline - System.nanoTime(), TimeUnit.NANOSECONDS))
    cleanupLock.synchronized {
      var remaining = deadline - System.nanoTime()
      while (remoteCleanupRunning && remaining > 0) {
        TimeUnit.NANOSECONDS.timedWait(cleanupLock, remaining)
        remaining = deadline - System.nanoTime()
      }
      if (!disksDrained || remoteCleanupRunning) {
        logWarning(
          s"Shuffle cleanup did not finish within $timeout ms; continuing worker shutdown.")
      }
    }
    try {
      if (db != null) {
        try {
          if (graceful) saveAllMemoryStorageFileInfosToDB()
        } finally {
          creationLock.synchronized { allowShutdownEviction = false }
          closeRecoveryDb(graceful, timeout)
        }
      }
    } finally {
      val filesystems = hadoopFs
      val closeNow = cleanupLock.synchronized {
        if (remoteCleanupRunning) {
          closeAfterRemoteCleanup = Some(() => closeRemoteResources(filesystems))
          false
        } else true
      }
      try {
        if (closeNow) closeRemoteResources(filesystems)
      } finally {
        if (deviceMonitor != null) deviceMonitor.close()
      }
      closed = true
    }
  }

  private def closeRecoveryDb(graceful: Boolean, timeout: Long): Unit = {
    val recoveryFile = new File(conf.workerGracefulShutdownRecoverPath, RECOVERY_FILE_NAME)
    cleanupLock.synchronized {
      recoveryDbClosing = true
      val expired = creationLock.synchronized {
        expiringShuffles.iterator.collect { case (key, true) => key }.toSet
      }
      saveCommittedFileInfosExecutor.execute(new Runnable {
        override def run(): Unit = Utils.tryLogNonFatalError {
          try {
            if (graceful) {
              saveFinalRecoverySnapshot()
              expired.foreach { key =>
                Utils.tryLogNonFatalError {
                  if (Option(pendingRecovery.get(key)).exists(!_.isEmpty)) {
                    db.put(expiredRecoveryKey(key), Array.emptyByteArray, true)
                  } else {
                    deleteRecoveryRecord(key)
                  }
                }
              }
            }
          } finally {
            db.close()
            if (!graceful) recoveryFile.delete()
          }
        }
      })
      saveCommittedFileInfosExecutor.shutdown()
    }
    if (!saveCommittedFileInfosExecutor.awaitTermination(timeout, TimeUnit.MILLISECONDS)) {
      logWarning(
        s"Recovery database still draining after $timeout ms; it will close on its executor.")
    }
  }

  private def closeRemoteResources(filesystems: util.Map[StorageInfo.Type, FileSystem]): Unit = {
    if (filesystems != null) {
      filesystems.asScala.foreach {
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
      partitionSplitEnabled: Boolean): MemoryFileInfo = {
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
    val shuffleKey = Utils.makeShuffleKey(appId, shuffleId)
    withFileCreation(shuffleKey) {
      createDiskFileDuringRegistration(
        location,
        appId,
        shuffleId,
        fileName,
        userIdentifier,
        partitionType,
        partitionSplitEnabled,
        overrideStorageType)
    }
  }

  private[storage] def withFileCreation[T](shuffleKey: String)(create: => T): T = {
    startFileCreation(shuffleKey, evict = false)
    try create
    finally finishFileCreation(shuffleKey)
  }

  private[storage] def startFileCreation(shuffleKey: String, evict: Boolean): Unit =
    creationLock.synchronized {
      if ((stoppingCleanups && !(allowShutdownEviction && evict)) ||
        expiringShuffles.contains(shuffleKey)) {
        throw new IOException(s"Cannot create a file for shuffle $shuffleKey during cleanup")
      }
      activeFileCreations.update(shuffleKey, activeFileCreations.getOrElse(shuffleKey, 0) + 1)
    }

  private[storage] def finishFileCreation(shuffleKey: String): Unit =
    creationLock.synchronized {
      val remaining = activeFileCreations(shuffleKey) - 1
      if (remaining == 0) {
        activeFileCreations.remove(shuffleKey)
        if (stoppingCleanups && activeFileCreations.isEmpty) creationLock.notifyAll()
        if (!diskFileInfos.containsKey(shuffleKey) && !memoryFileInfos.containsKey(shuffleKey) &&
          !pendingRecovery.containsKey(shuffleKey)) {
          expiringShuffles.remove(shuffleKey)
        }
      } else activeFileCreations.update(shuffleKey, remaining)
    }

  private[storage] def abortDiskFileCreation(
      shuffleKey: String,
      fileName: String,
      fileInfo: DiskFileInfo): Unit = {
    val files = diskFileInfos.get(shuffleKey)
    if (files != null && (files.get(fileName) eq fileInfo)) {
      if (!fileInfo.isDFS) {
        // Index initialization failed. Only the data file was created by this registration.
        SecureLocalFileOperations.deleteFile(fileInfo.getLocalStorageRoot, fileInfo.getFile.toPath)
      }
      files.remove(fileName, fileInfo)
    }
  }

  private[storage] def createDiskFileDuringRegistration(
      location: PartitionLocation,
      appId: String,
      shuffleId: Int,
      fileName: String,
      userIdentifier: UserIdentifier,
      partitionType: PartitionType,
      partitionSplitEnabled: Boolean,
      overrideStorageType: StorageInfo.Type): (Flusher, DiskFileInfo, File) = {
    Utils.validateApplicationId(appId)
    val shuffleKey = Utils.makeShuffleKey(appId, shuffleId)
    val suggestedMountPoint = location.getStorageInfo.getMountPoint

    val storageType =
      if (overrideStorageType != null)
        overrideStorageType
      else location.getStorageInfo.getType

    var retryCount = 0
    var exception: IOException = null
    while (retryCount < conf.workerCreateWriterMaxAttempts) {
      val diskInfo = diskInfos.get(suggestedMountPoint)
      val dirs =
        if (diskInfo != null && diskInfo.isHealthy) {
          diskInfo.dirs
        } else {
          if (suggestedMountPoint.isEmpty) {
            logDebug(s"Location suggestedMountPoint is not set, return all healthy working dirs.")
          } else if (diskInfo == null) {
            logInfo(s"Disk info not found for suggestedMountPoint $suggestedMountPoint, return all healthy " +
              s"working dirs.")
          } else {
            logInfo(s"Disk(${diskInfo.mountPoint}) unavailable for $suggestedMountPoint, return all healthy" +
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
        diskFileInfos.computeIfAbsent(shuffleKey, diskFileInfoMapFunc).put(
          fileName,
          hdfsFileInfo)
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
        diskFileInfos.computeIfAbsent(shuffleKey, diskFileInfoMapFunc).put(
          fileName,
          s3FileInfo)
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
        diskFileInfos.computeIfAbsent(shuffleKey, diskFileInfoMapFunc).put(
          fileName,
          ossFileInfo)
        return (ossFlusher.get, ossFileInfo, null)
      } else if (dirs.nonEmpty && location.getStorageInfo.localDiskAvailable()) {
        val dir = dirs(getNextIndex % dirs.size)
        val mountPoint = DeviceInfo.getMountPoint(dir.getAbsolutePath, mountPoints)
        val shuffleDir = new File(dir, s"$appId/$shuffleId")
        val file = new File(shuffleDir, fileName)
        try {
          // The configured root is trusted; application-controlled components are created
          // only through the secure directory handles below.
          val root = Files.createDirectories(dir.toPath).toRealPath()
          val rootKey =
            if (workerGracefulShutdown) SecureLocalFileOperations.storageDirectoryKey(root) else ""
          val filePath = SecureLocalFileOperations.createFile(
            root,
            appId,
            shuffleId,
            fileName).toString
          localRootAliases.put(root.toString, dir)
          val fileMeta = getFileMeta(partitionType, mountPoint, conf.shuffleChunkSize)
          val storageType = diskInfos.get(mountPoint).storageType
          val diskFileInfo = new DiskFileInfo(
            userIdentifier,
            partitionSplitEnabled,
            fileMeta,
            filePath,
            storageType)
          diskFileInfo.setLocalStorageRoot(root)
          diskFileInfo.setLocalStorageRootKey(rootKey)
          logInfo(s"created file at $filePath")
          diskFileInfos.computeIfAbsent(shuffleKey, diskFileInfoMapFunc).put(
            fileName,
            diskFileInfo)
          return (
            localFlushers.get(mountPoint),
            diskFileInfo,
            dir)
        } catch {
          case invalid: SecureLocalFileOperations.InvalidStoragePathException =>
            throw invalid
          case fe: FileAlreadyExistsException =>
            logError("Failed to create fileWriter because of existed file", fe)
            throw fe
          case t: Throwable =>
            logError(
              s"Create FileWriter for ${file.getAbsolutePath} of mount $mountPoint " +
                s"failed, report to DeviceMonitor",
              t)
            deviceMonitor.reportNonCriticalError(
              mountPoint,
              new IOException(t),
              DiskStatus.READ_OR_WRITE_FAILURE)
            throw t
        }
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

object StorageManager {
  var hadoopFs: util.Map[StorageInfo.Type, FileSystem] = _
}
