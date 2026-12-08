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

import java.{lang, util}
import java.io.{File, IOException}
import java.nio.file.{FileAlreadyExistsException, Files, Paths}
import java.nio.file.attribute.FileTime
import java.util.concurrent.{Callable, ConcurrentHashMap, CountDownLatch, ExecutionException, Executor, Executors, LinkedBlockingQueue, ThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.concurrent.duration._

import io.netty.util.HashedWheelTimer
import org.apache.commons.io.FileUtils
import org.apache.hadoop.fs.FileSystem
import org.mockito.{ArgumentCaptor, Mockito, MockitoSugar}
import org.mockito.ArgumentMatchersSugar.any
import org.mockito.invocation.InvocationOnMock
import org.mockito.stubbing.{Answer, Stubber}
import org.scalatest.concurrent.Eventually
import org.scalatest.time.{Millis, Span}

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.CelebornConf.{WORKER_DISK_MONITOR_ENABLED, WORKER_DISK_RESERVE_RATIO, WORKER_DISK_RESERVE_SIZE, WORKER_GRACEFUL_SHUTDOWN_ENABLED, WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH, WORKER_GRACEFUL_SHUTDOWN_SAVE_COMMITTED_FILEINFO_INTERVAL, WORKER_STORAGE_DIRS, WORKER_STORAGE_EXPIRE_DIR_TIMEOUT}
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.meta.{DiskFileInfo, DiskInfo, DiskStatus, MemoryFileInfo, ReduceFileMeta, WorkerInfo, WorkerPartitionLocationInfo}
import org.apache.celeborn.common.metrics.source.Role
import org.apache.celeborn.common.protocol.{PartitionLocation, PartitionSplitMode, PartitionType, StorageInfo, TransportModuleConstants}
import org.apache.celeborn.common.protocol.message.ControlMessages.{CommitFiles, CommitFilesResponse, DestroyWorkerSlots, DestroyWorkerSlotsResponse, ReserveSlots, ReserveSlotsResponse}
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.rpc.{RpcCallContext, RpcEnv}
import org.apache.celeborn.common.util.{CelebornExitKind, JavaUtils, PbSerDeUtils, ThreadUtils, Utils}
import org.apache.celeborn.service.deploy.worker.{Controller, WorkerSource}
import org.apache.celeborn.service.deploy.worker.memory.MemoryManager

trait MockitoHelper extends MockitoSugar {
  def doReturn(toBeReturned: Any): Stubber = {
    Mockito.doReturn(toBeReturned, Nil: _*)
  }
}

class StorageManagerSuite extends CelebornFunSuite with MockitoHelper {

  test("local file creation checks canonical paths before creating directories") {
    withDiskFile(gracefulShutdown = false) { (manager, fileInfo, _) =>
      val workingDir = fileInfo.getFile.getParentFile.getParentFile.getParentFile.toPath
      // A sibling whose name shares the working-directory prefix is still outside it.
      val outside =
        Files.createDirectory(workingDir.resolveSibling(workingDir.getFileName + "-other"))
      val link = Files.createSymbolicLink(workingDir.resolve("linked-app"), outside)
      try {
        intercept[IOException] {
          manager.createDiskFile(
            genPartitionLocation(0, Array(0L)),
            "linked-app",
            1,
            "0-0-0",
            UserIdentifier("tenant", "user"),
            PartitionType.REDUCE,
            partitionSplitEnabled = false)
        }
        assert(!Files.exists(outside.resolve("1")))
        assert(!manager.shuffleKeySet().contains("linked-app-1"))
      } finally {
        Files.delete(link)
      }
      val (_, compatible, _) = manager.createDiskFile(
        genPartitionLocation(0, Array(0L)),
        "作业.v2",
        0,
        "0-0-0",
        UserIdentifier("tenant", "user"),
        PartitionType.REDUCE,
        partitionSplitEnabled = false)
      assert(compatible.getFile.isFile)
    }
  }

  test("shuffle cleanup checks canonical paths before removing metadata") {
    withDiskFile(gracefulShutdown = false) { (manager, fileInfo, _) =>
      // Warm java.io.File's canonical-path cache before changing the directory target.
      assert(fileInfo.getFile.getCanonicalFile.isFile)
      val appDir = fileInfo.getFile.getParentFile.getParentFile.toPath
      val movedAppDir = appDir.resolveSibling("moved-app")
      Files.move(appDir, movedAppDir)
      val outside = Files.createTempDirectory("shuffle-cleanup-")
      try {
        Files.createSymbolicLink(appDir, outside)
        val shuffleDir = Files.createDirectory(outside.resolve("0"))
        val file = Files.write(shuffleDir.resolve("0-0-0"), Array[Byte](1, 2, 3))
        withControlledDiskExecutor(manager) { (queued, drain) =>
          manager.cleanupExpiredShuffleKey(manager.shuffleKeySet(), cleanDB = false)
          assert(queued.size == 1)
          drain()
        }
        assert(Files.exists(file))
        assert(manager.getFileInfo("app-1-0", "0-0-0") eq fileInfo)
      } finally {
        Files.delete(appDir)
        Files.move(movedAppDir, appDir)
        JavaUtils.deleteRecursively(outside.toFile)
      }
    }
  }

  test("recovery skips invalid application identifiers and retains valid shuffles") {
    val root = Files.createTempDirectory("application-id-recovery-")
    val recoveryDir = Files.createDirectory(root.resolve("recovery"))
    val conf = new CelebornConf()
      .set(WORKER_STORAGE_DIRS, Seq(root.resolve("data").toString))
      .set(WORKER_GRACEFUL_SHUTDOWN_ENABLED, true)
      .set(WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH, recoveryDir.toString)
      .set(WORKER_GRACEFUL_SHUTDOWN_SAVE_COMMITTED_FILEINFO_INTERVAL, TimeUnit.HOURS.toMillis(1))
    var manager = new StorageManager(conf, new WorkerSource(conf))
    try {
      manager.localDisksSnapshot().foreach(_.setUsableSpace(Long.MaxValue))
      val (_, fileInfo, _) = manager.createDiskFile(
        genPartitionLocation(0, Array(0L)),
        "app-1",
        0,
        "0-0-0",
        UserIdentifier("tenant", "user"),
        PartitionType.REDUCE,
        partitionSplitEnabled = false)
      manager.notifyFileInfoCommitted("app-1-0", "0-0-0", fileInfo)
      manager.notifyFileInfoCommitted("../old-app-0", "0-0-0", fileInfo)
      manager.notifyFileInfoCommitted("malformed", "0-0-0", fileInfo)
      manager.notifyFileInfoCommitted("app-1-1", "0-0-0", fileInfo)
      manager.notifyFileInfoCommitted("other-app-0", "0-0-0", fileInfo)
      val (_, rawFile, _) = manager.createDiskFile(
        genPartitionLocation(0, Array(0L)),
        "raw-app",
        0,
        "0-0-0",
        UserIdentifier("tenant", "user"),
        PartitionType.REDUCE,
        partitionSplitEnabled = false)
      val workingDir = rawFile.getFile.getParentFile.getParentFile.getParentFile.toPath
      val nonNormalized = workingDir.resolve("unused/../raw-app/0/0-0-0")
      manager.notifyFileInfoCommitted(
        "raw-app-0",
        "0-0-0",
        new DiskFileInfo(
          rawFile.getUserIdentifier,
          false,
          rawFile.getFileMeta,
          nonNormalized.toString,
          rawFile.getStorageType))
      val dbField = classOf[StorageManager].getDeclaredFields.find(f =>
        f.getName == "db" || f.getName.endsWith("$$db")).get
      dbField.setAccessible(true)
      dbField.get(manager).asInstanceOf[org.apache.celeborn.service.deploy.worker.shuffledb.DB]
        .put(
          "SHUFFLE-KEY".getBytes(java.nio.charset.StandardCharsets.UTF_8),
          PbSerDeUtils.toPbFileInfoMap(new ConcurrentHashMap[String, DiskFileInfo]()),
          true)
      manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      manager = null
      manager = new StorageManager(conf, new WorkerSource(conf))
      assert(manager.shuffleKeySet().asScala == Set("app-1-0"))
      assert(manager.getFileInfo("../old-app-0", "0-0-0") == null)
      assert(manager.getFileInfo("app-1-0", "0-0-0") != null)
      assert(fileInfo.getFile.isFile)
    } finally {
      if (manager != null) {
        manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      }
      JavaUtils.deleteRecursively(root.toFile)
    }
  }

  test("unavailable committed partitions survive checkpoints and honor expiry after remount") {
    val root = Files.createTempDirectory("deferred-shuffle-recovery-")
    val volume = root.resolve("volume")
    val spare = root.resolve("spare")
    val detached = root.resolve("detached")
    val conf = new CelebornConf()
      .set(WORKER_STORAGE_DIRS, Seq(volume.toString, spare.toString))
      .set(WORKER_DISK_MONITOR_ENABLED, false)
      .set(WORKER_STORAGE_EXPIRE_DIR_TIMEOUT, Long.MaxValue)
      .set(WORKER_GRACEFUL_SHUTDOWN_ENABLED, true)
      .set(
        WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH,
        Files.createDirectory(root.resolve("recovery")).toString)
      .set(WORKER_GRACEFUL_SHUTDOWN_SAVE_COMMITTED_FILEINFO_INTERVAL, 500L)
    var manager = new StorageManager(conf, new WorkerSource(conf))
    def restart(): Unit = {
      manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      manager = null
      manager = new StorageManager(conf, new WorkerSource(conf))
    }
    def checkpoint(base: java.nio.file.Path, app: String, name: String): java.nio.file.Path = {
      val dir =
        Files.createDirectories(base.resolve(conf.workerWorkingDir).resolve(app).resolve("0"))
      val path = Files.write(dir.resolve(name), Array[Byte](1, 2, 3))
      val info = new DiskFileInfo(
        UserIdentifier("tenant", "user"),
        false,
        new ReduceFileMeta(1024),
        path.toString,
        StorageInfo.Type.HDD)
      manager.notifyFileInfoCommitted(s"$app-0", name, info)
      path
    }
    try {
      val live = checkpoint(volume, "app", "0-0-0")
      checkpoint(spare, "app", "1-0-0")
      val expired = checkpoint(volume, "expired", "0-0-0")
      Files.move(volume, detached)
      restart() // A mount without its volume can look like an empty working directory.
      assert(manager.getFileInfo("app-0", "0-0-0") == null)
      assert(manager.getFileInfo("app-0", "1-0-0") != null)
      assert(manager.shuffleKeySet().asScala == Set("app-0", "expired-0"))
      manager.cleanupExpiredShuffleKey(
        new util.HashSet[String](util.Collections.singleton("expired-0")))
      manager.saveAllCommittedFileInfosToDB()

      JavaUtils.deleteRecursively(volume.toFile)
      Files.createFile(volume) // On the next start this volume cannot accept new writers.
      restart()
      manager.localDisksSnapshot().foreach(_.setUsableSpace(Long.MaxValue))
      val writeDirs = manager.healthyLocalWorkingDirs()
      assert(writeDirs.size == 1)
      assert(manager.getFileInfo("expired-0", "0-0-0") == null)
      Files.delete(volume)
      Files.move(detached, volume)
      awaitCondition(manager.getFileInfo("app-0", "0-0-0") != null)
      assert(manager.getFileInfo("app-0", "1-0-0") != null)
      assert(manager.getFileInfo("expired-0", "0-0-0") == null)
      awaitCondition(!Files.exists(expired) && !manager.shuffleKeySet().contains("expired-0"))
      assert(manager.healthyLocalWorkingDirs() == writeDirs)
      assert(Files.readAllBytes(live).sameElements(Array[Byte](1, 2, 3)))
      restart()
      assert(manager.getFileInfo("app-0", "0-0-0") != null)
      assert(!manager.shuffleKeySet().contains("expired-0"))
    } finally {
      if (manager != null) manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      JavaUtils.deleteRecursively(root.toFile)
    }
  }

  test("recovery rejects files from an old root or an unconfigured DFS backend") {
    val root = Files.createTempDirectory("changed-recovery-root-")
    val conf = new CelebornConf()
      .set(WORKER_STORAGE_DIRS, Seq(root.resolve("old-data").toString))
      .set(WORKER_GRACEFUL_SHUTDOWN_ENABLED, true)
      .set(WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH, root.resolve("recovery").toString)
      .set(WORKER_GRACEFUL_SHUTDOWN_SAVE_COMMITTED_FILEINFO_INTERVAL, TimeUnit.HOURS.toMillis(1))
    var manager = new StorageManager(conf, new WorkerSource(conf))
    try {
      manager.localDisksSnapshot().foreach(_.setUsableSpace(Long.MaxValue))
      val (_, info, _) = manager.createDiskFile(
        genPartitionLocation(0, Array(0L)),
        "app-1",
        0,
        "0-0-0",
        UserIdentifier("t", "u"),
        PartitionType.REDUCE,
        partitionSplitEnabled = false)
      manager.notifyFileInfoCommitted("app-1-0", "0-0-0", info)
      val dfs = new DiskFileInfo(
        UserIdentifier("t", "u"),
        false,
        new ReduceFileMeta(1024),
        "hdfs://other/celeborn-worker/shuffle_data/dfs-app/0/0-0-0",
        StorageInfo.Type.HDFS)
      manager.notifyFileInfoCommitted("dfs-app-0", "0-0-0", dfs)
      manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      manager = null
      conf.set(WORKER_STORAGE_DIRS, Seq(root.resolve("new-data").toString))
      manager = new StorageManager(conf, new WorkerSource(conf))
      assert(manager.shuffleKeySet().isEmpty)
      assert(manager.committedFileInfos.isEmpty)
      assert(info.getFile.isFile)
    } finally {
      if (manager != null) manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      JavaUtils.deleteRecursively(root.toFile)
    }
  }

  test("reject invalid application identifiers before creating files or S3 directories") {
    withDiskFile(gracefulShutdown = false) { (manager, _, _) =>
      Seq("", ".", "..", "../outside", "/outside", "app/child", "app\\child", "file:outside")
        .foreach { appId =>
          Seq(
            StorageInfo.Type.HDD,
            StorageInfo.Type.HDFS,
            StorageInfo.Type.S3,
            StorageInfo.Type.OSS)
            .foreach { storageType =>
              intercept[IllegalArgumentException] {
                manager.createDiskFile(
                  genPartitionLocation(0, Array(0L)),
                  appId,
                  0,
                  "0-0-0",
                  UserIdentifier("tenant", "user"),
                  PartitionType.REDUCE,
                  partitionSplitEnabled = false,
                  overrideStorageType = storageType)
              }
            }
          intercept[IllegalArgumentException] {
            manager.createPartitionDataWriter(
              appId,
              0,
              null,
              0L,
              PartitionSplitMode.HARD,
              PartitionType.REDUCE,
              rangeReadFilter = false,
              userIdentifier = UserIdentifier("tenant", "user"),
              partitionSplitEnabled = false,
              isSegmentGranularityVisible = false)
          }
          intercept[IllegalArgumentException] {
            manager.ensureS3DirectoryForShuffleKey(appId, 0)
          }
          intercept[IllegalArgumentException] {
            manager.createMemoryFileInfo(
              appId,
              0,
              "0-0-0",
              UserIdentifier("tenant", "user"),
              PartitionType.REDUCE,
              partitionSplitEnabled = false)
          }
        }
      assert(manager.shuffleKeySet().asScala == Set("app-1-0"))
    }
  }

  test("skip invalid persisted shuffle identifiers before deleting files") {
    withDiskFile(gracefulShutdown = false) { (manager, _, _) =>
      val outside = Files.createTempDirectory("shuffle-cleanup-canary-")
      val canary = Files.write(outside.resolve("keep"), Array[Byte](1, 2, 3))
      val invalidKey = "../outside-0"
      val info = new DiskFileInfo(
        UserIdentifier("tenant", "user"),
        false,
        new ReduceFileMeta(1024),
        canary.toString,
        StorageInfo.Type.HDD)
      // Model metadata recovered from an older version without exposing a production mutator.
      val field = classOf[StorageManager].getDeclaredField("diskFileInfos")
      field.setAccessible(true)
      val diskFileInfos = field.get(manager).asInstanceOf[
        ConcurrentHashMap[String, ConcurrentHashMap[String, DiskFileInfo]]]
      diskFileInfos.computeIfAbsent(
        invalidKey,
        _ => JavaUtils.newConcurrentHashMap[String, DiskFileInfo]()).put("0-0-0", info)
      try {
        withControlledDiskExecutor(manager) { (queued, drain) =>
          manager.cleanupExpiredShuffleKey(manager.shuffleKeySet(), cleanDB = false)
          assert(queued.size == 1) // Only the valid shuffle schedules disk work.
          drain()
        }
        assert(Files.exists(canary))
        assert(diskFileInfos.containsKey(invalidKey))
        assert(!diskFileInfos.containsKey("app-1-0"))
      } finally {
        diskFileInfos.remove(invalidKey)
        JavaUtils.deleteRecursively(outside.toFile)
      }
    }
  }

  test("repeated shuffle expiry queues one cleanup per working directory and retries failure") {
    withDiskFile(gracefulShutdown = false, workingDirCount = 2) { (manager, first, _) =>
      val (_, second, _) = manager.createDiskFile(
        genPartitionLocation(1, Array(0L)),
        "app-1",
        0,
        "1-0-0",
        UserIdentifier("t", "u"),
        PartitionType.REDUCE,
        partitionSplitEnabled = false)
      assert(first.getLocalStorageRoot != second.getLocalStorageRoot)
      val keys = manager.shuffleKeySet()
      withControlledDiskExecutor(manager, rejectFirst = true) { (queued, drain) =>
        val shuffleDir = first.getFile.getParentFile
        val previous = shuffleDir.toPath.resolveSibling("saved")
        Files.move(shuffleDir.toPath, previous)
        Files.createFile(shuffleDir.toPath)
        try {
          manager.cleanupExpiredShuffleKey(keys)
          assert(queued.size == 1)
          manager.cleanupExpiredShuffleKey(keys)
          manager.cleanupExpiredShuffleKey(keys)
          assert(queued.size == 2)
          drain()
          assert(manager.getFileInfo("app-1-0", "0-0-0") eq first)
          assert(manager.getFileInfo("app-1-0", "1-0-0") == null)
        } finally {
          Files.delete(shuffleDir.toPath)
          Files.move(previous, shuffleDir.toPath)
        }
        manager.cleanupExpiredShuffleKey(keys)
        assert(queued.size == 1)
        drain()
        assert(manager.shuffleKeySet().isEmpty)
        assert(!first.getFile.exists())
      }
    }
  }

  test("queued shuffle deletion cannot be redirected to another application's directory") {
    withDiskFile(gracefulShutdown = false) { (manager, info, _) =>
      val app = info.getFile.getParentFile.getParentFile.toPath
      val original = app.resolveSibling("original-app")
      val other = Files.createDirectories(app.resolveSibling("other-app").resolve("0"))
      val live = Files.write(other.resolve("0-0-0"), Array[Byte](9, 8, 7))
      withControlledDiskExecutor(manager) { (queued, drain) =>
        manager.cleanupExpiredShuffleKey(manager.shuffleKeySet(), cleanDB = false)
        assert(queued.size == 1)
        Files.move(app, original)
        Files.createSymbolicLink(app, other.getParent)
        try {
          drain()
          assert(Files.readAllBytes(live).sameElements(Array[Byte](9, 8, 7)))
          assert(manager.getFileInfo("app-1-0", "0-0-0") eq info)
        } finally {
          Files.delete(app)
          Files.move(original, app)
        }
      }
    }
  }

  test("individual release cannot follow a replaced application directory") {
    withDiskFile(gracefulShutdown = false) { (manager, info, _) =>
      val app = info.getFile.getParentFile.getParentFile.toPath
      val moved = app.resolveSibling("original-app")
      Files.move(app, moved)
      val outside = Files.createTempDirectory("release-canary-")
      val target = Files.createDirectories(outside.resolve("0"))
      val canary = Files.write(target.resolve("0-0-0"), Array[Byte](1))
      Files.createSymbolicLink(app, outside)
      try {
        intercept[IOException](manager.cleanFile("app-1-0", "0-0-0"))
        assert(manager.getFileInfo("app-1-0", "0-0-0") eq info)
        assert(Files.readAllBytes(canary).sameElements(Array[Byte](1)))
      } finally {
        Files.delete(app)
        Files.move(moved, app)
        JavaUtils.deleteRecursively(outside.toFile)
      }
    }
  }

  test("MAP writer rejects a pre-existing index symlink") {
    withDiskFile(gracefulShutdown = false) { (manager, info, _) =>
      val root = info.getFile.getParentFile.getParentFile.getParentFile.toPath
      val location = genPartitionLocation(0, Array(0L))
      location.getStorageInfo.availableStorageTypes = StorageInfo.LOCAL_DISK_MASK
      val shuffle = Files.createDirectories(root.resolve("map-app/0"))
      val dataPath = shuffle.resolve(location.getFileName)
      val indexPath = Paths.get(Utils.getIndexFilePath(dataPath.toString))
      val outside = Files.createTempFile("index-canary-", ".data")
      Files.write(outside, Array[Byte](3, 4, 5))
      Files.createSymbolicLink(indexPath, outside)
      try {
        intercept[IOException] {
          manager.createPartitionDataWriter(
            "map-app",
            0,
            location,
            Long.MaxValue,
            PartitionSplitMode.HARD,
            PartitionType.MAP,
            rangeReadFilter = false,
            UserIdentifier("tenant", "user"),
            partitionSplitEnabled = false,
            isSegmentGranularityVisible = false)
        }
        assert(Files.isSymbolicLink(indexPath))
        assert(!Files.exists(dataPath))
        assert(Files.readAllBytes(outside).sameElements(Array[Byte](3, 4, 5)))
      } finally Files.deleteIfExists(outside)
    }
  }

  test("an IO_HANG disk is not probed before memory cleanup") {
    val root = Files.createTempDirectory("hung-disk-")
    val conf = new CelebornConf().set(WORKER_STORAGE_DIRS, Seq(root.toString))
    val manager = new StorageManager(conf, new WorkerSource(conf))
    val disk = manager.localDisksSnapshot().head
    val originalDirs = disk.dirs
    val badPath = mock[java.io.File]
    when(badPath.toPath).thenThrow(new AssertionError("IO_HANG mount was probed"))
    val dirsField = classOf[DiskInfo].getDeclaredField("dirs")
    dirsField.setAccessible(true)
    dirsField.set(disk, List(badPath))
    disk.setStatus(DiskStatus.IO_HANG)
    val info = new MemoryFileInfo(UserIdentifier("t", "u"), false, new ReduceFileMeta(1024))
    manager.memoryFileInfos.computeIfAbsent(
      "memory-app-0",
      _ => JavaUtils.newConcurrentHashMap[String, MemoryFileInfo]()).put("0-0-0", info)
    try {
      withControlledDiskExecutor(manager) { (queued, drain) =>
        manager.cleanupExpiredShuffleKey(manager.shuffleKeySet(), cleanDB = false)
        assert(queued.isEmpty)
        assert(manager.memoryFileInfos.isEmpty)
        org.mockito.Mockito.verify(badPath, org.mockito.Mockito.never()).toPath
      }
    } finally {
      dirsField.set(disk, originalDirs)
      disk.setStatus(DiskStatus.HEALTHY)
      manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      JavaUtils.deleteRecursively(root.toFile)
    }
  }

  test("[CELEBORN-926] saveAllCommittedFileInfosToDB cause IllegalMonitorStateException") {
    val conf = new CelebornConf().set(WORKER_GRACEFUL_SHUTDOWN_ENABLED, true)
    withTempStorageManager(conf) { storageManager =>
      // should not throw IllegalMonitorStateException exception
      storageManager.saveAllCommittedFileInfosToDB()
    }
  }

  test("shuffleKeySet includes shuffles held only in memory files") {
    val conf = new CelebornConf()
    withTempStorageManager(conf) { storageManager =>
      val fileInfo =
        new MemoryFileInfo(
          UserIdentifier("tenant", "user"),
          false,
          new ReduceFileMeta(8 * 1024 * 1024))
      storageManager.memoryFileInfos
        .computeIfAbsent("app-1-0", _ => JavaUtils.newConcurrentHashMap[String, MemoryFileInfo]())
        .put("0-0-0", fileInfo)
      assert(storageManager.shuffleKeySet().asScala == Set("app-1-0"))
    }
  }

  test("[CELEBORN-2495] committedFileInfos should not leak when graceful shutdown is disabled") {
    withDiskFile(gracefulShutdown = false) { (storageManager, fileInfo, _) =>
      storageManager.notifyFileInfoCommitted("app-1-0", "0-0-0", fileInfo)
      assert(storageManager.committedFileInfos.isEmpty)
      storageManager.cleanupExpiredShuffleKey(storageManager.shuffleKeySet())
      assert(storageManager.committedFileInfos.isEmpty)
    }
  }

  test("[CELEBORN-2495] committedFileInfos should be removed after expiry with graceful shutdown enabled") {
    withDiskFile(gracefulShutdown = true) { (storageManager, fileInfo, _) =>
      storageManager.notifyFileInfoCommitted("app-1-0", "0-0-0", fileInfo)
      assert(storageManager.committedFileInfos.get("app-1-0").get("0-0-0") eq fileInfo)
      storageManager.cleanupExpiredShuffleKey(storageManager.shuffleKeySet())
      awaitCondition(
        storageManager.shuffleKeySet().isEmpty && storageManager.committedFileInfos.isEmpty)
      assert(storageManager.committedFileInfos.isEmpty)
      assert(storageManager.shuffleKeySet().isEmpty)
    }
  }

  test(
    "[CELEBORN-2495] cleanup should remove metadata committed while waiting for a writer to close") {
    withDiskFile(gracefulShutdown = true) { (storageManager, fileInfo, conf) =>
      val manager = spy(storageManager)
      val closing = new CountDownLatch(1)
      val cleanupStarted = new CountDownLatch(1)
      val finishClose = new CountDownLatch(1)
      val tier = mock[TierWriterBase]
      val policy = mock[StoragePolicy]
      val constructorManager = mock[StorageManager]
      when(constructorManager.storagePolicy).thenReturn(policy)
      when(policy.createFileWriter(
        any[PartitionDataWriterContext],
        any[AtomicInteger],
        any[FlushNotifier])).thenReturn(tier)
      Mockito.doAnswer(new Answer[java.lang.Long] {
        override def answer(invocation: InvocationOnMock): java.lang.Long = {
          closing.countDown()
          assert(finishClose.await(30, TimeUnit.SECONDS))
          manager.notifyFileInfoCommitted("app-1-0", "0-0-0", fileInfo)
          0L
        }
      }).when(tier).close(false)

      // Exercise the real close/destroy monitor while controlling when commit completes.
      val context = new PartitionDataWriterContext(
        Long.MaxValue,
        PartitionSplitMode.HARD,
        false,
        genPartitionLocation(0, Array(0L)),
        "app-1",
        0,
        new UserIdentifier("t1", "u1"),
        PartitionType.REDUCE,
        false,
        false)
      val writer = new PartitionDataWriter(
        constructorManager,
        mock[WorkerSource],
        conf,
        DeviceMonitor.EmptyMonitor(),
        context)
      val writers = new ConcurrentHashMap[String, PartitionDataWriter]()
      writers.put(fileInfo.getFilePath, writer)
      manager.workingDirWriters.put(
        fileInfo.getFile.getParentFile.getParentFile.getParentFile,
        writers)
      Mockito.doAnswer(new Answer[java.lang.Boolean] {
        override def answer(invocation: InvocationOnMock): java.lang.Boolean = {
          cleanupStarted.countDown()
          invocation.callRealMethod().asInstanceOf[java.lang.Boolean]
        }
      }).when(manager).cleanFileInternal("app-1-0", fileInfo, failOnHdfsDeleteError = false)

      val expiredShuffleKeys = manager.shuffleKeySet()
      val pool = Executors.newFixedThreadPool(2)
      try {
        val closeResult = pool.submit(new Callable[java.lang.Long] {
          override def call(): java.lang.Long = writer.close()
        })
        assert(closing.await(30, TimeUnit.SECONDS))
        val cleanupResult = pool.submit(new Runnable {
          override def run(): Unit = manager.cleanupExpiredShuffleKey(expiredShuffleKeys)
        })
        assert(cleanupStarted.await(30, TimeUnit.SECONDS))
        finishClose.countDown()
        closeResult.get(30, TimeUnit.SECONDS)
        cleanupResult.get(30, TimeUnit.SECONDS)
        awaitCondition(manager.shuffleKeySet().isEmpty && manager.committedFileInfos.isEmpty)
        assert(manager.shuffleKeySet().isEmpty)
        assert(manager.committedFileInfos.isEmpty)
      } finally {
        finishClose.countDown()
        pool.shutdownNow()
        pool.awaitTermination(30, TimeUnit.SECONDS)
      }
    }
  }

  test("updateDiskInfosWithDiskReserveSize") {
    // reserve size set to 5g
    val conf = new CelebornConf().set(WORKER_DISK_RESERVE_SIZE, Utils.byteStringAsBytes("5g"))
    withTempStorageManager(conf) { storageManager =>
      val spyStorageManager = spy(storageManager)

      val diskInfo = new DiskInfo("/mnt/disk1", List.empty, null, conf)
      diskInfo.setUsableSpace(-1L)

      var diskSetSpace = (0L, 0L)
      doReturn(List(diskInfo)).when(spyStorageManager).localDisksSnapshot()
      doAnswer(diskSetSpace).when(spyStorageManager).getFileSystemReportedSpace(any)

      // disk usable 80g, total 80g, worker config 8EB
      diskSetSpace = (80 * 1024 * 1024 * 1024L, 80 * 1024 * 1024 * 1024L)
      diskInfo.configuredUsableSpace = Long.MaxValue
      spyStorageManager.updateDiskInfos()
      assert(diskInfo.actualUsableSpace == 75 * 1024 * 1024 * 1024L)

      // disk usable 80g, total 80g, worker config 50g
      diskInfo.configuredUsableSpace = 50 * 1024 * 1024 * 1024L
      diskInfo.setUsableSpace(-1L)
      spyStorageManager.updateDiskInfos()
      assert(diskInfo.actualUsableSpace == 50 * 1024 * 1024 * 1024L)

      // disk usable 10g, total 80g, worker config 20g
      diskSetSpace = (10 * 1024 * 1024 * 1024L, 80 * 1024 * 1024 * 1024L)
      diskInfo.configuredUsableSpace = 20 * 1024 * 1024 * 1024L
      diskInfo.setUsableSpace(-1L)
      spyStorageManager.updateDiskInfos()
      assert(diskInfo.actualUsableSpace == 5 * 1024 * 1024 * 1024L)

      // disk usable 10g, total 80g, worker config 5g
      diskInfo.configuredUsableSpace = 5 * 1024 * 1024 * 1024L
      diskInfo.setUsableSpace(-1L)
      spyStorageManager.updateDiskInfos()
      assert(diskInfo.actualUsableSpace == 5 * 1024 * 1024 * 1024L)

      // disk usable 5g, total 80g, worker config 20g
      diskSetSpace = (5 * 1024 * 1024 * 1024L, 80 * 1024 * 1024 * 1024L)
      diskInfo.configuredUsableSpace = 20 * 1024 * 1024 * 1024L
      diskInfo.setUsableSpace(-1L)
      spyStorageManager.updateDiskInfos()
      assert(diskInfo.actualUsableSpace == 0L)

      // disk usable 5g, total 80g, worker config 5g
      diskInfo.configuredUsableSpace = 5 * 1024 * 1024 * 1024L
      diskInfo.setUsableSpace(-1L)
      spyStorageManager.updateDiskInfos()
      assert(diskInfo.actualUsableSpace == 0L)

      // disk usable 1g, total 80g, worker config 20g
      diskSetSpace = (1 * 1024 * 1024 * 1024L, 80 * 1024 * 1024 * 1024L)
      diskInfo.configuredUsableSpace = 20 * 1024 * 1024 * 1024L
      diskInfo.setUsableSpace(-1L)
      spyStorageManager.updateDiskInfos()
      assert(diskInfo.actualUsableSpace == 0L)

      // disk usable 1g, total 80g, worker config 5g
      diskInfo.configuredUsableSpace = 5 * 1024 * 1024 * 1024L
      diskInfo.setUsableSpace(-1L)
      spyStorageManager.updateDiskInfos()
      assert(diskInfo.actualUsableSpace == 0L)

      conf.set(WORKER_STORAGE_DIRS, Seq("/mnt/disk1:capacity=100g"))
      diskInfo.configuredUsableSpace = conf.workerBaseDirs.head._2
      diskSetSpace = (Utils.byteStringAsBytes("1t"), Utils.byteStringAsBytes("1t"))
      spyStorageManager.updateDiskInfos()
      assert(diskInfo.actualUsableSpace == Utils.byteStringAsBytes("100g"))
      assert(diskInfo.totalSpace == Utils.byteStringAsBytes("1t"))

      diskSetSpace = (Utils.byteStringAsBytes("15g"), Utils.byteStringAsBytes("1t"))
      spyStorageManager.updateDiskInfos()
      assert(diskInfo.actualUsableSpace == Utils.byteStringAsBytes("10g"))

      diskSetSpace = (Utils.byteStringAsBytes("5g"), Utils.byteStringAsBytes("1t"))
      spyStorageManager.updateDiskInfos()
      assert(diskInfo.actualUsableSpace == 0L)
    }
  }

  test("disk reserve uses the same physical capacity snapshot as usable space") {
    val conf = new CelebornConf()
      .set(WORKER_DISK_RESERVE_SIZE, Utils.byteStringAsBytes("20g"))
      .set(WORKER_DISK_RESERVE_RATIO, 0.25)
    withTempStorageManager(conf) { storageManager =>
      val spyStorageManager = spy(storageManager)
      val diskInfo = new DiskInfo("/mnt/disk1", List.empty, null, conf)
      diskInfo.configuredUsableSpace = conf.workerBaseDirs.head._2
      var diskSetSpace = (Utils.byteStringAsBytes("100g"), Utils.byteStringAsBytes("100g"))
      doReturn(List(diskInfo)).when(spyStorageManager).localDisksSnapshot()
      doAnswer(diskSetSpace).when(spyStorageManager).getFileSystemReportedSpace(any)

      spyStorageManager.updateDiskInfos()
      assert(diskInfo.actualUsableSpace == Utils.byteStringAsBytes("75g"))
      assert(diskInfo.totalSpace == Utils.byteStringAsBytes("100g"))

      diskSetSpace = (Utils.byteStringAsBytes("35g"), Utils.byteStringAsBytes("100g"))
      spyStorageManager.updateDiskInfos()
      assert(diskInfo.actualUsableSpace == Utils.byteStringAsBytes("10g"))

      diskSetSpace = (Utils.byteStringAsBytes("40g"), Utils.byteStringAsBytes("40g"))
      spyStorageManager.updateDiskInfos()
      assert(diskInfo.actualUsableSpace == Utils.byteStringAsBytes("20g"))
      assert(diskInfo.totalSpace == Utils.byteStringAsBytes("40g"))

      diskSetSpace = (Utils.byteStringAsBytes("15g"), Utils.byteStringAsBytes("40g"))
      spyStorageManager.updateDiskInfos()
      assert(diskInfo.actualUsableSpace == 0L)
    }
  }

  test("[CELEBORN-2310] Ensure createFile rejected with disks are full, but status is HEALTHY") {
    val conf = new CelebornConf().set(WORKER_DISK_RESERVE_SIZE, Utils.byteStringAsBytes("5g"))
    withTempStorageManager(conf) { storageManager =>
      val spyStorageManager = spy(storageManager)
      val diskInfo = new DiskInfo("/", List.empty, null, conf)
      diskInfo.setUsableSpace(-1L)
      // Should fail even if the status is HEALTHY
      diskInfo.setStatus(DiskStatus.HEALTHY)
      doReturn(List(diskInfo)).when(spyStorageManager).localDisksSnapshot()

      val partitionLocation = genPartitionLocation(0, Array(0L))

      try {
        val file = storageManager.createDiskFile(
          partitionLocation,
          "myAppId",
          0,
          "myFile",
          new UserIdentifier("t1", "u1"),
          PartitionType.REDUCE,
          partitionSplitEnabled = false)
        fail("Should throw IOException when disks are full")
      } catch {
        case e: IOException =>
          assert(e.getMessage.equals(
            s"No available disks! suggested mountPoint ${partitionLocation.getStorageInfo.getMountPoint}"))
        case e: Throwable =>
          fail(s"Should throw IOException, but got ${e.getClass.getSimpleName}", e)
      }
    }
  }

  test("cleanFile keeps an HDFS file it could not delete for a retry or shuffle expiry") {
    val hdfsDir = Files.createTempDirectory("celeborn-hdfs")
    val conf = new CelebornConf()
      .set(CelebornConf.ACTIVE_STORAGE_TYPES.key, "HDFS")
      .set(CelebornConf.HDFS_DIR.key, hdfsDir.toUri.toString)
    val hadoopFsBefore = StorageManager.hadoopFs
    val storageManager = new StorageManager(conf, new WorkerSource(conf))
    val fs = mock[FileSystem]
    StorageManager.hadoopFs = Map[StorageInfo.Type, FileSystem](StorageInfo.Type.HDFS -> fs).asJava
    try {
      val shuffleKey = "app-1"
      def createReplicaFile(fileName: String): (DiskFileInfo, PartitionDataWriter) = {
        val location =
          new PartitionLocation(0, 0, "localhost", 0, 0, 0, 0, PartitionLocation.Mode.REPLICA)
        location.setStorageInfo(
          new StorageInfo("", StorageInfo.Type.HDFS, StorageInfo.ALL_TYPES_AVAILABLE_MASK))
        val fileInfo = storageManager.createDiskFile(
          location,
          "app",
          1,
          fileName,
          new UserIdentifier("t1", "u1"),
          PartitionType.REDUCE,
          partitionSplitEnabled = false,
          StorageInfo.Type.HDFS)._2
        val writer = mock[PartitionDataWriter]
        storageManager.hdfsWriters.put(fileInfo.getFilePath, writer)
        (fileInfo, writer)
      }

      // Every delete fails: the file stays tracked and each retry deletes again.
      val (retried, writer) = createReplicaFile("0-0-1")
      when(fs.exists(retried.getDfsPath)).thenReturn(true)
      Seq(1, 2).foreach { attempt =>
        intercept[IOException](storageManager.cleanFile(shuffleKey, "0-0-1"))
        assert(storageManager.getFileInfo(shuffleKey, "0-0-1") != null)
        verify(fs, times(attempt)).delete(retried.getDfsPath, false)
      }
      verify(writer).destroy(any[IOException])
      assert(!storageManager.hdfsWriters.containsKey(retried.getFilePath))
      // A leftover sidecar file also keeps it tracked.
      when(fs.exists(retried.getDfsPath)).thenReturn(false)
      when(fs.exists(retried.getDfsIndexPath)).thenReturn(true)
      intercept[IOException](storageManager.cleanFile(shuffleKey, "0-0-1"))
      assert(storageManager.getFileInfo(shuffleKey, "0-0-1") != null)
      when(fs.exists(retried.getDfsIndexPath)).thenReturn(false)
      storageManager.cleanFile(shuffleKey, "0-0-1")
      assert(storageManager.getFileInfo(shuffleKey, "0-0-1") == null)

      // Shuffle expiry during a failed delete still finds the file and deletes the directory.
      val (expired, _) = createReplicaFile("1-0-1")
      val (sibling, siblingWriter) = createReplicaFile("2-0-1")
      val dir = expired.getDfsPath.getParent
      val expiredShuffles = new util.HashSet(Seq(shuffleKey).asJava)
      when(fs.exists(dir)).thenReturn(true)
      storageManager.cleanupExpiredShuffleKey(expiredShuffles)
      verify(fs).delete(dir, true)
      assert(storageManager.getFileInfo(shuffleKey, "1-0-1") eq expired)
      assert(storageManager.getFileInfo(shuffleKey, "2-0-1") eq sibling)
      verify(siblingWriter).destroy(any[IOException])
      when(fs.exists(dir)).thenReturn(false)
      when(fs.exists(expired.getDfsPath)).thenAnswer { (_: InvocationOnMock) =>
        storageManager.cleanupExpiredShuffleKey(expiredShuffles)
        true
      }
      intercept[IOException](storageManager.cleanFile(shuffleKey, "1-0-1"))
      verify(fs, times(2)).delete(dir, true)
      assert(storageManager.shuffleKeySet().isEmpty)
    } finally {
      StorageManager.hadoopFs = hadoopFsBefore
      FileUtils.deleteDirectory(hdfsDir.toFile)
    }
  }

  test("a discarded file that could not be deleted is deleted again before its path is reused") {
    withDiskFile(gracefulShutdown = false) { (storageManager, fileInfo, _) =>
      def createFile(): DiskFileInfo = storageManager.createDiskFile(
        genPartitionLocation(0, Array(0L)),
        "app-1",
        0,
        "0-0-0",
        new UserIdentifier("t1", "u1"),
        PartitionType.REDUCE,
        partitionSplitEnabled = false)._2

      val shuffleDir = fileInfo.getFile.getParentFile
      assert(shuffleDir.setWritable(false))
      try {
        assume(!shuffleDir.canWrite, "files can still be deleted from a read-only dir")
        intercept[IOException](
          storageManager.discardCreatedDiskFile("app-1-0", "0-0-0", fileInfo))
        assert(storageManager.getFileInfo("app-1-0", "0-0-0") == null)
        // Still undeletable, so it still blocks its path.
        intercept[FileAlreadyExistsException](createFile())
      } finally {
        shuffleDir.setWritable(true)
      }

      val recreated = createFile()
      assert(recreated.getFilePath === fileInfo.getFilePath)
    }
  }

  private def awaitCondition(condition: => Boolean): Unit = {
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
    while (!condition && System.nanoTime() < deadline) Thread.sleep(10)
    assert(condition)
  }

  private def withControlledDiskExecutor(manager: StorageManager, rejectFirst: Boolean = false)(
      run: (mutable.ArrayBuffer[Runnable], () => Unit) => Unit): Unit = {
    val field = classOf[StorageManager].getDeclaredField("diskOperators")
    field.setAccessible(true)
    val operators = field.get(manager).asInstanceOf[ConcurrentHashMap[String, ThreadPoolExecutor]]
    val original = operators.asScala.toMap
    val queued = mutable.ArrayBuffer.empty[Runnable]
    val executor =
      new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue[Runnable]()) {
        private var reject = rejectFirst
        override def execute(task: Runnable): Unit = queued.synchronized {
          if (reject) {
            reject = false
            throw new java.util.concurrent.RejectedExecutionException
          }
          queued += task
        }
      }
    original.keys.foreach(operators.put(_, executor))
    def drain(): Unit = {
      while (queued.nonEmpty) queued.remove(0).run()
    }
    try run(queued, () => drain())
    finally {
      drain()
      original.foreach { case (mount, operator) => operators.put(mount, operator) }
      executor.shutdownNow()
    }
  }

  test("queued application cleanup preserves a newly registered shuffle") {
    withDiskFile(gracefulShutdown = false) { (manager, info, _) =>
      val workingDir = info.getFile.getParentFile.getParentFile.getParentFile.toPath
      val app = Files.createDirectory(workingDir.resolve("new-app"))
      val orphan = Files.createDirectory(workingDir.resolve("orphan-app"))
      Seq(app, orphan).foreach(Files.setLastModifiedTime(_, FileTime.fromMillis(1L)))
      val field = classOf[StorageManager].getDeclaredField("diskOperators")
      field.setAccessible(true)
      val operators = field.get(manager).asInstanceOf[ConcurrentHashMap[String, ThreadPoolExecutor]]
      val original = operators.asScala.toMap
      val queued = mutable.ArrayBuffer.empty[Runnable]
      val executor =
        new ThreadPoolExecutor(
          1,
          1,
          0L,
          TimeUnit.MILLISECONDS,
          new LinkedBlockingQueue[Runnable]()) {
          override def execute(task: Runnable): Unit = queued.synchronized { queued += task }
        }
      original.keys.foreach(operators.put(_, executor))
      try {
        manager.cleanupExpiredAppDirs(System.currentTimeMillis())
        val tasks = queued.synchronized(queued.toList)
        assert(tasks.size >= 2)
        val (_, fresh, _) = manager.createDiskFile(
          genPartitionLocation(0, Array(0L)),
          "new-app",
          1,
          "0-0-0",
          new UserIdentifier("t1", "u1"),
          PartitionType.REDUCE,
          partitionSplitEnabled = false)
        // Keep the application timestamp stale so only the registration protects it.
        Files.setLastModifiedTime(app, FileTime.fromMillis(1L))
        tasks.foreach(_.run())
        assert(fresh.getFile.isFile)
        assert(!Files.exists(orphan))
      } finally {
        original.foreach { case (mount, operator) => operators.put(mount, operator) }
        executor.shutdownNow()
      }
    }
  }

  test("running application cleanup allows other directories and memory writes") {
    withDiskFile(gracefulShutdown = false, workingDirCount = 2) { (manager, _, _) =>
      val workingDirs = manager.healthyLocalWorkingDirs()
      assert(workingDirs.size == 2)
      val appId = "cleanup-app"
      // The next round-robin choice is the second working directory.
      val first = Files.createDirectories(workingDirs.last.toPath.resolve(appId)).toFile
      val second = Files.createDirectories(workingDirs.head.toPath.resolve(appId)).toFile
      Seq(first, second).foreach(dir =>
        Files.setLastModifiedTime(dir.toPath, FileTime.fromMillis(1L)))
      val cutoff = System.currentTimeMillis()
      val cleaner = Executors.newSingleThreadExecutor()
      val started = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val cleanup = manager.applicationDirectoryCleanup
      val user = new UserIdentifier("t1", "u1")
      try {
        cleanup.submit(List((first, cleaner)), cutoff, Set.empty) { dir =>
          started.countDown()
          assert(release.await(20, TimeUnit.SECONDS))
          FileUtils.deleteDirectory(dir)
        }
        assert(started.await(20, TimeUnit.SECONDS))

        val inline: Executor = (task: Runnable) => task.run()
        cleanup.submit(List((second, inline)), cutoff, Set.empty)(FileUtils.deleteDirectory)
        assert(!second.exists())

        val (_, fresh, _) = manager.createDiskFile(
          genPartitionLocation(0, Array(0L)),
          appId,
          1,
          "0-0-0",
          user,
          PartitionType.REDUCE,
          partitionSplitEnabled = false)
        assert(fresh.getFile.getParentFile.getParentFile == second)
        val memory = manager.createMemoryFileInfo(
          appId,
          2,
          "0-0-0",
          user,
          PartitionType.REDUCE,
          partitionSplitEnabled = false)
        assert(manager.getFileInfo(Utils.makeShuffleKey(appId, 2), "0-0-0") eq memory)

        release.countDown()
        cleaner.shutdown()
        assert(cleaner.awaitTermination(20, TimeUnit.SECONDS))
        assert(!first.exists())
        assert(fresh.getFile.exists())
      } finally {
        // This test only creates memory metadata, without registering a writer.
        manager.memoryFileInfos.remove(Utils.makeShuffleKey(appId, 2))
        release.countDown()
        cleaner.shutdownNow()
        assert(cleaner.awaitTermination(20, TimeUnit.SECONDS))
      }
    }
  }

  test("a writer waits for cleanup of the only local working directory") {
    checkWriterWaitingForCleanup(diskFailsDuringWait = false)
  }

  test("a writer rechecks disk health after waiting for directory cleanup") {
    checkWriterWaitingForCleanup(diskFailsDuringWait = true)
  }

  private def checkWriterWaitingForCleanup(diskFailsDuringWait: Boolean): Unit = {
    withDiskFile(gracefulShutdown = false) { (manager, _, _) =>
      val appId = "cleanup-app"
      val appDir =
        Files.createDirectory(manager.healthyLocalWorkingDirs().head.toPath.resolve(appId))
          .toFile
      Files.setLastModifiedTime(appDir.toPath, FileTime.fromMillis(1L))
      val cleanup = manager.applicationDirectoryCleanup
      val cleaner = Executors.newSingleThreadExecutor()
      val started = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val writerThread = new AtomicReference[Thread]()
      val writer = Executors.newSingleThreadExecutor { task =>
        val thread = new Thread(task, "cleanup-wait-test-writer")
        writerThread.set(thread)
        thread
      }
      try {
        cleanup.submit(List((appDir, cleaner)), System.currentTimeMillis(), Set.empty) { dir =>
          started.countDown()
          assert(release.await(20, TimeUnit.SECONDS))
          FileUtils.deleteDirectory(dir)
        }
        assert(started.await(20, TimeUnit.SECONDS))
        assert(cleanup.awaitAvailableDirectory(
          List(appDir),
          TimeUnit.MILLISECONDS.toNanos(10)).isEmpty)

        val created = writer.submit(new Callable[DiskFileInfo] {
          override def call(): DiskFileInfo = manager.createDiskFile(
            genPartitionLocation(0, Array(0L)),
            appId,
            1,
            "0-0-0",
            new UserIdentifier("t1", "u1"),
            PartitionType.REDUCE,
            partitionSplitEnabled = false)._2
        })
        Eventually.eventually(
          Eventually.timeout(Span(900, Millis)),
          Eventually.interval(Span(5, Millis))) {
          assert(writerThread.get().getState == Thread.State.TIMED_WAITING)
        }
        assert(!created.isDone)
        if (diskFailsDuringWait) {
          manager.localDisksSnapshot().head.setStatus(DiskStatus.CRITICAL_ERROR)
        }
        release.countDown()
        if (diskFailsDuringWait) {
          val failure = intercept[ExecutionException](created.get(20, TimeUnit.SECONDS))
          assert(failure.getCause.isInstanceOf[IOException])
          assert(failure.getCause.getMessage.contains("No available disks"))
          assert(!appDir.exists())
        } else {
          assert(created.get(20, TimeUnit.SECONDS).getFile.isFile)
        }
      } finally {
        release.countDown()
        cleaner.shutdownNow()
        writer.shutdownNow()
        assert(cleaner.awaitTermination(20, TimeUnit.SECONDS))
        assert(writer.awaitTermination(20, TimeUnit.SECONDS))
      }
    }
  }

  test("overlapping partition operations leave RPC threads free for other partitions") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, conf) =>
      val disk = manager.localDisksSnapshot().head
      val appId = "app-slot-mount"
      val shuffleId = 1
      val shuffleKey = Utils.makeShuffleKey(appId, shuffleId)
      val missingMount = new File(disk.dirs.head, "missing-mount").getAbsolutePath

      def newPrimary(id: Int): PartitionLocation = {
        val location = genPartitionLocation(0, Array(0L))
        location.setId(id)
        location.setStorageInfo(new StorageInfo(
          missingMount,
          StorageInfo.Type.HDD,
          StorageInfo.LOCAL_DISK_MASK))
        location
      }

      val rpcEnv = newSlotRpcEnv(conf)
      val controller = newSlotController(manager, conf, rpcEnv)
      val creating = new CountDownLatch(1)
      val finishCreation = new CountDownLatch(1)
      val creations = new AtomicInteger
      val creators = new ThreadPoolExecutor(
        2,
        2,
        0L,
        TimeUnit.MILLISECONDS,
        new LinkedBlockingQueue[Runnable]()) {
        override def beforeExecute(thread: Thread, task: Runnable): Unit = {
          if (creations.getAndIncrement() == 0) {
            creating.countDown()
            assert(finishCreation.await(30, TimeUnit.SECONDS))
          }
        }
      }
      val deferred = ThreadUtils.newDaemonFixedThreadPool(2, "test-partition-operations")
      controller.createWriterThreadPool = creators
      controller.deferredPartitionOperationPool = deferred
      try {
        val worker = rpcEnv.setupEndpoint("partition-operations", controller)
        val primary = newPrimary(0)
        val other = newPrimary(1)
        val first = worker.ask[ReserveSlotsResponse](reserveSlots(appId, shuffleId, primary))
        assert(creating.await(10, TimeUnit.SECONDS))
        val duplicate = worker.ask[ReserveSlotsResponse](reserveSlots(appId, shuffleId, primary))

        assert(ThreadUtils.awaitResult(
          worker.ask[ReserveSlotsResponse](reserveSlots(appId, shuffleId, other)),
          10.seconds).status == StatusCode.SUCCESS)
        assert(!first.isCompleted && !duplicate.isCompleted)
        assert(disk.activeSlots == 1)
        assert(other.getStorageInfo.getMountPoint == missingMount)

        val pendingDestroy =
          worker.ask[DestroyWorkerSlotsResponse](destroySlot(shuffleKey, primary))
        assert(ThreadUtils.awaitResult(
          worker.ask[DestroyWorkerSlotsResponse](destroySlot(shuffleKey, other)),
          10.seconds).status == StatusCode.SUCCESS)
        assert(!pendingDestroy.isCompleted)
        assert(disk.activeSlots == 0)

        finishCreation.countDown()
        assert(ThreadUtils.awaitResult(first, 10.seconds).status == StatusCode.SUCCESS)
        assert(ThreadUtils.awaitResult(duplicate, 10.seconds).status == StatusCode.SUCCESS)
        assert(ThreadUtils.awaitResult(pendingDestroy, 10.seconds).status == StatusCode.SUCCESS)
        assert(creations.get() == 2)
        assert(disk.activeSlots == 0)
        assert(controller.partitionLocationInfo.emptyShuffle(shuffleKey))
        assert(manager.getFileInfo(shuffleKey, primary.getFileName) == null)
      } finally {
        finishCreation.countDown()
        rpcEnv.shutdown()
        rpcEnv.awaitTermination()
        Seq(creators, deferred).foreach { pool =>
          pool.shutdown()
          assert(pool.awaitTermination(20, TimeUnit.SECONDS))
        }
      }
    }
  }

  test("unrelated RPCs proceed while reservations for distinct partitions wait for writers") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, conf) =>
      val rpcEnv = newSlotRpcEnv(conf)
      val controller = newSlotController(manager, conf, rpcEnv)
      val appId = "app-pending-reservations"
      val shuffleId = 1
      val shuffleKey = Utils.makeShuffleKey(appId, shuffleId)
      val committing = localSlotLocation(0)
      val destroying = localSlotLocation(1)
      val waitingLocations = List(localSlotLocation(2), localSlotLocation(3))
      val creating = new CountDownLatch(waitingLocations.size)
      val unblock = new CountDownLatch(1)
      val creators = new ThreadPoolExecutor(
        2,
        2,
        0L,
        TimeUnit.MILLISECONDS,
        new LinkedBlockingQueue[Runnable]()) {
        override def beforeExecute(thread: Thread, task: Runnable): Unit = {
          creating.countDown()
          assert(unblock.await(30, TimeUnit.SECONDS))
        }
      }
      val deferred = ThreadUtils.newDaemonFixedThreadPool(2, "test-distinct-reservations")
      controller.deferredPartitionOperationPool = deferred
      controller.commitThreadPool = ThreadUtils.newDaemonFixedThreadPool(1, "test-slot-committer")
      controller.asyncReplyPool = Executors.newSingleThreadScheduledExecutor()
      controller.timer =
        new HashedWheelTimer(ThreadUtils.namedSingleThreadFactory("test-slot-timer"))
      controller.shuffleMapperAttempts = new ConcurrentHashMap()
      controller.shuffleCommitInfos = new ConcurrentHashMap()
      try {
        val worker = rpcEnv.setupEndpoint("distinct-partition-operations", controller)
        assert(ThreadUtils.awaitResult(
          worker.ask[ReserveSlotsResponse](reserveSlots(appId, shuffleId, committing, destroying)),
          10.seconds).status == StatusCode.SUCCESS)
        assert(controller.workerInfo.usedSlots() == 2)

        controller.createWriterThreadPool = creators
        val waiting = waitingLocations.map { location =>
          worker.ask[ReserveSlotsResponse](reserveSlots(appId, shuffleId, location))
        }
        assert(creating.await(10, TimeUnit.SECONDS))

        // Each retry waits for its predecessor without using a thread, but consumes a permit.
        val queued = waitingLocations.map { location =>
          val context = mock[RpcCallContext]
          controller.receiveAndReply(context)(reserveSlots(appId, shuffleId, location))
          context
        }
        val overloaded = ThreadUtils.awaitResult(
          worker.ask[ReserveSlotsResponse](reserveSlots(appId, shuffleId, localSlotLocation(4))),
          10.seconds)
        assert(overloaded.status == StatusCode.RESERVE_SLOTS_FAILED)

        assert(ThreadUtils.awaitResult(
          worker.ask[CommitFilesResponse](CommitFiles(
            appId,
            shuffleId,
            List(committing.getUniqueId).asJava,
            util.Collections.emptyList[String](),
            Array(0),
            0L)),
          10.seconds).status == StatusCode.SUCCESS)
        assert(ThreadUtils.awaitResult(
          worker.ask[DestroyWorkerSlotsResponse](destroySlot(shuffleKey, destroying)),
          10.seconds).status == StatusCode.SUCCESS)
        assert(waiting.forall(!_.isCompleted))
        assert(controller.workerInfo.usedSlots() == 0)

        unblock.countDown()
        waiting.foreach { response =>
          assert(ThreadUtils.awaitResult(response, 10.seconds).status == StatusCode.SUCCESS)
        }
        queued.foreach { context =>
          Mockito.verify(context, Mockito.timeout(10000))
            .reply(ReserveSlotsResponse(StatusCode.SUCCESS))
        }
        assert(controller.workerInfo.usedSlots() == waitingLocations.size)
      } finally {
        unblock.countDown()
        rpcEnv.shutdown()
        rpcEnv.awaitTermination()
        Seq(deferred, creators, controller.commitThreadPool, controller.asyncReplyPool).foreach {
          pool =>
            pool.shutdown()
            assert(pool.awaitTermination(20, TimeUnit.SECONDS))
        }
        controller.timer.stop()
      }
    }
  }

  test("a failed slot reservation removes earlier writers from disk and storage indexes") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, conf) =>
      val appId = "app-partial-reservation"
      val shuffleId = 1
      val shuffleKey = Utils.makeShuffleKey(appId, shuffleId)
      val first = localSlotLocation(0)
      val conflicting = localSlotLocation(1)
      val workingDir = manager.healthyLocalWorkingDirs().head
      val shuffleDir = Files.createDirectories(workingDir.toPath.resolve(s"$appId/$shuffleId"))
      val existingFile = Files.createFile(shuffleDir.resolve(conflicting.getFileName))
      val createdFile = shuffleDir.resolve(first.getFileName).toFile
      val controller = newSlotController(manager, conf)
      val deferred = ThreadUtils.newDaemonFixedThreadPool(1, "test-reservation-rollback")
      controller.deferredPartitionOperationPool = deferred
      try {
        val context = mock[RpcCallContext]
        controller.receiveAndReply(context)(reserveSlots(appId, shuffleId, first, conflicting))
        val response = ArgumentCaptor.forClass(classOf[ReserveSlotsResponse])
        Mockito.verify(context, Mockito.timeout(10000)).reply(response.capture())
        assert(response.getValue.status == StatusCode.RESERVE_SLOTS_FAILED)
        assert(!createdFile.exists())
        assert(manager.getFileInfo(shuffleKey, first.getFileName) == null)
        assert(!manager.workingDirWriters.get(workingDir).containsKey(createdFile.getPath))
        assert(Files.exists(existingFile))
        assert(controller.workerInfo.usedSlots() == 0)
      } finally {
        deferred.shutdown()
        assert(deferred.awaitTermination(20, TimeUnit.SECONDS))
      }
    }
  }

  test("parallel reservation timeout rolls back both completed and late writers") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, conf) =>
      val appId = "app-reservation-timeout"
      val shuffleId = 1
      val shuffleKey = Utils.makeShuffleKey(appId, shuffleId)
      val first = localSlotLocation(0)
      val late = localSlotLocation(1)
      val lateCreated = new CountDownLatch(1)
      val interrupted = new CountDownLatch(1)
      val finishLate = new CountDownLatch(1)
      val blockFirstAttempt = new AtomicBoolean(true)
      val storage = spy(manager)
      Mockito.doAnswer(new Answer[PartitionDataWriter] {
        override def answer(invocation: InvocationOnMock): PartitionDataWriter = {
          val writer = invocation.callRealMethod().asInstanceOf[PartitionDataWriter]
          val location = invocation.getArgument[PartitionLocation](2)
          if (location.getId == late.getId && blockFirstAttempt.compareAndSet(true, false)) {
            lateCreated.countDown()
            try {
              assert(finishLate.await(20, TimeUnit.SECONDS))
            } catch {
              case _: InterruptedException =>
                interrupted.countDown()
                // An operation can complete successfully even if cancel interrupts its caller.
                assert(finishLate.await(20, TimeUnit.SECONDS))
            }
          }
          writer
        }
      }).when(storage).createPartitionDataWriter(
        any[String],
        any[Int],
        any[PartitionLocation],
        any[Long],
        any[PartitionSplitMode],
        any[PartitionType],
        any[Boolean],
        any[UserIdentifier],
        any[Boolean],
        any[Boolean])

      val controller = newSlotController(
        storage,
        conf.clone().set(CelebornConf.WORKER_WRITER_CREATE_PARALLEL_TIMEOUT, 2000L))
      val creators = ThreadUtils.newDaemonFixedThreadPool(2, "test-timed-out-creators")
      val deferred = ThreadUtils.newDaemonFixedThreadPool(1, "test-timed-out-reservations")
      controller.createWriterThreadPool = creators
      controller.deferredPartitionOperationPool = deferred
      try {
        val context = mock[RpcCallContext]
        controller.receiveAndReply(context)(reserveSlots(appId, shuffleId, first, late))
        assert(lateCreated.await(10, TimeUnit.SECONDS))
        val lateFile = manager.getFileInfo(shuffleKey, late.getFileName).asInstanceOf[DiskFileInfo]
        val response = ArgumentCaptor.forClass(classOf[ReserveSlotsResponse])
        Mockito.verify(context, Mockito.timeout(10000)).reply(response.capture())
        assert(response.getValue.status == StatusCode.RESERVE_SLOTS_FAILED)
        assert(interrupted.await(10, TimeUnit.SECONDS))

        val workingDir = manager.healthyLocalWorkingDirs().head
        val firstFile = new File(workingDir, s"$appId/$shuffleId/${first.getFileName}")
        assert(!firstFile.exists())
        assert(manager.getFileInfo(shuffleKey, first.getFileName) == null)
        assert(!manager.workingDirWriters.get(workingDir).containsKey(firstFile.getPath))
        assert(lateFile.getFile.isFile)
        assert(controller.workerInfo.usedSlots() == 0)

        val retry = mock[RpcCallContext]
        controller.receiveAndReply(retry)(reserveSlots(appId, shuffleId, late))
        deferred.submit((() => ()): Runnable).get(10, TimeUnit.SECONDS)
        Mockito.verifyNoInteractions(retry)
        finishLate.countDown()
        Mockito.verify(retry, Mockito.timeout(10000)).reply(ReserveSlotsResponse(
          StatusCode.SUCCESS))
        val retryFile = manager.getFileInfo(shuffleKey, late.getFileName).asInstanceOf[DiskFileInfo]
        assert(retryFile ne lateFile)
        assert(retryFile.getFile.isFile)
        assert(controller.workerInfo.usedSlots() == 1)
      } finally {
        finishLate.countDown()
        Seq(deferred, creators).foreach { pool =>
          pool.shutdown()
          assert(pool.awaitTermination(20, TimeUnit.SECONDS))
        }
      }
    }
  }

  test("a cleanup scan shares one application snapshot across its queued directories") {
    val cleanup = new ApplicationDirectoryCleanup(new Object)
    val tasks = mutable.ArrayBuffer.empty[Runnable]
    val executor: Executor = (task: Runnable) => { tasks += task }
    val root = Files.createTempDirectory("queued-app-cleanup")
    try {
      val candidates = List("orphan-a", "orphan-b").map { appId =>
        val dir = Files.createDirectory(root.resolve(appId))
        Files.setLastModifiedTime(dir, FileTime.fromMillis(1L))
        (dir.toFile, executor)
      }
      var snapshots = 0
      def activeApplications: Set[String] = {
        snapshots += 1
        Set.empty
      }
      cleanup.submit(candidates, System.currentTimeMillis(), activeApplications)(
        FileUtils.deleteDirectory)
      assert(tasks.size == 2)
      tasks.foreach(_.run())
      assert(snapshots == 1)
      assert(candidates.forall { case (dir, _) => !dir.exists() })
    } finally {
      JavaUtils.deleteRecursively(root.toFile)
    }
  }

  private def newSlotRpcEnv(conf: CelebornConf): RpcEnv = RpcEnv.create(
    "worker-partition-operations-test",
    TransportModuleConstants.RPC_SERVICE_MODULE,
    "localhost",
    0,
    conf.clone()
      .set(CelebornConf.RPC_DISPATCHER_THREADS, 2)
      .set(CelebornConf.RPC_IO_THREADS, 2)
      .set(CelebornConf.ENDPOINT_VERIFIER_SEPARATE_ENABLED, false),
    Role.WORKER,
    None)

  private def localSlotLocation(id: Int): PartitionLocation = {
    val location = genPartitionLocation(0, Array(0L))
    location.setId(id)
    location.getStorageInfo.availableStorageTypes = StorageInfo.LOCAL_DISK_MASK
    location
  }

  private def reserveSlots(
      appId: String,
      shuffleId: Int,
      primary: PartitionLocation*): ReserveSlots = ReserveSlots(
    appId,
    shuffleId,
    primary.asJava,
    util.Collections.emptyList[PartitionLocation](),
    100000,
    PartitionSplitMode.SOFT,
    PartitionType.REDUCE,
    false,
    new UserIdentifier("test", "test"),
    0L)

  private def destroySlot(shuffleKey: String, primary: PartitionLocation): DestroyWorkerSlots =
    DestroyWorkerSlots(
      shuffleKey,
      List(primary.getUniqueId).asJava,
      util.Collections.emptyList[String]())

  private def newSlotController(
      manager: StorageManager,
      conf: CelebornConf,
      rpcEnv: RpcEnv = null): Controller = {
    val controller = new Controller(rpcEnv, conf, null, new WorkerSource(conf))
    controller.storageManager = manager
    controller.workerInfo = new WorkerInfo("localhost", 0, 0, 0, 0)
    manager.localDisksSnapshot().foreach(disk =>
      controller.workerInfo.diskInfos.put(disk.mountPoint, disk))
    controller.partitionLocationInfo = new WorkerPartitionLocationInfo
    controller.shufflePartitionType = new ConcurrentHashMap[String, PartitionType]()
    controller.shufflePushDataTimeout = new ConcurrentHashMap[String, Long]()
    controller.shutdown = new AtomicBoolean(false)
    controller
  }

  private def withTempStorageManager(conf: CelebornConf)(run: StorageManager => Unit): Unit = {
    val root = Files.createTempDirectory("storage-manager-")
    try {
      conf.set(WORKER_STORAGE_DIRS, Seq(root.resolve("data").toString))
        .set(WORKER_DISK_MONITOR_ENABLED, false)
        .set(WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH, root.resolve("recovery").toString)
      val manager = new StorageManager(conf, new WorkerSource(conf))
      try run(manager)
      finally manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
    } finally JavaUtils.deleteRecursively(root.toFile)
  }

  private def withDiskFile(
      gracefulShutdown: Boolean,
      workingDirCount: Int = 1,
      initializeMemoryManager: Boolean = false)(
      run: (StorageManager, DiskFileInfo, CelebornConf) => Unit): Unit = {
    val root = Files.createTempDirectory("committed-file-info-")
    val recoveryDir = Files.createDirectory(root.resolve("recovery"))
    val conf = new CelebornConf()
      .set(WORKER_STORAGE_DIRS, (1 to workingDirCount).map(i => root.resolve(s"data-$i").toString))
      .set(WORKER_STORAGE_EXPIRE_DIR_TIMEOUT, Long.MaxValue)
      // Closing the monitor would leave the shared device check pool terminated.
      .set(WORKER_DISK_MONITOR_ENABLED, false)
      .set(WORKER_GRACEFUL_SHUTDOWN_ENABLED, gracefulShutdown)
      .set(WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH, recoveryDir.toString)
      .set(WORKER_GRACEFUL_SHUTDOWN_SAVE_COMMITTED_FILEINFO_INTERVAL, TimeUnit.HOURS.toMillis(1))
    val storageManager = new StorageManager(conf, new WorkerSource(conf))
    var testMemoryManager: Option[MemoryManager] = None
    try {
      if (initializeMemoryManager && MemoryManager.instance() == null) {
        testMemoryManager = Some(MemoryManager.initialize(conf, storageManager, null))
      }
      storageManager.localDisksSnapshot().foreach(_.setUsableSpace(Long.MaxValue))
      val (_, fileInfo, _) = storageManager.createDiskFile(
        genPartitionLocation(0, Array(0L)),
        "app-1",
        0,
        "0-0-0",
        new UserIdentifier("t1", "u1"),
        PartitionType.REDUCE,
        partitionSplitEnabled = false)
      run(storageManager, fileInfo, conf)
    } finally {
      try {
        storageManager.cleanupExpiredShuffleKey(storageManager.shuffleKeySet(), cleanDB = false)
        storageManager.committedFileInfos.clear()
        storageManager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
        JavaUtils.deleteRecursively(root.toFile)
      } finally {
        testMemoryManager.foreach { memoryManager =>
          try memoryManager.close()
          finally MemoryManager.reset()
        }
      }
    }
  }

  private def genPartitionLocation(epoch: Int, offsets: Array[Long]): PartitionLocation = {
    val location: PartitionLocation =
      new PartitionLocation(0, epoch, "localhost", 0, 0, 0, 0, PartitionLocation.Mode.PRIMARY)
    val storageInfo: StorageInfo = new StorageInfo(
      StorageInfo.Type.HDD,
      "/",
      false,
      "filePath",
      StorageInfo.ALL_TYPES_AVAILABLE_MASK,
      offsets(offsets.length - 1),
      new util.ArrayList[lang.Long]())
    location.setStorageInfo(storageInfo)
    location
  }
}
