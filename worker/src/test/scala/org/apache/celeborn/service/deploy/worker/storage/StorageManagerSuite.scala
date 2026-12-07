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
import java.io.IOException
import java.nio.{ByteBuffer, ByteOrder}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.nio.file.attribute.PosixFilePermissions
import java.util.concurrent.{Callable, ConcurrentHashMap, CountDownLatch, Executors, LinkedBlockingQueue, ThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.JavaConverters._
import scala.collection.mutable

import org.apache.commons.io.FileUtils
import org.apache.hadoop.fs.FileSystem
import org.mockito.{Mockito, MockitoSugar}
import org.mockito.ArgumentMatchersSugar.{any, eqTo}
import org.mockito.invocation.InvocationOnMock
import org.mockito.stubbing.{Answer, Stubber}

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.CelebornConf.{WORKER_DISK_RESERVE_RATIO, WORKER_DISK_RESERVE_SIZE, WORKER_GRACEFUL_SHUTDOWN_ENABLED, WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH, WORKER_GRACEFUL_SHUTDOWN_SAVE_COMMITTED_FILEINFO_INTERVAL, WORKER_STORAGE_DIRS}
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.meta.{DiskFileInfo, DiskInfo, DiskStatus, MemoryFileInfo, ReduceFileMeta}
import org.apache.celeborn.common.network.buffer.FileChunkBuffers
import org.apache.celeborn.common.network.util.TransportConf
import org.apache.celeborn.common.protocol.{PartitionLocation, PartitionSplitMode, PartitionType, PbFileInfoMap, StorageInfo}
import org.apache.celeborn.common.util.{CelebornExitKind, FileChannelUtils, JavaUtils, PbSerDeUtils, SecureLocalFileOperations, Utils}
import org.apache.celeborn.service.deploy.worker.WorkerSource
import org.apache.celeborn.service.deploy.worker.memory.MemoryManager
import org.apache.celeborn.service.deploy.worker.shuffledb.{DB, DBBackend, DBProvider, StoreVersion}

trait MockitoHelper extends MockitoSugar {
  def doReturn(toBeReturned: Any): Stubber = {
    Mockito.doReturn(toBeReturned, Nil: _*)
  }
}

class StorageManagerSuite extends CelebornFunSuite with MockitoHelper {

  localStorageTest("local file creation checks canonical paths before creating directories") {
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

  localStorageTest("shuffle cleanup checks canonical paths before removing metadata") {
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

  localStorageTest("recovery skips invalid application identifiers and retains valid shuffles") {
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
      manager.notifyFileInfoCommitted("app-1-00", "0-0-0", fileInfo)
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
      recoveryDb(manager).put(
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

  localStorageTest("MAP recovery publishes only partitions with both local data and index") {
    val root = Files.createTempDirectory("map-recovery-")
    val conf = new CelebornConf()
      .set(WORKER_STORAGE_DIRS, Seq(root.resolve("data").toString))
      .set(WORKER_GRACEFUL_SHUTDOWN_ENABLED, true)
      .set(WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH, root.resolve("recovery").toString)
    try {
      val first = new StorageManager(conf, new WorkerSource(conf))
      try {
        first.localDisksSnapshot().foreach(_.setUsableSpace(Long.MaxValue))
        Seq("intact", "missing-index").foreach { name =>
          val info = createTestPartition(first, 0, name, PartitionType.MAP)
          if (name == "intact") Files.createFile(Paths.get(info.getIndexPath))
          first.notifyFileInfoCommitted("app-0", name, info)
        }
      } finally first.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      val recovered = new StorageManager(conf, new WorkerSource(conf))
      try {
        assert(recovered.getFileInfo("app-0", "intact") != null)
        assert(recovered.getFileInfo("app-0", "missing-index") == null)
        assert(recovered.committedFileInfos.get("app-0").keySet().asScala == Set("intact"))
      } finally recovered.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
    } finally JavaUtils.deleteRecursively(root.toFile)
  }

  localStorageTest(
    "an unavailable local directory is excluded while sibling storage remains usable") {
    val root = Files.createTempDirectory("worker-startup-")
    val unavailable = Files.createFile(root.resolve("unavailable"))
    val healthy = root.resolve("healthy")
    val conf =
      new CelebornConf().set(WORKER_STORAGE_DIRS, Seq(unavailable.toString, healthy.toString))
    try {
      val manager = new StorageManager(conf, new WorkerSource(conf))
      try {
        assert(manager.localDisksSnapshot().flatMap(_.dirs).map(_.toPath) == List(
          healthy.resolve(conf.workerWorkingDir)))
        manager.localDisksSnapshot().foreach(_.setUsableSpace(Long.MaxValue))
        assert(createTestPartition(manager, 0, "data").getFile.exists())
      } finally manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      conf.set(WORKER_STORAGE_DIRS, Seq(unavailable.toString))
      assert(intercept[IOException](
        new StorageManager(conf, new WorkerSource(conf))).getMessage.contains(
        "No usable worker storage"))
      val previous = StorageManager.hadoopFs
      val remote = Files.createDirectory(root.resolve("remote"))
      conf.set(CelebornConf.ACTIVE_STORAGE_TYPES.key, "HDD,HDFS")
        .set(CelebornConf.HDFS_DIR.key, remote.toUri.toString)
      try {
        val remoteOnly = new StorageManager(conf, new WorkerSource(conf))
        try {
          assert(remoteOnly.localDisksSnapshot().isEmpty)
          assert(remoteOnly.allDisksSnapshot().map(_.storageType) == List(StorageInfo.Type.HDFS))
          assert(createTestPartition(
            remoteOnly,
            0,
            "remote",
            storage = StorageInfo.Type.HDFS).isDFS)
        } finally remoteOnly.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      } finally StorageManager.hadoopFs = previous
    } finally JavaUtils.deleteRecursively(root.toFile)
  }

  localStorageTest("worker serves and releases a file below a search-only storage ancestor") {
    val parent = Files.createTempDirectory("shared-mount-")
    try {
      assume(Files.getFileStore(parent).supportsFileAttributeView("posix"))
      val base = Files.createDirectory(parent.resolve("worker"))
      val conf = new CelebornConf().set(WORKER_STORAGE_DIRS, Seq(base.toString))
      val permissions = Files.getPosixFilePermissions(parent)
      Files.setPosixFilePermissions(parent, PosixFilePermissions.fromString("--x------"))
      try {
        val manager = new StorageManager(conf, new WorkerSource(conf))
        try {
          manager.localDisksSnapshot().foreach(_.setUsableSpace(Long.MaxValue))
          val info = createTestPartition(manager, 0, "data")
          val writer =
            FileChannelUtils.createWritableFileChannel(info.getFilePath, info.getLocalStorageRoot)
          try writer.write(ByteBuffer.wrap(Array[Byte](42)))
          finally writer.close()
          info.getReduceFileMeta.addChunkOffset(1)
          val chunks = new FileChunkBuffers(info, new TransportConf("fetch", conf))
          assert(chunks.chunk(0, 0, 1).nioByteBuffer().get() == 42)
          manager.cleanFile("app-0", "data")
          assert(!info.getFile.exists())
        } finally manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      } finally Files.setPosixFilePermissions(parent, permissions)
    } finally JavaUtils.deleteRecursively(parent.toFile)
  }

  localStorageTest("graceful restart restores reads after the sorter retires the original file") {
    val root = Files.createTempDirectory("sorted-recovery-")
    val conf = new CelebornConf()
      .set(WORKER_STORAGE_DIRS, Seq(root.resolve("data").toString))
      .set(WORKER_GRACEFUL_SHUTDOWN_ENABLED, true)
      .set(WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH, root.resolve("recovery").toString)
      .set(CelebornConf.WORKER_PARTITION_SORTER_PREFETCH_ENABLED, false)
    val batch = ByteBuffer.allocate(17).order(ByteOrder.nativeOrder())
      .putInt(0).putInt(0).putInt(0).putInt(1).put(42.toByte).array()

    def withWorker(run: (StorageManager, PartitionFilesSorter) => Unit): Unit = {
      val source = new WorkerSource(conf)
      val manager = new StorageManager(conf, source)
      val sorter = new PartitionFilesSorter(MemoryManager.instance(), conf, source)
      try run(manager, sorter)
      finally {
        sorter.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
        manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      }
    }

    try {
      withWorker { (manager, sorter) =>
        manager.localDisksSnapshot().foreach(_.setUsableSpace(Long.MaxValue))
        def commit(shuffleId: Int, name: String): DiskFileInfo = {
          val (_, info, _) = manager.createDiskFile(
            genPartitionLocation(0, Array(0L)),
            "app",
            shuffleId,
            name,
            UserIdentifier("tenant", "user"),
            PartitionType.REDUCE,
            partitionSplitEnabled = false)
          Files.write(info.getFile.toPath, batch)
          info.updateBytesFlushed(batch.length)
          info.getReduceFileMeta.addChunkOffset(batch.length.toLong)
          manager.notifyFileInfoCommitted(s"app-$shuffleId", name, info)
          info
        }
        def sortAndRetire(id: Int): DiskFileInfo = {
          val info = commit(id, "0-0-0")
          // A previous interrupted sort can leave ordinary artifacts that must be replaced.
          Files.write(Paths.get(info.getSortedPath), Array.fill[Byte](64)(0))
          Files.write(Paths.get(info.getIndexPath), Array.fill[Byte](64)(0))
          sorter.getSortedFileInfo(s"app-$id", "0-0-0", info, 0, 1)
          awaitCondition(!info.getFile.exists())
          info
        }
        val sibling = commit(0, "1-0-0")
        Files.delete(commit(0, "2-0-0").getFile.toPath)
        sortAndRetire(0)
        // The sorter and storage manager persist their catalogs independently.
        sorter.deleteSortedShuffleFiles("app-0")
        val partial = new ConcurrentHashMap[String, DiskFileInfo]()
        partial.put("1-0-0", sibling)
        recoveryDb(manager).put(
          "SHUFFLE-KEY~app-0".getBytes(StandardCharsets.UTF_8),
          PbSerDeUtils.toPbFileInfoMap(partial),
          true)
        Files.delete(Paths.get(sortAndRetire(1).getIndexPath))
        Files.delete(Paths.get(sortAndRetire(2).getSortedPath))
        val stale = sortAndRetire(3)
        Files.write(stale.getFile.toPath, batch)
        Files.delete(Paths.get(stale.getIndexPath))
      }
      withWorker { (manager, sorter) =>
        assert(manager.shuffleKeySet().asScala == Set("app-0", "app-3"))
        val stale = manager.getFileInfo("app-3", "0-0-0")
        assert(sorter.getSortedShuffleFiles("app-3").contains("app-3-0-0-0"))
        val rebuilt = sorter.getSortedFileInfo("app-3", "0-0-0", stale, 0, 1)
        assert(Files.readAllBytes(Paths.get(rebuilt.getFilePath)).sameElements(batch))
        assert(manager.getFileInfo("app-0", "2-0-0") == null)
        assert(manager.committedFileInfos.get("app-0").keySet().asScala == Set("0-0-0", "1-0-0"))
        assert(sorter.getSortedShuffleFiles("app-0") == null)
        val restored = manager.getFileInfo("app-0", "0-0-0")
        assert(!restored.addStream(1L))
        Seq(1, Int.MaxValue).foreach { endIndex =>
          val sorted = sorter.getSortedFileInfo("app-0", "0-0-0", restored, 0, endIndex)
          assert(sorted.getReduceFileMeta.getChunkOffsets.asScala == Seq(0L, batch.length.toLong))
          assert(Files.readAllBytes(Paths.get(sorted.getFilePath)).sameElements(batch))
        }
        assert(sorter.getSortedShuffleFiles("app-0").contains("app-0-0-0-0"))
        val sibling = manager.getFileInfo("app-0", "1-0-0")
        assert(sibling.addStream(2L))
        sibling.closeStream(2L)
      }
    } finally {
      JavaUtils.deleteRecursively(root.toFile)
    }
  }

  localStorageTest(
    "expiry coalesces directory cleanup after the final partition release and retries failures") {
    withDiskFile(gracefulShutdown = true) { (manager, info, _) =>
      val shuffle = info.getFile.getParentFile.toPath
      val workingRoot = shuffle.getParent.getParent
      val offline = workingRoot.resolveSibling("temporarily-offline")
      Files.write(shuffle.resolve("writer.tmp"), Array[Byte](1))
      manager.notifyFileInfoCommitted("app-1-0", "0-0-0", info)
      val dbKey = "SHUFFLE-KEY;app-1-0".getBytes(StandardCharsets.UTF_8)
      manager.saveAllCommittedFileInfosToDB()
      assert(recoveryDb(manager).get(dbKey) != null)
      manager.cleanFile("app-1-0", "0-0-0")
      val keys = manager.shuffleKeySet()
      assert(keys.asScala == Set("app-1-0"))
      withControlledDiskExecutor(manager) { (queued, drain) =>
        manager.cleanupExpiredShuffleKey(keys, cleanDB = false)
        manager.cleanupExpiredShuffleKey(keys)
        assert(queued.size == 1)
        Files.move(workingRoot, offline)
        try drain()
        finally Files.move(offline, workingRoot)
        assert(manager.shuffleKeySet().asScala == Set("app-1-0"))
        manager.cleanupExpiredShuffleKey(keys, cleanDB = false)
        manager.cleanupExpiredShuffleKey(keys)
        assert(queued.size == 1)
        drain()
        assert(!Files.exists(shuffle))
        assert(manager.shuffleKeySet().isEmpty)
        assert(manager.committedFileInfos.isEmpty)
        awaitCondition(recoveryDb(manager).get(dbKey) == null)
      }
    }
  }

  localStorageTest(
    "graceful shutdown drains accepted disk cleanup before writing its final recovery snapshot") {
    withDiskFile(gracefulShutdown = true) { (manager, info, conf) =>
      val key = "SHUFFLE-KEY;app-1-0".getBytes(StandardCharsets.UTF_8)
      manager.notifyFileInfoCommitted("app-1-0", "0-0-0", info)
      manager.saveAllCommittedFileInfosToDB()
      assert(recoveryDb(manager).get(key) != null)
      val cleaner = new ThreadPoolExecutor(
        1,
        1,
        0L,
        TimeUnit.SECONDS,
        new LinkedBlockingQueue[Runnable]())
      val operators = diskExecutors(manager)
      val mount = manager.localDisksSnapshot().head.mountPoint
      operators.put(mount, cleaner).shutdown()
      val release = new CountDownLatch(1)
      val closer = Executors.newSingleThreadExecutor()
      try {
        cleaner.execute(() => { release.await(30, TimeUnit.SECONDS); () })
        manager.cleanupExpiredShuffleKey(manager.shuffleKeySet())
        val closing = closer.submit(new Runnable {
          override def run(): Unit = manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
        })
        awaitCondition(cleaner.isShutdown)
        assert(!closing.isDone)
        assert(info.getFile.exists())
        release.countDown()
        closing.get(30, TimeUnit.SECONDS)
        assert(!info.getFile.exists())
        val backend = DBBackend.byName(conf.workerGracefulShutdownRecoverDbBackend)
        val db = DBProvider.initDB(
          backend,
          new java.io.File(conf.workerGracefulShutdownRecoverPath, backend.fileName("recovery")),
          new StoreVersion(1, 0),
          new WorkerSource(conf),
          conf)
        try assert(db.get(key) == null)
        finally db.close()
      } finally {
        release.countDown()
        closer.shutdownNow()
      }
    }
  }

  localStorageTest("recovery rejects files from an old root or an unconfigured DFS backend") {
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

  localStorageTest(
    "reject invalid application identifiers before creating files or S3 directories") {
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

  localStorageTest("skip invalid persisted shuffle identifiers before deleting files") {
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

  localStorageTest(
    "queued shuffle deletion cannot be redirected to another application's directory") {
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

  localStorageTest("individual release cannot follow a replaced application directory") {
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

  localStorageTest("MAP writer rejects a pre-existing index symlink") {
    withDiskFile(gracefulShutdown = false) { (manager, info, _) =>
      val root = info.getFile.getParentFile.getParentFile.getParentFile.toPath
      val location = genPartitionLocation(0, Array(0L))
      val shuffle = Files.createDirectories(root.resolve("map-app/0"))
      val outside = Files.createTempFile("index-canary-", ".data")
      Files.write(outside, Array[Byte](3, 4, 5))
      Files.createSymbolicLink(
        Paths.get(Utils.getIndexFilePath(
          shuffle.resolve(location.getFileName).toString)),
        outside)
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
        assert(Files.readAllBytes(outside).sameElements(Array[Byte](3, 4, 5)))
      } finally Files.deleteIfExists(outside)
    }
  }

  localStorageTest("an IO_HANG disk is not probed before memory cleanup") {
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
    withRemoteStorageManager(conf) { storageManager =>
      // should not throw IllegalMonitorStateException exception
      storageManager.saveAllCommittedFileInfosToDB()
    }
  }

  test("shuffleKeySet includes shuffles held only in memory files") {
    val conf = new CelebornConf()
    withRemoteStorageManager(conf) { storageManager =>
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

  localStorageTest(
    "[CELEBORN-2495] committedFileInfos should not leak when graceful shutdown is disabled") {
    withDiskFile(gracefulShutdown = false) { (storageManager, fileInfo, _) =>
      storageManager.notifyFileInfoCommitted("app-1-0", "0-0-0", fileInfo)
      assert(storageManager.committedFileInfos.isEmpty)
      storageManager.cleanupExpiredShuffleKey(storageManager.shuffleKeySet())
      assert(storageManager.committedFileInfos.isEmpty)
    }
  }

  localStorageTest("[CELEBORN-2495] committedFileInfos should be removed after expiry with graceful shutdown enabled") {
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

  localStorageTest(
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
      }).when(tier).close()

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

  localStorageTest("updateDiskInfosWithDiskReserveSize") {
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

      conf.set(WORKER_STORAGE_DIRS, Seq(s"${conf.workerBaseDirs.head._1}:capacity=100g"))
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

  localStorageTest("disk reserve uses the same physical capacity snapshot as usable space") {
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

  localStorageTest(
    "[CELEBORN-2310] Ensure createFile rejected with disks are full, but status is HEALTHY") {
    withTempStorageManager(new CelebornConf()) { manager =>
      val disk = manager.localDisksSnapshot().head
      disk.setUsableSpace(-1L)
      disk.setStatus(DiskStatus.HEALTHY)
      val partition = genPartitionLocation(0, Array(0L))
      partition.getStorageInfo.setMountPoint(disk.mountPoint)
      val error = intercept[IOException] {
        manager.createDiskFile(
          partition,
          "myAppId",
          0,
          "myFile",
          new UserIdentifier("t1", "u1"),
          PartitionType.REDUCE,
          partitionSplitEnabled = false)
      }
      assert(error.getMessage == s"No available disks! suggested mountPoint ${disk.mountPoint}")
    }
  }

  localStorageTest("local expiry completes while the same shuffle waits for its DFS backend") {
    val root = Files.createTempDirectory("mixed-cleanup-")
    val remote = Files.createDirectory(root.resolve("remote"))
    val conf = new CelebornConf()
      .set(WORKER_STORAGE_DIRS, Seq(root.resolve("data").toString))
      .set(CelebornConf.WORKER_FLUSHER_SHUTDOWN_TIMEOUT, 100L)
      .set(CelebornConf.ACTIVE_STORAGE_TYPES.key, "HDD,HDFS")
      .set(CelebornConf.HDFS_DIR.key, remote.toUri.toString)
    val previous = StorageManager.hadoopFs
    val manager = new StorageManager(conf, new WorkerSource(conf))
    val fs = mock[FileSystem]
    StorageManager.hadoopFs = Map[StorageInfo.Type, FileSystem](StorageInfo.Type.HDFS -> fs).asJava
    val started = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    try {
      manager.localDisksSnapshot().foreach(_.setUsableSpace(Long.MaxValue))
      val local = createTestPartition(manager, 0, "local")
      val artifacts = Files.createFile(local.getFile.toPath.getParent.resolve("writer.tmp"))
      val dfs = createTestPartition(manager, 0, "remote", storage = StorageInfo.Type.HDFS)
      manager.cleanFile("app-0", "local")
      val other = createTestPartition(manager, 1, "other")
      val otherDfs =
        createTestPartition(manager, 1, "other-remote", storage = StorageInfo.Type.HDFS)
      val dir = dfs.getDfsPath.getParent
      when(fs.delete(dir, true)).thenAnswer { (_: InvocationOnMock) =>
        started.countDown()
        release.await(30, TimeUnit.SECONDS)
      }
      val expired = new util.LinkedHashSet[String](Seq("app-0", "app-1").asJava)
      manager.cleanupExpiredShuffleKey(expired)
      assert(started.await(10, TimeUnit.SECONDS))
      awaitCondition(!Files.exists(
        artifacts) && !other.getFile.exists() && !manager.shuffleKeySet().contains("app-1"))
      verify(fs).delete(otherDfs.getDfsPath.getParent, true)
      assert(manager.shuffleKeySet().contains("app-0"))
      verify(fs).delete(dir, true)
      manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      verify(fs, never).close()
      release.countDown()
      awaitCondition(manager.shuffleKeySet().isEmpty)
      verify(fs, org.mockito.Mockito.timeout(10000)).close()
      assert(manager.shuffleKeySet().isEmpty)
      assert(!Files.exists(artifacts.getParent))
    } finally {
      release.countDown()
      manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      StorageManager.hadoopFs = previous
      JavaUtils.deleteRecursively(root.toFile)
    }
  }

  private def createTestPartition(
      manager: StorageManager,
      shuffle: Int,
      name: String,
      partitionType: PartitionType = PartitionType.REDUCE,
      storage: StorageInfo.Type = StorageInfo.Type.HDD): DiskFileInfo = {
    manager.createDiskFile(
      genPartitionLocation(0, Array(0L)),
      "app",
      shuffle,
      name,
      UserIdentifier("tenant", "user"),
      partitionType,
      partitionSplitEnabled = false,
      overrideStorageType = storage)._2
  }

  test("HDFS cleanup retains files on failure and deletes the shuffle directory once per attempt") {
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

      val (expired, _) = createReplicaFile("1-0-1")
      val (sibling, siblingWriter) = createReplicaFile("2-0-1")
      val expiredShuffles = new util.HashSet(Seq(shuffleKey).asJava)
      val dir = expired.getDfsPath.getParent
      when(fs.exists(dir)).thenReturn(true)
      storageManager.cleanupExpiredShuffleKey(expiredShuffles)
      verify(fs, org.mockito.Mockito.timeout(10000)).exists(dir)
      verify(fs).delete(dir, true)
      verify(siblingWriter).destroy(any[IOException])
      assert(storageManager.getFileInfo(shuffleKey, "1-0-1") eq expired)
      assert(storageManager.getFileInfo(shuffleKey, "2-0-1") eq sibling)

      // Shuffle expiry during a failed file delete retries the directory for both files.
      when(fs.delete(dir, true)).thenReturn(true)
      when(fs.exists(expired.getDfsPath)).thenAnswer { (_: InvocationOnMock) =>
        storageManager.cleanupExpiredShuffleKey(expiredShuffles)
        true
      }
      intercept[IOException](storageManager.cleanFile(shuffleKey, "1-0-1"))
      awaitCondition {
        if (storageManager.shuffleKeySet().contains(shuffleKey)) {
          storageManager.cleanupExpiredShuffleKey(expiredShuffles)
          false
        } else true
      }
      verify(fs, times(2)).delete(dir, true)
      assert(!storageManager.shuffleKeySet().contains(shuffleKey))
    } finally {
      storageManager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      StorageManager.hadoopFs = hadoopFsBefore
      FileUtils.deleteDirectory(hdfsDir.toFile)
    }
  }

  test("an immediately exiting worker only deletes its own remote files") {
    val previous = StorageManager.hadoopFs
    try withRemoteStorageManager(new CelebornConf()) { manager =>
      val owned = createTestPartition(manager, 0, "0-0-0", storage = StorageInfo.Type.HDFS)
      val fs = mock[FileSystem]
      StorageManager.hadoopFs =
        Map[StorageInfo.Type, FileSystem](StorageInfo.Type.HDFS -> fs).asJava
      when(fs.exists(owned.getDfsPath)).thenReturn(true, false)
      manager.close(CelebornExitKind.EXIT_IMMEDIATELY)
      verify(fs).delete(owned.getDfsPath, false)
      verify(fs, never).delete(any[org.apache.hadoop.fs.Path], eqTo(true))
    } finally StorageManager.hadoopFs = previous
  }

  test("blocked HDFS cleanup leaves S3 cleanup available") {
    val root = Files.createTempDirectory("remote-cleanup-backends-")
    val hdfsPath = root.resolve("hdfs").toUri.toString
    val s3Path = root.resolve("s3").toUri.toString
    val hdfsType = StorageInfo.Type.HDFS
    val s3Type = StorageInfo.Type.S3
    val conf = spy(new CelebornConf()
      .set(CelebornConf.ACTIVE_STORAGE_TYPES.key, "HDFS,S3")
      .set(CelebornConf.HDFS_DIR.key, hdfsPath)
      .set(CelebornConf.S3_ENDPOINT_REGION.key, "us-east-1")
      .set(CelebornConf.S3_DIR.key, "s3a://cleanup-test/"))
    // Use the local Hadoop provider for setup without contacting a remote service.
    when(conf.remoteStorageDirs).thenReturn(Some(Set(hdfsType -> hdfsPath, s3Type -> s3Path)))
    when(conf.s3Dir).thenReturn(s3Path)
    val previous = StorageManager.hadoopFs
    val manager = new StorageManager(conf, new WorkerSource(conf))
    val entered = new CountDownLatch(2)
    val release = new CountDownLatch(1)
    try {
      val blockedShuffles = (0 until 4).map { shuffle =>
        createTestPartition(manager, shuffle, "0-0-0", storage = hdfsType)
        s"app-$shuffle"
      }
      val s3File = createTestPartition(manager, 4, "0-0-0", storage = s3Type)
      val hdfs = mock[FileSystem]
      when(hdfs.delete(any[org.apache.hadoop.fs.Path], eqTo(true))).thenAnswer {
        (_: InvocationOnMock) =>
          entered.countDown()
          assert(release.await(30, TimeUnit.SECONDS))
          true
      }
      val s3 = mock[FileSystem]
      when(s3.delete(s3File.getDfsPath.getParent, true)).thenReturn(true)
      StorageManager.hadoopFs = Map[StorageInfo.Type, FileSystem](hdfsType -> hdfs, s3Type -> s3)
        .asJava

      manager.cleanupExpiredShuffleKey(new util.HashSet[String](blockedShuffles.asJava))
      assert(entered.await(10, TimeUnit.SECONDS))
      manager.cleanupExpiredShuffleKey(new util.HashSet[String](Seq("app-4").asJava))
      awaitCondition(!manager.shuffleKeySet().contains("app-4"))
      verify(s3).delete(s3File.getDfsPath.getParent, true)
      assert(blockedShuffles.forall(manager.shuffleKeySet().contains))
    } finally {
      release.countDown()
      try manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      finally {
        StorageManager.hadoopFs = previous
        JavaUtils.deleteRecursively(root.toFile)
      }
    }
  }

  test("immediate shutdown drains owned files while a registration is active") {
    val previous = StorageManager.hadoopFs
    try withRemoteStorageManager(new CelebornConf()) { manager =>
      val owned = createTestPartition(manager, 0, "0-0-0", storage = StorageInfo.Type.HDFS)
      val fs = mock[FileSystem]
      StorageManager.hadoopFs =
        Map[StorageInfo.Type, FileSystem](StorageInfo.Type.HDFS -> fs).asJava
      val newFile = new org.apache.hadoop.fs.Path(owned.getDfsPath.getParent, "1-0-0")
      when(fs.exists(owned.getDfsPath)).thenReturn(true, false)
      when(fs.exists(newFile)).thenReturn(true, false)
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val pool = Executors.newFixedThreadPool(2)
      Mockito.doAnswer(new Answer[java.lang.Boolean] {
        override def answer(invocation: InvocationOnMock): java.lang.Boolean = {
          entered.countDown()
          assert(release.await(30, TimeUnit.SECONDS))
          true
        }
      }).when(fs).mkdirs(owned.getDfsPath.getParent)
      try {
        val create = pool.submit(new Runnable {
          override def run(): Unit = {
            createTestPartition(manager, 0, "1-0-0", storage = StorageInfo.Type.HDFS)
          }
        })
        assert(entered.await(10, TimeUnit.SECONDS))
        val closing = pool.submit(new Runnable {
          override def run(): Unit = manager.close(CelebornExitKind.EXIT_IMMEDIATELY)
        })
        awaitCondition {
          try {
            manager.withFileCreation("unrelated-3") { () }
            false
          } catch { case _: IOException => true }
        }
        release.countDown()
        create.get(10, TimeUnit.SECONDS)
        closing.get(10, TimeUnit.SECONDS)
      } finally {
        release.countDown()
        pool.shutdownNow()
      }
      verify(fs).delete(owned.getDfsPath, false)
      verify(fs).delete(newFile, false)
      verify(fs, never).delete(any[org.apache.hadoop.fs.Path], eqTo(true))
    } finally StorageManager.hadoopFs = previous
  }

  test("a stalled registration does not prevent shutdown cleanup of an idle shuffle") {
    val previous = StorageManager.hadoopFs
    val conf = new CelebornConf().set(CelebornConf.WORKER_FLUSHER_SHUTDOWN_TIMEOUT, 200L)
    try withRemoteStorageManager(conf) { manager =>
      val idle = createTestPartition(manager, 1, "0-0-0", storage = StorageInfo.Type.HDFS)
      val fs = mock[FileSystem]
      StorageManager.hadoopFs =
        Map[StorageInfo.Type, FileSystem](StorageInfo.Type.HDFS -> fs).asJava
      when(fs.exists(idle.getDfsPath)).thenReturn(true, false)
      val closer = Executors.newSingleThreadExecutor()
      try manager.withFileCreation("app-0") {
        val closing = closer.submit(new Runnable {
          override def run(): Unit = manager.close(CelebornExitKind.EXIT_IMMEDIATELY)
        })
        closing.get(10, TimeUnit.SECONDS)
        verify(fs, Mockito.timeout(5000)).delete(idle.getDfsPath, false)
        verify(fs, never).delete(any[org.apache.hadoop.fs.Path], eqTo(true))
      } finally closer.shutdownNow()
    } finally StorageManager.hadoopFs = previous
  }

  localStorageTest("invalid protobuf file metadata leaves healthy siblings and later shuffles") {
    withDiskFile(gracefulShutdown = true) { (manager, info, conf) =>
      val healthy = PbSerDeUtils.toPbFileInfo(info)
      val corrupt = healthy.toBuilder.clearUserIdentifier().build()
      recoveryDb(manager).put(
        "SHUFFLE-KEY;app-1-0".getBytes(StandardCharsets.UTF_8),
        PbFileInfoMap.newBuilder().putValues("bad", corrupt).putValues("0-0-0", healthy)
          .build().toByteArray,
        true)
      val next = createTestPartition(manager, 2, "0-0-0")
      manager.notifyFileInfoCommitted("app-2", "0-0-0", next)
      manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      val restarted = new StorageManager(conf, new WorkerSource(conf))
      try {
        assert(restarted.getFileInfo("app-1-0", "bad") == null)
        assert(restarted.getFileInfo("app-1-0", "0-0-0") != null)
        assert(restarted.getFileInfo("app-2", "0-0-0") != null)
      } finally restarted.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
    }
  }

  localStorageTest("a temporarily unavailable root does not erase its recovery records") {
    withDiskFile(gracefulShutdown = true) { (manager, info, conf) =>
      val root = info.getFile.toPath.getParent.getParent.getParent
      val offline = root.resolveSibling("offline")
      val base = Paths.get(conf.workerBaseDirs.head._1)
      val healthyBase = base.resolveSibling("healthy-disk")
      conf.set(WORKER_STORAGE_DIRS, Seq(base.toString, healthyBase.toString))
      manager.notifyFileInfoCommitted("app-1-0", "0-0-0", info)
      manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      Files.move(root, offline)
      try {
        Files.createFile(root)
        val restarted = new StorageManager(conf, new WorkerSource(conf))
        try {
          assert(restarted.getFileInfo("app-1-0", "0-0-0") == null)
          assert(restarted.shuffleKeySet().contains("app-1-0"))
          restarted.saveAllCommittedFileInfosToDB()
          val key = "SHUFFLE-KEY;app-1-0".getBytes(StandardCharsets.UTF_8)
          assert(PbFileInfoMap.parseFrom(recoveryDb(restarted).get(key)).containsValues("0-0-0"))
        } finally restarted.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      } finally {
        Files.deleteIfExists(root)
        Files.move(offline, root)
      }
      val recovered = new StorageManager(conf, new WorkerSource(conf))
      try assert(recovered.getFileInfo("app-1-0", "0-0-0") != null)
      finally recovered.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
    }
  }

  localStorageTest("expiry of a pending partition survives restart and cleans its directory") {
    withDiskFile(gracefulShutdown = true) { (manager, info, conf) =>
      val key = "app-1-0"
      val root = info.getFile.toPath.getParent.getParent.getParent
      val offline = root.resolveSibling("offline")
      manager.notifyFileInfoCommitted(key, "0-0-0", info)
      manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      Files.move(root, offline)
      Files.createDirectory(root)
      val pending = new StorageManager(conf, new WorkerSource(conf))
      try {
        assert(pending.getFileInfo(key, "0-0-0") == null)
        withControlledDiskExecutor(pending) { (queued, drain) =>
          pending.cleanupExpiredShuffleKey(pending.shuffleKeySet())
          assert(queued.nonEmpty)
          drain()
        }
        assert(pending.shuffleKeySet().contains(key))
      } finally pending.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)

      Files.delete(root)
      Files.move(offline, root)
      val restarted = new StorageManager(conf, new WorkerSource(conf))
      try {
        assert(restarted.getFileInfo(key, "0-0-0") == null)
        assert(restarted.shuffleKeySet().contains(key))
        restarted.cleanupExpiredShuffleKey(restarted.shuffleKeySet())
        awaitCondition(
          !info.getFile.getParentFile.exists() && !restarted.shuffleKeySet().contains(key))
      } finally restarted.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
    }
  }

  localStorageTest("expiry retires a checkpoint when its healthy root has no shuffle directory") {
    withDiskFile(gracefulShutdown = true) { (manager, info, conf) =>
      val key = "app-1-0"
      val checkpoint = s"SHUFFLE-KEY;$key".getBytes(StandardCharsets.UTF_8)
      val expiryMarker = s"EXPIRED-SHUFFLE-KEY;$key".getBytes(StandardCharsets.UTF_8)
      assume(info.getLocalStorageRootKey.nonEmpty, "The storage provider supplies directory keys")
      manager.notifyFileInfoCommitted(key, "0-0-0", info)
      manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      JavaUtils.deleteRecursively(info.getFile.getParentFile)

      val restarted = new StorageManager(conf, new WorkerSource(conf))
      try {
        assert(restarted.getFileInfo(key, "0-0-0") == null)
        assert(restarted.shuffleKeySet().contains(key))
        restarted.cleanupExpiredShuffleKey(restarted.shuffleKeySet())
        awaitCondition(!restarted.shuffleKeySet().contains(key))
        awaitCondition(recoveryDb(restarted).get(checkpoint) == null &&
          recoveryDb(restarted).get(expiryMarker) == null)
      } finally restarted.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
    }
  }

  localStorageTest("a recovered directory serves and cleans old partitions before restart") {
    withDiskFile(gracefulShutdown = true) { (manager, info, conf) =>
      val root = info.getLocalStorageRoot
      val offline = root.resolveSibling("offline")
      val base = Paths.get(conf.workerBaseDirs.head._1)
      val healthyBase = base.resolveSibling("healthy-disk")
      conf.set(WORKER_STORAGE_DIRS, Seq(base.toString, healthyBase.toString))
      conf.set(WORKER_GRACEFUL_SHUTDOWN_SAVE_COMMITTED_FILEINFO_INTERVAL, 100L)
      Files.write(info.getFile.toPath, Array[Byte](42))
      info.getReduceFileMeta.addChunkOffset(1)
      val expired = createTestPartition(manager, 1, "0-0-0")
      manager.notifyFileInfoCommitted("app-1-0", "0-0-0", info)
      manager.notifyFileInfoCommitted("app-1", "0-0-0", expired)
      manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)

      Files.move(root, offline)
      Files.createFile(root)
      val running = new StorageManager(conf, new WorkerSource(conf))
      try {
        assert(running.getFileInfo("app-1-0", "0-0-0") == null)
        running.cleanupExpiredShuffleKey(new util.HashSet[String](Seq("app-1").asJava))

        // An empty directory at the mount path cannot satisfy either pending operation.
        Files.delete(root)
        Files.createDirectory(root)
        running.saveAllCommittedFileInfosToDB()
        assert(running.getFileInfo("app-1-0", "0-0-0") == null)
        assert(running.shuffleKeySet().contains("app-1"))

        Files.move(offline, root, java.nio.file.StandardCopyOption.REPLACE_EXISTING)
        awaitCondition(running.getFileInfo("app-1-0", "0-0-0") != null)
        awaitCondition(!running.shuffleKeySet().contains("app-1"))
        assert(running.getFileInfo("app-1", "0-0-0") == null)
        assert(!expired.getFile.getParentFile.exists())

        val recovered = running.getFileInfo("app-1-0", "0-0-0").asInstanceOf[DiskFileInfo]
        val chunks = new FileChunkBuffers(recovered, new TransportConf("fetch", conf))
        assert(chunks.chunk(0, 0, 1).nioByteBuffer().get() == 42)
        running.cleanFile("app-1-0", "0-0-0")
        assert(!info.getFile.exists())
        running.cleanupExpiredShuffleKey(new util.HashSet[String](Seq("app-1-0").asJava))
        awaitCondition(!info.getFile.getParentFile.exists())

        assert(!running.healthyLocalWorkingDirs().contains(root.toFile))
        assert(!running.allDisksSnapshot().exists(_.dirs.contains(root.toFile)))
        running.localDisksSnapshot().foreach(_.setUsableSpace(Long.MaxValue))
        val fresh = createTestPartition(running, 2, "0-0-0")
        assert(fresh.getFile.toPath.startsWith(healthyBase.toRealPath()))
      } finally running.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
    }
  }

  localStorageTest("queued shuffle cleanup rechecks disk health before opening the directory") {
    withDiskFile(gracefulShutdown = false) { (manager, info, _) =>
      val disk = manager.localDisksSnapshot().head
      withControlledDiskExecutor(manager) { (queued, drain) =>
        manager.cleanupExpiredShuffleKey(manager.shuffleKeySet())
        assert(queued.size == 1)
        disk.status = DiskStatus.IO_HANG
        try {
          drain()
          assert(info.getFile.exists())
          assert(manager.shuffleKeySet().contains("app-1-0"))
        } finally disk.status = DiskStatus.HEALTHY
        manager.cleanupExpiredShuffleKey(manager.shuffleKeySet())
        drain()
        assert(!info.getFile.exists())
      }
    }
  }

  localStorageTest("a MAP partition can be reserved again after index initialization fails") {
    withDiskFile(gracefulShutdown = false) { (manager, info, conf) =>
      MemoryManager.initialize(conf)
      manager.localDisksSnapshot().foreach(_.setUsableSpace(Long.MaxValue))
      val location = genPartitionLocation(0, Array(0L))
      location.setStorageInfo(new StorageInfo(
        "/",
        StorageInfo.Type.HDD,
        StorageInfo.LOCAL_DISK_MASK))
      val dir =
        Files.createDirectories(info.getFile.getParentFile.getParentFile.toPath.resolve("1"))
      val data = dir.resolve(location.getFileName)
      val index = Paths.get(Utils.getIndexFilePath(data.toString))
      Files.createDirectory(index)
      def reserve() = manager.createPartitionDataWriter(
        "app-1",
        1,
        location,
        Long.MaxValue,
        PartitionSplitMode.SOFT,
        PartitionType.MAP,
        rangeReadFilter = false,
        userIdentifier = UserIdentifier("tenant", "user"))

      intercept[IOException](reserve())
      assert(manager.getFileInfo("app-1-1", location.getFileName) == null)
      assert(!Files.exists(data))
      assert(Files.isDirectory(index))
      Files.delete(index)
      val writer = reserve()
      try {
        assert(Files.isRegularFile(data))
        assert(Files.isRegularFile(index))
      } finally writer.destroy(new IOException("Test finished"))
    }
  }

  test("expiry waits for an in-progress memory writer registration") {
    withRemoteStorageManager(new CelebornConf()) { storageManager =>
      val conf = new CelebornConf()
      MemoryManager.initialize(conf)
      val manager = spy(storageManager)
      val policy = new StoragePolicy(conf, manager, new WorkerSource(conf))
      val location = genPartitionLocation(0, Array(0L))
      val context = new PartitionDataWriterContext(
        Long.MaxValue,
        PartitionSplitMode.SOFT,
        false,
        location,
        "memory-app",
        0,
        UserIdentifier("tenant", "user"),
        PartitionType.REDUCE,
        false,
        false)
      val writer = mock[PartitionDataWriter]
      context.setPartitionDataWriter(writer)
      val publishing = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      Mockito.doAnswer(new Answer[Unit] {
        override def answer(invocation: InvocationOnMock): Unit = {
          publishing.countDown()
          assert(release.await(10, TimeUnit.SECONDS))
          invocation.callRealMethod()
        }
      }).when(manager).registerMemoryPartitionWriter(any[PartitionDataWriter], any[MemoryFileInfo])

      val executor = Executors.newSingleThreadExecutor()
      val registering = executor.submit(new Callable[TierWriterBase] {
        override def call(): TierWriterBase = {
          val availableMemory = mock[MemoryManager]
          when(availableMemory.memoryFileStorageAvailable()).thenReturn(true)
          val memorySingleton = Mockito.mockStatic(classOf[MemoryManager])
          try {
            memorySingleton.when[MemoryManager](() => MemoryManager.instance())
              .thenReturn(availableMemory)
            policy.createFileWriter(
              context,
              new AtomicInteger(),
              new FlushNotifier(),
              order = Some(List("MEMORY")))
          } finally memorySingleton.close()
        }
      })
      try {
        assert(publishing.await(10, TimeUnit.SECONDS))
        manager.cleanupExpiredShuffleKey(manager.shuffleKeySet())
        assert(manager.getFileInfo(context.getShuffleKey, location.getFileName) != null)
        assert(manager.memoryWriters.isEmpty)
      } finally {
        release.countDown()
        executor.shutdown()
        val tier = registering.get(10, TimeUnit.SECONDS)
        try {
          manager.cleanupExpiredShuffleKey(manager.shuffleKeySet())
          assert(manager.memoryWriters.isEmpty)
          assert(manager.shuffleKeySet().isEmpty)
          verify(writer).destroy(any[IOException])
        } finally tier.destroy(new IOException("Test finished"))
      }
    }
  }

  localStorageTest("recovery retries committed partitions on an empty mount point") {
    withDiskFile(gracefulShutdown = true) { (manager, info, conf) =>
      val root = info.getFile.toPath.getParent.getParent.getParent
      val offline = root.resolveSibling("offline")
      val key = "SHUFFLE-KEY;app-1-0".getBytes(StandardCharsets.UTF_8)
      manager.notifyFileInfoCommitted("app-1-0", "0-0-0", info)
      val map = createTestPartition(manager, 1, "map", PartitionType.MAP)
      Files.createFile(Paths.get(map.getIndexPath))
      manager.notifyFileInfoCommitted("app-1", "map", map)
      manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      Files.move(root, offline)
      Files.createDirectory(root)
      conf.set(WORKER_GRACEFUL_SHUTDOWN_SAVE_COMMITTED_FILEINFO_INTERVAL, 100L)
      val first = new StorageManager(conf, new WorkerSource(conf))
      try {
        assert(first.getFileInfo("app-1-0", "0-0-0") == null)
        assert(first.getFileInfo("app-1", "map") == null)
        first.saveAllCommittedFileInfosToDB()
        assert(PbFileInfoMap.parseFrom(recoveryDb(first).get(key)).containsValues("0-0-0"))
      } finally first.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      val second = new StorageManager(conf, new WorkerSource(conf))
      try {
        Files.move(root, root.resolveSibling("empty"))
        Files.move(offline, root)
        awaitCondition(second.getFileInfo("app-1-0", "0-0-0") != null)
        awaitCondition(second.getFileInfo("app-1", "map") != null)
      } finally second.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
    }
  }

  localStorageTest("expiry waits for in-flight file creation and rejects new registrations") {
    withDiskFile(gracefulShutdown = false) { (manager, info, _) =>
      val key = "app-1-0"
      val keys = new util.HashSet(Seq(key).asJava)
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val creators = Executors.newSingleThreadExecutor()
      try withControlledDiskExecutor(manager) { (queued, drain) =>
        val inFlight = creators.submit(new Runnable {
          override def run(): Unit = manager.withFileCreation(key) {
            entered.countDown()
            assert(release.await(10, TimeUnit.SECONDS))
          }
        })
        assert(entered.await(10, TimeUnit.SECONDS))
        manager.cleanupExpiredShuffleKey(keys)
        assert(queued.isEmpty)
        intercept[IOException](manager.withFileCreation(key)(()))
        release.countDown()
        inFlight.get(10, TimeUnit.SECONDS)
        manager.cleanupExpiredShuffleKey(keys)
        assert(queued.size == 1)
        intercept[IOException](manager.withFileCreation(key)(()))
        drain()
        assert(!info.getFile.exists())
        assert(!manager.shuffleKeySet().contains(key))
      } finally {
        release.countDown()
        creators.shutdownNow()
      }
    }
  }

  localStorageTest("a stalled recovery checkpoint does not hold up another shuffle's cleanup") {
    withDiskFile(gracefulShutdown = true) { (manager, info, _) =>
      val expiring = createTestPartition(manager, 1, "0-0-0")
      manager.notifyFileInfoCommitted("app-1-0", "0-0-0", info)
      manager.notifyFileInfoCommitted("app-1", "0-0-0", expiring)
      val expiredKey = "SHUFFLE-KEY;app-1".getBytes(StandardCharsets.UTF_8)
      manager.saveAllCommittedFileInfosToDB()
      val original = recoveryDb(manager)
      val slow = spy(original)
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      Mockito.doAnswer(new Answer[Unit] {
        override def answer(invocation: InvocationOnMock): Unit = {
          if (new String(invocation.getArgument[Array[Byte]](0), StandardCharsets.UTF_8) ==
              "SHUFFLE-KEY;app-1-0") {
            entered.countDown()
            assert(release.await(10, TimeUnit.SECONDS))
          }
          invocation.callRealMethod()
        }
      }).when(slow).put(any[Array[Byte]], any[Array[Byte]], any[Boolean])
      recoveryDbField.set(manager, slow)
      val saver = Executors.newSingleThreadExecutor()
      try {
        val saving = saver.submit(new Runnable {
          override def run(): Unit = manager.saveAllCommittedFileInfosToDB()
        })
        assert(entered.await(10, TimeUnit.SECONDS))
        manager.cleanupExpiredShuffleKey(new util.HashSet(Seq("app-1").asJava))
        awaitCondition(!expiring.getFile.exists() && !manager.shuffleKeySet().contains("app-1"))
        assert(!saving.isDone)
        release.countDown()
        saving.get(10, TimeUnit.SECONDS)
        awaitCondition(original.get(expiredKey) == null)
      } finally {
        release.countDown()
        saver.shutdownNow()
        recoveryDbField.set(manager, original)
      }
    }
  }

  test("worker rejects local storage providers without secure directory streams") {
    assume(!supportsSecureLocalStorage, "The local provider supports secure directory streams")
    val root = Files.createTempDirectory("unsupported-worker-storage-")
    try {
      val conf = new CelebornConf().set(WORKER_STORAGE_DIRS, Seq(root.toString))
      intercept[SecureLocalFileOperations.UnsupportedStorageDirectoryException] {
        new StorageManager(conf, new WorkerSource(conf))
      }
    } finally JavaUtils.deleteRecursively(root.toFile)
  }

  test("worker with remote storage skips local providers without secure directory streams") {
    assume(!supportsSecureLocalStorage, "The local provider supports secure directory streams")
    val root = Files.createTempDirectory("unsupported-mixed-worker-storage-")
    try {
      val conf = new CelebornConf()
        .set(WORKER_STORAGE_DIRS, Seq(root.resolve("local").toString))
        .set(CelebornConf.ACTIVE_STORAGE_TYPES.key, "HDD,HDFS")
        .set(CelebornConf.HDFS_DIR.key, root.resolve("remote").toUri.toString)
      val manager = new StorageManager(conf, new WorkerSource(conf))
      try {
        assert(manager.localDisksSnapshot().isEmpty)
        assert(manager.allDisksSnapshot().exists(_.storageType == StorageInfo.Type.HDFS))
      } finally manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
    } finally JavaUtils.deleteRecursively(root.toFile)
  }

  private def supportsSecureLocalStorage: Boolean = {
    try {
      SecureLocalFileOperations.checkStorageDirectory(
        Paths.get(System.getProperty("java.io.tmpdir")))
      true
    } catch {
      case _: SecureLocalFileOperations.UnsupportedStorageDirectoryException => false
    }
  }

  private def localStorageTest(name: String)(run: => Unit): Unit = test(name) {
    assume(supportsSecureLocalStorage, "Local shuffle storage requires SecureDirectoryStream")
    run
  }

  private def withRemoteStorageManager(conf: CelebornConf)(run: StorageManager => Unit): Unit = {
    val root = Files.createTempDirectory("remote-storage-manager-")
    try {
      conf.set(CelebornConf.ACTIVE_STORAGE_TYPES.key, "HDFS")
        .set(CelebornConf.HDFS_DIR.key, root.resolve("remote").toUri.toString)
        .set(WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH, root.resolve("recovery").toString)
      val manager = new StorageManager(conf, new WorkerSource(conf))
      try run(manager)
      finally manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
    } finally JavaUtils.deleteRecursively(root.toFile)
  }

  private def awaitCondition(condition: => Boolean): Unit = {
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
    while (!condition && System.nanoTime() < deadline) Thread.sleep(10)
    assert(condition)
  }

  private def recoveryDb(manager: StorageManager): DB =
    recoveryDbField.get(manager).asInstanceOf[DB]

  private def recoveryDbField: java.lang.reflect.Field = {
    val field = classOf[StorageManager].getDeclaredFields.find(f =>
      f.getName == "db" || f.getName.endsWith("$$db")).get
    field.setAccessible(true)
    field
  }

  private def diskExecutors(manager: StorageManager)
      : ConcurrentHashMap[String, ThreadPoolExecutor] = {
    val field = classOf[StorageManager].getDeclaredField("diskOperators")
    field.setAccessible(true)
    field.get(manager).asInstanceOf[ConcurrentHashMap[String, ThreadPoolExecutor]]
  }

  private def withControlledDiskExecutor(manager: StorageManager)(
      run: (mutable.ArrayBuffer[Runnable], () => Unit) => Unit): Unit = {
    val operators = diskExecutors(manager)
    val original = operators.asScala.toMap
    val queued = mutable.ArrayBuffer.empty[Runnable]
    val executor =
      new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue[Runnable]()) {
        override def execute(task: Runnable): Unit = queued.synchronized { queued += task }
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

  private def withTempStorageManager(conf: CelebornConf)(run: StorageManager => Unit): Unit = {
    val root = Files.createTempDirectory("storage-manager-")
    try {
      conf.set(WORKER_STORAGE_DIRS, Seq(root.resolve("data").toString))
        .set(WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH, root.resolve("recovery").toString)
      val manager = new StorageManager(conf, new WorkerSource(conf))
      try run(manager)
      finally manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
    } finally {
      JavaUtils.deleteRecursively(root.toFile)
    }
  }

  private def withDiskFile(gracefulShutdown: Boolean)(
      run: (StorageManager, DiskFileInfo, CelebornConf) => Unit): Unit = {
    val root = Files.createTempDirectory("committed-file-info-")
    val recoveryDir = Files.createDirectory(root.resolve("recovery"))
    val conf = new CelebornConf()
      .set(WORKER_STORAGE_DIRS, Seq(root.resolve("data").toString))
      .set(WORKER_GRACEFUL_SHUTDOWN_ENABLED, gracefulShutdown)
      .set(WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH, recoveryDir.toString)
      .set(WORKER_GRACEFUL_SHUTDOWN_SAVE_COMMITTED_FILEINFO_INTERVAL, TimeUnit.HOURS.toMillis(1))
    val storageManager = new StorageManager(conf, new WorkerSource(conf))
    try {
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
      storageManager.cleanupExpiredShuffleKey(storageManager.shuffleKeySet(), cleanDB = false)
      storageManager.committedFileInfos.clear()
      storageManager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      JavaUtils.deleteRecursively(root.toFile)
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
