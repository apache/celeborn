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
import java.nio.{ByteBuffer, ByteOrder}
import java.nio.channels.{ClosedByInterruptException, ClosedChannelException, FileChannel}
import java.nio.file.{FileAlreadyExistsException, Files, NoSuchFileException}
import java.nio.file.attribute.{BasicFileAttributes, FileTime}
import java.util.concurrent.{Callable, ConcurrentHashMap, CountDownLatch, ExecutionException, Executor, Executors, LinkedBlockingQueue, RejectedExecutionException, ThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.concurrent.duration._

import io.netty.buffer.{CompositeByteBuf, Unpooled, UnpooledByteBufAllocator}
import io.netty.util.HashedWheelTimer
import org.apache.commons.io.FileUtils
import org.apache.hadoop.fs.{FileSystem, Path}
import org.mockito.{ArgumentCaptor, Mockito, MockitoSugar}
import org.mockito.ArgumentMatchersSugar.any
import org.mockito.invocation.InvocationOnMock
import org.mockito.stubbing.{Answer, Stubber}
import org.scalatest.concurrent.Eventually
import org.scalatest.time.{Millis, Span}

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.CelebornConf.{WORKER_DISK_MONITOR_ENABLED, WORKER_DISK_RESERVE_RATIO, WORKER_DISK_RESERVE_SIZE, WORKER_GRACEFUL_SHUTDOWN_ENABLED, WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH, WORKER_GRACEFUL_SHUTDOWN_SAVE_COMMITTED_FILEINFO_INTERVAL, WORKER_STORAGE_DIRS, WORKER_STORAGE_EXPIRE_DIR_TIMEOUT}
import org.apache.celeborn.common.exception.{AlreadyClosedException, CelebornIOException}
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.meta.{DiskFileInfo, DiskInfo, DiskStatus, MapFileMeta, MemoryFileInfo, ReduceFileMeta, WorkerInfo, WorkerPartitionLocationInfo}
import org.apache.celeborn.common.metrics.source.Role
import org.apache.celeborn.common.protocol.{PartitionLocation, PartitionSplitMode, PartitionType, PbRegionFinish, PbRegionStart, PbSegmentStart, PbWorkerStatus, StorageInfo, TransportModuleConstants, WorkerEventType}
import org.apache.celeborn.common.protocol.message.ControlMessages.{CommitFiles, CommitFilesResponse, DestroyWorkerSlots, DestroyWorkerSlotsResponse, ReserveSlots, ReserveSlotsResponse}
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.rpc.{RpcCallContext, RpcEnv}
import org.apache.celeborn.common.util.{CelebornExitKind, JavaUtils, ThreadUtils, Utils}
import org.apache.celeborn.service.deploy.worker.{Controller, Worker, WorkerSource, WorkerStatusManager, WorkingPartition}
import org.apache.celeborn.service.deploy.worker.memory.MemoryManager
import org.apache.celeborn.service.deploy.worker.shuffledb.DB

trait MockitoHelper extends MockitoSugar {
  def doReturn(toBeReturned: Any): Stubber = {
    Mockito.doReturn(toBeReturned, Nil: _*)
  }
}

class StorageManagerSuite extends CelebornFunSuite with MockitoHelper {

  test("[CELEBORN-926] saveAllCommittedFileInfosToDB cause IllegalMonitorStateException") {
    val conf = new CelebornConf().set(WORKER_GRACEFUL_SHUTDOWN_ENABLED, true)
      .set(WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH, "/tmp/recover")
    val storageManager = new StorageManager(conf, new WorkerSource(conf))
    // should not throw IllegalMonitorStateException exception
    storageManager.saveAllCommittedFileInfosToDB()
  }

  test("shuffleKeySet includes shuffles held only in memory files") {
    val conf = new CelebornConf()
    val storageManager = new StorageManager(conf, new WorkerSource(conf))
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

  // Recovery fixtures include legacy or malformed entries that a live writer cannot register.
  private def seedCheckpoint(
      manager: StorageManager,
      key: String,
      name: String,
      file: DiskFileInfo): Unit = {
    manager.committedFileInfos.computeIfAbsent(
      key,
      _ => JavaUtils.newConcurrentHashMap[String, DiskFileInfo]()).put(name, file)
  }

  test("restoring a legacy application retires its checkpoint without deleting its files") {
    val root = Files.createTempDirectory("legacy-application-recovery")
    val recoveryDir = Files.createDirectory(root.resolve("recovery"))
    val conf = new CelebornConf()
      .set(WORKER_STORAGE_DIRS, Seq(root.resolve("data").toString))
      .set(WORKER_STORAGE_EXPIRE_DIR_TIMEOUT, Long.MaxValue)
      .set(WORKER_DISK_MONITOR_ENABLED, false)
      .set(WORKER_GRACEFUL_SHUTDOWN_ENABLED, true)
      .set(WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH, recoveryDir.toString)
    try {
      val manager = new StorageManager(conf, new WorkerSource(conf))
      val legacyFile = Files.createTempFile(root, "legacy-", ".data")
      try {
        val user = UserIdentifier("tenant", "user")
        manager.localDisksSnapshot().foreach(_.setUsableSpace(Long.MaxValue))
        val (_, valid, _) = manager.createDiskFile(
          genPartitionLocation(0, Array(0L)),
          "app",
          1,
          "0-0-0",
          user,
          PartitionType.REDUCE,
          partitionSplitEnabled = false)
        manager.notifyFileInfoCommitted("app-1", "0-0-0", valid)
        seedCheckpoint(
          manager,
          "legacy:batch-1",
          "0-0-0",
          new DiskFileInfo(legacyFile.toFile, user, conf))
      } finally manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)

      val restarted = new StorageManager(conf, new WorkerSource(conf))
      try {
        assert(restarted.shuffleKeySet().asScala == Set("app-1"))
        assert(restarted.getFileInfo("app-1", "0-0-0") != null)
        assert(Files.exists(legacyFile))
        restarted.localDisksSnapshot().foreach(_.setUsableSpace(Long.MaxValue))
        val memory =
          if (MemoryManager.instance() == null) {
            Some(MemoryManager.initialize(conf, restarted, null))
          } else None
        try {
          val writer = localWriter(restarted, "app", PartitionType.REDUCE, id = 1)
          Files.delete(writer.getDiskFileInfo.getFile.toPath)
          intercept[NoSuchFileException](writer.close())
          assert(!restarted.committedFileInfos.get("app-1").containsKey("1-0-0"))
        } finally {
          memory.foreach { mm =>
            try mm.close()
            finally MemoryManager.reset()
          }
        }
      } finally restarted.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)

      val recovered = new StorageManager(conf, new WorkerSource(conf))
      try {
        assert(recovered.getFileInfo("app-1", "0-0-0") != null)
        assert(recovered.getFileInfo("app-1", "1-0-0") == null)
      } finally recovered.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
    } finally JavaUtils.deleteRecursively(root.toFile)
  }

  test("restart only restores files matching the configured root, shuffle and partition") {
    val root = Files.createTempDirectory("shuffle-path-recovery")
    val conf = new CelebornConf()
      .set(WORKER_STORAGE_DIRS, Seq(root.resolve("data").toString))
      .set(WORKER_STORAGE_EXPIRE_DIR_TIMEOUT, Long.MaxValue)
      .set(WORKER_DISK_MONITOR_ENABLED, false)
      .set(WORKER_GRACEFUL_SHUTDOWN_ENABLED, true)
      .set(
        WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH,
        Files.createDirectory(root.resolve("db")).toString)
    val user = UserIdentifier("tenant", "user")
    def withWorker(run: StorageManager => Unit): Unit = {
      val manager = new StorageManager(conf, new WorkerSource(conf))
      try run(manager)
      finally manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
    }
    try {
      val outside = Files.createDirectories(root.resolve("old/app/1"))
      val original = Files.write(outside.resolve("0-0-0"), Array[Byte](42))
      withWorker { manager =>
        val work = manager.localDisksSnapshot().head.dirs.head.toPath
        val dir = Files.createDirectories(work.resolve("app/1"))
        def record(id: Int, info: DiskFileInfo): Unit =
          seedCheckpoint(manager, "app-1", s"$id-0-0", info)
        def local(path: java.nio.file.Path): DiskFileInfo =
          new DiskFileInfo(path.toFile, user, conf)

        record(0, local(original))
        val data = Files.createFile(dir.resolve("1-0-0"))
        record(1, local(data))
        record(2, local(data))
        record(3, local(Files.createSymbolicLink(dir.resolve("3-0-0"), original)))
        record(
          4,
          local(Files.createFile(Files.createDirectory(work.resolve("app/2")).resolve("4-0-0"))))
        val linked = Files.createSymbolicLink(work.resolve("app/3"), outside)
        seedCheckpoint(manager, "app-3", "0-0-0", local(linked.resolve("0-0-0")))
        seedCheckpoint(manager, "app-1", "../1/1-0-0", local(data))
        seedCheckpoint(
          manager,
          "dfs-1",
          "0-0-0",
          new DiskFileInfo(
            user,
            false,
            new ReduceFileMeta(1024),
            "hdfs://old/dfs/1/0-0-0",
            StorageInfo.Type.HDFS))

        for (id <- Seq(5, 6, 9)) {
          val info = local(dir.resolve(s"$id-0-0"))
          Files.write(new File(info.getSortedPath).toPath, Array[Byte](42))
          info.updateBytesFlushed(if (id == 9) 2L else 1L)
          if (id != 6) {
            val index = ByteBuffer.allocate(24).putInt(0).putInt(1).putLong(0L).putLong(1L)
            Files.write(new File(info.getIndexPath).toPath, index.array())
          }
          record(id, info)
        }
        for (id <- Seq(7, 8)) {
          val path = Files.createFile(dir.resolve(s"$id-0-0"))
          val info = new DiskFileInfo(user, new MapFileMeta(), path.toString)
          val index = new File(info.getIndexPath).toPath
          if (id == 7) Files.createFile(index)
          else Files.createSymbolicLink(index, original)
          record(id, info)
        }
        val truncated = local(Files.write(dir.resolve("10-0-0"), Array[Byte](42)))
        truncated.updateBytesFlushed(2L)
        record(10, truncated)
        val extended = new DiskFileInfo(user, new MapFileMeta(), dir.resolve("11-0-0").toString)
        Files.write(extended.getFile.toPath, Array[Byte](42))
        Files.createFile(new File(extended.getIndexPath).toPath)
        record(11, extended)
      }

      // Saving a second checkpoint must not reintroduce skipped files.
      for (_ <- 1 to 2) withWorker { manager =>
        assert(manager.shuffleKeySet().asScala == Set("app-1"))
        val files = manager.committedFileInfos.get("app-1")
        assert(files.keySet().asScala == Set("1-0-0", "5-0-0", "7-0-0"))
        assert(manager.getFileInfo("app-1", "0-0-0") == null)
        assert(manager.getFileInfo("app-1", "10-0-0") == null)
        assert(manager.getFileInfo("app-1", "11-0-0") == null)
        val recovered = manager.getFileInfo("app-1", "5-0-0")
        assert(!recovered.addStream(1L))
        // The sorter's own checkpoint can be absent even when its two outputs survived.
        val sorter =
          new PartitionFilesSorter(MemoryManager.instance(), conf, new WorkerSource(conf))
        try {
          val sorted = sorter.getSortedFileInfo("app-1", "5-0-0", recovered, 0, Int.MaxValue)
          assert(sorted.getReduceFileMeta.getLastChunkOffset == 1L)
          assert(
            Files.readAllBytes(new File(sorted.getFilePath).toPath).sameElements(Array[Byte](42)))
        } finally sorter.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
        assert(Files.readAllBytes(original).sameElements(Array[Byte](42)))
      }
    } finally JavaUtils.deleteRecursively(root.toFile)
  }

  test("an unavailable local directory keeps its checkpoint until read or expiry") {
    val root = Files.createTempDirectory("unavailable-shuffle-recovery").toRealPath()
    val conf = new CelebornConf()
      .set(WORKER_STORAGE_DIRS, Seq(root.resolve("data").toString))
      .set(WORKER_STORAGE_EXPIRE_DIR_TIMEOUT, Long.MaxValue)
      .set(WORKER_DISK_MONITOR_ENABLED, false)
      .set(WORKER_GRACEFUL_SHUTDOWN_ENABLED, true)
      .set(WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH, root.resolve("db").toString)
    def withWorker(run: StorageManager => Unit): Unit = {
      val manager = new StorageManager(conf, new WorkerSource(conf))
      try run(manager)
      finally manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
    }
    val work = root.resolve("data").resolve(conf.workerWorkingDir)
    val offline = root.resolve("offline")
    val name = "0-0-0"
    try {
      withWorker { manager =>
        for (app <- Seq("live", "late", "expired")) {
          val file = Files.createDirectories(work.resolve(app).resolve("1")).resolve(name)
          Files.write(file, Array[Byte](42))
          val info = new DiskFileInfo(file.toFile, UserIdentifier("tenant", "user"), conf)
          info.updateBytesFlushed(1L)
          seedCheckpoint(manager, s"$app-1", name, info)
        }
      }
      Files.move(work, offline)
      withWorker { manager =>
        assert(manager.getFileInfo("live-1", name) == null)
        assert(manager.shuffleKeySet().asScala == Set("live-1", "late-1", "expired-1"))
        manager.cleanupExpiredShuffleKey(new util.HashSet[String](Set("expired-1").asJava))
        Files.createDirectories(work)
        Files.createSymbolicLink(work.resolve("live"), offline.resolve("live"))
        assert(manager.getFileInfo("live-1", name) == null)
        Files.delete(work.resolve("live"))
        Files.move(offline.resolve("live"), work.resolve("live"))
        val data = work.resolve("live").resolve("1").resolve(name)
        Files.write(data, Array.empty[Byte])
        assert(manager.getFileInfo("live-1", name) == null)
        Files.write(data, Array[Byte](42))
        val live = manager.getFileInfo("live-1", name)
        assert(Files.readAllBytes(new File(live.getFilePath).toPath).sameElements(Array[Byte](42)))
        assert(manager.getFileInfo("late-1", name) == null)
      }
      Files.move(offline.resolve("late"), work.resolve("late"))
      withWorker { manager =>
        assert(manager.getFileInfo("late-1", name).getFileLength == 1L)
        assert(manager.getFileInfo("expired-1", name) == null)
        assert(!manager.shuffleKeySet().contains("expired-1"))
      }
    } finally JavaUtils.deleteRecursively(root.toFile)
  }

  test("a working directory that cannot be listed does not prevent recovery on other disks") {
    val root = Files.createTempDirectory("unreadable-working-directory").toRealPath()
    val good = root.resolve("good")
    val bad = root.resolve("bad")
    val conf = new CelebornConf()
      .set(WORKER_STORAGE_DIRS, Seq(good.toString, bad.toString))
      .set(WORKER_STORAGE_EXPIRE_DIR_TIMEOUT, Long.MaxValue)
      .set(WORKER_DISK_MONITOR_ENABLED, false)
      .set(WORKER_GRACEFUL_SHUTDOWN_ENABLED, true)
      .set(WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH, root.resolve("db").toString)
    val work = bad.resolve(conf.workerWorkingDir)
    try {
      val first = new StorageManager(conf, new WorkerSource(conf))
      try {
        val dir = Files.createDirectories(good.resolve(conf.workerWorkingDir).resolve("app/1"))
        val file = Files.createFile(dir.resolve("0-0-0"))
        val info = new DiskFileInfo(file.toFile, UserIdentifier("tenant", "user"), conf)
        seedCheckpoint(first, "app-1", "0-0-0", info)
      } finally first.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)

      // A non-directory makes listFiles return null even when the test runs as root.
      Files.createDirectories(work.getParent)
      Files.createFile(work)
      for (_ <- 1 to 2) {
        val restarted = new StorageManager(conf, new WorkerSource(conf))
        try assert(restarted.getFileInfo("app-1", "0-0-0") != null)
        finally restarted.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
        Files.deleteIfExists(work)
      }
    } finally JavaUtils.deleteRecursively(root.toFile)
  }

  test("a reused REDUCE file name cannot reuse sorted data or indexes across a restart") {
    val root = Files.createTempDirectory("reused-reduce-file").toRealPath()
    val conf = new CelebornConf()
      .set(WORKER_STORAGE_DIRS, Seq(root.resolve("data").toString))
      .set(WORKER_STORAGE_EXPIRE_DIR_TIMEOUT, Long.MaxValue)
      .set(WORKER_DISK_MONITOR_ENABLED, false)
      .set(WORKER_GRACEFUL_SHUTDOWN_ENABLED, true)
      .set(WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH, root.resolve("db").toString)
    val initialize = MemoryManager.instance() == null
    def withWorker(run: (StorageManager, PartitionFilesSorter) => Unit): Unit = {
      val source = new WorkerSource(conf)
      val manager = new StorageManager(conf, source)
      manager.localDisksSnapshot().foreach(_.setUsableSpace(Long.MaxValue))
      if (MemoryManager.instance() == null) MemoryManager.initialize(conf, manager, null)
      val sorter = new PartitionFilesSorter(MemoryManager.instance(), conf, source)
      try run(manager, sorter)
      finally {
        sorter.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
        manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
      }
    }
    def write(manager: StorageManager, id: Int, value: Byte): Unit = {
      val writer = localWriter(manager, "app", PartitionType.REDUCE, id = id)
      // Keep the same length but move the start of map 1 from byte 0 to byte 17.
      for (map <- Seq(if (value == 41) 1 else 0, 1)) {
        val bytes = ByteBuffer.allocate(17).order(ByteOrder.nativeOrder())
          .putInt(map).putInt(0).putInt(0).putInt(1).put(value)
        val data = Unpooled.wrappedBuffer(bytes.array())
        assert(writer.tryIncrementPendingWrites())
        try writer.write(data)
        finally data.release()
      }
      assert(writer.close() == 34)
    }
    def check(manager: StorageManager, sorter: PartitionFilesSorter, id: Int, value: Byte): Unit = {
      val name = s"$id-0-0"
      val info = manager.getFileInfo("app-1", name).asInstanceOf[DiskFileInfo]
      val range = sorter.getSortedFileInfo("app-1", name, info, 1, 2)
      val work = root.resolve("data").resolve(conf.workerWorkingDir)
      assert(info.getLocalStorageRoot == work)
      assert(range.asInstanceOf[DiskFileInfo].getLocalStorageRoot == work)
      assert(Files.readAllBytes(new File(range.getFilePath).toPath).last == value)
      val start = if (value == 41) 0L else 17L
      assert(range.getReduceFileMeta.getChunkOffsets.asScala == Seq(start, 34L))
      Eventually.eventually(Eventually.timeout(Span(5000, Millis))) {
        assert(!info.getFile.exists())
      }
    }
    try {
      withWorker { (manager, sorter) =>
        for (id <- 0 to 1) {
          write(manager, id, 41)
          check(manager, sorter, id, 41)
          manager.cleanFile("app-1", s"$id-0-0")
          write(manager, id, 42)
        }
        check(manager, sorter, 0, 42)
      }
      withWorker { (manager, sorter) =>
        // The second replacement has never been sorted by this or the previous Worker.
        check(manager, sorter, 1, 42)
        check(manager, sorter, 0, 42)
      }
    } finally {
      if (initialize && MemoryManager.instance() != null) {
        MemoryManager.instance().close()
        MemoryManager.reset()
      }
      JavaUtils.deleteRecursively(root.toFile)
    }
  }

  test("a MAP reader checks both files below the reserved working directory") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, _) =>
      val (_, info, dir) = manager.createDiskFile(
        genPartitionLocation(1, Array(0L)),
        "map",
        1,
        "0-1-0",
        UserIdentifier("tenant", "user"),
        PartitionType.MAP,
        partitionSplitEnabled = false)
      assert(info.getLocalStorageRoot == dir.toPath)
      val pool = new ConcurrentHashMap[String, java.util.concurrent.ExecutorService]()
      def open() = new MapPartitionData(1, 2, pool, 1, info, _ => (), 1)
      try {
        val index = new File(info.getIndexPath).toPath
        Files.createFile(index)
        open().close()
        val moved = Files.move(index, dir.toPath.resolve("saved-index"))
        Files.createSymbolicLink(index, moved)
        intercept[IOException](open())
        Files.delete(index)
        Files.move(moved, index)
        val path = info.getFile.toPath
        Files.createSymbolicLink(path, Files.move(path, dir.toPath.resolve("saved-data")))
        intercept[IOException](open())
      } finally pool.values().asScala.foreach(_.shutdownNow())
    }
  }

  test("a recovered sorted index must cover the whole file before serving any map range") {
    val root = Files.createTempDirectory("recovered-sorted-index")
    val conf = new CelebornConf()
    val source = new WorkerSource(conf)
    val sorter = new PartitionFilesSorter(MemoryManager.instance(), conf, source)
    try {
      val path = Files.createDirectories(root.resolve("app/1")).resolve("0-0-0")
      val info = new DiskFileInfo(path.toFile, UserIdentifier("tenant", "user"), conf)
      info.updateBytesFlushed(36L)
      Files.write(new File(info.getSortedPath).toPath, new Array[Byte](36))
      val index = new File(info.getIndexPath).toPath
      def entry(map: Int, offset: Long, length: Long): Array[Byte] =
        ByteBuffer.allocate(24).putInt(map).putInt(1).putLong(offset).putLong(length).array()
      def read(start: Int, end: Int) =
        sorter.getSortedFileInfo("app-1", "0-0-0", info, start, end).getReduceFileMeta

      // The index ends on a complete record, so parsing alone cannot detect the missing map.
      val first = entry(0, 0, 18)
      Files.write(index, first)
      LocalShuffleFileOperations.checkRecoveredFile(root, info)
      intercept[IOException](read(0, Int.MaxValue))
      intercept[IOException](read(1, 2))
      Files.write(index, first ++ entry(1, 17, 18))
      intercept[IOException](read(0, 1))

      // A valid index can be replaced between recovery and the first successful range read.
      info.setLocalStorageRoot(root)
      val saved = Files.write(root.resolve("saved-index"), entry(1, 18, 18) ++ first)
      Files.delete(index)
      Files.createSymbolicLink(index, saved)
      intercept[IOException](read(0, 1))
      Files.delete(index)
      // Index entries need not be serialized in map order. Failed loads must not be cached.
      Files.move(saved, index)
      assert(read(1, 2).getChunkOffsets.asScala == Seq(18L, 36L))
      assert(read(0, Int.MaxValue).getChunkOffsets.asScala == Seq(0L, 36L))
    } finally {
      sorter.close(CelebornExitKind.WORKER_DECOMMISSION)
      source.destroy()
      JavaUtils.deleteRecursively(root.toFile)
    }
  }

  test("a second graceful restart recovers only successfully committed memory evictions") {
    val root = Files.createTempDirectory("memory-recovery")
    val conf = new CelebornConf()
      .set(WORKER_STORAGE_DIRS, Seq(root.resolve("data").toString))
      .set(WORKER_STORAGE_EXPIRE_DIR_TIMEOUT, Long.MaxValue)
      .set(WORKER_DISK_MONITOR_ENABLED, false)
      .set(WORKER_GRACEFUL_SHUTDOWN_ENABLED, true)
      .set(
        WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH,
        Files.createDirectory(root.resolve("db")).toString)
      .set(CelebornConf.WORKER_DIRECT_MEMORY_RATIO_FOR_MEMORY_FILE_STORAGE, 0.05)
    def withWorker(run: StorageManager => Unit): Unit = {
      val manager = new StorageManager(conf, new WorkerSource(conf))
      manager.localDisksSnapshot().foreach(_.setUsableSpace(Long.MaxValue))
      try run(manager)
      finally manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
    }
    val initialize = MemoryManager.instance() == null
    val bytes = Array.fill[Byte](1024)(5)
    try {
      withWorker { manager =>
        if (initialize) MemoryManager.initialize(conf, manager, null)
        assert(localWriter(manager, "app", PartitionType.REDUCE).close() == 0)
      }
      withWorker { manager =>
        assert(manager.getFileInfo("app-1", "0-0-0") != null)
        val writers = withMemoryStorage {
          (1 to 4).map { id =>
            localWriter(manager, "app", PartitionType.REDUCE, id = id, memory = true)
          }
        }
        assert(writers.forall(_.getCurrentFileInfo.isInstanceOf[MemoryFileInfo]))
        val data = Unpooled.wrappedBuffer(bytes)
        assert(writers.head.tryIncrementPendingWrites())
        try writers.head.write(data)
        finally data.release()
        assert(writers.head.close() == bytes.length)
        // The second eviction will fail to reserve its path. The third writer is still open.
        assert(writers(1).close() == 0)
        Files.createFile(manager.healthyLocalWorkingDirs().head.toPath.resolve("app/1/2-0-0"))

        // The memory tier and the target share the notifier. Fail the target's final close.
        val last = writers(3)
        assert(last.close() == 0)
        val error = new IOException("eviction flush failed")
        currentTier(last).notifier.setException(error)
        assert(intercept[CelebornIOException](last.evict(false)).getCause eq error)
        val target = last.getDiskFileInfo.getFile
        assert(!target.exists())
        assert(manager.getFileInfo("app-1", "4-0-0") == null)
        assert(!manager.workingDirWriters.values().asScala.exists(_.containsKey(target.getPath)))
      }
      withWorker { manager =>
        assert(manager.getFileInfo("app-1", "0-0-0") != null)
        val evicted = manager.getFileInfo("app-1", "1-0-0").asInstanceOf[DiskFileInfo]
        assert(Files.readAllBytes(evicted.getFile.toPath).sameElements(bytes))
        assert(manager.getFileInfo("app-1", "2-0-0") == null)
        assert(manager.getFileInfo("app-1", "3-0-0") == null)
        assert(manager.getFileInfo("app-1", "4-0-0") == null)
      }
    } finally {
      if (initialize) {
        MemoryManager.instance().close()
        MemoryManager.reset()
      }
      JavaUtils.deleteRecursively(root.toFile)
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
      assert(storageManager.committedFileInfos.isEmpty)
      assert(storageManager.shuffleKeySet().isEmpty)
    }
  }

  test("a failed replacement checkpoint does not interrupt expiry of the batch") {
    withDiskFile(gracefulShutdown = true, initializeMemoryManager = true) {
      (storageManager, _, _) =>
        val manager = spy(storageManager)
        val db = mock[DB]
        Mockito.doThrow(new RuntimeException("checkpoint write failed"))
          .when(db).put(any[Array[Byte]], any[Array[Byte]], any[Boolean])
        val field = classOf[StorageManager].getDeclaredField("db")
        field.setAccessible(true)
        field.set(manager, db)

        val old = localWriter(manager, "app", PartitionType.REDUCE)
        old.close()
        manager.memoryFileInfos.put("app-1", new ConcurrentHashMap[String, MemoryFileInfo]())
        Mockito.doAnswer(new Answer[java.lang.Boolean] {
          override def answer(invocation: InvocationOnMock): java.lang.Boolean = {
            val result = invocation.callRealMethod().asInstanceOf[java.lang.Boolean]
            localWriter(manager, "app", PartitionType.REDUCE, id = 1).close()
            result
          }
        }).when(manager).cleanFileInternal(
          "app-1",
          old.getDiskFileInfo,
          failOnHdfsDeleteError = false)

        // Process the replacement before the other shuffle created by withDiskFile.
        manager.cleanupExpiredShuffleKey(new util.LinkedHashSet(Seq("app-1", "app-1-0").asJava))
        Mockito.verify(db).put(any[Array[Byte]], any[Array[Byte]], any[Boolean])
        assert(manager.committedFileInfos.get("app-1").containsKey("1-0-0"))
        assert(!manager.memoryFileInfos.containsKey("app-1"))
        assert(manager.getFileInfo("app-1-0", "0-0-0") == null)
    }
  }

  test("an expired shuffle cannot remove a new commit for the same shuffle key") {
    val root = Files.createTempDirectory("shuffle-expiry-reuse")
    val conf = new CelebornConf()
      .set(WORKER_STORAGE_DIRS, Seq(root.resolve("data").toString))
      .set(WORKER_STORAGE_EXPIRE_DIR_TIMEOUT, Long.MaxValue)
      .set(WORKER_DISK_MONITOR_ENABLED, false)
      .set(WORKER_GRACEFUL_SHUTDOWN_ENABLED, true)
      .set(WORKER_GRACEFUL_SHUTDOWN_RECOVER_PATH, root.resolve("db").toString)
    val initialize = MemoryManager.instance() == null
    val bytes = Array.fill[Byte](1024)(42)
    try {
      val manager = spy(new StorageManager(conf, new WorkerSource(conf)))
      try {
        manager.localDisksSnapshot().foreach(_.setUsableSpace(Long.MaxValue))
        if (initialize) MemoryManager.initialize(conf, manager, null)
        val old = localWriter(manager, "app", PartitionType.REDUCE)
        assert(old.close() == 0)
        val info = old.getDiskFileInfo
        // Register a new writer after expiry detaches the old map but before cleanup returns.
        Mockito.doAnswer(new Answer[java.lang.Boolean] {
          override def answer(invocation: InvocationOnMock): java.lang.Boolean = {
            val result = invocation.callRealMethod().asInstanceOf[java.lang.Boolean]
            val writer = localWriter(manager, "app", PartitionType.REDUCE, id = 1)
            val data = Unpooled.wrappedBuffer(bytes)
            assert(writer.tryIncrementPendingWrites())
            try writer.write(data)
            finally data.release()
            assert(writer.close() == bytes.length)
            // A checkpoint of the replacement may already be durable when expiry resumes.
            manager.saveAllCommittedFileInfosToDB()
            result
          }
        }).when(manager).cleanFileInternal("app-1", info, failOnHdfsDeleteError = false)
        manager.cleanupExpiredShuffleKey(manager.shuffleKeySet())
        val current = manager.getFileInfo("app-1", "1-0-0")
        assert(current != null)
        manager.notifyFileInfoCommitted("app-1", "0-0-0", info)
        val committed = manager.committedFileInfos.get("app-1")
        assert(committed.keySet().asScala == Set("1-0-0"))
        assert(committed.get("1-0-0") eq current)
        // Do not let the final shutdown flush repair an erroneously deleted DB entry.
        manager.committedFileInfos.clear()
      } finally manager.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)

      val restarted = new StorageManager(conf, new WorkerSource(conf))
      try {
        assert(restarted.getFileInfo("app-1", "0-0-0") == null)
        val current = restarted.getFileInfo("app-1", "1-0-0").asInstanceOf[DiskFileInfo]
        assert(current != null)
        assert(Files.readAllBytes(current.getFile.toPath).sameElements(bytes))
      } finally restarted.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
    } finally {
      if (initialize && MemoryManager.instance() != null) {
        MemoryManager.instance().close()
        MemoryManager.reset()
      }
      JavaUtils.deleteRecursively(root.toFile)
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
      when(tier.fileInfo).thenReturn(fileInfo)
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
        assert(manager.shuffleKeySet().isEmpty)
        assert(manager.committedFileInfos.isEmpty)
      } finally {
        finishClose.countDown()
        pool.shutdownNow()
        pool.awaitTermination(30, TimeUnit.SECONDS)
      }
    }
  }

  test("memory pressure closes S3 and OSS files it cannot flush only while pushes are paused") {
    withDiskFile(gracefulShutdown = false) { (manager, _, _) =>
      def writer(unflushable: Boolean): PartitionDataWriter = {
        val w = Mockito.mock(classOf[PartitionDataWriter])
        Mockito.when(w.holdsUnflushablePart).thenReturn(unflushable)
        Mockito.when(w.sealIfUnflushable()).thenReturn(true)
        w
      }
      val s3 = writer(unflushable = true)
      val oss = writer(unflushable = true)
      val flushable = writer(unflushable = false)
      val hdfs = writer(unflushable = true)
      manager.s3Writers.put("s3", s3)
      manager.s3Writers.put("flushable", flushable)
      manager.ossWriters.put("oss", oss)
      manager.hdfsWriters.put("hdfs", hdfs)
      @volatile var paused = false
      manager.pushesPaused = () => paused
      try {
        manager.onTrim()
        Seq(s3, oss, flushable, hdfs).foreach(w => Mockito.verify(w).flushOnMemoryPressure())
        Seq(s3, oss).foreach(w => Mockito.verify(w, Mockito.never()).sealIfUnflushable())

        // Paused pushes cannot fill a buffer below the minimum part size, so closing frees it.
        paused = true
        manager.onTrim()
        Seq(s3, oss).foreach(w => Mockito.verify(w, Mockito.timeout(5000)).sealIfUnflushable())
        Seq(flushable, hdfs).foreach(w => Mockito.verify(w, Mockito.never()).sealIfUnflushable())
      } finally {
        manager.s3Writers.clear()
        manager.ossWriters.clear()
        manager.hdfsWriters.clear()
      }
    }
  }

  test("updateDiskInfosWithDiskReserveSize") {
    // reserve size set to 5g
    val conf = new CelebornConf().set(WORKER_DISK_RESERVE_SIZE, Utils.byteStringAsBytes("5g"))
    val storageManager = new StorageManager(conf, new WorkerSource(conf))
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

  test("disk reserve uses the same physical capacity snapshot as usable space") {
    val conf = new CelebornConf()
      .set(WORKER_DISK_RESERVE_SIZE, Utils.byteStringAsBytes("20g"))
      .set(WORKER_DISK_RESERVE_RATIO, 0.25)
    val storageManager = new StorageManager(conf, new WorkerSource(conf))
    try {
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
    } finally {
      storageManager.close(CelebornExitKind.EXIT_IMMEDIATELY)
    }
  }

  test("[CELEBORN-2310] Ensure createFile rejected with disks are full, but status is HEALTHY") {
    val conf = new CelebornConf().set(WORKER_DISK_RESERVE_SIZE, Utils.byteStringAsBytes("5g")).set(
      WORKER_STORAGE_DIRS,
      Seq("/"))
    val storageManager = new StorageManager(conf, new WorkerSource(conf))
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
      val expiredShuffles = new util.HashSet(Seq(shuffleKey).asJava)
      when(fs.exists(expired.getDfsPath)).thenAnswer { (_: InvocationOnMock) =>
        storageManager.cleanupExpiredShuffleKey(expiredShuffles)
        true
      }
      intercept[IOException](storageManager.cleanFile(shuffleKey, "1-0-1"))
      verify(fs).delete(expired.getDfsPath.getParent, true)
    } finally {
      StorageManager.hadoopFs = hadoopFsBefore
      FileUtils.deleteDirectory(hdfsDir.toFile)
    }
  }

  test("disk writer destinations require one component per application and file name") {
    withDiskFile(gracefulShutdown = false) { (manager, _, _) =>
      val location = genPartitionLocation(0, Array(0L))
      for {
        storage <- Seq(
          StorageInfo.Type.HDD,
          StorageInfo.Type.HDFS,
          StorageInfo.Type.S3,
          StorageInfo.Type.OSS)
        (app, file) <- Seq(("app/child", "part"), ("app", "part/child"), ("app", "scheme:part"))
      } {
        intercept[IllegalArgumentException] {
          manager.createDiskFile(
            location,
            app,
            1,
            file,
            UserIdentifier("tenant", "user"),
            PartitionType.REDUCE,
            partitionSplitEnabled = false,
            overrideStorageType = storage)
        }
      }
      intercept[IllegalArgumentException](manager.ensureS3DirectoryForShuffleKey("app/child", 1))
    }
  }

  test("a failed local writer initialization leaves no writer in disk usage accounting") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, conf) =>
      conf.set(CelebornConf.WORKER_COMMIT_FILES_FSYNC.key, "invalid")
      val error = intercept[CelebornIOException] {
        localWriter(manager, "retry", PartitionType.MAP)
      }
      assert(error.getCause.isInstanceOf[IllegalArgumentException])
      manager.updateDiskInfos()
      assert(manager.workingDirWriters.values().asScala.forall(_.isEmpty))

      conf.set(CelebornConf.WORKER_COMMIT_FILES_FSYNC, false)
      assert(localWriter(manager, "retry", PartitionType.MAP).close() == 0)
    }
  }

  test("disk usage skips writers until their local tier is installed") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, _) =>
      val disk = manager.localDisksSnapshot().head
      disk.configuredUsableSpace = 4096L
      val stats = spy(manager)
      doReturn((1L << 40, 1L << 40)).when(stats).getFileSystemReportedSpace(any)
      val samples = mutable.ArrayBuffer.empty[Long]
      // Sample after registration, before construction or eviction installs the local tier.
      manager.workingDirWriters.put(
        disk.dirs.head,
        new ConcurrentHashMap[String, PartitionDataWriter] {
          override def put(path: String, writer: PartitionDataWriter): PartitionDataWriter = {
            val previous = super.put(path, writer)
            stats.updateDiskInfos()
            samples += disk.actualUsableSpace
            previous
          }
        })

      def commit(writer: PartitionDataWriter): Unit = {
        val data = Unpooled.wrappedBuffer(new Array[Byte](1024))
        assert(writer.tryIncrementPendingWrites())
        try writer.write(data)
        finally data.release()
        assert(writer.close() == 1024)
      }
      commit(localWriter(manager, "first", PartitionType.REDUCE))
      val memory = withMemoryStorage {
        localWriter(manager, "second", PartitionType.REDUCE, memory = true)
      }
      commit(memory)
      memory.evict(false)
      assert(samples == Seq(4096L, 3072L))
      stats.updateDiskInfos()
      assert(disk.actualUsableSpace == 2048L)
    }
  }

  test("an existing MAP index survives writer initialization failure") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, info, _) =>
      val root = info.getFile.getParentFile.getParentFile.getParentFile.toPath
      val location = genPartitionLocation(0, Array(0L))
      location.getStorageInfo.availableStorageTypes = StorageInfo.LOCAL_DISK_MASK
      for (segment <- Seq(false, true)) {
        val app = s"map-$segment"
        val shuffleDir = Files.createDirectories(root.resolve(app).resolve("1"))
        val data = shuffleDir.resolve(location.getFileName)
        val index = shuffleDir.resolve(Utils.getIndexFilePath(location.getFileName))
        val original = Array[Byte](3, 4, 5)
        Files.write(index, original)
        val error = intercept[IOException] {
          manager.createPartitionDataWriter(
            app,
            1,
            location,
            Long.MaxValue,
            PartitionSplitMode.HARD,
            PartitionType.MAP,
            rangeReadFilter = false,
            UserIdentifier("tenant", "user"),
            partitionSplitEnabled = false,
            isSegmentGranularityVisible = segment)
        }
        assert(error.getCause.isInstanceOf[FileAlreadyExistsException])
        assert(!Files.exists(data))
        assert(Files.readAllBytes(index).sameElements(original))
        assert(manager.getFileInfo(Utils.makeShuffleKey(app, 1), location.getFileName) == null)
      }
    }
  }

  // Other suites can initialize the shared memory manager with memory storage disabled.
  private def withMemoryStorage[T](create: => T): T = {
    val memory = mock[MemoryManager]
    when(memory.memoryFileStorageAvailable()).thenReturn(true)
    val singleton = Mockito.mockStatic(classOf[MemoryManager])
    try {
      singleton.when[MemoryManager](() => MemoryManager.instance()).thenReturn(memory)
      create
    } finally singleton.close()
  }

  private def localWriter(
      manager: StorageManager,
      appId: String,
      kind: PartitionType,
      segment: Boolean = false,
      id: Int = 0,
      memory: Boolean = false): PartitionDataWriter = {
    val location = localSlotLocation(id)
    if (memory) location.getStorageInfo.availableStorageTypes |= StorageInfo.MEMORY_MASK
    manager.createPartitionDataWriter(
      appId,
      1,
      location,
      Long.MaxValue,
      PartitionSplitMode.HARD,
      kind,
      rangeReadFilter = false,
      UserIdentifier("tenant", "user"),
      partitionSplitEnabled = false,
      isSegmentGranularityVisible = segment)
  }

  test(
    "a critical error during registration rejects a new writer and preserves an eviction source") {
    withDiskFile(gracefulShutdown = true, initializeMemoryManager = true) { (manager, _, _) =>
      val disk = manager.localDisksSnapshot().head
      val memory = withMemoryStorage {
        localWriter(manager, "evict", PartitionType.REDUCE, memory = true)
      }
      val data = Unpooled.wrappedBuffer(Array.fill[Byte](1024)(5))
      assert(memory.tryIncrementPendingWrites())
      try memory.write(data)
      finally data.release()
      assert(memory.close() == 1024)

      val field = classOf[StorageManager].getDeclaredField("deviceMonitor")
      field.setAccessible(true)
      val original = field.get(manager)
      val monitor = mock[DeviceMonitor]
      Mockito.doAnswer { invocation: InvocationOnMock =>
        val writer = invocation.getArgument[PartitionDataWriter](0)
        disk.setStatus(DiskStatus.CRITICAL_ERROR)
        writer.notifyError(disk.mountPoint, DiskStatus.CRITICAL_ERROR)
        null
      }.when(monitor).registerFileWriter(any[PartitionDataWriter], any[String])
      try {
        field.set(manager, monitor)
        val writer = localWriter(manager, "new", PartitionType.REDUCE)
        assert(writer.getException != null && !writer.tryIncrementPendingWrites())
        intercept[AlreadyClosedException](writer.close())
        assert(!manager.committedFileInfos.containsKey("new-1"))

        disk.setStatus(DiskStatus.HEALTHY)
        intercept[CelebornIOException](memory.evict(false))
        assert(
          memory.getException == null && memory.getCurrentFileInfo.isInstanceOf[MemoryFileInfo])
        assert(!manager.committedFileInfos.containsKey("evict-1"))
      } finally {
        field.set(manager, original)
        disk.setStatus(DiskStatus.HEALTHY)
      }
      memory.evict(false)
      assert(localTier(memory).committed && memory.getDiskFileInfo.getFile.length() == 1024)
    }
  }

  test("slot destruction stops memory writes and waits for an eviction already in progress") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, _) =>
      val idle = withMemoryStorage {
        localWriter(manager, "idle", PartitionType.REDUCE, memory = true)
      }
      assert(idle.prepareForSlotDestroy() == null)
      assert(!idle.tryIncrementPendingWrites())
      idle.evict(true)
      idle.evict(false)
      assert(idle.getDiskFileInfo == null)
      intercept[AlreadyClosedException](idle.close())

      val writer = withMemoryStorage {
        localWriter(manager, "moving", PartitionType.REDUCE, memory = true)
      }
      val executor = Executors.newSingleThreadExecutor()
      try {
        val root = manager.healthyLocalWorkingDirs().head
        val (eviction, done) = manager.localFileLocks.shuffle(root, "moving", 1).withCleanup {
          val pending = submitUntilBlocked(executor)(writer.evict(true))
          val signal = writer.prepareForSlotDestroy()
          assert(signal != null && !signal.isDone && !writer.tryIncrementPendingWrites())
          (pending, signal)
        }
        eviction.get(5, TimeUnit.SECONDS)
        done.get(5, TimeUnit.SECONDS)
        assert(writer.getDiskFileInfo != null)
        intercept[AlreadyClosedException](writer.close())
      } finally executor.shutdownNow()
    }
  }

  test("lazy open and destroy preserve a replacement file") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, _) =>
      val writer = localWriter(manager, "replace", PartitionType.REDUCE)
      val path = writer.getDiskFileInfo.getFile.toPath
      val data = Unpooled.wrappedBuffer(Array.fill[Byte](1024)(5))
      assert(writer.tryIncrementPendingWrites())
      try writer.write(data)
      finally data.release()
      Files.move(path, path.resolveSibling("old"))
      val replacement = Array.fill[Byte](2048)(8)
      Files.write(path, replacement)
      intercept[IOException](writer.close())
      writer.destroy(new IOException("failed close"))
      assert(Files.readAllBytes(path).sameElements(replacement))
    }
  }

  private def currentTier(writer: PartitionDataWriter): TierWriterBase = {
    val field = classOf[PartitionDataWriter].getDeclaredField("currentTierWriter")
    field.setAccessible(true)
    field.get(writer).asInstanceOf[TierWriterBase]
  }

  private def localTier(writer: PartitionDataWriter): LocalTierWriter =
    currentTier(writer).asInstanceOf[LocalTierWriter]

  private def flushBlock(writer: PartitionDataWriter)(beforeWrite: => Unit): Unit = {
    val buffer = new CompositeByteBuf(UnpooledByteBufAllocator.DEFAULT, false, 16) {
      override def nioBuffers(): Array[ByteBuffer] = {
        val buffers = super.nioBuffers()
        beforeWrite
        buffers
      }
    }
    localTier(writer).swapFlushBuffer(buffer)
    val data = Unpooled.wrappedBuffer(Array.fill[Byte](1024)(5))
    assert(writer.tryIncrementPendingWrites())
    try writer.write(data)
    finally data.release()
    writer.flush()
  }

  test("a flush timeout releases the writer before the running flush finishes") {
    checkRunningFlush(timeout = true)
  }

  test("direct rollback waits for a running flush before reusing the name") {
    checkRunningFlush(timeout = false)
  }

  test("rollback skips a queued data flush after the final MAP index write fails") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, _) =>
      val blocker = localWriter(manager, "blocker", PartitionType.REDUCE)
      val flusher = localTier(blocker).getFlusher()
      // Advance the round-robin selection so both writers use the same queue.
      (1 until flusher.threadCount).foreach(_ => flusher.getWorkerIndex)
      val writer = localWriter(manager, "queued", PartitionType.MAP)
      val tier = localTier(writer)
      val flushing = new CountDownLatch(1)
      val resume = new CountDownLatch(1)
      val failure =
        try {
          flushBlock(blocker) {
            flushing.countDown()
            assert(resume.await(20, TimeUnit.SECONDS))
          }
          assert(flushing.await(10, TimeUnit.SECONDS))
          val handler = writer.getMetaHandler.asInstanceOf[MapPartitionMetaHandler]
          handler.pushDataHandShake(2, 32)
          writeMapRegion(writer, handler, 0)
          handler.handleEvent(PbRegionFinish.newBuilder().build())
          handler.indexChannel.close()
          val error = intercept[ClosedChannelException](writer.close())
          assert(writer.getException eq error)
          assert(tier.notifier.numPendingFlushes.get() == 1)
          manager.cleanFile("queued-1", "0-0-0")
          error
        } finally resume.countDown()
      Eventually.eventually(Eventually.timeout(Span(10000, Millis))) {
        assert(tier.notifier.numPendingFlushes.get() == 0)
      }
      assert(writer.getException eq failure)
      assert(!writer.getDiskFileInfo.getFile.exists())
    }
  }

  test("rollback after a flush timeout does not wait for the final size lookup") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, _) =>
      val writer = localWriter(manager, "snapshot", PartitionType.REDUCE)
      val tier = localTier(writer)
      val file = writer.getDiskFileInfo.getFile
      val flushing = new CountDownLatch(1)
      val resume = new CountDownLatch(1)
      val lookup = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val executor = Executors.newSingleThreadExecutor()
      try {
        val (real, channel) = mockFlushedChannel(writer)
        Mockito.doAnswer { _: InvocationOnMock =>
          lookup.countDown()
          assert(release.await(20, TimeUnit.SECONDS))
          real.size()
        }.when(channel).size()
        flushBlock(writer) {
          flushing.countDown()
          assert(resume.await(20, TimeUnit.SECONDS))
        }
        assert(flushing.await(10, TimeUnit.SECONDS))
        tier.writerCloseTimeoutMs = 100
        assert(intercept[IOException](writer.close()).getMessage.contains("timeout"))
        resume.countDown()
        assert(lookup.await(10, TimeUnit.SECONDS))
        executor.submit(new Runnable {
          override def run(): Unit = manager.cleanFile("snapshot-1", "0-0-0")
        }).get(5, TimeUnit.SECONDS)
        assert(real.isOpen && file.isFile)
        release.countDown()
        Eventually.eventually(Eventually.timeout(Span(10000, Millis))) {
          assert(!real.isOpen && !file.exists() && manager.undeletedDiscardedFiles.isEmpty)
        }
      } finally {
        resume.countDown()
        release.countDown()
        executor.shutdownNow()
      }
    }
  }

  test("ordinary rollback releases the writer while another partition holds the shuffle lock") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, _) =>
      val writer = localWriter(manager, "ordinary", PartitionType.REDUCE)
      val file = writer.getDiskFileInfo.getFile
      val root = manager.healthyLocalWorkingDirs().head
      val executor = Executors.newSingleThreadExecutor()
      try {
        manager.localFileLocks.shuffle(root, "ordinary", 1).withFiles {
          executor.submit(new Runnable {
            override def run(): Unit = manager.cleanFile("ordinary-1", "0-0-0")
          }).get(5, TimeUnit.SECONDS)
          assert(writer.isClosed && file.isFile)
          assert(manager.undeletedDiscardedFiles.containsKey(file.getPath))
        }
        val next = localWriter(manager, "ordinary", PartitionType.REDUCE)
        assert(next.getDiskFileInfo.getFile == file && manager.undeletedDiscardedFiles.isEmpty)
      } finally {
        executor.shutdownNow()
      }
    }
  }

  test("stalled snapshots do not block device notifications, slot cleanup or buffer release") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, conf) =>
      val other = localWriter(manager, "second", PartitionType.REDUCE)
      val buffer = Unpooled.directBuffer(1024).writeZero(1024)
      assert(other.tryIncrementPendingWrites())
      try other.write(buffer)
      finally buffer.release()
      assert(buffer.refCnt() == 1)
      val root = manager.healthyLocalWorkingDirs().head
      val disk = manager.localDisksSnapshot().head
      val device = new ObservedDevice(disk.deviceInfo, conf, new WorkerSource(conf))
      device.diskInfos.put(disk.mountPoint, disk)
      device.addObserver(manager)
      val executor = Executors.newSingleThreadExecutor()
      val lookup = new CountDownLatch(2)
      val release = new CountDownLatch(1)
      val writers =
        (0 until 2).map(id => localWriter(manager, "idle", PartitionType.REDUCE, id = id))
      val stalled = writers.map { writer =>
        device.addObserver(writer)
        val (real, channel) = mockFlushedChannel(writer)
        Mockito.doAnswer { _: InvocationOnMock =>
          assert(!Thread.holdsLock(writer))
          lookup.countDown()
          assert(release.await(20, TimeUnit.SECONDS))
          real.size()
        }.when(channel).size()
        (writer.getDiskFileInfo.getFile, real)
      }
      try {
        manager.localFileLocks.shuffle(root, "idle", 1).withFiles {
          // Slot cleanup wins the race for one writer. The deferred task wins for the other.
          writers.head.synchronized {
            executor.submit(new Runnable {
              override def run(): Unit =
                device.notifyObserversOnError(List(disk.mountPoint), DiskStatus.CRITICAL_ERROR)
            }).get(5, TimeUnit.SECONDS)
            manager.cleanFile("idle-1", stalled.head._1.getName)
          }
          assert(lookup.await(5, TimeUnit.SECONDS))
          val otherMount = new CountDownLatch(1)
          manager.deferClose("/other", () => otherMount.countDown())
          assert(otherMount.await(5, TimeUnit.SECONDS))
          other.notifyError(disk.mountPoint, DiskStatus.CRITICAL_ERROR)
          assert(other.isClosed && !other.tryIncrementPendingWrites())
          manager.storageScheduler.submit(new Runnable {
            override def run(): Unit = manager.cleanupExpiredAppDirs(0L)
          }).get(5, TimeUnit.SECONDS)
          Eventually.eventually(Eventually.timeout(Span(5000, Millis))) {
            assert(buffer.refCnt() == 0)
            assert(manager.undeletedDiscardedFiles.containsKey(other.getFilePath))
          }
          executor.submit(new Runnable {
            override def run(): Unit = {
              manager.cleanFile("idle-1", stalled.last._1.getName)
              device.notifyObserversOnHealthy(disk.mountPoint)
            }
          }).get(5, TimeUnit.SECONDS)
          stalled.foreach { case (file, real) =>
            assert(real.isOpen && file.isFile)
            assert(!manager.undeletedDiscardedFiles.containsKey(file.getPath))
          }
          release.countDown()
          Eventually.eventually(Eventually.timeout(Span(10000, Millis))) {
            stalled.foreach { case (file, real) =>
              assert(!real.isOpen && manager.undeletedDiscardedFiles.containsKey(file.getPath))
            }
          }
        }
      } finally {
        release.countDown()
        if (!disk.isHealthy) device.notifyObserversOnHealthy(disk.mountPoint)
        executor.shutdownNow()
      }
      manager.cleanFile("second-1", "0-0-0")
      localWriter(manager, "second", PartitionType.REDUCE)
      stalled.zipWithIndex.foreach { case ((file, _), id) =>
        val next = localWriter(manager, "idle", PartitionType.REDUCE, id = id)
        assert(next.getDiskFileInfo.getFile == file)
      }
      assert(manager.undeletedDiscardedFiles.isEmpty)
    }
  }

  test("device errors do not wait for a writer or roll back its successful commit") {
    withDiskFile(gracefulShutdown = true, initializeMemoryManager = true) { (manager, _, _) =>
      val disk = manager.localDisksSnapshot().head
      val executor = Executors.newSingleThreadExecutor()
      try {
        for (commit <- Seq(false, true)) {
          val app = s"busy-$commit"
          val writer = localWriter(manager, app, PartitionType.REDUCE)
          val file = writer.getDiskFileInfo.getFile
          val (real, channel) = mockFlushedChannel(writer)
          def notifyDevice(): Unit = executor.submit(new Runnable {
            override def run(): Unit =
              writer.notifyError(disk.mountPoint, DiskStatus.CRITICAL_ERROR)
          }).get(5, TimeUnit.SECONDS)
          if (commit) {
            Mockito.doAnswer { _: InvocationOnMock =>
              disk.setStatus(DiskStatus.CRITICAL_ERROR)
              notifyDevice()
              real.size()
            }.when(channel).size()
            try assert(writer.close() > 0)
            finally disk.setStatus(DiskStatus.HEALTHY)
            assert(file.exists() && localTier(writer).committed && writer.getException == null)
            manager.cleanFile(s"$app-1", file.getName)
            assert(!file.exists())
          } else {
            writer.synchronized {
              notifyDevice()
              assert(writer.isClosed && !writer.tryIncrementPendingWrites())
            }
            Eventually.eventually(Eventually.timeout(Span(5000, Millis))) {
              assert(!real.isOpen && !file.exists())
            }
          }
        }
      } finally executor.shutdownNow()
    }
  }

  test("critical disk error notification does not wait for a running flush") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, conf) =>
      val writer = localWriter(manager, "device", PartitionType.REDUCE)
      val tier = localTier(writer)
      val file = writer.getDiskFileInfo.getFile
      val disk = manager.localDisksSnapshot().head
      // Only the reported mount changes status, but the error affects this entire device.
      val other = new DiskInfo("/other", Nil, disk.deviceInfo, conf)
      val device = new ObservedDevice(disk.deviceInfo, conf, new WorkerSource(conf))
      manager.diskInfos.put(other.mountPoint, other)
      device.diskInfos.put(other.mountPoint, other)
      device.addObserver(writer)
      val flushing = new CountDownLatch(1)
      val resume = new CountDownLatch(1)
      val executor = Executors.newSingleThreadExecutor()
      try {
        flushBlock(writer) {
          flushing.countDown()
          assert(resume.await(20, TimeUnit.SECONDS))
        }
        assert(flushing.await(10, TimeUnit.SECONDS))
        val notification = executor.submit(new Runnable {
          override def run(): Unit =
            device.notifyObserversOnError(List(other.mountPoint), DiskStatus.CRITICAL_ERROR)
        })
        notification.get(5, TimeUnit.SECONDS)
        assert(writer.getException != null && file.isFile)
        resume.countDown()
        Eventually.eventually(Eventually.timeout(Span(10000, Millis))) {
          assert(tier.notifier.numPendingFlushes.get() == 0)
          assert(!file.exists() && manager.undeletedDiscardedFiles.isEmpty)
        }
      } finally {
        resume.countDown()
        manager.diskInfos.remove(other.mountPoint)
        executor.shutdownNow()
      }
    }
  }

  private def checkRunningFlush(timeout: Boolean): Unit = {
    withDiskFile(gracefulShutdown = true, initializeMemoryManager = true) { (manager, _, _) =>
      val writer = localWriter(manager, "active", PartitionType.REDUCE)
      val tier = localTier(writer)
      if (timeout) tier.writerCloseTimeoutMs = 50
      val file = writer.getDiskFileInfo.getFile
      val flushing = new CountDownLatch(1)
      val resume = new CountDownLatch(1)
      val executor = Executors.newSingleThreadExecutor()
      try {
        flushBlock(writer) {
          flushing.countDown()
          assert(resume.await(20, TimeUnit.SECONDS))
        }
        assert(flushing.await(10, TimeUnit.SECONDS))
        if (timeout) {
          val close = executor.submit(new Callable[IOException] {
            override def call(): IOException = intercept[IOException](writer.close())
          })
          assert(close.get(5, TimeUnit.SECONDS).getMessage.contains("timeout"))
          assert(!tier.committed && !manager.committedFileInfos.containsKey("active-1"))
          manager.cleanFile("active-1", "0-0-0")
          assert(file.isFile)
          val root = manager.healthyLocalWorkingDirs().head
          manager.localFileLocks.shuffle(root, "active", 1).withCleanup {
            resume.countDown()
            // The shared flusher must finish while deletion is still blocked.
            Eventually.eventually(Eventually.timeout(Span(10000, Millis))) {
              assert(tier.notifier.numPendingFlushes.get() == 0)
            }
            assert(file.isFile)
          }
          Eventually.eventually(Eventually.timeout(Span(10000, Millis))) {
            assert(!file.exists() && manager.undeletedDiscardedFiles.isEmpty)
          }
        } else {
          val rollback = executor.submit(new Runnable {
            override def run(): Unit = manager.cleanFile("active-1", "0-0-0")
          })
          Eventually.eventually(Eventually.timeout(Span(10000, Millis))) {
            assert(writer.getException != null)
          }
          assert(!rollback.isDone && file.isFile)
          resume.countDown()
          rollback.get(10, TimeUnit.SECONDS)
          assert(!file.exists())
        }
        assert(!tier.committed && !manager.committedFileInfos.containsKey("active-1"))
        assert(manager.undeletedDiscardedFiles.isEmpty)
        val next = localWriter(manager, "active", PartitionType.REDUCE)
        assert(next.getDiskFileInfo.getFile == file && file.length() == 0L)
      } finally {
        resume.countDown()
        executor.shutdownNow()
      }
    }
  }

  test("an interrupted flush does not stall another partition on the same queue") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, _) =>
      val first = localWriter(manager, "first", PartitionType.REDUCE)
      val tier = localTier(first)
      val flusher = tier.getFlusher()
      // Advance the round-robin selection so both writers use the same queue.
      (1 until flusher.threadCount).foreach(_ => flusher.getWorkerIndex)
      val next = localWriter(manager, "next", PartitionType.REDUCE)
      flushBlock(first) { Thread.currentThread().interrupt() }
      flushBlock(next) {}
      Eventually.eventually(Eventually.timeout(Span(5000, Millis))) {
        assert(first.getException.isInstanceOf[ClosedByInterruptException])
        assert(tier.notifier.numPendingFlushes.get() == 0)
        assert(localTier(next).notifier.numPendingFlushes.get() == 0)
      }
      assert(next.close() == 1024)
      val bytes = Files.readAllBytes(next.getDiskFileInfo.getFile.toPath)
      assert(bytes.sameElements(Array.fill[Byte](1024)(5)))
    }
  }

  test("rollback of an interrupted write removes only the original partial file") {
    for (replace <- Seq(false, true)) {
      withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, _) =>
        val writer = localWriter(manager, "interrupted", PartitionType.REDUCE)
        val file = writer.getDiskFileInfo.getFile
        flushBlock(writer) {}
        Eventually.eventually(Eventually.timeout(Span(10000, Millis))) {
          assert(file.length() == 1024)
        }
        flushBlock(writer) { Thread.currentThread().interrupt() }
        Eventually.eventually(Eventually.timeout(Span(10000, Millis))) {
          assert(writer.getException.isInstanceOf[ClosedByInterruptException])
        }
        val replacement = Array[Byte](4, 5, 6)
        if (replace) {
          Files.move(file.toPath, file.toPath.resolveSibling("original"))
          Files.write(file.toPath, replacement)
        }
        manager.cleanFile("interrupted-1", "0-0-0")
        assert(manager.undeletedDiscardedFiles.isEmpty)
        if (replace) assert(Files.readAllBytes(file.toPath).sameElements(replacement))
        else {
          assert(!file.exists())
          assert(localWriter(
            manager,
            "interrupted",
            PartitionType.REDUCE).getDiskFileInfo.getFile == file)
        }
      }
    }
  }

  test("close rejects a truncated file but rollback can still remove it") {
    withDiskFile(gracefulShutdown = true, initializeMemoryManager = true) { (manager, _, _) =>
      val writer = localWriter(manager, "short", PartitionType.REDUCE)
      val file = writer.getDiskFileInfo.getFile
      flushBlock(writer) {}
      Eventually.eventually(Eventually.timeout(Span(10000, Millis))) {
        assert(file.length() == 1024)
      }
      Files.write(file.toPath, Array[Byte](1, 2, 3))
      intercept[IOException](writer.close())
      assert(!manager.committedFileInfos.containsKey("short-1"))
      writer.destroy(new IOException("failed commit"))
      assert(!file.exists())
    }
  }

  test("close cannot publish a data file replaced after an earlier flush") {
    withDiskFile(gracefulShutdown = true, initializeMemoryManager = true) { (manager, _, _) =>
      val writer = localWriter(manager, "flushed", PartitionType.REDUCE)
      val path = writer.getDiskFileInfo.getFile.toPath
      val data = Unpooled.wrappedBuffer(Array.fill[Byte](1024)(5))
      assert(writer.tryIncrementPendingWrites())
      try writer.write(data)
      finally data.release()
      writer.flush()
      Eventually.eventually(Eventually.timeout(Span(10000, Millis))) {
        assert(Files.size(path) == 1024)
      }
      Files.move(path, path.resolveSibling("original"))
      val replacement = Array[Byte](1, 2, 3)
      Files.write(path, replacement)
      intercept[IOException](writer.close())
      assert(!manager.committedFileInfos.containsKey("flushed-1"))
      writer.destroy(new IOException("failed close"))
      assert(Files.readAllBytes(path).sameElements(replacement))
    }
  }

  test("an empty writer cannot commit a missing reservation for recovery") {
    withDiskFile(gracefulShutdown = true, initializeMemoryManager = true) { (manager, _, _) =>
      val writer = localWriter(manager, "empty", PartitionType.REDUCE)
      val path = writer.getDiskFileInfo.getFile.toPath
      Files.delete(path)
      intercept[NoSuchFileException](writer.close())
      assert(!Files.exists(path))
      assert(!manager.committedFileInfos.containsKey("empty-1"))
    }
  }

  test("MAP writers require both files for commit and always close the index") {
    withDiskFile(gracefulShutdown = true, initializeMemoryManager = true) { (manager, _, _) =>
      for (segment <- Seq(false, true); missing <- Seq("none", "data", "index")) {
        val app = s"index-$segment-$missing"
        val writer = localWriter(manager, app, PartitionType.MAP, segment)
        val handler = writer.getMetaHandler.asInstanceOf[MapPartitionMetaHandler]
        handler.pushDataHandShake(2, 32)
        if (segment) {
          handler.handleEvent(
            PbSegmentStart.newBuilder().setSubPartitionId(0).setSegmentId(0).build())
        }
        val data = Unpooled.buffer(32).writeZero(12).writeInt(16).writeZero(16)
        assert(writer.tryIncrementPendingWrites())
        try writer.write(data)
        finally data.release()
        if (missing != "none") {
          val info = writer.getDiskFileInfo
          Files.delete(if (missing == "data") info.getFile.toPath
          else new File(info.getIndexPath).toPath)
          intercept[NoSuchFileException](writer.close())
          assert(!manager.committedFileInfos.containsKey(s"$app-1"))
        } else {
          assert(writer.close() == 32)
        }
        assert(!handler.indexChannel.isOpen)
      }
    }
  }

  private def mockFlushedChannel(writer: PartitionDataWriter): (FileChannel, FileChannel) = {
    flushBlock(writer) {}
    mockDataChannel(writer)
  }

  private def mockDataChannel(writer: PartitionDataWriter): (FileChannel, FileChannel) = {
    val tier = localTier(writer)
    Eventually.eventually(Eventually.timeout(Span(10000, Millis))) {
      assert(tier.notifier.numPendingFlushes.get() == 0)
    }
    val field = classOf[LocalTierWriter].getDeclaredField("channel")
    field.setAccessible(true)
    val real = field.get(tier).asInstanceOf[FileChannel]
    val channel = Mockito.mock(
      classOf[FileChannel],
      org.mockito.AdditionalAnswers.delegatesTo[FileChannel](real))
    field.set(tier, channel)
    (real, channel)
  }

  test("a local fsync failure closes the channel and prevents publication") {
    withDiskFile(gracefulShutdown = true, initializeMemoryManager = true) { (manager, _, conf) =>
      conf.set("celeborn.worker.commitFiles.fsync", "true")
      val writer = localWriter(manager, "sync", PartitionType.REDUCE)
      val (real, channel) = mockFlushedChannel(writer)
      val failure = new IOException("fsync failure")
      Mockito.doThrow(failure).when(channel).force(false)
      assert(intercept[IOException](writer.close()) eq failure)
      assert(!real.isOpen && !localTier(writer).committed)
      assert(!manager.committedFileInfos.containsKey("sync-1"))
    }
  }

  test("rollback after an interrupted fsync preserves only a replacement") {
    checkFailedClose(interrupt = true, fsync = true)
  }

  test("rollback after an interrupted size lookup preserves only a replacement") {
    checkFailedClose(interrupt = true)
  }

  test("rollback after a transient lookup failure only removes an identifiable file") {
    checkFailedClose(interrupt = false)
  }

  test("a failed lookup on a quick close leaves the file for shuffle expiry") {
    withDiskFile(gracefulShutdown = true, initializeMemoryManager = true) { (manager, _, _) =>
      val writer = localWriter(manager, "quick", PartitionType.REDUCE)
      val file = writer.getDiskFileInfo.getFile.toPath
      val tier = localTier(writer)
      // Keep the write distinct from creation so equal timestamps cannot mask the age check.
      val writeMillis = Files.getLastModifiedTime(file).toMillis + 1
      flushBlock(writer) {}
      Eventually.eventually(Eventually.timeout(Span(10000, Millis))) {
        assert(tier.notifier.numPendingFlushes.get() == 0)
        assert(System.currentTimeMillis() >= writeMillis)
      }
      Files.setLastModifiedTime(file, FileTime.fromMillis(writeMillis))
      closeWithHiddenDirectory(writer)
      assert(!manager.committedFileInfos.containsKey("quick-1"))

      manager.cleanFile("quick-1", "0-0-0")
      assert(manager.getFileInfo("quick-1", "0-0-0") == null)
      assert(manager.undeletedDiscardedFiles.isEmpty)
      def reserve(): DiskFileInfo = manager.createDiskFile(
        localSlotLocation(0),
        "quick",
        1,
        "0-0-0",
        UserIdentifier("tenant", "user"),
        PartitionType.REDUCE,
        partitionSplitEnabled = false)._2
      intercept[FileAlreadyExistsException](reserve())
      assert(Files.readAllBytes(file).sameElements(Array.fill[Byte](1024)(5)))

      manager.cleanupExpiredShuffleKey(new util.HashSet(Seq("quick-1").asJava), cleanDB = false)
      Eventually.eventually(Eventually.timeout(Span(10000, Millis))) {
        assert(Files.notExists(file.getParent))
      }
      assert(reserve().getFile.toPath == file)
    }
  }

  private def closeWithHiddenDirectory(writer: PartitionDataWriter): Unit = {
    // Make the path inaccessible during close even when the test runs as root.
    val dir = writer.getDiskFileInfo.getFile.toPath.getParent
    val hidden = Files.move(dir, dir.resolveSibling("hidden"))
    try intercept[NoSuchFileException](writer.close())
    finally Files.move(hidden, dir)
  }

  private def checkFailedClose(interrupt: Boolean, fsync: Boolean = false): Unit = {
    withDiskFile(gracefulShutdown = true, initializeMemoryManager = true) { (manager, _, conf) =>
      conf.set("celeborn.worker.commitFiles.fsync", fsync.toString)
      for (replace <- Seq(false, true)) {
        val app = s"close-$replace"
        val writer = localWriter(manager, app, PartitionType.REDUCE)
        val file = writer.getDiskFileInfo.getFile.toPath
        if (!interrupt && !replace) {
          // Exercise recovery of a file older than the filesystem timestamp guard.
          TimeUnit.SECONDS.sleep(1)
        }
        val (real, channel) = mockFlushedChannel(writer)
        val attrs = Files.readAttributes(file, classOf[BasicFileAttributes])
        assert(attrs.size() == 1024)
        if (interrupt) {
          if (fsync) interruptForce(real, channel)
          else {
            Mockito.doAnswer { _: InvocationOnMock =>
              Thread.currentThread().interrupt()
              real.size()
            }.when(channel).size()
          }
          try intercept[ClosedByInterruptException](writer.close())
          finally Thread.interrupted()
        } else {
          closeWithHiddenDirectory(writer)
        }
        assert(!real.isOpen && !manager.committedFileInfos.containsKey(s"$app-1"))
        val replacement = Array.fill[Byte](1024)(8)
        if (replace) {
          Files.move(file, file.resolveSibling("original"))
          Files.write(file, replacement)
        }
        manager.cleanFile(s"$app-1", "0-0-0")
        assert(manager.undeletedDiscardedFiles.isEmpty)
        if (replace) assert(Files.readAllBytes(file).sameElements(replacement))
        else if (!interrupt && (attrs.fileKey() == null || attrs.creationTime().toMillis == 0 ||
            attrs.creationTime() == attrs.lastModifiedTime())) {
          // No independent creation time to distinguish a recycled file key.
          assert(Files.size(file) == 1024)
        } else {
          assert(!Files.exists(file))
          assert(localWriter(
            manager,
            app,
            PartitionType.REDUCE).getDiskFileInfo.getFile.toPath == file)
        }
      }
    }
  }

  private def interruptForce(real: FileChannel, channel: FileChannel): Unit = {
    Mockito.doAnswer { _: InvocationOnMock =>
      Thread.currentThread().interrupt()
      real.force(false)
    }.when(channel).force(false)
  }

  private def writeMapRegion(
      writer: PartitionDataWriter,
      handler: MapPartitionMetaHandler,
      region: Int): Unit = {
    handler.handleEvent(
      PbRegionStart.newBuilder().setCurrentRegionIndex(region).setIsBroadcast(true).build())
    val data = Unpooled.buffer(32).writeZero(12).writeInt(16).writeZero(16)
    assert(writer.tryIncrementPendingWrites())
    try writer.write(data)
    finally data.release()
  }

  test("rollback of an interrupted MAP index write only removes the original index") {
    checkInterruptedIndex(interruptSync = false)
  }

  test("the last MAP index write completes pending close and rollback even after interruption") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, _) =>
      val executor = Executors.newSingleThreadExecutor()
      try {
        for (segment <- Seq(false, true); interrupt <- Seq(false, true)) {
          val app = s"concurrent-index-$segment-$interrupt"
          val writer = localWriter(manager, app, PartitionType.MAP, segment)
          val handler = writer.getMetaHandler.asInstanceOf[MapPartitionMetaHandler]
          handler.pushDataHandShake(256, 32)
          if (segment) handler.handleEvent(
            PbSegmentStart.newBuilder().setSubPartitionId(0).setSegmentId(0).build())
          val finish = PbRegionFinish.newBuilder().build()
          writeMapRegion(writer, handler, 0)
          writer.handleEvents(finish)
          val index = new File(writer.getDiskFileInfo.getIndexPath)
          assert(index.length() == 4096)
          writeMapRegion(writer, handler, 1)
          val real = handler.indexChannel
          handler.indexChannel = Mockito.mock(
            classOf[FileChannel],
            org.mockito.AdditionalAnswers.delegatesTo[FileChannel](real))
          def clean(): Unit = {
            executor.submit(new Runnable {
              override def run(): Unit = manager.cleanFile(s"$app-1", "0-0-0")
            }).get(5, TimeUnit.SECONDS)
            assert(manager.undeletedDiscardedFiles.containsKey(writer.getFilePath))
          }
          Mockito.doAnswer { invocation: InvocationOnMock =>
            if (interrupt) Thread.currentThread().interrupt()
            else {
              clean()
              assert(real.isOpen)
            }
            try Int.box(real.write(invocation.getArgument[ByteBuffer](0)))
            catch {
              case error: ClosedByInterruptException =>
                Thread.interrupted()
                // The channel is already closed, but writeIndex has not seen the exception yet.
                clean()
                throw error
            }
          }.when(handler.indexChannel).write(any[ByteBuffer])
          if (interrupt) intercept[ClosedByInterruptException](writer.handleEvents(finish))
          else writer.handleEvents(finish)
          // A same-name creation must not be needed to trigger the retry.
          Eventually.eventually(Eventually.timeout(Span(5000, Millis))) {
            assert(!real.isOpen && !index.exists() && !writer.getDiskFileInfo.getFile.exists())
            assert(!manager.undeletedDiscardedFiles.containsKey(writer.getFilePath))
          }
          val next = localWriter(manager, app, PartitionType.MAP, segment)
          assert(index.length() == 0 && next.close() == 0)
        }
      } finally executor.shutdownNow()
    }
  }

  test("MAP index write and deferred close failures prevent commit but allow retry") {
    withDiskFile(gracefulShutdown = true, initializeMemoryManager = true) { (manager, _, _) =>
      for (segment <- Seq(false, true); failWrite <- Seq(true, false)) {
        val app = s"index-handoff-$segment-$failWrite"
        val writer = localWriter(manager, app, PartitionType.MAP, segment)
        val handler = writer.getMetaHandler.asInstanceOf[MapPartitionMetaHandler]
        handler.pushDataHandShake(256, 32)
        if (segment) handler.handleEvent(
          PbSegmentStart.newBuilder().setSubPartitionId(0).setSegmentId(0).build())
        writeMapRegion(writer, handler, 0)
        val real = handler.indexChannel
        val failure = new IOException(if (failWrite) "index write failed" else "index close failed")
        handler.indexChannel = Mockito.mock(
          classOf[FileChannel],
          org.mockito.AdditionalAnswers.delegatesTo[FileChannel](real))
        Mockito.doAnswer { invocation: InvocationOnMock =>
          // Request close while RegionFinish still owns the index write.
          handler.beforeDestroy()
          if (failWrite) throw failure
          Int.box(real.write(invocation.getArgument[ByteBuffer](0)))
        }.when(handler.indexChannel).write(any[ByteBuffer])
        val finish = PbRegionFinish.newBuilder().build()
        if (failWrite) {
          assert(intercept[IOException](writer.handleEvents(finish)) eq failure)
          assert(writer.getException eq failure)
          assert(intercept[IOException](writer.write(Unpooled.EMPTY_BUFFER)) eq failure)
        } else {
          Mockito.doAnswer { _: InvocationOnMock =>
            real.close()
            throw failure
          }.when(handler.indexChannel).close()
          writer.handleEvents(finish)
        }
        assert(!real.isOpen)
        val error = intercept[IOException](writer.close())
        if (failWrite) assert(error eq failure) else assert(error.getCause eq failure)
        assert(!localTier(writer).committed && !manager.committedFileInfos.containsKey(s"$app-1"))
        manager.cleanFile(s"$app-1", "0-0-0")
        assert(localWriter(manager, app, PartitionType.MAP, segment).close() == 0)
      }
    }
  }

  test("an interrupted data fsync also closes and rolls back the MAP index") {
    checkInterruptedIndex(interruptSync = true)
  }

  private def checkInterruptedIndex(interruptSync: Boolean): Unit = {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, conf) =>
      conf.set("celeborn.worker.commitFiles.fsync", interruptSync.toString)
      for (segment <- Seq(false, true); replace <- Seq(false, true)) {
        val app = s"index-interrupt-$segment-$replace"
        val writer = localWriter(manager, app, PartitionType.MAP, segment)
        val index = new File(writer.getDiskFileInfo.getIndexPath).toPath
        val handler = writer.getMetaHandler.asInstanceOf[MapPartitionMetaHandler]
        // Each region fills the 4 KiB index buffer, so the second flush has a partial file.
        handler.pushDataHandShake(256, 32)
        if (segment) handler.handleEvent(
          PbSegmentStart.newBuilder().setSubPartitionId(0).setSegmentId(0).build())
        val finish = PbRegionFinish.newBuilder().build()
        writeMapRegion(writer, handler, 0)
        handler.handleEvent(finish)
        assert(Files.size(index) == 4096)
        try {
          if (interruptSync) {
            writer.flush()
            val (real, channel) = mockDataChannel(writer)
            interruptForce(real, channel)
            intercept[ClosedByInterruptException](writer.close())
            assert(!handler.indexChannel.isOpen)
          } else {
            writeMapRegion(writer, handler, 1)
            Thread.currentThread().interrupt()
            intercept[ClosedByInterruptException](handler.handleEvent(finish))
          }
        } finally Thread.interrupted()

        val replacement = Array[Byte](7, 8, 9)
        if (replace) {
          Files.move(index, index.resolveSibling("previous"))
          Files.write(index, replacement)
        }
        manager.cleanFile(s"$app-1", "0-0-0")
        if (replace) assert(Files.readAllBytes(index).sameElements(replacement))
        else {
          assert(!Files.exists(index))
          val next = localWriter(manager, app, PartitionType.MAP, segment)
          assert(next.close() == 0)
        }
      }
    }
  }

  test("MAP index close errors fail the commit or accompany the original flush failure") {
    withDiskFile(gracefulShutdown = true, initializeMemoryManager = true) { (manager, _, _) =>
      for (segment <- Seq(false, true); failFlush <- Seq(false, true)) {
        val app = s"index-error-$segment-$failFlush"
        val writer = localWriter(manager, app, PartitionType.MAP, segment)
        val handler = writer.getMetaHandler.asInstanceOf[MapPartitionMetaHandler]
        handler.pushDataHandShake(2, 32)
        if (segment) handler.handleEvent(
          PbSegmentStart.newBuilder().setSubPartitionId(0).setSegmentId(0).build())
        writeMapRegion(writer, handler, 0)
        handler.handleEvent(PbRegionFinish.newBuilder().build())

        val real = handler.indexChannel
        val failure = new IOException("index close failed")
        handler.indexChannel = Mockito.mock(
          classOf[FileChannel],
          org.mockito.AdditionalAnswers.delegatesTo[FileChannel](real))
        Mockito.doAnswer { _: InvocationOnMock =>
          real.close()
          throw failure
        }.when(handler.indexChannel).close()
        if (failFlush) Files.delete(writer.getDiskFileInfo.getFile.toPath)
        val error = intercept[IOException](writer.close())
        if (failFlush) {
          assert(error.isInstanceOf[NoSuchFileException])
          assert(error.getSuppressed.contains(failure))
        } else {
          assert(error eq failure)
          assert(new File(writer.getDiskFileInfo.getIndexPath).length() > 0)
        }
        assert(!real.isOpen)
        assert(!localTier(writer).committed && !manager.committedFileInfos.containsKey(s"$app-1"))
      }
    }
  }

  test("delayed rollback checks data and index ownership independently") {
    withDiskFile(gracefulShutdown = false) { (manager, _, conf) =>
      val root = manager.healthyLocalWorkingDirs().head
      for (replaceData <- Seq(false, true)) {
        val app = s"discard-$replaceData"
        val file = root.toPath.resolve(s"$app/1/0-0-0")
        val info = new LocalFileReservation(
          UserIdentifier("tenant", "user"),
          false,
          new ReduceFileMeta(conf.shuffleChunkSize),
          file.toString,
          manager.localDisksSnapshot().head,
          root,
          manager.localFileLocks.shuffle(root, app, 1))
        info.createIndexFile().close()
        val index = new File(info.getIndexPath).toPath
        val (replaced, owned) = if (replaceData) (file, index) else (index, file)
        manager.keepUndeletedDiscardedFile(StorageManager.DiscardedFile(s"$app-1", info))
        Files.move(replaced, replaced.resolveSibling("old"))
        val replacement = Array[Byte](4, 5)
        Files.write(replaced, replacement)
        manager.cleanupExpiredAppDirs(0L)
        assert(Files.readAllBytes(replaced).sameElements(replacement))
        assert(!Files.exists(owned))
      }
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
      val index = new File(fileInfo.getIndexPath).toPath
      val original = Array[Byte](1, 2, 3)
      Files.write(index, original)
      assert(shuffleDir.setWritable(false))
      try {
        assume(!shuffleDir.canWrite, "files can still be deleted from a read-only dir")
        intercept[IOException](
          storageManager.discardCreatedDiskFile(
            "app-1-0",
            "0-0-0",
            fileInfo))
        assert(storageManager.getFileInfo("app-1-0", "0-0-0") == null)
        // Still undeletable, so it still blocks its path.
        val failure = intercept[FileAlreadyExistsException](createFile())
        assert(failure.getCause.isInstanceOf[IOException])
      } finally {
        shuffleDir.setWritable(true)
      }

      val recreated = createFile()
      assert(recreated.getFilePath === fileInfo.getFilePath)
      assert(Files.readAllBytes(index).sameElements(original))
    }
  }

  test("periodic cleanup never retries a shared path after another Worker can reuse it") {
    withDiskFile(gracefulShutdown = false) { (manager, _, conf) =>
      val previous = StorageManager.hadoopFs
      val fs = mock[FileSystem]
      StorageManager.hadoopFs =
        Map[StorageInfo.Type, FileSystem](StorageInfo.Type.HDFS -> fs).asJava
      try {
        val info = new DiskFileInfo(
          UserIdentifier("tenant", "user"),
          false,
          new ReduceFileMeta(conf.shuffleChunkSize),
          "hdfs://cluster/shared/1/0-0-0",
          StorageInfo.Type.HDFS)
        when(fs.exists(info.getDfsPath)).thenReturn(true)
        val entry = StorageManager.DiscardedFile("shared-1", info)
        entry.deleteOrKeep(manager, failOnError = false)
        manager.cleanupExpiredAppDirs(0L)
        Mockito.verify(fs).delete(info.getDfsPath, false)
        manager.cleanupExpiredShuffleKey(new util.HashSet(Seq("shared-1").asJava))
        Mockito.verify(fs, Mockito.times(2)).delete(info.getDfsPath, false)
        assert(manager.undeletedDiscardedFiles.isEmpty)
        // A new writer can now own the data, index and success marker at the same paths.
        Mockito.clearInvocations(fs)
        manager.cleanupExpiredAppDirs(0L)
        Mockito.verifyNoInteractions(fs)
      } finally {
        StorageManager.hadoopFs = previous
      }
    }
  }

  private def submitUntilBlocked[T](executor: java.util.concurrent.ExecutorService)(
      operation: => T): java.util.concurrent.Future[T] = {
    val waiting = new AtomicReference[Thread]()
    val result = executor.submit(new Callable[T] {
      override def call(): T = {
        waiting.set(Thread.currentThread())
        operation
      }
    })
    Eventually.eventually(Eventually.timeout(Span(10000, Millis))) {
      assert(result.isDone || Option(waiting.get()).exists(_.getState == Thread.State.WAITING))
    }
    assert(!result.isDone)
    result
  }

  test("interrupted cleanup defers rollback but still expires a shuffle on a healthy disk") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, info, _) =>
      val writer = localWriter(manager, "expired", PartitionType.REDUCE)
      val file = writer.getDiskFileInfo.getFile
      assert(writer.close() == 0 && file.exists())
      withQueuedDiskOperations(manager) { queued =>
        try {
          Thread.currentThread().interrupt()
          manager.discardCreatedDiskFile("app-1-0", "0-0-0", info)
          manager.cleanupExpiredShuffleKey(new util.HashSet(Seq("expired-1").asJava))
          assert(Thread.currentThread().isInterrupted)
        } finally Thread.interrupted()
        assert(info.getFile.exists() && !file.exists())
        queued.toList.foreach(_.run())
        assert(!info.getFile.exists() && !file.getParentFile.exists())
      }
    }
  }

  test("cleanup on a stalled disk defers channel close and rollback without holding the writer") {
    withDiskFile(gracefulShutdown = true, initializeMemoryManager = true) { (manager, _, _) =>
      val disk = manager.localDisksSnapshot().head
      val executor = Executors.newSingleThreadExecutor()
      try {
        for (expire <- Seq(false, true);
          status <- Seq(DiskStatus.IO_HANG, DiskStatus.READ_OR_WRITE_FAILURE)) {
          val app = s"stalled-$expire-$status"
          val writer = localWriter(manager, app, PartitionType.REDUCE)
          val (real, channel) = mockFlushedChannel(writer)
          val entered = new CountDownLatch(1)
          val resume = new CountDownLatch(1)
          val held = new AtomicBoolean()
          Mockito.doAnswer { _: InvocationOnMock =>
            held.set(Thread.holdsLock(writer))
            entered.countDown()
            assert(resume.await(10, TimeUnit.SECONDS))
            real.size()
          }.when(channel).size()
          try {
            disk.setStatus(status)
            val cleanup = executor.submit(new Runnable {
              override def run(): Unit = {
                if (expire)
                  manager.cleanupExpiredShuffleKey(new util.HashSet(Seq(s"$app-1").asJava))
                else manager.cleanFile(s"$app-1", "0-0-0")
              }
            })
            assert(entered.await(5, TimeUnit.SECONDS))
            cleanup.get(5, TimeUnit.SECONDS)
            assert(!held.get())
            resume.countDown()
            Eventually.eventually(Eventually.timeout(Span(5000, Millis))) {
              assert(
                !real.isOpen && manager.undeletedDiscardedFiles.containsKey(writer.getFilePath))
            }
            assert(writer.getDiskFileInfo.getFile.exists())
          } finally {
            resume.countDown()
            disk.setStatus(DiskStatus.HEALTHY)
          }
          if (expire) {
            manager.cleanupExpiredAppDirs(0L)
            assert(!writer.getDiskFileInfo.getFile.exists())
          } else {
            assert(localWriter(manager, app, PartitionType.REDUCE).close() == 0)
          }
          assert(!manager.undeletedDiscardedFiles.containsKey(writer.getFilePath))
        }
      } finally executor.shutdownNow()
    }
  }

  test("a pending rollback prevents reuse even if the old file disappeared before reservation") {
    withDiskFile(gracefulShutdown = false) { (manager, info, _) =>
      val root = manager.healthyLocalWorkingDirs().head
      val executor = Executors.newSingleThreadExecutor()
      def reserve() = manager.createDiskFile(
        genPartitionLocation(0, Array(0L)),
        "app-1",
        0,
        "0-0-0",
        UserIdentifier("t1", "u1"),
        PartitionType.REDUCE,
        partitionSplitEnabled = false)._2
      try {
        val request = manager.localFileLocks.shuffle(root, "app-1", 0).withCleanup {
          val pending = submitUntilBlocked(executor)(reserve())
          Files.delete(info.getFile.toPath)
          manager.keepUndeletedDiscardedFile(StorageManager.DiscardedFile("app-1-0", info))
          pending
        }
        val failure = intercept[ExecutionException](request.get(5, TimeUnit.SECONDS))
        assert(failure.getCause.isInstanceOf[FileAlreadyExistsException])
        assert(!info.getFile.exists())
        val next = reserve()
        assert(
          next.getFile.exists() && !manager.undeletedDiscardedFiles.containsKey(info.getFilePath))
        manager.discardCreatedDiskFile("app-1-0", "0-0-0", next)
        assert(!next.getFile.exists())
      } finally executor.shutdownNow()
    }
  }

  test("shuffle expiry and periodic cleanup defer discarded files until the disk recovers") {
    withDiskFile(gracefulShutdown = false) { (manager, info, _) =>
      val disk = manager.localDisksSnapshot().head
      val root = manager.healthyLocalWorkingDirs().head
      val executor = Executors.newSingleThreadExecutor()
      manager.keepUndeletedDiscardedFile(StorageManager.DiscardedFile("app-1-0", info))
      try {
        val expiry = manager.localFileLocks.shuffle(root, "app-1", 0).withFiles {
          val task = submitUntilBlocked(executor) {
            manager.cleanupExpiredShuffleKey(manager.shuffleKeySet())
          }
          disk.setStatus(DiskStatus.CRITICAL_ERROR)
          task
        }
        expiry.get(10, TimeUnit.SECONDS)
        assert(info.getFile.isFile && manager.undeletedDiscardedFiles.containsKey(info.getFilePath))
        Seq(DiskStatus.CRITICAL_ERROR, DiskStatus.IO_HANG, DiskStatus.READ_OR_WRITE_FAILURE)
          .foreach { status =>
            disk.setStatus(status)
            manager.cleanupExpiredAppDirs(0L)
            assert(info.getFile.isFile)
            assert(manager.undeletedDiscardedFiles.containsKey(info.getFilePath))
          }
        disk.setStatus(DiskStatus.HIGH_DISK_USAGE)
        manager.cleanupExpiredAppDirs(0L)
        assert(!info.getFile.exists() && manager.undeletedDiscardedFiles.isEmpty)
      } finally {
        disk.setStatus(DiskStatus.HEALTHY)
        executor.shutdownNow()
      }
    }
  }

  test("periodic cleanup retries a discarded file when deletion failed at shuffle expiry") {
    withDiskFile(gracefulShutdown = false) { (manager, info, _) =>
      val shuffleDir = info.getFile.getParentFile
      val disk = manager.localDisksSnapshot().head
      assert(shuffleDir.setWritable(false))
      try {
        assume(!shuffleDir.canWrite, "files can still be deleted from a read-only dir")
        intercept[IOException] {
          manager.discardCreatedDiskFile("app-1-0", "0-0-0", info)
        }
        // An unhealthy disk also skips the asynchronous whole-directory cleanup.
        disk.setStatus(DiskStatus.CRITICAL_ERROR)
        manager.cleanupExpiredShuffleKey(manager.shuffleKeySet())
        assert(info.getFile.isFile)
      } finally {
        assert(shuffleDir.setWritable(true))
        disk.setStatus(DiskStatus.HEALTHY)
      }
      manager.cleanupExpiredAppDirs(0L)
      assert(!info.getFile.exists())
    }
  }

  private def withQueuedDiskOperations(manager: StorageManager)(
      run: mutable.ArrayBuffer[Runnable] => Unit): Unit = {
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
    try run(queued)
    finally {
      original.foreach { case (mount, operator) => operators.put(mount, operator) }
      executor.shutdownNow()
    }
  }

  test("an inaccessible application directory keeps the pending rollback") {
    withDiskFile(gracefulShutdown = false) { (manager, info, _) =>
      val shuffle = info.getFile.getParentFile
      val app = shuffle.getParentFile
      withQueuedDiskOperations(manager) { queued =>
        assert(shuffle.setWritable(false))
        try {
          assume(!shuffle.canWrite, "the test requires an unprivileged account")
          intercept[IOException](manager.discardCreatedDiskFile("app-1-0", "0-0-0", info))
          manager.cleanupExpiredShuffleKey(manager.shuffleKeySet(), cleanDB = false)
        } finally assert(shuffle.setWritable(true))
        assert(queued.nonEmpty && manager.undeletedDiscardedFiles.size() == 1)
        assert(app.setExecutable(false))
        try {
          assert(!shuffle.exists())
          queued.synchronized(queued.toList).foreach(_.run())
        } finally assert(app.setExecutable(true))
        assert(info.getFile.isFile && manager.undeletedDiscardedFiles.size() == 1)
        manager.cleanupExpiredAppDirs(0L)
        assert(!info.getFile.exists() && manager.undeletedDiscardedFiles.isEmpty)
      }
    }
  }

  test("individual release checks the committed data and MAP index independently") {
    withDiskFile(gracefulShutdown = true, initializeMemoryManager = true) { (manager, _, _) =>
      for (replaceData <- Seq(true, false)) {
        val app = s"committed-$replaceData"
        val writer = localWriter(manager, app, PartitionType.MAP)
        val handler = writer.getMetaHandler.asInstanceOf[MapPartitionMetaHandler]
        handler.pushDataHandShake(256, 32)
        writeMapRegion(writer, handler, 0)
        writer.handleEvents(PbRegionFinish.newBuilder().build())
        assert(writer.close() > 0)
        val info = writer.getDiskFileInfo
        val file = info.getFile.toPath
        val index = new File(info.getIndexPath).toPath
        val (replaced, owned) = if (replaceData) (file, index) else (index, file)
        Files.move(replaced, replaced.resolveSibling("original"))
        val bytes = Array[Byte](4, 5, 6)
        Files.write(replaced, bytes)
        val sorted = Files.write(new File(info.getSortedPath).toPath, bytes)
        manager.cleanFile(s"$app-1", file.getFileName.toString)
        assert(!Files.exists(owned))
        assert(Files.readAllBytes(replaced).sameElements(bytes))
        assert(Files.readAllBytes(sorted).sameElements(bytes))
        assert(manager.getFileInfo(s"$app-1", file.getFileName.toString) == null)
      }
    }
  }

  test("a busy directory does not block adding or canceling other shuffle cleanup tasks") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, conf) =>
      val sorter = new PartitionFilesSorter(MemoryManager.instance(), conf, new WorkerSource(conf))
      val cleaner = sorter.cleaner
      val executor = Executors.newSingleThreadExecutor()
      val deleting = new CountDownLatch(1)
      def committed(app: String): LocalFileReservation = {
        val writer = localWriter(manager, app, PartitionType.REDUCE)
        writer.close()
        writer.getDiskFileInfo.asInstanceOf[LocalFileReservation]
      }
      try {
        val busy = committed("busy")
        val expired = committed("expired")
        val other = committed("other")
        busy.withCleanup {
          cleaner.add(new sorter.FileSorter(busy, "busy-1-0-0-0", "busy-1") {
            override def deleteOriginFiles(): Unit = {
              deleting.countDown()
              super.deleteOriginFiles()
            }
          })
          assert(deleting.await(5, TimeUnit.SECONDS))
          executor.submit(new Runnable {
            override def run(): Unit = {
              cleaner.add(new sorter.FileSorter(expired, "expired-1-0-0-0", "expired-1"))
              cleaner.cleanupExpiredShuffleKey(java.util.Collections.singleton("expired-1"))
              cleaner.add(new sorter.FileSorter(other, "other-1-0-0-0", "other-1"))
            }
          }).get(5, TimeUnit.SECONDS)
        }
        Eventually.eventually(Eventually.timeout(Span(5000, Millis))) {
          assert(!busy.getFile.exists() && !other.getFile.exists())
        }
        assert(expired.getFile.exists())
      } finally {
        executor.shutdownNow()
        sorter.close(CelebornExitKind.WORKER_DECOMMISSION)
      }
    }
  }

  test("graceful shutdown interrupts a sorter cleanup waiting for the directory") {
    withDiskFile(gracefulShutdown = true, initializeMemoryManager = true) { (_, info, conf) =>
      val sorter = new PartitionFilesSorter(MemoryManager.instance(), conf, new WorkerSource(conf))
      val deleting = new CountDownLatch(1)
      val stopped = new CountDownLatch(1)
      LocalFileReservation.requireReservation(info).withCleanup {
        try {
          sorter.cleaner.add(new sorter.FileSorter(info, "app-1-0-0-0-0", "app-1-0") {
            override def deleteOriginFiles(): Unit = {
              deleting.countDown()
              try super.deleteOriginFiles()
              finally stopped.countDown()
            }
          })
          assert(deleting.await(5, TimeUnit.SECONDS))
        } finally sorter.close(CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN)
        assert(stopped.await(5, TimeUnit.SECONDS))
      }
      assert(info.getFile.exists())
    }
  }

  test("a delayed sorter cannot delete a replacement REDUCE file") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, conf) =>
      val sorter = new PartitionFilesSorter(MemoryManager.instance(), conf, new WorkerSource(conf))
      try {
        val first = localWriter(manager, "reuse", PartitionType.REDUCE)
        first.close()
        val old = first.getDiskFileInfo
        val task = new sorter.FileSorter(old, "reuse-1-0-0-0", "reuse-1")
        manager.cleanFile("reuse-1", "0-0-0")
        val replacement = localWriter(manager, "reuse", PartitionType.REDUCE)
        replacement.close()
        assert(replacement.getDiskFileInfo.getFile == old.getFile)
        task.deleteOriginFiles()
        assert(replacement.getDiskFileInfo.getFile.exists())
      } finally sorter.close(CelebornExitKind.WORKER_DECOMMISSION)
    }
  }

  test("delayed file cleanup preserves the writer that reused a sorted or recovered file name") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, conf) =>
      val first = localWriter(manager, "reuse", PartitionType.REDUCE)
      first.close()
      val old = first.getDiskFileInfo
      val recovered = new DiskFileInfo(old.getFile, old.getUserIdentifier, conf)
      LocalFileReservation.requireReservation(old).deleteSortedSource()

      // Expiry has selected the old metadata, but the name is free before writer lookup.
      val replacement = localWriter(manager, "reuse", PartitionType.REDUCE)
      val writers = manager.workingDirWriters.values().asScala.head
      Seq(old, recovered).foreach { stale =>
        manager.cleanFileInternal("reuse-1", stale)
        assert(writers.get(old.getFilePath) eq replacement)
        assert(!replacement.isClosed)
      }
      assert(replacement.close() == 0)
      assert(old.getFile.isFile)
      manager.cleanFile("reuse-1", "0-0-0")
      assert(!writers.containsKey(old.getFilePath))
      assert(!old.getFile.exists())
    }
  }

  test("a queued shuffle cleanup rechecks ownership after a new writer commits") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, _) =>
      for (app <- Seq("reuse", "ALIAS")) {
        val old = app.toLowerCase(java.util.Locale.ROOT)
        val first = localWriter(manager, old, PartitionType.REDUCE)
        assert(first.close() == 0)
        val dir = first.getDiskFileInfo.getFile.getParentFile.toPath
        withQueuedDiskOperations(manager) { queued =>
          manager.cleanupExpiredShuffleKey(new util.HashSet[String](Set(s"$old-1").asJava))
          assert(queued.nonEmpty)
          val writer = localWriter(manager, app, PartitionType.REDUCE)
          val bytes = Array.fill[Byte](1024)(5)
          val data = Unpooled.wrappedBuffer(bytes)
          assert(writer.tryIncrementPendingWrites())
          try writer.write(data)
          finally data.release()
          assert(writer.close() == bytes.length)
          queued.synchronized(queued.toList).foreach(_.run())
          assert(manager.getFileInfo(s"$app-1", "0-0-0") eq writer.getDiskFileInfo)
          assert(Files.readAllBytes(writer.getDiskFileInfo.getFile.toPath).sameElements(bytes))
          // Also exercise the alias guard on a case-sensitive test filesystem.
          assert(Files.isDirectory(dir))
        }
      }
    }
  }

  test("queued shuffle cleanup cannot follow a replaced application directory") {
    withDiskFile(gracefulShutdown = false) { (manager, info, _) =>
      val app = info.getFile.toPath.getParent.getParent
      val other = Files.createDirectories(app.resolveSibling("other").resolve("0"))
      val saved = Files.write(other.resolve("0-0-0"), Array[Byte](1))
      withQueuedDiskOperations(manager) { queued =>
        manager.cleanupExpiredShuffleKey(manager.shuffleKeySet())
        assert(queued.nonEmpty)
        Files.move(app, app.resolveSibling("retired"))
        Files.createSymbolicLink(app, other.getParent)
        queued.synchronized(queued.toList).foreach(_.run())
        assert(Files.isSymbolicLink(app))
        assert(Files.readAllBytes(saved).sameElements(Array[Byte](1)))
      }
    }
  }

  test("overlapping application cleanup deletes both case variants and protects the shared key") {
    withDiskFile(gracefulShutdown = false) { (manager, info, _) =>
      val root = info.getFile.toPath.getParent.getParent.getParent
      val first = Files.createDirectories(root.resolve("orphan")).toFile
      val second = Files.createDirectories(root.resolve("ORPHAN")).toFile
      assume(!Files.isSameFile(first.toPath, second.toPath))
      val cleanup = manager.applicationDirectoryCleanup
      val cleaner = Executors.newSingleThreadExecutor()
      val started = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val inline: Executor = (task: Runnable) => {
        assert(started.await(20, TimeUnit.SECONDS))
        task.run()
      }
      try {
        cleanup.submit(List(first -> cleaner, second -> inline), Long.MaxValue, Set.empty) { dir =>
          if (dir == first) {
            started.countDown()
            assert(release.await(20, TimeUnit.SECONDS))
          }
          FileUtils.deleteDirectory(dir)
        }
        assert(!second.exists())
        assert(cleanup.isDeleting(second))
      } finally {
        release.countDown()
        cleaner.shutdown()
        assert(cleaner.awaitTermination(20, TimeUnit.SECONDS))
      }
      assert(!first.exists())
      assert(!cleanup.isDeleting(first))
    }
  }

  test("application cleanup respects active and newly registered directory aliases") {
    withDiskFile(gracefulShutdown = false) { (manager, info, _) =>
      val root = info.getFile.toPath.getParent.getParent.getParent
      val active = Files.createDirectories(root.resolve("APP-1"))
      val pending = Files.createDirectory(root.resolve("PENDING"))
      val orphan = Files.createDirectory(root.resolve("orphan"))
      Seq(active, pending, orphan).foreach(Files.setLastModifiedTime(_, FileTime.fromMillis(1)))
      withQueuedDiskOperations(manager) { queued =>
        manager.cleanupExpiredAppDirs(System.currentTimeMillis())
        val (_, fresh, _) = manager.createDiskFile(
          localSlotLocation(0),
          "pending",
          1,
          "0-0-0",
          UserIdentifier("tenant", "user"),
          PartitionType.REDUCE,
          partitionSplitEnabled = false)
        Files.setLastModifiedTime(pending, FileTime.fromMillis(1))
        queued.synchronized(queued.toList).foreach(_.run())
        assert(Files.isDirectory(active) && Files.isDirectory(pending))
        assert(info.getFile.isFile && fresh.getFile.isFile)
        assert(!Files.exists(orphan))
      }
    }
  }

  test("successful directory cleanup retires pending rollback before case variant reuse") {
    withDiskFile(gracefulShutdown = false) { (manager, info, _) =>
      withQueuedDiskOperations(manager) { queued =>
        manager.cleanupExpiredShuffleKey(manager.shuffleKeySet(), cleanDB = false)
        // Simulate a rollback still pending when the queued directory removal runs.
        manager.keepUndeletedDiscardedFile(StorageManager.DiscardedFile("app-1-0", info))
        queued.synchronized(queued.toList).foreach(_.run())
        assert(!info.getFile.getParentFile.exists())
        assert(manager.undeletedDiscardedFiles.isEmpty)
        val (_, fresh, _) = manager.createDiskFile(
          localSlotLocation(0),
          "APP-1",
          0,
          "0-0-0",
          UserIdentifier("tenant", "user"),
          PartitionType.REDUCE,
          partitionSplitEnabled = false)
        val bytes = Array[Byte](1, 2, 3)
        Files.write(fresh.getFile.toPath, bytes)
        manager.cleanupExpiredAppDirs(0L)
        assert(manager.getFileInfo("APP-1-0", "0-0-0") eq fresh)
        assert(Files.readAllBytes(fresh.getFile.toPath).sameElements(bytes))
      }
    }
  }

  test("queued application cleanup preserves a newly registered shuffle") {
    withDiskFile(gracefulShutdown = false) { (manager, info, _) =>
      val workingDir = info.getFile.getParentFile.getParentFile.getParentFile.toPath
      val app = Files.createDirectory(workingDir.resolve("new-app"))
      val orphan = Files.createDirectory(workingDir.resolve("orphan-app"))
      Seq(app, orphan).foreach(Files.setLastModifiedTime(_, FileTime.fromMillis(1L)))
      withQueuedDiskOperations(manager) { queued =>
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
      }
    }
  }

  test("a running shuffle cleanup retains its lock until deletion finishes") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, _) =>
      val root = manager.healthyLocalWorkingDirs().head
      val dir = Files.createDirectories(root.toPath.resolve("clean/1"))
      val executor = Executors.newSingleThreadExecutor()
      try {
        val reserve = manager.localFileLocks.shuffle(root, "clean", 1).withCleanup {
          // No writer holds a reference to the cached shuffle during deletion.
          System.gc()
          val request = submitUntilBlocked(executor) {
            val writer = localWriter(manager, "clean", PartitionType.REDUCE)
            val data = Unpooled.wrappedBuffer(Array[Byte](1, 2, 3))
            assert(writer.tryIncrementPendingWrites())
            try writer.write(data)
            finally data.release()
            assert(writer.close() == 3)
            writer.getDiskFileInfo.getFile
          }
          FileUtils.deleteDirectory(dir.toFile)
          request
        }
        assert(Files.readAllBytes(reserve.get(10, TimeUnit.SECONDS).toPath).sameElements(
          Array[Byte](1, 2, 3)))
      } finally executor.shutdownNow()
    }
  }

  test("cleanup does not block reservations in other roots, applications or shuffles") {
    withDiskFile(gracefulShutdown = false, workingDirCount = 2) { (manager, _, _) =>
      val roots = manager.healthyLocalWorkingDirs()
      val locks = manager.localFileLocks
      val app = "application_1730000000000_0102"
      // These distinct application IDs shared a lock in the old 1024-stripe pool.
      val other = "application_1730000000000_0007"
      val alias = Files.createSymbolicLink(
        roots.last.toPath.resolveSibling("alias"),
        Files.createDirectories(roots.last.toPath))
      val first = locks.shuffle(roots.last, app, 0)
      assert(first eq locks.shuffle(alias.toFile, "APPLICATION_1730000000000_0102", 0))
      assert(first ne locks.shuffle(roots.last, other, 0))
      val writer = Executors.newSingleThreadExecutor()
      try {
        // The next reservation goes to the second root, shuffle 1.
        locks.withApplicationCleanup(roots.head, app) {
          locks.withApplicationCleanup(roots.last, other) {
            first.withCleanup {
              val created = writer.submit(new Callable[File] {
                override def call(): File = manager.createDiskFile(
                  localSlotLocation(0),
                  app,
                  1,
                  "0-0-0",
                  UserIdentifier("t", "u"),
                  PartitionType.REDUCE,
                  false)._2.getFile
              })
              val file = created.get(10, TimeUnit.SECONDS)
              assert(file.isFile && file.toPath.startsWith(roots.last.toPath))
            }
          }
        }
      } finally {
        writer.shutdownNow()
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

  test("a reservation rechecks disk health after waiting for the shuffle lock") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, _) =>
      val disk = manager.localDisksSnapshot().head
      val root = manager.healthyLocalWorkingDirs().head
      val executor = Executors.newSingleThreadExecutor()
      try {
        val request = manager.localFileLocks.shuffle(root, "stale", 1).withCleanup {
          val task = submitUntilBlocked(executor) {
            localWriter(manager, "stale", PartitionType.REDUCE)
          }
          disk.setStatus(DiskStatus.CRITICAL_ERROR)
          task
        }
        val failure = intercept[ExecutionException](request.get(10, TimeUnit.SECONDS))
        assert(failure.getCause.isInstanceOf[IOException])
        assert(manager.getFileInfo("stale-1", "0-0-0") == null)
        assert(!new File(root, "stale/1/0-0-0").exists())
      } finally {
        disk.setStatus(DiskStatus.HEALTHY)
        executor.shutdownNow()
      }
    }
  }

  test("MAP index reservation rechecks the disk after creating the data file") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, conf) =>
      val disk = manager.localDisksSnapshot().head
      val root = manager.healthyLocalWorkingDirs().head
      Seq(false, true).foreach { segment =>
        val app = s"index-$segment"
        val data = new File(root, s"$app/1/0-0-0")
        val context = new PartitionDataWriterContext(
          Long.MaxValue,
          PartitionSplitMode.HARD,
          false,
          localSlotLocation(0),
          app,
          1,
          UserIdentifier("tenant", "user"),
          PartitionType.MAP,
          false,
          segment) {
          override def setWorkingDir(dir: File): Unit = {
            super.setWorkingDir(dir)
            disk.setStatus(DiskStatus.CRITICAL_ERROR)
          }
        }
        try {
          intercept[IOException] {
            new PartitionDataWriter(
              manager,
              new WorkerSource(conf),
              conf,
              DeviceMonitor.EmptyMonitor(),
              context)
          }
          assert(data.isFile && !new File(Utils.getIndexFilePath(data.getPath)).exists())
          assert(manager.getFileInfo(s"$app-1", "0-0-0") == null)
          assert(manager.undeletedDiscardedFiles.containsKey(data.getPath))
        } finally {
          disk.setStatus(DiskStatus.HEALTHY)
        }
        val next = localWriter(manager, app, PartitionType.MAP, segment)
        assert(next.getDiskFileInfo.getFile == data && manager.undeletedDiscardedFiles.isEmpty)
        assert(next.close() == 0L)
      }
    }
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
      controller.cleanThreadPool = ThreadUtils.newDaemonFixedThreadPool(1, "test-slot-cleaner")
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
        Seq(creators, deferred, controller.cleanThreadPool).foreach { pool =>
          pool.shutdown()
          assert(pool.awaitTermination(20, TimeUnit.SECONDS))
        }
      }
    }
  }

  /** Runs the test with S3 as an extra storage, backed by a mock file system. */
  private def withS3(manager: StorageManager)(run: FileSystem => Unit): Unit = {
    val previous = StorageManager.hadoopFs
    val fs = mock[FileSystem]
    def set(name: String, value: AnyRef): Unit = {
      val field = classOf[StorageManager].getDeclaredField(name)
      field.setAccessible(true)
      field.set(manager, value)
    }
    set("s3Dir", "s3://bucket/shuffle")
    set("s3Flusher", Some(mock[S3Flusher]))
    manager.s3MultipartUploadHandlerSharedState = mock[AutoCloseable]
    StorageManager.hadoopFs = Map[StorageInfo.Type, FileSystem](StorageInfo.Type.S3 -> fs).asJava
    try run(fs)
    finally StorageManager.hadoopFs = previous
  }

  test("reserving local slots does not wait for S3") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, conf) =>
      val responding = new CountDownLatch(1)
      val s3Conf = conf.clone
        .set(CelebornConf.ACTIVE_STORAGE_TYPES.key, "HDD,S3")
        .set(CelebornConf.S3_DIR.key, "s3://bucket/shuffle")
      val controller = newSlotController(manager, s3Conf)
      controller.deferredPartitionOperationPool =
        ThreadUtils.newDaemonFixedThreadPool(1, "test-reserve")
      withS3(manager) { fs =>
        when(fs.mkdirs(any[Path])).thenAnswer((_: InvocationOnMock) => {
          responding.await()
          true
        })
        // The second slot may go to S3, but the master placed it on a local disk.
        val locations = (0 to 1).map(localSlotLocation)
        locations(1).getStorageInfo.availableStorageTypes |= StorageInfo.S3_MASK
        val context = mock[RpcCallContext]
        try {
          controller.receiveAndReply(context)(reserveSlots("app", 1, locations: _*))
          Mockito.verify(context, Mockito.timeout(10000)).reply(
            ReserveSlotsResponse(StatusCode.SUCCESS))
          Mockito.verifyNoInteractions(fs)
        } finally {
          responding.countDown()
          controller.deferredPartitionOperationPool.shutdown()
          assert(controller.deferredPartitionOperationPool.awaitTermination(10, TimeUnit.SECONDS))
        }
      }
    }
  }

  test("the directory of a shuffle is created on S3 once") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, _) =>
      withS3(manager) { fs =>
        def create(id: Int, shuffleId: Int): Unit = {
          val location = localSlotLocation(id)
          location.setStorageInfo(
            new StorageInfo("", StorageInfo.Type.S3, StorageInfo.S3_MASK))
          val (_, info, _) = manager.createDiskFile(
            location,
            "app",
            shuffleId,
            s"$id-0-0",
            UserIdentifier("tenant", "user"),
            PartitionType.REDUCE,
            partitionSplitEnabled = false)
          assert(info.isS3)
        }
        def directory(shuffleId: Int): Path =
          new Path(s"s3://bucket/shuffle/${new CelebornConf().workerWorkingDir}/app/$shuffleId")
        def verifyCreated(shuffleId: Int, times: Int): Unit =
          Mockito.verify(fs, Mockito.times(times)).mkdirs(directory(shuffleId))

        // A failure is not remembered.
        Mockito.when(fs.mkdirs(directory(1)))
          .thenThrow(new IOException("S3 is down"))
          .thenReturn(true)
        intercept[IOException](create(0, 1))
        create(0, 1)
        create(1, 1)
        verifyCreated(1, 2)
        create(0, 2)
        verifyCreated(2, 1)

        // The cleanup deletes the directory.
        manager.cleanupExpiredShuffleKey(new util.HashSet(Seq("app-1").asJava))
        create(2, 1)
        verifyCreated(1, 3)
        verifyCreated(2, 1)
      }
    }
  }

  test("slot destruction rejected during shutdown does not prepare the writer") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, conf) =>
      val controller = newSlotController(manager, conf)
      val writer = localWriter(manager, "stopping", PartitionType.REDUCE)
      val primary = new WorkingPartition(localSlotLocation(0), writer)
      controller.partitionLocationInfo.addPrimaryPartitions(
        "stopping-1",
        List[PartitionLocation](primary).asJava)
      controller.deferredPartitionOperationPool =
        ThreadUtils.newDaemonFixedThreadPool(1, "test-reserve")
      controller.cleanThreadPool = ThreadUtils.newDaemonFixedThreadPool(1, "test-clean")
      try {
        controller.shutdown.set(true)
        controller.deferredPartitionOperationPool.shutdown()
        val context = mock[RpcCallContext]
        controller.receiveAndReply(context)(destroySlot("stopping-1", primary))
        Mockito.verify(context, Mockito.timeout(5000)).sendFailure(any[RejectedExecutionException])
        assert(writer.close() == 0)
      } finally {
        controller.cleanThreadPool.shutdown()
        assert(controller.cleanThreadPool.awaitTermination(5, TimeUnit.SECONDS))
      }
    }
  }

  test("slot destruction waits for active commits without blocking unrelated RPCs or cleanup") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, conf) =>
      conf.set("celeborn.worker.commitFiles.fsync", "true")
      val rpcEnv = newSlotRpcEnv(conf)
      val controller = newSlotController(manager, conf, rpcEnv)
      controller.deferredPartitionOperationPool =
        ThreadUtils.newDaemonFixedThreadPool(2, "test-reserve")
      controller.cleanThreadPool = ThreadUtils.newDaemonFixedThreadPool(1, "test-clean")
      val commits = Executors.newFixedThreadPool(2)
      val entered = new CountDownLatch(2)
      val startCleanup = new CountDownLatch(1)
      val resume = new CountDownLatch(1)
      try {
        val worker = rpcEnv.setupEndpoint("busy-commits", controller)
        val locations = (0 until 3).map(localSlotLocation)
        val key = Utils.makeShuffleKey("busy", 1)
        val mount = manager.localDisksSnapshot().head.mountPoint
        assert(ThreadUtils.awaitResult(
          worker.ask[ReserveSlotsResponse](
            reserveSlots("busy", 1, locations: _*)),
          5.seconds).status == StatusCode.SUCCESS)
        val writers = locations.map { location =>
          controller.partitionLocationInfo.getPrimaryLocation(key, location.getUniqueId)
            .asInstanceOf[WorkingPartition].getFileWriter
        }
        val mockFailure = destroySlot(key, locations.last).copy(mockFailure = true)
        assert(ThreadUtils.awaitResult(
          worker.ask[DestroyWorkerSlotsResponse](mockFailure),
          5.seconds).status == StatusCode.DESTROY_SLOTS_MOCK_FAILURE)
        assert(writers.last.tryIncrementPendingWrites())
        writers.last.decrementPendingWrites()

        def destroy(batch: Seq[PartitionLocation]): RpcCallContext = {
          val context = mock[RpcCallContext]
          controller.receiveAndReply(context)(DestroyWorkerSlots(
            key,
            batch.map(_.getUniqueId).asJava,
            util.Collections.emptyList[String]()))
          context
        }
        // Cover both orders. One destroy is already queued when the commit starts.
        controller.cleanThreadPool.execute(() => {
          startCleanup.await(20, TimeUnit.SECONDS)
          ()
        })
        val queued = destroy(locations.take(1))
        val active = writers.take(2)
        val pending = active.map { writer =>
          val (real, channel) = mockFlushedChannel(writer)
          val fail = writer eq active.last
          if (fail) Mockito.doThrow(new IOException("fsync failed")).when(channel).force(false)
          Mockito.doAnswer { _: InvocationOnMock =>
            entered.countDown()
            assert(resume.await(20, TimeUnit.SECONDS))
            real.size()
          }.when(channel).size()
          commits.submit(new Runnable {
            override def run(): Unit = {
              if (fail) intercept[IOException](writer.close())
              else assert(writer.close() > 0)
            }
          })
        }
        assert(entered.await(5, TimeUnit.SECONDS))
        active.foreach(_.notifyError(mount, DiskStatus.CRITICAL_ERROR))
        val destroys = Seq(queued, destroy(locations.tail))
        startCleanup.countDown()
        val other = localSlotLocation(0)
        assert(ThreadUtils.awaitResult(
          worker.ask[ReserveSlotsResponse](
            reserveSlots("other", 1, other)),
          5.seconds).status == StatusCode.SUCCESS)
        assert(ThreadUtils.awaitResult(
          worker.ask[DestroyWorkerSlotsResponse](
            destroySlot("other-1", other)),
          5.seconds).status == StatusCode.SUCCESS)
        val available = new CountDownLatch(1)
        manager.deferWriterCleanup(mount, () => available.countDown())
        assert(available.await(5, TimeUnit.SECONDS))
        // A later writer in the same batch cannot start a commit during cleanup of the first.
        assert(!writers.last.tryIncrementPendingWrites())
        intercept[AlreadyClosedException](writers.last.close())
        assert(controller.workerInfo.usedSlots() == 3)
        resume.countDown()
        pending.foreach(_.get(5, TimeUnit.SECONDS))
        destroys.foreach(context =>
          Mockito.verify(context, Mockito.timeout(5000)).reply(
            DestroyWorkerSlotsResponse(StatusCode.SUCCESS, List.empty.asJava, List.empty.asJava)))
        assert(controller.workerInfo.usedSlots() == 0)
      } finally {
        startCleanup.countDown()
        resume.countDown()
        rpcEnv.shutdown()
        rpcEnv.awaitTermination()
        Seq(
          commits,
          controller.cleanThreadPool,
          controller.deferredPartitionOperationPool).foreach {
          pool =>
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
      controller.cleanThreadPool = ThreadUtils.newDaemonFixedThreadPool(1, "test-slot-cleaner")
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
        Seq(
          deferred,
          creators,
          controller.commitThreadPool,
          controller.cleanThreadPool,
          controller.asyncReplyPool).foreach {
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
      val oldIndex =
        Files.write(new File(Utils.getIndexFilePath(createdFile.getPath)).toPath, Array[Byte](4))
      val oldSorted =
        Files.write(new File(Utils.getSortedFilePath(createdFile.getPath)).toPath, Array[Byte](5))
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
        assert(Files.readAllBytes(oldIndex).sameElements(Array[Byte](4)))
        assert(Files.readAllBytes(oldSorted).sameElements(Array[Byte](5)))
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

  test("reservation and rollback release the creator pool while the shuffle lock is held") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) {
      (manager, info, conf) =>
        val controller = newSlotController(
          manager,
          conf.clone().set(CelebornConf.WORKER_WRITER_CREATE_PARALLEL_TIMEOUT, 1000L))
        val creators = ThreadUtils.newDaemonFixedThreadPool(1, "test-single-creator")
        val deferred = ThreadUtils.newDaemonFixedThreadPool(1, "test-reservations")
        controller.createWriterThreadPool = creators
        controller.deferredPartitionOperationPool = deferred
        def reserve(
            app: String,
            status: StatusCode,
            shuffleId: Int = 1,
            kind: PartitionType = PartitionType.REDUCE): Unit = {
          val context = mock[RpcCallContext]
          val request =
            reserveSlots(app, shuffleId, localSlotLocation(0)).copy(partitionType = kind)
          controller.receiveAndReply(context)(request)
          val response = ArgumentCaptor.forClass(classOf[ReserveSlotsResponse])
          Mockito.verify(context, Mockito.timeout(10000)).reply(response.capture())
          assert(response.getValue.status == status)
        }
        val root = manager.healthyLocalWorkingDirs().head
        val shuffle = manager.localFileLocks.shuffle(root, "locked", 1)
        try {
          shuffle.withCleanup {
            reserve("locked", StatusCode.RESERVE_SLOTS_FAILED)
            reserve("another", StatusCode.SUCCESS)
            assert(shuffle.application.getReadLockCount == 1)
          }
          assert(!new File(root, "locked/1/0-0-0").exists())
          // A pre-existing MAP index forces rollback while another partition is being created.
          val dir = Files.createDirectories(root.toPath.resolve("collision/1"))
          val original = Array[Byte](3, 4, 5)
          val index = Files.write(dir.resolve(Utils.getIndexFilePath("0-0-0")), original)
          val data = dir.resolve("0-0-0")
          manager.localFileLocks.shuffle(root, "collision", 1).withFiles {
            reserve("collision", StatusCode.RESERVE_SLOTS_FAILED, kind = PartitionType.MAP)
            reserve("next", StatusCode.SUCCESS)
            assert(manager.undeletedDiscardedFiles.containsKey(data.toString))
          }
          Eventually.eventually(Eventually.timeout(Span(5000, Millis))) {
            assert(Files.notExists(data) && Files.readAllBytes(index).sameElements(original))
          }
          // Same-name reuse needs the exclusive lock to retry an earlier failed rollback.
          manager.keepUndeletedDiscardedFile(StorageManager.DiscardedFile("app-1-0", info))
          manager.localFileLocks.shuffle(root, "app-1", 0).withFiles {
            reserve("app-1", StatusCode.RESERVE_SLOTS_FAILED, shuffleId = 0)
            reserve("unrelated", StatusCode.SUCCESS)
            assert(
              info.getFile.isFile && manager.undeletedDiscardedFiles.containsKey(info.getFilePath))
          }
        } finally {
          Seq(deferred, creators).foreach { pool =>
            pool.shutdown()
            assert(pool.awaitTermination(20, TimeUnit.SECONDS))
          }
        }
    }
  }

  test("DecommissionThenIdle waits for an accepted reservation and its shuffle") {
    withDiskFile(gracefulShutdown = false, initializeMemoryManager = true) { (manager, _, conf) =>
      manager.cleanupExpiredShuffleKey(manager.shuffleKeySet())
      val creating = new CountDownLatch(1)
      val resume = new CountDownLatch(1)
      val storage = spy(manager)
      Mockito.doAnswer { invocation: InvocationOnMock =>
        creating.countDown()
        assert(resume.await(30, TimeUnit.SECONDS))
        invocation.callRealMethod()
      }.when(storage).storagePolicy

      val controller = newSlotController(storage, conf)
      val worker = mock[Worker]
      when(worker.controller).thenReturn(controller)
      when(worker.workerInfo).thenReturn(controller.workerInfo)
      when(worker.storageManager).thenReturn(storage)
      when(worker.shutdown).thenReturn(controller.shutdown)
      val status = new WorkerStatusManager(conf)
      status.init(worker)
      val location = localSlotLocation(0)
      def reserve(): RpcCallContext = {
        val context = mock[RpcCallContext]
        controller.receiveAndReply(context)(reserveSlots("draining", 1, location))
        context
      }
      def response(context: RpcCallContext): StatusCode = {
        val reply = ArgumentCaptor.forClass(classOf[ReserveSlotsResponse])
        Mockito.verify(context, Mockito.timeout(10000)).reply(reply.capture())
        reply.getValue.status
      }

      val deferred = ThreadUtils.newDaemonFixedThreadPool(1, "test-draining-reservations")
      controller.deferredPartitionOperationPool = deferred
      try {
        val first = reserve()
        assert(creating.await(10, TimeUnit.SECONDS))
        assert(manager.shuffleKeySet().isEmpty)
        val queued = reserve()
        status.doTransition(WorkerEventType.DecommissionThenIdle)
        assert(status.getWorkerState() == PbWorkerStatus.State.InDecommissionThenIdle)
        assert(response(reserve()) == StatusCode.WORKER_SHUTDOWN)

        status.doTransition(WorkerEventType.Recommission)
        assert(status.getWorkerState() == PbWorkerStatus.State.Normal)
        status.doTransition(WorkerEventType.DecommissionThenIdle)
        assert(status.getWorkerState() == PbWorkerStatus.State.InDecommissionThenIdle)
        resume.countDown()
        assert(response(first) == StatusCode.SUCCESS)
        assert(response(queued) == StatusCode.WORKER_SHUTDOWN)
        deferred.submit((() => ()): Runnable).get(10, TimeUnit.SECONDS)
        assert(manager.getFileInfo("draining-1", location.getFileName) != null)
        status.checkIfNeedTransitionStatus()
        assert(status.getWorkerState() == PbWorkerStatus.State.InDecommissionThenIdle)

        manager.cleanupExpiredShuffleKey(manager.shuffleKeySet())
        status.checkIfNeedTransitionStatus()
        assert(status.getWorkerState() == PbWorkerStatus.State.Idle)
        assert(response(reserve()) == StatusCode.WORKER_SHUTDOWN)
        assert(!controller.hasPendingReservations)
      } finally {
        resume.countDown()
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
        deferred.submit((() => ()): Runnable).get(10, TimeUnit.SECONDS)
        assert(controller.hasPendingReservations)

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
        deferred.submit((() => ()): Runnable).get(10, TimeUnit.SECONDS)
        assert(!controller.hasPendingReservations)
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
