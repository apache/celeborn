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

import java.io.{File, IOException, OutputStream}
import java.net.URI
import java.nio.file.Files
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import java.util.concurrent.locks.StampedLock

import scala.collection.JavaConverters._
import scala.reflect.ClassTag

import io.netty.buffer.{AbstractByteBufAllocator, ByteBuf, ByteBufUtil, CompositeByteBuf, DuplicatedByteBuf, UnpooledByteBufAllocator}
import org.apache.commons.io.FileUtils
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, FSDataOutputStream, Path, RawLocalFileSystem}
import org.apache.hadoop.util.Progressable
import org.mockito.ArgumentMatchersSugar.{any, eqTo}
import org.mockito.Mockito
import org.mockito.MockitoSugar
import org.mockito.MockitoSugar.when
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach}
import org.scalatest.funsuite.AnyFunSuite

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.exception.{AlreadyClosedException, CelebornIOException}
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.meta.{DeviceInfo, DiskFileInfo, DiskInfo, DiskStatus, MemoryFileInfo, ReduceFileMeta}
import org.apache.celeborn.common.network.util.{NettyUtils, TransportConf}
import org.apache.celeborn.common.protocol.{PartitionLocation, PartitionSplitMode, PartitionType, StorageInfo}
import org.apache.celeborn.common.unsafe.Platform
import org.apache.celeborn.common.util.Utils
import org.apache.celeborn.server.common.service.mpu.MultipartUploadHandler
import org.apache.celeborn.service.deploy.worker.WorkerSource
import org.apache.celeborn.service.deploy.worker.congestcontrol.CongestionController
import org.apache.celeborn.service.deploy.worker.memory.MemoryManager

class TierWriterSuite extends AnyFunSuite with BeforeAndAfterAll with BeforeAndAfterEach {
  private class LargeReadableByteBuf(buffer: ByteBuf, virtualSize: Int)
    extends DuplicatedByteBuf(buffer) {
    override def capacity(): Int = virtualSize

    override def readableBytes(): Int = virtualSize
  }

  private class PreInsertionOomByteBuf(buffer: ByteBuf, failure: OutOfMemoryError)
    extends DuplicatedByteBuf(buffer) {
    override def readerIndex(): Int = throw failure
  }

  private class OomByteBufAllocator(failure: OutOfMemoryError)
    extends AbstractByteBufAllocator(false) {
    override protected def newHeapBuffer(initialCapacity: Int, maxCapacity: Int): ByteBuf =
      throw failure

    override protected def newDirectBuffer(initialCapacity: Int, maxCapacity: Int): ByteBuf =
      throw failure

    override def isDirectBufferPooled(): Boolean = false
  }

  private def capacityOverflowFlushBuffer(): CompositeByteBuf = {
    val flushBuffer = new CompositeByteBuf(
      UnpooledByteBufAllocator.DEFAULT,
      false,
      Int.MaxValue)
    val component = UnpooledByteBufAllocator.DEFAULT.buffer(1, Int.MaxValue).writeByte(0)
    flushBuffer.addComponent(
      true,
      new LargeReadableByteBuf(component, Int.MaxValue - 512))
    flushBuffer
  }

  private def consolidationOomFlushBuffer(failure: OutOfMemoryError): CompositeByteBuf = {
    val flushBuffer = new CompositeByteBuf(new OomByteBufAllocator(failure), false, 1)
    flushBuffer.addComponent(true, UnpooledByteBufAllocator.DEFAULT.buffer(0, 0))
    flushBuffer
  }

  private def restoreCounters(memoryCounterBefore: Long, diskCounterBefore: Long): Unit = {
    val memoryManager = MemoryManager.instance()
    val memoryCounterDelta = memoryManager.getMemoryFileStorageCounter - memoryCounterBefore
    if (memoryCounterDelta > 0) {
      memoryManager.releaseMemoryFileStorage(Math.toIntExact(memoryCounterDelta))
    } else if (memoryCounterDelta < 0) {
      memoryManager.incrementMemoryFileStorage(Math.toIntExact(-memoryCounterDelta))
    }
    val diskCounterDelta = memoryManager.getDiskBufferCounter.get() - diskCounterBefore
    if (diskCounterDelta > 0) {
      memoryManager.releaseDiskBuffer(Math.toIntExact(diskCounterDelta))
    } else if (diskCounterDelta < 0) {
      memoryManager.incrementDiskBuffer(Math.toIntExact(-diskCounterDelta))
    }
  }

  private def prepareMemoryWriter: MemoryTierWriter = prepareMemoryWriter(rangeFilter = false)

  private def prepareMemoryWriter(rangeFilter: Boolean): MemoryTierWriter = {

    val celebornConf = new CelebornConf()
    celebornConf.set("celeborn.worker.memoryFileStorage.maxFileSize", "80k")
    celebornConf.set("celeborn.client.shuffle.rangeReadFilter.enabled", rangeFilter.toString)
    val reduceFileMeta = new ReduceFileMeta(celebornConf.shuffleChunkSize)
    val userIdentifier = UserIdentifier("`aa`.`bb`")
    val memoryFileInfo = new MemoryFileInfo(userIdentifier, false, reduceFileMeta)
    val numPendingWriters = new AtomicInteger()
    val flushNotifier = new FlushNotifier()

    val SPLIT_THRESHOLD = 256 * 1024 * 1024L
    val splitMode = PartitionSplitMode.HARD

    val writerContext = new PartitionDataWriterContext(
      SPLIT_THRESHOLD,
      splitMode,
      false,
      new PartitionLocation(
        1,
        0,
        "host",
        1111,
        1112,
        1113,
        1114,
        PartitionLocation.Mode.PRIMARY,
        null),
      "app1-1",
      1,
      userIdentifier,
      PartitionType.REDUCE,
      false,
      false)

    val source = new WorkerSource(celebornConf)

    val storageManager: StorageManager = Mockito.mock(classOf[StorageManager])
    val transConf = new TransportConf("shuffle", new CelebornConf)
    val allocator = NettyUtils.getByteBufAllocator(transConf, source, false)
    val evictedFileCount = new AtomicLong()
    val evictedLocalFileCount = new AtomicLong()
    val evictedDfsFileCount = new AtomicLong()
    when(storageManager.storageBufferAllocator).thenReturn(allocator)
    when(storageManager.localOrDfsStorageAvailable).thenReturn(true)
    when(storageManager.evictedFileCount).thenReturn(evictedFileCount)
    when(storageManager.evictedLocalFileCount).thenReturn(evictedLocalFileCount)
    when(storageManager.evictedDfsFileCount).thenReturn(evictedDfsFileCount)

    MemoryManager.initialize(celebornConf, storageManager, null)

    val tierMemoryWriter = new MemoryTierWriter(
      celebornConf,
      new ReducePartitionMetaHandler(celebornConf.shuffleRangeReadFilterEnabled, memoryFileInfo),
      numPendingWriters,
      flushNotifier,
      source,
      memoryFileInfo,
      StorageInfo.Type.MEMORY,
      writerContext,
      storageManager)
    tierMemoryWriter
  }

  test("test memory tier writer case1") {

    val memoryTierWriter: MemoryTierWriter = prepareMemoryWriter

    val buf1 = WriterUtils.generateSparkFormatData(UnpooledByteBufAllocator.DEFAULT, 0)
    memoryTierWriter.numPendingWrites.incrementAndGet()
    memoryTierWriter.write(buf1)
    assert(memoryTierWriter.fileInfo.getFileLength === 1024)

    val needEvict = memoryTierWriter.needEvict()
    assert(needEvict === false)

    for (i <- 2 to 80) {
      memoryTierWriter.numPendingWrites.incrementAndGet()
      memoryTierWriter.write(WriterUtils.generateSparkFormatData(
        UnpooledByteBufAllocator.DEFAULT,
        0))
      assert(memoryTierWriter.fileInfo.getFileLength === 1024 * i)
    }

    // 8 MB is lesser than the evict threshold
    assert(memoryTierWriter.needEvict() === false)
    memoryTierWriter.numPendingWrites.incrementAndGet()
    memoryTierWriter.write(WriterUtils.generateSparkFormatData(
      UnpooledByteBufAllocator.DEFAULT,
      0))

    assert(memoryTierWriter.needEvict() === true)

    val filelen = memoryTierWriter.close()
    assert(filelen === 81 * 1024)

    assert(memoryTierWriter.closed === true)

    try {
      memoryTierWriter.write((WriterUtils.generateSparkFormatData(
        UnpooledByteBufAllocator.DEFAULT,
        0)))
      // expect already closed exception here
      assert(false)
    } catch {
      case e: AlreadyClosedException =>
        assert(true)
    }

  }

  test("test memory tier writer case2") {

    val memoryTierWriter: MemoryTierWriter = prepareMemoryWriter

    val buf1 = WriterUtils.generateSparkFormatData(UnpooledByteBufAllocator.DEFAULT, 0)
    memoryTierWriter.numPendingWrites.incrementAndGet()
    memoryTierWriter.write(buf1)
    assert(memoryTierWriter.fileInfo.getFileLength === 1024)

    val needEvict = memoryTierWriter.needEvict()
    assert(needEvict === false)

    memoryTierWriter.destroy(new IOException("test"))
    assert(memoryTierWriter.flushBuffer.refCnt() === 0)

    try {
      memoryTierWriter.write((WriterUtils.generateSparkFormatData(
        UnpooledByteBufAllocator.DEFAULT,
        0)))
      // expect already closed exception here
      assert(false)
    } catch {
      case e: AlreadyClosedException =>
        assert(true)
    }

  }

  private def prepareLocalTierWriter(
      rangeFilter: Boolean,
      celebornConf: CelebornConf = new CelebornConf()): LocalTierWriter = {
    celebornConf.set("celeborn.worker.memoryFileStorage.maxFileSize", "80k")
    celebornConf.set("celeborn.client.shuffle.rangeReadFilter.enabled", rangeFilter.toString)
    val reduceFileMeta = new ReduceFileMeta(celebornConf.shuffleChunkSize)
    val userIdentifier = UserIdentifier("`aa`.`bb`")
    val root = Files.createTempDirectory("celeborn-tier")
    val diskFileInfo = new LocalFileReservation(
      userIdentifier,
      false,
      reduceFileMeta,
      root.resolve("data").toString,
      new DiskInfo("/", Long.MaxValue, 0L, 0L, 0L, StorageInfo.Type.HDD),
      root.toFile,
      new LocalFileReservation.Shuffle(new StampedLock()))
    val numPendingWriters = new AtomicInteger()
    val flushNotifier = new FlushNotifier()
    val source = new WorkerSource(celebornConf)

    val writerContext = new PartitionDataWriterContext(
      1024 * 1024 * 1024,
      PartitionSplitMode.SOFT,
      false,
      new PartitionLocation(
        1,
        0,
        "host",
        1111,
        1112,
        1113,
        1114,
        PartitionLocation.Mode.PRIMARY,
        null),
      "app1-1",
      1,
      userIdentifier,
      PartitionType.REDUCE,
      false,
      false)
    writerContext.setWorkingDir(diskFileInfo.getFile.getParentFile)
    writerContext.setDeviceMonitor(DeviceMonitor.EmptyMonitor())

    val flusher = new LocalFlusher(
      source,
      DeviceMonitor.EmptyMonitor(),
      1,
      NettyUtils.getByteBufAllocator(new TransportConf("test", celebornConf), null, true),
      256,
      "disk1",
      StorageInfo.Type.HDD,
      null,
      celebornConf.workerFlusherBufferSize)
    val storageManager: StorageManager = Mockito.mock(classOf[StorageManager])

    MemoryManager.initialize(celebornConf, storageManager, null)

    new LocalTierWriter(
      celebornConf,
      new ReducePartitionMetaHandler(celebornConf.shuffleRangeReadFilterEnabled, diskFileInfo),
      numPendingWriters,
      flushNotifier,
      flusher,
      source,
      diskFileInfo,
      StorageInfo.Type.HDD,
      writerContext,
      storageManager)
  }

  test("test memory tier evict to local tier writer") {
    val memoryTierWriter: MemoryTierWriter = prepareMemoryWriter
    val localTierWriter = prepareLocalTierWriter(true)

    val buf1 = WriterUtils.generateSparkFormatData(UnpooledByteBufAllocator.DEFAULT, 0)
    memoryTierWriter.numPendingWrites.incrementAndGet()
    memoryTierWriter.write(buf1)
    assert(memoryTierWriter.fileInfo.getFileLength === 1024)

    val needEvict = memoryTierWriter.needEvict()
    assert(needEvict === false)

    for (i <- 2 to 80) {
      memoryTierWriter.numPendingWrites.incrementAndGet()
      memoryTierWriter.write(WriterUtils.generateSparkFormatData(
        UnpooledByteBufAllocator.DEFAULT,
        0))
      assert(memoryTierWriter.fileInfo.getFileLength === 1024 * i)
    }

    // 8 MB is lesser than the evict threshold
    assert(memoryTierWriter.needEvict() === false)
    memoryTierWriter.numPendingWrites.incrementAndGet()
    memoryTierWriter.write(WriterUtils.generateSparkFormatData(
      UnpooledByteBufAllocator.DEFAULT,
      0))

    assert(memoryTierWriter.needEvict() === true)
    memoryTierWriter.evict(localTierWriter)

    localTierWriter.close()
    assert(localTierWriter.fileInfo.getFileLength === 82944)
    assert(
      localTierWriter.fileInfo.getFileMeta.asInstanceOf[ReduceFileMeta].getChunkOffsets.size() == 2)
    assert(
      localTierWriter.fileInfo.getFileMeta.asInstanceOf[ReduceFileMeta].getLastChunkOffset == 82944)
  }

  /**
   * Evicts a memory file holding 81 KB to a new file on the only disk. `failFirstEviction` makes the
   * first attempt fail, and `afterFailure` checks what it left behind. The retry must then create
   * the same file again and complete.
   */
  private def testEvictionRetry[T <: Throwable: ClassTag](name: String)(
      failFirstEviction: (LocalFlusher, File) => Unit,
      afterFailure: (MemoryTierWriter, LocalTierWriter, StorageManager, T) => Unit =
        (_: MemoryTierWriter, target: LocalTierWriter, storageManager: StorageManager, _: T) => {
          assert(!target.fileInfo.asInstanceOf[DiskFileInfo].getFile.exists())
          Mockito.verify(storageManager).unregisterDiskFilePartitionWriter(
            any[PartitionDataWriter],
            any[File],
            any[String],
            any[String],
            eqTo(target.fileInfo.asInstanceOf[DiskFileInfo]))
        }): Unit = test(name) {
    val memoryTierWriter = prepareMemoryWriter
    val memoryManager = MemoryManager.instance()
    val memoryCounterBefore = memoryManager.getMemoryFileStorageCounter
    val diskCounterBefore = memoryManager.getDiskBufferCounter.get()
    for (_ <- 1 to 81) {
      memoryTierWriter.numPendingWrites.incrementAndGet()
      memoryTierWriter.write(WriterUtils.generateSparkFormatData(
        UnpooledByteBufAllocator.DEFAULT,
        0))
    }
    val conf = new CelebornConf()
    val flusher = MockitoSugar.spy(new LocalFlusher(
      new WorkerSource(conf),
      DeviceMonitor.EmptyMonitor(),
      1,
      NettyUtils.getByteBufAllocator(new TransportConf("test", conf), null, true),
      256,
      "disk1",
      StorageInfo.Type.HDD,
      null,
      conf.workerFlusherBufferSize))
    val storageManager = Mockito.mock(classOf[StorageManager])
    val userIdentifier = UserIdentifier("`aa`.`bb`")
    val writerContext = new PartitionDataWriterContext(
      1024 * 1024 * 1024,
      PartitionSplitMode.SOFT,
      false,
      new PartitionLocation(1, 0, "host", 1111, 1112, 1113, 1114, PartitionLocation.Mode.PRIMARY),
      "app1-1",
      1,
      userIdentifier,
      PartitionType.REDUCE,
      false,
      false)
    val dir = Files.createTempDirectory("celeborn-evict")
    writerContext.setWorkingDir(dir.toFile)
    val filePath = dir.resolve("1-0-0").toString

    // Like StoragePolicy, creates the file to evict to on the only disk, and shares the notifier
    // and the pending writes of the memory file, like PartitionDataWriter.
    def createEvictionTarget(): LocalTierWriter = {
      // StorageManager.createDiskFile fails when the file already exists.
      val fileInfo = new LocalFileReservation(
        userIdentifier,
        false,
        new ReduceFileMeta(conf.shuffleChunkSize),
        filePath,
        new DiskInfo("/", Long.MaxValue, 0L, 0L, 0L, StorageInfo.Type.HDD),
        dir.toFile,
        new LocalFileReservation.Shuffle(new StampedLock()))
      new LocalTierWriter(
        conf,
        new ReducePartitionMetaHandler(conf.shuffleRangeReadFilterEnabled, fileInfo),
        memoryTierWriter.numPendingWrites,
        memoryTierWriter.notifier,
        flusher,
        new WorkerSource(conf),
        fileInfo,
        StorageInfo.Type.HDD,
        writerContext,
        storageManager)
    }

    try {
      val failedTarget = createEvictionTarget()
      failFirstEviction(flusher, dir.toFile)
      val failure = intercept[T](memoryTierWriter.evict(failedTarget))
      // Clear an interrupt status restored by the eviction.
      Thread.interrupted()

      // The memory file keeps its data, and its notifier is not failed.
      assert(memoryTierWriter.fileInfo.getFileLength === 81 * 1024)
      assert(memoryTierWriter.flushBuffer.readableBytes() === 81 * 1024)
      assert(memoryTierWriter.notifier.numPendingFlushes.get() === 0)
      assert(!memoryTierWriter.notifier.hasException)
      assert(failedTarget.closed)
      assert(failedTarget.flushBuffer == null)
      afterFailure(memoryTierWriter, failedTarget, storageManager, failure)

      val target = createEvictionTarget()
      memoryTierWriter.evict(target)
      assert(target.close() === 81 * 1024)
      assert(new File(filePath).length() === 81 * 1024)
    } finally {
      Thread.interrupted()
      dir.toFile.setWritable(true)
      restoreCounters(memoryCounterBefore, diskCounterBefore)
      FileUtils.deleteDirectory(dir.toFile)
    }
  }

  testEvictionRetry[InterruptedException](
    "a failed eviction can be retried when its flush is not queued")((flusher, _) =>
    Mockito.doAnswer(_ => throw new InterruptedException("injected"))
      .doCallRealMethod()
      .when(flusher).addTask(any[FlushTask], any[Long], any[Int]))

  testEvictionRetry[IOException](
    "a failed eviction can be retried when queueing its flush times out")((flusher, _) =>
    Mockito.doReturn(false, Nil: _*)
      .doCallRealMethod()
      .when(flusher).addTask(any[FlushTask], any[Long], any[Int]))

  testEvictionRetry[OutOfMemoryError](
    "a failed eviction can be retried when the buffer for the next writes can not be taken")(
    (flusher, _) =>
      Mockito.doAnswer(_ => throw new OutOfMemoryError("injected"))
        .doCallRealMethod()
        .when(flusher).takeBuffer())

  testEvictionRetry[InterruptedException](
    "a failed eviction can be retried when returning the buffer of the target is interrupted")(
    // Swapping in the flush buffer of the memory file returns the buffer of the target to the
    // flusher, whose queue throws when the thread is interrupted.
    (_, _) => Thread.currentThread().interrupt())

  testEvictionRetry[InterruptedException](
    "a failed eviction hands the target that could not be deleted to the storage manager")(
    (flusher, dir) => {
      Mockito.doAnswer(_ => throw new InterruptedException("injected"))
        .doCallRealMethod()
        .when(flusher).addTask(any[FlushTask], any[Long], any[Int])
      assert(dir.setWritable(false))
      assume(!dir.canWrite, "files can still be deleted from a read-only dir")
    },
    (_, target, storageManager, failure) => {
      val fileInfo = target.fileInfo.asInstanceOf[DiskFileInfo]
      assert(fileInfo.getFile.exists())
      assert(failure.getSuppressed.exists(_.getMessage.startsWith("Failed to delete")))
      // StorageManagerSuite covers the retried deletion.
      Mockito.verify(storageManager).keepUndeletedDiscardedFile(StorageManager.DiscardedFile(
        target.shuffleKey,
        fileInfo))

      fileInfo.getFile.getParentFile.setWritable(true)
      assert(fileInfo.getFile.delete())
    })

  test("memory tier eviction keeps map ids written before the eviction") {
    val memoryTierWriter = prepareMemoryWriter(rangeFilter = true)
    val localTierWriter = prepareLocalTierWriter(true)
    def push(writer: TierWriterBase, mapId: Int): Unit = {
      val buf = WriterUtils.generateSparkFormatData(UnpooledByteBufAllocator.DEFAULT, mapId)
      writer.numPendingWrites.incrementAndGet()
      writer.write(buf)
      buf.release()
    }

    (0 until 4).foreach(push(memoryTierWriter, _))
    memoryTierWriter.evict(localTierWriter)
    (4 until 6).foreach(push(localTierWriter, _))
    localTierWriter.close()

    val bitmap = localTierWriter.metaHandler.getMapIdBitmap().get
    assert(bitmap.getCardinality === 6)
    assert((0 until 6).forall(bitmap.contains))
  }

  private def partitionDataWriterOver(
      tierWriter: TierWriterBase,
      policy: StoragePolicy,
      storageManager: StorageManager = Mockito.mock(classOf[StorageManager]))
      : PartitionDataWriter = {
    val conf = new CelebornConf()
    when(storageManager.storagePolicy).thenReturn(policy)
    // doReturn, so that stubbing a spy does not call the real method.
    MockitoSugar.doReturn(tierWriter).when(policy).createFileWriter(
      any[PartitionDataWriterContext],
      any[AtomicInteger],
      any[FlushNotifier])
    val userIdentifier = UserIdentifier("`aa`.`bb`")
    val context = new PartitionDataWriterContext(
      1024 * 1024 * 1024,
      PartitionSplitMode.SOFT,
      false,
      new PartitionLocation(1, 0, "host", 1111, 1112, 1113, 1114, PartitionLocation.Mode.PRIMARY),
      "app1-1",
      1,
      userIdentifier,
      PartitionType.REDUCE,
      false,
      false)
    new PartitionDataWriter(
      storageManager,
      new WorkerSource(conf),
      conf,
      DeviceMonitor.EmptyMonitor(),
      context)
  }

  test("evicting a file that is no longer in memory is a no-op") {
    val localTierWriter = prepareLocalTierWriter(false)
    val policy = Mockito.mock(classOf[StoragePolicy])
    val writer = partitionDataWriterOver(localTierWriter, policy)

    writer.evict(true)
    writer.evict(false)

    Mockito.verify(policy, Mockito.never()).getEvictedFileWriter(
      any[TierWriterBase],
      any[PartitionDataWriterContext],
      any[AtomicInteger],
      any[FlushNotifier])
    assert(writer.getCurrentFileInfo eq localTierWriter.fileInfo)
    localTierWriter.close()
  }

  test("a device error destroys a local file only on the same device") {
    val conf = new CelebornConf()
    val vda = new DeviceInfo("vda")
    val diskInfos = new ConcurrentHashMap[String, DiskInfo]()
    diskInfos.put("disk1", new DiskInfo("disk1", List.empty, vda, conf))
    diskInfos.put("disk1b", new DiskInfo("disk1b", List.empty, vda, conf))
    diskInfos.put("disk2", new DiskInfo("disk2", List.empty, new DeviceInfo("vdb"), conf))
    // The local file is on disk1, see prepareLocalTierWriter.
    Seq("disk1" -> true, "disk1b" -> true, "disk2" -> false).foreach {
      case (reportedMountPoint, destroyed) =>
        val localTierWriter = prepareLocalTierWriter(false)
        val storageManager = Mockito.mock(classOf[StorageManager])
        when(storageManager.diskInfos).thenReturn(diskInfos)
        val writer = partitionDataWriterOver(
          localTierWriter,
          Mockito.mock(classOf[StoragePolicy]),
          storageManager)

        writer.notifyError(reportedMountPoint, DiskStatus.CRITICAL_ERROR)

        assert(localTierWriter.closed === destroyed, reportedMountPoint)
        if (!destroyed) {
          localTierWriter.close()
        }
    }
  }

  test("a delayed device notification cannot destroy a later eviction to the same disk") {
    val manager = Mockito.mock(classOf[StorageManager])
    val policy = Mockito.mock(classOf[StoragePolicy])
    val writer = partitionDataWriterOver(prepareMemoryWriter, policy, manager)
    val previous = prepareLocalTierWriter(false)
    val target = previous.fileInfo.asInstanceOf[LocalFileReservation]
    when(manager.getDiskFileInfo(any[String], any[String])).thenReturn(target)
    when(manager.diskInfos).thenReturn(new ConcurrentHashMap[String, DiskInfo]())
    writer.notifyError("other", DiskStatus.CRITICAL_ERROR)
    assert(!target.deviceFailed)
    writer.notifyError(target.disk.mountPoint, DiskStatus.CRITICAL_ERROR)
    assert(target.deviceFailed)
    Mockito.verify(manager, Mockito.never()).deferWriterCleanup(any[String], any[Runnable])
    previous.discard()

    val retry = prepareLocalTierWriter(false)
    when(policy.getEvictedFileWriter(
      any[TierWriterBase],
      any[PartitionDataWriterContext],
      any[AtomicInteger],
      any[FlushNotifier])).thenReturn(retry)
    writer.evict(false)
    assert(!writer.isClosed && writer.getException == null)
    writer.close()
  }

  test("a device error does not destroy a memory file") {
    val memoryTierWriter = prepareMemoryWriter
    val writer = partitionDataWriterOver(memoryTierWriter, Mockito.mock(classOf[StoragePolicy]))
    try {
      // E.g. an in-flight error for an eviction target that was rolled back.
      writer.notifyError("disk1", DiskStatus.CRITICAL_ERROR)
      assert(!memoryTierWriter.closed)
      assert(writer.getException == null)
    } finally {
      memoryTierWriter.destroy(new IOException("test cleanup"))
    }
  }

  /**
   * Runs `body` on a partition data writer over a memory file holding 81 KB, more than its max
   * size, with a real storage policy whose evict destinations can not be created, because
   * creating a disk file fails with `createDiskFileFailure`.
   */
  private def withUnevictableMemoryFile(
      conf: CelebornConf,
      createDiskFileFailure: () => Throwable = () => new IOException("No available disks"))(
      body: (PartitionDataWriter, StorageManager) => Unit): Unit = {
    val memoryTierWriter = prepareMemoryWriter
    for (_ <- 1 to 81) {
      memoryTierWriter.numPendingWrites.incrementAndGet()
      memoryTierWriter.write(WriterUtils.generateSparkFormatData(
        UnpooledByteBufAllocator.DEFAULT,
        0))
    }
    assert(memoryTierWriter.needEvict())
    val storageManager = Mockito.mock(classOf[StorageManager])
    when(storageManager.localOrDfsStorageAvailable).thenReturn(true)
    Mockito.doAnswer(_ => throw createDiskFileFailure())
      .when(storageManager).createDiskFile(
        any[PartitionLocation],
        any[String],
        any[Int],
        any[String],
        any[UserIdentifier],
        any[PartitionType],
        any[Boolean],
        any[StorageInfo.Type])
    val policy = MockitoSugar.spy(new StoragePolicy(conf, storageManager, new WorkerSource(conf)))
    val writer = partitionDataWriterOver(memoryTierWriter, policy, storageManager)
    try {
      body(writer, storageManager)
      assert(writer.getCurrentFileInfo eq memoryTierWriter.fileInfo)
      assert(memoryTierWriter.fileInfo.getFileLength === 81 * 1024)
      assert(!memoryTierWriter.closed)
    } finally {
      memoryTierWriter.destroy(new IOException("test cleanup"))
    }
  }

  private def testEvictionWithNoStorage(
      reason: String,
      conf: CelebornConf,
      checkFailure: CelebornIOException => Unit): Unit = {
    test(s"eviction fails and keeps the memory file when $reason") {
      withUnevictableMemoryFile(conf) { (writer, _) =>
        // The memory manager evicts under memory pressure.
        checkFailure(intercept[CelebornIOException](writer.evict(true)))
        // A write evicts when the memory file exceeds its max size.
        val data = WriterUtils.generateSparkFormatData(UnpooledByteBufAllocator.DEFAULT, 0)
        try {
          checkFailure(intercept[CelebornIOException](writer.write(data)))
        } finally {
          data.release()
        }
      }
    }
  }

  // The default evict policy evicts memory files to SSD, HDD, HDFS, S3 or OSS.
  testEvictionWithNoStorage(
    "no storage in the evict policy is available",
    new CelebornConf(),
    e => {
      assert(e.getMessage.contains("Create file failed"))
      // The first failure is the cause, and the failures of the other 4 storage types are kept.
      assert(e.getCause.getMessage === "No available disks")
      assert(e.getSuppressed.length === 4)
    })

  testEvictionWithNoStorage(
    "there is no evict policy for memory files",
    new CelebornConf().set(CelebornConf.WORKER_STORAGE_EVICT_POLICY.key, "SSD,HDFS"),
    e => assert(e.getMessage.contains("No evict policy")))

  Seq[(String, () => Throwable)](
    // A DFS writer wraps an InterruptedException in a RuntimeException.
    "is interrupted" -> (() => new RuntimeException(new InterruptedException("injected"))),
    // An interrupted cleanup restores the interrupt status, and only suppresses the interruption.
    "fails and its cleanup is interrupted" -> (() => {
      Thread.currentThread().interrupt()
      val e = new IOException("injected")
      e.addSuppressed(new InterruptedException("injected"))
      e
    })).foreach { case (how, failure) =>
    test(s"eviction stops and keeps the interrupt status when creating the file $how") {
      withUnevictableMemoryFile(new CelebornConf(), failure) { (writer, storageManager) =>
        try {
          val e = intercept[CelebornIOException](writer.evict(true))
          assert(e.getMessage.startsWith("Interrupted"))
          assert(Thread.currentThread().isInterrupted)
        } finally {
          Thread.interrupted()
        }
        // The next storage type in the evict policy is not tried.
        Mockito.verify(storageManager).createDiskFile(
          any[PartitionLocation],
          any[String],
          any[Int],
          any[String],
          any[UserIdentifier],
          any[PartitionType],
          any[Boolean],
          any[StorageInfo.Type])
      }
    }
  }

  test("destroying an uncommitted memory file releases its memory file storage") {
    val memoryTierWriter = prepareMemoryWriter
    val memoryManager = MemoryManager.instance()
    val counterBefore = memoryManager.getMemoryFileStorageCounter
    (1 to 4).foreach { _ =>
      val buf = WriterUtils.generateSparkFormatData(UnpooledByteBufAllocator.DEFAULT, 0)
      memoryTierWriter.numPendingWrites.incrementAndGet()
      memoryTierWriter.write(buf)
      buf.release()
    }
    assert(memoryManager.getMemoryFileStorageCounter === counterBefore + 4 * 1024)

    memoryTierWriter.destroy(new IOException("test"))

    assert(memoryManager.getMemoryFileStorageCounter === counterBefore)
    assert(memoryTierWriter.flushBuffer.refCnt() === 0)
  }

  Seq(false, true).foreach { failClose =>
    val closed = if (failClose) "whose close failed" else "that was closed"
    test(s"destroying a memory writer $closed releases its buffer and bytes once") {
      val memoryTierWriter = prepareMemoryWriter
      val memoryManager = MemoryManager.instance()
      val counterBefore = memoryManager.getMemoryFileStorageCounter
      val buf = WriterUtils.generateSparkFormatData(UnpooledByteBufAllocator.DEFAULT, 0)
      memoryTierWriter.numPendingWrites.incrementAndGet()
      memoryTierWriter.write(buf)
      buf.release()

      if (failClose) {
        memoryTierWriter.notifier.setException(new IOException("test"))
        intercept[IOException](memoryTierWriter.close())
      } else {
        memoryTierWriter.close()
      }
      // Even a failed close hands the buffer to the file info.
      val memoryFileInfo = memoryTierWriter.fileInfo.asInstanceOf[MemoryFileInfo]
      val buffer = memoryFileInfo.getBuffer
      assert(buffer.refCnt() === 1)
      assert(memoryManager.getMemoryFileStorageCounter === counterBefore + 1024)
      // A reader still holds the buffer, so releasing it twice would free it under the reader.
      buffer.retain()

      memoryTierWriter.destroy(new IOException("test"))

      assert(memoryManager.getMemoryFileStorageCounter === counterBefore)
      assert(buffer.refCnt() === 1)
      // Shuffle expiry releases the file info again.
      assert(memoryFileInfo.releaseMemoryBuffers() === 0)
      assert(buffer.release())
    }
  }

  Seq(false, true).foreach { committed =>
    val state = if (committed) "a committed" else "an open"
    test(s"evicting $state memory file leaves the evicted buffer to the new tier") {
      val memoryTierWriter = prepareMemoryWriter
      val localTierWriter = prepareLocalTierWriter(false)
      val memoryManager = MemoryManager.instance()
      val counterBefore = memoryManager.getMemoryFileStorageCounter
      val buf = WriterUtils.generateSparkFormatData(UnpooledByteBufAllocator.DEFAULT, 0)
      memoryTierWriter.numPendingWrites.incrementAndGet()
      memoryTierWriter.write(buf)
      buf.release()
      if (committed) {
        memoryTierWriter.close()
      }

      memoryTierWriter.evict(localTierWriter)
      // Neither the evicted writer nor its file info may release the evicted bytes again.
      memoryTierWriter.returnBuffer(true)
      val memoryFileInfo = memoryTierWriter.fileInfo.asInstanceOf[MemoryFileInfo]

      assert(memoryTierWriter.flushBuffer == null)
      assert(memoryFileInfo.releaseMemoryBuffers() === 0)
      assert(memoryManager.getMemoryFileStorageCounter === counterBefore)
      assert(localTierWriter.close() === 1024)
    }
  }

  test("a memory file buffer is released only once") {
    val memoryFileInfo =
      new MemoryFileInfo(UserIdentifier("`aa`.`bb`"), false, new ReduceFileMeta(1024))
    val buffer = UnpooledByteBufAllocator.DEFAULT.compositeBuffer()
    buffer.addComponent(true, UnpooledByteBufAllocator.DEFAULT.buffer(16).writeZero(16))
    memoryFileInfo.setBuffer(buffer)

    assert(memoryFileInfo.releaseMemoryBuffers() === 16)
    assert(memoryFileInfo.releaseMemoryBuffers() === 0)
    assert(buffer.refCnt() === 0)
  }

  test("test local tier writer with range filter on ") {
    val localTierWriter = prepareLocalTierWriter(true)
    for (i <- 1 to 10) {
      localTierWriter.numPendingWrites.incrementAndGet()
      localTierWriter.write(WriterUtils.generateSparkFormatData(
        UnpooledByteBufAllocator.DEFAULT,
        0))
    }

    localTierWriter.close()

    assert(10240 === localTierWriter.fileInfo.getFileLength)
    assert(
      localTierWriter.metaHandler.asInstanceOf[ReducePartitionMetaHandler].mapIdBitMap.isDefined)
    assert(
      localTierWriter.fileInfo.getFileMeta.asInstanceOf[ReduceFileMeta].getChunkOffsets.size() == 2)
    assert(
      localTierWriter.fileInfo.getFileMeta.asInstanceOf[ReduceFileMeta].getLastChunkOffset == 10240)
  }

  test("test local tier writer with range filter off ") {
    val localTierWriter = prepareLocalTierWriter(false)
    for (i <- 1 to 10) {
      localTierWriter.numPendingWrites.incrementAndGet()
      localTierWriter.write(WriterUtils.generateSparkFormatData(
        UnpooledByteBufAllocator.DEFAULT,
        0))
    }

    localTierWriter.close()

    assert(10240 === localTierWriter.fileInfo.getFileLength)
    assert(
      !localTierWriter.metaHandler.asInstanceOf[ReducePartitionMetaHandler].mapIdBitMap.isDefined)
    assert(
      localTierWriter.fileInfo.getFileMeta.asInstanceOf[ReduceFileMeta].getChunkOffsets.size() == 2)
    assert(
      localTierWriter.fileInfo.getFileMeta.asInstanceOf[ReduceFileMeta].getLastChunkOffset == 10240)

  }

  test("test local tier writer with fsync enabled") {
    val conf = new CelebornConf()
    conf.set("celeborn.worker.commitFiles.fsync", "true")
    val localTierWriter = prepareLocalTierWriter(false, conf)

    assert(localTierWriter.commitFilesFsync === true)
    for (i <- 1 to 10) {
      localTierWriter.numPendingWrites.incrementAndGet()
      localTierWriter.write(WriterUtils.generateSparkFormatData(
        UnpooledByteBufAllocator.DEFAULT,
        0))
    }

    val fileLen = localTierWriter.close()
    assert(fileLen == 10240)
    assert(localTierWriter.closed === true)
  }

  test("memory tier writer should preserve state on pre-insertion OOM") {
    val memoryTierWriter = prepareMemoryWriter
    val failure = new OutOfMemoryError("component creation failed")
    val buf = new PreInsertionOomByteBuf(
      WriterUtils.generateSparkFormatData(UnpooledByteBufAllocator.DEFAULT, 0),
      failure)
    val refCntBeforeWrite = buf.refCnt()
    val memoryManager = MemoryManager.instance()
    val memoryCounterBefore = memoryManager.getMemoryFileStorageCounter
    val diskCounterBefore = memoryManager.getDiskBufferCounter.get()
    val fileLengthBefore = memoryTierWriter.fileInfo.getFileLength
    val writerIndexBefore = memoryTierWriter.flushBuffer.writerIndex()
    val numComponentsBefore = memoryTierWriter.flushBuffer.numComponents()
    var callerReferenceReleased = false

    try {
      memoryTierWriter.numPendingWrites.incrementAndGet()
      val thrown = intercept[OutOfMemoryError](memoryTierWriter.write(buf))

      assert(thrown eq failure)
      assert(memoryTierWriter.flushBuffer.writerIndex() === writerIndexBefore)
      assert(memoryTierWriter.flushBuffer.numComponents() === numComponentsBefore)
      assert(memoryManager.getMemoryFileStorageCounter === memoryCounterBefore)
      assert(memoryManager.getDiskBufferCounter.get() === diskCounterBefore)
      assert(memoryTierWriter.fileInfo.getFileLength === fileLengthBefore)
      assert(buf.refCnt() === refCntBeforeWrite)
      assert(buf.release())
      callerReferenceReleased = true
      assert(buf.refCnt() === 0)
    } finally {
      memoryTierWriter.destroy(new IOException("test cleanup"))
      restoreCounters(memoryCounterBefore, diskCounterBefore)
      if (!callerReferenceReleased && buf.refCnt() > 0) {
        buf.release(buf.refCnt())
      }
    }
  }

  test("memory tier writer should preserve state on composite buffer capacity overflow") {
    val memoryTierWriter = prepareMemoryWriter
    val buf = WriterUtils.generateSparkFormatData(UnpooledByteBufAllocator.DEFAULT, 0)
    val refCntBeforeWrite = buf.refCnt()
    val memoryManager = MemoryManager.instance()
    val memoryCounterBefore = memoryManager.getMemoryFileStorageCounter
    val diskCounterBefore = memoryManager.getDiskBufferCounter.get()
    val fileLengthBefore = memoryTierWriter.fileInfo.getFileLength
    val overflowBuffer = capacityOverflowFlushBuffer()
    val writerIndexBefore = overflowBuffer.writerIndex()
    val numComponentsBefore = overflowBuffer.numComponents()
    val originalFlushBuffer = memoryTierWriter.flushBuffer
    memoryTierWriter.flushBuffer = overflowBuffer
    originalFlushBuffer.release()
    var callerReferenceReleased = false

    try {
      memoryTierWriter.numPendingWrites.incrementAndGet()
      val thrown = intercept[IllegalArgumentException](memoryTierWriter.write(buf))

      assert(thrown.getMessage.contains("overflow"))
      assert(overflowBuffer.writerIndex() === writerIndexBefore)
      assert(overflowBuffer.numComponents() === numComponentsBefore)
      assert(memoryManager.getMemoryFileStorageCounter === memoryCounterBefore)
      assert(memoryTierWriter.fileInfo.getFileLength === fileLengthBefore)
      assert(buf.refCnt() === refCntBeforeWrite)
      assert(buf.release())
      callerReferenceReleased = true
      assert(buf.refCnt() === 0)
    } finally {
      memoryTierWriter.destroy(new IOException("test cleanup"))
      restoreCounters(memoryCounterBefore, diskCounterBefore)
      if (!callerReferenceReleased && buf.refCnt() > 0) {
        buf.release(buf.refCnt())
      }
    }
  }

  test("memory tier writer should account data added before consolidation OOM") {
    val memoryTierWriter = prepareMemoryWriter
    val memoryFileInfo = memoryTierWriter.fileInfo.asInstanceOf[MemoryFileInfo]
    val buf = WriterUtils.generateSparkFormatData(UnpooledByteBufAllocator.DEFAULT, 0)
    val numBytes = buf.readableBytes()
    val refCntBeforeWrite = buf.refCnt()
    val memoryManager = MemoryManager.instance()
    val memoryCounterBefore = memoryManager.getMemoryFileStorageCounter
    val diskCounterBefore = memoryManager.getDiskBufferCounter.get()
    val fileLengthBefore = memoryTierWriter.fileInfo.getFileLength
    val failure = new OutOfMemoryError("consolidation failed")
    val failingBuffer = consolidationOomFlushBuffer(failure)
    val numComponentsBefore = failingBuffer.numComponents()
    val originalFlushBuffer = memoryTierWriter.flushBuffer
    memoryTierWriter.flushBuffer = failingBuffer
    originalFlushBuffer.release()
    var memoryBufferReleased = false
    var callerReferenceReleased = false

    try {
      memoryTierWriter.numPendingWrites.incrementAndGet()
      val thrown = intercept[OutOfMemoryError](memoryTierWriter.write(buf))

      assert(thrown eq failure)
      assert(failingBuffer.writerIndex() === numBytes)
      assert(failingBuffer.readableBytes() === numBytes)
      assert(failingBuffer.numComponents() === numComponentsBefore + 1)
      assert(memoryManager.getMemoryFileStorageCounter === memoryCounterBefore + numBytes)
      assert(memoryTierWriter.fileInfo.getFileLength === fileLengthBefore + numBytes)
      assert(buf.refCnt() === refCntBeforeWrite + 1)

      memoryTierWriter.numPendingWrites.set(0)
      assert(memoryTierWriter.close() === fileLengthBefore + numBytes)
      val releasedBytes = memoryFileInfo.releaseMemoryBuffers()
      memoryBufferReleased = true
      memoryManager.releaseMemoryFileStorage(releasedBytes)
      assert(releasedBytes === numBytes)
      assert(memoryManager.getMemoryFileStorageCounter === memoryCounterBefore)
      assert(buf.refCnt() === refCntBeforeWrite)
      assert(buf.release())
      callerReferenceReleased = true
      assert(buf.refCnt() === 0)
    } finally {
      if (!memoryTierWriter.closed) {
        memoryTierWriter.destroy(new IOException("test cleanup"))
      } else if (!memoryBufferReleased && memoryFileInfo.getBuffer.refCnt() > 0) {
        val releasedBytes = memoryFileInfo.releaseMemoryBuffers()
        memoryManager.releaseMemoryFileStorage(releasedBytes)
      }
      restoreCounters(memoryCounterBefore, diskCounterBefore)
      if (!callerReferenceReleased && buf.refCnt() > 0) {
        buf.release(buf.refCnt())
      }
    }
  }

  test("local tier writer should account data added before consolidation OOM") {
    val localTierWriter = prepareLocalTierWriter(false)
    val buf = WriterUtils.generateSparkFormatData(UnpooledByteBufAllocator.DEFAULT, 0)
    val numBytes = buf.readableBytes()
    val refCntBeforeWrite = buf.refCnt()
    val memoryManager = MemoryManager.instance()
    val memoryCounterBefore = memoryManager.getMemoryFileStorageCounter
    val diskCounterBefore = memoryManager.getDiskBufferCounter.get()
    val failure = new OutOfMemoryError("consolidation failed")
    val failingBuffer = consolidationOomFlushBuffer(failure)
    val numComponentsBefore = failingBuffer.numComponents()
    val originalFlushBuffer = localTierWriter.flushBuffer
    localTierWriter.flushBuffer = failingBuffer
    localTierWriter.getFlusher.returnBuffer(originalFlushBuffer, false)
    var flushBufferReleased = false
    var callerReferenceReleased = false

    try {
      localTierWriter.numPendingWrites.incrementAndGet()
      val thrown = intercept[OutOfMemoryError](localTierWriter.write(buf))

      assert(thrown eq failure)
      assert(failingBuffer.writerIndex() === numBytes)
      assert(failingBuffer.readableBytes() === numBytes)
      assert(failingBuffer.numComponents() === numComponentsBefore + 1)
      assert(memoryManager.getDiskBufferCounter.get() === diskCounterBefore + numBytes)
      assert(buf.refCnt() === refCntBeforeWrite + 1)

      localTierWriter.returnBuffer(false)
      assert(memoryManager.getDiskBufferCounter.get() === diskCounterBefore)
      assert(failingBuffer.writerIndex() === 0)
      assert(failingBuffer.numComponents() === 0)
      assert(buf.refCnt() === refCntBeforeWrite)
      val returnedBuffer = localTierWriter.getFlusher.takeBuffer()
      assert(returnedBuffer eq failingBuffer)
      assert(returnedBuffer.release())
      flushBufferReleased = true

      localTierWriter.numPendingWrites.set(0)
      localTierWriter.close()
      assert(buf.release())
      callerReferenceReleased = true
      assert(buf.refCnt() === 0)
    } finally {
      if (!flushBufferReleased) {
        if (localTierWriter.flushBuffer != null) {
          localTierWriter.flushBuffer.release()
          localTierWriter.flushBuffer = null
        } else if (failingBuffer.refCnt() > 0) {
          val returnedBuffer = localTierWriter.getFlusher.takeBuffer()
          returnedBuffer.release()
        }
      }
      localTierWriter.numPendingWrites.set(0)
      if (!localTierWriter.closed) {
        localTierWriter.close()
      }
      restoreCounters(memoryCounterBefore, diskCounterBefore)
      if (!callerReferenceReleased && buf.refCnt() > 0) {
        buf.release(buf.refCnt())
      }
    }
  }

  /** A DFS flusher the suite can stop; production flushers live as long as the worker. */
  private class StoppableDfsFlusher(conf: CelebornConf, reuseCopyBuffer: Boolean = false)
    extends Flusher(
      new WorkerSource(conf),
      1,
      NettyUtils.getByteBufAllocator(new TransportConf("test", conf), null, true),
      256,
      null,
      "HDFS",
      reuseCopyBuffer,
      conf.workerHdfsFlusherBufferSize) {
    override def processIOException(e: IOException, deviceErrorType: DiskStatus): Unit = {}

    override def getFlushTimeMetric(): String = WorkerSource.FLUSH_HDFS_DATA_TIME

    def stop(): Unit = {
      stopFlag.set(true)
      workers.foreach(_.shutdownNow())
      bufferQueue.asScala.foreach(_.release())
      bufferQueue.clear()
    }
  }

  private lazy val dfsFlusher = new StoppableDfsFlusher(new CelebornConf())
  private lazy val copyBufferDfsFlusher = new StoppableDfsFlusher(new CelebornConf(), true)

  override def afterAll(): Unit = {
    dfsFlusher.stop()
    copyBufferDfsFlusher.stop()
    super.afterAll()
  }

  /**
   * Runs `body` on a DFS writer holding 1024 bytes. Creating a file ending in `failOn` fails, and
   * so do the first `failedDataFileCreates` creates of the data file.
   */
  private def withDfsTierWriter(
      failOn: String = null,
      failAppendClose: Boolean = false,
      failedDataFileCreates: Int = 0,
      setReplicationCalls: AtomicInteger = new AtomicInteger(),
      minimumPartSize: Long = 0L,
      chunkSize: String = null,
      flushes: scala.collection.mutable.Buffer[(Int, Boolean)] =
        scala.collection.mutable.Buffer[(Int, Boolean)]())(
      body: (DfsTierWriter, DiskFileInfo, FileSystem) => Unit): Unit = {
    val conf = new CelebornConf()
      .set(CelebornConf.WORKER_WRITER_HDFS_CREATE_AUXILIARY_FILE_MAX_RETRIES.key, "0")
      .set(CelebornConf.WORKER_REUSE_HDFS_OUTPUT_STREAM_ENABLED.key, "false")
    if (chunkSize != null) conf.set(CelebornConf.SHUFFLE_CHUNK_SIZE.key, chunkSize)
    val dataFileCreatesToFail = new AtomicInteger(failedDataFileCreates)
    val fs = new RawLocalFileSystem() {
      override def create(
          f: Path,
          overwrite: Boolean,
          bufferSize: Int,
          replication: Short,
          blockSize: Long,
          progress: Progressable): FSDataOutputStream = {
        if (failOn != null && f.getName.endsWith(failOn)) throw new IOException("injected")
        val out = super.create(f, overwrite, bufferSize, replication, blockSize, progress)
        if (f.getName == "1-0-0" && dataFileCreatesToFail.getAndDecrement() > 0) {
          out.close()
          throw new IOException("injected data file create failure")
        }
        out
      }

      override def setReplication(src: Path, replication: Short): Boolean = {
        setReplicationCalls.incrementAndGet()
        super.setReplication(src, replication)
      }

      // Drops the appended bytes and fails on close, like an append that never persisted.
      override def append(f: Path, bufferSize: Int, progress: Progressable): FSDataOutputStream =
        if (!failAppendClose) super.append(f, bufferSize, progress)
        else new FSDataOutputStream(
          new OutputStream {
            override def write(b: Int): Unit = {}
            override def close(): Unit = throw new IOException("append close failed")
          },
          null)
    }
    fs.initialize(URI.create("file:///"), new Configuration())
    val hadoopFsBefore = StorageManager.hadoopFs
    StorageManager.hadoopFs = Map[StorageInfo.Type, FileSystem](StorageInfo.Type.HDFS -> fs).asJava
    val dir = Files.createTempDirectory("celeborn-dfs")
    try {
      val userIdentifier = UserIdentifier("`aa`.`bb`")
      val fileInfo = new DiskFileInfo(
        userIdentifier,
        false,
        new ReduceFileMeta(conf.shuffleChunkSize),
        dir.resolve("1-0-0").toUri.toString,
        StorageInfo.Type.HDFS)
      val writerContext = new PartitionDataWriterContext(
        1024 * 1024 * 1024,
        PartitionSplitMode.SOFT,
        false,
        new PartitionLocation(1, 0, "host", 1111, 1112, 1113, 1114, PartitionLocation.Mode.PRIMARY),
        "app1-1",
        1,
        userIdentifier,
        PartitionType.REDUCE,
        false,
        false)
      val storageManager: StorageManager = Mockito.mock(classOf[StorageManager])
      MemoryManager.initialize(conf, storageManager, null)
      val dfsTierWriter = new DfsTierWriter(
        conf,
        new ReducePartitionMetaHandler(conf.shuffleRangeReadFilterEnabled, fileInfo),
        new AtomicInteger(),
        new FlushNotifier(),
        dfsFlusher,
        new WorkerSource(conf),
        fileInfo,
        StorageInfo.Type.HDFS,
        writerContext,
        storageManager) {
        // Stands in for the S3 or OSS minimum part size on the local file system.
        override protected def minPartSize: Long = minimumPartSize

        // Each flush task uploads one multipart part on S3 or OSS.
        override def genFlushTask(finalFlush: Boolean, keepBuffer: Boolean): FlushTask = {
          flushes += ((flushBuffer.readableBytes(), finalFlush))
          super.genFlushTask(finalFlush, keepBuffer)
        }
      }
      val buf = WriterUtils.generateSparkFormatData(UnpooledByteBufAllocator.DEFAULT, 0)
      dfsTierWriter.numPendingWrites.incrementAndGet()
      dfsTierWriter.write(buf)
      buf.release()
      body(dfsTierWriter, fileInfo, fs)
    } finally {
      StorageManager.hadoopFs = hadoopFsBefore
      fs.close()
      FileUtils.deleteDirectory(dir.toFile)
    }
  }

  test("dfs tier writer keeps its copy when the peer success file exists") {
    withDfsTierWriter() { (dfsTierWriter, fileInfo, fs) =>
      val dataPath = fileInfo.getDfsPath.toString
      fs.create(new Path(dataPath.dropRight(1) + "1" + Utils.SUFFIX_HDFS_WRITE_SUCCESS)).close()

      assert(dfsTierWriter.close() === 1024)
      assert(fs.getFileStatus(fileInfo.getDfsPath).getLen === 1024)
      assert(fs.exists(fileInfo.getDfsIndexPath))
      assert(fs.exists(fileInfo.getDfsWriterSuccessPath))
    }
  }

  test("dfs tier writer persists its data and is initialized when creating its file is retried") {
    val setReplicationCalls = new AtomicInteger()
    withDfsTierWriter(failedDataFileCreates = 1, setReplicationCalls = setReplicationCalls) {
      (dfsTierWriter, fileInfo, fs) =>
        assert(setReplicationCalls.get() === 1)
        assert(dfsTierWriter.close() === 1024)
        // The data was persisted, not written to a closed stream.
        assert(fs.getFileStatus(fileInfo.getDfsPath).getLen === 1024)
    }
  }

  test("dfs tier writer fails close when its index cannot be written") {
    withDfsTierWriter(failOn = Utils.INDEX_SUFFIX) { (dfsTierWriter, fileInfo, fs) =>
      intercept[IOException](dfsTierWriter.close())
      assert(!fs.exists(fileInfo.getDfsWriterSuccessPath))
    }
  }

  test("dfs tier writer reports the flush failure when its index also fails") {
    withDfsTierWriter(failOn = Utils.INDEX_SUFFIX) { (dfsTierWriter, _, _) =>
      dfsTierWriter.notifier.setException(new IOException("flush failed"))
      assert(intercept[IOException](dfsTierWriter.close()).getMessage === "flush failed")
    }
  }

  test("dfs tier writer fails close when its append stream cannot be closed") {
    // Stream reuse is off, so each flush appends and closes its own stream.
    withDfsTierWriter(failAppendClose = true) { (dfsTierWriter, fileInfo, fs) =>
      assert(intercept[IOException](dfsTierWriter.close()).getMessage === "append close failed")
      assert(fs.getFileStatus(fileInfo.getDfsPath).getLen === 0)
    }
  }

  test("dfs tier writer still commits when only the success file cannot be written") {
    withDfsTierWriter(failOn = Utils.SUFFIX_HDFS_WRITE_SUCCESS) { (dfsTierWriter, fileInfo, fs) =>
      assert(dfsTierWriter.close() === 1024)
      assert(fs.exists(fileInfo.getDfsIndexPath))
    }
  }

  test("S3 and OSS parts but the last are cut at the store's minimum part size") {
    assert(DfsTierWriter.minPartSize(StorageInfo.Type.S3) === DfsTierWriter.S3_MIN_PART_SIZE)
    assert(DfsTierWriter.minPartSize(StorageInfo.Type.OSS) === DfsTierWriter.OSS_MIN_PART_SIZE)
    // HDFS appends to one file, so any buffer size can be flushed.
    assert(DfsTierWriter.minPartSize(StorageInfo.Type.HDFS) === 0L)
  }

  test("hdfs tier writer still flushes a small buffer") {
    withDfsTierWriter() { (dfsTierWriter, fileInfo, fs) =>
      assert(dfsTierWriter.flushBuffer.readableBytes() === 1024)
      dfsTierWriter.flush(false)
      assert(dfsTierWriter.flushBuffer.readableBytes() === 0)
      assert(dfsTierWriter.close() === 1024)
      assert(fs.getFileStatus(fileInfo.getDfsPath).getLen === 1024)
    }
  }

  test("a flush below the minimum part size keeps the buffer, as memory pressure asks for") {
    withDfsTierWriter(minimumPartSize = 4096) { (dfsTierWriter, fileInfo, fs) =>
      dfsTierWriter.flush(false)
      assert(dfsTierWriter.flushBuffer.readableBytes() === 1024)
      assert(dfsTierWriter.close() === 1024)
      assert(fs.getFileStatus(fileInfo.getDfsPath).getLen === 1024)
    }
  }

  test("an evicted memory file below the minimum part size stays buffered with its offsets") {
    withDfsTierWriter(minimumPartSize = 4096) { (dfsTierWriter, fileInfo, fs) =>
      // MemoryTierWriter.evict hands its buffer over with this flush.
      dfsTierWriter.flush(false, true)
      assert(dfsTierWriter.flushBuffer.readableBytes() === 1024)
      // Its chunk offsets are recorded at the hand-over, so its bytes are counted already.
      assert(fileInfo.getFileLength === 1024)
      assert(dfsTierWriter.close() === 1024)
      assert(fs.getFileStatus(fileInfo.getDfsPath).getLen === 1024)
      assert(fileInfo.getReduceFileMeta.getChunkOffsets.asScala.map(_.longValue) === Seq(0L, 1024L))
    }
  }

  test("a write that overflows the buffer cuts a part only at the minimum part size") {
    withDfsTierWriter(minimumPartSize = 4096) { (dfsTierWriter, fileInfo, fs) =>
      // Every further 1 KiB write would overflow a 2 KiB buffer and flush what it holds first.
      dfsTierWriter.flusherBufferSize = 2048
      def write(expectedBuffered: Int): Unit = {
        val buf = WriterUtils.generateSparkFormatData(UnpooledByteBufAllocator.DEFAULT, 0)
        dfsTierWriter.numPendingWrites.incrementAndGet()
        dfsTierWriter.write(buf)
        buf.release()
        assert(dfsTierWriter.flushBuffer.readableBytes() === expectedBuffered)
      }
      write(2048)
      write(3072)
      write(4096)
      // 4 KiB reached the minimum, so it went out as one part before the fifth write.
      write(1024)
      assert(dfsTierWriter.close() === 5120)
      assert(fs.getFileStatus(fileInfo.getDfsPath).getLen === 5120)
    }
  }

  private def writeBatch(dfsTierWriter: DfsTierWriter): Unit = {
    val buf = WriterUtils.generateSparkFormatData(UnpooledByteBufAllocator.DEFAULT, 0)
    dfsTierWriter.numPendingWrites.incrementAndGet()
    dfsTierWriter.write(buf)
    buf.release()
  }

  test("a deferred eviction larger than the chunk size keeps its chunk boundaries") {
    withDfsTierWriter(minimumPartSize = 4096, chunkSize = "512") { (dfsTierWriter, fileInfo, _) =>
      writeBatch(dfsTierWriter)
      // MemoryTierWriter.evict hands over 2 KiB, more than a chunk but below the minimum.
      dfsTierWriter.flush(false, true)
      assert(dfsTierWriter.flushBuffer.readableBytes() === 2048)
      writeBatch(dfsTierWriter)
      assert(dfsTierWriter.close() === 3072)
      // Every 1 KiB batch is larger than a chunk, so each one starts a chunk.
      assert(fileInfo.getReduceFileMeta.getChunkOffsets.asScala.map(_.longValue) ===
        Seq(0L, 1024L, 2048L, 3072L))
    }
  }

  test("a flush at exactly the minimum part size releases the buffer") {
    withDfsTierWriter(minimumPartSize = 2048) { (dfsTierWriter, fileInfo, fs) =>
      writeBatch(dfsTierWriter)
      assert(dfsTierWriter.holdsUnflushablePart === false)
      dfsTierWriter.flush(false)
      assert(dfsTierWriter.flushBuffer.readableBytes() === 0)
      assert(dfsTierWriter.close() === 2048)
      assert(fs.getFileStatus(fileInfo.getDfsPath).getLen === 2048)
    }
  }

  test("no part but the last is uploaded below the minimum part size") {
    val flushes = scala.collection.mutable.Buffer[(Int, Boolean)]()
    withDfsTierWriter(minimumPartSize = 4096, flushes = flushes) { (dfsTierWriter, fileInfo, fs) =>
      dfsTierWriter.flusherBufferSize = 2048
      // An eviction, memory pressure, buffer overflows and close, in turn.
      dfsTierWriter.flush(false, true)
      (1 to 6).foreach { _ =>
        writeBatch(dfsTierWriter)
        dfsTierWriter.flush(false)
      }
      assert(dfsTierWriter.close() === 7168)
      assert(fs.getFileStatus(fileInfo.getDfsPath).getLen === 7168)
    }
    assert(flushes.nonEmpty && flushes.last._2, s"the last part must be the final one: $flushes")
    flushes.init.foreach { case (bytes, finalFlush) =>
      assert(!finalFlush && bytes >= 4096, s"a part below the minimum was uploaded: $flushes")
    }
  }

  test("a buffer below the minimum part size can only be released by closing the file") {
    withDfsTierWriter(minimumPartSize = 4096) { (dfsTierWriter, fileInfo, fs) =>
      val diskBuffer = MemoryManager.instance.getDiskBufferCounter
      assert(dfsTierWriter.holdsUnflushablePart)
      val buffered = diskBuffer.get()
      assert(buffered >= 1024)
      dfsTierWriter.flush(false)
      assert(dfsTierWriter.holdsUnflushablePart && diskBuffer.get() === buffered)

      val storagePolicy = Mockito.mock(classOf[StoragePolicy])
      when(dfsTierWriter.storageManager.storagePolicy).thenReturn(storagePolicy)
      when(storagePolicy.createFileWriter(
        any[PartitionDataWriterContext],
        any[AtomicInteger],
        any[FlushNotifier])).thenReturn(dfsTierWriter)
      val conf = new CelebornConf()
      val writer = new PartitionDataWriter(
        dfsTierWriter.storageManager,
        new WorkerSource(conf),
        conf,
        DeviceMonitor.EmptyMonitor(),
        new PartitionDataWriterContext(
          1024 * 1024,
          PartitionSplitMode.SOFT,
          false,
          new PartitionLocation(1, 0, "host", 1, 2, 3, 4, PartitionLocation.Mode.PRIMARY),
          "app1-1",
          1,
          UserIdentifier("`aa`.`bb`"),
          PartitionType.REDUCE,
          false,
          false))
      assert(writer.holdsUnflushablePart())

      assert(writer.sealIfUnflushable())
      assert(diskBuffer.get() === buffered - 1024)
      assert(fs.getFileStatus(fileInfo.getDfsPath).getLen === 1024)
      // Later pushes are rejected, and PushDataHandler answers them with HARD_SPLIT.
      assert(!writer.tryIncrementPendingWrites())
      assert(!writer.holdsUnflushablePart() && !writer.sealIfUnflushable())
      // The commit reports the sealed file instead of failing on a closed writer.
      assert(writer.close() === 1024)
      assert(writer.close() === 1024)
    }
  }

  test("discarding a dfs tier writer deletes its file without failing the notifier") {
    withDfsTierWriter() { (dfsTierWriter, fileInfo, fs) =>
      assert(fs.exists(fileInfo.getDfsPath))

      dfsTierWriter.discard()

      assert(dfsTierWriter.closed)
      assert(dfsTierWriter.flushBuffer == null)
      assert(!fs.exists(fileInfo.getDfsPath))
      assert(!dfsTierWriter.notifier.hasException)
      Mockito.verify(dfsTierWriter.storageManager).unregisterDiskFilePartitionWriter(
        any[PartitionDataWriter],
        any[File],
        any[String],
        any[String],
        eqTo(fileInfo))
    }
  }

  test("discarding a dfs tier writer finishes its cleanup when aborting its upload fails") {
    withDfsTierWriter() { (dfsTierWriter, fileInfo, fs) =>
      val uploadHandler = Mockito.mock(classOf[MultipartUploadHandler])
      Mockito.doThrow(new RuntimeException("abort failed")).when(uploadHandler).abort()
      val handlerField = classOf[DfsTierWriter].getDeclaredFields
        .find(_.getName.endsWith("s3MultipartUploadHandler"))
        .get
      handlerField.setAccessible(true)
      handlerField.set(dfsTierWriter, uploadHandler)

      val e = intercept[RuntimeException](dfsTierWriter.discard())

      assert(e.getMessage === "abort failed")
      Mockito.verify(uploadHandler).close()
      assert(!fs.exists(fileInfo.getDfsPath))
      Mockito.verify(dfsTierWriter.storageManager).unregisterDiskFilePartitionWriter(
        any[PartitionDataWriter],
        any[File],
        any[String],
        any[String],
        eqTo(fileInfo))
    }
  }

  test("an interrupted dfs writer creation closes its stream and undoes the file creation") {
    val conf = new CelebornConf()
      .set(CelebornConf.WORKER_REUSE_HDFS_OUTPUT_STREAM_ENABLED.key, "true")
    var streamClosed = false
    val fs = new RawLocalFileSystem() {
      override def create(
          f: Path,
          overwrite: Boolean,
          bufferSize: Int,
          replication: Short,
          blockSize: Long,
          progress: Progressable): FSDataOutputStream = {
        val out = super.create(f, overwrite, bufferSize, replication, blockSize, progress)
        new FSDataOutputStream(out, null) {
          override def close(): Unit = {
            streamClosed = true
            super.close()
          }
        }
      }

      // The writer retries after a short sleep, which the interrupt status cuts short.
      override def setReplication(src: Path, replication: Short): Boolean = {
        Thread.currentThread().interrupt()
        throw new IOException("injected")
      }
    }
    fs.initialize(URI.create("file:///"), new Configuration())
    val hadoopFsBefore = StorageManager.hadoopFs
    StorageManager.hadoopFs = Map[StorageInfo.Type, FileSystem](StorageInfo.Type.HDFS -> fs).asJava
    val dir = Files.createTempDirectory("celeborn-dfs")
    val memoryTierWriter = prepareMemoryWriter
    try {
      val userIdentifier = UserIdentifier("`aa`.`bb`")
      val fileInfo = new DiskFileInfo(
        userIdentifier,
        false,
        new ReduceFileMeta(conf.shuffleChunkSize),
        dir.resolve("1-0-0").toUri.toString,
        StorageInfo.Type.HDFS)
      val storageManager = Mockito.mock(classOf[StorageManager])
      when(storageManager.localOrDfsStorageAvailable).thenReturn(true)
      when(storageManager.createDiskFile(
        any[PartitionLocation],
        any[String],
        any[Int],
        any[String],
        any[UserIdentifier],
        any[PartitionType],
        any[Boolean],
        any[StorageInfo.Type])).thenReturn((dfsFlusher, fileInfo, null))
      val context = new PartitionDataWriterContext(
        1024 * 1024 * 1024,
        PartitionSplitMode.SOFT,
        false,
        new PartitionLocation(1, 0, "host", 1111, 1112, 1113, 1114, PartitionLocation.Mode.PRIMARY),
        "app1-1",
        1,
        userIdentifier,
        PartitionType.REDUCE,
        false,
        false)
      val policy = new StoragePolicy(conf, storageManager, new WorkerSource(conf))

      try {
        val e = intercept[CelebornIOException](policy.getEvictedFileWriter(
          memoryTierWriter,
          context,
          new AtomicInteger(),
          new FlushNotifier()))
        assert(e.getMessage.startsWith("Interrupted"))
        assert(Thread.currentThread().isInterrupted)
      } finally {
        Thread.interrupted()
      }
      assert(streamClosed)
      Mockito.verify(storageManager).discardCreatedDiskFile(
        context.getShuffleKey,
        context.getPartitionLocation.getFileName,
        fileInfo)
    } finally {
      memoryTierWriter.destroy(new IOException("test cleanup"))
      StorageManager.hadoopFs = hadoopFsBefore
      fs.close()
      FileUtils.deleteDirectory(dir.toFile)
    }
  }

  test("every storage tier reports pushed bytes to congestion control") {
    val conf = new CelebornConf()
    val congestionController =
      CongestionController.initialize(new WorkerSource(conf), 60, conf, null)
    try {
      val user = UserIdentifier("`aa`.`bb`")
      def userBytes: Long =
        congestionController.getUserBuffer(user).getBufferStatusHub.sum().getKey.numBytes()
      def workerBytes: Long =
        congestionController.getProducedBufferStatusHub.sum().getKey.numBytes()
      def push(writer: TierWriterBase): Unit = {
        val buf = WriterUtils.generateSparkFormatData(UnpooledByteBufAllocator.DEFAULT, 0)
        writer.numPendingWrites.incrementAndGet()
        writer.write(buf)
        buf.release()
      }

      // Memory tier: 81 pushes of 1 KiB.
      val memoryTierWriter = prepareMemoryWriter
      (1 to 81).foreach(_ => push(memoryTierWriter))
      assert(userBytes === 81 * 1024)
      assert(workerBytes === 81 * 1024)

      // Moving the memory file to disk must not count the same bytes again.
      val localTierWriter = prepareLocalTierWriter(false)
      assert(memoryTierWriter.needEvict())
      memoryTierWriter.evict(localTierWriter)
      assert(userBytes === 81 * 1024)

      // Local disk tier: one more push.
      push(localTierWriter)
      assert(userBytes === 82 * 1024)
      localTierWriter.close()

      // DFS tier (HDFS/S3/OSS): the helper pushes 1 KiB.
      withDfsTierWriter() { (dfsTierWriter, _, _) =>
        assert(userBytes === 83 * 1024)
        assert(workerBytes === 83 * 1024)
        dfsTierWriter.close()
      }
    } finally {
      CongestionController.destroy()
    }
  }

  /** Records the parts of a multipart upload, sized the way the real handlers size them. */
  private class RecordingUploadHandler extends MultipartUploadHandler {
    val parts = new ConcurrentHashMap[Integer, Array[Byte]]()
    val finalParts = new ConcurrentHashMap[Integer, java.lang.Boolean]()

    override def startUpload(): Unit = {}

    override def putPart(
        inputStream: java.io.InputStream,
        partNumber: Integer,
        finalFlush: java.lang.Boolean): Unit = {
      val bytes = new Array[Byte](inputStream.available())
      var read = 0
      while (read < bytes.length) {
        read += inputStream.read(bytes, read, bytes.length - read)
      }
      parts.put(partNumber, bytes)
      finalParts.put(partNumber, finalFlush)
    }

    override def complete(): Unit = {}

    override def abort(): Unit = {}

    override def close(): Unit = {}

    def uploaded: Array[Byte] =
      (1 to parts.size()).flatMap(i => parts.get(i).toSeq).toArray
  }

  private def sparkBatch(size: Int, seed: Int): ByteBuf = {
    val arr = new Array[Byte](size)
    new scala.util.Random(seed).nextBytes(arr)
    Platform.putInt(arr, Platform.BYTE_ARRAY_OFFSET, 0)
    Platform.putInt(arr, Platform.BYTE_ARRAY_OFFSET + 4, 0)
    Platform.putInt(arr, Platform.BYTE_ARRAY_OFFSET + 8, seed)
    Platform.putInt(arr, Platform.BYTE_ARRAY_OFFSET + 12, size - 16)
    UnpooledByteBufAllocator.DEFAULT.buffer(size).writeBytes(arr)
  }

  /** Runs `body` on an empty S3 writer whose parts `handler` records. */
  private def withS3TierWriter(
      stagingDirs: List[File],
      stagingEnabled: Boolean = true,
      flusher: Flusher = dfsFlusher)(
      body: (DfsTierWriter, RecordingUploadHandler, StorageManager) => Unit): Unit = {
    val conf = new CelebornConf()
      .set(CelebornConf.WORKER_WRITER_HDFS_CREATE_AUXILIARY_FILE_MAX_RETRIES.key, "0")
      .set(CelebornConf.WORKER_FLUSHER_MULTIPART_LOCAL_STAGING_ENABLED.key, stagingEnabled.toString)
    val fs = new RawLocalFileSystem()
    fs.initialize(URI.create("file:///"), new Configuration())
    val hadoopFsBefore = StorageManager.hadoopFs
    StorageManager.hadoopFs = Map[StorageInfo.Type, FileSystem](StorageInfo.Type.S3 -> fs).asJava
    val dir = Files.createTempDirectory("celeborn-s3")
    val handler = new RecordingUploadHandler
    try {
      val userIdentifier = UserIdentifier("`aa`.`bb`")
      val fileInfo = new DiskFileInfo(
        userIdentifier,
        false,
        new ReduceFileMeta(conf.shuffleChunkSize),
        dir.resolve("1-0-0").toUri.toString,
        StorageInfo.Type.S3)
      val writerContext = new PartitionDataWriterContext(
        1024 * 1024 * 1024,
        PartitionSplitMode.SOFT,
        false,
        new PartitionLocation(1, 0, "host", 1111, 1112, 1113, 1114, PartitionLocation.Mode.PRIMARY),
        "app1-1",
        1,
        userIdentifier,
        PartitionType.REDUCE,
        false,
        false)
      val storageManager: StorageManager = Mockito.mock(classOf[StorageManager])
      when(storageManager.healthyLocalWorkingDirs()).thenReturn(stagingDirs)
      MemoryManager.initialize(conf, storageManager, null)
      val writer = new DfsTierWriter(
        conf,
        new ReducePartitionMetaHandler(conf.shuffleRangeReadFilterEnabled, fileInfo),
        new AtomicInteger(),
        new FlushNotifier(),
        flusher,
        new WorkerSource(conf),
        fileInfo,
        StorageInfo.Type.S3,
        writerContext,
        storageManager) {
        override protected def createS3MultipartUploadHandler(): MultipartUploadHandler = handler
      }
      body(writer, handler, storageManager)
    } finally {
      StorageManager.hadoopFs = hadoopFsBefore
      fs.close()
      FileUtils.deleteDirectory(dir.toFile)
    }
  }

  private def writeBatch(
      writer: DfsTierWriter,
      buf: ByteBuf,
      expected: java.io.OutputStream): Unit = {
    expected.write(ByteBufUtil.getBytes(buf))
    writer.numPendingWrites.incrementAndGet()
    writer.write(buf)
    buf.release()
  }

  test("s3 tier writer stages small buffers on local disk under memory pressure") {
    for (flusher <- Seq(dfsFlusher, copyBufferDfsFlusher)) {
      stagesSmallBuffers(flusher)
    }
  }

  private def stagesSmallBuffers(flusher: Flusher): Unit = {
    val stagingDir = Files.createTempDirectory("celeborn-staging").toFile
    try {
      withS3TierWriter(List(stagingDir), flusher = flusher) { (writer, handler, _) =>
        val diskBufferBefore = MemoryManager.instance.getDiskBufferCounter.get()
        val expected = new java.io.ByteArrayOutputStream()
        // 300 KiB batches with a memory-pressure flush after every second one: the buffer never
        // reaches the 5 MiB minimum part size, so every pressure flush stages it.
        for (i <- 1 to 60) {
          writeBatch(writer, sparkBatch(300 * 1024, i), expected)
          if (i % 2 == 0) {
            writer.flushOnMemoryPressure()
            assert(writer.flushBuffer.readableBytes() === 0)
          }
        }
        assert(writer.close() === expected.size())

        val partSizes = (1 to handler.parts.size()).map(handler.parts.get(_).length)
        assert(partSizes.size > 1)
        assert(partSizes.init.forall(_ >= DfsTierWriter.S3_MIN_PART_SIZE))
        assert(handler.finalParts.get(partSizes.size))
        assert(handler.uploaded.sameElements(expected.toByteArray))
        assert(MemoryManager.instance.getDiskBufferCounter.get() === diskBufferBefore)
        assert(FileUtils.listFiles(stagingDir, null, true).isEmpty)
      }
    } finally {
      FileUtils.deleteDirectory(stagingDir)
    }
  }

  test("s3 tier writer uploads staged bytes as the last part when its buffer is empty") {
    val stagingDir = Files.createTempDirectory("celeborn-staging").toFile
    try {
      withS3TierWriter(List(stagingDir)) { (writer, handler, _) =>
        val expected = new java.io.ByteArrayOutputStream()
        writeBatch(writer, sparkBatch(4096, 1), expected)
        writer.flushOnMemoryPressure()
        assert(writer.flushBuffer.readableBytes() === 0)

        assert(writer.close() === 4096)
        assert(handler.parts.size() === 1)
        assert(handler.finalParts.get(1))
        assert(handler.uploaded.sameElements(expected.toByteArray))
        assert(FileUtils.listFiles(stagingDir, null, true).isEmpty)
      }
    } finally {
      FileUtils.deleteDirectory(stagingDir)
    }
  }

  test("s3 tier writer keeps a small buffer in memory when it cannot stage it") {
    for ((dirs, enabled) <- Seq((Nil, true), (List(new File("unused")), false))) {
      withS3TierWriter(dirs, stagingEnabled = enabled) { (writer, handler, _) =>
        val expected = new java.io.ByteArrayOutputStream()
        writeBatch(writer, sparkBatch(4096, 1), expected)
        writer.flushOnMemoryPressure()
        assert(writer.flushBuffer.readableBytes() === 4096)

        assert(writer.close() === 4096)
        assert(handler.parts.size() === 1)
        assert(handler.uploaded.sameElements(expected.toByteArray))
      }
    }
  }

  test("destroying an s3 tier writer deletes its staged parts") {
    val stagingDir = Files.createTempDirectory("celeborn-staging").toFile
    try {
      withS3TierWriter(List(stagingDir)) { (writer, _, _) =>
        writeBatch(writer, sparkBatch(4096, 1), new java.io.ByteArrayOutputStream())
        writer.flushOnMemoryPressure()
        // The staging file exists once the flusher has run the staging task.
        while (writer.notifier.numPendingFlushes.get() > 0) Thread.sleep(5)
        assert(!FileUtils.listFiles(stagingDir, null, true).isEmpty)

        writer.destroy(new IOException("test"))
        assert(FileUtils.listFiles(stagingDir, null, true).isEmpty)
      }
    } finally {
      FileUtils.deleteDirectory(stagingDir)
    }
  }

  test("s3 tier writer stops staging when its staging disk becomes unhealthy") {
    val stagingDir = Files.createTempDirectory("celeborn-staging").toFile
    try {
      withS3TierWriter(List(stagingDir)) { (writer, handler, storageManager) =>
        val expected = new java.io.ByteArrayOutputStream()
        writeBatch(writer, sparkBatch(4096, 1), expected)
        writer.flushOnMemoryPressure()
        assert(writer.flushBuffer.readableBytes() === 0)

        when(storageManager.healthyLocalWorkingDirs()).thenReturn(Nil)
        writeBatch(writer, sparkBatch(4096, 2), expected)
        writer.flushOnMemoryPressure()
        assert(writer.flushBuffer.readableBytes() === 4096)

        assert(writer.close() === 8192)
        assert(handler.uploaded.sameElements(expected.toByteArray))
      }
    } finally {
      FileUtils.deleteDirectory(stagingDir)
    }
  }

  test("s3 tier writer fails its file when staging a buffer fails") {
    val stagingDir = Files.createTempDirectory("celeborn-staging").toFile
    try {
      withS3TierWriter(List(stagingDir)) { (writer, _, _) =>
        writeBatch(writer, sparkBatch(4096, 1), new java.io.ByteArrayOutputStream())
        writer.flushOnMemoryPressure()
        while (writer.notifier.numPendingFlushes.get() > 0) Thread.sleep(5)
        // The staging file's directory is replaced by a file, so the next append cannot open it.
        val staged = FileUtils.listFiles(stagingDir, null, true).asScala
          .find(_.getName.endsWith(PartStagingFile.SUFFIX))
        assert(staged.isDefined)
        val shuffleDir = staged.get.getParentFile
        FileUtils.deleteDirectory(shuffleDir)
        assert(shuffleDir.createNewFile())
        writeBatch(writer, sparkBatch(4096, 2), new java.io.ByteArrayOutputStream())
        writer.flushOnMemoryPressure()

        intercept[IOException](writer.close())
        assert(writer.notifier.hasException)
      }
    } finally {
      FileUtils.deleteDirectory(stagingDir)
    }
  }
}
