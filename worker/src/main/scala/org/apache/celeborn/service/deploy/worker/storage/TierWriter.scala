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

import java.io.{ByteArrayOutputStream, DataOutputStream, File, IOException}
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.JavaConverters.asScalaBufferConverter
import scala.util.control.NonFatal

import io.netty.buffer.{ByteBuf, CompositeByteBuf}
import org.apache.hadoop.fs.{FileSystem, FSDataOutputStream}

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.exception.{AlreadyClosedException, CelebornIOException}
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.meta.{DiskFileInfo, FileInfo, MemoryFileInfo}
import org.apache.celeborn.common.metrics.source.AbstractSource
import org.apache.celeborn.common.protocol.StorageInfo
import org.apache.celeborn.common.unsafe.Platform
import org.apache.celeborn.common.util.Utils
import org.apache.celeborn.server.common.service.mpu.MultipartUploadHandler
import org.apache.celeborn.service.deploy.worker.WorkerSource
import org.apache.celeborn.service.deploy.worker.congestcontrol.{CongestionController, UserCongestionControlContext}
import org.apache.celeborn.service.deploy.worker.memory.MemoryManager

abstract class TierWriterBase(
    val conf: CelebornConf,
    val metaHandler: PartitionMetaHandler,
    val numPendingWrites: AtomicInteger,
    val notifier: FlushNotifier,
    val fileInfo: FileInfo,
    val source: AbstractSource,
    val storageType: StorageInfo.Type,
    val filename: String,
    val shuffleKey: String,
    val storageManager: StorageManager,
    userIdentifier: UserIdentifier) extends Logging {
  val metricsCollectCriticalEnabled: Boolean = conf.metricsCollectCriticalEnabled
  private val WAIT_INTERVAL_MS = 5

  var flushBuffer: CompositeByteBuf = _
  var writerCloseTimeoutMs: Long = conf.workerWriterCloseTimeoutMs
  var flusherBufferSize = 0L
  private val chunkSize: Long = conf.shuffleChunkSize
  val flushLock: AnyRef = new AnyRef
  // Leading bytes of flushBuffer whose chunk offsets are already recorded, by an eviction that a
  // DFS tier deferred below the minimum part size. Guarded by flushLock.
  protected var bytesWithChunkOffsets: Int = 0

  @volatile private var closeStarted = false
  @volatile private var deviceFailed = false
  def closed: Boolean = closeStarted || deviceFailed
  @volatile private var destroyed: Boolean = false
  @volatile var committed: Boolean = false

  // Every tier reports its pushed bytes here so congestion control sees all incoming data,
  // whether it lands in memory, on local disk, or in HDFS/S3/OSS.
  private val userCongestionControlContext: UserCongestionControlContext =
    if (CongestionController.instance != null)
      CongestionController.instance.getUserCongestionContext(userIdentifier)
    else
      null

  def write(buf: ByteBuf): Unit = {
    ensureNotClosed()
    if (notifier.hasException) {
      handleException()
      notifier.checkException()
    }

    flushLock.synchronized {
      metaHandler.beforeWrite(buf)
      ensureNotClosed()
      if (userCongestionControlContext != null)
        userCongestionControlContext.updateProduceBytes(buf.readableBytes())
      writeInternal(buf)
    }

    metaHandler.afterWrite(buf.readableBytes())
    numPendingWrites.decrementAndGet()
  }

  def handleException(): Unit

  protected def writeInternal(buf: ByteBuf): Unit

  protected def accountAddedBytes(numBytes: Int): Unit

  protected def appendToFlushBuffer(buf: ByteBuf): Unit = {
    val numBytes = buf.readableBytes()
    val writerIndexBefore = flushBuffer.writerIndex()
    val numComponentsBefore = flushBuffer.numComponents()
    buf.retain()
    try {
      flushBuffer.addComponent(true, buf)
    } catch {
      case t: Throwable if t.isInstanceOf[OutOfMemoryError] || NonFatal(t) =>
        // addComponent can fail after taking ownership while consolidating components.
        val componentAdded =
          flushBuffer.writerIndex() != writerIndexBefore ||
            flushBuffer.numComponents() != numComponentsBefore
        if (componentAdded) {
          accountAddedBytes(numBytes)
        }
        logError(
          s"Failed to add $numBytes bytes to flush buffer for shuffle $shuffleKey file $filename.",
          t)
        throw t
    }
    accountAddedBytes(numBytes)
  }

  def needEvict(): Boolean

  def evict(file: TierWriterBase): Unit

  def swapFlushBuffer(inputBuffer: CompositeByteBuf): Unit = {
    if (flushBuffer != null) {
      returnBuffer(false)
    }
    flushBuffer = inputBuffer
  }

  // close and destroy need to be invoked in synchronized blocks
  def close(): Long = close(true)

  def waitOnNoPendingWrites(): Unit = waitOnNoPending(numPendingWrites, false)

  final protected def withFileIO[T](operation: => T): T = {
    if (!notifier.tryBeginFileIO()) {
      throw new AlreadyClosedException(s"Destroying partition file $filename")
    }
    try operation
    finally notifier.endFileIO()
  }

  // The partition writer drains admitted pushes before locking to close the current tier.
  def close(waitForPendingWrites: Boolean): Long = withFileIO {
    ensureNotClosed()
    var failure: Throwable = null
    try {
      if (waitForPendingWrites) waitOnNoPendingWrites()
      synchronized {
        notifier.checkException()
        closeStarted = true
      }
      finalFlush()
      metaHandler.afterClose()
      waitOnNoPending(notifier.numPendingFlushes, true)
    } catch {
      case t: Throwable =>
        failure = t
        throw t
    } finally {
      val cleanup = new CleanupSteps
      cleanup.attempt(returnBuffer(false))
      cleanup.attempt(closeStreams())
      if (failure == null) cleanup.throwIfFailed() else cleanup.addSuppressedTo(failure)
    }
    commitFile()
    fileInfo.getFileLength
  }

  protected def commitFile(): Unit = {
    committed = true
    notifyFileCommitted()
  }

  private def ensureNotClosed(): Unit = {
    if (closed) {
      val msg = getFileAlreadyClosedMsg
      logWarning(msg)
      throw new AlreadyClosedException(msg)
    }
  }

  private def getFileAlreadyClosedMsg: String = {
    s"PartitionDataWriter has already closed! File name:$filename"
  }

  // this method is not used in memory tier writer
  def notifyFileCommitted(): Unit = {}

  // this method is not used in memory tier writer
  def finalFlush(): Unit = {}

  @throws[IOException]
  private def waitOnNoPending(counter: AtomicInteger, failWhenTimeout: Boolean): Unit = {
    var waitTime = writerCloseTimeoutMs
    while (counter.get > 0 && waitTime > 0) {
      try {
        notifier.checkException()
        TimeUnit.MILLISECONDS.sleep(WAIT_INTERVAL_MS)
      } catch {
        case e: InterruptedException =>
          val ioe = new IOException(e)
          notifier.setException(ioe)
          throw ioe
      }
      waitTime -= WAIT_INTERVAL_MS
    }
    if (counter.get > 0 && failWhenTimeout) {
      val ioe = new IOException(s"Wait pending actions timeout after $writerCloseTimeoutMs ms.")
      notifier.setException(ioe)
      throw ioe
    }
    notifier.checkException()
  }

  def closeStreams(): Unit

  def genFlushTask(finalFlush: Boolean, keepBuffer: Boolean): FlushTask

  /** Whether bytes of this file wait in a staging file, so a flush must run without a buffer. */
  protected def hasStagedBytes: Boolean = false

  /** Flush asked for by the memory manager to release off-heap memory. */
  def flushOnMemoryPressure(): Unit = flush(false)

  def flush(finalFlush: Boolean, rebuildChunkOffsets: Boolean = false): Unit = {
    if (flushBuffer != null) {
      val numBytes = flushBuffer.readableBytes()
      var flushTask: FlushTask = null
      if (numBytes != 0 || hasStagedBytes) {
        if (rebuildChunkOffsets) {
          // this flusher buffer is from memory tier writer, so that we can not keep the buffer
          flushTask = genFlushTask(finalFlush, false)
          try {
            rebuildChunkOffsetsAfterFlush(numBytes)
          } catch {
            case t: Throwable =>
              cancelFlushTask(flushTask)
              throw t
          }
        } else {
          notifier.checkException()
          // if a flush buffer is larger than the chunk size, it might contain data of multiple chunks
          flushTask = genFlushTask(finalFlush, true)
        }
      }
      // task won't be null in real workloads unless it is a memory file
      // task will be null in UT to check chunk size and offset
      if (flushTask != null) {
        // Take the next buffer before queueing, as nothing may fail once the flusher owns the data.
        var nextBuffer: CompositeByteBuf = null
        try {
          if (!finalFlush) {
            nextBuffer = takeBuffer()
          }
          addFlushTask(flushTask)
        } catch {
          case t: Throwable =>
            // A failed eviction is rolled back, so it must not fail the memory file's notifier.
            if (t.isInstanceOf[FlushTaskTimeoutException] && !rebuildChunkOffsets) {
              notifier.setException(t.asInstanceOf[IOException])
            }
            cancelFlushTask(flushTask)
            if (nextBuffer != null) {
              returnUnusedBuffer(nextBuffer)
            }
            throw t
        }
        flushBuffer = nextBuffer
        if (!rebuildChunkOffsets && numBytes > bytesWithChunkOffsets) {
          metaHandler.afterFlush(numBytes - bytesWithChunkOffsets)
        }
        bytesWithChunkOffsets = 0
      }
    }

  }

  protected def rebuildChunkOffsetsAfterFlush(numBytes: Int): Unit = {
    if (numBytes > chunkSize) {
      val dupBuf = flushBuffer.retainedDuplicate()
      try {
        val headerBuf = ByteBuffer.allocate(16)
        while (dupBuf.isReadable) {
          headerBuf.rewind
          dupBuf.readBytes(headerBuf)
          val batchHeader = headerBuf.array
          val compressedSize = Platform.getInt(batchHeader, Platform.BYTE_ARRAY_OFFSET + 12)
          dupBuf.skipBytes(compressedSize)
          metaHandler.afterFlush(compressedSize + 16)
        }
      } finally {
        dupBuf.release
      }
    } else {
      metaHandler.afterFlush(numBytes)
    }
  }

  /**
   * genFlushTask counts a pending flush, which the flusher finishes after it runs the task. A task
   * that is not queued never runs, so its pending flush is finished here, or closing would time out
   * waiting for it.
   */
  private def cancelFlushTask(flushTask: FlushTask): Unit = {
    if (flushTask != null) {
      notifier.numPendingFlushes.decrementAndGet()
    }
  }

  final protected def takeBuffer(): CompositeByteBuf = {
    var metricsName: String = null
    var fileAbsPath: String = null
    if (metricsCollectCriticalEnabled) {
      metricsName = WorkerSource.TAKE_BUFFER_TIME
      fileAbsPath = fileInfo.getFilePath
      source.startTimer(metricsName, fileAbsPath)
    }

    val buffer = flushLock.synchronized {
      takeBufferInternal()
    }

    if (metricsCollectCriticalEnabled) source.stopTimer(metricsName, fileAbsPath)
    buffer
  }

  protected def returnUnusedBuffer(buffer: CompositeByteBuf): Unit = {
    buffer.release()
  }

  def addFlushTask(task: FlushTask): Unit

  def takeBufferInternal(): CompositeByteBuf

  // A close already in progress owns the commit decision.
  def markDeviceFailed(error: IOException): Boolean = synchronized {
    if (committed || destroyed || deviceFailed) return false
    deviceFailed = true
    if (!closeStarted) notifier.exception.compareAndSet(null, error)
    true
  }

  def destroy(ioException: IOException, waitForFlush: Boolean = true): Unit = {
    if (destroyed) return
    val needsClose = !closeStarted
    if (needsClose) {
      closeStarted = true
      if (!notifier.hasException) {
        notifier.setException(ioException)
      }
      returnBuffer(true)
    }
    destroyed = true
    // A slot destroy or expiry can arrive before the device cleanup task. It must
    // hand off the same failed channels instead of doing disk I/O on its caller.
    destroyResources(needsClose, waitForFlush && !deviceFailed)
  }

  /**
   * Discards this writer after a memory file failed to be evicted to it, before any flush to it was
   * queued. Its files are deleted and it is unregistered, so that the eviction can be retried.
   * Undeletable files are handed to the storage manager to retry. Unlike destroy, it does not
   * set the exception of the notifier, which this writer shares with the memory file. Every step is
   * attempted, even when an earlier one fails.
   */
  def discard(): Unit = {
    closeStarted = true
    destroyed = true
    val cleanup = new CleanupSteps
    cleanup.attempt(metaHandler.beforeDestroy())
    cleanup.attempt(returnBuffer(false))
    discardFiles(cleanup)
    cleanup.attempt {
      val diskFileInfo = fileInfo.asInstanceOf[DiskFileInfo]
      StorageManager.DiscardedFile(shuffleKey, diskFileInfo).deleteOrKeep(storageManager)
    }
    cleanup.throwIfFailed()
  }

  // Only a disk or DFS file can be a file to evict to.
  protected def discardFiles(cleanup: CleanupSteps): Unit = {
    throw new UnsupportedOperationException(s"Cannot discard $storageType file $filename")
  }

  def returnBuffer(destroy: Boolean): Unit = {
    flushLock.synchronized {
      returnBufferInternal(destroy)
    }
  }

  def closeResource(waitForFlush: Boolean): Unit = {}

  protected def destroyResources(needsClose: Boolean, waitForFlush: Boolean): Unit = {
    if (needsClose) {
      Utils.tryLogNonFatalError(metaHandler.beforeDestroy())
      closeResource(waitForFlush)
    }
  }

  def returnBufferInternal(destroy: Boolean): Unit

  def getFlusher(): Flusher
}

class MemoryTierWriter(
    conf: CelebornConf,
    metaHandler: PartitionMetaHandler,
    numPendingWriters: AtomicInteger,
    notifier: FlushNotifier,
    source: AbstractSource,
    fileInfo: MemoryFileInfo,
    storageType: StorageInfo.Type,
    partitionDataWriterContext: PartitionDataWriterContext,
    storageManager: StorageManager)
  extends TierWriterBase(
    conf,
    metaHandler,
    numPendingWriters,
    notifier,
    fileInfo,
    source,
    storageType,
    partitionDataWriterContext.getPartitionLocation.getFileName,
    partitionDataWriterContext.getShuffleKey,
    storageManager,
    partitionDataWriterContext.getUserIdentifier) {
  assert(storageType == StorageInfo.Type.MEMORY)
  val memoryFileStorageMaxFileSize: Long = conf.workerMemoryFileStorageMaxFileSize

  flushBuffer = takeBuffer()
  storageManager.registerMemoryPartitionWriter(
    partitionDataWriterContext.getPartitionDataWriter,
    fileInfo)

  override def needEvict(): Boolean = {
    flushBuffer.readableBytes() > memoryFileStorageMaxFileSize && storageManager.localOrDfsStorageAvailable
  }

  override def evict(file: TierWriterBase): Unit = {
    flushLock.synchronized {
      val numBytes = flushBuffer.readableBytes()
      logDebug(s"Evict ${Utils.bytesToString(
        numBytes)} from memory to other tier ${file.filename} on ${file.storageType} for ${file.shuffleKey}")
      try {
        // The target registered its device observer before the memory tier was handed off.
        file.fileInfo match {
          case local: LocalFileReservation if local.deviceFailed =>
            throw new CelebornIOException(
              s"Disk ${local.disk.mountPoint} failed before evicting $filename")
          case _ =>
        }
        file.metaHandler.inheritFrom(metaHandler)
        // swap tier writer's flush buffer to memory tier writer's
        // and handle its release
        file.swapFlushBuffer(flushBuffer)
        // close memory file writer after evict happened
        file.flush(false, true)
      } catch {
        case t: Throwable =>
          // Neither a failed swap nor a failed flush hands the buffer to the flusher.
          discardEvictionTarget(file, t)
          throw t
      }
      // The buffer now belongs to the new tier, which releases it after flushing.
      flushBuffer = null
      fileInfo.setBuffer(null)
      MemoryManager.instance.releaseMemoryFileStorage(numBytes)
      MemoryManager.instance.incrementDiskBuffer(numBytes)
      storageManager.unregisterMemoryPartitionWriterAndFileInfo(fileInfo, shuffleKey, filename)
      storageManager.evictedFileCount.incrementAndGet
      if (file.isInstanceOf[LocalTierWriter]) {
        storageManager.evictedLocalFileCount.incrementAndGet()
      }
      if (file.isInstanceOf[DfsTierWriter]) {
        storageManager.evictedDfsFileCount.incrementAndGet()
      }
    }
  }

  /**
   * Keeps the data of this memory file, whose flush to `file` was not queued, and discards `file`,
   * so that the eviction can be retried.
   */
  private def discardEvictionTarget(file: TierWriterBase, failure: Throwable): Unit = {
    if (file.flushBuffer eq flushBuffer) {
      file.flushBuffer = null
    }
    val cleanup = new CleanupSteps
    cleanup.attempt(file.discard())
    cleanup.addSuppressedTo(failure)
  }

  // Memory file won't produce flush task
  override def genFlushTask(finalFlush: Boolean, keepBuffer: Boolean): FlushTask = null

  override protected def accountAddedBytes(numBytes: Int): Unit = {
    // memory tier writer will not flush
    // add the bytes into flusher buffer is flush completed
    metaHandler.afterFlush(numBytes)
    MemoryManager.instance().incrementMemoryFileStorage(numBytes)
  }

  override def writeInternal(buf: ByteBuf): Unit = appendToFlushBuffer(buf)

  override def closeStreams(): Unit = {
    try {
      flushBuffer.consolidate()
    } catch {
      case oom: OutOfMemoryError =>
        logError(
          s"MemoryTierWriter shuffleKey:${partitionDataWriterContext.getShuffleKey}, " +
            s"partitionId:${partitionDataWriterContext.getPartitionLocation.getFileName} " +
            s"failed to consolidate flush buffer due to OutOfMemoryError.",
          oom)
    } finally {
      fileInfo.setBuffer(flushBuffer)
    }
  }

  override def takeBufferInternal(): CompositeByteBuf = {
    storageManager.storageBufferAllocator.compositeBuffer(Integer.MAX_VALUE)
  }

  override def returnBufferInternal(destroy: Boolean): Unit = {
    if (destroy && flushBuffer != null) {
      // Closing hands the buffer to the file info, even when the close fails. Always release it
      // there, so that the buffer and its bytes are released exactly once.
      if (fileInfo.getBuffer == null) {
        fileInfo.setBuffer(flushBuffer)
      }
      StorageManager.releaseMemoryFile(fileInfo)
    }
  }

  override protected def destroyResources(needsClose: Boolean, waitForFlush: Boolean): Unit = {
    super.destroyResources(needsClose, waitForFlush)
    // Destroy does not return the buffer of a writer that was already closed.
    StorageManager.releaseMemoryFile(fileInfo)
  }

  override def addFlushTask(task: FlushTask): Unit = {
    // memory tier write does not need flush tasks
  }

  override def getFlusher(): Flusher = {
    null
  }

  override def handleException(): Unit = {}
}

class LocalTierWriter(
    conf: CelebornConf,
    metaHandler: PartitionMetaHandler,
    numPendingWrites: AtomicInteger,
    notifier: FlushNotifier,
    flusher: Flusher,
    source: AbstractSource,
    diskFileInfo: DiskFileInfo,
    storageType: StorageInfo.Type,
    partitionDataWriterContext: PartitionDataWriterContext,
    storageManager: StorageManager)
  extends TierWriterBase(
    conf,
    metaHandler,
    numPendingWrites,
    notifier,
    diskFileInfo,
    source,
    storageType,
    partitionDataWriterContext.getPartitionLocation.getFileName,
    partitionDataWriterContext.getShuffleKey,
    storageManager,
    partitionDataWriterContext.getUserIdentifier) {
  assert(storageType == StorageInfo.Type.HDD || storageType == StorageInfo.Type.SSD)
  flusherBufferSize = conf.workerFlusherBufferSize
  private val flushWorkerIndex: Int = flusher.getWorkerIndex
  private val localWorkingDir: File = partitionDataWriterContext.getWorkingDir
  val gatherApiEnabled: Boolean = conf.workerFlusherLocalGatherAPIEnabled
  val commitFilesFsync: Boolean = conf.workerCommitFilesFsync

  // Parse all local settings before acquiring a buffer or registering the writer.
  flushBuffer = takeBuffer()
  storageManager.registerDiskFilePartitionWriter(
    partitionDataWriterContext.getPartitionDataWriter,
    localWorkingDir,
    fileInfo.asInstanceOf[DiskFileInfo])

  private var channel: FileChannel = _

  private def reservation: LocalFileReservation =
    LocalFileReservation.requireReservation(diskFileInfo)

  private def openChannel(): FileChannel = {
    if (channel == null) {
      withFileIO {
        notifier.checkException()
        channel = reservation.openDataFile()
      }
    }
    channel
  }

  override def needEvict(): Boolean = {
    false
  }

  // All tasks use one queue. Once closing starts only the running task may use the channel.
  private var flushing = false
  private var closing = false
  private var pendingClose: CountDownLatch = _
  private var pendingRollback: StorageManager.DiscardedFile = _

  private[storage] def writeToChannel(write: FileChannel => Unit): Unit = {
    synchronized {
      if (closing || notifier.hasException) return
      flushing = true
    }
    try reservation.writeData(write(channel))
    finally {
      val released = synchronized {
        flushing = false
        pendingClose
      }
      if (released != null) {
        // Keep the close pending through the final snapshot without holding the monitor.
        try Utils.tryLogNonFatalError(reservation.closeDataFile(channel))
        finally {
          val rollback = synchronized {
            pendingClose = null
            released.countDown()
            pendingRollback
          }
          if (rollback != null) storageManager.deferRollback(rollback)
        }
      }
    }
  }

  // Ordinary rollback waits for immediate reuse. Timed-out commits and device errors cannot wait.
  private def closeChannel(waitForFlush: Boolean): Unit = {
    val released = synchronized {
      if (closing) return
      closing = true
      if (flushing) pendingClose = new CountDownLatch(1)
      pendingClose
    }
    if (released == null) reservation.closeDataFile(channel)
    else if (waitForFlush) released.await(writerCloseTimeoutMs, TimeUnit.MILLISECONDS)
  }

  override def genFlushTask(finalFlush: Boolean, keepBuffer: Boolean): FlushTask = {
    openChannel()
    val flushTask =
      new LocalFlushTask(flushBuffer, this, notifier, true, source, gatherApiEnabled)
    // Count the pending flush once the task is created, so that a failure to create it, e.g. to
    // open the channel, leaves no pending flush behind.
    notifier.numPendingFlushes.incrementAndGet()
    flushTask
  }

  override def writeInternal(buf: ByteBuf): Unit = {
    val numBytes = buf.readableBytes()
    val flushBufferReadableBytes = flushBuffer.readableBytes
    if (flushBufferReadableBytes != 0 && flushBufferReadableBytes + numBytes >= flusherBufferSize) {
      flush(false)
    }
    appendToFlushBuffer(buf)
  }

  override protected def accountAddedBytes(numBytes: Int): Unit = {
    MemoryManager.instance.incrementDiskBuffer(numBytes)
  }

  override def evict(file: TierWriterBase): Unit =
    throw new UnsupportedOperationException(s"Cannot evict $storageType file $filename")

  override def finalFlush(): Unit = {
    flushLock.synchronized {
      if (flushBuffer != null && flushBuffer.readableBytes() > 0) {
        flush(true)
      } else {
        // An empty partition must still own its reservation before it can be committed.
        openChannel()
      }
    }
  }

  override def closeStreams(): Unit = {
    val cleanup = new CleanupSteps
    if (channel != null) {
      if (commitFilesFsync && !notifier.hasException && notifier.numPendingFlushes.get() == 0) {
        cleanup.attempt(reservation.writeData(channel.force(false)))
      }
      cleanup.attempt(closeChannel(waitForFlush = false))
    }
    // A failed final flush also leaves the MAP index to be closed here.
    cleanup.attempt(metaHandler.beforeDestroy())
    cleanup.throwIfFailed()
  }

  override protected def commitFile(): Unit =
    reservation.commit(super.commitFile())

  override def notifyFileCommitted(): Unit =
    storageManager.notifyFileInfoCommitted(shuffleKey, filename, diskFileInfo)

  override def closeResource(waitForFlush: Boolean): Unit = {
    try {
      if (channel != null) closeChannel(waitForFlush)
    } catch {
      case _: InterruptedException => Thread.currentThread().interrupt()
      case e: IOException =>
        logWarning(
          s"Close channel failed for file ${diskFileInfo.getFilePath} caused by ${e.getMessage}.")
    }
  }

  override protected def destroyResources(needsClose: Boolean, waitForFlush: Boolean): Unit = {
    val diskAvailable = StorageManager.canClean(reservation.disk)
    val synchronous = waitForFlush && !Thread.currentThread().isInterrupted && diskAvailable
    def finish(): Unit = {
      super.destroyResources(needsClose, synchronous)
      if (committed) {
        // Only the data and the MAP index belong to the writer. The sorter owns its outputs.
        if (diskAvailable) {
          try reservation.withCleanup(reservation.deleteOwnedFiles())
          catch {
            case e: IOException =>
              logWarning(s"Leaving $filename for directory cleanup after release failed.", e)
          }
        }
      } else {
        // Rollback must leave pre-existing index and sorted files untouched.
        val rollback = StorageManager.DiscardedFile(shuffleKey, reservation)
        val waitingForClose = synchronized {
          if (pendingClose != null) pendingRollback = rollback
          pendingClose != null
        }
        if (!waitingForClose) {
          if (!synchronous) storageManager.deferRollback(rollback)
          else rollback.deleteOrKeep(storageManager, failOnError = false)
        }
      }
    }
    try {
      // Even an idle channel can stall on size or attributes. Hand off the I/O so it
      // cannot hold the writer lock. Writers without channels can record rollback now.
      if (needsClose && !synchronous && (channel != null || reservation.hasIndex)) {
        storageManager.deferClose(reservation.disk.mountPoint, () => finish())
      } else finish()
    } finally {
      partitionDataWriterContext.getDeviceMonitor.unregisterFileWriter(
        partitionDataWriterContext.getPartitionDataWriter)
    }
  }

  override protected def discardFiles(cleanup: CleanupSteps): Unit = {
    cleanup.attempt(closeResource(waitForFlush = true))
    cleanup.attempt(storageManager.unregisterDiskFilePartitionWriter(
      partitionDataWriterContext.getPartitionDataWriter,
      localWorkingDir,
      shuffleKey,
      filename,
      diskFileInfo))
  }

  override def takeBufferInternal(): CompositeByteBuf = {
    flusher.takeBuffer()
  }

  override protected def returnUnusedBuffer(buffer: CompositeByteBuf): Unit = {
    flusher.returnBuffer(buffer, true)
  }

  override def returnBufferInternal(destroy: Boolean): Unit = {
    if (flushBuffer != null) {
      flusher.returnBuffer(flushBuffer, true)
      flushBuffer = null
    }
  }

  override def addFlushTask(task: FlushTask): Unit = {
    if (!flusher.addTask(task, writerCloseTimeoutMs, flushWorkerIndex)) {
      throw new FlushTaskTimeoutException
    }
  }

  def getFlusher(): Flusher = {
    flusher
  }

  override def handleException(): Unit = {}
}

class DfsTierWriter(
    conf: CelebornConf,
    metaHandler: PartitionMetaHandler,
    numPendingWrites: AtomicInteger,
    notifier: FlushNotifier,
    flusher: Flusher,
    source: AbstractSource,
    dfsFileInfo: DiskFileInfo,
    storageType: StorageInfo.Type,
    partitionDataWriterContext: PartitionDataWriterContext,
    storageManager: StorageManager)
  extends TierWriterBase(
    conf,
    metaHandler,
    numPendingWrites,
    notifier,
    dfsFileInfo,
    source,
    storageType,
    partitionDataWriterContext.getPartitionLocation.getFileName,
    partitionDataWriterContext.getShuffleKey,
    storageManager,
    partitionDataWriterContext.getUserIdentifier) {
  assert(
    storageType == StorageInfo.Type.HDFS || storageType == StorageInfo.Type.OSS || storageType == StorageInfo.Type.S3)
  flusherBufferSize = conf.workerHdfsFlusherBufferSize
  private val flushWorkerIndex: Int = flusher.getWorkerIndex
  val hadoopFs: FileSystem = StorageManager.hadoopFs.get(storageType)
  private var hdfsStream: FSDataOutputStream = null
  private val workerReuseHdfsOutputStreamEnabled = conf.workerReuseHdfsOuputSteamEnabled
  private var s3MultipartUploadHandler: MultipartUploadHandler = _
  private var ossMultipartUploadHandler: MultipartUploadHandler = _
  var partNumber: Int = 1
  private val localStagingEnabled =
    conf.workerFlusherMultipartLocalStagingEnabled && storageType != StorageInfo.Type.HDFS
  // Bytes in stagingFile that the next part uploads first. Guarded by flushLock.
  private var stagingFile: PartStagingFile = _
  private var stagingDir: File = _
  private var stagedBytes: Int = 0
  private var stageNextFlush = false

  this.flusherBufferSize =
    if (dfsFileInfo.isS3()) {
      conf.workerS3FlusherBufferSize
    } else if (dfsFileInfo.isOSS()) {
      conf.workerOssFlusherBufferSize
    } else {
      conf.workerHdfsFlusherBufferSize
    }

  flushBuffer = takeBuffer()
  try {
    openFile()
  } catch {
    case t: Throwable =>
      // An open stream would keep a retry from creating the file again.
      val cleanup = new CleanupSteps
      cleanup.attempt(closeHdfsStream())
      abortMultipartUploads(cleanup)
      cleanup.attempt(returnBuffer(false))
      cleanup.addSuppressedTo(t)
      throw t
  }

  private def openFile(): Unit = {
    try {
      createFile()
    } catch {
      case e: IOException =>
        try
        // If create file failed, wait 10 ms and retry
        Thread.sleep(10)
        catch {
          case ex: InterruptedException =>
            throw new RuntimeException(ex)
        }
        // Start over, so the retry is fully initialized and leaves no closed stream behind.
        closeHdfsStream()
        try {
          createFile()
        } catch {
          case t: Throwable =>
            t.addSuppressed(e)
            throw t
        }
    }
  }

  private def createFile(): Unit = {
    hdfsStream = hadoopFs.create(dfsFileInfo.getDfsPath, true)
    if (!workerReuseHdfsOutputStreamEnabled) {
      closeHdfsStream()
    }
    hadoopFs.setReplication(dfsFileInfo.getDfsPath, conf.workerDfsReplicationFactor.toShort);
    if (dfsFileInfo.isS3) {
      this.s3MultipartUploadHandler = createS3MultipartUploadHandler()
      s3MultipartUploadHandler.startUpload()
    } else if (dfsFileInfo.isOSS) {
      val configuration = hadoopFs.getConf
      val ossEndpoint = configuration.get("fs.oss.endpoint")
      val ossAccessKey = configuration.get("fs.oss.accessKeyId")
      val ossSecretKey = configuration.get("fs.oss.accessKeySecret")

      val uri = hadoopFs.getUri
      val bucketName = uri.getHost
      val index = dfsFileInfo.getFilePath.indexOf(bucketName)
      val key = dfsFileInfo.getFilePath.substring(index + bucketName.length + 1)

      this.ossMultipartUploadHandler = TierWriterHelper.getOssMultipartUploadHandler(
        ossEndpoint,
        bucketName,
        ossAccessKey,
        ossSecretKey,
        key)
      ossMultipartUploadHandler.startUpload()
    }
  }

  storageManager.registerDiskFilePartitionWriter(
    partitionDataWriterContext.getPartitionDataWriter,
    partitionDataWriterContext.getWorkingDir,
    fileInfo.asInstanceOf[DiskFileInfo])

  protected def createS3MultipartUploadHandler(): MultipartUploadHandler = {
    val uri = hadoopFs.getUri
    val bucketName = uri.getHost
    val index = dfsFileInfo.getFilePath.indexOf(bucketName)
    val key = dfsFileInfo.getFilePath.substring(index + bucketName.length + 1)
    TierWriterHelper.getS3MultipartUploadHandler(
      storageManager.s3MultipartUploadHandlerSharedState,
      key)
  }

  def closeHdfsStream(): Unit = {
    if (hdfsStream != null) {
      hdfsStream.close()
      hdfsStream = null
    }
  }

  override def needEvict(): Boolean = {
    false
  }

  override def genFlushTask(finalFlush: Boolean, keepBuffer: Boolean): FlushTask = {
    var flushTask: FlushTask = null
    if (dfsFileInfo.isHdfs) {
      flushTask =
        new HdfsFlushTask(flushBuffer, hdfsStream, dfsFileInfo.getDfsPath(), notifier, true, source)
    } else if (stageNextFlush) {
      flushTask = new StagePartTask(flushBuffer, notifier, true, source, stagingFile)
    } else if (dfsFileInfo.isOSS) {
      flushTask = new OssFlushTask(
        flushBuffer,
        notifier,
        true,
        source,
        ossMultipartUploadHandler,
        partNumber,
        finalFlush,
        stagingFile,
        stagedBytes)
      partNumber = partNumber + 1
    } else {
      flushTask = new S3FlushTask(
        flushBuffer,
        notifier,
        true,
        source,
        s3MultipartUploadHandler,
        partNumber,
        finalFlush,
        stagingFile,
        stagedBytes)
      partNumber = partNumber + 1
    }
    // Count the pending flush once the task is created, so that a failure to create it leaves no
    // pending flush behind.
    notifier.numPendingFlushes.incrementAndGet()
    flushTask
  }

  override def writeInternal(buf: ByteBuf): Unit = {
    val numBytes = buf.readableBytes()
    val flushBufferReadableBytes = flushBuffer.readableBytes
    if (flushBufferReadableBytes != 0 &&
      stagedBytes + flushBufferReadableBytes + numBytes >= flusherBufferSize) {
      flush(false)
    }
    appendToFlushBuffer(buf)
  }

  override protected def accountAddedBytes(numBytes: Int): Unit = {
    MemoryManager.instance.incrementDiskBuffer(numBytes)
  }

  override def evict(file: TierWriterBase): Unit =
    throw new UnsupportedOperationException(s"Cannot evict $storageType file $filename")

  override def finalFlush(): Unit = {
    flushLock.synchronized {
      if (flushBuffer != null && (flushBuffer.readableBytes() > 0 || stagedBytes > 0)) {
        flush(true)
      }
    }
  }

  protected def minPartSize: Long = DfsTierWriter.minPartSize(storageType)

  // Every flush of an S3 or OSS file uploads one multipart part, and the store rejects the
  // upload on completion if a part other than the last is below its minimum part size. Memory
  // pressure, a write that would overflow the buffer and evicting a memory file can all flush a
  // smaller buffer, so only the final flush may cut a part below that minimum, counting the
  // staged bytes the part uploads first. Below it, only a requested stage runs.
  override def flush(finalFlush: Boolean, rebuildChunkOffsets: Boolean): Unit = {
    val bufferedBytes = if (flushBuffer == null) 0 else flushBuffer.readableBytes()
    if (finalFlush || stageNextFlush || stagedBytes + bufferedBytes >= minPartSize) {
      super.flush(finalFlush, rebuildChunkOffsets)
    } else if (rebuildChunkOffsets && bufferedBytes > 0) {
      // The evicted buffer is this tier's first data. Split its batches at chunk boundaries now,
      // and the flush that uploads them counts only the bytes written after.
      rebuildChunkOffsetsAfterFlush(bufferedBytes)
      bytesWithChunkOffsets = bufferedBytes
    }
  }

  // Below the minimum part size, memory pressure stages the buffer on local disk if it can, which
  // releases its memory; otherwise the buffer stays until it fills or the file is closed.
  override def flushOnMemoryPressure(): Unit = {
    flushLock.synchronized {
      val bufferedBytes = if (flushBuffer == null) 0 else flushBuffer.readableBytes()
      if (stagedBytes + bufferedBytes < minPartSize && bufferedBytes > 0 && canStage()) {
        stageNextFlush = true
        try {
          flush(false)
        } finally {
          stageNextFlush = false
        }
      } else {
        flush(false)
      }
    }
  }

  override protected def hasStagedBytes: Boolean = stagedBytes > 0

  // Staging needs a healthy local disk, checked on every stage, since staged bytes cannot move.
  private def canStage(): Boolean = {
    if (!localStagingEnabled || closed) {
      return false
    }
    val dirs = Option(storageManager.healthyLocalWorkingDirs()).getOrElse(Nil)
    if (stagingFile != null) {
      return dirs.contains(stagingDir)
    }
    if (dirs.isEmpty) {
      return false
    }
    val dir = dirs(Math.floorMod(filename.hashCode, dirs.size))
    val (appId, shuffleId) = Utils.splitShuffleKey(shuffleKey)
    val file = new File(dir, s"$appId/$shuffleId/$filename${PartStagingFile.SUFFIX}")
    try {
      stagingFile = new PartStagingFile(file)
      stagingDir = dir
      true
    } catch {
      case NonFatal(e) =>
        logWarning(s"Cannot stage parts of $filename in $file, keeping them in memory.", e)
        false
    }
  }

  private def closeStagingFile(): Unit = {
    if (stagingFile != null) {
      stagingFile.close()
    }
  }

  /**
   * Whether this file holds a buffer that only closing it can upload: with the staged bytes, data
   * below the minimum part size, which memory pressure could neither flush nor stage.
   */
  def holdsUnflushablePart: Boolean = flushLock.synchronized {
    !closed && flushBuffer != null && flushBuffer.readableBytes() > 0 &&
    stagedBytes + flushBuffer.readableBytes() < minPartSize
  }

  // .success goes last, after the index and the upload are complete.
  override def closeStreams(): Unit = {
    closeHdfsStream()
    closeStagingFile()
    val retryCount = conf.workerWriterHdfsCreateAuxiliaryFileMaxRetries
    val retryWait = conf.workerWriterHdfsCreateAuxiliaryFileRetryWait
    if (dfsFileInfo.isReduceFileMeta) {
      Utils.withRetryOnTimeoutOrIOException(retryCount, retryWait) {
        if (hadoopFs.exists(dfsFileInfo.getDfsIndexPath)) {
          hadoopFs.delete(dfsFileInfo.getDfsIndexPath, true)
        }
        val indexOutputStream = hadoopFs.create(dfsFileInfo.getDfsIndexPath)
        hadoopFs.setReplication(
          dfsFileInfo.getDfsIndexPath,
          conf.workerDfsReplicationFactor.toShort)
        val byteStream: ByteArrayOutputStream = new ByteArrayOutputStream()
        val dataStream = new DataOutputStream(byteStream)
        try {
          dataStream.writeInt(dfsFileInfo.getReduceFileMeta.getChunkOffsets.size)
          dfsFileInfo.getReduceFileMeta.getChunkOffsets.asScala.foreach(dataStream.writeLong(_))
          indexOutputStream.write(byteStream.toByteArray)
        } finally {
          if (dataStream != null) {
            dataStream.close()
          }
          if (indexOutputStream != null) {
            indexOutputStream.close()
          }
        }
      }
    }
    if (s3MultipartUploadHandler != null) {
      s3MultipartUploadHandler.complete()
      s3MultipartUploadHandler.close()
    }
    if (ossMultipartUploadHandler != null) {
      ossMultipartUploadHandler.complete()
      ossMultipartUploadHandler.close()
    }
    try {
      Utils.withRetryOnTimeoutOrIOException(retryCount, retryWait) {
        hadoopFs.create(dfsFileInfo.getDfsWriterSuccessPath).close()
      }
    } catch {
      // Readers do not need the marker, so a missing one must not fail a readable copy.
      case e: IOException =>
        logWarning(s"Failed to create ${dfsFileInfo.getDfsWriterSuccessPath}", e)
    }
  }

  override def notifyFileCommitted(): Unit =
    storageManager.notifyFileInfoCommitted(shuffleKey, filename, dfsFileInfo)

  override def closeResource(waitForFlush: Boolean): Unit = {
    closeStagingFile()
    if (s3MultipartUploadHandler != null) {
      s3MultipartUploadHandler.close()
    }
    if (ossMultipartUploadHandler != null) {
      ossMultipartUploadHandler.close()
    }
  }

  override protected def destroyResources(needsClose: Boolean, waitForFlush: Boolean): Unit = {
    super.destroyResources(needsClose, waitForFlush)
    dfsFileInfo.deleteAllFiles(hadoopFs)
  }

  override protected def discardFiles(cleanup: CleanupSteps): Unit = {
    cleanup.attempt(closeHdfsStream())
    // No part was uploaded, because no flush was queued, so the multipart upload is aborted.
    abortMultipartUploads(cleanup)
    // A DFS file has no working dir.
    cleanup.attempt(storageManager.unregisterDiskFilePartitionWriter(
      partitionDataWriterContext.getPartitionDataWriter,
      null,
      shuffleKey,
      filename,
      dfsFileInfo))
  }

  override def takeBufferInternal(): CompositeByteBuf = {
    flusher.takeBuffer()
  }

  override protected def returnUnusedBuffer(buffer: CompositeByteBuf): Unit = {
    flusher.returnBuffer(buffer, true)
  }

  override def returnBufferInternal(destroy: Boolean): Unit = {
    if (flushBuffer != null) {
      flusher.returnBuffer(flushBuffer, true)
      flushBuffer = null
    }
  }

  override def addFlushTask(task: FlushTask): Unit = {
    if (!flusher.addTask(task, writerCloseTimeoutMs, flushWorkerIndex)) {
      throw new FlushTaskTimeoutException
    }
    // Staged bytes change only once the flusher owns the task, which then always runs.
    task match {
      case staged: StagePartTask => stagedBytes += staged.size
      case _: S3FlushTask | _: OssFlushTask => stagedBytes = 0
      case _ =>
    }
  }

  def getFlusher(): Flusher = {
    flusher
  }

  override def handleException(): Unit = {
    val cleanup = new CleanupSteps
    abortMultipartUploads(cleanup)
    cleanup.attempt(closeStagingFile())
    cleanup.throwIfFailed()
  }

  // Each handler is closed even when aborting its upload fails.
  private def abortMultipartUploads(cleanup: CleanupSteps): Unit = {
    if (s3MultipartUploadHandler != null) {
      logWarning(s"Abort s3 multipart upload for ${fileInfo.getFilePath}")
      cleanup.attempt(s3MultipartUploadHandler.abort())
      cleanup.attempt(s3MultipartUploadHandler.close())
    }
    if (ossMultipartUploadHandler != null) {
      logWarning(s"Abort Oss multipart upload for ${fileInfo.getFilePath}")
      cleanup.attempt(ossMultipartUploadHandler.abort())
      cleanup.attempt(ossMultipartUploadHandler.close())
    }
  }
}

private[storage] class FlushTaskTimeoutException extends IOException("Add flush task timeout.")

/**
 * Runs every cleanup step even if one fails, keeping the first failure with the others suppressed.
 * An interruption is recorded and restored once the failure is thrown.
 */
private[storage] class CleanupSteps {
  private var failure: Throwable = _
  private var interrupted = false

  def attempt(step: => Unit): Unit = {
    try {
      step
    } catch {
      case e: InterruptedException =>
        interrupted = true
        add(e)
      case NonFatal(e) =>
        add(e)
    }
  }

  private def add(e: Throwable): Unit = {
    if (failure == null) {
      failure = e
    } else if (failure ne e) {
      failure.addSuppressed(e)
    }
  }

  def failed: Boolean = failure != null

  def throwIfFailed(): Unit = {
    if (failure != null) {
      restoreInterrupt()
      throw failure
    }
  }

  /** Adds the failures to `primary`, which the caller is about to throw. */
  def addSuppressedTo(primary: Throwable): Unit = {
    if (failure != null && (failure ne primary)) {
      restoreInterrupt()
      primary.addSuppressed(failure)
    }
  }

  private def restoreInterrupt(): Unit = {
    if (interrupted) {
      Thread.currentThread().interrupt()
    }
  }
}

object DfsTierWriter {
  // Smallest part a multipart upload accepts for every part but the last.
  val S3_MIN_PART_SIZE: Long = 5L * 1024 * 1024
  val OSS_MIN_PART_SIZE: Long = 100L * 1024

  def minPartSize(storageType: StorageInfo.Type): Long = storageType match {
    case StorageInfo.Type.S3 => S3_MIN_PART_SIZE
    case StorageInfo.Type.OSS => OSS_MIN_PART_SIZE
    case _ => 0L
  }
}
