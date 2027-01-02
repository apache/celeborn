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

package org.apache.celeborn.service.deploy.worker.storage;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import scala.Option;

import com.google.common.annotations.VisibleForTesting;
import com.google.protobuf.GeneratedMessageV3;
import io.netty.buffer.ByteBuf;
import org.roaringbitmap.RoaringBitmap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.exception.AlreadyClosedException;
import org.apache.celeborn.common.exception.CelebornIOException;
import org.apache.celeborn.common.meta.*;
import org.apache.celeborn.common.metrics.source.AbstractSource;
import org.apache.celeborn.common.protocol.PartitionSplitMode;
import org.apache.celeborn.common.protocol.StorageInfo;
import org.apache.celeborn.service.deploy.worker.WorkerSource;
import org.apache.celeborn.service.deploy.worker.congestcontrol.CongestionController;
import org.apache.celeborn.service.deploy.worker.congestcontrol.UserCongestionControlContext;
import org.apache.celeborn.service.deploy.worker.memory.MemoryManager;

/*
 * Note: Once FlushNotifier.exception is set, the whole file is not available.
 *       That's fine some of the internal state(e.g. bytesFlushed) may be inaccurate.
 */
public class PartitionDataWriter implements DeviceObserver {
  private static final Logger logger = LoggerFactory.getLogger(PartitionDataWriter.class);

  private final long splitThreshold;
  private final PartitionSplitMode splitMode;
  private final long memoryFileStorageMaxFileSize;
  private final AtomicInteger numPendingWrites = new AtomicInteger(0);
  private final Object closeLock = new Object();
  // Serializes events with the closing flag so a running regionFinish cannot interleave with the
  // final index flush/close. Unlike closeLock, close() holds this only to stop admission, so a
  // late event is rejected without queueing behind final close I/O on the Netty event loop.
  private final Object eventLock = new Object();
  private volatile boolean closing = false;
  // Latches on the first hard split of this file so the hard split cause is logged once per
  // split file instead of once per push. Dies with the writer, so it needs no cleanup.
  private final AtomicBoolean hardSplitLogged = new AtomicBoolean(false);
  private final PartitionDataWriterContext writerContext;
  protected final AbstractSource source; // metrics
  private final String writerString;
  private final StorageManager storageManager;
  private final FlushNotifier notifier = new FlushNotifier();

  private UserCongestionControlContext userCongestionControlContext = null;
  private volatile TierWriterBase currentTierWriter;

  public PartitionDataWriter(
      StorageManager storageManager,
      AbstractSource workerSource,
      CelebornConf conf,
      DeviceMonitor deviceMonitor,
      PartitionDataWriterContext writerContext) {
    memoryFileStorageMaxFileSize = conf.workerMemoryFileStorageMaxFileSize();
    this.writerContext = writerContext;
    this.source = workerSource;

    this.storageManager = storageManager;
    this.splitThreshold = writerContext.getSplitThreshold();
    this.splitMode = writerContext.getPartitionSplitMode();
    String shuffleKey = writerContext.getShuffleKey();
    String filename = writerContext.getPartitionLocation().getFileName();

    writerString = shuffleKey + "-" + filename + "-partition-writer";

    logger.debug("FileWriter {} split threshold {} mode {}", this, splitThreshold, splitMode);
    if (CongestionController.instance() != null) {
      userCongestionControlContext =
          CongestionController.instance()
              .getUserCongestionContext(writerContext.getUserIdentifier());
    }

    writerContext.setPartitionDataWriter(this);
    writerContext.setDeviceMonitor(deviceMonitor);
    // The local tier registers its observer during construction.
    synchronized (this) {
      installTier(
          storageManager
              .storagePolicy()
              .createFileWriter(writerContext, numPendingWrites, notifier));
    }
  }

  private void installTier(TierWriterBase tier) {
    currentTierWriter = tier;
    if (tier.fileInfo() instanceof LocalFileReservation) {
      LocalFileReservation local = (LocalFileReservation) tier.fileInfo();
      if (local.deviceFailed()) {
        notifyError(local.disk().mountPoint(), DiskStatus.CRITICAL_ERROR);
      }
    }
  }

  public DiskFileInfo getDiskFileInfo() {
    // Disk accounting can see this writer before construction or eviction installs the local tier.
    TierWriterBase tier = currentTierWriter;
    FileInfo info = tier == null ? null : tier.fileInfo();
    return info instanceof DiskFileInfo ? (DiskFileInfo) info : null;
  }

  public String getFilePath() {
    DiskFileInfo diskFileInfo = getDiskFileInfo();
    if (diskFileInfo != null) {
      return diskFileInfo.getFilePath();
    }
    return "";
  }

  @VisibleForTesting
  public void incrementPendingWrites() {
    numPendingWrites.incrementAndGet();
  }

  /** Admit a push only while the writer is open and has not started closing. */
  public boolean tryIncrementPendingWrites() {
    if (closing || isClosed()) {
      return false;
    }
    // Register before the final closing check. If this check admits the push, its pending count
    // precedes close publishing closing=true and draining writes. Otherwise return the count
    // without acquiring the writer monitor, even if final close is already doing I/O.
    numPendingWrites.incrementAndGet();
    if (closing || isClosed()) {
      numPendingWrites.decrementAndGet();
      return false;
    }
    return true;
  }

  public void decrementPendingWrites() {
    numPendingWrites.decrementAndGet();
  }

  // this will only happen if a worker is under memory pressure
  @VisibleForTesting
  public synchronized void flush() {
    currentTierWriter.flush(false, false);
  }

  public boolean needHardSplitForMemoryShuffleStorage() {
    // Disk-backed writers never need this memory-only split check. Avoid contending with writes and
    // evictions on the hot push path for the common case.
    TierWriterBase tierWriter = currentTierWriter;
    if (!(tierWriter instanceof MemoryTierWriter)) {
      return false;
    }

    synchronized (this) {
      tierWriter = currentTierWriter;
      if (!(tierWriter instanceof MemoryTierWriter)) {
        return false;
      }
      return !storageManager.localOrDfsStorageAvailable()
          && (tierWriter.fileInfo().getFileLength() > memoryFileStorageMaxFileSize
              || !MemoryManager.instance().memoryFileStorageAvailable());
    }
  }

  public synchronized void write(ByteBuf data) throws IOException {
    if (currentTierWriter.needEvict()) {
      evict(false);
    }
    currentTierWriter.write(data);
  }

  public RoaringBitmap getMapIdBitMap() {
    Option<RoaringBitmap> bitmapOpt = currentTierWriter.metaHandler().getMapIdBitmap();
    // to keep compatible with scala 2.11
    if (bitmapOpt.isDefined()) {
      return bitmapOpt.get();
    }
    return null;
  }

  public StorageInfo getStorageInfo() {
    StorageInfo storageInfo = null;
    FileInfo fileInfo = currentTierWriter.fileInfo();
    if (fileInfo instanceof DiskFileInfo) {
      DiskFileInfo diskFileInfo = (DiskFileInfo) fileInfo;
      if (diskFileInfo.isDFS()) {
        if (diskFileInfo.isS3()) {
          storageInfo = new StorageInfo(StorageInfo.Type.S3, true, diskFileInfo.getFilePath());
        } else if (diskFileInfo.isOSS()) {
          storageInfo = new StorageInfo(StorageInfo.Type.OSS, true, diskFileInfo.getFilePath());
        } else {
          storageInfo = new StorageInfo(StorageInfo.Type.HDFS, true, diskFileInfo.getFilePath());
        }
      } else {
        LocalFlusher flusher = (LocalFlusher) currentTierWriter.getFlusher();
        storageInfo = new StorageInfo(flusher.diskType(), true, "");
      }
    } else if (fileInfo instanceof MemoryFileInfo) {
      storageInfo = new StorageInfo(StorageInfo.Type.MEMORY, true, "");
    }
    if (storageInfo != null
        && currentTierWriter.fileInfo().getFileMeta() instanceof ReduceFileMeta) {
      storageInfo.setFileSize(currentTierWriter.fileInfo().getFileLength());
      storageInfo.setChunkOffsets(
          ((ReduceFileMeta) currentTierWriter.fileInfo().getFileMeta()).getChunkOffsets());
    }
    return storageInfo;
  }

  public boolean isClosed() {
    return currentTierWriter.closed();
  }

  /**
   * Evicts this memory file to the storage chosen by the evict policy. It is synchronized with
   * flush, because the memory manager may evict a file under memory pressure. When the data of the
   * memory file can not be handed to the new file, the new file is discarded and this memory file
   * is kept, so that it can be evicted again.
   *
   * @param checkClose true when the memory manager evicts under memory pressure, then a closed file
   *     is skipped. false when a write exceeds the max memory file size or the worker shuts down
   *     gracefully.
   * @throws CelebornIOException if there is no storage to evict to, or creating the file to evict
   *     to is interrupted. The file stays in memory.
   */
  public synchronized void evict(boolean checkClose) throws CelebornIOException {
    // close and evict might be invoked concurrently
    // do not evict committed files from memory manager
    // evict memory file info if worker is shutdown gracefully
    if (checkClose) {
      if (currentTierWriter.closed()) {
        return;
      }
    }
    // Only memory files can be evicted. The memory manager works on a snapshot of memory writers,
    // so it may reach a writer that a push has already evicted to disk.
    if (!(currentTierWriter.fileInfo() instanceof MemoryFileInfo) || !notifier.tryBeginFileIO()) {
      return;
    }
    try {
      evictMemoryFile();
    } finally {
      notifier.endFileIO();
    }
  }

  private void evictMemoryFile() throws CelebornIOException {
    // Returns null when there is no evict policy for memory files, and throws a
    // CelebornIOException when no storage in the evict policy is available.
    TierWriterBase newTierWriter =
        storageManager
            .storagePolicy()
            .getEvictedFileWriter(currentTierWriter, writerContext, numPendingWrites, notifier);
    if (newTierWriter == null) {
      throw new CelebornIOException("No evict policy for " + this);
    }
    boolean committed = currentTierWriter.committed();
    FileInfo newFileInfo = newTierWriter.fileInfo();
    if (committed && newFileInfo instanceof DiskFileInfo && ((DiskFileInfo) newFileInfo).isDFS()) {
      // Clients can open the new file as soon as the memory tier is evicted.
      ((DiskFileInfo) newFileInfo).setRelocated(true);
    }
    currentTierWriter.evict(newTierWriter);
    installTier(newTierWriter);
    if (committed) {
      // Graceful shutdown must finish the new tier before checkpointing the memory file.
      // Its pushes have already drained when the memory tier was committed.
      try {
        newTierWriter.close(false);
      } catch (Exception failure) {
        // The memory file was already unregistered. Roll back only this eviction target.
        try {
          storageManager.rollbackPartitionWriter(
              writerContext.getShuffleKey(),
              writerContext.getPartitionLocation().getFileName(),
              this);
        } catch (Exception cleanup) {
          if (cleanup != failure) {
            failure.addSuppressed(cleanup);
          }
        }
        if (failure instanceof InterruptedException) {
          Thread.currentThread().interrupt();
        }
        if (failure instanceof CelebornIOException) {
          throw (CelebornIOException) failure;
        }
        throw new CelebornIOException(failure);
      }
    }
  }

  private void stopWriteAdmission() {
    closing = true;
  }

  public void destroy(IOException ioException) {
    destroy(ioException, true);
  }

  /** Stop new local I/O before a batch starts deleting files. Already admitted I/O can finish. */
  public CompletableFuture<Void> prepareForSlotDestroy() {
    stopWriteAdmission();
    return notifier.prepareForSlotDestroy();
  }

  private void destroy(IOException ioException, boolean waitForFlush) {
    stopWriteAdmission();
    synchronized (this) {
      currentTierWriter.destroy(ioException, waitForFlush);
    }
  }

  public long close() {
    synchronized (closeLock) {
      synchronized (eventLock) {
        // Publish closing under eventLock: an event either finished before this check or observes
        // closing and rejects, so it never waits for the final close I/O below while holding the
        // event loop.
        stopWriteAdmission();
      }
      synchronized (this) {
        if (isClosed()) {
          // Preserve the already-closed failure without waiting on outstanding writes again.
          return currentTierWriter.close(false);
        }
      }
      long length;
      try {
        // Admitted pushes need this writer's monitor to finish writing and decrement pending.
        // Reject new pushes, but release the monitor while draining the admitted ones.
        currentTierWriter.waitOnNoPendingWrites();
      } finally {
        synchronized (this) {
          // Eviction may have changed the tier while draining. Close the current tier and do not
          // wait for pending writes again while holding the writer monitor.
          length = currentTierWriter.close(false);
          source.updateHistogram(WorkerSource.PARTITION_FILE_SIZE(), length);
        }
      }
      return length;
    }
  }

  public FileInfo getCurrentFileInfo() {
    return currentTierWriter.fileInfo();
  }

  public IOException getException() {
    if (notifier.hasException()) {
      return notifier.exception.get();
    } else {
      return null;
    }
  }

  @Override
  public boolean equals(Object o) {
    if (o == null || getClass() != o.getClass()) return false;
    PartitionDataWriter that = (PartitionDataWriter) o;
    return Objects.equals(writerString, that.writerString);
  }

  @Override
  public int hashCode() {
    return Objects.hashCode(writerString);
  }

  @Override
  public String toString() {
    return writerString;
  }

  public void flushOnMemoryPressure() throws IOException {
    // this won't happen if this writer is in memory
    flush();
  }

  public long getSplitThreshold() {
    return splitThreshold;
  }

  public PartitionSplitMode getSplitMode() {
    return splitMode;
  }

  /** Returns true only for the first hard split of this file, false for every subsequent one. */
  public boolean shouldLogHardSplit() {
    return hardSplitLogged.compareAndSet(false, true);
  }

  @Override
  public void notifyError(String mountPoint, DiskStatus diskStatus) {
    TierWriterBase tier = currentTierWriter;
    // A local tier registers its observer before construction or eviction finishes. Bind the
    // notification to that reservation so a delayed callback cannot destroy a later retry.
    if (tier == null || tier instanceof MemoryTierWriter) {
      DiskFileInfo target =
          storageManager.getDiskFileInfo(
              writerContext.getShuffleKey(), writerContext.getPartitionLocation().getFileName());
      if (!(target instanceof LocalFileReservation)) {
        return;
      }
      LocalFileReservation local = (LocalFileReservation) target;
      if (!isOnDeviceOf(mountPoint, local.disk().mountPoint())) {
        return;
      }
      local.markDeviceFailed();
      // Either installTier observes the failure or we observe the newly installed tier.
      tier = currentTierWriter;
      if (tier == null || tier.fileInfo() != target) {
        return;
      }
    } else if (tier.committed() || !isOnDeviceOf(mountPoint, getLocalMountPoint())) {
      return;
    }
    FileInfo target = tier.fileInfo();
    IOException failure =
        new IOException(
            "Destroy FileWriter "
                + this
                + " by device ERROR."
                + " Disk: "
                + mountPoint
                + " Status: "
                + diskStatus);
    if (!tier.markDeviceFailed(failure)) {
      return;
    }
    // Device notifications are serial. Never wait here for a flush, commit or cleanup.
    Runnable cleanup =
        () -> {
          synchronized (this) {
            if (currentTierWriter != null
                && currentTierWriter.fileInfo() == target
                && !currentTierWriter.committed()) {
              destroy(failure, false);
            }
          }
        };
    CompletableFuture<Void> pending = notifier.pendingFileIO();
    if (pending == null) {
      storageManager.deferWriterCleanup(mountPoint, cleanup);
    } else {
      pending.thenRun(() -> storageManager.deferWriterCleanup(mountPoint, cleanup));
    }
  }

  /**
   * Whether the current file is on the device of {@code mountPoint}. The error may be for a
   * discarded eviction target, while the current file is in memory or on another disk.
   */
  private boolean isOnDeviceOf(String mountPoint, String currentMountPoint) {
    if (currentMountPoint == null) {
      return false;
    }
    if (mountPoint.equals(currentMountPoint)) {
      return true;
    }
    DiskInfo reported = storageManager.diskInfos().get(mountPoint);
    DiskInfo current = storageManager.diskInfos().get(currentMountPoint);
    return reported != null
        && current != null
        && Objects.equals(reported.deviceInfo(), current.deviceInfo());
  }

  public String getLocalMountPoint() {
    Flusher flusher = currentTierWriter.getFlusher();
    return flusher instanceof LocalFlusher ? ((LocalFlusher) flusher).mountPoint() : null;
  }

  // These empty methods are intended to match scala 2.11 restrictions that
  // trait can not be used as an interface with default implementation.
  @Override
  public void notifyHealthy(String mountPoint) {}

  @Override
  public void notifyHighDiskUsage(String mountPoint) {}

  @Override
  public void notifyNonCriticalError(String mountPoint, DiskStatus diskStatus) {}

  public MemoryFileInfo getMemoryFileInfo() {
    return ((MemoryFileInfo) currentTierWriter.fileInfo());
  }

  public UserCongestionControlContext getUserCongestionControlContext() {
    return userCongestionControlContext;
  }

  private void checkEventAdmission() throws AlreadyClosedException {
    if (closing || isClosed()) {
      throw new AlreadyClosedException(
          "PartitionDataWriter is closing or already closed! File name:" + getFilePath());
    }
  }

  public void handleEvents(GeneratedMessageV3 message) throws IOException {
    // Reject late events quickly without waiting for final close to release eventLock.
    checkEventAdmission();
    synchronized (eventLock) {
      // Serialize events with the closing flag so the final index flush/close cannot interleave
      // with a running regionFinish. Holding eventLock (not this monitor) keeps destroy/cleanFile
      // on the writer monitor unblocked while regionFinish writes, matching
      // LocalFileReservation's deferred close.
      checkEventAdmission();
      currentTierWriter.metaHandler().handleEvent(message);
    }
  }

  public PartitionMetaHandler getMetaHandler() {
    return currentTierWriter.metaHandler();
  }

  public Flusher getFlusher() {
    return currentTierWriter.getFlusher();
  }
}
