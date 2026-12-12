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

package org.apache.celeborn.service.deploy.worker.memory;

import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

import scala.util.control.NonFatal;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Throwables;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.util.internal.PlatformDependent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.exception.CelebornIOException;
import org.apache.celeborn.common.meta.MemoryFileInfo;
import org.apache.celeborn.common.metrics.source.AbstractSource;
import org.apache.celeborn.common.network.util.NettyUtils;
import org.apache.celeborn.common.protocol.TransportModuleConstants;
import org.apache.celeborn.common.util.ExceptionUtils;
import org.apache.celeborn.common.util.ThreadUtils;
import org.apache.celeborn.common.util.Utils;
import org.apache.celeborn.reflect.DynMethods;
import org.apache.celeborn.service.deploy.worker.storage.CreditStreamManager;
import org.apache.celeborn.service.deploy.worker.storage.PartitionDataWriter;
import org.apache.celeborn.service.deploy.worker.storage.StorageManager;

public class MemoryManager {
  private static final Logger logger = LoggerFactory.getLogger(MemoryManager.class);
  private static volatile MemoryManager _INSTANCE = null;
  @VisibleForTesting public long maxDirectMemory;
  private final long pausePushDataThreshold;
  private final long pauseReplicateThreshold;
  private final double directMemoryResumeRatio;
  private final double pinnedMemoryResumeRatio;
  private final long maxSortMemory;
  private final int forceAppendPauseSpentTimeThreshold;
  private final List<MemoryPressureListener> memoryPressureListeners = new ArrayList<>();

  private final ScheduledExecutorService checkService =
      ThreadUtils.newDaemonSingleThreadScheduledExecutor("worker-memory-manager-checker");

  private final ScheduledExecutorService reportService =
      ThreadUtils.newDaemonSingleThreadScheduledExecutor("worker-memory-manager-reporter");

  private final ExecutorService actionService =
      ThreadUtils.newDaemonSingleThreadExecutor("worker-memory-manager-actor");

  private final AtomicBoolean trimInProcess = new AtomicBoolean(false);

  private final AtomicLong sortMemoryCounter = new AtomicLong(0);
  private final AtomicLong diskBufferCounter = new AtomicLong(0);
  private final LongAdder pausePushDataCounter = new LongAdder();
  private final LongAdder pausePushDataAndReplicateCounter = new LongAdder();
  public volatile ServingState servingState = ServingState.NONE_PAUSED;
  private long pausePushDataStartTime = -1L;
  private long pausePushDataTime = 0L;
  private long pausePushDataAndReplicateStartTime = -1L;
  private long pausePushDataAndReplicateTime = 0L;
  private int trimCounter = 0;
  private volatile boolean isPaused = false;
  // For credit stream
  private final AtomicLong readBufferCounter = new AtomicLong(0);
  private long readBufferThreshold;
  private long readBufferTarget;
  private ReadBufferDispatcher readBufferDispatcher;
  private final List<ReadBufferTargetChangeListener> readBufferTargetChangeListeners =
      new ArrayList<>();
  private long lastNotifiedTarget = 0;
  private final ScheduledExecutorService readBufferTargetUpdateService =
      ThreadUtils.newDaemonSingleThreadScheduledExecutor(
          "worker-memory-manager-read-buffer-target-updater");
  private CreditStreamManager creditStreamManager = null;

  private long memoryFileStorageThreshold;
  private final LongAdder memoryFileStorageCounter = new LongAdder();
  // Memory files keep their data until they are evicted or their shuffle expires. Unpooled buffers
  // return that memory as soon as a file releases them, instead of pinning partially used chunks.
  private final UnpooledByteBufAllocator memoryFileStorageAllocator =
      new UnpooledByteBufAllocator(true);
  private final StorageManager storageManager;
  private final EvictionFailureReporter evictionFailureReporter =
      new EvictionFailureReporter(TimeUnit.MINUTES.toMillis(1), System::currentTimeMillis);
  private boolean pinnedMemoryCheckEnabled;
  private long pinnedMemoryCheckInterval;
  private long pinnedMemoryLastCheckTime = 0;
  private boolean resumingByPinnedMemory = false;
  private long workerPinnedMemoryResumeKeepTime;

  @VisibleForTesting
  public static MemoryManager initialize(CelebornConf conf) {
    return initialize(conf, null, null);
  }

  public static MemoryManager initialize(
      CelebornConf conf, StorageManager storageManager, AbstractSource source) {
    if (_INSTANCE == null) {
      synchronized (MemoryManager.class) {
        if (_INSTANCE == null) {
          _INSTANCE = new MemoryManager(conf, storageManager, source);
        }
      }
    }
    return _INSTANCE;
  }

  public void registerMemoryListener(MemoryPressureListener listener) {
    synchronized (memoryPressureListeners) {
      memoryPressureListeners.add(listener);
    }
  }

  public static MemoryManager instance() {
    return _INSTANCE;
  }

  private MemoryManager(CelebornConf conf, StorageManager storageManager, AbstractSource source) {
    double pausePushDataRatio = conf.workerDirectMemoryRatioToPauseReceive();
    double pauseReplicateRatio = conf.workerDirectMemoryRatioToPauseReplicate();
    this.directMemoryResumeRatio = conf.workerDirectMemoryRatioToResume();
    this.pinnedMemoryResumeRatio = conf.workerPinnedMemoryRatioToResume();
    double maxSortMemRatio = conf.workerPartitionSorterDirectMemoryRatioThreshold();
    double readBufferRatio = conf.workerDirectMemoryRatioForReadBuffer();
    double memoryFileStorageRatio = conf.workerDirectMemoryRatioForMemoryFilesStorage();
    long checkInterval = conf.workerDirectMemoryPressureCheckIntervalMs();
    this.pinnedMemoryCheckEnabled = conf.workerPinnedMemoryCheckEnabled();
    this.pinnedMemoryCheckInterval = conf.workerPinnedMemoryCheckIntervalMs();
    this.workerPinnedMemoryResumeKeepTime = conf.workerPinnedMemoryResumeKeepTime();
    long reportInterval = conf.workerDirectMemoryReportIntervalSecond();
    double readBufferTargetRatio = conf.readBufferTargetRatio();
    long readBufferTargetUpdateInterval = conf.readBufferTargetUpdateInterval();
    long readBufferTargetNotifyThreshold = conf.readBufferTargetNotifyThreshold();
    boolean aggressiveEvictModeEnabled = conf.workerMemoryFileStorageEictAggressiveModeEnabled();
    double evictRatio = conf.workerMemoryFileStorageEvictRatio();
    forceAppendPauseSpentTimeThreshold = conf.metricsWorkerForceAppendPauseSpentTimeThreshold();
    maxDirectMemory =
        DynMethods.builder("maxDirectMemory")
            .impl("jdk.internal.misc.VM") // for Java 10 and above
            .impl("sun.misc.VM") // for Java 9 and previous
            .buildStatic()
            .<Long>invoke();

    Preconditions.checkArgument(maxDirectMemory > 0);
    Preconditions.checkArgument(
        pauseReplicateRatio > pausePushDataRatio,
        String.format(
            "Invalid config, %s(%s) should be greater than %s(%s)",
            CelebornConf.WORKER_DIRECT_MEMORY_RATIO_PAUSE_REPLICATE().key(),
            pauseReplicateRatio,
            CelebornConf.WORKER_DIRECT_MEMORY_RATIO_PAUSE_RECEIVE().key(),
            pausePushDataRatio));
    Preconditions.checkArgument(pausePushDataRatio > directMemoryResumeRatio);
    if (memoryFileStorageRatio > 0) {
      Preconditions.checkArgument(
          directMemoryResumeRatio > (readBufferRatio + memoryFileStorageRatio),
          String.format(
              "Invalid config, %s(%s) should be greater than %s(%s) + %s(%s)",
              CelebornConf.WORKER_DIRECT_MEMORY_RATIO_RESUME().key(),
              directMemoryResumeRatio,
              CelebornConf.WORKER_DIRECT_MEMORY_RATIO_FOR_READ_BUFFER().key(),
              readBufferRatio,
              CelebornConf.WORKER_DIRECT_MEMORY_RATIO_FOR_MEMORY_FILE_STORAGE().key(),
              memoryFileStorageRatio));
    }

    maxSortMemory = ((long) (maxDirectMemory * maxSortMemRatio));
    pausePushDataThreshold = (long) (maxDirectMemory * pausePushDataRatio);
    pauseReplicateThreshold = (long) (maxDirectMemory * pauseReplicateRatio);
    readBufferThreshold = (long) (maxDirectMemory * readBufferRatio);
    readBufferTarget = (long) (readBufferThreshold * readBufferTargetRatio);
    memoryFileStorageThreshold = (long) (maxDirectMemory * memoryFileStorageRatio);

    checkService.scheduleWithFixedDelay(
        () -> {
          try {
            switchServingState();
          } catch (Exception e) {
            logger.error("Memory tracker check error", e);
          }
        },
        checkInterval,
        checkInterval,
        TimeUnit.MILLISECONDS);

    reportService.scheduleWithFixedDelay(
        () ->
            logger.info(
                "Direct memory usage: {}/{}, "
                    + "disk buffer size: {}, "
                    + "sort memory size: {}, "
                    + "read buffer size: {}, "
                    + "memory file storage size : {}",
                Utils.bytesToString(getNettyUsedDirectMemory()),
                Utils.bytesToString(maxDirectMemory),
                Utils.bytesToString(diskBufferCounter.get()),
                Utils.bytesToString(sortMemoryCounter.get()),
                Utils.bytesToString(readBufferCounter.get()),
                Utils.bytesToString(memoryFileStorageCounter.sum())),
        reportInterval,
        reportInterval,
        TimeUnit.SECONDS);

    if (readBufferThreshold > 0) {
      // if read buffer threshold is zero means that there will be no map data partitions
      readBufferDispatcher = new ReadBufferDispatcher(this, conf, source);
      readBufferTargetUpdateService.scheduleWithFixedDelay(
          () -> {
            try {
              if (creditStreamManager != null) {
                int mapPartitionDataCount = creditStreamManager.getActiveMapPartitionCount();
                if (mapPartitionDataCount > 0) {
                  long currentTarget =
                      (long) Math.ceil(readBufferTarget * 1.0 / mapPartitionDataCount);
                  if (Math.abs(lastNotifiedTarget - currentTarget)
                      > readBufferTargetNotifyThreshold) {
                    synchronized (readBufferTargetChangeListeners) {
                      logger.debug(
                          "read buffer target changed {} -> {} active map partition count {}",
                          lastNotifiedTarget,
                          currentTarget,
                          mapPartitionDataCount);
                      for (ReadBufferTargetChangeListener changeListener :
                          readBufferTargetChangeListeners) {
                        changeListener.onChange(currentTarget);
                      }
                      lastNotifiedTarget = currentTarget;
                    }
                  }
                }
              }
            } catch (Exception e) {
              logger.warn("Failed update buffer target", e);
            }
          },
          readBufferTargetUpdateInterval,
          readBufferTargetUpdateInterval,
          TimeUnit.MILLISECONDS);
    }

    this.storageManager = storageManager;
    if (memoryFileStorageThreshold > 0
        && storageManager != null
        && storageManager.localOrDfsStorageAvailable()) {
      ScheduledExecutorService memoryFileStorageService =
          ThreadUtils.newDaemonSingleThreadScheduledExecutor("memory-file-storage-checker");
      memoryFileStorageService.scheduleWithFixedDelay(
          () -> {
            // An escaping throwable would cancel all future runs of this periodic task, so only
            // fatal errors may escape.
            try {
              if (shouldEvict(aggressiveEvictModeEnabled, evictRatio)) {
                evictMemoryWriters(
                    storageManager.memoryWriters(),
                    () -> shouldEvict(aggressiveEvictModeEnabled, evictRatio),
                    evictionFailureReporter);
              }
            } catch (Throwable t) {
              if (isInterrupted(t)) {
                logger.warn("Evict thread is interrupted", t);
                return;
              }
              if (!NonFatal.apply(t)) {
                throw t;
              }
              logger.error("Evict thread encounter error", t);
            }
          },
          checkInterval,
          checkInterval,
          TimeUnit.MILLISECONDS);
    }

    logger.info(
        "Memory tracker initialized with: "
            + "max direct memory: {}, pause push memory: {}, "
            + "pause replication memory: {},  "
            + "read buffer memory limit: {} target: {}, "
            + "memory shuffle storage limit: {}, "
            + "resume by direct memory ratio: {}, "
            + "resume by pinned memory ratio: {}",
        Utils.bytesToString(maxDirectMemory),
        Utils.bytesToString(pausePushDataThreshold),
        Utils.bytesToString(pauseReplicateThreshold),
        Utils.bytesToString(readBufferThreshold),
        Utils.bytesToString(readBufferTarget),
        Utils.bytesToString(memoryFileStorageThreshold),
        directMemoryResumeRatio,
        pinnedMemoryResumeRatio);
  }

  /**
   * Evicts memory writers, largest first, while {@code shouldContinue} holds. A non-fatal failure
   * to evict one writer, e.g. no storage to evict it to, does not stop the eviction of the others,
   * and is reported by {@code failureReporter}. An interruption stops the eviction with the
   * interrupt status of the thread set, and a fatal error is rethrown.
   */
  @VisibleForTesting
  public static void evictMemoryWriters(
      Map<MemoryFileInfo, PartitionDataWriter> memoryWriters,
      BooleanSupplier shouldContinue,
      EvictionFailureReporter failureReporter) {
    // Writers keep growing while this runs, so sort on a snapshot of their sizes.
    List<Map.Entry<Long, PartitionDataWriter>> candidates = new ArrayList<>();
    for (Map.Entry<MemoryFileInfo, PartitionDataWriter> entry : memoryWriters.entrySet()) {
      candidates.add(
          new AbstractMap.SimpleImmutableEntry<>(entry.getKey().getFileLength(), entry.getValue()));
    }
    if (candidates.isEmpty()) {
      return;
    }
    logger.debug("Start evicting {} memory file infos", candidates.size());
    candidates.sort(Map.Entry.<Long, PartitionDataWriter>comparingByKey().reversed());
    for (Map.Entry<Long, PartitionDataWriter> candidate : candidates) {
      if (!shouldContinue.getAsBoolean()) {
        break;
      }
      PartitionDataWriter writer = candidate.getValue();
      logger.debug("Evict writer {}", writer);
      try {
        writer.evict(true);
      } catch (Throwable t) {
        if (isInterrupted(t)) {
          logger.warn("Interrupted while evicting writer {}, stop evicting", writer, t);
          break;
        }
        if (!NonFatal.apply(t)) {
          // Fatal errors other than an interruption are unchecked, so they are rethrown as is.
          Throwables.throwIfUnchecked(t);
          throw new IllegalStateException(t);
        }
        // An interrupted rollback only restores the interrupt status, its cause chain has none.
        if (Thread.currentThread().isInterrupted()) {
          logger.warn("Interrupted while evicting writer {}, stop evicting", writer, t);
          break;
        }
        failureReporter.record(writer, t);
      }
    }
    failureReporter.report();
  }

  /**
   * Reports the failures to evict memory files. While the memory pressure lasts, the checker evicts
   * every few milliseconds and meets the same failures again, so the failures are aggregated by
   * reason. Each reason is reported at most once per interval, with the number of its failures
   * since its last report and the first of them.
   */
  @VisibleForTesting
  public static class EvictionFailureReporter {
    private static final String NO_EVICT_FILE = "no file to evict to could be created";
    private static final String ERROR = "error";

    private static class Failures {
      private boolean reported = false;
      private long lastReportTimeMs;
      private int count = 0;
      private String firstWriter;
      private Throwable firstFailure;
    }

    private final long intervalMs;
    private final LongSupplier clockMs;
    private final Map<String, Failures> failuresByReason = new LinkedHashMap<>();

    public EvictionFailureReporter(long intervalMs, LongSupplier clockMs) {
      this.intervalMs = intervalMs;
      this.clockMs = clockMs;
    }

    public synchronized void record(PartitionDataWriter writer, Throwable failure) {
      String reason;
      if (failure instanceof CelebornIOException) {
        // PartitionDataWriter#evict throws a CelebornIOException when it can not create a file to
        // evict to.
        reason = NO_EVICT_FILE;
      } else {
        reason = ERROR;
      }
      Failures failures = failuresByReason.computeIfAbsent(reason, r -> new Failures());
      if (failures.count == 0) {
        failures.firstWriter = String.valueOf(writer);
        failures.firstFailure = failure;
      }
      failures.count++;
    }

    /**
     * Logs the failures of each reason that was not reported within the interval.
     *
     * @return the number of reasons reported.
     */
    public synchronized int report() {
      long now = clockMs.getAsLong();
      int reported = 0;
      for (Map.Entry<String, Failures> entry : failuresByReason.entrySet()) {
        Failures failures = entry.getValue();
        if (!shouldReport(failures, now)) {
          continue;
        }
        String msg =
            "Failed to evict memory files {} times since the last report, reason: {}. "
                + "The first failure was evicting {}";
        if (NO_EVICT_FILE.equals(entry.getKey())) {
          logger.warn(
              msg, failures.count, entry.getKey(), failures.firstWriter, failures.firstFailure);
        } else {
          logger.error(
              msg, failures.count, entry.getKey(), failures.firstWriter, failures.firstFailure);
        }
        failures.reported = true;
        failures.lastReportTimeMs = now;
        failures.count = 0;
        failures.firstWriter = null;
        failures.firstFailure = null;
        reported++;
      }
      return reported;
    }

    private boolean shouldReport(Failures failures, long now) {
      if (failures.count == 0) {
        return false;
      }
      if (!failures.reported) {
        return true;
      }
      long timeSinceLastReportMs = now - failures.lastReportTimeMs;
      return timeSinceLastReportMs >= intervalMs;
    }
  }

  /**
   * Returns whether {@code t} is caused by an interruption, which may be wrapped, for example in an
   * IOException. If so, restores the interrupt status of the current thread, which was cleared when
   * the InterruptedException was thrown.
   */
  private static boolean isInterrupted(Throwable t) {
    if (ExceptionUtils.findInterruptedException(t) == null) {
      return false;
    }
    Thread.currentThread().interrupt();
    return true;
  }

  public boolean shouldEvict(boolean aggressiveMemoryFileEvictEnabled, double evictRatio) {
    return servingState != ServingState.NONE_PAUSED
        && (aggressiveMemoryFileEvictEnabled
            || (memoryFileStorageCounter.sum() >= evictRatio * memoryFileStorageThreshold));
  }

  public ServingState currentServingState() {
    long memoryUsage = getMemoryUsage();
    // pause replicate threshold always greater than pause push data threshold
    // so when trigger pause replicate, pause both push and replicate
    if (memoryUsage > pauseReplicateThreshold) {
      isPaused = true;
      return ServingState.PUSH_AND_REPLICATE_PAUSED;
    }
    // trigger pause only push
    if (memoryUsage > pausePushDataThreshold) {
      isPaused = true;
      return ServingState.PUSH_PAUSED;
    }
    // trigger resume
    if (memoryUsage / (double) (maxDirectMemory) < directMemoryResumeRatio) {
      isPaused = false;
      return ServingState.NONE_PAUSED;
    }
    // if isPaused and not trigger resume, then return pause push
    // wait for trigger resumeThreshold to resume state
    return isPaused ? ServingState.PUSH_PAUSED : ServingState.NONE_PAUSED;
  }

  @VisibleForTesting
  public void switchServingState() {
    ServingState lastState = servingState;
    servingState = currentServingState();

    if (servingState != lastState) {
      logger.info("Serving state transformed from {} to {}", lastState, servingState);
    }
    switch (servingState) {
      case PUSH_PAUSED:
        if (lastState == ServingState.PUSH_AND_REPLICATE_PAUSED) {
          resumeReplicate();
        }
        if (!tryResumeByPinnedMemory(servingState, lastState)) {
          pausePushDataCounter.increment();
          if (lastState == ServingState.PUSH_AND_REPLICATE_PAUSED) {
            appendPauseSpentTime(lastState);
          } else {
            if (servingState != lastState) {
              pausePushDataStartTime = System.currentTimeMillis();
              logger.info("Trigger action: PAUSE PUSH");
            }
            resumingByPinnedMemory = false;
            memoryPressureListeners.forEach(
                memoryPressureListener ->
                    memoryPressureListener.onPause(TransportModuleConstants.PUSH_MODULE));
            // trimCounter cannot be increased when channels resume by PinnedMemory, otherwise
            // PauseSpentTime will be increased unexpectedly
            trimCounter += 1;
            if (trimCounter >= forceAppendPauseSpentTimeThreshold) {
              logger.debug(
                  "Trigger action: TRIM for {} times, force to append pause spent time.",
                  trimCounter);
              appendPauseSpentTime(servingState);
            }
          }
        }
        logger.debug("Trigger action: TRIM");
        trimAllListeners();
        break;
      case PUSH_AND_REPLICATE_PAUSED:
        if (!tryResumeByPinnedMemory(servingState, lastState)) {
          pausePushDataAndReplicateCounter.increment();
          if (servingState != lastState) {
            pausePushDataAndReplicateStartTime = System.currentTimeMillis();
            logger.info("Trigger action: PAUSE PUSH and REPLICATE");
            if (lastState == ServingState.NONE_PAUSED) {
              pausePushDataStartTime = pausePushDataAndReplicateStartTime;
            }
          }
          resumingByPinnedMemory = false;
          memoryPressureListeners.forEach(
              memoryPressureListener ->
                  memoryPressureListener.onPause(TransportModuleConstants.PUSH_MODULE));
          memoryPressureListeners.forEach(
              memoryPressureListener ->
                  memoryPressureListener.onPause(TransportModuleConstants.REPLICATE_MODULE));
          trimCounter += 1;
          if (trimCounter >= forceAppendPauseSpentTimeThreshold) {
            logger.debug(
                "Trigger action: TRIM for {} times, force to append pause spent time.",
                trimCounter);
            appendPauseSpentTime(servingState);
          }
        }
        logger.debug("Trigger action: TRIM");
        trimAllListeners();
        break;
      case NONE_PAUSED:
        // resume from paused mode, append pause spent time
        resumingByPinnedMemory = false;
        if (lastState == ServingState.PUSH_AND_REPLICATE_PAUSED) {
          resumeReplicate();
          resumePush();
          appendPauseSpentTime(lastState);
        } else if (lastState == ServingState.PUSH_PAUSED) {
          resumePush();
          appendPauseSpentTime(lastState);
        }
    }
  }

  public void trimAllListeners() {
    if (trimInProcess.compareAndSet(false, true)) {
      actionService.submit(
          () -> {
            try {
              // In current code, StorageManager will add into this before ChannelsLimiter,
              // so all behaviors of StorageManger will execute before ChannelsLimiter.
              memoryPressureListeners.forEach(MemoryPressureListener::onTrim);
            } finally {
              // MemoryManager uses this flag to avoid parallel trigger trim action,
              // We should make sure set this value back, otherwise it won't trigger trim action
              // again.
              trimInProcess.set(false);
            }
          });
    }
  }

  public void reserveSortMemory(long fileLen) {
    sortMemoryCounter.addAndGet(fileLen);
  }

  public boolean sortMemoryReady() {
    return maxSortMemory == 0
        || (servingState != ServingState.PUSH_AND_REPLICATE_PAUSED
            && sortMemoryCounter.get() < maxSortMemory);
  }

  public void releaseSortMemory(long size) {
    sortMemoryCounter.updateAndGet(current -> Math.max(0, current - size));
  }

  public void incrementDiskBuffer(int size) {
    diskBufferCounter.addAndGet(size);
  }

  public void releaseDiskBuffer(int size) {
    diskBufferCounter.addAndGet(size * -1);
  }

  public long getNettyUsedDirectMemory() {
    long usedDirectMemory = PlatformDependent.usedDirectMemory();
    assert usedDirectMemory != -1;
    return usedDirectMemory;
  }

  public long getMemoryUsage() {
    return getNettyUsedDirectMemory() + sortMemoryCounter.get();
  }

  public long getPinnedMemory() {
    // Memory file data lives in unpooled buffers that pooled allocators don't count. Including it
    // here means the pinned resume check only fires while memory files hold less than
    // celeborn.worker.pinnedMemoryRatioToResume of direct memory; above that, resume relies on
    // memory file eviction lowering direct memory usage.
    return getNettyPinnedDirectMemory()
        + sortMemoryCounter.get()
        + memoryFileStorageAllocator.metric().usedDirectMemory();
  }

  public long getNettyPinnedDirectMemory() {
    return NettyUtils.getAllPooledByteBufAllocators().stream()
        .mapToLong(PooledByteBufAllocator::pinnedDirectMemory)
        .sum();
  }

  public AtomicLong getSortMemoryCounter() {
    return sortMemoryCounter;
  }

  public AtomicLong getDiskBufferCounter() {
    return diskBufferCounter;
  }

  public long getReadBufferCounter() {
    return readBufferCounter.get();
  }

  public long getPausePushDataCounter() {
    return pausePushDataCounter.sum();
  }

  public void requestReadBuffers(ReadBufferRequest request) {
    readBufferDispatcher.addBufferRequest(request);
  }

  public void recycleReadBuffer(ByteBuf readBuf) {
    readBufferDispatcher.recycle(readBuf);
  }

  protected void changeReadBufferCounter(int delta) {
    readBufferCounter.addAndGet(delta);
  }

  @VisibleForTesting
  public boolean readBufferAvailable(int requiredBytes) {
    return readBufferCounter.get() + requiredBytes < readBufferThreshold;
  }

  public long availableReadBuffer() {
    return Math.max(0, readBufferThreshold - readBufferCounter.get());
  }

  public double readBufferUsageRatio() {
    return readBufferCounter.get() / (double) readBufferThreshold;
  }

  public long getPausePushDataAndReplicateCounter() {
    return pausePushDataAndReplicateCounter.sum();
  }

  public long getAllocatedReadBuffers() {
    return readBufferDispatcher.getAllocatedReadBuffers();
  }

  public int dispatchRequestsLength() {
    return readBufferDispatcher.requestsLength();
  }

  public long getPausePushDataTime() {
    return pausePushDataTime;
  }

  public int getPushPausedStatus() {
    return currentServingState() == ServingState.PUSH_PAUSED ? 1 : 0;
  }

  public int getPushAndReplicatePausedStatus() {
    return currentServingState() == ServingState.PUSH_AND_REPLICATE_PAUSED ? 1 : 0;
  }

  public long getPausePushDataAndReplicateTime() {
    return pausePushDataAndReplicateTime;
  }

  private void appendPauseSpentTime(ServingState servingState) {
    long nextPauseStartTime = System.currentTimeMillis();
    pausePushDataTime += nextPauseStartTime - pausePushDataStartTime;
    pausePushDataStartTime = nextPauseStartTime;
    if (servingState == ServingState.PUSH_AND_REPLICATE_PAUSED) {
      pausePushDataAndReplicateTime += nextPauseStartTime - pausePushDataAndReplicateStartTime;
      pausePushDataAndReplicateStartTime = nextPauseStartTime;
    }
    // reset
    trimCounter = 0;
  }

  public void addReadBufferTargetChangeListener(ReadBufferTargetChangeListener listener) {
    synchronized (readBufferTargetChangeListeners) {
      readBufferTargetChangeListeners.add(listener);
    }
  }

  public void removeReadBufferTargetChangeListener(ReadBufferTargetChangeListener listener) {
    synchronized (readBufferTargetChangeListeners) {
      readBufferTargetChangeListeners.remove(listener);
    }
  }

  public void setCreditStreamManager(CreditStreamManager creditStreamManager) {
    this.creditStreamManager = creditStreamManager;
  }

  public double workerMemoryUsageRatio() {
    return getMemoryUsage() / (double) (maxDirectMemory);
  }

  public long getMemoryFileStorageCounter() {
    return memoryFileStorageCounter.sum();
  }

  public boolean memoryFileStorageAvailable() {
    return memoryFileStorageCounter.sum() < memoryFileStorageThreshold;
  }

  public void incrementMemoryFileStorage(int bytes) {
    memoryFileStorageCounter.add(bytes);
  }

  public void releaseMemoryFileStorage(int bytes) {
    memoryFileStorageCounter.add(-1 * bytes);
  }

  public void close() {
    checkService.shutdown();
    reportService.shutdown();
    readBufferTargetUpdateService.shutdown();
    memoryPressureListeners.clear();
    actionService.shutdown();
    readBufferTargetChangeListeners.clear();
    if (readBufferDispatcher != null) {
      readBufferDispatcher.close();
    }
  }

  public ByteBufAllocator getStorageByteBufAllocator() {
    return storageManager.storageBufferAllocator();
  }

  /** Allocator for the data of memory files, which is not counted by the pooled allocators. */
  public UnpooledByteBufAllocator getMemoryFileStorageAllocator() {
    return memoryFileStorageAllocator;
  }

  @VisibleForTesting
  public static synchronized void reset() {
    _INSTANCE = null;
  }

  private void resumeByPinnedMemory(ServingState servingState) {
    switch (servingState) {
      case PUSH_AND_REPLICATE_PAUSED:
        logger.info(
            "Serving State is PUSH_AND_REPLICATE_PAUSED, but resume by lower pinned memory {}",
            getNettyPinnedDirectMemory());
        resumeReplicate();
        resumePush();
        break;
      case PUSH_PAUSED:
        logger.info(
            "Serving State is PUSH_PAUSED, but resume by lower pinned memory {}",
            getNettyPinnedDirectMemory());
        resumePush();
        break;
      case NONE_PAUSED:
        // Nothing to resume.
        break;
    }
  }

  private boolean tryResumeByPinnedMemory(ServingState currentState, ServingState lastState) {
    if (pinnedMemoryCheckEnabled) {
      long currentTime = System.currentTimeMillis();
      if (currentTime - pinnedMemoryLastCheckTime >= pinnedMemoryCheckInterval) {
        if (getPinnedMemory() / (double) (maxDirectMemory) < pinnedMemoryResumeRatio) {
          pinnedMemoryLastCheckTime = currentTime;
          resumingByPinnedMemory = true;
          resumeByPinnedMemory(currentState);
          return true;
        }
      } else {
        if (resumingByPinnedMemory
            && lastState != ServingState.NONE_PAUSED
            && System.currentTimeMillis() - pinnedMemoryLastCheckTime
                < workerPinnedMemoryResumeKeepTime
            && getPinnedMemory() / (double) (maxDirectMemory) < pinnedMemoryResumeRatio) {
          // do nothing, keep resume for a while
          logger.info(
              "currentState: {}, keep resume for {}ms after last resumeByPinnedMemory",
              currentState,
              currentTime - pinnedMemoryLastCheckTime);
          return true;
        }
      }
    }
    return false;
  }

  private void resumePush() {
    logger.info("Trigger action: RESUME PUSH");
    memoryPressureListeners.forEach(
        memoryPressureListener ->
            memoryPressureListener.onResume(TransportModuleConstants.PUSH_MODULE));
  }

  private void resumeReplicate() {
    logger.info("Trigger action: RESUME REPLICATE");
    memoryPressureListeners.forEach(
        memoryPressureListener ->
            memoryPressureListener.onResume(TransportModuleConstants.REPLICATE_MODULE));
  }

  public interface MemoryPressureListener {
    void onPause(String moduleName);

    void onResume(String moduleName);

    void onTrim();
  }

  public interface ReadBufferTargetChangeListener {
    void onChange(long newMemoryTarget);
  }

  public enum ServingState {
    NONE_PAUSED,
    PUSH_AND_REPLICATE_PAUSED,
    PUSH_PAUSED
  }
}
