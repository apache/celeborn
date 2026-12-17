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

package org.apache.celeborn.common.write;

import java.io.IOException;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import com.google.common.collect.ArrayListMultimap;
import org.apache.commons.lang3.tuple.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.exception.CelebornIOException;
import org.apache.celeborn.common.util.JavaUtils;

/*
 * This class is for track in flight request and limit request.
 * */
public class InFlightRequestTracker {
  private static final Logger logger = LoggerFactory.getLogger(InFlightRequestTracker.class);

  private final long waitInflightTimeoutMs;
  private final long delta;
  private final PushState pushState;
  private final PushStrategy pushStrategy;

  private final AtomicInteger batchId = new AtomicInteger();
  private final ConcurrentHashMap<String, Set<Integer>> inflightBatchesPerAddress =
      JavaUtils.newConcurrentHashMap();
  private ConcurrentHashMap<String, LongAdder> inflightBytesSizePerAddress = null;
  private ConcurrentHashMap<Integer, Integer> inflightBatchBytesSizes = null;

  private final int maxInFlightReqsTotal;
  private final boolean maxInFlightBytesSizeEnabled;
  private Long maxInFlightBytesSizeTotal = null;
  private Long maxInFlightBytesSizePerWorker = null;
  private final LongAdder totalInflightReqs = new LongAdder();
  private LongAdder totalInflightBytes = null;

  // A null destination denotes an unresolved revive that still holds its global reservation.
  private final ArrayListMultimap<String, Integer> waiting = ArrayListMultimap.create();

  private volatile boolean cleaned = false;

  public InFlightRequestTracker(CelebornConf conf, PushState pushState) {
    this.waitInflightTimeoutMs = conf.clientPushLimitInFlightTimeoutMs();
    this.delta = conf.clientPushLimitInFlightSleepDeltaMs();
    this.pushState = pushState;
    this.pushStrategy = PushStrategy.getStrategy(conf);
    this.maxInFlightReqsTotal = conf.clientPushMaxReqsInFlightTotal();
    this.maxInFlightBytesSizeEnabled = conf.clientPushMaxBytesSizeInFlightEnabled();
    if (this.maxInFlightBytesSizeEnabled) {
      this.inflightBytesSizePerAddress = JavaUtils.newConcurrentHashMap();
      this.inflightBatchBytesSizes = JavaUtils.newConcurrentHashMap();
      this.maxInFlightBytesSizeTotal = conf.clientPushMaxBytesSizeInFlightTotal();
      this.maxInFlightBytesSizePerWorker = conf.clientPushMaxBytesSizeInFlightPerWorker();
      this.totalInflightBytes = new LongAdder();
    }
  }

  public synchronized void addBatch(int batchId, int batchBytesSize, String hostAndPushPort) {
    Set<Integer> batchIdSetPerPair =
        inflightBatchesPerAddress.computeIfAbsent(
            hostAndPushPort, id -> ConcurrentHashMap.newKeySet());
    batchIdSetPerPair.add(batchId);
    totalInflightReqs.increment();
    if (maxInFlightBytesSizeEnabled) {
      LongAdder bytesSizePerPair =
          inflightBytesSizePerAddress.computeIfAbsent(hostAndPushPort, id -> new LongAdder());
      bytesSizePerPair.add(batchBytesSize);
      inflightBatchBytesSizes.put(batchId, batchBytesSize);
      totalInflightBytes.add(batchBytesSize);
    }
  }

  public synchronized void removeBatch(int batchId, String hostAndPushPort) {
    Set<Integer> batchIdSet = inflightBatchesPerAddress.get(hostAndPushPort);
    if (batchIdSet != null) {
      batchIdSet.remove(batchId);
    } else {
      logger.info("Batches of {} in flight is null.", hostAndPushPort);
    }
    totalInflightReqs.decrement();
    if (maxInFlightBytesSizeEnabled) {
      int inflightBatchBytesSize =
          -Optional.ofNullable(inflightBatchBytesSizes.remove(batchId)).orElse(0);
      LongAdder inflightBytesSize = inflightBytesSizePerAddress.get(hostAndPushPort);
      if (inflightBytesSize != null) {
        inflightBytesSize.add(inflightBatchBytesSize);
      }
      totalInflightBytes.add(inflightBatchBytesSize);
    }
  }

  public synchronized void beginMergedRevive(int id, String address, int bytes) {
    removeBatch(id, address);
    waiting.put(null, bytes);
  }

  // Replace the parent before any I/O, without letting mapperEnd observe an empty tracker.
  public synchronized void finishMergedRevive(
      int bytes, int pending, int failed, Map<Pair<String, String>, DataBatches> ready) {
    waiting.remove(null, bytes);
    if (pending > 0) {
      waiting.put(null, pending);
    }
    if (failed > 0) {
      waiting.put(null, failed);
    }
    ready.forEach((pair, group) -> addPendingMergedRetry(pair.getLeft(), group.getTotalSize()));
  }

  public synchronized void regroupMergedRetries(
      Map<Pair<String, String>, DataBatches> previous,
      Map<Pair<String, String>, DataBatches> updated) {
    previous.forEach((pair, group) -> waiting.remove(pair.getLeft(), group.getTotalSize()));
    updated.forEach((pair, group) -> addPendingMergedRetry(pair.getLeft(), group.getTotalSize()));
  }

  public synchronized void addPendingMergedRetry(String address, int bytes) {
    waiting.put(address, bytes);
  }

  public synchronized Integer tryReserveMergedRetry(String address, int bytes) {
    if (cleaned
        || pushState.exception.get() != null
        || !waiting.containsEntry(address, bytes)
        || !hasCapacity(address, bytes, true)) {
      return null;
    }
    int id = nextBatchId();
    addBatch(id, bytes, address);
    waiting.remove(address, bytes);
    return id;
  }

  private synchronized int pendingMergedRetries() {
    return waiting.size();
  }

  private synchronized boolean hasPendingPushes() {
    return !waiting.isEmpty() || totalInflightReqs.sum() != 0;
  }

  // Only reserve headroom a waiting retry can use. A saturated worker must not block another
  // worker via either the request budget or the optional byte budget.
  private boolean hasCapacity(String address, int bytes, boolean retry) {
    long slots = maxInFlightReqsTotal - totalInflightReqs.sum();
    long space =
        maxInFlightBytesSizeEnabled ? maxInFlightBytesSizeTotal - totalInflightBytes.sum() : 0;
    if (!retry && !waiting.isEmpty()) {
      if (waiting.containsKey(address)) {
        return false;
      }
      slots -= waiting.get(null).size();
      if (maxInFlightBytesSizeEnabled) {
        for (int size : waiting.get(null)) {
          space -= size;
        }
      }
      for (String worker : waiting.keySet()) {
        if (slots <= 0 && (!maxInFlightBytesSizeEnabled || space < bytes)) {
          return false;
        }
        if (worker == null) {
          continue;
        }
        slots -= Math.min(waiting.get(worker).size(), Math.max(0, workerCapacity(worker)));
        if (maxInFlightBytesSizeEnabled && space >= bytes) {
          long available =
              maxInFlightBytesSizePerWorker - getBatchBytesSizeByAddressPair(worker).sum();
          for (int size : waiting.get(worker)) {
            if (size <= available && size <= space) {
              available -= size;
              space -= size;
            }
          }
        }
      }
    }
    return (slots > 0 && workerCapacity(address) > 0)
        || (maxInFlightBytesSizeEnabled
            && space >= bytes
            && getBatchBytesSizeByAddressPair(address).sum() + bytes
                <= maxInFlightBytesSizePerWorker);
  }

  public void onSuccess(String hostAndPushPort) {
    pushStrategy.onSuccess(hostAndPushPort);
  }

  public void onCongestControl(String hostAndPushPort) {
    pushStrategy.onCongestControl(hostAndPushPort);
  }

  public Set<Integer> getBatchIdSetByAddressPair(String hostAndPort) {
    return inflightBatchesPerAddress.computeIfAbsent(
        hostAndPort, pair -> ConcurrentHashMap.newKeySet());
  }

  public LongAdder getBatchBytesSizeByAddressPair(String hostAndPort) {
    return maxInFlightBytesSizeEnabled
        ? inflightBytesSizePerAddress.computeIfAbsent(hostAndPort, id -> new LongAdder())
        : new LongAdder();
  }

  public boolean limitMaxInFlight(String hostAndPushPort) throws IOException {
    return limitMaxInFlight(hostAndPushPort, null, 0, () -> false);
  }

  public boolean reserveBatch(int id, int bytes, String address) throws IOException {
    return reserveBatch(id, bytes, address, () -> false);
  }

  // A cancelled or timed-out reservation leaves the batch unregistered.
  public boolean reserveBatch(int id, int bytes, String address, BooleanSupplier cancelled)
      throws IOException {
    return !limitMaxInFlight(address, id, bytes, cancelled);
  }

  private boolean limitMaxInFlight(
      String hostAndPushPort, Integer id, int bytes, BooleanSupplier cancelled) throws IOException {
    if (pushState.exception.get() != null) {
      throw pushState.exception.get();
    }

    pushStrategy.limitPushSpeed(pushState, hostAndPushPort);
    int currentMaxReqsInFlight = pushStrategy.getCurrentMaxReqsInFlight(hostAndPushPort);

    Set<Integer> batchIdSet = getBatchIdSetByAddressPair(hostAndPushPort);
    LongAdder batchBytesSize = getBatchBytesSizeByAddressPair(hostAndPushPort);
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitInflightTimeoutMs);
    try {
      do {
        synchronized (this) {
          if (cancelled.getAsBoolean()) {
            return true;
          }
          if (cleaned) {
            if (id != null) {
              throw new CelebornIOException("Push state already cleaned for " + hostAndPushPort);
            }
            return false;
          }
          if (pushState.exception.get() != null) {
            throw pushState.exception.get();
          }
          if (hasCapacity(hostAndPushPort, bytes, false)) {
            if (id != null) {
              addBatch(id, bytes, hostAndPushPort);
            }
            return false;
          }
        }
        TimeUnit.NANOSECONDS.sleep(
            Math.min(TimeUnit.MILLISECONDS.toNanos(delta), deadline - System.nanoTime()));
      } while (System.nanoTime() - deadline < 0);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      pushState.exception.compareAndSet(null, new CelebornIOException(e));
    }

    if (pushState.exception.get() == null) {
      if (totalInflightReqs.sum() >= maxInFlightReqsTotal
          || batchIdSet.size() >= currentMaxReqsInFlight) {
        logger.warn(
            "After waiting for {} ms, "
                + "there are still {} requests in flight (limit: {}): "
                + "{} batches for hostAndPushPort {}, "
                + "which leaves insufficient capacity under the current limit {}.",
            waitInflightTimeoutMs,
            totalInflightReqs.sum(),
            maxInFlightReqsTotal,
            batchIdSet.size(),
            hostAndPushPort,
            currentMaxReqsInFlight);
      }
      if (maxInFlightBytesSizeEnabled
          && (totalInflightBytes.sum() + bytes > maxInFlightBytesSizeTotal
              || batchBytesSize.sum() + bytes > maxInFlightBytesSizePerWorker)) {
        logger.warn(
            "After waiting for {} ms, "
                + "there are still {} bytes in flight (limit: {}): "
                + "{} bytes for hostAndPushPort {}, "
                + "which leaves insufficient capacity under the current limit {}.",
            waitInflightTimeoutMs,
            totalInflightBytes.sum(),
            maxInFlightBytesSizeTotal,
            batchBytesSize.sum(),
            hostAndPushPort,
            maxInFlightBytesSizePerWorker);
      }
    }

    if (pushState.exception.get() != null) {
      throw pushState.exception.get();
    }

    return true;
  }

  public boolean limitZeroInFlight() throws IOException {
    if (pushState.exception.get() != null) {
      throw pushState.exception.get();
    }
    long times = waitInflightTimeoutMs / delta;

    try {
      while (times > 0) {
        if (cleaned) {
          // MapEnd cleans up push state, which does not exceed the zero requests in flight limit.
          return false;
        } else {
          if (!hasPendingPushes()) {
            break;
          }
          if (pushState.exception.get() != null) {
            throw pushState.exception.get();
          }
          Thread.sleep(delta);
          times--;
        }
      }
    } catch (InterruptedException e) {
      pushState.exception.set(new CelebornIOException(e));
    }

    if (times <= 0) {
      logger.error(
          "After waiting for {} ms, "
              + "there are still {} requests in flight and {} pending merged retries: {}, "
              + "which exceeds the current limit 0.",
          waitInflightTimeoutMs,
          totalInflightReqs.sum(),
          pendingMergedRetries(),
          inflightBatchesPerAddress.entrySet().stream()
              .filter(c -> !c.getValue().isEmpty())
              .map(c -> c.getValue().size() + " batches for hostAndPushPort " + c.getKey())
              .collect(Collectors.joining(", ", "[", "]")));
    }

    if (pushState.exception.get() != null) {
      throw pushState.exception.get();
    }

    return times <= 0;
  }

  public synchronized int remainingAllowPushes(String hostAndPushPort) {
    return waiting.containsKey(hostAndPushPort) ? 0 : workerCapacity(hostAndPushPort);
  }

  private int workerCapacity(String hostAndPushPort) {
    return pushStrategy.getCurrentMaxReqsInFlight(hostAndPushPort)
        - getBatchIdSetByAddressPair(hostAndPushPort).size();
  }

  protected int nextBatchId() {
    return batchId.incrementAndGet();
  }

  public synchronized void cleanup() {
    logger.info(
        "Cleanup {} requests and {} batches in flight.",
        totalInflightReqs.sum(),
        inflightBatchesPerAddress.values().stream().mapToInt(Set::size).sum());
    cleaned = true;
    inflightBatchesPerAddress.clear();
    pushStrategy.clear();
    if (maxInFlightBytesSizeEnabled) {
      logger.info("Cleanup {} bytes in flight.", totalInflightBytes.sum());
      inflightBytesSizePerAddress.clear();
      inflightBatchBytesSizes.clear();
    }
  }
}
