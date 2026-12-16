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
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Collectors;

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

  // A merged RPC can revive into several independently admitted requests.
  private final Map<String, Integer> waitingMergedRetries = new HashMap<>();
  private volatile int pendingMergedRetries;
  private int pendingRevives;
  private long pendingMergedBytes;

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

  // All pending groups count for mapperEnd. A null address denotes an unresolved revive.
  public synchronized void addPendingMergedRetry(String address, int bytes) {
    pendingMergedRetries++;
    pendingMergedBytes += bytes;
    if (address == null) {
      pendingRevives++;
    } else {
      waitingMergedRetries.merge(address, 1, Integer::sum);
    }
  }

  public synchronized void removePendingMergedRetry(String address, int bytes) {
    pendingMergedRetries--;
    pendingMergedBytes -= bytes;
    if (address == null) {
      pendingRevives--;
    } else {
      waitingMergedRetries.compute(address, (key, count) -> count == 1 ? null : count - 1);
    }
  }

  // Return the reserved group id, or null if this group still has to wait.
  public synchronized Integer tryReserveMergedRetry(String address, int bytes) {
    if (cleaned
        || pushState.exception.get() != null
        || !waitingMergedRetries.containsKey(address)) {
      return null;
    }
    if (!hasCapacity(address, bytes, true)) {
      return null;
    }
    int id = nextBatchId();
    addBatch(id, bytes, address);
    removePendingMergedRetry(address, bytes);
    return id;
  }

  private synchronized boolean hasPendingPushes() {
    return pendingMergedRetries > 0 || totalInflightReqs.sum() != 0;
  }

  // Called under the tracker lock. Only the headroom at a retry's worker can be used
  // by its waiting groups. An unresolved revive still holds its original global slot.
  private boolean hasCapacity(String address, int bytes, boolean retry) {
    long requests = totalInflightReqs.sum();
    if (!retry) {
      if (waitingMergedRetries.containsKey(address)) {
        return false;
      }
      requests += pendingRevives;
      for (Map.Entry<String, Integer> waiting : waitingMergedRetries.entrySet()) {
        requests += Math.min(waiting.getValue(), Math.max(0, workerCapacity(waiting.getKey())));
        if (requests >= maxInFlightReqsTotal) {
          break;
        }
      }
    }
    // Either the request budget or the byte budget can admit the complete payload.
    return (requests < maxInFlightReqsTotal && workerCapacity(address) > 0)
        || (maxInFlightBytesSizeEnabled
            && totalInflightBytes.sum() + (retry ? 0 : pendingMergedBytes) + bytes
                <= maxInFlightBytesSizeTotal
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
    return !awaitCapacity(hostAndPushPort, null, 0);
  }

  public boolean reserveBatch(int batchId, int bytes, String address) throws IOException {
    return awaitCapacity(address, batchId, bytes);
  }

  // A null batch id is a capacity probe for callers that manage their own registration.
  private boolean awaitCapacity(String address, Integer id, int bytes) throws IOException {
    if (pushState.exception.get() != null) {
      throw pushState.exception.get();
    }
    pushStrategy.limitPushSpeed(pushState, address);
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitInflightTimeoutMs);
    do {
      synchronized (this) {
        if (pushState.exception.get() != null) {
          throw pushState.exception.get();
        }
        if (cleaned) {
          if (id == null) {
            return true;
          }
          throw new CelebornIOException("Push state already cleaned for " + address);
        }
        if (hasCapacity(address, bytes, false)) {
          if (id != null) {
            addBatch(id, bytes, address);
          }
          return true;
        }
      }
      try {
        TimeUnit.NANOSECONDS.sleep(
            Math.min(TimeUnit.MILLISECONDS.toNanos(delta), deadline - System.nanoTime()));
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        pushState.exception.compareAndSet(null, new CelebornIOException(e));
        throw pushState.exception.get();
      }
    } while (System.nanoTime() - deadline < 0);
    if (pushState.exception.get() != null) {
      throw pushState.exception.get();
    }
    logger.warn(
        "After waiting for {} ms to push {} bytes to {}, {} requests are in flight (limit: {}), "
            + "{} at this worker (limit: {}), and {} merged retries are pending.",
        waitInflightTimeoutMs,
        bytes,
        address,
        totalInflightReqs.sum(),
        maxInFlightReqsTotal,
        getBatchIdSetByAddressPair(address).size(),
        pushStrategy.getCurrentMaxReqsInFlight(address),
        pendingMergedRetries);
    if (maxInFlightBytesSizeEnabled) {
      logger.warn(
          "In-flight bytes: {} total (limit: {}), {} at {} (limit: {}).",
          totalInflightBytes.sum(),
          maxInFlightBytesSizeTotal,
          getBatchBytesSizeByAddressPair(address).sum(),
          address,
          maxInFlightBytesSizePerWorker);
    }
    return false;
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
          pendingMergedRetries,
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
    return waitingMergedRetries.containsKey(hostAndPushPort) ? 0 : workerCapacity(hostAndPushPort);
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
