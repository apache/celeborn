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

  // Register successors before releasing their predecessor so mapperEnd cannot observe
  // an empty tracker. Only retries with a known destination take priority at that worker.
  public synchronized void addPendingMergedRetry(String address, int bytes) {
    pendingMergedRetries++;
    pendingMergedBytes += bytes;
    if (address != null) {
      waitingMergedRetries.merge(address, 1, Integer::sum);
    }
  }

  public synchronized void removePendingMergedRetry(String address, int bytes) {
    pendingMergedRetries--;
    pendingMergedBytes -= bytes;
    if (address != null) {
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
    boolean requestCapacity =
        totalInflightReqs.sum() < maxInFlightReqsTotal && remainingAllowPushes(address) > 0;
    boolean byteCapacity =
        maxInFlightBytesSizeEnabled
            && totalInflightBytes.sum() + bytes <= maxInFlightBytesSizeTotal
            && getBatchBytesSizeByAddressPair(address).sum() + bytes
                <= maxInFlightBytesSizePerWorker;
    if (!requestCapacity && !byteCapacity) {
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

  private synchronized boolean hasCapacityForNewPush(
      String address, int workerLimit, Set<Integer> batchIdSet, LongAdder batchBytesSize) {
    // Give ready retries first use of a released slot. Preserve the normal push thresholds
    // when there are no retries pending.
    if (waitingMergedRetries.containsKey(address)) {
      return false;
    }
    long requests = totalInflightReqs.sum() + pendingMergedRetries;
    boolean requestCapacity =
        pendingMergedRetries == 0
            ? requests <= maxInFlightReqsTotal
            : requests < maxInFlightReqsTotal;
    return (requestCapacity && batchIdSet.size() <= workerLimit)
        || (maxInFlightBytesSizeEnabled
            && totalInflightBytes.sum() + pendingMergedBytes <= maxInFlightBytesSizeTotal
            && batchBytesSize.sum() <= maxInFlightBytesSizePerWorker);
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
    if (pushState.exception.get() != null) {
      throw pushState.exception.get();
    }

    pushStrategy.limitPushSpeed(pushState, hostAndPushPort);
    int currentMaxReqsInFlight = pushStrategy.getCurrentMaxReqsInFlight(hostAndPushPort);

    Set<Integer> batchIdSet = getBatchIdSetByAddressPair(hostAndPushPort);
    LongAdder batchBytesSize = getBatchBytesSizeByAddressPair(hostAndPushPort);
    long times = waitInflightTimeoutMs / delta;
    try {
      while (times > 0) {
        if (cleaned) {
          // MapEnd cleans up push state, which does not exceed the max requests in flight limit.
          return false;
        } else {
          if (hasCapacityForNewPush(
              hostAndPushPort, currentMaxReqsInFlight, batchIdSet, batchBytesSize)) {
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
      if (totalInflightReqs.sum() > maxInFlightReqsTotal
          || batchIdSet.size() > currentMaxReqsInFlight) {
        logger.warn(
            "After waiting for {} ms, "
                + "there are still {} requests in flight (limit: {}): "
                + "{} batches for hostAndPushPort {}, "
                + "which exceeds the current limit {}.",
            waitInflightTimeoutMs,
            totalInflightReqs.sum(),
            maxInFlightReqsTotal,
            batchIdSet.size(),
            hostAndPushPort,
            currentMaxReqsInFlight);
      }
      if (maxInFlightBytesSizeEnabled
          && (totalInflightBytes.sum() > maxInFlightBytesSizeTotal
              || batchBytesSize.sum() > maxInFlightBytesSizePerWorker)) {
        logger.warn(
            "After waiting for {} ms, "
                + "there are still {} bytes in flight (limit: {}): "
                + "{} bytes for hostAndPushPort {}, "
                + "which exceeds the current limit {}.",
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

    return times <= 0;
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

  public int remainingAllowPushes(String hostAndPushPort) {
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
