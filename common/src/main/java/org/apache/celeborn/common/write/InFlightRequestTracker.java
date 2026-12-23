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
import java.util.IntSummaryStatistics;
import java.util.List;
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
import com.google.common.math.IntMath;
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
    pushState.removeBatch(id, address);
    addPendingMergedRetry(null, bytes);
  }

  // Replace the parent before any I/O, without letting mapperEnd observe an empty tracker.
  public synchronized void finishMergedRevive(
      int bytes, int pending, int failed, Map<Pair<String, String>, DataBatches> ready) {
    waiting.remove(null, bytes);
    if (pending > 0) {
      addPendingMergedRetry(null, pending);
    }
    if (failed > 0) {
      addPendingMergedRetry(null, failed);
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
    // A late revive callback must not repopulate a cleaned tracker.
    if (!cleaned) {
      waiting.put(address, bytes);
    }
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

  private boolean hasCapacity(String address, int bytes, boolean retry) {
    long slots = maxInFlightReqsTotal - totalInflightReqs.sum();
    long space =
        maxInFlightBytesSizeEnabled ? maxInFlightBytesSizeTotal - totalInflightBytes.sum() : 0;
    boolean byCount = slots > 0 && workerCapacity(address) > 0;
    boolean byBytes =
        maxInFlightBytesSizeEnabled
            && space >= bytes
            && getBatchBytesSizeByAddressPair(address).sum() + bytes
                <= maxInFlightBytesSizePerWorker;
    if (retry || waiting.isEmpty()) {
      return byCount || byBytes;
    }
    if ((!byCount && !byBytes) || waiting.containsKey(address)) {
      return false;
    }
    if (!maxInFlightBytesSizeEnabled) {
      slots -= waiting.get(null).size();
      for (String worker : waiting.keySet()) {
        if (worker != null) {
          slots -= Math.min(waiting.get(worker).size(), Math.max(0, workerCapacity(worker)));
          if (slots <= 0) {
            return false;
          }
        }
      }
      return slots > 0;
    }
    return leavesRetryCapacity(slots, space, bytes, byCount, byBytes);
  }

  // A push consumes both budgets. Keep enough of each for runnable retries, independent
  // of dispatch order. A retry with only one admission path must keep that path.
  private boolean leavesRetryCapacity(
      long slots, long space, int bytes, boolean byCount, boolean byBytes) {
    long requests = 0;
    long reserved = 0;
    boolean needsSlots = false;
    boolean needsBytes = false;
    // Before regrouping, protect one parent RPC. An oversized parent needs a slot.
    // A smaller parent may revive on a worker whose slots are already taken.
    for (int size : waiting.get(null)) {
      requests++;
      reserved += size;
      if (size > Math.min(space, maxInFlightBytesSizePerWorker)) {
        needsSlots = true;
      } else {
        needsBytes = true;
      }
    }

    IntSummaryStatistics all = new IntSummaryStatistics();
    int largestByCount = 0;
    for (String worker : waiting.keySet()) {
      if (worker == null) {
        continue;
      }
      List<Integer> sizes = waiting.get(worker);
      long workerSlots = Math.max(0, Math.min(slots, workerCapacity(worker)));
      long available =
          Math.min(
              space, maxInFlightBytesSizePerWorker - getBatchBytesSizeByAddressPair(worker).sum());
      IntSummaryStatistics runnable = new IntSummaryStatistics();
      for (int size : sizes) {
        if (workerSlots > 0 || size <= available) {
          runnable.accept(size);
        }
      }
      if (runnable.getCount() == 0) {
        continue;
      }
      all.combine(runnable);
      if (workerSlots > 0) {
        largestByCount = Math.max(largestByCount, runnable.getMax());
      }
      long byteCount = maxRequestsForBytes(runnable, available);
      long slotBytes = maxBytesForRequests(runnable, workerSlots);
      long byteLimit = Math.min(available, maxBytesForRequests(runnable, byteCount));
      if (runnable.getSum() > available && slotBytes < byteLimit && byteCount > 1) {
        byteLimit = byteDemand(sizes, byteLimit, runnable);
      }
      requests += Math.min(runnable.getCount(), Math.max(workerSlots, byteCount));
      reserved += Math.max(slotBytes, byteLimit);
      needsSlots |= slotBytes > available;
      needsBytes |= byteCount > workerSlots;
    }

    boolean spareSlot = slots > requests;
    if (reserved > space && all.getCount() > 0 && !waiting.containsKey(null)) {
      if (requests > slots || largestByCount == 0) {
        // Workers competing for the same global budget cannot all send at once.
        long usableSlots = largestByCount == 0 ? 0 : slots;
        long count = Math.max(usableSlots, maxRequestsForBytes(all, space));
        reserved = Math.min(reserved, maxBytesForRequests(all, count));
      } else if (byCount && spareSlot && largestByCount > space - all.getMin()) {
        // This retry has a slot and cannot precede even the smallest byte-only retry.
        reserved = Math.min(reserved, all.getSum() - largestByCount);
      }
    }
    boolean spareBytes = reserved <= space - bytes;
    return (!needsSlots || spareSlot)
        && (!needsBytes || spareBytes)
        && ((byCount && spareSlot) || (byBytes && spareBytes));
  }

  // Order-independent upper bounds. Every admitted (or excluded) batch costs at least
  // the minimum size, and a slot can cover at most the maximum size.
  private static long maxRequestsForBytes(IntSummaryStatistics batches, long bytes) {
    long available = Math.max(0, bytes);
    long excess = batches.getSum() - available;
    if (excess <= 0) {
      return batches.getCount();
    }
    // Even excluding the largest batches first, this many must wait.
    long excluded = (excess + batches.getMax() - 1) / batches.getMax();
    return Math.min(batches.getCount() - excluded, available / Math.max(1, batches.getMin()));
  }

  private static long maxBytesForRequests(IntSummaryStatistics batches, long slots) {
    long excluded = Math.max(0, batches.getCount() - slots);
    return Math.min(batches.getSum() - excluded * batches.getMin(), slots * batches.getMax());
  }

  // A bit marks a possible remaining byte balance, measured in common batch units.
  // Only use one word, regardless of the configured byte limit.
  private static long byteDemand(
      List<Integer> sizes, long available, IntSummaryStatistics batches) {
    int unit = 0;
    long largest = batches.getMax();
    long compatible = 0;
    for (int size : sizes) {
      if (size <= available) {
        unit = IntMath.gcd(unit, size);
        if (size <= available - largest) {
          compatible += size;
        }
      }
    }
    if (unit == 0 || available / unit >= Long.SIZE) {
      // For finer-grained batches, bound what can accompany the largest batch
      // and what can fit without it. Both bounds are independent of order.
      return Math.min(available, Math.max(largest + compatible, batches.getSum() - largest));
    }
    long units = available / unit;
    long balances = 1L << units;
    for (int size : sizes) {
      if (size <= available) {
        balances |= balances >>> (size / unit);
      }
    }
    return (units - Long.numberOfTrailingZeros(balances)) * unit;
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
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitInflightTimeoutMs);
    String timeout;
    try {
      while (true) {
        long remaining;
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
          remaining = deadline - System.nanoTime();
          if (remaining <= 0) {
            // Snapshot the failed check before a retry can move from waiting to in-flight.
            timeout = timeoutMessage(hostAndPushPort, bytes);
            break;
          }
        }
        TimeUnit.NANOSECONDS.sleep(Math.min(TimeUnit.MILLISECONDS.toNanos(delta), remaining));
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      pushState.exception.compareAndSet(null, new CelebornIOException(e));
      throw pushState.exception.get();
    }

    logger.warn(timeout);
    if (pushState.exception.get() != null) {
      throw pushState.exception.get();
    }
    return true;
  }

  private String timeoutMessage(String address, int bytes) {
    String message =
        String.format(
            "Timed out after %d ms waiting to push %d B to %s. "
                + "In-flight requests %d/%d total, %d/%d on worker, %d pending merged retries.",
            waitInflightTimeoutMs,
            bytes,
            address,
            totalInflightReqs.sum(),
            maxInFlightReqsTotal,
            getBatchIdSetByAddressPair(address).size(),
            pushStrategy.getCurrentMaxReqsInFlight(address),
            waiting.size());
    if (maxInFlightBytesSizeEnabled) {
      message +=
          String.format(
              " In-flight bytes %d/%d total, %d/%d on worker.",
              totalInflightBytes.sum(),
              maxInFlightBytesSizeTotal,
              getBatchBytesSizeByAddressPair(address).sum(),
              maxInFlightBytesSizePerWorker);
    }
    return message;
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
        "Cleanup {} requests and {} batches in flight and {} pending merged retries.",
        totalInflightReqs.sum(),
        inflightBatchesPerAddress.values().stream().mapToInt(Set::size).sum(),
        waiting.size());
    cleaned = true;
    waiting.clear();
    inflightBatchesPerAddress.clear();
    pushStrategy.clear();
    if (maxInFlightBytesSizeEnabled) {
      logger.info("Cleanup {} bytes in flight.", totalInflightBytes.sum());
      inflightBytesSizePerAddress.clear();
      inflightBatchBytesSizes.clear();
    }
  }
}
