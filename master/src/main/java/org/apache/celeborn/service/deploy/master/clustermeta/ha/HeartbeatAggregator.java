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

package org.apache.celeborn.service.deploy.master.clustermeta.ha;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.client.MasterClient;
import org.apache.celeborn.common.exception.CelebornRuntimeException;
import org.apache.celeborn.common.util.ThreadUtils;
import org.apache.celeborn.service.deploy.master.clustermeta.ResourceProtos;
import org.apache.celeborn.service.deploy.master.clustermeta.ResourceProtos.ResourceRequest;
import org.apache.celeborn.service.deploy.master.clustermeta.ResourceProtos.Type;

public class HeartbeatAggregator {
  private static final Logger LOG = LoggerFactory.getLogger(HeartbeatAggregator.class);

  private final HARaftServer ratisServer;
  private final long batchIntervalMs;

  private final ReentrantLock pendingLock = new ReentrantLock();
  private final Map<String, ResourceProtos.WorkerHeartbeatRequest> workerHeartbeats =
      new HashMap<>();
  private final Map<String, ResourceProtos.AppHeartbeatRequest> appHeartbeats = new HashMap<>();

  // Serializes raft submissions so a lifecycle request is never applied before heartbeats
  // accepted earlier.
  private final ReentrantLock submissionLock = new ReentrantLock();

  private final ScheduledExecutorService flushExecutor;

  public HeartbeatAggregator(HARaftServer ratisServer, CelebornConf conf) {
    this.ratisServer = ratisServer;
    this.batchIntervalMs = conf.masterHaHeartbeatBatchIntervalMs();
    this.flushExecutor =
        ThreadUtils.newDaemonSingleThreadScheduledExecutor("master-heartbeat-aggregator");
    this.flushExecutor.scheduleWithFixedDelay(
        this::flushSafely, batchIntervalMs, batchIntervalMs, TimeUnit.MILLISECONDS);
    LOG.info("HeartbeatAggregator started, flush interval {} ms.", batchIntervalMs);
  }

  public void offerWorkerHeartbeat(ResourceProtos.WorkerHeartbeatRequest heartbeat) {
    pendingLock.lock();
    try {
      workerHeartbeats.put(
          workerKey(
              heartbeat.getHost(),
              heartbeat.getRpcPort(),
              heartbeat.getPushPort(),
              heartbeat.getFetchPort(),
              heartbeat.getReplicatePort()),
          heartbeat);
    } finally {
      pendingLock.unlock();
    }
  }

  public void offerAppHeartbeat(ResourceProtos.AppHeartbeatRequest heartbeat) {
    pendingLock.lock();
    try {
      appHeartbeats.merge(heartbeat.getAppId(), heartbeat, HeartbeatAggregator::mergeAppHeartbeat);
    } finally {
      pendingLock.unlock();
    }
  }

  private static ResourceProtos.AppHeartbeatRequest mergeAppHeartbeat(
      ResourceProtos.AppHeartbeatRequest pending, ResourceProtos.AppHeartbeatRequest latest) {
    return latest
        .toBuilder()
        .setTotalWritten(pending.getTotalWritten() + latest.getTotalWritten())
        .setFileCount(pending.getFileCount() + latest.getFileCount())
        .setShuffleCount(pending.getShuffleCount() + latest.getShuffleCount())
        .setApplicationCount(pending.getApplicationCount() + latest.getApplicationCount())
        .putAllShuffleFallbackCounts(
            mergeCounts(
                pending.getShuffleFallbackCountsMap(), latest.getShuffleFallbackCountsMap()))
        .putAllApplicationFallbackCounts(
            mergeCounts(
                pending.getApplicationFallbackCountsMap(),
                latest.getApplicationFallbackCountsMap()))
        .putAllClientCounters(
            mergeCumulativeMax(pending.getClientCountersMap(), latest.getClientCountersMap()))
        .build();
  }

  private static Map<String, Long> mergeCounts(Map<String, Long> a, Map<String, Long> b) {
    if (a.isEmpty()) {
      return b;
    }
    if (b.isEmpty()) {
      return a;
    }
    Map<String, Long> merged = new HashMap<>(a);
    b.forEach((key, value) -> merged.merge(key, value, Long::sum));
    return merged;
  }

  private static Map<String, Long> mergeCumulativeMax(Map<String, Long> a, Map<String, Long> b) {
    if (a.isEmpty()) {
      return b;
    }
    if (b.isEmpty()) {
      return a;
    }
    Map<String, Long> merged = new HashMap<>(a);
    b.forEach((key, value) -> merged.merge(key, value, Math::max));
    return merged;
  }

  static String workerKey(
      String host, int rpcPort, int pushPort, int fetchPort, int replicatePort) {
    return host + ":" + rpcPort + ":" + pushPort + ":" + fetchPort + ":" + replicatePort;
  }

  public void stop() {
    flushSafely();
    flushExecutor.shutdownNow();
  }

  private void flushSafely() {
    try {
      flush();
    } catch (Throwable t) {
      // Dropped batches self-heal next interval.
      LOG.error("Failed to flush aggregated heartbeats, dropping this batch.", t);
    }
  }

  private void flush() {
    submissionLock.lock();
    try {
      List<ResourceProtos.WorkerHeartbeatRequest> drainedWorkers;
      List<ResourceProtos.AppHeartbeatRequest> drainedApps;
      pendingLock.lock();
      try {
        if (workerHeartbeats.isEmpty() && appHeartbeats.isEmpty()) {
          return;
        }
        drainedWorkers = new ArrayList<>(workerHeartbeats.values());
        workerHeartbeats.clear();
        drainedApps = new ArrayList<>(appHeartbeats.values());
        appHeartbeats.clear();
      } finally {
        pendingLock.unlock();
      }
      submitBatch(drainedWorkers, drainedApps, ratisServer.getSubmitTimeoutMs());
    } finally {
      submissionLock.unlock();
    }
  }

  /** AppLost etc.: flush the app's pending heartbeat before submitting. */
  public void submitAppLifecycle(String appId, ResourceRequest lifecycleRequest) {
    submitWithOrdering(Collections.singletonList(appId), Collections.emptyList(), lifecycleRequest);
  }

  /** WorkerLost/RegisterWorker etc.: flush the worker's pending heartbeat before submitting. */
  public void submitWorkerLifecycle(String workerKey, ResourceRequest lifecycleRequest) {
    submitWithOrdering(
        Collections.emptyList(), Collections.singletonList(workerKey), lifecycleRequest);
  }

  // Flushes pending heartbeats of the affected apps/workers first, then submits the lifecycle
  // request, all under submissionLock so earlier accepted heartbeats apply first. The lock wait and
  // both submissions share one submit timeout, so callers queued behind a stalled submission fail
  // before their client gives up.
  private void submitWithOrdering(
      Collection<String> appIds, Collection<String> workerKeys, ResourceRequest lifecycleRequest) {
    final long timeoutMs = ratisServer.getSubmitTimeoutMs();
    final long startNs = System.nanoTime();
    lockForSubmission(timeoutMs);
    try {
      List<ResourceProtos.WorkerHeartbeatRequest> drainedWorkers = new ArrayList<>();
      List<ResourceProtos.AppHeartbeatRequest> drainedApps = new ArrayList<>();
      pendingLock.lock();
      try {
        for (String appId : appIds) {
          ResourceProtos.AppHeartbeatRequest heartbeat = appHeartbeats.remove(appId);
          if (heartbeat != null) {
            drainedApps.add(heartbeat);
          }
        }
        for (String workerKey : workerKeys) {
          ResourceProtos.WorkerHeartbeatRequest heartbeat = workerHeartbeats.remove(workerKey);
          if (heartbeat != null) {
            drainedWorkers.add(heartbeat);
          }
        }
      } finally {
        pendingLock.unlock();
      }
      if (!drainedWorkers.isEmpty() || !drainedApps.isEmpty()) {
        submitBatch(drainedWorkers, drainedApps, remainingMs(timeoutMs, startNs));
      }
      ratisServer.submitRequest(lifecycleRequest, remainingMs(timeoutMs, startNs));
    } finally {
      submissionLock.unlock();
    }
  }

  private void lockForSubmission(long timeoutMs) {
    if (timeoutMs <= 0) {
      submissionLock.lock();
      return;
    }
    try {
      if (!submissionLock.tryLock(timeoutMs, TimeUnit.MILLISECONDS)) {
        throw submissionTimeout(timeoutMs);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new CelebornRuntimeException(e.getMessage(), e);
    }
  }

  /** Returns what is left of timeoutMs, or 0 if there is no timeout. */
  private static long remainingMs(long timeoutMs, long startNs) {
    if (timeoutMs <= 0) {
      return 0L;
    }
    long remainingMs = timeoutMs - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
    if (remainingMs <= 0) {
      throw submissionTimeout(timeoutMs);
    }
    return remainingMs;
  }

  private static CelebornRuntimeException submissionTimeout(long timeoutMs) {
    String message = "Timed out after " + timeoutMs + " ms waiting for earlier Raft submissions";
    return new CelebornRuntimeException(message, new TimeoutException(message));
  }

  // Caller must hold submissionLock.
  private void submitBatch(
      List<ResourceProtos.WorkerHeartbeatRequest> drainedWorkers,
      List<ResourceProtos.AppHeartbeatRequest> drainedApps,
      long timeoutMs) {
    if (!ratisServer.isLeader()) {
      return;
    }

    ResourceRequest batchRequest =
        ResourceRequest.newBuilder()
            .setCmdType(Type.BatchHeartbeat)
            .setRequestId(MasterClient.genRequestId())
            .setBatchHeartbeatRequest(
                ResourceProtos.BatchHeartbeatRequest.newBuilder()
                    .addAllWorkerHeartbeats(drainedWorkers)
                    .addAllAppHeartbeats(drainedApps)
                    .build())
            .build();
    long startNs = System.nanoTime();
    ratisServer.submitRequest(batchRequest, timeoutMs);
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
    if (elapsedMs > batchIntervalMs) {
      LOG.warn(
          "Submitting aggregated heartbeats ({} worker, {} app) took {} ms; raft commits are "
              + "slower than the flush interval {} ms.",
          drainedWorkers.size(),
          drainedApps.size(),
          elapsedMs,
          batchIntervalMs);
    }
    if (LOG.isDebugEnabled()) {
      LOG.debug(
          "Flushed aggregated heartbeats, {} worker heartbeats, {} app heartbeats.",
          drainedWorkers.size(),
          drainedApps.size());
    }
  }
}
