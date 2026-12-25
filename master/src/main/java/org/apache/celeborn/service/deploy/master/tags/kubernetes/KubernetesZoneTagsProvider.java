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

package org.apache.celeborn.service.deploy.master.tags.kubernetes;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import com.codahale.metrics.Gauge;
import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.meta.WorkerInfo;
import org.apache.celeborn.common.metrics.source.AbstractSource;
import org.apache.celeborn.common.util.ThreadUtils;
import org.apache.celeborn.service.deploy.master.tags.WorkerTagsProvider;

/**
 * Tags every registered worker with the zone of the Kubernetes node its pod runs on, read from the
 * node label {@code celeborn.master.tags.kubernetes.zoneLabel}. The master's service account needs
 * {@code list} on pods in the worker namespace and {@code get} on nodes.
 *
 * <p>Any failure keeps the previous tags: a stale tag set is safer than a wrong or empty one.
 */
public class KubernetesZoneTagsProvider implements WorkerTagsProvider {
  private static final Logger LOG = LoggerFactory.getLogger(KubernetesZoneTagsProvider.class);

  static final String TAGGED_WORKER_COUNT = "KubernetesZoneTaggedWorkerCount";
  static final String UNRESOLVED_WORKER_COUNT = "KubernetesZoneUnresolvedWorkerCount";
  static final String LAST_REFRESH_TIME = "KubernetesZoneTagsLastRefreshTime";
  static final String REFRESH_FAILURE_COUNT = "KubernetesZoneTagsRefreshFailureCount";

  private KubernetesApi kubernetes;
  private Supplier<Collection<WorkerInfo>> registeredWorkers;
  private AbstractSource source;
  private String workerLabelSelector;
  private String tagPrefix;
  private ScheduledExecutorService scheduler;

  /** Zones by node name. A node's zone never changes, so only unseen nodes are fetched. */
  private final Map<String, String> nodeZones = new HashMap<>();

  private volatile Map<String, Set<String>> tags = Collections.emptyMap();
  private volatile int taggedWorkers;
  private volatile int unresolvedWorkers;
  private volatile long lastRefreshTime;
  private final AtomicLong refreshFailures = new AtomicLong();

  @Override
  public void initialize(
      CelebornConf conf,
      Supplier<Collection<WorkerInfo>> registeredWorkers,
      AbstractSource metricsSource)
      throws Exception {
    // Registered first, so that a provider that fails to start still shows up in the metrics.
    registerMetrics(metricsSource);
    String namespace = conf.masterTagsKubernetesNamespace();
    if (namespace.isEmpty()) {
      namespace = KubernetesApiClient.podNamespace();
    }
    if (namespace == null) {
      throw new IllegalArgumentException(
          "Cannot determine the worker namespace: set "
              + CelebornConf.MASTER_TAGS_KUBERNETES_NAMESPACE().key());
    }
    configure(
        KubernetesApiClient.inCluster(namespace, conf.masterTagsKubernetesZoneLabel()),
        registeredWorkers,
        metricsSource,
        conf.masterTagsKubernetesWorkerLabelSelector(),
        conf.masterTagsKubernetesTagPrefix());

    long intervalMs = conf.masterTagsKubernetesRefreshIntervalMs();
    scheduler = ThreadUtils.newDaemonSingleThreadScheduledExecutor("master-kubernetes-zone-tags");
    scheduler.scheduleWithFixedDelay(this::refreshSafely, 0, intervalMs, TimeUnit.MILLISECONDS);
    LOG.info(
        "Kubernetes zone tags enabled: namespace={}, workerLabelSelector={}, tagPrefix={}, "
            + "refreshInterval={}ms.",
        namespace,
        workerLabelSelector,
        tagPrefix,
        intervalMs);
  }

  @VisibleForTesting
  void configure(
      KubernetesApi kubernetes,
      Supplier<Collection<WorkerInfo>> registeredWorkers,
      AbstractSource source,
      String workerLabelSelector,
      String tagPrefix) {
    this.kubernetes = kubernetes;
    this.registeredWorkers = registeredWorkers;
    this.source = source;
    this.workerLabelSelector = workerLabelSelector;
    this.tagPrefix = tagPrefix;
    registerMetrics(source);
  }

  /** Idempotent: the source ignores a metric registered twice. */
  private void registerMetrics(AbstractSource source) {
    source.addGauge(TAGGED_WORKER_COUNT, (Gauge<Integer>) () -> taggedWorkers);
    source.addGauge(UNRESOLVED_WORKER_COUNT, (Gauge<Integer>) () -> unresolvedWorkers);
    source.addGauge(LAST_REFRESH_TIME, (Gauge<Long>) () -> lastRefreshTime);
    source.addCounter(REFRESH_FAILURE_COUNT);
  }

  @Override
  public Map<String, Set<String>> getTags() {
    return tags;
  }

  @Override
  public void stop() {
    if (scheduler != null) {
      scheduler.shutdownNow();
    }
  }

  private void refreshSafely() {
    try {
      refresh();
    } catch (Throwable t) {
      failed("Refreshing Kubernetes zone tags failed, keeping the previous tags.", t);
    }
  }

  @VisibleForTesting
  synchronized void refresh() {
    List<WorkerInfo> workers = new ArrayList<>(registeredWorkers.get());
    List<PodInfo> workerPods;
    try {
      workerPods = kubernetes.listPods(workerLabelSelector);
    } catch (IOException e) {
      failed("Listing worker pods failed, keeping the previous zone tags.", e);
      return;
    }
    Map<String, String> zones;
    try {
      zones = zonesOf(workerPods);
    } catch (IOException e) {
      failed("Looking up worker nodes failed, keeping the previous zone tags.", e);
      return;
    }

    ZoneTagsResolver.Result result =
        ZoneTagsResolver.resolve(workers, workerPods, zones, tagPrefix);
    if (result.shouldHold()) {
      failed(
          "None of the "
              + result.totalWorkers
              + " registered workers resolved to a zone, keeping the previous zone tags.",
          null);
      return;
    }
    if (result.unresolved() > 0) {
      LOG.warn(
          "{} of {} registered workers could not be resolved to a zone and are not tagged.",
          result.unresolved(),
          result.totalWorkers);
    }
    if (!result.tags.equals(tags)) {
      tags = Collections.unmodifiableMap(result.tags);
      LOG.info("Kubernetes zone tags updated: {}", summary(result.tags));
    }
    taggedWorkers = result.resolved;
    unresolvedWorkers = result.unresolved();
    lastRefreshTime = System.currentTimeMillis();
  }

  /** Fetches only nodes not seen before, and forgets nodes no worker pod runs on any more. */
  private Map<String, String> zonesOf(List<PodInfo> workerPods) throws IOException {
    Set<String> referenced = new HashSet<>();
    for (PodInfo pod : workerPods) {
      if (!pod.nodeName.isEmpty()) {
        referenced.add(pod.nodeName);
      }
    }
    nodeZones.keySet().retainAll(referenced);
    for (String node : referenced) {
      if (!nodeZones.containsKey(node)) {
        String zone = kubernetes.getNodeZone(node);
        if (zone != null) {
          nodeZones.put(node, zone);
        }
      }
    }
    return new HashMap<>(nodeZones);
  }

  private void failed(String message, Throwable cause) {
    refreshFailures.incrementAndGet();
    source.incCounter(REFRESH_FAILURE_COUNT);
    if (cause == null) {
      LOG.warn(message);
    } else {
      LOG.warn(message, cause);
    }
  }

  private static String summary(Map<String, Set<String>> tags) {
    StringBuilder sb = new StringBuilder();
    for (Map.Entry<String, Set<String>> e : tags.entrySet()) {
      if (sb.length() > 0) {
        sb.append(", ");
      }
      sb.append(e.getKey()).append(" -> ").append(e.getValue().size()).append(" workers");
    }
    return sb.length() == 0 ? "no workers" : sb.toString();
  }

  @VisibleForTesting
  int taggedWorkers() {
    return taggedWorkers;
  }

  @VisibleForTesting
  int unresolvedWorkers() {
    return unresolvedWorkers;
  }

  @VisibleForTesting
  long lastRefreshTime() {
    return lastRefreshTime;
  }

  @VisibleForTesting
  long refreshFailures() {
    return refreshFailures.get();
  }
}
