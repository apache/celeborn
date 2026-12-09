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

package org.apache.celeborn.service.deploy.master.clustermeta;

import java.io.BufferedInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Collectors;

import scala.Option;
import scala.Tuple2;

import com.google.common.annotations.VisibleForTesting;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.net.NetworkTopology;
import org.apache.hadoop.net.Node;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.identity.UserIdentifier;
import org.apache.celeborn.common.meta.ApplicationInfo;
import org.apache.celeborn.common.meta.ApplicationMeta;
import org.apache.celeborn.common.meta.DiskInfo;
import org.apache.celeborn.common.meta.WorkerEventInfo;
import org.apache.celeborn.common.meta.WorkerInfo;
import org.apache.celeborn.common.meta.WorkerStatus;
import org.apache.celeborn.common.metrics.WorkerStats;
import org.apache.celeborn.common.network.CelebornRackResolver;
import org.apache.celeborn.common.protocol.PbScaleCheckpoint;
import org.apache.celeborn.common.protocol.PbScaleOperationRequest;
import org.apache.celeborn.common.protocol.PbSnapshotMetaInfo;
import org.apache.celeborn.common.protocol.PbWorkerEventResponse;
import org.apache.celeborn.common.protocol.PbWorkerStatus;
import org.apache.celeborn.common.quota.ResourceConsumption;
import org.apache.celeborn.common.rpc.RpcEnv;
import org.apache.celeborn.common.util.JavaUtils;
import org.apache.celeborn.common.util.PbSerDeUtils;
import org.apache.celeborn.common.util.Utils;
import org.apache.celeborn.common.util.WorkerStatusUtils;
import org.apache.celeborn.service.deploy.master.ApplicationMetricsSource;
import org.apache.celeborn.service.deploy.master.clustermeta.ResourceProtos.ResourceResponse;
import org.apache.celeborn.service.deploy.master.scale.ClusterInfo$;
import org.apache.celeborn.service.deploy.master.scale.ScaleOperation;
import org.apache.celeborn.service.deploy.master.scale.ScaleOperation$;

/**
 * Note: Do not update the worker collections directly from outside the metadata manager, especially
 * {@link #workersMap}, {@link #workerEventInfos}, {@link #shutdownWorkers}, {@link
 * #excludedWorkers}, {@link #manuallyExcludedWorkers}, {@link #availableWorkers}.
 *
 * <p>All updates should be done through the provided methods to ensure consistency.
 */
public abstract class AbstractMetaManager implements IMetadataHandler {
  private static final Logger LOG = LoggerFactory.getLogger(AbstractMetaManager.class);

  // Metadata for master service
  public final Map<String, Set<Integer>> registeredAppAndShuffles =
      JavaUtils.newConcurrentHashMap();
  public final Set<String> hostnameSet = ConcurrentHashMap.newKeySet();
  public final Map<String, WorkerInfo> workersMap = JavaUtils.newConcurrentHashMap();
  public final ConcurrentHashMap<WorkerInfo, AtomicReference<WorkerStats>> workerStats =
      JavaUtils.newConcurrentHashMap();
  public final Set<WorkerInfo> availableWorkers = ConcurrentHashMap.newKeySet();

  public final ConcurrentHashMap<WorkerInfo, Long> lostWorkers = JavaUtils.newConcurrentHashMap();
  public final ConcurrentHashMap<WorkerInfo, WorkerEventInfo> workerEventInfos =
      JavaUtils.newConcurrentHashMap();
  public final ConcurrentHashMap<String, Long> appHeartbeatTime = JavaUtils.newConcurrentHashMap();
  public final Set<WorkerInfo> excludedWorkers = ConcurrentHashMap.newKeySet();
  public final Set<WorkerInfo> manuallyExcludedWorkers = ConcurrentHashMap.newKeySet();
  public final Set<WorkerInfo> shutdownWorkers = ConcurrentHashMap.newKeySet();
  public final Set<WorkerInfo> decommissionWorkers = ConcurrentHashMap.newKeySet();
  public final Set<WorkerInfo> operatorParkedWorkers = ConcurrentHashMap.newKeySet();
  public final Set<WorkerInfo> workerLostEvents = ConcurrentHashMap.newKeySet();
  private volatile PbScaleCheckpoint scaleCheckpoint = PbScaleCheckpoint.getDefaultInstance();
  private Set<Integer> scaleAllowedWorkerIndices;
  // Derived from workersMap and guarded by the same lock as slot admission.
  private final Set<Integer> ambiguousWorkerIndices = new HashSet<>();

  protected RpcEnv rpcEnv;
  protected CelebornConf conf;
  protected CelebornRackResolver rackResolver;

  public long initialEstimatedPartitionSize;
  public long estimatedPartitionSize;
  public double unhealthyDiskRatioThreshold;
  protected boolean autoReleaseHighWorkLoadEnabled;
  protected double autoReleaseHighWorkLoadRatioThreshold;
  protected boolean hasRemoteStorage;
  public final LongAdder partitionTotalWritten = new LongAdder();
  public final LongAdder partitionTotalFileCount = new LongAdder();
  public final LongAdder shuffleTotalCount = new LongAdder();
  public final LongAdder applicationTotalCount = new LongAdder();
  public final Map<String, Long> shuffleFallbackCounts = JavaUtils.newConcurrentHashMap();
  public final Map<String, Long> applicationFallbackCounts = JavaUtils.newConcurrentHashMap();

  public final ConcurrentHashMap<String, ApplicationInfo> applicationInfos =
      JavaUtils.newConcurrentHashMap();
  public final ConcurrentHashMap<String, ApplicationMeta> applicationMetas =
      JavaUtils.newConcurrentHashMap();

  private final ApplicationMetricsSource applicationMetricsSource;

  protected AbstractMetaManager(ApplicationMetricsSource applicationMetricsSource) {
    this.applicationMetricsSource = applicationMetricsSource;
  }

  public ApplicationMetricsSource applicationMetricsSource() {
    return applicationMetricsSource;
  }

  public void updateApplicationInfo(
      String appId, UserIdentifier userIdentifier, Map<String, String> extraInfo) {
    applicationInfos.putIfAbsent(
        appId, new ApplicationInfo(appId, userIdentifier, extraInfo, System.currentTimeMillis()));
  }

  public void updateRequestSlotsMeta(
      String shuffleKey, String hostName, Map<String, Map<String, Integer>> workerWithAllocations) {
    Tuple2<String, Object> appIdShuffleId = Utils.splitShuffleKey(shuffleKey);
    registeredAppAndShuffles
        .computeIfAbsent(appIdShuffleId._1(), v -> ConcurrentHashMap.newKeySet())
        .add((Integer) appIdShuffleId._2);

    String appId = appIdShuffleId._1;
    appHeartbeatTime.compute(
        appId,
        (applicationId, oldTimestamp) -> {
          long oldTime = System.currentTimeMillis();
          if (oldTimestamp != null) {
            oldTime = oldTimestamp;
          }
          return Math.max(System.currentTimeMillis(), oldTime);
        });

    if (hostName != null) {
      hostnameSet.add(hostName);
    }
  }

  public void updateUnregisterShuffleMeta(String shuffleKey) {
    Tuple2<String, Object> appIdShuffleId = Utils.splitShuffleKey(shuffleKey);
    Set<Integer> shuffleIds = registeredAppAndShuffles.get(appIdShuffleId._1());
    if (shuffleIds != null) {
      shuffleIds.remove(appIdShuffleId._2);
      registeredAppAndShuffles.compute(
          appIdShuffleId._1(),
          (s, shuffles) -> {
            if (shuffles.size() == 0) {
              return null;
            }
            return shuffles;
          });
    }
  }

  public void updateBatchUnregisterShuffleMeta(List<String> shuffleKeys) {
    for (String shuffleKey : shuffleKeys) {
      Tuple2<String, Object> appIdShuffleId = Utils.splitShuffleKey(shuffleKey);
      String appId = appIdShuffleId._1;
      if (registeredAppAndShuffles.containsKey(appId)) {
        registeredAppAndShuffles.get(appId).remove(appIdShuffleId._2);
      }
    }
  }

  public void updateAppHeartbeatMeta(
      String appId,
      long time,
      long totalWritten,
      long fileCount,
      long shuffleCount,
      long applicationCount,
      Map<String, Long> shuffleFallbackCounts,
      Map<String, Long> applicationFallbackCounts,
      Map<String, Long> clientGauges,
      Map<String, String> clientMetricLabels) {
    appHeartbeatTime.put(appId, time);
    partitionTotalWritten.add(totalWritten);
    partitionTotalFileCount.add(fileCount);
    shuffleTotalCount.add(shuffleCount);
    applicationTotalCount.add(applicationCount);
    addFallbackCounts(this.shuffleFallbackCounts, shuffleFallbackCounts);
    addFallbackCounts(this.applicationFallbackCounts, applicationFallbackCounts);
    if (!clientMetricLabels.isEmpty()) {
      try {
        applicationMetricsSource.updateApplicationMetrics(appId, clientMetricLabels, clientGauges);
      } catch (Throwable t) {
        LOG.warn("Failed to update client metrics for app {}", appId, t);
      }
    }
  }

  public void updateAppLostMeta(String appId) {
    registeredAppAndShuffles.remove(appId);
    appHeartbeatTime.remove(appId);
    applicationMetas.remove(appId);
    applicationInfos.remove(appId);
    try {
      applicationMetricsSource.removeApplicationMetrics(appId);
    } catch (Throwable t) {
      LOG.warn("Failed to remove client metrics for app {}", appId, t);
    }
  }

  @VisibleForTesting
  public void updateExcludedWorkersMeta(
      List<WorkerInfo> workersToAdd, List<WorkerInfo> workersToRemove) {
    workersToAdd.forEach(
        worker -> {
          excludedWorkers.add(worker);
          availableWorkers.remove(worker);
        });
    workersToRemove.forEach(
        worker -> {
          excludedWorkers.remove(worker);
          updateAvailableWorkers(worker);
        });
  }

  public void updateManuallyExcludedWorkersMeta(
      List<WorkerInfo> workersToAdd, List<WorkerInfo> workersToRemove) {
    workersToAdd.forEach(
        worker -> {
          manuallyExcludedWorkers.add(worker);
          availableWorkers.remove(worker);
        });
    workersToRemove.forEach(
        worker -> {
          manuallyExcludedWorkers.remove(worker);
          updateAvailableWorkers(worker);
        });
  }

  public void reviseLostShuffles(String appId, List<Integer> lostShuffles) {
    registeredAppAndShuffles
        .computeIfAbsent(appId, v -> ConcurrentHashMap.newKeySet())
        .addAll(lostShuffles);
  }

  public void deleteApp(String appId) {
    registeredAppAndShuffles.remove(appId);
  }

  public AtomicReference<WorkerStats> prepareWorkerStatsUpdate(WorkerInfo worker) {
    // Admission order determines the latest observation, not completion order after Raft.
    synchronized (workersMap) {
      WorkerInfo registered = workersMap.get(worker.toUniqueId());
      if (registered == null || !registered.registrationId().equals(worker.registrationId())) {
        return null;
      }
      return workerStats.computeIfPresent(
          worker, (key, previous) -> new AtomicReference<>(previous.get()));
    }
  }

  public void invalidateWorkerStats() {
    synchronized (workersMap) {
      // Detach in-flight heartbeats without removing the entries used by fresh heartbeats.
      workerStats.replaceAll((worker, stats) -> new AtomicReference<>());
    }
  }

  public void updateWorkerLostMeta(
      String host, int rpcPort, int pushPort, int fetchPort, int replicatePort) {
    WorkerInfo worker = new WorkerInfo(host, rpcPort, pushPort, fetchPort, replicatePort);
    workerLostEvents.add(worker);
    // remove worker from workers
    synchronized (workersMap) {
      WorkerInfo removed = workersMap.remove(worker.toUniqueId());
      workerStats.remove(worker);
      operatorParkedWorkers.remove(worker);
      lostWorkers.put(worker, System.currentTimeMillis());
      availableWorkers.remove(worker);
      if (removed != null && removed.workerIndex() >= 0) {
        updateWorkerIndexAvailability(removed.workerIndex());
      }
    }
    excludedWorkers.remove(worker);
    workerLostEvents.remove(worker);
  }

  public void removeWorkersUnavailableInfoMeta(List<WorkerInfo> unavailableWorkers) {
    synchronized (workersMap) {
      for (WorkerInfo workerInfo : unavailableWorkers) {
        if (lostWorkers.containsKey(workerInfo)) {
          lostWorkers.remove(workerInfo);
          shutdownWorkers.remove(workerInfo);
          workerEventInfos.remove(workerInfo);
          operatorParkedWorkers.remove(workerInfo);
          decommissionWorkers.remove(workerInfo);
          updateAvailableWorkers(workerInfo);
        }
      }
    }
  }

  private boolean hasAvailableStorage(WorkerInfo workerInfo) {
    Map<String, DiskInfo> disks = workerInfo.diskInfos();
    Pair<Boolean, Long> exceedCheckResult = isExceedingUnhealthyThreshold(disks);

    boolean hasDisk = !disks.isEmpty();
    boolean isExceeding = exceedCheckResult.getLeft();
    long unhealthyCount = exceedCheckResult.getRight();

    if (hasDisk) {
      if (!isExceeding) {
        return true;
      } else {
        LOG.warn(
            "Worker {} doesn't have enough healthy local disk (unhealthy count: {}). Has remote storage: {}",
            workerInfo,
            unhealthyCount,
            hasRemoteStorage);
      }
    }

    if (hasRemoteStorage) {
      return true;
    } else {
      LOG.warn("Worker {} has no available storage", workerInfo);
      return false;
    }
  }

  public void updateWorkerHeartbeatMeta(
      String host,
      int rpcPort,
      int pushPort,
      int fetchPort,
      int replicatePort,
      Map<String, DiskInfo> disks,
      long time,
      WorkerStatus workerStatus,
      boolean highWorkload) {
    updateWorkerHeartbeatMeta(
        host,
        rpcPort,
        pushPort,
        fetchPort,
        replicatePort,
        disks,
        time,
        workerStatus,
        highWorkload,
        "");
  }

  public void updateWorkerHeartbeatMeta(
      String host,
      int rpcPort,
      int pushPort,
      int fetchPort,
      int replicatePort,
      Map<String, DiskInfo> disks,
      long time,
      WorkerStatus workerStatus,
      boolean highWorkload,
      String registrationId) {
    WorkerInfo worker =
        new WorkerInfo(host, rpcPort, pushPort, fetchPort, replicatePort, -1, disks, null);
    LOG.debug("update worker {}:{} heartbeat {}", host, rpcPort, disks);
    synchronized (workersMap) {
      WorkerInfo registered = workersMap.get(worker.toUniqueId());
      if (registered == null || !registered.registrationId().equals(registrationId)) {
        return;
      }
      registered.updateThenGetDiskInfos(disks, Option.apply(estimatedPartitionSize));
      registered.lastHeartbeat_$eq(time);
      registered.setWorkerStatus(workerStatus);
      registered.setWorkLoad(highWorkload);

      WorkerEventInfo event = workerEventInfos.get(worker);
      if (event != null
          && WorkerStatusUtils.meetFinalState(event, workerStatus)
          && workerEventInfos.remove(worker, event)
          && workerStatus.getState() == PbWorkerStatus.State.Normal) {
        shutdownWorkers.remove(worker);
        decommissionWorkers.remove(worker);
      }

      // If using HDFSONLY mode, workers with empty disks should not be put into excluded worker
      // list.
      if (!excludedWorkers.contains(worker) && (!hasAvailableStorage(worker) || highWorkload)) {
        LOG.warn("Worker {} adds to excluded workers, high workload: {}", worker, highWorkload);
        excludedWorkers.add(worker);
      } else if ((registered.totalAvailableSlots() > 0 || hasRemoteStorage) && !highWorkload) {
        // only unblack if numSlots larger than 0
        excludedWorkers.remove(worker);
      }

      // release high work load workers when too many excluded workers
      if (autoReleaseHighWorkLoadEnabled
          && excludedWorkers.size()
              >= Math.floor(workersMap.size() * autoReleaseHighWorkLoadRatioThreshold)) {
        List<WorkerInfo> toRemoved =
            excludedWorkers.stream()
                .filter(
                    w -> {
                      WorkerInfo info = workersMap.get(w.toUniqueId());
                      return info != null
                          && info.isHighWorkLoad()
                          && hasAvailableStorage(w)
                          && info.totalAvailableSlots() > 0;
                    })
                .collect(Collectors.toList());
        updateExcludedWorkersMeta(new ArrayList<>(), toRemoved);
      }

      if (workerStatus.getState() == PbWorkerStatus.State.Normal) {
        updateAvailableWorkers(worker);
      }
    }
  }

  public void updateRegisterWorkerMeta(
      String host,
      int rpcPort,
      int pushPort,
      int fetchPort,
      int replicatePort,
      int internalPort,
      String networkLocation,
      Map<String, DiskInfo> disks) {
    updateRegisterWorkerMeta(
        host,
        rpcPort,
        pushPort,
        fetchPort,
        replicatePort,
        internalPort,
        networkLocation,
        disks,
        -1);
  }

  public void updateRegisterWorkerMeta(
      String host,
      int rpcPort,
      int pushPort,
      int fetchPort,
      int replicatePort,
      int internalPort,
      String networkLocation,
      Map<String, DiskInfo> disks,
      int workerIndex) {
    updateRegisterWorkerMeta(
        host,
        rpcPort,
        pushPort,
        fetchPort,
        replicatePort,
        internalPort,
        networkLocation,
        disks,
        workerIndex,
        "");
  }

  public void updateRegisterWorkerMeta(
      String host,
      int rpcPort,
      int pushPort,
      int fetchPort,
      int replicatePort,
      int internalPort,
      String networkLocation,
      Map<String, DiskInfo> disks,
      int workerIndex,
      String registrationId) {
    WorkerInfo workerInfo =
        new WorkerInfo(
            host,
            rpcPort,
            pushPort,
            fetchPort,
            replicatePort,
            internalPort,
            disks,
            new HashMap<>());
    workerInfo.workerIndex_$eq(workerIndex);
    workerInfo.registrationId_$eq(registrationId);
    workerInfo.lastHeartbeat_$eq(System.currentTimeMillis());
    if (networkLocation != null
        && !networkLocation.isEmpty()
        && !NetworkTopology.DEFAULT_RACK.equals(networkLocation)) {
      workerInfo.networkLocation_$eq(networkLocation);
    } else {
      workerInfo.networkLocation_$eq(rackResolver.resolve(host).getNetworkLocation());
    }
    workerInfo.updateDiskSlots(estimatedPartitionSize);
    synchronized (workersMap) {
      workerLostEvents.remove(workerInfo);
      WorkerInfo existing = workersMap.get(workerInfo.toUniqueId());
      if (existing != null
          && !registrationId.isEmpty()
          && registrationId.equals(existing.registrationId())
          && workerIndex == existing.workerIndex()) {
        return;
      }
      workersMap.put(workerInfo.toUniqueId(), workerInfo);
      int previousIndex = existing == null ? -1 : existing.workerIndex();
      availableWorkers.remove(workerInfo);
      workerStats.remove(workerInfo);
      workerStats.put(workerInfo, new AtomicReference<>());
      shutdownWorkers.remove(workerInfo);
      lostWorkers.remove(workerInfo);
      excludedWorkers.remove(workerInfo);
      if (operatorParkedWorkers.remove(workerInfo) && existing != null) {
        operatorParkedWorkers.add(workerInfo);
      }
      if (operatorParkedWorkers.contains(workerInfo)) {
        workerEventInfos.computeIfAbsent(
            workerInfo,
            worker ->
                new WorkerEventInfo(
                    ResourceProtos.WorkerEventType.DecommissionThenIdle_VALUE,
                    workerInfo.lastHeartbeat()));
      } else {
        workerEventInfos.remove(workerInfo);
      }
      decommissionWorkers.remove(workerInfo);
      if (previousIndex >= 0 && previousIndex != workerIndex) {
        updateWorkerIndexAvailability(previousIndex);
      }
      if (workerIndex >= 0) {
        updateWorkerIndexAvailability(workerIndex);
      } else {
        updateAvailableWorkers(workerInfo);
      }
    }
  }

  /**
   * Used for ratis state machine to take snapshot
   *
   * @param file
   * @throws IOException
   */
  public void writeMetaInfoToFile(File file) throws IOException, RuntimeException {
    byte[] snapshotBytes =
        PbSerDeUtils.toPbSnapshotMetaInfo(
                estimatedPartitionSize,
                registeredAppAndShuffles,
                hostnameSet,
                excludedWorkers,
                manuallyExcludedWorkers,
                workerLostEvents,
                appHeartbeatTime,
                new HashSet(workersMap.values()),
                partitionTotalWritten.sum(),
                partitionTotalFileCount.sum(),
                shuffleTotalCount.sum(),
                applicationTotalCount.sum(),
                shuffleFallbackCounts,
                applicationFallbackCounts,
                lostWorkers,
                shutdownWorkers,
                workerEventInfos,
                applicationMetas,
                applicationInfos,
                decommissionWorkers,
                scaleCheckpoint,
                operatorParkedWorkers)
            .toByteArray();
    Files.write(file.toPath(), snapshotBytes);
  }

  /**
   * Used for ratis state machine to load snapshot
   *
   * @param file
   * @throws IOException
   */
  public void restoreMetaFromFile(File file) throws IOException {
    try (BufferedInputStream in = new BufferedInputStream(new FileInputStream(file))) {
      PbSnapshotMetaInfo snapshotMetaInfo = PbSnapshotMetaInfo.parseFrom(in);
      cleanUpState(snapshotMetaInfo.getScaleCheckpoint());

      estimatedPartitionSize = snapshotMetaInfo.getEstimatedPartitionSize();

      for (String shuffleKey : snapshotMetaInfo.getRegisteredShuffleList()) {
        Tuple2<String, Object> appIdShuffleId = Utils.splitShuffleKey(shuffleKey);
        registeredAppAndShuffles
            .computeIfAbsent(appIdShuffleId._1, v -> ConcurrentHashMap.newKeySet())
            .add((Integer) appIdShuffleId._2);
      }
      hostnameSet.addAll(snapshotMetaInfo.getHostnameSetList());
      excludedWorkers.addAll(
          snapshotMetaInfo.getExcludedWorkersList().stream()
              .map(PbSerDeUtils::fromPbWorkerInfo)
              .collect(Collectors.toSet()));
      manuallyExcludedWorkers.addAll(
          snapshotMetaInfo.getManuallyExcludedWorkersList().stream()
              .map(PbSerDeUtils::fromPbWorkerInfo)
              .collect(Collectors.toSet()));
      workerLostEvents.addAll(
          snapshotMetaInfo.getWorkerLostEventsList().stream()
              .map(PbSerDeUtils::fromPbWorkerInfo)
              .collect(Collectors.toSet()));
      appHeartbeatTime.putAll(snapshotMetaInfo.getAppHeartbeatTimeMap());

      registeredAppAndShuffles.forEach(
          (appId, shuffleId) -> {
            if (!appHeartbeatTime.containsKey(appId)) {
              appHeartbeatTime.put(appId, System.currentTimeMillis());
            }
          });

      Set<WorkerInfo> workerInfoSet =
          snapshotMetaInfo.getWorkersList().stream()
              .map(PbSerDeUtils::fromPbWorkerInfo)
              .collect(Collectors.toSet());
      List<String> workerHostList =
          workerInfoSet.stream()
              .filter(w -> NetworkTopology.DEFAULT_RACK.equals(w.networkLocation()))
              .map(WorkerInfo::host)
              .collect(Collectors.toList());
      scala.collection.immutable.Map<String, Node> resolveMap =
          rackResolver.resolveToMap(workerHostList);
      Map<String, WorkerInfo> restoredWorkers =
          workerInfoSet.stream()
              .peek(
                  workerInfo -> {
                    // Reset worker's network location with current master's configuration.
                    if (NetworkTopology.DEFAULT_RACK.equals(workerInfo.networkLocation())) {
                      workerInfo.networkLocation_$eq(
                          resolveMap.get(workerInfo.host()).get().getNetworkLocation());
                    }
                  })
              .collect(Collectors.toMap(WorkerInfo::toUniqueId, w -> w));

      snapshotMetaInfo
          .getLostWorkersMap()
          .forEach((key, value) -> lostWorkers.put(WorkerInfo.fromUniqueId(key), value));

      snapshotMetaInfo
          .getWorkerEventInfosMap()
          .entrySet()
          .forEach(
              entry ->
                  workerEventInfos.put(
                      WorkerInfo.fromUniqueId(entry.getKey()),
                      PbSerDeUtils.fromPbWorkerEventInfo(entry.getValue())));

      shutdownWorkers.addAll(
          snapshotMetaInfo.getShutdownWorkersList().stream()
              .map(PbSerDeUtils::fromPbWorkerInfo)
              .collect(Collectors.toSet()));

      decommissionWorkers.addAll(
          snapshotMetaInfo.getDecommissionWorkersList().stream()
              .map(PbSerDeUtils::fromPbWorkerInfo)
              .collect(Collectors.toSet()));

      partitionTotalWritten.add(snapshotMetaInfo.getPartitionTotalWritten());
      partitionTotalFileCount.add(snapshotMetaInfo.getPartitionTotalFileCount());
      shuffleTotalCount.add(snapshotMetaInfo.getShuffleTotalCount());
      applicationTotalCount.add(snapshotMetaInfo.getApplicationTotalCount());
      addFallbackCounts(shuffleFallbackCounts, snapshotMetaInfo.getShuffleFallbackCountsMap());
      addFallbackCounts(
          applicationFallbackCounts, snapshotMetaInfo.getApplicationFallbackCountsMap());

      snapshotMetaInfo
          .getApplicationMetasMap()
          .forEach(
              (key, value) -> applicationMetas.put(key, PbSerDeUtils.fromPbApplicationMeta(value)));

      snapshotMetaInfo
          .getApplicationInfosMap()
          .forEach(
              (key, value) -> applicationInfos.put(key, PbSerDeUtils.fromPbApplicationInfo(value)));

      synchronized (workersMap) {
        workersMap.putAll(restoredWorkers);
        workersMap.values().forEach(worker -> workerStats.put(worker, new AtomicReference<>()));
        snapshotMetaInfo.getOperatorParkedWorkersList().stream()
            .map(PbSerDeUtils::fromPbWorkerInfo)
            .map(worker -> workersMap.get(worker.toUniqueId()))
            .filter(Objects::nonNull)
            .forEach(operatorParkedWorkers::add);
        refreshWorkerAvailability();
      }
    } catch (Exception e) {
      throw new IOException(e);
    }
    LOG.info("Successfully restore meta info from snapshot {}", file.getAbsolutePath());
    LOG.info(
        "Worker size: {}, Registered shuffle size: {}. Worker excluded list size: {}. Manually Excluded list size: {}",
        workersMap.size(),
        registeredAppAndShuffles.size(),
        excludedWorkers.size(),
        manuallyExcludedWorkers.size());
    workersMap.values().forEach(workerInfo -> LOG.info(workerInfo.toString()));
    registeredAppAndShuffles.forEach(
        (appId, shuffleId) -> LOG.info("RegisteredShuffle {}-{}", appId, shuffleId));
  }

  private void cleanUpState(PbScaleCheckpoint restoredCheckpoint) {
    registeredAppAndShuffles.clear();
    hostnameSet.clear();
    synchronized (workersMap) {
      workersMap.clear();
      workerStats.clear();
      availableWorkers.clear();
      operatorParkedWorkers.clear();
      updateScaleCheckpoint(restoredCheckpoint);
    }
    lostWorkers.clear();
    appHeartbeatTime.clear();
    excludedWorkers.clear();
    shutdownWorkers.clear();
    decommissionWorkers.clear();
    manuallyExcludedWorkers.clear();
    workerLostEvents.clear();
    partitionTotalWritten.reset();
    partitionTotalFileCount.reset();
    shuffleTotalCount.reset();
    applicationTotalCount.reset();
    shuffleFallbackCounts.clear();
    applicationFallbackCounts.clear();
    workerEventInfos.clear();
    applicationMetas.clear();
    applicationInfos.clear();
    try {
      applicationMetricsSource.clearApplicationMetrics();
    } catch (Throwable t) {
      LOG.warn("Failed to clear client metrics while restoring meta", t);
    }
  }

  public void updateMetaByReportWorkerUnavailable(List<WorkerInfo> failedWorkers) {
    synchronized (this.workersMap) {
      shutdownWorkers.addAll(failedWorkers);
      availableWorkers.removeAll(failedWorkers);
    }
  }

  @Override
  public PbWorkerEventResponse handleWorkerEvent(
      int workerEventTypeValue, List<WorkerInfo> workerInfoList, String requestId) {
    ResourceResponse response =
        handleWorkerEvent(workerEventTypeValue, workerInfoList, requestId, false, -1L);
    return PbWorkerEventResponse.newBuilder()
        .setSuccess(response.getSuccess())
        .setMessage(response.getMessage())
        .build();
  }

  public ResourceResponse handleAutoscalerWorkerEvent(
      int workerEventTypeValue,
      List<WorkerInfo> workerInfoList,
      String requestId,
      long leaderTerm) {
    return handleWorkerEvent(workerEventTypeValue, workerInfoList, requestId, true, leaderTerm);
  }

  protected abstract ResourceResponse handleWorkerEvent(
      int workerEventTypeValue,
      List<WorkerInfo> workerInfoList,
      String requestId,
      boolean autoscaler,
      long leaderTerm);

  public ResourceResponse updateWorkerEventMeta(
      int workerEventTypeValue, List<WorkerInfo> workerInfoList, boolean autoscaler) {
    long eventTime = System.currentTimeMillis();
    ResourceProtos.WorkerEventType eventType =
        ResourceProtos.WorkerEventType.forNumber(workerEventTypeValue);
    ResourceResponse.Builder response =
        ResourceResponse.newBuilder().setCmdType(ResourceProtos.Type.WorkerEvent);
    boolean changed = false;
    synchronized (workersMap) {
      if (!autoscaler
          && eventType == ResourceProtos.WorkerEventType.DecommissionThenIdle
          && scaleAllowedWorkerIndices != null) {
        for (WorkerInfo workerInfo : workerInfoList) {
          WorkerInfo registered = workersMap.get(workerInfo.toUniqueId());
          if (registered != null
              && registered.workerIndex() >= 0
              && !scaleAllowedWorkerIndices.contains(registered.workerIndex())) {
            return response
                .setSuccess(false)
                .setStatus(ResourceProtos.Status.STALE_SCALE_CHECKPOINT)
                .setMessage(
                    "Cannot park worker "
                        + registered.toUniqueId()
                        + " because scaling excludes ordinal "
                        + registered.workerIndex())
                .build();
          }
        }
      }
      for (WorkerInfo workerInfo : workerInfoList) {
        WorkerInfo registered = workersMap.get(workerInfo.toUniqueId());
        WorkerEventInfo workerEventInfo = workerEventInfos.get(workerInfo);
        LOG.info("Received worker event: {} for worker: {}", eventType, workerInfo.toUniqueId());
        boolean parkingChanged = false;
        if (autoscaler) {
          if (registered == null
              || !canApplyAutoscalerEvent(registered, workerEventInfo, eventType)) {
            continue;
          }
        } else if (eventType == ResourceProtos.WorkerEventType.DecommissionThenIdle) {
          if (registered != null) {
            parkingChanged = operatorParkedWorkers.add(registered);
            availableWorkers.remove(registered);
          }
        } else {
          parkingChanged = operatorParkedWorkers.remove(workerInfo);
        }

        if (eventType == ResourceProtos.WorkerEventType.None) {
          if (workerEventInfos.remove(workerInfo) != null || parkingChanged) {
            updateAvailableWorkers(workerInfo);
            changed = true;
          }
        } else if (workerEventInfo == null || !workerEventInfo.isSameEvent(eventType.getNumber())) {
          workerEventInfos.put(workerInfo, new WorkerEventInfo(eventType.getNumber(), eventTime));
          availableWorkers.remove(workerInfo);
          changed = true;
        } else if (parkingChanged) {
          changed = true;
        }
      }
    }
    return response
        .setSuccess(true)
        .setStatus(changed ? ResourceProtos.Status.OK : ResourceProtos.Status.NO_OP)
        .build();
  }

  private boolean canApplyAutoscalerEvent(
      WorkerInfo worker, WorkerEventInfo pending, ResourceProtos.WorkerEventType eventType) {
    if (operatorParkedWorkers.contains(worker) || shutdownWorkers.contains(worker)) {
      return false;
    }
    if (eventType == ResourceProtos.WorkerEventType.DecommissionThenIdle) {
      return pending == null
          && !decommissionWorkers.contains(worker)
          && worker.getWorkerStatus().getState() == PbWorkerStatus.State.Normal;
    }
    if (eventType == ResourceProtos.WorkerEventType.Recommission) {
      PbWorkerStatus.State state = worker.getWorkerStatus().getState();
      boolean temporarilyDrained =
          state == PbWorkerStatus.State.InDecommissionThenIdle
              || state == PbWorkerStatus.State.Idle;
      if (decommissionWorkers.contains(worker) && !temporarilyDrained) {
        return false;
      }
      return pending == null
          ? temporarilyDrained
          : pending.isSameEvent(ResourceProtos.WorkerEventType.DecommissionThenIdle_VALUE);
    }
    return false;
  }

  public PbScaleCheckpoint getScaleCheckpoint() {
    return scaleCheckpoint;
  }

  public boolean compareAndSetScaleCheckpoint(long expectedRevision, PbScaleCheckpoint next) {
    synchronized (workersMap) {
      if (scaleCheckpoint.getRevision() != expectedRevision) {
        return false;
      }
      if (!operatorParkedWorkers.isEmpty()
          && next.hasPending()
          && next.getPending().getRemovesWorkerIndices()) {
        if (!scaleCheckpoint.hasPending()
            || !scaleCheckpoint.getPending().getRemovesWorkerIndices()
            || !scaleCheckpoint
                .getPending()
                .getOperation()
                .equals(next.getPending().getOperation())) {
          Set<Integer> currentIndices =
              next.hasConfirmedWorkerMembership()
                  ? new HashSet<>(next.getConfirmedWorkerMembership().getWorkerIndicesList())
                  : scaleAllowedWorkerIndices;
          if (currentIndices != null) {
            Set<Integer> targetIndices =
                ClusterInfo$.MODULE$.expectedWorkerIndices(next.getPending().getOperation());
            for (WorkerInfo worker : operatorParkedWorkers) {
              int index = worker.workerIndex();
              if (index >= 0 && currentIndices.contains(index) && !targetIndices.contains(index)) {
                return false;
              }
            }
          }
        }
      }
      updateScaleCheckpoint(next.toBuilder().setRevision(expectedRevision + 1).build());
      return true;
    }
  }

  private void updateScaleCheckpoint(PbScaleCheckpoint next) {
    Set<Integer> allowedIndices =
        next.hasConfirmedWorkerMembership()
            ? new HashSet<>(next.getConfirmedWorkerMembership().getWorkerIndicesList())
            : null;
    if (next.hasPending() && next.getPending().getRemovesWorkerIndices()) {
      Set<Integer> pendingIndices =
          ClusterInfo$.MODULE$.expectedWorkerIndices(next.getPending().getOperation());
      if (allowedIndices == null) {
        allowedIndices = pendingIndices;
      } else {
        allowedIndices.retainAll(pendingIndices);
      }
    }
    scaleAllowedWorkerIndices = allowedIndices;
    refreshWorkerAvailability();
    scaleCheckpoint = next;
  }

  public Pair<String, ScaleOperation> lastScaleOperation() {
    PbScaleCheckpoint checkpoint = scaleCheckpoint;
    if (!checkpoint.hasLastOperation()) {
      return null;
    }
    PbScaleOperationRequest last = checkpoint.getLastOperation();
    return Pair.of(last.getOperationId(), ScaleOperation$.MODULE$.fromPb(last.getScaleOperation()));
  }

  public void updateMetaByReportWorkerDecommission(List<WorkerInfo> workers) {
    synchronized (this.workersMap) {
      decommissionWorkers.addAll(workers);
      availableWorkers.removeAll(workers);
    }
  }

  public void updatePartitionSize() {
    long oldEstimatedPartitionSize = estimatedPartitionSize;
    long tmpTotalWritten = partitionTotalWritten.sumThenReset();
    long tmpFileCount = partitionTotalFileCount.sumThenReset();
    LOG.debug(
        "update partition size total written {}, file count {}",
        Utils.bytesToString(tmpTotalWritten),
        tmpFileCount);
    if (tmpFileCount != 0) {
      estimatedPartitionSize =
          Math.max(
              conf.minPartitionSizeToEstimate(),
              Math.min(tmpTotalWritten / tmpFileCount, conf.maxPartitionSizeToEstimate()));
    } else {
      estimatedPartitionSize = initialEstimatedPartitionSize;
    }

    // Do not trigger update is estimated partition size value is unchanged
    if (estimatedPartitionSize == oldEstimatedPartitionSize) {
      return;
    }

    LOG.warn(
        "Celeborn cluster estimated partition size changed from {} to {}",
        Utils.bytesToString(oldEstimatedPartitionSize),
        Utils.bytesToString(estimatedPartitionSize));

    HashSet<WorkerInfo> workers = new HashSet(workersMap.values());
    excludedWorkers.forEach(workers::remove);
    manuallyExcludedWorkers.forEach(workers::remove);
    workers.forEach(workerInfo -> workerInfo.updateDiskSlots(estimatedPartitionSize));
  }

  private boolean isWorkerAvailable(WorkerInfo workerInfo) {
    int workerIndex = workerInfo.workerIndex();
    return (workerInfo.getWorkerStatus().getState() == PbWorkerStatus.State.Normal
            && !workerEventInfos.containsKey(workerInfo))
        && !excludedWorkers.contains(workerInfo)
        && !shutdownWorkers.contains(workerInfo)
        && !decommissionWorkers.contains(workerInfo)
        && !operatorParkedWorkers.contains(workerInfo)
        && !manuallyExcludedWorkers.contains(workerInfo)
        && (workerIndex < 0
            || (!ambiguousWorkerIndices.contains(workerIndex)
                && (scaleAllowedWorkerIndices == null
                    || scaleAllowedWorkerIndices.contains(workerIndex))));
  }

  private void updateWorkerIndexAvailability(int workerIndex) {
    List<WorkerInfo> registrations =
        workersMap.values().stream()
            .filter(worker -> worker.workerIndex() == workerIndex)
            .collect(Collectors.toList());
    if (registrations.size() > 1) {
      ambiguousWorkerIndices.add(workerIndex);
    } else {
      ambiguousWorkerIndices.remove(workerIndex);
    }
    registrations.forEach(this::updateAvailableWorkers);
  }

  private void refreshWorkerAvailability() {
    ambiguousWorkerIndices.clear();
    Set<Integer> seen = new HashSet<>();
    for (WorkerInfo worker : workersMap.values()) {
      int index = worker.workerIndex();
      if (index >= 0 && !seen.add(index)) {
        ambiguousWorkerIndices.add(index);
      }
    }
    workersMap.values().forEach(this::updateAvailableWorkers);
  }

  private void updateAvailableWorkers(WorkerInfo worker) {
    synchronized (workersMap) {
      Optional<WorkerInfo> workerInfo = Optional.ofNullable(workersMap.get(worker.toUniqueId()));
      if (workerInfo.map(this::isWorkerAvailable).orElse(false)) {
        availableWorkers.add(workerInfo.get());
      } else {
        availableWorkers.remove(worker);
      }
    }
  }

  /** Returns whether this registration inserted the application's metadata. */
  public boolean updateApplicationMeta(ApplicationMeta applicationMeta) {
    return applicationMetas.putIfAbsent(applicationMeta.appId(), applicationMeta) == null;
  }

  public void removeApplicationMeta(String appId) {
    applicationMetas.remove(appId);
  }

  public int registeredShuffleCount() {
    return registeredAppAndShuffles.values().stream().mapToInt(Set::size).sum();
  }

  private void addFallbackCounts(Map<String, Long> fallbackCounts, Map<String, Long> counts) {
    for (String fallbackPolicy : counts.keySet()) {
      fallbackCounts.compute(
          fallbackPolicy, (k, v) -> v == null ? counts.get(k) : v + counts.get(k));
    }
  }

  public void updateWorkerResourceConsumptions(
      String host,
      int rpcPort,
      int pushPort,
      int fetchPort,
      int replicatePort,
      Map<UserIdentifier, ResourceConsumption> resourceConsumptions,
      String registrationId) {
    WorkerInfo worker =
        new WorkerInfo(host, rpcPort, pushPort, fetchPort, replicatePort, -1, null, null);
    synchronized (workersMap) {
      Optional<WorkerInfo> workerInfo = Optional.ofNullable(workersMap.get(worker.toUniqueId()));
      workerInfo
          .filter(info -> info.registrationId().equals(registrationId))
          .ifPresent(info -> info.updateThenGetUserResourceConsumption(resourceConsumptions));
    }
  }

  private Pair<Boolean, Long> isExceedingUnhealthyThreshold(Map<String, DiskInfo> diskMap) {
    long unhealthyCount = diskMap.values().stream().filter(disk -> !disk.isHealthy()).count();
    return new ImmutablePair<>(
        unhealthyCount * 1.0 / diskMap.size() >= unhealthyDiskRatioThreshold, unhealthyCount);
  }

  public boolean isAppInterruptShuffleEnabled(String appId) {
    return Boolean.parseBoolean(
        Optional.ofNullable(applicationInfos.get(appId))
            .map(ApplicationInfo::extraInfo)
            .map(extraInfo -> extraInfo.get(CelebornConf.QUOTA_INTERRUPT_SHUFFLE_ENABLED().key()))
            .orElse(CelebornConf.QUOTA_INTERRUPT_SHUFFLE_ENABLED().defaultValueString()));
  }
}
