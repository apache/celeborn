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

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.client.MasterClient;
import org.apache.celeborn.common.exception.CelebornRuntimeException;
import org.apache.celeborn.common.identity.UserIdentifier;
import org.apache.celeborn.common.meta.ApplicationMeta;
import org.apache.celeborn.common.meta.DiskInfo;
import org.apache.celeborn.common.meta.WorkerInfo;
import org.apache.celeborn.common.meta.WorkerStatus;
import org.apache.celeborn.common.network.CelebornRackResolver;
import org.apache.celeborn.common.protocol.PbCompareAndSetScaleStateRequest;
import org.apache.celeborn.common.protocol.PbMetaRequest;
import org.apache.celeborn.common.protocol.PbMetaRequestType;
import org.apache.celeborn.common.protocol.PbScaleState;
import org.apache.celeborn.common.quota.ResourceConsumption;
import org.apache.celeborn.common.rpc.RpcEnv;
import org.apache.celeborn.service.deploy.master.ApplicationMetricsSource;
import org.apache.celeborn.service.deploy.master.clustermeta.AbstractMetaManager;
import org.apache.celeborn.service.deploy.master.clustermeta.MetaUtil;
import org.apache.celeborn.service.deploy.master.clustermeta.ResourceProtos;
import org.apache.celeborn.service.deploy.master.clustermeta.ResourceProtos.ResourceRequest;
import org.apache.celeborn.service.deploy.master.clustermeta.ResourceProtos.Type;

public class HAMasterMetaManager extends AbstractMetaManager {
  private static final Logger LOG = LoggerFactory.getLogger(HAMasterMetaManager.class);

  protected HARaftServer ratisServer;

  private HeartbeatAggregator heartbeatAggregator;

  public HAMasterMetaManager(RpcEnv rpcEnv, CelebornConf conf) {
    this(rpcEnv, conf, new CelebornRackResolver(conf));
  }

  public HAMasterMetaManager(RpcEnv rpcEnv, CelebornConf conf, CelebornRackResolver rackResolver) {
    this(rpcEnv, conf, rackResolver, new ApplicationMetricsSource(conf));
  }

  public HAMasterMetaManager(
      RpcEnv rpcEnv,
      CelebornConf conf,
      CelebornRackResolver rackResolver,
      ApplicationMetricsSource applicationMetricsSource) {
    super(applicationMetricsSource);
    this.rpcEnv = rpcEnv;
    this.conf = conf;
    this.initialEstimatedPartitionSize = conf.initialEstimatedPartitionSize();
    this.estimatedPartitionSize = initialEstimatedPartitionSize;
    this.unhealthyDiskRatioThreshold = conf.masterExcludeWorkerUnhealthyDiskRatioThreshold();
    this.autoReleaseHighWorkLoadEnabled = conf.masterAutoReleaseHighWorkloadWorkerEnabled();
    this.autoReleaseHighWorkLoadRatioThreshold =
        conf.masterAutoReleaseHighWorkloadWorkerRatioThreshold();
    this.rackResolver = rackResolver;
  }

  public HARaftServer getRatisServer() {
    return ratisServer;
  }

  public void setRatisServer(HARaftServer ratisServer) {
    this.ratisServer = ratisServer;
    if (conf.masterHaHeartbeatBatchEnabled()) {
      this.heartbeatAggregator = new HeartbeatAggregator(ratisServer, conf);
    }
  }

  public HeartbeatAggregator getHeartbeatAggregator() {
    return heartbeatAggregator;
  }

  @Override
  public void handleRegisterApplicationInfo(
      String appId,
      UserIdentifier userIdentifier,
      Map<String, String> extraInfo,
      String requestId) {
    try {
      ratisServer.submitRequest(
          ResourceRequest.newBuilder()
              .setCmdType(Type.RegisterApplicationInfo)
              .setRequestId(requestId)
              .setRegisterApplicationInfoRequest(
                  ResourceProtos.RegisterApplicationInfoRequest.newBuilder()
                      .setAppId(appId)
                      .setUserIdentifier(
                          ResourceProtos.UserIdentifier.newBuilder()
                              .setTenantId(userIdentifier.tenantId())
                              .setName(userIdentifier.name())
                              .build())
                      .putAllExtraInfo(extraInfo)
                      .build())
              .build());
    } catch (CelebornRuntimeException e) {
      LOG.error("Handle app lost for {} failed!", appId, e);
      throw e;
    }
  }

  @Override
  public void handleRequestSlots(
      String shuffleKey,
      String hostName,
      Map<String, Map<String, Integer>> workerToAllocatedSlots,
      String requestId) {
    try {
      ResourceProtos.RequestSlotsRequest.Builder builder =
          ResourceProtos.RequestSlotsRequest.newBuilder()
              .setShuffleKey(shuffleKey)
              .setHostName(hostName);
      ratisServer.submitRequest(
          ResourceRequest.newBuilder()
              .setCmdType(Type.RequestSlots)
              .setRequestId(requestId)
              .setRequestSlotsRequest(builder.build())
              .build());
    } catch (CelebornRuntimeException e) {
      LOG.error("Handle request slots for {} failed!", shuffleKey, e);
      throw e;
    }
  }

  @Override
  public void handleUnRegisterShuffle(String shuffleKey, String requestId) {
    try {
      ratisServer.submitRequest(
          ResourceRequest.newBuilder()
              .setCmdType(Type.UnRegisterShuffle)
              .setRequestId(requestId)
              .setUnregisterShuffleRequest(
                  ResourceProtos.UnregisterShuffleRequest.newBuilder()
                      .setShuffleKey(shuffleKey)
                      .build())
              .build());
    } catch (CelebornRuntimeException e) {
      LOG.error("Handle unregister shuffle for {} failed!", shuffleKey, e);
      throw e;
    }
  }

  @Override
  public void handleBatchUnRegisterShuffles(List<String> shuffleKeys, String requestId) {
    try {
      ratisServer.submitRequest(
          ResourceRequest.newBuilder()
              .setCmdType(Type.BatchUnRegisterShuffle)
              .setRequestId(requestId)
              .setBatchUnregisterShuffleRequest(
                  ResourceProtos.BatchUnregisterShuffleRequest.newBuilder()
                      .addAllShuffleKeys(shuffleKeys)
                      .build())
              .build());
    } catch (CelebornRuntimeException e) {
      LOG.error("Batch handle unregister shuffle for {} failed!", shuffleKeys, e);
      throw e;
    }
  }

  @Override
  public void handleAppHeartbeat(
      String appId,
      long totalWritten,
      long fileCount,
      long shuffleCount,
      long applicationCount,
      Map<String, Long> shuffleFallbackCounts,
      Map<String, Long> applicationFallbackCounts,
      long time,
      Map<String, Long> clientGauges,
      Map<String, Long> clientCounters,
      Map<String, String> clientMetricLabels,
      String requestId) {
    submitAppHeartbeat(
        appId,
        totalWritten,
        fileCount,
        shuffleCount,
        applicationCount,
        shuffleFallbackCounts,
        applicationFallbackCounts,
        time,
        clientGauges,
        clientCounters,
        clientMetricLabels,
        requestId,
        false);
  }

  @Override
  public void handleTerminalAppHeartbeat(
      String appId,
      long totalWritten,
      long fileCount,
      long shuffleCount,
      long applicationCount,
      Map<String, Long> shuffleFallbackCounts,
      Map<String, Long> applicationFallbackCounts,
      long time,
      Map<String, Long> clientGauges,
      Map<String, Long> clientCounters,
      Map<String, String> clientMetricLabels,
      String requestId) {
    submitAppHeartbeat(
        appId,
        totalWritten,
        fileCount,
        shuffleCount,
        applicationCount,
        shuffleFallbackCounts,
        applicationFallbackCounts,
        time,
        clientGauges,
        clientCounters,
        clientMetricLabels,
        requestId,
        true);
  }

  private void submitAppHeartbeat(
      String appId,
      long totalWritten,
      long fileCount,
      long shuffleCount,
      long applicationCount,
      Map<String, Long> shuffleFallbackCounts,
      Map<String, Long> applicationFallbackCounts,
      long time,
      Map<String, Long> clientGauges,
      Map<String, Long> clientCounters,
      Map<String, String> clientMetricLabels,
      String requestId,
      boolean terminal) {
    ResourceProtos.AppHeartbeatRequest appHeartbeatRequest =
        ResourceProtos.AppHeartbeatRequest.newBuilder()
            .setAppId(appId)
            .setTime(time)
            .setTotalWritten(totalWritten)
            .setFileCount(fileCount)
            .setShuffleCount(shuffleCount)
            .setApplicationCount(applicationCount)
            .putAllShuffleFallbackCounts(shuffleFallbackCounts)
            .putAllApplicationFallbackCounts(applicationFallbackCounts)
            .putAllClientGauges(clientGauges)
            .putAllClientMetricLabels(clientMetricLabels)
            .putAllClientCounters(clientCounters)
            .build();
    ResourceRequest request =
        ResourceRequest.newBuilder()
            .setCmdType(Type.AppHeartbeat)
            .setRequestId(requestId)
            .setAppHeartbeatRequest(appHeartbeatRequest)
            .build();
    if (heartbeatAggregator != null && !terminal) {
      heartbeatAggregator.offerAppHeartbeat(appHeartbeatRequest);
      return;
    }
    try {
      if (heartbeatAggregator != null) {
        heartbeatAggregator.submitAppLifecycle(appId, request);
      } else {
        ratisServer.submitRequest(request);
      }
    } catch (CelebornRuntimeException e) {
      LOG.error("Handle heartbeat for {} failed!", appId, e);
      throw e;
    }
  }

  @Override
  public void handleAppLost(String appId, String requestId) {
    ResourceRequest request =
        ResourceRequest.newBuilder()
            .setCmdType(Type.AppLost)
            .setRequestId(requestId)
            .setAppLostRequest(ResourceProtos.AppLostRequest.newBuilder().setAppId(appId).build())
            .build();
    try {
      if (heartbeatAggregator != null) {
        // Flush any pending heartbeat of this app first, so it is not applied after AppLost.
        heartbeatAggregator.submitAppLifecycle(appId, request);
      } else {
        ratisServer.submitRequest(request);
      }
    } catch (CelebornRuntimeException e) {
      LOG.error("Handle app lost for {} failed!", appId, e);
      throw e;
    }
  }

  @Override
  public void handleWorkerExclude(
      List<WorkerInfo> workersToAdd, List<WorkerInfo> workersToRemove, String requestId) {
    try {
      ratisServer.submitRequest(
          ResourceRequest.newBuilder()
              .setCmdType(Type.WorkerExclude)
              .setRequestId(requestId)
              .setWorkerExcludeRequest(
                  ResourceProtos.WorkerExcludeRequest.newBuilder()
                      .addAllWorkersToAdd(
                          workersToAdd.stream()
                              .map(MetaUtil::infoToAddr)
                              .collect(Collectors.toList()))
                      .addAllWorkersToRemove(
                          workersToRemove.stream()
                              .map(MetaUtil::infoToAddr)
                              .collect(Collectors.toList()))
                      .build())
              .build());
    } catch (CelebornRuntimeException e) {
      LOG.error(
          "Handle worker exclude for workersToAdd {} and workersToRemove {} failed!",
          workersToAdd.stream().map(WorkerInfo::toString).collect(Collectors.joining(",")),
          workersToRemove.stream().map(WorkerInfo::toString).collect(Collectors.joining(",")),
          e);
      throw e;
    }
  }

  @Override
  public void handleReviseLostShuffles(String appId, List<Integer> shuffles, String requestId) {
    try {
      ratisServer.submitRequest(
          ResourceRequest.newBuilder()
              .setCmdType(Type.ReviseLostShuffles)
              .setRequestId(requestId)
              .setReviseLostShufflesRequest(
                  ResourceProtos.ReviseLostShufflesRequest.newBuilder()
                      .setAppId(appId)
                      .addAllLostShuffles(shuffles)
                      .build())
              .build());
    } catch (CelebornRuntimeException e) {
      LOG.error("Handle revise lost shuffle failed!", e);
      throw e;
    }
  }

  @Override
  public void handleWorkerLost(
      String host,
      int rpcPort,
      int pushPort,
      int fetchPort,
      int replicatePort,
      String registrationId,
      String requestId) {
    try {
      ResourceRequest request =
          ResourceRequest.newBuilder()
              .setCmdType(Type.WorkerLost)
              .setRequestId(requestId)
              .setWorkerLostRequest(
                  ResourceProtos.WorkerLostRequest.newBuilder()
                      .setRegistrationId(registrationId)
                      .setHost(host)
                      .setRpcPort(rpcPort)
                      .setPushPort(pushPort)
                      .setFetchPort(fetchPort)
                      .setReplicatePort(replicatePort)
                      .build())
              .build();
      if (heartbeatAggregator != null) {
        // Flush any pending heartbeat of this worker first, so it is not applied after
        // WorkerLost.
        heartbeatAggregator.submitWorkerLifecycle(
            HeartbeatAggregator.workerKey(host, rpcPort, pushPort, fetchPort, replicatePort),
            request);
      } else {
        ratisServer.submitRequest(request);
      }
    } catch (CelebornRuntimeException e) {
      LOG.error("Handle worker lost for {} failed!", host, e);
      throw e;
    }
  }

  @Override
  public void handleRemoveWorkersUnavailableInfo(
      List<WorkerInfo> unavailableWorkers, String requestId) {
    try {
      List<ResourceProtos.WorkerAddress> addrs =
          unavailableWorkers.stream().map(MetaUtil::infoToAddr).collect(Collectors.toList());
      ratisServer.submitRequest(
          ResourceRequest.newBuilder()
              .setCmdType(Type.RemoveWorkersUnavailableInfo)
              .setRequestId(requestId)
              .setRemoveWorkersUnavailableInfoRequest(
                  ResourceProtos.RemoveWorkersUnavailableInfoRequest.newBuilder()
                      .addAllUnavailable(addrs)
                      .build())
              .build());
    } catch (CelebornRuntimeException e) {
      LOG.error("Handle remove workers unavailable info failed!", e);
      throw e;
    }
  }

  @Override
  public void handleWorkerHeartbeat(
      String host,
      int rpcPort,
      int pushPort,
      int fetchPort,
      int replicatePort,
      Map<String, DiskInfo> disks,
      Map<UserIdentifier, ResourceConsumption> userResourceConsumption,
      long time,
      boolean highWorkload,
      WorkerStatus workerStatus,
      String registrationId,
      String requestId) {
    ResourceProtos.WorkerHeartbeatRequest workerHeartbeatRequest =
        ResourceProtos.WorkerHeartbeatRequest.newBuilder()
            .setRegistrationId(registrationId)
            .setHost(host)
            .setRpcPort(rpcPort)
            .setPushPort(pushPort)
            .setFetchPort(fetchPort)
            .setReplicatePort(replicatePort)
            .putAllDisks(MetaUtil.toPbDiskInfos(disks))
            .setWorkerStatus(MetaUtil.toPbWorkerStatus(workerStatus))
            .setTime(time)
            .setHighWorkload(highWorkload)
            .build();
    if (heartbeatAggregator != null) {
      String key = HeartbeatAggregator.workerKey(host, rpcPort, pushPort, fetchPort, replicatePort);
      synchronized (workersMap) {
        WorkerInfo current = workersMap.get(key);
        if (current != null && registrationId.equals(current.registrationId())) {
          heartbeatAggregator.offerWorkerHeartbeat(workerHeartbeatRequest);
          current.updateThenGetUserResourceConsumption(userResourceConsumption);
        }
      }
      return;
    }
    try {
      ratisServer.submitRequest(
          ResourceRequest.newBuilder()
              .setCmdType(Type.WorkerHeartbeat)
              .setRequestId(requestId)
              .setWorkerHeartbeatRequest(workerHeartbeatRequest)
              .build());
      updateWorkerResourceConsumptions(
          host,
          rpcPort,
          pushPort,
          fetchPort,
          replicatePort,
          userResourceConsumption,
          registrationId,
          false);
    } catch (CelebornRuntimeException e) {
      LOG.error("Handle worker heartbeat for {} failed!", host, e);
      throw e;
    }
  }

  @Override
  public void handleRegisterWorker(
      String host,
      int rpcPort,
      int pushPort,
      int fetchPort,
      int replicatePort,
      int internalPort,
      String networkLocation,
      Map<String, DiskInfo> disks,
      Map<UserIdentifier, ResourceConsumption> userResourceConsumption,
      String registrationId,
      String requestId) {
    try {
      ResourceRequest request =
          ResourceRequest.newBuilder()
              .setCmdType(Type.RegisterWorker)
              .setRequestId(requestId)
              .setRegisterWorkerRequest(
                  ResourceProtos.RegisterWorkerRequest.newBuilder()
                      .setRegistrationId(registrationId)
                      .setHost(host)
                      .setRpcPort(rpcPort)
                      .setPushPort(pushPort)
                      .setFetchPort(fetchPort)
                      .setReplicatePort(replicatePort)
                      .setInternalPort(internalPort)
                      .setNetworkLocation(networkLocation)
                      .putAllDisks(MetaUtil.toPbDiskInfos(disks))
                      .build())
              .build();
      if (heartbeatAggregator != null) {
        // Flush any pending heartbeat of this worker first, so a stale heartbeat is not
        // applied after the fresh registration.
        heartbeatAggregator.submitWorkerLifecycle(
            HeartbeatAggregator.workerKey(host, rpcPort, pushPort, fetchPort, replicatePort),
            request);
      } else {
        ratisServer.submitRequest(request);
      }
      updateWorkerResourceConsumptions(
          host,
          rpcPort,
          pushPort,
          fetchPort,
          replicatePort,
          userResourceConsumption,
          registrationId,
          true);
    } catch (CelebornRuntimeException e) {
      LOG.error("Handle worker register for {} failed!", host, e);
      throw e;
    }
  }

  @Override
  public void handleReportWorkerUnavailable(List<WorkerInfo> failedNodes, String requestId) {
    try {
      List<ResourceProtos.WorkerAddress> addrs =
          failedNodes.stream().map(MetaUtil::infoToAddr).collect(Collectors.toList());
      ratisServer.submitRequest(
          ResourceRequest.newBuilder()
              .setCmdType(Type.ReportWorkerUnavailable)
              .setRequestId(requestId)
              .setReportWorkerUnavailableRequest(
                  ResourceProtos.ReportWorkerUnavailableRequest.newBuilder()
                      .addAllUnavailable(addrs)
                      .build())
              .build());
    } catch (CelebornRuntimeException e) {
      LOG.error("Handle report node failure for {} failed!", failedNodes, e);
      throw e;
    }
  }

  @Override
  public void handleWorkerEvent(
      int workerEventTypeValue, List<WorkerInfo> workerInfoList, String requestId) {
    try {
      List<ResourceProtos.WorkerAddress> addrs =
          workerInfoList.stream().map(MetaUtil::infoToAddr).collect(Collectors.toList());
      ratisServer.submitRequest(
          ResourceRequest.newBuilder()
              .setCmdType(Type.WorkerEvent)
              .setRequestId(requestId)
              .setWorkerEventRequest(
                  ResourceProtos.WorkerEventRequest.newBuilder()
                      .setWorkerEventType(
                          ResourceProtos.WorkerEventType.forNumber(workerEventTypeValue))
                      .addAllWorkerAddress(addrs)
                      .build())
              .build());
    } catch (CelebornRuntimeException e) {
      LOG.error(
          "Handle worker event {} failure for {} failed!", workerEventTypeValue, workerInfoList, e);
      throw e;
    }
  }

  @Override
  public void handleReportWorkerDecommission(List<WorkerInfo> workers, String requestId) {
    try {
      List<ResourceProtos.WorkerAddress> addrs =
          workers.stream().map(MetaUtil::infoToAddr).collect(Collectors.toList());
      ratisServer.submitRequest(
          ResourceRequest.newBuilder()
              .setCmdType(Type.ReportWorkerDecommission)
              .setRequestId(MasterClient.genRequestId())
              .setReportWorkerDecommissionRequest(
                  ResourceProtos.ReportWorkerDecommissionRequest.newBuilder()
                      .addAllWorkers(addrs)
                      .build())
              .build());
    } catch (CelebornRuntimeException e) {
      LOG.error("Handle worker decommission failed!", e);
      throw e;
    }
  }

  @Override
  public void handleUpdatePartitionSize() {
    try {
      ratisServer.submitRequest(
          ResourceRequest.newBuilder()
              .setCmdType(Type.UpdatePartitionSize)
              .setRequestId(MasterClient.genRequestId())
              .build());
    } catch (CelebornRuntimeException e) {
      LOG.error("Handle update partition size failed!", e);
      throw e;
    }
  }

  @Override
  public boolean handleCompareAndSetScaleState(
      String scaleGroup, long leaderTerm, long expectedRevision, PbScaleState next) {
    ResourceProtos.ResourceResponse response =
        ratisServer.submitMetaRequest(
            PbMetaRequest.newBuilder()
                .setMetaRequestType(PbMetaRequestType.CompareAndSetScaleState)
                .setRequestId(MasterClient.genRequestId())
                .setCompareAndSetScaleStateRequest(
                    PbCompareAndSetScaleStateRequest.newBuilder()
                        .setScaleGroup(scaleGroup)
                        .setLeaderTerm(leaderTerm)
                        .setExpectedRevision(expectedRevision)
                        .setState(next))
                .build());
    if (response.getStatus() == ResourceProtos.Status.STALE_SCALE_STATE) {
      return false;
    }
    if (response.getStatus() == ResourceProtos.Status.INVALID_SCALE_STATE) {
      throw new IllegalArgumentException(response.getMessage());
    }
    if (!response.getSuccess()) {
      throw new CelebornRuntimeException(response.getMessage());
    }
    return true;
  }

  boolean applyScaleState(PbCompareAndSetScaleStateRequest update, long entryTerm) {
    // Replay must use the committed entry's term even after a later election.
    return entryTerm > 0
        && update.getLeaderTerm() == entryTerm
        && compareAndSetScaleState(
            update.getScaleGroup(), update.getExpectedRevision(), update.getState());
  }

  @Override
  public void handleApplicationMeta(ApplicationMeta applicationMeta) {
    try {
      ResourceProtos.ResourceResponse response =
          ratisServer.submitRequest(
              ResourceRequest.newBuilder()
                  .setCmdType(Type.ApplicationMeta)
                  .setRequestId(MasterClient.genRequestId())
                  .setApplicationMetaRequest(
                      ResourceProtos.ApplicationMetaRequest.newBuilder()
                          .setAppId(applicationMeta.appId())
                          .setSecret(applicationMeta.secret())
                          .build())
                  .build());
      if (!response.getSuccess()) {
        throw new CelebornRuntimeException(response.getMessage());
      }
    } catch (CelebornRuntimeException e) {
      LOG.error("Handle app meta for {} failed!", applicationMeta.appId(), e);
      throw e;
    }
  }
}
