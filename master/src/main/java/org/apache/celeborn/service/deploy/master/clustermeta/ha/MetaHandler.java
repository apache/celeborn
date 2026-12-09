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

import java.io.File;
import java.io.IOException;
import java.util.*;
import java.util.stream.Collectors;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.identity.UserIdentifier;
import org.apache.celeborn.common.meta.ApplicationMeta;
import org.apache.celeborn.common.meta.DiskInfo;
import org.apache.celeborn.common.meta.WorkerInfo;
import org.apache.celeborn.common.meta.WorkerStatus;
import org.apache.celeborn.common.protocol.*;
import org.apache.celeborn.common.quota.ResourceConsumption;
import org.apache.celeborn.common.util.CollectionUtils;
import org.apache.celeborn.service.deploy.master.clustermeta.MetaUtil;
import org.apache.celeborn.service.deploy.master.clustermeta.ResourceProtos;
import org.apache.celeborn.service.deploy.master.clustermeta.ResourceProtos.ResourceResponse;

public class MetaHandler {
  private static final Logger LOG = LoggerFactory.getLogger(MetaHandler.class);

  private final HAMasterMetaManager metaSystem;

  public MetaHandler(HAMasterMetaManager metaSystem) {
    this.metaSystem = metaSystem;
  }

  public void invalidateWorkerStats() {
    metaSystem.invalidateWorkerStats();
  }

  public void setUpMasterRatisServer(CelebornConf conf, MasterClusterInfo masterClusterInfo)
      throws IOException {
    metaSystem.setRatisServer(
        HARaftServer.newMasterRatisServer(
            this, conf, masterClusterInfo.localNode(), masterClusterInfo.peerNodes()));
    metaSystem.getRatisServer().start();
  }

  /**
   * Get an initial MasterMetaResponse.Builder with proper request cmdType.
   *
   * @param request MasterMetaRequest.
   * @return MasterMetaResponse builder.
   */
  public static ResourceResponse.Builder getMasterMetaResponseBuilder(
      ResourceProtos.ResourceRequest request) {
    return ResourceResponse.newBuilder()
        .setCmdType(request.getCmdType())
        .setStatus(ResourceProtos.Status.OK)
        .setSuccess(true);
  }

  public static org.apache.celeborn.common.protocol.PbMetaRequestResponse.Builder
      getMasterMetaResponseBuilder(PbMetaRequest request) {
    return org.apache.celeborn.common.protocol.PbMetaRequestResponse.newBuilder()
        .setMetaRequestType(request.getMetaRequestType())
        .setStatus(PbMetaRequestStatus.OK)
        .setSuccess(true);
  }

  public ResourceResponse handleReadRequest(ResourceProtos.ResourceRequest request) {
    ResourceProtos.Type cmdType = request.getCmdType();
    ResourceResponse.Builder responseBuilder = getMasterMetaResponseBuilder(request);
    try {
      switch (cmdType) {
        default:
          throw new IOException("Can not parse this command!" + request);
      }
    } catch (IOException e) {
      LOG.warn("Handle meta read request {} failed!", cmdType, e);
      responseBuilder.setSuccess(false);
      responseBuilder.setStatus(ResourceProtos.Status.INTERNAL_ERROR);
      if (e.getMessage() != null) {
        responseBuilder.setMessage(e.getMessage());
      }
    }
    return responseBuilder.build();
  }

  public org.apache.celeborn.common.protocol.PbMetaRequestResponse handleWriteRequest(
      PbMetaRequest request) {
    return handleWriteRequest(request, -1L);
  }

  public PbMetaRequestResponse handleWriteRequest(PbMetaRequest request, long entryTerm) {
    PbMetaRequestType metaRequestType = request.getMetaRequestType();
    org.apache.celeborn.common.protocol.PbMetaRequestResponse.Builder responseBuilder =
        getMasterMetaResponseBuilder(request);
    try {
      String shuffleKey;
      String appId;
      String host;
      int rpcPort;
      int pushPort;
      int fetchPort;
      int replicatePort;
      Map<String, DiskInfo> diskInfos;
      Map<UserIdentifier, ResourceConsumption> userResourceConsumption;
      WorkerStatus workerStatus;
      List<Integer> lostShuffles;
      switch (metaRequestType) {
        case ReviseLostShuffles:
          appId = request.getReviseLostShufflesRequest().getAppId();
          lostShuffles = request.getReviseLostShufflesRequest().getLostShufflesList();
          LOG.info(
              "Handle revise lost shuffles for {} {}", appId, StringUtils.join(lostShuffles, ","));
          metaSystem.reviseLostShuffles(appId, lostShuffles);
          break;

        case RequestSlots:
          shuffleKey = request.getRequestSlotsRequest().getShuffleKey();
          LOG.debug("Handle request slots for {}", shuffleKey);
          metaSystem.updateRequestSlotsMeta(
              shuffleKey, request.getRequestSlotsRequest().getHostName(), new HashMap<>());
          break;

        case UnRegisterShuffle:
          shuffleKey = request.getUnregisterShuffleRequest().getShuffleKey();
          LOG.debug("Handle unregister shuffle for {}", shuffleKey);
          metaSystem.updateUnregisterShuffleMeta(shuffleKey);
          break;

        case BatchUnRegisterShuffle:
          List<String> shuffleKeys =
              request.getBatchUnregisterShuffleRequest().getShuffleKeysList();
          metaSystem.updateBatchUnregisterShuffleMeta(shuffleKeys);
          LOG.debug("Handle batch unregister shuffle for {}", shuffleKeys);
          break;

        case RegisterApplicationInfo:
          appId = request.getRegisterApplicationInfoRequest().getAppId();
          UserIdentifier userIdentifier =
              new UserIdentifier(
                  request.getRegisterApplicationInfoRequest().getUserIdentifier().getTenantId(),
                  request.getRegisterApplicationInfoRequest().getUserIdentifier().getName());
          Map<String, String> extraInfo =
              request.getRegisterApplicationInfoRequest().getExtraInfoMap();
          metaSystem.updateApplicationInfo(appId, userIdentifier, extraInfo);
          LOG.debug("Handle register application info for {}/{}", appId, userIdentifier);
          break;

        case AppHeartbeat:
          handleAppHeartbeat(request.getAppHeartbeatRequest());
          break;

        case BatchHeartbeat:
          List<PbMetaWorkerHeartbeatRequest> workerHeartbeats =
              request.getBatchHeartbeatRequest().getWorkerHeartbeatsList();
          List<PbMetaAppHeartbeatRequest> appHeartbeats =
              request.getBatchHeartbeatRequest().getAppHeartbeatsList();
          LOG.debug(
              "Handle batch heartbeat with {} worker heartbeats and {} app heartbeats.",
              workerHeartbeats.size(),
              appHeartbeats.size());
          for (PbMetaWorkerHeartbeatRequest workerHeartbeat : workerHeartbeats) {
            handleWorkerHeartbeat(workerHeartbeat);
          }
          for (PbMetaAppHeartbeatRequest appHeartbeat : appHeartbeats) {
            handleAppHeartbeat(appHeartbeat);
          }
          break;

        case AppLost:
          appId = request.getAppLostRequest().getAppId();
          LOG.debug("Handle app lost for {}", appId);
          metaSystem.updateAppLostMeta(appId);
          break;

        case WorkerExclude:
          List<PbWorkerAddress> addAddresses =
              request.getWorkerExcludeRequest().getWorkersToAddList();
          List<PbWorkerAddress> removeAddresses =
              request.getWorkerExcludeRequest().getWorkersToRemoveList();
          List<WorkerInfo> workersToAdd =
              addAddresses.stream().map(MetaUtil::addrToInfo).collect(Collectors.toList());
          List<WorkerInfo> workersToRemove =
              removeAddresses.stream().map(MetaUtil::addrToInfo).collect(Collectors.toList());
          metaSystem.updateManuallyExcludedWorkersMeta(workersToAdd, workersToRemove);
          break;

        case WorkerLost:
          host = request.getWorkerLostRequest().getHost();
          rpcPort = request.getWorkerLostRequest().getRpcPort();
          pushPort = request.getWorkerLostRequest().getPushPort();
          fetchPort = request.getWorkerLostRequest().getFetchPort();
          replicatePort = request.getWorkerLostRequest().getReplicatePort();
          LOG.debug("Handle worker lost for {} {}", host, pushPort);
          metaSystem.updateWorkerLostMeta(host, rpcPort, pushPort, fetchPort, replicatePort);
          break;

        case WorkerHeartbeat:
          handleWorkerHeartbeat(request.getWorkerHeartbeatRequest());
          break;

        case RegisterWorker:
          PbMetaRegisterWorkerRequest register = request.getRegisterWorkerRequest();
          host = register.getHost();
          rpcPort = register.getRpcPort();
          pushPort = register.getPushPort();
          fetchPort = register.getFetchPort();
          replicatePort = register.getReplicatePort();
          String networkLocation = register.getNetworkLocation();
          int internalPort = register.getInternalPort();
          Map<String, PbDiskInfo> pbDiskInfo = register.getDisksMap();
          diskInfos = MetaUtil.fromPbDiskInfoMap(pbDiskInfo);
          LOG.debug(
              "Handle worker register for {} {} {} {} {} {} {}",
              host,
              rpcPort,
              pushPort,
              fetchPort,
              replicatePort,
              internalPort,
              diskInfos);
          metaSystem.updateRegisterWorkerMeta(
              host,
              rpcPort,
              pushPort,
              fetchPort,
              replicatePort,
              internalPort,
              networkLocation,
              diskInfos,
              register.hasWorkerIndex() ? register.getWorkerIndex() : -1,
              register.getRegistrationId());
          break;

        case ReportWorkerUnavailable:
          List<PbWorkerInfo> failedAddress =
              request.getReportWorkerUnavailableRequest().getUnavailableList();
          List<WorkerInfo> failedWorkers =
              failedAddress.stream().map(MetaUtil::pbInfoToInfo).collect(Collectors.toList());
          metaSystem.updateMetaByReportWorkerUnavailable(failedWorkers);
          break;

        case UpdatePartitionSize:
          metaSystem.updatePartitionSize();
          break;

        case RemoveWorkersUnavailableInfo:
          List<PbWorkerInfo> unavailableList =
              request.getRemoveWorkersUnavailableInfoRequest().getWorkerInfoList();
          List<WorkerInfo> unavailableWorkers =
              unavailableList.stream().map(MetaUtil::pbInfoToInfo).collect(Collectors.toList());
          metaSystem.removeWorkersUnavailableInfoMeta(unavailableWorkers);
          break;

        case WorkerEvent:
          PbWorkerEventRequest event = request.getWorkerEventRequest();
          if (event.getAutoscaler()
              && (entryTerm < 0 || !event.hasLeaderTerm() || event.getLeaderTerm() != entryTerm)) {
            return responseBuilder
                .setSuccess(false)
                .setStatus(PbMetaRequestStatus.STALE_SCALE_CHECKPOINT)
                .build();
          }
          List<WorkerInfo> workerInfoList =
              event.getWorkersList().stream()
                  .map(MetaUtil::pbInfoToInfo)
                  .collect(Collectors.toList());
          ResourceResponse eventResponse =
              metaSystem.updateWorkerEventMeta(
                  event.getWorkerEventType().getNumber(), workerInfoList, event.getAutoscaler());
          if (!eventResponse.getSuccess()) {
            return responseBuilder
                .setSuccess(false)
                .setStatus(PbMetaRequestStatus.STALE_SCALE_CHECKPOINT)
                .setMessage(eventResponse.getMessage())
                .build();
          }
          if (eventResponse.getStatus() == ResourceProtos.Status.NO_OP) {
            return responseBuilder.setStatus(PbMetaRequestStatus.NO_OP).build();
          }
          break;

        case ApplicationMeta:
          appId = request.getApplicationMetaRequest().getAppId();
          String secret = request.getApplicationMetaRequest().getSecret();
          if (!metaSystem.updateApplicationMeta(new ApplicationMeta(appId, secret))) {
            // A registration conflict is a business failure, not a fatal state-machine error.
            return responseBuilder
                .setSuccess(false)
                .setStatus(PbMetaRequestStatus.ALREADY_EXISTS)
                .setMessage("Application is already registered " + appId)
                .build();
          }
          break;

        case ReportWorkerDecommission:
          List<PbWorkerInfo> decommissionList =
              request.getReportWorkerDecommissionRequest().getWorkersList();
          List<WorkerInfo> decommissionWorkers =
              decommissionList.stream().map(MetaUtil::pbInfoToInfo).collect(Collectors.toList());
          metaSystem.updateMetaByReportWorkerDecommission(decommissionWorkers);
          break;

        case CompareAndSetScaleCheckpoint:
          PbCompareAndSetScaleCheckpointRequest update =
              request.getCompareAndSetScaleCheckpointRequest();
          if (entryTerm < 0
              || update.getLeaderTerm() != entryTerm
              || !metaSystem.compareAndSetScaleCheckpoint(
                  update.getExpectedRevision(), update.getCheckpoint())) {
            return responseBuilder
                .setSuccess(false)
                .setStatus(PbMetaRequestStatus.STALE_SCALE_CHECKPOINT)
                .build();
          }
          break;

        default:
          throw new IOException("Can not parse this command!" + request);
      }
      responseBuilder.setStatus(PbMetaRequestStatus.OK);
    } catch (IOException e) {
      LOG.warn("Handle meta write request {} failed!", metaRequestType, e);
      responseBuilder.setSuccess(false);
      responseBuilder.setStatus(PbMetaRequestStatus.INTERNAL_ERROR);
      if (e.getMessage() != null) {
        responseBuilder.setMessage(e.getMessage());
      }
    }
    return responseBuilder.build();
  }

  private void handleWorkerHeartbeat(PbMetaWorkerHeartbeatRequest workerHeartbeat) {
    String host = workerHeartbeat.getHost();
    int rpcPort = workerHeartbeat.getRpcPort();
    int pushPort = workerHeartbeat.getPushPort();
    int fetchPort = workerHeartbeat.getFetchPort();
    int replicatePort = workerHeartbeat.getReplicatePort();
    Map<String, DiskInfo> diskInfos = MetaUtil.fromPbDiskInfoMap(workerHeartbeat.getDisksMap());
    boolean highWorkload = workerHeartbeat.getHighWorkload();
    WorkerStatus workerStatus;
    if (workerHeartbeat.hasWorkerStatus()) {
      workerStatus = MetaUtil.fromPbWorkerStatus(workerHeartbeat.getWorkerStatus());
    } else {
      workerStatus = WorkerStatus.normalWorkerStatus();
    }

    LOG.debug(
        "Handle worker heartbeat for {} {} {} {} {} {}",
        host,
        rpcPort,
        pushPort,
        fetchPort,
        replicatePort,
        diskInfos);
    metaSystem.updateWorkerHeartbeatMeta(
        host,
        rpcPort,
        pushPort,
        fetchPort,
        replicatePort,
        diskInfos,
        workerHeartbeat.getTime(),
        workerStatus,
        highWorkload,
        workerHeartbeat.getRegistrationId());
  }

  private void handleAppHeartbeat(PbMetaAppHeartbeatRequest appHeartbeat) {
    String appId = appHeartbeat.getAppId();
    long shuffleCount = appHeartbeat.getShuffleCount();
    LOG.debug("Handle app heartbeat for {} with shuffle count {}", appId, shuffleCount);
    Map<String, Long> shuffleFallbackCounts = appHeartbeat.getShuffleFallbackCountsMap();
    if (CollectionUtils.isNotEmpty(shuffleFallbackCounts)) {
      LOG.warn(
          "{} shuffle fallbacks in app {}",
          shuffleFallbackCounts.values().stream().mapToLong(v -> v).sum(),
          appId);
    }
    Map<String, Long> applicationFallbackCounts = appHeartbeat.getApplicationFallbackCountsMap();
    metaSystem.updateAppHeartbeatMeta(
        appId,
        appHeartbeat.getTime(),
        appHeartbeat.getTotalWritten(),
        appHeartbeat.getFileCount(),
        shuffleCount,
        appHeartbeat.getApplicationCount(),
        shuffleFallbackCounts,
        applicationFallbackCounts,
        appHeartbeat.getClientGaugesMap(),
        appHeartbeat.getClientMetricLabelsMap());
  }

  public void writeToSnapShot(File file) throws IOException {
    try {
      metaSystem.writeMetaInfoToFile(file);
    } catch (RuntimeException e) {
      throw new IOException(e.getCause());
    }
  }

  public void loadSnapShot(File file) throws IOException {
    try {
      metaSystem.restoreMetaFromFile(file);
    } catch (RuntimeException e) {
      throw new IOException(e.getCause());
    }
  }
}
