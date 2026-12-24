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

import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;

import org.apache.celeborn.common.identity.UserIdentifier;
import org.apache.celeborn.common.identity.UserIdentifier$;
import org.apache.celeborn.common.meta.DiskInfo;
import org.apache.celeborn.common.meta.WorkerInfo;
import org.apache.celeborn.common.meta.WorkerStatus;
import org.apache.celeborn.common.protocol.PbDiskInfo;
import org.apache.celeborn.common.protocol.PbWorkerAddress;
import org.apache.celeborn.common.protocol.PbWorkerInfo;
import org.apache.celeborn.common.protocol.PbWorkerStatus;
import org.apache.celeborn.common.protocol.StorageInfo;
import org.apache.celeborn.common.quota.ResourceConsumption;
import org.apache.celeborn.common.util.CollectionUtils;
import org.apache.celeborn.common.util.Utils;

public class MetaUtil {
  private MetaUtil() {}

  public static WorkerInfo addrToInfo(ResourceProtos.WorkerAddress address) {
    return new WorkerInfo(
        address.getHost(),
        address.getRpcPort(),
        address.getPushPort(),
        address.getFetchPort(),
        address.getReplicatePort(),
        address.getInternalPort());
  }

  public static WorkerInfo addrToInfo(PbWorkerAddress address) {
    return new WorkerInfo(
        address.getHost(),
        address.getRpcPort(),
        address.getPushPort(),
        address.getFetchPort(),
        address.getReplicatePort(),
        address.getInternalPort());
  }

  public static WorkerInfo pbInfoToInfo(PbWorkerInfo pbWorkerInfo) {
    return new WorkerInfo(
        pbWorkerInfo.getHost(),
        pbWorkerInfo.getRpcPort(),
        pbWorkerInfo.getPushPort(),
        pbWorkerInfo.getFetchPort(),
        pbWorkerInfo.getReplicatePort(),
        pbWorkerInfo.getInternalPort());
  }

  public static ResourceProtos.WorkerAddress infoToAddr(WorkerInfo info) {
    return ResourceProtos.WorkerAddress.newBuilder()
        .setHost(info.host())
        .setRpcPort(info.rpcPort())
        .setPushPort(info.pushPort())
        .setFetchPort(info.fetchPort())
        .setReplicatePort(info.replicatePort())
        .setInternalPort(info.internalPort())
        .build();
  }

  public static Map<String, DiskInfo> fromPbDiskInfos(
      Map<String, ResourceProtos.DiskInfo> diskInfos) {
    Map<String, DiskInfo> map = new HashMap<>();

    diskInfos.forEach(
        (k, v) -> {
          DiskInfo diskInfo =
              new DiskInfo(
                      v.getMountPoint(),
                      v.getUsableSpace(),
                      v.getAvgFlushTime(),
                      v.getAvgFetchTime(),
                      v.getUsedSlots(),
                      StorageInfo.typesMap.get(v.getStorageType()))
                  .setStatus(Utils.toDiskStatus(v.getStatus()))
                  .setTotalSpace(v.getTotalSpace());
          map.put(k, diskInfo);
        });
    return map;
  }

  public static Map<String, DiskInfo> fromPbDiskInfoMap(Map<String, PbDiskInfo> pbDiskInfoMap) {
    Map<String, DiskInfo> map = new HashMap<>();

    pbDiskInfoMap.forEach(
        (k, v) -> {
          DiskInfo diskInfo =
              new DiskInfo(
                      v.getMountPoint(),
                      v.getUsableSpace(),
                      v.getAvgFlushTime(),
                      v.getAvgFetchTime(),
                      v.getUsedSlots(),
                      StorageInfo.typesMap.get(v.getStorageType()))
                  .setStatus(Utils.toDiskStatus(v.getStatus()))
                  .setTotalSpace(v.getTotalSpace());
          map.put(k, diskInfo);
        });
    return map;
  }

  public static Map<String, ResourceProtos.DiskInfo> toPbDiskInfos(
      Map<String, DiskInfo> diskInfos) {
    Map<String, ResourceProtos.DiskInfo> map = new HashMap<>();
    diskInfos.forEach(
        (k, v) ->
            map.put(
                k,
                ResourceProtos.DiskInfo.newBuilder()
                    .setMountPoint(v.mountPoint())
                    .setUsableSpace(v.actualUsableSpace())
                    .setAvgFlushTime(v.avgFlushTime())
                    .setAvgFetchTime(v.avgFetchTime())
                    .setUsedSlots(v.activeSlots())
                    .setStorageType(v.storageType().getValue())
                    .setStatus(v.status().getValue())
                    .setTotalSpace(v.totalSpace())
                    .build()));
    return map;
  }

  public static ResourceConsumption fromPbResourceConsumption(
      ResourceProtos.ResourceConsumption pbResourceConsumption) {
    return new ResourceConsumption(
        pbResourceConsumption.getDiskBytesWritten(),
        pbResourceConsumption.getDiskFileCount(),
        pbResourceConsumption.getHdfsBytesWritten(),
        pbResourceConsumption.getHdfsFileCount(),
        fromPbSubResourceConsumptions(pbResourceConsumption.getSubResourceConsumptionMap()),
        pbResourceConsumption.getS3BytesWritten(),
        pbResourceConsumption.getS3FileCount(),
        pbResourceConsumption.getOssBytesWritten(),
        pbResourceConsumption.getOssFileCount());
  }

  public static ResourceProtos.ResourceConsumption toPbResourceConsumption(
      ResourceConsumption resourceConsumption) {
    return ResourceProtos.ResourceConsumption.newBuilder()
        .setDiskBytesWritten(resourceConsumption.diskBytesWritten())
        .setDiskFileCount(resourceConsumption.diskFileCount())
        .setHdfsBytesWritten(resourceConsumption.hdfsBytesWritten())
        .setHdfsFileCount(resourceConsumption.hdfsFileCount())
        .setS3BytesWritten(resourceConsumption.s3BytesWritten())
        .setS3FileCount(resourceConsumption.s3FileCount())
        .setOssBytesWritten(resourceConsumption.ossBytesWritten())
        .setOssFileCount(resourceConsumption.ossFileCount())
        .putAllSubResourceConsumption(
            toPbSubResourceConsumptions(resourceConsumption.subResourceConsumptions()))
        .build();
  }

  public static Map<String, ResourceConsumption> fromPbSubResourceConsumptions(
      Map<String, ResourceProtos.ResourceConsumption> pbSubResourceConsumptions) {
    return CollectionUtils.isEmpty(pbSubResourceConsumptions)
        ? null
        : pbSubResourceConsumptions.entrySet().stream()
            .collect(
                Collectors.toMap(
                    Map.Entry::getKey,
                    resourceConsumption ->
                        fromPbResourceConsumption(resourceConsumption.getValue())));
  }

  public static Map<String, ResourceProtos.ResourceConsumption> toPbSubResourceConsumptions(
      Map<String, ResourceConsumption> subResourceConsumptions) {
    return CollectionUtils.isEmpty(subResourceConsumptions)
        ? new HashMap<>()
        : subResourceConsumptions.entrySet().stream()
            .collect(
                Collectors.toMap(
                    Map.Entry::getKey,
                    resourceConsumption ->
                        toPbResourceConsumption(resourceConsumption.getValue())));
  }

  public static Map<UserIdentifier, ResourceConsumption> fromPbUserResourceConsumption(
      Map<String, ResourceProtos.ResourceConsumption> pbUserResourceConsumption) {
    Map<UserIdentifier, ResourceConsumption> map = new HashMap<>();
    pbUserResourceConsumption.forEach(
        (k, v) -> map.put(UserIdentifier$.MODULE$.apply(k), fromPbResourceConsumption(v)));
    return map;
  }

  public static Map<String, ResourceProtos.ResourceConsumption> toPbUserResourceConsumption(
      Map<UserIdentifier, ResourceConsumption> userResourceConsumption) {
    Map<String, ResourceProtos.ResourceConsumption> map = new HashMap<>();
    userResourceConsumption.forEach((k, v) -> map.put(k.toString(), toPbResourceConsumption(v)));
    return map;
  }

  public static ResourceProtos.WorkerStatus toPbWorkerStatus(WorkerStatus workerStatus) {
    ResourceProtos.WorkerStatus.Builder builder =
        ResourceProtos.WorkerStatus.newBuilder()
            .setState(ResourceProtos.WorkerStatus.State.forNumber(workerStatus.getStateValue()))
            .setStateStartTime(workerStatus.getStateStartTime());
    if (workerStatus.hasEventGeneration()) {
      builder.setEventGeneration(workerStatus.getEventGeneration());
    }
    return builder.build();
  }

  public static WorkerStatus fromPbWorkerStatus(ResourceProtos.WorkerStatus workerStatus) {
    return new WorkerStatus(
        workerStatus.getState().getNumber(),
        workerStatus.getStateStartTime(),
        workerStatus.hasEventGeneration()
            ? workerStatus.getEventGeneration()
            : WorkerStatus.UNKNOWN_EVENT_GENERATION);
  }

  public static WorkerStatus fromPbWorkerStatus(PbWorkerStatus pbWorkerStatus) {
    // Presence, not value: a new worker that has processed no event sends 0.
    return new WorkerStatus(
        pbWorkerStatus.getState().getNumber(),
        pbWorkerStatus.getStateStartTime(),
        pbWorkerStatus.hasEventGeneration()
            ? pbWorkerStatus.getEventGeneration()
            : WorkerStatus.UNKNOWN_EVENT_GENERATION);
  }
}
