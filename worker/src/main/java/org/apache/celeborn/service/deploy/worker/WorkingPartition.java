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

package org.apache.celeborn.service.deploy.worker;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.celeborn.common.protocol.PartitionLocation;
import org.apache.celeborn.common.protocol.StorageInfo;
import org.apache.celeborn.service.deploy.worker.storage.PartitionDataWriter;

public class WorkingPartition extends PartitionLocation {
  private final transient PartitionDataWriter partitionDataWriter;
  // The epoch that owns the writer commit and releases its slots.
  private final transient AtomicReference<Long> ownerEpoch = new AtomicReference<>();
  // Completed by the owner so duplicate epochs can share the writer's result.
  private final transient CompletableFuture<WriterCommitResult> commitResult =
      new CompletableFuture<>();

  public WorkingPartition(
      PartitionLocation partitionLocation, PartitionDataWriter partitionDataWriter) {
    super(partitionLocation);
    this.partitionDataWriter = partitionDataWriter;
    String mountPoint =
        partitionDataWriter == null ? null : partitionDataWriter.getLocalMountPoint();
    if (mountPoint != null) {
      StorageInfo hint = getStorageInfo();
      // Keep the mount used to reserve the slot for its eventual release. The writer
      // still uses the original storage hint for storage selection and eviction.
      if (!mountPoint.equals(hint.getMountPoint())) {
        setStorageInfo(
            new StorageInfo(
                hint.getType(),
                mountPoint,
                hint.isFinalResult(),
                hint.getFilePath(),
                hint.availableStorageTypes,
                hint.getFileSize(),
                hint.getChunkOffsets()));
      }
    }
  }

  public PartitionDataWriter getFileWriter() {
    return partitionDataWriter;
  }

  public boolean tryClaimOwner(long epoch) {
    return ownerEpoch.compareAndSet(null, epoch);
  }

  public boolean isUnclaimed() {
    return ownerEpoch.get() == null;
  }

  public boolean isOwner(long epoch) {
    Long owner = ownerEpoch.get();
    return owner != null && owner.longValue() == epoch;
  }

  public CompletableFuture<WriterCommitResult> getCommitResult() {
    return commitResult;
  }

  public void completeCommitResult(WriterCommitResult result) {
    commitResult.complete(result);
  }
}
