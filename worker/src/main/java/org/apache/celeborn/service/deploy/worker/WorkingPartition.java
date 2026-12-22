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

import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.celeborn.common.protocol.PartitionLocation;
import org.apache.celeborn.common.protocol.StorageInfo;
import org.apache.celeborn.service.deploy.worker.storage.PartitionDataWriter;

public class WorkingPartition extends PartitionLocation {
  private final transient PartitionDataWriter partitionDataWriter;
  // Commit tasks from different epochs can capture the same location. Only the first task may
  // commit or roll back its writer.
  private final transient AtomicBoolean writerClaimed = new AtomicBoolean(false);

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

  public boolean tryClaimWriter() {
    return writerClaimed.compareAndSet(false, true);
  }
}
