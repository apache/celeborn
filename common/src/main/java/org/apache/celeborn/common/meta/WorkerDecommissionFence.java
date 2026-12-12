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

package org.apache.celeborn.common.meta;

import java.util.Objects;

/**
 * Per-worker generations the master uses to order a worker's decommission reports and heartbeats
 * against admin Recommission events.
 *
 * <p>{@code recommissionGeneration} is the generation of the latest admin Recommission. {@code
 * fence} is the highest Recommission generation the worker has acknowledged, or its registration
 * generation. A report built before the fence describes a drain that already ended.
 */
public final class WorkerDecommissionFence {
  public static final WorkerDecommissionFence NONE = new WorkerDecommissionFence(0L, 0L);

  private final long recommissionGeneration;
  private final long fence;

  public WorkerDecommissionFence(long recommissionGeneration, long fence) {
    this.recommissionGeneration = recommissionGeneration;
    this.fence = fence;
  }

  public long getRecommissionGeneration() {
    return recommissionGeneration;
  }

  public long getFence() {
    return fence;
  }

  /** A Recommission the worker has not acknowledged yet. */
  public boolean recommissionPending() {
    return recommissionGeneration > fence;
  }

  public WorkerDecommissionFence withRecommissionGeneration(long generation) {
    return new WorkerDecommissionFence(generation, fence);
  }

  /** Records that the worker acknowledged the latest Recommission. */
  public WorkerDecommissionFence acknowledgeRecommission() {
    return new WorkerDecommissionFence(recommissionGeneration, recommissionGeneration);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof WorkerDecommissionFence)) {
      return false;
    }
    WorkerDecommissionFence that = (WorkerDecommissionFence) o;
    return recommissionGeneration == that.recommissionGeneration && fence == that.fence;
  }

  @Override
  public int hashCode() {
    return Objects.hash(recommissionGeneration, fence);
  }

  @Override
  public String toString() {
    return "WorkerDecommissionFence{recommissionGeneration="
        + recommissionGeneration
        + ", fence="
        + fence
        + '}';
  }
}
