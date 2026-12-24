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

import org.apache.celeborn.common.protocol.PbWorkerStatus;

public class WorkerStatus {
  /** The status came from a worker that does not track event generations. */
  public static final long UNKNOWN_EVENT_GENERATION = -1L;

  private int stateValue;
  private long stateStartTime;
  // Kept with the state in one immutable value so a heartbeat never pairs a state with the
  // generation of a different moment.
  private final long eventGeneration;

  public WorkerStatus(int stateValue, long stateStartTime) {
    this(stateValue, stateStartTime, UNKNOWN_EVENT_GENERATION);
  }

  public WorkerStatus(int stateValue, long stateStartTime, long eventGeneration) {
    this.stateValue = stateValue;
    this.stateStartTime = stateStartTime;
    this.eventGeneration = eventGeneration;
  }

  public int getStateValue() {
    return stateValue;
  }

  public PbWorkerStatus.State getState() {
    return PbWorkerStatus.State.forNumber(stateValue);
  }

  public long getStateStartTime() {
    return stateStartTime;
  }

  /** The highest worker event generation the worker had processed when it built this status. */
  public long getEventGeneration() {
    return eventGeneration;
  }

  public boolean hasEventGeneration() {
    return eventGeneration != UNKNOWN_EVENT_GENERATION;
  }

  public WorkerStatus withEventGeneration(long generation) {
    return new WorkerStatus(stateValue, stateStartTime, generation);
  }

  public static WorkerStatus normalWorkerStatus() {
    return new WorkerStatus(PbWorkerStatus.State.Normal.getNumber(), System.currentTimeMillis());
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof WorkerStatus)) {
      return false;
    }
    WorkerStatus that = (WorkerStatus) o;
    return getStateValue() == that.getStateValue()
        && getStateStartTime() == that.getStateStartTime()
        && getEventGeneration() == that.getEventGeneration();
  }

  @Override
  public int hashCode() {
    return Objects.hash(getStateValue(), getStateStartTime(), getEventGeneration());
  }

  @Override
  public String toString() {
    final StringBuilder sb = new StringBuilder("WorkerStatus{");
    sb.append("state=").append(getState());
    sb.append(", stateStartTime=").append(stateStartTime);
    if (hasEventGeneration()) {
      sb.append(", eventGeneration=").append(eventGeneration);
    }
    sb.append('}');
    return sb.toString();
  }
}
