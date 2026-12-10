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

package org.apache.celeborn.common.decommission;

/**
 * Decides whether a worker should decommission itself, based on a signal from outside Celeborn (for
 * example a cloud spot-instance notice or a marker file).
 *
 * <p>Lifecycle: the worker loads the implementation named by {@code
 * celeborn.worker.decommission.signal.checker} through a public constructor that takes a single
 * {@code org.apache.celeborn.common.CelebornConf} argument. It then calls {@link
 * #shouldDecommission()} every {@code celeborn.worker.decommission.signal.checkInterval} from a
 * single dedicated thread, so calls never overlap. The first time it returns {@code true}, the
 * worker runs the same decommission as {@code POST /api/v1/workers/exit} with type {@code
 * Decommission} and stops polling. The decommission is one-way: a later {@code false} does not
 * recommission the worker. When the worker stops, it interrupts the polling thread, waits briefly
 * for an in-flight check, and then calls {@link #close()} once. A check that returns {@code true}
 * after the worker began stopping is ignored.
 *
 * <p>Contract for implementations:
 *
 * <ul>
 *   <li>{@link #shouldDecommission()} and {@link #close()} must return quickly and put their own
 *       timeouts on any I/O. The worker does not time out a check, so one that blocks forever means
 *       the signal is never acted on. It waits a few seconds for {@link #close()} and then moves
 *       on, and only logs an exception from it.
 *   <li>An exception from {@link #shouldDecommission()} is logged and treated as "no signal".
 *   <li>{@link #close()} can run while a {@link #shouldDecommission()} call is still in flight, if
 *       that call ignored the interrupt and outlived the worker's wait. So {@link #close()} must be
 *       thread-safe against that call and must not wait for it.
 * </ul>
 */
public interface DecommissionSignalChecker {

  /** Returns {@code true} when the worker should decommission itself. */
  boolean shouldDecommission() throws Exception;

  /** Releases any resources held by this checker. Called once when the worker stops. */
  default void close() {}
}
