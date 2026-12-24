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

package org.apache.celeborn.client.listener;

/** The Listener about the workers the LifecycleManager does not allocate new slots on. */
public interface ExcludedWorkersListener {

  /**
   * Notifies the numbers of excluded and shutting down workers of the application whenever either
   * changes. Both apply to every shuffle of the application.
   *
   * @param excludedWorkers the number of excluded workers
   * @param shuttingWorkers the number of workers shutting down
   */
  void onExcludedWorkersChanged(int excludedWorkers, int shuttingWorkers);
}
