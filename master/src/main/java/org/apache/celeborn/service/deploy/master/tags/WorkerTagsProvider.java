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

package org.apache.celeborn.service.deploy.master.tags;

import java.util.Collection;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.meta.WorkerInfo;
import org.apache.celeborn.common.metrics.source.AbstractSource;

/**
 * A source of worker tags computed by the master itself, configured with {@code
 * celeborn.master.tags.providers}. Its tags are merged with the tags of the dynamic config store
 * backend. Implementations need a public no-argument constructor.
 */
public interface WorkerTagsProvider {

  /**
   * Called once when the master starts. Implementations that refresh their tags in the background
   * start their own daemon threads here.
   *
   * @param conf the master configuration
   * @param registeredWorkers the workers currently registered with this master
   * @param metricsSource the master metrics source, for the provider's own metrics
   */
  void initialize(
      CelebornConf conf,
      Supplier<Collection<WorkerInfo>> registeredWorkers,
      AbstractSource metricsSource)
      throws Exception;

  /**
   * The current tags, from tag to worker unique ids ({@link WorkerInfo#toUniqueId()}). Called on
   * every slot request, so it must be cheap, never block on I/O, and never return null. The
   * returned map is not modified by the caller.
   */
  Map<String, Set<String>> getTags();

  /** Stops background work. Called once when the master stops. */
  default void stop() {}
}
