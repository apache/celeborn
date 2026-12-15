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
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.meta.WorkerInfo;
import org.apache.celeborn.common.metrics.source.AbstractSource;

/** Fails while its class is initialized, which surfaces as an ExceptionInInitializerError. */
public class StaticInitFailingTagsProvider implements WorkerTagsProvider {
  static {
    if (true) {
      throw new IllegalStateException("broken static initializer");
    }
  }

  @Override
  public void initialize(
      CelebornConf conf,
      Supplier<Collection<WorkerInfo>> registeredWorkers,
      AbstractSource metricsSource) {}

  @Override
  public Map<String, Set<String>> getTags() {
    return Collections.emptyMap();
  }
}
