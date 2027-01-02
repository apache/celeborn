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

package org.apache.celeborn.service.deploy.master.tags.kubernetes;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import scala.collection.JavaConverters;

import org.junit.Before;
import org.junit.Test;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.meta.WorkerInfo;
import org.apache.celeborn.common.metrics.source.NamedGauge;
import org.apache.celeborn.service.deploy.master.MasterSource;

public class KubernetesZoneTagsProviderSuiteJ {

  private static final class FakeKubernetes implements KubernetesApi {
    List<PodInfo> workerPods = new ArrayList<>();
    final Map<String, String> zones = new HashMap<>();
    boolean failPods;
    boolean failNodes;
    final List<String> nodeCalls = new ArrayList<>();
    final List<String> selectors = new ArrayList<>();

    @Override
    public List<PodInfo> listPods(String selector) throws IOException {
      selectors.add(selector);
      if (failPods) {
        throw new IOException("boom");
      }
      return workerPods;
    }

    @Override
    public String getNodeZone(String node) throws IOException {
      nodeCalls.add(node);
      if (failNodes) {
        throw new IOException("boom");
      }
      return zones.get(node);
    }
  }

  private FakeKubernetes kubernetes;
  private List<WorkerInfo> workers;
  private KubernetesZoneTagsProvider provider;

  @Before
  public void setUp() {
    kubernetes = new FakeKubernetes();
    kubernetes.workerPods =
        Arrays.asList(
            new PodInfo("w-0", "10.0.1.22", "n-a"), new PodInfo("w-1", "10.0.2.5", "n-b"));
    kubernetes.zones.put("n-a", "us-east-1a");
    kubernetes.zones.put("n-b", "us-east-1b");
    workers =
        new ArrayList<>(
            Arrays.asList(
                new WorkerInfo("10.0.1.22", 1, 2, 3, 4), new WorkerInfo("10.0.2.5", 1, 2, 3, 4)));
    provider = new KubernetesZoneTagsProvider();
    provider.configure(
        kubernetes,
        () -> workers,
        new MasterSource(new CelebornConf()),
        "app.kubernetes.io/role=worker",
        "zone=");
  }

  private static Set<String> set(String... s) {
    return new HashSet<>(Arrays.asList(s));
  }

  private void assertTwoZones() {
    Map<String, Set<String>> tags = provider.getTags();
    assertEquals(set("10.0.1.22:1:2:3:4"), tags.get("zone=us-east-1a"));
    assertEquals(set("10.0.2.5:1:2:3:4"), tags.get("zone=us-east-1b"));
  }

  @Test
  public void startsEmptyThenTagsByZone() {
    assertTrue(provider.getTags().isEmpty());
    provider.refresh();
    assertTwoZones();
    assertEquals(2, provider.taggedWorkers());
    assertEquals(0, provider.unresolvedWorkers());
    assertTrue(provider.lastRefreshTime() > 0);
    assertEquals(Collections.singletonList("app.kubernetes.io/role=worker"), kubernetes.selectors);
  }

  @Test
  public void unchangedTagsKeepTheSameMap() {
    provider.refresh();
    Map<String, Set<String>> first = provider.getTags();
    provider.refresh();
    assertSame(first, provider.getTags());
  }

  @Test
  public void podListFailureKeepsPreviousTags() {
    provider.refresh();
    kubernetes.failPods = true;
    workers.clear();
    provider.refresh();
    assertTwoZones();
    assertEquals(1, provider.refreshFailures());
  }

  @Test
  public void nodeLookupFailureKeepsPreviousTags() {
    provider.refresh();
    kubernetes.failNodes = true;
    kubernetes.workerPods = Collections.singletonList(new PodInfo("w-0", "10.0.1.22", "n-new"));
    provider.refresh();
    assertTwoZones();
    assertEquals(1, provider.refreshFailures());
  }

  @Test
  public void workersButNoneResolvedKeepsPreviousTags() {
    provider.refresh();
    long last = provider.lastRefreshTime();
    kubernetes.workerPods = Collections.emptyList();
    provider.refresh();
    assertTwoZones();
    assertEquals(1, provider.refreshFailures());
    assertEquals(last, provider.lastRefreshTime());
  }

  @Test
  public void noRegisteredWorkersEmptiesTags() {
    provider.refresh();
    workers.clear();
    provider.refresh();
    assertTrue(provider.getTags().isEmpty());
    assertEquals(0, provider.refreshFailures());
  }

  @Test
  public void partialResolutionTagsWhatItCan() {
    workers.add(new WorkerInfo("10.9.9.9", 1, 2, 3, 4));
    provider.refresh();
    assertTwoZones();
    assertEquals(2, provider.taggedWorkers());
    assertEquals(1, provider.unresolvedWorkers());
  }

  @Test
  public void nodeZonesAreCachedAndForgottenWhenUnused() {
    provider.refresh();
    provider.refresh();
    assertEquals(Arrays.asList("n-a", "n-b"), sorted(kubernetes.nodeCalls));

    kubernetes.workerPods = Collections.singletonList(new PodInfo("w-0", "10.0.1.22", "n-a"));
    provider.refresh();
    kubernetes.workerPods =
        Arrays.asList(
            new PodInfo("w-0", "10.0.1.22", "n-a"), new PodInfo("w-1", "10.0.2.5", "n-b"));
    provider.refresh();
    assertEquals(Arrays.asList("n-a", "n-b", "n-b"), sorted(kubernetes.nodeCalls));
  }

  @Test
  public void nodeWithoutZoneIsRetried() {
    kubernetes.zones.remove("n-b");
    provider.refresh();
    assertEquals(1, provider.unresolvedWorkers());
    kubernetes.zones.put("n-b", "us-east-1b");
    provider.refresh();
    assertTwoZones();
  }

  @Test
  public void metricsExistEvenWhenTheProviderCannotStart() {
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.MASTER_TAGS_KUBERNETES_NAMESPACE().key(), "celeborn");
    MasterSource source = new MasterSource(conf);
    try {
      // Not running in a pod: building the in-cluster client fails.
      new KubernetesZoneTagsProvider().initialize(conf, () -> workers, source);
      fail("expected the in-cluster client to fail outside a pod");
    } catch (Exception expected) {
    }
    Set<String> gauges = new HashSet<>();
    for (NamedGauge<?> g : JavaConverters.seqAsJavaList(source.gauges())) {
      gauges.add(g.name());
    }
    assertTrue(gauges.contains(KubernetesZoneTagsProvider.TAGGED_WORKER_COUNT));
    assertTrue(gauges.contains(KubernetesZoneTagsProvider.LAST_REFRESH_TIME));
  }

  private static List<String> sorted(List<String> l) {
    List<String> c = new ArrayList<>(l);
    Collections.sort(c);
    return c;
  }
}
