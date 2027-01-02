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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.Test;

import org.apache.celeborn.common.meta.WorkerInfo;

public class ZoneTagsResolverSuiteJ {

  private static WorkerInfo worker(String host, int port) {
    return new WorkerInfo(host, port, port, port, port);
  }

  private static PodInfo pod(String name, String ip, String node) {
    return new PodInfo(name, ip, node);
  }

  private static Map<String, String> zones(String... kv) {
    Map<String, String> m = new HashMap<>();
    for (int i = 0; i < kv.length; i += 2) {
      m.put(kv[i], kv[i + 1]);
    }
    return m;
  }

  private static Map<String, String> podToNode() {
    return ZoneTagsResolver.podToNode(
        Collections.singletonList(pod("celeborn-worker-0", "10.0.1.23", "node-a1")));
  }

  @Test
  public void resolvesEveryHostSpelling() {
    Map<String, String> m = podToNode();
    assertEquals("node-a1", ZoneTagsResolver.resolveNode(m, "10.0.1.23"));
    assertEquals("node-a1", ZoneTagsResolver.resolveNode(m, "celeborn-worker-0"));
    assertEquals(
        "node-a1",
        ZoneTagsResolver.resolveNode(
            m, "celeborn-worker-0.celeborn-worker-svc.celeborn.svc.cluster.local"));
    assertEquals(
        "node-a1", ZoneTagsResolver.resolveNode(m, "10-0-1-23.celeborn.pod.cluster.local"));
  }

  @Test
  public void unknownHostsDoNotResolve() {
    Map<String, String> m = podToNode();
    assertNull(ZoneTagsResolver.resolveNode(m, "celeborn-worker-9"));
    assertNull(
        ZoneTagsResolver.resolveNode(
            m, "celeborn-worker-9.celeborn-worker-svc.celeborn.svc.cluster.local"));
    assertNull(ZoneTagsResolver.resolveNode(m, "10-0-9-99.celeborn.pod.cluster.local"));
    assertNull(ZoneTagsResolver.resolveNode(m, ""));
    assertNull(ZoneTagsResolver.resolveNode(m, null));
  }

  @Test
  public void groupsWorkersByZone() {
    ZoneTagsResolver.Result r =
        ZoneTagsResolver.resolve(
            Arrays.asList(worker("10.0.2.5", 9), worker("10.0.1.23", 2), worker("10.0.1.22", 1)),
            Arrays.asList(
                pod("w-0", "10.0.1.22", "n-a"),
                pod("w-1", "10.0.1.23", "n-a"),
                pod("w-2", "10.0.2.5", "n-b")),
            zones("n-a", "us-east-1a", "n-b", "us-east-1b"),
            "zone=");
    assertEquals(3, r.resolved);
    assertEquals(0, r.unresolved());
    assertEquals(
        Arrays.asList("zone=us-east-1a", "zone=us-east-1b"), new ArrayList<>(r.tags.keySet()));
    assertEquals(
        Arrays.asList("10.0.1.22:1:1:1:1", "10.0.1.23:2:2:2:2"),
        new ArrayList<>(r.tags.get("zone=us-east-1a")));
    assertFalse(r.shouldHold());
  }

  @Test
  public void unresolvableWorkersAreSkipped() {
    ZoneTagsResolver.Result r =
        ZoneTagsResolver.resolve(
            Arrays.asList(worker("10.9.9.9", 1), worker("10.0.1.22", 1), worker("10.0.1.23", 1)),
            Arrays.asList(pod("w-0", "10.0.1.22", "n-a"), pod("w-1", "10.0.1.23", "n-nozone")),
            zones("n-a", "us-east-1a"),
            "zone=");
    assertEquals(1, r.resolved);
    assertEquals(2, r.unresolved());
    assertFalse(r.shouldHold());
  }

  @Test
  public void noWorkersIsLegitimate() {
    ZoneTagsResolver.Result r =
        ZoneTagsResolver.resolve(
            Collections.<WorkerInfo>emptyList(),
            Collections.<PodInfo>emptyList(),
            zones(),
            "zone=");
    assertTrue(r.tags.isEmpty());
    assertFalse(r.shouldHold());
  }

  @Test
  public void workersButNoneResolvedHolds() {
    ZoneTagsResolver.Result r =
        ZoneTagsResolver.resolve(
            Collections.singletonList(worker("celeborn-worker-0", 1)),
            Collections.singletonList(pod("celeborn-worker-0", "10.0.1.23", "")),
            zones("n-a", "us-east-1a"),
            "zone=");
    assertTrue(r.shouldHold());
  }

  @Test
  public void dnsRegisteredWorkersKeepTheirHostInTheId() {
    String h0 = "celeborn-worker-0.celeborn-worker-svc.celeborn.svc.cluster.local";
    String h1 = "10-0-1-24.celeborn.pod.cluster.local";
    List<PodInfo> pods =
        Arrays.asList(
            pod("celeborn-worker-0", "10.0.1.23", "n-a"),
            pod("celeborn-worker-1", "10.0.1.24", "n-b"));
    ZoneTagsResolver.Result r =
        ZoneTagsResolver.resolve(
            Arrays.asList(worker(h0, 1), worker(h1, 1)),
            pods,
            zones("n-a", "us-east-1a", "n-b", "us-east-1b"),
            "az-");
    assertTrue(r.tags.get("az-us-east-1a").contains(h0 + ":1:1:1:1"));
    assertTrue(r.tags.get("az-us-east-1b").contains(h1 + ":1:1:1:1"));
  }
}
