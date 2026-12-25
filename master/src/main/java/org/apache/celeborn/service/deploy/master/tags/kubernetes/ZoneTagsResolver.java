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

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;

import org.apache.celeborn.common.meta.WorkerInfo;

/** Joins registered workers to pods, nodes and zones. Pure: no I/O. */
final class ZoneTagsResolver {
  private static final Pattern DASHED_IP = Pattern.compile("^\\d{1,3}-\\d{1,3}-\\d{1,3}-\\d{1,3}$");

  private ZoneTagsResolver() {}

  static final class Result {
    final int totalWorkers;
    final int resolved;
    /** Tag to worker unique ids. */
    final Map<String, Set<String>> tags;

    Result(int totalWorkers, int resolved, Map<String, Set<String>> tags) {
      this.totalWorkers = totalWorkers;
      this.resolved = resolved;
      this.tags = tags;
    }

    int unresolved() {
      return totalWorkers - resolved;
    }

    /**
     * Workers exist but none resolved: pod or node data is broken, so the previous tags must be
     * kept. No registered worker at all is a legitimate state and yields empty tags.
     */
    boolean shouldHold() {
      return totalWorkers > 0 && resolved == 0;
    }
  }

  /** Keys every scheduled pod by both its IP and its name. */
  static Map<String, String> podToNode(List<PodInfo> pods) {
    Map<String, String> m = new HashMap<>();
    for (PodInfo p : pods) {
      if (p.nodeName.isEmpty()) {
        continue;
      }
      if (!p.ip.isEmpty()) {
        m.put(p.ip, p.nodeName);
      }
      m.put(p.name, p.nodeName);
    }
    return m;
  }

  /**
   * The node of the pod a worker registered as: by pod IP, bare pod name, pod FQDN (a headless
   * service record) or dashed-IP FQDN (a pod A record), depending on {@code
   * celeborn.network.bind.preferIpAddress} and how the pod's reverse DNS resolves.
   */
  static String resolveNode(Map<String, String> podToNode, String host) {
    if (host == null) {
      return null;
    }
    String node = podToNode.get(host);
    if (node != null) {
      return node;
    }
    int dot = host.indexOf('.');
    if (dot < 0) {
      return null;
    }
    String label = host.substring(0, dot);
    node = podToNode.get(label);
    if (node != null) {
      return node;
    }
    if (DASHED_IP.matcher(label).matches()) {
      return podToNode.get(label.replace('-', '.'));
    }
    return null;
  }

  static Result resolve(
      Collection<WorkerInfo> workers,
      List<PodInfo> workerPods,
      Map<String, String> nodeToZone,
      String tagPrefix) {
    Map<String, String> podToNode = podToNode(workerPods);
    Map<String, Set<String>> tags = new TreeMap<>();
    int total = 0;
    int resolved = 0;
    for (WorkerInfo worker : workers) {
      total++;
      String node = resolveNode(podToNode, worker.host());
      String zone = node == null ? null : nodeToZone.get(node);
      if (zone == null || zone.isEmpty()) {
        continue;
      }
      tags.computeIfAbsent(tagPrefix + zone, k -> new TreeSet<>()).add(worker.toUniqueId());
      resolved++;
    }
    return new Result(total, resolved, tags);
  }
}
