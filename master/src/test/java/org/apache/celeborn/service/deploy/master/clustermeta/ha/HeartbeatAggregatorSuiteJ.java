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

package org.apache.celeborn.service.deploy.master.clustermeta.ha;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.exception.CelebornRuntimeException;
import org.apache.celeborn.common.identity.UserIdentifier;
import org.apache.celeborn.common.meta.WorkerInfo;
import org.apache.celeborn.common.meta.WorkerStatus;
import org.apache.celeborn.common.protocol.PbWorkerStatus;
import org.apache.celeborn.common.protocol.WorkerEventType;
import org.apache.celeborn.common.quota.ResourceConsumption;
import org.apache.celeborn.service.deploy.master.ApplicationMetricsSource;
import org.apache.celeborn.service.deploy.master.clustermeta.ResourceProtos;

public class HeartbeatAggregatorSuiteJ {
  private HARaftServer ratisServer;
  private HAMasterMetaManager metaSystem;
  private ApplicationMetricsSource metricsSource;

  @Before
  public void init() throws Exception {
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.MASTER_HA_HEARTBEAT_BATCH_ENABLED().key(), "true");
    // Use a 1s window (not shorter): on oversubscribed CI runners the handler calls below can
    // be scheduled far apart, and a short window would split the offers into several batches.
    conf.set(CelebornConf.MASTER_HA_HEARTBEAT_BATCH_INTERVAL().key(), "1s");
    metricsSource = Mockito.mock(ApplicationMetricsSource.class);
    metaSystem = new HAMasterMetaManager(null, conf, null, metricsSource);
    MetaHandler handler = new MetaHandler(metaSystem);
    File tmpDir = File.createTempFile("celeborn-ratis-tmp", "for-test-only");
    tmpDir.delete();
    tmpDir.mkdirs();
    conf.set(CelebornConf.HA_MASTER_RATIS_STORAGE_DIR().key(), tmpDir.getAbsolutePath());
    String id = UUID.randomUUID().toString();
    MasterNode masterNode =
        new MasterNode.Builder().setNodeId(id).setHost("localhost").setRatisPort(9998).build();
    ratisServer =
        HARaftServer.newMasterRatisServer(handler, conf, masterNode, Collections.emptyList());
    metaSystem.setRatisServer(ratisServer);
    ratisServer.start();
    waitForLeader();
  }

  private void waitForLeader() throws InterruptedException {
    // Wait for isLeaderReady(), not just isLeader(): a newly elected leader rejects writes
    // with LeaderNotReadyException until its no-op entry for the new term is committed.
    for (int i = 0; i < 100; i++) {
      if (ratisServer.isLeader()) {
        try {
          if (ratisServer
              .getServer()
              .getDivision(ratisServer.getGroupId())
              .getInfo()
              .isLeaderReady()) {
            return;
          }
        } catch (IOException e) {
          // Division not available yet; keep polling.
        }
      }
      Thread.sleep(200);
    }
    Assert.fail("Raft server did not become ready leader in time.");
  }

  @After
  public void shutdown() {
    if (metaSystem.getHeartbeatAggregator() != null) {
      metaSystem.getHeartbeatAggregator().stop();
    }
    if (ratisServer != null) {
      ratisServer.stop();
    }
  }

  @Test
  public void testBatchHeartbeatAggregation() throws Exception {
    Assert.assertNotNull(metaSystem.getHeartbeatAggregator());

    metaSystem.handleRegisterWorker(
        "host1",
        1,
        2,
        3,
        4,
        5,
        "networkLocation1",
        new HashMap<>(),
        new HashMap<>(),
        "A",
        UUID.randomUUID().toString() + "#1");
    Thread.sleep(2000);
    Assert.assertEquals(1, metaSystem.workersMap.size());
    long appliedIndexAfterRegister = lastAppliedIndex();

    // 4 heartbeat offers: 3 for the same worker (collapsed to the newest), 1 for an app.
    long time1 = System.currentTimeMillis();
    long time2 = time1 + 10;
    metaSystem.handleWorkerHeartbeat(
        "host1",
        1,
        2,
        3,
        4,
        new HashMap<>(),
        new HashMap<>(),
        time1,
        false,
        WorkerStatus.normalWorkerStatus(),
        "A",
        UUID.randomUUID().toString() + "#2");
    metaSystem.handleWorkerHeartbeat(
        "host1",
        1,
        2,
        3,
        4,
        new HashMap<>(),
        new HashMap<>(),
        time1,
        false,
        WorkerStatus.normalWorkerStatus(),
        "A",
        UUID.randomUUID().toString() + "#3");
    metaSystem.handleAppHeartbeat(
        "app-1",
        100,
        10,
        1,
        1,
        new HashMap<>(),
        new HashMap<>(),
        time2,
        new HashMap<>(),
        new HashMap<>(),
        new HashMap<>(),
        UUID.randomUUID().toString() + "#4");
    metaSystem.handleWorkerHeartbeat(
        "host1",
        1,
        2,
        3,
        4,
        new HashMap<>(),
        new HashMap<>(),
        time2,
        false,
        WorkerStatus.normalWorkerStatus(),
        "A",
        UUID.randomUUID().toString() + "#5");

    // Wait comfortably past one 1s flush window plus the blocking submit/apply.
    Thread.sleep(4000);

    // The 4 offers must have been flushed as (far) fewer raft log entries.
    long newEntries = lastAppliedIndex() - appliedIndexAfterRegister;
    Assert.assertTrue(
        "Expected heartbeats to be merged into few raft log entries, but got " + newEntries,
        newEntries >= 1 && newEntries <= 2);

    // The newest heartbeat wins.
    WorkerInfo workerInfo = metaSystem.workersMap.values().iterator().next();
    Assert.assertEquals("host1", workerInfo.host());
    Assert.assertEquals(time2, workerInfo.lastHeartbeat());
    Assert.assertEquals(Long.valueOf(time2), metaSystem.appHeartbeatTime.get("app-1"));
  }

  @Test
  public void testEmptyWindowProducesNoRaftLog() throws Exception {
    Thread.sleep(2000);
    long appliedIndex = lastAppliedIndex();
    Thread.sleep(500);
    Assert.assertEquals(appliedIndex, lastAppliedIndex());
  }

  @Test
  public void testDuplicateAppHeartbeatAccumulatesDeltas() throws Exception {
    // Duplicate heartbeats of the same app within one window are coalesced: delta counters
    // are accumulated, while snapshots (time, client gauges) keep the newest value.
    java.util.Map<String, Long> fallback1 = new HashMap<>();
    fallback1.put("shuffle-1", 1L);
    java.util.Map<String, Long> fallback2 = new HashMap<>();
    fallback2.put("shuffle-1", 2L);
    java.util.Map<String, Long> gauges1 = new HashMap<>();
    gauges1.put("gauge-1", 1L);
    java.util.Map<String, Long> gauges2 = new HashMap<>();
    gauges2.put("gauge-1", 2L);
    long time1 = System.currentTimeMillis();
    long time2 = time1 + 10;
    metaSystem.handleAppHeartbeat(
        "app-merge",
        100,
        10,
        1,
        1,
        fallback1,
        new HashMap<>(),
        time1,
        gauges1,
        new HashMap<>(),
        new HashMap<>(),
        UUID.randomUUID().toString() + "#1");
    metaSystem.handleAppHeartbeat(
        "app-merge",
        200,
        20,
        2,
        3,
        fallback2,
        new HashMap<>(),
        time2,
        gauges2,
        new HashMap<>(),
        new HashMap<>(),
        UUID.randomUUID().toString() + "#2");

    Thread.sleep(4000);

    Assert.assertEquals(300, metaSystem.partitionTotalWritten.sum());
    Assert.assertEquals(30, metaSystem.partitionTotalFileCount.sum());
    Assert.assertEquals(3, metaSystem.shuffleTotalCount.sum());
    Assert.assertEquals(4, metaSystem.applicationTotalCount.sum());
    Assert.assertEquals(Long.valueOf(3), metaSystem.shuffleFallbackCounts.get("shuffle-1"));
    Assert.assertEquals(Long.valueOf(time2), metaSystem.appHeartbeatTime.get("app-merge"));
  }

  @Test
  public void testReorderedClientCountersMergedByMax() throws Exception {
    // Counters are cumulative: a delayed older report (5) arriving after a newer one (8) in the
    // same window must not lower the value, and keys absent from the latest report are kept.
    Map<String, Long> counters1 = new HashMap<>();
    counters1.put("counter-a", 8L);
    counters1.put("counter-b", 3L);
    Map<String, Long> counters2 = new HashMap<>();
    counters2.put("counter-a", 5L);
    Map<String, String> labels = Collections.singletonMap("env", "test");
    long time = System.currentTimeMillis();
    for (int i = 0; i < 2; i++) {
      metaSystem.handleAppHeartbeat(
          "app-counters",
          0,
          0,
          0,
          0,
          new HashMap<>(),
          new HashMap<>(),
          time + i,
          new HashMap<>(),
          i == 0 ? counters1 : counters2,
          labels,
          UUID.randomUUID().toString() + "#" + i);
    }

    Thread.sleep(4000);

    ArgumentCaptor<Map<String, Long>> captor = ArgumentCaptor.forClass(Map.class);
    Mockito.verify(metricsSource)
        .updateApplicationMetrics(
            Mockito.eq("app-counters"), Mockito.eq(labels), Mockito.anyMap(), captor.capture());
    Map<String, Long> forwarded = captor.getValue();
    Assert.assertEquals(Long.valueOf(8), forwarded.get("counter-a"));
    Assert.assertEquals(Long.valueOf(3), forwarded.get("counter-b"));
  }

  @Test
  public void testTerminalAppHeartbeatIsCommittedBeforeReturning() throws Exception {
    Map<String, Long> counters = Collections.singletonMap("counter-a", 7L);
    Map<String, String> labels = Collections.singletonMap("env", "test");

    metaSystem.handleTerminalAppHeartbeat(
        "app-terminal",
        0,
        0,
        0,
        0,
        new HashMap<>(),
        new HashMap<>(),
        System.currentTimeMillis(),
        new HashMap<>(),
        counters,
        labels,
        UUID.randomUUID().toString() + "#1");

    Mockito.verify(metricsSource)
        .updateApplicationMetrics(
            Mockito.eq("app-terminal"), Mockito.eq(labels), Mockito.anyMap(), Mockito.eq(counters));
  }

  @Test
  public void testTerminalAppHeartbeatFailsInsteadOfBeingDroppedAfterLeaderChange()
      throws Exception {
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.MASTER_HA_HEARTBEAT_BATCH_ENABLED().key(), "true");
    conf.set(CelebornConf.MASTER_HA_HEARTBEAT_BATCH_INTERVAL().key(), "1h");
    HARaftServer notLeader = Mockito.mock(HARaftServer.class);
    Mockito.when(notLeader.isLeader()).thenReturn(false);
    Mockito.when(notLeader.submitRequest(Mockito.any(), Mockito.anyLong()))
        .thenThrow(new CelebornRuntimeException("not leader"));
    HAMasterMetaManager manager = new HAMasterMetaManager(null, conf, null, metricsSource);
    manager.setRatisServer(notLeader);
    try {
      Map<String, Long> counters = Collections.singletonMap("counter-a", 7L);
      Map<String, String> labels = Collections.singletonMap("env", "test");
      Assert.assertThrows(
          CelebornRuntimeException.class,
          () ->
              manager.handleTerminalAppHeartbeat(
                  "app-terminal",
                  0,
                  0,
                  0,
                  0,
                  new HashMap<>(),
                  new HashMap<>(),
                  System.currentTimeMillis(),
                  new HashMap<>(),
                  counters,
                  labels,
                  UUID.randomUUID().toString() + "#1"));
      Mockito.verify(metricsSource, Mockito.never())
          .updateApplicationMetrics(
              Mockito.eq("app-terminal"), Mockito.any(), Mockito.any(), Mockito.any());
    } finally {
      manager.getHeartbeatAggregator().stop();
    }
  }

  @Test
  public void testLifecycleRequestsQueuedBehindStalledSubmissionShareOneTimeout() throws Exception {
    long timeoutMs = 500L;
    int callers = 5;
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.MASTER_HA_HEARTBEAT_BATCH_INTERVAL().key(), "1h");
    HARaftServer stalled = Mockito.mock(HARaftServer.class);
    Mockito.when(stalled.getSubmitTimeoutMs()).thenReturn(timeoutMs);
    Mockito.when(stalled.submitRequest(Mockito.any(), Mockito.anyLong()))
        .thenAnswer(
            invocation -> {
              Thread.sleep(invocation.<Long>getArgument(1));
              throw new CelebornRuntimeException("stalled", new TimeoutException("stalled"));
            });
    HeartbeatAggregator aggregator = new HeartbeatAggregator(stalled, conf);
    ExecutorService executor = Executors.newFixedThreadPool(callers);
    try {
      long startNs = System.nanoTime();
      List<Future<?>> results = new ArrayList<>();
      for (int i = 0; i < callers; i++) {
        String appId = "app-" + i;
        results.add(
            executor.submit(
                () ->
                    aggregator.submitAppLifecycle(
                        appId, ResourceProtos.ResourceRequest.getDefaultInstance())));
      }
      for (Future<?> result : results) {
        ExecutionException e = Assert.assertThrows(ExecutionException.class, result::get);
        Assert.assertTrue(e.toString(), HAHelper.isSubmitTimeout(e.getCause()));
      }
      long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
      // One after another they would take callers * timeoutMs.
      Assert.assertTrue("Took " + elapsedMs + " ms", elapsedMs < (callers - 1) * timeoutMs);
    } finally {
      executor.shutdownNow();
      aggregator.stop();
    }
  }

  @Test
  public void testTerminalHeartbeatIsReplicatedBeforeAppLost() throws Exception {
    Map<String, Long> counters = Collections.singletonMap("counter-a", 7L);
    Map<String, String> labels = Collections.singletonMap("env", "test");
    String appId = "app-terminal-then-lost";

    metaSystem.handleAppHeartbeat(
        appId,
        100,
        10,
        1,
        1,
        new HashMap<>(),
        new HashMap<>(),
        System.currentTimeMillis(),
        new HashMap<>(),
        Collections.singletonMap("counter-a", 3L),
        labels,
        UUID.randomUUID().toString() + "#1");
    metaSystem.handleTerminalAppHeartbeat(
        appId,
        0,
        0,
        0,
        0,
        new HashMap<>(),
        new HashMap<>(),
        System.currentTimeMillis(),
        new HashMap<>(),
        counters,
        labels,
        UUID.randomUUID().toString() + "#2");

    Assert.assertTrue(metaSystem.appHeartbeatTime.containsKey(appId));
    Assert.assertEquals(100, metaSystem.partitionTotalWritten.sum());
    InOrder inOrder = Mockito.inOrder(metricsSource);
    inOrder
        .verify(metricsSource)
        .updateApplicationMetrics(
            Mockito.eq(appId),
            Mockito.eq(labels),
            Mockito.anyMap(),
            Mockito.eq(Collections.singletonMap("counter-a", 3L)));
    inOrder
        .verify(metricsSource)
        .updateApplicationMetrics(
            Mockito.eq(appId), Mockito.eq(labels), Mockito.anyMap(), Mockito.eq(counters));

    metaSystem.handleAppLost(appId, UUID.randomUUID().toString() + "#3");
    Assert.assertFalse(metaSystem.appHeartbeatTime.containsKey(appId));
    inOrder.verify(metricsSource).removeApplicationMetrics(appId);
  }

  @Test
  public void testAppLostFlushesPendingAppHeartbeatFirst() throws Exception {
    // A buffered app heartbeat accepted before AppLost must be applied before the AppLost,
    // so the app is not resurrected by a heartbeat flushed afterwards.
    long time1 = System.currentTimeMillis();
    metaSystem.handleAppHeartbeat(
        "app-lost",
        100,
        10,
        1,
        1,
        new HashMap<>(),
        new HashMap<>(),
        time1,
        new HashMap<>(),
        new HashMap<>(),
        new HashMap<>(),
        UUID.randomUUID().toString() + "#1");
    metaSystem.handleAppLost("app-lost", UUID.randomUUID().toString() + "#2");

    Thread.sleep(2000);

    Assert.assertFalse(metaSystem.appHeartbeatTime.containsKey("app-lost"));
    // The pending heartbeat is flushed before AppLost, so its delta counters are not lost.
    Assert.assertEquals(100, metaSystem.partitionTotalWritten.sum());
  }

  @Test
  public void testWorkerLostAndRegisterWorkerFlushPendingWorkerHeartbeatFirst() throws Exception {
    String legacyRegistrationId = "";
    metaSystem.handleRegisterWorker(
        "host1",
        1,
        2,
        3,
        4,
        5,
        "networkLocation1",
        new HashMap<>(),
        new HashMap<>(),
        legacyRegistrationId,
        UUID.randomUUID().toString() + "#1");
    Thread.sleep(2000);
    Assert.assertEquals(1, metaSystem.workersMap.size());

    // A stale buffered heartbeat followed by WorkerLost and RegisterWorker for the same
    // worker: the heartbeat must be applied before the lifecycle requests, so it cannot
    // overwrite the freshly registered worker state.
    long staleTime = 1000L;
    metaSystem.handleWorkerHeartbeat(
        "host1",
        1,
        2,
        3,
        4,
        new HashMap<>(),
        new HashMap<>(),
        staleTime,
        false,
        WorkerStatus.normalWorkerStatus(),
        legacyRegistrationId,
        UUID.randomUUID().toString() + "#2");
    metaSystem.handleWorkerLost(
        "host1", 1, 2, 3, 4, legacyRegistrationId, UUID.randomUUID().toString() + "#3");
    metaSystem.handleRegisterWorker(
        "host1",
        1,
        2,
        3,
        4,
        5,
        "networkLocation1",
        new HashMap<>(),
        new HashMap<>(),
        legacyRegistrationId,
        UUID.randomUUID().toString() + "#4");

    Thread.sleep(2000);

    Assert.assertEquals(1, metaSystem.workersMap.size());
    WorkerInfo workerInfo = metaSystem.workersMap.values().iterator().next();
    Assert.assertTrue(
        "Stale heartbeat should not overwrite the registered worker state",
        workerInfo.lastHeartbeat() > staleTime);
  }

  @Test
  public void testBatchAndLossMatchTheCurrentRegistration() {
    String id = UUID.randomUUID().toString();
    WorkerStatus normal = WorkerStatus.normalWorkerStatus();
    WorkerStatus idle = new WorkerStatus(PbWorkerStatus.State.Idle_VALUE, 1L);
    metaSystem.handleRegisterWorker(
        "host1", 1, 2, 3, 4, 5, "rack", new HashMap<>(), new HashMap<>(), "A", id + "#1");
    metaSystem.handleRegisterWorker(
        "host1", 1, 2, 3, 4, 5, "rack", new HashMap<>(), new HashMap<>(), "B", id + "#2");
    WorkerInfo current = metaSystem.workersMap.get("host1:1:2:3:4");
    Assert.assertEquals("B", current.registrationId());
    UserIdentifier user = new UserIdentifier("tenant", "user");
    ResourceConsumption usage = new ResourceConsumption(123L, 1L, 0L, 0L, null, 0L, 0L, 0L, 0L);
    metaSystem.handleWorkerHeartbeat(
        "host1",
        1,
        2,
        3,
        4,
        new HashMap<>(),
        Collections.singletonMap(user, usage),
        100L,
        false,
        idle,
        "B",
        id + "#3");
    metaSystem.handleWorkerHeartbeat(
        "host1", 1, 2, 3, 4, new HashMap<>(), new HashMap<>(), 101L, true, normal, "A", id + "#4");
    metaSystem.handleWorkerLost("host1", 1, 2, 3, 4, "A", id + "#5");
    Assert.assertSame(current, metaSystem.workersMap.get(current.toUniqueId()));
    Assert.assertEquals(100L, current.lastHeartbeat());

    ratisServer.submitRequest(
        ResourceProtos.ResourceRequest.newBuilder()
            .setCmdType(ResourceProtos.Type.BatchHeartbeat)
            .setRequestId(id + "#6")
            .setBatchHeartbeatRequest(
                ResourceProtos.BatchHeartbeatRequest.newBuilder()
                    .addWorkerHeartbeats(
                        ResourceProtos.WorkerHeartbeatRequest.newBuilder()
                            .setHost("host1")
                            .setRpcPort(1)
                            .setPushPort(2)
                            .setFetchPort(3)
                            .setReplicatePort(4)
                            .setRegistrationId("A")
                            .setHighWorkload(true)
                            .setTime(102L)))
            .build());
    Assert.assertEquals(100L, current.lastHeartbeat());
    Assert.assertEquals(idle, current.getWorkerStatus());
    Assert.assertFalse(current.isHighWorkLoad());
    metaSystem.handleWorkerEvent(
        WorkerEventType.Recommission_VALUE, Collections.singletonList(current), id + "#7");
    metaSystem.handleRegisterWorker(
        "host1", 1, 2, 3, 4, 5, "rack", new HashMap<>(), new HashMap<>(), "B", id + "#8");
    Assert.assertSame(current, metaSystem.workersMap.get(current.toUniqueId()));
    Assert.assertTrue(metaSystem.workerEventInfos.containsKey(current));
    Assert.assertEquals(usage, current.userResourceConsumption().get(user));
    Assert.assertEquals(idle, current.getWorkerStatus());
    metaSystem.handleWorkerLost("host1", 1, 2, 3, 4, "B", id + "#9");
    Assert.assertTrue(metaSystem.workersMap.isEmpty());
  }

  private long lastAppliedIndex() {
    return ratisServer.getMasterStateMachine().getLastAppliedTermIndex().getIndex();
  }
}
