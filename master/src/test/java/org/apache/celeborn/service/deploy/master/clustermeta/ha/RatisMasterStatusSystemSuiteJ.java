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

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import scala.Tuple2;

import com.google.common.collect.Lists;
import org.apache.ratis.protocol.TransferLeadershipRequest;
import org.apache.ratis.rpc.CallId;
import org.apache.ratis.util.LifeCycle;
import org.junit.*;
import org.mockito.Mockito;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.client.MasterClient;
import org.apache.celeborn.common.client.MasterNotLeaderException;
import org.apache.celeborn.common.exception.CelebornRuntimeException;
import org.apache.celeborn.common.identity.UserIdentifier;
import org.apache.celeborn.common.meta.ApplicationMeta;
import org.apache.celeborn.common.meta.DiskInfo;
import org.apache.celeborn.common.meta.WorkerInfo;
import org.apache.celeborn.common.meta.WorkerStatus;
import org.apache.celeborn.common.metrics.WorkerStats;
import org.apache.celeborn.common.metrics.source.NamedGauge;
import org.apache.celeborn.common.network.CelebornRackResolver;
import org.apache.celeborn.common.network.sasl.SaslCredentials;
import org.apache.celeborn.common.network.sasl.SaslTestBase;
import org.apache.celeborn.common.network.sasl.SecretRegistry;
import org.apache.celeborn.common.network.sasl.registration.RegistrationClientBootstrap;
import org.apache.celeborn.common.network.sasl.registration.RegistrationInfo;
import org.apache.celeborn.common.network.sasl.registration.RegistrationServerBootstrap;
import org.apache.celeborn.common.network.util.TransportConf;
import org.apache.celeborn.common.protocol.PbPendingScaleOperation;
import org.apache.celeborn.common.protocol.PbScaleCheckpoint;
import org.apache.celeborn.common.protocol.PbScaleOperation;
import org.apache.celeborn.common.protocol.PbScaleWorkerMembership;
import org.apache.celeborn.common.protocol.PbWorkerEventResponse;
import org.apache.celeborn.common.protocol.PbWorkerStatus;
import org.apache.celeborn.common.protocol.WorkerEventType;
import org.apache.celeborn.common.quota.ResourceConsumption;
import org.apache.celeborn.common.rpc.RpcAddress;
import org.apache.celeborn.common.rpc.RpcEndpointAddress;
import org.apache.celeborn.common.rpc.RpcEndpointRef;
import org.apache.celeborn.common.rpc.RpcEnv;
import org.apache.celeborn.common.rpc.netty.NettyRpcEndpointRef;
import org.apache.celeborn.common.util.Utils;
import org.apache.celeborn.common.util.Utils$;
import org.apache.celeborn.service.deploy.master.ApplicationMetricsSource;
import org.apache.celeborn.service.deploy.master.MasterSecretRegistryImpl;
import org.apache.celeborn.service.deploy.master.clustermeta.AbstractMetaManager;
import org.apache.celeborn.service.deploy.master.clustermeta.MetaUtil;
import org.apache.celeborn.service.deploy.master.clustermeta.ResourceProtos;

public class RatisMasterStatusSystemSuiteJ {
  protected static HARaftServer RATISSERVER1 = null;
  protected static HARaftServer RATISSERVER2 = null;
  protected static HARaftServer RATISSERVER3 = null;
  protected static HAMasterMetaManager STATUSSYSTEM1 = null;
  protected static HAMasterMetaManager STATUSSYSTEM2 = null;
  protected static HAMasterMetaManager STATUSSYSTEM3 = null;

  private static final RpcEndpointRef dummyRef =
      new NettyRpcEndpointRef(
          new CelebornConf(), RpcEndpointAddress.apply("localhost", 111, "dummy"), null);

  protected static RpcEnv mockRpcEnv = Mockito.mock(RpcEnv.class);
  protected static RpcEndpointRef mockRpcEndpoint = Mockito.mock(RpcEndpointRef.class);

  @BeforeClass
  public static void init() throws Exception {
    resetRaftServer(
        configureServerConf(new CelebornConf(), 1),
        configureServerConf(new CelebornConf(), 2),
        configureServerConf(new CelebornConf(), 3),
        false);
  }

  private static void stopAllRaftServers() {
    if (RATISSERVER1 != null) {
      RATISSERVER1.stop();
    }
    if (RATISSERVER2 != null) {
      RATISSERVER2.stop();
    }
    if (RATISSERVER3 != null) {
      RATISSERVER3.stop();
    }
  }

  static CelebornConf configureServerConf(CelebornConf conf, int id) throws IOException {
    File tmpDir = File.createTempFile("celeborn-ratis" + id, "for-test-only");
    tmpDir.delete();
    tmpDir.mkdirs();
    conf.set(CelebornConf.HA_MASTER_RATIS_STORAGE_DIR().key(), tmpDir.getAbsolutePath());
    return conf;
  }

  public static void resetRaftServer(
      CelebornConf conf1, CelebornConf conf2, CelebornConf conf3, boolean sslEnabled)
      throws IOException, InterruptedException {
    resetRaftServer(conf1, conf2, conf3, sslEnabled, new ApplicationMetricsSource[3]);
  }

  public static void resetRaftServer(
      CelebornConf conf1,
      CelebornConf conf2,
      CelebornConf conf3,
      boolean sslEnabled,
      ApplicationMetricsSource[] metricsSources)
      throws IOException, InterruptedException {
    Mockito.when(mockRpcEnv.setupEndpointRef(Mockito.any(), Mockito.any()))
        .thenReturn(mockRpcEndpoint);
    when(mockRpcEnv.setupEndpointRef(any(), any())).thenReturn(dummyRef);

    stopAllRaftServers();

    int retryCount = 0;
    boolean serversStarted = false;

    while (!serversStarted) {
      try {
        // Re-point each server to a fresh storage directory on retry. Ratis releases the storage
        // directory lock asynchronously on close(), so a failed attempt (e.g. a random ratis port
        // collision) can leave the previous directory locked. Reusing the same directory on retry
        // then fails with "directory is already locked"; allocating a clean directory each time
        // avoids contending for a lock that has not been released yet. Skip this on the first
        // attempt: callers already configure a fresh directory when building conf1/2/3, so
        // reconfiguring here would orphan that just-created (empty) directory.
        if (retryCount > 0) {
          configureServerConf(conf1, 1);
          configureServerConf(conf2, 2);
          configureServerConf(conf3, 3);
        }

        STATUSSYSTEM1 = newStatusSystem(conf1, metricsSources[0]);
        STATUSSYSTEM2 = newStatusSystem(conf2, metricsSources[1]);
        STATUSSYSTEM3 = newStatusSystem(conf3, metricsSources[2]);

        MetaHandler handler1 = new MetaHandler(STATUSSYSTEM1);
        MetaHandler handler2 = new MetaHandler(STATUSSYSTEM2);
        MetaHandler handler3 = new MetaHandler(STATUSSYSTEM3);

        String id1 = UUID.randomUUID().toString();
        String id2 = UUID.randomUUID().toString();
        String id3 = UUID.randomUUID().toString();

        int ratisPort1 =
            Utils$.MODULE$.selectRandomInt(1024, Utils$.MODULE$.MAX_SELECTABLE_PORT() - 2);
        int ratisPort2 = ratisPort1 + 1;
        int ratisPort3 = ratisPort2 + 1;

        MasterNode masterNode1 =
            new MasterNode.Builder()
                .setHost(Utils.localHostName(conf1))
                .setRatisPort(ratisPort1)
                .setRpcPort(ratisPort1)
                .setInternalRpcPort(ratisPort1)
                .setSslEnabled(sslEnabled)
                .setNodeId(id1)
                .build();
        MasterNode masterNode2 =
            new MasterNode.Builder()
                .setHost(Utils.localHostName(conf2))
                .setRatisPort(ratisPort2)
                .setRpcPort(ratisPort2)
                .setInternalRpcPort(ratisPort2)
                .setSslEnabled(sslEnabled)
                .setNodeId(id2)
                .build();
        MasterNode masterNode3 =
            new MasterNode.Builder()
                .setHost(Utils.localHostName(conf3))
                .setRatisPort(ratisPort3)
                .setRpcPort(ratisPort3)
                .setInternalRpcPort(ratisPort3)
                .setSslEnabled(sslEnabled)
                .setNodeId(id3)
                .build();

        List<MasterNode> peersForNode1 = Arrays.asList(masterNode2, masterNode3);
        List<MasterNode> peersForNode2 = Arrays.asList(masterNode1, masterNode3);
        List<MasterNode> peersForNode3 = Arrays.asList(masterNode1, masterNode2);

        RATISSERVER1 =
            HARaftServer.newMasterRatisServer(handler1, conf1, masterNode1, peersForNode1);
        RATISSERVER2 =
            HARaftServer.newMasterRatisServer(handler2, conf2, masterNode2, peersForNode2);
        RATISSERVER3 =
            HARaftServer.newMasterRatisServer(handler3, conf3, masterNode3, peersForNode3);

        STATUSSYSTEM1.setRatisServer(RATISSERVER1);
        STATUSSYSTEM2.setRatisServer(RATISSERVER2);
        STATUSSYSTEM3.setRatisServer(RATISSERVER3);

        RATISSERVER1.start();
        RATISSERVER2.start();
        RATISSERVER3.start();
        Thread.sleep(15 * 1000);
        serversStarted = true;
      } catch (Exception e) {
        stopAllRaftServers();
        retryCount += 1;
        if (retryCount == 3) {
          throw e;
        }
      }
    }
  }

  private static HAMasterMetaManager newStatusSystem(
      CelebornConf conf, ApplicationMetricsSource metricsSource) {
    return new HAMasterMetaManager(mockRpcEnv, conf, new CelebornRackResolver(conf), metricsSource);
  }

  @Test
  public void testLeaderAvailable() {
    boolean hasLeader =
        RATISSERVER1.isLeader() || RATISSERVER2.isLeader() || RATISSERVER3.isLeader();
    Assert.assertTrue(hasLeader);

    // Check if the rpc endpoint and internal rpc endpoint of the leader is as expected.

    HARaftServer leader =
        RATISSERVER1.isLeader()
            ? RATISSERVER1
            : (RATISSERVER2.isLeader() ? RATISSERVER2 : RATISSERVER3);
    // one of them must be the follower given the three servers we have
    HARaftServer follower = RATISSERVER1.isLeader() ? RATISSERVER2 : RATISSERVER1;

    // This is expected to be false, but as a side effect, updates getCachedLeaderPeerRpcEndpoint
    boolean isFollowerCurrentLeader = follower.isLeader();
    Assert.assertFalse(isFollowerCurrentLeader);

    Optional<HARaftServer.LeaderPeerEndpoints> cachedLeaderPeerRpcEndpoint =
        follower.getCachedLeaderPeerRpcEndpoint();

    Assert.assertTrue(cachedLeaderPeerRpcEndpoint.isPresent());

    Tuple2<String, String> rpcEndpointsPair = cachedLeaderPeerRpcEndpoint.get().rpcEndpoints;
    Tuple2<String, String> rpcInternalEndpointsPair =
        cachedLeaderPeerRpcEndpoint.get().rpcInternalEndpoints;

    // rpc endpoint may use custom host name then this ut need check ever ip/host
    Assert.assertTrue(
        leader.getRpcEndpoint().equals(rpcEndpointsPair._1)
            || leader.getRpcEndpoint().equals(rpcEndpointsPair._2));
    Assert.assertTrue(
        leader.getInternalRpcEndpoint().equals(rpcInternalEndpointsPair._1)
            || leader.getRpcEndpoint().equals(rpcInternalEndpointsPair._2));
  }

  private static final String HOSTNAME1 = "host1";
  private static final int RPCPORT1 = 1111;
  private static final int PUSHPORT1 = 1112;
  private static final int FETCHPORT1 = 1113;
  private static final int REPLICATEPORT1 = 1114;
  private static final int INTERNALPORT1 = 1115;
  private static final String NETWORK_LOCATION1 = "networkLocation1";
  private static final Map<String, DiskInfo> disks1 = new HashMap<>();
  private static final Map<UserIdentifier, ResourceConsumption> userResourceConsumption1 =
      new HashMap<>();

  private static final String HOSTNAME2 = "host2";
  private static final int RPCPORT2 = 2111;
  private static final int PUSHPORT2 = 2112;
  private static final int FETCHPORT2 = 2113;
  private static final int REPLICATEPORT2 = 2114;
  private static final int INTERNALPORT2 = 2115;
  private static final String NETWORK_LOCATION2 = "networkLocation2";
  private static final Map<String, DiskInfo> disks2 = new HashMap<>();
  private static final Map<UserIdentifier, ResourceConsumption> userResourceConsumption2 =
      new HashMap<>();

  private static final String HOSTNAME3 = "host3";
  private static final int RPCPORT3 = 3111;
  private static final int PUSHPORT3 = 3112;
  private static final int FETCHPORT3 = 3113;
  private static final int REPLICATEPORT3 = 3114;
  private static final int INTERNALPORT3 = 3115;
  private static final String NETWORK_LOCATION3 = "networkLocation3";
  private static final Map<String, DiskInfo> disks3 = new HashMap<>();
  private static final Map<UserIdentifier, ResourceConsumption> userResourceConsumption3 =
      new HashMap<>();

  private final AtomicLong callerId = new AtomicLong();
  private static final String APPID1 = "appId1";
  private static final int SHUFFLEID1 = 1;
  private static final String SHUFFLEKEY1 = APPID1 + "-" + SHUFFLEID1;
  private static final String POLICY1 = "ShufflePartitionsFallbackPolicy";
  private static final String POLICY2 = "QuotaFallbackPolicy";
  private static final WorkerStatus workerStatus = WorkerStatus.normalWorkerStatus();

  private String getNewReqeustId() {
    return MasterClient.encodeRequestId(UUID.randomUUID().toString(), callerId.incrementAndGet());
  }

  public HAMasterMetaManager pickLeaderStatusSystem() {
    if (RATISSERVER1.isLeader()) {
      return STATUSSYSTEM1;
    }
    if (RATISSERVER2.isLeader()) {
      return STATUSSYSTEM2;
    }
    if (RATISSERVER3.isLeader()) {
      return STATUSSYSTEM3;
    }
    return null;
  }

  private void stopNoneLeaderRaftServer(HARaftServer... raftServers) {
    for (HARaftServer raftServer : raftServers) {
      if (!raftServer.isLeader()) {
        raftServer.stop();
      }
    }
  }

  @Test
  public void testScaleCheckpointSurvivesLeaderChangeAndRejectsStaleTerm() throws Exception {
    HAMasterMetaManager leader = pickLeaderStatusSystem();
    assertNotNull(leader);
    long oldTerm = leader.getRatisServer().getReadyLeaderTerm();
    assertTrue(oldTerm >= 0);
    PbScaleCheckpoint before = leader.getScaleCheckpoint();
    PbScaleCheckpoint compensated =
        before
            .toBuilder()
            .setWorkloadUid("workload")
            .setAccountedExclWorkerCnt(1)
            .setConfirmedWorkerMembership(
                PbScaleWorkerMembership.newBuilder().addAllWorkerIndices(Arrays.asList(0, 1)))
            .build();
    assertTrue(
        leader.handleCompareAndSetScaleCheckpoint(oldTerm, before.getRevision(), compensated));

    HAMasterMetaManager next = leader == STATUSSYSTEM1 ? STATUSSYSTEM2 : STATUSSYSTEM1;
    transferLeadership(leader.getRatisServer(), next.getRatisServer());
    PbScaleCheckpoint restored = next.getScaleCheckpoint();
    assertEquals(compensated.toBuilder().setRevision(before.getRevision() + 1).build(), restored);
    assertFalse(next.handleCompareAndSetScaleCheckpoint(oldTerm, restored.getRevision(), before));
    long newTerm = next.getRatisServer().getReadyLeaderTerm();
    assertTrue(newTerm > oldTerm);
    assertFalse(next.handleCompareAndSetScaleCheckpoint(newTerm, before.getRevision(), before));
    assertEquals(restored, next.getScaleCheckpoint());
    assertTrue(next.handleCompareAndSetScaleCheckpoint(newTerm, restored.getRevision(), before));
    PbScaleCheckpoint cleared = before.toBuilder().setRevision(restored.getRevision() + 1).build();
    waitFor(
        () ->
            Arrays.asList(STATUSSYSTEM1, STATUSSYSTEM2, STATUSSYSTEM3).stream()
                .allMatch(replica -> cleared.equals(replica.getScaleCheckpoint())),
        "the new leader's checkpoint on every master");
  }

  @Test
  public void testConcurrentApplicationRegistrationSurvivesLeaderChange() throws Exception {
    HAMasterMetaManager leader = pickLeaderStatusSystem();
    assertNotNull(leader);
    String appId = "registration-race-" + UUID.randomUUID();
    CyclicBarrier start = new CyclicBarrier(2);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    List<Future<Boolean>> registrations = new ArrayList<>();
    try {
      for (String secret : Arrays.asList("first-secret", "second-secret")) {
        registrations.add(
            executor.submit(
                () -> {
                  start.await(10, TimeUnit.SECONDS);
                  try {
                    leader.handleApplicationMeta(new ApplicationMeta(appId, secret));
                    return true;
                  } catch (CelebornRuntimeException e) {
                    assertTrue(e.getMessage(), e.getMessage().contains("already registered"));
                    return false;
                  }
                }));
      }
      boolean first = registrations.get(0).get(30, TimeUnit.SECONDS);
      boolean second = registrations.get(1).get(30, TimeUnit.SECONDS);
      assertTrue("Exactly one registration must succeed", first ^ second);
      String secret = first ? "first-secret" : "second-secret";
      HAMasterMetaManager[] systems = {STATUSSYSTEM1, STATUSSYSTEM2, STATUSSYSTEM3};
      waitFor(
          () ->
              Arrays.stream(systems)
                  .allMatch(
                      s ->
                          s.applicationMetas.containsKey(appId)
                              && secret.equals(s.applicationMetas.get(appId).secret())),
          "the winning registration on every master");

      HAMasterMetaManager nextLeader = leader == STATUSSYSTEM1 ? STATUSSYSTEM2 : STATUSSYSTEM1;
      transferLeadership(leader.getRatisServer(), nextLeader.getRatisServer());
      for (String duplicateSecret : Arrays.asList(secret, "another-secret")) {
        ResourceProtos.ResourceResponse response =
            nextLeader
                .getRatisServer()
                .submitRequest(
                    ResourceProtos.ResourceRequest.newBuilder()
                        .setCmdType(ResourceProtos.Type.ApplicationMeta)
                        .setRequestId(getNewReqeustId())
                        .setApplicationMetaRequest(
                            ResourceProtos.ApplicationMetaRequest.newBuilder()
                                .setAppId(appId)
                                .setSecret(duplicateSecret))
                        .build());
        assertFalse(response.getSuccess());
        assertEquals(ResourceProtos.Status.ALREADY_EXISTS, response.getStatus());
        CelebornRuntimeException failure =
            assertThrows(
                CelebornRuntimeException.class,
                () ->
                    nextLeader.handleApplicationMeta(new ApplicationMeta(appId, duplicateSecret)));
        assertTrue(failure.getMessage().contains("already registered"));
      }
      // Rejections must neither replace the secret nor stop any replica from applying later writes.
      String nextAppId = appId + "-next";
      nextLeader.handleApplicationMeta(new ApplicationMeta(nextAppId, "next-secret"));
      waitFor(
          () -> Arrays.stream(systems).allMatch(s -> s.applicationMetas.containsKey(nextAppId)),
          "a registration after the rejected duplicates on every master");
      for (HAMasterMetaManager system : systems) {
        assertEquals(secret, system.applicationMetas.get(appId).secret());
      }
    } finally {
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testRaftSystemException() throws Exception {
    AbstractMetaManager statusSystem = pickLeaderStatusSystem();
    Assert.assertNotNull(statusSystem);
    try {
      stopNoneLeaderRaftServer(RATISSERVER1, RATISSERVER2, RATISSERVER3);
      statusSystem.handleRegisterWorker(
          HOSTNAME1,
          RPCPORT1,
          PUSHPORT1,
          FETCHPORT1,
          REPLICATEPORT1,
          INTERNALPORT1,
          NETWORK_LOCATION1,
          disks1,
          userResourceConsumption1,
          getNewReqeustId());
      fail();
    } catch (CelebornRuntimeException e) {
      Assert.assertTrue(true);
    } finally {
      init();
    }
  }

  @Test
  public void testHandleRegisterWorker() throws InterruptedException {
    AbstractMetaManager statusSystem = pickLeaderStatusSystem();
    Assert.assertNotNull(statusSystem);

    statusSystem.handleRegisterWorker(
        HOSTNAME1,
        RPCPORT1,
        PUSHPORT1,
        FETCHPORT1,
        REPLICATEPORT1,
        INTERNALPORT1,
        NETWORK_LOCATION1,
        disks1,
        userResourceConsumption1,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME2,
        RPCPORT2,
        PUSHPORT2,
        FETCHPORT2,
        REPLICATEPORT2,
        INTERNALPORT2,
        NETWORK_LOCATION2,
        disks2,
        userResourceConsumption2,
        0,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME3,
        RPCPORT3,
        PUSHPORT3,
        FETCHPORT3,
        REPLICATEPORT3,
        INTERNALPORT3,
        NETWORK_LOCATION3,
        disks3,
        userResourceConsumption3,
        7,
        getNewReqeustId());
    Thread.sleep(3000L);

    Assert.assertEquals(3, STATUSSYSTEM1.workersMap.size());
    Assert.assertEquals(3, STATUSSYSTEM2.workersMap.size());
    Assert.assertEquals(3, STATUSSYSTEM3.workersMap.size());

    Assert.assertEquals(3, STATUSSYSTEM1.availableWorkers.size());
    Assert.assertEquals(3, STATUSSYSTEM2.availableWorkers.size());
    Assert.assertEquals(3, STATUSSYSTEM3.availableWorkers.size());

    assertWorkers(STATUSSYSTEM1.workersMap.values());
    assertWorkers(STATUSSYSTEM2.workersMap.values());
    assertWorkers(STATUSSYSTEM3.workersMap.values());
  }

  private void assertWorkers(Collection<WorkerInfo> workerInfos) {
    Map<String, Integer> indices = new HashMap<>();
    for (WorkerInfo workerInfo : workerInfos) {
      assertWorker(workerInfo);
      indices.put(workerInfo.host(), workerInfo.workerIndex());
    }
    Assert.assertEquals(Integer.valueOf(-1), indices.get(HOSTNAME1));
    Assert.assertEquals(Integer.valueOf(0), indices.get(HOSTNAME2));
    Assert.assertEquals(Integer.valueOf(7), indices.get(HOSTNAME3));
  }

  private void assertWorker(WorkerInfo workerInfo) {
    Map<String, DiskInfo> diskInfos = workerInfo.diskInfos();
    Assert.assertEquals(96 * 1024 * 1024 * 1024L, diskInfos.get("disk1").totalSpace());
    Assert.assertEquals(96 * 1024 * 1024 * 1024L, diskInfos.get("disk2").totalSpace());
    Assert.assertEquals(96 * 1024 * 1024 * 1024L, diskInfos.get("disk3").totalSpace());
    Assert.assertEquals(96 * 1024 * 1024 * 1024L, diskInfos.get("disk4").totalSpace());
  }

  @Test
  public void testHandleWorkerExclude() throws InterruptedException {
    AbstractMetaManager statusSystem = pickLeaderStatusSystem();
    Assert.assertNotNull(statusSystem);

    WorkerInfo workerInfo1 =
        new WorkerInfo(
            HOSTNAME1,
            RPCPORT1,
            PUSHPORT1,
            FETCHPORT1,
            REPLICATEPORT1,
            INTERNALPORT1,
            disks1,
            userResourceConsumption1);
    WorkerInfo workerInfo2 =
        new WorkerInfo(
            HOSTNAME2,
            RPCPORT2,
            PUSHPORT2,
            FETCHPORT2,
            REPLICATEPORT2,
            INTERNALPORT2,
            disks2,
            userResourceConsumption2);

    statusSystem.handleRegisterWorker(
        workerInfo1.host(),
        workerInfo1.rpcPort(),
        workerInfo1.pushPort(),
        workerInfo1.fetchPort(),
        workerInfo1.replicatePort(),
        workerInfo1.internalPort(),
        workerInfo1.networkLocation(),
        workerInfo1.diskInfos(),
        workerInfo1.userResourceConsumption(),
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        workerInfo2.host(),
        workerInfo2.rpcPort(),
        workerInfo2.pushPort(),
        workerInfo2.fetchPort(),
        workerInfo2.replicatePort(),
        workerInfo2.internalPort(),
        workerInfo2.networkLocation(),
        workerInfo2.diskInfos(),
        workerInfo2.userResourceConsumption(),
        getNewReqeustId());

    statusSystem.handleWorkerExclude(
        Arrays.asList(workerInfo1, workerInfo2), Collections.emptyList(), getNewReqeustId());
    Thread.sleep(3000L);

    Assert.assertEquals(2, STATUSSYSTEM1.manuallyExcludedWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM2.manuallyExcludedWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM3.manuallyExcludedWorkers.size());

    Assert.assertEquals(0, STATUSSYSTEM1.availableWorkers.size());
    Assert.assertEquals(0, STATUSSYSTEM2.availableWorkers.size());
    Assert.assertEquals(0, STATUSSYSTEM3.availableWorkers.size());

    statusSystem.handleWorkerExclude(
        Collections.emptyList(), Collections.singletonList(workerInfo1), getNewReqeustId());
    Thread.sleep(3000L);

    Assert.assertEquals(1, STATUSSYSTEM1.manuallyExcludedWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM2.manuallyExcludedWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM3.manuallyExcludedWorkers.size());

    Assert.assertEquals(1, STATUSSYSTEM1.availableWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM2.availableWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM3.availableWorkers.size());
  }

  @Test
  public void testHandleWorkerLost() throws InterruptedException {
    AbstractMetaManager statusSystem = pickLeaderStatusSystem();
    Assert.assertNotNull(statusSystem);

    statusSystem.handleRegisterWorker(
        HOSTNAME1,
        RPCPORT1,
        PUSHPORT1,
        FETCHPORT1,
        REPLICATEPORT1,
        INTERNALPORT1,
        NETWORK_LOCATION1,
        disks1,
        userResourceConsumption1,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME2,
        RPCPORT2,
        PUSHPORT2,
        FETCHPORT2,
        REPLICATEPORT2,
        INTERNALPORT2,
        NETWORK_LOCATION2,
        disks2,
        userResourceConsumption2,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME3,
        RPCPORT3,
        PUSHPORT3,
        FETCHPORT3,
        REPLICATEPORT3,
        INTERNALPORT3,
        NETWORK_LOCATION3,
        disks3,
        userResourceConsumption3,
        getNewReqeustId());

    statusSystem.handleWorkerLost(
        HOSTNAME1, RPCPORT1, PUSHPORT1, FETCHPORT1, REPLICATEPORT1, getNewReqeustId());
    Thread.sleep(3000L);

    Assert.assertEquals(2, STATUSSYSTEM1.workersMap.size());
    Assert.assertEquals(2, STATUSSYSTEM2.workersMap.size());
    Assert.assertEquals(2, STATUSSYSTEM3.workersMap.size());

    Assert.assertEquals(2, STATUSSYSTEM1.availableWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM2.availableWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM3.availableWorkers.size());
  }

  @Test
  public void testHandleRequestSlots() {
    AbstractMetaManager statusSystem = pickLeaderStatusSystem();
    Assert.assertNotNull(statusSystem);

    statusSystem.handleRegisterWorker(
        HOSTNAME1,
        RPCPORT1,
        PUSHPORT1,
        FETCHPORT1,
        REPLICATEPORT1,
        INTERNALPORT1,
        NETWORK_LOCATION1,
        disks1,
        userResourceConsumption1,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME2,
        RPCPORT2,
        PUSHPORT2,
        FETCHPORT2,
        REPLICATEPORT2,
        INTERNALPORT2,
        NETWORK_LOCATION2,
        disks2,
        userResourceConsumption2,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME3,
        RPCPORT3,
        PUSHPORT3,
        FETCHPORT3,
        REPLICATEPORT3,
        INTERNALPORT3,
        NETWORK_LOCATION3,
        disks3,
        userResourceConsumption3,
        getNewReqeustId());

    WorkerInfo workerInfo1 =
        new WorkerInfo(
            HOSTNAME1,
            RPCPORT1,
            PUSHPORT1,
            FETCHPORT1,
            REPLICATEPORT1,
            INTERNALPORT1,
            disks1,
            userResourceConsumption1);
    WorkerInfo workerInfo2 =
        new WorkerInfo(
            HOSTNAME2,
            RPCPORT2,
            PUSHPORT2,
            FETCHPORT2,
            REPLICATEPORT2,
            INTERNALPORT2,
            disks2,
            userResourceConsumption2);
    WorkerInfo workerInfo3 =
        new WorkerInfo(
            HOSTNAME3,
            RPCPORT3,
            PUSHPORT3,
            FETCHPORT3,
            REPLICATEPORT3,
            INTERNALPORT3,
            disks3,
            userResourceConsumption3);

    Map<String, Map<String, Integer>> workersToAllocate = new HashMap<>();
    Map<String, Integer> allocation1 = new HashMap<>();
    allocation1.put("disk1", 15);
    Map<String, Integer> allocation2 = new HashMap<>();
    allocation2.put("disk2", 25);
    Map<String, Integer> allocation3 = new HashMap<>();
    allocation3.put("disk3", 35);
    workersToAllocate.put(workerInfo1.toUniqueId(), allocation1);
    workersToAllocate.put(workerInfo2.toUniqueId(), allocation2);
    workersToAllocate.put(workerInfo3.toUniqueId(), allocation3);

    statusSystem.handleRequestSlots(SHUFFLEKEY1, HOSTNAME1, workersToAllocate, getNewReqeustId());

    // Do not update diskinfo's activeslots

    Assert.assertEquals(
        0,
        statusSystem.workersMap.values().stream()
            .filter(w -> w.host().equals(HOSTNAME1))
            .findFirst()
            .get()
            .usedSlots());
    Assert.assertEquals(
        0,
        statusSystem.workersMap.values().stream()
            .filter(w -> w.host().equals(HOSTNAME2))
            .findFirst()
            .get()
            .usedSlots());
    Assert.assertEquals(
        0,
        statusSystem.workersMap.values().stream()
            .filter(w -> w.host().equals(HOSTNAME3))
            .findFirst()
            .get()
            .usedSlots());
  }

  @Test
  public void testHandleReleaseSlots() throws InterruptedException {
    AbstractMetaManager statusSystem = pickLeaderStatusSystem();
    Assert.assertNotNull(statusSystem);

    statusSystem.handleRegisterWorker(
        HOSTNAME1,
        RPCPORT1,
        PUSHPORT1,
        FETCHPORT1,
        REPLICATEPORT1,
        INTERNALPORT1,
        NETWORK_LOCATION1,
        disks1,
        userResourceConsumption1,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME2,
        RPCPORT2,
        PUSHPORT2,
        FETCHPORT2,
        REPLICATEPORT2,
        INTERNALPORT2,
        NETWORK_LOCATION3,
        disks2,
        userResourceConsumption2,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME3,
        RPCPORT3,
        PUSHPORT3,
        FETCHPORT3,
        REPLICATEPORT3,
        INTERNALPORT3,
        NETWORK_LOCATION3,
        disks3,
        userResourceConsumption3,
        getNewReqeustId());
    Thread.sleep(3000L);

    Assert.assertEquals(3, STATUSSYSTEM1.workersMap.size());
    Assert.assertEquals(3, STATUSSYSTEM2.workersMap.size());
    Assert.assertEquals(3, STATUSSYSTEM3.workersMap.size());

    Map<String, Map<String, Integer>> workersToAllocate = new HashMap<>();
    Map<String, Integer> allocations = new HashMap<>();
    allocations.put("disk1", 5);
    workersToAllocate.put(
        statusSystem.workersMap.values().stream()
            .filter(w -> w.host().equals(HOSTNAME1))
            .findFirst()
            .get()
            .toUniqueId(),
        allocations);
    workersToAllocate.put(
        statusSystem.workersMap.values().stream()
            .filter(w -> w.host().equals(HOSTNAME2))
            .findFirst()
            .get()
            .toUniqueId(),
        allocations);

    statusSystem.handleRequestSlots(SHUFFLEKEY1, HOSTNAME1, workersToAllocate, getNewReqeustId());
    Thread.sleep(3000L);

    // Do not update diskinfo's activeslots

    Assert.assertEquals(
        0,
        STATUSSYSTEM1.workersMap.values().stream()
            .filter(w -> w.host().equals(HOSTNAME1))
            .findFirst()
            .get()
            .usedSlots());
    Assert.assertEquals(
        0,
        STATUSSYSTEM2.workersMap.values().stream()
            .filter(w -> w.host().equals(HOSTNAME1))
            .findFirst()
            .get()
            .usedSlots());
    Assert.assertEquals(
        0,
        STATUSSYSTEM3.workersMap.values().stream()
            .filter(w -> w.host().equals(HOSTNAME1))
            .findFirst()
            .get()
            .usedSlots());
  }

  @Test
  public void testHandleAppLost() throws InterruptedException {
    AbstractMetaManager statusSystem = pickLeaderStatusSystem();
    Assert.assertNotNull(statusSystem);

    statusSystem.handleRegisterWorker(
        HOSTNAME1,
        RPCPORT1,
        PUSHPORT1,
        FETCHPORT1,
        REPLICATEPORT1,
        INTERNALPORT1,
        NETWORK_LOCATION1,
        disks1,
        userResourceConsumption1,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME2,
        RPCPORT2,
        PUSHPORT2,
        FETCHPORT2,
        REPLICATEPORT2,
        INTERNALPORT2,
        NETWORK_LOCATION2,
        disks2,
        userResourceConsumption2,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME3,
        RPCPORT3,
        PUSHPORT3,
        FETCHPORT3,
        REPLICATEPORT3,
        INTERNALPORT3,
        NETWORK_LOCATION3,
        disks3,
        userResourceConsumption3,
        getNewReqeustId());

    Thread.sleep(3000L);
    WorkerInfo workerInfo1 =
        new WorkerInfo(
            HOSTNAME1,
            RPCPORT1,
            PUSHPORT1,
            FETCHPORT1,
            REPLICATEPORT1,
            INTERNALPORT1,
            disks1,
            userResourceConsumption1);
    WorkerInfo workerInfo2 =
        new WorkerInfo(
            HOSTNAME2,
            RPCPORT2,
            PUSHPORT2,
            FETCHPORT2,
            REPLICATEPORT2,
            INTERNALPORT2,
            disks2,
            userResourceConsumption2);
    Map<String, Map<String, Integer>> workersToAllocate = new HashMap<>();
    Map<String, Integer> allocations = new HashMap<>();
    allocations.put("disk1", 5);
    workersToAllocate.put(workerInfo1.toUniqueId(), allocations);
    workersToAllocate.put(workerInfo2.toUniqueId(), allocations);

    statusSystem.handleRequestSlots(SHUFFLEKEY1, HOSTNAME1, workersToAllocate, getNewReqeustId());
    Thread.sleep(3000L);

    Assert.assertEquals(1, STATUSSYSTEM1.registeredAppAndShuffles.size());
    Assert.assertEquals(1, STATUSSYSTEM2.registeredAppAndShuffles.size());
    Assert.assertEquals(1, STATUSSYSTEM3.registeredAppAndShuffles.size());

    statusSystem.handleAppLost(APPID1, getNewReqeustId());
    Thread.sleep(3000L);

    Assert.assertTrue(STATUSSYSTEM1.registeredAppAndShuffles.isEmpty());
    Assert.assertTrue(STATUSSYSTEM2.registeredAppAndShuffles.isEmpty());
    Assert.assertTrue(STATUSSYSTEM3.registeredAppAndShuffles.isEmpty());
  }

  private static void waitFor(BooleanSupplier condition, String description)
      throws InterruptedException {
    long deadline = System.currentTimeMillis() + 30_000L;
    while (!condition.getAsBoolean()) {
      if (System.currentTimeMillis() > deadline) {
        fail("Timed out waiting for " + description);
      }
      Thread.sleep(100L);
    }
  }

  private static void transferLeadership(HARaftServer from, HARaftServer to) throws Exception {
    from.getServer()
        .transferLeadership(
            new TransferLeadershipRequest(
                from.getClientId(),
                from.getServer().getId(),
                from.getGroupId(),
                CallId.getAndIncrement(),
                to.getServer().getId(),
                30_000L));
    // The shared cluster must accept writes before the next test starts.
    waitFor(
        () -> {
          try {
            return to.isLeader()
                && to.getServer().getDivision(to.getGroupId()).getInfo().isLeaderReady();
          } catch (IOException e) {
            return false;
          }
        },
        "new leader to accept writes");
    // isLeader() trusts a cached LEADER role, so force a refresh on the old leader to make sure
    // it has observed the step-down (and fired its leadership listeners) before asserting.
    waitFor(
        () -> {
          from.updateServerRole();
          return !from.isLeader();
        },
        "old leader to observe step-down");
  }

  /** A freshly elected leader rejects writes until it has committed an entry in its term. */
  private static void submitWhenLeaderReady(Runnable submit) throws InterruptedException {
    waitFor(
        () -> {
          try {
            submit.run();
            return true;
          } catch (CelebornRuntimeException e) {
            return false;
          }
        },
        "new leader to accept writes");
  }

  @Test
  public void testWorkerStatsRemovedOnFormerLeaderAcrossLeadershipChanges() throws Exception {
    HARaftServer[] servers = {RATISSERVER1, RATISSERVER2, RATISSERVER3};
    HAMasterMetaManager[] systems = {STATUSSYSTEM1, STATUSSYSTEM2, STATUSSYSTEM3};
    int a = RATISSERVER1.isLeader() ? 0 : (RATISSERVER2.isLeader() ? 1 : 2);
    int b = (a + 1) % 3;
    WorkerInfo worker = new WorkerInfo(HOSTNAME1, RPCPORT1, PUSHPORT1, FETCHPORT1, REPLICATEPORT1);
    submitWhenLeaderReady(
        () ->
            systems[a].handleRegisterWorker(
                HOSTNAME1,
                RPCPORT1,
                PUSHPORT1,
                FETCHPORT1,
                REPLICATEPORT1,
                INTERNALPORT1,
                NETWORK_LOCATION1,
                disks1,
                userResourceConsumption1,
                getNewReqeustId()));
    waitFor(
        () -> Arrays.stream(systems).allMatch(s -> s.workerStats.containsKey(worker)),
        "worker registration on every master");

    AtomicReference<WorkerStats> statsRef = systems[a].workerStats.get(worker);
    WorkerStats stats = new WorkerStats(scala.collection.immutable.Map$.MODULE$.empty());
    statsRef.set(stats);
    assertNull("Observations must stay local", systems[b].workerStats.get(worker).get());

    transferLeadership(servers[a], servers[b]);
    submitWhenLeaderReady(
        () ->
            systems[b].handleWorkerLost(
                HOSTNAME1, RPCPORT1, PUSHPORT1, FETCHPORT1, REPLICATEPORT1, getNewReqeustId()));
    waitFor(
        () ->
            Arrays.stream(systems)
                .allMatch(
                    s ->
                        !s.workersMap.containsKey(worker.toUniqueId())
                            && !s.workerStats.containsKey(worker)),
        "worker loss and local cache cleanup on every master");
    transferLeadership(servers[b], servers[a]);
    statsRef.set(stats);
    assertFalse(systems[a].workersMap.containsKey(worker.toUniqueId()));
    assertFalse(
        "Old heartbeats must not restore stats on the returning leader",
        systems[a].workerStats.containsKey(worker));
  }

  private static final Map<String, String> CLIENT_LABELS =
      Collections.singletonMap("team", "data-eng");

  private void heartbeatWithGauge(HAMasterMetaManager leader, String appId, long value)
      throws InterruptedException {
    Map<String, Long> gauges = Collections.singletonMap("ClientActiveShuffleCount", value);
    submitWhenLeaderReady(
        () ->
            leader.handleAppHeartbeat(
                appId,
                1,
                1,
                1,
                1,
                new HashMap<>(),
                new HashMap<>(),
                System.currentTimeMillis(),
                gauges,
                new HashMap<>(),
                CLIENT_LABELS,
                getNewReqeustId()));
  }

  /** Sum of the client gauge across apps as exported by the source, or null if not exported. */
  private static Long exportedGauge(ApplicationMetricsSource source) {
    // Use one snapshot because application removal can empty the source between reads.
    scala.collection.immutable.List<NamedGauge<?>> gauges = source.gauges();
    if (gauges.isEmpty()) {
      return null;
    }
    return ((Number) gauges.head().gauge().getValue()).longValue();
  }

  private static void waitForAllMasters(ApplicationMetricsSource[] sources, Long expected)
      throws InterruptedException {
    waitFor(
        () -> Arrays.stream(sources).allMatch(s -> Objects.equals(exportedGauge(s), expected)),
        "all masters to export " + expected);
  }

  @Test
  public void testClientMetricsReplicatedAcrossLeadershipChanges() throws Exception {
    ApplicationMetricsSource[] sources = new ApplicationMetricsSource[3];
    try {
      CelebornConf metricsConf = new CelebornConf();
      metricsConf.set(CelebornConf.MASTER_CLIENT_METRICS_ENABLED().key(), "true");
      for (int i = 0; i < 3; i++) {
        sources[i] = new ApplicationMetricsSource(metricsConf);
      }
      resetRaftServer(
          configureServerConf(new CelebornConf(), 1),
          configureServerConf(new CelebornConf(), 2),
          configureServerConf(new CelebornConf(), 3),
          false,
          sources);
      HARaftServer[] servers = {RATISSERVER1, RATISSERVER2, RATISSERVER3};
      HAMasterMetaManager[] systems = {STATUSSYSTEM1, STATUSSYSTEM2, STATUSSYSTEM3};

      int a = RATISSERVER1.isLeader() ? 0 : (RATISSERVER2.isLeader() ? 1 : 2);
      int b = (a + 1) % 3;

      // A heartbeat reaching leader A is applied on every master.
      heartbeatWithGauge(systems[a], APPID1, 7);
      waitForAllMasters(sources, 7L);

      // Leadership moves to B; B's heartbeats keep every master, including A, up to date.
      transferLeadership(servers[a], servers[b]);
      heartbeatWithGauge(systems[b], APPID1, 5);
      waitForAllMasters(sources, 5L);

      // The app terminates on B: the replicated AppLost removes it from every master.
      submitWhenLeaderReady(() -> systems[b].handleAppLost(APPID1, getNewReqeustId()));
      waitForAllMasters(sources, null);

      // A becomes leader again: a late heartbeat from the terminated app stays ignored on every
      // master, while live apps are tracked.
      transferLeadership(servers[b], servers[a]);
      heartbeatWithGauge(systems[a], APPID1, 9);
      heartbeatWithGauge(systems[a], "appId2", 4);
      waitForAllMasters(sources, 4L);
    } finally {
      for (ApplicationMetricsSource source : sources) {
        if (source != null) {
          source.destroy();
        }
      }
      // Restart the shared cluster without the metrics sources.
      resetRaftServer(
          configureServerConf(new CelebornConf(), 1),
          configureServerConf(new CelebornConf(), 2),
          configureServerConf(new CelebornConf(), 3),
          false);
    }
  }

  @Test
  public void testHeartbeatDelayedPastRetentionIsClearedByNextAppLost() throws Exception {
    ApplicationMetricsSource[] sources = new ApplicationMetricsSource[3];
    try {
      CelebornConf metricsConf = new CelebornConf();
      metricsConf.set(CelebornConf.MASTER_CLIENT_METRICS_ENABLED().key(), "true");
      metricsConf.set(CelebornConf.MASTER_CLIENT_METRICS_REMOVED_APP_RETENTION().key(), "500ms");
      for (int i = 0; i < 3; i++) {
        sources[i] = new ApplicationMetricsSource(metricsConf);
      }
      resetRaftServer(
          configureServerConf(new CelebornConf(), 1),
          configureServerConf(new CelebornConf(), 2),
          configureServerConf(new CelebornConf(), 3),
          false,
          sources);
      HAMasterMetaManager[] systems = {STATUSSYSTEM1, STATUSSYSTEM2, STATUSSYSTEM3};
      HAMasterMetaManager leader = pickLeaderStatusSystem();

      heartbeatWithGauge(leader, APPID1, 7);
      waitForAllMasters(sources, 7L);
      submitWhenLeaderReady(() -> leader.handleAppLost(APPID1, getNewReqeustId()));
      waitForAllMasters(sources, null);

      // Once the removed-app retention has passed, a heartbeat that was delayed in flight is
      // no longer rejected and re-creates the series on every master.
      Thread.sleep(1_500L);
      heartbeatWithGauge(leader, APPID1, 3);
      waitForAllMasters(sources, 3L);

      // It cannot leak: the same entry puts the app back into appHeartbeatTime on every master,
      // so the leader's timeout checker will lose it again, which clears it everywhere.
      Assert.assertTrue(
          Arrays.stream(systems).allMatch(s -> s.appHeartbeatTime.containsKey(APPID1)));
      submitWhenLeaderReady(() -> leader.handleAppLost(APPID1, getNewReqeustId()));
      waitForAllMasters(sources, null);
    } finally {
      for (ApplicationMetricsSource source : sources) {
        if (source != null) {
          source.destroy();
        }
      }
      // Restart the shared cluster without the metrics sources.
      resetRaftServer(
          configureServerConf(new CelebornConf(), 1),
          configureServerConf(new CelebornConf(), 2),
          configureServerConf(new CelebornConf(), 3),
          false);
    }
  }

  /** A metrics source that fails on every call, to exercise the apply-path guardrails. */
  private static class FailingMetricsSource extends ApplicationMetricsSource {
    FailingMetricsSource(CelebornConf conf) {
      super(conf);
    }

    @Override
    public void updateApplicationMetrics(
        String appId,
        Map<String, String> metricLabels,
        Map<String, Long> gauges,
        Map<String, Long> counters) {
      throw new IllegalArgumentException("injected update failure");
    }

    @Override
    public void removeApplicationMetrics(String appId) {
      throw new IllegalStateException("injected remove failure");
    }
  }

  @Test
  public void testClientMetricsFailureDoesNotBreakRatisApply() throws Exception {
    ApplicationMetricsSource[] sources = new ApplicationMetricsSource[3];
    try {
      CelebornConf metricsConf = new CelebornConf();
      metricsConf.set(CelebornConf.MASTER_CLIENT_METRICS_ENABLED().key(), "true");
      for (int i = 0; i < 3; i++) {
        sources[i] = new FailingMetricsSource(metricsConf);
      }
      resetRaftServer(
          configureServerConf(new CelebornConf(), 1),
          configureServerConf(new CelebornConf(), 2),
          configureServerConf(new CelebornConf(), 3),
          false,
          sources);
      HAMasterMetaManager[] systems = {STATUSSYSTEM1, STATUSSYSTEM2, STATUSSYSTEM3};
      HAMasterMetaManager leader = pickLeaderStatusSystem();

      // An exception escaping the apply would terminate every master on the same entry.
      heartbeatWithGauge(leader, APPID1, 7);
      waitFor(
          () -> Arrays.stream(systems).allMatch(s -> s.appHeartbeatTime.containsKey(APPID1)),
          "heartbeat to be applied on every master");

      submitWhenLeaderReady(() -> leader.handleAppLost(APPID1, getNewReqeustId()));
      waitFor(
          () -> Arrays.stream(systems).noneMatch(s -> s.appHeartbeatTime.containsKey(APPID1)),
          "AppLost to be applied on every master");

      // The state machine keeps applying later entries.
      heartbeatWithGauge(leader, "appId2", 4);
      waitFor(
          () -> Arrays.stream(systems).allMatch(s -> s.appHeartbeatTime.containsKey("appId2")),
          "later heartbeat to be applied on every master");
    } finally {
      for (ApplicationMetricsSource source : sources) {
        if (source != null) {
          source.destroy();
        }
      }
      // Restart the shared cluster without the metrics sources.
      resetRaftServer(
          configureServerConf(new CelebornConf(), 1),
          configureServerConf(new CelebornConf(), 2),
          configureServerConf(new CelebornConf(), 3),
          false);
    }
  }

  @Test
  public void testHandleUnRegisterShuffle() throws InterruptedException {
    AbstractMetaManager statusSystem = pickLeaderStatusSystem();
    Assert.assertNotNull(statusSystem);

    statusSystem.handleRegisterWorker(
        HOSTNAME1,
        RPCPORT1,
        PUSHPORT1,
        FETCHPORT1,
        REPLICATEPORT1,
        INTERNALPORT1,
        NETWORK_LOCATION1,
        disks1,
        userResourceConsumption1,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME2,
        RPCPORT2,
        PUSHPORT2,
        FETCHPORT2,
        REPLICATEPORT2,
        INTERNALPORT2,
        NETWORK_LOCATION2,
        disks2,
        userResourceConsumption2,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME3,
        RPCPORT3,
        PUSHPORT3,
        FETCHPORT3,
        REPLICATEPORT3,
        INTERNALPORT3,
        NETWORK_LOCATION3,
        disks3,
        userResourceConsumption3,
        getNewReqeustId());

    WorkerInfo workerInfo1 =
        new WorkerInfo(
            HOSTNAME1,
            RPCPORT1,
            PUSHPORT1,
            FETCHPORT1,
            REPLICATEPORT1,
            INTERNALPORT1,
            disks1,
            userResourceConsumption1);
    WorkerInfo workerInfo2 =
        new WorkerInfo(
            HOSTNAME2,
            RPCPORT2,
            PUSHPORT2,
            FETCHPORT2,
            REPLICATEPORT2,
            INTERNALPORT2,
            disks2,
            userResourceConsumption2);

    Map<String, Map<String, Integer>> workersToAllocate = new HashMap<>();
    Map<String, Integer> allocations = new HashMap<>();
    allocations.put("disk1", 5);
    workersToAllocate.put(workerInfo1.toUniqueId(), allocations);
    workersToAllocate.put(workerInfo2.toUniqueId(), allocations);

    statusSystem.handleRequestSlots(SHUFFLEKEY1, HOSTNAME1, workersToAllocate, getNewReqeustId());
    Thread.sleep(3000L);

    Assert.assertEquals(1, STATUSSYSTEM1.registeredAppAndShuffles.size());
    Assert.assertEquals(1, STATUSSYSTEM2.registeredAppAndShuffles.size());
    Assert.assertEquals(1, STATUSSYSTEM3.registeredAppAndShuffles.size());

    statusSystem.handleUnRegisterShuffle(SHUFFLEKEY1, getNewReqeustId());
    Thread.sleep(3000L);

    Assert.assertTrue(STATUSSYSTEM1.registeredAppAndShuffles.isEmpty());
    Assert.assertTrue(STATUSSYSTEM2.registeredAppAndShuffles.isEmpty());
    Assert.assertTrue(STATUSSYSTEM3.registeredAppAndShuffles.isEmpty());
  }

  @Test
  public void testHandleBatchUnRegisterShuffle() throws InterruptedException {
    AbstractMetaManager statusSystem = pickLeaderStatusSystem();
    Assert.assertNotNull(statusSystem);

    statusSystem.handleRegisterWorker(
        HOSTNAME1,
        RPCPORT1,
        PUSHPORT1,
        FETCHPORT1,
        REPLICATEPORT1,
        INTERNALPORT1,
        NETWORK_LOCATION1,
        disks1,
        userResourceConsumption1,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME2,
        RPCPORT2,
        PUSHPORT2,
        FETCHPORT2,
        REPLICATEPORT2,
        INTERNALPORT2,
        NETWORK_LOCATION2,
        disks2,
        userResourceConsumption2,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME3,
        RPCPORT3,
        PUSHPORT3,
        FETCHPORT3,
        REPLICATEPORT3,
        INTERNALPORT3,
        NETWORK_LOCATION3,
        disks3,
        userResourceConsumption3,
        getNewReqeustId());

    WorkerInfo workerInfo1 =
        new WorkerInfo(
            HOSTNAME1,
            RPCPORT1,
            PUSHPORT1,
            FETCHPORT1,
            REPLICATEPORT1,
            INTERNALPORT1,
            disks1,
            userResourceConsumption1);
    WorkerInfo workerInfo2 =
        new WorkerInfo(
            HOSTNAME2,
            RPCPORT2,
            PUSHPORT2,
            FETCHPORT2,
            REPLICATEPORT2,
            INTERNALPORT2,
            disks2,
            userResourceConsumption2);

    Map<String, Map<String, Integer>> workersToAllocate = new HashMap<>();
    Map<String, Integer> allocations = new HashMap<>();
    allocations.put("disk1", 5);
    workersToAllocate.put(workerInfo1.toUniqueId(), allocations);
    workersToAllocate.put(workerInfo2.toUniqueId(), allocations);

    List<String> shuffleKeysAll = new ArrayList<>();
    for (int i = 1; i <= 4; i++) {
      String shuffleKey = APPID1 + "-" + i;
      shuffleKeysAll.add(shuffleKey);
      statusSystem.handleRequestSlots(shuffleKey, HOSTNAME1, workersToAllocate, getNewReqeustId());
    }

    Thread.sleep(3000L);

    Assert.assertEquals(4, STATUSSYSTEM1.registeredShuffleCount());
    Assert.assertEquals(4, STATUSSYSTEM2.registeredShuffleCount());
    Assert.assertEquals(4, STATUSSYSTEM3.registeredShuffleCount());

    List<String> shuffleKeys1 = new ArrayList<>();
    shuffleKeys1.add(shuffleKeysAll.get(0));

    statusSystem.handleBatchUnRegisterShuffles(shuffleKeys1, getNewReqeustId());
    Thread.sleep(3000L);
    Assert.assertEquals(3, STATUSSYSTEM1.registeredShuffleCount());
    Assert.assertEquals(3, STATUSSYSTEM2.registeredShuffleCount());
    Assert.assertEquals(3, STATUSSYSTEM3.registeredShuffleCount());

    statusSystem.handleBatchUnRegisterShuffles(shuffleKeysAll, getNewReqeustId());
    Thread.sleep(3000L);

    Assert.assertTrue(STATUSSYSTEM1.registeredShuffleCount() == 0);
    Assert.assertTrue(STATUSSYSTEM2.registeredShuffleCount() == 0);
    Assert.assertTrue(STATUSSYSTEM3.registeredShuffleCount() == 0);
  }

  @Test
  public void testHandleAppHeartbeat() throws InterruptedException {
    AbstractMetaManager statusSystem = pickLeaderStatusSystem();
    Assert.assertNotNull(statusSystem);

    long dummy = 1235L;
    statusSystem.handleAppHeartbeat(
        APPID1,
        1,
        1,
        1,
        1,
        new HashMap<>(),
        new HashMap<>(),
        dummy,
        Collections.emptyMap(),
        new HashMap<>(),
        Collections.emptyMap(),
        getNewReqeustId());
    Thread.sleep(3000L);
    Assert.assertEquals(Long.valueOf(dummy), STATUSSYSTEM1.appHeartbeatTime.get(APPID1));
    Assert.assertEquals(Long.valueOf(dummy), STATUSSYSTEM2.appHeartbeatTime.get(APPID1));
    Assert.assertEquals(Long.valueOf(dummy), STATUSSYSTEM3.appHeartbeatTime.get(APPID1));

    String appId2 = "app02";
    statusSystem.handleAppHeartbeat(
        appId2,
        1,
        1,
        2,
        2,
        new HashMap<>(),
        new HashMap<>(),
        dummy,
        Collections.emptyMap(),
        new HashMap<>(),
        Collections.emptyMap(),
        getNewReqeustId());
    Thread.sleep(3000L);

    Assert.assertEquals(Long.valueOf(dummy), STATUSSYSTEM1.appHeartbeatTime.get(appId2));
    Assert.assertEquals(Long.valueOf(dummy), STATUSSYSTEM2.appHeartbeatTime.get(appId2));
    Assert.assertEquals(Long.valueOf(dummy), STATUSSYSTEM3.appHeartbeatTime.get(appId2));

    Assert.assertEquals(2, STATUSSYSTEM1.appHeartbeatTime.size());
    Assert.assertEquals(2, STATUSSYSTEM2.appHeartbeatTime.size());
    Assert.assertEquals(2, STATUSSYSTEM3.appHeartbeatTime.size());
  }

  @Test
  public void testHandleWorkerHeartbeat() throws InterruptedException {
    AbstractMetaManager statusSystem = pickLeaderStatusSystem();
    Assert.assertNotNull(statusSystem);

    statusSystem.handleRegisterWorker(
        HOSTNAME1,
        RPCPORT1,
        PUSHPORT1,
        FETCHPORT1,
        REPLICATEPORT1,
        INTERNALPORT1,
        NETWORK_LOCATION1,
        disks1,
        userResourceConsumption1,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME2,
        RPCPORT2,
        PUSHPORT2,
        FETCHPORT2,
        REPLICATEPORT2,
        INTERNALPORT2,
        NETWORK_LOCATION2,
        disks2,
        userResourceConsumption2,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME3,
        RPCPORT3,
        PUSHPORT3,
        FETCHPORT3,
        REPLICATEPORT3,
        INTERNALPORT3,
        NETWORK_LOCATION3,
        disks3,
        userResourceConsumption3,
        getNewReqeustId());

    statusSystem.handleWorkerHeartbeat(
        HOSTNAME1,
        RPCPORT1,
        PUSHPORT1,
        FETCHPORT1,
        REPLICATEPORT1,
        new HashMap<>(),
        userResourceConsumption1,
        1,
        false,
        workerStatus,
        getNewReqeustId());
    Thread.sleep(3000L);

    Assert.assertEquals(1, STATUSSYSTEM1.excludedWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM2.excludedWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM3.excludedWorkers.size());

    Assert.assertEquals(3, STATUSSYSTEM1.workersMap.size());
    Assert.assertEquals(3, STATUSSYSTEM2.workersMap.size());
    Assert.assertEquals(3, STATUSSYSTEM3.workersMap.size());

    Assert.assertEquals(2, STATUSSYSTEM1.availableWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM2.availableWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM3.availableWorkers.size());

    statusSystem.handleWorkerHeartbeat(
        HOSTNAME2,
        RPCPORT2,
        PUSHPORT2,
        FETCHPORT2,
        REPLICATEPORT2,
        new HashMap<>(),
        userResourceConsumption2,
        1,
        false,
        workerStatus,
        getNewReqeustId());
    Thread.sleep(3000L);

    Assert.assertEquals(2, statusSystem.excludedWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM1.excludedWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM2.excludedWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM3.excludedWorkers.size());

    Assert.assertEquals(3, statusSystem.workersMap.size());
    Assert.assertEquals(3, STATUSSYSTEM1.workersMap.size());
    Assert.assertEquals(3, STATUSSYSTEM2.workersMap.size());
    Assert.assertEquals(3, STATUSSYSTEM3.workersMap.size());

    Assert.assertEquals(1, statusSystem.availableWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM1.availableWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM2.availableWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM3.availableWorkers.size());

    statusSystem.handleWorkerHeartbeat(
        HOSTNAME1,
        RPCPORT1,
        PUSHPORT1,
        FETCHPORT1,
        REPLICATEPORT1,
        disks1,
        userResourceConsumption1,
        1,
        false,
        workerStatus,
        getNewReqeustId());
    Thread.sleep(3000L);

    Assert.assertEquals(1, statusSystem.excludedWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM1.excludedWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM2.excludedWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM3.excludedWorkers.size());

    Assert.assertEquals(3, statusSystem.workersMap.size());
    Assert.assertEquals(3, STATUSSYSTEM1.workersMap.size());
    Assert.assertEquals(3, STATUSSYSTEM2.workersMap.size());
    Assert.assertEquals(3, STATUSSYSTEM3.workersMap.size());

    Assert.assertEquals(2, statusSystem.availableWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM1.availableWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM2.availableWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM3.availableWorkers.size());

    statusSystem.handleWorkerHeartbeat(
        HOSTNAME1,
        RPCPORT1,
        PUSHPORT1,
        FETCHPORT1,
        REPLICATEPORT1,
        disks1,
        userResourceConsumption1,
        1,
        true,
        workerStatus,
        getNewReqeustId());
    Thread.sleep(3000L);
    Assert.assertEquals(2, statusSystem.excludedWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM1.excludedWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM2.excludedWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM3.excludedWorkers.size());

    Assert.assertEquals(3, statusSystem.workersMap.size());
    Assert.assertEquals(3, STATUSSYSTEM1.workersMap.size());
    Assert.assertEquals(3, STATUSSYSTEM2.workersMap.size());
    Assert.assertEquals(3, STATUSSYSTEM3.workersMap.size());

    Assert.assertEquals(1, statusSystem.availableWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM1.availableWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM2.availableWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM3.availableWorkers.size());
  }

  @Test
  public void testAutoReleaseHighWorkLoadWorkers() throws InterruptedException, IOException {
    CelebornConf conf1 = new CelebornConf();
    conf1.set(CelebornConf.MASTER_AUTO_RELEASE_HIGH_WORKLOAD_WORKER_ENABLED(), true);
    conf1.set(CelebornConf.MASTER_AUTO_RELEASE_HIGH_WORKLOAD_WORKER_RATIO_THRESHOLD(), 0.8);
    CelebornConf conf2 = new CelebornConf();
    conf2.set(CelebornConf.MASTER_AUTO_RELEASE_HIGH_WORKLOAD_WORKER_ENABLED(), true);
    conf2.set(CelebornConf.MASTER_AUTO_RELEASE_HIGH_WORKLOAD_WORKER_RATIO_THRESHOLD(), 0.8);
    CelebornConf conf3 = new CelebornConf();
    conf3.set(CelebornConf.MASTER_AUTO_RELEASE_HIGH_WORKLOAD_WORKER_ENABLED(), true);
    conf3.set(CelebornConf.MASTER_AUTO_RELEASE_HIGH_WORKLOAD_WORKER_RATIO_THRESHOLD(), 0.8);

    try {
      resetRaftServer(
          configureServerConf(conf1, 1),
          configureServerConf(conf2, 2),
          configureServerConf(conf3, 3),
          false);

      AbstractMetaManager statusSystem = pickLeaderStatusSystem();
      Assert.assertNotNull(statusSystem);

      statusSystem.handleRegisterWorker(
          HOSTNAME1,
          RPCPORT1,
          PUSHPORT1,
          FETCHPORT1,
          REPLICATEPORT1,
          INTERNALPORT1,
          NETWORK_LOCATION1,
          disks1,
          userResourceConsumption1,
          getNewReqeustId());
      statusSystem.handleRegisterWorker(
          HOSTNAME2,
          RPCPORT2,
          PUSHPORT2,
          FETCHPORT2,
          REPLICATEPORT2,
          INTERNALPORT2,
          NETWORK_LOCATION2,
          disks2,
          userResourceConsumption2,
          getNewReqeustId());
      statusSystem.handleRegisterWorker(
          HOSTNAME3,
          RPCPORT3,
          PUSHPORT3,
          FETCHPORT3,
          REPLICATEPORT3,
          INTERNALPORT3,
          NETWORK_LOCATION3,
          disks3,
          userResourceConsumption3,
          getNewReqeustId());

      Thread.sleep(3000L);

      // worker2 and work3 are unhealthy
      statusSystem.handleWorkerHeartbeat(
          HOSTNAME2,
          RPCPORT2,
          PUSHPORT2,
          FETCHPORT2,
          REPLICATEPORT2,
          new HashMap<>(),
          userResourceConsumption2,
          1,
          false,
          workerStatus,
          getNewReqeustId());
      Thread.sleep(3000L);
      Assert.assertEquals(1, statusSystem.excludedWorkers.size());
      Assert.assertEquals(1, STATUSSYSTEM1.excludedWorkers.size());
      Assert.assertEquals(1, STATUSSYSTEM2.excludedWorkers.size());
      Assert.assertEquals(1, STATUSSYSTEM3.excludedWorkers.size());
      Assert.assertEquals(2, statusSystem.availableWorkers.size());
      Assert.assertEquals(2, STATUSSYSTEM1.availableWorkers.size());
      Assert.assertEquals(2, STATUSSYSTEM2.availableWorkers.size());
      Assert.assertEquals(2, STATUSSYSTEM3.availableWorkers.size());

      statusSystem.handleWorkerHeartbeat(
          HOSTNAME3,
          RPCPORT3,
          PUSHPORT3,
          FETCHPORT3,
          REPLICATEPORT3,
          new HashMap<>(),
          userResourceConsumption3,
          1,
          false,
          workerStatus,
          getNewReqeustId());
      Thread.sleep(3000L);
      Assert.assertEquals(2, statusSystem.excludedWorkers.size());
      Assert.assertEquals(2, STATUSSYSTEM1.excludedWorkers.size());
      Assert.assertEquals(2, STATUSSYSTEM2.excludedWorkers.size());
      Assert.assertEquals(2, STATUSSYSTEM3.excludedWorkers.size());
      Assert.assertEquals(1, statusSystem.availableWorkers.size());
      Assert.assertEquals(1, STATUSSYSTEM1.availableWorkers.size());
      Assert.assertEquals(1, STATUSSYSTEM2.availableWorkers.size());
      Assert.assertEquals(1, STATUSSYSTEM3.availableWorkers.size());

      // worker2 and work3 have high workload
      statusSystem.handleWorkerHeartbeat(
          HOSTNAME2,
          RPCPORT2,
          PUSHPORT2,
          FETCHPORT2,
          REPLICATEPORT2,
          disks2,
          userResourceConsumption2,
          1,
          false,
          workerStatus,
          getNewReqeustId());
      Thread.sleep(3000L);
      Assert.assertEquals(1, statusSystem.excludedWorkers.size());
      Assert.assertEquals(1, STATUSSYSTEM1.excludedWorkers.size());
      Assert.assertEquals(1, STATUSSYSTEM2.excludedWorkers.size());
      Assert.assertEquals(1, STATUSSYSTEM3.excludedWorkers.size());
      Assert.assertEquals(2, statusSystem.availableWorkers.size());
      Assert.assertEquals(2, STATUSSYSTEM1.availableWorkers.size());
      Assert.assertEquals(2, STATUSSYSTEM2.availableWorkers.size());
      Assert.assertEquals(2, STATUSSYSTEM3.availableWorkers.size());

      statusSystem.handleWorkerHeartbeat(
          HOSTNAME3,
          RPCPORT3,
          PUSHPORT3,
          FETCHPORT3,
          REPLICATEPORT3,
          disks3,
          userResourceConsumption3,
          1,
          false,
          workerStatus,
          getNewReqeustId());
      Thread.sleep(3000L);
      Assert.assertEquals(0, statusSystem.excludedWorkers.size());
      Assert.assertEquals(0, STATUSSYSTEM1.excludedWorkers.size());
      Assert.assertEquals(0, STATUSSYSTEM2.excludedWorkers.size());
      Assert.assertEquals(0, STATUSSYSTEM3.excludedWorkers.size());
      Assert.assertEquals(3, statusSystem.availableWorkers.size());
      Assert.assertEquals(3, STATUSSYSTEM1.availableWorkers.size());
      Assert.assertEquals(3, STATUSSYSTEM2.availableWorkers.size());
      Assert.assertEquals(3, STATUSSYSTEM3.availableWorkers.size());

      statusSystem.handleWorkerHeartbeat(
          HOSTNAME2,
          RPCPORT2,
          PUSHPORT2,
          FETCHPORT2,
          REPLICATEPORT2,
          disks2,
          userResourceConsumption2,
          1,
          true,
          workerStatus,
          getNewReqeustId());
      Thread.sleep(3000L);
      Assert.assertEquals(1, statusSystem.excludedWorkers.size());
      Assert.assertEquals(1, STATUSSYSTEM1.excludedWorkers.size());
      Assert.assertEquals(1, STATUSSYSTEM2.excludedWorkers.size());
      Assert.assertEquals(1, STATUSSYSTEM3.excludedWorkers.size());
      Assert.assertEquals(2, statusSystem.availableWorkers.size());
      Assert.assertEquals(2, STATUSSYSTEM1.availableWorkers.size());
      Assert.assertEquals(2, STATUSSYSTEM2.availableWorkers.size());
      Assert.assertEquals(2, STATUSSYSTEM3.availableWorkers.size());

      statusSystem.handleWorkerHeartbeat(
          HOSTNAME3,
          RPCPORT3,
          PUSHPORT3,
          FETCHPORT3,
          REPLICATEPORT3,
          disks3,
          userResourceConsumption3,
          1,
          true,
          workerStatus,
          getNewReqeustId());
      Thread.sleep(3000L);
      // release 2 workers with high workload
      Assert.assertEquals(0, statusSystem.excludedWorkers.size());
      Assert.assertEquals(0, STATUSSYSTEM1.excludedWorkers.size());
      Assert.assertEquals(0, STATUSSYSTEM2.excludedWorkers.size());
      Assert.assertEquals(0, STATUSSYSTEM3.excludedWorkers.size());
      Assert.assertEquals(3, statusSystem.availableWorkers.size());
      Assert.assertEquals(3, STATUSSYSTEM1.availableWorkers.size());
      Assert.assertEquals(3, STATUSSYSTEM2.availableWorkers.size());
      Assert.assertEquals(3, STATUSSYSTEM3.availableWorkers.size());

      // work2 has high workload and work3 is unhealthy
      statusSystem.handleWorkerHeartbeat(
          HOSTNAME2,
          RPCPORT2,
          PUSHPORT2,
          FETCHPORT2,
          REPLICATEPORT2,
          disks2,
          userResourceConsumption2,
          1,
          true,
          workerStatus,
          getNewReqeustId());
      Thread.sleep(3000L);
      Assert.assertEquals(1, statusSystem.excludedWorkers.size());
      Assert.assertEquals(1, STATUSSYSTEM1.excludedWorkers.size());
      Assert.assertEquals(1, STATUSSYSTEM2.excludedWorkers.size());
      Assert.assertEquals(1, STATUSSYSTEM3.excludedWorkers.size());
      Assert.assertEquals(2, statusSystem.availableWorkers.size());
      Assert.assertEquals(2, STATUSSYSTEM1.availableWorkers.size());
      Assert.assertEquals(2, STATUSSYSTEM2.availableWorkers.size());
      Assert.assertEquals(2, STATUSSYSTEM3.availableWorkers.size());

      statusSystem.handleWorkerHeartbeat(
          HOSTNAME3,
          RPCPORT3,
          PUSHPORT3,
          FETCHPORT3,
          REPLICATEPORT3,
          new HashMap<>(),
          userResourceConsumption3,
          1,
          false,
          workerStatus,
          getNewReqeustId());
      Thread.sleep(3000L);
      // release worker2
      Assert.assertEquals(1, statusSystem.excludedWorkers.size());
      Assert.assertEquals(1, STATUSSYSTEM1.excludedWorkers.size());
      Assert.assertEquals(1, STATUSSYSTEM2.excludedWorkers.size());
      Assert.assertEquals(1, STATUSSYSTEM3.excludedWorkers.size());
      Assert.assertEquals(2, statusSystem.availableWorkers.size());
      Assert.assertEquals(2, STATUSSYSTEM1.availableWorkers.size());
      Assert.assertEquals(2, STATUSSYSTEM2.availableWorkers.size());
      Assert.assertEquals(2, STATUSSYSTEM3.availableWorkers.size());

      statusSystem.handleWorkerHeartbeat(
          HOSTNAME2,
          RPCPORT2,
          PUSHPORT2,
          FETCHPORT2,
          REPLICATEPORT2,
          new HashMap<>(),
          userResourceConsumption2,
          1,
          true,
          workerStatus,
          getNewReqeustId());
      Thread.sleep(3000L);
      Assert.assertEquals(2, statusSystem.excludedWorkers.size());
      Assert.assertEquals(2, STATUSSYSTEM1.excludedWorkers.size());
      Assert.assertEquals(2, STATUSSYSTEM2.excludedWorkers.size());
      Assert.assertEquals(2, STATUSSYSTEM3.excludedWorkers.size());
      Assert.assertEquals(1, statusSystem.availableWorkers.size());
      Assert.assertEquals(1, STATUSSYSTEM1.availableWorkers.size());
      Assert.assertEquals(1, STATUSSYSTEM2.availableWorkers.size());
      Assert.assertEquals(1, STATUSSYSTEM3.availableWorkers.size());
    } catch (Exception e) {
      fail(e.getMessage());
    } finally {
      resetRaftServer(
          configureServerConf(new CelebornConf(), 1),
          configureServerConf(new CelebornConf(), 2),
          configureServerConf(new CelebornConf(), 3),
          false);
    }
  }

  @Before
  public void resetStatus() {
    STATUSSYSTEM1.registeredAppAndShuffles.clear();
    STATUSSYSTEM1.hostnameSet.clear();
    STATUSSYSTEM1.workersMap.clear();
    STATUSSYSTEM1.workerStats.clear();
    STATUSSYSTEM1.availableWorkers.clear();
    STATUSSYSTEM1.appHeartbeatTime.clear();
    STATUSSYSTEM1.excludedWorkers.clear();
    STATUSSYSTEM1.workerLostEvents.clear();

    STATUSSYSTEM2.registeredAppAndShuffles.clear();
    STATUSSYSTEM2.hostnameSet.clear();
    STATUSSYSTEM2.workersMap.clear();
    STATUSSYSTEM2.workerStats.clear();
    STATUSSYSTEM2.availableWorkers.clear();
    STATUSSYSTEM2.appHeartbeatTime.clear();
    STATUSSYSTEM2.excludedWorkers.clear();
    STATUSSYSTEM2.workerLostEvents.clear();

    STATUSSYSTEM3.registeredAppAndShuffles.clear();
    STATUSSYSTEM3.hostnameSet.clear();
    STATUSSYSTEM3.workersMap.clear();
    STATUSSYSTEM3.workerStats.clear();
    STATUSSYSTEM3.availableWorkers.clear();
    STATUSSYSTEM3.appHeartbeatTime.clear();
    STATUSSYSTEM3.excludedWorkers.clear();
    STATUSSYSTEM3.workerLostEvents.clear();

    disks1.clear();
    disks1.put(
        "disk1",
        new DiskInfo("disk1", 64 * 1024 * 1024 * 1024L, 100, 100, 0)
            .setTotalSpace(96 * 1024 * 1024 * 1024L));
    disks1.put(
        "disk2",
        new DiskInfo("disk2", 64 * 1024 * 1024 * 1024L, 100, 100, 0)
            .setTotalSpace(96 * 1024 * 1024 * 1024L));
    disks1.put(
        "disk3",
        new DiskInfo("disk3", 64 * 1024 * 1024 * 1024L, 100, 100, 0)
            .setTotalSpace(96 * 1024 * 1024 * 1024L));
    disks1.put(
        "disk4",
        new DiskInfo("disk4", 64 * 1024 * 1024 * 1024L, 100, 100, 0)
            .setTotalSpace(96 * 1024 * 1024 * 1024L));

    disks2.clear();
    disks2.put(
        "disk1",
        new DiskInfo("disk1", 64 * 1024 * 1024 * 1024L, 100, 100, 0)
            .setTotalSpace(96 * 1024 * 1024 * 1024L));
    disks2.put(
        "disk2",
        new DiskInfo("disk2", 64 * 1024 * 1024 * 1024L, 100, 100, 0)
            .setTotalSpace(96 * 1024 * 1024 * 1024L));
    disks2.put(
        "disk3",
        new DiskInfo("disk3", 64 * 1024 * 1024 * 1024L, 100, 100, 0)
            .setTotalSpace(96 * 1024 * 1024 * 1024L));
    disks2.put(
        "disk4",
        new DiskInfo("disk4", 64 * 1024 * 1024 * 1024L, 100, 100, 0)
            .setTotalSpace(96 * 1024 * 1024 * 1024L));

    disks3.clear();
    disks3.put(
        "disk1",
        new DiskInfo("disk1", 64 * 1024 * 1024 * 1024L, 100, 100, 0)
            .setTotalSpace(96 * 1024 * 1024 * 1024L));
    disks3.put(
        "disk2",
        new DiskInfo("disk2", 64 * 1024 * 1024 * 1024L, 100, 100, 0)
            .setTotalSpace(96 * 1024 * 1024 * 1024L));
    disks3.put(
        "disk3",
        new DiskInfo("disk3", 64 * 1024 * 1024 * 1024L, 100, 100, 0)
            .setTotalSpace(96 * 1024 * 1024 * 1024L));
    disks3.put(
        "disk4",
        new DiskInfo("disk4", 64 * 1024 * 1024 * 1024L, 100, 100, 0)
            .setTotalSpace(96 * 1024 * 1024 * 1024L));
  }

  @Test
  public void testHandleReportWorkerFailure() throws InterruptedException {
    AbstractMetaManager statusSystem = pickLeaderStatusSystem();
    Assert.assertNotNull(statusSystem);

    statusSystem.handleRegisterWorker(
        HOSTNAME1,
        RPCPORT1,
        PUSHPORT1,
        FETCHPORT1,
        REPLICATEPORT1,
        INTERNALPORT1,
        NETWORK_LOCATION1,
        disks1,
        userResourceConsumption1,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME2,
        RPCPORT2,
        PUSHPORT2,
        FETCHPORT2,
        REPLICATEPORT2,
        INTERNALPORT2,
        NETWORK_LOCATION2,
        disks2,
        userResourceConsumption2,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME3,
        RPCPORT3,
        PUSHPORT3,
        FETCHPORT3,
        REPLICATEPORT3,
        INTERNALPORT3,
        NETWORK_LOCATION3,
        disks3,
        userResourceConsumption3,
        getNewReqeustId());

    List<WorkerInfo> failedWorkers = new ArrayList<>();
    failedWorkers.add(
        new WorkerInfo(
            HOSTNAME1,
            RPCPORT1,
            PUSHPORT1,
            FETCHPORT1,
            REPLICATEPORT1,
            INTERNALPORT1,
            disks1,
            userResourceConsumption1));

    statusSystem.handleReportWorkerUnavailable(failedWorkers, getNewReqeustId());
    Thread.sleep(3000L);
    Assert.assertEquals(1, STATUSSYSTEM1.shutdownWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM2.shutdownWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM3.shutdownWorkers.size());
    Assert.assertEquals(0, STATUSSYSTEM1.excludedWorkers.size());
    Assert.assertEquals(0, STATUSSYSTEM2.excludedWorkers.size());
    Assert.assertEquals(0, STATUSSYSTEM3.excludedWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM1.availableWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM2.availableWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM3.availableWorkers.size());
  }

  @Test
  public void testHandleRemoveWorkersUnavailableInfo() throws InterruptedException {
    AbstractMetaManager statusSystem = pickLeaderStatusSystem();
    Assert.assertNotNull(statusSystem);

    statusSystem.handleRegisterWorker(
        HOSTNAME1,
        RPCPORT1,
        PUSHPORT1,
        FETCHPORT1,
        REPLICATEPORT1,
        INTERNALPORT1,
        NETWORK_LOCATION1,
        disks1,
        userResourceConsumption1,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME2,
        RPCPORT2,
        PUSHPORT2,
        FETCHPORT2,
        REPLICATEPORT2,
        INTERNALPORT2,
        NETWORK_LOCATION2,
        disks2,
        userResourceConsumption2,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME3,
        RPCPORT3,
        PUSHPORT3,
        FETCHPORT3,
        REPLICATEPORT3,
        INTERNALPORT3,
        NETWORK_LOCATION3,
        disks3,
        userResourceConsumption3,
        getNewReqeustId());

    WorkerInfo workerInfo1 =
        new WorkerInfo(
            HOSTNAME1,
            RPCPORT1,
            PUSHPORT1,
            FETCHPORT1,
            REPLICATEPORT1,
            INTERNALPORT1,
            disks1,
            userResourceConsumption1);

    List<WorkerInfo> unavailableWorkers = new ArrayList<>();
    unavailableWorkers.add(workerInfo1);

    statusSystem.handleWorkerLost(
        HOSTNAME1, RPCPORT1, PUSHPORT1, FETCHPORT1, REPLICATEPORT1, getNewReqeustId());
    statusSystem.handleReportWorkerUnavailable(unavailableWorkers, getNewReqeustId());

    Thread.sleep(3000L);
    Assert.assertEquals(2, STATUSSYSTEM1.workersMap.size());

    Assert.assertEquals(1, STATUSSYSTEM1.shutdownWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM2.shutdownWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM3.shutdownWorkers.size());

    Assert.assertEquals(1, STATUSSYSTEM1.lostWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM2.lostWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM3.lostWorkers.size());

    Assert.assertEquals(2, STATUSSYSTEM1.availableWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM2.availableWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM3.availableWorkers.size());

    statusSystem.handleRemoveWorkersUnavailableInfo(unavailableWorkers, getNewReqeustId());
    Thread.sleep(3000L);

    Assert.assertEquals(0, STATUSSYSTEM1.shutdownWorkers.size());
    Assert.assertEquals(0, STATUSSYSTEM2.shutdownWorkers.size());
    Assert.assertEquals(0, STATUSSYSTEM3.shutdownWorkers.size());

    Assert.assertEquals(0, STATUSSYSTEM1.lostWorkers.size());
    Assert.assertEquals(0, STATUSSYSTEM2.lostWorkers.size());
    Assert.assertEquals(0, STATUSSYSTEM3.lostWorkers.size());

    Assert.assertEquals(2, STATUSSYSTEM1.availableWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM2.availableWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM3.availableWorkers.size());
  }

  @Test
  public void testHandleUpdatePartitionSize() throws InterruptedException {
    AbstractMetaManager statusSystem = pickLeaderStatusSystem();
    Assert.assertNotNull(statusSystem);

    CelebornConf conf = new CelebornConf();
    statusSystem.partitionTotalWritten.reset();
    statusSystem.partitionTotalFileCount.reset();

    statusSystem.handleUpdatePartitionSize();
    Assert.assertEquals(statusSystem.estimatedPartitionSize, conf.initialEstimatedPartitionSize());

    Long dummy = 1235L;
    statusSystem.handleAppHeartbeat(
        APPID1,
        10000000000l,
        1,
        1,
        1,
        new HashMap<>(),
        new HashMap<>(),
        dummy,
        Collections.emptyMap(),
        new HashMap<>(),
        Collections.emptyMap(),
        getNewReqeustId());
    String appId2 = "app02";
    statusSystem.handleAppHeartbeat(
        appId2,
        1,
        1,
        2,
        2,
        new HashMap<>(),
        new HashMap<>(),
        dummy,
        Collections.emptyMap(),
        new HashMap<>(),
        Collections.emptyMap(),
        getNewReqeustId());

    // Max size
    statusSystem.handleUpdatePartitionSize();
    Assert.assertEquals(statusSystem.estimatedPartitionSize, conf.maxPartitionSizeToEstimate());

    statusSystem.handleAppHeartbeat(
        APPID1,
        1000000000l,
        1,
        1,
        1,
        new HashMap<>(),
        new HashMap<>(),
        dummy,
        Collections.emptyMap(),
        new HashMap<>(),
        Collections.emptyMap(),
        getNewReqeustId());
    statusSystem.handleAppHeartbeat(
        appId2,
        1,
        1,
        2,
        2,
        new HashMap<>(),
        new HashMap<>(),
        dummy,
        Collections.emptyMap(),
        new HashMap<>(),
        Collections.emptyMap(),
        getNewReqeustId());

    // Size between minEstimateSize -> maxEstimateSize
    statusSystem.handleUpdatePartitionSize();
    Assert.assertEquals(statusSystem.estimatedPartitionSize, 500000000);

    statusSystem.handleAppHeartbeat(
        APPID1,
        1000l,
        1,
        1,
        1,
        new HashMap<>(),
        new HashMap<>(),
        dummy,
        Collections.emptyMap(),
        new HashMap<>(),
        Collections.emptyMap(),
        getNewReqeustId());
    statusSystem.handleAppHeartbeat(
        appId2,
        1000l,
        1,
        2,
        2,
        new HashMap<>(),
        new HashMap<>(),
        dummy,
        Collections.emptyMap(),
        new HashMap<>(),
        Collections.emptyMap(),
        getNewReqeustId());

    // Min size
    statusSystem.handleUpdatePartitionSize();
    Assert.assertEquals(statusSystem.estimatedPartitionSize, conf.minPartitionSizeToEstimate());
  }

  @Test
  public void testHandleWorkerEvent() throws InterruptedException {
    AbstractMetaManager statusSystem = pickLeaderStatusSystem();
    Assert.assertNotNull(statusSystem);

    statusSystem.handleRegisterWorker(
        HOSTNAME1,
        RPCPORT1,
        PUSHPORT1,
        FETCHPORT1,
        REPLICATEPORT1,
        INTERNALPORT1,
        NETWORK_LOCATION1,
        disks1,
        userResourceConsumption1,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME2,
        RPCPORT2,
        PUSHPORT2,
        FETCHPORT2,
        REPLICATEPORT2,
        INTERNALPORT2,
        NETWORK_LOCATION2,
        disks2,
        userResourceConsumption2,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME3,
        RPCPORT3,
        PUSHPORT3,
        FETCHPORT3,
        REPLICATEPORT3,
        INTERNALPORT3,
        NETWORK_LOCATION3,
        disks3,
        userResourceConsumption3,
        getNewReqeustId());

    WorkerInfo workerInfo1 =
        WorkerInfo.fromUniqueId(
            HOSTNAME1 + ":" + RPCPORT1 + ":" + PUSHPORT1 + ":" + FETCHPORT1 + ":" + REPLICATEPORT1);
    WorkerInfo workerInfo2 =
        WorkerInfo.fromUniqueId(
            HOSTNAME2 + ":" + RPCPORT2 + ":" + PUSHPORT2 + ":" + FETCHPORT2 + ":" + REPLICATEPORT2);
    statusSystem.handleWorkerEvent(
        ResourceProtos.WorkerEventType.Decommission_VALUE,
        Lists.newArrayList(workerInfo1, workerInfo2),
        getNewReqeustId());

    Thread.sleep(3000L);
    Assert.assertEquals(2, STATUSSYSTEM1.workerEventInfos.size());
    Assert.assertEquals(2, STATUSSYSTEM2.workerEventInfos.size());
    Assert.assertEquals(2, STATUSSYSTEM3.workerEventInfos.size());

    Assert.assertEquals(1, STATUSSYSTEM1.availableWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM2.availableWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM3.availableWorkers.size());

    Assert.assertTrue(STATUSSYSTEM1.workerEventInfos.containsKey(workerInfo1));
    Assert.assertTrue(STATUSSYSTEM1.workerEventInfos.containsKey(workerInfo2));

    Assert.assertEquals(
        WorkerEventType.Decommission,
        STATUSSYSTEM1.workerEventInfos.get(workerInfo1).getEventType());

    statusSystem.handleWorkerEvent(
        ResourceProtos.WorkerEventType.None_VALUE,
        Lists.newArrayList(workerInfo1),
        getNewReqeustId());
    Thread.sleep(3000L);
    Assert.assertEquals(1, STATUSSYSTEM1.workerEventInfos.size());
    Assert.assertEquals(1, STATUSSYSTEM2.workerEventInfos.size());
    Assert.assertEquals(1, STATUSSYSTEM3.workerEventInfos.size());
    Assert.assertTrue(STATUSSYSTEM1.workerEventInfos.containsKey(workerInfo2));
    Assert.assertEquals(
        WorkerEventType.Decommission,
        STATUSSYSTEM1.workerEventInfos.get(workerInfo2).getEventType());

    Assert.assertEquals(2, STATUSSYSTEM1.availableWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM2.availableWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM3.availableWorkers.size());
  }

  @Test
  public void testPendingRemovalRejectsLateOperatorParkWithoutPartialUpdates() throws Exception {
    HAMasterMetaManager leader = pickLeaderStatusSystem();
    List<HAMasterMetaManager> replicas = Arrays.asList(STATUSSYSTEM1, STATUSSYSTEM2, STATUSSYSTEM3);
    WorkerInfo retained = new WorkerInfo("park-conflict-retained", 1, 2, 3, 4);
    WorkerInfo removed = new WorkerInfo("park-conflict-removed", 1, 2, 3, 4);
    List<WorkerInfo> workers = Arrays.asList(retained, removed);
    for (int index = 0; index < workers.size(); index++) {
      leader.handleRegisterWorker(
          workers.get(index).host(),
          1,
          2,
          3,
          4,
          5,
          NETWORK_LOCATION1,
          disks1,
          Collections.emptyMap(),
          index,
          getNewReqeustId());
    }
    long term = leader.getRatisServer().getReadyLeaderTerm();
    PbScaleCheckpoint before = leader.getScaleCheckpoint();
    PbScaleCheckpoint pending =
        before
            .toBuilder()
            .setPending(
                PbPendingScaleOperation.newBuilder()
                    .setOperation(PbScaleOperation.newBuilder().setExpectedWorkerReplicaNumber(1))
                    .setRemovesWorkerIndices(true))
            .build();
    assertTrue(leader.handleCompareAndSetScaleCheckpoint(term, before.getRevision(), pending));
    try {
      ResourceProtos.ResourceResponse response =
          leader
              .getRatisServer()
              .submitRequest(
                  ResourceProtos.ResourceRequest.newBuilder()
                      .setCmdType(ResourceProtos.Type.WorkerEvent)
                      .setRequestId(getNewReqeustId())
                      .setWorkerEventRequest(
                          ResourceProtos.WorkerEventRequest.newBuilder()
                              .setWorkerEventType(
                                  ResourceProtos.WorkerEventType.DecommissionThenIdle)
                              .addWorkerAddress(MetaUtil.infoToAddr(retained))
                              .addWorkerAddress(MetaUtil.infoToAddr(removed)))
                      .build());
      assertFalse(response.getSuccess());
      assertEquals(ResourceProtos.Status.STALE_SCALE_CHECKPOINT, response.getStatus());
      assertFalse(response.getMessage().isEmpty());
      PbWorkerEventResponse workerEventResponse =
          leader.handleWorkerEvent(
              WorkerEventType.DecommissionThenIdle_VALUE, workers, getNewReqeustId());
      assertFalse(workerEventResponse.getSuccess());
      assertEquals(response.getMessage(), workerEventResponse.getMessage());
      assertThrows(
          CelebornRuntimeException.class,
          () ->
              leader.handleWorkerEvent(
                  WorkerEventType.DecommissionThenIdle_VALUE, workers, "invalid"));
      for (WorkerInfo worker : workers) {
        assertFalse(leader.operatorParkedWorkers.contains(worker));
        assertFalse(leader.workerEventInfos.containsKey(worker));
      }
      assertTrue(leader.availableWorkers.contains(retained));
      leader.handleWorkerEvent(
          WorkerEventType.DecommissionThenIdle_VALUE,
          Collections.singletonList(retained),
          getNewReqeustId());
      waitFor(
          () ->
              replicas.stream()
                  .allMatch(replica -> replica.operatorParkedWorkers.contains(retained)),
          "a retained ordinal to be parked on every Master");
      for (HAMasterMetaManager replica : replicas) {
        assertFalse(replica.operatorParkedWorkers.contains(removed));
        assertFalse(replica.workerEventInfos.containsKey(removed));
      }
    } finally {
      leader.handleWorkerEvent(WorkerEventType.None_VALUE, workers, getNewReqeustId());
      long revision = leader.getScaleCheckpoint().getRevision();
      assertTrue(leader.handleCompareAndSetScaleCheckpoint(term, revision, before));
      waitFor(
          () ->
              replicas.stream()
                  .allMatch(replica -> replica.getScaleCheckpoint().getRevision() > revision),
          "the original membership to be restored on every Master");
    }
  }

  @Test
  public void testOperatorParkReplicatesAndSurvivesSnapshot() throws Exception {
    HAMasterMetaManager leader = pickLeaderStatusSystem();
    WorkerInfo worker = new WorkerInfo("operator-park-worker", 1, 2, 3, 4);
    List<WorkerInfo> workers = Collections.singletonList(worker);
    List<HAMasterMetaManager> replicas = Arrays.asList(STATUSSYSTEM1, STATUSSYSTEM2, STATUSSYSTEM3);
    leader.handleRegisterWorker(
        worker.host(),
        1,
        2,
        3,
        4,
        5,
        NETWORK_LOCATION1,
        disks1,
        Collections.emptyMap(),
        0,
        getNewReqeustId());
    leader.handleWorkerEvent(
        WorkerEventType.DecommissionThenIdle_VALUE, workers, getNewReqeustId());
    waitFor(
        () -> replicas.stream().allMatch(replica -> replica.operatorParkedWorkers.contains(worker)),
        "operator park on every Master");
    long now = System.currentTimeMillis();
    leader.handleWorkerHeartbeat(
        worker.host(),
        1,
        2,
        3,
        4,
        disks1,
        Collections.emptyMap(),
        now,
        false,
        new WorkerStatus(PbWorkerStatus.State.Idle_VALUE, now),
        getNewReqeustId());
    waitFor(
        () -> replicas.stream().allMatch(replica -> !replica.workerEventInfos.containsKey(worker)),
        "Idle heartbeat to clear the event queue on every Master");
    for (HAMasterMetaManager replica : replicas) {
      assertTrue(replica.operatorParkedWorkers.contains(worker));
      assertFalse(replica.availableWorkers.contains(worker));
    }
    ResourceProtos.ResourceResponse recommission =
        leader.handleAutoscalerWorkerEvent(
            WorkerEventType.Recommission_VALUE,
            workers,
            getNewReqeustId(),
            leader.getRatisServer().getReadyLeaderTerm());
    assertTrue(recommission.getSuccess());
    assertEquals(ResourceProtos.Status.NO_OP, recommission.getStatus());

    PbScaleCheckpoint before = leader.getScaleCheckpoint();
    PbScaleCheckpoint removal =
        before
            .toBuilder()
            .setConfirmedWorkerMembership(PbScaleWorkerMembership.newBuilder().addWorkerIndices(0))
            .setPending(
                PbPendingScaleOperation.newBuilder()
                    .setOperation(PbScaleOperation.getDefaultInstance())
                    .setRemovesWorkerIndices(true))
            .build();
    assertFalse(
        leader.handleCompareAndSetScaleCheckpoint(
            leader.getRatisServer().getReadyLeaderTerm(), before.getRevision(), removal));
    assertEquals(before, leader.getScaleCheckpoint());

    Path snapshot = Files.createTempFile("operator-parked-workers", ".pb");
    try {
      leader.writeMetaInfoToFile(snapshot.toFile());
      CelebornConf restoredConf = new CelebornConf();
      CelebornRackResolver resolver = new CelebornRackResolver(restoredConf);
      try {
        HAMasterMetaManager restored =
            new HAMasterMetaManager(mockRpcEnv, restoredConf, resolver, null);
        restored.restoreMetaFromFile(snapshot.toFile());
        assertTrue(restored.operatorParkedWorkers.contains(worker));
        assertFalse(restored.workerEventInfos.containsKey(worker));
        assertFalse(restored.availableWorkers.contains(worker));
        assertFalse(restored.compareAndSetScaleCheckpoint(before.getRevision(), removal));
        restored.updateWorkerEventMeta(WorkerEventType.None_VALUE, workers, false);
        assertFalse(restored.operatorParkedWorkers.contains(worker));
        assertTrue(restored.availableWorkers.contains(worker));
        assertTrue(restored.compareAndSetScaleCheckpoint(before.getRevision(), removal));
      } finally {
        resolver.stop();
      }
    } finally {
      Files.deleteIfExists(snapshot);
    }

    leader.handleWorkerEvent(WorkerEventType.Recommission_VALUE, workers, getNewReqeustId());
    waitFor(
        () ->
            replicas.stream().allMatch(replica -> !replica.operatorParkedWorkers.contains(worker)),
        "operator recommission on every Master");
    leader.handleWorkerEvent(
        WorkerEventType.DecommissionThenIdle_VALUE, workers, getNewReqeustId());
    leader.handleWorkerEvent(WorkerEventType.None_VALUE, workers, getNewReqeustId());
    waitFor(
        () ->
            replicas.stream()
                .allMatch(
                    replica ->
                        !replica.operatorParkedWorkers.contains(worker)
                            && !replica.workerEventInfos.containsKey(worker)),
        "operator cancellation on every Master");
  }

  @Test
  public void testAutoscalerWorkerEventsReturnNoOpForQueuedOperatorExit() throws Exception {
    HAMasterMetaManager leader = pickLeaderStatusSystem();
    WorkerInfo worker = new WorkerInfo("operator-exit-worker", 1, 2, 3, 4);
    List<WorkerInfo> workers = Collections.singletonList(worker);
    leader.handleRegisterWorker(
        worker.host(),
        1,
        2,
        3,
        4,
        5,
        NETWORK_LOCATION1,
        disks1,
        Collections.emptyMap(),
        getNewReqeustId());
    long now = System.currentTimeMillis();
    leader.handleWorkerHeartbeat(
        worker.host(),
        1,
        2,
        3,
        4,
        disks1,
        Collections.emptyMap(),
        now,
        false,
        new WorkerStatus(PbWorkerStatus.State.Idle_VALUE, now),
        getNewReqeustId());
    leader.handleWorkerEvent(WorkerEventType.Decommission_VALUE, workers, getNewReqeustId());
    long term = leader.getRatisServer().getReadyLeaderTerm();
    for (WorkerEventType event :
        Arrays.asList(WorkerEventType.Recommission, WorkerEventType.DecommissionThenIdle)) {
      ResourceProtos.ResourceResponse response =
          leader.handleAutoscalerWorkerEvent(event.getNumber(), workers, getNewReqeustId(), term);
      assertTrue(response.getSuccess());
      assertEquals(ResourceProtos.Status.NO_OP, response.getStatus());
    }
    waitFor(
        () ->
            Arrays.asList(STATUSSYSTEM1, STATUSSYSTEM2, STATUSSYSTEM3).stream()
                .allMatch(
                    replica ->
                        replica.workerEventInfos.containsKey(worker)
                            && replica.workerEventInfos.get(worker).getEventType()
                                == WorkerEventType.Decommission),
        "operator exit to remain queued on every Master");
    leader.handleWorkerEvent(WorkerEventType.None_VALUE, workers, getNewReqeustId());
    waitFor(
        () ->
            Arrays.asList(STATUSSYSTEM1, STATUSSYSTEM2, STATUSSYSTEM3).stream()
                .noneMatch(replica -> replica.workerEventInfos.containsKey(worker)),
        "operator exit cancellation on every Master");
  }

  @Test
  public void testHandleWorkerEventByTransportMessage() throws InterruptedException {
    AbstractMetaManager statusSystem = pickLeaderStatusSystem();
    Assert.assertNotNull(statusSystem);

    statusSystem.handleRegisterWorker(
        HOSTNAME1,
        RPCPORT1,
        PUSHPORT1,
        FETCHPORT1,
        REPLICATEPORT1,
        INTERNALPORT1,
        NETWORK_LOCATION1,
        disks1,
        userResourceConsumption1,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME2,
        RPCPORT2,
        PUSHPORT2,
        FETCHPORT2,
        REPLICATEPORT2,
        INTERNALPORT2,
        NETWORK_LOCATION2,
        disks2,
        userResourceConsumption2,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME3,
        RPCPORT3,
        PUSHPORT3,
        FETCHPORT3,
        REPLICATEPORT3,
        INTERNALPORT3,
        NETWORK_LOCATION3,
        disks3,
        userResourceConsumption3,
        getNewReqeustId());

    WorkerInfo workerInfo1 =
        WorkerInfo.fromUniqueId(
            HOSTNAME1 + ":" + RPCPORT1 + ":" + PUSHPORT1 + ":" + FETCHPORT1 + ":" + REPLICATEPORT1);
    WorkerInfo workerInfo2 =
        WorkerInfo.fromUniqueId(
            HOSTNAME2 + ":" + RPCPORT2 + ":" + PUSHPORT2 + ":" + FETCHPORT2 + ":" + REPLICATEPORT2);
    statusSystem.handleWorkerEvent(
        WorkerEventType.Decommission_VALUE,
        Lists.newArrayList(workerInfo1, workerInfo2),
        getNewReqeustId());

    Thread.sleep(3000L);
    Assert.assertEquals(2, STATUSSYSTEM1.workerEventInfos.size());
    Assert.assertEquals(2, STATUSSYSTEM2.workerEventInfos.size());
    Assert.assertEquals(2, STATUSSYSTEM3.workerEventInfos.size());

    Assert.assertEquals(1, STATUSSYSTEM1.availableWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM2.availableWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM3.availableWorkers.size());

    Assert.assertTrue(STATUSSYSTEM1.workerEventInfos.containsKey(workerInfo1));
    Assert.assertTrue(STATUSSYSTEM1.workerEventInfos.containsKey(workerInfo2));

    Assert.assertEquals(
        WorkerEventType.Decommission,
        STATUSSYSTEM1.workerEventInfos.get(workerInfo1).getEventType());

    statusSystem.handleWorkerEvent(
        WorkerEventType.None_VALUE, Lists.newArrayList(workerInfo1), getNewReqeustId());
    Thread.sleep(3000L);
    Assert.assertEquals(1, STATUSSYSTEM1.workerEventInfos.size());
    Assert.assertEquals(1, STATUSSYSTEM2.workerEventInfos.size());
    Assert.assertEquals(1, STATUSSYSTEM3.workerEventInfos.size());
    Assert.assertTrue(STATUSSYSTEM1.workerEventInfos.containsKey(workerInfo2));
    Assert.assertEquals(
        WorkerEventType.Decommission,
        STATUSSYSTEM1.workerEventInfos.get(workerInfo2).getEventType());

    Assert.assertEquals(2, STATUSSYSTEM1.availableWorkers.size());
  }

  @Test
  public void testReviseShuffles() throws InterruptedException {
    AbstractMetaManager statusSystem = pickLeaderStatusSystem();
    Assert.assertNotNull(statusSystem);

    statusSystem.handleReviseLostShuffles(
        "app-1", Arrays.asList(1, 2, 3, 4, 5, 6, 7, 8), getNewReqeustId());
    Thread.sleep(1000l);
    Assert.assertEquals(STATUSSYSTEM1.registeredShuffleCount(), 8);
    Assert.assertEquals(STATUSSYSTEM2.registeredShuffleCount(), 8);
    Assert.assertEquals(STATUSSYSTEM3.registeredShuffleCount(), 8);
  }

  @Test
  public void testLeaderStepDownOnLogFailed() {
    // Identify the current leader
    HARaftServer leader = null;
    for (HARaftServer server : Arrays.asList(RATISSERVER1, RATISSERVER2, RATISSERVER3)) {
      if (server.isLeader()) {
        leader = server;
        break;
      }
    }
    Assert.assertNotNull("A leader should exist before the test", leader);
    Assert.assertTrue("Leader node should report isLeader=true", leader.isLeader());

    // Do not stop() the shared static server used by the suite, since that permanently
    // closes one of RATISSERVER1/2/3 and can break later tests depending on execution order.
    // Instead, trigger the leader to step down without closing the underlying server.
    leader
        .getMasterStateMachine()
        .notifyLogFailed(new Exception("test leader graceful step down"), null);

    Assert.assertFalse(
        "Leader should step down without closing the shared server", leader.isLeader());
    Assert.assertNotEquals(
        "Raft server should remain available to the rest of the suite",
        org.apache.ratis.util.LifeCycle.State.CLOSED,
        leader.getServer().getLifeCycleState());

    // Wait until the cluster has a ready leader again, so subsequent tests can proceed.
    // Any of the three peers may win the ensuing election (including the one that
    // just stepped down, since TransferLeadershipRequest with a null target just
    // demotes the leader to follower and lets the normal election protocol run).
    // We require isLeaderReady(), not just isLeader(): a newly elected leader rejects
    // writes with LeaderNotReadyException until its no-op log entry for the new term
    // has been committed.
    boolean leaderReady = false;
    for (int i = 0; i < 60; i++) {
      for (HARaftServer server : Arrays.asList(RATISSERVER1, RATISSERVER2, RATISSERVER3)) {
        if (server.isLeader()) {
          try {
            if (server.getServer().getDivision(server.getGroupId()).getInfo().isLeaderReady()) {
              leaderReady = true;
              break;
            }
          } catch (IOException e) {
            // Division not available yet; keep polling.
          }
        }
      }
      if (leaderReady) break;
      try {
        Thread.sleep(1000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
    }
    Assert.assertTrue(
        "A ready leader should be elected after step down so later tests can run", leaderReady);
  }

  @AfterClass
  public static void testNotifyLogFailed() {
    List<HARaftServer> list = Arrays.asList(RATISSERVER1, RATISSERVER2, RATISSERVER3);
    for (HARaftServer haRaftServer : list) {
      if (haRaftServer.isLeader()) {
        haRaftServer
            .getMasterStateMachine()
            .notifyLogFailed(new Exception("test leader step down"), null);
        Assert.assertFalse(haRaftServer.isLeader());
        break;
      }
    }
  }

  @Test
  public void testHandleReportWorkerDecommission() throws InterruptedException {
    AbstractMetaManager statusSystem = pickLeaderStatusSystem();
    Assert.assertNotNull(statusSystem);

    statusSystem.handleRegisterWorker(
        HOSTNAME1,
        RPCPORT1,
        PUSHPORT1,
        FETCHPORT1,
        REPLICATEPORT1,
        INTERNALPORT1,
        NETWORK_LOCATION1,
        disks1,
        userResourceConsumption1,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME2,
        RPCPORT2,
        PUSHPORT2,
        FETCHPORT2,
        REPLICATEPORT2,
        INTERNALPORT2,
        NETWORK_LOCATION2,
        disks2,
        userResourceConsumption2,
        getNewReqeustId());
    statusSystem.handleRegisterWorker(
        HOSTNAME3,
        RPCPORT3,
        PUSHPORT3,
        FETCHPORT3,
        REPLICATEPORT3,
        INTERNALPORT3,
        NETWORK_LOCATION3,
        disks3,
        userResourceConsumption3,
        getNewReqeustId());

    List<WorkerInfo> workers = new ArrayList<>();
    workers.add(
        new WorkerInfo(
            HOSTNAME1,
            RPCPORT1,
            PUSHPORT1,
            FETCHPORT1,
            REPLICATEPORT1,
            INTERNALPORT1,
            disks1,
            userResourceConsumption1));

    statusSystem.handleReportWorkerDecommission(workers, getNewReqeustId());
    Thread.sleep(3000L);
    Assert.assertEquals(1, STATUSSYSTEM1.decommissionWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM2.decommissionWorkers.size());
    Assert.assertEquals(1, STATUSSYSTEM3.decommissionWorkers.size());
    Assert.assertEquals(0, STATUSSYSTEM1.excludedWorkers.size());
    Assert.assertEquals(0, STATUSSYSTEM2.excludedWorkers.size());
    Assert.assertEquals(0, STATUSSYSTEM3.excludedWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM1.availableWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM2.availableWorkers.size());
    Assert.assertEquals(2, STATUSSYSTEM3.availableWorkers.size());
  }

  @Test
  public void testRedirectToLeaderForRegistration() throws Throwable {
    CelebornConf celebornConf = new CelebornConf();
    celebornConf.set("celeborn.shuffle.io.maxRetries", "1");
    celebornConf.set("celeborn.network.bind.preferIpAddress", "false");
    TransportConf conf = new TransportConf("shuffle", celebornConf);

    // if server1 is the leader, pick server2, else server1 - so that it is always a follower
    AbstractMetaManager followerStatusSystem =
        RATISSERVER1.isLeader() ? STATUSSYSTEM2 : STATUSSYSTEM1;

    SecretRegistry registry =
        new SecretRegistry() {
          // Only canRegisterElseReturnFailure is relevant for this test, rest dont matter
          public String getSecretKey(String appId) {
            return null;
          }

          public boolean isRegistered(String appId) {
            return false;
          }

          public void register(String appId, String secret) {}

          public void unregister(String appId) {}

          public boolean registrationEnabled() {
            // what MasterSecretRegistryImpl does - except we purposefully pick a follower
            return MasterSecretRegistryImpl.registrationEnabledImpl(followerStatusSystem, false);
          }
        };

    RegistrationServerBootstrap serverBootstrap = new RegistrationServerBootstrap(conf, registry);
    RegistrationClientBootstrap clientBootstrap =
        new RegistrationClientBootstrap(
            conf, "app", new SaslCredentials("user", "password"), new RegistrationInfo());
    try {
      SaslTestBase.authHelper(conf, serverBootstrap, clientBootstrap);
      fail("Should have redirected to leader");
    } catch (Exception e) {
      assertTrue(e.getCause() instanceof MasterNotLeaderException);
      MasterNotLeaderException notLeaderException = (MasterNotLeaderException) e.getCause();

      HARaftServer leader =
          RATISSERVER1.isLeader()
              ? RATISSERVER1
              : RATISSERVER2.isLeader() ? RATISSERVER2 : RATISSERVER3;

      // By default, prefer ip is true - which is used while the config above returns hostnames.
      // Resolve the host in order to match
      RpcAddress leaderEndpointAddress = RpcAddress.fromHostAndPort(leader.getRpcEndpoint());
      RpcAddress suggestedEndpointAddress =
          RpcAddress.fromHostAndPort(notLeaderException.getSuggestedLeaderAddress());

      assertEquals(
          new InetSocketAddress(leaderEndpointAddress.host(), leaderEndpointAddress.port()),
          new InetSocketAddress(suggestedEndpointAddress.host(), suggestedEndpointAddress.port()));
    }
  }

  @Test
  public void testShuffleAndApplicationCountWithFallback() {
    AbstractMetaManager statusSystem = pickLeaderStatusSystem();
    Assert.assertNotNull(statusSystem);
    statusSystem.shuffleTotalCount.reset();
    statusSystem.applicationTotalCount.reset();
    statusSystem.shuffleFallbackCounts.clear();
    statusSystem.applicationFallbackCounts.clear();

    Long dummy = 1235L;
    Map<String, Long> shuffleFallbackCounts = new HashMap<>();
    Map<String, Long> applicationFallbackCounts = new HashMap<>();
    shuffleFallbackCounts.put(POLICY1, 2L);
    applicationFallbackCounts.put(POLICY1, 1L);
    statusSystem.handleAppHeartbeat(
        APPID1,
        1000l,
        1,
        2,
        1,
        shuffleFallbackCounts,
        applicationFallbackCounts,
        dummy,
        Collections.emptyMap(),
        new HashMap<>(),
        Collections.emptyMap(),
        getNewReqeustId());
    shuffleFallbackCounts.put(POLICY1, 1L);
    shuffleFallbackCounts.put(POLICY2, 2L);
    applicationFallbackCounts.put(POLICY1, 1L);
    applicationFallbackCounts.put(POLICY2, 1L);
    statusSystem.handleAppHeartbeat(
        APPID1,
        1000l,
        1,
        3,
        2,
        shuffleFallbackCounts,
        applicationFallbackCounts,
        dummy,
        Collections.emptyMap(),
        new HashMap<>(),
        Collections.emptyMap(),
        getNewReqeustId());

    assertEquals(statusSystem.shuffleTotalCount.longValue(), 5);
    assertEquals(statusSystem.applicationTotalCount.longValue(), 3);
    assertEquals(statusSystem.shuffleFallbackCounts.get(POLICY1).longValue(), 3);
    assertEquals(statusSystem.shuffleFallbackCounts.get(POLICY2).longValue(), 2);
    assertEquals(statusSystem.applicationFallbackCounts.get(POLICY1).longValue(), 2);
    assertEquals(statusSystem.applicationFallbackCounts.get(POLICY2).longValue(), 1);
  }

  @Test
  public void testRegisterApplicationInfo() {
    AbstractMetaManager statusSystem = pickLeaderStatusSystem();
    Assert.assertNotNull(statusSystem);
    statusSystem.applicationInfos.clear();
    UserIdentifier userIdentifier = new UserIdentifier("tenant", "celeborn");

    String appId = "app1";
    Map<String, String> extraInfo = Collections.singletonMap("k1", "v1");
    statusSystem.handleRegisterApplicationInfo(appId, userIdentifier, extraInfo, getNewReqeustId());

    assertEquals(statusSystem.applicationInfos.get(appId).userIdentifier(), userIdentifier);
    assertEquals(statusSystem.applicationInfos.get(appId).extraInfo(), extraInfo);
  }

  @Test
  public void testUnexpectedRaftServerClose() throws Exception {
    HARaftServer nonLeader =
        !RATISSERVER1.isLeader()
            ? RATISSERVER1
            : (!RATISSERVER2.isLeader() ? RATISSERVER2 : RATISSERVER3);
    try {
      AtomicBoolean handlerInvoked = new AtomicBoolean(false);
      nonLeader.setUnexpectedCloseHandler(() -> handlerInvoked.set(true));

      // Simulate the Ratis JvmPauseMonitor closing the local raft server.
      nonLeader.getServer().close();
      Assert.assertEquals(LifeCycle.State.CLOSED, nonLeader.getServerState());

      long deadline = System.currentTimeMillis() + 30_000;
      while (!handlerInvoked.get() && System.currentTimeMillis() < deadline) {
        Thread.sleep(200L);
      }
      Assert.assertTrue(handlerInvoked.get());

      nonLeader.updateServerRole();
      Assert.assertFalse(nonLeader.getCachedLeaderPeerRpcEndpoint().isPresent());
    } finally {
      init();
    }
  }

  @Test
  public void testConcurrentStopNotTreatedAsUnexpectedClose() throws Exception {
    HARaftServer nonLeader =
        !RATISSERVER1.isLeader()
            ? RATISSERVER1
            : (!RATISSERVER2.isLeader() ? RATISSERVER2 : RATISSERVER3);
    try {
      AtomicBoolean handlerInvoked = new AtomicBoolean(false);
      nonLeader.setUnexpectedCloseHandler(() -> handlerInvoked.set(true));

      // Normal shutdown: sets stopped and closes the raft server.
      nonLeader.stop();
      Assert.assertEquals(LifeCycle.State.CLOSED, nonLeader.getServerState());

      // Replay the interleaving described in the review: the checker passed the entry
      // check while stopped was still false and read CLOSED; stop() then completed
      // before the checker acted on the state. The checker must stay silent.
      nonLeader.handleRaftServerState(LifeCycle.State.CLOSED);
      Assert.assertFalse(
          "A normal stop must not be treated as an unexpected close", handlerInvoked.get());

      // The full check path must also stay silent after a normal stop.
      nonLeader.checkRaftServerState();
      Assert.assertFalse(handlerInvoked.get());
    } finally {
      init();
    }
  }
}
