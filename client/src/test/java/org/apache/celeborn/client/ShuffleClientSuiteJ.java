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

package org.apache.celeborn.client;

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.BDDMockito.willAnswer;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import scala.reflect.ClassTag;
import scala.reflect.ClassTag$;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.GenericFutureListener;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import org.apache.celeborn.client.compress.Compressor;
import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.CommitMetadata;
import org.apache.celeborn.common.exception.CelebornIOException;
import org.apache.celeborn.common.identity.UserIdentifier;
import org.apache.celeborn.common.network.client.RpcResponseCallback;
import org.apache.celeborn.common.network.client.TransportClient;
import org.apache.celeborn.common.network.client.TransportClientFactory;
import org.apache.celeborn.common.network.protocol.PushMergedData;
import org.apache.celeborn.common.network.protocol.SerdeVersion;
import org.apache.celeborn.common.network.protocol.TransportMessage;
import org.apache.celeborn.common.protocol.CompressionCodec;
import org.apache.celeborn.common.protocol.PartitionLocation;
import org.apache.celeborn.common.protocol.PbPushMergedDataSplitPartitionInfo;
import org.apache.celeborn.common.protocol.PbReadReducerPartitionEnd;
import org.apache.celeborn.common.protocol.PbReadReducerPartitionEndResponse;
import org.apache.celeborn.common.protocol.ReviveRequest;
import org.apache.celeborn.common.protocol.message.ControlMessages.GetReducerFileGroupResponse$;
import org.apache.celeborn.common.protocol.message.ControlMessages.RegisterShuffleResponse$;
import org.apache.celeborn.common.protocol.message.StatusCode;
import org.apache.celeborn.common.rpc.RpcEndpointRef;
import org.apache.celeborn.common.rpc.RpcTimeoutException;
import org.apache.celeborn.common.util.Utils;
import org.apache.celeborn.common.write.DataBatches;
import org.apache.celeborn.common.write.PushState;

public class ShuffleClientSuiteJ {

  private ShuffleClientImpl shuffleClient;
  private final RpcEndpointRef endpointRef = mock(RpcEndpointRef.class);
  private final TransportClientFactory clientFactory = mock(TransportClientFactory.class);
  private final TransportClient client = mock(TransportClient.class);

  private static final String TEST_APPLICATION_ID = "testapp1";
  private static final int TEST_SHUFFLE_ID = 1;
  private static final int TEST_ATTEMPT_ID = 0;
  private static final int TEST_REDUCRE_ID = 0;
  private static final int TEST_MAP_ID = 0;

  private static final int PRIMARY_RPC_PORT = 1234;
  private static final int PRIMARY_PUSH_PORT = 1235;
  private static final int PRIMARY_FETCH_PORT = 1236;
  private static final int PRIMARY_REPLICATE_PORT = 1237;
  private static final int REPLICA_RPC_PORT = 4321;
  private static final int REPLICA_PUSH_PORT = 4322;
  private static final int REPLICA_FETCH_PORT = 4323;
  private static final int REPLICA_REPLICATE_PORT = 4324;
  private static final PartitionLocation primaryLocation =
      new PartitionLocation(
          0,
          1,
          "localhost",
          PRIMARY_RPC_PORT,
          PRIMARY_PUSH_PORT,
          PRIMARY_FETCH_PORT,
          PRIMARY_REPLICATE_PORT,
          PartitionLocation.Mode.PRIMARY);
  private static final PartitionLocation replicaLocation =
      new PartitionLocation(
          0,
          1,
          "localhost",
          REPLICA_RPC_PORT,
          REPLICA_PUSH_PORT,
          REPLICA_FETCH_PORT,
          REPLICA_REPLICATE_PORT,
          PartitionLocation.Mode.REPLICA);

  private static final byte[] TEST_BUF1 = "hello world".getBytes(StandardCharsets.UTF_8);
  private final int BATCH_HEADER_SIZE = 4 * 4;

  @Test
  public void testPushRetryBackoff() {
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.CLIENT_PUSH_RETRY_BACKOFF_INITIAL().key(), "100ms");
    conf.set(CelebornConf.CLIENT_PUSH_RETRY_BACKOFF_MAX().key(), "400ms");
    conf.set(CelebornConf.CLIENT_PUSH_RETRY_BACKOFF_JITTER().key(), "0");
    ShuffleClientImpl client =
        new ShuffleClientImpl(TEST_APPLICATION_ID, conf, new UserIdentifier("mock", "mock"));
    try {
      assertEquals(0, client.pushRetryBackoffMs(0));
      assertEquals(100, client.pushRetryBackoffMs(1));
      assertEquals(200, client.pushRetryBackoffMs(2));
      assertEquals(400, client.pushRetryBackoffMs(3));
      assertEquals(400, client.pushRetryBackoffMs(Integer.MAX_VALUE));
    } finally {
      client.shutdown();
    }

    conf.set(CelebornConf.CLIENT_PUSH_RETRY_BACKOFF_JITTER().key(), "0.5");
    client = new ShuffleClientImpl(TEST_APPLICATION_ID, conf, new UserIdentifier("mock", "mock"));
    try {
      Set<Long> delays = new java.util.HashSet<>();
      for (int i = 0; i < 100; i++) {
        long delay = client.pushRetryBackoffMs(1);
        assertTrue(delay >= 50 && delay <= 150);
        delays.add(delay);
      }
      assertTrue("jitter should produce different retry delays", delays.size() > 1);

      delays.clear();
      for (int i = 0; i < 100; i++) {
        long delay = client.pushRetryBackoffMs(3);
        assertTrue(delay >= 200 && delay <= 400);
        delays.add(delay);
      }
      assertTrue("jitter at the cap should produce different retry delays", delays.size() > 1);
    } finally {
      client.shutdown();
    }

    conf.set(CelebornConf.CLIENT_PUSH_RETRY_BACKOFF_INITIAL().key(), "0");
    client = new ShuffleClientImpl(TEST_APPLICATION_ID, conf, new UserIdentifier("mock", "mock"));
    try {
      assertEquals(0, client.pushRetryBackoffMs(1));
    } finally {
      client.shutdown();
    }
  }

  @Test
  public void testShouldSkipFetchLocationAfterFetchFailure() {
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.CLIENT_PUSH_REPLICATE_ENABLED().key(), "true");
    conf.set(CelebornConf.CLIENT_FETCH_EXCLUDE_WORKER_ON_FAILURE_ENABLED().key(), "true");
    ShuffleClientImpl client =
        new ShuffleClientImpl(TEST_APPLICATION_ID, conf, new UserIdentifier("mock", "mock"));
    PartitionLocation primary =
        new PartitionLocation(0, 0, "worker-0", 1, 2, 3, 4, PartitionLocation.Mode.PRIMARY);
    PartitionLocation replica =
        new PartitionLocation(0, 0, "worker-1", 1, 2, 3, 4, PartitionLocation.Mode.REPLICA);
    primary.setPeer(replica);
    replica.setPeer(primary);
    try {
      assertFalse(client.hasFetchExcludedWorkers());
      assertFalse(client.shouldSkipFetchLocation(primary));

      client.excludeFailedFetchLocation(
          primary.hostAndFetchPort(),
          new CelebornIOException("Connecting to worker-0:3 timed out (10000 ms)"));

      assertTrue(client.hasFetchExcludedWorkers());
      assertTrue(client.shouldSkipFetchLocation(primary));
      assertFalse(client.shouldSkipFetchLocation(replica));
    } finally {
      client.shutdown();
    }
  }

  @Test
  public void testShouldSkipFetchLocationAfterExclusionExpires() throws InterruptedException {
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.CLIENT_PUSH_REPLICATE_ENABLED().key(), "true");
    conf.set(CelebornConf.CLIENT_FETCH_EXCLUDE_WORKER_ON_FAILURE_ENABLED().key(), "true");
    conf.set(CelebornConf.CLIENT_FETCH_EXCLUDED_WORKER_EXPIRE_TIMEOUT().key(), "1ms");
    ShuffleClientImpl client =
        new ShuffleClientImpl(TEST_APPLICATION_ID, conf, new UserIdentifier("mock", "mock"));
    PartitionLocation primary =
        new PartitionLocation(0, 0, "worker-0", 1, 2, 3, 4, PartitionLocation.Mode.PRIMARY);
    PartitionLocation replica =
        new PartitionLocation(0, 0, "worker-1", 1, 2, 3, 4, PartitionLocation.Mode.REPLICA);
    primary.setPeer(replica);
    replica.setPeer(primary);
    try {
      client.excludeFailedFetchLocation(
          primary.hostAndFetchPort(),
          new CelebornIOException("Connecting to worker-0:3 timed out (10000 ms)"));
      assertTrue(client.hasFetchExcludedWorkers());
      Thread.sleep(10);

      // The expired exclusion no longer applies, and the lookup drops the stale entry.
      assertFalse(client.shouldSkipFetchLocation(primary));
      assertFalse(client.hasFetchExcludedWorkers());
    } finally {
      client.shutdown();
    }
  }

  @Test
  public void testHardSplitPushSchedulesRetryAndClearsBatchAfterRevive() throws Exception {
    CelebornConf conf = retryIntegrationTestConf();
    setupEnv(conf, CompressionCodec.NONE, StatusCode.SUCCESS, false);
    shuffleClient = spy(shuffleClient);

    AtomicReference<Runnable> scheduledRetry = new AtomicReference<>();
    AtomicLong scheduledDelay = new AtomicLong(-1);
    doAnswer(
            invocation -> {
              scheduledRetry.set(invocation.getArgument(0));
              scheduledDelay.set(invocation.getArgument(1));
              return null;
            })
        .when(shuffleClient)
        .scheduleRetry(any(Runnable.class), anyLong());

    shuffleClient.pushData(
        TEST_SHUFFLE_ID,
        TEST_MAP_ID,
        TEST_ATTEMPT_ID,
        TEST_REDUCRE_ID,
        TEST_BUF1,
        0,
        TEST_BUF1.length,
        1,
        1);

    ArgumentCaptor<RpcResponseCallback> callbackCaptor =
        ArgumentCaptor.forClass(RpcResponseCallback.class);
    verify(client).pushData(any(), anyLong(), callbackCaptor.capture());
    callbackCaptor
        .getValue()
        .onSuccess(ByteBuffer.wrap(new byte[] {StatusCode.HARD_SPLIT.getValue()}));

    assertEquals(100, scheduledDelay.get());
    ReviveRequest reviveRequest = takeReviveRequest(shuffleClient);
    reviveRequest.reviveStatus = StatusCode.SUCCESS.getValue();
    scheduledRetry.get().run();

    verify(client, times(2)).pushData(any(), anyLong(), callbackCaptor.capture());
    callbackCaptor
        .getAllValues()
        .get(callbackCaptor.getAllValues().size() - 1)
        .onSuccess(ByteBuffer.allocate(0));

    PushState pushState =
        shuffleClient.getPushState(Utils.makeMapKey(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID));
    assertFalse(pushState.limitZeroInFlight());
  }

  @Test
  public void testHardSplitMergedPushSchedulesRetryAfterRevive() throws Exception {
    CelebornConf conf = retryIntegrationTestConf();
    conf.set(CelebornConf.CLIENT_PUSH_MAX_REQS_IN_FLIGHT_TOTAL().key(), "1");
    conf.set(CelebornConf.CLIENT_PUSH_LIMIT_IN_FLIGHT_TIMEOUT().key(), "20ms");
    conf.set(CelebornConf.CLIENT_PUSH_LIMIT_IN_FLIGHT_SLEEP_INTERVAL().key(), "1ms");
    setupEnv(conf, CompressionCodec.NONE, StatusCode.SUCCESS, false);
    shuffleClient = spy(shuffleClient);

    AtomicReference<Runnable> scheduledRetry = new AtomicReference<>();
    AtomicLong scheduledDelay = new AtomicLong(-1);
    doAnswer(
            invocation -> {
              scheduledRetry.set(invocation.getArgument(0));
              scheduledDelay.set(invocation.getArgument(1));
              return null;
            })
        .when(shuffleClient)
        .scheduleRetry(any(Runnable.class), anyLong());

    shuffleClient.mergeData(
        TEST_SHUFFLE_ID,
        TEST_MAP_ID,
        TEST_ATTEMPT_ID,
        TEST_REDUCRE_ID,
        TEST_BUF1,
        0,
        TEST_BUF1.length,
        1,
        1);
    shuffleClient.pushMergedData(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID);

    ArgumentCaptor<RpcResponseCallback> callbackCaptor =
        ArgumentCaptor.forClass(RpcResponseCallback.class);
    verify(client).pushMergedData(any(), anyLong(), callbackCaptor.capture());
    callbackCaptor
        .getValue()
        .onSuccess(ByteBuffer.wrap(new byte[] {StatusCode.HARD_SPLIT.getValue()}));

    assertEquals(100, scheduledDelay.get());
    PushState state =
        shuffleClient.getPushState(Utils.makeMapKey(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID));
    assertEquals(32, state.remainingAllowPushes(primaryLocation.hostAndPushPort()));
    assertTrue(state.limitZeroInFlight());
    assertTrue(state.limitMaxInFlight("other:1235"));
    ReviveRequest reviveRequest = takeReviveRequest(shuffleClient);
    reviveRequest.reviveStatus = StatusCode.SUCCESS.getValue();
    scheduledRetry.get().run();

    verify(client, times(2)).pushMergedData(any(), anyLong(), any());
  }

  private final Queue<Runnable> mergedRetries = new ArrayDeque<>();
  private final Queue<RpcResponseCallback> mergedCallbacks = new ArrayDeque<>();

  private PartitionLocation location(int partition, int epoch, int pushPort) {
    return new PartitionLocation(
        partition,
        epoch,
        "localhost",
        PRIMARY_RPC_PORT,
        pushPort,
        PRIMARY_FETCH_PORT,
        PRIMARY_REPLICATE_PORT,
        PartitionLocation.Mode.PRIMARY);
  }

  private PushState startMergedPush(CelebornConf conf, int partitions) throws Exception {
    conf.set(CelebornConf.CLIENT_PUSH_MAX_REQS_IN_FLIGHT_PERWORKER().key(), "1");
    setupEnv(conf, CompressionCodec.NONE, StatusCode.SUCCESS, false);
    shuffleClient = spy(shuffleClient);
    doAnswer(
            invocation -> {
              mergedRetries.add(invocation.getArgument(0));
              return null;
            })
        .when(shuffleClient)
        .scheduleRetry(any(Runnable.class), anyLong());
    when(clientFactory.createClient(eq("localhost"), anyInt())).thenReturn(client);
    when(client.pushMergedData(any(), anyLong(), any()))
        .thenAnswer(
            invocation -> {
              mergedCallbacks.add(invocation.getArgument(2));
              return null;
            });
    PushState state =
        shuffleClient.getPushState(Utils.makeMapKey(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID));
    Pair<String, String> source = Pair.of(primaryLocation.hostAndPushPort(), null);
    for (int i = 0; i < partitions; i++) {
      state.addBatchData(source, location(i, 1, PRIMARY_PUSH_PORT), state.nextBatchId(), TEST_BUF1);
    }
    shuffleClient.reducePartitionMap.put(TEST_SHUFFLE_ID, new ConcurrentHashMap<>());
    shuffleClient.pushMergedData(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID);
    return state;
  }

  private void completeMergedRetries(PushState state, int expected) throws IOException {
    assertTrue(mergedRetries.isEmpty());
    assertEquals(expected, mergedCallbacks.size());
    for (RpcResponseCallback callback : mergedCallbacks) {
      callback.onSuccess(ByteBuffer.wrap(new byte[] {StatusCode.SUCCESS.getValue()}));
    }
    assertFalse(state.limitZeroInFlight());
  }

  @Test
  public void testMergedRetryFanOutHonorsTotalAndWorkerCapacity() throws Exception {
    CelebornConf conf = retryIntegrationTestConf();
    conf.set(CelebornConf.CLIENT_PUSH_MAX_REQS_IN_FLIGHT_TOTAL().key(), "256");
    int fanOut = 30;
    PushState state = startMergedPush(conf, fanOut + 1);
    int firstTargetPort = 20000;
    int busyWorkerBatch = state.nextBatchId();
    String busyWorker = "localhost:" + firstTargetPort;
    state.addBatch(busyWorkerBatch, 1, busyWorker);
    Map<Integer, String> otherInFlight = new HashMap<>();
    for (int i = 0; i < 254; i++) {
      int id = state.nextBatchId();
      String address = "busy-" + i + ":1235";
      state.addBatch(id, 1, address);
      otherInFlight.put(id, address);
    }
    // The last partition succeeded and must not be sent again.
    PbPushMergedDataSplitPartitionInfo.Builder split =
        PbPushMergedDataSplitPartitionInfo.newBuilder();
    for (int i = 0; i < fanOut; i++) {
      split.addSplitPartitionIndexes(i).addStatusCodes(StatusCode.HARD_SPLIT.getValue());
    }
    ByteBuffer payload =
        ((TransportMessage) Utils.toTransportMessage(split.build())).toByteBuffer();
    ByteBuffer response = ByteBuffer.allocate(1 + payload.remaining());
    response.put(StatusCode.HARD_SPLIT.getValue()).put(payload);
    response.flip();
    mergedCallbacks.remove().onSuccess(response);
    for (int i = 0; i < fanOut; i++) {
      ReviveRequest request = takeReviveRequest(shuffleClient);
      int partition = request.partitionId;
      shuffleClient
          .reducePartitionMap
          .get(TEST_SHUFFLE_ID)
          .put(partition, location(partition, 2, firstTargetPort + partition));
      request.reviveStatus = StatusCode.SUCCESS.getValue();
    }

    mergedRetries.remove().run();
    assertEquals(1, mergedCallbacks.size());
    verify(clientFactory, times(0)).createClient("localhost", firstTargetPort);
    otherInFlight.forEach(state::removeBatch);
    mergedRetries.remove().run();
    assertEquals(fanOut - 1, mergedCallbacks.size());
    verify(clientFactory, times(0)).createClient("localhost", firstTargetPort);

    state.removeBatch(busyWorkerBatch, busyWorker);
    mergedRetries.remove().run();
    verify(clientFactory).createClient("localhost", firstTargetPort);
    completeMergedRetries(state, fanOut);
  }

  @Test
  public void testReadyPartitionDoesNotWaitForOutstandingRevive() throws Exception {
    PushState state = startMergedPush(retryIntegrationTestConf(), 2);
    mergedCallbacks.remove().onFailure(new IOException("push failed"));
    shuffleClient.reducePartitionMap.get(TEST_SHUFFLE_ID).put(0, location(0, 2, 20000));
    takeReviveRequest(shuffleClient).reviveStatus = StatusCode.SUCCESS.getValue();
    ReviveRequest pending = takeReviveRequest(shuffleClient);
    mergedRetries.remove().run();
    assertEquals(1, mergedCallbacks.size());
    verify(clientFactory).createClient("localhost", 20000);
    shuffleClient.reducePartitionMap.get(TEST_SHUFFLE_ID).put(1, location(1, 2, 20001));
    pending.reviveStatus = StatusCode.SUCCESS.getValue();
    mergedRetries.remove().run();
    verify(clientFactory).createClient("localhost", 20001);
    verify(shuffleClient, times(1))
        .addAndGetReviveRequests(anyInt(), anyInt(), anyInt(), any(), any());
    completeMergedRetries(state, 2);
  }

  @Test(timeout = 30000)
  public void testReadyGroupProceedsWhileSiblingWaitsForRevive() throws Exception {
    PushState state = startMergedPush(retryIntegrationTestConf(), 2);
    mergedCallbacks.remove().onFailure(new IOException("push failed"));
    int busyId = state.nextBatchId();
    String busyWorker = primaryLocation.hostAndPushPort();
    state.addBatch(busyId, 1, busyWorker);
    shuffleClient.reducePartitionMap.get(TEST_SHUFFLE_ID).put(0, primaryLocation);
    takeReviveRequest(shuffleClient).reviveStatus = StatusCode.SUCCESS.getValue();
    takeReviveRequest(shuffleClient).reviveStatus = StatusCode.REVIVE_FAILED.getValue();
    mergedRetries.remove().run();
    assertTrue(mergedCallbacks.isEmpty());
    ReviveRequest second = takeReviveRequest(shuffleClient);
    assertEquals(1, second.partitionId);
    assertEquals(2, mergedRetries.size());
    // Run both tasks serially as on a one-thread retry pool. The second revive is still pending.
    mergedRetries.remove().run();
    state.removeBatch(busyId, busyWorker);
    mergedRetries.remove().run();
    assertEquals(1, mergedCallbacks.size());
    shuffleClient.reducePartitionMap.get(TEST_SHUFFLE_ID).put(1, location(1, 2, 20001));
    second.reviveStatus = StatusCode.SUCCESS.getValue();
    mergedRetries.remove().run();
    verify(clientFactory).createClient("localhost", 20001);
    completeMergedRetries(state, 2);
  }

  private CelebornConf limitedPushConf(int total) {
    CelebornConf conf = retryIntegrationTestConf();
    conf.set(CelebornConf.CLIENT_PUSH_MAX_REQS_IN_FLIGHT_TOTAL().key(), Integer.toString(total));
    conf.set(CelebornConf.CLIENT_PUSH_MAX_REQS_IN_FLIGHT_PERWORKER().key(), "1");
    conf.set(CelebornConf.CLIENT_PUSH_LIMIT_IN_FLIGHT_TIMEOUT().key(), "100ms");
    conf.set(CelebornConf.CLIENT_PUSH_LIMIT_IN_FLIGHT_SLEEP_INTERVAL().key(), "1ms");
    return conf;
  }

  private PushState queueMergedRetry(CelebornConf conf, int partitions) throws Exception {
    PushState state = startMergedPush(conf, partitions);
    mergedCallbacks.remove().onFailure(new IOException("push failed"));
    for (int i = 0; i < partitions; i++) {
      shuffleClient.reducePartitionMap.get(TEST_SHUFFLE_ID).put(i, location(i, 2, 20000));
      takeReviveRequest(shuffleClient).reviveStatus = StatusCode.SUCCESS.getValue();
    }
    return state;
  }

  @Test
  public void testDeferredGroupFollowsNewEpochAndSplitsByReplica() throws Exception {
    CelebornConf conf = limitedPushConf(3);
    conf.set(CelebornConf.CLIENT_PUSH_MAX_REVIVE_TIMES().key(), "1");
    conf.set(CelebornConf.CLIENT_PUSH_EXCLUDE_WORKER_ON_FAILURE_ENABLED().key(), "true");
    PushState state = queueMergedRetry(conf, 2);
    String oldWorker = "localhost:20000";
    int busy = state.nextBatchId();
    state.addBatch(busy, 1, oldWorker);
    mergedRetries.remove().run();
    assertTrue(mergedCallbacks.isEmpty());

    shuffleClient.excludeWorkerByCause(StatusCode.PUSH_DATA_TIMEOUT_PRIMARY, location(0, 2, 20000));
    for (int i = 0; i < 2; i++) {
      PartitionLocation latest = location(i, 3, 20001);
      latest.setPeer(location(i, 3, 21000 + i));
      shuffleClient.reducePartitionMap.get(TEST_SHUFFLE_ID).put(i, latest);
    }
    state.removeBatch(busy, oldWorker);
    mergedRetries.remove().run();
    assertEquals(1, state.remainingAllowPushes(oldWorker));
    assertEquals(1, mergedCallbacks.size());
    mergedCallbacks.remove().onSuccess(ByteBuffer.wrap(new byte[] {StatusCode.SUCCESS.getValue()}));
    mergedRetries.remove().run();
    verify(clientFactory, times(0)).createClient("localhost", 20000);
    verify(clientFactory, times(2)).createClient("localhost", 20001);
    ArgumentCaptor<PushMergedData> sent = ArgumentCaptor.forClass(PushMergedData.class);
    verify(client, times(3)).pushMergedData(sent.capture(), anyLong(), any());
    Set<String> ids = new HashSet<>();
    for (PushMergedData request : sent.getAllValues().subList(1, 3)) {
      assertEquals(1, request.partitionUniqueIds.length);
      ids.add(request.partitionUniqueIds[0]);
    }
    assertTrue(ids.contains(location(0, 3, 20001).getUniqueId()));
    assertTrue(ids.contains(location(1, 3, 20001).getUniqueId()));
    completeMergedRetries(state, 1);
  }

  @Test
  public void testReviveHandsOffBeforeConnecting() throws Exception {
    PushState state = queueMergedRetry(limitedPushConf(2), 1);
    when(clientFactory.createClient("localhost", 20000))
        .thenAnswer(
            invocation -> {
              int other = state.nextBatchId();
              assertTrue(state.reserveBatch(other, 1, "localhost:20001"));
              state.removeBatch(other, "localhost:20001");
              return client;
            });
    mergedRetries.remove().run();
    completeMergedRetries(state, 1);
  }

  @Test
  public void testMergedRetryCapacityTimeoutReachesMapperEnd() throws Exception {
    PushState state = queueMergedRetry(limitedPushConf(2), 1);
    AtomicLong clock = new AtomicLong();
    doAnswer(invocation -> clock.get()).when(shuffleClient).retryNanoTime();
    String worker = "localhost:20000";
    int busy = state.nextBatchId();
    state.addBatch(busy, 1, worker);
    mergedRetries.remove().run();
    clock.set(TimeUnit.MILLISECONDS.toNanos(80));
    mergedRetries.remove().run();
    clock.set(TimeUnit.MILLISECONDS.toNanos(110));
    state.removeBatch(busy, worker);
    mergedRetries.remove().run();
    assertTrue(mergedRetries.isEmpty());
    assertTrue(mergedCallbacks.isEmpty());
    assertEquals(1, state.remainingAllowPushes(worker));
    IOException failure =
        assertThrows(
            IOException.class,
            () -> shuffleClient.mapperEnd(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID, 1, 1));
    assertTrue(failure.getCause().getMessage().contains("retry capacity"));
  }

  @Test
  public void testAttemptEndsDuringRetryConnection() throws Exception {
    PushState state = queueMergedRetry(limitedPushConf(2), 1);
    when(clientFactory.createClient("localhost", 20000))
        .thenAnswer(
            invocation -> {
              assertThrows(
                  IOException.class,
                  () ->
                      shuffleClient.mapperEnd(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID, 1, 1));
              return client;
            });
    mergedRetries.remove().run();
    assertTrue(mergedCallbacks.isEmpty());
    assertFalse(state.limitZeroInFlight());
  }

  @Test
  public void testEndedAttemptDoesNotRequeueFailedRevive() throws Exception {
    PushState state = startMergedPush(limitedPushConf(2), 1);
    mergedCallbacks.remove().onFailure(new IOException("push failed"));
    takeReviveRequest(shuffleClient).reviveStatus = StatusCode.REVIVE_FAILED.getValue();
    assertThrows(
        IOException.class,
        () -> shuffleClient.mapperEnd(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID, 1, 1));
    mergedRetries.remove().run();
    verify(shuffleClient, times(1))
        .addAndGetReviveRequests(anyInt(), anyInt(), anyInt(), any(), any());
    assertTrue(mergedRetries.isEmpty());
    assertFalse(state.limitZeroInFlight());
  }

  @Test
  public void testFlushLosingLastSlotToRetryRetainsBufferedBatches() throws Exception {
    PushState state = queueMergedRetry(limitedPushConf(2), 1);
    String worker = "localhost:20000";
    Pair<String, String> address = Pair.of(worker, null);
    DataBatches buffer = spy(new DataBatches());
    state.batchesMap.put(address, buffer);
    buffer.addDataBatch(location(0, 2, 20000), state.nextBatchId(), TEST_BUF1);
    // Resume the retry after the flush has selected its payload and before it can register.
    doAnswer(
            invocation -> {
              Object bytes = invocation.callRealMethod();
              mergedRetries.remove().run();
              return bytes;
            })
        .doCallRealMethod()
        .when(buffer)
        .requestSize(anyInt());
    assertThrows(
        IOException.class,
        () -> shuffleClient.pushMergedData(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID));
    assertEquals(TEST_BUF1.length, buffer.getTotalSize());
    assertEquals(0, state.remainingAllowPushes(worker));
    assertEquals(1, mergedCallbacks.size());

    byte[] large = new byte[1024];
    assertThrows(
        IOException.class,
        () ->
            shuffleClient.mergeData(
                TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID, 0, large, 0, large.length, 1, 1));
    assertEquals(TEST_BUF1.length + BATCH_HEADER_SIZE + large.length, buffer.getTotalSize());
    assertThrows(
        IOException.class,
        () ->
            shuffleClient.pushData(
                TEST_SHUFFLE_ID,
                TEST_MAP_ID,
                TEST_ATTEMPT_ID,
                0,
                TEST_BUF1,
                0,
                TEST_BUF1.length,
                1,
                1));
    assertEquals(1, mergedCallbacks.size());
    mergedCallbacks.remove().onSuccess(ByteBuffer.wrap(new byte[] {StatusCode.SUCCESS.getValue()}));
    shuffleClient.pushMergedData(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID);
    assertEquals(0, buffer.getTotalSize());
    completeMergedRetries(state, 1);
  }

  @Test
  public void testReadyMergedRetryHasPriorityOverNewPushesToSameWorker() throws Exception {
    PushState state = new PushState(limitedPushConf(2));
    String worker = "worker:1235";
    state.addPendingMergedRetry(worker, 1);
    assertTrue(state.limitZeroInFlight());
    assertTrue(state.limitMaxInFlight(worker));
    assertFalse(state.limitMaxInFlight("other:1235"));
    Integer id = state.tryReserveMergedRetry(worker, 1);
    assertNotNull(id);
    assertEquals(0, state.remainingAllowPushes(worker));
    assertTrue(state.limitMaxInFlight(worker));
    assertTrue(state.limitZeroInFlight());
    state.removeBatch(id, worker);
    assertFalse(state.limitZeroInFlight());
    assertFalse(state.limitMaxInFlight(worker));
  }

  @Test
  public void testMergedRetrySchedulingFailureReachesMapperEnd() throws Exception {
    startMergedPush(retryIntegrationTestConf(), 1);
    RejectedExecutionException rejected = new RejectedExecutionException("retry pool closed");
    doAnswer(
            invocation -> {
              throw rejected;
            })
        .when(shuffleClient)
        .scheduleRetry(any(Runnable.class), anyLong());

    mergedCallbacks
        .remove()
        .onSuccess(ByteBuffer.wrap(new byte[] {StatusCode.HARD_SPLIT.getValue()}));
    IOException failure =
        assertThrows(
            IOException.class,
            () -> shuffleClient.mapperEnd(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID, 1, 1));
    assertSame(rejected, failure.getCause());
  }

  @Test
  public void testConcurrentRetriesCannotReserveTheSameLastSlot() throws Exception {
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.CLIENT_PUSH_MAX_REQS_IN_FLIGHT_TOTAL().key(), "1");
    PushState state = new PushState(conf);
    state.addPendingMergedRetry("first:1235", 1);
    state.addPendingMergedRetry("second:1235", 1);
    CountDownLatch start = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      java.util.concurrent.Future<Boolean> first =
          executor.submit(
              () -> {
                start.await();
                return state.tryReserveMergedRetry("first:1235", 1) != null;
              });
      java.util.concurrent.Future<Boolean> second =
          executor.submit(
              () -> {
                start.await();
                return state.tryReserveMergedRetry("second:1235", 1) != null;
              });
      start.countDown();
      assertNotEquals(first.get(5, TimeUnit.SECONDS), second.get(5, TimeUnit.SECONDS));
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void testByteCapacityIncludesTheNewRequest() throws IOException {
    CelebornConf conf = limitedPushConf(1);
    conf.set(CelebornConf.CLIENT_PUSH_MAX_BYTES_SIZE_IN_FLIGHT_ENABLED().key(), "true");
    conf.set(CelebornConf.CLIENT_PUSH_MAX_BYTES_SIZE_IN_FLIGHT_TOTAL().key(), "10b");
    conf.set(CelebornConf.CLIENT_PUSH_MAX_BYTES_SIZE_IN_FLIGHT_PERWORKER().key(), "10b");
    PushState state = new PushState(conf);
    String worker = "worker:1235";
    state.addBatch(state.nextBatchId(), 4, worker);
    state.addPendingMergedRetry(worker, 7);
    state.addPendingMergedRetry(worker, 6);
    state.addPendingMergedRetry(worker, 1);
    assertNull(state.tryReserveMergedRetry(worker, 7));
    Integer retry = state.tryReserveMergedRetry(worker, 6);
    assertNotNull(retry);
    assertNull(state.tryReserveMergedRetry(worker, 1));
    state.removeBatch(retry, worker);
    state.removePendingMergedRetry(worker, 7);
    state.removePendingMergedRetry(worker, 1);
    assertFalse(state.reserveBatch(state.nextBatchId(), 7, worker));
    assertTrue(state.reserveBatch(state.nextBatchId(), 6, worker));
  }

  private CelebornConf retryIntegrationTestConf() {
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.CLIENT_PUSH_RETRY_BACKOFF_INITIAL().key(), "100ms");
    conf.set(CelebornConf.CLIENT_PUSH_RETRY_BACKOFF_MAX().key(), "400ms");
    conf.set(CelebornConf.CLIENT_PUSH_RETRY_BACKOFF_JITTER().key(), "0");
    conf.set(CelebornConf.CLIENT_PUSH_REVIVE_INTERVAL().key(), "1h");
    return conf;
  }

  private ReviveRequest takeReviveRequest(ShuffleClientImpl client) throws Exception {
    Field reviveManagerField = ShuffleClientImpl.class.getDeclaredField("reviveManager");
    reviveManagerField.setAccessible(true);
    ReviveManager reviveManager = (ReviveManager) reviveManagerField.get(client);
    ReviveRequest request = reviveManager.requestQueue.poll();
    assertNotNull(request);
    return request;
  }

  @Test
  public void testPushData() throws IOException, InterruptedException {
    for (CompressionCodec codec : CompressionCodec.values()) {
      CelebornConf conf = setupEnv(codec);

      int pushDataLen =
          shuffleClient.pushData(
              TEST_SHUFFLE_ID,
              TEST_ATTEMPT_ID,
              TEST_ATTEMPT_ID,
              TEST_REDUCRE_ID,
              TEST_BUF1,
              0,
              TEST_BUF1.length,
              1,
              1);

      if (codec.equals(CompressionCodec.NONE)) {
        assertEquals(TEST_BUF1.length + BATCH_HEADER_SIZE, pushDataLen);
      } else {
        Compressor compressor = Compressor.getCompressor(conf);
        compressor.compress(TEST_BUF1, 0, TEST_BUF1.length);
        final int compressedTotalSize = compressor.getCompressedTotalSize();
        assertEquals(compressedTotalSize + BATCH_HEADER_SIZE, pushDataLen);
      }
    }
  }

  @Test
  public void testPushDataAndInterrupted() throws IOException, InterruptedException {
    CelebornConf conf = setupEnv(CompressionCodec.NONE, StatusCode.SUCCESS, true);
    try {
      shuffleClient.pushData(
          TEST_SHUFFLE_ID,
          TEST_ATTEMPT_ID,
          TEST_ATTEMPT_ID,
          TEST_REDUCRE_ID,
          TEST_BUF1,
          0,
          TEST_BUF1.length,
          1,
          1);
      Thread.sleep(10 * 1000); // waiting for interrupt
      fail();
    } catch (Exception e) {
      if (e instanceof InterruptedException) {
        assertTrue(true);
      } else {
        fail();
      }
    }
  }

  @Test
  public void testMergeData() throws IOException, InterruptedException {
    for (CompressionCodec codec : CompressionCodec.values()) {
      CelebornConf conf = setupEnv(codec);

      int mergeSize =
          shuffleClient.mergeData(
              TEST_SHUFFLE_ID,
              TEST_ATTEMPT_ID,
              TEST_ATTEMPT_ID,
              TEST_REDUCRE_ID,
              TEST_BUF1,
              0,
              TEST_BUF1.length,
              1,
              1);

      if (codec.equals(CompressionCodec.NONE)) {
        assertEquals(TEST_BUF1.length + BATCH_HEADER_SIZE, mergeSize);
      } else {
        Compressor compressor = Compressor.getCompressor(conf);
        compressor.compress(TEST_BUF1, 0, TEST_BUF1.length);
        final int compressedTotalSize = compressor.getCompressedTotalSize();
        assertEquals(compressedTotalSize + BATCH_HEADER_SIZE, mergeSize);
      }

      byte[] buf1k = RandomStringUtils.random(4000).getBytes(StandardCharsets.UTF_8);
      int largeMergeSize =
          shuffleClient.mergeData(
              TEST_SHUFFLE_ID,
              TEST_ATTEMPT_ID,
              TEST_ATTEMPT_ID,
              TEST_REDUCRE_ID,
              buf1k,
              0,
              buf1k.length,
              1,
              1);

      if (codec.equals(CompressionCodec.NONE)) {
        assertEquals(buf1k.length + BATCH_HEADER_SIZE, largeMergeSize);
      } else {
        Compressor compressor = Compressor.getCompressor(conf);
        compressor.compress(buf1k, 0, buf1k.length);
        final int compressedTotalSize = compressor.getCompressedTotalSize();
        assertEquals(compressedTotalSize + BATCH_HEADER_SIZE, largeMergeSize);
      }
    }
  }

  @Test
  public void testRegisterShuffleFailed() throws IOException, InterruptedException {
    verifyRegisterShuffleFailure(StatusCode.SLOT_NOT_AVAILABLE);
    verifyRegisterShuffleFailure(StatusCode.RESERVE_SLOTS_FAILED);
    verifyRegisterShuffleFailure(StatusCode.REQUEST_FAILED);
  }

  private void verifyRegisterShuffleFailure(StatusCode statusCode)
      throws IOException, InterruptedException {
    setupEnv(CompressionCodec.NONE, statusCode);
    CelebornIOException e =
        assertThrows(
            CelebornIOException.class,
            () ->
                shuffleClient.pushData(
                    TEST_SHUFFLE_ID,
                    TEST_ATTEMPT_ID,
                    TEST_ATTEMPT_ID,
                    TEST_REDUCRE_ID,
                    TEST_BUF1,
                    0,
                    TEST_BUF1.length,
                    1,
                    1));
    assertTrue(
        e.getMessage()
            .contains("Register shuffle failed for shuffle 1, reason: " + statusCode.name()));
  }

  @After
  public void closeShuffleClient() {
    if (shuffleClient != null) {
      shuffleClient.shutdown();
      shuffleClient = null;
    }
  }

  private CelebornConf setupEnv(CompressionCodec codec) throws IOException, InterruptedException {
    return setupEnv(codec, StatusCode.SUCCESS);
  }

  private CelebornConf setupEnv(CompressionCodec codec, StatusCode statusCode)
      throws IOException, InterruptedException {
    return setupEnv(codec, statusCode, false);
  }

  private CelebornConf setupEnv(
      CompressionCodec codec, StatusCode statusCode, boolean interruptWhenPushData)
      throws IOException, InterruptedException {
    return setupEnv(new CelebornConf(), codec, statusCode, interruptWhenPushData);
  }

  private CelebornConf setupEnv(
      CelebornConf conf,
      CompressionCodec codec,
      StatusCode statusCode,
      boolean interruptWhenPushData)
      throws IOException, InterruptedException {
    // Codec and registration tests call setupEnv more than once.
    closeShuffleClient();
    conf.set(CelebornConf.SHUFFLE_COMPRESSION_CODEC().key(), codec.name());
    conf.set(CelebornConf.CLIENT_PUSH_RETRY_THREADS().key(), "1");
    conf.set(CelebornConf.CLIENT_PUSH_BUFFER_MAX_SIZE().key(), "1K");
    shuffleClient =
        new ShuffleClientImpl(TEST_APPLICATION_ID, conf, new UserIdentifier("mock", "mock"));

    primaryLocation.setPeer(replicaLocation);
    when(endpointRef.askSync(any(), any(), any()))
        .thenAnswer(
            t ->
                RegisterShuffleResponse$.MODULE$.apply(
                    statusCode, new PartitionLocation[] {primaryLocation}, SerdeVersion.V1));

    when(endpointRef.askSync(any(), any(), any(Integer.class), any(Long.class), any()))
        .thenAnswer(
            t ->
                RegisterShuffleResponse$.MODULE$.apply(
                    statusCode, new PartitionLocation[] {primaryLocation}, SerdeVersion.V1));

    shuffleClient.setupLifecycleManagerRef(endpointRef);

    ChannelFuture mockedFuture =
        new ChannelFuture() {
          @Override
          public Channel channel() {
            return null;
          }

          @Override
          public ChannelFuture addListener(
              GenericFutureListener<? extends Future<? super Void>> listener) {
            return null;
          }

          @SafeVarargs
          @Override
          public final ChannelFuture addListeners(
              GenericFutureListener<? extends Future<? super Void>>... listeners) {
            return null;
          }

          @Override
          public ChannelFuture removeListener(
              GenericFutureListener<? extends Future<? super Void>> listener) {
            return null;
          }

          @SafeVarargs
          @Override
          public final ChannelFuture removeListeners(
              GenericFutureListener<? extends Future<? super Void>>... listeners) {
            return null;
          }

          @Override
          public ChannelFuture sync() {
            return null;
          }

          @Override
          public ChannelFuture syncUninterruptibly() {
            return null;
          }

          @Override
          public ChannelFuture await() {
            return null;
          }

          @Override
          public ChannelFuture awaitUninterruptibly() {
            return null;
          }

          @Override
          public boolean isVoid() {
            return false;
          }

          @Override
          public boolean isSuccess() {
            return true;
          }

          @Override
          public boolean isCancellable() {
            return false;
          }

          @Override
          public Throwable cause() {
            return null;
          }

          @Override
          public boolean await(long timeout, TimeUnit unit) {
            return true;
          }

          @Override
          public boolean await(long timeoutMillis) {
            return true;
          }

          @Override
          public boolean awaitUninterruptibly(long timeout, TimeUnit unit) {
            return true;
          }

          @Override
          public boolean awaitUninterruptibly(long timeoutMillis) {
            return true;
          }

          @Override
          public Void getNow() {
            return null;
          }

          @Override
          public boolean cancel(boolean mayInterruptIfRunning) {
            return false;
          }

          @Override
          public boolean isCancelled() {
            return false;
          }

          @Override
          public boolean isDone() {
            return true;
          }

          @Override
          public Void get() {
            return null;
          }

          @SuppressWarnings("NullableProblems")
          @Override
          public Void get(long timeout, TimeUnit unit) {
            return null;
          }
        };

    if (interruptWhenPushData) {
      willAnswer(
              invocation -> {
                throw new InterruptedException("test");
              })
          .given(client)
          .pushData(any(), anyLong(), any());
    } else {
      when(client.pushData(any(), anyLong(), any())).thenAnswer(t -> mockedFuture);
    }
    when(clientFactory.createClient(
            primaryLocation.getHost(), primaryLocation.getPushPort(), TEST_REDUCRE_ID))
        .thenAnswer(t -> client);

    when(client.pushMergedData(any(), anyLong(), any())).thenAnswer(t -> mockedFuture);
    when(clientFactory.createClient(primaryLocation.getHost(), primaryLocation.getPushPort()))
        .thenAnswer(t -> client);

    if (shuffleClient.dataClientFactory != null) {
      shuffleClient.dataClientFactory.close();
    }
    shuffleClient.dataClientFactory = clientFactory;
    return conf;
  }

  @Test
  public void testUpdateReducerFileGroupInterrupted() throws InterruptedException {
    CelebornConf conf = new CelebornConf();
    conf.set("celeborn.client.spark.stageRerun.enabled", "true");
    Map<Integer, Set<PartitionLocation>> locations = new HashMap<>();
    when(endpointRef.askSync(any(), any(), any()))
        .thenAnswer(
            t -> {
              Thread.sleep(60 * 1000);
              return GetReducerFileGroupResponse$.MODULE$.apply(
                  StatusCode.SUCCESS,
                  locations,
                  new int[0],
                  Collections.emptySet(),
                  Collections.emptyMap(),
                  new byte[0],
                  SerdeVersion.V1);
            });

    when(endpointRef.askSync(any(), any(), any(Integer.class), any(Long.class), any()))
        .thenAnswer(
            t -> {
              Thread.sleep(60 * 1000);
              return GetReducerFileGroupResponse$.MODULE$.apply(
                  StatusCode.SUCCESS,
                  locations,
                  new int[0],
                  Collections.emptySet(),
                  Collections.emptyMap(),
                  new byte[0],
                  SerdeVersion.V1);
            });

    shuffleClient =
        new ShuffleClientImpl(TEST_APPLICATION_ID, conf, new UserIdentifier("mock", "mock"));
    shuffleClient.setupLifecycleManagerRef(endpointRef);

    AtomicReference<Exception> exceptionRef = new AtomicReference<>();
    Thread thread =
        new Thread(
            new Runnable() {
              @Override
              public void run() {
                try {
                  shuffleClient.updateFileGroup(0, 0);
                } catch (CelebornIOException e) {
                  exceptionRef.set(e);
                }
              }
            });

    thread.start();
    Thread.sleep(1000);
    thread.interrupt();
    Thread.sleep(1000);

    Exception exception = exceptionRef.get();
    Assert.assertTrue(exception.getCause() instanceof InterruptedException);
  }

  @Test
  public void testUpdateReducerFileGroupNonFetchFailureExceptions() {
    CelebornConf conf = new CelebornConf();
    conf.set("celeborn.client.spark.stageRerun.enabled", "true");
    Map<Integer, Set<PartitionLocation>> locations = new HashMap<>();
    when(endpointRef.askSync(any(), any(), any()))
        .thenAnswer(
            t -> {
              return GetReducerFileGroupResponse$.MODULE$.apply(
                  StatusCode.SHUFFLE_UNREGISTERED,
                  locations,
                  new int[0],
                  Collections.emptySet(),
                  Collections.emptyMap(),
                  new byte[0],
                  SerdeVersion.V1);
            });

    when(endpointRef.askSync(any(), any(), any(Integer.class), any(Long.class), any()))
        .thenAnswer(
            t -> {
              return GetReducerFileGroupResponse$.MODULE$.apply(
                  StatusCode.SHUFFLE_UNREGISTERED,
                  locations,
                  new int[0],
                  Collections.emptySet(),
                  Collections.emptyMap(),
                  new byte[0],
                  SerdeVersion.V1);
            });

    shuffleClient =
        new ShuffleClientImpl(TEST_APPLICATION_ID, conf, new UserIdentifier("mock", "mock"));
    shuffleClient.setupLifecycleManagerRef(endpointRef);

    try {
      shuffleClient.updateFileGroup(0, 0);
    } catch (CelebornIOException e) {
      Assert.assertTrue(e.getCause() == null);
    }

    when(endpointRef.askSync(any(), any(), any()))
        .thenAnswer(
            t -> {
              return GetReducerFileGroupResponse$.MODULE$.apply(
                  StatusCode.STAGE_END_TIMEOUT,
                  locations,
                  new int[0],
                  Collections.emptySet(),
                  Collections.emptyMap(),
                  new byte[0],
                  SerdeVersion.V1);
            });

    when(endpointRef.askSync(any(), any(), any(Integer.class), any(Long.class), any()))
        .thenAnswer(
            t -> {
              return GetReducerFileGroupResponse$.MODULE$.apply(
                  StatusCode.STAGE_END_TIMEOUT,
                  locations,
                  new int[0],
                  Collections.emptySet(),
                  Collections.emptyMap(),
                  new byte[0],
                  SerdeVersion.V1);
            });

    shuffleClient =
        new ShuffleClientImpl(TEST_APPLICATION_ID, conf, new UserIdentifier("mock", "mock"));
    shuffleClient.setupLifecycleManagerRef(endpointRef);

    try {
      shuffleClient.updateFileGroup(0, 0);
    } catch (CelebornIOException e) {
      Assert.assertTrue(e.getCause() == null);
    }

    when(endpointRef.askSync(any(), any(), any()))
        .thenAnswer(
            t -> {
              return GetReducerFileGroupResponse$.MODULE$.apply(
                  StatusCode.SHUFFLE_DATA_LOST,
                  locations,
                  new int[0],
                  Collections.emptySet(),
                  Collections.emptyMap(),
                  new byte[0],
                  SerdeVersion.V1);
            });

    when(endpointRef.askSync(any(), any(), any(Integer.class), any(Long.class), any()))
        .thenAnswer(
            t -> {
              return GetReducerFileGroupResponse$.MODULE$.apply(
                  StatusCode.SHUFFLE_DATA_LOST,
                  locations,
                  new int[0],
                  Collections.emptySet(),
                  Collections.emptyMap(),
                  new byte[0],
                  SerdeVersion.V1);
            });

    shuffleClient =
        new ShuffleClientImpl(TEST_APPLICATION_ID, conf, new UserIdentifier("mock", "mock"));
    shuffleClient.setupLifecycleManagerRef(endpointRef);

    try {
      shuffleClient.updateFileGroup(0, 0);
    } catch (CelebornIOException e) {
      Assert.assertTrue(e.getCause() == null);
    }
  }

  @Test
  public void testUpdateReducerFileGroupTimeout() throws InterruptedException {
    CelebornConf conf = new CelebornConf();
    conf.set("celeborn.client.rpc.getReducerFileGroup.askTimeout", "1ms");

    when(endpointRef.askSync(any(), any(), any()))
        .thenAnswer(
            invocation -> {
              throw new RpcTimeoutException(
                  "Rpc timeout", new TimeoutException("ask sync timeout"));
            });
    when(endpointRef.askSync(any(), any(), any(Integer.class), any(Long.class), any()))
        .thenAnswer(
            invocation -> {
              throw new RpcTimeoutException(
                  "Rpc timeout", new TimeoutException("ask sync timeout"));
            });

    shuffleClient =
        new ShuffleClientImpl(TEST_APPLICATION_ID, conf, new UserIdentifier("mock", "mock"));
    shuffleClient.setupLifecycleManagerRef(endpointRef);

    AtomicReference<Exception> exceptionRef = new AtomicReference<>();

    try {
      shuffleClient.updateFileGroup(0, 0);
    } catch (CelebornIOException e) {
      exceptionRef.set(e);
    }

    Exception exception = exceptionRef.get();
    Assert.assertTrue(exception.getCause() instanceof TimeoutException);
  }

  @Test
  public void testUpdateReducerFileGroupConcurrentLoadIssuesSingleRpc()
      throws InterruptedException {
    // Concurrent first-time loads must dedup to a single GetReducerFileGroup RPC (the RPC once
    // ran under reduceFileGroupsMap's bin lock, convoying every reduce task of the shuffle).
    CelebornConf conf = new CelebornConf();
    AtomicInteger rpcCount = new AtomicInteger(0);
    when(endpointRef.askSync(any(), any(), any(Integer.class), any(Long.class), any()))
        .thenAnswer(
            t -> {
              rpcCount.incrementAndGet();
              Thread.sleep(500);
              return GetReducerFileGroupResponse$.MODULE$.apply(
                  StatusCode.SUCCESS,
                  new HashMap<>(),
                  new int[0],
                  Collections.emptySet(),
                  Collections.emptyMap(),
                  new byte[0],
                  SerdeVersion.V1);
            });

    shuffleClient =
        new ShuffleClientImpl(TEST_APPLICATION_ID, conf, new UserIdentifier("mock", "mock"));
    shuffleClient.setupLifecycleManagerRef(endpointRef);

    int threads = 16;
    CountDownLatch done = new CountDownLatch(threads);
    AtomicReference<Exception> failure = new AtomicReference<>();
    Thread[] workers = new Thread[threads];
    for (int i = 0; i < threads; i++) {
      Thread t =
          new Thread(
              () -> {
                try {
                  shuffleClient.updateFileGroup(0, 0);
                } catch (Exception e) {
                  failure.compareAndSet(null, e);
                } finally {
                  done.countDown();
                }
              },
              "test-updateFileGroup-" + i);
      t.setDaemon(true);
      workers[i] = t;
      t.start();
    }
    Assert.assertTrue("all callers should finish", done.await(30, TimeUnit.SECONDS));
    Assert.assertNull(failure.get());
    Assert.assertEquals("first-time load must issue exactly one RPC", 1, rpcCount.get());
  }

  @Test
  public void testSuccessfulReadReducePartitionEnd() throws IOException {
    CelebornConf conf = new CelebornConf();
    shuffleClient =
        new ShuffleClientImpl(TEST_APPLICATION_ID, conf, new UserIdentifier("mock", "mock"));
    shuffleClient.setupLifecycleManagerRef(endpointRef);

    ClassTag<PbReadReducerPartitionEndResponse> classTag =
        ClassTag$.MODULE$.apply(PbReadReducerPartitionEndResponse.class);
    PbReadReducerPartitionEndResponse mockResponse =
        PbReadReducerPartitionEndResponse.newBuilder()
            .setStatus(StatusCode.SUCCESS.getValue())
            .build();
    when(endpointRef.askSync(any(PbReadReducerPartitionEnd.class), any(), eq(classTag)))
        .thenReturn(mockResponse);

    shuffleClient.readReducerPartitionEnd(1, 2, 3, 4, 12345, 10000L);
  }

  @Test
  public void testFailedReadReducerPartitionEnd() throws IOException {
    CelebornConf conf = new CelebornConf();
    shuffleClient =
        new ShuffleClientImpl(TEST_APPLICATION_ID, conf, new UserIdentifier("mock", "mock"));
    shuffleClient.setupLifecycleManagerRef(endpointRef);
    ClassTag<PbReadReducerPartitionEndResponse> classTag =
        ClassTag$.MODULE$.apply(PbReadReducerPartitionEndResponse.class);

    String errorMsg = "Test error message";
    PbReadReducerPartitionEndResponse mockResponse =
        PbReadReducerPartitionEndResponse.newBuilder()
            .setStatus(StatusCode.READ_REDUCER_PARTITION_END_FAILED.getValue())
            .setErrorMsg(errorMsg)
            .build();

    when(endpointRef.askSync(any(PbReadReducerPartitionEnd.class), any(), eq(classTag)))
        .thenReturn(mockResponse);

    try {
      shuffleClient.readReducerPartitionEnd(1, 2, 3, 4, 12345, 10000L);
    } catch (CelebornIOException e) {
      Assert.assertEquals(errorMsg, e.getMessage());
    }
  }

  @Test
  public void testCorrectParametersPassedInRequest() throws IOException {
    CelebornConf conf = new CelebornConf();
    shuffleClient =
        new ShuffleClientImpl(TEST_APPLICATION_ID, conf, new UserIdentifier("mock", "mock"));
    shuffleClient.setupLifecycleManagerRef(endpointRef);

    int shuffleId = 123;
    int partitionId = 456;
    int startMapIndex = 0;
    int endMapIndex = 10;
    int crc32 = 98765;
    long bytesWritten = 54321L;

    PbReadReducerPartitionEndResponse mockResponse =
        PbReadReducerPartitionEndResponse.newBuilder()
            .setStatus(StatusCode.SUCCESS.getValue())
            .build();
    ArgumentCaptor<PbReadReducerPartitionEnd> requestCaptor =
        ArgumentCaptor.forClass(PbReadReducerPartitionEnd.class);
    ClassTag<PbReadReducerPartitionEndResponse> classTag =
        ClassTag$.MODULE$.apply(PbReadReducerPartitionEndResponse.class);

    when(endpointRef.askSync(requestCaptor.capture(), any(), eq(classTag)))
        .thenReturn(mockResponse);

    shuffleClient.readReducerPartitionEnd(
        shuffleId, partitionId, startMapIndex, endMapIndex, crc32, bytesWritten);
    PbReadReducerPartitionEnd capturedRequest = requestCaptor.getValue();
    assertEquals(shuffleId, capturedRequest.getShuffleId());
    assertEquals(partitionId, capturedRequest.getPartitionId());
    assertEquals(startMapIndex, capturedRequest.getStartMaxIndex());
    assertEquals(endMapIndex, capturedRequest.getEndMapIndex());
    assertEquals(crc32, capturedRequest.getCrc32());
    assertEquals(bytesWritten, capturedRequest.getBytesWritten());
  }

  @Test
  public void testComputeBatchCRCAccumulatesCorrectly() {
    CelebornConf conf = new CelebornConf();
    conf.set("celeborn.client.shuffle.integrityCheck.enabled", "true");
    shuffleClient =
        new ShuffleClientImpl(TEST_APPLICATION_ID, conf, new UserIdentifier("mock", "mock"));
    shuffleClient.setupLifecycleManagerRef(endpointRef);

    byte[] batch0 = "hello world".getBytes(StandardCharsets.UTF_8);
    byte[] batch1a = "foo".getBytes(StandardCharsets.UTF_8);
    byte[] batch1b = "bar".getBytes(StandardCharsets.UTF_8);

    shuffleClient.computeBatchCRC(
        TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID, 0, batch0, 0, batch0.length);
    shuffleClient.computeBatchCRC(
        TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID, 1, batch1a, 0, batch1a.length);
    shuffleClient.computeBatchCRC(
        TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID, 1, batch1b, 0, batch1b.length);

    PushState pushState =
        shuffleClient.getPushState(Utils.makeMapKey(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID));

    int numPartitions = 2;
    int[] crcPerPartition = pushState.getCRC32PerPartition(true, numPartitions);
    long[] bytesPerPartition = pushState.getBytesWrittenPerPartition(true, numPartitions);

    // compute expected values via CommitMetadata — same code path as production
    CommitMetadata expected0 = new CommitMetadata();
    expected0.addDataWithOffsetAndLength(batch0, 0, batch0.length);
    assertEquals(expected0.getChecksum(), crcPerPartition[0]);
    assertEquals(expected0.getBytes(), bytesPerPartition[0]);

    CommitMetadata expected1 = new CommitMetadata();
    expected1.addDataWithOffsetAndLength(batch1a, 0, batch1a.length);
    expected1.addDataWithOffsetAndLength(batch1b, 0, batch1b.length);
    assertEquals(expected1.getChecksum(), crcPerPartition[1]);
    assertEquals(expected1.getBytes(), bytesPerPartition[1]);
  }

  @Test
  public void testComputeBatchCRCDisabled() {
    CelebornConf conf = new CelebornConf();
    conf.set("celeborn.client.shuffle.integrityCheck.enabled", "false");
    shuffleClient =
        new ShuffleClientImpl(TEST_APPLICATION_ID, conf, new UserIdentifier("mock", "mock"));
    shuffleClient.setupLifecycleManagerRef(endpointRef);

    byte[] data = "hello world".getBytes(StandardCharsets.UTF_8);
    shuffleClient.computeBatchCRC(
        TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID, 0, data, 0, data.length);

    PushState pushState =
        shuffleClient.getPushState(Utils.makeMapKey(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID));

    int numPartitions = 2;
    // When integrity check is disabled at the client level, computeBatchCRC is a no-op,
    // so the PushState should remain empty even though we pass true to the getter.
    int[] crcPerPartition = pushState.getCRC32PerPartition(true, numPartitions);
    long[] bytesPerPartition = pushState.getBytesWrittenPerPartition(true, numPartitions);

    for (int i = 0; i < numPartitions; i++) {
      assertEquals("Partition " + i + " CRC should be zero", 0, crcPerPartition[i]);
      assertEquals("Partition " + i + " bytes should be zero", 0, bytesPerPartition[i]);
    }
  }

  @Test
  public void testComputeBatchCRCAttemptIdConsistency() {
    CelebornConf conf = new CelebornConf();
    conf.set("celeborn.client.shuffle.integrityCheck.enabled", "true");
    shuffleClient =
        new ShuffleClientImpl(TEST_APPLICATION_ID, conf, new UserIdentifier("mock", "mock"));
    shuffleClient.setupLifecycleManagerRef(endpointRef);

    byte[] data = "test".getBytes(StandardCharsets.UTF_8);

    // Call with attemptId=0
    shuffleClient.computeBatchCRC(
        TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID, 0, data, 0, data.length);

    // PushState for attemptId=0 should have the data
    PushState pushState0 =
        shuffleClient.getPushState(Utils.makeMapKey(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID));
    int[] crc0 = pushState0.getCRC32PerPartition(true, 2);
    assertTrue(crc0[0] != 0);

    // PushState for attemptId=1 should be empty
    PushState pushState1 =
        shuffleClient.getPushState(
            Utils.makeMapKey(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID + 1));
    int[] crc1 = pushState1.getCRC32PerPartition(true, 2);
    assertEquals(0, crc1[0]);
  }
}
