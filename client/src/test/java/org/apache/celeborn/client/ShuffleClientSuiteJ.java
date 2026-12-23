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
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

import scala.reflect.ClassTag;
import scala.reflect.ClassTag$;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.local.LocalChannel;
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
import org.apache.celeborn.common.network.buffer.NioManagedBuffer;
import org.apache.celeborn.common.network.client.RpcResponseCallback;
import org.apache.celeborn.common.network.client.TransportClient;
import org.apache.celeborn.common.network.client.TransportClientFactory;
import org.apache.celeborn.common.network.client.TransportResponseHandler;
import org.apache.celeborn.common.network.protocol.PushMergedData;
import org.apache.celeborn.common.network.protocol.RpcFailure;
import org.apache.celeborn.common.network.protocol.RpcResponse;
import org.apache.celeborn.common.network.protocol.SerdeVersion;
import org.apache.celeborn.common.network.protocol.TransportMessage;
import org.apache.celeborn.common.protocol.CompressionCodec;
import org.apache.celeborn.common.protocol.MessageType;
import org.apache.celeborn.common.protocol.PartitionLocation;
import org.apache.celeborn.common.protocol.PbPushMergedDataSplitPartitionInfo;
import org.apache.celeborn.common.protocol.PbReadReducerPartitionEnd;
import org.apache.celeborn.common.protocol.PbReadReducerPartitionEndResponse;
import org.apache.celeborn.common.protocol.ReviveRequest;
import org.apache.celeborn.common.protocol.TransportModuleConstants;
import org.apache.celeborn.common.protocol.message.ControlMessages.GetReducerFileGroupResponse$;
import org.apache.celeborn.common.protocol.message.ControlMessages.RegisterShuffleResponse$;
import org.apache.celeborn.common.protocol.message.StatusCode;
import org.apache.celeborn.common.rpc.RpcEndpointRef;
import org.apache.celeborn.common.rpc.RpcTimeoutException;
import org.apache.celeborn.common.util.Utils;
import org.apache.celeborn.common.write.DataBatches;
import org.apache.celeborn.common.write.InFlightRequestTracker;
import org.apache.celeborn.common.write.PushRequestInfo;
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

  @After
  public void closeShuffleClient() {
    if (shuffleClient != null) {
      shuffleClient.shutdown();
      shuffleClient = null;
    }
  }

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

  private static final String WORKER = "localhost:20000";
  private static final String OTHER = "localhost:20001";
  private static final String THIRD = "localhost:20002";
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

  private void flush() throws IOException {
    shuffleClient.pushMergedData(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID);
  }

  private IOException expectMapperEndFailure() {
    return assertThrows(
        IOException.class,
        () -> shuffleClient.mapperEnd(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID, 1, 1));
  }

  private void failMergedPush() {
    mergedCallbacks.remove().onFailure(new IOException("push failed"));
  }

  private void revived(int partition, int port) throws Exception {
    shuffleClient
        .reducePartitionMap
        .get(TEST_SHUFFLE_ID)
        .put(partition, location(partition, 2, port));
    takeReviveRequest(shuffleClient).reviveStatus = StatusCode.SUCCESS.getValue();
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
    flush();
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
    int busyWorkerBatch = state.nextBatchId();
    state.addBatch(busyWorkerBatch, 1, WORKER);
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
      revived(i, 20000 + i);
    }

    mergedRetries.remove().run();
    assertEquals(1, mergedCallbacks.size());
    verify(clientFactory, times(0)).createClient("localhost", 20000);
    otherInFlight.forEach(state::removeBatch);
    mergedRetries.remove().run();
    assertEquals(fanOut - 1, mergedCallbacks.size());
    verify(clientFactory, times(0)).createClient("localhost", 20000);

    state.removeBatch(busyWorkerBatch, WORKER);
    mergedRetries.remove().run();
    verify(clientFactory).createClient("localhost", 20000);
    completeMergedRetries(state, fanOut);
  }

  @Test(timeout = 10000)
  public void testReadyGroupProceedsWhileSiblingsWaitForRevive() throws Exception {
    PushState state = startMergedPush(retryIntegrationTestConf(), 3);
    failMergedPush();
    int busy = state.nextBatchId();
    state.addBatch(busy, 1, WORKER);
    revived(0, 20000);
    takeReviveRequest(shuffleClient).reviveStatus = StatusCode.REVIVE_FAILED.getValue();
    ReviveRequest pending = takeReviveRequest(shuffleClient);
    mergedRetries.remove().run();
    ReviveRequest retry = takeReviveRequest(shuffleClient);
    assertEquals(1, retry.partitionId);
    // Run a full round serially. Neither pending lookup can hold the retry thread.
    assertEquals(3, mergedRetries.size());
    state.removeBatch(busy, WORKER);
    for (int i = 0; i < 3; i++) {
      mergedRetries.remove().run();
    }
    verify(clientFactory).createClient("localhost", 20000);
    for (ReviveRequest request : new ReviveRequest[] {pending, retry}) {
      int id = request.partitionId;
      shuffleClient.reducePartitionMap.get(TEST_SHUFFLE_ID).put(id, location(id, 2, 20000 + id));
      request.reviveStatus = StatusCode.SUCCESS.getValue();
    }
    mergedRetries.remove().run();
    mergedRetries.remove().run();
    verify(shuffleClient, times(2))
        .addAndGetReviveRequests(anyInt(), anyInt(), anyInt(), any(), any());
    completeMergedRetries(state, 3);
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
    failMergedPush();
    for (int i = 0; i < partitions; i++) {
      revived(i, 20000);
    }
    return state;
  }

  @Test
  public void testDeferredGroupFollowsNewEpochAndSplitsByReplica() throws Exception {
    CelebornConf conf = limitedPushConf(3);
    conf.set(CelebornConf.CLIENT_PUSH_MAX_REVIVE_TIMES().key(), "1");
    conf.set(CelebornConf.CLIENT_PUSH_EXCLUDE_WORKER_ON_FAILURE_ENABLED().key(), "true");
    PushState state = queueMergedRetry(conf, 2);
    int busy = state.nextBatchId();
    state.addBatch(busy, 1, WORKER);
    mergedRetries.remove().run();
    assertTrue(mergedCallbacks.isEmpty());

    shuffleClient.excludeWorkerByCause(StatusCode.PUSH_DATA_TIMEOUT_PRIMARY, location(0, 2, 20000));
    for (int i = 0; i < 2; i++) {
      PartitionLocation latest = location(i, 3, 20001);
      latest.setPeer(location(i, 3, 21000 + i));
      shuffleClient.reducePartitionMap.get(TEST_SHUFFLE_ID).put(i, latest);
    }
    state.removeBatch(busy, WORKER);
    mergedRetries.remove().run();
    assertEquals(1, state.remainingAllowPushes(WORKER));
    assertEquals(1, mergedCallbacks.size());
    mergedCallbacks.remove().onSuccess(ByteBuffer.wrap(new byte[] {StatusCode.SUCCESS.getValue()}));
    mergedRetries.remove().run();
    verify(clientFactory, times(0)).createClient("localhost", 20000);
    verify(clientFactory, times(2)).createClient("localhost", 20001);
    for (int i = 0; i < 2; i++) {
      String id = location(i, 3, 20001).getUniqueId();
      verify(client)
          .pushMergedData(
              argThat(r -> r.partitionUniqueIds.length == 1 && id.equals(r.partitionUniqueIds[0])),
              anyLong(),
              any());
    }
    completeMergedRetries(state, 1);
  }

  @Test
  public void testSlowConnectDoesNotTimeOutOtherRetryGroups() throws Exception {
    checkSlowConnect(false);
  }

  @Test
  public void testSlowConnectAfterBothRetryGroupsWaited() throws Exception {
    checkSlowConnect(true);
  }

  private void checkSlowConnect(boolean wait) throws Exception {
    PushState state = startMergedPush(limitedPushConf(3), 2);
    AtomicLong clock = new AtomicLong();
    doAnswer(invocation -> clock.get()).when(shuffleClient).retryNanoTime();
    failMergedPush();
    revived(0, 20000);
    revived(1, 20001);
    if (wait) {
      int a = state.nextBatchId();
      int b = state.nextBatchId();
      state.addBatch(a, 1, WORKER);
      state.addBatch(b, 1, OTHER);
      mergedRetries.remove().run();
      assertTrue(mergedCallbacks.isEmpty());
      clock.set(TimeUnit.MILLISECONDS.toNanos(10));
      state.removeBatch(a, WORKER);
      state.removeBatch(b, OTHER);
    }
    when(clientFactory.createClient(eq("localhost"), anyInt()))
        .thenAnswer(
            invocation -> {
              // The first connection takes longer than the 100 ms capacity timeout.
              clock.set(TimeUnit.MILLISECONDS.toNanos(150));
              return client;
            });
    mergedRetries.remove().run();
    assertNull(state.exception.get());
    completeMergedRetries(state, 2);
  }

  @Test
  public void testRetryCapacityFreedDuringSiblingConnect() throws Exception {
    PushState state = startMergedPush(limitedPushConf(3), 2);
    AtomicLong clock = new AtomicLong();
    doAnswer(invocation -> clock.get()).when(shuffleClient).retryNanoTime();
    failMergedPush();
    revived(0, 20000);
    revived(1, 20001);
    int busy = state.nextBatchId();
    state.addBatch(busy, 1, OTHER);
    when(clientFactory.createClient("localhost", 20000))
        .thenAnswer(
            invocation -> {
              clock.set(TimeUnit.MILLISECONDS.toNanos(10));
              state.removeBatch(busy, OTHER);
              clock.set(TimeUnit.MILLISECONDS.toNanos(150));
              return client;
            });
    mergedRetries.remove().run();
    assertEquals(1, mergedCallbacks.size());
    mergedRetries.remove().run();
    completeMergedRetries(state, 2);
  }

  @Test
  public void testAttemptEndsWithReservedRetries() throws Exception {
    PushState state = startMergedPush(limitedPushConf(2), 2);
    failMergedPush();
    revived(0, 20000);
    revived(1, 20001);
    when(clientFactory.createClient(eq("localhost"), anyInt()))
        .thenAnswer(
            invocation -> {
              // Both groups should already hold their slots when the first connect starts.
              assertEquals(
                  1, state.getInFlightRequestTracker().getBatchIdSetByAddressPair(WORKER).size());
              assertEquals(
                  1, state.getInFlightRequestTracker().getBatchIdSetByAddressPair(OTHER).size());
              expectMapperEndFailure();
              return client;
            });
    mergedRetries.remove().run();
    assertTrue(mergedCallbacks.isEmpty());
    assertTrue(mergedRetries.isEmpty());
    assertFalse(state.limitZeroInFlight());
  }

  @Test
  public void testReservedRetryFollowsEpochChangeDuringSiblingConnect() throws Exception {
    PushState state = startMergedPush(limitedPushConf(2), 2);
    failMergedPush();
    revived(0, 20000);
    revived(1, 20001);
    when(clientFactory.createClient(eq("localhost"), anyInt()))
        .thenAnswer(
            invocation -> {
              int port = invocation.getArgument(1);
              if (port != 20002) {
                int sibling = port == 20000 ? 1 : 0;
                shuffleClient
                    .reducePartitionMap
                    .get(TEST_SHUFFLE_ID)
                    .put(sibling, location(sibling, 3, 20002));
              }
              return client;
            });
    mergedRetries.remove().run();
    if (!mergedRetries.isEmpty()) {
      mergedRetries.remove().run();
    }
    verify(clientFactory).createClient("localhost", 20002);
    completeMergedRetries(state, 2);
  }

  @Test
  public void testMergedRetryCapacityTimeoutReachesMapperEnd() throws Exception {
    PushState state = queueMergedRetry(limitedPushConf(2), 1);
    AtomicLong clock = new AtomicLong();
    doAnswer(invocation -> clock.get()).when(shuffleClient).retryNanoTime();
    int busy = state.nextBatchId();
    state.addBatch(busy, 1, WORKER);
    mergedRetries.remove().run();
    clock.set(TimeUnit.MILLISECONDS.toNanos(80));
    // Moving to another busy worker must not restart the waiting period.
    int other = state.nextBatchId();
    state.addBatch(other, 1, OTHER);
    shuffleClient.reducePartitionMap.get(TEST_SHUFFLE_ID).put(0, location(0, 3, 20001));
    mergedRetries.remove().run();
    // The last poll starts at 80 ms but reaches the 100 ms deadline waiting for the tracker lock.
    InFlightRequestTracker tracker = state.getInFlightRequestTracker();
    doAnswer(
            invocation ->
                Thread.holdsLock(tracker) ? TimeUnit.MILLISECONDS.toNanos(100) : clock.get())
        .when(shuffleClient)
        .retryNanoTime();
    state.removeBatch(busy, WORKER);
    state.removeBatch(other, OTHER);
    mergedRetries.remove().run();
    assertTrue(mergedRetries.isEmpty());
    assertTrue(mergedCallbacks.isEmpty());
    assertEquals(1, state.remainingAllowPushes(WORKER));
    assertEquals(1, state.remainingAllowPushes(OTHER));
    IOException failure = expectMapperEndFailure();
    assertTrue(failure.getCause().getMessage().contains("retry capacity"));
  }

  @Test
  public void testReviveHandsOffBeforeConnectAndCancelsWhenAttemptEnds() throws Exception {
    PushState state = queueMergedRetry(limitedPushConf(2), 1);
    when(clientFactory.createClient("localhost", 20000))
        .thenAnswer(
            invocation -> {
              int other = state.nextBatchId();
              assertTrue(state.reserveBatch(other, 1, OTHER));
              state.removeBatch(other, OTHER);
              expectMapperEndFailure();
              return client;
            });
    mergedRetries.remove().run();
    assertTrue(mergedCallbacks.isEmpty());
    assertFalse(state.limitZeroInFlight());
  }

  @Test
  public void testEndedAttemptDoesNotRequeueFailedRevive() throws Exception {
    PushState state = startMergedPush(limitedPushConf(2), 1);
    failMergedPush();
    takeReviveRequest(shuffleClient).reviveStatus = StatusCode.REVIVE_FAILED.getValue();
    expectMapperEndFailure();
    mergedRetries.remove().run();
    verify(shuffleClient, times(1))
        .addAndGetReviveRequests(anyInt(), anyInt(), anyInt(), any(), any());
    assertTrue(mergedRetries.isEmpty());
    assertFalse(state.limitZeroInFlight());
  }

  @Test
  public void testFinalFlushSkipsBufferedDataAfterMapEnded() throws Exception {
    PushState state = startMergedPush(limitedPushConf(2), 1);
    state.addBatchData(
        Pair.of(WORKER, null), location(1, 1, 20000), state.nextBatchId(), TEST_BUF1);
    mergedCallbacks
        .remove()
        .onSuccess(ByteBuffer.wrap(new byte[] {StatusCode.MAP_ENDED.getValue()}));

    // The writer may still merge another partition after a speculative attempt finishes.
    assertEquals(
        0,
        shuffleClient.mergeDataWithCRC(
            TEST_SHUFFLE_ID,
            TEST_MAP_ID,
            TEST_ATTEMPT_ID,
            2,
            TEST_BUF1,
            0,
            TEST_BUF1.length,
            1,
            3));
    flush();
    verify(clientFactory, times(0)).createClient("localhost", 20000);
    assertTrue(mergedCallbacks.isEmpty());
  }

  @Test(timeout = 10000)
  public void testMapEndedWhileFlushWaitsForCapacity() throws Exception {
    CelebornConf conf = limitedPushConf(2);
    conf.set(CelebornConf.CLIENT_PUSH_LIMIT_IN_FLIGHT_TIMEOUT().key(), "5s");
    PushState state = startMergedPush(conf, 1);
    state.addBatchData(
        Pair.of(WORKER, null), location(1, 1, 20000), state.nextBatchId(), TEST_BUF1);
    int busy = state.nextBatchId();
    state.addBatch(busy, 1, WORKER);
    try {
      endMapWhileWaiting(
          state,
          new FutureTask<>(
              () -> {
                flush();
                return 0;
              }),
          false);
      verify(clientFactory, times(0)).createClient("localhost", 20000);
    } finally {
      state.removeBatch(busy, WORKER);
    }
  }

  private int push() throws IOException {
    return shuffleClient.pushData(
        TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID, 0, TEST_BUF1, 0, TEST_BUF1.length, 1, 1);
  }

  @Test(timeout = 10000)
  public void testMapEndedWhilePushWaitsForCapacity() throws Exception {
    checkWaitingPush(false);
  }

  @Test(timeout = 10000)
  public void testMapEndedWithCleanupWhilePushWaitsForCapacity() throws Exception {
    checkWaitingPush(true);
  }

  private void checkWaitingPush(boolean cleanup) throws Exception {
    CelebornConf conf = limitedPushConf(1);
    conf.set(CelebornConf.CLIENT_PUSH_LIMIT_IN_FLIGHT_TIMEOUT().key(), "5s");
    PushState state = startMergedPush(conf, 1);
    shuffleClient.reducePartitionMap.get(TEST_SHUFFLE_ID).put(0, primaryLocation);
    endMapWhileWaiting(state, new FutureTask<>(this::push), cleanup);
    verify(clientFactory, times(0)).createClient(anyString(), anyInt(), anyInt());
  }

  private void endMapWhileWaiting(PushState state, FutureTask<Integer> task, boolean cleanup)
      throws Exception {
    Thread writer = new Thread(task);
    writer.start();
    try {
      // Wait until the writer is sleeping in the capacity loop.
      while (!task.isDone() && writer.getState() != Thread.State.TIMED_WAITING) {
        Thread.sleep(1);
      }
      synchronized (state.getInFlightRequestTracker()) {
        mergedCallbacks
            .remove()
            .onSuccess(ByteBuffer.wrap(new byte[] {StatusCode.MAP_ENDED.getValue()}));
        if (cleanup) {
          // A subsequent mergeData call on the writer thread cleans the same state.
          state.cleanup();
        }
      }
      assertEquals(0, task.get(2, TimeUnit.SECONDS).intValue());
    } finally {
      task.cancel(true);
    }
  }

  @Test
  public void testMapEndedDuringPushConnect() throws Exception {
    PushState state = startMergedPush(limitedPushConf(2), 1);
    shuffleClient.reducePartitionMap.get(TEST_SHUFFLE_ID).put(0, location(0, 2, 20000));
    when(clientFactory.createClient("localhost", 20000, 0))
        .thenAnswer(
            invocation -> {
              mergedCallbacks
                  .remove()
                  .onSuccess(ByteBuffer.wrap(new byte[] {StatusCode.MAP_ENDED.getValue()}));
              return client;
            });
    assertEquals(0, push());
    verify(client, times(0)).pushData(any(), anyLong(), any());
    assertFalse(state.limitZeroInFlight());
  }

  @Test
  public void testCleanupDuringPushConnectPropagatesFailure() throws Exception {
    checkCleanupDuringPushConnect(false);
  }

  @Test
  public void testCleanupDuringFailedPushConnectPropagatesFailure() throws Exception {
    checkCleanupDuringPushConnect(true);
  }

  private void checkCleanupDuringPushConnect(boolean failConnect) throws Exception {
    PushState state = startMergedPush(limitedPushConf(2), 1);
    mergedCallbacks.remove().onSuccess(ByteBuffer.wrap(new byte[] {StatusCode.SUCCESS.getValue()}));
    shuffleClient.reducePartitionMap.get(TEST_SHUFFLE_ID).put(0, location(0, 2, 20000));
    when(clientFactory.createClient("localhost", 20000, 0))
        .thenAnswer(
            invocation -> {
              shuffleClient.cleanup(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID);
              if (failConnect) {
                throw new IOException("Connection failed after cleanup");
              }
              return client;
            });
    IOException failure = assertThrows(IOException.class, this::push);
    assertSame(state.exception.get(), failure);
    verify(client, times(0)).pushData(any(), anyLong(), any());
  }

  @Test
  public void testPushPublishesMapEndBeforeReleasingSlot() throws Exception {
    CelebornConf conf = setupEnv(CompressionCodec.NONE);
    PushState state =
        new PushState(conf) {
          @Override
          public void removeBatch(int id, String worker) {
            assertTrue(shuffleClient.mapperEnded(TEST_SHUFFLE_ID, TEST_MAP_ID));
            super.removeBatch(id, worker);
          }
        };
    shuffleClient.pushStates.put(
        Utils.makeMapKey(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID), state);
    push();
    ArgumentCaptor<RpcResponseCallback> callback =
        ArgumentCaptor.forClass(RpcResponseCallback.class);
    verify(client).pushData(any(), anyLong(), callback.capture());
    callback.getValue().onSuccess(ByteBuffer.wrap(new byte[] {StatusCode.MAP_ENDED.getValue()}));
    assertEquals(
        conf.clientPushMaxReqsInFlightPerWorker(),
        state.remainingAllowPushes(primaryLocation.hostAndPushPort()));
  }

  @Test
  public void testBusyRetryPreservesBothFlushPaths() throws Exception {
    PushState state = queueMergedRetry(limitedPushConf(1), 1);
    Pair<String, String> address = Pair.of(WORKER, null);
    state.addBatchData(address, location(0, 2, 20000), state.nextBatchId(), TEST_BUF1);
    mergedRetries.remove().run();
    assertThrows(IOException.class, this::flush);
    byte[] large = new byte[1024];
    assertThrows(
        IOException.class,
        () ->
            shuffleClient.mergeData(
                TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID, 0, large, 0, large.length, 1, 1));
    assertEquals(
        TEST_BUF1.length + BATCH_HEADER_SIZE + large.length,
        state.batchesMap.get(address).getTotalSize());
    assertThrows(
        IOException.class,
        () ->
            shuffleClient.pushData(
                TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID, 0, large, 0, large.length, 1, 1));
    assertEquals(0, state.remainingAllowPushes(WORKER));
    assertEquals(1, mergedCallbacks.size());
    mergedCallbacks.remove().onSuccess(ByteBuffer.wrap(new byte[] {StatusCode.SUCCESS.getValue()}));
    flush();
    assertEquals(0, state.batchesMap.get(address).getTotalSize());
    completeMergedRetries(state, 1);
  }

  @Test(timeout = 10000)
  public void testRetryCannotSlipBetweenAdmissionAndRegistration() throws Exception {
    CelebornConf conf = limitedPushConf(1);
    class Tracker extends InFlightRequestTracker {
      final FutureTask<Integer> retry =
          new FutureTask<>(
              () -> {
                addPendingMergedRetry(WORKER, 1);
                return tryReserveMergedRetry(WORKER, 1);
              });

      Tracker() {
        super(conf, new PushState(conf));
      }

      @Override
      public void addBatch(int id, int bytes, String worker) {
        if (id == 0) {
          // Pause exactly after the normal capacity check. A competing retry cannot register yet.
          Thread contender = new Thread(retry);
          contender.start();
          while (!retry.isDone() && contender.getState() != Thread.State.BLOCKED) {
            assertFalse(Thread.currentThread().isInterrupted());
            Thread.yield();
          }
        }
        super.addBatch(id, bytes, worker);
      }
    }
    Tracker tracker = new Tracker();
    assertTrue(tracker.reserveBatch(0, 1, WORKER));
    assertNull(tracker.retry.get());
    tracker.removeBatch(0, WORKER);
    assertNotNull(tracker.tryReserveMergedRetry(WORKER, 1));
  }

  @Test
  public void testMergedRetrySchedulingFailureReachesMapperEnd() throws Exception {
    startMergedPush(retryIntegrationTestConf(), 1);
    RejectedExecutionException rejected = new RejectedExecutionException("retry pool closed");
    doThrow(rejected).when(shuffleClient).scheduleRetry(any(), anyLong());

    mergedCallbacks
        .remove()
        .onSuccess(ByteBuffer.wrap(new byte[] {StatusCode.HARD_SPLIT.getValue()}));
    IOException failure = expectMapperEndFailure();
    assertSame(rejected, failure.getCause());
  }

  @Test
  public void testConcurrentRetriesCannotReserveTheSameLastSlot() throws Exception {
    InFlightRequestTracker tracker = new PushState(limitedPushConf(1)).getInFlightRequestTracker();
    tracker.addPendingMergedRetry(WORKER, 1);
    tracker.addPendingMergedRetry(OTHER, 1);
    CountDownLatch start = new CountDownLatch(1);
    FutureTask<Integer> first =
        new FutureTask<>(
            () -> {
              start.await();
              return tracker.tryReserveMergedRetry(WORKER, 1);
            });
    new Thread(first).start();
    start.countDown();
    Integer second = tracker.tryReserveMergedRetry(OTHER, 1);
    assertNotEquals(first.get(5, TimeUnit.SECONDS) == null, second == null);
  }

  private InFlightRequestTracker byteLimitedTracker(int total, int perWorker, int totalBytes) {
    return byteLimitedTracker(total, perWorker, totalBytes, 6);
  }

  private InFlightRequestTracker byteLimitedTracker(
      int total, int perWorker, int totalBytes, int workerBytes) {
    CelebornConf conf = limitedPushConf(total);
    conf.set(
        CelebornConf.CLIENT_PUSH_MAX_REQS_IN_FLIGHT_PERWORKER().key(), Integer.toString(perWorker));
    conf.set(CelebornConf.CLIENT_PUSH_MAX_BYTES_SIZE_IN_FLIGHT_ENABLED().key(), "true");
    conf.set(CelebornConf.CLIENT_PUSH_MAX_BYTES_SIZE_IN_FLIGHT_TOTAL().key(), totalBytes + "b");
    conf.set(
        CelebornConf.CLIENT_PUSH_MAX_BYTES_SIZE_IN_FLIGHT_PERWORKER().key(), workerBytes + "b");
    return new PushState(conf).getInFlightRequestTracker();
  }

  @Test
  public void testByteAdmissionPreservesRetrySlot() throws IOException {
    InFlightRequestTracker tracker = byteLimitedTracker(2, 2, 100);
    tracker.addBatch(0, 4, WORKER);
    // Only the last global slot can admit this retry. The worker has just two bytes left.
    tracker.addPendingMergedRetry(WORKER, 4);
    assertFalse(tracker.reserveBatch(2, 6, OTHER));
    assertNotNull(tracker.tryReserveMergedRetry(WORKER, 4));
    assertTrue(tracker.reserveBatch(2, 6, OTHER));
  }

  @Test
  public void testRequestAdmissionPreservesRetryBytes() throws IOException {
    InFlightRequestTracker tracker = byteLimitedTracker(2, 1, 10);
    tracker.addBatch(0, 4, WORKER);
    // The worker has no free slot. Leave two bytes for its retry.
    tracker.addPendingMergedRetry(WORKER, 2);
    assertFalse(tracker.reserveBatch(2, 5, OTHER));
    assertTrue(tracker.reserveBatch(2, 4, OTHER));
    assertNotNull(tracker.tryReserveMergedRetry(WORKER, 2));
  }

  @Test
  public void testReviveProtectsTheBudgetItsRetryNeeds() throws IOException {
    // One 7-byte batch cannot use the 6-byte worker budget. A 6-byte batch can.
    for (int size : new int[] {6, 7}) {
      InFlightRequestTracker tracker = byteLimitedTracker(1, 1, 10);
      tracker.addBatch(10, size, WORKER);
      tracker.beginMergedRevive(10, WORKER, size);
      assertEquals(size == 6, tracker.reserveBatch(11, 3, OTHER));
      DataBatches group = new DataBatches();
      group.addDataBatch(null, 1, new byte[size]);
      tracker.finishMergedRevive(size, 0, 0, Collections.singletonMap(Pair.of(THIRD, null), group));
      assertNotNull(tracker.tryReserveMergedRetry(THIRD, size));
    }
  }

  @Test
  public void testRevivePreservesBytesForBusyDestination() throws IOException {
    InFlightRequestTracker tracker = byteLimitedTracker(3, 1, 10);
    tracker.addBatch(10, 4, WORKER);
    tracker.addBatch(11, 2, OTHER);
    tracker.beginMergedRevive(11, OTHER, 2);
    assertFalse(tracker.reserveBatch(12, 5, THIRD));
    assertTrue(tracker.reserveBatch(12, 4, THIRD));
    DataBatches group = new DataBatches();
    group.addDataBatch(null, 1, new byte[2]);
    tracker.finishMergedRevive(2, 0, 0, Collections.singletonMap(Pair.of(WORKER, null), group));
    assertNotNull(tracker.tryReserveMergedRetry(WORKER, 2));
  }

  @Test
  public void testWorkersShareTheSameGlobalByteBudget() throws IOException {
    for (String first : new String[] {WORKER, OTHER}) {
      InFlightRequestTracker tracker = byteLimitedTracker(4, 1, 10);
      tracker.addBatch(10, 3, WORKER);
      tracker.addBatch(11, 3, OTHER);
      tracker.addPendingMergedRetry(WORKER, 3);
      tracker.addPendingMergedRetry(OTHER, 3);
      // Both workers are out of slots. Only one retry fits the four remaining bytes.
      assertFalse(tracker.reserveBatch(12, 2, THIRD));
      assertTrue(tracker.reserveBatch(12, 1, THIRD));
      assertNotNull(tracker.tryReserveMergedRetry(first, 3));
      assertNull(tracker.tryReserveMergedRetry(first.equals(WORKER) ? OTHER : WORKER, 3));
    }
  }

  @Test
  public void testMixedRetrySizesLeaveAnUnusedSlot() throws IOException {
    InFlightRequestTracker tracker = byteLimitedTracker(2, 1, 10);
    // Even the two smallest batches cannot run together on this worker.
    tracker.addPendingMergedRetry(WORKER, 1);
    tracker.addPendingMergedRetry(WORKER, 6);
    tracker.addPendingMergedRetry(WORKER, 6);
    assertTrue(tracker.reserveBatch(10, 6, OTHER));
    assertNotNull(tracker.tryReserveMergedRetry(WORKER, 6));
  }

  @Test
  public void testRetryFanOutSharesOneSlot() throws IOException {
    InFlightRequestTracker tracker = byteLimitedTracker(1, 1, 10);
    for (String worker : new String[] {WORKER, OTHER, THIRD}) {
      tracker.addPendingMergedRetry(worker, 6);
    }
    assertFalse(tracker.reserveBatch(10, 5, "idle"));
    assertTrue(tracker.reserveBatch(10, 4, "idle"));
    assertNotNull(tracker.tryReserveMergedRetry(THIRD, 6));
  }

  @Test
  public void testRetryPriorityDoesNotDependOnQueueOrder() throws IOException {
    InFlightRequestTracker tracker = byteLimitedTracker(2, 2, 100);
    tracker.addBatch(0, 4, WORKER);
    tracker.addPendingMergedRetry(WORKER, 1);
    assertTrue(tracker.reserveBatch(2, 6, OTHER));
    tracker.removeBatch(2, OTHER);
    tracker.addPendingMergedRetry(WORKER, 4);
    // The smaller retry fits either budget, but the larger one can be dispatched first.
    assertFalse(tracker.reserveBatch(2, 6, OTHER));
    assertNotNull(tracker.tryReserveMergedRetry(WORKER, 4));
  }

  @Test
  public void testPreserveRetrySlotsAcrossWorkers() throws IOException {
    // The retry on the busy worker needs a slot even if the other retry runs first.
    checkRetryOrder(3, 2, 4, 1, 1);
  }

  @Test
  public void testPreserveRetryBytesAcrossWorkers() throws IOException {
    // The busy worker has no slots, so its retry needs the last two bytes.
    checkRetryOrder(4, 1, 2, 3, 2);
  }

  private void checkRetryOrder(
      int total, int perWorker, int retryBytes, int otherBytes, int pushBytes) throws IOException {
    // Swap the worker roles so the check is independent of the map's iteration order.
    for (String busy : new String[] {WORKER, OTHER}) {
      String idle = busy.equals(WORKER) ? OTHER : WORKER;
      InFlightRequestTracker tracker = byteLimitedTracker(total, perWorker, 10);
      tracker.addBatch(0, 4, busy);
      tracker.addPendingMergedRetry(busy, retryBytes);
      tracker.addPendingMergedRetry(idle, otherBytes);
      assertFalse(tracker.reserveBatch(3, pushBytes, THIRD));
      assertNotNull(tracker.tryReserveMergedRetry(idle, otherBytes));
      assertNotNull(tracker.tryReserveMergedRetry(busy, retryBytes));
      assertTrue(tracker.reserveBatch(3, pushBytes, THIRD));
    }
  }

  @Test
  public void testRetriesThatCannotRunTogetherShareSpace() throws IOException {
    InFlightRequestTracker tracker = byteLimitedTracker(1, 1, 10);
    tracker.addBatch(0, 2, OTHER);
    tracker.addPendingMergedRetry(WORKER, 2);
    tracker.addPendingMergedRetry(WORKER, 5);
    tracker.addPendingMergedRetry(OTHER, 1);
    // Only one batch fits on WORKER. Protect the larger one plus the retry on OTHER.
    assertFalse(tracker.reserveBatch(3, 3, THIRD));
    assertTrue(tracker.reserveBatch(3, 2, THIRD));
    assertNotNull(tracker.tryReserveMergedRetry(OTHER, 1));
    assertNotNull(tracker.tryReserveMergedRetry(WORKER, 5));
  }

  @Test
  public void testRetryBacklogOnlyReservesUsableBytes() throws IOException {
    // Worker byte limit, maximum usable bytes, then the pending batch sizes.
    checkRetryHeadroom(6, 4, 4, 4, 4);
    checkRetryHeadroom(6144, 4097, 4096, 4097);
    checkRetryHeadroom(6144, 5121, 1025, 3072, 4096);
    checkRetryHeadroom(63, 63, 30, 31, 32);
    checkRetryHeadroom(64, 64, 31, 32, 33);
    checkRetryHeadroom(6, 5, 2, 5, 5);
    checkRetryHeadroom(6, 5, 1, 3, 4);
    checkRetryHeadroom(6, 6, 2, 4, 5);
    checkRetryHeadroom(8, 7, 1, 3, 3, 3);
    checkRetryHeadroom(7, 6, 2, 2, 2, 2, 2, 2, 2, 2);
    checkRetryHeadroom(16, 15, 4, 5, 5, 5, 9, 9, 10, 10, 10, 13, 14);
  }

  private void checkRetryHeadroom(int limit, int demand, int... batches) throws IOException {
    int totalBytes = limit + 4;
    int remaining = totalBytes - demand;
    for (int start = 0; start < batches.length; start++) {
      if (start > 0 && batches[start] == batches[start - 1]) {
        continue;
      }
      InFlightRequestTracker tracker = byteLimitedTracker(1, 1, totalBytes, limit);
      for (int i = 0; i < batches.length; i++) {
        tracker.addPendingMergedRetry(WORKER, batches[(start + i) % batches.length]);
      }
      assertFalse(tracker.reserveBatch(0, remaining + 1, OTHER));
      assertTrue(tracker.reserveBatch(0, remaining, OTHER));
      assertNotNull(tracker.tryReserveMergedRetry(WORKER, batches[start]));
    }
  }

  @Test
  public void testOversizedRetryDoesNotBlockSpareSlot() throws IOException {
    InFlightRequestTracker tracker = byteLimitedTracker(4, 1, 10);
    tracker.addBatch(0, 1, WORKER);
    tracker.addPendingMergedRetry(WORKER, 3);
    tracker.addPendingMergedRetry(OTHER, 7);
    // With nine bytes free, the 3-byte retry must go first for both retries to fit.
    assertFalse(tracker.reserveBatch(3, 7, THIRD));
    assertTrue(tracker.reserveBatch(3, 6, THIRD));
    assertNotNull(tracker.tryReserveMergedRetry(WORKER, 3));
    assertNotNull(tracker.tryReserveMergedRetry(OTHER, 7));
  }

  @Test
  public void testReservationRechecksCapacityAfterLastSleep() throws IOException {
    CelebornConf conf = limitedPushConf(1);
    conf.set(CelebornConf.CLIENT_PUSH_LIMIT_IN_FLIGHT_SLEEP_INTERVAL().key(), "200ms");
    InFlightRequestTracker tracker = new PushState(conf).getInFlightRequestTracker();
    tracker.addBatch(0, 1, WORKER);
    AtomicInteger polls = new AtomicInteger();
    assertTrue(
        tracker.reserveBatch(
            1,
            1,
            WORKER,
            () -> {
              if (polls.incrementAndGet() == 2) {
                tracker.removeBatch(0, WORKER);
              }
              return false;
            }));
  }

  @Test
  public void testCleanupDropsPendingRetries() {
    InFlightRequestTracker tracker = new PushState(limitedPushConf(1)).getInFlightRequestTracker();
    tracker.addPendingMergedRetry(WORKER, 1);
    assertEquals(0, tracker.remainingAllowPushes(WORKER));
    tracker.cleanup();
    assertEquals(1, tracker.remainingAllowPushes(WORKER));
    tracker.addPendingMergedRetry(WORKER, 1);
    assertEquals(1, tracker.remainingAllowPushes(WORKER));
  }

  @Test
  public void testByteCapacityIncludesTheNewRequest() throws IOException {
    InFlightRequestTracker tracker = byteLimitedTracker(1, 1, 10);
    tracker.addBatch(0, 4, WORKER);
    tracker.addPendingMergedRetry(WORKER, 3);
    assertNull(tracker.tryReserveMergedRetry(WORKER, 3));
    // A blocked retry must not consume the six bytes available at the other worker.
    assertFalse(tracker.reserveBatch(2, 7, OTHER));
    assertTrue(tracker.reserveBatch(2, 6, OTHER));
    tracker.removeBatch(2, OTHER);
    tracker.addPendingMergedRetry(WORKER, 2);
    assertNotNull(tracker.tryReserveMergedRetry(WORKER, 2));
    tracker.addPendingMergedRetry(WORKER, 1);
    assertNull(tracker.tryReserveMergedRetry(WORKER, 1));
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

  @Test
  public void testPushIgnoresFailureAfterBatchAlreadyCompleted() throws Exception {
    for (boolean merged : new boolean[] {false, true}) {
      CelebornConf conf = retryIntegrationTestConf();
      setupEnv(conf, CompressionCodec.NONE, StatusCode.SUCCESS, false);
      shuffleClient = spy(shuffleClient);

      RpcResponseCallback callback = sendPushAndCaptureCallback(merged);
      ByteBuffer responsePayload =
          merged
              ? ByteBuffer.wrap(new byte[] {StatusCode.SUCCESS.getValue()})
              : ByteBuffer.allocate(0);
      callback.onSuccess(responsePayload);
      callback.onFailure(new OutOfMemoryError("Java heap space"));

      verify(shuffleClient, never()).scheduleRetry(any(Runnable.class), anyLong());
      PushState pushState =
          shuffleClient.getPushState(
              Utils.makeMapKey(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID));
      assertNull(pushState.exception.get());
      assertFalse(pushState.limitZeroInFlight());
    }
  }

  @Test
  public void testPushMergedDataFailsWhenSuccessCallbackThrowsBeforeCompletion() throws Exception {
    CelebornConf conf = retryIntegrationTestConf();
    conf.set(CelebornConf.CLIENT_PUSH_MAX_REVIVE_TIMES().key(), "0");
    conf.set(CelebornConf.CLIENT_PUSH_LIMIT_IN_FLIGHT_TIMEOUT().key(), "10s");
    setupEnv(conf, CompressionCodec.NONE, StatusCode.SUCCESS, false);

    RpcResponseCallback callback = sendPushAndCaptureCallback(true);

    TransportResponseHandler handler =
        new TransportResponseHandler(
            Utils.fromCelebornConf(conf, TransportModuleConstants.DATA_MODULE, 8),
            new LocalChannel());
    try {
      handler.addPushRequest(
          1L, new PushRequestInfo(System.currentTimeMillis() + 30000L, callback));

      BufferUnderflowException thrown =
          assertThrows(
              BufferUnderflowException.class,
              () ->
                  handler.handle(
                      new RpcResponse(1L, new NioManagedBuffer(ByteBuffer.allocate(0)))));

      PushState pushState =
          shuffleClient.getPushState(
              Utils.makeMapKey(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID));
      CelebornIOException pushException =
          assertThrows(CelebornIOException.class, pushState::limitZeroInFlight);
      assertSame(thrown, pushException.getCause().getCause());
    } finally {
      handler.channelInactive();
    }
  }

  @Test
  public void testPushRemoveBatchPartialFailureDoesNotDoubleDecrementOrRetry() throws Exception {
    for (boolean merged : new boolean[] {false, true}) {
      CelebornConf conf = retryIntegrationTestConf();
      conf.set(CelebornConf.CLIENT_PUSH_MAX_BYTES_SIZE_IN_FLIGHT_ENABLED().key(), "true");
      setupEnv(conf, CompressionCodec.NONE, StatusCode.SUCCESS, false);
      shuffleClient = spy(shuffleClient);

      RpcResponseCallback callback = sendPushAndCaptureCallback(merged);
      ByteBuffer responsePayload =
          merged
              ? ByteBuffer.wrap(new byte[] {StatusCode.SUCCESS.getValue()})
              : ByteBuffer.allocate(0);

      PushState pushState =
          shuffleClient.getPushState(
              Utils.makeMapKey(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID));
      OutOfMemoryError error = new OutOfMemoryError("bytes cleanup failed");
      InFlightRequestTracker tracker =
          replaceInflightBytesAdder(
              pushState,
              new LongAdder() {
                @Override
                public void add(long x) {
                  throw error;
                }
              });

      TransportResponseHandler handler =
          new TransportResponseHandler(
              Utils.fromCelebornConf(conf, TransportModuleConstants.DATA_MODULE, 8),
              new LocalChannel());
      try {
        handler.addPushRequest(
            1L, new PushRequestInfo(System.currentTimeMillis() + 30000L, callback));
        assertSame(
            error,
            assertThrows(
                OutOfMemoryError.class,
                () -> handler.handle(new RpcResponse(1L, new NioManagedBuffer(responsePayload)))));

        assertEquals(0L, getTotalInflightReqs(tracker));
        verify(shuffleClient, never()).scheduleRetry(any(Runnable.class), anyLong());
        assertNotNull(pushState.exception.get());
        assertSame(error, pushState.exception.get().getCause());
        CelebornIOException limitException =
            assertThrows(CelebornIOException.class, pushState::limitZeroInFlight);
        assertSame(error, limitException.getCause());
      } finally {
        handler.channelInactive();
      }
    }
  }

  @Test
  public void testPushRemoveBatchFailureAfterMapperEnded() throws Exception {
    verifyRemoveBatchFailureAfterMapperEnded(false);
  }

  @Test
  public void testPushMergedDataRemoveBatchFailureAfterMapperEnded() throws Exception {
    verifyRemoveBatchFailureAfterMapperEnded(true);
  }

  private void verifyRemoveBatchFailureAfterMapperEnded(boolean merged) throws Exception {
    CelebornConf conf = retryIntegrationTestConf();
    conf.set(CelebornConf.CLIENT_PUSH_MAX_BYTES_SIZE_IN_FLIGHT_ENABLED().key(), "true");
    conf.set(CelebornConf.CLIENT_PUSH_LIMIT_IN_FLIGHT_TIMEOUT().key(), "5s");
    setupEnv(conf, CompressionCodec.NONE, StatusCode.SUCCESS, false);

    RpcResponseCallback callback = sendPushAndCaptureCallback(merged);
    shuffleClient
        .mapperEndMap
        .computeIfAbsent(TEST_SHUFFLE_ID, id -> ConcurrentHashMap.newKeySet())
        .add(TEST_MAP_ID);
    PushState pushState =
        shuffleClient.getPushState(Utils.makeMapKey(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID));
    OutOfMemoryError error = new OutOfMemoryError("bytes cleanup failed");
    InFlightRequestTracker tracker =
        replaceInflightBytesAdder(
            pushState,
            new LongAdder() {
              @Override
              public void add(long x) {
                throw error;
              }
            });

    TransportResponseHandler handler =
        new TransportResponseHandler(
            Utils.fromCelebornConf(conf, TransportModuleConstants.DATA_MODULE, 8),
            new LocalChannel());
    try {
      handler.addPushRequest(
          1L, new PushRequestInfo(System.currentTimeMillis() + 30000L, callback));
      if (merged) {
        BufferUnderflowException thrown =
            assertThrows(
                BufferUnderflowException.class,
                () ->
                    handler.handle(
                        new RpcResponse(1L, new NioManagedBuffer(ByteBuffer.allocate(0)))));
        assertEquals(1, thrown.getSuppressed().length);
        assertSame(error, thrown.getSuppressed()[0]);
      } else {
        assertSame(
            error,
            assertThrows(OutOfMemoryError.class, () -> handler.handle(new RpcFailure(1L, "err"))));
      }

      assertEquals(0, handler.numOutstandingRequests());
      assertEquals(0L, getTotalInflightReqs(tracker));
      assertNotNull(pushState.exception.get());
      assertSame(error, pushState.exception.get().getCause());
      CelebornIOException limitException =
          assertThrows(CelebornIOException.class, pushState::limitZeroInFlight);
      assertSame(error, limitException.getCause());
    } finally {
      handler.channelInactive();
    }
  }

  @Test
  public void testPushHardSplitScheduleRetryThrowsAfterQueueingRunsOnlyOneRetry() throws Exception {
    for (boolean merged : new boolean[] {false, true}) {
      CelebornConf conf = retryIntegrationTestConf();
      conf.set(CelebornConf.CLIENT_PUSH_RETRY_BACKOFF_INITIAL().key(), "100ms");
      conf.set(CelebornConf.CLIENT_PUSH_RETRY_BACKOFF_MAX().key(), "100ms");
      conf.set(CelebornConf.CLIENT_PUSH_LIMIT_IN_FLIGHT_TIMEOUT().key(), "5s");
      setupEnv(conf, CompressionCodec.NONE, StatusCode.SUCCESS, false);
      shuffleClient = spy(shuffleClient);

      AtomicBoolean throwOomOnce = new AtomicBoolean(false);
      OutOfMemoryError error = new OutOfMemoryError("unable to create native thread");
      ScheduledThreadPoolExecutor retryPool = newThrowingRetryPool(throwOomOnce, error);

      TransportResponseHandler handler =
          new TransportResponseHandler(
              Utils.fromCelebornConf(conf, TransportModuleConstants.DATA_MODULE, 8),
              new LocalChannel());
      try {
        delegateScheduleRetryToPool(retryPool);

        RpcResponseCallback callback = sendPushAndCaptureCallback(merged);
        PushState pushState =
            shuffleClient.getPushState(
                Utils.makeMapKey(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID));
        InFlightRequestTracker tracker = getInFlightRequestTracker(pushState);

        AtomicInteger retrySendCount = new AtomicInteger(0);
        if (merged) {
          doAnswer(
                  invocation -> {
                    retrySendCount.incrementAndGet();
                    RpcResponseCallback retryCallback =
                        invocation.getArgument(2, RpcResponseCallback.class);
                    retryCallback.onSuccess(
                        ByteBuffer.wrap(new byte[] {StatusCode.SUCCESS.getValue()}));
                    return mock(ChannelFuture.class);
                  })
              .when(client)
              .pushMergedData(any(), anyLong(), any());
        } else {
          doAnswer(
                  invocation -> {
                    retrySendCount.incrementAndGet();
                    RpcResponseCallback retryCallback =
                        invocation.getArgument(2, RpcResponseCallback.class);
                    retryCallback.onSuccess(ByteBuffer.allocate(0));
                    return mock(ChannelFuture.class);
                  })
              .when(client)
              .pushData(any(), anyLong(), any());
        }

        throwOomOnce.set(true);
        handler.addPushRequest(
            1L, new PushRequestInfo(System.currentTimeMillis() + 30000L, callback));
        assertSame(
            error,
            assertThrows(
                OutOfMemoryError.class,
                () ->
                    handler.handle(
                        new RpcResponse(
                            1L,
                            new NioManagedBuffer(
                                ByteBuffer.wrap(new byte[] {StatusCode.HARD_SPLIT.getValue()}))))));
        assertFalse(throwOomOnce.get());

        completePendingReviveRequests(shuffleClient);
        retryPool.shutdown();
        assertTrue(retryPool.awaitTermination(5, TimeUnit.SECONDS));

        assertEquals(1, retrySendCount.get());
        assertEquals(0L, getTotalInflightReqs(tracker));
        assertNull(pushState.exception.get());
        assertFalse(pushState.limitZeroInFlight());
      } finally {
        retryPool.shutdownNow();
        handler.channelInactive();
        reset(client);
      }
    }
  }

  @Test
  public void testPushMergedDataPartialHardSplitDoesNotMarkAcceptedBatchFailed() throws Exception {
    CelebornConf conf = retryIntegrationTestConf();
    conf.set(CelebornConf.CLIENT_ADAPTIVE_OPTIMIZE_SKEWED_PARTITION_READ_ENABLED().key(), "true");
    conf.set(CelebornConf.CLIENT_PUSH_RETRY_BACKOFF_INITIAL().key(), "100ms");
    conf.set(CelebornConf.CLIENT_PUSH_RETRY_BACKOFF_MAX().key(), "100ms");
    conf.set(CelebornConf.CLIENT_PUSH_LIMIT_IN_FLIGHT_TIMEOUT().key(), "5s");
    setupEnv(conf, CompressionCodec.NONE, StatusCode.SUCCESS, false);

    PartitionLocation primaryLocation1 =
        new PartitionLocation(
            1,
            1,
            "localhost",
            PRIMARY_RPC_PORT,
            PRIMARY_PUSH_PORT,
            PRIMARY_FETCH_PORT,
            PRIMARY_REPLICATE_PORT,
            PartitionLocation.Mode.PRIMARY);
    PartitionLocation replicaLocation1 =
        new PartitionLocation(
            1,
            1,
            "localhost",
            REPLICA_RPC_PORT,
            REPLICA_PUSH_PORT,
            REPLICA_FETCH_PORT,
            REPLICA_REPLICATE_PORT,
            PartitionLocation.Mode.REPLICA);
    primaryLocation1.setPeer(replicaLocation1);
    when(endpointRef.askSync(any(), any(), any()))
        .thenAnswer(
            t ->
                RegisterShuffleResponse$.MODULE$.apply(
                    StatusCode.SUCCESS,
                    new PartitionLocation[] {primaryLocation, primaryLocation1},
                    SerdeVersion.V1));
    when(endpointRef.askSync(any(), any(), any(Integer.class), any(Long.class), any()))
        .thenAnswer(
            t ->
                RegisterShuffleResponse$.MODULE$.apply(
                    StatusCode.SUCCESS,
                    new PartitionLocation[] {primaryLocation, primaryLocation1},
                    SerdeVersion.V1));
    shuffleClient = spy(shuffleClient);

    AtomicBoolean throwOomOnce = new AtomicBoolean(false);
    OutOfMemoryError error = new OutOfMemoryError("unable to create native thread");
    ScheduledThreadPoolExecutor retryPool = newThrowingRetryPool(throwOomOnce, error);

    TransportResponseHandler handler =
        new TransportResponseHandler(
            Utils.fromCelebornConf(conf, TransportModuleConstants.DATA_MODULE, 8),
            new LocalChannel());
    try {
      delegateScheduleRetryToPool(retryPool);

      shuffleClient.mergeData(
          TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID, 0, TEST_BUF1, 0, TEST_BUF1.length, 1, 2);
      shuffleClient.mergeData(
          TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID, 1, TEST_BUF1, 0, TEST_BUF1.length, 1, 2);
      shuffleClient.pushMergedData(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID);

      ArgumentCaptor<RpcResponseCallback> callbackCaptor =
          ArgumentCaptor.forClass(RpcResponseCallback.class);
      verify(client).pushMergedData(any(), anyLong(), callbackCaptor.capture());
      RpcResponseCallback callback = callbackCaptor.getValue();

      PushState pushState =
          shuffleClient.getPushState(
              Utils.makeMapKey(TEST_SHUFFLE_ID, TEST_MAP_ID, TEST_ATTEMPT_ID));
      InFlightRequestTracker tracker = getInFlightRequestTracker(pushState);

      AtomicInteger retrySendCount = new AtomicInteger(0);
      AtomicReference<PushMergedData> retriedPush = new AtomicReference<>();
      doAnswer(
              invocation -> {
                retrySendCount.incrementAndGet();
                retriedPush.set(invocation.getArgument(0, PushMergedData.class));
                RpcResponseCallback retryCallback =
                    invocation.getArgument(2, RpcResponseCallback.class);
                retryCallback.onSuccess(
                    ByteBuffer.wrap(new byte[] {StatusCode.SUCCESS.getValue()}));
                return mock(ChannelFuture.class);
              })
          .when(client)
          .pushMergedData(any(), anyLong(), any());

      PbPushMergedDataSplitPartitionInfo splitInfo =
          PbPushMergedDataSplitPartitionInfo.newBuilder()
              .addSplitPartitionIndexes(0)
              .addStatusCodes(StatusCode.HARD_SPLIT.getValue())
              .build();
      ByteBuffer splitPayload =
          new TransportMessage(
                  MessageType.PUSH_MERGED_DATA_SPLIT_PARTITION_INFO, splitInfo.toByteArray())
              .toByteBuffer();
      ByteBuffer partialHardSplit = ByteBuffer.allocate(1 + splitPayload.remaining());
      partialHardSplit.put(StatusCode.HARD_SPLIT.getValue());
      partialHardSplit.put(splitPayload);
      partialHardSplit.flip();

      throwOomOnce.set(true);
      handler.addPushRequest(
          1L, new PushRequestInfo(System.currentTimeMillis() + 30000L, callback));
      assertSame(
          error,
          assertThrows(
              OutOfMemoryError.class,
              () -> handler.handle(new RpcResponse(1L, new NioManagedBuffer(partialHardSplit)))));
      assertFalse(throwOomOnce.get());

      completePendingReviveRequests(shuffleClient);
      retryPool.shutdown();
      assertTrue(retryPool.awaitTermination(5, TimeUnit.SECONDS));

      assertEquals(1, retrySendCount.get());
      assertNotNull(retriedPush.get());
      assertArrayEquals(
          new String[] {primaryLocation.getUniqueId()}, retriedPush.get().partitionUniqueIds);
      assertTrue(pushState.getFailedBatches().containsKey(primaryLocation.getUniqueId()));
      assertFalse(pushState.getFailedBatches().containsKey(primaryLocation1.getUniqueId()));
      assertEquals(0L, getTotalInflightReqs(tracker));
      assertNull(pushState.exception.get());
      assertFalse(pushState.limitZeroInFlight());
    } finally {
      retryPool.shutdownNow();
      handler.channelInactive();
      reset(client);
    }
  }

  private static ScheduledThreadPoolExecutor newThrowingRetryPool(
      AtomicBoolean throwOomOnce, OutOfMemoryError error) {
    return new ScheduledThreadPoolExecutor(
        2,
        runnable -> {
          if (throwOomOnce.compareAndSet(true, false)) {
            throw error;
          }
          Thread thread = new Thread(runnable);
          thread.setDaemon(true);
          return thread;
        });
  }

  private void delegateScheduleRetryToPool(ScheduledThreadPoolExecutor retryPool) throws Exception {
    retryPool.submit(() -> {}).get(5, TimeUnit.SECONDS);
    doAnswer(
            invocation -> {
              retryPool.schedule(
                  invocation.getArgument(0, Runnable.class),
                  invocation.getArgument(1, Long.class),
                  TimeUnit.MILLISECONDS);
              return null;
            })
        .when(shuffleClient)
        .scheduleRetry(any(Runnable.class), anyLong());
  }

  private static void completePendingReviveRequests(ShuffleClientImpl client) throws Exception {
    Field reviveManagerField = ShuffleClientImpl.class.getDeclaredField("reviveManager");
    reviveManagerField.setAccessible(true);
    ReviveManager reviveManager = (ReviveManager) reviveManagerField.get(client);
    int revivedRequests = 0;
    ReviveRequest reviveRequest;
    while ((reviveRequest = reviveManager.requestQueue.poll()) != null) {
      reviveRequest.reviveStatus = StatusCode.SUCCESS.getValue();
      revivedRequests++;
    }
    assertTrue(revivedRequests >= 1);
  }

  private static InFlightRequestTracker getInFlightRequestTracker(PushState pushState)
      throws Exception {
    Field trackerField = PushState.class.getDeclaredField("inFlightRequestTracker");
    trackerField.setAccessible(true);
    return (InFlightRequestTracker) trackerField.get(pushState);
  }

  @SuppressWarnings("unchecked")
  private InFlightRequestTracker replaceInflightBytesAdder(PushState pushState, LongAdder adder)
      throws Exception {
    InFlightRequestTracker tracker = getInFlightRequestTracker(pushState);
    Field bytesMapField =
        InFlightRequestTracker.class.getDeclaredField("inflightBytesSizePerAddress");
    bytesMapField.setAccessible(true);
    Map<String, LongAdder> bytesMap = (Map<String, LongAdder>) bytesMapField.get(tracker);
    bytesMap.put(primaryLocation.hostAndPushPort(), adder);
    return tracker;
  }

  private static long getTotalInflightReqs(InFlightRequestTracker tracker) throws Exception {
    Field totalInflightReqsField =
        InFlightRequestTracker.class.getDeclaredField("totalInflightReqs");
    totalInflightReqsField.setAccessible(true);
    return ((LongAdder) totalInflightReqsField.get(tracker)).sum();
  }

  private RpcResponseCallback sendPushAndCaptureCallback(boolean merged) throws IOException {
    ArgumentCaptor<RpcResponseCallback> callbackCaptor =
        ArgumentCaptor.forClass(RpcResponseCallback.class);
    if (merged) {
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
      verify(client).pushMergedData(any(), anyLong(), callbackCaptor.capture());
    } else {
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
      verify(client).pushData(any(), anyLong(), callbackCaptor.capture());
    }
    return callbackCaptor.getValue();
  }
}
