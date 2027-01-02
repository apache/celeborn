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
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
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
import org.apache.celeborn.common.write.DataBatches.DataBatch;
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
    ReviveRequest reviveRequest = takeReviveRequest(shuffleClient);
    reviveRequest.reviveStatus = StatusCode.SUCCESS.getValue();
    scheduledRetry.get().run();

    verify(client, times(2)).pushMergedData(any(), anyLong(), any());
  }

  @Test
  public void testReviveBatchDoesNotResendPreviousRequest() throws Exception {
    CelebornConf conf =
        new CelebornConf().set(CelebornConf.CLIENT_PUSH_REVIVE_BATCHSIZE().key(), "1");
    ArrayList<DataBatch> batches = new ArrayList<>();
    batches.add(new DataBatch(primaryLocation, 0, TEST_BUF1));
    CompletableFuture<Set<Integer>> secondBatchMapIds = new CompletableFuture<>();
    shuffleClient =
        new ShuffleClientImpl(TEST_APPLICATION_ID, conf, new UserIdentifier("mock", "mock")) {
          @Override
          Map<Integer, Integer> reviveBatch(
              int shuffleId, Set<Integer> mapIds, Collection<ReviveRequest> requests) {
            if (mapIds.contains(1)) {
              secondBatchMapIds.complete(mapIds);
            } else {
              // Queue the second request while the first batch is still running.
              addAndGetReviveRequests(shuffleId, 1, 0, batches, StatusCode.HARD_SPLIT);
            }
            return Collections.singletonMap(
                primaryLocation.getId(), (int) StatusCode.REVIVE_FAILED.getValue());
          }
        };
    shuffleClient.reducePartitionMap.put(TEST_SHUFFLE_ID, new ConcurrentHashMap<>());
    shuffleClient.addAndGetReviveRequests(TEST_SHUFFLE_ID, 0, 0, batches, StatusCode.HARD_SPLIT);
    assertEquals(Collections.singleton(1), secondBatchMapIds.get(10, TimeUnit.SECONDS));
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
  public void testUpdateReducerFileGroupNonFetchFailureExceptions() throws CelebornIOException {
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

    ShuffleClientImpl.ReduceFileGroups result = shuffleClient.updateFileGroup(0, 0);
    assertNotNull(result);
    assertTrue(result.partitionGroups.isEmpty());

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

    CelebornIOException e =
        assertThrows(CelebornIOException.class, () -> shuffleClient.updateFileGroup(0, 0));
    Assert.assertTrue(e.getCause() == null);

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

    CelebornIOException exception =
        assertThrows(CelebornIOException.class, () -> shuffleClient.updateFileGroup(0, 0));
    Assert.assertTrue(exception.getCause() == null);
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

    CelebornIOException e =
        assertThrows(
            CelebornIOException.class,
            () -> shuffleClient.readReducerPartitionEnd(1, 2, 3, 4, 12345, 10000L));
    Assert.assertEquals(errorMsg, e.getMessage());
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
