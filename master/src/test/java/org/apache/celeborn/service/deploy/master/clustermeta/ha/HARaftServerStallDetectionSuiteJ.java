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
import java.lang.reflect.Field;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.raftlog.segmented.SegmentedRaftLog;
import org.apache.ratis.server.raftlog.segmented.SegmentedRaftLogOutputStream;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.client.MasterClient;
import org.apache.celeborn.common.client.MasterNotLeaderException;
import org.apache.celeborn.common.exception.CelebornIOException;
import org.apache.celeborn.common.exception.CelebornRuntimeException;
import org.apache.celeborn.common.rpc.RpcEnv;
import org.apache.celeborn.service.deploy.master.clustermeta.ResourceProtos;

public class HARaftServerStallDetectionSuiteJ {

  private static int selectRandomPort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0)) {
      socket.setReuseAddress(true);
      return socket.getLocalPort();
    }
  }

  private static File createTempRatisDir(String prefix) throws IOException {
    File dir = File.createTempFile(prefix, "test");
    dir.delete();
    dir.mkdirs();
    dir.deleteOnExit();
    return dir;
  }

  private static HARaftServer startSingleNodeLeader(CelebornConf conf) throws Exception {
    File dir = createTempRatisDir("celeborn-ratis-single-");
    conf.set(CelebornConf.HA_MASTER_RATIS_STORAGE_DIR().key(), dir.getAbsolutePath());
    int rpcPort = selectRandomPort();
    int ratisPort = selectRandomPort();
    MasterNode node =
        new MasterNode.Builder()
            .setNodeId("node-1")
            .setHost("127.0.0.1")
            .setRpcPort(rpcPort)
            .setRatisPort(ratisPort)
            .build();
    HAMasterMetaManager metaManager = new HAMasterMetaManager(Mockito.mock(RpcEnv.class), conf);
    MetaHandler handler = new MetaHandler(metaManager);
    HARaftServer server =
        HARaftServer.newMasterRatisServer(handler, conf, node, Collections.emptyList());
    metaManager.setRatisServer(server);
    server.start();
    waitForLeader(Collections.singletonList(server), 30_000L);
    return server;
  }

  private static HARaftServer waitForLeader(List<HARaftServer> servers, long timeoutMs)
      throws InterruptedException {
    long deadline = System.currentTimeMillis() + timeoutMs;
    while (System.currentTimeMillis() < deadline) {
      for (HARaftServer s : servers) {
        if (s.isLeader()) {
          return s;
        }
      }
      Thread.sleep(100L);
    }
    throw new AssertionError("No Raft leader elected within " + timeoutMs + " ms");
  }

  private static ResourceProtos.ResourceResponse submitUntilLeaderReady(
      HARaftServer leader, long timeoutMs) throws Exception {
    long deadline = System.currentTimeMillis() + timeoutMs;
    CelebornRuntimeException lastNotReady = null;
    while (System.currentTimeMillis() < deadline) {
      try {
        return leader.submitRequest(newTestRequest());
      } catch (CelebornRuntimeException ex) {
        if (ex.getMessage() != null && ex.getMessage().contains("not ready yet")) {
          lastNotReady = ex;
          Thread.sleep(100L);
        } else {
          throw ex;
        }
      }
    }
    throw new AssertionError(
        "Leader did not become ready within " + timeoutMs + " ms", lastNotReady);
  }

  private static ResourceProtos.ResourceRequest newTestRequest() {
    return ResourceProtos.ResourceRequest.newBuilder()
        .setCmdType(ResourceProtos.Type.UnRegisterShuffle)
        .setRequestId(MasterClient.genRequestId())
        .setUnregisterShuffleRequest(
            ResourceProtos.UnregisterShuffleRequest.newBuilder().setShuffleKey("app-1").build())
        .build();
  }

  private static RaftClientReply successReply(RaftClientRequest request) {
    ResourceProtos.ResourceResponse response =
        ResourceProtos.ResourceResponse.newBuilder()
            .setCmdType(ResourceProtos.Type.UnRegisterShuffle)
            .setSuccess(true)
            .build();
    return RaftClientReply.newBuilder()
        .setRequest(request)
        .setSuccess(true)
        .setMessage(Message.valueOf(ByteString.copyFrom(response.toByteArray())))
        .build();
  }

  @Test
  public void testSubmitRequestBoundedWaitAndPendingTracking() throws Exception {
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.HA_MASTER_RATIS_REQUEST_SUBMIT_TIMEOUT().key(), "150ms");
    HARaftServer server = startSingleNodeLeader(conf);
    try {
      AtomicLong clock = new AtomicLong(1_000L);
      server.setMonotonicTimeMsSupplier(clock::get);

      CompletableFuture<RaftClientReply> stalledFuture = new CompletableFuture<>();
      AtomicReference<RaftClientRequest> capturedRequest = new AtomicReference<>();
      server.setClientRequestSubmitter(
          req -> {
            capturedRequest.set(req);
            return stalledFuture;
          });

      try {
        server.submitRequest(newTestRequest());
        Assert.fail("Expected submitRequest to time out");
      } catch (CelebornRuntimeException ex) {
        Assert.assertTrue(
            "Expected TimeoutException cause, got: " + ex.getCause(),
            ex.getCause() instanceof TimeoutException);
      }

      // The caller thread was released on timeout, while the Ratis future is still pending.
      Assert.assertEquals(1L, server.getSubmitTimeoutCount());
      Assert.assertEquals(1, server.getPendingSubmitCount());

      clock.addAndGet(5_000L);
      Assert.assertEquals(5_000L, server.getOldestPendingSubmitAgeMs());

      // Once Ratis finally completes the future, pending count and oldest age clear.
      stalledFuture.complete(successReply(capturedRequest.get()));
      Assert.assertEquals(0, server.getPendingSubmitCount());
      Assert.assertEquals(0L, server.getOldestPendingSubmitAgeMs());
    } finally {
      server.stop();
    }
  }

  @Test
  public void testSubmitRequestUnboundedWhenTimeoutZero() throws Exception {
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.HA_MASTER_RATIS_REQUEST_SUBMIT_TIMEOUT().key(), "0");
    HARaftServer server = startSingleNodeLeader(conf);
    try {
      CompletableFuture<RaftClientReply> delayedFuture = new CompletableFuture<>();
      server.setClientRequestSubmitter(
          req -> {
            CompletableFuture.runAsync(
                () -> {
                  try {
                    Thread.sleep(100L);
                  } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                  }
                  delayedFuture.complete(successReply(req));
                });
            return delayedFuture;
          });

      ResourceProtos.ResourceResponse response = server.submitRequest(newTestRequest());
      Assert.assertTrue(response.getSuccess());
      Assert.assertEquals(0L, server.getSubmitTimeoutCount());
      Assert.assertEquals(0, server.getPendingSubmitCount());
    } finally {
      server.stop();
    }
  }

  @Test
  public void testSendFailureReturnsRetryableIOExceptionOnSubmitTimeout() throws Exception {
    HARaftServer mockRatis = Mockito.mock(HARaftServer.class);
    Mockito.when(mockRatis.getRpcEndpoint()).thenReturn("127.0.0.1:9097");
    Mockito.when(mockRatis.getCachedLeaderPeerRpcEndpoint())
        .thenReturn(
            java.util.Optional.of(
                new HARaftServer.LeaderPeerEndpoints(
                    scala.Tuple2.apply("127.0.0.1:9097", "localhost:9097"),
                    scala.Tuple2.apply("127.0.0.1:8097", "localhost:8097"))));

    CelebornRuntimeException timeoutEx =
        new CelebornRuntimeException("submit timed out", new TimeoutException("timed out"));

    // While still leader, submit timeout returns a retryable CelebornIOException (not a
    // self-referencing MasterNotLeaderException).
    Mockito.when(mockRatis.isLeader()).thenReturn(true);
    AtomicReference<IOException> sent = new AtomicReference<>();
    HAHelper.sendFailure(sent::set, mockRatis, timeoutEx, true);
    Assert.assertTrue(
        "Expected CelebornIOException, got " + sent.get(),
        sent.get() instanceof CelebornIOException);

    // Once leadership is lost, HAHelper redirects via MasterNotLeaderException.
    Mockito.when(mockRatis.isLeader()).thenReturn(false);
    sent.set(null);
    HAHelper.sendFailure(sent::set, mockRatis, timeoutEx, true);
    Assert.assertTrue(
        "Expected MasterNotLeaderException, got " + sent.get(),
        sent.get() instanceof MasterNotLeaderException);
  }

  @Test
  public void testLeaderProgressCheckOptInMarksStalledWithoutStepDown() throws Exception {
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.HA_MASTER_RATIS_REQUEST_SUBMIT_TIMEOUT().key(), "50ms");
    conf.set(CelebornConf.HA_MASTER_RATIS_LEADER_PROGRESS_CHECK_ENABLED().key(), "false");
    conf.set(CelebornConf.HA_MASTER_RATIS_LEADER_PROGRESS_STALL_THRESHOLD().key(), "1000ms");
    conf.set(CelebornConf.HA_MASTER_RATIS_ROLE_CHECK_INTERVAL().key(), "60s");
    HARaftServer server = startSingleNodeLeader(conf);
    try {
      AtomicLong clock = new AtomicLong(10_000L);
      server.setMonotonicTimeMsSupplier(clock::get);

      AtomicInteger stepDownCalls = new AtomicInteger(0);
      server.setStepDownExecutor(
          () -> {
            stepDownCalls.incrementAndGet();
            return true;
          });

      CompletableFuture<RaftClientReply> stalledFuture = new CompletableFuture<>();
      AtomicReference<RaftClientRequest> captured = new AtomicReference<>();
      server.setClientRequestSubmitter(
          req -> {
            captured.set(req);
            return stalledFuture;
          });

      Assert.assertThrows(
          CelebornRuntimeException.class, () -> server.submitRequest(newTestRequest()));

      // Before threshold: healthy
      clock.addAndGet(500L);
      server.checkLeaderProgress();
      Assert.assertFalse(server.isLeaderStalled());

      // Past threshold: marked stalled for observability/healthz, but no step-down since opt-in is
      // false.
      clock.addAndGet(1_000L);
      server.checkLeaderProgress();
      Assert.assertTrue(server.isLeaderStalled());
      Assert.assertTrue(server.getLeaderStallReason().contains("progress stalled"));
      Assert.assertEquals(0, stepDownCalls.get());
      Assert.assertEquals(0L, server.getStepDownCount(HARaftServer.StepDownReason.PROGRESS_STALL));

      // Recovery once pending future completes.
      stalledFuture.complete(successReply(captured.get()));
      server.checkLeaderProgress();
      Assert.assertFalse(server.isLeaderStalled());
      Assert.assertEquals("", server.getLeaderStallReason());
    } finally {
      server.stop();
    }
  }

  @Test
  public void testLeaderProgressCheckDetectsAppliedIndexStallCondition() throws Exception {
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.HA_MASTER_RATIS_REQUEST_SUBMIT_TIMEOUT().key(), "50ms");
    conf.set(CelebornConf.HA_MASTER_RATIS_LEADER_PROGRESS_CHECK_ENABLED().key(), "true");
    conf.set(CelebornConf.HA_MASTER_RATIS_LEADER_PROGRESS_STALL_THRESHOLD().key(), "2000ms");
    conf.set(CelebornConf.HA_MASTER_RATIS_ROLE_CHECK_INTERVAL().key(), "60s");
    HARaftServer server = startSingleNodeLeader(conf);
    try {
      AtomicLong clock = new AtomicLong(10_000L);
      server.setMonotonicTimeMsSupplier(clock::get);

      // The real index also moves for Ratis' own entries, such as those written after an election.
      AtomicLong appliedIndex = new AtomicLong(5L);
      server.setAppliedIndexSupplier(appliedIndex::get);

      AtomicInteger stepDownCalls = new AtomicInteger(0);
      AtomicReference<String> reasonAtStepDown = new AtomicReference<>("");
      server.setStepDownExecutor(
          () -> {
            stepDownCalls.incrementAndGet();
            reasonAtStepDown.set(server.getLeaderStallReason());
            return true;
          });

      // First request starts at t=10_000; check records appliedIndex at t=10_000.
      CompletableFuture<RaftClientReply> req1 = new CompletableFuture<>();
      server.setClientRequestSubmitter(r -> req1);
      Assert.assertThrows(
          CelebornRuntimeException.class, () -> server.submitRequest(newTestRequest()));
      server.checkLeaderProgress();
      Assert.assertFalse(server.isLeaderStalled());

      // At t=11_500, a second request arrives and req1 fails (without advancing appliedIndex), so
      // oldestPendingSubmitAgeMs is only 600ms (< 2000ms threshold) at t=12_100, yet appliedIndex
      // has not advanced for 2100ms while requests remained pending.
      clock.set(11_500L);
      CompletableFuture<RaftClientReply> req2 = new CompletableFuture<>();
      server.setClientRequestSubmitter(r -> req2);
      Assert.assertThrows(
          CelebornRuntimeException.class, () -> server.submitRequest(newTestRequest()));
      req1.completeExceptionally(new IOException("failed without apply"));

      clock.set(12_100L);
      Assert.assertEquals(600L, server.getOldestPendingSubmitAgeMs());

      // Progress restarts the interval, so nothing is stalled until it passes again.
      appliedIndex.incrementAndGet();
      server.checkLeaderProgress();
      Assert.assertFalse(server.getLeaderStallReason(), server.isLeaderStalled());
      clock.set(13_400L);
      server.checkLeaderProgress();
      Assert.assertFalse(server.getLeaderStallReason(), server.isLeaderStalled());

      // req3 replaces req2, so that only the applied index condition can report the stall.
      CompletableFuture<RaftClientReply> req3 = new CompletableFuture<>();
      server.setClientRequestSubmitter(r -> req3);
      Assert.assertThrows(
          CelebornRuntimeException.class, () -> server.submitRequest(newTestRequest()));
      req2.completeExceptionally(new IOException("failed without apply"));
      clock.set(14_100L);
      Assert.assertEquals(700L, server.getOldestPendingSubmitAgeMs());
      server.checkLeaderProgress();
      Assert.assertTrue(
          reasonAtStepDown.get(), reasonAtStepDown.get().contains("noApplyProgressMs=2000"));
      Assert.assertEquals(1, stepDownCalls.get());
      Assert.assertEquals(1L, server.getStepDownCount(HARaftServer.StepDownReason.PROGRESS_STALL));

      req3.completeExceptionally(new IOException("cleanup"));
    } finally {
      server.stop();
    }
  }

  @Test
  public void testProgressTrackedBeforeSubmitReturnsFuture() throws Exception {
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.HA_MASTER_RATIS_ROLE_CHECK_INTERVAL().key(), "60s");
    HARaftServer server = startSingleNodeLeader(conf);
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    try {
      AtomicLong clock = new AtomicLong(10_000L);
      server.setMonotonicTimeMsSupplier(clock::get);
      server.setClientRequestSubmitter(
          req -> {
            entered.countDown();
            try {
              release.await();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new IOException(e);
            }
            return CompletableFuture.completedFuture(successReply(req));
          });
      CompletableFuture<ResourceProtos.ResourceResponse> response =
          CompletableFuture.supplyAsync(() -> server.submitRequest(newTestRequest()));
      Assert.assertTrue(entered.await(5, TimeUnit.SECONDS));
      clock.addAndGet(conf.haMasterRatisLeaderProgressStallThresholdMs());
      server.checkLeaderProgress();
      Assert.assertTrue(server.isLeaderStalled());
      release.countDown();
      Assert.assertTrue(response.get(5, TimeUnit.SECONDS).getSuccess());
      Assert.assertFalse(server.isLeaderStalled());
    } finally {
      release.countDown();
      server.stop();
    }
  }

  @Test
  public void testIdleGapResetsProgressAndFailedStepDownOnlyBacksOff() throws Exception {
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.HA_MASTER_RATIS_REQUEST_SUBMIT_TIMEOUT().key(), "50ms");
    conf.set(CelebornConf.HA_MASTER_RATIS_LEADER_PROGRESS_CHECK_ENABLED().key(), "true");
    conf.set(CelebornConf.HA_MASTER_RATIS_LEADER_PROGRESS_STALL_THRESHOLD().key(), "1000ms");
    conf.set(CelebornConf.HA_MASTER_RATIS_LEADER_STEP_DOWN_MAX_PER_WINDOW().key(), "1");
    conf.set(CelebornConf.HA_MASTER_RATIS_ROLE_CHECK_INTERVAL().key(), "60s");
    HARaftServer server = startSingleNodeLeader(conf);
    try {
      AtomicLong clock = new AtomicLong(10_000L);
      server.setMonotonicTimeMsSupplier(clock::get);
      server.setAppliedIndexSupplier(() -> 5L);
      AtomicInteger attempts = new AtomicInteger();
      server.setStepDownExecutor(() -> attempts.incrementAndGet() > 1);
      CompletableFuture<RaftClientReply> first = new CompletableFuture<>();
      server.setClientRequestSubmitter(r -> first);
      Assert.assertThrows(
          CelebornRuntimeException.class, () -> server.submitRequest(newTestRequest()));
      server.checkLeaderProgress();
      first.completeExceptionally(new IOException("failed without apply"));

      // No role check observes the empty queue.
      clock.addAndGet(2_000L);
      CompletableFuture<RaftClientReply> second = new CompletableFuture<>();
      server.setClientRequestSubmitter(r -> second);
      Assert.assertThrows(
          CelebornRuntimeException.class, () -> server.submitRequest(newTestRequest()));
      clock.incrementAndGet();
      server.checkLeaderProgress();
      Assert.assertFalse(server.isLeaderStalled());
      Assert.assertEquals(0, attempts.get());

      clock.addAndGet(1_000L);
      server.checkLeaderProgress();
      Assert.assertEquals(1, attempts.get());
      Assert.assertEquals(0L, server.getStepDownCount(HARaftServer.StepDownReason.PROGRESS_STALL));
      clock.addAndGet(4_999L);
      server.checkLeaderProgress();
      Assert.assertEquals(1, attempts.get());
      clock.incrementAndGet();
      server.checkLeaderProgress();
      Assert.assertEquals(2, attempts.get());
      Assert.assertEquals(1L, server.getStepDownCount(HARaftServer.StepDownReason.PROGRESS_STALL));
      second.completeExceptionally(new IOException("cleanup"));
    } finally {
      server.stop();
    }
  }

  @Test
  public void testExpiryIsSuspendedWhileStalledAndExtendedOnRecovery() throws Exception {
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.HA_MASTER_RATIS_REQUEST_SUBMIT_TIMEOUT().key(), "50ms");
    conf.set(CelebornConf.HA_MASTER_RATIS_LEADER_PROGRESS_STALL_THRESHOLD().key(), "1000ms");
    conf.set(CelebornConf.HA_MASTER_RATIS_ROLE_CHECK_INTERVAL().key(), "60s");
    HARaftServer server = startSingleNodeLeader(conf);
    try {
      AtomicLong clock = new AtomicLong(10_000L);
      server.setMonotonicTimeMsSupplier(clock::get);
      // The deadlines set by the election have passed.
      server.setDeadlineTime(-1_000L, -1_000L);
      CompletableFuture<RaftClientReply> stalled = new CompletableFuture<>();
      server.setClientRequestSubmitter(r -> stalled);
      Assert.assertThrows(
          CelebornRuntimeException.class, () -> server.submitRequest(newTestRequest()));
      server.checkLeaderProgress();
      Assert.assertTrue(server.getWorkerTimeoutDeadline() < System.currentTimeMillis());

      clock.addAndGet(1_000L);
      server.checkLeaderProgress();
      Assert.assertTrue(server.isLeaderStalled());
      Assert.assertEquals(Long.MAX_VALUE, server.getWorkerTimeoutDeadline());
      Assert.assertEquals(Long.MAX_VALUE, server.getAppTimeoutDeadline());

      long recoveredAt = System.currentTimeMillis();
      stalled.completeExceptionally(new IOException("recovered"));
      Assert.assertFalse(server.isLeaderStalled());
      long workerDeadline = server.getWorkerTimeoutDeadline();
      long appDeadline = server.getAppTimeoutDeadline();
      Assert.assertTrue(workerDeadline >= recoveredAt + conf.workerHeartbeatTimeout());
      Assert.assertTrue(appDeadline >= recoveredAt + conf.appHeartbeatTimeoutMs());
      Assert.assertTrue(workerDeadline < Long.MAX_VALUE && appDeadline < Long.MAX_VALUE);
    } finally {
      server.stop();
    }
  }

  @Test
  public void testPeriodicCheckSurvivesFailures() throws Exception {
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.HA_MASTER_RATIS_REQUEST_SUBMIT_TIMEOUT().key(), "50ms");
    conf.set(CelebornConf.HA_MASTER_RATIS_LEADER_PROGRESS_STALL_THRESHOLD().key(), "1000ms");
    conf.set(CelebornConf.HA_MASTER_RATIS_ROLE_CHECK_INTERVAL().key(), "50ms");
    HARaftServer server = startSingleNodeLeader(conf);
    try {
      AtomicInteger failures = new AtomicInteger();
      server.setAppliedIndexSupplier(
          () -> {
            if (failures.incrementAndGet() <= 2) {
              throw new AssertionError("injected");
            }
            return 5L;
          });
      CompletableFuture<RaftClientReply> stalled = new CompletableFuture<>();
      server.setClientRequestSubmitter(r -> stalled);
      Assert.assertThrows(
          CelebornRuntimeException.class, () -> server.submitRequest(newTestRequest()));
      long deadline = System.currentTimeMillis() + 15_000L;
      while (!server.isLeaderStalled() && System.currentTimeMillis() < deadline) {
        Thread.sleep(50L);
      }
      Assert.assertTrue("The scheduled check should keep running", server.isLeaderStalled());
      stalled.completeExceptionally(new IOException("cleanup"));
    } finally {
      server.stop();
    }
  }

  @Test
  public void testInvalidSubmitTimeoutFailsStartup() {
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.HA_MASTER_RATIS_REQUEST_SUBMIT_TIMEOUT().key(), "-1s");
    Assert.assertThrows(IllegalArgumentException.class, () -> startSingleNodeLeader(conf));
  }

  @Test
  public void testLeaderProgressCheckCooldownAndRateLimit() throws Exception {
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.HA_MASTER_RATIS_REQUEST_SUBMIT_TIMEOUT().key(), "50ms");
    conf.set(CelebornConf.HA_MASTER_RATIS_LEADER_PROGRESS_CHECK_ENABLED().key(), "true");
    conf.set(CelebornConf.HA_MASTER_RATIS_LEADER_PROGRESS_STALL_THRESHOLD().key(), "1000ms");
    conf.set(CelebornConf.HA_MASTER_RATIS_LEADER_STEP_DOWN_COOLDOWN().key(), "5000ms");
    conf.set(CelebornConf.HA_MASTER_RATIS_LEADER_STEP_DOWN_MAX_PER_WINDOW().key(), "2");
    conf.set(CelebornConf.HA_MASTER_RATIS_LEADER_STEP_DOWN_RATE_WINDOW().key(), "20000ms");
    conf.set(CelebornConf.HA_MASTER_RATIS_ROLE_CHECK_INTERVAL().key(), "60s");
    HARaftServer server = startSingleNodeLeader(conf);
    try {
      AtomicLong clock = new AtomicLong(10_000L);
      server.setMonotonicTimeMsSupplier(clock::get);

      AtomicInteger stepDownCalls = new AtomicInteger(0);
      server.setStepDownExecutor(
          () -> {
            stepDownCalls.incrementAndGet();
            return true;
          });

      CompletableFuture<RaftClientReply> stalled = new CompletableFuture<>();
      server.setClientRequestSubmitter(r -> stalled);
      Assert.assertThrows(
          CelebornRuntimeException.class, () -> server.submitRequest(newTestRequest()));

      // 1st step-down at t=11_500
      clock.set(11_500L);
      server.checkLeaderProgress();
      Assert.assertEquals(1, stepDownCalls.get());

      // Within 5s cooldown (t=14_000): suppressed, still marked stalled
      clock.set(14_000L);
      server.checkLeaderProgress();
      Assert.assertEquals(1, stepDownCalls.get());
      Assert.assertTrue(server.isLeaderStalled());

      // Past cooldown (t=17_000): 2nd step-down allowed
      clock.set(17_000L);
      server.checkLeaderProgress();
      Assert.assertEquals(2, stepDownCalls.get());

      // Past cooldown (t=23_000), but 2 step-downs already occurred within 20s window: suppressed
      clock.set(23_000L);
      server.checkLeaderProgress();
      Assert.assertEquals(2, stepDownCalls.get());
      Assert.assertTrue(server.isLeaderStalled());

      // Once 1st step-down (t=11_500) ages out of 20s window (t=31_600): 3rd step-down allowed
      clock.set(31_600L);
      server.checkLeaderProgress();
      Assert.assertEquals(3, stepDownCalls.get());
      Assert.assertEquals(3L, server.getStepDownCount(HARaftServer.StepDownReason.PROGRESS_STALL));

      stalled.completeExceptionally(new IOException("cleanup"));
    } finally {
      server.stop();
    }
  }

  @Test
  public void testLeaderProgressCheckStepsDownRealClusterLeader() throws Exception {
    int[] rpcPorts = {selectRandomPort(), selectRandomPort(), selectRandomPort()};
    int[] ratisPorts = {selectRandomPort(), selectRandomPort(), selectRandomPort()};
    MasterNode[] nodes = new MasterNode[3];
    for (int i = 0; i < 3; i++) {
      nodes[i] =
          new MasterNode.Builder()
              .setNodeId("master-" + (i + 1))
              .setHost("127.0.0.1")
              .setRpcPort(rpcPorts[i])
              .setRatisPort(ratisPorts[i])
              .build();
    }

    HARaftServer[] servers = new HARaftServer[3];
    try {
      for (int i = 0; i < 3; i++) {
        CelebornConf conf = new CelebornConf();
        File dir = createTempRatisDir("celeborn-ratis-3node-" + i + "-");
        conf.set(CelebornConf.HA_MASTER_RATIS_STORAGE_DIR().key(), dir.getAbsolutePath());
        conf.set(CelebornConf.HA_MASTER_RATIS_REQUEST_SUBMIT_TIMEOUT().key(), "100ms");
        conf.set(CelebornConf.HA_MASTER_RATIS_LEADER_PROGRESS_CHECK_ENABLED().key(), "true");
        conf.set(CelebornConf.HA_MASTER_RATIS_LEADER_PROGRESS_STALL_THRESHOLD().key(), "1000ms");
        conf.set(CelebornConf.HA_MASTER_RATIS_ROLE_CHECK_INTERVAL().key(), "60s");
        HAMasterMetaManager meta = new HAMasterMetaManager(Mockito.mock(RpcEnv.class), conf);
        MetaHandler handler = new MetaHandler(meta);
        List<MasterNode> peers = Arrays.asList(nodes[(i + 1) % 3], nodes[(i + 2) % 3]);
        servers[i] = HARaftServer.newMasterRatisServer(handler, conf, nodes[i], peers);
        meta.setRatisServer(servers[i]);
        servers[i].start();
      }

      HARaftServer leader = waitForLeader(Arrays.asList(servers), 30_000L);
      AtomicLong clock = new AtomicLong(10_000L);
      leader.setMonotonicTimeMsSupplier(clock::get);

      CompletableFuture<RaftClientReply> stalled = new CompletableFuture<>();
      leader.setClientRequestSubmitter(r -> stalled);
      try {
        leader.submitRequest(newTestRequest());
        Assert.fail("Expected submitRequest to time out");
      } catch (CelebornRuntimeException expected) {
        Assert.assertTrue(expected.getCause() instanceof TimeoutException);
      }

      clock.addAndGet(2_000L);
      leader.checkLeaderProgress();

      Assert.assertFalse("Stalled leader should have stepped down", leader.isLeader());
      Assert.assertEquals(1L, leader.getStepDownCount(HARaftServer.StepDownReason.PROGRESS_STALL));
      Assert.assertFalse(
          "Follower should no longer report leaderStalled after stepping down",
          leader.isLeaderStalled());

      // Another peer should take leadership and be healthy.
      HARaftServer newLeader = waitForLeader(Arrays.asList(servers), 30_000L);
      Assert.assertNotNull(newLeader);

      stalled.completeExceptionally(new IOException("cleanup"));
    } finally {
      for (HARaftServer s : servers) {
        if (s != null) {
          s.stop();
        }
      }
    }
  }

  @Test
  public void testThreeNodeStepDownWithRealLogWorkerStallAndReadOnlyStorage() throws Exception {
    int[] rpcPorts = {selectRandomPort(), selectRandomPort(), selectRandomPort()};
    int[] ratisPorts = {selectRandomPort(), selectRandomPort(), selectRandomPort()};
    MasterNode[] nodes = new MasterNode[3];
    for (int i = 0; i < 3; i++) {
      nodes[i] =
          new MasterNode.Builder()
              .setNodeId("master-real-" + (i + 1))
              .setHost("127.0.0.1")
              .setRpcPort(rpcPorts[i])
              .setRatisPort(ratisPorts[i])
              .build();
    }

    HARaftServer[] servers = new HARaftServer[3];
    CountDownLatch writeBlocked = new CountDownLatch(1);
    CountDownLatch releaseWrite = new CountDownLatch(1);
    File leaderCurrentDir = null;
    try {
      for (int i = 0; i < 3; i++) {
        CelebornConf conf = new CelebornConf();
        File dir = createTempRatisDir("celeborn-ratis-realstall-" + i + "-");
        conf.set(CelebornConf.HA_MASTER_RATIS_STORAGE_DIR().key(), dir.getAbsolutePath());
        conf.set(CelebornConf.HA_MASTER_RATIS_REQUEST_SUBMIT_TIMEOUT().key(), "500ms");
        conf.set(CelebornConf.HA_MASTER_RATIS_LEADER_PROGRESS_CHECK_ENABLED().key(), "true");
        conf.set(CelebornConf.HA_MASTER_RATIS_LEADER_PROGRESS_STALL_THRESHOLD().key(), "1000ms");
        conf.set(CelebornConf.HA_MASTER_RATIS_ROLE_CHECK_INTERVAL().key(), "60s");
        conf.set(CelebornConf.HA_MASTER_RATIS_UNEXPECTED_CLOSE_ACTION().key(), "none");
        HAMasterMetaManager meta = new HAMasterMetaManager(Mockito.mock(RpcEnv.class), conf);
        MetaHandler handler = new MetaHandler(meta);
        List<MasterNode> peers = Arrays.asList(nodes[(i + 1) % 3], nodes[(i + 2) % 3]);
        servers[i] = HARaftServer.newMasterRatisServer(handler, conf, nodes[i], peers);
        meta.setRatisServer(servers[i]);
        servers[i].start();
      }

      HARaftServer leader = waitForLeader(Arrays.asList(servers), 30_000L);
      // Warm up with a real write so the open log segment and storage directory are initialized.
      ResourceProtos.ResourceResponse warmupResp = submitUntilLeaderReady(leader, 15_000L);
      Assert.assertTrue(warmupResp.getSuccess());

      // Intercept the real SegmentedRaftLogWorker output stream on the leader (no submitter mock).
      Field serverField = HARaftServer.class.getDeclaredField("server");
      serverField.setAccessible(true);
      RaftServer ratisServer = (RaftServer) serverField.get(leader);
      RaftServer.Division division = ratisServer.getDivision(HARaftServer.RAFT_GROUP_ID);
      leaderCurrentDir = division.getRaftStorage().getStorageDir().getCurrentDir();

      SegmentedRaftLog raftLog = (SegmentedRaftLog) division.getRaftLog();
      Field workerField = SegmentedRaftLog.class.getDeclaredField("fileLogWorker");
      workerField.setAccessible(true);
      Object fileLogWorker = workerField.get(raftLog);
      Field outField = fileLogWorker.getClass().getDeclaredField("out");
      outField.setAccessible(true);
      SegmentedRaftLogOutputStream realOut =
          (SegmentedRaftLogOutputStream) outField.get(fileLogWorker);
      Assert.assertNotNull("Expected open SegmentedRaftLogOutputStream after warmup", realOut);

      SegmentedRaftLogOutputStream stalledOut = Mockito.spy(realOut);
      Mockito.doAnswer(
              invocation -> {
                writeBlocked.countDown();
                releaseWrite.await();
                return invocation.callRealMethod();
              })
          .when(stalledOut)
          .write(Mockito.any());
      outField.set(fileLogWorker, stalledOut);

      AtomicLong clock = new AtomicLong(10_000L);
      leader.setMonotonicTimeMsSupplier(clock::get);

      // Submit through the real Ratis pipeline: appendTransaction -> SegmentedRaftLogWorker.
      try {
        leader.submitRequest(newTestRequest());
        Assert.fail("Expected submitRequest to time out while SegmentedRaftLogWorker is blocked");
      } catch (CelebornRuntimeException expected) {
        Assert.assertTrue(expected.getCause() instanceof TimeoutException);
      }

      Assert.assertTrue(
          "Expected real SegmentedRaftLogWorker thread to be blocked in out.write()",
          writeBlocked.await(5, TimeUnit.SECONDS));
      Assert.assertEquals(1L, leader.getSubmitTimeoutCount());
      Assert.assertEquals(1, leader.getPendingSubmitCount());

      // Make the leader's Raft current/ dir read-only to prove stepDown() does not write metadata.
      Assert.assertTrue(leaderCurrentDir.setWritable(false));

      clock.addAndGet(2_000L);
      leader.checkLeaderProgress();

      Assert.assertFalse(
          "Leader should step down even while SegmentedRaftLogWorker is blocked and dir is RO",
          leader.isLeader());
      Assert.assertEquals(1L, leader.getStepDownCount(HARaftServer.StepDownReason.PROGRESS_STALL));
      Assert.assertFalse(
          "Stepped-down follower should not report leaderStalled", leader.isLeaderStalled());

      // One of the two healthy peers must become leader and commit writes while old leader is still
      // blocked in SegmentedRaftLogWorker with a read-only Raft storage directory.
      List<HARaftServer> otherPeers = new ArrayList<>();
      for (HARaftServer s : servers) {
        if (s != leader) {
          otherPeers.add(s);
        }
      }
      HARaftServer newLeader = waitForLeader(otherPeers, 30_000L);
      Assert.assertNotSame(leader, newLeader);
      ResourceProtos.ResourceResponse failoverResp = submitUntilLeaderReady(newLeader, 15_000L);
      Assert.assertTrue(
          "New leader should commit requests while old leader log worker is still stalled",
          failoverResp.getSuccess());
    } finally {
      if (leaderCurrentDir != null) {
        leaderCurrentDir.setWritable(true);
      }
      releaseWrite.countDown();
      for (HARaftServer s : servers) {
        if (s != null) {
          s.stop();
        }
      }
    }
  }
}
