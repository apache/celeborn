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
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.ratis.proto.RaftProtos;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.raftlog.RaftLog;
import org.apache.ratis.statemachine.SnapshotInfo;
import org.apache.ratis.statemachine.impl.SimpleStateMachineStorage;
import org.apache.ratis.util.LifeCycle;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.protocol.PbMetaAppHeartbeatRequest;
import org.apache.celeborn.common.protocol.PbMetaRequest;
import org.apache.celeborn.common.protocol.PbMetaRequestResponse;
import org.apache.celeborn.common.protocol.PbMetaRequestType;
import org.apache.celeborn.common.protocol.PbSnapshotMetaInfo;
import org.apache.celeborn.common.util.JavaUtils;

public class StateMachineApplyLagSuiteJ {
  private static final int NUM_WRITES = 5;
  private static final long TIMEOUT_MS = 30_000;

  private HARaftServer ratisServer;
  private HAMasterMetaManager metaSystem;
  private BlockingMetaHandler handler;
  private ExecutorService submitters;
  private File tmpDir;

  /** Blocks the first write applied after {@link #blockNextWrite} is set, until released. */
  private static class BlockingMetaHandler extends MetaHandler {
    final AtomicBoolean blockNextWrite = new AtomicBoolean(false);
    final CountDownLatch blocked = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);

    BlockingMetaHandler(HAMasterMetaManager metaSystem) {
      super(metaSystem);
    }

    @Override
    public PbMetaRequestResponse handleWriteRequest(PbMetaRequest request, long logIndex) {
      if (blockNextWrite.compareAndSet(true, false)) {
        blocked.countDown();
        try {
          release.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      return super.handleWriteRequest(request, logIndex);
    }
  }

  private interface Condition {
    boolean check() throws Exception;
  }

  @Before
  public void init() throws Exception {
    CelebornConf conf = new CelebornConf();
    metaSystem = new HAMasterMetaManager(null, conf);
    handler = new BlockingMetaHandler(metaSystem);
    tmpDir = File.createTempFile("celeborn-ratis-tmp", "for-test-only");
    tmpDir.delete();
    tmpDir.mkdirs();
    conf.set(CelebornConf.HA_MASTER_RATIS_STORAGE_DIR().key(), tmpDir.getAbsolutePath());
    MasterNode masterNode =
        new MasterNode.Builder()
            .setNodeId(UUID.randomUUID().toString())
            .setHost("localhost")
            .setRatisPort(9997)
            .build();
    ratisServer =
        HARaftServer.newMasterRatisServer(handler, conf, masterNode, Collections.emptyList());
    metaSystem.setRatisServer(ratisServer);
    ratisServer.start();
    submitters = Executors.newFixedThreadPool(NUM_WRITES);
    waitForLeaderReady();
  }

  @After
  public void shutdown() throws IOException {
    // Never leave the apply executor blocked, or stopping the server could hang.
    if (handler != null) {
      handler.release.countDown();
    }
    if (submitters != null) {
      submitters.shutdownNow();
    }
    if (ratisServer != null) {
      ratisServer.stop();
    }
    if (tmpDir != null) {
      JavaUtils.deleteRecursively(tmpDir);
    }
  }

  @Test(timeout = 120_000)
  public void testApplyLagCoversWritesThatHaveNotFinished() throws Exception {
    // Start from a settled log, so the first new write lands at baseIndex + 1.
    waitForSettledLog();
    long baseIndex = ratisServer.getLastCommittedIndex();

    handler.blockNextWrite.set(true);
    List<Future<?>> writes = new ArrayList<>();
    for (int i = 0; i < NUM_WRITES; i++) {
      String host = "host" + i;
      writes.add(submitters.submit(() -> registerWorker(host)));
    }
    Assert.assertTrue(
        "No write reached the state machine.",
        handler.blocked.await(TIMEOUT_MS, TimeUnit.MILLISECONDS));

    // All writes commit even though the first one is stuck applying. After the last write
    // commits, the leader writes a metadata entry and commits it too, so the committed index
    // ends up past all of them.
    long committedTarget = baseIndex + NUM_WRITES + 1;
    waitUntil(
        "writes and a following metadata entry to commit",
        () -> ratisServer.getLastCommittedIndex() >= committedTarget);

    // Ratis applies a committed metadata entry within milliseconds. Watch for a while to make
    // sure that never moves the applied index past the write that is still blocked.
    long deadline = System.currentTimeMillis() + 1_000;
    while (System.currentTimeMillis() < deadline) {
      // Same read order as applyLag(): committed first, then applied.
      long committed = ratisServer.getLastCommittedIndex();
      long applied = fullyAppliedIndex();
      long lag = Math.max(0L, committed - applied);
      Assert.assertTrue(
          "Applied index moved past a write that has not finished: applied="
              + applied
              + " firstPendingWrite="
              + (baseIndex + 1)
              + " committed="
              + committed,
          applied <= baseIndex);
      Assert.assertTrue(
          "Apply lag should cover all pending entries, but was " + lag, lag >= NUM_WRITES + 1);
      Assert.assertEquals("No write should be visible yet.", 0, metaSystem.workersMap.size());
      Thread.sleep(50);
    }

    handler.release.countDown();
    for (Future<?> write : writes) {
      write.get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    waitUntil("apply lag to return to 0", () -> applyLag() == 0);
    Assert.assertEquals(NUM_WRITES, metaSystem.workersMap.size());
  }

  @Test(timeout = 120_000)
  public void testSnapshotIncludesWritesAfterLastMetadataEntry() throws Exception {
    waitForSettledLog();
    StateMachine machine = ratisServer.getMasterStateMachine();
    TermIndex previous = machine.getLastAppliedTermIndex();
    long term = previous.getTerm() + 1;
    long first = previous.getIndex() + 1;

    // A batch can end with state machine entries, without a trailing metadata notification.
    applyHeartbeat(term, first).get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
    applyHeartbeat(term, first + 1).get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
    Assert.assertEquals(first + 1, machine.takeSnapshot());
    SnapshotInfo snapshot = machine.getLatestSnapshot();
    Assert.assertEquals(TermIndex.valueOf(term, first + 1), snapshot.getTermIndex());
    Assert.assertEquals(snapshot.getTermIndex(), machine.getLastAppliedTermIndex());
    PbSnapshotMetaInfo contents =
        PbSnapshotMetaInfo.parseFrom(Files.readAllBytes(snapshot.getFiles().get(0).getPath()));
    Assert.assertEquals(20L, contents.getPartitionTotalWritten());
  }

  @Test(timeout = 120_000)
  public void testMetadataOvertakesPendingWrite() throws Exception {
    waitForSettledLog();
    StateMachine machine = ratisServer.getMasterStateMachine();
    TermIndex previous = machine.getLastAppliedTermIndex();
    long first = previous.getIndex() + 1;
    handler.blockNextWrite.set(true);
    CompletableFuture<Message> write = applyHeartbeat(previous.getTerm(), first);
    Assert.assertTrue(handler.blocked.await(TIMEOUT_MS, TimeUnit.MILLISECONDS));
    machine.notifyTermIndexUpdated(previous.getTerm() + 1, first + 1);
    Assert.assertEquals(previous.getIndex(), machine.getLastFullyAppliedIndex());
    Assert.assertEquals(RaftLog.INVALID_LOG_INDEX, machine.takeSnapshot());
    handler.release.countDown();
    write.get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
    Assert.assertEquals(first + 1, machine.takeSnapshot());
    Assert.assertEquals(
        TermIndex.valueOf(previous.getTerm() + 1, first + 1),
        machine.getLatestSnapshot().getTermIndex());
    Assert.assertEquals(10L, metaSystem.partitionTotalWritten.sum());
  }

  @Test(timeout = 120_000)
  public void testSnapshotInstallDrainsEarlierWrites() throws Exception {
    waitForSettledLog();
    StateMachine machine = ratisServer.getMasterStateMachine();
    TermIndex previous = machine.getLastAppliedTermIndex();
    long first = previous.getIndex() + 1;
    long term = previous.getTerm();
    handler.blockNextWrite.set(true);
    CompletableFuture<Message> blocked = applyHeartbeat(term, first);
    Assert.assertTrue(handler.blocked.await(TIMEOUT_MS, TimeUnit.MILLISECONDS));
    CompletableFuture<Message> queued = applyHeartbeat(term, first + 1);

    // Both heartbeats are included in the snapshot, followed by AppLost.
    SimpleStateMachineStorage storage =
        (SimpleStateMachineStorage) machine.getStateMachineStorage();
    File file = storage.getSnapshotFile(term, first + 2);
    Files.write(
        file.toPath(),
        PbSnapshotMetaInfo.newBuilder().setPartitionTotalWritten(20L).build().toByteArray());
    machine.pause();
    Future<?> reload =
        submitters.submit(
            () -> {
              machine.reinitialize();
              return null;
            });
    waitUntil(
        "snapshot installation to start",
        () -> reload.isDone() || machine.getLifeCycleState() == LifeCycle.State.STARTING);
    handler.release.countDown();
    reload.get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
    blocked.get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
    queued.get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
    Assert.assertEquals(first + 2, machine.getLastFullyAppliedIndex());
    Assert.assertEquals(20L, metaSystem.partitionTotalWritten.sum());
    Assert.assertFalse(metaSystem.appHeartbeatTime.containsKey("app"));
  }

  private CompletableFuture<Message> applyHeartbeat(long term, long index) throws Exception {
    PbMetaRequest request =
        PbMetaRequest.newBuilder()
            .setMetaRequestType(PbMetaRequestType.AppHeartbeat)
            .setAppHeartbeatRequest(
                PbMetaAppHeartbeatRequest.newBuilder()
                    .setAppId("app")
                    .setTime(index)
                    .setTotalWritten(10L))
            .build();
    RaftProtos.LogEntryProto entry =
        RaftProtos.LogEntryProto.newBuilder()
            .setTerm(term)
            .setIndex(index)
            .setStateMachineLogEntry(
                RaftProtos.StateMachineLogEntryProto.newBuilder()
                    .setLogData(HAHelper.convertRequestToByteString(request)))
            .build();
    StateMachine machine = ratisServer.getMasterStateMachine();
    return machine.applyTransaction(
        machine.startTransaction(entry, RaftProtos.RaftPeerRole.FOLLOWER));
  }

  private void registerWorker(String host) {
    metaSystem.handleRegisterWorker(
        host,
        1,
        2,
        3,
        4,
        5,
        "networkLocation",
        new HashMap<>(),
        new HashMap<>(),
        UUID.randomUUID().toString(),
        UUID.randomUUID() + "#1");
  }

  private long fullyAppliedIndex() {
    return ratisServer.getMasterStateMachine().getLastFullyAppliedIndex();
  }

  /** Same calculation as the RatisApplyLag gauge in Master. */
  private long applyLag() throws IOException {
    long committed = ratisServer.getLastCommittedIndex();
    long applied = fullyAppliedIndex();
    return Math.max(0L, committed - applied);
  }

  /** Waits until every entry in the log is committed and applied. */
  private void waitForSettledLog() throws Exception {
    waitUntil(
        "log to be fully committed and applied",
        () -> {
          long lastLogIndex =
              ratisServer
                  .getServer()
                  .getDivision(ratisServer.getGroupId())
                  .getRaftLog()
                  .getLastEntryTermIndex()
                  .getIndex();
          return ratisServer.getLastCommittedIndex() == lastLogIndex && applyLag() == 0;
        });
  }

  private void waitForLeaderReady() throws Exception {
    // A new leader rejects writes until its first entry of the new term is applied.
    waitUntil(
        "raft server to become a ready leader",
        () -> {
          if (!ratisServer.isLeader()) {
            return false;
          }
          try {
            return ratisServer
                .getServer()
                .getDivision(ratisServer.getGroupId())
                .getInfo()
                .isLeaderReady();
          } catch (IOException e) {
            return false;
          }
        });
  }

  private static void waitUntil(String what, Condition condition) throws Exception {
    long deadline = System.currentTimeMillis() + TIMEOUT_MS;
    while (System.currentTimeMillis() < deadline) {
      if (condition.check()) {
        return;
      }
      Thread.sleep(50);
    }
    Assert.fail("Timed out waiting for " + what);
  }
}
