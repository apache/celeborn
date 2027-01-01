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

import static org.apache.celeborn.service.deploy.master.clustermeta.ha.ScaleStateProtocolSuiteJ.pendingState;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import org.apache.ratis.server.protocol.TermIndex;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.network.CelebornRackResolver;
import org.apache.celeborn.common.protocol.PbCompareAndSetScaleStateRequest;
import org.apache.celeborn.common.protocol.PbMetaRequest;
import org.apache.celeborn.common.protocol.PbMetaRequestStatus;
import org.apache.celeborn.common.protocol.PbPendingScaleOperation;
import org.apache.celeborn.common.protocol.PbScaleOperation;
import org.apache.celeborn.common.protocol.PbScaleState;
import org.apache.celeborn.common.protocol.PbSnapshotMetaInfo;
import org.apache.celeborn.service.deploy.master.ApplicationMetricsSource;
import org.apache.celeborn.service.deploy.master.clustermeta.ResourceProtos;
import org.apache.celeborn.service.deploy.master.clustermeta.SingleMasterMetaManager;

public class ScaleStateSuiteJ {
  @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

  private SingleMasterMetaManager single;
  private HAMasterMetaManager replica;

  @Before
  public void setUp() {
    CelebornConf conf = new CelebornConf();
    conf.set("celeborn.master.ha.heartbeat.batch.enabled", "false");
    CelebornRackResolver resolver = mock(CelebornRackResolver.class);
    ApplicationMetricsSource metrics = mock(ApplicationMetricsSource.class);
    single = new SingleMasterMetaManager(null, conf, resolver, metrics);
    replica = new HAMasterMetaManager(null, conf, resolver, metrics);
  }

  @Test
  public void testRevisionAndConfirmedMembershipAreAtomicPerGroup() {
    assertEquals(PbScaleState.getDefaultInstance(), single.getScaleState(""));
    PbScaleState initial = pendingState("").toBuilder().setRevision(99L).build();
    assertTrue(single.handleCompareAndSetScaleState("", -1L, 0L, initial));
    assertTrue(single.handleCompareAndSetScaleState("other", -1L, 0L, pendingState("other")));
    PbScaleState saved = single.getScaleState("");
    assertEquals(initial.toBuilder().setRevision(1L).build(), saved);
    PbScaleState completed =
        saved
            .toBuilder()
            .removeConfirmedMembers(1)
            .clearPendingOperation()
            .clearWaitSinceMs()
            .build();
    assertFalse(single.handleCompareAndSetScaleState("", -1L, 0L, completed));
    assertEquals(saved, single.getScaleState(""));
    assertTrue(single.handleCompareAndSetScaleState("", -1L, 1L, completed));
    assertEquals(completed.toBuilder().setRevision(2L).build(), single.getScaleState(""));
    assertEquals(
        pendingState("other").toBuilder().setRevision(1L).build(), single.getScaleState("other"));
    assertEquals(PbScaleState.getDefaultInstance(), replica.getScaleState(""));
  }

  @Test
  public void testPlatformIdCanBeRecordedAfterMemberOrderChanges() {
    PbScaleState.Builder original = pendingState("").toBuilder();
    original
        .getPendingOperationBuilder()
        .getOperationBuilder()
        .getSourceSpecBuilder()
        .getMemberBuilder()
        .clearMemberIds()
        .addMemberIds("b")
        .addMemberIds("a");
    assertTrue(single.handleCompareAndSetScaleState("", -1L, 0L, original.build()));
    PbScaleState.Builder canonical = pendingState("").toBuilder();
    canonical.getPendingOperationBuilder().setPlatformOperationId("job-1");
    assertTrue(single.handleCompareAndSetScaleState("", -1L, 1L, canonical.build()));
    assertEquals("job-1", single.getScaleState("").getPendingOperation().getPlatformOperationId());
  }

  @Test
  public void testPendingApprovalAllowsOnlyFillingThePlatformId() {
    PbScaleState state = pendingState("");
    assertTrue(single.handleCompareAndSetScaleState("", -1L, 0L, state));
    PbPendingScaleOperation submitted =
        state.getPendingOperation().toBuilder().setPlatformOperationId("job-1").build();
    PbScaleState next = state.toBuilder().setPendingOperation(submitted).build();
    assertTrue(single.handleCompareAndSetScaleState("", -1L, 1L, next));
    PbScaleState saved = single.getScaleState("");
    assertEquals(next.toBuilder().setRevision(2L).build(), saved);

    PbScaleOperation operation = submitted.getOperation();
    PbScaleOperation.Builder changedVersion = operation.toBuilder();
    changedVersion.getWorkloadBuilder().setWorkloadVersion("v2");
    assertPendingConflict(saved, submitted.toBuilder().clearPlatformOperationId());
    assertPendingConflict(saved, submitted.toBuilder().setPlatformOperationId("job-2"));
    assertPendingConflict(saved, submitted.toBuilder().setApprovedAtMs(43L));
    assertPendingConflict(
        saved, submitted.toBuilder().setOperation(operation.toBuilder().setRequestId("other")));
    assertPendingConflict(saved, submitted.toBuilder().setOperation(changedVersion));
    assertEquals(saved, single.getScaleState(""));
    assertTrue(
        single.handleCompareAndSetScaleState(
            "", -1L, 2L, saved.toBuilder().clearWaitSinceMs().build()));
  }

  private void assertPendingConflict(PbScaleState saved, PbPendingScaleOperation.Builder pending) {
    PbScaleState changed = saved.toBuilder().setPendingOperation(pending).build();
    assertFalse(single.handleCompareAndSetScaleState("", -1L, saved.getRevision(), changed));
  }

  @Test
  public void testConcurrentWritersCannotBothClaimARevision() throws Exception {
    CyclicBarrier start = new CyclicBarrier(2);
    PbScaleState pending = pendingState("");
    PbScaleState other = PbScaleState.newBuilder().setWorkloadUid("other").build();
    FutureTask<Boolean> first =
        new FutureTask<>(
            () -> {
              start.await(5, TimeUnit.SECONDS);
              return single.handleCompareAndSetScaleState("", -1L, 0L, pending);
            });
    Thread writer = new Thread(first);
    writer.start();
    try {
      start.await(5, TimeUnit.SECONDS);
      boolean second = single.handleCompareAndSetScaleState("", -1L, 0L, other);
      assertTrue(first.get(5, TimeUnit.SECONDS) ^ second);
      PbScaleState winner = second ? other : pending;
      assertEquals(winner.toBuilder().setRevision(1L).build(), single.getScaleState(""));
    } finally {
      first.cancel(true);
      writer.join(5000);
      assertFalse(writer.isAlive());
    }
  }

  @Test
  public void testReplayFencesByEntryTermAndRejectsInvalidStateWithoutMutation() {
    HARaftServer server = mock(HARaftServer.class);
    replica.setRatisServer(server);
    MetaHandler handler = new MetaHandler(replica);
    when(server.submitMetaRequest(any(PbMetaRequest.class)))
        .thenAnswer(
            invocation -> {
              PbMetaRequest request = invocation.getArgument(0);
              assertEquals(
                  PbMetaRequestStatus.STALE_SCALE_STATE,
                  handler.handleWriteRequest(request).getStatus());
              return ResourceProtos.ResourceResponse.parseFrom(
                  handler.handleWriteRequest(request, TermIndex.valueOf(7L, 100L)).toByteArray());
            });
    assertThrows(
        IllegalArgumentException.class,
        () -> single.handleCompareAndSetScaleState("", -1L, 0L, pendingState("other")));
    assertThrows(
        IllegalArgumentException.class,
        () -> replica.handleCompareAndSetScaleState("", 7L, 0L, pendingState("other")));
    assertEquals(PbScaleState.getDefaultInstance(), replica.getScaleState(""));
    PbScaleState state = pendingState("");
    assertFalse(replica.handleCompareAndSetScaleState("", 100L, 0L, state));
    assertTrue(replica.handleCompareAndSetScaleState("", 7L, 0L, state));
    assertFalse(replica.handleCompareAndSetScaleState("", 7L, 0L, state));
    assertEquals(state.toBuilder().setRevision(1L).build(), replica.getScaleState(""));
  }

  @Test
  public void testSnapshotReplacesAllGroupsAndRejectsMalformedStateBeforeCleanup()
      throws Exception {
    assertTrue(single.handleCompareAndSetScaleState("", -1L, 0L, pendingState("")));
    assertTrue(single.handleCompareAndSetScaleState("other", -1L, 0L, pendingState("other")));
    File snapshot = temporaryFolder.newFile();
    single.writeMetaInfoToFile(snapshot);
    replica.restoreMetaFromFile(snapshot);
    assertEquals(single.getScaleState(""), replica.getScaleState(""));
    assertEquals(single.getScaleState("other"), replica.getScaleState("other"));

    PbSnapshotMetaInfo invalid =
        PbSnapshotMetaInfo.newBuilder().putScaleStates("bad", pendingState("bad")).build();
    Files.write(snapshot.toPath(), invalid.toByteArray());
    assertThrows(IOException.class, () -> replica.restoreMetaFromFile(snapshot));
    assertEquals(single.getScaleState(""), replica.getScaleState(""));
    assertEquals(single.getScaleState("other"), replica.getScaleState("other"));

    PbScaleState saved = replica.getScaleState("");
    PbScaleState completed =
        saved
            .toBuilder()
            .clearPendingOperation()
            .removeConfirmedMembers(1)
            .clearWaitSinceMs()
            .build();
    PbCompareAndSetScaleStateRequest replay =
        PbCompareAndSetScaleStateRequest.newBuilder()
            .setScaleGroup("")
            .setLeaderTerm(7L)
            .setExpectedRevision(saved.getRevision())
            .setState(completed)
            .build();
    assertTrue(replica.applyScaleState(replay, 7L));
    assertFalse(replica.applyScaleState(replay, 7L));
    assertEquals(completed.toBuilder().setRevision(2L).build(), replica.getScaleState(""));
    assertEquals(single.getScaleState("other"), replica.getScaleState("other"));

    Files.write(snapshot.toPath(), PbSnapshotMetaInfo.getDefaultInstance().toByteArray());
    replica.restoreMetaFromFile(snapshot);
    assertEquals(PbScaleState.getDefaultInstance(), replica.getScaleState(""));
    assertEquals(PbScaleState.getDefaultInstance(), replica.getScaleState("other"));
  }
}
