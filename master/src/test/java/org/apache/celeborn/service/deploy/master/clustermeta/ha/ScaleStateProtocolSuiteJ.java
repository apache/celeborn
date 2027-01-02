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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import org.junit.Test;

import org.apache.celeborn.common.protocol.PbCompareAndSetScaleStateRequest;
import org.apache.celeborn.common.protocol.PbMemberSpec;
import org.apache.celeborn.common.protocol.PbMetaRequest;
import org.apache.celeborn.common.protocol.PbMetaRequestResponse;
import org.apache.celeborn.common.protocol.PbMetaRequestStatus;
import org.apache.celeborn.common.protocol.PbMetaRequestType;
import org.apache.celeborn.common.protocol.PbOrdinalSpec;
import org.apache.celeborn.common.protocol.PbPendingScaleOperation;
import org.apache.celeborn.common.protocol.PbScaleMember;
import org.apache.celeborn.common.protocol.PbScaleOperation;
import org.apache.celeborn.common.protocol.PbScaleState;
import org.apache.celeborn.common.protocol.PbScaleWorkload;
import org.apache.celeborn.common.protocol.PbSnapshotMetaInfo;
import org.apache.celeborn.common.protocol.PbWorkloadSpec;
import org.apache.celeborn.service.deploy.master.clustermeta.ResourceProtos;

public class ScaleStateProtocolSuiteJ {
  @Test
  public void testScaleStateWireTagsAndFailureStatuses() throws Exception {
    assertEquals(25, PbSnapshotMetaInfo.SCALESTATES_FIELD_NUMBER);
    assertEquals(34, PbMetaRequestType.CompareAndSetScaleState.getNumber());
    assertEquals(30, PbMetaRequest.COMPAREANDSETSCALESTATEREQUEST_FIELD_NUMBER);
    assertEquals(5, PbMetaRequestStatus.STALE_SCALE_STATE.getNumber());
    assertEquals(6, PbMetaRequestStatus.INVALID_SCALE_STATE.getNumber());
    for (PbMetaRequestStatus status :
        new PbMetaRequestStatus[] {
          PbMetaRequestStatus.STALE_SCALE_STATE, PbMetaRequestStatus.INVALID_SCALE_STATE
        }) {
      PbMetaRequestResponse response =
          PbMetaRequestResponse.newBuilder()
              .setMetaRequestType(PbMetaRequestType.CompareAndSetScaleState)
              .setStatus(status)
              .setSuccess(false)
              .build();
      ResourceProtos.ResourceResponse decoded =
          ResourceProtos.ResourceResponse.parseFrom(response.toByteArray());
      assertEquals(ResourceProtos.Type.CompareAndSetScaleState, decoded.getCmdType());
      assertFalse(decoded.getSuccess());
      assertEquals(status.name(), decoded.getStatus().name());
    }
  }

  @Test
  public void testBothSchemasPreserveSpecsAndOptionalFields() throws Exception {
    PbScaleState state = pendingState("group");
    ResourceProtos.ScaleState decoded = roundTrip("group", state);
    assertTrue(decoded.hasWaitSinceMs());
    assertEquals(0L, decoded.getWaitSinceMs());
    assertEquals("instance-b", decoded.getConfirmedMembers(1).getInstanceId());
    ResourceProtos.PendingScaleOperation pending = decoded.getPendingOperation();
    assertEquals(42L, pending.getApprovedAtMs());
    assertFalse(pending.hasPlatformOperationId());
    ResourceProtos.ScaleOperation operation = pending.getOperation();
    assertEquals("group", operation.getWorkload().getScaleGroup());
    assertEquals("v1", operation.getWorkload().getWorkloadVersion());
    assertEquals("b", operation.getMemberByRemovedInstanceIdOrThrow("instance-b"));
    assertEquals(2, operation.getSourceSpec().getMember().getMemberIdsCount());
    assertEquals("a", operation.getTargetSpec().getMember().getMemberIds(0));

    PbOrdinalSpec.Builder spec =
        PbOrdinalSpec.newBuilder().setStartOrdinal(3).addReservedOrdinals(4);
    PbScaleState.Builder grow = PbScaleState.newBuilder().setWorkloadUid("nodes");
    PbPendingScaleOperation.Builder approval =
        grow.getPendingOperationBuilder().setPlatformOperationId("platform-id").setApprovedAtMs(7L);
    approval
        .getOperationBuilder()
        .setRequestId("grow")
        .setWorkload(PbScaleWorkload.newBuilder().setWorkloadUid("nodes"))
        .setSourceSpec(PbWorkloadSpec.newBuilder().setOrdinal(spec.setReplicas(1)))
        .setTargetSpec(PbWorkloadSpec.newBuilder().setOrdinal(spec.setReplicas(2)));
    decoded = roundTrip("", grow.build());
    assertFalse(decoded.hasWaitSinceMs());
    assertEquals("platform-id", decoded.getPendingOperation().getPlatformOperationId());
    operation = decoded.getPendingOperation().getOperation();
    assertFalse(operation.getWorkload().hasWorkloadVersion());
    assertEquals(1, operation.getSourceSpec().getOrdinal().getReplicas());
    assertEquals(2, operation.getTargetSpec().getOrdinal().getReplicas());
    assertEquals(3, operation.getTargetSpec().getOrdinal().getStartOrdinal());
    assertEquals(4, operation.getTargetSpec().getOrdinal().getReservedOrdinals(0));
  }

  private static ResourceProtos.ScaleState roundTrip(String group, PbScaleState state)
      throws Exception {
    PbMetaRequest request =
        PbMetaRequest.newBuilder()
            .setMetaRequestType(PbMetaRequestType.CompareAndSetScaleState)
            .setRequestId("request")
            .setCompareAndSetScaleStateRequest(
                PbCompareAndSetScaleStateRequest.newBuilder()
                    .setScaleGroup(group)
                    .setLeaderTerm(7L)
                    .setExpectedRevision(11L)
                    .setState(state))
            .build();
    ResourceProtos.ResourceRequest decoded =
        ResourceProtos.ResourceRequest.parseFrom(request.toByteArray());
    assertEquals(ResourceProtos.Type.CompareAndSetScaleState, decoded.getCmdType());
    ResourceProtos.CompareAndSetScaleStateRequest update =
        decoded.getCompareAndSetScaleStateRequest();
    assertEquals(group, update.getScaleGroup());
    assertEquals(7L, update.getLeaderTerm());
    assertEquals(11L, update.getExpectedRevision());
    assertEquals(request, PbMetaRequest.parseFrom(decoded.toByteArray()));
    return update.getState();
  }

  static PbScaleState pendingState(String group) {
    PbMemberSpec.Builder members = PbMemberSpec.newBuilder().addMemberIds("a");
    PbScaleOperation.Builder operation =
        PbScaleOperation.newBuilder()
            .setRequestId("shrink")
            .setWorkload(
                PbScaleWorkload.newBuilder()
                    .setScaleGroup(group)
                    .setWorkloadUid("nodes")
                    .setWorkloadVersion("v1"))
            .setTargetSpec(PbWorkloadSpec.newBuilder().setMember(members))
            .setSourceSpec(PbWorkloadSpec.newBuilder().setMember(members.addMemberIds("b")))
            .putMemberByRemovedInstanceId("instance-b", "b");
    return PbScaleState.newBuilder()
        .setWorkloadUid("nodes")
        .addConfirmedMembers(
            PbScaleMember.newBuilder().setMemberId("a").setInstanceId("instance-a"))
        .addConfirmedMembers(
            PbScaleMember.newBuilder().setMemberId("b").setInstanceId("instance-b"))
        .setPendingOperation(
            PbPendingScaleOperation.newBuilder().setOperation(operation).setApprovedAtMs(42L))
        .setWaitSinceMs(0L)
        .build();
  }
}
