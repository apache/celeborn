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

package org.apache.celeborn.service.deploy.master.scale

import org.scalatest.funsuite.AnyFunSuite

import org.apache.celeborn.common.protocol._
import org.apache.celeborn.service.deploy.master.scale.BasePlatformAdapter._
import org.apache.celeborn.service.deploy.master.scale.ScaleStateSerDe._

class ScaleStateSerDeSuite extends AnyFunSuite {
  private val workload = Workload("", "workers", Some("17"))
  private val grow = ScaleOperation(
    "request-1",
    workload,
    OrdinalSpec(2, Set(10, 5, 4), 3),
    OrdinalSpec(3, Set(10, 5), 3),
    Map.empty)
  private val shrink = ScaleOperation(
    "request-2",
    Workload("zone-a", "nodes"),
    MemberSpec(Set("node-b", "node-a")),
    MemberSpec(Set("node-a")),
    Map("pod-2" -> "node-b", "pod-1" -> "node-b"))

  test("an ordinal operation preserves the start, unused reservations and both identifiers") {
    val pending = PendingScaleOperation(grow, Some("workflow-1"))
    val wire = PbPendingScaleOperation.parseFrom(toPb(pending, 42L).toByteArray)
    assert(wire.getApprovedAtMs == 42L)
    assert(wire.getOperation.getWorkload.hasWorkloadVersion)
    assert(wire.getOperation.getSourceSpec.getOrdinal.getReservedOrdinals(0) == 4)
    assert(wire.getOperation.getTargetSpec.getOrdinal.getReservedOrdinals(1) == 10)
    assert(fromPb(wire) == pending)
    assert(fromPb(wire).operation.addedMemberIds == Set("4"))
  }

  test("explicit member IDs preserve multiple removed instances and absent identifiers") {
    val pending = PendingScaleOperation(shrink)
    val wire = PbPendingScaleOperation.parseFrom(toPb(pending, 0L).toByteArray)
    assert(!wire.hasPlatformOperationId)
    assert(!wire.getOperation.getWorkload.hasWorkloadVersion)
    assert(wire.getOperation.getSourceSpec.getMember.getMemberIds(0) == "node-a")
    assert(fromPb(wire) == pending)
    val reordered = shrink.copy(
      sourceSpec = MemberSpec(Set("node-a", "node-b")),
      memberByRemovedInstanceId = shrink.memberByRemovedInstanceId.toSeq.reverse.toMap)
    assert(toPb(PendingScaleOperation(reordered), 0L) == wire)
  }

  test("validation does not expand a compact ordinal range into individual members") {
    val op = grow.copy(sourceSpec = OrdinalSpec(0), targetSpec = OrdinalSpec(Int.MaxValue))
    val pending = PendingScaleOperation(op)
    assert(fromPb(toPb(pending, 1L)) == pending)
  }

  test("reject missing or malformed layouts and changes to unrelated members") {
    val wire = toPb(PendingScaleOperation(grow), 42L)
    def checkInvalid(op: PbScaleOperation.Builder): Unit = {
      intercept[IllegalArgumentException] {
        fromPb(wire.toBuilder.setOperation(op).build())
      }
    }

    checkInvalid(wire.getOperation.toBuilder.clearSourceSpec())
    checkInvalid(wire.getOperation.toBuilder.clearWorkload())
    checkInvalid(wire.getOperation.toBuilder.setTargetSpec(
      PbWorkloadSpec.newBuilder().setOrdinal(PbOrdinalSpec.newBuilder().setReplicas(-1))))
    val duplicate = wire.getOperation.toBuilder
    duplicate.getSourceSpecBuilder.getOrdinalBuilder.addReservedOrdinals(4)
    checkInvalid(duplicate)
    val nodes = toPb(PendingScaleOperation(shrink), 1L).getOperation.toBuilder
    checkInvalid(nodes.clone().clearMemberByRemovedInstanceId())
    nodes.getSourceSpecBuilder.getMemberBuilder.addMemberIds("node-a")
    checkInvalid(nodes)
    checkInvalid(wire.getOperation.toBuilder.setTargetSpec(nodes.getTargetSpec))
    intercept[IllegalArgumentException] {
      toPb(PendingScaleOperation(grow.copy(targetSpec = grow.sourceSpec)), 42L)
    }
  }

  test("validate the group, workload identity, timestamps and confirmed instance identities") {
    val member = PbScaleMember.newBuilder().setMemberId("node-b").setInstanceId("pod-1")
    val state = PbScaleState.newBuilder()
      .setRevision(1L)
      .setWorkloadUid("nodes")
      .setPendingOperation(toPb(PendingScaleOperation(shrink), 42L))
      .addConfirmedMembers(member)
      .addConfirmedMembers(member.setInstanceId("pod-2"))
      .setWaitSinceMs(0L)
      .build()
    validate("zone-a", state)
    intercept[IllegalArgumentException](validate("", state))
    Seq(
      state.toBuilder.setRevision(0L),
      state.toBuilder.setWorkloadUid("replacement"),
      state.toBuilder.setWaitSinceMs(-1L),
      state.toBuilder.addConfirmedMembers(member.setMemberId("another-node")),
      state.toBuilder.addConfirmedMembers(member.setInstanceId(" ")),
      state.toBuilder.setPendingOperation(state.getPendingOperation.toBuilder.setApprovedAtMs(-1L)),
      state.toBuilder.setPendingOperation(
        state.getPendingOperation.toBuilder.setPlatformOperationId(""))).foreach { invalid =>
      intercept[IllegalArgumentException](validate("zone-a", invalid.build()))
    }
  }
}
