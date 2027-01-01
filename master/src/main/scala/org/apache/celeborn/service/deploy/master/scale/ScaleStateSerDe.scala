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

import scala.collection.JavaConverters._

import org.apache.celeborn.common.protocol._
import org.apache.celeborn.service.deploy.master.scale.BasePlatformAdapter._

private[master] object ScaleStateSerDe {
  def toPb(pending: PendingScaleOperation, approvedAtMs: Long): PbPendingScaleOperation = {
    require(approvedAtMs >= 0)
    val op = pending.operation
    val workload = PbScaleWorkload.newBuilder()
      .setScaleGroup(op.workload.scaleGroup)
      .setWorkloadUid(op.workload.workloadUid)
    op.workload.workloadVersion.foreach(workload.setWorkloadVersion)
    val operation = PbScaleOperation.newBuilder()
      .setRequestId(op.requestId)
      .setWorkload(workload)
      .setSourceSpec(toPbSpec(op.sourceSpec))
      .setTargetSpec(toPbSpec(op.targetSpec))
    op.memberByRemovedInstanceId.toSeq.sortBy(_._1).foreach { case (instance, member) =>
      operation.putMemberByRemovedInstanceId(instance, member)
    }
    val builder = PbPendingScaleOperation.newBuilder()
      .setOperation(operation)
      .setApprovedAtMs(approvedAtMs)
    pending.platformOperationId.foreach(builder.setPlatformOperationId)
    builder.build()
  }

  def fromPb(pending: PbPendingScaleOperation): PendingScaleOperation = {
    require(pending.getApprovedAtMs >= 0)
    val op = pending.getOperation
    val workload = op.getWorkload
    val operation = ScaleOperation(
      op.getRequestId,
      Workload(
        workload.getScaleGroup,
        workload.getWorkloadUid,
        if (workload.hasWorkloadVersion) Some(workload.getWorkloadVersion) else None),
      fromPbSpec(op.getSourceSpec),
      fromPbSpec(op.getTargetSpec),
      op.getMemberByRemovedInstanceIdMap.asScala.toMap)
    PendingScaleOperation(
      operation,
      if (pending.hasPlatformOperationId) Some(pending.getPlatformOperationId) else None)
  }

  // Only committed entries have a revision. The default instance represents an absent group.
  def validate(scaleGroup: String, state: PbScaleState): Unit = {
    require(scaleGroup.isEmpty || scaleGroup.trim.nonEmpty)
    require(state.getRevision > 0 && state.getWorkloadUid.trim.nonEmpty)
    require(!state.hasWaitSinceMs || state.getWaitSinceMs >= 0)
    val members = state.getConfirmedMembersList.asScala
    require(members.forall(m => m.getMemberId.trim.nonEmpty && m.getInstanceId.trim.nonEmpty))
    require(members.iterator.map(_.getInstanceId).toSet.size == members.size)
    if (state.hasPendingOperation) {
      val workload = fromPb(state.getPendingOperation).operation.workload
      require(workload.scaleGroup == scaleGroup && workload.workloadUid == state.getWorkloadUid)
    }
  }

  // A writer may have encoded the same set of members or reservations in a different order.
  def sameOperation(left: PbPendingScaleOperation, right: PbPendingScaleOperation): Boolean =
    left.getOperation == right.getOperation || fromPb(left).operation == fromPb(right).operation

  private def toPbSpec(spec: WorkloadSpec): PbWorkloadSpec = {
    val builder = PbWorkloadSpec.newBuilder()
    spec match {
      case OrdinalSpec(replicas, reserved, start) =>
        builder.setOrdinal(PbOrdinalSpec.newBuilder()
          .setReplicas(replicas)
          .addAllReservedOrdinals(reserved.toSeq.sorted.map(Int.box).asJava)
          .setStartOrdinal(start))
      case MemberSpec(ids) =>
        builder.setMember(PbMemberSpec.newBuilder().addAllMemberIds(ids.toSeq.sorted.asJava))
    }
    builder.build()
  }

  private def fromPbSpec(spec: PbWorkloadSpec): WorkloadSpec = {
    if (spec.hasOrdinal) {
      val ordinal = spec.getOrdinal
      val reserved = ordinal.getReservedOrdinalsList.asScala.iterator.map(_.intValue()).toSet
      require(reserved.size == ordinal.getReservedOrdinalsCount, "Duplicate reserved ordinal")
      OrdinalSpec(ordinal.getReplicas, reserved, ordinal.getStartOrdinal)
    } else if (spec.hasMember) {
      val ids = spec.getMember.getMemberIdsList.asScala.toSet
      require(ids.size == spec.getMember.getMemberIdsCount, "Duplicate member ID")
      MemberSpec(ids)
    } else {
      throw new IllegalArgumentException("Missing or unsupported workload specification")
    }
  }
}
