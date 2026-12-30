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

import com.google.protobuf.ByteString

import org.apache.celeborn.service.deploy.master.scale.BasePlatformAdapter._

abstract class BasePlatformAdapter {
  final def getClusterInfo(
      pending: Option[ScaleOperation]): Either[String, ClusterInfo] = {
    readClusterInfo(pending) match {
      case Left(reason) => Left(reason)
      case Right(cluster) =>
        val status = pending.map(operation => statusFor(cluster, operation))
        Right(cluster.copy(operationStatus = status))
    }
  }

  final def planScale(
      cluster: ClusterInfo,
      request: ScaleRequest): Either[String, ScaleOperation] = {
    val target = request.targetSpecWorkerCnt
    cluster.instances match {
      case Left(reason) => Left(reason)
      case Right(_) if !cluster.writable =>
        Left("The workload is read-only")
      case Right(instances) if instances.exists(i => !cluster.spec.memberIds(i.memberId)) =>
        Left("Worker inventory is inconsistent with the workload")
      case Right(_) if target < 0 || target == cluster.spec.workerCount =>
        Left("Expected a change to a non-negative worker count")
      case Right(instances) =>
        previewScale(cluster, request) match {
          case Right(plan) => validatePlan(cluster, instances, request, plan)
          case failure => failure
        }
    }
  }

  def submitScale(operation: ScaleOperation): ScaleResult

  def cancelUnconfirmedScaleOperation(operation: ScaleOperation): Boolean = false

  protected def readClusterInfo(pending: Option[ScaleOperation]): Either[String, ClusterInfo]

  protected def previewScale(
      cluster: ClusterInfo,
      request: ScaleRequest): Either[String, ScaleOperation]

  private def statusFor(cluster: ClusterInfo, operation: ScaleOperation): OperationStatus = {
    cluster.operationStatus.filter { result =>
      result.operation == operation &&
      result.additionsByMemberId.keySet.subsetOf(operation.addedMemberIds) &&
      result.removalsByInstanceId.keySet.subsetOf(operation.removeInstanceIds) &&
      cluster.workload.scaleGroup == operation.workload.scaleGroup &&
      cluster.workload.workloadUid == operation.workload.workloadUid
    }.getOrElse {
      OperationStatus(
        operation,
        Unknown("No matching result for the original operation"),
        Map.empty,
        Map.empty)
    }
  }

  private def validatePlan(
      cluster: ClusterInfo,
      instances: Vector[Instance],
      request: ScaleRequest,
      plan: ScaleOperation): Either[String, ScaleOperation] = {
    val removed = plan.removedMemberIds
    val added = plan.addedMemberIds
    val affected = instances.iterator
      .filter(i => removed(i.memberId))
      .map(i => i.instanceId -> i.memberId)
      .toMap
    if (cluster.workload != plan.workload) {
      Left("The plan does not match the workload")
    } else if (plan.targetSpec.workerCount != request.targetSpecWorkerCnt) {
      Left("The plan does not match the requested worker count")
    } else if (plan.sourceMemberIds != cluster.spec.memberIds) {
      Left("The plan does not match the original member set")
    } else if (added.nonEmpty && removed.nonEmpty) {
      Left("A scale operation cannot replace members")
    } else if (removed.exists(request.protectedMemberIds) ||
      added.exists(request.protectedMemberIds)) {
      Left("The plan changes a protected member")
    } else if (plan.removeInstanceIds.exists(request.protectedInstanceIds)) {
      Left("The plan removes a protected instance")
    } else if (affected != plan.memberByRemovedInstanceId) {
      Left("The plan must identify every instance of each removed member")
    } else if (plan.guaranteedEmptyMemberIds != (removed -- affected.values)) {
      Left("Every unoccupied member being removed must stay empty until completion")
    } else {
      Right(plan)
    }
  }
}

object BasePlatformAdapter {
  final case class Workload(scaleGroup: String, workloadUid: String, workloadVersion: String) {
    require(workloadUid.trim.nonEmpty && workloadVersion.trim.nonEmpty)
  }

  final case class Instance(
      memberId: String,
      instanceId: String,
      ready: Boolean,
      deleting: Boolean) {
    require(memberId.trim.nonEmpty && instanceId.trim.nonEmpty)
  }

  final case class WorkloadSpec(memberIds: Set[String], desiredState: ByteString) {
    require(memberIds.forall(_.trim.nonEmpty) && !desiredState.isEmpty)

    def workerCount: Int = memberIds.size
  }

  final case class ClusterInfo(
      workload: Workload,
      spec: WorkloadSpec,
      instances: Either[String, Vector[Instance]],
      writable: Boolean,
      operationStatus: Option[OperationStatus] = None) {
    instances match {
      case Left(reason) => require(reason.trim.nonEmpty)
      case Right(items) => require(items.map(_.instanceId).distinct.size == items.size)
    }
  }

  final case class ScaleRequest(
      targetSpecWorkerCnt: Int,
      preferredRemovals: Vector[String],
      protectedInstanceIds: Set[String],
      protectedMemberIds: Set[String]) {
    require(preferredRemovals.forall(_.trim.nonEmpty))
    require(protectedInstanceIds.forall(_.trim.nonEmpty))
    require(protectedMemberIds.forall(_.trim.nonEmpty))
  }

  final case class ScaleOperation(
      requestId: String,
      workload: Workload,
      sourceMemberIds: Set[String],
      targetSpec: WorkloadSpec,
      memberByRemovedInstanceId: Map[String, String],
      platformRequest: ByteString,
      guaranteedEmptyMemberIds: Set[String] = Set.empty) {
    require(requestId.trim.nonEmpty && !platformRequest.isEmpty)
    require(sourceMemberIds.forall(_.trim.nonEmpty))
    require(removeInstanceIds.forall(_.trim.nonEmpty))
    require(memberByRemovedInstanceId.values.forall(_.trim.nonEmpty))
    require(guaranteedEmptyMemberIds.forall(_.trim.nonEmpty))

    def removeInstanceIds: Set[String] = memberByRemovedInstanceId.keySet

    def addedMemberIds: Set[String] = targetSpec.memberIds -- sourceMemberIds
    def removedMemberIds: Set[String] = sourceMemberIds -- targetSpec.memberIds
  }

  sealed trait ScaleResult
  case object Accepted extends ScaleResult
  final case class Rejected(reason: String) extends ScaleResult {
    require(reason.trim.nonEmpty)
  }
  final case class Unknown(reason: String) extends ScaleResult with Outcome {
    require(reason.trim.nonEmpty)
  }

  sealed trait Outcome
  case object Pending extends Outcome
  case object Succeeded extends Outcome
  case object Failed extends Outcome

  final case class OperationStatus(
      operation: ScaleOperation,
      outcome: Outcome,
      additionsByMemberId: Map[String, Outcome],
      removalsByInstanceId: Map[String, Outcome])
}
