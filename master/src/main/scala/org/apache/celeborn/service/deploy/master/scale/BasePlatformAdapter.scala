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

import scala.util.Try

import org.apache.celeborn.service.deploy.master.scale.BasePlatformAdapter._

abstract class BasePlatformAdapter {
  final def getClusterInfo(
      pending: Option[PendingScaleOperation]): Either[String, ClusterInfo] = {
    readClusterInfo(pending) match {
      case Left(reason) => Left(reason)
      case Right(cluster) =>
        val status = pending.map(p => statusFor(cluster, p))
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
      case Right(instances) if instances.exists(i => !cluster.spec.containsMember(i.memberId)) =>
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

  protected def readClusterInfo(pending: Option[PendingScaleOperation]): Either[String, ClusterInfo]

  protected def previewScale(
      cluster: ClusterInfo,
      request: ScaleRequest): Either[String, ScaleOperation]

  private def statusFor(cluster: ClusterInfo, pending: PendingScaleOperation): OperationStatus = {
    val operation = pending.operation
    cluster.operationStatus.filter { result =>
      result.operation == operation &&
      pending.platformOperationId.forall(result.platformOperationId.contains) &&
      result.additionsByMemberId.keys.forall(operation.addsMember) &&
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
    val affected = instances.iterator
      .filterNot(i => plan.targetSpec.containsMember(i.memberId))
      .map(i => i.instanceId -> i.memberId)
      .toMap
    if (cluster.workload != plan.workload) {
      Left("The plan does not match the workload")
    } else if (plan.targetSpec.workerCount != request.targetSpecWorkerCnt) {
      Left("The plan does not match the requested worker count")
    } else if (plan.sourceSpec != cluster.spec) {
      Left("The plan does not match the original workload specification")
    } else if (request.protectedMemberIds.exists(id =>
        plan.sourceSpec.containsMember(id) != plan.targetSpec.containsMember(id))) {
      Left("The plan changes a protected member")
    } else if (plan.removeInstanceIds.exists(request.protectedInstanceIds)) {
      Left("The plan removes a protected instance")
    } else if (affected != plan.memberByRemovedInstanceId) {
      Left("The plan must identify every instance of each removed member")
    } else {
      plan.validationError.toLeft(plan)
    }
  }
}

object BasePlatformAdapter {
  final case class Workload(
      scaleGroup: String,
      workloadUid: String,
      workloadVersion: Option[String] = None) {
    require(scaleGroup.isEmpty || scaleGroup.trim.nonEmpty)
    require(workloadUid.trim.nonEmpty)
    require(workloadVersion.forall(_.trim.nonEmpty))
  }

  final case class Instance(
      memberId: String,
      instanceId: String,
      ready: Boolean,
      deleting: Boolean) {
    require(memberId.trim.nonEmpty && instanceId.trim.nonEmpty)
  }

  sealed trait WorkloadSpec {
    def memberIds: Set[String]
    def workerCount: Int

    private[BasePlatformAdapter] def containsMember(id: String): Boolean = memberIds(id)

    private[BasePlatformAdapter] def membersExcept(other: WorkloadSpec): Iterator[String] =
      memberIds.iterator.filterNot(other.containsMember)
  }

  final case class OrdinalSpec(
      replicas: Int,
      reservedOrdinals: Set[Int] = Set.empty,
      startOrdinal: Int = 0) extends WorkloadSpec {
    require(replicas >= 0 && startOrdinal >= 0 && reservedOrdinals.forall(_ >= 0))

    // Each reservation inside the growing range pushes its end out by one. Keep the
    // exclusive end in Long so that Int.MaxValue itself is a valid member.
    private val endExclusive: Long =
      reservedOrdinals.toSeq.sorted.foldLeft(startOrdinal.toLong + replicas) { (end, ordinal) =>
        if (ordinal >= startOrdinal && ordinal < end) end + 1 else end
      }
    require(endExclusive <= Int.MaxValue.toLong + 1, "Worker ordinal exceeds Int.MaxValue")

    override def workerCount: Int = replicas

    override lazy val memberIds: Set[String] = ordinalsFrom(startOrdinal).map(_.toString).toSet

    private def ordinalsFrom(start: Long): Iterator[Int] =
      Iterator.iterate(start)(_ + 1)
        .takeWhile(_ < endExclusive)
        .map(_.toInt)
        .filterNot(reservedOrdinals)

    private[BasePlatformAdapter] def containsOrdinal(ordinal: Int): Boolean =
      ordinal >= startOrdinal && ordinal < endExclusive && !reservedOrdinals(ordinal)

    override private[BasePlatformAdapter] def containsMember(id: String): Boolean =
      Try(id.toInt).toOption.exists(ordinal => ordinal.toString == id && containsOrdinal(ordinal))

    override private[BasePlatformAdapter] def membersExcept(other: WorkloadSpec): Iterator[String] =
      other match {
        case that: OrdinalSpec if startOrdinal == that.startOrdinal =>
          // Only holes in the shared range and ordinals beyond the other end can differ.
          val holes = that.reservedOrdinals.iterator.filter(o =>
            o < that.endExclusive && containsOrdinal(o))
          (holes ++ ordinalsFrom(that.endExclusive)).map(_.toString)
        case _ => super.membersExcept(other)
      }
  }

  final case class MemberSpec(memberIds: Set[String]) extends WorkloadSpec {
    require(memberIds.forall(_.trim.nonEmpty))

    override def workerCount: Int = memberIds.size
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
      sourceSpec: WorkloadSpec,
      targetSpec: WorkloadSpec,
      memberByRemovedInstanceId: Map[String, String]) {
    require(requestId.trim.nonEmpty)
    require(removeInstanceIds.forall(_.trim.nonEmpty))
    require(memberByRemovedInstanceId.values.forall(_.trim.nonEmpty))

    def removeInstanceIds: Set[String] = memberByRemovedInstanceId.keySet

    def addedMemberIds: Set[String] = targetSpec.membersExcept(sourceSpec).toSet
    def removedMemberIds: Set[String] = sourceSpec.membersExcept(targetSpec).toSet

    private[BasePlatformAdapter] def addsMember(id: String): Boolean =
      targetSpec.containsMember(id) && !sourceSpec.containsMember(id)

    private def removesMember(id: String): Boolean =
      sourceSpec.containsMember(id) && !targetSpec.containsMember(id)

    // Storage can validate the operation without a live inventory or enumerating replicas.
    private[scale] def validationError: Option[String] = {
      val delta = targetSpec.workerCount - sourceSpec.workerCount
      val (smaller, larger) = if (delta > 0) (sourceSpec, targetSpec) else (targetSpec, sourceSpec)
      val preservesLayout = (sourceSpec, targetSpec) match {
        case (source: OrdinalSpec, target: OrdinalSpec) =>
          source.startOrdinal == target.startOrdinal &&
            source.reservedOrdinals.forall(o =>
              target.reservedOrdinals(o) || target.containsOrdinal(o))
        case (_: MemberSpec, _: MemberSpec) => true
        case _ => false
      }
      val covered = memberByRemovedInstanceId.values.toSet
      if (delta == 0) {
        Some("A scale operation must change the worker count")
      } else if (!preservesLayout) {
        Some("Scaling must preserve the layout, start ordinal and inactive reservations")
      } else if (smaller.membersExcept(larger).nonEmpty) {
        Some("A scale operation cannot replace members")
      } else if (covered.size != math.max(0, -delta) || !covered.forall(removesMember)) {
        Some("The instance mapping must cover exactly the removed members")
      } else {
        None
      }
    }
  }

  final case class PendingScaleOperation(
      operation: ScaleOperation,
      platformOperationId: Option[String] = None) {
    operation.validationError.foreach(reason => throw new IllegalArgumentException(reason))
    require(platformOperationId.forall(_.trim.nonEmpty))
  }

  sealed trait ScaleResult
  final case class Accepted(platformOperationId: Option[String] = None) extends ScaleResult {
    require(platformOperationId.forall(_.trim.nonEmpty))
  }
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
      removalsByInstanceId: Map[String, Outcome],
      platformOperationId: Option[String] = None) {
    require(platformOperationId.forall(_.trim.nonEmpty))
  }
}
