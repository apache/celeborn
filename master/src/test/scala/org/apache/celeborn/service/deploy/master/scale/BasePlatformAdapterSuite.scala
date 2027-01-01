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

import org.scalatest.EitherValues._
import org.scalatest.funsuite.AnyFunSuite

import org.apache.celeborn.service.deploy.master.scale.BasePlatformAdapter._

class BasePlatformAdapterSuite extends AnyFunSuite {
  private val workload = Workload("", "stateful-set", Some("17"))
  private val source = OrdinalSpec(3, Set(1, 3))
  private val pods = Vector(
    Instance("0", "pod-0", ready = true, deleting = false),
    Instance("2", "pod-2", ready = true, deleting = false))
  private val cluster = ClusterInfo(
    workload,
    source,
    Right(pods),
    writable = true)
  private val expansion = ScaleOperation(
    "request-1",
    workload,
    source,
    OrdinalSpec(4, Set(1)),
    Map.empty)
  private val pendingExpansion = PendingScaleOperation(expansion)

  private class TestAdapter(
      snapshot: Either[String, ClusterInfo],
      preview: Either[String, ScaleOperation] = Right(expansion)) extends BasePlatformAdapter {
    var reads = Vector.empty[Option[PendingScaleOperation]]
    var previews = Vector.empty[(ClusterInfo, ScaleRequest)]

    override protected def readClusterInfo(
        pending: Option[PendingScaleOperation]): Either[String, ClusterInfo] = {
      reads :+= pending
      snapshot
    }

    override protected def previewScale(
        cluster: ClusterInfo,
        request: ScaleRequest): Either[String, ScaleOperation] = {
      previews :+= (cluster -> request)
      preview
    }

    override def submitScale(operation: ScaleOperation): ScaleResult =
      fail("Unexpected platform write")
  }

  private def plan(
      operation: ScaleOperation,
      target: Int,
      snapshot: ClusterInfo = cluster,
      protectedInstances: Set[String] = Set.empty,
      protectedMembers: Set[String] = Set.empty): Either[String, ScaleOperation] =
    new TestAdapter(Right(snapshot), Right(operation)).planScale(
      snapshot,
      ScaleRequest(target, Vector.empty, protectedInstances, protectedMembers))

  test("ordinals skip reservations from the start and retain the reserved tail") {
    val spec = OrdinalSpec(3, Set(5, 6, 8, 12), startOrdinal = 5)
    assert(spec.workerCount == 3)
    assert(spec.memberIds == Set("7", "9", "10"))
    assert(spec.copy(replicas = 0).memberIds.isEmpty)
    assert(spec.copy(replicas = 5).memberIds == Set("7", "9", "10", "11", "13"))
    val stale = source.copy(reservedOrdinals = source.reservedOrdinals + 12)
    assert(stale.memberIds == source.memberIds)
    assert(stale != source)
    val stalePlan = expansion.copy(sourceSpec = stale, targetSpec = OrdinalSpec(4, Set(1, 12)))
    assert(stalePlan.validationError.isEmpty)
    assert(plan(stalePlan, 4).isLeft)
    val noOp = expansion.copy(targetSpec = stale)
    assert(noOp.validationError.nonEmpty)
    assert(plan(noOp, 3).isLeft)
  }

  test("only reservations activated by the target may be dropped") {
    val reserved = OrdinalSpec(3, Set(1, 3, 12))
    val snapshot = cluster.copy(spec = reserved)
    val dropped = expansion.copy(sourceSpec = reserved)
    assert(dropped.validationError.nonEmpty)
    assert(plan(dropped, 4, snapshot, protectedMembers = Set("12")).isLeft)
    val activated = dropped.copy(targetSpec = OrdinalSpec(4, Set(1, 12)))
    assert(activated.addedMemberIds == Set("3"))
    assert(plan(activated, 4, snapshot, protectedMembers = Set("12")) == Right(activated))
    assert(plan(activated, 4, snapshot, protectedMembers = Set("3")).isLeft)
  }

  test("ordinal ranges include Int.MaxValue and reject negative or overflowing inputs") {
    val max = Int.MaxValue
    val spec = OrdinalSpec(2, Set(max - 1), startOrdinal = max - 2)
    assert(spec.memberIds == Set((max - 2).toString, max.toString))
    intercept[IllegalArgumentException](OrdinalSpec(-1))
    intercept[IllegalArgumentException](OrdinalSpec(1, Set(-1)))
    intercept[IllegalArgumentException](OrdinalSpec(1, startOrdinal = -1))
    intercept[IllegalArgumentException](spec.copy(replicas = 3))
    intercept[IllegalArgumentException](OrdinalSpec(1, Set(max), startOrdinal = max))
    intercept[IllegalArgumentException](OrdinalSpec(max, Set(0, 1)))
  }

  test("validation, admission and small differences do not expand large ordinal ranges") {
    val large = OrdinalSpec(Int.MaxValue, Set(1))
    val smaller = large.copy(replicas = Int.MaxValue - 1)
    val grow = expansion.copy(sourceSpec = smaller, targetSpec = large)
    assert(grow.validationError.isEmpty)
    assert(plan(grow, Int.MaxValue, cluster.copy(spec = smaller)) == Right(grow))
    val last = Int.MaxValue.toString
    assert(grow.addedMemberIds == Set(last))
    assert(grow.removedMemberIds.isEmpty)
    val shrink = expansion.copy(
      sourceSpec = large,
      targetSpec = smaller,
      memberByRemovedInstanceId = Map("last" -> last))
    assert(shrink.validationError.isEmpty)
    assert(shrink.addedMemberIds.isEmpty)
    assert(shrink.removedMemberIds == Set(last))
    assert(shrink.copy(memberByRemovedInstanceId = Map("last" -> "0")).validationError.nonEmpty)
    val hole = smaller.copy(reservedOrdinals = Set(1, 2))
    val fill = grow.copy(sourceSpec = hole)
    assert(fill.validationError.isEmpty)
    assert(fill.addedMemberIds == Set("2"))
    assert(fill.removedMemberIds.isEmpty)
    val reserve = shrink.copy(targetSpec = hole, memberByRemovedInstanceId = Map("pod-2" -> "2"))
    assert(reserve.validationError.isEmpty)
    assert(reserve.removedMemberIds == Set("2"))
    val mixed = grow.copy(targetSpec = OrdinalSpec(Int.MaxValue, Set(2)))
    assert(mixed.validationError.nonEmpty)
    assert(mixed.addedMemberIds == Set("1", last))
    assert(mixed.removedMemberIds == Set("2"))
  }

  test("invalid operations cannot enter pending reconciliation") {
    val invalid = expansion.copy(targetSpec = source.copy(replicas = 2))
    assert(invalid.validationError.nonEmpty)
    assert(plan(invalid, 2).isLeft)
    intercept[IllegalArgumentException](PendingScaleOperation(invalid))
    intercept[IllegalArgumentException](PendingScaleOperation(invalid, Some("workflow-1")))
  }

  test("an unversioned workload can scale to zero with complete instance coverage") {
    val unversioned = Workload("group", "uid")
    val spec = OrdinalSpec(2, Set(1))
    val snapshot = cluster.copy(workload = unversioned, spec = spec)
    val removal = ScaleOperation(
      "request-2",
      unversioned,
      spec,
      spec.copy(replicas = 0),
      Map("pod-0" -> "0", "pod-2" -> "2"))
    assert(plan(removal, 0, snapshot) == Right(removal))
    val dropped = removal.copy(targetSpec = OrdinalSpec(0))
    assert(dropped.validationError.nonEmpty)
    assert(plan(dropped, 0, snapshot).isLeft)
    val versioned = removal.copy(workload = unversioned.copy(workloadVersion = Some("1")))
    assert(plan(versioned, 0, snapshot).isLeft)
  }

  test("a failed workload read cannot supply a snapshot or an operation result") {
    val failure = Left("Workload unavailable")
    val adapter = new TestAdapter(failure)
    assert(adapter.getClusterInfo(Some(pendingExpansion)) == failure)
  }

  test("an incomplete inventory preserves the receipt but cannot be used as an empty list") {
    val status = OperationStatus(expansion, Pending, Map.empty, Map.empty)
    val partial = cluster.copy(
      instances = Left("Pod list truncated"),
      operationStatus = Some(status))
    val adapter = new TestAdapter(Right(partial))
    val observed = adapter.getClusterInfo(Some(pendingExpansion)).value
    assert(observed == partial)
    val request = ScaleRequest(4, Vector.empty, Set.empty, Set.empty)
    assert(adapter.planScale(observed, request) == Left("Pod list truncated"))
    assert(adapter.previews.isEmpty)
    assert(
      adapter.planScale(cluster.copy(instances = Right(Vector.empty)), request) == Right(expansion))
  }

  test("pass the optional platform operation ID through reads across workload version changes") {
    val accepted = Accepted(Some("workflow-1"))
    val tracked = PendingScaleOperation(expansion, accepted.platformOperationId)
    val status = OperationStatus(
      expansion,
      Succeeded,
      Map("3" -> Pending),
      Map.empty,
      accepted.platformOperationId)
    val current = cluster.copy(
      workload = workload.copy(workloadVersion = Some("18")),
      spec = expansion.targetSpec)
    val observed = current.copy(operationStatus = Some(status))
    val adapter = new TestAdapter(Right(observed))
    assert(adapter.getClusterInfo(None) == Right(current))
    assert(Accepted().platformOperationId.isEmpty)
    assert(adapter.getClusterInfo(Some(pendingExpansion)) == Right(observed))
    assert(adapter.getClusterInfo(Some(tracked)) == Right(observed))
    assert(adapter.reads == Vector(None, Some(pendingExpansion), Some(tracked)))
  }

  test("a tracked operation requires the matching workflow ID even for the same operation") {
    val tracked = pendingExpansion.copy(platformOperationId = Some("workflow-1"))
    Seq(None, Some("workflow-2")).foreach { id =>
      val receipt = OperationStatus(expansion, Succeeded, Map("3" -> Succeeded), Map.empty, id)
      val observed = cluster.copy(operationStatus = Some(receipt))
      val adapter = new TestAdapter(Right(observed))
      val result = adapter.getClusterInfo(Some(tracked)).value.operationStatus.get
      assert(result.operation == expansion)
      assert(result.outcome.isInstanceOf[Unknown])
      assert(result.additionsByMemberId.isEmpty && result.removalsByInstanceId.isEmpty)
      assert(adapter.getClusterInfo(Some(pendingExpansion)) == Right(observed))
    }
  }

  test("a read-only workload still reports the pending operation but blocks new plans") {
    val status = OperationStatus(expansion, Pending, Map.empty, Map.empty)
    val readOnly = cluster.copy(writable = false, operationStatus = Some(status))
    val adapter = new TestAdapter(Right(readOnly))
    assert(adapter.getClusterInfo(Some(pendingExpansion)) == Right(readOnly))
    val request = ScaleRequest(4, Vector.empty, Set.empty, Set.empty)
    assert(adapter.planScale(readOnly, request).isLeft)
    assert(adapter.previews.isEmpty)
  }

  test("missing, mismatched and unrelated item results are unknown") {
    val tracked = pendingExpansion.copy(platformOperationId = Some("workflow-1"))
    val status = OperationStatus(
      expansion,
      Succeeded,
      Map("3" -> Pending),
      Map.empty,
      tracked.platformOperationId)
    def observed(result: OperationStatus): ClusterInfo =
      cluster.copy(operationStatus = Some(result))

    Seq(
      cluster,
      observed(status.copy(operation = expansion.copy(requestId = "other"))),
      observed(status.copy(operation = expansion.copy(sourceSpec = OrdinalSpec(3, Set(1, 3, 8))))),
      observed(status.copy(operation = expansion.copy(targetSpec = OrdinalSpec(4, Set(1, 8))))),
      observed(status.copy(additionsByMemberId = Map("4" -> Succeeded))),
      observed(status.copy(additionsByMemberId = Map(" " -> Pending))),
      observed(status.copy(removalsByInstanceId = Map("" -> Failed))),
      observed(status.copy(removalsByInstanceId = Map("pod-2" -> Failed))),
      observed(status).copy(workload = workload.copy(workloadUid = "other")),
      observed(status).copy(workload = workload.copy(scaleGroup = "other"))).foreach { snapshot =>
      val adapter = new TestAdapter(Right(snapshot))
      val result = adapter.getClusterInfo(Some(tracked)).value.operationStatus.get
      assert(result.operation == expansion)
      assert(result.outcome.isInstanceOf[Unknown])
      assert(result.additionsByMemberId.isEmpty && result.removalsByInstanceId.isEmpty)
    }
  }

  test("cancellation is unsupported unless the platform can prevent the original write") {
    val adapter = new TestAdapter(Right(cluster))
    assert(!adapter.cancelUnconfirmedScaleOperation(expansion))
    assert(adapter.reads.isEmpty && adapter.previews.isEmpty)
  }

  test("pass the full request to the planner and preserve its refusal without writing") {
    val refusal = Left("Platform cannot limit removal to these instances")
    val full = cluster.copy(instances =
      Right(pods :+ Instance("4", "pod-4", ready = true, deleting = false)))
    val adapter = new TestAdapter(Right(full), refusal)
    val request = ScaleRequest(1, Vector("pod-2", "pod-0"), Set("pod-4"), Set("1"))
    assert(adapter.planScale(full, request) == refusal)
    assert(adapter.previews == Vector(full -> request))
    assert(adapter.reads.isEmpty)
  }

  test("invalid targets and inconsistent inventories never reach the planner") {
    val unexpected = Instance("1", "other", ready = false, deleting = true)
    val adapter = new TestAdapter(Right(cluster))
    val request = ScaleRequest(4, Vector.empty, Set.empty, Set.empty)
    Seq(
      cluster -> -1,
      cluster -> 3,
      cluster.copy(instances = Right(pods :+ unexpected)) -> 4,
      cluster.copy(instances = Right(pods :+ unexpected.copy(memberId = "02"))) -> 4,
      cluster.copy(instances = Right(pods :+ unexpected.copy(memberId = "node"))) -> 4).foreach {
      case (snapshot, target) =>
        assert(adapter.planScale(snapshot, request.copy(targetSpecWorkerCnt = target)).isLeft)
    }
    assert(adapter.previews.isEmpty)
  }

  test("the original desired members distinguish pending instances from new additions") {
    val other = expansion.copy(sourceSpec = OrdinalSpec(3, Set(1)))
    assert(cluster.spec.workerCount == 3)
    assert(cluster.instances.value.size == 2)
    assert(expansion.addedMemberIds == Set("3"))
    assert(expansion.removedMemberIds.isEmpty)
    assert(other.addedMemberIds == Set("4"))
    assert(plan(expansion, 4, protectedMembers = Set("1")) == Right(expansion))
    assert(plan(other, 4).isLeft)
  }

  test("a scale operation cannot switch layouts or shift the ordinal start") {
    val explicit = expansion.copy(targetSpec = MemberSpec(expansion.targetSpec.memberIds))
    assert(explicit.validationError.nonEmpty)
    assert(plan(explicit, 4).isLeft)
    val shifted = expansion.copy(
      sourceSpec = OrdinalSpec(2, startOrdinal = 2),
      targetSpec = OrdinalSpec(4))
    val snapshot = cluster.copy(spec = shifted.sourceSpec, instances = Right(Vector.empty))
    assert(shifted.validationError.nonEmpty)
    assert(plan(shifted, 4, snapshot).isLeft)
  }

  test("a larger target must not hide a removal by reserving a member or shortening the range") {
    val replacement = expansion.copy(
      targetSpec = OrdinalSpec(4, Set(2)),
      memberByRemovedInstanceId = Map("pod-2" -> "2"))
    assert(plan(replacement, 4).isLeft)
    val shorter = expansion.copy(targetSpec = OrdinalSpec(4))
    assert(shorter.validationError.nonEmpty)
    assert(plan(shorter, 4).isLeft)
  }

  test("storage rejects replacement and unexpected removal mappings in either direction") {
    val replaceOnShrink = expansion.copy(
      targetSpec = OrdinalSpec(2, Set(0, 1)),
      memberByRemovedInstanceId = Map("pod-0" -> "0"))
    assert(replaceOnShrink.validationError.nonEmpty)
    assert(plan(replaceOnShrink, 2).isLeft)
    val members = MemberSpec(Set("a", "b", "c"))
    val grow = expansion.copy(
      sourceSpec = members,
      targetSpec = MemberSpec(members.memberIds + "d"))
    assert(grow.validationError.isEmpty)
    assert(grow.copy(memberByRemovedInstanceId = Map("p" -> "a")).validationError.nonEmpty)
    val shrink = grow.copy(
      targetSpec = MemberSpec(Set("a", "c")),
      memberByRemovedInstanceId = Map("p" -> "b"))
    assert(shrink.validationError.isEmpty)
    assert(shrink.copy(targetSpec = MemberSpec(Set("a", "d"))).validationError.nonEmpty)
    assert(shrink.copy(memberByRemovedInstanceId = Map("p" -> "c")).validationError.nonEmpty)
  }

  test("reject a plan for a different workload or target") {
    Seq(
      expansion.copy(workload = workload.copy(scaleGroup = "other")),
      expansion.copy(workload = workload.copy(workloadUid = "replacement")),
      expansion.copy(workload = workload.copy(workloadVersion = Some("18"))),
      expansion.copy(workload = workload.copy(workloadVersion = None)),
      expansion.copy(targetSpec = cluster.spec),
      expansion.copy(memberByRemovedInstanceId = Map("pod-0" -> "0"))).foreach { operation =>
      assert(plan(operation, 4).isLeft)
    }
    assert(plan(expansion, 4, protectedMembers = Set("3")).isLeft)
  }

  test("reject duplicate instances and blank identifiers") {
    intercept[IllegalArgumentException](Workload(" ", "uid"))
    intercept[IllegalArgumentException](Workload("", " "))
    intercept[IllegalArgumentException](workload.copy(workloadVersion = Some("")))
    intercept[IllegalArgumentException](MemberSpec(Set("")))
    intercept[IllegalArgumentException](expansion.copy(requestId = " "))
    intercept[IllegalArgumentException](Accepted(Some(" ")))
    intercept[IllegalArgumentException](PendingScaleOperation(expansion, Some("")))
    intercept[IllegalArgumentException] {
      OperationStatus(expansion, Pending, Map.empty, Map.empty, Some(" "))
    }
    intercept[IllegalArgumentException] {
      ScaleRequest(4, Vector.empty, Set(" "), Set.empty)
    }
    intercept[IllegalArgumentException] {
      cluster.copy(instances = Right(pods :+ pods.head.copy(memberId = "4")))
    }
    intercept[IllegalArgumentException] {
      expansion.copy(memberByRemovedInstanceId = Map("pod-0" -> " "))
    }
    intercept[IllegalArgumentException] {
      expansion.copy(memberByRemovedInstanceId = Map("" -> "2"))
    }
  }

  test("an empty member cannot be removed even in a batch or with an invented instance") {
    val removal = expansion.copy(targetSpec = source.copy(replicas = 2))
    assert(removal.validationError.nonEmpty)
    assert(plan(removal, 2).isLeft)
    val batch = removal.copy(
      targetSpec = source.copy(replicas = 1),
      memberByRemovedInstanceId = Map("pod-2" -> "2"))
    assert(batch.validationError.nonEmpty)
    assert(plan(batch, 1).isLeft)
    val invented = removal.copy(memberByRemovedInstanceId = Map("missing" -> "4"))
    assert(invented.validationError.isEmpty)
    assert(plan(invented, 2).isLeft)
  }

  test("a batch removal must preserve the original instance to member mapping") {
    val removal = expansion.copy(
      targetSpec = OrdinalSpec(1, Set(0, 1, 2, 3)),
      memberByRemovedInstanceId = Map("pod-0" -> "0", "pod-2" -> "2"))
    val swapped = removal.copy(memberByRemovedInstanceId = Map("pod-0" -> "2", "pod-2" -> "0"))
    assert(removal.removedMemberIds == Set("0", "2"))
    assert(removal.addedMemberIds.isEmpty)
    assert(removal.removeInstanceIds == Set("pod-0", "pod-2"))
    assert(plan(removal, 1) == Right(removal))
    assert(plan(swapped, 1).isLeft)
    val partial = OperationStatus(removal, Unknown("Timed out"), Map.empty, Map("pod-0" -> Failed))
    val observed = cluster.copy(operationStatus = Some(partial))
    val adapter = new TestAdapter(Right(observed))
    assert(adapter.getClusterInfo(Some(PendingScaleOperation(removal))) == Right(observed))
  }

  test("removing a node must account for every instance regardless of listing order") {
    val nodePods = Vector(
      Instance("node-c", "c1", ready = true, deleting = false),
      Instance("node-c", "c2", ready = false, deleting = true))
    val removal = ScaleOperation(
      "request-2",
      workload,
      MemberSpec(Set("node-a", "node-c")),
      MemberSpec(Set("node-a")),
      Map("c1" -> "node-c", "c2" -> "node-c"))
    val nodes = cluster.copy(spec = removal.sourceSpec, instances = Right(nodePods))
    val incomplete = removal.copy(memberByRemovedInstanceId = Map("c1" -> "node-c"))
    assert(removal.validationError.isEmpty)
    assert(incomplete.validationError.isEmpty)
    Seq(nodePods, nodePods.reverse).foreach { instances =>
      val snapshot = nodes.copy(instances = Right(instances))
      assert(plan(removal, 1, snapshot) == Right(removal))
      assert(plan(incomplete, 1, snapshot).isLeft)
      assert(plan(removal, 1, snapshot, protectedInstances = Set("c2")).isLeft)
    }
    assert(plan(removal, 1, nodes, protectedMembers = Set("node-c")).isLeft)
    val withEmptyNode = removal.copy(sourceSpec = MemberSpec(Set("node-a", "node-b", "node-c")))
    assert(withEmptyNode.validationError.nonEmpty)
    assert(plan(withEmptyNode, 1, nodes.copy(spec = withEmptyNode.sourceSpec)).isLeft)
  }
}
