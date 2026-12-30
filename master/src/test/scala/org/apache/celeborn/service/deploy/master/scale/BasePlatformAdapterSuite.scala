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
import org.scalatest.EitherValues._
import org.scalatest.funsuite.AnyFunSuite

import org.apache.celeborn.service.deploy.master.scale.BasePlatformAdapter._

class BasePlatformAdapterSuite extends AnyFunSuite {
  private val workload = Workload("", "stateful-set", "17")
  private val members = Set("0", "2", "4")
  private val pods = Vector(
    Instance("0", "pod-0", ready = true, deleting = false),
    Instance("2", "pod-2", ready = true, deleting = false))
  private val cluster = ClusterInfo(
    workload,
    WorkloadSpec(members, ByteString.copyFromUtf8("replicas=3,reserved=1,3")),
    Right(pods),
    writable = true)
  private val expansion = ScaleOperation(
    "request-1",
    workload,
    members,
    WorkloadSpec(members + "3", ByteString.copyFromUtf8("replicas=4,reserved=1")),
    Map.empty,
    ByteString.copyFromUtf8("update replicas=4,reserved=1 if version=17"))

  private class TestAdapter(
      snapshot: Either[String, ClusterInfo],
      preview: Either[String, ScaleOperation] = Right(expansion)) extends BasePlatformAdapter {
    var reads = Vector.empty[Option[ScaleOperation]]
    var previews = Vector.empty[(ClusterInfo, ScaleRequest)]

    override protected def readClusterInfo(
        pending: Option[ScaleOperation]): Either[String, ClusterInfo] = {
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

  test("a failed workload read cannot supply a snapshot or an operation result") {
    val failure = Left("Workload unavailable")
    val adapter = new TestAdapter(failure)
    assert(adapter.getClusterInfo(Some(expansion)) == failure)
  }

  test("an incomplete inventory preserves the receipt but cannot be used as an empty list") {
    val status = OperationStatus(expansion, Pending, Map.empty, Map.empty)
    val partial = cluster.copy(
      instances = Left("Pod list truncated"),
      operationStatus = Some(status))
    val adapter = new TestAdapter(Right(partial))
    val observed = adapter.getClusterInfo(Some(expansion)).value
    assert(observed == partial)
    val request = ScaleRequest(4, Vector.empty, Set.empty, Set.empty)
    assert(adapter.planScale(observed, request) == Left("Pod list truncated"))
    assert(adapter.previews.isEmpty)
    assert(
      adapter.planScale(cluster.copy(instances = Right(Vector.empty)), request) == Right(expansion))
  }

  test("query only the requested operation and retain its results after a version change") {
    val status = OperationStatus(expansion, Succeeded, Map("3" -> Pending), Map.empty)
    val current = cluster.copy(
      workload = workload.copy(workloadVersion = "18"),
      spec = expansion.targetSpec)
    val observed = current.copy(operationStatus = Some(status))
    val adapter = new TestAdapter(Right(observed))
    assert(adapter.getClusterInfo(None) == Right(current))
    assert(adapter.getClusterInfo(Some(expansion)) == Right(observed))
    assert(adapter.reads == Vector(None, Some(expansion)))
    val pending = cluster.copy(operationStatus =
      Some(OperationStatus(expansion, Pending, Map.empty, Map.empty)))
    assert(new TestAdapter(Right(pending)).getClusterInfo(Some(expansion)) == Right(pending))
  }

  test("a read-only workload still reports the pending operation but blocks new plans") {
    val status = OperationStatus(expansion, Pending, Map.empty, Map.empty)
    val readOnly = cluster.copy(writable = false, operationStatus = Some(status))
    val adapter = new TestAdapter(Right(readOnly))
    assert(adapter.getClusterInfo(Some(expansion)) == Right(readOnly))
    val request = ScaleRequest(4, Vector.empty, Set.empty, Set.empty)
    assert(adapter.planScale(readOnly, request).isLeft)
    assert(adapter.previews.isEmpty)
  }

  test("missing, mismatched and unrelated item results are unknown") {
    val status = OperationStatus(expansion, Succeeded, Map("3" -> Pending), Map.empty)
    def observed(result: OperationStatus): ClusterInfo =
      cluster.copy(operationStatus = Some(result))

    Seq(
      cluster,
      observed(status.copy(operation = expansion.copy(requestId = "other"))),
      observed(status.copy(operation =
        expansion.copy(platformRequest = cluster.spec.desiredState))),
      observed(status.copy(additionsByMemberId = Map("4" -> Succeeded))),
      observed(status.copy(removalsByInstanceId = Map("pod-2" -> Failed))),
      observed(status).copy(workload = workload.copy(workloadUid = "other")),
      observed(status).copy(workload = workload.copy(scaleGroup = "other"))).foreach { snapshot =>
      val result =
        new TestAdapter(Right(snapshot)).getClusterInfo(Some(expansion)).value.operationStatus.get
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
      cluster.copy(instances = Right(pods :+ unexpected)) -> 4).foreach {
      case (snapshot, target) =>
        assert(adapter.planScale(snapshot, request.copy(targetSpecWorkerCnt = target)).isLeft)
    }
    assert(adapter.previews.isEmpty)
  }

  test("the original desired members distinguish pending instances from new additions") {
    val other = expansion.copy(sourceMemberIds = Set("0", "2", "3"))
    assert(cluster.spec.workerCount == 3)
    assert(cluster.instances.value.size == 2)
    assert(expansion.addedMemberIds == Set("3"))
    assert(expansion.removedMemberIds.isEmpty)
    assert(other.addedMemberIds == Set("4"))
    assert(plan(expansion, 4, protectedMembers = Set("1")) == Right(expansion))
    assert(plan(other, 4).isLeft)
  }

  test("a larger target must not hide the removal of an existing instance") {
    val replacement = expansion.copy(
      targetSpec =
        WorkloadSpec(Set("0", "1", "3", "4"), ByteString.copyFromUtf8("replicas=4,reserved=2")),
      memberByRemovedInstanceId = Map("pod-2" -> "2"),
      platformRequest = ByteString.copyFromUtf8("update replicas=4,reserved=2 if version=17"))
    assert(plan(replacement, 4).isLeft)
  }

  test("reject a plan for a different workload or target") {
    Seq(
      expansion.copy(workload = workload.copy(scaleGroup = "other")),
      expansion.copy(workload = workload.copy(workloadUid = "replacement")),
      expansion.copy(workload = workload.copy(workloadVersion = "18")),
      expansion.copy(targetSpec = cluster.spec),
      expansion.copy(memberByRemovedInstanceId = Map("pod-0" -> "0"))).foreach { operation =>
      assert(plan(operation, 4).isLeft)
    }
    assert(plan(expansion, 4, protectedMembers = Set("3")).isLeft)
  }

  test("reject empty workload specifications, duplicate instances and blank identifiers") {
    intercept[IllegalArgumentException] {
      WorkloadSpec(members, ByteString.EMPTY)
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
      expansion.copy(guaranteedEmptyMemberIds = Set(""))
    }
  }

  test("a guarantee must cover exactly the empty members being removed") {
    val removal = expansion.copy(
      targetSpec = WorkloadSpec(members - "4", ByteString.copyFromUtf8("replicas=2,reserved=1,3")),
      platformRequest = ByteString.copyFromUtf8("reduce replicas if version=17"),
      guaranteedEmptyMemberIds = Set("4"))
    assert(plan(removal, 2) == Right(removal))
    assert(plan(removal, 2, protectedMembers = Set("4")).isLeft)
    assert(plan(removal.copy(guaranteedEmptyMemberIds = Set.empty), 2).isLeft)
    assert(plan(removal.copy(guaranteedEmptyMemberIds = Set("4", "0")), 2).isLeft)
  }

  test("a batch removal must preserve the original instance to member mapping") {
    val removal = expansion.copy(
      targetSpec = WorkloadSpec(Set("4"), ByteString.copyFromUtf8("replicas=1,reserved=0,1,2,3")),
      memberByRemovedInstanceId = Map("pod-0" -> "0", "pod-2" -> "2"),
      platformRequest = ByteString.copyFromUtf8("remove 0 and 2 if version=17"))
    val swapped = removal.copy(memberByRemovedInstanceId = Map("pod-0" -> "2", "pod-2" -> "0"))
    assert(removal.removedMemberIds == Set("0", "2"))
    assert(removal.addedMemberIds.isEmpty)
    assert(removal.removeInstanceIds == Set("pod-0", "pod-2"))
    assert(plan(removal, 1) == Right(removal))
    assert(plan(swapped, 1).isLeft)
    val partial = OperationStatus(removal, Unknown("Timed out"), Map.empty, Map("pod-0" -> Failed))
    val observed = cluster.copy(operationStatus = Some(partial))
    assert(new TestAdapter(Right(observed)).getClusterInfo(Some(removal)) == Right(observed))
  }

  test("removing a node must account for every instance regardless of listing order") {
    val nodePods = Vector(
      Instance("node-c", "c1", ready = true, deleting = false),
      Instance("node-c", "c2", ready = false, deleting = true))
    val removal = ScaleOperation(
      "request-2",
      workload,
      Set("node-a", "node-c"),
      WorkloadSpec(Set("node-a"), ByteString.copyFromUtf8("nodes=node-a")),
      Map("c1" -> "node-c", "c2" -> "node-c"),
      ByteString.copyFromUtf8("unselect node-c if version=17"))
    val nodes = cluster.copy(
      spec = WorkloadSpec(removal.sourceMemberIds, ByteString.copyFromUtf8("nodes=node-a,node-c")),
      instances = Right(nodePods))
    val incomplete = removal.copy(memberByRemovedInstanceId = Map("c1" -> "node-c"))
    Seq(nodePods, nodePods.reverse).foreach { instances =>
      val snapshot = nodes.copy(instances = Right(instances))
      assert(plan(removal, 1, snapshot) == Right(removal))
      assert(plan(incomplete, 1, snapshot).isLeft)
      assert(plan(removal, 1, snapshot, protectedInstances = Set("c2")).isLeft)
    }
    assert(plan(removal, 1, nodes, protectedMembers = Set("node-c")).isLeft)
  }
}
