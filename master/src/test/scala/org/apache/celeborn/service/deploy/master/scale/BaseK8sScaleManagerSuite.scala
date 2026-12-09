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

import java.io.IOException
import java.nio.file.{AccessDeniedException, Files}
import java.util.Collections
import java.util.concurrent.TimeUnit

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

import PendingScaleOutcome._
import ScaleSubmitResult._
import org.mockito.ArgumentMatchers
import org.mockito.MockitoSugar._
import org.mockito.invocation.InvocationOnMock
import org.scalatest.funsuite.AnyFunSuite

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.CelebornConf._
import org.apache.celeborn.common.client.MasterClient
import org.apache.celeborn.common.meta.{DiskInfo, WorkerInfo, WorkerStatus}
import org.apache.celeborn.common.metrics.WorkerStats
import org.apache.celeborn.common.network.CelebornRackResolver
import org.apache.celeborn.common.protocol.{PbMetaRequest, PbPendingScaleOperation, PbScaleOperationRequest, PbScaleType, PbWorkerStatus, WorkerEventType}
import org.apache.celeborn.common.rpc.RpcEnv
import org.apache.celeborn.service.deploy.master.ApplicationMetricsSource
import org.apache.celeborn.service.deploy.master.clustermeta.{AbstractMetaManager, SingleMasterMetaManager}
import org.apache.celeborn.service.deploy.master.clustermeta.ResourceProtos.{ResourceRequest, ResourceResponse, Status}
import org.apache.celeborn.service.deploy.master.clustermeta.ha.{HAMasterMetaManager, HARaftServer, MetaHandler}

class BaseK8sScaleManagerSuite extends AnyFunSuite {
  import PbWorkerStatus.State

  test("submits a scale-up operation with its creation time and waits for a final result") {
    withManager(3, 5) { f =>
      f.register(0, 1, 2)
      f.manager.tick()
      val created = f.meta.lastScaleOperation.getRight.lastScaleTime
      assert(!f.meta.lastScaleOperation.getRight.isFinished)
      assert(f.meta.lastScaleOperation.getRight.scaleType == PbScaleType.SCALE_UP)
      f.manager.outcome = InProgress
      f.manager.now += 10000
      f.manager.tick()
      assert(f.manager.operations.size == 1)
      f.manager.outcome = Succeeded
      f.manager.tick()
      assert(f.meta.lastScaleOperation.getRight.isFinished)
      assert(f.meta.lastScaleOperation.getRight.lastScaleTime == created)
    }
  }

  test("a failed final platform result finishes the old operation and permits the next plan") {
    withManager(3, 5) { f =>
      f.register(0, 1, 2)
      f.manager.tick()
      f.manager.outcome = Terminated
      f.manager.target = 6
      f.manager.tick()
      assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(5, 6))
    }
  }

  test("drain-only plans are recorded as finished and Idle removal waits for the down window") {
    withManager(5, 3) { f =>
      f.register(0, 1, 2, 3, 4)
      f.conf.set(SCALE_DOWN_STABILIZATION_WINDOW_INTERVAL.key, "60s")
      f.manager.tick()
      assert(f.event(3).contains(WorkerEventType.DecommissionThenIdle))
      assert(f.event(4).contains(WorkerEventType.DecommissionThenIdle))
      assert(f.manager.operations.isEmpty)
      assert(f.meta.lastScaleOperation.getLeft.isEmpty)
      assert(f.meta.lastScaleOperation.getRight.isFinished)
      assert(f.meta.lastScaleOperation.getRight.lastScaleTime == f.manager.now)
      f.heartbeat(4, State.Idle)
      f.manager.tick()
      assert(f.manager.operations.isEmpty)
      f.manager.now += 60000
      f.manager.tick()
      assert(f.manager.operations.last.specWorkerCnt == 4)
      f.heartbeat(3, State.Idle)
      f.manager.now += 60000
      f.manager.tick()
      assert(f.manager.operations.last.specWorkerCnt == 3)
    }
  }

  Seq(false, true).foreach { ha =>
    test(s"automatic scale-down preserves a queued operator decommission, HA=$ha") {
      withManager(3, 2) { f =>
        f.register(0, 1, 2)
        val meta = if (ha) f.startHa()._1 else f.meta
        val worker = meta.workersMap.get(f.workerId(2).toUniqueId)

        meta.handleWorkerEvent(
          WorkerEventType.Decommission_VALUE,
          Seq(worker).asJava,
          MasterClient.genRequestId())
        assert(worker.getWorkerStatus.getState == State.Normal)
        f.manager.tick()

        assert(meta.workerEventInfos.get(worker).getEventType == WorkerEventType.Decommission)
        assert(f.manager.operations.isEmpty)

        meta.handleWorkerEvent(
          WorkerEventType.DecommissionThenIdle_VALUE,
          Seq(worker).asJava,
          MasterClient.genRequestId())
        assert(
          meta.workerEventInfos.get(worker).getEventType == WorkerEventType.DecommissionThenIdle)
      }
    }
  }

  test("waits for overlapping registrations to resolve before planning a new drain") {
    withManager(5, 5) { f =>
      f.register(0, 1, 2, 3, 4)
      f.registerIn(f.meta, new WorkerInfo("workers-0", 1, 5, 6, 7), 0)
      f.publishMetrics()
      assert(f.meta.workersMap.size() == 6)
      f.manager.tick()
      assert(f.meta.workerEventInfos.isEmpty)
      f.manager.target = 4
      f.manager.tick()
      assert(f.meta.workerEventInfos.isEmpty)
      assert(f.manager.operations.isEmpty)

      f.meta.updateWorkerLostMeta("workers-0", 1, 5, 6, 7)
      f.manager.tick()
      assert(f.event(4).contains(WorkerEventType.DecommissionThenIdle))
    }
  }

  test("reconciles submitted removals while managed registrations overlap") {
    withManager(3, 2, liveWorkerIndices = Some(Set(0, 1))) { f =>
      f.register(0, 1)
      f.manager.tick()
      assert(f.meta.getScaleCheckpoint.getPending.getOperationId.nonEmpty)

      f.registerIn(f.meta, new WorkerInfo("workers-0", 1, 5, 6, 7), 0)
      f.manager.tick()
      assert(!f.meta.getScaleCheckpoint.hasPending)
      assert(f.meta.lastScaleOperation.getRight.isFinished)
      assert(f.meta.workerEventInfos.isEmpty)
      assert(f.manager.operations.size == 1)
    }
  }

  test("fences an unconfirmed removal when overlapping registrations prevent a matching plan") {
    withManager(3, 2, liveWorkerIndices = Some(Set(0, 1))) { f =>
      f.register(0, 1)
      f.manager.beforePlatformUpdate = () => throw new IOException("unknown patch outcome")
      f.manager.tick()
      f.manager.beforePlatformUpdate = () => ()
      val pending = f.meta.getScaleCheckpoint
      assert(pending.hasPending && pending.getPending.getOperationId.isEmpty)

      f.registerIn(f.meta, new WorkerInfo("workers-0", 1, 5, 6, 7), 0)
      f.meta.workerStats.get(f.worker(1)).set(null)
      f.manager.tick()
      assert(!f.meta.getScaleCheckpoint.hasPending)
      assert(f.manager.cluster.platformVersion != pending.getPending.getPlatformVersion)
      assert(f.meta.workerEventInfos.isEmpty)
      assert(f.manager.operations.isEmpty)

      f.meta.updateWorkerLostMeta("workers-0", 1, 5, 6, 7)
      f.publishMetrics()
      f.manager.tick()
      assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(2))
    }
  }

  test("waits for normal metrics before retrying a safe unconfirmed removal") {
    withManager(3, 2, liveWorkerIndices = Some(Set(0, 1))) { f =>
      f.register(0, 1)
      f.manager.beforePlatformUpdate = () => throw new IOException("unknown patch outcome")
      f.manager.tick()
      f.manager.beforePlatformUpdate = () => ()
      val pending = f.meta.getScaleCheckpoint
      val version = f.manager.cluster.platformVersion
      assert(pending.hasPending && pending.getPending.getOperationId.isEmpty)

      f.register(3)
      f.meta.workerStats.get(f.worker(0)).set(null)
      f.manager.tick()
      assert(f.meta.getScaleCheckpoint == pending)
      assert(f.manager.cluster.platformVersion == version)
      assert(f.manager.operations.isEmpty)

      f.publishMetrics()
      f.manager.tick()
      assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(2))
    }
  }

  Seq(false, true).foreach { unsafe =>
    test(s"fences an unconfirmed removal without metrics when it cannot proceed, unsafe=$unsafe") {
      withManager(3, 2, liveWorkerIndices = Some(Set(0, 1))) { f =>
        f.register(0, 1)
        f.manager.beforePlatformUpdate = () => throw new IOException("unknown patch outcome")
        f.manager.tick()
        val pending = f.meta.getScaleCheckpoint
        assert(pending.hasPending && pending.getPending.getOperationId.isEmpty)

        f.meta.workerStats.get(f.worker(0)).set(null)
        if (unsafe) {
          f.register(2)
        } else {
          f.conf.set(AUTO_SCALE_DOWN_ENABLED, false)
        }
        f.manager.tick()
        assert(!f.meta.getScaleCheckpoint.hasPending)
        assert(f.manager.cluster.platformVersion != pending.getPending.getPlatformVersion)
        assert(f.manager.operations.isEmpty)
      }
    }
  }

  test("the up window starts at plan creation rather than platform completion") {
    withManager(3, 5) { f =>
      f.register(0, 1, 2)
      f.conf.set(SCALE_UP_STABILIZATION_WINDOW_INTERVAL.key, "60s")
      f.manager.tick()
      f.manager.now += 30000
      f.manager.tick()
      f.manager.target = 6
      f.manager.now += 30000
      f.manager.tick()
      assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(5, 6))
    }
  }

  test("the next plan direction selects the stabilization window") {
    withManager(3, 2) { f =>
      f.register(0, 1, 2)
      f.conf.set(SCALE_DOWN_STABILIZATION_WINDOW_INTERVAL.key, "60s")
      f.recordOperation(
        "",
        ScaleOperation(
          3,
          Seq.empty,
          Seq.empty,
          Seq.empty,
          PbScaleType.SCALE_UP,
          f.manager.now - 10000,
          true))
      f.manager.tick()
      assert(f.meta.workerEventInfos.isEmpty)
      f.manager.now += 60000
      f.manager.tick()
      assert(f.event(2).contains(WorkerEventType.DecommissionThenIdle))
    }
  }

  test("retains registered high ordinals while cancelling pending capacity") {
    withManager(10, 4, liveWorkerIndices = Some(Set(0, 1, 8, 9))) { f =>
      f.register(0, 1, 8, 9)
      f.manager.tick()
      val operation = f.manager.operations.last
      assert(operation.specWorkerCnt == 4)
      assert(operation.reservedWorkerIndices == (2 until 8))
      assert(f.meta.workerEventInfos.isEmpty)
    }
  }

  Seq(None, Some(Set(0, 1, 2))).foreach { liveIndices =>
    test(s"retains a live ordinal with a legacy Worker during scale-down, observed=$liveIndices") {
      withManager(3, 2, liveWorkerIndices = liveIndices) { f =>
        f.register(0, 1, -1)
        f.manager.tick()
        assert(f.manager.operations.isEmpty)
        assert(f.meta.workerEventInfos.isEmpty)

        f.manager.workerScalePlan = Some(ScaleOperation(
          2,
          Seq.empty,
          Seq.empty,
          Seq.empty,
          PbScaleType.SCALE_DOWN,
          f.manager.now))
        f.manager.tick()
        assert(f.manager.operations.isEmpty)
        assert(f.meta.getScaleCheckpoint.getRevision == 0)

        f.manager.workerScalePlan = None
        f.registerIn(f.meta, f.workerId(-1), 2)
        f.manager.tick()
        assert(f.event(-1).contains(WorkerEventType.DecommissionThenIdle))
        f.heartbeat(-1, State.Idle)
        f.manager.tick()
        assert(f.manager.cluster.expectedWorkerIndices == Seq(0, 1))
      }
    }
  }

  test("reserves completed low ordinals without deleting retained registered workers") {
    withManager(5, 3) { f =>
      f.register(0, 1, 2, 3, 4)
      f.heartbeat(1, State.Idle)
      f.heartbeat(3, State.Idle)
      f.manager.tick()
      assert(f.manager.operations.last.specWorkerCnt == 3)
      assert(f.manager.operations.last.reservedWorkerIndices == Seq(1, 3))
    }
  }

  test("uses the layout plan for both draining and the checkpoint admission target") {
    withManager(3, 2) { f =>
      f.register(0, 1, 2)
      f.heartbeat(0, State.Idle)
      val plan = ScaleOperation(
        3,
        Seq.empty,
        Seq.empty,
        Seq(f.worker(2)),
        PbScaleType.SCALE_DOWN,
        f.manager.now)
      f.manager.workerScalePlan = Some(plan)

      f.manager.tick()
      assert(f.event(2).contains(WorkerEventType.DecommissionThenIdle))
      assert(f.manager.operations.isEmpty)

      f.heartbeat(2, State.Idle)
      f.manager.workerScalePlan =
        Some(plan.copy(specWorkerCnt = 2, decommissionWorkers = Seq.empty))
      val replacement = new WorkerInfo("new-worker-2", 1, 2, 3, 4)
      f.manager.beforePlatformUpdate = () => {
        f.registerIn(f.meta, replacement, 2)
        assert(!f.meta.availableWorkers.contains(replacement))
      }
      f.manager.tick()
      assert(f.manager.cluster.expectedWorkerIndices == Seq(0, 1))
      assert(f.manager.operations.last.reservedWorkerIndices.isEmpty)
    }
  }

  test("recommissions draining and Idle workers when demand returns") {
    withManager(5, 3) { f =>
      f.register(0, 1, 2, 3, 4)
      f.manager.tick()
      f.meta.handleReportWorkerDecommission(
        Seq(f.worker(3), f.worker(4)).asJava,
        MasterClient.genRequestId())
      f.heartbeat(3, State.InDecommissionThenIdle)
      f.heartbeat(4, State.Idle)
      f.manager.target = 5
      f.manager.tick()
      assert(f.event(3).contains(WorkerEventType.Recommission))
      assert(f.event(4).contains(WorkerEventType.Recommission))
      assert(f.manager.operations.isEmpty)
      f.heartbeat(3, State.Normal)
      f.heartbeat(4, State.Normal)
      assert(!f.meta.decommissionWorkers.contains(f.worker(3)))
      assert(!f.meta.decommissionWorkers.contains(f.worker(4)))
    }
  }

  test("Idle workers do not require an autoscaler ownership checkpoint to be recommissioned") {
    withManager(3, 3) { f =>
      f.register(0, 1, 2)
      f.heartbeat(1, State.Idle)
      f.manager.tick()
      assert(f.event(1).contains(WorkerEventType.Recommission))
      assert(f.meta.lastScaleOperation.getRight.scaleType == PbScaleType.SCALE_UP)
    }
  }

  test("up-only recommission leaves unregistered platform capacity in place") {
    withManager(10, 3) { f =>
      f.register(0, 1, 8, 9)
      f.heartbeat(8, State.Idle)
      f.heartbeat(9, State.Idle)
      f.conf.set(AUTO_SCALE_DOWN_ENABLED, false)
      f.manager.tick()
      assert(f.manager.operations.isEmpty)
      assert(f.event(8).contains(WorkerEventType.Recommission) ||
        f.event(9).contains(WorkerEventType.Recommission))
      assert(f.manager.cluster.specWorkerCnt == 10)
    }
  }

  Seq(0 until 7, (0 until 7).reverse).foreach { registrationOrder =>
    test(
      s"down-only scaling removes the highest excess Idle ordinal with order $registrationOrder") {
      withManager(7, 6) { f =>
        f.register(registrationOrder: _*)
        f.heartbeat(5, State.Idle)
        f.heartbeat(6, State.Idle)
        f.conf.set(AUTO_SCALE_UP_ENABLED, false)
        f.manager.tick()
        assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(6))
        assert(f.manager.operations.last.scaleType == PbScaleType.SCALE_DOWN)
        assert(f.manager.cluster.expectedWorkerIndices == (0 until 6))
        assert(f.manager.cluster.reservedWorkerIndices.isEmpty)
        assert(f.meta.workerEventInfos.isEmpty)
      }
    }
  }

  Seq(false, true).foreach { ha =>
    test(s"automatic recommission preserves a queued operator exit, HA=$ha") {
      withManager(3, 3) { f =>
        f.register(0, 1, 2)
        val meta = if (ha) f.startHa()._1 else f.meta
        val worker = f.worker(2)
        f.heartbeat(2, State.Idle, meta)
        meta.handleWorkerEvent(
          WorkerEventType.Decommission_VALUE,
          Seq(worker).asJava,
          MasterClient.genRequestId())
        f.manager.tick()
        assert(meta.workerEventInfos.get(worker).getEventType == WorkerEventType.Decommission)
        assert(!meta.getScaleCheckpoint.hasLastOperation)
        assert(f.manager.operations.isEmpty)
      }
    }
  }

  test("skipped automatic drains leave the down stabilization window open") {
    withManager(3, 2) { f =>
      f.register(0, 1, 2)
      f.conf.set(SCALE_DOWN_STABILIZATION_WINDOW_INTERVAL.key, "60s")
      val worker = Seq(f.worker(2)).asJava
      f.meta.handleWorkerEvent(
        WorkerEventType.Decommission_VALUE,
        worker,
        MasterClient.genRequestId())
      f.manager.tick()
      assert(!f.meta.getScaleCheckpoint.hasLastOperation)
      f.meta.handleWorkerEvent(WorkerEventType.None_VALUE, worker, MasterClient.genRequestId())
      f.manager.tick()
      assert(f.event(2).contains(WorkerEventType.DecommissionThenIdle))
      assert(f.meta.lastScaleOperation.getRight.lastScaleTime == f.manager.now)
    }
  }

  test("scaling retains an operator-parked Idle worker while removing an excess Idle worker") {
    withManager(5, 4) { f =>
      f.register(0, 1, 2, 3, 4)
      f.meta.handleWorkerEvent(
        WorkerEventType.DecommissionThenIdle_VALUE,
        Seq(f.worker(4)).asJava,
        MasterClient.genRequestId())
      f.heartbeat(3, State.Idle)
      f.heartbeat(4, State.Idle)
      assert(f.event(4).isEmpty)
      f.manager.tick()
      assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(4))
      assert(f.manager.cluster.expectedWorkerIndices == Seq(0, 1, 2, 4))
      assert(f.meta.operatorParkedWorkers.contains(f.worker(4)))
      assert(f.meta.workerEventInfos.isEmpty)
    }
  }

  test("a parked ordinal outside the platform does not block the first removal") {
    withManager(3, 2) { f =>
      f.register(0, 1, 2, 3)
      f.meta.handleWorkerEvent(
        WorkerEventType.DecommissionThenIdle_VALUE,
        Seq(f.worker(3)).asJava,
        MasterClient.genRequestId())
      f.heartbeat(2, State.Idle)
      assert(!f.meta.getScaleCheckpoint.hasConfirmedWorkerMembership)
      f.manager.tick()

      assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(2))
      assert(f.manager.cluster.expectedWorkerIndices == Seq(0, 1))
      assert(f.meta.getScaleCheckpoint.getConfirmedWorkerMembership.getWorkerIndicesList
        .asScala.map(_.intValue()).toSeq == Seq(0, 1, 2))
      assert(f.meta.operatorParkedWorkers.contains(f.worker(3)))
    }
  }

  test("re-registering an active worker preserves its operator park and pending drain") {
    withManager(2, 2) { f =>
      f.register(0)
      val worker = f.worker(0)
      f.meta.handleWorkerEvent(
        WorkerEventType.DecommissionThenIdle_VALUE,
        Seq(worker).asJava,
        MasterClient.genRequestId())
      val pending = f.meta.workerEventInfos.get(worker)

      f.register(0)
      assert(f.meta.operatorParkedWorkers.contains(worker))
      assert(f.meta.workerEventInfos.get(worker) == pending)
      assert(!f.meta.availableWorkers.contains(worker))

      f.meta.updateWorkerLostMeta(
        worker.host,
        worker.rpcPort,
        worker.pushPort,
        worker.fetchPort,
        worker.replicatePort)
      assert(!f.meta.operatorParkedWorkers.contains(worker))
      f.register(0)
      assert(f.event(0).isEmpty)
      assert(f.meta.availableWorkers.contains(f.worker(0)))
    }
  }

  test("an autoscaler drain skips non-Normal workers without a pending event") {
    withManager(2, 1) { f =>
      f.register(0)
      f.heartbeat(0, State.InDecommissionThenIdle)
      val response = f.meta.handleAutoscalerWorkerEvent(
        WorkerEventType.DecommissionThenIdle_VALUE,
        Seq(f.worker(0)).asJava,
        MasterClient.genRequestId(),
        -1L)
      assert(response.getSuccess && response.getStatus == Status.NO_OP)
      assert(f.event(0).isEmpty)
    }
  }

  Seq(false, true).foreach { idle =>
    test(s"adds replacement replicas for operator-parked workers, idle=$idle") {
      withManager(4, 4) { f =>
        f.useCalculator(f.manager)
        f.conf.set(SCALE_WORKER_NUMBER_MIN, 1)
        f.register(0, 1, 2, 3)
        f.meta.handleWorkerEvent(
          WorkerEventType.DecommissionThenIdle_VALUE,
          Seq(f.worker(2), f.worker(3)).asJava,
          MasterClient.genRequestId())
        if (idle) {
          f.heartbeat(2, State.Idle)
          f.heartbeat(3, State.Idle)
          f.meta.workerStats.get(f.worker(2)).set(null)
          f.meta.workerStats.get(f.worker(3)).set(null)
        }

        f.manager.tick()
        assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(6))
        assert(f.meta.getScaleCheckpoint.getPending.getAccountedExclWorkerCnt == 2)
        f.manager.tick()
        assert(f.meta.getScaleCheckpoint.getAccountedExclWorkerCnt == 2)
        assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(6))
      }
    }
  }

  test("drains the unparked workers when the target is below the operator-parked count") {
    withManager(4, 1) { f =>
      f.register(0, 1, 2, 3)
      f.meta.handleWorkerEvent(
        WorkerEventType.DecommissionThenIdle_VALUE,
        Seq(f.worker(1), f.worker(3)).asJava,
        MasterClient.genRequestId())
      f.heartbeat(1, State.Idle)
      f.heartbeat(3, State.Idle)
      f.manager.tick()
      assert(f.event(0).contains(WorkerEventType.DecommissionThenIdle))
      assert(f.event(2).contains(WorkerEventType.DecommissionThenIdle))
      assert(f.manager.operations.isEmpty)

      f.heartbeat(0, State.Idle)
      f.heartbeat(2, State.Idle)
      f.manager.tick()
      assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(2))
      assert(f.manager.cluster.expectedWorkerIndices == Seq(1, 3))
      assert(f.meta.getScaleCheckpoint.getPending.getAccountedExclWorkerCnt == 2)
      f.manager.tick()
      assert(f.meta.getScaleCheckpoint.getAccountedExclWorkerCnt == 2)
    }
  }

  test("accounts for exclusions when already at the operator-parked replica floor") {
    withManager(2, 1) { f =>
      f.register(0, 1)
      f.meta.handleWorkerEvent(
        WorkerEventType.DecommissionThenIdle_VALUE,
        Seq(f.worker(0), f.worker(1)).asJava,
        MasterClient.genRequestId())
      f.manager.tick()
      assert(f.manager.operations.isEmpty)
      assert(f.meta.getScaleCheckpoint.getAccountedExclWorkerCnt == 2)
    }
  }

  test("compensates changes in exclusion count rather than changes in worker identity") {
    withManager(3, 3) { f =>
      f.register(0, 1, 2)
      val previous = ScaleOperation(
        3,
        Seq.empty,
        Seq.empty,
        Seq.empty,
        PbScaleType.SCALE_UP,
        f.manager.now - 10000,
        isFinished = true)
      f.recordOperation("previous", previous)
      f.meta.manuallyExcludedWorkers.add(f.worker(0))
      f.meta.manuallyExcludedWorkers.add(f.worker(1))
      f.manager.tick()
      assert(f.meta.getScaleCheckpoint.getAccountedExclWorkerCnt == 2)
      f.meta.manuallyExcludedWorkers.remove(f.worker(0))
      f.meta.manuallyExcludedWorkers.add(f.worker(2))
      f.manager.tick()
      f.meta.manuallyExcludedWorkers.remove(f.worker(1))
      f.manager.tick()
      assert(f.meta.getScaleCheckpoint.getAccountedExclWorkerCnt == 1)
      f.meta.manuallyExcludedWorkers.add(f.worker(0))
      f.manager.tick()
      assert(f.meta.getScaleCheckpoint.getAccountedExclWorkerCnt == 2)
      assert(f.manager.exclusionDeltas.toSeq == Seq(2, 0, 0, 1))
      assert(f.meta.lastScaleOperation.getRight == previous)
    }
  }

  test("retries an excluded replacement that did not fit in an accepted target") {
    withManager(10, 11) { f =>
      f.register(0 until 10: _*)
      f.meta.manuallyExcludedWorkers.add(f.worker(0))
      f.meta.manuallyExcludedWorkers.add(f.worker(1))
      f.manager.accountedExclusions = Some(1)

      f.conf.set(AUTO_SCALE_UP_ENABLED, false)
      f.manager.tick()
      assert(f.manager.operations.isEmpty)
      f.conf.set(AUTO_SCALE_UP_ENABLED, true)
      f.manager.beforePlatformUpdate = () => throw new AccessDeniedException("update rejected")
      f.manager.tick()
      assert(f.manager.cluster.specWorkerCnt == 10)

      f.manager.beforePlatformUpdate = () => ()
      f.manager.tick()
      assert(f.manager.cluster.specWorkerCnt == 11)
      f.manager.tick()
      assert(f.manager.operations.size == 1)

      f.manager.target = 12
      f.manager.accountedExclusions = Some(2)
      f.manager.tick()
      f.manager.tick()
      assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(11, 12))
      assert(f.manager.exclusionDeltas.toSeq == Seq(2, 2, 2, 1, 1, 0))
    }
  }

  test("confirms an excluded replacement from the platform after losing the update response") {
    withManager(10, 11) { f =>
      f.register(0 until 10: _*)
      f.meta.manuallyExcludedWorkers.add(f.worker(0))
      f.meta.manuallyExcludedWorkers.add(f.worker(1))
      f.manager.accountedExclusions = Some(1)

      f.manager.afterPlatformUpdate = () => throw new IOException("update response lost")
      f.manager.tick()
      assert(f.manager.cluster.specWorkerCnt == 11)

      f.manager.onRead = () => throw new IOException("read unavailable")
      intercept[IOException](f.manager.tick())
      f.manager.onRead = () => ()
      f.manager.afterPlatformUpdate = () => ()
      f.manager.target = 12
      f.manager.accountedExclusions = Some(2)
      f.manager.tick()
      f.manager.tick()
      assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(11, 12))
      assert(f.manager.exclusionDeltas.toSeq == Seq(2, 1, 0))
    }
  }

  test("accounts for replacements already covered by the observed target") {
    withManager(10, 10) { f =>
      f.register(0 until 5: _*)
      f.meta.manuallyExcludedWorkers.add(f.worker(0))
      f.meta.manuallyExcludedWorkers.add(f.worker(1))

      f.manager.tick()
      assert(f.manager.operations.isEmpty)

      f.publishMetrics()
      f.manager.tick()
      assert(f.manager.operations.isEmpty)
      assert(f.manager.exclusionDeltas.toSeq == Seq(2, 0))
    }
  }

  test("non-Normal workers count as excluded even when absent from both exclusion sets") {
    withManager(3, 3) { f =>
      f.register(0, 1, 2)
      f.heartbeat(1, State.InGraceFul)
      f.meta.excludedWorkers.clear()
      f.meta.manuallyExcludedWorkers.clear()
      f.manager.tick()
      assert(f.manager.newExclusions == 1)
    }
  }

  test("the stabilization window uses the time after reading the platform") {
    withManager(3, 2) { f =>
      f.register(0, 1, 2)
      f.conf.set(SCALE_DOWN_STABILIZATION_WINDOW_INTERVAL.key, "60s")
      f.recordOperation(
        "",
        ScaleOperation(
          3,
          Seq.empty,
          Seq.empty,
          Seq.empty,
          PbScaleType.SCALE_UP,
          f.manager.now - 59000,
          true))
      f.manager.onRead = () => f.manager.now += 2000
      f.manager.tick()
      assert(f.event(2).contains(WorkerEventType.DecommissionThenIdle))
    }
  }

  Seq(true, false).foreach { previouslyCompensated =>
    test(s"recovers exclusion compensation on a new leader, previously compensated=$previouslyCompensated") {
      withManager(3, 4) { f =>
        f.useCalculator(f.manager)
        f.conf.set(SCALE_WORKER_NUMBER_MIN, if (previouslyCompensated) 1 else 4)
        f.register(0, 1, 2)
        val excluded = if (previouslyCompensated) Seq(1) else Seq.empty
        val (meta, raft) = f.startHa(excluded: _*)
        f.manager.tick()
        assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(4))

        f.register(3)
        meta.workersMap.putAll(f.meta.workersMap)
        meta.workerStats.putAll(f.meta.workerStats)
        f.publishMetrics(meta)
        f.conf.set(SCALE_WORKER_NUMBER_MIN, 1)
        f.manager.tick()
        assert(f.manager.cluster.specWorkerCnt == 4)
        assert(meta.lastScaleOperation.getRight.isFinished)
        if (!previouslyCompensated) meta.manuallyExcludedWorkers.add(f.worker(1))

        f.withNewLeader(meta, raft) { replacement =>
          replacement.tick()
          assert(replacement.cluster.specWorkerCnt == (if (previouslyCompensated) 4 else 5))
          if (previouslyCompensated) {
            assert(replacement.operations.isEmpty)
            meta.manuallyExcludedWorkers.add(f.worker(2))
            replacement.tick()
          }
          assert(replacement.operations.map(_.specWorkerCnt).toSeq == Seq(5))
        }
      }
    }
  }

  test("recovers the uncompensated part of a capped target after failover") {
    withManager(4, 5) { f =>
      f.useCalculator(f.manager)
      f.conf.set(SCALE_WORKER_NUMBER_MIN, 1).set(SCALE_WORKER_NUMBER_MAX, 5)
      f.register(0, 1, 2, 3)
      val (meta, raft) = f.startHa(0, 1)
      f.manager.tick()
      f.manager.tick()
      assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(5))
      assert(meta.getScaleCheckpoint.getAccountedExclWorkerCnt == 1)

      f.withNewLeader(meta, raft) { next =>
        next.tick()
        assert(next.operations.isEmpty)
        f.conf.set(SCALE_WORKER_NUMBER_MAX, 8)
        next.tick()
        next.tick()
        assert(next.operations.map(_.specWorkerCnt).toSeq == Seq(6))
        assert(meta.getScaleCheckpoint.getAccountedExclWorkerCnt == 2)
      }
    }
  }

  Seq(true, false).foreach { applied =>
    test(s"reconciles a pending replacement after losing leadership, write applied=$applied") {
      withManager(3, 4) { f =>
        f.useCalculator(f.manager)
        f.conf.set(SCALE_WORKER_NUMBER_MIN, 1)
        f.register(0, 1, 2)
        val (meta, raft) = f.startHa(1)
        val loseResponse = () => {
          when(raft.isLeader).thenReturn(false)
          throw new IOException("leadership lost while updating replicas")
        }
        if (applied) f.manager.afterPlatformUpdate = loseResponse
        else f.manager.beforePlatformUpdate = loseResponse
        f.manager.tick()
        assert(meta.getScaleCheckpoint.hasPending)
        assert(meta.getScaleCheckpoint.getAccountedExclWorkerCnt == 0)

        f.withNewLeader(meta, raft) { next =>
          next.tick()
          next.tick()
          assert((f.manager.operations ++ next.operations).map(_.specWorkerCnt).toSeq == Seq(4))
          assert(!meta.getScaleCheckpoint.hasPending)
          assert(meta.getScaleCheckpoint.getAccountedExclWorkerCnt == 1)
        }
      }
    }
  }

  Seq(Succeeded, Terminated).foreach { outcome =>
    test(s"reconciles a versionless asynchronous platform by operation ID, outcome=$outcome") {
      withManager(3, 2, liveWorkerIndices = Some(Set(0, 1))) { f =>
        f.register(0, 1)
        f.manager.cluster = f.manager.cluster.copy(platformVersion = "")
        f.manager.applyPlatformUpdate = (_, _) => ()
        f.manager.operationId = Some("workflow-42")
        f.manager.outcome = InProgress
        f.manager.tick()
        val pending = f.meta.getScaleCheckpoint.getPending
        assert(pending.getOperationId == "workflow-42")
        assert(pending.getPlatformVersion.isEmpty)

        f.register(2)
        f.conf.set(AUTO_SCALE_DOWN_ENABLED, false).set(AUTO_SCALE_UP_ENABLED, false)
        val reads = f.manager.reads
        f.manager.tick()
        assert(f.manager.reads == reads + 1)
        assert(f.meta.getScaleCheckpoint.getPending == pending)
        assert(!f.meta.availableWorkers.contains(f.workerId(2)))

        if (outcome == Succeeded) f.manager.cluster = f.manager.cluster.copy(specWorkerCnt = 2)
        f.manager.outcome = outcome
        f.manager.tick()
        assert(f.manager.reads == reads + 2)
        assert(f.manager.polledOperationIds.toSeq == Seq("workflow-42", "workflow-42"))
        assert(!f.meta.getScaleCheckpoint.hasPending)
        assert(f.meta.lastScaleOperation.getLeft == "workflow-42")
        assert(f.meta.lastScaleOperation.getRight.isFinished)
        assert(f.meta.availableWorkers.contains(f.workerId(2)) == (outcome == Terminated))
      }
    }
  }

  test("a recreated workload starts without its predecessor's confirmed compensation") {
    withManager(3, 4) { f =>
      f.useCalculator(f.manager)
      f.conf.set(SCALE_WORKER_NUMBER_MIN, 1)
      f.register(0, 1, 2)
      val (meta, raft) = f.startHa(1)
      f.manager.tick()
      f.manager.tick()
      assert(meta.getScaleCheckpoint.getAccountedExclWorkerCnt == 1)
      assert(f.manager.cluster.specWorkerCnt == 4)

      f.manager.cluster =
        f.manager.cluster.copy(workloadUid = "replacement", platformVersion = "20")
      f.withNewLeader(meta, raft) { next =>
        next.tick()
        next.tick()
        assert(next.operations.map(_.specWorkerCnt).toSeq == Seq(5))
        assert(meta.getScaleCheckpoint.getWorkloadUid == "replacement")
        assert(meta.getScaleCheckpoint.getAccountedExclWorkerCnt == 1)
      }
    }
  }

  test("matching replicas with different reserved ordinals do not confirm a pending target") {
    withManager(3, 4) { f =>
      f.useCalculator(f.manager)
      f.conf.set(SCALE_WORKER_NUMBER_MIN, 1)
      f.register(0, 1, 2)
      val (meta, raft) = f.startHa(1)
      f.manager.afterPlatformUpdate = () => throw new IOException("response lost")
      f.manager.tick()
      assert(meta.getScaleCheckpoint.hasPending)
      assert(f.manager.cluster.specWorkerCnt == 4)

      f.manager.cluster =
        f.manager.cluster.copy(reservedWorkerIndices = Seq(3), platformVersion = "20")
      f.withNewLeader(meta, raft) { next =>
        next.tick()
        next.tick()
        assert(next.operations.map(_.specWorkerCnt).toSeq == Seq(5))
        assert(!meta.getScaleCheckpoint.hasPending)
        assert(meta.getScaleCheckpoint.getAccountedExclWorkerCnt == 1)
      }
    }
  }

  test("a late platform write cannot overwrite the replacement leader's confirmed target") {
    withManager(3, 4) { f =>
      f.useCalculator(f.manager)
      f.conf.set(SCALE_WORKER_NUMBER_MIN, 1)
      f.register(0, 1, 2)
      val (meta, raft) = f.startHa(1)
      f.manager.beforePlatformUpdate = () =>
        f.withNewLeader(meta, raft) { next =>
          next.tick()
          f.register(3)
          meta.workersMap.putAll(f.meta.workersMap)
          meta.workerStats.putAll(f.meta.workerStats)
          f.publishMetrics(meta)
          meta.manuallyExcludedWorkers.add(f.worker(2))
          next.tick()
          next.tick()
          assert(next.operations.map(_.specWorkerCnt).toSeq == Seq(4, 5))
        }
      f.manager.tick()
      assert(f.manager.platform.conflicts == 1)
      assert(f.manager.operations.isEmpty)
      assert(f.manager.cluster.specWorkerCnt == 5)
      assert(meta.getScaleCheckpoint.getAccountedExclWorkerCnt == 2)
      assert(!meta.getScaleCheckpoint.hasPending)
    }
  }

  test("cancelling a pending removal fences the old leader before readmitting its ordinal") {
    withManager(3, 2, liveWorkerIndices = Some(Set(0, 1))) { f =>
      f.register(0, 1)
      val (meta, raft) = f.startHa()
      val oldVersion = f.manager.cluster.platformVersion
      var readmittedAtOldVersion = false
      f.manager.beforePlatformUpdate = () =>
        f.withNewLeader(meta, raft) { next =>
          f.registerIn(meta, 2)
          assert(!meta.availableWorkers.contains(f.workerId(2)))
          next.calculator = None
          next.target = 3
          next.tick()
          readmittedAtOldVersion = meta.availableWorkers.contains(f.workerId(2)) &&
            next.cluster.platformVersion == oldVersion
          assert(next.operations.isEmpty)
        }
      f.manager.tick()
      assert(f.manager.cluster.specWorkerCnt == 3)
      assert(!readmittedAtOldVersion)
      assert(f.manager.platform.conflicts == 1)
      assert(!meta.getScaleCheckpoint.hasPending)
      assert(meta.availableWorkers.contains(f.workerId(2)))
    }
  }

  test("an unresolved asynchronous removal keeps admission blocked across platform changes") {
    withManager(3, 2, liveWorkerIndices = Some(Set(0, 1))) { f =>
      f.register(0, 1)
      val (meta, raft) = f.startHa()
      f.manager.applyPlatformUpdate = (_, _) => ()
      f.manager.afterPlatformUpdate = () => throw new IOException("workflow response lost")
      f.manager.tick()
      assert(meta.getScaleCheckpoint.getPending.getOperationId.isEmpty)

      f.withNewLeader(meta, raft) { next =>
        next.calculator = None
        next.unconfirmedOutcome = Some(InProgress)
        next.cancelPlatformUpdate = _ => false
        next.tick()
        assert(next.operations.isEmpty)
        assert(meta.getScaleCheckpoint.hasPending)

        next.target = 3
        f.registerIn(meta, 2)
        val version = "unrelated-platform-change"
        next.cluster = next.cluster.copy(platformVersion = version)
        next.tick()
        assert(meta.getScaleCheckpoint.hasPending)
        assert(!meta.availableWorkers.contains(f.workerId(2)))

        next.cluster = next.cluster.copy(specWorkerCnt = 2)
        next.tick()
        assert(meta.getScaleCheckpoint.hasPending)
        assert(!meta.availableWorkers.contains(f.workerId(2)))

        next.unconfirmedOutcome = Some(Retryable)
        next.tick()
        assert(meta.getScaleCheckpoint.hasPending)
        assert(!meta.availableWorkers.contains(f.workerId(2)))

        next.cancelPlatformUpdate = _ => true
        next.tick()
        assert(!meta.getScaleCheckpoint.hasPending)
        assert(!meta.availableWorkers.contains(f.workerId(2)))
        assert(next.cluster.platformVersion == version)
        assert(next.operations.isEmpty)
      }
    }
  }

  test("keeps admission blocked when the old removal wins the race with the fence") {
    withManager(3, 2, liveWorkerIndices = Some(Set(0, 1))) { f =>
      f.register(0, 1)
      val (meta, raft) = f.startHa()
      f.manager.applyPlatformUpdate = (expected, operation) =>
        f.withNewLeader(meta, raft) { next =>
          f.registerIn(meta, 2)
          next.calculator = None
          next.target = 3
          next.cancelPlatformUpdate = cluster => {
            next.platform.update(expected, operation)
            next.cluster = next.cluster.copy(isInRunningStatus = false)
            next.platform.fence(cluster)
          }
          next.tick()
          assert(meta.getScaleCheckpoint.hasPending)
          assert(!meta.availableWorkers.contains(f.workerId(2)))
          assert(next.cluster.specWorkerCnt == 2)

          next.tick()
          assert(meta.getScaleCheckpoint.hasPending)
          assert(!meta.availableWorkers.contains(f.workerId(2)))

          next.target = 2
          next.cluster = next.cluster.copy(isInRunningStatus = true)
          next.tick()
          assert(!meta.getScaleCheckpoint.hasPending)
          assert(!meta.availableWorkers.contains(f.workerId(2)))
        }
      f.manager.tick()
    }
  }

  Seq(-1, 4).foreach { workerIndex =>
    test(s"plans expansion without metrics for an out-of-workload worker with index $workerIndex") {
      withManager(3, 5) { f =>
        f.register(0, 1, 2, workerIndex)
        f.meta.workerStats.get(f.worker(workerIndex)).set(null)
        f.manager.tick()
        assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(5))
      }
    }
  }

  test("expansion ignores a stale Normal registration outside both replica sets") {
    withManager(3, 4) { f =>
      f.register(0, 1, 2, 4)
      f.manager.tick()
      assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(4))
      assert(!f.meta.getScaleCheckpoint.getPending.getRemovesWorkerIndices)
    }
  }

  test("Idle and draining workers do not need metrics before an eligible removal") {
    withManager(4, 2) { f =>
      f.register(0, 1, 2, 3)
      f.manager.tick()
      f.heartbeat(2, State.InDecommissionThenIdle)
      f.heartbeat(3, State.Idle)
      f.meta.workerStats.get(f.worker(2)).set(null)
      f.meta.workerStats.get(f.worker(3)).set(null)
      f.manager.tick()
      assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(3))
      assert(f.manager.cluster.expectedWorkerIndices == Seq(0, 1, 2))
    }
  }

  test("waits for managed worker metrics and skips platform reads on followers and during warmup") {
    withManager(3, 5) { f =>
      f.register(0, 1, 2)
      f.meta.workerStats.get(f.worker(2)).set(null)
      f.manager.tick()
      assert(f.manager.operations.isEmpty)
      val reads = f.manager.reads
      val follower = mock[HAMasterMetaManager]
      val raft = mock[HARaftServer]
      when(follower.getRatisServer).thenReturn(raft)
      when(raft.isLeader).thenReturn(false)
      f.manager.init(follower)
      f.manager.tick()
      f.manager.tick()
      assert(f.manager.reads == reads)
      when(raft.isLeader).thenReturn(true)
      when(raft.getWorkerTimeoutDeadline).thenReturn(f.manager.now + 10000)
      f.manager.tick()
      assert(f.manager.reads == reads)
    }
  }

  test("checks fresh registrations before submitting a platform change") {
    withManager(3, 1, liveWorkerIndices = Some(Set(0, 1))) { f =>
      f.register(0, 1)
      f.manager.onCalculate = () => f.register(2)
      f.manager.tick()
      assert(f.event(1).contains(WorkerEventType.DecommissionThenIdle))
      assert(f.manager.operations.isEmpty)
    }
  }

  test("aborts the scale round when Raft applies the autoscaler event in a newer term") {
    withManager(3, 1) { f =>
      f.register(0, 1, 2)
      val (meta, raft) = f.startHa()
      f.heartbeat(2, State.Idle, meta)
      val plannedTerm = raft.getReadyLeaderTerm
      val handler = new MetaHandler(meta)
      val responses = new ArrayBuffer[ResourceResponse]
      org.mockito.Mockito.doAnswer((call: InvocationOnMock) => {
        val resourceRequest = call.getArgument[ResourceRequest](0)
        assert(resourceRequest.getWorkerEventRequest.hasLeaderTerm)
        assert(resourceRequest.getWorkerEventRequest.getLeaderTerm == plannedTerm)
        val request = PbMetaRequest.parseFrom(resourceRequest.toByteArray)
        val response = ResourceResponse.parseFrom(
          handler.handleWriteRequest(request, plannedTerm + 1).toByteArray)
        responses += response
        response
      }).when(raft).submitRequest(ArgumentMatchers.any(classOf[ResourceRequest]))
      val before = meta.getScaleCheckpoint

      f.manager.tick()

      assert(responses.size == 1)
      assert(
        !responses.head.getSuccess && responses.head.getStatus == Status.STALE_SCALE_CHECKPOINT)
      assert(meta.workerEventInfos.isEmpty)
      assert(meta.getScaleCheckpoint == before)
      assert(f.manager.operations.isEmpty)
    }
  }

  test("does not submit a plan after losing leadership during the platform read") {
    withManager(3, 4) { f =>
      f.register(0, 1, 2)
      f.conf.set("celeborn.master.ha.heartbeat.batch.enabled", "false")
      val meta = new HAMasterMetaManager(mock[RpcEnv], f.conf, f.resolver, f.metrics)
      val raft = mock[HARaftServer]
      meta.setRatisServer(raft)
      meta.workersMap.putAll(f.meta.workersMap)
      meta.workerStats.putAll(f.meta.workerStats)
      when(raft.isLeader).thenReturn(true)
      when(raft.getLeaderVersion).thenReturn(1L)
      f.manager.init(meta)
      f.manager.tick()
      f.publishMetrics(meta)
      f.manager.onRead = () => when(raft.isLeader).thenReturn(false)
      f.manager.tick()
      assert(f.manager.operations.isEmpty)

      when(raft.isLeader).thenReturn(true)
      f.manager.onRead = () => when(raft.getReadyLeaderTerm).thenReturn(2L)
      f.manager.tick()
      assert(f.manager.operations.isEmpty)
    }
  }

  test("retries a replacement if the submitted operation fails without changing the spec") {
    withManager(3, 4) { f =>
      f.register(0, 1, 2)
      f.meta.manuallyExcludedWorkers.add(f.worker(0))
      f.manager.onCalculate = () => {
        f.manager.target = f.manager.cluster.specWorkerCnt + f.manager.newExclusions
      }
      f.manager.tick()
      f.manager.outcome = Terminated
      f.manager.cluster = f.manager.cluster.copy(specWorkerCnt = 3)
      f.manager.tick()
      assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(4, 4))
      assert(f.manager.exclusionDeltas.toSeq == Seq(1, 1))
    }
  }

  test("uses the original stabilization time when the platform response is lost") {
    withManager(3, 4) { f =>
      f.conf.set(SCALE_UP_STABILIZATION_WINDOW_INTERVAL.key, "60s")
      f.register(0, 1, 2)
      val created = f.manager.now
      f.manager.afterPlatformUpdate = () => throw new IOException("response lost")
      f.manager.tick()
      f.manager.afterPlatformUpdate = () => ()
      f.register(3)
      f.manager.target = 5
      f.manager.now += 1000
      f.manager.tick()
      assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(4))
      assert(f.meta.lastScaleOperation.getRight.lastScaleTime == created)
      f.manager.now = created + 60000
      f.manager.tick()
      assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(4, 5))
    }
  }

  test("shrinks while a stale Normal registration remains outside the current platform view") {
    withManager(3, 2) { f =>
      f.register(0, 1, 2, 3)
      f.manager.tick()
      assert(f.event(2).contains(WorkerEventType.DecommissionThenIdle))
      assert(f.manager.operations.isEmpty)
      f.heartbeat(2, State.Idle)
      f.manager.tick()
      assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(2))
      assert(f.manager.cluster.expectedWorkerIndices == Seq(0, 1))
      assert(f.worker(3).getWorkerStatus.getState == State.Normal)
    }
  }

  test("ignores reserved indices beyond the effective platform range") {
    withManager(3, 3) { f =>
      f.register(0, 1, 2)
      f.manager.cluster = f.manager.cluster.copy(reservedWorkerIndices = Seq(100))
      f.manager.tick()
      assert(f.manager.operations.isEmpty)
      assert(f.meta.lastScaleOperation == null)
    }
  }

  test("a replacement manager resumes the last operation after fresh worker observations") {
    withManager(3, 5) { f =>
      f.register(0, 1, 2)
      f.manager.tick()
      val replacement = new TestScaleManager(f.conf, f.manager.platform, 5)
      replacement.init(f.meta)
      try {
        replacement.tick()
        f.publishMetrics()
        replacement.outcome = InProgress
        replacement.tick()
        assert(replacement.polls == 1)
        assert(replacement.operations.isEmpty)
        replacement.outcome = Succeeded
        replacement.tick()
        assert(f.meta.lastScaleOperation.getRight.isFinished)
      } finally {
        replacement.stop()
      }
    }
  }

  test("keeps one thousand replicas until the selected quarter finishes draining") {
    withManager(1000, 750) { f =>
      f.register((0 until 1000): _*)
      f.manager.tick()
      assert(f.manager.operations.isEmpty)
      assert((0 until 750).forall(index => f.event(index).isEmpty))
      assert((750 until 1000).forall(index =>
        f.event(index).contains(WorkerEventType.DecommissionThenIdle)))
      (750 until 1000).foreach(f.heartbeat(_, State.Idle))
      f.manager.tick()
      assert(f.manager.cluster.expectedWorkerIndices == (0 until 750))
      assert(f.manager.operations.last.specWorkerCnt == 750)
      assert((0 until 750).forall(index =>
        f.worker(index).getWorkerStatus.getState == State.Normal))
    }
  }

  test("reconciles repeated sparse-ordinal changes across one thousand logical workers") {
    withManager(1000, 1000) { f =>
      f.manager.cluster = f.manager.cluster.copy(reservedWorkerIndices = Seq(1, 7, 63, 511))
      f.register(f.manager.cluster.expectedWorkerIndices: _*)
      val random = new scala.util.Random(13L)
      val targets = Seq(400, 800, 1, 1000) ++ Seq.fill(40)(1 + random.nextInt(1000))
      targets.foreach { target =>
        val oldIndices = f.manager.cluster.expectedWorkerIndices.toSet
        f.manager.target = target
        f.manager.tick()
        if (target < oldIndices.size) {
          assert(f.manager.cluster.expectedWorkerIndices.toSet == oldIndices)
          val draining = oldIndices.filter(index =>
            f.event(index).contains(WorkerEventType.DecommissionThenIdle))
          assert(draining.size == oldIndices.size - target)
          draining.foreach(f.heartbeat(_, State.Idle))
          f.manager.tick()
          val removed = oldIndices -- f.manager.cluster.expectedWorkerIndices.toSet
          assert(removed == draining)
        } else {
          assert(oldIndices.subsetOf(f.manager.cluster.expectedWorkerIndices.toSet))
        }
        val newIndices = f.manager.cluster.expectedWorkerIndices.toSet
        assert(newIndices.size == target)
        (oldIndices -- newIndices).foreach(index =>
          f.meta.updateWorkerLostMeta(s"workers-$index", 1, 2, 3, 4))
        f.register((newIndices -- oldIndices).toSeq: _*)
        f.publishMetrics()
        f.manager.tick()
        assert(f.meta.workersMap.size() == target)
        assert(newIndices.forall(index =>
          f.worker(index).getWorkerStatus.getState == State.Normal))
      }
    }
  }

  test("a new leader cancels a disabled pending expansion before planning a scale-down") {
    withManager(3, 4) { f =>
      f.register(0, 1, 2)
      val (meta, raft) = f.startHa()
      f.interruptSubmission(meta)
      f.conf.set(AUTO_SCALE_UP_ENABLED, false)
      f.withNewLeader(meta, raft) { next =>
        next.calculator = None
        next.target = 2
        next.tick()
        assert(!meta.getScaleCheckpoint.hasPending)
        next.tick()
        assert(Option(meta.workerEventInfos.get(f.workerId(2)))
          .exists(_.getEventType == WorkerEventType.DecommissionThenIdle))
        f.heartbeat(2, State.Idle, meta)
        next.tick()
        assert(next.operations.map(_.specWorkerCnt).toSeq == Seq(2))
      }
    }
  }

  test("a new leader honors the current worker count cap before retrying an expansion") {
    withManager(3, 4) { f =>
      f.useCalculator(f.manager)
      f.conf.set(SCALE_WORKER_NUMBER_MIN, 1).set(SCALE_WORKER_NUMBER_MAX, 4)
      f.register(0, 1, 2)
      val (meta, raft) = f.startHa(0)
      f.interruptSubmission(meta)
      f.conf.set(SCALE_WORKER_NUMBER_MAX, 3)
      f.withNewLeader(meta, raft) { next =>
        next.tick()
        assert(next.operations.isEmpty)
        assert(!meta.getScaleCheckpoint.hasPending)
        assert(meta.getScaleCheckpoint.getAccountedExclWorkerCnt == 0)
        f.conf.set(SCALE_WORKER_NUMBER_MAX, 4)
        next.tick()
        assert(next.operations.map(_.specWorkerCnt).toSeq == Seq(4))
      }
    }
  }

  test("a new leader drains a worker that registered before a pending removal") {
    withManager(3, 2, liveWorkerIndices = Some(Set(0, 1))) { f =>
      f.register(0, 1)
      val (meta, raft) = f.startHa()
      f.interruptSubmission(meta)
      f.registerIn(meta, 2)
      f.withNewLeader(meta, raft) { next =>
        next.calculator = None
        next.tick()
        assert(next.operations.isEmpty)
        assert(!meta.getScaleCheckpoint.hasPending)
        next.tick()
        assert(Option(meta.workerEventInfos.get(f.workerId(2)))
          .exists(_.getEventType == WorkerEventType.DecommissionThenIdle))
        f.heartbeat(2, State.Idle, meta)
        next.tick()
        assert(next.operations.map(_.specWorkerCnt).toSeq == Seq(2))
      }
    }
  }

  test("expanding a workload admits registrations during the platform update") {
    withManager(2, 3) { f =>
      f.register(0, 1)
      f.manager.beforePlatformUpdate = () => {
        f.register(2, 3, -1)
        assert(Seq(2, 3, -1).forall(i => f.meta.availableWorkers.contains(f.workerId(i))))
      }
      f.manager.tick()
      assert(f.manager.cluster.specWorkerCnt == 3)
      f.manager.outcome = InProgress
      f.manager.tick()
      assert(Seq(2, 3, -1).forall(i => f.meta.availableWorkers.contains(f.workerId(i))))
    }
  }

  test(
    "a removal blocks a new IP registered with the departing ordinal and admits static workers") {
    withManager(3, 2, liveWorkerIndices = Some(Set(0, 1))) { f =>
      f.register(0, 1, -1)
      val departing = new WorkerInfo("192.0.2.32", 1, 2, 3, 4)
      val unmanaged = new WorkerInfo("workers-2", 1, 2, 3, 4)
      f.manager.beforePlatformUpdate = () => {
        assert(f.meta.getScaleCheckpoint.getPending.getRemovesWorkerIndices)
        f.registerIn(f.meta, departing, 2)
        f.registerIn(f.meta, unmanaged, -1)
        assert(f.meta.workersMap.containsKey(departing.toUniqueId))
        assert(!f.meta.availableWorkers.contains(departing))
        assert(f.meta.availableWorkers.contains(unmanaged))
        assert(Seq(0, 1, -1).forall(i => f.meta.availableWorkers.contains(f.workerId(i))))
      }
      f.manager.tick()
      assert(f.manager.cluster.specWorkerCnt == 2)
    }
  }

  Seq(true, false).foreach { changesTermDuringWrite =>
    test(
      s"a stale removal restricts admission until its clearing CAS commits, term changes=$changesTermDuringWrite") {
      withManager(3, 2, liveWorkerIndices = Some(Set(0, 1))) { f =>
        f.register(0, 1)
        val (meta, raft) = f.startHa()
        f.interruptSubmission(meta)
        f.withNewLeader(meta, raft) { next =>
          f.registerIn(meta, 2)
          assert(!meta.availableWorkers.contains(f.workerId(2)))
          next.calculator = None
          next.target = 3
          var observedClear = false
          f.beforeCheckpointApply = request => {
            assert(!request.getCompareAndSetScaleCheckpointRequest.getCheckpoint.hasPending)
            observedClear = true
            assert(!meta.availableWorkers.contains(f.workerId(2)))
            if (changesTermDuringWrite) when(raft.getReadyLeaderTerm).thenReturn(3L)
          }
          next.tick()
          assert(observedClear)
          assert(meta.getScaleCheckpoint.hasPending == changesTermDuringWrite)
          assert(meta.availableWorkers.contains(f.workerId(2)) == !changesTermDuringWrite)
          assert(next.operations.isEmpty)
        }
      }
    }
  }

  test("losing leadership during a platform read preserves pending removal admission") {
    withManager(3, 2, liveWorkerIndices = Some(Set(0, 1))) { f =>
      f.register(0, 1)
      val (meta, raft) = f.startHa()
      f.manager.beforePlatformUpdate = () => f.registerIn(meta, 2)
      f.manager.tick()
      assert(!meta.availableWorkers.contains(f.workerId(2)))
      f.manager.outcome = InProgress
      f.manager.onRead = () => when(raft.isLeader).thenReturn(false)
      f.manager.tick()
      assert(!meta.availableWorkers.contains(f.workerId(2)))
      assert(meta.getScaleCheckpoint.hasPending)
    }
  }

  Seq(PbScaleType.SCALE_DOWN, PbScaleType.SCALE_UP).foreach { direction =>
    test(s"a submitted $direction removal protects its ordinal throughout leader warmup") {
      withManager(3, 2, liveWorkerIndices = Some(Set(0, 1))) { f =>
        f.register(0, 1)
        val (meta, raft) = f.startHa()
        if (direction == PbScaleType.SCALE_UP) {
          val before = f.manager.cluster
          val operation = ScaleOperation(
            2,
            Seq.empty,
            Seq.empty,
            Seq.empty,
            direction,
            f.manager.now)
          val pending = PbPendingScaleOperation.newBuilder()
            .setOperation(operation.toPb)
            .setOperationId("legacy-removal")
            .setPlatformVersion(before.platformVersion)
            .setRemovesWorkerIndices(true)
          val state = meta.getScaleCheckpoint
          assert(meta.handleCompareAndSetScaleCheckpoint(
            raft.getReadyLeaderTerm,
            state.getRevision,
            state.toBuilder.setWorkloadUid(before.workloadUid).setPending(pending).build()))
          f.manager.platform.update(before, operation)
        } else {
          f.manager.tick()
          assert(f.manager.operations.last.scaleType == direction)
        }
        assert(f.manager.cluster.specWorkerCnt == 2)
        assert(meta.getScaleCheckpoint.getPending.getOperationId.nonEmpty)
        f.registerIn(meta, 2)
        assert(!meta.availableWorkers.contains(f.workerId(2)))
        when(raft.getWorkerTimeoutDeadline).thenReturn(f.manager.now + 10000)
        f.withNewLeader(meta, raft) { next =>
          assert(!meta.availableWorkers.contains(f.workerId(2)))
          f.registerIn(meta, -1)
          next.tick()
          assert(next.reads == 0 && next.polls == 0)
          assert(!meta.availableWorkers.contains(f.workerId(2)))
          assert(meta.availableWorkers.contains(f.workerId(-1)))
          assert(meta.getScaleCheckpoint.hasPending)
          when(raft.getWorkerTimeoutDeadline).thenReturn(0L)
          next.calculator = None
          next.outcome = InProgress
          next.tick()
          assert(!meta.availableWorkers.contains(f.workerId(2)))
          next.outcome = Succeeded
          next.tick()
          assert(!meta.getScaleCheckpoint.hasPending)
          assert(!meta.availableWorkers.contains(f.workerId(2)))
        }
      }
    }
  }

  Seq("completed", "terminated", "rejected", "disabled", "cancelled").foreach { outcome =>
    test(s"slot admission for a late registration after a platform removal is $outcome") {
      withManager(3, 2, liveWorkerIndices = Some(Set(0, 1))) { f =>
        f.register(0, 1)
        val meta = f.meta
        var lateWorkerWasAvailable = true
        f.manager.beforePlatformUpdate = () => {
          f.registerIn(meta, 2)
          lateWorkerWasAvailable = meta.availableWorkers.contains(f.workerId(2))
          if (outcome == "rejected") throw new AccessDeniedException("rejected")
          if (outcome == "disabled" || outcome == "cancelled") {
            throw new IOException("unknown patch outcome")
          }
        }
        f.manager.tick()
        assert(!lateWorkerWasAvailable)
        f.manager.beforePlatformUpdate = () => ()
        outcome match {
          case "completed" =>
            assert(!meta.availableWorkers.contains(f.workerId(2)))
            f.manager.outcome = InProgress
            f.manager.tick()
            assert(!meta.availableWorkers.contains(f.workerId(2)))
            f.manager.outcome = Succeeded
            f.manager.tick()
          case "terminated" =>
            assert(f.manager.cluster.specWorkerCnt == 2)
            f.manager.outcome = Terminated
            f.manager.tick()
            assert(meta.lastScaleOperation.getRight.isFinished)
          case "rejected" =>
            assert(f.manager.cluster.specWorkerCnt == 3)
            assert(!meta.getScaleCheckpoint.hasPending)
            assert(!meta.availableWorkers.contains(f.workerId(2)))
            f.manager.target = 3
            f.manager.tick()
          case "disabled" =>
            f.conf.set(AUTO_SCALE_DOWN_ENABLED, false).set(AUTO_SCALE_UP_ENABLED, false)
            f.manager.tick()
          case "cancelled" =>
            f.manager.target = 3
            f.manager.tick()
        }
        assert(!meta.getScaleCheckpoint.hasPending)
        val removed = outcome == "completed" || outcome == "terminated"
        assert(meta.availableWorkers.contains(f.workerId(2)) == !removed)
      }
    }
  }

  test("a rejected removal keeps the late Worker unavailable after an external resize") {
    withManager(3, 2, liveWorkerIndices = Some(Set(0, 1))) { f =>
      f.register(0, 1)
      f.manager.beforePlatformUpdate = () => {
        f.manager.cluster = f.manager.cluster.copy(specWorkerCnt = 2, platformVersion = "external")
        f.register(2)
      }

      f.manager.tick()
      assert(f.manager.platform.conflicts == 1)
      assert(!f.meta.getScaleCheckpoint.hasPending)
      assert(!f.meta.getScaleCheckpoint.hasLastOperation)
      assert(!f.meta.availableWorkers.contains(f.workerId(2)))
      assert(f.meta.availableWorkers.contains(f.workerId(0)))
      assert(f.meta.availableWorkers.contains(f.workerId(1)))

      f.manager.tick()
      assert(!f.meta.availableWorkers.contains(f.workerId(2)))
    }
  }

  test("a terminated removal retains its admission restriction until the workload settles") {
    withManager(3, 2, liveWorkerIndices = Some(Set(0, 1))) { f =>
      f.register(0, 1)
      f.manager.tick()
      f.manager.cluster = f.manager.cluster.copy(specWorkerCnt = 3, isInRunningStatus = false)
      f.manager.outcome = Terminated
      f.conf.set(AUTO_SCALE_DOWN_ENABLED, false).set(AUTO_SCALE_UP_ENABLED, false)
      f.manager.tick()

      assert(!f.meta.getScaleCheckpoint.hasPending)
      f.register(2)
      assert(!f.meta.availableWorkers.contains(f.workerId(2)))

      f.manager.cluster = f.manager.cluster.copy(isInRunningStatus = true)
      f.manager.tick()
      assert(f.meta.availableWorkers.contains(f.workerId(2)))
    }
  }

  test("disabled scaling confirms a submitted removal without readmitting its ordinal") {
    withManager(3, 2, liveWorkerIndices = Some(Set(0, 1))) { f =>
      f.register(0, 1)
      f.manager.tick()
      assert(f.meta.getScaleCheckpoint.getPending.getOperationId.nonEmpty)
      f.conf.set(AUTO_SCALE_DOWN_ENABLED, false).set(AUTO_SCALE_UP_ENABLED, false)
      f.register(2)
      f.manager.outcome = InProgress
      f.manager.tick()
      assert(f.meta.getScaleCheckpoint.hasPending)
      assert(!f.meta.availableWorkers.contains(f.workerId(2)))
      f.manager.outcome = Succeeded
      f.manager.tick()
      assert(!f.meta.getScaleCheckpoint.hasPending)
      assert(!f.meta.availableWorkers.contains(f.workerId(2)))
      assert(f.manager.operations.size == 1)
    }
  }

  test("a confirmed removal blocks new addresses until a later expansion is confirmed") {
    withManager(3, 2, liveWorkerIndices = Some(Set(0, 1))) { f =>
      f.register(0, 1, -1)
      f.manager.tick()
      f.manager.tick()
      assert(!f.meta.getScaleCheckpoint.hasPending)
      val replacement = new WorkerInfo("new-pod-ip", 1, 2, 3, 4)
      f.registerIn(f.meta, replacement, 2)
      assert(!f.meta.availableWorkers.contains(replacement))
      assert(f.meta.availableWorkers.contains(f.workerId(-1)))

      f.manager.target = 3
      f.manager.tick()
      assert(f.meta.getScaleCheckpoint.hasPending)
      assert(!f.meta.availableWorkers.contains(replacement))
      f.manager.tick()
      assert(!f.meta.getScaleCheckpoint.hasPending)
      assert(f.meta.availableWorkers.contains(replacement))
      assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(2, 3))
    }
  }

  test("a disabled scaler refreshes confirmed membership from a settled platform change") {
    withManager(3, 2, liveWorkerIndices = Some(Set(0, 1))) { f =>
      f.register(0, 1)
      f.manager.tick()
      f.manager.tick()
      f.register(2)
      f.meta.workerStats.get(f.worker(2)).set(null)
      f.conf.set(AUTO_SCALE_DOWN_ENABLED, false).set(AUTO_SCALE_UP_ENABLED, false)
      assert(!f.meta.availableWorkers.contains(f.workerId(2)))

      f.manager.cluster = f.manager.cluster.copy(
        specWorkerCnt = 3,
        isInRunningStatus = false,
        platformVersion = "manual-expansion")
      f.manager.tick()
      assert(!f.meta.availableWorkers.contains(f.workerId(2)))

      f.manager.cluster = f.manager.cluster.copy(isInRunningStatus = true)
      f.manager.tick()
      assert(f.meta.availableWorkers.contains(f.workerId(2)))
      assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(2))

      f.manager.cluster = f.manager.cluster.copy(workloadUid = "replacement")
      f.manager.tick()
      val replaced = f.meta.getScaleCheckpoint
      assert(replaced.getWorkloadUid == "replacement")
      assert(replaced.getConfirmedWorkerMembership.getWorkerIndicesList.asScala.toSeq ==
        Seq(0, 1, 2))
    }
  }

  Seq(true, false).foreach { running =>
    test(s"workload replacement preserves confirmed slot admission, running=$running") {
      withManager(3, 2, liveWorkerIndices = Some(Set(0, 1))) { f =>
        f.register(0, 1)
        f.manager.tick()
        f.manager.tick()
        val before = f.meta.getScaleCheckpoint
        assert(before.hasConfirmedWorkerMembership && !before.hasPending)

        f.conf.set(AUTO_SCALE_DOWN_ENABLED, false).set(AUTO_SCALE_UP_ENABLED, false)
        f.manager.cluster = f.manager.cluster.copy(
          workloadUid = "replacement",
          platformVersion = "new",
          isInRunningStatus = running)
        f.manager.tick()
        val replaced = f.meta.getScaleCheckpoint
        assert(replaced.getWorkloadUid == "replacement")
        assert(replaced.getRevision == before.getRevision + 1)
        assert(replaced.getConfirmedWorkerMembership.getWorkerIndicesList.asScala.toSeq ==
          Seq(0, 1))
        f.register(2)
        assert(!f.meta.availableWorkers.contains(f.workerId(2)))

        if (!running) {
          f.manager.cluster = f.manager.cluster.copy(specWorkerCnt = 3)
          f.manager.tick()
          assert(!f.meta.availableWorkers.contains(f.workerId(2)))
          f.manager.cluster = f.manager.cluster.copy(isInRunningStatus = true)
          f.manager.tick()
          assert(f.meta.availableWorkers.contains(f.workerId(2)))
        }
      }
    }
  }

  test("an unsettled replacement preserves the intersection of confirmed and pending membership") {
    withManager(4, 3, liveWorkerIndices = Some(Set(0, 1, 2))) { f =>
      f.register(0, 1, 2)
      f.manager.tick()
      f.manager.tick()
      assert(f.meta.getScaleCheckpoint.hasConfirmedWorkerMembership)

      f.manager.target = 2
      f.heartbeat(1, State.Idle)
      f.manager.tick()
      assert(f.meta.getScaleCheckpoint.getPending.getRemovesWorkerIndices)
      f.register(3)
      assert(!f.meta.availableWorkers.contains(f.workerId(3)))

      f.conf.set(AUTO_SCALE_DOWN_ENABLED, false).set(AUTO_SCALE_UP_ENABLED, false)
      f.manager.cluster = f.manager.cluster.copy(
        workloadUid = "replacement",
        platformVersion = "new",
        specWorkerCnt = 4,
        reservedWorkerIndices = Seq.empty,
        isInRunningStatus = false)
      f.manager.tick()
      val replaced = f.meta.getScaleCheckpoint
      assert(!replaced.hasPending)
      assert(replaced.getConfirmedWorkerMembership.getWorkerIndicesList.asScala.toSeq == Seq(0, 2))
      assert(!f.meta.availableWorkers.contains(f.workerId(3)))
    }
  }

  test("a rejected retry clears pending after fencing the previous submission") {
    withManager(3, 2, liveWorkerIndices = Some(Set(0, 1))) { f =>
      f.register(0, 1)
      f.manager.beforePlatformUpdate = () => throw new IOException("unknown patch outcome")
      f.manager.tick()
      assert(f.meta.getScaleCheckpoint.hasPending)

      f.manager.beforePlatformUpdate = () => throw new AccessDeniedException("retry rejected")
      f.manager.tick()
      assert(!f.meta.getScaleCheckpoint.hasPending)
      assert(f.manager.cluster.platformVersion != "0")
      f.register(2)
      assert(f.meta.availableWorkers.contains(f.workerId(2)))
    }
  }

  test("a rejected retry retains admission when the earlier submission wins the race") {
    withManager(3, 2, liveWorkerIndices = Some(Set(0, 1))) { f =>
      f.register(0, 1)
      val (meta, raft) = f.startHa()
      val observed = f.manager.cluster
      f.interruptSubmission(meta)
      val pending = meta.getScaleCheckpoint.getPending

      f.withNewLeader(meta, raft) { next =>
        next.calculator = None
        next.beforePlatformUpdate = () => {
          next.platform.update(observed, ScaleOperation.fromPb(pending.getOperation))
          next.cluster = next.cluster.copy(isInRunningStatus = false)
          f.registerIn(meta, 2)
        }
        next.tick()
        assert(next.platform.conflicts >= 1)
        assert(meta.getScaleCheckpoint.getPending == pending)
        assert(!meta.availableWorkers.contains(f.workerId(2)))

        next.cluster = next.cluster.copy(isInRunningStatus = true)
        next.tick()
        assert(!meta.getScaleCheckpoint.hasPending)
        assert(!meta.availableWorkers.contains(f.workerId(2)))
      }
    }
  }

  test("waits for overlapping registrations to resolve before recommissioning workers") {
    withManager(3, 2) { f =>
      f.register(0, 1, 2)
      f.registerIn(f.meta, new WorkerInfo("workers-0", 1, 5, 6, 7), 0)
      f.publishMetrics()
      Seq(0, 1, 2).foreach(f.heartbeat(_, State.Idle))
      assert(f.meta.workersMap.size() == 4)
      f.manager.tick()
      assert(f.manager.cluster.specWorkerCnt == 3)
      assert(f.manager.operations.isEmpty)
      assert(f.meta.workerEventInfos.isEmpty)
    }
  }

  Seq("none", "manual", "automatic").foreach { exclusion =>
    test(s"an in-flight recommission has exclusion source $exclusion") {
      withManager(4, 4) { f =>
        f.useCalculator(f.manager)
        f.conf.set(SCALE_WORKER_NUMBER_MIN, 1)
        f.register(0, 1, 2, 3)
        val response = f.meta.handleAutoscalerWorkerEvent(
          WorkerEventType.DecommissionThenIdle_VALUE,
          Seq(f.worker(3)).asJava,
          MasterClient.genRequestId(),
          -1L)
        assert(response.getSuccess && response.getStatus == Status.OK)
        f.heartbeat(3, State.InDecommissionThenIdle)
        f.meta.excludedWorkers.remove(f.worker(3))
        f.manager.tick()
        assert(f.event(3).contains(WorkerEventType.Recommission))
        assert(f.manager.operations.isEmpty)
        exclusion match {
          case "none" =>
          case "manual" => f.meta.manuallyExcludedWorkers.add(f.worker(3))
          case "automatic" => f.meta.excludedWorkers.add(f.worker(3))
        }
        f.manager.tick()
        val expected = if (exclusion == "none") Seq.empty else Seq(5)
        assert(f.manager.operations.map(_.specWorkerCnt).toSeq == expected)
      }
    }
  }

  test("a same-address restart requires an Idle heartbeat from the new registration") {
    withManager(3, 2) { f =>
      f.register(0, 1)
      val w = f.workerId(2)
      def register(id: String): Unit =
        f.meta.updateRegisterWorkerMeta(
          w.host,
          1,
          2,
          3,
          4,
          5,
          "/rack",
          Collections.emptyMap[String, DiskInfo](),
          2,
          id)
      def idle(id: String): Unit =
        f.meta.updateWorkerHeartbeatMeta(
          w.host,
          1,
          2,
          3,
          4,
          Collections.emptyMap[String, DiskInfo](),
          f.manager.now,
          new WorkerStatus(State.Idle_VALUE, f.manager.now),
          false,
          id)

      register("old")
      idle("old")
      register("new")
      idle("old")
      assert(f.worker(2).getWorkerStatus.getState == State.Normal)
      assert(f.meta.prepareWorkerStatsUpdate(w) == null)
      f.manager.tick()
      assert(f.manager.operations.isEmpty)
      idle("new")
      assert(f.worker(2).getWorkerStatus.getState == State.Idle)
      f.manager.tick()
      assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(2))

      val path = Files.createTempFile("scale-registration", ".pb")
      try {
        f.meta.writeMetaInfoToFile(path.toFile)
        f.meta.restoreMetaFromFile(path.toFile)
        assert(f.worker(2).registrationId == "new")
        assert(f.worker(2).getWorkerStatus.getState == State.Idle)
        assert(f.meta.workersMap.containsKey(w.toUniqueId))
      } finally {
        Files.deleteIfExists(path)
      }
    }
  }

  test("a new ready term requires fresh samples even when the cached role stays leader") {
    withManager(3, 4) { f =>
      f.register(0, 1, 2)
      val (meta, raft) = f.startHa()
      val stale = meta.prepareWorkerStatsUpdate(f.worker(2))
      val sample = stale.get()
      when(raft.getReadyLeaderTerm).thenReturn(2L)
      when(raft.getWorkerTimeoutDeadline).thenReturn(f.manager.now + 100)
      f.manager.tick()
      stale.set(sample)
      assert(meta.workerStats.values().asScala.forall(_.get() == null))
      f.manager.now += 100
      f.manager.tick()
      assert(f.manager.operations.isEmpty)
      f.publishMetrics(meta)
      f.manager.tick()
      assert(f.manager.operations.map(_.specWorkerCnt).toSeq == Seq(4))
    }
  }

  test("a heartbeat acknowledges only the event whose final state it observed") {
    withManager(1, 1) { f =>
      f.register(0)
      val workers = Seq(f.worker(0)).asJava
      def enqueue(event: WorkerEventType): Unit = {
        assert(f.meta.handleAutoscalerWorkerEvent(
          event.getNumber,
          workers,
          MasterClient.genRequestId(),
          -1L).getStatus == Status.OK)
      }

      enqueue(WorkerEventType.DecommissionThenIdle)
      f.heartbeatWithEventUpdate(0, State.Idle) {
        enqueue(WorkerEventType.Recommission)
      }
      assert(f.event(0).contains(WorkerEventType.Recommission))
      f.heartbeat(0, State.Normal)
      assert(f.event(0).isEmpty)
    }
  }

  test("a superseded Normal acknowledgement preserves decommission tracking") {
    withManager(1, 1) { f =>
      f.register(0)
      val worker = f.worker(0)
      val workers = Seq(worker).asJava
      f.meta.handleReportWorkerDecommission(workers, MasterClient.genRequestId())
      f.heartbeat(0, State.Idle)
      assert(f.meta.handleAutoscalerWorkerEvent(
        WorkerEventType.Recommission_VALUE,
        workers,
        MasterClient.genRequestId(),
        -1L).getStatus == Status.OK)

      f.heartbeatWithEventUpdate(0, State.Normal) {
        assert(f.meta.handleWorkerEvent(
          WorkerEventType.Decommission_VALUE,
          workers,
          MasterClient.genRequestId()).getSuccess)
      }
      assert(f.meta.decommissionWorkers.contains(worker))
      assert(f.event(0).contains(WorkerEventType.Decommission))
    }
  }

  private def withManager(
      spec: Int,
      target: Int,
      liveWorkerIndices: Option[Set[Int]] = None)(testBody: Fixture => Unit): Unit = {
    val fixture = new Fixture(spec, target, liveWorkerIndices)
    try {
      testBody(fixture)
    } finally {
      fixture.manager.stop()
      fixture.metrics.destroy()
      assert(fixture.metrics.metricsCleaner.awaitTermination(5, TimeUnit.SECONDS))
      fixture.resolver.stop()
    }
  }

  private class Fixture(spec: Int, target: Int, liveWorkerIndices: Option[Set[Int]]) {
    val conf = new CelebornConf(false)
      .set(AUTO_SCALE_UP_ENABLED.key, "true")
      .set(AUTO_SCALE_DOWN_ENABLED.key, "true")
      .set(SCALE_UP_STABILIZATION_WINDOW_INTERVAL.key, "0s")
      .set(SCALE_DOWN_STABILIZATION_WINDOW_INTERVAL.key, "0s")
    val resolver = new CelebornRackResolver(conf)
    val metrics = new ApplicationMetricsSource(conf)
    val meta = new SingleMasterMetaManager(mock[RpcEnv], conf, resolver, metrics)
    val manager = new TestScaleManager(
      conf,
      new TestPlatform(ClusterInfo(
        spec,
        Seq.empty,
        true,
        "workers",
        "0",
        liveWorkerIndices = liveWorkerIndices)),
      target)
    manager.init(meta)
    manager.tick()

    def useCalculator(manager: TestScaleManager): Unit = {
      conf.set(SCALE_WORKER_NUMBER_MIN_ALIGN_ENABLED, true)
        .set(SCALE_UP_MEMORY_PRESSURE_RATIO, 1.0)
        .set(SCALE_UP_SYSTEM_LOAD_RATIO, 1.0)
        .set(SCALE_UP_DISK_RATIO, 1.0)
      manager.calculator = Some(new SpecWorkerCntCalculator(conf))
    }

    var beforeCheckpointApply: PbMetaRequest => Unit = (_: PbMetaRequest) => ()

    def recordOperation(id: String, operation: ScaleOperation): Unit = {
      val previous = meta.getScaleCheckpoint
      val next = previous.toBuilder.setLastOperation(
        PbScaleOperationRequest.newBuilder().setOperationId(id).setScaleOperation(operation.toPb))
      assert(meta.handleCompareAndSetScaleCheckpoint(-1L, previous.getRevision, next.build()))
    }

    def startHa(excluded: Int*): (HAMasterMetaManager, HARaftServer) = {
      conf.set("celeborn.master.ha.heartbeat.batch.enabled", "false")
      val replica = new HAMasterMetaManager(mock[RpcEnv], conf, resolver, metrics)
      val raft = mock[HARaftServer]
      val handler = new MetaHandler(replica)
      org.mockito.Mockito.when(raft.submitMetaRequest(ArgumentMatchers.any(classOf[PbMetaRequest])))
        .thenAnswer((call: InvocationOnMock) => {
          val request = call.getArgument[PbMetaRequest](0)
          beforeCheckpointApply(request)
          ResourceResponse.parseFrom(handler.handleWriteRequest(request, raft.getReadyLeaderTerm)
            .toByteArray)
        })
      org.mockito.Mockito.when(raft.submitRequest(ArgumentMatchers.any(classOf[ResourceRequest])))
        .thenAnswer((call: InvocationOnMock) => {
          val request = PbMetaRequest.parseFrom(call.getArgument[ResourceRequest](0).toByteArray)
          ResourceResponse.parseFrom(handler.handleWriteRequest(request, raft.getReadyLeaderTerm)
            .toByteArray)
        })
      replica.setRatisServer(raft)
      when(raft.isLeader).thenReturn(true)
      when(raft.getLeaderVersion).thenReturn(1L)
      when(raft.getReadyLeaderTerm).thenReturn(1L)
      replica.workersMap.putAll(meta.workersMap)
      replica.workerStats.putAll(meta.workerStats)
      excluded.foreach(index => replica.manuallyExcludedWorkers.add(worker(index)))
      manager.init(replica)
      manager.tick()
      publishMetrics(replica)
      (replica, raft)
    }

    def interruptSubmission(meta: HAMasterMetaManager): Unit = {
      val before = manager.cluster
      manager.beforePlatformUpdate = () => throw new IOException("unknown patch outcome")
      manager.tick()
      assert(manager.operations.isEmpty)
      assert(manager.cluster == before)
      assert(meta.getScaleCheckpoint.hasPending)
      assert(meta.getScaleCheckpoint.getPending.getOperationId.isEmpty)
    }

    def withNewLeader(meta: HAMasterMetaManager, raft: HARaftServer)(
        body: TestScaleManager => Unit): Unit = {
      when(raft.isLeader).thenReturn(true)
      when(raft.getLeaderVersion).thenReturn(2L)
      when(raft.getReadyLeaderTerm).thenReturn(2L)
      val replacement = new TestScaleManager(conf, manager.platform, manager.target)
      try {
        useCalculator(replacement)
        replacement.init(meta)
        replacement.tick()
        assert(meta.workerStats.values().asScala.forall(_.get() == null))
        publishMetrics(meta)
        body(replacement)
      } finally {
        replacement.stop()
      }
    }

    def workerId(index: Int): WorkerInfo = new WorkerInfo(s"workers-$index", 1, 2, 3, 4)

    def register(indices: Int*): Unit = indices.foreach(registerIn(meta, _))

    def registerIn(manager: AbstractMetaManager, index: Int): Unit =
      registerIn(manager, workerId(index), math.max(-1, index))

    def registerIn(manager: AbstractMetaManager, worker: WorkerInfo, index: Int): Unit = {
      manager.updateRegisterWorkerMeta(
        worker.host,
        worker.rpcPort,
        worker.pushPort,
        worker.fetchPort,
        worker.replicatePort,
        -1,
        null,
        Collections.emptyMap[String, DiskInfo](),
        index)
      manager.prepareWorkerStatsUpdate(worker).set(WorkerStats(Map(
        WorkerStats.MemoryPressureRatio -> 0.4,
        WorkerStats.LastMinuteSystemLoadRatio -> 0.4,
        WorkerStats.DiskUsedRatio -> 0.4)))
    }

    def publishMetrics(
        metaManager: AbstractMetaManager = meta): Unit = {
      metaManager.workerStats.values().asScala.foreach(_.set(WorkerStats(Map(
        WorkerStats.MemoryPressureRatio -> 0.4,
        WorkerStats.LastMinuteSystemLoadRatio -> 0.4,
        WorkerStats.DiskUsedRatio -> 0.4))))
    }

    def worker(index: Int): WorkerInfo =
      meta.workersMap.get(workerId(index).toUniqueId)

    def event(index: Int): Option[WorkerEventType] =
      Option(meta.workerEventInfos.get(worker(index))).map(_.getEventType)

    def heartbeatWithEventUpdate(index: Int, state: State)(updateEvent: => Unit): Unit = {
      val status = new WorkerStatus(state.getNumber, manager.now) {
        private var firstRead = true

        override def getState: State = {
          if (firstRead) {
            firstRead = false
            assert(Thread.holdsLock(meta.workersMap))
            updateEvent
          }
          super.getState
        }
      }
      heartbeat(index, status, meta)
    }

    def heartbeat(index: Int, state: State, metaManager: AbstractMetaManager = meta): Unit =
      heartbeat(index, new WorkerStatus(state.getNumber, manager.now), metaManager)

    private def heartbeat(
        index: Int,
        status: WorkerStatus,
        metaManager: AbstractMetaManager): Unit = {
      val w = workerId(index)
      metaManager.updateWorkerHeartbeatMeta(
        w.host,
        w.rpcPort,
        w.pushPort,
        w.fetchPort,
        w.replicatePort,
        Collections.emptyMap[String, DiskInfo](),
        manager.now,
        status,
        false)
    }
  }

  private class TestPlatform(var info: ClusterInfo) {
    private var version = 0
    var conflicts = 0

    def update(expected: ClusterInfo, operation: ScaleOperation): Unit = {
      info = info.copy(
        specWorkerCnt = operation.specWorkerCnt,
        reservedWorkerIndices = operation.reservedWorkerIndices,
        platformVersion = nextVersion(expected))
    }

    def fence(expected: ClusterInfo): Boolean = {
      try {
        info = info.copy(platformVersion = nextVersion(expected))
        true
      } catch {
        case _: AccessDeniedException => false
      }
    }

    private def nextVersion(expected: ClusterInfo): String = {
      if (info.workloadUid != expected.workloadUid ||
        info.platformVersion != expected.platformVersion) {
        conflicts += 1
        throw new AccessDeniedException("platform version changed")
      }
      version += 1
      version.toString
    }
  }

  private class TestScaleManager(
      conf: CelebornConf,
      val platform: TestPlatform,
      var target: Int) extends BaseK8sScaleManager(conf) {
    val operations = new ArrayBuffer[ScaleOperation]
    var now = 1000000L
    var reads = 0
    val polledOperationIds = new ArrayBuffer[String]
    var newExclusions = 0
    val exclusionDeltas = new ArrayBuffer[Int]
    var onCalculate: () => Unit = () => ()
    var onRead: () => Unit = () => ()
    var applyPlatformUpdate: (ClusterInfo, ScaleOperation) => Unit = platform.update
    var beforePlatformUpdate: () => Unit = () => ()
    var afterPlatformUpdate: () => Unit = () => ()
    var unconfirmedOutcome = Option.empty[PendingScaleOutcome]
    var cancelPlatformUpdate: ClusterInfo => Boolean = platform.fence
    var accountedExclusions = Option.empty[Int]
    var calculator = Option.empty[SpecWorkerCntCalculator]
    var workerScalePlan = Option.empty[ScaleOperation]
    var operationId = Option.empty[String]
    var outcome: PendingScaleOutcome = Succeeded

    def cluster: ClusterInfo = platform.info
    def cluster_=(value: ClusterInfo): Unit = platform.info = value
    def tick(): Unit = checkScale()
    def polls: Int = polledOperationIds.size

    override protected def currentTimeMillis: Long = now
    override protected def getCurrentClusterInfo(): ClusterInfo = {
      reads += 1
      onRead()
      cluster
    }
    override protected def submitScaleOperation(
        operation: ScaleOperation,
        current: ClusterInfo): ScaleSubmitResult = {
      try {
        beforePlatformUpdate()
        applyPlatformUpdate(current, operation)
        operations += operation
        afterPlatformUpdate()
        Accepted(operationId.getOrElse(cluster.platformVersion))
      } catch {
        case error: AccessDeniedException => Rejected(error.getMessage)
        case error: IOException => Uncertain(error)
      }
    }
    override protected def reconcileScaleOperation(
        operation: ScaleOperation,
        workloadUid: String,
        platformVersion: String,
        operationId: Option[String],
        current: ClusterInfo): PendingScaleOutcome = {
      operationId match {
        case Some(id) =>
          polledOperationIds += id
          if (outcome == Succeeded && !current.matchesSpec(operation)) Terminated else outcome
        case None =>
          unconfirmedOutcome.getOrElse {
            if (current.platformVersion == platformVersion) Retryable
            else if (!current.isInRunningStatus) InProgress
            else if (current.matchesSpec(operation)) Succeeded
            else Terminated
          }
      }
    }
    override protected def cancelUnconfirmedScaleOperation(
        operation: ScaleOperation,
        workloadUid: String,
        platformVersion: String,
        current: ClusterInfo): Boolean = cancelPlatformUpdate(current)
    override protected def planWorkerScale(
        clusterInfo: ClusterInfo,
        expectedIndices: Seq[Int],
        normal: Seq[WorkerInfo],
        draining: Seq[WorkerInfo],
        idle: Seq[WorkerInfo],
        parked: Seq[WorkerInfo],
        targetSpecWorkerCnt: Int,
        upEnabled: Boolean): ScaleOperation =
      workerScalePlan.getOrElse(super.planWorkerScale(
        clusterInfo,
        expectedIndices,
        normal,
        draining,
        idle,
        parked,
        targetSpecWorkerCnt,
        upEnabled))
    override protected def calculateScaleTarget(
        registeredWorkerCnt: Int,
        specWorkerCnt: Int,
        workerStats: Seq[WorkerStats],
        exclWorkerCnt: Int,
        unaccountedExclWorkerCnt: Int): ScaleTarget = {
      calculator match {
        case Some(policy) =>
          val result = policy.cal(SpecWorkerCntCalculator.Input(
            registeredWorkerCnt,
            specWorkerCnt,
            workerStats,
            exclWorkerCnt,
            unaccountedExclWorkerCnt))
          ScaleTarget(result.targetSpecWorkerCnt, result.accountedExclWorkerCnt)
        case None =>
          newExclusions = unaccountedExclWorkerCnt
          exclusionDeltas += unaccountedExclWorkerCnt
          onCalculate()
          ScaleTarget(target, accountedExclusions.getOrElse(exclWorkerCnt))
      }
    }
  }
}
