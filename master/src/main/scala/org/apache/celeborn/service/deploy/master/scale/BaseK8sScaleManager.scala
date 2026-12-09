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
import scala.collection.mutable

import PendingScaleOutcome._
import ScaleSubmitResult._

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.CelebornConf._
import org.apache.celeborn.common.client.MasterClient
import org.apache.celeborn.common.internal.config.ConfigEntry
import org.apache.celeborn.common.meta.WorkerInfo
import org.apache.celeborn.common.metrics.WorkerStats
import org.apache.celeborn.common.protocol.{PbPendingScaleOperation, PbScaleCheckpoint, PbScaleOperationRequest, PbScaleType, PbScaleWorkerMembership, PbWorkerStatus, WorkerEventType}
import org.apache.celeborn.server.common.service.config.DynamicConfigServiceFactory
import org.apache.celeborn.service.deploy.master.clustermeta.ResourceProtos.Status
import org.apache.celeborn.service.deploy.master.clustermeta.ha.HAHelper

case class ScaleTarget(targetSpecWorkerCnt: Int, accountedExclWorkerCnt: Int)

abstract class BaseK8sScaleManager(conf: CelebornConf) extends AbstractScaleManager(conf) {

  protected lazy val configService =
    Option(DynamicConfigServiceFactory.getConfigService(conf))

  private var currentLeaderTerm = Long.MinValue
  @volatile private var stopping = false

  protected def calculateScaleTarget(
      registeredWorkerCnt: Int,
      specWorkerCnt: Int,
      workerStats: Seq[WorkerStats],
      exclWorkerCnt: Int,
      unaccountedExclWorkerCnt: Int): ScaleTarget

  protected def getCurrentClusterInfo(): ClusterInfo

  protected def submitScaleOperation(
      operation: ScaleOperation,
      cluster: ClusterInfo): ScaleSubmitResult

  protected def reconcileScaleOperation(
      operation: ScaleOperation,
      workloadUid: String,
      platformVersion: String,
      operationId: Option[String],
      current: ClusterInfo): PendingScaleOutcome

  protected def cancelUnconfirmedScaleOperation(
      operation: ScaleOperation,
      workloadUid: String,
      platformVersion: String,
      current: ClusterInfo): Boolean = false

  protected def currentTimeMillis: Long = System.currentTimeMillis()

  override def stop(): Unit = {
    stopping = true
    super.stop()
  }

  override protected def checkScale(): Unit = {
    val overrides = configService
      .flatMap(service => Option(service.getSystemConfigFromCache))
      .flatMap(config => Option(config.getConfigs))
      .map(_.asScala.toMap)
      .getOrElse(Map.empty[String, String])
    def setting[T](entry: ConfigEntry[T]): T =
      overrides.get(entry.key).map(entry.valueConverter).getOrElse(conf.get(entry))

    val upEnabled = setting(AUTO_SCALE_UP_ENABLED)
    val downEnabled = setting(AUTO_SCALE_DOWN_ENABLED)
    val enabled = upEnabled || downEnabled
    val state = statusSystem.getScaleCheckpoint
    if (!enabled && !state.hasPending && !state.hasConfirmedWorkerMembership) {
      return
    }

    val raft = Option(HAHelper.getRatisServer(statusSystem))
    if (stopping || raft.exists(!_.isLeader)) {
      return
    }
    val leaderTerm = raft.map(_.getReadyLeaderTerm)
    if (leaderTerm.contains(-1L)) {
      return
    }
    val term = leaderTerm.getOrElse(-1L)
    if (currentLeaderTerm != term) {
      currentLeaderTerm = term
      statusSystem.invalidateWorkerStats()
      return
    }
    if (HAHelper.getWorkerTimeoutDeadline(statusSystem) > currentTimeMillis) {
      return
    }
    def stillLeader(): Boolean =
      !stopping && raft.forall(server => server.isLeader && server.getReadyLeaderTerm == term)

    val registeredWorkers = statusSystem.workersMap.synchronized {
      statusSystem.workersMap.values().asScala.toVector
    }
    val checkpoint = new Checkpoint(term, () => stillLeader())
    val clusterInfo = getCurrentClusterInfo()
    val expectedIndices = clusterInfo.expectedWorkerIndices
    val expectedIndexSet = expectedIndices.toSet
    val workers = registeredWorkers.filter(worker => expectedIndexSet.contains(worker.workerIndex))
      .sortBy(_.workerIndex)
    val (parked, unparked) = workers.partition(statusSystem.operatorParkedWorkers.contains)
    val (idle, nonIdle) =
      unparked.partition(_.getWorkerStatus.getState == PbWorkerStatus.State.Idle)
    val (draining, normal) = nonIdle.partition { worker =>
      Option(statusSystem.workerEventInfos.get(worker))
        .exists(_.getEventType == WorkerEventType.DecommissionThenIdle)
    }
    def statsFor(worker: WorkerInfo): Option[WorkerStats] =
      Option(statusSystem.workerStats.get(worker)).flatMap(ref => Option(ref.get()))
    val normalStats = normal.flatMap(statsFor)
    val hasDuplicateOrdinals = workers.iterator.map(_.workerIndex).toSet.size != workers.size
    val canPlan = !hasDuplicateOrdinals && normalStats.size == normal.size
    lazy val currentPlan = {
      val parkedStats = parked.map { worker =>
        statsFor(worker).getOrElse {
          val ratio =
            if (worker.getWorkerStatus.getState == PbWorkerStatus.State.Idle) 0.0 else Double.NaN
          WorkerStats(Map(
            WorkerStats.MemoryPressureRatio -> ratio,
            WorkerStats.LastMinuteSystemLoadRatio -> ratio,
            WorkerStats.DiskUsedRatio -> ratio))
        }
      }
      planScaleOperation(
        clusterInfo,
        expectedIndices,
        normal,
        draining,
        idle,
        parked,
        normalStats ++ parkedStats,
        checkpoint.current.getAccountedExclWorkerCnt,
        upEnabled)
    }
    if (!stillLeader() ||
      !recoverOperation(
        checkpoint,
        clusterInfo,
        upEnabled,
        downEnabled,
        hasDuplicateOrdinals,
        if (canPlan) Some(currentPlan) else None) ||
      !enabled || !clusterInfo.isInRunningStatus || !canPlan) {
      return
    }
    val (operation, target) = currentPlan
    if (operation.scaleType == PbScaleType.NO_SCALE) {
      if (target.targetSpecWorkerCnt == clusterInfo.specWorkerCnt &&
        target.accountedExclWorkerCnt != checkpoint.current.getAccountedExclWorkerCnt) {
        checkpoint.save(checkpoint.current.toBuilder
          .setWorkloadUid(clusterInfo.workloadUid)
          .setAccountedExclWorkerCnt(target.accountedExclWorkerCnt))
      }
      return
    }
    val window =
      if (operation.scaleType == PbScaleType.SCALE_UP) {
        setting(SCALE_UP_STABILIZATION_WINDOW_INTERVAL)
      } else {
        setting(SCALE_DOWN_STABILIZATION_WINDOW_INTERVAL)
      }
    val last = checkpoint.current.getLastOperation
    val inWindow = last.hasScaleOperation &&
      currentTimeMillis - last.getScaleOperation.getLastScaleTime < window
    if (inWindow || !stillLeader()) {
      return
    }

    val indices = targetIndices(operation)
    if (!platformActionsEnabled(expectedIndexSet, indices, upEnabled, downEnabled)) {
      return
    }

    val (eventType, eventWorkers) =
      if (operation.scaleType == PbScaleType.SCALE_UP && upEnabled) {
        (WorkerEventType.Recommission_VALUE, operation.activateWorkers)
      } else if (operation.scaleType == PbScaleType.SCALE_DOWN && downEnabled) {
        (WorkerEventType.DecommissionThenIdle_VALUE, operation.decommissionWorkers)
      } else {
        return
      }
    val workerEventChanged =
      if (eventWorkers.nonEmpty) {
        val response = statusSystem.handleAutoscalerWorkerEvent(
          eventType,
          eventWorkers.asJava,
          MasterClient.genRequestId(),
          checkpoint.term)
        if (!response.getSuccess) {
          return
        }
        response.getStatus != Status.NO_OP
      } else {
        false
      }
    clusterMayNeedScale(operation, clusterInfo, target, checkpoint, workerEventChanged)
  }

  private class Checkpoint(val term: Long, val stillLeader: () => Boolean) {
    var current: PbScaleCheckpoint = statusSystem.getScaleCheckpoint

    def save(next: PbScaleCheckpoint.Builder): Boolean = {
      if (!stillLeader()) return false
      val revision = current.getRevision
      val updated = next.setRevision(revision + 1).build()
      val saved = statusSystem.handleCompareAndSetScaleCheckpoint(term, revision, updated)
      if (stillLeader() && saved) {
        current = updated
        true
      } else {
        false
      }
    }
  }

  // Reconcile any persisted pending operation before planning a new one; returns true when ready to plan.
  private def recoverOperation(
      checkpoint: Checkpoint,
      cluster: ClusterInfo,
      upEnabled: Boolean,
      downEnabled: Boolean,
      hasDuplicateOrdinals: Boolean,
      currentPlan: => Option[(ScaleOperation, ScaleTarget)]): Boolean = {
    val state = checkpoint.current
    if (state.getWorkloadUid.nonEmpty && state.getWorkloadUid != cluster.workloadUid) {
      val next = state.toBuilder
        .setWorkloadUid(cluster.workloadUid)
        .clearAccountedExclWorkerCnt()
        .clearLastOperation()
        .clearPending()
      reconcileWorkerMembership(next, state, cluster)
      return checkpoint.save(next)
    }
    if (!state.hasPending) {
      if (state.hasConfirmedWorkerMembership && cluster.isInRunningStatus) {
        val membership = workerMembership(cluster.expectedWorkerIndices)
        return state.getConfirmedWorkerMembership == membership ||
          checkpoint.save(state.toBuilder.setConfirmedWorkerMembership(membership))
      }
      return true
    }

    val pending = state.getPending
    val operation = ScaleOperation.fromPb(pending.getOperation)
    val platformVersion = pending.getPlatformVersion
    val operationId = Option(pending.getOperationId).filter(_.nonEmpty)
    reconcileScaleOperation(
      operation,
      state.getWorkloadUid,
      platformVersion,
      operationId,
      cluster) match {
      case InProgress => false
      case Succeeded =>
        val next = state.toBuilder.setLastOperation(
          operationRecord(operationId.getOrElse(""), operation.copy(isFinished = true)))
        if (pending.hasAccountedExclWorkerCnt) {
          next.setAccountedExclWorkerCnt(pending.getAccountedExclWorkerCnt)
        }
        finishPending(checkpoint, next, cluster)
      case Terminated =>
        val next = state.toBuilder
        operationId.foreach(id =>
          next.setLastOperation(operationRecord(id, operation.copy(isFinished = true))))
        finishPending(checkpoint, next, cluster)
      case Retryable =>
        val currentIndices = cluster.expectedWorkerIndices.toSet
        val indices = targetIndices(operation)
        val removesWorkerIndices =
          pending.getRemovesWorkerIndices || !currentIndices.subsetOf(indices)
        val enabled = (!removesWorkerIndices || downEnabled) &&
          platformActionsEnabled(currentIndices, indices, upEnabled, downEnabled)
        val candidate = if (enabled && !hasDuplicateOrdinals) currentPlan else None
        val matchesPlan = candidate.forall { case (plan, target) =>
          plan.scaleType == operation.scaleType &&
            plan.specWorkerCnt == operation.specWorkerCnt &&
            plan.reservedWorkerIndices.toSet == operation.reservedWorkerIndices.toSet &&
            pending.hasAccountedExclWorkerCnt == (plan.specWorkerCnt == target.targetSpecWorkerCnt) &&
            (!pending.hasAccountedExclWorkerCnt ||
              pending.getAccountedExclWorkerCnt == target.accountedExclWorkerCnt)
        }
        def cancelPending(): Unit = {
          if (checkpoint.stillLeader() &&
            cancelUnconfirmedScaleOperation(
              operation,
              state.getWorkloadUid,
              platformVersion,
              cluster)) {
            finishPending(checkpoint, state.toBuilder, cluster)
          }
        }
        if (!enabled || hasDuplicateOrdinals || !matchesPlan ||
          (removesWorkerIndices && !safePlatformTarget(cluster, currentIndices, indices))) {
          cancelPending()
        } else if (candidate.nonEmpty && checkpoint.stillLeader()) {
          submitPlatformUpdate(checkpoint, pending, operation, cluster)(cancelPending())
        }
        false
    }
  }

  private def finishPending(
      checkpoint: Checkpoint,
      next: PbScaleCheckpoint.Builder,
      cluster: ClusterInfo): Boolean = {
    val state = checkpoint.current
    next.clearPending()
    if (state.getPending.getRemovesWorkerIndices || state.hasConfirmedWorkerMembership) {
      reconcileWorkerMembership(next, state, cluster)
    }
    checkpoint.save(next)
  }

  private def reconcileWorkerMembership(
      next: PbScaleCheckpoint.Builder,
      state: PbScaleCheckpoint,
      cluster: ClusterInfo): Unit = {
    if (cluster.isInRunningStatus) {
      next.setConfirmedWorkerMembership(workerMembership(cluster.expectedWorkerIndices))
    } else {
      retainPendingRemovalMembership(next, state)
    }
  }

  private def retainPendingRemovalMembership(
      next: PbScaleCheckpoint.Builder,
      state: PbScaleCheckpoint): Unit = {
    if (state.getPending.getRemovesWorkerIndices) {
      val pendingIndices = targetIndices(ScaleOperation.fromPb(state.getPending.getOperation))
      val allowedIndices =
        if (state.hasConfirmedWorkerMembership) {
          state.getConfirmedWorkerMembership.getWorkerIndicesList.asScala.iterator
            .map(_.intValue()).filter(pendingIndices).toVector
        } else {
          pendingIndices.toVector.sorted
        }
      next.setConfirmedWorkerMembership(workerMembership(allowedIndices))
    }
  }

  private def workerMembership(indices: Seq[Int]): PbScaleWorkerMembership =
    PbScaleWorkerMembership.newBuilder().addAllWorkerIndices(indices.map(Int.box).asJava).build()

  private def operationRecord(id: String, operation: ScaleOperation): PbScaleOperationRequest =
    PbScaleOperationRequest.newBuilder().setOperationId(id).setScaleOperation(
      operation.toPb).build()

  private def targetIndices(operation: ScaleOperation): Set[Int] =
    ClusterInfo.expectedWorkerIndices(
      operation.specWorkerCnt,
      operation.reservedWorkerIndices.toSet).toSet

  private def platformActionsEnabled(
      currentIndices: Set[Int],
      targetIndices: Set[Int],
      upEnabled: Boolean,
      downEnabled: Boolean): Boolean =
    (upEnabled || targetIndices.subsetOf(currentIndices)) &&
      (downEnabled || currentIndices.subsetOf(targetIndices))

  private def safePlatformTarget(
      cluster: ClusterInfo,
      currentIndices: Set[Int],
      targetIndices: Set[Int]): Boolean = {
    val removed = currentIndices -- targetIndices
    val liveRemoved = cluster.liveWorkerIndices.fold(removed)(removed.intersect)
    statusSystem.workersMap.synchronized {
      val registrations = statusSystem.workersMap.values().asScala.iterator
        .filter(worker => removed.contains(worker.workerIndex)).toVector.groupBy(_.workerIndex)
      liveRemoved.forall(index => registrations.get(index).exists(_.size == 1)) &&
      registrations.valuesIterator.flatten.forall { worker =>
        worker.getWorkerStatus.getState == PbWorkerStatus.State.Idle &&
        !statusSystem.operatorParkedWorkers.contains(worker)
      }
    }
  }

  private def submitPlatformUpdate(
      checkpoint: Checkpoint,
      pending: PbPendingScaleOperation,
      operation: ScaleOperation,
      cluster: ClusterInfo)(onRejected: => Unit): Unit = {
    submitScaleOperation(operation, cluster) match {
      case Accepted(id) =>
        checkpoint.save(checkpoint.current.toBuilder
          .setPending(pending.toBuilder.setOperationId(id))
          .setLastOperation(operationRecord(id, operation)))
      case Rejected(reason) =>
        logWarning(s"Platform rejected scale operation: $reason")
        onRejected
      case Uncertain(cause) =>
        logWarning("Platform scale operation outcome is uncertain", cause)
    }
  }

  // Persist pending intent before calling the platform so a failover leader can confirm or abandon the update.
  private def clusterMayNeedScale(
      operation: ScaleOperation,
      clusterInfo: ClusterInfo,
      target: ScaleTarget,
      checkpoint: Checkpoint,
      workerEventChanged: Boolean): Unit = {
    val expectedIndices = targetIndices(operation)
    val acceptsTarget = operation.specWorkerCnt == target.targetSpecWorkerCnt
    val next = checkpoint.current.toBuilder.setWorkloadUid(clusterInfo.workloadUid)
    if (workerEventChanged) {
      next.setLastOperation(operationRecord("", operation.copy(isFinished = true)))
    }

    val currentIndices = clusterInfo.expectedWorkerIndices.toSet
    if (expectedIndices == currentIndices) {
      if (workerEventChanged) {
        if (acceptsTarget) {
          next.setAccountedExclWorkerCnt(target.accountedExclWorkerCnt)
        }
        checkpoint.save(next)
      }
      return
    }

    val removesWorkerIndices = !currentIndices.subsetOf(expectedIndices)
    if (removesWorkerIndices && !safePlatformTarget(clusterInfo, currentIndices, expectedIndices)) {
      if (workerEventChanged) {
        checkpoint.save(next)
      }
      return
    }
    val pending = PbPendingScaleOperation.newBuilder()
      .setOperation(operation.toPb)
      .setPlatformVersion(clusterInfo.platformVersion)
      .setRemovesWorkerIndices(removesWorkerIndices)
    if (acceptsTarget) {
      pending.setAccountedExclWorkerCnt(target.accountedExclWorkerCnt)
    }
    val pendingCheckpoint = next.clone().setPending(pending)
    if (removesWorkerIndices && !checkpoint.current.hasConfirmedWorkerMembership) {
      pendingCheckpoint.setConfirmedWorkerMembership(
        workerMembership(clusterInfo.expectedWorkerIndices))
    }
    if (checkpoint.save(pendingCheckpoint)) {
      if ((!removesWorkerIndices ||
          safePlatformTarget(clusterInfo, currentIndices, expectedIndices)) &&
        checkpoint.stillLeader()) {
        submitPlatformUpdate(checkpoint, pending.build(), operation, clusterInfo) {
          val rejected = checkpoint.current.toBuilder.clearPending()
          retainPendingRemovalMembership(rejected, checkpoint.current)
          checkpoint.save(rejected)
        }
      } else {
        checkpoint.save(checkpoint.current.toBuilder.clearPending())
      }
    } else if (workerEventChanged) {
      checkpoint.save(next)
    }
  }

  private def planScaleOperation(
      clusterInfo: ClusterInfo,
      expectedIndices: Seq[Int],
      normal: Seq[WorkerInfo],
      draining: Seq[WorkerInfo],
      idle: Seq[WorkerInfo],
      parked: Seq[WorkerInfo],
      workerStats: Seq[WorkerStats],
      accountedExclWorkerCnt: Int,
      upEnabled: Boolean): (ScaleOperation, ScaleTarget) = {
    val exclWorkerCnt = parked.size + normal.count { worker =>
      val state = worker.getWorkerStatus.getState
      val recommissioning = state == PbWorkerStatus.State.InDecommissionThenIdle &&
        Option(statusSystem.workerEventInfos.get(worker)).exists(
          _.getEventType == WorkerEventType.Recommission)
      statusSystem.excludedWorkers.contains(worker) ||
      statusSystem.manuallyExcludedWorkers.contains(worker) ||
      (state != PbWorkerStatus.State.Normal && !recommissioning)
    }
    val unaccountedExclWorkerCnt = math.max(0, exclWorkerCnt - accountedExclWorkerCnt)
    val oldSpecWorkerCnt = clusterInfo.specWorkerCnt
    val target = calculateScaleTarget(
      normal.size + draining.size + idle.size + parked.size,
      oldSpecWorkerCnt,
      workerStats,
      exclWorkerCnt,
      unaccountedExclWorkerCnt)
    val effectiveTarget = math.max(target.targetSpecWorkerCnt, parked.size)
    val operation = planWorkerScale(
      clusterInfo,
      expectedIndices,
      normal,
      draining,
      idle,
      parked,
      effectiveTarget,
      upEnabled)
    (operation, target.copy(targetSpecWorkerCnt = effectiveTarget))
  }

  protected def planWorkerScale(
      clusterInfo: ClusterInfo,
      expectedIndices: Seq[Int],
      normal: Seq[WorkerInfo],
      draining: Seq[WorkerInfo],
      idle: Seq[WorkerInfo],
      parked: Seq[WorkerInfo],
      targetSpecWorkerCnt: Int,
      upEnabled: Boolean): ScaleOperation = {
    val workers = normal ++ draining ++ idle ++ parked
    val oldSpecWorkerCnt = clusterInfo.specWorkerCnt
    val decommissionCnt = workers.size - targetSpecWorkerCnt
    val allDraining = draining ++ idle
    val retained = allDraining.filter { worker =>
      Option(statusSystem.workerEventInfos.get(worker))
        .exists(_.getEventType == WorkerEventType.Recommission)
    }.toSet
    val candidates = allDraining.filterNot(retained)
    val retainCount = math.max(0, allDraining.size - decommissionCnt - retained.size)
    val activationCandidates = candidates.take(retainCount)
    val activate = if (upEnabled) activationCandidates else Seq.empty
    val decommission =
      if (decommissionCnt > allDraining.size) {
        normal.sortBy(_.workerIndex).reverse.take(decommissionCnt - allDraining.size)
      } else {
        Seq.empty
      }
    val retainedDraining = retained ++ activationCandidates
    val removable = idle.filterNot(retainedDraining)
      .sortBy(_.workerIndex).reverse
      .take(math.max(0, decommissionCnt))
    val currentIndices = expectedIndices.toSet
    val registeredIndices = workers.iterator.map(_.workerIndex).toSet
    val requiredIndices =
      registeredIndices ++ clusterInfo.liveWorkerIndices.fold(currentIndices)(
        currentIndices.intersect)
    val scaleDownSpecWorkerCnt =
      math.min(
        oldSpecWorkerCnt,
        math.max(targetSpecWorkerCnt, requiredIndices.size - removable.size))
    val currentReserved = clusterInfo.reservedWorkerIndices
      .filter(index => expectedIndices.lastOption.exists(index < _))
    val kind =
      if (targetSpecWorkerCnt > oldSpecWorkerCnt) {
        ScaleOpKind.ExpandSpec
      } else if (activate.nonEmpty) {
        ScaleOpKind.RecommissionWorkers
      } else if (removable.nonEmpty || decommission.nonEmpty ||
        scaleDownSpecWorkerCnt < oldSpecWorkerCnt) {
        ScaleOpKind.ScaleDown
      } else {
        ScaleOpKind.KeepSpec
      }

    val (specWorkerCnt, reservedWorkerIndices) = kind match {
      case ScaleOpKind.ExpandSpec =>
        val addedReplicaCnt = targetSpecWorkerCnt - oldSpecWorkerCnt
        val newReserved = currentReserved.dropRight(math.min(addedReplicaCnt, currentReserved.size))
        (targetSpecWorkerCnt, newReserved)
      case ScaleOpKind.RecommissionWorkers =>
        (oldSpecWorkerCnt, currentReserved)
      case ScaleOpKind.ScaleDown =>
        val removed = (currentReserved ++ removable.map(_.workerIndex)).distinct.sorted
        val newReserved =
          scaleDownReservedIndices(
            scaleDownSpecWorkerCnt,
            expectedIndices,
            removed,
            requiredIndices)
        (scaleDownSpecWorkerCnt, newReserved)
      case ScaleOpKind.KeepSpec =>
        (expectedIndices.size, currentReserved)
    }
    val scaleType = kind match {
      case ScaleOpKind.ExpandSpec | ScaleOpKind.RecommissionWorkers => PbScaleType.SCALE_UP
      case ScaleOpKind.ScaleDown => PbScaleType.SCALE_DOWN
      case ScaleOpKind.KeepSpec => PbScaleType.NO_SCALE
    }

    ScaleOperation(
      specWorkerCnt,
      reservedWorkerIndices,
      activate,
      decommission,
      scaleType,
      currentTimeMillis)
  }

  // Retain required ordinals not selected for removal and encode their gaps as reserved indices.
  private def scaleDownReservedIndices(
      specWorkerCnt: Int,
      expectedIndices: Seq[Int],
      removedIndices: Seq[Int],
      requiredIndices: Set[Int]): Seq[Int] = {
    val retained = mutable.TreeSet.empty[Int] ++ expectedIndices.filter { index =>
      requiredIndices(index) && !removedIndices.contains(index)
    }
    expectedIndices.iterator.filterNot(removedIndices.contains)
      .takeWhile(_ => retained.size < specWorkerCnt).foreach(retained.add)
    (0 until retained.lastOption.map(_ + 1).getOrElse(0)).filterNot(retained).toVector
  }
}

sealed private trait ScaleOpKind

private object ScaleOpKind {
  case object ExpandSpec extends ScaleOpKind
  case object RecommissionWorkers extends ScaleOpKind
  case object ScaleDown extends ScaleOpKind
  case object KeepSpec extends ScaleOpKind
}
