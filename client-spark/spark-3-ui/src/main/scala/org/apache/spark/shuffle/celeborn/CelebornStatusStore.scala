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

package org.apache.spark.shuffle.celeborn

import scala.annotation.meta.getter
import scala.collection.JavaConverters._

import com.fasterxml.jackson.annotation.JsonIgnore
import org.apache.spark.status.{ApplicationInfoWrapper, StageDataWrapper}
import org.apache.spark.util.Utils
import org.apache.spark.util.kvstore.{KVIndex, KVStore}

import org.apache.celeborn.client.listener.ShuffleMappingListener.FetchStatus

private[celeborn] case class AggregatedTaskInfoUIData(
    shuffleWriteBytes: Long,
    shuffleWriteTimeMs: Long,
    shuffleReadBytes: Long,
    shuffleFetchWaitTimeMs: Long,
    taskDurationMs: Long,
    // Bytes pushed before compression; 0 for records written by older versions.
    uncompressedShuffleBytes: Long = 0L,
    // Bytes pushed after compression; 0 for records written by older versions.
    compressedShuffleBytes: Long = 0L) {

  @JsonIgnore
  @KVIndex
  def id: String = classOf[AggregatedTaskInfoUIData].getName
}

private[celeborn] class CelebornPropertiesUIData(
    val info: Seq[(String, String)]) {

  @JsonIgnore
  @KVIndex
  def id: String = classOf[CelebornPropertiesUIData].getName
}

private[celeborn] class CelebornBuildInfoUIData(
    val info: Seq[(String, String)]) {

  @JsonIgnore
  @KVIndex
  def id: String = classOf[CelebornBuildInfoUIData].getName
}

private[celeborn] case class RegisteredShuffleUIData(
    appShuffleId: Int,
    mappers: Int,
    partitions: Int,
    fallback: Boolean,
    stageRerun: Boolean) {
  @JsonIgnore
  @KVIndex
  def id: Int = appShuffleId
}

private[celeborn] case class ShuffleStageUIData(
    @(KVIndex @getter)("appShuffleId") appShuffleId: Int,
    stageId: Int,
    attempt: Int,
    shuffleId: Option[Int],
    available: Option[Boolean] = None,
    observedOrder: Long = 0L) {
  @JsonIgnore
  @KVIndex
  def id: Array[Int] = Array(stageId, attempt, appShuffleId, physicalShuffleId)

  @JsonIgnore
  @KVIndex(ShuffleStageUIData.PHYSICAL_SHUFFLE_ID)
  def physicalShuffleId: Int = shuffleId.getOrElse(-1)

  @JsonIgnore
  @KVIndex(ShuffleStageUIData.OBSERVED_ORDER)
  def observedOrderIndex: Long = observedOrder
}

private[celeborn] object ShuffleStageUIData {
  final val PHYSICAL_SHUFFLE_ID = "physicalShuffleId"
  final val OBSERVED_ORDER = "observedOrder"

  // The legacy flag recorded the mapping without checking mapper completion.
  def legacyFetchStatus(available: Boolean): FetchStatus =
    if (available) FetchStatus.PENDING else FetchStatus.UNAVAILABLE
}

private[celeborn] case class ShuffleFetchStatusUIData(
    appShuffleId: Int,
    shuffleId: Int,
    status: FetchStatus,
    fromReducerResponse: Boolean = false) {
  @JsonIgnore
  @KVIndex
  def id: Array[Int] = Array(appShuffleId, shuffleId)
}

private[celeborn] case class RegisteredShuffleRow(
    appShuffleId: Int,
    registration: Option[RegisteredShuffleUIData],
    stage: Option[ShuffleStageUIData],
    assignment: Option[ShuffleAssignmentUIData],
    fetchStatus: Option[FetchStatus] = None) {
  def shuffleId: Option[Int] = stage.flatMap(_.shuffleId)
    .orElse(assignment.map(_.shuffleId))
    .orElse(registration.filter(r => !r.fallback && !r.stageRerun).map(_.appShuffleId))
}

private[celeborn] case class ShuffleAssignmentUIData(
    shuffleId: Int,
    @(KVIndex @getter)("appShuffleId") appShuffleId: Int,
    workers: Int,
    slots: Int,
    minWorkerSlots: Int,
    maxWorkerSlots: Int,
    assignedTime: Option[java.lang.Long] = None) {

  @JsonIgnore
  @KVIndex
  def id: Int = shuffleId
}

private[celeborn] case class ShuffleCommitUIData(
    shuffleId: Int,
    commitFilesTimeMs: Long,
    dataLost: Boolean,
    files: Option[java.lang.Long] = None,
    bytes: Option[java.lang.Long] = None,
    minEpoch: Option[Int] = None,
    maxEpoch: Option[Int] = None,
    sequence: Long = 0L,
    committedTime: Option[java.lang.Long] = None) {

  @JsonIgnore
  @KVIndex
  def id: Int = shuffleId

  @JsonIgnore
  @KVIndex(ShuffleCommitUIData.COMPLETION_ORDER)
  def order: Long = sequence
}

private[celeborn] object ShuffleCommitUIData {
  final val COMPLETION_ORDER = "completionOrder"
}

/** Shuffles and slots of each worker, over all shuffles of the application. */
private[celeborn] case class WorkerSlotsUIData(
    shuffles: Long,
    workerShuffles: Map[String, Int],
    workerSlots: Map[String, Int]) {

  @JsonIgnore
  @KVIndex
  def id: String = classOf[WorkerSlotsUIData].getName
}

/** Revived partitions of each worker by revive cause, over all shuffles of the application. */
private[celeborn] case class WorkerRevivesUIData(workerRevives: Map[String, Map[String, Int]]) {

  @JsonIgnore
  @KVIndex
  def id: String = classOf[WorkerRevivesUIData].getName
}

private[celeborn] case class ExcludedWorkersUIData(
    sequence: Long,
    time: Long,
    excludedWorkers: Int,
    shuttingWorkers: Int) {

  @JsonIgnore
  @KVIndex
  def id: Long = sequence
}

/**
 * Marker persisted during History Server replay when the application's recorded
 * `spark.plugins` or `spark.plugins.defaultList` contains [[CelebornPlugin]].
 * `setupUI` runs on a fresh plugin
 * instance (FsHistoryProvider loads plugins again after replay), so the opt-in
 * state has to be passed through the KVStore rather than in memory.
 */
private[celeborn] class CelebornExtensionEnabledUIData {

  @JsonIgnore
  @KVIndex
  def id: String = classOf[CelebornExtensionEnabledUIData].getName
}

private[celeborn] class CelebornStatusStore(store: KVStore) {

  def aggregatedTaskInfo(): AggregatedTaskInfoUIData = {
    val kClass = classOf[AggregatedTaskInfoUIData]
    try {
      store.read(kClass, kClass.getName)
    } catch {
      case _: NoSuchElementException => AggregatedTaskInfoUIData(0L, 0L, 0L, 0L, 0L, 0L)
    }
  }

  def celebornProperties(): CelebornPropertiesUIData = {
    val kClass = classOf[CelebornPropertiesUIData]
    try {
      store.read(kClass, kClass.getName)
    } catch {
      case _: NoSuchElementException => new CelebornPropertiesUIData(Seq.empty)
    }
  }

  def buildInfo(): CelebornBuildInfoUIData = {
    val kClass = classOf[CelebornBuildInfoUIData]
    try {
      store.read(kClass, kClass.getName)
    } catch {
      case _: NoSuchElementException => new CelebornBuildInfoUIData(Seq.empty)
    }
  }

  def hasStageAttempt(stageId: Int, attempt: Int): Boolean = {
    // Spark also retains result stages, so it can evict a producer before Celeborn does.
    try {
      store.read(classOf[StageDataWrapper], Array(stageId, attempt))
      true
    } catch {
      case _: NoSuchElementException => false
    }
  }

  def registeredShuffles(): Seq[RegisteredShuffleRow] = {
    val stages =
      Utils.tryWithResource(store.view(classOf[ShuffleStageUIData]).closeableIterator()) {
        iter => iter.asScala.toList
      }
    val registrations = Utils.tryWithResource(
      store.view(classOf[RegisteredShuffleUIData]).closeableIterator()) { iter =>
      iter.asScala.map(r => r.appShuffleId -> r).toMap
    }
    val assignments = shuffleAssignments()
    val assignmentsById = assignments.map(a => (a.appShuffleId, a.shuffleId) -> a).toMap

    val stageRows = stages.map { stage =>
      val row = RegisteredShuffleRow(
        stage.appShuffleId,
        registrations.get(stage.appShuffleId),
        Some(stage),
        None)
      row.copy(assignment =
        row.shuffleId.flatMap(id => assignmentsById.get((row.appShuffleId, id))))
    }
    val stageAssignments =
      stageRows.flatMap(_.assignment).map(a => (a.appShuffleId, a.shuffleId)).toSet
    val assignmentRows = assignments.collect {
      case a if !stageAssignments.contains((a.appShuffleId, a.shuffleId)) =>
        RegisteredShuffleRow(a.appShuffleId, registrations.get(a.appShuffleId), None, Some(a))
    }
    val represented = (stageRows.iterator ++ assignmentRows.iterator).map(_.appShuffleId).toSet
    val registrationRows =
      registrations.valuesIterator.filterNot(r => represented.contains(r.appShuffleId))
        .map(r => RegisteredShuffleRow(r.appShuffleId, Some(r), None, None)).toList

    val statusesById = Utils.tryWithResource(
      store.view(classOf[ShuffleFetchStatusUIData]).closeableIterator()) { iter =>
      iter.asScala.map(s => (s.appShuffleId, s.shuffleId) -> s.status).toMap
    }
    (stageRows ++ assignmentRows ++ registrationRows).map { row =>
      val status = row.shuffleId.flatMap(id => statusesById.get((row.appShuffleId, id)))
        .orElse(row.stage.flatMap(_.available).map(ShuffleStageUIData.legacyFetchStatus))
      row.copy(fetchStatus = status)
    }.sortBy(row =>
      (row.appShuffleId, row.stage.map(_.stageId), row.stage.map(_.attempt), row.shuffleId)).reverse
  }

  def shuffleAssignments(): Seq[ShuffleAssignmentUIData] = {
    Utils.tryWithResource(store.view(classOf[ShuffleAssignmentUIData]).closeableIterator()) {
      iter => iter.asScala.toList
    }
  }

  def shuffleCommits(): Seq[ShuffleCommitUIData] = {
    Utils.tryWithResource(store.view(classOf[ShuffleCommitUIData])
      .closeableIterator()) { iter =>
      iter.asScala.toList.sortBy(row => (row.sequence, row.shuffleId)).reverse
    }
  }

  def excludedWorkerChanges(): Seq[ExcludedWorkersUIData] = {
    Utils.tryWithResource(store.view(classOf[ExcludedWorkersUIData]).closeableIterator()) {
      iter => iter.asScala.toList.sortBy(_.sequence)
    }
  }

  /** The application start time, and its end time if it completed. */
  def applicationTimes(): Option[(Long, Option[Long])] = {
    Utils.tryWithResource(store.view(classOf[ApplicationInfoWrapper]).max(1).closeableIterator()) {
      iter =>
        iter.asScala.toList.flatMap(_.info.attempts.headOption).headOption.map { attempt =>
          (attempt.startTime.getTime, Some(attempt.endTime.getTime).filter(_ => attempt.completed))
        }
    }
  }

  def workerSlots(): WorkerSlotsUIData = {
    val kClass = classOf[WorkerSlotsUIData]
    try {
      store.read(kClass, kClass.getName)
    } catch {
      case _: NoSuchElementException => WorkerSlotsUIData(0L, Map.empty, Map.empty)
    }
  }

  // None means reporting was unavailable; an empty record means no revives occurred.
  def workerRevives(): Option[WorkerRevivesUIData] = {
    val kClass = classOf[WorkerRevivesUIData]
    try {
      Some(store.read(kClass, kClass.getName))
    } catch {
      case _: NoSuchElementException => None
    }
  }

  def extensionEnabled(): Boolean = {
    val kClass = classOf[CelebornExtensionEnabledUIData]
    try {
      store.read(kClass, kClass.getName)
      true
    } catch {
      case _: NoSuchElementException => false
    }
  }
}
