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

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

import scala.collection.JavaConverters._
import scala.collection.mutable

import org.apache.spark.SparkConf
import org.apache.spark.internal.Logging
import org.apache.spark.internal.config.Status.MAX_RETAINED_STAGES
import org.apache.spark.scheduler._
import org.apache.spark.shuffle.celeborn.ui.SparkUiCompat
import org.apache.spark.util.Utils
import org.apache.spark.util.kvstore.{KVIndex, KVStore}

import org.apache.celeborn.client.listener.ShuffleMappingListener.FetchStatus

/**
 * Collects Celeborn shuffle metrics into the Spark KVStore for live UI and
 * HistoryServer replay.
 *
 * When `requirePluginOptIn` is true (History Server replay), collection stays
 * disabled until the application opted in via its recorded `spark.plugins` or
 * `spark.plugins.defaultList`, or until a [[CelebornBuildInfoEvent]] is
 * replayed, and an enable marker is persisted so `setupUI` can decide whether
 * to attach the Celeborn tab.
 */
private[celeborn] class CelebornListener(
    val kvstore: KVStore,
    val conf: SparkConf,
    requirePluginOptIn: Boolean = false)
  extends SparkListener with Logging {

  @volatile private var pluginEnabled = !requirePluginOptIn

  private val totalWriteBytes = new AtomicLong(0L)
  private val totalWriteTimeNs = new AtomicLong(0L)
  private val totalReadBytes = new AtomicLong(0L)
  private val totalFetchWaitTimeMs = new AtomicLong(0L)
  private val totalTaskDurationMs = new AtomicLong(0L)
  // Total bytes pushed before compression, for the compression ratio.
  private val totalUncompressedWriteBytes = new AtomicLong(0L)
  // Total bytes pushed after compression, from the same MapperEnd reports, so the
  // compression ratio uses a single attempt set.
  private val totalCompressedWriteBytes = new AtomicLong(0L)

  private val lastUpdateTimestamp = new AtomicLong(-1L)
  private val updateIntervalMillis = 5000L

  // Bound the retained shuffles like Spark bounds its retained stages.
  private val retainedShuffles = conf.get(MAX_RETAINED_STAGES)
  // Only accessed from the listener bus thread.
  private var assignedShuffles = 0L
  private var lastObservedStageOrder = 0L
  private var commitSequence = 0L
  private var excludedWorkersSequence = 0L
  private val workerShuffles = mutable.HashMap[String, Int]()
  private val workerSlots = mutable.HashMap[String, Int]()
  // worker -> revive cause -> revived partitions.
  private val workerRevives = mutable.HashMap[String, mutable.HashMap[String, Int]]()
  private val unreferencedRegistrations = mutable.LinkedHashSet.empty[Int]
  private val unreferencedShuffleStatuses = mutable.LinkedHashSet.empty[(Int, Int)]

  def register(sc: org.apache.spark.SparkContext): Unit = {
    sc.addSparkListener(this)
    logInfo("CelebornListener registered successfully")
  }

  override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
    if (!pluginEnabled) {
      return
    }
    Option(taskEnd.taskMetrics).foreach { metrics =>
      // Count every attempt regardless of its end reason, like AppStatusListener.
      totalWriteBytes.addAndGet(metrics.shuffleWriteMetrics.bytesWritten)
      totalWriteTimeNs.addAndGet(metrics.shuffleWriteMetrics.writeTime)
      totalReadBytes.addAndGet(metrics.shuffleReadMetrics.totalBytesRead)
      totalFetchWaitTimeMs.addAndGet(metrics.shuffleReadMetrics.fetchWaitTime)
      totalTaskDurationMs.addAndGet(taskEnd.taskInfo.duration)
    }
    mayUpdate()
  }

  override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
    case e: CelebornBuildInfoEvent =>
      // Receiving the event also proves the application loaded the plugin.
      kvstore.write(new CelebornBuildInfoUIData(Seq(
        "Version" -> e.version,
        "Commit Id" -> e.commitId,
        "Revision" -> e.revision)))
      if (!pluginEnabled) {
        pluginEnabled = true
        kvstore.write(new CelebornExtensionEnabledUIData())
      }
    case e: CelebornMapperMetricsEvent =>
      if (pluginEnabled) {
        totalUncompressedWriteBytes.addAndGet(e.getUncompressedBytesWritten)
        totalCompressedWriteBytes.addAndGet(e.getCompressedBytesWritten)
        mayUpdate()
      }
    case e: CelebornRegisteredShuffleEvent if pluginEnabled =>
      writeRegistration(e)
      if (!hasRegistrationReference(e.appShuffleId)) {
        unreferencedRegistrations.add(e.appShuffleId)
        if (unreferencedRegistrations.size > retainedShuffles) {
          val oldest = unreferencedRegistrations.head
          unreferencedRegistrations.remove(oldest)
          deleteRegistration(oldest)
        }
      }
    case e: CelebornShuffleStageEvent if pluginEnabled =>
      onShuffleStage(e)
    case e: CelebornShuffleFetchStatusEvent if pluginEnabled =>
      updateShuffleFetchStatus(e.appShuffleId, e.shuffleId, e.status, e.fromReducerResponse)
    case e: CelebornShuffleInvalidatedEvent if pluginEnabled =>
      updateShuffleFetchStatus(e.appShuffleId, e.shuffleId, FetchStatus.UNAVAILABLE)
    case e: CelebornShuffleAssignmentEvent => onShuffleAssignment(e)
    case e: CelebornShuffleCommitEvent if pluginEnabled =>
      commitSequence += 1
      kvstore.write(ShuffleCommitUIData(
        e.shuffleId,
        e.commitFilesTimeMs,
        e.dataLost,
        e.files,
        e.bytes,
        e.minEpoch,
        e.maxEpoch,
        commitSequence,
        e.time))
      trimShuffles(classOf[ShuffleCommitUIData], ShuffleCommitUIData.COMPLETION_ORDER)(_.id)
    case e: CelebornExcludedWorkersEvent if pluginEnabled =>
      excludedWorkersSequence += 1
      kvstore.write(ExcludedWorkersUIData(
        excludedWorkersSequence,
        e.time,
        e.excludedWorkers,
        e.shuttingWorkers))
      trimShuffles(classOf[ExcludedWorkersUIData])(_.id)
    // Persists an empty record, which tells no revives apart from unreported revives.
    case _: CelebornPartitionReviveReportingEvent => onPartitionRevive(Map.empty)
    case e: CelebornPartitionReviveEvent => onPartitionRevive(e.workerRevives)
    case _ =>
  }

  override def onJobEnd(jobEnd: SparkListenerJobEnd): Unit = {
    // Flush per-job so that tasks finishing within the throttle interval of the
    // previous flush are not lost when the application stays alive but idle.
    mayUpdate(force = true)
  }

  override def onEnvironmentUpdate(environmentUpdate: SparkListenerEnvironmentUpdate): Unit = {
    val sparkProps = environmentUpdate.environmentDetails
      .getOrElse("Spark Properties", Seq.empty)
    if (!pluginEnabled) {
      val pluginClass = classOf[CelebornPlugin].getName
      // Spark loads plugins from both keys: `spark.plugins.defaultList` allows a
      // default plugin list in the config file that `spark.plugins` does not overwrite.
      // Keep in sync with SparkUtils.isCelebornPluginEnabled in the spark-3 module.
      val optedIn = sparkProps.exists { case (k, v) =>
        (k == "spark.plugins" || k == "spark.plugins.defaultList") &&
          v.split(",").exists(_.trim == pluginClass)
      }
      if (optedIn) {
        pluginEnabled = true
        kvstore.write(new CelebornExtensionEnabledUIData())
      } else {
        return
      }
    }
    val celebornProps = SparkUiCompat.redact(
      conf,
      sparkProps.filter { case (k, _) => k.startsWith("spark.celeborn.") })
      .sortBy(_._1)
    if (celebornProps.nonEmpty) {
      kvstore.write(new CelebornPropertiesUIData(celebornProps.toList))
    }
  }

  private def onShuffleAssignment(event: CelebornShuffleAssignmentEvent): Unit = {
    val slots = event.workerSlots.values
    val assignmentClass = classOf[ShuffleAssignmentUIData]
    val previous = shuffleAssignment(event.shuffleId)
    kvstore.write(ShuffleAssignmentUIData(
      event.shuffleId,
      event.appShuffleId,
      event.workerSlots.size,
      slots.sum,
      if (slots.isEmpty) 0 else slots.min,
      if (slots.isEmpty) 0 else slots.max,
      event.time))
    unreferencedRegistrations.remove(event.appShuffleId)
    unreferencedShuffleStatuses.remove((event.appShuffleId, event.shuffleId))
    val replaced = previous.filter(_.appShuffleId != event.appShuffleId)
    (replaced.toList ++ trimShuffles(assignmentClass)(_.id)).foreach { a =>
      removeUnreferencedShuffleStatus(a.appShuffleId, a.shuffleId)
      removeUnreferencedRegistration(a.appShuffleId)
    }

    assignedShuffles += 1
    event.workerSlots.foreach { case (worker, numSlots) =>
      workerShuffles(worker) = workerShuffles.getOrElse(worker, 0) + 1
      workerSlots(worker) = workerSlots.getOrElse(worker, 0) + numSlots
    }
    kvstore.write(WorkerSlotsUIData(assignedShuffles, workerShuffles.toMap, workerSlots.toMap))
  }

  // Written right away like shuffle assignments, since a revive can arrive after the last
  // throttled flush of an application that then stays idle.
  private def onPartitionRevive(revives: Map[String, Map[String, Int]]): Unit = {
    revives.foreach { case (worker, causes) =>
      val totals = workerRevives.getOrElseUpdate(worker, mutable.HashMap[String, Int]())
      causes.foreach { case (cause, n) => totals(cause) = totals.getOrElse(cause, 0) + n }
    }
    kvstore.write(WorkerRevivesUIData(workerRevives.map { case (worker, causes) =>
      worker -> causes.toMap
    }.toMap))
  }

  private def writeRegistration(e: CelebornRegisteredShuffleEvent): Unit = {
    kvstore.write(RegisteredShuffleUIData(
      e.appShuffleId,
      e.mappers,
      e.partitions,
      e.fallback,
      e.stageRerun))
    if (!e.fallback && !e.stageRerun) {
      unreferencedShuffleStatuses.remove((e.appShuffleId, e.appShuffleId))
    }
  }

  private def onShuffleStage(event: CelebornShuffleStageEvent): Unit = {
    // A physical mapping may have already created the row before the producer event.
    event.registration.filter(_.appShuffleId == event.appShuffleId).foreach(writeRegistration)
    val row = ShuffleStageUIData(event.appShuffleId, event.stageId, event.attempt, event.shuffleId)
    val rowClass = classOf[ShuffleStageUIData]
    if (row.shuffleId.isDefined || !hasShuffleStage(row)) {
      unreferencedRegistrations.remove(row.appShuffleId)
      lastObservedStageOrder += 1L
      kvstore.write(row.copy(observedOrder = lastObservedStageOrder))
      row.shuffleId.foreach { shuffleId =>
        kvstore.delete(rowClass, row.copy(shuffleId = None).id)
        unreferencedShuffleStatuses.remove((row.appShuffleId, shuffleId))
        event.fetchStatus.orElse(event.available.map(ShuffleStageUIData.legacyFetchStatus))
          .foreach(status => updateShuffleFetchStatus(row.appShuffleId, shuffleId, status))
      }
      trimShuffles(rowClass, ShuffleStageUIData.OBSERVED_ORDER)(_.id).foreach { row =>
        removeUnreferencedRegistration(row.appShuffleId)
        row.shuffleId.foreach(shuffleId =>
          removeUnreferencedShuffleStatus(row.appShuffleId, shuffleId))
      }
    }
  }

  private def hasShuffleStage(row: ShuffleStageUIData): Boolean = {
    val existing = kvstore.view(classOf[ShuffleStageUIData])
      .first(row.id).last(row.copy(shuffleId = Some(Int.MaxValue)).id).max(1L)
    Utils.tryWithResource(existing.closeableIterator())(_.hasNext)
  }

  private def updateShuffleFetchStatus(
      appShuffleId: Int,
      shuffleId: Int,
      status: FetchStatus,
      fromReducerResponse: Boolean = false): Unit = {
    val row = ShuffleFetchStatusUIData(appShuffleId, shuffleId, status, fromReducerResponse)
    val previous =
      try {
        Some(kvstore.read(classOf[ShuffleFetchStatusUIData], row.id))
      } catch {
        case _: NoSuchElementException => None
      }
    val changed = previous.forall { old =>
      val readReportedLoss = old.status == FetchStatus.SHUFFLE_DATA_LOST && old.fromReducerResponse
      status match {
        case FetchStatus.PENDING => false
        case FetchStatus.AVAILABLE =>
          old.status == FetchStatus.PENDING ||
            (readReportedLoss && fromReducerResponse)
        case FetchStatus.SHUFFLE_DATA_LOST =>
          old.status == FetchStatus.PENDING || old.status == FetchStatus.AVAILABLE ||
            (readReportedLoss && !fromReducerResponse)
        case FetchStatus.UNAVAILABLE => old.status != FetchStatus.UNAVAILABLE
      }
    }
    if (changed) {
      kvstore.write(row)
    }
    // Status events can arrive before their stage or assignment events.
    if (previous.isEmpty && !hasShuffleReference(appShuffleId, shuffleId)) {
      unreferencedShuffleStatuses.add((appShuffleId, shuffleId))
      if (unreferencedShuffleStatuses.size > retainedShuffles) {
        val oldest = unreferencedShuffleStatuses.head
        unreferencedShuffleStatuses.remove(oldest)
        kvstore.delete(classOf[ShuffleFetchStatusUIData], Array(oldest._1, oldest._2))
      }
    }
  }

  private def shuffleAssignment(shuffleId: Int): Option[ShuffleAssignmentUIData] = {
    try {
      Some(kvstore.read(classOf[ShuffleAssignmentUIData], shuffleId))
    } catch {
      case _: NoSuchElementException => None
    }
  }

  private def hasRegistrationReference(appShuffleId: Int): Boolean = {
    def references[T](rowClass: Class[T]): Boolean = {
      val rows = kvstore.view(rowClass).index("appShuffleId")
        .first(appShuffleId).last(appShuffleId).max(1L)
      Utils.tryWithResource(rows.closeableIterator())(_.hasNext)
    }
    references(classOf[ShuffleStageUIData]) || references(classOf[ShuffleAssignmentUIData])
  }

  private def removeUnreferencedRegistration(appShuffleId: Int): Unit = {
    if (!hasRegistrationReference(appShuffleId)) {
      deleteRegistration(appShuffleId)
    }
  }

  private def deleteRegistration(appShuffleId: Int): Unit = {
    val direct = hasDirectRegistration(appShuffleId)
    kvstore.delete(classOf[RegisteredShuffleUIData], appShuffleId)
    if (direct) {
      removeUnreferencedShuffleStatus(appShuffleId, appShuffleId)
    }
  }

  private def hasDirectRegistration(appShuffleId: Int): Boolean = {
    try {
      val registration = kvstore.read(classOf[RegisteredShuffleUIData], appShuffleId)
      !registration.fallback && !registration.stageRerun
    } catch {
      case _: NoSuchElementException => false
    }
  }

  private def hasShuffleReference(appShuffleId: Int, shuffleId: Int): Boolean = {
    (appShuffleId == shuffleId && hasDirectRegistration(appShuffleId)) ||
    shuffleAssignment(shuffleId).exists(_.appShuffleId == appShuffleId) || {
      val stages = kvstore.view(classOf[ShuffleStageUIData])
        .index(ShuffleStageUIData.PHYSICAL_SHUFFLE_ID)
        .first(shuffleId).last(shuffleId)
      Utils.tryWithResource(stages.closeableIterator()) { iter =>
        iter.asScala.exists(_.appShuffleId == appShuffleId)
      }
    }
  }

  private def removeUnreferencedShuffleStatus(appShuffleId: Int, shuffleId: Int): Unit = {
    if (!hasShuffleReference(appShuffleId, shuffleId)) {
      kvstore.delete(classOf[ShuffleFetchStatusUIData], Array(appShuffleId, shuffleId))
    }
  }

  private def trimShuffles[T](
      uiDataClass: Class[T],
      index: String = KVIndex.NATURAL_INDEX_NAME)(key: T => Any): List[T] = {
    val excess = kvstore.count(uiDataClass) - retainedShuffles
    if (excess <= 0) {
      Nil
    } else {
      val dropped = Utils.tryWithResource(
        kvstore.view(uiDataClass).index(index).max(excess).closeableIterator())(_.asScala.toList)
      dropped.foreach(row => kvstore.delete(uiDataClass, key(row)))
      dropped
    }
  }

  override def onApplicationEnd(applicationEnd: SparkListenerApplicationEnd): Unit = {
    mayUpdate(force = true)
    logInfo("CelebornListener: application ended, final flush completed")
  }

  /** Flushes the current aggregations immediately, bypassing the throttle. */
  def flush(): Unit = {
    lastUpdateTimestamp.set(System.currentTimeMillis())
    flushAggregations()
  }

  private def mayUpdate(force: Boolean = false): Unit = {
    val now = System.currentTimeMillis()
    val last = lastUpdateTimestamp.get()
    if (!force && (last != -1L && (now - last) < updateIntervalMillis)) {
      return
    }
    if (lastUpdateTimestamp.compareAndSet(last, now) || force) {
      flushAggregations()
    }
  }

  private def flushAggregations(): Unit = {
    if (!pluginEnabled) {
      return
    }
    try {
      kvstore.write(AggregatedTaskInfoUIData(
        totalWriteBytes.get(),
        TimeUnit.NANOSECONDS.toMillis(totalWriteTimeNs.get()),
        totalReadBytes.get(),
        totalFetchWaitTimeMs.get(),
        totalTaskDurationMs.get(),
        totalUncompressedWriteBytes.get(),
        totalCompressedWriteBytes.get()))
    } catch {
      case e: Exception =>
        logWarning("Failed to flush CelebornListener aggregations", e)
    }
  }
}
