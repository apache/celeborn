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

import java.lang.ref.WeakReference
import java.util
import java.util.concurrent.TimeUnit

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.util.Try

import org.apache.spark.{ShuffleDependency, SparkContext, SparkEnv}
import org.apache.spark.api.plugin.{DriverPlugin, PluginContext, SparkPlugin}
import org.apache.spark.internal.Logging
import org.apache.spark.internal.config.Status.MAX_RETAINED_STAGES
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerStageSubmitted}
import org.apache.spark.shuffle.celeborn.ui.CelebornUITab

import org.apache.celeborn.client.listener.ShuffleMappingListener
import org.apache.celeborn.client.listener.ShuffleMappingListener.FetchStatus

/**
 * SparkPlugin entry point for the Celeborn UI extension.
 *
 * Configure via:
 * {{{
 *   spark.plugins=org.apache.spark.shuffle.celeborn.CelebornPlugin
 * }}}
 */
class CelebornPlugin extends SparkPlugin {

  override def driverPlugin(): DriverPlugin = new CelebornDriverPlugin()

  override def executorPlugin(): org.apache.spark.api.plugin.ExecutorPlugin = null
}

private class CelebornDriverPlugin extends DriverPlugin with Logging {

  private var sc: SparkContext = _
  private var listener: CelebornListener = _

  override def init(
      sc: SparkContext,
      ctx: PluginContext): util.Map[String, String] = {
    logInfo("Initializing CelebornDriverPlugin...")
    this.sc = sc
    val kvStore = sc.statusStore.store
    listener = new CelebornListener(kvStore, sc.conf)
    listener.register(sc)
    // The event is recorded in the event log and the listener persists it into
    // the KVStore, for the live UI and History Server replay alike.
    sc.listenerBus.post(CelebornBuildInfoEvent(
      version = org.apache.celeborn.ProjectConstants.VERSION,
      commitId = org.apache.celeborn.ProjectConstants.getGitCommitId,
      revision = org.apache.celeborn.ProjectConstants.REVISION))
    java.util.Collections.emptyMap[String, String]()
  }

  override def registerMetrics(
      appId: String,
      ctx: PluginContext): Unit = {
    sc.ui.foreach { ui =>
      new CelebornUITab(new CelebornStatusStore(ui.store.store), ui)
    }
    // Not in init: Spark 4 initializes the shuffle manager after the driver plugins.
    SparkEnv.get.shuffleManager match {
      case manager: SparkShuffleManager =>
        registerShuffleDetails(manager)
        val commitPostLock = new Object
        manager.registerShuffleCommitListener {
          (shuffleId, commitFilesTimeMs, files, bytes, minEpoch, maxEpoch, dataLost) =>
            val event = CelebornShuffleCommitEvent(
              shuffleId,
              commitFilesTimeMs,
              dataLost,
              Some(files),
              Some(bytes),
              Option(minEpoch).filter(_ >= 0),
              Option(maxEpoch).filter(_ >= 0),
              Some(System.currentTimeMillis()))
            // Spark enqueues each post separately for live listeners and the event log.
            // Both must observe the same commit order when evicting older rows.
            commitPostLock.synchronized {
              sc.listenerBus.post(event)
            }
        }
        manager.registerShuffleAssignmentListener((shuffleId, appShuffleId, workerSlots) =>
          sc.listenerBus.post(CelebornShuffleAssignmentEvent(
            shuffleId,
            appShuffleId,
            workerSlots.asScala.map { case (worker, slots) => worker -> slots.intValue }.toMap,
            Some(System.currentTimeMillis()))))
        manager.registerPartitionReviveListener((shuffleId, appShuffleId, workerRevives) =>
          sc.listenerBus.post(CelebornPartitionReviveEvent(
            shuffleId,
            appShuffleId,
            workerRevives.asScala.map { case (worker, causes) =>
              worker -> causes.asScala.map { case (cause, n) => cause.name -> n.intValue }.toMap
            }.toMap)))
        sc.listenerBus.post(CelebornPartitionReviveReportingEvent())
        manager.registerExcludedWorkersListener((excludedWorkers, shuttingWorkers) =>
          sc.listenerBus.post(CelebornExcludedWorkersEvent(
            System.currentTimeMillis(),
            excludedWorkers,
            shuttingWorkers)))
      case other =>
        logInfo("Shuffle assignments and partition revives are not reported by shuffle manager " +
          s"${Option(other).map(_.getClass.getName).orNull}.")
    }
  }

  override def shutdown(): Unit = {}

  private def registerShuffleDetails(manager: SparkShuffleManager): Unit = {
    val timeouts = new ShuffleRegistrationTimeouts()
    manager.registerShuffleRegistrationListener(
      new SparkShuffleManager.ShuffleRegistrationListener {
        override def onShuffleRegistered(
            id: Int,
            dependency: ShuffleDependency[_, _, _],
            fallback: Boolean,
            stageRerun: Boolean): Unit = {
          val mappers = dependency.rdd.getNumPartitions
          val expired = timeouts.register(id, new WeakReference(dependency))
          if (expired.nonEmpty) {
            sc.listenerBus.post(CelebornShuffleRegistrationsRemoved(expired, onlyIfPending = true))
          }
          sc.listenerBus.post(CelebornRegisteredShuffleEvent(
            id,
            mappers,
            dependency.partitioner.numPartitions,
            fallback,
            stageRerun))
          if (!fallback && !stageRerun) {
            val status = if (mappers == 0) FetchStatus.AVAILABLE else FetchStatus.PENDING
            sc.listenerBus.post(CelebornShuffleFetchStatusEvent(id, id, status))
          }
        }

        override def onShuffleUnregistered(id: Int): Unit = {
          timeouts.remove(id)
          sc.listenerBus.post(CelebornShuffleRegistrationsRemoved(List(id), onlyIfPending = false))
        }
      })

    sc.addSparkListener(new CelebornShuffleStageListener(timeouts, listener.onOtherEvent))
    // LiveListenerBus rejects new posts during shutdown. Record the association on the
    // event logger's own queue as it drains the original stage submission.
    sc.eventLogger.foreach(logger =>
      sc.listenerBus.addToEventLogQueue(new CelebornShuffleStageListener(
        timeouts,
        logger.onOtherEvent)))

    val retainedStages = sc.conf.get(MAX_RETAINED_STAGES)
    val mappings = mutable.LinkedHashMap.empty[(Int, Int, Int), (Int, FetchStatus)]
    manager.registerShuffleMappingListener(new ShuffleMappingListener {
      override def onReducerFileGroupResponse(
          appId: Int,
          shuffleId: Int,
          status: FetchStatus): Unit =
        sc.listenerBus.post(CelebornShuffleFetchStatusEvent(
          appId,
          shuffleId,
          status,
          fromReducerResponse = true))

      override def onShuffleMapped(
          appId: Int,
          identifier: String,
          shuffleId: Int,
          status: FetchStatus): Unit = {
        if (status == FetchStatus.UNAVAILABLE) {
          sc.listenerBus.post(CelebornShuffleFetchStatusEvent(appId, shuffleId, status))
        } else {
          SparkCommonUtils.decodeAppShuffleIdentifier(identifier) match {
            case Array(id, stage, attempt) if id == appId.toString =>
              for {
                stageId <- Try(stage.toInt).toOption
                attemptId <- Try(attempt.toInt).toOption
              } mappings.synchronized {
                val key = (appId, stageId, attemptId)
                val mapping = (shuffleId, status)
                val previous = mappings.get(key)
                if (!previous.contains(mapping)) {
                  if (previous.exists(_._1 == shuffleId)) {
                    sc.listenerBus.post(CelebornShuffleFetchStatusEvent(appId, shuffleId, status))
                  } else {
                    sc.listenerBus.post(CelebornShuffleStageEvent(
                      appId,
                      stageId,
                      attemptId,
                      Some(shuffleId),
                      fetchStatus = Some(status)))
                  }
                  mappings.update(key, mapping)
                  if (mappings.size > retainedStages) {
                    mappings.remove(mappings.head._1)
                  }
                }
              }
            case _ =>
              sc.listenerBus.post(CelebornShuffleFetchStatusEvent(appId, shuffleId, status))
          }
        }
      }
    })
  }
}

// Spark can skip unregister for dependencies abandoned before scheduling. Give them a week
// before checking for collection, and recheck live dependencies a week later. Decide once on
// the driver so a slow listener queue cannot observe a later clock or garbage collection.
private[celeborn] class ShuffleRegistrationTimeouts(
    nanoTime: () => Long = () => System.nanoTime()) {
  private val pending = mutable.LinkedHashMap.empty[Int, (Long, WeakReference[AnyRef])]
  private val timeout = TimeUnit.DAYS.toNanos(7)

  def register(id: Int, dependency: WeakReference[AnyRef]): List[Int] = synchronized {
    val now = nanoTime()
    var expired = List.empty[Int]
    while (pending.headOption.exists { case (_, (since, _)) => now - since >= timeout }) {
      val (shuffleId, (_, ref)) = pending.head
      pending.remove(shuffleId)
      if (ref.get() == null) {
        expired = shuffleId :: expired
      } else {
        pending(shuffleId) = (now, ref)
      }
    }
    pending(id) = (now, dependency)
    expired
  }

  def remove(id: Int): Unit = synchronized {
    pending.remove(id)
  }
}

private[celeborn] class CelebornShuffleStageListener(
    timeouts: ShuffleRegistrationTimeouts,
    record: CelebornShuffleStageEvent => Unit) extends SparkListener {

  // A producer submission may be queued ahead of a timeout. Apply both in queue order.
  private val pending = mutable.HashMap.empty[Int, CelebornRegisteredShuffleEvent]
  private val started = mutable.HashMap.empty[Int, CelebornRegisteredShuffleEvent]

  override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
    case e: CelebornRegisteredShuffleEvent => pending(e.appShuffleId) = e
    case CelebornShuffleRegistrationsRemoved(ids, onlyIfPending) =>
      ids.foreach { id =>
        pending.remove(id)
        if (!onlyIfPending) started.remove(id)
      }
    case _ =>
  }

  override def onStageSubmitted(event: SparkListenerStageSubmitted): Unit = {
    val stage = event.stageInfo
    stage.shuffleDepId.foreach { id =>
      record(CelebornShuffleStageEvent(
        id,
        stage.stageId,
        stage.attemptNumber(),
        None,
        registration = startProducer(id)))
    }
  }

  def startProducer(id: Int): Option[CelebornRegisteredShuffleEvent] = {
    pending.remove(id).foreach { registration =>
      timeouts.remove(id)
      started(id) = registration
    }
    started.get(id)
  }
}
