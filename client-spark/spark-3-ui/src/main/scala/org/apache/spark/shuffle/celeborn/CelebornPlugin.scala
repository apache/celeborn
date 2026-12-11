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

import java.util

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.util.Try

import org.apache.spark.{SparkContext, SparkEnv}
import org.apache.spark.api.plugin.{DriverPlugin, PluginContext, SparkPlugin}
import org.apache.spark.internal.Logging
import org.apache.spark.internal.config.Status.MAX_RETAINED_STAGES
import org.apache.spark.scheduler.{SparkListener, SparkListenerStageSubmitted}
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
        manager.registerShuffleAssignmentListener((shuffleId, appShuffleId, workerSlots) =>
          sc.listenerBus.post(CelebornShuffleAssignmentEvent(
            shuffleId,
            appShuffleId,
            workerSlots.asScala.map { case (worker, slots) => worker -> slots.intValue }.toMap)))
        manager.registerPartitionReviveListener((shuffleId, appShuffleId, workerRevives) =>
          sc.listenerBus.post(CelebornPartitionReviveEvent(
            shuffleId,
            appShuffleId,
            workerRevives.asScala.map { case (worker, causes) =>
              worker -> causes.asScala.map { case (cause, n) => cause.name -> n.intValue }.toMap
            }.toMap)))
        sc.listenerBus.post(CelebornPartitionReviveReportingEvent())
      case other =>
        logInfo("Shuffle assignments and partition revives are not reported by shuffle manager " +
          s"${Option(other).map(_.getClass.getName).orNull}.")
    }
  }

  override def shutdown(): Unit = {}

  private def registerShuffleDetails(manager: SparkShuffleManager): Unit = {
    manager.registerShuffleRegistrationListener((id, mappers, partitions, fallback, stageRerun) => {
      sc.listenerBus.post(CelebornRegisteredShuffleEvent(
        id,
        mappers,
        partitions,
        fallback,
        stageRerun))
      if (!fallback && !stageRerun) {
        val status = if (mappers == 0) FetchStatus.AVAILABLE else FetchStatus.PENDING
        sc.listenerBus.post(CelebornShuffleFetchStatusEvent(id, id, status))
      }
    })

    def stageListener(record: CelebornShuffleStageEvent => Unit): SparkListener =
      new SparkListener {
        override def onStageSubmitted(event: SparkListenerStageSubmitted): Unit = {
          val stage = event.stageInfo
          stage.shuffleDepId.foreach { shuffleId =>
            record(CelebornShuffleStageEvent(shuffleId, stage.stageId, stage.attemptNumber(), None))
          }
        }
      }
    sc.addSparkListener(stageListener(listener.onOtherEvent))
    // LiveListenerBus rejects new posts during shutdown. Record the association on the
    // event logger's own queue as it drains the original stage submission.
    sc.eventLogger.foreach(logger =>
      sc.listenerBus.addToEventLogQueue(stageListener(logger.onOtherEvent)))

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
        if (status == FetchStatus.UNAVAILABLE || status == FetchStatus.SHUFFLE_DATA_LOST) {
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
