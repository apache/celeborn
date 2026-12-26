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

package org.apache.spark.shuffle.celeborn.ui

import java.nio.charset.StandardCharsets

import scala.io.Source
import scala.xml.{Node, Unparsed}

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import org.apache.spark.shuffle.celeborn.CelebornStatusStore
import org.apache.spark.ui.UIUtils
import org.apache.spark.util.Utils

/**
 * Charts the excluded and shutting down workers of the application over time, above the
 * shuffles from slot allocation to their final commit.
 */
private[celeborn] object ExcludedWorkersTimeline {

  private lazy val script: String = Utils.tryWithResource(
    getClass.getResourceAsStream("excluded-workers-timeline.js")) { in =>
    Source.fromInputStream(in, StandardCharsets.UTF_8.name).mkString
  }

  private val mapper = new ObjectMapper().registerModule(DefaultScalaModule)

  def render(store: CelebornStatusStore, now: Long = System.currentTimeMillis()): Seq[Node] = {
    val changes = store.excludedWorkerChanges()
    val shuffles = shuffleBars(store)
    if (changes.isEmpty && shuffles.isEmpty) {
      return Nil
    }

    val times =
      changes.map(_.time) ++ shuffles.flatMap(shuffle => shuffle.start +: shuffle.end.toSeq)
    val (appStart, appEnd) = store.applicationTimes().getOrElse((times.min, None))
    val start = math.min(appStart, times.min)
    val end = math.max(appEnd.getOrElse(now), times.max)
    val data = Map(
      "start" -> start,
      "end" -> end,
      "changes" -> changes.map(change =>
        Map(
          "time" -> change.time,
          "excluded" -> change.excludedWorkers,
          "shutting" -> change.shuttingWorkers)),
      "shuffles" -> shuffles)
    // Keeps the JSON from closing the script element.
    val json = mapper.writeValueAsString(data).replace("<", "\\u003c")

    <span class="collapse-aggregated-celebornExcludedWorkers collapse-table"
        onClick="collapseTable('collapse-aggregated-celebornExcludedWorkers',
        'aggregated-celebornExcludedWorkers')">
      <h4>
        <span class="collapse-table-arrow arrow-closed"></span>
        <a>Excluded Workers Timeline</a>
      </h4>
    </span> ++
      <div class="aggregated-celebornExcludedWorkers collapsible-table collapsed">
        <p>
          Excluded and shutting down workers: no shuffle gets new
          slots on them. A worker stays excluded until the exclusion expires
          (celeborn.client.excludedWorker.expireTimeout) or the Master stops reporting it.
          Hover over the chart for the counts at that time.
          {
        if (shuffles.nonEmpty) {
          "Each bar below spans a shuffle from slot allocation to its final commit."
        } else {
          ""
        }
      }
        </p>
        <style>
          .vis-item.celeborn-shuffle {{ background-color: #d5ddf6; border-color: #97b0f8; }}
          .vis-item.celeborn-shuffle-uncommitted {{
            background-color: #ffffff; border-color: #97b0f8; border-style: dashed;
          }}
          .vis-item.celeborn-shuffle-lost {{ background-color: #f8d7da; border-color: #dc3545; }}
          #celeborn-excluded-workers-shuffles .vis-item .vis-item-content {{ padding: 1px 5px; }}
        </style>
        <div style="position: relative;">
          <div id="celeborn-excluded-workers-graph"></div>
          <div id="celeborn-excluded-workers-shuffles"></div>
          <div id="celeborn-excluded-workers-tooltip" style="display: none; position: absolute;
            z-index: 100; padding: 6px 8px; pointer-events: none; white-space: nowrap;
            background: #ffffff; border: 1px solid #cccccc; border-radius: 4px;
            box-shadow: 0 2px 6px rgba(0, 0, 0, 0.2); font-size: 12px;"></div>
        </div>
        <script>{Unparsed(script)}</script>
        <script>{Unparsed(s"drawCelebornExcludedWorkers($json);")}</script>
      </div>
  }

  private def shuffleBars(store: CelebornStatusStore): Seq[ShuffleBar] = {
    val commits = store.shuffleCommits().map(commit => commit.shuffleId -> commit).toMap
    val stages = store.registeredShuffles().flatMap(row =>
      for {
        shuffleId <- row.shuffleId
        stage <- row.stage
      } yield shuffleId -> s"stage ${stage.stageId} attempt ${stage.attempt}")
      .groupBy(_._1).map { case (shuffleId, labels) => shuffleId -> labels.map(_._2) }
    store.shuffleAssignments().flatMap { assignment =>
      assignment.assignedTime.map { assigned =>
        val commit = commits.get(assignment.shuffleId)
        val result = commit match {
          case Some(c) if c.dataLost => "final commit lost data"
          case Some(c) => s"final commit took ${UIUtils.formatDuration(c.commitFilesTimeMs)}"
          case None => "not committed"
        }
        val details = Seq(
          s"Celeborn shuffle ${assignment.shuffleId}",
          s"Spark shuffle ${assignment.appShuffleId}") ++
          stages.getOrElse(assignment.shuffleId, Nil).distinct.sorted ++
          Seq(s"${assignment.workers} workers", s"${assignment.slots} slots", result)
        ShuffleBar(
          assignment.shuffleId,
          s"Shuffle ${assignment.shuffleId}",
          details.mkString(", "),
          assigned.longValue,
          commit.flatMap(_.committedTime).map(_.longValue),
          commit.exists(_.dataLost))
      }
    }
  }
}

private case class ShuffleBar(
    id: Int,
    content: String,
    title: String,
    start: Long,
    end: Option[Long],
    dataLost: Boolean)
