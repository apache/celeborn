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

import scala.util.Try
import scala.xml.{Node, Text}

import org.apache.spark.shuffle.celeborn.RegisteredShuffleRow
import org.apache.spark.shuffle.celeborn.ui.SparkServletBridge.HttpServletRequest
import org.apache.spark.ui.UIUtils

import org.apache.celeborn.client.listener.ShuffleMappingListener.FetchStatus

private[ui] class RegisteredShufflesTable(
    parent: CelebornUITab,
    request: HttpServletRequest,
    commitParameters: Seq[(String, String)])
  extends CelebornPagedTable[RegisteredShuffleRow](
    parent,
    request,
    "registered",
    "aggregated-celebornRegisteredShuffles",
    commitParameters) {

  private val stagePath = UIUtils.prependBaseUri(request, parent.basePath, "/stages/stage/")
  override protected val columns = Seq(
    column("Stage Id - Attempt Number")(_.stage.map(s => (s.stageId, s.attempt))),
    column("Spark Shuffle ID")(_.appShuffleId),
    column("Celeborn Shuffle ID")(_.shuffleId),
    column("Mappers Number")(_.registration.map(_.mappers)),
    column("Partition Number")(_.registration.map(_.partitions)),
    column("Workers")(_.assignment.map(_.workers)),
    column("Reserved Slots")(_.assignment.map(_.slots)),
    column("Slots per Worker (Min / Avg / Max)")(_.assignment.map(_.maxWorkerSlots)),
    column("Fetch Status") { row =>
      val fallback = row.registration.exists(_.fallback)
      val status = if (fallback) None else row.fetchStatus
      (fallback, status.map(_.ordinal()))
    })
  private val filter = Option(request.getParameter("sparkShuffleId")).map(_.trim).filter(_.nonEmpty)
  private val shuffleId = filter.flatMap(value => Try(value.toInt).toOption.filter(_ >= 0))
  private val validFilter = filter.isEmpty || shuffleId.isDefined
  private val retainedRows = parent.store.registeredShuffles()
  override protected val visibleRows =
    if (validFilter) retainedRows.filter(row => shuffleId.forall(_ == row.appShuffleId))
    else Seq.empty

  def render(): Seq[Node] = {
    val formParams = otherTableParameters ++ sortParameters ++
      Seq(pageSizeFormField -> pageSize.toString, pageNumberFormField -> "1")
    val content =
      if (!validFilter) {
        <p>Enter a non-negative Spark shuffle ID.</p>
      } else if (visibleRows.isEmpty) {
        <p>{
          if (filter.isDefined) "No matching shuffles."
          else "No registered shuffle details recorded."
        }</p>
      } else {
        renderPage()
      }
    renderSection("Registered Shuffles", filter.isDefined) {
      <p>{s"Retained ${retainedRows.size} records."}</p> ++
        <form action={s"$base#$section"} method="get" class="form-inline">
          <label for="registered-spark-shuffle-id">Spark Shuffle ID</label>
          <input id="registered-spark-shuffle-id" type="number" min="0" name="sparkShuffleId"
                 value={filter.getOrElse("")}/>
          {
          formParams.map { case (name, value) =>
            <input type="hidden" name={name} value={value}/>
          }
        }
          <button type="submit">Filter</button>
        </form> ++ content
    }
  }

  override def row(value: RegisteredShuffleRow): Seq[Node] = {
    val stage = value.stage.map { s =>
      val label = Text(s"${s.stageId}-${s.attempt}")
      if (parent.store.hasStageAttempt(s.stageId, s.attempt)) {
        <a href={s"$stagePath?id=${s.stageId}&attempt=${s.attempt}"}>{label}</a>
      } else {
        label
      }
    }.getOrElse[Node](Text(""))
    val slots = value.assignment.filter(_.workers > 0).map { a =>
      f"${a.minWorkerSlots} / ${a.slots.toDouble / a.workers}%.1f / ${a.maxWorkerSlots}"
    }
    val (statusText, statusClass) =
      if (value.registration.exists(_.fallback)) {
        ("Spark fallback", "")
      } else {
        value.fetchStatus match {
          case Some(FetchStatus.PENDING) => ("Pending", "text-warning")
          case Some(FetchStatus.AVAILABLE) => ("Available", "text-success")
          case Some(FetchStatus.SHUFFLE_DATA_LOST) => ("Shuffle data lost", "text-danger")
          case Some(FetchStatus.UNAVAILABLE) => ("Unavailable", "text-danger")
          case None => ("", "")
        }
      }
    <tr>
      <td>{stage}</td>
      <td>{value.appShuffleId}</td>
      <td>{value.shuffleId.map(_.toString).getOrElse("")}</td>
      <td>{value.registration.map(_.mappers.toString).getOrElse("")}</td>
      <td>{value.registration.map(_.partitions.toString).getOrElse("")}</td>
      <td>{value.assignment.map(_.workers.toString).getOrElse("")}</td>
      <td>{value.assignment.map(_.slots.toString).getOrElse("")}</td>
      <td>{slots.getOrElse("")}</td>
      <td class={statusClass}>
        {statusText}
      </td>
    </tr>
  }

  override protected def filterParameters: Seq[(String, String)] =
    shuffleId.map(id => "sparkShuffleId" -> id.toString).toSeq
}
