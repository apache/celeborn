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
    column("Fetch Status")(row =>
      (row.registration.exists(_.fallback), row.stage.flatMap(_.available))))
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
      <a href={s"$stagePath?id=${s.stageId}&attempt=${s.attempt}"}>{
        s"${s.stageId}-${s.attempt}"
      }</a>
    }.getOrElse[Node](Text(""))
    val slots = value.assignment.filter(_.workers > 0).map { a =>
      f"${a.minWorkerSlots} / ${a.slots.toDouble / a.workers}%.1f / ${a.maxWorkerSlots}"
    }
    val fetchStatus = value.stage.flatMap(_.available)
    val statusText =
      if (value.registration.exists(_.fallback)) "Spark fallback"
      else fetchStatus.map(available => if (available) "Available" else "Unavailable").getOrElse("")
    <tr>
      <td>{stage}</td>
      <td>{value.appShuffleId}</td>
      <td>{value.shuffleId.map(_.toString).getOrElse("")}</td>
      <td>{value.registration.map(_.mappers.toString).getOrElse("")}</td>
      <td>{value.registration.map(_.partitions.toString).getOrElse("")}</td>
      <td>{value.assignment.map(_.workers.toString).getOrElse("")}</td>
      <td>{value.assignment.map(_.slots.toString).getOrElse("")}</td>
      <td>{slots.getOrElse("")}</td>
      <td class={fetchStatus.map(available => if (available) "text-success" else "text-danger").getOrElse("")}>
        {statusText}
      </td>
    </tr>
  }

  override protected def filterParameters: Seq[(String, String)] =
    shuffleId.map(id => "sparkShuffleId" -> id.toString).toSeq
}
