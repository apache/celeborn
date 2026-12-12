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

import java.net.URLEncoder
import java.nio.charset.StandardCharsets.UTF_8

import scala.util.Try
import scala.xml.{Node, Text}

import org.apache.spark.shuffle.celeborn.RegisteredShuffleRow
import org.apache.spark.shuffle.celeborn.ui.SparkServletBridge.HttpServletRequest
import org.apache.spark.ui.{PagedDataSource, PagedTable, UIUtils}

import org.apache.celeborn.client.listener.ShuffleMappingListener.FetchStatus

private[ui] class RegisteredShufflesTable(parent: CelebornUITab, request: HttpServletRequest)
  extends PagedTable[RegisteredShuffleRow] {

  private val section = "aggregated-celebornRegisteredShuffles"
  private val base = UIUtils.prependBaseUri(request, parent.basePath, s"/${parent.prefix}/")
  private val stagePath = UIUtils.prependBaseUri(request, parent.basePath, "/stages/stage/")
  private val columns = Seq(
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
  private val requestedPage = intParameter(pageNumberFormField).filter(_ > 0)
  private val requestedSize = intParameter(pageSizeFormField).filter(_ > 0)
  private val pageSize = requestedSize.fold(25)(_.min(200))
  private val sortColumn = Option(request.getParameter("registered.sort")).filter(name =>
    columns.exists(_._1 == name))
  private val descending = Option(request.getParameter("registered.desc")).contains("true")
  private val filter = Option(request.getParameter("sparkShuffleId")).map(_.trim).filter(_.nonEmpty)
  private val shuffleId = filter.flatMap(value => Try(value.toInt).toOption.filter(_ >= 0))
  private val validFilter = filter.isEmpty || shuffleId.isDefined
  private val retainedRows = parent.store.registeredShuffles()
  private val filteredRows =
    if (validFilter) retainedRows.filter(row => shuffleId.forall(_ == row.appShuffleId))
    else Seq.empty
  private val rows = columns.find(c => sortColumn.contains(c._1)).fold(filteredRows) {
    case (_, ordering) => filteredRows.sorted(if (descending) ordering.reverse else ordering)
  }

  override val dataSource: PagedDataSource[RegisteredShuffleRow] =
    new PagedDataSource[RegisteredShuffleRow](pageSize) {
      override protected def dataSize: Int = rows.size
      override protected def sliceData(from: Int, to: Int): Seq[RegisteredShuffleRow] =
        rows.slice(from, to)
    }

  def render(): Seq[Node] = {
    val open = requestedPage.isDefined || requestedSize.isDefined || sortColumn.isDefined ||
      filter.isDefined
    val arrow = if (open) "arrow-open" else "arrow-closed"
    val body = s"$section collapsible-table" + (if (open) "" else " collapsed")
    val formParams = Seq(pageSizeFormField -> pageSize.toString, pageNumberFormField -> "1") ++
      sortParameters
    <span class="collapse-aggregated-celebornRegisteredShuffles collapse-table"
        onClick="collapseTable('collapse-aggregated-celebornRegisteredShuffles',
          'aggregated-celebornRegisteredShuffles')">
      <h4><span class={s"collapse-table-arrow $arrow"}></span><a>Registered Shuffles</a></h4>
    </span> ++
      <div id={section} class={body}>
        <p>{s"Retained ${retainedRows.size} records."}</p>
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
        </form>
        {
        if (!validFilter) {
          <p>Enter a non-negative Spark shuffle ID.</p>
        } else if (rows.isEmpty) {
          <p>{
            if (filter.isDefined) "No matching shuffles."
            else "No registered shuffle details recorded."
          }</p>
        } else {
          val lastPage = (rows.size - 1) / pageSize + 1
          table(requestedPage.fold(1)(_.min(lastPage)))
        }
      }
      </div>
  }

  override def tableId: String = "registered-table"

  override def tableCssClass: String =
    "table table-bordered table-sm table-striped table-head-clickable table-cell-width-limited"

  override def pageSizeFormField: String = "registered.pageSize"

  override def pageNumberFormField: String = "registered.page"

  override def headers: Seq[Node] = {
    <thead>
      <tr>{
      columns.map { case (name, _) =>
        val selected = sortColumn.contains(name)
        val reverse = selected && !descending
        val href = path(filterParameters ++ Seq(
          "registered.sort" -> name,
          "registered.desc" -> reverse.toString,
          pageSizeFormField -> pageSize.toString))
        val arrow = if (!selected) "" else if (descending) " ▾" else " ▴"
        <th><a href={href}>{name + arrow}</a></th>
      }
    }</tr>
    </thead>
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

  override def pageLink(number: Int): String =
    path(filterParameters ++ sortParameters ++ Seq(
      pageNumberFormField -> number.toString,
      pageSizeFormField -> pageSize.toString))

  override def goButtonFormPath: String = path(filterParameters ++ sortParameters)

  private def column[A: Ordering](
      name: String)(key: RegisteredShuffleRow => A): (String, Ordering[RegisteredShuffleRow]) =
    name -> Ordering.by(key)

  private def intParameter(name: String): Option[Int] =
    Option(request.getParameter(name)).flatMap(value => Try(value.toInt).toOption)

  private def filterParameters: Seq[(String, String)] =
    shuffleId.map(id => "sparkShuffleId" -> id.toString).toSeq

  private def sortParameters: Seq[(String, String)] = sortColumn.toSeq.flatMap(name =>
    Seq("registered.sort" -> name, "registered.desc" -> descending.toString))

  private def path(parameters: Seq[(String, String)]): String = {
    val query = parameters.map { case (name, value) =>
      s"$name=${URLEncoder.encode(value, UTF_8.name())}"
    }.mkString("&")
    s"$base?$query#$section"
  }
}
