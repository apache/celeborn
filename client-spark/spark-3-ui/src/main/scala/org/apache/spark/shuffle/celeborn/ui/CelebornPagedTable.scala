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
import scala.xml.Node

import org.apache.spark.shuffle.celeborn.ui.SparkServletBridge.HttpServletRequest
import org.apache.spark.ui.{PagedDataSource, PagedTable, UIUtils}

abstract private[ui] class CelebornPagedTable[A](
    parent: CelebornUITab,
    request: HttpServletRequest,
    parameterPrefix: String,
    protected val section: String,
    protected val otherTableParameters: Seq[(String, String)])
  extends PagedTable[A] {

  protected def columns: Seq[(String, Ordering[A])]
  protected def visibleRows: Seq[A]
  protected def filterParameters: Seq[(String, String)] = Seq.empty

  protected val base = UIUtils.prependBaseUri(request, parent.basePath, s"/${parent.prefix}/")
  private val requestedPage = positiveParameter(pageNumberFormField)
  private val requestedSize = positiveParameter(pageSizeFormField)
  protected val pageSize = requestedSize.fold(25)(_.min(200))
  private lazy val sortColumn =
    Option(request.getParameter(s"$parameterPrefix.sort")).filter(name =>
      columns.exists(_._1 == name))
  private val descending = Option(request.getParameter(s"$parameterPrefix.desc")).contains("true")
  private lazy val sortedRows = columns.find(c => sortColumn.contains(c._1)).fold(visibleRows) {
    case (_, ordering) => visibleRows.sorted(if (descending) ordering.reverse else ordering)
  }

  override val dataSource: PagedDataSource[A] = new PagedDataSource[A](pageSize) {
    override protected def dataSize: Int = sortedRows.size
    override protected def sliceData(from: Int, to: Int): Seq[A] = sortedRows.slice(from, to)
  }

  override def tableId: String = s"$parameterPrefix-table"
  override def pageSizeFormField: String = s"$parameterPrefix.pageSize"
  override def pageNumberFormField: String = s"$parameterPrefix.page"

  override def tableCssClass: String =
    "table table-bordered table-sm table-striped table-head-clickable table-cell-width-limited"

  override def headers: Seq[Node] = {
    <thead>
      <tr>{
      columns.map { case (name, _) =>
        val selected = sortColumn.contains(name)
        val reverse = selected && !descending
        val href = path(filterParameters ++ Seq(
          s"$parameterPrefix.sort" -> name,
          s"$parameterPrefix.desc" -> reverse.toString,
          pageSizeFormField -> pageSize.toString))
        val arrow = if (!selected) "" else if (descending) " ▾" else " ▴"
        <th><a href={href}>{name + arrow}</a></th>
      }
    }</tr>
    </thead>
  }

  override def pageLink(number: Int): String =
    path(filterParameters ++ sortParameters ++ Seq(
      pageNumberFormField -> number.toString,
      pageSizeFormField -> pageSize.toString))

  override def goButtonFormPath: String = path(filterParameters ++ sortParameters)

  final protected def renderSection(
      title: String,
      forceOpen: Boolean = false)(content: Seq[Node]): Seq[Node] = {
    val open =
      forceOpen || requestedPage.isDefined || requestedSize.isDefined || sortColumn.isDefined
    val arrow = if (open) "arrow-open" else "arrow-closed"
    val body = s"$section collapsible-table" + (if (open) "" else " collapsed")
    val toggle = s"collapse-$section"
    <span class={s"$toggle collapse-table"} onClick={s"collapseTable('$toggle', '$section')"}>
      <h4><span class={s"collapse-table-arrow $arrow"}></span><a>{title}</a></h4>
    </span> ++
      <div id={section} class={body}>{content}</div>
  }

  final protected def renderPage(): Seq[Node] = {
    val lastPage = (sortedRows.size - 1) / pageSize + 1
    table(requestedPage.fold(1)(_.min(lastPage)))
  }

  final protected def column[B: Ordering](name: String)(key: A => B): (String, Ordering[A]) =
    name -> Ordering.by(key)

  final protected def sortParameters: Seq[(String, String)] = sortColumn.toSeq.flatMap(name =>
    Seq(s"$parameterPrefix.sort" -> name, s"$parameterPrefix.desc" -> descending.toString))

  private def positiveParameter(name: String): Option[Int] =
    Option(request.getParameter(name)).flatMap(value => Try(value.toInt).toOption).filter(_ > 0)

  private def path(parameters: Seq[(String, String)]): String = {
    val query = (otherTableParameters ++ parameters).map { case (name, value) =>
      s"$name=${URLEncoder.encode(value, UTF_8.name())}"
    }.mkString("&")
    s"$base?$query#$section"
  }
}

private[ui] object CelebornPagedTable {
  def requestParameters(
      request: HttpServletRequest,
      parameterPrefix: String): Seq[(String, String)] = {
    Seq("page", "pageSize", "sort", "desc").flatMap { field =>
      val name = s"$parameterPrefix.$field"
      Option(request.getParameter(name)).map(name -> _)
    }
  }
}
