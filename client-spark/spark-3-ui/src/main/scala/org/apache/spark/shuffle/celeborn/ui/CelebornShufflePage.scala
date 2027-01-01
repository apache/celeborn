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

import scala.xml.Node

import org.apache.spark.internal.Logging
import org.apache.spark.shuffle.celeborn.ShuffleCommitUIData
import org.apache.spark.shuffle.celeborn.ui.SparkServletBridge.HttpServletRequest
import org.apache.spark.ui.{UIUtils, WebUIPage}
import org.apache.spark.util.Utils

import org.apache.celeborn.common.protocol.message.StatusCode

private case class WorkerReviveRow(
    worker: String,
    softSplits: Int,
    hardSplits: Int,
    failureCauses: Seq[(String, Int)]) {
  def pushFailures: Int = failureCauses.map(_._2).sum
  def total: Int = softSplits + hardSplits + pushFailures
}

private[celeborn] class CelebornShufflePage(parent: CelebornUITab)
  extends WebUIPage("") with Logging {

  private val store = parent.store

  private val SoftSplit = StatusCode.SOFT_SPLIT.name
  private val HardSplit = StatusCode.HARD_SPLIT.name

  override def render(request: HttpServletRequest): Seq[Node] = {
    try {
      renderBody(request)
    } catch {
      case e: Throwable =>
        logError("Failed to render Celeborn Shuffle page", e)
        val errorContent =
          <div class="row-fluid">
            <div class="span12">
              <h4>
                <strong>Celeborn Shuffle</strong>
              </h4>
              <div class="alert alert-error">
                <pre>Failed to render the Celeborn page: {e.getMessage}</pre>
              </div>
            </div>
          </div>
        UIUtils.headerSparkPage(request, "Celeborn Shuffle", errorContent, parent)
    }
  }

  private def renderBody(request: HttpServletRequest): Seq[Node] = {
    val registeredParameters = CelebornPagedTable.requestParameters(request, "registered") ++
      Option(request.getParameter("sparkShuffleId")).map("sparkShuffleId" -> _)
    val commitParameters = CelebornPagedTable.requestParameters(request, "commits")
    val taskInfo = store.aggregatedTaskInfo()
    val properties = store.celebornProperties()
    val buildInfo = store.buildInfo()
    val workerSlots = store.workerSlots()
    val workerRows = workerSlots.workerSlots.toSeq.map { case (worker, slots) =>
      (worker, workerSlots.workerShuffles.getOrElse(worker, 0), slots)
    }.sortBy { case (worker, _, slots) => (-slots, worker) }
    val workerRevives = store.workerRevives()
    val reviveRows =
      workerRevives.toSeq.flatMap(_.workerRevives.toSeq).map { case (worker, causes) =>
        WorkerReviveRow(
          worker,
          causes.getOrElse(SoftSplit, 0),
          causes.getOrElse(HardSplit, 0),
          (causes - SoftSplit - HardSplit).toSeq.sortBy { case (cause, n) => (-n, cause) })
      }.sortBy(row => (-row.total, row.worker))
    val stageRerunStats = store.stageRerunStats()

    val writeBytes = taskInfo.shuffleWriteBytes
    val readBytes = taskInfo.shuffleReadBytes
    val writeMs = taskInfo.shuffleWriteTimeMs
    val readMs = taskInfo.shuffleFetchWaitTimeMs
    val durationMs = taskInfo.taskDurationMs
    val uncompressedBytes = taskInfo.uncompressedShuffleBytes
    val compressedBytes = taskInfo.compressedShuffleBytes

    def mbps(bytes: Long, ms: Long): String =
      if (ms <= 0) "N/A" else f"${bytes.toDouble / 1000.0 / 1000.0 / (ms.toDouble / 1000.0)}%.2f"
    def pct(part: Long, total: Long): String =
      if (total <= 0) "N/A" else f"${part.toDouble * 100.0 / total.toDouble}%.1f%%"
    def assignmentSummary: String =
      if (workerSlots.shuffles == 0) "N/A"
      else {
        s"Shuffles: ${workerSlots.shuffles} | Workers: ${workerRows.size} | " +
          s"Reserved Slots: ${workerRows.map(_._3.toLong).sum}"
      }
    // Revived partitions by cause, not individual pushes.
    def reviveSummary: String =
      if (workerRevives.isEmpty) "N/A"
      else {
        s"Soft Split: ${reviveRows.map(_.softSplits.toLong).sum} | " +
          s"Hard Split: ${reviveRows.map(_.hardSplits.toLong).sum} | " +
          s"Push Failure: ${reviveRows.map(_.pushFailures.toLong).sum}"
      }
    def stageRerunSummary: String =
      stageRerunStats match {
        case None => "N/A"
        case Some(stats) =>
          s"Fetch Failures: ${stats.fetchFailures} | Stage Reruns: ${stats.stageReruns}"
      }
    // 0 when not reported, e.g. by old clients.
    def compressionRatio: String =
      if (uncompressedBytes <= 0 || compressedBytes <= 0) "N/A"
      else {
        s"${Utils.bytesToString(uncompressedBytes)}/${Utils.bytesToString(compressedBytes)} = " +
          f"${uncompressedBytes.toDouble / compressedBytes}%.2f"
      }

    val summary =
      <div>
        <ul class="list-unstyled">
          <li>
            <strong>Shuffle Write: </strong>
            {
        s"${Utils.bytesToString(writeBytes)} | Time: ${UIUtils.formatDuration(
          writeMs)} | Speed: ${mbps(writeBytes, writeMs)} MB/s"
      }
          </li>
          <li>
            <strong>Shuffle Read: </strong>
            {
        s"${Utils.bytesToString(readBytes)} | Time: ${UIUtils.formatDuration(
          readMs)} | Speed: ${mbps(readBytes, readMs)} MB/s"
      }
          </li>
          <li>
            <strong>Compression Ratio (uncompressed/compressed): </strong>
            {compressionRatio}
          </li>
          <li>
            <strong>Shuffle Duration (write+read) / Task Duration: </strong>
            {
        s"${pct(writeMs + readMs, durationMs)} (Write ${pct(
          writeMs,
          durationMs)}, Read ${pct(readMs, durationMs)})"
      }
          </li>
          <li>
            <strong>Shuffle Assignments: </strong>
            {assignmentSummary}
          </li>
          <li>
            <strong>Revived Partitions: </strong>
            {reviveSummary}
          </li>
          <li>
            <strong>Fetch Failures / Stage Reruns: </strong>
            {stageRerunSummary}
          </li>
        </ul>
      </div>

    val propertiesTable = UIUtils.listingTable(
      propertyHeader,
      propertyRow,
      properties.info,
      fixedWidth = true,
      headerClasses = headerClasses)

    val workerSlotsTable = UIUtils.listingTable(
      Seq("Worker", "Shuffles", "Reserved Slots"),
      workerSlotsRow,
      workerRows,
      fixedWidth = true,
      headerClasses = Seq("sorttable_alpha", "sorttable_numeric", "sorttable_numeric"))

    val workerRevivesTable = UIUtils.listingTable(
      Seq(
        "Worker",
        "Soft Split (Primary)",
        "Hard Split (Primary)",
        "Push Failure",
        "Push Failure Causes"),
      workerReviveRow,
      reviveRows,
      fixedWidth = true,
      headerClasses = Seq("sorttable_alpha") ++ Seq.fill(3)("sorttable_numeric") ++
        Seq("sorttable_alpha"))
    // Most applications revive no partitions, so the empty table is left out.
    val workerRevivesSection: Seq[Node] =
      if (reviveRows.isEmpty) Nil
      else {
        <span class="collapse-aggregated-celebornWorkerRevives collapse-table"
            onClick="collapseTable('collapse-aggregated-celebornWorkerRevives',
            'aggregated-celebornWorkerRevives')">
          <h4>
            <span class="collapse-table-arrow arrow-closed"></span>
            <a>Worker Revives</a>
          </h4>
        </span> ++
          <div class="aggregated-celebornWorkerRevives collapsible-table collapsed">
            {workerRevivesTable}
            <p>
              Counts are revived partitions, not individual pushes: each revive of a partition
              counts once, however many map tasks hit the split or push failure. Splits are
              counted against the primary worker, even when its replica triggered the split.
              Replica push failures are counted against the replica worker.
            </p>
          </div>
      }

    val buildInfoTable = UIUtils.listingTable(
      propertyHeader,
      propertyRow,
      buildInfo.info,
      fixedWidth = true,
      headerClasses = headerClasses)

    val content =
      <span>
        {summary}
        <span class="collapse-aggregated-celebornBuildInfo collapse-table"
            onClick="collapseTable('collapse-aggregated-celebornBuildInfo',
            'aggregated-celebornBuildInfo')">
          <h4>
            <span class="collapse-table-arrow arrow-closed"></span>
            <a>Celeborn Build Information</a>
          </h4>
        </span>
        <div class="aggregated-celebornBuildInfo collapsible-table collapsed">
          {buildInfoTable}
        </div>
        <span class="collapse-aggregated-celebornProperties collapse-table"
            onClick="collapseTable('collapse-aggregated-celebornProperties',
            'aggregated-celebornProperties')">
          <h4>
            <span class="collapse-table-arrow arrow-closed"></span>
            <a>Celeborn Properties</a>
          </h4>
        </span>
        <div class="aggregated-celebornProperties collapsible-table collapsed">
          {propertiesTable}
        </div>
        {new RegisteredShufflesTable(parent, request, commitParameters).render()}
        {new CommitInfosTable(parent, request, registeredParameters).render()}
        <span class="collapse-aggregated-celebornWorkerSlots collapse-table"
            onClick="collapseTable('collapse-aggregated-celebornWorkerSlots',
            'aggregated-celebornWorkerSlots')">
          <h4>
            <span class="collapse-table-arrow arrow-closed"></span>
            <a>Worker Slots</a>
          </h4>
        </span>
        <div class="aggregated-celebornWorkerSlots collapsible-table collapsed">
          {workerSlotsTable}
        </div>
        {workerRevivesSection}
      </span>

    UIUtils.headerSparkPage(request, "Celeborn Shuffle", content, parent)
  }

  private def propertyHeader: Seq[String] = Seq("Name", "Value")
  private def headerClasses: Seq[String] = Seq("sorttable_alpha", "sorttable_alpha")

  private def workerSlotsRow(row: (String, Int, Int)): Seq[Node] =
    <tr>
      <td>{row._1}</td>
      <td>{row._2}</td>
      <td>{row._3}</td>
    </tr>

  private def workerReviveRow(row: WorkerReviveRow): Seq[Node] = {
    val causes = row.failureCauses.map { case (cause, n) =>
      <div class="text-nowrap">{s"$cause: $n"}</div>
    }
    <tr>
      <td>{row.worker}</td>
      <td>{row.softSplits}</td>
      <td>{row.hardSplits}</td>
      <td>{row.pushFailures}</td>
      <td>{causes}</td>
    </tr>
  }

  private def propertyRow(kv: (String, String)): Seq[Node] =
    <tr>
      <td>{kv._1}</td>
      <td>{kv._2}</td>
    </tr>
}

private class CommitInfosTable(
    parent: CelebornUITab,
    request: HttpServletRequest,
    registeredParameters: Seq[(String, String)])
  extends CelebornPagedTable[ShuffleCommitUIData](
    parent,
    request,
    "commits",
    "aggregated-celebornCommitInfos",
    registeredParameters) {

  override protected val columns = Seq(
    column("Shuffle ID")(_.shuffleId),
    column("Commit Time")(_.commitFilesTimeMs),
    column("Files (Total Size)")(commit => (commit.files, commit.bytes)),
    column("Min Partition Epoch")(_.minEpoch),
    column("Max Partition Epoch")(_.maxEpoch),
    column("Result")(commit => !commit.dataLost))
  override protected val visibleRows: Seq[ShuffleCommitUIData] = parent.store.shuffleCommits()

  def render(): Seq[Node] =
    if (visibleRows.isEmpty) Nil
    else renderSection("Celeborn Commit Infos") {
      <p>{s"Retained ${visibleRows.size} records."}</p> ++
        <p>Commit Time measures the final parallel file commit, including retries.
          It excludes the wait for earlier batches to finish.</p> ++
        <p>File totals include earlier batches. Workers count primary and replica files at or above
          the minimum size for partition estimates (8 MiB by default).</p> ++
        <p>The epoch range uses the highest primary epoch per partition in the final commit.
          A wide range can indicate data skew or write failures.</p> ++ renderPage()
    }

  override def row(commit: ShuffleCommitUIData): Seq[Node] = {
    val files = for {
      count <- commit.files
      bytes <- commit.bytes
    } yield s"$count (${Utils.bytesToString(bytes)})"
    <tr>
      <td>{commit.shuffleId}</td>
      <td>{UIUtils.formatDuration(commit.commitFilesTimeMs)}</td>
      <td>{files.getOrElse("")}</td>
      <td>{commit.minEpoch.map(_.toString).getOrElse("")}</td>
      <td>{commit.maxEpoch.map(_.toString).getOrElse("")}</td>
      <td class={if (commit.dataLost) "text-danger" else "text-success"}>
        {if (commit.dataLost) "Failed" else "Success"}
      </td>
    </tr>
  }
}
