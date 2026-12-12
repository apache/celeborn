/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to You under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
 * either express or implied.  See the License for the specific
 * language governing permissions and limitations under the License.
 */
package org.apache.spark.shuffle.celeborn

import java.lang.reflect.{InvocationHandler, Method, Proxy}

import scala.collection.JavaConverters._

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import org.apache.spark.{SecurityManager, SparkConf, SparkContext, SparkEnv}
import org.apache.spark.scheduler.{JobSucceeded, ReplayListenerBus, SparkListenerEnvironmentUpdate, SparkListenerEvent, SparkListenerJobEnd}
import org.apache.spark.shuffle.celeborn.ui.CelebornUITab
import org.apache.spark.shuffle.celeborn.ui.SparkServletBridge.HttpServletRequest
import org.apache.spark.status.ElementTrackingStore
import org.apache.spark.ui.SparkUI
import org.junit.Assert.{assertEquals, assertFalse, assertTrue}
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4

import org.apache.celeborn.common.protocol.message.StatusCode

@RunWith(classOf[JUnit4])
class CelebornPluginSuite {

  // Render without binding an HTTP server: Spark 3 and 4 use different Jersey versions.
  private def createUI(sc: SparkContext): SparkUI = SparkUI.create(
    Some(sc),
    sc.statusStore,
    sc.conf,
    new SecurityManager(sc.conf),
    sc.appName,
    "",
    System.currentTimeMillis())

  private def page(ui: SparkUI, params: Map[String, String] = Map.empty): String = {
    val request = Proxy.newProxyInstance(
      getClass.getClassLoader,
      Array(classOf[HttpServletRequest]),
      new InvocationHandler {
        override def invoke(proxy: Any, method: Method, args: Array[AnyRef]): AnyRef =
          method.getName match {
            case "getParameterMap" => params.map { case (key, value) =>
                key -> Array(value)
              }.asJava
            case "getParameter" => params.getOrElse(args(0).toString, null)
            case _ => null
          }
      }).asInstanceOf[HttpServletRequest]
    ui.getTabs.find(_.prefix == "celeborn").get.pages.head.render(request).mkString
  }

  private def reviveSummary(html: String): String =
    """(?s)<strong>Revived Partitions: </strong>\s*([^<]+)""".r
      .findFirstMatchIn(html).get.group(1).trim

  private def hasWorkerRevives(html: String): Boolean = html.contains("<a>Worker Revives</a>")

  @Test
  def historyReplaysRegisteredShufflesAndPaginatesStageAttempts(): Unit = {
    val conf = new SparkConf()
      .setMaster("local")
      .setAppName("CelebornPluginSuite")
      .set("spark.ui.enabled", "false")
      .set("spark.ui.retainedStages", "3")
    val sc = new SparkContext(conf)
    try {
      val historyPlugin = new CelebornHistoryServerPlugin()
      val listener = historyPlugin.createListeners(
        conf,
        sc.statusStore.store.asInstanceOf[ElementTrackingStore]).head
      listener.onEnvironmentUpdate(SparkListenerEnvironmentUpdate(Map(
        "Spark Properties" -> Seq("spark.plugins" -> classOf[CelebornPlugin].getName))))
      val ui = createUI(sc)
      historyPlugin.setupUI(ui)
      assertTrue(page(ui).contains("No registered shuffle details recorded."))

      val replayBus = new ReplayListenerBus()
      val mapper = new ObjectMapper().registerModule(DefaultScalaModule)
      replayBus.addListener(listener)
      val events = Seq(
        CelebornRegisteredShuffleEvent(0, 3, 2, false, false),
        CelebornShuffleStageEvent(0, 0, 0, None),
        CelebornRegisteredShuffleEvent(1, 5, 4, false, true),
        CelebornShuffleStageEvent(1, 6, 0, Some(7), Some(true)),
        CelebornShuffleStageEvent(1, 6, 0, None),
        CelebornRegisteredShuffleEvent(2, 7, 6, true, true),
        CelebornShuffleStageEvent(2, 8, 0, None),
        CelebornShuffleStageEvent(1, 6, 1, Some(7), Some(true)),
        CelebornShuffleAssignmentEvent(7, 1, Map("workerA" -> 4)),
        CelebornShuffleAssignmentEvent(11, 9, Map("workerA" -> 3)))
      assertTrue(replayBus.replay(
        events.iterator.map(event => mapper.writeValueAsString(event)),
        "shuffle-events",
        false,
        _ => true))

      val store = new CelebornStatusStore(sc.statusStore.store)
      def rows(appShuffleId: Int): Seq[RegisteredShuffleRow] =
        store.registeredShuffles().filter(_.appShuffleId == appShuffleId)

      val rerun = rows(1)
      assertEquals(Seq(1, 0), rerun.flatMap(_.stage.map(_.attempt)))
      assertEquals(Seq(7, 7), rerun.flatMap(_.shuffleId))
      val fallback = rows(2).head
      assertTrue(fallback.registration.exists(_.fallback))
      assertEquals(None, fallback.shuffleId)
      assertTrue("""<td class="">\s*Spark fallback\s*</td>""".r
        .findFirstIn(page(ui, Map("sparkShuffleId" -> "2"))).isDefined)
      val unlinked = rows(0).head
      assertEquals(None, unlinked.stage)
      assertEquals(Some(0), unlinked.shuffleId)

      val params = Map("sparkShuffleId" -> "1", "registered.pageSize" -> "1")
      val first = page(ui, params)
      val second = page(ui, params + ("registered.page" -> "2"))
      assertTrue(first.contains("/stages/stage/?id=6&amp;attempt=1"))
      assertTrue(second.contains("/stages/stage/?id=6&amp;attempt=0"))
      assertTrue(first.contains("2 Pages. Jump to"))
      assertTrue(first.contains("sparkShuffleId=1"))
      assertTrue("""class="text-success">\s*Available\s*</td>""".r.findFirstIn(first).isDefined)
      assertTrue(first.indexOf("Fetch Status") > first.indexOf("Slots per Worker"))
      assertFalse(first.contains("No matching shuffles."))
      assertFalse(page(ui).contains("<a>Shuffle Assignments</a>"))
      assertTrue(page(ui, Map("sparkShuffleId" -> "9")).contains("3 / 3.0 / 3"))
      assertEquals(None, rows(9).head.stage)
      assertTrue("""<td class="">\s*</td>""".r
        .findFirstIn(page(ui, Map("sparkShuffleId" -> "9"))).isDefined)
      assertTrue(
        page(ui, Map("sparkShuffleId" -> "-1")).contains("Enter a non-negative Spark shuffle ID."))
      assertTrue(page(ui, Map("sparkShuffleId" -> "99")).contains("No matching shuffles."))

      val sorted = page(ui, params + ("registered.sort" -> "Stage Id - Attempt Number"))
      assertTrue(sorted.contains("/stages/stage/?id=6&amp;attempt=0"))
      assertFalse(sorted.contains("/stages/stage/?id=6&amp;attempt=1"))

      assertTrue(replayBus.replay(
        Iterator(mapper.writeValueAsString(CelebornShuffleInvalidatedEvent(1, 7))),
        "invalidation-event",
        false,
        _ => true))
      assertEquals(
        Seq(false, false),
        rows(1).flatMap(_.stage.flatMap(_.available)))
      assertTrue("""class="text-danger">\s*Unavailable\s*</td>""".r
        .findFirstIn(page(ui, params)).isDefined)
      assertFalse(page(ui, Map("sparkShuffleId" -> "9")).contains("Unavailable"))

      val replacementEvents = Seq(
        CelebornShuffleStageEvent(1, 6, 1, Some(8), Some(true)),
        CelebornShuffleAssignmentEvent(8, 1, Map("workerB" -> 6)),
        CelebornShuffleStageEvent(1, 6, 1, Some(7), Some(true)))
      assertTrue(replayBus.replay(
        replacementEvents.iterator.map(event => mapper.writeValueAsString(event)),
        "replacement-events",
        false,
        _ => true))
      val sameAttempt = rows(1).filter(_.stage.exists(_.attempt == 1))
      assertEquals(Seq(8, 7), sameAttempt.flatMap(_.shuffleId))
      assertEquals(Seq(true, false), sameAttempt.flatMap(_.stage.flatMap(_.available)))
      assertEquals(Seq(6, 4), sameAttempt.flatMap(_.assignment.map(_.slots)))
    } finally {
      sc.stop()
    }
  }

  @Test
  def historyPaginatesCommitInfosAlongsideRegisteredShuffles(): Unit = {
    val conf = new SparkConf()
      .setMaster("local")
      .setAppName("CelebornPluginSuite")
      .set("spark.ui.enabled", "false")
      .set("spark.ui.retainedStages", "2")
    val sc = new SparkContext(conf)
    try {
      val plugin = new CelebornHistoryServerPlugin()
      val listener = plugin.createListeners(
        conf,
        sc.statusStore.store.asInstanceOf[ElementTrackingStore]).head
      listener.onEnvironmentUpdate(SparkListenerEnvironmentUpdate(Map(
        "Spark Properties" -> Seq("spark.plugins" -> classOf[CelebornPlugin].getName))))
      val ui = createUI(sc)
      plugin.setupUI(ui)
      assertFalse(page(ui).contains("Celeborn Commit Infos"))

      val replayBus = new ReplayListenerBus()
      val mapper = new ObjectMapper().registerModule(DefaultScalaModule)
      replayBus.addListener(listener)
      val events = Seq(
        CelebornRegisteredShuffleEvent(1, 5, 4, false, true),
        CelebornShuffleStageEvent(1, 6, 0, Some(7), Some(true)),
        CelebornShuffleStageEvent(1, 6, 1, Some(8), Some(true)),
        CelebornShuffleCommitEvent(9, 10L, dataLost = false))
      val eventClass = classOf[CelebornShuffleCommitEvent].getName
      val legacy =
        s"""{"Event":"$eventClass","shuffleId":7,"commitFilesTimeMs":0,"dataLost":false}"""
      val failed = CelebornShuffleCommitEvent(
        8,
        12L,
        dataLost = true,
        files = Some(2L),
        bytes = Some(20L * 1024 * 1024),
        minEpoch = Some(1),
        maxEpoch = Some(3))
      assertTrue(replayBus.replay(
        events.iterator.map(event => mapper.writeValueAsString(event)) ++
          Iterator(legacy, mapper.writeValueAsString(failed)),
        "commit-events",
        false,
        _ => true))

      val store = new CelebornStatusStore(sc.statusStore.store)
      assertEquals(
        Seq(
          ShuffleCommitUIData(
            8,
            12L,
            dataLost = true,
            files = Some(2L),
            bytes = Some(20L * 1024 * 1024),
            minEpoch = Some(1),
            maxEpoch = Some(3),
            sequence = 3L),
          ShuffleCommitUIData(7, 0L, dataLost = false, sequence = 2L)),
        store.shuffleCommits())
      val params = Map(
        "sparkShuffleId" -> "1",
        "registered.page" -> "2",
        "registered.pageSize" -> "1",
        "commits.page" -> "2",
        "commits.pageSize" -> "1")
      val second = page(ui, params)
      val lostRow = (
        """<td>8</td>\s*<td>12 ms</td>\s*<td>2 \(20.0 MiB\)</td>\s*<td>1</td>\s*<td>3</td>\s*""" +
          """<td class="text-danger">\s*Failed\s*</td>""").r
      val succeededRow = (
        """<td>7</td>\s*<td>0 ms</td>\s*<td></td>\s*<td></td>\s*<td></td>\s*""" +
          """<td class="text-success">\s*Success\s*</td>""").r
      assertTrue(second.contains("/stages/stage/?id=6&amp;attempt=0"))
      assertFalse(second.contains("/stages/stage/?id=6&amp;attempt=1"))
      assertTrue(second.contains("Files (Total Size)"))
      assertTrue(second.contains("Min Partition Epoch"))
      assertTrue(second.contains("Max Partition Epoch"))
      assertTrue(succeededRow.findFirstIn(second).isDefined)
      assertFalse(lostRow.findFirstIn(second).isDefined)
      assertTrue(second.contains("commits.page=2&amp;commits.pageSize=1&amp;sparkShuffleId=1"))
      assertTrue(
        second.contains("registered.page=2&amp;registered.pageSize=1&amp;sparkShuffleId=1"))

      val firstCommitPage = page(ui, params + ("commits.page" -> "1"))
      assertTrue(firstCommitPage.contains("/stages/stage/?id=6&amp;attempt=0"))
      assertTrue(lostRow.findFirstIn(firstCommitPage).isDefined)

      val zero =
        CelebornShuffleCommitEvent(7, 16L, dataLost = false, files = Some(0L), bytes = Some(0L))
      assertTrue(replayBus.replay(
        Iterator(mapper.writeValueAsString(zero)),
        "commit-update",
        false,
        _ => true))
      assertEquals(Seq(7, 8), store.shuffleCommits().map(_.shuffleId))
      val firstWithZero = page(ui, params + ("commits.page" -> "1"))
      assertTrue(firstWithZero.contains("<td>0 (0.0 B)</td>"))
      val sorted = page(
        ui,
        params ++ Map(
          "commits.page" -> "1",
          "commits.sort" -> "Files (Total Size)",
          "commits.desc" -> "true"))
      assertTrue(lostRow.findFirstIn(sorted).isDefined)
    } finally {
      sc.stop()
    }
  }

  @Test
  def historyServerDistinguishesUnavailableRevivesFromZero(): Unit = {
    val conf = new SparkConf()
      .setMaster("local")
      .setAppName("CelebornPluginSuite")
      .set("spark.ui.enabled", "false")
    val sc = new SparkContext(conf)
    try {
      val historyPlugin = new CelebornHistoryServerPlugin()
      val listener = historyPlugin.createListeners(
        conf,
        sc.statusStore.store.asInstanceOf[ElementTrackingStore]).head
        .asInstanceOf[CelebornListener]
      val mapper = new ObjectMapper().registerModule(DefaultScalaModule)
      val replayBus = new ReplayListenerBus()
      replayBus.addListener(listener)
      def replay(event: SparkListenerEvent): Unit = {
        assertTrue(replayBus.replay(
          Iterator(mapper.writeValueAsString(event)),
          "revive-events",
          false,
          _ => true))
        listener.flush()
      }

      listener.onEnvironmentUpdate(SparkListenerEnvironmentUpdate(Map(
        "Spark Properties" -> Seq("spark.plugins" -> classOf[CelebornPlugin].getName))))
      replay(CelebornShuffleAssignmentEvent(3, 1, Map("w1" -> 2)))
      val ui = createUI(sc)
      new CelebornHistoryServerPlugin().setupUI(ui)

      def assertRevives(summary: String, tableShown: Boolean): Unit = {
        val html = page(ui)
        assertEquals(summary, reviveSummary(html))
        assertEquals(tableShown, hasWorkerRevives(html))
      }

      // Older clients reported assignments, but did not record revive metrics.
      assertRevives("N/A", tableShown = false)

      replay(CelebornPartitionReviveReportingEvent())
      assertRevives("Soft Split: 0 | Hard Split: 0 | Push Failure: 0", tableShown = false)

      replay(CelebornPartitionReviveEvent(3, 1, Map("w1" -> Map("HARD_SPLIT" -> 2))))
      // Replaying a marker again must not reset the recorded counts.
      replay(CelebornPartitionReviveReportingEvent())
      assertRevives("Soft Split: 0 | Hard Split: 2 | Push Failure: 0", tableShown = true)
    } finally {
      sc.stop()
    }
  }

  @Test
  def shuffleAssignmentsReportedThroughSparkShuffleManager(): Unit = {
    val conf = new SparkConf()
      .setMaster("local")
      .setAppName("CelebornPluginSuite")
      .set("spark.plugins", classOf[CelebornPlugin].getName)
      .set("spark.shuffle.manager", classOf[SparkShuffleManager].getName)
      .set("spark.ui.enabled", "false")
    val sc = new SparkContext(conf)
    try {
      val listener =
        SparkEnv.get.shuffleManager.asInstanceOf[SparkShuffleManager].getShuffleAssignmentListener
      listener.onShuffleAssigned(3, 1, Map[String, Integer]("w1" -> 2, "w2" -> 4).asJava)
      sc.listenerBus.waitUntilEmpty()

      assertEquals(
        Seq(ShuffleAssignmentUIData(3, 1, 2, 6, 2, 4)),
        new CelebornStatusStore(sc.statusStore.store).shuffleAssignments())
    } finally {
      sc.stop()
    }
  }

  @Test
  def partitionRevivesReportedThroughSparkShuffleManager(): Unit = {
    val conf = new SparkConf()
      .setMaster("local")
      .setAppName("CelebornPluginSuite")
      .set("spark.plugins", classOf[CelebornPlugin].getName)
      .set("spark.shuffle.manager", classOf[SparkShuffleManager].getName)
      .set("spark.ui.enabled", "false")
    val sc = new SparkContext(conf)
    try {
      sc.listenerBus.waitUntilEmpty()
      assertEquals(
        Some(WorkerRevivesUIData(Map.empty)),
        new CelebornStatusStore(sc.statusStore.store).workerRevives())
      val ui = createUI(sc)
      new CelebornUITab(new CelebornStatusStore(sc.statusStore.store), ui)
      val emptyHtml = page(ui)
      assertEquals("Soft Split: 0 | Hard Split: 0 | Push Failure: 0", reviveSummary(emptyHtml))
      assertFalse(hasWorkerRevives(emptyHtml))

      val listener =
        SparkEnv.get.shuffleManager.asInstanceOf[SparkShuffleManager].getPartitionReviveListener
      val causes = Map[StatusCode, Integer](StatusCode.HARD_SPLIT -> 2).asJava
      listener.onPartitionsRevived(3, 1, Map("w1" -> causes).asJava)
      sc.listenerBus.post(SparkListenerJobEnd(0, System.currentTimeMillis(), JobSucceeded))
      sc.listenerBus.waitUntilEmpty()

      assertEquals(
        Some(WorkerRevivesUIData(Map("w1" -> Map("HARD_SPLIT" -> 2)))),
        new CelebornStatusStore(sc.statusStore.store).workerRevives())
      val html = page(ui)
      assertEquals("Soft Split: 0 | Hard Split: 2 | Push Failure: 0", reviveSummary(html))
      assertTrue(hasWorkerRevives(html))
      assertTrue(html.contains("Hard Split (Primary)"))
      val note = html.replaceAll("\\s+", " ")
      assertTrue(note.contains("Counts are revived partitions, not individual pushes"))
      assertTrue(note.contains(
        "Splits are counted against the primary worker, even when its replica triggered the split."))
    } finally {
      sc.stop()
    }
  }

  @Test
  def unsupportedShuffleManagerDoesNotReportRevives(): Unit = {
    val conf = new SparkConf()
      .setMaster("local")
      .setAppName("CelebornPluginSuite")
      .set("spark.plugins", classOf[CelebornPlugin].getName)
      .set("spark.shuffle.manager", "sort")
      .set("spark.ui.enabled", "false")
    val sc = new SparkContext(conf)
    try {
      sc.listenerBus.waitUntilEmpty()
      assertEquals(None, new CelebornStatusStore(sc.statusStore.store).workerRevives())
    } finally {
      sc.stop()
    }
  }
}
