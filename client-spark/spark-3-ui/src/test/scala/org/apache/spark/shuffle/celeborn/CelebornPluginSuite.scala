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

import java.lang.ref.WeakReference
import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.util.concurrent.{CountDownLatch, CyclicBarrier, Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.JavaConverters._

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import org.apache.spark.{HashPartitioner, SecurityManager, ShuffleDependency, SparkConf, SparkContext, SparkEnv}
import org.apache.spark.deploy.history.CelebornHistoryServerTestUtils
import org.apache.spark.internal.config.Status.{ASYNC_TRACKING_ENABLED, MAX_RETAINED_STAGES}
import org.apache.spark.scheduler.{JobSucceeded, ReplayListenerBus, SparkListener, SparkListenerEnvironmentUpdate, SparkListenerEvent, SparkListenerJobEnd, SparkListenerJobStart}
import org.apache.spark.shuffle.celeborn.ui.CelebornUITab
import org.apache.spark.shuffle.celeborn.ui.SparkServletBridge.HttpServletRequest
import org.apache.spark.status.ElementTrackingStore
import org.apache.spark.ui.SparkUI
import org.apache.spark.util.Utils
import org.junit.Assert.{assertEquals, assertFalse, assertTrue}
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4

import org.apache.celeborn.client.listener.ShuffleMappingListener.FetchStatus.{AVAILABLE, PENDING, SHUFFLE_DATA_LOST, UNAVAILABLE}
import org.apache.celeborn.common.meta.WorkerInfo
import org.apache.celeborn.common.protocol.{PbGetShuffleId, PbGetShuffleIdResponse}
import org.apache.celeborn.common.protocol.message.ControlMessages.StageEnd
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.util.JavaUtils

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

  private def stageRerunSummary(html: String): String =
    """(?s)<strong>Fetch Failures / Stage Reruns: </strong>\s*([^<]+)""".r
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
        CelebornShuffleStageEvent(1, 6, 0, Some(7), fetchStatus = Some(PENDING)),
        CelebornShuffleStageEvent(1, 6, 0, None),
        CelebornRegisteredShuffleEvent(2, 7, 6, true, true),
        CelebornShuffleStageEvent(2, 8, 0, Some(12), fetchStatus = Some(UNAVAILABLE)),
        CelebornShuffleStageEvent(1, 6, 1, Some(7), fetchStatus = Some(PENDING)),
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
      assertEquals(Some(UNAVAILABLE), fallback.fetchStatus)
      assertTrue("""<td class="">\s*Spark fallback\s*</td>""".r
        .findFirstIn(page(ui, Map("sparkShuffleId" -> "2"))).isDefined)
      assertTrue(rows(0).isEmpty)

      val params = Map("sparkShuffleId" -> "1", "registered.pageSize" -> "1")
      assertEquals(Seq(PENDING, PENDING), rows(1).flatMap(_.fetchStatus))
      assertTrue("""class="text-warning">\s*Pending\s*</td>""".r
        .findFirstIn(page(ui, params)).isDefined)
      assertTrue(replayBus.replay(
        Iterator(mapper.writeValueAsString(CelebornShuffleFetchStatusEvent(1, 7, AVAILABLE))),
        "completion-event",
        false,
        _ => true))
      assertEquals(Seq(AVAILABLE, AVAILABLE), rows(1).flatMap(_.fetchStatus))
      val first = page(ui, params)
      val second = page(ui, params + ("registered.page" -> "2"))
      assertTrue(first.contains("<td>6-1</td>"))
      assertTrue(second.contains("<td>6-0</td>"))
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
      assertTrue(sorted.contains("<td>6-0</td>"))
      assertFalse(sorted.contains("<td>6-1</td>"))

      assertTrue(replayBus.replay(
        Iterator(mapper.writeValueAsString(CelebornShuffleFetchStatusEvent(1, 7, UNAVAILABLE))),
        "invalidation-event",
        false,
        _ => true))
      assertEquals(Seq(UNAVAILABLE, UNAVAILABLE), rows(1).flatMap(_.fetchStatus))
      assertTrue("""class="text-danger">\s*Unavailable\s*</td>""".r
        .findFirstIn(page(ui, params)).isDefined)
      assertFalse(page(ui, Map("sparkShuffleId" -> "9")).contains("Unavailable"))

      val replacementEvents = Seq(
        CelebornShuffleStageEvent(1, 6, 1, Some(8), fetchStatus = Some(AVAILABLE)),
        CelebornShuffleAssignmentEvent(8, 1, Map("workerB" -> 6)),
        CelebornShuffleStageEvent(1, 6, 1, Some(7), fetchStatus = Some(AVAILABLE)))
      assertTrue(replayBus.replay(
        replacementEvents.iterator.map(event => mapper.writeValueAsString(event)),
        "replacement-events",
        false,
        _ => true))
      val sameAttempt = rows(1).filter(_.stage.exists(_.attempt == 1))
      assertEquals(Seq(8, 7), sameAttempt.flatMap(_.shuffleId))
      assertEquals(Seq(AVAILABLE, UNAVAILABLE), sameAttempt.flatMap(_.fetchStatus))
      assertEquals(Seq(6, 4), sameAttempt.flatMap(_.assignment.map(_.slots)))

      val fetchSort = params + ("registered.sort" -> "Fetch Status")
      val ascending = page(ui, fetchSort)
      val descending = page(ui, fetchSort + ("registered.desc" -> "true"))
      assertTrue("""class="text-success">\s*Available\s*</td>""".r.findFirstIn(ascending).isDefined)
      assertTrue("""class="text-danger">\s*Unavailable\s*</td>""".r
        .findFirstIn(descending).isDefined)
      val legacyMapping = mapper.valueToTree[ObjectNode](
        CelebornShuffleStageEvent(10, 10, 0, Some(13), available = Some(true)))
      legacyMapping.remove("fetchStatus")
      legacyMapping.remove("registration")
      assertTrue(replayBus.replay(
        Iterator(
          mapper.writeValueAsString(CelebornShuffleInvalidatedEvent(9, 11)),
          legacyMapping.toString),
        "legacy-shuffle-events",
        false,
        _ => true))
      assertEquals(Some(UNAVAILABLE), rows(9).head.fetchStatus)
      assertTrue(page(ui, Map("sparkShuffleId" -> "9")).contains("Unavailable"))
      assertEquals(Some(PENDING), rows(10).head.fetchStatus)
    } finally {
      sc.stop()
    }
  }

  private def localShuffleConf: SparkConf = new SparkConf()
    .setMaster("local")
    .setAppName("CelebornPluginSuite")
    .set("spark.plugins", classOf[CelebornPlugin].getName)
    .set("spark.shuffle.manager", classOf[SparkShuffleManager].getName)
    .set("spark.ui.enabled", "false")
    .set("spark.celeborn.client.application.unregister.enabled", "false")
    .set("spark.celeborn.test.client.application.heartbeat.enabled", "false")
    .set("spark.celeborn.master.endpoints", "127.0.0.1:1")
    .set("spark.celeborn.rpc.lookupTimeout", "100ms")
    .set("spark.celeborn.masterClient.maxRetries", "1")

  @Test
  def directIdRegistrationReportsPendingOrEmptyShuffleStatus(): Unit = {
    val conf = localShuffleConf
      .set("spark.celeborn.client.spark.stageRerun.enabled", "false")
      .set("spark.celeborn.client.spark.fetch.cleanFailedShuffle", "false")
      .set("spark.celeborn.quota.enabled", "false")
      .set("spark.celeborn.client.shuffle.checkWorker.enabled", "false")
    val sc = new SparkContext(conf)
    try {
      def register(mappers: Int): Int = {
        val input =
          if (mappers == 0) sc.emptyRDD[(Int, Int)]
          else sc.parallelize(Seq(1 -> 2), mappers)
        val shuffled = input.partitionBy(new HashPartitioner(1))
        shuffled.dependencies.head.asInstanceOf[ShuffleDependency[_, _, _]].shuffleId
      }
      def status(id: Int) = {
        sc.listenerBus.waitUntilEmpty()
        new CelebornStatusStore(sc.statusStore.store).registeredShuffles()
          .find(_.shuffleId.contains(id)).flatMap(_.fetchStatus)
      }

      val id = register(2)
      assertEquals(Some(PENDING), status(id))
      assertEquals(Some(AVAILABLE), status(register(0)))
      SparkEnv.get.shuffleManager.unregisterShuffle(id)
      assertEquals(Some(UNAVAILABLE), status(id))
    } finally {
      sc.stop()
    }
  }

  @Test
  def determinateWriterRetryShowsReusedShuffleWithFinalCommitDataLoss(): Unit = {
    val conf = localShuffleConf
      .set("spark.celeborn.quota.enabled", "false")
      .set("spark.celeborn.client.shuffle.checkWorker.enabled", "false")
    val sc = new SparkContext(conf)
    try {
      val shuffled = sc.parallelize(Seq(1 -> 2), 1).partitionBy(new HashPartitioner(1))
      val appId = shuffled.dependencies.head.asInstanceOf[ShuffleDependency[_, _, _]].shuffleId
      val lifecycle = SparkEnv.get.shuffleManager.asInstanceOf[SparkShuffleManager]
        .getLifecycleManager
      def writerShuffleId(attempt: Int): Int = {
        val response = lifecycle.self.askSync[PbGetShuffleIdResponse](PbGetShuffleId.newBuilder()
          .setAppShuffleId(appId)
          .setAppShuffleIdentifier(s"$appId-7-$attempt")
          .setIsShuffleWriter(true)
          .build())
        assertTrue(response.getSuccess)
        response.getShuffleId
      }
      val store = new CelebornStatusStore(sc.statusStore.store)
      def stageRows = {
        sc.listenerBus.waitUntilEmpty()
        store.registeredShuffles().filter(_.appShuffleId == appId).map { row =>
          (row.stage.map(stage => stage.stageId -> stage.attempt), row.shuffleId, row.fetchStatus)
        }.toSet
      }

      val id = writerShuffleId(0)
      sc.listenerBus.post(CelebornShuffleStageEvent(appId, 7, 1, None))
      lifecycle.registeredShuffle.add(id)
      lifecycle.shuffleAllocatedWorkers.put(id, JavaUtils.newConcurrentHashMap())
      lifecycle.commitManager.registerShuffle(id, 1, false, 1)
      lifecycle.commitManager.committedPartitionInfo.get(id).failedPrimaryPartitionIds.put(
        "0-0",
        new WorkerInfo("localhost", 1001, 1002, 1003, 1004))
      lifecycle.receive(StageEnd(id))

      val first = (Some(7 -> 0), Some(id), Some(SHUFFLE_DATA_LOST))
      assertEquals(Set(first, (Some(7 -> 1), None, None)), stageRows)
      assertEquals(id, writerShuffleId(1))
      assertEquals(Set(first, (Some(7 -> 1), Some(id), Some(SHUFFLE_DATA_LOST))), stageRows)
    } finally {
      sc.stop()
    }
  }

  @Test
  def olderFetchStatusEventsAndRowsRetainTheirLifecycleStatus(): Unit = {
    val mapper = new ObjectMapper().registerModule(DefaultScalaModule)
    val event = CelebornShuffleFetchStatusEvent(1, 3, UNAVAILABLE)
    val json = mapper.valueToTree[ObjectNode](event)
    json.remove("fromReducerResponse")
    assertEquals(event, mapper.treeToValue(json, classOf[CelebornShuffleFetchStatusEvent]))
    val oldRow = """{"appShuffleId":1,"shuffleId":3,"status":"AVAILABLE"}"""
    assertEquals(
      ShuffleFetchStatusUIData(1, 3, AVAILABLE),
      mapper.readValue(oldRow, classOf[ShuffleFetchStatusUIData]))
  }

  @Test
  def liveAndHistoryShowReducerDataLossAndRecovery(): Unit = {
    val logs = Utils.createTempDir()
    try {
      val conf = localShuffleConf
        .set("spark.eventLog.enabled", "true")
        .set("spark.eventLog.dir", logs.toURI.toString)
        .set("spark.history.fs.logDirectory", logs.toURI.toString)
      val sc = new SparkContext(conf)
      val appId = sc.applicationId
      try {
        val listener = SparkEnv.get.shuffleManager.asInstanceOf[SparkShuffleManager]
          .getShuffleMappingListener
        (1 to 3).foreach { id =>
          sc.listenerBus.post(CelebornRegisteredShuffleEvent(id, 2, 1, false, false))
          listener.onShuffleMapped(id, "", id, AVAILABLE)
          listener.onReducerFileGroupResponse(id, id, SHUFFLE_DATA_LOST)
        }
        listener.onShuffleMapped(1, "", 1, AVAILABLE)
        listener.onReducerFileGroupResponse(2, 2, AVAILABLE)
        listener.onShuffleMapped(3, "", 3, SHUFFLE_DATA_LOST)
        listener.onReducerFileGroupResponse(3, 3, AVAILABLE)
        sc.listenerBus.waitUntilEmpty()
        val store = new CelebornStatusStore(sc.statusStore.store)
        assertTrue(store.registeredShuffles().forall(_.stage.isEmpty))
        assertEquals(
          Map(1 -> Some(SHUFFLE_DATA_LOST), 2 -> Some(AVAILABLE), 3 -> Some(SHUFFLE_DATA_LOST)),
          store.registeredShuffles().map(row => row.appShuffleId -> row.fetchStatus).toMap)
        listener.onShuffleMapped(3, "", 3, UNAVAILABLE)
        listener.onReducerFileGroupResponse(3, 3, AVAILABLE)
      } finally {
        sc.stop()
      }
      CelebornHistoryServerTestUtils.withAppUI(conf, appId) { ui =>
        def fetchCell(id: Int, label: String): Boolean =
          ("""<td class="text-[^"]+">\s*""" + label + """\s*</td>""").r
            .findFirstIn(page(ui, Map("sparkShuffleId" -> id.toString))).isDefined
        assertTrue(fetchCell(1, "Shuffle data lost"))
        assertTrue(fetchCell(2, "Available"))
        assertTrue(fetchCell(3, "Unavailable"))
      }
    } finally {
      Utils.deleteRecursively(logs)
    }
  }

  @Test
  def onlyCollectedDependenciesExpireAfterAWeek(): Unit = {
    var now = 0L
    val timeouts = new ShuffleRegistrationTimeouts(() => now)
    val live = new WeakReference[AnyRef](this)
    val abandoned = new WeakReference[AnyRef](this)
    timeouts.register(1, live)
    timeouts.register(2, abandoned)
    timeouts.register(3, abandoned)
    timeouts.remove(3)
    abandoned.clear()

    now = TimeUnit.DAYS.toNanos(7) - 1
    assertTrue(timeouts.register(4, abandoned).isEmpty)
    now += 1
    assertEquals(List(2), timeouts.register(5, live))
    live.clear()
    now += TimeUnit.DAYS.toNanos(7)
    assertEquals(Set(1, 4, 5), timeouts.register(6, live).toSet)
  }

  @Test
  def queuedProducerKeepsItsSnapshotUntilUnregister(): Unit = {
    val timeouts = new ShuffleRegistrationTimeouts()
    val listener = new CelebornShuffleStageListener(timeouts, _ => ())
    val registration = CelebornRegisteredShuffleEvent(1, 2, 3, true, true)
    listener.onOtherEvent(registration)
    listener.onOtherEvent(registration.copy(appShuffleId = 2))
    assertEquals(Some(registration), listener.startProducer(1))
    listener.onOtherEvent(CelebornShuffleRegistrationsRemoved(List(1, 2), onlyIfPending = true))
    assertEquals(None, listener.startProducer(2))
    assertEquals(Some(registration), listener.startProducer(1))

    listener.onOtherEvent(registration.copy(appShuffleId = 3))
    listener.onOtherEvent(CelebornShuffleRegistrationsRemoved(List(1, 3), onlyIfPending = false))
    assertEquals(None, listener.startProducer(1))
    assertEquals(None, listener.startProducer(3))
  }

  private def fallbackWithEvictedRegistration(sc: SparkContext) = {
    val shuffled = sc.parallelize(Seq(1 -> 2), 2).partitionBy(new HashPartitioner(3))
    val id = shuffled.dependencies.head.asInstanceOf[ShuffleDependency[_, _, _]].shuffleId
    // Fill the default history with lightweight registrations before running the producer.
    val limit = sc.conf.get(MAX_RETAINED_STAGES)
    (1 to limit).foreach { offset =>
      sc.listenerBus.post(CelebornRegisteredShuffleEvent(id + offset, 1, 1, true, true))
    }
    sc.listenerBus.waitUntilEmpty()
    val store = new CelebornStatusStore(sc.statusStore.store)
    val rows = store.registeredShuffles()
    assertEquals(limit, rows.size)
    assertFalse(rows.exists(_.appShuffleId == id))
    (shuffled, id)
  }

  @Test
  def liveAndHistoryRestoreEvictedRegistrationWhenProducerStarts(): Unit = {
    val logs = Utils.createTempDir()
    try {
      val conf = localShuffleConf
        .set("spark.celeborn.client.spark.shuffle.fallback.policy", "ALWAYS")
        .set("spark.eventLog.enabled", "true")
        .set("spark.eventLog.dir", logs.toURI.toString)
        .set("spark.history.fs.logDirectory", logs.toURI.toString)
      val sc = new SparkContext(conf)
      val appId = sc.applicationId
      def checkProducer(ui: SparkUI, id: Int): Unit = {
        val rows = new CelebornStatusStore(ui.store.store).registeredShuffles()
        val producer = rows.find(row => row.appShuffleId == id && row.stage.isDefined)
        assertEquals(
          Some((2, 3)),
          producer.flatMap(_.registration).map(r =>
            (r.mappers, r.partitions)))
        assertTrue(page(ui, Map("sparkShuffleId" -> id.toString)).contains("Spark fallback"))
      }
      val shuffleId =
        try {
          val (shuffled, id) = fallbackWithEvictedRegistration(sc)
          assertEquals(1L, shuffled.count())
          SparkEnv.get.shuffleManager.unregisterShuffle(id)
          sc.listenerBus.waitUntilEmpty()
          val ui = createUI(sc)
          new CelebornUITab(new CelebornStatusStore(sc.statusStore.store), ui)
          checkProducer(ui, id)
          id
        } finally {
          sc.stop()
        }
      CelebornHistoryServerTestUtils.withAppUI(conf, appId)(checkProducer(_, shuffleId))
    } finally {
      Utils.deleteRecursively(logs)
    }
  }

  @Test
  def liveAndHistoryKeepTheProducerLabelAfterSparkEvictsTheStage(): Unit = {
    val logs = Utils.createTempDir()
    try {
      val conf = localShuffleConf
        .set(MAX_RETAINED_STAGES, 2)
        .set(ASYNC_TRACKING_ENABLED, false)
        .set("spark.celeborn.client.spark.shuffle.fallback.policy", "ALWAYS")
        .set("spark.eventLog.enabled", "true")
        .set("spark.eventLog.dir", logs.toURI.toString)
        .set("spark.history.fs.logDirectory", logs.toURI.toString)
      val sc = new SparkContext(conf)
      val appId = sc.applicationId
      def checkEvicted(ui: SparkUI, stage: ShuffleStageUIData): Unit = {
        assertTrue(ui.store.asOption(ui.store.stageAttempt(stage.stageId, stage.attempt)).isEmpty)
        val html = page(ui)
        assertTrue(html.contains(s"<td>${stage.stageId}-${stage.attempt}</td>"))
        assertTrue(html.contains("Spark fallback"))
      }

      val producer =
        try {
          val input = sc.parallelize(Seq(1 -> 2), 1)
          input.partitionBy(new HashPartitioner(1)).count()
          sc.listenerBus.waitUntilEmpty()
          val ui = createUI(sc)
          val store = new CelebornStatusStore(sc.statusStore.store)
          new CelebornUITab(store, ui)
          val stage = store.registeredShuffles().head.stage.get
          // A different attempt of the same stage has no details in Spark.
          val retry = stage.attempt + 1
          sc.listenerBus.post(CelebornShuffleStageEvent(
            stage.appShuffleId,
            stage.stageId,
            retry,
            None))
          sc.listenerBus.waitUntilEmpty()
          val html = page(ui)
          assertTrue(
            html.contains(s"/stages/stage/?id=${stage.stageId}&amp;attempt=${stage.attempt}"))
          assertTrue(html.contains(s"<td>${stage.stageId}-$retry</td>"))

          // This result stage evicts the producer from Spark without adding a Celeborn shuffle.
          input.count()
          sc.listenerBus.waitUntilEmpty()
          checkEvicted(ui, stage)
          stage
        } finally {
          sc.stop()
        }
      CelebornHistoryServerTestUtils.withAppUI(conf, appId)(checkEvicted(_, producer))
    } finally {
      Utils.deleteRecursively(logs)
    }
  }

  @Test
  def historyReplaysProducerStageQueuedDuringShutdown(): Unit = {
    val logs = Utils.createTempDir()
    try {
      val conf = localShuffleConf
        .set("spark.celeborn.client.spark.shuffle.fallback.policy", "ALWAYS")
        .set("spark.eventLog.enabled", "true")
        .set("spark.eventLog.dir", logs.toURI.toString)
        .set("spark.history.fs.logDirectory", logs.toURI.toString)
      val sc = new SparkContext(conf)
      val appId = sc.applicationId
      val queuesDrainedAfterStop = new CountDownLatch(2)
      try {
        val bus = sc.listenerBus
        val field = bus.getClass.getDeclaredField("stopped")
        field.setAccessible(true)
        val stopped = field.get(bus).asInstanceOf[AtomicBoolean]
        val holdStages = new SparkListener {
          override def onJobStart(event: SparkListenerJobStart): Unit = {
            // Keep the subsequent StageSubmitted queued until posts are disabled.
            val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
            while (!stopped.get() && System.nanoTime() < deadline) {
              Thread.sleep(10)
            }
            if (stopped.get()) queuesDrainedAfterStop.countDown()
          }
        }
        val (shuffled, id) = fallbackWithEvictedRegistration(sc)
        sc.addSparkListener(holdStages)
        bus.addToEventLogQueue(holdStages)
        assertEquals(1L, shuffled.count())
        SparkEnv.get.shuffleManager.unregisterShuffle(id)
      } finally {
        sc.stop()
      }
      assertEquals(0L, queuesDrainedAfterStop.getCount)
      CelebornHistoryServerTestUtils.withAppUI(conf, appId) { ui =>
        val rows = new CelebornStatusStore(ui.store.store).registeredShuffles()
        assertTrue(rows.exists(row => row.registration.exists(_.fallback) && row.stage.isDefined))
      }
    } finally {
      Utils.deleteRecursively(logs)
    }
  }

  @Test
  def historyServerRetainsLateRetryInDiskStore(): Unit = {
    val logs = Utils.createTempDir()
    val diskStore = Utils.createTempDir()
    try {
      val conf = new SparkConf()
        .setMaster("local")
        .setAppName("CelebornPluginSuite")
        .set("spark.plugins", classOf[CelebornPlugin].getName)
        .set("spark.ui.enabled", "false")
        .set("spark.ui.retainedStages", "2")
        .set("spark.eventLog.enabled", "true")
        .set("spark.eventLog.dir", logs.toURI.toString)
        .set("spark.history.fs.logDirectory", logs.toURI.toString)
        .set("spark.history.store.path", diskStore.getAbsolutePath)
      val sc = new SparkContext(conf)
      val appId =
        try {
          sc.listenerBus.post(
            CelebornShuffleStageEvent(1, 7, 0, Some(7), fetchStatus = Some(AVAILABLE)))
          sc.listenerBus.post(CelebornRegisteredShuffleEvent(2, 5, 6, true, true))
          sc.listenerBus.post(CelebornShuffleStageEvent(2, 8, 0, None))
          sc.listenerBus.post(
            CelebornShuffleStageEvent(1, 6, 1, Some(9), fetchStatus = Some(PENDING)))
          sc.listenerBus.post(CelebornShuffleAssignmentEvent(9, 1, Map("w1" -> 2)))
          sc.listenerBus.post(CelebornRegisteredShuffleEvent(1, 3, 4, false, true))
          sc.listenerBus.post(CelebornRegisteredShuffleEvent(4, 1, 1, false, true))
          sc.listenerBus.post(CelebornRegisteredShuffleEvent(5, 1, 1, false, true))
          sc.applicationId
        } finally {
          sc.stop()
        }

      CelebornHistoryServerTestUtils.withAppUI(conf, appId) { ui =>
        val rows = new CelebornStatusStore(ui.store.store).registeredShuffles()
        assertEquals(Seq((8, 0), (6, 1)), rows.flatMap(_.stage.map(s => (s.stageId, s.attempt))))
        val fallback = rows.find(_.appShuffleId == 2).get
        assertEquals(Some(RegisteredShuffleUIData(2, 5, 6, true, true)), fallback.registration)
        val retry = rows.find(_.shuffleId.contains(9)).get
        assertEquals(Some(PENDING), retry.fetchStatus)
        assertEquals(Some(2), retry.assignment.map(_.slots))
        assertEquals(Some(RegisteredShuffleUIData(1, 3, 4, false, true)), retry.registration)
        assertTrue(page(ui, Map("sparkShuffleId" -> "1")).contains("<td>6-1</td>"))
      }
    } finally {
      Utils.deleteRecursively(diskStore)
      Utils.deleteRecursively(logs)
    }
  }

  @Test
  def concurrentStageEndsRetainTheSameCommitsInLiveAndHistory(): Unit = {
    val logs = Utils.createTempDir()
    try {
      val conf = localShuffleConf
        .set("spark.ui.retainedStages", "2")
        .set("spark.eventLog.enabled", "true")
        .set("spark.eventLog.dir", logs.toURI.toString)
        .set("spark.history.fs.logDirectory", logs.toURI.toString)
        .set("spark.celeborn.quota.enabled", "false")
        .set("spark.celeborn.client.shuffle.checkWorker.enabled", "false")
      val sc = new SparkContext(conf)
      val appId = sc.applicationId
      val live =
        try {
          // Register a dependency to initialize the driver's LifecycleManager.
          val shuffled = sc.parallelize(Seq(1 -> 2), 1).partitionBy(new HashPartitioner(1))
          val first = shuffled.dependencies.head.asInstanceOf[ShuffleDependency[_, _, _]].shuffleId
          val lifecycle =
            sc.env.shuffleManager.asInstanceOf[SparkShuffleManager].getLifecycleManager
          val producers = 4
          val rounds = 128
          val ids = first until first + producers * rounds
          ids.foreach { id =>
            lifecycle.registeredShuffle.add(id)
            lifecycle.shuffleAllocatedWorkers.put(id, JavaUtils.newConcurrentHashMap())
            lifecycle.commitManager.registerShuffle(id, 1, false, 1)
          }

          // Compare the complete order too, since an inversion can be evicted before the last pair.
          class CommitOrder extends SparkListener {
            val seen = scala.collection.mutable.ArrayBuffer.empty[Int]
            override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
              case e: CelebornShuffleCommitEvent => seen += e.shuffleId
              case _ =>
            }
          }
          val shared = new CommitOrder
          val logged = new CommitOrder
          sc.addSparkListener(shared)
          sc.listenerBus.addToEventLogQueue(logged)
          val start = new CyclicBarrier(producers)
          val pool = Executors.newFixedThreadPool(producers)
          try {
            val tasks = (0 until producers).map { producer =>
              pool.submit(new Runnable {
                override def run(): Unit = {
                  (0 until rounds).foreach { round =>
                    start.await(10, TimeUnit.SECONDS)
                    lifecycle.receive(StageEnd(first + round * producers + producer))
                  }
                }
              })
            }
            tasks.foreach(_.get(30, TimeUnit.SECONDS))
          } finally {
            pool.shutdownNow()
          }
          sc.listenerBus.waitUntilEmpty()
          assertEquals(ids, shared.seen.sorted)
          assertEquals(shared.seen, logged.seen)
          val rows = new CelebornStatusStore(sc.statusStore.store).shuffleCommits()
          assertEquals(shared.seen.takeRight(2).reverse, rows.map(_.shuffleId))
          rows
        } finally {
          sc.stop()
        }
      CelebornHistoryServerTestUtils.withAppUI(conf, appId) { ui =>
        assertEquals(live, new CelebornStatusStore(ui.store.store).shuffleCommits())
      }
    } finally {
      Utils.deleteRecursively(logs)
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
      assertTrue(second.contains("<td>6-0</td>"))
      assertFalse(second.contains("<td>6-1</td>"))
      assertTrue(second.contains("Files (Total Size)"))
      assertTrue(second.contains("final parallel file commit, including retries"))
      assertTrue(second.contains("excludes the wait for earlier batches"))
      assertTrue(second.contains("File totals include earlier batches"))
      assertTrue(second.contains("primary and replica files"))
      assertTrue(second.contains("Min Partition Epoch"))
      assertTrue(second.contains("Max Partition Epoch"))
      assertTrue(second.contains("highest primary epoch per partition in the final commit"))
      assertTrue(second.contains("data skew or write failures"))
      assertTrue(succeededRow.findFirstIn(second).isDefined)
      assertFalse(lostRow.findFirstIn(second).isDefined)
      assertTrue(second.contains("commits.page=2&amp;commits.pageSize=1&amp;sparkShuffleId=1"))
      assertTrue(
        second.contains("registered.page=2&amp;registered.pageSize=1&amp;sparkShuffleId=1"))

      val firstCommitPage = page(ui, params + ("commits.page" -> "1"))
      assertTrue(firstCommitPage.contains("<td>6-0</td>"))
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
  def shuffleAssignmentsAndFetchStatusReportedThroughSparkShuffleManager(): Unit = {
    val conf = new SparkConf()
      .setMaster("local")
      .setAppName("CelebornPluginSuite")
      .set("spark.plugins", classOf[CelebornPlugin].getName)
      .set("spark.shuffle.manager", classOf[SparkShuffleManager].getName)
      .set("spark.ui.enabled", "false")
    val sc = new SparkContext(conf)
    try {
      val manager = SparkEnv.get.shuffleManager.asInstanceOf[SparkShuffleManager]
      val assignments = manager.getShuffleAssignmentListener
      val mappings = manager.getShuffleMappingListener
      val store = new CelebornStatusStore(sc.statusStore.store)
      def statuses = {
        sc.listenerBus.waitUntilEmpty()
        store.registeredShuffles().map(row => row.stage.map(_.attempt) -> row.fetchStatus)
      }

      assignments.onShuffleAssigned(3, 1, Map[String, Integer]("w1" -> 2, "w2" -> 4).asJava)
      mappings.onShuffleMapped(1, "1-6-0", 3, PENDING)
      mappings.onShuffleMapped(1, "1-6-1", 3, PENDING)
      assertEquals(Seq(Some(1) -> Some(PENDING), Some(0) -> Some(PENDING)), statuses)
      assertEquals(Seq(ShuffleAssignmentUIData(3, 1, 2, 6, 2, 4)), store.shuffleAssignments())

      mappings.onShuffleMapped(1, "1-6-0", 3, AVAILABLE)
      assertEquals(Seq(Some(1) -> Some(AVAILABLE), Some(0) -> Some(AVAILABLE)), statuses)

      mappings.onShuffleMapped(1, "1-6-0", 3, UNAVAILABLE)
      assertEquals(Seq(Some(1) -> Some(UNAVAILABLE), Some(0) -> Some(UNAVAILABLE)), statuses)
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
      assertEquals(None, new CelebornStatusStore(sc.statusStore.store).stageRerunStats())
    } finally {
      sc.stop()
    }
  }

  @Test
  def stageRerunsReportedThroughSparkShuffleManager(): Unit = {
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
        Some(StageRerunUIData(0L, 0L)),
        new CelebornStatusStore(sc.statusStore.store).stageRerunStats())
      val ui = createUI(sc)
      new CelebornUITab(new CelebornStatusStore(sc.statusStore.store), ui)
      assertEquals(
        "Fetch Failures: 0 | Stage Reruns: 0",
        stageRerunSummary(page(ui)))

      val listener =
        SparkEnv.get.shuffleManager.asInstanceOf[SparkShuffleManager].getStageRerunListener
      listener.onStageRerunStatsChanged(2L, 1L)
      sc.listenerBus.post(SparkListenerJobEnd(0, System.currentTimeMillis(), JobSucceeded))
      sc.listenerBus.waitUntilEmpty()

      assertEquals(
        Some(StageRerunUIData(2L, 1L)),
        new CelebornStatusStore(sc.statusStore.store).stageRerunStats())
      assertEquals(
        "Fetch Failures: 2 | Stage Reruns: 1",
        stageRerunSummary(page(ui)))
    } finally {
      sc.stop()
    }
  }

  @Test
  def historyServerDistinguishesUnavailableStageRerunsFromZero(): Unit = {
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
          "stage-rerun-events",
          false,
          _ => true))
        listener.flush()
      }

      listener.onEnvironmentUpdate(SparkListenerEnvironmentUpdate(Map(
        "Spark Properties" -> Seq("spark.plugins" -> classOf[CelebornPlugin].getName))))
      replay(CelebornShuffleAssignmentEvent(3, 1, Map("w1" -> 2)))
      val ui = createUI(sc)
      new CelebornHistoryServerPlugin().setupUI(ui)

      assertEquals("N/A", stageRerunSummary(page(ui)))

      replay(CelebornStageRerunReportingEvent())
      assertEquals("Fetch Failures: 0 | Stage Reruns: 0", stageRerunSummary(page(ui)))

      replay(CelebornStageRerunEvent(2L, 1L))
      // Replaying a marker again must not reset the recorded counts.
      replay(CelebornStageRerunReportingEvent())
      assertEquals("Fetch Failures: 2 | Stage Reruns: 1", stageRerunSummary(page(ui)))
    } finally {
      sc.stop()
    }
  }
}
