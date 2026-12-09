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

package org.apache.celeborn.client

import java.util.Collections
import java.util.concurrent.{ConcurrentHashMap, CopyOnWriteArrayList, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.JavaConverters._

import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.{mock, when}
import org.mockito.invocation.InvocationOnMock
import org.scalatest.concurrent.Eventually._
import org.scalatest.time.{Seconds, Span}

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.client.MasterClient
import org.apache.celeborn.common.metrics.{ClientMetric, MetricType}
import org.apache.celeborn.common.protocol.message.ControlMessages.{ApplicationLost, ApplicationLostResponse, CheckQuotaResponse, HeartbeatFromApplication, HeartbeatFromApplicationResponse}
import org.apache.celeborn.common.protocol.message.Message
import org.apache.celeborn.common.protocol.message.StatusCode

class ApplicationHeartbeaterSuite extends CelebornFunSuite {

  test("stop sends a final heartbeat with the latest metrics before ApplicationLost") {
    val messages = runStopAfterIncrement(unregisterEnabled = true)
    assert(messages.last.isInstanceOf[ApplicationLost])
    val heartbeats = messages.collect { case h: HeartbeatFromApplication => h }
    assert(heartbeats.size == 2)
    assert(messages.dropRight(1).last eq heartbeats.last)
    assert(heartbeats.last.clientMetrics.get("counter").value == 5L)
    assert(heartbeats.last.terminal && !heartbeats.head.terminal)
  }

  test("stop sends no final heartbeat when client metrics are disabled") {
    val messages = runStopAfterIncrement(unregisterEnabled = false, clientMetricsEnabled = false)
    assert(messages.collect { case h: HeartbeatFromApplication => h }.size == 1)
  }

  test("stop sends no final heartbeat when no app labels are set") {
    val messages = runStopAfterIncrement(unregisterEnabled = true, labels = "")
    assert(messages.collect { case h: HeartbeatFromApplication => h }.size == 1)
    assert(messages.last.isInstanceOf[ApplicationLost])
  }

  test("stop bounds the final heartbeat when the master is unresponsive") {
    val start = System.nanoTime()
    val messages = runStopAfterIncrement(unregisterEnabled = true, finalHeartbeatBlocksMs = 60000L)
    val elapsedMs = (System.nanoTime() - start) / 1000000
    assert(elapsedMs < 20000L)
    assert(messages.last.isInstanceOf[ApplicationLost])
  }

  test("stop sends a final heartbeat without ApplicationLost when unregister is disabled") {
    val messages = runStopAfterIncrement(unregisterEnabled = false)
    assert(!messages.exists(_.isInstanceOf[ApplicationLost]))
    val heartbeats = messages.collect { case h: HeartbeatFromApplication => h }
    assert(heartbeats.size == 2)
    assert(messages.last eq heartbeats.last)
    assert(heartbeats.last.clientMetrics.get("counter").value == 5L)
  }

  test("stop cancels the blocked final heartbeat and preserves interrupt when interrupted") {
    val terminalStarted = new CountDownLatch(1)
    val terminalInterrupted = new AtomicBoolean(false)
    @volatile var messages: List[AnyRef] = Nil
    @volatile var interruptPreserved = false
    val stopper = new Thread(() => {
      messages = runStopAfterIncrement(
        unregisterEnabled = true,
        finalHeartbeatBlocksMs = 60000L,
        finalHeartbeatTimeout = "1h",
        onTerminal = () => terminalStarted.countDown(),
        terminalInterrupted = terminalInterrupted)
      interruptPreserved = Thread.currentThread().isInterrupted
    })
    stopper.start()
    assert(terminalStarted.await(10, TimeUnit.SECONDS))
    stopper.interrupt()
    stopper.join(10000)
    assert(!stopper.isAlive)
    assert(interruptPreserved)
    assert(terminalInterrupted.get())
    assert(messages.last.isInstanceOf[ApplicationLost])
  }

  /**
   * Starts a heartbeater, waits for the first heartbeat, bumps the counter to 5 and stops it.
   * Returns all messages sent to the master, in order.
   */
  private def runStopAfterIncrement(
      unregisterEnabled: Boolean,
      clientMetricsEnabled: Boolean = true,
      labels: String = "env=test",
      finalHeartbeatBlocksMs: Long = 0L,
      finalHeartbeatTimeout: String = "500ms",
      onTerminal: () => Unit = () => (),
      terminalInterrupted: AtomicBoolean = new AtomicBoolean(false)): List[AnyRef] = {
    val conf = new CelebornConf()
    conf.set(CelebornConf.APPLICATION_UNREGISTER_ENABLED.key, unregisterEnabled.toString)
    // Only the immediate first heartbeat fires; later increments must be flushed by stop().
    conf.set(CelebornConf.APPLICATION_HEARTBEAT_INTERVAL.key, "1h")
    conf.set(CelebornConf.METRICS_ENABLED.key, "true")
    conf.set(CelebornConf.CLIENT_METRICS_ENABLED.key, clientMetricsEnabled.toString)
    if (labels.nonEmpty) conf.set(CelebornConf.CLIENT_METRICS_APP_LABELS.key, labels)
    conf.set(CelebornConf.CLIENT_METRICS_FINAL_HEARTBEAT_TIMEOUT.key, finalHeartbeatTimeout)

    val sent = new CopyOnWriteArrayList[AnyRef]()
    val masterClient = mock(classOf[MasterClient])
    when(masterClient.askSync[AnyRef](any[Message](), any[Class[AnyRef]]())).thenAnswer(
      (invocation: InvocationOnMock) => {
        val message = invocation.getArgument[AnyRef](0)
        sent.add(message)
        message match {
          case h: HeartbeatFromApplication =>
            if (h.terminal) onTerminal()
            if (h.terminal && finalHeartbeatBlocksMs > 0) {
              try Thread.sleep(finalHeartbeatBlocksMs)
              catch {
                case e: InterruptedException =>
                  terminalInterrupted.set(true)
                  throw e
              }
            }
            HeartbeatFromApplicationResponse(
              StatusCode.SUCCESS,
              Collections.emptyList(),
              Collections.emptyList(),
              Collections.emptyList(),
              Collections.emptyList(),
              CheckQuotaResponse(isAvailable = true, ""))
          case _ => ApplicationLostResponse(StatusCode.SUCCESS)
        }
      })

    @volatile var counter = 0L
    val clientMetrics = () =>
      Collections.singletonMap("counter", ClientMetric(counter, MetricType.Counter))
    val heartbeater = new ApplicationHeartbeater(
      "app-1",
      conf,
      masterClient,
      () =>
        ((0L, 0L), (0L, 0L, Map.empty[String, java.lang.Long], Map.empty[String, java.lang.Long])),
      new WorkerStatusTracker(conf, null),
      ConcurrentHashMap.newKeySet[Int](),
      _ => (),
      clientMetrics)
    heartbeater.start()
    eventually(timeout(Span(10, Seconds))) {
      assert(sent.asScala.exists(_.isInstanceOf[HeartbeatFromApplication]))
    }

    // Increment after the last periodic heartbeat.
    counter = 5L
    heartbeater.stop()

    sent.asScala.toList
  }
}
