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

package org.apache.celeborn.service.deploy.worker.decommission

import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import scala.collection.JavaConverters._
import scala.concurrent.duration._

import com.google.common.collect.{Maps, Sets}
import com.google.common.util.concurrent.Uninterruptibles
import org.mockito.MockitoSugar.{mock, when}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.concurrent.Eventually.{eventually, interval, timeout}
import org.scalatest.funsuite.AnyFunSuite

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.CelebornConf.WORKER_DECOMMISSION_SIGNAL_CHECKER
import org.apache.celeborn.common.decommission.DecommissionSignalChecker
import org.apache.celeborn.common.exception.CelebornException
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.meta.WorkerInfo
import org.apache.celeborn.common.protocol.PbWorkerStatus.State
import org.apache.celeborn.common.protocol.WorkerEventType
import org.apache.celeborn.common.quota.ResourceConsumption
import org.apache.celeborn.common.util.JavaUtils
import org.apache.celeborn.service.deploy.worker.{Controller, Worker, WorkerSource, WorkerStatusManager}
import org.apache.celeborn.service.deploy.worker.storage.StorageManager

class DecommissionSignalMonitorSuite extends AnyFunSuite with BeforeAndAfterEach {

  private val conf = new CelebornConf()
  private var statusManager: WorkerStatusManager = _
  private var triggerCount: AtomicInteger = _
  private var monitor: DecommissionSignalMonitor = _

  override def beforeEach(): Unit = {
    val worker = mock[Worker]
    val storageManager = mock[StorageManager]
    val workerInfo = new WorkerInfo(
      "host",
      0,
      0,
      0,
      0,
      0,
      Maps.newHashMap(),
      JavaUtils.newConcurrentHashMap[UserIdentifier, ResourceConsumption])
    when(storageManager.shuffleKeySet()).thenReturn(Sets.newHashSet("shuffle"))
    when(worker.storageManager).thenReturn(storageManager)
    when(worker.controller).thenReturn(new Controller(null, conf, null, new WorkerSource(conf)))
    when(worker.shutdown).thenReturn(new AtomicBoolean())
    when(worker.workerInfo).thenReturn(workerInfo)
    statusManager = new WorkerStatusManager(conf)
    statusManager.systemExitAction = () => ()
    statusManager.init(worker)
    triggerCount = new AtomicInteger(0)
  }

  override def afterEach(): Unit = {
    if (monitor != null) {
      monitor.stop()
      monitor = null
    }
  }

  private def newMonitor(
      checker: DecommissionSignalChecker,
      intervalMs: Long = 100,
      stopTimeoutMs: Long = 5000): DecommissionSignalMonitor = {
    monitor = new DecommissionSignalMonitor(
      checker,
      intervalMs,
      () => {
        triggerCount.incrementAndGet()
        statusManager.doTransition(WorkerEventType.Decommission)
        statusManager.exitEventType == WorkerEventType.Decommission
      },
      stopTimeoutMs)
    monitor
  }

  test("polling thread decommissions the worker once the checker signals, then stops polling") {
    val m = newMonitor(new AlwaysDecommissionSignalChecker(conf), intervalMs = 10)
    m.start()
    assert(m.scheduler.awaitTermination(30, TimeUnit.SECONDS))
    assert(statusManager.getWorkerState() == State.InDecommission)
    assert(m.isTriggered)
    assert(triggerCount.get == 1)
  }

  test("a NoOpDecommissionSignalChecker subclass is still polled") {
    newMonitor(new SignalingNoOpDecommissionSignalChecker(conf)).start()
    eventually(timeout(5.seconds), interval(50.milliseconds)) {
      assert(statusManager.getWorkerState() == State.InDecommission)
    }
    assert(triggerCount.get == 1)
  }

  test("checker exceptions are treated as no signal") {
    val m = newMonitor(new ThrowingThenTrueDecommissionSignalChecker(3))
    (1 to 3).foreach { _ =>
      m.checkOnce()
      assert(statusManager.getWorkerState() == State.Normal)
    }
    assert(triggerCount.get == 0)
    m.checkOnce()
    assert(triggerCount.get == 1)
    assert(statusManager.getWorkerState() == State.InDecommission)
  }

  test("LinkageError from the checker is treated as no signal") {
    val m = newMonitor(
      new ThrowingThenTrueDecommissionSignalChecker(1, () => new NoClassDefFoundError("missing")))
    m.checkOnce()
    assert(triggerCount.get == 0)
    m.checkOnce()
    assert(triggerCount.get == 1)
  }

  test("stop does not wait forever on a check that ignores interrupts, and drops its signal") {
    val inCheck = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val checkRunning = new AtomicBoolean(false)
    val closedDuringCheck = new AtomicBoolean(false)
    val m = newMonitor(
      new DecommissionSignalChecker {
        override def shouldDecommission(): Boolean = {
          checkRunning.set(true)
          inCheck.countDown()
          Uninterruptibles.awaitUninterruptibly(release)
          checkRunning.set(false)
          true
        }
        override def close(): Unit = closedDuringCheck.set(checkRunning.get)
      },
      intervalMs = 10,
      stopTimeoutMs = 200)
    m.start()
    try {
      assert(inCheck.await(5, TimeUnit.SECONDS))
      val start = System.nanoTime()
      m.stop()
      assert(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) < 3000)
      assert(closedDuringCheck.get)
    } finally {
      release.countDown()
    }
    // The check now returns true after stop() returned and the checker closed.
    assert(m.scheduler.awaitTermination(30, TimeUnit.SECONDS))
    assert(triggerCount.get == 0)
    assert(!m.isTriggered)
    assert(statusManager.getWorkerState() == State.Normal)
  }

  test("a signal that passed the stop check can't trigger after stop returns") {
    val decided = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val events = new ConcurrentLinkedQueue[String]()
    val m = new DecommissionSignalMonitor(
      new AlwaysDecommissionSignalChecker(conf),
      60000,
      () => {
        // checkOnce has already decided the monitor is still running.
        decided.countDown()
        Uninterruptibles.awaitUninterruptibly(release)
        events.add("triggered")
        true
      },
      200)
    monitor = m
    val check = startThread(m.checkOnce())
    assert(decided.await(30, TimeUnit.SECONDS))
    val stopper = startThread {
      m.stop()
      events.add("stopped")
    }
    // A stop that waits for the trigger blocks here. One that doesn't returns.
    eventually(timeout(30.seconds), interval(10.millis)) {
      assert(stopper.getState == Thread.State.BLOCKED || !stopper.isAlive)
    }
    release.countDown()
    stopper.join(30000)
    check.join(30000)
    assert(events.asScala.toList == List("triggered", "stopped"))
  }

  private def startThread(body: => Unit): Thread = {
    val t = new Thread(new Runnable {
      override def run(): Unit = body
    })
    t.setDaemon(true)
    t.start()
    t
  }

  test("stop does not wait forever on a checker close that blocks") {
    val inClose = new CountDownLatch(1)
    val releaseClose = new CountDownLatch(1)
    val m = newMonitor(
      new DecommissionSignalChecker {
        override def shouldDecommission(): Boolean = false
        override def close(): Unit = {
          inClose.countDown()
          Uninterruptibles.awaitUninterruptibly(releaseClose)
        }
      },
      stopTimeoutMs = 200)
    val stopped = new CountDownLatch(1)
    val stopper = new Thread(new Runnable {
      override def run(): Unit = {
        m.stop()
        stopped.countDown()
      }
    })
    stopper.setDaemon(true)
    stopper.start()
    try {
      assert(inClose.await(30, TimeUnit.SECONDS))
      assert(stopped.await(30, TimeUnit.SECONDS), "stop() is still blocked in checker.close()")
    } finally {
      releaseClose.countDown()
    }
  }

  test("a LinkageError from checker close does not escape stop") {
    val m = newMonitor(new DecommissionSignalChecker {
      override def shouldDecommission(): Boolean = false
      override def close(): Unit = throw new NoClassDefFoundError("missing")
    })
    m.stop()
  }

  test("stop waits for an in-flight check before closing the checker") {
    val inCheck = new CountDownLatch(1)
    val checkDone = new AtomicBoolean(false)
    val checkDoneAtClose = new AtomicReference[java.lang.Boolean]()
    val m = newMonitor(
      new DecommissionSignalChecker {
        override def shouldDecommission(): Boolean = {
          inCheck.countDown()
          try {
            Thread.sleep(60000)
          } catch {
            case _: InterruptedException => Thread.sleep(500)
          }
          checkDone.set(true)
          false
        }
        override def close(): Unit = checkDoneAtClose.set(checkDone.get)
      },
      intervalMs = 10)
    m.start()
    assert(inCheck.await(5, TimeUnit.SECONDS))
    m.stop()
    assert(checkDoneAtClose.get == java.lang.Boolean.TRUE)
  }

  test("an interrupted stop still waits for an in-flight check before closing the checker") {
    val inFlight = new AtomicBoolean(false)
    val checkStarted = new CountDownLatch(1)
    val releaseCheck = new CountDownLatch(1)
    val closeCalled = new CountDownLatch(1)
    val closedDuringCheck = new AtomicReference[java.lang.Boolean]()
    val m = newMonitor(
      new DecommissionSignalChecker {
        override def shouldDecommission(): Boolean = {
          inFlight.set(true)
          checkStarted.countDown()
          Uninterruptibles.awaitUninterruptibly(releaseCheck)
          inFlight.set(false)
          false
        }
        override def close(): Unit = {
          closedDuringCheck.set(inFlight.get)
          closeCalled.countDown()
        }
      },
      intervalMs = 10,
      stopTimeoutMs = 60000)
    m.start()
    assert(checkStarted.await(30, TimeUnit.SECONDS))
    // ShutdownHookManager interrupts the hook thread when the hook times out.
    val stopper = new Thread(new Runnable {
      override def run(): Unit = {
        Thread.currentThread().interrupt()
        m.stop()
      }
    })
    stopper.setDaemon(true)
    stopper.start()
    val closedEarly = closeCalled.await(2, TimeUnit.SECONDS)
    releaseCheck.countDown()
    stopper.join(30000)
    assert(!closedEarly, "stop closed the checker while a check was still running")
    assert(closedDuringCheck.get == java.lang.Boolean.FALSE)
  }

  test("a failing trigger is not retried") {
    val calls = new AtomicInteger(0)
    val m = new DecommissionSignalMonitor(
      new AlwaysDecommissionSignalChecker(conf),
      10,
      () => {
        calls.incrementAndGet()
        throw new IllegalStateException("trigger failed")
      })
    monitor = m
    m.start()
    assert(m.scheduler.awaitTermination(30, TimeUnit.SECONDS))
    assert(!m.isTriggered)
    assert(calls.get == 1)
  }

  test("a signal while the worker is exiting is ignored and not reported as triggered") {
    val m = newMonitor(new AlwaysDecommissionSignalChecker(conf))
    statusManager.doTransition(WorkerEventType.Graceful)
    assert(statusManager.getWorkerState() == State.InGraceFul)
    m.checkOnce()
    assert(triggerCount.get == 1)
    assert(!m.isTriggered)
    assert(statusManager.getWorkerState() == State.InGraceFul)
  }

  test("a signal escalates a DecommissionThenIdle to Decommission") {
    val m = newMonitor(new AlwaysDecommissionSignalChecker(conf))
    statusManager.doTransition(WorkerEventType.DecommissionThenIdle)
    assert(statusManager.getWorkerState() == State.InDecommissionThenIdle)
    m.checkOnce()
    assert(m.isTriggered)
    assert(statusManager.getWorkerState() == State.InDecommission)
  }

  test("stop closes the checker once and a later start does not poll") {
    val checker = new AlwaysDecommissionSignalChecker(conf)
    val m = newMonitor(checker, intervalMs = 60000)
    m.start()
    m.stop()
    m.stop()
    assert(checker.closeCount.get == 1)
    assert(m.scheduler.isTerminated)
    val stoppedScheduler = m.scheduler
    m.start()
    assert(m.scheduler eq stoppedScheduler)
  }

  test("createChecker instantiates the configured class") {
    val c = conf.clone
    c.set(
      WORKER_DECOMMISSION_SIGNAL_CHECKER.key,
      classOf[AlwaysDecommissionSignalChecker].getName)
    assert(DecommissionSignalMonitor.createChecker(c).isInstanceOf[AlwaysDecommissionSignalChecker])
    assert(DecommissionSignalMonitor.createChecker(new CelebornConf())
      .isInstanceOf[NoOpDecommissionSignalChecker])
  }

  test("createChecker fails fast on a bad class") {
    Seq(
      "does.not.Exist",
      classOf[NotADecommissionSignalChecker].getName,
      classOf[NoConfConstructorDecommissionSignalChecker].getName,
      classOf[ConstructorFailingDecommissionSignalChecker].getName).foreach { className =>
      val c = conf.clone
      c.set(WORKER_DECOMMISSION_SIGNAL_CHECKER.key, className)
      val e = intercept[CelebornException](DecommissionSignalMonitor.createChecker(c))
      assert(e.getMessage.contains(WORKER_DECOMMISSION_SIGNAL_CHECKER.key))
      assert(e.getMessage.contains(className))
    }
  }
}
