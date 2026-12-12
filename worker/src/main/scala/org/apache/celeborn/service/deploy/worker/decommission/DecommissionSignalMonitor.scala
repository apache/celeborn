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

import java.util.concurrent.{ScheduledExecutorService, TimeUnit}

import scala.util.control.NonFatal

import com.google.common.util.concurrent.Uninterruptibles

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.CelebornConf.WORKER_DECOMMISSION_SIGNAL_CHECKER
import org.apache.celeborn.common.decommission.DecommissionSignalChecker
import org.apache.celeborn.common.exception.CelebornException
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.util.{ThreadUtils, Utils}
import org.apache.celeborn.service.deploy.worker.decommission.DecommissionSignalMonitor.{isRecoverable, STOP_TIMEOUT_MS}

/**
 * Polls a [[DecommissionSignalChecker]] on a dedicated daemon thread. The first time it signals,
 * calls `triggerDecommission` and stops polling. `triggerDecommission` returns whether the worker
 * took the decommission, since the worker's state machine ignores it once an exit has started.
 */
class DecommissionSignalMonitor(
    private[worker] val checker: DecommissionSignalChecker,
    intervalMs: Long,
    triggerDecommission: () => Boolean,
    stopTimeoutMs: Long = STOP_TIMEOUT_MS) extends Logging {

  @volatile private[decommission] var scheduler: ScheduledExecutorService = _
  @volatile private var triggered = false
  @volatile private var stopped = false
  // Held across the stopped check and the trigger, so stop() can't land between them.
  private val triggerLock = new Object
  // start() and stop() don't lock the monitor itself: a check holding triggerLock can need that
  // lock (Scala lazy vals such as `log` initialize under it), and stop() takes triggerLock.
  private val lifecycleLock = new Object

  private val checkerName = checker.getClass.getName

  private[worker] def isTriggered: Boolean = triggered

  def start(): Unit = lifecycleLock.synchronized {
    // Exact class only: a subclass may override shouldDecommission and must still be polled.
    if (stopped || checker.getClass == classOf[NoOpDecommissionSignalChecker]) {
      return
    }
    scheduler =
      ThreadUtils.newDaemonSingleThreadScheduledExecutor("worker-decommission-signal-checker")
    scheduler.scheduleWithFixedDelay(
      new Runnable {
        override def run(): Unit = checkOnce()
      },
      intervalMs,
      intervalMs,
      TimeUnit.MILLISECONDS)
    logInfo(s"Started decommission signal checker $checkerName with interval ${intervalMs}ms")
  }

  private[worker] def checkOnce(): Unit = {
    val signaled =
      try {
        checker.shouldDecommission()
      } catch {
        case _: InterruptedException =>
          Thread.currentThread().interrupt()
          false
        case e: Throwable if isRecoverable(e) =>
          logWarning(s"Decommission signal checker $checkerName failed; treating as no signal", e)
          false
      }
    if (signaled) triggerLock.synchronized {
      if (stopped) {
        // stop() returns after a bounded wait, so a check that ignored the interrupt can still
        // get here. Triggering now could start an exit while the worker is tearing itself down.
        logInfo(s"Decommission signal from $checkerName arrived after the monitor stopped, ignored")
      } else {
        try {
          if (triggerDecommission()) {
            triggered = true
            logInfo(s"Self-decommission triggered by decommission signal checker $checkerName")
          } else {
            logInfo(
              s"Decommission signal from $checkerName ignored, the worker is already exiting")
          }
        } catch {
          case e: Throwable if isRecoverable(e) =>
            logError("Self-decommission trigger failed and will not be retried", e)
        } finally {
          val s = scheduler
          if (s != null) {
            s.shutdown()
          }
        }
      }
    }
  }

  /**
   * Stops polling, waits up to `stopTimeoutMs` for an in-flight check, then closes the checker
   * once, waiting up to `stopTimeoutMs` again. A check or a close that ignores the interrupt can't
   * block the worker's stop for longer than that.
   */
  def stop(): Unit = lifecycleLock.synchronized {
    if (!stopped) {
      // Under triggerLock, so a trigger already under way finishes before stop() goes on, and a
      // check that returns from here on is dropped.
      triggerLock.synchronized {
        stopped = true
      }
      if (scheduler != null) {
        scheduler.shutdownNow()
        // Uninterruptible: a shutdown hook that timed out calls this with its interrupt flag set.
        if (!Uninterruptibles.awaitTerminationUninterruptibly(
            scheduler,
            stopTimeoutMs,
            TimeUnit.MILLISECONDS)) {
          logWarning(s"Decommission signal checker $checkerName did not finish within " +
            s"${stopTimeoutMs}ms, closing it anyway")
        }
      }
      closeChecker()
    }
  }

  // close() is plugin code, so it runs on its own thread: a close() that blocks or throws a
  // LinkageError can't hold up or skip the rest of the worker's stop.
  private def closeChecker(): Unit = {
    val closer = ThreadUtils.newDaemonThread(
      new Runnable {
        override def run(): Unit =
          try {
            checker.close()
          } catch {
            case e: Throwable if isRecoverable(e) =>
              logWarning(s"Failed to close decommission signal checker $checkerName", e)
          }
      },
      "worker-decommission-signal-checker-close")
    closer.start()
    Uninterruptibles.joinUninterruptibly(closer, stopTimeoutMs, TimeUnit.MILLISECONDS)
    if (closer.isAlive) {
      logWarning(s"Decommission signal checker $checkerName did not close within " +
        s"${stopTimeoutMs}ms, moving on")
    }
  }
}

object DecommissionSignalMonitor {

  private[decommission] val STOP_TIMEOUT_MS = 5000L

  // Plugins commonly fail with LinkageError (e.g. a missing dependency jar), which NonFatal
  // does not match. Treat it as recoverable so it is logged or reported with the config key.
  private def isRecoverable(e: Throwable): Boolean = NonFatal(e) || e.isInstanceOf[LinkageError]

  /**
   * Instantiates the checker named by `celeborn.worker.decommission.signal.checker` through its
   * public `CelebornConf` constructor. Any failure is rethrown as a [[CelebornException]] naming
   * the config key and the class, so the worker fails fast.
   */
  def createChecker(conf: CelebornConf): DecommissionSignalChecker = {
    val key = WORKER_DECOMMISSION_SIGNAL_CHECKER.key
    val className = conf.workerDecommissionSignalChecker
    try {
      require(
        classOf[DecommissionSignalChecker].isAssignableFrom(Utils.classForName(className)),
        s"$className does not implement ${classOf[DecommissionSignalChecker].getName}")
      Utils.instantiateClassWithCelebornConf[DecommissionSignalChecker](className, conf)
    } catch {
      case e: Throwable if isRecoverable(e) =>
        // Unwrap the generic error from instantiateClassWithCelebornConf to report the real cause.
        val cause = e match {
          case ce: CelebornException if ce.getCause != null => ce.getCause
          case _ => e
        }
        throw new CelebornException(
          s"Failed to instantiate $key = $className: ${cause.getMessage}",
          cause)
    }
  }
}
