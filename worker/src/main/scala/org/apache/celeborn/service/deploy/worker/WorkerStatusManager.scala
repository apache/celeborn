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

package org.apache.celeborn.service.deploy.worker

import java.util
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.immutable.HashSet

import com.google.common.collect.Sets

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.client.MasterClient
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.meta.WorkerStatus
import org.apache.celeborn.common.protocol.PbWorkerStatus.State
import org.apache.celeborn.common.protocol.WorkerEventType
import org.apache.celeborn.common.util.ThreadUtils
import org.apache.celeborn.service.deploy.worker.storage.StorageManager

private[celeborn] class WorkerStatusManager(conf: CelebornConf) extends Logging {

  // Written under this manager's monitor but read without it, for example by the /healthz
  // endpoint on an HTTP thread, so it is published volatile.
  @volatile var currentWorkerStatus = WorkerStatus.normalWorkerStatus()
  var exitEventType = WorkerEventType.Immediately
  private var worker: Worker = _
  private var shutdown: AtomicBoolean = _
  private var storageManager: StorageManager = _
  private val gracefulShutdown = conf.workerGracefulShutdown
  if (gracefulShutdown) {
    exitEventType = WorkerEventType.Graceful
  }

  private val transitionStateMap = new util.HashMap[State, util.HashSet[State]]()
  transitionStateMap.put(
    State.Normal,
    Sets.newHashSet(
      State.InGraceFul,
      State.InExit,
      State.InDecommission,
      State.InDecommissionThenIdle))
  transitionStateMap.put(
    State.InDecommissionThenIdle,
    Sets.newHashSet(State.Normal, State.Idle, State.InGraceFul, State.InExit, State.InDecommission))
  transitionStateMap.put(
    State.Idle,
    Sets.newHashSet(State.Normal, State.InGraceFul, State.InExit, State.InDecommission))
  transitionStateMap.put(State.InGraceFul, Sets.newHashSet(State.Exit))
  transitionStateMap.put(State.InDecommission, Sets.newHashSet(State.Exit))
  transitionStateMap.put(State.InExit, Sets.newHashSet(State.Exit))

  private val exitStatus = HashSet(
    State.InExit,
    State.Exit,
    State.InDecommission,
    State.InGraceFul)

  def init(worker: Worker): Unit = {
    this.worker = worker
    shutdown = worker.shutdown
    storageManager = worker.storageManager
  }

  def doTransition(eventType: WorkerEventType): Unit = doTransition(eventType, None)

  def doTransition(
      eventType: WorkerEventType,
      decommissionTimeoutMs: Option[Long]): Unit = {
    // The report to the master runs outside the lock, so a slow master can't block the shutdown
    // hook, which takes the lock to pick its exit mode.
    transition(eventType, decommissionTimeoutMs).foreach { requestId =>
      worker.sendWorkerDecommissionToMaster(requestId)
      checkIfNeedTransitionStatus()
    }
  }

  // Returns the request id of the report to send after entering DecommissionThenIdle. It is drawn
  // under the lock Recommission takes, so the report is numbered below the Normal heartbeat after
  // a Recommission, and the master can drop a report that arrives after that heartbeat.
  private def transition(
      eventType: WorkerEventType,
      decommissionTimeoutMs: Option[Long]): Option[String] = this.synchronized {
    if (inExitStatus()) {
      logDebug(s"Worker receive event: $eventType, but in exit State: ${getWorkerState()} ")
      None
    } else {
      logDebug(s"Worker receive event: $eventType, currentState: ${getWorkerState()} ")
      checkIfNeedTransitionStatus()
      val currentState = getWorkerState()
      eventType match {
        case WorkerEventType.DecommissionThenIdle if currentState == State.Normal =>
          shutdown.set(true)
          transitionState(State.InDecommissionThenIdle)
          Some(MasterClient.genRequestId())
        case WorkerEventType.Recommission
            if currentState == State.InDecommissionThenIdle || currentState == State.Idle =>
          recommissionWorker()
          None
        case WorkerEventType.Graceful | WorkerEventType.Immediately | WorkerEventType.Decommission =>
          if (eventType == WorkerEventType.Decommission) {
            worker.configureDecommissionTimeout(decommissionTimeoutMs)
          }
          exit(eventType)
          None
        case _ =>
          logDebug(s"Worker receive event: $eventType, and has nothing to do ")
          None
      }
    }
  }

  // The shutdown hook picks its exit mode under the same lock as doTransition, so a decommission
  // signal either wins before the hook picks a mode or is ignored as an exit already in progress.
  private[worker] def claimShutdownExit(): WorkerEventType = this.synchronized {
    if (!inExitStatus()) {
      exitEventType match {
        case WorkerEventType.Graceful => transitionState(State.InGraceFul)
        case _ =>
          exitEventType = WorkerEventType.Immediately
          transitionState(State.InExit)
      }
    }
    exitEventType
  }

  def checkIfNeedTransitionStatus(): Unit = this.synchronized {
    currentWorkerStatus.getState match {
      case State.InDecommissionThenIdle if decommissionThenIdleFinished() =>
        transitionState(State.Idle)
      case _ =>
    }
  }

  private def exit(eventType: WorkerEventType): Unit = {
    exitEventType = eventType
    exitEventType match {
      case WorkerEventType.Immediately => transitionState(State.InExit)
      case WorkerEventType.Graceful => transitionState(State.InGraceFul)
      case WorkerEventType.Decommission =>
        transitionState(State.InDecommission)
        startDecommission()
      case _ => // ignore
    }

    systemExitAction()
  }

  // Tests replace it to avoid a real System.exit.
  @volatile private[worker] var systemExitAction: () => Unit = () => startExitThread()

  // Stop taking new writes and tell the master right away, instead of waiting for the shutdown
  // hook that only starts after the exit delay. The hook reports to the master again.
  private def startDecommission(): Unit = {
    shutdown.set(true)
    ThreadUtils.newDaemonThread(
      new Runnable {
        override def run(): Unit = worker.sendWorkerDecommissionToMaster()
      },
      "worker-decommission-reporter").start()
  }

  protected def startExitThread(): Unit = {
    // Compatible with current exit logic
    // trigger shutdown hook to exit
    ThreadUtils.newThread(
      new Runnable {
        override def run(): Unit = {
          Thread.sleep(10000)
          System.exit(0)
        }
      },
      "worker-exit-thread").start()
  }

  def transitionState(state: State): Unit = this.synchronized {
    val allowStates = transitionStateMap.get(currentWorkerStatus.getState)
    if (allowStates != null && allowStates.contains(state)) {
      logInfo(s"Worker transition status from ${currentWorkerStatus.getState} to $state.")
      currentWorkerStatus = new WorkerStatus(state.getNumber, System.currentTimeMillis())
      if (worker != null && worker.workerInfo != null) {
        worker.workerInfo.setWorkerStatus(currentWorkerStatus)
      }
    } else {
      logWarning(
        s"Worker transition status from ${currentWorkerStatus.getState} to $state is not allowed.")
    }
  }

  private def recommissionWorker(): Unit = this.synchronized {
    shutdown.set(false)
    transitionState(State.Normal)
  }

  private def decommissionThenIdleFinished(): Boolean = this.synchronized {
    shutdown.get() && (storageManager.shuffleKeySet().isEmpty || currentWorkerStatus.getState == State.Idle)
  }

  def getWorkerState(): State = {
    currentWorkerStatus.getState
  }

  private def inExitStatus(): Boolean = {
    exitStatus.contains(currentWorkerStatus.getState)
  }
}
