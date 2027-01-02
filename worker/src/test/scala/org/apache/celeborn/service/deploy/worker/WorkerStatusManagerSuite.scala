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

import java.util.concurrent.atomic.AtomicBoolean

import com.google.common.collect.{Maps, Sets}
import org.junit.Assert
import org.mockito.MockitoSugar._
import org.scalatest.funsuite.AnyFunSuite

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.meta.WorkerInfo
import org.apache.celeborn.common.protocol.{PbWorkerStatus, WorkerEventType}
import org.apache.celeborn.common.quota.ResourceConsumption
import org.apache.celeborn.common.util.JavaUtils
import org.apache.celeborn.service.deploy.worker.storage.StorageManager

class WorkerStatusManagerSuite extends AnyFunSuite {
  private var worker: Worker = _
  private val conf = new CelebornConf()

  test("Test Worker status transition to none exit status") {
    worker = mock[Worker]
    val storageManager = mock[StorageManager]
    val shuffleKeys = Sets.newHashSet("test")
    val workerInfo = new WorkerInfo(
      "host",
      0,
      0,
      0,
      0,
      0,
      Maps.newHashMap(),
      JavaUtils.newConcurrentHashMap[UserIdentifier, ResourceConsumption])
    when(storageManager.shuffleKeySet()).thenReturn(shuffleKeys)
    when(worker.storageManager).thenReturn(storageManager)
    when(worker.controller).thenReturn(new Controller(null, conf, null, new WorkerSource(conf)))
    when(worker.shutdown).thenReturn(new AtomicBoolean())
    when(worker.workerInfo).thenReturn(workerInfo)
    val statusManager = new WorkerStatusManager(conf)
    statusManager.init(worker)

    statusManager.doTransition(WorkerEventType.DecommissionThenIdle)
    Assert.assertEquals(statusManager.getWorkerState(), PbWorkerStatus.State.InDecommissionThenIdle)
    Assert.assertEquals(
      worker.workerInfo.getWorkerStatus().getStateValue,
      PbWorkerStatus.State.InDecommissionThenIdle.getNumber)

    // Rerun state Transition
    statusManager.doTransition(WorkerEventType.DecommissionThenIdle)
    Assert.assertEquals(statusManager.getWorkerState(), PbWorkerStatus.State.InDecommissionThenIdle)

    // Reset shuffleKeys
    shuffleKeys.clear()
    statusManager.doTransition(WorkerEventType.DecommissionThenIdle)
    Assert.assertEquals(statusManager.getWorkerState(), PbWorkerStatus.State.Idle)

    statusManager.doTransition(WorkerEventType.Recommission)
    Assert.assertEquals(statusManager.getWorkerState(), PbWorkerStatus.State.Normal)

    statusManager.doTransition(WorkerEventType.Recommission)
    Assert.assertEquals(statusManager.getWorkerState(), PbWorkerStatus.State.Normal)
  }

  test("an accepted decommission rejects new writes and reports to the master right away") {
    worker = mock[Worker]
    val shutdown = new AtomicBoolean()
    when(worker.storageManager).thenReturn(mock[StorageManager])
    when(worker.shutdown).thenReturn(shutdown)
    when(worker.workerInfo).thenReturn(new WorkerInfo(
      "host",
      0,
      0,
      0,
      0,
      0,
      Maps.newHashMap(),
      JavaUtils.newConcurrentHashMap[UserIdentifier, ResourceConsumption]))
    val statusManager = new NoExitWorkerStatusManager(conf)
    statusManager.init(worker)

    statusManager.doTransition(WorkerEventType.Graceful)
    Assert.assertFalse(shutdown.get())

    val decommissioning = new NoExitWorkerStatusManager(conf)
    decommissioning.init(worker)
    decommissioning.doTransition(WorkerEventType.Decommission)
    Assert.assertEquals(PbWorkerStatus.State.InDecommission, decommissioning.getWorkerState())
    Assert.assertTrue(shutdown.get())
    verify(worker, timeout(5000).times(1)).sendWorkerDecommissionToMaster(0L)
  }

  private def newStatusManager(shuffleKeys: java.util.HashSet[String]): WorkerStatusManager = {
    worker = mock[Worker]
    val storageManager = mock[StorageManager]
    when(storageManager.shuffleKeySet()).thenReturn(shuffleKeys)
    when(worker.storageManager).thenReturn(storageManager)
    when(worker.controller).thenReturn(new Controller(null, conf, null, new WorkerSource(conf)))
    when(worker.shutdown).thenReturn(new AtomicBoolean())
    when(worker.workerInfo).thenReturn(new WorkerInfo(
      "host",
      0,
      0,
      0,
      0,
      0,
      Maps.newHashMap(),
      JavaUtils.newConcurrentHashMap[UserIdentifier, ResourceConsumption]))
    val statusManager = new NoExitWorkerStatusManager(conf)
    statusManager.init(worker)
    statusManager
  }

  test("a reply older than the echo is skipped, a newer one raises the echo") {
    val statusManager = newStatusManager(Sets.newHashSet("shuffle"))
    Assert.assertTrue(statusManager.currentWorkerStatus.hasEventGeneration)
    Assert.assertEquals(0L, statusManager.currentEventGeneration)

    statusManager.handleMasterEvent(WorkerEventType.DecommissionThenIdle, 10L)
    Assert.assertEquals(PbWorkerStatus.State.InDecommissionThenIdle, statusManager.getWorkerState)
    Assert.assertEquals(10L, statusManager.currentEventGeneration)
    verify(worker, times(1)).sendWorkerDecommissionToMaster(10L)

    // Recommission at 20 is processed.
    statusManager.handleMasterEvent(WorkerEventType.Recommission, 20L)
    Assert.assertEquals(PbWorkerStatus.State.Normal, statusManager.getWorkerState)
    Assert.assertEquals(20L, statusManager.currentEventGeneration)

    // A lagging master still replying with the generation 10 decommission must not undo it.
    statusManager.handleMasterEvent(WorkerEventType.DecommissionThenIdle, 10L)
    Assert.assertEquals(PbWorkerStatus.State.Normal, statusManager.getWorkerState)
    Assert.assertEquals(20L, statusManager.currentEventGeneration)

    // Generation 0 is a master that does not assign generations: main's behavior.
    statusManager.handleMasterEvent(WorkerEventType.DecommissionThenIdle, 0L)
    Assert.assertEquals(PbWorkerStatus.State.InDecommissionThenIdle, statusManager.getWorkerState)
    Assert.assertEquals(20L, statusManager.currentEventGeneration)
    // The heartbeat status carries the echo with the state.
    Assert.assertEquals(20L, worker.workerInfo.getWorkerStatus.getEventGeneration)
  }

  test("an exiting worker still raises the echo for an event it ignores") {
    val statusManager = newStatusManager(Sets.newHashSet("shuffle"))
    statusManager.handleMasterEvent(WorkerEventType.Decommission, 5L)
    Assert.assertEquals(PbWorkerStatus.State.InDecommission, statusManager.getWorkerState)
    statusManager.handleMasterEvent(WorkerEventType.Recommission, 6L)
    Assert.assertEquals(PbWorkerStatus.State.InDecommission, statusManager.getWorkerState)
    Assert.assertEquals(6L, statusManager.currentEventGeneration)
  }

  test("registration sets the echo and asks a draining worker to report again") {
    val statusManager = newStatusManager(Sets.newHashSet("shuffle"))
    statusManager.handleMasterEvent(WorkerEventType.Recommission, 50L)
    Assert.assertEquals(None, statusManager.onRegistered(7L))
    // Set, not raised, so a restarted master with lower generations is not ignored.
    Assert.assertEquals(7L, statusManager.currentEventGeneration)

    statusManager.handleMasterEvent(WorkerEventType.DecommissionThenIdle, 8L)
    Assert.assertEquals(Some(9L), statusManager.onRegistered(9L))
    Assert.assertEquals(9L, statusManager.currentEventGeneration)
  }
}

private class NoExitWorkerStatusManager(conf: CelebornConf) extends WorkerStatusManager(conf) {
  override protected def startExitThread(): Unit = {}
}
