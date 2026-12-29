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

package org.apache.celeborn.service.deploy.master

import java.nio.file.Files
import java.util.Collections
import java.util.concurrent.{CountDownLatch, FutureTask, TimeUnit}
import java.util.concurrent.atomic.AtomicReference

import org.mockito.ArgumentCaptor
import org.mockito.MockitoSugar._
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach}
import org.scalatest.concurrent.Eventually
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.time.SpanSugar._

import org.apache.celeborn.RandomPortSupport
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.client.MasterClient
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.meta.{DiskInfo, WorkerInfo, WorkerStatus}
import org.apache.celeborn.common.metrics.WorkerStats
import org.apache.celeborn.common.protocol.{PbCheckForWorkerTimeout, PbWorkerLost, PbWorkerStatus, WorkerEventType}
import org.apache.celeborn.common.protocol.message.ControlMessages.{HeartbeatFromWorker, HeartbeatFromWorkerResponse, RegisterWorker}
import org.apache.celeborn.common.quota.ResourceConsumption
import org.apache.celeborn.common.rpc.RpcCallContext
import org.apache.celeborn.common.util.CelebornExitKind

class WorkerStatsHeartbeatSuite extends AnyFunSuite
  with BeforeAndAfterAll with BeforeAndAfterEach with RandomPortSupport {

  private class AdmissionGate {
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
  }

  private class GatedMaster(conf: CelebornConf)
    extends Master(conf, new MasterArguments(Array.empty, conf)) {
    val nextAdmission = new AtomicReference[AdmissionGate]()

    override def executeWithLeaderChecker[T](context: RpcCallContext, f: => T): Unit =
      super.executeWithLeaderChecker(
        context, {
          val gate = if (context == null) null else nextAdmission.getAndSet(null)
          if (gate != null) {
            gate.entered.countDown()
            assert(gate.release.await(10, TimeUnit.SECONDS))
          }
          f
        })
  }

  private var master: GatedMaster = _
  private val worker = new WorkerInfo("localhost", 19101, 19102, 19103, 19104)
  private val stats = WorkerStats(Map(WorkerStats.MemoryPressureRatio -> 0.5))

  private def currentStats: Option[WorkerStats] =
    Option(master.statusSystem.workerStats.get(worker)).flatMap(ref => Option(ref.get()))

  override def beforeAll(): Unit = {
    super.beforeAll()
    val conf = new CelebornConf()
      .set(CelebornConf.METRICS_ENABLED, false)
      .set(CelebornConf.MASTER_HOST, "localhost")
      .set(CelebornConf.MASTER_PORT, selectRandomPort())
      .set(CelebornConf.PORT_MAX_RETRY, 0)
    master = new GatedMaster(conf)
  }

  override def afterAll(): Unit = {
    try {
      if (master != null) {
        master.stop(CelebornExitKind.EXIT_IMMEDIATELY)
        master.rpcEnv.shutdown()
      }
    } finally {
      super.afterAll()
    }
  }

  override def beforeEach(): Unit = {
    super.beforeEach()
    lose(Option(master.statusSystem.workersMap.get(worker.toUniqueId)).map(
      _.registrationId).getOrElse(""))
  }

  private def loss(id: String): PbWorkerLost =
    PbWorkerLost.newBuilder().setHost(worker.host).setRpcPort(worker.rpcPort)
      .setPushPort(worker.pushPort).setFetchPort(worker.fetchPort)
      .setReplicatePort(worker.replicatePort).setRegistrationId(id).setRequestId(
        MasterClient.genRequestId()).build()

  private def lose(id: String = ""): Unit =
    master.receiveAndReply(mock[RpcCallContext])(loss(id))

  private def register(id: String = ""): Unit = {
    master.receiveAndReply(mock[RpcCallContext])(
      RegisterWorker(
        worker.host,
        worker.rpcPort,
        worker.pushPort,
        worker.fetchPort,
        worker.replicatePort,
        worker.internalPort,
        worker.networkLocation,
        Map.empty,
        Map.empty,
        MasterClient.genRequestId(),
        id))
  }

  private def heartbeat(
      value: Option[WorkerStats],
      id: String = "",
      report: WorkerStatus = WorkerStatus.normalWorkerStatus(),
      resources: java.util.Map[UserIdentifier, ResourceConsumption] = Collections.emptyMap(),
      activeKeys: java.util.Set[String] = Collections.emptySet()): HeartbeatFromWorkerResponse = {
    val context = mock[RpcCallContext]
    master.receiveAndReply(context)(HeartbeatFromWorker(
      worker.host,
      worker.rpcPort,
      worker.pushPort,
      worker.fetchPort,
      worker.replicatePort,
      Seq(new DiskInfo("/test", 1L << 30, 0L, 0L, 0L)),
      resources,
      activeKeys,
      false,
      report,
      value,
      registrationId = id))
    val response = ArgumentCaptor.forClass(classOf[Any])
    verify(context).reply(response.capture())
    response.getValue.asInstanceOf[HeartbeatFromWorkerResponse]
  }

  private val idle = new WorkerStatus(PbWorkerStatus.State.Idle_VALUE, 2L)

  private def current = master.statusSystem.workersMap.get(worker.toUniqueId)

  test("a registration completed during heartbeat cleanup cannot accept a skipped heartbeat") {
    val keys = new java.util.HashSet[String] {
      override def iterator(): java.util.Iterator[String] = {
        register("B")
        master.statusSystem.handleWorkerEvent(
          WorkerEventType.DecommissionThenIdle_VALUE,
          Collections.singletonList(worker),
          MasterClient.genRequestId())
        super.iterator()
      }
    }
    keys.add("app-1")
    val reply = heartbeat(Some(stats), "B", activeKeys = keys)
    assert(current.registrationId == "B")
    assert(!reply.registered)
    assert(reply.workerEvent == WorkerEventType.None)
    assert(currentStats.isEmpty)
  }

  test("a replacement at the same address rejects previous and untagged reports") {
    register("A")
    heartbeat(None, "A", idle)
    register("B")
    val replacement = current
    val normal = WorkerStatus.normalWorkerStatus()
    val reply = heartbeat(Some(stats), "B", normal)
    assert(reply.registered && reply.registrationId == "B")
    val system = master.statusSystem
    system.handleWorkerEvent(
      WorkerEventType.DecommissionThenIdle_VALUE,
      Collections.singletonList(worker),
      MasterClient.genRequestId())
    for (id <- Seq("A", "")) {
      val stale = heartbeat(None, id, idle)
      assert(!stale.registered && stale.registrationId == id)
      assert(stale.workerEvent == WorkerEventType.None)
      lose(id)
    }
    assert(current eq replacement)
    assert(current.getWorkerStatus() == normal)
    assert(system.workerEventInfos.containsKey(worker))
    assert(currentStats.contains(stats))
    lose("B")
    assert(current == null)
  }

  test("one-way timeout notifications remove only the matching registration") {
    register("A")
    val delayed = loss("A")
    register("B")
    master.receive(delayed)
    assert(current.registrationId == "B")
    current.lastHeartbeat = 0L
    master.receive(PbCheckForWorkerTimeout.getDefaultInstance)
    Eventually.eventually(Eventually.timeout(10.seconds)) { assert(current == null) }
  }

  test("a retry of the same registration preserves status, observations and pending events") {
    register("A")
    val user = UserIdentifier("tenant", "user")
    val usage = ResourceConsumption(123L, 1L, 0L, 0L)
    heartbeat(Some(stats), "A", idle, Collections.singletonMap(user, usage))
    val system = master.statusSystem
    system.handleWorkerEvent(
      WorkerEventType.Recommission_VALUE,
      Collections.singletonList(worker),
      MasterClient.genRequestId())
    val original = current
    register("A")
    assert(current eq original)
    assert(current.userResourceConsumption.get(user) == usage)
    assert(current.getWorkerStatus() == idle)
    assert(currentStats.contains(stats))
    assert(!system.availableWorkers.contains(worker))
    assert(heartbeat(None, "A", idle).workerEvent == WorkerEventType.Recommission)
  }

  test("a delayed registration completion cannot overwrite heartbeat usage") {
    val system = master.statusSystem
    val user = UserIdentifier("tenant", "user")
    val reported = ResourceConsumption(123L, 1L, 0L, 0L)
    for (usage <- Seq(
        Collections.singletonMap(user, reported),
        Collections.emptyMap[UserIdentifier, ResourceConsumption]())) {
      val id = MasterClient.genRequestId()
      system.updateRegisterWorkerMeta(
        worker.host,
        worker.rpcPort,
        worker.pushPort,
        worker.fetchPort,
        worker.replicatePort,
        worker.internalPort,
        worker.networkLocation,
        Collections.emptyMap(),
        id)
      register(id)
      assert(heartbeat(None, id, resources = usage).registered)
      system.updateWorkerResourceConsumptions(
        worker.host,
        worker.rpcPort,
        worker.pushPort,
        worker.fetchPort,
        worker.replicatePort,
        Collections.singletonMap(user, ResourceConsumption(42L, 1L, 0L, 0L)),
        id,
        true)
      assert(current.userResourceConsumption == usage)
    }
  }

  test("a restored registration rejects earlier heartbeats and loss notifications") {
    register("A")
    register("B")
    val system = master.statusSystem
    val snapshot = Files.createTempFile("worker-registration", ".snapshot")
    try {
      system.writeMetaInfoToFile(snapshot.toFile)
      system.restoreMetaFromFile(snapshot.toFile)
    } finally {
      Files.deleteIfExists(snapshot)
    }
    assert(current.registrationId == "B")
    lose("A")
    assert(!heartbeat(Some(stats), "A").registered)
    assert(currentStats.isEmpty)
    assert(heartbeat(Some(stats), "B").registered)
    assert(currentStats.contains(stats))
  }

  test("registrations can switch between legacy and tagged Workers at the same address") {
    register()
    val snapshot = Files.createTempFile("legacy-registration", ".snapshot").toFile
    val system = master.statusSystem
    try {
      system.writeMetaInfoToFile(snapshot)
      system.restoreMetaFromFile(snapshot)
    } finally {
      Files.deleteIfExists(snapshot.toPath)
    }
    assert(heartbeat(None).registered)
    assert(!heartbeat(None, "B").registered)
    for (id <- Seq("B", "")) {
      register(id)
      assert(heartbeat(Some(stats), id).registered)
      assert(system.availableWorkers.iterator().next() eq current)
      assert(system.workerStats.keySet().iterator().next() eq current)
    }
    lose("B")
    assert(heartbeat(None).registered)
  }

  test("worker registration, missing metrics, restart and removal govern metric retention") {
    assert(!heartbeat(Some(stats)).registered)
    assert(currentStats.isEmpty)
    register()
    assert(heartbeat(Some(stats)).registered)
    assert(currentStats.contains(stats))
    assert(heartbeat(None).registered)
    assert(currentStats.isEmpty)
    heartbeat(Some(stats))
    register()
    assert(currentStats.isEmpty)
    val restarted = WorkerStats(Map(WorkerStats.MemoryPressureRatio -> 0.25))
    assert(heartbeat(Some(restarted)).registered)
    assert(currentStats.contains(restarted))
    lose()
    assert(currentStats.isEmpty)
    assert(!heartbeat(Some(stats)).registered)
  }

  private def whileHeartbeatBlocked(
      value: Option[WorkerStats],
      id: String = "")(action: => Unit): HeartbeatFromWorkerResponse = {
    val gate = new AdmissionGate
    assert(master.nextAdmission.compareAndSet(null, gate))
    val task = new FutureTask[HeartbeatFromWorkerResponse](() => heartbeat(value, id))
    val thread = new Thread(task, "worker-stats-heartbeat-test")
    thread.setDaemon(true)
    try {
      thread.start()
      assert(gate.entered.await(10, TimeUnit.SECONDS))
      action
    } finally {
      gate.release.countDown()
      thread.join(10000)
      assert(!thread.isAlive)
    }
    task.get(10, TimeUnit.SECONDS)
  }

  test("a late heartbeat from a previous registration cannot overwrite the replacement") {
    register("A")
    val normal = WorkerStatus.normalWorkerStatus()
    val reply = whileHeartbeatBlocked(Some(stats), "A") {
      register("B")
      heartbeat(None, "B", normal)
      master.statusSystem.handleWorkerEvent(
        WorkerEventType.DecommissionThenIdle_VALUE,
        Collections.singletonList(worker),
        MasterClient.genRequestId())
    }
    assert(!reply.registered && reply.registrationId == "A")
    assert(reply.workerEvent == WorkerEventType.None)
    assert(current.getWorkerStatus() == normal)
    assert(currentStats.isEmpty)
  }

  test("a heartbeat overlapping worker loss cannot recreate its stats") {
    register()
    heartbeat(Some(stats))
    whileHeartbeatBlocked(Some(stats)) {
      lose()
      assert(currentStats.isEmpty)
    }
    assert(!master.statusSystem.workersMap.containsKey(worker.toUniqueId))
    assert(currentStats.isEmpty)
  }

  for (value <- Seq(Some(stats), None)) {
    test(s"a heartbeat with $value from before re-registration cannot change the new stats") {
      register()
      val restarted = WorkerStats(Map(WorkerStats.MemoryPressureRatio -> 0.25))
      whileHeartbeatBlocked(value) {
        register()
        assert(currentStats.isEmpty)
        heartbeat(Some(restarted))
      }
      assert(currentStats.contains(restarted))
    }
  }

  for (value <- Seq(Some(stats), None)) {
    test(s"an earlier heartbeat with $value cannot replace a later observation") {
      register()
      heartbeat(Some(stats))
      val fresh = WorkerStats(Map(WorkerStats.MemoryPressureRatio -> 0.75))
      whileHeartbeatBlocked(value) {
        assert(heartbeat(Some(fresh)).registered)
      }
      assert(currentStats.contains(fresh))
    }
  }

  for (value <- Seq(Some(stats), None)) {
    test(s"a heartbeat with $value from before invalidation cannot change fresh observations") {
      register()
      heartbeat(Some(stats))
      val fresh = WorkerStats(Map(WorkerStats.MemoryPressureRatio -> 0.75))
      whileHeartbeatBlocked(value) {
        master.statusSystem.invalidateWorkerStats()
        assert(master.statusSystem.workersMap.containsKey(worker.toUniqueId))
        assert(currentStats.isEmpty)
        assert(heartbeat(Some(fresh)).registered)
      }
      assert(currentStats.contains(fresh))
    }
  }

  test("snapshot restoration clears observations and accepts fresh worker heartbeats") {
    register()
    heartbeat(Some(stats))
    val fresh = WorkerStats(Map(WorkerStats.MemoryPressureRatio -> 0.75))
    val snapshot = Files.createTempFile("worker-stats", ".snapshot").toFile
    try {
      master.statusSystem.writeMetaInfoToFile(snapshot)
      whileHeartbeatBlocked(Some(stats)) {
        master.statusSystem.restoreMetaFromFile(snapshot)
        assert(master.statusSystem.workersMap.containsKey(worker.toUniqueId))
        assert(currentStats.isEmpty)
        assert(heartbeat(Some(fresh)).registered)
      }
      assert(currentStats.contains(fresh))
    } finally {
      Files.deleteIfExists(snapshot.toPath)
    }
  }

  test("snapshot restoration removes stats for workers absent from the snapshot") {
    val snapshot = Files.createTempFile("worker-stats-absent", ".snapshot").toFile
    try {
      master.statusSystem.writeMetaInfoToFile(snapshot)
      register()
      heartbeat(Some(stats))
      whileHeartbeatBlocked(Some(stats)) {
        master.statusSystem.restoreMetaFromFile(snapshot)
        assert(currentStats.isEmpty)
      }
      assert(!master.statusSystem.workersMap.containsKey(worker.toUniqueId))
      assert(!master.statusSystem.workerStats.containsKey(worker))
      assert(currentStats.isEmpty)
    } finally {
      Files.deleteIfExists(snapshot.toPath)
    }
  }
}
