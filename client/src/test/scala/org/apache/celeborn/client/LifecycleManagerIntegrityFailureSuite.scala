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

import java.nio.ByteBuffer
import java.util.Collections
import java.util.concurrent.{ConcurrentHashMap, CountDownLatch, FutureTask, ThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import java.util.function.Consumer

import scala.collection.mutable

import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers.{any, anyInt}
import org.mockito.Mockito._
import org.mockito.invocation.InvocationOnMock

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.client.commit.CommitHandler
import org.apache.celeborn.client.listener.ShuffleMappingListener.FetchStatus
import org.apache.celeborn.client.listener.ShuffleMappingListener.FetchStatus.{AVAILABLE, PENDING, SHUFFLE_DATA_LOST, UNAVAILABLE}
import org.apache.celeborn.common.{CelebornConf, CommitMetadata}
import org.apache.celeborn.common.meta.{ShufflePartitionLocationInfo, WorkerInfo}
import org.apache.celeborn.common.network.client.RpcResponseCallback
import org.apache.celeborn.common.network.protocol.SerdeVersion
import org.apache.celeborn.common.protocol._
import org.apache.celeborn.common.protocol.message.ControlMessages.{CheckQuotaResponse, GetReducerFileGroup, GetReducerFileGroupResponse, HeartbeatFromApplicationResponse, MapperEnd, MapperEndResponse, ReadReducerPartitionEnd, StageEnd}
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.rpc.{RpcCallContext, RpcEndpointRef, RpcEnv}
import org.apache.celeborn.common.rpc.netty.{LocalNettyRpcCallContext, NettyRpcEnv, RemoteNettyRpcCallContext}
import org.apache.celeborn.common.util.JavaUtils

class LifecycleManagerIntegrityFailureSuite extends CelebornFunSuite {
  private val validationError = "AQE Partition 0 failed validation check"

  // Exercise real RPC dispatch and lifecycle decisions without starting a master or RPC threads.
  private def fixture(): (LifecycleManager, CommitManager, AtomicInteger) = {
    val manager = mock(classOf[LifecycleManager], CALLS_REAL_METHODS)
    val commit = mock(classOf[CommitManager])
    setField(manager, "conf", new CelebornConf())
    setField(manager, "registeredShuffle", ConcurrentHashMap.newKeySet[Int]())
    setField(
      manager,
      "shuffleIdMapping",
      JavaUtils.newConcurrentHashMap[
        Int,
        mutable.LinkedHashMap[String, (Int, Boolean)]]())
    setField(manager, "failedIntegrityShuffles", JavaUtils.newConcurrentHashMap[Int, String]())
    setField(manager, "shuffleIdGenerator", new AtomicInteger())
    setField(manager, "appShuffleDeterminateMap", JavaUtils.newConcurrentHashMap[Int, Boolean]())
    setField(
      manager,
      "celebornShuffleIdToAppShuffleIdMap",
      JavaUtils.newConcurrentHashMap[Int, Integer]())
    setField(manager, "unregisterShuffleTime", JavaUtils.newConcurrentHashMap[Int, Long]())
    setField(manager, "unregisterShuffleCallback", None)
    setField(manager, "validateCelebornShuffleIdForClean", None)
    setField(manager, "clientSource", None)
    setField(manager, "shuffleCommitListener", None)
    setField(manager, "stageRerunListener", None)
    setField(manager, "fetchFailureCount", new AtomicLong(0L))
    setField(manager, "stageRerunCount", new AtomicLong(0L))
    manager.registerReportTaskShuffleFetchFailurePreCheck(new java.util.function.Function[
      java.lang.Long,
      Boolean] {
      override def apply(id: java.lang.Long): Boolean = true
    })
    setField(manager, "appShuffleTrackerCallback", None)
    setField(manager, "commitManager", commit)
    setField(manager, "shufflePartitionType", JavaUtils.newConcurrentHashMap[Int, PartitionType]())
    when(manager.getPartitionType(anyInt())).thenReturn(PartitionType.REDUCE)
    when(commit.isStageEnd(anyInt())).thenReturn(true)
    when(commit.finishPartition(anyInt(), anyInt(), anyInt(), anyInt(), any[CommitMetadata]))
      .thenReturn((true, ""))
    when(commit.areAllMapperAttemptsFinished(anyInt())).thenReturn(true)
    val callbacks = new AtomicInteger()
    manager.registerShuffleTrackerCallback(new Consumer[Integer] {
      override def accept(id: Integer): Unit = { callbacks.incrementAndGet() }
    })
    manager.registerAppShuffleDeterminate(10, determinate = false)
    (manager, commit, callbacks)
  }

  private def setField(manager: LifecycleManager, name: String, value: AnyRef): Unit = {
    val field = classOf[LifecycleManager].getDeclaredFields
      .find(f => f.getName == name || f.getName.endsWith("$$" + name)).get
    field.setAccessible(true)
    field.set(manager, value)
  }

  private def reply(manager: LifecycleManager, request: Any): AnyRef = {
    val context = mock(classOf[RpcCallContext])
    manager.receiveAndReply(context)(request)
    val response = ArgumentCaptor.forClass(classOf[Object])
    verify(context).reply(response.capture())
    response.getValue
  }

  private def shuffleId(
      manager: LifecycleManager,
      attempt: Int,
      appId: Int = 10,
      isWriter: Boolean = true,
      isBarrierStage: Boolean = false): PbGetShuffleIdResponse = {
    reply(
      manager,
      PbGetShuffleId.newBuilder()
        .setAppShuffleId(appId)
        .setAppShuffleIdentifier(s"$appId-0-$attempt")
        .setIsShuffleWriter(isWriter)
        .setIsBarrierStage(isBarrierStage)
        .build()).asInstanceOf[PbGetShuffleIdResponse]
  }

  private def fetchFailure(manager: LifecycleManager, id: Int, appId: Int = 10): Boolean = {
    reply(
      manager,
      PbReportShuffleFetchFailure.newBuilder()
        .setAppShuffleId(appId).setShuffleId(id).build())
      .asInstanceOf[PbReportShuffleFetchFailureResponse].getSuccess
  }

  private def finish(
      manager: LifecycleManager,
      id: Int,
      end: Int): PbReadReducerPartitionEndResponse = {
    reply(manager, ReadReducerPartitionEnd(id, 0, if (end == 0) 2 else 0, end, 1, 100L))
      .asInstanceOf[PbReadReducerPartitionEndResponse]
  }

  private def stubStageEndSend(manager: LifecycleManager): Unit = {
    val rpcEnv = mock(classOf[RpcEnv])
    val endpoint = mock(classOf[RpcEndpointRef])
    when(manager.rpcEnv).thenReturn(rpcEnv)
    when(rpcEnv.endpointRef(manager)).thenReturn(endpoint)
    setField(manager, "mapperEndCallback", None)
  }

  private def mapperEnd(manager: LifecycleManager, id: Int, mapId: Int): Unit = {
    val response = reply(
      manager,
      MapperEnd(
        id,
        mapId,
        0,
        2,
        -1,
        Collections.emptyMap(),
        0,
        Array.empty,
        Array.empty,
        SerdeVersion.V1)).asInstanceOf[MapperEndResponse]
    assert(response.status == StatusCode.SUCCESS)
  }

  private def observeFetchStatus(manager: LifecycleManager)
      : mutable.ArrayBuffer[(Int, Int, FetchStatus)] = {
    val observations = mutable.ArrayBuffer.empty[(Int, Int, FetchStatus)]
    manager.registerShuffleMappingListener((appId, _, id, status) => {
      observations += ((appId, id, status))
    })
    observations
  }

  Seq(1, 0).foreach { end =>
    test(
      s"partial integrity failure cannot trigger stage rerun or accept corrected reports, end=$end") {
      val (manager, commit, callbacks) = fixture()
      val observations = observeFetchStatus(manager)
      val id = shuffleId(manager, 0).getShuffleId
      when(commit.finishPartition(anyInt(), anyInt(), anyInt(), anyInt(), any[CommitMetadata]))
        .thenReturn((false, validationError))
      assert(finish(
        manager,
        id,
        end).getStatus == StatusCode.READ_REDUCER_PARTITION_END_FAILED.getValue)
      assert(!fetchFailure(manager, id))
      assert(callbacks.get() == 0)
      assert(!shuffleId(manager, 1).getSuccess)
      when(commit.finishPartition(anyInt(), anyInt(), anyInt(), anyInt(), any[CommitMetadata]))
        .thenReturn((true, ""))
      assert(finish(manager, id, end).getErrorMsg == validationError)
      assert(!shuffleId(manager, 1, isWriter = false).getSuccess)
      assert(observations.toList == List((10, id, AVAILABLE), (10, id, UNAVAILABLE)))
      verify(commit, times(1)).finishPartition(
        anyInt(),
        anyInt(),
        anyInt(),
        anyInt(),
        any[CommitMetadata])
    }
  }

  test("a physical generation allocated before the integrity failure cannot bypass it") {
    val (manager, commit, _) = fixture()
    val first = shuffleId(manager, 0).getShuffleId
    assert(fetchFailure(manager, first))
    val second = shuffleId(manager, 1).getShuffleId
    assert(second != first)
    when(commit.finishPartition(anyInt(), anyInt(), anyInt(), anyInt(), any[CommitMetadata]))
      .thenReturn((false, validationError))
    finish(manager, first, 1)
    when(commit.finishPartition(anyInt(), anyInt(), anyInt(), anyInt(), any[CommitMetadata]))
      .thenReturn((true, ""))
    assert(finish(manager, second, 1).getErrorMsg == validationError)
    assert(!fetchFailure(manager, second))
    assert(!shuffleId(manager, 2).getSuccess)
  }

  test("shuffle mapping reports pending, mapper completion and invalidation for a reused ID") {
    val (manager, commit, _) = fixture()
    stubStageEndSend(manager)
    setField(manager, "celebornSkewShuffleCheckCallback", None)
    manager.registerAppShuffleDeterminate(10, determinate = true)

    val observations = mutable.ArrayBuffer.empty[(Int, String, Int, FetchStatus)]
    manager.registerShuffleMappingListener((appId, identifier, id, status) => {
      observations += ((appId, identifier, id, status))
    })
    when(commit.isStageEnd(anyInt())).thenReturn(false)
    when(commit.areAllMapperAttemptsFinished(anyInt())).thenReturn(false)
    when(commit.finishMapperAttempt(
      anyInt(),
      anyInt(),
      anyInt(),
      anyInt(),
      anyInt(),
      any(),
      anyInt(),
      any(),
      any())).thenReturn((true, false), (true, true), (true, true))

    val first = shuffleId(manager, 0).getShuffleId
    assert(shuffleId(manager, 1).getShuffleId == first)
    mapperEnd(manager, first, 0)
    assert(observations.map(_._4).toList == List(PENDING, PENDING))
    mapperEnd(manager, first, 1)
    when(commit.areAllMapperAttemptsFinished(first)).thenReturn(true)
    assert(shuffleId(manager, 1).getShuffleId == first)
    assert(observations.forall(_._4 == PENDING))
    when(commit.isStageEnd(first)).thenReturn(true)
    manager.receive(StageEnd(first))
    assert(shuffleId(manager, 1).getShuffleId == first)
    assert(fetchFailure(manager, first))
    mapperEnd(manager, first, 1)
    fetchFailure(manager, first)
    val second = shuffleId(manager, 2).getShuffleId
    assert(first != second)
    when(commit.isStageEnd(second)).thenReturn(true)
    manager.unregisterAppShuffle(10, hasMapping = true)

    assert(observations.toList == List(
      (10, "10-0-0", first, PENDING),
      (10, "10-0-1", first, PENDING),
      (10, "10-0-1", first, PENDING),
      (10, "", first, AVAILABLE),
      (10, "10-0-1", first, AVAILABLE),
      (10, "10-0-0", first, UNAVAILABLE),
      (10, "10-0-2", second, PENDING),
      (10, "", second, UNAVAILABLE)))
  }

  private def withCommitManager(f: (LifecycleManager, CommitManager, WorkerStatusTracker) => Unit)
      : Unit = {
    val (manager, _, _) = fixture()
    stubStageEndSend(manager)
    manager.conf.set(CelebornConf.CLIENT_BATCH_HANDLE_COMMIT_PARTITION_ENABLED, false)
    manager.conf.set(CelebornConf.CLIENT_PUSH_REPLICATE_ENABLED, false)
    setField(manager, "shuffleAllocatedWorkers", new LifecycleManager.ShuffleAllocatedWorkers)
    val tracker = spy[WorkerStatusTracker](new WorkerStatusTracker(manager.conf, manager))
    setField(manager, "workerStatusTracker", tracker)
    setField(manager, "rpcSharedThreadPool", mock(classOf[ThreadPoolExecutor]))
    val commit = new CommitManager("test", manager.conf, manager)
    setField(manager, "commitManager", commit)
    commit.start()
    try {
      f(manager, commit, tracker)
    } finally {
      commit.stop()
    }
  }

  private def commitReducerShuffle(
      manager: LifecycleManager,
      commit: CommitManager,
      stageRerun: Boolean): (Int, WorkerInfo) = {
    manager.conf.set(CelebornConf.CLIENT_STAGE_RERUN_ENABLED, stageRerun)
    manager.conf.set(CelebornConf.CLIENT_SHUFFLE_DATA_LOST_ON_UNKNOWN_WORKER_ENABLED, true)
    val id = if (stageRerun) shuffleId(manager, 0).getShuffleId else 10
    val worker = new WorkerInfo("localhost", 1001, 1002, 1003, 1004)
    manager.registeredShuffle.add(id)
    manager.shuffleAllocatedWorkers.put(id, JavaUtils.newConcurrentHashMap())
    manager.shuffleAllocatedWorkers.get(id).put(
      worker.toUniqueId,
      new ShufflePartitionLocationInfo(worker))
    commit.registerShuffle(id, 2, false, 1)
    mapperEnd(manager, id, 0)
    mapperEnd(manager, id, 1)
    manager.receive(StageEnd(id))
    (id, worker)
  }

  private def readReducerFileGroup(manager: LifecycleManager, id: Int): StatusCode = {
    val reader = mock(classOf[LocalNettyRpcCallContext])
    manager.receiveAndReply(reader)(GetReducerFileGroup(id, false, SerdeVersion.V1))
    val result = ArgumentCaptor.forClass(classOf[GetReducerFileGroupResponse])
    verify(reader).reply(result.capture())
    result.getValue.status
  }

  private def heartbeat(
      tracker: WorkerStatusTracker,
      id: Int,
      unknown: java.util.List[WorkerInfo]): Unit =
    tracker.handleHeartbeatResponse(HeartbeatFromApplicationResponse(
      StatusCode.SUCCESS,
      Collections.emptyList(),
      unknown,
      Collections.emptyList(),
      Collections.singletonList(Int.box(id)),
      CheckQuotaResponse(true, "")))

  Seq(false, true).foreach { stageRerun =>
    test(s"file-group responses report worker loss and recovery, stageRerun=$stageRerun") {
      withCommitManager { (manager, commit, tracker) =>
        val observations = observeFetchStatus(manager)
        val (id, worker) = commitReducerShuffle(manager, commit, stageRerun)
        assert(observations.last == ((10, id, AVAILABLE)))
        observations.clear()

        assert(readReducerFileGroup(manager, id) == StatusCode.SUCCESS)
        heartbeat(tracker, id, Collections.singletonList(worker))
        assert(observations.isEmpty)
        assert(readReducerFileGroup(manager, id) == StatusCode.SHUFFLE_DATA_LOST)
        assert(readReducerFileGroup(manager, id) == StatusCode.SHUFFLE_DATA_LOST)
        heartbeat(tracker, id, Collections.emptyList())
        assert(observations.toList == List((10, id, SHUFFLE_DATA_LOST)))
        assert(readReducerFileGroup(manager, id) == StatusCode.SUCCESS)
        assert(readReducerFileGroup(manager, id) == StatusCode.SUCCESS)
        assert(observations.toList == List((10, id, SHUFFLE_DATA_LOST), (10, id, AVAILABLE)))
      }
    }

    test(s"a delayed file-group loss cannot override a newer success, stageRerun=$stageRerun") {
      withCommitManager { (manager, commit, tracker) =>
        val observations = observeFetchStatus(manager)
        val (id, worker) = commitReducerShuffle(manager, commit, stageRerun)
        assert(observations.last == ((10, id, AVAILABLE)))
        observations.clear()

        heartbeat(tracker, id, Collections.singletonList(worker))
        val lossReplyStarted = new CountDownLatch(1)
        val releaseLossReply = new CountDownLatch(1)
        val reader = mock(classOf[LocalNettyRpcCallContext])
        doAnswer((invocation: InvocationOnMock) => {
          val response = invocation.getArgument[GetReducerFileGroupResponse](0)
          assert(response.status == StatusCode.SHUFFLE_DATA_LOST)
          lossReplyStarted.countDown()
          assert(releaseLossReply.await(10, TimeUnit.SECONDS))
          null
        }).when(reader).reply(any())
        val delayedRead = new FutureTask[Unit](() =>
          manager.receiveAndReply(reader)(GetReducerFileGroup(id, false, SerdeVersion.V1)))
        new Thread(delayedRead, "delayed-reducer-file-group").start()
        try {
          assert(lossReplyStarted.await(10, TimeUnit.SECONDS))
          heartbeat(tracker, id, Collections.emptyList())
          assert(readReducerFileGroup(manager, id) == StatusCode.SUCCESS)
          assert(observations.isEmpty)
        } finally {
          releaseLossReply.countDown()
          delayedRead.get(10, TimeUnit.SECONDS)
        }
        assert(observations.isEmpty)
      }
    }
  }

  test("overlapping stage-end requests report only one final commit") {
    withCommitManager { (manager, commit, _) =>
      val id = 10
      manager.shuffleAllocatedWorkers.put(id, JavaUtils.newConcurrentHashMap())
      setField(manager, "latestPartitionLocation", JavaUtils.newConcurrentHashMap())
      val reports = new AtomicInteger()
      manager.registerShuffleCommitListener((_, _, _, _, _, _, _) => reports.incrementAndGet())
      commit.registerShuffle(id, 2, false, 1)

      // Let a second request run after the first has read the stage-end flag.
      val first = spy[CommitHandler](commit.getCommitHandler(id))
      val second = new FutureTask[Boolean](() => commit.tryFinalCommit(id))
      doAnswer((invocation: InvocationOnMock) => {
        val ended = invocation.callRealMethod()
        new Thread(second, "concurrent-stage-end").start()
        second.get(10, TimeUnit.SECONDS)
        ended
      }).when(first).isStageEnd(id)

      val committed = first.tryFinalCommit(id, _ => ())
      assert(committed != second.get(10, TimeUnit.SECONDS))
      assert(reports.get() == 1)
    }
  }

  Seq(false, true).foreach { dataLost =>
    test(s"interrupted commit listener preserves the final fetch status, dataLost=$dataLost") {
      withCommitManager { (manager, commit, _) =>
        manager.conf.set(CelebornConf.CLIENT_PUSH_REPLICATE_ENABLED, true)
        val statuses = observeFetchStatus(manager)
        val id = shuffleId(manager, 0).getShuffleId
        val primary = new PartitionLocation(0, 0, "w1", 1, 2, 3, 4, PartitionLocation.Mode.PRIMARY)
        val replica = new PartitionLocation(0, 0, "w2", 1, 2, 3, 4, PartitionLocation.Mode.REPLICA)
        val primaries = new ShufflePartitionLocationInfo(primary.getWorker)
        val replicas = new ShufflePartitionLocationInfo(replica.getWorker)
        primaries.addPrimaryPartitions(Collections.singletonList(primary))
        replicas.addReplicaPartitions(Collections.singletonList(replica))
        val workers = JavaUtils.newConcurrentHashMap[String, ShufflePartitionLocationInfo]()
        workers.put(primaries.workerInfo.toUniqueId, primaries)
        workers.put(replicas.workerInfo.toUniqueId, replicas)
        manager.shuffleAllocatedWorkers.put(id, workers)
        manager.registeredShuffle.add(id)
        commit.registerShuffle(id, 2, false, 1)

        // Simulate a completed batch so the final commit needs no worker RPCs.
        val info = commit.committedPartitionInfo.get(id)
        info.handledPartitionLocations.add(primary)
        info.handledPartitionLocations.add(replica)
        if (dataLost) {
          info.failedPrimaryPartitionIds.put(primary.getUniqueId, primaries.workerInfo)
          info.failedReplicaPartitionIds.put(replica.getUniqueId, replicas.workerInfo)
        }
        mapperEnd(manager, id, 0)
        mapperEnd(manager, id, 1)
        assert(statuses.toList == List((10, id, PENDING)))
        assert(primaries.getPrimaryPartitions().contains(primary))
        assert(replicas.getReplicaPartitions().contains(replica))

        val interrupted = new InterruptedException("commit listener interrupted")
        var reports = 0
        manager.registerShuffleCommitListener((_, _, _, _, _, _, _) => {
          reports += 1
          throw interrupted
        })
        val thrown = intercept[InterruptedException] { manager.receive(StageEnd(id)) }
        assert(thrown eq interrupted)
        assert(commit.isStageEnd(id))
        val expected = if (dataLost) SHUFFLE_DATA_LOST else AVAILABLE
        assert(statuses.toList == List((10, id, PENDING), (10, id, expected)))
        assert(primaries.getPrimaryPartitions().isEmpty)
        assert(replicas.getReplicaPartitions().isEmpty)

        manager.receive(StageEnd(id))
        assert(reports == 1)
        assert(statuses.size == 2)
      }
    }

    Seq(false, true).foreach { stageRerun =>
      test(
        s"failed reducer reply preserves stage end, dataLost=$dataLost, stageRerun=$stageRerun") {
        withCommitManager { (manager, commit, _) =>
          manager.conf.set(CelebornConf.CLIENT_STAGE_RERUN_ENABLED, stageRerun)
          val statuses = observeFetchStatus(manager)
          val commits = mutable.ArrayBuffer.empty[(Int, Boolean)]
          manager.registerShuffleCommitListener((id, _, _, _, _, _, lost) =>
            commits += ((id, lost)))
          val id = if (stageRerun) shuffleId(manager, 0).getShuffleId else 10
          manager.registeredShuffle.add(id)
          manager.shuffleAllocatedWorkers.put(id, JavaUtils.newConcurrentHashMap())
          commit.registerShuffle(id, 2, false, 1)
          mapperEnd(manager, id, 0)
          mapperEnd(manager, id, 1)
          if (dataLost) {
            commit.committedPartitionInfo.get(id).failedPrimaryPartitionIds.put(
              "0-0",
              mock(classOf[WorkerInfo]))
          }
          val env = mock(classOf[NettyRpcEnv])
          when(env.serialize(any())).thenReturn(ByteBuffer.allocate(1))
          val callback = mock(classOf[RpcResponseCallback])
          val failure = new IllegalStateException("reducer reply failed")
          doThrow(failure).when(callback).onSuccess(any())
          val reader = new RemoteNettyRpcCallContext(env, callback, null, null)
          manager.receiveAndReply(reader)(GetReducerFileGroup(id, false, SerdeVersion.V1))
          verify(callback, never()).onSuccess(any())
          if (stageRerun) assert(statuses.toList == List((10, id, PENDING)))
          statuses.clear()

          val thrown = intercept[IllegalStateException] { manager.receive(StageEnd(id)) }
          assert(thrown eq failure)
          assert(commit.isStageEnd(id))
          val expected = if (dataLost) SHUFFLE_DATA_LOST else AVAILABLE
          assert(commits.toList == List((id, dataLost)))
          assert(statuses.toList == List((10, id, expected)))
          manager.receive(StageEnd(id))
          assert(commits.size == 1)
          assert(statuses.size == 1)
        }
      }
    }

    test(s"registered shuffle reports the final commit result, dataLost=$dataLost") {
      withCommitManager { (manager, commit, tracker) =>
        val observations = mutable.ArrayBuffer.empty[(Int, String, Int, FetchStatus)]
        manager.registerShuffleMappingListener((appId, identifier, id, status) => {
          observations += ((appId, identifier, id, status))
        })
        val id = shuffleId(manager, 0).getShuffleId
        manager.registeredShuffle.add(id)
        manager.shuffleAllocatedWorkers.put(id, JavaUtils.newConcurrentHashMap())
        commit.registerShuffle(id, 2, false, 1)
        mapperEnd(manager, id, 0)
        mapperEnd(manager, id, 1)
        val reader = mock(classOf[LocalNettyRpcCallContext])
        manager.receiveAndReply(reader)(GetReducerFileGroup(id, false, SerdeVersion.V1))
        verify(reader, never()).reply(any())
        assert(shuffleId(manager, 0).getShuffleId == id)
        assert(observations.map(_._4).toList == List(PENDING, PENDING))

        if (dataLost) {
          commit.committedPartitionInfo.get(id).failedPrimaryPartitionIds.put(
            "0-0",
            mock(classOf[WorkerInfo]))
        }
        // The commit handler records worker failures before marking the stage ended.
        doAnswer((_: InvocationOnMock) => {
          assert(commit.isStageEndOrInProcess(id) && !commit.isStageEnd(id))
          assert(shuffleId(manager, 0).getShuffleId == id)
          assert(observations.last._4 == PENDING)
          verify(reader, never()).reply(any())
          null
        }).when(tracker).recordWorkerFailure(any())
        manager.receive(StageEnd(id))
        val response = ArgumentCaptor.forClass(classOf[GetReducerFileGroupResponse])
        verify(reader).reply(response.capture())
        assert(response.getValue.status ==
          (if (dataLost) StatusCode.SHUFFLE_DATA_LOST else StatusCode.SUCCESS))
        val expected = if (dataLost) SHUFFLE_DATA_LOST else AVAILABLE
        assert(observations.last == ((10, "", id, expected)))
        assert(shuffleId(manager, 0).getShuffleId == id)
        assert(observations.last == ((10, "10-0-0", id, expected)))
      }
    }
  }

  test("barrier failure and rerun each report the unregistered shuffle once") {
    val (manager, _, _) = fixture()
    val statuses = mutable.ArrayBuffer.empty[FetchStatus]
    manager.registerShuffleMappingListener((_, _, _, status) => statuses += status)

    val id = shuffleId(manager, 0).getShuffleId
    val failure = PbReportBarrierStageAttemptFailure.newBuilder()
      .setAppShuffleId(10).setAppShuffleIdentifier("10-0-0").build()
    assert(reply(manager, failure).asInstanceOf[PbReportBarrierStageAttemptFailureResponse]
      .getSuccess)
    assert(shuffleId(manager, 0).getShuffleId == id)
    assert(statuses.toList == List(AVAILABLE, UNAVAILABLE))
    val second = shuffleId(manager, 1, isBarrierStage = true).getShuffleId
    val third = shuffleId(manager, 2, isBarrierStage = true).getShuffleId
    assert(Set(id, second, third).size == 3)
    assert(statuses.toList == List(AVAILABLE, UNAVAILABLE, AVAILABLE, UNAVAILABLE, AVAILABLE))
  }

  test("physical unregister reports only a mapped shuffle once") {
    val (manager, _, _) = fixture()
    val observations = observeFetchStatus(manager)
    manager.registerAppShuffleDeterminate(0, determinate = false)
    val first = shuffleId(manager, 0, appId = 0).getShuffleId
    val replacement = shuffleId(manager, 1, appId = 0).getShuffleId
    assert(first != replacement)

    manager.unregisterShuffle(first)
    manager.unregisterShuffle(first)
    manager.unregisterShuffle(Int.MaxValue)

    assert(manager.getUnregisterShuffleTime().containsKey(first))
    assert(manager.getUnregisterShuffleTime().containsKey(Int.MaxValue))
    assert(observations.toList ==
      List((0, first, AVAILABLE), (0, replacement, AVAILABLE), (0, first, UNAVAILABLE)))
  }

  test("terminal integrity failure reports every physical ID once and blocks late availability") {
    val (manager, commit, _) = fixture()
    stubStageEndSend(manager)
    setField(manager, "celebornSkewShuffleCheckCallback", None)
    val observations = observeFetchStatus(manager)
    val first = shuffleId(manager, 0).getShuffleId
    val second = shuffleId(manager, 1).getShuffleId
    assert(first != second)
    manager.registerAppShuffleDeterminate(10, determinate = true)
    assert(shuffleId(manager, 2).getShuffleId == second)
    manager.getShuffleIdMapping.get(10).put("10-0-2", (second, true))
    manager.unregisterShuffle(first)
    observations.clear()

    when(commit.finishPartition(anyInt(), anyInt(), anyInt(), anyInt(), any[CommitMetadata]))
      .thenReturn((false, validationError))
    assert(finish(manager, first, 1).getErrorMsg == validationError)
    assert(finish(manager, second, 1).getErrorMsg == validationError)
    assert(finish(manager, first, 1).getErrorMsg == validationError)
    assert(!shuffleId(manager, 3, isWriter = false).getSuccess)

    when(commit.finishMapperAttempt(
      anyInt(),
      anyInt(),
      anyInt(),
      anyInt(),
      anyInt(),
      any(),
      anyInt(),
      any(),
      any())).thenReturn((true, true))
    mapperEnd(manager, second, 1)
    assert(observations.toList == List((10, first, UNAVAILABLE), (10, second, UNAVAILABLE)))
  }

  test("ordinary fetch failure and full-partition integrity failure retain stage rerun") {
    val (manager, commit, callbacks) = fixture()
    val first = shuffleId(manager, 0).getShuffleId
    assert(fetchFailure(manager, first))
    val second = shuffleId(manager, 1).getShuffleId
    assert(second != first)
    when(commit.finishPartition(anyInt(), anyInt(), anyInt(), anyInt(), any[CommitMetadata]))
      .thenReturn((false, "full-partition mismatch"))
    finish(manager, second, Integer.MAX_VALUE)
    assert(fetchFailure(manager, second))
    assert(shuffleId(manager, 2).getSuccess)
    assert(callbacks.get() == 2)
  }

  test("integrity failure does not block unrelated logical shuffles") {
    val (manager, commit, _) = fixture()
    val bad = shuffleId(manager, 0).getShuffleId
    when(commit.finishPartition(anyInt(), anyInt(), anyInt(), anyInt(), any[CommitMetadata]))
      .thenReturn((false, validationError))
    finish(manager, bad, 1)
    val unrelated = shuffleId(manager, 0, appId = 20)
    assert(unrelated.getSuccess)
    when(commit.finishPartition(anyInt(), anyInt(), anyInt(), anyInt(), any[CommitMetadata]))
      .thenReturn((true, ""))
    assert(finish(manager, unrelated.getShuffleId, 1).getStatus == StatusCode.SUCCESS.getValue)
    assert(fetchFailure(manager, unrelated.getShuffleId, appId = 20))
  }

  test("logical shuffle unregister removes its integrity failure") {
    val (manager, commit, _) = fixture()
    val first = shuffleId(manager, 0).getShuffleId
    when(commit.finishPartition(anyInt(), anyInt(), anyInt(), anyInt(), any[CommitMetadata]))
      .thenReturn((false, validationError))
    finish(manager, first, 1)
    manager.unregisterAppShuffle(10, hasMapping = true)
    assert(shuffleId(manager, 1).getSuccess)
    when(commit.finishPartition(anyInt(), anyInt(), anyInt(), anyInt(), any[CommitMetadata]))
      .thenReturn((true, ""))
    assert(finish(manager, first, 1).getStatus == StatusCode.SUCCESS.getValue)
  }
}
