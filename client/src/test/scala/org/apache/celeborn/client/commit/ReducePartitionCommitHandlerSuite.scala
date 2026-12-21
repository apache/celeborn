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

package org.apache.celeborn.client.commit

import java.nio.ByteBuffer
import java.util.concurrent.{ConcurrentHashMap, CountDownLatch, FutureTask, ScheduledExecutorService, ThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.LongAdder

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{Future, Promise}

import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers.{any, anyBoolean, anyInt, anyLong, eq => eqTo}
import org.mockito.Mockito.{doAnswer, doCallRealMethod, doThrow, mock, never, spy, times, verify, when}
import org.mockito.invocation.InvocationOnMock
import org.mockito.stubbing.Answer
import org.scalatest.concurrent.Eventually.{eventually, interval, timeout}
import org.scalatest.time.SpanSugar.convertIntToGrainOfTime

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.client.{CelebornClientSource, CommitManager, LifecycleManager, ShuffleCommittedInfo, WorkerStatusTracker}
import org.apache.celeborn.client.CommitManager.CommittedPartitionInfo
import org.apache.celeborn.client.LifecycleManager.ShuffleAllocatedWorkers
import org.apache.celeborn.client.listener.ShuffleCommitListener
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.meta.{ShufflePartitionLocationInfo, WorkerInfo}
import org.apache.celeborn.common.network.client.RpcResponseCallback
import org.apache.celeborn.common.network.protocol.{SerdeVersion, TransportMessage}
import org.apache.celeborn.common.protocol.{PartitionLocation, PartitionType, StorageInfo}
import org.apache.celeborn.common.protocol.message.ControlMessages
import org.apache.celeborn.common.protocol.message.ControlMessages.{CommitFiles, CommitFilesResponse, GetReducerFileGroupResponse}
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.rpc.RpcEndpointRef
import org.apache.celeborn.common.rpc.netty.{LocalNettyRpcCallContext, NettyRpcEnv, RemoteNettyRpcCallContext}
import org.apache.celeborn.common.util.{JavaUtils, ThreadUtils}

class ReducePartitionCommitHandlerSuite extends CelebornFunSuite {
  private val shuffleId = 1
  private val fileSize = 16L * 1024 * 1024

  private class CommitFixture(batchEnabled: Boolean) {
    val conf = new CelebornConf()
      .set(CelebornConf.CLIENT_BATCH_HANDLE_COMMIT_PARTITION_ENABLED, batchEnabled)
      .set(CelebornConf.CLIENT_BATCH_HANDLED_COMMIT_PARTITION_INTERVAL, 50L)
      .set(CelebornConf.CLIENT_PUSH_REPLICATE_ENABLED, false)
    val lifecycleManager = mock(classOf[LifecycleManager])
    val allocatedWorker = worker("allocated")
    allocatedWorker.endpoint = mock(classOf[RpcEndpointRef])
    val locations = Seq(2, 5).zipWithIndex.map { case (epoch, partitionId) =>
      new PartitionLocation(
        partitionId,
        epoch,
        allocatedWorker.host,
        allocatedWorker.rpcPort,
        allocatedWorker.pushPort,
        allocatedWorker.fetchPort,
        allocatedWorker.replicatePort,
        PartitionLocation.Mode.PRIMARY)
    }
    val allocation = new ShufflePartitionLocationInfo(allocatedWorker)
    allocation.addPrimaryPartitions(locations.asJava)
    val workers = JavaUtils.newConcurrentHashMap[String, ShufflePartitionLocationInfo]()
    workers.put(allocatedWorker.toUniqueId, allocation)
    val allocatedWorkers = new ShuffleAllocatedWorkers()
    allocatedWorkers.put(shuffleId, workers)
    val latest = JavaUtils.newConcurrentHashMap[Int, ConcurrentHashMap[Int, PartitionLocation]]()
    val partitions = JavaUtils.newConcurrentHashMap[Int, PartitionLocation]()
    locations.foreach(location => partitions.put(location.getId, location))
    latest.put(shuffleId, partitions)
    when(lifecycleManager.getPartitionType(shuffleId)).thenReturn(PartitionType.REDUCE)
    when(lifecycleManager.shuffleAllocatedWorkers).thenReturn(allocatedWorkers)
    when(lifecycleManager.workerSnapshots(shuffleId)).thenReturn(workers)
    when(lifecycleManager.latestPartitionLocation).thenReturn(latest)
    doCallRealMethod().when(lifecycleManager).registerShuffleCommitListener(
      any(classOf[ShuffleCommitListener]))
    doCallRealMethod().when(lifecycleManager).onShuffleCommitted(
      anyInt(),
      anyLong(),
      any(classOf[ShuffleCommittedInfo]),
      any(),
      anyBoolean())
    val observations = ArrayBuffer.empty[(Int, Long, Long, Long, Int, Int, Boolean)]
    lifecycleManager.registerShuffleCommitListener((id, elapsed, files, bytes, min, max, lost) =>
      observations += ((id, elapsed, files, bytes, min, max, lost)))
    val pool = ThreadUtils.newDaemonFixedThreadPool(1, "commit-info-test")
    when(lifecycleManager.rpcSharedThreadPool).thenReturn(pool)
    val tracker = new WorkerStatusTracker(conf, lifecycleManager)
    when(lifecycleManager.workerStatusTracker).thenReturn(tracker)
    val commitManager = new CommitManager("test-app", conf, lifecycleManager)

    def reportedEpochs: List[(Int, Int)] = observations.map {
      case (_, _, _, _, min, max, _) => (min, max)
    }.toList

    def response(
        committed: Seq[PartitionLocation],
        failed: Seq[PartitionLocation] = Nil): CommitFilesResponse = {
      val storage = committed.map { location =>
        val info = new StorageInfo(StorageInfo.Type.HDD, true, s"/${location.getUniqueId}")
        info.setFileSize(fileSize)
        location.getUniqueId -> info
      }.toMap
      val status = if (failed.nonEmpty) StatusCode.PARTIAL_SUCCESS else StatusCode.SUCCESS
      CommitFilesResponse(
        status,
        committed.map(_.getUniqueId).asJava,
        Seq.empty[String].asJava,
        failed.map(_.getUniqueId).asJava,
        Seq.empty[String].asJava,
        committedPrimaryStorageInfos = storage.asJava,
        totalWritten = committed.size * fileSize,
        fileCount = committed.size)
    }
  }

  private def withCommitFixture(batchEnabled: Boolean)(run: CommitFixture => Unit): Unit = {
    val fixture = new CommitFixture(batchEnabled)
    import fixture._
    commitManager.start()
    try {
      commitManager.registerShuffle(
        shuffleId,
        numMappers = 1,
        isSegmentGranularityVisible = false,
        numPartitions = locations.size)
      run(fixture)
    } finally {
      try commitManager.stop()
      finally ThreadUtils.shutdown(pool)
    }
  }

  Seq(false, true).foreach { dataLost =>
    val result = if (dataLost) "missing shuffle data" else "success"
    test(s"report final commit result once for $result") {
      withCommitFixture(batchEnabled = false) { fixture =>
        import fixture._
        val committed = if (dataLost) locations.take(1) else locations
        val failed = if (dataLost) locations.drop(1) else Seq.empty
        when(allocatedWorker.endpoint.ask[CommitFilesResponse](any(), any())(any()))
          .thenReturn(Future.successful(response(committed, failed)))

        assert(commitManager.tryFinalCommit(shuffleId))
        assert(commitManager.isStageDataLost(shuffleId) == dataLost)
        assert(!commitManager.tryFinalCommit(shuffleId))
        assert(observations.size == 1)
        val (id, elapsed, files, bytes, min, max, lost) = observations.head
        assert(elapsed >= 0L)
        assert((id, files, bytes, min, max, lost) ==
          ((shuffleId, committed.size.toLong, committed.size * fileSize, 2, 5, dataLost)))
      }
    }
  }

  test("report the final commit exactly once when a queued reducer reply fails") {
    withCommitFixture(batchEnabled = false) { fixture =>
      import fixture._
      when(allocatedWorker.endpoint.ask[CommitFilesResponse](any(), any())(any()))
        .thenReturn(Future.successful(response(locations)))
      val remote = newRemoteContext()
      val failure = new IllegalStateException("reducer reply failed")
      doThrow(failure).when(remote.callback).onSuccess(any())
      commitManager.handleGetReducerFileGroup(remote.context, shuffleId, SerdeVersion.V1)
      verify(remote.callback, never()).onSuccess(any())

      val thrown = intercept[IllegalStateException] {
        commitManager.tryFinalCommit(shuffleId)
      }
      assert(thrown eq failure)
      assert(commitManager.isStageEnd(shuffleId))
      assert(allocation.isEmpty())
      assert(observations.size == 1)
      val (id, _, files, bytes, min, max, lost) = observations.head
      assert((id, files, bytes, min, max, lost) == ((shuffleId, 2L, 2 * fileSize, 2, 5, false)))

      assert(!commitManager.tryFinalCommit(shuffleId))
      assert(observations.size == 1)
    }
  }

  test("report the highest primary epoch per partition in the final commit") {
    withCommitFixture(batchEnabled = false) { fixture =>
      import fixture._
      val split = new PartitionLocation(locations.head)
      split.setEpoch(7)
      allocation.addPrimaryPartitions(List(split).asJava)
      partitions.put(split.getId, split)
      when(allocatedWorker.endpoint.ask[CommitFilesResponse](any(), any())(any()))
        .thenReturn(Future.successful(response(locations :+ split)))

      assert(commitManager.tryFinalCommit(shuffleId))
      // Partition 0 has epochs 2 and 7. Partition 1 has epoch 5.
      assert(reportedEpochs == List((5, 7)))
    }
  }

  test("a late allocation during a reducer reply cannot change the final commit epochs") {
    withCommitFixture(batchEnabled = false) { fixture =>
      import fixture._
      when(allocatedWorker.endpoint.ask[CommitFilesResponse](any(), any())(any()))
        .thenReturn(Future.successful(response(locations)))
      val reader = mock(classOf[LocalNettyRpcCallContext])
      doAnswer((_: InvocationOnMock) => {
        val late = new PartitionLocation(locations.head)
        late.setEpoch(9)
        allocation.addPrimaryPartitions(List(late).asJava)
        partitions.put(late.getId, late)
        null
      }).when(reader).reply(any())
      commitManager.handleGetReducerFileGroup(reader, shuffleId, SerdeVersion.V1)
      verify(reader, never()).reply(any())

      assert(commitManager.tryFinalCommit(shuffleId))
      assert(partitions.get(0).getEpoch == 9)
      assert(reportedEpochs == List((2, 5)))
    }
  }

  test("report no epoch bounds when the final commit has no primary locations") {
    withCommitFixture(batchEnabled = false) { fixture =>
      import fixture._
      allocation.removeAllPrimaryPartitions()
      assert(commitManager.tryFinalCommit(shuffleId))
      assert(reportedEpochs == List((-1, -1)))
    }
  }

  test("commit time excludes the wait for a hard-split batch but totals include its files") {
    withCommitFixture(batchEnabled = true) { fixture =>
      import fixture._
      val batchSent = new CountDownLatch(1)
      val batchReply = Promise[CommitFilesResponse]()
      when(allocatedWorker.endpoint.ask[CommitFilesResponse](any(), any())(any()))
        .thenAnswer((call: InvocationOnMock) => {
          val ids = call.getArgument[CommitFiles](0).primaryIds.asScala
          if (ids == Seq(locations.head.getUniqueId)) {
            batchSent.countDown()
            batchReply.future
          } else {
            require(ids == Seq(locations.last.getUniqueId), s"Unexpected final commit: $ids")
            Future.successful(response(locations.tail))
          }
        })

      commitManager.registerCommitPartitionRequest(
        shuffleId,
        locations.head,
        Some(StatusCode.HARD_SPLIT))
      val info = commitManager.committedPartitionInfo.get(shuffleId)
      val stageEnd = new FutureTask[Boolean](() => commitManager.tryFinalCommit(shuffleId))
      val thread = new Thread(stageEnd, "test-stage-end")
      thread.setDaemon(true)
      val beforeBatchReplyMs =
        try {
          assert(batchSent.await(10, TimeUnit.SECONDS))
          val start = System.nanoTime()
          thread.start()
          // The final request has accounted for one file and stage end is waiting for the batch.
          eventually(timeout(10.seconds), interval(10.milliseconds)) {
            assert(info.currentShuffleFileCount.sum() == 1L)
            assert(thread.getState == Thread.State.TIMED_WAITING)
          }
          TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)
        } finally {
          batchReply.success(response(locations.take(1)))
        }

      assert(stageEnd.get(10, TimeUnit.SECONDS))
      assert(observations.size == 1)
      val (_, elapsed, files, bytes, _, _, lost) = observations.head
      assert(elapsed >= 0L && elapsed <= beforeBatchReplyMs)
      assert((files, bytes, lost) == ((2L, 2 * fileSize, false)))
      assert(reportedEpochs == List((2, 5)))
    }
  }

  test("mark data lost when an allocated worker becomes unknown") {
    // Heartbeats may report a different WorkerInfo instance for the same worker identity.
    val handler = newHandler(worker("allocated"))
    assert(handler.isStageDataLost(shuffleId))
  }

  test("do not mark data lost when an unrelated worker becomes unknown") {
    val handler = newHandler(worker("unrelated"))
    assert(!handler.isStageDataLost(shuffleId))
  }

  test("do not mark data lost when unknown-worker detection is disabled") {
    val handler = newHandler(worker("allocated"), detectionEnabled = false)
    assert(!handler.isStageDataLost(shuffleId))
  }

  test("do not mark data lost on an unknown worker when replication is enabled") {
    val handler = newHandler(worker("allocated"), replicationEnabled = true)
    assert(!handler.isStageDataLost(shuffleId))
  }

  test("do not mark data lost for an allocated worker with another failure status") {
    val handler = newHandler(worker("allocated"), status = StatusCode.WORKER_UNRESPONSIVE)
    assert(!handler.isStageDataLost(shuffleId))
  }

  test("do not mark data lost for a shuffle without allocated workers") {
    val handler = newHandler(worker("allocated"))
    assert(!handler.isStageDataLost(shuffleId + 1))
  }

  test("reuse a live broadcast instead of rebuilding the response on an rpc cache miss") {
    val cache = new BroadcastCache
    val handler = spy[ReducePartitionCommitHandler](newBroadcastHandler(cache))
    val remote = newRemoteContext()

    handler.handleGetReducerFileGroup(remote.context, shuffleId, SerdeVersion.V1)
    val handle = cache.currentHandle

    handler.handleGetReducerFileGroup(remote.context, shuffleId, SerdeVersion.V1)

    // The second miss must neither rebuild the response nor create another broadcast.
    verify(handler, times(1)).getMapperAttempts(shuffleId)
    verify(cache.lifecycleManager, times(1)).broadcastGetReducerFileGroupResponse(
      eqTo(shuffleId),
      any(classOf[GetReducerFileGroupResponse]))

    serializedMessagesOf(remote, 2).foreach {
      case response: GetReducerFileGroupResponse =>
        assert(response.status == StatusCode.SUCCESS)
        assert(response.broadcast.sameElements(handle))
        assert(response.fileGroup.isEmpty)
        assert(response.attempts.isEmpty)
      case other => fail(s"expected a broadcast response, got ${other.getClass.getName}")
    }
  }

  test("rebuild the response on an rpc cache miss after the broadcast was invalidated") {
    val cache = new BroadcastCache
    val handler = spy[ReducePartitionCommitHandler](newBroadcastHandler(cache))
    val remote = newRemoteContext()

    handler.handleGetReducerFileGroup(remote.context, shuffleId, SerdeVersion.V1)
    val firstHandle = cache.currentHandle

    cache.invalidate()
    handler.handleGetReducerFileGroup(remote.context, shuffleId, SerdeVersion.V1)

    // Nothing to reuse, so the response is built a second time and broadcast anew.
    verify(handler, times(2)).getMapperAttempts(shuffleId)
    verify(cache.lifecycleManager, times(2)).broadcastGetReducerFileGroupResponse(
      eqTo(shuffleId),
      any(classOf[GetReducerFileGroupResponse]))

    val secondHandle = cache.currentHandle
    assert(!secondHandle.sameElements(firstHandle))
    val replies =
      serializedMessagesOf(remote, 2).map(_.asInstanceOf[GetReducerFileGroupResponse])
    assert(replies.head.broadcast.sameElements(firstHandle))
    assert(replies.last.broadcast.sameElements(secondHandle))
  }

  test("reply with the whole response when the broadcast cannot be created") {
    val cache = new BroadcastCache(canCreate = false)
    val handler = newBroadcastHandler(cache)
    val remote = newRemoteContext()

    handler.handleGetReducerFileGroup(remote.context, shuffleId, SerdeVersion.V1)

    verify(cache.lifecycleManager, times(1)).broadcastGetReducerFileGroupResponse(
      eqTo(shuffleId),
      any(classOf[GetReducerFileGroupResponse]))
    assertWholeResponse(serializedMessagesOf(remote, 1).head)
  }

  test("reply with the whole response when broadcasting is disabled") {
    val cache = new BroadcastCache
    val handler = newBroadcastHandler(cache, broadcastEnabled = false)
    val remote = newRemoteContext()

    handler.handleGetReducerFileGroup(remote.context, shuffleId, SerdeVersion.V1)
    handler.handleGetReducerFileGroup(remote.context, shuffleId, SerdeVersion.V1)

    verify(cache.lifecycleManager, never()).cachedBroadcastGetReducerFileGroupResponse(anyInt())
    verify(cache.lifecycleManager, never()).broadcastGetReducerFileGroupResponse(
      anyInt(),
      any(classOf[GetReducerFileGroupResponse]))
    serializedMessagesOf(remote, 2).foreach(assertWholeResponse)
  }

  /** Asserts that a serialized message carries this shuffle's file group, not a broadcast. */
  private def assertWholeResponse(message: Any): Unit = {
    assert(message.isInstanceOf[TransportMessage], s"expected a transport message, got $message")
    val response = ControlMessages
      .fromTransportMessage(message.asInstanceOf[TransportMessage])
      .asInstanceOf[GetReducerFileGroupResponse]
    assert(response.status == StatusCode.SUCCESS)
    assert(response.attempts.sameElements(Array(-1, -1)))
    assert(response.broadcast.isEmpty)
  }

  /**
   * Stands in for SparkUtils' broadcast cache: creating a broadcast stores a new handle and
   * returns it, a lookup returns whatever is stored, and invalidate() drops it.
   */
  private class BroadcastCache(canCreate: Boolean = true) {
    private var handle: Array[Byte] = _
    private var created = 0

    val lifecycleManager: LifecycleManager = {
      val manager = mock(classOf[LifecycleManager])
      when(manager.broadcastGetReducerFileGroupResponse(
        anyInt(),
        any(classOf[GetReducerFileGroupResponse]))).thenAnswer(
        new Answer[Option[Array[Byte]]] {
          override def answer(invocation: InvocationOnMock): Option[Array[Byte]] = {
            if (!canCreate) {
              None
            } else {
              created += 1
              handle = s"broadcast-handle-$created".getBytes()
              Some(handle)
            }
          }
        })
      when(manager.cachedBroadcastGetReducerFileGroupResponse(anyInt())).thenAnswer(
        new Answer[Option[Array[Byte]]] {
          override def answer(invocation: InvocationOnMock): Option[Array[Byte]] = Option(handle)
        })
      manager
    }

    def invalidate(): Unit = handle = null

    def currentHandle: Array[Byte] = handle
  }

  private def newBroadcastHandler(
      cache: BroadcastCache,
      broadcastEnabled: Boolean = true): ReducePartitionCommitHandler = {
    val conf = new CelebornConf()
      .set(CelebornConf.CLIENT_SHUFFLE_GET_REDUCER_FILE_GROUP_BROADCAST_ENABLED, broadcastEnabled)
      .set(CelebornConf.CLIENT_SHUFFLE_GET_REDUCER_FILE_GROUP_BROADCAST_MINI_SIZE, 0L)
      .set(CelebornConf.CLIENT_RPC_CACHE_EXPIRE_TIME, 0L)
    val handler = new ReducePartitionCommitHandler(
      "test-app",
      conf,
      new ShuffleAllocatedWorkers(),
      new CommittedPartitionInfo(),
      new WorkerStatusTracker(conf, null),
      mock(classOf[ThreadPoolExecutor]),
      mock(classOf[ScheduledExecutorService]),
      cache.lifecycleManager)
    handler.registerShuffle(shuffleId, 2, isSegmentGranularityVisible = false, 2)
    handler.setStageEnd(shuffleId)
    handler
  }

  /** A remote rpc context with the serialized reply wired back to its callback. */
  private class RemoteContext {
    val serialized: ByteBuffer = ByteBuffer.wrap("serialized-reply".getBytes())
    val callback: RpcResponseCallback = mock(classOf[RpcResponseCallback])
    val nettyEnv: NettyRpcEnv = {
      val env = mock(classOf[NettyRpcEnv])
      when(env.serialize(any())).thenReturn(serialized)
      env
    }
    val context: RemoteNettyRpcCallContext = {
      val ctx = mock(classOf[RemoteNettyRpcCallContext])
      when(ctx.nettyEnv).thenReturn(nettyEnv)
      when(ctx.callback).thenReturn(callback)
      ctx
    }
  }

  private def newRemoteContext(): RemoteContext = new RemoteContext

  /** The messages handed to the rpc env for serialization, once each reply was sent back. */
  private def serializedMessagesOf(remote: RemoteContext, count: Int): Seq[Any] = {
    verify(remote.callback, times(count)).onSuccess(remote.serialized)
    val messages = ArgumentCaptor.forClass(classOf[Any])
    verify(remote.nettyEnv, times(count)).serialize(messages.capture())
    messages.getAllValues.asScala.toList
  }

  test("commit files failure is counted once per request, not once per retry") {
    assert(commitFilesFailureCount(Seq(failedAsk, successAsk)) == 0)
    assert(commitFilesFailureCount(Seq(failedAsk, failedAsk, failedAsk)) == 1)
  }

  private def failedAsk: () => Future[CommitFilesResponse] =
    () => Future.failed(new RuntimeException("mock commit files failure"))

  private def successAsk: () => Future[CommitFilesResponse] =
    () => Future.successful(commitFilesResponse(StatusCode.SUCCESS))

  private def commitFilesResponse(status: StatusCode): CommitFilesResponse =
    CommitFilesResponse(
      status,
      List.empty[String].asJava,
      List.empty[String].asJava,
      List.empty[String].asJava,
      List.empty[String].asJava)

  private def commitFilesFailureCount(asks: Seq[() => Future[CommitFilesResponse]]): Int = {
    val conf = new CelebornConf()
      .set(CelebornConf.CLIENT_COMMIT_FILE_REQUEST_MAX_RETRY, 3)
      .set(CelebornConf.CLIENT_COMMIT_FILE_REQUEST_RETRY_WAIT, 10L)
    val rpcPool = ThreadUtils.newDaemonCachedThreadPool("test-commit-rpc")
    val retryScheduler = ThreadUtils.newDaemonSingleThreadScheduledExecutor("test-commit-retry")
    try {
      val lifecycleManager = mock(classOf[LifecycleManager])
      val handler = new ReducePartitionCommitHandler(
        "test-app",
        conf,
        new ShuffleAllocatedWorkers(),
        new CommittedPartitionInfo(),
        new WorkerStatusTracker(conf, null),
        rpcPool,
        retryScheduler,
        lifecycleManager)

      val endpoint = mock(classOf[RpcEndpointRef])
      val asked =
        new java.util.concurrent.ConcurrentLinkedQueue[() => Future[CommitFilesResponse]]()
      asks.foreach(asked.add)
      when(endpoint.ask[CommitFilesResponse](any(), any())(any())).thenAnswer(
        new Answer[Future[CommitFilesResponse]] {
          override def answer(invocation: InvocationOnMock): Future[CommitFilesResponse] =
            asked.poll().apply()
        })
      val workerInfo = worker("commit-target")
      workerInfo.endpoint = endpoint

      val committedInfo = ShuffleCommittedInfo(
        JavaUtils.newConcurrentHashMap(),
        JavaUtils.newConcurrentHashMap(),
        JavaUtils.newConcurrentHashMap(),
        JavaUtils.newConcurrentHashMap(),
        JavaUtils.newConcurrentHashMap(),
        JavaUtils.newConcurrentHashMap(),
        JavaUtils.newConcurrentHashMap(),
        new LongAdder,
        new java.util.HashSet(),
        new java.util.HashSet(),
        new AtomicInteger(),
        JavaUtils.newConcurrentHashMap())
      val params = ArrayBuffer(CommitFilesParam(
        workerInfo,
        List("0-0").asJava,
        List.empty[String].asJava))

      handler.doParallelCommitFiles(
        shuffleId,
        committedInfo,
        params,
        JavaUtils.newConcurrentHashMap())

      assert(asked.isEmpty, "every scripted ask should have been consumed")
      mockitoCount(lifecycleManager)
    } finally {
      rpcPool.shutdownNow()
      retryScheduler.shutdownNow()
    }
  }

  private def mockitoCount(lifecycleManager: LifecycleManager): Int = {
    val captor = ArgumentCaptor.forClass(classOf[String])
    verify(lifecycleManager, org.mockito.Mockito.atLeast(0))
      .incClientCounter(captor.capture(), any[Long]())
    captor.getAllValues.asScala.count(_ == CelebornClientSource.COMMIT_FILES_FAILURE_COUNT)
  }

  private def newHandler(
      excludedWorker: WorkerInfo,
      detectionEnabled: Boolean = true,
      replicationEnabled: Boolean = false,
      status: StatusCode = StatusCode.WORKER_UNKNOWN): ReducePartitionCommitHandler = {
    val conf = new CelebornConf()
      .set(CelebornConf.CLIENT_SHUFFLE_DATA_LOST_ON_UNKNOWN_WORKER_ENABLED, detectionEnabled)
      .set(CelebornConf.CLIENT_PUSH_REPLICATE_ENABLED, replicationEnabled)
    val allocatedWorker = worker("allocated")
    val workers = JavaUtils.newConcurrentHashMap[String, ShufflePartitionLocationInfo]()
    workers.put(allocatedWorker.toUniqueId, new ShufflePartitionLocationInfo(allocatedWorker))
    val allocatedWorkers = new ShuffleAllocatedWorkers()
    allocatedWorkers.put(shuffleId, workers)
    val statusTracker = new WorkerStatusTracker(conf, null)
    statusTracker.excludedWorkers.put(excludedWorker, (status, System.currentTimeMillis()))

    new ReducePartitionCommitHandler(
      "test-app",
      conf,
      allocatedWorkers,
      new CommittedPartitionInfo(),
      statusTracker,
      mock(classOf[ThreadPoolExecutor]),
      mock(classOf[ScheduledExecutorService]),
      mock(classOf[LifecycleManager]))
  }

  private def worker(host: String): WorkerInfo =
    new WorkerInfo(host, 1001, 1002, 1003, 1004)
}
