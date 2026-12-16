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

import java.util
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.JavaConverters._

import org.mockito.ArgumentMatchers.{any, anyBoolean, anyInt, anyLong, anyString}
import org.mockito.Mockito.{doAnswer, mock, never, verify, when}
import org.mockito.invocation.InvocationOnMock
import org.mockito.stubbing.Answer

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.meta.{ShufflePartitionLocationInfo, WorkerInfo}
import org.apache.celeborn.common.protocol.PartitionLocation
import org.apache.celeborn.common.protocol.message.ControlMessages.WorkerResource
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.util.JavaUtils

class ChangePartitionManagerSuite extends CelebornFunSuite {
  test("collectCandidateWorkers combines snapshot and endpoint-ready workers") {
    val conf = dynamicResourceConf()
    val lifecycleManager = mock(classOf[LifecycleManager])
    val statusTracker = new WorkerStatusTracker(conf, lifecycleManager)
    when(lifecycleManager.workerStatusTracker).thenReturn(statusTracker)

    val snapshotWorker = worker("snapshot")
    val duplicateSnapshotWorker = worker("snapshot")
    val dynamicWorker = worker("dynamic")
    when(lifecycleManager.workerSnapshots(1)).thenReturn(snapshot(snapshotWorker))
    statusTracker.addEndpointReadyWorkers(Set(duplicateSnapshotWorker, dynamicWorker))

    val manager = new ChangePartitionManager(conf, lifecycleManager)
    val candidates = manager.collectCandidateWorkers(1)

    verify(lifecycleManager).refreshEndpointReadyWorkersFromMaster(1)
    assert(candidates.asScala.toSet === Set(snapshotWorker, dynamicWorker))
    assert(candidates.asScala.find(_ == snapshotWorker).get eq snapshotWorker)
  }

  test("collectCandidateWorkers filters workers excluded during refresh") {
    val conf = dynamicResourceConf()
    val lifecycleManager = mock(classOf[LifecycleManager])
    val statusTracker = new WorkerStatusTracker(conf, lifecycleManager)
    when(lifecycleManager.workerStatusTracker).thenReturn(statusTracker)

    val failedWorker = worker("failed")
    when(lifecycleManager.workerSnapshots(1)).thenReturn(snapshot(failedWorker))
    statusTracker.addEndpointReadyWorkers(Set(failedWorker))
    doAnswer(new Answer[AnyRef] {
      override def answer(invocation: InvocationOnMock): AnyRef = {
        statusTracker.excludedWorkers.put(
          failedWorker,
          (StatusCode.WORKER_UNRESPONSIVE, System.currentTimeMillis()))
        null
      }
    }).when(lifecycleManager).refreshEndpointReadyWorkersFromMaster(1)

    val manager = new ChangePartitionManager(conf, lifecycleManager)

    assert(manager.collectCandidateWorkers(1).isEmpty)
  }

  test("revive count ignores duplicate requests served by an existing newer location") {
    val (lifecycleManager, manager) = reviveFixture(reserveResult = true)
    val latest = new util.concurrent.ConcurrentHashMap[Int, PartitionLocation]()
    latest.put(0, new PartitionLocation(0, 1, "host", 1, 2, 3, 4, PartitionLocation.Mode.PRIMARY))
    lifecycleManager.latestPartitionLocation.put(1, latest)

    (0 until 40).foreach(_ => requestRevive(manager, epoch = 0))

    verify(lifecycleManager, never()).reserveSlotsWithRetry(
      anyInt(),
      any[util.HashSet[WorkerInfo]](),
      any[WorkerResource](),
      anyBoolean(),
      anyBoolean())
    verify(lifecycleManager, never()).incClientCounter(anyString(), anyLong())
  }

  test("revive count is not incremented when slot reservation fails") {
    val (lifecycleManager, manager) = reviveFixture(reserveResult = false)

    val context = requestRevive(manager, epoch = 0)

    verify(lifecycleManager, never()).incClientCounter(anyString(), anyLong())
    verify(context).reply(
      org.mockito.ArgumentMatchers.eq(0),
      org.mockito.ArgumentMatchers.eq(StatusCode.RESERVE_SLOTS_FAILED),
      org.mockito.ArgumentMatchers.eq(None),
      anyBoolean())
  }

  test("revive count is incremented after successful slot reservation") {
    val (lifecycleManager, manager) = reviveFixture(reserveResult = true)

    val context = requestRevive(manager, epoch = 0)

    assertReplacementReply(context, nextEpoch = 1)
    verify(lifecycleManager).incClientCounter(CelebornClientSource.REVIVE_COUNT, 1L)
  }

  test("revive count includes successful soft splits with no cause") {
    val (lifecycleManager, manager) = reviveFixture(reserveResult = true)

    val context = requestRevive(manager, epoch = 0, cause = None)

    assertReplacementReply(context, nextEpoch = 1)
    verify(lifecycleManager).incClientCounter(CelebornClientSource.REVIVE_COUNT, 1L)
  }

  test("revive count excludes initial allocations") {
    val (lifecycleManager, manager) = reviveFixture(reserveResult = true)

    manager.handleRequestPartitionLocation(
      mock(classOf[RequestLocationCallContext]),
      1,
      0,
      -1,
      null,
      None,
      isSegmentGranularityVisible = false)

    verify(lifecycleManager).reserveSlotsWithRetry(
      anyInt(),
      any[util.HashSet[WorkerInfo]](),
      any[WorkerResource](),
      anyBoolean(),
      anyBoolean())
    verify(lifecycleManager, never()).incClientCounter(anyString(), anyLong())
  }

  test("batch handle change partition does not allocate duplicate epoch from stale request set") {
    val conf = new CelebornConf()
      .set(CelebornConf.CLIENT_BATCH_HANDLE_CHANGE_PARTITION_ENABLED, true)
      .set(CelebornConf.CLIENT_BATCH_HANDLE_CHANGE_PARTITION_INTERVAL, 20L)
      .set(CelebornConf.CLIENT_BATCH_HANDLE_CHANGE_PARTITION_THREADS, 4)

    val lifecycleManager = mock(classOf[LifecycleManager])
    val statusTracker = new WorkerStatusTracker(conf, lifecycleManager)
    val latestLocations =
      JavaUtils.newConcurrentHashMap[Int, ConcurrentHashMap[Int, PartitionLocation]]()
    val w1 = worker("w1")
    when(lifecycleManager.workerStatusTracker).thenReturn(statusTracker)
    when(lifecycleManager.latestPartitionLocation).thenReturn(latestLocations)
    when(lifecycleManager.commitManager).thenReturn(mock(classOf[CommitManager]))
    when(lifecycleManager.workerSnapshots(1)).thenReturn(snapshot(w1))

    doAnswer(new Answer[Unit] {
      override def answer(invocation: InvocationOnMock): Unit = {
        val shuffleId = invocation.getArgument[Int](0)
        val locations = invocation.getArgument[util.List[PartitionLocation]](1)
        val map = latestLocations.computeIfAbsent(
          shuffleId,
          new util.function.Function[Int, ConcurrentHashMap[Int, PartitionLocation]] {
            override def apply(k: Int): ConcurrentHashMap[Int, PartitionLocation] =
              JavaUtils.newConcurrentHashMap[Int, PartitionLocation]()
          })
        locations.asScala.foreach(loc => map.put(loc.getId, loc))
      }
    }).when(lifecycleManager).updateLatestPartitionLocations(
      anyInt(),
      any[util.List[PartitionLocation]]())

    val allocatedEpochs = new ConcurrentLinkedQueue[Int]()
    doAnswer(new Answer[Unit] {
      override def answer(invocation: InvocationOnMock): Unit = {
        val partitionId = invocation.getArgument[Int](0)
        val oldEpoch = invocation.getArgument[Int](1)
        val slots = invocation.getArgument[WorkerResource](3)
        val nextEpoch = oldEpoch + 1
        allocatedEpochs.add(nextEpoch)
        val replacement = new PartitionLocation(
          partitionId,
          nextEpoch,
          w1.host,
          w1.rpcPort,
          w1.pushPort,
          w1.fetchPort,
          w1.replicatePort,
          PartitionLocation.Mode.PRIMARY)
        slots.put(
          w1,
          (util.Collections.singletonList(replacement), new util.ArrayList[PartitionLocation]()))
      }
    }).when(lifecycleManager).allocateFromCandidates(
      anyInt(),
      anyInt(),
      any[List[WorkerInfo]](),
      any[WorkerResource](),
      anyBoolean())

    val epoch0InReserve = new CountDownLatch(1)
    val allowEpoch0Finish = new CountDownLatch(1)
    val reserveCount = new AtomicInteger(0)
    when(lifecycleManager.reserveSlotsWithRetry(
      anyInt(),
      any[util.HashSet[WorkerInfo]](),
      any[WorkerResource](),
      anyBoolean(),
      anyBoolean())).thenAnswer(new Answer[Boolean] {
      override def answer(invocation: InvocationOnMock): Boolean = {
        if (reserveCount.incrementAndGet() == 1) {
          epoch0InReserve.countDown()
          allowEpoch0Finish.await(10, TimeUnit.SECONDS)
        }
        true
      }
    })

    val staleIterCaptured = new CountDownLatch(1)
    val allowStaleIterProceed = new CountDownLatch(1)
    val iterCallCount = new AtomicInteger(0)
    val customRequests = new ConcurrentHashMap[Integer, util.Set[ChangePartitionRequest]]() {
      override def keys(): util.Enumeration[Integer] = {
        val delegate = super.keys()
        val callIdx = iterCallCount.incrementAndGet()
        if (callIdx == 2) {
          new util.Enumeration[Integer] {
            override def hasMoreElements: Boolean = delegate.hasMoreElements
            override def nextElement(): Integer = {
              val elem = delegate.nextElement()
              // Pause Thread 2 right after reading the key outside the lock.
              staleIterCaptured.countDown()
              allowStaleIterProceed.await(10, TimeUnit.SECONDS)
              elem
            }
          }
        } else if (callIdx >= 3 && allowStaleIterProceed.getCount > 0) {
          util.Collections.emptyEnumeration[Integer]()
        } else {
          delegate
        }
      }

      override def entrySet()
          : util.Set[util.Map.Entry[Integer, util.Set[ChangePartitionRequest]]] = {
        val delegateSet = super.entrySet()
        new util.AbstractSet[util.Map.Entry[Integer, util.Set[ChangePartitionRequest]]] {
          override def size(): Int = delegateSet.size()
          override def iterator()
              : util.Iterator[util.Map.Entry[Integer, util.Set[ChangePartitionRequest]]] = {
            val delegate = delegateSet.iterator()
            val callIdx = iterCallCount.incrementAndGet()
            if (callIdx == 2) {
              new util.Iterator[util.Map.Entry[Integer, util.Set[ChangePartitionRequest]]] {
                override def hasNext: Boolean = delegate.hasNext
                override def next(): util.Map.Entry[Integer, util.Set[ChangePartitionRequest]] = {
                  val entry = delegate.next()
                  staleIterCaptured.countDown()
                  allowStaleIterProceed.await(10, TimeUnit.SECONDS)
                  entry
                }
              }
            } else if (callIdx >= 3 && allowStaleIterProceed.getCount > 0) {
              util.Collections.emptyIterator()
            } else {
              delegate
            }
          }
        }
      }
    }

    val manager = new ChangePartitionManager(conf, lifecycleManager)
    manager.changePartitionRequests.put(1, customRequests)

    val epoch0Replied = new CountDownLatch(1)
    val context0 = mock(classOf[RequestLocationCallContext])
    doAnswer(new Answer[Unit] {
      override def answer(invocation: InvocationOnMock): Unit = {
        epoch0Replied.countDown()
      }
    }).when(context0).reply(
      anyInt(),
      any[StatusCode](),
      any[Option[PartitionLocation]](),
      anyBoolean())

    manager.handleRequestPartitionLocation(
      context0,
      1,
      0,
      0,
      new PartitionLocation(
        0,
        0,
        w1.host,
        w1.rpcPort,
        w1.pushPort,
        w1.fetchPort,
        w1.replicatePort,
        PartitionLocation.Mode.PRIMARY),
      Some(StatusCode.HARD_SPLIT),
      isSegmentGranularityVisible = false)

    manager.start()
    try {
      // Wait until Thread 1 is reserving epoch 0 -> 1 and Thread 2 has captured outside the lock.
      assert(epoch0InReserve.await(10, TimeUnit.SECONDS))
      assert(staleIterCaptured.await(10, TimeUnit.SECONDS))

      // Let Thread 1 finish epoch 0 -> 1 and clear partition 0 from requests and inBatchPartitions.
      allowEpoch0Finish.countDown()
      assert(epoch0Replied.await(10, TimeUnit.SECONDS))

      // Enqueue a new request with epoch 1 before releasing Thread 2 to enter the lock.
      val epoch1Replied = new CountDownLatch(1)
      val context1 = mock(classOf[RequestLocationCallContext])
      doAnswer(new Answer[Unit] {
        override def answer(invocation: InvocationOnMock): Unit = {
          epoch1Replied.countDown()
        }
      }).when(context1).reply(
        anyInt(),
        any[StatusCode](),
        any[Option[PartitionLocation]](),
        anyBoolean())

      manager.handleRequestPartitionLocation(
        context1,
        1,
        0,
        1,
        new PartitionLocation(
          0,
          1,
          w1.host,
          w1.rpcPort,
          w1.pushPort,
          w1.fetchPort,
          w1.replicatePort,
          PartitionLocation.Mode.PRIMARY),
        Some(StatusCode.HARD_SPLIT),
        isSegmentGranularityVisible = false)

      // Release Thread 2; it must read the latest epoch=1 request and allocate epoch 2, not 1.
      allowStaleIterProceed.countDown()
      assert(epoch1Replied.await(10, TimeUnit.SECONDS))

      assert(allocatedEpochs.asScala.toList === List(1, 2))
      assertReplacementReply(context0, nextEpoch = 1)
      assertReplacementReply(context1, nextEpoch = 2)
    } finally {
      allowEpoch0Finish.countDown()
      allowStaleIterProceed.countDown()
      manager.stop()
    }
  }

  private def reviveFixture(reserveResult: Boolean): (LifecycleManager, ChangePartitionManager) = {
    val conf = new CelebornConf()
      .set(CelebornConf.CLIENT_BATCH_HANDLE_CHANGE_PARTITION_ENABLED, false)
    val lifecycleManager = mock(classOf[LifecycleManager])
    val statusTracker = new WorkerStatusTracker(conf, lifecycleManager)
    when(lifecycleManager.workerStatusTracker).thenReturn(statusTracker)
    when(lifecycleManager.latestPartitionLocation).thenReturn(
      JavaUtils.newConcurrentHashMap[
        Int,
        util.concurrent.ConcurrentHashMap[Int, PartitionLocation]]())
    when(lifecycleManager.commitManager).thenReturn(mock(classOf[CommitManager]))
    when(lifecycleManager.workerSnapshots(1)).thenReturn(snapshot(worker("w1")))
    // allocateFromCandidates is a no-op on the mock, so the stub places the replacement location
    // (next epoch) into the slots, as a successful reservation would.
    when(lifecycleManager.reserveSlotsWithRetry(
      anyInt(),
      any[util.HashSet[WorkerInfo]](),
      any[WorkerResource](),
      anyBoolean(),
      anyBoolean())).thenAnswer(new Answer[Boolean] {
      override def answer(invocation: InvocationOnMock): Boolean = {
        if (reserveResult) {
          val slots = invocation.getArgument[WorkerResource](2)
          val replacement = new PartitionLocation(
            0,
            1,
            "host",
            1,
            2,
            3,
            4,
            PartitionLocation.Mode.PRIMARY)
          slots.put(
            worker("w1"),
            (util.Collections.singletonList(replacement), new util.ArrayList[PartitionLocation]()))
        }
        reserveResult
      }
    })
    (lifecycleManager, new ChangePartitionManager(conf, lifecycleManager))
  }

  private def requestRevive(
      manager: ChangePartitionManager,
      epoch: Int,
      cause: Option[StatusCode] = Some(StatusCode.PUSH_DATA_WRITE_FAIL_PRIMARY))
      : RequestLocationCallContext = {
    val context = mock(classOf[RequestLocationCallContext])
    manager.handleRequestPartitionLocation(
      context,
      1,
      0,
      epoch,
      new PartitionLocation(0, epoch, "host", 1, 2, 3, 4, PartitionLocation.Mode.PRIMARY),
      cause,
      isSegmentGranularityVisible = false)
    context
  }

  private def assertReplacementReply(context: RequestLocationCallContext, nextEpoch: Int): Unit = {
    val location = org.mockito.ArgumentCaptor.forClass(classOf[Option[PartitionLocation]])
    verify(context).reply(
      org.mockito.ArgumentMatchers.eq(0),
      org.mockito.ArgumentMatchers.eq(StatusCode.SUCCESS),
      location.capture(),
      anyBoolean())
    assert(location.getValue.exists(_.getEpoch == nextEpoch))
  }

  private def dynamicResourceConf(): CelebornConf = {
    new CelebornConf().set(CelebornConf.CLIENT_SHUFFLE_DYNAMIC_RESOURCE_ENABLED, true)
  }

  private def worker(host: String): WorkerInfo = {
    new WorkerInfo(host, 1001, 1002, 1003, 1004)
  }

  private def snapshot(worker: WorkerInfo): util.Map[String, ShufflePartitionLocationInfo] = {
    val workers = new util.HashMap[String, ShufflePartitionLocationInfo]()
    workers.put(worker.toUniqueId, new ShufflePartitionLocationInfo(worker))
    workers
  }
}
