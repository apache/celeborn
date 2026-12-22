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

import java.lang.management.ManagementFactory
import java.util
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue, CountDownLatch, TimeUnit}

import scala.collection.JavaConverters._

import org.mockito.ArgumentMatchers.{any, anyBoolean, anyInt}
import org.mockito.Mockito.{doAnswer, mock, verify, when}
import org.mockito.invocation.InvocationOnMock
import org.mockito.stubbing.Answer
import org.scalatest.concurrent.Eventually.{eventually, interval, timeout}
import org.scalatest.time.{Millis, Seconds, Span}

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.meta.{ShufflePartitionLocationInfo, WorkerInfo}
import org.apache.celeborn.common.protocol.PartitionLocation
import org.apache.celeborn.common.protocol.message.ControlMessages.WorkerResource
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.util.JavaUtils

class ChangePartitionManagerSuite extends CelebornFunSuite {
  test("batch handle change partition does not allocate duplicate epoch from stale request set") {
    val conf = new CelebornConf()
      .set(CelebornConf.CLIENT_BATCH_HANDLE_CHANGE_PARTITION_ENABLED, true)
      // Run the first batch on the test thread. Only one worker can pick up the next batch.
      .set(CelebornConf.CLIENT_BATCH_HANDLE_CHANGE_PARTITION_THREADS, 1)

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

    when(lifecycleManager.reserveSlotsWithRetry(
      anyInt(),
      any[util.HashSet[WorkerInfo]](),
      any[WorkerResource](),
      anyBoolean(),
      anyBoolean())).thenReturn(true)

    val manager = new ChangePartitionManager(conf, lifecycleManager)
    val context1 = mock(classOf[RequestLocationCallContext])
    val epoch1Replied = new CountDownLatch(1)
    doAnswer(new Answer[Unit] {
      override def answer(invocation: InvocationOnMock): Unit = {
        epoch1Replied.countDown()
      }
    }).when(context1).reply(
      anyInt(),
      any[StatusCode](),
      any[Option[PartitionLocation]](),
      anyBoolean())

    val firstBatchThread = Thread.currentThread()
    val requests = new ConcurrentHashMap[Integer, util.Set[ChangePartitionRequest]]() {
      override def remove(key: AnyRef): util.Set[ChangePartitionRequest] = {
        if (Thread.currentThread() ne firstBatchThread) {
          return super.remove(key)
        }

        // replySuccess holds the partition lock here. Start the next batch while the
        // epoch 0 request is still visible and wait for it to reach that same lock.
        manager.start()
        val threads = ManagementFactory.getThreadMXBean
        eventually(timeout(Span(10, Seconds)), interval(Span(10, Millis))) {
          val waitingForLock = threads.getThreadInfo(threads.getAllThreadIds).exists { info =>
            info != null && info.getThreadName.contains("change-partition-executor") &&
            info.getThreadState == Thread.State.BLOCKED &&
            info.getLockOwnerId == firstBatchThread.getId
          }
          assert(waitingForLock, "The next batch did not block on the partition lock")
        }

        // Replace the request before releasing the lock. A batch that read the old set
        // before acquiring the lock would allocate epoch 1 twice.
        val completed = super.remove(key)
        manager.handleRequestPartitionLocation(
          context1,
          1,
          0,
          1,
          latestLocations.get(1).get(0),
          Some(StatusCode.HARD_SPLIT),
          isSegmentGranularityVisible = false)
        completed
      }
    }

    manager.changePartitionRequests.put(1, requests)
    val context0 = requestRevive(manager, epoch = 0, cause = Some(StatusCode.HARD_SPLIT))
    val firstBatch = requests.get(0).asScala.toArray
    try {
      manager.handleRequestPartitions(1, firstBatch, isSegmentGranularityVisible = false)
      assert(epoch1Replied.await(10, TimeUnit.SECONDS))
      assert(allocatedEpochs.asScala.toList === List(1, 2))
      assertReplacementReply(context0, nextEpoch = 1)
      assertReplacementReply(context1, nextEpoch = 2)
    } finally {
      manager.stop()
    }
  }

  private def requestRevive(
      manager: ChangePartitionManager,
      epoch: Int,
      cause: Option[StatusCode]): RequestLocationCallContext = {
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

  private def worker(host: String): WorkerInfo = {
    new WorkerInfo(host, 1001, 1002, 1003, 1004)
  }

  private def snapshot(worker: WorkerInfo): util.Map[String, ShufflePartitionLocationInfo] = {
    val workers = new util.HashMap[String, ShufflePartitionLocationInfo]()
    workers.put(worker.toUniqueId, new ShufflePartitionLocationInfo(worker))
    workers
  }
}
