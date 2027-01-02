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

import java.util.concurrent.{ConcurrentHashMap, CopyOnWriteArrayList, TimeoutException, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import java.util.function.Consumer

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.FiniteDuration
import scala.reflect.ClassTag

import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers.{any, anyInt}
import org.mockito.Mockito._
import org.mockito.invocation.InvocationOnMock
import org.mockito.stubbing.Answer

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.client.LifecycleManager.ShuffleAllocatedWorkers
import org.apache.celeborn.client.commit.CommitHandler
import org.apache.celeborn.common.{CelebornConf, CommitMetadata}
import org.apache.celeborn.common.exception.CelebornException
import org.apache.celeborn.common.meta.{ShufflePartitionLocationInfo, WorkerInfo}
import org.apache.celeborn.common.protocol._
import org.apache.celeborn.common.protocol.message.ControlMessages.ReadReducerPartitionEnd
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.rpc.{RpcAddress, RpcCallContext, RpcEndpointRef, RpcTimeout}
import org.apache.celeborn.common.util.JavaUtils

class LifecycleManagerInvalidateDataLostShufflesSuite extends CelebornFunSuite {

  private val appId = "app-1"

  /** A worker answering PbCheckLostShuffles with whatever `answer` returns. */
  private class TestWorker(
      val host: String,
      answer: PbCheckLostShuffles => Future[PbCheckLostShufflesResponse]) {
    val requests = new CopyOnWriteArrayList[PbCheckLostShuffles]()
    val info = new WorkerInfo(host, 9091, 9092, 9093, 9094)
    info.endpoint = new RpcEndpointRef(new CelebornConf()) {
      override def address: RpcAddress = RpcAddress(host, 9091)
      override def name: String = host
      override def send(message: Any): Unit = {}
      override def ask[T: ClassTag](message: Any, timeout: RpcTimeout): Future[T] = {
        val request = message.asInstanceOf[PbCheckLostShuffles]
        requests.add(request)
        answer(request).asInstanceOf[Future[T]]
      }
    }
    def askedShuffleIds: Seq[Seq[Int]] =
      requests.asScala.map(_.getShuffleIdsList.asScala.map(_.intValue()).sorted.toSeq).toSeq
  }

  private def lost(shuffleIds: Int*): PbCheckLostShuffles => Future[PbCheckLostShufflesResponse] =
    request => {
      val asked = request.getShuffleIdsList.asScala.map(_.intValue()).toSet
      Future.successful(PbCheckLostShufflesResponse.newBuilder()
        .setStatus(StatusCode.SUCCESS.getValue)
        .addAllLostShuffleIds(
          shuffleIds.filter(asked.contains).map(id => Integer.valueOf(id)).asJava)
        .build())
    }

  private class Fixture(
      enabled: Boolean = true,
      replicate: Boolean = false,
      timeoutMs: Long = 5000L) {
    // Exercise real RPC dispatch and lifecycle decisions without starting a master or RPC threads.
    val manager: LifecycleManager = mock(classOf[LifecycleManager], CALLS_REAL_METHODS)
    val commit: CommitManager = mock(classOf[CommitManager])
    val handler: CommitHandler = mock(classOf[CommitHandler])
    val stageEnded: java.util.Set[Int] = ConcurrentHashMap.newKeySet[Int]()
    val dataLost: java.util.Set[Int] = ConcurrentHashMap.newKeySet[Int]()
    val allocatedWorkers = new ShuffleAllocatedWorkers
    val registered: java.util.Set[Int] = ConcurrentHashMap.newKeySet[Int]()
    // app shuffle ids whose map outputs were unregistered, in order
    val invalidated = new CopyOnWriteArrayList[Int]()
    val callbackFailures: java.util.Set[Int] = ConcurrentHashMap.newKeySet[Int]()

    setField("conf", new CelebornConf())
    setField("appUniqueId", appId)
    setField(
      "shuffleIdMapping",
      JavaUtils.newConcurrentHashMap[Int, mutable.LinkedHashMap[String, (Int, Boolean)]]())
    setField("failedIntegrityShuffles", JavaUtils.newConcurrentHashMap[Int, String]())
    setField("shuffleIdGenerator", new AtomicInteger())
    setField("appShuffleDeterminateMap", JavaUtils.newConcurrentHashMap[Int, Boolean]())
    setField("celebornShuffleIdToAppShuffleIdMap", JavaUtils.newConcurrentHashMap[Int, Integer]())
    setField("unregisterShuffleCallback", None)
    setField("clientSource", None)
    setField("shuffleCommitListener", None)
    setField("unregisterShuffleTime", JavaUtils.newConcurrentHashMap[Int, Long]())
    setField("validateCelebornShuffleIdForClean", None)
    setField("reportTaskShuffleFetchFailurePreCheck", None)
    setField("appShuffleTrackerCallback", None)
    setField("celebornSkewShuffleCheckCallback", None)
    setField("commitManager", commit)
    setField("shufflePartitionType", JavaUtils.newConcurrentHashMap[Int, PartitionType]())
    setField("registeredShuffle", registered)
    setField("shuffleAllocatedWorkers", allocatedWorkers)
    // as LifecycleManager derives it from the two configs
    setField("invalidateDataLostShufflesEnabled", Boolean.box(enabled && !replicate))
    setField(
      "checkLostShufflesAskTimeout",
      new RpcTimeout(
        FiniteDuration(timeoutMs, TimeUnit.MILLISECONDS),
        CelebornConf.CLIENT_RPC_CHECK_LOST_SHUFFLES_ASK_TIMEOUT.key))
    setField("pushReplicateEnabled", Boolean.box(replicate))

    when(manager.getPartitionType(anyInt())).thenReturn(PartitionType.REDUCE)
    when(commit.getCommitHandler(anyInt())).thenReturn(handler)
    when(commit.isStageEnd(anyInt())).thenAnswer(new Answer[Boolean] {
      override def answer(invocation: InvocationOnMock): Boolean =
        stageEnded.contains(invocation.getArgument[Int](0))
    })
    when(commit.areAllMapperAttemptsFinished(anyInt())).thenReturn(true)
    when(handler.isStageDataLost(anyInt())).thenAnswer(new Answer[Boolean] {
      override def answer(invocation: InvocationOnMock): Boolean =
        dataLost.contains(invocation.getArgument[Int](0))
    })
    doAnswer(new Answer[Unit] {
      override def answer(invocation: InvocationOnMock): Unit =
        dataLost.add(invocation.getArgument[Int](0))
    }).when(handler).markStageDataLost(anyInt())

    manager.registerShuffleTrackerCallback(new Consumer[Integer] {
      override def accept(id: Integer): Unit = {
        if (callbackFailures.contains(id.intValue())) {
          throw new CelebornException(s"mock failure for $id")
        }
        invalidated.add(id.intValue())
      }
    })

    private def setField(name: String, value: AnyRef): Unit = {
      val field = classOf[LifecycleManager].getDeclaredFields
        .find(f => f.getName == name || f.getName.endsWith("$$" + name)).get
      field.setAccessible(true)
      field.set(manager, value)
    }

    def reply(request: Any): AnyRef = {
      val context = mock(classOf[RpcCallContext])
      manager.receiveAndReply(context)(request)
      val response = ArgumentCaptor.forClass(classOf[Object])
      verify(context).reply(response.capture())
      response.getValue
    }

    /**
     * Registers a shuffle whose celeborn shuffle id equals `appShuffleId` (they are generated in
     * order), allocated on the given workers.
     */
    def shuffle(
        appShuffleId: Int,
        workers: Seq[TestWorker],
        ended: Boolean = true,
        lost: Boolean = false,
        determinate: Boolean = true): Int = {
      manager.registerAppShuffleDeterminate(appShuffleId, determinate)
      val shuffleId = reply(PbGetShuffleId.newBuilder()
        .setAppShuffleId(appShuffleId)
        .setAppShuffleIdentifier(s"$appShuffleId-0-0")
        .setIsShuffleWriter(true)
        .build()).asInstanceOf[PbGetShuffleIdResponse].getShuffleId
      registered.add(shuffleId)
      val locations = JavaUtils.newConcurrentHashMap[String, ShufflePartitionLocationInfo]()
      workers.foreach { worker =>
        locations.put(worker.info.toUniqueId, new ShufflePartitionLocationInfo(worker.info))
      }
      allocatedWorkers.put(shuffleId, locations)
      if (ended) stageEnded.add(shuffleId)
      if (lost) dataLost.add(shuffleId)
      shuffleId
    }

    def fetchFailure(appShuffleId: Int, shuffleId: Int): Boolean = {
      reply(PbReportShuffleFetchFailure.newBuilder()
        .setAppShuffleId(appShuffleId).setShuffleId(shuffleId).build())
        .asInstanceOf[PbReportShuffleFetchFailureResponse].getSuccess
    }

    /** Whether the reader of this shuffle can still get a celeborn shuffle id to read from. */
    def isValid(appShuffleId: Int): Boolean = {
      reply(PbGetShuffleId.newBuilder()
        .setAppShuffleId(appShuffleId)
        .setAppShuffleIdentifier(s"$appShuffleId-9-0")
        .setIsShuffleWriter(false)
        .build()).asInstanceOf[PbGetShuffleIdResponse].getSuccess
    }

    def invalidatedShuffles: Seq[Int] = invalidated.asScala.toSeq
  }

  test("disabled: only the reported shuffle is invalidated") {
    val f = new Fixture(enabled = false)
    val worker = new TestWorker("w1", lost(1))
    val s0 = f.shuffle(0, Seq(worker))
    f.shuffle(1, Seq(worker), lost = true)

    assert(f.fetchFailure(0, s0))
    assert(f.invalidatedShuffles == Seq(0))
    assert(worker.requests.isEmpty)
    assert(f.isValid(1))
  }

  test("shuffles already known as data lost are invalidated with the reported one") {
    val f = new Fixture()
    val s0 = f.shuffle(0, Nil)
    f.shuffle(1, Nil, lost = true)
    f.shuffle(2, Nil, lost = true)
    f.shuffle(3, Nil)

    assert(f.fetchFailure(0, s0))
    // the reported shuffle first, the others before the reader gets its reply
    assert(f.invalidatedShuffles.head == 0)
    assert(f.invalidatedShuffles.sorted == Seq(0, 1, 2))
    assert(!f.isValid(1))
    assert(!f.isValid(2))
    assert(f.isValid(3))
  }

  test("only the first report of a shuffle triggers the batch invalidation") {
    val f = new Fixture()
    val s0 = f.shuffle(0, Nil)
    val s1 = f.shuffle(1, Nil)
    assert(f.fetchFailure(0, s0))
    assert(f.invalidatedShuffles == Seq(0))

    // shuffle 1 gets lost afterwards, a duplicated report of shuffle 0 must not invalidate it
    f.dataLost.add(s1)
    assert(f.fetchFailure(0, s0))
    assert(f.invalidatedShuffles == Seq(0))
    assert(f.isValid(1))

    // reporting shuffle 1 itself does, exactly once
    assert(f.fetchFailure(1, s1))
    assert(f.fetchFailure(1, s1))
    assert(f.invalidatedShuffles == Seq(0, 1))
  }

  test("shuffles still being written, indeterminate or with an integrity failure are skipped") {
    val f = new Fixture()
    val s0 = f.shuffle(0, Nil)
    f.shuffle(1, Nil, ended = false, lost = true)
    f.shuffle(2, Nil, lost = true, determinate = false)
    val s3 = f.shuffle(3, Nil, lost = true)
    f.shuffle(4, Nil, lost = true)

    // partial read integrity failure of shuffle 3
    val commit = f.commit
    when(commit.finishPartition(anyInt(), anyInt(), anyInt(), anyInt(), any[CommitMetadata]))
      .thenReturn((false, "validation failed"))
    f.reply(ReadReducerPartitionEnd(s3, 0, 0, 1, 1, 100L))

    assert(f.fetchFailure(0, s0))
    assert(f.invalidatedShuffles == Seq(0, 4))
    assert(f.isValid(1))
    assert(f.isValid(2))
  }

  test("a shuffle whose map outputs fail to be unregistered stays valid") {
    val f = new Fixture()
    val s0 = f.shuffle(0, Nil)
    val s1 = f.shuffle(1, Nil, lost = true)
    f.shuffle(2, Nil, lost = true)
    f.callbackFailures.add(1)

    assert(f.fetchFailure(0, s0))
    assert(f.invalidatedShuffles == Seq(0, 2))
    assert(f.isValid(1))

    // and is handled as usual once a reader reports it
    f.callbackFailures.clear()
    assert(f.fetchFailure(1, s1))
    assert(f.invalidatedShuffles == Seq(0, 2, 1))
  }

  test("nothing else is invalidated when the reported shuffle fails to be invalidated") {
    val f = new Fixture()
    val worker = new TestWorker("w1", lost(1))
    val s0 = f.shuffle(0, Seq(worker))
    f.shuffle(1, Seq(worker), lost = true)
    f.callbackFailures.add(0)

    // the reader gets false and does not throw FetchFailedException
    assert(!f.fetchFailure(0, s0))
    assert(f.invalidatedShuffles.isEmpty)
    assert(worker.requests.isEmpty)
    assert(f.isValid(1))
  }

  test("workers hosting the reported shuffle are asked for their ended shuffles") {
    val f = new Fixture()
    val w1 = new TestWorker("w1", lost(1, 2))
    val w2 = new TestWorker("w2", lost())
    // does not host the reported shuffle, must not be asked
    val w3 = new TestWorker("w3", lost(5))
    val s0 = f.shuffle(0, Seq(w1, w2))
    f.shuffle(1, Seq(w1))
    f.shuffle(2, Seq(w1, w2))
    f.shuffle(3, Seq(w1), ended = false)
    f.shuffle(4, Seq(w1), lost = true)
    f.shuffle(5, Seq(w3))
    f.shuffle(6, Seq(w2))

    assert(f.fetchFailure(0, s0))
    // ended shuffles on that worker which are not already known as lost, including the reported one
    assert(w1.askedShuffleIds == Seq(Seq(0, 1, 2)))
    assert(w2.askedShuffleIds == Seq(Seq(0, 2, 6)))
    assert(w1.requests.get(0).getApplicationId == appId)
    assert(w3.requests.isEmpty)

    assert(f.dataLost.asScala.toSet == Set(1, 2, 4))
    assert(f.invalidatedShuffles.head == 0)
    assert(f.invalidatedShuffles.sorted == Seq(0, 1, 2, 4))
    Seq(3, 5, 6).foreach(id => assert(f.isValid(id)))
  }

  test("only the reported shuffle is invalidated when replication is enabled") {
    val f = new Fixture(replicate = true)
    val worker = new TestWorker("w1", lost(1))
    val s0 = f.shuffle(0, Seq(worker))
    f.shuffle(1, Seq(worker))
    f.shuffle(2, Seq(worker), lost = true)

    assert(f.fetchFailure(0, s0))
    assert(worker.requests.isEmpty)
    assert(f.invalidatedShuffles == Seq(0))
    assert(f.isValid(1))
    assert(f.isValid(2))
  }

  test("shuffles a worker reports without being asked for are ignored") {
    val f = new Fixture()
    // not asked for shuffle 2, which it does not host
    val worker = new TestWorker(
      "w1",
      _ =>
        Future.successful(PbCheckLostShufflesResponse.newBuilder()
          .setStatus(StatusCode.SUCCESS.getValue)
          .addLostShuffleIds(1)
          .addLostShuffleIds(2)
          .build()))
    val other = new TestWorker("w2", lost())
    val s0 = f.shuffle(0, Seq(worker))
    f.shuffle(1, Seq(worker))
    f.shuffle(2, Seq(other))

    assert(f.fetchFailure(0, s0))
    assert(worker.askedShuffleIds == Seq(Seq(0, 1)))
    assert(f.invalidatedShuffles == Seq(0, 1))
    assert(f.isValid(2))
  }

  test("workers which fail, reject or have no endpoint are skipped") {
    val f = new Fixture()
    // e.g. a worker which does not know the message
    val failing = new TestWorker("w1", _ => Future.failed(new CelebornException("unknown message")))
    val rejecting = new TestWorker(
      "w2",
      _ =>
        Future.successful(PbCheckLostShufflesResponse.newBuilder()
          .setStatus(StatusCode.REQUEST_FAILED.getValue)
          .addLostShuffleIds(1)
          .build()))
    val throwing = new TestWorker("w3", _ => throw new IllegalStateException("closed"))
    val noEndpoint = new TestWorker("w4", lost(1))
    noEndpoint.info.endpoint = null
    val healthy = new TestWorker("w5", lost(2))
    val workers = Seq(failing, rejecting, throwing, noEndpoint, healthy)
    val s0 = f.shuffle(0, workers)
    f.shuffle(1, workers)
    f.shuffle(2, workers)

    assert(f.fetchFailure(0, s0))
    assert(f.dataLost.asScala.toSet == Set(2))
    assert(f.invalidatedShuffles == Seq(0, 2))
    assert(f.isValid(1))
  }

  test("workers which do not answer are skipped after the total timeout") {
    val timeoutMs = 500L
    val f = new Fixture(timeoutMs = timeoutMs)
    // like NettyRpcEnv, an ask without a reply fails by itself after the rpc timeout
    val timer = new java.util.Timer(true)
    val hanging = (1 to 3).map { i =>
      new TestWorker(
        s"hang-$i",
        _ => {
          val promise = Promise[PbCheckLostShufflesResponse]()
          timer.schedule(
            new java.util.TimerTask {
              override def run(): Unit = promise.tryFailure(new TimeoutException("no reply"))
            },
            timeoutMs)
          promise.future
        })
    }
    val healthy = new TestWorker("w1", lost(1))
    val workers = hanging :+ healthy
    val s0 = f.shuffle(0, workers)
    f.shuffle(1, workers)
    f.shuffle(2, workers)

    val start = System.nanoTime()
    assert(f.fetchFailure(0, s0))
    val costMs = (System.nanoTime() - start) / 1000000
    // workers are asked concurrently, the timeouts do not add up
    assert(costMs >= timeoutMs - 50, s"cost $costMs ms")
    assert(costMs < timeoutMs * 2, s"cost $costMs ms")
    hanging.foreach(worker => assert(worker.requests.size() == 1))
    // the answer of the healthy worker is used wherever it sits among the hanging ones
    assert(f.invalidatedShuffles == Seq(0, 1))
    assert(f.isValid(2))
  }
}
