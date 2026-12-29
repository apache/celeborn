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

package org.apache.celeborn.service.deploy.worker.storage

import java.io.IOException
import java.nio.ByteBuffer
import java.util.concurrent.{Callable, CountDownLatch, ExecutionException, Executors, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import scala.concurrent.{Await, Promise}
import scala.concurrent.duration._

import io.netty.buffer.{ByteBuf, CompositeByteBuf, Unpooled}
import io.netty.channel.{ChannelHandlerContext, ChannelInboundHandlerAdapter, DefaultEventLoopGroup}
import io.netty.channel.local.LocalChannel
import org.mockito.ArgumentMatchers.any
import org.mockito.MockitoSugar._
import org.mockito.invocation.InvocationOnMock
import org.scalatest.funsuite.AnyFunSuite

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.exception.AlreadyClosedException
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.meta.{MemoryFileInfo, ReduceFileMeta, WorkerPartitionLocationInfo}
import org.apache.celeborn.common.network.buffer.NettyManagedBuffer
import org.apache.celeborn.common.network.client.RpcResponseCallback
import org.apache.celeborn.common.network.protocol.PushData
import org.apache.celeborn.common.protocol.{PartitionLocation, PartitionSplitMode, PartitionType, PbRegionFinish, StorageInfo}
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.service.deploy.worker.{PushDataHandler, Worker, WorkerSource, WorkingPartition}

class PartitionDataWriterSuite extends AnyFunSuite {
  private class TestTierWriter(
      conf: CelebornConf,
      pending: AtomicInteger,
      notifier: FlushNotifier,
      source: WorkerSource,
      fileInfo: MemoryFileInfo,
      storageManager: StorageManager)
    extends TierWriterBase(
      conf,
      new ReducePartitionMetaHandler(false, fileInfo),
      pending,
      notifier,
      fileInfo,
      source,
      StorageInfo.Type.MEMORY,
      "0-0",
      "app-1",
      storageManager,
      fileInfo.getUserIdentifier) {
    flushBuffer = takeBuffer()
    val draining = new CountDownLatch(1)
    val drainCalls = new AtomicInteger()
    val finalFlushStarted = new CountDownLatch(1)
    val closeStreamsStarted = new CountDownLatch(1)
    val finishCloseStreams = new CountDownLatch(1)
    @volatile var blockCloseStreams = false
    @volatile var owner: PartitionDataWriter = _
    @volatile var finalCloseHoldsWriter = false

    override def waitOnNoPendingWrites(): Unit = {
      drainCalls.incrementAndGet()
      draining.countDown()
      super.waitOnNoPendingWrites()
    }

    override def writeInternal(buf: ByteBuf): Unit = {
      flushBuffer.addComponent(true, buf.retain())
      accountAddedBytes(buf.readableBytes())
    }

    override protected def accountAddedBytes(numBytes: Int): Unit = {
      metaHandler.afterFlush(numBytes)
    }

    override def needEvict(): Boolean = false
    override def evict(writer: TierWriterBase): Unit = {}
    override def handleException(): Unit = {}
    override def finalFlush(): Unit = {
      finalCloseHoldsWriter = owner != null && Thread.holdsLock(owner)
      finalFlushStarted.countDown()
    }
    override def closeStreams(): Unit = {
      closeStreamsStarted.countDown()
      if (blockCloseStreams) {
        assert(finishCloseStreams.await(10, TimeUnit.SECONDS))
      }
    }
    override def genFlushTask(finalFlush: Boolean, keepBuffer: Boolean): FlushTask = null
    override def addFlushTask(task: FlushTask): Unit = {}
    override def takeBufferInternal(): CompositeByteBuf = Unpooled.compositeBuffer()
    override def returnBufferInternal(destroy: Boolean): Unit = {
      if (flushBuffer != null) {
        flushBuffer.release()
        flushBuffer = null
      }
    }
    override def getFlusher(): Flusher = null
  }

  private def prepareWriter(onClosedCheck: () => Unit = () => ())
      : (PartitionDataWriter, TestTierWriter) = {
    val conf = new CelebornConf()
    conf.set("celeborn.worker.writer.close.timeout", "5s")
    val source = mock[WorkerSource]
    val storageManager = mock[StorageManager]
    val storagePolicy = mock[StoragePolicy]
    when(storageManager.storagePolicy).thenReturn(storagePolicy)
    val user = UserIdentifier("tenant", "user")
    val context = new PartitionDataWriterContext(
      1024 * 1024,
      PartitionSplitMode.HARD,
      false,
      new PartitionLocation(0, 0, "localhost", 1, 2, 3, 4, PartitionLocation.Mode.PRIMARY),
      "app-1",
      1,
      user,
      PartitionType.REDUCE,
      false,
      false)
    var tier: TestTierWriter = null
    when(storagePolicy.createFileWriter(
      any[PartitionDataWriterContext],
      any[AtomicInteger],
      any[FlushNotifier])).thenAnswer { invocation: InvocationOnMock =>
      tier = new TestTierWriter(
        conf,
        invocation.getArgument[AtomicInteger](1),
        invocation.getArgument[FlushNotifier](2),
        source,
        new MemoryFileInfo(user, false, new ReduceFileMeta(conf.shuffleChunkSize)),
        storageManager)
      tier
    }
    val writer = new PartitionDataWriter(
      storageManager,
      source,
      conf,
      DeviceMonitor.EmptyMonitor(),
      context) {
      override def isClosed(): Boolean = {
        val closed = super.isClosed()
        onClosedCheck()
        closed
      }
    }
    tier.owner = writer
    (writer, tier)
  }

  for (pausedCheck <- Seq(1, 2)) {
    test(s"close racing with admission check $pausedCheck preserves pending ownership") {
      val admissionThread = new AtomicReference[Thread]()
      val checks = new AtomicInteger()
      val checked = new CountDownLatch(1)
      val continueAdmission = new CountDownLatch(1)
      val (writer, tier) = prepareWriter(() => {
        if ((Thread.currentThread() eq admissionThread.get()) &&
          checks.incrementAndGet() == pausedCheck) {
          checked.countDown()
          assert(continueAdmission.await(10, TimeUnit.SECONDS))
        }
      })
      val executor = Executors.newFixedThreadPool(2)
      val body = Unpooled.wrappedBuffer(Array[Byte](1, 2, 3))
      tier.blockCloseStreams = true
      try {
        val admitted = executor.submit(new Callable[Boolean] {
          override def call(): Boolean = {
            admissionThread.set(Thread.currentThread())
            writer.tryIncrementPendingWrites()
          }
        })
        assert(checked.await(2, TimeUnit.SECONDS))
        val close = executor.submit(new Callable[Long] {
          override def call(): Long = writer.close()
        })
        if (pausedCheck == 1) {
          // The initial open check does not reserve a write. Close may finish draining first.
          assert(tier.closeStreamsStarted.await(2, TimeUnit.SECONDS))
          continueAdmission.countDown()
          assert(!admitted.get(2, TimeUnit.SECONDS))
          assert(tier.numPendingWrites.get() == 0)
        } else {
          // A push that passed its final closing check must already be visible to the drain.
          assert(tier.draining.await(2, TimeUnit.SECONDS))
          assert(tier.numPendingWrites.get() == 1)
          assert(tier.finalFlushStarted.getCount == 1)
          continueAdmission.countDown()
          assert(admitted.get(2, TimeUnit.SECONDS))
          writer.write(body)
          assert(tier.closeStreamsStarted.await(2, TimeUnit.SECONDS))
          assert(tier.numPendingWrites.get() == 0)
        }
        assert(!close.isDone)
        tier.finishCloseStreams.countDown()
        assert(close.get(2, TimeUnit.SECONDS) == (if (pausedCheck == 1) 0 else 3))
      } finally {
        continueAdmission.countDown()
        tier.finishCloseStreams.countDown()
        executor.shutdownNow()
        assert(executor.awaitTermination(2, TimeUnit.SECONDS))
        body.release()
        writer.destroy(new IOException("test cleanup"))
      }
    }
  }

  test("admission does not wait for the write monitor") {
    val (writer, tier) = prepareWriter()
    val executor = Executors.newFixedThreadPool(2)
    val locked = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    try {
      val holder = executor.submit(new Runnable {
        override def run(): Unit = writer.synchronized {
          locked.countDown()
          assert(release.await(10, TimeUnit.SECONDS))
        }
      })
      assert(locked.await(2, TimeUnit.SECONDS))
      val admitted = executor.submit(new Callable[Boolean] {
        override def call(): Boolean = writer.tryIncrementPendingWrites()
      })
      assert(admitted.get(2, TimeUnit.SECONDS))
      assert(tier.numPendingWrites.get() == 1)
      writer.decrementPendingWrites()
      release.countDown()
      holder.get(2, TimeUnit.SECONDS)
    } finally {
      release.countDown()
      executor.shutdownNow()
      assert(executor.awaitTermination(2, TimeUnit.SECONDS))
      writer.destroy(new IOException("test cleanup"))
    }
  }

  test("late admission is rejected while final close waits for pending flushes") {
    val (writer, tier) = prepareWriter()
    val executor = Executors.newFixedThreadPool(2)
    tier.notifier.numPendingFlushes.incrementAndGet()
    try {
      val close = executor.submit(new Callable[Long] {
        override def call(): Long = writer.close()
      })
      assert(tier.finalFlushStarted.await(2, TimeUnit.SECONDS))
      assert(tier.finalCloseHoldsWriter)
      assert(writer.isClosed)
      val admitted = executor.submit(new Callable[Boolean] {
        override def call(): Boolean = writer.tryIncrementPendingWrites()
      })
      assert(!admitted.get(2, TimeUnit.SECONDS))
      assert(!close.isDone)
      assert(tier.numPendingWrites.get() == 0)
      assert(tier.notifier.numPendingFlushes.get() == 1)
      tier.notifier.numPendingFlushes.decrementAndGet()
      assert(close.get(2, TimeUnit.SECONDS) == 0)
    } finally {
      tier.notifier.numPendingFlushes.set(0)
      executor.shutdownNow()
      assert(executor.awaitTermination(2, TimeUnit.SECONDS))
      writer.destroy(new IOException("test cleanup"))
    }
  }

  test("late admission is rejected while storage streams are closing") {
    val (writer, tier) = prepareWriter()
    val executor = Executors.newFixedThreadPool(2)
    tier.blockCloseStreams = true
    try {
      val close = executor.submit(new Callable[Long] {
        override def call(): Long = writer.close()
      })
      assert(tier.closeStreamsStarted.await(2, TimeUnit.SECONDS))
      assert(tier.finalCloseHoldsWriter)
      val admitted = executor.submit(new Callable[Boolean] {
        override def call(): Boolean = writer.tryIncrementPendingWrites()
      })
      assert(!admitted.get(2, TimeUnit.SECONDS))
      assert(!close.isDone)
      assert(tier.numPendingWrites.get() == 0)
      tier.finishCloseStreams.countDown()
      assert(close.get(2, TimeUnit.SECONDS) == 0)
    } finally {
      tier.finishCloseStreams.countDown()
      executor.shutdownNow()
      assert(executor.awaitTermination(2, TimeUnit.SECONDS))
      writer.destroy(new IOException("test cleanup"))
    }
  }

  test("late events are rejected without waiting for final close") {
    val (writer, tier) = prepareWriter()
    val executor = Executors.newFixedThreadPool(2)
    tier.blockCloseStreams = true
    try {
      val close = executor.submit(new Callable[Long] {
        override def call(): Long = writer.close()
      })
      assert(tier.closeStreamsStarted.await(2, TimeUnit.SECONDS))
      assert(tier.finalCloseHoldsWriter)
      val event = executor.submit(new Callable[Unit] {
        override def call(): Unit = {
          writer.handleEvents(PbRegionFinish.newBuilder().build())
        }
      })
      val error = intercept[ExecutionException](event.get(2, TimeUnit.SECONDS))
      assert(error.getCause.isInstanceOf[AlreadyClosedException])
      assert(!close.isDone)
      tier.finishCloseStreams.countDown()
      assert(close.get(2, TimeUnit.SECONDS) == 0)
    } finally {
      tier.finishCloseStreams.countDown()
      executor.shutdownNow()
      assert(executor.awaitTermination(2, TimeUnit.SECONDS))
      writer.destroy(new IOException("test cleanup"))
    }
  }

  test("an event admitted before close is rejected without waiting for final close") {
    val eventThread = new AtomicReference[Thread]()
    val firstCheckPassed = new CountDownLatch(1)
    val continueEvent = new CountDownLatch(1)
    val (writer, tier) = prepareWriter(() => {
      if ((Thread.currentThread() eq eventThread.get()) && firstCheckPassed.getCount > 0) {
        firstCheckPassed.countDown()
        assert(continueEvent.await(10, TimeUnit.SECONDS))
      }
    })
    val executor = Executors.newFixedThreadPool(2)
    tier.blockCloseStreams = true
    try {
      val event = executor.submit(new Callable[Unit] {
        override def call(): Unit = {
          eventThread.set(Thread.currentThread())
          writer.handleEvents(PbRegionFinish.newBuilder().build())
        }
      })
      // The event read the writer as open and is about to re-check under eventLock.
      assert(firstCheckPassed.await(2, TimeUnit.SECONDS))
      val close = executor.submit(new Callable[Long] {
        override def call(): Long = writer.close()
      })
      // Close is paused inside the final index write while still holding closeLock.
      assert(tier.closeStreamsStarted.await(2, TimeUnit.SECONDS))
      assert(tier.finalCloseHoldsWriter)
      continueEvent.countDown()
      // The admitted event rejects on its re-check instead of queueing behind the final close,
      // so a channel sharing its event loop is not stalled by the final close I/O.
      val error = intercept[ExecutionException](event.get(2, TimeUnit.SECONDS))
      assert(error.getCause.isInstanceOf[AlreadyClosedException])
      assert(!close.isDone)
      tier.finishCloseStreams.countDown()
      assert(close.get(2, TimeUnit.SECONDS) == 0)
    } finally {
      continueEvent.countDown()
      tier.finishCloseStreams.countDown()
      executor.shutdownNow()
      assert(executor.awaitTermination(2, TimeUnit.SECONDS))
      writer.destroy(new IOException("test cleanup"))
    }
  }

  test("a late push does not stall another channel on the same event loop during final close") {
    val (writer, tier) = prepareWriter()
    val locations = mock[WorkerPartitionLocationInfo]
    val location = new WorkingPartition(
      new PartitionLocation(0, 0, "localhost", 1, 2, 3, 4, PartitionLocation.Mode.PRIMARY),
      writer)
    when(locations.getPrimaryLocation("app-1", location.getUniqueId)).thenReturn(location)
    val worker = mock[Worker]
    when(worker.conf).thenReturn(tier.conf)
    when(worker.partitionLocationInfo).thenReturn(locations)
    when(worker.shutdown).thenReturn(new AtomicBoolean(false))
    when(worker.registered).thenReturn(new AtomicBoolean(true))
    val handler = new PushDataHandler(mock[WorkerSource])
    handler.init(worker)

    val group = new DefaultEventLoopGroup(1)
    val first = new LocalChannel()
    val second = new LocalChannel()
    val executor = Executors.newSingleThreadExecutor()
    val response = Promise[Byte]()
    val otherChannelProcessed = Promise[Boolean]()
    val body = Unpooled.buffer(16).writeZero(16)
    tier.blockCloseStreams = true
    try {
      group.register(first).syncUninterruptibly()
      group.register(second).syncUninterruptibly()
      assert(first.eventLoop() eq second.eventLoop())
      first.pipeline().addLast(new ChannelInboundHandlerAdapter {
        override def channelRead(ctx: ChannelHandlerContext, message: Object): Unit = {
          try {
            handler.handlePushData(
              message.asInstanceOf[PushData],
              new RpcResponseCallback {
                override def onSuccess(result: ByteBuffer): Unit = response.success(result.get())
                override def onFailure(error: Throwable): Unit = response.failure(error)
              })
          } catch {
            case error: Throwable => response.tryFailure(error)
          }
        }
      })
      second.pipeline().addLast(new ChannelInboundHandlerAdapter {
        override def channelRead(ctx: ChannelHandlerContext, message: Object): Unit = {
          otherChannelProcessed.success(true)
        }
      })
      val close = executor.submit(new Callable[Long] {
        override def call(): Long = writer.close()
      })
      assert(tier.closeStreamsStarted.await(2, TimeUnit.SECONDS))
      assert(tier.finalCloseHoldsWriter)
      first.pipeline().fireChannelRead(new PushData(
        PartitionLocation.Mode.PRIMARY.mode(),
        "app-1",
        location.getUniqueId,
        new NettyManagedBuffer(body)))
      second.pipeline().fireChannelRead("unrelated channel")
      assert(Await.result(response.future, 2.seconds) == StatusCode.HARD_SPLIT.getValue)
      assert(Await.result(otherChannelProcessed.future, 2.seconds))
      assert(!close.isDone)
      assert(tier.numPendingWrites.get() == 0)
      tier.finishCloseStreams.countDown()
      assert(close.get(2, TimeUnit.SECONDS) == 0)
    } finally {
      tier.finishCloseStreams.countDown()
      executor.shutdownNow()
      assert(executor.awaitTermination(2, TimeUnit.SECONDS))
      first.close().syncUninterruptibly()
      second.close().syncUninterruptibly()
      group.shutdownGracefully(0, 2, TimeUnit.SECONDS).syncUninterruptibly()
      body.release()
      writer.destroy(new IOException("test cleanup"))
    }
  }

  test("close drains admitted pushes and rejects late pushes without changing pending writes") {
    val (writer, tier) = prepareWriter()
    val executor = Executors.newSingleThreadExecutor()
    val buf = Unpooled.wrappedBuffer(Array[Byte](1, 2, 3))
    try {
      assert(writer.tryIncrementPendingWrites())
      val close = executor.submit(new Callable[Long] {
        override def call(): Long = writer.close()
      })
      assert(tier.draining.await(2, TimeUnit.SECONDS))
      assert(!close.isDone)
      assert(!writer.tryIncrementPendingWrites())
      assert(tier.numPendingWrites.get() == 1)
      // The admitted push must acquire the writer monitor while close is draining.
      writer.write(buf)
      assert(close.get(2, TimeUnit.SECONDS) == 3)
      assert(writer.isClosed)
      assert(tier.numPendingWrites.get() == 0)
      assert(!writer.tryIncrementPendingWrites())
      assert(tier.numPendingWrites.get() == 0)
    } finally {
      buf.release()
      writer.destroy(new IOException("test cleanup"))
      executor.shutdownNow()
      assert(executor.awaitTermination(2, TimeUnit.SECONDS))
    }
  }

  test("cancelling an admitted push lets close finish") {
    val (writer, tier) = prepareWriter()
    val executor = Executors.newSingleThreadExecutor()
    try {
      assert(writer.tryIncrementPendingWrites())
      val close = executor.submit(new Callable[Long] {
        override def call(): Long = writer.close()
      })
      assert(tier.draining.await(2, TimeUnit.SECONDS))
      writer.decrementPendingWrites()
      assert(close.get(2, TimeUnit.SECONDS) == 0)
      assert(tier.numPendingWrites.get() == 0)
      assert(!writer.tryIncrementPendingWrites())
    } finally {
      writer.destroy(new IOException("test cleanup"))
      executor.shutdownNow()
      assert(executor.awaitTermination(2, TimeUnit.SECONDS))
    }
  }

  test("close drains writes across tier eviction and closes the current tier") {
    val (writer, tier) = prepareWriter()
    val replacement = new TestTierWriter(
      tier.conf,
      tier.numPendingWrites,
      tier.notifier,
      tier.source.asInstanceOf[WorkerSource],
      new MemoryFileInfo(
        UserIdentifier("tenant", "user"),
        false,
        new ReduceFileMeta(tier.conf.shuffleChunkSize)),
      tier.storageManager)
    when(tier.storageManager.storagePolicy.getEvictedFileWriter(
      any[TierWriterBase],
      any[PartitionDataWriterContext],
      any[AtomicInteger],
      any[FlushNotifier])).thenReturn(replacement)
    val executor = Executors.newSingleThreadExecutor()
    val buf = Unpooled.wrappedBuffer(Array[Byte](1, 2, 3))
    try {
      assert(writer.tryIncrementPendingWrites())
      val close = executor.submit(new Callable[Long] {
        override def call(): Long = writer.close()
      })
      assert(tier.draining.await(2, TimeUnit.SECONDS))
      writer.evict(true)
      assert(!writer.tryIncrementPendingWrites())
      writer.write(buf)
      assert(close.get(2, TimeUnit.SECONDS) == 3)
      assert(replacement.closed)
      assert(writer.getCurrentFileInfo eq replacement.fileInfo)
      assert(tier.numPendingWrites.get() == 0)
    } finally {
      buf.release()
      writer.destroy(new IOException("test cleanup"))
      tier.returnBuffer(false)
      executor.shutdownNow()
      assert(executor.awaitTermination(2, TimeUnit.SECONDS))
    }
  }

  test("destroyed writers reject pushes without registering pending writes") {
    val (writer, tier) = prepareWriter()
    writer.destroy(new IOException("destroy writer"))
    assert(!writer.tryIncrementPendingWrites())
    assert(tier.numPendingWrites.get() == 0)
  }

  test("destroy can finish while close is draining admitted writes") {
    val (writer, tier) = prepareWriter()
    val executor = Executors.newSingleThreadExecutor()
    try {
      assert(writer.tryIncrementPendingWrites())
      val close = executor.submit(new Callable[Long] {
        override def call(): Long = writer.close()
      })
      assert(tier.draining.await(2, TimeUnit.SECONDS))
      writer.destroy(new IOException("destroy while closing"))
      assert(!writer.tryIncrementPendingWrites())
      writer.decrementPendingWrites()
      val error = intercept[ExecutionException](close.get(2, TimeUnit.SECONDS))
      assert(error.getCause.isInstanceOf[AlreadyClosedException])
      assert(tier.flushBuffer == null)
      assert(tier.numPendingWrites.get() == 0)
    } finally {
      writer.destroy(new IOException("test cleanup"))
      executor.shutdownNow()
      assert(executor.awaitTermination(2, TimeUnit.SECONDS))
    }
  }

  test("concurrent closes drain once and preserve the already closed failure") {
    val (writer, tier) = prepareWriter()
    val executor = Executors.newFixedThreadPool(2)
    val secondStarted = new CountDownLatch(1)
    try {
      assert(writer.tryIncrementPendingWrites())
      val first = executor.submit(new Callable[Long] {
        override def call(): Long = writer.close()
      })
      assert(tier.draining.await(2, TimeUnit.SECONDS))
      val second = executor.submit(new Callable[Long] {
        override def call(): Long = {
          secondStarted.countDown()
          writer.close()
        }
      })
      assert(secondStarted.await(2, TimeUnit.SECONDS))
      assert(tier.drainCalls.get() == 1)
      writer.decrementPendingWrites()
      assert(first.get(2, TimeUnit.SECONDS) == 0)
      val error = intercept[ExecutionException](second.get(2, TimeUnit.SECONDS))
      assert(error.getCause.isInstanceOf[AlreadyClosedException])
      assert(tier.drainCalls.get() == 1)
    } finally {
      writer.destroy(new IOException("test cleanup"))
      executor.shutdownNow()
      assert(executor.awaitTermination(2, TimeUnit.SECONDS))
    }
  }

  test("pending write timeout closes the writer and repeated close does not drain again") {
    val (writer, tier) = prepareWriter()
    tier.writerCloseTimeoutMs = 0
    assert(writer.tryIncrementPendingWrites())
    assert(writer.close() == 0)
    assert(writer.isClosed)
    assert(!writer.tryIncrementPendingWrites())
    assert(tier.numPendingWrites.get() == 1)
    assert(tier.drainCalls.get() == 1)
    intercept[AlreadyClosedException](writer.close())
    assert(tier.drainCalls.get() == 1)
    writer.decrementPendingWrites()
    assert(tier.numPendingWrites.get() == 0)
  }

  test("close failure releases resources and keeps write admission closed") {
    val (writer, tier) = prepareWriter()
    val error = new IOException("flush failed")
    tier.notifier.setException(error)
    assert(intercept[IOException](writer.close()) eq error)
    assert(tier.flushBuffer == null)
    assert(!writer.tryIncrementPendingWrites())
    assert(tier.numPendingWrites.get() == 0)
  }

  test("repeated close preserves the already closed failure") {
    val (writer, tier) = prepareWriter()
    assert(writer.close() == 0)
    intercept[AlreadyClosedException](writer.close())
    assert(!writer.tryIncrementPendingWrites())
    assert(tier.numPendingWrites.get() == 0)
  }
}
