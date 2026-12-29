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

import java.nio.ByteBuffer
import java.util
import java.util.concurrent.ThreadPoolExecutor

import io.netty.buffer.{ByteBuf, Unpooled}
import io.netty.channel.local.LocalChannel
import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito
import org.mockito.MockitoSugar._
import org.scalatest.funsuite.AnyFunSuite

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.exception.CelebornIOException
import org.apache.celeborn.common.meta.{DiskFileInfo, DiskInfo, MemoryFileInfo, WorkerInfo, WorkerPartitionLocationInfo}
import org.apache.celeborn.common.meta.DiskStatus
import org.apache.celeborn.common.network.buffer.{NettyManagedBuffer, NioManagedBuffer}
import org.apache.celeborn.common.network.client.{RpcResponseCallback, TransportClient, TransportClientFactory, TransportResponseHandler}
import org.apache.celeborn.common.network.protocol.{PushData, PushMergedData, RpcRequest, RpcResponse, TransportMessage}
import org.apache.celeborn.common.protocol.{MessageType, PartitionLocation, PartitionSplitMode, PbPushMergedDataSplitPartitionInfo, PbRegionStart, TransportModuleConstants}
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.util.Utils
import org.apache.celeborn.common.write.PushRequestInfo
import org.apache.celeborn.service.deploy.worker.storage.{LocalFlusher, PartitionDataWriter}

/**
 * Unit tests for [[PushDataHandler.checkDiskFullAndSplit]].
 *
 * The method under test has the following decision tree:
 *   1. If needHardSplitForMemoryShuffleStorage() → HARD_SPLIT
 *   2. If workerPartitionSplitEnabled is false or diskFileInfo is null → NO_SPLIT
 *   3. If disk is full and fileLength > partitionSplitMinimumSize → HARD_SPLIT
 *   4. If isPrimary and fileLength > splitThreshold:
 *      a. SOFT mode and fileLength < partitionSplitMaximumSize → SOFT_SPLIT
 *      b. Otherwise (HARD mode, or fileLength >= partitionSplitMaximumSize) → HARD_SPLIT
 *   5. Otherwise → NO_SPLIT
 */
class PushDataHandlerSuite extends AnyFunSuite {

  test("a truncated region start preserves the transport decoding error") {
    val payload = PbRegionStart.newBuilder().setShuffleKey("app-1").build().toByteArray
    val buffer = new TransportMessage(MessageType.REGION_START, payload).toByteBuffer
    buffer.limit(buffer.limit() - 1)
    val handler = new PushDataHandler(mock[WorkerSource])
    val error = intercept[CelebornIOException] {
      handler.receive(
        mock[TransportClient],
        new RpcRequest(1L, new NioManagedBuffer(buffer)),
        mock[RpcResponseCallback])
    }
    assert(error.getMessage.contains("Invalid payload length"))
  }

  // ── helpers ──────────────────────────────────────────────────────────────

  private val splitMinimumSize: Long = 1024L * 1024L // 1 MB
  private val splitMaximumSize: Long = 1024L * 1024L * 10L // 10 MB
  private val splitThreshold: Long = 1024L * 1024L * 2L // 2 MB
  private val mountPoint = "/mnt/disk0"

  /**
   * Build a [[PushDataHandler]] with the given configuration flags, wired up
   * with a minimal [[WorkerInfo]] that contains one disk entry for [[mountPoint]].
   */
  private def buildHandler(
      partitionSplitEnabled: Boolean,
      diskStatus: DiskStatus = DiskStatus.HEALTHY,
      actualUsableSpace: Long = Long.MaxValue,
      partitionLocationInfo: WorkerPartitionLocationInfo = mock[WorkerPartitionLocationInfo],
      configureWorker: Worker => Unit = _ => ()): PushDataHandler = {
    val conf = new CelebornConf()
    conf.set(CelebornConf.WORKER_PARTITION_SPLIT_ENABLED.key, partitionSplitEnabled.toString)
    conf.set(CelebornConf.WORKER_PARTITION_SPLIT_MIN_SIZE.key, splitMinimumSize.toString)
    conf.set(CelebornConf.WORKER_PARTITION_SPLIT_MAX_SIZE.key, splitMaximumSize.toString)

    val diskInfo = new DiskInfo(mountPoint, actualUsableSpace, 0L, 0L, 0L)
    diskInfo.setStatus(diskStatus)

    val diskInfoMap = new util.HashMap[String, DiskInfo]()
    diskInfoMap.put(mountPoint, diskInfo)

    val workerInfo = new WorkerInfo("localhost", 9095, 9096, 9097, 9098, -1, diskInfoMap, null)

    val workerSource = mock[WorkerSource]

    val handler = new PushDataHandler(workerSource)
    // Inject fields that checkDiskFullAndSplit depends on via reflection helpers
    // exposed through the init path. We use a minimal mock Worker instead.
    val mockWorker = mock[Worker]
    when(mockWorker.conf).thenReturn(conf)
    when(mockWorker.workerInfo).thenReturn(workerInfo)
    // Provide no-op stubs for all other Worker fields accessed during init
    when(mockWorker.partitionLocationInfo).thenReturn(partitionLocationInfo)
    when(mockWorker.shufflePartitionType).thenReturn(
      new java.util.concurrent.ConcurrentHashMap[
        String,
        org.apache.celeborn.common.protocol.PartitionType]())
    when(mockWorker.shufflePushDataTimeout).thenReturn(
      new java.util.concurrent.ConcurrentHashMap[String, Long]())
    when(mockWorker.shuffleMapperAttempts).thenReturn(
      new java.util.concurrent.ConcurrentHashMap[
        String,
        java.util.concurrent.atomic.AtomicIntegerArray]())
    when(mockWorker.replicateThreadPool).thenReturn(mock[java.util.concurrent.ThreadPoolExecutor])
    when(mockWorker.unavailablePeers).thenReturn(
      new java.util.concurrent.ConcurrentHashMap[WorkerInfo, Long]())
    when(mockWorker.replicateClientFactory).thenReturn(
      mock[org.apache.celeborn.common.network.client.TransportClientFactory])
    when(mockWorker.storageManager).thenReturn(mock[
      org.apache.celeborn.service.deploy.worker.storage.StorageManager])
    when(mockWorker.shutdown).thenReturn(new java.util.concurrent.atomic.AtomicBoolean(false))
    when(mockWorker.registered).thenReturn(new java.util.concurrent.atomic.AtomicBoolean(true))

    configureWorker(mockWorker)
    handler.init(mockWorker)
    handler
  }

  /**
   * Build a mock [[PartitionDataWriter]] backed by a [[LocalFlusher]] pointing
   * at [[mountPoint]], with the given file length, split threshold, and split mode.
   */
  private def buildFileWriter(
      fileLength: Long,
      splitMode: PartitionSplitMode = PartitionSplitMode.SOFT,
      needMemoryHardSplit: Boolean = false,
      diskFileInfoNull: Boolean = false): PartitionDataWriter = {
    val fileWriter = mock[PartitionDataWriter]
    when(fileWriter.getException).thenReturn(null)

    when(fileWriter.needHardSplitForMemoryShuffleStorage()).thenReturn(needMemoryHardSplit)

    if (needMemoryHardSplit) {
      val memoryFileInfo = mock[MemoryFileInfo]
      when(memoryFileInfo.getFileLength).thenReturn(fileLength)
      when(fileWriter.getMemoryFileInfo).thenReturn(memoryFileInfo)
    }

    if (diskFileInfoNull) {
      when(fileWriter.getDiskFileInfo).thenReturn(null)
    } else {
      val diskFileInfo = mock[DiskFileInfo]
      when(diskFileInfo.getFileLength).thenReturn(fileLength)
      when(diskFileInfo.getFilePath).thenReturn(s"/data/shuffle-$fileLength.index")
      when(fileWriter.getDiskFileInfo).thenReturn(diskFileInfo)
    }

    val localFlusher = mock[LocalFlusher]
    when(localFlusher.mountPoint).thenReturn(mountPoint)
    when(fileWriter.getFlusher).thenReturn(localFlusher)
    when(fileWriter.getSplitThreshold).thenReturn(splitThreshold)
    when(fileWriter.getSplitMode).thenReturn(splitMode)

    fileWriter
  }

  // ── test cases ────────────────────────────────────────────────────────────

  for (mode <- Seq(PartitionLocation.Mode.PRIMARY, PartitionLocation.Mode.REPLICA);
    mapPartition <- Seq(false, true)) {
    test(s"$mode push (map partition: $mapPartition) rejects admission without changing pending") {
      val locations = mock[WorkerPartitionLocationInfo]
      val handler = buildHandler(partitionSplitEnabled = false, partitionLocationInfo = locations)
      val writer = buildFileWriter(0)
      when(writer.tryIncrementPendingWrites()).thenReturn(false)
      val fileInfo = writer.getDiskFileInfo
      when(writer.getCurrentFileInfo).thenReturn(fileInfo)
      val location = new WorkingPartition(
        new PartitionLocation(0, 0, "localhost", 1, 2, 3, 4, mode),
        writer)
      when(locations.getPrimaryLocation("app-1", location.getUniqueId)).thenReturn(location)
      when(locations.getReplicaLocation("app-1", location.getUniqueId)).thenReturn(location)
      val body = Unpooled.buffer(16).writeZero(16)
      val push =
        new PushData(mode.mode(), "app-1", location.getUniqueId, new NettyManagedBuffer(body))
      val callback = mock[RpcResponseCallback]
      try {
        if (mapPartition) {
          handler.handleMapPartitionPushData(push, callback)
          verify(callback).onFailure(any[Throwable])
          verify(callback, never).onSuccess(any[ByteBuffer])
        } else {
          handler.handlePushData(push, callback)
          val response = ArgumentCaptor.forClass(classOf[ByteBuffer])
          verify(callback).onSuccess(response.capture())
          assert(response.getValue.get() == StatusCode.HARD_SPLIT.getValue)
          verify(callback, never).onFailure(any[Throwable])
        }
        verify(writer).tryIncrementPendingWrites()
        verify(writer, never).incrementPendingWrites()
        verify(writer, never).decrementPendingWrites()
        verify(writer, never).write(any[ByteBuf])
        verify(writer, never).needHardSplitForMemoryShuffleStorage()
      } finally {
        body.release()
      }
    }
  }

  for (mode <- Seq(PartitionLocation.Mode.PRIMARY, PartitionLocation.Mode.REPLICA)) {
    test(
      s"$mode merged push writes accepted partitions and reports rejected admission as hard split") {
      val locations = mock[WorkerPartitionLocationInfo]
      val handler = buildHandler(partitionSplitEnabled = false, partitionLocationInfo = locations)
      val accepted = buildFileWriter(0)
      val rejected = buildFileWriter(0)
      when(accepted.tryIncrementPendingWrites()).thenReturn(true)
      when(rejected.isClosed).thenReturn(false)
      when(rejected.tryIncrementPendingWrites()).thenReturn(false)
      val partitions = Array(accepted, rejected).zipWithIndex.map { case (writer, id) =>
        new WorkingPartition(new PartitionLocation(id, 0, "localhost", 1, 2, 3, 4, mode), writer)
      }
      val ids = partitions.map(_.getUniqueId)
      val entries = partitions.map(p => (p.getUniqueId, p: PartitionLocation))
      when(locations.getPrimaryLocations("app-1", ids)).thenReturn(entries)
      when(locations.getReplicaLocations("app-1", ids)).thenReturn(entries)
      val body = Unpooled.buffer(32).writeZero(32)
      val push =
        new PushMergedData(mode.mode(), "app-1", ids, Array(0, 16), new NettyManagedBuffer(body))
      val callback = mock[RpcResponseCallback]
      try {
        handler.handlePushMergedData(push, callback)
        val response = ArgumentCaptor.forClass(classOf[ByteBuffer])
        verify(callback).onSuccess(response.capture())
        assert(response.getValue.get() == StatusCode.HARD_SPLIT.getValue)
        val transport = TransportMessage.fromByteBuffer(response.getValue)
        val splits = PbPushMergedDataSplitPartitionInfo.parseFrom(transport.getPayload)
        assert(splits.getSplitPartitionIndexesList == java.util.Arrays.asList(Integer.valueOf(1)))
        assert(splits.getStatusCodes(0) == StatusCode.HARD_SPLIT.getValue.toInt)
        verify(accepted).write(any[ByteBuf])
        verify(rejected).tryIncrementPendingWrites()
        verify(rejected, never).incrementPendingWrites()
        verify(rejected, never).decrementPendingWrites()
        verify(rejected, never).write(any[ByteBuf])
        verify(rejected, never).needHardSplitForMemoryShuffleStorage()
      } finally {
        body.release()
      }
    }
  }

  for (mode <- Seq(PartitionLocation.Mode.PRIMARY, PartitionLocation.Mode.REPLICA);
    splitCheckFails <- Seq(false, true)) {
    test(s"$mode single push returns pending admission when split check fails: $splitCheckFails") {
      val locations = mock[WorkerPartitionLocationInfo]
      val handler = buildHandler(partitionSplitEnabled = false, partitionLocationInfo = locations)
      val writer = buildFileWriter(0, needMemoryHardSplit = !splitCheckFails)
      when(writer.tryIncrementPendingWrites()).thenReturn(true)
      val error = new IllegalStateException("split check failed")
      if (splitCheckFails) {
        when(writer.needHardSplitForMemoryShuffleStorage()).thenThrow(error)
      }
      val location = new WorkingPartition(
        new PartitionLocation(0, 0, "localhost", 1, 2, 3, 4, mode),
        writer)
      when(locations.getPrimaryLocation("app-1", location.getUniqueId)).thenReturn(location)
      when(locations.getReplicaLocation("app-1", location.getUniqueId)).thenReturn(location)
      val body = Unpooled.buffer(16).writeZero(16)
      val push =
        new PushData(mode.mode(), "app-1", location.getUniqueId, new NettyManagedBuffer(body))
      val callback = mock[RpcResponseCallback]
      try {
        if (splitCheckFails) {
          assert(intercept[IllegalStateException](handler.handlePushData(push, callback)) eq error)
        } else {
          handler.handlePushData(push, callback)
          val response = ArgumentCaptor.forClass(classOf[ByteBuffer])
          verify(callback).onSuccess(response.capture())
          assert(response.getValue.get() == StatusCode.HARD_SPLIT.getValue)
        }
        verify(writer).tryIncrementPendingWrites()
        verify(writer).decrementPendingWrites()
        verify(writer, never).write(any[ByteBuf])
      } finally {
        body.release()
      }
    }
  }

  for (mode <- Seq(PartitionLocation.Mode.PRIMARY, PartitionLocation.Mode.REPLICA);
    firstAdmission <- Seq("accepted", "hard split", "rejected")) {
    test(
      s"$mode merged push cancels earlier admissions after split failure, first: $firstAdmission") {
      val locations = mock[WorkerPartitionLocationInfo]
      val handler = buildHandler(partitionSplitEnabled = false, partitionLocationInfo = locations)
      val first = buildFileWriter(0, needMemoryHardSplit = firstAdmission == "hard split")
      val second = buildFileWriter(0)
      when(first.tryIncrementPendingWrites()).thenReturn(firstAdmission != "rejected")
      when(second.tryIncrementPendingWrites()).thenReturn(true)
      val error = new IllegalStateException("split check failed")
      when(second.needHardSplitForMemoryShuffleStorage()).thenThrow(error)
      val partitions = Array(first, second).zipWithIndex.map { case (writer, id) =>
        new WorkingPartition(new PartitionLocation(id, 0, "localhost", 1, 2, 3, 4, mode), writer)
      }
      val ids = partitions.map(_.getUniqueId)
      val entries = partitions.map(p => (p.getUniqueId, p: PartitionLocation))
      when(locations.getPrimaryLocations("app-1", ids)).thenReturn(entries)
      when(locations.getReplicaLocations("app-1", ids)).thenReturn(entries)
      val body = Unpooled.buffer(32).writeZero(32)
      val push =
        new PushMergedData(mode.mode(), "app-1", ids, Array(0, 16), new NettyManagedBuffer(body))
      try {
        assert(intercept[IllegalStateException](
          handler.handlePushMergedData(push, mock[RpcResponseCallback])) eq error)
        for (writer <- Seq(first, second)) {
          verify(writer).tryIncrementPendingWrites()
          verify(writer, never).write(any[ByteBuf])
        }
        if (firstAdmission == "rejected") {
          verify(first, never).decrementPendingWrites()
        } else {
          verify(first).decrementPendingWrites()
        }
        verify(second).decrementPendingWrites()
      } finally {
        body.release()
      }
    }
  }

  for (mode <- Seq(PartitionLocation.Mode.PRIMARY, PartitionLocation.Mode.REPLICA)) {
    test(s"$mode merged push cancels each admission when a writer appears twice") {
      val locations = mock[WorkerPartitionLocationInfo]
      val handler = buildHandler(partitionSplitEnabled = false, partitionLocationInfo = locations)
      val writer = buildFileWriter(0)
      when(writer.tryIncrementPendingWrites()).thenReturn(true)
      val error = new IllegalStateException("second split check failed")
      Mockito.when(writer.needHardSplitForMemoryShuffleStorage()).thenReturn(false).thenThrow(error)
      val partition =
        new WorkingPartition(new PartitionLocation(0, 0, "localhost", 1, 2, 3, 4, mode), writer)
      val ids = Array(partition.getUniqueId, partition.getUniqueId)
      val entries = Array.fill(2)((partition.getUniqueId, partition: PartitionLocation))
      when(locations.getPrimaryLocations("app-1", ids)).thenReturn(entries)
      when(locations.getReplicaLocations("app-1", ids)).thenReturn(entries)
      val body = Unpooled.buffer(32).writeZero(32)
      val push =
        new PushMergedData(mode.mode(), "app-1", ids, Array(0, 16), new NettyManagedBuffer(body))
      try {
        assert(intercept[IllegalStateException](
          handler.handlePushMergedData(push, mock[RpcResponseCallback])) eq error)
        verify(writer, times(2)).tryIncrementPendingWrites()
        verify(writer, times(2)).decrementPendingWrites()
        verify(writer, never).write(any[ByteBuf])
      } finally {
        body.release()
      }
    }
  }

  for (mode <- Seq(PartitionLocation.Mode.PRIMARY, PartitionLocation.Mode.REPLICA)) {
    test(s"$mode merged push returns hard-split admission and writes other partitions") {
      val locations = mock[WorkerPartitionLocationInfo]
      val handler = buildHandler(partitionSplitEnabled = false, partitionLocationInfo = locations)
      val split = buildFileWriter(0, needMemoryHardSplit = true)
      val accepted = buildFileWriter(0)
      when(split.tryIncrementPendingWrites()).thenReturn(true)
      when(accepted.tryIncrementPendingWrites()).thenReturn(true)
      val partitions = Array(split, accepted).zipWithIndex.map { case (writer, id) =>
        new WorkingPartition(new PartitionLocation(id, 0, "localhost", 1, 2, 3, 4, mode), writer)
      }
      val ids = partitions.map(_.getUniqueId)
      val entries = partitions.map(p => (p.getUniqueId, p: PartitionLocation))
      when(locations.getPrimaryLocations("app-1", ids)).thenReturn(entries)
      when(locations.getReplicaLocations("app-1", ids)).thenReturn(entries)
      val body = Unpooled.buffer(32).writeZero(32)
      val push =
        new PushMergedData(mode.mode(), "app-1", ids, Array(0, 16), new NettyManagedBuffer(body))
      val callback = mock[RpcResponseCallback]
      try {
        handler.handlePushMergedData(push, callback)
        val response = ArgumentCaptor.forClass(classOf[ByteBuffer])
        verify(callback).onSuccess(response.capture())
        assert(response.getValue.get() == StatusCode.HARD_SPLIT.getValue)
        verify(split).decrementPendingWrites()
        verify(split, never).write(any[ByteBuf])
        verify(accepted).write(any[ByteBuf])
        verify(accepted, never).decrementPendingWrites()
      } finally {
        body.release()
      }
    }
  }

  test("incomplete replica split headers fail the originating merged push") {
    val pool = mock[ThreadPoolExecutor]
    val factory = mock[TransportClientFactory]
    val replica = mock[TransportClient]
    when(factory.createClient("localhost", 4, 0)).thenReturn(replica)
    val locations = mock[WorkerPartitionLocationInfo]
    val handler = buildHandler(
      partitionSplitEnabled = false,
      partitionLocationInfo = locations,
      configureWorker = worker => {
        worker.conf.set(CelebornConf.WORKER_REPLICATE_RANDOM_CONNECTION_ENABLED, false)
        worker.shufflePushDataTimeout.put("app-1", 1000L)
        when(worker.replicateThreadPool).thenReturn(pool)
        when(worker.replicateClientFactory).thenReturn(factory)
      })
    val writer = buildFileWriter(0)
    when(writer.tryIncrementPendingWrites()).thenReturn(true)
    val primary =
      new PartitionLocation(0, 0, "localhost", 1, 2, 3, 4, PartitionLocation.Mode.PRIMARY)
    primary.setPeer(new PartitionLocation(
      0,
      0,
      "localhost",
      1,
      2,
      3,
      4,
      PartitionLocation.Mode.REPLICA))
    val location = new WorkingPartition(primary, writer)
    val ids = Array(location.getUniqueId)
    when(locations.getPrimaryLocations("app-1", ids)).thenReturn(Array(
      ids.head -> (location: PartitionLocation)))
    for (header <- Seq(
        Array[Byte](0),
        ByteBuffer.allocate(4).putInt(
          MessageType.PUSH_MERGED_DATA_SPLIT_PARTITION_INFO.getNumber).array())) {
      val body = Unpooled.buffer(16).writeZero(16)
      val callback = mock[RpcResponseCallback]
      try {
        handler.handlePushMergedData(
          new PushMergedData(
            PartitionLocation.Mode.PRIMARY.mode(),
            "app-1",
            ids,
            Array(0),
            new NettyManagedBuffer(body)),
          callback)
        val work = ArgumentCaptor.forClass(classOf[Runnable])
        verify(pool).submit(work.capture())
        work.getValue.run()
        val request = ArgumentCaptor.forClass(classOf[PushMergedData])
        val response = ArgumentCaptor.forClass(classOf[RpcResponseCallback])
        verify(replica).pushMergedData(
          request.capture(),
          org.mockito.ArgumentMatchers.eq(1000L),
          response.capture())
        request.getValue.body().release()
        response.getValue.onSuccess(
          ByteBuffer.wrap(Array(StatusCode.HARD_SPLIT.getValue) ++ header))
        verify(callback).onFailure(any(classOf[CelebornIOException]))
        verify(callback, never).onSuccess(any(classOf[ByteBuffer]))
      } finally {
        if (body.refCnt() > 0) body.release(body.refCnt())
        Mockito.clearInvocations(pool, replica)
      }
    }
  }

  private def withReplicaPush(
      merged: Boolean,
      configureSource: WorkerSource => Unit = _ => ())(
      verifyBlock: (PushDataHandler, RpcResponseCallback, RpcResponseCallback) => Unit): Unit = {
    val pool = mock[ThreadPoolExecutor]
    val factory = mock[TransportClientFactory]
    val replica = mock[TransportClient]
    when(factory.createClient("localhost", 4, 0)).thenReturn(replica)
    val locations = mock[WorkerPartitionLocationInfo]
    val handler = buildHandler(
      partitionSplitEnabled = false,
      partitionLocationInfo = locations,
      configureWorker = worker => {
        worker.conf.set(CelebornConf.WORKER_REPLICATE_RANDOM_CONNECTION_ENABLED, false)
        worker.shufflePushDataTimeout.put("app-1", 1000L)
        when(worker.replicateThreadPool).thenReturn(pool)
        when(worker.replicateClientFactory).thenReturn(factory)
      })
    configureSource(handler.workerSource)
    val writer = buildFileWriter(0)
    when(writer.tryIncrementPendingWrites()).thenReturn(true)
    val primary =
      new PartitionLocation(0, 0, "localhost", 1, 2, 3, 4, PartitionLocation.Mode.PRIMARY)
    primary.setPeer(new PartitionLocation(
      0,
      0,
      "localhost",
      1,
      2,
      3,
      4,
      PartitionLocation.Mode.REPLICA))
    val location = new WorkingPartition(primary, writer)
    val ids = Array(location.getUniqueId)
    when(locations.getPrimaryLocation("app-1", location.getUniqueId)).thenReturn(location)
    when(locations.getPrimaryLocations("app-1", ids)).thenReturn(Array(
      ids.head -> (location: PartitionLocation)))
    val body = Unpooled.buffer(16).writeZero(16)
    val callback = mock[RpcResponseCallback]
    try {
      if (merged) {
        handler.handlePushMergedData(
          new PushMergedData(
            PartitionLocation.Mode.PRIMARY.mode(),
            "app-1",
            ids,
            Array(0),
            new NettyManagedBuffer(body)),
          callback)
      } else {
        handler.handlePushData(
          new PushData(
            PartitionLocation.Mode.PRIMARY.mode(),
            "app-1",
            location.getUniqueId,
            new NettyManagedBuffer(body)),
          callback)
      }
      val work = ArgumentCaptor.forClass(classOf[Runnable])
      verify(pool).submit(work.capture())
      work.getValue.run()
      val replicaCallback = ArgumentCaptor.forClass(classOf[RpcResponseCallback])
      if (merged) {
        val request = ArgumentCaptor.forClass(classOf[PushMergedData])
        verify(replica).pushMergedData(
          request.capture(),
          org.mockito.ArgumentMatchers.eq(1000L),
          replicaCallback.capture())
        request.getValue.body().release()
      } else {
        val request = ArgumentCaptor.forClass(classOf[PushData])
        verify(replica).pushData(
          request.capture(),
          org.mockito.ArgumentMatchers.eq(1000L),
          replicaCallback.capture())
        request.getValue.body().release()
      }
      verifyBlock(handler, callback, replicaCallback.getValue)
    } finally {
      if (body.refCnt() > 0) body.release(body.refCnt())
    }
  }

  private def deliverReplicaSuccess(
      merged: Boolean,
      replicaCallback: RpcResponseCallback): OutOfMemoryError = {
    val responseHandler = new TransportResponseHandler(
      Utils.fromCelebornConf(
        new CelebornConf(),
        TransportModuleConstants.REPLICATE_MODULE,
        8),
      new LocalChannel())
    try {
      val replicaPayload =
        if (merged) {
          ByteBuffer.wrap(Array(StatusCode.SUCCESS.getValue))
        } else {
          ByteBuffer.allocate(0)
        }
      responseHandler.addPushRequest(
        1L,
        new PushRequestInfo(System.currentTimeMillis() + 30000L, replicaCallback))
      val thrown = intercept[OutOfMemoryError] {
        responseHandler.handle(new RpcResponse(1L, new NioManagedBuffer(replicaPayload)))
      }
      assert(responseHandler.numOutstandingRequests() == 0)
      thrown
    } finally {
      responseHandler.channelInactive()
    }
  }

  for (merged <- Seq(false, true)) {
    test(s"replica failure with null error message fails originating push (merged: $merged)") {
      withReplicaPush(merged) { (_, callback, replicaCallback) =>
        replicaCallback.onFailure(new OutOfMemoryError())
        val failure = ArgumentCaptor.forClass(classOf[Throwable])
        verify(callback).onFailure(failure.capture())
        assert(failure.getValue.isInstanceOf[CelebornIOException])
        assert(
          failure.getValue.getMessage == StatusCode.PUSH_DATA_FAIL_NON_CRITICAL_CAUSE_REPLICA.name())
        verify(callback, never).onSuccess(any(classOf[ByteBuffer]))
      }
    }

    test(s"replica timer failure does not send duplicate response (merged: $merged)") {
      val timerError = new OutOfMemoryError("stopTimer failed")
      withReplicaPush(
        merged,
        source => doThrow(timerError).when(source).stopTimer(any[String], any[String])) {
        (handler, callback, replicaCallback) =>
          val thrown = deliverReplicaSuccess(merged, replicaCallback)
          assert(thrown eq timerError)
          verify(callback, times(1)).onSuccess(any(classOf[ByteBuffer]))
          verify(callback, never).onFailure(any(classOf[Throwable]))
          verify(handler.workerSource, never)
            .incCounter(WorkerSource.REPLICATE_DATA_FAIL_NON_CRITICAL_CAUSE_COUNT)
      }
    }

    test(s"replica response send failure still fails originating push (merged: $merged)") {
      val sendError = new OutOfMemoryError("send failed")
      withReplicaPush(merged) { (handler, callback, replicaCallback) =>
        doThrow(sendError).when(callback).onSuccess(any(classOf[ByteBuffer]))
        val thrown = deliverReplicaSuccess(merged, replicaCallback)
        assert(thrown eq sendError)
        val failure = ArgumentCaptor.forClass(classOf[Throwable])
        verify(callback, times(1)).onSuccess(any(classOf[ByteBuffer]))
        verify(callback, times(1)).onFailure(failure.capture())
        assert(failure.getValue.isInstanceOf[CelebornIOException])
        assert(
          failure.getValue.getMessage == StatusCode.PUSH_DATA_FAIL_NON_CRITICAL_CAUSE_REPLICA.name())
        verify(handler.workerSource, times(1))
          .incCounter(WorkerSource.REPLICATE_DATA_FAIL_NON_CRITICAL_CAUSE_COUNT)
      }
    }
  }

  test("returns HARD_SPLIT when memory shuffle storage needs hard split") {
    val handler = buildHandler(partitionSplitEnabled = true)
    val fileWriter = buildFileWriter(fileLength = 0L, needMemoryHardSplit = true)
    when(fileWriter.shouldLogHardSplit()).thenReturn(true, false)

    val firstResult = handler.checkDiskFullAndSplit(fileWriter, isPrimary = true)
    val secondResult = handler.checkDiskFullAndSplit(fileWriter, isPrimary = true)

    assert(firstResult === StatusCode.HARD_SPLIT)
    assert(secondResult === StatusCode.HARD_SPLIT)
    verify(fileWriter, times(2)).shouldLogHardSplit()
    verify(fileWriter, times(1)).getMemoryFileInfo
  }

  test("returns NO_SPLIT when workerPartitionSplitEnabled is false") {
    val handler = buildHandler(partitionSplitEnabled = false)
    // Even if file is huge, split is disabled globally
    val fileWriter = buildFileWriter(fileLength = splitThreshold * 10)

    val result = handler.checkDiskFullAndSplit(fileWriter, isPrimary = true)

    assert(result === StatusCode.NO_SPLIT)
  }

  test("returns NO_SPLIT when diskFileInfo is null (e.g. memory-only writer)") {
    val handler = buildHandler(partitionSplitEnabled = true)
    val fileWriter = buildFileWriter(fileLength = splitThreshold * 10, diskFileInfoNull = true)

    val result = handler.checkDiskFullAndSplit(fileWriter, isPrimary = true)

    assert(result === StatusCode.NO_SPLIT)
  }

  test("returns HARD_SPLIT when disk is full and file exceeds partitionSplitMinimumSize") {
    val handler = buildHandler(
      partitionSplitEnabled = true,
      diskStatus = DiskStatus.HIGH_DISK_USAGE)
    // File is larger than the minimum split size
    val fileWriter = buildFileWriter(fileLength = splitMinimumSize + 1)

    val result = handler.checkDiskFullAndSplit(fileWriter, isPrimary = true)

    assert(result === StatusCode.HARD_SPLIT)
  }

  test("returns NO_SPLIT when disk is full but file is smaller than partitionSplitMinimumSize") {
    val handler = buildHandler(
      partitionSplitEnabled = true,
      diskStatus = DiskStatus.HIGH_DISK_USAGE)
    // File is smaller than the minimum split size → no split triggered
    val fileWriter = buildFileWriter(fileLength = splitMinimumSize - 1)

    val result = handler.checkDiskFullAndSplit(fileWriter, isPrimary = true)

    assert(result === StatusCode.NO_SPLIT)
  }

  test("returns NO_SPLIT when disk usable space is zero and file is below minimum split size") {
    val handler = buildHandler(
      partitionSplitEnabled = true,
      actualUsableSpace = 0L)
    val fileWriter = buildFileWriter(fileLength = splitMinimumSize - 1)

    val result = handler.checkDiskFullAndSplit(fileWriter, isPrimary = true)

    assert(result === StatusCode.NO_SPLIT)
  }

  test("returns HARD_SPLIT when disk usable space is zero and file exceeds minimum split size") {
    val handler = buildHandler(
      partitionSplitEnabled = true,
      actualUsableSpace = 0L)
    val fileWriter = buildFileWriter(fileLength = splitMinimumSize + 1)

    val result = handler.checkDiskFullAndSplit(fileWriter, isPrimary = true)

    assert(result === StatusCode.HARD_SPLIT)
  }

  test("returns SOFT_SPLIT for primary when file exceeds splitThreshold in SOFT mode and is below maximum size") {
    val handler = buildHandler(partitionSplitEnabled = true)
    // File is between splitThreshold and splitMaximumSize
    val fileLength = splitThreshold + 1
    val fileWriter = buildFileWriter(fileLength = fileLength, splitMode = PartitionSplitMode.SOFT)

    val result = handler.checkDiskFullAndSplit(fileWriter, isPrimary = true)

    assert(result === StatusCode.SOFT_SPLIT)
  }

  test("returns HARD_SPLIT for primary when file exceeds splitThreshold in SOFT mode but reaches maximum size") {
    val handler = buildHandler(partitionSplitEnabled = true)
    // File has grown beyond the maximum allowed size → force HARD_SPLIT even in SOFT mode
    val fileLength = splitMaximumSize + 1
    val fileWriter = buildFileWriter(fileLength = fileLength, splitMode = PartitionSplitMode.SOFT)

    val result = handler.checkDiskFullAndSplit(fileWriter, isPrimary = true)

    assert(result === StatusCode.HARD_SPLIT)
  }

  test("returns HARD_SPLIT for primary when file exceeds splitThreshold in HARD mode") {
    val handler = buildHandler(partitionSplitEnabled = true)
    val fileLength = splitThreshold + 1
    val fileWriter = buildFileWriter(fileLength = fileLength, splitMode = PartitionSplitMode.HARD)

    val result = handler.checkDiskFullAndSplit(fileWriter, isPrimary = true)

    assert(result === StatusCode.HARD_SPLIT)
  }

  test("returns NO_SPLIT for replica even when file exceeds splitThreshold") {
    val handler = buildHandler(partitionSplitEnabled = true)
    // Replica workers never trigger a split — only primary does
    val fileLength = splitThreshold * 5
    val fileWriter = buildFileWriter(fileLength = fileLength, splitMode = PartitionSplitMode.SOFT)

    val result = handler.checkDiskFullAndSplit(fileWriter, isPrimary = false)

    assert(result === StatusCode.NO_SPLIT)
  }

  test("returns NO_SPLIT when file length is exactly at splitThreshold (not exceeded)") {
    val handler = buildHandler(partitionSplitEnabled = true)
    val fileWriter =
      buildFileWriter(fileLength = splitThreshold, splitMode = PartitionSplitMode.SOFT)

    val result = handler.checkDiskFullAndSplit(fileWriter, isPrimary = true)

    assert(result === StatusCode.NO_SPLIT)
  }

  test("returns NO_SPLIT when file length is below splitThreshold") {
    val handler = buildHandler(partitionSplitEnabled = true)
    val fileWriter =
      buildFileWriter(fileLength = splitThreshold - 1, splitMode = PartitionSplitMode.SOFT)

    val result = handler.checkDiskFullAndSplit(fileWriter, isPrimary = true)

    assert(result === StatusCode.NO_SPLIT)
  }
}
