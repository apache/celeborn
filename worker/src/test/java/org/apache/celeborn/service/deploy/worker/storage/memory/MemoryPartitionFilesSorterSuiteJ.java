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

package org.apache.celeborn.service.deploy.worker.storage.memory;

import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;

import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.CompositeByteBuf;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.identity.UserIdentifier;
import org.apache.celeborn.common.meta.FileInfo;
import org.apache.celeborn.common.meta.MapFileMeta;
import org.apache.celeborn.common.meta.MemoryFileInfo;
import org.apache.celeborn.common.meta.ReduceFileMeta;
import org.apache.celeborn.common.metrics.source.AbstractSource;
import org.apache.celeborn.common.network.buffer.ManagedBuffer;
import org.apache.celeborn.common.network.buffer.MemoryChunkBuffers;
import org.apache.celeborn.common.network.util.NettyUtils;
import org.apache.celeborn.common.unsafe.Platform;
import org.apache.celeborn.service.deploy.worker.WorkerSource;
import org.apache.celeborn.service.deploy.worker.memory.MemoryManager;
import org.apache.celeborn.service.deploy.worker.storage.PartitionDataWriter;
import org.apache.celeborn.service.deploy.worker.storage.PartitionFilesSorter;
import org.apache.celeborn.service.deploy.worker.storage.StorageManager;

public class MemoryPartitionFilesSorterSuiteJ {

  private final Random random = new Random();
  private MemoryFileInfo fileInfo;
  private PartitionDataWriter partitionDataWriter;
  private final UserIdentifier userIdentifier = new UserIdentifier("mock-tenantId", "mock-name");

  private static final int MAX_MAP_ID = 50;

  public long[] prepare(int mapCount) {
    long[] partitionSize = new long[MAX_MAP_ID];
    byte[] batchHeader = new byte[16];
    fileInfo = new MemoryFileInfo(userIdentifier, true, new ReduceFileMeta(8 * 1024 * 1024));

    AbstractSource source = Mockito.mock(AbstractSource.class);
    ByteBufAllocator allocator =
        NettyUtils.getSharedByteBufAllocator(new CelebornConf(), source, false);
    CompositeByteBuf buffer = allocator.compositeBuffer();
    fileInfo.setBuffer(buffer);

    Map<Integer, Integer> batchIds = new HashMap<>();

    for (int i = 0; i < mapCount; i++) {
      int mapId = random.nextInt(MAX_MAP_ID);
      int currentAttemptId = 0;
      int batchId =
          batchIds.compute(
              mapId,
              (k, v) -> {
                if (v == null) {
                  v = 0;
                } else {
                  v++;
                }
                return v;
              });
      // [63.9k, 192k + 63.9k]
      int dataSize = random.nextInt(192 * 1024) + 65525;
      byte[] mockedData = new byte[dataSize];
      Platform.putInt(batchHeader, Platform.BYTE_ARRAY_OFFSET, mapId);
      Platform.putInt(batchHeader, Platform.BYTE_ARRAY_OFFSET + 4, currentAttemptId);
      Platform.putInt(batchHeader, Platform.BYTE_ARRAY_OFFSET + 8, batchId);
      Platform.putInt(batchHeader, Platform.BYTE_ARRAY_OFFSET + 12, dataSize);
      ByteBuffer buf1 = ByteBuffer.wrap(batchHeader);
      while (buf1.hasRemaining()) {
        buffer.writeBytes(buf1);
      }
      random.nextBytes(mockedData);
      ByteBuffer buf2 = ByteBuffer.wrap(mockedData);
      while (buf2.hasRemaining()) {
        buffer.writeBytes(buf2);
      }
      partitionSize[mapId] = partitionSize[mapId] + batchHeader.length + mockedData.length;
    }
    long originFileLen = buffer.readableBytes();
    fileInfo.getReduceFileMeta().addChunkOffset(originFileLen);
    fileInfo.updateBytesFlushed((int) originFileLen);

    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.WORKER_DIRECT_MEMORY_RATIO_PAUSE_RECEIVE().key(), "0.8");
    conf.set(CelebornConf.WORKER_DIRECT_MEMORY_RATIO_PAUSE_REPLICATE().key(), "0.9");
    conf.set(CelebornConf.WORKER_DIRECT_MEMORY_RATIO_RESUME().key(), "0.5");
    conf.set(CelebornConf.WORKER_DIRECT_MEMORY_RATIO_FOR_READ_BUFFER().key(), "0.1");
    conf.set(CelebornConf.WORKER_DIRECT_MEMORY_RATIO_FOR_MEMORY_FILE_STORAGE().key(), "0.1");
    conf.set(CelebornConf.WORKER_DIRECT_MEMORY_CHECK_INTERVAL().key(), "10");
    conf.set(CelebornConf.WORKER_DIRECT_MEMORY_REPORT_INTERVAL().key(), "10");
    conf.set(CelebornConf.WORKER_READBUFFER_ALLOCATIONWAIT().key(), "10ms");

    StorageManager storageManager = Mockito.mock(StorageManager.class);
    Mockito.when(storageManager.storageBufferAllocator()).thenReturn(allocator);
    MemoryManager.reset();
    MemoryManager.initialize(conf, storageManager, null);
    partitionDataWriter = Mockito.mock(PartitionDataWriter.class);
    when(partitionDataWriter.getMemoryFileInfo()).thenAnswer(i -> fileInfo);

    return partitionSize;
  }

  private void check(int mapCount, int startMapIndex, int endMapIndex) throws IOException {
    long[] partitionSize = prepare(mapCount);
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.SHUFFLE_CHUNK_SIZE().key(), "8m");
    PartitionFilesSorter partitionFilesSorter =
        new PartitionFilesSorter(MemoryManager.instance(), conf, new WorkerSource(conf));
    FileInfo info =
        partitionFilesSorter.getSortedFileInfo(
            "application-1",
            "",
            partitionDataWriter.getMemoryFileInfo(),
            startMapIndex,
            endMapIndex);
    long totalSizeToFetch = 0;
    for (int i = startMapIndex; i < endMapIndex; i++) {
      totalSizeToFetch += partitionSize[i];
    }
    long numChunks = totalSizeToFetch / conf.shuffleChunkSize() + 1;
    Assert.assertTrue(
        0 < ((ReduceFileMeta) info.getFileMeta()).getNumChunks()
            && ((ReduceFileMeta) info.getFileMeta()).getNumChunks() <= numChunks);
    long actualTotalChunkSize =
        ((ReduceFileMeta) info.getFileMeta()).getLastChunkOffset()
            - ((ReduceFileMeta) info.getFileMeta()).getChunkOffsets().get(0);
    Assert.assertEquals(totalSizeToFetch, actualTotalChunkSize);
    // releaseMemoryBuffers nulls out its buffers, so keep local references to assert the
    // reference counts afterwards.
    CompositeByteBuf sortedBuffer = fileInfo.getSortedBuffer();
    CompositeByteBuf originBuffer = fileInfo.getBuffer();
    MemoryChunkBuffers chunkBuffers = new MemoryChunkBuffers((MemoryFileInfo) info, true);
    chunkBuffers.close();
    fileInfo.releaseMemoryBuffers();
    Assert.assertEquals(0, ((MemoryFileInfo) info).getBuffer().refCnt());
    Assert.assertEquals(0, sortedBuffer.refCnt());
    Assert.assertEquals(0, originBuffer.refCnt());
  }

  @Test
  public void testSortMemoryShuffleFile() throws IOException {
    int startMapIndex = random.nextInt(5);
    int endMapIndex = startMapIndex + random.nextInt(5) + 5;
    check(1000, startMapIndex, endMapIndex);
  }

  @Test
  public void testSortedBufferLifecycleWithMultipleTargets() throws IOException {
    prepare(1000);
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.SHUFFLE_CHUNK_SIZE().key(), "64k");
    PartitionFilesSorter partitionFilesSorter =
        new PartitionFilesSorter(MemoryManager.instance(), conf, new WorkerSource(conf));
    CompositeByteBuf originBuffer = fileInfo.getBuffer();
    int originReaderIndex = originBuffer.readerIndex();
    int originWriterIndex = originBuffer.writerIndex();
    MemoryChunkBuffers chunkBuffers1 = null;
    MemoryChunkBuffers chunkBuffers2 = null;
    ManagedBuffer inFlightChunk = null;
    boolean fileInfoReleased = false;
    boolean chunkReleased = false;
    try {
      MemoryFileInfo info1 =
          (MemoryFileInfo)
              partitionFilesSorter.getSortedFileInfo("application-1", "", fileInfo, 0, MAX_MAP_ID);
      MemoryFileInfo info2 =
          (MemoryFileInfo)
              partitionFilesSorter.getSortedFileInfo("application-1", "", fileInfo, 0, MAX_MAP_ID);
      CompositeByteBuf sortedBuffer = fileInfo.getSortedBuffer();
      CompositeByteBuf targetBuffer1 = info1.getBuffer();
      CompositeByteBuf targetBuffer2 = info2.getBuffer();
      Assert.assertTrue(sortedBuffer.numComponents() > 1);
      Assert.assertTrue(targetBuffer1.numComponents() > 1);
      Assert.assertEquals(originReaderIndex, originBuffer.readerIndex());
      Assert.assertEquals(originWriterIndex, originBuffer.writerIndex());

      chunkBuffers1 = new MemoryChunkBuffers(info1, true);
      chunkBuffers2 = new MemoryChunkBuffers(info2, true);
      Assert.assertEquals(1, targetBuffer1.refCnt());
      Assert.assertEquals(1, targetBuffer2.refCnt());
      inFlightChunk = chunkBuffers1.chunk(0, 0, Integer.MAX_VALUE);
      Assert.assertEquals(2, targetBuffer1.refCnt());

      fileInfo.releaseMemoryBuffers();
      fileInfoReleased = true;
      Assert.assertTrue(originBuffer.refCnt() > 0);
      Assert.assertTrue(sortedBuffer.refCnt() > 0);

      chunkBuffers2.close();
      Assert.assertEquals(0, targetBuffer2.refCnt());
      Assert.assertTrue(sortedBuffer.refCnt() > 0);
      chunkBuffers1.close();
      Assert.assertEquals(1, targetBuffer1.refCnt());
      Assert.assertNotNull(inFlightChunk.nioByteBuffer());

      inFlightChunk.release();
      chunkReleased = true;
      Assert.assertEquals(0, targetBuffer1.refCnt());
      Assert.assertEquals(0, sortedBuffer.refCnt());
      Assert.assertEquals(0, originBuffer.refCnt());
    } finally {
      if (chunkBuffers1 != null) {
        chunkBuffers1.close();
      }
      if (chunkBuffers2 != null) {
        chunkBuffers2.close();
      }
      if (!fileInfoReleased) {
        fileInfo.releaseMemoryBuffers();
      }
      if (inFlightChunk != null && !chunkReleased) {
        inFlightChunk.release();
      }
    }
  }

  @Test
  public void testReleaseMemoryBuffersWaitsForSortLock() throws Exception {
    prepare(100);
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.SHUFFLE_CHUNK_SIZE().key(), "8m");
    PartitionFilesSorter partitionFilesSorter =
        new PartitionFilesSorter(MemoryManager.instance(), conf, new WorkerSource(conf));
    MemoryFileInfo sortedInfo =
        (MemoryFileInfo)
            partitionFilesSorter.getSortedFileInfo("application-1", "", fileInfo, 0, MAX_MAP_ID);
    CompositeByteBuf sortedBuffer = fileInfo.getSortedBuffer();
    CompositeByteBuf originBuffer = fileInfo.getBuffer();
    // Drop the temporary sorted target's references so the only remaining references are
    // the ones owned by the file itself.
    new MemoryChunkBuffers(sortedInfo, true).close();
    Assert.assertEquals(1, sortedBuffer.refCnt());

    Object sortLock = ((ReduceFileMeta) fileInfo.getFileMeta()).getSorted();
    Thread cleanup = new Thread(fileInfo::releaseMemoryBuffers);
    try {
      synchronized (sortLock) {
        cleanup.start();
        // While a sort holds the lock, cleanup must not release anything underneath it.
        cleanup.join(500);
        Assert.assertTrue(
            "releaseMemoryBuffers should block while the sort lock is held", cleanup.isAlive());
        Assert.assertTrue(sortedBuffer.refCnt() > 0);
        Assert.assertTrue(originBuffer.refCnt() > 0);
      }
      cleanup.join(5000);
      Assert.assertFalse(cleanup.isAlive());
      Assert.assertEquals(0, sortedBuffer.refCnt());
      Assert.assertEquals(0, originBuffer.refCnt());
      Assert.assertNull(fileInfo.getSortedBuffer());
      Assert.assertNull(fileInfo.getBuffer());
      // Releasing an already cleaned-up file must be a no-op.
      fileInfo.releaseMemoryBuffers();
    } finally {
      cleanup.join(5000);
    }
  }

  @Test
  public void testGetSortedFileInfoAfterCleanupFailsCleanly() throws IOException {
    prepare(100);
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.SHUFFLE_CHUNK_SIZE().key(), "8m");
    PartitionFilesSorter partitionFilesSorter =
        new PartitionFilesSorter(MemoryManager.instance(), conf, new WorkerSource(conf));
    fileInfo.releaseMemoryBuffers();
    try {
      partitionFilesSorter.getSortedFileInfo("application-1", "", fileInfo, 0, MAX_MAP_ID);
      Assert.fail("Expected getSortedFileInfo to fail after the file was cleaned up");
    } catch (IllegalStateException e) {
      // expected: the sorted read observes the cleaned-up state instead of touching
      // freed memory or leaking the sorted buffer.
    }
  }

  @Test
  public void testReleaseMemoryBuffersWithMapFileMeta() {
    prepare(1);
    CompositeByteBuf originBuffer = fileInfo.getBuffer();
    int bufferSize = originBuffer.writerIndex();
    fileInfo.replaceFileMeta(new MapFileMeta(32 * 1024, 10));

    Assert.assertEquals(bufferSize, fileInfo.releaseMemoryBuffers());
    Assert.assertEquals(0, originBuffer.refCnt());
    Assert.assertNull(fileInfo.getBuffer());
    fileInfo.releaseMemoryBuffers();
  }

  @Test
  public void testSharedBufferLifecycle() throws IOException {
    prepare(1);
    CompositeByteBuf originBuffer = fileInfo.getBuffer();
    MemoryChunkBuffers chunkBuffers = null;
    ManagedBuffer inFlightChunk = null;
    boolean fileInfoReleased = false;
    boolean chunkReleased = false;
    try {
      chunkBuffers = new MemoryChunkBuffers(fileInfo, false);
      Assert.assertEquals(2, originBuffer.refCnt());
      inFlightChunk = chunkBuffers.chunk(0, 0, Integer.MAX_VALUE);
      Assert.assertEquals(3, originBuffer.refCnt());

      fileInfo.releaseMemoryBuffers();
      fileInfoReleased = true;
      Assert.assertEquals(2, originBuffer.refCnt());
      chunkBuffers.close();
      Assert.assertEquals(1, originBuffer.refCnt());
      chunkBuffers.close();
      Assert.assertEquals(1, originBuffer.refCnt());
      Assert.assertNotNull(inFlightChunk.nioByteBuffer());

      inFlightChunk.release();
      chunkReleased = true;
      Assert.assertEquals(0, originBuffer.refCnt());
    } finally {
      if (chunkBuffers != null) {
        chunkBuffers.close();
      }
      if (!fileInfoReleased) {
        fileInfo.releaseMemoryBuffers();
      }
      if (inFlightChunk != null && !chunkReleased) {
        inFlightChunk.release();
      }
    }
  }
}
