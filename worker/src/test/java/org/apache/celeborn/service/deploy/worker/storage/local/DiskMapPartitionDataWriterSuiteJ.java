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

package org.apache.celeborn.service.deploy.worker.storage.local;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import scala.Function0;
import scala.collection.mutable.ListBuffer;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.exception.AlreadyClosedException;
import org.apache.celeborn.common.identity.UserIdentifier;
import org.apache.celeborn.common.network.util.NettyUtils;
import org.apache.celeborn.common.network.util.TransportConf;
import org.apache.celeborn.common.protocol.*;
import org.apache.celeborn.common.util.JavaUtils;
import org.apache.celeborn.common.util.Utils;
import org.apache.celeborn.service.deploy.worker.WorkerSource;
import org.apache.celeborn.service.deploy.worker.memory.MemoryManager;
import org.apache.celeborn.service.deploy.worker.storage.*;

public class DiskMapPartitionDataWriterSuiteJ {

  private static final Logger LOG = LoggerFactory.getLogger(DiskMapPartitionDataWriterSuiteJ.class);

  private static final CelebornConf CONF = new CelebornConf();
  public static final Long SPLIT_THRESHOLD = 256 * 1024 * 1024L;
  public static final PartitionSplitMode splitMode = PartitionSplitMode.HARD;

  private static File tempDir = null;
  private static LocalFlusher localFlusher = null;
  private static WorkerSource source = null;

  private final UserIdentifier userIdentifier = new UserIdentifier("mock-tenantId", "mock-name");
  private static StoragePolicy storagePolicy;

  private static final int NUM_SUBPARTITIONS = 2;
  private static final int INDEX_ENTRY_BYTES = 2 * Long.BYTES;
  private static final int TEST_INDEX_BUFFER_BYTES = 4096;
  private static final long ASYNC_TIMEOUT_SECONDS = 10;

  @BeforeClass
  public static void beforeAll() {
    tempDir =
        Utils.createTempDir(
            System.getProperty("java.io.tmpdir"), "celeborn" + System.currentTimeMillis());

    source = Mockito.mock(WorkerSource.class);
    storagePolicy = Mockito.mock(StoragePolicy.class);
    Mockito.doAnswer(
            invocationOnMock -> {
              Function0<?> function = (Function0<?>) invocationOnMock.getArguments()[2];
              return function.apply();
            })
        .when(source)
        .sample(Mockito.anyString(), Mockito.anyString(), Mockito.any(Function0.class));

    ListBuffer<File> dirs = new ListBuffer<>();
    dirs.$plus$eq(tempDir);
    localFlusher =
        new LocalFlusher(
            source,
            DeviceMonitor$.MODULE$.EmptyMonitor(),
            1,
            NettyUtils.getByteBufAllocator(new TransportConf("test", CONF), null, true),
            256,
            "disk1",
            StorageInfo.Type.HDD,
            null,
            CONF.workerFlusherBufferSize());

    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.WORKER_DIRECT_MEMORY_RATIO_PAUSE_RECEIVE().key(), "0.8");
    conf.set(CelebornConf.WORKER_DIRECT_MEMORY_RATIO_PAUSE_REPLICATE().key(), "0.9");
    conf.set(CelebornConf.WORKER_DIRECT_MEMORY_RATIO_RESUME().key(), "0.5");
    conf.set(CelebornConf.WORKER_PARTITION_SORTER_DIRECT_MEMORY_RATIO_THRESHOLD().key(), "0.6");
    conf.set(CelebornConf.WORKER_DIRECT_MEMORY_RATIO_FOR_READ_BUFFER().key(), "0.1");
    conf.set(CelebornConf.WORKER_DIRECT_MEMORY_RATIO_FOR_MEMORY_FILE_STORAGE().key(), "0.1");
    conf.set(CelebornConf.WORKER_DIRECT_MEMORY_CHECK_INTERVAL().key(), "10");
    conf.set(CelebornConf.WORKER_DIRECT_MEMORY_REPORT_INTERVAL().key(), "10");
    conf.set(CelebornConf.WORKER_READBUFFER_ALLOCATIONWAIT().key(), "10ms");
    MemoryManager.initialize(conf);
  }

  @AfterClass
  public static void afterAll() {
    if (tempDir != null) {
      try {
        JavaUtils.deleteRecursively(tempDir);
        tempDir = null;
      } catch (IOException e) {
        LOG.error("Failed to delete temp dir.", e);
      }
    }
  }

  @Test
  public void testShouldLogHardSplitOnlyOnce() throws IOException {
    PartitionDataWriterContext context =
        new PartitionDataWriterContext(
            SPLIT_THRESHOLD,
            splitMode,
            false,
            new PartitionLocation(
                1, 0, "host", 1111, 1112, 1113, 1114, PartitionLocation.Mode.PRIMARY, null),
            "app1-1",
            1,
            userIdentifier,
            PartitionType.MAP,
            false,
            false);
    PartitionDataWriter fileWriter =
        new PartitionDataWriter(
            PartitionDataWriterSuiteUtils.prepareDiskFileTestEnvironment(
                tempDir, userIdentifier, localFlusher, false, CONF, storagePolicy, context),
            source,
            CONF,
            DeviceMonitor$.MODULE$.EmptyMonitor(),
            context);
    try {
      assertEquals(
          1,
          IntStream.range(0, 100).parallel().filter(i -> fileWriter.shouldLogHardSplit()).count());
    } finally {
      fileWriter.close();
    }
  }

  @Test
  public void testMultiThreadWrite() throws IOException {
    PartitionLocation partitionLocation = Mockito.mock(PartitionLocation.class);
    PartitionDataWriterContext context =
        new PartitionDataWriterContext(
            SPLIT_THRESHOLD,
            splitMode,
            false,
            partitionLocation,
            "app1",
            1,
            userIdentifier,
            PartitionType.MAP,
            false,
            false);
    PartitionDataWriter fileWriter =
        new PartitionDataWriter(
            PartitionDataWriterSuiteUtils.prepareDiskFileTestEnvironment(
                tempDir, userIdentifier, localFlusher, false, CONF, storagePolicy, context),
            source,
            CONF,
            DeviceMonitor$.MODULE$.EmptyMonitor(),
            context);
    fileWriter.handleEvents(
        PbPushDataHandShake.newBuilder().setNumPartitions(2).setBufferSize(32).build());
    fileWriter.handleEvents(
        PbRegionStart.newBuilder().setCurrentRegionIndex(0).setIsBroadcast(false).build());
    byte[] partData0 = generateData(0);
    byte[] partData1 = generateData(1);
    AtomicLong length = new AtomicLong(0);
    try {
      fileWriter.write(Unpooled.wrappedBuffer(partData0));
      length.addAndGet(partData0.length);
      fileWriter.write(Unpooled.wrappedBuffer(partData1));
      length.addAndGet(partData1.length);

      fileWriter.handleEvents(PbRegionFinish.newBuilder().build());
    } catch (IOException e) {
      LOG.error("Failed to write buffer.", e);
    }
    long bytesWritten = fileWriter.close();

    assertEquals(length.get(), bytesWritten);
    assertEquals(new File(fileWriter.getFilePath()).length(), bytesWritten);
  }

  @Test
  public void testCloseWaitsForRegionFinishBeforeClosingIndex() throws Exception {
    assertRegionFinishWithLifecycle(false);
  }

  @Test
  public void testDestroyDoesNotDeadlockWithRegionFinish() throws Exception {
    assertRegionFinishWithLifecycle(true);
  }

  @Test
  public void testRegionFinishAfterCloseThrowsAlreadyClosedException() throws Exception {
    assertLateRegionFinishRejected(false);
  }

  @Test
  public void testRegionFinishAfterDestroyThrowsAlreadyClosedException() throws Exception {
    assertLateRegionFinishRejected(true);
  }

  private void assertRegionFinishWithLifecycle(boolean destroy) throws Exception {
    PartitionDataWriter writer = newMapWriter();
    ExecutorService executor = Executors.newFixedThreadPool(2);
    CountDownLatch firstPutLong = new CountDownLatch(1);
    CountDownLatch resumeRegionFinish = new CountDownLatch(1);
    CountDownLatch lifecycleStarted = new CountDownLatch(1);
    CountDownLatch lifecycleReturned = new CountDownLatch(1);
    AtomicBoolean eventHoldsWriterMonitor = new AtomicBoolean(false);
    AtomicInteger putLongCalls = new AtomicInteger(0);
    try {
      int[] partitionLengths = writeSmallRegion(writer);
      MapPartitionMetaHandler metaHandler = (MapPartitionMetaHandler) writer.getMetaHandler();
      FileChannel indexChannel = metaHandler.indexChannel();
      File indexFile = new File(writer.getDiskFileInfo().getIndexPath());
      assertNotNull(indexChannel);

      // A heap buffer avoids spying on JDK-specific direct-buffer implementations. Inject it via
      // the existing Scala accessor; the writer and its regionFinish logic remain the real ones.
      ByteBuffer indexBuffer =
          Mockito.spy(ByteBuffer.allocate(TEST_INDEX_BUFFER_BYTES).order(ByteOrder.BIG_ENDIAN));
      metaHandler.indexBuffer_$eq(indexBuffer);
      Mockito.doAnswer(
              invocation -> {
                Object result = invocation.callRealMethod();
                if (putLongCalls.getAndIncrement() == 0) {
                  eventHoldsWriterMonitor.set(Thread.holdsLock(writer));
                  firstPutLong.countDown();
                  if (!resumeRegionFinish.await(ASYNC_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                    throw new AssertionError("Timed out waiting to resume REGION_FINISH");
                  }
                }
                return result;
              })
          .when(indexBuffer)
          .putLong(Mockito.anyLong());

      Future<?> regionFinishFuture =
          executor.submit(
              () -> {
                writer.handleEvents(PbRegionFinish.newBuilder().build());
                return null;
              });
      assertTrue(
          "REGION_FINISH did not reach its first putLong",
          firstPutLong.await(ASYNC_TIMEOUT_SECONDS, TimeUnit.SECONDS));
      // Event handling must not hold the writer monitor, so destroy/cleanFile on that monitor never
      // deadlocks behind a regionFinish that is writing the index.
      assertFalse("REGION_FINISH must not hold writer monitor", eventHoldsWriterMonitor.get());

      Future<?> lifecycleFuture =
          executor.submit(
              () -> {
                lifecycleStarted.countDown();
                try {
                  if (destroy) {
                    writer.destroy(new IOException("destroy during REGION_FINISH"));
                  } else {
                    writer.close();
                  }
                } finally {
                  lifecycleReturned.countDown();
                }
              });
      assertTrue(
          "close/destroy was not started",
          lifecycleStarted.await(ASYNC_TIMEOUT_SECONDS, TimeUnit.SECONDS));

      if (destroy) {
        // destroy does not take closeLock: LocalFileReservation tracks in-flight index writes and
        // beforeDestroy closes the (idle here) index channel while regionFinish is still computing.
        assertTrue(
            "destroy should not block behind an in-progress REGION_FINISH",
            lifecycleReturned.await(ASYNC_TIMEOUT_SECONDS, TimeUnit.SECONDS));
      } else {
        // Final close holds closeLock, so it cannot flush/close/commit a partial index while
        // regionFinish is mid-write.
        assertFalse(
            "close returned before REGION_FINISH completed",
            lifecycleReturned.await(500, TimeUnit.MILLISECONDS));
      }
      resumeRegionFinish.countDown();

      regionFinishFuture.get(ASYNC_TIMEOUT_SECONDS, TimeUnit.SECONDS);
      lifecycleFuture.get(ASYNC_TIMEOUT_SECONDS, TimeUnit.SECONDS);

      assertEquals(2 * NUM_SUBPARTITIONS, putLongCalls.get());
      assertTrue(writer.isClosed());
      assertFalse("index channel should be closed", indexChannel.isOpen());
      if (destroy) {
        assertEquals(2 * INDEX_ENTRY_BYTES, indexBuffer.position());
        ByteBuffer completedIndex = indexBuffer.duplicate();
        completedIndex.order(ByteOrder.BIG_ENDIAN);
        completedIndex.flip();
        assertRegionIndex(completedIndex, partitionLengths);
        assertFalse(indexFile.exists());
      } else {
        assertRegionIndex(readIndexFile(indexFile), partitionLengths);
      }
    } finally {
      resumeRegionFinish.countDown();
      destroyQuietly(writer);
      executor.shutdownNow();
      try {
        if (!executor.awaitTermination(ASYNC_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
          LOG.warn("Timed out shutting down REGION_FINISH test executor");
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private void assertLateRegionFinishRejected(boolean destroy) throws Exception {
    PartitionDataWriter writer = newMapWriter();
    try {
      int[] partitionLengths = writeSmallRegion(writer);
      writer.handleEvents(PbRegionFinish.newBuilder().build());
      MapPartitionMetaHandler metaHandler = (MapPartitionMetaHandler) writer.getMetaHandler();
      FileChannel indexChannel = metaHandler.indexChannel();
      File indexFile = new File(writer.getDiskFileInfo().getIndexPath());
      assertNotNull(indexChannel);

      if (destroy) {
        writer.destroy(new IOException("destroy before late REGION_FINISH"));
        assertFalse(indexFile.exists());
      } else {
        writer.close();
        assertRegionIndex(readIndexFile(indexFile), partitionLengths);
      }
      assertFalse("index channel should be closed", indexChannel.isOpen());

      assertThrows(
          AlreadyClosedException.class,
          () -> writer.handleEvents(PbRegionFinish.newBuilder().build()));
    } finally {
      destroyQuietly(writer);
    }
  }

  private PartitionDataWriter newMapWriter() throws IOException {
    PartitionDataWriterContext context =
        new PartitionDataWriterContext(
            SPLIT_THRESHOLD,
            splitMode,
            false,
            new PartitionLocation(
                1, 0, "host", 1111, 1112, 1113, 1114, PartitionLocation.Mode.PRIMARY, null),
            "app-index-concurrency",
            1,
            userIdentifier,
            PartitionType.MAP,
            false,
            false);
    return new PartitionDataWriter(
        PartitionDataWriterSuiteUtils.prepareDiskFileTestEnvironment(
            tempDir, userIdentifier, localFlusher, false, CONF, storagePolicy, context),
        source,
        CONF,
        DeviceMonitor$.MODULE$.EmptyMonitor(),
        context);
  }

  private int[] writeSmallRegion(PartitionDataWriter writer) throws IOException {
    writer.handleEvents(
        PbPushDataHandShake.newBuilder()
            .setNumPartitions(NUM_SUBPARTITIONS)
            .setBufferSize(32)
            .build());
    writer.handleEvents(
        PbRegionStart.newBuilder().setCurrentRegionIndex(0).setIsBroadcast(false).build());
    byte[] partition0 = smallMapData(0, 4);
    byte[] partition1 = smallMapData(1, 8);
    writeBuffer(writer, partition0);
    writeBuffer(writer, partition1);
    return new int[] {partition0.length, partition1.length};
  }

  private void writeBuffer(PartitionDataWriter writer, byte[] data) throws IOException {
    ByteBuf buffer = Unpooled.wrappedBuffer(data);
    try {
      assertTrue(writer.tryIncrementPendingWrites());
      writer.write(buffer);
    } finally {
      buffer.release();
    }
  }

  private byte[] smallMapData(int partitionId, int payloadLength) {
    byte[] data = new byte[16 + payloadLength];
    ByteBuffer header = ByteBuffer.wrap(data).order(ByteOrder.BIG_ENDIAN);
    header.putInt(0, partitionId);
    header.putInt(4, 0);
    header.putInt(8, 0);
    header.putInt(12, data.length);
    for (int i = 16; i < data.length; i++) {
      data[i] = (byte) (partitionId + 1);
    }
    return data;
  }

  private ByteBuffer readIndexFile(File indexFile) throws IOException {
    byte[] bytes = Files.readAllBytes(indexFile.toPath());
    assertEquals(2 * INDEX_ENTRY_BYTES, bytes.length);
    return ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
  }

  private void assertRegionIndex(ByteBuffer index, int[] partitionLengths) {
    assertEquals(0L, index.getLong());
    assertEquals(partitionLengths[0], index.getLong());
    assertEquals(partitionLengths[0], index.getLong());
    assertEquals(partitionLengths[1], index.getLong());
    assertFalse(index.hasRemaining());
  }

  private void destroyQuietly(PartitionDataWriter writer) {
    try {
      writer.destroy(new IOException("test cleanup"));
    } catch (RuntimeException e) {
      LOG.warn("Failed to clean up test writer", e);
    }
  }

  private byte[] generateData(int partitionId) {
    ThreadLocalRandom rand = ThreadLocalRandom.current();
    byte[] hello = "hello, world".getBytes(StandardCharsets.UTF_8);
    int headerLength = 16;
    int tempLen = rand.nextInt(256 * 1024) + 128 * 1024 - headerLength;
    int len = (int) (Math.ceil(1.0 * tempLen / hello.length) * hello.length) + headerLength;

    byte[] data = new byte[len];
    ByteBuffer byteBuffer = ByteBuffer.wrap(data).order(ByteOrder.BIG_ENDIAN);
    byteBuffer.putInt(0, partitionId);
    byteBuffer.putInt(4, 0);
    byteBuffer.putInt(8, rand.nextInt());
    byteBuffer.putInt(12, len);

    for (int i = headerLength; i < len; i += hello.length) {
      System.arraycopy(hello, 0, data, i, hello.length);
    }
    return data;
  }
}
