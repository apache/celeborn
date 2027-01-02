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

package org.apache.celeborn.service.deploy.worker;

import static org.apache.celeborn.common.util.JavaUtils.getLocalHost;
import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import com.google.common.base.Throwables;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.embedded.EmbeddedChannel;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.identity.UserIdentifier;
import org.apache.celeborn.common.meta.DiskFileInfo;
import org.apache.celeborn.common.meta.FileInfo;
import org.apache.celeborn.common.meta.MemoryFileInfo;
import org.apache.celeborn.common.meta.ReduceFileMeta;
import org.apache.celeborn.common.network.TransportContext;
import org.apache.celeborn.common.network.buffer.ManagedBuffer;
import org.apache.celeborn.common.network.buffer.NioManagedBuffer;
import org.apache.celeborn.common.network.client.ChunkReceivedCallback;
import org.apache.celeborn.common.network.client.RpcResponseCallback;
import org.apache.celeborn.common.network.client.TransportClient;
import org.apache.celeborn.common.network.client.TransportClientFactory;
import org.apache.celeborn.common.network.client.TransportResponseHandler;
import org.apache.celeborn.common.network.protocol.ChunkFetchFailure;
import org.apache.celeborn.common.network.protocol.ChunkFetchRequest;
import org.apache.celeborn.common.network.protocol.ChunkFetchSuccess;
import org.apache.celeborn.common.network.protocol.Message;
import org.apache.celeborn.common.network.protocol.OpenStream;
import org.apache.celeborn.common.network.protocol.OpenStreamWithCredit;
import org.apache.celeborn.common.network.protocol.RpcFailure;
import org.apache.celeborn.common.network.protocol.RpcRequest;
import org.apache.celeborn.common.network.protocol.RpcResponse;
import org.apache.celeborn.common.network.protocol.StreamChunkSlice;
import org.apache.celeborn.common.network.protocol.StreamHandle;
import org.apache.celeborn.common.network.protocol.TransportMessage;
import org.apache.celeborn.common.network.server.TransportRequestHandler;
import org.apache.celeborn.common.network.server.TransportServer;
import org.apache.celeborn.common.network.ssl.SslSampleConfigs;
import org.apache.celeborn.common.network.util.TransportConf;
import org.apache.celeborn.common.protocol.MessageType;
import org.apache.celeborn.common.protocol.PbBufferStreamEnd;
import org.apache.celeborn.common.protocol.PbChunkFetchRequest;
import org.apache.celeborn.common.protocol.PbOpenStream;
import org.apache.celeborn.common.protocol.PbOpenStreamList;
import org.apache.celeborn.common.protocol.PbOpenStreamListResponse;
import org.apache.celeborn.common.protocol.PbStreamChunkSlice;
import org.apache.celeborn.common.protocol.PbStreamHandler;
import org.apache.celeborn.common.protocol.PbStreamHandlerOpt;
import org.apache.celeborn.common.protocol.StorageInfo;
import org.apache.celeborn.common.protocol.StreamType;
import org.apache.celeborn.common.protocol.TransportModuleConstants;
import org.apache.celeborn.common.protocol.message.StatusCode;
import org.apache.celeborn.common.unsafe.Platform;
import org.apache.celeborn.common.util.CelebornExitKind;
import org.apache.celeborn.common.util.JavaUtils;
import org.apache.celeborn.common.util.Utils;
import org.apache.celeborn.service.deploy.worker.memory.MemoryManager;
import org.apache.celeborn.service.deploy.worker.storage.PartitionFilesSorter;
import org.apache.celeborn.service.deploy.worker.storage.StorageManager;

public class FetchHandlerSuiteJ {

  private static final Logger LOG = LoggerFactory.getLogger(FetchHandlerSuiteJ.class);

  private static final CelebornConf conf = new CelebornConf();

  private static final Random random = new Random();

  private static final UserIdentifier userIdentifier =
      new UserIdentifier("mock-tenantId", "mock-name");
  private static final int MAX_MAP_ID = 50;
  private static final int DATA_SIZE_PER_BATCH = 256 * 1024 - 16; // 256k - 16byte

  private static final Map<StorageInfo.Type, String> DFS_ROOTS =
      new EnumMap<>(StorageInfo.Type.class);

  static {
    DFS_ROOTS.put(StorageInfo.Type.HDFS, "hdfs://localhost");
    DFS_ROOTS.put(StorageInfo.Type.S3, "s3a://bucket");
    DFS_ROOTS.put(StorageInfo.Type.OSS, "oss://bucket");
  }

  /** Stands in for every DFS type, and keeps a file on local disk at the path of its URI. */
  private static class LocalDfs extends RawLocalFileSystem {
    @Override
    protected void checkPath(org.apache.hadoop.fs.Path path) {}
  }

  private static final FileSystem dfs = new LocalDfs();
  private static Map<StorageInfo.Type, FileSystem> hadoopFsBefore;

  public FileInfo prepare(int batchCountPerMap) throws IOException {
    byte[] batchHeader = new byte[16];
    File shuffleFile = File.createTempFile("celeborn", UUID.randomUUID().toString());

    DiskFileInfo fileInfo = new DiskFileInfo(shuffleFile, userIdentifier, conf);
    FileOutputStream fileOutputStream = new FileOutputStream(shuffleFile);
    FileChannel channel = fileOutputStream.getChannel();
    Map<Integer, Integer> batchIds = new HashMap<>();
    ArrayList<Integer> mapIds = generateMapIds(batchCountPerMap);

    for (int mapId : mapIds) {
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
      byte[] mockedData = new byte[DATA_SIZE_PER_BATCH];
      Platform.putInt(batchHeader, Platform.BYTE_ARRAY_OFFSET, mapId);
      Platform.putInt(batchHeader, Platform.BYTE_ARRAY_OFFSET + 4, currentAttemptId);
      Platform.putInt(batchHeader, Platform.BYTE_ARRAY_OFFSET + 8, batchId);
      Platform.putInt(batchHeader, Platform.BYTE_ARRAY_OFFSET + 12, DATA_SIZE_PER_BATCH);
      ByteBuffer buf1 = ByteBuffer.wrap(batchHeader);
      while (buf1.hasRemaining()) {
        channel.write(buf1);
      }
      random.nextBytes(mockedData);
      ByteBuffer buf2 = ByteBuffer.wrap(mockedData);
      while (buf2.hasRemaining()) {
        channel.write(buf2);
      }
    }
    long originFileLen = channel.size();
    // update original fileInfo chunk offsets
    for (long offset = conf.shuffleChunkSize();
        offset <= originFileLen;
        offset += conf.shuffleChunkSize()) {
      (fileInfo.getReduceFileMeta()).addChunkOffset(offset);
    }
    // update sorted fileInfo chunk offsets
    fileInfo.updateBytesFlushed(originFileLen);
    return fileInfo;
  }

  public void cleanup(FileInfo fileInfo) throws IOException {
    if (fileInfo != null) {
      // origin file
      JavaUtils.deleteRecursively(((DiskFileInfo) fileInfo).getFile());
      // sorted file
      JavaUtils.deleteRecursively(
          new File(((DiskFileInfo) fileInfo).getFile().getPath() + ".sorted"));
      // index file
      JavaUtils.deleteRecursively(
          new File(((DiskFileInfo) fileInfo).getFile().getPath() + ".index"));
    }
  }

  @BeforeClass
  public static void beforeAll() throws IOException {
    MemoryManager.initialize(conf);
    dfs.initialize(URI.create("file:///"), new Configuration());
    hadoopFsBefore = StorageManager.hadoopFs();
    StorageManager.hadoopFs_$eq(
        DFS_ROOTS.keySet().stream().collect(Collectors.toMap(type -> type, type -> dfs)));
  }

  @AfterClass
  public static void afterAll() {
    StorageManager.hadoopFs_$eq(hadoopFsBefore);
    MemoryManager.reset();
  }

  @Test
  public void testFetchOriginFile() throws IOException {
    FileInfo fileInfo = null;
    try {
      // total write: 32 * 50 * 256k = 400m
      fileInfo = prepare(32);
      EmbeddedChannel channel = new EmbeddedChannel();
      TransportClient client = new TransportClient(channel, mock(TransportResponseHandler.class));
      FetchHandler fetchHandler = mockFetchHandler(fileInfo);

      PbStreamHandler streamHandler =
          openStreamAndCheck(client, channel, fetchHandler, 0, Integer.MAX_VALUE);

      fetchChunkAndCheck(client, channel, fetchHandler, streamHandler);
    } finally {
      cleanup(fileInfo);
    }
  }

  @Test
  public void testFetchSortFile() throws IOException {
    FileInfo fileInfo = null;
    try {
      // total write size: 32 * 50 * 256k = 400m
      fileInfo = prepare(32);
      EmbeddedChannel channel = new EmbeddedChannel();
      TransportClient client = new TransportClient(channel, mock(TransportResponseHandler.class));
      FetchHandler fetchHandler = mockFetchHandler(fileInfo);

      PbStreamHandler streamHandler = openStreamAndCheck(client, channel, fetchHandler, 5, 10);

      fetchChunkAndCheck(client, channel, fetchHandler, streamHandler);
    } finally {
      cleanup(fileInfo);
    }
  }

  @Test
  public void testFetchChunkOfStreamWithoutBuffersFails() throws IOException {
    FileInfo fileInfo = prepare(1);
    EmbeddedChannel channel = new EmbeddedChannel();
    TransportClient client = new TransportClient(channel, mock(TransportResponseHandler.class));
    FetchHandler fetchHandler = mockFetchHandler(fileInfo);
    try {
      ByteBuffer openStream =
          new TransportMessage(
                  MessageType.OPEN_STREAM,
                  PbOpenStream.newBuilder()
                      .setShuffleKey(shuffleKey)
                      .setFileName(fileName)
                      .setEndIndex(Integer.MAX_VALUE)
                      .setReadLocalShuffle(true)
                      .build()
                      .toByteArray())
              .toByteBuffer();
      fetchHandler.receive(
          client,
          new RpcRequest(dummyRequestId, new NioManagedBuffer(openStream)),
          createRpcResponseCallback(channel));
      RpcResponse opened = channel.readOutbound();
      PbStreamHandler streamHandler =
          TransportMessage.fromByteBuffer(opened.body().nioByteBuffer()).getParsedPayload();

      StreamChunkSlice chunk = new StreamChunkSlice(streamHandler.getStreamId(), 0);
      fetchHandler.receive(client, new ChunkFetchRequest(chunk));
      ChunkFetchFailure failure = channel.readOutbound();
      assertEquals(chunk, failure.streamChunkSlice);
      assertTrue(failure.errorString, failure.errorString.contains("no chunks"));
    } finally {
      fetchHandler.partitionsSorter().close(CelebornExitKind.WORKER_DECOMMISSION());
      channel.finishAndReleaseAll();
      cleanup(fileInfo);
    }
  }

  @Test
  public void rejectedLocalReadDoesNotPinTheOriginalFile() throws IOException {
    Path root = Files.createTempDirectory("local-open");
    Path file = Files.createDirectories(root.resolve("dummyShuffleKey/123")).resolve(fileName);
    Files.createSymbolicLink(file, Files.createFile(root.resolve("other")));
    DiskFileInfo info = new DiskFileInfo(file.toFile(), userIdentifier, conf);
    info.setLocalStorageRoot(root);
    EmbeddedChannel channel = new EmbeddedChannel();
    FetchHandler handler = mockFetchHandler(info);
    try {
      TransportClient client = new TransportClient(channel, mock(TransportResponseHandler.class));
      PbOpenStream request =
          PbOpenStream.newBuilder()
              .setShuffleKey(shuffleKey)
              .setFileName(fileName)
              .setEndIndex(Integer.MAX_VALUE)
              .setReadLocalShuffle(true)
              .build();
      ByteBuffer body =
          new TransportMessage(MessageType.OPEN_STREAM, request.toByteArray()).toByteBuffer();
      handler.receive(
          client,
          new RpcRequest(dummyRequestId, new NioManagedBuffer(body)),
          createRpcResponseCallback(channel));
      assertTrue(channel.readOutbound() instanceof RpcFailure);
      assertTrue(info.isStreamsEmpty());
    } finally {
      handler.partitionsSorter().close(CelebornExitKind.WORKER_DECOMMISSION());
      channel.finishAndReleaseAll();
      JavaUtils.deleteRecursively(root.toFile());
    }
  }

  @Test
  public void testTruncatedOpenStreamReturnsRpcFailure() {
    ByteBuffer request =
        new TransportMessage(
                MessageType.OPEN_STREAM,
                PbOpenStream.newBuilder()
                    .setShuffleKey(shuffleKey)
                    .setFileName(fileName)
                    .build()
                    .toByteArray())
            .toByteBuffer();
    request.limit(request.limit() - 1);
    assertOpenStreamRpcFailure(request, "Invalid payload length");
  }

  @Test
  public void testTruncatedLegacyOpenStreamReturnsRpcFailure() {
    ByteBuffer open = new OpenStream(shuffleKey, fileName, 0, 1).toByteBuffer();
    ByteBuffer credit = new OpenStreamWithCredit(shuffleKey, fileName, 0, 1, 1).toByteBuffer();
    // Both inputs end during the file name, before the trailing index and credit fields.
    open.limit(open.limit() - 2 * Integer.BYTES - 1);
    credit.limit(credit.limit() - 3 * Integer.BYTES - 1);
    assertOpenStreamRpcFailure(open, "Invalid encoded length");
    assertOpenStreamRpcFailure(credit, "Invalid encoded length");
  }

  private void assertOpenStreamRpcFailure(ByteBuffer request, String error) {
    EmbeddedChannel channel = new EmbeddedChannel();
    try {
      TransportClient client = new TransportClient(channel, mock(TransportResponseHandler.class));
      FetchHandler fetchHandler = mockFetchHandler(null);
      doReturn(true).when(fetchHandler).checkRegistered();
      new TransportRequestHandler(channel, client, fetchHandler)
          .handle(new RpcRequest(dummyRequestId, new NioManagedBuffer(request)));

      RpcFailure failure = channel.readOutbound();
      assertNotNull(failure);
      assertEquals(dummyRequestId, failure.requestId);
      assertTrue(failure.errorString.contains(error));
      assertNull(channel.readOutbound());
    } finally {
      channel.finishAndReleaseAll();
    }
  }

  @Test
  public void testLegacyOpenStream() throws IOException {
    FileInfo fileInfo = null;
    try {
      // total write size: 32 * 50 * 256k = 400m
      fileInfo = prepare(32);
      EmbeddedChannel channel = new EmbeddedChannel();
      TransportClient client = new TransportClient(channel, mock(TransportResponseHandler.class));
      FetchHandler fetchHandler = mockFetchHandler(fileInfo);

      legacyOpenStreamAndCheck(client, channel, fetchHandler, 0, Integer.MAX_VALUE);

    } finally {
      cleanup(fileInfo);
    }
  }

  @Test
  public void testWorkerReadSortFileOnceOriginalFileBeDeleted() throws IOException {
    FileInfo fileInfo = null;
    try {
      // total write size: 32 * 50 * 256k = 400m
      fileInfo = prepare(32);
      EmbeddedChannel channel = new EmbeddedChannel();
      TransportClient client = new TransportClient(channel, mock(TransportResponseHandler.class));
      FetchHandler fetchHandler = mockFetchHandler(fileInfo);

      PbStreamHandler rangeReadStreamHandler =
          openStreamAndCheck(client, channel, fetchHandler, 5, 10);
      checkOriginFileBeDeleted(fileInfo);
      PbStreamHandler nonRangeReadStreamHandler =
          openStreamAndCheck(client, channel, fetchHandler, 0, Integer.MAX_VALUE);
      fetchChunkAndCheck(client, channel, fetchHandler, nonRangeReadStreamHandler);
      fetchChunkAndCheck(client, channel, fetchHandler, rangeReadStreamHandler);
    } finally {
      cleanup(fileInfo);
    }
  }

  @Test
  public void testLocalReadSortFileOnceOriginalFileBeDeleted() throws IOException {
    FileInfo fileInfo = null;
    try {
      // total write size: 32 * 50 * 256k = 400m
      fileInfo = prepare(32);
      EmbeddedChannel channel = new EmbeddedChannel();
      TransportClient client = new TransportClient(channel, mock(TransportResponseHandler.class));
      FetchHandler fetchHandler = mockFetchHandler(fileInfo);

      // read local shuffle
      openStreamAndCheck(client, channel, fetchHandler, 5, 10, true);
      checkOriginFileBeDeleted(fileInfo);
    } finally {
      cleanup(fileInfo);
    }
  }

  @Test
  public void testDoNotDeleteOriginalFileWhenNonRangeWorkerReadWorkInProgress() throws IOException {
    FileInfo fileInfo = null;
    try {
      // total write size: 32 * 50 * 256k = 400m
      fileInfo = prepare(32);
      EmbeddedChannel channel = new EmbeddedChannel();
      TransportClient client = new TransportClient(channel, mock(TransportResponseHandler.class));
      FetchHandler fetchHandler = mockFetchHandler(fileInfo);

      PbStreamHandler nonRangeReadStreamHandler =
          openStreamAndCheck(client, channel, fetchHandler, 0, Integer.MAX_VALUE);
      PbStreamHandler rangeReadStreamHandler =
          openStreamAndCheck(client, channel, fetchHandler, 5, 10);
      fetchChunkAndCheck(client, channel, fetchHandler, nonRangeReadStreamHandler);
      fetchChunkAndCheck(client, channel, fetchHandler, rangeReadStreamHandler);

      // non-range fetch finished.
      bufferStreamEnd(client, fetchHandler, nonRangeReadStreamHandler.getStreamId());
      checkOriginFileBeDeleted(fileInfo);
    } finally {
      cleanup(fileInfo);
    }
  }

  @Test
  public void testDoNotDeleteOriginalFileWhenNonRangeLocalReadWorkInProgress() throws IOException {
    FileInfo fileInfo = null;
    try {
      // total write size: 32 * 50 * 256k = 400m
      fileInfo = prepare(32);
      EmbeddedChannel channel = new EmbeddedChannel();
      TransportClient client = new TransportClient(channel, mock(TransportResponseHandler.class));
      FetchHandler fetchHandler = mockFetchHandler(fileInfo);

      // read local shuffle
      PbStreamHandler nonRangeReadStreamHandler =
          openStreamAndCheck(client, channel, fetchHandler, 0, Integer.MAX_VALUE, true);
      openStreamAndCheck(client, channel, fetchHandler, 5, 10);

      // non-range fetch finished.
      bufferStreamEnd(client, fetchHandler, nonRangeReadStreamHandler.getStreamId());
      checkOriginFileBeDeleted(fileInfo);
    } finally {
      cleanup(fileInfo);
    }
  }

  @Test
  public void testFollowRelocationReturnsLocationOfDfsFile() throws Exception {
    for (StorageInfo.Type type : DFS_ROOTS.keySet()) {
      for (boolean batch : new boolean[] {false, true}) {
        for (boolean readLocalShuffle : new boolean[] {false, true}) {
          checkFollowRelocation(type, batch, readLocalShuffle);
        }
      }
    }
  }

  private void checkFollowRelocation(StorageInfo.Type type, boolean batch, boolean readLocalShuffle)
      throws Exception {
    DiskFileInfo info = prepareDfsFile(type);
    List<Long> offsets = new ArrayList<>(info.getReduceFileMeta().getChunkOffsets());
    FetchHandler handler = mockFetchHandler(info);
    EmbeddedChannel channel = new EmbeddedChannel();
    TransportClient client = new TransportClient(channel, mock(TransportResponseHandler.class));
    try {
      PbStreamHandler full =
          openStream(client, handler, 0, Integer.MAX_VALUE, batch, readLocalShuffle, true);
      assertEquals(type.getValue(), full.getStorageType());
      assertEquals(info.getFilePath(), full.getFullPath());
      assertEquals(offsets, full.getChunkOffsetsList());
      assertEquals(offsets.size() - 1, full.getNumChunks());
      List<Integer> mapIds = readMapIdsFromDfs(full);
      Collections.sort(mapIds);
      assertEquals(sortedMapIds(0, MAX_MAP_ID), mapIds);

      // The stream keeps the original file until the client ends it.
      assertFalse(info.isStreamsEmpty());
      bufferStreamEnd(client, handler, full.getStreamId());
      assertTrue(info.isStreamsEmpty());

      PbStreamHandler range = openStream(client, handler, 5, 30, batch, readLocalShuffle, true);
      assertEquals(type.getValue(), range.getStorageType());
      assertEquals(info.getSortedPath(), range.getFullPath());
      assertEquals(2, range.getNumChunks());
      assertEquals(sortedMapIds(5, 30), readMapIdsFromDfs(range));
      bufferStreamEnd(client, handler, range.getStreamId());

      // Sorting deletes the original file, so a full read has to use the sorted one.
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (dfs.exists(info.getDfsPath()) && System.nanoTime() < deadline) {
        Thread.sleep(10);
      }
      assertFalse(dfs.exists(info.getDfsPath()));
      PbStreamHandler sorted =
          openStream(client, handler, 0, Integer.MAX_VALUE, batch, readLocalShuffle, true);
      assertEquals(type.getValue(), sorted.getStorageType());
      assertEquals(info.getSortedPath(), sorted.getFullPath());
      assertEquals(sortedMapIds(0, MAX_MAP_ID), readMapIdsFromDfs(sorted));
      bufferStreamEnd(client, handler, sorted.getStreamId());
      assertEquals(0, handler.chunkStreamManager().getStreamsCount());
    } finally {
      handler.partitionsSorter().close(CelebornExitKind.WORKER_DECOMMISSION());
      channel.finishAndReleaseAll();
      info.deleteAllFiles(dfs);
    }
  }

  @Test
  public void testRelocatedFileIsRefusedWithoutFollowRelocation() throws IOException {
    for (StorageInfo.Type type : DFS_ROOTS.keySet()) {
      DiskFileInfo info = prepareDfsFile(type);
      info.setRelocated(true);
      FetchHandler handler = mockFetchHandler(info);
      EmbeddedChannel channel = new EmbeddedChannel();
      TransportClient client = new TransportClient(channel, mock(TransportResponseHandler.class));
      try {
        for (boolean batch : new boolean[] {false, true}) {
          for (int endIndex : new int[] {30, Integer.MAX_VALUE}) {
            IOException e =
                assertThrows(
                    IOException.class,
                    () -> openStream(client, handler, 0, endIndex, batch, false, false));
            assertTrue(e.getMessage(), e.getMessage().contains("moved to " + type));
            assertTrue(e.getMessage(), e.getMessage().contains("Upgrade the Celeborn client"));
          }
        }
        handler.receive(
            client,
            new RpcRequest(
                dummyRequestId,
                new NioManagedBuffer(
                    new OpenStream(shuffleKey, fileName, 0, Integer.MAX_VALUE).toByteBuffer())),
            createRpcResponseCallback(channel));
        assertTrue(channel.readOutbound() instanceof RpcFailure);
        // A refused client leaves no stream behind that would keep the file.
        assertTrue(info.isStreamsEmpty());
        assertEquals(0, handler.chunkStreamManager().getStreamsCount());

        PbStreamHandler followed =
            openStream(client, handler, 0, Integer.MAX_VALUE, false, false, true);
        assertEquals(info.getFilePath(), followed.getFullPath());
      } finally {
        handler.partitionsSorter().close(CelebornExitKind.WORKER_DECOMMISSION());
        channel.finishAndReleaseAll();
        info.deleteAllFiles(dfs);
      }
    }
  }

  @Test
  public void testDfsReplyIsUnchangedWithoutFollowRelocation() throws IOException {
    for (StorageInfo.Type type : DFS_ROOTS.keySet()) {
      for (boolean batch : new boolean[] {false, true}) {
        DiskFileInfo info = prepareDfsFile(type);
        FetchHandler handler = mockFetchHandler(info);
        EmbeddedChannel channel = new EmbeddedChannel();
        TransportClient client = new TransportClient(channel, mock(TransportResponseHandler.class));
        try {
          PbStreamHandler full =
              openStream(client, handler, 0, Integer.MAX_VALUE, batch, false, false);
          assertEquals(streamHandlerWithoutLocation(full, 0), full);

          PbStreamHandler local =
              openStream(client, handler, 0, Integer.MAX_VALUE, batch, true, false);
          assertEquals(
              streamHandlerWithoutLocation(local, 4)
                  .toBuilder()
                  .addAllChunkOffsets(info.getReduceFileMeta().getChunkOffsets())
                  .setFullPath(info.getFilePath())
                  .build(),
              local);

          handler.receive(
              client,
              new RpcRequest(
                  dummyRequestId,
                  new NioManagedBuffer(
                      new OpenStream(shuffleKey, fileName, 0, Integer.MAX_VALUE).toByteBuffer())),
              createRpcResponseCallback(channel));
          RpcResponse legacy = channel.readOutbound();
          assertEquals(0, ((StreamHandle) Message.decode(legacy.body().nioByteBuffer())).numChunks);

          PbStreamHandler range = openStream(client, handler, 5, 30, batch, false, false);
          assertEquals(streamHandlerWithoutLocation(range, 2), range);
        } finally {
          handler.partitionsSorter().close(CelebornExitKind.WORKER_DECOMMISSION());
          channel.finishAndReleaseAll();
          info.deleteAllFiles(dfs);
        }
      }
    }
  }

  @Test
  public void testFollowRelocationDoesNotRedirectLocalAndMemoryFiles() throws IOException {
    FileInfo diskFileInfo = prepare(2);
    int length = 1024;
    CompositeByteBuf buffer = Unpooled.compositeBuffer();
    buffer.addComponent(true, Unpooled.wrappedBuffer(new byte[length]));
    MemoryFileInfo memoryFileInfo =
        new MemoryFileInfo(
            userIdentifier,
            true,
            new ReduceFileMeta(
                new ArrayList<>(Arrays.asList(0L, (long) length)), conf.shuffleChunkSize()),
            buffer);
    EmbeddedChannel channel = new EmbeddedChannel();
    TransportClient client = new TransportClient(channel, mock(TransportResponseHandler.class));
    FetchHandler diskHandler = mockFetchHandler(diskFileInfo);
    FetchHandler memoryHandler = mockFetchHandler(memoryFileInfo);
    try {
      for (boolean batch : new boolean[] {false, true}) {
        PbStreamHandler disk =
            openStream(client, diskHandler, 0, Integer.MAX_VALUE, batch, false, true);
        assertEquals(streamHandlerWithoutLocation(disk, 3), disk);
        fetchChunkAndCheck(client, channel, diskHandler, disk);

        PbStreamHandler memory =
            openStream(client, memoryHandler, 0, Integer.MAX_VALUE, batch, false, true);
        assertEquals(streamHandlerWithoutLocation(memory, 1), memory);
      }
      PbStreamHandler range = openStream(client, diskHandler, 5, 30, false, false, true);
      assertEquals(streamHandlerWithoutLocation(range, 2), range);
    } finally {
      diskHandler.partitionsSorter().close(CelebornExitKind.WORKER_DECOMMISSION());
      memoryHandler.partitionsSorter().close(CelebornExitKind.WORKER_DECOMMISSION());
      channel.finishAndReleaseAll();
      buffer.release();
      cleanup(diskFileInfo);
    }
  }

  private DiskFileInfo prepareDfsFile(StorageInfo.Type type) throws IOException {
    // total write size: 2 * 50 * 256k = 25m
    DiskFileInfo info = (DiskFileInfo) prepare(2);
    // Closing a writer adds the end of the last chunk, which prepare leaves out.
    info.getReduceFileMeta().addChunkOffset(info.getFileLength());
    return new DiskFileInfo(
        userIdentifier,
        true,
        info.getReduceFileMeta(),
        DFS_ROOTS.get(type) + info.getFilePath(),
        type,
        info.getFileLength());
  }

  private PbStreamHandler openStream(
      TransportClient client,
      FetchHandler fetchHandler,
      int startIndex,
      int endIndex,
      boolean batch,
      boolean readLocalShuffle,
      boolean followRelocation)
      throws IOException {
    TransportMessage request =
        batch
            ? new TransportMessage(
                MessageType.BATCH_OPEN_STREAM,
                PbOpenStreamList.newBuilder()
                    .setShuffleKey(shuffleKey)
                    .addFileName(fileName)
                    .addStartIndex(startIndex)
                    .addEndIndex(endIndex)
                    .addReadLocalShuffle(readLocalShuffle)
                    .setFollowRelocation(followRelocation)
                    .build()
                    .toByteArray())
            : new TransportMessage(
                MessageType.OPEN_STREAM,
                PbOpenStream.newBuilder()
                    .setShuffleKey(shuffleKey)
                    .setFileName(fileName)
                    .setStartIndex(startIndex)
                    .setEndIndex(endIndex)
                    .setReadLocalShuffle(readLocalShuffle)
                    .setFollowRelocation(followRelocation)
                    .build()
                    .toByteArray());
    fetchHandler.receive(
        client,
        new RpcRequest(dummyRequestId, new NioManagedBuffer(request.toByteBuffer())),
        createRpcResponseCallback(client.getChannel()));
    Object result = ((EmbeddedChannel) client.getChannel()).readOutbound();
    if (result instanceof RpcFailure) {
      throw new IOException(((RpcFailure) result).errorString);
    }
    TransportMessage response =
        TransportMessage.fromByteBuffer(((RpcResponse) result).body().nioByteBuffer());
    if (!batch) {
      return response.getParsedPayload();
    }
    PbOpenStreamListResponse list = response.getParsedPayload();
    assertEquals(1, list.getStreamHandlerOptCount());
    PbStreamHandlerOpt handlerOpt = list.getStreamHandlerOpt(0);
    if (handlerOpt.getStatus() != StatusCode.SUCCESS.getValue()) {
      throw new IOException(handlerOpt.getErrorMsg());
    }
    return handlerOpt.getStreamHandler();
  }

  private PbStreamHandler streamHandlerWithoutLocation(PbStreamHandler handler, int numChunks) {
    return PbStreamHandler.newBuilder()
        .setStreamId(handler.getStreamId())
        .setNumChunks(numChunks)
        .build();
  }

  private List<Integer> sortedMapIds(int startIndex, int endIndex) {
    return IntStream.range(startIndex, endIndex)
        .flatMap(mapId -> IntStream.of(mapId, mapId))
        .boxed()
        .collect(Collectors.toList());
  }

  /** Reads every chunk from the returned location, and returns the map id of each batch. */
  private List<Integer> readMapIdsFromDfs(PbStreamHandler handler) throws IOException {
    List<Integer> mapIds = new ArrayList<>();
    try (FSDataInputStream in = dfs.open(new org.apache.hadoop.fs.Path(handler.getFullPath()))) {
      for (int i = 0; i < handler.getNumChunks(); i++) {
        long start = handler.getChunkOffsets(i);
        byte[] chunk = new byte[(int) (handler.getChunkOffsets(i + 1) - start)];
        in.readFully(start, chunk);
        int position = 0;
        while (position < chunk.length) {
          mapIds.add(Platform.getInt(chunk, Platform.BYTE_ARRAY_OFFSET + position));
          position += 16 + Platform.getInt(chunk, Platform.BYTE_ARRAY_OFFSET + position + 12);
        }
        assertEquals(chunk.length, position);
      }
    }
    return mapIds;
  }

  @Test
  public void testFetchChunkForUnregisteredStream() {
    EmbeddedChannel channel = new EmbeddedChannel();
    TransportClient client = new TransportClient(channel, mock(TransportResponseHandler.class));
    FetchHandler fetchHandler = mockFetchHandler(null);

    // the stream is never opened, so it is unknown to the ChunkStreamManager
    long unregisteredStreamId = 12345;
    fetchHandler.receive(
        client,
        new RpcRequest(
            TransportClient.requestId(),
            new NioManagedBuffer(
                new TransportMessage(
                        MessageType.CHUNK_FETCH_REQUEST,
                        PbChunkFetchRequest.newBuilder()
                            .setStreamChunkSlice(
                                PbStreamChunkSlice.newBuilder()
                                    .setStreamId(unregisteredStreamId)
                                    .setChunkIndex(0)
                                    .setOffset(0)
                                    .setLen(Integer.MAX_VALUE))
                            .build()
                            .toByteArray())
                    .toByteBuffer())),
        createRpcResponseCallback(channel));

    ChunkFetchFailure chunkFetchFailure = channel.readOutbound();
    assertEquals(unregisteredStreamId, chunkFetchFailure.streamChunkSlice.streamId);
    assertTrue(chunkFetchFailure.errorString.contains("not registered"));
  }

  @Test
  public void testFetchTruncatedChunkOverSslClosesChannel() throws Exception {
    File truncatedFile = File.createTempFile("celeborn-truncated", ".data");
    File healthyFile = File.createTempFile("celeborn-healthy", ".data");
    TransportContext transportContext = null;
    TransportServer server = null;
    TransportClientFactory clientFactory = null;
    try {
      Files.write(truncatedFile.toPath(), "abcd".getBytes(StandardCharsets.UTF_8));
      byte[] healthyBytes = "XYZ".getBytes(StandardCharsets.UTF_8);
      Files.write(healthyFile.toPath(), healthyBytes);

      CelebornConf sslConf = new CelebornConf();
      SslSampleConfigs.createDefaultConfigMapForModule(TransportModuleConstants.FETCH_MODULE)
          .forEach(sslConf::set);
      TransportConf transportConf =
          Utils.fromCelebornConf(sslConf, TransportModuleConstants.FETCH_MODULE, 4);

      DiskFileInfo truncatedFileInfo = new DiskFileInfo(truncatedFile, userIdentifier, sslConf);
      truncatedFileInfo.getReduceFileMeta().addChunkOffset(36L);
      truncatedFileInfo.updateBytesFlushed(36L);

      DiskFileInfo healthyFileInfo = new DiskFileInfo(healthyFile, userIdentifier, sslConf);
      healthyFileInfo.getReduceFileMeta().addChunkOffset(healthyBytes.length);
      healthyFileInfo.updateBytesFlushed(healthyBytes.length);

      WorkerSource workerSource = mock(WorkerSource.class);
      FetchHandler fetchHandler0 = new FetchHandler(sslConf, transportConf, workerSource);
      Worker worker = mock(Worker.class);
      PartitionFilesSorter partitionFilesSorter =
          new PartitionFilesSorter(MemoryManager.instance(), sslConf, workerSource);
      StorageManager storageManager = mock(StorageManager.class);
      Mockito.doReturn(storageManager).when(worker).storageManager();
      Mockito.doReturn(workerSource).when(worker).workerSource();
      Mockito.doReturn(partitionFilesSorter).when(worker).partitionsSorter();
      fetchHandler0.init(worker);
      FetchHandler fetchHandler = spy(fetchHandler0);
      Mockito.doReturn(true).when(fetchHandler).checkRegistered();
      Mockito.doReturn(truncatedFileInfo)
          .when(fetchHandler)
          .getRawFileInfo(shuffleKey, "truncatedFile");
      Mockito.doReturn(healthyFileInfo)
          .when(fetchHandler)
          .getRawFileInfo(shuffleKey, "healthyFile");

      transportContext = new TransportContext(transportConf, fetchHandler);
      server = transportContext.createServer();
      clientFactory = transportContext.createClientFactory();

      TransportClient client = clientFactory.createClient(getLocalHost(), server.getPort());
      PbStreamHandler truncatedStream = openStreamOverRpc(client, "truncatedFile");
      PbStreamHandler healthyStream = openStreamOverRpc(client, "healthyFile");

      CountDownLatch bothDone = new CountDownLatch(2);
      AtomicReference<Throwable> truncatedError = new AtomicReference<>();
      AtomicReference<byte[]> truncatedData = new AtomicReference<>();
      AtomicReference<Throwable> pipelinedError = new AtomicReference<>();

      client.fetchChunk(
          truncatedStream.getStreamId(),
          0,
          5000,
          new ChunkReceivedCallback() {
            @Override
            public void onSuccess(int chunkIndex, ManagedBuffer buffer) {
              try {
                byte[] bytes = new byte[(int) buffer.size()];
                buffer.nioByteBuffer().get(bytes);
                truncatedData.set(bytes);
              } catch (IOException e) {
                truncatedError.set(e);
              } finally {
                bothDone.countDown();
              }
            }

            @Override
            public void onFailure(int chunkIndex, Throwable e) {
              truncatedError.set(e);
              bothDone.countDown();
            }
          });
      client.fetchChunk(
          healthyStream.getStreamId(),
          0,
          5000,
          new ChunkReceivedCallback() {
            @Override
            public void onSuccess(int chunkIndex, ManagedBuffer buffer) {
              bothDone.countDown();
            }

            @Override
            public void onFailure(int chunkIndex, Throwable e) {
              pipelinedError.set(e);
              bothDone.countDown();
            }
          });

      assertTrue(
          "Timed out waiting for truncated TLS fetch to fail", bothDone.await(5, TimeUnit.SECONDS));
      assertNull(
          "Truncated chunk must not succeed with bytes from next response", truncatedData.get());
      assertNotNull(truncatedError.get());
      assertNotNull(pipelinedError.get());
      assertFalse(client.isActive());
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (fetchHandler.chunkStreamManager().chunksBeingTransferred() != 0
          && System.nanoTime() < deadline) {
        Thread.sleep(10);
      }
      assertEquals(0, fetchHandler.chunkStreamManager().chunksBeingTransferred());

      TransportClient nextClient = clientFactory.createClient(getLocalHost(), server.getPort());
      CountDownLatch healthyDone = new CountDownLatch(1);
      AtomicReference<byte[]> healthyData = new AtomicReference<>();
      AtomicReference<Throwable> healthyError = new AtomicReference<>();
      nextClient.fetchChunk(
          healthyStream.getStreamId(),
          0,
          5000,
          new ChunkReceivedCallback() {
            @Override
            public void onSuccess(int chunkIndex, ManagedBuffer buffer) {
              try {
                byte[] bytes = new byte[(int) buffer.size()];
                buffer.nioByteBuffer().get(bytes);
                healthyData.set(bytes);
              } catch (IOException e) {
                healthyError.set(e);
              } finally {
                healthyDone.countDown();
              }
            }

            @Override
            public void onFailure(int chunkIndex, Throwable e) {
              healthyError.set(e);
              healthyDone.countDown();
            }
          });

      assertTrue(
          "Timed out fetching healthy chunk on new connection",
          healthyDone.await(5, TimeUnit.SECONDS));
      assertNull(healthyError.get());
      assertArrayEquals(healthyBytes, healthyData.get());
      nextClient.close();
    } finally {
      if (clientFactory != null) {
        clientFactory.close();
      }
      if (server != null) {
        server.close();
      }
      if (transportContext != null) {
        transportContext.close();
      }
      JavaUtils.deleteRecursively(truncatedFile);
      JavaUtils.deleteRecursively(healthyFile);
    }
  }

  private PbStreamHandler openStreamOverRpc(TransportClient client, String name)
      throws IOException {
    ByteBuffer openStreamByteBuffer =
        new TransportMessage(
                MessageType.OPEN_STREAM,
                PbOpenStream.newBuilder()
                    .setShuffleKey(shuffleKey)
                    .setFileName(name)
                    .setStartIndex(0)
                    .setEndIndex(Integer.MAX_VALUE)
                    .build()
                    .toByteArray())
            .toByteBuffer();
    ByteBuffer response = client.sendRpcSync(openStreamByteBuffer, 5000);
    return TransportMessage.fromByteBuffer(response).getParsedPayload();
  }

  private FetchHandler mockFetchHandler(FileInfo fileInfo) {
    WorkerSource workerSource = mock(WorkerSource.class);
    TransportConf transportConf =
        Utils.fromCelebornConf(conf, TransportModuleConstants.FETCH_MODULE, 4);
    FetchHandler fetchHandler0 = new FetchHandler(conf, transportConf, workerSource);
    Worker worker = mock(Worker.class);
    PartitionFilesSorter partitionFilesSorter =
        new PartitionFilesSorter(MemoryManager.instance(), conf, workerSource);

    StorageManager storageManager = mock(StorageManager.class);
    Mockito.doReturn(storageManager).when(worker).storageManager();
    Mockito.doReturn(workerSource).when(worker).workerSource();
    Mockito.doReturn(partitionFilesSorter).when(worker).partitionsSorter();
    fetchHandler0.init(worker);
    FetchHandler fetchHandler = spy(fetchHandler0);
    Mockito.doReturn(fileInfo).when(fetchHandler).getRawFileInfo(anyString(), anyString());
    return fetchHandler;
  }

  private final String shuffleKey = "dummyShuffleKey-123";
  private final String fileName = "dummyFileName";
  private final long dummyRequestId = 0;

  @Deprecated
  private void legacyOpenStreamAndCheck(
      TransportClient client,
      EmbeddedChannel channel,
      FetchHandler fetchHandler,
      int startIndex,
      int endIndex)
      throws IOException {
    ByteBuffer openStreamByteBuffer =
        new OpenStream(shuffleKey, fileName, startIndex, endIndex).toByteBuffer();
    fetchHandler.receive(
        client,
        new RpcRequest(dummyRequestId, new NioManagedBuffer(openStreamByteBuffer)),
        createRpcResponseCallback(channel));
    RpcResponse result = channel.readOutbound();
    StreamHandle streamHandler = (StreamHandle) Message.decode(result.body().nioByteBuffer());
    if (endIndex == Integer.MAX_VALUE) {
      assertEquals(50, streamHandler.numChunks);
    } else {
      assertEquals(endIndex - startIndex, streamHandler.numChunks);
    }
  }

  private PbStreamHandler openStreamAndCheck(
      TransportClient client,
      EmbeddedChannel channel,
      FetchHandler fetchHandler,
      int startIndex,
      int endIndex)
      throws IOException {
    return openStreamAndCheck(client, channel, fetchHandler, startIndex, endIndex, false);
  }

  private PbStreamHandler openStreamAndCheck(
      TransportClient client,
      EmbeddedChannel channel,
      FetchHandler fetchHandler,
      int startIndex,
      int endIndex,
      Boolean readLocalShuffle)
      throws IOException {
    ByteBuffer openStreamByteBuffer =
        new TransportMessage(
                MessageType.OPEN_STREAM,
                PbOpenStream.newBuilder()
                    .setShuffleKey(shuffleKey)
                    .setFileName(fileName)
                    .setStartIndex(startIndex)
                    .setEndIndex(endIndex)
                    .setReadLocalShuffle(readLocalShuffle)
                    .build()
                    .toByteArray())
            .toByteBuffer();
    fetchHandler.receive(
        client,
        new RpcRequest(dummyRequestId, new NioManagedBuffer(openStreamByteBuffer)),
        createRpcResponseCallback(channel));
    RpcResponse result = channel.readOutbound();
    PbStreamHandler streamHandler =
        TransportMessage.fromByteBuffer(result.body().nioByteBuffer()).getParsedPayload();
    if (endIndex == Integer.MAX_VALUE) {
      assertEquals(50, streamHandler.getNumChunks());
    } else {
      assertEquals(endIndex - startIndex, streamHandler.getNumChunks());
    }
    return streamHandler;
  }

  private void fetchChunkAndCheck(
      TransportClient client,
      EmbeddedChannel channel,
      FetchHandler fetchHandler,
      PbStreamHandler streamHandler) {
    for (int chunkIndex = 0; chunkIndex < streamHandler.getNumChunks(); chunkIndex++) {
      fetchHandler.receive(
          client,
          new RpcRequest(
              TransportClient.requestId(),
              new NioManagedBuffer(
                  new TransportMessage(
                          MessageType.CHUNK_FETCH_REQUEST,
                          PbChunkFetchRequest.newBuilder()
                              .setStreamChunkSlice(
                                  PbStreamChunkSlice.newBuilder()
                                      .setStreamId(streamHandler.getStreamId())
                                      .setChunkIndex(chunkIndex)
                                      .setOffset(0)
                                      .setLen(Integer.MAX_VALUE))
                              .build()
                              .toByteArray())
                      .toByteBuffer())),
          createRpcResponseCallback(channel));
      ChunkFetchSuccess chunkFetchSuccess = channel.readOutbound();
      chunkFetchSuccess.body().retain();
      // chunk size 8m
      assertEquals(chunkFetchSuccess.body().size(), 8 * 1024 * 1024);
      chunkFetchSuccess.body().release();
    }
  }

  private void bufferStreamEnd(TransportClient client, FetchHandler fetchHandler, long streamId) {
    TransportMessage bufferStreamEnd =
        new TransportMessage(
            MessageType.BUFFER_STREAM_END,
            PbBufferStreamEnd.newBuilder()
                .setStreamId(streamId)
                .setStreamType(StreamType.ChunkStream)
                .build()
                .toByteArray());
    fetchHandler.receive(
        client,
        new RpcRequest(dummyRequestId, new NioManagedBuffer(bufferStreamEnd.toByteBuffer())),
        createRpcResponseCallback(client.getChannel()));
  }

  private void checkOriginFileBeDeleted(FileInfo fileInfo) {
    assertFalse(((DiskFileInfo) fileInfo).getFilePath().endsWith(".sorted"));
    long startTs = System.currentTimeMillis();
    boolean deleted = false;
    long timeout = 5 * 1000; // 5s
    while (!deleted) {
      deleted = !((DiskFileInfo) fileInfo).getFile().exists();
      if (System.currentTimeMillis() - startTs > timeout) {
        fail("Origin file was not deleted within the expected timeout of 5 seconds.");
      }
      try {
        Thread.sleep(100);
      } catch (InterruptedException e) {
        LOG.error("catch Exception when checking origin file states.", e);
      }
    }
    assertTrue(deleted);
  }

  private ArrayList<Integer> generateMapIds(int batchCountPerMap) {
    int mapCount = batchCountPerMap * MAX_MAP_ID;
    ArrayList<Integer> ids = new ArrayList<>(mapCount);
    for (int i = 0; i < mapCount; i++) {
      ids.add(i / batchCountPerMap);
    }
    Collections.shuffle(ids);
    return ids;
  }

  private RpcResponseCallback createRpcResponseCallback(Channel channel) {
    return new RpcResponseCallback() {
      @Override
      public void onSuccess(ByteBuffer response) {
        channel.writeAndFlush(new RpcResponse(dummyRequestId, new NioManagedBuffer(response)));
      }

      @Override
      public void onFailure(Throwable e) {
        channel.writeAndFlush(new RpcFailure(dummyRequestId, Throwables.getStackTraceAsString(e)));
      }
    };
  }
}
