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

package org.apache.celeborn.client.read;

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeoutException;

import io.netty.buffer.Unpooled;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.celeborn.client.ShuffleClient;
import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.exception.CelebornIOException;
import org.apache.celeborn.common.network.buffer.NettyManagedBuffer;
import org.apache.celeborn.common.network.client.ChunkReceivedCallback;
import org.apache.celeborn.common.network.client.TransportClient;
import org.apache.celeborn.common.network.client.TransportClientFactory;
import org.apache.celeborn.common.network.protocol.TransportMessage;
import org.apache.celeborn.common.protocol.*;
import org.apache.celeborn.common.unsafe.Platform;
import org.apache.celeborn.common.util.Utils;

/** The worker tells where a file is when a stream opens, which can differ from commit time. */
public class RelocatedFileReadSuiteJ {

  private static final int BATCHES = 6;
  private static final int BATCH_LENGTH = 16 + 4;
  // Two batches in each chunk.
  private static final List<Long> OFFSETS =
      Arrays.asList(0L, 2L * BATCH_LENGTH, 4L * BATCH_LENGTH, 6L * BATCH_LENGTH);

  @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

  private final CelebornConf conf =
      new CelebornConf()
          .set("celeborn.client.shuffle.compression.codec", "none")
          .set("celeborn.data.io.retryWait", "1ms");
  private final TransportClientFactory clientFactory = mock(TransportClientFactory.class);
  private final TransportClient client = mock(TransportClient.class);
  private final ShuffleClient shuffleClient = mock(ShuffleClient.class);
  private final List<PbOpenStream> opened = new ArrayList<>();
  private final List<Long> closed = new ArrayList<>();
  // The worker's answers, in order. The last one repeats.
  private final Deque<Object> answers = new ArrayDeque<>();
  private Object hadoopFsBefore;

  @Before
  public void setUp() throws Exception {
    hadoopFsBefore = hadoopFs().get(null);
    FileSystem local = FileSystem.getLocal(new Configuration());
    Map<StorageInfo.Type, FileSystem> all = new EnumMap<>(StorageInfo.Type.class);
    all.put(StorageInfo.Type.HDFS, local);
    all.put(StorageInfo.Type.S3, local);
    all.put(StorageInfo.Type.OSS, local);
    hadoopFs().set(null, all);

    when(clientFactory.createClient(anyString(), anyInt())).thenReturn(client);
    when(clientFactory.getActiveClient(anyString(), anyInt())).thenReturn(client);
    when(client.isActive()).thenReturn(true);
    when(client.sendRpcSync(any(ByteBuffer.class), anyLong()))
        .thenAnswer(
            invocation -> {
              ByteBuffer request = invocation.getArgument(0);
              opened.add(TransportMessage.fromByteBuffer(request).getParsedPayload());
              Object answer = answers.size() > 1 ? answers.poll() : answers.peek();
              if (answer instanceof Exception) {
                throw (Exception) answer;
              }
              return new TransportMessage(
                      MessageType.STREAM_HANDLER, ((PbStreamHandler) answer).toByteArray())
                  .toByteBuffer();
            });
    doAnswer(
            invocation -> {
              ByteBuffer request = invocation.getArgument(0);
              PbBufferStreamEnd end = TransportMessage.fromByteBuffer(request).getParsedPayload();
              closed.add(end.getStreamId());
              return null;
            })
        .when(client)
        .sendRpc(any(ByteBuffer.class));
  }

  @After
  public void tearDown() throws Exception {
    hadoopFs().set(null, hadoopFsBefore);
  }

  private static Field hadoopFs() throws Exception {
    Field field = ShuffleClient.class.getDeclaredField("hadoopFs");
    field.setAccessible(true);
    return field;
  }

  @Test
  public void testReadFileThatMovedToDfsAfterCommit() throws Exception {
    for (StorageInfo.Type recorded :
        new StorageInfo.Type[] {
          StorageInfo.Type.MEMORY, StorageInfo.Type.SSD, StorageInfo.Type.HDD
        }) {
      for (StorageInfo.Type type :
          new StorageInfo.Type[] {
            StorageInfo.Type.HDFS, StorageInfo.Type.S3, StorageInfo.Type.OSS
          }) {
        answers.clear();
        answers.add(onDfs(1, type, writeFile("moved-" + recorded + "-" + type)));
        assertEquals(allBatches(), read(location(recorded, ""), null));
      }
    }
    assertTrue(opened.stream().allMatch(PbOpenStream::getFollowRelocation));
    assertEquals(opened.size(), closed.size());
  }

  @Test
  public void testReadSortedFileOnDfs() throws Exception {
    // Sorting deletes the original file, so the path recorded at commit does not exist any more.
    Path original = temporaryFolder.getRoot().toPath().resolve("0-0-0");
    answers.add(
        onDfs(1, StorageInfo.Type.HDFS, writeFile(Utils.getSortedFilePath("0-0-0").toString())));
    assertEquals(allBatches(), read(location(StorageInfo.Type.HDFS, original.toString()), null));
  }

  @Test
  public void testReadDfsFileWithOlderWorker() throws Exception {
    Path file = writeFile("0-0-0");
    ByteBuffer index = ByteBuffer.allocate(4 + 8 * OFFSETS.size());
    index.putInt(OFFSETS.size());
    OFFSETS.forEach(index::putLong);
    Files.write(Paths.get(Utils.getIndexFilePath(file.toString())), index.array());
    answers.add(PbStreamHandler.newBuilder().setStreamId(1).build());
    assertEquals(allBatches(), read(location(StorageInfo.Type.HDFS, file.toString()), null));
  }

  @Test
  public void testMissingDfsSettingsAreNamed() throws Exception {
    hadoopFs().set(null, Collections.emptyMap());
    answers.add(onDfs(7, StorageInfo.Type.S3, writeFile("0-0-0")));
    CelebornIOException e =
        assertThrows(
            CelebornIOException.class, () -> read(location(StorageInfo.Type.MEMORY, ""), null));
    String message = e.getCause().getMessage();
    assertTrue(message, message.contains("celeborn.storage.availableTypes"));
    assertTrue(message, message.contains("celeborn.storage.s3.dir"));
    // Every stream that was opened is closed again.
    assertEquals(opened.size(), closed.size());
  }

  @Test
  public void testTimeoutToOpenStreamExcludesTheWorker() throws Exception {
    IOException timeout = new IOException(new TimeoutException("open stream"));
    answers.add(timeout);
    assertThrows(
        CelebornIOException.class, () -> read(location(StorageInfo.Type.HDFS, "/0-0-0"), null));
    assertTrue(Utils.isCriticalCauseForFetch(timeout));
    verify(shuffleClient, atLeastOnce()).excludeFailedFetchLocation(anyString(), same(timeout));
  }

  @Test
  public void testChunkRangeFailsIfOffsetsChanged() throws Exception {
    PartitionLocation location = location(StorageInfo.Type.MEMORY, "");
    Map<String, Pair<Integer, Integer>> range =
        Collections.singletonMap(location.getUniqueId(), Pair.of(1, 1));
    answers.add(onDfs(1, StorageInfo.Type.S3, writeFile("0-0-0")));

    location.getStorageInfo().setChunkOffsets(OFFSETS);
    assertEquals(Arrays.asList(2, 3), read(location, range));

    location.getStorageInfo().setChunkOffsets(Arrays.asList(0L, 6L * BATCH_LENGTH));
    CelebornIOException e = assertThrows(CelebornIOException.class, () -> read(location, range));
    assertTrue(e.getCause().getMessage().contains("Chunk offsets changed since commit"));
    assertEquals(opened.size(), closed.size());
  }

  @Test
  public void testFileMovesWhileItIsRead() throws Exception {
    conf.set("celeborn.client.partition.reader.checkpoint.enabled", "true");
    // On DFS the file has one chunk, so the chunks that were already read say nothing about it.
    Path file = writeFile("0-0-0");
    answers.add(PbStreamHandler.newBuilder().setStreamId(1).setNumChunks(3).build());
    answers.add(
        PbStreamHandler.newBuilder()
            .setStreamId(2)
            .setStorageType(StorageInfo.Type.S3.getValue())
            .setFullPath(file.toString())
            .setNumChunks(1)
            .addAllChunkOffsets(Arrays.asList(0L, 6L * BATCH_LENGTH))
            .build());
    failLastChunkOfFirstStream();
    conf.set("celeborn.client.fetch.maxReqsInFlight", "1");
    assertEquals(allBatches(), read(location(StorageInfo.Type.MEMORY, ""), null));
    assertEquals(2, opened.size());
  }

  @Test
  public void testFileMovesToLocalDiskWhileItIsRead() throws Exception {
    conf.set("celeborn.client.partition.reader.checkpoint.enabled", "true");
    conf.set("celeborn.client.fetch.maxReqsInFlight", "1");
    answers.add(PbStreamHandler.newBuilder().setStreamId(1).setNumChunks(3).build());
    answers.add(PbStreamHandler.newBuilder().setStreamId(2).setNumChunks(3).build());
    // The first two chunks hold five batches on local disk, and held four in memory.
    failLastChunkOfFirstStream(0, 3 * BATCH_LENGTH, 5 * BATCH_LENGTH, 6 * BATCH_LENGTH);
    assertEquals(allBatches(), read(location(StorageInfo.Type.MEMORY, ""), null));
    assertEquals(2, opened.size());
  }

  @Test
  public void testRetryDoesNotUseTheFirstStreamAgain() throws Exception {
    // The file was sorted after the batch open, which deleted the original.
    PbStreamHandler outdated =
        onDfs(1, StorageInfo.Type.HDFS, temporaryFolder.getRoot().toPath().resolve("0-0-0"));
    answers.add(onDfs(2, StorageInfo.Type.HDFS, writeFile(Utils.getSortedFilePath("0-0-0"))));
    assertEquals(allBatches(), read(location(StorageInfo.Type.HDFS, "/0-0-0"), null, outdated));
    assertEquals(Arrays.asList(1L, 2L), closed);
  }

  /** Stream 1 fails after its first two chunks. Stream 2 has chunks at these offsets. */
  private void failLastChunkOfFirstStream(int... offsets) {
    doAnswer(
            invocation -> {
              long stream = invocation.getArgument(0);
              int chunk = invocation.getArgument(1);
              ChunkReceivedCallback callback = invocation.getArgument(3);
              if (stream == 1 && chunk == 2) {
                callback.onFailure(chunk, new IOException("The file is gone"));
                return null;
              }
              int start = stream == 1 ? OFFSETS.get(chunk).intValue() : offsets[chunk];
              int end = stream == 1 ? OFFSETS.get(chunk + 1).intValue() : offsets[chunk + 1];
              callback.onSuccess(
                  chunk,
                  new NettyManagedBuffer(Unpooled.wrappedBuffer(data(), start, end - start)));
              return null;
            })
        .when(client)
        .fetchChunk(anyLong(), anyInt(), anyLong(), any(ChunkReceivedCallback.class));
  }

  private static byte[] data() {
    byte[] bytes = new byte[BATCHES * BATCH_LENGTH];
    for (int i = 0; i < BATCHES; i++) {
      int at = Platform.BYTE_ARRAY_OFFSET + i * BATCH_LENGTH;
      Platform.putInt(bytes, at, i); // map id
      Platform.putInt(bytes, at + 4, 0); // attempt id
      Platform.putInt(bytes, at + 8, 0); // batch id
      Platform.putInt(bytes, at + 12, 4); // length
      Platform.putInt(bytes, at + 16, i);
    }
    return bytes;
  }

  private Path writeFile(String name) throws IOException {
    return Files.write(temporaryFolder.getRoot().toPath().resolve(name), data());
  }

  private static List<Integer> allBatches() {
    return Arrays.asList(0, 1, 2, 3, 4, 5);
  }

  private static PbStreamHandler onDfs(long streamId, StorageInfo.Type type, Path file) {
    return PbStreamHandler.newBuilder()
        .setStreamId(streamId)
        .setStorageType(type.getValue())
        .setFullPath(file.toString())
        .setNumChunks(OFFSETS.size() - 1)
        .addAllChunkOffsets(OFFSETS)
        .build();
  }

  private static PartitionLocation location(StorageInfo.Type type, String filePath) {
    PartitionLocation location =
        new PartitionLocation(0, 0, "localhost", 1, 2, 3, 4, PartitionLocation.Mode.PRIMARY);
    location.setStorageInfo(new StorageInfo(type, true, filePath));
    return location;
  }

  /** Reads the location, and returns what the batches hold. */
  private List<Integer> read(
      PartitionLocation location, Map<String, Pair<Integer, Integer>> chunkRange)
      throws IOException {
    return read(location, chunkRange, null);
  }

  private List<Integer> read(
      PartitionLocation location,
      Map<String, Pair<Integer, Integer>> chunkRange,
      PbStreamHandler batchOpened)
      throws IOException {
    try (CelebornInputStream in =
        CelebornInputStream.create(
            chunkRange == null
                ? conf
                : conf.clone()
                    .set("celeborn.client.adaptive.optimizeSkewedPartitionRead.enabled", "true"),
            clientFactory,
            "app-1",
            new ArrayList<>(Collections.singletonList(location)),
            batchOpened == null ? null : new ArrayList<>(Collections.singletonList(batchOpened)),
            new int[BATCHES],
            new HashMap<>(),
            chunkRange,
            0,
            1L,
            chunkRange == null ? 0 : 2,
            chunkRange == null ? Integer.MAX_VALUE : 1,
            new ConcurrentHashMap<>(),
            shuffleClient,
            1,
            1,
            0,
            null,
            mock(MetricsCallback.class),
            true,
            Optional.empty())) {
      List<Integer> values = new ArrayList<>();
      byte[] value = new byte[4];
      while (in.read(value) == 4) {
        values.add(Platform.getInt(value, Platform.BYTE_ARRAY_OFFSET));
      }
      return values;
    }
  }
}
