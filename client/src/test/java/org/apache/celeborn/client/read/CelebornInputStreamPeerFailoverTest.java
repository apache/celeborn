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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.junit.Assume.assumeFalse;
import static org.junit.Assume.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicInteger;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.MockMakers;
import org.mockito.MockedStatic;
import org.roaringbitmap.RoaringBitmap;

import org.apache.celeborn.client.ShuffleClient;
import org.apache.celeborn.client.security.CryptoHandler;
import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.exception.CelebornIOException;
import org.apache.celeborn.common.network.buffer.NettyManagedBuffer;
import org.apache.celeborn.common.network.client.ChunkReceivedCallback;
import org.apache.celeborn.common.network.client.TransportClient;
import org.apache.celeborn.common.network.client.TransportClientFactory;
import org.apache.celeborn.common.network.protocol.TransportMessage;
import org.apache.celeborn.common.protocol.MessageType;
import org.apache.celeborn.common.protocol.PartitionLocation;
import org.apache.celeborn.common.protocol.PbBufferStreamEnd;
import org.apache.celeborn.common.protocol.PbOpenStream;
import org.apache.celeborn.common.protocol.PbStreamHandler;
import org.apache.celeborn.common.protocol.StorageInfo;
import org.apache.celeborn.common.util.ExceptionMaker;
import org.apache.celeborn.common.util.FileChannelUtils;
import org.apache.celeborn.common.util.SecureLocalFileOperations;
import org.apache.celeborn.common.util.SecureLocalFileOperations.InvalidStoragePathException;
import org.apache.celeborn.common.util.SecureLocalFileOperations.UnsupportedStorageDirectoryException;
import org.apache.celeborn.common.util.Utils;

/** Tests for CelebornInputStream peer failover and interruption handling. */
public class CelebornInputStreamPeerFailoverTest {

  private static final String SHUFFLE_KEY = "appid-1-1";
  private static final String PRIMARY_HOST = "host1";
  private static final String REPLICA_HOST = "host2";
  private static final int PORT = 9999;

  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  private CelebornConf conf;
  private TransportClientFactory clientFactory;
  private ShuffleClient shuffleClient;
  private ConcurrentHashMap<String, Long> fetchExcludedWorkers;

  @Before
  public void setUp() {
    conf = new CelebornConf();
    conf.set(CelebornConf.CLIENT_PUSH_REPLICATE_ENABLED().key(), "true");
    conf.set(CelebornConf.CLIENT_FETCH_MAX_RETRIES_FOR_EACH_REPLICA().key(), "2");
    clientFactory = mock(TransportClientFactory.class);
    shuffleClient = mock(ShuffleClient.class);
    fetchExcludedWorkers = new ConcurrentHashMap<>();
  }

  /**
   * Tests that peer failover succeeds when stream cleanup throws RuntimeException.
   *
   * <p>Before the fix, a RuntimeException during cleanup (e.g. SASL wrapping IOException) would
   * escape the {@code catch (InterruptedException | IOException)} guard and bypass peer failover.
   * The fix adds {@code RuntimeException} to the catch so cleanup failures never block retry.
   */
  @Test
  public void testPeerFailoverWithRuntimeExceptionDuringCleanup() throws Exception {
    AtomicInteger attemptCount = new AtomicInteger(0);

    when(clientFactory.createClient(anyString(), anyInt()))
        .thenAnswer(
            invocation -> {
              String host = invocation.getArgument(0);
              int attempt = attemptCount.incrementAndGet();
              if (PRIMARY_HOST.equals(host)) {
                if (attempt == 1) {
                  // First attempt: reader creation on primary fails
                  throw new IOException("Worker Not Registered!");
                } else if (attempt == 2) {
                  // Second attempt: cleanup throws RuntimeException (simulates SASL wrapping)
                  throw new RuntimeException(new IOException("SASL handshake failed"));
                }
              } else if (REPLICA_HOST.equals(host)) {
                return mockReplicaClient();
              }
              throw new IOException("Unexpected host: " + host);
            });

    try {
      createInputStream(PRIMARY_HOST, REPLICA_HOST);
      verify(clientFactory, atLeast(2)).createClient(anyString(), anyInt());
    } catch (CelebornIOException e) {
      fail(
          "Peer failover should succeed despite RuntimeException during cleanup: "
              + e.getMessage());
    }
  }

  /** Tests that peer failover also works correctly when cleanup throws a plain IOException. */
  @Test
  public void testPeerFailoverWithIOExceptionDuringCleanup() throws Exception {
    AtomicInteger attemptCount = new AtomicInteger(0);

    when(clientFactory.createClient(anyString(), anyInt()))
        .thenAnswer(
            invocation -> {
              String host = invocation.getArgument(0);
              int attempt = attemptCount.incrementAndGet();
              if (PRIMARY_HOST.equals(host)) {
                if (attempt == 1) {
                  throw new IOException("Worker Not Registered!");
                } else if (attempt == 2) {
                  throw new IOException("Connection timeout");
                }
              } else if (REPLICA_HOST.equals(host)) {
                return mockReplicaClient();
              }
              throw new IOException("Unexpected host: " + host);
            });

    try {
      createInputStream(PRIMARY_HOST, REPLICA_HOST);
      verify(clientFactory, atLeast(2)).createClient(anyString(), anyInt());
    } catch (CelebornIOException e) {
      fail("Peer failover should succeed despite IOException during cleanup: " + e.getMessage());
    }
  }

  @Test
  public void testInterruptedClientCreationDoesNotRetryOrFailOver() throws Exception {
    InterruptedException interruptedException = new InterruptedException("cancelled");
    IOException wrappedException = new IOException("wrapped", interruptedException);
    when(clientFactory.createClient(anyString(), anyInt())).thenThrow(wrappedException);

    try {
      IOException thrown =
          assertThrows(IOException.class, () -> createInputStream(PRIMARY_HOST, REPLICA_HOST));

      assertSame(wrappedException, thrown);
      assertTrue(Thread.currentThread().isInterrupted());
      verify(clientFactory, times(1)).createClient(anyString(), anyInt());
      verify(shuffleClient, never()).excludeFailedFetchLocation(anyString(), any());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  public void testInterruptedCleanupDoesNotFailOver() throws Exception {
    AtomicInteger primaryAttempts = new AtomicInteger();
    AtomicInteger replicaAttempts = new AtomicInteger();
    InterruptedException interruptedException = new InterruptedException("cancelled");
    IOException cleanupException = new IOException("cleanup interrupted", interruptedException);

    when(clientFactory.createClient(anyString(), anyInt()))
        .thenAnswer(
            invocation -> {
              String host = invocation.getArgument(0);
              if (PRIMARY_HOST.equals(host)) {
                if (primaryAttempts.incrementAndGet() == 1) {
                  throw new IOException("Worker Not Registered!");
                }
                throw cleanupException;
              }
              replicaAttempts.incrementAndGet();
              return mockReplicaClient();
            });

    try {
      IOException thrown =
          assertThrows(IOException.class, () -> createInputStream(PRIMARY_HOST, REPLICA_HOST));

      assertSame(cleanupException, thrown);
      assertTrue(Thread.currentThread().isInterrupted());
      assertEquals(2, primaryAttempts.get());
      assertEquals(0, replicaAttempts.get());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  public void testInterruptedReconnectDoesNotReportFetchFailureOrFailOver() throws Exception {
    AtomicInteger primaryAttempts = new AtomicInteger();
    AtomicInteger replicaAttempts = new AtomicInteger();
    TransportClient inactiveClient = mock(TransportClient.class);
    when(inactiveClient.isActive()).thenReturn(false, true);
    InterruptedException interruptedException = new InterruptedException("cancelled");
    IOException reconnectException = new IOException("reconnect interrupted", interruptedException);
    RuntimeException closeException = new RuntimeException("close failed");
    doThrow(closeException).when(inactiveClient).sendRpc(any(ByteBuffer.class));

    when(clientFactory.createClient(anyString(), anyInt()))
        .thenAnswer(
            invocation -> {
              String host = invocation.getArgument(0);
              if (PRIMARY_HOST.equals(host)) {
                if (primaryAttempts.incrementAndGet() == 1) {
                  return inactiveClient;
                }
                throw reconnectException;
              }
              replicaAttempts.incrementAndGet();
              return mockReplicaClient();
            });
    ExceptionMaker exceptionMaker = mock(ExceptionMaker.class);

    try {
      CelebornInputStream inputStream =
          createInputStream(PRIMARY_HOST, REPLICA_HOST, exceptionMaker);
      IOException thrown = assertThrows(IOException.class, inputStream::read);

      assertSame(reconnectException, thrown.getCause());
      assertEquals(1, thrown.getSuppressed().length);
      assertSame(closeException, thrown.getSuppressed()[0]);
      assertTrue(Thread.currentThread().isInterrupted());
      assertEquals(2, primaryAttempts.get());
      assertEquals(0, replicaAttempts.get());
      verify(shuffleClient, never()).excludeFailedFetchLocation(anyString(), any());
      verify(shuffleClient, never()).reportShuffleFetchFailure(anyInt(), anyInt(), anyLong());
    } finally {
      Thread.interrupted();
    }
  }

  /** Tests that all retries are exhausted and an exception is thrown when there is no peer. */
  @Test(expected = CelebornIOException.class)
  public void testFailureWithoutPeer() throws Exception {
    when(clientFactory.createClient(anyString(), anyInt()))
        .thenThrow(new IOException("Worker Not Registered!"));

    ArrayList<PartitionLocation> locations = new ArrayList<>();
    locations.add(createPartitionLocation(PRIMARY_HOST));

    ArrayList<PbStreamHandler> streamHandlers = new ArrayList<>();
    streamHandlers.add(PbStreamHandler.newBuilder().setStreamId(789L).setNumChunks(1).build());

    CelebornInputStream.create(
        conf,
        clientFactory,
        SHUFFLE_KEY,
        locations,
        streamHandlers,
        new int[] {0},
        new HashMap<>(),
        new HashMap<>(),
        0,
        1L,
        0,
        100,
        fetchExcludedWorkers,
        shuffleClient,
        1,
        1,
        0,
        null,
        new TestMetricsCallback(),
        false,
        Optional.<CryptoHandler>empty());
  }

  @Test
  public void testRangeReadFilterReadsLocationWhenBothBitmapsAreAbsent() {
    PartitionLocation primary = createPartitionLocation(PRIMARY_HOST);
    PartitionLocation replica = createPartitionLocation(REPLICA_HOST);
    primary.setPeer(replica);
    replica.setPeer(primary);

    assertFalse(CelebornInputStream.shouldSkipLocation(true, 0, 10, primary));
    assertFalse(CelebornInputStream.shouldSkipLocation(false, 0, 10, primary));
  }

  @Test
  public void testLocalAccessDeniedReadsFromSameWorkerThenResumesLocalReads() throws Exception {
    verifyLocalOpenFailureFallsBack(null);
  }

  @Test
  public void testUnsupportedLocalStorageProviderReadsFromSameWorker() throws Exception {
    Path archive = temporaryFolder.getRoot().toPath().resolve("unsupported.zip");
    try (FileSystem fs =
        FileSystems.newFileSystem(
            URI.create("jar:" + archive.toUri()), Collections.singletonMap("create", "true"))) {
      UnsupportedStorageDirectoryException unsupported =
          assertThrows(
              UnsupportedStorageDirectoryException.class,
              () -> SecureLocalFileOperations.checkStorageDirectory(fs.getPath("/")));
      verifyLocalOpenFailureFallsBack(unsupported);
    }
  }

  @Test
  public void testRejectedLocalStoragePathReadsFromSameWorker() throws Exception {
    verifyLocalOpenFailureFallsBack(new InvalidStoragePathException("Executor-side path rejected"));
  }

  private void verifyLocalOpenFailureFallsBack(IOException openFailure) throws Exception {
    conf.set(CelebornConf.READ_LOCAL_SHUFFLE_FILE().key(), "true");
    conf.set(CelebornConf.CLIENT_PUSH_REPLICATE_ENABLED().key(), "false");
    conf.set(CelebornConf.CLIENT_FETCH_MAX_RETRIES_FOR_EACH_REPLICA().key(), "1");
    String host = Utils.localHostName(conf);
    PartitionLocation first = createPartitionLocation(host);
    PartitionLocation second = createPartitionLocation(host);
    second.setEpoch(1);
    Path shared = temporaryFolder.newFolder("shared").toPath();
    if (openFailure == null) {
      assumeTrue(Files.getFileStore(shared).supportsFileAttributeView("posix"));
      try {
        SecureLocalFileOperations.checkStorageDirectory(shared);
      } catch (UnsupportedStorageDirectoryException unsupportedProvider) {
        assumeTrue(unsupportedProvider.getMessage(), false);
      }
    }
    byte[] firstBatch = singleByteBatch(0, 41);
    Path firstFile = Files.write(shared.resolve(first.getFileName()), firstBatch);
    Path secondFile =
        Files.write(temporaryFolder.newFile(second.getFileName()).toPath(), singleByteBatch(1, 42));
    ArrayList<PbStreamHandler> handlers =
        new ArrayList<>(Arrays.asList(localStream(11, firstFile), localStream(12, secondFile)));

    TransportClient client = mock(TransportClient.class);
    when(clientFactory.createClient(host, first.getFetchPort(), 0)).thenReturn(client);
    when(clientFactory.createClient(host, first.getFetchPort())).thenReturn(client);
    when(client.isActive()).thenReturn(true);
    ArrayList<Long> closedStreams = new ArrayList<>();
    doAnswer(
            invocation -> {
              PbBufferStreamEnd end =
                  TransportMessage.fromByteBuffer(invocation.getArgument(0)).getParsedPayload();
              closedStreams.add(end.getStreamId());
              return null;
            })
        .when(client)
        .sendRpc(any(ByteBuffer.class));
    when(client.sendRpcSync(any(ByteBuffer.class), anyLong()))
        .thenAnswer(
            invocation -> {
              assertEquals(Collections.singletonList(11L), closedStreams);
              PbOpenStream open =
                  TransportMessage.fromByteBuffer(invocation.getArgument(0)).getParsedPayload();
              assertFalse(open.getReadLocalShuffle());
              assertEquals(first.getFileName(), open.getFileName());
              assertEquals(0, open.getStartIndex());
              assertEquals(100, open.getEndIndex());
              PbStreamHandler remote =
                  PbStreamHandler.newBuilder().setStreamId(13).setNumChunks(1).build();
              return new TransportMessage(MessageType.STREAM_HANDLER, remote.toByteArray())
                  .toByteBuffer();
            });
    doAnswer(
            invocation -> {
              ChunkReceivedCallback callback = invocation.getArgument(3);
              ByteBuf data = Unpooled.wrappedBuffer(firstBatch);
              try {
                callback.onSuccess(0, new NettyManagedBuffer(data));
              } finally {
                data.release();
              }
              return null;
            })
        .when(client)
        .fetchChunk(eq(13L), eq(0), anyLong(), any(ChunkReceivedCallback.class));

    if (openFailure == null) {
      Set<PosixFilePermission> permissions = Files.getPosixFilePermissions(shared);
      try {
        Files.setPosixFilePermissions(shared, PosixFilePermissions.fromString("--x------"));
        assumeFalse("Test requires a user without directory read access", Files.isReadable(shared));
        try (CelebornInputStream stream =
            createInputStream(new ArrayList<>(Arrays.asList(first, second)), handlers, null)) {
          assertEquals(41, stream.read());
          assertEquals(42, stream.read());
          assertEquals(-1, stream.read());
        }
        assertEquals(Arrays.asList(11L, 13L, 12L), closedStreams);
      } finally {
        Files.setPosixFilePermissions(shared, permissions);
      }
    } else {
      Field pool = LocalPartitionReader.class.getDeclaredField("readLocalShufflePool");
      pool.setAccessible(true);
      Object original = pool.get(null);
      ThreadPoolExecutor immediate = mock(ThreadPoolExecutor.class);
      when(immediate.submit(any(Runnable.class)))
          .thenAnswer(
              invocation -> {
                invocation.<Runnable>getArgument(0).run();
                return null;
              });
      // Static mocks are thread-local, so execute the local open on this test thread.
      pool.set(null, immediate);
      try (MockedStatic<FileChannelUtils> channels =
          mockStatic(
              FileChannelUtils.class,
              withSettings().mockMaker(MockMakers.INLINE).defaultAnswer(CALLS_REAL_METHODS))) {
        channels
            .when(() -> FileChannelUtils.openReadableFileChannel(firstFile.toString()))
            .thenThrow(openFailure);
        try (CelebornInputStream stream =
            createInputStream(
                new ArrayList<>(Collections.singletonList(first)),
                new ArrayList<>(Collections.singletonList(handlers.get(0))),
                null)) {
          assertEquals(41, stream.read());
          assertEquals(-1, stream.read());
        }
        assertEquals(Arrays.asList(11L, 13L), closedStreams);
      } finally {
        pool.set(null, original);
      }
    }
    verify(client).sendRpcSync(any(ByteBuffer.class), anyLong());
    verify(shuffleClient, never()).excludeFailedFetchLocation(anyString(), any());
  }

  private static byte[] singleByteBatch(int batchId, int value) {
    return ByteBuffer.allocate(17)
        .order(ByteOrder.nativeOrder())
        .putInt(0)
        .putInt(0)
        .putInt(batchId)
        .putInt(1)
        .put((byte) value)
        .array();
  }

  private static PbStreamHandler localStream(long id, Path file) throws IOException {
    return PbStreamHandler.newBuilder()
        .setStreamId(id)
        .setFullPath(file.toString())
        .setNumChunks(1)
        .addChunkOffsets(0)
        .addChunkOffsets(Files.size(file))
        .build();
  }

  @Test
  public void testRangeReadFilterUsesPeerBitmapWhenPrimaryBitmapIsAbsent() {
    PartitionLocation primary = createPartitionLocation(PRIMARY_HOST);
    PartitionLocation replica = createPartitionLocation(REPLICA_HOST);
    RoaringBitmap peerBitmap = new RoaringBitmap();
    peerBitmap.add(5);
    replica.setMapIdBitMap(peerBitmap);
    primary.setPeer(replica);

    assertFalse(CelebornInputStream.shouldSkipLocation(true, 0, 10, primary));
    assertTrue(CelebornInputStream.shouldSkipLocation(true, 6, 10, primary));
  }

  @Test
  public void testRangeReadFilterUsesHalfOpenRange() {
    PartitionLocation location = createPartitionLocation(PRIMARY_HOST);
    RoaringBitmap bitmap = new RoaringBitmap();
    bitmap.add(5);
    bitmap.add(10);
    location.setMapIdBitMap(bitmap);

    assertFalse(CelebornInputStream.shouldSkipLocation(true, 5, 10, location));
    assertTrue(CelebornInputStream.shouldSkipLocation(true, 6, 10, location));
  }

  @Test
  public void testRangeReadFilterHandlesEmptyAndSentinelRanges() {
    PartitionLocation location = createPartitionLocation(PRIMARY_HOST);
    RoaringBitmap bitmap = new RoaringBitmap();
    bitmap.add(5);
    location.setMapIdBitMap(bitmap);

    assertTrue(CelebornInputStream.shouldSkipLocation(true, 5, 5, location));
    assertTrue(CelebornInputStream.shouldSkipLocation(true, 10, 5, location));
    assertTrue(CelebornInputStream.shouldSkipLocation(true, -1, -1, location));

    bitmap.add(-1);
    assertFalse(CelebornInputStream.shouldSkipLocation(true, -1, 0, location));
  }

  private CelebornInputStream createInputStream(String primaryHost, String replicaHost)
      throws IOException {
    return createInputStream(primaryHost, replicaHost, null);
  }

  private CelebornInputStream createInputStream(
      String primaryHost, String replicaHost, ExceptionMaker exceptionMaker) throws IOException {
    PartitionLocation primary = createPartitionLocation(primaryHost);
    PartitionLocation replica = createPartitionLocation(replicaHost);
    primary.setPeer(replica);
    replica.setPeer(primary);

    ArrayList<PartitionLocation> locations = new ArrayList<>();
    locations.add(primary);

    ArrayList<PbStreamHandler> streamHandlers = new ArrayList<>();
    streamHandlers.add(PbStreamHandler.newBuilder().setStreamId(123L).setNumChunks(10).build());

    return createInputStream(locations, streamHandlers, exceptionMaker);
  }

  private CelebornInputStream createInputStream(
      ArrayList<PartitionLocation> locations,
      ArrayList<PbStreamHandler> streamHandlers,
      ExceptionMaker exceptionMaker)
      throws IOException {
    return CelebornInputStream.create(
        conf,
        clientFactory,
        SHUFFLE_KEY,
        locations,
        streamHandlers,
        new int[] {0},
        new HashMap<>(),
        new HashMap<>(),
        0,
        1L,
        0,
        100,
        fetchExcludedWorkers,
        shuffleClient,
        1,
        1,
        0,
        exceptionMaker,
        new TestMetricsCallback(),
        false,
        Optional.<CryptoHandler>empty());
  }

  /**
   * Returns a mock TransportClient for the replica that responds to sendRpcSync with a valid
   * STREAM_HANDLER message, simulating a healthy replica worker.
   */
  private TransportClient mockReplicaClient() throws Exception {
    TransportClient client = mock(TransportClient.class);
    doNothing().when(client).sendRpc(any(ByteBuffer.class));
    PbStreamHandler replicaHandler =
        PbStreamHandler.newBuilder().setStreamId(456L).setNumChunks(10).build();
    ByteBuffer response =
        new TransportMessage(MessageType.STREAM_HANDLER, replicaHandler.toByteArray())
            .toByteBuffer();
    when(client.sendRpcSync(any(ByteBuffer.class), anyLong())).thenReturn(response);
    return client;
  }

  private PartitionLocation createPartitionLocation(String host) {
    PartitionLocation location =
        new PartitionLocation(
            0, 0, host, PORT, PORT + 1, PORT + 2, PORT + 3, PartitionLocation.Mode.PRIMARY);
    location.setStorageInfo(new StorageInfo(StorageInfo.Type.HDD, true, "/mnt/disk1/test"));
    return location;
  }

  private static class TestMetricsCallback implements MetricsCallback {
    @Override
    public void incBytesRead(long bytes) {}

    @Override
    public void incDuplicateBytesRead(long bytes) {}

    @Override
    public void incReadTime(long time) {}
  }
}
