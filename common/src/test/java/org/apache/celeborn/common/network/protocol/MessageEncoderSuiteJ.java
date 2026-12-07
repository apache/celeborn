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

package org.apache.celeborn.common.network.protocol;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

import java.io.IOException;
import java.nio.channels.ClosedChannelException;
import java.nio.file.Files;
import java.nio.file.Path;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.channel.DefaultFileRegion;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.unix.FileDescriptor;
import io.netty.channel.unix.UnixChannel;
import org.junit.Assume;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.celeborn.common.network.buffer.FileSegmentManagedBuffer;
import org.apache.celeborn.common.network.util.TransportConf;
import org.apache.celeborn.common.util.SecureLocalFileOperations;
import org.apache.celeborn.common.util.SecureLocalFileOperations.UnsupportedStorageDirectoryException;

public class MessageEncoderSuiteJ {
  @Rule public TemporaryFolder folder = new TemporaryFolder();

  @Test
  public void nativeWriteWaitsForThePreviousRegionBeforeSendingTheNextHeader() throws Exception {
    Path file = createNativeRegionFile();
    BlockingFileWriter writer = new BlockingFileWriter();
    EmbeddedChannel channel = new NativeChannel(writer);
    try {
      ChannelFuture first = channel.writeAndFlush(response(file, 0));
      ChannelFuture second = channel.writeAndFlush(response(file, 1));
      assertHeader(channel);
      assertNull(channel.readOutbound());
      DefaultFileRegion region = writer.region;
      assertTrue(region.isOpen());
      assertEquals(0, region.position());
      assertFalse(first.isDone());
      assertFalse(second.isDone());

      writer.complete(null);
      channel.runPendingTasks();
      assertFalse(region.isOpen());
      assertTrue(first.isSuccess());
      assertHeader(channel);
      assertTrue(writer.region.isOpen());
      assertEquals(1, writer.region.position());
      assertFalse(second.isDone());

      writer.complete(null);
      channel.runPendingTasks();
      assertTrue(second.isSuccess());
      assertNull(channel.readOutbound());
    } finally {
      channel.finishAndReleaseAll();
    }
  }

  @Test
  public void failedNativeWriteClosesTheChannelAndFailsQueuedResponses() throws Exception {
    assertQueuedNativeWriteFails(false);
  }

  @Test
  public void closingTheChannelReleasesTheNativeRegionAndFailsQueuedResponses() throws Exception {
    assertQueuedNativeWriteFails(true);
  }

  private void assertQueuedNativeWriteFails(boolean closeChannel) throws Exception {
    Path file = createNativeRegionFile();
    BlockingFileWriter writer = new BlockingFileWriter();
    EmbeddedChannel channel = new NativeChannel(writer);
    try {
      ChannelFuture first = channel.writeAndFlush(response(file, 0));
      ChannelFuture second = channel.writeAndFlush(response(file, 1));
      DefaultFileRegion region = writer.region;
      assertHeader(channel);
      assertNull(channel.readOutbound());
      if (closeChannel) {
        channel.close();
      } else {
        writer.complete(new IOException("Native write failed"));
      }
      channel.runPendingTasks();

      assertFalse(channel.isActive());
      assertFalse(region.isOpen());
      assertEquals(0, region.refCnt());
      assertNotNull(first.cause());
      assertNotNull(second.cause());
      assertNull(writer.region);
      assertNull(channel.readOutbound());
    } finally {
      channel.finishAndReleaseAll();
    }
  }

  private Path createNativeRegionFile() throws IOException {
    Path root = folder.getRoot().toPath().toRealPath();
    try {
      SecureLocalFileOperations.checkStorageDirectory(root);
    } catch (UnsupportedStorageDirectoryException unsupported) {
      Assume.assumeNoException(unsupported);
    }
    return Files.write(Files.createTempFile(root, "native-region-", ".data"), new byte[] {1, 2});
  }

  private static ChunkFetchSuccess response(Path file, int chunk) {
    TransportConf conf = mock(TransportConf.class);
    when(conf.lazyFileDescriptor()).thenReturn(true);
    return new ChunkFetchSuccess(
        new StreamChunkSlice(1, chunk),
        new FileSegmentManagedBuffer(conf, file.toFile(), chunk, 1));
  }

  private static void assertHeader(EmbeddedChannel channel) {
    ByteBuf header = channel.readOutbound();
    assertNotNull(header);
    header.release();
  }

  private static final class NativeChannel extends EmbeddedChannel implements UnixChannel {
    NativeChannel(BlockingFileWriter writer) {
      super(writer, MessageEncoder.INSTANCE);
    }

    @Override
    public FileDescriptor fd() {
      throw new UnsupportedOperationException("No native socket in the embedded channel");
    }
  }

  private static final class BlockingFileWriter extends ChannelDuplexHandler {
    private DefaultFileRegion region;
    private ChannelPromise pending;

    @Override
    public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise)
        throws Exception {
      if (msg instanceof DefaultFileRegion) {
        assertNull(region);
        region = (DefaultFileRegion) msg;
        pending = promise;
      } else if (msg instanceof ByteBuf && !((ByteBuf) msg).isReadable()) {
        // Netty's chunked writer emits an empty buffer when the input completes.
        ((ByteBuf) msg).release();
        promise.setSuccess();
      } else {
        super.write(ctx, msg, promise);
      }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
      if (region != null) complete(new ClosedChannelException());
      super.channelInactive(ctx);
    }

    void complete(Exception failure) {
      DefaultFileRegion written = region;
      ChannelPromise promise = pending;
      region = null;
      pending = null;
      written.release();
      if (failure == null) promise.setSuccess();
      else promise.setFailure(failure);
    }
  }
}
