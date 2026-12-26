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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.DefaultFileRegion;
import io.netty.channel.FileRegion;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.EncoderException;
import io.netty.handler.stream.ChunkedStream;
import org.junit.Test;

import org.apache.celeborn.common.network.buffer.FileSegmentManagedBuffer;
import org.apache.celeborn.common.network.buffer.ManagedBuffer;
import org.apache.celeborn.common.network.buffer.NettyManagedBuffer;
import org.apache.celeborn.common.network.util.TransportConf;

/**
 * Verifies that the message encoders release a converted body, and the reference on the message's
 * managed buffer, when encoding fails before an outbound message takes them over.
 */
public class MessageEncoderReleaseSuiteJ {

  /** Fails to allocate the frame header, after the body has already been converted. */
  private static ChannelHandlerContext contextFailingHeaderAllocation() {
    ByteBufAllocator failing = mock(ByteBufAllocator.class);
    when(failing.heapBuffer(anyInt()))
        .thenThrow(new IllegalStateException("mock header allocation failure"));
    ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
    when(ctx.alloc()).thenReturn(failing);
    return ctx;
  }

  private static PushData pushData(ByteBuf body) {
    return new PushData((byte) 0, "shuffleKey", "partitionId", new NettyManagedBuffer(body));
  }

  @Test
  public void testMessageEncoderReleasesBodyWhenEncodingFailsAfterConversion() {
    ByteBuf body = Unpooled.directBuffer(32).writeZero(32);
    List<Object> out = new ArrayList<>();
    assertThrows(
        IllegalStateException.class,
        () ->
            MessageEncoder.INSTANCE.encode(contextFailingHeaderAllocation(), pushData(body), out));
    assertTrue(out.isEmpty());
    assertEquals(0, body.refCnt());
  }

  @Test
  public void testSslMessageEncoderReleasesBodyWhenEncodingFailsAfterConversion() {
    ByteBuf body = Unpooled.directBuffer(32).writeZero(32);
    List<Object> out = new ArrayList<>();
    assertThrows(
        IllegalStateException.class,
        () ->
            SslMessageEncoder.INSTANCE.encode(
                contextFailingHeaderAllocation(), pushData(body), out));
    assertTrue(out.isEmpty());
    assertEquals(0, body.refCnt());
  }

  @Test
  public void testPartialHeaderAndBodyAreReleased() {
    ByteBuf body = Unpooled.directBuffer(32).writeZero(32);
    ByteBuf header = Unpooled.buffer(4, 4);
    ByteBufAllocator allocator = mock(ByteBufAllocator.class);
    when(allocator.heapBuffer(anyInt())).thenReturn(header);
    ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
    when(ctx.alloc()).thenReturn(allocator);
    List<Object> out = new ArrayList<>();

    assertThrows(
        IndexOutOfBoundsException.class,
        () -> MessageEncoder.INSTANCE.encode(ctx, pushData(body), out));
    assertTrue(out.isEmpty());
    assertEquals(0, header.refCnt());
    assertEquals(0, body.refCnt());
  }

  @Test
  public void testSslEncoderClosesConvertedStreamOnHeaderFailure() throws Exception {
    ManagedBuffer body = mock(ManagedBuffer.class);
    ChunkedStream stream = mock(ChunkedStream.class);
    when(body.convertToNettyForSsl()).thenReturn(stream);
    PushData push = new PushData((byte) 0, "shuffleKey", "partitionId", body);
    List<Object> out = new ArrayList<>();

    assertThrows(
        IllegalStateException.class,
        () -> SslMessageEncoder.INSTANCE.encode(contextFailingHeaderAllocation(), push, out));
    assertTrue(out.isEmpty());
    verify(stream).close();
    verify(body).release();
  }

  @Test
  public void testCleanupFailuresDoNotMaskHeaderFailure() throws Exception {
    ManagedBuffer body = mock(ManagedBuffer.class);
    InputStream stream = mock(InputStream.class);
    IOException closeFailure = new IOException("close");
    AssertionError releaseFailure = new AssertionError("release");
    when(body.convertToNettyForSsl()).thenReturn(stream);
    doThrow(closeFailure).when(stream).close();
    when(body.release()).thenThrow(releaseFailure);
    PushData push = new PushData((byte) 0, "shuffleKey", "partitionId", body);

    IllegalStateException failure =
        assertThrows(
            IllegalStateException.class,
            () ->
                SslMessageEncoder.INSTANCE.encode(
                    contextFailingHeaderAllocation(), push, new ArrayList<>()));
    assertEquals("mock header allocation failure", failure.getMessage());
    assertArrayEquals(new Throwable[] {closeFailure, releaseFailure}, failure.getSuppressed());
  }

  @Test
  public void testHeaderFailureClosesFileRegion() throws Exception {
    Path file = Files.createTempFile("celeborn-encoder", ".bin");
    try (FileChannel channel = FileChannel.open(file)) {
      DefaultFileRegion region = new DefaultFileRegion(channel, 0, 0);
      ManagedBuffer body = mock(ManagedBuffer.class);
      when(body.convertToNetty()).thenReturn(region);
      PushData push = new PushData((byte) 0, "shuffleKey", "partitionId", body);
      assertThrows(
          IllegalStateException.class,
          () ->
              MessageEncoder.INSTANCE.encode(
                  contextFailingHeaderAllocation(), push, new ArrayList<>()));
      assertEquals(0, region.refCnt());
      assertFalse(channel.isOpen());
      verify(body).release();
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void testConversionErrorReleasesManagedBody() throws Exception {
    ManagedBuffer body = mock(ManagedBuffer.class);
    AssertionError failure = new AssertionError("conversion");
    when(body.convertToNetty()).thenThrow(failure);
    PushData push = new PushData((byte) 0, "shuffleKey", "partitionId", body);
    assertSame(
        failure,
        assertThrows(
            AssertionError.class,
            () ->
                MessageEncoder.INSTANCE.encode(
                    contextFailingHeaderAllocation(), push, new ArrayList<>())));
    verify(body).release();
  }

  @Test
  public void testOutboundPushReleasesBodyOnceWhenWrapperRejectsIt() throws Exception {
    ManagedBuffer body = mock(ManagedBuffer.class);
    InputStream stream = mock(InputStream.class);
    // A stream is not a valid plaintext MessageWithHeader body.
    when(body.convertToNetty()).thenReturn(stream);
    OutboundPush push = new OutboundPush(new PushData((byte) 0, "shuffleKey", "partitionId", body));
    EmbeddedChannel channel = new EmbeddedChannel(MessageEncoder.INSTANCE);
    try {
      EncoderException failure =
          assertThrows(EncoderException.class, () -> channel.writeOutbound(push));
      assertTrue(failure.getCause() instanceof IllegalArgumentException);
      assertEquals(0, push.refCnt());
      verify(stream).close();
      verify(body).release();
    } finally {
      channel.finishAndReleaseAll();
    }
  }

  @Test
  public void testFailedFileRegionHandoffRemovesHeader() throws Exception {
    TransportConf conf = mock(TransportConf.class);
    when(conf.lazyFileDescriptor()).thenReturn(true);
    Path file = Files.createTempFile("celeborn-region", ".bin");
    try {
      FileSegmentManagedBuffer body = new FileSegmentManagedBuffer(conf, file.toFile(), 0, 0);
      PushData push = new PushData((byte) 0, "shuffleKey", "partitionId", body);
      ByteBuf header = Unpooled.buffer(8 + push.type().encodedLength() + push.encodedLength());
      ByteBufAllocator allocator = mock(ByteBufAllocator.class);
      when(allocator.heapBuffer(anyInt())).thenReturn(header);
      ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
      when(ctx.alloc()).thenReturn(allocator);
      List<Object> out =
          new ArrayList<Object>() {
            @Override
            public boolean add(Object value) {
              if (value instanceof FileRegion) {
                throw new IllegalStateException("region rejected");
              }
              return super.add(value);
            }
          };

      assertThrows(
          IllegalStateException.class, () -> MessageEncoder.INSTANCE.encode(ctx, push, out));
      assertTrue(out.isEmpty());
      assertEquals(0, header.refCnt());
    } finally {
      Files.deleteIfExists(file);
    }
  }
}
