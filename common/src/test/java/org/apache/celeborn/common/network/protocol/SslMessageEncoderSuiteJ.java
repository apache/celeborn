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

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.stream.ChunkedStream;
import io.netty.handler.stream.ChunkedWriteHandler;
import io.netty.util.ReferenceCountUtil;
import org.junit.Test;

import org.apache.celeborn.common.network.buffer.ManagedBuffer;
import org.apache.celeborn.common.network.buffer.NettyManagedBuffer;
import org.apache.celeborn.common.network.util.TransportFrameDecoder;

/**
 * Verifies reference counting correctness in SslMessageEncoder.encode() for messages with a
 * NettyManagedBuffer body.
 *
 * <p>When convertToNettyForSsl() returns a ByteBuf, the encoder wraps it in an
 * EncryptedMessageWithHeader whose close() releases the ManagedBuffer. This mirrors the non-SSL
 * MessageEncoder which uses MessageWithHeader.deallocate().
 */
public class SslMessageEncoderSuiteJ {

  /**
   * Core regression test: encoding a PushData with a NettyManagedBuffer body must leave the
   * underlying ByteBuf at refCnt=0 after Netty reads and closes the EncryptedMessageWithHeader.
   */
  @Test
  public void testNettyManagedBufferBodyIsReleasedAfterEncoding() throws Exception {
    ByteBuf bodyBuf = Unpooled.copyLong(1L);
    assertEquals(1, bodyBuf.refCnt());

    PushData pushData =
        new PushData((byte) 0, "shuffleKey", "partitionId", new NettyManagedBuffer(bodyBuf));

    ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
    when(ctx.alloc()).thenReturn(UnpooledByteBufAllocator.DEFAULT);

    List<Object> out = new ArrayList<>();
    SslMessageEncoder.INSTANCE.encode(ctx, pushData, out);

    assertEquals(1, out.size());
    assertTrue(out.get(0) instanceof EncryptedMessageWithHeader);

    EncryptedMessageWithHeader msg = (EncryptedMessageWithHeader) out.get(0);

    // convertToNettyForSsl() called retain on a duplicate, so refCnt is 2
    // (original + duplicate). The ManagedBuffer has not been released yet — that
    // happens when close() is called.
    assertEquals(2, bodyBuf.refCnt());

    // Simulate Netty's ChunkedWriteHandler: read the chunk, then release it.
    ByteBuf chunk = msg.readChunk(UnpooledByteBufAllocator.DEFAULT);
    assertNotNull(chunk);
    assertTrue(msg.isEndOfInput());
    ReferenceCountUtil.release(chunk);

    // Simulate Netty closing the ChunkedInput after transfer completes.
    msg.close();

    // After close(), the ManagedBuffer is released, bringing refCnt to 0.
    assertEquals(0, bodyBuf.refCnt());
  }

  @Test
  public void testSslMessageEncoderReleasesByteBufBody() throws IOException {
    testSslMessageEncoderReleasesByteBufBody(Unpooled.copyLong(42));
    testSslMessageEncoderReleasesByteBufBody(Unpooled.buffer(0));
    testSslMessageEncoderReleasesByteBufBody(PooledByteBufAllocator.DEFAULT.buffer(0));
    encodeAndVerifyOneWayMessage(NettyManagedBuffer.EmptyBuffer, new byte[0], () -> {});
  }

  private void testSslMessageEncoderReleasesByteBufBody(ByteBuf body) throws IOException {
    byte[] expectedBytes = new byte[body.readableBytes()];
    body.getBytes(body.readerIndex(), expectedBytes);
    encodeAndVerifyOneWayMessage(
        new NettyManagedBuffer(body), expectedBytes, () -> assertEquals(1, body.refCnt()));
    assertEquals(0, body.refCnt());
  }

  @Test
  public void testSslMessageEncoderClosesZeroLengthStreamBody() throws IOException {
    testSslMessageEncoderClosesZeroLengthStreamBody(false);
    testSslMessageEncoderClosesZeroLengthStreamBody(true);
  }

  private void testSslMessageEncoderClosesZeroLengthStreamBody(boolean chunked) throws IOException {
    AtomicBoolean closed = new AtomicBoolean(false);
    AtomicBoolean released = new AtomicBoolean(false);
    ManagedBuffer zeroLengthStreamBuffer =
        new ManagedBuffer() {
          @Override
          public long size() {
            return 0;
          }

          @Override
          public ByteBuffer nioByteBuffer() {
            return ByteBuffer.allocate(0);
          }

          @Override
          public InputStream createInputStream() {
            return new ByteArrayInputStream(new byte[0]) {
              @Override
              public void close() throws IOException {
                closed.set(true);
                super.close();
              }
            };
          }

          @Override
          public ManagedBuffer retain() {
            return this;
          }

          @Override
          public ManagedBuffer release() {
            released.set(true);
            return this;
          }

          @Override
          public Object convertToNetty() {
            return Unpooled.EMPTY_BUFFER;
          }

          @Override
          public Object convertToNettyForSsl() {
            InputStream stream = createInputStream();
            return chunked ? new ChunkedStream(stream) : stream;
          }
        };

    encodeAndVerifyOneWayMessage(zeroLengthStreamBuffer, new byte[0], () -> {});
    assertTrue(closed.get());
    assertTrue(released.get());
  }

  private void encodeAndVerifyOneWayMessage(
      ManagedBuffer body, byte[] expectedBytes, Runnable beforeRelease) throws IOException {
    EmbeddedChannel channel =
        new EmbeddedChannel(new ChunkedWriteHandler(), SslMessageEncoder.INSTANCE);
    EmbeddedChannel decoder = new EmbeddedChannel(new TransportFrameDecoder());
    try {
      assertTrue(channel.writeOutbound(new OneWayMessage(body)));
      ByteBuf encoded = channel.readOutbound();
      assertNotNull(encoded);
      assertNull(channel.readOutbound());
      beforeRelease.run();
      try {
        assertTrue(decoder.writeInbound(encoded.retainedDuplicate()));
        Message decoded = decoder.readInbound();
        assertTrue(decoded instanceof OneWayMessage);
        try {
          assertEquals(expectedBytes.length, decoded.body().size());
          byte[] actualBytes = new byte[(int) decoded.body().size()];
          decoded.body().nioByteBuffer().get(actualBytes);
          assertArrayEquals(expectedBytes, actualBytes);
        } finally {
          decoded.body().release();
        }
      } finally {
        encoded.release();
      }
    } finally {
      decoder.finishAndReleaseAll();
      channel.finishAndReleaseAll();
    }
  }
}
