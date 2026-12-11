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

package org.apache.celeborn.common.network;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.WritableByteChannel;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.FileRegion;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.stream.ChunkedWriteHandler;
import io.netty.util.ReferenceCountUtil;
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.celeborn.common.network.buffer.NettyManagedBuffer;
import org.apache.celeborn.common.network.client.RpcResponseCallback;
import org.apache.celeborn.common.network.client.TransportClient;
import org.apache.celeborn.common.network.client.TransportResponseHandler;
import org.apache.celeborn.common.network.protocol.Message;
import org.apache.celeborn.common.network.protocol.MessageEncoder;
import org.apache.celeborn.common.network.protocol.OutboundPush;
import org.apache.celeborn.common.network.protocol.PushData;
import org.apache.celeborn.common.network.protocol.PushMergedData;
import org.apache.celeborn.common.network.protocol.SslMessageEncoder;
import org.apache.celeborn.common.network.util.TransportConf;
import org.apache.celeborn.common.network.util.TransportFrameDecoder;

@RunWith(Parameterized.class)
public class TransportClientPushSuiteJ {
  @Parameterized.Parameters(name = "merged={0}, workerReference={1}")
  public static Object[][] parameters() {
    return new Object[][] {{false, false}, {false, true}, {true, false}, {true, true}};
  }

  @Parameterized.Parameter public boolean merged;

  @Parameterized.Parameter(1)
  public boolean workerReference;

  private final RpcResponseCallback callback = mock(RpcResponseCallback.class);
  private final ByteBuf bytes = PooledByteBufAllocator.DEFAULT.directBuffer(1).writeByte(42);
  private EmbeddedChannel channel;
  private TransportResponseHandler handler;
  private long requestId;

  @After
  public void tearDown() {
    if (channel != null) {
      channel.finishAndReleaseAll();
    }
    if (bytes.refCnt() > 0) {
      bytes.release(bytes.refCnt());
    }
  }

  @Test
  public void closeBeforeEncoding() {
    channel =
        new EmbeddedChannel(MessageEncoder.INSTANCE) {
          @Override
          public ChannelFuture writeAndFlush(Object msg) {
            assertTrue(msg instanceof OutboundPush);
            close().syncUninterruptibly();
            return super.writeAndFlush(msg);
          }
        };
    assertTrue(send().cause() instanceof ClosedChannelException);
    assertPushFailed();
    assertSendReferenceReleased();
  }

  @Test
  public void releaseAfterPlaintextEncoding() throws IOException {
    checkEncodedPush(false);
  }

  @Test
  public void releaseAfterSslEncoding() throws IOException {
    checkEncodedPush(true);
  }

  @Test
  public void failAfterPlaintextEncoding() {
    checkDownstreamFailure(false);
  }

  @Test
  public void failAfterSslEncoding() {
    checkDownstreamFailure(true);
  }

  private static EmbeddedChannel encoderChannel(boolean ssl) {
    return ssl
        ? new EmbeddedChannel(new ChunkedWriteHandler(), SslMessageEncoder.INSTANCE)
        : new EmbeddedChannel(MessageEncoder.INSTANCE);
  }

  private ChannelFuture send() {
    handler = new TransportResponseHandler(mock(TransportConf.class), channel);
    TransportClient client = new TransportClient(channel, handler);
    channel.closeFuture().addListener(f -> handler.channelInactive());
    NettyManagedBuffer body = new NettyManagedBuffer(bytes);
    if (workerReference) {
      body.retain(); // Worker keeps the original and sends the extra reference to the replica.
    }
    ChannelFuture write;
    if (merged) {
      PushMergedData push =
          new PushMergedData((byte) 1, "shuffle", new String[] {"p"}, new int[] {0}, body);
      write = client.pushMergedData(push, 30000, callback);
      requestId = push.requestId;
    } else {
      PushData push = new PushData((byte) 1, "shuffle", "p", body);
      write = client.pushData(push, 30000, callback);
      requestId = push.requestId;
    }
    return write.awaitUninterruptibly();
  }

  private void checkEncodedPush(boolean ssl) throws IOException {
    channel = encoderChannel(ssl);
    assertTrue(send().isSuccess());
    Object output = channel.readOutbound();
    EmbeddedChannel decoder = new EmbeddedChannel(new TransportFrameDecoder());
    try {
      ByteBuf frame;
      if (ssl) {
        assertTrue(output instanceof ByteBuf);
        frame = ((ByteBuf) output).retainedDuplicate();
      } else {
        assertTrue(output instanceof FileRegion);
        FileRegion region = (FileRegion) output;
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        try (WritableByteChannel target = Channels.newChannel(wire)) {
          while (region.transferred() < region.count()) {
            assertTrue(region.transferTo(target, region.transferred()) > 0);
          }
        }
        frame = Unpooled.wrappedBuffer(wire.toByteArray());
      }
      assertTrue(decoder.writeInbound(frame));
      Message decoded = decoder.readInbound();
      try {
        assertEquals(
            merged ? Message.Type.PUSH_MERGED_DATA : Message.Type.PUSH_DATA, decoded.type());
        assertEquals(
            requestId,
            merged ? ((PushMergedData) decoded).requestId : ((PushData) decoded).requestId);
        assertEquals(ByteBuffer.wrap(new byte[] {42}), decoded.body().nioByteBuffer());
      } finally {
        decoded.body().release();
      }
      assertTrue(channel.outboundMessages().isEmpty());
    } finally {
      decoder.finishAndReleaseAll();
      ReferenceCountUtil.release(output);
    }
    assertSendReferenceReleased();
  }

  private void checkDownstreamFailure(boolean ssl) {
    channel = encoderChannel(ssl);
    IOException failure = new IOException("downstream write failed");
    // Outbound writes traverse the pipeline from tail to head.
    channel
        .pipeline()
        .addFirst(
            new ChannelOutboundHandlerAdapter() {
              @Override
              public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
                try {
                  assertTrue(ssl ? msg instanceof ByteBuf : msg instanceof FileRegion);
                } finally {
                  ReferenceCountUtil.release(msg);
                }
                promise.setFailure(failure);
              }
            });
    assertSame(failure, send().cause());
    assertPushFailed();
    assertSendReferenceReleased();
  }

  private void assertPushFailed() {
    verify(callback).onFailure(any());
    verifyNoMoreInteractions(callback);
    assertEquals(0, handler.numOutstandingRequests());
  }

  private void assertSendReferenceReleased() {
    assertEquals(workerReference ? 1 : 0, bytes.refCnt());
    if (workerReference) {
      assertEquals(42, bytes.readByte());
      assertTrue(bytes.release());
    }
  }
}
