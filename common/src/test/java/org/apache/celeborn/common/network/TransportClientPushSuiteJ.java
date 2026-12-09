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

import java.nio.channels.ClosedChannelException;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.channel.ChannelFuture;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.stream.ChunkedWriteHandler;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.celeborn.common.network.buffer.NettyManagedBuffer;
import org.apache.celeborn.common.network.client.RpcResponseCallback;
import org.apache.celeborn.common.network.client.TransportClient;
import org.apache.celeborn.common.network.client.TransportResponseHandler;
import org.apache.celeborn.common.network.protocol.MessageEncoder;
import org.apache.celeborn.common.network.protocol.OutboundPush;
import org.apache.celeborn.common.network.protocol.PushData;
import org.apache.celeborn.common.network.protocol.PushMergedData;
import org.apache.celeborn.common.network.protocol.SslMessageEncoder;
import org.apache.celeborn.common.network.util.TransportConf;

@RunWith(Parameterized.class)
public class TransportClientPushSuiteJ {
  @Parameterized.Parameters(name = "merged={0}, workerReference={1}")
  public static Object[][] parameters() {
    return new Object[][] {{false, false}, {false, true}, {true, false}, {true, true}};
  }

  @Parameterized.Parameter public boolean merged;

  @Parameterized.Parameter(1)
  public boolean workerReference;

  @Test
  public void closeBeforeEncoding() {
    checkSend(
        new EmbeddedChannel(MessageEncoder.INSTANCE) {
          @Override
          public ChannelFuture writeAndFlush(Object msg) {
            // Close with the send reference still in the outbound wrapper.
            assertTrue(msg instanceof OutboundPush);
            close().syncUninterruptibly();
            return super.writeAndFlush(msg);
          }
        },
        true);
  }

  @Test
  public void releaseAfterPlaintextEncoding() {
    checkSend(new EmbeddedChannel(MessageEncoder.INSTANCE), false);
  }

  @Test
  public void releaseAfterSslEncoding() {
    checkSend(new EmbeddedChannel(new ChunkedWriteHandler(), SslMessageEncoder.INSTANCE), false);
  }

  private void checkSend(EmbeddedChannel channel, boolean closeBeforeEncoding) {
    TransportResponseHandler handler =
        new TransportResponseHandler(mock(TransportConf.class), channel);
    TransportClient client = new TransportClient(channel, handler);
    RpcResponseCallback callback = mock(RpcResponseCallback.class);
    channel.closeFuture().addListener(f -> handler.channelInactive());

    ByteBuf bytes = PooledByteBufAllocator.DEFAULT.directBuffer(1).writeByte(42);
    NettyManagedBuffer body = new NettyManagedBuffer(bytes);
    if (workerReference) {
      body.retain(); // Worker keeps the original and sends the extra reference to the replica.
    }
    try {
      ChannelFuture write =
          merged
              ? client.pushMergedData(
                  new PushMergedData((byte) 1, "shuffle", new String[] {"p"}, new int[] {0}, body),
                  30000,
                  callback)
              : client.pushData(new PushData((byte) 1, "shuffle", "p", body), 30000, callback);
      write.awaitUninterruptibly();
      if (closeBeforeEncoding) {
        assertTrue(write.cause() instanceof ClosedChannelException);
      } else {
        assertTrue(write.isSuccess());
        assertFalse(channel.outboundMessages().isEmpty());
      }
      channel.finishAndReleaseAll();
      verify(callback).onFailure(any());
      assertEquals(0, handler.numOutstandingRequests());

      assertEquals(workerReference ? 1 : 0, bytes.refCnt());
      if (workerReference) {
        assertEquals(42, bytes.readByte());
        assertTrue(bytes.release());
      }
    } finally {
      channel.finishAndReleaseAll();
      if (bytes.refCnt() > 0) {
        bytes.release(bytes.refCnt());
      }
    }
  }
}
