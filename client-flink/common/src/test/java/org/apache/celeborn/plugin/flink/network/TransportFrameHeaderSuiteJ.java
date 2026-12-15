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

package org.apache.celeborn.plugin.flink.network;

import static org.junit.Assert.*;

import java.util.Arrays;
import java.util.concurrent.ConcurrentHashMap;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.Test;

import org.apache.celeborn.common.network.protocol.Message;
import org.apache.celeborn.common.network.protocol.RpcFailure;
import org.apache.celeborn.common.network.util.FrameDecoder;

public class TransportFrameHeaderSuiteJ {
  @Test
  public void validatesBothSizesBeforeReadingTheFrame() {
    for (int[] sizes :
        new int[][] {
          {-1, 1}, {1, -1}, {0, 0}, {1, Integer.MAX_VALUE - 1}, {2, Integer.MAX_VALUE}
        }) {
      TransportFrameDecoderWithBufferSupplier decoder =
          new TransportFrameDecoderWithBufferSupplier(new ConcurrentHashMap<>());
      EmbeddedChannel channel = new EmbeddedChannel(decoder);
      try {
        ByteBuf header = Unpooled.buffer(FrameDecoder.HEADER_SIZE);
        header.writeInt(sizes[0]);
        Message.Type.RPC_FAILURE.encode(header);
        header.writeInt(sizes[1]);
        assertThrows(IllegalArgumentException.class, () -> channel.writeInbound(header));
        assertEquals(0, header.refCnt());
      } finally {
        channel.finishAndReleaseAll();
      }
    }
  }

  @Test
  public void growsMetadataBufferAsBytesArrive() {
    TransportFrameDecoderWithBufferSupplier decoder =
        new TransportFrameDecoderWithBufferSupplier(new ConcurrentHashMap<>());
    EmbeddedChannel channel = new EmbeddedChannel(decoder);
    char[] text = new char[256];
    Arrays.fill(text, 'x');
    RpcFailure expected = new RpcFailure(17L, new String(text));
    ByteBuf encoded = Unpooled.buffer();
    try {
      encoded.writeInt(expected.encodedLength());
      expected.type().encode(encoded);
      encoded.writeInt(0);
      expected.encode(encoded);
      int initialCapacity = decoder.metadataBufferCapacity();
      assertTrue(initialCapacity < expected.encodedLength());
      assertFalse(channel.writeInbound(encoded.readBytes(Integer.BYTES)));
      assertFalse(
          channel.writeInbound(encoded.readBytes(FrameDecoder.HEADER_SIZE - Integer.BYTES)));
      assertEquals(initialCapacity, decoder.metadataBufferCapacity());

      assertFalse(channel.writeInbound(encoded.readBytes(initialCapacity + 1)));
      assertTrue(decoder.metadataBufferCapacity() > initialCapacity);
      assertTrue(decoder.metadataBufferCapacity() < expected.encodedLength());
      assertTrue(channel.writeInbound(encoded.readRetainedSlice(encoded.readableBytes())));
      assertEquals(expected, channel.readInbound());
    } finally {
      encoded.release();
      channel.finishAndReleaseAll();
    }
  }
}
