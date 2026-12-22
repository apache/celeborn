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

import java.nio.charset.StandardCharsets;

import org.apache.flink.shaded.netty4.io.netty.buffer.ByteBuf;
import org.apache.flink.shaded.netty4.io.netty.buffer.Unpooled;
import org.junit.Test;

import org.apache.celeborn.common.network.protocol.Message;
import org.apache.celeborn.common.network.protocol.RpcFailure;
import org.apache.celeborn.common.network.protocol.TransportableError;

public class MessageDecoderExtSuiteJ {
  @Test
  public void rejectsInvalidErrorLengths() {
    for (Message.Type type :
        new Message.Type[] {Message.Type.RPC_FAILURE, Message.Type.TRANSPORTABLE_ERROR}) {
      for (int length : new int[] {-1, 2}) {
        ByteBuf metadata = Unpooled.buffer();
        try {
          metadata.writeLong(17).writeInt(length).writeByte(0);
          assertThrows(
              IllegalArgumentException.class,
              () -> MessageDecoderExt.decode(type, metadata, false));
        } finally {
          metadata.release();
        }
      }
    }
  }

  @Test
  public void decodesEmptyAndUtf8ErrorMessages() {
    for (String text : new String[] {"", "échec"}) {
      byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
      ByteBuf metadata = Unpooled.buffer();
      try {
        metadata.writeLong(17).writeInt(bytes.length).writeBytes(bytes);
        RpcFailure rpc =
            (RpcFailure)
                MessageDecoderExt.decode(Message.Type.RPC_FAILURE, metadata.duplicate(), false);
        assertEquals(17L, rpc.requestId);
        assertEquals(text, rpc.errorString);
        TransportableError error =
            (TransportableError)
                MessageDecoderExt.decode(Message.Type.TRANSPORTABLE_ERROR, metadata, false);
        assertEquals(17L, error.getStreamId());
        assertEquals(text, error.getErrorMessage());
      } finally {
        metadata.release();
      }
    }
  }
}
