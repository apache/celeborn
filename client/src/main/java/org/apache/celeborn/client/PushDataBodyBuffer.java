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

package org.apache.celeborn.client;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;

import io.netty.buffer.ByteBuf;

import org.apache.celeborn.common.network.buffer.ManagedBuffer;
import org.apache.celeborn.common.network.buffer.NettyManagedBuffer;

/**
 * Owns one send reference. A synchronous transport failure can race with conversion or with
 * OutboundPush dropping the write. Only a still-pending reference can be reclaimed by the sender.
 * The sender retains the buffer while pending, before submission. The outbound wrapper may retain
 * it again only after conversion has claimed it for encoding.
 */
final class PushDataBodyBuffer extends NettyManagedBuffer {
  private static final int PENDING = 0;
  private static final int ENCODED = 1;
  private static final int RELEASED = 2;

  private final AtomicInteger state = new AtomicInteger(PENDING);

  PushDataBodyBuffer(ByteBuf buf) {
    super(buf);
  }

  @Override
  public Object convertToNetty() throws IOException {
    claimForEncoding();
    return super.convertToNetty();
  }

  @Override
  public Object convertToNettyForSsl() throws IOException {
    claimForEncoding();
    return super.convertToNettyForSsl();
  }

  @Override
  public ManagedBuffer release() {
    // Before conversion, only the first release owns the send reference. After conversion the
    // outbound wrapper balances its own retains and releases.
    if (state.compareAndSet(PENDING, RELEASED) || state.get() == ENCODED) {
      super.release();
    }
    return this;
  }

  /** Reclaim a failed submission only if neither the encoder nor OutboundPush took it. */
  void releaseIfNotEncoded() {
    if (state.compareAndSet(PENDING, RELEASED)) {
      super.release();
    }
  }

  private void claimForEncoding() throws IOException {
    if (!state.compareAndSet(PENDING, ENCODED)) {
      throw new IOException("Push data body was released before it was encoded");
    }
  }
}
