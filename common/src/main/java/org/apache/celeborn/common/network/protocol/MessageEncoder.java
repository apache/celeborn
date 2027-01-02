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

import java.io.InputStream;
import java.util.List;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.channel.FileRegion;
import io.netty.handler.codec.MessageToMessageEncoder;
import io.netty.handler.stream.ChunkedStream;
import io.netty.util.ReferenceCountUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.celeborn.common.metrics.source.AbstractSource;
import org.apache.celeborn.common.network.buffer.FileSegmentManagedBuffer;

/**
 * Encoder used by the server side to encode server-to-client responses. This encoder is stateless
 * so it is safe to be shared by multiple threads.
 */
@ChannelHandler.Sharable
public final class MessageEncoder extends MessageToMessageEncoder<Message> {

  private static final Logger logger = LoggerFactory.getLogger(MessageEncoder.class);

  public static final MessageEncoder INSTANCE = new MessageEncoder();

  public AbstractSource source;

  private MessageEncoder() {}

  @Override
  public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise)
      throws Exception {
    super.write(ctx, OutboundPush.unwrap(msg), promise);
  }

  /**
   * * Encodes a Message by invoking its encode() method. For non-data messages, we will add one
   * ByteBuf to 'out' containing the total frame length, the message type, and the message itself.
   * In the case of a ChunkFetchSuccess, we will also add the ManagedBuffer corresponding to the
   * data to 'out', in order to enable zero-copy transfer.
   */
  @Override
  public void encode(ChannelHandlerContext ctx, Message in, List<Object> out) throws Exception {
    Object body = null;
    int bodyLength = 0;

    // If the message has a body, take it out to enable zero-copy transfer for the payload.
    if (in.body() != null) {
      try {
        bodyLength = (int) in.body().size();
        body = in.body().convertToNetty();
      } catch (Throwable e) {
        releaseOnEncodeFailure(in, null, null, e);
        if (e instanceof Exception && in instanceof ResponseMessage) {
          ResponseMessage resp = (ResponseMessage) in;
          // Re-encode this message as a failure response.
          String error = e.getMessage() != null ? e.getMessage() : "null";
          logger.error(
              String.format("Error processing %s for client %s", in, ctx.channel().remoteAddress()),
              e);
          encode(ctx, resp.createFailureResponse(error), out);
        } else {
          throw e;
        }
        return;
      }
    }

    ByteBuf header = null;
    try {
      header = encodeHeader(ctx, in, bodyLength);
      if (body != null) {
        if (body instanceof FileRegion && in.body() instanceof FileSegmentManagedBuffer) {
          // Emit header and FileRegion as separate objects so that native transports
          // (EPOLL, KQUEUE) can apply zero-copy sendfile/splice on the FileRegion directly.
          // When wrapped in MessageWithHeader, native transports fall into a generic
          // FileRegion.transferTo() fallback that copies data through user-space, bypassing
          // the optimized sendfile() path.
          //
          // This split is only safe when the ManagedBuffer is FileSegmentManagedBuffer,
          // whose release() is a no-op. Other ManagedBuffer types perform resource cleanup in
          // release() that must be tied to the write lifecycle via MessageWithHeader.deallocate().
          out.add(header);
          try {
            out.add(body);
          } catch (Throwable failure) {
            // Netty forwards any output left in the list even when encoding fails.
            out.remove(out.size() - 1);
            throw failure;
          }
        } else {
          // We transfer ownership of the reference on in.body() to MessageWithHeader.
          // This reference will be freed when MessageWithHeader.deallocate() is called.
          out.add(new MessageWithHeader(in.body(), header, body, bodyLength, source));
        }
      } else {
        out.add(header);
      }
    } catch (Throwable failure) {
      releaseOnEncodeFailure(in, body, header, failure);
      throw failure;
    }
  }

  static ByteBuf encodeHeader(ChannelHandlerContext ctx, Message in, int bodyLength) {
    Message.Type msgType = in.type();
    int encodedLength = in.encodedLength();
    int headerLength = 4 + msgType.encodedLength() + 4 + encodedLength;
    ByteBuf header = ctx.alloc().heapBuffer(headerLength);
    try {
      header.writeInt(encodedLength);
      msgType.encode(header);
      header.writeInt(bodyLength);
      in.encode(header);
      assert header.writableBytes() == 0;
      return header;
    } catch (Throwable failure) {
      ReferenceCountUtil.safeRelease(header);
      throw failure;
    }
  }

  // Only called before ownership passes to the outbound list.
  static void releaseOnEncodeFailure(Message in, Object body, ByteBuf header, Throwable failure) {
    ReferenceCountUtil.safeRelease(header);
    ReferenceCountUtil.safeRelease(body);
    try {
      if (body instanceof ChunkedStream) {
        ((ChunkedStream) body).close();
      } else if (body instanceof InputStream) {
        ((InputStream) body).close();
      }
    } catch (Throwable closeFailure) {
      if (closeFailure != failure) {
        failure.addSuppressed(closeFailure);
      }
    }
    try {
      if (in.body() != null) {
        in.body().release();
      }
    } catch (Throwable releaseFailure) {
      if (releaseFailure != failure) {
        failure.addSuppressed(releaseFailure);
      }
    }
  }

  public void setSource(AbstractSource source) {
    this.source = source;
  }
}
