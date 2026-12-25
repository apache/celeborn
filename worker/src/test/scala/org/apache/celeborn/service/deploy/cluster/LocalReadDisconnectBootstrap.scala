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

package org.apache.celeborn.service.deploy.cluster

import java.util.UUID
import java.util.concurrent.{CompletableFuture, ConcurrentHashMap, ConcurrentLinkedQueue}
import java.util.concurrent.atomic.AtomicInteger

import io.netty.channel.{Channel, ChannelDuplexHandler, ChannelHandlerContext, ChannelId, ChannelInboundHandlerAdapter, ChannelPromise}

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.network.protocol.{ChunkFetchRequest, RpcRequest, RpcResponse, TransportMessage}
import org.apache.celeborn.common.network.server.{BaseMessageHandler, TransportServerBootstrap}
import org.apache.celeborn.common.network.util.TransportConf
import org.apache.celeborn.common.protocol.{MessageType, PbBufferStreamEnd, PbOpenStream, PbStreamHandler, StreamType}
import org.apache.celeborn.service.deploy.worker.FetchHandler

private[cluster] object LocalReadDisconnectBootstrap {
  private val probeKey = "celeborn.test.localReadDisconnectProbe"
  private val probes = new ConcurrentHashMap[String, Probe]()

  case class LocalStream(channel: Channel, handler: PbStreamHandler)
  case class StreamEnd(channel: ChannelId, streamId: Long, wasRegistered: Boolean)

  class Probe extends AutoCloseable {
    private val id = UUID.randomUUID().toString
    val localStream = new CompletableFuture[LocalStream]()
    val networkOpens = new ConcurrentLinkedQueue[ChannelId]()
    val streamEnds = new ConcurrentLinkedQueue[StreamEnd]()
    val chunkFetches = new AtomicInteger()
    probes.put(id, this)

    def workerConf: Map[String, String] = Map(
      probeKey -> id,
      CelebornConf.TRANSPORT_SERVER_BOOTSTRAP_CLASSES.key.replace("<module>", "fetch") ->
        classOf[LocalReadDisconnectBootstrap].getName,
      CelebornConf.SHUFFLE_CHUNK_SIZE.key -> "8k")

    override def close(): Unit = {
      probes.remove(id)
    }
  }
}

/** Observe decoded traffic without changing the real Worker fetch handler or its responses. */
class LocalReadDisconnectBootstrap(conf: TransportConf) extends TransportServerBootstrap {
  import LocalReadDisconnectBootstrap._

  private val probe = probes.get(conf.getCelebornConf.getOption(probeKey).get)

  override def doBootstrap(channel: Channel, handler: BaseMessageHandler): BaseMessageHandler = {
    val streams = handler.asInstanceOf[FetchHandler].chunkStreamManager
    val observer = new ChannelDuplexHandler {
      override def channelRead(ctx: ChannelHandlerContext, msg: Any): Unit = {
        msg match {
          case request: RpcRequest =>
            val message = TransportMessage.fromByteBuffer(request.body().nioByteBuffer())
            message.getType match {
              case MessageType.OPEN_STREAM =>
                if (!message.getParsedPayload[PbOpenStream].getReadLocalShuffle) {
                  probe.networkOpens.add(channel.id())
                }
              case MessageType.BUFFER_STREAM_END =>
                val end = message.getParsedPayload[PbBufferStreamEnd]
                if (end.getStreamType == StreamType.ChunkStream) {
                  probe.streamEnds.add(StreamEnd(
                    channel.id(),
                    end.getStreamId,
                    streams.getStreamState(end.getStreamId) != null))
                }
              case MessageType.CHUNK_FETCH_REQUEST =>
                probe.chunkFetches.incrementAndGet()
              case _ =>
            }
          case _: ChunkFetchRequest =>
            probe.chunkFetches.incrementAndGet()
          case _ =>
        }
        ctx.fireChannelRead(msg)
      }

      override def write(
          ctx: ChannelHandlerContext,
          msg: Any,
          promise: ChannelPromise): Unit = {
        msg match {
          case response: RpcResponse =>
            val message = TransportMessage.fromByteBuffer(response.body().nioByteBuffer())
            if (message.getType == MessageType.STREAM_HANDLER) {
              val stream = message.getParsedPayload[PbStreamHandler]
              if (stream.getFullPath.nonEmpty) {
                probe.localStream.complete(LocalStream(channel, stream))
              }
            }
          case _ =>
        }
        ctx.write(msg, promise)
      }
    }
    channel.pipeline().addLast(new ChannelInboundHandlerAdapter {
      override def channelActive(ctx: ChannelHandlerContext): Unit = {
        // The transport installs its encoder and decoder after bootstrap.
        ctx.pipeline().addBefore("handler", "localReadDisconnectProbe", observer)
        ctx.fireChannelActive()
        ctx.pipeline().remove(this)
      }
    })
    handler
  }
}
