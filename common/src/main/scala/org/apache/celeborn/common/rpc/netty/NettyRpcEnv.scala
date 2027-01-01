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

package org.apache.celeborn.common.rpc.netty

import java.io._
import java.net.InetSocketAddress
import java.nio.ByteBuffer
import java.util.concurrent._
import java.util.concurrent.atomic.AtomicBoolean
import javax.annotation.Nullable

import scala.collection.JavaConverters._
import scala.concurrent.{Future, Promise}
import scala.reflect.ClassTag
import scala.util.{DynamicVariable, Failure, Success}
import scala.util.control.NonFatal

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.client.MasterNotLeaderException
import org.apache.celeborn.common.exception.{CelebornException, CelebornIOException, CelebornRuntimeException}
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.network.TransportContext
import org.apache.celeborn.common.network.client._
import org.apache.celeborn.common.network.protocol.{RequestMessage => NRequestMessage, RpcRequest, SerdeVersion, TransportMessage}
import org.apache.celeborn.common.network.sasl.{SaslClientBootstrap, SaslServerBootstrap}
import org.apache.celeborn.common.network.sasl.registration.{RegistrationClientBootstrap, RegistrationServerBootstrap}
import org.apache.celeborn.common.network.server._
import org.apache.celeborn.common.protocol.RpcNameConstants
import org.apache.celeborn.common.rpc._
import org.apache.celeborn.common.serializer.{JavaSerializer, JavaSerializerInstance, SerializationStream}
import org.apache.celeborn.common.util.{ByteBufferInputStream, ByteBufferOutputStream, JavaUtils, ThreadUtils, Utils}

class NettyRpcEnv(
    val config: RpcEnvConfig,
    javaSerializerInstance: JavaSerializerInstance) extends RpcEnv(config) with Logging {

  val celebornConf = config.conf
  val securityContext = config.securityContext

  private[celeborn] val transportConf = Utils.fromCelebornConf(
    celebornConf.clone,
    config.transportModule,
    celebornConf.rpcIoThreads.getOrElse(config.numUsableCores))

  private val _rpcSource: RpcSource = new RpcSource(celebornConf, config.role)

  private[netty] val dispatcher: Dispatcher = new Dispatcher(this, _rpcSource)

  private var worker: RpcEndpoint = null

  // Visible for tests
  private[netty] val transportContext =
    try {
      new TransportContext(
        transportConf,
        new NettyRpcHandler(dispatcher, this),
        false,
        false,
        config.source.orNull)
    } catch {
      case e: Throwable if NonFatal(e) || e.isInstanceOf[LinkageError] =>
        Utils.tryLogNonFatalError { dispatcher.stop() }
        Utils.tryLogNonFatalError { _rpcSource.destroy() }
        throw e
    }

  private def createClientBootstraps(): java.util.List[TransportClientBootstrap] = {
    val bootstrapOpt = securityContext.flatMap(_.clientSaslContext.map { clientSaslContext =>
      if (clientSaslContext.addRegistrationBootstrap) {
        logInfo("Add registration client bootstrap")
        new RegistrationClientBootstrap(
          transportConf,
          clientSaslContext.appId,
          clientSaslContext.saslCredentials,
          clientSaslContext.registrationInfo)
      } else {
        logInfo("Add sasl client bootstrap")
        new SaslClientBootstrap(
          transportConf,
          clientSaslContext.appId,
          clientSaslContext.saslCredentials)
      }
    })
    bootstrapOpt.toList.asJava
  }

  val clientFactory =
    try {
      transportContext.createClientFactory(createClientBootstraps())
    } catch {
      case e: Throwable if NonFatal(e) || e.isInstanceOf[LinkageError] =>
        Utils.tryLogNonFatalError { transportContext.close() }
        Utils.tryLogNonFatalError { dispatcher.stop() }
        Utils.tryLogNonFatalError { _rpcSource.destroy() }
        throw e
    }

  private val timeoutScheduler =
    ThreadUtils.newDaemonSingleThreadScheduledExecutor("celeborn-netty-rpc-env-timeout-checker")

  // Because TransportClientFactory.createClient is blocking, we need to run it in this thread pool
  // to implement non-blocking send/ask.
  private[celeborn] val clientConnectionExecutor = ThreadUtils.newDaemonCachedThreadPool(
    "celeborn-netty-rpc-connection-executor",
    celebornConf.rpcConnectThreads)

  @volatile private var server: TransportServer = _

  private val stopped = new AtomicBoolean(false)

  private[netty] def isStopped: Boolean = stopped.get()

  /**
   * A map for [[RpcAddress]] and [[Outbox]]. When we are connecting to a remote [[RpcAddress]],
   * we just put messages to its [[Outbox]] to implement a non-blocking `send` method.
   */
  private val outboxes = JavaUtils.newConcurrentHashMap[RpcAddress, Outbox]()

  /**
   * Remove the address's Outbox and stop it.
   */
  private[celeborn] def removeOutbox(address: RpcAddress): Unit = {
    val outbox = outboxes.remove(address)
    if (outbox != null) {
      outbox.stop()
    }
  }

  private def createServerBootstraps(): java.util.List[TransportServerBootstrap] = {
    val bootstrapOpt = securityContext.flatMap(_.serverSaslContext.map { serverSaslContext =>
      if (serverSaslContext.addRegistrationBootstrap) {
        logInfo("Add registration server bootstrap")
        new RegistrationServerBootstrap(
          transportConf,
          serverSaslContext.secretRegistry)
      } else {
        logInfo("Add sasl server bootstrap")
        new SaslServerBootstrap(
          transportConf,
          serverSaslContext.secretRegistry)
      }
    })
    bootstrapOpt.toList.asJava
  }

  def startServer(bindAddress: String, port: Int): Unit = {
    server = transportContext.createServer(bindAddress, port, createServerBootstraps())
    dispatcher.registerRpcEndpoint(
      RpcEndpointVerifier.NAME,
      new RpcEndpointVerifier(this, dispatcher))
  }

  @Nullable
  override lazy val address: RpcAddress = {
    if (server != null) RpcAddress(config.advertiseAddress, server.getPort()) else null
  }

  override def setupEndpoint(name: String, endpoint: RpcEndpoint): RpcEndpointRef = {
    if (name == RpcNameConstants.WORKER_EP || name == RpcNameConstants.WORKER_INTERNAL_EP) {
      worker = endpoint
    }
    dispatcher.registerRpcEndpoint(name, endpoint)
  }

  def checkRegistered(): Boolean = {
    if (worker == null) {
      true
    } else {
      worker.checkRegistered()
    }
  }

  def asyncSetupEndpointRefByAddr(addr: RpcEndpointAddress): Future[RpcEndpointRef] = {
    val verifier = new NettyRpcEndpointRef(
      celebornConf,
      RpcEndpointAddress(addr.rpcAddress, RpcEndpointVerifier.NAME),
      this)
    verifier.ask[Boolean](RpcEndpointVerifier.CheckExistence(addr.name)).flatMap { find =>
      if (find) {
        Future.successful(new NettyRpcEndpointRef(celebornConf, addr, this))
      } else {
        Future.failed(new RpcEndpointNotFoundException(addr.toString))
      }
    }(ThreadUtils.sameThread)
  }

  override def stop(endpointRef: RpcEndpointRef): Unit = {
    require(endpointRef.isInstanceOf[NettyRpcEndpointRef])
    dispatcher.stop(endpointRef)
  }

  private def postToOutbox(receiver: NettyRpcEndpointRef, message: OutboxMessage): Unit = {
    if (receiver.client != null && receiver.client.isActive) {
      message.sendWith(receiver.client)
    } else {
      require(
        receiver.address != null,
        "Cannot send message to client endpoint with no listen address.")
      val targetOutbox = {
        val outbox = outboxes.get(receiver.address)
        if (outbox == null) {
          val newOutbox = new Outbox(this, receiver.address)
          val oldOutbox = outboxes.putIfAbsent(receiver.address, newOutbox)
          if (oldOutbox == null) {
            newOutbox
          } else {
            oldOutbox
          }
        } else {
          outbox
        }
      }
      if (stopped.get) {
        // It's possible that we put `targetOutbox` after stopping. So we need to clean it.
        outboxes.remove(receiver.address)
        val cause = new RpcEnvStoppedException()
        targetOutbox.stop(cause)
        message.onFailure(cause)
      } else {
        targetOutbox.send(message)
      }
    }
  }

  private[celeborn] def send(message: RequestMessage): Unit = {
    val remoteAddr = message.receiver.address
    if (remoteAddr == address) {
      // Message to a local RPC endpoint.
      try {
        dispatcher.postOneWayMessage(message, RpcMessageOrigin.local())
      } catch {
        case e: RpcEnvStoppedException => logDebug(e.getMessage)
      }
    } else {
      // Message to a remote RPC endpoint.
      postToOutbox(message.receiver, OneWayOutboxMessage(message.serialize(this)))
    }
  }

  private[celeborn] def createClient(address: RpcAddress): TransportClient = {
    clientFactory.createClient(address.host, address.port)
  }

  private[celeborn] def ask[T: ClassTag](
      message: RequestMessage,
      timeout: RpcTimeout): Future[T] = {
    val promise = Promise[Any]()
    val remoteAddr = message.receiver.address

    def onFailure(e: Throwable): Unit = {
      if (!promise.tryFailure(e)) {
        e match {
          case e: RpcEnvStoppedException => logDebug(s"Ignored failure: $e")
          case _ => logWarning(s"Ignored failure: $e")
        }
      }
    }

    def onSuccess(reply: Any): Unit = reply match {
      case RpcFailure(e) => onFailure(e)
      case rpcReply =>
        if (!promise.trySuccess(rpcReply)) {
          logWarning(s"Ignored message: ${reply.getClass.getCanonicalName}")
        }
    }

    try {
      if (remoteAddr == address) {
        val p = Promise[Any]()
        p.future.onComplete {
          case Success(response) => onSuccess(response)
          case Failure(e) => onFailure(e)
        }(ThreadUtils.sameThread)
        dispatcher.postLocalMessage(message, p)
      } else {
        val rpcMessage = RpcOutboxMessage(
          message.serialize(this),
          onFailure,
          (client, response) => {
            try {
              onSuccess(deserialize[Any](client, response))
            } catch {
              // The transport has already removed this request. Complete the promise here
              // so a rejected reply cannot turn into a timeout or an I/O retry.
              case e: InvalidClassException =>
                onFailure(new CelebornException("Rejected RPC response", e))
            }
          })
        postToOutbox(message.receiver, rpcMessage)
        promise.future.failed.foreach {
          case _: TimeoutException => rpcMessage.onTimeout()
          case _ =>
        }(ThreadUtils.sameThread)
      }

      val timeoutCancelable = timeoutScheduler.schedule(
        new Runnable {
          override def run(): Unit = {
            onFailure(new TimeoutException(s"Cannot receive any reply from ${remoteAddr} " +
              s"in ${timeout.duration}"))
          }
        },
        timeout.duration.toNanos,
        TimeUnit.NANOSECONDS)
      promise.future.onComplete { v =>
        timeoutCancelable.cancel(true)
      }(ThreadUtils.sameThread)
    } catch {
      case NonFatal(e) =>
        onFailure(e)
    }
    promise.future.mapTo[T].recover(timeout.addMessageIfTimeout(address))(ThreadUtils.sameThread)
  }

  private[celeborn] def serialize(content: Any): ByteBuffer = content match {
    case failure @ RpcFailure(error) if NettyRpcEnv.isProtocolException(error) =>
      // A Raft or protobuf cause must not make a leader redirect unreadable. Keep the
      // existing RpcFailure wire format and replace only non-protocol nested exceptions.
      val bytes = new ByteBufferOutputStream()
      val out = new ObjectOutputStream(bytes) {
        enableReplaceObject(true)

        override protected def replaceObject(obj: AnyRef): AnyRef = obj match {
          case cause: Throwable if !NettyRpcEnv.isProtocolException(cause) =>
            new CelebornException(cause.getMessage)
          case other => other
        }
      }
      try {
        out.writeObject(failure)
      } finally {
        out.close()
      }
      bytes.toByteBuffer
    case _ => javaSerializerInstance.serialize(content)
  }

  /**
   * Returns [[SerializationStream]] that forwards the serialized bytes to `out`.
   */
  private[celeborn] def serializeStream(out: OutputStream): SerializationStream = {
    javaSerializerInstance.serializeStream(out)
  }

  private[celeborn] def deserialize[T: ClassTag](client: TransportClient, bytes: ByteBuffer): T = {
    NettyRpcEnv.currentClient.withValue(client) {
      deserialize { () =>
        javaSerializerInstance.deserialize[T](bytes)
      }
    }
  }

  override def endpointRef(endpoint: RpcEndpoint): RpcEndpointRef = {
    dispatcher.getRpcEndpointRef(endpoint)
  }

  override def shutdown(): Unit = {
    cleanup()
  }

  override def awaitTermination(): Unit = {
    dispatcher.awaitTermination()
  }

  private def cleanup(): Unit = {
    if (!stopped.compareAndSet(false, true)) {
      return
    }

    val iter = outboxes.values().iterator()
    while (iter.hasNext()) {
      val outbox = iter.next()
      outboxes.remove(outbox.address)
      outbox.stop(new RpcEnvStoppedException())
    }
    if (timeoutScheduler != null) {
      timeoutScheduler.shutdownNow()
    }
    if (dispatcher != null) {
      dispatcher.stop()
    }
    if (server != null) {
      server.close()
    }
    if (clientFactory != null) {
      clientFactory.close()
    }
    if (null != transportContext) {
      transportContext.close();
    }
    if (clientConnectionExecutor != null) {
      clientConnectionExecutor.shutdownNow()
    }
    if (_rpcSource != null) {
      _rpcSource.destroy()
    }
  }

  override def deserialize[T](deserializationAction: () => T): T = {
    NettyRpcEnv.currentEnv.withValue(this) {
      deserializationAction()
    }
  }

  override def rpcSource(): RpcSource = _rpcSource

  override private[celeborn] def rpcMetricsSnapshot(
      endpointName: String): Option[RpcMetricsSnapshot] =
    dispatcher.endpointRpcMetrics(endpointName)
}

private[celeborn] object NettyRpcEnv extends Logging {
  // JDK 8 writes an unmodifiable list and its serializable superclass for empty
  // suppressed exceptions. Later JDKs must also be able to read that representation.
  private val jdk8SuppressedList =
    java.util.Collections.unmodifiableList(new java.util.LinkedList[Throwable]()).getClass

  // V1 control messages carry protobuf bytes. Only endpoint lookup, simple replies and
  // RpcFailure need other Java serialization descriptors. Keep array types exact as well.
  private[netty] val rpcTypes: java.util.Map[String, Class[_]] = Seq[Class[_]](
    classOf[TransportMessage],
    classOf[SerdeVersion],
    classOf[java.lang.Enum[_]],
    classOf[Array[Byte]],
    classOf[RpcEndpointVerifier.CheckExistence],
    classOf[java.lang.Boolean],
    classOf[java.lang.Integer],
    classOf[Number],
    classOf[String],
    classOf[RpcFailure],
    classOf[MasterNotLeaderException],
    classOf[CelebornException],
    classOf[CelebornIOException],
    classOf[CelebornRuntimeException],
    classOf[RpcTimeoutException],
    classOf[RpcEndpointNotFoundException],
    classOf[RpcEnvStoppedException],
    classOf[OutboxStoppedException],
    classOf[InterruptedException],
    classOf[CancellationException],
    classOf[CompletionException],
    classOf[TimeoutException],
    classOf[ExecutionException],
    classOf[RejectedExecutionException],
    classOf[IOException],
    classOf[ObjectStreamException],
    classOf[NotSerializableException],
    classOf[IllegalArgumentException],
    classOf[IllegalStateException],
    classOf[UnsupportedOperationException],
    classOf[SecurityException],
    classOf[RuntimeException],
    classOf[Exception],
    classOf[StackOverflowError],
    classOf[VirtualMachineError],
    classOf[Error],
    classOf[Throwable],
    classOf[StackTraceElement],
    classOf[Array[StackTraceElement]],
    jdk8SuppressedList,
    jdk8SuppressedList.getSuperclass,
    java.util.Collections.emptyList[Throwable]().getClass,
    classOf[java.util.ArrayList[_]]).map(cls => cls.getName -> cls).toMap[String, Class[_]].asJava

  private def isProtocolException(error: Throwable): Boolean =
    rpcTypes.get(error.getClass.getName) == error.getClass

  /**
   * When deserializing the [[NettyRpcEndpointRef]], it needs a reference to [[NettyRpcEnv]].
   * Use `currentEnv` to wrap the deserialization codes. E.g.,
   *
   * {{{
   *   NettyRpcEnv.currentEnv.withValue(this) {
   *     your deserialization codes
   *   }
   * }}}
   */
  private[celeborn] val currentEnv = new DynamicVariable[NettyRpcEnv](null)

  /**
   * Similar to `currentEnv`, this variable references the client instance associated with an
   * RPC, in case it's needed to find out the remote address during deserialization.
   */
  private[celeborn] val currentClient = new DynamicVariable[TransportClient](null)

}

private[celeborn] class NettyRpcEnvFactory extends RpcEnvFactory with Logging {

  def create(config: RpcEnvConfig): RpcEnv = {
    val celebornConf = config.conf
    // Use JavaSerializerInstance in multiple threads is safe. However, if we plan to support
    // KryoSerializer in future, we have to use ThreadLocal to store SerializerInstance
    val javaSerializerInstance =
      new JavaSerializer(celebornConf).newRpcInstance(NettyRpcEnv.rpcTypes)
    val nettyEnv = new NettyRpcEnv(config, javaSerializerInstance)
    val startNettyRpcEnv: Int => (NettyRpcEnv, Int) = { actualPort =>
      if (celebornConf.bindWildcardAddress) {
        logInfo(s"Starting RPC Server [${config.name}] on wildcard address with port" +
          s" $actualPort, and advertised endpoint ${config.advertiseAddress}:$actualPort")
      } else {
        logInfo(s"Starting RPC Server [${config.name}] on ${config.bindAddress}:$actualPort " +
          s"with advertised endpoint ${config.advertiseAddress}:$actualPort")
      }
      nettyEnv.startServer(config.bindAddress, actualPort)
      (nettyEnv, nettyEnv.address.port)
    }
    try {
      Utils.startServiceOnPort(config.port, startNettyRpcEnv, celebornConf, config.name)._1
    } catch {
      case NonFatal(e) =>
        nettyEnv.shutdown()
        throw e
    }
    nettyEnv
  }
}

/**
 * The NettyRpcEnv version of RpcEndpointRef.
 *
 * This class behaves differently depending on where it's created. On the node that "owns" the
 * RpcEndpoint, it's a simple wrapper around the RpcEndpointAddress instance.
 *
 * On other machines that receive a serialized version of the reference, the behavior changes. The
 * instance will keep track of the TransportClient that sent the reference, so that messages
 * to the endpoint are sent over the client connection, instead of needing a new connection to
 * be opened.
 *
 * The RpcAddress of this ref can be null; what that means is that the ref can only be used through
 * a client connection, since the process hosting the endpoint is not listening for incoming
 * connections. These refs should not be shared with 3rd parties, since they will not be able to
 * send messages to the endpoint.
 *
 * @param conf Spark configuration.
 * @param endpointAddress The address where the endpoint is listening.
 * @param nettyEnv The RpcEnv associated with this ref.
 */
class NettyRpcEndpointRef(
    @transient private val conf: CelebornConf,
    private val endpointAddress: RpcEndpointAddress,
    @transient @volatile private var nettyEnv: NettyRpcEnv)
  extends RpcEndpointRef(conf) {

  @transient @volatile var client: TransportClient = _

  override def address: RpcAddress =
    if (endpointAddress.rpcAddress != null) endpointAddress.rpcAddress else null

  private def readObject(in: ObjectInputStream): Unit = {
    in.defaultReadObject()
    nettyEnv = NettyRpcEnv.currentEnv.value
    client = NettyRpcEnv.currentClient.value
  }

  private def writeObject(out: ObjectOutputStream): Unit = {
    out.defaultWriteObject()
  }

  override def name: String = endpointAddress.name

  override def ask[T: ClassTag](message: Any, timeout: RpcTimeout): Future[T] = {
    nettyEnv.ask(new RequestMessage(nettyEnv.address, this, message), timeout)
  }

  override def send(message: Any): Unit = {
    require(message != null, "Message is null")
    nettyEnv.send(new RequestMessage(nettyEnv.address, this, message))
  }

  override def toString: String = s"NettyRpcEndpointRef(${endpointAddress})"

  final override def equals(that: Any): Boolean = that match {
    case other: NettyRpcEndpointRef => endpointAddress == other.endpointAddress
    case _ => false
  }

  final override def hashCode(): Int =
    if (endpointAddress == null) 0 else endpointAddress.hashCode()
}

/**
 * The message that is sent from the sender to the receiver.
 *
 * @param senderAddress the sender address. It's `null` if this message is from a client
 *                      `NettyRpcEnv`.
 * @param receiver the receiver of this message.
 * @param content the message content.
 */
private[celeborn] class RequestMessage(
    val senderAddress: RpcAddress,
    val receiver: NettyRpcEndpointRef,
    val content: Any) {

  /** Manually serialize [[RequestMessage]] to minimize the size. */
  def serialize(nettyEnv: NettyRpcEnv): ByteBuffer = {
    val bos = new ByteBufferOutputStream()
    val out = new DataOutputStream(bos)
    try {
      writeRpcAddress(out, senderAddress)
      writeRpcAddress(out, receiver.address)
      out.writeUTF(receiver.name)
      val msg = Utils.toTransportMessage(content)
      msg match {
        case transMsg: TransportMessage =>
          // Check if the msg is a TransportMessage with language-agnostic V2 serdeVersion.
          // If so, write the marker and the body explicitly.
          if (transMsg.getSerdeVersion == SerdeVersion.V2) {
            val out = new DataOutputStream(bos)
            out.writeByte(SerdeVersion.V2.getMarker)
            out.write(transMsg.toByteBuffer.array)
            out.close()
            return bos.toByteBuffer
          }
        case _ =>
      }
      val s = nettyEnv.serializeStream(out)
      try {
        s.writeObject(Utils.toTransportMessage(content))
      } finally {
        s.close()
      }
    } finally {
      out.close()
    }
    bos.toByteBuffer
  }

  private def writeRpcAddress(out: DataOutputStream, rpcAddress: RpcAddress): Unit = {
    if (rpcAddress == null) {
      out.writeBoolean(false)
    } else {
      out.writeBoolean(true)
      out.writeUTF(rpcAddress.host)
      out.writeInt(rpcAddress.port)
    }
  }

  override def toString: String = s"RequestMessage($senderAddress, $receiver, $content)"
}

private[celeborn] object RequestMessage {

  private def readRpcAddress(in: DataInputStream): RpcAddress = {
    val hasRpcAddress = in.readBoolean()
    if (hasRpcAddress) {
      RpcAddress(in.readUTF(), in.readInt())
    } else {
      null
    }
  }

  def apply(nettyEnv: NettyRpcEnv, client: TransportClient, bytes: ByteBuffer): RequestMessage = {
    val bis = new ByteBufferInputStream(bytes)
    val in = new DataInputStream(bis)
    try {
      val senderAddress = readRpcAddress(in)
      val endpointAddress = RpcEndpointAddress(readRpcAddress(in), in.readUTF())
      val ref = new NettyRpcEndpointRef(nettyEnv.config.conf, endpointAddress, nettyEnv)
      ref.client = client
      new RequestMessage(
        senderAddress,
        ref,
        // The remaining bytes in `bytes` are the message content.
        nettyEnv.deserialize(client, bytes))
    } finally {
      in.close()
    }
  }
}

/**
 * A response that indicates some failure happens in the receiver side.
 */
@SerialVersionUID(2793139166962436434L)
private[celeborn] case class RpcFailure(e: Throwable)

/**
 * Dispatches incoming RPCs to registered endpoints.
 *
 * The handler keeps track of all client instances that communicate with it, so that the RpcEnv
 * knows which `TransportClient` instance to use when sending RPCs to a client endpoint (i.e.,
 * one that is not listening for incoming connections, but rather needs to be contacted via the
 * client socket).
 *
 * Events are sent on a per-connection basis, so if a client opens multiple connections to the
 * RpcEnv, multiple connection / disconnection events will be created for that client (albeit
 * with different `RpcAddress` information).
 */
private[celeborn] class NettyRpcHandler(
    dispatcher: Dispatcher,
    nettyEnv: NettyRpcEnv) extends BaseMessageHandler with Logging {

  private val remoteOrigin = RpcMessageOrigin.remote(nettyEnv)

  // A variable to track the remote RpcEnv addresses of all clients
  private val remoteAddresses = JavaUtils.newConcurrentHashMap[RpcAddress, RpcAddress]()

  override def receive(
      client: TransportClient,
      requestMessage: NRequestMessage): Unit = {
    try {
      val message = requestMessage.body().nioByteBuffer()
      val messageToDispatch = internalReceive(client, message)
      dispatcher.postOneWayMessage(messageToDispatch, remoteOrigin)
    } catch {
      case e: Exception =>
        logError("Error while invoking NettyRpcHandler#receive() for one-way message.", e)
    }
  }

  override def receive(
      client: TransportClient,
      requestMessage: NRequestMessage,
      callback: RpcResponseCallback): Unit = {
    try {
      val message = requestMessage.body().nioByteBuffer()
      val messageToDispatch = internalReceive(client, message)
      dispatcher.postRemoteMessage(messageToDispatch, callback, client)
    } catch {
      case e: Exception =>
        val rpcReq = requestMessage.asInstanceOf[RpcRequest]
        logError("Error while invoking NettyRpcHandler#receive() on RPC id " + rpcReq.requestId, e)
        callback.onFailure(e)
    }
  }

  private def internalReceive(client: TransportClient, message: ByteBuffer): RequestMessage = {
    val addr = client.getChannel().remoteAddress().asInstanceOf[InetSocketAddress]
    assert(addr != null)
    val clientAddr = RpcAddress(addr.getHostString, addr.getPort)
    val requestMessage = RequestMessage(nettyEnv, client, message)
    if (requestMessage.senderAddress == null) {
      // Create a new message with the socket address of the client as the sender.
      new RequestMessage(clientAddr, requestMessage.receiver, requestMessage.content)
    } else {
      // The remote RpcEnv listens to some port, we should also fire a RemoteProcessConnected for
      // the listening address
      val remoteEnvAddress = requestMessage.senderAddress
      if (remoteAddresses.putIfAbsent(clientAddr, remoteEnvAddress) == null) {
        dispatcher.postToAll(RemoteProcessConnected(remoteEnvAddress))
      }
      requestMessage
    }
  }

  override def checkRegistered(): Boolean = {
    nettyEnv.checkRegistered()
  }

  override def exceptionCaught(cause: Throwable, client: TransportClient): Unit = {
    val addr = client.getChannel.remoteAddress().asInstanceOf[InetSocketAddress]
    if (addr != null) {
      val clientAddr = RpcAddress(addr.getHostString, addr.getPort)
      dispatcher.postToAll(RemoteProcessConnectionError(cause, clientAddr))
      // If the remove RpcEnv listens to some address, we should also fire a
      // RemoteProcessConnectionError for the remote RpcEnv listening address
      val remoteEnvAddress = remoteAddresses.get(clientAddr)
      if (remoteEnvAddress != null) {
        dispatcher.postToAll(RemoteProcessConnectionError(cause, remoteEnvAddress))
      }
    } else {
      // If the channel is closed before connecting, its remoteAddress will be null.
      // See java.net.Socket.getRemoteSocketAddress
      // Because we cannot get a RpcAddress, just log it
      logError("Exception before connecting to the client", cause)
    }
  }

  override def channelActive(client: TransportClient): Unit = {
    val addr = client.getChannel().remoteAddress().asInstanceOf[InetSocketAddress]
    assert(addr != null)
    val clientAddr = RpcAddress(addr.getHostString, addr.getPort)
    dispatcher.postToAll(RemoteProcessConnected(clientAddr))
  }

  override def channelInactive(client: TransportClient): Unit = {
    val addr = client.getChannel.remoteAddress().asInstanceOf[InetSocketAddress]
    if (addr != null) {
      val clientAddr = RpcAddress(addr.getHostString, addr.getPort)
      // When a follower master rejected the registration bootstrap, the Outbox's connect task
      // fails the pending messages with the MasterNotLeaderException, so the caller can follow
      // the redirect instead of seeing OutboxStoppedException.
      if (!client.isRejectedByFollower) {
        nettyEnv.removeOutbox(clientAddr)
      }
      dispatcher.postToAll(RemoteProcessDisconnected(clientAddr))
      val remoteEnvAddress = remoteAddresses.remove(clientAddr)
      // If the remove RpcEnv listens to some address, we should also  fire a
      // RemoteProcessDisconnected for the remote RpcEnv listening address
      if (remoteEnvAddress != null) {
        dispatcher.postToAll(RemoteProcessDisconnected(remoteEnvAddress))
      }
    } else {
      // If the channel is closed before connecting, its remoteAddress will be null. In this case,
      // we can ignore it since we don't fire "Associated".
      // See java.net.Socket.getRemoteSocketAddress
    }
  }
}
