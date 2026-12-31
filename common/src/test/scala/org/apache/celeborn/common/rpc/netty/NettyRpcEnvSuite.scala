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

import java.io.{InvalidClassException, IOException}
import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.util.Date
import java.util.concurrent.{CancellationException, CompletionException, ExecutionException, LinkedBlockingQueue, RejectedExecutionException, TimeUnit}

import scala.concurrent.duration._

import com.google.common.base.Throwables
import org.mockito.Mockito.mock
import org.scalatest.concurrent.{Signaler, ThreadSignaler, TimeLimits}

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.client.MasterNotLeaderException
import org.apache.celeborn.common.exception.{CelebornException, CelebornRuntimeException}
import org.apache.celeborn.common.metrics.source.Role
import org.apache.celeborn.common.network.client.TransportClient
import org.apache.celeborn.common.network.protocol.SerdeVersion
import org.apache.celeborn.common.network.sasl.SecretRegistry
import org.apache.celeborn.common.network.sasl.registration.RegistrationInfo
import org.apache.celeborn.common.protocol.{PbRegisterWorkerResponse, TransportModuleConstants}
import org.apache.celeborn.common.protocol.message.ControlMessages.RegisterShuffle
import org.apache.celeborn.common.rpc._
import org.apache.celeborn.common.serializer.JavaSerializer

class NettyRpcEnvSuite extends RpcEnvSuite with TimeLimits {

  final protected val transportModule = TransportModuleConstants.RPC_MODULE

  implicit private val signaler: Signaler = ThreadSignaler

  override def createRpcEnv(
      conf: CelebornConf,
      name: String,
      port: Int,
      clientMode: Boolean = false): RpcEnv = {
    val config = RpcEnvConfig(
      conf,
      "test",
      transportModule,
      "localhost",
      "localhost",
      port,
      0,
      Role.CLIENT,
      None,
      None)
    new NettyRpcEnvFactory().create(config)
  }

  test("non-existent endpoint") {
    val uri = RpcEndpointAddress(env.address, "nonexist-endpoint").toString
    val e = intercept[CelebornException] {
      env.setupEndpointRef(env.address, "nonexist-endpoint")
    }
    assert(e.getCause.isInstanceOf[RpcEndpointNotFoundException])
    assert(e.getCause.getMessage.contains(uri))
  }

  test("ask through a stopped RPC environment fails immediately") {
    val endpointName = "stopped-rpc-env"
    env.setupEndpoint(
      endpointName,
      new RpcEndpoint {
        override val rpcEnv: RpcEnv = env
        override def receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit] = {
          case message => context.reply(message)
        }
      })
    val clientEnv = createRpcEnv(createCelebornConf(), "stopped-client", 0, clientMode = true)
    try {
      val endpointRef = clientEnv.setupEndpointRef(env.address, endpointName)

      clientEnv.shutdown()
      clientEnv.awaitTermination()

      failAfter(5.seconds) {
        val e = intercept[CelebornException] {
          endpointRef.askSync[String]("hello")
        }
        assert(e.getCause.isInstanceOf[RpcEnvStoppedException])
      }
    } finally {
      clientEnv.shutdown()
      clientEnv.awaitTermination()
    }
  }

  test("advertise address different from bind address") {
    val celebornConf = createCelebornConf()
    val config = RpcEnvConfig(
      celebornConf,
      "test",
      transportModule,
      "localhost",
      "example.com",
      0,
      0,
      Role.CLIENT,
      None,
      None)
    val env = new NettyRpcEnvFactory().create(config)
    try {
      assert(env.address.hostPort.startsWith("example.com:"))
    } finally {
      env.shutdown()
    }
  }

  test("RPC accepts both control message encodings and large V1 protobuf payloads") {
    val netty = env.asInstanceOf[NettyRpcEnv]
    Seq(SerdeVersion.V1, SerdeVersion.V2).foreach { version =>
      val message = RegisterShuffle(3, 7, 10, version)
      val wire = netty.serialize(message)
      assert(wire.get(wire.position()) == version.getMarker)
      assert(netty.deserialize[RegisterShuffle](null, wire) == message)
    }
    val message = PbRegisterWorkerResponse.newBuilder()
      .setSuccess(true).setMessage("x" * 16384).build()
    assert(netty.deserialize[PbRegisterWorkerResponse](null, netty.serialize(message)) == message)
  }

  test("RPC rejects non-protocol descriptors at the root, in arrays and nested in failures") {
    val netty = env.asInstanceOf[NettyRpcEnv]
    // Model a peer that writes the original causes, without the RPC sender's conversion.
    val raw = new JavaSerializer(createCelebornConf()).newInstance()
    def rejected(value: Any, blocked: Class[_]): Unit = {
      val bytes = raw.serialize(value)
      val e = intercept[InvalidClassException](netty.deserialize[Any](null, bytes))
      assert(e.classname == blocked.getName)
    }

    rejected(new Date(0), classOf[Date])
    rejected(Some(1), classOf[Some[_]])
    rejected(env.address, classOf[RpcAddress])
    rejected(Array.empty[Date], classOf[Array[Date]])
    rejected(Array.empty[Array[Byte]], classOf[Array[Array[Byte]]])
    val values = new java.util.ArrayList[AnyRef]()
    values.add(new Date(0))
    rejected(values, classOf[Date])

    val unknown = new ArithmeticException("unregistered")
    rejected(RpcFailure(unknown), unknown.getClass)
    rejected(RpcFailure(new CelebornException("outer", unknown)), unknown.getClass)
    val suppressed = new IOException("outer")
    suppressed.addSuppressed(unknown)
    rejected(RpcFailure(suppressed), unknown.getClass)
  }

  test("RPC rejects dynamic proxies before resolving their interfaces") {
    val netty = env.asInstanceOf[NettyRpcEnv]
    val handler = new InvocationHandler with Serializable {
      override def invoke(proxy: Any, method: Method, args: Array[AnyRef]): AnyRef = null
    }
    val proxy = Proxy.newProxyInstance(
      getClass.getClassLoader,
      Array(classOf[Runnable]),
      handler)
    val bytes = netty.serialize(proxy)
    val error = intercept[InvalidClassException](netty.deserialize[Any](null, bytes))
    assert(error.getMessage.contains("dynamic proxies"))
  }

  test("RPC package restrictions apply to array elements without a JVM array prefix") {
    val conf = createCelebornConf()
    conf.set(
      CelebornConf.SERIALIZER_DESERIALIZATION_FILTER_ALLOWED_PACKAGES,
      "java.,org.apache.celeborn.")
    val rpc = new JavaSerializer(conf).newRpcInstance(NettyRpcEnv.rpcTypes)
    Seq(SerdeVersion.V1, SerdeVersion.V2).foreach { version =>
      val msg = RegisterShuffle(3, 7, 10, version)
      assert(rpc.deserialize[RegisterShuffle](rpc.serialize(msg)) == msg)
    }
    val failure = RpcFailure(new IOException("retry"))
    assert(rpc.deserialize[RpcFailure](rpc.serialize(failure)).e.getStackTrace.nonEmpty)
    intercept[InvalidClassException](rpc.deserialize[Any](rpc.serialize(Array.empty[Array[Byte]])))

    conf.set(
      CelebornConf.SERIALIZER_DESERIALIZATION_FILTER_ALLOWED_PACKAGES,
      "org.apache.celeborn.,[")
    val restricted = new JavaSerializer(conf).newRpcInstance(NettyRpcEnv.rpcTypes)
    intercept[InvalidClassException] {
      restricted.deserialize[Any](restricted.serialize(Array.empty[StackTraceElement]))
    }
  }

  test("RPC preserves endpoint, interruption and asynchronous failures") {
    val netty = env.asInstanceOf[NettyRpcEnv]
    Seq(
      new RpcEndpointNotFoundException("endpoint"),
      new RpcEnvStoppedException(),
      new InterruptedException("interrupted"),
      new CancellationException("cancelled"),
      new CompletionException(new IOException("retry")),
      new UnsupportedOperationException("unsupported")).foreach { error =>
      val received = netty.deserialize[RpcFailure](null, netty.serialize(RpcFailure(error))).e
      assert(received.getClass == error.getClass)
      assert(received.getMessage == error.getMessage)
    }
  }

  test("RPC type restrictions cannot be widened by package configuration") {
    val conf = createCelebornConf()
    conf.set(CelebornConf.SERIALIZER_DESERIALIZATION_FILTER_ALLOWED_PACKAGES, "java.,scala.,[")
    val restricted = new JavaSerializer(conf).newRpcInstance(NettyRpcEnv.rpcTypes)
    val lookup = RpcEndpointVerifier.CheckExistence("test")
    intercept[InvalidClassException](restricted.deserialize[Any](restricted.serialize(lookup)))
    intercept[InvalidClassException](restricted.deserialize[Any](restricted.serialize(new Date(0))))

    conf.set(CelebornConf.SERIALIZER_DESERIALIZATION_FILTER_ENABLED, false)
    val rpc = new JavaSerializer(conf).newRpcInstance(NettyRpcEnv.rpcTypes)
    assert(rpc.deserialize[Any](rpc.serialize(lookup)) == lookup)
    intercept[InvalidClassException](rpc.deserialize[Any](rpc.serialize(new Date(0))))
    val generic = new JavaSerializer(conf).newInstance()
    assert(generic.deserialize[Date](generic.serialize(new Date(0))) == new Date(0))
  }

  test("remote RPC rejects unknown requests and failures and preserves leader redirects") {
    val endpoint = env.setupEndpoint(
      "rpc-types",
      new RpcEndpoint {
        override val rpcEnv: RpcEnv = env
        override def receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit] = {
          case "redirect" =>
            val redirect = new MasterNotLeaderException(
              "master:1",
              ("leader:2", "leader:2"),
              ("internal:3", "internal:3"),
              false,
              new IOException("election"))
            redirect.addSuppressed(new IllegalStateException("retry"))
            context.sendFailure(new CelebornException("redirect", redirect))
          case "raft" =>
            val cause = new com.google.protobuf.InvalidProtocolBufferException("raft response")
            val failure = new CelebornRuntimeException("raft", new ExecutionException(cause))
            failure.addSuppressed(new InterruptedException("interrupted"))
            failure.addSuppressed(cause)
            context.sendFailure(new MasterNotLeaderException(
              "master:1",
              ("leader:2", "leader:2"),
              ("internal:3", "internal:3"),
              false,
              failure))
          case "stopped" => context.sendFailure(new RejectedExecutionException("worker stopped"))
          case "unknown" => context.sendFailure(new ArithmeticException("unknown"))
          case other => context.reply(other.toString)
        }
      })
    val remote = createRpcEnv(createCelebornConf(), "rpc-type-client", 0)
    try {
      val ref = remote.setupEndpointRef(env.address, endpoint.name)
      val timeout = new RpcTimeout(5.seconds, "rpc-test")
      val request = intercept[CelebornException](ref.askSync[String](new Date(0), timeout))
      assert(request.getCause.getMessage.contains(classOf[Date].getName))
      val failure = intercept[CelebornException](ref.askSync[String]("unknown", timeout))
      assert(failure.getCause.isInstanceOf[CelebornException])
      assert(failure.getCause.getCause.isInstanceOf[InvalidClassException])
      val stopped = intercept[CelebornException](ref.askSync[String]("stopped", timeout))
      assert(stopped.getCause.isInstanceOf[RejectedExecutionException])
      val wrapped = intercept[CelebornException](ref.askSync[String]("redirect", timeout))
      val leader = wrapped.getCause.getCause.asInstanceOf[MasterNotLeaderException]
      assert(leader.getSuggestedLeaderAddress == "leader:2")
      assert(leader.getSuggestedInternalLeaderAddress == "internal:3")
      assert(leader.getCause.getMessage == "election")
      assert(leader.getSuppressed.head.getMessage == "retry")
      val raft = intercept[CelebornException](ref.askSync[String]("raft", timeout))
      val redirect = raft.getCause.asInstanceOf[MasterNotLeaderException]
      assert(redirect.getSuggestedLeaderAddress == "leader:2")
      assert(redirect.getSuggestedInternalLeaderAddress == "internal:3")
      val cause = redirect.getCause.getCause.getCause
      assert(cause.isInstanceOf[CelebornException])
      assert(cause.getMessage == "raft response")
      assert(redirect.getCause.getSuppressed.head.isInstanceOf[InterruptedException])
      assert(redirect.getCause.getSuppressed.last eq cause)
      assert(ref.askSync[String]("ok", timeout) == "ok")
    } finally {
      remote.shutdown()
      remote.awaitTermination()
      env.stop(endpoint)
    }
  }

  test("RequestMessage serialization") {
    def assertRequestMessageEquals(expected: RequestMessage, actual: RequestMessage): Unit = {
      assert(expected.senderAddress === actual.senderAddress)
      assert(expected.receiver === actual.receiver)
      assert(expected.content === actual.content)
    }

    val nettyEnv = env.asInstanceOf[NettyRpcEnv]
    val client = mock(classOf[TransportClient])
    val senderAddress = RpcAddress("localhost", 12345)
    val receiverAddress = RpcEndpointAddress("localhost", 54321, "test")
    val receiver = new NettyRpcEndpointRef(nettyEnv.celebornConf, receiverAddress, nettyEnv)

    val msg = new RequestMessage(senderAddress, receiver, "foo")
    assertRequestMessageEquals(
      msg,
      RequestMessage(nettyEnv, client, msg.serialize(nettyEnv)))

    val msg2 = new RequestMessage(null, receiver, "foo")
    assertRequestMessageEquals(
      msg2,
      RequestMessage(nettyEnv, client, msg2.serialize(nettyEnv)))

    val msg3 = new RequestMessage(senderAddress, receiver, null)
    assertRequestMessageEquals(
      msg3,
      RequestMessage(nettyEnv, client, msg3.serialize(nettyEnv)))
  }

  test("ask and send retain remote origin even with a forged local sender address") {
    val observed = new LinkedBlockingQueue[RpcMessageOrigin]()
    val errors = new LinkedBlockingQueue[Throwable]()
    val received = new LinkedBlockingQueue[String]()
    val local = env.setupEndpoint(
      "origin-authorization",
      new ThreadSafeRpcEndpoint {
        override val rpcEnv: RpcEnv = env
        override def authorize(origin: RpcMessageOrigin, message: Any): Unit = {
          observed.add(origin)
          if (!origin.isLocal) {
            throw new SecurityException("Remote request denied")
          }
        }
        override def receive: PartialFunction[Any, Unit] = {
          case message: String => received.add(message)
        }
        override def receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit] = {
          case message: String =>
            received.add(message)
            context.reply(message)
        }
        override def onError(cause: Throwable): Unit = { errors.add(cause) }
      })
    val remoteEnv = createRpcEnv(createCelebornConf(), "origin-client", 0)
      .asInstanceOf[NettyRpcEnv]
    try {
      val remote = remoteEnv.setupEndpointRef(env.address, "origin-authorization")
      remote.send("remote-send")
      assert(errors.poll(5, TimeUnit.SECONDS).isInstanceOf[SecurityException])
      val sendOrigin = observed.poll(5, TimeUnit.SECONDS)
      assert(sendOrigin != null && !sendOrigin.isLocal && sendOrigin.receivingRpcEnv.contains(env))

      val failure = intercept[CelebornException](remote.askSync[String]("remote-ask"))
      assert(failure.getCause.isInstanceOf[SecurityException])
      assert(errors.poll(5, TimeUnit.SECONDS).isInstanceOf[SecurityException])
      val askOrigin = observed.poll(5, TimeUnit.SECONDS)
      assert(askOrigin != null && !askOrigin.isLocal && askOrigin.receivingRpcEnv.contains(env))

      val connection = remoteEnv.createClient(env.address)
      val forged =
        new RequestMessage(env.address, remote.asInstanceOf[NettyRpcEndpointRef], "forged")
      connection.send(forged.serialize(remoteEnv))
      assert(errors.poll(5, TimeUnit.SECONDS).isInstanceOf[SecurityException])
      val forgedOrigin = observed.poll(5, TimeUnit.SECONDS)
      assert(forgedOrigin != null)
      assert(!forgedOrigin.isLocal && forgedOrigin.receivingRpcEnv.contains(env))
      assert(received.isEmpty)

      local.send("local-send")
      assert(local.askSync[String]("local-ask") == "local-ask")
      assert(received.poll(5, TimeUnit.SECONDS) == "local-send")
      assert(received.poll(5, TimeUnit.SECONDS) == "local-ask")
      assert(observed.poll(5, TimeUnit.SECONDS).isLocal)
      assert(observed.poll(5, TimeUnit.SECONDS).isLocal)
    } finally {
      remoteEnv.shutdown()
      remoteEnv.awaitTermination()
      env.stop(local)
    }
  }

  test("StackOverflowError should be sent back and Dispatcher should survive") {
    val numUsableCores = 2
    val conf = createCelebornConf()
    val config = RpcEnvConfig(
      conf,
      "test",
      transportModule,
      "localhost",
      "localhost",
      0,
      numUsableCores,
      Role.CLIENT,
      None,
      None)
    val anotherEnv = new NettyRpcEnvFactory().create(config)
    anotherEnv.setupEndpoint(
      "StackOverflowError",
      new RpcEndpoint {
        override val rpcEnv = anotherEnv

        override def receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit] = {
          // scalastyle:off throwerror
          case msg: String => throw new StackOverflowError
          // scalastyle:on throwerror
          case num: Int => context.reply(num)
        }
      })

    val rpcEndpointRef = env.setupEndpointRef(anotherEnv.address, "StackOverflowError")
    try {
      // Send `numUsableCores` messages to trigger `numUsableCores` `StackOverflowError`s
      for (_ <- 0 until numUsableCores) {
        val e = intercept[CelebornException] {
          rpcEndpointRef.askSync[String]("hello")
        }
        // The root cause `e.getCause.getCause` because it is boxed by Scala Promise.
        assert(e.getCause.isInstanceOf[ExecutionException])
        assert(e.getCause.getCause.isInstanceOf[StackOverflowError])
      }
      failAfter(10.seconds) {
        assert(rpcEndpointRef.askSync[Int](100) === 100)
      }
    } finally {
      anotherEnv.shutdown()
      anotherEnv.awaitTermination()
    }
  }

  test("test process RpcEndpointVerifier separately") {
    val conf = new CelebornConf()
    conf.set(CelebornConf.TEST_RPC_ENDPOINT_VERIFIER_SEPARATE, true)
    val localEnv = createRpcEnv(conf, "local", 0, clientMode = true)
    val anotherEnv = createRpcEnv(conf, "remote", 0, clientMode = true)
    try {
      localEnv.setupEndpointRef(anotherEnv.address, RpcEndpointVerifier.NAME)
      assert(
        anotherEnv.asInstanceOf[NettyRpcEnv].dispatcher.testProcessEndpointVerifierSeparateResult)
    } finally {
      anotherEnv.shutdown()
      anotherEnv.awaitTermination()
      localEnv.shutdown()
      localEnv.awaitTermination()
    }
  }

  /**
   * Sets up an endpoint ref from an application with a registration bootstrap to a server whose
   * registration check is `checkRegistration`, and returns the failure.
   */
  private def failedRegistration(
      conf: CelebornConf,
      checkRegistration: () => Boolean): Exception = {
    val registry = new SecretRegistry {
      override def register(appId: String, secret: String): Unit = {}
      override def unregister(appId: String): Unit = {}
      override def isRegistered(appId: String): Boolean = false
      override def getSecretKey(appId: String): String = null
      override def registrationEnabled(): Boolean = checkRegistration()
    }
    val serverEnv = RpcEnv.create(
      "server",
      transportModule,
      "localhost",
      0,
      conf,
      Role.MASTER,
      Some(new RpcSecurityContextBuilder()
        .withServerSaslContext(new ServerSaslContextBuilder()
          .withAddRegistrationBootstrap(true)
          .withSecretRegistry(registry)
          .build())
        .build()))
    val clientEnv = RpcEnv.create(
      "app",
      transportModule,
      "localhost",
      0,
      conf,
      Role.CLIENT,
      Some(new RpcSecurityContextBuilder()
        .withClientSaslContext(new ClientSaslContextBuilder()
          .withAddRegistrationBootstrap(true)
          .withAppId("app")
          .withSaslUser("app")
          .withSaslPassword("secret")
          .withRegistrationInfo(new RegistrationInfo())
          .build())
        .build()))
    try {
      intercept[Exception] {
        clientEnv.setupEndpointRef(serverEnv.address, RpcEndpointVerifier.NAME)
      }
    } finally {
      clientEnv.shutdown()
      clientEnv.awaitTermination()
      serverEnv.shutdown()
      serverEnv.awaitTermination()
    }
  }

  test("registration rejected by a follower master fails with the redirect") {
    val e = failAfter(30.seconds) {
      failedRegistration(
        createCelebornConf(),
        () =>
          throw new RuntimeException(
            new MasterNotLeaderException("follower:9097", "leader:9097", null)))
    }
    val causes = Throwables.getCausalChain(e)
    assert(
      causes.stream().anyMatch(_.isInstanceOf[MasterNotLeaderException]),
      Throwables.getStackTraceAsString(e))
    assert(
      !causes.stream().anyMatch(_.isInstanceOf[OutboxStoppedException]),
      Throwables.getStackTraceAsString(e))
  }

  test("registration rejected for another reason still fails without retrying") {
    // A retry would first wait 30 seconds.
    val conf = createCelebornConf()
      .set(s"celeborn.$transportModule.io.maxRetries", "3")
      .set(s"celeborn.$transportModule.io.retryWait", "30s")
    val start = System.nanoTime()
    val e = failedRegistration(conf, () => false)
    val elapsed = (System.nanoTime() - start).nanos
    assert(
      !Throwables.getCausalChain(e).stream().anyMatch(_.isInstanceOf[MasterNotLeaderException]),
      Throwables.getStackTraceAsString(e))
    assert(elapsed < 15.seconds, s"registration failure took ${elapsed.toMillis} ms")
  }
}
