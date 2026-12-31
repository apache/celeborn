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

package org.apache.celeborn.common.client

import java.net.ServerSocket
import java.util.concurrent.ConcurrentHashMap

import scala.collection.mutable.ArrayBuffer

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.metrics.source.Role
import org.apache.celeborn.common.network.sasl.SecretRegistry
import org.apache.celeborn.common.network.sasl.registration.RegistrationInfo
import org.apache.celeborn.common.protocol.{PbApplicationMeta, PbApplicationMetaRequest, RpcNameConstants, TransportModuleConstants}
import org.apache.celeborn.common.rpc._

/**
 * With auth enabled, an application registers while bootstrapping its connection to a master. A
 * follower rejects the registration with MasterNotLeaderException, and MasterClient must follow
 * the suggested leader rather than move on to the next configured master.
 */
class MasterClientRegistrationRedirectSuite extends CelebornFunSuite {

  private val transportModule = TransportModuleConstants.RPC_SERVICE_MODULE
  private val envs = new ArrayBuffer[RpcEnv]()

  override def afterEach(): Unit = {
    envs.foreach { env =>
      env.shutdown()
      env.awaitTermination()
    }
    envs.clear()
    super.afterEach()
  }

  private def createConf(): CelebornConf = {
    new CelebornConf()
      .set(CelebornConf.AUTH_ENABLED.key, "true")
      .set(CelebornConf.INTERNAL_PORT_ENABLED.key, "true")
      .set(CelebornConf.MASTER_CLIENT_MAX_RETRIES.key, "2")
      .set(s"celeborn.$transportModule.io.maxRetries", "1")
      .set(s"celeborn.$transportModule.io.retryWait", "100ms")
  }

  private def serverEnv(name: String, conf: CelebornConf, registry: SecretRegistry): RpcEnv = {
    val securityContext = new RpcSecurityContextBuilder()
      .withServerSaslContext(new ServerSaslContextBuilder()
        .withAddRegistrationBootstrap(true)
        .withSecretRegistry(registry)
        .build())
      .build()
    val env =
      RpcEnv.create(name, transportModule, "localhost", 0, conf, Role.MASTER, Some(securityContext))
    envs += env
    env
  }

  private def appEnv(conf: CelebornConf, appId: String): RpcEnv = {
    val securityContext = new RpcSecurityContextBuilder()
      .withClientSaslContext(new ClientSaslContextBuilder()
        .withAddRegistrationBootstrap(true)
        .withAppId(appId)
        .withSaslUser(appId)
        .withSaslPassword("secret")
        .withRegistrationInfo(new RegistrationInfo())
        .build())
      .build()
    val env =
      RpcEnv.create(
        appId,
        transportModule,
        "localhost",
        0,
        conf,
        Role.CLIENT,
        Some(securityContext))
    envs += env
    env
  }

  private class LeaderRegistry extends SecretRegistry {
    private val secrets = new ConcurrentHashMap[String, String]()
    override def register(appId: String, secret: String): Unit = secrets.put(appId, secret)
    override def unregister(appId: String): Unit = secrets.remove(appId)
    override def isRegistered(appId: String): Boolean = secrets.containsKey(appId)
    override def getSecretKey(appId: String): String = secrets.get(appId)
  }

  private class FollowerRegistry(leader: String) extends LeaderRegistry {
    override def registrationEnabled(): Boolean =
      throw new RuntimeException(new MasterNotLeaderException("follower", leader, null))
  }

  private def unusedEndpoint(): String = {
    val socket = new ServerSocket(0)
    try s"localhost:${socket.getLocalPort}"
    finally socket.close()
  }

  test("follows the leader suggested by a follower that rejects registration") {
    val conf = createConf()

    val leader = serverEnv("leader", conf, new LeaderRegistry)
    leader.setupEndpoint(
      RpcNameConstants.MASTER_EP,
      new RpcEndpoint {
        override val rpcEnv: RpcEnv = leader
        override def receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit] = {
          case request: PbApplicationMetaRequest =>
            context.reply(
              PbApplicationMeta.newBuilder()
                .setAppId(request.getAppId)
                .setSecret("from-leader")
                .build())
        }
      })
    val leaderEndpoint = s"localhost:${leader.address.port}"

    val follower = serverEnv("follower", conf, new FollowerRegistry(leaderEndpoint))
    val followerEndpoint = s"localhost:${follower.address.port}"

    // The leader is reachable only through the follower's redirect: the client is configured
    // with the follower and an address nothing listens on.
    val clientConf = createConf()
      .set(CelebornConf.MASTER_ENDPOINTS.key, s"$followerEndpoint,${unusedEndpoint()}")
    val client = new MasterClient(appEnv(clientConf, "app"), clientConf, false)
    try {
      val reply = client.askSync(
        PbApplicationMetaRequest.newBuilder().setAppId("app").build(),
        classOf[PbApplicationMeta])
      assert(reply.getSecret === "from-leader")
    } finally {
      client.close()
    }
  }
}
