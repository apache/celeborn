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

package org.apache.celeborn.service.deploy.master.clustermeta.ha

import scala.collection.JavaConverters._

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.rpc.RpcAddress

class HARaftServerLeaderEndpointSuite extends CelebornFunSuite {

  private val prefix = "celeborn.master.ha.node"

  // The Raft peer metadata may still carry the addresses the group was first started with.
  private val staleClientAddress = "127.0.0.9:9097"
  private val staleAdminAddress = "127.0.0.9:8097"

  private def node(clientHost: String = null, internalRpcPort: Int = 8097): MasterNode = {
    val builder = new MasterNode.Builder()
      .setNodeId("1")
      .setHost("localhost")
      .setRatisPort(9872)
      .setRpcPort(9097)
      .setInternalRpcPort(internalRpcPort)
    if (clientHost != null) {
      builder.setClientHost(clientHost)
    }
    builder.build
  }

  private def internalPort(enabled: Boolean): CelebornConf =
    new CelebornConf().set(CelebornConf.INTERNAL_PORT_ENABLED.key, enabled.toString)

  test("configured leader with a client host is suggested from configuration, unresolved") {
    val conf = new CelebornConf().set(s"$prefix.1.client.host", "clb-1.gateway.invalid")
    val pair = HARaftServer.leaderClientEndpointPair(
      conf,
      node(clientHost = "clb-1.gateway.invalid"),
      staleClientAddress)
    assert(pair._1 === "clb-1.gateway.invalid:9097")
    assert(pair._2 === "clb-1.gateway.invalid:9097")
  }

  test("an IPv6 client host is suggested as a parseable [host]:port") {
    val conf = new CelebornConf().set(s"$prefix.1.client.host", "2001:db8::7")
    val pair =
      HARaftServer.leaderClientEndpointPair(conf, node(clientHost = "2001:db8::7"), "")
    assert(pair._1 === "[2001:db8::7]:9097")
    val address = RpcAddress.fromHostAndPort(pair._1)
    assert(address.host === "[2001:db8::7]")
    assert(address.port === 9097)
  }

  test("configured leader without a client host is suggested from its configured host") {
    // e.g. client.host was removed: the persisted client address may still be the old gateway.
    val pair = HARaftServer.leaderClientEndpointPair(new CelebornConf(), node(), staleClientAddress)
    assert(pair._1 === "127.0.0.1:9097")
    assert(pair._2 === "localhost:9097")
  }

  test("unconfigured leader is suggested from its client address") {
    val pair = HARaftServer.leaderClientEndpointPair(new CelebornConf(), null, "localhost:9097")
    assert(pair._1 === "127.0.0.1:9097")
    assert(pair._2 === "localhost:9097")
  }

  test("configured leader's internal endpoint uses its configured internal port") {
    val pair = HARaftServer.leaderInternalEndpointPair(
      internalPort(true),
      node(),
      staleAdminAddress,
      staleClientAddress)
    assert(pair._1 === "127.0.0.1:8097")
    assert(pair._2 === "localhost:8097")
  }

  test("configured leader's internal endpoint is the rpc port when the internal port is disabled") {
    // MasterClusterInfo sets the internal rpc port to the rpc port when the internal port is
    // disabled, while the persisted admin address may still carry the old internal port.
    val pair = HARaftServer.leaderInternalEndpointPair(
      internalPort(false),
      node(internalRpcPort = 9097),
      staleAdminAddress,
      staleClientAddress)
    assert(pair._1 === "127.0.0.1:9097")
    assert(pair._2 === "localhost:9097")
  }

  test("unconfigured leader's internal endpoint uses the admin address when present") {
    val pair = HARaftServer.leaderInternalEndpointPair(
      internalPort(true),
      null,
      "localhost:8097",
      "localhost:9097")
    assert(pair._1 === "127.0.0.1:8097")
    assert(pair._2 === "localhost:8097")
  }

  test("unconfigured leader's internal endpoint falls back to the client address") {
    val pair =
      HARaftServer.leaderInternalEndpointPair(internalPort(true), null, "", "localhost:9097")
    assert(pair._1 === "127.0.0.1:9097")
    assert(pair._2 === "localhost:9097")
  }

  test("unconfigured leader's internal endpoint is its client address when the internal port " +
    "is disabled") {
    // A peer added through the Ratis API may still advertise a former admin port.
    val pair = HARaftServer.leaderInternalEndpointPair(
      internalPort(false),
      null,
      "localhost:8097",
      "localhost:9097")
    assert(pair._1 === "127.0.0.1:9097")
    assert(pair._2 === "localhost:9097")
  }

  test("configured node applies while it is the current Raft member") {
    val nodes = Map("1" -> node()).asJava
    assert(HARaftServer.currentConfiguredNode(nodes, "1", "localhost:9872") === nodes.get("1"))
    // Ratis may store the address in another form of the same host.
    assert(HARaftServer.currentConfiguredNode(nodes, "1", "127.0.0.1:9872") === nodes.get("1"))
  }

  test("configured node does not apply to a peer replaced under the same id") {
    val nodes = Map("1" -> node()).asJava
    assert(HARaftServer.currentConfiguredNode(nodes, "1", "localhost:9873") === null)
    assert(HARaftServer.currentConfiguredNode(nodes, "1", "127.0.0.9:9872") === null)
    assert(HARaftServer.currentConfiguredNode(nodes, "2", "localhost:9872") === null)
  }
}
