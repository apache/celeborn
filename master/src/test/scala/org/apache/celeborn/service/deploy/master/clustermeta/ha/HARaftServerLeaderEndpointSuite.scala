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

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.CelebornConf

class HARaftServerLeaderEndpointSuite extends CelebornFunSuite {

  private val prefix = "celeborn.master.ha.node"

  // The Raft peer metadata may still carry the addresses the group was first started with.
  private val staleClientAddress = "127.0.0.9:9097"
  private val staleAdminAddress = "127.0.0.9:8097"

  private def node(clientHost: String = null, internalRpcPort: Int = 8097): MasterNode = {
    val builder = new MasterNode.Builder()
      .setNodeId("1")
      .setHost("localhost")
      .setRpcPort(9097)
      .setInternalRpcPort(internalRpcPort)
    if (clientHost != null) {
      builder.setClientHost(clientHost)
    }
    builder.build
  }

  test("configured leader with a client host is suggested from configuration, unresolved") {
    val conf = new CelebornConf().set(s"$prefix.1.client.host", "clb-1.gateway.invalid")
    val pair = HARaftServer.leaderClientEndpointPair(
      conf,
      node(clientHost = "clb-1.gateway.invalid"),
      staleClientAddress)
    assert(pair._1 === "clb-1.gateway.invalid:9097")
    assert(pair._2 === "clb-1.gateway.invalid:9097")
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
    val pair =
      HARaftServer.leaderInternalEndpointPair(node(), staleAdminAddress, staleClientAddress)
    assert(pair._1 === "127.0.0.1:8097")
    assert(pair._2 === "localhost:8097")
  }

  test("configured leader's internal endpoint is the rpc port when the internal port is disabled") {
    // MasterClusterInfo sets the internal rpc port to the rpc port when the internal port is
    // disabled, while the persisted admin address may still carry the old internal port.
    val pair = HARaftServer.leaderInternalEndpointPair(
      node(internalRpcPort = 9097),
      staleAdminAddress,
      staleClientAddress)
    assert(pair._1 === "127.0.0.1:9097")
    assert(pair._2 === "localhost:9097")
  }

  test("unconfigured leader's internal endpoint uses the admin address when present") {
    val pair = HARaftServer.leaderInternalEndpointPair(null, "localhost:8097", "localhost:9097")
    assert(pair._1 === "127.0.0.1:8097")
    assert(pair._2 === "localhost:8097")
  }

  test("unconfigured leader's internal endpoint falls back to the client address") {
    val pair = HARaftServer.leaderInternalEndpointPair(null, "", "localhost:9097")
    assert(pair._1 === "127.0.0.1:9097")
    assert(pair._2 === "localhost:9097")
  }
}
