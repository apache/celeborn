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

import java.io.IOException
import java.net.{InetAddress, InetSocketAddress}

import org.apache.ratis.util.NetUtils

import org.apache.celeborn.common.internal.Logging

case class MasterNode(
    nodeId: String,
    ratisHost: String,
    ratisPort: Int,
    rpcHost: String,
    rpcPort: Int,
    internalRpcPort: Int,
    sslEnabled: Boolean,
    clientHost: String) {

  def isRatisHostUnresolved: Boolean = ratisAddr.isUnresolved

  def ratisIpAddr: InetAddress = ratisAddr.getAddress

  def ratisEndpoint: String = ratisHost + ":" + ratisPort

  def rpcEndpoint: String = rpcHost + ":" + rpcPort

  // Client-facing leader-redirect address. Falls back to rpcHost when clientHost is unset, so
  // Raft peer traffic is unaffected; only the external redirect hint handed to clients changes.
  def clientEndpoint: String = {
    val host = if (clientHost == null || clientHost.isEmpty) rpcHost else clientHost
    // An IPv6 literal must be enclosed in [] to be parsed back as host:port.
    val formattedHost = if (host.contains(":") && !host.startsWith("[")) s"[$host]" else host
    formattedHost + ":" + rpcPort
  }

  def internalRpcEndpoint: String = rpcHost + ":" + internalRpcPort

  lazy val ratisAddr = MasterNode.createSocketAddr(ratisHost, ratisPort)
}

object MasterNode extends Logging {

  class Builder {
    private var nodeId: String = _
    private var ratisHost: String = _
    private var ratisPort = 0
    private var rpcHost: String = _
    private var rpcPort = 0
    private var internalRpcPort = 0
    private var sslEnabled = false
    private var clientHost: String = _

    def setNodeId(nodeId: String): this.type = {
      this.nodeId = nodeId
      this
    }

    def setHost(host: String): this.type = {
      this.ratisHost = host
      this.rpcHost = host
      this.clientHost = host
      this
    }

    def setRatisHost(ratisHost: String): this.type = {
      this.ratisHost = ratisHost
      this
    }

    def setRpcHost(rpcHost: String): this.type = {
      this.rpcHost = rpcHost
      this
    }

    def setClientHost(clientHost: String): this.type = {
      this.clientHost = clientHost
      this
    }

    def setRatisPort(ratisPort: Int): this.type = {
      this.ratisPort = ratisPort
      this
    }

    def setRpcPort(rpcPort: Int): this.type = {
      this.rpcPort = rpcPort
      this
    }

    def setInternalRpcPort(internalRpcPort: Int): this.type = {
      this.internalRpcPort = internalRpcPort
      this
    }

    def setSslEnabled(sslEnabled: Boolean): this.type = {
      this.sslEnabled = sslEnabled
      this
    }

    def build: MasterNode =
      MasterNode(
        nodeId,
        ratisHost,
        ratisPort,
        rpcHost,
        rpcPort,
        internalRpcPort,
        sslEnabled,
        clientHost)
  }

  private def createSocketAddr(host: String, port: Int): InetSocketAddress = {
    val socketAddr: InetSocketAddress = {
      try {
        NetUtils.createSocketAddr(host, port)
      } catch {
        case e: Throwable =>
          throw new IOException(
            s"Couldn't create socket address for $host:$port",
            e)
      }
    }
    if (socketAddr.isUnresolved)
      logError(s"Address of $host:$port couldn't be resolved. " +
        s"Proceeding with unresolved host to create Ratis ring.")

    socketAddr
  }
}
