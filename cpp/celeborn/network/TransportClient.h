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

#pragma once

#include <fmt/chrono.h>
#include <folly/SocketAddress.h>
#include <folly/futures/Future.h>
#include <folly/io/IOBuf.h>
#include <wangle/bootstrap/ClientBootstrap.h>
#include <wangle/channel/EventBaseHandler.h>
#include <wangle/service/ClientDispatcher.h>
#include <chrono>
#include <mutex>
#include <optional>

#include "celeborn/conf/CelebornConf.h"
#include "celeborn/network/Message.h"
#include "celeborn/network/MessageDispatcher.h"
#include "celeborn/protocol/ControlMessages.h"
#include "celeborn/utils/CelebornUtils.h"

namespace celeborn {
namespace network {

/**
 * MessageSerializeHandler serializes Message into folly::IOBuf when write(),
 * and deserializes folly::IOBuf into Message when read().
 */
class MessageSerializeHandler : public wangle::Handler<
                                    std::unique_ptr<folly::IOBuf>,
                                    std::unique_ptr<Message>,
                                    std::unique_ptr<Message>,
                                    std::unique_ptr<folly::IOBuf>> {
 public:
  void read(Context* ctx, std::unique_ptr<folly::IOBuf> msg) override;

  folly::Future<folly::Unit> write(Context* ctx, std::unique_ptr<Message> msg)
      override;
};

using FetchChunkSuccessCallback = std::function<void(
    protocol::StreamChunkSlice,
    std::unique_ptr<memory::ReadOnlyByteBuffer>)>;

using FetchChunkFailureCallback = std::function<
    void(protocol::StreamChunkSlice, std::unique_ptr<std::exception>)>;

class RpcResponseCallback {
 public:
  RpcResponseCallback() = default;

  virtual ~RpcResponseCallback() = default;

  virtual void onSuccess(std::unique_ptr<memory::ReadOnlyByteBuffer>) = 0;

  virtual void onFailure(std::unique_ptr<std::exception> exception) = 0;
};

/**
 * TransportClient sends the messages to the network layer, and handles
 * the message callback, timeout, error handling, etc.
 */
class TransportClient {
 public:
  TransportClient(
      std::unique_ptr<wangle::ClientBootstrap<SerializePipeline>> client,
      std::unique_ptr<MessageDispatcher> dispatcher,
      Timeout defaultTimeout,
      std::shared_ptr<folly::IOThreadPoolExecutor> clientExecutor = nullptr,
      std::optional<folly::SocketAddress> peerAddress = std::nullopt);

  TransportClient(const TransportClient&) = delete;
  TransportClient& operator=(const TransportClient&) = delete;

  virtual RpcResponse sendRpcRequestSync(const RpcRequest& request) {
    return sendRpcRequestSync(request, defaultTimeout_);
  }

  virtual RpcResponse sendRpcRequestSync(
      const RpcRequest& request,
      Timeout timeout);

  // Queue a bounded RPC after earlier work on the socket's EventBase. Return
  // nullopt if the connection retired before submission. Call from a read
  // thread, since it waits for the RPC response.
  std::optional<RpcResponse> sendRpcRequestSyncIfActive(
      const RpcRequest& request);

  std::optional<RpcResponse> sendRpcRequestSyncIfActive(
      const RpcRequest& request,
      Timeout timeout);

  // Ignore the response, return immediately.
  virtual void sendRpcRequestWithoutResponse(const RpcRequest& request);

  virtual void pushDataAsync(
      const PushData& pushData,
      Timeout timeout,
      std::shared_ptr<RpcResponseCallback> callback);

  virtual void pushMergedDataAsync(
      const PushMergedData& pushMergedData,
      Timeout timeout,
      std::shared_ptr<RpcResponseCallback> callback);

  virtual void fetchChunkAsync(
      const protocol::StreamChunkSlice& streamChunkSlice,
      const RpcRequest& request,
      FetchChunkSuccessCallback onSuccess,
      FetchChunkFailureCallback onFailure);

  // Report socket write success or failure, inline or on the transport thread.
  virtual void sendRpcRequestWithoutResponse(
      const RpcRequest& request,
      std::function<void(bool)> onWriteComplete);

  // Submit a best-effort close on the socket's EventBase, without waiting
  // for that EventBase. Later RPCs from the same caller preserve write order.
  void submitStreamClose(
      RpcRequest request,
      std::chrono::steady_clock::time_point deadline,
      std::function<void(bool)> onWriteComplete);

  // A reader switching replicas must be able to drop its client even when
  // the old socket's EventBase is stalled.
  void deferConnectionTeardown() noexcept;

  bool active() const;

  const std::optional<folly::SocketAddress>& peerAddress() const {
    return peerAddress_;
  }

  ~TransportClient();

 private:
  struct Connection;

  std::shared_ptr<Connection> connection_;
  Timeout defaultTimeout_;
  const std::optional<folly::SocketAddress> peerAddress_;
};

class MessagePipelineFactory
    : public wangle::PipelineFactory<SerializePipeline> {
 public:
  SerializePipeline::Ptr newPipeline(
      std::shared_ptr<folly::AsyncTransport> sock) override;
};

// Opens a private client on the calling EventBase. Use and release the result
// on that same EventBase.
folly::Future<std::unique_ptr<TransportClient>> connectForStreamCleanup(
    const folly::SocketAddress& address,
    std::chrono::steady_clock::time_point deadline);

class TransportClientFactory {
 public:
  TransportClientFactory(const std::shared_ptr<const conf::CelebornConf>& conf);

  virtual std::shared_ptr<TransportClient> createClient(
      const std::string& host,
      uint16_t port);

  virtual std::shared_ptr<TransportClient>
  createClient(const std::string& host, uint16_t port, int32_t partitionId);

 private:
  struct ClientPool {
    std::mutex mutex;
    std::vector<std::shared_ptr<TransportClient>> clients;
  };

  struct Hasher {
    size_t operator()(const folly::SocketAddress& lhs) const {
      return lhs.hash();
    }
  };

  int numConnectionsPerPeer_;
  folly::Synchronized<
      std::unordered_map<
          folly::SocketAddress,
          std::shared_ptr<ClientPool>,
          Hasher>,
      std::mutex>
      clientPools_;
  Timeout rpcLookupTimeout_;
  Timeout connectTimeout_;
  int numClientThreads_;
  std::shared_ptr<folly::IOThreadPoolExecutor> clientExecutor_;
};
} // namespace network
} // namespace celeborn
