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

#include "celeborn/network/TransportClient.h"

#include <folly/Indestructible.h>
#include <folly/ScopeGuard.h>
#include <folly/Try.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/synchronization/LifoSem.h>
#include <algorithm>
#include <atomic>

#include "celeborn/network/FrameDecoder.h"
#include "celeborn/network/internal/TransportClientAddress.h"
#include "celeborn/protocol/TransportMessage.h"

namespace celeborn {
namespace network {
namespace {
// True when the cause was already classified as retriable by the transport.
bool isRetriableCause(const std::exception& e) {
  const auto* celebornException =
      dynamic_cast<const utils::CelebornException*>(&e);
  return celebornException != nullptr && celebornException->isRetriable();
}

// Rebuilds the failure handed to a push/fetch callback. The transport marks a
// recoverable failure -- a closed connection, a failed write, a connect
// failure -- with a retriable CelebornException; flattening it into a plain
// std::runtime_error here would drop that classification before any caller can
// observe it, so the retriable exception is forwarded as-is.
//
// Matching CelebornRuntimeError alone is enough: the CELEBORN_CHECK /
// CELEBORN_FAIL macros all hardcode isRetriable=false, so a retriable cause is
// always one of the CelebornRuntimeErrors the transport builds explicitly.
std::unique_ptr<std::exception> toCallbackException(
    const folly::exception_wrapper& e) {
  std::unique_ptr<std::exception> retriableFailure;
  e.with_exception([&](const utils::CelebornRuntimeError& error) {
    if (error.isRetriable()) {
      retriableFailure = std::make_unique<utils::CelebornRuntimeError>(error);
    }
  });
  if (retriableFailure) {
    return retriableFailure;
  }
  return std::make_unique<std::runtime_error>(e.what().toStdString());
}

// The counterpart of toCallbackException for a synchronously thrown cause:
// wraps `errorMsg` while keeping the cause's retriable classification.
std::unique_ptr<std::exception> wrapCallbackException(
    const char* file,
    size_t line,
    const char* function,
    const std::string& errorMsg,
    const std::exception& cause) {
  if (!isRetriableCause(cause)) {
    return std::make_unique<std::runtime_error>(errorMsg);
  }
  return std::make_unique<utils::CelebornRuntimeError>(
      file,
      line,
      function,
      /*expression=*/"",
      /*message=*/errorMsg,
      utils::error_source::kErrorSourceRuntime.c_str(),
      utils::error_code::kInvalidState.c_str(),
      /*isRetriable=*/true);
}

// Rethrows `errorMsg` preserving the cause's retriable classification.
// CELEBORN_FAIL would hardcode isRetriable=false and hide a recoverable
// transport failure from the retry/failover paths.
[[noreturn]] void failPreservingRetriable(
    const char* file,
    size_t line,
    const char* function,
    const std::string& errorMsg,
    const std::exception& cause) {
  throw utils::CelebornRuntimeError(
      file,
      line,
      function,
      /*expression=*/"",
      /*message=*/errorMsg,
      utils::error_source::kErrorSourceRuntime.c_str(),
      utils::error_code::kInvalidState.c_str(),
      /*isRetriable=*/isRetriableCause(cause));
}

RpcResponse decodeRpcResponse(std::unique_ptr<Message> response) {
  CELEBORN_CHECK(
      response && response->type() == Message::RPC_RESPONSE,
      "responseMsg type should be RPC_RESPONSE");
  return RpcResponse(*static_cast<RpcResponse*>(response.get()));
}

[[noreturn]] void failSyncRpc(
    const char* file,
    size_t line,
    const char* function,
    long requestId,
    Timeout timeout,
    const std::exception& cause) {
  const auto errorMsg = fmt::format(
      "sendRpc failure, requestId: {}, timeout: {}, errorMsg: {}",
      requestId,
      timeout,
      folly::exceptionStr(cause).toStdString());
  LOG(ERROR) << errorMsg;
  failPreservingRetriable(file, line, function, errorMsg, cause);
}
} // namespace

folly::SocketAddress detail::resolveAddress(
    const std::string& host,
    uint16_t port) {
  // Folly's host:port parser accepts the bracketed IPv6 hosts advertised by
  // JVM workers, including addresses with a scope ID.
  folly::SocketAddress address;
  address.setFromHostPort(fmt::format("{}:{}", host, port));
  return address;
}

void MessageSerializeHandler::read(
    Context* ctx,
    std::unique_ptr<folly::IOBuf> msg) {
  auto buffer = memory::ByteBuffer::createReadOnly(std::move(msg));
  ctx->fireRead(Message::decodeFrom(std::move(buffer)));
}

folly::Future<folly::Unit> MessageSerializeHandler::write(
    Context* ctx,
    std::unique_ptr<Message> msg) {
  return ctx->fireWrite(msg->encode()->getData());
}

struct TransportClient::Connection {
  Connection(
      std::unique_ptr<wangle::ClientBootstrap<SerializePipeline>> bootstrap,
      std::unique_ptr<MessageDispatcher> dispatcher,
      std::shared_ptr<folly::IOThreadPoolExecutor> executor)
      : executor(std::move(executor)),
        bootstrap(std::move(bootstrap)),
        dispatcher(std::move(dispatcher)) {
    auto* pipeline = this->bootstrap ? this->bootstrap->getPipeline() : nullptr;
    if (pipeline && pipeline->getTransport()) {
      eventBase = pipeline->getTransport()->getEventBase();
    }
  }

  static void destroy(Connection* rawConnection) {
    std::unique_ptr<Connection> connection(rawConnection);
    auto* eventBase = connection->eventBase;
    if (!eventBase) {
      return;
    }

    // The bootstrap also holds the pool. Keep it alive until after both
    // Wangle components have been destroyed.
    auto executor = std::move(connection->executor);
    // The pool may have replaced a retired client while a local reader still
    // held it. Releasing that last reference must not wait for the old I/O
    // loop.
    if (executor && !connection->deferTeardown.load() &&
        connection->dispatcher->isAvailable() &&
        !eventBase->isInEventBaseThread() &&
        !executor->getEventBaseManager()->getExistingEventBase()) {
      // An off-I/O caller can release its executor reference directly.
      eventBase->runInEventBaseThreadAndWait(
          [connection = std::move(connection)]() mutable {
            connection.reset();
          });
      return;
    }

    // Even on this EventBase, a synchronous socket callback may still be
    // unwinding. Unregister the dispatcher only after that callback returns.
    eventBase->runInEventBaseThreadAlwaysEnqueue(
        [connection = std::move(connection),
         executor = std::move(executor)]() mutable {
          connection.reset();
          if (executor) {
            // Release the I/O pool off its own threads to avoid a self-join.
            // A process-wide factory can still trigger this callback during
            // static destruction, so the release executor must outlive it.
            static folly::Indestructible<folly::CPUThreadPoolExecutor>
                releaseExecutor{1};
            releaseExecutor->add([executor = std::move(executor)]() mutable {
              executor.reset();
            });
          }
        });
  }

  std::shared_ptr<folly::IOThreadPoolExecutor> executor;
  std::unique_ptr<wangle::ClientBootstrap<SerializePipeline>> bootstrap;
  std::unique_ptr<MessageDispatcher> dispatcher;
  folly::EventBase* eventBase{nullptr};
  std::atomic<bool> deferTeardown{false};

  // A stalled I/O loop may outlive the cleanup deadline. Bound the work
  // still queued on this connection, independently of the cleanup tasks.
  folly::LifoSem closeSlots{64};
};

TransportClient::TransportClient(
    std::unique_ptr<wangle::ClientBootstrap<SerializePipeline>> client,
    std::unique_ptr<MessageDispatcher> dispatcher,
    Timeout defaultTimeout,
    std::shared_ptr<folly::IOThreadPoolExecutor> clientExecutor,
    std::optional<folly::SocketAddress> peerAddress)
    : connection_(
          new Connection(
              std::move(client),
              std::move(dispatcher),
              std::move(clientExecutor)),
          Connection::destroy),
      defaultTimeout_(defaultTimeout),
      peerAddress_(std::move(peerAddress)) {}

TransportClient::~TransportClient() = default;

void TransportClient::deferConnectionTeardown() noexcept {
  connection_->deferTeardown.store(true);
}

bool TransportClient::active() const {
  return connection_->dispatcher->isAvailable();
}

RpcResponse TransportClient::sendRpcRequestSync(
    const RpcRequest& request,
    Timeout timeout) {
  try {
    auto requestMsg = std::make_unique<RpcRequest>(request);
    auto future =
        connection_->dispatcher->sendRpcRequest(std::move(requestMsg));
    return decodeRpcResponse(std::move(future).get(timeout));
  } catch (const std::exception& e) {
    failSyncRpc(
        __FILE__, __LINE__, __FUNCTION__, request.requestId(), timeout, e);
  }
}

std::optional<RpcResponse> TransportClient::sendRpcRequestSyncIfActive(
    const RpcRequest& request) {
  return sendRpcRequestSyncIfActive(request, defaultTimeout_);
}

std::optional<RpcResponse> TransportClient::sendRpcRequestSyncIfActive(
    const RpcRequest& request,
    Timeout timeout) {
  auto* eventBase = connection_->eventBase;
  if (!eventBase) {
    if (!active()) {
      return std::nullopt;
    }
    return sendRpcRequestSync(request, timeout);
  }
  CELEBORN_CHECK(
      !eventBase->isInEventBaseThread(),
      "sendRpcRequestSyncIfActive cannot wait on its own EventBase");

  using Clock = std::chrono::steady_clock;
  using ReplyFuture = folly::Future<std::unique_ptr<Message>>;
  const auto deadline = Clock::now() + timeout;
  const auto remaining = [deadline] {
    return std::chrono::ceil<folly::HighResDuration>(
        std::max(Clock::duration::zero(), deadline - Clock::now()));
  };
  try {
    folly::Promise<std::optional<ReplyFuture>> submitted;
    auto submission = submitted.getSemiFuture();
    // TODO: Bound queued OPEN_STREAM requests separately from stream closes.
    // Timed-out submissions stay queued until the EventBase runs again.
    eventBase->runInEventBaseThreadAlwaysEnqueue(
        [connection = std::weak_ptr<Connection>(connection_),
         requestMsg = std::make_unique<RpcRequest>(request),
         deadline,
         submitted = std::move(submitted)]() mutable {
          submitted.setWith([&]() -> std::optional<ReplyFuture> {
            auto resources = connection.lock();
            if (Clock::now() >= deadline) {
              throw folly::FutureTimeout();
            }
            if (!resources || !resources->dispatcher->isAvailable()) {
              return std::nullopt;
            }
            return resources->dispatcher->sendRpcRequest(std::move(requestMsg));
          });
        });
    auto reply = std::move(submission).get(remaining());
    if (!reply) {
      return std::nullopt;
    }
    return decodeRpcResponse(std::move(*reply).get(remaining()));
  } catch (const std::exception& e) {
    failSyncRpc(
        __FILE__, __LINE__, __FUNCTION__, request.requestId(), timeout, e);
  }
}

void TransportClient::sendRpcRequestWithoutResponse(const RpcRequest& request) {
  try {
    auto requestMsg = std::make_unique<RpcRequest>(request);
    connection_->dispatcher->sendRpcRequestWithoutResponse(
        std::move(requestMsg));
  } catch (const std::exception& e) {
    std::string errorMsg = fmt::format(
        "sendRpc failure, requestId: {}, errorMsg: {}",
        request.requestId(),
        folly::exceptionStr(e).toStdString());
    LOG(ERROR) << errorMsg;
    CELEBORN_FAIL(errorMsg);
  }
}

void TransportClient::sendRpcRequestWithoutResponse(
    const RpcRequest& request,
    std::function<void(bool)> onWriteComplete) {
  // Keep the callback here until the dispatcher has accepted the request.
  // Cloning the request or submitting it can throw before any write starts.
  auto submission = folly::makeTryWith([&] {
    connection_->dispatcher->sendRpcRequestWithoutResponse(
        std::make_unique<RpcRequest>(request), onWriteComplete);
  });
  if (submission.hasException()) {
    LOG(ERROR) << "Failed to submit one-way request " << request.requestId()
               << ": " << submission.exception().what();
    if (onWriteComplete) {
      folly::makeTryWith([&] { onWriteComplete(false); });
    }
  }
}

void TransportClient::submitStreamClose(
    RpcRequest request,
    std::chrono::steady_clock::time_point deadline,
    std::function<void(bool)> onWriteComplete) {
  auto* eventBase = connection_->eventBase;
  if (!eventBase) {
    sendRpcRequestWithoutResponse(request, std::move(onWriteComplete));
    return;
  }
  const bool enqueue = !eventBase->isInEventBaseThread();
  if (enqueue && !connection_->closeSlots.tryWait()) {
    if (onWriteComplete) {
      onWriteComplete(false);
    }
    return;
  }
  auto slot = folly::makeGuard([connection = connection_.get(), enqueue] {
    if (enqueue) {
      connection->closeSlots.post();
    }
  });
  auto submit = [connection = std::weak_ptr<Connection>(connection_),
                 request = std::make_unique<RpcRequest>(request),
                 enqueue,
                 deadline,
                 complete = std::move(onWriteComplete)]() mutable {
    // A write can fail other requests inline and release the last
    // TransportClient. Keep the dispatcher and pipeline alive until it returns.
    auto resources = connection.lock();
    SCOPE_EXIT {
      if (resources && enqueue) {
        resources->closeSlots.post();
      }
    };
    if (!resources || std::chrono::steady_clock::now() >= deadline ||
        folly::makeTryWith([&] {
          resources->dispatcher->sendRpcRequestWithoutResponse(
              std::move(request), complete);
        }).hasException()) {
      if (complete) {
        folly::makeTryWith([&] { complete(false); });
      }
    }
  };
  if (enqueue) {
    eventBase->runInEventBaseThreadAlwaysEnqueue(std::move(submit));
  } else {
    // Submit inline here to preserve order with a following OpenStream.
    submit();
  }
  slot.dismiss();
}

void TransportClient::pushDataAsync(
    const PushData& pushData,
    Timeout timeout,
    std::shared_ptr<RpcResponseCallback> callback) {
  try {
    auto requestMsg = std::make_unique<PushData>(pushData);
    auto future =
        connection_->dispatcher->sendPushDataRequest(std::move(requestMsg));
    std::move(future)
        .within(timeout)
        .thenValue(
            [_callback = callback](std::unique_ptr<Message> responseMsg) {
              if (responseMsg->type() == Message::RPC_RESPONSE) {
                auto rpcResponse =
                    reinterpret_cast<RpcResponse*>(responseMsg.get());
                _callback->onSuccess(rpcResponse->body());
              } else {
                _callback->onFailure(std::make_unique<std::runtime_error>(
                    "pushData return value type is not rpcResponse"));
              }
            })
        .thenError([_callback = callback](const folly::exception_wrapper& e) {
          _callback->onFailure(toCallbackException(e));
        });

  } catch (std::exception& e) {
    auto errorMsg = fmt::format(
        "PushData failed. shuffleKey: {}, partitionUniqueId: {}, mode: {}, error message: {}",
        pushData.shuffleKey(),
        pushData.partitionUniqueId(),
        pushData.mode(),
        e.what());
    LOG(ERROR) << errorMsg;
    callback->onFailure(
        wrapCallbackException(__FILE__, __LINE__, __FUNCTION__, errorMsg, e));
  }
}

void TransportClient::pushMergedDataAsync(
    const PushMergedData& pushMergedData,
    Timeout timeout,
    std::shared_ptr<RpcResponseCallback> callback) {
  try {
    auto requestMsg = std::make_unique<PushMergedData>(pushMergedData);
    auto future =
        connection_->dispatcher->sendPushDataRequest(std::move(requestMsg));
    std::move(future)
        .within(timeout)
        .thenValue(
            [_callback = callback](std::unique_ptr<Message> responseMsg) {
              if (responseMsg->type() == Message::RPC_RESPONSE) {
                auto rpcResponse =
                    reinterpret_cast<RpcResponse*>(responseMsg.get());
                _callback->onSuccess(rpcResponse->body());
              } else {
                _callback->onFailure(std::make_unique<std::runtime_error>(
                    "pushMergedData return value type is not rpcResponse"));
              }
            })
        .thenError([_callback = callback](const folly::exception_wrapper& e) {
          _callback->onFailure(toCallbackException(e));
        });

  } catch (std::exception& e) {
    auto errorMsg = fmt::format(
        "PushMergedData failed. shuffleKey: {}, mode: {}, error message: {}",
        pushMergedData.shuffleKey(),
        pushMergedData.mode(),
        e.what());
    LOG(ERROR) << errorMsg;
    callback->onFailure(
        wrapCallbackException(__FILE__, __LINE__, __FUNCTION__, errorMsg, e));
  }
}

void TransportClient::fetchChunkAsync(
    const protocol::StreamChunkSlice& streamChunkSlice,
    const RpcRequest& request,
    FetchChunkSuccessCallback onSuccess,
    FetchChunkFailureCallback onFailure) {
  try {
    auto requestMsg = std::make_unique<RpcRequest>(request);
    auto future = connection_->dispatcher->sendFetchChunkRequest(
        streamChunkSlice, std::move(requestMsg));
    std::move(future)
        .thenValue([=, _onSuccess = onSuccess, _onFailure = onFailure](
                       std::unique_ptr<Message> responseMsg) {
          if (responseMsg->type() == Message::CHUNK_FETCH_SUCCESS) {
            auto chunkFetchSuccess =
                reinterpret_cast<ChunkFetchSuccess*>(responseMsg.get());
            _onSuccess(streamChunkSlice, chunkFetchSuccess->body());
          } else {
            _onFailure(
                streamChunkSlice,
                std::make_unique<std::runtime_error>(fmt::format(
                    "chunk fetch of streamChunkSlice {} does not succeed",
                    streamChunkSlice.toString())));
          }
        })
        .thenError(
            [=, _onFailure = onFailure](const folly::exception_wrapper& e) {
              _onFailure(streamChunkSlice, toCallbackException(e));
            });
  } catch (std::exception& e) {
    LOG(ERROR) << "fetchChunk failed. streamChunkSlice: "
               << streamChunkSlice.toString() << ", errorMsg: " << e.what();
    failPreservingRetriable(__FILE__, __LINE__, __FUNCTION__, e.what(), e);
  }
}

SerializePipeline::Ptr MessagePipelineFactory::newPipeline(
    std::shared_ptr<folly::AsyncTransport> sock) {
  auto pipeline = SerializePipeline::create();
  pipeline->addBack(wangle::AsyncSocketHandler(sock));
  // Ensure we can write from any thread.
  pipeline->addBack(wangle::EventBaseHandler());
  pipeline->addBack(FrameDecoder());
  pipeline->addBack(MessageSerializeHandler());
  pipeline->finalize();

  return pipeline;
}

TransportClientFactory::TransportClientFactory(
    const std::shared_ptr<const conf::CelebornConf>& conf) {
  numConnectionsPerPeer_ = conf->networkIoNumConnectionsPerPeer();
  rpcLookupTimeout_ = conf->rpcLookupTimeout();
  connectTimeout_ = conf->networkConnectTimeout();
  numClientThreads_ = conf->networkIoClientThreads();
  if (numClientThreads_ <= 0) {
    numClientThreads_ = std::thread::hardware_concurrency() * 2;
  }
  clientExecutor_ =
      std::make_shared<folly::IOThreadPoolExecutor>(numClientThreads_);
}

std::shared_ptr<TransportClient> TransportClientFactory::createClient(
    const std::string& host,
    uint16_t port) {
  return createClient(host, port, std::rand());
}

std::shared_ptr<TransportClient> TransportClientFactory::createClient(
    const std::string& host,
    uint16_t port,
    int32_t partitionId) {
  const auto address = detail::resolveAddress(host, port);
  auto pool = clientPools_.withLock([&](auto& registry) {
    auto iter = registry.find(address);
    if (iter != registry.end()) {
      return iter->second;
    }
    auto createdPool = std::make_shared<ClientPool>();
    createdPool->clients.resize(numConnectionsPerPeer_);
    registry[address] = createdPool;
    return createdPool;
  });
  auto clientId = partitionId % numConnectionsPerPeer_;
  {
    std::lock_guard<std::mutex> lock(pool->mutex);
    // TODO: auto-disconnect if the connection is idle for a long time?
    if (pool->clients[clientId] && pool->clients[clientId]->active()) {
      VLOG(1) << "reusing client for address host " << host << " port " << port;
      return pool->clients[clientId];
    }

    auto bootstrap =
        std::make_unique<wangle::ClientBootstrap<SerializePipeline>>();
    bootstrap->group(clientExecutor_);
    bootstrap->pipelineFactory(std::make_shared<MessagePipelineFactory>());
    try {
      // TODO: Include the wait to start connecting on the I/O EventBase in
      // rpcLookupTimeout_, keeping the bootstrap alive through the callback.
      auto pipeline = bootstrap->connect(address).get(rpcLookupTimeout_);

      auto dispatcher = std::make_unique<MessageDispatcher>();
      dispatcher->setPipeline(pipeline);
      pool->clients[clientId] = std::make_shared<TransportClient>(
          std::move(bootstrap),
          std::move(dispatcher),
          connectTimeout_,
          clientExecutor_,
          address);
      return pool->clients[clientId];
    } catch (const std::exception& e) {
      std::string errorMsg = fmt::format(
          "connect to server failure, serverAddr: {}:{}, timeout: {}, errorMsg: {}",
          host,
          port,
          rpcLookupTimeout_,
          folly::exceptionStr(e).toStdString());
      LOG(ERROR) << errorMsg;
      // Failing to establish a connection is transient: the peer may be
      // restarting, or the network may be briefly unavailable. Classify it as
      // retriable rather than as an invariant violation, so that the
      // createReaderWithRetry and push failover paths can tell it apart from a
      // terminal failure.
      throw utils::CelebornRuntimeError(
          __FILE__,
          __LINE__,
          __FUNCTION__,
          /*expression=*/"",
          /*message=*/errorMsg,
          utils::error_source::kErrorSourceRuntime.c_str(),
          utils::error_code::kInvalidState.c_str(),
          /*isRetriable=*/true);
    }
  }
}

folly::Future<std::unique_ptr<TransportClient>> connectForStreamCleanup(
    const folly::SocketAddress& address,
    std::chrono::steady_clock::time_point deadline) {
  const auto remaining = deadline - std::chrono::steady_clock::now();
  if (remaining <= decltype(remaining)::zero()) {
    return folly::makeFuture<std::unique_ptr<TransportClient>>(
        folly::FutureTimeout());
  }
  const auto timeout = std::chrono::ceil<std::chrono::milliseconds>(remaining);
  auto* eventBase = folly::EventBaseManager::get()->getExistingEventBase();
  CELEBORN_CHECK_NOT_NULL(eventBase);
  auto bootstrap =
      std::make_unique<wangle::ClientBootstrap<SerializePipeline>>();
  bootstrap->pipelineFactory(std::make_shared<MessagePipelineFactory>());
  // The socket connect has its own timeout. Keep the bootstrap alive through
  // the connect callback, then use and destroy the client on this EventBase.
  return bootstrap->connect(address, timeout)
      .via(eventBase)
      .thenValue([bootstrap = std::move(bootstrap), deadline, timeout, address](
                     SerializePipeline* pipeline) mutable {
        if (std::chrono::steady_clock::now() >= deadline) {
          throw folly::FutureTimeout();
        }
        if (!pipeline || !pipeline->getTransport() ||
            !pipeline->getTransport()->good()) {
          throw std::runtime_error("Stream cleanup connection closed");
        }
        auto dispatcher = std::make_unique<MessageDispatcher>();
        dispatcher->setPipeline(pipeline);
        return std::make_unique<TransportClient>(
            std::move(bootstrap),
            std::move(dispatcher),
            timeout,
            nullptr,
            address);
      });
}

} // namespace network
} // namespace celeborn
