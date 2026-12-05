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

#include "celeborn/client/reader/LocalPartitionReader.h"

#include <folly/ScopeGuard.h>
#include <folly/io/async/HHWheelTimer.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <folly/synchronization/LifoSem.h>
#include <chrono>
#include <limits>

#include "celeborn/client/ShuffleClient.h"
#include "celeborn/network/TransportClient.h"

namespace celeborn {
namespace client {

std::shared_ptr<LocalPartitionReader> LocalPartitionReader::tryCreate(
    const std::shared_ptr<const conf::CelebornConf>& conf,
    const std::string& shuffleKey,
    const protocol::PartitionLocation& location,
    int32_t startMapIndex,
    int32_t endMapIndex,
    std::shared_ptr<network::TransportClient> client,
    std::shared_ptr<network::TransportClientFactory> clientFactory,
    utils::ConcurrentHashSet<std::string>* workersWithLocalOpenFailures) {
  CELEBORN_CHECK_NOT_NULL(client.get());
  CELEBORN_CHECK_NOT_NULL(clientFactory.get());
  const auto worker = location.hostAndFetchPort();
  if (workersWithLocalOpenFailures &&
      workersWithLocalOpenFailures->contains(worker)) {
    return nullptr;
  }
  auto reader = std::shared_ptr<LocalPartitionReader>(new LocalPartitionReader(
      location, std::move(client), std::move(clientFactory)));
  protocol::OpenStream openStream(
      shuffleKey, location.filename(), startMapIndex, endMapIndex, true);
  network::RpcRequest request(
      network::Message::nextRequestId(),
      openStream.toTransportMessage().toReadOnlyByteBuffer());
  auto response =
      reader->client_->sendRpcRequestSync(request, conf->clientFetchTimeout());
  reader->streamHandler_ = protocol::StreamHandler::fromTransportMessage(
      protocol::TransportMessage(response.body()));
  try {
    if (reader->tryOpenFile()) {
      ShuffleClient::recordLocalReader();
      return reader;
    }
    if (!workersWithLocalOpenFailures ||
        workersWithLocalOpenFailures->insert(worker)) {
      LOG(WARNING) << "Cannot open local shuffle file "
                   << reader->streamHandler_->fullPath << " from " << worker
                   << ", using network reads for this worker.";
    }
  } catch (const utils::CelebornException& e) {
    LOG(WARNING) << "Cannot use local shuffle file "
                 << reader->streamHandler_->fullPath
                 << ", falling back to network reads: " << e.what();
  }
  // Destroying the reader sends BUFFER_STREAM_END before the network open.
  return nullptr;
}

LocalPartitionReader::LocalPartitionReader(
    const protocol::PartitionLocation& location,
    std::shared_ptr<network::TransportClient> client,
    std::shared_ptr<network::TransportClientFactory> clientFactory)
    : location_(location),
      client_(std::move(client)),
      clientFactory_(std::move(clientFactory)) {}

LocalPartitionReader::~LocalPartitionReader() {
  if (file_.is_open()) {
    file_.close();
  }
  if (auto streamId = takeStreamIdForClose()) {
    if (client_->active()) {
      sendStreamEnd(*client_, clientFactory_, location_, *streamId);
    } else {
      scheduleStreamEnd(
          clientFactory_, location_, *streamId, client_->peerAddress());
    }
  }
}

std::optional<int64_t> LocalPartitionReader::takeStreamIdForClose() {
  if (!streamHandler_) {
    return std::nullopt;
  }
  const auto streamId = streamHandler_->streamId;
  streamHandler_.reset();
  return streamId;
}

namespace {
network::RpcRequest streamEndRequest(int64_t streamId) {
  protocol::BufferStreamEnd streamEnd;
  streamEnd.streamId = streamId;
  return network::RpcRequest(
      network::Message::nextRequestId(),
      streamEnd.toTransportMessage().toReadOnlyByteBuffer());
}

struct StreamCleanupExecutor {
  // A delayed retry keeps its slot until the close completes or expires.
  folly::LifoSem slots{64};
  folly::ScopedEventBaseThread thread{"StreamCleanup"};
};

StreamCleanupExecutor& streamCleanupExecutor() {
  static StreamCleanupExecutor executor;
  return executor;
}

using Clock = std::chrono::steady_clock;
constexpr auto kCleanupTimeout = std::chrono::seconds(3);
constexpr auto kCleanupRetryInterval = std::chrono::milliseconds(50);

class PendingStreamEnd : public folly::HHWheelTimer::Callback,
                         public std::enable_shared_from_this<PendingStreamEnd> {
 public:
  PendingStreamEnd(
      std::string host,
      uint16_t port,
      int64_t streamId,
      std::optional<folly::SocketAddress> peer,
      Clock::time_point deadline,
      StreamCleanupExecutor& cleanup)
      : host_(std::move(host)),
        port_(port),
        streamId_(streamId),
        peer_(std::move(peer)),
        deadline_(deadline),
        executor_(folly::getKeepAliveToken(cleanup.thread.getEventBase())),
        slots_(cleanup.slots) {}

  ~PendingStreamEnd() override {
    slots_.post();
  }

  void start(std::shared_ptr<network::TransportClientFactory> factory) {
    factory_ = std::move(factory);
    auto remaining = deadline_ - Clock::now();
    if (!factory_ || remaining <= Clock::duration::zero()) {
      return;
    }
    executor_->timer().scheduleTimeout(
        this, std::chrono::ceil<std::chrono::milliseconds>(remaining));
    // Keep the task alive until write completion or expiry. A transport may
    // hold its callback longer, so it only gets a weak reference.
    pending_ = shared_from_this();
    connect();
  }

 private:
  void finish() {
    cancelTimeout();
    pending_.reset();
  }

  void timeoutExpired() noexcept override {
    finish();
  }

  void connect() {
    if (!pending_ || Clock::now() >= deadline_) {
      finish();
      return;
    }
    folly::makeFutureWith([&] {
      return factory_->getClientForStreamCleanupAsync(
          host_, port_, deadline_, peer_);
    }).thenTryInline([weak = weak_from_this()](auto&& result) {
      if (auto task = weak.lock()) {
        task->write(std::move(result));
      }
    });
  }

  void write(folly::Try<std::shared_ptr<network::TransportClient>> result) {
    if (result.hasException()) {
      VLOG(1) << "Failed to close local shuffle stream " << streamId_ << ": "
              << result.exception().what();
      finish();
      return;
    }
    if (!pending_ || Clock::now() >= deadline_) {
      finish();
      return;
    }
    auto client = std::move(result).value();
    if (!client) {
      retry();
      return;
    }
    client_ = std::move(client);
    try {
      client_->sendRpcRequestWithoutResponse(
          streamEndRequest(streamId_), [weak = weak_from_this()](bool written) {
            if (auto task = weak.lock()) {
              // A pooled client can report completion on its transport thread.
              // Release the client and factory on the cleanup loop.
              auto* eventBase = task->executor_.get();
              eventBase->runInEventBaseThreadAlwaysEnqueue(
                  [task = std::move(task), written] {
                    if (written) {
                      task->finish();
                    } else {
                      task->retry();
                    }
                  });
            }
          });
    } catch (...) {
      retry();
    }
  }

  void retry() {
    client_.reset();
    const auto retryAt = Clock::now() + kCleanupRetryInterval;
    if (!pending_ || retryAt >= deadline_) {
      finish();
      return;
    }
    executor_->scheduleAt(
        [weak = weak_from_this()] {
          if (auto task = weak.lock()) {
            task->connect();
          }
        },
        retryAt);
  }

  std::string host_;
  uint16_t port_;
  int64_t streamId_;
  std::optional<folly::SocketAddress> peer_;
  Clock::time_point deadline_;
  folly::Executor::KeepAlive<folly::EventBase> executor_;
  folly::LifoSem& slots_;
  std::shared_ptr<network::TransportClientFactory> factory_;
  std::shared_ptr<network::TransportClient> client_;
  std::shared_ptr<PendingStreamEnd> pending_;
};

template <typename GetFactory>
void enqueueStreamEnd(
    const std::string& host,
    uint16_t port,
    int64_t streamId,
    const std::optional<folly::SocketAddress>& peer,
    GetFactory getFactory) noexcept {
  try {
    const auto deadline = Clock::now() + kCleanupTimeout;
    auto& cleanup = streamCleanupExecutor();
    if (!cleanup.slots.tryWait()) {
      LOG(WARNING) << "Stream cleanup queue is full, dropping close for stream "
                   << streamId;
      return;
    }
    auto slot = folly::makeGuard([&cleanup] { cleanup.slots.post(); });
    auto task = std::make_shared<PendingStreamEnd>(
        host, port, streamId, peer, deadline, cleanup);
    slot.dismiss();
    cleanup.thread.add(
        [task = std::move(task), getFactory = std::move(getFactory)] {
          task->start(getFactory());
        });
  } catch (const std::exception& e) {
    LOG(WARNING) << "Failed to schedule close for local shuffle stream "
                 << streamId << ": " << e.what();
  } catch (...) {
    LOG(WARNING) << "Failed to schedule close for local shuffle stream "
                 << streamId;
  }
}
} // namespace

void LocalPartitionReader::sendStreamEnd(
    network::TransportClient& client,
    const std::shared_ptr<network::TransportClientFactory>& clientFactory,
    const protocol::PartitionLocation& location,
    int64_t streamId) noexcept {
  try {
    client.sendRpcRequestWithoutResponse(
        streamEndRequest(streamId),
        [factory = std::weak_ptr{clientFactory},
         host = location.host,
         port = location.fetchPort,
         peer = client.peerAddress(),
         streamId](bool written) {
          // Only acquire the factory on the cleanup thread. Releasing its last
          // reference on the transport thread could make the executor join
          // itself.
          if (!written && !factory.expired()) {
            enqueueStreamEnd(host, port, streamId, peer, [factory] {
              return factory.lock();
            });
          }
        });
  } catch (...) {
    // The request or callback could not be constructed for the first send.
    scheduleStreamEnd(clientFactory, location, streamId, client.peerAddress());
  }
}

void LocalPartitionReader::scheduleStreamEnd(
    const std::shared_ptr<network::TransportClientFactory>& clientFactory,
    const protocol::PartitionLocation& location,
    int64_t streamId,
    const std::optional<folly::SocketAddress>& peer) noexcept {
  enqueueStreamEnd(
      location.host, location.fetchPort, streamId, peer, [clientFactory] {
        return clientFactory;
      });
}

bool LocalPartitionReader::tryOpenFile() {
  const auto& handler = *streamHandler_;
  CELEBORN_CHECK_GE(
      handler.numChunks,
      0,
      "Negative chunk count for local shuffle file {}",
      handler.fullPath);
  if (handler.numChunks == 0) {
    return true;
  }

  const auto& offsets = handler.chunkOffsets;
  CELEBORN_CHECK_EQ(
      offsets.size(),
      static_cast<size_t>(handler.numChunks) + 1,
      "Invalid chunk offsets for local shuffle file {}",
      handler.fullPath);
  CELEBORN_CHECK(
      offsets.front() >= 0,
      "Negative chunk offset for local shuffle file {}",
      handler.fullPath);
  for (size_t i = 1; i < offsets.size(); ++i) {
    CELEBORN_CHECK(
        offsets[i] > offsets[i - 1] &&
            offsets[i] - offsets[i - 1] <= std::numeric_limits<int32_t>::max(),
        "Invalid size for chunk {} in local shuffle file {}",
        i - 1,
        handler.fullPath);
  }
  CELEBORN_CHECK(!handler.fullPath.empty(), "Missing local shuffle file path");
  file_.open(handler.fullPath, std::ios::binary);
  if (!file_.is_open()) {
    return false;
  }
  file_.seekg(0, std::ios::end);
  const auto fileSize = static_cast<std::streamoff>(file_.tellg());
  CELEBORN_CHECK(
      fileSize >= 0 && offsets.back() <= fileSize,
      "Chunk offsets are outside local shuffle file {}",
      handler.fullPath);
  file_.seekg(offsets.front(), std::ios::beg);
  CELEBORN_CHECK(
      file_.good(),
      "Failed to seek in local shuffle file {}",
      handler.fullPath);
  VLOG(1) << "Read local shuffle file " << handler.fullPath;
  return true;
}

bool LocalPartitionReader::hasNext() {
  return nextChunk_ < static_cast<size_t>(streamHandler_->numChunks);
}

std::unique_ptr<memory::ReadOnlyByteBuffer> LocalPartitionReader::next() {
  CELEBORN_CHECK(hasNext(), "No more chunks in local shuffle stream");
  const auto& offsets = streamHandler_->chunkOffsets;
  const auto size =
      static_cast<size_t>(offsets[nextChunk_ + 1] - offsets[nextChunk_]);
  auto data = folly::IOBuf::createCombined(size);
  // TODO: Prefetch the next chunk while the caller processes the current one.
  file_.read(
      reinterpret_cast<char*>(data->writableData()),
      static_cast<std::streamsize>(size));
  CELEBORN_CHECK(
      file_.good(),
      "Failed to read chunk {} from local shuffle file {}",
      nextChunk_,
      streamHandler_->fullPath);
  data->append(size);
  ++nextChunk_;
  return memory::ByteBuffer::createReadOnly(std::move(data), false);
}

const protocol::PartitionLocation& LocalPartitionReader::getLocation() const {
  return location_;
}

} // namespace client
} // namespace celeborn
