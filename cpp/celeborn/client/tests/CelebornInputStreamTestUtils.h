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

#include <gtest/gtest.h>
#include <unistd.h>
#include <algorithm>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

#include "celeborn/client/ShuffleClient.h"
#include "celeborn/client/compress/Compressor.h"
#include "celeborn/client/reader/CelebornInputStream.h"
#include "celeborn/conf/CelebornConf.h"
#include "celeborn/network/TransportClient.h"
#include "celeborn/utils/ProcessBase.h"

namespace celeborn::client::test {

using conf::CelebornConf;
using memory::ByteBuffer;
using memory::ReadOnlyByteBuffer;
using network::FetchChunkFailureCallback;
using network::FetchChunkSuccessCallback;
using network::MessageDispatcher;
using network::RpcRequest;
using network::RpcResponse;
using network::TransportClient;
using network::TransportClientFactory;
using protocol::PartitionLocation;
using protocol::PartitionPushFailedBatches;
using protocol::StorageInfo;
using protocol::StreamChunkSlice;
using protocol::TransportMessage;
using utils::MS;

class StubShuffleClient : public ShuffleClient {
 public:
  explicit StubShuffleClient(
      std::shared_ptr<CelebornConf> conf,
      std::shared_ptr<ShuffleClient::FetchExcludedWorkers> excludedWorkers)
      : conf_(std::move(conf)), excludedWorkers_(std::move(excludedWorkers)) {}

  void setupLifecycleManagerRef(std::string&, int) override {}
  void setupLifecycleManagerRef(
      std::shared_ptr<network::NettyRpcEndpointRef>&) override {}
  int pushData(int, int, int, int, const uint8_t*, size_t, size_t, int, int)
      override {
    return 0;
  }
  int mergeData(int, int, int, int, const uint8_t*, size_t, size_t, int, int)
      override {
    return 0;
  }
  void pushMergedData(int, int, int) override {}
  void mapperEnd(int, int, int, int) override {}
  void cleanup(int, int, int) override {}
  void updateReducerFileGroup(int) override {}
  std::unique_ptr<CelebornInputStream> readPartition(int, int, int, int, int)
      override {
    return nullptr;
  }
  std::unique_ptr<CelebornInputStream>
  readPartition(int, int, int, int, int, bool) override {
    return nullptr;
  }
  bool cleanupShuffle(int) override {
    return true;
  }
  void shutdown() override {}

  void excludeFailedFetchLocation(
      const std::string& hostAndFetchPort,
      const std::exception& e) override {
    if (conf_->clientPushReplicateEnabled() &&
        conf_->clientFetchExcludeWorkerOnFailureEnabled() &&
        utils::isCriticalCauseForFetch(e)) {
      auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
                     std::chrono::steady_clock::now().time_since_epoch())
                     .count();
      excludedWorkers_->set(hostAndFetchPort, now);
    }
  }

 private:
  std::shared_ptr<CelebornConf> conf_;
  std::shared_ptr<ShuffleClient::FetchExcludedWorkers> excludedWorkers_;
};

inline std::shared_ptr<PartitionLocation> makeLocationWithPeer() {
  auto primary = std::make_shared<PartitionLocation>();
  primary->id = 0;
  primary->epoch = 0;
  primary->host = "primary-host";
  primary->pushPort = 1001;
  primary->fetchPort = 1002;
  primary->replicatePort = 1003;
  primary->mode = PartitionLocation::PRIMARY;
  primary->storageInfo = std::make_unique<StorageInfo>();
  primary->storageInfo->type = StorageInfo::HDD;

  auto replica = std::make_unique<PartitionLocation>();
  replica->id = 0;
  replica->epoch = 0;
  replica->host = "replica-host";
  replica->pushPort = 2001;
  replica->fetchPort = 2002;
  replica->replicatePort = 2003;
  replica->mode = PartitionLocation::REPLICA;
  replica->storageInfo = std::make_unique<StorageInfo>();
  replica->storageInfo->type = StorageInfo::HDD;

  primary->replicaPeer = std::move(replica);
  return primary;
}

inline std::shared_ptr<PartitionLocation> makeLocationWithoutPeer() {
  auto location = std::make_shared<PartitionLocation>();
  location->id = 0;
  location->epoch = 0;
  location->host = "solo-host";
  location->pushPort = 3001;
  location->fetchPort = 3002;
  location->replicatePort = 3003;
  location->mode = PartitionLocation::PRIMARY;
  location->storageInfo = std::make_unique<StorageInfo>();
  location->storageInfo->type = StorageInfo::HDD;
  return location;
}

inline std::shared_ptr<PartitionLocation> makeLocalLocation() {
  auto location = makeLocationWithoutPeer();
  location->host = utils::getCelebornLocalHostName();
  return location;
}

inline std::shared_ptr<CelebornConf> makeTestConf(
    bool replicateEnabled = true) {
  auto conf = std::make_shared<CelebornConf>();
  conf->registerProperty(CelebornConf::kNetworkIoRetryWait, "1ms");
  conf->registerProperty(
      CelebornConf::kClientFetchMaxRetriesForEachReplica, "2");
  conf->registerProperty(
      CelebornConf::kClientPushReplicateEnabled,
      replicateEnabled ? "true" : "false");
  conf->registerProperty(
      CelebornConf::kClientFetchExcludeWorkerOnFailureEnabled, "true");
  return conf;
}

// Creates a valid PbStreamHandler RpcResponse for WorkerPartitionReader
// construction. Each copy is safe to use independently (RpcResponse clones
// the body on copy).
inline RpcResponse makeStreamHandlerResponse(int numChunks = 1) {
  PbStreamHandler pb;
  pb.set_streamid(100);
  pb.set_numchunks(numChunks);
  for (int i = 0; i < numChunks; i++) {
    pb.add_chunkoffsets(i);
  }
  pb.set_fullpath("test-fullpath");
  TransportMessage transportMessage(STREAM_HANDLER, pb.SerializeAsString());
  return RpcResponse(1111, transportMessage.toReadOnlyByteBuffer());
}

// Creates a chunk buffer
inline std::unique_ptr<ReadOnlyByteBuffer> makeChunkBuffer(
    int mapId,
    int attemptId,
    int batchId,
    const std::string& payload) {
  const size_t totalSize = 4 * sizeof(int) + payload.size();
  auto buffer = ByteBuffer::createWriteOnly(totalSize, false);
  buffer->writeLE<int>(mapId);
  buffer->writeLE<int>(attemptId);
  buffer->writeLE<int>(batchId);
  buffer->writeLE<int>(static_cast<int>(payload.size()));
  buffer->writeFromString(payload);
  return ByteBuffer::toReadOnly(std::move(buffer));
}

// One batch (header + payload) of a multi-batch chunk.
struct TestBatch {
  int mapId;
  int attemptId;
  int batchId;
  std::string payload;
};

inline std::unique_ptr<ReadOnlyByteBuffer> makeMultiBatchChunkBuffer(
    const std::vector<TestBatch>& batches) {
  size_t totalSize = 0;
  for (const auto& batch : batches) {
    totalSize += 4 * sizeof(int) + batch.payload.size();
  }
  auto buffer = ByteBuffer::createWriteOnly(totalSize, false);
  for (const auto& batch : batches) {
    buffer->writeLE<int>(batch.mapId);
    buffer->writeLE<int>(batch.attemptId);
    buffer->writeLE<int>(batch.batchId);
    buffer->writeLE<int>(static_cast<int>(batch.payload.size()));
    buffer->writeFromString(batch.payload);
  }
  return ByteBuffer::toReadOnly(std::move(buffer));
}

inline std::string compressBatch(
    compress::Compressor& compressor,
    const std::string& payload) {
  std::string result(compressor.getDstCapacity(payload.size()), '\0');
  result.resize(compressor.compress(
      reinterpret_cast<const uint8_t*>(payload.data()),
      0,
      payload.size(),
      reinterpret_cast<uint8_t*>(result.data()),
      0));
  return result;
}

class TemporaryShuffleFile {
 public:
  TemporaryShuffleFile()
      : path_((std::filesystem::temp_directory_path() /
               "celeborn-local-shuffle-XXXXXX")
                  .string()) {
    auto fd = ::mkstemp(path_.data());
    if (fd == -1) {
      throw std::system_error(
          errno, std::generic_category(), "Creating temporary shuffle file");
    }
    ::close(fd);
  }

  ~TemporaryShuffleFile() {
    std::remove(path_.c_str());
  }

  const std::string& path() const {
    return path_;
  }

 private:
  std::string path_;
};

// A TransportClient that records OpenStream requests and serves pre-configured
// fetch outcomes. A network OpenStream can also be made to fail once.
class SequencedMockTransportClient : public TransportClient {
 public:
  explicit SequencedMockTransportClient(
      std::unique_ptr<MessageDispatcher> dispatcher =
          std::make_unique<MessageDispatcher>(),
      std::optional<folly::SocketAddress> peerAddress = std::nullopt)
      : TransportClient(
            nullptr,
            std::move(dispatcher),
            MS(100),
            nullptr,
            std::move(peerAddress)),
        streamHandlerResponse_(makeStreamHandlerResponse()) {}

  RpcResponse sendRpcRequestSync(const RpcRequest& request, Timeout timeout)
      override {
    TransportMessage message(request.body());
    EXPECT_EQ(message.type(), OPEN_STREAM);
    PbOpenStream openStream;
    EXPECT_TRUE(openStream.ParseFromString(message.payload()));
    if (streamToCloseBeforeOpen_) {
      EXPECT_EQ(
          closedStreamIds(), std::vector<int64_t>{*streamToCloseBeforeOpen_});
      streamToCloseBeforeOpen_.reset();
    }
    openStreamRequests_.push_back(std::move(openStream));
    if (failNextNetworkOpen_ &&
        !openStreamRequests_.back().readlocalshuffle()) {
      failNextNetworkOpen_ = false;
      throw std::runtime_error("transient network OpenStream failure");
    }
    return streamHandlerResponse_;
  }

  void sendRpcRequestWithoutResponse(const RpcRequest& request) override {
    if (!active()) {
      return;
    }
    TransportMessage message(request.body());
    EXPECT_EQ(message.type(), BUFFER_STREAM_END);
    PbBufferStreamEnd streamEnd;
    EXPECT_TRUE(streamEnd.ParseFromString(message.payload()));
    std::lock_guard<std::mutex> lock(closedStreamsMutex_);
    closedStreamIds_.push_back(streamEnd.streamid());
    streamClosed_.notify_all();
  }

  void sendRpcRequestWithoutResponse(
      const RpcRequest& request,
      std::function<void(bool)> onWriteComplete) override {
    if (!active()) {
      onWriteComplete(false);
      return;
    }
    sendRpcRequestWithoutResponse(request);
    onWriteComplete(true);
  }

  void fetchChunkAsync(
      const StreamChunkSlice& streamChunkSlice,
      const RpcRequest& request,
      FetchChunkSuccessCallback onSuccess,
      FetchChunkFailureCallback onFailure) override {
    auto idx = fetchCallIdx_++;
    if (idx < fetchBehaviors_.size()) {
      fetchBehaviors_[idx](streamChunkSlice, onSuccess, onFailure);
    }
  }

  using FetchBehavior = std::function<void(
      const StreamChunkSlice&,
      FetchChunkSuccessCallback,
      FetchChunkFailureCallback)>;

  void addFetchSuccess(std::unique_ptr<ReadOnlyByteBuffer> chunk) {
    auto iobuf = std::shared_ptr<folly::IOBuf>(chunk->getData());
    fetchBehaviors_.push_back([iobuf](
                                  const StreamChunkSlice& slice,
                                  FetchChunkSuccessCallback onSuccess,
                                  FetchChunkFailureCallback) {
      onSuccess(slice, ByteBuffer::createReadOnly(iobuf->clone(), false));
    });
  }

  void addFetchFailure(const std::string& errorMessage) {
    fetchBehaviors_.push_back([errorMessage](
                                  const StreamChunkSlice& slice,
                                  FetchChunkSuccessCallback,
                                  FetchChunkFailureCallback onFailure) {
      onFailure(slice, std::make_unique<std::runtime_error>(errorMessage));
    });
  }

  void failNextNetworkOpen() {
    failNextNetworkOpen_ = true;
  }

  void expectStreamClosedBeforeOpen(int64_t streamId) {
    streamToCloseBeforeOpen_ = streamId;
  }

  void setStreamHandler(const PbStreamHandler& streamHandler) {
    TransportMessage message(STREAM_HANDLER, streamHandler.SerializeAsString());
    streamHandlerResponse_ = RpcResponse(1111, message.toReadOnlyByteBuffer());
  }

  const std::vector<PbOpenStream>& openStreamRequests() const {
    return openStreamRequests_;
  }

  std::vector<int64_t> closedStreamIds() {
    std::lock_guard<std::mutex> lock(closedStreamsMutex_);
    return closedStreamIds_;
  }

  bool waitForStreamClose(
      int64_t streamId,
      MS timeout = std::chrono::seconds(5)) {
    std::unique_lock<std::mutex> lock(closedStreamsMutex_);
    return streamClosed_.wait_for(lock, timeout, [&] {
      return std::find(
                 closedStreamIds_.begin(), closedStreamIds_.end(), streamId) !=
          closedStreamIds_.end();
    });
  }

  size_t fetchCalls() const {
    return fetchCallIdx_;
  }

 private:
  RpcResponse streamHandlerResponse_;
  std::vector<FetchBehavior> fetchBehaviors_;
  std::vector<PbOpenStream> openStreamRequests_;
  std::mutex closedStreamsMutex_;
  std::condition_variable streamClosed_;
  std::vector<int64_t> closedStreamIds_;
  size_t fetchCallIdx_{0};
  bool failNextNetworkOpen_{false};
  std::optional<int64_t> streamToCloseBeforeOpen_;
};

class LocalFallbackTransportClient : public SequencedMockTransportClient {
 public:
  explicit LocalFallbackTransportClient(const PbStreamHandler& localHandler)
      : SequencedMockTransportClient(),
        localStreamId_(localHandler.streamid()) {
    setStreamHandler(localHandler);
  }

  RpcResponse sendRpcRequestSync(const RpcRequest& request, Timeout timeout)
      override {
    auto response =
        SequencedMockTransportClient::sendRpcRequestSync(request, timeout);
    if (openStreamRequests().back().readlocalshuffle()) {
      return response;
    }
    EXPECT_EQ(closedStreamIds(), std::vector<int64_t>{localStreamId_});
    return makeStreamHandlerResponse();
  }

 private:
  const int64_t localStreamId_;
};

class SequencedMockClientFactory : public TransportClientFactory {
 public:
  explicit SequencedMockClientFactory(std::shared_ptr<TransportClient> client)
      : TransportClientFactory(std::make_shared<CelebornConf>()),
        clients_{std::move(client)} {}

  void addClient(std::shared_ptr<TransportClient> client) {
    clients_.push_back(std::move(client));
  }

  std::shared_ptr<TransportClient> createClient(
      const std::string& host,
      uint16_t port) override {
    hosts_.push_back(host);
    auto client = clients_.front();
    if (clients_.size() > 1) {
      clients_.pop_front();
    }
    return client;
  }

  const std::vector<std::string>& hosts() const {
    return hosts_;
  }

 private:
  std::deque<std::shared_ptr<TransportClient>> clients_;
  std::vector<std::string> hosts_;
};

} // namespace celeborn::client::test
