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

#include <folly/File.h>
#include <folly/Synchronized.h>
#include <folly/concurrency/UnboundedQueue.h>
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>
#include <sys/socket.h>
#include <unistd.h>
#include <algorithm>
#include <cerrno>
#include <climits>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <mutex>
#include <optional>
#include <string_view>
#include <system_error>

#include "celeborn/client/ShuffleClient.h"
#include "celeborn/client/compress/Compressor.h"
#include "celeborn/client/compress/Decompressor.h"
#include "celeborn/client/compress/Lz4Trait.h"
#include "celeborn/client/compress/ZstdTrait.h"
#include "celeborn/client/reader/CelebornInputStream.h"
#include "celeborn/client/reader/LocalPartitionReader.h"
#include "celeborn/conf/CelebornConf.h"
#include "celeborn/network/internal/TransportClientAddress.h"
#include "celeborn/utils/ProcessBase.h"

namespace celeborn::network {

class TransportClientFactoryTestPeer {
 public:
  // Let a test publish the replacement client while holding the same endpoint
  // lock as a foreground reconnect, without racing a real socket handshake.
  static auto installPool(
      TransportClientFactory& factory,
      const std::string& host,
      uint16_t port,
      std::shared_ptr<TransportClient> initial = nullptr) {
    auto pool = std::make_shared<TransportClientFactory::ClientPool>();
    pool->clients.resize(factory.numConnectionsPerPeer_);
    pool->clients.at(0) = std::move(initial);
    const auto address = detail::resolveAddress(host, port);
    EXPECT_TRUE(factory.clientPools_.lock()->emplace(address, pool).second);
    return pool;
  }
};

} // namespace celeborn::network

using namespace celeborn;
using namespace celeborn::client;
using namespace celeborn::network;
using namespace celeborn::protocol;
using namespace celeborn::conf;
using namespace celeborn::memory;

namespace {
using MS = std::chrono::milliseconds;
using CleanupDeadline = std::chrono::steady_clock::time_point;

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

// A TransportClient that always throws a configurable exception
// from sendRpcRequestSync, allowing us to exercise retry logic.
class FailingTransportClient : public TransportClient {
 public:
  explicit FailingTransportClient(std::exception_ptr exceptionToThrow)
      : TransportClient(nullptr, nullptr, MS(100)),
        exceptionToThrow_(std::move(exceptionToThrow)) {}

  RpcResponse sendRpcRequestSync(const RpcRequest& request, Timeout timeout)
      override {
    std::rethrow_exception(exceptionToThrow_);
  }

  void sendRpcRequestWithoutResponse(const RpcRequest& request) override {}

  void fetchChunkAsync(
      const StreamChunkSlice& streamChunkSlice,
      const RpcRequest& request,
      FetchChunkSuccessCallback onSuccess,
      FetchChunkFailureCallback onFailure) override {}

 private:
  std::exception_ptr exceptionToThrow_;
};

class TrackingTransportClientFactory : public TransportClientFactory {
 public:
  explicit TrackingTransportClientFactory(
      std::shared_ptr<FailingTransportClient> client)
      : TransportClientFactory(std::make_shared<CelebornConf>()),
        client_(std::move(client)) {}

  std::shared_ptr<TransportClient> createClient(
      const std::string& host,
      uint16_t port) override {
    hosts_.push_back(host);
    return client_;
  }

  const std::vector<std::string>& hosts() const {
    return hosts_;
  }

 private:
  std::shared_ptr<FailingTransportClient> client_;
  std::vector<std::string> hosts_;
};

std::shared_ptr<PartitionLocation> makeLocationWithPeer() {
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

std::shared_ptr<PartitionLocation> makeLocationWithoutPeer() {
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

std::shared_ptr<PartitionLocation> makeLocalLocation() {
  auto location = makeLocationWithoutPeer();
  location->host = utils::getCelebornLocalHostName();
  return location;
}

std::shared_ptr<CelebornConf> makeTestConf(bool replicateEnabled = true) {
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
RpcResponse makeStreamHandlerResponse(int numChunks = 1) {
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
std::unique_ptr<ReadOnlyByteBuffer> makeChunkBuffer(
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

std::unique_ptr<ReadOnlyByteBuffer> makeMultiBatchChunkBuffer(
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
  explicit SequencedMockClientFactory(
      std::shared_ptr<SequencedMockTransportClient> client)
      : TransportClientFactory(std::make_shared<CelebornConf>()),
        clients_{std::move(client)} {}

  void addClient(std::shared_ptr<SequencedMockTransportClient> client) {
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
  std::deque<std::shared_ptr<SequencedMockTransportClient>> clients_;
  std::vector<std::string> hosts_;
};
} // namespace

// Verifies that createReaderWithRetry exhausts all retries and throws.
TEST(CelebornInputStreamRetryTest, allRetriesExhaustedThrows) {
  auto client = std::make_shared<FailingTransportClient>(
      std::make_exception_ptr(std::system_error(
          std::make_error_code(std::errc::connection_refused))));
  auto factory = std::make_shared<TrackingTransportClientFactory>(client);
  auto conf = makeTestConf();
  auto excludedWorkers =
      std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
  StubShuffleClient shuffleClient(conf, excludedWorkers);

  auto location = makeLocationWithPeer();
  std::vector<std::shared_ptr<const PartitionLocation>> locations;
  locations.push_back(std::move(location));
  std::vector<int> attempts = {0};

  EXPECT_THROW(
      CelebornInputStream(
          "test-shuffle-key",
          conf,
          factory,
          std::move(locations),
          attempts,
          0,
          0,
          100,
          false,
          excludedWorkers,
          &shuffleClient),
      std::exception);
}

// Verifies that on failure, the retry logic switches from primary to replica.
TEST(CelebornInputStreamRetryTest, switchesToPeerOnFailure) {
  auto client = std::make_shared<FailingTransportClient>(
      std::make_exception_ptr(std::system_error(
          std::make_error_code(std::errc::connection_refused))));
  auto factory = std::make_shared<TrackingTransportClientFactory>(client);
  auto conf = makeTestConf();
  auto excludedWorkers =
      std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
  StubShuffleClient shuffleClient(conf, excludedWorkers);

  auto location = makeLocationWithPeer();
  std::vector<std::shared_ptr<const PartitionLocation>> locations;
  locations.push_back(std::move(location));
  std::vector<int> attempts = {0};

  try {
    CelebornInputStream(
        "test-shuffle-key",
        conf,
        factory,
        std::move(locations),
        attempts,
        0,
        0,
        100,
        false,
        excludedWorkers,
        &shuffleClient);
  } catch (...) {
    // Expected to throw after exhausting retries
  }

  auto& hosts = factory->hosts();
  // First attempt on primary, then switches to replica
  ASSERT_GE(hosts.size(), 2u);
  EXPECT_EQ(hosts[0], "primary-host");
  EXPECT_EQ(hosts[1], "replica-host");
}

// Verifies that critical failures cause workers to be added to the
// exclusion list.
TEST(CelebornInputStreamRetryTest, excludesCriticalFailures) {
  auto client = std::make_shared<FailingTransportClient>(
      std::make_exception_ptr(std::system_error(
          std::make_error_code(std::errc::connection_refused))));
  auto factory = std::make_shared<TrackingTransportClientFactory>(client);
  auto conf = makeTestConf(true);
  auto excludedWorkers =
      std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
  StubShuffleClient shuffleClient(conf, excludedWorkers);

  auto location = makeLocationWithPeer();
  std::vector<std::shared_ptr<const PartitionLocation>> locations;
  locations.push_back(std::move(location));
  std::vector<int> attempts = {0};

  try {
    CelebornInputStream(
        "test-shuffle-key",
        conf,
        factory,
        std::move(locations),
        attempts,
        0,
        0,
        100,
        false,
        excludedWorkers,
        &shuffleClient);
  } catch (...) {
  }

  // Both primary and replica should have been excluded (critical failure)
  EXPECT_TRUE(excludedWorkers->get("primary-host:1002").has_value());
  EXPECT_TRUE(excludedWorkers->get("replica-host:2002").has_value());
}

// Verifies that non-critical failures do NOT cause worker exclusion,
// matching the isCriticalCauseForFetch filtering behavior.
TEST(CelebornInputStreamRetryTest, doesNotExcludeNonCriticalFailures) {
  auto client = std::make_shared<FailingTransportClient>(
      std::make_exception_ptr(std::runtime_error("LZ4 decompression failed")));
  auto factory = std::make_shared<TrackingTransportClientFactory>(client);
  auto conf = makeTestConf(true);
  auto excludedWorkers =
      std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
  StubShuffleClient shuffleClient(conf, excludedWorkers);

  auto location = makeLocationWithPeer();
  std::vector<std::shared_ptr<const PartitionLocation>> locations;
  locations.push_back(std::move(location));
  std::vector<int> attempts = {0};

  try {
    CelebornInputStream(
        "test-shuffle-key",
        conf,
        factory,
        std::move(locations),
        attempts,
        0,
        0,
        100,
        false,
        excludedWorkers,
        &shuffleClient);
  } catch (...) {
  }

  // Non-critical failure should NOT exclude workers
  EXPECT_FALSE(excludedWorkers->get("primary-host:1002").has_value());
  EXPECT_FALSE(excludedWorkers->get("replica-host:2002").has_value());
}

// Verifies that without a peer, all retries target the same location.
TEST(CelebornInputStreamRetryTest, noPeerRetriesSameLocation) {
  auto client = std::make_shared<FailingTransportClient>(
      std::make_exception_ptr(std::system_error(
          std::make_error_code(std::errc::connection_refused))));
  auto factory = std::make_shared<TrackingTransportClientFactory>(client);
  // Replication disabled: maxRetry = 2
  auto conf = makeTestConf(false);
  auto excludedWorkers =
      std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
  StubShuffleClient shuffleClient(conf, excludedWorkers);

  auto location = makeLocationWithoutPeer();
  std::vector<std::shared_ptr<const PartitionLocation>> locations;
  locations.push_back(std::move(location));
  std::vector<int> attempts = {0};

  try {
    CelebornInputStream(
        "test-shuffle-key",
        conf,
        factory,
        std::move(locations),
        attempts,
        0,
        0,
        100,
        false,
        excludedWorkers,
        &shuffleClient);
  } catch (...) {
  }

  // All retries should target the same host
  for (const auto& host : factory->hosts()) {
    EXPECT_EQ(host, "solo-host");
  }
  // maxRetry = 2
  EXPECT_EQ(factory->hosts().size(), 2u);
}

// Verifies that with replication enabled, maxRetry is doubled.
TEST(CelebornInputStreamRetryTest, replicationDoublesMaxRetries) {
  auto client = std::make_shared<FailingTransportClient>(
      std::make_exception_ptr(std::system_error(
          std::make_error_code(std::errc::connection_refused))));
  auto factory = std::make_shared<TrackingTransportClientFactory>(client);
  // Replication enabled: maxRetry = 2 * 2 = 4
  auto conf = makeTestConf(true);
  conf->registerProperty(
      CelebornConf::kClientFetchExcludeWorkerOnFailureEnabled, "false");
  auto excludedWorkers =
      std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
  StubShuffleClient shuffleClient(conf, excludedWorkers);

  auto location = makeLocationWithPeer();
  std::vector<std::shared_ptr<const PartitionLocation>> locations;
  locations.push_back(std::move(location));
  std::vector<int> attempts = {0};

  try {
    CelebornInputStream(
        "test-shuffle-key",
        conf,
        factory,
        std::move(locations),
        attempts,
        0,
        0,
        100,
        false,
        excludedWorkers,
        &shuffleClient);
  } catch (...) {
  }

  // With maxRetriesForEachReplica=2 and replication enabled,
  // fetchChunkMaxRetry = 2 * 2 = 4 total attempts
  EXPECT_EQ(factory->hosts().size(), 4u);
}

// getNextChunk() retry tests
// These tests exercise the retry loop inside getNextChunk(), which is
// triggered when a successfully-created reader's next() call fails during
// chunk fetching.

// Verifies that when a chunk fetch fails on the primary, getNextChunk()
// switches to the peer replica and successfully reads data on retry.
TEST(CelebornInputStreamRetryTest, fetchChunkRetrySucceedsWithPeerSwitch) {
  auto mockClient = std::make_shared<SequencedMockTransportClient>();
  mockClient->addFetchFailure("chunk fetch failed");
  const std::string payload = "hello";
  mockClient->addFetchSuccess(makeChunkBuffer(0, 0, 0, payload));

  auto factory = std::make_shared<SequencedMockClientFactory>(mockClient);
  auto conf = makeTestConf(true);
  auto excludedWorkers =
      std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
  StubShuffleClient shuffleClient(conf, excludedWorkers);

  auto location = makeLocationWithPeer();
  std::vector<std::shared_ptr<const PartitionLocation>> locations;
  locations.push_back(std::move(location));
  std::vector<int> attempts = {0};

  CelebornInputStream stream(
      "test-shuffle-key",
      conf,
      factory,
      std::move(locations),
      attempts,
      0,
      0,
      100,
      false,
      excludedWorkers,
      &shuffleClient);

  std::vector<uint8_t> buffer(payload.size());
  int bytesRead = stream.read(buffer.data(), 0, payload.size());
  EXPECT_EQ(bytesRead, payload.size());
  EXPECT_EQ(std::string(buffer.begin(), buffer.end()), payload);

  auto& hosts = factory->hosts();
  ASSERT_GE(hosts.size(), 2u);
  EXPECT_EQ(hosts[0], "primary-host");
  EXPECT_EQ(hosts[1], "replica-host");
}

// Verifies that getNextChunk() throws after exhausting all chunk-fetch retries.
TEST(CelebornInputStreamRetryTest, fetchChunkRetryExhaustsAllRetries) {
  auto mockClient = std::make_shared<SequencedMockTransportClient>();
  for (int i = 0; i < 4; i++) {
    mockClient->addFetchFailure("chunk fetch failed");
  }

  auto factory = std::make_shared<SequencedMockClientFactory>(mockClient);
  auto conf = makeTestConf(true);
  auto excludedWorkers =
      std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
  StubShuffleClient shuffleClient(conf, excludedWorkers);

  auto location = makeLocationWithPeer();
  std::vector<std::shared_ptr<const PartitionLocation>> locations;
  locations.push_back(std::move(location));
  std::vector<int> attempts = {0};

  EXPECT_THROW(
      CelebornInputStream(
          "test-shuffle-key",
          conf,
          factory,
          std::move(locations),
          attempts,
          0,
          0,
          100,
          false,
          excludedWorkers,
          &shuffleClient),
      std::exception);

  auto& hosts = factory->hosts();
  EXPECT_EQ(hosts.size(), 4u);
  EXPECT_EQ(hosts[0], "primary-host");
  for (size_t i = 1; i < hosts.size(); i++) {
    EXPECT_EQ(hosts[i], "replica-host");
  }
}

// Read-side dedup: with the skewed-partition read optimization enabled
// (startMapIndex > endMapIndex), a batch recorded in pushFailedBatches is
// skipped exactly once and the stream stays aligned on the following batch.
TEST(CelebornInputStreamRetryTest, skipsPushFailedBatchAndStaysAligned) {
  auto mockClient = std::make_shared<SequencedMockTransportClient>();
  mockClient->addFetchSuccess(makeMultiBatchChunkBuffer({
      {0, 0, /*batchId=*/0, "aaaa"},
      {0, 0, /*batchId=*/1, "bbbb"}, // recorded as push-failed -> skipped
      {0, 0, /*batchId=*/2, "cccc"},
  }));

  auto factory = std::make_shared<SequencedMockClientFactory>(mockClient);
  auto conf = makeTestConf(false);
  conf->registerProperty(
      CelebornConf::kClientAdaptiveOptimizeSkewedPartitionReadEnabled, "true");
  auto excludedWorkers =
      std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
  StubShuffleClient shuffleClient(conf, excludedWorkers);

  auto location = makeLocationWithoutPeer();
  const auto partitionUniqueId = location->uniqueId();
  std::vector<std::shared_ptr<const PartitionLocation>> locations;
  locations.push_back(std::move(location));
  std::vector<int> attempts = {0};

  auto pushFailedBatches = std::make_shared<PartitionPushFailedBatches>();
  (*pushFailedBatches)[partitionUniqueId][utils::makeAttemptKey(0, 0)].insert(
      1);

  CelebornInputStream stream(
      "test-shuffle-key",
      conf,
      factory,
      std::move(locations),
      attempts,
      0,
      /*startMapIndex=*/2,
      /*endMapIndex=*/1,
      false,
      excludedWorkers,
      &shuffleClient,
      pushFailedBatches);

  std::vector<uint8_t> buffer(8);
  EXPECT_EQ(stream.read(buffer.data(), 0, 8), 8);
  EXPECT_EQ(std::string(buffer.begin(), buffer.end()), "aaaacccc");
}

// A batch from a losing (stale) map attempt is dropped, and its body is still
// consumed so the following batch header parses correctly.
TEST(CelebornInputStreamRetryTest, skipsStaleAttemptBatchAndStaysAligned) {
  auto mockClient = std::make_shared<SequencedMockTransportClient>();
  mockClient->addFetchSuccess(makeMultiBatchChunkBuffer({
      {0, /*attemptId=*/0, /*batchId=*/0, "stale!"},
      {0, /*attemptId=*/1, /*batchId=*/1, "fresh!"},
  }));

  auto factory = std::make_shared<SequencedMockClientFactory>(mockClient);
  auto conf = makeTestConf(false);
  auto excludedWorkers =
      std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
  StubShuffleClient shuffleClient(conf, excludedWorkers);

  auto location = makeLocationWithoutPeer();
  std::vector<std::shared_ptr<const PartitionLocation>> locations;
  locations.push_back(std::move(location));
  // Attempt 1 won, so the attempt-0 batch is stale.
  std::vector<int> attempts = {1};

  CelebornInputStream stream(
      "test-shuffle-key",
      conf,
      factory,
      std::move(locations),
      attempts,
      0,
      0,
      100,
      false,
      excludedWorkers,
      &shuffleClient);

  std::vector<uint8_t> buffer(6);
  EXPECT_EQ(stream.read(buffer.data(), 0, 6), 6);
  EXPECT_EQ(std::string(buffer.begin(), buffer.end()), "fresh!");
}

// A batchId that arrives twice (e.g. a retried push where the first attempt
// actually landed) is returned once, and the stream stays aligned on the
// batches after the duplicate.
TEST(CelebornInputStreamRetryTest, skipsDuplicateBatchAndStaysAligned) {
  auto mockClient = std::make_shared<SequencedMockTransportClient>();
  mockClient->addFetchSuccess(makeMultiBatchChunkBuffer({
      {0, 0, /*batchId=*/0, "aaaa"},
      {0, 0, /*batchId=*/0, "aaaa"}, // duplicate -> skipped
      {0, 0, /*batchId=*/1, "zzzz"},
  }));

  auto factory = std::make_shared<SequencedMockClientFactory>(mockClient);
  auto conf = makeTestConf(false);
  auto excludedWorkers =
      std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
  StubShuffleClient shuffleClient(conf, excludedWorkers);

  auto location = makeLocationWithoutPeer();
  std::vector<std::shared_ptr<const PartitionLocation>> locations;
  locations.push_back(std::move(location));
  std::vector<int> attempts = {0};

  CelebornInputStream stream(
      "test-shuffle-key",
      conf,
      factory,
      std::move(locations),
      attempts,
      0,
      0,
      100,
      false,
      excludedWorkers,
      &shuffleClient);

  std::vector<uint8_t> buffer(8);
  EXPECT_EQ(stream.read(buffer.data(), 0, 8), 8);
  EXPECT_EQ(std::string(buffer.begin(), buffer.end()), "aaaazzzz");
}

TEST(CelebornInputStreamRetryTest, skipsDuplicateBatchWithInterleavedMapIds) {
  auto mockClient = std::make_shared<SequencedMockTransportClient>();
  mockClient->addFetchSuccess(makeMultiBatchChunkBuffer({
      {1, 0, /*batchId=*/0, "bbbb"},
      {0, 0, /*batchId=*/0, "aaaa"},
      {1, 0, /*batchId=*/0, "bbbb"}, // duplicate from map 1
      {1, 0, /*batchId=*/1, "cccc"},
  }));

  auto factory = std::make_shared<SequencedMockClientFactory>(mockClient);
  auto conf = makeTestConf(false);
  auto excludedWorkers =
      std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
  StubShuffleClient shuffleClient(conf, excludedWorkers);

  std::vector<std::shared_ptr<const PartitionLocation>> locations{
      makeLocationWithoutPeer()};
  const std::vector<int> attempts{0, 0};

  CelebornInputStream stream(
      "test-shuffle-key",
      conf,
      factory,
      std::move(locations),
      attempts,
      0,
      /*startMapIndex=*/0,
      /*endMapIndex=*/INT_MAX,
      false,
      excludedWorkers,
      &shuffleClient);

  std::vector<uint8_t> buffer(16);
  const auto bytesRead = stream.read(buffer.data(), 0, buffer.size());
  ASSERT_GE(bytesRead, 0);
  EXPECT_EQ(
      std::string(buffer.begin(), buffer.begin() + bytesRead), "bbbbaaaacccc");
}

TEST(CelebornInputStreamRetryTest, readsLocalFileUsingWorkerChunkOffsets) {
  TemporaryShuffleFile localFile;
  const std::string prefix = "outside requested range";
  const auto firstChunk = makeChunkBuffer(1, 0, 0, "first")->readToString();
  const auto secondChunk = makeChunkBuffer(2, 0, 0, "second")->readToString();
  std::ofstream output(localFile.path(), std::ios::binary);
  output << prefix << firstChunk << secondChunk;
  output.close();
  ASSERT_TRUE(output);

  PbStreamHandler handler;
  handler.set_streamid(100);
  handler.set_numchunks(2);
  handler.set_fullpath(localFile.path());
  handler.add_chunkoffsets(prefix.size());
  handler.add_chunkoffsets(prefix.size() + firstChunk.size());
  handler.add_chunkoffsets(
      prefix.size() + firstChunk.size() + secondChunk.size());

  auto mockClient = std::make_shared<SequencedMockTransportClient>();
  mockClient->setStreamHandler(handler);
  mockClient->addFetchSuccess(makeChunkBuffer(1, 0, 0, "wrong"));
  mockClient->addFetchSuccess(makeChunkBuffer(2, 0, 0, "remote"));
  auto factory = std::make_shared<SequencedMockClientFactory>(mockClient);
  auto conf = makeTestConf(false);
  conf->registerProperty(
      CelebornConf::kClientReadLocalShuffleFileEnabled, "true");
  auto excludedWorkers =
      std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
  StubShuffleClient shuffleClient(conf, excludedWorkers);

  auto location = makeLocalLocation();
  CelebornInputStream stream(
      "test-shuffle-key",
      conf,
      factory,
      {location},
      {0, 0, 0},
      0,
      1,
      3,
      false,
      excludedWorkers,
      &shuffleClient);

  std::vector<uint8_t> buffer(11);
  EXPECT_EQ(stream.read(buffer.data(), 0, buffer.size()), 11);
  EXPECT_EQ(std::string(buffer.begin(), buffer.end()), "firstsecond");
  EXPECT_EQ(stream.read(buffer.data(), 0, buffer.size()), -1);

  ASSERT_EQ(mockClient->openStreamRequests().size(), 1);
  const auto& open = mockClient->openStreamRequests().front();
  EXPECT_TRUE(open.readlocalshuffle());
  EXPECT_EQ(open.startindex(), 1);
  EXPECT_EQ(open.endindex(), 3);
  EXPECT_EQ(mockClient->fetchCalls(), 0);
  EXPECT_EQ(mockClient->closedStreamIds(), std::vector<int64_t>{100});
}

TEST(CelebornInputStreamRetryTest, usesRemoteFetchWhenLocalReadDoesNotApply) {
  for (bool enableLocalRead : {false, true}) {
    SCOPED_TRACE(enableLocalRead);
    auto mockClient = std::make_shared<SequencedMockTransportClient>();
    mockClient->addFetchSuccess(makeChunkBuffer(0, 0, 0, "remote"));
    auto factory = std::make_shared<SequencedMockClientFactory>(mockClient);
    auto conf = makeTestConf(false);
    auto location = makeLocalLocation();
    if (enableLocalRead) {
      location->host += ".remote";
    }
    conf->registerProperty(
        CelebornConf::kClientReadLocalShuffleFileEnabled,
        enableLocalRead ? "true" : "false");
    auto excludedWorkers =
        std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
    StubShuffleClient shuffleClient(conf, excludedWorkers);
    CelebornInputStream stream(
        "test-shuffle-key",
        conf,
        factory,
        {location},
        {0},
        0,
        0,
        100,
        false,
        excludedWorkers,
        &shuffleClient);

    std::vector<uint8_t> buffer(6);
    EXPECT_EQ(stream.read(buffer.data(), 0, buffer.size()), 6);
    EXPECT_EQ(std::string(buffer.begin(), buffer.end()), "remote");
    ASSERT_EQ(mockClient->openStreamRequests().size(), 1);
    EXPECT_FALSE(mockClient->openStreamRequests().front().readlocalshuffle());
    EXPECT_EQ(mockClient->fetchCalls(), 1);
  }
}

TEST(
    CelebornInputStreamRetryTest,
    reportsCumulativeReadStatsOnLocalStreamRelease) {
  gflags::FlagSaver restoreFlags;
  FLAGS_v = 1;
  class ReadStatsSink : public google::LogSink {
   public:
    ReadStatsSink() {
      google::AddLogSink(this);
    }
    ~ReadStatsSink() override {
      google::RemoveLogSink(this);
    }

    void send(
        google::LogSeverity severity,
        const char*,
        const char*,
        int,
        const std::tm*,
        const char* message,
        size_t length) override {
      unsigned long long local, total;
      char unit;
      if (severity == google::GLOG_INFO &&
          std::sscanf(
              std::string(message, length).c_str(),
              "Shuffle readers opened in this process: local=%llu, total=%llu, "
              "local share=%lf%c",
              &local,
              &total,
              &lastLocalShare,
              &unit) == 4 &&
          unit == '%') {
        counts.emplace_back(local, total);
      }
    }

    std::vector<std::pair<unsigned long long, unsigned long long>> counts;
    double lastLocalShare{0};
  } sink;

  auto conf = makeTestConf(false);
  conf->registerProperty(
      CelebornConf::kClientReadLocalShuffleFileEnabled, "true");
  auto excludedWorkers =
      std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
  auto open = [&](const std::shared_ptr<SequencedMockTransportClient>& client,
                  StubShuffleClient& shuffleClient,
                  bool local = true) {
    auto location = makeLocalLocation();
    if (!local) {
      location->host += ".remote";
    }
    return CelebornInputStream(
        "test-shuffle-key",
        conf,
        std::make_shared<SequencedMockClientFactory>(client),
        {location},
        {0},
        0,
        0,
        100,
        false,
        excludedWorkers,
        &shuffleClient);
  };
  PbStreamHandler emptyHandler;
  emptyHandler.set_numchunks(0);
  auto localClient = std::make_shared<SequencedMockTransportClient>();
  localClient->setStreamHandler(emptyHandler);
  {
    StubShuffleClient firstClient(conf, excludedWorkers);
    auto stream = open(localClient, firstClient);
    auto moved = std::move(stream);
    EXPECT_TRUE(sink.counts.empty());
  }
  ASSERT_EQ(sink.counts.size(), 1);
  const auto baseline = sink.counts.front();

  StubShuffleClient secondClient(conf, excludedWorkers);
  auto remoteClient = std::make_shared<SequencedMockTransportClient>();
  remoteClient->setStreamHandler(emptyHandler);
  { auto stream = open(remoteClient, secondClient, /*local=*/false); }
  EXPECT_EQ(sink.counts.size(), 1);

  // Read one local batch, then force a network fallback with an incomplete
  // header.
  TemporaryShuffleFile file;
  const auto first = makeChunkBuffer(0, 0, 0, "a")->readToString();
  std::ofstream output(file.path(), std::ios::binary);
  output << first << 'x';
  output.close();
  ASSERT_TRUE(output);
  PbStreamHandler handler;
  handler.set_streamid(200);
  handler.set_fullpath(file.path());
  handler.set_numchunks(2);
  handler.add_chunkoffsets(0);
  handler.add_chunkoffsets(first.size());
  handler.add_chunkoffsets(first.size() + 1);
  auto fallbackClient = std::make_shared<LocalFallbackTransportClient>(handler);
  fallbackClient->addFetchSuccess(makeChunkBuffer(0, 0, 1, "b"));
  {
    auto stream = open(fallbackClient, secondClient);
    uint8_t bytes[2];
    ASSERT_EQ(stream.read(bytes, 0, 2), 2);
    EXPECT_EQ(stream.read(bytes, 0, 1), -1);
    EXPECT_EQ(sink.counts.size(), 1);
  }
  ASSERT_EQ(sink.counts.size(), 2);
  EXPECT_EQ(sink.counts.back().first, baseline.first + 1);
  EXPECT_EQ(sink.counts.back().second, baseline.second + 3);
  EXPECT_NEAR(
      sink.lastLocalShare,
      100.0 * (baseline.first + 1) / (baseline.second + 3),
      0.005);

  {
    auto source = open(localClient, secondClient);
    auto destination = open(localClient, secondClient);
    destination = std::move(source);
    EXPECT_EQ(sink.counts.size(), 3);
  }
  EXPECT_EQ(sink.counts.size(), 4);
}

TEST(CelebornInputStreamRetryTest, rejectsLoopbackAliasForLocalRead) {
  auto local = makeLocalLocation();
  auto remote = makeLocationWithoutPeer();
  // Simulate a remote worker reached through a local port forward. The
  // advertised alias resolves to loopback but differs from the local host.
  remote->host = local->host == "localhost" ? "127.0.0.1" : "localhost";
  remote->id = 1;
  ASSERT_TRUE(network::detail::resolveAddress(remote->host, remote->fetchPort)
                  .getIPAddress()
                  .isLoopback());

  // The local partition has no data. The remote partition must fetch a chunk.
  auto localClient = std::make_shared<SequencedMockTransportClient>();
  auto remoteClient = std::make_shared<SequencedMockTransportClient>();
  PbStreamHandler emptyHandler;
  emptyHandler.set_numchunks(0);
  localClient->setStreamHandler(emptyHandler);
  remoteClient->addFetchSuccess(makeChunkBuffer(0, 0, 0, "remote"));
  auto factory = std::make_shared<SequencedMockClientFactory>(localClient);
  factory->addClient(remoteClient);
  auto conf = makeTestConf(false);
  conf->registerProperty(
      CelebornConf::kClientReadLocalShuffleFileEnabled, "true");
  auto excludedWorkers =
      std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
  StubShuffleClient shuffleClient(conf, excludedWorkers);
  CelebornInputStream stream(
      "test-shuffle-key",
      conf,
      factory,
      {local, remote},
      {0},
      0,
      0,
      100,
      false,
      excludedWorkers,
      &shuffleClient);

  std::vector<uint8_t> buffer(6);
  ASSERT_EQ(stream.read(buffer.data(), 0, buffer.size()), 6);
  EXPECT_EQ(std::string(buffer.begin(), buffer.end()), "remote");
  EXPECT_EQ(remoteClient->fetchCalls(), 1);
  EXPECT_EQ(
      factory->hosts(), (std::vector<std::string>{local->host, remote->host}));
  ASSERT_EQ(localClient->openStreamRequests().size(), 1);
  EXPECT_EQ(localClient->openStreamRequests()[0].filename(), local->filename());
  EXPECT_TRUE(localClient->openStreamRequests()[0].readlocalshuffle());
  ASSERT_EQ(remoteClient->openStreamRequests().size(), 1);
  EXPECT_EQ(
      remoteClient->openStreamRequests()[0].filename(), remote->filename());
  EXPECT_FALSE(remoteClient->openStreamRequests()[0].readlocalshuffle());
}

TEST(CelebornInputStreamRetryTest, fallsBackToNetworkOnSameWorker) {
  enum class Failure { MissingFile, InvalidOffsets, SecondChunk };
  for (auto failure :
       {Failure::MissingFile, Failure::InvalidOffsets, Failure::SecondChunk}) {
    SCOPED_TRACE(testing::PrintToString(failure));
    const bool secondChunkFailure = failure == Failure::SecondChunk;
    TemporaryShuffleFile localFile;
    PbStreamHandler handler;
    handler.set_streamid(200);
    handler.add_chunkoffsets(0);
    if (!secondChunkFailure) {
      // With a readable empty file, end offset 1 fails validation after open.
      handler.set_fullpath(
          failure == Failure::MissingFile ? localFile.path() + "/missing"
                                          : localFile.path());
      handler.set_numchunks(1);
      handler.add_chunkoffsets(1);
    } else {
      const auto first = makeChunkBuffer(0, 0, 0, "first")->readToString();
      std::ofstream output(localFile.path(), std::ios::binary);
      output << first;
      output.close();
      ASSERT_TRUE(output);
      // Leave room for a second chunk larger than the file stream's read-ahead
      // buffer, then truncate it after the first chunk has been delivered.
      const auto endOffset = first.size() + 1024 * 1024;
      std::filesystem::resize_file(localFile.path(), endOffset);
      handler.set_fullpath(localFile.path());
      handler.set_numchunks(2);
      handler.add_chunkoffsets(first.size());
      handler.add_chunkoffsets(endOffset);
    }

    auto mockClient = std::make_shared<LocalFallbackTransportClient>(handler);
    if (!secondChunkFailure) {
      mockClient->addFetchSuccess(makeChunkBuffer(0, 0, 1, "next"));
    } else {
      mockClient->addFetchSuccess(
          makeMultiBatchChunkBuffer({{0, 0, 0, "first"}, {0, 0, 1, "next"}}));
    }
    auto factory = std::make_shared<SequencedMockClientFactory>(mockClient);
    auto location =
        secondChunkFailure ? makeLocationWithPeer() : makeLocalLocation();
    location->host = utils::getCelebornLocalHostName();
    auto conf = makeTestConf(/*replicateEnabled=*/secondChunkFailure);
    conf->registerProperty(
        CelebornConf::kClientFetchMaxRetriesForEachReplica, "1");
    conf->registerProperty(
        CelebornConf::kClientReadLocalShuffleFileEnabled, "true");
    auto excludedWorkers =
        std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
    StubShuffleClient shuffleClient(conf, excludedWorkers);
    auto openStream =
        [&](const std::shared_ptr<PartitionLocation>& partition,
            const std::shared_ptr<SequencedMockClientFactory>& clients,
            StubShuffleClient& owner) {
          return CelebornInputStream(
              "test-shuffle-key",
              conf,
              clients,
              {partition},
              {0},
              0,
              0,
              100,
              false,
              excludedWorkers,
              &owner);
        };
    auto stream = openStream(location, factory, shuffleClient);

    std::vector<uint8_t> buffer(5);
    if (secondChunkFailure) {
      ASSERT_EQ(stream.read(buffer.data(), 0, 5), 5);
      EXPECT_EQ(std::string(buffer.begin(), buffer.end()), "first");
      ASSERT_EQ(mockClient->openStreamRequests().size(), 1);
      EXPECT_EQ(mockClient->fetchCalls(), 0);
      std::filesystem::resize_file(localFile.path(), 0);
    }
    ASSERT_EQ(stream.read(buffer.data(), 0, 4), 4);
    EXPECT_EQ(std::string(buffer.begin(), buffer.begin() + 4), "next");
    EXPECT_EQ(stream.read(buffer.data(), 0, buffer.size()), -1);
    EXPECT_EQ(factory->hosts(), std::vector<std::string>{location->host});
    EXPECT_EQ(mockClient->fetchCalls(), 1);
    const auto& opens = mockClient->openStreamRequests();
    ASSERT_EQ(opens.size(), 2);
    EXPECT_TRUE(opens[0].readlocalshuffle());
    EXPECT_FALSE(opens[1].readlocalshuffle());
    EXPECT_EQ(opens[1].filename(), opens[0].filename());
    EXPECT_EQ(opens[1].startindex(), opens[0].startindex());
    EXPECT_EQ(opens[1].endindex(), opens[0].endindex());

    // The next partition has a readable file even when the first did not.
    const auto localChunk = makeChunkBuffer(0, 0, 0, "local")->readToString();
    std::ofstream output(localFile.path(), std::ios::binary);
    output << localChunk;
    output.close();
    ASSERT_TRUE(output);
    PbStreamHandler nextHandler;
    nextHandler.set_fullpath(localFile.path());
    nextHandler.set_numchunks(1);
    nextHandler.add_chunkoffsets(0);
    nextHandler.add_chunkoffsets(localChunk.size());
    auto nextLocation = std::make_shared<PartitionLocation>(*location);
    nextLocation->id++;
    auto expectNextOpen = [&](StubShuffleClient& owner, bool expectLocal) {
      auto nextClient = std::make_shared<SequencedMockTransportClient>();
      nextClient->setStreamHandler(nextHandler);
      nextClient->addFetchSuccess(makeChunkBuffer(0, 0, 0, "fetch"));
      auto nextFactory =
          std::make_shared<SequencedMockClientFactory>(nextClient);
      auto nextStream = openStream(nextLocation, nextFactory, owner);
      ASSERT_EQ(nextStream.read(buffer.data(), 0, buffer.size()), 5);
      EXPECT_EQ(
          std::string(buffer.begin(), buffer.end()),
          expectLocal ? "local" : "fetch");
      EXPECT_EQ(nextStream.read(buffer.data(), 0, buffer.size()), -1);
      ASSERT_EQ(nextClient->openStreamRequests().size(), 1);
      EXPECT_EQ(
          nextClient->openStreamRequests().front().readlocalshuffle(),
          expectLocal);
    };
    expectNextOpen(shuffleClient, failure != Failure::MissingFile);
    if (failure == Failure::MissingFile) {
      StubShuffleClient freshClient(conf, excludedWorkers);
      expectNextOpen(freshClient, true);
      nextLocation->fetchPort++;
      expectNextOpen(shuffleClient, true);
    }
  }
}

namespace {
enum class DisconnectOutcome {
  NetworkFallback,
  CloseWriteFailure,
  PeerFallback,
  LocalEof,
  LocalEofWithUnreachableWorker
};

class StreamCleanupClientFactory : public SequencedMockClientFactory {
 public:
  using SequencedMockClientFactory::SequencedMockClientFactory;

  std::shared_ptr<TransportClient> createClient(
      const std::string& host,
      uint16_t port) override {
    if (host == unreachableHost) {
      throw std::runtime_error(
          "test worker is unavailable for foreground reads");
    }
    return SequencedMockClientFactory::createClient(host, port);
  }

  folly::Future<std::shared_ptr<TransportClient>>
  getClientForStreamCleanupAsync(
      const std::string& host,
      uint16_t port,
      CleanupDeadline deadline,
      const std::optional<folly::SocketAddress>& peerAddress) override {
    EXPECT_EQ(peerAddress, expectedCleanupPeer);
    cleanupDeadlines.wlock()->push_back(deadline);
    return folly::makeFuture(reconnectForCleanup(host, port));
  }

  folly::Synchronized<std::vector<CleanupDeadline>> cleanupDeadlines;
  std::optional<folly::SocketAddress> expectedCleanupPeer;
  std::string unreachableHost;
  std::function<std::shared_ptr<TransportClient>(const std::string&, uint16_t)>
      reconnectForCleanup;
};

class DisconnectableDispatcher : public MessageDispatcher {
 public:
  bool isAvailable() override {
    return connected;
  }
  bool connected{true};
};

class DeferredCloseClient : public SequencedMockTransportClient {
 public:
  using Write = std::pair<int64_t, std::function<void(bool)>>;

  RpcResponse sendRpcRequestSync(const RpcRequest& request, Timeout timeout)
      override {
    auto response =
        SequencedMockTransportClient::sendRpcRequestSync(request, timeout);
    return openStreamRequests().back().readlocalshuffle()
        ? response
        : makeStreamHandlerResponse();
  }

  void sendRpcRequestWithoutResponse(
      const RpcRequest& request,
      std::function<void(bool)> onWriteComplete) override {
    TransportMessage message(request.body());
    EXPECT_EQ(message.type(), BUFFER_STREAM_END);
    PbBufferStreamEnd end;
    EXPECT_TRUE(end.ParseFromString(message.payload()));
    writes_.enqueue(Write(end.streamid(), std::move(onWriteComplete)));
  }

  auto nextWrite() {
    return writes_.try_dequeue_for(std::chrono::seconds(5));
  }

 private:
  folly::UMPSCQueue<Write, true> writes_;
};

class ObservedCleanupFactory
    : public TransportClientFactory,
      public std::enable_shared_from_this<ObservedCleanupFactory> {
 public:
  using TransportClientFactory::TransportClientFactory;

  ~ObservedCleanupFactory() {
    finished.set_value(unavailableAttempts_);
  }

  folly::Future<std::shared_ptr<TransportClient>>
  getClientForStreamCleanupAsync(
      const std::string& host,
      uint16_t port,
      CleanupDeadline deadline,
      const std::optional<folly::SocketAddress>& peerAddress) override {
    return TransportClientFactory::getClientForStreamCleanupAsync(
               host, port, deadline, peerAddress)
        .thenTryInline([self = shared_from_this()](auto&& result) {
          if ((result.hasException() || !result.value()) &&
              ++self->unavailableAttempts_ == 1) {
            self->firstUnavailable.set_value();
          }
          return std::move(result).value();
        });
  }

  std::promise<void> firstUnavailable;
  std::promise<int> finished;
  std::unique_ptr<wangle::ClientBootstrap<SerializePipeline>> nextBootstrap;

 protected:
  std::unique_ptr<wangle::ClientBootstrap<SerializePipeline>>
  makeStreamCleanupBootstrap() override {
    if (!nextBootstrap) {
      ADD_FAILURE() << "Unexpected cold cleanup connection";
      throw std::logic_error("Unexpected cold cleanup connection");
    }
    return std::move(nextBootstrap);
  }

 private:
  int unavailableAttempts_{0};
};

void expectLocalStreamClosedAfterDisconnect(
    DisconnectOutcome outcome,
    std::optional<std::string> replacementIp = "192.0.2.1") {
  const bool usePeer = outcome == DisconnectOutcome::PeerFallback;
  const bool closeWriteFails = outcome == DisconnectOutcome::CloseWriteFailure;
  const bool failLocalRead = usePeer || closeWriteFails ||
      outcome == DisconnectOutcome::NetworkFallback;
  const bool cleanupFails =
      outcome == DisconnectOutcome::LocalEofWithUnreachableWorker;

  auto location = usePeer ? makeLocationWithPeer() : makeLocalLocation();
  location->host = utils::getCelebornLocalHostName();
  const folly::SocketAddress originalPeer("192.0.2.1", location->fetchPort);
  auto dispatcher = std::make_unique<DisconnectableDispatcher>();
  auto* connection = dispatcher.get();
  auto localClient = std::make_shared<SequencedMockTransportClient>(
      std::move(dispatcher), originalPeer);
  TemporaryShuffleFile localFile;
  const auto first = makeChunkBuffer(0, 0, 0, "first")->readToString();
  std::ofstream output(localFile.path(), std::ios::binary);
  // Force a chunk verification error only in the network fallback case.
  const auto second =
      failLocalRead ? "x" : makeChunkBuffer(0, 0, 1, "next")->readToString();
  output << first << second;
  output.close();
  ASSERT_TRUE(output);
  PbStreamHandler handler;
  handler.set_streamid(200);
  handler.set_numchunks(2);
  handler.set_fullpath(localFile.path());
  handler.add_chunkoffsets(0);
  handler.add_chunkoffsets(first.size());
  handler.add_chunkoffsets(first.size() + second.size());
  localClient->setStreamHandler(handler);

  auto factory = std::make_shared<StreamCleanupClientFactory>(localClient);
  factory->expectedCleanupPeer = originalPeer;
  std::optional<folly::SocketAddress> replacementPeer;
  if (replacementIp) {
    replacementPeer.emplace(
        *replacementIp,
        usePeer ? location->getPeer()->fetchPort : location->fetchPort);
  }
  auto replacement = std::make_shared<SequencedMockTransportClient>(
      std::make_unique<MessageDispatcher>(), replacementPeer);
  replacement->addFetchSuccess(
      makeMultiBatchChunkBuffer({{0, 0, 0, "first"}, {0, 0, 1, "next"}}));
  const bool closeBeforeOpen = outcome == DisconnectOutcome::NetworkFallback &&
      replacementPeer == originalPeer;
  if (closeBeforeOpen) {
    replacement->expectStreamClosedBeforeOpen(handler.streamid());
  }
  std::shared_ptr<SequencedMockTransportClient> failedCloseClient;
  if (closeWriteFails) {
    class RetiresOnClose : public SequencedMockTransportClient {
     public:
      RetiresOnClose(
          std::unique_ptr<DisconnectableDispatcher> dispatcher,
          DisconnectableDispatcher* connection,
          const folly::SocketAddress& peer)
          : SequencedMockTransportClient(std::move(dispatcher), peer),
            connection_(connection) {}

      void sendRpcRequestWithoutResponse(
          const RpcRequest&,
          std::function<void(bool)> onWriteComplete) override {
        connection_->connected = false;
        onWriteComplete(false);
      }

      RpcResponse sendRpcRequestSync(const RpcRequest&, Timeout) override {
        ADD_FAILURE() << "OpenStream used a connection retired by stream close";
        throw std::runtime_error("connection retired during stream close");
      }

     private:
      DisconnectableDispatcher* connection_;
    };
    auto closeDispatcher = std::make_unique<DisconnectableDispatcher>();
    auto* closeConnection = closeDispatcher.get();
    failedCloseClient = std::make_shared<RetiresOnClose>(
        std::move(closeDispatcher), closeConnection, originalPeer);
    factory->addClient(failedCloseClient);
  }
  factory->addClient(replacement);

  auto cleanupClient = std::make_shared<SequencedMockTransportClient>();
  std::promise<void> readFinished;
  auto readFinishedSignal = readFinished.get_future().share();
  auto cleanupAttempt = std::make_shared<std::promise<void>>();
  auto cleanupAttemptSignal = cleanupAttempt->get_future();
  factory->reconnectForCleanup = [location,
                                  cleanupClient,
                                  readFinishedSignal,
                                  cleanupAttempt,
                                  cleanupFails](
                                     const std::string& host, uint16_t port) {
    EXPECT_EQ(host, location->host);
    EXPECT_EQ(port, location->fetchPort);
    // Foreground reads must finish even while the cleanup connection stalls.
    EXPECT_EQ(
        readFinishedSignal.wait_for(std::chrono::seconds(5)),
        std::future_status::ready);
    cleanupAttempt->set_value();
    if (cleanupFails) {
      throw std::runtime_error("test cleanup worker is unavailable");
    }
    return cleanupClient;
  };

  auto conf = makeTestConf(/*replicateEnabled=*/usePeer);
  conf->registerProperty(
      CelebornConf::kClientReadLocalShuffleFileEnabled, "true");
  auto excludedWorkers =
      std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
  StubShuffleClient shuffleClient(conf, excludedWorkers);
  CelebornInputStream stream(
      "test-shuffle-key",
      conf,
      factory,
      {location},
      {0},
      0,
      0,
      100,
      false,
      excludedWorkers,
      &shuffleClient);

  std::vector<uint8_t> buffer(5);
  ASSERT_EQ(stream.read(buffer.data(), 0, 5), 5);
  EXPECT_EQ(std::string(buffer.begin(), buffer.end()), "first");
  connection->connected = false;
  if (usePeer) {
    factory->unreachableHost = location->host;
  }
  EXPECT_EQ(stream.read(buffer.data(), 0, 4), 4);
  EXPECT_EQ(std::string(buffer.begin(), buffer.begin() + 4), "next");
  EXPECT_EQ(stream.read(buffer.data(), 0, buffer.size()), -1);
  readFinished.set_value();

  ASSERT_EQ(localClient->openStreamRequests().size(), 1);
  EXPECT_TRUE(localClient->openStreamRequests().front().readlocalshuffle());
  EXPECT_EQ(localClient->fetchCalls(), 0);
  EXPECT_TRUE(localClient->closedStreamIds().empty());

  if (failLocalRead) {
    ASSERT_EQ(replacement->openStreamRequests().size(), 1);
    EXPECT_FALSE(replacement->openStreamRequests().front().readlocalshuffle());
    EXPECT_EQ(replacement->fetchCalls(), 1);
    std::vector<std::string> expectedHosts{location->host};
    if (closeWriteFails) {
      expectedHosts.push_back(location->host);
      EXPECT_TRUE(failedCloseClient->openStreamRequests().empty());
    }
    expectedHosts.push_back(
        usePeer ? location->getPeer()->host : location->host);
    EXPECT_EQ(factory->hosts(), expectedHosts);
  } else {
    EXPECT_TRUE(replacement->openStreamRequests().empty());
    EXPECT_EQ(replacement->fetchCalls(), 0);
    EXPECT_EQ(factory->hosts(), std::vector<std::string>{location->host});
  }

  if (closeBeforeOpen) {
    ASSERT_TRUE(replacement->waitForStreamClose(handler.streamid()));
    EXPECT_EQ(
        cleanupAttemptSignal.wait_for(std::chrono::seconds(0)),
        std::future_status::timeout);
  } else {
    ASSERT_EQ(
        cleanupAttemptSignal.wait_for(std::chrono::seconds(5)),
        std::future_status::ready);
    if (!cleanupFails) {
      EXPECT_TRUE(cleanupClient->waitForStreamClose(handler.streamid()));
    }
    const auto networkCloses = replacement->closedStreamIds();
    EXPECT_EQ(
        std::count(
            networkCloses.begin(), networkCloses.end(), handler.streamid()),
        0);
  }
}
} // namespace

TEST(CelebornInputStreamRetryTest, reconnectsForNetworkFallback) {
  expectLocalStreamClosedAfterDisconnect(DisconnectOutcome::NetworkFallback);
}

TEST(
    CelebornInputStreamRetryTest,
    closesOriginalStreamWhenWorkerAddressChanges) {
  expectLocalStreamClosedAfterDisconnect(
      DisconnectOutcome::NetworkFallback, "192.0.2.2");
}

TEST(
    CelebornInputStreamRetryTest,
    closesOriginalStreamWhenNewAddressIsUnknown) {
  expectLocalStreamClosedAfterDisconnect(
      DisconnectOutcome::NetworkFallback, std::nullopt);
}

TEST(
    CelebornInputStreamRetryTest,
    recoversWhenClosingRetiresFallbackConnection) {
  expectLocalStreamClosedAfterDisconnect(DisconnectOutcome::CloseWriteFailure);
}

TEST(CelebornInputStreamRetryTest, closesLocalStreamAtEofAfterDisconnect) {
  expectLocalStreamClosedAfterDisconnect(DisconnectOutcome::LocalEof);
}

TEST(CelebornInputStreamRetryTest, closesLocalStreamAfterConcurrentReconnect) {
  auto conf = makeTestConf(false);
  auto factory = std::make_shared<ObservedCleanupFactory>(conf);
  auto location = makeLocationWithoutPeer();
  // Cleanup can use the original socket address even if the advertised name
  // no longer resolves.
  location->host = "worker.invalid";
  auto dispatcher = std::make_unique<DisconnectableDispatcher>();
  auto* connection = dispatcher.get();
  auto original = std::make_shared<SequencedMockTransportClient>(
      std::move(dispatcher),
      folly::SocketAddress("127.0.0.1", location->fetchPort));
  PbStreamHandler handler;
  handler.set_streamid(42);
  original->setStreamHandler(handler);
  auto reader = LocalPartitionReader::tryCreate(
      conf, "test-shuffle", *location, 0, 1, original, factory);
  ASSERT_TRUE(reader);

  auto pool = TransportClientFactoryTestPeer::installPool(
      *factory, "127.0.0.1", location->fetchPort, original);
  auto otherLocation = *location;
  otherLocation.host = "127.0.0.1";
  ++otherLocation.fetchPort;
  auto other = std::make_shared<SequencedMockTransportClient>();
  TransportClientFactoryTestPeer::installPool(
      *factory, otherLocation.host, otherLocation.fetchPort, other);

  // Model the interval in createClient() between taking the pool lock and
  // publishing the connection that replaces the disconnected one.
  connection->connected = false;
  std::unique_lock<std::mutex> reconnecting(pool->mutex);
  auto firstUnavailable = factory->firstUnavailable.get_future();
  auto finished = factory->finished.get_future();
  reader.reset();
  const auto reconnectAt = std::chrono::steady_clock::now() + MS(1200);
  ASSERT_EQ(
      firstUnavailable.wait_for(std::chrono::seconds(5)),
      std::future_status::ready);
  LocalPartitionReader::scheduleStreamEnd(factory, otherLocation, 43);
  ASSERT_TRUE(other->waitForStreamClose(43));

  // Keep the pool busy past one second and check that cleanup is still pending.
  factory.reset();
  ASSERT_EQ(finished.wait_until(reconnectAt), std::future_status::timeout);
  auto replacement = std::make_shared<SequencedMockTransportClient>();
  pool->clients[0] = replacement;
  reconnecting.unlock();
  ASSERT_EQ(
      finished.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  EXPECT_TRUE(original->closedStreamIds().empty());
  EXPECT_EQ(other->closedStreamIds(), std::vector<int64_t>{43});
  EXPECT_EQ(replacement->closedStreamIds(), std::vector<int64_t>{42});
}

TEST(CelebornInputStreamRetryTest, expiresStreamCleanupWhilePoolStaysBusy) {
  auto factory = std::make_shared<ObservedCleanupFactory>(makeTestConf(false));
  auto location = makeLocationWithoutPeer();
  location->host = "127.0.0.1";
  auto client = std::make_shared<SequencedMockTransportClient>();
  auto pool = TransportClientFactoryTestPeer::installPool(
      *factory, location->host, location->fetchPort, client);
  std::lock_guard<std::mutex> reconnecting(pool->mutex);
  auto finished = factory->finished.get_future();
  LocalPartitionReader::scheduleStreamEnd(factory, *location, 42);
  factory.reset();

  // The cleanup task owns the last factory reference until it stops retrying.
  ASSERT_EQ(
      finished.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  EXPECT_GE(finished.get(), 2);
  EXPECT_TRUE(client->closedStreamIds().empty());
}

TEST(CelebornInputStreamRetryTest, coldCleanupConnectDoesNotBlockOtherWorkers) {
  class DeferredConnect : public wangle::ClientBootstrap<SerializePipeline> {
   public:
    DeferredConnect(
        folly::Future<SerializePipeline*> result,
        folly::File socket)
        : result_(std::move(result)), socket_(std::move(socket)) {}

    folly::Future<SerializePipeline*> connect(
        const folly::SocketAddress&,
        MS timeout) override {
      auto* eventBase = folly::EventBaseManager::get()->getExistingEventBase();
      makePipeline(folly::AsyncSocket::newSocket(
          eventBase, folly::NetworkSocket::fromFd(socket_.release())));
      getPipeline()->transportActive();
      EXPECT_TRUE(getPipeline()->getTransport()->good());
      started.set_value({timeout, getPipeline()});
      return std::move(result_);
    }

    std::promise<std::pair<MS, SerializePipeline*>> started;

   private:
    folly::Future<SerializePipeline*> result_;
    folly::File socket_;
  };

  auto factory = std::make_shared<ObservedCleanupFactory>(makeTestConf(false));
  auto stalled = makeLocationWithoutPeer();
  stalled->host = "127.0.0.1";
  TransportClientFactoryTestPeer::installPool(
      *factory, stalled->host, stalled->fetchPort);
  auto healthy = *stalled;
  ++healthy.fetchPort;
  auto client = std::make_shared<SequencedMockTransportClient>();
  TransportClientFactoryTestPeer::installPool(
      *factory, healthy.host, healthy.fetchPort, client);

  folly::Promise<SerializePipeline*> connected;
  int sockets[2];
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
  folly::File peer(sockets[1], true);
  auto bootstrap = std::make_unique<DeferredConnect>(
      connected.getFuture(), folly::File(sockets[0], true));
  auto started = bootstrap->started.get_future();
  factory->nextBootstrap = std::move(bootstrap);
  auto expired = factory->firstUnavailable.get_future();
  LocalPartitionReader::scheduleStreamEnd(factory, *stalled, 42);
  ASSERT_EQ(
      started.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  const auto [timeout, pipeline] = started.get();
  EXPECT_GT(timeout.count(), 0);
  EXPECT_LE(timeout, std::chrono::seconds(3));
  const auto afterDeadline = std::chrono::steady_clock::now() + timeout + MS(1);

  LocalPartitionReader::scheduleStreamEnd(factory, healthy, 43);
  EXPECT_TRUE(client->waitForStreamClose(43, std::chrono::seconds(2)));
  EXPECT_EQ(expired.wait_until(afterDeadline), std::future_status::timeout);
  // A successful handshake delivered after the original deadline must not
  // publish a usable cleanup client.
  connected.setValue(pipeline);
  EXPECT_EQ(
      expired.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  EXPECT_EQ(client->closedStreamIds(), std::vector<int64_t>{43});
}

TEST(CelebornInputStreamRetryTest, refusedColdCleanupConnectIsNotRetried) {
  class RefusedConnect : public wangle::ClientBootstrap<SerializePipeline> {
    folly::Future<SerializePipeline*> connect(const folly::SocketAddress&, MS)
        override {
      return folly::makeFuture<SerializePipeline*>(
          std::system_error(ECONNREFUSED, std::generic_category()));
    }
  };
  auto factory = std::make_shared<ObservedCleanupFactory>(makeTestConf(false));
  auto location = makeLocationWithoutPeer();
  location->host = "127.0.0.1";
  TransportClientFactoryTestPeer::installPool(
      *factory, location->host, location->fetchPort);
  factory->nextBootstrap = std::make_unique<RefusedConnect>();
  auto finished = factory->finished.get_future();
  LocalPartitionReader::scheduleStreamEnd(factory, *location, 42);
  factory.reset();
  ASSERT_EQ(
      finished.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  EXPECT_EQ(finished.get(), 1);
}

TEST(CelebornInputStreamRetryTest, closesOriginalLocalStreamAfterPeerFallback) {
  expectLocalStreamClosedAfterDisconnect(DisconnectOutcome::PeerFallback);
}

TEST(CelebornInputStreamRetryTest, localEofDoesNotWaitForUnreachableWorker) {
  expectLocalStreamClosedAfterDisconnect(
      DisconnectOutcome::LocalEofWithUnreachableWorker);
}

TEST(
    CelebornInputStreamRetryTest,
    retriesFailedReplacementWriteWithinDeadline) {
  const auto location = makeLocationWithoutPeer();
  auto firstReplacement = std::make_shared<DeferredCloseClient>();
  auto secondReplacement = std::make_shared<SequencedMockTransportClient>();
  auto factory = std::make_shared<StreamCleanupClientFactory>(firstReplacement);
  factory->reconnectForCleanup = [firstReplacement,
                                  secondReplacement,
                                  attempt = 0](const auto&, uint16_t) mutable {
    return ++attempt == 1 ? firstReplacement : secondReplacement;
  };

  LocalPartitionReader::scheduleStreamEnd(factory, *location, 42);
  auto submitted = firstReplacement->nextWrite();
  ASSERT_TRUE(submitted);
  auto [id, completeWrite] = std::move(*submitted);
  EXPECT_EQ(id, 42);
  EXPECT_FALSE(secondReplacement->waitForStreamClose(42, MS(150)));
  completeWrite(false);
  ASSERT_TRUE(secondReplacement->waitForStreamClose(42));
  EXPECT_EQ(secondReplacement->closedStreamIds(), std::vector<int64_t>{42});
  auto deadlines = factory->cleanupDeadlines.copy();
  ASSERT_EQ(deadlines.size(), 2);
  EXPECT_EQ(deadlines.front(), deadlines.back());
}

TEST(CelebornInputStreamRetryTest, stalledWritesReleaseCleanupSlotsAtDeadline) {
  constexpr int kSlots = 64;
  auto location = makeLocationWithoutPeer();
  location->host = "127.0.0.1";
  auto pending = std::make_shared<DeferredCloseClient>();
  auto live = std::make_shared<ObservedCleanupFactory>(makeTestConf(false));
  auto pool = TransportClientFactoryTestPeer::installPool(
      *live, location->host, location->fetchPort, pending);
  auto retiring = std::make_shared<ObservedCleanupFactory>(makeTestConf(false));
  TransportClientFactoryTestPeer::installPool(
      *retiring, location->host, location->fetchPort, pending);
  auto retired = retiring->finished.get_future();

  std::vector<DeferredCloseClient::Write> stalled;
  for (int id = 0; id < kSlots; ++id) {
    LocalPartitionReader::scheduleStreamEnd(
        id == 0 ? live : retiring, *location, id);
    auto write = pending->nextWrite();
    ASSERT_TRUE(write);
    EXPECT_EQ(write->first, id);
    stalled.push_back(std::move(*write));
  }

  // With all writes pending, the 65th close must be dropped. Subsequent
  // requests use a recorder so an expired write retried on this pool is
  // visible.
  auto recorder = std::make_shared<SequencedMockTransportClient>();
  {
    std::lock_guard<std::mutex> lock(pool->mutex);
    pool->clients[0] = recorder;
  }
  LocalPartitionReader::scheduleStreamEnd(live, *location, kSlots);
  std::weak_ptr<TransportClient> weakClient = pending;
  retiring.reset();
  pending.reset();
  ASSERT_EQ(
      retired.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  // No transport callback has completed. Expiry must release capacity on its
  // own.
  LocalPartitionReader::scheduleStreamEnd(live, *location, kSlots + 1);
  ASSERT_TRUE(recorder->waitForStreamClose(kSlots + 1));
  EXPECT_TRUE(weakClient.expired());

  // Failure from the original write arrives after expiry while its factory
  // is still live. Leave the other writes uncompleted.
  stalled.front().second(false);
  EXPECT_FALSE(recorder->waitForStreamClose(0, MS(250)));
  EXPECT_EQ(recorder->closedStreamIds(), std::vector<int64_t>{kSlots + 1});
}

TEST(
    CelebornInputStreamRetryTest,
    retriesLocalStreamCloseAfterDelayedWriteFailure) {
  enum class Outcome { LocalEof, NetworkFallback, FactoryDestroyed };
  for (auto outcome :
       {Outcome::LocalEof,
        Outcome::NetworkFallback,
        Outcome::FactoryDestroyed}) {
    SCOPED_TRACE(testing::PrintToString(outcome));
    const bool fallback = outcome == Outcome::NetworkFallback;
    TemporaryShuffleFile file;
    const auto chunk = makeChunkBuffer(0, 0, 0, "ok")->readToString();
    const std::string localBytes = fallback ? "x" : chunk;
    std::ofstream(file.path(), std::ios::binary) << localBytes;
    PbStreamHandler handler;
    handler.set_streamid(42);
    handler.set_fullpath(file.path());
    handler.set_numchunks(1);
    handler.add_chunkoffsets(0);
    handler.add_chunkoffsets(localBytes.size());
    auto client = std::make_shared<DeferredCloseClient>();
    client->setStreamHandler(handler);
    if (fallback) {
      client->addFetchSuccess(makeChunkBuffer(0, 0, 0, "ok"));
    }
    auto location = makeLocalLocation();
    auto factory = std::make_shared<StreamCleanupClientFactory>(client);
    auto cleanupClient = std::make_shared<SequencedMockTransportClient>();
    factory->reconnectForCleanup = [location, cleanupClient](
                                       const std::string& host, uint16_t port) {
      EXPECT_EQ(host, location->host);
      EXPECT_EQ(port, location->fetchPort);
      return cleanupClient;
    };
    auto conf = makeTestConf(/*replicateEnabled=*/false);
    conf->registerProperty(
        CelebornConf::kClientReadLocalShuffleFileEnabled, "true");
    auto excluded =
        std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
    StubShuffleClient owner(conf, excluded);
    {
      CelebornInputStream stream(
          "test-shuffle-key",
          conf,
          factory,
          {location},
          {0},
          0,
          0,
          1,
          false,
          excluded,
          &owner);
      uint8_t buffer[2];
      ASSERT_EQ(stream.read(buffer, 0, sizeof(buffer)), 2);
      EXPECT_EQ(std::string(buffer, buffer + sizeof(buffer)), "ok");
      EXPECT_EQ(stream.read(buffer, 0, sizeof(buffer)), -1);
    }
    ASSERT_EQ(client->fetchCalls(), fallback ? 1 : 0);
    ASSERT_TRUE(client->active());
    EXPECT_TRUE(cleanupClient->closedStreamIds().empty());
    // Complete the write only after the reader and fallback state are gone.
    auto submitted = client->nextWrite();
    ASSERT_TRUE(submitted);
    auto [id, completeWrite] = std::move(*submitted);
    EXPECT_EQ(id, handler.streamid());
    if (outcome == Outcome::FactoryDestroyed) {
      std::weak_ptr<TransportClientFactory> weakFactory = factory;
      factory.reset();
      EXPECT_TRUE(weakFactory.expired());
      completeWrite(false);
      EXPECT_TRUE(cleanupClient->closedStreamIds().empty());
      continue;
    }
    if (outcome == Outcome::LocalEof) {
      // Time spent waiting for the initial active connection's write result
      // must not consume the replacement cleanup budget.
      EXPECT_FALSE(cleanupClient->waitForStreamClose(42, MS(3100)));
    }
    completeWrite(false);
    ASSERT_TRUE(cleanupClient->waitForStreamClose(42));
    EXPECT_EQ(cleanupClient->closedStreamIds(), std::vector<int64_t>{42});
  }
}

TEST(CelebornInputStreamRetryTest, fallsBackAfterLocalBatchDecodeFailure) {
  for (const auto& [codec, headerLength] :
       {std::pair{"LZ4", compress::Lz4Trait::kHeaderLength},
        std::pair{"ZSTD", compress::ZstdTrait::kHeaderLength}}) {
    SCOPED_TRACE(codec);
    auto conf = makeTestConf(/*replicateEnabled=*/false);
    conf->registerProperty(CelebornConf::kShuffleCompressionCodec, codec);
    conf->registerProperty(
        CelebornConf::kClientReadLocalShuffleFileEnabled, "true");
    auto compressor = compress::Compressor::createCompressor(*conf);
    auto compressBatch = [&](const std::string& payload) {
      std::string result(compressor->getDstCapacity(payload.size()), '\0');
      result.resize(compressor->compress(
          reinterpret_cast<const uint8_t*>(payload.data()),
          0,
          payload.size(),
          reinterpret_cast<uint8_t*>(result.data()),
          0));
      return result;
    };
    const std::string first(128, 'a');
    const std::string second(128, 'b');
    const auto compressedFirst = compressBatch(first);
    const auto compressedSecond = compressBatch(second);
    auto badChecksum = compressedSecond;
    badChecksum[headerLength - 1] ^= 1;
    auto shortPayload = compressedSecond;
    shortPayload.pop_back();
    auto badOriginalSize = compressedSecond;
    badOriginalSize[headerLength - 6] = 16;
    auto badRawSize = compressBatch("raw");
    ++badRawSize[headerLength - 8];

    for (const auto& [failure, corruptSecond] :
         {std::pair{"checksum mismatch", badChecksum},
          std::pair{
              "truncated header", compressedSecond.substr(0, headerLength - 1)},
          std::pair{"truncated compressed data", shortPayload},
          std::pair{"trailing compressed data", compressedSecond + "x"},
          std::pair{"oversized original length", badOriginalSize},
          std::pair{"different raw lengths", badRawSize}}) {
      SCOPED_TRACE(failure);
      if (std::string_view(failure) != "checksum mismatch") {
        ASSERT_THROW(
            compress::Decompressor::validatedOriginalLen(
                conf->shuffleCompressionCodec(),
                reinterpret_cast<const uint8_t*>(corruptSecond.data()),
                corruptSecond.size()),
            utils::CelebornException);
      }
      TemporaryShuffleFile localFile;
      const auto localChunk =
          makeMultiBatchChunkBuffer(
              {{0, 0, 0, compressedFirst}, {0, 0, 1, corruptSecond}})
              ->readToString();
      std::ofstream output(localFile.path(), std::ios::binary);
      output << localChunk;
      output.close();
      ASSERT_TRUE(output);

      PbStreamHandler handler;
      handler.set_streamid(200);
      handler.set_numchunks(1);
      handler.set_fullpath(localFile.path());
      handler.add_chunkoffsets(0);
      handler.add_chunkoffsets(localChunk.size());
      auto client = std::make_shared<LocalFallbackTransportClient>(handler);
      client->addFetchSuccess(makeMultiBatchChunkBuffer(
          {{0, 0, 0, compressedFirst}, {0, 0, 1, compressedSecond}}));
      auto factory = std::make_shared<SequencedMockClientFactory>(client);
      auto excludedWorkers =
          std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
      StubShuffleClient shuffleClient(conf, excludedWorkers);
      CelebornInputStream stream(
          "test-shuffle-key",
          conf,
          factory,
          {makeLocalLocation()},
          {0},
          0,
          0,
          100,
          /*needCompression=*/true,
          excludedWorkers,
          &shuffleClient);

      std::vector<uint8_t> buffer(first.size());
      ASSERT_EQ(stream.read(buffer.data(), 0, buffer.size()), first.size());
      EXPECT_EQ(std::string(buffer.begin(), buffer.end()), first);
      EXPECT_EQ(client->fetchCalls(), 0);
      ASSERT_EQ(stream.read(buffer.data(), 0, buffer.size()), second.size());
      EXPECT_EQ(std::string(buffer.begin(), buffer.end()), second);
      EXPECT_EQ(stream.read(buffer.data(), 0, buffer.size()), -1);
      EXPECT_EQ(client->fetchCalls(), 1);
      const auto& opens = client->openStreamRequests();
      ASSERT_EQ(opens.size(), 2);
      EXPECT_TRUE(opens.front().readlocalshuffle());
      EXPECT_FALSE(opens.back().readlocalshuffle());
      EXPECT_EQ(opens.front().filename(), opens.back().filename());
    }
  }
}

TEST(CelebornInputStreamRetryTest, keepsNetworkModeAfterTransientFailure) {
  for (bool failOpen : {true, false}) {
    SCOPED_TRACE(
        failOpen ? "network OpenStream failure" : "network fetch failure");
    TemporaryShuffleFile localFile;
    const auto first = makeChunkBuffer(0, 0, 0, "first")->readToString();
    std::ofstream output(localFile.path(), std::ios::binary);
    output << first << 'x'; // The second chunk has an incomplete batch header.
    output.close();
    ASSERT_TRUE(output);

    PbStreamHandler handler;
    handler.set_streamid(200);
    handler.set_numchunks(2);
    handler.set_fullpath(localFile.path());
    handler.add_chunkoffsets(0);
    handler.add_chunkoffsets(first.size());
    handler.add_chunkoffsets(first.size() + 1);

    auto client = std::make_shared<LocalFallbackTransportClient>(handler);
    if (failOpen) {
      client->failNextNetworkOpen();
    } else {
      client->addFetchFailure("transient network fetch failure");
    }
    auto retryClient = std::make_shared<SequencedMockTransportClient>();
    retryClient->addFetchSuccess(
        makeMultiBatchChunkBuffer({{0, 0, 0, "first"}, {0, 0, 1, "next"}}));

    // A different file at the same worker can still be opened locally.
    auto otherClient = std::make_shared<SequencedMockTransportClient>();
    PbStreamHandler emptyHandler;
    emptyHandler.set_streamid(201);
    otherClient->setStreamHandler(emptyHandler);
    auto factory = std::make_shared<SequencedMockClientFactory>(client);
    factory->addClient(retryClient);
    factory->addClient(otherClient);
    auto location = makeLocalLocation();
    auto otherLocation = makeLocalLocation();
    otherLocation->epoch++;

    auto conf = makeTestConf(/*replicateEnabled=*/false);
    conf->registerProperty(
        CelebornConf::kClientReadLocalShuffleFileEnabled, "true");
    auto excludedWorkers =
        std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
    StubShuffleClient shuffleClient(conf, excludedWorkers);
    CelebornInputStream stream(
        "test-shuffle-key",
        conf,
        factory,
        {location, otherLocation},
        {0},
        0,
        0,
        100,
        false,
        excludedWorkers,
        &shuffleClient);

    std::vector<uint8_t> buffer(5);
    ASSERT_EQ(stream.read(buffer.data(), 0, 5), 5);
    EXPECT_EQ(std::string(buffer.begin(), buffer.end()), "first");
    ASSERT_EQ(stream.read(buffer.data(), 0, 4), 4);
    EXPECT_EQ(std::string(buffer.begin(), buffer.begin() + 4), "next");
    EXPECT_EQ(stream.read(buffer.data(), 0, buffer.size()), -1);

    EXPECT_EQ(factory->hosts(), std::vector<std::string>(3, location->host));
    const auto& opens = client->openStreamRequests();
    ASSERT_EQ(opens.size(), 2);
    EXPECT_TRUE(opens[0].readlocalshuffle());
    EXPECT_FALSE(opens[1].readlocalshuffle());
    EXPECT_EQ(opens[1].filename(), opens[0].filename());
    const auto& retryOpens = retryClient->openStreamRequests();
    ASSERT_EQ(retryOpens.size(), 1);
    EXPECT_FALSE(retryOpens.front().readlocalshuffle());
    EXPECT_EQ(retryOpens.front().filename(), opens[0].filename());
    EXPECT_EQ(retryClient->fetchCalls(), 1);
    ASSERT_EQ(otherClient->openStreamRequests().size(), 1);
    EXPECT_TRUE(otherClient->openStreamRequests().front().readlocalshuffle());
    EXPECT_EQ(
        otherClient->openStreamRequests().front().filename(),
        otherLocation->filename());
  }
}

// Verifies that without a peer, getNextChunk() retries the same location
// and succeeds on the second attempt.
TEST(CelebornInputStreamRetryTest, fetchChunkRetryNoPeerRetriesSameLocation) {
  auto mockClient = std::make_shared<SequencedMockTransportClient>();
  mockClient->addFetchFailure("chunk fetch failed");
  const std::string payload = "world";
  mockClient->addFetchSuccess(makeChunkBuffer(0, 0, 0, payload));

  auto factory = std::make_shared<SequencedMockClientFactory>(mockClient);
  auto conf = makeTestConf(false);
  auto excludedWorkers =
      std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
  StubShuffleClient shuffleClient(conf, excludedWorkers);

  auto location = makeLocationWithoutPeer();
  std::vector<std::shared_ptr<const PartitionLocation>> locations;
  locations.push_back(std::move(location));
  std::vector<int> attempts = {0};

  CelebornInputStream stream(
      "test-shuffle-key",
      conf,
      factory,
      std::move(locations),
      attempts,
      0,
      0,
      100,
      false,
      excludedWorkers,
      &shuffleClient);

  std::vector<uint8_t> buffer(payload.size());
  int bytesRead = stream.read(buffer.data(), 0, payload.size());
  EXPECT_EQ(bytesRead, payload.size());
  EXPECT_EQ(std::string(buffer.begin(), buffer.end()), payload);

  for (const auto& host : factory->hosts()) {
    EXPECT_EQ(host, "solo-host");
  }
  EXPECT_EQ(factory->hosts().size(), 2u);
}
