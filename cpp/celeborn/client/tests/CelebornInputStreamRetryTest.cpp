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

#include <folly/Exception.h>
#include <folly/File.h>
#include <folly/ScopeGuard.h>
#include <folly/concurrency/UnboundedQueue.h>
#include <folly/executors/IOThreadPoolExecutor.h>
#include <folly/io/async/EventBaseManager.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <folly/synchronization/Baton.h>
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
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
#include <thread>

#include "celeborn/client/ShuffleClient.h"
#include "celeborn/client/compress/Compressor.h"
#include "celeborn/client/compress/Decompressor.h"
#include "celeborn/client/compress/Lz4Trait.h"
#include "celeborn/client/compress/ZstdTrait.h"
#include "celeborn/client/reader/CelebornInputStream.h"
#include "celeborn/client/reader/LocalPartitionReader.h"
#include "celeborn/conf/CelebornConf.h"
#include "celeborn/network/FrameDecoder.h"
#include "celeborn/network/internal/TransportClientAddress.h"
#include "celeborn/utils/ProcessBase.h"

namespace celeborn::client {
class LocalStreamCleanupTestPeer {
 public:
  static void schedule(
      const protocol::PartitionLocation& location,
      int64_t streamId,
      const folly::SocketAddress& peer,
      detail::StreamCleanupConnect connect) {
    LocalPartitionReader::scheduleStreamEnd(
        location, streamId, peer, std::move(connect));
  }
};
} // namespace celeborn::client

using namespace celeborn;
using namespace celeborn::client;
using namespace celeborn::network;
using namespace celeborn::protocol;
using namespace celeborn::conf;
using namespace celeborn::memory;

namespace {
using MS = std::chrono::milliseconds;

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
    if (!hosts().empty() && beforeReconnect) {
      std::exchange(beforeReconnect, {})();
    }
    return SequencedMockClientFactory::createClient(host, port);
  }

  std::string unreachableHost;
  std::function<void()> beforeReconnect;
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
  explicit DeferredCloseClient(const folly::SocketAddress& peer)
      : SequencedMockTransportClient(
            std::make_unique<MessageDispatcher>(),
            peer) {}

  using Write = std::pair<int64_t, std::function<void(bool)>>;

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

// Observe the actual wire bytes from the independent cleanup connection.
class StreamCloseReceiver {
 public:
  explicit StreamCloseReceiver(bool listening = true)
      : socket_(::socket(AF_INET, SOCK_STREAM, 0), true) {
    folly::checkUnixError(socket_.fd(), "create close receiver");
    sockaddr_storage address;
    const auto size = folly::SocketAddress("127.0.0.1", 0).getAddress(&address);
    folly::checkUnixError(
        ::bind(socket_.fd(), reinterpret_cast<sockaddr*>(&address), size),
        "bind close receiver");
    address_.setFromLocalAddress(folly::NetworkSocket::fromFd(socket_.fd()));
    if (listening) {
      folly::checkUnixError(
          ::listen(socket_.fd(), 16), "listen for stream close");
    }
  }

  const folly::SocketAddress& address() const {
    return address_;
  }

  bool hasConnection(MS timeout) {
    pollfd listener{socket_.fd(), POLLIN, 0};
    return ::poll(&listener, 1, static_cast<int>(timeout.count())) == 1 &&
        (listener.revents & POLLIN);
  }

  void expectClose(int64_t streamId, MS timeout = MS(3000)) {
    ASSERT_TRUE(hasConnection(timeout))
        << "No connection for stream " << streamId;
    folly::File client(::accept(socket_.fd(), nullptr, nullptr), true);
    ASSERT_NE(client.fd(), -1);
    timeval receiveTimeout{2, 0};
    ASSERT_EQ(
        ::setsockopt(
            client.fd(),
            SOL_SOCKET,
            SO_RCVTIMEO,
            &receiveTimeout,
            sizeof(receiveTimeout)),
        0);

    BufferStreamEnd end;
    end.streamId = streamId;
    auto body = end.toTransportMessage().toReadOnlyByteBuffer();
    const auto encoded = RpcRequest(0, body->clone()).encode();
    const auto expectedBody = body->readToString();
    std::string frame(encoded->remainingSize(), '\0');
    ASSERT_EQ(
        ::recv(client.fd(), frame.data(), frame.size(), MSG_WAITALL),
        static_cast<ssize_t>(frame.size()));
    EXPECT_EQ(frame.substr(frame.size() - expectedBody.size()), expectedBody);
    char byte;
    // The independent connection is released after this one request.
    EXPECT_EQ(::recv(client.fd(), &byte, 1, 0), 0);
  }

 private:
  folly::File socket_;
  folly::SocketAddress address_;
};

void expectLocalStreamClosedAfterDisconnect(
    DisconnectOutcome outcome,
    std::optional<std::string> replacementIp = "127.0.0.1",
    bool stallReconnect = false) {
  const bool usePeer = outcome == DisconnectOutcome::PeerFallback;
  const bool closeWriteFails = outcome == DisconnectOutcome::CloseWriteFailure;
  const bool failLocalRead = usePeer || closeWriteFails ||
      outcome == DisconnectOutcome::NetworkFallback;
  const bool cleanupFails =
      outcome == DisconnectOutcome::LocalEofWithUnreachableWorker;

  auto location = usePeer ? makeLocationWithPeer() : makeLocalLocation();
  location->host = utils::getCelebornLocalHostName();
  StreamCloseReceiver receiver(/*listening=*/!cleanupFails);
  const auto& originalPeer = receiver.address();
  location->fetchPort = originalPeer.getPort();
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
  bool closedDuringReconnect = false;
  if (stallReconnect) {
    factory->beforeReconnect = [&] {
      receiver.expectClose(handler.streamid(), MS(2000));
      closedDuringReconnect = true;
    };
  }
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
    EXPECT_FALSE(receiver.hasConnection(MS(1100)));
  } else {
    if (stallReconnect) {
      EXPECT_TRUE(closedDuringReconnect);
    } else if (!cleanupFails) {
      receiver.expectClose(handler.streamid());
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
      DisconnectOutcome::NetworkFallback, "192.0.2.2", /*stallReconnect=*/true);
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

namespace {
// Serve the first local OpenStream at dispatch time. Subsequent requests use
// the real socket so the test can control the order of their writes.
class LocalOpenDispatcher : public MessageDispatcher {
 public:
  explicit LocalOpenDispatcher(
      std::unique_ptr<ReadOnlyByteBuffer> localResponse)
      : localResponse_(std::move(localResponse)) {}

  folly::Future<std::unique_ptr<Message>> sendRpcRequest(
      std::unique_ptr<Message> message) override {
    if (localResponse_) {
      const auto& request = static_cast<const RpcRequest&>(*message);
      TransportMessage envelope(request.body());
      PbOpenStream open;
      EXPECT_EQ(envelope.type(), OPEN_STREAM);
      EXPECT_TRUE(open.ParseFromString(envelope.payload()));
      if (open.readlocalshuffle()) {
        return folly::makeFuture<std::unique_ptr<Message>>(
            std::make_unique<RpcResponse>(
                request.requestId(), std::move(localResponse_)));
      }
    }
    return MessageDispatcher::sendRpcRequest(std::move(message));
  }

 private:
  std::unique_ptr<ReadOnlyByteBuffer> localResponse_;
};

std::shared_ptr<TransportClient> makeLocalOpenClient(
    std::shared_ptr<folly::AsyncSocket> socket,
    const TemporaryShuffleFile& file,
    const folly::SocketAddress& peer,
    Timeout timeout,
    const std::vector<int64_t>& offsets = {0, 1}) {
  PbStreamHandler local;
  local.set_streamid(42);
  local.set_numchunks(offsets.size() - 1);
  local.set_fullpath(file.path());
  for (auto offset : offsets) {
    local.add_chunkoffsets(offset);
  }
  TransportMessage handler(STREAM_HANDLER, local.SerializeAsString());
  auto bootstrap =
      std::make_unique<wangle::ClientBootstrap<SerializePipeline>>();
  bootstrap->pipelineFactory(std::make_shared<MessagePipelineFactory>());
  bootstrap->makePipeline(std::move(socket));
  auto* pipeline = bootstrap->getPipeline();
  pipeline->transportActive();
  auto dispatcher =
      std::make_unique<LocalOpenDispatcher>(handler.toReadOnlyByteBuffer());
  dispatcher->setPipeline(pipeline);
  return std::make_shared<TransportClient>(
      std::move(bootstrap), std::move(dispatcher), timeout, nullptr, peer);
}

class FailingCloseSocket : public folly::AsyncSocket {
 public:
  FailingCloseSocket(
      folly::EventBase* loop,
      folly::NetworkSocket socket,
      bool failClose,
      folly::Baton<>& closeEntered,
      folly::Baton<>& resumeClose)
      : folly::AsyncSocket(loop, socket),
        failClose_(failClose),
        closeEntered_(closeEntered),
        resumeClose_(resumeClose) {}

 protected:
  WriteResult performWrite(
      const iovec* iov,
      uint32_t count,
      folly::WriteFlags flags,
      uint32_t* countWritten,
      uint32_t* partialWritten,
      WriteRequestTag tag) override {
    if (++writes_ == 1) {
      closeEntered_.post();
      EXPECT_TRUE(resumeClose_.try_wait_for(MS(2000)));
      if (!failClose_) {
        return folly::AsyncSocket::performWrite(
            iov, count, flags, countWritten, partialWritten, tag);
      }
    }
    errno = EPIPE;
    return WriteResult(-1);
  }

 private:
  const bool failClose_;
  folly::Baton<>& closeEntered_;
  folly::Baton<>& resumeClose_;
  int writes_{0};
};

void waitForQueuedOpenStream(folly::EventBase& loop) {
  const auto deadline = std::chrono::steady_clock::now() + MS(800);
  while (loop.getNotificationQueueSize() == 0 &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(MS(1));
  }
  ASSERT_GT(loop.getNotificationQueueSize(), 0);
}
} // namespace

TEST(
    CelebornInputStreamRetryTest,
    budgetsOnlyOpenStreamThatReachedTransportSubmission) {
  for (const auto& scenario :
       {std::pair{true, false},
        std::pair{true, true},
        std::pair{false, false}}) {
    const auto failClose = scenario.first;
    const auto missingFile = scenario.second;
    SCOPED_TRACE(testing::PrintToString(scenario));
    StreamCloseReceiver worker;
    auto location = makeLocalLocation();
    location->fetchPort = worker.address().getPort();
    auto conf = makeTestConf(false);
    conf->registerProperty(
        CelebornConf::kClientReadLocalShuffleFileEnabled, "true");
    conf->registerProperty(
        CelebornConf::kClientFetchMaxRetriesForEachReplica, "1");

    TemporaryShuffleFile file;
    if (missingFile) {
      ASSERT_TRUE(std::filesystem::remove(file.path()));
    } else {
      std::ofstream(file.path(), std::ios::binary) << 'x';
    }

    folly::Baton<> closeEntered;
    folly::Baton<> resumeClose;
    folly::ScopedEventBaseThread io;
    auto* loop = io.getEventBase();
    int sockets[2];
    ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
    folly::File peer(sockets[1], true);
    std::shared_ptr<TransportClient> initial;
    loop->runInEventBaseThreadAndWait([&] {
      folly::AsyncSocket::UniquePtr socket(new FailingCloseSocket(
          loop,
          folly::NetworkSocket::fromFd(sockets[0]),
          failClose,
          closeEntered,
          resumeClose));
      initial = makeLocalOpenClient(
          std::move(socket), file, worker.address(), MS(3000));
    });

    auto healthy = std::make_shared<SequencedMockTransportClient>();
    healthy->addFetchSuccess(makeChunkBuffer(0, 0, 0, "ok"));
    auto factory = std::make_shared<SequencedMockClientFactory>(initial);
    factory->addClient(healthy);
    auto excluded =
        std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
    StubShuffleClient owner(conf, excluded);

    std::future<std::string> result;
    auto unblock = folly::makeGuard([&] { resumeClose.post(); });
    result = std::async(std::launch::async, [&] {
      CelebornInputStream stream(
          "shuffle",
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
      uint8_t buffer[2]{};
      EXPECT_EQ(stream.read(buffer, 0, sizeof(buffer)), sizeof(buffer));
      return std::string(buffer, buffer + sizeof(buffer));
    });
    ASSERT_TRUE(closeEntered.try_wait_for(MS(2000)));
    // Ensure OpenStream is queued while the old close write is still paused.
    ASSERT_NO_FATAL_FAILURE(waitForQueuedOpenStream(*loop));
    unblock.dismiss();
    resumeClose.post();

    if (failClose) {
      EXPECT_EQ(result.get(), "ok");
      EXPECT_EQ(
          factory->hosts(),
          (std::vector<std::string>{location->host, location->host}));
      EXPECT_EQ(healthy->fetchCalls(), 1);
      worker.expectClose(42);
    } else {
      EXPECT_THROW(result.get(), utils::CelebornException);
      EXPECT_EQ(factory->hosts(), (std::vector<std::string>{location->host}));
      EXPECT_EQ(healthy->fetchCalls(), 0);
    }
  }
}

TEST(
    CelebornInputStreamRetryTest,
    retriesNextLocalOpenWhenPreviousCloseRetiresConnection) {
  auto conf = makeTestConf(false);
  conf->registerProperty(
      CelebornConf::kClientReadLocalShuffleFileEnabled, "true");
  conf->registerProperty(
      CelebornConf::kClientFetchMaxRetriesForEachReplica, "1");

  StreamCloseReceiver worker;
  auto firstLocation = makeLocalLocation();
  firstLocation->fetchPort = worker.address().getPort();
  auto secondLocation = std::make_shared<PartitionLocation>(*firstLocation);
  ++secondLocation->epoch;
  TemporaryShuffleFile firstFile;
  TemporaryShuffleFile secondFile;
  auto firstChunk = makeChunkBuffer(0, 0, 0, "a")->readToString();
  auto secondChunk = makeChunkBuffer(0, 0, 1, "b")->readToString();
  std::ofstream(firstFile.path(), std::ios::binary) << firstChunk;
  std::ofstream(secondFile.path(), std::ios::binary) << secondChunk;
  PbStreamHandler secondHandler;
  secondHandler.set_streamid(43);
  secondHandler.set_numchunks(1);
  secondHandler.set_fullpath(secondFile.path());
  secondHandler.add_chunkoffsets(0);
  secondHandler.add_chunkoffsets(secondChunk.size());

  folly::Baton<> closeEntered;
  folly::Baton<> resumeClose;
  folly::ScopedEventBaseThread io;
  auto* loop = io.getEventBase();
  int sockets[2];
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
  folly::File peer(sockets[1], true);
  std::shared_ptr<TransportClient> initial;
  loop->runInEventBaseThreadAndWait([&] {
    folly::AsyncSocket::UniquePtr socket(new FailingCloseSocket(
        loop,
        folly::NetworkSocket::fromFd(sockets[0]),
        /*failClose=*/true,
        closeEntered,
        resumeClose));
    initial = makeLocalOpenClient(
        std::move(socket),
        firstFile,
        worker.address(),
        MS(3000),
        {0, static_cast<int64_t>(firstChunk.size())});
  });
  auto healthy = std::make_shared<LocalFallbackTransportClient>(secondHandler);
  auto factory = std::make_shared<SequencedMockClientFactory>(initial);
  // The next local open selects the same connection while close is pending.
  factory->addClient(initial);
  factory->addClient(healthy);
  auto excluded = std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
  StubShuffleClient owner(conf, excluded);

  std::future<std::string> result;
  auto unblock = folly::makeGuard([&] { resumeClose.post(); });
  result = std::async(std::launch::async, [&] {
    CelebornInputStream stream(
        "shuffle",
        conf,
        factory,
        {firstLocation, secondLocation},
        {0},
        0,
        0,
        1,
        false,
        excluded,
        &owner);
    uint8_t buffer[2]{};
    EXPECT_EQ(stream.read(buffer, 0, sizeof(buffer)), sizeof(buffer));
    return std::string(buffer, buffer + sizeof(buffer));
  });
  ASSERT_TRUE(closeEntered.try_wait_for(MS(2000)));
  ASSERT_NO_FATAL_FAILURE(waitForQueuedOpenStream(*loop));
  unblock.dismiss();
  resumeClose.post();

  EXPECT_EQ(result.get(), "ab");
  EXPECT_EQ(factory->hosts().size(), 3);
  ASSERT_EQ(healthy->openStreamRequests().size(), 1);
  EXPECT_TRUE(healthy->openStreamRequests().front().readlocalshuffle());
  EXPECT_EQ(healthy->fetchCalls(), 0);
  worker.expectClose(42);
}

TEST(
    CelebornInputStreamRetryTest,
    openStreamDeadlineStillAppliesWhenCloseQueueIsFull) {
  for (const bool useReplica : {false, true}) {
    SCOPED_TRACE(useReplica);
    StreamCloseReceiver worker;
    auto location =
        useReplica ? makeLocationWithPeer() : makeLocationWithoutPeer();
    location->host = utils::getCelebornLocalHostName();
    location->fetchPort = worker.address().getPort();
    auto conf = makeTestConf(useReplica);
    conf->registerProperty(
        CelebornConf::kClientReadLocalShuffleFileEnabled, "true");
    conf->registerProperty(
        CelebornConf::kClientFetchMaxRetriesForEachReplica, "1");
    TemporaryShuffleFile file;
    auto firstChunk = makeChunkBuffer(0, 0, 0, "a")->readToString();
    std::ofstream(file.path(), std::ios::binary) << firstChunk << 'x';
    auto firstChunkSize = static_cast<int64_t>(firstChunk.size());

    folly::ScopedEventBaseThread io;
    auto* loop = io.getEventBase();
    int sockets[2];
    ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
    folly::File peer(sockets[1], true);
    std::shared_ptr<TransportClient> client;
    loop->runInEventBaseThreadAndWait([&] {
      client = makeLocalOpenClient(
          folly::AsyncSocket::newSocket(
              loop, folly::NetworkSocket::fromFd(sockets[0])),
          file,
          worker.address(),
          MS(400),
          {0, firstChunkSize, firstChunkSize + 1});
    });
    auto factory = std::make_shared<SequencedMockClientFactory>(client);
    folly::File replicaPeer;
    if (useReplica) {
      ASSERT_NE(location->getPeer()->host, location->host);
      int replicaSockets[2];
      ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, replicaSockets), 0);
      replicaPeer = folly::File(replicaSockets[1], true);
      loop->runInEventBaseThreadAndWait([&] {
        factory->addClient(makeLocalOpenClient(
            folly::AsyncSocket::newSocket(
                loop, folly::NetworkSocket::fromFd(replicaSockets[0])),
            file,
            folly::SocketAddress("127.0.0.1", location->getPeer()->fetchPort),
            MS(400)));
      });
    }
    auto excluded =
        std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
    StubShuffleClient owner(conf, excluded);
    CelebornInputStream stream(
        "shuffle",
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
    uint8_t firstByte{};
    ASSERT_EQ(stream.read(&firstByte, 0, 1), 1);
    ASSERT_EQ(firstByte, 'a');

    folly::Baton<> paused;
    folly::Baton<> resume;
    std::future<void> read;
    loop->runInEventBaseThreadAlwaysEnqueue([&] {
      paused.post();
      resume.wait();
    });
    auto unblock = folly::makeGuard([&] { resume.post(); });
    ASSERT_TRUE(paused.try_wait_for(MS(2000)));

    // Leave all 64 close submissions queued. Their short deadline keeps them
    // from writing to the socket when the I/O loop resumes.
    const auto closeDeadline = std::chrono::steady_clock::now() + MS(200);
    for (int id = 100; id < 164; ++id) {
      BufferStreamEnd close;
      close.streamId = id;
      client->submitStreamClose(
          RpcRequest(
              Message::nextRequestId(),
              close.toTransportMessage().toReadOnlyByteBuffer()),
          closeDeadline,
          [](bool) {});
    }
    ASSERT_EQ(loop->getNotificationQueueSize(), 64);

    read = std::async(std::launch::async, [&] {
      uint8_t buffer[2]{};
      stream.read(buffer, 0, sizeof(buffer));
    });
    // Each OpenStream gets its own 400 ms budget, including the remote replica.
    ASSERT_EQ(
        read.wait_for(useReplica ? MS(1200) : MS(900)),
        std::future_status::ready);
    EXPECT_THROW(read.get(), utils::CelebornException);
    std::vector<std::string> expectedHosts{location->host};
    if (useReplica) {
      expectedHosts.push_back(location->getPeer()->host);
    }
    EXPECT_EQ(factory->hosts(), expectedHosts);
    worker.expectClose(42);

    unblock.dismiss();
    resume.post();
    loop->runInEventBaseThreadAndWait([] {});
    auto expectNoWrites = [](const folly::File& socket) {
      char byte;
      const auto received = ::recv(socket.fd(), &byte, 1, MSG_DONTWAIT);
      const auto receiveError = errno;
      EXPECT_EQ(received, -1);
      EXPECT_TRUE(receiveError == EAGAIN || receiveError == EWOULDBLOCK);
    };
    expectNoWrites(peer);
    if (useReplica) {
      expectNoWrites(replicaPeer);
    }
  }
}

TEST(CelebornInputStreamRetryTest, closesLocalStreamAtEofAfterDisconnect) {
  expectLocalStreamClosedAfterDisconnect(DisconnectOutcome::LocalEof);
}

TEST(
    CelebornInputStreamRetryTest,
    stalledOriginalConnectionDoesNotBlockOtherWorkers) {
  StreamCloseReceiver originalWorker;
  StreamCloseReceiver healthyWorker;
  auto workerIo = std::make_shared<folly::IOThreadPoolExecutor>(1);
  auto* io = workerIo->getEventBase();
  int sockets[2];
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
  folly::File peer(sockets[1], true);
  std::unique_ptr<TransportClient> original;
  io->runInEventBaseThreadAndWait([&] {
    auto bootstrap =
        std::make_unique<wangle::ClientBootstrap<SerializePipeline>>();
    bootstrap->pipelineFactory(std::make_shared<MessagePipelineFactory>());
    bootstrap->makePipeline(folly::AsyncSocket::newSocket(
        io, folly::NetworkSocket::fromFd(sockets[0])));
    auto* pipeline = bootstrap->getPipeline();
    pipeline->transportActive();
    auto dispatcher = std::make_unique<MessageDispatcher>();
    dispatcher->setPipeline(pipeline);
    original = std::make_unique<TransportClient>(
        std::move(bootstrap),
        std::move(dispatcher),
        MS(100),
        workerIo,
        originalWorker.address());
  });

  std::promise<void> paused;
  auto ioPaused = paused.get_future();
  std::promise<void> resume;
  io->runInEventBaseThreadAlwaysEnqueue(
      [&paused, resumeSignal = resume.get_future().share()] {
        paused.set_value();
        resumeSignal.wait();
      });
  std::future<void> firstSend;
  auto unblock = folly::makeGuard([&] { resume.set_value(); });
  ASSERT_EQ(ioPaused.wait_for(MS(2000)), std::future_status::ready);
  auto location = makeLocationWithoutPeer();
  firstSend = std::async(std::launch::async, [&original, location] {
    LocalPartitionReader::sendStreamEnd(*original, *location, 42);
  });

  const auto submitDeadline = std::chrono::steady_clock::now() + MS(800);
  while (io->getNotificationQueueSize() == 0 &&
         std::chrono::steady_clock::now() < submitDeadline) {
    std::this_thread::sleep_for(MS(1));
  }
  ASSERT_GT(io->getNotificationQueueSize(), 0);

  LocalPartitionReader::scheduleStreamEnd(
      *location, 43, healthyWorker.address());
  healthyWorker.expectClose(43, MS(800));
  EXPECT_EQ(firstSend.wait_for(MS(0)), std::future_status::ready);
  originalWorker.expectClose(42);
  unblock.dismiss();
  resume.set_value();
  firstSend.get();
  EXPECT_FALSE(originalWorker.hasConnection(MS(150)));
}

TEST(CelebornInputStreamRetryTest, closesOriginalLocalStreamAfterPeerFallback) {
  expectLocalStreamClosedAfterDisconnect(DisconnectOutcome::PeerFallback);
}

TEST(CelebornInputStreamRetryTest, localEofDoesNotWaitForUnreachableWorker) {
  expectLocalStreamClosedAfterDisconnect(
      DisconnectOutcome::LocalEofWithUnreachableWorker);
}

TEST(CelebornInputStreamRetryTest, coldCleanupConnectDoesNotBlockOtherWorkers) {
  using Clock = std::chrono::steady_clock;
  using ConnectResult = std::unique_ptr<TransportClient>;
  using ConnectStart = std::pair<folly::EventBase*, Clock::time_point>;

  StreamCloseReceiver stalledWorker(/*listening=*/false);
  StreamCloseReceiver healthyWorker;
  const auto location = makeLocationWithoutPeer();
  auto started = std::make_shared<std::promise<ConnectStart>>();
  auto start = started->get_future();
  folly::Promise<ConnectResult> connected;
  auto handshake = std::make_shared<folly::SemiFuture<ConnectResult>>(
      connected.getSemiFuture());
  auto cancelConnect = folly::makeGuard([&connected] {
    connected.setException(std::runtime_error("Test ended before connect"));
  });
  LocalStreamCleanupTestPeer::schedule(
      *location,
      42,
      stalledWorker.address(),
      [started, handshake, peer = stalledWorker.address()](
          const auto& address, auto deadline) {
        EXPECT_EQ(address, peer);
        auto* loop = folly::EventBaseManager::get()->getExistingEventBase();
        started->set_value({loop, deadline});
        return std::move(*handshake).via(loop);
      });
  ASSERT_EQ(start.wait_for(MS(2000)), std::future_status::ready);
  const auto connectAttempt = start.get();
  auto* loop = connectAttempt.first;
  const auto deadline = connectAttempt.second;

  // The first handshake is still pending when the other Worker receives its
  // close.
  LocalPartitionReader::scheduleStreamEnd(
      *location, 43, healthyWorker.address());
  ASSERT_NO_FATAL_FAILURE(healthyWorker.expectClose(43, MS(1500)));
  EXPECT_LT(Clock::now(), deadline);

  int sockets[2];
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
  folly::File peer(sockets[1], true);
  std::this_thread::sleep_until(deadline);
  cancelConnect.dismiss();
  loop->runInEventBaseThreadAlwaysEnqueue(
      [loop,
       connected = std::move(connected),
       socket = folly::File(sockets[0], true)]() mutable {
        auto bootstrap =
            std::make_unique<wangle::ClientBootstrap<SerializePipeline>>();
        bootstrap->pipelineFactory(std::make_shared<MessagePipelineFactory>());
        bootstrap->makePipeline(folly::AsyncSocket::newSocket(
            loop, folly::NetworkSocket::fromFd(socket.release())));
        auto* pipeline = bootstrap->getPipeline();
        pipeline->transportActive();
        EXPECT_TRUE(pipeline->getTransport()->good());
        auto dispatcher = std::make_unique<MessageDispatcher>();
        dispatcher->setPipeline(pipeline);
        connected.setValue(std::make_unique<TransportClient>(
            std::move(bootstrap), std::move(dispatcher), MS(100)));
      });

  // A late successful connection is closed without writing BUFFER_STREAM_END.
  pollfd socket{peer.fd(), POLLIN, 0};
  ASSERT_EQ(::poll(&socket, 1, 2000), 1);
  char byte;
  EXPECT_EQ(::recv(peer.fd(), &byte, 1, MSG_DONTWAIT), 0);
}

TEST(
    CelebornInputStreamRetryTest,
    retriesFailedReplacementWriteWithinDeadline) {
  class FailAfterSubmission
      : public wangle::Handler<
            std::unique_ptr<folly::IOBuf>,
            std::unique_ptr<Message>,
            std::unique_ptr<Message>,
            std::unique_ptr<folly::IOBuf>>,
        public wangle::PipelineFactory<SerializePipeline> {
   public:
    using Write = std::pair<int64_t, folly::Promise<folly::Unit>>;

    SerializePipeline::Ptr newPipeline(
        std::shared_ptr<folly::AsyncTransport>) override {
      auto pipeline = SerializePipeline::create();
      pipeline->addBack(FrameDecoder());
      pipeline->addBack(this);
      pipeline->finalize();
      return pipeline;
    }

    void read(Context*, std::unique_ptr<folly::IOBuf>) override {}

    folly::Future<folly::Unit> write(Context*, std::unique_ptr<Message> message)
        override {
      RpcRequest& request = static_cast<RpcRequest&>(*message);
      TransportMessage body(request.body());
      PbBufferStreamEnd end;
      EXPECT_EQ(body.type(), BUFFER_STREAM_END);
      EXPECT_TRUE(end.ParseFromString(body.payload()));
      folly::Promise<folly::Unit> written;
      auto result = written.getFuture();
      writes.enqueue(Write(end.streamid(), std::move(written)));
      return result;
    }

    folly::UMPSCQueue<Write, true> writes;
  };

  StreamCloseReceiver worker;
  auto pipeline = std::make_shared<FailAfterSubmission>();
  auto firstDeadline =
      std::make_shared<std::optional<std::chrono::steady_clock::time_point>>();
  const auto location = makeLocationWithoutPeer();
  LocalStreamCleanupTestPeer::schedule(
      *location,
      42,
      worker.address(),
      [pipeline, peer = worker.address(), firstDeadline](
          const auto& address, auto deadline) {
        EXPECT_EQ(address, peer);
        if (*firstDeadline) {
          EXPECT_EQ(**firstDeadline, deadline);
          return network::connectForStreamCleanup(address, deadline);
        }
        *firstDeadline = deadline;
        auto bootstrap =
            std::make_unique<wangle::ClientBootstrap<SerializePipeline>>();
        bootstrap->pipelineFactory(pipeline);
        bootstrap->makePipeline(nullptr);
        auto dispatcher = std::make_unique<MessageDispatcher>();
        dispatcher->setPipeline(bootstrap->getPipeline());
        return folly::makeFuture(std::make_unique<TransportClient>(
            std::move(bootstrap), std::move(dispatcher), MS(100)));
      });

  auto write = pipeline->writes.try_dequeue_for(MS(2000));
  ASSERT_TRUE(write);
  EXPECT_EQ(write->first, 42);
  EXPECT_FALSE(worker.hasConnection(MS(100)));
  write->second.setException(std::runtime_error("replacement write failed"));
  worker.expectClose(42);
  EXPECT_FALSE(worker.hasConnection(MS(150)));
}

TEST(CelebornInputStreamRetryTest, fullCleanupQueueStillSendsOriginalClose) {
  StreamCloseReceiver originalWorker;
  StreamCloseReceiver overflowWorker;
  const auto location = makeLocationWithoutPeer();
  auto stalled =
      std::make_shared<DeferredCloseClient>(originalWorker.address());
  auto overflow =
      std::make_shared<DeferredCloseClient>(overflowWorker.address());
  std::vector<DeferredCloseClient::Write> writes;
  for (int id = 0; id < 64; ++id) {
    LocalPartitionReader::sendStreamEnd(*stalled, *location, id);
    auto write = stalled->nextWrite();
    ASSERT_TRUE(write);
    writes.push_back(std::move(*write));
  }
  LocalPartitionReader::sendStreamEnd(*overflow, *location, 64);
  auto submitted = overflow->nextWrite();
  ASSERT_TRUE(submitted);
  EXPECT_EQ(submitted->first, 64);
  submitted->second(false);

  for (const auto& write : writes) {
    write.second(true);
  }
  EXPECT_FALSE(overflowWorker.hasConnection(MS(150)));
  EXPECT_FALSE(originalWorker.hasConnection(MS(1100)));
  LocalPartitionReader::scheduleStreamEnd(
      *location, 65, overflowWorker.address());
  overflowWorker.expectClose(65);
}

TEST(
    CelebornInputStreamRetryTest,
    closesAfterFirstWriteStallsOrFactoryIsDestroyed) {
  enum class Outcome { Stalled, FailedAfterFactoryDestroyed };
  for (auto outcome :
       {Outcome::Stalled, Outcome::FailedAfterFactoryDestroyed}) {
    SCOPED_TRACE(testing::PrintToString(outcome));
    StreamCloseReceiver receiver;
    auto client = std::make_shared<DeferredCloseClient>(receiver.address());
    auto factory = std::make_shared<SequencedMockClientFactory>(client);
    auto conf = makeTestConf(false);
    PbStreamHandler handler;
    handler.set_streamid(42);
    client->setStreamHandler(handler);
    auto location = makeLocalLocation();
    auto reader = LocalPartitionReader::tryCreate(
        conf,
        "test-shuffle",
        *location,
        0,
        1,
        factory->createClient(location->host, location->fetchPort));
    ASSERT_TRUE(reader && *reader);
    reader.reset();

    auto submitted = client->nextWrite();
    ASSERT_TRUE(submitted);
    EXPECT_EQ(submitted->first, 42);
    std::weak_ptr<TransportClientFactory> weakFactory = factory;
    std::weak_ptr<TransportClient> weakClient = client;
    factory.reset();
    client.reset();
    EXPECT_TRUE(weakFactory.expired());
    EXPECT_TRUE(weakClient.expired());
    if (outcome == Outcome::FailedAfterFactoryDestroyed) {
      submitted->second(false);
      receiver.expectClose(42, MS(800));
    } else {
      EXPECT_FALSE(receiver.hasConnection(MS(100)));
      receiver.expectClose(42);
      // A delayed failure after the replacement completed cannot resend.
      submitted->second(false);
    }
    EXPECT_FALSE(receiver.hasConnection(MS(1100)));
  }
}

namespace {
std::string compressBatch(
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

std::shared_ptr<LocalFallbackTransportClient> makeLocalBatchClient(
    const TemporaryShuffleFile& file,
    const std::vector<TestBatch>& batches) {
  const auto chunk = makeMultiBatchChunkBuffer(batches)->readToString();
  std::ofstream output(file.path(), std::ios::binary);
  output << chunk;
  output.close();
  EXPECT_TRUE(output);
  PbStreamHandler handler;
  handler.set_streamid(200);
  handler.set_numchunks(1);
  handler.set_fullpath(file.path());
  handler.add_chunkoffsets(0);
  handler.add_chunkoffsets(chunk.size());
  return std::make_shared<LocalFallbackTransportClient>(handler);
}
} // namespace

TEST(CelebornInputStreamRetryTest, rejectsBatchesOutsideFiniteMapRange) {
  for (int mapId : {0, 2}) {
    SCOPED_TRACE(mapId);
    auto conf = makeTestConf(true);
    conf->registerProperty(CelebornConf::kShuffleCompressionCodec, "LZ4");
    conf->registerProperty(
        CelebornConf::kClientReadLocalShuffleFileEnabled, "true");
    auto compressor = compress::Compressor::createCompressor(*conf);
    const TestBatch wrong{mapId, 0, 0, compressBatch(*compressor, "wrong")};
    const TestBatch expected{1, 0, 0, compressBatch(*compressor, "right")};
    TemporaryShuffleFile file;
    auto primary = makeLocalBatchClient(file, {wrong});
    primary->addFetchSuccess(makeMultiBatchChunkBuffer({wrong}));
    auto replica = std::make_shared<SequencedMockTransportClient>();
    replica->addFetchSuccess(makeMultiBatchChunkBuffer({expected}));
    auto factory = std::make_shared<SequencedMockClientFactory>(primary);
    factory->addClient(replica);
    auto location = makeLocationWithPeer();
    location->host = utils::getCelebornLocalHostName();
    auto excluded =
        std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
    StubShuffleClient owner(conf, excluded);
    CelebornInputStream stream(
        "shuffle",
        conf,
        factory,
        {location},
        {0, 0, 0},
        0,
        /*startMapIndex=*/1,
        /*endMapIndex=*/2,
        /*needCompression=*/true,
        excluded,
        &owner);

    uint8_t buffer[5];
    ASSERT_EQ(stream.read(buffer, 0, sizeof(buffer)), sizeof(buffer));
    EXPECT_EQ(std::string(buffer, buffer + sizeof(buffer)), "right");
    EXPECT_EQ(stream.read(buffer, 0, 1), -1);
    EXPECT_EQ(primary->fetchCalls(), 1);
    EXPECT_EQ(replica->fetchCalls(), 1);
    const auto& opens = primary->openStreamRequests();
    ASSERT_EQ(opens.size(), 2);
    EXPECT_TRUE(opens.front().readlocalshuffle());
    EXPECT_FALSE(opens.back().readlocalshuffle());
  }
}

TEST(CelebornInputStreamRetryTest, preservesNonRangeMapIndexSemantics) {
  for (const auto& [start, end] :
       {std::pair{1, INT_MAX}, std::pair{-1, -1}, std::pair{2, 1}}) {
    SCOPED_TRACE(testing::PrintToString(std::pair{start, end}));
    auto client = std::make_shared<SequencedMockTransportClient>();
    client->addFetchSuccess(makeChunkBuffer(0, 0, 0, "data"));
    auto factory = std::make_shared<SequencedMockClientFactory>(client);
    auto conf = makeTestConf(false);
    auto excluded =
        std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
    StubShuffleClient owner(conf, excluded);
    CelebornInputStream stream(
        "shuffle",
        conf,
        factory,
        {makeLocationWithoutPeer()},
        {0},
        0,
        start,
        end,
        /*needCompression=*/false,
        excluded,
        &owner);

    uint8_t buffer[4];
    ASSERT_EQ(stream.read(buffer, 0, sizeof(buffer)), sizeof(buffer));
    EXPECT_EQ(std::string(buffer, buffer + sizeof(buffer)), "data");
    EXPECT_EQ(stream.read(buffer, 0, 1), -1);
    EXPECT_EQ(client->fetchCalls(), 1);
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
    const std::string first(128, 'a');
    const std::string second(128, 'b');
    const auto compressedFirst = compressBatch(*compressor, first);
    const auto compressedSecond = compressBatch(*compressor, second);
    auto badChecksum = compressedSecond;
    badChecksum[headerLength - 1] ^= 1;
    auto shortPayload = compressedSecond;
    shortPayload.pop_back();
    auto badOriginalSize = compressedSecond;
    badOriginalSize[headerLength - 6] = 16;
    auto badRawSize = compressBatch(*compressor, "raw");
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
      auto client = makeLocalBatchClient(
          localFile, {{0, 0, 0, compressedFirst}, {0, 0, 1, corruptSecond}});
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

TEST(
    CelebornInputStreamRetryTest,
    validatesCompressedBoundaryBeforeSkippingBatch) {
  enum class Skip { StaleAttempt, Duplicate, PushFailed };
  for (const auto& [codec, headerLength] :
       {std::pair{"LZ4", compress::Lz4Trait::kHeaderLength},
        std::pair{"ZSTD", compress::ZstdTrait::kHeaderLength}}) {
    SCOPED_TRACE(codec);
    auto conf = makeTestConf(false);
    conf->registerProperty(CelebornConf::kShuffleCompressionCodec, codec);
    conf->registerProperty(
        CelebornConf::kClientReadLocalShuffleFileEnabled, "true");
    conf->registerProperty(
        CelebornConf::kClientAdaptiveOptimizeSkewedPartitionReadEnabled,
        "true");
    auto compressor = compress::Compressor::createCompressor(*conf);
    const TestBatch first{0, 0, 0, compressBatch(*compressor, "first")};
    const TestBatch winner{0, 0, 2, compressBatch(*compressor, "winner")};
    auto skippedPayload = compressBatch(*compressor, std::string(256, 'x'));
    // A correctly delimited skipped batch needs neither decompression nor a
    // checksum check. Corrupt its codec payload in both copies.
    std::fill(skippedPayload.begin() + headerLength, skippedPayload.end(), 0);
    skippedPayload[headerLength - 1] ^= 1;
    for (auto skip : {Skip::StaleAttempt, Skip::Duplicate, Skip::PushFailed}) {
      SCOPED_TRACE(testing::PrintToString(skip));
      auto location = makeLocalLocation();
      TestBatch skipped{
          0,
          skip == Skip::StaleAttempt ? 1 : 0,
          skip == Skip::Duplicate ? 0 : 1,
          skippedPayload};
      auto pushFailed = std::make_shared<PartitionPushFailedBatches>();
      if (skip == Skip::PushFailed) {
        (*pushFailed)[location->uniqueId()][utils::makeAttemptKey(0, 0)].insert(
            skipped.batchId);
      }

      // The outer size of the skipped batch swallows the entire winning batch.
      auto damaged = skipped;
      damaged.payload += makeMultiBatchChunkBuffer({winner})->readToString();
      TemporaryShuffleFile file;
      auto client = makeLocalBatchClient(file, {first, damaged});
      client->addFetchSuccess(
          makeMultiBatchChunkBuffer({first, skipped, winner}));
      auto factory = std::make_shared<SequencedMockClientFactory>(client);
      auto excluded =
          std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
      StubShuffleClient owner(conf, excluded);
      CelebornInputStream stream(
          "shuffle",
          conf,
          factory,
          {location},
          {0},
          0,
          /*startMapIndex=*/2,
          /*endMapIndex=*/1,
          true,
          excluded,
          &owner,
          pushFailed);

      uint8_t buf[11];
      ASSERT_EQ(stream.read(buf, 0, 5), 5);
      EXPECT_EQ(client->fetchCalls(), 0);
      ASSERT_EQ(stream.read(buf, 5, 6), 6);
      EXPECT_EQ(std::string(buf, buf + sizeof(buf)), "firstwinner");
      EXPECT_EQ(stream.read(buf, 0, 1), -1);
      EXPECT_EQ(client->fetchCalls(), 1);
    }
  }
}

TEST(
    CelebornInputStreamRetryTest,
    retriesReplicaAfterExcludedLocalBatchFailsDecode) {
  enum class ReadMode {
    ReplicatedLocal,
    NoPeer,
    SkewWithoutRange,
    NoRetry,
    Network
  };
  for (auto mode :
       {ReadMode::ReplicatedLocal,
        ReadMode::NoPeer,
        ReadMode::SkewWithoutRange,
        ReadMode::NoRetry,
        ReadMode::Network}) {
    SCOPED_TRACE(testing::PrintToString(mode));
    const bool local = mode != ReadMode::Network;
    const bool skew = mode == ReadMode::SkewWithoutRange;
    const bool hasPeer = mode != ReadMode::NoPeer;
    auto conf = makeTestConf(hasPeer && mode != ReadMode::NoRetry);
    conf->registerProperty(
        CelebornConf::kClientFetchMaxRetriesForEachReplica, "1");
    conf->registerProperty(CelebornConf::kShuffleCompressionCodec, "LZ4");
    conf->registerProperty(
        CelebornConf::kClientReadLocalShuffleFileEnabled,
        local ? "true" : "false");
    conf->registerProperty(
        CelebornConf::kClientAdaptiveOptimizeSkewedPartitionReadEnabled,
        skew ? "true" : "false");

    auto compressor = compress::Compressor::createCompressor(*conf);
    const TestBatch first{0, 0, 0, compressBatch(*compressor, "first")};
    const TestBatch second{0, 0, 1, compressBatch(*compressor, "next")};
    auto damaged = second;
    damaged.payload[compress::Lz4Trait::kHeaderLength - 1] ^= 1;
    TemporaryShuffleFile file;
    std::shared_ptr<SequencedMockTransportClient> primary;
    if (local) {
      primary = makeLocalBatchClient(file, {first, damaged});
    } else {
      primary = std::make_shared<SequencedMockTransportClient>();
      primary->addFetchSuccess(makeMultiBatchChunkBuffer({first, damaged}));
    }
    auto replica = std::make_shared<SequencedMockTransportClient>();
    replica->addFetchSuccess(makeMultiBatchChunkBuffer({first, second}));
    auto factory = std::make_shared<SequencedMockClientFactory>(primary);
    factory->addClient(replica);
    auto location =
        hasPeer ? makeLocationWithPeer() : makeLocationWithoutPeer();
    location->host = utils::getCelebornLocalHostName();
    auto excluded =
        std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
    StubShuffleClient owner(conf, excluded);
    CelebornInputStream stream(
        "shuffle",
        conf,
        factory,
        {location},
        {0},
        0,
        skew ? 2 : 0,
        1,
        true,
        excluded,
        &owner);

    uint8_t buffer[9];
    ASSERT_EQ(stream.read(buffer, 0, 5), 5);
    EXPECT_EQ(std::string(buffer, buffer + 5), "first");
    // Another read excludes the primary while this stream still has a chunk.
    excluded->set(
        location->hostAndFetchPort(),
        std::chrono::duration_cast<MS>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count());

    if (mode == ReadMode::ReplicatedLocal) {
      ASSERT_EQ(stream.read(buffer, 5, 4), 4);
      EXPECT_EQ(std::string(buffer, buffer + sizeof(buffer)), "firstnext");
      EXPECT_EQ(stream.read(buffer, 0, 1), -1);
      EXPECT_EQ(replica->fetchCalls(), 1);
      EXPECT_EQ(
          factory->hosts(),
          (std::vector<std::string>{
              location->host, location->getPeer()->host}));
    } else {
      EXPECT_THROW(stream.read(buffer, 5, 4), utils::CelebornException);
      EXPECT_EQ(replica->fetchCalls(), 0);
      EXPECT_EQ(factory->hosts(), std::vector<std::string>{location->host});
    }
    EXPECT_EQ(primary->fetchCalls(), local ? 0 : 1);
  }
}

namespace {
void expectReplicaWithoutWaitingForTcpReplayClose(bool invalidMapId) {
  // Serve reads from fixtures while using real Folly/Wangle socket writes
  // for stream cleanup.
  class ReplayDispatcher : public MessageDispatcher {
   public:
    ReplayDispatcher(
        RpcResponse local,
        std::unique_ptr<ReadOnlyByteBuffer> validChunk,
        std::unique_ptr<ReadOnlyByteBuffer> invalidChunk)
        : local_(std::move(local)),
          validChunk_(std::move(validChunk)),
          invalidChunk_(std::move(invalidChunk)) {}

    folly::Future<std::unique_ptr<Message>> sendRpcRequest(
        std::unique_ptr<Message> request) override {
      TransportMessage message(static_cast<RpcRequest&>(*request).body());
      EXPECT_EQ(message.type(), OPEN_STREAM);
      PbOpenStream open;
      EXPECT_TRUE(open.ParseFromString(message.payload()));
      return folly::makeFuture<std::unique_ptr<Message>>(
          std::make_unique<RpcResponse>(
              open.readlocalshuffle() ? local_ : makeStreamHandlerResponse(2)));
    }

    folly::Future<std::unique_ptr<Message>> sendFetchChunkRequest(
        const StreamChunkSlice& slice,
        std::unique_ptr<Message>) override {
      auto& chunk = slice.chunkIndex == 0 ? validChunk_ : invalidChunk_;
      return folly::makeFuture<std::unique_ptr<Message>>(
          std::make_unique<ChunkFetchSuccess>(slice, std::move(chunk)));
    }

   private:
    const RpcResponse local_;
    std::unique_ptr<ReadOnlyByteBuffer> validChunk_;
    std::unique_ptr<ReadOnlyByteBuffer> invalidChunk_;
  };

  auto conf = makeTestConf(true);
  conf->registerProperty(CelebornConf::kShuffleCompressionCodec, "LZ4");
  conf->registerProperty(
      CelebornConf::kClientReadLocalShuffleFileEnabled, "true");
  conf->registerProperty(CelebornConf::kClientFetchMaxReqsInFlight, "2");
  auto compressor = compress::Compressor::createCompressor(*conf);
  const TestBatch first{1, 0, 0, compressBatch(*compressor, "first")};
  const TestBatch middle{1, 0, 1, compressBatch(*compressor, "middle")};
  const TestBatch last{1, 0, 2, compressBatch(*compressor, "last")};
  auto damaged = last;
  damaged.payload[compress::Lz4Trait::kHeaderLength - 1] ^= 1;
  const TestBatch outOfRange{0, 0, last.batchId, last.payload};
  TemporaryShuffleFile file;
  const auto localBytes =
      makeMultiBatchChunkBuffer({first, damaged})->readToString();
  std::ofstream(file.path(), std::ios::binary) << localBytes;
  PbStreamHandler local;
  local.set_streamid(42);
  local.set_numchunks(1);
  local.set_fullpath(file.path());
  local.add_chunkoffsets(0);
  local.add_chunkoffsets(localBytes.size());
  TransportMessage localResponse(STREAM_HANDLER, local.SerializeAsString());

  StreamCloseReceiver primaryWorker;
  auto io = std::make_shared<folly::IOThreadPoolExecutor>(1);
  auto* loop = io->getEventBase();
  int sockets[2];
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
  folly::File peer(sockets[1], true);
  std::shared_ptr<TransportClient> primary;
  loop->runInEventBaseThreadAndWait([&] {
    auto bootstrap =
        std::make_unique<wangle::ClientBootstrap<SerializePipeline>>();
    bootstrap->group(io);
    bootstrap->pipelineFactory(std::make_shared<MessagePipelineFactory>());
    bootstrap->makePipeline(folly::AsyncSocket::newSocket(
        loop, folly::NetworkSocket::fromFd(sockets[0])));
    auto* pipeline = bootstrap->getPipeline();
    pipeline->transportActive();
    auto dispatcher = std::make_unique<ReplayDispatcher>(
        RpcResponse(0, localResponse.toReadOnlyByteBuffer()),
        makeMultiBatchChunkBuffer({first, middle}),
        makeMultiBatchChunkBuffer({invalidMapId ? outOfRange : damaged}));
    dispatcher->setPipeline(pipeline);
    primary = std::make_shared<TransportClient>(
        std::move(bootstrap),
        std::move(dispatcher),
        MS(1000),
        io,
        primaryWorker.address());
  });
  auto replica = std::make_shared<SequencedMockTransportClient>();
  replica->addFetchSuccess(makeMultiBatchChunkBuffer({first, middle, last}));
  // Once the factory hands out the primary, only the reader retains it.
  auto factory =
      std::make_shared<SequencedMockClientFactory>(std::move(primary));
  factory->addClient(replica);
  auto location = makeLocationWithPeer();
  location->host = utils::getCelebornLocalHostName();
  location->fetchPort = primaryWorker.address().getPort();
  auto excluded = std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
  StubShuffleClient owner(conf, excluded);
  CelebornInputStream stream(
      "shuffle",
      conf,
      factory,
      {location},
      {0, 0},
      0,
      1,
      2,
      true,
      excluded,
      &owner);

  uint8_t buffer[15]{};
  ASSERT_EQ(stream.read(buffer, 0, 5), 5);
  ASSERT_EQ(stream.read(buffer, 5, 6), 6);
  ASSERT_EQ(std::string(buffer, buffer + 11), "firstmiddle");

  // Both replay chunks are already prefetched. Pause the primary before the
  // reader encounters the invalid chunk and switches to the replica.
  folly::Baton<> paused;
  folly::Baton<> resume;
  std::future<int> result;
  auto unblock = folly::makeGuard([&] { resume.post(); });
  loop->runInEventBaseThreadAlwaysEnqueue([&] {
    paused.post();
    resume.wait();
  });
  ASSERT_TRUE(paused.try_wait_for(MS(1000)));
  result = std::async(
      std::launch::async, [&] { return stream.read(buffer, 11, 4); });
  ASSERT_EQ(result.wait_for(MS(1500)), std::future_status::ready);
  ASSERT_EQ(result.get(), 4);
  EXPECT_EQ(std::string(buffer, buffer + sizeof(buffer)), "firstmiddlelast");
  EXPECT_EQ(stream.read(buffer, 0, 1), -1);
  EXPECT_EQ(replica->fetchCalls(), 1);
  // The replacement connection closes the original TCP stream while its
  // original I/O thread is still paused. makeStreamHandlerResponse uses 100.
  primaryWorker.expectClose(100);
}
} // namespace

TEST(
    CelebornInputStreamRetryTest,
    retriesReplicaWithoutWaitingForTcpReplayClose) {
  expectReplicaWithoutWaitingForTcpReplayClose(/*invalidMapId=*/false);
}

TEST(
    CelebornInputStreamRetryTest,
    retriesReplicaWithoutWaitingForTcpReplayCloseOnInvalidMapId) {
  expectReplicaWithoutWaitingForTcpReplayClose(/*invalidMapId=*/true);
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
