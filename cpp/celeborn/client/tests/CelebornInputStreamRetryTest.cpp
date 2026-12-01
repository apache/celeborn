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

#include <glog/logging.h>
#include <gtest/gtest.h>
#include <unistd.h>
#include <cerrno>
#include <climits>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <system_error>

#include "celeborn/client/ShuffleClient.h"
#include "celeborn/client/reader/CelebornInputStream.h"
#include "celeborn/conf/CelebornConf.h"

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

// A TransportClient whose sendRpcRequestSync always returns a valid
// stream handler, and whose fetchChunkAsync walks through a pre-configured
// sequence of success/failure behaviors. Used to exercise the getNextChunk()
// retry loop independently of reader-creation failures.
class SequencedMockTransportClient : public TransportClient {
 public:
  explicit SequencedMockTransportClient(
      bool localPeer = false,
      std::unique_ptr<MessageDispatcher> dispatcher =
          std::make_unique<MessageDispatcher>())
      : TransportClient(nullptr, std::move(dispatcher), MS(100), localPeer),
        streamHandlerResponse_(makeStreamHandlerResponse()) {}

  RpcResponse sendRpcRequestSync(const RpcRequest& request, Timeout timeout)
      override {
    TransportMessage message(request.body());
    EXPECT_EQ(message.type(), OPEN_STREAM);
    PbOpenStream openStream;
    EXPECT_TRUE(openStream.ParseFromString(message.payload()));
    openStreamRequests_.push_back(std::move(openStream));
    return streamHandlerResponse_;
  }

  void sendRpcRequestWithoutResponse(const RpcRequest& request) override {
    TransportMessage message(request.body());
    EXPECT_EQ(message.type(), BUFFER_STREAM_END);
    PbBufferStreamEnd streamEnd;
    EXPECT_TRUE(streamEnd.ParseFromString(message.payload()));
    std::lock_guard<std::mutex> lock(closedStreamsMutex_);
    closedStreamIds_.push_back(streamEnd.streamid());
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

  size_t fetchCalls() const {
    return fetchCallIdx_;
  }

 private:
  RpcResponse streamHandlerResponse_;
  std::vector<FetchBehavior> fetchBehaviors_;
  std::vector<PbOpenStream> openStreamRequests_;
  std::mutex closedStreamsMutex_;
  std::vector<int64_t> closedStreamIds_;
  size_t fetchCallIdx_{0};
};

class LocalFallbackTransportClient : public SequencedMockTransportClient {
 public:
  explicit LocalFallbackTransportClient(const PbStreamHandler& localHandler)
      : SequencedMockTransportClient(/*localPeer=*/true),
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

  auto mockClient =
      std::make_shared<SequencedMockTransportClient>(/*localPeer=*/true);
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

  auto location = makeLocationWithoutPeer();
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
    auto mockClient = std::make_shared<SequencedMockTransportClient>(
        /*localPeer=*/!enableLocalRead);
    mockClient->addFetchSuccess(makeChunkBuffer(0, 0, 0, "remote"));
    auto factory = std::make_shared<SequencedMockClientFactory>(mockClient);
    auto conf = makeTestConf(false);
    auto location = makeLocationWithoutPeer();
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
                  StubShuffleClient& shuffleClient) {
    return CelebornInputStream(
        "test-shuffle-key",
        conf,
        std::make_shared<SequencedMockClientFactory>(client),
        {makeLocationWithoutPeer()},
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
  auto localClient =
      std::make_shared<SequencedMockTransportClient>(/*localPeer=*/true);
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
  auto remoteClient =
      std::make_shared<SequencedMockTransportClient>(/*localPeer=*/false);
  remoteClient->setStreamHandler(emptyHandler);
  { auto stream = open(remoteClient, secondClient); }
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

TEST(CelebornInputStreamRetryTest, selectsLocalReadByConnectedPeer) {
  auto local = makeLocationWithoutPeer();
  auto remote = makeLocationWithoutPeer();
  local->host = remote->host = "shuffle-worker.example.test";
  remote->id = 1;

  // The same advertised endpoint selected two different peers. Empty
  // partitions let us inspect both OpenStream requests without a file.
  auto localClient =
      std::make_shared<SequencedMockTransportClient>(/*localPeer=*/true);
  auto remoteClient =
      std::make_shared<SequencedMockTransportClient>(/*localPeer=*/false);
  PbStreamHandler emptyHandler;
  emptyHandler.set_numchunks(0);
  localClient->setStreamHandler(emptyHandler);
  remoteClient->setStreamHandler(emptyHandler);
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
        secondChunkFailure ? makeLocationWithPeer() : makeLocationWithoutPeer();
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
      auto nextClient =
          std::make_shared<SequencedMockTransportClient>(/*localPeer=*/true);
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

TEST(CelebornInputStreamRetryTest, reconnectsForNetworkFallback) {
  class TestDispatcher : public MessageDispatcher {
   public:
    bool isAvailable() override {
      return connected;
    }
    bool connected{true};
  };
  auto dispatcher = std::make_unique<TestDispatcher>();
  auto* connection = dispatcher.get();
  auto localClient = std::make_shared<SequencedMockTransportClient>(
      /*localPeer=*/true, std::move(dispatcher));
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
  localClient->setStreamHandler(handler);
  localClient->addFetchFailure("connection closed");

  auto factory = std::make_shared<SequencedMockClientFactory>(localClient);
  auto replacement =
      std::make_shared<SequencedMockTransportClient>(/*localPeer=*/true);
  replacement->addFetchSuccess(
      makeMultiBatchChunkBuffer({{0, 0, 0, "first"}, {0, 0, 1, "next"}}));
  factory->addClient(replacement);
  auto location = makeLocationWithoutPeer();
  auto conf = makeTestConf(/*replicateEnabled=*/false);
  conf->registerProperty(
      CelebornConf::kClientFetchMaxRetriesForEachReplica, "1");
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
  ASSERT_EQ(stream.read(buffer.data(), 0, 4), 4);
  EXPECT_EQ(std::string(buffer.begin(), buffer.begin() + 4), "next");
  EXPECT_EQ(stream.read(buffer.data(), 0, buffer.size()), -1);
  EXPECT_EQ(
      factory->hosts(),
      (std::vector<std::string>{location->host, location->host}));
  ASSERT_EQ(localClient->openStreamRequests().size(), 1);
  EXPECT_TRUE(localClient->openStreamRequests()[0].readlocalshuffle());
  EXPECT_EQ(localClient->fetchCalls(), 0);
  ASSERT_EQ(replacement->openStreamRequests().size(), 1);
  EXPECT_FALSE(replacement->openStreamRequests()[0].readlocalshuffle());
  EXPECT_EQ(replacement->fetchCalls(), 1);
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
