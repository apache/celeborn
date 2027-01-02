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

#include <gtest/gtest.h>
#include <climits>
#include <system_error>

#include "celeborn/client/tests/CelebornInputStreamTestUtils.h"

namespace celeborn::client::test {
namespace {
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

} // namespace celeborn::client::test
