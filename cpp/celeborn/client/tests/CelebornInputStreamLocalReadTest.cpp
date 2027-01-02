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

#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>
#include <climits>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <string_view>

#include "celeborn/client/compress/Decompressor.h"
#include "celeborn/client/compress/Lz4Trait.h"
#include "celeborn/client/compress/ZstdTrait.h"
#include "celeborn/client/tests/CelebornInputStreamTestUtils.h"
#include "celeborn/network/internal/TransportClientAddress.h"

namespace celeborn::client::test {

TEST(CelebornInputStreamLocalReadTest, readsLocalFileUsingWorkerChunkOffsets) {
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

TEST(
    CelebornInputStreamLocalReadTest,
    usesRemoteFetchWhenLocalReadDoesNotApply) {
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
    CelebornInputStreamLocalReadTest,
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

TEST(CelebornInputStreamLocalReadTest, rejectsLoopbackAliasForLocalRead) {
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

TEST(CelebornInputStreamLocalReadTest, fallsBackToNetworkOnSameWorker) {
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

TEST(CelebornInputStreamLocalReadTest, rejectsBatchesOutsideFiniteMapRange) {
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

TEST(CelebornInputStreamLocalReadTest, preservesNonRangeMapIndexSemantics) {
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

TEST(CelebornInputStreamLocalReadTest, fallsBackAfterLocalBatchDecodeFailure) {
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
    CelebornInputStreamLocalReadTest,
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
    CelebornInputStreamLocalReadTest,
    retriesReplicaAfterLocalOpenFallbackFailsDecode) {
  auto conf = makeTestConf(true);
  conf->registerProperty(
      CelebornConf::kClientReadLocalShuffleFileEnabled, "true");
  conf->registerProperty(
      CelebornConf::kClientFetchMaxRetriesForEachReplica, "1");
  conf->registerProperty(CelebornConf::kShuffleCompressionCodec, "LZ4");
  auto compressor = compress::Compressor::createCompressor(*conf);
  const TestBatch first{0, 0, 0, compressBatch(*compressor, "first")};
  const TestBatch next{0, 0, 1, compressBatch(*compressor, "next")};
  auto damaged = next;
  damaged.payload[compress::Lz4Trait::kHeaderLength - 1] ^= 1;

  for (bool missingFile : {false, true}) {
    SCOPED_TRACE(missingFile ? "missing file" : "offset beyond EOF");
    TemporaryShuffleFile file;
    auto primary = makeLocalBatchClient(file, {first, damaged});
    if (missingFile) {
      ASSERT_TRUE(std::filesystem::remove(file.path()));
    } else {
      std::filesystem::resize_file(file.path(), 0);
    }
    primary->addFetchSuccess(makeMultiBatchChunkBuffer({first, damaged}));
    auto replica = std::make_shared<SequencedMockTransportClient>();
    replica->addFetchSuccess(makeMultiBatchChunkBuffer({first, next}));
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
        {0},
        0,
        0,
        1,
        true,
        excluded,
        &owner);

    const auto& opens = primary->openStreamRequests();
    ASSERT_EQ(opens.size(), 2);
    EXPECT_TRUE(opens.front().readlocalshuffle());
    EXPECT_FALSE(opens.back().readlocalshuffle());
    // TCP delivered the first batch before checking the second. The replica
    // must supply only the remaining bytes even though it replays both.
    uint8_t buffer[9];
    ASSERT_EQ(stream.read(buffer, 0, 5), 5);
    EXPECT_EQ(replica->fetchCalls(), 0);
    ASSERT_EQ(stream.read(buffer, 5, 4), 4);
    EXPECT_EQ(std::string(buffer, buffer + sizeof(buffer)), "firstnext");
    EXPECT_EQ(stream.read(buffer, 0, 1), -1);
    EXPECT_EQ(primary->fetchCalls(), 1);
    EXPECT_EQ(replica->fetchCalls(), 1);
  }
}

TEST(
    CelebornInputStreamLocalReadTest,
    retriesReplicaAfterExcludedLocalBatchFailsDecode) {
  enum class ReadMode {
    ReplicatedLocal,
    NoPeer,
    SkewWithoutRange,
    NoRetry,
    WorkerDisabled,
    Network
  };
  for (auto mode :
       {ReadMode::ReplicatedLocal,
        ReadMode::NoPeer,
        ReadMode::SkewWithoutRange,
        ReadMode::NoRetry,
        ReadMode::WorkerDisabled,
        ReadMode::Network}) {
    SCOPED_TRACE(testing::PrintToString(mode));
    const bool enabled = mode != ReadMode::Network;
    const bool local = enabled && mode != ReadMode::WorkerDisabled;
    const bool skew = mode == ReadMode::SkewWithoutRange;
    const bool hasPeer = mode != ReadMode::NoPeer;
    auto conf = makeTestConf(hasPeer && mode != ReadMode::NoRetry);
    conf->registerProperty(
        CelebornConf::kClientFetchMaxRetriesForEachReplica, "1");
    conf->registerProperty(CelebornConf::kShuffleCompressionCodec, "LZ4");
    conf->registerProperty(
        CelebornConf::kClientReadLocalShuffleFileEnabled,
        enabled ? "true" : "false");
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
    if (mode == ReadMode::WorkerDisabled) {
      // Another stream disabled local reads. This stream never fell back.
      owner.workersWithLocalOpenFailures()->insert(
          location->hostAndFetchPort());
    }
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

TEST(CelebornInputStreamLocalReadTest, keepsNetworkModeAfterTransientFailure) {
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

} // namespace celeborn::client::test
