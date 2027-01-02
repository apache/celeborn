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

#include <exception>
#include <memory>
#include <string>
#include <unordered_set>
#include <vector>

#include "celeborn/client/compress/Decompressor.h"
#include "celeborn/client/reader/PartitionReader.h"
#include "celeborn/conf/CelebornConf.h"
#include "celeborn/protocol/PushFailedBatches.h"
#include "celeborn/utils/CelebornUtils.h"

namespace celeborn {
namespace network {
class TransportClient;
class TransportClientFactory;
} // namespace network

namespace client {
class ShuffleClient;

class CelebornInputStream {
 public:
  using FetchExcludedWorkers = utils::ConcurrentHashMap<std::string, int64_t>;

  CelebornInputStream(
      const std::string& shuffleKey,
      const std::shared_ptr<const conf::CelebornConf>& conf,
      const std::shared_ptr<network::TransportClientFactory>& clientFactory,
      std::vector<std::shared_ptr<const protocol::PartitionLocation>>&&
          locations,
      const std::vector<int>& attempts,
      int attemptNumber,
      int startMapIndex,
      int endMapIndex,
      bool needCompression,
      const std::shared_ptr<FetchExcludedWorkers>& fetchExcludedWorkers,
      ShuffleClient* shuffleClient,
      // partitionUniqueId ("<id>-<epoch>") -> "<mapId>-<attemptId>" -> failed
      // batchIds, shared with the cached GetReducerFileGroupResponse.
      // Defaults to null (no read-side dedup).
      std::shared_ptr<const protocol::PartitionPushFailedBatches>
          pushFailedBatches = nullptr);

  ~CelebornInputStream();
  CelebornInputStream(CelebornInputStream&&) = default;
  CelebornInputStream& operator=(CelebornInputStream&&) = default;

  // Returns an empty, no-op stream whose read() immediately yields -1, for a
  // partition with no data.
  static std::unique_ptr<CelebornInputStream> empty();

  int read(uint8_t* buffer, size_t offset, size_t len);

 private:
  // The empty, no-op stream for empty(); members are zero/null-initialized.
  CelebornInputStream();

  bool fillBuffer();

  bool shouldSkipBatch(int mapId, int attemptId, int batchId);

  bool moveToNextChunk();

  std::unique_ptr<memory::ReadOnlyByteBuffer> getNextChunk();

  void retryFetchChunk(const std::exception& error);

  bool tryRecoverLocalRead(const std::exception& error);

  bool tryRecoverDecodeFailure(const std::exception& error);

  bool isLocalReadFallback(const protocol::PartitionLocation& location) const;

  void verifyChunk(const std::unique_ptr<memory::ReadOnlyByteBuffer>& chunk);

  void moveToNextReader();

  struct LocalReadFallback;
  std::shared_ptr<PartitionReader> createReaderWithRetry(
      const protocol::PartitionLocation& location,
      LocalReadFallback* fallback = nullptr);

  std::shared_ptr<PartitionReader> createReader(
      const protocol::PartitionLocation& location,
      std::shared_ptr<network::TransportClient> networkClient,
      LocalReadFallback* fallback);

  // Returns nullptr only if the connection retired before OpenStream.
  std::shared_ptr<PartitionReader> tryOpenReader(
      const protocol::PartitionLocation& location,
      std::shared_ptr<network::TransportClient> client,
      bool localReadCandidate);

  bool isExcluded(const protocol::PartitionLocation& location);

  std::shared_ptr<const protocol::PartitionLocation> nextReadableLocation();

  std::unordered_set<int>& getBatchRecord(int mapId);

  // True if (mapId, attemptId, batchId) was reported push-failed for this
  // partition location, i.e. a possible duplicate to skip while reading.
  bool isPushFailedBatch(
      const std::string& partitionUniqueId,
      int mapId,
      int attemptId,
      int batchId) const;

  void cleanupReader();

  // Transfer the pending close report when the stream moves. Replacing a
  // stream by move assignment also releases its previous read state.
  struct LocalReadReport {
    bool openedLocalReader{false};
    LocalReadReport() = default;
    LocalReadReport(LocalReadReport&& other) noexcept;
    LocalReadReport& operator=(LocalReadReport&& other) noexcept;
    void printIfLocalReaderOpened() const;
  } localReadReport_;

  std::string shuffleKey_;
  std::shared_ptr<const conf::CelebornConf> conf_;
  std::shared_ptr<network::TransportClientFactory> clientFactory_;
  std::string localReadHost_;
  std::vector<std::shared_ptr<const protocol::PartitionLocation>> locations_;
  std::vector<int> attempts_;
  int attemptNumber_;
  int startMapIndex_;
  int endMapIndex_;
  protocol::CompressionCodec compressionCodec_;
  std::unique_ptr<compress::Decompressor> decompressor_;
  std::vector<uint8_t> compressedBuf_;

  int currLocationIndex_;
  std::unique_ptr<memory::ReadOnlyByteBuffer> currChunk_;
  std::unique_ptr<memory::ReadOnlyByteBuffer> decompressedChunk_;
  size_t currBatchPos_;
  size_t currBatchSize_;
  std::shared_ptr<PartitionReader> currReader_;
  // After a local candidate, bound later OpenStream RPCs in this stream.
  bool useBoundedNetworkOpen_{false};
  // Only locations that failed a local open or read in this input stream.
  // A worker disabled by another stream does not need local replay recovery.
  std::unordered_set<std::string> localReadFailures_;
  std::vector<std::unique_ptr<std::unordered_set<int>>> batchRecords_;

  int fetchChunkRetryCnt_;
  int fetchChunkMaxRetry_;
  utils::Timeout retryWait_;
  std::shared_ptr<FetchExcludedWorkers> fetchExcludedWorkers_;
  std::shared_ptr<utils::ConcurrentHashSet<std::string>>
      workersWithLocalOpenFailures_;
  int64_t fetchExcludedWorkerExpireTimeoutMs_;
  bool readSkewPartitionWithoutMapRange_;
  // partitionUniqueId -> "<mapId>-<attemptId>" -> failed batchIds. May be
  // null when read-side dedup is not in play.
  std::shared_ptr<const protocol::PartitionPushFailedBatches>
      pushFailedBatches_;
  ShuffleClient* shuffleClient_;
};
} // namespace client
} // namespace celeborn
