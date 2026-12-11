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

#include "celeborn/client/reader/CelebornInputStream.h"
#include <folly/ScopeGuard.h>
#include <lz4.h>
#include <climits>
#include <optional>
#include <thread>
#include <unordered_set>
#include <utility>
#include "celeborn/client/ShuffleClient.h"
#include "celeborn/client/compress/Decompressor.h"
#include "celeborn/client/reader/LocalPartitionReader.h"
#include "celeborn/client/reader/WorkerPartitionReader.h"
#include "celeborn/utils/CelebornUtils.h"
#include "celeborn/utils/ProcessBase.h"

namespace celeborn {
namespace client {
namespace {
std::string localReadLocationKey(const protocol::PartitionLocation& location) {
  return location.hostAndFetchPort() + "/" + location.filename();
}
} // namespace

CelebornInputStream::LocalReadReport::LocalReadReport(
    LocalReadReport&& other) noexcept
    : openedLocalReader(std::exchange(other.openedLocalReader, false)) {}

CelebornInputStream::LocalReadReport&
CelebornInputStream::LocalReadReport::operator=(
    LocalReadReport&& other) noexcept {
  if (this != &other) {
    printIfLocalReaderOpened();
    openedLocalReader = std::exchange(other.openedLocalReader, false);
  }
  return *this;
}

void CelebornInputStream::LocalReadReport::printIfLocalReaderOpened() const {
  if (openedLocalReader) {
    ShuffleClient::printReadStats();
  }
}

CelebornInputStream::~CelebornInputStream() {
  localReadReport_.printIfLocalReaderOpened();
}

CelebornInputStream::CelebornInputStream(
    const std::string& shuffleKey,
    const std::shared_ptr<const conf::CelebornConf>& conf,
    const std::shared_ptr<network::TransportClientFactory>& clientFactory,
    std::vector<std::shared_ptr<const protocol::PartitionLocation>>&& locations,
    const std::vector<int>& attempts,
    int attemptNumber,
    int startMapIndex,
    int endMapIndex,
    bool needCompression,
    const std::shared_ptr<FetchExcludedWorkers>& fetchExcludedWorkers,
    ShuffleClient* shuffleClient,
    std::shared_ptr<const protocol::PartitionPushFailedBatches>
        pushFailedBatches)
    : shuffleKey_(shuffleKey),
      conf_(conf),
      clientFactory_(clientFactory),
      localReadHost_(
          conf_->clientReadLocalShuffleFileEnabled()
              ? utils::getCelebornLocalHostName()
              : std::string{}),
      locations_(std::move(locations)),
      attempts_(attempts),
      attemptNumber_(attemptNumber),
      startMapIndex_(startMapIndex),
      endMapIndex_(endMapIndex),
      currLocationIndex_(0),
      currBatchPos_(0),
      currBatchSize_(0),
      compressionCodec_(
          needCompression ? conf_->shuffleCompressionCodec()
                          : protocol::CompressionCodec::NONE),
      fetchChunkRetryCnt_(0),
      fetchChunkMaxRetry_(
          conf_->clientPushReplicateEnabled()
              ? conf_->clientFetchMaxRetriesForEachReplica() * 2
              : conf_->clientFetchMaxRetriesForEachReplica()),
      retryWait_(conf_->networkIoRetryWait()),
      fetchExcludedWorkers_(fetchExcludedWorkers),
      workersWithLocalOpenFailures_(
          shuffleClient ? shuffleClient->workersWithLocalOpenFailures()
                        : nullptr),
      fetchExcludedWorkerExpireTimeoutMs_(
          std::chrono::duration_cast<std::chrono::milliseconds>(
              conf_->clientFetchExcludedWorkerExpireTimeout())
              .count()),
      readSkewPartitionWithoutMapRange_(
          conf_->clientAdaptiveOptimizeSkewedPartitionReadEnabled() &&
          startMapIndex > endMapIndex),
      pushFailedBatches_(std::move(pushFailedBatches)),
      shuffleClient_(shuffleClient) {
  if (compressionCodec_ != protocol::CompressionCodec::NONE) {
    decompressor_ =
        compress::Decompressor::createDecompressor(compressionCodec_);
  }
  moveToNextReader();
}

CelebornInputStream::CelebornInputStream()
    : attemptNumber_(0),
      startMapIndex_(0),
      endMapIndex_(0),
      compressionCodec_(protocol::CompressionCodec::NONE),
      currLocationIndex_(0),
      currBatchPos_(0),
      currBatchSize_(0),
      fetchChunkRetryCnt_(0),
      fetchChunkMaxRetry_(0),
      retryWait_(utils::MS::zero()),
      fetchExcludedWorkerExpireTimeoutMs_(0),
      readSkewPartitionWithoutMapRange_(false),
      shuffleClient_(nullptr) {}

std::unique_ptr<CelebornInputStream> CelebornInputStream::empty() {
  // Private constructor: not reachable via make_unique.
  return std::unique_ptr<CelebornInputStream>(new CelebornInputStream());
}

int CelebornInputStream::read(uint8_t* buffer, size_t offset, size_t len) {
  CELEBORN_CHECK_NOT_NULL(buffer);
  uint8_t* buf = buffer + offset;
  if (len <= 0)
    return 0;

  size_t readBytes = 0;
  while (readBytes < len) {
    while (currBatchPos_ >= currBatchSize_) {
      if (!fillBuffer()) {
        return readBytes > 0 ? readBytes : -1;
      }
    }
    size_t batchRemainingSize = currBatchSize_ - currBatchPos_;
    size_t toReadBytes = std::min(len - readBytes, batchRemainingSize);
    CELEBORN_CHECK_GE(decompressedChunk_->remainingSize(), toReadBytes);
    auto size = decompressedChunk_->readToBuffer(&buf[readBytes], toReadBytes);
    CELEBORN_CHECK_EQ(toReadBytes, size);
    readBytes += toReadBytes;
    currBatchPos_ += toReadBytes;
  }
  return readBytes;
}

bool CelebornInputStream::fillBuffer() {
  if (!currChunk_) {
    return false;
  }

  bool hasData = false;
  while (currChunk_->remainingSize() > 0 || moveToNextChunk()) {
    CELEBORN_CHECK_GE(currChunk_->remainingSize(), 4 * 4);
    // TODO: in java this is UNSAFE and PLATFORM related. hand-crafted here,
    // might not be safe.
    int mapId = currChunk_->readLE<int>();
    int attemptId = currChunk_->readLE<int>();
    int batchId = currChunk_->readLE<int>();
    int size = currChunk_->readLE<int>();
    CELEBORN_CHECK_GE(currChunk_->remainingSize(), size);
    CELEBORN_CHECK_LT(mapId, attempts_.size());

    std::unique_ptr<memory::ReadOnlyByteBuffer> rawBatch;
    if (decompressor_) {
      if (size > compressedBuf_.size()) {
        compressedBuf_.resize(size);
      }
      currChunk_->readToBuffer(compressedBuf_.data(), size);
    } else {
      rawBatch = currChunk_->readToReadOnlyBuffer(size);
    }

    const bool skip = shouldSkipBatch(mapId, attemptId, batchId);
    if (decompressor_) {
      try {
        if (skip) {
          // An invalid outer length could also skip the following batch.
          compress::Decompressor::validatedCompressedSize(
              compressionCodec_, compressedBuf_.data(), size);
          continue;
        }
        const auto originalLength =
            compress::Decompressor::validatedOriginalLen(
                compressionCodec_, compressedBuf_.data(), size);
        auto decompressedBuf = folly::IOBuf::createCombined(originalLength);
        decompressedBuf->append(originalLength);
        currBatchSize_ = decompressor_->decompress(
            compressedBuf_.data(), decompressedBuf->writableData(), 0);
        decompressedChunk_ = memory::ByteBuffer::createReadOnly(
            std::move(decompressedBuf), false);
      } catch (const utils::CelebornException& e) {
        if (!tryRecoverLocalRead(e)) {
          const auto& location = currReader_->getLocation();
          if (!replayingLocalRead_ || readSkewPartitionWithoutMapRange_ ||
              fetchChunkMaxRetry_ - fetchChunkRetryCnt_ <= 1 ||
              !location.hasPeer() || isExcluded(*location.getPeer())) {
            throw;
          }
          // A TCP replay can read the same damaged file as the local reader.
          retryFetchChunk(e);
        }
        if (!moveToNextChunk()) {
          return false;
        }
        continue;
      }
    } else {
      if (skip) {
        continue;
      }
      currBatchSize_ = size;
      decompressedChunk_ = std::move(rawBatch);
    }
    // A failed decode can be replayed by the network reader.
    getBatchRecord(mapId).insert(batchId);
    currBatchPos_ = 0;
    hasData = true;
    break;
  }

  return hasData;
}

bool CelebornInputStream::moveToNextChunk() {
  currChunk_.reset();

  if (currReader_->hasNext()) {
    currChunk_ = getNextChunk();
    if (currChunk_) {
      return true;
    }
  }
  if (currLocationIndex_ < locations_.size()) {
    moveToNextReader();
    return currReader_ != nullptr;
  }
  cleanupReader();
  return false;
}

std::unique_ptr<memory::ReadOnlyByteBuffer>
CelebornInputStream::getNextChunk() {
  while (fetchChunkRetryCnt_ < fetchChunkMaxRetry_) {
    const bool excluded = isExcluded(currReader_->getLocation());
    try {
      if (excluded) {
        CELEBORN_FAIL(
            "Fetch data from excluded worker! {}",
            currReader_->getLocation().hostAndFetchPort());
      }
      if (!currReader_->hasNext()) {
        return nullptr;
      }
      auto chunk = currReader_->next();
      verifyChunk(chunk);
      return std::move(chunk);
    } catch (const std::exception& e) {
      if (!excluded && tryRecoverLocalRead(e)) {
        continue;
      }
      retryFetchChunk(e);
    }
  }

  CELEBORN_FAIL("Fetch chunk failed!");
}

void CelebornInputStream::retryFetchChunk(const std::exception& e) {
  auto failedLocation = currReader_->getLocation();
  const bool retryOnPeer =
      failedLocation.hasPeer() && !readSkewPartitionWithoutMapRange_;
  shuffleClient_->excludeFailedFetchLocation(
      failedLocation.hostAndFetchPort(), e);
  fetchChunkRetryCnt_++;
  if (replayingLocalRead_ && retryOnPeer &&
      fetchChunkRetryCnt_ < fetchChunkMaxRetry_) {
    // A failed TCP replay must release its old stream without delaying the
    // replica, regardless of where the read failure was detected.
    static_cast<WorkerPartitionReader&>(*currReader_).closeForReplicaRetry();
  }
  replayingLocalRead_ = false;
  currReader_ = nullptr;

  if (fetchChunkRetryCnt_ == fetchChunkMaxRetry_) {
    CELEBORN_FAIL(
        "Fetch chunk failed for {} times for location {}. Error: {}",
        fetchChunkRetryCnt_,
        failedLocation.hostAndFetchPort(),
        e.what());
  }

  if (retryOnPeer) {
    LOG(WARNING) << "Fetch chunk failed " << fetchChunkRetryCnt_ << "/"
                 << fetchChunkMaxRetry_ << " times for location "
                 << failedLocation.hostAndFetchPort()
                 << ", change to peer. Error: " << e.what();
    // fetchChunkRetryCnt_ % 2 == 0 means both replicas have been tried,
    // so sleep before next try.
    if (fetchChunkRetryCnt_ % 2 == 0) {
      std::this_thread::sleep_for(retryWait_);
    }
    currReader_ = createReaderWithRetry(*failedLocation.getPeer());
  } else {
    LOG(WARNING) << "Fetch chunk failed " << fetchChunkRetryCnt_ << "/"
                 << fetchChunkMaxRetry_ << " times for location "
                 << failedLocation.hostAndFetchPort()
                 << ". Error: " << e.what();
    std::this_thread::sleep_for(retryWait_);
    // TODO: Pass checkpoint metadata when supported to skip
    // already-read chunks, improving retry performance.
    currReader_ = createReaderWithRetry(failedLocation);
  }
}

struct CelebornInputStream::LocalReadFallback {
  const std::shared_ptr<network::TransportClient> originalClient;
  std::function<void(network::TransportClient*)> closeStream;

  bool canCloseOn(const network::TransportClient& client) const {
    const auto& peer = originalClient->peerAddress();
    return originalClient.get() == &client ||
        (peer && peer == client.peerAddress());
  }
};

bool CelebornInputStream::tryRecoverLocalRead(const std::exception& error) {
  auto client = currReader_->getClientForNetworkFallback();
  if (!client) {
    return false;
  }
  auto failedLocation = currReader_->getLocation();
  const bool excluded = isExcluded(failedLocation);
  if (excluded &&
      (!failedLocation.hasPeer() || readSkewPartitionWithoutMapRange_ ||
       fetchChunkMaxRetry_ - fetchChunkRetryCnt_ <= 1)) {
    return false;
  }

  networkOnlyLocations_.insert(localReadLocationKey(failedLocation));
  currChunk_.reset();
  if (excluded) {
    // A buffered local chunk can fail after another stream excludes its worker.
    retryFetchChunk(error);
    return true;
  }

  LOG(WARNING) << "Local shuffle read failed for "
               << failedLocation.hostAndFetchPort()
               << ", falling back to network reads: " << error.what();
  LocalReadFallback fallback{std::move(client), {}};
  if (auto streamId = currReader_->takeStreamIdForClose()) {
    fallback.closeStream = LocalPartitionReader::prepareStreamEnd(
        failedLocation, *streamId, fallback.originalClient->peerAddress());
  }
  currReader_.reset();
  SCOPE_EXIT {
    if (fallback.closeStream) {
      fallback.closeStream(nullptr);
    }
  };
  // TODO: Pass checkpoint metadata when reopening over the network to
  // avoid fetching batches already delivered by the local reader.
  currReader_ = createReaderWithRetry(failedLocation, &fallback);
  replayingLocalRead_ = localReadLocationKey(currReader_->getLocation()) ==
      localReadLocationKey(failedLocation);
  return true;
}

void CelebornInputStream::verifyChunk(
    const std::unique_ptr<memory::ReadOnlyByteBuffer>& chunk) {
  // Use the same range semantics as the Worker's OpenStream handler.
  const bool hasFiniteMapRange = endMapIndex_ != INT_MAX &&
      endMapIndex_ != -1 && endMapIndex_ >= startMapIndex_;
  auto data = chunk->clone();
  while (data->remainingSize() > 0) {
    CELEBORN_CHECK_GE(data->remainingSize(), 4 * 4);
    // TODO: in java this is UNSAFE and PLATFORM related. hand-crafted here,
    // might not be safe.
    int mapId = data->readLE<int>();
    int attemptId = data->readLE<int>();
    int batchId = data->readLE<int>();
    int size = data->readLE<int>();
    CELEBORN_CHECK_GE(data->remainingSize(), size);
    CELEBORN_CHECK_LT(mapId, attempts_.size());
    CELEBORN_CHECK(
        !hasFiniteMapRange || (mapId >= startMapIndex_ && mapId < endMapIndex_),
        "Map ID {} is outside the requested range [{}, {})",
        mapId,
        startMapIndex_,
        endMapIndex_);
    data->skip(size);
  }
}

void CelebornInputStream::moveToNextReader() {
  replayingLocalRead_ = false;
  useBoundedNetworkOpen_ = false;
  cleanupReader();
  auto location = nextReadableLocation();
  if (!location) {
    return;
  }
  fetchChunkRetryCnt_ = 0;
  currReader_ = createReaderWithRetry(*location);
  currLocationIndex_++;
  if (currReader_->hasNext()) {
    currChunk_ = getNextChunk();
    if (currChunk_) {
      return;
    }
  }
  moveToNextReader();
}

std::shared_ptr<PartitionReader> CelebornInputStream::createReaderWithRetry(
    const protocol::PartitionLocation& location,
    LocalReadFallback* fallback) {
  const protocol::PartitionLocation* currentLocation = &location;
  std::exception_ptr lastException;
  auto fallbackClient = fallback ? fallback->originalClient : nullptr;

  while (fetchChunkRetryCnt_ < fetchChunkMaxRetry_) {
    // The local reader's connection is valid only for the original location.
    auto networkClient = std::move(fallbackClient);
    // TODO (Investigate): When a location is already in the exclusion list, the
    // code throws and then retries/sleeps (especially in the no-peer branch).
    // Since isExcluded(*currentLocation) will keep returning true until the
    // exclusion expires, these retries are guaranteed to fail and just add
    // delay. Consider failing fast (no sleep/retry) or skipping to another
    // available location/peer when the current location is excluded.
    try {
      VLOG(1) << "Create reader for location " << currentLocation->host << ":"
              << currentLocation->fetchPort;
      if (isExcluded(*currentLocation)) {
        CELEBORN_FAIL(
            "Fetch data from excluded worker! {}",
            currentLocation->hostAndFetchPort());
      }
      const bool originalLocation = fallback &&
          localReadLocationKey(*currentLocation) ==
              localReadLocationKey(location);
      return createReader(
          *currentLocation,
          std::move(networkClient),
          originalLocation ? fallback : nullptr);
    } catch (const std::exception& e) {
      lastException = std::current_exception();
      shuffleClient_->excludeFailedFetchLocation(
          currentLocation->hostAndFetchPort(), e);
      fetchChunkRetryCnt_++;

      if (currentLocation->hasPeer() && !readSkewPartitionWithoutMapRange_) {
        if (fetchChunkRetryCnt_ % 2 == 0) {
          std::this_thread::sleep_for(retryWait_);
        }
        LOG(WARNING) << "CreatePartitionReader failed " << fetchChunkRetryCnt_
                     << "/" << fetchChunkMaxRetry_ << " times for location "
                     << currentLocation->hostAndFetchPort()
                     << ", change to peer. Error: " << e.what();
        // TODO: When stream handlers are supported, send BUFFER_STREAM_END
        // to close the active stream before switching to peer, matching the
        // Java CelebornInputStream behavior. Currently, the C++ client does
        // not have pre-opened stream handlers, so stream cleanup is handled
        // by WorkerPartitionReader's destructor.
        currentLocation = currentLocation->getPeer();
      } else {
        LOG(WARNING) << "CreatePartitionReader failed " << fetchChunkRetryCnt_
                     << "/" << fetchChunkMaxRetry_ << " times for location "
                     << currentLocation->hostAndFetchPort()
                     << ", retry the same location. Error: " << e.what();
        std::this_thread::sleep_for(retryWait_);
      }
    }
  }

  // Max retries exceeded, rethrow the last exception wrapped with context
  std::string errorMessage = "createPartitionReader failed after " +
      std::to_string(fetchChunkRetryCnt_) +
      " retries. Original location: " + location.hostAndFetchPort() +
      ", last attempted location: " + currentLocation->hostAndFetchPort();
  throw utils::CelebornRuntimeError(lastException, errorMessage, false);
}

std::shared_ptr<PartitionReader> CelebornInputStream::createReader(
    const protocol::PartitionLocation& location,
    std::shared_ptr<network::TransportClient> networkClient,
    LocalReadFallback* fallback) {
  switch (location.storageInfo->type) {
    case protocol::StorageInfo::HDD:
    case protocol::StorageInfo::SSD: {
      const bool localReadCandidate =
          !localReadHost_.empty() && location.host == localReadHost_;
      // Keep the deadline for TCP opens across this location's retry chain.
      useBoundedNetworkOpen_ = useBoundedNetworkOpen_ || localReadCandidate;
      auto connect = [&] {
        CELEBORN_CHECK_NOT_NULL(clientFactory_);
        auto client =
            clientFactory_->createClient(location.host, location.fetchPort);
        CELEBORN_CHECK_NOT_NULL(client);
        return client;
      };
      if (!networkClient || !networkClient->active()) {
        networkClient = connect();
      }
      if (fallback && fallback->closeStream) {
        auto closeStream = std::exchange(fallback->closeStream, {});
        if (fallback->canCloseOn(*networkClient) && networkClient->active()) {
          // Queue the close ahead of OpenStream on this connection.
          closeStream(networkClient.get());
        } else {
          closeStream(nullptr);
        }
      }
      auto openReader = [&]() -> std::shared_ptr<PartitionReader> {
        if (localReadCandidate) {
          auto locationKey = localReadLocationKey(location);
          if (networkOnlyLocations_.count(locationKey) == 0) {
            auto localReader = LocalPartitionReader::tryCreate(
                conf_,
                shuffleKey_,
                location,
                startMapIndex_,
                endMapIndex_,
                networkClient,
                workersWithLocalOpenFailures_.get());
            if (!localReader) {
              return nullptr;
            }
            if (*localReader) {
              localReadReport_.openedLocalReader = true;
              return std::move(*localReader);
            }
            networkOnlyLocations_.insert(std::move(locationKey));
          }
        }
        return WorkerPartitionReader::create(
            conf_,
            shuffleKey_,
            location,
            startMapIndex_,
            endMapIndex_,
            std::move(networkClient),
            /*skipIfInactiveBeforeOpen=*/useBoundedNetworkOpen_);
      };
      if (auto reader = openReader()) {
        return reader;
      }
      // The connection retired before OpenStream was submitted. Reselect once
      // within this read attempt and apply the same timeout to the new open.
      networkClient = connect();
      if (auto reader = openReader()) {
        return reader;
      }
      throw utils::CelebornRuntimeError(
          __FILE__,
          __LINE__,
          __FUNCTION__,
          /*expression=*/"",
          /*message=*/"Replacement connection closed before OpenStream",
          utils::error_source::kErrorSourceRuntime,
          utils::error_code::kInvalidState,
          /*isRetriable=*/true);
    }
    case protocol::StorageInfo::HDFS:
    default:
      // TODO: support DfsPartitionReader...
      CELEBORN_FAIL(
          "unsupported protocol::StorageInfo type " +
          std::to_string(location.storageInfo->type));
  }
}

std::shared_ptr<const protocol::PartitionLocation>
CelebornInputStream::nextReadableLocation() {
  if (currLocationIndex_ >= locations_.size()) {
    return nullptr;
  }
  return locations_[currLocationIndex_];
  // TODO: support skipLocation functionality...
  // TODO: the currLocationIndex_ management is a mess. might be
  // managed all within this function?
}

bool CelebornInputStream::shouldSkipBatch(
    int mapId,
    int attemptId,
    int batchId) {
  if (attemptId != attempts_[mapId]) {
    return true;
  }
  // A push-failed batch can be retried on another worker.
  if (readSkewPartitionWithoutMapRange_ && pushFailedBatches_ &&
      !pushFailedBatches_->empty() &&
      isPushFailedBatch(
          currReader_->getLocation().uniqueId(), mapId, attemptId, batchId)) {
    LOG(WARNING) << "Skip duplicated batch: mapId=" << mapId
                 << ", attemptId=" << attemptId << ", batchId=" << batchId
                 << ".";
    return true;
  }
  return getBatchRecord(mapId).count(batchId) > 0;
}

std::unordered_set<int>& CelebornInputStream::getBatchRecord(int mapId) {
  const auto requiredSize = static_cast<size_t>(mapId) + 1;
  if (batchRecords_.size() < requiredSize) {
    batchRecords_.resize(requiredSize);
  }
  if (!batchRecords_[mapId]) {
    batchRecords_[mapId] = std::make_unique<std::unordered_set<int>>();
  }
  return *batchRecords_[mapId];
}

bool CelebornInputStream::isPushFailedBatch(
    const std::string& partitionUniqueId,
    int mapId,
    int attemptId,
    int batchId) const {
  if (!pushFailedBatches_) {
    return false;
  }
  auto locationIt = pushFailedBatches_->find(partitionUniqueId);
  if (locationIt == pushFailedBatches_->end()) {
    return false;
  }
  auto attemptIt =
      locationIt->second.find(utils::makeAttemptKey(mapId, attemptId));
  return attemptIt != locationIt->second.end() &&
      attemptIt->second.count(batchId) > 0;
}

bool CelebornInputStream::isExcluded(
    const protocol::PartitionLocation& location) {
  auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
                 std::chrono::steady_clock::now().time_since_epoch())
                 .count();
  auto timestamp = fetchExcludedWorkers_->get(location.hostAndFetchPort());
  if (!timestamp.has_value()) {
    return false;
  }
  if (now - timestamp.value() > fetchExcludedWorkerExpireTimeoutMs_) {
    fetchExcludedWorkers_->erase(location.hostAndFetchPort());
    return false;
  }
  if (location.hasPeer()) {
    auto peerTimestamp =
        fetchExcludedWorkers_->get(location.getPeer()->hostAndFetchPort());
    // To avoid both replicate locations being excluded, if peer was added to
    // excluded list earlier, change to try peer.
    if (!peerTimestamp.has_value() ||
        peerTimestamp.value() < timestamp.value()) {
      return true;
    }
    return false;
  }
  return true;
}

void CelebornInputStream::cleanupReader() {
  currReader_ = nullptr;
}
} // namespace client
} // namespace celeborn
