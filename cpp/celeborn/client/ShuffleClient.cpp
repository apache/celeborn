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

#include "celeborn/client/ShuffleClient.h"
#include <array>
#include <atomic>
#include <limits>

#include "celeborn/client/writer/PushDataCallback.h"
#include "celeborn/client/writer/PushMergedDataCallback.h"
#include "celeborn/utils/CelebornUtils.h"

namespace celeborn {
namespace client {
namespace {
std::atomic<uint64_t> localReaderCount{0};
std::atomic<uint64_t> networkReaderCount{0};
} // namespace

void ShuffleClient::recordLocalReader() {
  localReaderCount.fetch_add(1, std::memory_order_relaxed);
}

void ShuffleClient::recordNetworkReader() {
  networkReaderCount.fetch_add(1, std::memory_order_relaxed);
}

void ShuffleClient::printReadStats() {
  const auto local = localReaderCount.load(std::memory_order_relaxed);
  const auto total = local + networkReaderCount.load(std::memory_order_relaxed);
  const auto percent = total == 0 ? 0.0 : 100.0 * local / total;
  LOG(INFO) << fmt::format(
      "Shuffle readers opened in this process: local={}, total={}, local share={:.2f}%",
      local,
      total,
      percent);
}

ShuffleClientEndpoint::ShuffleClientEndpoint(
    const std::shared_ptr<const conf::CelebornConf>& conf)
    : conf_(conf),
      pushDataRetryPool_(std::make_shared<folly::IOThreadPoolExecutor>(
          conf_->clientPushRetryThreads(),
          std::make_shared<folly::NamedThreadFactory>(
              "client-pushdata-retrier"))),
      clientFactory_(std::make_shared<network::TransportClientFactory>(conf_)) {
}

std::shared_ptr<folly::IOThreadPoolExecutor>
ShuffleClientEndpoint::pushDataRetryPool() const {
  return pushDataRetryPool_;
}

std::shared_ptr<network::TransportClientFactory>
ShuffleClientEndpoint::clientFactory() const {
  return clientFactory_;
}

std::shared_ptr<ShuffleClientImpl> ShuffleClientImpl::create(
    const std::string& appUniqueId,
    const std::shared_ptr<const conf::CelebornConf>& conf,
    const ShuffleClientEndpoint& clientEndpoint) {
  return std::shared_ptr<ShuffleClientImpl>(
      new ShuffleClientImpl(appUniqueId, conf, clientEndpoint));
}

ShuffleClientImpl::ShuffleClientImpl(
    const std::string& appUniqueId,
    const std::shared_ptr<const conf::CelebornConf>& conf,
    const ShuffleClientEndpoint& clientEndpoint)
    : appUniqueId_(appUniqueId),
      conf_(conf),
      clientFactory_(clientEndpoint.clientFactory()),
      pushDataRetryPool_(clientEndpoint.pushDataRetryPool()),
      shuffleCompressionEnabled_(
          conf->shuffleCompressionCodec() != protocol::CompressionCodec::NONE),
      compressorFactory_(
          shuffleCompressionEnabled_
              ? std::function<std::unique_ptr<compress::Compressor>()>(
                    [conf]() {
                      return compress::Compressor::createCompressor(*conf);
                    })
              : std::function<std::unique_ptr<compress::Compressor>()>()),
      pushReplicateEnabled_(conf->clientPushReplicateEnabled()),
      fetchExcludeWorkerOnFailureEnabled_(
          conf->clientFetchExcludeWorkerOnFailureEnabled()),
      fetchExcludedWorkers_(std::make_shared<FetchExcludedWorkers>()),
      pushExcludeWorkerOnFailureEnabled_(
          conf->clientPushExcludeWorkerOnFailureEnabled()),
      dataPushFailureTrackingEnabled_(
          conf->clientAdaptiveOptimizeSkewedPartitionReadEnabled()) {
  CELEBORN_CHECK_NOT_NULL(clientFactory_);
  CELEBORN_CHECK_NOT_NULL(pushDataRetryPool_);
}

void ShuffleClientImpl::setupLifecycleManagerRef(std::string& host, int port) {
  auto managerClient = clientFactory_->createClient(host, port);
  {
    std::lock_guard<std::mutex> lock(mutex_);
    lifecycleManagerRef_ = std::make_shared<network::NettyRpcEndpointRef>(
        "LifecycleManagerEndpoint",
        "dummy",
        0,
        host,
        port,
        managerClient,
        *conf_);

    initReviveManagerLocked();
  }
}

void ShuffleClientImpl::setupLifecycleManagerRef(
    std::shared_ptr<network::NettyRpcEndpointRef>& lifecycleManagerRef) {
  std::lock_guard<std::mutex> lock(mutex_);
  lifecycleManagerRef_ = lifecycleManagerRef;

  initReviveManagerLocked();
}

std::shared_ptr<utils::ConcurrentHashMap<
    int,
    std::shared_ptr<const protocol::PartitionLocation>>>
ShuffleClientImpl::getPartitionLocation(
    int shuffleId,
    int numMappers,
    int numPartitions) {
  auto partitionLocationOptional = partitionLocationMaps_.get(shuffleId);
  if (partitionLocationOptional.has_value()) {
    return partitionLocationOptional.value();
  }

  registerShuffle(shuffleId, numMappers, numPartitions);

  partitionLocationOptional = partitionLocationMaps_.get(shuffleId);
  CELEBORN_CHECK(
      partitionLocationOptional.has_value(),
      "partitionLocation is empty because registerShuffle failed");
  auto partitionLocationMap = partitionLocationOptional.value();
  CELEBORN_CHECK_NOT_NULL(partitionLocationMap);
  return partitionLocationMap;
}

std::optional<ShuffleClientImpl::PreparedBatch> ShuffleClientImpl::prepareBatch(
    int shuffleId,
    int mapId,
    int attemptId,
    int partitionId,
    const uint8_t* data,
    size_t offset,
    size_t length,
    int numMappers,
    int numPartitions) {
  const auto mapKey = utils::makeMapKey(shuffleId, mapId, attemptId);
  if (checkMapperEnded(shuffleId, mapId, mapKey)) {
    return std::nullopt;
  }

  auto partitionLocationMap =
      getPartitionLocation(shuffleId, numMappers, numPartitions);
  CELEBORN_CHECK_NOT_NULL(partitionLocationMap);
  auto partitionLocationOptional = partitionLocationMap->get(partitionId);
  if (!partitionLocationOptional.has_value()) {
    if (!revive(
            shuffleId,
            mapId,
            attemptId,
            partitionId,
            -1,
            nullptr,
            protocol::StatusCode::PUSH_DATA_FAIL_NON_CRITICAL_CAUSE)) {
      CELEBORN_FAIL(fmt::format(
          "Revive for shuffleId {} partitionId {} failed.",
          shuffleId,
          partitionId));
    }
    partitionLocationOptional = partitionLocationMap->get(partitionId);
  }
  if (checkMapperEnded(shuffleId, mapId, mapKey)) {
    return std::nullopt;
  }

  CELEBORN_CHECK(partitionLocationOptional.has_value());
  auto partitionLocation = partitionLocationOptional.value();
  auto pushState = getPushState(mapKey);
  const int nextBatchId = pushState->nextBatchId();

  // Input size must fit in 32-bit int (compressor API and wire protocol).
  CELEBORN_CHECK(
      length <= static_cast<size_t>(std::numeric_limits<int>::max()),
      fmt::format(
          "Data length {} exceeds maximum supported size {}",
          length,
          std::numeric_limits<int>::max()));

  const uint8_t* dataToWrite = data + offset;
  int lengthToWrite = static_cast<int>(length);
  std::unique_ptr<uint8_t[]> compressedBuffer;
  if (shuffleCompressionEnabled_ && compressorFactory_) {
    // Create a new compressor instance for thread-safety.
    auto compressor = compressorFactory_();
    const size_t compressedCapacity =
        compressor->getDstCapacity(static_cast<int>(length));
    compressedBuffer = std::make_unique<uint8_t[]>(compressedCapacity);
    const size_t compressedSize = compressor->compress(
        dataToWrite, 0, static_cast<int>(length), compressedBuffer.get(), 0);
    CELEBORN_CHECK(
        compressedSize <= static_cast<size_t>(std::numeric_limits<int>::max()),
        fmt::format(
            "Compressed size {} exceeds maximum supported size {}",
            compressedSize,
            std::numeric_limits<int>::max()));
    lengthToWrite = static_cast<int>(compressedSize);
    dataToWrite = compressedBuffer.get();
  }

  // Framed batch size (header + payload) must fit in int.
  CELEBORN_CHECK_LE(
      lengthToWrite,
      std::numeric_limits<int>::max() - static_cast<int>(kBatchHeaderSize),
      "Batch bytes size {} + header {} would overflow int",
      lengthToWrite,
      kBatchHeaderSize);

  auto writeBuffer = memory::ByteBuffer::createWriteOnly(
      kBatchHeaderSize + static_cast<size_t>(lengthToWrite));
  // TODO: the java side uses Platform to write the data. We simply assume
  //  littleEndian here.
  writeBuffer->writeLE<int>(mapId);
  writeBuffer->writeLE<int>(attemptId);
  writeBuffer->writeLE<int>(nextBatchId);
  writeBuffer->writeLE<int>(lengthToWrite);
  writeBuffer->writeFromBuffer(
      dataToWrite, 0, static_cast<size_t>(lengthToWrite));

  return PreparedBatch{
      mapKey,
      partitionLocation,
      pushState,
      nextBatchId,
      memory::ByteBuffer::toReadOnly(std::move(writeBuffer))};
}

template <typename DoPush, typename LogContext>
void ShuffleClientImpl::pushWithFailureRouting(
    const protocol::PartitionLocation& location,
    network::RpcResponseCallback& callback,
    DoPush&& doPush,
    LogContext&& logContext) {
  if (auto excludeCause = getPushTargetWorkerExcludeCause(location)) {
    callback.onFailure(std::make_unique<std::runtime_error>(
        protocol::toString(*excludeCause)));
    return;
  }
  try {
    doPush();
  } catch (const std::exception& e) {
    LOG(ERROR) << "Exception raised while " << logContext() << ", errorMsg "
               << e.what() << ".";
    callback.onFailure(std::make_unique<std::runtime_error>(fmt::format(
        "{}: {}",
        protocol::toString(
            protocol::StatusCode::PUSH_DATA_CREATE_CONNECTION_FAIL_PRIMARY),
        e.what())));
  }
}

int ShuffleClientImpl::pushData(
    int shuffleId,
    int mapId,
    int attemptId,
    int partitionId,
    const uint8_t* data,
    size_t offset,
    size_t length,
    int numMappers,
    int numPartitions) {
  auto prepared = prepareBatch(
      shuffleId,
      mapId,
      attemptId,
      partitionId,
      data,
      offset,
      length,
      numMappers,
      numPartitions);
  if (!prepared.has_value()) {
    return 0;
  }
  auto mapKey = std::move(prepared->mapKey);
  auto partitionLocation = prepared->partitionLocation;
  auto pushState = prepared->pushState;
  const int nextBatchId = prepared->batchId;
  auto body = std::move(prepared->body);
  // prepareBatch validated that header + payload fits in int.
  const int batchBytesSize = static_cast<int>(body->remainingSize());

  auto hostAndPushPort = partitionLocation->hostAndPushPort();
  // Check limit.
  limitMaxInFlight(mapKey, *pushState, hostAndPushPort);
  // Add inFlight requests.
  pushState->addBatch(nextBatchId, batchBytesSize, hostAndPushPort);
  // Build pushData request.
  const auto shuffleKey = utils::makeShuffleKey(appUniqueId_, shuffleId);
  network::PushData pushData(
      network::Message::nextRequestId(),
      protocol::PartitionLocation::Mode::PRIMARY,
      shuffleKey,
      partitionLocation->uniqueId(),
      body->clone());
  // Build callback.
  auto pushDataCallback = PushDataCallback::create(
      shuffleId,
      mapId,
      attemptId,
      partitionId,
      numMappers,
      numPartitions,
      mapKey,
      nextBatchId,
      body->clone(),
      pushState,
      weak_from_this(),
      conf_->clientPushMaxReviveTimes(),
      partitionLocation);
  // Do push data.
  pushWithFailureRouting(
      *partitionLocation,
      *pushDataCallback,
      [&]() {
        auto client = clientFactory_->createClient(
            partitionLocation->host, partitionLocation->pushPort, partitionId);
        client->pushDataAsync(
            pushData, conf_->clientPushDataTimeout(), pushDataCallback);
      },
      [&]() {
        return fmt::format(
            "pushing data for shuffle {} map {} attempt {} partition {} "
            "batch {} location hostAndPushPort {}",
            shuffleId,
            mapId,
            attemptId,
            partitionId,
            nextBatchId,
            hostAndPushPort);
      });
  return batchBytesSize;
}

int ShuffleClientImpl::mergeData(
    int shuffleId,
    int mapId,
    int attemptId,
    int partitionId,
    const uint8_t* data,
    size_t offset,
    size_t length,
    int numMappers,
    int numPartitions) {
  auto prepared = prepareBatch(
      shuffleId,
      mapId,
      attemptId,
      partitionId,
      data,
      offset,
      length,
      numMappers,
      numPartitions);
  if (!prepared.has_value()) {
    return 0;
  }
  auto mapKey = std::move(prepared->mapKey);
  auto partitionLocation = prepared->partitionLocation;
  auto pushState = prepared->pushState;
  const int nextBatchId = prepared->batchId;
  auto body = std::move(prepared->body);
  // prepareBatch validated that header + payload fits in int.
  const int batchBytesSize = static_cast<int>(body->remainingSize());

  VLOG(1) << "Merge batch " << nextBatchId << ".";
  auto addressPairKey = genAddressPairKey(*partitionLocation);

  bool shouldPush = pushState->addBatchData(
      addressPairKey, partitionLocation, nextBatchId, std::move(body));

  if (shouldPush) {
    auto hostAndPushPort = partitionLocation->hostAndPushPort();
    // Throttle before flushing, like the Java client: the caller does it, not
    // doPushMergedData.
    limitMaxInFlight(mapKey, *pushState, hostAndPushPort);
    auto dataBatches = pushState->takeDataBatches(addressPairKey);
    if (dataBatches) {
      doPushMergedData(
          hostAndPushPort,
          shuffleId,
          mapId,
          attemptId,
          numMappers,
          numPartitions,
          mapKey,
          dataBatches->requireBatches(),
          pushState,
          conf_->clientPushMaxReviveTimes());
    }
  }

  return batchBytesSize;
}

void ShuffleClientImpl::pushMergedData(
    int shuffleId,
    int mapId,
    int attemptId) {
  const auto mapKey = utils::makeMapKey(shuffleId, mapId, attemptId);
  auto pushState = getPushState(mapKey);
  int pushBufferMaxSize = conf_->clientPushBufferMaxSize();

  auto& batchesMap = pushState->getBatchesMap();
  std::vector<std::string> keys;
  batchesMap.forEach(
      [&keys](const std::string& key, const std::shared_ptr<DataBatches>&) {
        keys.push_back(key);
      });

  for (const auto& addressPairKey : keys) {
    auto dataBatches = pushState->takeDataBatches(addressPairKey);
    if (!dataBatches) {
      continue;
    }
    while (dataBatches->getTotalSize() > 0) {
      auto batches = dataBatches->requireBatches(pushBufferMaxSize);
      if (batches.empty()) {
        break;
      }
      auto hostAndPushPort = batches.front().loc->hostAndPushPort();
      // Throttle on the initial push, like the Java client's pushMergedData
      // (not inside doPushMergedData).
      limitMaxInFlight(mapKey, *pushState, hostAndPushPort);
      doPushMergedData(
          hostAndPushPort,
          shuffleId,
          mapId,
          attemptId,
          0,
          0,
          mapKey,
          std::move(batches),
          pushState,
          conf_->clientPushMaxReviveTimes());
    }
  }
}

void ShuffleClientImpl::doPushMergedData(
    const std::string& hostAndPushPort,
    int shuffleId,
    int mapId,
    int attemptId,
    int numMappers,
    int numPartitions,
    const std::string& mapKey,
    std::vector<DataBatch> batches,
    std::shared_ptr<PushState> pushState,
    int remainReviveTimes) {
  if (batches.empty()) {
    return;
  }

  int groupedBatchId = pushState->nextBatchId();
  int groupedBatchBytesSize = 0;
  for (const auto& batch : batches) {
    CELEBORN_CHECK_LE(
        batch.body->size(),
        static_cast<size_t>(INT_MAX),
        "Batch body size {} exceeds INT_MAX",
        batch.body->size());
    int bodySize = static_cast<int>(batch.body->size());
    CELEBORN_CHECK_LE(
        bodySize,
        INT_MAX - groupedBatchBytesSize,
        "Grouped batch size would overflow: adding {} to {}",
        bodySize,
        groupedBatchBytesSize);
    groupedBatchBytesSize += bodySize;
  }

  // Not throttled here: callers throttle before the initial push (like Java).
  // The retry path (submitRetryPushMergedData) must not re-throttle, else a
  // limit timeout throws out of the retry pool instead of via pushState.
  pushState->addBatch(groupedBatchId, groupedBatchBytesSize, hostAndPushPort);

  const int numBatches = static_cast<int>(batches.size());
  std::vector<int> partitionIds(numBatches);
  std::vector<std::string> partitionUniqueIds(numBatches);
  std::vector<int32_t> offsets(numBatches);
  int currentSize = 0;

  // TODO: Each clone() + concat() copies data. Java avoids this with Netty's
  // zero-copy CompositeByteBuf. We need to build something like an IOBuf chain
  // directly (ex: via appendToChain) to eliminate the double-clone and O(n^2)
  // re-copy from repeated pairwise concat.
  std::vector<std::unique_ptr<memory::ReadOnlyByteBuffer>> bodyParts;
  for (int i = 0; i < numBatches; i++) {
    partitionIds[i] = batches[i].loc->id;
    partitionUniqueIds[i] = batches[i].loc->uniqueId();
    offsets[i] = currentSize;
    int bodySize = static_cast<int>(batches[i].body->size());
    CELEBORN_DCHECK_LE(bodySize, INT_MAX - currentSize);
    currentSize += bodySize;
    bodyParts.push_back(batches[i].body->clone());
  }

  // Concatenate all bodies
  std::unique_ptr<memory::ReadOnlyByteBuffer> mergedBody;
  if (bodyParts.size() == 1) {
    mergedBody = std::move(bodyParts[0]);
  } else {
    mergedBody = memory::ByteBuffer::concat(*bodyParts[0], *bodyParts[1]);
    for (size_t i = 2; i < bodyParts.size(); i++) {
      mergedBody = memory::ByteBuffer::concat(*mergedBody, *bodyParts[i]);
    }
  }

  auto shuffleKey = utils::makeShuffleKey(appUniqueId_, shuffleId);
  network::PushMergedData pushMergedData(
      network::Message::nextRequestId(),
      protocol::PartitionLocation::Mode::PRIMARY,
      shuffleKey,
      std::move(partitionUniqueIds),
      std::move(offsets),
      std::move(mergedBody));

  auto callback = PushMergedDataCallback::create(
      shuffleId,
      mapId,
      attemptId,
      numMappers,
      numPartitions,
      mapKey,
      hostAndPushPort,
      groupedBatchId,
      std::move(batches),
      std::move(partitionIds),
      pushState,
      weak_from_this(),
      remainReviveTimes);

  // Use the destination host and port from the first batch's location instead
  // of parsing hostAndPushPort, to correctly handle IPv6 and avoid parse
  // errors.
  const auto& firstLoc = *callback->batches().front().loc;
  const auto& host = firstLoc.host;
  auto port = static_cast<uint16_t>(firstLoc.pushPort);

  pushWithFailureRouting(
      firstLoc,
      *callback,
      [&]() {
        auto client = clientFactory_->createClient(host, port);
        client->pushMergedDataAsync(
            pushMergedData, conf_->clientPushDataTimeout(), callback);
      },
      [&]() {
        return fmt::format(
            "pushing merged data for shuffle {} map {} attempt {} "
            "groupedBatch {} location {}",
            shuffleId,
            mapId,
            attemptId,
            groupedBatchId,
            hostAndPushPort);
      });
}

void ShuffleClientImpl::submitRetryPushMergedData(
    int shuffleId,
    int mapId,
    int attemptId,
    int numMappers,
    int numPartitions,
    const std::string& mapKey,
    std::vector<DataBatch> batches,
    std::vector<std::shared_ptr<protocol::ReviveRequest>> reviveRequests,
    protocol::StatusCode cause,
    int oldGroupedBatchId,
    std::shared_ptr<PushState> pushState,
    int remainReviveTimes,
    long reviveResponseDueTimeMs) {
  addPushDataRetryTask([weakClient = weak_from_this(),
                        shuffleId,
                        mapId,
                        attemptId,
                        numMappers,
                        numPartitions,
                        mapKey,
                        batches = std::make_shared<std::vector<DataBatch>>(
                            std::move(batches)),
                        reviveRequests = std::make_shared<std::vector<
                            std::shared_ptr<protocol::ReviveRequest>>>(
                            std::move(reviveRequests)),
                        cause,
                        oldGroupedBatchId,
                        pushState,
                        remainReviveTimes,
                        reviveResponseDueTimeMs]() mutable {
    auto sharedClient = weakClient.lock();
    if (!sharedClient) {
      LOG(WARNING)
          << "ShuffleClientImpl has expired in submitRetryPushMergedData.";
      return;
    }

    // The old grouped batch was registered under the original location;
    // capture that key now, before the loop reassigns/moves batch.loc, so the
    // in-flight batch can be released later.
    CELEBORN_CHECK(!batches->empty());
    const auto oldHostAndPushPort = (*batches)[0].loc->hostAndPushPort();

    long reviveWaitTimeMs =
        reviveResponseDueTimeMs - utils::currentTimeMillis();
    long accumulatedTimeMs = 0;
    const long deltaMs = 50;

    // Wait for all revive requests to complete
    for (size_t i = 0; i < reviveRequests->size(); i++) {
      while ((*reviveRequests)[i]->reviveStatus.load() ==
                 protocol::StatusCode::REVIVE_INITIALIZED &&
             accumulatedTimeMs <= reviveWaitTimeMs) {
        std::this_thread::sleep_for(utils::MS(deltaMs));
        accumulatedTimeMs += deltaMs;
      }
    }

    // Group successful batches by new address pair
    std::unordered_map<std::string, std::vector<DataBatch>> newBatchesByAddress;
    std::vector<DataBatch> failedBatches;

    for (size_t i = 0; i < reviveRequests->size(); i++) {
      auto& request = (*reviveRequests)[i];
      auto& batch = (*batches)[i];

      if (sharedClient->mapperEnded(shuffleId, mapId)) {
        VLOG(1) << "Revive for push merged data success, but the mapper "
                   "already ended for shuffle "
                << shuffleId << " map " << mapId << " attempt " << attemptId
                << " partition " << request->partitionId << " groupedBatch "
                << oldGroupedBatchId << ".";
        continue;
      }

      if (request->reviveStatus.load() == protocol::StatusCode::SUCCESS) {
        auto locationMapOptional =
            sharedClient->partitionLocationMaps_.get(shuffleId);
        if (locationMapOptional.has_value()) {
          auto newLocOptional =
              locationMapOptional.value()->get(request->partitionId);
          if (newLocOptional.has_value()) {
            auto newLoc = newLocOptional.value();
            auto newAddressKey = ShuffleClientImpl::genAddressPairKey(*newLoc);
            batch.loc = newLoc;
            newBatchesByAddress[newAddressKey].push_back(std::move(batch));
            continue;
          }
        }
      }

      if (remainReviveTimes > 0) {
        failedBatches.push_back(std::move(batch));
      } else {
        // Terminal: annotate with the original cause and the revive status,
        // mirroring the Java client, then stop (do not push regrouped batches).
        auto errorMsg = fmt::format(
            "Revive failed while pushing merged data for shuffle {} map {} "
            "attempt {} partition {} groupedBatch {}, {} then revive but {}.",
            shuffleId,
            mapId,
            attemptId,
            request->partitionId,
            oldGroupedBatchId,
            protocol::toString(cause),
            protocol::toString(static_cast<protocol::StatusCode>(
                request->reviveStatus.load())));
        pushState->setException(std::make_unique<std::runtime_error>(errorMsg));
        return;
      }
    }

    // Push each regrouped batch set
    for (auto& [addressKey, newBatches] : newBatchesByAddress) {
      auto hostPort = newBatches.front().loc->hostAndPushPort();
      sharedClient->doPushMergedData(
          hostPort,
          shuffleId,
          mapId,
          attemptId,
          numMappers,
          numPartitions,
          mapKey,
          std::move(newBatches),
          pushState,
          remainReviveTimes);
    }

    if (failedBatches.empty()) {
      // All batches were re-pushed (under fresh groupedBatchIds) or dropped as
      // mapper-ended; release the old grouped batch unconditionally like the
      // Java client, else limitZeroInFlight at mapperEnd never reaches zero.
      pushState->removeBatch(oldGroupedBatchId, oldHostAndPushPort);
    } else {
      // Re-submit failed batches with new revive requests, carrying the
      // original failure cause (matching the Java client).
      std::vector<std::shared_ptr<protocol::ReviveRequest>> newReviveRequests;
      for (size_t i = 0; i < failedBatches.size(); i++) {
        auto reviveRequest = std::make_shared<protocol::ReviveRequest>(
            shuffleId,
            mapId,
            attemptId,
            failedBatches[i].loc->id,
            failedBatches[i].loc->epoch,
            failedBatches[i].loc,
            cause);
        sharedClient->addRequestToReviveManager(reviveRequest);
        newReviveRequests.push_back(reviveRequest);
      }

      long newDueTimeMs = utils::currentTimeMillis() +
          sharedClient->conf_
                  ->clientRpcRequestPartitionLocationRpcAskTimeout() /
              utils::MS(1);
      sharedClient->submitRetryPushMergedData(
          shuffleId,
          mapId,
          attemptId,
          numMappers,
          numPartitions,
          mapKey,
          std::move(failedBatches),
          std::move(newReviveRequests),
          cause,
          oldGroupedBatchId,
          pushState,
          remainReviveTimes - 1,
          newDueTimeMs);
    }
  });
}

std::string ShuffleClientImpl::genAddressPairKey(
    const protocol::PartitionLocation& loc) {
  if (loc.hasPeer()) {
    return loc.hostAndPushPort() + "," + loc.getPeer()->hostAndPushPort();
  }
  return loc.hostAndPushPort();
}

void ShuffleClientImpl::mapperEnd(
    int shuffleId,
    int mapId,
    int attemptId,
    int numMappers) {
  pushMergedData(shuffleId, mapId, attemptId);
  mapPartitionMapperEnd(shuffleId, mapId, attemptId, numMappers, -1);
}

void ShuffleClientImpl::mapPartitionMapperEnd(
    int shuffleId,
    int mapId,
    int attemptId,
    int numMappers,
    int partitionId) {
  auto mapKey = utils::makeMapKey(shuffleId, mapId, attemptId);
  auto pushState = getPushState(mapKey);

  try {
    limitZeroInFlight(mapKey, *pushState);

    protocol::MapperEnd mapperEnd{
        shuffleId, mapId, attemptId, numMappers, partitionId};
    if (dataPushFailureTrackingEnabled_) {
      // Move the batches out (no deep copy): the PushState is discarded
      // right after mapperEnd.
      mapperEnd.pushFailedBatches = pushState->takeFailedBatches();
    }
    auto mapperEndResponse =
        lifecycleManagerRef_
            ->askSync<protocol::MapperEnd, protocol::MapperEndResponse>(
                mapperEnd);
    if (mapperEndResponse->status != protocol::StatusCode::SUCCESS) {
      CELEBORN_FAIL(
          "MapperEnd failed. protocol::StatusCode " +
          std::to_string(mapperEndResponse->status));
    }
  } catch (std::exception& e) {
    LOG(ERROR) << "mapperEnd failed, error msg: " << e.what();
    pushStates_.erase(mapKey);
    CELEBORN_FAIL(e.what());
  }
  pushStates_.erase(mapKey);
}

void ShuffleClientImpl::cleanup(int shuffleId, int mapId, int attemptId) {
  auto mapKey = utils::makeMapKey(shuffleId, mapId, attemptId);
  auto pushStateOptional = pushStates_.erase(mapKey);
  if (pushStateOptional.has_value()) {
    auto pushState = pushStateOptional.value();
    pushState->setException(
        std::make_unique<std::runtime_error>(mapKey + "is cleaned up"));
  }
}

std::unique_ptr<CelebornInputStream> ShuffleClientImpl::readPartition(
    int shuffleId,
    int partitionId,
    int attemptNumber,
    int startMapIndex,
    int endMapIndex) {
  return ShuffleClientImpl::readPartition(
      shuffleId, partitionId, attemptNumber, startMapIndex, endMapIndex, true);
}

std::unique_ptr<CelebornInputStream> ShuffleClientImpl::readPartition(
    int shuffleId,
    int partitionId,
    int attemptNumber,
    int startMapIndex,
    int endMapIndex,
    bool needCompression) {
  const auto reducerFileGroupInfo = getReducerFileGroupInfo(shuffleId);
  CELEBORN_CHECK_NOT_NULL(reducerFileGroupInfo);
  std::vector<std::shared_ptr<const protocol::PartitionLocation>> locations;
  if (!reducerFileGroupInfo->fileGroups.empty() &&
      reducerFileGroupInfo->fileGroups.count(partitionId)) {
    locations = std::move(utils::toVector(
        reducerFileGroupInfo->fileGroups.find(partitionId)->second));
  }
  // No locations: return an empty stream instead of building a reader.
  if (locations.empty()) {
    LOG(WARNING) << "Shuffle data is empty for shuffle " << shuffleId
                 << " partition " << partitionId << ".";
    return CelebornInputStream::empty();
  }
  std::string shuffleKey = utils::makeShuffleKey(appUniqueId_, shuffleId);
  return std::make_unique<CelebornInputStream>(
      shuffleKey,
      conf_,
      clientFactory_,
      std::move(locations),
      reducerFileGroupInfo->attempts,
      attemptNumber,
      startMapIndex,
      endMapIndex,
      needCompression,
      fetchExcludedWorkers_,
      this,
      // Aliasing shared_ptr: points at the cached response's pushFailedBatches
      // without deep-copying the (potentially large) map per partition read.
      std::shared_ptr<const protocol::PartitionPushFailedBatches>(
          reducerFileGroupInfo, &reducerFileGroupInfo->pushFailedBatches));
}

void ShuffleClientImpl::excludeFailedFetchLocation(
    const std::string& hostAndFetchPort,
    const std::exception& e) {
  if (pushReplicateEnabled_ && fetchExcludeWorkerOnFailureEnabled_ &&
      utils::isCriticalCauseForFetch(e)) {
    auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
                   std::chrono::steady_clock::now().time_since_epoch())
                   .count();
    fetchExcludedWorkers_->set(hostAndFetchPort, now);
  }
}

void ShuffleClientImpl::updateReducerFileGroup(int shuffleId) {
  CELEBORN_CHECK(
      lifecycleManagerRef_, "lifecycleManagerRef_ is not initialized");
  // Send the query request to lifecycleManager.
  auto reducerFileGroupInfo = lifecycleManagerRef_->askSync<
      protocol::GetReducerFileGroup,
      protocol::GetReducerFileGroupResponse>(
      protocol::GetReducerFileGroup{shuffleId},
      conf_->clientRpcGetReducerFileGroupRpcAskTimeout());

  switch (reducerFileGroupInfo->status) {
    case protocol::SUCCESS: {
      VLOG(1) << "success to get reducerFileGroupInfo, shuffleId " << shuffleId;
      reducerFileGroupInfos_.set(
          shuffleId,
          std::shared_ptr<protocol::GetReducerFileGroupResponse>(
              reducerFileGroupInfo.release()));
      return;
    }
    case protocol::SHUFFLE_NOT_REGISTERED: {
      // We cannot treat this as a failure. It indicates this is an empty
      // shuffle.
      LOG(WARNING) << "shuffleId " << shuffleId
                   << " is not registered when get reducerFileGroupInfo";
      reducerFileGroupInfos_.set(
          shuffleId,
          std::shared_ptr<protocol::GetReducerFileGroupResponse>(
              reducerFileGroupInfo.release()));
      return;
    }
    case protocol::STAGE_END_TIME_OUT:
    case protocol::SHUFFLE_DATA_LOST: {
      LOG(ERROR) << "shuffleId " << shuffleId
                 << " failed getReducerFileGroupInfo with code "
                 << reducerFileGroupInfo->status;
      CELEBORN_FAIL("failed protocol::GetReducerFileGroupResponse code");
    }
    default: {
      CELEBORN_FAIL("undefined protocol::GetReducerFileGroupResponse code");
    }
  }
}

bool ShuffleClientImpl::cleanupShuffle(int shuffleId) {
  std::lock_guard<std::mutex> lock(mutex_);
  reducerFileGroupInfos_.erase(shuffleId);
  return true;
}

void ShuffleClientImpl::shutdown() {
  // Worker exclusion is client-wide, not per-shuffle: entries are dropped by a
  // successful revive or fresh assignment, and only wholesale here (like Java).
  // Pools/managers are freed by the destructor (RAII).
  pushExcludedWorkers_.clear();
  fetchExcludedWorkers_->clear();
}

std::shared_ptr<PushState> ShuffleClientImpl::getPushState(
    const std::string& mapKey) {
  return pushStates_.computeIfAbsent(
      mapKey, [&]() { return std::make_shared<PushState>(*conf_); });
}

void ShuffleClientImpl::initReviveManagerLocked() {
  if (!reviveManager_) {
    std::string uniqueName = appUniqueId_;
    uniqueName += std::to_string(utils::currentTimeNanos());
    reviveManager_ =
        ReviveManager::create(uniqueName, *conf_, weak_from_this());
  }
}

void ShuffleClientImpl::registerShuffle(
    int shuffleId,
    int numMappers,
    int numPartitions) {
  auto shuffleMutex = shuffleMutexes_.computeIfAbsent(
      shuffleId, []() { return std::make_shared<std::mutex>(); });
  // RegisterShuffle might be issued concurrently, we only allow one issue
  // for each shuffleId.
  std::lock_guard<std::mutex> lock(*shuffleMutex);
  if (partitionLocationMaps_.containsKey(shuffleId)) {
    return;
  }
  CELEBORN_CHECK(
      lifecycleManagerRef_, "lifecycleManagerRef_ is not initialized");
  const int maxRetries = conf_->clientRegisterShuffleMaxRetries();
  int numRetries = 1;
  for (; numRetries <= maxRetries; numRetries++) {
    try {
      // Send the query request to lifecycleManager.
      auto registerShuffleResponse = lifecycleManagerRef_->askSync<
          protocol::RegisterShuffle,
          protocol::RegisterShuffleResponse>(
          protocol::RegisterShuffle{shuffleId, numMappers, numPartitions},
          conf_->clientRpcRegisterShuffleRpcAskTimeout());

      switch (registerShuffleResponse->status) {
        case protocol::StatusCode::SUCCESS: {
          VLOG(1) << "success to registerShuffle, shuffleId " << shuffleId
                  << " numMappers " << numMappers << " numPartitions "
                  << numPartitions;
          auto partitionLocationMap = std::make_shared<utils::ConcurrentHashMap<
              int,
              std::shared_ptr<const protocol::PartitionLocation>>>();
          auto& partitionLocations =
              registerShuffleResponse->partitionLocations;
          for (auto i = 0; i < partitionLocations.size(); i++) {
            auto id = partitionLocations[i]->id;
            // The master just assigned these workers, so lift any stale push
            // exclusion on them (or their peers), like the Java client.
            if (pushExcludeWorkerOnFailureEnabled_) {
              auto& location = *partitionLocations[i];
              pushExcludedWorkers_.erase(location.hostAndPushPort());
              if (location.hasPeer()) {
                pushExcludedWorkers_.erase(
                    location.getPeer()->hostAndPushPort());
              }
            }
            partitionLocationMap->set(id, std::move(partitionLocations[i]));
          }
          partitionLocationMaps_.set(
              shuffleId, std::move(partitionLocationMap));
          return;
        }
        default: {
          LOG(ERROR)
              << "LifecycleManager request slots return protocol::StatusCode "
              << registerShuffleResponse->status << " , shuffleId " << shuffleId
              << " numMappers " << numMappers << " numPartitions "
              << numPartitions << " , retry again, remain retry times "
              << maxRetries - numRetries;
        }
      }
    } catch (std::exception& e) {
      CELEBORN_FAIL(fmt::format(
          "registerShuffle encounters error after {} tries, "
          "shuffleId {} numMappers {} numPartitions {}, errorMsg: {}",
          numRetries,
          shuffleId,
          numMappers,
          numPartitions,
          e.what()));
      break;
    }
    std::this_thread::sleep_for(conf_->clientRegisterShuffleRetryWait());
  }
  partitionLocationMaps_.set(shuffleId, nullptr);
  CELEBORN_FAIL(fmt::format(
      "registerShuffle failed after {} tries, "
      "shuffleId {} numMappers {} numPartitions {}",
      maxRetries,
      shuffleId,
      numMappers,
      numPartitions));
}

void ShuffleClientImpl::submitRetryPushData(
    int shuffleId,
    std::unique_ptr<memory::ReadOnlyByteBuffer> body,
    int batchId,
    std::shared_ptr<PushDataCallback> pushDataCallback,
    std::shared_ptr<PushState> pushState,
    PtrReviveRequest request,
    int remainReviveTimes,
    long dueTimeMs) {
  long reviveWaitTimeMs = dueTimeMs - utils::currentTimeMillis();
  long accumulatedTimeMs = 0;
  const long deltaMs = 50;
  while (request->reviveStatus.load() ==
             protocol::StatusCode::REVIVE_INITIALIZED &&
         accumulatedTimeMs <= reviveWaitTimeMs) {
    std::this_thread::sleep_for(utils::MS(deltaMs));
    accumulatedTimeMs += deltaMs;
  }
  if (mapperEnded(shuffleId, request->mapId)) {
    if (request->loc) {
      VLOG(1) << "Revive for push data success, but the mapper already ended "
                 "for shuffle "
              << shuffleId << " map " << request->mapId << " attempt "
              << request->attemptId << " partition " << request->partitionId
              << " batch " << batchId << " location hostAndPushPort "
              << request->loc->hostAndPushPort() << ".";
      pushState->removeBatch(batchId, request->loc->hostAndPushPort());
    } else {
      VLOG(1) << "Revive for push data success, but the mapper already ended "
                 "for shuffle "
              << shuffleId << " map " << request->mapId << " attempt "
              << request->attemptId << " partition " << request->partitionId
              << " batch " << batchId << " no location available.";
    }
    return;
  }
  if (request->reviveStatus.load() != protocol::StatusCode::SUCCESS) {
    auto reviveStatus =
        static_cast<protocol::StatusCode>(request->reviveStatus.load());
    pushDataCallback->onFailure(
        std::make_unique<std::runtime_error>(fmt::format(
            "{} then revive but {}, revive status {}({}), old location: {}",
            protocol::toString(request->cause),
            protocol::toString(protocol::StatusCode::REVIVE_FAILED),
            request->reviveStatus.load(),
            protocol::toString(reviveStatus),
            request->loc ? request->loc->hostAndPushPort() : "null")));
    return;
  }
  auto locationMapOptional = partitionLocationMaps_.get(shuffleId);
  CELEBORN_CHECK(locationMapOptional.has_value());
  auto newLocationOptional =
      locationMapOptional.value()->get(request->partitionId);
  CELEBORN_CHECK(newLocationOptional.has_value());
  auto newLocation = newLocationOptional.value();
  LOG(INFO) << "Revive for push data success, new location for shuffle "
            << shuffleId << " map " << request->mapId << " attempt "
            << request->attemptId << " partition " << request->partitionId
            << " batch " << batchId << " is location hostAndPushPort "
            << newLocation->hostAndPushPort() << ".";
  pushDataCallback->updateLatestLocation(newLocation);

  // If the revived location targets an excluded worker, fail immediately; the
  // callback's failure path will revive/retry again.
  pushWithFailureRouting(
      *newLocation,
      *pushDataCallback,
      [&]() {
        CELEBORN_CHECK_GT(remainReviveTimes, 0, "no remainReviveTime left");
        network::PushData pushData(
            network::Message::nextRequestId(),
            protocol::PartitionLocation::Mode::PRIMARY,
            utils::makeShuffleKey(appUniqueId_, shuffleId),
            newLocation->uniqueId(),
            std::move(body));
        auto client = clientFactory_->createClient(
            newLocation->host, newLocation->pushPort, request->partitionId);
        client->pushDataAsync(
            pushData, conf_->clientPushDataTimeout(), pushDataCallback);
      },
      [&]() {
        return fmt::format(
            "retrying push data for shuffle {} map {} attempt {} partition {} "
            "batch {} location hostAndPushPort {}",
            shuffleId,
            request->mapId,
            request->attemptId,
            request->partitionId,
            batchId,
            newLocation->hostAndPushPort());
      });
}

bool ShuffleClientImpl::checkMapperEnded(
    int shuffleId,
    int mapId,
    const std::string& mapKey) {
  if (mapperEnded(shuffleId, mapId)) {
    VLOG(1) << "Mapper already ended for shuffle " << shuffleId << " map "
            << mapId;
    if (auto pushStateOptional = pushStates_.get(mapKey);
        pushStateOptional.has_value()) {
      auto pushState = pushStateOptional.value();
      pushState->cleanup();
    }
    return true;
  }
  return false;
}

bool ShuffleClientImpl::mapperEnded(int shuffleId, int mapId) {
  if (auto mapperEndSetOptional = mapperEndSets_.get(shuffleId);
      mapperEndSetOptional.has_value() &&
      mapperEndSetOptional.value()->contains(mapId)) {
    return true;
  }
  if (stageEnded(shuffleId)) {
    return true;
  }
  return false;
}

bool ShuffleClientImpl::stageEnded(int shuffleId) {
  return stageEndShuffleSet_.contains(shuffleId);
}

void ShuffleClientImpl::addRequestToReviveManager(
    std::shared_ptr<protocol::ReviveRequest> reviveRequest) {
  excludeWorkerByCause(reviveRequest->cause, reviveRequest->loc);
  reviveManager_->addRequest(std::move(reviveRequest));
}

std::optional<std::unordered_map<int, int>> ShuffleClientImpl::reviveBatch(
    int shuffleId,
    const std::unordered_set<int>& mapIds,
    const std::unordered_map<int, PtrReviveRequest>& requests) {
  std::unordered_map<int, int> result;
  auto partitionLocationMap = partitionLocationMaps_.get(shuffleId).value();
  std::unordered_map<int, std::shared_ptr<const protocol::PartitionLocation>>
      oldLocationMap;
  protocol::Revive revive;
  revive.shuffleId = shuffleId;
  revive.mapIds.insert(mapIds.begin(), mapIds.end());
  for (auto& [partitionId, request] : requests) {
    oldLocationMap[request->partitionId] = request->loc;
    revive.reviveRequests.insert(request);
  }
  try {
    auto response =
        lifecycleManagerRef_
            ->askSync<protocol::Revive, protocol::ChangeLocationResponse>(
                revive,
                conf_->clientRpcRequestPartitionLocationRpcAskTimeout());
    auto mapperEndSet = mapperEndSets_.computeIfAbsent(shuffleId, []() {
      return std::make_shared<utils::ConcurrentHashSet<int>>();
    });
    for (auto endedMapId : response->endedMapIds) {
      mapperEndSet->insert(endedMapId);
    }
    for (auto& partitionInfo : response->partitionInfos) {
      // Mirror Java reviveBatch: clear the old location's push exclusion for
      // every revive status, not only SUCCESS.
      if (pushExcludeWorkerOnFailureEnabled_) {
        if (auto oldIter = oldLocationMap.find(partitionInfo.partitionId);
            oldIter != oldLocationMap.end() && oldIter->second) {
          pushExcludedWorkers_.erase(oldIter->second->hostAndPushPort());
        }
      }
      switch (partitionInfo.status) {
        case protocol::StatusCode::SUCCESS: {
          partitionLocationMap->set(
              partitionInfo.partitionId, partitionInfo.partition);
          // Also clear exclusion on the new location and its peer.
          if (pushExcludeWorkerOnFailureEnabled_ && partitionInfo.partition) {
            pushExcludedWorkers_.erase(
                partitionInfo.partition->hostAndPushPort());
            if (partitionInfo.partition->hasPeer()) {
              pushExcludedWorkers_.erase(
                  partitionInfo.partition->getPeer()->hostAndPushPort());
            }
          }
          break;
        }
        case protocol::StatusCode::STAGE_ENDED: {
          stageEndShuffleSet_.insert(shuffleId);
          return {std::move(result)};
        }
        case protocol::StatusCode::SHUFFLE_NOT_REGISTERED: {
          LOG(ERROR) << "shuffleId " << shuffleId << " not registered!";
          return std::nullopt;
        }
        default: {
          // noop
        }
      }
      result[partitionInfo.partitionId] = partitionInfo.status;
    }
    return {std::move(result)};
  } catch (std::exception& e) {
    LOG(ERROR) << "reviveBatch failed: " << e.what();
    return std::nullopt;
  }
}

bool ShuffleClientImpl::revive(
    int shuffleId,
    int mapId,
    int attemptId,
    int partitionId,
    int epoch,
    std::shared_ptr<const protocol::PartitionLocation> oldLocation,
    protocol::StatusCode cause) {
  auto request = std::make_shared<protocol::ReviveRequest>(
      shuffleId, mapId, attemptId, partitionId, epoch, oldLocation, cause);
  auto resultOptional =
      reviveBatch(shuffleId, {mapId}, {{partitionId, request}});
  if (mapperEnded(shuffleId, mapId)) {
    VLOG(1) << "Revive success, but the mapper ended for shuffle " << shuffleId
            << " map " << mapId << " attempt " << attemptId << " partition"
            << partitionId << ", just return true(Assume revive successfully).";
    return true;
  }
  if (resultOptional.has_value()) {
    auto result = resultOptional.value();
    return result.find(partitionId) != result.end() &&
        result[partitionId] == protocol::StatusCode::SUCCESS;
  }
  return false;
}

namespace {
// Mirrors org.apache.celeborn.common.util.ExceptionUtils#connectFail.
bool connectFail(const std::string& message) {
  return (message.find("Connection from ") != std::string::npos &&
          message.find(" closed") != std::string::npos) ||
      message.find("Connection reset by peer") != std::string::npos ||
      message.find("Failed to send request ") != std::string::npos;
}
} // namespace

protocol::StatusCode ShuffleClientImpl::getPushDataFailCause(
    const std::string& message) {
  VLOG(1) << "Push data failed cause message: " << message;
  if (message.empty()) {
    LOG(ERROR) << "Push data throw unexpected exception";
    return protocol::StatusCode::PUSH_DATA_FAIL_NON_CRITICAL_CAUSE;
  }
  // The transport wraps the worker's error, so match the StatusCode name as a
  // substring (via protocol::toString) rather than a prefix. Order follows the
  // Java client so more specific causes win.
  static constexpr std::array<protocol::StatusCode, 13> kCandidateCauses = {
      protocol::StatusCode::PUSH_DATA_FAIL_NON_CRITICAL_CAUSE_REPLICA,
      protocol::StatusCode::PUSH_DATA_WRITE_FAIL_REPLICA,
      protocol::StatusCode::PUSH_DATA_WRITE_FAIL_PRIMARY,
      protocol::StatusCode::PUSH_DATA_CREATE_CONNECTION_FAIL_PRIMARY,
      protocol::StatusCode::PUSH_DATA_CREATE_CONNECTION_FAIL_REPLICA,
      protocol::StatusCode::PUSH_DATA_CONNECTION_EXCEPTION_PRIMARY,
      protocol::StatusCode::PUSH_DATA_CONNECTION_EXCEPTION_REPLICA,
      protocol::StatusCode::PUSH_DATA_TIMEOUT_PRIMARY,
      protocol::StatusCode::PUSH_DATA_TIMEOUT_REPLICA,
      protocol::StatusCode::REPLICATE_DATA_FAILED,
      protocol::StatusCode::PUSH_DATA_PRIMARY_WORKER_EXCLUDED,
      protocol::StatusCode::PUSH_DATA_REPLICA_WORKER_EXCLUDED,
      protocol::StatusCode::PUSH_DATA_FAIL_PARTITION_NOT_FOUND,
  };
  for (auto cause : kCandidateCauses) {
    if (message.find(protocol::toString(cause)) != std::string::npos) {
      return cause;
    }
  }
  if (message.find("Timed out") != std::string::npos) {
    // A client-side push timeout surfaces as a folly FutureTimeout ("Timed
    // out") with no StatusCode token; classify it as a push timeout so worker
    // exclusion engages like the Java client.
    return protocol::StatusCode::PUSH_DATA_TIMEOUT_PRIMARY;
  }
  if (connectFail(message)) {
    // Thrown when push to primary worker connection fails.
    return protocol::StatusCode::PUSH_DATA_CONNECTION_EXCEPTION_PRIMARY;
  }
  return protocol::StatusCode::PUSH_DATA_FAIL_NON_CRITICAL_CAUSE;
}

std::optional<protocol::StatusCode> ShuffleClientImpl::classifyPushFailure(
    const std::string& errorMsg,
    int remainingReviveTimes,
    PushState& pushState) {
  const protocol::StatusCode cause = getPushDataFailCause(errorMsg);
  if (remainingReviveTimes <= 0) {
    // Out of revive attempts: surface a terminal failure annotated with the
    // cause, like Java's `new CelebornIOException(cause, e)`.
    pushState.setException(std::make_unique<std::runtime_error>(
        protocol::toString(cause) + ": " + errorMsg));
    return std::nullopt;
  }
  return cause;
}

void ShuffleClientImpl::excludeWorkerByCause(
    protocol::StatusCode cause,
    const std::shared_ptr<const protocol::PartitionLocation>& oldLocation) {
  if (!pushExcludeWorkerOnFailureEnabled_ || !oldLocation) {
    return;
  }
  switch (cause) {
    case protocol::StatusCode::PUSH_DATA_CREATE_CONNECTION_FAIL_PRIMARY:
    case protocol::StatusCode::PUSH_DATA_CONNECTION_EXCEPTION_PRIMARY:
    case protocol::StatusCode::PUSH_DATA_TIMEOUT_PRIMARY:
      pushExcludedWorkers_.insert(oldLocation->hostAndPushPort());
      break;
    case protocol::StatusCode::PUSH_DATA_CREATE_CONNECTION_FAIL_REPLICA:
    case protocol::StatusCode::PUSH_DATA_CONNECTION_EXCEPTION_REPLICA:
    case protocol::StatusCode::PUSH_DATA_TIMEOUT_REPLICA:
      if (oldLocation->hasPeer()) {
        pushExcludedWorkers_.insert(oldLocation->getPeer()->hostAndPushPort());
      }
      break;
    default:
      break;
  }
}

std::optional<protocol::StatusCode>
ShuffleClientImpl::getPushTargetWorkerExcludeCause(
    const protocol::PartitionLocation& location) {
  // When off, pushExcludedWorkers_ is always empty; skip the mutex-guarded
  // lookups on this per-push hot path.
  if (!pushExcludeWorkerOnFailureEnabled_) {
    return std::nullopt;
  }
  if (pushExcludedWorkers_.contains(location.hostAndPushPort())) {
    return protocol::StatusCode::PUSH_DATA_PRIMARY_WORKER_EXCLUDED;
  } else if (
      location.hasPeer() &&
      pushExcludedWorkers_.contains(location.getPeer()->hostAndPushPort())) {
    return protocol::StatusCode::PUSH_DATA_REPLICA_WORKER_EXCLUDED;
  }
  return std::nullopt;
}

void ShuffleClientImpl::limitMaxInFlight(
    const std::string& mapKey,
    PushState& pushState,
    const std::string& hostAndPushPort) {
  bool reachLimit = pushState.limitMaxInFlight(hostAndPushPort);
  if (reachLimit) {
    auto msg = fmt::format(
        "Waiting timeout for task {} while limiting max "
        "in-flight requests to {}.",
        mapKey,
        hostAndPushPort);
    if (auto exceptionMsgOptional = pushState.getExceptionMsg();
        exceptionMsgOptional.has_value()) {
      msg += " PushState exception: " + exceptionMsgOptional.value();
    }
    CELEBORN_FAIL(msg);
  }
}

void ShuffleClientImpl::limitZeroInFlight(
    const std::string& mapKey,
    PushState& pushState) {
  bool reachLimit = pushState.limitZeroInFlight();
  if (reachLimit) {
    auto msg = fmt::format(
        "Waiting timeout for task {} while limiting zero "
        "in-flight requests.",
        mapKey);
    if (auto exceptionMsgOptional = pushState.getExceptionMsg();
        exceptionMsgOptional.has_value()) {
      msg += " PushState exception: " + exceptionMsgOptional.value();
    }
    CELEBORN_FAIL(msg);
  }
}

std::optional<ShuffleClientImpl::PtrPartitionLocationMap>
ShuffleClientImpl::getPartitionLocationMap(int shuffleId) {
  return partitionLocationMaps_.get(shuffleId);
}

utils::ConcurrentHashMap<int, std::shared_ptr<utils::ConcurrentHashSet<int>>>&
ShuffleClientImpl::mapperEndSets() {
  return mapperEndSets_;
}

void ShuffleClientImpl::addPushDataRetryTask(folly::Func&& task) {
  pushDataRetryPool_->add(std::move(task));
}

bool ShuffleClientImpl::newerPartitionLocationExists(
    std::shared_ptr<utils::ConcurrentHashMap<
        int,
        std::shared_ptr<const protocol::PartitionLocation>>> locationMap,
    int partitionId,
    int epoch) {
  auto locationOptional = locationMap->get(partitionId);
  return locationOptional.has_value() &&
      locationOptional.value()->epoch > epoch;
}

std::shared_ptr<protocol::GetReducerFileGroupResponse>
ShuffleClientImpl::getReducerFileGroupInfo(int shuffleId) {
  auto reducerFileGroupInfoOptional = reducerFileGroupInfos_.get(shuffleId);
  if (reducerFileGroupInfoOptional.has_value()) {
    return reducerFileGroupInfoOptional.value();
  }

  updateReducerFileGroup(shuffleId);

  return getReducerFileGroupInfo(shuffleId);
}
} // namespace client
} // namespace celeborn
