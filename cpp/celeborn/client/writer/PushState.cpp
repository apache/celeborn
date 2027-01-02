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

#include "celeborn/client/writer/PushState.h"

#include <utility>

namespace celeborn {
namespace client {

PushState::PushState(const conf::CelebornConf& conf)
    : waitInflightTimeoutMs_(conf.clientPushLimitInFlightTimeoutMs()),
      deltaMs_(conf.clientPushLimitInFlightSleepDeltaMs()),
      pushStrategy_(PushStrategy::create(conf)),
      maxInFlightReqsTotal_(conf.clientPushMaxReqsInFlightTotal()),
      maxInFlightBytesSizeEnabled_(
          conf.clientPushMaxBytesSizeInFlightEnabled()),
      maxInFlightBytesSizeTotal_(conf.clientPushMaxBytesSizeInFlightTotal()),
      maxInFlightBytesSizePerWorker_(
          conf.clientPushMaxBytesSizeInFlightPerWorker()),
      pushBufferMaxSize_(conf.clientPushBufferMaxSize()) {}

int PushState::nextBatchId() {
  return currBatchId_.fetch_add(1);
}

void PushState::addBatch(
    int batchId,
    int batchBytesSize,
    const std::string& hostAndPushPort) {
  std::lock_guard<std::mutex> lock(inflightMutex_);
  if (cleaned_.load()) {
    return;
  }
  auto& worker = inflightByWorker_[hostAndPushPort];
  if (worker.batchSizes.emplace(batchId, batchBytesSize).second) {
    worker.bytes += batchBytesSize;
    totalInflightBytes_ += batchBytesSize;
    ++totalInflightReqs_;
  }
}

void PushState::moveBatch(
    int batchId,
    const std::string& oldWorker,
    const std::string& newWorker) {
  // mapperEnd must see the batch in flight throughout the retry.
  std::lock_guard<std::mutex> lock(inflightMutex_);
  auto old = inflightByWorker_.find(oldWorker);
  if (old == inflightByWorker_.end()) {
    LOG_IF(WARNING, !cleaned_.load()) << "Cannot move batch " << batchId
                                      << " from unknown worker " << oldWorker;
    return;
  }
  auto& batches = old->second.batchSizes;
  auto batch = batches.find(batchId);
  if (batch == batches.end()) {
    LOG(WARNING) << "Cannot move unknown batch " << batchId << " from worker "
                 << oldWorker;
    return;
  }
  if (oldWorker == newWorker) {
    return;
  }

  const int size = batch->second;
  old->second.bytes -= size;
  auto node = batches.extract(batch);
  auto& target = inflightByWorker_[newWorker];
  if (target.batchSizes.insert(std::move(node)).inserted) {
    target.bytes += size;
  } else {
    // The target already accounts for this batch. Drop the source copy.
    totalInflightBytes_ -= size;
    --totalInflightReqs_;
  }
}

void PushState::onSuccess(const std::string& hostAndPushPort) {
  pushStrategy_->onSuccess(hostAndPushPort);
}

void PushState::onCongestControl(const std::string& hostAndPushPort) {
  pushStrategy_->onCongestControl(hostAndPushPort);
}

void PushState::removeBatch(int batchId, const std::string& hostAndPushPort) {
  std::lock_guard<std::mutex> lock(inflightMutex_);
  auto worker = inflightByWorker_.find(hostAndPushPort);
  if (worker == inflightByWorker_.end()) {
    LOG_IF(WARNING, !cleaned_.load())
        << "Cannot remove batch " << batchId << " from unknown worker "
        << hostAndPushPort;
    return;
  }
  auto batch = worker->second.batchSizes.extract(batchId);
  if (!batch) {
    LOG(WARNING) << "Cannot remove unknown batch " << batchId << " from worker "
                 << hostAndPushPort;
    return;
  }
  worker->second.bytes -= batch.mapped();
  totalInflightBytes_ -= batch.mapped();
  --totalInflightReqs_;
}

bool PushState::limitMaxInFlight(const std::string& hostAndPushPort) {
  throwIfExceptionExists();

  pushStrategy_->limitPushSpeed(*this, hostAndPushPort);
  int currentMaxReqsInFlight =
      pushStrategy_->getCurrentMaxReqsInFlight(hostAndPushPort);

  long times = waitInflightTimeoutMs_ / deltaMs_;
  for (; times > 0; times--) {
    std::unique_lock<std::mutex> lock(inflightMutex_);
    if (cleaned_.load()) {
      return false;
    }
    const auto& worker = inflightByWorker_[hostAndPushPort];
    const bool requestsWithinLimits =
        totalInflightReqs_ <= maxInFlightReqsTotal_ &&
        static_cast<int>(worker.batchSizes.size()) <= currentMaxReqsInFlight;
    const bool bytesWithinLimits = maxInFlightBytesSizeEnabled_ &&
        totalInflightBytes_ <= maxInFlightBytesSizeTotal_ &&
        worker.bytes <= maxInFlightBytesSizePerWorker_;
    if (requestsWithinLimits || bytesWithinLimits) {
      break;
    }
    lock.unlock();
    throwIfExceptionExists();
    std::this_thread::sleep_for(utils::MS(deltaMs_));
  }

  if (times <= 0) {
    std::lock_guard<std::mutex> lock(inflightMutex_);
    if (cleaned_.load()) {
      return false;
    }
    const auto& worker = inflightByWorker_[hostAndPushPort];
    if (totalInflightReqs_ > maxInFlightReqsTotal_ ||
        static_cast<int>(worker.batchSizes.size()) > currentMaxReqsInFlight) {
      LOG(WARNING) << "After waiting for " << waitInflightTimeoutMs_
                   << " ms, there are still " << totalInflightReqs_
                   << " requests in flight (limit: " << maxInFlightReqsTotal_
                   << "): " << worker.batchSizes.size()
                   << " batches in flight for hostAndPushPort "
                   << hostAndPushPort << ", which exceeds the current limit "
                   << currentMaxReqsInFlight;
    }
    if (maxInFlightBytesSizeEnabled_) {
      if (totalInflightBytes_ > maxInFlightBytesSizeTotal_ ||
          worker.bytes > maxInFlightBytesSizePerWorker_) {
        LOG(WARNING) << "After waiting for " << waitInflightTimeoutMs_
                     << " ms, there are still " << totalInflightBytes_
                     << " bytes in flight (limit: "
                     << maxInFlightBytesSizeTotal_ << "): " << worker.bytes
                     << " bytes for hostAndPushPort " << hostAndPushPort
                     << ", which exceeds the current limit "
                     << maxInFlightBytesSizePerWorker_;
      }
    }
  }
  throwIfExceptionExists();
  return times <= 0;
}

bool PushState::limitZeroInFlight() {
  throwIfExceptionExists();

  long times = waitInflightTimeoutMs_ / deltaMs_;
  for (; times > 0; times--) {
    if (cleaned_.load()) {
      return false;
    }
    if (totalInflightReqs_ <= 0) {
      break;
    }
    throwIfExceptionExists();
    std::this_thread::sleep_for(utils::MS(deltaMs_));
  }

  if (times <= 0) {
    std::string addressInfos;
    std::lock_guard<std::mutex> lock(inflightMutex_);
    for (const auto& [address, worker] : inflightByWorker_) {
      if (worker.batchSizes.empty()) {
        continue;
      }
      if (!addressInfos.empty()) {
        addressInfos += ", ";
      }
      addressInfos += fmt::format(
          "{} batches for hostAndPushPort {}",
          worker.batchSizes.size(),
          address);
    }
    LOG(ERROR) << "After waiting for " << waitInflightTimeoutMs_
               << " ms, there are still " << totalInflightReqs_
               << " in flight: [" << addressInfos
               << "] which exceeds the current limit 0.";
  }
  throwIfExceptionExists();
  return times <= 0;
}

bool PushState::exceptionExists() const {
  auto exp = exception_.rlock();
  return (bool)(*exp);
}

void PushState::setException(std::unique_ptr<std::exception> exception) {
  auto exp = exception_.wlock();
  if (!(*exp)) {
    *exp = std::move(exception);
  }
}

std::optional<std::string> PushState::getExceptionMsg() const {
  auto exp = exception_.rlock();
  if (*exp) {
    return (*exp)->what();
  }
  return std::nullopt;
}

void PushState::cleanup() {
  LOG(INFO) << "Cleanup " << totalInflightReqs_.load()
            << " requests in flight.";
  {
    std::lock_guard<std::mutex> lock(inflightMutex_);
    cleaned_.store(true);
    inflightByWorker_.clear();
    totalInflightReqs_ = 0;
    totalInflightBytes_ = 0;
  }
  pushStrategy_->clear();
  batchesMap_.clear();
  // Keep failedBatches_ (like Java): they must survive the mapper-ended fast
  // path (checkMapperEnded -> cleanup) so mapperEnd can still report them.
}

bool PushState::addBatchData(
    const std::string& addressPairKey,
    std::shared_ptr<const protocol::PartitionLocation> loc,
    int batchId,
    std::unique_ptr<memory::ReadOnlyByteBuffer> body) {
  auto batches = batchesMap_.computeIfAbsent(
      addressPairKey, [&]() { return std::make_shared<DataBatches>(); });
  batches->addDataBatch(std::move(loc), batchId, std::move(body));
  return batches->getTotalSize() > pushBufferMaxSize_;
}

std::shared_ptr<DataBatches> PushState::takeDataBatches(
    const std::string& addressPairKey) {
  // Never erase the buffer while another writer may hold it for an append.
  auto buffer = batchesMap_.get(addressPairKey);
  return buffer ? (*buffer)->drain() : nullptr;
}

utils::ConcurrentHashMap<std::string, std::shared_ptr<DataBatches>>&
PushState::getBatchesMap() {
  return batchesMap_;
}

void PushState::recordFailedBatch(
    const std::string& partitionUniqueId,
    int mapId,
    int attemptId,
    int batchId) {
  auto attemptKey = utils::makeAttemptKey(mapId, attemptId);
  auto locked = failedBatches_.wlock();
  (*locked)[partitionUniqueId][attemptKey].insert(batchId);
}

protocol::PartitionPushFailedBatches PushState::getFailedBatches() const {
  return *failedBatches_.rlock();
}

protocol::PartitionPushFailedBatches PushState::takeFailedBatches() {
  return std::exchange(*failedBatches_.wlock(), {});
}

void PushState::throwIfExceptionExists() {
  auto exp = exception_.rlock();
  if (*exp) {
    CELEBORN_FAIL((*exp)->what());
  }
}

} // namespace client
} // namespace celeborn
