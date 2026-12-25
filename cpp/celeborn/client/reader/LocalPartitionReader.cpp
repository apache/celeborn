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

#include "celeborn/client/reader/LocalPartitionReader.h"

#include <limits>

#include "celeborn/client/ShuffleClient.h"
#include "celeborn/client/reader/StreamCleanup.h"
#include "celeborn/network/TransportClient.h"

namespace celeborn {
namespace client {

LocalPartitionReader::OpenResult LocalPartitionReader::tryCreate(
    const std::shared_ptr<const conf::CelebornConf>& conf,
    const std::string& shuffleKey,
    const protocol::PartitionLocation& location,
    int32_t startMapIndex,
    int32_t endMapIndex,
    std::shared_ptr<network::TransportClient> client,
    utils::ConcurrentHashSet<std::string>* workersWithLocalOpenFailures) {
  CELEBORN_CHECK_NOT_NULL(client.get());
  const auto worker = location.hostAndFetchPort();
  if (workersWithLocalOpenFailures &&
      workersWithLocalOpenFailures->contains(worker)) {
    return {OpenStatus::WorkerDisabled, nullptr};
  }
  auto reader = std::shared_ptr<LocalPartitionReader>(
      new LocalPartitionReader(location, std::move(client)));
  protocol::OpenStream openStream(
      shuffleKey, location.filename(), startMapIndex, endMapIndex, true);
  network::RpcRequest request(
      network::Message::nextRequestId(),
      openStream.toTransportMessage().toReadOnlyByteBuffer());
  // TODO: If a submitted OPEN_STREAM succeeds after timeout, close the returned
  // stream ID on the original Worker. The reader never receives that ID.
  auto response = reader->client_->sendRpcRequestSyncIfActive(
      request, conf->clientFetchTimeout());
  if (!response) {
    return {OpenStatus::ConnectionInactive, nullptr};
  }
  reader->streamHandler_ = protocol::StreamHandler::fromTransportMessage(
      protocol::TransportMessage(response->body()));
  try {
    if (reader->tryOpenFile()) {
      ShuffleClient::recordLocalReader();
      return {OpenStatus::Opened, std::move(reader)};
    }
    if (!workersWithLocalOpenFailures ||
        workersWithLocalOpenFailures->insert(worker)) {
      LOG(WARNING) << "Cannot open local shuffle file "
                   << reader->streamHandler_->fullPath << " from " << worker
                   << ", using network reads for this worker.";
    }
  } catch (const utils::CelebornException& e) {
    LOG(WARNING) << "Cannot use local shuffle file "
                 << reader->streamHandler_->fullPath
                 << ", falling back to network reads: " << e.what();
  }
  // Destroying the reader schedules the close for this local stream.
  return {OpenStatus::LocalReadFailed, nullptr};
}

LocalPartitionReader::LocalPartitionReader(
    const protocol::PartitionLocation& location,
    std::shared_ptr<network::TransportClient> client)
    : location_(location), client_(std::move(client)) {}

LocalPartitionReader::~LocalPartitionReader() {
  if (file_.is_open()) {
    file_.close();
  }
  if (auto streamId = takeStreamIdForClose()) {
    StreamCleanup::sendStreamEnd(*client_, location_, *streamId);
  }
}

std::optional<int64_t> LocalPartitionReader::takeStreamIdForClose() {
  if (!streamHandler_) {
    return std::nullopt;
  }
  const auto streamId = streamHandler_->streamId;
  streamHandler_.reset();
  return streamId;
}

bool LocalPartitionReader::tryOpenFile() {
  const auto& handler = *streamHandler_;
  CELEBORN_CHECK_GE(
      handler.numChunks,
      0,
      "Negative chunk count for local shuffle file {}",
      handler.fullPath);
  if (handler.numChunks == 0) {
    return true;
  }

  const auto& offsets = handler.chunkOffsets;
  CELEBORN_CHECK_EQ(
      offsets.size(),
      static_cast<size_t>(handler.numChunks) + 1,
      "Invalid chunk offsets for local shuffle file {}",
      handler.fullPath);
  CELEBORN_CHECK(
      offsets.front() >= 0,
      "Negative chunk offset for local shuffle file {}",
      handler.fullPath);
  for (size_t i = 1; i < offsets.size(); ++i) {
    CELEBORN_CHECK(
        offsets[i] > offsets[i - 1] &&
            offsets[i] - offsets[i - 1] <= std::numeric_limits<int32_t>::max(),
        "Invalid size for chunk {} in local shuffle file {}",
        i - 1,
        handler.fullPath);
  }
  CELEBORN_CHECK(!handler.fullPath.empty(), "Missing local shuffle file path");
  file_.open(handler.fullPath, std::ios::binary);
  if (!file_.is_open()) {
    return false;
  }
  file_.seekg(0, std::ios::end);
  const auto fileSize = static_cast<std::streamoff>(file_.tellg());
  CELEBORN_CHECK(
      fileSize >= 0 && offsets.back() <= fileSize,
      "Chunk offsets are outside local shuffle file {}",
      handler.fullPath);
  file_.seekg(offsets.front(), std::ios::beg);
  CELEBORN_CHECK(
      file_.good(),
      "Failed to seek in local shuffle file {}",
      handler.fullPath);
  VLOG(1) << "Read local shuffle file " << handler.fullPath;
  return true;
}

bool LocalPartitionReader::hasNext() {
  return nextChunk_ < static_cast<size_t>(streamHandler_->numChunks);
}

std::unique_ptr<memory::ReadOnlyByteBuffer> LocalPartitionReader::next() {
  CELEBORN_CHECK(hasNext(), "No more chunks in local shuffle stream");
  const auto& offsets = streamHandler_->chunkOffsets;
  const auto size =
      static_cast<size_t>(offsets[nextChunk_ + 1] - offsets[nextChunk_]);
  auto data = folly::IOBuf::createCombined(size);
  // TODO: Prefetch the next chunk while the caller processes the current one.
  file_.read(
      reinterpret_cast<char*>(data->writableData()),
      static_cast<std::streamsize>(size));
  CELEBORN_CHECK(
      file_.good(),
      "Failed to read chunk {} from local shuffle file {}",
      nextChunk_,
      streamHandler_->fullPath);
  data->append(size);
  ++nextChunk_;
  return memory::ByteBuffer::createReadOnly(std::move(data), false);
}

const protocol::PartitionLocation& LocalPartitionReader::getLocation() const {
  return location_;
}

} // namespace client
} // namespace celeborn
