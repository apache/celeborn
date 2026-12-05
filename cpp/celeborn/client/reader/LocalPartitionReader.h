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

#include <folly/SocketAddress.h>
#include <fstream>

#include "celeborn/client/reader/PartitionReader.h"
#include "celeborn/utils/CelebornUtils.h"

namespace celeborn {
namespace conf {
class CelebornConf;
} // namespace conf

namespace protocol {
struct StreamHandler;
} // namespace protocol

namespace network {
class TransportClientFactory;
} // namespace network

namespace client {

class LocalPartitionReader : public PartitionReader {
 public:
  // Returns nullptr if the worker's file cannot be read locally. When supplied,
  // the set remembers workers whose files failed to open across partition
  // reads.
  static std::shared_ptr<LocalPartitionReader> tryCreate(
      const std::shared_ptr<const conf::CelebornConf>& conf,
      const std::string& shuffleKey,
      const protocol::PartitionLocation& location,
      int32_t startMapIndex,
      int32_t endMapIndex,
      std::shared_ptr<network::TransportClient> client,
      std::shared_ptr<network::TransportClientFactory> clientFactory,
      utils::ConcurrentHashSet<std::string>* workersWithLocalOpenFailures =
          nullptr);

  ~LocalPartitionReader() override;

  std::optional<int64_t> takeStreamIdForClose() override;

  static void sendStreamEnd(
      network::TransportClient& client,
      const std::shared_ptr<network::TransportClientFactory>& clientFactory,
      const protocol::PartitionLocation& location,
      int64_t streamId) noexcept;

  static void scheduleStreamEnd(
      const std::shared_ptr<network::TransportClientFactory>& clientFactory,
      const protocol::PartitionLocation& location,
      int64_t streamId,
      const std::optional<folly::SocketAddress>& peer = std::nullopt) noexcept;

  std::shared_ptr<network::TransportClient> getClientForNetworkFallback()
      const override {
    return client_;
  }

  bool hasNext() override;

  std::unique_ptr<memory::ReadOnlyByteBuffer> next() override;

  const protocol::PartitionLocation& getLocation() const override;

 private:
  LocalPartitionReader(
      const protocol::PartitionLocation& location,
      std::shared_ptr<network::TransportClient> client,
      std::shared_ptr<network::TransportClientFactory> clientFactory);

  // Returns false if opening the file fails. Invalid stream metadata and
  // positioning errors throw so they only affect the current partition.
  bool tryOpenFile();

  protocol::PartitionLocation location_;
  std::shared_ptr<network::TransportClient> client_;
  std::shared_ptr<network::TransportClientFactory> clientFactory_;
  std::unique_ptr<protocol::StreamHandler> streamHandler_;
  std::ifstream file_;
  size_t nextChunk_{0};
};

} // namespace client
} // namespace celeborn
