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
#include <folly/futures/Future.h>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>

namespace celeborn {
namespace network {
class TransportClient;
} // namespace network
namespace protocol {
struct PartitionLocation;
} // namespace protocol

namespace client {
namespace detail {
using StreamCleanupConnect =
    std::function<folly::Future<std::unique_ptr<network::TransportClient>>(
        const folly::SocketAddress&,
        std::chrono::steady_clock::time_point)>;
} // namespace detail

// Best-effort BUFFER_STREAM_END for local reads and their TCP fallbacks.
// A replacement connection always targets the original Worker's socket address.
class StreamCleanup {
 public:
  StreamCleanup() = delete;

  // Try the original connection first, with independent cleanup on failure.
  static void sendStreamEnd(
      network::TransportClient& client,
      const protocol::PartitionLocation& location,
      int64_t streamId) noexcept;

  // Skip the first write when the original connection is already inactive.
  static void scheduleStreamEnd(
      const protocol::PartitionLocation& location,
      int64_t streamId,
      const std::optional<folly::SocketAddress>& peer = std::nullopt) noexcept;

  // Start the cleanup deadline before reconnecting. Invoke the returned
  // callback with a matching connection or nullptr for independent cleanup.
  static std::function<void(network::TransportClient*)> prepareStreamEnd(
      const protocol::PartitionLocation& location,
      int64_t streamId,
      const std::optional<folly::SocketAddress>& peer);

 private:
  friend class StreamCleanupTestPeer;

  static void scheduleStreamEnd(
      const protocol::PartitionLocation& location,
      int64_t streamId,
      const std::optional<folly::SocketAddress>& peer,
      detail::StreamCleanupConnect connect) noexcept;
};

} // namespace client
} // namespace celeborn
