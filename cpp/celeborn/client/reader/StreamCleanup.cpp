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

#include "celeborn/client/reader/StreamCleanup.h"

#include <folly/Indestructible.h>
#include <folly/ScopeGuard.h>
#include <folly/io/async/HHWheelTimer.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <folly/synchronization/LifoSem.h>
#include <algorithm>
#include <utility>

#include "celeborn/network/TransportClient.h"
#include "celeborn/protocol/PartitionLocation.h"

namespace celeborn {
namespace client {
namespace {
network::RpcRequest streamEndRequest(int64_t streamId) {
  protocol::BufferStreamEnd streamEnd;
  streamEnd.streamId = streamId;
  return network::RpcRequest(
      network::Message::nextRequestId(),
      streamEnd.toTransportMessage().toReadOnlyByteBuffer());
}

using Clock = std::chrono::steady_clock;
constexpr auto kCleanupTimeout = std::chrono::seconds(3);
// Leave most of the total budget for connecting to the original Worker.
constexpr auto kFirstWriteTimeout = std::chrono::seconds(1);
constexpr auto kReplacementRetryInterval = std::chrono::milliseconds(50);

enum class CloseAttempt { Original, Replacement };

struct StreamCleanupExecutor {
  folly::LifoSem slots{64};
  folly::ScopedEventBaseThread thread{"StreamCleanup"};
};

// Let the cleanup thread drain at exit. Readers released later by fetch
// callbacks must still be able to check whether it accepts new work.
std::shared_ptr<StreamCleanupExecutor> getCleanupExecutor() {
  static const folly::Indestructible<std::weak_ptr<StreamCleanupExecutor>>
      handle{[]() -> std::weak_ptr<StreamCleanupExecutor> {
        static const auto owner = std::make_shared<StreamCleanupExecutor>();
        return owner;
      }()};
  return handle->lock();
}

class PendingStreamEnd : public folly::HHWheelTimer::Callback,
                         public std::enable_shared_from_this<PendingStreamEnd> {
 public:
  PendingStreamEnd(
      folly::SocketAddress address,
      int64_t streamId,
      Clock::time_point startedAt,
      StreamCleanupExecutor& cleanup,
      detail::StreamCleanupConnect connect)
      : address_(std::move(address)),
        streamId_(streamId),
        firstWriteDeadline_(startedAt + kFirstWriteTimeout),
        deadline_(startedAt + kCleanupTimeout),
        slots_(cleanup.slots),
        connect_(std::move(connect)),
        loop_(folly::getKeepAliveToken(cleanup.thread.getEventBase())) {}

  ~PendingStreamEnd() override {
    slots_.post();
  }

  void start(bool hasFirstWrite) {
    pending_ = shared_from_this();
    if (hasFirstWrite && Clock::now() < firstWriteDeadline_) {
      armTimer(firstWriteDeadline_);
    } else {
      sendReplacement();
    }
  }

  // The original transport reports its result from any thread. Post both
  // results to our EventBase so only it can change the task or close its
  // socket.
  static void postWriteResult(
      const std::weak_ptr<PendingStreamEnd>& weak,
      CloseAttempt attempt,
      bool written) noexcept {
    if (auto task = weak.lock()) {
      folly::makeTryWith([&] {
        task->loop_->runInEventBaseThreadAlwaysEnqueue(
            [weak, attempt, written] {
              if (auto task = weak.lock()) {
                task->onWriteResult(attempt, written);
              }
            });
      });
    }
  }

 private:
  void armTimer(Clock::time_point deadline) {
    const auto remaining =
        std::max(Clock::duration::zero(), deadline - Clock::now());
    loop_->timer().scheduleTimeout(
        this, std::chrono::ceil<std::chrono::milliseconds>(remaining));
  }

  void finish() {
    cancelTimeout();
    connection_.reset();
    pending_.reset();
  }

  void timeoutExpired() noexcept override {
    // finish() can drop the task's last shared reference.
    auto self = shared_from_this();
    if (attempt_ == CloseAttempt::Replacement) {
      finish();
    } else {
      sendReplacement();
    }
  }

  void onWriteResult(CloseAttempt attempt, bool written) {
    if (!pending_ || attempt != attempt_) {
      return;
    }
    if (written || Clock::now() >= deadline_) {
      finish();
    } else if (attempt == CloseAttempt::Original) {
      sendReplacement();
    } else {
      retryReplacement();
    }
  }

  void sendReplacement() {
    attempt_ = CloseAttempt::Replacement;
    cancelTimeout();
    armTimer(deadline_);
    connectReplacement();
  }

  void connectReplacement() {
    if (!pending_ || Clock::now() >= deadline_) {
      finish();
      return;
    }
    folly::makeFutureWith([&] {
      return connect_(address_, deadline_);
    }).thenTryInline([weak = weak_from_this()](auto&& result) {
      if (auto task = weak.lock()) {
        task->writeOnReplacement(std::move(result));
      }
    });
  }

  void retryReplacement() {
    connection_.reset();
    const auto retryAt = Clock::now() + kReplacementRetryInterval;
    if (retryAt >= deadline_) {
      finish();
      return;
    }
    loop_->scheduleAt(
        [weak = weak_from_this()] {
          if (auto task = weak.lock()) {
            task->connectReplacement();
          }
        },
        retryAt);
  }

  void writeOnReplacement(
      folly::Try<std::unique_ptr<network::TransportClient>> result) {
    if (!pending_ || Clock::now() >= deadline_ || result.hasException()) {
      finish();
      return;
    }
    connection_ = std::move(result).value();
    if (folly::makeTryWith([&] {
          connection_->sendRpcRequestWithoutResponse(
              streamEndRequest(streamId_),
              [weak = weak_from_this()](bool written) {
                postWriteResult(weak, CloseAttempt::Replacement, written);
              });
        }).hasException()) {
      retryReplacement();
    }
  }

  const folly::SocketAddress address_;
  const int64_t streamId_;
  const Clock::time_point firstWriteDeadline_;
  const Clock::time_point deadline_;
  folly::LifoSem& slots_;
  detail::StreamCleanupConnect connect_;
  folly::Executor::KeepAlive<folly::EventBase> loop_;
  std::shared_ptr<PendingStreamEnd> pending_;
  std::unique_ptr<network::TransportClient> connection_;
  CloseAttempt attempt_{CloseAttempt::Original};
};

std::weak_ptr<PendingStreamEnd> trackStreamEnd(
    const protocol::PartitionLocation& location,
    int64_t streamId,
    const std::optional<folly::SocketAddress>& peer,
    bool hasFirstWrite,
    Clock::time_point startedAt,
    detail::StreamCleanupConnect connect =
        network::connectForStreamCleanup) noexcept {
  try {
    // Production transports record their actual peer. A numeric endpoint is
    // also safe to use. Resolving the advertised hostname again is unsafe here.
    const auto address = peer
        ? *peer
        : folly::SocketAddress(location.host, location.fetchPort, false);
    const auto cleanup = getCleanupExecutor();
    if (!cleanup) {
      return {};
    }
    if (!cleanup->slots.tryWait()) {
      VLOG(1) << "Stream cleanup queue is full for stream " << streamId;
      return {};
    }
    auto slot = folly::makeGuard([&] { cleanup->slots.post(); });
    auto task = std::make_shared<PendingStreamEnd>(
        address, streamId, startedAt, *cleanup, std::move(connect));
    slot.dismiss();
    std::weak_ptr<PendingStreamEnd> weak = task;
    cleanup->thread.add([task = std::move(task), hasFirstWrite] {
      task->start(hasFirstWrite);
    });
    return weak;
  } catch (const std::exception& e) {
    VLOG(1) << "Cannot track close for local shuffle stream " << streamId
            << ": " << e.what();
  } catch (...) {
    VLOG(1) << "Cannot track close for local shuffle stream " << streamId;
  }
  return {};
}

void sendOriginal(
    network::TransportClient& client,
    int64_t streamId,
    Clock::time_point deadline,
    const std::weak_ptr<PendingStreamEnd>& task) noexcept {
  try {
    client.submitStreamClose(
        streamEndRequest(streamId), deadline, [task](bool written) {
          PendingStreamEnd::postWriteResult(
              task, CloseAttempt::Original, written);
        });
  } catch (...) {
    PendingStreamEnd::postWriteResult(task, CloseAttempt::Original, false);
  }
}
} // namespace

void StreamCleanup::sendStreamEnd(
    network::TransportClient& client,
    const protocol::PartitionLocation& location,
    int64_t streamId) noexcept {
  if (!client.active()) {
    scheduleStreamEnd(location, streamId, client.peerAddress());
    return;
  }
  const auto startedAt = Clock::now();
  const auto task = trackStreamEnd(
      location,
      streamId,
      client.peerAddress(),
      /*hasFirstWrite=*/true,
      startedAt);
  sendOriginal(client, streamId, startedAt + kCleanupTimeout, task);
}

void StreamCleanup::scheduleStreamEnd(
    const protocol::PartitionLocation& location,
    int64_t streamId,
    const std::optional<folly::SocketAddress>& peer) noexcept {
  scheduleStreamEnd(location, streamId, peer, network::connectForStreamCleanup);
}

void StreamCleanup::scheduleStreamEnd(
    const protocol::PartitionLocation& location,
    int64_t streamId,
    const std::optional<folly::SocketAddress>& peer,
    detail::StreamCleanupConnect connect) noexcept {
  trackStreamEnd(
      location,
      streamId,
      peer,
      /*hasFirstWrite=*/false,
      Clock::now(),
      std::move(connect));
}

std::function<void(network::TransportClient*)> StreamCleanup::prepareStreamEnd(
    const protocol::PartitionLocation& location,
    int64_t streamId,
    const std::optional<folly::SocketAddress>& peer) {
  const auto startedAt = Clock::now();
  const auto task = trackStreamEnd(
      location, streamId, peer, /*hasFirstWrite=*/true, startedAt);
  return [task, streamId, startedAt](network::TransportClient* client) {
    if (client && Clock::now() < startedAt + kFirstWriteTimeout) {
      sendOriginal(*client, streamId, startedAt + kCleanupTimeout, task);
    } else {
      PendingStreamEnd::postWriteResult(task, CloseAttempt::Original, false);
    }
  };
}

} // namespace client
} // namespace celeborn
