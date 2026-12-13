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

#include <folly/Exception.h>
#include <folly/File.h>
#include <folly/ScopeGuard.h>
#include <folly/concurrency/UnboundedQueue.h>
#include <folly/executors/IOThreadPoolExecutor.h>
#include <folly/io/async/EventBaseManager.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <folly/synchronization/Baton.h>
#include <gtest/gtest.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <thread>

#include "celeborn/client/compress/Lz4Trait.h"
#include "celeborn/client/reader/LocalPartitionReader.h"
#include "celeborn/client/reader/StreamCleanup.h"
#include "celeborn/client/reader/WorkerPartitionReader.h"
#include "celeborn/client/tests/CelebornInputStreamTestUtils.h"
#include "celeborn/network/FrameDecoder.h"

namespace celeborn::client {
class StreamCleanupTestPeer {
 public:
  static void schedule(
      const protocol::PartitionLocation& location,
      int64_t streamId,
      const folly::SocketAddress& peer,
      detail::StreamCleanupConnect connect) {
    StreamCleanup::scheduleStreamEnd(
        location, streamId, peer, std::move(connect));
  }
};
} // namespace celeborn::client

namespace celeborn::client::test {

using network::ChunkFetchSuccess;
using network::FrameDecoder;
using network::Message;
using network::MessagePipelineFactory;
using network::SerializePipeline;
using protocol::BufferStreamEnd;

namespace {
void releaseReplayReaderAfterCleanupShutdown() {
  ::alarm(10);
  auto location = makeLocalLocation();
  location->host = "127.0.0.1";
  auto conf = makeTestConf(false);
  static auto client = std::make_shared<SequencedMockTransportClient>();
  auto openReplay = [&] {
    return WorkerPartitionReader::create(
        conf,
        "shuffle",
        *location,
        0,
        1,
        client,
        WorkerPartitionReader::ReadMode::LocalFallback);
  };
  // Static destruction runs in reverse order. The first close starts the
  // cleanup thread after this reader, so the reader outlives that thread.
  static auto lateReader = openReplay();
  ASSERT_EQ(
      std::atexit([] {
        lateReader.reset();
        // Both readers can still send the close on the original connection.
        if (client->closedStreamIds() != std::vector<int64_t>{100, 100}) {
          std::_Exit(EXIT_FAILURE);
        }
      }),
      0);
  openReplay().reset();
  std::exit(EXIT_SUCCESS);
}

enum class DisconnectOutcome {
  NetworkFallback,
  CloseWriteFailure,
  PeerFallback,
  LocalEof,
  LocalEofWithUnreachableWorker
};

class StreamCleanupClientFactory : public SequencedMockClientFactory {
 public:
  using SequencedMockClientFactory::SequencedMockClientFactory;

  std::shared_ptr<TransportClient> createClient(
      const std::string& host,
      uint16_t port) override {
    if (host == unreachableHost) {
      throw std::runtime_error(
          "test worker is unavailable for foreground reads");
    }
    if (!hosts().empty() && beforeReconnect) {
      std::exchange(beforeReconnect, {})();
    }
    return SequencedMockClientFactory::createClient(host, port);
  }

  std::string unreachableHost;
  std::function<void()> beforeReconnect;
};

class DisconnectableDispatcher : public MessageDispatcher {
 public:
  bool isAvailable() override {
    return connected;
  }
  bool connected{true};
};

class DeferredCloseClient : public SequencedMockTransportClient {
 public:
  explicit DeferredCloseClient(const folly::SocketAddress& peer)
      : SequencedMockTransportClient(
            std::make_unique<MessageDispatcher>(),
            peer) {}

  using Write = std::pair<int64_t, std::function<void(bool)>>;

  void sendRpcRequestWithoutResponse(
      const RpcRequest& request,
      std::function<void(bool)> onWriteComplete) override {
    TransportMessage message(request.body());
    EXPECT_EQ(message.type(), BUFFER_STREAM_END);
    PbBufferStreamEnd end;
    EXPECT_TRUE(end.ParseFromString(message.payload()));
    writes_.enqueue(Write(end.streamid(), std::move(onWriteComplete)));
  }

  auto nextWrite() {
    return writes_.try_dequeue_for(std::chrono::seconds(5));
  }

 private:
  folly::UMPSCQueue<Write, true> writes_;
};

// Observe the actual wire bytes from the independent cleanup connection.
class StreamCloseReceiver {
 public:
  explicit StreamCloseReceiver(bool listening = true)
      : socket_(::socket(AF_INET, SOCK_STREAM, 0), true) {
    folly::checkUnixError(socket_.fd(), "create close receiver");
    sockaddr_storage address;
    const auto size = folly::SocketAddress("127.0.0.1", 0).getAddress(&address);
    folly::checkUnixError(
        ::bind(socket_.fd(), reinterpret_cast<sockaddr*>(&address), size),
        "bind close receiver");
    address_.setFromLocalAddress(folly::NetworkSocket::fromFd(socket_.fd()));
    if (listening) {
      folly::checkUnixError(
          ::listen(socket_.fd(), 16), "listen for stream close");
    }
  }

  const folly::SocketAddress& address() const {
    return address_;
  }

  bool hasConnection(MS timeout) {
    pollfd listener{socket_.fd(), POLLIN, 0};
    return ::poll(&listener, 1, static_cast<int>(timeout.count())) == 1 &&
        (listener.revents & POLLIN);
  }

  void expectClose(int64_t streamId, MS timeout = MS(3000)) {
    ASSERT_TRUE(hasConnection(timeout))
        << "No connection for stream " << streamId;
    folly::File client(::accept(socket_.fd(), nullptr, nullptr), true);
    ASSERT_NE(client.fd(), -1);
    timeval receiveTimeout{2, 0};
    ASSERT_EQ(
        ::setsockopt(
            client.fd(),
            SOL_SOCKET,
            SO_RCVTIMEO,
            &receiveTimeout,
            sizeof(receiveTimeout)),
        0);

    BufferStreamEnd end;
    end.streamId = streamId;
    auto body = end.toTransportMessage().toReadOnlyByteBuffer();
    const auto encoded = RpcRequest(0, body->clone()).encode();
    const auto expectedBody = body->readToString();
    std::string frame(encoded->remainingSize(), '\0');
    ASSERT_EQ(
        ::recv(client.fd(), frame.data(), frame.size(), MSG_WAITALL),
        static_cast<ssize_t>(frame.size()));
    EXPECT_EQ(frame.substr(frame.size() - expectedBody.size()), expectedBody);
    char byte;
    // The independent connection is released after this one request.
    EXPECT_EQ(::recv(client.fd(), &byte, 1, 0), 0);
  }

 private:
  folly::File socket_;
  folly::SocketAddress address_;
};

void expectLocalStreamClosedAfterDisconnect(
    DisconnectOutcome outcome,
    std::optional<std::string> replacementIp = "127.0.0.1",
    bool stallReconnect = false) {
  const bool usePeer = outcome == DisconnectOutcome::PeerFallback;
  const bool closeWriteFails = outcome == DisconnectOutcome::CloseWriteFailure;
  const bool failLocalRead = usePeer || closeWriteFails ||
      outcome == DisconnectOutcome::NetworkFallback;
  const bool cleanupFails =
      outcome == DisconnectOutcome::LocalEofWithUnreachableWorker;

  auto location = usePeer ? makeLocationWithPeer() : makeLocalLocation();
  location->host = utils::getCelebornLocalHostName();
  StreamCloseReceiver receiver(/*listening=*/!cleanupFails);
  const auto& originalPeer = receiver.address();
  location->fetchPort = originalPeer.getPort();
  auto dispatcher = std::make_unique<DisconnectableDispatcher>();
  auto* connection = dispatcher.get();
  auto localClient = std::make_shared<SequencedMockTransportClient>(
      std::move(dispatcher), originalPeer);
  TemporaryShuffleFile localFile;
  const auto first = makeChunkBuffer(0, 0, 0, "first")->readToString();
  std::ofstream output(localFile.path(), std::ios::binary);
  // Force a chunk verification error only in the network fallback case.
  const auto second =
      failLocalRead ? "x" : makeChunkBuffer(0, 0, 1, "next")->readToString();
  output << first << second;
  output.close();
  ASSERT_TRUE(output);
  PbStreamHandler handler;
  handler.set_streamid(200);
  handler.set_numchunks(2);
  handler.set_fullpath(localFile.path());
  handler.add_chunkoffsets(0);
  handler.add_chunkoffsets(first.size());
  handler.add_chunkoffsets(first.size() + second.size());
  localClient->setStreamHandler(handler);

  auto factory = std::make_shared<StreamCleanupClientFactory>(localClient);
  bool closedDuringReconnect = false;
  if (stallReconnect) {
    factory->beforeReconnect = [&] {
      receiver.expectClose(handler.streamid(), MS(2000));
      closedDuringReconnect = true;
    };
  }
  std::optional<folly::SocketAddress> replacementPeer;
  if (replacementIp) {
    replacementPeer.emplace(
        *replacementIp,
        usePeer ? location->getPeer()->fetchPort : location->fetchPort);
  }
  auto replacement = std::make_shared<SequencedMockTransportClient>(
      std::make_unique<MessageDispatcher>(), replacementPeer);
  replacement->addFetchSuccess(
      makeMultiBatchChunkBuffer({{0, 0, 0, "first"}, {0, 0, 1, "next"}}));
  const bool closeBeforeOpen = outcome == DisconnectOutcome::NetworkFallback &&
      replacementPeer == originalPeer;
  if (closeBeforeOpen) {
    replacement->expectStreamClosedBeforeOpen(handler.streamid());
  }
  std::shared_ptr<SequencedMockTransportClient> failedCloseClient;
  if (closeWriteFails) {
    class RetiresOnClose : public SequencedMockTransportClient {
     public:
      RetiresOnClose(
          std::unique_ptr<DisconnectableDispatcher> dispatcher,
          DisconnectableDispatcher* connection,
          const folly::SocketAddress& peer)
          : SequencedMockTransportClient(std::move(dispatcher), peer),
            connection_(connection) {}

      void sendRpcRequestWithoutResponse(
          const RpcRequest&,
          std::function<void(bool)> onWriteComplete) override {
        connection_->connected = false;
        onWriteComplete(false);
      }

      RpcResponse sendRpcRequestSync(const RpcRequest&, Timeout) override {
        ADD_FAILURE() << "OpenStream used a connection retired by stream close";
        throw std::runtime_error("connection retired during stream close");
      }

     private:
      DisconnectableDispatcher* connection_;
    };
    auto closeDispatcher = std::make_unique<DisconnectableDispatcher>();
    auto* closeConnection = closeDispatcher.get();
    failedCloseClient = std::make_shared<RetiresOnClose>(
        std::move(closeDispatcher), closeConnection, originalPeer);
    factory->addClient(failedCloseClient);
  }
  factory->addClient(replacement);

  auto conf = makeTestConf(/*replicateEnabled=*/usePeer);
  conf->registerProperty(
      CelebornConf::kClientReadLocalShuffleFileEnabled, "true");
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

  std::vector<uint8_t> buffer(5);
  ASSERT_EQ(stream.read(buffer.data(), 0, 5), 5);
  EXPECT_EQ(std::string(buffer.begin(), buffer.end()), "first");
  connection->connected = false;
  if (usePeer) {
    factory->unreachableHost = location->host;
  }
  EXPECT_EQ(stream.read(buffer.data(), 0, 4), 4);
  EXPECT_EQ(std::string(buffer.begin(), buffer.begin() + 4), "next");
  EXPECT_EQ(stream.read(buffer.data(), 0, buffer.size()), -1);

  ASSERT_EQ(localClient->openStreamRequests().size(), 1);
  EXPECT_TRUE(localClient->openStreamRequests().front().readlocalshuffle());
  EXPECT_EQ(localClient->fetchCalls(), 0);
  EXPECT_TRUE(localClient->closedStreamIds().empty());

  if (failLocalRead) {
    ASSERT_EQ(replacement->openStreamRequests().size(), 1);
    EXPECT_FALSE(replacement->openStreamRequests().front().readlocalshuffle());
    EXPECT_EQ(replacement->fetchCalls(), 1);
    std::vector<std::string> expectedHosts{location->host};
    if (closeWriteFails) {
      expectedHosts.push_back(location->host);
      EXPECT_TRUE(failedCloseClient->openStreamRequests().empty());
    }
    expectedHosts.push_back(
        usePeer ? location->getPeer()->host : location->host);
    EXPECT_EQ(factory->hosts(), expectedHosts);
  } else {
    EXPECT_TRUE(replacement->openStreamRequests().empty());
    EXPECT_EQ(replacement->fetchCalls(), 0);
    EXPECT_EQ(factory->hosts(), std::vector<std::string>{location->host});
  }

  if (closeBeforeOpen) {
    ASSERT_TRUE(replacement->waitForStreamClose(handler.streamid()));
    EXPECT_FALSE(receiver.hasConnection(MS(1100)));
  } else {
    if (stallReconnect) {
      EXPECT_TRUE(closedDuringReconnect);
    } else if (!cleanupFails) {
      receiver.expectClose(handler.streamid());
    }
    const auto networkCloses = replacement->closedStreamIds();
    EXPECT_EQ(
        std::count(
            networkCloses.begin(), networkCloses.end(), handler.streamid()),
        0);
  }
}
} // namespace

TEST(StreamCleanupDeathTest, releasesReplayReaderAfterCleanupShutdown) {
  ::testing::GTEST_FLAG(death_test_style) = "threadsafe";
  ASSERT_EXIT(
      releaseReplayReaderAfterCleanupShutdown(),
      ::testing::ExitedWithCode(EXIT_SUCCESS),
      "");
}

TEST(StreamCleanupTest, reconnectsForNetworkFallback) {
  expectLocalStreamClosedAfterDisconnect(DisconnectOutcome::NetworkFallback);
}

TEST(StreamCleanupTest, closesOriginalStreamWhenWorkerAddressChanges) {
  expectLocalStreamClosedAfterDisconnect(
      DisconnectOutcome::NetworkFallback, "192.0.2.2", /*stallReconnect=*/true);
}

TEST(StreamCleanupTest, closesOriginalStreamWhenNewAddressIsUnknown) {
  expectLocalStreamClosedAfterDisconnect(
      DisconnectOutcome::NetworkFallback, std::nullopt);
}

TEST(StreamCleanupTest, recoversWhenClosingRetiresFallbackConnection) {
  expectLocalStreamClosedAfterDisconnect(DisconnectOutcome::CloseWriteFailure);
}

TEST(StreamCleanupTest, closesLocalStreamAtEofAfterDisconnect) {
  expectLocalStreamClosedAfterDisconnect(DisconnectOutcome::LocalEof);
}

TEST(StreamCleanupTest, closesOriginalLocalStreamAfterPeerFallback) {
  expectLocalStreamClosedAfterDisconnect(DisconnectOutcome::PeerFallback);
}

TEST(StreamCleanupTest, localEofDoesNotWaitForUnreachableWorker) {
  expectLocalStreamClosedAfterDisconnect(
      DisconnectOutcome::LocalEofWithUnreachableWorker);
}

namespace {
// Serve the first local OpenStream at dispatch time. Subsequent requests use
// the real socket so the test can control the order of their writes.
class LocalOpenDispatcher : public MessageDispatcher {
 public:
  explicit LocalOpenDispatcher(
      std::unique_ptr<ReadOnlyByteBuffer> localResponse)
      : localResponse_(std::move(localResponse)) {}

  folly::Future<std::unique_ptr<Message>> sendRpcRequest(
      std::unique_ptr<Message> message) override {
    if (localResponse_) {
      const auto& request = static_cast<const RpcRequest&>(*message);
      TransportMessage envelope(request.body());
      PbOpenStream open;
      EXPECT_EQ(envelope.type(), OPEN_STREAM);
      EXPECT_TRUE(open.ParseFromString(envelope.payload()));
      if (open.readlocalshuffle()) {
        return folly::makeFuture<std::unique_ptr<Message>>(
            std::make_unique<RpcResponse>(
                request.requestId(), std::move(localResponse_)));
      }
    }
    return MessageDispatcher::sendRpcRequest(std::move(message));
  }

 private:
  std::unique_ptr<ReadOnlyByteBuffer> localResponse_;
};

std::shared_ptr<TransportClient> makeLocalOpenClient(
    std::shared_ptr<folly::AsyncSocket> socket,
    const TemporaryShuffleFile& file,
    const folly::SocketAddress& peer,
    Timeout timeout,
    const std::vector<int64_t>& offsets = {0, 1},
    std::shared_ptr<folly::IOThreadPoolExecutor> executor = nullptr) {
  PbStreamHandler local;
  local.set_streamid(42);
  local.set_numchunks(offsets.size() - 1);
  local.set_fullpath(file.path());
  for (auto offset : offsets) {
    local.add_chunkoffsets(offset);
  }
  TransportMessage handler(STREAM_HANDLER, local.SerializeAsString());
  auto bootstrap =
      std::make_unique<wangle::ClientBootstrap<SerializePipeline>>();
  if (executor) {
    bootstrap->group(executor);
  }
  bootstrap->pipelineFactory(std::make_shared<MessagePipelineFactory>());
  bootstrap->makePipeline(std::move(socket));
  auto* pipeline = bootstrap->getPipeline();
  pipeline->transportActive();
  auto dispatcher =
      std::make_unique<LocalOpenDispatcher>(handler.toReadOnlyByteBuffer());
  dispatcher->setPipeline(pipeline);
  return std::make_shared<TransportClient>(
      std::move(bootstrap),
      std::move(dispatcher),
      timeout,
      std::move(executor),
      peer);
}

class FailingCloseSocket : public folly::AsyncSocket {
 public:
  FailingCloseSocket(
      folly::EventBase* loop,
      folly::NetworkSocket socket,
      bool failClose,
      folly::Baton<>& closeEntered,
      folly::Baton<>& resumeClose)
      : folly::AsyncSocket(loop, socket),
        failClose_(failClose),
        closeEntered_(closeEntered),
        resumeClose_(resumeClose) {}

 protected:
  WriteResult performWrite(
      const iovec* iov,
      uint32_t count,
      folly::WriteFlags flags,
      uint32_t* countWritten,
      uint32_t* partialWritten,
      WriteRequestTag tag) override {
    if (++writes_ == 1) {
      closeEntered_.post();
      EXPECT_TRUE(resumeClose_.try_wait_for(MS(2000)));
      if (!failClose_) {
        return folly::AsyncSocket::performWrite(
            iov, count, flags, countWritten, partialWritten, tag);
      }
    }
    errno = EPIPE;
    return WriteResult(-1);
  }

 private:
  const bool failClose_;
  folly::Baton<>& closeEntered_;
  folly::Baton<>& resumeClose_;
  int writes_{0};
};

void waitForQueuedOpenStream(folly::EventBase& loop) {
  const auto deadline = std::chrono::steady_clock::now() + MS(800);
  while (loop.getNotificationQueueSize() == 0 &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(MS(1));
  }
  ASSERT_GT(loop.getNotificationQueueSize(), 0);
}

void pauseEventBase(folly::EventBase& loop, std::future<void> resume) {
  std::promise<void> paused;
  auto ready = paused.get_future();
  loop.runInEventBaseThreadAlwaysEnqueue(
      [paused = std::move(paused), resume = std::move(resume)]() mutable {
        paused.set_value();
        resume.wait();
      });
  ASSERT_EQ(ready.wait_for(MS(2000)), std::future_status::ready);
}
} // namespace

TEST(StreamCleanupTest, releasingRetiredLocalClientDoesNotBlockRead) {
  for (bool fallback : {false, true}) {
    SCOPED_TRACE(fallback ? "network fallback" : "local EOF");
    auto conf = makeTestConf(false);
    conf->registerProperty(
        CelebornConf::kClientReadLocalShuffleFileEnabled, "true");
    auto excluded =
        std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
    StubShuffleClient owner(conf, excluded);
    StreamCloseReceiver worker;
    auto location = makeLocalLocation();
    location->fetchPort = worker.address().getPort();

    TemporaryShuffleFile file;
    const auto first = makeChunkBuffer(0, 0, 0, "a")->readToString();
    std::ofstream(file.path(), std::ios::binary)
        << first << (fallback ? "x" : "");
    std::vector<int64_t> offsets{0, static_cast<int64_t>(first.size())};
    if (fallback) {
      offsets.push_back(first.size() + 1); // Incomplete second batch header.
    }

    auto io = std::make_shared<folly::IOThreadPoolExecutor>(1);
    auto* loop = io->getEventBase();
    int sockets[2];
    ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
    folly::File peer(sockets[1], true);
    std::shared_ptr<TransportClient> original;
    loop->runInEventBaseThreadAndWait([&] {
      original = makeLocalOpenClient(
          folly::AsyncSocket::newSocket(
              loop, folly::NetworkSocket::fromFd(sockets[0])),
          file,
          worker.address(),
          MS(1000),
          offsets,
          io);
    });
    auto replacement = std::make_shared<SequencedMockTransportClient>(
        std::make_unique<MessageDispatcher>(), worker.address());
    replacement->addFetchSuccess(
        makeMultiBatchChunkBuffer({{0, 0, 0, "a"}, {0, 0, 1, "b"}}));
    auto factory = std::make_shared<SequencedMockClientFactory>(original);
    factory->addClient(replacement);
    CelebornInputStream stream(
        "shuffle",
        conf,
        factory,
        {location},
        {0},
        0,
        0,
        1,
        false,
        excluded,
        &owner);
    uint8_t byte{};
    ASSERT_EQ(stream.read(&byte, 0, 1), 1);
    ASSERT_EQ(byte, 'a');

    // The pool has replaced the disconnected client. The local reader now
    // holds its final reference, so releasing it also tears down the socket.
    ASSERT_EQ(::shutdown(peer.fd(), SHUT_WR), 0);
    const auto deadline = std::chrono::steady_clock::now() + MS(2000);
    while (original->active() && std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(MS(1));
    }
    ASSERT_FALSE(original->active());
    original.reset();

    std::future<int> result;
    std::promise<void> resume;
    auto unblock = folly::makeGuard([&] { resume.set_value(); });
    ASSERT_NO_FATAL_FAILURE(pauseEventBase(*loop, resume.get_future()));
    result = std::async(
        std::launch::async, [&] { return stream.read(&byte, 0, 1); });
    ASSERT_EQ(result.wait_for(MS(1500)), std::future_status::ready);
    ASSERT_EQ(result.get(), fallback ? 1 : -1);
    if (fallback) {
      EXPECT_EQ(byte, 'b');
      EXPECT_TRUE(replacement->waitForStreamClose(42));
      EXPECT_EQ(stream.read(&byte, 0, 1), -1);
    } else {
      worker.expectClose(42);
    }
  }
}

TEST(StreamCleanupTest, budgetsOnlyOpenStreamThatReachedTransportSubmission) {
  for (const auto& scenario :
       {std::pair{true, false},
        std::pair{true, true},
        std::pair{false, false}}) {
    const auto failClose = scenario.first;
    const auto missingFile = scenario.second;
    SCOPED_TRACE(testing::PrintToString(scenario));
    StreamCloseReceiver worker;
    auto location = makeLocalLocation();
    location->fetchPort = worker.address().getPort();
    auto conf = makeTestConf(false);
    conf->registerProperty(
        CelebornConf::kClientReadLocalShuffleFileEnabled, "true");
    conf->registerProperty(
        CelebornConf::kClientFetchMaxRetriesForEachReplica, "1");

    TemporaryShuffleFile file;
    if (missingFile) {
      ASSERT_TRUE(std::filesystem::remove(file.path()));
    } else {
      std::ofstream(file.path(), std::ios::binary) << 'x';
    }

    folly::Baton<> closeEntered;
    folly::Baton<> resumeClose;
    folly::ScopedEventBaseThread io;
    auto* loop = io.getEventBase();
    int sockets[2];
    ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
    folly::File peer(sockets[1], true);
    std::shared_ptr<TransportClient> initial;
    loop->runInEventBaseThreadAndWait([&] {
      folly::AsyncSocket::UniquePtr socket(new FailingCloseSocket(
          loop,
          folly::NetworkSocket::fromFd(sockets[0]),
          failClose,
          closeEntered,
          resumeClose));
      initial = makeLocalOpenClient(
          std::move(socket), file, worker.address(), MS(3000));
    });

    auto healthy = std::make_shared<SequencedMockTransportClient>();
    healthy->addFetchSuccess(makeChunkBuffer(0, 0, 0, "ok"));
    auto factory = std::make_shared<SequencedMockClientFactory>(initial);
    factory->addClient(healthy);
    auto excluded =
        std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
    StubShuffleClient owner(conf, excluded);

    std::future<std::string> result;
    auto unblock = folly::makeGuard([&] { resumeClose.post(); });
    result = std::async(std::launch::async, [&] {
      CelebornInputStream stream(
          "shuffle",
          conf,
          factory,
          {location},
          {0},
          0,
          0,
          1,
          false,
          excluded,
          &owner);
      uint8_t buffer[2]{};
      EXPECT_EQ(stream.read(buffer, 0, sizeof(buffer)), sizeof(buffer));
      return std::string(buffer, buffer + sizeof(buffer));
    });
    ASSERT_TRUE(closeEntered.try_wait_for(MS(2000)));
    // Ensure OpenStream is queued while the old close write is still paused.
    ASSERT_NO_FATAL_FAILURE(waitForQueuedOpenStream(*loop));
    unblock.dismiss();
    resumeClose.post();

    if (failClose) {
      EXPECT_EQ(result.get(), "ok");
      EXPECT_EQ(
          factory->hosts(),
          (std::vector<std::string>{location->host, location->host}));
      EXPECT_EQ(healthy->fetchCalls(), 1);
      worker.expectClose(42);
    } else {
      EXPECT_THROW(result.get(), utils::CelebornException);
      EXPECT_EQ(factory->hosts(), (std::vector<std::string>{location->host}));
      EXPECT_EQ(healthy->fetchCalls(), 0);
    }
  }
}

TEST(
    StreamCleanupTest,
    retriesNextLocalOpenWhenPreviousCloseRetiresConnection) {
  auto conf = makeTestConf(false);
  conf->registerProperty(
      CelebornConf::kClientReadLocalShuffleFileEnabled, "true");
  conf->registerProperty(
      CelebornConf::kClientFetchMaxRetriesForEachReplica, "1");

  StreamCloseReceiver worker;
  auto firstLocation = makeLocalLocation();
  firstLocation->fetchPort = worker.address().getPort();
  auto secondLocation = std::make_shared<PartitionLocation>(*firstLocation);
  ++secondLocation->epoch;
  TemporaryShuffleFile firstFile;
  TemporaryShuffleFile secondFile;
  auto firstChunk = makeChunkBuffer(0, 0, 0, "a")->readToString();
  auto secondChunk = makeChunkBuffer(0, 0, 1, "b")->readToString();
  std::ofstream(firstFile.path(), std::ios::binary) << firstChunk;
  std::ofstream(secondFile.path(), std::ios::binary) << secondChunk;
  PbStreamHandler secondHandler;
  secondHandler.set_streamid(43);
  secondHandler.set_numchunks(1);
  secondHandler.set_fullpath(secondFile.path());
  secondHandler.add_chunkoffsets(0);
  secondHandler.add_chunkoffsets(secondChunk.size());

  folly::Baton<> closeEntered;
  folly::Baton<> resumeClose;
  folly::ScopedEventBaseThread io;
  auto* loop = io.getEventBase();
  int sockets[2];
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
  folly::File peer(sockets[1], true);
  std::shared_ptr<TransportClient> initial;
  loop->runInEventBaseThreadAndWait([&] {
    folly::AsyncSocket::UniquePtr socket(new FailingCloseSocket(
        loop,
        folly::NetworkSocket::fromFd(sockets[0]),
        /*failClose=*/true,
        closeEntered,
        resumeClose));
    initial = makeLocalOpenClient(
        std::move(socket),
        firstFile,
        worker.address(),
        MS(3000),
        {0, static_cast<int64_t>(firstChunk.size())});
  });
  auto healthy = std::make_shared<LocalFallbackTransportClient>(secondHandler);
  auto factory = std::make_shared<SequencedMockClientFactory>(initial);
  // The next local open selects the same connection while close is pending.
  factory->addClient(initial);
  factory->addClient(healthy);
  auto excluded = std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
  StubShuffleClient owner(conf, excluded);

  std::future<std::string> result;
  auto unblock = folly::makeGuard([&] { resumeClose.post(); });
  result = std::async(std::launch::async, [&] {
    CelebornInputStream stream(
        "shuffle",
        conf,
        factory,
        {firstLocation, secondLocation},
        {0},
        0,
        0,
        1,
        false,
        excluded,
        &owner);
    uint8_t buffer[2]{};
    EXPECT_EQ(stream.read(buffer, 0, sizeof(buffer)), sizeof(buffer));
    return std::string(buffer, buffer + sizeof(buffer));
  });
  ASSERT_TRUE(closeEntered.try_wait_for(MS(2000)));
  ASSERT_NO_FATAL_FAILURE(waitForQueuedOpenStream(*loop));
  unblock.dismiss();
  resumeClose.post();

  EXPECT_EQ(result.get(), "ab");
  EXPECT_EQ(factory->hosts().size(), 3);
  ASSERT_EQ(healthy->openStreamRequests().size(), 1);
  EXPECT_TRUE(healthy->openStreamRequests().front().readlocalshuffle());
  EXPECT_EQ(healthy->fetchCalls(), 0);
  worker.expectClose(42);
}

TEST(StreamCleanupTest, remoteOpenAfterLocalEofTimesOutAndUsesReplica) {
  auto conf = makeTestConf(true);
  conf->registerProperty(
      CelebornConf::kClientReadLocalShuffleFileEnabled, "true");
  conf->registerProperty(
      CelebornConf::kClientFetchMaxRetriesForEachReplica, "1");
  StreamCloseReceiver worker;
  auto local = makeLocalLocation();
  local->fetchPort = worker.address().getPort();
  auto remote = makeLocationWithPeer();
  ASSERT_NE(local->host, remote->host);

  TemporaryShuffleFile file;
  const auto first = makeChunkBuffer(0, 0, 0, "a")->readToString();
  std::ofstream(file.path(), std::ios::binary) << first;
  folly::ScopedEventBaseThread io;
  auto* loop = io.getEventBase();
  int localSockets[2];
  int remoteSockets[2];
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, localSockets), 0);
  folly::File localPeer(localSockets[1], true);
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, remoteSockets), 0);
  folly::File remotePeer(remoteSockets[1], true);
  std::shared_ptr<TransportClient> localClient;
  std::shared_ptr<TransportClient> remoteClient;
  loop->runInEventBaseThreadAndWait([&] {
    localClient = makeLocalOpenClient(
        folly::AsyncSocket::newSocket(
            loop, folly::NetworkSocket::fromFd(localSockets[0])),
        file,
        worker.address(),
        MS(400),
        {0, static_cast<int64_t>(first.size())});
    remoteClient = makeLocalOpenClient(
        folly::AsyncSocket::newSocket(
            loop, folly::NetworkSocket::fromFd(remoteSockets[0])),
        file,
        folly::SocketAddress("127.0.0.1", remote->fetchPort),
        MS(400));
  });
  ASSERT_TRUE(remoteClient->active());
  auto replica = std::make_shared<SequencedMockTransportClient>();
  replica->addFetchSuccess(makeChunkBuffer(0, 0, 1, "b"));
  auto factory = std::make_shared<SequencedMockClientFactory>(localClient);
  factory->addClient(remoteClient);
  factory->addClient(replica);
  auto excluded = std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
  StubShuffleClient owner(conf, excluded);
  CelebornInputStream stream(
      "shuffle",
      conf,
      factory,
      {local, remote},
      {0},
      0,
      0,
      1,
      false,
      excluded,
      &owner);
  uint8_t buffer[2]{};
  ASSERT_EQ(stream.read(buffer, 0, 1), 1);
  ASSERT_EQ(buffer[0], 'a');

  // The local close and the next location's OpenStream share a stalled loop.
  // The 400 ms open deadline must allow the replica to serve the second byte.
  std::future<int> result;
  std::promise<void> resume;
  auto unblock = folly::makeGuard([&] { resume.set_value(); });
  ASSERT_NO_FATAL_FAILURE(pauseEventBase(*loop, resume.get_future()));
  result =
      std::async(std::launch::async, [&] { return stream.read(buffer, 1, 1); });
  ASSERT_EQ(result.wait_for(MS(1500)), std::future_status::ready);
  ASSERT_EQ(result.get(), 1);
  EXPECT_EQ(std::string(buffer, buffer + sizeof(buffer)), "ab");
  EXPECT_EQ(
      factory->hosts(),
      (std::vector<std::string>{
          local->host, remote->host, remote->getPeer()->host}));
  EXPECT_EQ(replica->fetchCalls(), 1);
}

TEST(StreamCleanupTest, openStreamDeadlineStillAppliesWhenCloseQueueIsFull) {
  for (const bool useReplica : {false, true}) {
    SCOPED_TRACE(useReplica);
    StreamCloseReceiver worker;
    auto location =
        useReplica ? makeLocationWithPeer() : makeLocationWithoutPeer();
    location->host = utils::getCelebornLocalHostName();
    location->fetchPort = worker.address().getPort();
    auto conf = makeTestConf(useReplica);
    conf->registerProperty(
        CelebornConf::kClientReadLocalShuffleFileEnabled, "true");
    conf->registerProperty(
        CelebornConf::kClientFetchMaxRetriesForEachReplica, "1");
    TemporaryShuffleFile file;
    auto firstChunk = makeChunkBuffer(0, 0, 0, "a")->readToString();
    std::ofstream(file.path(), std::ios::binary) << firstChunk << 'x';
    auto firstChunkSize = static_cast<int64_t>(firstChunk.size());

    folly::ScopedEventBaseThread io;
    auto* loop = io.getEventBase();
    int sockets[2];
    ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
    folly::File peer(sockets[1], true);
    std::shared_ptr<TransportClient> client;
    loop->runInEventBaseThreadAndWait([&] {
      client = makeLocalOpenClient(
          folly::AsyncSocket::newSocket(
              loop, folly::NetworkSocket::fromFd(sockets[0])),
          file,
          worker.address(),
          MS(400),
          {0, firstChunkSize, firstChunkSize + 1});
    });
    auto factory = std::make_shared<SequencedMockClientFactory>(client);
    folly::File replicaPeer;
    if (useReplica) {
      ASSERT_NE(location->getPeer()->host, location->host);
      int replicaSockets[2];
      ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, replicaSockets), 0);
      replicaPeer = folly::File(replicaSockets[1], true);
      loop->runInEventBaseThreadAndWait([&] {
        factory->addClient(makeLocalOpenClient(
            folly::AsyncSocket::newSocket(
                loop, folly::NetworkSocket::fromFd(replicaSockets[0])),
            file,
            folly::SocketAddress("127.0.0.1", location->getPeer()->fetchPort),
            MS(400)));
      });
    }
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
        false,
        excluded,
        &owner);
    uint8_t firstByte{};
    ASSERT_EQ(stream.read(&firstByte, 0, 1), 1);
    ASSERT_EQ(firstByte, 'a');

    folly::Baton<> paused;
    folly::Baton<> resume;
    std::future<void> read;
    loop->runInEventBaseThreadAlwaysEnqueue([&] {
      paused.post();
      resume.wait();
    });
    auto unblock = folly::makeGuard([&] { resume.post(); });
    ASSERT_TRUE(paused.try_wait_for(MS(2000)));

    // Leave all 64 close submissions queued. Their short deadline keeps them
    // from writing to the socket when the I/O loop resumes.
    const auto closeDeadline = std::chrono::steady_clock::now() + MS(200);
    for (int id = 100; id < 164; ++id) {
      BufferStreamEnd close;
      close.streamId = id;
      client->submitStreamClose(
          RpcRequest(
              Message::nextRequestId(),
              close.toTransportMessage().toReadOnlyByteBuffer()),
          closeDeadline,
          [](bool) {});
    }
    ASSERT_EQ(loop->getNotificationQueueSize(), 64);

    read = std::async(std::launch::async, [&] {
      uint8_t buffer[2]{};
      stream.read(buffer, 0, sizeof(buffer));
    });
    // Each OpenStream gets its own 400 ms budget, including the remote replica.
    ASSERT_EQ(
        read.wait_for(useReplica ? MS(1200) : MS(900)),
        std::future_status::ready);
    EXPECT_THROW(read.get(), utils::CelebornException);
    std::vector<std::string> expectedHosts{location->host};
    if (useReplica) {
      expectedHosts.push_back(location->getPeer()->host);
    }
    EXPECT_EQ(factory->hosts(), expectedHosts);
    worker.expectClose(42);

    unblock.dismiss();
    resume.post();
    loop->runInEventBaseThreadAndWait([] {});
    auto expectNoWrites = [](const folly::File& socket) {
      char byte;
      const auto received = ::recv(socket.fd(), &byte, 1, MSG_DONTWAIT);
      const auto receiveError = errno;
      EXPECT_EQ(received, -1);
      EXPECT_TRUE(receiveError == EAGAIN || receiveError == EWOULDBLOCK);
    };
    expectNoWrites(peer);
    if (useReplica) {
      expectNoWrites(replicaPeer);
    }
  }
}

TEST(StreamCleanupTest, stalledOriginalConnectionDoesNotBlockOtherWorkers) {
  StreamCloseReceiver originalWorker;
  StreamCloseReceiver healthyWorker;
  auto workerIo = std::make_shared<folly::IOThreadPoolExecutor>(1);
  auto* io = workerIo->getEventBase();
  int sockets[2];
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
  folly::File peer(sockets[1], true);
  std::unique_ptr<TransportClient> original;
  io->runInEventBaseThreadAndWait([&] {
    auto bootstrap =
        std::make_unique<wangle::ClientBootstrap<SerializePipeline>>();
    bootstrap->pipelineFactory(std::make_shared<MessagePipelineFactory>());
    bootstrap->makePipeline(folly::AsyncSocket::newSocket(
        io, folly::NetworkSocket::fromFd(sockets[0])));
    auto* pipeline = bootstrap->getPipeline();
    pipeline->transportActive();
    auto dispatcher = std::make_unique<MessageDispatcher>();
    dispatcher->setPipeline(pipeline);
    original = std::make_unique<TransportClient>(
        std::move(bootstrap),
        std::move(dispatcher),
        MS(100),
        workerIo,
        originalWorker.address());
  });

  std::promise<void> paused;
  auto ioPaused = paused.get_future();
  std::promise<void> resume;
  io->runInEventBaseThreadAlwaysEnqueue(
      [&paused, resumeSignal = resume.get_future().share()] {
        paused.set_value();
        resumeSignal.wait();
      });
  std::future<void> firstSend;
  auto unblock = folly::makeGuard([&] { resume.set_value(); });
  ASSERT_EQ(ioPaused.wait_for(MS(2000)), std::future_status::ready);
  auto location = makeLocationWithoutPeer();
  firstSend = std::async(std::launch::async, [&original, location] {
    StreamCleanup::sendStreamEnd(*original, *location, 42);
  });

  const auto submitDeadline = std::chrono::steady_clock::now() + MS(800);
  while (io->getNotificationQueueSize() == 0 &&
         std::chrono::steady_clock::now() < submitDeadline) {
    std::this_thread::sleep_for(MS(1));
  }
  ASSERT_GT(io->getNotificationQueueSize(), 0);

  StreamCleanup::scheduleStreamEnd(*location, 43, healthyWorker.address());
  healthyWorker.expectClose(43, MS(800));
  EXPECT_EQ(firstSend.wait_for(MS(0)), std::future_status::ready);
  originalWorker.expectClose(42);
  unblock.dismiss();
  resume.set_value();
  firstSend.get();
  EXPECT_FALSE(originalWorker.hasConnection(MS(150)));
}

TEST(StreamCleanupTest, coldCleanupConnectDoesNotBlockOtherWorkers) {
  using Clock = std::chrono::steady_clock;
  using ConnectResult = std::unique_ptr<TransportClient>;
  using ConnectStart = std::pair<folly::EventBase*, Clock::time_point>;

  StreamCloseReceiver stalledWorker(/*listening=*/false);
  StreamCloseReceiver healthyWorker;
  const auto location = makeLocationWithoutPeer();
  auto started = std::make_shared<std::promise<ConnectStart>>();
  auto start = started->get_future();
  folly::Promise<ConnectResult> connected;
  auto handshake = std::make_shared<folly::SemiFuture<ConnectResult>>(
      connected.getSemiFuture());
  auto cancelConnect = folly::makeGuard([&connected] {
    connected.setException(std::runtime_error("Test ended before connect"));
  });
  StreamCleanupTestPeer::schedule(
      *location,
      42,
      stalledWorker.address(),
      [started, handshake, peer = stalledWorker.address()](
          const auto& address, auto deadline) {
        EXPECT_EQ(address, peer);
        auto* loop = folly::EventBaseManager::get()->getExistingEventBase();
        started->set_value({loop, deadline});
        return std::move(*handshake).via(loop);
      });
  ASSERT_EQ(start.wait_for(MS(2000)), std::future_status::ready);
  const auto connectAttempt = start.get();
  auto* loop = connectAttempt.first;
  const auto deadline = connectAttempt.second;

  // The first handshake is still pending when the other Worker receives its
  // close.
  StreamCleanup::scheduleStreamEnd(*location, 43, healthyWorker.address());
  ASSERT_NO_FATAL_FAILURE(healthyWorker.expectClose(43, MS(1500)));
  EXPECT_LT(Clock::now(), deadline);

  int sockets[2];
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
  folly::File peer(sockets[1], true);
  std::this_thread::sleep_until(deadline);
  cancelConnect.dismiss();
  loop->runInEventBaseThreadAlwaysEnqueue(
      [loop,
       connected = std::move(connected),
       socket = folly::File(sockets[0], true)]() mutable {
        auto bootstrap =
            std::make_unique<wangle::ClientBootstrap<SerializePipeline>>();
        bootstrap->pipelineFactory(std::make_shared<MessagePipelineFactory>());
        bootstrap->makePipeline(folly::AsyncSocket::newSocket(
            loop, folly::NetworkSocket::fromFd(socket.release())));
        auto* pipeline = bootstrap->getPipeline();
        pipeline->transportActive();
        EXPECT_TRUE(pipeline->getTransport()->good());
        auto dispatcher = std::make_unique<MessageDispatcher>();
        dispatcher->setPipeline(pipeline);
        connected.setValue(std::make_unique<TransportClient>(
            std::move(bootstrap), std::move(dispatcher), MS(100)));
      });

  // A late successful connection is closed without writing BUFFER_STREAM_END.
  pollfd socket{peer.fd(), POLLIN, 0};
  ASSERT_EQ(::poll(&socket, 1, 2000), 1);
  char byte;
  EXPECT_EQ(::recv(peer.fd(), &byte, 1, MSG_DONTWAIT), 0);
}

TEST(StreamCleanupTest, retriesFailedReplacementWriteWithinDeadline) {
  class FailAfterSubmission
      : public wangle::Handler<
            std::unique_ptr<folly::IOBuf>,
            std::unique_ptr<Message>,
            std::unique_ptr<Message>,
            std::unique_ptr<folly::IOBuf>>,
        public wangle::PipelineFactory<SerializePipeline> {
   public:
    using Write = std::pair<int64_t, folly::Promise<folly::Unit>>;

    SerializePipeline::Ptr newPipeline(
        std::shared_ptr<folly::AsyncTransport>) override {
      auto pipeline = SerializePipeline::create();
      pipeline->addBack(FrameDecoder());
      pipeline->addBack(this);
      pipeline->finalize();
      return pipeline;
    }

    void read(Context*, std::unique_ptr<folly::IOBuf>) override {}

    folly::Future<folly::Unit> write(Context*, std::unique_ptr<Message> message)
        override {
      RpcRequest& request = static_cast<RpcRequest&>(*message);
      TransportMessage body(request.body());
      PbBufferStreamEnd end;
      EXPECT_EQ(body.type(), BUFFER_STREAM_END);
      EXPECT_TRUE(end.ParseFromString(body.payload()));
      folly::Promise<folly::Unit> written;
      auto result = written.getFuture();
      writes.enqueue(Write(end.streamid(), std::move(written)));
      return result;
    }

    folly::UMPSCQueue<Write, true> writes;
  };

  StreamCloseReceiver worker;
  auto pipeline = std::make_shared<FailAfterSubmission>();
  auto firstDeadline =
      std::make_shared<std::optional<std::chrono::steady_clock::time_point>>();
  const auto location = makeLocationWithoutPeer();
  StreamCleanupTestPeer::schedule(
      *location,
      42,
      worker.address(),
      [pipeline, peer = worker.address(), firstDeadline](
          const auto& address, auto deadline) {
        EXPECT_EQ(address, peer);
        if (*firstDeadline) {
          EXPECT_EQ(**firstDeadline, deadline);
          return network::connectForStreamCleanup(address, deadline);
        }
        *firstDeadline = deadline;
        auto bootstrap =
            std::make_unique<wangle::ClientBootstrap<SerializePipeline>>();
        bootstrap->pipelineFactory(pipeline);
        bootstrap->makePipeline(nullptr);
        auto dispatcher = std::make_unique<MessageDispatcher>();
        dispatcher->setPipeline(bootstrap->getPipeline());
        return folly::makeFuture(std::make_unique<TransportClient>(
            std::move(bootstrap), std::move(dispatcher), MS(100)));
      });

  auto write = pipeline->writes.try_dequeue_for(MS(2000));
  ASSERT_TRUE(write);
  EXPECT_EQ(write->first, 42);
  EXPECT_FALSE(worker.hasConnection(MS(100)));
  write->second.setException(std::runtime_error("replacement write failed"));
  worker.expectClose(42);
  EXPECT_FALSE(worker.hasConnection(MS(150)));
}

TEST(StreamCleanupTest, fullCleanupQueueStillSendsOriginalClose) {
  StreamCloseReceiver originalWorker;
  StreamCloseReceiver overflowWorker;
  const auto location = makeLocationWithoutPeer();
  auto stalled =
      std::make_shared<DeferredCloseClient>(originalWorker.address());
  auto overflow =
      std::make_shared<DeferredCloseClient>(overflowWorker.address());
  std::vector<DeferredCloseClient::Write> writes;
  for (int id = 0; id < 64; ++id) {
    StreamCleanup::sendStreamEnd(*stalled, *location, id);
    auto write = stalled->nextWrite();
    ASSERT_TRUE(write);
    writes.push_back(std::move(*write));
  }
  StreamCleanup::sendStreamEnd(*overflow, *location, 64);
  auto submitted = overflow->nextWrite();
  ASSERT_TRUE(submitted);
  EXPECT_EQ(submitted->first, 64);
  submitted->second(false);

  for (const auto& write : writes) {
    write.second(true);
  }
  EXPECT_FALSE(overflowWorker.hasConnection(MS(150)));
  EXPECT_FALSE(originalWorker.hasConnection(MS(1100)));
  StreamCleanup::scheduleStreamEnd(*location, 65, overflowWorker.address());
  overflowWorker.expectClose(65);
}

TEST(StreamCleanupTest, closesAfterFirstWriteStallsOrFactoryIsDestroyed) {
  enum class Outcome { Stalled, FailedAfterFactoryDestroyed };
  for (auto outcome :
       {Outcome::Stalled, Outcome::FailedAfterFactoryDestroyed}) {
    SCOPED_TRACE(testing::PrintToString(outcome));
    StreamCloseReceiver receiver;
    auto client = std::make_shared<DeferredCloseClient>(receiver.address());
    auto factory = std::make_shared<SequencedMockClientFactory>(client);
    auto conf = makeTestConf(false);
    PbStreamHandler handler;
    handler.set_streamid(42);
    client->setStreamHandler(handler);
    auto location = makeLocalLocation();
    auto result = LocalPartitionReader::tryCreate(
        conf,
        "test-shuffle",
        *location,
        0,
        1,
        factory->createClient(location->host, location->fetchPort));
    ASSERT_EQ(result.status, LocalPartitionReader::OpenStatus::Opened);
    ASSERT_NE(result.reader, nullptr);
    result.reader.reset();

    auto submitted = client->nextWrite();
    ASSERT_TRUE(submitted);
    EXPECT_EQ(submitted->first, 42);
    std::weak_ptr<TransportClientFactory> weakFactory = factory;
    std::weak_ptr<TransportClient> weakClient = client;
    factory.reset();
    client.reset();
    EXPECT_TRUE(weakFactory.expired());
    EXPECT_TRUE(weakClient.expired());
    if (outcome == Outcome::FailedAfterFactoryDestroyed) {
      submitted->second(false);
      receiver.expectClose(42, MS(800));
    } else {
      EXPECT_FALSE(receiver.hasConnection(MS(100)));
      receiver.expectClose(42);
      // A delayed failure after the replacement completed cannot resend.
      submitted->second(false);
    }
    EXPECT_FALSE(receiver.hasConnection(MS(1100)));
  }
}

namespace {
enum class ReplayEnd { ChecksumMismatch, OutOfRangeMapId, Eof };

void expectNonBlockingTcpReplayClose(ReplayEnd end, bool withReplica) {
  // Serve reads from fixtures while using real Folly/Wangle socket writes
  // for stream cleanup.
  class ReplayDispatcher : public MessageDispatcher {
   public:
    ReplayDispatcher(
        RpcResponse local,
        std::unique_ptr<ReadOnlyByteBuffer> firstChunk,
        std::unique_ptr<ReadOnlyByteBuffer> lastChunk)
        : local_(std::move(local)),
          firstChunk_(std::move(firstChunk)),
          lastChunk_(std::move(lastChunk)) {}

    folly::Future<std::unique_ptr<Message>> sendRpcRequest(
        std::unique_ptr<Message> request) override {
      TransportMessage message(static_cast<RpcRequest&>(*request).body());
      EXPECT_EQ(message.type(), OPEN_STREAM);
      PbOpenStream open;
      EXPECT_TRUE(open.ParseFromString(message.payload()));
      return folly::makeFuture<std::unique_ptr<Message>>(
          std::make_unique<RpcResponse>(
              open.readlocalshuffle() ? local_ : makeStreamHandlerResponse(2)));
    }

    folly::Future<std::unique_ptr<Message>> sendFetchChunkRequest(
        const StreamChunkSlice& slice,
        std::unique_ptr<Message>) override {
      auto& chunk = slice.chunkIndex == 0 ? firstChunk_ : lastChunk_;
      return folly::makeFuture<std::unique_ptr<Message>>(
          std::make_unique<ChunkFetchSuccess>(slice, std::move(chunk)));
    }

   private:
    const RpcResponse local_;
    std::unique_ptr<ReadOnlyByteBuffer> firstChunk_;
    std::unique_ptr<ReadOnlyByteBuffer> lastChunk_;
  };

  auto conf = makeTestConf(withReplica);
  conf->registerProperty(
      CelebornConf::kClientFetchMaxRetriesForEachReplica, "1");
  conf->registerProperty(CelebornConf::kShuffleCompressionCodec, "LZ4");
  conf->registerProperty(
      CelebornConf::kClientReadLocalShuffleFileEnabled, "true");
  conf->registerProperty(CelebornConf::kClientFetchMaxReqsInFlight, "2");
  auto compressor = compress::Compressor::createCompressor(*conf);
  const TestBatch first{1, 0, 0, compressBatch(*compressor, "first")};
  const TestBatch middle{1, 0, 1, compressBatch(*compressor, "middle")};
  const TestBatch last{1, 0, 2, compressBatch(*compressor, "last")};
  auto damaged = last;
  damaged.payload[compress::Lz4Trait::kHeaderLength - 1] ^= 1;
  auto replayLast = last;
  if (end == ReplayEnd::OutOfRangeMapId) {
    replayLast.mapId = 0; // The requested map range is [1, 2).
  } else if (end == ReplayEnd::ChecksumMismatch) {
    replayLast = damaged;
  }
  TemporaryShuffleFile file;
  const auto localBytes =
      makeMultiBatchChunkBuffer({first, damaged})->readToString();
  std::ofstream(file.path(), std::ios::binary) << localBytes;
  PbStreamHandler local;
  local.set_streamid(42);
  local.set_numchunks(1);
  local.set_fullpath(file.path());
  local.add_chunkoffsets(0);
  local.add_chunkoffsets(localBytes.size());
  TransportMessage localResponse(STREAM_HANDLER, local.SerializeAsString());

  StreamCloseReceiver primaryWorker;
  auto io = std::make_shared<folly::IOThreadPoolExecutor>(1);
  auto* loop = io->getEventBase();
  int sockets[2];
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
  folly::File peer(sockets[1], true);
  std::shared_ptr<TransportClient> primary;
  loop->runInEventBaseThreadAndWait([&] {
    auto bootstrap =
        std::make_unique<wangle::ClientBootstrap<SerializePipeline>>();
    bootstrap->group(io);
    bootstrap->pipelineFactory(std::make_shared<MessagePipelineFactory>());
    bootstrap->makePipeline(folly::AsyncSocket::newSocket(
        loop, folly::NetworkSocket::fromFd(sockets[0])));
    auto* pipeline = bootstrap->getPipeline();
    pipeline->transportActive();
    auto dispatcher = std::make_unique<ReplayDispatcher>(
        RpcResponse(0, localResponse.toReadOnlyByteBuffer()),
        makeMultiBatchChunkBuffer({first, middle}),
        makeMultiBatchChunkBuffer({replayLast}));
    dispatcher->setPipeline(pipeline);
    primary = std::make_shared<TransportClient>(
        std::move(bootstrap),
        std::move(dispatcher),
        MS(1000),
        io,
        primaryWorker.address());
  });
  auto replica = std::make_shared<SequencedMockTransportClient>();
  replica->addFetchSuccess(makeMultiBatchChunkBuffer({first, middle, last}));
  // Once the factory hands out the primary, only the reader retains it.
  auto factory =
      std::make_shared<SequencedMockClientFactory>(std::move(primary));
  factory->addClient(replica);
  auto location =
      withReplica ? makeLocationWithPeer() : makeLocationWithoutPeer();
  location->host = utils::getCelebornLocalHostName();
  location->fetchPort = primaryWorker.address().getPort();
  auto excluded = std::make_shared<CelebornInputStream::FetchExcludedWorkers>();
  StubShuffleClient owner(conf, excluded);
  CelebornInputStream stream(
      "shuffle",
      conf,
      factory,
      {location},
      {0, 0},
      0,
      1,
      2,
      true,
      excluded,
      &owner);

  uint8_t buffer[15]{};
  ASSERT_EQ(stream.read(buffer, 0, 5), 5);
  ASSERT_EQ(stream.read(buffer, 5, 6), 6);
  ASSERT_EQ(std::string(buffer, buffer + 11), "firstmiddle");

  // Both chunks are prefetched. Read past the final byte so EOF also has to
  // release the TCP reader while the primary's I/O thread is still paused.
  std::future<int> result;
  std::promise<void> resume;
  auto unblock = folly::makeGuard([&] { resume.set_value(); });
  ASSERT_NO_FATAL_FAILURE(pauseEventBase(*loop, resume.get_future()));
  result = std::async(std::launch::async, [&] {
    auto bytes = stream.read(buffer, 11, 4);
    EXPECT_EQ(stream.read(buffer, 0, 1), -1);
    return bytes;
  });
  ASSERT_EQ(result.wait_for(MS(1500)), std::future_status::ready);
  if (!withReplica && end != ReplayEnd::Eof) {
    try {
      result.get();
      FAIL() << "Expected the out-of-range map ID to fail the read";
    } catch (const utils::CelebornException& e) {
      EXPECT_NE(
          std::string(e.what()).find("outside the requested range"),
          std::string::npos);
    }
  } else {
    ASSERT_EQ(result.get(), 4);
    EXPECT_EQ(std::string(buffer, buffer + sizeof(buffer)), "firstmiddlelast");
  }
  EXPECT_EQ(replica->fetchCalls(), withReplica ? 1 : 0);
  // The replacement connection closes the original TCP stream while its
  // original I/O thread is still paused. makeStreamHandlerResponse uses 100.
  primaryWorker.expectClose(100);
}
} // namespace

TEST(StreamCleanupTest, retriesReplicaWithoutWaitingForTcpReplayClose) {
  expectNonBlockingTcpReplayClose(
      ReplayEnd::ChecksumMismatch, /*withReplica=*/true);
}

TEST(
    StreamCleanupTest,
    retriesReplicaWithoutWaitingForTcpReplayCloseOnInvalidMapId) {
  expectNonBlockingTcpReplayClose(
      ReplayEnd::OutOfRangeMapId, /*withReplica=*/true);
}

TEST(StreamCleanupTest, terminalTcpReplayErrorDoesNotWaitForClose) {
  expectNonBlockingTcpReplayClose(
      ReplayEnd::OutOfRangeMapId, /*withReplica=*/false);
}

TEST(StreamCleanupTest, tcpReplayEofDoesNotWaitForClose) {
  expectNonBlockingTcpReplayClose(ReplayEnd::Eof, /*withReplica=*/false);
}

} // namespace celeborn::client::test
