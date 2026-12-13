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

#include <folly/File.h>
#include <folly/init/Init.h>
#include <folly/io/async/EventBaseManager.h>
#include <gtest/gtest.h>
#include <sys/socket.h>
#include <unistd.h>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <future>

#include "celeborn/network/TransportClient.h"
#include "celeborn/network/internal/TransportClientAddress.h"

using namespace celeborn;
using namespace celeborn::network;

namespace {
using MS = std::chrono::milliseconds;

// The retriable error MessageDispatcher reports when the connection is closed
// or the write fails.
folly::exception_wrapper retriableConnectionClosed() {
  return folly::make_exception_wrapper<utils::CelebornRuntimeError>(
      __FILE__,
      static_cast<size_t>(__LINE__),
      __FUNCTION__,
      /*expression=*/"",
      /*message=*/"connection closed",
      utils::error_source::kErrorSourceRuntime.c_str(),
      utils::error_code::kInvalidState.c_str(),
      /*isRetriable=*/true);
}

// True when the exception handed to the caller kept the retriable
// classification the dispatcher attached to the failure.
bool failedRetriably(const std::exception* exception) {
  const auto* celebornException =
      dynamic_cast<const utils::CelebornException*>(exception);
  return celebornException != nullptr && celebornException->isRetriable();
}

class MockDispatcher : public MessageDispatcher {
 public:
  folly::Future<std::unique_ptr<Message>> sendRpcRequest(
      std::unique_ptr<Message> toSendMsg) override {
    sentMsg_ = std::move(toSendMsg);
    if (connectionClosed_) {
      return folly::makeFuture<std::unique_ptr<Message>>(
          retriableConnectionClosed());
    }
    msgPromise_ = MsgPromise();
    return msgPromise_.getFuture();
  }

  void sendRpcRequestWithoutResponse(
      std::unique_ptr<Message> toSendMsg) override {
    sentMsg_ = std::move(toSendMsg);
  }

  folly::Future<std::unique_ptr<Message>> sendPushDataRequest(
      std::unique_ptr<Message> toSendMsg) override {
    sentMsg_ = std::move(toSendMsg);
    if (connectionClosed_) {
      return folly::makeFuture<std::unique_ptr<Message>>(
          retriableConnectionClosed());
    }
    msgPromise_ = MsgPromise();
    return msgPromise_.getFuture();
  }

  folly::Future<std::unique_ptr<Message>> sendFetchChunkRequest(
      const protocol::StreamChunkSlice& streamChunkSlice,
      std::unique_ptr<Message> toSendMsg) override {
    sentMsg_ = std::move(toSendMsg);
    if (connectionClosed_) {
      return folly::makeFuture<std::unique_ptr<Message>>(
          retriableConnectionClosed());
    }
    msgPromise_ = MsgPromise();
    return msgPromise_.getFuture();
  }

  std::unique_ptr<Message> getSentMsg() {
    return std::move(sentMsg_);
  }

  void receiveMsg(std::unique_ptr<Message> msg) {
    msgPromise_.setValue(std::move(msg));
  }

  // Makes every send fail retriably, as MessageDispatcher does once the
  // connection is closed.
  void setConnectionClosed() {
    connectionClosed_ = true;
  }

 private:
  using MsgPromise = folly::Promise<std::unique_ptr<Message>>;
  std::unique_ptr<Message> sentMsg_;
  MsgPromise msgPromise_;
  bool connectionClosed_{false};
};

std::unique_ptr<memory::ReadOnlyByteBuffer> toReadOnlyByteBuffer(
    const std::string& content) {
  auto buffer = memory::ByteBuffer::createWriteOnly(content.size());
  buffer->writeFromString(content);
  return memory::ByteBuffer::toReadOnly(std::move(buffer));
}

class MockRpcResponseCallback : public RpcResponseCallback {
 public:
  MockRpcResponseCallback() = default;

  ~MockRpcResponseCallback() override = default;

  void onSuccess(std::unique_ptr<memory::ReadOnlyByteBuffer> data) override {
    onSuccessBuffer_ = std::move(data);
  }

  void onFailure(std::unique_ptr<std::exception> exception) override {
    onFailureException_ = std::move(exception);
  }

  std::unique_ptr<memory::ReadOnlyByteBuffer> getOnSuccessBuffer() {
    return std::move(onSuccessBuffer_);
  }

  std::unique_ptr<std::exception> getOnFailureException() {
    return std::move(onFailureException_);
  }

 private:
  std::unique_ptr<memory::ReadOnlyByteBuffer> onSuccessBuffer_;
  std::unique_ptr<std::exception> onFailureException_;
};
} // namespace

class TransportClientTest : public testing::Test {
 protected:
  TransportClientTest() {
    if (!follyInit_) {
      std::lock_guard<std::mutex> lock(initMutex_);
      if (!follyInit_) {
        int argc = 0;
        char* arg = "test-arg";
        char** argv = &arg;
        follyInit_ = std::make_unique<folly::Init>(&argc, &argv, false);
      }
    }
  }

  ~TransportClientTest() override = default;

 private:
  // Must be only inited once per process.
  static std::unique_ptr<folly::Init> follyInit_;
  static std::mutex initMutex_;
};

std::unique_ptr<folly::Init> TransportClientTest::follyInit_ = {};
std::mutex TransportClientTest::initMutex_ = {};

TEST_F(TransportClientTest, resolvesWorkerSocketAddresses) {
  const uint16_t port = 7338;
  for (const auto* host : {"[::1]", "::1"}) {
    SCOPED_TRACE(host);
    EXPECT_EQ(
        network::detail::resolveAddress(host, port),
        folly::SocketAddress("::1", port));
  }
  EXPECT_EQ(
      network::detail::resolveAddress("127.0.0.1", port),
      folly::SocketAddress("127.0.0.1", port));
}

namespace {
void exerciseSynchronousCloseWriteFailure() {
  class FailCloseWriteSocket : public folly::AsyncSocket {
   public:
    FailCloseWriteSocket(folly::EventBase* loop, folly::NetworkSocket fd)
        : folly::AsyncSocket(loop, fd) {}

   protected:
    WriteResult performWrite(
        const iovec* iov,
        uint32_t count,
        folly::WriteFlags flags,
        uint32_t* countWritten,
        uint32_t* partialWritten,
        WriteRequestTag tag) override {
      if (++writes_ == 2) {
        errno = EPIPE;
        return WriteResult(-1);
      }
      return folly::AsyncSocket::performWrite(
          iov, count, flags, countWritten, partialWritten, tag);
    }

   private:
    int writes_{0};
  };

  auto executor = std::make_shared<folly::IOThreadPoolExecutor>(1);
  auto* loop = executor->getEventBase();
  int sockets[2];
  if (::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) != 0) {
    std::_Exit(EXIT_FAILURE);
  }
  folly::File peer(sockets[1], true);
  std::unique_ptr<TransportClient> client;
  std::promise<void> ioStopped;
  auto stopped = ioStopped.get_future();
  loop->runInEventBaseThreadAndWait([&] {
    loop->runOnDestruction([&] { ioStopped.set_value(); });
    folly::AsyncSocket::UniquePtr socket(new FailCloseWriteSocket(
        loop, folly::NetworkSocket::fromFd(sockets[0])));
    auto bootstrap =
        std::make_unique<wangle::ClientBootstrap<SerializePipeline>>();
    bootstrap->group(executor);
    bootstrap->pipelineFactory(std::make_shared<MessagePipelineFactory>());
    bootstrap->makePipeline(std::move(socket));
    auto* pipeline = bootstrap->getPipeline();
    pipeline->transportActive();
    auto dispatcher = std::make_unique<MessageDispatcher>();
    dispatcher->setPipeline(pipeline);
    client = std::make_unique<TransportClient>(
        std::move(bootstrap), std::move(dispatcher), MS(100), executor);
  });
  // Leave the transport as the only owner of the I/O executor.
  executor.reset();

  protocol::StreamChunkSlice slice{42, 0, 0, 1024};
  protocol::ChunkFetchRequest fetch;
  fetch.streamChunkSlice = slice;
  std::promise<void> ioProgress;
  auto progressed = ioProgress.get_future();
  client->fetchChunkAsync(
      slice,
      RpcRequest(
          Message::nextRequestId(),
          fetch.toTransportMessage().toReadOnlyByteBuffer()),
      [](auto&&, auto&&) {},
      [&](auto&&, auto&&) {
        // The socket reports readErr synchronously from the close write.
        // Release the last transport owner in the resulting callback.
        client.reset();
        loop->runInEventBaseThreadAlwaysEnqueue(
            [&] { ioProgress.set_value(); });
      });

  protocol::BufferStreamEnd close;
  close.streamId = 42;
  std::promise<bool> writeResult;
  auto written = writeResult.get_future();
  client->submitStreamClose(
      RpcRequest(
          Message::nextRequestId(),
          close.toTransportMessage().toReadOnlyByteBuffer()),
      std::chrono::steady_clock::now() + MS(3000),
      [&](bool success) { writeResult.set_value(success); });

  const auto deadline = std::chrono::steady_clock::now() + MS(3000);
  if (progressed.wait_until(deadline) != std::future_status::ready ||
      written.wait_until(deadline) != std::future_status::ready ||
      written.get() ||
      stopped.wait_until(deadline) != std::future_status::ready) {
    std::fputs(
        "Close failure did not finish and release its I/O loop\n", stderr);
    std::_Exit(EXIT_FAILURE);
  }
  std::_Exit(EXIT_SUCCESS);
}

void exerciseRetiredClientAtProcessExit() {
  // Bound the whole child, including a stalled connect or static destructor.
  ::alarm(15);
  std::promise<void> ioStopped;
  static auto stopped = ioStopped.get_future();
  // Register before the factory so this runs after its destructor. Wait for
  // the queued teardown instead of letting process exit mask a late failure.
  ASSERT_EQ(
      std::atexit([] {
        if (stopped.wait_for(MS(3000)) != std::future_status::ready) {
          std::_Exit(EXIT_FAILURE);
        }
        stopped.get();
        std::fputs("Retired client released at exit\n", stderr);
      }),
      0);

  auto conf = std::make_shared<conf::CelebornConf>();
  conf->registerProperty(conf::CelebornConf::kNetworkIoClientThreads, "1");
  conf->registerProperty(
      conf::CelebornConf::kNetworkIoNumConnectionsPerPeer, "1");
  static TransportClientFactory factory(conf);
  folly::File listener(::socket(AF_INET, SOCK_STREAM, 0), true);
  sockaddr_storage address;
  const auto size = folly::SocketAddress("127.0.0.1", 0).getAddress(&address);
  ASSERT_EQ(
      ::bind(listener.fd(), reinterpret_cast<sockaddr*>(&address), size), 0);
  ASSERT_EQ(::listen(listener.fd(), 1), 0);
  folly::SocketAddress bound;
  bound.setFromLocalAddress(folly::NetworkSocket::fromFd(listener.fd()));

  // Replacing the first retired client initializes the release executor
  // after the factory. Leave the second retired client in the pool at exit.
  folly::EventBase* loop = nullptr;
  for (int i = 0; i < 2; ++i) {
    auto client = factory.createClient("127.0.0.1", bound.getPort());
    folly::File peer(::accept(listener.fd(), nullptr, nullptr), true);
    auto retired = std::make_shared<std::promise<folly::EventBase*>>();
    auto failed = retired->get_future();
    protocol::ChunkFetchRequest fetch;
    fetch.streamChunkSlice = {42, 0, 0, 1024};
    client->fetchChunkAsync(
        fetch.streamChunkSlice,
        RpcRequest(
            Message::nextRequestId(),
            fetch.toTransportMessage().toReadOnlyByteBuffer()),
        [](auto&&, auto&&) { std::_Exit(EXIT_FAILURE); },
        [retired](auto&&, auto&&) {
          retired->set_value(
              folly::EventBaseManager::get()->getExistingEventBase());
        });
    ASSERT_EQ(::shutdown(peer.fd(), SHUT_RDWR), 0);
    ASSERT_EQ(failed.wait_for(MS(3000)), std::future_status::ready);
    loop = failed.get();
    ASSERT_NE(loop, nullptr);
    ASSERT_FALSE(client->active());
    loop->runInEventBaseThreadAndWait([] {});
  }
  loop->runOnDestruction(
      [signal = std::move(ioStopped)]() mutable { signal.set_value(); });
  // Unlike _Exit, exit runs the static factory's destructor in this child.
  std::exit(EXIT_SUCCESS);
}
} // namespace

TEST(TransportClientDeathTest, closeWriteCanFailWhileFetchReleasesClient) {
  // A regression can stall both the I/O thread and its teardown.
  ::testing::GTEST_FLAG(death_test_style) = "threadsafe";
  ASSERT_EXIT(
      exerciseSynchronousCloseWriteFailure(),
      ::testing::ExitedWithCode(EXIT_SUCCESS),
      "");
}

TEST(TransportClientDeathTest, releasesRetiredClientAtProcessExit) {
  ::testing::GTEST_FLAG(death_test_style) = "threadsafe";
  ASSERT_EXIT(
      exerciseRetiredClientAtProcessExit(),
      ::testing::ExitedWithCode(EXIT_SUCCESS),
      "Retired client released at exit");
}

TEST_F(TransportClientTest, sendRpcRequestSync) {
  auto mockDispatcher = std::make_unique<MockDispatcher>();
  auto rawMockDispatcher = mockDispatcher.get();
  const auto timeoutInterval = MS(10000);
  const auto sleepInterval = MS(100);
  TransportClient client(nullptr, std::move(mockDispatcher), timeoutInterval);

  const long requestId = 1001;
  const std::string requestBody = "test-request-body";
  auto rpcRequest = std::make_unique<RpcRequest>(
      requestId, toReadOnlyByteBuffer(requestBody));
  std::unique_ptr<RpcResponse> receivedRpcResponse;
  std::thread syncThread([&]() {
    auto responseMsg = client.sendRpcRequestSync(*rpcRequest, timeoutInterval);
    receivedRpcResponse = std::make_unique<RpcResponse>(responseMsg);
  });
  std::this_thread::sleep_for(sleepInterval);

  auto sentMsg = rawMockDispatcher->getSentMsg();
  EXPECT_EQ(sentMsg->type(), Message::RPC_REQUEST);
  auto sentRpcRequest = dynamic_cast<RpcRequest*>(sentMsg.get());
  EXPECT_EQ(sentRpcRequest->body()->remainingSize(), requestBody.size());
  EXPECT_EQ(
      sentRpcRequest->body()->readToString(requestBody.size()), requestBody);

  // The response is not received yet.
  EXPECT_FALSE(receivedRpcResponse);
  const std::string responseBody = "test-response-body";
  auto rpcResponse = std::make_unique<RpcResponse>(
      requestId, toReadOnlyByteBuffer(responseBody));
  rawMockDispatcher->receiveMsg(std::move(rpcResponse));

  syncThread.join();
  // The response is received.
  EXPECT_TRUE(receivedRpcResponse);
  EXPECT_EQ(receivedRpcResponse->body()->remainingSize(), responseBody.size());
  EXPECT_EQ(
      receivedRpcResponse->body()->readToString(responseBody.size()),
      responseBody);
}

TEST_F(TransportClientTest, sendRpcRequestSyncTimeout) {
  auto mockDispatcher = std::make_unique<MockDispatcher>();
  auto rawMockDispatcher = mockDispatcher.get();
  const auto timeoutInterval = MS(200);
  const auto sleepInterval = MS(100);
  TransportClient client(nullptr, std::move(mockDispatcher), timeoutInterval);

  const long requestId = 1001;
  const std::string requestBody = "test-request-body";
  auto rpcRequest = std::make_unique<RpcRequest>(
      requestId, toReadOnlyByteBuffer(requestBody));
  std::unique_ptr<RpcResponse> receivedRpcResponse;
  bool timeoutHappened = false;
  std::thread syncThread([&]() {
    try {
      auto responseMsg =
          client.sendRpcRequestSync(*rpcRequest, timeoutInterval);
      receivedRpcResponse = std::make_unique<RpcResponse>(responseMsg);
    } catch (std::exception e) {
      timeoutHappened = true;
    }
  });
  std::this_thread::sleep_for(sleepInterval);

  auto sentMsg = rawMockDispatcher->getSentMsg();
  EXPECT_EQ(sentMsg->type(), Message::RPC_REQUEST);
  auto sentRpcRequest = dynamic_cast<RpcRequest*>(sentMsg.get());
  EXPECT_EQ(sentRpcRequest->body()->remainingSize(), requestBody.size());
  EXPECT_EQ(
      sentRpcRequest->body()->readToString(requestBody.size()), requestBody);

  // The response is not received yet.
  EXPECT_FALSE(receivedRpcResponse);

  syncThread.join();
  // Not response received, should be timeout.
  EXPECT_FALSE(receivedRpcResponse);
  EXPECT_TRUE(timeoutHappened);
}

// The retriable classification the dispatcher attaches to a recoverable
// transport failure must survive TransportClient's public API, otherwise no
// caller can tell such a failure apart from a terminal one.
TEST_F(TransportClientTest, sendRpcRequestSyncPreservesRetriableFailure) {
  auto mockDispatcher = std::make_unique<MockDispatcher>();
  mockDispatcher->setConnectionClosed();
  TransportClient client(nullptr, std::move(mockDispatcher), MS(10000));

  const long requestId = 1001;
  auto rpcRequest = std::make_unique<RpcRequest>(
      requestId, toReadOnlyByteBuffer("test-request-body"));

  bool failed = false;
  bool retriable = false;
  try {
    client.sendRpcRequestSync(*rpcRequest, MS(10000));
  } catch (const std::exception& e) {
    failed = true;
    retriable = failedRetriably(&e);
  }
  EXPECT_TRUE(failed);
  EXPECT_TRUE(retriable);
}

TEST_F(TransportClientTest, pushDataAsyncPreservesRetriableFailure) {
  auto mockDispatcher = std::make_unique<MockDispatcher>();
  mockDispatcher->setConnectionClosed();
  TransportClient client(nullptr, std::move(mockDispatcher), MS(10000));
  auto mockRpcResponseCallback = std::make_shared<MockRpcResponseCallback>();

  auto pushData = std::make_unique<PushData>(
      /*requestId=*/1001,
      /*mode=*/2,
      "test-shuffle-key",
      "test-partition-id",
      toReadOnlyByteBuffer("test-request-body"));
  client.pushDataAsync(*pushData, MS(10000), mockRpcResponseCallback);

  auto onFailureException = mockRpcResponseCallback->getOnFailureException();
  EXPECT_FALSE(mockRpcResponseCallback->getOnSuccessBuffer());
  ASSERT_TRUE(onFailureException);
  EXPECT_TRUE(failedRetriably(onFailureException.get()));
}

TEST_F(TransportClientTest, fetchChunkAsyncPreservesRetriableFailure) {
  auto mockDispatcher = std::make_unique<MockDispatcher>();
  mockDispatcher->setConnectionClosed();
  TransportClient client(nullptr, std::move(mockDispatcher), MS(10000));

  const protocol::StreamChunkSlice streamChunkSlice{1, 2, 3, 4};
  auto rpcRequest = std::make_unique<RpcRequest>(
      /*requestId=*/1001, toReadOnlyByteBuffer("test-request-body"));
  std::unique_ptr<memory::ReadOnlyByteBuffer> onSuccessBuffer;
  FetchChunkSuccessCallback onSuccess =
      [&](protocol::StreamChunkSlice slice,
          std::unique_ptr<memory::ReadOnlyByteBuffer> buffer) {
        onSuccessBuffer = std::move(buffer);
      };
  std::unique_ptr<std::exception> onFailureException;
  FetchChunkFailureCallback onFailure =
      [&](protocol::StreamChunkSlice slice,
          std::unique_ptr<std::exception> exception) {
        onFailureException = std::move(exception);
      };

  client.fetchChunkAsync(streamChunkSlice, *rpcRequest, onSuccess, onFailure);

  EXPECT_FALSE(onSuccessBuffer);
  ASSERT_TRUE(onFailureException);
  EXPECT_TRUE(failedRetriably(onFailureException.get()));
}

TEST_F(TransportClientTest, sendRpcRequestWithoutResponse) {
  auto mockDispatcher = std::make_unique<MockDispatcher>();
  auto rawMockDispatcher = mockDispatcher.get();
  const auto timeoutInterval = MS(10000);
  TransportClient client(nullptr, std::move(mockDispatcher), timeoutInterval);

  const long requestId = 1001;
  const std::string requestBody = "test-request-body";
  auto rpcRequest = std::make_unique<RpcRequest>(
      requestId, toReadOnlyByteBuffer(requestBody));
  client.sendRpcRequestWithoutResponse(*rpcRequest);

  auto sentMsg = rawMockDispatcher->getSentMsg();
  EXPECT_EQ(sentMsg->type(), Message::RPC_REQUEST);
  auto sentRpcRequest = dynamic_cast<RpcRequest*>(sentMsg.get());
  EXPECT_EQ(sentRpcRequest->body()->remainingSize(), requestBody.size());
  EXPECT_EQ(
      sentRpcRequest->body()->readToString(requestBody.size()), requestBody);
}

TEST_F(TransportClientTest, pushDataAsyncSuccess) {
  // Construct mock utils.
  auto mockDispatcher = std::make_unique<MockDispatcher>();
  auto rawMockDispatcher = mockDispatcher.get();
  TransportClient client(nullptr, std::move(mockDispatcher), MS(10000));
  auto mockRpcResponseCallback = std::make_shared<MockRpcResponseCallback>();

  // Construct toSend PushData.
  const long requestId = 1001;
  const uint8_t mode = 2;
  const std::string shuffleKey = "test-shuffle-key";
  const std::string partitionUniqueId = "test-partition-id";
  const std::string requestBody = "test-request-body";
  auto pushData = std::make_unique<PushData>(
      requestId,
      mode,
      shuffleKey,
      partitionUniqueId,
      toReadOnlyByteBuffer(requestBody));

  // Send pushData via client, check that the sentPushData is identical to
  // original pushData.
  client.pushDataAsync(*pushData, MS(10000), mockRpcResponseCallback);
  auto sentMsg = rawMockDispatcher->getSentMsg();
  EXPECT_EQ(sentMsg->type(), Message::PUSH_DATA);
  auto sentPushData = dynamic_cast<PushData*>(sentMsg.get());
  EXPECT_EQ(sentPushData->requestId(), requestId);
  EXPECT_EQ(sentPushData->mode(), mode);
  EXPECT_EQ(sentPushData->shuffleKey(), shuffleKey);
  EXPECT_EQ(sentPushData->partitionUniqueId(), partitionUniqueId);
  EXPECT_EQ(sentPushData->body()->remainingSize(), requestBody.size());
  EXPECT_EQ(
      sentPushData->body()->readToString(requestBody.size()), requestBody);
  EXPECT_FALSE(mockRpcResponseCallback->getOnSuccessBuffer());

  // Construct response and make dispatcher receive it.
  const std::string responseBody = "test-response-body";
  auto rpcResponse = std::make_unique<RpcResponse>(
      requestId, toReadOnlyByteBuffer(responseBody));
  rawMockDispatcher->receiveMsg(std::move(rpcResponse));

  // Check the received message.
  auto onSuccessBuffer = mockRpcResponseCallback->getOnSuccessBuffer();
  auto onFailureException = mockRpcResponseCallback->getOnFailureException();
  EXPECT_TRUE(onSuccessBuffer);
  EXPECT_FALSE(onFailureException);
  EXPECT_EQ(onSuccessBuffer->remainingSize(), responseBody.size());
  EXPECT_EQ(onSuccessBuffer->readToString(responseBody.size()), responseBody);
}

TEST_F(TransportClientTest, pushDataAsyncFailure) {
  // Construct mock utils.
  auto mockDispatcher = std::make_unique<MockDispatcher>();
  auto rawMockDispatcher = mockDispatcher.get();
  TransportClient client(nullptr, std::move(mockDispatcher), MS(10000));
  auto mockRpcResponseCallback = std::make_shared<MockRpcResponseCallback>();

  // Construct toSend PushData.
  const long requestId = 1001;
  const uint8_t mode = 2;
  const std::string shuffleKey = "test-shuffle-key";
  const std::string partitionUniqueId = "test-partition-id";
  const std::string requestBody = "test-request-body";
  auto pushData = std::make_unique<PushData>(
      requestId,
      mode,
      shuffleKey,
      partitionUniqueId,
      toReadOnlyByteBuffer(requestBody));

  // Send pushData via client, check that the sentPushData is identical to
  // original pushData.
  client.pushDataAsync(*pushData, MS(10000), mockRpcResponseCallback);
  auto sentMsg = rawMockDispatcher->getSentMsg();
  EXPECT_EQ(sentMsg->type(), Message::PUSH_DATA);
  auto sentPushData = dynamic_cast<PushData*>(sentMsg.get());
  EXPECT_EQ(sentPushData->requestId(), requestId);
  EXPECT_EQ(sentPushData->mode(), mode);
  EXPECT_EQ(sentPushData->shuffleKey(), shuffleKey);
  EXPECT_EQ(sentPushData->partitionUniqueId(), partitionUniqueId);
  EXPECT_EQ(sentPushData->body()->remainingSize(), requestBody.size());
  EXPECT_EQ(
      sentPushData->body()->readToString(requestBody.size()), requestBody);
  EXPECT_FALSE(mockRpcResponseCallback->getOnSuccessBuffer());

  // Construct failure and make dispatcher receive it.
  auto rpcFailure = std::make_unique<RpcFailure>(requestId, "failure-msg-body");
  rawMockDispatcher->receiveMsg(std::move(rpcFailure));

  // Check the received message.
  auto onSuccessBuffer = mockRpcResponseCallback->getOnSuccessBuffer();
  auto onFailureException = mockRpcResponseCallback->getOnFailureException();
  EXPECT_FALSE(onSuccessBuffer);
  EXPECT_TRUE(onFailureException);
}

TEST_F(TransportClientTest, pushDataAsyncTimeout) {
  // Construct mock utils.
  auto mockDispatcher = std::make_unique<MockDispatcher>();
  auto rawMockDispatcher = mockDispatcher.get();
  TransportClient client(nullptr, std::move(mockDispatcher), MS(10000));
  auto mockRpcResponseCallback = std::make_shared<MockRpcResponseCallback>();

  // Construct toSend PushData.
  const long requestId = 1001;
  const uint8_t mode = 2;
  const std::string shuffleKey = "test-shuffle-key";
  const std::string partitionUniqueId = "test-partition-id";
  const std::string requestBody = "test-request-body";
  auto pushData = std::make_unique<PushData>(
      requestId,
      mode,
      shuffleKey,
      partitionUniqueId,
      toReadOnlyByteBuffer(requestBody));

  // Send pushData via client, check that the sentPushData is identical to
  // original pushData.
  auto timeoutInterval = MS(100);
  client.pushDataAsync(*pushData, timeoutInterval, mockRpcResponseCallback);
  auto sentMsg = rawMockDispatcher->getSentMsg();
  EXPECT_EQ(sentMsg->type(), Message::PUSH_DATA);
  auto sentPushData = dynamic_cast<PushData*>(sentMsg.get());
  EXPECT_EQ(sentPushData->requestId(), requestId);
  EXPECT_EQ(sentPushData->mode(), mode);
  EXPECT_EQ(sentPushData->shuffleKey(), shuffleKey);
  EXPECT_EQ(sentPushData->partitionUniqueId(), partitionUniqueId);
  EXPECT_EQ(sentPushData->body()->remainingSize(), requestBody.size());
  EXPECT_EQ(
      sentPushData->body()->readToString(requestBody.size()), requestBody);
  EXPECT_FALSE(mockRpcResponseCallback->getOnSuccessBuffer());

  // Wait for timeout.
  std::this_thread::sleep_for(timeoutInterval * 3);

  // Check the received message.
  auto onSuccessBuffer = mockRpcResponseCallback->getOnSuccessBuffer();
  auto onFailureException = mockRpcResponseCallback->getOnFailureException();
  EXPECT_FALSE(onSuccessBuffer);
  EXPECT_TRUE(onFailureException);
}

TEST_F(TransportClientTest, fetchChunkAsyncSuccess) {
  auto mockDispatcher = std::make_unique<MockDispatcher>();
  auto rawMockDispatcher = mockDispatcher.get();
  TransportClient client(nullptr, std::move(mockDispatcher), MS(10000));

  const protocol::StreamChunkSlice streamChunkSlice{1, 2, 3, 4};
  const long requestId = 1001;
  const std::string requestBody = "test-request-body";
  auto rpcRequest = std::make_unique<RpcRequest>(
      requestId, toReadOnlyByteBuffer(requestBody));
  protocol::StreamChunkSlice onSuccessStreamChunkSlice;
  std::unique_ptr<memory::ReadOnlyByteBuffer> onSuccessBuffer;
  FetchChunkSuccessCallback onSuccess =
      [&](protocol::StreamChunkSlice slice,
          std::unique_ptr<memory::ReadOnlyByteBuffer> buffer) {
        onSuccessStreamChunkSlice = slice;
        onSuccessBuffer = std::move(buffer);
      };
  protocol::StreamChunkSlice onFailureStreamChunkSlice;
  std::unique_ptr<std::exception> onFailureException;
  FetchChunkFailureCallback onFailure =
      [&](protocol::StreamChunkSlice slice,
          std::unique_ptr<std::exception> exception) {
        onFailureStreamChunkSlice = slice;
        onFailureException = std::move(exception);
      };

  client.fetchChunkAsync(streamChunkSlice, *rpcRequest, onSuccess, onFailure);
  auto sentMsg = rawMockDispatcher->getSentMsg();
  EXPECT_EQ(sentMsg->type(), Message::RPC_REQUEST);
  auto sentRpcRequest = dynamic_cast<RpcRequest*>(sentMsg.get());
  EXPECT_EQ(sentRpcRequest->body()->remainingSize(), requestBody.size());
  EXPECT_EQ(
      sentRpcRequest->body()->readToString(requestBody.size()), requestBody);
  // The response is not received yet.
  EXPECT_FALSE(onSuccessBuffer);

  const std::string responseBody = "test-response-body";
  auto chunkFetchSuccess = std::make_unique<ChunkFetchSuccess>(
      streamChunkSlice, toReadOnlyByteBuffer(responseBody));
  rawMockDispatcher->receiveMsg(std::move(chunkFetchSuccess));

  // The response is received.
  EXPECT_TRUE(onSuccessBuffer);
  EXPECT_FALSE(onFailureException);
  EXPECT_EQ(onSuccessBuffer->remainingSize(), responseBody.size());
  EXPECT_EQ(onSuccessBuffer->readToString(responseBody.size()), responseBody);
}

TEST_F(TransportClientTest, fetchChunkAsyncFailure) {
  auto mockDispatcher = std::make_unique<MockDispatcher>();
  auto rawMockDispatcher = mockDispatcher.get();
  TransportClient client(nullptr, std::move(mockDispatcher), MS(10000));

  const protocol::StreamChunkSlice streamChunkSlice{1, 2, 3, 4};
  const long requestId = 1001;
  const std::string requestBody = "test-request-body";
  auto rpcRequest = std::make_unique<RpcRequest>(
      requestId, toReadOnlyByteBuffer(requestBody));
  protocol::StreamChunkSlice onSuccessStreamChunkSlice;
  std::unique_ptr<memory::ReadOnlyByteBuffer> onSuccessBuffer;
  FetchChunkSuccessCallback onSuccess =
      [&](protocol::StreamChunkSlice slice,
          std::unique_ptr<memory::ReadOnlyByteBuffer> buffer) {
        onSuccessStreamChunkSlice = slice;
        onSuccessBuffer = std::move(buffer);
      };
  protocol::StreamChunkSlice onFailureStreamChunkSlice;
  std::unique_ptr<std::exception> onFailureException;
  FetchChunkFailureCallback onFailure =
      [&](protocol::StreamChunkSlice slice,
          std::unique_ptr<std::exception> exception) {
        onFailureStreamChunkSlice = slice;
        onFailureException = std::move(exception);
      };

  client.fetchChunkAsync(streamChunkSlice, *rpcRequest, onSuccess, onFailure);
  auto sentMsg = rawMockDispatcher->getSentMsg();
  EXPECT_EQ(sentMsg->type(), Message::RPC_REQUEST);
  auto sentRpcRequest = dynamic_cast<RpcRequest*>(sentMsg.get());
  EXPECT_EQ(sentRpcRequest->body()->remainingSize(), requestBody.size());
  EXPECT_EQ(
      sentRpcRequest->body()->readToString(requestBody.size()), requestBody);
  // The response is not received yet.
  EXPECT_FALSE(onSuccessBuffer);

  auto chunkFetchFailure = std::make_unique<ChunkFetchFailure>(
      streamChunkSlice, "test-error-string");
  rawMockDispatcher->receiveMsg(std::move(chunkFetchFailure));

  // The failure is received.
  EXPECT_TRUE(onFailureException);
  EXPECT_FALSE(onSuccessBuffer);
}
