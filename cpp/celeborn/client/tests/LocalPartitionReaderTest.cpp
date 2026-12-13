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

#include <folly/ScopeGuard.h>
#include <gtest/gtest.h>
#include <unistd.h>
#include <cstdlib>
#include <filesystem>
#include <functional>

#include "celeborn/client/reader/LocalPartitionReader.h"
#include "celeborn/network/TransportClient.h"
#include "celeborn/protocol/TransportMessage.h"

using namespace celeborn::client;
using namespace celeborn::conf;
using namespace celeborn::network;
using namespace celeborn::protocol;

namespace {
class StreamHandlerClient : public TransportClient {
 public:
  StreamHandlerClient()
      : TransportClient(
            nullptr,
            std::make_unique<MessageDispatcher>(),
            std::chrono::milliseconds(100)) {}

  RpcResponse sendRpcRequestSync(const RpcRequest& request, celeborn::Timeout)
      override {
    TransportMessage message(STREAM_HANDLER, handler.SerializeAsString());
    return RpcResponse(request.requestId(), message.toReadOnlyByteBuffer());
  }

  void sendRpcRequestWithoutResponse(
      const RpcRequest& request,
      std::function<void(bool)> onWriteComplete) override {
    TransportMessage message(request.body());
    ASSERT_EQ(message.type(), BUFFER_STREAM_END);
    PbBufferStreamEnd end;
    ASSERT_TRUE(end.ParseFromString(message.payload()));
    closedStreamIds.push_back(end.streamid());
    onWriteComplete(true);
  }

  PbStreamHandler handler;
  std::vector<int64_t> closedStreamIds;
};

class LocalPartitionReaderTest : public testing::Test {
 protected:
  LocalPartitionReader::OpenResult tryCreate(
      const std::string& path,
      int32_t numChunks,
      const std::vector<int64_t>& offsets) {
    auto& handler = client->handler;
    handler.Clear();
    handler.set_streamid(42);
    handler.set_fullpath(path);
    handler.set_numchunks(numChunks);
    for (auto offset : offsets) {
      handler.add_chunkoffsets(offset);
    }
    PartitionLocation location{};
    location.storageInfo = std::make_unique<StorageInfo>();
    location.storageInfo->type = StorageInfo::HDD;
    return LocalPartitionReader::tryCreate(
        conf, "test-shuffle", location, 0, 1, client);
  }

  std::shared_ptr<CelebornConf> conf = std::make_shared<CelebornConf>();
  std::shared_ptr<StreamHandlerClient> client =
      std::make_shared<StreamHandlerClient>();
};

TEST_F(LocalPartitionReaderTest, rejectsInvalidChunkOffsets) {
  auto path =
      (std::filesystem::temp_directory_path() / "celeborn-local-offsets-XXXXXX")
          .string();
  const int fd = ::mkstemp(path.data());
  ASSERT_NE(fd, -1);
  SCOPE_EXIT {
    ::close(fd);
    ::unlink(path.c_str());
  };
  ASSERT_EQ(::ftruncate(fd, 8), 0);

  struct TestCase {
    const char* name;
    int32_t numChunks;
    std::vector<int64_t> offsets;
  };
  for (const auto& test : std::vector<TestCase>{
           {"negative chunk count", -1, {}},
           {"missing offset", 2, {0, 4}},
           {"extra offset", 1, {0, 4, 8}},
           {"negative first offset", 1, {-1, 4}},
           {"end beyond file", 1, {0, 9}},
           {"equal offsets", 2, {0, 4, 4}},
           {"decreasing offsets", 2, {0, 4, 3}}}) {
    SCOPED_TRACE(test.name);
    client->closedStreamIds.clear();
    auto result = tryCreate(path, test.numChunks, test.offsets);
    EXPECT_EQ(result.status, LocalPartitionReader::OpenStatus::LocalReadFailed);
    EXPECT_EQ(result.reader, nullptr);
    EXPECT_EQ(client->closedStreamIds, std::vector<int64_t>{42});
  }
}

TEST_F(LocalPartitionReaderTest, acceptsEmptyStreamWithoutFile) {
  auto result = tryCreate("", 0, {});
  ASSERT_EQ(result.status, LocalPartitionReader::OpenStatus::Opened);
  ASSERT_NE(result.reader, nullptr);
  EXPECT_FALSE(result.reader->hasNext());
  EXPECT_TRUE(client->closedStreamIds.empty());
  result.reader.reset();
  EXPECT_EQ(client->closedStreamIds, std::vector<int64_t>{42});
}
} // namespace
