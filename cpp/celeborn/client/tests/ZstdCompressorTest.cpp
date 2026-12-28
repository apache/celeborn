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

#include <gtest/gtest.h>
#include <zlib.h>
#include <cstring>

#include "celeborn/client/compress/ZstdCompressor.h"
#include "client/compress/ZstdDecompressor.h"

using namespace celeborn;
using namespace celeborn::client;
using namespace celeborn::protocol;

TEST(ZstdCompressorTest, ComputeCrc32MatchesZlib) {
  EXPECT_EQ(compress::ZstdTrait::computeCrc32(nullptr, 0), 0U);
  const std::string kStandardVector = "123456789";
  EXPECT_EQ(
      compress::ZstdTrait::computeCrc32(
          reinterpret_cast<const uint8_t*>(kStandardVector.data()),
          kStandardVector.size()),
      0xCBF43926U);

  std::vector<uint8_t> buffer(65537 + 16);
  for (size_t i = 0; i < buffer.size(); ++i) {
    buffer[i] = static_cast<uint8_t>((i * 131 + 17) & 0xFF);
  }

  const std::vector<size_t> sizes = {0,   1,   2,   3,   4,   7,   8,    15,
                                     16,  17,  31,  32,  33,  63,  64,   65,
                                     127, 128, 129, 511, 512, 513, 4096, 65537};
  for (size_t alignOffset = 0; alignOffset < 16; ++alignOffset) {
    const uint8_t* ptr = buffer.data() + alignOffset;
    for (size_t len : sizes) {
      const uLong expected =
          ::crc32(::crc32(0L, Z_NULL, 0), ptr, static_cast<uInt>(len));
      EXPECT_EQ(
          compress::ZstdTrait::computeCrc32(ptr, len),
          static_cast<uint32_t>(expected))
          << "Mismatch at alignOffset=" << alignOffset << ", len=" << len;
    }
  }
}

TEST(ZstdCompressorTest, CompressAndDecompressLargePayloadWithOffsets) {
  constexpr int kSrcOffset = 7;
  constexpr int kDstOffset = 11;
  constexpr int kDecompOffset = 5;
  constexpr int kPayloadLen = 65537;

  std::vector<uint8_t> src(kSrcOffset + kPayloadLen);
  for (int i = 0; i < kPayloadLen; ++i) {
    src[kSrcOffset + i] = (i % 16 < 10)
        ? static_cast<uint8_t>((i / 16) & 0xFF)
        : static_cast<uint8_t>((i * 73 + 19) & 0xFF);
  }

  compress::ZstdCompressor compressor(1);
  std::vector<uint8_t> compressed(
      kDstOffset + compressor.getDstCapacity(kPayloadLen));
  const size_t written = compressor.compress(
      src.data(), kSrcOffset, kPayloadLen, compressed.data(), kDstOffset);
  ASSERT_GT(written, static_cast<size_t>(compress::ZstdTrait::kHeaderLength));

  const uLong expectedCrc = ::crc32(
      ::crc32(0L, Z_NULL, 0),
      src.data() + kSrcOffset,
      static_cast<uInt>(kPayloadLen));
  uint32_t wireCrc = 0;
  std::memcpy(
      &wireCrc,
      compressed.data() + kDstOffset + compress::ZstdTrait::kMagicLength + 9,
      sizeof(wireCrc));
  EXPECT_EQ(wireCrc, static_cast<uint32_t>(expectedCrc));

  compress::ZstdDecompressor decompressor;
  const int origLen =
      decompressor.getOriginalLen(compressed.data() + kDstOffset);
  ASSERT_EQ(origLen, kPayloadLen);
  std::vector<uint8_t> decompressed(kDecompOffset + origLen);
  const int decoded = decompressor.decompress(
      compressed.data() + kDstOffset, decompressed.data(), kDecompOffset);
  EXPECT_EQ(decoded, kPayloadLen);
  EXPECT_EQ(
      std::memcmp(
          src.data() + kSrcOffset,
          decompressed.data() + kDecompOffset,
          kPayloadLen),
      0);
}

TEST(ZstdCompressorTest, CompressWithZstd) {
  for (int compressionLevel = -5; compressionLevel <= 22; compressionLevel++) {
    compress::ZstdCompressor compressor(compressionLevel);
    const std::string toCompressData =
        "Helloooooooooooo Celeborn!!!!!!!!!!!!!!";

    const auto maxLength = compressor.getDstCapacity(toCompressData.size());
    std::vector<uint8_t> compressedData(maxLength);
    compressor.compress(
        reinterpret_cast<const uint8_t*>(toCompressData.data()),
        0,
        toCompressData.size(),
        compressedData.data(),
        0);

    compress::ZstdDecompressor decompressor;
    const auto oriLength = decompressor.getOriginalLen(compressedData.data());
    std::vector<uint8_t> decompressedData(oriLength + 1);
    decompressedData[oriLength] = '\0';
    const bool success = decompressor.decompress(
        compressedData.data(), decompressedData.data(), 0);
    EXPECT_TRUE(success);
    EXPECT_EQ(reinterpret_cast<char*>(decompressedData.data()), toCompressData);
  }
}

TEST(ZstdCompressorTest, CompressWithRaw) {
  for (int compressionLevel = -5; compressionLevel <= 22; compressionLevel++) {
    compress::ZstdCompressor compressor(compressionLevel);
    const std::string toCompressData = "Hello Celeborn!";

    const auto maxLength = compressor.getDstCapacity(toCompressData.size());
    std::vector<uint8_t> compressedData(maxLength);
    compressor.compress(
        reinterpret_cast<const uint8_t*>(toCompressData.data()),
        0,
        toCompressData.size(),
        compressedData.data(),
        0);

    compress::ZstdDecompressor decompressor;
    const auto oriLength = decompressor.getOriginalLen(compressedData.data());
    std::vector<uint8_t> decompressedData(oriLength + 1);
    decompressedData[oriLength] = '\0';
    const bool success = decompressor.decompress(
        compressedData.data(), decompressedData.data(), 0);
    EXPECT_TRUE(success);
    EXPECT_EQ(reinterpret_cast<char*>(decompressedData.data()), toCompressData);
  }
}
