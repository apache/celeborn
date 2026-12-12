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

#include "celeborn/client/compress/Decompressor.h"

#include <zstd.h>
#include <cstring>
#include <limits>
#include <string_view>

#include "celeborn/client/compress/Lz4Decompressor.h"
#include "celeborn/client/compress/ZstdDecompressor.h"
#include "celeborn/utils/Exceptions.h"

namespace celeborn {
namespace client {
namespace compress {
namespace {
uint32_t readUInt32LE(const uint8_t* data) {
  return uint32_t{data[0]} | (uint32_t{data[1]} << 8) |
      (uint32_t{data[2]} << 16) | (uint32_t{data[3]} << 24);
}
} // namespace

uint32_t Decompressor::validatedCompressedSize(
    protocol::CompressionCodec codec,
    const uint8_t* src,
    size_t srcSize) {
  const bool lz4 = codec == protocol::CompressionCodec::LZ4;
  CELEBORN_CHECK(lz4 || codec == protocol::CompressionCodec::ZSTD);
  const auto magicSize = lz4 ? Lz4Trait::kMagicLength : ZstdTrait::kMagicLength;
  const auto headerSize =
      lz4 ? Lz4Trait::kHeaderLength : ZstdTrait::kHeaderLength;
  CELEBORN_CHECK_GE(
      srcSize, headerSize, "Truncated shuffle compression header");
  const auto compressedSize = readUInt32LE(src + magicSize + 1);
  CELEBORN_CHECK_EQ(
      compressedSize,
      srcSize - headerSize,
      "Shuffle compression payload length mismatch");
  return compressedSize;
}

int Decompressor::validatedOriginalLen(
    protocol::CompressionCodec codec,
    const uint8_t* src,
    size_t srcSize) {
  const auto compressedSize = validatedCompressedSize(codec, src, srcSize);
  const bool lz4 = codec == protocol::CompressionCodec::LZ4;
  const auto magic = lz4
      ? std::string_view(Lz4Trait::kMagic, Lz4Trait::kMagicLength)
      : std::string_view(ZstdTrait::kMagic, ZstdTrait::kMagicLength);
  CELEBORN_CHECK_EQ(
      std::memcmp(src, magic.data(), magic.size()),
      0,
      "Invalid shuffle compression magic");

  const auto* fields = src + magic.size();
  const auto method = fields[0];
  const auto rawMethod =
      lz4 ? Lz4Trait::kCompressionMethodRaw : ZstdTrait::kCompressionMethodRaw;
  const auto compressedMethod =
      lz4 ? Lz4Trait::kCompressionMethodLZ4 : ZstdTrait::kCompressionMethodZstd;
  const bool raw = method == rawMethod;
  CELEBORN_CHECK(
      raw || method == compressedMethod,
      "Unsupported shuffle compression method {}",
      method);

  const auto originalSize = readUInt32LE(fields + 5);
  constexpr auto maxSize = std::numeric_limits<int32_t>::max();
  CELEBORN_CHECK_LE(compressedSize, maxSize, "Invalid compressed shuffle size");
  CELEBORN_CHECK_LE(originalSize, maxSize, "Invalid original shuffle size");
  if (raw) {
    CELEBORN_CHECK_EQ(
        compressedSize, originalSize, "Invalid raw shuffle block sizes");
    return static_cast<int>(originalSize);
  }
  CELEBORN_CHECK_GT(compressedSize, 0, "Empty compressed shuffle block");

  if (lz4) {
    // A length extension byte adds at most 255 bytes to the match length.
    CELEBORN_CHECK_LE(
        originalSize,
        uint64_t{255} * compressedSize,
        "Invalid LZ4 block expansion");
  } else {
    // A Zstd block has a 3-byte header and produces at most 128 KiB.
    constexpr uint64_t maxBlockSize = 128 * 1024;
    CELEBORN_CHECK_LE(
        originalSize,
        (compressedSize / 3) * maxBlockSize,
        "Invalid Zstd block expansion");
    const auto* frame = src + ZstdTrait::kHeaderLength;
    const auto contentSize = ZSTD_getFrameContentSize(frame, compressedSize);
    CELEBORN_CHECK_NE(
        contentSize, ZSTD_CONTENTSIZE_ERROR, "Invalid Zstd frame");
    if (contentSize != ZSTD_CONTENTSIZE_UNKNOWN &&
        contentSize != originalSize) {
      // For concatenated frames, the first frame describes only part of the
      // output.
      const auto firstFrameSize =
          ZSTD_findFrameCompressedSize(frame, compressedSize);
      CELEBORN_CHECK(
          !ZSTD_isError(firstFrameSize) && firstFrameSize < compressedSize &&
              contentSize <= originalSize,
          "Zstd shuffle frame size mismatch");
    }
  }
  return static_cast<int>(originalSize);
}

std::unique_ptr<Decompressor> Decompressor::createDecompressor(
    protocol::CompressionCodec codec) {
  switch (codec) {
    case protocol::CompressionCodec::LZ4:
      return std::make_unique<Lz4Decompressor>();
    case protocol::CompressionCodec::ZSTD:
      return std::make_unique<ZstdDecompressor>();
    default:
      CELEBORN_FAIL("Unknown compression codec.");
  }
}

} // namespace compress
} // namespace client
} // namespace celeborn
