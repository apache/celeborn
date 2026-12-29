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

#include <zlib.h>
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>

#include <folly/Portability.h>
#if defined(__aarch64__) && defined(__ARM_FEATURE_CRC32) && \
    (__BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__)
#include <arm_acle.h>
#elif FOLLY_SSE_PREREQ(4, 2)
#include <folly/CpuId.h>
#include <folly/hash/Checksum.h>
#endif

namespace celeborn {
namespace client {
namespace compress {

struct ZstdTrait {
  static constexpr char kMagic[] =
      {'Z', 'S', 'T', 'D', 'B', 'l', 'o', 'c', 'k'};
  static constexpr int kMagicLength = sizeof(kMagic);

  static constexpr int kHeaderLength = kMagicLength + 1 + 4 + 4 + 4;

  static constexpr int kCompressionMethodRaw = 0x10;
  static constexpr int kCompressionMethodZstd = 0x30;

  static uint32_t computeCrc32(const uint8_t* data, size_t len) {
    if (len == 0) {
      return 0;
    }
#if defined(__aarch64__) && defined(__ARM_FEATURE_CRC32) && \
    (__BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__)
    uint32_t crc = ~0U;
    while (len >= sizeof(uint64_t)) {
      uint64_t word;
      std::memcpy(&word, data, sizeof(word));
      crc = __crc32d(crc, word);
      data += sizeof(word);
      len -= sizeof(word);
    }
    while (len-- > 0) {
      crc = __crc32b(crc, *data++);
    }
    return ~crc;
#elif FOLLY_SSE_PREREQ(4, 2)
    static const bool kHasHwCrc32 = [] {
      const folly::CpuId id;
      return id.sse42() && id.pclmuldq();
    }();
    if (kHasHwCrc32) {
      return folly::crc32_type(data, len);
    }
#endif
    uLong check = ::crc32(0L, Z_NULL, 0);
    while (len > 0) {
      const auto chunk = static_cast<uInt>(
          std::min<size_t>(len, std::numeric_limits<uInt>::max()));
      check = ::crc32(check, data, chunk);
      data += chunk;
      len -= chunk;
    }
    return static_cast<uint32_t>(check);
  }
};

} // namespace compress
} // namespace client
} // namespace celeborn
