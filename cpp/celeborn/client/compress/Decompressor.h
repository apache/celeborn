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

#include <cstddef>
#include <cstdint>
#include <memory>

#include "celeborn/protocol/CompressionCodec.h"

namespace celeborn {
namespace client {
namespace compress {

class Decompressor {
 public:
  virtual ~Decompressor() = default;

  virtual int decompress(const uint8_t* src, uint8_t* dst, int dst_off) = 0;

  virtual int getOriginalLen(const uint8_t* src) = 0;

  // Read the payload length and check that the block fills the outer batch.
  static uint32_t validatedCompressedSize(
      protocol::CompressionCodec codec,
      const uint8_t* src,
      size_t srcSize);

  // Validate the block before allocating its declared output size.
  static int validatedOriginalLen(
      protocol::CompressionCodec codec,
      const uint8_t* src,
      size_t srcSize);

  static std::unique_ptr<Decompressor> createDecompressor(
      protocol::CompressionCodec codec);

 protected:
  static int32_t readIntLE(const uint8_t* buf, const int i) {
    const auto p = buf;
    return (p[i]) | (p[i + 1] << 8) | (p[i + 2] << 16) | (p[i + 3] << 24);
  }
};

} // namespace compress
} // namespace client
} // namespace celeborn
