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

package org.apache.celeborn.common.network.util;

import com.google.common.base.Preconditions;

public interface FrameDecoder {
  String HANDLER_NAME = "frameDecoder";
  // Message size + Msg type + Body size
  int HEADER_SIZE = 4 + 1 + 4;

  /** Validate the lengths from the wire header before reserving storage for either section. */
  static long validateFrameSize(int msgSize, int bodySize) {
    Preconditions.checkArgument(msgSize >= 0, "Negative message size: %s", msgSize);
    Preconditions.checkArgument(bodySize >= 0, "Negative body size: %s", bodySize);
    long frameSize = (long) msgSize + bodySize;
    Preconditions.checkArgument(frameSize < Integer.MAX_VALUE, "Too large frame: %s", frameSize);
    Preconditions.checkArgument(frameSize > 0, "Frame length should be positive: %s", frameSize);
    return frameSize;
  }
}
