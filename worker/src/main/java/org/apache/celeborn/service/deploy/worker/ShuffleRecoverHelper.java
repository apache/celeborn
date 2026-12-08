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

package org.apache.celeborn.service.deploy.worker;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;

import scala.Tuple2;

import org.apache.celeborn.common.util.Utils;
import org.apache.celeborn.service.deploy.worker.shuffledb.StoreVersion;

public abstract class ShuffleRecoverHelper {
  protected final String SHUFFLE_KEY_PREFIX = "SHUFFLE-KEY;";
  private final byte[] shuffleKeyPrefixBytes = SHUFFLE_KEY_PREFIX.getBytes(StandardCharsets.UTF_8);
  protected StoreVersion CURRENT_VERSION = new StoreVersion(1, 0);

  protected byte[] dbShuffleKey(String shuffleKey) {
    return (SHUFFLE_KEY_PREFIX + shuffleKey).getBytes(StandardCharsets.UTF_8);
  }

  protected boolean isDbShuffleKey(byte[] key) {
    if (key.length < shuffleKeyPrefixBytes.length) {
      return false;
    }
    for (int i = 0; i < shuffleKeyPrefixBytes.length; i++) {
      if (key[i] != shuffleKeyPrefixBytes[i]) {
        return false;
      }
    }
    return true;
  }

  protected String parseDbShuffleKey(byte[] key) throws CharacterCodingException {
    int offset = shuffleKeyPrefixBytes.length;
    String shuffleKey =
        StandardCharsets.UTF_8
            .newDecoder()
            .decode(ByteBuffer.wrap(key, offset, key.length - offset))
            .toString();
    Tuple2<String, Object> identity = Utils.splitShuffleKey(shuffleKey);
    Utils.validateApplicationId(identity._1());
    if (!shuffleKey.equals(Utils.makeShuffleKey(identity._1(), (Integer) identity._2()))) {
      throw new IllegalArgumentException("Noncanonical shuffle recovery key");
    }
    return shuffleKey;
  }
}
