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

package org.apache.celeborn.service.deploy.worker.storage;

import java.io.IOException;
import java.nio.ByteBuffer;

import org.apache.hadoop.fs.ByteBufferReadable;
import org.apache.hadoop.fs.FSDataInputStream;

public class DfsStreamUtils {

  private DfsStreamUtils() {}

  /**
   * Fills the remaining bytes of {@code buffer} from {@code stream}.
   *
   * <p>{@link FSDataInputStream#read(ByteBuffer)} throws {@link UnsupportedOperationException} when
   * the wrapped stream is not {@link ByteBufferReadable}, which is the case for ABFS (ADLS Gen2) in
   * Hadoop 3.3.x. Such streams are read through a byte array instead.
   */
  public static void readFully(FSDataInputStream stream, ByteBuffer buffer, String path)
      throws IOException {
    if (stream.getWrappedStream() instanceof ByteBufferReadable) {
      while (buffer.hasRemaining()) {
        if (-1 == stream.read(buffer)) {
          throw eof(stream, buffer, path);
        }
      }
      return;
    }
    if (buffer.hasArray()) {
      while (buffer.hasRemaining()) {
        int read =
            stream.read(
                buffer.array(), buffer.arrayOffset() + buffer.position(), buffer.remaining());
        if (read == -1) {
          throw eof(stream, buffer, path);
        }
        buffer.position(buffer.position() + read);
      }
      return;
    }
    byte[] tmp = new byte[Math.min(buffer.remaining(), 64 * 1024)];
    while (buffer.hasRemaining()) {
      int read = stream.read(tmp, 0, Math.min(tmp.length, buffer.remaining()));
      if (read == -1) {
        throw eof(stream, buffer, path);
      }
      buffer.put(tmp, 0, read);
    }
  }

  private static IOException eof(FSDataInputStream stream, ByteBuffer buffer, String path)
      throws IOException {
    return new IOException(
        "Unexpected EOF, file name : "
            + path
            + " position :"
            + stream.getPos()
            + " buffer size :"
            + buffer.limit());
  }
}
