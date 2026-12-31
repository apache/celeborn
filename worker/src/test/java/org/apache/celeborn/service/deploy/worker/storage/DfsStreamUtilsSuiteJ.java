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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;

import org.apache.hadoop.fs.ByteBufferReadable;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.PositionedReadable;
import org.apache.hadoop.fs.Seekable;
import org.junit.Test;

public class DfsStreamUtilsSuiteJ {

  /** Like ABFS in Hadoop 3.3.x: seekable and positioned, but not ByteBufferReadable. */
  private static class PlainStream extends ByteArrayInputStream
      implements Seekable, PositionedReadable {
    // Returns at most this many bytes per read, to exercise partial reads.
    private final int maxChunk;

    PlainStream(byte[] data, int maxChunk) {
      super(data);
      this.maxChunk = maxChunk;
    }

    @Override
    public synchronized int read(byte[] b, int off, int len) {
      return super.read(b, off, Math.min(len, maxChunk));
    }

    @Override
    public synchronized void seek(long position) {
      pos = (int) position;
    }

    @Override
    public synchronized long getPos() {
      return pos;
    }

    @Override
    public boolean seekToNewSource(long targetPos) {
      return false;
    }

    @Override
    public int read(long position, byte[] b, int off, int len) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void readFully(long position, byte[] b, int off, int len) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void readFully(long position, byte[] b) {
      throw new UnsupportedOperationException();
    }
  }

  private static class ByteBufferStream extends PlainStream implements ByteBufferReadable {
    ByteBufferStream(byte[] data, int maxChunk) {
      super(data, maxChunk);
    }

    @Override
    public synchronized int read(ByteBuffer buf) {
      if (pos >= count) {
        return -1;
      }
      int n = Math.min(Math.min(buf.remaining(), count - pos), 7);
      buf.put(this.buf, pos, n);
      pos += n;
      return n;
    }
  }

  private static byte[] data(int size) {
    byte[] bytes = new byte[size];
    for (int i = 0; i < size; i++) {
      bytes[i] = (byte) (i * 31);
    }
    return bytes;
  }

  private static byte[] contents(ByteBuffer buffer) {
    buffer.flip();
    byte[] out = new byte[buffer.remaining()];
    buffer.get(out);
    return out;
  }

  private static byte[] slice(byte[] data, int from, int to) {
    byte[] out = new byte[to - from];
    System.arraycopy(data, from, out, 0, out.length);
    return out;
  }

  @Test
  public void testReadWithoutByteBufferReadable() throws IOException {
    byte[] data = data(200_000);
    FSDataInputStream heapIn = new FSDataInputStream(new PlainStream(data, 4096));
    heapIn.seek(10);
    ByteBuffer heap = ByteBuffer.allocate(150_000);
    DfsStreamUtils.readFully(heapIn, heap, "heap");
    assertArrayEquals(slice(data, 10, 150_010), contents(heap));

    FSDataInputStream directIn = new FSDataInputStream(new PlainStream(data, 4096));
    directIn.seek(5);
    ByteBuffer direct = ByteBuffer.allocateDirect(150_000);
    DfsStreamUtils.readFully(directIn, direct, "direct");
    assertArrayEquals(slice(data, 5, 150_005), contents(direct));
  }

  @Test
  public void testReadWithByteBufferReadable() throws IOException {
    byte[] data = data(1000);
    FSDataInputStream in = new FSDataInputStream(new ByteBufferStream(data, 4096));
    ByteBuffer buffer = ByteBuffer.allocate(1000);
    DfsStreamUtils.readFully(in, buffer, "bb");
    assertArrayEquals(data, contents(buffer));
  }

  @Test
  public void testUnexpectedEof() {
    byte[] data = data(100);
    IOException plain =
        assertThrows(
            IOException.class,
            () ->
                DfsStreamUtils.readFully(
                    new FSDataInputStream(new PlainStream(data, 4096)),
                    ByteBuffer.allocate(101),
                    "plain"));
    assertTrue(plain.getMessage().contains("Unexpected EOF"));
    IOException direct =
        assertThrows(
            IOException.class,
            () ->
                DfsStreamUtils.readFully(
                    new FSDataInputStream(new PlainStream(data, 4096)),
                    ByteBuffer.allocateDirect(101),
                    "direct"));
    assertTrue(direct.getMessage().contains("Unexpected EOF"));
  }
}
