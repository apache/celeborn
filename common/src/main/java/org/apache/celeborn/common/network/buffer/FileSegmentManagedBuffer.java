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

package org.apache.celeborn.common.network.buffer;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.Path;

import io.netty.channel.DefaultFileRegion;
import io.netty.handler.stream.ChunkedStream;

import org.apache.celeborn.common.network.util.LimitedInputStream;
import org.apache.celeborn.common.network.util.TransportConf;
import org.apache.celeborn.common.util.FileChannelUtils;
import org.apache.celeborn.common.util.JavaUtils;

/** A {@link ManagedBuffer} backed by a segment in a file. */
public final class FileSegmentManagedBuffer extends ManagedBuffer {
  private final TransportConf conf;
  private final File file;
  private final Path root;
  private final long offset;
  private final long length;

  public FileSegmentManagedBuffer(TransportConf conf, File file, long offset, long length) {
    this(conf, file, offset, length, null);
  }

  FileSegmentManagedBuffer(TransportConf conf, File file, long offset, long length, Path root) {
    this.root = root;
    this.conf = conf;
    this.file = file;
    this.offset = offset;
    this.length = length;
  }

  @Override
  public long size() {
    return length;
  }

  @Override
  public ByteBuffer nioByteBuffer() throws IOException {
    FileChannel channel = null;
    try {
      channel = FileChannelUtils.openReadableFileChannel(file.getPath(), root);
      // Just copy the buffer if it's sufficiently small, as memory mapping has a high overhead.
      if (length < conf.memoryMapBytes()) {
        ByteBuffer buf = ByteBuffer.allocate((int) length);
        channel.position(offset);
        while (buf.remaining() != 0) {
          if (channel.read(buf) == -1) {
            throw new IOException(
                String.format(
                    "Reached EOF before filling buffer\n" + "offset=%s\nfile=%s\nbuf.remaining=%s",
                    offset, file.getAbsoluteFile(), buf.remaining()));
          }
        }
        buf.flip();
        return buf;
      } else {
        return channel.map(FileChannel.MapMode.READ_ONLY, offset, length);
      }
    } catch (IOException e) {
      String errorMessage = "Error in reading " + this;
      try {
        if (channel != null) {
          long size = channel.size();
          errorMessage = "Error in reading " + this + " (actual file length " + size + ")";
        }
      } catch (IOException ignored) {
        // ignore
      }
      throw new IOException(errorMessage, e);
    } finally {
      JavaUtils.closeQuietly(channel);
    }
  }

  @Override
  public InputStream createInputStream() throws IOException {
    FileChannel channel = null;
    boolean shouldClose = true;
    try {
      channel = FileChannelUtils.openReadableFileChannel(file.getPath(), root);
      // On Java 8, skipping on the channel's input stream reads all preceding bytes.
      if (offset > 0) {
        if (offset > channel.size()) {
          throw new EOFException("Chunk offset " + offset + " exceeds file size");
        }
        channel.position(offset);
      }
      InputStream r = new LimitedInputStream(Channels.newInputStream(channel), length);
      shouldClose = false;
      return r;
    } catch (IOException e) {
      String errorMessage = "Error in reading " + this;
      if (channel != null) {
        long size = file.length();
        errorMessage = "Error in reading " + this + " (actual file length " + size + ")";
      }
      throw new IOException(errorMessage, e);
    } finally {
      if (shouldClose) {
        JavaUtils.closeQuietly(channel);
      }
    }
  }

  @Override
  public ManagedBuffer retain() {
    return this;
  }

  @Override
  public ManagedBuffer release() {
    return this;
  }

  @Override
  public Object convertToNetty() throws IOException {
    if (conf.lazyFileDescriptor()) {
      // Netty opens lazy regions only when a queued transfer reaches the socket. Keep the
      // DefaultFileRegion type so native transports can still use sendfile.
      return new DefaultFileRegion(file, offset, length) {
        @Override
        public void open() throws IOException {
          if (!isOpen() && refCnt() > 0) {
            FileChannelUtils.checkShuffleFile(root, file.toPath());
          }
          super.open();
        }
      };
    } else {
      FileChannel fileChannel = FileChannelUtils.openReadableFileChannel(file.getPath(), root);
      return new DefaultFileRegion(fileChannel, offset, length);
    }
  }

  @Override
  public Object convertToNettyForSsl() throws IOException {
    // Cannot use zero-copy with SSL
    return new ChunkedStream(createInputStream(), conf.maxSslEncryptedBlockSize());
  }

  public File getFile() {
    return file;
  }

  public long getOffset() {
    return offset;
  }

  public long getLength() {
    return length;
  }

  @Override
  public String toString() {
    return "FileSegmentManagedBuffer[file="
        + file
        + ",offset="
        + offset
        + ",length="
        + length
        + "]";
  }
}
