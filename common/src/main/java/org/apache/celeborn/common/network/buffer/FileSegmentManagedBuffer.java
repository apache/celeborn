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
import java.nio.channels.WritableByteChannel;
import java.nio.file.Path;

import com.google.common.base.Preconditions;
import io.netty.buffer.ByteBufAllocator;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.DefaultFileRegion;
import io.netty.handler.stream.ChunkedInput;
import io.netty.handler.stream.ChunkedStream;
import io.netty.util.IllegalReferenceCountException;

import org.apache.celeborn.common.network.util.AbstractFileRegion;
import org.apache.celeborn.common.network.util.LimitedInputStream;
import org.apache.celeborn.common.network.util.TransportConf;
import org.apache.celeborn.common.util.FileChannelUtils;
import org.apache.celeborn.common.util.JavaUtils;

/** A {@link ManagedBuffer} backed by a segment in a file. */
public final class FileSegmentManagedBuffer extends ManagedBuffer {
  private final TransportConf conf;
  private final File file;
  private final Path storageRoot;
  private final long offset;
  private final long length;

  public FileSegmentManagedBuffer(TransportConf conf, File file, long offset, long length) {
    this(conf, file, null, offset, length);
  }

  FileSegmentManagedBuffer(
      TransportConf conf, File file, Path storageRoot, long offset, long length) {
    this.storageRoot = storageRoot;
    Preconditions.checkArgument(
        offset >= 0 && length >= 0, "File segment offset and length must be nonnegative");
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
      channel = FileChannelUtils.openReadableFileChannel(file.getPath(), storageRoot);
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
      channel = FileChannelUtils.openReadableFileChannel(file.getPath(), storageRoot);
      if (offset > 0) {
        if (offset > channel.size()) {
          throw new EOFException("File segment starts past the end of the file");
        }
        // Skipping on the channel's input stream reads and discards the prefix on Java 8.
        channel.position(offset);
      }
      InputStream stream = new LimitedInputStream(Channels.newInputStream(channel), length);
      shouldClose = false;
      return stream;
    } catch (IOException e) {
      throw new IOException("Error in reading " + this, e);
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
      return new LazyFileRegion();
    }
    return openFileRegion();
  }

  private DefaultFileRegion openFileRegion() throws IOException {
    return new DefaultFileRegion(
        FileChannelUtils.openReadableFileChannel(file.getPath(), storageRoot), offset, length);
  }

  /**
   * Native transports require a DefaultFileRegion for sendfile. In lazy mode, hold the queue
   * position until Netty completes the region write. The callback resumes the channel's writer.
   */
  public Object convertToNettyForNativeWrite(Runnable resumeTransfer) throws IOException {
    if (!conf.lazyFileDescriptor()) {
      return openFileRegion();
    }
    return new ChunkedInput<DefaultFileRegion>() {
      private boolean emitted;
      private boolean finished;

      @Override
      public DefaultFileRegion readChunk(ByteBufAllocator allocator) throws IOException {
        if (emitted) return null;
        DefaultFileRegion result =
            new NativeFileRegion(
                FileChannelUtils.openReadableFileChannel(file.getPath(), storageRoot),
                offset,
                length,
                () -> {
                  finished = true;
                  resumeTransfer.run();
                });
        emitted = true;
        return result;
      }

      @Override
      public DefaultFileRegion readChunk(ChannelHandlerContext ctx) throws IOException {
        return readChunk(ctx.alloc());
      }

      @Override
      public boolean isEndOfInput() {
        return finished;
      }

      @Override
      public long length() {
        return length;
      }

      @Override
      public long progress() {
        return finished ? length : 0;
      }

      @Override
      public void close() {
        // Netty owns the emitted region and closes its channel after the write.
        emitted = true;
      }
    };
  }

  /** File region sent directly by the native transport with a successful-write callback. */
  public static final class NativeFileRegion extends DefaultFileRegion {
    private final Runnable onSuccess;

    private NativeFileRegion(FileChannel channel, long offset, long length, Runnable onSuccess) {
      super(channel, offset, length);
      this.onSuccess = onSuccess;
    }

    public void writeSucceeded() {
      onSuccess.run();
    }
  }

  private final class LazyFileRegion extends AbstractFileRegion {
    private DefaultFileRegion region;

    @Override
    public long position() {
      return offset;
    }

    @Override
    public long count() {
      return length;
    }

    @Override
    public synchronized long transferred() {
      return region == null ? 0 : region.transferred();
    }

    @Override
    public synchronized long transferTo(WritableByteChannel target, long position)
        throws IOException {
      if (refCnt() == 0) {
        throw new IllegalReferenceCountException(0);
      }
      if (region == null) {
        region = openFileRegion();
      }
      return region.transferTo(target, position);
    }

    @Override
    protected synchronized void deallocate() {
      if (region != null) {
        region.release();
      }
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
