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

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.Channels;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.channel.DefaultFileRegion;
import io.netty.handler.stream.ChunkedStream;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.celeborn.common.meta.DiskFileInfo;
import org.apache.celeborn.common.meta.ReduceFileMeta;
import org.apache.celeborn.common.network.util.TransportConf;

public class FileSegmentManagedBufferSuiteJ {
  @Rule public TemporaryFolder temporary = new TemporaryFolder();
  private final TransportConf conf = mock(TransportConf.class);

  private ManagedBuffer chunk(Path root, Path file) {
    DiskFileInfo info =
        new DiskFileInfo(null, new ReduceFileMeta(Arrays.asList(0L, 4L)), file.toString());
    info.setLocalStorageRoot(root);
    return new FileChunkBuffers(info, conf).chunk(0, 1, 2);
  }

  @Test
  public void configuredRootAliasPreservesOffsetsAndLazyTransfer() throws Exception {
    Path target = temporary.newFolder("storage").toPath();
    Path root = Files.createSymbolicLink(target.resolveSibling("alias"), target);
    Path file = Files.createDirectories(root.resolve("app/1")).resolve("0-0-0");
    Files.write(file, new byte[] {0, 1, 2, 3});
    ManagedBuffer buffer = chunk(root, file);
    when(conf.memoryMapBytes()).thenReturn(32);
    assertEquals(1, buffer.nioByteBuffer().get());
    try (InputStream stream = buffer.createInputStream()) {
      assertEquals(1, stream.read());
      assertEquals(2, stream.read());
      assertEquals(-1, stream.read());
    }
    for (boolean lazy : new boolean[] {true, false}) {
      when(conf.lazyFileDescriptor()).thenReturn(lazy);
      DefaultFileRegion region = (DefaultFileRegion) buffer.convertToNetty();
      try {
        assertEquals(!lazy, region.isOpen());
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        assertEquals(2, region.transferTo(Channels.newChannel(out), 0));
        assertArrayEquals(new byte[] {1, 2}, out.toByteArray());
      } finally {
        region.release();
      }
      assertFalse(region.isOpen());
    }
  }

  @Test
  public void relativeAndAbsolutePathsPreserveTheChunkForSsl() throws Exception {
    Path root = Paths.get("").toAbsolutePath().relativize(temporary.newFolder("root").toPath());
    Path file = Files.createDirectories(root.resolve("app/1")).resolve("0-0-0");
    Files.write(file, new byte[] {0, 1, 2, 3});
    when(conf.maxSslEncryptedBlockSize()).thenReturn(32);
    ChunkedStream ssl = (ChunkedStream) chunk(root, file.toAbsolutePath()).convertToNettyForSsl();
    try {
      ByteBuf bytes = ssl.readChunk(UnpooledByteBufAllocator.DEFAULT);
      try {
        assertEquals(2, bytes.readableBytes());
        assertEquals(1, bytes.readByte());
        assertEquals(2, bytes.readByte());
      } finally {
        bytes.release();
      }
      assertTrue(ssl.isEndOfInput());
    } finally {
      ssl.close();
    }
    try (InputStream stream = chunk(root.toAbsolutePath(), file).createInputStream()) {
      assertEquals(1, stream.read());
    }
  }

  @Test
  public void rejectStreamOffsetPastEndOfFile() throws Exception {
    Path root = temporary.newFolder("root").toPath();
    Path file = Files.createFile(Files.createDirectories(root.resolve("app/1")).resolve("0-0-0"));
    IOException failure = assertThrows(IOException.class, chunk(root, file)::createInputStream);
    assertTrue(failure.getCause() instanceof EOFException);
  }

  @Test
  public void checkDirectoriesWhenTheQueuedRegionActuallyOpens() throws Exception {
    Path root = temporary.newFolder("root").toPath();
    Path file = Files.createDirectories(root.resolve("app/1")).resolve("0-0-0");
    Files.write(file, new byte[] {0, 1, 2, 3});
    ManagedBuffer buffer = chunk(root, file);
    when(conf.lazyFileDescriptor()).thenReturn(true);
    DefaultFileRegion queued = (DefaultFileRegion) buffer.convertToNetty();
    try {
      Path moved = Files.move(file.getParent(), root.resolve("old"));
      Files.createSymbolicLink(file.getParent(), moved);
      assertThrows(IOException.class, queued::open);
      assertFalse(queued.isOpen());
      assertRejected(buffer);
    } finally {
      queued.release();
    }
  }

  @Test
  public void rejectSubstitutedFilesAndUnrelatedRoots() throws Exception {
    Path root = temporary.newFolder("root").toPath();
    Path file = Files.createDirectories(root.resolve("app/1")).resolve("0-0-0");
    Path target = Files.write(root.resolve("data"), new byte[] {0, 1, 2, 3});
    Files.createSymbolicLink(file, target);
    assertRejected(chunk(root, file));
    Files.delete(file);
    Files.move(target, file);
    assertRejected(chunk(root.resolveSibling("unrelated"), file));
    Path moved = Files.move(root.resolve("app"), root.resolve("old"));
    Files.createSymbolicLink(root.resolve("app"), moved);
    assertRejected(chunk(root, file));
  }

  private void assertRejected(ManagedBuffer buffer) {
    when(conf.lazyFileDescriptor()).thenReturn(false);
    assertThrows(IOException.class, buffer::nioByteBuffer);
    assertThrows(IOException.class, buffer::createInputStream);
    assertThrows(IOException.class, buffer::convertToNetty);
    assertThrows(IOException.class, buffer::convertToNettyForSsl);
  }
}
