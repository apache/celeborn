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
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SecureDirectoryStream;

import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.channel.DefaultFileRegion;
import io.netty.channel.FileRegion;
import io.netty.handler.stream.ChunkedInput;
import org.junit.Assume;
import org.junit.Test;

import org.apache.celeborn.common.network.buffer.FileSegmentManagedBuffer.NativeFileRegion;
import org.apache.celeborn.common.network.util.TransportConf;

public class FileSegmentManagedBufferSuiteJ {
  @Test
  public void readsTheRequestedSliceAndDefersOpeningUntilTransfer() throws Exception {
    Path root = Files.createTempDirectory("reduce-fetch-").toRealPath();
    Path file = root.resolve("data");
    try (DirectoryStream<Path> stream = Files.newDirectoryStream(root)) {
      Assume.assumeTrue(stream instanceof SecureDirectoryStream);
      TransportConf conf = mock(TransportConf.class);
      FileSegmentManagedBuffer segment = new FileSegmentManagedBuffer(conf, file.toFile(), 1, 2);
      assertThrows(IOException.class, segment::convertToNetty);
      when(conf.lazyFileDescriptor()).thenReturn(true);
      FileRegion unused = (FileRegion) segment.convertToNetty();
      assertTrue(unused.release());
      FileRegion lazy = (FileRegion) segment.convertToNetty();
      ChunkedInput<?> nativeWrite =
          (ChunkedInput<?>) segment.convertToNettyForNativeWrite(() -> {});
      try {
        assertFalse(nativeWrite.isEndOfInput());
        Files.write(file, new byte[] {1, 2, 3, 4});
        try (InputStream in = segment.createInputStream()) {
          assertEquals(2, in.read());
          assertEquals(3, in.read());
          assertEquals(-1, in.read());
        }
        FileSegmentManagedBuffer atEnd = new FileSegmentManagedBuffer(conf, file.toFile(), 4, 0);
        try (InputStream in = atEnd.createInputStream()) {
          assertEquals(-1, in.read());
        }
        FileSegmentManagedBuffer pastEnd = new FileSegmentManagedBuffer(conf, file.toFile(), 5, 1);
        assertTrue(
            assertThrows(IOException.class, pastEnd::createInputStream).getCause()
                instanceof EOFException);
        assertRegion(lazy);
        NativeFileRegion nativeRegion =
            (NativeFileRegion) nativeWrite.readChunk(UnpooledByteBufAllocator.DEFAULT);
        try {
          assertRegion(nativeRegion);
          assertFalse(nativeWrite.isEndOfInput());
          assertNull(nativeWrite.readChunk(UnpooledByteBufAllocator.DEFAULT));
        } finally {
          nativeRegion.release();
        }
        nativeRegion.writeSucceeded();
        assertTrue(nativeWrite.isEndOfInput());
        when(conf.lazyFileDescriptor()).thenReturn(false);
        FileRegion eager = (DefaultFileRegion) segment.convertToNetty();
        try {
          assertRegion(eager);
        } finally {
          eager.release();
        }
        for (int threshold : new int[] {0, 1024}) {
          when(conf.memoryMapBytes()).thenReturn(threshold);
          assertEquals(ByteBuffer.wrap(new byte[] {2, 3}), segment.nioByteBuffer());
        }
      } finally {
        lazy.release();
        nativeWrite.close();
      }
    } finally {
      Files.deleteIfExists(file);
      Files.delete(root);
    }
  }

  private static void assertRegion(FileRegion region) throws IOException {
    ByteArrayOutputStream result = new ByteArrayOutputStream();
    assertEquals(1, region.position());
    assertEquals(2, region.count());
    assertEquals(2, region.transferTo(Channels.newChannel(result), 0));
    assertEquals(2, region.transferred());
    assertArrayEquals(new byte[] {2, 3}, result.toByteArray());
  }
}
