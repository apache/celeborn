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

package org.apache.celeborn.client.read;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.buffer.UnpooledHeapByteBuf;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.network.buffer.NettyManagedBuffer;
import org.apache.celeborn.common.network.client.ChunkReceivedCallback;
import org.apache.celeborn.common.network.client.TransportClient;
import org.apache.celeborn.common.network.client.TransportClientFactory;
import org.apache.celeborn.common.protocol.PartitionLocation;
import org.apache.celeborn.common.protocol.PbStreamHandler;

public class WorkerPartitionReaderSuiteJ {
  private WorkerPartitionReader reader;
  private ChunkReceivedCallback pendingFetch;
  private ByteBuf firstChunk;

  @Before
  public void setUp() throws Exception {
    TransportClientFactory factory = mock(TransportClientFactory.class);
    TransportClient client = mock(TransportClient.class);
    when(factory.createClient(anyString(), anyInt())).thenReturn(client);
    when(client.isActive()).thenReturn(true);
    // Return the first chunk and keep the second fetch in flight.
    doAnswer(
            invocation -> {
              int index = invocation.getArgument(1);
              ChunkReceivedCallback callback = invocation.getArgument(3);
              if (index == 0) {
                deliver(callback, index, Unpooled.buffer(1));
              } else {
                pendingFetch = callback;
              }
              return null;
            })
        .when(client)
        .fetchChunk(anyLong(), anyInt(), anyLong(), any(ChunkReceivedCallback.class));
    reader =
        new WorkerPartitionReader(
            new CelebornConf(),
            "app-1",
            new PartitionLocation(0, 0, "localhost", 1, 2, 3, 4, PartitionLocation.Mode.PRIMARY),
            PbStreamHandler.newBuilder().setStreamId(1L).setNumChunks(2).build(),
            factory,
            0,
            1,
            0,
            1,
            mock(MetricsCallback.class),
            -1,
            -1,
            Optional.empty());
    firstChunk = reader.next();
  }

  @After
  public void tearDown() {
    firstChunk.release();
  }

  private static void deliver(ChunkReceivedCallback callback, int index, ByteBuf chunk) {
    try {
      callback.onSuccess(index, new NettyManagedBuffer(chunk));
    } finally {
      // The transport drops its reference when the callback returns.
      chunk.release();
    }
  }

  @Test
  public void testCloseReleasesOnlyQueuedChunks() {
    ByteBuf chunk = Unpooled.buffer(1);
    deliver(pendingFetch, 1, chunk);
    assertEquals(1, chunk.refCnt());
    reader.close();
    assertEquals(0, chunk.refCnt());
    assertEquals(1, firstChunk.refCnt());
  }

  @Test
  public void testConcurrentCloseReleasesQueuedChunkOnce() throws Exception {
    CountDownLatch deallocating = new CountDownLatch(1);
    CountDownLatch resume = new CountDownLatch(1);
    ByteBuf chunk =
        new UnpooledHeapByteBuf(UnpooledByteBufAllocator.DEFAULT, 1, 1) {
          @Override
          protected void deallocate() {
            // The first close has dropped the last reference but has not returned from release().
            deallocating.countDown();
            try {
              assertTrue(resume.await(5, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new AssertionError(e);
            } finally {
              super.deallocate();
            }
          }
        };
    deliver(pendingFetch, 1, chunk);
    FutureTask<Void> firstClose = new FutureTask<>(reader::close, null);
    new Thread(firstClose).start();
    try {
      assertTrue(deallocating.await(5, TimeUnit.SECONDS));
      // The second close must not find the same chunk in the queue.
      reader.close();
    } finally {
      resume.countDown();
      firstClose.get(5, TimeUnit.SECONDS);
    }
    assertEquals(0, chunk.refCnt());
  }

  @Test
  public void testChunkArrivingAfterClose() {
    reader.close();
    ByteBuf chunk = Unpooled.buffer(1);
    deliver(pendingFetch, 1, chunk);
    assertEquals(0, chunk.refCnt());
  }

  @Test
  public void testCloseWhileRetainingChunk() throws Exception {
    FutureTask<Void> close = new FutureTask<>(reader::close, null);
    Thread closer = new Thread(close);
    ByteBuf chunk =
        new UnpooledHeapByteBuf(UnpooledByteBufAllocator.DEFAULT, 1, 1) {
          @Override
          public ByteBuf retain() {
            super.retain();
            // Start close after the closed check and before the chunk is queued.
            closer.start();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!close.isDone() && closer.getState() != Thread.State.BLOCKED) {
              assertTrue("close did not reach closeLock", System.nanoTime() < deadline);
              try {
                closer.join(10);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
              }
            }
            return this;
          }
        };
    deliver(pendingFetch, 1, chunk);
    close.get(5, TimeUnit.SECONDS);
    assertEquals(0, chunk.refCnt());
  }
}
