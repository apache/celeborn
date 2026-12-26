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

package org.apache.celeborn.common.util;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import org.apache.celeborn.common.util.ShuffleBlockInfoUtils.ShuffleBlockInfo;

public class ShuffleBlockInfoUtilsTest {
  private CompositeByteBuf sortedByteBuf;
  private CompositeByteBuf targetByteBuf;
  private long shuffleChunkSize;

  @Before
  public void setUp() {
    sortedByteBuf = Unpooled.compositeBuffer();
    targetByteBuf = Unpooled.compositeBuffer();
    shuffleChunkSize = 100L;
  }

  @Test
  public void testSliceSortedBufferByMapRangeCase1() {
    Map<Integer, List<ShuffleBlockInfo>> indexMap = new HashMap<>();

    indexMap.put(0, Arrays.asList(new ShuffleBlockInfo(0, 50), new ShuffleBlockInfo(50, 30)));
    indexMap.put(1, Arrays.asList(new ShuffleBlockInfo(0, 20), new ShuffleBlockInfo(20, 30)));

    for (ShuffleBlockInfo blockInfo :
        indexMap.values().stream().flatMap(List::stream).toArray(ShuffleBlockInfo[]::new)) {
      byte[] data = new byte[(int) blockInfo.length];
      Arrays.fill(data, (byte) blockInfo.offset); // Fill data with offset value for simplicity
      sortedByteBuf.addComponents(Unpooled.wrappedBuffer(data));
    }

    ShuffleBlockInfoUtils.sliceSortedBufferByMapRange(
        0, 1, indexMap, sortedByteBuf, targetByteBuf, shuffleChunkSize);

    Assert.assertEquals(
        "Unexpected number of components in target buffer", 1, targetByteBuf.numComponents());
  }

  @Test
  public void testSliceSortedBufferByMapRangeCase2() {
    Map<Integer, List<ShuffleBlockInfo>> indexMap = new HashMap<>();

    indexMap.put(0, Arrays.asList(new ShuffleBlockInfo(0, 50), new ShuffleBlockInfo(50, 50)));
    indexMap.put(1, Arrays.asList(new ShuffleBlockInfo(0, 20), new ShuffleBlockInfo(20, 30)));

    for (ShuffleBlockInfo blockInfo :
        indexMap.values().stream().flatMap(List::stream).toArray(ShuffleBlockInfo[]::new)) {
      byte[] data = new byte[(int) blockInfo.length];
      Arrays.fill(data, (byte) blockInfo.offset); // Fill data with offset value for simplicity
      sortedByteBuf.addComponents(Unpooled.wrappedBuffer(data));
    }

    ShuffleBlockInfoUtils.sliceSortedBufferByMapRange(
        0, 1, indexMap, sortedByteBuf, targetByteBuf, shuffleChunkSize);

    Assert.assertEquals(
        "Unexpected number of components in target buffer", 1, targetByteBuf.numComponents());
  }

  @Test
  public void testSliceSortedBufferByMapRangeCase3() {
    Map<Integer, List<ShuffleBlockInfo>> indexMap = new HashMap<>();

    indexMap.put(0, Arrays.asList(new ShuffleBlockInfo(0, 50), new ShuffleBlockInfo(50, 51)));
    indexMap.put(1, Arrays.asList(new ShuffleBlockInfo(0, 20), new ShuffleBlockInfo(20, 30)));

    for (ShuffleBlockInfo blockInfo :
        indexMap.values().stream().flatMap(List::stream).toArray(ShuffleBlockInfo[]::new)) {
      byte[] data = new byte[(int) blockInfo.length];
      Arrays.fill(data, (byte) blockInfo.offset); // Fill data with offset value for simplicity
      sortedByteBuf.addComponents(Unpooled.wrappedBuffer(data));
    }

    ShuffleBlockInfoUtils.sliceSortedBufferByMapRange(
        0, 1, indexMap, sortedByteBuf, targetByteBuf, shuffleChunkSize);

    Assert.assertEquals(
        "Unexpected number of components in target buffer", 1, targetByteBuf.numComponents());
  }

  @Test
  public void testSliceSortedBufferByMapRangeCase4() {
    Map<Integer, List<ShuffleBlockInfo>> indexMap = new HashMap<>();

    indexMap.put(
        0,
        Arrays.asList(
            new ShuffleBlockInfo(0, 50),
            new ShuffleBlockInfo(50, 51),
            new ShuffleBlockInfo(101, 49),
            new ShuffleBlockInfo(150, 51)));
    indexMap.put(1, Arrays.asList(new ShuffleBlockInfo(0, 20), new ShuffleBlockInfo(20, 30)));

    for (ShuffleBlockInfo blockInfo :
        indexMap.values().stream().flatMap(List::stream).toArray(ShuffleBlockInfo[]::new)) {
      byte[] data = new byte[(int) blockInfo.length];
      Arrays.fill(data, (byte) blockInfo.offset); // Fill data with offset value for simplicity
      sortedByteBuf.addComponents(Unpooled.wrappedBuffer(data));
    }

    ShuffleBlockInfoUtils.sliceSortedBufferByMapRange(
        0, 1, indexMap, sortedByteBuf, targetByteBuf, shuffleChunkSize);

    Assert.assertEquals(
        "Unexpected number of components in target buffer", 2, targetByteBuf.numComponents());
  }

  @Test
  public void testSliceSortedBufferByMapRangeSplitsEveryChunk() {
    Map<Integer, List<ShuffleBlockInfo>> indexMap = new HashMap<>();
    List<ShuffleBlockInfo> blocks = new ArrayList<>();
    for (int i = 0; i < 6; i++) {
      blocks.add(new ShuffleBlockInfo(i * 60, 60));
    }
    indexMap.put(0, blocks);
    sortedByteBuf.addComponents(true, Unpooled.wrappedBuffer(new byte[360]));

    ShuffleBlockInfoUtils.sliceSortedBufferByMapRange(
        0, 1, indexMap, sortedByteBuf, targetByteBuf, shuffleChunkSize);

    Assert.assertEquals(3, targetByteBuf.numComponents());
    for (int i = 0; i < targetByteBuf.numComponents(); i++) {
      Assert.assertEquals(120, targetByteBuf.component(i).readableBytes());
    }
  }

  @Test
  public void testSliceWithEmptyMap() {
    Map<Integer, List<ShuffleBlockInfo>> indexMap = new HashMap<>();

    ShuffleBlockInfoUtils.sliceSortedBufferByMapRange(
        0, 0, indexMap, sortedByteBuf, targetByteBuf, shuffleChunkSize);

    Assert.assertTrue(
        "Target buffer should remain empty with an empty indexMap",
        targetByteBuf.numComponents() == 0);
  }

  @Test
  public void testSliceSortedBufferByMapRangeWithMaxEndIndex() {
    Map<Integer, List<ShuffleBlockInfo>> indexMap = new HashMap<>();

    indexMap.put(0, Arrays.asList(new ShuffleBlockInfo(0, 50), new ShuffleBlockInfo(50, 30)));
    indexMap.put(1, Arrays.asList(new ShuffleBlockInfo(0, 20), new ShuffleBlockInfo(20, 30)));

    for (ShuffleBlockInfo blockInfo :
        indexMap.values().stream().flatMap(List::stream).toArray(ShuffleBlockInfo[]::new)) {
      byte[] data = new byte[(int) blockInfo.length];
      Arrays.fill(data, (byte) blockInfo.offset); // Fill data with offset value for simplicity
      sortedByteBuf.addComponents(Unpooled.wrappedBuffer(data));
    }

    // A full re-read passes endMapIndex == Integer.MAX_VALUE. It must be clamped to
    // maxMapIndex + 1 instead of looping up to Integer.MAX_VALUE, and must produce
    // exactly the same result as an explicit full-range read.
    CompositeByteBuf targetByteBufWithMaxEndIndex = Unpooled.compositeBuffer();
    ShuffleBlockInfoUtils.sliceSortedBufferByMapRange(
        0,
        Integer.MAX_VALUE,
        indexMap,
        sortedByteBuf,
        targetByteBufWithMaxEndIndex,
        shuffleChunkSize);

    ShuffleBlockInfoUtils.sliceSortedBufferByMapRange(
        0, 2, indexMap, sortedByteBuf, targetByteBuf, shuffleChunkSize);

    Assert.assertEquals(
        "Unexpected number of components in target buffer",
        targetByteBuf.numComponents(),
        targetByteBufWithMaxEndIndex.numComponents());
    // addComponent does not advance the target's writerIndex, so readableBytes() on the
    // composite buffers is always 0. Compare the per-component bytes instead.
    long expectedBytes = 50 + 30 + 20 + 30;
    Assert.assertEquals(
        "Unexpected sliced bytes for full re-read",
        expectedBytes,
        totalComponentBytes(targetByteBufWithMaxEndIndex));
    Assert.assertEquals(
        "Full re-read must produce the same bytes as an explicit full-range read",
        totalComponentBytes(targetByteBuf),
        totalComponentBytes(targetByteBufWithMaxEndIndex));
    for (int i = 0; i < targetByteBuf.numComponents(); i++) {
      Assert.assertEquals(
          "Component " + i + " content mismatch",
          targetByteBuf.component(i),
          targetByteBufWithMaxEndIndex.component(i));
    }
  }

  private static long totalComponentBytes(CompositeByteBuf buf) {
    long total = 0;
    for (int i = 0; i < buf.numComponents(); i++) {
      total += buf.component(i).readableBytes();
    }
    return total;
  }
}
