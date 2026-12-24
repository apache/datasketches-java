/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.datasketches.sampling;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import java.lang.foreign.MemorySegment;

import org.apache.datasketches.common.AllocationTracker;
import org.apache.datasketches.common.ArrayOfLongsSerDe;
import org.apache.datasketches.common.ByteArrayUtil;
import org.apache.datasketches.common.ResizeFactor;
import org.apache.datasketches.common.SketchesArgumentException;
import org.testng.annotations.Test;

/**
 * Checks that corrupt VarOptItemsSketch images are rejected without large allocations.
 */
public class VarOptCorruptImageTest {
  private static final int K_INT = 4;
  private static final int N_LONG = 8;
  private static final int H_COUNT_INT = 16;
  private final ArrayOfLongsSerDe serDe = new ArrayOfLongsSerDe();

  private byte[] image(final int k, final int n, final ResizeFactor rf) {
    final VarOptItemsSketch<Long> sk = VarOptItemsSketch.newInstance(k, rf);
    for (long i = 0; i < n; i++) { sk.update(i, 1.0 + (i % 7)); }
    return sk.toByteArray(serDe);
  }

  private void checkRejected(final byte[] bytes) {
    final long allocated = AllocationTracker.allocatedBytes(
        () -> VarOptItemsSketch.heapify(MemorySegment.ofArray(bytes), serDe));
    assertTrue(allocated < (1 << 20), "allocated " + allocated);
    expectThrows(SketchesArgumentException.class, () -> VarOptItemsSketch.heapify(MemorySegment.ofArray(bytes), serDe));
  }

  @Test
  public void checkValidImagesStillWork() {
    for (final ResizeFactor rf : ResizeFactor.values()) {
      for (final int n : new int[] {1, 10, 32, 50, 1000}) {
        final VarOptItemsSketch<Long> sk = VarOptItemsSketch.heapify(MemorySegment.ofArray(image(32, n, rf)), serDe);
        assertEquals(sk.getN(), n);
        for (long i = 0; i < 100; i++) { sk.update(i, 2.0); } //grows as needed
        assertEquals(sk.getN(), n + 100);
      }
    }
  }

  @Test
  public void checkLargeKInSamplingMode() {
    final byte[] bytes = image(32, 1000, ResizeFactor.X8);
    ByteArrayUtil.putIntLE(bytes, K_INT, 1 << 28);
    checkRejected(bytes);
  }

  @Test
  public void checkLargeKInWarmupMode() {
    final byte[] bytes = image(32, 10, ResizeFactor.X1); //X1 would allocate the full k at once
    ByteArrayUtil.putIntLE(bytes, K_INT, 1 << 28);
    final long allocated = AllocationTracker.allocatedBytes(
        () -> VarOptItemsSketch.heapify(MemorySegment.ofArray(bytes), serDe));
    assertTrue(allocated < (1 << 20), "allocated " + allocated);
    final VarOptItemsSketch<Long> sk = VarOptItemsSketch.heapify(MemorySegment.ofArray(bytes), serDe);
    assertEquals(sk.getK(), 1 << 28);
    assertEquals(sk.getNumSamples(), 10);
    sk.update(100L, 1.0);
    assertEquals(sk.getNumSamples(), 11);
  }

  // While n <= k the sketch holds every item in H. After that it has the longer preamble and an R region.
  @Test
  public void checkNMatchesTheMode() {
    for (final long n : new long[] {0, 1, 7, 9, 16, 17, 5000, Long.MAX_VALUE}) {
      checkNRejected(image(16, 8, ResizeFactor.X8), n); //warmup, 8 items
      checkNRejected(gadgetImage(16, 8), n);
    }
    checkNRejected(image(16, 16, ResizeFactor.X8), 17);
    checkNRejected(image(16, 16, ResizeFactor.X8), 15);
    for (final long n : new long[] {0, 1, 3, 15, 16}) {
      checkNRejected(image(16, 100, ResizeFactor.X8), n); //sampling
      checkNRejected(gadgetImage(16, 100), n);
    }
    final byte[] bytes = image(16, 100, ResizeFactor.X8);
    ByteArrayUtil.putLongLE(bytes, N_LONG, 17); //the smallest n in sampling mode
    assertEquals(VarOptItemsSketch.heapify(MemorySegment.ofArray(bytes), serDe).getN(), 17);
  }

  private byte[] gadgetImage(final int k, final int n) {
    final VarOptItemsSketch<Long> sk = VarOptItemsSketch.newInstanceAsGadget(k);
    for (long i = 0; i < n; i++) { sk.update(i, 1.0 + (i % 7), (i % 3) == 0); }
    return sk.toByteArray(serDe);
  }

  private void checkNRejected(final byte[] bytes, final long n) {
    VarOptItemsSketch.heapify(MemorySegment.ofArray(bytes), serDe); //valid before the change
    ByteArrayUtil.putLongLE(bytes, N_LONG, n);
    checkRejected(bytes);
  }

  @Test
  public void checkRRegionNeedsTheLongerPreamble() {
    final byte[] bytes = image(16, 100, ResizeFactor.X8);
    assertEquals(bytes[0] & 0x3F, 4);
    bytes[0] = (byte) ((bytes[0] & 0xC0) | 3);
    checkRejected(bytes);
  }

  @Test
  public void checkNaNWeightInH() {
    for (final int n : new int[] {8, 16}) {
      final byte[] bytes = image(16, n, ResizeFactor.X8);
      ByteArrayUtil.putDoubleLE(bytes, 24, Double.NaN);
      checkRejected(bytes);
    }
  }

  @Test
  public void checkInfiniteWeights() {
    final byte[] warmup = image(16, 8, ResizeFactor.X8);
    ByteArrayUtil.putDoubleLE(warmup, 24, Double.POSITIVE_INFINITY); //the first weight in H
    checkRejected(warmup);
    final byte[] sampling = image(16, 100, ResizeFactor.X8);
    ByteArrayUtil.putDoubleLE(sampling, 24, Double.POSITIVE_INFINITY); //the total weight of R
    checkRejected(sampling);
  }

  @Test
  public void checkUnionImages() {
    for (final int[] ns : new int[][] {{5, 6}, {16, 1}, {8, 8}, {100, 3}, {3, 100}, {100, 200}}) {
      final VarOptItemsUnion<Long> union = VarOptItemsUnion.newInstance(16);
      long total = 0;
      for (final int n : ns) {
        union.update(MemorySegment.ofArray(image(16, n, ResizeFactor.X8)), serDe);
        total += n;
        final VarOptItemsUnion<Long> copy =
            VarOptItemsUnion.heapify(MemorySegment.ofArray(union.toByteArray(serDe)), serDe);
        assertEquals(copy.getResult().getN(), total);
        final byte[] result = copy.getResult().toByteArray(serDe);
        assertEquals(VarOptItemsSketch.heapify(MemorySegment.ofArray(result), serDe).getN(), total);
      }
    }
  }

  @Test
  public void checkCountsBeyondImage() {
    final byte[] h = image(32, 10, ResizeFactor.X8);
    ByteArrayUtil.putIntLE(h, H_COUNT_INT, 1 << 28); //more than k
    checkRejected(h);
    final byte[] h2 = image(1 << 30, 10, ResizeFactor.X8); //large legal k, so only the image size limits hCount
    ByteArrayUtil.putIntLE(h2, H_COUNT_INT, 1 << 28);
    checkRejected(h2);
  }
}
