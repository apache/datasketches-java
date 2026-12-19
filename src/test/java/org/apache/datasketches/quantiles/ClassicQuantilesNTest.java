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

package org.apache.datasketches.quantiles;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import java.lang.foreign.MemorySegment;
import java.util.Comparator;

import org.apache.datasketches.common.ArrayOfDoublesSerDe;
import org.apache.datasketches.common.ByteArrayUtil;
import org.apache.datasketches.common.Family;
import org.apache.datasketches.common.SketchesArgumentException;
import org.apache.datasketches.common.SketchesStateException;
import org.testng.annotations.Test;

/**
 * Checks the N of the classic quantiles sketches: an image must not have a negative N, and a merge or
 * update must not take N past Long.MAX_VALUE.
 */
public class ClassicQuantilesNTest {
  private static final int K = 128;

  //A compact, ordered doubles image with the given k and n, holding the retained items that n implies.
  private static byte[] compactImage(final int k, final long n, final int retained) {
    final byte[] bytes = new byte[32 + (retained * Double.BYTES)];
    bytes[0] = 2; //preLongs
    bytes[1] = 3; //serVer
    bytes[2] = (byte) Family.QUANTILES.getID();
    bytes[3] = (byte) (PreambleUtil.COMPACT_FLAG_MASK | PreambleUtil.ORDERED_FLAG_MASK
        | PreambleUtil.READ_ONLY_FLAG_MASK);
    ByteArrayUtil.putShortLE(bytes, 4, (short) k);
    ByteArrayUtil.putLongLE(bytes, PreambleUtil.N_LONG, n);
    ByteArrayUtil.putDoubleLE(bytes, PreambleUtil.MIN_DOUBLE, 1);
    ByteArrayUtil.putDoubleLE(bytes, PreambleUtil.MAX_DOUBLE, Math.max(retained, 1));
    for (int i = 0; i < retained; i++) {
      ByteArrayUtil.putDoubleLE(bytes, PreambleUtil.COMBINED_BUFFER + (i * Double.BYTES), i + 1);
    }
    return bytes;
  }

  //n = 2^62 with k = 128 is one full level (level 54), so the image holds only k items.
  private static final long BIG_N = 1L << 62;

  private static byte[] bigImage(final int k) {
    return compactImage(k, BIG_N, k);
  }

  private static UpdatableQuantilesDoublesSketch sketch(final int k, final int n) {
    final UpdatableQuantilesDoublesSketch sk = QuantilesDoublesSketch.builder().setK(k).build();
    for (int i = 0; i < n; i++) { sk.update(i); }
    return sk;
  }

  @Test
  public void nonEmptyImageWithNBelowOneRejected() {
    for (final long n : new long[] {0L, -1L, -256L, Long.MIN_VALUE}) {
      //large enough for any item count the capacity checks could ask for
      final byte[] compact = compactImage(K, n, 64 * K);
      final byte[] updatable = new byte[1 << 20];
      final byte[] valid = sketch(K, 1000).toByteArray(false);
      System.arraycopy(valid, 0, updatable, 0, valid.length);
      ByteArrayUtil.putLongLE(updatable, PreambleUtil.N_LONG, n);
      for (final byte[] bytes : new byte[][] {compact, updatable}) {
        final MemorySegment seg = MemorySegment.ofArray(bytes);
        checkNRejected(() -> QuantilesDoublesSketch.heapify(seg));
        checkNRejected(() -> UpdatableQuantilesDoublesSketch.heapify(seg));
      }
      checkNRejected(() -> QuantilesDoublesSketch.wrap(MemorySegment.ofArray(compact)));
      checkNRejected(() -> QuantilesDoublesSketch.writableWrap(MemorySegment.ofArray(updatable)));
      checkNRejected(() -> UpdatableQuantilesDoublesSketch.wrap(MemorySegment.ofArray(updatable)));
      checkNRejected(() -> items(K, n, 64 * K));
    }
  }

  private static void checkNRejected(final org.testng.Assert.ThrowingRunnable r) {
    final SketchesArgumentException e = expectThrows(SketchesArgumentException.class, r);
    assertTrue(e.getMessage().contains("N of a non-empty image must be at least 1"), e.getMessage());
  }

  @Test
  public void largeValidNStillReads() {
    final QuantilesDoublesSketch sk = QuantilesDoublesSketch.heapify(MemorySegment.ofArray(bigImage(K)));
    assertEquals(sk.getN(), BIG_N);
    assertEquals(sk.getNumRetained(), K);
    assertEquals(QuantilesDoublesSketch.wrap(MemorySegment.ofArray(bigImage(K))).getN(), BIG_N);
  }

  @Test
  public void doublesUnionRejectsMergedNPastMax() {
    for (final boolean direct : new boolean[] {false, true}) {
      final QuantilesDoublesUnion union = direct
          ? QuantilesDoublesUnion.builder().setMaxK(K).build(MemorySegment.ofArray(new byte[1 << 20]), null)
          : QuantilesDoublesUnion.builder().setMaxK(K).build();
      union.union(QuantilesDoublesSketch.heapify(MemorySegment.ofArray(bigImage(K))));
      checkMergedN(() -> union.union(QuantilesDoublesSketch.wrap(MemorySegment.ofArray(bigImage(K)))));
      checkMergedN(() -> union.union(MemorySegment.ofArray(bigImage(K))));
      //the union is unchanged
      final UpdatableQuantilesDoublesSketch result = union.getResult();
      assertEquals(result.getN(), BIG_N);
      assertEquals(result.getNumRetained(), K);
      assertEquals(result.getMaxItem(), K);
    }
  }

  @Test
  public void doublesUnionWithLargerKRejectsMergedNPastMax() {
    //the union holds data with a larger k than the input, the path that rebuilds the union's sketch
    final QuantilesDoublesUnion union = QuantilesDoublesUnion.builder().setMaxK(2 * K).build();
    union.union(QuantilesDoublesSketch.heapify(MemorySegment.ofArray(bigImage(2 * K))));
    checkMergedN(() -> union.union(QuantilesDoublesSketch.heapify(MemorySegment.ofArray(bigImage(K)))));
    assertEquals(union.getResult().getN(), BIG_N);
    assertEquals(union.getResult().getK(), 2 * K);
  }

  @Test
  public void doublesMergeIntoRejectsMergedNPastMax() {
    final QuantilesDoublesSketch src = QuantilesDoublesSketch.heapify(MemorySegment.ofArray(bigImage(K)));
    final QuantilesDoublesSketch srcBigK = QuantilesDoublesSketch.heapify(MemorySegment.ofArray(bigImage(2 * K)));
    final UpdatableQuantilesDoublesSketch heapTgt = UpdatableQuantilesDoublesSketch.heapify(
        MemorySegment.ofArray(bigImage(K)));
    final MemorySegment seg = MemorySegment.ofArray(new byte[1 << 20]);
    final UpdatableQuantilesDoublesSketch directTgt = QuantilesDoublesSketch.builder().setK(K).build(seg);
    DoublesMergeImpl.mergeInto(src, directTgt);
    for (final UpdatableQuantilesDoublesSketch tgt : new UpdatableQuantilesDoublesSketch[] {heapTgt, directTgt}) {
      checkMergedN(() -> DoublesMergeImpl.mergeInto(src, tgt));
      checkMergedN(() -> DoublesMergeImpl.mergeInto(srcBigK, tgt)); //the down-sampling path
      assertEquals(tgt.getN(), BIG_N);
      assertEquals(tgt.getNumRetained(), K);
    }
  }

  private static void checkMergedN(final org.testng.Assert.ThrowingRunnable r) {
    final SketchesArgumentException e = expectThrows(SketchesArgumentException.class, r);
    assertTrue(e.getMessage().contains("merged N would exceed Long.MAX_VALUE"), e.getMessage());
  }

  //N = Long.MAX_VALUE - 5 with k = 128: 55 full levels plus 250 items in the base buffer.
  private static final long NEAR_MAX_N = Long.MAX_VALUE - 5;
  private static final int NEAR_MAX_RETAINED = (55 * K) + 250;

  @Test
  public void doublesUnionStreamingExactInputRejectsMergedNPastMax() {
    final QuantilesDoublesUnion union = QuantilesDoublesUnion.builder().setMaxK(K).build();
    union.union(QuantilesDoublesSketch.heapify(MemorySegment.ofArray(compactImage(K, NEAR_MAX_N, NEAR_MAX_RETAINED))));
    checkMergedN(() -> union.union(sketch(K, 20))); //exact input, streamed item by item
    assertEquals(union.getResult().getN(), NEAR_MAX_N);
    assertEquals(union.getResult().getNumRetained(), NEAR_MAX_RETAINED);
  }

  @Test
  public void doublesUpdateRejectsNPastMax() {
    final byte[] image = compactImage(K, Long.MAX_VALUE, (55 * K) + 255);
    final UpdatableQuantilesDoublesSketch heap = UpdatableQuantilesDoublesSketch.heapify(MemorySegment.ofArray(image));
    final UpdatableQuantilesDoublesSketch direct =
        UpdatableQuantilesDoublesSketch.wrap(MemorySegment.ofArray(heap.toByteArray(false)));
    for (final UpdatableQuantilesDoublesSketch sk : new UpdatableQuantilesDoublesSketch[] {heap, direct}) {
      final double max = sk.getMaxItem();
      expectThrows(SketchesStateException.class, () -> sk.update(max + 1));
      expectThrows(SketchesStateException.class, () -> sk.update(-1));
      assertEquals(sk.getN(), Long.MAX_VALUE);
      assertEquals(sk.getMaxItem(), max);
      assertEquals(sk.getMinItem(), 1.0);
    }
  }

  //A compact items image of Doubles with the given k and n, holding the retained items that n implies.
  private static byte[] itemsImage(final int k, final long n, final int retained) {
    final ArrayOfDoublesSerDe serDe = new ArrayOfDoublesSerDe();
    final Double[] items = new Double[retained + 2]; //min, max, then the retained items
    items[0] = 1.0;
    items[1] = (double) Math.max(retained, 1);
    for (int i = 0; i < retained; i++) { items[i + 2] = i + 1.0; }
    final byte[] itemBytes = serDe.serializeToByteArray(items);
    final byte[] bytes = new byte[16 + itemBytes.length];
    bytes[0] = 2; //preLongs
    bytes[1] = 3; //serVer
    bytes[2] = (byte) Family.QUANTILES.getID();
    bytes[3] = (byte) (PreambleUtil.COMPACT_FLAG_MASK | PreambleUtil.ORDERED_FLAG_MASK);
    ByteArrayUtil.putShortLE(bytes, 4, (short) k);
    ByteArrayUtil.putLongLE(bytes, PreambleUtil.N_LONG, n);
    System.arraycopy(itemBytes, 0, bytes, 16, itemBytes.length);
    return bytes;
  }

  private static QuantilesItemsSketch<Double> items(final int k, final long n, final int retained) {
    return QuantilesItemsSketch.heapify(Double.class, MemorySegment.ofArray(itemsImage(k, n, retained)),
        Comparator.naturalOrder(), new ArrayOfDoublesSerDe());
  }

  private static QuantilesItemsSketch<Double> itemsSketch(final int k, final int n) {
    final QuantilesItemsSketch<Double> sk = QuantilesItemsSketch.getInstance(Double.class, k, Comparator.naturalOrder());
    for (int i = 0; i < n; i++) { sk.update((double) i); }
    return sk;
  }

  @Test
  public void itemsNegativeNStillRejected() {
    expectThrows(SketchesArgumentException.class, () -> items(K, -256L, 64 * K));
  }

  @Test
  public void itemsMergeRejectsMergedNPastMax() {
    final QuantilesItemsSketch<Double> tgt = items(K, BIG_N, K);
    checkMergedN(() -> ItemsMergeImpl.mergeInto(items(K, BIG_N, K), tgt));
    checkMergedN(() -> ItemsMergeImpl.mergeInto(items(2 * K, BIG_N, 2 * K), tgt)); //the down-sampling path
    assertEquals(tgt.getN(), BIG_N);
    assertEquals(tgt.getNumRetained(), K);
  }

  @Test
  public void itemsUnionRejectsMergedNPastMax() {
    final QuantilesItemsUnion<Double> union = QuantilesItemsUnion.getInstance(Double.class, K,
        Comparator.naturalOrder());
    union.union(items(K, BIG_N, K));
    checkMergedN(() -> union.union(items(K, BIG_N, K)));
    checkMergedN(() -> union.union(items(2 * K, BIG_N, 2 * K)));
    assertEquals(union.getResult().getN(), BIG_N);
    assertEquals(union.getResult().getNumRetained(), K);

    final QuantilesItemsUnion<Double> nearMax = QuantilesItemsUnion.getInstance(Double.class, K,
        Comparator.naturalOrder());
    nearMax.union(items(K, NEAR_MAX_N, NEAR_MAX_RETAINED));
    checkMergedN(() -> nearMax.union(itemsSketch(K, 20))); //exact input, streamed item by item
    assertEquals(nearMax.getResult().getN(), NEAR_MAX_N);
    assertEquals(nearMax.getResult().getNumRetained(), NEAR_MAX_RETAINED);
  }

  @Test
  public void itemsUpdateRejectsNPastMax() {
    final QuantilesItemsSketch<Double> sk = items(K, Long.MAX_VALUE, (55 * K) + 255);
    final Double max = sk.getMaxItem();
    expectThrows(SketchesStateException.class, () -> sk.update(max + 1));
    assertEquals(sk.getN(), Long.MAX_VALUE);
    assertEquals(sk.getMaxItem(), max);
    assertEquals(sk.getNumRetained(), (55 * K) + 255);
  }
}
