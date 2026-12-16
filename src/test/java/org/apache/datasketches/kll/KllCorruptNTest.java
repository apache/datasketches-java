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


package org.apache.datasketches.kll;

import static org.apache.datasketches.kll.KllPreambleUtil.DATA_START_ADR;
import static org.apache.datasketches.kll.KllPreambleUtil.N_LONG_ADR;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import java.lang.foreign.MemorySegment;
import java.util.function.Consumer;

import org.apache.datasketches.common.ArrayOfStringsSerDe;
import org.apache.datasketches.common.ByteArrayUtil;
import org.apache.datasketches.common.SketchesArgumentException;
import org.testng.annotations.Test;

/**
 * Checks that KLL images whose n is not the total weight of the retained items, or that have more than
 * 61 levels, are rejected,
 * and that a non-empty image that retains no items is rejected.
 */
public class KllCorruptNTest {
  private static final int K = 20;

  private static byte[] withN(final byte[] image, final long n) {
    final byte[] bytes = image.clone();
    ByteArrayUtil.putLongLE(bytes, N_LONG_ADR, n);
    return bytes;
  }

  private static void checkNValues(final byte[] image, final int retained,
      final Consumer<MemorySegment> heapify) {
    heapify.accept(MemorySegment.ofArray(image)); //the unchanged image is valid
    for (final long n : new long[] {retained - 1L, -1L, Long.MIN_VALUE}) {
      final MemorySegment seg = MemorySegment.ofArray(withN(image, n));
      expectThrows(SketchesArgumentException.class, () -> heapify.accept(seg));
    }
  }

  @Test
  public void doublesRejectsBadN() {
    final KllDoublesSketch sk = KllDoublesSketch.newHeapInstance(K);
    for (int i = 0; i < 1000; i++) { sk.update(i); }
    final int retained = sk.getNumRetained();
    checkNValues(sk.toByteArray(), retained, KllDoublesSketch::heapify);
    checkNValues(sk.toByteArray(), retained, KllDoublesSketch::wrap);
    checkNValues(KllHelper.toByteArray(sk, true), retained, KllDoublesSketch::heapify);
    checkNValues(KllHelper.toByteArray(sk, true), retained, KllDoublesSketch::wrap);
    assertEquals(KllDoublesSketch.heapify(MemorySegment.ofArray(sk.toByteArray())).getN(), 1000);
  }

  @Test
  public void floatsAndLongsRejectBadN() {
    final KllFloatsSketch fsk = KllFloatsSketch.newHeapInstance(K);
    final KllLongsSketch lsk = KllLongsSketch.newHeapInstance(K);
    for (int i = 0; i < 1000; i++) { fsk.update(i); lsk.update(i); }
    checkNValues(fsk.toByteArray(), fsk.getNumRetained(), KllFloatsSketch::heapify);
    checkNValues(KllHelper.toByteArray(fsk, true), fsk.getNumRetained(), KllFloatsSketch::wrap);
    checkNValues(lsk.toByteArray(), lsk.getNumRetained(), KllLongsSketch::heapify);
    checkNValues(KllHelper.toByteArray(lsk, true), lsk.getNumRetained(), KllLongsSketch::wrap);
  }

  @Test
  public void itemsRejectsBadN() {
    final ArrayOfStringsSerDe serDe = new ArrayOfStringsSerDe();
    final KllItemsSketch<String> sk = KllItemsSketch.newHeapInstance(K, String::compareTo, serDe);
    for (int i = 0; i < 1000; i++) { sk.update(Integer.toString(i)); }
    checkNValues(sk.toByteArray(), sk.getNumRetained(),
        seg -> KllItemsSketch.heapify(seg, String::compareTo, serDe));
    checkNValues(sk.toByteArray(), sk.getNumRetained(),
        seg -> KllItemsSketch.wrap(seg, String::compareTo, serDe));
  }

  //Sets levelsArr[0] of a single-level image to the capacity, so the image retains no items.
  private static byte[] withNoItems(final byte[] image) {
    final byte[] bytes = image.clone();
    ByteArrayUtil.putIntLE(bytes, DATA_START_ADR, K); //one level: capacity = k
    return bytes;
  }

  private static void checkNoItemsRejected(final byte[] image, final Consumer<MemorySegment> heapify) {
    heapify.accept(MemorySegment.ofArray(image)); //the unchanged image is valid
    final MemorySegment seg = MemorySegment.ofArray(withNoItems(image));
    final SketchesArgumentException e = expectThrows(SketchesArgumentException.class, () -> heapify.accept(seg));
    assertTrue(e.getMessage().startsWith(KllMemorySegmentValidate.NOT_EMPTY_NO_ITEMS));
  }

  @Test
  public void rejectsNonEmptyWithNoItems() {
    final int n = 10; //fewer than k: one level
    final ArrayOfStringsSerDe serDe = new ArrayOfStringsSerDe();
    final KllDoublesSketch dsk = KllDoublesSketch.newHeapInstance(K);
    final KllFloatsSketch fsk = KllFloatsSketch.newHeapInstance(K);
    final KllLongsSketch lsk = KllLongsSketch.newHeapInstance(K);
    final KllItemsSketch<String> isk = KllItemsSketch.newHeapInstance(K, String::compareTo, serDe);
    for (int i = 0; i < n; i++) { dsk.update(i); fsk.update(i); lsk.update(i); isk.update(Integer.toString(i)); }
    assertEquals(dsk.getNumLevels(), 1);
    for (final boolean updatable : new boolean[] {false, true}) {
      checkNoItemsRejected(KllHelper.toByteArray(dsk, updatable), KllDoublesSketch::heapify);
      checkNoItemsRejected(KllHelper.toByteArray(dsk, updatable), KllDoublesSketch::wrap);
      checkNoItemsRejected(KllHelper.toByteArray(fsk, updatable), KllFloatsSketch::heapify);
      checkNoItemsRejected(KllHelper.toByteArray(lsk, updatable), KllLongsSketch::wrap);
    }
    checkNoItemsRejected(isk.toByteArray(), seg -> KllItemsSketch.heapify(seg, String::compareTo, serDe));
    checkNoItemsRejected(isk.toByteArray(), seg -> KllItemsSketch.wrap(seg, String::compareTo, serDe));
  }

  //A compact full image with n = 0 and no items is not empty by its layout, so it is rejected too.
  @Test
  public void rejectsCompactFullWithZeroNAndNoItems() {
    final KllDoublesSketch sk = KllDoublesSketch.newHeapInstance(K);
    for (int i = 0; i < 10; i++) { sk.update(i); }
    final MemorySegment seg = MemorySegment.ofArray(withN(withNoItems(sk.toByteArray()), 0));
    expectThrows(SketchesArgumentException.class, () -> KllDoublesSketch.heapify(seg));
  }

  //An empty updatable image has n = 0 and no items, and stays valid.
  @Test
  public void acceptsEmptyUpdatable() {
    final byte[] image = KllHelper.toByteArray(KllDoublesSketch.newHeapInstance(K), true);
    assertTrue(KllDoublesSketch.heapify(MemorySegment.ofArray(image)).isEmpty());
    assertTrue(KllDoublesSketch.wrap(MemorySegment.ofArray(image)).isEmpty());
    final byte[] fimage = KllHelper.toByteArray(KllFloatsSketch.newHeapInstance(K), true);
    assertTrue(KllFloatsSketch.wrap(MemorySegment.ofArray(fimage)).isEmpty());
  }

  //n must equal the total weight of the retained items, so n one above or below it is rejected.
  private static void checkTotalWeightN(final byte[] image, final long n, final Consumer<MemorySegment> heapify) {
    heapify.accept(MemorySegment.ofArray(withN(image, n)));
    for (final long bad : new long[] {n - 1, n + 1, n + 1000, Long.MAX_VALUE}) {
      final MemorySegment seg = MemorySegment.ofArray(withN(image, bad));
      final SketchesArgumentException e =
          expectThrows(SketchesArgumentException.class, () -> heapify.accept(seg));
      assertTrue(e.getMessage().startsWith(KllMemorySegmentValidate.N_NOT_TOTAL_WEIGHT)
          || e.getMessage().startsWith(KllMemorySegmentValidate.N_LESS_THAN_RETAINED), e.getMessage());
    }
  }

  @Test
  public void rejectsNOtherThanTotalWeight() {
    final ArrayOfStringsSerDe serDe = new ArrayOfStringsSerDe();
    for (final int count : new int[] {50, 1000, 100_000}) { //one level, then several
      final KllDoublesSketch dsk = KllDoublesSketch.newHeapInstance(200);
      final KllFloatsSketch fsk = KllFloatsSketch.newHeapInstance(200);
      final KllLongsSketch lsk = KllLongsSketch.newHeapInstance(200);
      final KllItemsSketch<String> isk = KllItemsSketch.newHeapInstance(200, String::compareTo, serDe);
      for (int i = 0; i < count; i++) {
        dsk.update(i);
        fsk.update(i);
        lsk.update(i);
        isk.update(Integer.toString(i));
      }
      final long n = count;
      checkTotalWeightN(dsk.toByteArray(), n, KllDoublesSketch::heapify);
      checkTotalWeightN(dsk.toByteArray(), n, KllDoublesSketch::wrap);
      checkTotalWeightN(KllHelper.toByteArray(dsk, true), n, KllDoublesSketch::heapify);
      checkTotalWeightN(KllHelper.toByteArray(dsk, true), n, KllDoublesSketch::wrap);
      checkTotalWeightN(fsk.toByteArray(), n, KllFloatsSketch::heapify);
      checkTotalWeightN(KllHelper.toByteArray(fsk, true), n, KllFloatsSketch::wrap);
      checkTotalWeightN(lsk.toByteArray(), n, KllLongsSketch::heapify);
      checkTotalWeightN(KllHelper.toByteArray(lsk, true), n, KllLongsSketch::wrap);
      checkTotalWeightN(isk.toByteArray(), n, seg -> KllItemsSketch.heapify(seg, String::compareTo, serDe));
      checkTotalWeightN(isk.toByteArray(), n, seg -> KllItemsSketch.wrap(seg, String::compareTo, serDe));
    }
    //61 levels, one item on each: the largest weight accepted
    final KllDoublesSketch big = KllDoublesSketch.newHeapInstance(200);
    big.update(1.0, (1L << 61) - 1);
    assertEquals(big.getNumLevels(), 61);
    checkTotalWeightN(big.toByteArray(), (1L << 61) - 1, KllDoublesSketch::heapify);
    checkTotalWeightN(KllHelper.toByteArray(big, true), (1L << 61) - 1, KllDoublesSketch::wrap);
  }

  //61 levels: one item on each of levels 0 to 59, and the given number on level 60.
  private static int[] levelsWithTop(final int top) {
    final int[] levels = new int[62];
    for (int i = 1; i <= 60; i++) { levels[i] = i; }
    levels[61] = 60 + top;
    return levels;
  }

  @Test
  public void totalWeightIsComparedWithoutWrapping() {
    final long n = Long.MAX_VALUE; //(2^60 - 1) + 7 * 2^60
    assertTrue(KllMemorySegmentValidate.weightsMatchN(levelsWithTop(7), 61, n));
    assertTrue(!KllMemorySegmentValidate.weightsMatchN(levelsWithTop(7), 61, n - 1));
    assertTrue(!KllMemorySegmentValidate.weightsMatchN(levelsWithTop(8), 61, n));
    //2^64 + 2^63 - 1: equals n if the sum wraps in 64 bits
    assertTrue(!KllMemorySegmentValidate.weightsMatchN(levelsWithTop(23), 61, n));
    assertTrue(KllMemorySegmentValidate.weightsMatchN(new int[] {5, 5}, 1, 0));
    assertTrue(KllMemorySegmentValidate.weightsMatchN(new int[] {0, 3, 3, 4}, 3, 7));
  }

  @Test
  public void rejectsMoreThan61Levels() {
    final KllDoublesSketch sk = KllDoublesSketch.newHeapInstance(200);
    for (int i = 0; i < 1000; i++) { sk.update(i); }
    for (final byte[] image : new byte[][] {sk.toByteArray(), KllHelper.toByteArray(sk, true)}) {
      for (final int numLevels : new int[] {62, 64, 255}) {
        final byte[] bytes = image.clone();
        bytes[KllPreambleUtil.NUM_LEVELS_BYTE_ADR] = (byte) numLevels;
        final SketchesArgumentException e = expectThrows(SketchesArgumentException.class,
            () -> KllDoublesSketch.heapify(MemorySegment.ofArray(bytes)));
        assertTrue(e.getMessage().startsWith(KllMemorySegmentValidate.LEVELS_INVALID), e.getMessage());
        expectThrows(SketchesArgumentException.class, () -> KllDoublesSketch.wrap(MemorySegment.ofArray(bytes)));
      }
    }
  }

  @Test
  public void weightedAndMergedSketchesStillRead() {
    //a weighted update or a merge that leaves one level keeps n equal to the retained items
    final KllDoublesSketch a = KllDoublesSketch.newHeapInstance(200);
    a.update(1.0, 3); //fewer than levelsArr[0], so added as three items
    final KllDoublesSketch b = KllDoublesSketch.newHeapInstance(200);
    for (int i = 0; i < 20; i++) { b.update(i); }
    a.merge(b);
    assertEquals(KllDoublesSketch.heapify(MemorySegment.ofArray(a.toByteArray())).getN(), 23);
    //a large weight adds levels, so n may exceed the retained items
    final KllDoublesSketch c = KllDoublesSketch.newHeapInstance(200);
    c.update(2.0, 1000);
    assertEquals(KllDoublesSketch.heapify(MemorySegment.ofArray(c.toByteArray())).getN(), 1000);
    assertEquals(KllDoublesSketch.wrap(MemorySegment.ofArray(KllHelper.toByteArray(c, true))).getN(), 1000);
  }
}
