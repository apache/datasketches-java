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

package org.apache.datasketches.hll;

import static org.apache.datasketches.hll.PreambleUtil.EMPTY_FLAG_MASK;
import static org.apache.datasketches.hll.PreambleUtil.FLAGS_BYTE;
import static org.apache.datasketches.hll.PreambleUtil.LIST_COUNT_BYTE;
import static org.apache.datasketches.hll.PreambleUtil.LIST_INT_ARR_START;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.expectThrows;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;

import org.apache.datasketches.common.ByteArrayUtil;
import org.apache.datasketches.common.SketchesArgumentException;
import org.testng.annotations.Test;

/**
 * Checks updatable images in LIST mode. Java before 9.2.0 could write such an image with empty slots between the
 * coupons: a wrapped compact image followed by toUpdatableByteArray() put each coupon in its hash position.
 */
public class HllListImageTest {
  private static final int SLOTS = 8;

  private static HllSketch sketch(final int lgK, final TgtHllType type, final int n) {
    final HllSketch sk = new HllSketch(lgK, type);
    for (int i = 0; i < n; i++) { sk.update(i); }
    return sk;
  }

  //An updatable image with the coupons of the items 0, 1, 2, ... in the slots given by the bits of the mask.
  private static byte[] image(final int lgK, final TgtHllType type, final int mask, final int count) {
    final byte[] bytes = Arrays.copyOf(new HllSketch(lgK, type).toUpdatableByteArray(),
        HllSketch.getMaxUpdatableSerializationBytes(lgK, type));
    int item = 0;
    for (int slot = 0; slot < SLOTS; slot++) {
      if ((mask & (1 << slot)) == 0) { continue; }
      final byte[] one = new HllSketch(lgK, type).toUpdatableByteArray();
      final HllSketch sk = HllSketch.heapify(one);
      sk.update(item++);
      System.arraycopy(sk.toUpdatableByteArray(), LIST_INT_ARR_START, bytes, LIST_INT_ARR_START + (slot << 2),
          Integer.BYTES);
    }
    bytes[LIST_COUNT_BYTE] = (byte) count;
    if (count > 0) { bytes[FLAGS_BYTE] &= (byte) ~EMPTY_FLAG_MASK; }
    return bytes;
  }

  private static double unionEstimate(final HllSketch sk) {
    final HllUnion union = new HllUnion(sk.getLgConfigK());
    union.update(sk);
    return union.getEstimate();
  }

  @Test
  public void checkWrappedCompactToUpdatable() {
    for (final TgtHllType type : TgtHllType.values()) {
      for (int n = 0; n < SLOTS; n++) {
        final HllSketch sk = sketch(11, type, n);
        final HllSketch wrapped = HllSketch.wrap(MemorySegment.ofArray(sk.toCompactByteArray()));
        assertEquals(wrapped.toUpdatableByteArray(), sk.toUpdatableByteArray());
      }
    }
  }

  @Test
  public void checkEmptySlotsBetweenCoupons() {
    for (final TgtHllType type : TgtHllType.values()) {
      for (int mask = 0; mask < ((1 << SLOTS) - 1); mask++) {
        final int n = Integer.bitCount(mask);
        final HllSketch expected = sketch(11, type, n);
        final byte[] bytes = image(11, type, mask, n);
        final HllSketch heap = HllSketch.heapify(bytes);
        assertEquals(heap.toUpdatableByteArray(), expected.toUpdatableByteArray());
        final MemorySegment seg = MemorySegment.ofArray(bytes);
        for (final HllSketch sk : new HllSketch[] {heap, HllSketch.wrap(seg), HllSketch.writableWrap(seg)}) {
          assertEquals(sk.getEstimate(), expected.getEstimate());
          assertEquals(unionEstimate(sk), unionEstimate(expected));
          assertEquals(sk.toCompactByteArray(), expected.toCompactByteArray());
          assertEquals(sk.copy().toUpdatableByteArray(), expected.toUpdatableByteArray());
          assertEquals(sk.copyAs(TgtHllType.HLL_4).toUpdatableByteArray(),
              expected.copyAs(TgtHllType.HLL_4).toUpdatableByteArray());
        }
        assertEquals(HllUnion.heapify(bytes).getEstimate(), expected.getEstimate());
      }
    }
  }

  @Test
  public void checkUpdatesWithEmptySlotsBetweenCoupons() {
    for (final int lgK : new int[] {7, 11}) { //a full list becomes an HLL array or a set
      for (final TgtHllType type : TgtHllType.values()) {
        for (int mask = 0; mask < ((1 << SLOTS) - 1); mask++) {
          final int n = Integer.bitCount(mask);
          final HllSketch expected = sketch(lgK, type, n);
          final byte[] bytes = image(lgK, type, mask, n);
          final HllSketch heap = HllSketch.heapify(bytes);
          final HllSketch direct = HllSketch.writableWrap(MemorySegment.ofArray(bytes));
          for (int i = 0; i < 20; i++) { //the first n are duplicates
            expected.update(i);
            heap.update(i);
            direct.update(i);
            assertEquals(heap.getEstimate(), expected.getEstimate());
            assertEquals(direct.getEstimate(), expected.getEstimate());
            assertEquals(direct.getCurMode(), expected.getCurMode());
          }
          assertEquals(unionEstimate(direct), unionEstimate(expected));
        }
      }
    }
  }

  @Test
  public void checkCountMatchesSlots() {
    for (int mask = 0; mask < (1 << SLOTS); mask++) {
      for (int count = 0; count <= SLOTS; count++) {
        if (count == Integer.bitCount(mask)) { continue; }
        checkRejected(image(11, TgtHllType.HLL_8, mask, count));
      }
    }
  }

  @Test
  public void checkOtherCorruptLists() {
    //the same coupon in the first and last slots
    final byte[] duplicate = image(11, TgtHllType.HLL_8, 1, 2);
    System.arraycopy(duplicate, LIST_INT_ARR_START, duplicate, LIST_INT_ARR_START + 28, Integer.BYTES);
    checkRejected(duplicate);
    //a coupon with a slot number but no value
    final byte[] noValue = image(11, TgtHllType.HLL_8, 1, 2);
    ByteArrayUtil.putIntLE(noValue, LIST_INT_ARR_START + 28, 5);
    checkRejected(noValue);
    //an updatable image that ends before its last slot
    final byte[] full = sketch(11, TgtHllType.HLL_8, 5).toUpdatableByteArray();
    checkRejected(Arrays.copyOf(full, full.length - 1));
    //a compact image has no empty slots
    final byte[] compact = sketch(11, TgtHllType.HLL_8, 5).toCompactByteArray();
    ByteArrayUtil.putIntLE(compact, LIST_INT_ARR_START + 4, 0);
    checkRejected(compact);
  }

  private static void checkRejected(final byte[] bytes) {
    final MemorySegment seg = MemorySegment.ofArray(bytes);
    expectThrows(SketchesArgumentException.class, () -> HllSketch.heapify(bytes));
    expectThrows(SketchesArgumentException.class, () -> HllSketch.wrap(seg));
    expectThrows(SketchesArgumentException.class, () -> HllSketch.writableWrap(seg));
    expectThrows(SketchesArgumentException.class, () -> HllUnion.heapify(bytes));
  }
}
