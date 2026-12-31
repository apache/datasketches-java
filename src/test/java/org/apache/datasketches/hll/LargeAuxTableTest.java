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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;

import java.lang.foreign.MemorySegment;

import org.apache.datasketches.common.SketchesArgumentException;
import org.testng.annotations.Test;

/**
 * Checks HLL_4 sketches where most of the registers are exceptions, which are kept in the aux table.
 * The table then grows to twice the number of registers.
 */
public class LargeAuxTableTest {

  private static HllSketch build(final int lgK, final int numExceptions, final boolean direct) {
    final HllSketch sk = direct
        ? new HllSketch(lgK, TgtHllType.HLL_4, MemorySegment.ofArray(new byte[1 << 16]))
        : new HllSketch(lgK, TgtHllType.HLL_4);
    final int k = 1 << lgK;
    for (int slot = 0; slot < k; slot++) { sk.couponUpdate(HllUtil.pair(slot, 1)); }
    for (int slot = 0; slot < numExceptions; slot++) { sk.couponUpdate(HllUtil.pair(slot, 20 + (slot % 30))); }
    return sk;
  }

  private static int lgAuxArrInts(final HllSketch sk) {
    return ((AbstractHllArray) sk.hllSketchImpl).getAuxHashMap().getLgAuxArrInts();
  }

  private static void checkSame(final HllSketch sk, final HllSketch expected) {
    assertEquals(sk.getEstimate(), expected.getEstimate());
    assertEquals(sk.getLowerBound(2), expected.getLowerBound(2));
    assertEquals(sk.getUpperBound(2), expected.getUpperBound(2));
    final PairIterator it = sk.iterator();
    final PairIterator expectedIt = expected.iterator();
    while (expectedIt.nextAll()) {
      it.nextAll();
      assertEquals(it.getPair(), expectedIt.getPair());
    }
  }

  @Test
  public void readBack() {
    for (int lgK = 4; lgK <= 9; lgK++) {
      final int k = 1 << lgK;
      for (final int numExceptions : new int[] {k / 2, (3 * k) / 4, ((3 * k) / 4) + 1, k - 1}) {
        final int expectedLg = (numExceptions > ((3 * k) / 4)) ? lgK + 1 : lgK;
        for (final boolean direct : new boolean[] {false, true}) {
          final HllSketch sk = build(lgK, numExceptions, direct);
          assertEquals(lgAuxArrInts(sk), expectedLg);
          final MemorySegment compact = MemorySegment.ofArray(sk.toCompactByteArray());
          final MemorySegment updatable = MemorySegment.ofArray(sk.toUpdatableByteArray());
          checkSame(HllSketch.wrap(compact), sk);
          checkSame(HllSketch.wrap(updatable), sk);
          for (final HllSketch sk2 : new HllSketch[] {
              HllSketch.heapify(compact), HllSketch.heapify(updatable), HllSketch.writableWrap(updatable)}) {
            checkSame(sk2, sk);
            final HllSketch expected = sk.copy();
            for (int i = 0; i < (20 * k); i++) {
              sk2.update(i);
              expected.update(i);
            }
            checkSame(sk2, expected);
          }
        }
      }
    }
  }

  @Test
  public void rejectTableTooLarge() {
    final int lgK = 4;
    final HllSketch sk = build(lgK, 15, false);
    for (final byte[] image : new byte[][] {sk.toCompactByteArray(), sk.toUpdatableByteArray()}) {
      final MemorySegment seg = MemorySegment.ofArray(image);
      PreambleUtil.insertLgArr(seg, lgK + 2);
      assertThrows(SketchesArgumentException.class, () -> HllSketch.heapify(seg));
      assertThrows(SketchesArgumentException.class, () -> HllSketch.wrap(seg));
    }
  }
}
