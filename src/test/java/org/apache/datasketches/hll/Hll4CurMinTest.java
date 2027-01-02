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

import java.lang.foreign.MemorySegment;
import java.util.Random;

import org.testng.annotations.Test;

/**
 * Checks HLL_4 sketches against HLL_8 sketches when curMin increases, also by more than one at a time, and when
 * exceptions stop being exceptions.
 */
public class Hll4CurMinTest {

  private static void checkSame(final HllSketch sk, final int[] registers) {
    final AbstractHllArray arr = (AbstractHllArray) sk.hllSketchImpl;
    int min = Integer.MAX_VALUE;
    int numAtMin = 0;
    int numExceptions = 0;
    for (final int v : registers) {
      if (v < min) { min = v; numAtMin = 0; }
      if (v == min) { numAtMin++; }
    }
    for (int i = 0; i < registers.length; i++) {
      assertEquals(arr.getSlotValue(i), registers[i]);
      if ((registers[i] - min) >= 15) { numExceptions++; }
    }
    assertEquals(arr.getCurMin(), min);
    assertEquals(arr.getNumAtCurMin(), numAtMin);
    final AuxHashMap aux = arr.getAuxHashMap();
    assertEquals((aux == null) ? 0 : aux.getAuxCount(), numExceptions);
  }

  @Test
  public void curMinIncreases() {
    final Random rand = new Random(1);
    for (int lgK = 4; lgK <= 7; lgK++) {
      final int k = 1 << lgK;
      for (final boolean direct : new boolean[] {false, true}) {
        final HllSketch sk = direct
            ? new HllSketch(lgK, TgtHllType.HLL_4,
                MemorySegment.ofArray(new byte[HllSketch.getMaxUpdatableSerializationBytes(lgK, TgtHllType.HLL_4)]))
            : new HllSketch(lgK, TgtHllType.HLL_4);
        final HllSketch expected = new HllSketch(lgK, TgtHllType.HLL_8);
        final int[] registers = new int[k];
        for (int i = 0; i < k; i++) {
          registers[i] = 1;
          sk.couponUpdate(HllUtil.pair(i, 1));
          expected.couponUpdate(HllUtil.pair(i, 1));
        }
        //Each round raises all the registers, the last one of them by more than one.
        for (int base = 1; base <= 40; base += 1 + rand.nextInt(20)) {
          final int first = rand.nextInt(k);
          for (int j = 0; j < k; j++) {
            final int slot = (first + j) & (k - 1);
            final int value = Math.min(63, base + rand.nextInt(25));
            registers[slot] = Math.max(registers[slot], value);
            sk.couponUpdate(HllUtil.pair(slot, value));
            expected.couponUpdate(HllUtil.pair(slot, value));
            checkSame(sk, registers);
          }
          assertEquals(sk.getEstimate(), expected.getEstimate());
          final HllSketch sk2 = HllSketch.heapify(sk.toCompactByteArray());
          checkSame(sk2, registers);
          checkSame(HllSketch.heapify(sk.toUpdatableByteArray()), registers);
        }
      }
    }
  }

}
