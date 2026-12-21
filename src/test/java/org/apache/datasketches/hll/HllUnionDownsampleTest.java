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

import static org.apache.datasketches.hll.TgtHllType.HLL_4;
import static org.apache.datasketches.hll.TgtHllType.HLL_8;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import java.lang.foreign.MemorySegment;

import org.testng.annotations.Test;

/**
 * Checks the registers of a union that has to downsample against a sketch of the same items built directly at
 * the lgK of the union result. Downsampling keeps the low bits of the slot number and the value of each coupon,
 * so the registers must be identical.
 */
public class HllUnionDownsampleTest {
  private static final int N = 20_000;
  //values that do not fit in the 4 bits of HLL_4, and in the 5 bits of a smaller field
  private static final int[] LARGE_VALUES = {16, 17, 31, 32, 45, 63};

  private static HllSketch sketch(final int lgK, final TgtHllType type, final boolean direct) {
    if (!direct) { return new HllSketch(lgK, type); }
    return new HllSketch(lgK, type,
        MemorySegment.ofArray(new byte[HllSketch.getMaxUpdatableSerializationBytes(lgK, type)]));
  }

  private static HllUnion union(final int lgMaxK, final boolean direct) {
    if (!direct) { return new HllUnion(lgMaxK); }
    return new HllUnion(lgMaxK, MemorySegment.ofArray(new byte[HllUnion.getMaxSerializationBytes(lgMaxK)]));
  }

  //The items from start to start + N, and coupons with large values at slots spread over a sketch of 2^14 slots.
  private static void fill(final HllSketch sk, final int start) {
    for (int i = start; i < (start + N); i++) { sk.update(i); }
    for (int i = 0; i < LARGE_VALUES.length; i++) {
      sk.couponUpdate(HllUtil.pair((start + (i * 2_741)) & 0x3FFF, LARGE_VALUES[i]));
    }
  }

  private static int[] registers(final HllSketch sk) {
    assertEquals(sk.getCurMode(), CurMode.HLL);
    final int[] regs = new int[1 << sk.getLgConfigK()];
    final PairIterator itr = sk.iterator();
    while (itr.nextAll()) { regs[itr.getIndex()] = itr.getValue(); }
    return regs;
  }

  private static void check(final HllUnion u, final HllSketch reference, final String msg) {
    assertEquals(u.getLgConfigK(), reference.getLgConfigK(), msg);
    for (final TgtHllType type : TgtHllType.values()) {
      assertEquals(registers(u.getResult(type)), registers(reference), msg + ", result " + type);
    }
    assertEquals(u.getCompositeEstimate(), reference.getCompositeEstimate(), 1e-9 * reference.getCompositeEstimate(), msg);
  }

  @Test
  public void sourceAboveLgMaxK() {
    //the first update replaces the empty gadget and the second merges into it
    for (final TgtHllType type : TgtHllType.values()) {
      for (int lgMaxK = 4; lgMaxK <= 12; lgMaxK += 2) {
        for (final int srcLgK : new int[] {lgMaxK + 1, 14}) {
          for (int i = 0; i < 4; i++) {
            final boolean directSrc = (i & 1) != 0;
            final boolean directUnion = (i & 2) != 0;
            final HllSketch reference = new HllSketch(lgMaxK, HLL_8);
            final HllUnion u = union(lgMaxK, directUnion);
            final String msg = type + ", srcLgK " + srcLgK + ", lgMaxK " + lgMaxK + ", direct source " + directSrc
                + ", direct union " + directUnion;
            for (final int start : new int[] {0, N / 2}) { //overlapping
              final HllSketch src = sketch(srcLgK, type, directSrc);
              fill(src, start);
              fill(reference, start);
              u.update(src);
              check(u, reference, msg + ", start " + start);
            }
          }
        }
      }
    }
  }

  @Test
  public void sourceBelowGadget() {
    //the gadget is downsampled to the lgK of the source
    for (final TgtHllType type : TgtHllType.values()) {
      for (int i = 0; i < 4; i++) {
        final HllSketch reference = new HllSketch(8, HLL_8);
        final HllUnion u = union(12, (i & 2) != 0);
        for (final int lgK : new int[] {12, 8}) {
          final HllSketch src = sketch(lgK, type, (i & 1) != 0);
          fill(src, lgK * N);
          fill(reference, lgK * N);
          u.update(src);
        }
        check(u, reference, type + ", case " + i);
      }
    }
  }

  @Test
  public void sourcesHoldLargeValues() {
    //guards the inputs of the tests above
    final HllSketch src = new HllSketch(14, HLL_4);
    fill(src, 0);
    int max = 0;
    int large = 0;
    for (final int v : registers(src)) {
      max = Math.max(max, v);
      if (v >= 16) { large++; }
    }
    assertEquals(max, 63);
    assertTrue(large >= LARGE_VALUES.length);
    assertTrue(((AbstractHllArray) src.hllSketchImpl).getAuxHashMap().getAuxCount() >= LARGE_VALUES.length);
  }
}
