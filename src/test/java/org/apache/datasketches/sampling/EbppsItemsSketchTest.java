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
import static java.lang.foreign.ValueLayout.JAVA_DOUBLE_UNALIGNED;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;

import org.apache.datasketches.common.ArrayOfLongsSerDe;
import org.apache.datasketches.common.ArrayOfStringsSerDe;
import org.apache.datasketches.common.SketchesArgumentException;
import org.testng.annotations.Test;

public class EbppsItemsSketchTest {
  private static final double EPS = 1e-13;

  static EbppsItemsSketch<Integer> createUnweightedSketch(final int k, final long n) {
    final EbppsItemsSketch<Integer> sk = new EbppsItemsSketch<>(k);
    for (long i = 0; i < n; ++i) {
      sk.update((int) i);
    }
    return sk;
  }

  static <T> void checkIfEqual(final EbppsItemsSketch<T> sk1, final EbppsItemsSketch<T> sk2) {
    assertEquals(sk1.getK(), sk2.getK());
    assertEquals(sk1.getN(), sk2.getN());
    assertEquals(sk1.getC(), sk2.getC());
    assertEquals(sk1.getCumulativeWeight(), sk2.getCumulativeWeight());

    // results may validly differ in size based on presence of partial items
    final ArrayList<T> sample1 = sk1.getResult();
    final ArrayList<T> sample2 = sk2.getResult();

    if (sk1.getC() < 1.0) {
      if ((sample1 != null) && (sample2 != null)) {
        assertEquals(sample1.size(), sample2.size());
        assertEquals(sample1.get(0), sample2.get(0));
      }
      // nothing to test if one is null and the other isn't
    } else {
      // sk1.getC() >= 1.0 and sk2.getC() >= 1.0 (they're equal per above)
      // so the samples shouldn't be null
      assertTrue((sample1 != null) && (sample2 != null));
      final int len = Math.min(sample1.size(), sample2.size());
      for (int i = 0; i < len; ++i) {
        assertEquals(sample1.get(i), sample2.get(i));
      }
      assertTrue(((len == Math.floor(sk1.getC())) || (len == Math.ceil(sk1.getC()))));

      // if c != floor(c) one sketch may not have reached the end,
      // but that's not reliably testable from the external API
    }
  }

  @Test(expectedExceptions = SketchesArgumentException.class)
  public void checkZeroK() {
    new EbppsItemsSketch<String>(0);
  }

  @Test(expectedExceptions = SketchesArgumentException.class)
  public void checkTooBigK() {
    new EbppsItemsSketch<String>(Integer.MAX_VALUE);
  }

  @Test(expectedExceptions = SketchesArgumentException.class)
  public void checkNegativeWeight() {
    final EbppsItemsSketch<String> sk = new EbppsItemsSketch<>(1);
    sk.update("a", -1.0);
  }

  @Test(expectedExceptions = SketchesArgumentException.class)
  public void checkInfiniteWeight() {
    final EbppsItemsSketch<String> sk = new EbppsItemsSketch<>(1);
    sk.update("a", Double.POSITIVE_INFINITY);
  }

  @Test(expectedExceptions = SketchesArgumentException.class)
  public void checkNaNWeight() {
    final EbppsItemsSketch<String> sk = new EbppsItemsSketch<>(1);
    sk.update("a", Double.NaN);
  }

  @Test
  public void insertItems() {
    int n = 0;
    final int k = 5;

    // empty sketch
    EbppsItemsSketch<Integer> sk = createUnweightedSketch(k, n);
    assertEquals(sk.getK(), k);
    assertEquals(sk.getN(), 0);
    assertEquals(sk.getC(), 0.0);
    assertEquals(sk.getCumulativeWeight(), 0.0);
    assertTrue(sk.isEmpty());

    // exact mode
    n = k;
    sk = createUnweightedSketch(k, n);
    assertFalse(sk.isEmpty());
    assertEquals(sk.getN(), n);
    assertEquals(sk.getC(), k);
    assertEquals(sk.getCumulativeWeight(), n);
    assertEquals(sk.getResult().size(), sk.getK());
    for (final Integer val : sk.getResult()) {
      assertTrue(val < n);
    }

    // sampling mode with uniform eights
    n = k * 10;
    sk = createUnweightedSketch(k, n);
    assertFalse(sk.isEmpty());
    assertEquals(sk.getN(), n);
    assertEquals(sk.getCumulativeWeight(), n);
    assertEquals(sk.getC(), k, EPS);
    assertEquals(sk.getResult().size(), sk.getK());
    for (final Integer val : sk.getResult()) {
      assertTrue(val < n);
    }

    // add a very heavy item
    sk.update(n, n);
    assertTrue(sk.getC() < sk.getK());
  }

  @Test
  public void mergeSmallIntoLarge() {
    final int k = 100;

    final EbppsItemsSketch<Integer> sk1 = createUnweightedSketch(k, k);
    final EbppsItemsSketch<Integer> sk2 = new EbppsItemsSketch<>(k / 2);
    sk2.update(-1, k / 10.0); // one heavy item, but less than sk1 weight

    sk1.merge(sk2);
    assertEquals(sk1.getK(), k / 2);
    assertEquals(sk1.getN(), k + 1);
    assertTrue(sk1.getC() < k);
    assertEquals(sk1.getCumulativeWeight(), 1.1 * k, EPS);
  }

  @Test
  public void mergeLargeIntoSmall() {
    final int k = 100;

    final EbppsItemsSketch<Integer> sk1 = new EbppsItemsSketch<>(k / 2);
    sk1.update(-1, k / 4.0);
    sk1.update(-2, k / 8.0);
    final EbppsItemsSketch<Integer> sk2 = createUnweightedSketch(k, k);
    assertEquals(sk2.getN(), k);
    assertEquals(sk2.getC(), k, EPS);

    sk1.merge(sk2);
    assertEquals(sk1.getK(), k / 2);
    assertEquals(sk1.getN(), k + 2);
    assertTrue(sk1.getC() < k);
    // cumulative weight is now (1 + 0.25 + 0.125)k = 1.375k
    assertEquals(sk1.getCumulativeWeight(), 1.375 * k, EPS);
  }

  @Test
  public void serializeDeserializeString() {
    // since C <= k we don't have the usual sketch notion of exact vs estimation
    // mode at any time. The only real serialization cases are empty and non-empty
    // with and without a partial item
    final int k = 10;
    final EbppsItemsSketch<String> sk = new EbppsItemsSketch<>(k);

    // empty
    byte[] bytes = sk.toByteArray(new ArrayOfStringsSerDe());
    assertEquals(bytes.length, sk.getSerializedSizeBytes(new ArrayOfStringsSerDe()));
    MemorySegment seg = MemorySegment.ofArray(bytes);
    EbppsItemsSketch<String> sk_heapify = EbppsItemsSketch.heapify(seg, new ArrayOfStringsSerDe());
    checkIfEqual(sk, sk_heapify);

    // add uniform items
    for (int i = 0; i < k; ++i) {
      sk.update(Integer.toString(i));
    }

    // non-empty, no partial item
    bytes = sk.toByteArray(new ArrayOfStringsSerDe());
    assertEquals(bytes.length, sk.getSerializedSizeBytes(new ArrayOfStringsSerDe()));
    seg = MemorySegment.ofArray(bytes);
    sk_heapify = EbppsItemsSketch.heapify(seg, new ArrayOfStringsSerDe());
    checkIfEqual(sk, sk_heapify);

    // non-empty with partial item
    sk.update(Integer.toString(2 * k), 2.5);
    assertEquals(sk.getCumulativeWeight(), k + 2.5, EPS);
    bytes = sk.toByteArray(new ArrayOfStringsSerDe());
    assertEquals(bytes.length, sk.getSerializedSizeBytes(new ArrayOfStringsSerDe()));
    seg = MemorySegment.ofArray(bytes);
    sk_heapify = EbppsItemsSketch.heapify(seg, new ArrayOfStringsSerDe());
    checkIfEqual(sk, sk_heapify);

    assertNotNull(sk.toString());
  }

  @Test(expectedExceptions = SketchesArgumentException.class)
  public void deserializeZeroK() {
    final EbppsItemsSketch<String> sk = new EbppsItemsSketch<>(5);
    final byte[] bytes = sk.toByteArray(new ArrayOfStringsSerDe());
    final MemorySegment seg = MemorySegment.ofArray(bytes);
    PreambleUtil.insertK(seg, 0);
    EbppsItemsSketch.heapify(seg, new ArrayOfStringsSerDe());
  }

  @Test(expectedExceptions = SketchesArgumentException.class)
  public void deserializeTooLargeK() {
    final EbppsItemsSketch<String> sk = new EbppsItemsSketch<>(5);
    final byte[] bytes = sk.toByteArray(new ArrayOfStringsSerDe());
    final MemorySegment seg = MemorySegment.ofArray(bytes);
    PreambleUtil.insertK(seg, Integer.MAX_VALUE);
    EbppsItemsSketch.heapify(seg, new ArrayOfStringsSerDe());
  }

  @Test(expectedExceptions = SketchesArgumentException.class)
  public void deserializeBadSerVer() {
    final EbppsItemsSketch<String> sk = new EbppsItemsSketch<>(5);
    final byte[] bytes = sk.toByteArray(new ArrayOfStringsSerDe());
    final MemorySegment seg = MemorySegment.ofArray(bytes);
    PreambleUtil.insertSerVer(seg, -1);
    EbppsItemsSketch.heapify(seg, new ArrayOfStringsSerDe());
  }

  @Test(expectedExceptions = SketchesArgumentException.class)
  public void deserializeBadFamily() {
    final EbppsItemsSketch<String> sk = new EbppsItemsSketch<>(5);
    final byte[] bytes = sk.toByteArray(new ArrayOfStringsSerDe());
    final MemorySegment seg = MemorySegment.ofArray(bytes);
    PreambleUtil.insertFamilyID(seg, 0);
    EbppsItemsSketch.heapify(seg, new ArrayOfStringsSerDe());
  }

  @Test(expectedExceptions = SketchesArgumentException.class)
  public void deserializeNegativeN() {
    final EbppsItemsSketch<String> sk = new EbppsItemsSketch<>(5);
    for (int i = 0; i < 10; ++i) {
      sk.update(Integer.toString(i));
    }
    final byte[] bytes = sk.toByteArray(new ArrayOfStringsSerDe());
    final MemorySegment seg = MemorySegment.ofArray(bytes);
    PreambleUtil.insertN(seg, -1000);
    EbppsItemsSketch.heapify(seg, new ArrayOfStringsSerDe());
  }

  @Test(expectedExceptions = SketchesArgumentException.class)
  public void deserializeNonEmptyZeroN() {
    final EbppsItemsSketch<String> sk = new EbppsItemsSketch<>(5);
    for (int i = 0; i < 10; ++i) {
      sk.update(Integer.toString(i));
    }
    final byte[] bytes = sk.toByteArray(new ArrayOfStringsSerDe());
    final MemorySegment seg = MemorySegment.ofArray(bytes);
    PreambleUtil.insertN(seg, 0); // the empty flag stays clear
    EbppsItemsSketch.heapify(seg, new ArrayOfStringsSerDe());
  }

  @Test(expectedExceptions = SketchesArgumentException.class)
  public void deserializeNaNCumulativeWeight() {
    final EbppsItemsSketch<String> sk = new EbppsItemsSketch<>(5);
    for (int i = 0; i < 10; ++i) {
      sk.update(Integer.toString(i));
    }
    final byte[] bytes = sk.toByteArray(new ArrayOfStringsSerDe());
    final MemorySegment seg = MemorySegment.ofArray(bytes);
    PreambleUtil.insertEbppsCumulativeWeight(seg, Double.NaN);
    EbppsItemsSketch.heapify(seg, new ArrayOfStringsSerDe());
  }

  @Test(expectedExceptions = SketchesArgumentException.class)
  public void deserializeInfiniteMaxWeight() {
    final EbppsItemsSketch<String> sk = new EbppsItemsSketch<>(5);
    for (int i = 0; i < 10; ++i) {
      sk.update(Integer.toString(i));
    }
    final byte[] bytes = sk.toByteArray(new ArrayOfStringsSerDe());
    final MemorySegment seg = MemorySegment.ofArray(bytes);
    PreambleUtil.insertEbppsMaxWeight(seg, Double.POSITIVE_INFINITY);
    EbppsItemsSketch.heapify(seg, new ArrayOfStringsSerDe());
  }

  @Test(expectedExceptions = SketchesArgumentException.class)
  public void deserializeNegativeRho() {
    final EbppsItemsSketch<String> sk = new EbppsItemsSketch<>(5);
    for (int i = 0; i < 10; ++i) {
      sk.update(Integer.toString(i));
    }
    final byte[] bytes = sk.toByteArray(new ArrayOfStringsSerDe());
    final MemorySegment seg = MemorySegment.ofArray(bytes);
    PreambleUtil.insertEbppsRho(seg, -0.1);
    EbppsItemsSketch.heapify(seg, new ArrayOfStringsSerDe());
  }

  @Test(expectedExceptions = SketchesArgumentException.class)
  public void deserializeNegativeC() {
    final EbppsItemsSketch<String> sk = new EbppsItemsSketch<>(5);
    for (int i = 0; i < 10; ++i) {
      sk.update(Integer.toString(i));
    }
    final byte[] bytes = sk.toByteArray(new ArrayOfStringsSerDe());
    final MemorySegment seg = MemorySegment.ofArray(bytes);
    seg.set(JAVA_DOUBLE_UNALIGNED, 40, -2.0); // from the defined spec
    EbppsItemsSketch.heapify(seg, new ArrayOfStringsSerDe());
  }

  @Test(expectedExceptions = SketchesArgumentException.class)
  public void deserializeTooShort() {
    final EbppsItemsSketch<Long> sk = new EbppsItemsSketch<>(5);
    for (long i = 0; i < 10; ++i) {
      sk.update(i);
    }
    final byte[] bytes = sk.toByteArray(new ArrayOfLongsSerDe());
    final MemorySegment seg = MemorySegment.ofArray(bytes);
    final MemorySegment shortSeg = seg.asSlice(0, seg.byteSize() - 1);
    EbppsItemsSketch.heapify(shortSeg, new ArrayOfLongsSerDe());
  }

  // A merge must keep the larger maximum weight of the two sketches. Otherwise a later update
  // uses the smaller one and the sample stops being proportional to weight.
  // C depends only on the sequence of rho values, so these checks are deterministic.
  // See apache/datasketches-cpp#581.
  @Test
  public void mergeKeepsMaxWeight() {
    final int k = 10;
    final int n = 1000;
    final double heavyWt = 500.0;

    // reference: the same items in a single sketch
    final EbppsItemsSketch<Long> ref = new EbppsItemsSketch<>(k);
    for (long i = 0; i < n; ++i) { ref.update(i, 1.0); }
    ref.update(-1L, heavyWt);
    ref.update(-2L, 1.0);
    assertEquals(ref.getC(), (n + 1 + heavyWt) / heavyWt, EPS);

    // the heavy item merged into the larger sketch
    final EbppsItemsSketch<Long> big = buildUnitWeightSketch(k, n);
    big.merge(buildHeavySketch(k, heavyWt));
    checkAfterOneUpdate(big, ref);

    // the larger sketch merged into the heavy one: merge() takes the swap path
    final EbppsItemsSketch<Long> heavy = buildHeavySketch(k, heavyWt);
    heavy.merge(buildUnitWeightSketch(k, n));
    checkAfterOneUpdate(heavy, ref);

    // the maximum weight must also survive serialization
    final EbppsItemsSketch<Long> big2 = buildUnitWeightSketch(k, n);
    big2.merge(buildHeavySketch(k, heavyWt));
    checkAfterOneUpdate(heapifyCopy(big2), ref);

    final EbppsItemsSketch<Long> heavy2 = buildHeavySketch(k, heavyWt);
    heavy2.merge(buildUnitWeightSketch(k, n));
    checkAfterOneUpdate(heapifyCopy(heavy2), ref);
  }

  private static EbppsItemsSketch<Long> buildUnitWeightSketch(final int k, final int n) {
    final EbppsItemsSketch<Long> sk = new EbppsItemsSketch<>(k);
    for (long i = 0; i < n; ++i) { sk.update(i, 1.0); }
    return sk;
  }

  private static EbppsItemsSketch<Long> buildHeavySketch(final int k, final double heavyWt) {
    final EbppsItemsSketch<Long> sk = new EbppsItemsSketch<>(k);
    sk.update(-1L, heavyWt);
    return sk;
  }

  private static EbppsItemsSketch<Long> heapifyCopy(final EbppsItemsSketch<Long> sk) {
    final byte[] bytes = sk.toByteArray(new ArrayOfLongsSerDe());
    return EbppsItemsSketch.heapify(MemorySegment.ofArray(bytes), new ArrayOfLongsSerDe());
  }

  private static void checkAfterOneUpdate(final EbppsItemsSketch<Long> sk, final EbppsItemsSketch<Long> ref) {
    sk.update(-2L, 1.0);
    assertEquals(sk.getN(), ref.getN());
    assertEquals(sk.getCumulativeWeight(), ref.getCumulativeWeight(), EPS);
    assertEquals(sk.getC(), ref.getC(), EPS);
  }

  @Test
  public void mergeWhereRoundingPutsThetaAboveOne() {
    // In exact arithmetic each merged item's theta is 1.0 here; in doubles it rounds to 1.0000000000000002.
    final EbppsItemsSketch<String> a = new EbppsItemsSketch<>(5);
    final EbppsItemsSketch<String> b = new EbppsItemsSketch<>(5);
    for (int i = 0; i < 3; ++i) {
      a.update("a" + i, 0.1);
      b.update("b" + i, 0.1);
    }
    a.merge(b);
    assertEquals(a.getN(), 6);
    assertEquals(a.getCumulativeWeight(), 0.6, EPS);
    assertEquals(a.getC(), 5.0, EPS);
  }

  @Test
  public void randomMergesDoNotThrow() {
    final java.util.Random rand = new java.util.Random(1);
    for (int t = 0; t < 2000; ++t) {
      final int k = 1 + rand.nextInt(50);
      final EbppsItemsSketch<Integer> a = new EbppsItemsSketch<>(k);
      final EbppsItemsSketch<Integer> b = new EbppsItemsSketch<>(k);
      final int nA = 1 + rand.nextInt(200);
      final int nB = 1 + rand.nextInt(200);
      double totalWt = 0.0;
      for (int i = 0; i < nA; ++i) {
        final double wt = 0.001 + (rand.nextDouble() * 1000);
        a.update(i, wt);
        totalWt += wt;
      }
      for (int i = 0; i < nB; ++i) {
        final double wt = 0.001 + (rand.nextDouble() * 1000);
        b.update(-i - 1, wt);
        totalWt += wt;
      }
      a.merge(b);
      assertEquals(a.getN(), nA + nB);
      assertEquals(a.getCumulativeWeight(), totalWt, totalWt * EPS);
      // C is a sum of many scaled terms, so allow a relative rounding error
      assertTrue(a.getC() <= (k * (1 + 1e-12)), "C = " + a.getC() + " > k = " + k);
    }
  }

  @Test
  public void updateWithWeightsNearTopOfDoubleRange() {
    // 1 / weight loses precision for these weights, so rho * weight can round to just above 1.0
    for (final double wt : new double[] {5.5e307, 1.1e308, 1.7e308}) {
      final EbppsItemsSketch<Integer> sk = new EbppsItemsSketch<>(10);
      sk.update(1, wt);
      assertEquals(sk.getN(), 1);
      assertEquals(sk.getC(), 1.0);
      assertEquals(sk.getResult().size(), 1);
    }

    // a heavier second item downsamples the first one to half an item
    final EbppsItemsSketch<Integer> sk = new EbppsItemsSketch<>(10);
    sk.update(1, 5.5e307);
    sk.update(2, 1.1e308);
    assertEquals(sk.getN(), 2);
    assertEquals(sk.getC(), 1.5, EPS);
    // the heavier item is always kept
    assertTrue(sk.getResult().contains(2));
  }

  @Test
  public void updateRejectsInfiniteCumulativeWeight() {
    final EbppsItemsSketch<Integer> sk = new EbppsItemsSketch<>(10);
    for (int i = 0; i < 17; i++) { sk.update(i, 1e307); }
    final double cumWt = sk.getCumulativeWeight();
    final double c = sk.getC();

    try {
      sk.update(17, 1e307); // the cumulative weight would be 1.8e308
      fail();
    } catch (final SketchesArgumentException e) {
      // expected
    }

    // the sketch is unchanged and still usable
    assertEquals(sk.getN(), 17);
    assertEquals(sk.getCumulativeWeight(), cumWt);
    assertEquals(sk.getC(), c);
    assertEquals(sk.getResult().size(), 10);
    sk.update(17, 1.0);
    assertEquals(sk.getN(), 18);
  }

  @Test
  public void mergeRejectsInfiniteCumulativeWeight() {
    final EbppsItemsSketch<Integer> sk1 = new EbppsItemsSketch<>(10);
    final EbppsItemsSketch<Integer> sk2 = new EbppsItemsSketch<>(5);
    for (int i = 0; i < 12; i++) { sk1.update(i, 1e307); }
    for (int i = 0; i < 9; i++) { sk2.update(100 + i, 1e307); }

    // in both directions, so both the in-place and the swapped merge are covered
    for (final boolean swap : new boolean[] {false, true}) {
      final EbppsItemsSketch<Integer> target = swap ? sk2 : sk1;
      final EbppsItemsSketch<Integer> source = swap ? sk1 : sk2;
      final int k = target.getK();
      final long n = target.getN();
      final double cumWt = target.getCumulativeWeight();
      final double c = target.getC();
      try {
        target.merge(source);
        fail();
      } catch (final SketchesArgumentException e) {
        // expected
      }
      assertEquals(target.getK(), k);
      assertEquals(target.getN(), n);
      assertEquals(target.getCumulativeWeight(), cumWt);
      assertEquals(target.getC(), c);
    }
  }

  @Test
  public void mergeWithCumulativeWeightAtMaximum() {
    // the total is exactly Double.MAX_VALUE, which is finite, but adding the items one at a time
    // can round past it
    final double wt = Double.MAX_VALUE / 4;
    final EbppsItemsSketch<Integer> sk1 = new EbppsItemsSketch<>(1);
    final EbppsItemsSketch<Integer> sk2 = new EbppsItemsSketch<>(1);
    sk1.update(1, wt);
    sk1.update(2, wt);
    sk2.update(3, wt);
    sk2.update(4, wt);
    sk1.merge(sk2);

    assertEquals(sk1.getN(), 4);
    assertEquals(sk1.getCumulativeWeight(), Double.MAX_VALUE);
    assertEquals(sk1.getC(), 1.0, EPS);
    assertEquals(sk1.getResult().size(), 1);
  }

  @Test
  public void mergeWithCumulativeWeightNearMaximum() {
    // a finite total near Double.MAX_VALUE whose running total inside the merge can round past it
    final double max = Double.MAX_VALUE;
    final EbppsItemsSketch<Integer> sk1 = new EbppsItemsSketch<>(2);
    final EbppsItemsSketch<Integer> sk2 = new EbppsItemsSketch<>(2);
    sk1.update(1, (max / 10) * 9);
    for (int i = 2; i <= 4; i++) { sk2.update(i, max / 10 / 3); }
    final double total = sk1.getCumulativeWeight() + sk2.getCumulativeWeight();
    sk1.merge(sk2);

    assertEquals(sk1.getN(), 4);
    assertEquals(sk1.getCumulativeWeight(), total);
    assertEquals(sk1.getC(), total / ((max / 10) * 9), EPS);
    // the heavy item has theta 1.0, so it is always kept
    assertTrue(sk1.getResult().contains(1));
  }
}
