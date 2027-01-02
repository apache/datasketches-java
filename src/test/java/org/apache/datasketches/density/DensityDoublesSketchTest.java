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

package org.apache.datasketches.density;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;
import java.util.Random;

import org.apache.datasketches.common.SketchesArgumentException;
import org.apache.datasketches.common.SketchesReadOnlyException;
import org.apache.datasketches.common.SketchesStateException;
import org.testng.annotations.Test;

public class DensityDoublesSketchTest {
  private static final ValueLayout.OfInt INT = ValueLayout.JAVA_INT_UNALIGNED;
  private static final ValueLayout.OfLong LONG = ValueLayout.JAVA_LONG_UNALIGNED;

  private static DensityDoublesSketch build(final int k, final int dim, final int n, final long seed) {
    final DensityDoublesSketch sk = DensityDoublesSketch.newHeapInstance(k, dim);
    final Random rand = new Random(seed);
    for (int i = 0; i < n; i++) { sk.update(randomPoint(rand, dim)); }
    return sk;
  }

  private static double[] randomPoint(final Random rand, final int dim) {
    final double[] p = new double[dim];
    for (int j = 0; j < dim; j++) { p[j] = rand.nextGaussian(); }
    return p;
  }

  private static MemorySegment seg(final byte[] bytes) { return MemorySegment.ofArray(bytes); }

  private static void checkValid(final DensityDoublesSketch sk) {
    int count = 0;
    final DensitySketchIterator<double[]> it = sk.iterator();
    while (it.next()) {
      count++;
      assertEquals(it.getPoint().length, sk.getDim());
      assertEquals(Long.bitCount(it.getWeight()), 1);
      assertTrue(it.getWeight() > 0);
    }
    assertEquals(count, sk.getNumRetained());
  }

  @Test
  public void empty() {
    final DensityDoublesSketch sk = DensityDoublesSketch.newHeapInstance(10, 3);
    assertTrue(sk.isEmpty());
    assertFalse(sk.isEstimationMode());
    assertFalse(sk.isReadOnly());
    assertEquals(sk.getK(), 10);
    assertEquals(sk.getDim(), 3);
    assertEquals(sk.getN(), 0);
    assertEquals(sk.getNumRetained(), 0);
    assertFalse(sk.iterator().next());
    assertThrows(SketchesStateException.class, () -> sk.getEstimate(new double[3]));
    assertEquals(sk.toByteArray().length, 12);
    for (final DensityDoublesSketch sk2 : new DensityDoublesSketch[] {
        DensityDoublesSketch.heapify(seg(sk.toByteArray())), DensityDoublesSketch.wrap(seg(sk.toByteArray()))}) {
      assertTrue(sk2.isEmpty());
      assertEquals(sk2.getDim(), 3);
      assertFalse(sk2.iterator().next());
      assertEquals(sk2.toByteArray(), sk.toByteArray());
    }
  }

  @Test
  public void constructorChecks() {
    assertThrows(SketchesArgumentException.class, () -> DensityDoublesSketch.newHeapInstance(1, 3));
    assertThrows(SketchesArgumentException.class, () -> DensityDoublesSketch.newHeapInstance(65536, 3));
    assertThrows(SketchesArgumentException.class, () -> DensityDoublesSketch.newHeapInstance(10, 0));
    assertThrows(NullPointerException.class, () -> DensityDoublesSketch.newHeapInstance(10, 3, null));
    assertEquals(DensityDoublesSketch.heapify(seg(DensityDoublesSketch.newHeapInstance(65535, 1).toByteArray())).getK(), 65535);
  }

  @Test
  public void oneItem() {
    final DensityDoublesSketch sk = DensityDoublesSketch.newHeapInstance(10, 3);
    sk.update(new double[] {0, 0, 0});
    assertEquals(sk.getEstimate(new double[] {0, 0, 0}), 1.0);
    assertEquals(sk.getEstimate(new double[] {1, 0, 0}), Math.exp(-1), 1e-15);
    assertTrue(sk.getEstimate(new double[] {9, 9, 9}) < 1e-6);
  }

  @Test
  public void updateCopiesThePoint() {
    final DensityDoublesSketch sk = DensityDoublesSketch.newHeapInstance(10, 1);
    final double[] p = {0};
    sk.update(p);
    p[0] = 5;
    assertEquals(sk.getEstimate(new double[] {0}), 1.0);
    final DensitySketchIterator<double[]> it = sk.iterator();
    assertTrue(it.next());
    it.getPoint()[0] = 5;
    assertEquals(sk.getEstimate(new double[] {0}), 1.0);
    assertNotSame(it.getPoint(), it.getPoint());
  }

  @Test
  public void exactBeforeCompaction() {
    final int n = 50;
    final DensityDoublesSketch sk = build(50, 4, n, 1);
    assertFalse(sk.isEstimationMode());
    final double[] q = new double[4];
    final Random rand = new Random(1);
    double sum = 0;
    for (int i = 0; i < n; i++) {
      double d2 = 0;
      for (final double v : randomPoint(rand, 4)) { d2 += v * v; }
      sum += Math.exp(-d2);
    }
    assertEquals(sk.getEstimate(q), sum / n, 1e-14);
  }

  @Test
  public void estimatesAreClose() {
    final int n = 20_000;
    final DensityDoublesSketch sk = build(200, 2, n, 2);
    assertTrue(sk.isEstimationMode());
    assertEquals(sk.getN(), n);
    assertTrue(sk.getNumRetained() < (200 * sk.getNumLevels()));
    checkValid(sk);
    //the density of a standard normal in 2 dimensions with this kernel is exp(-|q|^2 / 3) / 3
    for (final double x : new double[] {0, 0.5, 1, 2}) {
      assertEquals(sk.getEstimate(new double[] {x, 0}), Math.exp((-x * x) / 3) / 3, 0.03);
    }
  }

  @Test
  public void customKernel() {
    final DensityDoublesSketch sk = DensityDoublesSketch.newHeapInstance(10, 1, (a, b) -> a[0] == b[0] ? 1 : 0);
    for (int i = 0; i < 8; i++) { sk.update(new double[] {i % 2}); }
    assertEquals(sk.getEstimate(new double[] {1}), 0.5);
    assertEquals(DensityDoublesSketch.heapify(seg(sk.toByteArray()), (_, _) -> 2).getEstimate(new double[1]), 2.0);
    assertEquals(DensityDoublesSketch.wrap(seg(sk.toByteArray()), (_, _) -> 2).getEstimate(new double[1]), 2.0);
  }

  @Test
  public void failingKernelLeavesAValidSketch() {
    final boolean[] fail = {false};
    final DensityDoublesSketch sk = DensityDoublesSketch.newHeapInstance(10, 1, (a, b) -> {
      if (fail[0]) { throw new IllegalStateException(); }
      return GaussianKernel.forDoubles().evaluate(a, b);
    });
    for (int i = 0; i < 10; i++) { sk.update(new double[] {i}); }
    fail[0] = true;
    assertThrows(IllegalStateException.class, () -> sk.update(new double[] {10}));
    assertEquals(sk.getN(), 10);
    assertEquals(sk.getNumRetained(), 10);
    fail[0] = false;
    sk.update(new double[] {10});
    assertEquals(sk.getN(), 11);
    checkValid(sk);
  }

  @Test
  public void dimensionMismatch() {
    final DensityDoublesSketch sk = build(10, 3, 5, 3);
    assertThrows(SketchesArgumentException.class, () -> sk.update(new double[2]));
    assertThrows(SketchesArgumentException.class, () -> sk.getEstimate(new double[4]));
    assertThrows(SketchesArgumentException.class, () -> sk.merge(build(10, 2, 5, 3)));
    sk.merge(DensityDoublesSketch.newHeapInstance(10, 2)); //an empty sketch is ignored
    assertEquals(sk.getN(), 5);
  }

  @Test
  public void merge() {
    final DensityDoublesSketch sk1 = build(100, 2, 10_000, 4);
    final DensityDoublesSketch sk2 = build(50, 2, 30_000, 5);
    final byte[] before = sk2.toByteArray();
    sk1.merge(sk2);
    assertEquals(sk2.toByteArray(), before);
    assertEquals(sk1.getN(), 40_000);
    assertEquals(sk1.getK(), 100);
    checkValid(sk1);
    assertEquals(sk1.getEstimate(new double[2]), 1.0 / 3, 0.08);

    final DensityDoublesSketch sk3 = DensityDoublesSketch.newHeapInstance(100, 2);
    sk3.merge(DensityDoublesSketch.wrap(seg(before)));
    assertEquals(sk3.getN(), 30_000);
    checkValid(sk3);
  }

  @Test
  public void mergeSmallAndSelf() {
    final DensityDoublesSketch sk1 = DensityDoublesSketch.newHeapInstance(10, 4);
    sk1.update(new double[] {0, 0, 0, 0});
    sk1.update(new double[] {1, 2, 3, 4});
    final DensityDoublesSketch sk2 = DensityDoublesSketch.newHeapInstance(10, 4);
    sk2.update(new double[] {5, 6, 7, 8});
    sk1.merge(sk2);
    assertEquals(sk1.getN(), 3);
    assertEquals(sk1.getNumRetained(), 3);
    sk1.merge(sk1);
    assertEquals(sk1.getN(), 6);
    assertEquals(sk1.getNumRetained(), 6);
    checkValid(sk1);
  }

  @Test
  public void pointsFarApart() {
    //The kernel is exactly 0 between these points. The total weight must still be close to n on average.
    final int n = 1000;
    final int runs = 100;
    double sum = 0;
    for (int r = 0; r < runs; r++) {
      final DensityDoublesSketch sk = DensityDoublesSketch.newHeapInstance(10, 1);
      for (int i = 0; i < n; i++) { sk.update(new double[] {100 * i}); }
      checkValid(sk);
      final DensitySketchIterator<double[]> it = sk.iterator();
      while (it.next()) { sum += it.getWeight(); }
    }
    assertEquals(sum / runs / n, 1.0, 0.15);
  }

  @Test
  public void mergeRetainsAtLeastOnePoint() {
    for (int r = 0; r < 200; r++) {
      final DensityDoublesSketch sk1 = DensityDoublesSketch.newHeapInstance(4, 1);
      final DensityDoublesSketch sk2 = DensityDoublesSketch.newHeapInstance(4, 1);
      for (int i = 0; i < 2; i++) {
        sk1.update(new double[] {100 * i});
        sk2.update(new double[] {100 * (i + 2)});
      }
      sk1.merge(sk2);
      assertFalse(sk1.isEmpty());
      assertEquals(sk1.getN(), 4);
      assertTrue((sk1.getNumRetained() >= 1) && (sk1.getNumRetained() <= 3));
      checkValid(sk1);
      assertEquals(DensityDoublesSketch.heapify(seg(sk1.toByteArray())).getN(), 4);
    }
  }

  @Test
  public void reset() {
    final DensityDoublesSketch sk = build(10, 3, 1000, 6);
    sk.reset();
    assertEquals(sk.toByteArray(), DensityDoublesSketch.newHeapInstance(10, 3).toByteArray());
    sk.update(new double[3]);
    assertEquals(sk.getN(), 1);
  }

  @Test
  public void roundTrips() {
    for (final int n : new int[] {1, 9, 10, 11, 1000, 20_000}) {
      final DensityDoublesSketch sk = build(10, 3, n, n);
      final byte[] bytes = sk.toByteArray();
      assertEquals(bytes.length, sk.getSerializedSizeBytes());
      final double[] q = {0.1, 0, 1};
      final DensityDoublesSketch heap = DensityDoublesSketch.heapify(seg(bytes));
      assertEquals(heap.toByteArray(), bytes);
      assertEquals(heap.getEstimate(q), sk.getEstimate(q));
      heap.update(q);
      assertEquals(heap.getN(), n + 1);
      checkValid(heap);

      try (Arena arena = Arena.ofConfined()) {
        final MemorySegment offHeap = arena.allocate(bytes.length + 1).asSlice(1); //unaligned
        MemorySegment.copy(seg(bytes), 0, offHeap, 0, bytes.length);
        final DensityDoublesSketch wrap = DensityDoublesSketch.wrap(offHeap);
        assertTrue(wrap.isReadOnly() && wrap.hasMemorySegment() && wrap.isOffHeap() && wrap.isSameResource(offHeap));
        assertEquals(wrap.getN(), n);
        assertEquals(wrap.getEstimate(q), sk.getEstimate(q));
        assertEquals(wrap.toByteArray(), bytes);
        checkValid(wrap);
      }
    }
  }

  @Test
  public void wrapIsReadOnly() {
    final DensityDoublesSketch sk = build(10, 3, 100, 7);
    final MemorySegment seg = seg(sk.toByteArray());
    final DensityDoublesSketch wrap = DensityDoublesSketch.wrap(seg.asReadOnly());
    assertThrows(SketchesReadOnlyException.class, () -> wrap.update(new double[3]));
    assertThrows(SketchesReadOnlyException.class, () -> wrap.merge(sk));
    assertThrows(SketchesReadOnlyException.class, wrap::reset);
    assertFalse(wrap.isOffHeap());
    assertFalse(sk.hasMemorySegment() || sk.isOffHeap() || sk.isSameResource(seg) || sk.isReadOnly());
  }

  @Test
  public void legacyFamilyId() {
    final byte[] bytes = build(10, 3, 100, 8).toByteArray();
    assertEquals(bytes[2], 23);
    final byte[] legacy = bytes.clone();
    legacy[2] = 19;
    assertEquals(DensityDoublesSketch.heapify(seg(legacy)).toByteArray(), bytes);
    final byte[] legacyEmpty = DensityDoublesSketch.newHeapInstance(10, 3).toByteArray();
    legacyEmpty[2] = 19;
    assertTrue(DensityDoublesSketch.heapify(seg(legacyEmpty)).isEmpty());
  }

  private static void rejects(final byte[] bytes) {
    assertThrows(SketchesArgumentException.class, () -> DensityDoublesSketch.heapify(seg(bytes)));
    assertThrows(SketchesArgumentException.class, () -> DensityDoublesSketch.wrap(seg(bytes)));
  }

  private static void rejectsByte(final byte[] image, final int offset, final int value) {
    final byte[] bytes = image.clone();
    bytes[offset] = (byte) value;
    rejects(bytes);
  }

  private static void rejectsInt(final byte[] image, final int offset, final int value) {
    final byte[] bytes = image.clone();
    seg(bytes).set(INT, offset, value);
    rejects(bytes);
  }

  private static void rejectsN(final byte[] image, final long n) {
    final byte[] bytes = image.clone();
    seg(bytes).set(LONG, 16, n);
    rejects(bytes);
  }

  @Test
  public void imageChecks() {
    final DensityDoublesSketch sk = build(10, 3, 100, 9);
    final byte[] image = sk.toByteArray();
    final byte[] empty = DensityDoublesSketch.newHeapInstance(10, 3).toByteArray();
    for (int len = 0; len < image.length; len++) { rejects(Arrays.copyOf(image, len)); }
    for (int len = 0; len < empty.length; len++) { rejects(Arrays.copyOf(empty, len)); }
    for (final int pre : new int[] {0, 1, 3, 5, 7, 255}) { rejectsByte(image, 0, pre); }
    for (final int pre : new int[] {0, 1, 5, 6}) { rejectsByte(empty, 0, pre); }
    rejectsByte(image, 1, 0);
    rejectsByte(image, 1, 2);
    rejectsByte(image, 2, 18);
    for (final int flags : new int[] {1, 2, 4, 5, 8, 128}) { rejectsByte(image, 3, flags); }
    rejectsByte(empty, 3, 0);
    rejectsByte(empty, 3, 5);
    rejectsByte(image, 4, 1); //k
    for (final int dim : new int[] {0, -1, Integer.MIN_VALUE, Integer.MAX_VALUE}) { rejectsInt(image, 8, dim); }
    rejectsInt(empty, 8, 0);
    for (final int num : new int[] {0, -1, sk.getNumRetained() + 1, 101}) { rejectsInt(image, 12, num); }
    for (final long n : new long[] {0, sk.getNumRetained() - 1, -1, Long.MIN_VALUE}) { rejectsN(image, n); }
    for (final int size : new int[] {-1, Integer.MIN_VALUE, sk.getNumRetained() + 1}) { rejectsInt(image, 24, size); }
  }

  //One point in the given level, and nothing in the levels below it
  private static byte[] onePointAt(final int height, final int k, final long n) {
    final byte[] one = build(k, 1, 1, 10).toByteArray();
    final int empties = height * Integer.BYTES;
    final byte[] bytes = new byte[one.length + empties];
    System.arraycopy(one, 0, bytes, 0, 24);
    System.arraycopy(one, 24, bytes, 24 + empties, one.length - 24);
    seg(bytes).set(LONG, 16, n);
    return bytes;
  }

  @Test
  public void levelLimit() {
    final DensityDoublesSketch sk = DensityDoublesSketch.heapify(seg(onePointAt(62, 2, Long.MAX_VALUE - 1)));
    final DensitySketchIterator<double[]> it = sk.iterator();
    assertTrue(it.next());
    assertEquals(it.getWeight(), 1L << 62);
    assertEquals(sk.getEstimate(it.getPoint()), 0.5, 1e-9);
    rejects(onePointAt(63, 2, Long.MAX_VALUE));
    //the top level cannot be compacted
    final byte[] image = onePointAt(62, 2, 1L << 61);
    final DensityDoublesSketch top = DensityDoublesSketch.newHeapInstance(2, 1);
    for (int i = 0; i < 3; i++) { top.merge(DensityDoublesSketch.wrap(seg(image))); }
    for (int i = 0; i < 1000; i++) { top.update(new double[] {i}); }
    assertTrue(top.getNumLevels() <= DensitySketch.MAX_LEVELS);
    checkValid(top);
  }

  @Test
  public void largestN() {
    final DensityDoublesSketch sk = DensityDoublesSketch.heapify(seg(onePointAt(5, 10, Long.MAX_VALUE - 1)));
    sk.update(new double[1]);
    final byte[] full = sk.toByteArray();
    assertThrows(SketchesStateException.class, () -> sk.update(new double[1]));
    assertThrows(SketchesArgumentException.class, () -> sk.merge(build(10, 1, 1, 11)));
    assertEquals(sk.toByteArray(), full);
  }

  @Test
  public void strings() {
    final DensityDoublesSketch sk = build(10, 3, 100, 12);
    assertTrue(sk.toString().contains("Retained points : " + sk.getNumRetained()));
    assertTrue(sk.toString(true, true).length() > sk.toString(true, false).length());
    assertTrue(sk.toString(true, false).length() > sk.toString().length());
  }
}
