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

package org.apache.datasketches.thetacommon;

import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import java.lang.foreign.MemorySegment;

import org.apache.datasketches.common.Family;
import org.apache.datasketches.common.SketchesArgumentException;
import org.apache.datasketches.theta.ThetaSetOperation;
import org.apache.datasketches.theta.ThetaSketch;
import org.apache.datasketches.theta.ThetaUnion;
import org.apache.datasketches.theta.UpdatableThetaSketch;
import org.apache.datasketches.theta.UpdatableThetaSketchBuilder;
import org.apache.datasketches.tuple.TupleSketch;
import org.apache.datasketches.tuple.UpdatableTupleSketch;
import org.apache.datasketches.tuple.UpdatableTupleSketchBuilder;
import org.apache.datasketches.tuple.adouble.DoubleSummary;
import org.apache.datasketches.tuple.adouble.DoubleSummaryDeserializer;
import org.apache.datasketches.tuple.adouble.DoubleSummaryFactory;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSetOperationBuilder;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUnion;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUpdatableSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUpdatableSketchBuilder;
import org.testng.annotations.Test;

/**
 * Checks sketches with a very small sampling probability, <i>p</i>. The conversion of <i>p</i> to the starting
 * <i>thetaLong</i> rounds down, and must not give zero.
 */
public class StartingThetaTest {
  private static final double MIN_THETA = 0x1p-63;
  private static final int N = 1000;
  //the first three are less than the smallest theta, the others are not exact as a thetaLong
  private static final float[] SMALL_P = {Float.MIN_VALUE, 1e-30f, 1e-19f, 1.2e-19f, 3e-18f, 1e-16f, 1e-14f, 3e-13f};

  private static MemorySegment seg(final byte[] image) {
    return MemorySegment.ofArray(image);
  }

  private static double expectedTheta(final float p) {
    return Math.max(MIN_THETA, Math.floor(p * 0x1p63) * MIN_THETA);
  }

  @Test
  public void startingThetaLong() {
    assertEquals(ThetaUtil.startingThetaLong(Float.MIN_VALUE), 1L);
    assertEquals(ThetaUtil.startingThetaLong(1e-19f), 1L);
    assertEquals(ThetaUtil.startingThetaLong(0x1p-63f), 1L);
    assertEquals(ThetaUtil.startingThetaLong(0x1p-62f), 2L);
    assertEquals(ThetaUtil.startingThetaLong(0.5f), 1L << 62);
    assertEquals(ThetaUtil.startingThetaLong(1f), Long.MAX_VALUE);
  }

  @Test
  public void thetaSketches() {
    for (final float p : SMALL_P) {
      final UpdatableThetaSketchBuilder bldr = UpdatableThetaSketch.builder().setP(p);
      checkTheta(bldr.build(), p);
      checkTheta(bldr.build(seg(new byte[1 << 17])), p);
      for (final int k : new int[] {512, 1 << 16}) {
        checkTheta(bldr.setFamily(Family.ALPHA).setNominalEntries(k).build(), p);
      }
    }
  }

  private static void checkTheta(final UpdatableThetaSketch sk, final float p) {
    for (int trial = 0; trial < 2; trial++) { //the second time after a reset
      assertEquals(sk.getEstimate(), 0.0);
      assertEquals(sk.getUpperBound(2), 0.0);
      for (int i = 0; i < N; i++) { sk.update(i); }
      assertEquals(sk.getTheta(), expectedTheta(p));
      assertEquals(sk.getRetainedEntries(true), 0);
      assertEquals(sk.getEstimate(), 0.0);
      assertEquals(sk.getLowerBound(2), 0.0);
      assertTrue(Double.isFinite(sk.getUpperBound(2)));
      final UpdatableThetaSketch heapified = UpdatableThetaSketch.heapify(seg(sk.toByteArray()));
      assertEquals(heapified.getTheta(), sk.getTheta());
      assertEquals(heapified.getEstimate(), 0.0);
      assertEquals(heapified.getUpperBound(2), sk.getUpperBound(2));
      assertEquals(ThetaSketch.heapify(seg(sk.compact().toByteArray())).getTheta(), sk.getTheta());
      sk.reset();
    }
  }

  @Test
  public void thetaUnion() {
    for (final float p : SMALL_P) {
      final ThetaUnion union = ThetaSetOperation.builder().setP(p).buildUnion();
      for (int i = 0; i < N; i++) { union.update(i); }
      assertEquals(union.getResult().getTheta(), expectedTheta(p));
      assertEquals(union.getResult().getEstimate(), 0.0);
      final ThetaUnion heapified = (ThetaUnion) ThetaSetOperation.heapify(seg(union.toByteArray()));
      assertEquals(heapified.getResult().getTheta(), expectedTheta(p));
    }
  }

  @Test
  @SuppressWarnings("deprecation")
  public void tupleSketch() {
    final DoubleSummaryFactory factory = new DoubleSummaryFactory(DoubleSummary.Mode.Sum);
    final DoubleSummaryDeserializer deserializer = new DoubleSummaryDeserializer();
    for (final float p : SMALL_P) {
      final UpdatableTupleSketch<Double, DoubleSummary> sk =
          new UpdatableTupleSketchBuilder<>(factory).setSamplingProbability(p).build();
      for (int trial = 0; trial < 2; trial++) {
        for (int i = 0; i < N; i++) { sk.update(i, 1.0); }
        assertEquals(sk.getTheta(), expectedTheta(p));
        assertEquals(sk.getEstimate(), 0.0);
        assertTrue(Double.isFinite(sk.getUpperBound(2)));
        assertEquals(TupleSketch.heapifySketch(seg(sk.compact().toByteArray()), deserializer).getTheta(), sk.getTheta());
        assertEquals(TupleSketch.heapifyUpdatableSketch(seg(sk.toByteArray()), deserializer, factory).getTheta(),
            sk.getTheta());
        sk.reset();
      }
    }
  }

  @Test
  public void arrayOfDoublesSketch() {
    for (final float p : SMALL_P) {
      final ArrayOfDoublesUpdatableSketchBuilder bldr = new ArrayOfDoublesUpdatableSketchBuilder().setSamplingProbability(p);
      for (final ArrayOfDoublesUpdatableSketch sk : new ArrayOfDoublesUpdatableSketch[] {
          bldr.build(), bldr.build(seg(new byte[1 << 18]))}) {
        for (int trial = 0; trial < 2; trial++) {
          for (int i = 0; i < N; i++) { sk.update(i, new double[] {1.0}); }
          assertEquals(sk.getTheta(), expectedTheta(p));
          assertEquals(sk.getEstimate(), 0.0);
          assertTrue(Double.isFinite(sk.getUpperBound(2)));
          for (final byte[] image : new byte[][] {sk.toByteArray(), sk.compact().toByteArray()}) {
            assertEquals(ArrayOfDoublesSketch.heapify(seg(image)).getTheta(), sk.getTheta());
            assertEquals(ArrayOfDoublesSketch.wrap(seg(image)).getTheta(), sk.getTheta());
          }
          sk.reset();
        }
      }
    }
  }

  @Test
  public void arrayOfDoublesImagesWithInvalidTheta() {
    final int thetaOffset = 8;
    final ArrayOfDoublesUpdatableSketch sk = new ArrayOfDoublesUpdatableSketchBuilder().build();
    final ArrayOfDoublesUnion union = new ArrayOfDoublesSetOperationBuilder().buildUnion();
    for (int n = 0; n < 2; n++) { //empty, then with one entry
      for (final long thetaLong : new long[] {0, -5, Long.MIN_VALUE}) {
        for (final byte[] image : new byte[][] {sk.toByteArray(), sk.compact().toByteArray()}) {
          final MemorySegment seg = seg(image);
          assertEquals(seg.get(JAVA_LONG_UNALIGNED, thetaOffset), Long.MAX_VALUE);
          seg.set(JAVA_LONG_UNALIGNED, thetaOffset, thetaLong);
          assertThrows(SketchesArgumentException.class, () -> ArrayOfDoublesSketch.heapify(seg));
          assertThrows(SketchesArgumentException.class, () -> ArrayOfDoublesSketch.wrap(seg));
        }
        final MemorySegment unionSeg = seg(union.toByteArray());
        assertEquals(unionSeg.get(JAVA_LONG_UNALIGNED, thetaOffset), Long.MAX_VALUE);
        unionSeg.set(JAVA_LONG_UNALIGNED, thetaOffset, thetaLong);
        assertThrows(SketchesArgumentException.class, () -> ArrayOfDoublesSketch.heapifyUnion(unionSeg));
        assertThrows(SketchesArgumentException.class, () -> ArrayOfDoublesSketch.wrapUnion(unionSeg));
      }
      sk.update(1, new double[] {1.0});
      union.union(sk);
    }
  }

  @Test
  @SuppressWarnings("deprecation")
  public void updatableTupleImageKeepsTheta() {
    final DoubleSummaryFactory factory = new DoubleSummaryFactory(DoubleSummary.Mode.Sum);
    final DoubleSummaryDeserializer deserializer = new DoubleSummaryDeserializer();
    for (final float p : new float[] {1f, 0.99f, 0.5f, 0.1f, 1e-3f}) {
      for (final int n : new int[] {0, 1, 100, 10_000, 200_000}) {
        final UpdatableTupleSketch<Double, DoubleSummary> sk = new UpdatableTupleSketchBuilder<>(factory)
            .setNominalEntries(64).setSamplingProbability(p).build();
        for (int i = 0; i < n; i++) { sk.update(i, 1.0); }
        final UpdatableTupleSketch<Double, DoubleSummary> sk2 =
            TupleSketch.heapifyUpdatableSketch(seg(sk.toByteArray()), deserializer, factory);
        for (int round = 0; round < 2; round++) { //the second time after more updates of both
          assertEquals(sk2.isEmpty(), sk.isEmpty());
          assertEquals(sk2.getThetaLong(), sk.getThetaLong());
          assertEquals(sk2.getRetainedEntries(), sk.getRetainedEntries());
          assertEquals(sk2.getEstimate(), sk.getEstimate());
          assertEquals(sk2.getLowerBound(2), sk.getLowerBound(2));
          assertEquals(sk2.getUpperBound(2), sk.getUpperBound(2));
          for (int i = n; i < (n + 20_000); i++) {
            sk.update(i, 1.0);
            sk2.update(i, 1.0);
          }
        }
        sk.reset();
        sk2.reset();
        sk.update(1, 1.0);
        sk2.update(1, 1.0);
        assertEquals(sk2.getThetaLong(), ThetaUtil.startingThetaLong(p));
        assertEquals(sk2.getEstimate(), sk.getEstimate());
      }
    }
  }
}
