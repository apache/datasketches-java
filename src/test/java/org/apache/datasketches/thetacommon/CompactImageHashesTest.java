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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.expectThrows;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.function.Consumer;

import org.apache.datasketches.common.ByteArrayUtil;
import org.apache.datasketches.common.SketchesArgumentException;
import org.apache.datasketches.theta.CompactThetaSketch;
import org.apache.datasketches.theta.HashIterator;
import org.apache.datasketches.theta.ThetaSetOperation;
import org.apache.datasketches.theta.ThetaSketch;
import org.apache.datasketches.theta.ThetaUnion;
import org.apache.datasketches.theta.UpdatableThetaSketch;
import org.apache.datasketches.tuple.TupleSketch;
import org.apache.datasketches.tuple.TupleSketchIterator;
import org.apache.datasketches.tuple.UpdatableTupleSketch;
import org.apache.datasketches.tuple.UpdatableTupleSketchBuilder;
import org.apache.datasketches.tuple.adouble.DoubleSummary;
import org.apache.datasketches.tuple.adouble.DoubleSummaryDeserializer;
import org.apache.datasketches.tuple.adouble.DoubleSummaryFactory;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesSketchIterator;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUpdatableSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUpdatableSketchBuilder;
import org.testng.annotations.Test;

/**
 * Checks the hashes and theta of compact theta, tuple and array-of-doubles images when they are
 * heapified: each hash is in (0, theta), the hashes of an image marked ordered strictly increase,
 * and theta is greater than 0.
 */
public class CompactImageHashesTest {
  private static final int N = 1000;
  private static final int THETA_LONG_THETA = 16; // compact theta and tuple images
  private static final int THETA_LONG_AOD = 8;
  private static final int FLAGS_BYTE_AOD = 4;
  private static final int IS_EMPTY_AOD = 1 << 2;

  // ---- hash check itself ----

  @Test
  public void checkCompactHashesDirectly() {
    final long theta = 1000;
    HashOperations.checkCompactHashes(new long[] {1, 2, 999}, 3, theta, true);
    HashOperations.checkCompactHashes(new long[] {999, 1, 2, 2}, 4, theta, false); // repeats not checked
    HashOperations.checkCompactHashes(new long[] {}, 0, theta, true);
    HashOperations.checkCompactHashes(new long[] {5, 0}, 1, theta, true); // only count entries checked
    for (final long[] bad : new long[][] {{0}, {-1}, {1000}, {Long.MAX_VALUE}, {Long.MIN_VALUE}}) {
      expectThrows(SketchesArgumentException.class, () -> HashOperations.checkCompactHashes(bad, 1, theta, true));
      expectThrows(SketchesArgumentException.class, () -> HashOperations.checkCompactHashes(bad, 1, theta, false));
    }
    expectThrows(SketchesArgumentException.class,
        () -> HashOperations.checkCompactHashes(new long[] {2, 1}, 2, theta, true));
    expectThrows(SketchesArgumentException.class,
        () -> HashOperations.checkCompactHashes(new long[] {1, 1}, 2, theta, true));
  }

  // ---- image helpers ----

  private static long getLong(final byte[] b, final int offset) {
    return ByteArrayUtil.getLongLE(b, offset);
  }

  private static int find(final byte[] b, final long value) {
    for (int i = 0; (i + Long.BYTES) <= b.length; i++) {
      if (getLong(b, i) == value) { return i; }
    }
    throw new AssertionError("value not found in image");
  }

  private static byte[] withLong(final byte[] image, final int offset, final long value) {
    final byte[] b = image.clone();
    ByteArrayUtil.putLongLE(b, offset, value);
    return b;
  }

  // Each image is changed one way at a time; every change must be rejected.
  private static void checkHashChanges(final byte[] image, final long[] hashesInImageOrder, final long thetaLong,
      final boolean ordered, final Consumer<byte[]> read) {
    read.accept(image); // the unchanged image is valid
    final long[] sorted = hashesInImageOrder.clone();
    Arrays.sort(sorted);
    final int maxAt = find(image, sorted[sorted.length - 1]);
    final int minAt = find(image, sorted[0]);
    final byte[][] bad = {
        withLong(image, maxAt, thetaLong),
        withLong(image, maxAt, Long.MAX_VALUE),
        withLong(image, minAt, 0L),
        withLong(image, minAt, -5L),
    };
    for (final byte[] b : bad) {
      expectThrows(SketchesArgumentException.class, () -> read.accept(b));
    }
    final int firstAt = find(image, hashesInImageOrder[0]);
    final int secondAt = find(image, hashesInImageOrder[1]);
    final byte[] swapped = withLong(withLong(image, firstAt, hashesInImageOrder[1]), secondAt, hashesInImageOrder[0]);
    final byte[] repeated = withLong(image, secondAt, hashesInImageOrder[0]);
    if (ordered) {
      expectThrows(SketchesArgumentException.class, () -> read.accept(swapped));
      expectThrows(SketchesArgumentException.class, () -> read.accept(repeated));
    } else { // an unordered image is not checked for order or repeats
      read.accept(swapped);
      read.accept(repeated);
    }
  }

  private static void checkThetaChanges(final byte[] image, final int thetaOffset, final Consumer<byte[]> read) {
    for (final long t : new long[] {0L, -1L, Long.MIN_VALUE}) {
      final byte[] b = withLong(image, thetaOffset, t);
      expectThrows(SketchesArgumentException.class, () -> read.accept(b));
    }
  }

  // ---- theta ----

  private static UpdatableThetaSketch thetaSketch(final int n) {
    final UpdatableThetaSketch sk = UpdatableThetaSketch.builder().setNominalEntries(64).build();
    for (int i = 0; i < n; i++) { sk.update(i); }
    return sk;
  }

  private static long[] hashes(final CompactThetaSketch sk) {
    final long[] h = new long[sk.getRetainedEntries()];
    final HashIterator it = sk.iterator();
    int i = 0;
    while (it.next()) { h[i++] = it.get(); }
    return h;
  }

  @Test
  public void thetaCompactImages() {
    final UpdatableThetaSketch sk = thetaSketch(N);
    final Consumer<byte[]> read = b -> CompactThetaSketch.heapify(MemorySegment.ofArray(b));
    for (final boolean ordered : new boolean[] {true, false}) {
      final CompactThetaSketch csk = sk.compact(ordered, null);
      checkHashChanges(csk.toByteArray(), hashes(csk), csk.getThetaLong(), ordered, read);
    }
    // a single item: theta is 1.0
    final CompactThetaSketch single = thetaSketch(1).compact();
    final byte[] image = single.toByteArray();
    read.accept(image);
    final int at = find(image, hashes(single)[0]);
    expectThrows(SketchesArgumentException.class, () -> read.accept(withLong(image, at, 0L)));
    expectThrows(SketchesArgumentException.class, () -> read.accept(withLong(image, at, Long.MAX_VALUE)));
    expectThrows(SketchesArgumentException.class, () -> read.accept(withLong(image, at, -1L)));
  }

  @Test
  public void thetaValidImagesStillRead() {
    for (final int n : new int[] {0, 1, 2, 63, 64, 65, N, 100_000}) {
      final UpdatableThetaSketch sk = thetaSketch(n);
      for (final boolean ordered : new boolean[] {true, false}) {
        final CompactThetaSketch csk = sk.compact(ordered, null);
        assertEquals(CompactThetaSketch.heapify(MemorySegment.ofArray(csk.toByteArray())).getRetainedEntries(),
            csk.getRetainedEntries());
      }
      final byte[] compressed = sk.compact().toByteArrayCompressed();
      assertEquals(CompactThetaSketch.heapify(MemorySegment.ofArray(compressed)).getRetainedEntries(),
          sk.getRetainedEntries());
    }
  }

  private static final int FLAGS_BYTE_THETA = 5;
  private static final int FLAG_EMPTY = 1 << 2;
  private static final int FLAG_COMPACT = 1 << 3;
  private static final int FLAG_ORDERED = 1 << 4;

  // A compressed image is always read as compact, ordered and not empty, whatever its flags say,
  // and every reader, including a union given the MemorySegment, gives the same result.
  @Test
  public void thetaCompressedImagesIgnoreFlags() {
    final UpdatableThetaSketch sk = thetaSketch(N);
    final byte[] image = sk.compact().toByteArrayCompressed();
    assertEquals(image[1], 4); // serial version
    final double estimate = sk.getEstimate();
    final int flags = image[FLAGS_BYTE_THETA];
    for (final int f : new int[] {flags, flags & ~FLAG_ORDERED, flags | FLAG_EMPTY, flags & ~FLAG_COMPACT, 0}) {
      final byte[] b = image.clone();
      b[FLAGS_BYTE_THETA] = (byte) f;
      assertEquals(CompactThetaSketch.heapify(MemorySegment.ofArray(b)).getEstimate(), estimate);
      assertEquals(CompactThetaSketch.wrap(MemorySegment.ofArray(b)).getEstimate(), estimate);
      assertEquals(CompactThetaSketch.wrap(b).getEstimate(), estimate);
      assertEquals(ThetaSketch.wrap(MemorySegment.ofArray(b)).getEstimate(), estimate);
      final ThetaUnion bySegment = ThetaSetOperation.builder().setNominalEntries(64).buildUnion();
      bySegment.union(MemorySegment.ofArray(b));
      assertEquals(bySegment.getResult().getEstimate(), estimate);
      final ThetaUnion byBytes = ThetaSetOperation.builder().setNominalEntries(64).buildUnion();
      byBytes.union(CompactThetaSketch.wrap(b));
      assertEquals(byBytes.getResult().getEstimate(), estimate);
    }
  }

  // ---- tuple ----

  private static UpdatableTupleSketch<Double, DoubleSummary> tupleSketch(final int n) {
    final UpdatableTupleSketch<Double, DoubleSummary> sk =
        new UpdatableTupleSketchBuilder<>(new DoubleSummaryFactory(DoubleSummary.Mode.Sum)).setNominalEntries(64).build();
    for (int i = 0; i < n; i++) { sk.update(i, 1.0); }
    return sk;
  }

  private static long[] hashes(final TupleSketch<DoubleSummary> sk) {
    final long[] h = new long[sk.getRetainedEntries()];
    final TupleSketchIterator<DoubleSummary> it = sk.iterator();
    int i = 0;
    while (it.next()) { h[i++] = it.getHash(); }
    return h;
  }

  @Test
  public void tupleCompactImages() {
    final Consumer<byte[]> read =
        b -> TupleSketch.heapifySketch(MemorySegment.ofArray(b), new DoubleSummaryDeserializer());
    final TupleSketch<DoubleSummary> csk = tupleSketch(N).compact();
    final byte[] image = csk.toByteArray();
    checkHashChanges(image, hashes(csk), csk.getThetaLong(), true, read);
    checkThetaChanges(image, THETA_LONG_THETA, read);
    for (final int n : new int[] {0, 1, 2, 64, N}) {
      final TupleSketch<DoubleSummary> sk = tupleSketch(n).compact();
      assertEquals(TupleSketch.heapifySketch(MemorySegment.ofArray(sk.toByteArray()), new DoubleSummaryDeserializer())
          .getRetainedEntries(), sk.getRetainedEntries());
    }
  }

  // ---- array of doubles ----

  private static ArrayOfDoublesUpdatableSketch aodSketch(final int n) {
    final ArrayOfDoublesUpdatableSketch sk = new ArrayOfDoublesUpdatableSketchBuilder().setNominalEntries(64).build();
    for (int i = 0; i < n; i++) { sk.update(i, new double[] {1.0}); }
    return sk;
  }

  private static long[] hashes(final ArrayOfDoublesSketch sk) {
    final long[] h = new long[sk.getRetainedEntries()];
    final ArrayOfDoublesSketchIterator it = sk.iterator();
    int i = 0;
    while (it.next()) { h[i++] = it.getKey(); }
    return h;
  }

  @Test
  public void aodCompactImages() {
    final Consumer<byte[]> read = b -> ArrayOfDoublesSketch.heapify(MemorySegment.ofArray(b));
    final ArrayOfDoublesSketch csk = aodSketch(N).compact();
    final byte[] image = csk.toByteArray();
    final long thetaLong = getLong(image, THETA_LONG_AOD);
    checkHashChanges(image, hashes(csk), thetaLong, false, read); // this form has no ordered flag
    checkThetaChanges(image, THETA_LONG_AOD, read);
    // marked empty, with entries
    final byte[] emptyWithEntries = image.clone();
    emptyWithEntries[FLAGS_BYTE_AOD] |= (byte) IS_EMPTY_AOD;
    expectThrows(SketchesArgumentException.class, () -> read.accept(emptyWithEntries));
    for (final int n : new int[] {0, 1, 2, 64, N}) {
      final ArrayOfDoublesSketch sk = aodSketch(n).compact();
      assertEquals(ArrayOfDoublesSketch.heapify(MemorySegment.ofArray(sk.toByteArray())).getRetainedEntries(),
          sk.getRetainedEntries());
    }
  }
}
