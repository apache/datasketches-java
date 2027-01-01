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

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_SHORT_UNALIGNED;
import static org.apache.datasketches.common.Util.LS;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;

import org.apache.datasketches.common.Family;
import org.apache.datasketches.common.MemorySegmentStatus;
import org.apache.datasketches.common.SketchesArgumentException;
import org.apache.datasketches.common.SketchesReadOnlyException;
import org.apache.datasketches.common.SketchesStateException;

/**
 * The common part of {@link DensityDoublesSketch} and {@link DensityFloatsSketch}.
 *
 * <p>A density sketch builds a coreset, a small weighted sample, from a stream of points with a fixed number of
 * dimensions. It estimates the density at any given point: the average value of a kernel function between the given
 * point and all the points of the stream.</p>
 *
 * <p>This is based on the paper: Zohar Karnin, Edo Liberty,
 * <a href="https://proceedings.mlr.press/v99/karnin19a/karnin19a.pdf">
 * "Discrepancy, Coresets, and Sketches in Machine Learning"</a>.</p>
 *
 * <p>The <a href="https://github.com/edoliberty/streaming-quantiles/blob/f688c8161a25582457b0a09deb4630a81406293b/gde_example_usage.ipynb">
 * usage example by Edo Liberty</a> shows with two plots what this sketch does, compared to the exact density and to a
 * uniform random sample of the same size. It uses his Python code. The test <i>DensityUsageExampleTest</i> does the same
 * with this sketch, and can print the data for the plots.</p>
 *
 * <p>The kernel should match the scale of the data. The default Gaussian kernel, <i>exp(-d^2)</i>, is close to zero if
 * the distance <i>d</i> between two points is more than about 3. If most points are farther apart than that, the sketch
 * is not much better than a random sample of the same size, and its estimates vary more. In that case, scale the points
 * or use another kernel.</p>
 *
 * <p>The serialized form is the same as in C++. It <b>does not record</b> whether the values are floats or doubles,
 * nor which kernel was used. The user must know both in order to read it. Reading an image with the wrong type or
 * another kernel is not always detected, and gives meaningless estimates.</p>
 *
 * <p>A wrapped sketch is a read-only view of a serialized sketch in a MemorySegment, which may be off-heap. It gives
 * estimates, and can be merged into another sketch, without first copying the points to the heap.</p>
 *
 * <p>The values of the points are not checked: a point with a NaN value makes the estimates NaN.</p>
 *
 * @param <V> the type of a point: <i>double[]</i> or <i>float[]</i>
 */
public abstract class DensitySketch<V> implements MemorySegmentStatus {
  /** The smallest value of k. */
  public static final int MIN_K = 2;
  /** The largest value of k. */
  public static final int MAX_K = 65535;

  /* Serialized sketch layout, little-endian:
   * Byte  0    : preamble ints, 3 if empty, otherwise 6
   * Byte  1    : serial version
   * Byte  2    : family ID
   * Byte  3    : flags, only EMPTY is used
   * Bytes 4-5  : k, unsigned
   * Bytes 6-7  : unused
   * Bytes 8-11 : number of dimensions
   * An empty sketch ends here.
   * Bytes 12-15: number of retained points
   * Bytes 16-23: n
   * Then, for each level from 0: the number of points as an int, followed by the values of these points.
   */
  private static final int PREAMBLE_INTS_EMPTY = 3;
  private static final int PREAMBLE_INTS_FULL = 6;
  private static final int SERIAL_VERSION = 1;
  // Earlier C++ releases wrote this ID, which is now the ID of EBPPS. The preamble ints of EBPPS are 1 or 5.
  private static final int LEGACY_FAMILY_ID = 19;
  private static final int EMPTY_FLAG_MASK = 4;
  private static final int SER_VER_BYTE = 1;
  private static final int FAMILY_BYTE = 2;
  private static final int FLAGS_BYTE = 3;
  private static final int K_SHORT = 4;
  private static final int DIM_INT = 8;
  private static final int NUM_RETAINED_INT = 12;
  private static final int N_LONG = 16;
  private static final long EMPTY_BYTES = 12;
  private static final long LEVELS_START = 24;

  static final int MAX_LEVELS = 63; //so that the weight of a point, 2^height, is a positive long

  private final int k;
  private final int dim;
  private final DensityKernel<V> kernel;
  private long n;
  private int numRetained;

  //On the heap. A stored point is never changed, so that sketches can share it. This is null if wrapped.
  private ArrayList<ArrayList<V>> levels;

  //Wrapped, otherwise null
  private final MemorySegment wrappedSeg;
  private long[] levelOffsets; //of the first point of each level
  private int[] levelSizes;

  //New sketch on the heap
  DensitySketch(final int k, final int dim, final DensityKernel<V> kernel) {
    checkK(k);
    checkDim(dim);
    this.k = k;
    this.dim = dim;
    this.kernel = Objects.requireNonNull(kernel, "kernel must not be null");
    wrappedSeg = null;
    levels = emptyLevels();
  }

  //Heapify or wrap an image
  DensitySketch(final MemorySegment seg, final DensityKernel<V> kernel, final boolean wrap) {
    this.kernel = Objects.requireNonNull(kernel, "kernel must not be null");
    checkSize(seg, EMPTY_BYTES);
    final boolean empty = checkHeader(seg);
    k = seg.get(JAVA_SHORT_UNALIGNED, K_SHORT) & 0xFFFF;
    checkK(k);
    dim = seg.get(JAVA_INT_UNALIGNED, DIM_INT);
    checkDim(dim);
    if (empty) {
      levelOffsets = new long[] {EMPTY_BYTES};
      levelSizes = new int[1];
    } else {
      checkSize(seg, LEVELS_START);
      numRetained = seg.get(JAVA_INT_UNALIGNED, NUM_RETAINED_INT);
      n = seg.get(JAVA_LONG_UNALIGNED, N_LONG);
      if ((numRetained < 1) || (n < numRetained)) {
        throw new SketchesArgumentException("Possible Corruption: a non-empty sketch must retain at least 1 and at most "
            + "n points. Retained: " + numRetained + ", n: " + n);
      }
      findLevels(seg);
    }
    if (wrap) {
      wrappedSeg = seg;
    } else {
      wrappedSeg = null;
      levels = new ArrayList<>(levelSizes.length);
      for (int height = 0; height < levelSizes.length; height++) {
        levels.add(readLevel(seg, height));
      }
      levelOffsets = null;
      levelSizes = null;
    }
  }

  //The methods that depend on the type of the values

  abstract int valueBytes();

  abstract int length(V point);

  abstract V newPoint(int length);

  abstract V copy(V point);

  abstract void read(MemorySegment seg, long offset, V point);

  abstract void write(MemorySegment seg, long offset, V point);

  //Public methods

  /**
   * Updates this sketch with a copy of the given point.
   * @param point the given point. Its length must be the number of dimensions of this sketch.
   */
  public void update(final V point) {
    checkNotWrapped();
    checkPoint(point);
    if (n == Long.MAX_VALUE) {
      throw new SketchesStateException("The sketch has reached the largest possible n: " + n);
    }
    final V copy = copy(point);
    compactAsNeeded();
    levels.get(0).add(copy);
    numRetained++;
    n++;
  }

  /**
   * Merges another sketch into this one. The two sketches must have the same number of dimensions, and should have been
   * built with the same kernel, which is not checked. This sketch keeps its own k and kernel.
   * @param other the sketch to merge into this one. It is not changed, unless it is this sketch.
   */
  public void merge(final DensitySketch<V> other) {
    checkNotWrapped();
    if (other.isEmpty()) { return; }
    if (other.dim != dim) {
      throw new SketchesArgumentException("The number of dimensions must be " + dim + ": " + other.dim);
    }
    if ((other.n > (Long.MAX_VALUE - n)) || (other.numRetained > (Integer.MAX_VALUE - numRetained))) {
      throw new SketchesArgumentException("The merged sketch would be too large. n: " + n + " and " + other.n
          + ", retained points: " + numRetained + " and " + other.numRetained);
    }
    //Get all the points first, so that this sketch is unchanged if that fails.
    final List<List<V>> incoming = new ArrayList<>(other.getNumLevels());
    for (int height = 0; height < other.getNumLevels(); height++) {
      incoming.add(other.levels == null
          ? other.readLevel(other.wrappedSeg, height) : new ArrayList<>(other.levels.get(height)));
    }
    final long otherN = other.n; //other can be this sketch
    for (int height = 0; height < incoming.size(); height++) {
      if (height == levels.size()) { levels.add(new ArrayList<>()); }
      levels.get(height).addAll(incoming.get(height));
      numRetained += incoming.get(height).size();
    }
    n += otherN;
    compactAsNeeded();
  }

  /**
   * Returns an estimate of the density at the given point.
   * @param point the given point. Its length must be the number of dimensions of this sketch.
   * @return an estimate of the density at the given point
   * @throws SketchesStateException if this sketch is empty
   */
  public double getEstimate(final V point) {
    if (isEmpty()) { throw new SketchesStateException("The density is undefined for an empty sketch."); }
    checkPoint(point);
    final V buffer = (levels == null) ? newPoint(dim) : null;
    double sum = 0;
    for (int height = 0; height < getNumLevels(); height++) {
      double levelSum = 0;
      final int size = levelSize(height);
      for (int i = 0; i < size; i++) {
        levelSum += kernel.evaluate(getPoint(height, i, buffer), point);
      }
      sum += levelSum * (1L << height);
    }
    return sum / n;
  }

  /**
   * Resets this sketch to the empty state. It keeps k, the number of dimensions and the kernel.
   */
  public void reset() {
    checkNotWrapped();
    levels = emptyLevels();
    numRetained = 0;
    n = 0;
  }

  /**
   * Returns the parameter k, which controls the size and the error of this sketch.
   * @return the parameter k
   */
  public int getK() { return k; }

  /**
   * Returns the number of dimensions of the points.
   * @return the number of dimensions of the points
   */
  public int getDim() { return dim; }

  /**
   * Returns the length of the stream, the number of points this sketch has seen.
   * @return the length of the stream
   */
  public long getN() { return n; }

  /**
   * Returns the number of points this sketch retains.
   * @return the number of retained points
   */
  public int getNumRetained() { return numRetained; }

  /**
   * Returns true if this sketch has seen no points.
   * @return true if this sketch is empty
   */
  public boolean isEmpty() { return n == 0; }

  /**
   * Returns true if this sketch has discarded points, so that its results are estimates.
   * @return true if this sketch is in estimation mode
   */
  public boolean isEstimationMode() { return n > numRetained; }

  /**
   * Returns true if this sketch cannot be changed, because it wraps a serialized sketch.
   * @return true if this sketch is read-only
   */
  public boolean isReadOnly() { return levels == null; }

  /**
   * Returns an iterator over the retained points and their weights.
   * @return an iterator over the retained points
   */
  public DensitySketchIterator<V> iterator() { return new DensitySketchIterator<>(this); }

  /**
   * Returns the size of the serialized sketch.
   * @return the size of the serialized sketch in bytes
   */
  public long getSerializedSizeBytes() {
    return isEmpty() ? EMPTY_BYTES
        : LEVELS_START + ((long) getNumLevels() * Integer.BYTES) + (numRetained * pointBytes());
  }

  /**
   * Returns this sketch in serialized form, which is the same as in C++.
   * It does not record the type of the values or the kernel.
   * @return this sketch as a byte array
   */
  public byte[] toByteArray() {
    final long bytes = getSerializedSizeBytes();
    if (bytes > (Integer.MAX_VALUE - 8)) {
      throw new SketchesStateException("The sketch is too large for a byte array: " + bytes + " bytes");
    }
    final byte[] array = new byte[(int) bytes];
    final MemorySegment seg = MemorySegment.ofArray(array);
    seg.set(JAVA_BYTE, 0, (byte) (isEmpty() ? PREAMBLE_INTS_EMPTY : PREAMBLE_INTS_FULL));
    seg.set(JAVA_BYTE, SER_VER_BYTE, (byte) SERIAL_VERSION);
    seg.set(JAVA_BYTE, FAMILY_BYTE, (byte) Family.DENSITY.getID());
    seg.set(JAVA_BYTE, FLAGS_BYTE, (byte) (isEmpty() ? EMPTY_FLAG_MASK : 0));
    seg.set(JAVA_SHORT_UNALIGNED, K_SHORT, (short) k);
    seg.set(JAVA_INT_UNALIGNED, DIM_INT, dim);
    if (isEmpty()) { return array; }
    seg.set(JAVA_INT_UNALIGNED, NUM_RETAINED_INT, numRetained);
    seg.set(JAVA_LONG_UNALIGNED, N_LONG, n);
    final V buffer = (levels == null) ? newPoint(dim) : null;
    long offset = LEVELS_START;
    for (int height = 0; height < getNumLevels(); height++) {
      final int size = levelSize(height);
      seg.set(JAVA_INT_UNALIGNED, offset, size);
      offset += Integer.BYTES;
      for (int i = 0; i < size; i++) {
        write(seg, offset, getPoint(height, i, buffer));
        offset += pointBytes();
      }
    }
    return array;
  }

  @Override
  public boolean hasMemorySegment() { return wrappedSeg != null; }

  @Override
  public boolean isOffHeap() { return hasMemorySegment() && wrappedSeg.isNative(); }

  @Override
  public boolean isSameResource(final MemorySegment that) {
    return hasMemorySegment() && MemorySegmentStatus.isSameResource(wrappedSeg, that);
  }

  @Override
  public String toString() { return toString(false, false); }

  /**
   * Returns a summary of this sketch.
   * @param withLevels if true, include the size of each level
   * @param withPoints if true, include the retained points
   * @return a summary of this sketch
   */
  public String toString(final boolean withLevels, final boolean withPoints) {
    final StringBuilder sb = new StringBuilder();
    sb.append("### ").append(getClass().getSimpleName()).append(" SUMMARY:").append(LS);
    sb.append("   K               : ").append(k).append(LS);
    sb.append("   Dimensions      : ").append(dim).append(LS);
    sb.append("   Empty           : ").append(isEmpty()).append(LS);
    sb.append("   N               : ").append(n).append(LS);
    sb.append("   Retained points : ").append(numRetained).append(LS);
    sb.append("   Estimation mode : ").append(isEstimationMode()).append(LS);
    sb.append("   Levels          : ").append(getNumLevels()).append(LS);
    sb.append("   Read-only       : ").append(isReadOnly()).append(LS);
    if (withLevels) {
      sb.append("   Height: size").append(LS);
      for (int height = 0; height < getNumLevels(); height++) {
        sb.append("   ").append(height).append(": ").append(levelSize(height)).append(LS);
      }
    }
    if (withPoints) {
      sb.append("   Weight: point").append(LS);
      final DensitySketchIterator<V> it = iterator();
      while (it.next()) {
        sb.append("   ").append(it.getWeight()).append(": ").append(pointToString(it.getPoint())).append(LS);
      }
    }
    sb.append("### END SKETCH SUMMARY").append(LS);
    return sb.toString();
  }

  abstract String pointToString(V point);

  //Access to the levels, on the heap or wrapped

  int getNumLevels() { return (levels == null) ? levelSizes.length : levels.size(); }

  int levelSize(final int height) { return (levels == null) ? levelSizes[height] : levels.get(height).size(); }

  V copyOfPoint(final int height, final int index) {
    return (levels == null) ? getPoint(height, index, newPoint(dim)) : copy(getPoint(height, index, null));
  }

  //Returns the stored point, which must not be changed, or the given buffer if wrapped.
  private V getPoint(final int height, final int index, final V buffer) {
    if (levels != null) { return levels.get(height).get(index); }
    read(wrappedSeg, levelOffsets[height] + (index * pointBytes()), buffer);
    return buffer;
  }

  private long pointBytes() { return (long) dim * valueBytes(); }

  private ArrayList<V> readLevel(final MemorySegment seg, final int height) {
    final int size = levelSizes[height];
    final ArrayList<V> level = new ArrayList<>(size);
    for (int i = 0; i < size; i++) {
      final V point = newPoint(dim);
      read(seg, levelOffsets[height] + (i * pointBytes()), point);
      level.add(point);
    }
    return level;
  }

  private ArrayList<ArrayList<V>> emptyLevels() {
    final ArrayList<ArrayList<V>> list = new ArrayList<>();
    list.add(new ArrayList<>());
    return list;
  }

  //Compaction

  private void compactAsNeeded() {
    while ((numRetained >= ((long) k * levels.size())) && compact()) { }
  }

  //Compacts the lowest level that has at least k points. Returns false if there is none that can be compacted.
  private boolean compact() {
    for (int height = 0; height < Math.min(levels.size(), MAX_LEVELS - 1); height++) {
      if (levels.get(height).size() >= k) {
        compactLevel(height);
        return true;
      }
    }
    return false;
  }

  //Gives each point a sign that keeps the signed sum of the kernel small, and promotes the points with one of the signs.
  //If the sum is zero, for example because the points are far apart, either sign is as good. It must be random then,
  //because a fixed choice would make the estimates too high or too low.
  private void compactLevel(final int height) {
    final ArrayList<V> level = levels.get(height);
    final ThreadLocalRandom random = ThreadLocalRandom.current();
    Collections.shuffle(level, random);
    final int size = level.size();
    final boolean[] promote = new boolean[size];
    int numPromoted = 0;
    for (int i = 0; i < size; i++) {
      final V point = level.get(i);
      if (i == 0) {
        promote[i] = random.nextBoolean();
      } else {
        double delta = 0;
        for (int j = 0; j < i; j++) {
          final double value = kernel.evaluate(point, level.get(j));
          delta += promote[j] ? value : -value;
        }
        promote[i] = (delta == 0) ? random.nextBoolean() : (delta < 0);
      }
      if (promote[i]) { numPromoted++; }
    }
    //Always keep and discard at least one point. The points are in random order, so any of them can be changed.
    if ((numPromoted == 0) || (numPromoted == size)) { promote[0] = !promote[0]; }
    final ArrayList<V> promoted = new ArrayList<>();
    for (int i = 0; i < size; i++) {
      if (promote[i]) { promoted.add(level.get(i)); }
    }
    //Nothing but the order of the points has changed so far, so the sketch is still valid if the kernel throws.
    if ((height + 1) == levels.size()) { levels.add(new ArrayList<>()); }
    levels.get(height + 1).addAll(promoted);
    levels.set(height, new ArrayList<>());
    numRetained -= size - promoted.size();
  }

  //Checks

  private void checkNotWrapped() {
    if (isReadOnly()) {
      throw new SketchesReadOnlyException("This sketch wraps a serialized sketch and is read-only. Use heapify instead.");
    }
  }

  private void checkPoint(final V point) {
    if (length(point) != dim) {
      throw new SketchesArgumentException("The number of dimensions must be " + dim + ": " + length(point));
    }
  }

  private static void checkK(final int k) {
    if ((k < MIN_K) || (k > MAX_K)) {
      throw new SketchesArgumentException("k must be in [" + MIN_K + ", " + MAX_K + "]: " + k);
    }
  }

  private static void checkDim(final int dim) {
    if (dim < 1) { throw new SketchesArgumentException("The number of dimensions must be at least 1: " + dim); }
  }

  private static void checkSize(final MemorySegment seg, final long bytes) {
    if (seg.byteSize() < bytes) {
      throw new SketchesArgumentException("Possible Corruption: the image must have at least " + bytes + " bytes: "
          + seg.byteSize());
    }
  }

  //Returns true if empty
  private static boolean checkHeader(final MemorySegment seg) {
    final int preInts = seg.get(JAVA_BYTE, 0) & 0xFF;
    final int serVer = seg.get(JAVA_BYTE, SER_VER_BYTE) & 0xFF;
    final int familyId = seg.get(JAVA_BYTE, FAMILY_BYTE) & 0xFF;
    final int flags = seg.get(JAVA_BYTE, FLAGS_BYTE) & 0xFF;
    if (serVer != SERIAL_VERSION) {
      throw new SketchesArgumentException("Possible Corruption: serial version must be " + SERIAL_VERSION + ": " + serVer);
    }
    if ((familyId != Family.DENSITY.getID()) && (familyId != LEGACY_FAMILY_ID)) {
      throw new SketchesArgumentException("Possible Corruption: family ID must be " + Family.DENSITY.getID() + " or "
          + LEGACY_FAMILY_ID + ": " + familyId);
    }
    final boolean empty = flags == EMPTY_FLAG_MASK;
    if ((!empty && (flags != 0)) || (preInts != (empty ? PREAMBLE_INTS_EMPTY : PREAMBLE_INTS_FULL))) {
      throw new SketchesArgumentException("Possible Corruption: preamble ints " + preInts + " with flags " + flags);
    }
    return empty;
  }

  //Finds the levels of a non-empty image, and checks that all the points are in it.
  private void findLevels(final MemorySegment seg) {
    final long[] offsets = new long[MAX_LEVELS];
    final int[] sizes = new int[MAX_LEVELS];
    int numLevels = 0;
    int remaining = numRetained;
    long offset = LEVELS_START;
    while (remaining > 0) {
      if (numLevels == MAX_LEVELS) {
        throw new SketchesArgumentException("Possible Corruption: more than " + MAX_LEVELS + " levels");
      }
      checkSize(seg, offset + Integer.BYTES);
      final int size = seg.get(JAVA_INT_UNALIGNED, offset);
      offset += Integer.BYTES;
      if ((size < 0) || (size > remaining)) {
        throw new SketchesArgumentException("Possible Corruption: level " + numLevels + " has " + size + " points, but only "
            + remaining + " are left");
      }
      if (size > ((seg.byteSize() - offset) / pointBytes())) {
        throw new SketchesArgumentException("Possible Corruption: level " + numLevels + " has " + size + " points of "
            + pointBytes() + " bytes, but only " + (seg.byteSize() - offset) + " bytes are left");
      }
      offsets[numLevels] = offset;
      sizes[numLevels++] = size;
      offset += size * pointBytes();
      remaining -= size;
    }
    levelOffsets = Arrays.copyOf(offsets, numLevels);
    levelSizes = Arrays.copyOf(sizes, numLevels);
  }
}
