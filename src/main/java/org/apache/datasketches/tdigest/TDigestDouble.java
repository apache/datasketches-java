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

package org.apache.datasketches.tdigest;

import static org.apache.datasketches.common.SpecialValueLayouts.JAVA_DOUBLE_UNALIGNED_BIG_ENDIAN;
import static org.apache.datasketches.common.SpecialValueLayouts.JAVA_FLOAT_UNALIGNED_BIG_ENDIAN;
import static org.apache.datasketches.common.SpecialValueLayouts.JAVA_INT_UNALIGNED_BIG_ENDIAN;
import static org.apache.datasketches.common.SpecialValueLayouts.JAVA_SHORT_UNALIGNED_BIG_ENDIAN;
import static org.apache.datasketches.common.Util.LS;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;

import org.apache.datasketches.common.Family;
import org.apache.datasketches.common.positional.PositionalSegment;
import org.apache.datasketches.common.SketchesArgumentException;
import org.apache.datasketches.common.SketchesStateException;
import org.apache.datasketches.quantilescommon.QuantilesAPI;
import org.apache.datasketches.quantilescommon.QuantilesUtil;

/**
 * t-Digest for estimating quantiles and ranks.
 * This implementation is based on the following paper:
 * Ted Dunning, Otmar Ertl. Extremely Accurate Quantiles Using t-Digests
 * and the following implementation:
 * https://github.com/tdunning/t-digest
 * This implementation is similar to MergingDigest in the above implementation
 *
 * <p>When centroids are merged, they are ordered by mean ascending and then, for equal means,
 * by weight ascending. This makes each merge independent of how the centroids are arranged
 * before sorting, so that the same sequence of updates and merges always produces the same
 * sketch. It does not make the sketch independent of the order of the input values.</p>
 *
 * <p><b>Memory allocation.</b> A new t-Digest does not allocate storage for centroids or buffered values
 * up front. The storage is allocated on first use and grows as values arrive, up to its full size.
 * A t-Digest that stays small never allocates the full storage. An {@link OutOfMemoryError} while
 * growing the storage therefore happens in {@link #update(double)} or {@link #merge(TDigestDouble)},
 * not in the constructor; if it happens, the t-Digest is unchanged. Call {@link #ensureCapacity()} right
 * after construction to allocate the full storage up front instead. Results and the serialized form
 * are the same either way.</p>
 */
public final class TDigestDouble {

  /** the default value of K if one is not specified */
  public static final short DEFAULT_K = 200;

  private boolean reverseMerge_;
  private final short k_;
  private double minValue_;
  private double maxValue_;
  private final int centroidsCapacity_;
  private int numCentroids_;
  // the storage arrays grow as they fill, up to their full size; see ensureCapacity()
  private double[] centroidMeans_;
  private long[] centroidWeights_;
  private long centroidsWeight_;
  private int numBuffered_;
  private double[] bufferValues_;

  private static final int BUFFER_MULTIPLIER = 4;
  private static final int MIN_BUFFER_GROWTH = 8;
  private static final double[] NO_VALUES = new double[0];
  private static final long[] NO_WEIGHTS = new long[0];

  private static final byte PREAMBLE_LONGS_EMPTY_OR_SINGLE = 1;
  private static final byte PREAMBLE_LONGS_MULTIPLE = 2;
  private static final byte SERIAL_VERSION = 1;

  private static final int COMPAT_DOUBLE = 1;
  private static final int COMPAT_FLOAT = 2;

  private enum Flags { IS_EMPTY, IS_SINGLE_VALUE, REVERSE_MERGE }

  /**
   * Constructor with the default K.
   * Storage is allocated on first use; see {@link #ensureCapacity()}.
   */
  public TDigestDouble() {
    this(DEFAULT_K);
  }

  /**
   * Constructor.
   * Storage is allocated on first use; see {@link #ensureCapacity()}.
   * @param k affects the size of TDigest and its estimation error
   */
  public TDigestDouble(final short k) {
    this(false, k, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, null, null, 0, null);
  }

  /**
   * Returns parameter k (compression) that was used to configure this TDigest
   * @return parameter k (compression) that was used to configure this TDigest
   */
  public short getK() {
    return k_;
  }

  /**
   * Update this TDigest with the given value.
   * NaN and infinity are ignored.
   * @param value to update the TDigest with
   * @throws ArithmeticException if the total weight would exceed Long.MAX_VALUE
   */
  public void update(final double value) {
    if (!Double.isFinite(value)) { return; }
    Math.addExact(getTotalWeight(), 1);
    if (numBuffered_ >= getFullBufferSize()) { compress(); }
    else if (numBuffered_ == bufferValues_.length) { growBuffer(); } //allocates before anything changes
    bufferValues_[numBuffered_] = value;
    numBuffered_++;
    minValue_ = Math.min(minValue_, value);
    maxValue_ = Math.max(maxValue_, value);
  }

  /**
   * Merge the given TDigest into this one
   * @param other TDigest to merge
   * @throws ArithmeticException if the combined total weight would exceed Long.MAX_VALUE
   */
  public void merge(final TDigestDouble other) {
    if (other.isEmpty()) { return; }
    Math.addExact(getTotalWeight(), other.getTotalWeight());
    // allocate everything before changing anything, so that an OutOfMemoryError leaves this t-Digest unchanged
    final int num = numCentroids_ + numBuffered_ + other.numCentroids_ + other.numBuffered_;
    ensureCentroidCapacity(num);
    final double[] values = new double[num];
    final long[] weights = new long[num];
    // Extreme centroid means are not the true min/max when those centroids have weight > 1.
    minValue_ = Math.min(minValue_, other.minValue_);
    maxValue_ = Math.max(maxValue_, other.maxValue_);
    System.arraycopy(bufferValues_, 0, values, 0, numBuffered_);
    Arrays.fill(weights, 0, numBuffered_, 1);
    System.arraycopy(other.bufferValues_, 0, values, numBuffered_, other.numBuffered_);
    Arrays.fill(weights, numBuffered_, numBuffered_ + other.numBuffered_, 1);
    System.arraycopy(other.centroidMeans_, 0, values, numBuffered_ + other.numBuffered_, other.numCentroids_);
    System.arraycopy(other.centroidWeights_, 0, weights, numBuffered_ + other.numBuffered_, other.numCentroids_);
    merge(values, weights, numBuffered_ + other.getTotalWeight(), numBuffered_ + other.numBuffered_ + other.numCentroids_);
  }

  /**
   * Process buffered values and merge centroids if needed
   */
  private void compress() {
    if (numBuffered_ == 0) { return; }
    final int num = numBuffered_ + numCentroids_;
    ensureCentroidCapacity(num);
    final double[] values =  new double[num];
    final long[] weights = new long[num];
    System.arraycopy(bufferValues_, 0, values, 0, numBuffered_);
    Arrays.fill(weights, 0, numBuffered_, 1);
    merge(values, weights, numBuffered_, numBuffered_);
  }

  /**
   * Returns true if TDigest has not seen any data
   * @return true if TDigest has not seen any data
   */
  public boolean isEmpty() {
    return (numCentroids_ == 0) && (numBuffered_ == 0);
  }

  /**
   * Returns minimum value seen by TDigest
   * @return minimum value seen by TDigest
   */
  public double getMinValue() {
    if (isEmpty()) { throw new SketchesStateException(QuantilesAPI.EMPTY_MSG); }
    return minValue_;
  }

  /**
   * Returns maximum value seen by TDigest
   * @return maximum value seen by TDigest
   */
  public double getMaxValue() {
    if (isEmpty()) { throw new SketchesStateException(QuantilesAPI.EMPTY_MSG); }
    return maxValue_;
  }

  /**
   * Returns total weight
   * @return total weight
   */
  public long getTotalWeight() {
    return centroidsWeight_ + numBuffered_;
  }

  /**
   * Compute approximate normalized rank of the given value.
   * @param value to be ranked
   * @return normalized rank (from 0 to 1 inclusive)
   */
  public double getRank(final double value) {
    if (isEmpty()) { throw new SketchesStateException(QuantilesAPI.EMPTY_MSG); }
    if (Double.isNaN(value)) { throw new SketchesArgumentException("Operation is undefined for Nan"); }
    if (value < minValue_) { return 0; }
    if (value > maxValue_) { return 1; }
    if ((numCentroids_ + numBuffered_) == 1) { return 0.5; }

    compress(); // side effect

    // left tail
    final double firstMean = centroidMeans_[0];
    if (value < firstMean) {
      if ((firstMean - minValue_) > 0) {
        if (value == minValue_) { return 0.5 / centroidsWeight_; }
        return (1.0 + (fraction(value, minValue_, firstMean)
            * ((centroidWeights_[0] / 2.0) - 1.0))) / centroidsWeight_;
      }
      return 0; // should never happen
    }

    // right tail
    final double lastMean = centroidMeans_[numCentroids_ - 1];
    if (value > lastMean) {
      if ((maxValue_ - lastMean) > 0) {
        if (value == maxValue_) { return 1.0 - (0.5 / centroidsWeight_); }
        return 1.0 - ((1.0 + (fraction(-value, -maxValue_, -lastMean)
            * ((centroidWeights_[numCentroids_ - 1] / 2.0) - 1.0))) / centroidsWeight_);
      }
      return 1; // should never happen
    }

    int lower = BinarySearch.lowerBound(centroidMeans_, 0, numCentroids_, value);
    if (lower == numCentroids_) { throw new SketchesStateException("lower == end in getRank()"); }
    int upper = BinarySearch.upperBound(centroidMeans_, lower, numCentroids_, value);
    if (upper == 0) { throw new SketchesStateException("upper == begin in getRank()"); }
    if (value < centroidMeans_[lower]) { lower--; }
    if ((upper == numCentroids_) || (centroidMeans_[upper - 1] >= value)) { upper--; }

    double weightBelow = 0;
    int i = 0;
    while (i != lower) { weightBelow += centroidWeights_[i++]; }
    weightBelow += centroidWeights_[lower] / 2.0;

    double weightDelta = 0;
    while (i != upper) { weightDelta += centroidWeights_[i++]; }
    weightDelta -= centroidWeights_[lower] / 2.0;
    weightDelta += centroidWeights_[upper] / 2.0;
    final double lo = centroidMeans_[lower];
    final double hi = centroidMeans_[upper];
    if ((hi - lo) > 0) {
      //multiply first, as before, unless that is not finite for values near the largest double
      final double product = weightDelta * (value - lo);
      final double range = hi - lo;
      final double interpolated = (Double.isFinite(product) && Double.isFinite(range))
          ? product / range
          : weightDelta * fraction(value, lo, hi);
      return (weightBelow + interpolated) / centroidsWeight_;
    }
    // All the centroids from lower to upper have this mean. The rank is the middle of their total weight.
    weightBelow -= centroidWeights_[lower] / 2.0;
    final double equalWeight = weightDelta + (centroidWeights_[lower] / 2.0) + (centroidWeights_[upper] / 2.0);
    return (weightBelow + (equalWeight / 2.0)) / centroidsWeight_;
  }

  /**
   * Compute approximate quantile value corresponding to the given normalized rank
   * @param rank normalized rank (from 0 to 1 inclusive)
   * @return quantile value corresponding to the given rank
   */
  public double getQuantile(final double rank) {
    if (isEmpty()) { throw new SketchesStateException(QuantilesAPI.EMPTY_MSG); }
    if (Double.isNaN(rank)) { throw new SketchesArgumentException("Operation is undefined for Nan"); }
    if ((rank < 0) || (rank > 1)) { throw new SketchesArgumentException("Normalized rank must be within [0, 1]"); }

    compress(); // side effect

    if (numCentroids_ == 1) { return centroidMeans_[0]; }

    // at least 2 centroids
    final double weight = rank * centroidsWeight_;
    if (weight < 1) { return minValue_; }
    if (weight > (centroidsWeight_ - 1.0)) { return maxValue_; }
    final double firstWeight = centroidWeights_[0];
    if ((firstWeight > 1) && (weight < (firstWeight / 2.0))) {
      return interpolate(minValue_, centroidMeans_[0], (weight - 1.0) / ((firstWeight / 2.0) - 1.0));
    }
    final double lastWeight = centroidWeights_[numCentroids_ - 1];
    if ((lastWeight > 1) && ((centroidsWeight_ - weight) <= (lastWeight / 2.0))) {
      if (lastWeight == 2) { return maxValue_; }
      return interpolate(maxValue_, centroidMeans_[numCentroids_ - 1],
          (centroidsWeight_ - weight - 1.0) / ((lastWeight / 2.0) - 1.0));
    }

    // interpolate between extremes
    double weightSoFar = firstWeight / 2.0;
    for (int i = 0; i < (numCentroids_ - 1); i++) {
      final double dw = (centroidWeights_[i] + centroidWeights_[i + 1]) / 2.0;
      if ((weightSoFar + dw) > weight) {
        // the target weight is between centroids i and i+1
        double leftWeight = 0;
        if (centroidWeights_[i] == 1) {
          if ((weight - weightSoFar) < 0.5) { return centroidMeans_[i]; }
          leftWeight = 0.5;
        }
        double rightWeight = 0;
        if (centroidWeights_[i + 1] == 1) {
          if (((weightSoFar + dw) - weight) <= 0.5) { return centroidMeans_[i + 1]; }
          rightWeight = 0.5;
        }
        final double w1 = weight - weightSoFar - leftWeight;
        final double w2 = (weightSoFar + dw) - weight - rightWeight;
        return weightedAverage(centroidMeans_[i], w2, centroidMeans_[i + 1], w1);
      }
      weightSoFar += dw;
    }
    final double w1 = weight - centroidsWeight_ - (centroidWeights_[numCentroids_ - 1] / 2.0);
    final double w2 = (centroidWeights_[numCentroids_ - 1] / 2.0) - w1;
    return weightedAverage(centroidMeans_[numCentroids_ - 1], w1, maxValue_, w2);
  }

  /**
   * Returns an approximation to the Probability Mass Function (PMF) of the input stream
   * given a set of split points.
   *
   * @param splitPoints an array of <i>m</i> unique, monotonically increasing values
   * that divide the input domain into <i>m+1</i> consecutive disjoint intervals (bins).
   *
   * @return an array of m+1 doubles each of which is an approximation
   * to the fraction of the input stream values (the mass) that fall into one of those intervals.
   * @throws SketchesStateException if sketch is empty.
   */
  public double[] getPMF(final double[] splitPoints) {
    final double[] buckets = getCDF(splitPoints);
    for (int i = buckets.length; i-- > 1; ) {
      buckets[i] -= buckets[i - 1];
    }
    return buckets;
  }

  /**
   * Returns an approximation to the Cumulative Distribution Function (CDF), which is the
   * cumulative analog of the PMF, of the input stream given a set of split points.
   *
   * @param splitPoints an array of <i>m</i> unique, monotonically increasing values
   * that divide the input domain into <i>m+1</i> consecutive disjoint intervals.
   *
   * @return an array of m+1 doubles, which are a consecutive approximation to the CDF
   * of the input stream given the splitPoints. The value at array position j of the returned
   * CDF array is the sum of the returned values in positions 0 through j of the returned PMF
   * array. This can be viewed as array of ranks of the given split points plus one more value
   * that is always 1.
   * @throws SketchesStateException if sketch is empty.
   */
  public double[] getCDF(final double[] splitPoints) {
    if (isEmpty()) { throw new SketchesStateException(QuantilesAPI.EMPTY_MSG); }
    QuantilesUtil.checkDoublesSplitPointsOrder(splitPoints);
    final int len = splitPoints.length + 1;
    final double[] ranks = new double[len];
    for (int i = 0; i < (len - 1); i++) {
      ranks[i] = getRank(splitPoints[i]);
    }
    ranks[len - 1] = 1.0;
    return ranks;
  }

  /**
   * Computes size needed to serialize the current state.
   * @return size in bytes needed to serialize this tdigest
   */
  public long getSerializedSizeBytes() {
    compress(); // side effect
    final long preambleBytes = (long) getPreambleLongs() * Long.BYTES;
    if (isEmpty()) { return preambleBytes; }
    if (isSingleValue()) { return preambleBytes + Double.BYTES; }
    //min and max, then the mean and weight of each centroid
    return preambleBytes + (2L * Double.BYTES) + ((long) numCentroids_ * (Double.BYTES + Long.BYTES));
  }

  /**
   * Returns an iterator over the centroids, in ascending order of their means.
   * Buffered values are included. It iterates over a copy, so it does not change this TDigest, and later changes
   * to this TDigest do not affect it.
   * @return an iterator over the centroids
   */
  public TDigestDoubleIterator iterator() {
    final TDigestDouble copy = new TDigestDouble(reverseMerge_, k_, minValue_, maxValue_,
        Arrays.copyOf(centroidMeans_, numCentroids_), Arrays.copyOf(centroidWeights_, numCentroids_), centroidsWeight_,
        Arrays.copyOf(bufferValues_, numBuffered_));
    copy.compress();
    return new TDigestDoubleIterator(Arrays.copyOf(copy.centroidMeans_, copy.numCentroids_),
        Arrays.copyOf(copy.centroidWeights_, copy.numCentroids_));
  }

  /**
   * Serialize this TDigest to a byte array form.
   * @return byte array
   */
  public byte[] toByteArray() {
    compress(); // side effect
    final byte[] bytes = new byte[(int) getSerializedSizeBytes()];
    final PositionalSegment posSeg = PositionalSegment.wrap(MemorySegment.ofArray(bytes));
    posSeg.setByte((byte) getPreambleLongs());
    posSeg.setByte(SERIAL_VERSION);
    posSeg.setByte((byte) Family.TDIGEST.getID());
    posSeg.setShort(k_);
    posSeg.setByte((byte) (
        (isEmpty() ? 1 << Flags.IS_EMPTY.ordinal() : 0)
      | (isSingleValue() ? 1 << Flags.IS_SINGLE_VALUE.ordinal() : 0)
      | (reverseMerge_ ? 1 << Flags.REVERSE_MERGE.ordinal() : 0)
    ));
    posSeg.setShort((short) 0); // unused
    if (isEmpty()) { return bytes; }
    if (isSingleValue()) {
      posSeg.setDouble(minValue_);
      return bytes;
    }
    posSeg.setInt(numCentroids_);
    posSeg.setInt(0); // unused
    posSeg.setDouble(minValue_);
    posSeg.setDouble(maxValue_);
    for (int i = 0; i < numCentroids_; i++) {
      posSeg.setDouble(centroidMeans_[i]);
      posSeg.setLong(centroidWeights_[i]);
    }
    return bytes;
  }

  /**
   * Deserialize TDigest from a given MemorySegment.
   * Supports reading format of the reference implementation (auto-detected).
   * @param seg instance of MemorySegment
   * @return an instance of TDigest
   */
  public static TDigestDouble heapify(final MemorySegment seg) {
    return heapify(seg, false);
  }

  /**
   * Deserialize TDigest from a given MemorySegment. Supports reading compact format
   * with (float, int) centroids as opposed to (double, long) to represent (mean, weight).
   * The int weights are read as unsigned.
   * Supports reading format of the reference implementation (auto-detected).
   * @param seg instance of MemorySegment
   * @param isFloat if true the input represents (float, int) format
   * @return an instance of TDigest
   */
  public static TDigestDouble heapify(final MemorySegment seg, final boolean isFloat) {
    checkSerializedSize(seg, 8);
    final PositionalSegment posSeg = PositionalSegment.wrap(seg);
    final byte preambleLongs = posSeg.getByte();
    final byte serialVersion = posSeg.getByte();
    final byte sketchType = posSeg.getByte();

    if (sketchType != (byte) Family.TDIGEST.getID()) {
      if ((preambleLongs == 0) && (serialVersion == 0) && (sketchType == 0)) { return heapifyCompat(seg); }
      throw new SketchesArgumentException("Sketch type mismatch: expected " + Family.TDIGEST.getID() + ", actual " + sketchType);
    }
    if (serialVersion != SERIAL_VERSION) {
      throw new SketchesArgumentException("Serial version mismatch: expected " + SERIAL_VERSION + ", actual " + serialVersion);
    }
    final short k = posSeg.getShort();
    final byte flagsByte = posSeg.getByte();
    final boolean isEmpty = (flagsByte & (1 << Flags.IS_EMPTY.ordinal())) > 0;
    final boolean isSingleValue = (flagsByte & (1 << Flags.IS_SINGLE_VALUE.ordinal())) > 0;
    final int knownFlags = (1 << Flags.values().length) - 1;
    if (((flagsByte & ~knownFlags) != 0) || (isEmpty && isSingleValue)) {
      throw new SketchesArgumentException("Invalid TDigest flags: " + flagsByte);
    }
    final byte expectedPreambleLongs = isEmpty || isSingleValue ? PREAMBLE_LONGS_EMPTY_OR_SINGLE : PREAMBLE_LONGS_MULTIPLE;
    if (preambleLongs != expectedPreambleLongs) {
      throw new SketchesArgumentException("Preamble longs mismatch: expected " + expectedPreambleLongs + ", actual " + preambleLongs);
    }
    posSeg.getShort(); // unused
    if (isEmpty) { return new TDigestDouble(k); }
    final boolean reverseMerge = (flagsByte & (1 << Flags.REVERSE_MERGE.ordinal())) > 0;
    if (isSingleValue) {
      checkSerializedSize(seg, 8 + (isFloat ? Float.BYTES : Double.BYTES));
      final double value;
      if (isFloat) {
        value = posSeg.getFloat();
      } else {
        value = posSeg.getDouble();
      }
      checkDeserializedValue(value, "value");
      return new TDigestDouble(reverseMerge, k, value, value, new double[] {value}, new long[] {1}, 1, null);
    }
    final int valueBytes = isFloat ? Float.BYTES : Double.BYTES;
    checkSerializedSize(seg, 16 + (2L * valueBytes));
    final int numCentroids = posSeg.getInt();
    final int numBuffered = posSeg.getInt();
    checkDeserializedCounts(k, numCentroids, numBuffered);
    checkSerializedSize(seg, 16 + (2L * valueBytes) + (2L * valueBytes * numCentroids) + ((long) valueBytes * numBuffered));
    final double min;
    final double max;
    if (isFloat) {
      min = posSeg.getFloat();
      max = posSeg.getFloat();
    } else {
      min = posSeg.getDouble();
      max = posSeg.getDouble();
    }
    checkDeserializedExtrema(min, max);
    final double[] means = new double[numCentroids];
    final long[] weights = new long[numCentroids];
    long totalWeight = 0;
    for (int i = 0; i < numCentroids; i++) {
      means[i] = isFloat ? posSeg.getFloat() : posSeg.getDouble();
      weights[i] = isFloat ? Integer.toUnsignedLong(posSeg.getInt()) : posSeg.getLong();
      checkDeserializedRange(means[i], i == 0 ? min : means[i - 1], max, "centroid mean");
      checkDeserializedWeight(weights[i]);
      totalWeight = addDeserializedWeight(totalWeight, weights[i]);
    }
    addDeserializedWeight(totalWeight, numBuffered);
    final double[] buffered = new double[numBuffered];
    for (int i = 0; i < numBuffered; i++) {
      buffered[i] = isFloat ? posSeg.getFloat() : posSeg.getDouble();
      checkDeserializedRange(buffered[i], min, max, "buffered value");
    }
    return new TDigestDouble(reverseMerge, k, min, max, means, weights, totalWeight, buffered);
  }

  // compatibility with the format of the reference implementation
  // default byte order of ByteBuffer is used there, which is big endian
  private static TDigestDouble heapifyCompat(final MemorySegment seg) {
    int offset = 0;
    final int type = seg.get(JAVA_INT_UNALIGNED_BIG_ENDIAN, offset); offset += Integer.BYTES;
    if ((type != COMPAT_DOUBLE) && (type != COMPAT_FLOAT)) {
      throw new SketchesArgumentException("unexpected compatibility type " + type);
    }
    if (type == COMPAT_DOUBLE) { // compatibility with asBytes()
      checkSerializedSize(seg, 32);
      final double min = seg.get(JAVA_DOUBLE_UNALIGNED_BIG_ENDIAN, offset); offset += Double.BYTES;
      final double max = seg.get(JAVA_DOUBLE_UNALIGNED_BIG_ENDIAN, offset); offset += Double.BYTES;
      final short k = readCompatibilityK(seg.get(JAVA_DOUBLE_UNALIGNED_BIG_ENDIAN, offset)); offset += Double.BYTES;
      final int numCentroids = seg.get(JAVA_INT_UNALIGNED_BIG_ENDIAN, offset); offset += Integer.BYTES;
      checkDeserializedCounts(k, numCentroids, 0);
      checkSerializedSize(seg, offset + (16L * numCentroids));
      checkDeserializedExtrema(min, max);
      final double[] means = new double[numCentroids];
      final long[] weights = new long[numCentroids];
      long totalWeight = 0;
      for (int i = 0; i < numCentroids; i++) {
        weights[i] = readCompatibilityWeight(seg.get(JAVA_DOUBLE_UNALIGNED_BIG_ENDIAN, offset)); offset += Double.BYTES;
        means[i] = seg.get(JAVA_DOUBLE_UNALIGNED_BIG_ENDIAN, offset); offset += Double.BYTES;
        checkDeserializedRange(means[i], i == 0 ? min : means[i - 1], max, "centroid mean");
        totalWeight = addDeserializedWeight(totalWeight, weights[i]);
      }
      return new TDigestDouble(false, k, min, max, means, weights, totalWeight, null);
    }
    // COMPAT_FLOAT: compatibility with asSmallBytes(), reference implementation uses doubles for min and max
    checkSerializedSize(seg, 30);
    final double min = seg.get(JAVA_DOUBLE_UNALIGNED_BIG_ENDIAN, offset); offset += Double.BYTES;
    final double max = seg.get(JAVA_DOUBLE_UNALIGNED_BIG_ENDIAN, offset);offset += Double.BYTES;
    final short k = readCompatibilityK(seg.get(JAVA_FLOAT_UNALIGNED_BIG_ENDIAN, offset)); offset += Float.BYTES;
    // reference implementation stores capacities of the array of centroids and the buffer as shorts
    // they can be derived from k in the constructor
    seg.get(JAVA_INT_UNALIGNED_BIG_ENDIAN, offset); offset += Integer.BYTES;
    final int numCentroids = seg.get(JAVA_SHORT_UNALIGNED_BIG_ENDIAN, offset); offset += Short.BYTES;
    checkDeserializedCounts(k, numCentroids, 0);
    checkSerializedSize(seg, offset + (8L * numCentroids));
    checkDeserializedExtrema(min, max);
    final double[] means = new double[numCentroids];
    final long[] weights = new long[numCentroids];
    long totalWeight = 0;
    for (int i = 0; i < numCentroids; i++) {
      weights[i] = readCompatibilityWeight(seg.get(JAVA_FLOAT_UNALIGNED_BIG_ENDIAN, offset)); offset += Float.BYTES;
      means[i] = seg.get(JAVA_FLOAT_UNALIGNED_BIG_ENDIAN, offset); offset += Float.BYTES;
      // Float means can round just outside the double extrema in asSmallBytes().
      checkDeserializedRange(means[i], (float) (i == 0 ? min : means[i - 1]), (float) max, "centroid mean");
      means[i] = Math.max(min, Math.min(max, means[i]));
      totalWeight = addDeserializedWeight(totalWeight, weights[i]);
    }
    return new TDigestDouble(false, k, min, max, means, weights, totalWeight, null);
  }

  private static void checkDeserializedValue(final double value, final String description) {
    if (!Double.isFinite(value)) {
      throw new SketchesArgumentException("Deserialized " + description + " must be finite, actual: " + value);
    }
  }

  private static void checkDeserializedWeight(final long weight) {
    if (weight < 1) {
      throw new SketchesArgumentException("Deserialized centroid weight must be positive, actual: " + weight);
    }
  }

  private static short readCompatibilityK(final double k) {
    // Validate before narrowing: a cast to short wraps, so an out-of-range k could become a valid one.
    if (!(k >= 10) || (k > Short.MAX_VALUE)) {
      throw new SketchesArgumentException("Deserialized k must be in [10, " + Short.MAX_VALUE + "], actual: " + k);
    }
    return (short) k;
  }

  private static long readCompatibilityWeight(final double weight) {
    // Validate before narrowing: Java truncates fractions and saturates overflowing casts.
    if (!Double.isFinite(weight) || (weight < 1) || (weight >= 0x1p63) || (weight != Math.rint(weight))) {
      throw new SketchesArgumentException("Deserialized centroid weight must be a positive long, actual: " + weight);
    }
    return (long) weight;
  }

  private static long addDeserializedWeight(final long total, final long weight) {
    if (weight > (Long.MAX_VALUE - total)) {
      throw new SketchesArgumentException("Deserialized total weight exceeds Long.MAX_VALUE");
    }
    return total + weight;
  }

  private static void checkDeserializedExtrema(final double min, final double max) {
    checkDeserializedValue(min, "min");
    checkDeserializedValue(max, "max");
    if (min > max) { throw new SketchesArgumentException("Deserialized min must not exceed max"); }
  }

  private static void checkDeserializedRange(final double value, final double lower, final double upper,
      final String description) {
    checkDeserializedValue(value, description);
    if ((value < lower) || (value > upper)) {
      throw new SketchesArgumentException("Deserialized " + description + " must be within [" + lower + ", " + upper + "]");
    }
  }

  private static void checkDeserializedCounts(final short k, final int numCentroids, final int numBuffered) {
    checkK(k);
    if ((numCentroids < 0) || (numBuffered < 0) || (numCentroids > (Integer.MAX_VALUE - numBuffered))
        || ((numCentroids + numBuffered) == 0)) {
      throw new SketchesArgumentException("Invalid TDigest counts: centroids=" + numCentroids + ", buffered=" + numBuffered);
    }
  }

  private static void checkSerializedSize(final MemorySegment seg, final long requiredBytes) {
    if (seg.byteSize() < requiredBytes) {
      throw new SketchesArgumentException("Insufficient TDigest data: expected at least " + requiredBytes
          + " bytes, actual: " + seg.byteSize());
    }
  }

  /**
   * Human-readable summary of this TDigest as a string
   * @return summary of this TDigest
   */
  @Override
  public String toString() {
    return toString(false);
  }

  /**
   * Human-readable summary of this TDigest as a string
   * @param printCentroids if true append the list of centroids with weights
   * @return summary of this TDigest
   */
  public String toString(final boolean printCentroids) {
    final StringBuilder sb = new StringBuilder();

    sb.append("MergingDigest").append(LS)
      .append(" Compression: ").append(k_).append(LS)
      .append(" Centroids: ").append(numCentroids_).append(LS)
      .append(" Buffered: ").append(numBuffered_).append(LS)
      .append(" Centroids Capacity: ").append(centroidsCapacity_)
        .append(" (allocated ").append(centroidMeans_.length).append(")").append(LS)
      .append(" Buffer Capacity: ").append(getFullBufferSize())
        .append(" (allocated ").append(bufferValues_.length).append(")").append(LS)
      .append("Centroids Weight: ").append(centroidsWeight_).append(LS)
      .append(" Total Weight: ").append(getTotalWeight()).append(LS)
      .append(" Reverse Merge: ").append(reverseMerge_).append(LS);
    if (!isEmpty()) {
      sb.append(" Min: ").append(minValue_).append(LS)
        .append(" Max: ").append(maxValue_).append(LS);
    }
    if (printCentroids) {
      if (numCentroids_ > 0) {
        sb.append("Centroids:").append(LS);
        for (int i = 0; i < numCentroids_; i++) {
          sb.append(i).append(": ").append(centroidMeans_[i]).append(", ").append(centroidWeights_[i]).append(LS);
        }
      }
      if (numBuffered_ > 0) {
        sb.append("Buffer:").append(LS);
        for (int i = 0; i < numBuffered_; i++) {
          sb.append(i).append(": ").append(bufferValues_[i]).append(LS);
        }
      }
    }
    return sb.toString();
  }

  private TDigestDouble(final boolean reverseMerge, final short k, final double min, final double max,
      final double[] means, final long[] weights, final long weight, final double[] buffer) {
    reverseMerge_ = reverseMerge;
    k_ = k;
    minValue_ = min;
    maxValue_ = max;
    checkK(k);
    final int fudge = k < 30 ? 30 : 10;
    centroidsCapacity_ = (k * 2) + fudge;
    // Compression thresholds are local sizing choices, not serialization limits.
    // Storage is sized to the given data and grows as needed; a new t-Digest allocates none.
    centroidsWeight_ = weight;
    if ((means != null) && (weights != null)) {
      centroidMeans_ = Arrays.copyOf(means, means.length);
      centroidWeights_ = Arrays.copyOf(weights, weights.length);
      numCentroids_ = means.length;
    } else {
      centroidMeans_ = NO_VALUES;
      centroidWeights_ = NO_WEIGHTS;
      numCentroids_ = 0;
    }
    if (buffer != null) {
      bufferValues_ = Arrays.copyOf(buffer, buffer.length);
      numBuffered_ = buffer.length;
    } else {
      bufferValues_ = NO_VALUES;
      numBuffered_ = 0;
    }
  }

  /**
   * Allocates the full storage for centroids and buffered values now, rather than as values arrive.
   * Call this right after construction to move an {@link OutOfMemoryError} from {@link #update(double)}
   * or {@link #merge(TDigestDouble)} to this call, or so that updates do not pay for growing the storage.
   * It has no effect on storage that is already at its full size, and it does not change the contents.
   */
  public void ensureCapacity() {
    final int fullBuffer = getFullBufferSize();
    final double[] buffer = (bufferValues_.length < fullBuffer) ? Arrays.copyOf(bufferValues_, fullBuffer) : null;
    ensureCentroidCapacity(centroidsCapacity_);
    if (buffer != null) { bufferValues_ = buffer; }
  }

  /** Returns the full size of the buffer, at which buffered values are compressed into centroids. */
  private int getFullBufferSize() {
    return centroidsCapacity_ * BUFFER_MULTIPLIER;
  }

  /** Grows the buffer geometrically, up to its full size. */
  private void growBuffer() {
    final int newLength = Math.min(Math.max(2 * bufferValues_.length, MIN_BUFFER_GROWTH), getFullBufferSize());
    bufferValues_ = Arrays.copyOf(bufferValues_, newLength);
  }

  /**
   * Grows the centroid storage, if needed, so that it holds the given number of centroids, up to its full size.
   * Both arrays are allocated before either is replaced.
   */
  private void ensureCentroidCapacity(final int num) {
    final int target = Math.min(num, centroidsCapacity_);
    final int length = centroidMeans_.length;
    if (length >= target) { return; }
    final int newLength = Math.max(target, Math.min(2 * length, centroidsCapacity_));
    final double[] means = Arrays.copyOf(centroidMeans_, newLength);
    final long[] weights = Arrays.copyOf(centroidWeights_, newLength);
    centroidMeans_ = means;
    centroidWeights_ = weights;
  }

  /** Returns the number of centroids the allocated storage holds. For tests. */
  int getAllocatedCentroids() { return centroidMeans_.length; }

  /** Returns the number of values the allocated buffer holds. For tests. */
  int getAllocatedBuffer() { return bufferValues_.length; }

  private static void checkK(final short k) {
    if (k < 10) { throw new SketchesArgumentException("k must be at least 10"); }
  }

  // assumes that there is enough room in the input arrays to add centroids from this TDigest
  private void merge(final double[] values, final long[] weights, final long weight, int num) {
    System.arraycopy(centroidMeans_, 0, values, num, numCentroids_);
    System.arraycopy(centroidWeights_, 0, weights, num, numCentroids_);
    num += numCentroids_;
    centroidsWeight_ += weight;
    numCentroids_ = 0;
    Sort.stableSort(values, weights, num);
    if (reverseMerge_) { // this might be avoidable if stableSort could be implemented with a boolean parameter to invert the logic
      Sort.reverse(values, num);
      Sort.reverse(weights, num);
    }
    centroidMeans_[0] = values[0];
    centroidWeights_[0] = weights[0];
    numCentroids_++;
    int current = 1;
    double weightSoFar = 0;
    // the inputs don't change inside the loop, so compute the normalizer only once
    final double normalizer = ScaleFunction.normalizer(k_ * 2, centroidsWeight_);
    while (current != num) {
      final double proposedWeight = centroidWeights_[numCentroids_ - 1] + weights[current];
      boolean addThis = false;
      if ((current != 1) && (current != (num - 1))) {
        final double q0 = weightSoFar / centroidsWeight_;
        final double q2 = (weightSoFar + proposedWeight) / centroidsWeight_;
        addThis = proposedWeight <= (centroidsWeight_ * Math.min(ScaleFunction.max(q0, normalizer), ScaleFunction.max(q2, normalizer)));
      }
      if (addThis) { // merge into existing centroid
        centroidWeights_[numCentroids_ - 1] += weights[current];
        centroidMeans_[numCentroids_ - 1] = mergedMean(centroidMeans_[numCentroids_ - 1],
            values[current], weights[current], centroidWeights_[numCentroids_ - 1]);
      } else { // copy to a new centroid
        weightSoFar += centroidWeights_[numCentroids_ - 1];
        centroidMeans_[numCentroids_] = values[current];
        centroidWeights_[numCentroids_] = weights[current];
        numCentroids_++;
      }
      current++;
    }
    if (reverseMerge_) {
      Sort.reverse(centroidMeans_, numCentroids_);
      Sort.reverse(centroidWeights_, numCentroids_);
    }
    numBuffered_ = 0;
    reverseMerge_ = !reverseMerge_;
    minValue_ = Math.min(minValue_, centroidMeans_[0]);
    maxValue_ = Math.max(maxValue_, centroidMeans_[numCentroids_ - 1]);
  }

  private boolean isSingleValue() {
    return getTotalWeight() == 1;
  }

  private int getPreambleLongs() {
    return isEmpty() || isSingleValue() ? PREAMBLE_LONGS_EMPTY_OR_SINGLE : PREAMBLE_LONGS_MULTIPLE;
  }

  /*
   * Generates cluster sizes proportional to q*(1-q).
   * The use of a normalizing function results in a strictly bounded number of clusters no matter how many samples.
   * Corresponds to K_2 in the reference implementation
   */
  private static final class ScaleFunction {
    static double max(final double q, final double normalizer) {
      return (q * (1 - q)) / normalizer;
    }

    static double normalizer(final double compression, final double n) {
      return compression / z(compression, n);
    }

    static double z(final double compression, final double n) {
      // StrictMath.log gives bit-identical results on every JVM and platform, while Math.log may
      // differ by up to 1 ulp, which could change which centroids get combined in merge()
      return (4 * StrictMath.log(n / compression)) + 24;
    }
  }

  /*
   * Returns the value the given fraction f of the way from a to b, with f in [0, 1].
   * When a and b have opposite signs near the largest double, b - a is not finite; the convex combination of
   * a and b, whose terms then have opposite signs, stays finite.
   */
  private static double interpolate(final double a, final double b, final double f) {
    final double diff = b - a;
    if (Double.isFinite(diff)) { return a + (f * diff); }
    return (a * (1 - f)) + (b * f);
  }

  /*
   * Returns where value lies between lo and hi, as a fraction from 0 to 1, given lo <= value <= hi and lo < hi.
   * When lo and hi have opposite signs near the largest double, hi - lo is not finite; the halves of the
   * values then give the same fraction.
   */
  private static double fraction(final double value, final double lo, final double hi) {
    final double range = hi - lo;
    if (Double.isFinite(range)) { return (value - lo) / range; }
    return ((value / 2) - (lo / 2)) / ((hi / 2) - (lo / 2));
  }

  /*
   * Opposite-sign inputs need normalized weights to avoid overflowing their difference.
   * Same-sign inputs need interpolation to avoid overflowing the sum of rounded products.
   */
  private static double weightedAverage(final double x1, final double w1, final double x2, final double w2) {
    final double ratio = w2 / (w1 + w2);
    if (Math.copySign(1, x1) != Math.copySign(1, x2)) {
      return (x1 * (1 - ratio)) + (x2 * ratio);
    }
    return Math.fma(x2 - x1, ratio, x1);
  }

  /*
   * Computes the mean of a centroid after merging in the given value with weight w,
   * where weight is the total weight of the centroid including w.
   * Normalize w before multiplying to avoid overflowing the product. If the difference
   * itself overflows, the inputs have opposite signs and need the scaled weighted average.
   */
  private static double mergedMean(final double mean, final double value, final long w, final long weight) {
    final double delta = value - mean;
    if (Double.isFinite(delta)) { return Math.fma(delta, (double) w / weight, mean); }
    return weightedAverage(mean, weight - w, value, w);
  }
}
