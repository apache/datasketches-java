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

package org.apache.datasketches.count;

import static org.apache.datasketches.common.Util.LS;
import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static org.apache.datasketches.hash.XxHash64.hash;
import static org.apache.datasketches.hash.XxHash64.hashBytes;

import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;
import java.util.Random;

import org.apache.datasketches.common.Family;
import org.apache.datasketches.common.SketchesArgumentException;
import org.apache.datasketches.common.SketchesStateException;
import org.apache.datasketches.common.SketchesException;
import org.apache.datasketches.common.Util;
import org.apache.datasketches.common.positional.PositionalSegment;
import org.apache.datasketches.hash.MurmurHash3;

/**
 * Java implementation of the CountMin sketch data structure of Cormode and Muthukrishnan.
 * This implementation is inspired by and compatible with the datasketches-cpp version by Charlie Dickens.
 *
 * The CountMin sketch is a probabilistic data structure that provides frequency estimates for items
 * in a data stream. It uses multiple hash functions to distribute items across a two-dimensional array,
 * providing approximate counts with configurable error bounds.
 *
 * Reference: http://dimacs.rutgers.edu/~graham/pubs/papers/cm-full.pdf
 *
 * <p>New sketches are written in serialization version 2, the cross-language format defined in
 * <a href="https://github.com/apache/datasketches-tck/blob/main/docs/count-min-format.md">
 * the DataSketches TCK</a>. Version 2 hashes items with XxHash64, so its images give the same results
 * in every language. A sketch read from a version 1 image keeps the version 1 hashing, which used
 * MurmurHash3 and seeds from {@link Random}, and is written back as version 1.
 * Version 1 and version 2 sketches can't be merged.</p>
 */
public class CountMinSketch {
  static final byte SERIAL_VERSION_1 = 1;
  static final byte SERIAL_VERSION_2 = 2;

  //The product of numHashes and numBuckets must be less than 2^30.
  private static final int MAX_NUM_BUCKETS = (1 << 30) - 1;

  private final byte serialVersion_;
  private final byte numHashes_;
  private final int numBuckets_;
  private final long seed_;
  private final long[] hashSeeds_;
  private final int sketchArraySize_;
  private long[] sketchArray_; // null until the first update or merge, so an empty sketch costs no memory
  private long totalWeight_;

  // Thread-local MemorySegment to avoid allocations in hot paths with explicit endianness control
  private static final ThreadLocal<MemorySegment> LONG_SEGMENT =
          ThreadLocal.withInitial(() -> MemorySegment.ofArray(new byte[Long.BYTES]));

  private enum Flag {
    IS_EMPTY;

    int mask() {
      return 1 << ordinal();
    }
  }

  /**
   * Creates an empty CountMin sketch with the given number of hash functions and buckets,
   * and the default seed, {@link Util#DEFAULT_UPDATE_SEED}.
   * The sketch uses serialization version 2.
   *
   * <p>{@link #suggestNumHashes(double)} and {@link #suggestNumBuckets(double)} give suitable values
   * for a desired confidence and relative error.</p>
   *
   * @param numHashes The number of hash functions (rows), from 1 to 127
   * @param numBuckets The number of buckets per hash function, at least 3.
   * The product of numHashes and numBuckets must be less than 2<sup>30</sup>.
   * @throws SketchesArgumentException if a parameter is out of range
   */
  public CountMinSketch(final int numHashes, final int numBuckets) {
    this(numHashes, numBuckets, Util.DEFAULT_UPDATE_SEED);
  }

  /**
   * Creates an empty CountMin sketch with the given number of hash functions and buckets,
   * and the given seed. The sketch uses serialization version 2.
   *
   * <p>{@link #suggestNumHashes(double)} and {@link #suggestNumBuckets(double)} give suitable values
   * for a desired confidence and relative error. Sketches can be merged only if they use the same
   * seed, and an image must be read back with the seed it was created with.</p>
   *
   * @param numHashes The number of hash functions (rows), from 1 to 127
   * @param numBuckets The number of buckets per hash function, at least 3.
   * The product of numHashes and numBuckets must be less than 2<sup>30</sup>.
   * @param seed The base hash seed
   * @throws SketchesArgumentException if a parameter is out of range
   */
  public CountMinSketch(final int numHashes, final int numBuckets, final long seed) {
    this(numHashes, numBuckets, seed, SERIAL_VERSION_2);
  }

  /**
   * Creates a CountMin sketch that hashes items as the given serialization version does.
   *
   * @param numHashes The number of hash functions to apply to items, from 1 to 127
   * @param numBuckets Array size for each of the hashing function
   * @param seed The base hash seed
   * @param serialVersion 1 for the legacy hashing, 2 for the cross-language hashing
   */
  private CountMinSketch(final int numHashes, final int numBuckets, final long seed, final byte serialVersion) {
    // Validate numHashes
    if ((numHashes < 1) || (numHashes > Byte.MAX_VALUE)) {
      throw new SketchesArgumentException("Number of hash functions must be from 1 to 127, got: " + numHashes);
    }

    // Validate numBuckets with clear mathematical justification
    if (numBuckets <= 0) {
      throw new SketchesArgumentException("Number of buckets must be positive, got: " + numBuckets);
    }
    if (numBuckets < 3) {
      throw new SketchesArgumentException("Number of buckets must be at least 3 to ensure relative error ≤ 1.0. "
          + "With " + numBuckets + " buckets, relative error would be " + String.format("%.3f", Math.exp(1.0) / numBuckets));
    }

    // Check for potential overflow in array size calculation
    // Use long arithmetic to detect overflow before casting
    final long totalSize = (long) numHashes * (long) numBuckets;
    if (totalSize > Integer.MAX_VALUE) {
      throw new SketchesArgumentException("Sketch array size would overflow: " + numHashes + " * " + numBuckets
          + " = " + totalSize + " > " + Integer.MAX_VALUE);
    }

    // This check is to ensure later compatibility with a Java implementation whose maximum size can only
    // be 2^31-1.  We check only against 2^30 for simplicity.
    if (totalSize >= (1L << 30)) {
      throw new SketchesArgumentException("Sketch would require excessive memory: " + numHashes + " * " + numBuckets
          + " = " + totalSize + " elements (~" + String.format("%d", (totalSize * Long.BYTES) / (1024 * 1024 * 1024)) + " GB). "
          + "Consider reducing numHashes or numBuckets.");
    }

    serialVersion_ = serialVersion;
    numHashes_ = (byte) numHashes; //stored as one byte in the image
    numBuckets_ = numBuckets;
    seed_ = seed;
    hashSeeds_ = new long[numHashes];
    sketchArraySize_ = (int) totalSize;
    sketchArray_ = null;
    totalWeight_ = 0;

    if (serialVersion == SERIAL_VERSION_1) {
      final Random rand = new Random(seed);
      for (int i = 0; i < numHashes; i++) {
        hashSeeds_[i] = rand.nextLong();
      }
    } else {
      // rowSeed[i] = XXH64(LE64(i), seed): XxHash64.hash(long, seed) hashes the 8 little-endian bytes of i
      for (int i = 0; i < numHashes; i++) {
        hashSeeds_[i] = hash(i, seed);
      }
    }
  }

  /**
   * Efficiently converts a long to byte array using thread-local MemorySegment with explicit endianness.
   */
  private static byte[] longToBytes(final long value) {
    final MemorySegment segment = LONG_SEGMENT.get();
    segment.set(JAVA_LONG_UNALIGNED, 0, value);
    return segment.toArray(JAVA_BYTE);
  }

  private long[] getHashes(final byte[] item) {
    final long[] updateLocations = new long[numHashes_];

    for (int i = 0; i < numHashes_; i++) {
      updateLocations[i] = (i * (long) numBuckets_) + bucket(item, hashSeeds_[i]);
    }

    return updateLocations;
  }

  private long[] getHashes(final long item) {
    if (serialVersion_ == SERIAL_VERSION_1) {
      return getHashes(longToBytes(item));
    }
    final long[] updateLocations = new long[numHashes_];
    for (int i = 0; i < numHashes_; i++) {
      // XxHash64.hash(long, seed) hashes the 8 little-endian bytes of the item, as version 2 requires
      final long h = hash(item, hashSeeds_[i]);
      updateLocations[i] = (i * (long) numBuckets_) + ((h >>> 1) % numBuckets_);
    }
    return updateLocations;
  }

  private long bucket(final byte[] item, final long rowSeed) {
    if (serialVersion_ == SERIAL_VERSION_1) {
      return Math.floorMod(MurmurHash3.hash(item, rowSeed)[0], numBuckets_);
    }
    final long h = hashBytes(item, 0, item.length, rowSeed);
    return (h >>> 1) % numBuckets_;
  }

  /**
   * Returns the serialization version this sketch hashes and serializes with:
   * 2 for new sketches, or 1 for a sketch read from a version 1 image.
   * @return the serialization version
   */
  byte getSerialVersion() {
    return serialVersion_;
  }

  /**
   * Checks if the CountMinSketch has processed any items.
   * @return True if the sketch is empty, otherwise false.
   */
  public boolean isEmpty() {
    return totalWeight_ == 0;
  }

  /**
   * Returns the number of hash functions used in this sketch.
   * @return The number of hash functions.
   */
  public byte getNumHashes() {
    return numHashes_;
  }

  /**
   * Returns the same as {@link #getNumHashes()}.
   * @return the same as {@link #getNumHashes()}
   * @deprecated use {@link #getNumHashes()}
   */
  @Deprecated
  public byte getNumHashes_() {
    return getNumHashes();
  }

  /**
   * Returns the number of buckets per hash function.
   * @return The number of buckets.
   */
  public int getNumBuckets() {
    return numBuckets_;
  }

  /**
   * Returns the same as {@link #getNumBuckets()}.
   * @return the same as {@link #getNumBuckets()}
   * @deprecated use {@link #getNumBuckets()}
   */
  @Deprecated
  public int getNumBuckets_() {
    return getNumBuckets();
  }

  /**
   * Returns the hash seed used by this sketch.
   * @return The seed value.
   */
  public long getSeed() {
    return seed_;
  }

  /**
   * Returns the same as {@link #getSeed()}.
   * @return the same as {@link #getSeed()}
   * @deprecated use {@link #getSeed()}
   */
  @Deprecated
  public long getSeed_() {
    return getSeed();
  }

  /**
   * Returns the total weight of all items inserted into the sketch.
   * @return The total weight.
   */
  public long getTotalWeight() {
    return totalWeight_;
  }

  /**
   * Returns the same as {@link #getTotalWeight()}.
   * @return the same as {@link #getTotalWeight()}
   * @deprecated use {@link #getTotalWeight()}
   */
  @Deprecated
  public long getTotalWeight_() {
    return getTotalWeight();
  }

  /**
   * Returns the relative error of the sketch.
   * @return The relative error.
   */
  public double getRelativeError() {
    return Math.exp(1.0) / numBuckets_;
  }

  /**
   * Suggests an appropriate number of hash functions to use for a given confidence level.
   * @param confidence The desired confidence level between 0 and 1.
   * @return Suggested number of hash functions.
   */
  public static byte suggestNumHashes(final double confidence) {
    if (!((confidence >= 0) && (confidence <= 1))) { //also true for NaN
      throw new SketchesException("Confidence must be between 0 and 1.0 (inclusive).");
    }
    final int value = (int) Math.ceil(Math.log(1.0 / (1.0 - confidence)));
    return (byte) Math.min(value, 127);
  }

  /**
   * Suggests an appropriate number of buckets per hash function for a given relative error.
   * The result is at most 2<sup>30</sup> - 1, the largest number of buckets that a sketch can have.
   * @param relativeError The desired relative error, at least 0.
   * @return Suggested number of buckets.
   */
  public static int suggestNumBuckets(final double relativeError) {
    if (!(relativeError >= 0.)) { //also true for NaN
      throw new SketchesException("Relative error must be at least 0.");
    }
    return (int) Math.min(Math.ceil(Math.exp(1.0) / relativeError), MAX_NUM_BUCKETS);
  }

  /**
   * Updates the sketch with the provided item and weight.
   * @param item The item to update.
   * @param weight The weight of the item.
   */
  public void update(final long item, final long weight) {
    updateLocations(getHashes(item), weight);
  }

  /**
   * Updates the sketch with the provided item and weight.
   * @param item The item to update.
   * @param weight The weight of the item.
   */
  public void update(final String item, final long weight) {
    if ((item == null) || item.isEmpty()) {
      return;
    }
    final byte[] strByte = item.getBytes(StandardCharsets.UTF_8);
    update(strByte, weight);
  }

  /**
   * Updates the sketch with the provided item and weight.
   * @param item The item to update.
   * @param weight The weight of the item.
   */
  public void update(final byte[] item, final long weight) {
    if ((item == null) || (item.length == 0)) {
      return;
    }
    updateLocations(getHashes(item), weight);
  }

  // allocates the sketch array on first use
  private long[] sketchArray() {
    if (sketchArray_ == null) { sketchArray_ = new long[sketchArraySize_]; }
    return sketchArray_;
  }

  private void updateLocations(final long[] hashLocations, final long weight) {
    final long[] sketchArray = sketchArray();
    totalWeight_ += weight > 0 ? weight : -weight;
    for (final long h : hashLocations) {
      sketchArray[(int) h] += weight;
    }
  }

  /**
   * Returns the estimated frequency for the given item.
   * @param item The item to estimate.
   * @return Estimated frequency.
   */
  public long getEstimate(final long item) {
    return estimateAt(getHashes(item));
  }

  /**
   * Returns the estimated frequency for the given item.
   * @param item The item to estimate.
   * @return Estimated frequency.
   */
  public long getEstimate(final String item) {
    if ((item == null) || item.isEmpty()) {
      return 0;
    }

    final byte[] strByte = item.getBytes(StandardCharsets.UTF_8);
    return getEstimate(strByte);
  }

  /**
   * Returns the estimated frequency for the given item.
   * @param item The item to estimate.
   * @return Estimated frequency.
   */
  public long getEstimate(final byte[] item) {
    if ((item == null) || (item.length == 0)) {
      return 0;
    }
    return estimateAt(getHashes(item));
  }

  private long estimateAt(final long[] hashLocations) {
    if (sketchArray_ == null) { return 0; }
    long res = sketchArray_[(int) hashLocations[0]];
    // Start from index 1 to avoid processing first element twice
    for (int i = 1; i < hashLocations.length; i++) {
      res = Math.min(res, sketchArray_[(int) hashLocations[i]]);
    }

    return res;
  }

  /**
   * Returns an upper bound of the frequency of the given item, which is the estimate itself.
   * When every item has a nonnegative net frequency, collisions can only raise bucket counters,
   * so the estimate is a deterministic upper bound on the true frequency.
   * Streams with negative net item frequencies have no guaranteed upper bound.
   * @param item The item to estimate.
   * @return The estimated frequency.
   */
  public long getUpperBound(final long item) {
    return getEstimate(item);
  }

  /**
   * Returns an upper bound of the frequency of the given item, which is the estimate itself.
   * When every item has a nonnegative net frequency, collisions can only raise bucket counters,
   * so the estimate is a deterministic upper bound on the true frequency.
   * Streams with negative net item frequencies have no guaranteed upper bound.
   * @param item The item to estimate.
   * @return The estimated frequency.
   */
  public long getUpperBound(final String item) {
    return getEstimate(item);
  }

  /**
   * Returns an upper bound of the frequency of the given item, which is the estimate itself.
   * When every item has a nonnegative net frequency, collisions can only raise bucket counters,
   * so the estimate is a deterministic upper bound on the true frequency.
   * Streams with negative net item frequencies have no guaranteed upper bound.
   * @param item The item to estimate.
   * @return The estimated frequency.
   */
  public long getUpperBound(final byte[] item) {
    return getEstimate(item);
  }

  /**
   * Returns the estimate minus {@code (long) (getRelativeError() * getTotalWeight())},
   * clamped at zero. Nonpositive estimates are returned unchanged.
   * When every item has a nonnegative net frequency, this lower bound holds for a given item
   * with probability at least 1 - e<sup>-numHashes</sup>.
   * Streams with negative net item frequencies have no guaranteed confidence bound.
   * @param item The item to estimate.
   * @return The lower bound or the unchanged nonpositive estimate.
   */
  public long getLowerBound(final long item) {
    return lowerBoundFromEstimate(getEstimate(item));
  }

  /**
   * Returns the estimate minus {@code (long) (getRelativeError() * getTotalWeight())},
   * clamped at zero. Nonpositive estimates are returned unchanged.
   * When every item has a nonnegative net frequency, this lower bound holds for a given item
   * with probability at least 1 - e<sup>-numHashes</sup>.
   * Streams with negative net item frequencies have no guaranteed confidence bound.
   * @param item The item to estimate.
   * @return The lower bound or the unchanged nonpositive estimate.
   */
  public long getLowerBound(final String item) {
    return lowerBoundFromEstimate(getEstimate(item));
  }

  /**
   * Returns the estimate minus {@code (long) (getRelativeError() * getTotalWeight())},
   * clamped at zero. Nonpositive estimates are returned unchanged.
   * When every item has a nonnegative net frequency, this lower bound holds for a given item
   * with probability at least 1 - e<sup>-numHashes</sup>.
   * Streams with negative net item frequencies have no guaranteed confidence bound.
   * @param item The item to estimate.
   * @return The lower bound or the unchanged nonpositive estimate.
   */
  public long getLowerBound(final byte[] item) {
    return lowerBoundFromEstimate(getEstimate(item));
  }

  private long lowerBoundFromEstimate(final long estimate) {
    if ((estimate <= 0) || (totalWeight_ <= 0)) {
      return estimate;
    }
    final long error = (long) (getRelativeError() * totalWeight_);
    return estimate > error ? estimate - error : 0;
  }

  /**
   * Merges another CountMinSketch into this one. The sketches must have the same configuration.
   * @param other The other sketch to merge.
   */
  public void merge(final CountMinSketch other) {
    if (this == other) {
      throw new SketchesException("Cannot merge a sketch with itself");
    }

    final boolean acceptableConfig = (getNumBuckets() == other.getNumBuckets())
        && (getNumHashes() == other.getNumHashes()) && (getSeed() == other.getSeed());

    if (!acceptableConfig) {
      throw new SketchesException("Incompatible sketch configuration.");
    }
    if (serialVersion_ != other.serialVersion_) {
      throw new SketchesException("Cannot merge sketches with different serialization versions: "
          + serialVersion_ + " and " + other.serialVersion_);
    }

    if (other.sketchArray_ == null) { return; } // other is empty

    final long[] sketchArray = sketchArray();
    for (int i = 0; i < sketchArraySize_; i++) {
      sketchArray[i] += other.sketchArray_[i];
    }

    totalWeight_ += other.getTotalWeight();
  }

  /**
   * Returns the size of the serialized sketch in bytes. The largest sketches do not fit in a byte array,
   * so this can be more than {@link #toByteArray()} can return.
   * @return the size of the serialized sketch in bytes
   */
  public long getSerializedSizeBytes() {
    final int preambleBytes = Family.COUNTMIN.getMinPreLongs() * Long.BYTES;
    if (isEmpty()) {
      return preambleBytes;
    }
    return preambleBytes + Long.BYTES + ((long) sketchArraySize_ * Long.BYTES);
  }

  /**
   * Returns the sketch as a byte array.
   * @return the result byte array
   * @throws SketchesStateException if the serialized sketch is too large for a byte array
   */
  public byte[] toByteArray() {
    final long serializedSizeBytes = getSerializedSizeBytes();
    if (serializedSizeBytes > (Integer.MAX_VALUE - 8)) {
      throw new SketchesStateException("The sketch is too large for a byte array: " + serializedSizeBytes + " bytes");
    }
    final byte[] bytes = new byte[(int) serializedSizeBytes];
    final PositionalSegment posSeg = PositionalSegment.wrap(MemorySegment.ofArray(bytes));

    // Long 0
    final int preambleLongs = Family.COUNTMIN.getMinPreLongs();
    posSeg.setByte((byte) preambleLongs);
    posSeg.setByte(serialVersion_);
    final int familyId = Family.COUNTMIN.getID();
    posSeg.setByte((byte) familyId);
    final int flagsByte = isEmpty() ? Flag.IS_EMPTY.mask() : 0;
    posSeg.setByte((byte) flagsByte);
    final int NULL_32 = 0;
    posSeg.setInt(NULL_32);

    // Long 1
    posSeg.setInt(numBuckets_);
    posSeg.setByte(numHashes_);
    final short hashSeed = Util.computeSeedHash(seed_);
    posSeg.setShort(hashSeed);
    final byte NULL_8 = 0;
    posSeg.setByte(NULL_8);

    if (isEmpty()) {
      return bytes;
    }

    posSeg.setLong(totalWeight_);

    for (final long w: sketchArray()) {
      posSeg.setLong(w);
    }

    return bytes;
  }

  /**
   * Deserializes a CountMinSketch from the provided byte array.
   * @param b The byte array containing the serialized sketch.
   * @param seed The seed used during serialization.
   * @return The deserialized CountMinSketch.
   */
  public static CountMinSketch deserialize(final byte[] b, final long seed) {
    final int preambleBytes = Family.COUNTMIN.getMinPreLongs() * Long.BYTES;
    Util.checkBounds(0, preambleBytes, b.length);
    final PositionalSegment posSeg = PositionalSegment.wrap(MemorySegment.ofArray(b));

    final byte preambleLongs = posSeg.getByte();
    final byte serialVersion = posSeg.getByte();
    final byte familyId = posSeg.getByte();
    final byte flagsByte = posSeg.getByte();
    posSeg.getInt(); // skip NULL_32

    // Validate serialization format
    final int expectedPreambleLongs = Family.COUNTMIN.getMinPreLongs();
    if (preambleLongs != expectedPreambleLongs) {
      throw new SketchesArgumentException("Preamble longs mismatch: expected " + expectedPreambleLongs
          + ", actual " + preambleLongs);
    }
    if ((serialVersion != SERIAL_VERSION_1) && (serialVersion != SERIAL_VERSION_2)) {
      throw new SketchesArgumentException("Serial version mismatch: expected " + SERIAL_VERSION_1
          + " or " + SERIAL_VERSION_2 + ", actual " + serialVersion);
    }
    final int expectedFamilyId = Family.COUNTMIN.getID();
    if (familyId != expectedFamilyId) {
      throw new SketchesArgumentException("Family ID mismatch: expected " + expectedFamilyId
          + ", actual " + familyId);
    }

    final int numBuckets = posSeg.getInt();
    final byte numHashes = posSeg.getByte();
    final short seedHash = posSeg.getShort();
    posSeg.getByte(); // skip NULL_8

    if (seedHash != Util.computeSeedHash(seed)) {
      throw new SketchesArgumentException("Incompatible seed hashes: " + seedHash + ", "
          + Util.computeSeedHash(seed));
    }

    final boolean empty = (flagsByte & Flag.IS_EMPTY.mask()) > 0;
    if (!empty) { //the image must hold the total weight and the whole sketch array
      final long arrayBytes = (long) numHashes * numBuckets * Long.BYTES;
      Util.checkBounds(preambleBytes, Long.BYTES + Math.max(arrayBytes, 0), b.length);
    }
    final CountMinSketch cms = new CountMinSketch(numHashes, numBuckets, seed, serialVersion);
    if (empty) {
      return cms;
    }
    final long w = posSeg.getLong();
    cms.totalWeight_ = w;

    final long[] sketchArray = cms.sketchArray();
    for (int i = 0; i < sketchArray.length; i++) {
      sketchArray[i] = posSeg.getLong();
    }

    return cms;
  }

  /**
   * Returns a summary of this sketch.
   * @return a summary of this sketch
   */
  @Override
  public String toString() {
    int filled = 0;
    if (sketchArray_ != null) {
      for (final long count : sketchArray_) {
        if (count != 0) { filled++; }
      }
    }
    final StringBuilder sb = new StringBuilder();
    sb.append("### CountMinSketch SUMMARY:").append(LS);
    sb.append("   Num hashes     : ").append(numHashes_).append(LS);
    sb.append("   Num buckets    : ").append(numBuckets_).append(LS);
    sb.append("   Total weight   : ").append(totalWeight_).append(LS);
    sb.append("   Capacity bins  : ").append(sketchArraySize_).append(LS);
    sb.append("   Filled bins    : ").append(filled).append(LS);
    sb.append("   Pct filled     : ").append(String.format("%.3f", (filled * 100.0) / sketchArraySize_)).append("%").append(LS);
    sb.append("### END SKETCH SUMMARY").append(LS);
    return sb.toString();
  }
}
