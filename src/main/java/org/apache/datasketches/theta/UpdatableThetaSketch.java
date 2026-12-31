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

package org.apache.datasketches.theta;

import static org.apache.datasketches.common.Util.LONG_MAX_VALUE_AS_DOUBLE;
import static org.apache.datasketches.common.QuickSelect.select;
import static org.apache.datasketches.theta.CompactOperations.componentsToCompact;
import static org.apache.datasketches.theta.PreambleUtil.COMPACT_FLAG_MASK;
import static org.apache.datasketches.theta.PreambleUtil.ORDERED_FLAG_MASK;
import static org.apache.datasketches.theta.PreambleUtil.READ_ONLY_FLAG_MASK;
import static org.apache.datasketches.theta.PreambleUtil.SER_VER;
import static org.apache.datasketches.theta.PreambleUtil.checkSegPreambleCap;
import static org.apache.datasketches.theta.PreambleUtil.checkSegmentSeedHash;
import static org.apache.datasketches.theta.PreambleUtil.checkThetaLong;
import static org.apache.datasketches.theta.PreambleUtil.extractCurCount;
import static org.apache.datasketches.theta.PreambleUtil.extractFamilyID;
import static org.apache.datasketches.theta.PreambleUtil.extractFlags;
import static org.apache.datasketches.theta.PreambleUtil.extractLgResizeFactor;
import static org.apache.datasketches.theta.PreambleUtil.extractP;
import static org.apache.datasketches.theta.PreambleUtil.extractSerVer;
import static org.apache.datasketches.theta.PreambleUtil.extractThetaLong;
import static org.apache.datasketches.theta.UpdateReturnState.RejectedNullOrEmpty;

import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.util.Objects;

import org.apache.datasketches.common.Family;
import org.apache.datasketches.common.MemorySegmentRequest;
import org.apache.datasketches.common.ResizeFactor;
import org.apache.datasketches.common.SketchesArgumentException;
import org.apache.datasketches.common.Util;
import org.apache.datasketches.hash.UpdateHash;
import org.apache.datasketches.thetacommon.ThetaUtil;

/**
 * The parent class for the  UpdatableThetaSketch families, such as QuickSelectThetaSketch and AlphaSketch.
 * The primary task of an UpdatableThetaSketch is to consider datums presented via the update() methods
 * for inclusion in its internal cache. This is the sketch building process.
 *
 * @author Lee Rhodes
 */
public abstract class UpdatableThetaSketch extends ThetaSketch {
  private final long seed_;

  UpdatableThetaSketch(final long seed) {
    seed_ = seed; //kept only on heap, never serialized. Hoisted here for performance.
  }

  /**
  * Wrap takes the writable sketch image in MemorySegment and refers to it directly. There is no data copying onto
  * the java heap. Only "Direct" Serialization Version 3 (i.e, OpenSource) sketches that have
  * been explicitly stored as writable, direct objects can be wrapped. This method assumes the
  * {@link org.apache.datasketches.common.Util#DEFAULT_UPDATE_SEED}.
  * <a href="{@docRoot}/resources/dictionary.html#defaultUpdateSeed">Default Update Seed</a>.
  * @param srcWSeg an image of a writable sketch where the image seed hash matches the default seed hash.
  * It must have a size of at least 24 bytes.
  * @return an UpdatableThetaSketch backed by the given MemorySegment
  * @throws SketchesArgumentException if the provided MemorySegment
  * is invalid, corrupted, or incompatible with this sketch type.
  * Callers must treat this as a fatal error for that segment.
  */
  public static UpdatableThetaSketch wrap(final MemorySegment srcWSeg) {
    return wrap(srcWSeg, null, Util.DEFAULT_UPDATE_SEED);
  }

  /**
  * Wrap takes the sketch image in MemorySegment and refers to it directly. There is no data copying onto
  * the java heap. Only "Direct" Serialization Version 3 (i.e, OpenSource) sketches that have
  * been explicitly stored as writable direct objects can be wrapped.
  * An attempt to "wrap" earlier version sketches will result in a "heapified", normal
  * Java Heap version of the sketch where all data will be copied to the heap.
  * @param srcWSeg an image of a writable sketch where the image seed hash matches the given seed hash.
  * It must have a size of at least 24 bytes.
  * @param mSegReq an implementation of the MemorySegmentRequest interface or null.
  * @param expectedSeed the seed used to validate the given MemorySegment image.
  * <a href="{@docRoot}/resources/dictionary.html#seed">See Update Hash Seed</a>.
  * Compact sketches store a 16-bit hash of the seed, but not the seed itself.
  * @return a UpdatableThetaSketch backed by the given MemorySegment
  * @throws SketchesArgumentException if the provided MemorySegment
  * is invalid, corrupted, or incompatible with this sketch type.
  * Callers must treat this as a fatal error for that segment.
  */
  public static UpdatableThetaSketch wrap(
      final MemorySegment srcWSeg,
      final MemorySegmentRequest mSegReq,
      final long expectedSeed) {
    Objects.requireNonNull(srcWSeg, "Source MemorySegment must not be null");
    final int preLongs = checkSegPreambleCap(srcWSeg) & 0X3F; //mask to 6 bits;
    final int serVer = extractSerVer(srcWSeg);
    final int familyID = extractFamilyID(srcWSeg);
    if (familyID != Family.QUICKSELECT.getID()) {
      final Family family = Family.idToFamily(familyID);
      throw new SketchesArgumentException(
        "A " + family + " sketch cannot be wrapped as an UpdatableThetaSketch.");
    }
    if (serVer == 3 && preLongs == 3) {
      return DirectQuickSelectSketch.writableWrap(srcWSeg, mSegReq, expectedSeed);
    } else {
      throw new SketchesArgumentException(
        "Corrupted: An UpdatableThetaSketch image must have SerVer = 3 and preLongs = 3");
    }
  }

  /**
   * Instantiates an on-heap UpdatableThetaSketch from a MemorySegment. This method assumes the
   * {@link org.apache.datasketches.common.Util#DEFAULT_UPDATE_SEED}.
   * @param srcSeg the given MemorySegment with a sketch image.
   * It must have a size of at least 24 bytes.
   * @return an UpdatableThetaSketch
   * @throws SketchesArgumentException if the provided MemorySegment
   * is invalid, corrupted, or incompatible with this sketch type.
   * Callers must treat this as a fatal error for that segment.
   */
  public static UpdatableThetaSketch heapify(final MemorySegment srcSeg) {
    return heapify(srcSeg, Util.DEFAULT_UPDATE_SEED);
  }

  /**
   * Instantiates an on-heap UpdatableThetaSketch from a MemorySegment.
   * @param srcSeg the given MemorySegment.
   * It must have a size of at least 24 bytes.
   * @param expectedSeed the seed used to validate the given MemorySegment image.
   * <a href="{@docRoot}/resources/dictionary.html#seed">See Update Hash Seed</a>.
   * @return an UpdatableThetaSketch
   * @throws SketchesArgumentException if the provided MemorySegment
   * is invalid, corrupted, or incompatible with this sketch type.
   * Callers must treat this as a fatal error for that segment.
   */
  public static UpdatableThetaSketch heapify(final MemorySegment srcSeg, final long expectedSeed) {
    Objects.requireNonNull(srcSeg, "Source MemorySegment must not be null");
    checkSegPreambleCap(srcSeg);
    final int familyID = extractFamilyID(srcSeg);
    if (familyID == Family.ALPHA.getID()) {
      return HeapAlphaSketch.heapifyInstance(srcSeg, expectedSeed);
    }
    return HeapQuickSelectSketch.heapifyInstance(srcSeg, expectedSeed);
  }

  //ThetaSketch interface

  @Override
  public CompactThetaSketch compact(final boolean dstOrdered, final MemorySegment dstWSeg) {
    return componentsToCompact(
        getThetaLong(),
        getRetainedEntries(true),
        getSeedHash(),
        isEmpty(),
        false, //is src compact
        false, //is src ordered
        dstOrdered,
        dstWSeg,
        getCache());
  }

  /**
   * Converts this sketch to an ordered <i>CompactThetaSketch</i> on the Java heap, reduced to no
   * more than <i>Nominal Entries</i> (or <i>k</i>) retained entries.
   *
   * <p>Equivalent to {@link #compactTrimmed(boolean, MemorySegment) compactTrimmed(true, null)}.
   * See that method for the accuracy this gives up; trimming is lossy and is never required for
   * correctness.</p>
   *
   * @return this sketch as an ordered <i>CompactThetaSketch</i> of at most <i>k</i> entries.
   */
  public CompactThetaSketch compactTrimmed() {
    return compactTrimmed(true, null);
  }

  /**
   * Convert this sketch to a <i>CompactThetaSketch</i> reduced to no more than
   * <i>Nominal Entries</i> (or <i>k</i>) retained entries.
   *
   * <p>If this sketch retains more than <i>k</i> entries, <i>theta</i> is lowered to the
   * (<i>k</i> + 1)th smallest retained hash value and only the <i>k</i> values below it are
   * kept. Otherwise this is identical to {@link #compact(boolean, MemorySegment)}.
   * This sketch is never modified, so unlike {@link #rebuild()} this may also be called on a
   * read-only sketch.</p>
   *
   * <p>This produces the same result as {@link #rebuild()} followed by
   * {@link #compact(boolean, MemorySegment)}, without mutating this sketch or rebuilding its
   * hash table.</p>
   *
   * <p>The Alpha family does not support trimming and throws
   * <i>UnsupportedOperationException</i>. Alpha maintains theta by its own discipline and never
   * needs to be reduced to <i>k</i>. Every other member of this hierarchy is a QuickSelect
   * sketch and is supported, including the read-only and concurrent variants.</p>
   *
   * <p>Trimming is lossy and is never required for correctness. It discards retained entries,
   * and because the relative error scales with 1 / sqrt(retained), it always degrades accuracy
   * and widens the confidence bounds, whatever mode this sketch is in. Worst case, a sketch
   * grown to just under the rebuild threshold loses nearly half its entries. A sketch in exact
   * mode that retains more than <i>k</i> entries loses exactness as well: the result is returned
   * in estimation mode, so <i>getEstimate()</i> carries error where it would otherwise have
   * returned an exact count. Only call this if a bounded result size matters more than that
   * accuracy.</p>
   *
   * @param dstOrdered
   * <a href="{@docRoot}/resources/dictionary.html#dstOrdered">See Destination Ordered</a>
   * @param dstWSeg
   * <a href="{@docRoot}/resources/dictionary.html#dstSeg">See Destination MemorySegment</a>.
   * @return this sketch as a <i>CompactThetaSketch</i> of at most <i>k</i> entries.
   */
  public CompactThetaSketch compactTrimmed(final boolean dstOrdered, final MemorySegment dstWSeg) {
    if (getFamily() == Family.ALPHA) {
      throw new UnsupportedOperationException(
          "The Alpha family does not support trimming; it maintains theta by its own discipline "
          + "and never needs to be reduced to k.");
    }
    long thetaLong = getThetaLong();
    int curCount = getRetainedEntries(true);
    long[] hashArr = getCache();

    final int k = 1 << getLgNomLongs();
    if (curCount > k) {
      //Gather the valid entries, non-zero and below the current theta, into a dense array.
      //Copying is required in any case: this method must not modify the sketch, and select()
      //permutes whatever array it is given. This mirrors the C++ path, which likewise copies
      //the retained entries before selecting.
      final long[] validArr = new long[curCount];
      int n = 0;
      for (final long hash : hashArr) {
        if ((hash != 0L) && (hash < thetaLong) && (n < curCount)) { validArr[n++] = hash; }
      }
      //select() partitions validArr in place, which is safe: it is our own copy, never the
      //sketch's cache. Index k is 0-based, so this is the (k + 1)th smallest hash, the same
      //value the (k + 1) 1-based pivot yields in rebuild().
      thetaLong = select(validArr, 0, n - 1, k);
      final long[] trimmedArr = new long[k];
      int j = 0;
      for (int i = 0; i < n; i++) {
        final long hash = validArr[i];
        if ((hash < thetaLong) && (j < k)) { trimmedArr[j++] = hash; }
      }
      hashArr = (j == k) ? trimmedArr : java.util.Arrays.copyOf(trimmedArr, j);
      curCount = j;
    }
    return componentsToCompact(
        thetaLong,
        curCount,
        getSeedHash(),
        isEmpty(),
        false, //is src compact
        false, //is src ordered
        dstOrdered,
        dstWSeg,
        hashArr);
  }

  @Override
  public int getCompactBytes() {
    final int preLongs = getCompactPreambleLongs();
    final int dataLongs = getRetainedEntries(true);
    return (preLongs + dataLongs) << 3;
  }

  @Override
  int getCurrentDataLongs() {
    return 1 << getLgArrLongs();
  }

  @Override
  public boolean hasMemorySegment() {
    return this instanceof final DirectQuickSelectSketchR dqssr && dqssr.hasMemorySegment();
  }

  @Override
  public boolean isCompact() {
    return false;
  }

  @Override
  public boolean isOffHeap() {
    return this instanceof final DirectQuickSelectSketchR dqssr && dqssr.isOffHeap();
  }

  @Override
  public boolean isOrdered() {
    return false;
  }

  @Override
  public boolean isSameResource(final MemorySegment that) {
    return this instanceof final DirectQuickSelectSketchR dqssr && dqssr.isSameResource(that);
  }

  //UpdatableThetaSketch interface

  /**
   * Returns a new builder
   * @return a new builder
   */
  public static final UpdatableThetaSketchBuilder builder() {
    return new UpdatableThetaSketchBuilder();
  }

  /**
   * Returns the configured ResizeFactor
   * @return the configured ResizeFactor
   */
  public abstract ResizeFactor getResizeFactor();

  /**
   * Gets the configured sampling probability, <i>p</i>.
   * <a href="{@docRoot}/resources/dictionary.html#p">See Sampling Probability, <i>p</i></a>
   * @return the sampling probability, <i>p</i>
   */
  abstract float getP();

  /**
   * Gets the configured seed
   * @return the configured seed
   * @deprecated The update seed should not be visible outside of this sketch. Use {@link #getSeedHash()},
   * which identifies the seed without revealing it. This method will be removed in a future release.
   */
  @Deprecated
  public long getSeed() { return seed_; }

  /**
   * Resets this sketch back to a virgin empty state.
   */
  public abstract void reset();

  /**
   * Rebuilds the hash table to remove dirty values or to reduce the size
   * to nominal entries.
   * @return this sketch
   */
  public abstract UpdatableThetaSketch rebuild();

  /**
   * Present this sketch with a long.
   *
   * @param datum The given long datum.
   * @return
   * <a href="{@docRoot}/resources/dictionary.html#updateReturnState">See Update Return State</a>
   */
  public UpdateReturnState update(final long datum) {
    return update(UpdateHash.of(datum, seed_));
  }

  /**
   * Present this sketch with the given double (or float) datum.
   * The double will be converted to a long using Double.doubleToLongBits(datum),
   * which normalizes all NaN values to a single NaN representation.
   * Plus and minus zero will be normalized to plus zero.
   * The special floating-point values NaN and +/- Infinity are treated as distinct.
   *
   * @param datum The given double datum.
   * @return
   * <a href="{@docRoot}/resources/dictionary.html#updateReturnState">See Update Return State</a>
   */
  public UpdateReturnState update(final double datum) {
    return update(UpdateHash.of(datum, seed_));
  }

  /**
   * Present this sketch with the given String.
   * The string is converted to a byte array using UTF8 encoding.
   * If the string is null or empty no update attempt is made and the method returns.
   *
   * <p>Note: this will not produce the same output hash values as the {@link #update(char[])}
   * method and will generally be a little slower depending on the complexity of the UTF8 encoding.
   * </p>
   *
   * @param datum The given String.
   * @return
   * <a href="{@docRoot}/resources/dictionary.html#updateReturnState">See Update Return State</a>
   */
  public UpdateReturnState update(final String datum) {
    return update(UpdateHash.of(datum, seed_));
  }

  /**
   * Present this sketch with the given byte array.
   * If the byte array is null or empty no update attempt is made and the method returns.
   *
   * @param data The given byte array.
   * @return
   * <a href="{@docRoot}/resources/dictionary.html#updateReturnState">See Update Return State</a>
   */
  public UpdateReturnState update(final byte[] data) {
    return update(UpdateHash.of(data, seed_));
  }

  /**
   * Present this sketch with the given ByteBuffer
   * If the ByteBuffer is null or empty, no update attempt is made and the method returns.
   *
   * @param buffer the input ByteBuffer
   * @return
   * <a href="{@docRoot}/resources/dictionary.html#updateReturnState">See Update Return State</a>
   */
  public UpdateReturnState update(final ByteBuffer buffer) {
    return update(UpdateHash.of(buffer, seed_));
  }

  /**
   * Present this sketch with the given char array.
   * If the char array is null or empty no update attempt is made and the method returns.
   *
   * <p>Note: this will not produce the same output hash values as the {@link #update(String)}
   * method but will be a little faster as it avoids the complexity of the UTF8 encoding.</p>
   *
   * @param data The given char array.
   * @return
   * <a href="{@docRoot}/resources/dictionary.html#updateReturnState">See Update Return State</a>
   */
  public UpdateReturnState update(final char[] data) {
    return update(UpdateHash.of(data, seed_));
  }

  /**
   * Present this sketch with the given integer array.
   * If the integer array is null or empty no update attempt is made and the method returns.
   *
   * @param data The given int array.
   * @return
   * <a href="{@docRoot}/resources/dictionary.html#updateReturnState">See Update Return State</a>
   */
  public UpdateReturnState update(final int[] data) {
    return update(UpdateHash.of(data, seed_));
  }

  /**
   * Present this sketch with the given long array.
   * If the long array is null or empty no update attempt is made and the method returns.
   *
   * @param data The given long array.
   * @return
   * <a href="{@docRoot}/resources/dictionary.html#updateReturnState">See Update Return State</a>
   */
  public UpdateReturnState update(final long[] data) {
    return update(UpdateHash.of(data, seed_));
  }

  /**
   * Present this sketch with a precomputed update hash, as if updating with the item itself.
   * A null hash is ignored.
   *
   * @param hash the update hash, computed with this sketch's seed
   * @return
   * <a href="{@docRoot}/resources/dictionary.html#updateReturnState">See Update Return State</a>
   * @throws org.apache.datasketches.common.SketchesArgumentException if the hash was computed with a different seed
   */
  public UpdateReturnState update(final UpdateHash hash) {
    if (hash == null) { return RejectedNullOrEmpty; }
    hash.checkSeed(seed_);
    return hashUpdate(hash.h0() >>> 1);
  }

  //restricted methods

  /**
   * All potential updates converge here.
   *
   * <p>Don't ever call this unless you really know what you are doing!</p>
   *
   * @param hash the given input hash value.  A hash of zero or Long.MAX_VALUE is ignored.
   * A negative hash value will throw an exception.
   * @return <a href="{@docRoot}/resources/dictionary.html#updateReturnState">See Update Return State</a>
   */
  abstract UpdateReturnState hashUpdate(long hash);

  /**
   * Gets the Log base 2 of the current size of the internal cache
   * @return the Log base 2 of the current size of the internal cache
   */
  abstract int getLgArrLongs();

  /**
   * Gets the Log base 2 of the configured nominal entries
   * @return the Log base 2 of the configured nominal entries
   */
  public abstract int getLgNomLongs();

  /**
   * Returns true if the internal cache contains "dirty" values that are greater than or equal
   * to thetaLong.
   * @return true if the internal cache is dirty.
   */
  abstract boolean isDirty();

  /**
   * Returns true if numEntries (curCount) is greater than the hashTableThreshold.
   * @param numEntries the given number of entries (or current count).
   * @return true if numEntries (curCount) is greater than the hashTableThreshold.
   */
  abstract boolean isOutOfSpace(int numEntries);

  static void checkUnionAndQuickSelectFamily(final MemorySegment seg, final int preambleLongs, final int lgNomLongs) {

    //Check Family
    final int familyID = extractFamilyID(seg);                       //byte 2
    if (familyID == Family.UNION.getID()) {
      if (preambleLongs != Family.UNION.getMinPreLongs()) {
        throw new SketchesArgumentException(
            "Possible corruption: Invalid PreambleLongs value for UNION: " + preambleLongs);
      }
    }
    else if (familyID == Family.QUICKSELECT.getID()) {
      if (preambleLongs != Family.QUICKSELECT.getMinPreLongs()) {
        throw new SketchesArgumentException(
            "Possible corruption: Invalid PreambleLongs value for QUICKSELECT: " + preambleLongs);
      }
    } else {
      final Family family = Family.idToFamily(familyID);
      throw new SketchesArgumentException(
          "Possible corruption: Invalid Family: " + family.toString());
    }

    //Check lgNomLongs
    if (lgNomLongs < ThetaUtil.MIN_LG_NOM_LONGS) {
      throw new SketchesArgumentException(
          "Possible corruption: Current MemorySegment lgNomLongs < min required size: "
              + lgNomLongs + " < " + ThetaUtil.MIN_LG_NOM_LONGS);
    }
  }

  //The largest power of 2 that is a valid Java array length.
  private static final int MAX_ALPHA_LG_ARR_LONGS = 30;

  static void checkSegIntegrity(final MemorySegment srcSeg, final long expectedSeed, final int preambleLongs,
      final int lgNomLongs, final int lgArrLongs) {

    //Check SerVer
    final int serVer = extractSerVer(srcSeg);                           //byte 1
    if (serVer != SER_VER) {
      throw new SketchesArgumentException(
          "Possible corruption: Invalid Serialization Version: " + serVer);
    }

    //Check flags
    final int flags = extractFlags(srcSeg);                             //byte 5
    final int badFlagsMask = ORDERED_FLAG_MASK | COMPACT_FLAG_MASK | READ_ONLY_FLAG_MASK;
    if ((flags & badFlagsMask) > 0) {
      throw new SketchesArgumentException(
        "Possible corruption: Input srcSeg cannot be: compact, ordered, nor read-only");
    }

    //Check seed hashes
    final short seedHash = checkSegmentSeedHash(srcSeg, expectedSeed);              //byte 6,7
    Util.checkSeedHashes(seedHash, Util.computeSeedHash(expectedSeed));

    //Check lgNomLongs, lgArrLongs and curCount. The hash table grows to at most twice the nominal entries.
    //The exception is the Alpha sketch, where earlier versions could write a valid image with a larger table.
    final boolean isAlpha = extractFamilyID(srcSeg) == Family.ALPHA.getID();
    final int maxLgArrLongs = isAlpha ? MAX_ALPHA_LG_ARR_LONGS : lgNomLongs + 1;
    if ((lgNomLongs > ThetaUtil.MAX_LG_NOM_LONGS) || (lgArrLongs < 0) || (lgArrLongs > maxLgArrLongs)) {
      throw new SketchesArgumentException("Possible corruption: lgNomLongs: " + lgNomLongs
          + ", lgArrLongs: " + lgArrLongs);
    }
    final int curCount = extractCurCount(srcSeg);
    if ((curCount < 0) || (curCount > (1 << lgArrLongs))) {
      throw new SketchesArgumentException("Possible corruption: invalid curCount: " + curCount);
    }

    //Check seg capacity, computed in long arithmetic so that it cannot overflow
    final long curCapBytes = srcSeg.byteSize();
    final long minReqBytes = (8L << lgArrLongs) + ((long) preambleLongs << 3);
    if (curCapBytes < minReqBytes) {
      throw new SketchesArgumentException(
          "Possible corruption: Current MemorySegment size < min required size: "
              + curCapBytes + " < " + minReqBytes);
    }
    //check Theta, p
    final float p = extractP(srcSeg);                                   //bytes 12-15
    final long thetaLong = checkThetaLong(extractThetaLong(srcSeg));    //bytes 16-23
    //if (lgArrLongs <= lgNomLongs) the sketch is still resizing, thus theta cannot be less than its starting value.
    if ((lgArrLongs <= lgNomLongs) && ((p > 1.0f) || (thetaLong < ThetaUtil.startingThetaLong(p)))) {
      throw new SketchesArgumentException(
        "Possible corruption: Theta cannot be < p and lgArrLongs <= lgNomLongs. "
            + lgArrLongs + " <= " + lgNomLongs + ", Theta: " + (thetaLong / LONG_MAX_VALUE_AS_DOUBLE) + ", p: " + p);
    }
  }

  /**
   * This checks to see if the MemorySegment RF factor was set correctly as early versions may not
   * have set it.
   * @param srcSeg the source MemorySegment
   * @param lgNomLongs the current lgNomLongs
   * @param lgArrLongs the current lgArrLongs
   * @return true if the the MemorySegment RF factor is incorrect and the caller can either
   * correct it or throw an error.
   */
  static boolean isResizeFactorIncorrect(final MemorySegment srcSeg, final int lgNomLongs,
      final int lgArrLongs) {
    final int lgT = lgNomLongs + 1;
    final int lgA = lgArrLongs;
    final int lgR = extractLgResizeFactor(srcSeg);
    if (lgR == 0) { return lgA != lgT; }
    return (lgT - lgA) % lgR != 0;
  }

}
