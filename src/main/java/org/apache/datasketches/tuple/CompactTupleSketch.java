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

package org.apache.datasketches.tuple;

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_SHORT_UNALIGNED;
import static org.apache.datasketches.common.Util.checkBounds;
import static org.apache.datasketches.common.Util.checkSeedHashes;
import static org.apache.datasketches.common.Util.computeSeedHash;
import static org.apache.datasketches.tuple.PreambleUtil.COMPACT_FLAGS_BYTE;
import static org.apache.datasketches.tuple.PreambleUtil.COMPACT_SER_VER;
import static org.apache.datasketches.tuple.PreambleUtil.COMPACT_SER_VER_LEGACY;
import static org.apache.datasketches.tuple.PreambleUtil.COMPACT_SER_VER_WITH_CLASS_NAME;
import static org.apache.datasketches.tuple.PreambleUtil.FAMILY_BYTE;
import static org.apache.datasketches.tuple.PreambleUtil.LEGACY_FLAGS_BYTE;
import static org.apache.datasketches.tuple.PreambleUtil.PREAMBLE_LONGS_BYTE;
import static org.apache.datasketches.tuple.PreambleUtil.RETAINED_ENTRIES_INT;
import static org.apache.datasketches.tuple.PreambleUtil.SEED_HASH_SHORT;
import static org.apache.datasketches.tuple.PreambleUtil.SER_VER_BYTE;
import static org.apache.datasketches.tuple.PreambleUtil.SKETCH_TYPE_BYTE;
import static org.apache.datasketches.tuple.PreambleUtil.THETA_LONG;
import static org.apache.datasketches.thetacommon.HashOperations.count;

import java.lang.foreign.MemorySegment;
import java.lang.reflect.Array;

import org.apache.datasketches.common.ByteArrayUtil;
import org.apache.datasketches.common.Family;
import org.apache.datasketches.common.SketchesArgumentException;
import org.apache.datasketches.thetacommon.HashOperations;

/**
 * CompactTupleSketches are never created directly. They are created as a result of
 * the compact() method of an UpdatableTupleSketch or as a result of the getResult()
 * method of a set operation like TupleUnion, TupleIntersection or TupleAnotB.
 * CompactTupleSketch consists of a compact list (i.e. no intervening spaces) of hash values,
 * corresponding list of Summaries, and a value for theta. A CompactTupleSketch created by this
 * library is ordered: its entries are sorted by hash value, as in C++. One deserialized from an
 * unordered image, such as those written by earlier Java releases, keeps the order of that image.
 * CompactTupleSketch is read-only.
 *
 * @param <S> type of Summary
 */
public final class CompactTupleSketch<S extends Summary> extends TupleSketch<S> {
  private final long[] hashArr_;
  private S[] summaryArr_;
  private final boolean ordered_;

  private enum FlagsLegacy { IS_BIG_ENDIAN, IS_EMPTY, HAS_ENTRIES, IS_THETA_INCLUDED }

  private enum Flags { IS_RESERVED, IS_READ_ONLY, IS_EMPTY, IS_COMPACT, IS_ORDERED }

  /**
   * Create a CompactTupleSketch from correct components. The entries are sorted by hash value. If they are
   * not already sorted, the given arrays are not changed: sorted copies are used instead.
   * @param hashArr compacted hash array
   * @param summaryArr compacted summary array
   * @param thetaLong long value of theta
   * @param empty empty flag
   * @param seedHash the seed hash
   */
  CompactTupleSketch(final long[] hashArr, final S[] summaryArr, final long thetaLong, final boolean empty,
      final short seedHash) {
    super(thetaLong, empty, null, seedHash);
    super.thetaLong_ = thetaLong;
    super.empty_ = empty;
    if ((hashArr == null) || (summaryArr == null) || isSorted(hashArr)) { //callers pass both or neither
      hashArr_ = hashArr;
      summaryArr_ = summaryArr;
    } else {
      hashArr_ = hashArr.clone();
      summaryArr_ = summaryArr.clone();
      sortByHash(hashArr_, summaryArr_, hashArr_.clone(), summaryArr_.clone(), 0, hashArr_.length);
    }
    ordered_ = true;
  }

  private static boolean isSorted(final long[] hashArr) {
    for (int i = 1; i < hashArr.length; i++) {
      if (hashArr[i - 1] > hashArr[i]) { return false; }
    }
    return true;
  }

  // Sorts hashArr[lo, hi) and moves the summaries with their hashes: a merge sort, with tmpHash and
  // tmpSum as scratch space of the same length.
  private static <T> void sortByHash(final long[] hashArr, final T[] sumArr, final long[] tmpHash,
      final T[] tmpSum, final int lo, final int hi) {
    if ((hi - lo) <= 16) { //insertion sort
      for (int i = lo + 1; i < hi; i++) {
        final long h = hashArr[i];
        final T sm = sumArr[i];
        int j = i - 1;
        while ((j >= lo) && (hashArr[j] > h)) {
          hashArr[j + 1] = hashArr[j];
          sumArr[j + 1] = sumArr[j];
          j--;
        }
        hashArr[j + 1] = h;
        sumArr[j + 1] = sm;
      }
      return;
    }
    final int mid = (lo + hi) >>> 1;
    sortByHash(hashArr, sumArr, tmpHash, tmpSum, lo, mid);
    sortByHash(hashArr, sumArr, tmpHash, tmpSum, mid, hi);
    if (hashArr[mid - 1] <= hashArr[mid]) { return; } //already in order
    System.arraycopy(hashArr, lo, tmpHash, lo, hi - lo);
    System.arraycopy(sumArr, lo, tmpSum, lo, hi - lo);
    int i = lo;
    int j = mid;
    for (int k = lo; k < hi; k++) {
      if ((j >= hi) || ((i < mid) && (tmpHash[i] <= tmpHash[j]))) {
        hashArr[k] = tmpHash[i];
        sumArr[k] = tmpSum[i++];
      } else {
        hashArr[k] = tmpHash[j];
        sumArr[k] = tmpSum[j++];
      }
    }
  }

  /**
   * This is to create an instance of a CompactTupleSketch given a serialized form
   *
   * @param seg MemorySegment object with serialized CompactTupleSketch
   * @param deserializer the SummaryDeserializer
   * @param seed the update seed that the serialized sketch must have been created with
   */
  CompactTupleSketch(final MemorySegment seg, final SummaryDeserializer<S> deserializer, final long seed) {
    super(Long.MAX_VALUE, true, null, computeSeedHash(seed));
    final byte preambleLongs = seg.get(JAVA_BYTE, PREAMBLE_LONGS_BYTE);
    final byte version = seg.get(JAVA_BYTE, SER_VER_BYTE);
    final byte familyId = seg.get(JAVA_BYTE, FAMILY_BYTE);
    SerializerDeserializer.validateFamily(familyId, preambleLongs);
    if (version > COMPACT_SER_VER) {
      throw new SketchesArgumentException(
          "Unsupported serial version. Expected: " + COMPACT_SER_VER + " or lower, actual: " + version);
    }
    SerializerDeserializer
      .validateType(seg.get(JAVA_BYTE, SKETCH_TYPE_BYTE), SerializerDeserializer.SketchType.CompactTupleSketch);
    if (version <= COMPACT_SER_VER_LEGACY) { // legacy serial format, always written with the default seed
      final byte flags = seg.get(JAVA_BYTE, LEGACY_FLAGS_BYTE);
      int offset = LEGACY_FLAGS_BYTE + 1; // fields after the flags are packed
      empty_ = (flags & (1 << FlagsLegacy.IS_EMPTY.ordinal())) > 0;
      if (!empty_) { checkSeedHashes(seedHash_, Util.DEFAULT_SEED_HASH); }
      final boolean isThetaIncluded = (flags & (1 << FlagsLegacy.IS_THETA_INCLUDED.ordinal())) > 0;
      if (isThetaIncluded) {
        thetaLong_ = seg.get(JAVA_LONG_UNALIGNED, offset);
        offset += Long.BYTES;
      } else {
        thetaLong_ = Long.MAX_VALUE;
      }
      final boolean hasEntries = (flags & (1 << FlagsLegacy.HAS_ENTRIES.ordinal())) > 0;
      if (hasEntries) {
        int classNameLength = 0;
        if (version == COMPACT_SER_VER_WITH_CLASS_NAME) {
          classNameLength = seg.get(JAVA_BYTE, offset++);
        }
        checkBounds(offset, Integer.BYTES, seg.byteSize());
        final int count = seg.get(JAVA_INT_UNALIGNED, offset);
        offset += Integer.BYTES;
        if (version == COMPACT_SER_VER_WITH_CLASS_NAME) {
          offset += classNameLength;
        }
        checkCount(count, offset, seg);
        hashArr_ = new long[count];

        for (int i = 0; i < count; i++) {
          hashArr_[i] = seg.get(JAVA_LONG_UNALIGNED, offset);
          offset += Long.BYTES;
        }
        for (int i = 0; i < count; i++) {
          offset += readSummary(seg, offset, i, count, deserializer);
        }
      } else {
        hashArr_ = new long[0];
        summaryArr_ = null;
      }
      ordered_ = hashArr_.length <= 1; // the legacy format has no ordered flag
    } else { // current serial format
      checkBounds(0, (long) preambleLongs * Long.BYTES, seg.byteSize());
      final byte flags = seg.get(JAVA_BYTE, COMPACT_FLAGS_BYTE);
      final short seedHash = seg.get(JAVA_SHORT_UNALIGNED, SEED_HASH_SHORT);
      empty_ = (flags & (1 << Flags.IS_EMPTY.ordinal())) > 0;
      if (empty_) {
        checkEmptyPre0(seg.get(JAVA_LONG_UNALIGNED, 0)); // the seed hash of an empty image is ignored
      } else {
        checkSeedHashes(seedHash_, seedHash);
      }
      thetaLong_ = Long.MAX_VALUE;
      int count = 0;
      if (!empty_) {
        if (preambleLongs == 1) {
          count = 1;
        } else {
          count = seg.get(JAVA_INT_UNALIGNED, RETAINED_ENTRIES_INT);
          if (preambleLongs > 2) {
            thetaLong_ = seg.get(JAVA_LONG_UNALIGNED, THETA_LONG);
          }
        }
      }
      int offset = preambleLongs * Long.BYTES; // the entries start after the preamble
      checkCount(count, offset, seg);
      hashArr_ = new long[count];

      for (int i = 0; i < count; i++) {
        hashArr_[i] = seg.get(JAVA_LONG_UNALIGNED, offset);
        offset += Long.BYTES;
        offset += readSummary(seg, offset, i, count, deserializer);
      }
      ordered_ = (count <= 1) || ((flags & (1 << Flags.IS_ORDERED.ordinal())) > 0);
    }
    if (thetaLong_ <= 0) {
      throw new SketchesArgumentException("Possible corruption: theta must be greater than 0, thetaLong: "
          + thetaLong_);
    }
    HashOperations.checkCompactHashes(hashArr_, hashArr_.length, thetaLong_, ordered_);
  }

  // The MASK selects which bits of the first 8 bytes of an empty image are examined.
  // The TEST gives the required values of the examined bits; it lies within the MASK.
  //
  // An empty image must have
  //  bytes: PreLongs=1, SerVer=3, Family=TUPLE(9), SketchType=CompactTupleSketch(1), byte 4 = 0 (unused);
  //  flags: read-only, empty, compact set; reserved bits 0, 5, 6, 7 clear.
  // The ordered flag is ignored: older Java writers omit it, C++ and Go set it.
  // The seed hash bytes are ignored: they may be 0 or the seed hash, depending on the writer.
  // Every Java (since 3.1.0), C++ and Go writer of this serial version writes empty images in this form.
  static final long EMPTY_SKETCH_MASK = 0X00_00_EF_FF_FF_FF_FF_FFL;
  static final long EMPTY_SKETCH_TEST = 0X00_00_0E_00_01_09_03_01L;

  private static void checkEmptyPre0(final long pre0) {
    if ((pre0 & EMPTY_SKETCH_MASK) != EMPTY_SKETCH_TEST) {
      throw new SketchesArgumentException("Possible corruption: an empty CompactTupleSketch image must have "
          + "masked Pre0 " + Long.toHexString(EMPTY_SKETCH_TEST) + ", found: "
          + Long.toHexString(pre0 & EMPTY_SKETCH_MASK));
    }
  }

  /**
   * Checks the retained entries count read from an image. Each entry is at least an 8-byte hash,
   * so the remaining bytes of the image bound the count.
   * @param count the retained entries count
   * @param offset the offset of the first entry
   * @param seg the image
   */
  private static void checkCount(final int count, final int offset, final MemorySegment seg) {
    if ((count < 0) || (((long) count * Long.BYTES) > (seg.byteSize() - offset))) {
      throw new SketchesArgumentException("Possible corruption: invalid retained entries count: " + count);
    }
  }

  @SuppressWarnings({"unchecked"})
  private int readSummary(final MemorySegment seg, final int offset, final int i, final int count,
      final SummaryDeserializer<S> deserializer) {
    final MemorySegment segRegion = seg.asSlice(offset, seg.byteSize() - offset);
    final DeserializeResult<S> result = deserializer.heapifySummary(segRegion);
    final S summary = result.getObject();
    final Class<S> summaryType = (Class<S>) result.getObject().getClass();
    if (summaryArr_ == null) {
      summaryArr_ = (S[]) Array.newInstance(summaryType, count);
    }
    summaryArr_[i] = summary;
    return result.getSize();
  }

  @Override
  public CompactTupleSketch<S> compact() {
    return this;
  }

  /**
   * Returns true if the entries are sorted by hash value. A sketch with no more than one entry is ordered.
   * @return true if the entries are sorted by hash value
   */
  boolean isOrdered() {
    return ordered_;
  }

  long[] getHashArr() {
    return hashArr_;
  }

  S[] getSummaryArr() {
    return summaryArr_;
  }

  @Override
  public int getRetainedEntries() {
    return hashArr_ == null ? 0 : hashArr_.length;
  }

  @Override
  public int getCountLessThanThetaLong(final long thetaLong) {
    return count(hashArr_, thetaLong);
  }

  // Layout of first 8 bytes:
  // Long || Start Byte Adr:
  // Adr:
  //      ||    7   |    6   |    5   |    4   |    3   |    2   |    1   |     0              |
  //  0   ||    seed hash    |  Flags | unused | SkType | FamID  | SerVer |  Preamble_Longs    |
  @Override
  public byte[] toByteArray() {
  final int count = getRetainedEntries();
    final boolean isSingleItem = (count == 1) && !isEstimationMode();
    final int preambleLongs = isEmpty() || isSingleItem ? 1 : isEstimationMode() ? 3 : 2;

    int summariesSizeBytes = 0;
    final byte[][] summariesBytes = new byte[count][];
    if (count > 0) {
      for (int i = 0; i < count; i++) {
        summariesBytes[i] = summaryArr_[i].toByteArray();
        summariesSizeBytes += summariesBytes[i].length;
      }
    }

    final int sizeBytes = (Long.BYTES * preambleLongs) + (Long.BYTES * count) + summariesSizeBytes;
    final byte[] bytes = new byte[sizeBytes];
    bytes[PREAMBLE_LONGS_BYTE] = (byte) preambleLongs;
    bytes[SER_VER_BYTE] = COMPACT_SER_VER;
    bytes[FAMILY_BYTE] = (byte) Family.TUPLE.getID();
    bytes[SKETCH_TYPE_BYTE] = (byte) SerializerDeserializer.SketchType.CompactTupleSketch.ordinal();
    bytes[COMPACT_FLAGS_BYTE] = (byte) (
        (1 << Flags.IS_COMPACT.ordinal())
      | (1 << Flags.IS_READ_ONLY.ordinal())
      | (isEmpty() ? 1 << Flags.IS_EMPTY.ordinal() : 0)
      | (ordered_ ? 1 << Flags.IS_ORDERED.ordinal() : 0)
    );
    // an empty image carries zero, as in theta
    ByteArrayUtil.putShortLE(bytes, SEED_HASH_SHORT, isEmpty() ? 0 : seedHash_);
    if (!isEmpty()) {
      if (!isSingleItem) {
        ByteArrayUtil.putIntLE(bytes, RETAINED_ENTRIES_INT, count);
        if (isEstimationMode()) {
          ByteArrayUtil.putLongLE(bytes, THETA_LONG, thetaLong_);
        }
      }
    }
    int offset = preambleLongs * Long.BYTES; // the entries start after the preamble
    for (int i = 0; i < count; i++) {
      ByteArrayUtil.putLongLE(bytes, offset, hashArr_[i]);
      offset += Long.BYTES;
      System.arraycopy(summariesBytes[i], 0, bytes, offset, summariesBytes[i].length);
      offset += summariesBytes[i].length;
    }
    return bytes;
  }

  @Override
  public TupleSketchIterator<S> iterator() {
    return new TupleSketchIterator<>(hashArr_, summaryArr_);
  }

}
