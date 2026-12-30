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

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED;
import static org.apache.datasketches.common.Util.checkBounds;
import static org.apache.datasketches.hll.PreambleUtil.HASH_SET_INT_ARR_START;
import static org.apache.datasketches.hll.PreambleUtil.HASH_SET_PREINTS;
import static org.apache.datasketches.hll.PreambleUtil.HLL_BYTE_ARR_START;
import static org.apache.datasketches.hll.PreambleUtil.HLL_PREINTS;
import static org.apache.datasketches.hll.PreambleUtil.LIST_INT_ARR_START;
import static org.apache.datasketches.hll.PreambleUtil.LIST_PREINTS;
import static org.apache.datasketches.hll.PreambleUtil.computeLgArr;
import static org.apache.datasketches.hll.PreambleUtil.extractAuxCount;
import static org.apache.datasketches.hll.PreambleUtil.extractCompactFlag;
import static org.apache.datasketches.hll.PreambleUtil.extractCurMin;
import static org.apache.datasketches.hll.PreambleUtil.extractCurMode;
import static org.apache.datasketches.hll.PreambleUtil.extractEmptyFlag;
import static org.apache.datasketches.hll.PreambleUtil.extractFamilyId;
import static org.apache.datasketches.hll.PreambleUtil.extractHashSetCount;
import static org.apache.datasketches.hll.PreambleUtil.extractInt;
import static org.apache.datasketches.hll.PreambleUtil.extractLgArr;
import static org.apache.datasketches.hll.PreambleUtil.extractLgK;
import static org.apache.datasketches.hll.PreambleUtil.extractListCount;
import static org.apache.datasketches.hll.PreambleUtil.extractNumAtCurMin;
import static org.apache.datasketches.hll.PreambleUtil.extractPreInts;
import static org.apache.datasketches.hll.PreambleUtil.extractRebuildCurMinNumKxQFlag;
import static org.apache.datasketches.hll.PreambleUtil.extractSerVer;
import static org.apache.datasketches.hll.PreambleUtil.extractTgtHllType;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;

import org.apache.datasketches.common.Family;
import org.apache.datasketches.common.SketchesArgumentException;
import org.apache.datasketches.common.SketchesReadOnlyException;

/**
 * @author Lee Rhodes
 * @author Kevin Lang
 */
final class HllUtil {
  static final int KEY_BITS_26 = 26;
  static final int VAL_BITS_6 = 6;
  static final int KEY_MASK_26 = (1 << KEY_BITS_26) - 1;
  static final int VAL_MASK_6 = (1 << VAL_BITS_6) - 1;
  static final int EMPTY = 0;
  static final int MIN_LOG_K = 4;
  static final int MAX_LOG_K = 21;

  static final double HLL_HIP_RSE_FACTOR = 0.8325546111576977; //sqrt(log(2.0))
  static final double HLL_NON_HIP_RSE_FACTOR = 1.0389617614136892; //sqrt((3.0 * log(2.0)) - 1.0)
  static final double COUPON_RSE_FACTOR = .409; //at transition point not the asymptote

  static final double COUPON_RSE = COUPON_RSE_FACTOR / (1 << 13);

  static final int LG_INIT_LIST_SIZE = 3;
  static final int LG_INIT_SET_SIZE = 5;
  static final int RESIZE_NUMER = 3;
  static final int RESIZE_DENOM = 4;

  static final int loNibbleMask = 0x0f;
  static final int hiNibbleMask = 0xf0;
  static final int AUX_TOKEN = 0xf;

  /**
   * Log2 table sizes for exceptions based on lgK from 0 to 26.
   * However, only lgK from 4 to 21 are used.
   */
  static final int[] LG_AUX_ARR_INTS = {
    0, 2, 2, 2, 2, 2, 2, 3, 3, 3,   //0 - 9
    4, 4, 5, 5, 6, 7, 8, 9, 10, 11, //10 - 19
    12, 13, 14, 15, 16, 17, 18      //20 - 26
  };

  //Checks
  static int checkLgK(final int lgK) {
    if ((lgK >= MIN_LOG_K) && (lgK <= MAX_LOG_K)) { return lgK; }
    throw new SketchesArgumentException(
      "Log K must be between 4 and 21, inclusive: " + lgK);
  }

  static void checkSegSize(final long minBytes, final long capBytes) {
    if (capBytes < minBytes) {
      throw new SketchesArgumentException(
          "Given MemorySegment is not large enough: " + capBytes);
    }
  }

  static void checkNumStdDev(final int numStdDev) {
    if ((numStdDev < 1) || (numStdDev > 3)) {
      throw new SketchesArgumentException(
          "NumStdDev may not be less than 1 or greater than 3.");
    }
  }

  static CurMode checkPreamble(final MemorySegment seg) {
    return checkPreamble(seg, true);
  }

  /**
   * Checks the preamble of an image.
   * @param seg the image
   * @param checkSetLimits true for an image from outside, which also checks its coupons and HLL_4 aux entries.
   * False only for the sketch's own segment while it is being promoted, when a coupon list or set is one
   * coupon past its limit.
   * @return the current mode of the image
   */
  static CurMode checkPreamble(final MemorySegment seg, final boolean checkSetLimits) {
    checkBounds(0, 8, seg.byteSize()); //need min 8 bytes
    final int preInts = extractPreInts(seg);
    checkBounds(0, (long)preInts * Integer.BYTES, seg.byteSize());
    final int serVer = extractSerVer(seg);
    final int famId = extractFamilyId(seg);
    final CurMode curMode = extractCurMode(seg);
    if (
      (famId != Family.HLL.getID())
      || (serVer != 1)
      || ((preInts != LIST_PREINTS) && (preInts != HASH_SET_PREINTS) && (preInts != HLL_PREINTS))
      || ((curMode == CurMode.LIST) && (preInts != LIST_PREINTS))
      || ((curMode == CurMode.SET) && (preInts != HASH_SET_PREINTS))
      || ((curMode == CurMode.HLL) && (preInts != HLL_PREINTS))
    ) {
      throw new SketchesArgumentException("Possible Corruption, Invalid Preamble:"
          + PreambleUtil.toString(seg));
    }
    checkSizes(seg, curMode, checkSetLimits);
    return curMode;
  }

  /**
   * Checks lgK and the sizes declared by the image.
   * LgK must be in the documented range. The coupon hash set and the auxiliary (exception) hash map
   * are never larger than K, and a coupon list never holds more than its initial capacity.
   * @param seg the image
   * @param curMode the current mode of the image
   * @param checkSetLimits if true, also check the coupons of a list or set image, the aux entries of an
   * HLL_4 image, and numAtCurMin against the registers of an HLL image
   */
  private static void checkSizes(final MemorySegment seg, final CurMode curMode,
      final boolean checkSetLimits) {
    final int lgK = extractLgK(seg);
    checkLgK(lgK);
    if (curMode == CurMode.LIST) {
      final int count = extractListCount(seg);
      if (count > (1 << LG_INIT_LIST_SIZE)) {
        throw new SketchesArgumentException("Possible Corruption: list count " + count);
      }
      if (checkSetLimits) {
        checkEmptyCount(seg, count);
        checkList(seg, count);
      }
    } else if (curMode == CurMode.SET) {
      final int count = extractHashSetCount(seg);
      final int lgArr = extractLgArr(seg);
      if ((count < 0) || (count > (1 << lgK)) || (lgArr > lgK)) {
        throw new SketchesArgumentException("Possible Corruption: set count " + count + ", lgArr " + lgArr);
      }
      if (checkSetLimits) {
        checkEmptyCount(seg, count);
        checkSet(seg, lgK, count, lgArr);
      }
    } else { //HLL
      final int auxCount = extractAuxCount(seg);
      final int lgArr = extractLgArr(seg);
      //The aux table grows when it is more than 3/4 full, thus to at most twice the number of registers.
      if ((auxCount < 0) || (auxCount > (1 << lgK)) || ((auxCount > 0) && (lgArr > (lgK + 1)))) {
        throw new SketchesArgumentException("Possible Corruption: aux count " + auxCount + ", lgArr " + lgArr);
      }
      final int numAtCurMin = extractNumAtCurMin(seg);
      if ((numAtCurMin < 0) || (numAtCurMin > (1 << lgK))) {
        throw new SketchesArgumentException("Possible Corruption: numAtCurMin " + numAtCurMin + " for lgK " + lgK);
      }
      if (checkSetLimits) {
        if (extractTgtHllType(seg) == TgtHllType.HLL_4) { checkHll4Aux(seg, lgK, auxCount); }
        checkNumAtCurMin(seg, lgK, numAtCurMin);
      }
    }
  }

  //A list or set image marked empty holds no coupons.
  private static void checkEmptyCount(final MemorySegment seg, final int count) {
    if (extractEmptyFlag(seg) && (count != 0)) {
      throw new SketchesArgumentException("Possible Corruption: empty flag set with count " + count);
    }
  }

  //A coupon holds a slot number and a value, and a sketch only stores coupons with a value of at least 1.
  //An empty slot of a table is 0, which also has no value.
  private static void checkCoupon(final int coupon) {
    if (getPairValue(coupon) == 0) {
      throw new SketchesArgumentException("Possible Corruption: coupon with no value: " + coupon);
    }
  }

  /**
   * Checks the coupons of a list image: each has a value and appears once.
   * A compact image has only the coupons. An updatable image has all the slots of the list, and the count must equal
   * the number of non-empty slots. Normally the coupons are at the front, but Java before 9.2.0 could write an
   * updatable image with empty slots between them.
   * @param seg the image
   * @param count the coupon count of the image, already checked to be at most 2^LG_INIT_LIST_SIZE
   */
  private static void checkList(final MemorySegment seg, final int count) {
    final boolean compact = extractCompactFlag(seg);
    final int slots = compact ? count : 1 << LG_INIT_LIST_SIZE;
    checkBounds(0, LIST_INT_ARR_START + ((long) slots << 2), seg.byteSize());
    int nonEmpty = 0;
    for (int i = 0; i < slots; i++) {
      final int coupon = extractInt(seg, LIST_INT_ARR_START + (i << 2));
      if (!compact && (coupon == EMPTY)) { continue; }
      nonEmpty++;
      checkCoupon(coupon);
      for (int j = 0; j < i; j++) {
        if (extractInt(seg, LIST_INT_ARR_START + (j << 2)) == coupon) {
          throw new SketchesArgumentException("Possible Corruption: duplicate coupon " + coupon);
        }
      }
    }
    if (nonEmpty != count) {
      throw new SketchesArgumentException("Possible Corruption: list count " + count + ", non-empty slots "
          + nonEmpty);
    }
  }

  /**
   * Checks a coupon hash set image against the limits a valid sketch keeps.
   * A sketch uses a hash set only when lgK is at least 8. The table starts at 2^LG_INIT_SET_SIZE
   * ints, grows up to 2^(lgK - 3) ints, and is never more than 3/4 full; the sketch is promoted to
   * HLL mode before that would be exceeded. In an updatable image the count must equal the number
   * of non-empty slots in the table.
   * @param seg the image
   * @param lgK the checked lgK of the image
   * @param count the coupon count of the image, already checked to be in [0, K]
   * @param lgArr the lgArr field of the image, already checked to be at most lgK
   */
  private static void checkSet(final MemorySegment seg, final int lgK, final int count, final int lgArr) {
    if (lgK < (LG_INIT_SET_SIZE + 3)) {
      throw new SketchesArgumentException("Possible Corruption: set mode with lgK " + lgK);
    }
    final int maxLgArr = lgK - 3;
    if (extractCompactFlag(seg)) {
      if ((RESIZE_DENOM * (long) count) > (RESIZE_NUMER * (1L << maxLgArr))) {
        throw new SketchesArgumentException("Possible Corruption: set count " + count + " for lgK " + lgK);
      }
      checkBounds(0, HASH_SET_INT_ARR_START + ((long) count << 2), seg.byteSize());
      final int[] coupons = new int[count];
      MemorySegment.copy(seg, JAVA_INT_UNALIGNED, HASH_SET_INT_ARR_START,
          coupons, 0, count);
      for (final int coupon : coupons) { checkCoupon(coupon); }
      checkDistinct(coupons, "coupon");
      return;
    }
    //updatable: early images may not have the lgArr field, then it is computed from the count
    final int effLgArr = (lgArr < LG_INIT_SET_SIZE) ? computeLgArr(seg, count, lgK) : lgArr;
    if ((effLgArr < LG_INIT_SET_SIZE) || (effLgArr > maxLgArr)
        || ((RESIZE_DENOM * (long) count) > (RESIZE_NUMER * (1L << effLgArr)))) {
      throw new SketchesArgumentException("Possible Corruption: set count " + count + ", lgArr " + effLgArr
          + " for lgK " + lgK);
    }
    final int arrInts = 1 << effLgArr;
    checkBounds(0, HASH_SET_INT_ARR_START + ((long) arrInts << 2), seg.byteSize());
    int nonEmpty = 0;
    for (int i = 0; i < arrInts; i++) {
      final int coupon = extractInt(seg, HASH_SET_INT_ARR_START + (i << 2));
      if (coupon == EMPTY) { continue; }
      nonEmpty++;
      checkCoupon(coupon);
      //each coupon must be where a lookup finds it, which also rules out duplicates
      if (findCoupon(seg, effLgArr, coupon) != i) {
        throw new SketchesArgumentException("Possible Corruption: misplaced or duplicate coupon " + coupon);
      }
    }
    if (nonEmpty != count) {
      throw new SketchesArgumentException("Possible Corruption: set count " + count + ", non-empty slots "
          + nonEmpty);
    }
  }

  //Returns the index of the given coupon in the hash table of an updatable set image, as
  //DirectCouponHashSet finds it, or -1 if the lookup reaches an empty slot first.
  private static int findCoupon(final MemorySegment seg, final int lgArr, final int coupon) {
    final int arrMask = (1 << lgArr) - 1;
    int probe = coupon & arrMask;
    final int loopIndex = probe;
    do {
      final int couponAtIndex = extractInt(seg, HASH_SET_INT_ARR_START + (probe << 2));
      if (couponAtIndex == EMPTY) { return -1; }
      if (couponAtIndex == coupon) { return probe; }
      final int stride = ((coupon & KEY_MASK_26) >>> lgArr) | 1;
      probe = (probe + stride) & arrMask;
    } while (probe != loopIndex);
    return -1;
  }

  //Sorts the given values and checks that no value appears twice.
  private static void checkDistinct(final int[] values, final String what) {
    Arrays.sort(values);
    for (int i = 1; i < values.length; i++) {
      if (values[i] == values[i - 1]) {
        throw new SketchesArgumentException("Possible Corruption: duplicate " + what + " " + values[i]);
      }
    }
  }

  /**
   * Checks that the aux entries of an HLL_4 image agree with its registers.
   * A register whose value does not fit in 4 bits holds AUX_TOKEN, and the aux map holds its value, which is at
   * least curMin + AUX_TOKEN. So each register that holds AUX_TOKEN has exactly one aux entry. In an updatable
   * image each entry must also be where a lookup finds it.
   *
   * <p>Normally there are no other entries, and the aux count is the number of registers that hold AUX_TOKEN.
   * A sketch updated in a MemorySegment by Java before 9.2.0 can have an aux count that is too large, and it can
   * keep entries of registers that no longer hold AUX_TOKEN. These entries are not used. If no register holds
   * AUX_TOKEN, a compact image of such a sketch can end before the entries, so then no entry is read.
   * @param seg the image
   * @param lgK the checked lgK of the image
   * @param auxCount the aux count of the image, already checked to be in [0, K]
   */
  private static void checkHll4Aux(final MemorySegment seg, final int lgK, final int auxCount) {
    final int configK = 1 << lgK;
    final int auxStart = HLL_BYTE_ARR_START + (configK >>> 1);
    checkBounds(0, auxStart, seg.byteSize());
    final int numTokens = countAuxTokens(seg, lgK);
    if (numTokens > auxCount) {
      throw new SketchesArgumentException("Possible Corruption: aux count " + auxCount + ", but "
          + numTokens + " registers refer to the aux map");
    }
    if (numTokens == 0) { return; }
    final boolean allowUnused = auxCount > numTokens;
    final int minValue = extractCurMin(seg) + AUX_TOKEN;
    final boolean compact = extractCompactFlag(seg);
    final int lgArr = extractLgArr(seg);
    final int arrInts = compact ? auxCount : 1 << lgArr;
    checkBounds(0, auxStart + ((long) arrInts << 2), seg.byteSize());
    final int[] slots = new int[numTokens];
    int n = 0;
    for (int i = 0; i < arrInts; i++) {
      final int pair = extractInt(seg, auxStart + (i << 2));
      if ((pair == EMPTY) && (!compact || allowUnused)) { continue; }
      final int slot = getPairLow26(pair);
      if (allowUnused && (slot < configK) && (getNibble(seg, slot) != AUX_TOKEN)) { continue; }
      if ((slot >= configK) || (getNibble(seg, slot) != AUX_TOKEN) || (getPairValue(pair) < minValue)) {
        throw new SketchesArgumentException("Possible Corruption: aux entry " + pairString(pair)
            + " does not match the registers");
      }
      if (!compact && (findAuxSlot(seg, auxStart, lgArr, slot) != i)) {
        throw new SketchesArgumentException("Possible Corruption: misplaced or duplicate aux entry "
            + pairString(pair));
      }
      if (n == numTokens) {
        throw new SketchesArgumentException("Possible Corruption: duplicate aux entry, more than " + numTokens
            + " entries that match the registers");
      }
      slots[n++] = slot;
    }
    if (n != numTokens) {
      throw new SketchesArgumentException("Possible Corruption: " + numTokens
          + " registers refer to the aux map, but it has " + n + " entries for them");
    }
    checkDistinct(slots, "aux entry for slot");
  }

  //Returns the number of registers of an HLL_4 image that hold AUX_TOKEN. Each has an entry in the aux map.
  static int countAuxTokens(final MemorySegment seg, final int lgK) {
    final int configK = 1 << lgK;
    int numTokens = 0;
    for (int slot = 0; slot < configK; slot++) {
      if (getNibble(seg, slot) == AUX_TOKEN) { numTokens++; }
    }
    return numTokens;
  }

  /**
   * Checks that numAtCurMin agrees with the registers of an HLL image.
   * In HLL_4, curMin is the smallest register value, so numAtCurMin is at least one. In HLL_6 and HLL_8, curMin
   * is normally 0 and numAtCurMin is the number of zero registers. A union result written by Java before 9.1.0
   * or by C++ 4.1.0 to 5.2.0 can have curMin above 0. Then no register is zero, and numAtCurMin isn't used and
   * may be out of date.
   * An HLL_8 image with the rebuild flag set is not checked, because these fields are recomputed before use.
   * @param seg the image
   * @param lgK the checked lgK of the image
   * @param numAtCurMin the numAtCurMin of the image
   */
  private static void checkNumAtCurMin(final MemorySegment seg, final int lgK, final int numAtCurMin) {
    final TgtHllType type = extractTgtHllType(seg);
    if ((type == TgtHllType.HLL_8) && extractRebuildCurMinNumKxQFlag(seg)) { return; }
    final int numZeros = countZeroRegisters(seg, type, 1 << lgK);
    final int curMin = extractCurMin(seg);
    final boolean valid = (type == TgtHllType.HLL_4)
        ? (numZeros == numAtCurMin) && (numZeros > 0)
        : numZeros == ((curMin == 0) ? numAtCurMin : 0);
    if (!valid) {
      throw new SketchesArgumentException("Possible Corruption: numAtCurMin " + numAtCurMin + ", curMin " + curMin
          + ", but " + numZeros + " stored registers are zero");
    }
  }

  //Returns the number of registers of an HLL image that are stored as zero. In HLL_4 these are the ones at curMin.
  private static int countZeroRegisters(final MemorySegment seg, final TgtHllType type, final int configK) {
    int numZeros = 0;
    if (type == TgtHllType.HLL_4) {
      for (int slot = 0; slot < configK; slot++) {
        if (getNibble(seg, slot) == 0) { numZeros++; }
      }
    } else if (type == TgtHllType.HLL_6) {
      checkBounds(0, HLL_BYTE_ARR_START + AbstractHllArray.hll6ArrBytes(extractLgK(seg)), seg.byteSize());
      for (int slot = 0; slot < configK; slot++) {
        if (DirectHll6Array.get6Bit(seg, HLL_BYTE_ARR_START, slot) == 0) { numZeros++; }
      }
    } else {
      checkBounds(0, HLL_BYTE_ARR_START + (long) configK, seg.byteSize());
      for (int slot = 0; slot < configK; slot++) {
        if (seg.get(JAVA_BYTE, HLL_BYTE_ARR_START + slot) == 0) { numZeros++; }
      }
    }
    return numZeros;
  }

  //Returns the 4-bit register of the given slot of an HLL_4 image.
  static int getNibble(final MemorySegment seg, final int slot) {
    final int theByte = seg.get(JAVA_BYTE, HLL_BYTE_ARR_START + (slot >>> 1));
    return ((slot & 1) == 0 ? theByte : theByte >>> 4) & loNibbleMask;
  }

  //Returns the index of the entry for the given slot in the aux table of an updatable HLL_4 image, as
  //DirectAuxHashMap finds it, or -1 if the lookup reaches an empty entry first.
  private static int findAuxSlot(final MemorySegment seg, final long auxStart, final int lgArr, final int slot) {
    final int arrMask = (1 << lgArr) - 1;
    int probe = slot & arrMask;
    final int loopIndex = probe;
    do {
      final int pair = extractInt(seg, auxStart + (probe << 2));
      if (pair == EMPTY) { return -1; }
      if (getPairLow26(pair) == slot) { return probe; }
      final int stride = (slot >>> lgArr) | 1;
      probe = (probe + stride) & arrMask;
    } while (probe != loopIndex);
    return -1;
  }

  //Exceptions
  static void noWriteAccess() {
    throw new SketchesReadOnlyException(
        "This sketch is compact or does not have write access to the underlying resource.");
  }

  //Used for thrown exceptions
  static String pairString(final int pair) {
    return "SlotNo: " + getPairLow26(pair) + ", Value: "
        + getPairValue(pair);
  }

  //Pairs
  static int pair(final int slotNo, final int value) {
    return (value << KEY_BITS_26) | (slotNo & KEY_MASK_26);
  }

  static int getPairLow26(final int coupon) {
    return coupon & KEY_MASK_26;
  }

  static int getPairValue(final int coupon) {
    return coupon >>> KEY_BITS_26;
  }

}
