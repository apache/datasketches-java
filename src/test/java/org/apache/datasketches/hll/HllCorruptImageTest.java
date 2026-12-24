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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import java.lang.foreign.MemorySegment;
import java.util.function.Function;

import org.apache.datasketches.common.AllocationTracker;
import org.apache.datasketches.common.ByteArrayUtil;
import org.apache.datasketches.common.SketchesArgumentException;
import org.testng.annotations.Test;

/**
 * Checks that corrupt HLL images are rejected without large allocations.
 */
public class HllCorruptImageTest {
  private static final int LG_K_BYTE = 3;
  private static final int LG_ARR_BYTE = 4;
  private static final int LIST_COUNT_BYTE = 6;
  private static final int HASH_SET_COUNT_INT = 8;
  private static final int NUM_AT_CUR_MIN_INT = 32;
  private static final int AUX_COUNT_INT = 36;
  private static final int SET_ARR_START = 12;

  private static HllSketch sketch(final TgtHllType type, final int n) {
    final HllSketch sk = new HllSketch(12, type);
    for (int i = 0; i < n; i++) { sk.update(i); }
    return sk;
  }

  private static void checkRejected(final byte[] bytes, final Function<MemorySegment, Object> deser) {
    final long allocated = AllocationTracker.allocatedBytes(() -> deser.apply(MemorySegment.ofArray(bytes)));
    assertTrue(allocated < (1 << 20), "allocated " + allocated);
    expectThrows(SketchesArgumentException.class, () -> deser.apply(MemorySegment.ofArray(bytes)));
  }

  private static void checkAllPaths(final byte[] bytes) {
    checkRejected(bytes, HllSketch::heapify);
    checkRejected(bytes, HllSketch::wrap);
    checkRejected(bytes, HllSketch::writableWrap);
    checkRejected(bytes, HllUnion::heapify);
  }

  @Test
  public void checkValidImagesStillWork() {
    for (final TgtHllType type : TgtHllType.values()) {
      for (final int n : new int[] {0, 5, 200, 10_000}) {
        final HllSketch sk = sketch(type, n);
        for (final byte[] b : new byte[][] {sk.toCompactByteArray(), sk.toUpdatableByteArray()}) {
          assertEquals(HllSketch.heapify(MemorySegment.ofArray(b)).getEstimate(), sk.getEstimate());
          assertEquals(HllSketch.wrap(MemorySegment.ofArray(b)).getEstimate(), sk.getEstimate());
        }
      }
    }
  }

  @Test
  public void checkHll8SlotAbove63() {
    final byte[] bytes = sketch(TgtHllType.HLL_8, 10_000).toUpdatableByteArray();
    assertEquals(HllSketch.heapify(bytes).getCurMode(), CurMode.HLL);
    bytes[bytes.length - 1] = 64; // bit 6 set; the 6-bit mask would read this as 0
    final SketchesArgumentException e = expectThrows(
        SketchesArgumentException.class, () -> HllSketch.heapify(bytes));
    assertTrue(e.getMessage().contains("HLL8 slot"));
    checkAllPaths(bytes);
  }

  @Test
  public void checkLgKTooLarge() {
    for (final TgtHllType type : TgtHllType.values()) {
      for (final int n : new int[] {5, 200, 10_000}) { //list, set and HLL modes
        final byte[] bytes = sketch(type, n).toUpdatableByteArray();
        bytes[LG_K_BYTE] = 30;
        checkAllPaths(bytes);
      }
    }
  }

  @Test
  public void checkListCount() {
    final byte[] bytes = sketch(TgtHllType.HLL_8, 5).toUpdatableByteArray();
    bytes[LIST_COUNT_BYTE] = (byte) 200;
    checkAllPaths(bytes);
  }

  @Test
  public void checkSetSizes() {
    final byte[] lgArr = sketch(TgtHllType.HLL_8, 200).toUpdatableByteArray();
    lgArr[LG_ARR_BYTE] = 28;
    checkAllPaths(lgArr);
    final byte[] count = sketch(TgtHllType.HLL_8, 200).toCompactByteArray();
    ByteArrayUtil.putIntLE(count, HASH_SET_COUNT_INT, 1 << 28);
    checkAllPaths(count);
  }

  @Test
  public void checkAuxSizes() {
    final byte[] bytes = sketch(TgtHllType.HLL_4, 10_000).toUpdatableByteArray();
    ByteArrayUtil.putIntLE(bytes, AUX_COUNT_INT, 1 << 28);
    checkAllPaths(bytes);
    final byte[] lgArr = sketch(TgtHllType.HLL_4, 10_000).toUpdatableByteArray();
    if (ByteArrayUtil.getIntLE(lgArr, AUX_COUNT_INT) == 0) { ByteArrayUtil.putIntLE(lgArr, AUX_COUNT_INT, 1); }
    lgArr[LG_ARR_BYTE] = 28;
    checkAllPaths(lgArr);
  }

  //lgK 12: the set table grows to at most 2^9 ints and holds at most 3/4 of that, 384 coupons
  private static final int MAX_SET_LG_ARR = 9;
  private static final int MAX_SET_COUNT = 384;

  private static byte[] setImage(final boolean compact) {
    final HllSketch sk = sketch(TgtHllType.HLL_8, 200);
    assertEquals(sk.getCurMode(), CurMode.SET);
    return compact ? sk.toCompactByteArray() : sk.toUpdatableByteArray();
  }

  @Test
  public void checkValidSetImagesAcrossLgK() {
    for (int lgK = 8; lgK <= 14; lgK++) {
      final int maxCount = (3 << (lgK - 3)) / 4;
      for (final int n : new int[] {9, maxCount / 2, maxCount}) {
        final HllSketch heap = new HllSketch(lgK, TgtHllType.HLL_8);
        final MemorySegment wseg = MemorySegment.ofArray(
            new byte[HllSketch.getMaxUpdatableSerializationBytes(lgK, TgtHllType.HLL_8)]);
        final HllSketch direct = new HllSketch(lgK, TgtHllType.HLL_8, wseg);
        for (int i = 0; i < n; i++) { heap.update(i); direct.update(i); }
        for (final HllSketch sk : new HllSketch[] {heap, direct}) {
          if (sk.getCurMode() != CurMode.SET) { continue; } //a few hash collisions can leave it a list
          for (final byte[] b : new byte[][] {sk.toCompactByteArray(), sk.toUpdatableByteArray()}) {
            assertEquals(HllSketch.heapify(MemorySegment.ofArray(b)).getEstimate(), sk.getEstimate());
            assertEquals(HllSketch.wrap(MemorySegment.ofArray(b)).getEstimate(), sk.getEstimate());
          }
          final byte[] upd = sk.toUpdatableByteArray();
          final byte[] full = new byte[HllSketch.getMaxUpdatableSerializationBytes(lgK, TgtHllType.HLL_8)];
          System.arraycopy(upd, 0, full, 0, upd.length);
          assertEquals(HllSketch.writableWrap(MemorySegment.ofArray(full)).getEstimate(), sk.getEstimate());
        }
      }
    }
  }

  @Test
  public void checkCompactSetCountAboveLimit() {
    final byte[] image = setImage(true);
    final byte[] bytes = new byte[image.length + (4 * MAX_SET_COUNT)]; //room for the declared coupons
    System.arraycopy(image, 0, bytes, 0, image.length);
    ByteArrayUtil.putIntLE(bytes, HASH_SET_COUNT_INT, MAX_SET_COUNT + 1);
    checkAllPaths(bytes);
  }

  @Test
  public void checkCompactSetTruncated() {
    final byte[] image = setImage(true);
    final byte[] bytes = new byte[image.length - 4];
    System.arraycopy(image, 0, bytes, 0, bytes.length);
    checkAllPaths(bytes);
  }

  @Test
  public void checkUpdatableSetLgArrRange() {
    for (final int lgArr : new int[] {MAX_SET_LG_ARR + 1, 12}) {
      final byte[] image = setImage(false);
      final byte[] bytes = new byte[image.length + (4 << lgArr)]; //room for the declared table
      System.arraycopy(image, 0, bytes, 0, image.length);
      bytes[LG_ARR_BYTE] = (byte) lgArr;
      checkAllPaths(bytes);
    }
  }

  @Test
  public void checkUpdatableSetCountMatchesSlots() {
    for (final int delta : new int[] {-1, 1, 100}) {
      final byte[] bytes = setImage(false);
      ByteArrayUtil.putIntLE(bytes, HASH_SET_COUNT_INT, ByteArrayUtil.getIntLE(bytes, HASH_SET_COUNT_INT) + delta);
      checkAllPaths(bytes);
    }
  }

  @Test
  public void checkUpdatableSetOverfull() {
    //every slot filled and the count to match: valid writers grow or promote long before this
    final byte[] bytes = setImage(false);
    final int arrInts = 1 << bytes[LG_ARR_BYTE];
    for (int i = 0; i < arrInts; i++) { ByteArrayUtil.putIntLE(bytes, SET_ARR_START + (4 * i), i + 1); }
    ByteArrayUtil.putIntLE(bytes, HASH_SET_COUNT_INT, arrInts);
    checkAllPaths(bytes);
  }

  @Test
  public void checkSetModeNeedsLgK8() {
    final HllSketch sk = new HllSketch(8, TgtHllType.HLL_8);
    for (int i = 0; i < 20; i++) { sk.update(i); }
    assertEquals(sk.getCurMode(), CurMode.SET); //table of 2^5 ints, the only size lgK 8 allows
    for (final boolean compact : new boolean[] {true, false}) {
      final byte[] bytes = compact ? sk.toCompactByteArray() : sk.toUpdatableByteArray();
      bytes[LG_K_BYTE] = 7;
      checkAllPaths(bytes);
    }
  }

  //Coupons, sets and HLL_4 aux entries

  private static final int FLAGS_BYTE = 5;
  private static final int EMPTY_FLAG_MASK = 4;
  private static final int LIST_ARR_START = 8;
  private static final int HLL_ARR_START = 40;

  //Checks that every read path rejects the image with a message that contains the given text. An updatable
  //image is also given to writableWrap in a segment large enough to hold the sketch at any size.
  private static void checkCorrupt(final byte[] bytes, final String msg) {
    final java.util.List<Function<MemorySegment, Object>> paths =
        java.util.List.of(HllSketch::heapify, HllSketch::wrap, HllUnion::heapify);
    for (final Function<MemorySegment, Object> path : paths) {
      final SketchesArgumentException e = expectThrows(SketchesArgumentException.class,
          () -> path.apply(MemorySegment.ofArray(bytes)));
      assertTrue(e.getMessage().contains(msg), e.getMessage());
    }
    if ((bytes[FLAGS_BYTE] & 8) == 0) { //updatable
      final byte[] full = new byte[HllSketch.getMaxUpdatableSerializationBytes(bytes[LG_K_BYTE],
          TgtHllType.fromOrdinal((bytes[7] >>> 2) & 3))];
      System.arraycopy(bytes, 0, full, 0, bytes.length);
      final SketchesArgumentException e = expectThrows(SketchesArgumentException.class,
          () -> HllSketch.writableWrap(MemorySegment.ofArray(full)));
      assertTrue(e.getMessage().contains(msg), e.getMessage());
    }
  }

  private static byte[] image(final HllSketch sk, final boolean compact) {
    return compact ? sk.toCompactByteArray() : sk.toUpdatableByteArray();
  }

  //Returns the byte offsets of the non-empty ints of a coupon table or aux table.
  private static int[] nonEmpty(final byte[] bytes, final int start, final int end) {
    return java.util.stream.IntStream.iterate(start, i -> i < end, i -> i + 4)
        .filter(i -> ByteArrayUtil.getIntLE(bytes, i) != 0).toArray();
  }

  @Test
  public void checkCouponsEmptyFlag() {
    for (final int n : new int[] {3, 200}) { //list and set
      for (final boolean compact : new boolean[] {true, false}) {
        final byte[] bytes = image(sketch(TgtHllType.HLL_8, n), compact);
        bytes[FLAGS_BYTE] |= EMPTY_FLAG_MASK;
        checkCorrupt(bytes, "empty flag");
      }
    }
  }

  @Test
  public void checkCouponWithNoValue() {
    for (final int n : new int[] {3, 200}) {
      for (final boolean compact : new boolean[] {true, false}) {
        final byte[] bytes = image(sketch(TgtHllType.HLL_8, n), compact);
        final int start = (n == 3) ? LIST_ARR_START : SET_ARR_START;
        final int off = nonEmpty(bytes, start, bytes.length)[0];
        ByteArrayUtil.putIntLE(bytes, off, ByteArrayUtil.getIntLE(bytes, off) & HllUtil.KEY_MASK_26);
        checkCorrupt(bytes, "no value");
      }
    }
  }

  @Test
  public void checkDuplicateCoupon() {
    for (final int n : new int[] {3, 200}) {
      for (final boolean compact : new boolean[] {true, false}) {
        final byte[] bytes = image(sketch(TgtHllType.HLL_8, n), compact);
        final int start = (n == 3) ? LIST_ARR_START : SET_ARR_START;
        final int[] offs = nonEmpty(bytes, start, bytes.length);
        ByteArrayUtil.putIntLE(bytes, offs[1], ByteArrayUtil.getIntLE(bytes, offs[0]));
        checkCorrupt(bytes, "duplicate");
      }
    }
  }

  @Test
  public void checkMisplacedSetCoupon() {
    //move a coupon to an empty slot of the table, where a lookup does not find it
    final byte[] bytes = setImage(false);
    final int off = nonEmpty(bytes, SET_ARR_START, bytes.length)[0];
    int empty = SET_ARR_START;
    while (ByteArrayUtil.getIntLE(bytes, empty) != 0) { empty += 4; }
    ByteArrayUtil.putIntLE(bytes, empty, ByteArrayUtil.getIntLE(bytes, off));
    ByteArrayUtil.putIntLE(bytes, off, 0);
    checkCorrupt(bytes, "misplaced");
  }

  //An HLL_4 sketch of lgK 12 with two registers whose values do not fit in 4 bits
  private static final int AUX_SLOT_A = 5;
  private static final int AUX_SLOT_B = 6;
  private static final int AUX_START = HLL_ARR_START + (1 << 11);

  private static HllSketch hll4WithAux() {
    final HllSketch sk = sketch(TgtHllType.HLL_4, 20_000);
    sk.couponUpdate(HllUtil.pair(AUX_SLOT_A, 40));
    sk.couponUpdate(HllUtil.pair(AUX_SLOT_B, 41));
    return sk;
  }

  private static void setNibble(final byte[] bytes, final int slot, final int value) {
    final int i = HLL_ARR_START + (slot >>> 1);
    bytes[i] = (byte) (((slot & 1) == 0) ? ((bytes[i] & 0xF0) | value) : ((bytes[i] & 0x0F) | (value << 4)));
  }

  private static int auxEntryOffset(final byte[] bytes, final int slot) {
    for (final int off : nonEmpty(bytes, AUX_START, bytes.length)) {
      if (HllUtil.getPairLow26(ByteArrayUtil.getIntLE(bytes, off)) == slot) { return off; }
    }
    throw new AssertionError("no aux entry for slot " + slot);
  }

  @Test
  public void checkValidHll4ImagesWithAux() {
    final HllSketch heap = hll4WithAux();
    final MemorySegment wseg = MemorySegment.ofArray(
        new byte[HllSketch.getMaxUpdatableSerializationBytes(12, TgtHllType.HLL_4)]);
    final HllSketch direct = new HllSketch(12, TgtHllType.HLL_4, wseg);
    for (int i = 0; i < 20_000; i++) { direct.update(i); }
    direct.couponUpdate(HllUtil.pair(AUX_SLOT_A, 40));
    direct.couponUpdate(HllUtil.pair(AUX_SLOT_B, 41));
    for (final HllSketch sk : new HllSketch[] {heap, direct}) {
      for (final boolean compact : new boolean[] {true, false}) {
        final byte[] bytes = image(sk, compact);
        assertTrue(ByteArrayUtil.getIntLE(bytes, AUX_COUNT_INT) >= 2);
        assertEquals(HllSketch.heapify(bytes).getEstimate(), sk.getEstimate());
        assertEquals(HllSketch.wrap(MemorySegment.ofArray(bytes)).getEstimate(), sk.getEstimate());
      }
    }
    //small lgK and many updates raise curMin and move registers in and out of the aux map
    for (int lgK = 4; lgK <= 10; lgK++) {
      final HllSketch sk = new HllSketch(lgK, TgtHllType.HLL_4);
      for (int i = 0; i < 1_000_000; i++) {
        sk.update(i);
        if ((i % 99_999) == 0) {
          for (final boolean compact : new boolean[] {true, false}) {
            assertEquals(HllSketch.heapify(image(sk, compact)).getEstimate(), sk.getEstimate());
          }
        }
      }
    }
  }

  @Test
  public void checkHll4TokenWithoutAuxEntry() {
    for (final boolean compact : new boolean[] {true, false}) {
      final byte[] bytes = image(hll4WithAux(), compact);
      setNibble(bytes, 10, HllUtil.AUX_TOKEN);
      checkCorrupt(bytes, "registers refer to the aux map");
    }
  }

  //Checks that every read path accepts an HLL_4 image with a larger aux count than it needs, and that what is
  //written from it is the same as from the given sketch.
  private static void checkUnusedAux(final byte[] bytes, final HllSketch expected) {
    final byte[] full = java.util.Arrays.copyOf(bytes,
        HllSketch.getMaxUpdatableSerializationBytes(bytes[LG_K_BYTE], TgtHllType.HLL_4));
    final java.util.List<HllSketch> sketches = new java.util.ArrayList<>(java.util.List.of(
        HllSketch.heapify(bytes), HllSketch.wrap(MemorySegment.ofArray(bytes))));
    if ((bytes[FLAGS_BYTE] & 8) == 0) { sketches.add(HllSketch.writableWrap(MemorySegment.ofArray(full))); }
    for (final HllSketch sk : sketches) {
      assertEquals(sk.getEstimate(), expected.getEstimate());
      assertEquals(sk.getCompositeEstimate(), expected.getCompositeEstimate());
      assertEquals(sk.toCompactByteArray().length, expected.toCompactByteArray().length);
      assertEquals(sk.toCompactByteArray().length, sk.getCompactSerializationBytes());
      assertEquals(sk.toUpdatableByteArray().length, sk.getUpdatableSerializationBytes());
      final int auxCount = ByteArrayUtil.getIntLE(expected.toCompactByteArray(), AUX_COUNT_INT);
      for (final boolean compact : new boolean[] {true, false}) {
        final byte[] out = image(sk, compact);
        assertEquals(ByteArrayUtil.getIntLE(out, AUX_COUNT_INT), auxCount);
        final HllSketch again = HllSketch.heapify(out);
        final PairIterator itr = again.iterator();
        final PairIterator expItr = expected.iterator();
        while (expItr.nextAll()) {
          assertTrue(itr.nextAll());
          assertEquals(itr.getValue(), expItr.getValue());
        }
      }
      final HllUnion union = new HllUnion(bytes[LG_K_BYTE]);
      union.update(sk);
      assertEquals(union.getCompositeEstimate(), expected.getCompositeEstimate());
    }
    if (sketches.size() == 3) { //the writable sketch can still be updated, also into the aux map
      final HllSketch direct = sketches.get(2);
      final HllSketch heap = expected.copy();
      for (int i = 0; i < 100_000; i++) {
        direct.update(-i);
        heap.update(-i);
      }
      assertEquals(direct.getEstimate(), heap.getEstimate());
      assertEquals(HllSketch.heapify(direct.toUpdatableByteArray()).getEstimate(), heap.getEstimate());
      assertEquals(HllSketch.heapify(direct.toCompactByteArray()).getEstimate(), heap.getEstimate());
    }
  }

  private static void addToAuxCount(final byte[] bytes, final int delta) {
    ByteArrayUtil.putIntLE(bytes, AUX_COUNT_INT, ByteArrayUtil.getIntLE(bytes, AUX_COUNT_INT) + delta);
  }

  @Test
  public void checkHll4UnusedAuxEntries() {
    //as written by a sketch updated in a MemorySegment by an earlier version
    final HllSketch sk = hll4WithAux();
    //only the count is too large
    byte[] bytes = image(sk, false);
    addToAuxCount(bytes, 3);
    checkUnusedAux(bytes, sk);
    bytes = image(sk, true);
    addToAuxCount(bytes, 3);
    checkUnusedAux(java.util.Arrays.copyOf(bytes, bytes.length + (3 << 2)), sk);
    //an entry of a register that does not need it
    bytes = image(sk, false);
    int empty = AUX_START;
    while (ByteArrayUtil.getIntLE(bytes, empty) != 0) { empty += 4; }
    addToAuxCount(bytes, 1);
    ByteArrayUtil.putIntLE(bytes, empty, HllUtil.pair(10, 15));
    checkUnusedAux(bytes, sk);
    bytes = image(sk, true);
    addToAuxCount(bytes, 1);
    final int end = bytes.length;
    bytes = java.util.Arrays.copyOf(bytes, end + 4);
    ByteArrayUtil.putIntLE(bytes, end, HllUtil.pair(10, 15));
    checkUnusedAux(bytes, sk);
  }

  @Test
  public void checkHll4UnusedAuxCountWithoutEntries() {
    //no register needs an entry, and the compact image ends after the registers
    final HllSketch sk = new HllSketch(12, TgtHllType.HLL_4);
    for (int i = 0; i < 600; i++) { sk.couponUpdate(HllUtil.pair(i, 1 + (i % 14))); }
    for (final boolean compact : new boolean[] {true, false}) {
      final byte[] bytes = image(sk, compact);
      assertEquals(ByteArrayUtil.getIntLE(bytes, AUX_COUNT_INT), 0);
      addToAuxCount(bytes, 2);
      checkUnusedAux(bytes, sk);
    }
  }

  @Test
  public void checkHll4UnusedAuxStillChecksTheOthers() {
    for (final boolean compact : new boolean[] {true, false}) {
      //the entry of slot A is replaced by one that is not used
      byte[] bytes = image(hll4WithAux(), compact);
      if (compact) { bytes = java.util.Arrays.copyOf(bytes, bytes.length + 4); }
      addToAuxCount(bytes, 1);
      final int off = auxEntryOffset(bytes, AUX_SLOT_A);
      final byte[] valid = bytes.clone();
      ByteArrayUtil.putIntLE(bytes, off, HllUtil.pair(10, 40));
      checkCorrupt(bytes, "registers refer to the aux map");
      bytes = valid.clone();
      ByteArrayUtil.putIntLE(bytes, off, HllUtil.pair(AUX_SLOT_A, 14));
      checkCorrupt(bytes, "does not match the registers");
      bytes = valid.clone();
      ByteArrayUtil.putIntLE(bytes, off, HllUtil.pair(AUX_SLOT_A + (1 << 12), 40));
      checkCorrupt(bytes, "does not match the registers");
      bytes = valid.clone();
      ByteArrayUtil.putIntLE(bytes, off, ByteArrayUtil.getIntLE(bytes, auxEntryOffset(bytes, AUX_SLOT_B)));
      checkCorrupt(bytes, "duplicate");
    }
  }

  @Test
  public void checkHll4AuxCount() {
    for (final boolean compact : new boolean[] {true, false}) {
      final byte[] bytes = image(hll4WithAux(), compact);
      ByteArrayUtil.putIntLE(bytes, AUX_COUNT_INT, ByteArrayUtil.getIntLE(bytes, AUX_COUNT_INT) - 1);
      checkCorrupt(bytes, "registers refer to the aux map");
    }
  }

  @Test
  public void checkHll4AuxValueTooSmall() {
    //the value of a register that holds the token is at least curMin + 15
    for (final boolean compact : new boolean[] {true, false}) {
      final byte[] bytes = image(hll4WithAux(), compact);
      final int off = auxEntryOffset(bytes, AUX_SLOT_A);
      ByteArrayUtil.putIntLE(bytes, off, HllUtil.pair(AUX_SLOT_A, 14));
      checkCorrupt(bytes, "does not match the registers");
    }
  }

  @Test
  public void checkHll4AuxEntryOtherSlot() {
    //the entry of slot A moved to slot 10, whose register does not hold the token
    for (final boolean compact : new boolean[] {true, false}) {
      final byte[] bytes = image(hll4WithAux(), compact);
      final int off = auxEntryOffset(bytes, AUX_SLOT_A);
      ByteArrayUtil.putIntLE(bytes, off, HllUtil.pair(10, 40));
      checkCorrupt(bytes, "does not match the registers");
    }
  }

  @Test
  public void checkHll4DuplicateAuxEntry() {
    //two entries for slot A and none for slot B: the counts agree
    for (final boolean compact : new boolean[] {true, false}) {
      final byte[] bytes = image(hll4WithAux(), compact);
      final int offB = auxEntryOffset(bytes, AUX_SLOT_B);
      ByteArrayUtil.putIntLE(bytes, offB, ByteArrayUtil.getIntLE(bytes, auxEntryOffset(bytes, AUX_SLOT_A)));
      checkCorrupt(bytes, "duplicate");
    }
  }

  @Test
  public void checkHll4MisplacedAuxEntry() {
    //move an entry of the updatable aux table to an empty position, where a lookup does not find it
    final byte[] bytes = image(hll4WithAux(), false);
    final int off = auxEntryOffset(bytes, AUX_SLOT_A);
    int empty = AUX_START;
    while (ByteArrayUtil.getIntLE(bytes, empty) != 0) { empty += 4; }
    ByteArrayUtil.putIntLE(bytes, empty, ByteArrayUtil.getIntLE(bytes, off));
    ByteArrayUtil.putIntLE(bytes, off, 0);
    checkCorrupt(bytes, "misplaced");
  }

  @Test
  public void checkHll4AuxSlotOutOfRange() {
    //slot A + K has the same low lgK bits as slot A
    for (final boolean compact : new boolean[] {true, false}) {
      final byte[] bytes = image(hll4WithAux(), compact);
      final int off = auxEntryOffset(bytes, AUX_SLOT_A);
      ByteArrayUtil.putIntLE(bytes, off, HllUtil.pair(AUX_SLOT_A + (1 << 12), 40));
      checkCorrupt(bytes, "does not match the registers");
    }
  }

  @Test
  public void checkNumAtCurMinRange() {
    for (final TgtHllType type : TgtHllType.values()) {
      for (final int n : new int[] {600, 200_000}) { //with and without zero registers
        for (final boolean compact : new boolean[] {true, false}) {
          for (final int num : new int[] {-1, Integer.MIN_VALUE, (1 << 12) + 1, Integer.MAX_VALUE}) {
            final byte[] bytes = image(sketch(type, n), compact);
            ByteArrayUtil.putIntLE(bytes, NUM_AT_CUR_MIN_INT, num);
            checkCorrupt(bytes, "numAtCurMin");
          }
        }
      }
    }
  }

  private static final int HIP_DOUBLE = 8;
  private static final int KXQ0_DOUBLE = 16;
  private static final int KXQ1_DOUBLE = 24;
  private static final int OOO_FLAG_MASK = 16;

  private static double getDouble(final byte[] bytes, final int off) {
    return Double.longBitsToDouble(ByteArrayUtil.getLongLE(bytes, off));
  }

  private static void putDouble(final byte[] bytes, final int off, final double value) {
    ByteArrayUtil.putLongLE(bytes, off, Double.doubleToRawLongBits(value));
  }

  @Test
  public void checkKxQMatchesRegisters() {
    for (final TgtHllType type : TgtHllType.values()) {
      for (final int n : new int[] {600, 200_000}) {
        for (final boolean compact : new boolean[] {true, false}) {
          final byte[] valid = image(sketch(type, n), compact);
          final double kxq0 = getDouble(valid, KXQ0_DOUBLE);
          for (final double bad : new double[] {Double.NaN, Double.POSITIVE_INFINITY, 0, -kxq0, kxq0 + 0.001}) {
            final byte[] bytes = valid.clone();
            putDouble(bytes, KXQ0_DOUBLE, bad);
            checkCorrupt(bytes, "does not match the registers");
          }
          final byte[] bytes = valid.clone();
          putDouble(bytes, KXQ1_DOUBLE, Double.NaN);
          checkCorrupt(bytes, "does not match the registers");
        }
      }
    }
  }

  @Test
  public void checkKxQPartsAreCorrected() {
    //as in a union result of an earlier version: the sum is right, but a register of 32 or more moved 1 from KxQ1
    //to KxQ0
    for (final TgtHllType type : TgtHllType.values()) {
      final HllSketch sk = sketch(type, 20_000);
      sk.couponUpdate(HllUtil.pair(AUX_SLOT_A, 40));
      final byte[] valid = image(sk, false);
      final byte[] bytes = java.util.Arrays.copyOf(valid,
          HllSketch.getMaxUpdatableSerializationBytes(12, type));
      final double kxq0 = getDouble(valid, KXQ0_DOUBLE);
      final double kxq1 = getDouble(valid, KXQ1_DOUBLE);
      putDouble(bytes, KXQ0_DOUBLE, kxq0 + 1);
      putDouble(bytes, KXQ1_DOUBLE, kxq1 - 1);
      final byte[] fromWrap = HllSketch.wrap(MemorySegment.ofArray(bytes)).toCompactByteArray();
      assertEquals(HllSketch.heapify(fromWrap).getEstimate(), sk.getEstimate());
      final byte[] fromHeapify = HllSketch.heapify(bytes).toUpdatableByteArray();
      HllSketch.writableWrap(MemorySegment.ofArray(bytes)); //corrects the parts in the segment
      for (final byte[] out : new byte[][] {fromHeapify, bytes}) {
        assertEquals(getDouble(out, KXQ0_DOUBLE), kxq0);
        assertEquals(getDouble(out, KXQ1_DOUBLE), kxq1);
      }
    }
  }

  @Test
  public void checkHipRange() {
    for (final TgtHllType type : TgtHllType.values()) {
      for (final int n : new int[] {600, 200_000}) {
        for (final boolean compact : new boolean[] {true, false}) {
          final HllSketch sk = sketch(type, n);
          final byte[] bytes = image(sk, compact);
          for (final double bad : new double[] {Double.NaN, Double.POSITIVE_INFINITY, 0, -5, 100, 1e300}) {
            putDouble(bytes, HIP_DOUBLE, bad);
            checkCorrupt(bytes, "HIP estimate");
          }
          //out of order: HIP is not used, and earlier versions can leave any value there
          bytes[FLAGS_BYTE] |= OOO_FLAG_MASK;
          putDouble(bytes, HIP_DOUBLE, Double.NaN);
          assertEquals(HllSketch.heapify(bytes).getEstimate(), sk.getCompositeEstimate());
          assertEquals(HllSketch.wrap(MemorySegment.ofArray(bytes)).getEstimate(), sk.getCompositeEstimate());
        }
      }
    }
  }

  @Test
  public void checkHipOfDownsampledUnion() {
    //The union keeps the HIP estimate of a source with a larger K. All registers of the source are updated, except
    //those that become register 0 of the result, so the HIP estimate is large and the KxQ of the result is above 1.
    final HllSketch src = new HllSketch(17, TgtHllType.HLL_8);
    for (int slot = 0; slot < (1 << 17); slot++) {
      if ((slot & 15) != 0) { src.couponUpdate(HllUtil.pair(slot, 1)); }
    }
    final HllUnion union = new HllUnion(4);
    union.update(src);
    for (final TgtHllType type : TgtHllType.values()) {
      final HllSketch result = union.getResult(type);
      assertEquals(result.getLgConfigK(), 4);
      assertEquals(result.getEstimate(), src.getEstimate());
      for (final boolean compact : new boolean[] {true, false}) {
        final byte[] bytes = image(result, compact);
        assertEquals(HllSketch.heapify(bytes).getEstimate(), src.getEstimate());
        assertEquals(HllSketch.wrap(MemorySegment.ofArray(bytes)).getEstimate(), src.getEstimate());
      }
    }
  }

  @Test
  public void checkKxQTolerance() {
    for (final TgtHllType type : TgtHllType.values()) {
      final HllSketch sk = sketch(type, 20_000);
      //without a register of 32 or more the sum is exact
      byte[] bytes = image(sk, true);
      putDouble(bytes, KXQ0_DOUBLE, getDouble(bytes, KXQ0_DOUBLE) + Math.pow(2, -31));
      checkCorrupt(bytes, "does not match the registers");
      //each register of 32 or more allows a difference of 2^-30
      sk.couponUpdate(HllUtil.pair(AUX_SLOT_A, 40));
      final byte[] valid = image(sk, true);
      bytes = valid.clone();
      putDouble(bytes, KXQ0_DOUBLE, getDouble(valid, KXQ0_DOUBLE) + Math.pow(2, -31));
      assertEquals(HllSketch.heapify(bytes).getEstimate(), sk.getEstimate());
      putDouble(bytes, KXQ0_DOUBLE, getDouble(valid, KXQ0_DOUBLE) + Math.pow(2, -29));
      checkCorrupt(bytes, "does not match the registers");
    }
  }

  @Test
  public void checkHll4RegisterValueRange() {
    //with curMin 60 a stored value of 3 is 63, the largest possible value, and 4 is above it
    for (final boolean compact : new boolean[] {true, false}) {
      final byte[] bytes = image(sketch(TgtHllType.HLL_4, 600), compact);
      for (int slot = 0; slot < (1 << 12); slot++) { setNibble(bytes, slot, slot & 3); }
      bytes[CUR_MIN_BYTE] = 60;
      ByteArrayUtil.putIntLE(bytes, NUM_AT_CUR_MIN_INT, 1 << 10);
      ByteArrayUtil.putIntLE(bytes, AUX_COUNT_INT, 0);
      bytes[FLAGS_BYTE] |= OOO_FLAG_MASK;
      putDouble(bytes, KXQ0_DOUBLE, 0);
      putDouble(bytes, KXQ1_DOUBLE, (1 << 10) * 1.875 * Math.pow(2, -60));
      assertTrue(HllSketch.heapify(bytes).getEstimate() > 0);
      setNibble(bytes, 3, 4);
      checkCorrupt(bytes, "register value 64");
    }
  }

  private static final int CUR_MIN_BYTE = 6;
  private static final int REBUILD_FLAG_MASK = 32;

  @Test
  public void checkNumAtCurMinMatchesRegisters() {
    for (final TgtHllType type : TgtHllType.values()) {
      for (final int n : new int[] {600, 200_000}) { //with and without zero registers
        for (final boolean compact : new boolean[] {true, false}) {
          final byte[] valid = image(sketch(type, n), compact);
          final int num = ByteArrayUtil.getIntLE(valid, NUM_AT_CUR_MIN_INT);
          for (final int bad : new int[] {0, num - 1, num + 1, 1 << 12}) {
            if ((bad == num) || (bad < 0)) { continue; }
            final byte[] bytes = valid.clone();
            ByteArrayUtil.putIntLE(bytes, NUM_AT_CUR_MIN_INT, bad);
            checkCorrupt(bytes, "stored registers are zero");
          }
        }
      }
    }
  }

  @Test
  public void checkHll4CurMinIsTheMinimum() {
    //every register raised by one: no register is at curMin
    final byte[] bytes = image(sketch(TgtHllType.HLL_4, 600), true);
    for (int slot = 0; slot < (1 << 12); slot++) { setNibble(bytes, slot, 1); }
    ByteArrayUtil.putIntLE(bytes, NUM_AT_CUR_MIN_INT, 0);
    ByteArrayUtil.putIntLE(bytes, AUX_COUNT_INT, 0);
    checkCorrupt(bytes, "stored registers are zero");
  }

  @Test
  public void checkCurMinAboveZeroInHll6AndHll8() {
    for (final TgtHllType type : new TgtHllType[] {TgtHllType.HLL_6, TgtHllType.HLL_8}) {
      //as a union result of an earlier version: no zero registers, and a numAtCurMin that is out of date
      final HllSketch sk = sketch(type, 200_000);
      final byte[] bytes = image(sk, false);
      bytes[CUR_MIN_BYTE] = 1;
      ByteArrayUtil.putIntLE(bytes, NUM_AT_CUR_MIN_INT, 7);
      assertEquals(HllSketch.heapify(bytes).getCompositeEstimate(), sk.getCompositeEstimate());
      assertEquals(HllSketch.wrap(MemorySegment.ofArray(bytes)).getCompositeEstimate(), sk.getCompositeEstimate());
      //with zero registers curMin must be 0
      final byte[] zeros = image(sketch(type, 600), false);
      zeros[CUR_MIN_BYTE] = 1;
      checkCorrupt(zeros, "stored registers are zero");
    }
  }

  @Test
  public void checkRebuildFlagSkipsNumAtCurMin() {
    //the fields of a flagged HLL_8 image are recomputed; HLL_4 and HLL_6 images are never recomputed
    for (final TgtHllType type : TgtHllType.values()) {
      final HllSketch sk = sketch(type, 600);
      final byte[] bytes = image(sk, false);
      bytes[FLAGS_BYTE] |= REBUILD_FLAG_MASK;
      ByteArrayUtil.putIntLE(bytes, NUM_AT_CUR_MIN_INT, 5);
      if (type == TgtHllType.HLL_8) {
        assertEquals(HllSketch.heapify(bytes).getCompositeEstimate(), sk.getCompositeEstimate());
      } else {
        checkCorrupt(bytes, "stored registers are zero");
      }
    }
  }
}
