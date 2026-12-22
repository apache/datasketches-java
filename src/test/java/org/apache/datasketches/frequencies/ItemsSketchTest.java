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

package org.apache.datasketches.frequencies;

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static org.apache.datasketches.frequencies.PreambleUtil.FAMILY_BYTE;
import static org.apache.datasketches.frequencies.PreambleUtil.FLAGS_BYTE;
import static org.apache.datasketches.frequencies.PreambleUtil.PREAMBLE_LONGS_BYTE;
import static org.apache.datasketches.frequencies.PreambleUtil.SER_VER_BYTE;
import static org.apache.datasketches.frequencies.PreambleUtil.STREAMLENGTH_LONG;
import static org.apache.datasketches.frequencies.Util.LG_MIN_MAP_SIZE;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;

import java.lang.foreign.MemorySegment;

import org.apache.datasketches.common.ArrayOfBooleansSerDe;
import org.apache.datasketches.common.ArrayOfLongsSerDe;
import org.apache.datasketches.common.ArrayOfStringsSerDe;
import org.apache.datasketches.common.ArrayOfUtf16StringsSerDe;
import org.apache.datasketches.common.SketchesArgumentException;
import org.apache.datasketches.frequencies.FrequentItemsSketch.Row;
import org.testng.Assert;
import org.testng.annotations.Test;

public class ItemsSketchTest {

  @Test
  public void serializedSize() {
    final ArrayOfStringsSerDe strings = new ArrayOfStringsSerDe();
    final ArrayOfUtf16StringsSerDe utf16 = new ArrayOfUtf16StringsSerDe();
    final ArrayOfBooleansSerDe booleans = new ArrayOfBooleansSerDe();
    final FrequentItemsSketch<String> sketch = new FrequentItemsSketch<>(16);
    final FrequentItemsSketch<Boolean> bits = new FrequentItemsSketch<>(16);
    for (int i = 0; i < 200; i++) {
      assertEquals(sketch.getSerializedSizeBytes(strings), sketch.toByteArray(strings).length);
      assertEquals(sketch.getSerializedSizeBytes(utf16), sketch.toByteArray(utf16).length);
      assertEquals(bits.getSerializedSizeBytes(booleans), bits.toByteArray(booleans).length);
      sketch.update("item é " + (i * i));
      bits.update((i % 3) == 0);
    }
  }

  @Test
  public void empty() {
    final FrequentItemsSketch<String> sketch = new FrequentItemsSketch<>(1 << LG_MIN_MAP_SIZE);
    Assert.assertTrue(sketch.isEmpty());
    Assert.assertEquals(sketch.getNumActiveItems(), 0);
    Assert.assertEquals(sketch.getStreamLength(), 0);
    Assert.assertEquals(sketch.getLowerBound("a"), 0);
    Assert.assertEquals(sketch.getUpperBound("a"), 0);
  }

  @Test
  public void nullInput() {
    final FrequentItemsSketch<String> sketch = new FrequentItemsSketch<>(1 << LG_MIN_MAP_SIZE);
    sketch.update(null);
    Assert.assertTrue(sketch.isEmpty());
    Assert.assertEquals(sketch.getNumActiveItems(), 0);
    Assert.assertEquals(sketch.getStreamLength(), 0);
    Assert.assertEquals(sketch.getLowerBound(null), 0);
    Assert.assertEquals(sketch.getUpperBound(null), 0);
  }

  @Test
  public void oneItem() {
    final FrequentItemsSketch<String> sketch = new FrequentItemsSketch<>(1 << LG_MIN_MAP_SIZE);
    sketch.update("a");
    Assert.assertFalse(sketch.isEmpty());
    Assert.assertEquals(sketch.getNumActiveItems(), 1);
    Assert.assertEquals(sketch.getStreamLength(), 1);
    Assert.assertEquals(sketch.getEstimate("a"), 1);
    Assert.assertEquals(sketch.getLowerBound("a"), 1);
  }

  @Test
  public void severalItems() {
    final FrequentItemsSketch<String> sketch = new FrequentItemsSketch<>(1 << LG_MIN_MAP_SIZE);
    sketch.update("a");
    sketch.update("b");
    sketch.update("c");
    sketch.update("d");
    sketch.update("b");
    sketch.update("c");
    sketch.update("b");
    Assert.assertFalse(sketch.isEmpty());
    Assert.assertEquals(sketch.getNumActiveItems(), 4);
    Assert.assertEquals(sketch.getStreamLength(), 7);
    Assert.assertEquals(sketch.getEstimate("a"), 1);
    Assert.assertEquals(sketch.getEstimate("b"), 3);
    Assert.assertEquals(sketch.getEstimate("c"), 2);
    Assert.assertEquals(sketch.getEstimate("d"), 1);

    FrequentItemsSketch.Row<String>[] items = sketch.getFrequentItems(ErrorType.NO_FALSE_POSITIVES);
    Assert.assertEquals(items.length, 4);

    // Threshold is exclusive: b (count 3) is above 2, c (count 2) is not.
    items = sketch.getFrequentItems(2, ErrorType.NO_FALSE_POSITIVES);
    Assert.assertEquals(items.length, 1);
    Assert.assertEquals(items[0].getItem(), "b");

    sketch.reset();
    Assert.assertTrue(sketch.isEmpty());
    Assert.assertEquals(sketch.getNumActiveItems(), 0);
    Assert.assertEquals(sketch.getStreamLength(), 0);
  }

  @Test
  public void estimationMode() {
    final FrequentItemsSketch<Integer> sketch = new FrequentItemsSketch<>(1 << LG_MIN_MAP_SIZE);
    sketch.update(1, 10);
    sketch.update(2);
    sketch.update(3);
    sketch.update(4);
    sketch.update(5);
    sketch.update(6);
    sketch.update(7, 15);
    sketch.update(8);
    sketch.update(9);
    sketch.update(10);
    sketch.update(11);
    sketch.update(12);

    Assert.assertFalse(sketch.isEmpty());
    Assert.assertEquals(sketch.getStreamLength(), 35);

    {
      final FrequentItemsSketch.Row<Integer>[] items =
          sketch.getFrequentItems(ErrorType.NO_FALSE_POSITIVES);
      Assert.assertEquals(items.length, 2);
      // only 2 items (1 and 7) should have counts more than 1
      int count = 0;
      for (final FrequentItemsSketch.Row<Integer> item: items) {
        if (item.getLowerBound() > 1) {
          count++;
        }
      }
      Assert.assertEquals(count, 2);
    }

    {
      final FrequentItemsSketch.Row<Integer>[] items =
          sketch.getFrequentItems(ErrorType.NO_FALSE_NEGATIVES);
      Assert.assertTrue(items.length >= 2);
      // only 2 items (1 and 7) should have counts more than 1
      int count = 0;
      for (final FrequentItemsSketch.Row<Integer> item: items) {
        if (item.getLowerBound() > 5) {
          count++;
        }
      }
      Assert.assertEquals(count, 2);
    }
  }

  @Test
  public void serializeStringDeserializeEmpty() {
    final FrequentItemsSketch<String> sketch1 = new FrequentItemsSketch<>(1 << LG_MIN_MAP_SIZE);
    final byte[] bytes = sketch1.toByteArray(new ArrayOfStringsSerDe());
    final FrequentItemsSketch<String> sketch2 =
        FrequentItemsSketch.getInstance(MemorySegment.ofArray(bytes), new ArrayOfStringsSerDe());
    Assert.assertTrue(sketch2.isEmpty());
    Assert.assertEquals(sketch2.getNumActiveItems(), 0);
    Assert.assertEquals(sketch2.getStreamLength(), 0);
  }

  @Test
  public void serializeDeserializeUft8Strings() {
    final FrequentItemsSketch<String> sketch1 = new FrequentItemsSketch<>(1 << LG_MIN_MAP_SIZE);
    sketch1.update("aaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    sketch1.update("bbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
    sketch1.update("ccccccccccccccccccccccccccccc");
    sketch1.update("ddddddddddddddddddddddddddddd");

    final byte[] bytes = sketch1.toByteArray(new ArrayOfStringsSerDe());
    final FrequentItemsSketch<String> sketch2 =
        FrequentItemsSketch.getInstance(MemorySegment.ofArray(bytes), new ArrayOfStringsSerDe());
    sketch2.update("bbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
    sketch2.update("ccccccccccccccccccccccccccccc");
    sketch2.update("bbbbbbbbbbbbbbbbbbbbbbbbbbbbb");

    Assert.assertFalse(sketch2.isEmpty());
    Assert.assertEquals(sketch2.getNumActiveItems(), 4);
    Assert.assertEquals(sketch2.getStreamLength(), 7);
    Assert.assertEquals(sketch2.getEstimate("aaaaaaaaaaaaaaaaaaaaaaaaaaaaa"), 1);
    Assert.assertEquals(sketch2.getEstimate("bbbbbbbbbbbbbbbbbbbbbbbbbbbbb"), 3);
    Assert.assertEquals(sketch2.getEstimate("ccccccccccccccccccccccccccccc"), 2);
    Assert.assertEquals(sketch2.getEstimate("ddddddddddddddddddddddddddddd"), 1);
  }

  @Test
  public void serializeDeserializeUtf16Strings() {
    final FrequentItemsSketch<String> sketch1 = new FrequentItemsSketch<>(1 << LG_MIN_MAP_SIZE);
    sketch1.update("aaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    sketch1.update("bbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
    sketch1.update("ccccccccccccccccccccccccccccc");
    sketch1.update("ddddddddddddddddddddddddddddd");

    final byte[] bytes = sketch1.toByteArray(new ArrayOfUtf16StringsSerDe());
    final FrequentItemsSketch<String> sketch2 =
        FrequentItemsSketch.getInstance(MemorySegment.ofArray(bytes), new ArrayOfUtf16StringsSerDe());
    sketch2.update("bbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
    sketch2.update("ccccccccccccccccccccccccccccc");
    sketch2.update("bbbbbbbbbbbbbbbbbbbbbbbbbbbbb");

    Assert.assertFalse(sketch2.isEmpty());
    Assert.assertEquals(sketch2.getNumActiveItems(), 4);
    Assert.assertEquals(sketch2.getStreamLength(), 7);
    Assert.assertEquals(sketch2.getEstimate("aaaaaaaaaaaaaaaaaaaaaaaaaaaaa"), 1);
    Assert.assertEquals(sketch2.getEstimate("bbbbbbbbbbbbbbbbbbbbbbbbbbbbb"), 3);
    Assert.assertEquals(sketch2.getEstimate("ccccccccccccccccccccccccccccc"), 2);
    Assert.assertEquals(sketch2.getEstimate("ddddddddddddddddddddddddddddd"), 1);
  }

  @Test
  public void forceResize() {
    final FrequentItemsSketch<String> sketch1 = new FrequentItemsSketch<>(2 << LG_MIN_MAP_SIZE);
    for (int i=0; i<32; i++) {
      sketch1.update(Integer.toString(i), i*i);
    }
  }

  @Test
  public void getRowHeader() {
    final String header = FrequentItemsSketch.Row.getRowHeader();
    Assert.assertNotNull(header);
    Assert.assertTrue(header.length() > 0);
  }

  @Test
  public void serializeLongDeserialize() {
    final FrequentItemsSketch<Long> sketch1 = new FrequentItemsSketch<>(1 << LG_MIN_MAP_SIZE);
    sketch1.update(1L);
    sketch1.update(2L);
    sketch1.update(3L);
    sketch1.update(4L);

    final String s = sketch1.toString();
    println(s);

    final byte[] bytes = sketch1.toByteArray(new ArrayOfLongsSerDe());
    final FrequentItemsSketch<Long> sketch2 =
        FrequentItemsSketch.getInstance(MemorySegment.ofArray(bytes), new ArrayOfLongsSerDe());
    sketch2.update(2L);
    sketch2.update(3L);
    sketch2.update(2L);

    Assert.assertFalse(sketch2.isEmpty());
    Assert.assertEquals(sketch2.getNumActiveItems(), 4);
    Assert.assertEquals(sketch2.getStreamLength(), 7);
    Assert.assertEquals(sketch2.getEstimate(1L), 1);
    Assert.assertEquals(sketch2.getEstimate(2L), 3);
    Assert.assertEquals(sketch2.getEstimate(3L), 2);
    Assert.assertEquals(sketch2.getEstimate(4L), 1);
  }

  @Test
  public void mergeExact() {
    final FrequentItemsSketch<String> sketch1 = new FrequentItemsSketch<>(1 << LG_MIN_MAP_SIZE);
    sketch1.update("a");
    sketch1.update("b");
    sketch1.update("c");
    sketch1.update("d");

    final FrequentItemsSketch<String> sketch2 = new FrequentItemsSketch<>(1 << LG_MIN_MAP_SIZE);
    sketch2.update("b");
    sketch2.update("c");
    sketch2.update("b");

    sketch1.merge(sketch2);
    Assert.assertFalse(sketch1.isEmpty());
    Assert.assertEquals(sketch1.getNumActiveItems(), 4);
    Assert.assertEquals(sketch1.getStreamLength(), 7);
    Assert.assertEquals(sketch1.getEstimate("a"), 1);
    Assert.assertEquals(sketch1.getEstimate("b"), 3);
    Assert.assertEquals(sketch1.getEstimate("c"), 2);
    Assert.assertEquals(sketch1.getEstimate("d"), 1);
  }

  @Test
  public void checkNullMapReturns() {
    final ReversePurgeItemHashMap<Long> map = new ReversePurgeItemHashMap<>(1 << LG_MIN_MAP_SIZE);
    Assert.assertNull(map.getActiveKeys());
    Assert.assertNull(map.getActiveValues());
  }

  @SuppressWarnings("unlikely-arg-type")
  @Test
  public void checkMisc() {
    final FrequentItemsSketch<Long> sk1 = new FrequentItemsSketch<>(1 << LG_MIN_MAP_SIZE);
    Assert.assertEquals(sk1.getCurrentMapCapacity(), 6);
    Assert.assertEquals(sk1.getEstimate(Long.valueOf(1)), 0);
    final FrequentItemsSketch<Long> sk2 = new FrequentItemsSketch<>(8);
    Assert.assertEquals(sk1.merge(sk2), sk1 );
    Assert.assertEquals(sk1.merge(null), sk1);
    sk1.update(Long.valueOf(1));
    final FrequentItemsSketch.Row<Long>[] rows = sk1.getFrequentItems(ErrorType.NO_FALSE_NEGATIVES);
    final FrequentItemsSketch.Row<Long> row = rows[0];
    Assert.assertTrue(row.hashCode() != 0);
    Assert.assertTrue(row.equals(row));
    Assert.assertFalse(row.equals(sk1));
    Assert.assertEquals((long)row.getItem(), 1L);
    Assert.assertEquals(row.getEstimate(), 1);
    Assert.assertEquals(row.getUpperBound(), 1);
    final String s = row.toString();
    println(s);
    final FrequentItemsSketch.Row<Long> nullRow = null; //check equals(null)
    Assert.assertFalse(row.equals(nullRow));
  }

  @Test
  public void checkToString() {
    final FrequentItemsSketch<Long> sk = new FrequentItemsSketch<>(1 << LG_MIN_MAP_SIZE);
    sk.update(Long.valueOf(1));
    println(FrequentItemsSketch.toString(sk.toByteArray(new ArrayOfLongsSerDe())));
  }

  @Test
  public void checkGetFrequentItems1() {
    final FrequentItemsSketch<Long> fis = new FrequentItemsSketch<>(1 << LG_MIN_MAP_SIZE);
    fis.update(1L);
    final Row<Long>[] rowArr = fis.getFrequentItems(ErrorType.NO_FALSE_POSITIVES);
    final Row<Long> row = rowArr[0];
    assertNotNull(row);
    assertEquals(row.est, 1L);
    assertEquals(row.item, Long.valueOf(1L));
    assertEquals(row.lb, 1L);
    assertEquals(row.ub, 1L);
    Row<Long> newRow = new Row<>(row.item, row.est+1, row.ub, row.lb);
    assertFalse(row.equals(newRow));
    newRow = new Row<>(row.item, row.est, row.ub, row.lb);
    assertTrue(row.equals(newRow));
  }

  @Test(expectedExceptions = SketchesArgumentException.class)
  public void checkUpdateException() {
    final FrequentItemsSketch<Long> sk1 = new FrequentItemsSketch<>(1 << LG_MIN_MAP_SIZE);
    sk1.update(Long.valueOf(1), -1);
  }

  @Test
  public void checkMemorySegmentExceptions() {
    final FrequentItemsSketch<Long> sk1 = new FrequentItemsSketch<>(1 << LG_MIN_MAP_SIZE);
    sk1.update(Long.valueOf(1), 1);
    final ArrayOfLongsSerDe serDe = new ArrayOfLongsSerDe();
    final byte[] byteArr = sk1.toByteArray(serDe);
    final MemorySegment seg = MemorySegment.ofArray(byteArr);
    //FrequentItemsSketch<Long> sk2 = FrequentItemsSketch.getInstance(seg, serDe);
    //println(sk2.toString());
    final long pre0 = seg.get(JAVA_LONG_UNALIGNED, 0); //The correct first 8 bytes.
    //Now start corrupting
    tryBadSeg(seg, PREAMBLE_LONGS_BYTE, 2); //Corrupt
    seg.set(JAVA_LONG_UNALIGNED, 0, pre0); //restore

    tryBadSeg(seg, SER_VER_BYTE, 2); //Corrupt
    seg.set(JAVA_LONG_UNALIGNED, 0, pre0); //restore

    tryBadSeg(seg, FAMILY_BYTE, 2); //Corrupt
    seg.set(JAVA_LONG_UNALIGNED, 0, pre0); //restore

    tryBadSeg(seg, FLAGS_BYTE, 4); //Corrupt to true
    seg.set(JAVA_LONG_UNALIGNED, 0, pre0); //restore
  }

  @Test
  public void oneItemUtf8() {
    final FrequentItemsSketch<String> sketch1 = new FrequentItemsSketch<>(1 << LG_MIN_MAP_SIZE);
    sketch1.update("\u5fb5");
    Assert.assertFalse(sketch1.isEmpty());
    Assert.assertEquals(sketch1.getNumActiveItems(), 1);
    Assert.assertEquals(sketch1.getStreamLength(), 1);
    Assert.assertEquals(sketch1.getEstimate("\u5fb5"), 1);

    final byte[] bytes = sketch1.toByteArray(new ArrayOfStringsSerDe());
    final FrequentItemsSketch<String> sketch2 =
        FrequentItemsSketch.getInstance(MemorySegment.ofArray(bytes), new ArrayOfStringsSerDe());
    Assert.assertFalse(sketch2.isEmpty());
    Assert.assertEquals(sketch2.getNumActiveItems(), 1);
    Assert.assertEquals(sketch2.getStreamLength(), 1);
    Assert.assertEquals(sketch2.getEstimate("\u5fb5"), 1);
  }

  @Test
  public void checkGetEpsilon() {
    assertEquals(FrequentItemsSketch.getEpsilon(1024), 3.5 / 1024, 0.0);
    try {
      FrequentItemsSketch.getEpsilon(1000);
    } catch (final SketchesArgumentException e) { }
  }

  @Test
  public void checkGetAprioriError() {
    final double eps = 3.5 / 1024;
    assertEquals(FrequentItemsSketch.getAprioriError(1024, 10_000), eps * 10_000);
  }

  @Test
  public void printlnTest() {
    println("PRINTING: " + this.getClass().getName());
  }

  //Restricted methods

  private static void tryBadSeg(final MemorySegment seg, final int byteOffset, final int byteValue) {
    final ArrayOfLongsSerDe serDe = new ArrayOfLongsSerDe();
    try {
      seg.set(JAVA_BYTE, byteOffset, (byte) byteValue); //Corrupt
      FrequentItemsSketch.getInstance(seg, serDe);
      fail();
    } catch (final SketchesArgumentException e) {
      //expected
    }
  }


  // lgMaxMapSize=8 -> capacity 192; the 193rd distinct item triggers a purge whose
  // median (1) removes every counter: not empty, no retained items
  private static FrequentItemsSketch<String> purgedToZero() {
    final FrequentItemsSketch<String> sk = new FrequentItemsSketch<>(1 << 8);
    for (int i = 0; i < 193; i++) { sk.update(Integer.toString(i)); }
    return sk;
  }

  @Test
  public void checkPurgedToZeroIsNotEmpty() {
    final ArrayOfStringsSerDe serDe = new ArrayOfStringsSerDe();
    final FrequentItemsSketch<String> sk = purgedToZero();
    assertEquals(sk.getNumActiveItems(), 0);
    assertFalse(sk.isEmpty());
    assertEquals(sk.getStreamLength(), 193);
    assertEquals(sk.getMaximumError(), 1);

    final byte[] bytes = sk.toByteArray(serDe);
    assertEquals(bytes.length, 32);
    assertEquals(bytes[PREAMBLE_LONGS_BYTE], 4);
    assertEquals(bytes[FLAGS_BYTE], 0);

    final FrequentItemsSketch<String> sk2 = FrequentItemsSketch.getInstance(MemorySegment.ofArray(bytes), serDe);
    assertFalse(sk2.isEmpty());
    assertEquals(sk2.getNumActiveItems(), 0);
    assertEquals(sk2.getStreamLength(), 193);
    assertEquals(sk2.getMaximumError(), 1);

    final FrequentItemsSketch<String> sk3 = new FrequentItemsSketch<>(1 << 8);
    sk3.update("x");
    sk3.merge(sk);
    assertEquals(sk3.getStreamLength(), 194);
    assertEquals(sk3.getMaximumError(), 1);
  }

  @Test
  public void checkResetAfterPurge() {
    final FrequentItemsSketch<String> sk = purgedToZero();
    sk.reset();
    assertTrue(sk.isEmpty());
    assertEquals(sk.getStreamLength(), 0);
    assertEquals(sk.getMaximumError(), 0);
    assertEquals(sk.toByteArray(new ArrayOfStringsSerDe()).length, 8);
  }

  @Test
  public void checkEmptyWithEitherLegacyFlag() {
    final ArrayOfStringsSerDe serDe = new ArrayOfStringsSerDe();
    final byte[] bytes = new FrequentItemsSketch<String>(1 << 8).toByteArray(serDe);
    assertEquals(bytes.length, 8);
    assertEquals(bytes[FLAGS_BYTE], 5);
    for (final int flags : new int[] {1, 4, 5}) {
      bytes[FLAGS_BYTE] = (byte) flags;
      assertTrue(FrequentItemsSketch.getInstance(MemorySegment.ofArray(bytes), serDe).isEmpty());
    }
  }

  @Test
  public void checkCorruptEmptyPreamble() {
    final ArrayOfStringsSerDe serDe = new ArrayOfStringsSerDe();
    final byte[] empty = new FrequentItemsSketch<String>(1 << 8).toByteArray(serDe);
    empty[FLAGS_BYTE] = 0; //preLongs 1 without empty flag
    tryBadBytes(empty);

    final FrequentItemsSketch<String> sk = new FrequentItemsSketch<>(1 << 8);
    sk.update("a");
    final byte[] flagged = sk.toByteArray(serDe);
    flagged[FLAGS_BYTE] = 5; //preLongs 4 with empty flag
    tryBadBytes(flagged);

    final byte[] zeroWeight = sk.toByteArray(serDe);
    MemorySegment.ofArray(zeroWeight).set(JAVA_LONG_UNALIGNED, STREAMLENGTH_LONG, 0L);
    tryBadBytes(zeroWeight);
  }

  private static void tryBadBytes(final byte[] bytes) {
    try {
      FrequentItemsSketch.getInstance(MemorySegment.ofArray(bytes), new ArrayOfStringsSerDe());
      fail();
    } catch (final SketchesArgumentException e) {
      //expected
    }
  }

  /**
   * @param s value to print
   */
  static void println(final String s) {
    //System.out.println(s); //disable here
  }

  private static byte[] itemsImage() {
    final FrequentItemsSketch<Long> fis = new FrequentItemsSketch<>(1 << 10);
    for (long i = 0; i < 5; i++) { fis.update(i, i + 1); }
    return fis.toByteArray(new ArrayOfLongsSerDe());
  }

  @Test
  public void checkBinaryDeserLargeDeclaredMapDoesNotAllocate() {
    final byte[] bytes = itemsImage();
    bytes[PreambleUtil.LG_MAX_MAP_SIZE_BYTE] = 30;
    bytes[PreambleUtil.LG_CUR_MAP_SIZE_BYTE] = 30;
    final MemorySegment seg = MemorySegment.ofArray(bytes);
    final long allocated = org.apache.datasketches.common.AllocationTracker.allocatedBytes(
        () -> FrequentItemsSketch.getInstance(seg, new ArrayOfLongsSerDe()));
    assertTrue(allocated < (1 << 20), "allocated " + allocated);
    final FrequentItemsSketch<Long> fis = FrequentItemsSketch.getInstance(seg, new ArrayOfLongsSerDe());
    assertEquals(fis.getNumActiveItems(), 5);
    assertEquals(fis.getEstimate(4L), 5);
  }

  @Test
  public void checkBinaryDeserInconsistentSizes() {
    final byte[] curTooBig = itemsImage();
    curTooBig[PreambleUtil.LG_CUR_MAP_SIZE_BYTE] = (byte) (curTooBig[PreambleUtil.LG_MAX_MAP_SIZE_BYTE] + 1);
    final byte[] tooManyActive = itemsImage();
    org.apache.datasketches.common.ByteArrayUtil.putIntLE(tooManyActive, 8, 1 << 20);
    for (final byte[] b : new byte[][] {curTooBig, tooManyActive}) {
      try { FrequentItemsSketch.getInstance(MemorySegment.ofArray(b), new ArrayOfLongsSerDe()); fail(); }
      catch (final SketchesArgumentException e) { }
    }
  }

  @Test
  public void checkThresholdIsExclusive() {
    // Room for 6 items (0.75 * 8): the 7th distinct item purges all counts of 1, so the max error is 1.
    final FrequentItemsSketch<Long> sketch = new FrequentItemsSketch<>(8);
    for (long item = 1; item <= 8; item++) {
      sketch.update(item);
    }
    assertEquals(sketch.getMaximumError(), 1);
    assertEquals(sketch.getLowerBound(8L), 1);
    // Lower bound 1 is not above max error 1, so NO_FALSE_POSITIVES drops item 8.
    assertEquals(sketch.getFrequentItems(ErrorType.NO_FALSE_POSITIVES).length, 0);
    // Upper bound 2 is above threshold 1 but not above threshold 2.
    assertEquals(sketch.getFrequentItems(2, ErrorType.NO_FALSE_NEGATIVES).length, 0);
    final Row<Long>[] rows = sketch.getFrequentItems(1, ErrorType.NO_FALSE_NEGATIVES);
    assertEquals(rows.length, 1);
    assertEquals((long) rows[0].getItem(), 8L);
  }

}
