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

import static org.apache.datasketches.frequencies.PreambleUtil.LG_MAX_MAP_SIZE_BYTE;
import static org.apache.datasketches.frequencies.PreambleUtil.OFFSET_LONG;
import static org.apache.datasketches.frequencies.Util.LG_MAX_MAP_SIZE;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import java.lang.foreign.MemorySegment;

import org.apache.datasketches.common.ArrayOfStringsSerDe;
import org.apache.datasketches.common.ByteArrayUtil;
import org.apache.datasketches.common.SketchesArgumentException;
import org.testng.annotations.Test;

/**
 * Checks the maximum map size, the item counts and the maximum error offset read from serialized frequency
 * sketches.
 */
public class FrequenciesImageCountsTest {
  private static final int COUNTS_START = 32; //after 4 preamble longs

  private static FrequentLongsSketch longs() {
    final FrequentLongsSketch sk = new FrequentLongsSketch(16);
    sk.update(1, 10);
    sk.update(2, 5);
    sk.update(3, 1);
    return sk;
  }

  private static FrequentItemsSketch<String> items() {
    final FrequentItemsSketch<String> sk = new FrequentItemsSketch<>(16);
    sk.update("a", 10);
    sk.update("b", 5);
    sk.update("c", 1);
    return sk;
  }

  private static void checkLongsRejected(final byte[] bytes, final String msg) {
    final SketchesArgumentException e = expectThrows(SketchesArgumentException.class,
        () -> FrequentLongsSketch.getInstance(MemorySegment.ofArray(bytes)));
    assertTrue(e.getMessage().contains(msg), e.getMessage());
  }

  private static void checkItemsRejected(final byte[] bytes, final String msg) {
    final SketchesArgumentException e = expectThrows(SketchesArgumentException.class,
        () -> FrequentItemsSketch.getInstance(MemorySegment.ofArray(bytes), new ArrayOfStringsSerDe()));
    assertTrue(e.getMessage().contains(msg), e.getMessage());
  }

  private static void checkStringRejected(final String string, final String msg) {
    final SketchesArgumentException e = expectThrows(SketchesArgumentException.class,
        () -> FrequentLongsSketch.getInstance(string));
    assertTrue(e.getMessage().contains(msg), e.getMessage());
  }

  @Test
  public void checkValidImages() {
    //purges, merges and the largest map size all keep the counts within the stream weight
    final FrequentLongsSketch sk1 = new FrequentLongsSketch(8);
    final FrequentLongsSketch sk2 = new FrequentLongsSketch(8);
    final FrequentItemsSketch<String> isk = new FrequentItemsSketch<>(8);
    for (int i = 0; i < 10_000; i++) {
      sk1.update(i % 97, 1 + (i % 5));
      sk2.update(i % 89);
      isk.update(Integer.toString(i % 97), 1 + (i % 5));
    }
    sk1.merge(sk2);
    final FrequentLongsSketch large = new FrequentLongsSketch(1 << LG_MAX_MAP_SIZE);
    large.update(7, 3);
    for (final FrequentLongsSketch sk : new FrequentLongsSketch[] {sk1, sk2, large, longs(),
        new FrequentLongsSketch(1 << LG_MAX_MAP_SIZE)}) {
      assertEquals(FrequentLongsSketch.getInstance(MemorySegment.ofArray(sk.toByteArray())).getStreamLength(),
          sk.getStreamLength());
      assertEquals(FrequentLongsSketch.getInstance(sk.serializeToString()).getStreamLength(),
          sk.getStreamLength());
    }
    assertEquals(FrequentItemsSketch.getInstance(MemorySegment.ofArray(isk.toByteArray(new ArrayOfStringsSerDe())),
        new ArrayOfStringsSerDe()).getStreamLength(), isk.getStreamLength());
  }

  @Test
  public void checkLgMaxMapSizeTooLarge() {
    for (final int lgMax : new int[] {LG_MAX_MAP_SIZE + 1, 32, 40, 255}) {
      for (final byte[] bytes : new byte[][] {longs().toByteArray(), new FrequentLongsSketch(16).toByteArray()}) {
        bytes[LG_MAX_MAP_SIZE_BYTE] = (byte) lgMax;
        checkLongsRejected(bytes, "LgMaxMapSize");
      }
      final byte[] ibytes = items().toByteArray(new ArrayOfStringsSerDe());
      ibytes[LG_MAX_MAP_SIZE_BYTE] = (byte) lgMax;
      checkItemsRejected(ibytes, "LgMaxMapSize");
      //String form: serVer, family, lgMax, ...
      final String[] tokens = longs().serializeToString().split(",");
      tokens[2] = Integer.toString(lgMax);
      checkStringRejected(String.join(",", tokens), "LgMaxMapSize");
    }
  }

  @Test
  public void checkItemCounts() {
    //stream weight 16 from counts 10, 5 and 1
    for (final long count : new long[] {0, -1, 17, Long.MAX_VALUE, Long.MIN_VALUE}) {
      final byte[] bytes = longs().toByteArray();
      ByteArrayUtil.putLongLE(bytes, COUNTS_START, count);
      checkLongsRejected(bytes, "item count");
      final byte[] ibytes = items().toByteArray(new ArrayOfStringsSerDe());
      ByteArrayUtil.putLongLE(ibytes, COUNTS_START, count);
      checkItemsRejected(ibytes, "item count");
      //String form: 6 preamble tokens, numActive, map length, then item and count pairs
      final String[] tokens = longs().serializeToString().split(",");
      tokens[9] = Long.toString(count);
      checkStringRejected(String.join(",", tokens), "item count");
    }
  }

  @Test
  public void checkItemCountsExceedStreamWeight() {
    //each count is valid alone, but together they exceed the stream weight
    final byte[] bytes = longs().toByteArray();
    ByteArrayUtil.putLongLE(bytes, COUNTS_START + 8, 7);
    ByteArrayUtil.putLongLE(bytes, COUNTS_START + 16, 7);
    checkLongsRejected(bytes, "item count");
  }

  @Test
  public void checkOffset() {
    //stream weight 16. The offset is the third preamble long, and the sixth token of the String form.
    final FrequentLongsSketch purged = new FrequentLongsSketch(8);
    for (int i = 0; i < 1000; i++) { purged.update(i % 50); }
    assertTrue(purged.getMaximumError() > 0);
    assertEquals(FrequentLongsSketch.getInstance(MemorySegment.ofArray(purged.toByteArray())).getMaximumError(),
        purged.getMaximumError());
    assertEquals(FrequentLongsSketch.getInstance(purged.serializeToString()).getMaximumError(),
        purged.getMaximumError());
    for (final long offset : new long[] {-1, 17, Long.MAX_VALUE, Long.MIN_VALUE}) {
      final byte[] bytes = longs().toByteArray();
      ByteArrayUtil.putLongLE(bytes, OFFSET_LONG, offset);
      checkLongsRejected(bytes, "maximum error offset");
      final byte[] ibytes = items().toByteArray(new ArrayOfStringsSerDe());
      ByteArrayUtil.putLongLE(ibytes, OFFSET_LONG, offset);
      checkItemsRejected(ibytes, "maximum error offset");
      final String[] tokens = longs().serializeToString().split(",");
      tokens[5] = Long.toString(offset);
      checkStringRejected(String.join(",", tokens), "maximum error offset");
    }
    //an empty sketch has an offset of 0
    final String[] tokens = new FrequentLongsSketch(16).serializeToString().split(",");
    tokens[5] = "1";
    checkStringRejected(String.join(",", tokens), "maximum error offset");
  }

  @Test
  public void checkNonNumericTokens() {
    //6 preamble tokens, numActive, map length, then item and count pairs: every token is a number
    final String[] valid = longs().serializeToString().split(",");
    for (int i = 0; i < valid.length; i++) {
      for (final String bad : new String[] {"x", "", "1.5", "99999999999999999999"}) {
        final String[] tokens = valid.clone();
        tokens[i] = bad;
        checkStringRejected(String.join(",", tokens), "");
      }
    }
  }
}
