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

package org.apache.datasketches.kll;

import static org.apache.datasketches.kll.KllPreambleUtil.DATA_START_ADR;
import static org.apache.datasketches.kll.KllPreambleUtil.K_SHORT_ADR;
import static org.apache.datasketches.kll.KllPreambleUtil.NUM_LEVELS_BYTE_ADR;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

import org.apache.datasketches.common.AllocationTracker;
import org.apache.datasketches.common.ArrayOfStringsSerDe;
import org.apache.datasketches.common.ByteArrayUtil;
import org.apache.datasketches.common.SketchesArgumentException;
import org.testng.annotations.Test;

/**
 * Checks that KLL images with an invalid levels array, or that are larger than the given MemorySegment,
 * are rejected without large allocations.
 */
public class KllCorruptLevelsTest {
  private static final int K = 200;
  private static final int N = 1000; //three levels for k = 200
  private static final ArrayOfStringsSerDe SERDE = new ArrayOfStringsSerDe();

  private record Kind(String name, KllSketch sketch, Function<MemorySegment, Object> heapify,
      Function<MemorySegment, Object> wrap) { }

  private static List<Kind> kinds() {
    final KllDoublesSketch dsk = KllDoublesSketch.newHeapInstance(K);
    final KllFloatsSketch fsk = KllFloatsSketch.newHeapInstance(K);
    final KllLongsSketch lsk = KllLongsSketch.newHeapInstance(K);
    final KllItemsSketch<String> isk = KllItemsSketch.newHeapInstance(K, String::compareTo, SERDE);
    for (int i = 0; i < N; i++) { dsk.update(i); fsk.update(i); lsk.update(i); isk.update(Integer.toString(i)); }
    final List<Kind> kinds = new ArrayList<>();
    kinds.add(new Kind("doubles", dsk, KllDoublesSketch::heapify, KllDoublesSketch::wrap));
    kinds.add(new Kind("floats", fsk, KllFloatsSketch::heapify, KllFloatsSketch::wrap));
    kinds.add(new Kind("longs", lsk, KllLongsSketch::heapify, KllLongsSketch::wrap));
    kinds.add(new Kind("items", isk, seg -> KllItemsSketch.heapify(seg, String::compareTo, SERDE),
        seg -> KllItemsSketch.wrap(seg, String::compareTo, SERDE)));
    return kinds;
  }

  //The items sketch has no updatable image: KllHelper.toByteArray(sketch, true) writes the compact form.
  private static List<Kind> updatableKinds() {
    final List<Kind> kinds = kinds();
    kinds.removeIf(kind -> kind.name().equals("items"));
    return kinds;
  }

  private static void checkRejected(final byte[] bytes, final Function<MemorySegment, Object> deser,
      final String msg) {
    final SketchesArgumentException e =
        expectThrows(SketchesArgumentException.class, () -> deser.apply(MemorySegment.ofArray(bytes)));
    assertTrue(e.getMessage().startsWith(msg), e.getMessage());
    //measured after the first call, so that class loading is not counted
    final long allocated = AllocationTracker.allocatedBytes(() -> {
      try { deser.apply(MemorySegment.ofArray(bytes)); } catch (final SketchesArgumentException ex) { /* expected */ }
    });
    assertTrue(allocated < (1 << 20), "allocated " + allocated);
  }

  private static void checkBothPaths(final Kind kind, final byte[] bytes, final String msg) {
    checkRejected(bytes, kind.heapify(), msg);
    checkRejected(bytes, kind.wrap(), msg);
  }

  private static int levelsAdr(final int level) { return DATA_START_ADR + (level * Integer.BYTES); }

  @Test
  public void checkValidImages() {
    for (final Kind kind : kinds()) {
      assertEquals(kind.sketch().getNumLevels(), 3, kind.name());
      for (final boolean updatable : new boolean[] {false, true}) {
        final byte[] bytes = KllHelper.toByteArray(kind.sketch(), updatable);
        for (final Function<MemorySegment, Object> deser : List.of(kind.heapify(), kind.wrap())) {
          final KllSketch sk = (KllSketch) deser.apply(MemorySegment.ofArray(bytes));
          assertEquals(sk.getN(), N);
          assertEquals(sk.getNumRetained(), kind.sketch().getNumRetained());
        }
      }
    }
  }

  //An updatable image stores the whole levels array. Raising the first and the top entry by the same
  //amount keeps the retained count, but claims a much larger capacity.
  @Test
  public void checkUpdatableCapacity() {
    for (final Kind kind : updatableKinds()) {
      final byte[] bytes = KllHelper.toByteArray(kind.sketch(), true);
      final int numLevels = bytes[NUM_LEVELS_BYTE_ADR];
      for (final int level : new int[] {0, numLevels}) {
        ByteArrayUtil.putIntLE(bytes, levelsAdr(level), ByteArrayUtil.getIntLE(bytes, levelsAdr(level)) + (1 << 28));
      }
      checkBothPaths(kind, bytes, KllMemorySegmentValidate.LEVELS_CAPACITY);
    }
  }

  //The largest k and many levels: the levels array is then read from the item data.
  @Test
  public void checkUpdatableLargeKAndNumLevels() {
    for (final Kind kind : updatableKinds()) {
      final byte[] bytes = KllHelper.toByteArray(kind.sketch(), true);
      ByteArrayUtil.putShortLE(bytes, K_SHORT_ADR, (short) 65535);
      bytes[NUM_LEVELS_BYTE_ADR] = 61;
      checkBothPaths(kind, bytes, KllMemorySegmentValidate.LEVELS_CAPACITY);
    }
  }

  @Test
  public void checkDecreasingLevels() {
    for (final Kind kind : kinds()) {
      for (final boolean updatable : new boolean[] {false, true}) {
        final byte[] bytes = KllHelper.toByteArray(kind.sketch(), updatable);
        ByteArrayUtil.putIntLE(bytes, levelsAdr(1), ByteArrayUtil.getIntLE(bytes, levelsAdr(0)) - 1);
        checkBothPaths(kind, bytes, KllMemorySegmentValidate.LEVELS_INVALID);
      }
    }
  }

  @Test
  public void checkNegativeFirstLevel() {
    for (final Kind kind : kinds()) {
      for (final boolean updatable : new boolean[] {false, true}) {
        final byte[] bytes = KllHelper.toByteArray(kind.sketch(), updatable);
        ByteArrayUtil.putIntLE(bytes, levelsAdr(0), -1);
        checkBothPaths(kind, bytes, KllMemorySegmentValidate.LEVELS_INVALID);
      }
    }
  }

  @Test
  public void checkZeroLevels() {
    for (final Kind kind : kinds()) {
      for (final boolean updatable : new boolean[] {false, true}) {
        final byte[] bytes = KllHelper.toByteArray(kind.sketch(), updatable);
        bytes[NUM_LEVELS_BYTE_ADR] = 0;
        checkBothPaths(kind, bytes, KllMemorySegmentValidate.LEVELS_INVALID);
      }
    }
  }

  @Test
  public void checkTruncatedImage() {
    for (final Kind kind : kinds()) {
      if (kind.name().equals("items")) { continue; } //the items serDe reads item by item and checks the bounds itself
      for (final boolean updatable : new boolean[] {false, true}) {
        final byte[] image = KllHelper.toByteArray(kind.sketch(), updatable);
        final byte[] bytes = new byte[image.length - 1];
        System.arraycopy(image, 0, bytes, 0, bytes.length);
        checkBothPaths(kind, bytes, KllMemorySegmentValidate.MEMORY_TOO_SMALL_FOR_IMAGE);
      }
    }
  }

  @Test
  public void checkLevelsArrayPastEnd() {
    for (final Kind kind : updatableKinds()) {
      final byte[] image = KllHelper.toByteArray(kind.sketch(), true);
      final byte[] bytes = new byte[levelsAdr(3)]; //room for 3 of the 4 entries
      System.arraycopy(image, 0, bytes, 0, bytes.length);
      checkBothPaths(kind, bytes, KllMemorySegmentValidate.MEMORY_TOO_SMALL_FOR_IMAGE);
    }
  }
}
