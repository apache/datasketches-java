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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.expectThrows;

import java.lang.foreign.MemorySegment;
import java.util.Comparator;

import org.apache.datasketches.common.ArrayOfStringsSerDe;
import org.apache.datasketches.common.SketchesStateException;
import org.testng.annotations.Test;

/**
 * Checks that an update which would take N past Long.MAX_VALUE is rejected before it changes the sketch.
 * N is set directly: the check runs before the update reads anything else.
 */
public class KllUpdateNLimitTest {
  private static final long MAX = Long.MAX_VALUE;

  private static MemorySegment seg() { return MemorySegment.ofArray(new byte[1 << 16]); }

  //Sets N, runs the update that must be rejected, and checks that N, min, max and retained are unchanged.
  private static void checkRejected(final KllSketch sk, final long n, final org.testng.Assert.ThrowingRunnable r) {
    sk.setN(n);
    final String min = sk.getMinItemAsString();
    final String max = sk.getMaxItemAsString();
    final int retained = sk.getNumRetained();
    expectThrows(SketchesStateException.class, r);
    assertEquals(sk.getN(), n);
    assertEquals(sk.getMinItemAsString(), min);
    assertEquals(sk.getMaxItemAsString(), max);
    assertEquals(sk.getNumRetained(), retained);
  }

  @Test
  public void doublesUpdateAtMaxN() {
    for (final KllDoublesSketch sk : new KllDoublesSketch[] {
        KllDoublesSketch.newHeapInstance(), KllDoublesSketch.newDirectInstance(seg())}) {
      for (int i = 0; i < 10; i++) { sk.update(i); }
      checkRejected(sk, MAX, () -> sk.update(100.0));
      checkRejected(sk, MAX - 5, () -> sk.update(100.0, 6));
      checkRejected(sk, MAX - 5, () -> sk.update(-1.0, 1_000_000)); //the weighted path that merges
      checkRejected(sk, MAX - 5, () -> sk.update(new double[] {100, 101, 102, 103, 104, 105}, 0, 6));
      sk.setN(MAX - 5);
      sk.update(100.0, 5); //reaches MAX exactly
      assertEquals(sk.getN(), MAX);
    }
  }

  @Test
  public void floatsUpdateAtMaxN() {
    for (final KllFloatsSketch sk : new KllFloatsSketch[] {
        KllFloatsSketch.newHeapInstance(), KllFloatsSketch.newDirectInstance(seg())}) {
      for (int i = 0; i < 10; i++) { sk.update(i); }
      checkRejected(sk, MAX, () -> sk.update(100f));
      checkRejected(sk, MAX - 5, () -> sk.update(100f, 6));
      checkRejected(sk, MAX - 5, () -> sk.update(-1f, 1_000_000));
      checkRejected(sk, MAX - 5, () -> sk.update(new float[] {100, 101, 102, 103, 104, 105}, 0, 6));
      sk.setN(MAX - 5);
      sk.update(100f, 5);
      assertEquals(sk.getN(), MAX);
    }
  }

  @Test
  public void longsUpdateAtMaxN() {
    for (final KllLongsSketch sk : new KllLongsSketch[] {
        KllLongsSketch.newHeapInstance(), KllLongsSketch.newDirectInstance(seg())}) {
      for (int i = 0; i < 10; i++) { sk.update(i); }
      checkRejected(sk, MAX, () -> sk.update(100L));
      checkRejected(sk, MAX - 5, () -> sk.update(100L, 6));
      checkRejected(sk, MAX - 5, () -> sk.update(-1L, 1_000_000));
      checkRejected(sk, MAX - 5, () -> sk.update(new long[] {100, 101, 102, 103, 104, 105}, 0, 6));
      sk.setN(MAX - 5);
      sk.update(100L, 5);
      assertEquals(sk.getN(), MAX);
    }
  }

  @Test
  public void itemsUpdateAtMaxN() {
    final KllItemsSketch<String> sk = KllItemsSketch.newHeapInstance(Comparator.naturalOrder(), new ArrayOfStringsSerDe());
    for (int i = 0; i < 10; i++) { sk.update("i" + i); }
    checkRejected(sk, MAX, () -> sk.update("z"));
    checkRejected(sk, MAX - 5, () -> sk.update("z", 6));
    checkRejected(sk, MAX - 5, () -> sk.update("a", 1_000_000));
    sk.setN(MAX - 5);
    sk.update("z", 5);
    assertEquals(sk.getN(), MAX);
  }
}
