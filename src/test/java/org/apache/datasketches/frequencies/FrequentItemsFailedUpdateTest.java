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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import org.testng.annotations.Test;

/**
 * An update that throws while the hash map grows must leave the sketch unchanged, so that it can be retried.
 * The items here throw from hashCode(), which the map calls for every item when it grows.
 */
public class FrequentItemsFailedUpdateTest {

  private static final class Item {
    private static int callsLeft = Integer.MAX_VALUE;
    private final int id;

    Item(final int id) { this.id = id; }

    @Override
    public int hashCode() {
      if (callsLeft-- <= 0) { throw new IllegalStateException("simulated failure"); }
      return id;
    }

    @Override
    public boolean equals(final Object o) { return (o instanceof Item) && (((Item) o).id == id); }

    @Override
    public String toString() { return Integer.toString(id); }
  }

  private static String state(final FrequentItemsSketch<Item> sk) {
    return sk.getStreamLength() + " " + sk.getMaximumError() + " " + sk.getCurrentMapCapacity() + " "
        + sk.getNumActiveItems() + " " + sk;
  }

  @Test
  public void failedGrowthLeavesSketchUnchanged() {
    try {
      int failures = 0;
      final FrequentItemsSketch<Item> sk = new FrequentItemsSketch<>(64);
      final FrequentItemsSketch<Item> expected = new FrequentItemsSketch<>(64);
      for (int i = 0; i < 200; i++) {
        final Item item = new Item(i);
        final int capacity = expected.getCurrentMapCapacity();
        final int active = expected.getNumActiveItems();
        expected.update(item, i + 1);
        if (expected.getCurrentMapCapacity() > capacity) { //this update grows the map
          final String before = state(sk);
          for (int calls = 0; calls <= active; calls++) { //fail each of the calls in turn
            Item.callsLeft = calls;
            assertThrows(IllegalStateException.class, () -> sk.update(item, 7));
            Item.callsLeft = Integer.MAX_VALUE;
            assertEquals(state(sk), before);
            failures++;
          }
        }
        sk.update(item, i + 1);
        assertEquals(state(sk), state(expected));
        assertEquals(sk.getEstimate(item), expected.getEstimate(item));
      }
      assertTrue(failures > 0);
    } finally {
      Item.callsLeft = Integer.MAX_VALUE;
    }
  }

  @Test
  public void failedMergeLeavesValidSketch() {
    try {
      final FrequentItemsSketch<Item> other = new FrequentItemsSketch<>(64);
      for (int i = 0; i < 500; i++) { other.update(new Item(i), 1 + (i % 5)); }
      assertTrue(other.getMaximumError() > 0);
      for (final int n : new int[] {0, 20}) { //into an empty sketch and into one with items
        boolean failed = true;
        for (int calls = 0; failed; calls++) { //fail each of the calls in turn, until the merge succeeds
          final FrequentItemsSketch<Item> sk = new FrequentItemsSketch<>(64);
          for (int i = 0; i < n; i++) { sk.update(new Item(1000 + i), 3); }
          Item.callsLeft = calls;
          try {
            sk.merge(other);
            failed = false;
          } catch (final IllegalStateException e) { /* expected */ }
          Item.callsLeft = Integer.MAX_VALUE;
          assertTrue(sk.getMaximumError() >= other.getMaximumError());
          assertTrue(sk.getStreamLength() <= ((3L * n) + other.getStreamLength()));
          long sum = sk.getMaximumError();
          for (final FrequentItemsSketch.Row<Item> row : sk.getFrequentItems(0, ErrorType.NO_FALSE_NEGATIVES)) {
            sum += row.getLowerBound();
          }
          assertTrue(sum <= sk.getStreamLength(), sum + " > " + sk.getStreamLength());
          if (!failed) { assertEquals(sk.getStreamLength(), (3L * n) + other.getStreamLength()); }
        }
      }
    } finally {
      Item.callsLeft = Integer.MAX_VALUE;
    }
  }

  @Test
  public void errorBoundHoldsAfterFailedMerge() {
    try {
      final FrequentItemsSketch<Item> other = new FrequentItemsSketch<>(8);
      for (int i = 0; i < 100; i++) { other.update(new Item(i), 1 + (i % 5)); }
      assertTrue(other.getMaximumError() > 0);
      final FrequentItemsSketch<Item> sk = new FrequentItemsSketch<>(8);
      Item.callsLeft = 1;
      assertThrows(IllegalStateException.class, () -> sk.merge(other));
      Item.callsLeft = Integer.MAX_VALUE;
      assertTrue(sk.getMaximumError() >= other.getMaximumError());
    } finally {
      Item.callsLeft = Integer.MAX_VALUE;
    }
  }
}
