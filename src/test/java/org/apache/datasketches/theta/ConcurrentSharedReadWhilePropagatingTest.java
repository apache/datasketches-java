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

import static org.apache.datasketches.theta.ConcurrentHeapQuickSelectSketchTest.waitForBgPropagationToComplete;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import org.testng.annotations.Test;

/**
 * Reads the shared sketch of a concurrent pair while local sketches propagate into it.
 * Each read must see the shared sketch between propagations: a compact image whose count matches
 * its entries, with no duplicate entries and no entry at or above theta.
 * Also checks that reset() of one shared sketch leaves the propagation service working for the
 * other shared sketches that use it.
 */
public class ConcurrentSharedReadWhilePropagatingTest {
  private static final int LG_K = 10;
  private static final int WRITERS = 4;
  private static final int READERS = 2;
  private static final int ITEMS_PER_WRITER = 400_000;

  @Test
  public void heapSharedReadsWhilePropagating() throws Exception {
    final UpdatableThetaSketchBuilder bldr = UpdatableThetaSketch.builder().setLogNominalEntries(LG_K);
    checkReadsWhilePropagating(bldr, bldr.buildShared());
  }

  @Test
  public void directSharedReadsWhilePropagating() throws Exception {
    final UpdatableThetaSketchBuilder bldr = UpdatableThetaSketch.builder().setLogNominalEntries(LG_K);
    final MemorySegment wseg = MemorySegment.ofArray(new byte[ThetaSketch.getMaxUpdateSketchBytes(1 << LG_K)]);
    checkReadsWhilePropagating(bldr, bldr.buildShared(wseg));
  }

  @Test
  public void resetOfOneSharedSketchLeavesOthersPropagating() {
    final UpdatableThetaSketchBuilder bldr = UpdatableThetaSketch.builder().setLogNominalEntries(LG_K);
    //Built on the same thread, so both use the same background propagation executor.
    final UpdatableThetaSketch shared1 = bldr.buildShared();
    final UpdatableThetaSketch shared2 = bldr.buildShared();
    final UpdatableThetaSketch local1 = bldr.buildLocal(shared1);
    final UpdatableThetaSketch local2 = bldr.buildLocal(shared2);
    final int n = 100_000; //well past the exact limit, so propagation runs in the background

    for (int i = 0; i < n; i++) { local1.update(i); }
    shared1.reset();
    local1.reset();
    for (int i = 0; i < n; i++) {
      local1.update(i);
      local2.update(i);
    }
    waitForBgPropagationToComplete(shared1);
    waitForBgPropagationToComplete(shared2);
    assertEquals(shared1.getEstimate(), n, n * 0.1);
    assertEquals(shared2.getEstimate(), n, n * 0.1);
  }

  private static void checkReadsWhilePropagating(final UpdatableThetaSketchBuilder bldr,
      final UpdatableThetaSketch shared) throws Exception {
    final AtomicLong next = new AtomicLong();
    final AtomicBoolean writing = new AtomicBoolean(true);
    final AtomicLong reads = new AtomicLong();
    final AtomicLong writersDone = new AtomicLong();
    final ConcurrentLinkedQueue<String> failures = new ConcurrentLinkedQueue<>();
    final CyclicBarrier start = new CyclicBarrier(WRITERS + READERS);
    final List<Thread> threads = new ArrayList<>();

    for (int w = 0; w < WRITERS; w++) {
      threads.add(new Thread(() -> {
        final UpdatableThetaSketch local = bldr.buildLocal(shared);
        await(start);
        try {
          for (int i = 0; i < ITEMS_PER_WRITER; i++) {
            local.update(next.getAndIncrement());
          }
          writersDone.incrementAndGet();
        } catch (final RuntimeException e) {
          failures.add("writer: " + e);
        }
      }));
    }
    for (int r = 0; r < READERS; r++) {
      final boolean trimmed = (r % 2) == 1;
      threads.add(new Thread(() -> {
        await(start);
        while (writing.get() && (failures.size() < 10)) {
          try {
            final CompactThetaSketch csk = trimmed ? shared.compactTrimmed(true, null) : shared.compact(true, null);
            reads.incrementAndGet();
            final String problem = checkCompact(csk);
            if (problem != null) { failures.add(problem); }
            shared.toByteArray();
          } catch (final RuntimeException e) {
            failures.add(e.toString());
          }
        }
      }));
    }
    for (final Thread t : threads) { t.setDaemon(true); t.start(); }
    for (int w = 0; w < WRITERS; w++) { threads.get(w).join(120_000); }
    writing.set(false);
    for (int r = WRITERS; r < threads.size(); r++) { threads.get(r).join(120_000); }
    waitForBgPropagationToComplete(shared);

    assertEquals(writersDone.get(), WRITERS, "writers that finished");
    assertTrue(reads.get() > 0, "no reads ran");
    assertEquals(failures.size(), 0, "first failures: " + failures.stream().limit(3).toList());
  }

  /** Returns null if the ordered compact sketch is consistent, else what is wrong with it. */
  private static String checkCompact(final CompactThetaSketch csk) {
    final long thetaLong = csk.getThetaLong();
    final HashIterator it = csk.iterator();
    long prev = 0;
    int n = 0;
    while (it.next()) {
      final long h = it.get();
      if (h <= prev) { return "entries not strictly increasing (duplicate?) at index " + n; }
      if (h >= thetaLong) { return "entry at or above theta at index " + n; }
      prev = h;
      n++;
    }
    if (n != csk.getRetainedEntries()) {
      return "count " + csk.getRetainedEntries() + " but " + n + " entries";
    }
    return null;
  }

  private static void await(final CyclicBarrier barrier) {
    try {
      barrier.await();
    } catch (final Exception e) {
      throw new IllegalStateException(e);
    }
  }
}
