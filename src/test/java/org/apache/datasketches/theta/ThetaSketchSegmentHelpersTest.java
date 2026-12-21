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

import static org.testng.Assert.assertEquals;

import java.lang.foreign.MemorySegment;

import org.testng.annotations.Test;

/**
 * Checks that the static MemorySegment methods of ThetaSketch give the same answers as the sketch
 * itself, for every serialized form: updatable, compact ordered and unordered, and compressed,
 * in empty, single-item, exact and estimation modes.
 */
public class ThetaSketchSegmentHelpersTest {

  private static void check(final byte[] image, final ThetaSketch expected) {
    final MemorySegment seg = MemorySegment.ofArray(image);
    assertEquals(ThetaSketch.getRetainedEntries(seg), expected.getRetainedEntries());
    assertEquals(ThetaSketch.getEstimate(seg), expected.getEstimate());
    assertEquals(ThetaSketch.getEmpty(seg), expected.isEmpty());
    assertEquals(ThetaSketch.getThetaLong(seg), expected.getThetaLong());
    for (int numStdDev = 1; numStdDev <= 3; numStdDev++) {
      assertEquals(ThetaSketch.getLowerBound(numStdDev, seg), expected.getLowerBound(numStdDev));
      assertEquals(ThetaSketch.getUpperBound(numStdDev, seg), expected.getUpperBound(numStdDev));
    }
  }

  @Test
  public void everyFormMatchesTheSketch() {
    //The largest retained counts of these sizes take 1, 2 and 3 bytes in the compressed form.
    for (final int k : new int[] {64, 4096, 1 << 17}) {
      for (final int n : new int[] {0, 1, 2, 10, 63, 64, 65, 1000, 100_000, 1_000_000}) {
        final UpdatableThetaSketch sk = UpdatableThetaSketch.builder().setNominalEntries(k).build();
        for (int i = 0; i < n; i++) { sk.update(i); }
        final CompactThetaSketch compact = sk.compact();
        check(sk.toByteArray(), sk);
        check(compact.toByteArray(), compact);
        check(sk.compact(false, null).toByteArray(), compact);
        check(compact.toByteArrayCompressed(), compact);
      }
    }
  }
}
