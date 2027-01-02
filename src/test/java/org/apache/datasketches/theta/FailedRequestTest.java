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
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import java.lang.foreign.MemorySegment;

import org.apache.datasketches.common.MemorySegmentRequest;
import org.testng.annotations.Test;

/**
 * Checks that a direct sketch stays the same if it cannot get a larger segment.
 */
public class FailedRequestTest {

  private static final class Request implements MemorySegmentRequest {
    boolean fail = true;

    @Override
    public MemorySegment request(final long newByteSize) {
      if (fail) { throw new OutOfMemoryError("test"); }
      return MemorySegment.ofArray(new byte[(int) newByteSize]);
    }
  }

  @Test
  public void failedRequest() {
    final Request request = new Request();
    final UpdatableThetaSketch sk = UpdatableThetaSketch.builder().setNominalEntries(1024)
        .setMemorySegmentRequest(request).build(MemorySegment.ofArray(new byte[24 + (8 * 64)]));
    final UpdatableThetaSketch expected = UpdatableThetaSketch.builder().setNominalEntries(1024).build();
    int numFailed = 0;
    for (int i = 0; i < 10_000; i++) {
      final byte[] before = sk.toByteArray();
      try {
        sk.update(i);
      } catch (final OutOfMemoryError e) {
        assertEquals(sk.toByteArray(), before);
        final int item = i;
        assertThrows(OutOfMemoryError.class, () -> sk.update(item)); //fails again, and is not a duplicate
        assertEquals(sk.toByteArray(), before);
        request.fail = false;
        sk.update(i);
        request.fail = true;
        numFailed++;
      }
      expected.update(i);
      assertEquals(sk.getRetainedEntries(), expected.getRetainedEntries());
      assertEquals(sk.getThetaLong(), expected.getThetaLong());
    }
    assertTrue(numFailed > 0);
    assertEquals(sk.compact().toByteArray(), expected.compact().toByteArray());
  }

}
