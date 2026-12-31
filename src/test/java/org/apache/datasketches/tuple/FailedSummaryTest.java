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

package org.apache.datasketches.tuple;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;

import org.apache.datasketches.tuple.adouble.DoubleSummary;
import org.apache.datasketches.tuple.adouble.DoubleSummaryFactory;
import org.testng.annotations.Test;

/**
 * Checks that a tuple sketch stays the same if a new summary cannot be allocated.
 */
public class FailedSummaryTest {

  private static final class Factory implements SummaryFactory<DoubleSummary> {
    private final DoubleSummaryFactory factory = new DoubleSummaryFactory(DoubleSummary.Mode.Sum);
    boolean fail;

    @Override
    public DoubleSummary newSummary() {
      if (fail) { throw new OutOfMemoryError("test"); }
      return factory.newSummary();
    }
  }

  private static double sum(final UpdatableTupleSketch<Double, DoubleSummary> sk) {
    double sum = 0;
    final TupleSketchIterator<DoubleSummary> it = sk.iterator();
    while (it.next()) { sum += it.getSummary().getValue(); }
    return sum;
  }

  @Test
  public void failedSummary() {
    final Factory factory = new Factory();
    final UpdatableTupleSketch<Double, DoubleSummary> sk =
        new UpdatableTupleSketchBuilder<Double, DoubleSummary>(factory).setNominalEntries(4096).build();
    for (int i = 0; i < 1000; i++) {
      final int item = i;
      factory.fail = true;
      assertThrows(OutOfMemoryError.class, () -> sk.update(item, 1.0));
      assertEquals(sk.isEmpty(), i == 0);
      assertEquals(sk.getRetainedEntries(), i);
      assertEquals(sum(sk), (double) i);
      factory.fail = false;
      sk.update(i, 1.0);
    }
    assertEquals(sk.getEstimate(), 1000.0);
    factory.fail = true;
    sk.update(5, 1.0); //an existing item does not need a new summary
    assertEquals(sum(sk), 1001.0);
    assertEquals(sk.compact().getRetainedEntries(), 1000);
  }

}
