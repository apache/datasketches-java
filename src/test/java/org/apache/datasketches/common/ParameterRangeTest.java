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

package org.apache.datasketches.common;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;

import org.apache.datasketches.count.CountMinSketch;
import org.apache.datasketches.filters.bloomfilter.BloomFilterBuilder;
import org.apache.datasketches.theta.ThetaSetOperationBuilder;
import org.apache.datasketches.theta.UpdatableThetaSketchBuilder;
import org.apache.datasketches.tuple.UpdatableTupleSketchBuilder;
import org.apache.datasketches.tuple.adouble.DoubleSummary;
import org.apache.datasketches.tuple.adouble.DoubleSummaryFactory;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUpdatableSketchBuilder;
import org.testng.annotations.Test;

/**
 * Checks that parameters with a limited range reject NaN and values just outside the range.
 */
public class ParameterRangeTest {

  @Test
  public void countMinSuggestions() {
    for (final double confidence : new double[] {Double.NaN, -Double.MIN_VALUE, Math.nextUp(1.0)}) {
      assertThrows(SketchesException.class, () -> CountMinSketch.suggestNumHashes(confidence));
    }
    for (final double relativeError : new double[] {Double.NaN, -Double.MIN_VALUE}) {
      assertThrows(SketchesException.class, () -> CountMinSketch.suggestNumBuckets(relativeError));
    }
    assertEquals(CountMinSketch.suggestNumHashes(1.0), 127);
    //limited to what the constructor accepts
    final int maxBuckets = (1 << 30) - 1;
    for (final double relativeError : new double[] {0.0, Double.MIN_VALUE, 1e-10, 2e-9}) {
      assertEquals(CountMinSketch.suggestNumBuckets(relativeError), maxBuckets);
    }
    assertEquals(new CountMinSketch(1, maxBuckets).getNumBuckets(), maxBuckets);
    assertThrows(SketchesArgumentException.class, () -> new CountMinSketch(1, maxBuckets + 1));
    assertEquals(CountMinSketch.suggestNumBuckets(0.01), 272);
  }

  @Test
  public void bloomFilterSuggestions() {
    for (final double fpp : new double[] {Double.NaN, 0.0, Math.nextUp(1.0)}) {
      assertThrows(SketchesArgumentException.class, () -> BloomFilterBuilder.suggestNumHashes(fpp));
      assertThrows(SketchesArgumentException.class, () -> BloomFilterBuilder.suggestNumFilterBits(100, fpp));
      assertThrows(SketchesArgumentException.class, () -> BloomFilterBuilder.createByAccuracy(100, fpp));
    }
    assertEquals(BloomFilterBuilder.suggestNumHashes(0.01), 7);
  }

  @Test
  public void samplingProbability() {
    final DoubleSummaryFactory factory = new DoubleSummaryFactory(DoubleSummary.Mode.Sum);
    for (final float p : new float[] {Float.NaN, 0f, -0f, Math.nextUp(1f)}) {
      assertThrows(SketchesArgumentException.class, () -> new UpdatableThetaSketchBuilder().setP(p));
      assertThrows(SketchesArgumentException.class, () -> new ThetaSetOperationBuilder().setP(p));
      assertThrows(SketchesArgumentException.class,
          () -> new UpdatableTupleSketchBuilder<>(factory).setSamplingProbability(p));
      assertThrows(SketchesArgumentException.class,
          () -> new ArrayOfDoublesUpdatableSketchBuilder().setSamplingProbability(p));
    }
    for (final float p : new float[] {Float.MIN_VALUE, 0.5f, 1f}) {
      new UpdatableThetaSketchBuilder().setP(p).build();
      new ThetaSetOperationBuilder().setP(p).buildUnion();
      new UpdatableTupleSketchBuilder<>(factory).setSamplingProbability(p).build();
      new ArrayOfDoublesUpdatableSketchBuilder().setSamplingProbability(p).build();
    }
  }

  @Test
  public void inclusionProbability() {
    for (final double f : new double[] {Double.NaN, 0.0, Math.nextUp(1.0)}) {
      assertThrows(SketchesArgumentException.class, () -> BoundsOnRatiosInSampledSets.getLowerBoundForBoverA(100, 50, f));
      assertThrows(SketchesArgumentException.class, () -> BoundsOnRatiosInSampledSets.getUpperBoundForBoverA(100, 50, f));
      assertThrows(SketchesArgumentException.class, () -> BoundsOnRatiosInSampledSets.getEstimateOfA(100, f));
      assertThrows(SketchesArgumentException.class, () -> BoundsOnRatiosInSampledSets.getEstimateOfB(50, f));
    }
    assertEquals(BoundsOnRatiosInSampledSets.getEstimateOfA(100, 0.5), 200.0);
  }
}
