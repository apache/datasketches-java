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

package org.apache.datasketches.tdigest;

/**
 * Iterates over the centroids of a {@link TDigestDouble}, in ascending order of their means.
 *
 * <p>Prototype example of the recommended iteration loop:</p>
 * <pre>{@code
 *   TDigestDoubleIterator it = tdigest.iterator();
 *   while (it.next()) {
 *     double mean = it.getMean();
 *     long weight = it.getWeight();
 *   }
 * }</pre>
 */
public final class TDigestDoubleIterator {
  private final double[] means;
  private final long[] weights;
  private int index = -1;

  TDigestDoubleIterator(final double[] means, final long[] weights) {
    this.means = means;
    this.weights = weights;
  }

  /**
   * Moves to the next centroid. This must be called before the first centroid.
   * @return true if there is a next centroid
   */
  public boolean next() {
    if (index < means.length) { index++; }
    return index < means.length;
  }

  /**
   * Returns the mean of the current centroid.
   * @return the mean of the current centroid
   */
  public double getMean() {
    return means[index];
  }

  /**
   * Returns the weight of the current centroid.
   * @return the weight of the current centroid
   */
  public long getWeight() {
    return weights[index];
  }
}
