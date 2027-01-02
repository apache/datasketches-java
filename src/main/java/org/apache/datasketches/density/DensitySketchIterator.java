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

package org.apache.datasketches.density;

/**
 * Iterates over the retained points of a density sketch, with their weights.
 * The sketch must not be changed during the iteration.
 *
 * <p>Prototype example of the recommended iteration loop:</p>
 * <pre>{@code
 *   DensitySketchIterator<double[]> it = sketch.iterator();
 *   while (it.next()) {
 *     double[] point = it.getPoint();
 *     long weight = it.getWeight();
 *   }
 * }</pre>
 *
 * @param <V> the type of a point: <i>double[]</i> or <i>float[]</i>
 */
public final class DensitySketchIterator<V> {
  private final DensitySketch<V> sketch;
  private int height = 0;
  private int index = -1;

  DensitySketchIterator(final DensitySketch<V> sketch) {
    this.sketch = sketch;
  }

  /**
   * Moves to the next retained point. This must be called before the first point.
   * @return true if there is a next point
   */
  public boolean next() {
    index++;
    while ((height < sketch.getNumLevels()) && (index >= sketch.levelSize(height))) {
      height++;
      index = 0;
    }
    return height < sketch.getNumLevels();
  }

  /**
   * Returns a copy of the current point.
   * @return a copy of the current point
   */
  public V getPoint() {
    return sketch.copyOfPoint(height, index);
  }

  /**
   * Returns the weight of the current point, a power of 2.
   * @return the weight of the current point
   */
  public long getWeight() {
    return 1L << height;
  }
}
