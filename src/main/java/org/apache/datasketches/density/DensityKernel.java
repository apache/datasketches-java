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
 * A kernel function, which measures how close two points are to each other.
 *
 * <p>An implementation must be symmetric, must not change or keep the given arrays, and must be safe for concurrent use
 * if sketches that share it are used by several threads.</p>
 *
 * @param <V> the type of a point: <i>double[]</i> or <i>float[]</i>
 * @see GaussianKernel
 */
@FunctionalInterface
public interface DensityKernel<V> {

  /**
   * Evaluates this kernel for two points with the same number of dimensions.
   * @param a the first point
   * @param b the second point
   * @return the value of this kernel
   */
  double evaluate(V a, V b);

}
