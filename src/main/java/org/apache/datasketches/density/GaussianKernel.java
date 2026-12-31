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
 * The Gaussian kernel <i>exp(-d<sup>2</sup>)</i>, where <i>d</i> is the Euclidean distance between two points.
 * This is the default kernel of the density sketch, here and in C++. It has no bandwidth parameter,
 * and is close to zero if <i>d</i> is more than about 3. If most points are farther apart than that, scale the points
 * or use another {@link DensityKernel}.
 */
public final class GaussianKernel {
  private static final DensityKernel<double[]> DOUBLES = GaussianKernel::evaluate;
  private static final DensityKernel<float[]> FLOATS = GaussianKernel::evaluate;

  private GaussianKernel() { }

  /**
   * Returns the Gaussian kernel for points of doubles.
   * @return the Gaussian kernel for points of doubles
   */
  public static DensityKernel<double[]> forDoubles() { return DOUBLES; }

  /**
   * Returns the Gaussian kernel for points of floats.
   * @return the Gaussian kernel for points of floats
   */
  public static DensityKernel<float[]> forFloats() { return FLOATS; }

  private static double evaluate(final double[] a, final double[] b) {
    double sum = 0;
    for (int i = 0; i < a.length; i++) {
      final double diff = a[i] - b[i];
      sum += diff * diff;
    }
    return Math.exp(-sum);
  }

  private static double evaluate(final float[] a, final float[] b) {
    double sum = 0;
    for (int i = 0; i < a.length; i++) {
      final double diff = (double) a[i] - b[i];
      sum += diff * diff;
    }
    return Math.exp(-sum);
  }
}
