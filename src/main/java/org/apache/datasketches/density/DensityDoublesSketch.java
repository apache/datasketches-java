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

import static java.lang.foreign.ValueLayout.JAVA_DOUBLE_UNALIGNED;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;

/**
 * A density sketch for points of doubles.
 *
 * <p>See {@link DensitySketch} for a description. The serialized form does not record that the values are doubles,
 * so an image from another language must be from a sketch of the same type, <i>density_sketch&lt;double&gt;</i> in C++.</p>
 */
public final class DensityDoublesSketch extends DensitySketch<double[]> {

  private DensityDoublesSketch(final int k, final int dim, final DensityKernel<double[]> kernel) {
    super(k, dim, kernel);
  }

  private DensityDoublesSketch(final MemorySegment seg, final DensityKernel<double[]> kernel, final boolean wrap) {
    super(seg, kernel, wrap);
  }

  /**
   * Returns a new, empty sketch with the {@link GaussianKernel}.
   * @param k controls the size and the error of the sketch, from {@value #MIN_K} to {@value #MAX_K}.
   * @param dim the number of dimensions of the points, at least 1
   * @return a new sketch
   */
  public static DensityDoublesSketch newHeapInstance(final int k, final int dim) {
    return newHeapInstance(k, dim, GaussianKernel.forDoubles());
  }

  /**
   * Returns a new, empty sketch.
   * @param k controls the size and the error of the sketch, from {@value #MIN_K} to {@value #MAX_K}.
   * @param dim the number of dimensions of the points, at least 1
   * @param kernel the kernel function
   * @return a new sketch
   */
  public static DensityDoublesSketch newHeapInstance(final int k, final int dim, final DensityKernel<double[]> kernel) {
    return new DensityDoublesSketch(k, dim, kernel);
  }

  /**
   * Returns a sketch on the heap from a serialized sketch of doubles, with the {@link GaussianKernel}.
   * @param seg the serialized sketch
   * @return a sketch on the heap
   */
  public static DensityDoublesSketch heapify(final MemorySegment seg) {
    return heapify(seg, GaussianKernel.forDoubles());
  }

  /**
   * Returns a sketch on the heap from a serialized sketch of doubles.
   * @param seg the serialized sketch
   * @param kernel the kernel function that the sketch was built with
   * @return a sketch on the heap
   */
  public static DensityDoublesSketch heapify(final MemorySegment seg, final DensityKernel<double[]> kernel) {
    return new DensityDoublesSketch(seg, kernel, false);
  }

  /**
   * Returns a read-only view of a serialized sketch of doubles, with the {@link GaussianKernel}.
   * @param seg the serialized sketch, on-heap or off-heap. It must not be changed while the returned sketch is in use.
   * @return a read-only sketch
   */
  public static DensityDoublesSketch wrap(final MemorySegment seg) {
    return wrap(seg, GaussianKernel.forDoubles());
  }

  /**
   * Returns a read-only view of a serialized sketch of doubles.
   * @param seg the serialized sketch, on-heap or off-heap. It must not be changed while the returned sketch is in use.
   * @param kernel the kernel function that the sketch was built with
   * @return a read-only sketch
   */
  public static DensityDoublesSketch wrap(final MemorySegment seg, final DensityKernel<double[]> kernel) {
    return new DensityDoublesSketch(seg, kernel, true);
  }

  @Override
  int valueBytes() { return Double.BYTES; }

  @Override
  int length(final double[] point) { return point.length; }

  @Override
  double[] newPoint(final int length) { return new double[length]; }

  @Override
  double[] copy(final double[] point) { return point.clone(); }

  @Override
  void read(final MemorySegment seg, final long offset, final double[] point) {
    MemorySegment.copy(seg, JAVA_DOUBLE_UNALIGNED, offset, point, 0, point.length);
  }

  @Override
  void write(final MemorySegment seg, final long offset, final double[] point) {
    MemorySegment.copy(point, 0, seg, JAVA_DOUBLE_UNALIGNED, offset, point.length);
  }

  @Override
  String pointToString(final double[] point) { return Arrays.toString(point); }
}
