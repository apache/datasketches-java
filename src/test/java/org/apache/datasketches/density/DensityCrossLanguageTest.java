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

import static org.apache.datasketches.common.UtilityIO.CHECK_CPP_FILES;
import static org.apache.datasketches.common.UtilityIO.CHECK_JAVA_FILES;
import static org.apache.datasketches.common.UtilityIO.CHECK_RUST_FILES;
import static org.apache.datasketches.common.UtilityIO.GENERATE_JAVA_FILES;
import static org.apache.datasketches.common.UtilityIO.getFileBytes;
import static org.apache.datasketches.common.UtilityIO.putBytesToJavaPath;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import java.io.IOException;
import java.lang.foreign.MemorySegment;

import org.apache.datasketches.common.UtilityIO.GroupLanguage;
import org.testng.annotations.Test;

/**
 * The sketches have the same parameters and points as in the C++ and Rust generators.
 */
public class DensityCrossLanguageTest {
  private static final int[] N_ARR = {0, 1, 10, 100, 1000, 10_000};
  private static final int K = 10;
  private static final int DIM = 3;

  private static DensityDoublesSketch buildDoubles(final int n) {
    final DensityDoublesSketch sk = DensityDoublesSketch.newHeapInstance(K, DIM);
    for (int i = 0; i < n; i++) { sk.update(new double[] {i, Math.sqrt(i), -(double) i}); }
    return sk;
  }

  private static DensityFloatsSketch buildFloats(final int n) {
    final DensityFloatsSketch sk = DensityFloatsSketch.newHeapInstance(K, DIM);
    for (int i = 0; i < n; i++) { sk.update(new float[] {i, (float) Math.sqrt(i), -(float) i}); }
    return sk;
  }

  @Test(groups = {GENERATE_JAVA_FILES}, priority = 0)
  public void generate() throws IOException {
    for (final int n : N_ARR) {
      putBytesToJavaPath("density_double_n" + n + "_java.sk", buildDoubles(n).toByteArray());
      putBytesToJavaPath("density_float_n" + n + "_java.sk", buildFloats(n).toByteArray());
    }
  }

  @Test(groups = {CHECK_JAVA_FILES}, priority = 1)
  public void checkJava() { check(GroupLanguage.JAVA); }

  @Test(groups = {CHECK_CPP_FILES})
  public void checkCpp() { check(GroupLanguage.CPP); }

  @Test(groups = {CHECK_RUST_FILES})
  public void checkRust() { check(GroupLanguage.RUST); }

  private static void check(final GroupLanguage lang) {
    for (final int n : N_ARR) {
      final byte[] doubles = getFileBytes(lang.pth, "density_double_n" + n + lang.sfx + ".sk");
      if (doubles.length > 0) {
        for (final DensityDoublesSketch sk : new DensityDoublesSketch[] {
            DensityDoublesSketch.heapify(MemorySegment.ofArray(doubles)),
            DensityDoublesSketch.wrap(MemorySegment.ofArray(doubles))}) {
          checkCommon(sk, n, doubles);
          final DensitySketchIterator<double[]> it = sk.iterator();
          while (it.next()) {
            final double[] p = it.getPoint();
            checkPoint(p[0], p[1], p[2], n, Math.sqrt(p[0]));
          }
          if (n <= K) { assertEquals(buildDoubles(n).toByteArray(), doubles); }
        }
      }
      final byte[] floats = getFileBytes(lang.pth, "density_float_n" + n + lang.sfx + ".sk");
      if (floats.length > 0) {
        for (final DensityFloatsSketch sk : new DensityFloatsSketch[] {
            DensityFloatsSketch.heapify(MemorySegment.ofArray(floats)),
            DensityFloatsSketch.wrap(MemorySegment.ofArray(floats))}) {
          checkCommon(sk, n, floats);
          final DensitySketchIterator<float[]> it = sk.iterator();
          while (it.next()) {
            final float[] p = it.getPoint();
            checkPoint(p[0], p[1], p[2], n, (float) Math.sqrt(p[0]));
          }
          if (n <= K) { assertEquals(buildFloats(n).toByteArray(), floats); }
        }
      }
    }
  }

  private static void checkCommon(final DensitySketch<?> sk, final int n, final byte[] bytes) {
    assertEquals(sk.getK(), K);
    assertEquals(sk.getDim(), DIM);
    assertEquals(sk.getN(), n);
    assertEquals(sk.isEmpty(), n == 0);
    assertEquals(sk.isEstimationMode(), n > K);
    assertEquals(sk.toByteArray(), bytes);
  }

  private static void checkPoint(final double x, final double y, final double z, final int n, final double sqrt) {
    assertTrue((x >= 0) && (x < n) && (x == Math.rint(x)));
    assertEquals(y, sqrt);
    assertEquals(z, -x);
  }
}
