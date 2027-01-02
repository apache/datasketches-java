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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import java.util.Locale;
import java.util.Random;

import org.testng.annotations.Test;

/**
 * Compares the density sketch with the exactly computed density, and with a uniform random sample of the same size.
 *
 * <p>This reproduces the example by Edo Liberty,
 * <a href="https://github.com/edoliberty/streaming-quantiles/blob/f688c8161a25582457b0a09deb4630a81406293b/gde_example_usage.ipynb">
 * gde_example_usage.ipynb</a>. The data is different in detail, because the random numbers are different.</p>
 *
 * <p>It can print the data of the two plots of the example as two tables, with tabs between the columns, to paste into
 * a spreadsheet or a plotting tool. The first column is the x-axis, each other column is a curve. To print them, either
 * run this class as a Java application, or use:</p>
 * <pre>mvn test -Dtest=DensityUsageExampleTest -Dprint=true</pre>
 */
public class DensityUsageExampleTest {
  private static final int N = 10_000; //points
  private static final int DIM = 32;
  private static final int CLUSTERS = 20;
  private static final double NOISE = 0.1;
  private static final int K = 64;
  private static final int QUERIES = 50;
  private static final double MAX_SCALE = 3.0;

  //The densities at each query point, and the accumulated absolute errors
  private record Result(int retained, double[] exact, double[] sketch, double[] sample,
      double[] sketchError, double[] sampleError) { }

  /**
   * Prints the two tables.
   * @param args not used
   */
  public static void main(final String[] args) {
    final Random rand = new Random();
    final double[][] points = clusteredPoints(rand);
    print(compare(points, exactDensities(points), rand));
  }

  @Test
  public void sketchIsBetterThanSample() {
    final Random rand = new Random(1);
    final double[][] points = clusteredPoints(rand);
    final double[] exact = exactDensities(points);
    final int runs = 100;
    double sketchError = 0;
    double sampleError = 0;
    Result result = null;
    for (int i = 0; i < runs; i++) {
      result = compare(points, exact, rand);
      sketchError += result.sketchError[QUERIES - 1] / runs;
      sampleError += result.sampleError[QUERIES - 1] / runs;
    }
    if (Boolean.getBoolean("print")) { print(result); }
    //A single sample can be better by chance, so this compares the averages. The sketch has about half the error.
    assertTrue(sketchError < sampleError, "sketch: " + sketchError + ", sample: " + sampleError);
  }

  //Points close to the centers of a number of clusters
  private static double[][] clusteredPoints(final Random rand) {
    final double radius = 0.5 * Math.sqrt(DIM);
    final double[][] centers = new double[CLUSTERS][DIM];
    for (final double[] center : centers) {
      for (int j = 0; j < DIM; j++) { center[j] = rand.nextGaussian(); }
    }
    final double[][] points = new double[N][DIM];
    for (final double[] point : points) {
      final double[] center = centers[rand.nextInt(CLUSTERS)];
      for (int j = 0; j < DIM; j++) { point[j] = (center[j] + (NOISE * rand.nextGaussian())) / radius; }
    }
    return points;
  }

  private static double scale(final int i) { return (MAX_SCALE * i) / (QUERIES - 1); }

  //The query points are on a line from the origin through the first point, which is at scale 1.
  private static double[] query(final double[][] points, final int i) {
    final double[] query = points[0].clone();
    for (int j = 0; j < DIM; j++) { query[j] *= scale(i); }
    return query;
  }

  private static double[] exactDensities(final double[][] points) {
    final double[] densities = new double[QUERIES];
    for (int i = 0; i < QUERIES; i++) { densities[i] = density(points, query(points, i)); }
    return densities;
  }

  private static double density(final double[][] points, final double[] query) {
    double sum = 0;
    for (final double[] point : points) { sum += GaussianKernel.forDoubles().evaluate(point, query); }
    return sum / points.length;
  }

  private static Result compare(final double[][] points, final double[] exact, final Random rand) {
    final DensityDoublesSketch sketch = DensityDoublesSketch.newHeapInstance(K, DIM);
    for (final double[] point : points) { sketch.update(point); }
    assertEquals(sketch.getN(), N);

    final double[][] sample = new double[sketch.getNumRetained()][];
    for (int i = 0; i < sample.length; i++) { sample[i] = points[rand.nextInt(N)]; }

    final Result r = new Result(sample.length, exact, new double[QUERIES], new double[QUERIES],
        new double[QUERIES], new double[QUERIES]);
    double sketchError = 0;
    double sampleError = 0;
    for (int i = 0; i < QUERIES; i++) {
      final double[] query = query(points, i);
      r.sketch[i] = sketch.getEstimate(query);
      r.sample[i] = density(sample, query);
      sketchError += Math.abs(exact[i] - r.sketch[i]);
      sampleError += Math.abs(exact[i] - r.sample[i]);
      r.sketchError[i] = sketchError;
      r.sampleError[i] = sampleError;
    }
    return r;
  }

  private static void print(final Result r) {
    println("The sketch retains " + r.retained + " of " + N + " points. The sample has the same size.");
    println("");
    println("Table 1: density");
    println("scale\treal\tsketch\tsample");
    for (int i = 0; i < QUERIES; i++) {
      println(String.format(Locale.ROOT, "%.4f\t%.6f\t%.6f\t%.6f", scale(i), r.exact[i], r.sketch[i], r.sample[i]));
    }
    println("");
    println("Table 2: accumulated absolute error");
    println("scale\tsketch error\tsample error");
    for (int i = 0; i < QUERIES; i++) {
      println(String.format(Locale.ROOT, "%.4f\t%.6f\t%.6f", scale(i), r.sketchError[i], r.sampleError[i]));
    }
  }

  private static void println(final String s) { System.out.println(s); }
}
