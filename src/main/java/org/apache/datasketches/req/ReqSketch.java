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

package org.apache.datasketches.req;

import static org.apache.datasketches.common.Util.LS;
import static org.apache.datasketches.quantilescommon.QuantileSearchCriteria.INCLUSIVE;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.apache.datasketches.common.SketchesArgumentException;
import org.apache.datasketches.common.SketchesStateException;
import org.apache.datasketches.quantilescommon.FloatsSketchSortedView;
import org.apache.datasketches.quantilescommon.QuantileSearchCriteria;
import org.apache.datasketches.quantilescommon.QuantilesAPI;
import org.apache.datasketches.quantilescommon.QuantilesFloatsSketchIterator;
import org.apache.datasketches.quantilescommon.QuantilesUtil;

/**
 * This Relative Error Quantiles Sketch is the Java implementation based on the paper
 * "Relative Error Streaming Quantiles" by Graham Cormode, Zohar Karnin, Edo Liberty,
 * Justin Thaler, Pavel Veselý, and loosely derived from a Python prototype written by Pavel Veselý.
 *
 * <p>Reference: https://arxiv.org/abs/2004.01668</p>
 *
 * <p>This implementation differs from the algorithm described in the paper in the following:</p>
 *
 * <ul>
 * <li>The algorithm requires no upper bound on the stream length.
 * Instead, each relative-compactor counts the number of compaction operations performed
 * so far (via variable state). Initially, the relative-compactor starts with INIT_NUMBER_OF_SECTIONS.
 * Each time the number of compactions (variable state) exceeds 2^{numSections - 1}, we double
 * numSections. Note that after merging the sketch with another one variable state may not correspond
 * to the number of compactions performed at a particular level, however, since the state variable
 * never exceeds the number of compactions, the guarantees of the sketch remain valid.</li>
 *
 * <li>The size of each section (variable k and sectionSize in the code and parameter k in
 * the paper) is initialized with a number set by the user via variable k.
 * When the number of sections doubles, we decrease sectionSize by a factor of sqrt(2).
 * This is applied at each level separately. Thus, when we double the number of sections, the
 * nominal compactor size increases by a factor of approx. sqrt(2) (+/- rounding).</li>
 *
 * <li>The merge operation here does not perform "special compactions", which are used in the paper
 * to allow for a tight mathematical analysis of the sketch.</li>
 * </ul>
 *
 * <p>This implementation provides a number of capabilities not discussed in the paper or provided
 * in the Python prototype.</p>
 *
 * <ul><li>The Python prototype only implemented high accuracy for low ranks. This implementation
 * provides the user with the ability to choose either high rank accuracy or low rank accuracy at
 * the time of sketch construction.</li>
 * <li>The Python prototype only implemented a comparison criterion of "INCLUSIVE". This implementation
 * allows the user to switch back and forth between the "INCLUSIVE" criterion and the "EXCLUSIVE" criterion.</li>
 * <li>This implementation provides extensive debug visibility into the operation of the sketch with
 * two levels of detail output. This is not only useful for debugging, but is a powerful tool to
 * help users understand how the sketch works.</li>
 * </ul>
 *
 * <p><b>Memory allocation.</b> A new sketch does not allocate storage for items until it is first used:
 * the first update, or the first merge of a non-empty sketch. After that, the storage grows as the sketch
 * needs it. An {@link OutOfMemoryError} from that first allocation therefore happens in the update or merge,
 * not when the sketch is built. Call {@link #ensureCapacity()} right after building the sketch to allocate
 * the storage up front instead. Results and the serialized form are the same either way.</p>
 *
 * <p><b>Exceptions during update.</b> If {@link #update(float)} throws an {@link OutOfMemoryError} before
 * the item is stored, the item is not added and the sketch is unchanged. If the error happens later, while
 * the sketch compresses, the item has been added and no retained item is lost: the sketch stays valid and
 * compresses again on the next update. A merge may have applied part of the other sketch when it throws.</p>
 *
 * @see QuantilesAPI
 *
 * @author Edo Liberty
 * @author Pavel Vesely
 * @author Lee Rhodes
 */
public final class ReqSketch extends BaseReqSketch {

  static class CompactorReturn {
    int deltaRetItems;
    int deltaNomSize;
  }

  //static finals
  static final byte MIN_K = 4;
  static final byte NOM_CAP_MULT = 2;
  //The number of sections starts at 3 and doubles: 48 takes 2^23 compactions of one compactor, and doubling
  //again would take 2^47. It stops at 48, as in C++, so it always fits the byte that holds it.
  static final byte MAX_NUM_SECTIONS = 48;
  //Items at level h weigh 2^h and N is at most Long.MAX_VALUE = 2^63 - 1, so a sketch has at most 63 levels.
  //A limit of 64, as in C++, keeps every lgWeight at most 63.
  static final int MAX_NUM_LEVELS = 64;

  //finals
  private final int k; //default is 12 (1% @ 95% Confidence)
  private final boolean hra; //default is true
  //state variables
  private long totalN = 0;
  private float minItem = Float.NaN;
  private float maxItem = Float.NaN;
  //computed from compactors
  private int retItems = 0; //number of retained items in the sketch
  private int maxNomSize = 0; //sum of nominal capacities of all compactors
  //Objects
  private FloatsSketchSortedView reqSV = null;
  private List<ReqCompactor> compactors = new ArrayList<>();
  private ReqDebug reqDebug = null; //user config, default: null, can be set after construction.

  private final CompactorReturn cReturn = new CompactorReturn(); //used in compress()

  private final Random rand;

  /**
   * Construct from elements. After sketch is constructed, retItems and maxNomSize must be computed.
   * Used by ReqSerDe.
   */
  ReqSketch(final int k, final boolean hra, final long totalN, final float minItem,
      final float maxItem, final List<ReqCompactor> compactors) {
    checkK(k);
    this.k = k;
    this.hra = hra;
    this.totalN = totalN;
    this.minItem = minItem;
    this.maxItem = maxItem;
    this.compactors = compactors;
    rand = new Random();
  }

  /**
   * Normal Constructor used by ReqSketchBuilder.
   * @param k Controls the size and error of the sketch. It must be even and in the range
   * [4, 1024].
   * The default number 12 roughly corresponds to 1% relative error guarantee at 95% confidence.
   * @param highRankAccuracy if true, the default, the high ranks are prioritized for better
   * accuracy. Otherwise the low ranks are prioritized for better accuracy.
   * @param reqDebug the debug handler. It may be null.
   */
  ReqSketch(final int k, final boolean highRankAccuracy, final ReqDebug reqDebug) {
    checkK(k);
    this.k = k;
    hra = highRankAccuracy;
    this.reqDebug = reqDebug;
    rand = (reqDebug == null) ? new Random() : new Random(1);
    growUnallocated();
  }

  /**
   * Allocates the storage of the first compactor now, rather than on the first update or merge.
   * The storage is the same as a sketch allocated when it was built before: twice the nominal capacity
   * of the first compactor. Call this right after building the sketch to move an {@link OutOfMemoryError}
   * from the first update or merge to this call. It has no effect if the storage already exists.
   *
   * <p>{@link #reset()} releases the storage, and it is allocated again on first use.</p>
   */
  public void ensureCapacity() {
    compactors.get(0).ensureCapacity();
  }

  /**
   * Returns true if the first compactor has storage. For tests.
   * @return true if the first compactor has storage
   */
  boolean hasItemStorage() {
    return compactors.get(0).getBuffer().getCapacity() > 0;
  }

  /**
   * Copy Constructor.  Only used in test.
   * @param other the other sketch to be deep copied into this one.
   */
  ReqSketch(final ReqSketch other) {
    k = other.k;
    hra = other.hra;
    totalN = other.totalN;
    retItems = other.retItems;
    maxNomSize = other.maxNomSize;
    minItem = other.minItem;
    maxItem = other.maxItem;
    reqDebug = other.reqDebug;
    reqSV = null;
    rand = (reqDebug == null) ? new Random() : new Random(1);

    for (int i = 0; i < other.getNumLevels(); i++) {
      compactors.add(new ReqCompactor(other.compactors.get(i)));
    }
  }

  /**
   * Returns a new ReqSketchBuilder
   * @return a new ReqSketchBuilder
   */
  public static ReqSketchBuilder builder() {
    return new ReqSketchBuilder();
  }

  /**
   * Returns an ReqSketch on the heap from a MemorySegment image of the sketch.
   * @param seg The MemorySegment object holding a valid image of an ReqSketch
   * @return an ReqSketch on the heap from a MemorySegment image of the sketch.
   */
  public static ReqSketch heapify(final MemorySegment seg) {
    return ReqSerDe.heapify(seg);
  }

  @Override
  public int getK() {
    return k;
  }

  /**
   * This checks the given float array to make sure that it contains only finite numbers
   * and is monotonically increasing.
   * @param splits the given array
   */
  static void validateSplits(final float[] splits) {
    final int len = splits.length;
    for (int i = 0; i < len; i++) {
      final float v = splits[i];
      if (!Float.isFinite(v)) {
        throw new SketchesArgumentException("Numbers must be finite");
      }
      if ((i < (len - 1)) && (v >= splits[i + 1])) {
        throw new SketchesArgumentException(
          "Numbers must be unique and monotonically increasing");
      }
    }
  }

  @Override
  public double[] getCDF(final float[] splitPoints, final QuantileSearchCriteria searchCrit) {
    if (isEmpty()) { throw new IllegalArgumentException(QuantilesAPI.EMPTY_MSG); }
    refreshSortedView();
    return reqSV.getCDF(splitPoints, searchCrit);
  }

  @Override
  public boolean getHighRankAccuracyMode() {
    return hra;
  }

  @Override
  public float getMaxItem() {
    if (isEmpty()) { throw new IllegalArgumentException(QuantilesAPI.EMPTY_MSG); }
    return maxItem;
  }

  @Override
  public float getMinItem() {
    if (isEmpty()) { throw new IllegalArgumentException(QuantilesAPI.EMPTY_MSG); }
    return minItem;
  }

  @Override
  public long getN() {
    return totalN;
  }

  @Override
  /**
   * This is an unsupported operation for this sketch
   */
  public double getNormalizedRankError(final boolean pmf) {
    throw new UnsupportedOperationException(UNSUPPORTED_MSG);

  }

  @Override
  public double[] getPMF(final float[] splitPoints, final QuantileSearchCriteria searchCrit) {
    if (isEmpty()) { throw new IllegalArgumentException(QuantilesAPI.EMPTY_MSG); }
    refreshSortedView();
    return reqSV.getPMF(splitPoints, searchCrit);
  }

  @Override
  public float getQuantile(final double normRank, final QuantileSearchCriteria searchCrit) {
    if (isEmpty()) { throw new IllegalArgumentException(QuantilesAPI.EMPTY_MSG); }
    if ((normRank < 0) || (normRank > 1.0)) {
      throw new SketchesArgumentException(
        "Normalized rank must be in the range [0.0, 1.0]: " + normRank);
    }
    refreshSortedView();
    return reqSV.getQuantile(normRank, searchCrit);
  }

  @Override
  public float[] getQuantiles(final double[] normRanks, final QuantileSearchCriteria searchCrit) {
    if (isEmpty()) { throw new IllegalArgumentException(QuantilesAPI.EMPTY_MSG); }
    refreshSortedView();
    final int len = normRanks.length;
    final float[] qArr = new float[len];
    for (int i = 0; i < len; i++) {
      qArr[i] = reqSV.getQuantile(normRanks[i], searchCrit);
    }
    return qArr;
  }

  /**
   * {@inheritDoc}
   * The approximate probability that the true quantile is within the confidence interval
   * specified by the upper and lower quantile bounds for this sketch is 0.95.
   */
  @Override
  public float getQuantileLowerBound(final double rank) {
    return getQuantileAtBound(rank, getRankLowerBound(rank, 2));
  }

  @Override
  public float getQuantileLowerBound(final double rank, final int numStdDev) {
    return getQuantileAtBound(rank, getRankLowerBound(rank, numStdDev));
  }

  /**
   * {@inheritDoc}
   * The approximate probability that the true quantile is within the confidence interval
   * specified by the upper and lower quantile bounds for this sketch is 0.95.
   */
  @Override
  public float getQuantileUpperBound(final double rank) {
    return getQuantileAtBound(rank, getRankUpperBound(rank, 2));
  }

  @Override
  public float getQuantileUpperBound(final double rank, final int numStdDev) {
    return getQuantileAtBound(rank, getRankUpperBound(rank, numStdDev));
  }

  //A bound of a rank near 0 or 1 can be outside of [0, 1], where there are no quantiles.
  private float getQuantileAtBound(final double rank, final double rankBound) {
    if (isEmpty()) { throw new IllegalArgumentException(QuantilesAPI.EMPTY_MSG); }
    QuantilesUtil.checkNormalizedRankBounds(rank);
    return getQuantile(Math.max(0.0, Math.min(1.0, rankBound)), INCLUSIVE);
  }

  @Override
  public double getRank(final float quantile, final QuantileSearchCriteria searchCrit) {
    if (isEmpty()) { throw new IllegalArgumentException(QuantilesAPI.EMPTY_MSG); }
    refreshSortedView();
    return reqSV.getRank(quantile, searchCrit);
  }

  /**
   * {@inheritDoc}
   * The approximate probability that the true rank is within the confidence interval
   * specified by the upper and lower rank bounds for this sketch is 0.95.
   */
  @Override
  public double getRankLowerBound(final double rank) {
    return getRankLB(k, getNumLevels(), rank, 2, hra, getN());
  }

  @Override
  public double getRankLowerBound(final double rank, final int numStdDev) {
    return getRankLB(k, getNumLevels(), rank, numStdDev, hra, getN());
  }

  @Override
  public double[] getRanks(final float[] quantiles, final QuantileSearchCriteria searchCrit) {
    if (isEmpty()) { throw new IllegalArgumentException(QuantilesAPI.EMPTY_MSG); }
    refreshSortedView();
    final int numQuantiles = quantiles.length;
    final double[] retArr = new double[numQuantiles];
    for (int i = 0; i < numQuantiles; i++) {
      retArr[i] = reqSV.getRank(quantiles[i], searchCrit); //already normalized
    }
    return retArr;
  }

  /**
   * {@inheritDoc}
   * The approximate probability that the true rank is within the confidence interval
   * specified by the upper and lower rank bounds for this sketch is 0.95.
   */
  @Override
  public double getRankUpperBound(final double rank) {
    return getRankUB(k, getNumLevels(), rank, 2, hra, getN());
  }

  @Override
  public double getRankUpperBound(final double rank, final int numStdDev) {
    return getRankUB(k, getNumLevels(), rank, numStdDev, hra, getN());
  }

  @Override
  public int getNumRetained() { return retItems; }

  @Override
  public int getSerializedSizeBytes() {
    final ReqSerDe.SerDeFormat serDeFormat = ReqSerDe.getSerFormat(this);
    return ReqSerDe.getSerBytes(this, serDeFormat);
  }

  @Override
  public boolean isEmpty() {
    return totalN == 0;
  }

  @Override
  public boolean isEstimationMode() {
    return getNumLevels() > 1;
  }

  @Override
  public QuantilesFloatsSketchIterator iterator() {
    return new ReqSketchIterator(this);
  }

  /**
   * {@inheritDoc}
   *
   * <p>If an error interrupts the merge of the compactors, part of the other sketch may have been
   * merged. N, the retained items and the nominal size are then recomputed from the compactors, and
   * min and max include those of the other sketch if any of its items were merged.</p>
   *
   * @throws SketchesArgumentException if the two sketches differ in their HighRankAccuracy setting, or if
   * the combined N would exceed {@link Long#MAX_VALUE}. In both cases this sketch is unchanged.
   */
  @Override
  public ReqSketch merge(final ReqSketch other) {
    if ((other == null) || other.isEmpty()) { return this; }
    if (other.hra != hra) {
      throw new SketchesArgumentException(
          "Both sketches must have the same HighRankAccuracy setting.");
    }
    if (other.totalN > (Long.MAX_VALUE - totalN)) {
      throw new SketchesArgumentException("The merged N would exceed Long.MAX_VALUE: "
          + totalN + " + " + other.totalN);
    }
    //allocate first: the first compactor's storage, then any new levels, before the counters change
    ensureCapacity();
    //Grow until self has at least as many compactors as other
    while (getNumLevels() < other.getNumLevels()) { grow(); }
    //Merge the items in all height compactors
    final long startWeight = computeTotalWeight();
    try {
      for (int i = 0; i < other.getNumLevels(); i++) {
        compactors.get(i).merge(other.compactors.get(i));
      }
    } catch (final RuntimeException | Error e) {
      //Part of other may have been merged. Each level's items carry weight 2^level, so the weight
      //added so far is the part of other's N that was merged.
      final long addedWeight = computeTotalWeight() - startWeight;
      if (addedWeight > 0) { updateMinMax(other); }
      totalN += addedWeight;
      maxNomSize = computeMaxNomSize();
      retItems = computeTotalRetainedItems();
      reqSV = null;
      throw e;
    }
    totalN += other.totalN;
    updateMinMax(other);
    maxNomSize = computeMaxNomSize();
    retItems = computeTotalRetainedItems();
    if (retItems >= maxNomSize) {
      compress();
    }
    assert retItems < maxNomSize;
    reqSV = null;
    return this;
  }

  @Override
  public void reset() {
    totalN = 0;
    retItems = 0;
    maxNomSize = 0;
    minItem = Float.NaN;
    maxItem = Float.NaN;
    reqSV = null;
    compactors = new ArrayList<>();
    growUnallocated(); //the storage is allocated again on first use
  }

  @Override
  public byte[] toByteArray() {
    return ReqSerDe.toByteArray(this);
  }

  @Override
  public String toString() {
    final StringBuilder sb = new StringBuilder();
    sb.append("**********Relative Error Quantiles Sketch Summary**********").append(LS);
    sb.append("  K               : " + k).append(LS);
    sb.append("  N               : " + totalN).append(LS);
    sb.append("  Retained Items  : " + retItems).append(LS);
    sb.append("  Min Item        : " + minItem).append(LS);
    sb.append("  Max Item        : " + maxItem).append(LS);
    sb.append("  Estimation Mode : " + isEstimationMode()).append(LS);
    sb.append("  High Rank Acc   : " + hra).append(LS);
    sb.append("  Levels          : " + compactors.size()).append(LS);
    sb.append("************************End Summary************************").append(LS);
    return sb.toString();
  }

  /**
   * {@inheritDoc}
   *
   * @throws SketchesStateException if N is already {@link Long#MAX_VALUE}. The sketch is unchanged.
   */
  @Override
  public void update(final float item) {
    if (Float.isNaN(item)) { return; }
    if (totalN == Long.MAX_VALUE) {
      throw new SketchesStateException("N cannot exceed Long.MAX_VALUE.");
    }
    ensureCapacity(); //first use allocates, before anything changes
    final FloatBuffer fbuf = compactors.get(0).getBuffer();
    fbuf.append(item); //may grow the buffer; nothing else has changed yet
    reqSV = null; //the item is in: a cached sorted view is now stale
    if (isEmpty()) {
      minItem = item;
      maxItem = item;
    } else {
      if (item < minItem) { minItem = item; }
      if (item > maxItem) { maxItem = item; }
    }
    retItems++;
    totalN++;
    if (retItems >= maxNomSize) {
      fbuf.sort();
      compress();
    }
  }

  @Override
  public String viewCompactorDetail(final String fmt, final boolean allData) {
    final StringBuilder sb = new StringBuilder();
    sb.append("*********Relative Error Quantiles Compactor Detail*********").append(LS);
    sb.append("Compactor Detail: Ret Items: ").append(getNumRetained())
      .append("  N: ").append(getN());
    sb.append(LS);
    for (int i = 0; i < getNumLevels(); i++) {
      final ReqCompactor c = compactors.get(i);
      sb.append(c.toListPrefix()).append(LS);
      if (allData) { sb.append(c.getBuffer().toHorizList(fmt, 20)).append(LS); }
    }
    sb.append("************************End Detail*************************").append(LS);
    return sb.toString();
  }

  /**
   * Computes a new bound for determining when to compress the sketch.
   */
  int computeMaxNomSize() {
    int cap = 0;
    for (int i = 0; i < compactors.size(); i++) { //no iterator: used in recovery
      cap += compactors.get(i).getNomCapacity();
    }
    return cap;
  }

  /**
   * Computes the total weight of the retained items, where each item at level h has weight 2^h.
   */
  long computeTotalWeight() {
    long weight = 0;
    for (final ReqCompactor c : compactors) {
      weight += (long) c.getBuffer().getCount() << c.getLgWeight();
    }
    return weight;
  }

  /**
   * Computes the retained Items for the sketch.
   */
  int computeTotalRetainedItems() {
    int count = 0;
    for (int i = 0; i < compactors.size(); i++) { //no iterator: used in recovery
      count += compactors.get(i).getBuffer().getCount();
    }
    return count;
  }

  List<ReqCompactor> getCompactors() {
    return compactors;
  }

  int getMaxNomSize() {
    return maxNomSize;
  }

  /**
   * Gets the number of levels of compactors in the sketch.
   * @return the number of levels of compactors in the sketch.
   */
  int getNumLevels() {
    return compactors.size();
  }

  void setMaxNomSize(final int maxNomSize) {
    this.maxNomSize = maxNomSize;
  }

  void setRetainedItems(final int retItems) {
    this.retItems = retItems;
  }

  private static void checkK(final int k) {
    if (((k & 1) > 0) || (k < 4) || (k > 1024)) {
      throw new SketchesArgumentException(
          "<i>K</i> must be even and in the range [4, 1024]: " + k );
    }
  }

  //Each compaction moves items to the next level only after the space for them has been allocated,
  //so a failed allocation never loses items. If an error interrupts compression, the counters are
  //recomputed from the compactors, so the sketch stays consistent and the next update compresses again.
  private void compress() {
    if (reqDebug != null) { reqDebug.emitStartCompress(); }
    try {
      for (int h = 0; h < compactors.size(); h++) {
        final ReqCompactor c = compactors.get(h);
        final int compRetItems = c.getBuffer().getCount();
        final int compNomCap = c.getNomCapacity();

        if (compRetItems >= compNomCap) {
          if ((h + 1) >= getNumLevels()) { //at the top?
            if (reqDebug != null) { reqDebug.emitMustAddCompactor(); }
            grow(); //add a level, increases maxNomSize
          }
          c.compact(cReturn, rand, compactors.get(h + 1).getBuffer());
          retItems += cReturn.deltaRetItems;
          maxNomSize += cReturn.deltaNomSize;
          //we specifically decided not to do lazy compression.
        }
      }
    } catch (final RuntimeException | Error e) {
      retItems = computeTotalRetainedItems();
      maxNomSize = computeMaxNomSize();
      throw e;
    } finally {
      reqSV = null;
    }
    if (reqDebug != null) { reqDebug.emitCompressDone(); }
  }

  private void updateMinMax(final ReqSketch other) {
    if (Float.isNaN(minItem) || (other.minItem < minItem)) { minItem = other.minItem; }
    if (Float.isNaN(maxItem) || (other.maxItem > maxItem)) { maxItem = other.maxItem; }
  }

  private void grow() {
    addCompactor(new ReqCompactor((byte)getNumLevels(), hra, k, reqDebug));
  }

  //adds the first compactor of a new or reset sketch, with no storage until first use
  private void growUnallocated() {
    addCompactor(ReqCompactor.newUnallocated((byte)getNumLevels(), hra, k, reqDebug));
  }

  private void addCompactor(final ReqCompactor compactor) {
    final byte lgWeight = (byte)getNumLevels();
    if ((lgWeight == 0) && (reqDebug != null)) { reqDebug.emitStart(this); }
    compactors.add(compactor);
    maxNomSize = computeMaxNomSize();
    if (reqDebug != null) { reqDebug.emitNewCompactor(lgWeight); }
  }

  // SORTED VIEW

  @Override
  public FloatsSketchSortedView getSortedView() {
    refreshSortedView();
    return reqSV;
  }

  private FloatsSketchSortedView refreshSortedView() {
    if (reqSV == null) {
      final CreateSortedView csv = new CreateSortedView();
      reqSV = csv.getSV();
    }
    return reqSV;
  }

  private final class CreateSortedView {
    float[] quantiles;
    long[] cumWeights;

    FloatsSketchSortedView getSV() {
      if (isEmpty()) { throw new SketchesArgumentException(EMPTY_MSG); }
      //build the SV arrays
      final List<ReqCompactor> compactors = getCompactors();
      final int numComp = compactors.size();
      final int totalQuantiles = getNumRetained();
      quantiles = new float[totalQuantiles]; //could have zero entries
      cumWeights = new long[totalQuantiles];
      int count = 0;
      for (int i = 0; i < numComp; i++) {
        final ReqCompactor c = compactors.get(i);
        final FloatBuffer fbufIn = c.getBuffer();
        final long fbufWeight = 1L << c.getLgWeight();
        final int fbufInLen = fbufIn.getCount();
        mergeSortIn(fbufIn, fbufWeight, count, getHighRankAccuracyMode());
        count += fbufInLen;
      }
      createCumulativeNativeRanks();
      return new FloatsSketchSortedView(quantiles, cumWeights, ReqSketch.this);
    }

    /**
     * Specially modified version of FloatBuffer.mergeSortIn(). Here spaceAtBottom is always false and
     * the ultimate array size has already been set.  However, this must simultaneously deal with
     * sorting the base FloatBuffer as well.
     *
     * @param fbufIn given FloatBuffer. If not sorted it will be sorted here.
     * @param fbufWeight associated weight of input FloatBuffer
     * @param count tracks number of items inserted into the class arrays
     */
    private void mergeSortIn(final FloatBuffer fbufIn, final long fbufWeight, final int count, final boolean hra) {
      if (!fbufIn.isSorted()) { fbufIn.sort(); }
      final float[] arrIn = fbufIn.getArray(); //may be larger than its item count.
      final int fbufInLen = fbufIn.getCount();
      final int totLen = count + fbufInLen;
      int i = count - 1;
      int j = fbufInLen - 1;
      int h = hra ? fbufIn.getCapacity() - 1 : fbufInLen - 1;
      for (int k = totLen; k-- > 0; ) {
        if ((i >= 0) && (j >= 0)) { //both valid
          if (quantiles[i] >= arrIn[h]) {
            quantiles[k] = quantiles[i];
            cumWeights[k] = cumWeights[i--]; //not yet natRanks, just individual wts
          } else {
            quantiles[k] = arrIn[h--]; j--;
            cumWeights[k] = fbufWeight;
          }
        } else if (i >= 0) { //i is valid
          quantiles[k] = quantiles[i];
          cumWeights[k] = cumWeights[i--];
        } else if (j >= 0) { //j is valid
          quantiles[k] = arrIn[h--]; j--;
          cumWeights[k] = fbufWeight;
        } else {
          break;
        }
      }
    }

    private void createCumulativeNativeRanks() {
      final int len = quantiles.length;
      for (int i = 1; i < len; i++) {
        cumWeights[i] +=  cumWeights[i - 1];
      }
      if (totalN > 0) {
        assert cumWeights[len - 1] == totalN;
      }
    }

  } //End CreateSortedView

}
