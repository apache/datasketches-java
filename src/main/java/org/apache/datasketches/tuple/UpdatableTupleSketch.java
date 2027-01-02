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

import static org.apache.datasketches.common.Util.DEFAULT_UPDATE_SEED;
import static org.apache.datasketches.common.Util.computeSeedHash;

import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;

import org.apache.datasketches.common.SketchesStateException;
import org.apache.datasketches.hash.UpdateHash;

/**
 * An extension of QuickSelectSketch&lt;S&gt;, which can be updated with many types of keys.
 * Summary objects are created using a user-defined SummaryFactory class,
 * which should allow very flexible parameterization if needed.
 * Keys are presented to a sketch along with values of a user-defined
 * update type U. When an entry is inserted into a sketch or a duplicate key is
 * presented to a sketch then summary.update(U value) method will be called. So
 * any kind of user-defined accumulation is possible. Summaries also must know
 * how to copy themselves. Also union and intersection of summaries can be
 * implemented in a sub-class of SummarySetOperations, which will be used in
 * case TupleUnion or TupleIntersection of two instances of TupleSketch is needed
 * @param <U> Type of the value, which is passed to update method of a Summary
 * @param <S> Type of the UpdatableSummary&lt;U&gt;
 */
public class UpdatableTupleSketch<U, S extends UpdatableSummary<U>> extends QuickSelectSketch<S> {
  private final long seed_;

  /**
   * This is to create a new instance of an UpdatableQuickSelectSketch.
   * @param nomEntries Nominal number of entries. Forced to the nearest power of 2 greater than
   * or equal to the given value.
   * @param lgResizeFactor log2(resizeFactor) - value from 0 to 3:
   * <pre>
   * 0 - no resizing (max size allocated),
   * 1 - double internal hash table each time it reaches a threshold
   * 2 - grow four times
   * 3 - grow eight times (default)
   * </pre>
   * @param samplingProbability
   * <a href="{@docRoot}/resources/dictionary.html#p">See Sampling Probability</a>
   * @param summaryFactory An instance of a SummaryFactory.
   */
  public UpdatableTupleSketch(final int nomEntries, final int lgResizeFactor,
      final float samplingProbability, final SummaryFactory<S> summaryFactory) {
    this(nomEntries, lgResizeFactor, samplingProbability, summaryFactory, DEFAULT_UPDATE_SEED);
  }

  /**
   * This is to create a new instance of an UpdatableQuickSelectSketch with the given update seed.
   * @param nomEntries Nominal number of entries. Forced to the nearest power of 2 greater than
   * or equal to the given value.
   * @param lgResizeFactor log2(resizeFactor) - value from 0 to 3:
   * <pre>
   * 0 - no resizing (max size allocated),
   * 1 - double internal hash table each time it reaches a threshold
   * 2 - grow four times
   * 3 - grow eight times (default)
   * </pre>
   * @param samplingProbability
   * <a href="{@docRoot}/resources/dictionary.html#p">See Sampling Probability</a>
   * @param summaryFactory An instance of a SummaryFactory.
   * @param seed <a href="{@docRoot}/resources/dictionary.html#seed">See Update Hash Seed</a>
   */
  public UpdatableTupleSketch(final int nomEntries, final int lgResizeFactor,
      final float samplingProbability, final SummaryFactory<S> summaryFactory, final long seed) {
    super(nomEntries, lgResizeFactor, samplingProbability, summaryFactory, computeSeedHash(seed));
    seed_ = seed;
  }

  /**
   * This is to create an instance of an UpdatableTupleSketch given a serialized form
   * @param srcSeg MemorySegment object with data of a serialized UpdatableTupleSketch
   * @param deserializer instance of SummaryDeserializer
   * @param summaryFactory instance of SummaryFactory
   * @deprecated As of 3.0.0, heapifying an UpdatableTupleSketch is deprecated.
   * This capability will be removed in a future release.
   * Heapifying a CompactTupleSketch is not deprecated.
   */
  @Deprecated
  public UpdatableTupleSketch(
      final MemorySegment srcSeg,
      final SummaryDeserializer<S> deserializer,
      final SummaryFactory<S> summaryFactory) {
    super(srcSeg, deserializer, summaryFactory);
    seed_ = DEFAULT_UPDATE_SEED; //this serialized form is always created with the default seed
  }

  /**
   * Copy Constructor
   * @param sketch the sketch to copy
   */
  public UpdatableTupleSketch(final UpdatableTupleSketch<U, S> sketch) {
    super(sketch);
    seed_ = sketch.seed_;
  }

  /**
   * @return a deep copy of this sketch
   */
  @Override
  public UpdatableTupleSketch<U,S> copy() {
    return new UpdatableTupleSketch<>(this);
  }

  /**
   * This serializes an UpdatableTupleSketch.
   * @return serialized representation of this UpdatableTupleSketch.
   * @deprecated As of 3.0.0, serializing an UpdatableTupleSketch is deprecated.
   * This capability will be removed in a future release.
   * Serializing a CompactTupleSketch is not deprecated.
   * @throws SketchesStateException if this sketch was created with a seed other than the default,
   * because this serialized form has no seed hash. Use compact().toByteArray() instead.
   */
  @Deprecated
  @Override
  public byte[] toByteArray() {
    if (seed_ != DEFAULT_UPDATE_SEED) {
      throw new SketchesStateException("An updatable sketch created with a custom seed cannot be serialized, "
          + "because this serialized form has no seed hash. Use compact().toByteArray() instead.");
    }
    return super.toByteArray();
  }

  /**
   * Updates this sketch with a long key and U value.
   * The value is passed to update() method of the Summary object associated with the key
   *
   * @param key The given long key
   * @param value The given U value
   */
  public void update(final long key, final U value) {
    update(UpdateHash.of(key, seed_), value);
  }

  /**
   * Updates this sketch with a double key and U value.
   * The value is passed to update() method of the Summary object associated with the key
   *
   * @param key The given double key
   * @param value The given U value
   */
  public void update(final double key, final U value) {
    update(UpdateHash.of(key, seed_), value);
  }

  /**
   * Updates this sketch with a String key and U value.
   * The value is passed to update() method of the Summary object associated with the key
   *
   * @param key The given String key
   * @param value The given U value
   */
  public void update(final String key, final U value) {
    update(UpdateHash.of(key, seed_), value);
  }

  /**
   * Updates this sketch with a byte[] key and U value.
   * The value is passed to update() method of the Summary object associated with the key
   *
   * @param key The given byte[] key
   * @param value The given U value
   */
  public void update(final byte[] key, final U value) {
    update(UpdateHash.of(key, seed_), value);
  }

  /**
   * Updates this sketch with a ByteBuffer and U value
   * The value is passed to the update() method of the Summary object associated with the key
   *
   * @param buffer The given ByteBuffer key
   * @param value The given U value
   */
  public void update(final ByteBuffer buffer, final U value) {
    update(UpdateHash.of(buffer, seed_), value);
  }

  /**
   * Updates this sketch with a int[] key and U value.
   * The value is passed to update() method of the Summary object associated with the key
   *
   * @param key The given int[] key
   * @param value The given U value
   */
  public void update(final int[] key, final U value) {
    update(UpdateHash.of(key, seed_), value);
  }

  /**
   * Updates this sketch with a long[] key and U value.
   * The value is passed to update() method of the Summary object associated with the key
   *
   * @param key The given long[] key
   * @param value The given U value
   */
  public void update(final long[] key, final U value) {
    update(UpdateHash.of(key, seed_), value);
  }

  /**
   * Present this sketch with a precomputed update hash, as if updating with the item itself.
   * A null hash is ignored.
   *
   * @param hash the update hash, computed with this sketch's seed
   * @param value the given U value
   * @throws org.apache.datasketches.common.SketchesArgumentException if the hash was computed with a different seed
   */
  public void update(final UpdateHash hash, final U value) {
    if (hash == null) { return; }
    hash.checkSeed(seed_);
    insertOrIgnore(hash.h0() >>> 1, value);
  }

  void insertOrIgnore(final long hash, final U value) {
    final boolean wasEmpty = isEmpty();
    setEmpty(false);
    if (hash >= getThetaLong()) { return; }
    final int index = findOrInsert(hash);
    if (index >= 0) {
      summaryTable_[index].update(value);
      return;
    }
    try {
      final S summary = getSummaryFactory().newSummary();
      summary.update(value);
      insertSummary(~index, summary);
      rebuildIfNeeded();
    } catch (final OutOfMemoryError e) { // undo, otherwise a retry would add the value again
      removeLastInserted(~index);
      setEmpty(wasEmpty);
      throw e;
    }
  }

}
