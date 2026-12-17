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

package org.apache.datasketches.filters.bloomfilter;

import static org.apache.datasketches.common.Util.ceilingMultiple2expK;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;

import org.apache.datasketches.common.SketchesArgumentException;
import org.apache.datasketches.common.positional.PositionalSegment;

/**
 * This class holds an array of bits suitable for use in a Bloom Filter
 *
 * <p>Rounds the number of bits up to the smallest multiple of 64 (one long)
 * that is not smaller than the specified number.
 */
final class HeapBitArray extends BitArray {
  private long numBitsSet_;  // if -1, need to recompute value
  private boolean isDirty_;
  private final int numLongs_;
  private long[] data_;      // null until a bit is first set, so an empty array costs no memory

  // creates an array of a given size
  HeapBitArray(final long numBits) {
    if (numBits <= 0) {
      throw new SketchesArgumentException("Number of bits must be strictly positive. Found: " + numBits);
    }
    if (numBits > MAX_BITS) {
      throw new SketchesArgumentException("Number of bits may not exceed " + MAX_BITS + ". Found: " + numBits);
    }

    numLongs_ = (int) ceilingMultiple2expK(numBits, 6);//Math.ceil(numBits / 64.0)
    numBitsSet_ = 0;
    isDirty_ = false;
    data_ = null;
  }

  // uses the provided array
  HeapBitArray(final long numBitsSet, final long[] data) {
    numLongs_ = data.length;
    data_ = data;
    isDirty_ = numBitsSet < 0;
    numBitsSet_ = numBitsSet;
  }

  // reads a serialized image, but the BitArray is not fully self-describing so requires
  // a flag to indicate whether the array is empty
  // The PositionslSegment's position must be set to the start of the bit array.
  static HeapBitArray heapify(final PositionalSegment posSeg, final boolean isEmpty) {
    final int numLongs = posSeg.getInt();
    if (numLongs < 0) {
      throw new SketchesArgumentException("Possible corruption: Must have non-negative array size. Found: " + numLongs);
    }

    if (isEmpty) {
      return new HeapBitArray((long) numLongs * Long.SIZE);
    }

    posSeg.getInt(); // unused

    // will be -1 if dirty
    final long numBitsSet = posSeg.getLong();

    if (posSeg.getRemaining() < ((long) numLongs * Long.BYTES)) {
      throw new SketchesArgumentException("Possible corruption: bit array of " + numLongs
          + " longs does not fit in the remaining " + posSeg.getRemaining() + " bytes");
    }
    final long[] data = new long[numLongs];
    posSeg.getLongArray(data, 0, numLongs);
    return new HeapBitArray(numBitsSet, data);
  }

  @Override
  protected boolean isDirty() {
    return isDirty_;
  }

  @Override
  public boolean hasMemorySegment() {
    return false;
  }

  @Override
  public boolean isOffHeap() {
    return false;
  }

  @Override
  boolean isReadOnly() { return false; }

  @Override
  public boolean isSameResource(final MemorySegment that) { return false; }

  // allocates the array on first use
  private long[] data() {
    if (data_ == null) { data_ = new long[numLongs_]; }
    return data_;
  }

  // the same check as an access to the allocated array, for reads before it exists
  private void checkWord(final int wordIndex) {
    if ((wordIndex < 0) || (wordIndex >= numLongs_)) {
      throw new ArrayIndexOutOfBoundsException("Index " + wordIndex + ", length " + numLongs_);
    }
  }

  // queries a single bit in the array of longs
  @Override
  boolean getBit(final long index) {
    if (data_ == null) {
      checkWord(wordIndex(index));
      return false;
    }
    return ((data_[wordIndex(index)] & (1L << index)) != 0);
  }

  // sets a single bit in the array of longs without querying, meaning the method
  // cannot properly track the number of bits set, so set isDirty = true
  @Override
  void setBit(final long index) {
    data()[wordIndex(index)] |= 1L << index;
    isDirty_ = true;
  }

  // returns existing value of bit in an array of longs
  @Override
  boolean getAndSetBit(final long index) {
    final int offset = wordIndex(index);
    final long mask = 1L << index;
    final long[] data = data();
    if ((data[offset] & mask) != 0) {
      return true; // already seen
    } else {
      data[offset] |= mask;
      ++numBitsSet_; // increment regardless of isDirty_
      return false; // new set
    }
  }

  // may need to recompute value:
  // O(1) if only getAndSetBit() has been used
  // O(data_.length) if setBit() has ever been used
  @Override
  long getNumBitsSet() {
    if (isDirty_ && (data_ != null)) {
      numBitsSet_ = 0;
      for (final long val : data_) {
        numBitsSet_ += Long.bitCount(val);
      }
    }
    return numBitsSet_;
  }

  @Override
  long getCapacity() { return (long) numLongs_ * Long.SIZE; }

  @Override
  int getArrayLength() { return numLongs_; }

  // applies logical OR
  @Override
  void union(final BitArray other) {
    if (getCapacity() != other.getCapacity()) {
      throw new SketchesArgumentException("Cannot union bit arrays with unequal lengths");
    }
    if (other.isEmpty()) { return; }

    final long[] data = data();
    numBitsSet_ = 0;
    for (int i = 0; i < numLongs_; ++i) {
      final long val = data[i] | other.getLong(i);
      numBitsSet_ += Long.bitCount(val);
      data[i] = val;
    }
    isDirty_ = false;
  }

  // applies logical AND
  @Override
  void intersect(final BitArray other) {
    if (getCapacity() != other.getCapacity()) {
      throw new SketchesArgumentException("Cannot intersect bit arrays with unequal lengths");
    }
    if (data_ == null) { return; } // nothing set here, so nothing to keep

    numBitsSet_ = 0;
    for (int i = 0; i < numLongs_; ++i) {
      final long val = data_[i] & other.getLong(i);
      numBitsSet_ += Long.bitCount(val);
      data_[i] = val;
    }
    isDirty_ = false;
  }

  // applies bitwise inversion
  @Override
  void invert() {
    data();
    if (isDirty_) {
      numBitsSet_ = 0;
      for (int i = 0; i < data_.length; ++i) {
        data_[i] = ~data_[i];
        numBitsSet_ += Long.bitCount(data_[i]);
      }
      isDirty_ = false;
    } else {
      for (int i = 0; i < data_.length; ++i) {
        data_[i] = ~data_[i];
      }
      numBitsSet_ = getCapacity() - numBitsSet_;
    }
  }

  // applies logical AND-NOT (this &= ~other)
  @Override
  void andNot(final BitArray other) {
    if (getCapacity() != other.getCapacity()) {
      throw new SketchesArgumentException("Cannot andNot bit arrays with unequal lengths");
    }
    if (data_ == null) { return; } // nothing set here, so nothing to clear

    numBitsSet_ = 0;
    for (int i = 0; i < numLongs_; ++i) {
      final long val = data_[i] & ~other.getLong(i);
      numBitsSet_ += Long.bitCount(val);
      data_[i] = val;
    }
    isDirty_ = false;
  }

  void writeToSegmentAsStream(final PositionalSegment posSeg) { //position = 16
    posSeg.setInt(numLongs_);
    posSeg.setInt(0); // unused

    if (!isEmpty()) {
      posSeg.setLong(isDirty_ ? -1 : numBitsSet_);
      posSeg.setLongArray(data(), 0, numLongs_);
    }
  }

  @Override
  protected long getLong(final int arrayIndex) {
    if (data_ == null) {
      checkWord(arrayIndex);
      return 0L;
    }
    return data_[arrayIndex];
  }

  @Override
  protected void setLong(final int arrayIndex, final long value) {
    data()[arrayIndex] = value;
  }

  // clears the array
  @Override
  void reset() {
    if (data_ != null) { Arrays.fill(data_, 0); }
    numBitsSet_ = 0;
    isDirty_ = false;
  }
}
