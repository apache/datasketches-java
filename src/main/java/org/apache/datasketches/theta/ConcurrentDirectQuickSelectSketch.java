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

package org.apache.datasketches.theta;

import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static org.apache.datasketches.theta.PreambleUtil.THETA_LONG;

import java.lang.foreign.MemorySegment;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.datasketches.common.ResizeFactor;
import org.apache.datasketches.common.SketchesStateException;
import org.apache.datasketches.common.SuppressFBWarnings;

/**
 * A concurrent shared sketch that is based on DirectQuickSelectSketch.
 * It reflects all data processed by a single or multiple update threads, and can serve queries at
 * any time.
 * Background propagation threads are used to propagate data from thread local buffers into this
 * sketch which stores the most up-to-date estimation of number of unique items.
 *
 * @author eshcar
 * @author Lee Rhodes
 */
final class ConcurrentDirectQuickSelectSketch extends DirectQuickSelectSketch
    implements ConcurrentSharedThetaSketch {

  // The propagation thread
  private ExecutorService executorService_;

  // A flag to coordinate between several eager propagation threads
  private final AtomicBoolean sharedPropagationInProgress_;

  // Theta value of concurrent sketch
  private volatile long volatileThetaLong_;

  // A snapshot of the estimated number of unique entries
  private volatile double volatileEstimate_;

  // Num of retained entries in which the sketch toggles from sync (exact) mode to async
  //  propagation mode
  private final long exactLimit_;

  // An epoch defines an interval between two resets. A propagation invoked at epoch i cannot
  // affect the sketch at epoch j > i.
  private volatile long epoch_;

  /**
   * Construct a new sketch instance and initialize the given MemorySegment as its backing store.
   *
   * @param lgNomLongs <a href="{@docRoot}/resources/dictionary.html#lgNomLongs">See lgNomLongs</a>.
   * @param seed       <a href="{@docRoot}/resources/dictionary.html#seed">See Update Hash Seed</a>.
   * @param maxConcurrencyError the max error value including error induced by concurrency.
   * @param dstSeg     the given MemorySegment object destination. It cannot be null.
   */
  ConcurrentDirectQuickSelectSketch(final int lgNomLongs, final long seed,
      final double maxConcurrencyError, final MemorySegment dstSeg) {
    super(lgNomLongs, seed, 1.0F, //p
      ResizeFactor.X1, //rf,
      dstSeg,
      null,
      false); //unionGadget

    volatileThetaLong_ = Long.MAX_VALUE;
    volatileEstimate_ = 0;
    exactLimit_ = ConcurrentSharedThetaSketch.computeExactLimit(1L << getLgNomLongs(),
        maxConcurrencyError);
    sharedPropagationInProgress_ = new AtomicBoolean(false);
    epoch_ = 0;
    initBgPropagationService();
  }

  ConcurrentDirectQuickSelectSketch(final UpdatableThetaSketch sketch, final long seed,
      final double maxConcurrencyError, final MemorySegment dstSeg) {
    super(sketch.getLgNomLongs(), seed, 1.0F, //p
        ResizeFactor.X1, //rf,
        dstSeg,
        null,
        false); //unionGadget

    exactLimit_ = ConcurrentSharedThetaSketch.computeExactLimit(1L << getLgNomLongs(),
        maxConcurrencyError);
    sharedPropagationInProgress_ = new AtomicBoolean(false);
    epoch_ = 0;
    initBgPropagationService();
    for (final long hashIn : sketch.getCache()) {
      propagate(hashIn);
    }
    wseg_.set(JAVA_LONG_UNALIGNED, THETA_LONG, sketch.getThetaLong());
    updateVolatileTheta();
    updateEstimationSnapshot();
  }

  //ThetaSketch overrides

  @Override
  public double getEstimate() {
    return volatileEstimate_;
  }

  @Override
  public boolean isEstimationMode() {
    return getRetainedEntries(false) > exactLimit_ || super.isEstimationMode();
  }

  @Override
  public byte[] toByteArray() {
    holdShared();
    try {
      return super.toByteArray();
    } finally {
      releaseShared();
    }
  }

  //UpdatableThetaSketch overrides

  /**
   * {@inheritDoc}
   * Waits until no propagation is in progress, so the count and the entries come from the same state.
   */
  @Override
  public CompactThetaSketch compact(final boolean dstOrdered, final MemorySegment dstWSeg) {
    holdShared();
    try {
      return super.compact(dstOrdered, dstWSeg);
    } finally {
      releaseShared();
    }
  }

  /**
   * {@inheritDoc}
   * Waits until no propagation is in progress, so the count and the entries come from the same state.
   */
  @Override
  public CompactThetaSketch compactTrimmed(final boolean dstOrdered, final MemorySegment dstWSeg) {
    holdShared();
    try {
      return super.compactTrimmed(dstOrdered, dstWSeg);
    } finally {
      releaseShared();
    }
  }

  @Override
  public UpdatableThetaSketch rebuild() {
    holdShared();
    try {
      super.rebuild();
      updateEstimationSnapshot();
    } finally {
      releaseShared();
    }
    return this;
  }

  /**
   * {@inheritDoc}
   * Takes care of mutual exclusion with propagation thread.
   */
  @Override
  public void reset() {
    holdShared();
    try {
      advanceEpoch();
      super.reset();
      volatileThetaLong_ = Long.MAX_VALUE;
      volatileEstimate_ = 0;
    } finally {
      releaseShared();
    }
  }

  @Override
  UpdateReturnState hashUpdate(final long hash) {
    final String msg = "No update method should be called directly to a shared theta sketch."
        + " Updating the shared sketch is only permitted through propagation from local sketches.";
    throw new UnsupportedOperationException(msg);
  }

  //ConcurrentSharedThetaSketch declarations

  @Override
  public long getExactLimit() {
    return exactLimit_;
  }

  @Override
  public boolean startEagerPropagation() {
    holdShared();
    return !isEstimationMode();// no eager propagation is allowed in estimation mode
  }

  @Override
  public void startBackgroundPropagation() {
    holdShared();
  }

  @Override
  public void endPropagation(final AtomicBoolean localPropagationInProgress,
      final boolean releaseSharedFlag) {
    //update volatile theta, uniques estimate and propagation flag
    updateVolatileTheta();
    updateEstimationSnapshot();
    if (releaseSharedFlag) {
      releaseShared();
    }
    if (localPropagationInProgress != null) {
      localPropagationInProgress.set(false); //clear local propagation flag
    }
  }

  @Override
  public long getVolatileTheta() {
    return volatileThetaLong_;
  }

  @Override
  public void awaitBgPropagation() {
    //The executor runs its tasks in order on one thread, so once this empty task has run,
    //every propagation submitted before it has finished. The executor may be shared with other
    //shared sketches, so it must not be shut down here.
    try {
      executorService_.submit(() -> { }).get();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    } catch (final ExecutionException e) {
      throw new SketchesStateException("Background propagation service failed: " + e.getCause());
    }
  }

  @Override
  public void initBgPropagationService() {
    executorService_ = ConcurrentPropagationService.getExecutorService(Thread.currentThread().threadId());
  }

  @Override
  public boolean propagate(final AtomicBoolean localPropagationInProgress,
                           final ThetaSketch sketchIn, final long singleHash) {
    final long epoch = epoch_;
    if (singleHash != NOT_SINGLE_HASH                   // namely, is a single hash and
        && getRetainedEntries(false) < exactLimit_) {   // a small sketch then propagate myself (blocking)
      if (!startEagerPropagation()) {
        endPropagation(localPropagationInProgress, true);
        return false;
      }
      if (!validateEpoch(epoch)) {
        endPropagation(null, true); // do not change local flag
        return true;
      }
      propagate(singleHash);
      endPropagation(localPropagationInProgress, true);
      return true;
    }
    // otherwise, be nonblocking, let background thread do the work
    final ConcurrentBackgroundThetaPropagation job = new ConcurrentBackgroundThetaPropagation(
        this, localPropagationInProgress, sketchIn, singleHash, epoch);
    executorService_.execute(job);
    return true;
  }

  @Override
  public void propagate(final long singleHash) {
    super.hashUpdate(singleHash);
  }

  @Override
  public void updateEstimationSnapshot() {
    volatileEstimate_ = super.getEstimate();
  }

  @Override
  public void updateVolatileTheta() {
    volatileThetaLong_ = getThetaLong();
  }

  @Override
  public boolean validateEpoch(final long epoch) {
    return epoch_ == epoch;
  }

  //Restricted

  /**
   * Waits until no other thread holds the shared sketch, then holds it.
   * Propagation, compact(), compactTrimmed(), toByteArray() and rebuild() all hold it.
   */
  private void holdShared() {
    while (!sharedPropagationInProgress_.compareAndSet(false, true)) { /* busy wait till free */ }
  }

  private void releaseShared() {
    sharedPropagationInProgress_.set(false);
  }

  /**
   * Advances the epoch, so a propagation invoked before a reset cannot affect the sketch after it.
   */
  @SuppressFBWarnings(value = {"AT_NONATOMIC_OPERATIONS_ON_SHARED_VARIABLE", "VO_VOLATILE_INCREMENT"},
      justification = "Likely False Positive, Fix Later")
  private void advanceEpoch() {
    // Called only while this thread holds the shared sketch, so no propagation runs concurrently.
    // Background jobs submitted before this point check the epoch once they hold the shared
    // sketch, and drop their data. Ignore the SpotBugs warnings.
    epoch_++;
  }

}
