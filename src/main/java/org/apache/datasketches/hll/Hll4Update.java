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

package org.apache.datasketches.hll;

import static org.apache.datasketches.hll.HllUtil.AUX_TOKEN;
import static org.apache.datasketches.hll.HllUtil.LG_AUX_ARR_INTS;

import org.apache.datasketches.common.SketchesStateException;

/**
 * Update process common to Heap Hll 4 and Direct Hll 4
 * @author Lee Rhodes
 * @author Kevin Lang
 */
final class Hll4Update {

  //Uses lgConfigK, curMin, numAtCurMin, auxMap
  //Only called by Hll4Array and DirectHll4Array
  //In C: two-registers.c Line 836 in "hhb_abstract_set_slot_if_new_value_bigger" non-sparse
  static void internalHll4Update(final AbstractHllArray host, final int slotNo,
      final int newValue) {
    assert ((0 <= slotNo) && (slotNo < (1 << host.getLgConfigK())));

    final int curMin = host.getCurMin();
    final int rawStoredOldNibble = host.getNibble(slotNo);  //could be 0
    final int lbOnOldValue = rawStoredOldNibble + curMin; //provable lower bound, could be 0

    if (newValue <= lbOnOldValue) { return; }
    //Thus: newValue > lbOnOldValue AND newValue > curMin

    AuxHashMap auxHashMap; // = host.getAuxHashMap();
    final int actualOldValue;
    final int shiftedNewValue; //value - curMin
    int newCurMin = curMin;
    HeapAuxHashMap newAuxMap = null; //only used if curMin changes

    //Based on whether we have an AUX_TOKEN and whether the shiftedNewValue is greater than
    // AUX_TOKEN, we have four cases for how to actually modify the data structure:
    // 1. (shiftedNewValue >= AUX_TOKEN) && (rawStoredOldNibble = AUX_TOKEN) //881:
    //    The byte array already contains aux token
    //    This is the case where old and new values are both exceptions.
    //    Therefore, the 4-bit array already is AUX_TOKEN. Only need to update auxMap
    // 2. (shiftedNewValue < AUX_TOKEN) && (rawStoredOldNibble = AUX_TOKEN) //885
    //    This is the (hypothetical) case where old value is an exception and the new one is not,
    //    which is impossible given that curMin has not changed here and the newValue > oldValue.
    // 3. (shiftedNewValue >= AUX_TOKEN) && (rawStoredOldNibble < AUX_TOKEN) //892
    //    This is the case where the old value is not an exception and the new value is.
    //    Therefore the AUX_TOKEN must be stored in the 4-bit array and the new value
    //    added to the exception table.
    // 4. (shiftedNewValue < AUX_TOKEN) && (rawStoredOldNibble < AUX_TOKEN) //897
    //    This is the case where neither the old value nor the new value is an exception.
    //    Therefore we just overwrite the 4-bit array with the shifted new value.

    if (rawStoredOldNibble == AUX_TOKEN) { //846 Note: This is rare and really hard to test!
      auxHashMap = host.getAuxHashMap(); //auxHashMap must already exist.
      assert auxHashMap != null;
      actualOldValue = auxHashMap.mustFindValueFor(slotNo);//lgtm [java/dereferenced-value-may-be-null]
      if (newValue <= actualOldValue) { return; }
      //We know that the array will be changed, but we haven't actually updated yet.
      //The old value is an exception, so it is larger than curMin, and curMin will not change.
      AbstractHllArray.hipAndKxQIncrementalUpdate(host, actualOldValue, newValue);
      shiftedNewValue = newValue - curMin;
      assert (shiftedNewValue >= 0);

      if (shiftedNewValue >= AUX_TOKEN) { //CASE 1:
        auxHashMap.mustReplace(slotNo, newValue); //lgtm [java/dereferenced-value-may-be-null]
      }
      //else                              //CASE 2: impossible

    } else { //rawStoredOldNibble < AUX_TOKEN
      actualOldValue = lbOnOldValue;
      shiftedNewValue = newValue - curMin;
      assert (shiftedNewValue >= 0);

      if ((actualOldValue == curMin) && (host.getNumAtCurMin() == 1)) {
        //This update will increase curMin. Allocate the new aux map before any change, in case the allocation fails.
        newCurMin = findNewCurMin(host, slotNo, newValue);
        newAuxMap = buildNewAuxMap(host, newCurMin, slotNo, newValue);
      }

      if (shiftedNewValue >= AUX_TOKEN) { //CASE 3: //892
        //The aux map can grow, so it is updated first. If that fails, the sketch stays the same.
        auxHashMap = host.getAuxHashMap();
        if (auxHashMap == null) {
          auxHashMap = host.getNewAuxHashMap();
          host.putAuxHashMap(auxHashMap, false);
        }
        auxHashMap.mustAdd(slotNo, newValue);
        AbstractHllArray.hipAndKxQIncrementalUpdate(host, actualOldValue, newValue);
        host.putNibble(slotNo, AUX_TOKEN);
      }
      else {                             // CASE 4: //897
        AbstractHllArray.hipAndKxQIncrementalUpdate(host, actualOldValue, newValue);
        host.putNibble(slotNo, shiftedNewValue);
      }
    }

    // We just changed the HLL array, so it might be time to change curMin
    if (actualOldValue == curMin) { //908
      assert (host.getNumAtCurMin() >= 1);
      host.decNumAtCurMin();
      if (host.getNumAtCurMin() == 0) {
        //increases curMin, replaces the aux table,
        // shifts values in 4-bit table, and recounts curMin
        shiftToBiggerCurMin(host, newCurMin, newAuxMap);
      }
    }
  }

  //Returns the smallest value of all the slots after slotNo, the last slot at curMin, is changed to newValue.
  private static int findNewCurMin(final AbstractHllArray host, final int slotNo, final int newValue) {
    final int configK = 1 << host.getLgConfigK();
    final int curMin = host.getCurMin();
    int min = newValue;
    //The result is almost always curMin + 1, which ends the search early.
    for (int i = 0; (i < configK) && (min > (curMin + 1)); i++) {
      if (i == slotNo) { continue; }
      final int nibble = host.getNibble(i);
      final int value = (nibble == AUX_TOKEN) ? host.getAuxHashMap().mustFindValueFor(i) : nibble + curMin;
      if (value < min) { min = value; }
    }
    return min;
  }

  //Returns the aux map for newCurMin with slotNo changed to newValue, or null if there will be no exceptions.
  //This does not change the host.
  private static HeapAuxHashMap buildNewAuxMap(final AbstractHllArray host, final int newCurMin,
      final int slotNo, final int newValue) {
    final int lgConfigK = host.getLgConfigK();
    final int configKmask = (1 << lgConfigK) - 1;
    HeapAuxHashMap newAuxMap = null; //Note: even in the direct case we use a heap aux map temporarily
    final AuxHashMap oldAuxMap = host.getAuxHashMap();
    if (oldAuxMap != null) {
      final PairIterator itr = oldAuxMap.getIterator();
      while (itr.nextValid()) {
        final int value = itr.getValue();
        if ((value - newCurMin) >= AUX_TOKEN) { //the exception remains an exception
          if (newAuxMap == null) { newAuxMap = new HeapAuxHashMap(LG_AUX_ARR_INTS[lgConfigK], lgConfigK); }
          newAuxMap.mustAdd(itr.getKey() & configKmask, value);
        }
      }
    }
    if ((newValue - newCurMin) >= AUX_TOKEN) {
      if (newAuxMap == null) { newAuxMap = new HeapAuxHashMap(LG_AUX_ARR_INTS[lgConfigK], lgConfigK); }
      newAuxMap.mustAdd(slotNo, newValue);
    }
    return newAuxMap;
  }

  //This scheme only works with two double registers (2 kxq values).
  //  HipAccum, kxq0 and kxq1 remain untouched.
  //  This changes curMin, numAtCurMin, hllByteArr and auxMap. It does not allocate any arrays.
  //Entering this routine assumes that all slots have valid nibbles > 0 and <= 15.
  //An AuxHashMap must exist if any values in the current hllByteArray are already 15.
  //In C: again-two-registers.c Lines 710 "hhb_shift_to_bigger_curmin", which increases curMin by 1 at a time.
  private static void shiftToBiggerCurMin(final AbstractHllArray host, final int newCurMin,
      final HeapAuxHashMap newAuxMap) {
    final int oldCurMin = host.getCurMin();
    final int delta = newCurMin - oldCurMin;
    assert delta > 0;
    final int configK = 1 << host.getLgConfigK();
    final AuxHashMap oldAuxMap = host.getAuxHashMap();

    int numAtNewCurMin = 0;
    int numAuxTokens = 0;

    // Walk through the slots of 4-bit array subtracting delta from the stored values. An AUX_TOKEN is left alone,
    // unless its value is not an exception anymore.
    // If oldStoredValue is less than delta it is an error.
    // If the new value is 0, we increment numAtNewCurMin.
    // Because getNibble is masked to 4 bits oldStoredValue can never be > 15 or negative
    for (int i = 0; i < configK; i++) { //724
      final int oldStoredNibble = host.getNibble(i);
      final int newShiftedVal;
      if (oldStoredNibble < AUX_TOKEN) {
        newShiftedVal = oldStoredNibble - delta;
        if (newShiftedVal < 0) {
          throw new SketchesStateException("Array slots cannot be less than the new curMin at this point.");
        }
      } else { //oldStoredNibble == AUX_TOKEN
        assert oldAuxMap != null : "AuxHashMap cannot be null at this point.";
        newShiftedVal = oldAuxMap.mustFindValueFor(i) - newCurMin;
        assert newShiftedVal >= 0;
        if (newShiftedVal >= AUX_TOKEN) {
          numAuxTokens++;
          continue;
        }
      }
      host.putNibble(i, newShiftedVal);
      if (newShiftedVal == 0) { numAtNewCurMin++; }
    }

    assert ((newAuxMap == null) ? 0 : newAuxMap.getAuxCount()) == numAuxTokens : "HLL tokens: " + numAuxTokens;
    host.putCurMin(newCurMin);
    host.putNumAtCurMin(numAtNewCurMin);
    host.putAuxHashMap(newAuxMap, false); //if we are direct, this will do the right thing
  } //end of shiftToBiggerCurMin

}
