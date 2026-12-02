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

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_FLOAT_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_SHORT_UNALIGNED;
import static org.apache.datasketches.common.Util.LS;
import static org.apache.datasketches.common.Util.zeroPad;

import java.lang.foreign.MemorySegment;

import org.apache.datasketches.common.Family;
import org.apache.datasketches.common.ResizeFactor;
import org.apache.datasketches.common.SketchesArgumentException;
import org.apache.datasketches.common.Util;

//@formatter:off

/**
 * This class defines the preamble data structure and provides basic utilities for some of the key
 * fields.
 *
 * <p>The intent of the design of this class was to isolate the detailed knowledge of the bit and
 * byte layout of the serialized form of the sketches derived from the ThetaSketch class into one place.
 * This allows the possibility of the introduction of different serialization
 * schemes with minimal impact on the rest of the library.</p>
 *
 * <p>
 * MAP: Low significance bytes of this <i>long</i> data structure are on the right. However, the
 * multi-byte integers (<i>int</i> and <i>long</i>) are stored in native byte order. The
 * <i>byte</i> values are treated as unsigned.</p>
 *
 * <p>An empty CompactThetaSketch only requires 8 bytes.
 * Flags: notSI, Ordered*, Compact, Empty*, ReadOnly, LE.
 * (*) Earlier versions did not set these.</p>
 *
 * <pre>
 * Long || Start Byte Adr:
 * Adr:
 *      ||    7   |    6   |    5   |    4   |    3   |    2   |    1   |     0              |
 *  0   ||    Seed Hash    | Flags  |        |        | FamID  | SerVer |     PreLongs = 1   |
 * </pre>
 *
 * <p>A SingleItemThetaSketch (extends CompactThetaSketch) requires an 8 byte preamble plus a single
 * hash item of 8 bytes. Flags: SingleItem*, Ordered, Compact, notEmpty, ReadOnly, LE.
 * (*) Earlier versions did not set these.</p>
 *
 * <pre>
 * Long || Start Byte Adr:
 * Adr:
 *      ||    7   |    6   |    5   |    4   |    3   |    2   |    1   |     0              |
 *  0   ||    Seed Hash    | Flags  |        |        | FamID  | SerVer |     PreLongs = 1   |
 *
 *      ||   15   |   14   |   13   |   12   |   11   |   10   |    9   |     8              |
 *  1   ||---------------------------Single long hash----------------------------------------|
 * </pre>
 *
 * <p>An exact (non-estimating) CompactThetaSketch requires 16 bytes of preamble plus a compact array of
 * longs.</p>
 *
 * <pre>
 * Long || Start Byte Adr:
 * Adr:
 *      ||    7   |    6   |    5   |    4   |    3   |    2   |    1   |     0              |
 *  0   ||    Seed Hash    | Flags  |        |        | FamID  | SerVer |     PreLongs = 2   |
 *
 *      ||   15   |   14   |   13   |   12   |   11   |   10   |    9   |     8              |
 *  1   ||-----------------p-----------------|----------Retained Entries Count---------------|
 *
 *      ||   23   |   22   |   21    |  20   |   19   |   18   |   17   |    16              |
 *  2   ||----------------------Start of Compact Long Array----------------------------------|
 * </pre>
 *
 * <p>An estimating CompactThetaSketch requires 24 bytes of preamble plus a compact array of longs.</p>
 *
 * <pre>
 * Long || Start Byte Adr:
 * Adr:
 *      ||    7   |    6   |    5   |    4   |    3   |    2   |    1   |     0              |
 *  0   ||    Seed Hash    | Flags  |        |        | FamID  | SerVer |     PreLongs = 3   |
 *
 *      ||   15   |   14   |   13   |   12   |   11   |   10   |    9   |     8              |
 *  1   ||-----------------p-----------------|----------Retained Entries Count---------------|
 *
 *      ||   23   |   22   |   21    |  20   |   19   |   18   |   17   |    16              |
 *  2   ||------------------------------THETA_LONG-------------------------------------------|
 *
 *      ||   31   |   30   |   29   |   28   |   27   |   26   |   25   |    24              |
 *  3   ||----------------------Start of Compact Long Array----------------------------------|
 *  </pre>
 *
 * <p>The compressed CompactThetaSketch has 8 bytes of preamble in exact mode because theta can
 * be assumed to be 1.0. In estimating mode, the 2nd 8 bytes is Theta as a Long. The following
 * table assumes estimating mode. In any case the number of retained entries starts immediately
 * after, followed immediately by the delta encoded compressed byte array.</p>
 * Unique to this table:
 * <ul><li>Byte 3: entryBits (entBits): max number of bits for any one 64 bit hash not
 * including leading zeros. A value in the range [1,63].</li>
 * <li>Byte 4: numEntriesBytes (numEB): number of bytes required to hold the integer of number
 * of retained entries not including leading zero bytes. A value in the range [1,4].</li>
 * <li>The number of retained entries is stored starting at byte 16 (assuming estimating mode)
 * and may extend through bytes 17, 18 and 19. In any case, the delta encoded compressed array
 * starts immediately after and could start at byte 17, 18, 19 or 20.</li>
 * </ul>
 *
 * <pre>
 * Long || Start Byte Adr:
 * Adr:
 *      ||    7   |    6   |    5   |    4   |    3   |    2   |    1     |   0              |
 *  0   ||    Seed Hash    | Flags  | numEB  | entBits| FamID  | SerVer=4 |   PreLongs = 3   |
 *
 *      ||   15   |   14   |   13   |   12   |   11   |   10   |    9     |   8              |
 *  1   ||------------------------------THETA_LONG-------------------------------------------| (only if estimating)
 *
 *      ||        |        |        |   20   |  (19)  |  (18)  |  (17)    |  16              |
 *  2   ||--------Retained Entries stored as 1 to 4 bytes in bytes 16-19---------------------|
 *
 *      ||        |        |        |        |        |        |          |                  |
 *  3   ||--------Delta encoded compressed byte array starts at bytes 17-20------------------|
 *  </pre>
 *
 * <p>The UpdatableThetaSketch and AlphaSketch require 24 bytes of preamble followed by a non-compact
 * array of longs representing a hash table.</p>
 *
 * <p>The following table applies to both the Theta UpdatableThetaSketch and the AlphaSketch</p>
 * <pre>
 * Long || Start Byte Adr:
 * Adr:
 *      ||    7   |    6   |    5   |    4   |    3   |    2   |    1   |     0              |
 *  0   ||    Seed Hash    | Flags  |  LgArr |  lgNom | FamID  | SerVer | RF, PreLongs = 3   |
 *
 *      ||   15   |   14   |   13   |   12   |   11   |   10   |    9   |     8              |
 *  1   ||-----------------p-----------------|----------Retained Entries Count---------------|
 *
 *      ||   23   |   22   |   21    |  20   |   19   |   18   |   17   |    16              |
 *  2   ||------------------------------THETA_LONG-------------------------------------------|
 *
 *      ||   31   |   30   |   29   |   28   |   27   |   26   |   25   |    24              |
 *  3   ||----------------------Start of Hash Table of longs---------------------------------|
 *  </pre>
 *
 * <p>ThetaUnion objects require 32 bytes of preamble plus a non-compact array of longs representing a
 * hash table.</p>
 *
 * <pre>
 * Long || Start Byte Adr:
 * Adr:
 *      ||    7   |    6   |    5   |    4   |    3   |    2   |    1   |     0              |
 *  0   ||    Seed Hash    | Flags  |  LgArr |  lgNom | FamID  | SerVer | RF, PreLongs = 4   |
 *
 *      ||   15   |   14   |   13   |   12   |   11   |   10   |    9   |     8              |
 *  1   ||-----------------p-----------------|----------Retained Entries Count---------------|
 *
 *      ||   23   |   22   |   21    |  20   |   19   |   18   |   17   |    16              |
 *  2   ||------------------------------THETA_LONG-------------------------------------------|
 *
 *      ||   31   |   30   |   29   |   28   |   27   |   26   |   25   |    24              |
 *  3   ||---------------------------UNION THETA LONG----------------------------------------|
 *
 *      ||   39   |   38   |   37   |   36   |   35   |   34   |   33   |    32              |
 *  4   ||----------------------Start of Hash Table of longs---------------------------------|
 *
 *  </pre>
 *
 *  @author Lee Rhodes
 */
final class PreambleUtil {

  private PreambleUtil() {}

  // ###### DO NOT MESS WITH THIS FROM HERE ...
  // Preamble byte Addresses
  static final int PREAMBLE_LONGS_BYTE        = 0; //lower 6 bits in byte 0.
  static final int LG_RESIZE_FACTOR_BIT       = 6; //upper 2 bits in byte 0. Used by Update, Alpha, not used by compact, direct
  static final int SER_VER_BYTE               = 1;
  static final int FAMILY_BYTE                = 2;
  static final int LG_NOM_LONGS_BYTE          = 3; //not used by compact
  static final int LG_ARR_LONGS_BYTE          = 4; //not used by compact
  static final int FLAGS_BYTE                 = 5;
  static final int SEED_HASH_SHORT            = 6;  //byte 6,7
  static final int RETAINED_ENTRIES_INT       = 8;  //8 byte aligned
  static final int P_FLOAT                    = 12; //4 byte aligned, not used by compact
  static final int THETA_LONG                 = 16; //8-byte aligned
  static final int UNION_THETA_LONG           = 24; //8-byte aligned, only used by ThetaUnion

  // flag byte bit masks
  static final int RESERVED_FLAG_MASK   = 1; //Bit 0: 0x1: Reserved, no longer used. Was BigEndian
  static final int READ_ONLY_FLAG_MASK  = 2; //Bit 1: 0x2:
  static final int EMPTY_FLAG_MASK      = 4; //Bit 2: 0x4:
  static final int COMPACT_FLAG_MASK    = 8; //Bit 3: 0x8:
  static final int ORDERED_FLAG_MASK    = 16;//Bit 4: 0x10:
  static final int SINGLEITEM_FLAG_MASK = 32;//Bit 5: 0x20:
  //The last 2 bits (Bit 6,7) of the flags byte are reserved and assumed to be zero.

  //Other constants
  static final int SER_VER                    = 3;
  static final int SER_VER_COMPRESSED         = 4;

  // serial version 4 compressed ordered sketch, not empty, not single item
  static final int ENTRY_BITS_BYTE_V4         = 3; // number of bits packed in deltas between hashes
  static final int NUM_ENTRIES_BYTES_BYTE_V4  = 4; // number of bytes used for the number of entries
  static final int THETA_LONG_V4              = 8; //8-byte aligned

  /**
   * Computes the number of bytes required for an updatable sketch using a hash-table cache.
   * This does not apply for compact sketches.
   * @param lgArrLongs log2(current hash-table size)
   * @param preambleLongs current preamble size
   * @return the size in bytes
   */
  static int getUpdatableSegBytes(final int lgArrLongs, final int preambleLongs) {
    return (8 << lgArrLongs) + (preambleLongs << 3);
  }

  // STRINGS

  /**
   * Returns a human readable string summary of the preamble state of the given byte array.
   * Used primarily in testing.
   *
   * @param byteArr the given byte array.
   * @return the summary preamble string.
   */
  static String preambleToString(final byte[] byteArr) {
    final MemorySegment seg = MemorySegment.ofArray(byteArr);
    return preambleToString(seg);
  }

  /**
   * Returns a human readable string summary of the preamble state of the given MemorySegment.
   * Note: other than making sure that the given MemorySegment size is large
   * enough for just the preamble, this does not do much value checking of the contents of the
   * preamble as this is primarily a tool for debugging the preamble visually.
   *
   * @param seg the given MemorySegment.
   * @return the summary preamble string.
   */
  static String preambleToString(final MemorySegment seg) {
    final int preLongs = checkSegPreambleCap(seg);
    final int rfId = extractLgResizeFactor(seg);
    final ResizeFactor rf = ResizeFactor.getRF(rfId);
    final int serVer = extractSerVer(seg);
    final int familyId = extractFamilyID(seg);
    final Family family = Family.idToFamily(familyId);
    final int lgNomLongs = extractLgNomLongs(seg);
    final int lgArrLongs = extractLgArrLongs(seg);

    //Flags
    final int flags = extractFlags(seg);
    final String flagsStr = flags + ", 0x" + Integer.toHexString(flags) + ", "
        + zeroPad(Integer.toBinaryString(flags), 8);
    final boolean readOnly = (flags & READ_ONLY_FLAG_MASK) > 0;
    final boolean empty = (flags & EMPTY_FLAG_MASK) > 0;
    final boolean compact = (flags & COMPACT_FLAG_MASK) > 0;
    final boolean ordered = (flags & ORDERED_FLAG_MASK) > 0;
    final boolean singleItem = (flags & SINGLEITEM_FLAG_MASK) > 0; //!empty && (preLongs == 1);

    final int seedHash = extractSeedHash(seg);

    //assumes preLongs == 1; empty or singleItem
    int curCount = empty ? 0 : 1;
    float p = (float) 1.0;            //preLongs 1 or 2
    long thetaLong = Long.MAX_VALUE;  //preLongs 1 or 2
    long thetaULong = thetaLong;      //preLongs 1, 2 or 3

    if (preLongs == 2) { //exact (non-estimating) CompactThetaSketch
      curCount = extractCurCount(seg);
      p = extractP(seg);
    }
    else if (preLongs == 3) { //UpdatableThetaSketch
      curCount = extractCurCount(seg);
      p = extractP(seg);
      thetaLong = extractThetaLong(seg);
      thetaULong = thetaLong;
    }
    else if (preLongs == 4) { //ThetaUnion
      curCount = extractCurCount(seg);
      p = extractP(seg);
      thetaLong = extractThetaLong(seg);
      thetaULong = extractUnionThetaLong(seg);
    }
    //else the same as an empty sketch or singleItem

    final double thetaDbl = thetaLong / Util.LONG_MAX_VALUE_AS_DOUBLE;
    final String thetaHex = zeroPad(Long.toHexString(thetaLong), 16);
    final double thetaUDbl = thetaULong / Util.LONG_MAX_VALUE_AS_DOUBLE;
    final String thetaUHex = zeroPad(Long.toHexString(thetaULong), 16);

    final StringBuilder sb = new StringBuilder();
    sb.append(LS);
    sb.append("### SKETCH PREAMBLE SUMMARY:").append(LS);
    sb.append("Byte  0: Preamble Longs       : ").append(preLongs).append(LS);
    sb.append("Byte  0: ResizeFactor         : ").append(rfId + ", " + rf.toString()).append(LS);
    sb.append("Byte  1: Serialization Version: ").append(serVer).append(LS);
    sb.append("Byte  2: Family               : ").append(familyId + ", " + family.toString()).append(LS);
    sb.append("Byte  3: LgNomLongs, LgK      : ").append(lgNomLongs).append(LS);
    sb.append("Byte  4: LgArrLongs           : ").append(lgArrLongs).append(LS);
    sb.append("Byte  5: Flags Field          : ").append(flagsStr).append(LS);
    sb.append("  Bit Flag Name               : State:").append(LS);
    sb.append("    0 RESERVED                : ").append(LS);
    sb.append("    1 READ_ONLY               : ").append(readOnly).append(LS);
    sb.append("    2 EMPTY                   : ").append(empty).append(LS);
    sb.append("    3 COMPACT                 : ").append(compact).append(LS);
    sb.append("    4 ORDERED                 : ").append(ordered).append(LS);
    sb.append("    5 SINGLE_ITEM             : ").append(singleItem).append(LS);
    sb.append("Bytes 6-7  : Seed Hash Hex    : ").append(Integer.toHexString(seedHash)).append(LS);
    if (preLongs == 1) {
      sb.append(" --ABSENT FIELDS, ASSUMED:").append(LS);
      sb.append("Bytes 8-11 : CurrentCount     : ").append(curCount).append(LS);
      sb.append("Bytes 12-15: P                : ").append(p).append(LS);
      sb.append("Bytes 16-23: Theta (double)   : ").append(thetaDbl).append(LS);
      sb.append("             Theta (long)     : ").append(thetaLong).append(LS);
      sb.append("             Theta (long,hex) : ").append(thetaHex).append(LS);
    }
    else if (preLongs == 2) {
      sb.append("Bytes 8-11 : CurrentCount     : ").append(curCount).append(LS);
      sb.append("Bytes 12-15: P                : ").append(p).append(LS);
      sb.append(" --ABSENT, ASSUMED:").append(LS);
      sb.append("Bytes 16-23: Theta (double)   : ").append(thetaDbl).append(LS);
      sb.append("             Theta (long)     : ").append(thetaLong).append(LS);
      sb.append("             Theta (long,hex) : ").append(thetaHex).append(LS);
    }
    else if (preLongs == 3) {
      sb.append("Bytes 8-11 : CurrentCount     : ").append(curCount).append(LS);
      sb.append("Bytes 12-15: P                : ").append(p).append(LS);
      sb.append("Bytes 16-23: Theta (double)   : ").append(thetaDbl).append(LS);
      sb.append("             Theta (long)     : ").append(thetaLong).append(LS);
      sb.append("             Theta (long,hex) : ").append(thetaHex).append(LS);
      if (serVer == 4) {
        sb.append(  "TOTAL Storage Bytes         : ").append(seg.byteSize()).append(LS);
        sb.append("### END SKETCH PREAMBLE SUMMARY").append(LS);
        return sb.toString();
      }
    }
    else { //preLongs == 4 (ThetaUnion)
      sb.append("Bytes 8-11 : CurrentCount     : ").append(curCount).append(LS);
      sb.append("Bytes 12-15: P                : ").append(p).append(LS);
      sb.append("Bytes 16-23: Theta (double)   : ").append(thetaDbl).append(LS);
      sb.append("             Theta (long)     : ").append(thetaLong).append(LS);
      sb.append("             Theta (long,hex) : ").append(thetaHex).append(LS);
      sb.append("Bytes 25-31: ThetaU (double)  : ").append(thetaUDbl).append(LS);
      sb.append("             ThetaU (long)    : ").append(thetaULong).append(LS);
      sb.append("             ThetaU (long,hex): ").append(thetaUHex).append(LS);
    }
    sb.append(  "Preamble Bytes                : ").append(preLongs * 8).append(LS);
    sb.append(  "Retained Data Bytes           : ").append(curCount * 8).append(LS);
    sb.append(  "TOTAL Storage Bytes           : ").append(seg.byteSize()).append(LS);
    sb.append("### END SKETCH PREAMBLE SUMMARY").append(LS);
    return sb.toString();
  }

  //@formatter:on

  static int extractPreLongs(final MemorySegment seg) {
    return seg.get(JAVA_BYTE, PREAMBLE_LONGS_BYTE) & 0X3F;
  }

  static int extractLgResizeFactor(final MemorySegment seg) {
    return seg.get(JAVA_BYTE, PREAMBLE_LONGS_BYTE) >>> LG_RESIZE_FACTOR_BIT & 0X3;
  }

  static int extractSerVer(final MemorySegment seg) {
    return seg.get(JAVA_BYTE, SER_VER_BYTE) & 0XFF;
  }

  static int extractFamilyID(final MemorySegment seg) {
    return seg.get(JAVA_BYTE, FAMILY_BYTE) & 0XFF;
  }

  static int extractLgNomLongs(final MemorySegment seg) {
    return seg.get(JAVA_BYTE, LG_NOM_LONGS_BYTE) & 0XFF;
  }

  static int extractLgArrLongs(final MemorySegment seg) {
    return seg.get(JAVA_BYTE, LG_ARR_LONGS_BYTE) & 0XFF;
  }

  static int extractFlags(final MemorySegment seg) {
    return seg.get(JAVA_BYTE, FLAGS_BYTE) & 0XFF;
  }

  static int extractSeedHash(final MemorySegment seg) {
    return seg.get(JAVA_SHORT_UNALIGNED, SEED_HASH_SHORT) & 0XFFFF;
  }

  static int extractCurCount(final MemorySegment seg) {
    return seg.get(JAVA_INT_UNALIGNED, RETAINED_ENTRIES_INT);
  }

  static float extractP(final MemorySegment seg) {
    return seg.get(JAVA_FLOAT_UNALIGNED, P_FLOAT);
  }

  static long extractThetaLong(final MemorySegment seg) {
    return seg.get(JAVA_LONG_UNALIGNED, THETA_LONG);
  }

  static long extractUnionThetaLong(final MemorySegment seg) {
    return seg.get(JAVA_LONG_UNALIGNED, UNION_THETA_LONG);
  }

  static int extractEntryBitsV4(final MemorySegment seg) {
    return seg.get(JAVA_BYTE, ENTRY_BITS_BYTE_V4) & 0XFF;
  }

  static int extractNumEntriesBytesV4(final MemorySegment seg) {
    return seg.get(JAVA_BYTE, NUM_ENTRIES_BYTES_BYTE_V4) & 0XFF;
  }

  static long extractThetaLongV4(final MemorySegment seg) {
    return seg.get(JAVA_LONG_UNALIGNED, THETA_LONG_V4);
  }

  /**
   * Sets PreLongs in the low 6 bits and sets LgRF in the upper 2 bits = 0.
   * @param seg the target MemorySegment
   * @param preLongs the given number of preamble longs
   */
  static void insertPreLongs(final MemorySegment seg, final int preLongs) {
    seg.set(JAVA_BYTE, PREAMBLE_LONGS_BYTE, (byte) (preLongs & 0X3F));
  }

  /**
   * Sets the top 2 lgRF bits and does not affect the lower 6 bits (PreLongs).
   * To work properly, this should be called after insertPreLongs().
   * @param seg the target MemorySegment
   * @param rf the given lgRF bits
   */
  static void insertLgResizeFactor(final MemorySegment seg, final int rf) {
    final int curByte = seg.get(JAVA_BYTE, PREAMBLE_LONGS_BYTE) & 0xFF;
    final int shift = LG_RESIZE_FACTOR_BIT; // shift in bits
    final int mask = 3;
    final byte newByte = (byte) (((rf & mask) << shift) | (~(mask << shift) & curByte));
    seg.set(JAVA_BYTE, PREAMBLE_LONGS_BYTE, newByte);
  }

  static void insertSerVer(final MemorySegment seg, final int serVer) {
    seg.set(JAVA_BYTE, SER_VER_BYTE, (byte) serVer);
  }

  static void insertFamilyID(final MemorySegment seg, final int famId) {
    seg.set(JAVA_BYTE, FAMILY_BYTE, (byte) famId);
  }

  static void insertLgNomLongs(final MemorySegment seg, final int lgNomLongs) {
    seg.set(JAVA_BYTE, LG_NOM_LONGS_BYTE, (byte) lgNomLongs);
  }

  static void insertLgArrLongs(final MemorySegment seg, final int lgArrLongs) {
    seg.set(JAVA_BYTE, LG_ARR_LONGS_BYTE, (byte) lgArrLongs);
  }

  static void insertFlags(final MemorySegment seg, final int flags) {
    seg.set(JAVA_BYTE, FLAGS_BYTE, (byte) flags);
  }

  static void insertSeedHash(final MemorySegment seg, final int seedHash) {
    seg.set(JAVA_SHORT_UNALIGNED, SEED_HASH_SHORT, (short) seedHash);
  }

  static void insertCurCount(final MemorySegment seg, final int curCount) {
    seg.set(JAVA_INT_UNALIGNED, RETAINED_ENTRIES_INT, curCount);
  }

  static void insertP(final MemorySegment seg, final float p) {
    seg.set(JAVA_FLOAT_UNALIGNED, P_FLOAT, p);
  }

  static void insertThetaLong(final MemorySegment seg, final long thetaLong) {
    seg.set(JAVA_LONG_UNALIGNED, THETA_LONG, thetaLong);
  }

  static void insertUnionThetaLong(final MemorySegment seg, final long unionThetaLong) {
    seg.set(JAVA_LONG_UNALIGNED, UNION_THETA_LONG, unionThetaLong);
  }

  static void setEmpty(final MemorySegment seg) {
    int flags = seg.get(JAVA_BYTE, FLAGS_BYTE) & 0XFF;
    flags |= EMPTY_FLAG_MASK;
    seg.set(JAVA_BYTE, FLAGS_BYTE, (byte) flags);
  }

  static void clearEmpty(final MemorySegment seg) {
    int flags = seg.get(JAVA_BYTE, FLAGS_BYTE) & 0XFF;
    flags &= ~EMPTY_FLAG_MASK;
    seg.set(JAVA_BYTE, FLAGS_BYTE, (byte) flags);
  }

  static boolean isEmptyFlag(final MemorySegment seg) {
    return (extractFlags(seg) & EMPTY_FLAG_MASK) > 0;
  }

  /**
   * Checks MemorySegment for capacity to hold the preamble and returns the extracted preLongs.
   * @param seg the given MemorySegment
   * @return the extracted prelongs value.
   */
  static int checkSegPreambleCap(final MemorySegment seg) {
    try {
      final int preLongs = extractPreLongs(seg);
      final int required = Math.max(preLongs << 3, 8);
      final long cap = seg.byteSize();
      if (cap < required) { throwNotBigEnough(cap, required); }
      return preLongs;
    } catch (IndexOutOfBoundsException e) { //thrown by MemorySegment
      throw new SketchesArgumentException("Possible Corruption: Given MemorySegment is empty.");
    }
  }

  /**
   * Checks that a serial version 3 compact image, which is not empty and not a single item, holds the
   * number of hashes it declares, before anything is allocated or read from it.
   * @param seg the compact image
   * @throws SketchesArgumentException if the image is too small or the count is invalid
   */
  static void checkCompactImage(final MemorySegment seg) {
    final int preLongs = checkSegPreambleCap(seg);
    final int curCount = (preLongs > 1) ? extractCurCount(seg) : 1;
    final long reqBytes = ((long) preLongs << 3) + ((long) curCount << 3);
    if ((curCount < 0) || (seg.byteSize() < reqBytes)) {
      throw new SketchesArgumentException("Possible corruption: curCount " + curCount
          + " needs " + reqBytes + " bytes, MemorySegment has " + seg.byteSize());
    }
    if (preLongs > 2) { checkThetaLong(extractThetaLong(seg)); }
  }

  /**
   * Checks a theta read from an image. Theta is greater than zero and at most one, so as a long it is
   * in [1, Long.MAX_VALUE].
   * @param thetaLong theta as a long
   * @return the given thetaLong
   * @throws SketchesArgumentException if thetaLong is zero or negative
   */
  static long checkThetaLong(final long thetaLong) {
    if (thetaLong <= 0) {
      throw new SketchesArgumentException("Possible corruption: theta must be greater than 0, thetaLong: "
          + thetaLong);
    }
    return thetaLong;
  }

  /**
   * Checks that a serial version 4 (compressed) compact image holds the number of entries it
   * declares, before anything is allocated or read from it.
   * @param seg the compressed compact image
   * @throws SketchesArgumentException if the image is too small or its fields are invalid
   */
  static void checkCompressedImage(final MemorySegment seg) {
    final int preLongs = checkSegPreambleCap(seg);
    final int entryBits = extractEntryBitsV4(seg);
    final int numEntriesBytes = extractNumEntriesBytesV4(seg);
    if ((preLongs < 1) || (preLongs > 2) || (entryBits < 1) || (entryBits > 63)
        || (numEntriesBytes < 1) || (numEntriesBytes > 4)) {
      throw new SketchesArgumentException("Possible corruption: preLongs: " + preLongs
          + ", entryBits: " + entryBits + ", numEntriesBytes: " + numEntriesBytes);
    }
    final int offsetBytes = preLongs << 3;
    Util.checkBounds(0, offsetBytes + numEntriesBytes, seg.byteSize());
    long numEntries = 0;
    for (int i = 0; i < numEntriesBytes; i++) {
      numEntries |= (long) Byte.toUnsignedInt(seg.get(JAVA_BYTE, offsetBytes + i)) << (i << 3);
    }
    if (numEntries > Integer.MAX_VALUE) {
      throw new SketchesArgumentException("Possible corruption: numEntries: " + numEntries);
    }
    final long packedBytes = ((numEntries * entryBits) + 7) >>> 3;
    Util.checkBounds(offsetBytes + numEntriesBytes, packedBytes, seg.byteSize());
    if (preLongs > 1) { checkThetaLong(extractThetaLongV4(seg)); }
  }

  static short checkSegmentSeedHash(final MemorySegment seg, final long seed) {
    final short seedHashSeg = (short) extractSeedHash(seg);
    Util.checkSeedHashes(seedHashSeg, Util.computeSeedHash(seed)); //throws if bad seedHash
    return seedHashSeg;
  }

  private static void throwNotBigEnough(final long cap, final long required) {
    throw new SketchesArgumentException(
        "Possible Corruption: Size of MemorySegment not large enough: Size: " + cap
          + " < Required: " + required);
  }

  static int wholeBytesToHoldBits(final int bits) {
    return (bits >>> 3) + ((bits & 7) > 0 ? 1 : 0);
  }
}
