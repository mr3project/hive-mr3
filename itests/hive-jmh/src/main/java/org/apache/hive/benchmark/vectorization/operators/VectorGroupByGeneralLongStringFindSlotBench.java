/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hive.benchmark.vectorization.operators;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;

import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.hadoop.hive.ql.exec.vector.expressions.IdentityExpression;
import org.apache.hadoop.hive.ql.exec.vector.expressions.StringExpr;
import org.apache.hadoop.hive.ql.exec.vector.expressions.VectorExpression;
import org.apache.hadoop.hive.ql.exec.vector.wrapper.VectorHashKeyWrapperBase;
import org.apache.hadoop.hive.ql.exec.vector.wrapper.VectorHashKeyWrapperBatch;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Times the two findSlot implementations on identical table contents and input row views.
 * The score is nanoseconds per lookup. Key hashing, mask construction, and inserts are setup work.
 * Use {@code -p stringColumns=8} to run the same comparison with a two-byte mask.
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(2)
public class VectorGroupByGeneralLongStringFindSlotBench {
  private static final int BUCKET_COUNT = 1 << 14;
  private static final int ENTRY_COUNT = BUCKET_COUNT * 3 / 4;
  private static final int PROBE_COUNT = VectorizedRowBatch.DEFAULT_SIZE;
  private static final int INPUT_STRING_START = 3;

  @Param("4")
  public int stringColumns;

  @Param({"8", "64"})
  public int stringLength;

  @Param({"0", "50"})
  public int stringNullPercent;

  @Param({"75", "100"})
  public int hitPercent;

  private int[] longKeyIndices;
  private int[] stringKeyIndices;
  private int longCount;
  private int stringCount;
  private int nullMaskBytes;
  private int[] buckets;
  private int[] next;
  private int[] hashCodes;
  private byte[] nullMasks;
  private long[] longKeys;
  private byte[][] stringKeys;
  private int numUsed;
  // The fixture has no removals, so the free-list head stays zero.
  private int freeList;

  private VectorHashKeyWrapperBase[] probeKeys;
  private byte[][] probeMasks;
  private int[] probeHashes;

  @Setup
  public void setup() throws HiveException {
    checkArgument(stringColumns >= 2, "The general layout needs at least two string columns");
    checkArgument(stringLength >= 0, "String length must be nonnegative");
    checkArgument(stringNullPercent >= 0 && stringNullPercent <= 100, "Invalid string null percentage");
    checkArgument(hitPercent >= 0 && hitPercent <= 100, "Invalid hit percentage");

    TypeInfo[] types = new TypeInfo[2 + stringColumns];
    Arrays.fill(types, TypeInfoFactory.stringTypeInfo);
    types[0] = TypeInfoFactory.longTypeInfo;
    types[2] = TypeInfoFactory.longTypeInfo;
    VectorExpression[] expressions = new VectorExpression[types.length];
    for (int i = 0; i < expressions.length; ++i) {
      expressions[i] = new IdentityExpression(i);
    }
    VectorHashKeyWrapperBatch layout = VectorHashKeyWrapperBatch.compileKeyWrapperBatch(expressions, types);
    longKeyIndices = layout.longIndices;
    stringKeyIndices = layout.stringIndices;
    longCount = longKeyIndices.length;
    stringCount = stringKeyIndices.length;
    nullMaskBytes = (types.length + 7) >>> 3;
    probeKeys = layout.getVectorHashKeyWrappers();
    probeMasks = new byte[PROBE_COUNT][];
    probeHashes = new int[PROBE_COUNT];

    buckets = new int[BUCKET_COUNT];
    next = new int[ENTRY_COUNT];
    hashCodes = new int[ENTRY_COUNT];
    nullMasks = new byte[ENTRY_COUNT * nullMaskBytes];
    longKeys = new long[ENTRY_COUNT * longCount];
    stringKeys = new byte[ENTRY_COUNT * stringCount][];
    numUsed = ENTRY_COUNT;
    freeList = 0;
    populateTable(new Random(1));
    populateProbes(new Random(2));
  }

  private void populateTable(Random random) {
    VectorHashKeyWrapperBase key = probeKeys[0];
    for (int slot = 0; slot < numUsed; ++slot) {
      int longOffset = slot * longCount;
      longKeys[longOffset] = slot;
      longKeys[longOffset + 1] = random.nextLong();
      for (int i = 0; i < stringCount; ++i) {
        if (random.nextInt(100) < stringNullPercent) {
          int keyIndex = stringKeyIndices[i];
          nullMasks[slot * nullMaskBytes + (keyIndex >>> 3)] |= (byte) (1 << (keyIndex & 7));
        } else {
          byte[] bytes = new byte[stringLength];
          random.nextBytes(bytes);
          stringKeys[slot * stringCount + i] = bytes;
        }
      }
      assignProbeKey(key, slot, longKeys[longOffset]);
      int hashCode = key.hashCode();
      hashCodes[slot] = hashCode;
      int bucket = hashCode & (buckets.length - 1);
      next[slot] = buckets[bucket];
      buckets[bucket] = slot + 1;
    }
  }

  private void populateProbes(Random random) {
    int hitsRemaining = PROBE_COUNT * hitPercent / 100;
    for (int i = 0; i < PROBE_COUNT; ++i) {
      int slot = random.nextInt(numUsed);
      boolean hit = random.nextInt(PROBE_COUNT - i) < hitsRemaining;
      if (hit) {
        --hitsRemaining;
      }
      // Changing the first long makes a miss while keeping the strings and NULL flags identical.
      long firstLong = hit ? longKeys[slot * longCount] : numUsed + i;
      VectorHashKeyWrapperBase key = probeKeys[i];
      assignProbeKey(key, slot, firstLong);
      int maskOffset = slot * nullMaskBytes;
      byte[] mask = Arrays.copyOfRange(nullMasks, maskOffset, maskOffset + nullMaskBytes);
      int hashCode = key.hashCode();
      probeMasks[i] = mask;
      probeHashes[i] = hashCode;

      int expectedSlot = hit ? slot : ~numUsed;
      checkState(findSlotBefore(key, mask, hashCode) == expectedSlot, "Wrong baseline result for probe %s", i);
      checkState(findSlotAfter(key, mask, hashCode) == expectedSlot, "Wrong optimized result for probe %s", i);
    }
  }

  private void assignProbeKey(VectorHashKeyWrapperBase key, int slot, long firstLong) {
    key.clearIsNull();
    key.assignLong(longKeyIndices[0], 0, firstLong);
    key.assignLong(longKeyIndices[1], 1, longKeys[slot * longCount + 1]);
    for (int i = 0; i < stringCount; ++i) {
      byte[] bytes = stringKeys[slot * stringCount + i];
      if (bytes == null) {
        key.assignNullString(stringKeyIndices[i], i);
      } else {
        byte[] input = new byte[INPUT_STRING_START + bytes.length];
        System.arraycopy(bytes, 0, input, INPUT_STRING_START, bytes.length);
        key.assignString(i, input, INPUT_STRING_START, bytes.length);
      }
    }
    key.setHashKey();
  }

  @Benchmark
  @OperationsPerInvocation(PROBE_COUNT)
  public int before() {
    int checksum = 0;
    for (int i = 0; i < PROBE_COUNT; ++i) {
      checksum += findSlotBefore(probeKeys[i], probeMasks[i], probeHashes[i]);
    }
    return checksum;
  }

  @Benchmark
  @OperationsPerInvocation(PROBE_COUNT)
  public int after() {
    int checksum = 0;
    for (int i = 0; i < PROBE_COUNT; ++i) {
      checksum += findSlotAfter(probeKeys[i], probeMasks[i], probeHashes[i]);
    }
    return checksum;
  }

  private static boolean isNull(byte[] masks, int offset, int keyIndex) {
    return (masks[offset + (keyIndex >>> 3)] & (1 << (keyIndex & 7))) != 0;
  }

  // Keep both probe bodies aligned with VectorGroupByGeneralLongStringHashTable.findSlot.
  private int findSlotBefore(VectorHashKeyWrapperBase key, byte[] mask, int hashCode) {
    int bucket = hashCode & (buckets.length - 1);
    for (int ref = buckets[bucket]; ref != 0; ref = next[ref - 1]) {
      int slot = ref - 1;
      if (hashCodes[slot] != hashCode) {
        continue;
      }
      int maskOffset = slot * nullMaskBytes;
      boolean equal = true;
      for (int i = 0; i < nullMaskBytes; ++i) {
        if (nullMasks[maskOffset + i] != mask[i]) {
          equal = false;
          break;
        }
      }
      if (!equal) {
        continue;
      }
      int longOffset = slot * longCount;
      for (int i = 0; i < longCount; ++i) {
        if (longKeys[longOffset + i] != key.getLongValue(i)) {
          equal = false;
          break;
        }
      }
      if (!equal) {
        continue;
      }
      int stringOffset = slot * stringCount;
      for (int i = 0; i < stringCount; ++i) {
        if (!isNull(mask, 0, stringKeyIndices[i])) {
          byte[] bytes = stringKeys[stringOffset + i];
          if (!StringExpr.equal(key.getBytes(i), key.getByteStart(i),
              key.getByteLength(i), bytes, 0, bytes.length)) {
            equal = false;
            break;
          }
        }
      }
      if (equal) {
        return slot;
      }
    }
    return ~(freeList == 0 ? numUsed : freeList - 1);
  }

  private int findSlotAfter(VectorHashKeyWrapperBase key, byte[] mask, int hashCode) {
    int bucket = hashCode & (buckets.length - 1);
    for (int ref = buckets[bucket]; ref != 0; ref = next[ref - 1]) {
      int slot = ref - 1;
      if (hashCodes[slot] != hashCode) {
        continue;
      }
      int maskOffset = slot * nullMaskBytes;
      boolean equal = true;
      for (int i = 0; i < nullMaskBytes; ++i) {
        if (nullMasks[maskOffset + i] != mask[i]) {
          equal = false;
          break;
        }
      }
      if (!equal) {
        continue;
      }
      int longOffset = slot * longCount;
      for (int i = 0; i < longCount; ++i) {
        if (longKeys[longOffset + i] != key.getLongValue(i)) {
          equal = false;
          break;
        }
      }
      if (!equal) {
        continue;
      }
      int stringOffset = slot * stringCount;
      // The masks match, so a null stored reference represents a NULL input string.
      for (int i = 0; i < stringCount; ++i) {
        byte[] bytes = stringKeys[stringOffset + i];
        if (bytes != null && !StringExpr.equal(key.getBytes(i), key.getByteStart(i),
            key.getByteLength(i), bytes, 0, bytes.length)) {
          equal = false;
          break;
        }
      }
      if (equal) {
        return slot;
      }
    }
    return ~(freeList == 0 ? numUsed : freeList - 1);
  }
}
