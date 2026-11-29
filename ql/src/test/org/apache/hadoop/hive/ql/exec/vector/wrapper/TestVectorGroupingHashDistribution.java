/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.hive.ql.exec.vector.wrapper;

import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Random;
import java.util.Set;
import java.util.function.IntUnaryOperator;

import org.apache.hive.common.util.FastHash;
import org.junit.Test;

import static org.junit.Assert.assertTrue;

public class TestVectorGroupingHashDistribution {
  private static final int SAMPLE_SIZE = 16_384;

  @Test
  public void testLongAndTupleBuckets() {
    checkBuckets(i -> FastHash.hashLong(i));
    checkBuckets(i -> FastHash.hashLong((long) i << 32));
    checkBuckets(i -> FastHash.hashTwoLongs(i, i));
    checkBuckets(i -> FastHash.hashTwoLongs((long) i << 32, (long) i << 48));
    checkBuckets(i -> VectorHashKeyWrapperThreeLong.calculateHashCode(i, i * 31L, -i, 0));
    checkBuckets(i -> VectorHashKeyWrapperThreeLong.calculateHashCode(0, 0, (long) i << 32, 3));
    long[] random = new Random(42).longs(SAMPLE_SIZE).toArray();
    checkBuckets(i -> FastHash.hashLong(random[i]));
  }

  @Test
  public void testStringAndMixedBuckets() {
    checkBuckets(i -> {
      byte[] bytes = Integer.toString(i).getBytes(StandardCharsets.UTF_8);
      return VectorHashKeyWrapperSingleString.calculateHashCode(false, bytes, 0, bytes.length);
    });
    checkBuckets(i -> {
      byte[] bytes = ("common-prefix-".repeat(10) + i).getBytes(StandardCharsets.UTF_8);
      return VectorHashKeyWrapperSingleLongTwoString.calculateHashCode(
          i, 2, null, 0, -1, bytes, 0, bytes.length);
    });
    checkBuckets(i -> VectorHashKeyWrapperSingleLongSingleString.calculateHashCode((long) i << 32, 2, null, 0, -1));
    byte[] empty = new byte[0];
    checkBuckets(i -> VectorHashKeyWrapperSingleLongSingleString.calculateHashCode((long) i << 32, 0, empty, 0, 0));
  }

  @Test
  public void testStringTupleBoundariesAndOrder() {
    byte[] bytes = "abcdef".getBytes(StandardCharsets.UTF_8);
    Set<Integer> hashes = new HashSet<>();
    for (int split = 0; split <= bytes.length; split++) {
      assertTrue(hashes.add(VectorHashKeyWrapperTwoString.calculateHashCode(0,
          bytes, 0, split, bytes, split, bytes.length - split)));
    }
    assertTrue(hashes.add(VectorHashKeyWrapperTwoString.calculateHashCode(0,
        bytes, 3, 3, bytes, 0, 3)));
    assertTrue(hashes.add(VectorHashKeyWrapperTwoString.calculateHashCode(1,
        null, 0, -1, bytes, 0, bytes.length)));
    assertTrue(hashes.add(VectorHashKeyWrapperTwoString.calculateHashCode(2,
        bytes, 0, bytes.length, null, 0, -1)));
  }

  private void checkBuckets(IntUnaryOperator hashFunction) {
    for (int bucketCount : new int[] {127, 128}) {
      int[] buckets = new int[bucketCount];
      for (int i = 0; i < SAMPLE_SIZE; i++) {
        int hash = hashFunction.applyAsInt(i);
        buckets[(hash & Integer.MAX_VALUE) % bucketCount]++;
      }
      for (int count : buckets) {
        assertTrue("Unexpected bucket occupancy " + count, count >= 70 && count <= 190);
      }
    }
  }
}
