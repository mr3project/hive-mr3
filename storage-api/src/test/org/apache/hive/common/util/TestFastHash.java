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

package org.apache.hive.common.util;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Random;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;

public class TestFastHash {

  @Test
  public void testByteSlices() {
    byte[] bytes = new byte[8192];
    new Random(42).nextBytes(bytes);
    checkSlices(bytes);
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) (i % 7);
    }
    checkSlices(bytes);
  }

  private void checkSlices(byte[] bytes) {
    for (int length = 0; length <= 240; length++) {
      checkSlice(bytes, 3, length);
    }
    checkSlice(bytes, 0, bytes.length);
    checkSlice(bytes, 7, bytes.length - 7);
    checkSlice(bytes, bytes.length, 0);
  }

  private void checkSlice(byte[] bytes, int offset, int length) {
    byte[] copy = Arrays.copyOfRange(bytes, offset, offset + length);
    long hash = FastHash.hashBytes64(copy);
    assertEquals(hash, FastHash.hashBytes64(bytes, offset, length));
    assertEquals(hash, FastHash.hashBytes64(bytes, offset, length, 0));
    assertEquals((int) hash, FastHash.hashBytes(bytes, offset, length));
    assertEquals((int) hash, FastHash.hashShuffleKey(bytes, offset, length));
    for (long seed : new long[] {1, Long.MIN_VALUE, -1}) {
      assertEquals(FastHash.hashBytes64(copy, 0, length, seed),
          FastHash.hashBytes64(bytes, offset, length, seed));
    }
  }

  @Test
  public void testPrimitiveHashes() {
    assertNotEquals(FastHash.hashBytes64(new byte[0]), FastHash.hashBytes64(new byte[0], 0, 0, 1));
    assertNotEquals(0L, FastHash.hashLong64(0));
    for (int i = Byte.MIN_VALUE; i <= Byte.MAX_VALUE; i++) {
      assertEquals(FastHash.hashBytes64(new byte[] {(byte) i}), FastHash.hashByte64((byte) i));
    }

    ByteBuffer buffer = ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN);
    long[] values = {0L, -1L, 1L, Long.MIN_VALUE, Long.MAX_VALUE, 1L << 32, 1L << 48};
    ByteBuffer bigEndian = ByteBuffer.allocate(Long.BYTES).order(ByteOrder.BIG_ENDIAN);
    for (long first : values) {
      bigEndian.putLong(0, first);
      assertEquals(FastHash.hashBytes64(bigEndian.array()), FastHash.hashLongBigEndian64(first));
      assertEquals((int) FastHash.hashLong64(first), FastHash.hashLong(first));
      for (long second : values) {
        checkLongPair(buffer, first, second);
      }
    }
    Random random = new Random(42);
    for (int i = 0; i < 4096; i++) {
      long first = random.nextLong();
      long second = random.nextLong();
      checkLongPair(buffer, first, second);
      checkLongPair(buffer, second, first);
      checkLongPair(buffer, (long) i << 32, (long) i << 48);
    }
  }

  private void checkLongPair(ByteBuffer buffer, long first, long second) {
    buffer.putLong(0, first);
    buffer.putLong(8, second);
    assertEquals(FastHash.hashBytes(buffer.array(), 0, buffer.capacity()), FastHash.hashTwoLongs(first, second));
  }
}
