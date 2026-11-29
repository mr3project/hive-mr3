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

/*
 * The Rapidhash implementation below is adapted from hash4j v0.26.0.
 * Copyright 2025 Dynatrace LLC (Apache License, Version 2.0).
 * It uses the Rapidhash algorithm originally published
 * at https://github.com/Nicoshev/rapidhash under the following license:
 *
 * Copyright 2025 Nicolas De Carli
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */
package org.apache.hive.common.util;

import sun.misc.Unsafe;

/**
 * Allocation-free hashing for Hive's internal byte and primitive keys.
 * Byte hashing uses Rapidhash v3, as implemented by hash4j v0.26.0, with a default seed of zero.
 * As with Hive's Murmur3 implementation, bulk byte loads assume a little-endian platform.
 * All 32-bit methods take the low 32 bits of their finalized 64-bit hash.
 */
public final class FastHash {
  private static final Unsafe UNSAFE = Murmur3.getUnsafe();
  private static final long BASE_OFFSET = UNSAFE.arrayBaseOffset(byte[].class);

  private static final long SEC0 = 0x2d358dccaa6c78a5L;
  private static final long SEC1 = 0x8bb84b93962eacc9L;
  private static final long SEC2 = 0x4b33a62ed433d4a3L;
  private static final long SEC3 = 0x4d5a2da51de1aa47L;
  private static final long SEC4 = 0xa0761d6478bd642fL;
  private static final long SEC5 = 0xe7037ed1a0b428dbL;
  private static final long SEC6 = 0x90ed1765281c388cL;
  private static final long SEC7 = 0xaaaaaaaaaaaaaaaaL;
  private static final long DEFAULT_SEED = mix(SEC2, SEC1);

  static final long NULL_HASH64 = 2862933555777941757L;

  public static final long COMPOSITE_SEED = 0x9e3779b97f4a7c15L;

  private FastHash() {
  }

  public static int hashBytes(byte[] bytes, int offset, int length) {
    return (int) hashBytes64(bytes, offset, length);
  }

  public static long hashBytes64(byte[] bytes) {
    return hashBytes64(bytes, 0, bytes.length);
  }

  public static long hashBytes64(byte[] bytes, int offset, int length) {
    return hashBytesWithMixedSeed(bytes, offset, length, DEFAULT_SEED);
  }

  public static long hashBytes64(byte[] bytes, int offset, int length, long seed) {
    return hashBytesWithMixedSeed(bytes, offset, length, seed ^ mix(seed ^ SEC2, SEC1));
  }

  public static int hashShuffleKey(byte[] bytes, int offset, int length) {
    return hashBytes(bytes, offset, length);
  }

  /** Stafford Mix13 with a fixed input offset to mix zero as well. */
  public static long hashLong64(long value) {
    return mix64(value + COMPOSITE_SEED);
  }

  public static int hashLong(long value) {
    return (int) hashLong64(value);
  }

  /** Equivalent to hashing the 16-byte little-endian representation of the two longs. */
  public static int hashTwoLongs(long value0, long value1) {
    return (int) finish(value0 ^ 16, value1, DEFAULT_SEED ^ 16, 16);
  }

  /** Equivalent to hashing the eight-byte big-endian representation of the long. */
  public static long hashLongBigEndian64(long value) {
    long littleEndian = Long.reverseBytes(value);
    return finish(littleEndian ^ 8, littleEndian, DEFAULT_SEED ^ 8, 8);
  }

  /** Equivalent to hashing a one-byte array. */
  public static long hashByte64(byte value) {
    return hashShortBytes(value, value, value, DEFAULT_SEED, 1);
  }

  /** Incorporates a present field without truncating its value or byte hash. */
  public static long combine(long hash, long value) {
    return Long.rotateLeft((hash ^ value) * SEC0, 27);
  }

  /** Incorporates a null field at its position in the key. */
  public static long combineNull(long hash) {
    return Long.rotateLeft((hash ^ SEC1) * SEC2, 31);
  }

  public static int finishComposite(long hash) {
    return (int) mix64(hash);
  }

  private static long mix64(long value) {
    value = (value ^ (value >>> 30)) * 0xbf58476d1ce4e5b9L;
    value = (value ^ (value >>> 27)) * 0x94d049bb133111ebL;
    return value ^ (value >>> 31);
  }

  private static long hashBytesWithMixedSeed(byte[] bytes, int off, int len, long seed) {
    if (len <= 16) {
      if (len >= 4) {
        long a;
        long b;
        if (len >= 8) {
          a = getLong(bytes, off);
          b = getLong(bytes, off + len - 8);
        } else {
          b = getInt(bytes, off) & 0xFFFFFFFFL;
          a = getInt(bytes, off + len - 4) & 0xFFFFFFFFL;
        }
        return finish(a ^ len, b, seed ^ len, len);
      } else if (len > 0) {
        return hashShortBytes(bytes[off], bytes[off + (len >> 1)], bytes[off + len - 1], seed, len);
      } else {
        return finish(0, 0, seed, len);
      }
    }
    long seed0 = seed;
    long seed1 = seed;
    long seed2 = seed;
    long seed3 = seed;
    long seed4 = seed;
    long seed5 = seed;
    long seed6 = seed;
    if (len > 112) {
      do {
        seed0 = mix(getLong(bytes, off) ^ SEC0, getLong(bytes, off + 8) ^ seed0);
        seed1 = mix(getLong(bytes, off + 16) ^ SEC1, getLong(bytes, off + 24) ^ seed1);
        seed2 = mix(getLong(bytes, off + 32) ^ SEC2, getLong(bytes, off + 40) ^ seed2);
        seed3 = mix(getLong(bytes, off + 48) ^ SEC3, getLong(bytes, off + 56) ^ seed3);
        seed4 = mix(getLong(bytes, off + 64) ^ SEC4, getLong(bytes, off + 72) ^ seed4);
        seed5 = mix(getLong(bytes, off + 80) ^ SEC5, getLong(bytes, off + 88) ^ seed5);
        seed6 = mix(getLong(bytes, off + 96) ^ SEC6, getLong(bytes, off + 104) ^ seed6);
        off += 112;
        len -= 112;
      } while (len > 112);
      seed0 ^= seed1;
      seed2 ^= seed3;
      seed4 ^= seed5;
      seed0 ^= seed6;
      seed2 ^= seed4;
      seed0 ^= seed2;
    }
    if (len > 16) {
      seed0 = mix(getLong(bytes, off) ^ SEC2, getLong(bytes, off + 8) ^ seed0);
      if (len > 32) {
        seed0 = mix(getLong(bytes, off + 16) ^ SEC2, getLong(bytes, off + 24) ^ seed0);
        if (len > 48) {
          seed0 = mix(getLong(bytes, off + 32) ^ SEC1, getLong(bytes, off + 40) ^ seed0);
          if (len > 64) {
            seed0 = mix(getLong(bytes, off + 48) ^ SEC1, getLong(bytes, off + 56) ^ seed0);
            if (len > 80) {
              seed0 = mix(getLong(bytes, off + 64) ^ SEC2, getLong(bytes, off + 72) ^ seed0);
              if (len > 96) {
                seed0 = mix(getLong(bytes, off + 80) ^ SEC1, getLong(bytes, off + 88) ^ seed0);
              }
            }
          }
        }
      }
    }
    long a = getLong(bytes, off + len - 16);
    long b = getLong(bytes, off + len - 8);
    return finish(a, b, seed0, len);
  }

  private static long getLong(byte[] bytes, int offset) {
    return UNSAFE.getLong(bytes, BASE_OFFSET + offset);
  }

  private static int getInt(byte[] bytes, int offset) {
    return UNSAFE.getInt(bytes, BASE_OFFSET + offset);
  }

  private static long hashShortBytes(byte first, byte middle, byte last, long seed, int length) {
    long a = ((first & 0xffL) << 45) ^ (last & 0xffL);
    return finish(a ^ length, middle & 0xffL, seed, length);
  }

  private static long finish(long a, long b, long seed, long len) {
    len ^= SEC1;
    a ^= len;
    b ^= seed;
    return mix((a * b) ^ SEC7, Math.unsignedMultiplyHigh(a, b) ^ len);
  }

  private static long mix(long a, long b) {
    // Fold the low and high halves of the unsigned 128-bit product, as in hash4j.
    return (a * b) ^ Math.unsignedMultiplyHigh(a, b);
  }
}
