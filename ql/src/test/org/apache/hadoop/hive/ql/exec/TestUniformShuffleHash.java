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

package org.apache.hadoop.hive.ql.exec;

import java.util.Arrays;

import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.hadoop.hive.ql.exec.vector.keyseries.VectorKeySeriesMultiSerialized;
import org.apache.hadoop.hive.ql.io.HiveKey;
import org.apache.hadoop.hive.serde2.binarysortable.fast.BinarySortableSerializeWrite;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class TestUniformShuffleHash {
  @Test
  public void testRowAndVectorHashesForTaggedDistributionKeys() throws Exception {
    VectorizedRowBatch batch = new VectorizedRowBatch(2);
    batch.size = 3;
    LongColumnVector longs = new LongColumnVector();
    BytesColumnVector strings = new BytesColumnVector();
    batch.cols[0] = longs;
    batch.cols[1] = strings;
    longs.vector[1] = Long.MIN_VALUE;
    longs.vector[2] = 7;
    strings.setRef(0, new byte[] {12, 42, 21}, 1, 1);
    strings.setRef(1, new byte[0], 0, 0);
    strings.noNulls = false;
    strings.isNull[2] = true;

    VectorKeySeriesMultiSerialized<BinarySortableSerializeWrite> series =
        new VectorKeySeriesMultiSerialized<>(new BinarySortableSerializeWrite(2));
    series.init(new TypeInfo[] {TypeInfoFactory.longTypeInfo, TypeInfoFactory.stringTypeInfo}, new int[] {0, 1});
    series.processBatch(batch);
    ReduceSinkOperator rowOperator = new ReduceSinkOperator();
    int keys = 0;
    do {
      int start = series.getSerializedStart();
      int length = series.getSerializedLength();
      byte[] taggedKey = Arrays.copyOfRange(series.getSerializedBytes(), start, start + length + 1);
      taggedKey[length] = 51;
      HiveKey key = new HiveKey(taggedKey);
      key.setDistKeyLength(length);
      int vectorHash = series.getCurrentHashCode();
      int rowHash = rowOperator.computeUniformHash(key);
      assertEquals(vectorHash, rowHash);
      for (int partitions : new int[] {64, 127}) {
        assertEquals((vectorHash & Integer.MAX_VALUE) % partitions, (rowHash & Integer.MAX_VALUE) % partitions);
      }
      keys++;
    } while (series.next());
    assertEquals(batch.size, keys);
  }
}
