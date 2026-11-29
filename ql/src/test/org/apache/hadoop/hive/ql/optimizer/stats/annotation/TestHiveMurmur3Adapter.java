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
package org.apache.hadoop.hive.ql.optimizer.stats.annotation;

import java.util.function.Consumer;

import org.apache.hadoop.hive.common.ndv.hll.HyperLogLog;
import org.apache.hadoop.hive.common.type.Date;
import org.apache.hadoop.hive.common.type.HiveChar;
import org.apache.hadoop.hive.common.type.HiveDecimal;
import org.apache.hadoop.hive.common.type.HiveVarchar;
import org.apache.hadoop.hive.common.type.Timestamp;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.serde2.objectinspector.PrimitiveObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorFactory;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.junit.Test;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

public class TestHiveMurmur3Adapter {
  @Test
  public void testIntegralAndTemporalColumnStatistics() throws HiveException {
    assertSameSketch(PrimitiveObjectInspectorFactory.javaByteObjectInspector, (byte) -1,
        sketch -> sketch.addToEstimator(-1L));
    assertSameSketch(PrimitiveObjectInspectorFactory.javaShortObjectInspector, Short.MIN_VALUE,
        sketch -> sketch.addToEstimator((long) Short.MIN_VALUE));
    assertSameSketch(PrimitiveObjectInspectorFactory.javaIntObjectInspector, Integer.MIN_VALUE,
        sketch -> sketch.addToEstimator((long) Integer.MIN_VALUE));
    assertSameSketch(PrimitiveObjectInspectorFactory.javaLongObjectInspector, Long.MAX_VALUE,
        sketch -> sketch.addToEstimator(Long.MAX_VALUE));

    Date date = Date.valueOf("1969-12-23");
    assertSameSketch(PrimitiveObjectInspectorFactory.javaDateObjectInspector, date,
        sketch -> sketch.addToEstimator((long) date.toEpochDay()));
    Timestamp timestamp = Timestamp.valueOf("1969-12-23 17:15:11.234");
    assertSameSketch(PrimitiveObjectInspectorFactory.javaTimestampObjectInspector, timestamp,
        sketch -> sketch.addToEstimator(timestamp.toEpochSecond()));
  }

  @Test
  public void testFloatingDecimalAndTextColumnStatistics() throws HiveException {
    assertSameSketch(PrimitiveObjectInspectorFactory.javaFloatObjectInspector, 0.1f,
        sketch -> sketch.addToEstimator((double) 0.1f));
    assertSameSketch(PrimitiveObjectInspectorFactory.javaDoubleObjectInspector, -0.0,
        sketch -> sketch.addToEstimator(-0.0));
    assertSameSketch(PrimitiveObjectInspectorFactory.javaDoubleObjectInspector,
        Double.longBitsToDouble(0x7ff8000000000001L), sketch -> sketch.addToEstimator(Double.NaN));

    HiveDecimal decimal = HiveDecimal.create("123456.0001");
    assertSameSketch(PrimitiveObjectInspectorFactory.javaHiveDecimalObjectInspector, decimal,
        sketch -> sketch.addToEstimator(decimal));

    assertSameSketch(PrimitiveObjectInspectorFactory.javaStringObjectInspector, "café",
        sketch -> sketch.addToEstimator("café"));
    assertSameSketch(PrimitiveObjectInspectorFactory.getPrimitiveJavaObjectInspector(TypeInfoFactory.getCharTypeInfo(8)),
        new HiveChar("café  ", 8), sketch -> sketch.addToEstimator("café"));
    assertSameSketch(PrimitiveObjectInspectorFactory.getPrimitiveJavaObjectInspector(
        TypeInfoFactory.getVarcharTypeInfo(8)), new HiveVarchar("café  ", 8),
        sketch -> sketch.addToEstimator("café  "));
  }

  private void assertSameSketch(PrimitiveObjectInspector inspector, Object value,
      Consumer<HyperLogLog> addColumnValue) throws HiveException {
    HyperLogLog column = HyperLogLog.builder().build();
    addColumnValue.accept(column);
    HyperLogLog constant = HyperLogLog.builder().build();
    constant.add(new HiveMurmur3Adapter(inspector).murmur3(value));
    assertArrayEquals(column.serialize(), constant.serialize());
    column.merge(constant);
    assertEquals(1L, column.count());
  }
}
