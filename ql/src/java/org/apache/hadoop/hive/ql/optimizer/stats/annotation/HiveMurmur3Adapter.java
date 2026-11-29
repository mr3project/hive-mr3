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

import org.apache.hadoop.hive.common.type.HiveDecimal;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.serde2.io.DateWritableV2;
import org.apache.hadoop.hive.serde2.objectinspector.PrimitiveObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.PrimitiveObjectInspector.PrimitiveCategory;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorUtils;
import org.apache.hive.common.util.FastHash;

/**
 * Hashes Hive constants using the same FastHash representations as HyperLogLog column statistics.
 */
public class HiveMurmur3Adapter {

  private final PrimitiveCategory type;
  private final PrimitiveObjectInspector inputOI;

  public HiveMurmur3Adapter(PrimitiveObjectInspector oi) throws HiveException {
    inputOI = oi;
    type = oi.getTypeInfo().getPrimitiveCategory();
  }

  /** Returns the hash to add to a HyperLogLog sketch. */
  public long murmur3(Object objVal) throws HiveException {
    switch (type) {
      case BYTE:
      case SHORT:
      case INT:
      case LONG:
      case TIMESTAMP:
        return FastHash.hashLongBigEndian64(PrimitiveObjectInspectorUtils.getLong(objVal, inputOI));
      case FLOAT:
      case DOUBLE:
        return hashDouble(PrimitiveObjectInspectorUtils.getDouble(objVal, inputOI));
      case STRING:
      case CHAR:
      case VARCHAR:
        return FastHash.hashBytes64(PrimitiveObjectInspectorUtils.getString(objVal, inputOI).getBytes());
      case DECIMAL:
        HiveDecimal decimal = PrimitiveObjectInspectorUtils.getHiveDecimal(objVal, inputOI);
        return hashDouble(decimal.doubleValue());
      case DATE:
        DateWritableV2 date = (DateWritableV2) inputOI.getPrimitiveWritableObject(objVal);
        return FastHash.hashLongBigEndian64(date.getDays());
      default:
        throw new HiveException("type: " + type + " is not supported");
    }
  }

  private static long hashDouble(double value) {
    return FastHash.hashLongBigEndian64(Double.doubleToLongBits(value));
  }
}
