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

package org.apache.hadoop.hive.ql.stats;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.doReturn;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hadoop.hive.common.StatsSetupConst;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.conf.HiveConf.ConfVars;
import org.apache.hadoop.hive.ql.metadata.HiveStorageHandler;
import org.apache.hadoop.hive.ql.metadata.Partition;
import org.apache.hadoop.hive.ql.metadata.Table;
import org.apache.hadoop.hive.ql.parse.PrunedPartitionList;
import org.apache.hadoop.hive.ql.plan.Statistics.State;
import org.junit.Ignore;
import org.junit.Test;
import org.mockito.Mockito;

import com.google.common.collect.Lists;

public class TestBasicStats {

  public static class LocalPartishBuilder {
    Map<String, String> params = new HashMap<>();

    public LocalPartishBuilder numRows(int i) {
      params.put(StatsSetupConst.ROW_COUNT, String.valueOf(i));
      return this;
    }

    public LocalPartishBuilder rawDataSize(int i) {
      params.put(StatsSetupConst.RAW_DATA_SIZE, String.valueOf(i));
      return this;
    }

    public LocalPartishBuilder totalSize(int i) {
      params.put(StatsSetupConst.TOTAL_SIZE, String.valueOf(i));
      return this;
    }

    public Partish buildPartition() {
      Partition partition = Mockito.mock(Partition.class);
      org.apache.hadoop.hive.metastore.api.Partition tpartition = Mockito.mock(org.apache.hadoop.hive.metastore.api.Partition.class);
      doReturn(tpartition).when(partition).getTPartition();
      doReturn(params).when(tpartition).getParameters();
      return Partish.buildFor(null, partition);
    }
  }

  @Test
  public void testStorageHandlerReadsBasicStatsInBulk() {
    HiveConf conf = new HiveConf();
    conf.setBoolVar(ConfVars.HIVE_STATS_ESTIMATE_STATS, false);
    Table table = Mockito.mock(Table.class);
    HiveStorageHandler handler = Mockito.mock(HiveStorageHandler.class);
    doReturn(true).when(table).isPartitioned();
    doReturn(true).when(table).isNonNative();
    doReturn(handler).when(table).getStorageHandler();
    doReturn(true).when(handler).canProvideBasicStatistics();
    doReturn(true).when(handler).canProvidePartitionStatistics(table);

    Partition first = Mockito.mock(Partition.class);
    Partition second = Mockito.mock(Partition.class);
    doReturn("p=1").when(first).getName();
    doReturn("p=2").when(second).getName();
    LinkedHashSet<Partition> parts = new LinkedHashSet<>(List.of(first, second));
    List<String> names = List.of("p=1", "p=2");
    doReturn(Map.of("p=1", Map.of(StatsSetupConst.ROW_COUNT, "7"),
        "p=2", Map.of(StatsSetupConst.ROW_COUNT, "11"))).when(handler).getAggrBasicStatsFor(table, names);
    doReturn(Map.of(StatsSetupConst.ROW_COUNT, "18")).when(handler).getBasicStatistics(table);

    AtomicInteger missing = new AtomicInteger();
    PrunedPartitionList pruned = new PrunedPartitionList(table, parts, List.of("p"), false);
    assertEquals(18, StatsUtils.getNumRows(conf, List.of(), table, pruned, missing));
    Mockito.verify(handler).getAggrBasicStatsFor(table, names);
    Mockito.verify(handler, Mockito.never()).getBasicStatistics(table);

    PrunedPartitionList all = new PrunedPartitionList(table, parts, List.of(), false);
    assertEquals(18, StatsUtils.getNumRows(conf, List.of(), table, all, missing));
    Mockito.verify(handler).getBasicStatistics(table);
    Mockito.verify(handler).getAggrBasicStatsFor(Mockito.eq(table), Mockito.anyList());
    assertEquals(0, missing.get());
  }

  @Test
  public void testProvidedStatsTakePrecedenceOverPartitionParameters() {
    Map<String, String> partParams = new HashMap<>();
    partParams.put(StatsSetupConst.ROW_COUNT, "7");
    Partish partish = partitionPartish(partParams);

    // Stats provided explicitly (e.g. batched via HiveStorageHandler#getAggrBasicStatsFor):
    // used as-is, no partition parameter reads or mutation.
    Map<String, String> providedStats = new HashMap<>();
    providedStats.put(StatsSetupConst.ROW_COUNT, "42");

    assertEquals(42, new BasicStats(partish, providedStats).getNumRows());
    assertEquals("7", partParams.get(StatsSetupConst.ROW_COUNT));

    // Without provided stats, the partition parameters are read.
    assertEquals(7, new BasicStats(partish).getNumRows());
  }

  private static Partish partitionPartish(Map<String, String> params) {
    Partition partition = Mockito.mock(Partition.class);
    org.apache.hadoop.hive.metastore.api.Partition tPartition =
        Mockito.mock(org.apache.hadoop.hive.metastore.api.Partition.class);
    doReturn(tPartition).when(partition).getTPartition();
    doReturn(params).when(tPartition).getParameters();
    return Partish.buildFor(null, partition);
  }

  @Test
  public void testDataSizeEstimator() {
    Partish p1 = new LocalPartishBuilder().totalSize(10).buildPartition();

    HiveConf conf = new HiveConf();
    conf.setFloatVar(ConfVars.HIVE_STATS_DESERIALIZATION_FACTOR, 13.0f);
    BasicStats.Factory factory = new BasicStats.Factory(new BasicStats.DataSizeEstimator(conf));

    BasicStats res = factory.build(p1);

    assertEquals(130, res.getDataSize());
  }

  @Test
  public void mergeWithEmpty() {

    HiveConf conf = new HiveConf();
    int avgRowSize = 100;
    int r0 = 13;
    int r1 = 15;
    int deserFactor = (int) conf.getFloatVar(ConfVars.HIVE_STATS_DESERIALIZATION_FACTOR);
    Partish p0 = new LocalPartishBuilder().numRows(r0).rawDataSize(avgRowSize * r0).buildPartition();
    Partish p1 = new LocalPartishBuilder().totalSize(r1 * avgRowSize / deserFactor).buildPartition();

    BasicStats.Factory factory =
        new BasicStats.Factory(new BasicStats.DataSizeEstimator(conf), new BasicStats.RowNumEstimator(avgRowSize));

    BasicStats bs0 = factory.build(p0);
    BasicStats bs1 = factory.build(p1);

    BasicStats res = BasicStats.buildFrom(Lists.newArrayList(bs0, bs1));

    assertEquals(r0 + r1, res.getNumRows());
    assertEquals(avgRowSize * (r0 + r1), res.getDataSize());
  }

  @Test
  @Ignore("HIVE-18062 will fix this")
  public void mergedKeepsPartialStateEvenIfValuesAreSuccessfullyEstimated() {
    Partish p0 = new LocalPartishBuilder().numRows(10).rawDataSize(100).buildPartition();
    Partish p1 = new LocalPartishBuilder().totalSize(10).buildPartition();

    HiveConf conf = new HiveConf();
    BasicStats.Factory factory =
        new BasicStats.Factory(new BasicStats.DataSizeEstimator(conf), new BasicStats.RowNumEstimator(10));

    BasicStats bs0 = factory.build(p0);
    BasicStats bs1 = factory.build(p1);

    BasicStats res = BasicStats.buildFrom(Lists.newArrayList(bs0, bs1));

    assertEquals(State.PARTIAL, res.getState());
  }


}
