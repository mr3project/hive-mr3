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

package org.apache.iceberg.mr.hive;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.commons.collections4.IterableUtils;
import org.apache.hadoop.hive.common.type.SnapshotContext;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.ql.QueryState;
import org.apache.hadoop.hive.ql.session.SessionStateUtil;
import org.apache.iceberg.PartitionStats;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;

import static java.util.Arrays.asList;
import static java.util.Collections.singletonList;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.nullValue;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.mockito.Mockito.when;

@RunWith(MockitoJUnitRunner.class)
public class TestHiveIcebergStorageHandler {

  @Mock
  private Snapshot anySnapshot;
  @Mock
  private Snapshot appendSnapshot;
  @Mock
  private Snapshot deleteSnapshot;

  @Before
  public void before() {
    when(anySnapshot.snapshotId()).thenReturn(42L);

    Mockito.lenient().when(appendSnapshot.snapshotId()).thenReturn(20L);
    Map<String, String> summary = Maps.newHashMap();
    summary.put(SnapshotSummary.ADDED_RECORDS_PROP, "12");
    Mockito.lenient().when(appendSnapshot.summary()).thenReturn(summary);
    when(appendSnapshot.operation()).thenReturn("append");

    Mockito.lenient().when(deleteSnapshot.snapshotId()).thenReturn(100L);
    when(deleteSnapshot.operation()).thenReturn("delete");
    summary = Maps.newHashMap();
    summary.put(SnapshotSummary.DELETED_RECORDS_PROP, "3");
    Mockito.lenient().when(deleteSnapshot.summary()).thenReturn(summary);
  }

  @Test
  public void testBasicStatsAndRowCountsShareOneReadPerSnapshot() {
    HiveConf conf = new HiveConf();
    conf.setVar(HiveConf.ConfVars.HIVE_ICEBERG_STATS_SOURCE, "iceberg");
    HiveIcebergStorageHandler handler = new HiveIcebergStorageHandler();
    handler.setConf(conf);
    QueryState query = new QueryState.Builder().withHiveConf(conf).build();
    org.apache.hadoop.hive.ql.metadata.Table hmsTable = Mockito.mock(org.apache.hadoop.hive.ql.metadata.Table.class);
    Table table = Mockito.mock(Table.class);
    when(table.name()).thenReturn("db.t");
    PartitionStats counters = Mockito.mock(PartitionStats.class);
    when(counters.dataRecordCount()).thenReturn(11L);
    List<String> names = List.of("p=1", "p=2");

    try (var state = Mockito.mockStatic(SessionStateUtil.class, Mockito.CALLS_REAL_METHODS);
         var util = Mockito.mockStatic(IcebergTableUtil.class)) {
      state.when(() -> SessionStateUtil.getQueryState(conf)).thenReturn(Optional.of(query));
      util.when(() -> IcebergTableUtil.getTable(conf, hmsTable.getTTable(), false)).thenReturn(table);
      util.when(() -> IcebergTableUtil.getTableSnapshot(table, hmsTable))
          .thenReturn(appendSnapshot, appendSnapshot, anySnapshot, anySnapshot);
      util.when(() -> IcebergTableUtil.readPartitionStats(table, appendSnapshot))
          .thenReturn(Map.of("p=1", counters, "p=2", counters));
      util.when(() -> IcebergTableUtil.readPartitionStats(table, anySnapshot)).thenReturn(Map.of());

      assertThat(handler.getAggrBasicStatsFor(hmsTable, names).size(), is(2));
      assertThat(handler.getRowCount(hmsTable, names), is(Map.of("p=1", 11L, "p=2", 11L)));
      // A snapshot without a stats file must neither reuse the previous counts nor retry the missing file.
      assertThat(handler.getAggrBasicStatsFor(hmsTable, names).isEmpty(), is(true));
      assertThat(handler.getRowCount(hmsTable, names).isEmpty(), is(true));
      util.verify(() -> IcebergTableUtil.readPartitionStats(table, appendSnapshot));
      util.verify(() -> IcebergTableUtil.readPartitionStats(table, anySnapshot));
    }
  }

  @Test
  public void testHasAppendsOnlyReturnsNullWhenTableIsEmpty() {
    SnapshotContext since = new SnapshotContext(42);

    HiveIcebergStorageHandler storageHandler = new HiveIcebergStorageHandler();
    Boolean result = storageHandler.hasAppendsOnly(Collections.emptyList(), since);

    assertThat(result, is(nullValue()));
  }

  @Test
  public void testHasAppendsOnlyReturnsNullWhenTableIsEmptyAndGivenSnapShotIsNull() {
    HiveIcebergStorageHandler storageHandler = new HiveIcebergStorageHandler();
    Boolean result = storageHandler.hasAppendsOnly(Collections.emptyList(), null);

    assertThat(result, is(true));
  }

  @Test
  public void testHasAppendsOnlyTrueWhenGivenSnapShotIsNull() {
    HiveIcebergStorageHandler storageHandler = new HiveIcebergStorageHandler();
    Boolean result = storageHandler.hasAppendsOnly(singletonList(appendSnapshot), null);

    assertThat(result, is(true));
  }

  @Test
  public void testHasAppendsOnlyFalseWhenGivenSnapShotIsNullButHasNonAppend() {
    HiveIcebergStorageHandler storageHandler = new HiveIcebergStorageHandler();
    Boolean result = storageHandler.hasAppendsOnly(asList(appendSnapshot, deleteSnapshot), null);

    assertThat(result, is(false));
  }

  @Test
  public void testHasAppendsOnlyTrueWhenOnlyAppendsAfterGivenSnapshot() {
    SnapshotContext since = new SnapshotContext(42);
    List<Snapshot> snapshotList = asList(anySnapshot, appendSnapshot);

    HiveIcebergStorageHandler storageHandler = new HiveIcebergStorageHandler();
    Boolean result = storageHandler.hasAppendsOnly(snapshotList, since);

    assertThat(result, is(true));
  }

  @Test
  public void testHasAppendsOnlyFalseWhenNotOnlyAppendsAfterGivenSnapshot() {
    SnapshotContext since = new SnapshotContext(42);
    List<Snapshot> snapshotList = Arrays.asList(anySnapshot, appendSnapshot, deleteSnapshot);

    HiveIcebergStorageHandler storageHandler = new HiveIcebergStorageHandler();
    Boolean result = storageHandler.hasAppendsOnly(snapshotList, since);

    assertThat(result, is(false));
  }

  @Test
  public void testHasAppendsOnlyReturnsNullWhenGivenSnapshotNotInTheList() {
    SnapshotContext since = new SnapshotContext(1);
    List<Snapshot> snapshotList = Arrays.asList(anySnapshot, appendSnapshot, deleteSnapshot);

    HiveIcebergStorageHandler storageHandler = new HiveIcebergStorageHandler();
    Boolean result = storageHandler.hasAppendsOnly(snapshotList, since);

    assertThat(result, is(nullValue()));
  }

  @Test
  public void testGetSnapshotContextsReturnsEmptyIterableWhenTableIsEmpty() {
    SnapshotContext since = new SnapshotContext(42);

    HiveIcebergStorageHandler storageHandler = new HiveIcebergStorageHandler();
    Iterable<SnapshotContext> result = storageHandler.getSnapshots(Collections.emptyList(), since);

    assertThat(result.iterator().hasNext(), is(false));
  }

  @Test
  public void testGetSnapshotContextsReturnsEmptyIterableWhenTableIsEmptyAndGivenSnapShotIsNull() {
    HiveIcebergStorageHandler storageHandler = new HiveIcebergStorageHandler();
    Iterable<SnapshotContext> result = storageHandler.getSnapshots(Collections.emptyList(), null);

    assertThat(result.iterator().hasNext(), is(false));
  }

  @Test
  public void testGetSnapshotContextsReturnsAllSnapshotsWhenGivenSnapshotIsNull() {
    HiveIcebergStorageHandler storageHandler = new HiveIcebergStorageHandler();
    Iterable<SnapshotContext> result = storageHandler.getSnapshots(asList(appendSnapshot, deleteSnapshot), null);

    List<SnapshotContext> resultList = IterableUtils.toList(result);
    assertThat(resultList.size(), is(2));
    assertThat(resultList.get(0).getSnapshotId(), is(appendSnapshot.snapshotId()));
    assertThat(resultList.get(0).getOperation(), is(SnapshotContext.WriteOperationType.APPEND));
    assertThat(resultList.get(0).getAddedRowCount(), is(12L));
    assertThat(resultList.get(0).getDeletedRowCount(), is(0L));

    assertThat(resultList.get(1).getSnapshotId(), is(deleteSnapshot.snapshotId()));
    assertThat(resultList.get(1).getOperation(), is(SnapshotContext.WriteOperationType.DELETE));
    assertThat(resultList.get(1).getAddedRowCount(), is(0L));
    assertThat(resultList.get(1).getDeletedRowCount(), is(3L));
  }

  @Test
  public void testGetSnapshotContextsReturnsEmptyIterableWhenGivenSnapshotNotInTheList() {
    SnapshotContext since = new SnapshotContext(1);
    List<Snapshot> snapshotList = Arrays.asList(anySnapshot, appendSnapshot, deleteSnapshot);

    HiveIcebergStorageHandler storageHandler = new HiveIcebergStorageHandler();
    Iterable<SnapshotContext> result = storageHandler.getSnapshots(snapshotList, since);

    assertThat(result.iterator().hasNext(), is(false));
  }
}
