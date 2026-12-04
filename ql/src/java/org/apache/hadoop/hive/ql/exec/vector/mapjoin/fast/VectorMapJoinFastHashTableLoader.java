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
package org.apache.hadoop.hive.ql.exec.vector.mapjoin.fast;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAccumulator;

import com.google.common.base.Preconditions;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.apache.hadoop.hive.common.Pool;
import org.apache.hadoop.hive.ql.exec.MemoryMonitorInfo;
import org.apache.hadoop.hive.ql.exec.Operator;
import org.apache.hadoop.hive.ql.exec.Utilities;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.hadoop.hive.ql.exec.vector.mapjoin.VectorMapJoinBatch;
import org.apache.hadoop.hive.ql.exec.vector.mapjoin.VectorMapJoinBatchDeserializer;
import org.apache.hadoop.hive.ql.exec.vector.mapjoin.VectorMapJoinBatchEntry;
import org.apache.hadoop.hive.ql.exec.mapjoin.MapJoinMemoryExhaustionError;
import org.apache.hive.common.util.FixedSizedObjectPool;
import org.apache.tez.common.counters.TaskCounter;
import org.apache.tez.common.counters.TezCounter;
import org.apache.tez.runtime.library.api.KeyValueReaderEdge;
import org.apache.tez.runtime.library.api.KeyValueReaderEdge.BufferLease;
import org.apache.tez.runtime.library.api.LogicalInputEdge;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.ql.exec.MapJoinOperator;
import org.apache.hadoop.hive.ql.exec.MapredContext;
import org.apache.hadoop.hive.ql.exec.mr.ExecMapperContext;
import org.apache.hadoop.hive.ql.exec.persistence.MapJoinTableContainer;
import org.apache.hadoop.hive.ql.exec.persistence.MapJoinTableContainerSerDe;
import org.apache.hadoop.hive.ql.exec.tez.TezContext;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.plan.MapJoinDesc;
import org.apache.hadoop.hive.ql.plan.VectorMapJoinDesc;
import org.apache.hadoop.hive.ql.plan.VectorMapJoinDesc.HashTableKeyType;
import org.apache.hadoop.hive.serde2.SerDeException;
import org.apache.hadoop.io.BytesWritable;
import org.apache.tez.runtime.api.Input;
import org.apache.tez.runtime.api.LogicalInput;
import org.apache.tez.runtime.library.api.KeyValueReader;
import org.apache.tez.runtime.api.AbstractLogicalInput;
import org.slf4j.MDC;

/**
 * HashTableLoader for Tez constructs the hashtable from records read from
 * a broadcast edge.
 */
public class VectorMapJoinFastHashTableLoader implements org.apache.hadoop.hive.ql.exec.HashTableLoader {

  private static final Logger LOG = LoggerFactory.getLogger(VectorMapJoinFastHashTableLoader.class.getName());

  private Configuration hconf;
  protected MapJoinDesc desc;
  private TezContext tezContext;
  private String cacheKey;
  private TezCounter htLoadCounter;
  private LongAccumulator totalEntries;

  // Parallel loading variables
  private int numLoadThreads;
  private int partitionShift;
  private int partitionMask;
  private ExecutorService loadExecService;
  private List<Future<?>> loadTasks;
  private HashTableElementBatch[] elementBatches;
  private FixedSizedObjectPool<HashTableElementBatch> batchPool;
  private BlockingQueue<HashTableElementBatch>[] loadBatchQueues;
  private static final HashTableElementBatch DONE_SENTINEL = new HashTableElementBatch();

  public VectorMapJoinFastHashTableLoader() {

  }

  public VectorMapJoinFastHashTableLoader(TezContext context, Configuration hconf, MapJoinOperator joinOp) {
    this.tezContext = context;
    this.hconf = hconf;
    this.desc = joinOp.getConf();
    this.cacheKey = joinOp.getCacheKey();
    this.htLoadCounter = this.tezContext.getTezProcessorContext().getCounters().findCounter(
        HiveConf.getVar(hconf, HiveConf.ConfVars.HIVE_COUNTER_GROUP), hconf.get(Operator.CONTEXT_NAME_KEY, ""));
  }

  @Override
  public void init(ExecMapperContext context, MapredContext mrContext,
      Configuration hconf, MapJoinOperator joinOp) {
    this.tezContext = (TezContext) mrContext;
    this.hconf = hconf;
    this.desc = joinOp.getConf();
    this.cacheKey = joinOp.getCacheKey();
    String counterGroup = HiveConf.getVar(hconf, HiveConf.ConfVars.HIVE_COUNTER_GROUP);
    String vertexName = hconf.get(Operator.CONTEXT_NAME_KEY, "");
    String counterName = Utilities.getVertexCounterName(HashTableLoaderCounters.HASHTABLE_LOAD_TIME_MS.name(), vertexName);
    this.htLoadCounter = tezContext.getTezProcessorContext().getCounters().findCounter(counterGroup, counterName);
  }

  private void initHTLoadingService(long estKeyCount) {
    if (estKeyCount < VectorMapJoinFastHashTable.FIRST_SIZE_UP) {
      // Avoid many small HTs that will rehash multiple times causing GCs
      this.numLoadThreads = 1;
    } else {
      int initialValue = HiveConf.getIntVar(hconf, HiveConf.ConfVars.HIVE_MAPJOIN_PARALEL_HASHTABLE_THREADS);
      Preconditions.checkArgument(initialValue > 0, "The number of HT-loading-threads should be positive.");

      int adjustedValue = Integer.highestOneBit(initialValue);
      if (initialValue != adjustedValue) {
        LOG.info("Adjust the number of HT-loading-threads to {}. (Previous value: {})",
            adjustedValue, initialValue);
      }

      this.numLoadThreads = adjustedValue;
    }
    partitionShift = numLoadThreads == 1 ? 0 : Integer.SIZE - Integer.numberOfTrailingZeros(numLoadThreads);
    partitionMask = numLoadThreads - 1;
    this.totalEntries = new LongAccumulator(Long::sum, 0L);
    this.loadExecService = Executors.newFixedThreadPool(numLoadThreads,
        new ThreadFactoryBuilder()
            .setDaemon(true)
            .setPriority(Thread.NORM_PRIORITY)
            .setNameFormat("HT-Load-Thread-%d")
            .build());
    this.loadTasks = new ArrayList<>(numLoadThreads);
    // Reuse HashTableElementBatches to reduce GC pressure
    this.batchPool = new FixedSizedObjectPool<>(8 * numLoadThreads, new Pool.PoolObjectHelper<HashTableElementBatch>() {
      @Override
      public HashTableElementBatch create() {
        return new HashTableElementBatch();
      }

      @Override
      public void resetBeforeOffer(HashTableElementBatch elementBatch) {
        elementBatch.reset();
      }
    });
    this.elementBatches = new HashTableElementBatch[numLoadThreads];
    this.loadBatchQueues = new BlockingQueue[numLoadThreads];
    for (int i = 0; i < numLoadThreads; i++) {
      loadBatchQueues[i] = new LinkedBlockingQueue();
      elementBatches[i] = batchPool.take();
    }
  }

  private void submitQueueDrainThreads(VectorMapJoinFastTableContainer vectorMapJoinFastTableContainer,
      boolean nativeLongKey)
      throws InterruptedException {
    for (int partitionId = 0; partitionId < numLoadThreads; partitionId++) {
      int finalPartitionId = partitionId;
      this.loadTasks.add(this.loadExecService.submit(() -> {
        Map<String, String> oldMdcContext = MDC.getCopyOfContextMap();
        try {
          org.apache.tez.runtime.library.common.shuffle.ShuffleUtils.restoreMdc(
              tezContext.getTezProcessorContext().getMdcContext());
          LOG.info("Partition id {} with Queue size {}", finalPartitionId, loadBatchQueues[finalPartitionId].size());
          drainAndLoadForPartition(finalPartitionId, vectorMapJoinFastTableContainer, nativeLongKey);
        } catch (IOException | InterruptedException | SerDeException | HiveException e) {
          throw new RuntimeException("Failed to start HT Load threads", e);
        } finally {
          org.apache.tez.runtime.library.common.shuffle.ShuffleUtils.restoreMdc(oldMdcContext);
        }
      }));
    }
  }

  private void drainAndLoadForPartition(int partitionId, VectorMapJoinFastTableContainer tableContainer,
      boolean nativeLongKey)
      throws InterruptedException, IOException, HiveException, SerDeException {
    LOG.info("Starting draining thread {}", partitionId);
    long totalProcessedEntries = 0;
    BytesWritable value = new BytesWritable();
    while (true) {
      HashTableElementBatch batch = this.loadBatchQueues[partitionId].take();
      if (batch == DONE_SENTINEL) {
        break;
      }
      try {
        LOG.debug("Draining thread {} batchSize {}", partitionId, batch.getSize());
        for (int i = 0; i < batch.getSize(); i++) {
          try {
            VectorMapJoinBatchEntry h = batch.getBatch(i);
            value.setDirect(h.valueBytes, h.valueOffset, h.valueLength);
            if (!h.nativeKey) {
              tableContainer.putRow(h.hashCode,
                  new BytesWritable(h.keyBytes, h.keyOffset, h.keyLength), value);
            } else if (nativeLongKey) {
              tableContainer.putRowNative(h.hashCode, h.longKey, h.isNull, value);
            } else {
              tableContainer.putRowNative(h.hashCode,
                  h.keyBytes, h.keyOffset, h.keyLength, h.isNull, value);
            }
          } catch (Exception e) {
            throw new HiveException("Exception in draining thread put row", e);
          }
        }
        totalProcessedEntries += batch.getSize();
        LOG.debug("Draining thread {} added {} entries", partitionId, batch.getSize());
        totalEntries.accumulate(batch.getSize());
      } catch (HiveException | RuntimeException | Error e) {
        batch.discard();
        throw e;
      }
      // Offering the batch clears the row descriptors and releases their leases.
      this.batchPool.offer(batch);
    }

    LOG.info("Terminating draining thread {} after processing Entries {}", partitionId, totalProcessedEntries);
  }

  private void addQueueDoneSentinel() {
    // Add sentinel at the end of queue
    for (int i = 0; i < numLoadThreads; i++) {
      // add sentinel to the Queue not the batch!
      enqueueBatch(i);
      loadBatchQueues[i].add(DONE_SENTINEL);
    }
  }

  @Override
  public void load(MapJoinTableContainer[] mapJoinTables,
      MapJoinTableContainerSerDe[] mapJoinTableSerdes)
      throws HiveException {

    Map<Integer, String> parentToInput = desc.getParentToInput();
    Map<Integer, Long> parentKeyCounts = desc.getParentKeyCounts();

    MemoryMonitorInfo memoryMonitorInfo = desc.getMemoryMonitorInfo();
    boolean doMemCheck = false;
    long effectiveThreshold = 0;
    if (memoryMonitorInfo != null) {
      effectiveThreshold = memoryMonitorInfo.getEffectiveThreshold(desc.getMaxMemoryAvailable());

      if (memoryMonitorInfo.doMemoryMonitoring()) {
        doMemCheck = true;
        LOG.info("Memory monitoring for hash table loader enabled. {}", memoryMonitorInfo);
      }
    }

    long interruptCheckInterval = HiveConf.getLongVar(hconf, HiveConf.ConfVars.MR3_MAPJOIN_INTERRUPT_CHECK_INTERVAL);
    LOG.info("VectorMapJoin interruptCheckInterval = " + interruptCheckInterval);

    if (!doMemCheck) {
      LOG.info("Not doing hash table memory monitoring. {}", memoryMonitorInfo);
    }
    for (int pos = 0; pos < mapJoinTables.length; pos++) {
      if (pos == desc.getPosBigTable()) {
        continue;
      }

      String inputName = parentToInput.get(pos);
      LogicalInputEdge input = (LogicalInputEdge)tezContext.getInput(inputName);

      try {
        input.start();
        tezContext.getTezProcessorContext().waitForAnyInputReady(
            Collections.<Input> singletonList(input));
      } catch (Exception e) {
        throw new HiveException(e);
      }

      boolean batchesNeedCleanup = false;
      try {
        KeyValueReaderEdge kvReader = (KeyValueReaderEdge) input.getReader();
        kvReader.enableBufferReturns();

        HashTableKeyType keyType = ((VectorMapJoinDesc) desc.getVectorDesc()).getHashTableKeyType();
        boolean nativeLongKey = keyType != HashTableKeyType.STRING && keyType != HashTableKeyType.MULTI_KEY;
        VectorMapJoinBatchDeserializer batchReader = new VectorMapJoinBatchDeserializer(keyType);

        Long keyCountObj = parentKeyCounts.get(pos);
        long estKeyCount = (keyCountObj == null) ? -1 : keyCountObj;

        long approximateLogicalRecords = -1;
        try {
          approximateLogicalRecords = ((AbstractLogicalInput) input).getContext().getCounters()
            .findCounter(TaskCounter.APPROXIMATE_INPUT_RECORDS)
            .getValue();
        } catch (Exception e) {
          LOG.debug("Failed to get value for counter APPROXIMATE_INPUT_RECORDS", e);
        }
        // The counter already estimates logical rows, including rows encoded in frames.
        long keyCount = Math.max(estKeyCount, approximateLogicalRecords);
        initHTLoadingService(keyCount);
        batchesNeedCleanup = true;

        VectorMapJoinFastTableContainer tableContainer =
            new VectorMapJoinFastTableContainer(desc, hconf, keyCount, numLoadThreads);

        LOG.info("Loading hash table for input: {} cacheKey: {} tableContainer: {} smallTablePos: {} " +
                "estKeyCount : {} approximateLogicalRecords : {} keyCount : {}", inputName, cacheKey,
                tableContainer.getClass().getSimpleName(), pos, estKeyCount, approximateLogicalRecords, keyCount);

        tableContainer.setSerde(null, null); // No SerDes here.
        // Submit parallel loading Threads
        submitQueueDrainThreads(tableContainer, nativeLongKey);

        long receivedEntries = 0;
        long startTime = System.currentTimeMillis();
        while (kvReader.next()) {
          BufferLease lease = kvReader.getCurrentBufferLease();
          // currentKey, currentValue: backing byte[] arrays of BytesWritable are immutable.
          BytesWritable currentKey = kvReader.getCurrentKey();
          BytesWritable currentValue = kvReader.getCurrentValue();
          boolean isBatch = VectorMapJoinBatch.isBatchKey(currentKey);
          int logicalRows = 1;
          if (isBatch) {
            batchReader.set(currentValue);
            logicalRows = batchReader.getRowCount();
            while (batchReader.next()) {
              queueEntry(batchReader.createEntry(), lease);
            }
          } else {
            queueEntry(new VectorMapJoinBatchEntry(tableContainer.getHashCode(currentKey),
                false, false, 0,
                currentKey.getBytesRaw(), currentKey.getOffset(), currentKey.getLength(),
                currentValue.getBytesRaw(), currentValue.getOffset(), currentValue.getLength()), lease);
          }
          receivedEntries += logicalRows;
          checkLoadProgress(tableContainer, inputName, receivedEntries, logicalRows,
              interruptCheckInterval, doMemCheck, memoryMonitorInfo, effectiveThreshold);
        }

        LOG.info("Finished loading the queue for input: {} waiting {} minutes for TPool shutdown", inputName, 2);
        addQueueDoneSentinel();
        loadExecService.shutdown();

        if (!loadExecService.awaitTermination(2, TimeUnit.MINUTES)) {
          throw new HiveException("Failed to complete the hash table loader. Loading timed out.");
        }
        for (Future<?> loadTask : loadTasks) {
          loadTask.get();
        }
        batchesNeedCleanup = false;
        assert totalEntries.get() == receivedEntries;
        batchPool.clear();
        LOG.info("Total received entries: {} Threads {} HT entries: {}", receivedEntries, numLoadThreads, totalEntries.get());

        long delta = System.currentTimeMillis() - startTime;
        htLoadCounter.increment(delta);

        tableContainer.seal();
        mapJoinTables[pos] = tableContainer;
        if (doMemCheck) {
          LOG.info("Finished loading hash table for input: {} cacheKey: {} numEntries: {} " +
              "estimatedMemoryUsage: {} Load Time : {} ", inputName, cacheKey, receivedEntries,
            tableContainer.getEstimatedMemorySize(), delta);
        } else {
          LOG.info("Finished loading hash table for input: {} cacheKey: {} numEntries: {} Load Time : {} ",
                  inputName, cacheKey, receivedEntries, delta);
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new HiveException(e);
      } catch (HiveException e) {
        throw e;
      } catch (Exception e) {
        throw new HiveException(e);
      } finally {
        if (loadExecService != null && !loadExecService.isTerminated()) {
          loadExecService.shutdownNow();
        }
        if (batchesNeedCleanup) {
          discardPendingBatches();
        }
      }
    }
  }

  private void queueEntry(VectorMapJoinBatchEntry entry, BufferLease lease) {
    int partitionId = ((int) entry.hashCode >>> partitionShift) & partitionMask;
    if (elementBatches[partitionId].addElement(entry, lease)) {
      enqueueBatch(partitionId);
      elementBatches[partitionId] = batchPool.take();
    }
  }

  private void enqueueBatch(int partitionId) {
    loadBatchQueues[partitionId].add(elementBatches[partitionId]);
    elementBatches[partitionId] = null;
  }

  private void discardPendingBatches() {
    for (int i = 0; i < numLoadThreads; i++) {
      HashTableElementBatch staged = elementBatches[i];
      if (staged != null) {
        elementBatches[i] = null;
        staged.discard();
      }
      // Polling transfers ownership from the queue, just as take() does for a worker.
      HashTableElementBatch queued;
      while ((queued = loadBatchQueues[i].poll()) != null) {
        if (queued != DONE_SENTINEL) {
          queued.discard();
        }
      }
    }
  }

  private static void checkLoadProgress(VectorMapJoinFastTableContainer tableContainer, String inputName,
      long numEntries, int logicalRows, long interruptCheckInterval, boolean doMemCheck,
      MemoryMonitorInfo memoryMonitorInfo, long effectiveThreshold) throws InterruptedException {
    // A frame can cross a check interval without ending exactly on its boundary.
    if ((numEntries % interruptCheckInterval < logicalRows) && Thread.interrupted()) {
      throw new InterruptedException("Hash table loading interrupted");
    }

    if (doMemCheck && (numEntries % memoryMonitorInfo.getMemoryCheckInterval() < logicalRows)) {
      final long estMemUsage = tableContainer.getEstimatedMemorySize();
      if (estMemUsage > effectiveThreshold) {
        String msg = "Hash table loading exceeded memory limits for input: " + inputName +
            " numEntries: " + numEntries + " estimatedMemoryUsage: " + estMemUsage +
            " effectiveThreshold: " + effectiveThreshold + " memoryMonitorInfo: " + memoryMonitorInfo;
        LOG.error(msg);
        throw new MapJoinMemoryExhaustionError(msg);
      }
    }
  }

  private static class HashTableElementBatch {

    private static final int BATCH_SIZE = VectorizedRowBatch.DEFAULT_SIZE;
    private final VectorMapJoinBatchEntry[] batch;
    private final List<BufferLease> leases = new ArrayList<>();
    private int currentIndex;

    public HashTableElementBatch() {
      this.batch = new VectorMapJoinBatchEntry[BATCH_SIZE];
      this.currentIndex = 0;
    }

    public boolean addElement(VectorMapJoinBatchEntry h, BufferLease lease) {
      assert currentIndex < BATCH_SIZE;
      // The reader emits all rows backed by one lease before moving to the next one.
      if (lease != null && (leases.isEmpty() || leases.getLast() != lease)) {
        assert !leases.contains(lease);
        leases.add(lease);
        lease.retain();
      }
      this.batch[this.currentIndex++] = h;
      return (this.currentIndex == BATCH_SIZE);
    }

    public VectorMapJoinBatchEntry getBatch(int i) {
      return this.batch[i];
    }

    public int getSize() {
      return this.currentIndex;
    }

    public void reset() {
      // In particular, release references to shared frame arrays after insertion.
      clear(false);
    }

    public void discard() {
      clear(true);
    }

    private void clear(boolean discard) {
      Arrays.fill(batch, 0, currentIndex, null);
      this.currentIndex = 0;
      for (int i = 0; i < leases.size(); i++) {
        BufferLease lease = leases.get(i);
        if (discard) {
          lease.discard();
        } else {
          lease.release();
        }
      }
      leases.clear();
    }
  }
}
