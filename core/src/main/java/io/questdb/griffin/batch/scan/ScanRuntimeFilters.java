/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/

package io.questdb.griffin.batch.scan;

import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.join.ScanRuntimeFilter;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Shared dynamic runtime-filter evaluation state for {@link TableScan} and {@link IoTableScan}:
 * Level 1 designated-timestamp partition pruning, Level 2A Parquet row-group / inline Bloom
 * pushdown condition building, Level 2C Parquet page-index descriptors, and listener stats.
 */
final class ScanRuntimeFilters implements TablePageFrameCursor.DynamicRowGroupListener, TablePageFrameCursor.DynamicPageStatsListener {
    static final int LEVEL1_CONTINUE = 2;
    static final int LEVEL1_DONE = 1;
    static final int LEVEL1_EMPTY = 0;
    private @Nullable ObjList<ScanRuntimeFilter.Binding> bindings;
    private @Nullable ObjList<RuntimeFilter.ConsumerStats> dynamicConditionStats;
    private @Nullable ObjList<PushdownFilterCondition> dynamicConditions;
    private @Nullable LongList dynamicIntervals;
    private boolean hasDynamicIntervals;
    private boolean hasRows = true;
    private boolean isApplied;
    private long prunedPartitionCount = -1;
    private @Nullable IntList rfPageColumnTypes;
    private @Nullable LongList rfPageHandles;
    private @Nullable ObjList<RuntimeFilter.ConsumerStats> rfPageStats;
    private @Nullable IntList rfPageWriterIndexes;
    private @Nullable LongList tmpRangePair;

    int applyLevel1(@Nullable TableReader reader, @Nullable LongList staticIntervals, boolean isPartitionPruningAllowed) {
        if (bindings == null || bindings.size() == 0) {
            return LEVEL1_DONE;
        }
        if (isApplied) {
            return hasRows ? LEVEL1_DONE : LEVEL1_EMPTY;
        }
        isApplied = true;
        hasDynamicIntervals = false;
        prunedPartitionCount = -1;

        final int rfCount = bindings.size();
        final int totalPartitions = reader != null ? reader.getPartitionCount() : 0;
        final boolean isPartitioned = reader != null && PartitionBy.isPartitioned(reader.getPartitionedBy());

        for (int i = 0; i < rfCount; i++) {
            final ScanRuntimeFilter.Binding binding = bindings.getQuick(i);
            if (binding.filter.isEmpty()) {
                if (isPartitioned && totalPartitions > 0) {
                    final long alreadyPruned = staticIntervals != null ? MorselScan.countPrunedPartitions(reader, staticIntervals) : 0;
                    binding.stats.addPartitionStats(Math.max(0, totalPartitions - alreadyPruned), totalPartitions);
                    prunedPartitionCount = totalPartitions;
                }
                hasRows = false;
                return LEVEL1_EMPTY;
            }
        }

        if (isPartitionPruningAllowed && reader != null && reader.getMetadata().getTimestampIndex() >= 0) {
            final int tsType = reader.getMetadata().getColumnType(reader.getMetadata().getTimestampIndex());
            long runningPruned = staticIntervals != null ? MorselScan.countPrunedPartitions(reader, staticIntervals) : 0;
            for (int i = 0; i < rfCount; i++) {
                final ScanRuntimeFilter.Binding binding = bindings.getQuick(i);
                if (!binding.descriptor.canPrunePartitions()) {
                    continue;
                }
                if (tmpRangePair == null) {
                    tmpRangePair = new LongList(2);
                } else {
                    tmpRangePair.clear();
                }
                final int rc = RuntimeFilterPushdown.computeTimestampRange(binding.filter, binding.descriptor, tsType, tmpRangePair);
                if (rc == RuntimeFilterPushdown.RANGE_EMPTY) {
                    if (isPartitioned && totalPartitions > 0) {
                        binding.stats.addPartitionStats(Math.max(0, totalPartitions - runningPruned), totalPartitions);
                        prunedPartitionCount = totalPartitions;
                    }
                    hasRows = false;
                    return LEVEL1_EMPTY;
                }
                if (rc == RuntimeFilterPushdown.RANGE_OK) {
                    intersectDynamicRange(staticIntervals, tmpRangePair.getQuick(0), tmpRangePair.getQuick(1));
                    if (isPartitioned && totalPartitions > 0) {
                        final long afterPruned = MorselScan.countPrunedPartitions(reader, dynamicIntervals);
                        binding.stats.addPartitionStats(Math.max(0, afterPruned - runningPruned), totalPartitions);
                        runningPruned = afterPruned;
                    }
                }
            }
            if (hasDynamicIntervals) {
                prunedPartitionCount = runningPruned;
                if (dynamicIntervals.size() == 0) {
                    hasRows = false;
                    return LEVEL1_EMPTY;
                }
            }
        }
        return LEVEL1_CONTINUE;
    }

    boolean buildLevel2(RecordMetadata targetMeta, @Nullable TableReaderMetadata pageIndexMeta) {
        final int rfCount = bindings.size();
        if (dynamicConditions == null) {
            dynamicConditions = new ObjList<>(rfCount);
            dynamicConditionStats = new ObjList<>(rfCount);
        } else {
            RuntimeFilterPushdown.clearConditions(dynamicConditions, dynamicConditionStats);
        }
        if (tmpRangePair == null) {
            tmpRangePair = new LongList(2);
        }
        if (!RuntimeFilterPushdown.buildPushdownConditions(bindings, targetMeta, dynamicConditions, dynamicConditionStats, tmpRangePair)) {
            hasRows = false;
            return false;
        }
        if (pageIndexMeta != null) {
            populateRfPageFilters(pageIndexMeta, true);
        }
        hasRows = true;
        return true;
    }

    /**
     * Builds Level 2A pushdown conditions and direct RF row-group/page-index descriptors for external
     * {@code read_parquet()} files (storing scan column indexes instead of table writer indexes).
     */
    boolean buildLevel2ForFile(RecordMetadata fileMeta) {
        if (!buildLevel2(fileMeta, null)) {
            return false;
        }
        populateRfPageFilters(fileMeta, false);
        return true;
    }

    private void populateRfPageFilters(RecordMetadata meta, boolean isUsingWriterIndex) {
        final int rfCount = bindings.size();
        if (rfPageWriterIndexes == null) {
            rfPageWriterIndexes = new IntList(rfCount);
            rfPageColumnTypes = new IntList(rfCount);
            rfPageHandles = new LongList(rfCount);
            rfPageStats = new ObjList<>(rfCount);
        } else {
            clearPageFilters();
        }
        for (int i = 0; i < rfCount; i++) {
            final ScanRuntimeFilter.Binding binding = bindings.getQuick(i);
            final ScanRuntimeFilter desc = binding.descriptor;
            final RuntimeFilter rf = binding.filter;
            if (!desc.canPruneRowGroups() || !rf.isActive() || rf.getNativeHandle() == 0 || desc.getSpec().isComposite()) {
                continue;
            }
            final int tableColIdx = desc.getTableColumnIndex();
            if (tableColIdx < 0 || tableColIdx >= meta.getColumnCount()) {
                continue;
            }
            rfPageWriterIndexes.add(isUsingWriterIndex ? meta.getWriterIndex(tableColIdx) : tableColIdx);
            rfPageColumnTypes.add(meta.getColumnType(tableColIdx));
            rfPageHandles.add(rf.getNativeHandle());
            rfPageStats.add(binding.stats);
        }
    }

    void clearApplied() {
        clearPageFilters();
        if (dynamicConditions != null) {
            RuntimeFilterPushdown.clearConditions(dynamicConditions, dynamicConditionStats);
        }
        isApplied = false;
        hasRows = true;
        hasDynamicIntervals = false;
        prunedPartitionCount = -1;
    }

    @Nullable ObjList<PushdownFilterCondition> getDynamicConditions() {
        return dynamicConditions;
    }

    @Nullable LongList getDynamicIntervals() {
        return dynamicIntervals;
    }

    long getPrunedPartitionCount() {
        return prunedPartitionCount;
    }

    @Nullable IntList getRfPageColumnTypes() {
        return rfPageColumnTypes;
    }

    @Nullable LongList getRfPageHandles() {
        return rfPageHandles;
    }

    @Nullable IntList getRfPageWriterIndexes() {
        return rfPageWriterIndexes;
    }

    boolean hasDynamicConditions() {
        return dynamicConditions != null && dynamicConditions.size() > 0;
    }

    boolean hasDynamicIntervals() {
        return hasDynamicIntervals;
    }

    boolean hasDynamicPageFilters() {
        return rfPageWriterIndexes != null && rfPageWriterIndexes.size() > 0;
    }

    boolean hasFilters() {
        return bindings != null && bindings.size() > 0;
    }

    boolean hasPartitionFilter() {
        if (bindings != null) {
            for (int i = 0, n = bindings.size(); i < n; i++) {
                if (bindings.getQuick(i).descriptor.canPrunePartitions()) {
                    return true;
                }
            }
        }
        return false;
    }

    boolean hasUnready(ObjList<RuntimeFilter> candidates) {
        if (bindings != null) {
            for (int i = 0, n = bindings.size(); i < n; i++) {
                final RuntimeFilter rf = bindings.getQuick(i).filter;
                if (rf.isUnbuilt() && RuntimeFilter.contains(candidates, rf)) {
                    return true;
                }
            }
        }
        return false;
    }

    @Override
    public void onDynamicPageStats(int rfIndex, long prunedPages, long totalPages) {
        if (rfPageStats != null && rfIndex >= 0 && rfIndex < rfPageStats.size()) {
            rfPageStats.getQuick(rfIndex).addPageStats(prunedPages, totalPages);
        }
    }

    @Override
    public void onDynamicRowGroupByRfIndex(int prunedRfIndex) {
        if (rfPageStats != null) {
            RuntimeFilterPushdown.recordDynamicRowGroup(rfPageStats, prunedRfIndex);
        }
    }

    @Override
    public void onDynamicRowGroup(int prunedConditionIndex) {
        if (dynamicConditionStats != null) {
            RuntimeFilterPushdown.recordDynamicRowGroup(dynamicConditionStats, prunedConditionIndex);
        }
    }

    void resetForOpen(boolean isResetStats) {
        isApplied = false;
        hasRows = true;
        hasDynamicIntervals = false;
        prunedPartitionCount = -1;
        if (isResetStats && bindings != null) {
            for (int i = 0, n = bindings.size(); i < n; i++) {
                bindings.getQuick(i).stats.reset();
            }
        }
    }

    void setBindings(@Nullable ObjList<ScanRuntimeFilter.Binding> bindings) {
        this.bindings = bindings;
    }

    private void clearPageFilters() {
        if (rfPageWriterIndexes != null) {
            rfPageWriterIndexes.clear();
            rfPageColumnTypes.clear();
            rfPageHandles.clear();
            rfPageStats.clear();
        }
    }

    private void intersectDynamicRange(@Nullable LongList staticIntervals, long lo, long hi) {
        if (dynamicIntervals == null) {
            dynamicIntervals = new LongList(4);
        }
        if (!hasDynamicIntervals) {
            dynamicIntervals.clear();
            if (staticIntervals != null) {
                dynamicIntervals.addAll(staticIntervals);
            } else {
                dynamicIntervals.add(lo);
                dynamicIntervals.add(hi);
                hasDynamicIntervals = true;
                return;
            }
            hasDynamicIntervals = true;
        }
        if (dynamicIntervals.size() > 0) {
            final int divider = dynamicIntervals.size();
            dynamicIntervals.add(lo);
            dynamicIntervals.add(hi);
            IntervalUtils.intersectInPlace(dynamicIntervals, divider);
        }
    }
}
