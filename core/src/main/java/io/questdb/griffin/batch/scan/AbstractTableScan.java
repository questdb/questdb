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

import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.batch.RowRetention;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.join.ScanRuntimeFilter;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Shared state and final helpers for table scans ({@link TableScan} and {@link IoTableScan}):
 * schema/direction configuration, row-limit bounds, dictionary hints, dynamic runtime-filter
 * delegation, Tier-1 timestamp peeking, and {@link PlanAnalysis} scan stats recording.
 */
abstract class AbstractTableScan implements MorselScan, MorselFrames, RowRetention {
    protected final @Nullable IntList columnIndexes;
    protected final boolean isBackward;
    // a partition splits into frames as for one driver, see PhysicalTableScan#fixFrames
    protected final boolean isFrameSplitFixed;
    protected final RecordMetadata metadata;
    protected final ScanRuntimeFilters runtimeFilters = new ScanRuntimeFilters();
    protected @Nullable PlanAnalysis analysis;
    protected long analyzedSkippedPartitions;
    protected @Nullable IntHashSet auxOnlyColumns;
    protected @Nullable IntHashSet dictColumns;
    protected boolean hasAnalyzedClaim;
    protected boolean hasAnalyzedNative;
    protected boolean hasAnalyzedParquet;
    protected boolean isPeekedEmpty;
    protected volatile boolean isSinkAdmitting;
    protected long rowHi;
    protected long rowLo;
    protected long rowsLeft;
    protected volatile @Nullable ScanPrefilter scanPrefilter;
    protected long skipLeft;

    AbstractTableScan(RecordMetadata metadata, @Nullable IntList columnIndexes, boolean isBackward, boolean isFrameSplitFixed) {
        this.metadata = metadata;
        this.columnIndexes = columnIndexes;
        this.isBackward = isBackward;
        this.isFrameSplitFixed = isFrameSplitFixed;
    }

    @Override
    public final @Nullable IntHashSet auxOnlyColumns() { return auxOnlyColumns; }

    @Override
    public final @Nullable IntHashSet dictColumns() { return dictColumns; }

    @Override
    public final RecordMetadata getMetadata() { return metadata; }

    @Override
    public final @Nullable ScanPrefilter getScanPrefilter() { return scanPrefilter; }

    @Override
    public final boolean hasRuntimeFilters() { return runtimeFilters.hasFilters(); }

    @Override
    public final boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) { return runtimeFilters.hasUnready(candidates); }

    @Override
    public final boolean isBackward() { return isBackward; }

    @Override
    public final boolean isSinkAdmitting() { return isSinkAdmitting; }

    @Override
    public final void setRuntimeFilters(ObjList<ScanRuntimeFilter.Binding> bindings) { runtimeFilters.setBindings(bindings); }

    @Override
    public void setScanPrefilter(@Nullable ScanPrefilter prefilter) { this.scanPrefilter = prefilter; }

    @Override
    public final void setSinkAdmitting(boolean admitting) { this.isSinkAdmitting = admitting; }

    final void setAuxOnlyColumns(@Nullable IntHashSet auxOnlyColumns) { this.auxOnlyColumns = auxOnlyColumns; }

    final void setDictColumns(@Nullable IntHashSet dictColumns) { this.dictColumns = dictColumns; }

    protected final void beginAnalysis(@Nullable PlanAnalysis activeAnalysis, long skippedPartitions) {
        if (activeAnalysis != null) {
            hasAnalyzedClaim = false;
            hasAnalyzedNative = false;
            hasAnalyzedParquet = false;
            analyzedSkippedPartitions = skippedPartitions;
        }
        analysis = activeAnalysis;
    }

    protected final long limit(long rows) {
        return Math.max(0, Math.min(rows, rowHi) - rowLo);
    }

    protected final long peekFirstTimestampTier1(TableReader reader, boolean hasIntervalFilter, @Nullable LongList intervals) {
        if (reader.getMetadata().getTimestampIndex() < 0 || reader.size() <= 0) {
            return Numbers.LONG_NULL;
        }
        final long minTs = reader.getMinTimestamp();
        if (minTs == Long.MAX_VALUE || minTs == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        if (!hasIntervalFilter) {
            return minTs;
        }
        if (intervals != null) {
            final int index = MorselScan.firstIntervalIndexAtOrAbove(intervals, minTs);
            if (index < 0) {
                isPeekedEmpty = true;
                return Numbers.LONG_NULL;
            }
            final long firstLo = intervals.getQuick(index);
            if (firstLo <= minTs) {
                return minTs;
            }
            final long maxTs = reader.getMaxTimestamp();
            if (maxTs != Long.MIN_VALUE && firstLo > maxTs) {
                isPeekedEmpty = true;
                return Numbers.LONG_NULL;
            }
        }
        return Numbers.LONG_NULL;
    }

    protected final void recordFrameAnalysis(PlanAnalysis activeAnalysis, String mode, long bytesRead, long skippedRowGroups) {
        activeAnalysis.recordScanStats(this, mode, hasAnalyzedNative, hasAnalyzedParquet || skippedRowGroups > 0,
                hasAnalyzedClaim ? bytesRead : PlanAnalysis.UNCLAIMED_BYTES, analyzedSkippedPartitions, skippedRowGroups);
    }

    protected final void resetBounds() {
        rowLo = 0;
        rowHi = Long.MAX_VALUE;
    }

    protected final void resetScanPrefilter() {
        isSinkAdmitting = false;
        scanPrefilter = null;
    }

    protected final void resetCommonState(long initialRowsLeft) {
        isPeekedEmpty = false;
        skipLeft = rowLo;
        rowsLeft = initialRowsLeft;
    }

    protected final void syncAnalyzedSkippedPartitions() {
        final long pruned = runtimeFilters.getPrunedPartitionCount();
        if (analysis != null && pruned >= 0) {
            analyzedSkippedPartitions = pruned;
        }
    }
}
