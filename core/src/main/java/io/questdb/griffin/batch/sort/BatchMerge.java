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

package io.questdb.griffin.batch.sort;

import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchLease;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.BufferPool;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeSort;
import io.questdb.std.BitSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * Merges sources, each in the order of the same timestamp column, into that order, which {@link NativeSort} computes: of
 * rows with equal timestamps, an earlier source's come first. The plan describes a merge of merges in the same
 * order as one merge of all their sources, see {@link PhysicalMerge}. Interleaved rows are copied into an owned batch,
 * each once; the rows of the last source left pass through. A call reads every batch it merges before it copies a row,
 * so a pause leaves no output behind.
 */
public final class BatchMerge implements BatchSource {
    // Average stretch length at or above which bulk contiguous-run copies outperform row-by-row native gather.
    static final int MIN_STRETCH_COPY_AVG_ROWS = 8;
    // the current batch of each source, null when the source needs its next batch or has ended
    private final ObjList<BatchView> batches = new ObjList<>();
    private final BatchCopier copier;
    private final BitSet ended = new BitSet();
    private final boolean isAscending;
    private final RecordMetadata metadata;
    private final BatchView output;
    // the head row of each source's current batch
    private final IntList rows = new IntList();
    private final BatchView slice;
    private final ObjList<BatchSource> sources;
    private final int timestampIndex;
    private final int timestampType;
    // the sources whose current batch the merge has not read
    private final BitSet unfed = new BitSet();
    private long allocator;
    // scratch native buffer for per-stream column descriptors and skip positions
    private final KeptBlock descriptor;
    private final @Nullable BufferPool pool;
    // per-source pooled copies used only when publishing unretainable input batches (e.g., decoded Parquet frames)
    private final @Nullable ObjList<BatchView> retainedBatches;
    private long demand = Long.MAX_VALUE;
    private long enoughRows = Long.MAX_VALUE;
    // leading merged rows to skip without copying payload columns (set by direct downstream BatchLimit)
    private long skipLeft;
    // the native merge of the timestamps, or 0 before the first batch of the execution
    private long streams;
    private @Nullable MemoryTracker tracker;

    /**
     * Owns {@code sources} once constructed.
     */
    public BatchMerge(RecordMetadata metadata, ObjList<BatchSource> sources, int timestampIndex, boolean isAscending) throws SqlException {
        this(metadata, BatchCopier.forExecution(metadata), sources, timestampIndex, isAscending, null, null);
    }

    /**
     * {@code copier}: the copier of rows of {@code metadata}, which reads no state, so that the merges of every execution
     * of a plan share the plan's.
     */
    BatchMerge(RecordMetadata metadata, BatchCopier copier, ObjList<BatchSource> sources, int timestampIndex, boolean isAscending, @Nullable ExecutionMemory memory) {
        this(metadata, copier, sources, timestampIndex, isAscending, memory, null);
    }

    /**
     * When {@code pool} is non-null, output and unretainable branch batches publish through {@code pool} so downstream
     * {@link BatchLease}s can retain them across frame releases and subsequent morsels.
     */
    BatchMerge(RecordMetadata metadata, BatchCopier copier, ObjList<BatchSource> sources, int timestampIndex, boolean isAscending,
               @Nullable ExecutionMemory memory, @Nullable BufferPool pool) {
        assert ColumnType.isTimestamp(metadata.getColumnType(timestampIndex));
        this.timestampIndex = timestampIndex;
        this.isAscending = isAscending;
        this.copier = copier;
        this.metadata = metadata;
        this.descriptor = new KeptBlock(memory);
        this.pool = pool;
        this.output = pool != null
                ? new BatchView(metadata.getColumnCount(), BatchRuntime.BATCH_ROW_COUNT, pool)
                : BatchView.ofBatches(metadata.getColumnCount());
        this.slice = new BatchView(metadata.getColumnCount());
        this.sources = sources;
        this.timestampType = metadata.getColumnType(timestampIndex);
        batches.setPos(sources.size());
        rows.setPos(sources.size());
        if (pool != null) {
            this.retainedBatches = new ObjList<>(sources.size());
            this.retainedBatches.setPos(sources.size());
        } else {
            this.retainedBatches = null;
        }
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        tracker = executionContext.getMemoryTracker();
        output.open(tracker);
        if (retainedBatches != null) {
            for (int i = 0, n = retainedBatches.size(); i < n; i++) {
                final BatchView copy = retainedBatches.getQuick(i);
                if (copy != null) {
                    copy.open(tracker);
                }
            }
        }
        allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT, tracker);
        reset();
        for (int i = 0, n = sources.size(); i < n; i++) {
            open.then(sources.getQuick(i)::beginOpen);
        }
    }

    @Override
    public long calculateSize() {
        long size = 0;
        for (int i = 0, n = sources.size(); i < n; i++) {
            size = BatchSource.unionSize(size, sources.getQuick(i).calculateSize());
        }
        return size;
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeObjListBestEffort(failure, sources);
        sources.clear();
        if (retainedBatches != null) {
            failure = Misc.freeObjListBestEffort(failure, retainedBatches);
            retainedBatches.clear();
        }
        failure = Misc.freeBestEffort(failure, output);
        descriptor.destroy();
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, slice));
    }

    @Override
    public void demand(long rows, long enoughRows) {
        this.demand = rows;
        this.enoughRows = enoughRows;
    }

    void setSkipRows(long skipRows) {
        this.skipLeft = skipRows;
    }

    @Override
    public void finishRead() {
        for (int i = 0, n = sources.size(); i < n; i++) {
            sources.getQuick(i).finishRead();
        }
    }

    /**
     * The sources take the keys of a SYMBOL column from one dictionary, see {@code BatchSetPlanner}, so that a copy may
     * hold the keys of several.
     */
    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return sources.getQuick(0).getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return sources.getQuick(0).newSymbolTable(columnIndex);
    }

    @Override
    public @Nullable BatchView next() {
        while (true) {
            final long branchDemand = skipLeft > 0
                    ? (demand > Long.MAX_VALUE - skipLeft ? Long.MAX_VALUE : demand + skipLeft)
                    : demand;
            final long branchEnough = skipLeft > 0
                    ? (enoughRows > Long.MAX_VALUE - skipLeft ? Long.MAX_VALUE : enoughRows + skipLeft)
                    : enoughRows;
            int live = 0;
            int last = -1;
            for (int i = 0, n = sources.size(); i < n; i++) {
                if (batches.getQuick(i) == null && !ended.get(i)) {
                    final BatchSource source = sources.getQuick(i);
                    source.demand(branchDemand, branchEnough);
                    final BatchView batch = source.next();
                    if (batch == null) {
                        ended.set(i);
                    } else {
                        final BatchView ready = pool != null && !batch.canRetainColumns() ? copyIntoRetained(i, batch) : batch;
                        batches.setQuick(i, ready);
                        rows.setQuick(i, 0);
                        unfed.set(i);
                    }
                }
                if (batches.getQuick(i) != null) {
                    live++;
                    last = i;
                }
            }
            if (live == 0) {
                return null;
            }
            if (live == 1) {
                if (skipLeft > 0) {
                    final BatchView batch = batches.getQuick(last);
                    final int rowLo = rows.getQuick(last);
                    final int avail = batch.getRowCount() - rowLo;
                    if (skipLeft >= avail) {
                        skipLeft -= avail;
                        batches.setQuick(last, null);
                        continue;
                    }
                    rows.setQuick(last, rowLo + (int) skipLeft);
                    skipLeft = 0;
                }
                return rest(last);
            }
            for (int i = 0, n = sources.size(); i < n; i++) {
                if (unfed.get(i)) {
                    feed(i, batches.getQuick(i));
                    unfed.unset(i);
                }
            }
            if (skipLeft > 0) {
                final int streamCount = sources.size();
                final long posAddr = descriptor.get((long) streamCount * Integer.BYTES, tracker);
                final int maxSkip = (int) Math.min(skipLeft, Integer.MAX_VALUE);
                final int skipped = NativeSort.skipStreams(streams, maxSkip, posAddr, streamCount);
                if (skipped == 0) {
                    throw CairoException.nonCritical().put("unsorted stream batch");
                }
                for (int i = 0; i < streamCount; i++) {
                    final BatchView batch = batches.getQuick(i);
                    if (batch != null) {
                        final int pos = Unsafe.getInt(posAddr + ((long) i << 2));
                        rows.setQuick(i, pos);
                        if (pos == batch.getRowCount()) {
                            batches.setQuick(i, null);
                        }
                    }
                }
                skipLeft -= skipped;
                continue;
            }
            // ends at the last row of a source's batch, as its next batch may rank before the rows of the others
            final int maxStepRows = demand > 0 && demand < BatchRuntime.BATCH_ROW_COUNT
                    ? (int) demand
                    : BatchRuntime.BATCH_ROW_COUNT;
            final long step = NativeSort.stepStreams(streams, maxStepRows);
            final long n = Unsafe.getLong(step + NativeSort.STEP_COUNT_OFFSET);
            if (n == 0) {
                throw CairoException.nonCritical().put("unsorted stream batch");
            }
            long stretch = Unsafe.getLong(step + NativeSort.STEP_STRETCHES_OFFSET);
            if (n == 1) {
                final int source = Unsafe.getInt(stretch + NativeSort.STRETCH_STREAM_OFFSET);
                final int lo = Unsafe.getInt(stretch + NativeSort.STRETCH_LO_OFFSET);
                final int hi = Unsafe.getInt(stretch + NativeSort.STRETCH_HI_OFFSET);
                final BatchView batch = batches.getQuick(source);
                rows.setQuick(source, hi);
                final int rowCount = batch.getRowCount();
                if (hi == rowCount) {
                    batches.setQuick(source, null);
                }
                if (lo == 0 && hi == rowCount) {
                    return batch;
                }
                slice.slice(batch, lo, hi - lo);
                return slice;
            }
            int totalRows = 0;
            final long end = stretch + n * NativeSort.STRETCH_SIZE;
            for (long p = stretch; p < end; p += NativeSort.STRETCH_SIZE) {
                totalRows += Unsafe.getInt(p + NativeSort.STRETCH_HI_OFFSET) - Unsafe.getInt(p + NativeSort.STRETCH_LO_OFFSET);
            }
            copier.clear(output);
            if (shouldGatherNatively(totalRows, n) && canGatherNatively()) {
                gatherNatively(stretch, end, totalRows);
                return output;
            }
            for (long p = stretch; p < end; p += NativeSort.STRETCH_SIZE) {
                final int source = Unsafe.getInt(p + NativeSort.STRETCH_STREAM_OFFSET);
                final int hi = Unsafe.getInt(p + NativeSort.STRETCH_HI_OFFSET);
                final BatchView batch = batches.getQuick(source);
                copier.append(batch, Unsafe.getInt(p + NativeSort.STRETCH_LO_OFFSET), hi, output);
                rows.setQuick(source, hi);
                if (hi == batch.getRowCount()) {
                    batches.setQuick(source, null);
                }
            }
            return output;
        }
    }

    static boolean shouldGatherNatively(int totalRows, long stretchCount) {
        return totalRows < stretchCount * MIN_STRETCH_COPY_AVG_ROWS;
    }

    private boolean canGatherNatively() {
        for (int s = 0, n = sources.size(); s < n; s++) {
            final BatchView batch = batches.getQuick(s);
            if (batch != null && (batch.hasRowIds() || batch.deferredProjection != null)) {
                return false;
            }
        }
        return true;
    }

    private void gatherNatively(long stretches, long end, int totalRows) {
        final int inputs = sources.size();
        final int columnCount = metadata.getColumnCount();
        final long descs = descriptor.get((long) inputs * NativeExpressions.COLUMN_DESC_SIZE, tracker);
        for (int c = 0; c < columnCount; c++) {
            final int type = metadata.getColumnType(c);
            final int tag = ColumnType.tagOf(type);
            SymbolTable symbols = null;
            BufferOwner symbolOwner = null;
            boolean hasErrors = false;
            final int varKind = switch (tag) {
                case ColumnType.VARCHAR -> NativeSort.GATHER_VAR_VARCHAR;
                case ColumnType.STRING, ColumnType.ARRAY_STRING -> NativeSort.GATHER_VAR_STRING;
                case ColumnType.BINARY -> NativeSort.GATHER_VAR_BINARY;
                default -> -1;
            };
            boolean isFixedEligible = varKind < 0
                    && tag != ColumnType.RECORD
                    && ColumnView.layoutOf(type, false) == ColumnView.LAYOUT_FIXED;
            boolean isVarEligible = varKind >= 0;
            for (int s = 0; s < inputs; s++) {
                final BatchView batch = batches.getQuick(s);
                if (batch == null) {
                    continue;
                }
                final ColumnView col = batch.getColumn(c);
                if (symbols == null) {
                    symbols = col.getSymbolTable();
                    if (symbols != null) {
                        symbolOwner = col.getSymbolOwner();
                    }
                }
                if (col.hasRowErrors()) {
                    hasErrors = true;
                    isFixedEligible = false;
                    isVarEligible = false;
                    continue;
                }
                final int layout = col.getLayout();
                if (isFixedEligible && layout != ColumnView.LAYOUT_FIXED && layout != ColumnView.LAYOUT_ABSENT) {
                    isFixedEligible = false;
                }
                if (isVarEligible) {
                    isVarEligible = switch (varKind) {
                        case NativeSort.GATHER_VAR_VARCHAR ->
                                (layout == ColumnView.LAYOUT_VARCHAR && !col.isAuxOnlyVarchar()) || layout == ColumnView.LAYOUT_ABSENT;
                        case NativeSort.GATHER_VAR_STRING ->
                                layout == ColumnView.LAYOUT_STRING || layout == ColumnView.LAYOUT_ABSENT;
                        case NativeSort.GATHER_VAR_BINARY ->
                                layout == ColumnView.LAYOUT_BINARY || layout == ColumnView.LAYOUT_ABSENT;
                        default -> false;
                    };
                }
            }
            if (!hasErrors && isFixedEligible) {
                describeColumnForGather(descs, inputs, c, type);
                final ColumnBuffer buffer = output.getBuffer(c, type);
                final long dst = buffer.appendFixedRows(totalRows);
                NativeSort.gatherFixed(streams, descs, inputs, type, dst);
                final ColumnView outCol = output.getColumn(c);
                buffer.publish(outCol, symbols != null ? symbols : outCol.getSymbolTable());
                if (symbols != null && outCol.getSymbolTable() == symbols) {
                    outCol.setSymbolOwner(symbolOwner);
                }
            } else if (!hasErrors && isVarEligible) {
                describeColumnForGather(descs, inputs, c, type);
                final long dataBytes = NativeSort.varSize(streams, descs, inputs, varKind);
                final ColumnBuffer buffer = output.getBuffer(c, type);
                if (varKind != NativeSort.GATHER_VAR_VARCHAR) {
                    buffer.initVarOffsetZero();
                }
                final long auxBytes = varKind == NativeSort.GATHER_VAR_VARCHAR
                        ? ((long) totalRows << 4)
                        : ((long) totalRows << 3);
                final long baseDataOff = buffer.getDataAppendOffset();
                final long dstAux = buffer.appendAuxBytes(auxBytes);
                final long dstData = dataBytes > 0 ? buffer.appendDataBytes(dataBytes) : 0L;
                NativeSort.gatherVar(streams, descs, inputs, varKind, dstAux, dstData, baseDataOff);
                buffer.publish(output.getColumn(c), null);
            } else {
                appendColumnStretches(c, type, symbols, symbolOwner, stretches, end);
            }
        }
        output.setRowCount(totalRows);
        for (long p = stretches; p < end; p += NativeSort.STRETCH_SIZE) {
            final int source = Unsafe.getInt(p + NativeSort.STRETCH_STREAM_OFFSET);
            rows.setQuick(source, Unsafe.getInt(p + NativeSort.STRETCH_HI_OFFSET));
        }
        for (int s = 0; s < inputs; s++) {
            final BatchView batch = batches.getQuick(s);
            if (batch != null && rows.getQuick(s) == batch.getRowCount()) {
                batches.setQuick(s, null);
            }
        }
    }

    private void describeColumnForGather(long descs, int inputs, int colIndex, int type) {
        for (int s = 0; s < inputs; s++) {
            final long desc = descs + (long) s * NativeExpressions.COLUMN_DESC_SIZE;
            final BatchView batch = batches.getQuick(s);
            if (batch != null) {
                batch.getColumn(colIndex).describe(desc, type);
            } else {
                Unsafe.putInt(desc + NativeExpressions.COLUMN_DESC_LAYOUT_OFFSET, ColumnView.LAYOUT_ABSENT);
                Unsafe.putInt(desc + NativeExpressions.COLUMN_DESC_TYPE_OFFSET, type);
                Unsafe.putLong(desc + NativeExpressions.COLUMN_DESC_DATA_OFFSET, 0L);
                Unsafe.putLong(desc + NativeExpressions.COLUMN_DESC_AUX_OFFSET, 0L);
                Unsafe.putLong(desc + NativeExpressions.COLUMN_DESC_INDEX_OFFSET, 0L);
            }
        }
    }

    private void appendColumnStretches(
            int colIndex,
            int type,
            @Nullable SymbolTable symbols,
            @Nullable BufferOwner symbolOwner,
            long stretches,
            long end
    ) {
        final ColumnBuffer buffer = output.getBuffer(colIndex, type);
        int outRow = 0;
        for (long p = stretches; p < end; p += NativeSort.STRETCH_SIZE) {
            final int source = Unsafe.getInt(p + NativeSort.STRETCH_STREAM_OFFSET);
            final int lo = Unsafe.getInt(p + NativeSort.STRETCH_LO_OFFSET);
            final int hi = Unsafe.getInt(p + NativeSort.STRETCH_HI_OFFSET);
            buffer.appendColumnKeepingErrors(batches.getQuick(source).getColumn(colIndex), lo, hi, outRow, false);
            outRow += hi - lo;
        }
        final ColumnView outCol = output.getColumn(colIndex);
        buffer.publish(outCol, symbols != null ? symbols : outCol.getSymbolTable());
        if (symbols != null && outCol.getSymbolTable() == symbols) {
            outCol.setSymbolOwner(symbolOwner);
        }
    }

    @Override
    public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        for (int i = 0, n = sources.size(); i < n; i++) {
            sources.getQuick(i).collectUnbuiltProducedFilters(out);
        }
    }

    @Override
    public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        for (int i = 0, n = sources.size(); i < n; i++) {
            if (sources.getQuick(i).hasUnreadyRuntimeFilter(candidates)) {
                return true;
            }
        }
        return false;
    }

    @Override
    public long preDynamicFilterReportedSize() {
        long size = 0;
        for (int i = 0, n = sources.size(); i < n; i++) {
            size = BatchSource.unionSize(size, sources.getQuick(i).preDynamicFilterReportedSize());
        }
        return size;
    }

    @Override
    public long reportedSize() {
        long size = 0;
        for (int i = 0, n = sources.size(); i < n; i++) {
            size = BatchSource.unionSize(size, sources.getQuick(i).reportedSize());
        }
        return size;
    }

    @Override
    public long rowBound() {
        long bound = 0;
        for (int i = 0, n = sources.size(); i < n; i++) {
            bound = BatchSource.unionSize(bound, sources.getQuick(i).rowBound());
        }
        return bound;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        for (int i = 0, n = sources.size(); i < n; i++) {
            failure = BatchSource.releaseSafely(sources.getQuick(i), failure);
        }
        failure = output.release(failure);
        if (retainedBatches != null) {
            for (int i = 0, n = retainedBatches.size(); i < n; i++) {
                final BatchView copy = retainedBatches.getQuick(i);
                if (copy != null) {
                    failure = copy.release(failure);
                }
            }
        }
        reset();
        demand = enoughRows = Long.MAX_VALUE;
        descriptor.release();
        allocator = 0;
        tracker = null;
        return failure;
    }

    /**
     * Resets per-range merge state between parallel merge morsels while keeping open sources and allocator alive.
     */
    @Nullable Throwable resetForNextRange(@Nullable Throwable failure) {
        reset();
        if (pool != null) {
            failure = output.releasePublished(failure);
            assert retainedBatches != null;
            for (int i = 0, n = retainedBatches.size(); i < n; i++) {
                final BatchView copy = retainedBatches.getQuick(i);
                if (copy != null) {
                    failure = copy.releasePublished(failure);
                }
            }
        }
        return failure;
    }

    private BatchView copyIntoRetained(int source, BatchView batch) {
        assert retainedBatches != null && pool != null;
        BatchView copy = retainedBatches.getQuick(source);
        if (copy == null) {
            copy = new BatchView(output.getColumnCount(), BatchRuntime.BATCH_ROW_COUNT, pool);
            copy.open(tracker);
            retainedBatches.setQuick(source, copy);
        }
        copier.clear(copy);
        copier.append(batch, 0, batch.getRowCount(), copy);
        return copy;
    }

    @Override
    public void stop() {
        for (int i = 0, n = sources.size(); i < n; i++) {
            sources.getQuick(i).stop();
        }
    }

    @Override
    public void setOutputRetained(boolean retained) {
        for (int i = 0, n = sources.size(); i < n; i++) {
            sources.getQuick(i).setOutputRetained(retained);
        }
    }

    /**
     * Gives the merge the timestamps of the source's next batch.
     */
    private void feed(int source, BatchView batch) {
        if (streams == 0) {
            streams = NativeSort.createStreams(allocator, timestampType, sources.size(), !isAscending);
        }
        final long desc = descriptor.get(NativeExpressions.COLUMN_DESC_SIZE, tracker);
        assert batch.deferredProjection == null;
        batch.getColumn(timestampIndex).describe(desc, timestampType);
        final long error = NativeSort.feedStream(streams, source, desc, batch.getRowCount());
        if (error != 0) {
            throw NativeExpressions.cellError(error);
        }
    }

    private void reset() {
        for (int i = 0, n = batches.size(); i < n; i++) {
            batches.setQuick(i, null);
        }
        ended.clear();
        unfed.clear();
        skipLeft = 0;
        if (streams != 0) {
            NativeSort.destroyStreams(streams);
            streams = 0;
        }
    }

    /**
     * Returns the rows of the source's batch from its head row on, which no other source, all ended, interleaves.
     */
    private BatchView rest(int source) {
        final BatchView batch = batches.getQuick(source);
        final int rowLo = rows.getQuick(source);
        batches.setQuick(source, null);
        if (rowLo == 0) {
            return batch;
        }
        slice.slice(batch, rowLo, batch.getRowCount() - rowLo);
        return slice;
    }
}
