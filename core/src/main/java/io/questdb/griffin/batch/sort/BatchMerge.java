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
import io.questdb.griffin.batch.BufferPool;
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
    // the current batch of each source, null when the source needs its next batch or has ended
    private final ObjList<BatchView> batches = new ObjList<>();
    private final BatchCopier copier;
    private final BitSet ended = new BitSet();
    private final boolean isAscending;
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
    // the description of the timestamps of a batch
    private final KeptBlock descriptor;
    private final @Nullable BufferPool pool;
    // per-source pooled copies used only when publishing unretainable input batches (e.g., decoded Parquet frames)
    private final @Nullable ObjList<BatchView> retainedBatches;
    private long demand = Long.MAX_VALUE;
    private long enoughRows = Long.MAX_VALUE;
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
        int live = 0;
        int last = -1;
        for (int i = 0, n = sources.size(); i < n; i++) {
            if (batches.getQuick(i) == null && !ended.get(i)) {
                final BatchSource source = sources.getQuick(i);
                source.demand(demand, enoughRows);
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
            return rest(last);
        }
        for (int i = 0, n = sources.size(); i < n; i++) {
            if (unfed.get(i)) {
                feed(i, batches.getQuick(i));
                unfed.unset(i);
            }
        }
        // ends at the last row of a source's batch, as its next batch may rank before the rows of the others
        final long step = NativeSort.stepStreams(streams, BatchRuntime.BATCH_ROW_COUNT);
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
        copier.clear(output);
        for (long i = 0; i < n; i++, stretch += NativeSort.STRETCH_SIZE) {
            final int source = Unsafe.getInt(stretch + NativeSort.STRETCH_STREAM_OFFSET);
            final int hi = Unsafe.getInt(stretch + NativeSort.STRETCH_HI_OFFSET);
            final BatchView batch = batches.getQuick(source);
            copier.append(batch, Unsafe.getInt(stretch + NativeSort.STRETCH_LO_OFFSET), hi, output);
            rows.setQuick(source, hi);
            if (hi == batch.getRowCount()) {
                batches.setQuick(source, null);
            }
        }
        return output;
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
