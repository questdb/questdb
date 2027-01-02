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

package io.questdb.griffin.batch;

import io.questdb.griffin.batch.expr.NativeRun;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Column descriptions of one batch plus the buffers it writes. Columns may also point into memory owned by the source
 * the batch was read from, which outlives the batch. A view either owns its buffers, or, built with a pool, publishes:
 * it takes its buffers from the pool, and a batch that keeps the buffers past the call that produced it holds them, so
 * the view writes its next batch into others.
 * <p>
 * Beside its columns a batch carries the row-identity channel: the id its source gave each row, see
 * {@link #getRowId}, which a sort, a Top K, the latest rows of a join, an index fetch, a first or last aggregate and an
 * UPDATE read. The operations that make the rows of a view rows of another pass the channel on with them:
 * {@link #passRows}, {@link #selectRows}, {@link #slice}, {@link #defer} and the copier. A view whose rows are no rows of
 * an input it read, or of an input without ids, has none.
 */
public final class BatchView implements QuietCloseable {
    private final ObjList<ColumnBuffer> buffers = new ObjList<>(0);
    private final int bufferRowCount;
    private final ObjList<ColumnView> columns;
    private final ObjList<BatchMapping> intLists = new ObjList<>(0);
    // the view holds one batch at a time, which its writer sizes to the share of a batch, see ofBatches
    private final boolean isBatchSized;
    // per-driver local buffer cache when publishing, or null
    private final @Nullable BufferPool.LocalCache localCache;
    // the pool of a view that publishes, null for a view that owns its buffers
    private final @Nullable BufferPool pool;
    // the row-identity channel: the id of each row, see #getRowId, while hasRowIds
    private final ColumnView rowIds = new ColumnView();
    // A deferred projection borrows its input until a retained slice takes an owned copy.
    public @Nullable BatchView deferredBase;
    public @Nullable DeferredProjection deferredProjection;
    public int deferredRowLo;
    // pre-encoded protocol block produced on a parallel driver thread, or null when raw columns are used
    private @Nullable EncodedBlock encodedBlock;
    // starting row index within encodedBlock for this view (non-zero when sliced by BatchLimit)
    private int encodedRowOffset;
    // that of the outputs of the first driver, see ExecutionMemory, or null for another view
    private @Nullable ExecutionMemory executionMemory;
    private BatchView ownedDeferredBase;
    private MemoryTracker memoryTracker;
    // the memory of the columns the Rust engine computes
    private @Nullable NativeOutputs nativeOutputs;
    // the most rows a buffer the view takes from its pool first has room for
    private int pooledRowLimit = BatchRuntime.BATCH_ROW_COUNT;
    private int rowCount;
    // the error of the row that the view, which has none, stands for, or null
    private @Nullable AsyncQueryErrorState rowError;
    private boolean hasRowIds;
    // the id of physical row 0 of a channel that reads no values: the ids of its physical rows follow each other
    private long rowIdBase;
    // the table transaction the ids of the rows of an UPDATE are valid in, -1 for any other ids
    private long rowIdTxn;

    public BatchView(int columnCount) {
        this(columnCount, BatchRuntime.BATCH_ROW_COUNT);
    }

    /**
     * {@code bufferRowCount}: the rows the buffers first allocate room for.
     */
    public BatchView(int columnCount, int bufferRowCount) {
        this(columnCount, bufferRowCount, null);
    }

    /**
     * A view that publishes the buffers it takes from {@code pool}, or, without a pool, owns them.
     */
    public BatchView(int columnCount, int bufferRowCount, @Nullable BufferPool pool) {
        this(columnCount, bufferRowCount, pool, null, false);
    }

    public BatchView(int columnCount, int bufferRowCount, @Nullable BufferPool pool, @Nullable BufferPool.LocalCache localCache) {
        this(columnCount, bufferRowCount, pool, localCache, false);
    }

    private BatchView(int columnCount, int bufferRowCount, @Nullable BufferPool pool, @Nullable BufferPool.LocalCache localCache, boolean isBatchSized) {
        this.bufferRowCount = bufferRowCount;
        this.pool = pool;
        this.localCache = localCache;
        this.isBatchSized = isBatchSized;
        columns = new ObjList<>(columnCount);
        for (int i = 0; i < columnCount; i++) {
            columns.add(new ColumnView());
        }
    }

    /**
     * A view that owns its buffers and holds one batch at a time, which the operator that writes it sizes to the share
     * of a batch of the query's memory limit, see {@link QueryBudget#getBatchByteLimit}, directly or as
     * the batches of its input are: under a limit its buffers grow to the bytes of the batch they hold, as pooled
     * buffers do, rather than double by page steps, see {@link ColumnBuffer}. A view that keeps rows past a batch, as
     * a copy of retained rows does, is no view of batches.
     */
    public static BatchView ofBatches(int columnCount) {
        return new BatchView(columnCount, BatchRuntime.BATCH_ROW_COUNT, null, null, true);
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeBestEffort(null, ownedDeferredBase);
        ownedDeferredBase = null;
        failure = Misc.freeBestEffort(releaseBuffers(false, failure), nativeOutputs);
        buffers.clear();
        intLists.clear();
        memoryTracker = null;
        encodedBlock = null;
        encodedRowOffset = 0;
        rowCount = 0;
        CairoException.rethrowCleanupFailure(failure);
    }

    public ColumnBuffer getBuffer(int index, int type) {
        return getBuffer(index, type, bufferRowCount);
    }

    public ColumnBuffer getBuffer(int index, int type, int initialRows) {
        ColumnBuffer buffer = buffers.getQuiet(index);
        if (pool == null) {
            if (buffer == null) {
                buffer = new ColumnBuffer(type, memoryTracker, initialRows, isBatchSized);
                buffers.extendAndSet(index, buffer);
            }
        } else if (buffer == null || buffer.allocation.isShared()) {
            // a batch that still reads the buffer keeps it, and the view writes another
            if (buffer != null) {
                buffers.setQuick(index, null);
                CairoException.rethrowCleanupFailure(buffer.allocation.release(null));
            }
            buffer = localCache != null ? localCache.takeColumn(type) : null;
            if (buffer == null) {
                buffer = pool.takeColumn(type, Math.min(initialRows, pooledRowLimit));
            }
            buffers.extendAndSet(index, buffer);
        }
        assert buffer.getType() == type;
        return buffer;
    }

    public ColumnView getColumn(int index) {
        return columns.getQuick(index);
    }

    public int getColumnCount() {
        return columns.size();
    }

    /**
     * Whether a column holds the error of a cell, which a read of the cell's value raises.
     */
    boolean hasRowErrors() {
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (columns.getQuick(i).hasRowErrors()) {
                return true;
            }
        }
        return false;
    }

    public BatchMapping getIntList(int index) {
        return getIntList(index, BatchRuntime.BATCH_ROW_COUNT);
    }

    public BatchMapping getIntList(int index, int expectedRows) {
        final int initialRows = Math.min(Math.max(expectedRows, 1), BatchRuntime.BATCH_ROW_COUNT);
        BatchMapping list = intLists.getQuiet(index);
        if (pool == null) {
            if (list == null) {
                list = new BatchMapping(initialRows, null);
                list.setMemoryTracker(memoryTracker);
                intLists.extendAndSet(index, list);
            }
            if (list.getAddress() == 0 && memoryTracker != null && memoryTracker.hasLimit() && expectedRows < BatchRuntime.BATCH_ROW_COUNT) {
                list.setCapacity(initialRows);
                return list;
            }
        } else if (list == null || list.allocation.isShared()) {
            if (list != null) {
                intLists.setQuick(index, null);
                CairoException.rethrowCleanupFailure(list.allocation.release(null));
            }
            list = localCache != null ? localCache.takeMapping() : null;
            if (list == null) {
                list = pool.takeMapping(Math.min(Math.min(bufferRowCount, pooledRowLimit), initialRows));
            }
            intLists.extendAndSet(index, list);
        }
        list.reopen();
        return list;
    }

    /**
     * The memory for the columns of the view that the Rust engine computes, which one call writes together. As a
     * {@link #getBuffer buffer} of a view that publishes, it is other memory while a batch still reads the last. The
     * writer of the view has it write one kind, but for the last stage of a {@link NativeRun}, which also writes the rows
     * that enter the chain behind the first one.
     */
    public NativeOutputs getNativeOutputs(NativeOutputs.Kind kind) {
        final NativeOutputs outputs = nativeOutputs;
        if (outputs != null && outputs.getKind() == kind && (pool == null || !outputs.allocation.isShared())) {
            return outputs;
        }
        if (outputs != null) {
            nativeOutputs = null;
            if (pool != null) {
                CairoException.rethrowCleanupFailure(outputs.allocation.release(null));
            } else {
                outputs.close();
            }
        }
        if (pool != null) {
            nativeOutputs = localCache != null ? localCache.takeOutputs(kind) : null;
            if (nativeOutputs == null) {
                nativeOutputs = pool.takeOutputs(kind);
            }
        } else {
            nativeOutputs = new NativeOutputs(kind, null);
            nativeOutputs.open(executionMemory, memoryTracker);
        }
        return nativeOutputs;
    }

    public @Nullable NativeOutputs getNativeOutputsIfPresent() {
        return nativeOutputs;
    }

    public long getOwnedSize() {
        long size = ownedDeferredBase == null ? 0 : ownedDeferredBase.getOwnedSize();
        if (nativeOutputs != null) {
            size += nativeOutputs.getCapacity();
        }
        for (int i = 0, n = buffers.size(); i < n; i++) {
            final ColumnBuffer buffer = buffers.getQuick(i);
            if (buffer != null) {
                size += buffer.getOwnedCapacity();
            }
        }
        for (int i = 0, n = intLists.size(); i < n; i++) {
            final BatchMapping list = intLists.getQuick(i);
            if (list != null) {
                size += list.getCapacity() * Integer.BYTES;
            }
        }
        return size;
    }

    Record deferredRecordAt(int row) {
        return deferredProjection.recordAt(deferredBase, deferredRowLo + row);
    }

    public void appendDeferred(BatchView source, int lo, int hi) {
        assert source.deferredProjection != null;
        if (deferredProjection != source.deferredProjection || ownedDeferredBase == null) {
            assert rowCount == 0;
            Misc.free(ownedDeferredBase);
            ownedDeferredBase = new BatchView(source.deferredBase.getColumnCount(), bufferRowCount);
            ownedDeferredBase.open(memoryTracker);
        }
        deferredProjection = source.deferredProjection;
        deferredBase = ownedDeferredBase;
        deferredRowLo = 0;
        final BatchView sourceBase = source.deferredBase;
        final int offset = source.deferredRowLo;
        if (sourceBase.deferredProjection != null) {
            if (rowCount == 0) {
                deferredBase.setRowCount(0);
            }
            deferredBase.appendDeferred(sourceBase, offset + lo, offset + hi);
        } else {
            final BatchCopier copier = deferredProjection.getInputCopier();
            if (rowCount == 0) {
                copier.clear(deferredBase);
                deferredBase.deferredProjection = null;
            }
            copier.append(sourceBase, offset + lo, offset + hi, deferredBase);
        }
        appendRowIds(source, lo, hi);
        rowCount += hi - lo;
    }

    public boolean canRetainDeferred() {
        for (BatchView view = this; view.deferredProjection != null; view = view.deferredBase) {
            if (view.deferredProjection.hasFilters()) {
                return false;
            }
        }
        return deferredProjection != null;
    }

    public boolean hasSameProjection(BatchView other) {
        return deferredProjection == other.deferredProjection && (deferredProjection == null || deferredBase.hasSameProjection(other.deferredBase));
    }

    /**
     * Appends the row ids of rows {@code [lo, hi)} of {@code source} to the copies of its rows the view holds, before
     * the copies count: the copier's part of the channel. The view has ids while every source it copies has.
     */
    public void appendRowIds(BatchView source, int lo, int hi) {
        if (!source.hasRowIds || rowCount > 0 && !hasRowIds) {
            hasRowIds = false;
            return;
        }
        final ColumnBuffer ids = getBuffer(columns.size(), ColumnType.LONG);
        if (rowCount == 0) {
            ids.clear();
        }
        final ColumnView sourceIds = source.rowIds;
        if (sourceIds.getDataAddress() == 0) {
            final long dst = ids.appendFixedRows(hi - lo);
            for (int row = lo; row < hi; row++) {
                Unsafe.putLong(dst + (long) (row - lo) * Long.BYTES, source.rowIdBase + sourceIds.physicalRow(row));
            }
        } else {
            ids.appendColumn(sourceIds, lo, hi);
        }
        ids.publish(setRowIds(0, source.rowIdTxn), null);
    }

    /**
     * Leaves the rows of the view without ids: rows of no input, such as the build rows a join emits unmatched.
     */
    public void clearRowIds() {
        hasRowIds = false;
    }

    public void clearViews() {
        for (int i = 0, n = columns.size(); i < n; i++) {
            columns.getQuick(i).ofAbsent();
        }
        rowIds.ofAbsent();
        deferredBase = null;
        deferredProjection = null;
        deferredRowLo = 0;
        rowError = null;
        encodedBlock = null;
        encodedRowOffset = 0;
        hasRowIds = false;
        rowCount = 0;
    }

    void clearEncodedBlock() {
        encodedBlock = null;
        encodedRowOffset = 0;
    }

    @Nullable EncodedBlock getEncodedBlock() {
        return encodedBlock;
    }

    int getEncodedRowOffset() {
        return encodedRowOffset;
    }

    void setEncodedBlock(EncodedBlock block, int rowCount) {
        this.encodedBlock = block;
        this.encodedRowOffset = 0;
        this.rowCount = rowCount;
    }

    /**
     * Makes the rows of the view {@code rowCount} rows of {@code input} from its row {@code rowLo} on, whose values
     * {@code projection} computes from {@code input} as a reader reads them: the deferral of a lazy projection.
     */
    public void defer(DeferredProjection projection, BatchView input, int rowLo, int rowCount) {
        deferredProjection = projection;
        deferredBase = input;
        deferredRowLo = rowLo;
        passRowIds(input, rowLo);
        this.rowCount = rowCount;
    }

    /**
     * The error of the row for which the source of the batch delivers it without rows, in the place of the row, or null for
     * a batch of rows, see {@link BatchSource#resumeAfterErrors()}.
     */
    public @Nullable AsyncQueryErrorState getRowError() {
        return rowError;
    }

    /**
     * The id the source of the row gave it: its frame row id, scan ordinal or table row id, see
     * {@link TableScan#rowIds()}. Only rows of a plan that gives its rows ids have one.
     */
    public long getRowId(int row) {
        if (!hasRowIds) {
            throw new IllegalStateException("rows without ids");
        }
        final long physicalRow = rowIds.physicalRow(row);
        final long address = rowIds.getDataAddress();
        return address == 0 ? rowIdBase + physicalRow : Unsafe.getLong(address + physicalRow * Long.BYTES);
    }

    /**
     * The table transaction the row ids of an UPDATE's rows are valid in.
     */
    long getRowIdTxn() {
        assert hasRowIds && rowIdTxn >= 0;
        return rowIdTxn;
    }

    /**
     * The id of physical row 0 of {@link #getRowIds} when that has no values: the ids of its physical rows follow each
     * other then.
     */
    public long getRowIdBase() {
        return rowIdBase;
    }

    /**
     * The column of the ids of the rows, for a Rust operator to read or to pick from, see {@link #getRowIdBase} and
     * {@link #pickRowIds}.
     */
    public ColumnView getRowIds() {
        assert hasRowIds;
        return rowIds;
    }

    /**
     * Whether the rows of the view carry the ids their source gave them, see {@link #getRowId}.
     */
    public boolean hasRowIds() {
        return hasRowIds;
    }

    /**
     * Makes the rows of the view the rows of {@code input}, in their order: the view takes their count and their ids,
     * and the caller sets the columns.
     */
    public void passRows(BatchView input) {
        passRows(input, input.rowCount);
    }

    /**
     * Makes the rows of the view the first {@code rowCount} rows of {@code input}, as {@link #passRows(BatchView)} does.
     */
    public void passRows(BatchView input, int rowCount) {
        assert rowCount <= input.rowCount;
        passRowIds(input, 0);
        this.rowCount = rowCount;
    }

    /**
     * Gives the rows that a Rust operator picked from {@code input} the ids they have there. The operator describes the
     * column of the ids at {@code address}, see {@link ColumnView#ofPicked}.
     */
    public void pickRowIds(BatchView input, long address, @Nullable BufferOwner owner) {
        assert input.hasRowIds;
        hasRowIds = true;
        rowIdBase = input.rowIdBase;
        rowIdTxn = input.rowIdTxn;
        rowIds.ofPicked(input.rowIds, input.rowCount, address, owner);
    }

    /**
     * Makes the rows of the view the rows of {@code input} that {@code selection} names, in its order: the view takes
     * their count and their ids, which map their rows through the view's index lists from {@code firstSlot} on, see
     * {@link ColumnView#selectMapping}; the caller selects the columns with the same {@code mappingKeys}.
     */
    public void selectRows(BatchView input, BatchMapping selection, LongList mappingKeys, int firstSlot) {
        rowCount = (int) selection.size();
        if (passRowIds(input, 0) && rowCount > 0) {
            rowIds.selectMapping(selection, this, mappingKeys, firstSlot);
        }
    }

    /**
     * Gives the rows of the view ids from their source, which the returned column, mapped by the caller, reads:
     * {@code base} is the id of its physical row 0 while it reads no values, {@code txn} the transaction of the ids of an
     * UPDATE's rows, -1 for any other ids.
     */
    public ColumnView setRowIds(long base, long txn) {
        hasRowIds = true;
        rowIdBase = base;
        rowIdTxn = txn;
        rowIds.ofAbsent();
        return rowIds;
    }

    /**
     * Makes the rows of the view rows {@code [rowLo, rowLo + rowCount)} of {@code input}: the view takes their columns,
     * the deferred projection that computes them, and their ids.
     */
    public void slice(BatchView input, int rowLo, int rowCount) {
        if (input.encodedBlock != null) {
            clearViews();
            encodedBlock = input.encodedBlock;
            encodedRowOffset = input.encodedRowOffset + rowLo;
            this.rowCount = rowCount;
            return;
        }
        encodedBlock = null;
        encodedRowOffset = 0;
        passRowIds(input, rowLo);
        deferredProjection = input.deferredProjection;
        if (input.deferredProjection != null) {
            deferredBase = input.deferredBase;
            deferredRowLo = input.deferredRowLo + rowLo;
        } else {
            for (int i = 0, n = columns.size(); i < n; i++) {
                columns.getQuick(i).copyFrom(input.getColumn(i), rowLo);
            }
        }
        this.rowCount = rowCount;
    }

    /**
     * Gives the view the ids of the rows of {@code input} from its row {@code rowLo} on, or none where the input has
     * none, and returns whether it has them.
     */
    private boolean passRowIds(BatchView input, int rowLo) {
        hasRowIds = input.hasRowIds;
        if (hasRowIds) {
            rowIdBase = input.rowIdBase;
            rowIdTxn = input.rowIdTxn;
            rowIds.copyFrom(input.rowIds, rowLo);
        }
        return hasRowIds;
    }

    public int getRowCount() {
        return rowCount;
    }

    public void open(@Nullable MemoryTracker memoryTracker) {
        open(memoryTracker, null);
    }

    /**
     * As {@link #open(MemoryTracker)}. {@code executionMemory}: the memory of the columns that the Rust engine computes, which
     * the next execution of the view goes on with, or null.
     */
    public void open(@Nullable MemoryTracker memoryTracker, @Nullable ExecutionMemory executionMemory) {
        this.memoryTracker = memoryTracker;
        this.executionMemory = executionMemory;
        pooledRowLimit = BatchRuntime.BATCH_ROW_COUNT;
        if (ownedDeferredBase != null) {
            ownedDeferredBase.open(memoryTracker);
        }
        for (int i = 0, n = buffers.size(); i < n; i++) {
            final ColumnBuffer buffer = buffers.getQuick(i);
            if (buffer != null) {
                buffer.setMemoryTracker(memoryTracker);
            }
        }
        for (int i = 0, n = intLists.size(); i < n; i++) {
            final BatchMapping list = intLists.getQuick(i);
            if (list != null) {
                list.setMemoryTracker(memoryTracker);
            }
        }
        if (nativeOutputs != null) {
            nativeOutputs.open(executionMemory, memoryTracker);
        }
    }

    public void release() {
        release(false);
    }

    public void release(boolean keepFixedColumns) {
        CairoException.rethrowCleanupFailure(release(keepFixedColumns, null));
    }

    /**
     * Releases the execution storage and folds any owner failures into the primary failure.
     */
    public @Nullable Throwable release(@Nullable Throwable failure) {
        return release(false, failure);
    }

    public @Nullable Throwable release(boolean keepFixedColumns, @Nullable Throwable failure) {
        if (ownedDeferredBase != null) {
            failure = ownedDeferredBase.release(failure);
        }
        failure = releaseBuffers(keepFixedColumns, failure);
        memoryTracker = null;
        encodedBlock = null;
        encodedRowOffset = 0;
        rowCount = 0;
        hasRowIds = false;
        return failure;
    }

    /**
     * Gives up the view's references to the buffers it wrote once its batch is published: a buffer the batch reads
     * returns to the pool when the batch is released, any other at once, so the view holds no memory between batches.
     */
    public @Nullable Throwable releasePublished(@Nullable Throwable failure) {
        assert pool != null;
        return releaseBuffers(false, true, failure);
    }

    private @Nullable Throwable releaseBuffers(boolean keepFixedColumns, @Nullable Throwable failure) {
        return releaseBuffers(keepFixedColumns, false, failure);
    }

    /**
     * Frees the buffers of the view, or of a view that publishes, returns them to its pool (or per-driver local cache)
     * or leaves them to the batches that still read them.
     */
    private @Nullable Throwable releaseBuffers(boolean keepFixedColumns, boolean allowLocalCache, @Nullable Throwable failure) {
        for (int i = 0, n = buffers.size(); i < n; i++) {
            final ColumnBuffer buffer = buffers.getQuick(i);
            if (buffer == null) {
                continue;
            }
            try {
                if (pool != null) {
                    buffers.setQuick(i, null);
                    failure = allowLocalCache && localCache != null
                            ? localCache.releaseColumn(buffer.allocation, failure)
                            : buffer.allocation.release(failure);
                } else if (keepFixedColumns && (ColumnType.isFixedSize(buffer.getType())
                        || ColumnType.isSymbol(buffer.getType()) || ColumnType.isGeoHash(buffer.getType()))) {
                    buffer.clear();
                } else {
                    buffer.close();
                }
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        for (int i = 0, n = intLists.size(); i < n; i++) {
            final BatchMapping list = intLists.getQuick(i);
            if (list == null) {
                continue;
            }
            try {
                if (pool != null) {
                    intLists.setQuick(i, null);
                    failure = allowLocalCache && localCache != null
                            ? localCache.releaseMapping(list.allocation, failure)
                            : list.allocation.release(failure);
                } else if (keepFixedColumns) {
                    list.clear();
                } else {
                    list.close();
                }
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        final NativeOutputs outputs = nativeOutputs;
        if (outputs != null) {
            try {
                if (pool != null) {
                    nativeOutputs = null;
                    failure = allowLocalCache && localCache != null
                            ? localCache.releaseOutputs(outputs.allocation, failure)
                            : outputs.allocation.release(failure);
                } else if (!keepFixedColumns || !outputs.isFixedSize()) {
                    outputs.release();
                }
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        return failure;
    }

    public boolean canRetainColumns() {
        if (deferredProjection != null || hasRowIds && !rowIds.canRetain()) {
            return false;
        }
        for (int i = 0; i < columns.size(); i++) {
            if (!columns.getQuick(i).canRetain()) {
                return false;
            }
        }
        return true;
    }

    void retainColumns(BatchLease lease) {
        for (int i = 0, n = columns.size(); i < n; i++) {
            columns.getQuick(i).retain(lease);
        }
        if (hasRowIds) {
            rowIds.retain(lease);
        }
    }

    boolean isPooled() {
        return pool != null;
    }

    /**
     * The bytes of the values, offsets and row selections that the writer of the view put into its buffers for the batch
     * it holds.
     */
    public long getWrittenBytes() {
        long bytes = nativeOutputs != null ? nativeOutputs.getWrittenBytes() : 0;
        for (int i = 0, n = buffers.size(); i < n; i++) {
            final ColumnBuffer buffer = buffers.getQuick(i);
            bytes += buffer != null ? buffer.getAppendedBytes() : 0;
        }
        for (int i = 0, n = intLists.size(); i < n; i++) {
            final BatchMapping list = intLists.getQuick(i);
            bytes += list != null ? (long) list.size() * Integer.BYTES : 0;
        }
        return bytes;
    }

    /**
     * Limits the rows that a buffer the view takes from its pool first has room for: the rows that its writer writes at
     * once under a memory limit.
     */
    void limitPooledRows(int rows) {
        assert pool != null;
        pooledRowLimit = Math.max(1, rows);
    }

    @TestOnly
    public int getPooledRowLimitForTesting() {
        return pooledRowLimit;
    }

    @TestOnly
    public void limitPooledRowsForTesting(int rows) {
        limitPooledRows(rows);
    }

    public void setRowCount(int rowCount) {
        this.rowCount = rowCount;
    }

    /**
     * Makes the view, without rows, stand for a row that failed with {@code error}, or, with null, for the rows it has.
     */
    public void setRowError(@Nullable AsyncQueryErrorState error) {
        assert error == null || rowCount == 0;
        rowError = error;
    }

    void truncateOwnedRows(int count) {
        for (int i = 0, n = columns.size(); i < n; i++) {
            final ColumnBuffer buffer = buffers.getQuiet(i);
            if (buffer != null) {
                final ColumnView column = columns.getQuick(i);
                final SymbolTable symbols = column.getSymbolTable();
                final BufferOwner symbolOwner = column.getSymbolOwner();
                buffer.truncate(count);
                buffer.publish(column, symbols);
                if (symbols != null && column.getSymbolTable() == symbols) {
                    column.setSymbolOwner(symbolOwner);
                }
            }
        }
        final ColumnBuffer ids = buffers.getQuiet(columns.size());
        if (ids != null && hasRowIds) {
            ids.truncate(count);
            ids.publish(rowIds, null);
        }
        rowCount = count;
    }

    /**
     * Maps the columns of {@code output} to the rows of {@code input} that {@code selection}, the output's int list 0,
     * names; {@code mappingKeys} is scratch space.
     */
    public static void select(BatchView input, BatchMapping selection, BatchView output, LongList mappingKeys) {
        select(input, selection, output, mappingKeys, output.getColumnCount());
    }

    /**
     * Selects the input columns before any values the operator appends to the output.
     */
    public static void select(BatchView input, BatchMapping selection, BatchView output, LongList mappingKeys, int columns) {
        selectRowsFrom(input, selection, output, mappingKeys);
        if (selection.size() > 0) {
            for (int i = 0; i < columns; i++) {
                selectColumn(input.getColumn(i), selection, output, i, mappingKeys);
            }
        }
    }

    /**
     * Selects the input columns {@code columns}, in their order.
     */
    public static void select(BatchView input, BatchMapping selection, BatchView output, LongList mappingKeys, IntList columns) {
        selectRowsFrom(input, selection, output, mappingKeys);
        if (selection.size() > 0) {
            for (int i = 0, n = columns.size(); i < n; i++) {
                selectColumn(input.getColumn(columns.getQuick(i)), selection, output, i, mappingKeys);
            }
        }
    }

    private static void selectColumn(ColumnView source, BatchMapping selection, BatchView output, int column, LongList mappingKeys) {
        final ColumnView target = output.getColumn(column);
        target.copyFrom(source);
        final int layout = source.getLayout();
        if (layout == ColumnView.LAYOUT_UNREAD) {
            target.mapConstant();
        } else if (layout == ColumnView.LAYOUT_ABSENT) {
            target.mapIdentity(0);
        } else {
            target.selectMapping(selection, output, mappingKeys, 1);
        }
    }

    private static void selectRowsFrom(BatchView input, BatchMapping selection, BatchView output, LongList mappingKeys) {
        // Bound the logical positions once before composing any column's physical index vector.
        ColumnView.checkIndexes(selection, (int) selection.size(), input.getRowCount());
        mappingKeys.clear();
        output.selectRows(input, selection, mappingKeys, 1);
    }

    public interface DeferredProjection extends BatchOperator {
        BatchCopier getInputCopier();

        boolean hasFilters();

        void materialize(BatchView source, int rowLo, int rowHi, BatchView target, BatchCopier copier, boolean ownSymbols);

        Record recordAt(BatchView base, int row);
    }
}
