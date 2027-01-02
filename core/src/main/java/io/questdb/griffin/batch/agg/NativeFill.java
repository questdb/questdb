/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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
package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeDateLocales;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeFills;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.engine.groupby.SampleByFillGrid;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.expr.NativeExpressionLowering.valueType;

/**
 * The FILL of one execution as the kernel reads it, see {@link NativeFills}: what fills each column, the values of the
 * constants, the batches of data and the grid of the buckets. {@link BatchFill} fills the buckets of a stream, and the
 * drivers of a {@link KeyedFill} those of each key. The buckets are those of {@code grid}, or of {@code sampleByGrid}, that
 * of the SAMPLE BY that states the fill, which the first bucket with data anchors.
 */
final class NativeFill implements QuietCloseable {
    private final int columnCount;
    // by column, null for a column that no constant fills
    private final ObjList<Function> constants;
    // the values of the constants, or null without any
    private final @Nullable BatchView constantValues;
    private final KeptBlock constantsDesc;
    private final GridDescription description;
    private final IntList fills;
    private final @Nullable SampleByFillGrid grid;
    private final ObjList<Function> gridFunctions;
    // how many groups the fill gets, the last ones, for a LIMIT that reads as many of its last rows, or null for all
    private final @Nullable Function groupCount;
    private final RecordMetadata input;
    private final boolean isDataFirst;
    private final boolean isOpenWaiting;
    private final RecordMetadata output;
    private final @Nullable SampleByGrid sampleByGrid;
    private final IntList sources;
    private final ObjList<Function> startedFunctions = new ObjList<>();
    private final @Nullable String unsupportedFunction;
    // the columns, which every execution has
    private long spec;
    private @Nullable MemoryTracker tracker;

    /**
     * Takes the functions of {@code constants} and {@code gridFunctions}, those of the grid, and {@code sampleByGrid}.
     * {@code groupCount}: one of the grid's, the number of the last groups when the fill gets no others, or null.
     * {@code isOpenWaiting}: one of the grid can wait for WAL progress as the fill opens. {@code unsupportedFunction}: the
     * call that a linear fill cannot interpolate, which fails the open, or null.
     */
    NativeFill(RecordMetadata input, RecordMetadata output, IntList fills, IntList sources, ObjList<Function> constants, boolean isDataFirst,
               long stride, char unit, @Nullable SampleByFillGrid grid, ObjList<Function> gridFunctions, @Nullable Function groupCount,
               @Nullable SampleByGrid sampleByGrid, boolean isOpenWaiting, @Nullable String unsupportedFunction,
               @Nullable ExecutionMemory memory) {
        assert (grid == null) != (sampleByGrid == null);
        this.input = input;
        this.output = output;
        this.columnCount = input.getColumnCount();
        this.fills = fills;
        this.sources = sources;
        this.constants = constants;
        this.constantValues = fills.contains(NativeFills.FILL_CONSTANT) ? new BatchView(columnCount, 1) : null;
        this.constantsDesc = new KeptBlock(memory);
        this.isDataFirst = isDataFirst;
        this.grid = grid;
        this.gridFunctions = gridFunctions;
        this.groupCount = groupCount;
        this.sampleByGrid = sampleByGrid;
        this.isOpenWaiting = isOpenWaiting;
        this.unsupportedFunction = unsupportedFunction;
        this.description = new GridDescription(ColumnType.isTimestampNano(output.getColumnType(output.getTimestampIndex())), stride, unit, memory);
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeBestEffort(release(null), sampleByGrid);
        failure = Misc.freeBestEffort(failure, description);
        failure = Misc.freeBestEffort(failure, constantsDesc);
        if (spec != 0) {
            NativeFills.destroySpec(spec);
            spec = 0;
        }
        failure = Misc.freeBestEffort(failure, constantValues);
        failure = Misc.freeObjListBestEffort(failure, constants);
        CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(failure, gridFunctions));
    }

    /**
     * Makes the kernel of a fill with keys, which the caller destroys.
     */
    long createKeyed(long allocator, int driverCount) {
        if (constantValues == null) {
            return NativeFills.create(spec, allocator, 0, 0, driverCount);
        }
        final long columns = describeConstants();
        Throwable failure = null;
        try {
            return NativeFills.create(spec, allocator, columns, columnCount, driverCount);
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            final Throwable releaseFailure = constantValues.release(failure);
            if (failure == null) {
                CairoException.rethrowCleanupFailure(releaseFailure);
            }
        }
    }

    /**
     * Reopens a kept keyed fill kernel for a new execution.
     */
    void reopenKeyed(long fill, int driverCount) {
        if (constantValues == null) {
            NativeFills.reopen(fill, 0, 0, driverCount);
            return;
        }
        final long columns = describeConstants();
        Throwable failure = null;
        try {
            NativeFills.reopen(fill, columns, columnCount, driverCount);
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            final Throwable releaseFailure = constantValues.release(failure);
            if (failure == null) {
                CairoException.rethrowCleanupFailure(releaseFailure);
            }
        }
    }

    boolean hasConstants() {
        return constantValues != null;
    }

    /**
     * Writes the execution's fill constants into a kept stream.
     */
    void setStreamConstants(long stream) {
        if (constantValues == null) {
            return;
        }
        final long columns = describeConstants();
        Throwable failure = null;
        try {
            NativeFills.setStreamConstants(stream, columns, columnCount);
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            final Throwable releaseFailure = constantValues.release(failure);
            if (failure == null) {
                CairoException.rethrowCleanupFailure(releaseFailure);
            }
        }
    }

    /**
     * Describes the grid of the buckets, see {@link GridDescription}, whose first bucket with data the kernel wrote to
     * {@link #getFirstBucketAddress}, unless there is none. The description stays until the execution ends.
     */
    long describeGrid(boolean hasRows) {
        final long firstRow = hasRows ? Unsafe.getLong(description.getFirstAddress()) : Numbers.LONG_NULL;
        if (hasRows && firstRow == Numbers.LONG_NULL) {
            // a filled grid has no place for the rows without a timestamp, which come first
            throw CairoException.nonCritical().put("SAMPLE BY designated timestamp cannot be NULL");
        }
        if (sampleByGrid != null) {
            if (!hasRows) {
                return sampleByGrid.describe(description, Long.MAX_VALUE, Long.MIN_VALUE);
            }
            sampleByGrid.anchor(firstRow);
            return sampleByGrid.describe(description, sampleByGrid.getFirstBucket(), sampleByGrid.getTo());
        }
        grid.resolveBounds();
        long first = hasRows ? grid.firstBucket(firstRow) : grid.firstBucketWithoutRows();
        final long end = grid.getMaxTimestamp();
        final long count = groupCount != null ? groupCount.getLong(null) : 0;
        if (count > 0) {
            first = grid.getLateStart(first, hasRows ? firstRow : end, count);
        }
        return description.describe(grid.getTimezone(), 0, grid.getLocalOrigin(firstRow), first, end);
    }

    int getColumnCount() {
        return columnCount;
    }

    long getFirstBucketAddress() {
        return description.getFirstAddress();
    }

    /**
     * The rows that the fill returns.
     */
    RecordMetadata getMetadata() {
        return output;
    }

    long getSpec() {
        return spec;
    }

    /**
     * Whether gap rows emitted by this fill can synthesize {@link SymbolTable#VALUE_IS_NULL} for {@code columnIndex}.
     */
    boolean isNullSynthesizable(int columnIndex) {
        if (columnIndex < 0 || columnIndex >= fills.size()) {
            return false;
        }
        final int mode = fills.getQuick(columnIndex);
        return mode == NativeFills.FILL_NULL || mode == NativeFills.FILL_PREVIOUS;
    }

    /**
     * Opens the fill for an execution, whose input {@code source} is.
     */
    void open(SymbolTableSource source, SqlExecutionContext executionContext) throws SqlException {
        if (unsupportedFunction != null) {
            throw SqlException.position(0).put("interpolation is not supported for function: ").put(unsupportedFunction);
        }
        for (int i = 0; i < columnCount; i++) {
            if (constants.getQuick(i) != null) {
                Function.initTracked(startedFunctions, constants.getQuick(i), source, executionContext);
            }
        }
        if (grid != null) {
            grid.of(source, executionContext, startedFunctions);
            if (groupCount != null) {
                Function.initTracked(startedFunctions, groupCount, source, executionContext);
            }
        } else {
            sampleByGrid.open(source, executionContext);
        }
        NativeDateLocales.register();
        tracker = executionContext.getMemoryTracker();
        description.open(tracker);
        if (spec == 0) {
            createSpec();
        }
    }

    /**
     * Makes the rows of {@code batch} those that a kernel wrote to {@code outputs}, with the dictionaries of
     * {@code symbols}, by column. The outputs hold the texts and the arrays that the columns point at, or the kernel does.
     */
    void publish(NativeOutputs outputs, BatchView batch, ObjList<SymbolTable> symbols) {
        final long address = outputs.getAddress();
        final int rowCount = NativeRowBatch.rowCount(address);
        batch.setRowCount(rowCount);
        if (rowCount == 0) {
            return;
        }
        for (int i = 0; i < columnCount; i++) {
            final int type = output.getColumnType(i);
            final ColumnView column = batch.getColumn(i);
            column.ofDescriptor(NativeRowBatch.column(address, i), outputs.allocation, outputs.allocation, symbols.getQuick(i));
            if (ColumnView.layoutOf(type, false) != ColumnView.LAYOUT_FIXED) {
                column.markExternalPayload();
            }
            column.setHasRowArrayTypes(ColumnType.isArray(type));
        }
    }

    /**
     * Writes the dictionaries of the rows it returns to {@code symbols}, by column, from {@code source}, its input.
     */
    void readSymbols(SymbolTableSource source, ObjList<SymbolTable> symbols) {
        symbols.setAll(columnCount, null);
        for (int i = 0; i < columnCount; i++) {
            if (ColumnType.isSymbol(output.getColumnType(i))) {
                symbols.setQuick(i, source.getSymbolTable(i));
            }
        }
    }

    /**
     * Ends the execution, once its kernels are destroyed.
     */
    @Nullable Throwable release(@Nullable Throwable failure) {
        description.release();
        constantsDesc.release();
        failure = Function.cursorClosed(failure, startedFunctions);
        startedFunctions.clear();
        tracker = null;
        return sampleByGrid != null ? sampleByGrid.release(failure) : failure;
    }

    /**
     * Whether the open can suspend at the waits of the grid's functions.
     */
    boolean waitsAtOpen() {
        return isOpenWaiting;
    }

    private long describeConstants() {
        assert constantValues != null;
        final long size = (long) columnCount * NativeExpressions.COLUMN_DESC_SIZE;
        final long columns = constantsDesc.get(size, tracker);
        constantValues.open(tracker);
        try {
            for (int i = 0; i < columnCount; i++) {
                final Function constant = constants.getQuick(i);
                if (constant != null) {
                    final int type = input.getColumnType(i);
                    final ColumnBuffer buffer = constantValues.getBuffer(i, type);
                    buffer.clear();
                    buffer.append(constant, null);
                    buffer.publish(constantValues.getColumn(i), null);
                    constantValues.getColumn(i).describe(columns + (long) i * NativeExpressions.COLUMN_DESC_SIZE, valueType(type));
                }
            }
            return columns;
        } catch (Throwable th) {
            CairoException.rethrowCleanupFailure(constantValues.release(th));
            throw th;
        }
    }

    private void createSpec() {
        final long size = (long) columnCount * NativeFills.COLUMN_SIZE;
        final long columns = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
        try {
            for (int i = 0; i < columnCount; i++) {
                final long column = columns + (long) i * NativeFills.COLUMN_SIZE;
                Unsafe.putInt(column + NativeFills.COLUMN_TYPE_OFFSET, valueType(input.getColumnType(i)));
                Unsafe.putInt(column + NativeFills.COLUMN_FILL_OFFSET, fills.getQuick(i));
                Unsafe.putInt(column + NativeFills.COLUMN_SOURCE_OFFSET, sources.getQuick(i));
            }
            spec = NativeFills.createSpec(columns, columnCount, isDataFirst ? 1 : 0, Unsafe.getNativeAllocator(MemoryTag.NATIVE_QUERY_PROGRAM));
        } finally {
            Unsafe.free(columns, size, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /**
     * The batches of data as the kernel reads them, for one thread at a time.
     */
    final class Data implements QuietCloseable {
        private final KeptBlock block;
        private long address;

        Data(@Nullable ExecutionMemory memory) {
            this.block = new KeptBlock(memory);
        }

        @Override
        public void close() {
            address = 0;
            block.close();
        }

        /**
         * Describes the rows of {@code batch}, see {@link NativeFills#INPUT_SIZE}, whose order tokens count up from
         * {@code firstToken}. The description stays until the next one.
         */
        long describe(BatchView batch, long firstToken) {
            assert batch.deferredProjection == null : "a fill reads values that its input computed";
            if (address == 0) {
                address = block.get(size(), tracker);
            }
            final long columns = address + NativeFills.INPUT_SIZE;
            for (int i = 0; i < columnCount; i++) {
                batch.getColumn(i).describe(columns + (long) i * NativeExpressions.COLUMN_DESC_SIZE, valueType(input.getColumnType(i)));
            }
            Unsafe.putLong(address + NativeFills.INPUT_COLUMNS_OFFSET, columns);
            Unsafe.putLong(address + NativeFills.INPUT_COLUMN_COUNT_OFFSET, columnCount);
            Unsafe.putLong(address + NativeFills.INPUT_ROWS_OFFSET, batch.getRowCount());
            Unsafe.putLong(address + NativeFills.INPUT_FIRST_TOKEN_OFFSET, firstToken);
            return address;
        }

        void release() {
            address = 0;
            block.release();
        }

        private long size() {
            return NativeFills.INPUT_SIZE + (long) columnCount * NativeExpressions.COLUMN_DESC_SIZE;
        }
    }
}
