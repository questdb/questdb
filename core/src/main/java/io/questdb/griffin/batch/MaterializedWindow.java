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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Window functions that read rows their input delivers after the current one, or rows in an order of their own, over
 * input whose rows keep their order. The window retains its input, then its {@link WindowEvaluator} runs each function
 * over the rows in the order of its window, the input ordinal breaking ties, and the rows leave in input order once
 * every function ran. A window whose rows share among the drivers evaluates partitions of them in parallel, see
 * {@link WindowPartitions}. The retained rows keep a copy of the columns the windows read, and a locator for the
 * columns they pass on, see {@link Payload}.
 */
final class MaterializedWindow implements BatchOperator {
    private final BatchCopier copier;
    private final WindowEvaluator evaluator;
    // the calls of the evaluator, which owns them
    private final WindowCalls functions;
    // evaluates partitions of the rows in parallel, or null
    private final @Nullable WindowPartitions partitions;
    // The other input fields whose errors are retained for the window callbacks.
    private final @Nullable IntList copiedErrorColumns;
    // the errors of those fields, by their place among them
    private final ObjList<CellErrors> copiedErrors = new ObjList<>();
    // A cached comparator group copies each input record before any sorted callback.
    private final @Nullable IntList sortedInputCopy;
    // the input columns the window passes on without reading them, null when it keeps every column in the copy
    private final @Nullable Payload payload;
    // the copy of the input columns the windows read
    private final BatchView rows;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private int emitPosition;
    private boolean isComputed;
    private boolean isOpen;
    // the rows of the input as it reports them, which its first batch makes room for; 0 once it did, or when the input
    // cannot tell them
    private int unreservedRows;

    /**
     * Evaluates {@code functions}, the window's kernels or legacy's functions, over input rows of {@code metadata}. {@code readColumns}: the input columns the
     * windows read, which the copy keeps, a locator passing the others on, or null to copy every column. Over the scan
     * of {@code scanSegment}, when not null and the scan retains its rows, see {@link DriverSegment#retainScanRows},
     * the scan decodes the read columns first and keeps its rows, and the window publishes the other columns of the
     * rows of decoded frames, or of every row a scan read explicitly, as it emits them. {@code partitionColumn}: the
     * input column whose values partition the rows among the evaluators of {@code copies}, functions built as the
     * window's are, or -1 where {@code copies} is null and the window's own evaluator runs alone. {@code workers}: the
     * drivers of the execution, which sort the rows of a large window in parallel. Owns {@code functions} and
     * {@code copies} once constructed.
     */
    MaterializedWindow(CairoConfiguration configuration, RecordMetadata metadata, WindowCalls functions, @Nullable IntHashSet readColumns,
                       @Nullable DriverSegment scanSegment, int partitionColumn, @Nullable ObjList<WindowCalls> copies, int workers)
            throws SqlException {
        assert (partitionColumn >= 0) == (copies != null) && (readColumns != null || scanSegment == null);
        this.functions = functions;
        rows = new BatchView(metadata.getColumnCount());
        evaluator = new WindowEvaluator(configuration, metadata, functions, rows, workers);
        // no reader of the window's rows reads a row id: the window emits rows without them
        sortedInputCopy = functions instanceof WindowKernels kernels && kernels.getOrderKeys().size() > 0 ? kernels.copiedInputColumns : null;
        if (readColumns == null) {
            copiedErrorColumns = null;
            copier = BatchCopier.forValues(metadata);
            partitions = copies != null ? new WindowPartitions(configuration, partitionColumn, metadata, copier, rows, evaluator, copies) : null;
            payload = null;
            return;
        }
        final int columnCount = metadata.getColumnCount();
        final int[] retained = new int[readColumns.size()];
        final int[] slots = new int[columnCount];
        final IntList passed = new IntList();
        final boolean observesCopiedErrors = sortedInputCopy == null && scanSegment == null && functions instanceof WindowKernels kernels && kernels.copiedInputColumns != null;
        IntList errorColumns = null;
        final IntHashSet projected = new IntHashSet();
        for (int i = 0, n = functions.getColumnCount(); i < n; i++) {
            if (functions.getSource(i) >= 0) {
                projected.add(functions.getSource(i));
            }
        }
        int count = 0;
        for (int i = 0; i < columnCount; i++) {
            slots[i] = -1;
            if (readColumns.contains(i)) {
                retained[count++] = i;
            } else {
                if (projected.contains(i)) {
                    slots[i] = passed.size();
                    passed.add(i);
                }
                // The cached record also includes remaining input columns absent from the window's projection.
                if (observesCopiedErrors) {
                    if (errorColumns == null) {
                        errorColumns = new IntList();
                    }
                    errorColumns.add(i);
                }
            }
        }
        copiedErrorColumns = errorColumns;
        for (int i = 0, n = errorColumns != null ? errorColumns.size() : 0; i < n; i++) {
            copiedErrors.add(new CellErrors(null));
        }
        copier = BatchCopier.forValues(metadata, retained);
        partitions = copies != null ? new WindowPartitions(configuration, partitionColumn, metadata, copier, rows, evaluator, copies) : null;
        // last, as the scan owns the rows it keeps for the payload
        payload = passed.size() > 0 ? new Payload(metadata, passed, slots, scanSegment, readColumns) : null;
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, partitions);
        failure = Misc.freeBestEffort(failure, evaluator);
        failure = Misc.freeBestEffort(failure, payload);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, rows));
    }

    @Override
    public long demand(long outputRows) {
        // the window reads its whole input before its first row
        return Long.MAX_VALUE;
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (unreservedRows > 0) {
            reserveRows();
        }
        if (sortedInputCopy != null && input.hasRowErrors()) {
            // A later source batch can fail before the sort starts. Observe these rows when the window receives them.
            for (int row = 0, n = input.getRowCount(); row < n; row++) {
                WindowEvaluator.checkCopiedInputErrors(input, sortedInputCopy, row);
            }
        }
        // ordinals are int32 row indexes of the copy
        if (input.getRowCount() > Integer.MAX_VALUE - rows.getRowCount()) {
            throw CairoException.nonCritical().put("window input exceeds maximum of ").put(Integer.MAX_VALUE).put(" rows");
        }
        if (payload == null) {
            copier.append(input, 0, input.getRowCount(), rows);
        } else {
            payload.append(input, copier, rows);
        }
        if (copiedErrorColumns != null) {
            final int count = input.getRowCount();
            final int first = rows.getRowCount() - count;
            for (int i = 0, n = copiedErrorColumns.size(); i < n; i++) {
                final int column = copiedErrorColumns.getQuick(i);
                final CellErrors errors = copiedErrors.getQuick(i);
                errors.copyRows(first, input.getColumn(column), count);
                rows.getColumn(column).setErrors(errors);
            }
        }
        output.setRowCount(0);
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        if (!isComputed) {
            compute();
            isComputed = true;
        }
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        int rowCount = Math.min(BatchRuntime.BATCH_ROW_COUNT, rows.getRowCount() - emitPosition);
        if (payload != null && rowCount > 0) {
            rowCount = payload.publish(emitPosition, rowCount);
        }
        for (int i = 0, n = functions.getColumnCount(); i < n; i++) {
            final int source = functions.getSource(i);
            final ColumnView column = output.getColumn(i);
            if (source >= 0 && payload != null && payload.slots[source] >= 0) {
                column.copyFrom(payload.output.getColumn(payload.slots[source]));
            } else {
                column.copyFrom(source >= 0 ? rows.getColumn(source) : evaluator.getResult(-source - 1));
                column.mapIdentity(emitPosition);
            }
        }
        output.setRowCount(rowCount);
        emitPosition += rowCount;
        return emitPosition < rows.getRowCount() ? Progress.HAVE_MORE_OUTPUT : Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return functions.getColumnCount();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return functions.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return functions.newSymbolTable(columnIndex);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen batchOpen) throws SqlException {
        final SqlExecutionContext executionContext = batchOpen.getExecutionContext();
        isOpen = true;
        circuitBreaker = executionContext.getCircuitBreaker();
        evaluator.open(input, executionContext, circuitBreaker);
        rows.open(executionContext.getMemoryTracker());
        for (int i = 0, n = copiedErrors.size(); i < n; i++) {
            copiedErrors.getQuick(i).setMemoryTracker(executionContext.getMemoryTracker());
        }
        if (payload != null) {
            payload.open(executionContext);
        }
        copier.clear(rows);
        // the window fails past the rows an ordinal can number
        unreservedRows = inputSize > 0 ? (int) Math.min(inputSize, Integer.MAX_VALUE) : 0;
        emitPosition = 0;
        isComputed = false;
        if (partitions != null) {
            partitions.open(input, inputSize, executionContext);
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (!isOpen) {
            return failure;
        }
        isOpen = false;
        failure = partitions != null ? partitions.release(failure) : failure;
        failure = evaluator.release(failure);
        if (copiedErrorColumns != null) {
            for (int i = 0, n = copiedErrorColumns.size(); i < n; i++) {
                rows.getColumn(copiedErrorColumns.getQuick(i)).ofAbsent();
                failure = Misc.freeBestEffort(failure, copiedErrors.getQuick(i));
            }
        }
        failure = rows.release(failure);
        if (payload != null) {
            failure = payload.release(failure);
        }
        return failure;
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        long rowStoreBytes = rows.getOwnedSize();
        if (payload != null) {
            if (payload.scanRows != null) {
                payload.scanRows.readEvidence(sink);
            }
            sink.addRowStorePins(payload.rows.getPeakOwnerCapacity(), payload.rows.getOwnerCompactions());
            sink.addEmittedBatch(payload.emission.getPeakBytes());
            rowStoreBytes += payload.copy.getOwnedSize() + payload.rows.getLocatorBytes();
        }
        sink.addRowStore(rowStoreBytes);
    }

    @Override
    public long reportedSize(long inputSize) {
        return inputSize;
    }

    @Override
    public boolean retainsInput() {
        return true;
    }

    private void compute() {
        final int rowCount = rows.getRowCount();
        evaluator.allocateResults(rowCount);
        if (partitions == null || !partitions.evaluate(rowCount)) {
            evaluator.evaluate(null, rowCount, false);
        }
        evaluator.publishResults(rowCount);
    }

    /**
     * Makes room for the rows of the input at once, where lists that double as they grow could take twice what the rows
     * take: the window copies its read columns of every row, and keeps a locator of each. An execution whose input the
     * window never reads, under a LIMIT that keeps no row, takes none.
     */
    private void reserveRows() {
        if (copier.isFixedSize()) {
            copier.reserve(rows, unreservedRows);
        }
        if (payload != null) {
            payload.reserve(unreservedRows);
        }
        unreservedRows = 0;
    }

    /**
     * The input columns a materialized window passes on without reading them. Each input row keeps a locator in
     * {@link BatchPageRows}: the storage of its batch where the batch's owners let the rows hold it, a copy otherwise,
     * or, over a scan that keeps its rows, its scan row id when its frame is decoded or the scan read it explicitly,
     * into storage it reuses. The rows leave in input order, a run of rows of one page as a batch of its own, so a
     * page's columns map onto the output without a copy. The rows of a run of scan row ids leave in the order of the
     * scan, which reads their columns back in the order of its files, see {@link IoRetainedRows}, into the output, in
     * batches that take their share of the query's memory limit at most, see {@link EmittedBatches}.
     */
    private static final class Payload implements QuietCloseable {
        private final boolean canReferenceNativePages;
        private final IntList columns;
        private final BatchView copy;
        private final BatchCopier copier;
        // the rows of the batches the payload publishes by locator
        private final EmittedBatches emission = new EmittedBatches();
        // publishes the columns of the rows the payload keeps by locator, or null
        private final @Nullable RowFetch fetch;
        private final BatchView input;
        // a row keeps every payload column in the copy: columns of fixed-size values, which reference no storage, of
        // rows that no scan keeps
        private final boolean isCopiedWhole;
        private final RecordMetadata metadata;
        private final BatchView output;
        private final BatchPageRows rows;
        private final DirectIntList rowSlots = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
        // the rows of the scan the payload keeps by locator, or null
        private final @Nullable RetainedRows scanRows;
        // per input column, its column in the payload or -1
        private final int[] slots;

        /**
         * Over the scan of {@code scanSegment}, when not null, keeps the rows of the scan, which decodes the input columns
         * {@code readColumns} first, where the segment's drivers deliver them unchanged; the rows reference the native
         * pages of a scan that keeps them mapped until it is released.
         */
        private Payload(RecordMetadata base, IntList columns, int[] slots, @Nullable DriverSegment scanSegment, IntHashSet readColumns)
                throws SqlException {
            this.columns = columns;
            this.slots = slots;
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            for (int i = 0, n = columns.size(); i < n; i++) {
                metadata.add(base.getColumnMetadata(columns.getQuick(i)));
            }
            this.metadata = metadata;
            copier = BatchCopier.forValues(metadata);
            rows = new BatchPageRows(metadata);
            copy = new BatchView(columns.size());
            input = new BatchView(columns.size(), 1);
            output = new BatchView(columns.size());
            // last, as the scan owns the rows it keeps for the payload
            scanRows = scanSegment != null ? scanSegment.retainScanRows(columns, readColumns, true) : null;
            canReferenceNativePages = scanRows != null && scanSegment.retainsNativePages();
            isCopiedWhole = scanRows == null && copier.isFixedSize();
            fetch = scanRows != null ? scanRows.newFetch() : null;
        }

        @Override
        public void close() {
            Throwable failure = release(null);
            failure = Misc.freeBestEffort(failure, rows);
            failure = Misc.freeBestEffort(failure, rowSlots);
            failure = Misc.freeBestEffort(failure, copy);
            failure = Misc.freeBestEffort(failure, input);
            failure = Misc.freeBestEffort(failure, output);
            CairoException.rethrowCleanupFailure(failure);
        }

        /**
         * Appends the rows of {@code batch}: the columns the windows read to {@code required} through {@code copier},
         * the payload columns to the rows.
         */
        private void append(BatchView batch, BatchCopier requiredCopier, BatchView required) {
            // the generator defers only the projections that feed the result, a join's input or a set operation's
            // branch, so a window evaluates no deferred projection whose columns its payload would need
            assert batch.deferredProjection == null;
            requiredCopier.append(batch, 0, batch.getRowCount(), required);
            for (int i = 0, n = columns.size(); i < n; i++) {
                input.getColumn(i).copyFrom(batch.getColumn(columns.getQuick(i)));
            }
            input.passRows(batch);
            rows.append(input, 0, batch.getRowCount(), copier, copy, scanRows != null);
        }

        private void open(SqlExecutionContext executionContext) {
            final MemoryTracker tracker = executionContext.getMemoryTracker();
            rows.open(executionContext, canReferenceNativePages);
            copy.open(tracker);
            copier.clear(copy);
            output.open(tracker);
            rowSlots.setMemoryTracker(tracker);
            if (scanRows != null) {
                scanRows.open(executionContext);
            }
            // a value read back takes its bytes in the output and in the storage the scan reads it into
            final long fixedRowBytes = copier.fixedRowBytes();
            emission.open(tracker, fixedRowBytes >= 0 ? 2 * fixedRowBytes : -1);
        }

        /**
         * Publishes the payload of the rows from {@code row} on, at most {@code count} of them and those of one page, and
         * returns their count. A run of rows the payload keeps by locator takes the rows of the next batch of
         * {@link #emission}, which the values it publishes into the output and the memory the fetch keeps size. A fetch
         * that waits throws before the payload changes anything, so the call again with the same rows continues it.
         */
        private int publish(int row, int count) {
            final boolean isLocated = rows.pageOf(row) < 0;
            count = rows.pageRunLength(row, isLocated ? Math.min(count, emission.getRows()) : count);
            rowSlots.clear();
            if (rowSlots.getCapacity() < count) {
                rowSlots.setCapacity(count);
            }
            for (int i = 0; i < count; i++) {
                rowSlots.add(row + i);
            }
            if (isLocated) {
                final int published = rows.gather(fetch, rowSlots.getAddress(), count, output);
                assert published == count;
                emission.measure(count, EmittedBatches.valueBytes(output, 0, metadata, count, null), fetch.getHeldBytes());
            } else {
                rows.publish(rowSlots.getAddress(), count, copy, output, 0, 0);
            }
            return count;
        }

        private @Nullable Throwable release(@Nullable Throwable failure) {
            try {
                rows.release();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            failure = copy.release(failure);
            failure = output.release(failure);
            rowSlots.close();
            return scanRows != null ? scanRows.release(failure) : failure;
        }

        /**
         * Makes room for the locators of {@code rowCount} rows at once, and for their copies where they keep every
         * column there.
         */
        private void reserve(int rowCount) {
            rows.setCapacity(rowCount);
            if (isCopiedWhole) {
                copier.reserve(copy, rowCount);
            }
        }
    }
}
