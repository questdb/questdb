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
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExchangeEvidence;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * ORDER BY and its LIMIT on one driver, see {@link SortedRows}, where no drivers share the rows, see {@link SortedInput}: a
 * plan of one driver, and a stage that only one driver runs. A projection over the sort that it owns, its payload,
 * computes the rows the sort emits, in batches whose rows take at most a share of the query's memory limit.
 */
final class BatchSort implements BatchOperator {
    // a sort with a LIMIT ends before its input when the LIMIT keeps no row
    static final BatchTraits LIMITED_TRAITS = BatchTraits.BLOCKING.earlyEnd();
    private final int columnCount;
    // the sort's own rows of the batch the payload computes its columns for, or null
    private final @Nullable BatchView emitted;
    private final @Nullable BatchOperator payload;
    private final BatchOpen.Step openPayloadStep = this::openPayload;
    private final @Nullable RecordMetadata payloadMetadata;
    private final SortedRows.Reader reader;
    private final SortedRows rows;
    private SqlExecutionCircuitBreaker circuitBreaker;
    // the sort stopped reading its input before it ended in this execution, as the rows after the last group rank after
    // those the LIMIT keeps
    private boolean hasStoppedEarly;
    private SymbolTableSource input;
    private long inputSize;
    private boolean isEmitting;
    // the payload computes the batch the sort emitted last
    private boolean isProjecting;
    private long nextRow;

    /**
     * The sort over {@code rows}, rows of {@code columnCount} columns that one driver pushes. {@code payload}: the
     * projection of the rows the sort emits, whose columns {@code payloadMetadata} describes, or null. Takes both.
     */
    BatchSort(SortedRows rows, int columnCount, @Nullable BatchOperator payload, @Nullable RecordMetadata payloadMetadata) {
        assert (payload == null) == (payloadMetadata == null);
        this.rows = rows;
        this.payload = payload;
        this.payloadMetadata = payloadMetadata;
        this.reader = rows.newReader(true);
        this.emitted = payload != null ? BatchView.ofBatches(columnCount) : null;
        this.columnCount = payload != null ? payload.getColumnCount() : columnCount;
    }

    /**
     * The bytes the rows of {@code view}, which {@code types} describes, take in the columns that {@code traits} declares
     * computed, except those that map pages of the scan.
     */
    private static long computedBytes(BatchView view, RecordMetadata types, BatchTraits traits) {
        final int rowCount = view.getRowCount();
        // a payload that consumed its batch emits its rows
        assert rowCount > 0;
        long bytes = 0;
        for (int i = 0, n = types.getColumnCount(); i < n; i++) {
            final ColumnView column = view.getColumn(i);
            if (traits.inputColumn(i) == BatchTraits.COMPUTED && !column.isNativePage()) {
                bytes += BatchCopier.copyBytes(column, types.getColumnType(i), 0, rowCount);
            }
        }
        return bytes;
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        this.input = input;
        this.inputSize = inputSize;
        circuitBreaker = executionContext.getCircuitBreaker();
        hasStoppedEarly = false;
        isEmitting = false;
        isProjecting = false;
        nextRow = 0;
        rows.beginOpen(input, inputSize, this, open);
        reader.open(executionContext.getMemoryTracker(), payload != null ? payload.traits().ownedRowBytes() : 0);
        if (payload != null) {
            emitted.open(executionContext.getMemoryTracker());
            if (payload.waitsAtOpen()) {
                open.await(openPayloadStep);
            } else {
                open.then(openPayloadStep);
            }
        }
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, payload);
        failure = Misc.freeBestEffort(failure, emitted);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, rows));
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (isEmitting) {
            return emit(output);
        }
        if (rows.add(0, 0, input)) {
            output.setRowCount(0);
            return Progress.NEED_INPUT;
        }
        hasStoppedEarly = true;
        order();
        return emit(output);
    }

    @Override
    public Progress finish(BatchView output) {
        if (!isEmitting) {
            order();
        }
        return emit(output);
    }

    @Override
    public int getColumnCount() {
        return columnCount;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return payload != null ? payload.getSymbolTable(columnIndex) : input.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return payload != null ? payload.newSymbolTable(columnIndex) : input.newSymbolTable(columnIndex);
    }

    @Override
    public boolean prepareInput() {
        return rows.needsInput();
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        sink.addEmittedBatch(reader.getPeakBytes());
        if (hasStoppedEarly) {
            sink.addEarlyStoppedSort();
        }
        rows.readEvidence(sink);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (payload != null) {
            try {
                failure = payload.release(failure);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            failure = emitted.release(failure);
        }
        input = null;
        return rows.release(failure);
    }

    @Override
    public long reportedSize(long inputSize) {
        return rows.isLimited() ? -1 : inputSize;
    }

    @Override
    public boolean retainsInput() {
        return true;
    }

    @Override
    public long rowBound(long inputBound) {
        return rows.getRowBound(inputBound);
    }

    @Override
    public BatchTraits traits() {
        return rows.isLimited() ? LIMITED_TRAITS : BatchTraits.BLOCKING;
    }

    @Override
    public boolean waitsAtOpen() {
        return payload != null && payload.waitsAtOpen();
    }

    /**
     * Emits the next batch of the order, through the payload when there is one; a payload that waits or has more output
     * for the batch is called again with the same batch.
     */
    private Progress emit(BatchView output) {
        if (!isProjecting) {
            final BatchView target = payload != null ? emitted : output;
            if (nextRow == rows.getRowCount()) {
                output.setRowCount(0);
                return Progress.FINISHED;
            }
            nextRow += reader.read(nextRow, rows.getRowCount(), target, input);
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        }
        long computedBytes = 0;
        if (payload != null) {
            isProjecting = true;
            isProjecting = payload.execute(emitted, output) == Progress.HAVE_MORE_OUTPUT;
            if (isProjecting) {
                return Progress.HAVE_MORE_OUTPUT;
            }
            computedBytes = computedBytes(output, payloadMetadata, payload.traits());
        }
        reader.measure(computedBytes);
        return nextRow < rows.getRowCount() ? Progress.HAVE_MORE_OUTPUT : Progress.FINISHED;
    }

    private void openPayload(BatchOpen open) throws SqlException {
        payload.beginOpen(input, reportedSize(inputSize), open);
    }

    /**
     * Orders the rows, a part at a time.
     */
    private void order() {
        isEmitting = true;
        if (rows.needsInput()) {
            rows.completeAlone(1, circuitBreaker);
        }
    }
}
