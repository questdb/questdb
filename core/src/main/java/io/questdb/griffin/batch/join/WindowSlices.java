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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptRecords;
import io.questdb.griffin.batch.NativeBatch;
import io.questdb.griffin.batch.StageChain;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.batch.kernel.NativeWindowJoins;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The slave rows of a WINDOW JOIN step that are those of a table, as one driver of the join reads them: a slice of the table
 * at a time, the rows of the windows of the master rows that the driver joins next, see {@link NativeWindowJoins}. The
 * stages of the slave, its filter and its projections, run over the rows of a slice, and the driver takes what they put
 * out.
 */
final class WindowSlices implements WindowSlave {
    // the rows of a slice as the driver takes them
    private final NativeBatch batch;
    private final BatchPipeline input;
    // the values of the RECORD columns of the slice, or null when it has none
    private final @Nullable KeptRecords records;
    private final TimeRight right;
    private final TableRows rows;
    private final WindowJoinSpec window;
    private SqlExecutionCircuitBreaker circuitBreaker;
    // whether the driver has master rows whose slice it did not finish
    private boolean isBegun;

    /**
     * The rows of {@code table} that go through {@code stages}, as {@code right} describes them, for the join of
     * {@code window}. Takes the table, the stages and the join. {@code memory}: see {@link StageChain}.
     */
    WindowSlices(FrameReader table, ObjList<BatchOperator> stages, TimeRight right, WindowJoinSpec window, @Nullable ExecutionMemory memory) {
        this.rows = new TableRows(table, stages, memory, true);
        this.input = rows.getPipeline();
        this.right = right;
        this.window = window;
        this.batch = new NativeBatch(right.metadata(), memory);
        this.records = KeptRecords.of(right.metadata());
    }

    @Override
    public int begin(long driver, long columns, int columnCount, int rowCount) {
        rows.enterStep(NativeWindowJoins.slices(driver));
        try {
            if (!isBegun) {
                final boolean isNew = NativeWindowJoins.beginSlice(driver, rows.getTable().getRows(), columns, columnCount, rowCount);
                if (isNew && records != null) {
                    records.clear();
                }
                input.resetStages();
                isBegun = true;
            }
            BatchView slice;
            while ((slice = input.next()) != null) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                final long descriptors = batch.describeKept(slice, input.retainsNativePages(), records);
                NativeWindowJoins.pushSlice(driver, descriptors, batch.getColumnCount(), slice.getRowCount(), batch.getLasting());
            }
            batch.describeDictionaries();
            while (NativeWindowJoins.finishSlice(driver) == NativeRowBatch.PROGRESS_NOT_DONE) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            isBegun = false;
            CairoException.rethrowCleanupFailure(rows.releaseCopied(null));
            return NativeWindowJoins.sliceReady(driver);
        } catch (Throwable th) {
            if (!(th instanceof QueryPendingException)) {
                rows.clearTransientBatch();
                input.resetStages();
                isBegun = false;
            }
            throw th;
        } finally {
            rows.exitStep();
        }
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, input);
        batch.close();
        Misc.free(window);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public @Nullable KeptRecords getRecords() {
        return records;
    }

    @Override
    public long getRows() {
        return 0;
    }

    @Override
    public SymbolTableSource getSymbols() {
        return input;
    }

    @Override
    public WindowJoinSpec getWindow() {
        return window;
    }

    @Override
    public boolean isSmall() {
        return rows.getTable().isSmall();
    }

    @Override
    public void open(BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        final MemoryTracker tracker = executionContext.getMemoryTracker();
        circuitBreaker = executionContext.getCircuitBreaker();
        window.open(right, rows.getTable().getTimeColumn(), executionContext);
        batch.open(tracker);
        if (records != null) {
            records.open(tracker);
        }
        input.beginOpen(open);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        isBegun = false;
        failure = batch.release(input.release(failure));
        if (records != null) {
            failure = records.release(failure);
        }
        window.release();
        return failure;
    }
}
