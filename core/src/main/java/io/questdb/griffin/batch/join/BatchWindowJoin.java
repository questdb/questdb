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
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptDriver;
import io.questdb.griffin.batch.NativeBatch;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.batch.kernel.NativeWindowJoins;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * WINDOW JOIN of a driver's rows, in any order: each master row with the aggregates of its window, the slave rows of its
 * key between the bounds of the window, those that pass the filter, and the latest one before them when the step includes
 * it. The kernels of {@link NativeWindowJoins} find the windows and add them up.
 */
final class BatchWindowJoin implements BatchOperator {
    // a row per master row, with the aggregates of its window
    static final BatchTraits TRAITS = BatchTraits.sameRows().secondInput().demandTransparent();
    // Each left row aggregates a window of right rows; cut morsels finer when left has < MIN_MORSEL_ROWS.
    private static final int WINDOW_WORK_FACTOR = 32;
    private final WindowJoinLayout layout;
    // the rows of the master as the kernel reads them, with the bounds of their windows
    private final NativeBatch master;
    private final int masterColumnCount;
    private final BatchOpen.Step openDriverStep = this::openDriver;
    private final BatchOpen.Step openSymbolsStep = this::openSymbols;
    private final WindowSlave slave;
    private final KeptDriver state;
    // by call, the dictionary of its result, or null for one of another type than SYMBOL
    private final ObjList<SymbolTable> symbols;
    // what the kernel reads of the pairs of a master row and a slave row, or null
    private final @Nullable PairValues values;
    private SqlExecutionCircuitBreaker circuitBreaker;
    // the description of the rows that the slave has the driver begin with, or 0
    private long columns;
    private long driver;
    // the rows of the batch that the kernel joins, or joins next, when it has none
    private int firstRow;
    private SymbolTableSource input;
    private boolean isBegun;
    private int lastRow;

    /**
     * Takes {@code slave} and {@code values}, those of the pairs of {@code layout}. {@code memory}: that of the driver, whose
     * state and descriptions stay for the next execution then, or null.
     */
    BatchWindowJoin(WindowJoinLayout layout, WindowSlave slave, @Nullable PairValues values, @Nullable ExecutionMemory memory) {
        this.layout = layout;
        this.slave = slave;
        this.values = values;
        this.masterColumnCount = layout.getMasterColumnCount();
        this.master = new NativeBatch(layout.getMaster(), memory);
        this.symbols = new ObjList<>(layout.getCalls().size());
        this.state = new KeptDriver(slave.getWindow().isFixed() ? memory : null) {
            @Override
            public long create(long allocator) {
                return NativeWindowJoins.create(slave.getWindow().get(), allocator);
            }

            @Override
            public void destroy(long address) {
                NativeWindowJoins.destroy(address);
            }

            @Override
            public void renew(long address, long excess) {
                NativeWindowJoins.renew(address, excess);
            }
        };
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        this.input = input;
        circuitBreaker = executionContext.getCircuitBreaker();
        master.open(executionContext.getMemoryTracker());
        slave.open(open);
        open.then(openDriverStep);
        open.then(openSymbolsStep);
    }

    @Override
    public void close() {
        final Throwable failure = release(null);
        Misc.free(state);
        Misc.free(master);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(failure, values), slave));
    }

    @Override
    public Progress execute(BatchView batch, BatchView output) {
        final NativeOutputs rows = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
        final long address = rows.getAddress();
        if (!isBegun) {
            state.setBusy(true);
            // a wait for the rows of the slave ends the call, and the next one goes on
            columns = columns != 0 ? columns : master.describe(batch, firstRow);
            lastRow = firstRow + slave.begin(driver, columns, master.getColumnCount(), batch.getRowCount() - firstRow);
            columns = 0;
            isBegun = true;
        }
        final long side = slave.getRows();
        while (true) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            switch (NativeWindowJoins.next(driver, side, address)) {
                // after a wait for the values, the kernel lists the same pairs again
                case NativeRowBatch.PROGRESS_EVALUATE ->
                        NativeWindowJoins.resolve(driver, side, values.evaluate(rows, batch), values.getCount());
                case NativeRowBatch.PROGRESS_NOT_DONE -> {
                }
                case NativeRowBatch.PROGRESS_FAILED ->
                        throw NativeExpressions.cellError(NativeRowBatch.failure(address));
                default -> {
                    return put(batch, rows, output);
                }
            }
        }
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return masterColumnCount + layout.getCalls().size();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return columnIndex < masterColumnCount ? input.getSymbolTable(columnIndex) : symbols.getQuick(columnIndex - masterColumnCount);
    }

    @Override
    public boolean hasCostlyRows() {
        return !layout.isEmptied();
    }

    @Override
    public int morselWorkFactor() {
        return layout.isEmptied() ? 1 : WINDOW_WORK_FACTOR;
    }

    @Override
    public boolean hasSmallSecondInput() {
        return slave.isSmall();
    }

    @Override
    public boolean looksUpFrames() {
        return slave instanceof WindowSlices;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return columnIndex < masterColumnCount ? input.newSymbolTable(columnIndex) : newResultSymbols(columnIndex - masterColumnCount);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        columns = 0;
        firstRow = lastRow = 0;
        isBegun = false;
        failure = Misc.freeObjListIfCloseableBestEffort(failure, symbols);
        symbols.clear();
        driver = 0;
        state.release();
        failure = values != null ? values.release(failure) : failure;
        input = null;
        return master.release(slave.release(failure));
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }

    private SymbolTable newResultSymbols(int call) {
        final int source = layout.getSymbolSource(call);
        return source < 0 ? values.newSymbolTable(-2 - source)
                : source < masterColumnCount ? input.newSymbolTable(source) : slave.getSymbols().newSymbolTable(source - masterColumnCount);
    }

    private void openDriver(BatchOpen open) throws SqlException {
        driver = state.open(open.getExecutionContext());
        if (values != null) {
            values.open(input, slave.getSymbols(), slave.getRecords(), open);
        }
    }

    private void openSymbols(BatchOpen open) {
        final ObjList<FunctionExpression> calls = layout.getCalls();
        for (int i = 0, n = calls.size(); i < n; i++) {
            symbols.add(ColumnType.isSymbol(calls.getQuick(i).getDataType()) ? newResultSymbols(i) : null);
        }
    }

    /**
     * Puts out the rows that the kernel wrote to {@code rows}, all that it had of {@code batch} or those before one that
     * failed, whose error the next call raises.
     */
    private Progress put(BatchView batch, NativeOutputs rows, BatchView output) {
        final int rowCount = NativeRowBatch.rowCount(rows.getAddress());
        for (int i = 0; i < masterColumnCount; i++) {
            output.getColumn(i).copyFrom(batch.getColumn(i), firstRow);
        }
        output.setRowCount(rowCount);
        for (int i = 0, n = symbols.size(); i < n; i++) {
            output.getColumn(masterColumnCount + i).ofDescriptor(NativeRowBatch.column(rows.getAddress(), master.getColumnCount() + i), rows.allocation,
                    symbols.getQuick(i));
        }
        firstRow += rowCount;
        isBegun = firstRow < lastRow;
        if (firstRow < batch.getRowCount()) {
            return Progress.HAVE_MORE_OUTPUT;
        }
        firstRow = 0;
        state.setBusy(false);
        return Progress.NEED_INPUT;
    }
}
