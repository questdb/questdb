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
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.KeptDriver;
import io.questdb.griffin.batch.NativeBatch;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.expr.NativePredicate;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeColumns;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.batch.kernel.NativeTimeJoins;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * ASOF or LT JOIN of a driver's rows, in any order, by a kernel of {@link NativeTimeJoins}: each row with the columns of the
 * latest row of the slave at its time, or before it.
 */
abstract class BatchAsofJoin implements BatchOperator {
    // a row per master row, with the columns of its slave row
    static final BatchTraits TRAITS = BatchTraits.sameRows().secondInput().demandTransparent();
    final NativeBatch master;
    final AsyncQueryErrorState error = new AsyncQueryErrorState();
    // the columns of the master that the join puts out
    final IntList masterColumns;
    private final TimeSlave slave;
    final JoinedColumns slaveColumns;
    final KeptDriver state;
    SqlExecutionCircuitBreaker circuitBreaker;
    long driver;
    SymbolTableSource input;

    private BatchAsofJoin(TimeSlave slave, KeptDriver state, AsofSide asof, IntList masterColumns, JoinedColumns slaveColumns,
                          @Nullable ExecutionMemory memory) {
        this.slave = slave;
        this.state = state;
        this.masterColumns = masterColumns;
        this.slaveColumns = slaveColumns;
        this.master = new NativeBatch(asof.metadata(), memory);
    }

    /**
     * The join of the rows of {@code asof}, whose columns {@code masterColumns} it puts out, with those of {@code slave}, of
     * which it puts out {@code slaveColumns}. {@code filter}: the values of the pairs of {@code asof}, or
     * null without pairs. {@code memory}: that of the driver, whose state and descriptions stay for the next execution then,
     * or null. Takes {@code slave} and {@code filter}.
     */
    static BatchAsofJoin of(TimeSlave slave, AsofSide asof, @Nullable PairValues filter, IntList masterColumns, JoinedColumns slaveColumns,
                            @Nullable ExecutionMemory memory) {
        return switch (slave) {
            case TimeBuild.Reader rows -> new OverBuild(rows, asof, masterColumns, slaveColumns, memory);
            case FrameReader table -> new OverTable(table, asof, filter, masterColumns, slaveColumns, memory);
        };
    }

    /**
     * Indexed {@code ASOF}/{@code LT JOIN} over {@code frameTable}/{@code table} ({@code ASOF_INDEX} hint).
     * Takes ownership of {@code table} and {@code slavePredicate}.
     */
    static BatchOperator ofIndexed(
            FrameTable frameTable,
            FrameReader table,
            AsofIndexSpec indexSpec,
            @Nullable NativePredicate slavePredicate,
            IntList masterColumns,
            JoinedColumns slaveColumns
    ) {
        return new BatchIndexedAsofJoin(frameTable, table, indexSpec, slavePredicate, masterColumns, slaveColumns);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        this.input = input;
        circuitBreaker = executionContext.getCircuitBreaker();
        master.open(executionContext.getMemoryTracker());
        slave.open(open);
        slaveColumns.open(slave.getSymbols(), slave.getRecords(), input);
        driver = state.open(executionContext);
    }

    @Override
    public void close() {
        final Throwable failure = release(null);
        Misc.free(state);
        Misc.free(master);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, slave));
    }

    @Override
    public Progress execute(BatchView batch, BatchView output) {
        if (error.hasError()) {
            error.throwError();
        }
        final NativeOutputs rows = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
        state.setBusy(true);
        join(batch, rows);
        state.setBusy(false);
        final long address = rows.getAddress();
        final int rowCount = NativeRowBatch.rowCount(address);
        final long failure = NativeRowBatch.failure(address);
        if (failure != 0) {
            BatchOperator.deferRowError(error, rowCount, NativeExpressions.cellError(failure));
        }
        final int masterColumnCount = masterColumns.size();
        for (int i = 0; i < masterColumnCount; i++) {
            output.getColumn(i).copyFrom(batch.getColumn(masterColumns.getQuick(i)));
        }
        slaveColumns.publish(rows, master.getColumnCount(), output, masterColumnCount);
        slaveColumns.remapWrappedKeys(batch, 0, output, masterColumnCount, rowCount);
        output.setRowCount(rowCount);
        // the next call raises the error of the row that ends the output
        return failure != 0 ? Progress.HAVE_MORE_OUTPUT : Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return masterColumns.size() + slaveColumns.getColumnCount();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        final int masterColumnCount = masterColumns.size();
        return columnIndex < masterColumnCount ? input.getSymbolTable(masterColumns.getQuick(columnIndex)) : slaveColumns.getSymbolTable(columnIndex - masterColumnCount);
    }

    @Override
    public boolean hasSmallSecondInput() {
        return slave.isSmall();
    }

    @Override
    public boolean looksUpFrames() {
        return slave instanceof FrameReader;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        final int masterColumnCount = masterColumns.size();
        return columnIndex < masterColumnCount ? input.newSymbolTable(masterColumns.getQuick(columnIndex)) : slaveColumns.newSymbolTable(columnIndex - masterColumnCount);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        driver = 0;
        state.release();
        error.clear();
        input = null;
        return master.release(slave.release(slaveColumns.release(failure)));
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }

    /**
     * Joins {@code batch}, all of its rows or those before the one that failed, into {@code rows}. The call after one that
     * a wait ended goes on with the same batch.
     */
    abstract void join(BatchView batch, NativeOutputs rows);

    private static final class OverBuild extends BatchAsofJoin {
        private final TimeBuild.Reader rows;

        private OverBuild(TimeBuild.Reader rows, AsofSide asof, IntList masterColumns, JoinedColumns slaveColumns,
                          @Nullable ExecutionMemory memory) {
            super(rows, new KeptDriver(memory) {
                @Override
                public long create(long allocator) {
                    try (AsofSide.Description description = asof.describe()) {
                        return NativeTimeJoins.createAsof(rows.getSpec(), allocator, description.address);
                    }
                }

                @Override
                public void destroy(long address) {
                    NativeTimeJoins.destroyAsof(address);
                }

                @Override
                public void renew(long address, long excess) {
                    NativeTimeJoins.renewAsof(address, excess);
                }
            }, asof, masterColumns, slaveColumns, memory);
            this.rows = rows;
        }

        @Override
        void join(BatchView batch, NativeOutputs output) {
            NativeTimeJoins.joinAsof(driver, rows.getRows(), master.describe(batch, 0), master.getColumnCount(), batch.getRowCount(), output.getAddress());
        }
    }

    private static final class OverTable extends BatchAsofJoin {
        private final RecordMetadata asofMetadata;
        // the filter over both sides that a match has to pass, or null
        private final @Nullable PairValues filter;
        private final KeptBlock masterColsDesc;
        private final ObjList<@Nullable BufferOwner> masterSymbolOwners;
        private final FrameTable.MorselWait morselWait;
        private final FrameReader table;
        // whether the driver has a batch that it did not finish on the standard TableSearch path
        private boolean isBegun;
        private boolean isMorselActive;
        private boolean isMorselBegun;
        private boolean isMorselEligible;
        private boolean isMorselOpen;
        private long masterColsAddress;
        private @Nullable PlanAnalysis metrics;
        private int morselOrdinal = -1;
        private long reportedRowsRead;

        private OverTable(FrameReader table, AsofSide asof, @Nullable PairValues filter, IntList masterColumns, JoinedColumns slaveColumns,
                          @Nullable ExecutionMemory memory) {
            super(table, new KeptDriver(memory) {
                @Override
                public long create(long allocator) {
                    try (AsofSide.Description description = asof.describe()) {
                        return NativeTimeJoins.createTableAsof(table.getSpec(), allocator, description.address);
                    }
                }

                @Override
                public void destroy(long address) {
                    NativeTimeJoins.destroyTableAsof(address);
                }

                @Override
                public void renew(long address, long excess) {
                    NativeTimeJoins.renewTableAsof(address, excess);
                }
            }, asof, masterColumns, slaveColumns, memory);
            this.asofMetadata = asof.metadata();
            this.table = table;
            this.filter = filter;
            this.masterColsDesc = new KeptBlock(memory);
            this.masterSymbolOwners = new ObjList<>(masterColumns.size());
            this.morselWait = table.newMorselWait();
        }

        private static boolean hasRecordMasterColumn(RecordMetadata metadata, IntList masterColumns) {
            for (int i = 0, n = masterColumns.size(); i < n; i++) {
                if (ColumnType.tagOf(metadata.getColumnType(masterColumns.getQuick(i))) == ColumnType.RECORD) {
                    return true;
                }
            }
            return false;
        }

        private static boolean isDenseEnough(long inputSize, long rightRows) {
            return inputSize < 0 || rightRows <= 16_384 || inputSize >= rightRows / 1024L;
        }

        @Override
        public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
            isBegun = false;
            isMorselActive = false;
            isMorselBegun = false;
            isMorselOpen = false;
            isMorselEligible = false;
            masterColsAddress = 0;
            morselOrdinal = -1;
            metrics = PlanAnalysis.metricsOf(open.getExecutionContext());
            reportedRowsRead = 0;
            super.beginOpen(input, inputSize, open);
            if (filter != null) {
                filter.open(input, table.getSymbols(), table.getRecords(), open);
            }
            isMorselEligible = filter == null
                    && table.getWorkerCount() > 1
                    && !slaveColumns.hasWrappedKeys()
                    && !hasRecordMasterColumn(asofMetadata, masterColumns)
                    && isDenseEnough(inputSize, table.getRowCount());
            masterSymbolOwners.clear();
            final int masterCount = masterColumns.size();
            if (isMorselEligible && masterCount > 0) {
                masterSymbolOwners.setPos(masterCount);
                masterColsAddress = masterColsDesc.get(NativeColumns.columnsSize(masterCount), open.getExecutionContext().getMemoryTracker());
                for (int i = 0; i < masterCount; i++) {
                    final int col = masterColumns.getQuick(i);
                    NativeColumns.putColumn(
                            masterColsAddress + (long) i * NativeColumns.COLUMN_SIZE,
                            col,
                            asofMetadata.getColumnType(col)
                    );
                }
            }
        }

        @Override
        public void close() {
            Throwable failure = null;
            try {
                super.close();
            } catch (Throwable th) {
                failure = th;
            }
            failure = Misc.freeBestEffort(failure, masterColsDesc);
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, filter));
        }

        @Override
        public Progress drainBeforeError(BatchView output) {
            return driveEndMorsel(output, true);
        }

        @Override
        public Progress endMorsel(BatchView output) {
            return driveEndMorsel(output, false);
        }

        @Override
        public Progress execute(BatchView batch, BatchView output) {
            if (!isMorselActive) {
                return super.execute(batch, output);
            }
            if (error.hasError()) {
                error.throwError();
            }
            captureMasterSymbolOwners(batch);
            final NativeOutputs rows = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
            boolean isFallback = false;
            state.setBusy(true);
            table.enterStep();
            try {
                if (table.takeReleased()) {
                    NativeTimeJoins.closeAsofFrame(driver);
                }
                final long rowsTable = table.getRows();
                if (!isMorselBegun) {
                    final int action = NativeTimeJoins.beginAsofMorselBatch(
                            driver, rowsTable, master.describe(batch, 0), master.getColumnCount(), batch.getRowCount()
                    );
                    if (action == NativeTimeJoins.MORSEL_ACTION_FALLBACK) {
                        isMorselActive = false;
                        isMorselOpen = false;
                        state.setBusy(false);
                        table.wakeMorselWaiters();
                        isFallback = true;
                    } else {
                        if (action == NativeTimeJoins.MORSEL_ACTION_FLUSH_THEN_FALLBACK) {
                            table.wakeMorselWaiters();
                        }
                        isMorselBegun = true;
                    }
                }
                if (!isFallback) {
                    while (true) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                        int raw = NativeTimeJoins.stepAsofMorselBatch(driver, rowsTable, rows.getAddress());
                        if ((raw & NativeTimeJoins.MORSEL_WAKE_FLAG) != 0) {
                            table.wakeMorselWaiters();
                            raw &= ~NativeTimeJoins.MORSEL_WAKE_FLAG;
                        }
                        switch (raw) {
                            case NativeTimeJoins.MORSEL_STEP_NEED_FRAME ->
                                    NativeTimeJoins.openAsofFrame(driver, rowsTable, table.openFrame((int) NativeTimeJoins.asofFrame(driver)));
                            case NativeTimeJoins.MORSEL_STEP_DONE_BUFFERED -> {
                                isMorselBegun = false;
                                reportRowsRead();
                                output.setRowCount(0);
                                return Progress.NEED_INPUT;
                            }
                            case NativeTimeJoins.MORSEL_STEP_DONE_STREAMING -> {
                                isMorselBegun = false;
                                reportRowsRead();
                                final int rowCount = NativeRowBatch.rowCount(rows.getAddress());
                                final int masterColumnCount = masterColumns.size();
                                for (int i = 0; i < masterColumnCount; i++) {
                                    output.getColumn(i).copyFrom(batch.getColumn(masterColumns.getQuick(i)));
                                }
                                slaveColumns.publish(rows, 0, output, masterColumnCount);
                                output.setRowCount(rowCount);
                                return Progress.NEED_INPUT;
                            }
                            case NativeTimeJoins.MORSEL_STEP_FLUSH_MORE -> {
                                reportRowsRead();
                                publishBuffered(rows, output);
                                return Progress.HAVE_MORE_OUTPUT;
                            }
                            case NativeTimeJoins.MORSEL_STEP_FALLBACK -> {
                                isMorselBegun = false;
                                isMorselActive = false;
                                isMorselOpen = false;
                                state.setBusy(false);
                                isFallback = true;
                            }
                            default -> {
                                isMorselBegun = false;
                                isMorselActive = false;
                                isMorselOpen = false;
                                state.setBusy(false);
                                reportRowsRead();
                                publishBuffered(rows, output);
                                return Progress.HAVE_MORE_OUTPUT;
                            }
                        }
                        if (isFallback) {
                            break;
                        }
                    }
                }
            } finally {
                table.exitStep();
            }
            return super.execute(batch, output);
        }

        @Override
        public @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
            if (isMorselOpen && driver != 0) {
                isMorselOpen = false;
                isMorselActive = false;
                isMorselBegun = false;
                if (failure == null) {
                    state.setBusy(false);
                }
                try {
                    if (NativeTimeJoins.leaveAsofMorsel(driver, table.getRows())) {
                        table.wakeMorselWaiters();
                    }
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            return failure;
        }

        @Override
        public void openMorsel(int ordinal) {
            morselOrdinal = ordinal;
            isMorselBegun = false;
            isMorselActive = false;
            isMorselOpen = false;
            for (int i = 0, n = masterSymbolOwners.size(); i < n; i++) {
                masterSymbolOwners.setQuick(i, null);
            }
            if (isMorselEligible && driver != 0) {
                final int raw = NativeTimeJoins.openAsofMorsel(driver, table.getRows(), ordinal, masterColsAddress, masterColumns.size());
                if ((raw & NativeTimeJoins.MORSEL_WAKE_FLAG) != 0) {
                    table.wakeMorselWaiters();
                }
                isMorselActive = (raw & NativeTimeJoins.MORSEL_OPEN_ACTIVE) != 0;
                isMorselOpen = isMorselActive;
            }
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            failure = leaveMorsel(failure);
            try {
                reportRowsRead();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            metrics = null;
            reportedRowsRead = 0;
            isMorselEligible = false;
            masterColsAddress = 0;
            morselOrdinal = -1;
            masterSymbolOwners.clear();
            masterColsDesc.release();
            if (filter != null) {
                failure = filter.release(failure);
            }
            return super.release(failure);
        }

        @Override
        void join(BatchView batch, NativeOutputs output) {
            table.enterStep();
            try {
                if (table.takeReleased()) {
                    NativeTimeJoins.closeAsofFrame(driver);
                }
                final long rows = table.getRows();
                if (!isBegun) {
                    NativeTimeJoins.beginTableAsof(driver, rows, master.describe(batch, 0), master.getColumnCount(), batch.getRowCount());
                    isBegun = true;
                }
                while (true) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    switch (NativeTimeJoins.nextTableAsof(driver, rows, output.getAddress())) {
                        case NativeRowBatch.PROGRESS_NEEDS_INPUT ->
                                NativeTimeJoins.openAsofFrame(driver, rows, table.openFrame((int) NativeTimeJoins.asofFrame(driver)));
                        case NativeRowBatch.PROGRESS_EVALUATE ->
                                NativeTimeJoins.resolveAsof(driver, filter != null && NativeTimeJoins.asofHasPairs(driver)
                                        ? filter.evaluate(output, batch) : table.evaluate(output));
                        default -> {
                            isBegun = false;
                            reportRowsRead();
                            return;
                        }
                    }
                }
            } finally {
                table.exitStep();
            }
        }

        private void captureMasterSymbolOwners(BatchView batch) {
            for (int i = 0, n = masterSymbolOwners.size(); i < n; i++) {
                if (masterSymbolOwners.getQuick(i) == null) {
                    final BufferOwner owner = batch.getColumn(masterColumns.getQuick(i)).getSymbolOwner();
                    if (owner != null) {
                        masterSymbolOwners.setQuick(i, owner);
                    }
                }
            }
        }

        private Progress driveEndMorsel(BatchView output, boolean isDrain) {
            if (!isMorselActive) {
                output.setRowCount(0);
                return Progress.NEED_INPUT;
            }
            final NativeOutputs rows = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
            boolean isWaiting = false;
            state.setBusy(true);
            table.enterStep();
            try {
                if (table.takeReleased()) {
                    NativeTimeJoins.closeAsofFrame(driver);
                }
                final long rowsTable = table.getRows();
                while (true) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    int raw = NativeTimeJoins.stepEndAsofMorsel(driver, rowsTable, rows.getAddress(), isDrain);
                    if ((raw & NativeTimeJoins.MORSEL_WAKE_FLAG) != 0) {
                        table.wakeMorselWaiters();
                        raw &= ~NativeTimeJoins.MORSEL_WAKE_FLAG;
                    }
                    switch (raw) {
                        case NativeTimeJoins.MORSEL_END_CONTINUE -> {
                        }
                        case NativeTimeJoins.MORSEL_END_NEED_FRAME ->
                                NativeTimeJoins.openAsofFrame(driver, rowsTable, table.openFrame((int) NativeTimeJoins.asofFrame(driver)));
                        case NativeTimeJoins.MORSEL_END_WAIT -> {
                            if (TaskWait.current() == null) {
                                if (NativeTimeJoins.abortAsofMorsels(rowsTable)) {
                                    table.wakeMorselWaiters();
                                }
                            } else {
                                isWaiting = true;
                            }
                        }
                        case NativeTimeJoins.MORSEL_END_DONE -> {
                            isMorselActive = false;
                            isMorselOpen = false;
                            isMorselBegun = false;
                            state.setBusy(false);
                            reportRowsRead();
                            output.setRowCount(0);
                            return Progress.NEED_INPUT;
                        }
                        case NativeTimeJoins.MORSEL_END_OUTPUT_MORE -> {
                            reportRowsRead();
                            publishBuffered(rows, output);
                            return Progress.HAVE_MORE_OUTPUT;
                        }
                        default -> {
                            isMorselActive = false;
                            isMorselOpen = false;
                            isMorselBegun = false;
                            state.setBusy(false);
                            reportRowsRead();
                            publishBuffered(rows, output);
                            return Progress.NEED_INPUT;
                        }
                    }
                    if (isWaiting) {
                        break;
                    }
                }
            } finally {
                table.exitStep();
            }
            final TaskWait.Sink sink = TaskWait.current();
            assert sink != null;
            morselWait.prepare(morselOrdinal);
            sink.accept(morselWait);
            throw QueryPendingException.INSTANCE;
        }

        private void publishBuffered(NativeOutputs rows, BatchView output) {
            final long address = rows.getAddress();
            final int rowCount = NativeRowBatch.rowCount(address);
            final int masterColumnCount = masterColumns.size();
            for (int i = 0; i < masterColumnCount; i++) {
                final int masterCol = masterColumns.getQuick(i);
                final ColumnView col = output.getColumn(i);
                final SymbolTable symTab = ColumnType.isSymbol(asofMetadata.getColumnType(masterCol))
                        ? input.getSymbolTable(masterCol) : null;
                col.ofDescriptor(NativeRowBatch.column(address, i), rows.allocation, symTab);
                if (i < masterSymbolOwners.size()) {
                    final BufferOwner owner = masterSymbolOwners.getQuick(i);
                    if (owner != null) {
                        col.setSymbolOwner(owner);
                    }
                }
            }
            slaveColumns.publish(rows, masterColumnCount, output, masterColumnCount);
            output.setRowCount(rowCount);
        }

        private void reportRowsRead() {
            if (metrics != null && driver != 0) {
                final long read = NativeTimeJoins.asofRowsRead(driver);
                if (read > reportedRowsRead) {
                    metrics.addMetric(PlanAnalysis.Metric.SEARCHED_ROWS, read - reportedRowsRead);
                    reportedRowsRead = read;
                }
            }
        }
    }
}
