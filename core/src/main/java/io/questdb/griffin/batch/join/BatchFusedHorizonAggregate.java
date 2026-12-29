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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.NativeBatch;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.expr.NativeExpressionState;
import io.questdb.griffin.batch.expr.NativeSymbolTable;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeTimeJoins;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * Terminal driver-segment operator that fuses HORIZON JOIN expansion, optional post-horizon
 * native filter/projection stages, and GROUP BY aggregation inside a single Rust loop without
 * materializing expanded batches back to Java.
 */
final class BatchFusedHorizonAggregate implements BatchOperator {
    private static final int SCRATCH_PART = 32;
    static final BatchTraits TRAITS = BatchTraits.expandingRows().secondInput();

    private final int driverIndex;
    private final FusedHorizonGroups groups;
    private final NativeBatch master;
    private final ObjList<FrameReader> readers;
    private final ObjList<TimeSlave> slaves;
    private final FusedHorizonGroups.FusedHorizonSpec spec;
    private final ObjList<NativeExpressionState> stageStates;
    private final ObjList<JoinedColumns> symbols;
    private final StageSymbolSource stageSymbols = new StageSymbolSource();
    private SqlExecutionCircuitBreaker circuitBreaker;
    private long driver;
    private SymbolTableSource input;
    private boolean isBegun;
    private boolean isMorselBegun;
    private @Nullable PlanAnalysis metrics;
    private int morselCount;
    private int morselOrdinal;
    private long reportedRowsRead;
    private long scratchShare;
    private long sides;
    private long statePtrs;

    BatchFusedHorizonAggregate(
            int driverIndex,
            RecordMetadata master,
            ObjList<TimeSlave> slaves,
            ObjList<JoinedColumns> symbols,
            FusedHorizonGroups.FusedHorizonSpec spec,
            FusedHorizonGroups groups,
            ObjList<NativeExpressionState> stageStates,
            @Nullable ExecutionMemory memory
    ) {
        this.driverIndex = driverIndex;
        this.slaves = slaves;
        this.symbols = symbols;
        this.spec = spec;
        // Caller retains `groups` and transfers ownership to this operator.
        this.groups = groups;
        this.stageStates = stageStates;
        this.readers = new ObjList<>(slaves.size());
        for (int i = 0, n = slaves.size(); i < n; i++) {
            readers.add(slaves.getQuick(i) instanceof FrameReader reader ? reader : null);
        }
        this.master = new NativeBatch(master, memory);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        final MemoryTracker tracker = executionContext.getMemoryTracker();
        this.input = input;
        this.circuitBreaker = executionContext.getCircuitBreaker();
        this.metrics = PlanAnalysis.metricsOf(executionContext);
        this.reportedRowsRead = 0;
        this.scratchShare = tracker != null && tracker.hasLimit()
                ? Math.max(tracker.getBudget().getBatchShare() / SCRATCH_PART, 1)
                : 0;
        this.isBegun = false;
        this.isMorselBegun = false;
        this.morselOrdinal = 0;
        this.morselCount = 0;
        master.open(tracker);
        for (int i = 0, n = slaves.size(); i < n; i++) {
            final TimeSlave slave = slaves.getQuick(i);
            slave.open(open);
            symbols.getQuick(i).open(slave.getSymbols(), slave.getRecords());
        }
        for (int i = 0, n = stageStates.size(); i < n; i++) {
            stageStates.getQuick(i).open(stageSymbols, executionContext);
        }
        if (sides == 0 && slaves.size() > 0) {
            sides = Unsafe.malloc((long) slaves.size() * NativeTimeJoins.SIDE_SIZE, MemoryTag.NATIVE_DEFAULT);
        }
        if (statePtrs == 0 && stageStates.size() > 0) {
            statePtrs = Unsafe.malloc((long) stageStates.size() * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
        }
        for (int i = 0, n = stageStates.size(); i < n; i++) {
            final long ptr = stageStates.getQuick(i).getKernelState();
            assert ptr != 0 : "non-self-contained expression reached fused horizon aggregate";
            Unsafe.putLong(statePtrs + (long) i * Long.BYTES, ptr);
        }
        driver = groups.openDriver(driverIndex, executionContext, this);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeObjListBestEffort(failure, stageStates);
        Misc.free(master);
        sides = Unsafe.free(sides, (long) slaves.size() * NativeTimeJoins.SIDE_SIZE, MemoryTag.NATIVE_DEFAULT);
        statePtrs = Unsafe.free(statePtrs, (long) stageStates.size() * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
        failure = Misc.freeObjListBestEffort(failure, slaves);
        groups.close();
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public Progress execute(BatchView batch, BatchView output) {
        int entered = 0;
        try {
            for (int n = readers.size(); entered < n; entered++) {
                final FrameReader reader = readers.getQuick(entered);
                if (reader != null) {
                    reader.enterStep();
                }
            }
            boolean isReleased = false;
            for (int i = 0, n = readers.size(); i < n; i++) {
                final FrameReader reader = readers.getQuick(i);
                isReleased |= reader != null && reader.takeReleased();
            }
            if (isReleased) {
                NativeTimeJoins.closeHorizonAggFrames(driver);
            }
            return step(batch, output);
        } finally {
            reportRowsRead();
            exitStep(entered);
        }
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return spec.outputMetadata.getColumnCount();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return resolveSymbolTable(columnIndex, false);
    }

    @Override
    public boolean hasCostlyRows() {
        return spec.offsetCount > 1;
    }

    @Override
    public int morselWorkFactor() {
        return Math.max(1, spec.offsetCount);
    }

    @Override
    public boolean hasSmallSecondInput() {
        for (int i = 0, n = slaves.size(); i < n; i++) {
            if (!slaves.getQuick(i).isSmall()) {
                return false;
            }
        }
        return true;
    }

    @Override
    public boolean looksUpFrames() {
        for (int i = 0, n = readers.size(); i < n; i++) {
            if (readers.getQuick(i) != null) {
                return true;
            }
        }
        return false;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return resolveSymbolTable(columnIndex, true);
    }

    @Override
    public void openMorsel(int ordinal) {
        this.morselOrdinal = ordinal;
        this.isMorselBegun = false;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        reportRowsRead();
        metrics = null;
        reportedRowsRead = 0;
        driver = 0;
        isBegun = false;
        isMorselBegun = false;
        for (int i = 0, n = stageStates.size(); i < n; i++) {
            failure = stageStates.getQuick(i).release(failure);
        }
        for (int i = 0, n = slaves.size(); i < n; i++) {
            failure = slaves.getQuick(i).release(symbols.getQuick(i).release(failure));
        }
        input = null;
        return master.release(failure);
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }

    private static void putSide(long address, long side, TimeSlave slave) {
        Unsafe.putLong(address + NativeTimeJoins.SIDE_ADDRESS_OFFSET, side);
        Unsafe.putInt(address + NativeTimeJoins.SIDE_IS_TABLE_OFFSET, slave instanceof FrameReader ? 1 : 0);
        Unsafe.putInt(address + NativeTimeJoins.SIDE_CHECK_OFFSET, -1);
    }

    private void exitStep(int count) {
        for (int i = 0; i < count; i++) {
            final FrameReader reader = readers.getQuick(i);
            if (reader != null) {
                reader.exitStep();
            }
        }
    }

    private void reportRowsRead() {
        if (metrics != null && driver != 0) {
            final long read = NativeTimeJoins.horizonAggRowsRead(driver);
            if (read > reportedRowsRead) {
                metrics.addMetric(PlanAnalysis.Metric.SEARCHED_ROWS, read - reportedRowsRead);
                reportedRowsRead = read;
            }
        }
    }

    private @Nullable SymbolTable resolveSymbolTable(int columnIndex, boolean isNew) {
        final int kind = spec.outputSymbolKind.getQuick(columnIndex);
        return switch (kind) {
            case FusedHorizonGroups.SYMBOL_ORIGIN_MASTER -> {
                final int col = spec.outputSymbolA.getQuick(columnIndex);
                yield isNew ? input.newSymbolTable(col) : input.getSymbolTable(col);
            }
            case FusedHorizonGroups.SYMBOL_ORIGIN_SLAVE -> {
                final JoinedColumns slaveCols = symbols.getQuick(spec.outputSymbolA.getQuick(columnIndex));
                final int col = spec.outputSymbolB.getQuick(columnIndex);
                yield isNew ? slaveCols.newSymbolTable(col) : slaveCols.getSymbolTable(col);
            }
            case FusedHorizonGroups.SYMBOL_ORIGIN_COMPUTED -> {
                final NativeSymbolTable table = stageStates.getQuick(spec.outputSymbolA.getQuick(columnIndex))
                        .getSymbolTable(spec.outputSymbolB.getQuick(columnIndex));
                yield table != null ? (isNew ? table.newView() : table) : null;
            }
            default -> null;
        };
    }

    private Progress step(BatchView batch, BatchView output) {
        final int slaveCount = slaves.size();
        if (!isBegun) {
            final int rowCount = batch.getRowCount();
            if (rowCount == 0) {
                output.setRowCount(0);
                return Progress.NEED_INPUT;
            }
            if (!isMorselBegun) {
                final boolean isSingleDriver = groups.getDriverCount() == 1;
                final long orderNumber = isSingleDriver ? morselCount++ : morselOrdinal;
                NativeTimeJoins.beginHorizonAggMorsel(driver, morselOrdinal, orderNumber, spec.isMorselOrdered, isSingleDriver);
                isMorselBegun = true;
            }
            for (int i = 0; i < slaveCount; i++) {
                final TimeSlave slave = slaves.getQuick(i);
                putSide(sides + (long) i * NativeTimeJoins.SIDE_SIZE, slave.getRows(), slave);
            }
            NativeTimeJoins.beginHorizonAgg(
                    driver,
                    sides,
                    slaveCount,
                    master.describe(batch, 0),
                    master.getColumnCount(),
                    rowCount
            );
            isBegun = true;
        }
        final NativeOutputs chunkOutputs = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
        final long chunkAddress = chunkOutputs.getAddress();
        final long groupingAddress = groups.getGroupingAddress();
        final int stateCount = stageStates.size();
        while (true) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            switch (NativeTimeJoins.stepHorizonAgg(
                    groupingAddress,
                    driver,
                    sides,
                    slaveCount,
                    statePtrs,
                    stateCount,
                    scratchShare,
                    chunkAddress
            )) {
                case NativeTimeJoins.HORIZON_AGG_STEP_DONE -> {
                    isBegun = false;
                    output.setRowCount(0);
                    return Progress.NEED_INPUT;
                }
                case NativeTimeJoins.HORIZON_AGG_STEP_YIELD -> {
                    output.setRowCount(0);
                    return Progress.HAVE_MORE_OUTPUT;
                }
                case NativeTimeJoins.HORIZON_AGG_STEP_NEED_FRAME -> {
                    final int side = NativeTimeJoins.horizonAggSide(driver);
                    final FrameReader reader = readers.getQuick(side);
                    NativeTimeJoins.openHorizonAggFrame(
                            driver,
                            reader.getRows(),
                            reader.openFrame((int) NativeTimeJoins.horizonAggFrame(driver))
                    );
                }
                case NativeTimeJoins.HORIZON_AGG_STEP_EVALUATE -> {
                    final int side = NativeTimeJoins.horizonAggSide(driver);
                    NativeTimeJoins.resolveHorizonAgg(driver, readers.getQuick(side).evaluate(chunkOutputs));
                }
                case NativeTimeJoins.HORIZON_AGG_STEP_FAILED -> {
                    isBegun = false;
                    throw NativeExpressions.cellError(NativeTimeJoins.horizonAggFailure(driver));
                }
                default -> throw CairoException.critical(0).put("unexpected fused horizon aggregate step result");
            }
        }
    }

    /**
     * Symbol table view passed to {@link NativeExpressionState#open} for self-contained fused
     * stages (bind/slot initialization reads no row columns directly).
     */
    private final class StageSymbolSource implements SymbolTableSource {
        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return null;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return null;
        }
    }
}
