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
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.CellErrors;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.KeptDriver;
import io.questdb.griffin.batch.NativeBatch;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.SharedOpen;
import io.questdb.griffin.batch.expr.BatchPredicate;
import io.questdb.griffin.batch.expr.NativePredicate;
import io.questdb.griffin.batch.expr.NativeRun;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.NullIncludingSymbolTable;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeJoins;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.std.DirectIntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The probe of a join step on one driver: joins its input with the rows of a {@link JoinBuild} in the Rust kernel, which
 * also tests the ON residual, unless the residual reads what the kernel cannot. The scheduler of a segment completes the
 * build before the drivers start, and the drivers read the rows that the join returns by themselves as rows of their own,
 * see {@link UnmatchedRows}. The probe of a pipeline that runs on its consumer owns the build and does both.
 */
final class JoinProbe implements BatchOperator {
    // the pairs that the residual tests in Java, or that passed already when it waited
    private final DirectIntList passing = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final JoinBuild build;
    private final int columnCount;
    // the failure of the first pair that failed when Java tested them, which the kernel reports once the others are out
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    // the pairs that failed
    private final CellErrors failed = new CellErrors(null);
    private final SharedOpen.Hold<BatchOpen> hold;
    // by specification of the build: the batches of the probing side
    private final ObjList<NativeBatch> inputs;
    private final boolean isBuildOwned;
    private final @Nullable PairRows pairs;
    // reads the rows that the join returns by themselves for a probe that owns its build, or null
    private final @Nullable JoinBuildReader reader;
    private final @Nullable BatchPredicate residual;
    private final KeptDriver state;
    // by column of the output: cached null-including wrappers for borrowed probe symbol tables
    private final ObjList<NullIncludingSymbolTable> nullProbeSymbols = new ObjList<>();
    // by column of the output: the symbol table of a column of the build
    private final ObjList<SymbolTable> symbols = new ObjList<>();
    private final BatchTraits traits;
    private SqlExecutionCircuitBreaker circuitBreaker;
    // the rows the consumer still reads from the output, see BatchOperator#demand
    private long demand = Long.MAX_VALUE;
    // the rows with which it has enough, see BatchOperator#enoughRows
    private long enoughRows = Long.MAX_VALUE;
    private @Nullable SqlExecutionContext executionContext;
    // the build of the later step that no row passes while it is empty, see PhysicalJoinBuild, or null
    private @Nullable JoinBuild gate;
    private SharedOpen.@Nullable Hold<BatchOpen> gateHold;
    // the address of the state
    private long handle;
    private SymbolTableSource input;
    private long inputSize;
    // whether the kernel has rows of the batch that it did not finish
    private boolean isBegun;
    // whether an owned build that can neither return unmatched build rows nor short-circuit probing waits for the first probe batch
    private boolean isBuildDeferred;
    // whether the probe's native state, input descriptors, and deferred residual have been opened
    private boolean isProbeOpen;
    // whether residual.open has completed
    private boolean isResidualOpen;
    // whether Java tests pairs, which a wait suspended
    private boolean isTesting;
    // the address of a byte 1
    private final KeptBlock one;
    private long oneAddress;
    // the state of the residual that the kernel evaluates, or 0
    private long residualState;
    // the rows of the batch up to here are joined, and the kernel has those from here to rowHi
    private int rowHi;
    private int rowLo;
    // the place among the specifications of the build of the one that the state is for
    private int stateJoin;
    // the next pair to test
    private int testedRow;
    private long unit;
    private boolean isUnitOpen;

    /**
     * The probe of {@code build}, of whose join {@code residual} tests the pairs, or null without one. With
     * {@code isBuildOwned} the probe completes the build and takes it, on success. {@code memory}: that of the state in the
     * kernel, which stays for the next execution then, or null.
     */
    JoinProbe(JoinBuild build, boolean isBuildOwned, @Nullable BatchPredicate residual, BatchTraits traits, @Nullable ExecutionMemory memory) {
        final ObjList<JoinSpec> specs = build.getSpecs();
        final JoinSpec spec = specs.getQuick(0);
        this.build = build;
        this.isBuildOwned = isBuildOwned;
        this.residual = residual;
        this.traits = traits;
        this.columnCount = spec.getColumnCount();
        this.one = new KeptBlock(memory);
        this.hold = build.newHold();
        this.pairs = residual != null ? new PairRows(spec.getPairs()) : null;
        boolean returnsAnyBuildRows = false;
        for (int i = 0, n = specs.size(); i < n; i++) {
            returnsAnyBuildRows |= specs.getQuick(i).returnsBuildRows();
        }
        this.reader = isBuildOwned && returnsAnyBuildRows ? new JoinBuildReader(build, memory) : null;
        this.inputs = new ObjList<>(specs.size());
        for (int i = 0, n = specs.size(); i < n; i++) {
            inputs.add(new NativeBatch(specs.getQuick(i).getProbe(), memory));
        }
        // the state and the batches of the output exchange their lists, so they have the same tag
        this.state = new KeptDriver(memory, MemoryTag.NATIVE_DEFAULT) {
            @Override
            public long create(long allocator) {
                return NativeJoins.createProbe(build.getNativeSpec(), hasObservedTests(), allocator);
            }

            @Override
            public void destroy(long address) {
                NativeJoins.destroyProbe(address);
            }

            @Override
            public void renew(long address, long excess) {
                NativeJoins.renewProbe(address, excess);
            }
        };
    }

    /**
     * {@code canReadAhead}: the probe evaluates no residual, and returns its rows in the order of the input, whatever row
     * of the input it reads first. {@code isBuildOwned}: see {@link #JoinProbe}.
     */
    static BatchTraits traits(boolean canReadAhead, boolean isBuildOwned) {
        return BatchTraits.expandingRows().secondInput().evaluation(canReadAhead ? BatchTraits.Evaluation.AHEAD : BatchTraits.Evaluation.IN_ORDER)
                .demandTransparent().earlyEnd(isBuildOwned);
    }

    @Override
    public void addTo(NativeRun run) {
        ensureOpen();
        run.addProbe(build.getSpec(), handle, build.getRows(), residualState);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        hold.attach(open);
        if (gateHold != null) {
            gateHold.attach(open);
        }
        open.then(opened -> openRows(input, inputSize, opened));
        if (residual != null) {
            open.await(this::openResidual);
        }
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, residual);
        failure = Misc.freeBestEffort(failure, reader);
        Misc.free(passing);
        Misc.freeObjListAndKeepObjects(inputs);
        Misc.free(state);
        one.destroy();
        oneAddress = 0;
        if (isBuildOwned) {
            failure = Misc.freeBestEffort(failure, build);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Whatever the consumer reads, the probe reads a row of its input at a time, as a row may bring any number.
     */
    @Override
    public long demand(long outputRows) {
        demand = outputRows;
        return outputRows == Long.MAX_VALUE ? outputRows : 1;
    }

    /**
     * The probe tests no more pairs once it has as many rows. A row of its input may bring none.
     */
    @Override
    public long enoughRows(long outputRows) {
        enoughRows = outputRows;
        return Long.MAX_VALUE;
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        assert input.deferredProjection == null;
        if (input.getRowCount() == 0) {
            output.setRowCount(0);
            return Progress.NEED_INPUT;
        }
        final NativeOutputs rows = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
        while (true) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            if (!isBegun) {
                begin(input);
            }
            if (isTesting) {
                testPairs(input);
            }
            switch (NativeJoins.next(handle, build.getRows(), residualState, wantedRows(), rows.getAddress())) {
                case NativeRowBatch.PROGRESS_NOT_DONE -> {
                }
                case NativeRowBatch.PROGRESS_EVALUATE -> isTesting = true;
                case NativeRowBatch.PROGRESS_FAILED -> {
                    final long failure = NativeRowBatch.failure(rows.getAddress());
                    if (Unsafe.getShort(failure + NativeExpressions.CELL_ERROR_KIND_OFFSET) == NativeExpressions.ERROR_SERVER) {
                        error.throwError();
                    }
                    throw NativeExpressions.cellError(failure);
                }
                case NativeRowBatch.PROGRESS_NEEDS_INPUT -> {
                    isBegun = false;
                    rowLo = rowHi;
                    build.getSpec().publish(input, rows, build, symbols, oneAddress, output);
                    if (rowLo == input.getRowCount()) {
                        rowLo = 0;
                        return Progress.NEED_INPUT;
                    }
                    if (output.getRowCount() > 0) {
                        return Progress.HAVE_MORE_OUTPUT;
                    }
                }
                default -> {
                    build.getSpec().publish(input, rows, build, symbols, oneAddress, output);
                    return Progress.HAVE_MORE_OUTPUT;
                }
            }
        }
    }

    @Override
    public Progress finish(BatchView output) {
        if (reader != null && build.getSpec().returnsBuildRows()) {
            final long units = build.getUnitCount();
            while (unit < units) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                if (!isUnitOpen) {
                    reader.begin(unit);
                }
                isUnitOpen = reader.next(output);
                if (!isUnitOpen) {
                    unit++;
                }
                if (output.getRowCount() > 0) {
                    return unit < units ? Progress.HAVE_MORE_OUTPUT : Progress.FINISHED;
                }
            }
        }
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return columnCount;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        final JoinSpec spec = build.getSpec();
        final int probeColumn = spec.getProbeColumn(columnIndex);
        if (probeColumn >= 0) {
            final SymbolTable table = input.getSymbolTable(probeColumn);
            return spec.isProbeNullExtended() ? NullIncludingSymbolTable.wrapBorrowed(table, columnIndex, nullProbeSymbols) : table;
        }
        return symbols.getQuick(columnIndex);
    }

    @Override
    public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        if (isBuildOwned) {
            build.collectUnbuiltProducedFilters(out);
        }
    }

    @Override
    public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        return isBuildOwned && build.hasUnreadyRuntimeFilter(candidates);
    }

    @Override
    public boolean hasCostlyRows() {
        return build.matchesManyRows();
    }

    @Override
    public boolean hasSmallSecondInput() {
        return build.isSmall();
    }

    @Override
    public boolean isApart() {
        return isBegun || isTesting || rowLo > 0;
    }

    @Override
    public boolean isDeferredOpen() {
        if (isBuildDeferred || (residual != null && !isResidualOpen)) {
            return true;
        }
        if (!isProbeOpen && executionContext != null) {
            final MemoryTracker tracker = executionContext.getMemoryTracker();
            return tracker != null && tracker.hasLimit();
        }
        return false;
    }

    /**
     * Projects the output row count for a Cartesian probe from the build size so single-threaded native runs know
     * whether a batch expands beyond one output batch.
     */
    @Override
    public long projectedOutputRows(int inputRows) {
        if (!isBuildDeferred && build.getSpec().isCartesian()) {
            final long buildRows = build.getRowCount();
            if (buildRows > 0 && inputRows > 0) {
                return inputRows <= Long.MAX_VALUE / buildRows ? inputRows * buildRows : Long.MAX_VALUE;
            }
        }
        return inputRows;
    }

    /**
     * Not of a probe that counts its rows alone, whose residual only Java evaluates, or whose build has values in Java.
     */
    @Override
    public boolean isNative() {
        return !build.getSpec().isCounting()
                && (residual == null || (isResidualOpen ? residualState != 0 : residual instanceof NativePredicate np && np.isSelfContained()))
                && !build.keepsRecords();
    }

    @Override
    public @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
        isBegun = false;
        isTesting = false;
        rowLo = 0;
        testedRow = -1;
        error.clear();
        if (residual != null) {
            passing.clear();
            failed.clear(0);
            try {
                residual.leaveMorsel();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        return failure;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        final JoinSpec spec = build.getSpec();
        final int probeColumn = spec.getProbeColumn(columnIndex);
        if (probeColumn >= 0) {
            final SymbolTable table = input.newSymbolTable(probeColumn);
            return spec.isProbeNullExtended() ? NullIncludingSymbolTable.wrapOwned(table) : table;
        }
        final SymbolTable table = build.newSymbolTable(spec.getBuildColumn(columnIndex));
        return spec.isBuildNullExtended() ? NullIncludingSymbolTable.wrapOwned(table) : table;
    }

    /**
     * Completes a build of its own, and returns whether a row of the input can add to the output. An input that is known to
     * be empty needs no build, unless the join returns rows of the build by themselves.
     */
    @Override
    public boolean prepareInput() {
        if (!isBuildOwned) {
            build.settleNumbers();
            return true;
        }
        if (inputSize == 0 && !build.getSpec().returnsBuildRows()) {
            build.bypassRuntimeFilters(RuntimeFilter.BypassReason.EMPTY_PROBE);
            return false;
        }
        if (!build.getSpec().returnsBuildRows() && !build.getSpec().needsBuildRows()
                && gate == null && build.getRuntimeFilters() == null) {
            // An empty build still passes all probe rows, so building before the first probe row arrives
            // can never short-circuit probing and only wastes memory when the probe input turns out empty.
            isBuildDeferred = true;
            return true;
        }
        build.complete();
        if (gate != null) {
            gate.complete();
        }
        if (build.isDoneEarly() || gate != null && gate.isEmpty()) {
            return false;
        }
        build.settleNumbers();
        return true;
    }

    /**
     * The probe reads a long batch part by part when it has no Java residual, and the few rows that later stages keep of
     * each part come out together, see {@link NativeRun}.
     */
    @Override
    public boolean readsLongBatches() {
        return residual == null || residual.readsLongBatches();
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        state.release();
        one.release();
        oneAddress = 0;
        handle = 0;
        isBuildDeferred = false;
        isProbeOpen = false;
        isResidualOpen = false;
        executionContext = null;
        if (residual != null) {
            failure = pairs.release(residual.release(failure));
            residualState = 0;
        }
        passing.close();
        failed.close();
        error.clear();
        for (int i = 0, n = inputs.size(); i < n; i++) {
            failure = inputs.getQuick(i).release(failure);
        }
        failure = Misc.freeObjListIfCloseableBestEffort(failure, symbols);
        symbols.clear();
        nullProbeSymbols.clear();
        if (reader != null) {
            failure = reader.release(failure);
        }
        if (gateHold != null) {
            failure = gateHold.detach(failure);
        }
        input = null;
        return hold.detach(failure);
    }

    @Override
    public long reportedSize(long inputSize) {
        return reportedSize(inputSize, -1);
    }

    @Override
    public long reportedSizeForCount(long inputSize) {
        return reportedSize(inputSize, Long.MAX_VALUE);
    }

    /**
     * A SEMI or ANTI join returns some of the probing rows.
     */
    @Override
    public long rowBound(long inputBound) {
        return build.getSpec().returnsSomeProbeRows() ? inputBound : -1;
    }

    @Override
    public BatchTraits traits() {
        return traits;
    }

    @Override
    public boolean waitsAtOpen() {
        return residual != null && residual.isWaiting();
    }

    /**
     * The rows of the product of {@code probeRows} and {@code buildRows} rows, of which a side that the join keeps comes out
     * when the other has none; -1 when it is unknown, and {@code overflow} past {@link Long#MAX_VALUE}.
     */
    static long cartesianSize(long probeRows, long buildRows, boolean keepsProbeRows, boolean keepsBuildRows, long overflow) {
        if (probeRows < 0 || buildRows < 0) {
            return !keepsBuildRows && probeRows == 0 || !keepsProbeRows && buildRows == 0 ? 0 : -1;
        }
        if (probeRows == 0) {
            return keepsBuildRows ? buildRows : 0;
        }
        if (buildRows == 0) {
            return keepsProbeRows ? probeRows : 0;
        }
        return probeRows <= Long.MAX_VALUE / buildRows ? probeRows * buildRows : overflow;
    }

    /**
     * Notes the segment input's known row count for the build before preparation combines it.
     */
    @Override
    public void noteBuildProbeSize(long inputSize) {
        build.noteProbeSize(inputSize);
    }

    @Override
    public void noteBuildProbeBound(long inputBound) {
        build.noteProbeRowBound(inputBound);
    }

    /**
     * No row passes the step while {@code build}, that of a later step of the pipeline, is empty.
     */
    void setGate(JoinBuild build) {
        assert isBuildOwned && gate == null;
        gate = build;
        gateHold = build.newHold();
    }

    /**
     * Gives the kernel the next rows of {@code batch}, no more than the consumer still reads where
     * {@link #hasObservedTests others can tell} which pairs the residual tests.
     */
    private void begin(BatchView batch) {
        ensureOpen();
        int rowCount = batch.getRowCount() - rowLo;
        if (hasObservedTests()) {
            rowCount = (int) Math.min(rowCount, Math.max(wantedRows(), 1));
        }
        rowCount = Math.min(rowCount, BatchRuntime.BATCH_ROW_COUNT);
        rowHi = rowLo + rowCount;
        final NativeBatch columns = inputs.getQuick(build.getCurrent());
        final long descriptors = columns.describe(batch, rowLo);
        int columnCount = columns.getColumnCount();
        if (batch.hasRowIds()) {
            columns.describeRowIds(batch, rowLo);
            columnCount++;
        }
        NativeJoins.begin(handle, build.getRows(), descriptors, columnCount, rowCount);
        isBegun = true;
    }

    private void ensureOpen() {
        if (isBuildDeferred) {
            build.complete();
            build.settleNumbers();
            isBuildDeferred = false;
        }
        if (isProbeOpen) {
            return;
        }
        final MemoryTracker tracker = executionContext.getMemoryTracker();
        inputs.getQuick(build.getCurrent()).open(tracker);
        handle = state.open(executionContext);
        oneAddress = one.get(Byte.BYTES, tracker);
        Unsafe.putByte(oneAddress, (byte) 1);
        if (residual != null && !isResidualOpen) {
            ((NativePredicate) residual).completeOpen(pairs, executionContext);
            residualState = residual.getKernelState();
            isResidualOpen = true;
        }
        isProbeOpen = true;
    }

    /**
     * Whether the residual tests no pair in advance, see {@link BatchPredicate#isByRow}.
     */
    private boolean hasObservedTests() {
        return residual != null && residual.isByRow();
    }

    private void openResidual(BatchOpen open) throws SqlException {
        if (!residual.isWaiting() && residual instanceof NativePredicate np && np.canDeferOpen()) {
            np.init(pairs, open.getExecutionContext());
            isResidualOpen = false;
        } else {
            residual.open(pairs, open.getExecutionContext());
            residualState = residual.getKernelState();
            isResidualOpen = true;
        }
    }

    private void openRows(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        final MemoryTracker tracker = executionContext.getMemoryTracker();
        this.executionContext = executionContext;
        this.input = input;
        this.inputSize = inputSize;
        build.noteProbeSize(inputSize);
        build.noteProbeRowBound(inputSize);
        circuitBreaker = executionContext.getCircuitBreaker();
        final JoinSpec spec = build.getSpec();
        spec.openSymbols(build, symbols);
        if (pairs != null) {
            if (spec.isMasterBuilt()) {
                pairs.open(build, build.getRecords(), input, null);
            } else {
                pairs.open(input, null, build, build.getRecords());
            }
        }
        if (reader != null && spec.returnsBuildRows()) {
            reader.open(open);
        }
        passing.setMemoryTracker(tracker);
        failed.setMemoryTracker(tracker);
        if (stateJoin != build.getCurrent()) {
            state.destroy();
            stateJoin = build.getCurrent();
        }
        enoughRows = Long.MAX_VALUE;
        isBegun = false;
        isBuildDeferred = false;
        isProbeOpen = false;
        isResidualOpen = false;
        isTesting = false;
        isUnitOpen = false;
        rowLo = 0;
        testedRow = -1;
        unit = 0;
    }

    /**
     * The rows of a cartesian product, which its sides tell, or {@code overflow} past {@link Long#MAX_VALUE}.
     */
    private long reportedSize(long inputSize, long overflow) {
        final JoinSpec spec = build.getSpec();
        if (spec.isCartesian()) {
            return cartesianSize(inputSize, build.reportedSize(), spec.keepsProbeRows(), spec.returnsBuildRows(), overflow);
        }
        return inputSize == 0 && !spec.returnsBuildRows() ? 0 : -1;
    }

    /**
     * Tests the pairs with rows of {@code input} that the kernel proposes, for a residual that it cannot evaluate. A pair
     * that fails keeps none of the others from its test. A wait leaves the test at its pair, and the next call goes on
     * there.
     */
    private void testPairs(BatchView input) {
        assert residual != null && pairs != null;
        final BatchView rows = pairs.of(NativeJoins.pairs(handle), null, input);
        if (testedRow < 0) {
            passing.clear();
            failed.clear(0);
            residual.prepare(rows);
            testedRow = 0;
        }
        for (int n = rows.getRowCount(); testedRow < n; testedRow++) {
            try {
                if (residual.holds(testedRow)) {
                    passing.add(testedRow);
                }
            } catch (RuntimeException e) {
                BatchOperator.checkRowError(e);
                if (failed.getCount() == 0) {
                    error.clear();
                    error.setError(e);
                }
                failed.addServerFailure(testedRow);
            }
        }
        NativeJoins.resolve(handle, build.getRows(), passing.getAddress(), (int) passing.size(), failed.getRecords(), failed.getCount());
        isTesting = false;
        testedRow = -1;
    }

    /**
     * The rows with which the probe hands its output on. The stages behind it read a row at a time under any LIMIT, which
     * the probe heeds only where {@link #hasObservedTests others can tell} which pairs it tests.
     */
    private long wantedRows() {
        return hasObservedTests() ? Math.min(demand, enoughRows) : enoughRows;
    }
}
