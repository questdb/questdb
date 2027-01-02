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
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.KeptDriver;
import io.questdb.griffin.batch.KeptRecords;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeSweepJoins;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * One driver of a SPLICE JOIN, master columns first: it takes tasks of the kernel of {@link NativeSweepJoins}, one after
 * another, reads the rows of a task from the inputs and puts out its pairs.
 */
final class SpliceDriver implements QuietCloseable {
    private final AsyncQueryErrorState localLeftFailure = new AsyncQueryErrorState();
    private final AsyncQueryErrorState localRightFailure = new AsyncQueryErrorState();
    private final @Nullable BatchPipeline master;
    // see ExecutionScope#getDriverMemory
    private final @Nullable ExecutionMemory memory;
    private final BatchOpen.Step openDriverSymbolsStep = this::openDriverSymbols;
    private final BatchOpen.Step openSlaveStep;
    private final BatchView output;
    private final boolean ownsMaster;
    private final boolean ownsSlave;
    private final @Nullable BatchPipeline slave;
    private final KeptDriver state;
    private final NativeSweep sweep;
    // the next batch of the stage, and their number
    private int batch;
    private int batchCount;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private SqlExecutionContext context;
    // the driver of the kernel, or 0 before the first task of an execution
    private long driver;
    private @Nullable SpliceInput.SideFailure failure;
    private boolean isLeftStore;
    private boolean isRightStore;
    private long join;
    private @Nullable AsyncQueryErrorState leftRowFailure;
    // that of the task, or -1
    private int range;
    private @Nullable AsyncQueryErrorState rightRowFailure;

    /**
     * Takes the inputs, {@code sweep}, and {@code output}, which the driver writes. {@code memory}: see
     * {@link ExecutionScope#getDriverMemory}.
     */
    SpliceDriver(BatchPipeline master, BatchPipeline slave, NativeSweep sweep, BatchView output, @Nullable ExecutionMemory memory) {
        this(master, true, slave, true, sweep, output, memory);
    }

    /**
     * Generalized constructor allowing either side to be backed by a native {@code SpliceStore} (null pipeline on
     * worker drivers) or an externally owned fallback streaming pipeline ({@code ownsMaster/ownsSlave == false}).
     */
    SpliceDriver(
            @Nullable BatchPipeline master,
            boolean ownsMaster,
            @Nullable BatchPipeline slave,
            boolean ownsSlave,
            NativeSweep sweep,
            BatchView output,
            @Nullable ExecutionMemory memory
    ) {
        this.master = master;
        this.ownsMaster = ownsMaster;
        this.memory = memory;
        this.slave = slave;
        this.openSlaveStep = slave != null ? slave::beginOpen : null;
        this.ownsSlave = ownsSlave;
        this.sweep = sweep;
        this.output = output;
        this.state = new KeptDriver(memory) {
            @Override
            public long create(long allocator) {
                return NativeSweepJoins.createSpliceDriver(allocator);
            }

            @Override
            public void destroy(long address) {
                NativeSweepJoins.destroySpliceDriver(address);
            }

            @Override
            public void renew(long address, long excess) {
                NativeSweepJoins.renewSpliceDriver(address, excess);
            }
        };
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        if (ownsMaster) {
            failure = Misc.freeBestEffort(failure, master);
        }
        if (ownsSlave) {
            failure = Misc.freeBestEffort(failure, slave);
        }
        Misc.free(state);
        Misc.free(sweep);
        Misc.free(output);
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Begins task {@code task} of the round of {@code join}, a join that {@link #createJoin} made for the execution, once the
     * task before it is over, and returns the number of the range whose rows it takes, or -1 when it takes none.
     * {@code failure}: where the drivers of the join keep the error of a side, or null for a join of one range.
     */
    int begin(long join, int task, @Nullable SpliceInput.SideFailure failure) {
        return begin(join, task, failure, false, false, null, null);
    }

    int begin(
            long join,
            int task,
            @Nullable SpliceInput.SideFailure failure,
            boolean isLeftStore,
            boolean isRightStore,
            @Nullable AsyncQueryErrorState leftRowFailure,
            @Nullable AsyncQueryErrorState rightRowFailure
    ) {
        if (driver == 0) {
            driver = state.open(context);
        }
        state.setBusy(true);
        this.join = join;
        this.failure = failure;
        this.isLeftStore = isLeftStore;
        this.isRightStore = isRightStore;
        this.leftRowFailure = leftRowFailure;
        this.rightRowFailure = rightRowFailure;
        localLeftFailure.clear();
        localRightFailure.clear();
        batch = batchCount = 0;
        if (!isLeftStore && master != null) {
            master.resetStages();
        }
        if (!isRightStore && slave != null) {
            slave.resetStages();
        }
        range = NativeSweepJoins.beginSplice(driver, join, task);
        return range;
    }

    void beginOpen(BatchOpen open) throws SqlException {
        assert master != null && slave != null;
        beginOpenForInput(open, true, true);
        open.then(openDriverSymbolsStep);
    }

    void beginOpenForInput(BatchOpen open, boolean isOpeningMaster, boolean isOpeningSlave) throws SqlException {
        context = open.getExecutionContext();
        circuitBreaker = context.getCircuitBreaker();
        output.open(context.getMemoryTracker(), memory);
        sweep.open(context.getMemoryTracker());
        if (isOpeningMaster && master != null) {
            master.beginOpen(open);
        }
        if (isOpeningSlave && openSlaveStep != null) {
            open.then(openSlaveStep);
        }
    }

    private void openDriverSymbols(BatchOpen ignored) {
        assert master != null && slave != null;
        sweep.openSymbols(master, slave);
    }

    void openSymbols(
            SymbolTableSource leftSymbols,
            @Nullable KeptRecords leftRecs,
            SymbolTableSource rightSymbols,
            @Nullable KeptRecords rightRecs
    ) {
        sweep.openSymbols(leftSymbols, leftRecs, rightSymbols, rightRecs);
    }

    /**
     * A join of the open inputs, which drivers share as {@code ranges} says, see {@link NativeSweepJoins#createSplice}. The
     * caller destroys it.
     */
    long createJoin(long ranges, long allocator) {
        return NativeSweepJoins.createSplice(sweep.getAddress(), allocator, ranges);
    }

    /**
     * The address of the driver, once it began a task.
     */
    long getAddress() {
        return driver;
    }

    long getSweepAddress() {
        return sweep.getAddress();
    }

    void setBatchByteLimit(long bytes) {
        if (ownsMaster && master != null) {
            master.setBatchByteLimit(bytes);
        }
        if (ownsSlave && slave != null) {
            slave.setBatchByteLimit(bytes);
        }
    }

    SymbolTable getSymbolTable(int columnIndex) {
        return sweep.getSymbolTable(columnIndex);
    }

    SymbolTable newSymbolTable(int columnIndex) {
        return sweep.newSymbolTable(columnIndex);
    }

    /**
     * The next rows of the task, or null at its end.
     */
    @Nullable BatchView next() {
        while (batch == batchCount) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            // the rows that are there go out before a read that may wait or fail
            batchCount = NativeSweepJoins.beginSpliceStage(driver, join, 1);
            batch = 0;
            if (batchCount == 0) {
                final int side = NativeSweepJoins.spliceSide(driver);
                if (side < 0) {
                    throwFailure();
                    state.setBusy(false);
                    return null;
                }
                read(side == 1);
            }
        }
        final NativeOutputs rows = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
        NativeSweepJoins.readSplice(driver, join, batch++, rows.getAddress());
        sweep.publish(rows, output);
        return output;
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        leftRowFailure = null;
        rightRowFailure = null;
        if (driver != 0) {
            driver = 0;
            if (memory != null && failure == null && !state.isBusy()) {
                // Drop any references into this execution's Ranges/Tables before releasing the kept driver.
                try {
                    state.renew();
                } catch (Throwable th) {
                    state.setBusy(true);
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            } else if (failure != null) {
                state.setBusy(true);
            }
            state.release();
        }
        failure = sweep.release(failure);
        if (ownsMaster && master != null) {
            failure = master.release(failure);
        }
        if (ownsSlave && slave != null) {
            failure = slave.release(failure);
        }
        localLeftFailure.clear();
        localRightFailure.clear();
        return output.release(failure);
    }

    /**
     * Has the kernel take the next batch of a side of the range, or its end.
     */
    private void read(boolean isRight) {
        if (isRight ? isRightStore : isLeftStore) {
            NativeSweepJoins.pushSpliceFromStore(driver, join, isRight);
            return;
        }
        final BatchPipeline source = isRight ? slave : master;
        assert source != null;
        BatchView input = null;
        boolean isFailed = failure != null && failure.isBefore(isRight, range);
        if (!isFailed) {
            try {
                input = source.next();
            } catch (RuntimeException e) {
                BatchOperator.checkRowError(e);
                if (failure != null) {
                    failure.set(isRight, range, e);
                } else {
                    (isRight ? localRightFailure : localLeftFailure).setError(e);
                }
                isFailed = true;
            }
        }
        if (input == null) {
            NativeSweepJoins.finishSplice(driver, join, isRight, isFailed);
            return;
        }
        NativeSweepJoins.pushSplice(driver, join, isRight, sweep.describeKept(isRight, input, source.retainsNativePages()), sweep.getColumnCount(isRight),
                sweep.getLasting(isRight), input.getRowCount());
    }

    /**
     * Raises the error at which the join is over, if any, now that the last rows before it are out.
     */
    private void throwFailure() {
        final long error = NativeSweepJoins.spliceFailure(driver);
        if (error == 0) {
            return;
        }
        if (NativeExpressions.isServerError(error)) {
            final int failedSide = NativeSweepJoins.spliceFailedSide(driver);
            if (failedSide == 0 || failedSide == 1) {
                final boolean isRight = failedSide == 1;
                final AsyncQueryErrorState storeErr = isRight ? rightRowFailure : leftRowFailure;
                if (storeErr != null && storeErr.hasError()) {
                    storeErr.throwError();
                }
                if (failure != null && failure.hasError(isRight)) {
                    failure.throwError(isRight);
                }
                final AsyncQueryErrorState local = isRight ? localRightFailure : localLeftFailure;
                if (local.hasError()) {
                    local.throwError();
                }
            }
            if (leftRowFailure != null && leftRowFailure.hasError()) {
                leftRowFailure.throwError();
            }
            if (rightRowFailure != null && rightRowFailure.hasError()) {
                rightRowFailure.throwError();
            }
            if (failure != null) {
                if (failure.hasError(false)) {
                    failure.throwError(false);
                }
                if (failure.hasError(true)) {
                    failure.throwError(true);
                }
            }
            if (localLeftFailure.hasError()) {
                localLeftFailure.throwError();
            }
            localRightFailure.throwError();
        }
        throw NativeExpressions.cellError(error);
    }
}
