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
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptDriver;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.batch.kernel.NativeSweepJoins;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * MARKOUT JOIN by the kernel of {@link NativeSweepJoins}: each master row with each offset of the slave, in the order of
 * the timestamp plus the offset.
 */
final class BatchMarkoutJoin implements BatchOperator {
    // the join reads its offsets before its master, and ends without one
    static final BatchTraits TRAITS = BatchTraits.BLOCKING.secondInput().earlyEnd();
    private final KeptDriver driverState;
    private final KeptDriver joinState;
    private final @Nullable ExecutionMemory memory;
    private final BatchOpen.Step openSymbolsStep = this::openSymbols;
    private final BatchPipeline slave;
    private final NativeSweep sweep;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private long driver;
    private boolean hasInput;
    private boolean hasOffsets;
    private boolean hasTask;
    private SymbolTableSource input;
    private boolean isInputDone;
    private boolean isSlaveRead;
    private long join;
    // the next task of the stage, and their number
    private int task;
    private int taskCount;

    /**
     * Takes {@code slave} and {@code sweep}. {@code memory}: that of the driver when native state stays across
     * executions, or null.
     */
    BatchMarkoutJoin(BatchPipeline slave, NativeSweep sweep, @Nullable ExecutionMemory memory) {
        this.slave = slave;
        this.sweep = sweep;
        this.memory = memory;
        this.joinState = new KeptDriver(memory) {
            @Override
            public long create(long allocator) {
                return NativeSweepJoins.createMarkout(sweep.getAddress(), allocator);
            }

            @Override
            public void destroy(long address) {
                NativeSweepJoins.destroyMarkout(address);
            }

            @Override
            public void renew(long address, long excess) {
                NativeSweepJoins.renewMarkout(address, excess);
            }
        };
        this.driverState = new KeptDriver(memory) {
            @Override
            public long create(long allocator) {
                return NativeSweepJoins.createMarkoutDriver(allocator);
            }

            @Override
            public void destroy(long address) {
                NativeSweepJoins.destroyMarkoutDriver(address);
            }

            @Override
            public void renew(long address, long excess) {
                NativeSweepJoins.renewMarkoutDriver(address, excess);
            }
        };
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        this.input = input;
        circuitBreaker = executionContext.getCircuitBreaker();
        sweep.open(executionContext.getMemoryTracker());
        join = joinState.open(executionContext);
        driver = driverState.open(executionContext);
        hasInput = false;
        hasOffsets = false;
        hasTask = false;
        isInputDone = false;
        isSlaveRead = false;
        task = taskCount = 0;
        slave.beginOpen(open);
        open.then(openSymbolsStep);
    }

    @Override
    public void close() {
        final Throwable failure = Misc.freeBestEffort(release(null), slave);
        Misc.free(driverState);
        Misc.free(joinState);
        Misc.free(sweep);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (!hasInput) {
            joinState.setBusy(true);
            isInputDone = !NativeSweepJoins.pushMarkout(join, sweep.describeKept(false, input, false), sweep.getColumnCount(false),
                    sweep.getLasting(false), input.getRowCount());
            joinState.setBusy(false);
            hasInput = true;
        }
        if (emit(output)) {
            return Progress.HAVE_MORE_OUTPUT;
        }
        hasInput = false;
        return isInputDone ? Progress.INPUT_DONE : Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        if (!isInputDone) {
            joinState.setBusy(true);
            NativeSweepJoins.finishMarkout(join);
            joinState.setBusy(false);
            isInputDone = true;
        }
        if (emit(output)) {
            return Progress.HAVE_MORE_OUTPUT;
        }
        final long failure = NativeSweepJoins.markoutFailure(join);
        if (failure != 0) {
            throw NativeExpressions.cellError(failure);
        }
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return sweep.getOutputColumnCount();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return sweep.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return sweep.newSymbolTable(columnIndex);
    }

    @Override
    public boolean prepareInput() {
        if (!isSlaveRead) {
            final long reportedSize = slave.reportedSize();
            if (reportedSize > Integer.MAX_VALUE) {
                throw CairoException.critical(-1)
                        .put("markout horizon offset count too large [offsetCount=").put(reportedSize)
                        .put(", maxCount=").put(Integer.MAX_VALUE)
                        .put(']');
            }
        }
        while (!isSlaveRead) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            final BatchView input = slave.next();
            if (input != null) {
                final int rows = input.getRowCount();
                joinState.setBusy(true);
                final boolean isEnded = NativeSweepJoins.pushMarkoutOffsets(join, sweep.describeKept(true, input, slave.retainsNativePages()),
                        sweep.getColumnCount(true), sweep.getLasting(true), rows);
                joinState.setBusy(false);
                if (isEnded) {
                    isSlaveRead = true;
                    isInputDone = true;
                    return false;
                }
                hasOffsets |= rows > 0;
            } else {
                isSlaveRead = true;
            }
        }
        return hasOffsets;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        input = null;
        if (driver != 0) {
            final long address = driver;
            driver = 0;
            if (memory != null && failure == null && !driverState.isBusy()) {
                try {
                    NativeSweepJoins.renewMarkoutDriver(address, 0);
                } catch (Throwable th) {
                    driverState.setBusy(true);
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            } else if (failure != null) {
                driverState.setBusy(true);
            }
            driverState.release();
        }
        if (join != 0) {
            final long address = join;
            join = 0;
            if (memory != null && failure == null && !joinState.isBusy()) {
                try {
                    NativeSweepJoins.renewMarkout(address, 0);
                } catch (Throwable th) {
                    joinState.setBusy(true);
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            } else if (failure != null) {
                joinState.setBusy(true);
            }
            joinState.release();
        }
        return slave.release(sweep.release(failure));
    }

    @Override
    public long reportedSize(long masterSize) {
        final long slaveSize = slave.reportedSize();
        return masterSize >= 0 && slaveSize >= 0 && (slaveSize == 0 || masterSize <= Long.MAX_VALUE / slaveSize) ? masterSize * slaveSize : -1;
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }

    /**
     * Writes the next rows that do not wait for a later master row, and returns whether there are any.
     */
    private boolean emit(BatchView output) {
        while (true) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            if (hasTask) {
                final NativeOutputs rows = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
                driverState.setBusy(true);
                final int progress = NativeSweepJoins.nextMarkout(driver, join, rows.getAddress());
                driverState.setBusy(false);
                if (progress == NativeRowBatch.PROGRESS_HAS_OUTPUT) {
                    sweep.publish(rows, output);
                    return true;
                }
                hasTask = false;
            }
            if (task == taskCount) {
                joinState.setBusy(true);
                taskCount = NativeSweepJoins.beginMarkoutStage(join, 1);
                joinState.setBusy(false);
                task = 0;
                if (taskCount == 0) {
                    output.setRowCount(0);
                    return false;
                }
            }
            driverState.setBusy(true);
            NativeSweepJoins.beginMarkout(driver, join, task++);
            driverState.setBusy(false);
            hasTask = true;
        }
    }

    private void openSymbols(BatchOpen ignored) {
        sweep.openSymbols(input, slave);
    }
}
