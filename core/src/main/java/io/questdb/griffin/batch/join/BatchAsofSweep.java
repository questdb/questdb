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
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.batch.kernel.NativeSweepJoins;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.nullSlaveTimestamp;

/**
 * ASOF or LT JOIN of two inputs in ascending timestamp order on one thread, master columns first: it reads the slave as far
 * as the master needs, and keeps the latest row of each key alone.
 */
final class BatchAsofSweep implements BatchSource {
    private final AsofSide asof;
    private final boolean isSlaveObserved;
    private final BatchPipeline master;
    // the columns of the master that the join puts out
    private final IntList masterColumns;
    private final BatchOpen.Step openSlaveStep;
    private final BatchOpen.Step openSymbolsStep;
    private final BatchView output;
    private final BatchPipeline slave;
    private final NativeSweep sweep;
    // the master batch, the first row that the join did not return, and whether the join has the rows from there on
    private @Nullable BatchView batch;
    private SqlExecutionCircuitBreaker circuitBreaker;
    // the error of the master row behind the last output, or 0
    private long failure;
    private boolean isBegun;
    private long join;
    private int row;

    /**
     * Takes the inputs and {@code sweep}. {@code masterColumns}: those of the master that the join puts out.
     */
    BatchAsofSweep(BatchPipeline master, BatchPipeline slave, NativeSweep sweep, AsofSide asof, IntList masterColumns,
                   boolean isSlaveObserved) {
        this.master = master;
        this.slave = slave;
        this.sweep = sweep;
        this.asof = asof;
        this.masterColumns = masterColumns;
        this.isSlaveObserved = isSlaveObserved;
        this.openSlaveStep = slave::beginOpen;
        this.openSymbolsStep = _ -> sweep.openSymbols(master, slave);
        this.output = BatchView.ofBatches(sweep.getOutputColumnCount());
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        circuitBreaker = executionContext.getCircuitBreaker();
        output.open(executionContext.getMemoryTracker());
        sweep.open(executionContext.getMemoryTracker());
        try (AsofSide.Description description = asof.describe()) {
            join = NativeSweepJoins.createAsof(sweep.getAddress(),
                    Unsafe.getNativeAllocator(MemoryTag.NATIVE_JOIN_MAP, executionContext.getMemoryTracker()), description.address);
        }
        batch = null;
        failure = 0;
        master.beginOpen(open);
        open.then(openSlaveStep);
        open.then(openSymbolsStep);
    }

    @Override
    public long calculateSize() {
        return master.calculateSize();
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, master);
        failure = Misc.freeBestEffort(failure, slave);
        Misc.free(sweep);
        Misc.free(output);
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * A master row joins one output row, so the master takes the rows the consumer still reads.
     */
    @Override
    public void demand(long rows, long enoughRows) {
        master.demand(rows, enoughRows);
    }

    @Override
    public void finishRead() {
        master.finishRead();
        slave.finishRead();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return sweep.getSymbolTable(columnIndex);
    }

    /**
     * Upper bound on rows of the open master pipeline, or -1 when unknown.
     */
    long getMasterRowBound() {
        return master.rowBound();
    }

    /**
     * Upper bound on rows of the open slave pipeline, or -1 when unknown.
     */
    long getSlaveRowBound() {
        return slave.rowBound();
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return sweep.newSymbolTable(columnIndex);
    }

    @Override
    public @Nullable BatchView next() {
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        if (failure != 0) {
            throw NativeExpressions.cellError(failure);
        }
        if (batch == null) {
            batch = master.next();
            if (batch == null) {
                slave.stop();
                return null;
            }
            row = 0;
            isBegun = false;
        }
        if (!isBegun) {
            NativeSweepJoins.beginAsof(join, sweep.describeLeft(batch, row), sweep.getColumnCount(false), batch.getRowCount() - row);
            isBegun = true;
        }
        final NativeOutputs rows = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
        while (NativeSweepJoins.nextAsof(join, rows.getAddress()) == NativeRowBatch.PROGRESS_NEEDS_INPUT) {
            if (NativeSweepJoins.matchedAsof(join) > 0) {
                // the rows that are there go out before a read that may wait or fail
                NativeSweepJoins.cutAsof(join, rows.getAddress());
                break;
            }
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            readSlave();
        }
        final int rowCount = NativeRowBatch.rowCount(rows.getAddress());
        failure = NativeRowBatch.failure(rows.getAddress());
        if (failure != 0 && rowCount == 0) {
            throw NativeExpressions.cellError(failure);
        }
        for (int i = 0, n = masterColumns.size(); i < n; i++) {
            output.getColumn(i).copyFrom(batch.getColumn(masterColumns.getQuick(i)), row);
        }
        sweep.publishRight(rows, sweep.getColumnCount(false), output);
        sweep.remapRightWrappedKeys(batch, row, output, rowCount);
        row += rowCount;
        isBegun = false;
        if (row == batch.getRowCount()) {
            // the output reads its columns until the next call
            batch = null;
        }
        return output;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (join != 0) {
            NativeSweepJoins.destroyAsof(join);
            join = 0;
        }
        batch = null;
        failure = sweep.release(failure);
        failure = master.release(failure);
        failure = slave.release(failure);
        return output.release(failure);
    }

    @Override
    public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        master.collectUnbuiltProducedFilters(out);
        slave.collectUnbuiltProducedFilters(out);
    }

    @Override
    public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        return master.hasUnreadyRuntimeFilter(candidates) || slave.hasUnreadyRuntimeFilter(candidates);
    }

    @Override
    public long preDynamicFilterReportedSize() {
        return master.preDynamicFilterReportedSize();
    }

    @Override
    public long reportedSize() {
        return master.reportedSize();
    }

    @Override
    public void setOutputRetained(boolean retained) {
        master.setOutputRetained(retained);
    }

    @Override
    public void stop() {
        master.stop();
        slave.stop();
    }

    private void readSlave() {
        if (isSlaveObserved) {
            slave.demand(1, 1);
        }
        final BatchView input = slave.next();
        if (input == null) {
            NativeSweepJoins.finishAsof(join);
            return;
        }
        NativeSweepJoins.pushAsof(join, sweep.describeKept(true, input, slave.retainsNativePages()), sweep.getColumnCount(true),
                sweep.getLasting(true), input.getRowCount());
        if (NativeSweepJoins.hasNullTime(join)) {
            throw nullSlaveTimestamp();
        }
    }
}
