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
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeColumns;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.batch.kernel.NativeTimeJoins;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * HORIZON JOIN of a driver's rows by a kernel of {@link NativeTimeJoins}: a row for each master row and offset, in the order
 * of the master rows and, for each, of the offsets. It has the columns of the master row, the offset, the time it leads to,
 * and the columns of the latest row of each slave at that time.
 */
final class BatchHorizonJoin implements BatchOperator {
    static final BatchTraits TRAITS = BatchTraits.expandingRows().secondInput().demandTransparent();
    private final NativeBatch master;
    private final int masterColumnCount;
    private final int offsetCount;
    // the tables that the driver searches, by slave, null for one that a build collected
    private final ObjList<FrameReader> readers;
    private final ObjList<TimeSlave> slaves;
    // the columns of each slave in the output
    private final KeptDriver state;
    private final ObjList<JoinedColumns> symbols;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private long driver;
    private SymbolTableSource input;
    // whether the driver has a batch that it did not finish
    private boolean isBegun;
    private @Nullable PlanAnalysis metrics;
    private long reportedRowsRead;
    // the descriptions of the slaves of the execution, whose memory stays
    private long sides;
    private @Nullable SharedSpec spec;

    /**
     * The join of rows of {@code master} with {@code slaves}, of which it puts out {@code symbols}, after the first
     * {@code masterColumnCount} columns of the master. {@code spec}: shared native specification for this execution.
     * {@code memory}: that of the driver, whose state and descriptions stay for the next execution then, or null. Takes
     * {@code slaves} and a retained reference to {@code spec}, unless it fails.
     */
    BatchHorizonJoin(RecordMetadata master, int masterColumnCount, LongList offsets, ObjList<TimeSlave> slaves,
                     ObjList<JoinedColumns> symbols, SharedSpec spec, @Nullable ExecutionMemory memory) {
        this.masterColumnCount = masterColumnCount;
        this.offsetCount = offsets.size();
        this.slaves = slaves;
        this.symbols = symbols;
        this.spec = spec;
        this.readers = new ObjList<>(slaves.size());
        for (int i = 0, n = slaves.size(); i < n; i++) {
            readers.add(slaves.getQuick(i) instanceof FrameReader reader ? reader : null);
        }
        this.master = new NativeBatch(master, memory);
        this.state = new KeptDriver(memory) {
            @Override
            public long create(long allocator) {
                return NativeTimeJoins.createHorizon(spec.get(), allocator);
            }

            @Override
            public void destroy(long address) {
                NativeTimeJoins.destroyHorizon(address);
            }

            @Override
            public void renew(long address, long excess) {
                NativeTimeJoins.renewHorizon(address, excess);
            }
        };
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        final MemoryTracker tracker = executionContext.getMemoryTracker();
        this.input = input;
        circuitBreaker = executionContext.getCircuitBreaker();
        metrics = PlanAnalysis.metricsOf(executionContext);
        reportedRowsRead = 0;
        isBegun = false;
        master.open(tracker);
        for (int i = 0, n = slaves.size(); i < n; i++) {
            final TimeSlave slave = slaves.getQuick(i);
            slave.open(open);
            symbols.getQuick(i).open(slave.getSymbols(), slave.getRecords());
        }
        if (sides == 0 && slaves.size() > 0) {
            sides = Unsafe.malloc((long) slaves.size() * NativeTimeJoins.SIDE_SIZE, MemoryTag.NATIVE_DEFAULT);
        }
        driver = state.open(executionContext);
    }

    @Override
    public void close() {
        final Throwable failure = release(null);
        Misc.free(state);
        Misc.free(master);
        sides = Unsafe.free(sides, (long) slaves.size() * NativeTimeJoins.SIDE_SIZE, MemoryTag.NATIVE_DEFAULT);
        spec = Misc.free(spec);
        CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(failure, slaves));
    }

    @Override
    public long demand(long outputRows) {
        if (outputRows == Long.MAX_VALUE || offsetCount <= 0) {
            return Long.MAX_VALUE;
        }
        return outputRows <= 0 ? 0 : (outputRows - 1) / offsetCount + 1;
    }

    @Override
    public long enoughRows(long outputRows) {
        return demand(outputRows);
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
                NativeTimeJoins.closeHorizonFrames(driver);
            }
            return join(batch, output);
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
        int count = masterColumnCount + HorizonJoinPlan.HORIZON_COLUMN_COUNT;
        for (int i = 0, n = symbols.size(); i < n; i++) {
            count += symbols.getQuick(i).getColumnCount();
        }
        return count;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return columnIndex < masterColumnCount ? input.getSymbolTable(columnIndex) : slaveSymbols(columnIndex, false);
    }

    @Override
    public boolean hasCostlyRows() {
        return offsetCount > 1;
    }

    @Override
    public int morselWorkFactor() {
        return Math.max(1, offsetCount);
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
        return columnIndex < masterColumnCount ? input.newSymbolTable(columnIndex) : slaveSymbols(columnIndex, true);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        reportRowsRead();
        metrics = null;
        reportedRowsRead = 0;
        driver = 0;
        state.release();
        for (int i = 0, n = slaves.size(); i < n; i++) {
            failure = slaves.getQuick(i).release(symbols.getQuick(i).release(failure));
        }
        input = null;
        return master.release(failure);
    }

    @Override
    public long reportedSize(long inputSize) {
        return inputSize >= 0 && inputSize <= Long.MAX_VALUE / offsetCount ? inputSize * offsetCount : -1;
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }

    static long createSpec(RecordMetadata master, LongList offsets, ObjList<TimeSlave> slaves, int[] checkColumns) {
        final int slaveCount = slaves.size();
        final int offsetCount = offsets.size();
        final long sidesOffset = NativeTimeJoins.HORIZON_SIZE + (long) offsetCount * Long.BYTES;
        final long size = sidesOffset + (long) slaveCount * NativeTimeJoins.SIDE_SIZE;
        final long address = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
        try {
            for (int i = 0; i < offsetCount; i++) {
                Unsafe.putLong(address + NativeTimeJoins.HORIZON_SIZE + (long) i * Long.BYTES, offsets.getQuick(i));
            }
            for (int i = 0; i < slaveCount; i++) {
                final TimeSlave slave = slaves.getQuick(i);
                putSide(address + sidesOffset + (long) i * NativeTimeJoins.SIDE_SIZE, slave.getSpec(), slave, checkColumns[i]);
            }
            Unsafe.putLong(address + NativeTimeJoins.HORIZON_OFFSETS_OFFSET, address + NativeTimeJoins.HORIZON_SIZE);
            Unsafe.putLong(address + NativeTimeJoins.HORIZON_OFFSET_COUNT_OFFSET, offsetCount);
            Unsafe.putLong(address + NativeTimeJoins.HORIZON_SIDES_OFFSET, address + sidesOffset);
            Unsafe.putLong(address + NativeTimeJoins.HORIZON_SIDE_COUNT_OFFSET, slaveCount);
            NativeColumns.putValueColumn(address + NativeTimeJoins.HORIZON_TIME_OFFSET, master, master.getTimestampIndex());
            return NativeTimeJoins.createHorizonSpec(address, Unsafe.getNativeAllocator(MemoryTag.NATIVE_QUERY_PROGRAM));
        } finally {
            Unsafe.free(address, size, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static void putSide(long address, long side, TimeSlave slave, int checkColumn) {
        Unsafe.putLong(address + NativeTimeJoins.SIDE_ADDRESS_OFFSET, side);
        Unsafe.putInt(address + NativeTimeJoins.SIDE_IS_TABLE_OFFSET, slave instanceof FrameReader ? 1 : 0);
        Unsafe.putInt(address + NativeTimeJoins.SIDE_CHECK_OFFSET, checkColumn);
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
            final long read = NativeTimeJoins.horizonRowsRead(driver);
            if (read > reportedRowsRead) {
                metrics.addMetric(PlanAnalysis.Metric.SEARCHED_ROWS, read - reportedRowsRead);
                reportedRowsRead = read;
            }
        }
    }

    /**
     * Reference-counted native {@code HorizonSpec} shared by all drivers of one execution.
     */
    static final class SharedSpec implements QuietCloseable {
        private final AtomicInteger refs = new AtomicInteger();
        private long address;

        SharedSpec(long address) {
            this.address = address;
        }

        @Override
        public void close() {
            final int remaining = refs.decrementAndGet();
            assert remaining >= 0 : "SharedSpec closed more times than retained";
            if (remaining == 0) {
                final long spec = address;
                address = 0;
                if (spec != 0) {
                    NativeTimeJoins.destroyHorizonSpec(spec);
                }
            }
        }

        long get() {
            return address;
        }

        void retain() {
            refs.incrementAndGet();
        }
    }

    /**
     * Goes on with {@code batch}: a batch of its output, or none at its end. A wait keeps what was done.
     */
    private Progress join(BatchView batch, BatchView output) {
        final int slaveCount = slaves.size();
        if (!isBegun) {
            state.setBusy(true);
            for (int i = 0; i < slaveCount; i++) {
                putSide(sides + (long) i * NativeTimeJoins.SIDE_SIZE, slaves.getQuick(i).getRows(), slaves.getQuick(i), -1);
            }
            NativeTimeJoins.beginHorizon(driver, sides, slaveCount, master.describe(batch, 0), master.getColumnCount(), batch.getRowCount());
            isBegun = true;
        }
        final NativeOutputs rows = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
        final long address = rows.getAddress();
        while (true) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            switch (NativeTimeJoins.nextHorizon(driver, sides, slaveCount, address)) {
                case NativeRowBatch.PROGRESS_NEEDS_INPUT -> {
                    final int side = NativeTimeJoins.horizonSide(driver);
                    if (side < 0) {
                        isBegun = false;
                        state.setBusy(false);
                        output.setRowCount(0);
                        return Progress.NEED_INPUT;
                    }
                    final FrameReader reader = readers.getQuick(side);
                    NativeTimeJoins.openHorizonFrame(driver, reader.getRows(), reader.openFrame((int) NativeTimeJoins.horizonFrame(driver)));
                }
                case NativeRowBatch.PROGRESS_EVALUATE ->
                        NativeTimeJoins.resolveHorizon(driver, readers.getQuick(NativeTimeJoins.horizonSide(driver)).evaluate(rows));
                case NativeRowBatch.PROGRESS_FAILED ->
                        throw NativeExpressions.cellError(NativeRowBatch.failure(address));
                default -> {
                    publish(batch, rows, output);
                    return Progress.HAVE_MORE_OUTPUT;
                }
            }
        }
    }

    private void publish(BatchView batch, NativeOutputs rows, BatchView output) {
        final long address = rows.getAddress();
        for (int i = 0; i < masterColumnCount; i++) {
            output.getColumn(i).ofPicked(batch.getColumn(i), batch.getRowCount(), NativeRowBatch.column(address, i), rows.allocation);
        }
        int column = master.getColumnCount();
        int outputColumn = masterColumnCount;
        for (int i = 0; i < HorizonJoinPlan.HORIZON_COLUMN_COUNT; i++) {
            output.getColumn(outputColumn++).ofDescriptor(NativeRowBatch.column(address, column++), rows.allocation, null);
        }
        for (int i = 0, n = slaves.size(); i < n; i++) {
            final JoinedColumns slave = symbols.getQuick(i);
            slave.publish(rows, column, output, outputColumn);
            column += slave.getColumnCount();
            outputColumn += slave.getColumnCount();
        }
        output.setRowCount(NativeRowBatch.rowCount(address));
    }

    /**
     * The symbol table of the column of a slave at {@code columnIndex} of the output, one of its own when {@code isNew}.
     */
    private SymbolTable slaveSymbols(int columnIndex, boolean isNew) {
        int column = columnIndex - masterColumnCount - HorizonJoinPlan.HORIZON_COLUMN_COUNT;
        int slave = 0;
        for (int count; column >= (count = symbols.getQuick(slave).getColumnCount()); slave++) {
            column -= count;
        }
        return isNew ? symbols.getQuick(slave).newSymbolTable(column) : symbols.getQuick(slave).getSymbolTable(column);
    }
}
