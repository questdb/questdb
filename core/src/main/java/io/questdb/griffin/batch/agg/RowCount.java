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

package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.PipelineSink;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The count of all rows, the only aggregate of its GROUP BY, which has no key, see {@link GroupSpec#isRowCount}. The
 * batches tell their numbers of rows, so nothing reads a value or keeps a state of the Rust engine for them, and an input
 * that tells the number of its rows is not read at all.
 */
final class RowCount implements BatchOperator {
    static final BatchTraits TRAITS = BatchTraits.BLOCKING.earlyEnd();
    private final int columnCount;
    private final Counts counts = new Counts();
    private final @Nullable HashGroups groups;
    private final @Nullable DriverSegment segment;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private boolean isFinished;
    private boolean isInputNeeded;
    // the count that the output reads
    private final KeptBlock result;
    private @Nullable MemoryTracker tracker;

    /**
     * {@code columnCount}: the calls, each of which gives the count. {@code segment}: the segment whose drivers count
     * their rows, or null.
     */
    RowCount(int columnCount, @Nullable DriverSegment segment, @Nullable ExecutionMemory memory) {
        this(columnCount, segment, null, memory);
    }

    /**
     * {@code groups}: count-only groups whose merged group count supplies the result, or null to count input rows.
     */
    RowCount(int columnCount, @Nullable DriverSegment segment, @Nullable HashGroups groups, @Nullable ExecutionMemory memory) {
        this.columnCount = columnCount;
        this.segment = segment;
        this.groups = groups;
        this.result = new KeptBlock(memory);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        circuitBreaker = open.getExecutionContext().getCircuitBreaker();
        tracker = open.getExecutionContext().getMemoryTracker();
        isFinished = false;
        if (groups != null) {
            isInputNeeded = true;
            if (segment != null) {
                groups.open(open, segment.getActiveDriverCount(), segment.retainsNativePages(), segment.rowBound());
                segment.deliverLocally(groups);
            } else {
                groups.open(open, 1, open.retainsInputPages(), inputSize);
            }
            return;
        }
        counts.open(PlanAnalysis.of(open.getExecutionContext()), segment != null ? segment.getActiveDriverCount() : 1);
        isInputNeeded = segment != null || inputSize < 0;
        if (segment != null) {
            segment.deliverLocally(counts);
        } else if (!isInputNeeded) {
            counts.add(0, inputSize);
        }
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(release(null));
        result.destroy();
        Misc.free(groups);
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        assert segment == null : "the drivers of a segment count its rows";
        if (groups != null) {
            groups.push(0, 0, input);
        } else {
            counts.add(0, input.getRowCount());
        }
        output.setRowCount(0);
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        output.setRowCount(isFinished ? 0 : 1);
        if (!isFinished) {
            isFinished = true;
            final long total;
            if (groups != null) {
                if (segment == null) {
                    groups.complete(circuitBreaker);
                }
                total = groups.getGroupCount();
            } else {
                total = counts.sum();
            }
            final long address = result.get(Long.BYTES, tracker);
            Unsafe.putLong(address, total);
            for (int i = 0; i < columnCount; i++) {
                final ColumnView column = output.getColumn(i);
                column.of(ColumnView.LAYOUT_FIXED, address, Long.BYTES, 0, 0, null);
                column.markLasting();
                column.mapIdentity(0);
            }
            output.clearRowIds();
        }
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return columnCount;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return null;
    }

    @Override
    public boolean isDirectCount() {
        return isInputSizeCalculated() && columnCount == 1;
    }

    @Override
    public boolean isInputSizeCalculated() {
        return segment == null && groups == null;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return null;
    }

    @Override
    public boolean prepareInput() {
        return isInputNeeded;
    }

    @Override
    public boolean readsLongBatches() {
        return true;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        result.release();
        tracker = null;
        if (segment != null) {
            failure = segment.release(failure);
        }
        return groups != null ? groups.release(failure) : failure;
    }

    @Override
    public long reportedSize(long inputSize) {
        return 1;
    }

    @Override
    public long rowBound(long inputBound) {
        return 1;
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }

    /**
     * What counts the rows, one number for each driver.
     */
    Counts getCounts() {
        return counts;
    }

    /**
     * The rows that each driver counted.
     */
    static final class Counts implements PipelineSink {
        // the drivers write their numbers to cache lines of their own
        private static final int STRIDE = 128 / Long.BYTES;
        private final LongList rows = new LongList();
        // what the execution measures as EXPLAIN ANALYZE runs it, or null
        private @Nullable PlanAnalysis analysis;

        @Override
        public boolean finish(int driver) {
            if (analysis != null) {
                analysis.addRows(this, rows.getQuick(driver * STRIDE) > 0 ? 1 : 0);
            }
            return true;
        }

        @Override
        public void push(int driver, int ordinal, BatchView batch) {
            add(driver, batch.getRowCount());
        }

        @Override
        public boolean readsLongBatches() {
            return true;
        }

        @Override
        public boolean readsNoColumns() {
            return true;
        }

        private void add(int driver, long count) {
            rows.setQuick(driver * STRIDE, rows.getQuick(driver * STRIDE) + count);
        }

        private void open(@Nullable PlanAnalysis analysis, int driverCount) {
            this.analysis = analysis;
            rows.setAll(driverCount * STRIDE, 0);
        }

        private long sum() {
            long sum = 0;
            for (int i = 0, n = rows.size(); i < n; i += STRIDE) {
                sum += rows.getQuick(i);
            }
            return sum;
        }
    }
}
