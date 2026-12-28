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
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.KeptRecords;
import io.questdb.griffin.batch.PipelineSink;
import io.questdb.griffin.batch.SegmentPreparation;
import io.questdb.griffin.batch.SharedOpen;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeWindowJoins;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of the right side of an ASOF, LT, HORIZON or WINDOW JOIN that is no table, collected before the join reads its
 * left side: each driver of the right side keeps the rows it reads, and in the rounds after that the drivers bring the rows
 * of each key together in time order, sorting only those that are not, see {@link io.questdb.griffin.batch.kernel.NativeTimeJoins}. A right side that one
 * driver reads is collected by the consumer. The drivers of the join then read it at once, each with a kernel of its own.
 */
final class TimeBuild implements PipelineSink, SegmentPreparation, SymbolTableSource, QuietCloseable {
    // the last of its rows that can match, or null when the plan proves none
    private final @Nullable PhysicalTimeBuild.Bound bound;
    private final BatchPipeline input;
    private final SharedOpen<BatchOpen> opens = new SharedOpen<>(this::openRows, this::releaseRows);
    private final SharedOpen.Hold<BatchOpen> preparationHold = opens.newHold();
    private final TimeRows rows;
    // the segment whose drivers collect the rows, or null when the consumer does
    private final @Nullable DriverSegment segment;
    private SqlExecutionCircuitBreaker circuitBreaker;
    // the last time that can match in this execution, or the greatest long for any time
    private long lastTime;

    /**
     * Collects the rows of {@code input} in {@code rows}, by the drivers of {@code segment}, or on one thread when that is
     * null, those up to {@code bound}. Takes {@code input} and {@code rows}.
     */
    TimeBuild(BatchPipeline input, @Nullable DriverSegment segment, TimeRows rows, @Nullable PhysicalTimeBuild.Bound bound) {
        this.bound = bound;
        this.input = input;
        this.segment = segment;
        this.rows = rows;
    }

    @Override
    public boolean canOverlap() {
        return segment != null;
    }

    @Override
    public void close() {
        assert !opens.isOpen() : "build closed while a reader holds it";
        final Throwable failure = Misc.freeBestEffort(null, input);
        Misc.free(rows);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        input.collectUnbuiltProducedFilters(out);
    }

    @Override
    public int combine() {
        return rows.combine();
    }

    @Override
    public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        return input.hasUnreadyRuntimeFilter(candidates);
    }

    @Override
    public boolean finish(int driver) {
        rows.finish(driver);
        return true;
    }

    @Override
    public int getBusyDriverCount() {
        return segment != null ? segment.getBusyDriverCount() : 0;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return input.getSymbolTable(columnIndex);
    }

    /**
     * A left row that finds no match goes out too, or the join tells so once it read the left side.
     */
    @Override
    public boolean isPassable() {
        return true;
    }

    @Override
    public boolean isSelfContained() {
        return segment != null && segment.isSelfContained();
    }

    @Override
    public boolean merge(int part, int driver) {
        rows.merge(part, driver);
        return true;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return input.newSymbolTable(columnIndex);
    }

    @Override
    public void open(BatchOpen open) throws SqlException {
        preparationHold.attach(open);
    }

    @Override
    public boolean prepare(Host host) {
        if (bound != null) {
            lastTime = bound.last(host.getDriverMaxTimestamp());
        }
        complete();
        return true;
    }

    /**
     * Collects the rows. It may return with saved state after registering a task wait, and the next call goes on.
     */
    void complete() {
        // the drivers of a segment complete the rows before it ends
        BatchView batch;
        while ((batch = input.next()) != null) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            if (isTooLate(batch)) {
                input.stop();
                break;
            }
            rows.push(0, 0, batch, input);
        }
        if (segment == null) {
            rows.complete(circuitBreaker);
        }
    }

    @Override
    public void push(int driver, int ordinal, BatchView batch) {
        if (isTooLate(batch)) {
            // the rest of this morsel is, too
            segment.stopAfter(ordinal - 1);
        } else {
            rows.push(driver, ordinal, batch, input);
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        return preparationHold.detach(failure);
    }

    @Override
    public void stop() {
        input.stop();
    }

    /**
     * The rows for one more driver of the join.
     */
    Reader newReader() {
        return new Reader();
    }

    /**
     * Whether the rows of {@code batch}, and so all that follow them, are too late to match.
     */
    private boolean isTooLate(BatchView batch) {
        if (lastTime == Long.MAX_VALUE || batch.getRowCount() == 0) {
            return false;
        }
        final long address = batch.getColumn(rows.getRight().metadata().getTimestampIndex()).fixedAddress(0, 3);
        return address != 0 && Unsafe.getLong(address) > lastTime;
    }

    private void openRows(BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        circuitBreaker = executionContext.getCircuitBreaker();
        lastTime = Long.MAX_VALUE;
        BatchOpen.openInPlace(input, open);
        if (segment != null) {
            segment.deliverLocally(this);
        }
        rows.open(executionContext, segment != null ? segment.getActiveDriverCount() : 1);
        rows.begin(Math.max(input.rowBound(), 0));
    }

    private @Nullable Throwable releaseRows(@Nullable Throwable failure) {
        // the drivers of the segment stop first
        return rows.release(input.release(failure));
    }

    /**
     * The rows as one driver of the join reads them, which holds the build open while it is open itself.
     */
    final class Reader implements TimeSlave, WindowSlave {
        private final SharedOpen.Hold<BatchOpen> hold = opens.newHold();

        private Reader() {
        }

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(release(null));
        }

        /**
         * The build has the rows of every window.
         */
        @Override
        public int begin(long driver, long columns, int columnCount, int rowCount) {
            NativeWindowJoins.begin(driver, getRows(), columns, columnCount, rowCount);
            return rowCount;
        }

        @Override
        public @Nullable KeptRecords getRecords() {
            return rows.getRecords();
        }

        /**
         * The rows once the build is complete. Raises the error of a row without a time.
         */
        @Override
        public long getRows() {
            return rows.get();
        }

        @Override
        public long getSpec() {
            return rows.getSpec();
        }

        @Override
        public SymbolTableSource getSymbols() {
            return TimeBuild.this;
        }

        @Override
        public WindowJoinSpec getWindow() {
            return rows.getWindow();
        }

        @Override
        public boolean isSmall() {
            return BatchRuntime.isSmall(input.rowBound());
        }

        @Override
        public void open(BatchOpen open) throws SqlException {
            hold.attach(open);
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            return hold.detach(failure);
        }
    }
}
