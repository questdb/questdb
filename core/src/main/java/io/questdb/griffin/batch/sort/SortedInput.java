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

package io.questdb.griffin.batch.sort;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferPool;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.DriverSource;
import io.questdb.griffin.batch.ExchangeEvidence;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.SegmentPreparation;
import io.questdb.griffin.batch.SegmentSymbols;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of an ORDER BY as the input of the segment above it: a morsel is a slice of the order, see
 * {@link SortedRows}, which the driver that claims it reads in batches. The drivers that collect and order the rows run
 * to their end before those of the segment above start, see {@link #prepare}. The input owns their segment.
 */
final class SortedInput implements SegmentInput {
    private final int columnCount;
    private final BatchOpen.Step openRowsStep = this::openRows;
    private final SortedRows rows;
    private final DriverSegment segment;
    // what the execution measures as EXPLAIN ANALYZE runs it, or null
    private @Nullable PlanAnalysis analysis;
    private int driverCount = 1;
    private boolean isSolo;
    private int morselRows = BatchRuntime.BATCH_ROW_COUNT;
    private long nextRow;
    private int preparedMorselRows = Integer.MAX_VALUE;

    /**
     * Takes {@code segment}, whose drivers push their rows, of {@code columnCount} columns, into {@code rows}, and
     * {@code rows}.
     */
    SortedInput(DriverSegment segment, SortedRows rows, int columnCount) {
        this.segment = segment;
        this.rows = rows;
        this.columnCount = columnCount;
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        analysis = PlanAnalysis.of(open.getExecutionContext());
        isSolo = false;
        nextRow = 0;
        preparedMorselRows = Integer.MAX_VALUE;
        segment.beginOpen(open);
        open.then(openRowsStep);
    }

    private void openRows(BatchOpen open) throws SqlException {
        segment.deliverLocally(rows);
        rows.beginOpen(segment, segment.rowBound(), this, open);
    }

    @Override
    public long calculateSize() {
        return rows.isLimited() ? -1 : segment.calculateSize();
    }

    @Override
    public boolean canOverlap() {
        return true;
    }

    @Override
    public void collectUnbuiltProducedFilters(io.questdb.std.ObjList<RuntimeFilter> out) {
        segment.collectUnbuiltProducedFilters(out);
    }

    @Override
    public boolean hasUnreadyRuntimeFilter(io.questdb.std.ObjList<RuntimeFilter> candidates) {
        return segment.hasUnreadyRuntimeFilter(candidates);
    }

    @Override
    public void close() {
        // the segment owns the rows of the scan that the order refers to
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(null, rows), segment));
    }

    @Override
    public int morselRowLimit(int phase) {
        return preparedMorselRows;
    }

    @Override
    public int sizeMorsels(int morselRows, int driverCount) {
        this.morselRows = morselRows;
        this.driverCount = driverCount;
        preparedMorselRows = Integer.MAX_VALUE;
        return SegmentInput.morselRows(rowBound(), morselRows, driverCount, false);
    }

    @Override
    public int getBusyDriverCount() {
        return segment.getBusyDriverCount();
    }

    @Override
    public boolean isSelfContained() {
        return segment.isSelfContained();
    }

    @Override
    public boolean isSolo(int phase) {
        return isSolo;
    }

    @Override
    public boolean needsPreparation(int phase) {
        return true;
    }

    @Override
    public DriverSource newDriverSource(int driver) {
        return new Reader(driver == 0);
    }

    /**
     * Runs the drivers of the sort until the order is complete, unless the LIMIT keeps no row. The consumer reads the
     * rows of a single batch itself, and all rows when the sort left no memory for more readers.
     */
    @Override
    public int prepare(int phase, SegmentPreparation.Host host) {
        if (rows.needsInput()) {
            final BatchView batch = segment.next();
            assert batch == null : "the drivers of a sort produced rows";
            if (analysis != null) {
                analysis.addRows(segment, rows.getHeldRowCount());
            }
        }
        final long rowCount = rows.getRowCount();
        if (rowCount == 0) {
            return phase + 1;
        }
        if (!rows.hasRoomFor(host.getActiveDriverCount())) {
            isSolo = true;
            host.useOneDriver();
            preparedMorselRows = morselRows;
        } else if (BatchRuntime.isSmall(rowCount)) {
            host.useOwner();
            preparedMorselRows = morselRows;
        } else {
            preparedMorselRows = SegmentInput.morselRows(rowCount, morselRows, Math.min(driverCount, host.getActiveDriverCount()), false);
        }
        return phase;
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        // the execution reads that of the segment, which opened with it
        rows.readEvidence(sink);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        // the drivers stop before their rows go
        return rows.release(segment.release(failure));
    }

    @Override
    public long reportedSize() {
        return rows.isLimited() ? -1 : segment.reportedSize();
    }

    @Override
    public long rowBound() {
        return rows.getRowBound(segment.rowBound());
    }

    @Override
    public void stop() {
        segment.stop();
    }

    /**
     * The source of one driver, which reads the slice of the order it claimed last.
     */
    private final class Reader implements DriverSource {
        // the buffers of the batches, which the batches the driver publishes hold
        private final BufferPool pool = new BufferPool();
        private final BatchView output = new BatchView(columnCount, BatchRuntime.BATCH_ROW_COUNT, pool);
        private final SortedRows.Reader reader;
        private final SegmentSymbols symbols = new SegmentSymbols(segment);
        private long hi;
        private long lo;

        private Reader(boolean isKept) {
            this.reader = rows.newReader(isKept);
        }

        @Override
        public void addDecodeEvidence(ExchangeEvidence sink) {
            sink.addEmittedBatch(reader.getPeakBytes());
        }

        @Override
        public void beginOpen(BatchOpen open) {
            final SqlExecutionContext executionContext = open.getExecutionContext();
            final MemoryTracker tracker = executionContext.getMemoryTracker();
            lo = hi = 0;
            pool.open(executionContext);
            output.open(tracker);
            reader.open(tracker, 0);
        }

        @Override
        public boolean canClaimAtOnce(int phase) {
            return true;
        }

        @Override
        public boolean claimNext(int phase, int maxRows) {
            lo = nextRow;
            hi = nextRow = Math.min(lo + maxRows, rows.getRowCount());
            return lo < hi;
        }

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(pool.release(Misc.freeBestEffort(null, output)));
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return symbols.getSymbolTable(columnIndex);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return symbols.newSymbolTable(columnIndex);
        }

        @Override
        public @Nullable BatchView next() {
            if (lo == hi) {
                return null;
            }
            final int count = reader.read(lo, hi, output, symbols);
            reader.measure(0);
            lo += count;
            return output;
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            failure = symbols.release(failure);
            return pool.release(output.release(failure));
        }
    }
}
