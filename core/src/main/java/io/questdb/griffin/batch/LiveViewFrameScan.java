/*******************************************************************************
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


package io.questdb.griffin.batch;

import io.questdb.griffin.batch.scan.IndexScan;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.PageFrameRecordCursorFactory;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * The read of a range of the frames of a live view's applied base, which the scan closes once it ends: through one of
 * the reads the planner built for the view's input, see {@link #ofAppliedRange}, or through a serial read of the
 * view's bounds that the scan builds for the range and frees with it, see {@link #openBounds}.
 */
public final class LiveViewFrameScan extends LiveViewScan {
    private int batchRows;
    // the rows of the bounds the last read consumed, which its caller reads once the scan closed
    private long consumedRows;
    private SqlExecutionContext context;
    // the frames of the range
    private PageFrameCursor cursor;
    // the scan built the read for the range, see #openBounds
    private boolean isReadOwned;
    private LiveViewRead read;

    /**
     * Opens a serial read of the bounds of a view's repair, of the rows of {@code factory} from {@code lo} to {@code hi},
     * from the last row with {@code backward}, and through the index of column {@code keyColumn} for the rows of key
     * {@code symbolKey} unless the column is -1: through the filter of {@code input}, when it is not null and filters,
     * whose position in the read each row reports, see {@link #getBoundsRowsConsumed()}.
     */
    public static LiveViewFrameScan openBounds(PageFrameRecordCursorFactory factory, SqlExecutionContext context,
                                               long lo, long hi, boolean backward, int keyColumn, int symbolKey,
                                               @Nullable LiveViewInputProjection input) throws SqlException {
        final LiveViewFrameScan scan = new LiveViewFrameScan();
        try {
            scan.cursor = backward
                    ? factory.getPageFramesInTimestampRangeBackward(context, lo, hi)
                    : factory.getPageFramesInTimestampRange(context, lo, hi);
            final boolean isFiltered = input != null && input.filters;
            final ObjList<BatchOperator> operators = new ObjList<>(1);
            if (isFiltered) {
                operators.add(input.filter());
            }
            scan.read = new LiveViewRead.Serial(context.getCairoEngine().getConfiguration(), factory.getMetadata(), operators, backward,
                    keyColumn < 0 ? null : IndexScan.backwardKey(keyColumn, symbolKey), isFiltered);
            scan.isReadOwned = true;
            scan.open(isFiltered ? input.batchRows(0) : BatchRuntime.BATCH_ROW_COUNT, -1, context);
            return scan;
        } catch (Throwable th) {
            Misc.free(scan, th);
            throw th;
        }
    }

    @Override
    public void close() {
        Throwable failure = null;
        if (read != null) {
            consumedRows = isFiltered ? filteredScanRows(batch, row - 1) : 0;
            failure = read.release(null);
            if (isReadOwned) {
                failure = Misc.freeBestEffort(failure, read);
                isReadOwned = false;
            }
            read = null;
        }
        failure = Misc.freeBestEffort(failure, cursor);
        cursor = null;
        end();
        context = null;
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, record));
    }

    /**
     * The rows of the bounds the read has read up to and including the row the scan is on, or every row it has read
     * once it ended, see {@link #filteredScanRows}; once the scan closed, those of its last read. Call it for a read
     * through a filter.
     */
    public long getBoundsRowsConsumed() {
        return read != null ? filteredScanRows(batch, row - 1) : consumedRows;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return read.source().getSymbolTable(columnIndex);
    }

    /**
     * A raw skip sets the scan's lower bound before the first claim or decode.
     */
    @TestOnly
    public boolean hasDeferredSkip() {
        return skipped > 0 && !isStarted && read.scan.claimedScanRows() == 0;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return read.source().newSymbolTable(columnIndex);
    }

    /**
     * Reads {@code cursor}, the frames of a range of the applied base, which the scan takes, through {@code input}, the
     * view's input: its projected rows with {@code isProjected}, otherwise the rows of its filter alone, for a caller
     * that reads at most {@code rowBudget} rows before it stops, see {@link LiveViewInputProjection#read}.
     */
    public void ofAppliedRange(LiveViewInputProjection input, PageFrameCursor cursor, boolean isProjected, long rowBudget,
                               SqlExecutionContext context) throws SqlException {
        assert read == null && this.cursor == null;
        try {
            this.cursor = cursor;
            read = input.read(rowBudget, isProjected);
            open(input.batchRows(rowBudget), input.getProjectedTimestampIndex(isProjected), context);
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    /**
     * Reads {@code factory}'s rows in {@code [lo, hi]} for the indexed partition keys {@code symbolKeys} on
     * {@code keyColumn} in forward table order through {@code input}'s filter and input projections.
     */
    public void ofAppliedRangeIndexed(
            LiveViewInputProjection input,
            PageFrameRecordCursorFactory factory,
            long lo,
            long hi,
            int keyColumn,
            IntList symbolKeys,
            long rowBudget,
            SqlExecutionContext context
    ) throws SqlException {
        assert read == null && this.cursor == null;
        if (!factory.isIndexedForwardTimestampRangeSupported(keyColumn)) {
            throw CairoException.nonCritical()
                    .put("indexed forward timestamp range cursor requires an indexed symbol column [columnIndex=")
                    .put(keyColumn)
                    .put(']');
        }
        try {
            this.cursor = factory.getPageFramesInTimestampRange(context, lo, hi);
            read = input.newIndexedRead(
                    context.getCairoEngine().getConfiguration(),
                    factory.getMetadata(),
                    IndexScan.forwardKeys(keyColumn, symbolKeys)
            );
            isReadOwned = true;
            open(input.batchRows(rowBudget), input.getProjectedTimestampIndex(true), context);
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    @Override
    public long size() {
        return isFiltered || read.scan.isIndexed() ? -1 : read.scan.reportedSize();
    }

    @Override
    @Nullable BatchView readBatch() {
        return read.source().next();
    }

    @Override
    long readRows() {
        return read.readRows();
    }

    @Override
    void rewind() {
        isFiltered = false;
        CairoException.rethrowCleanupFailure(read.release(null));
        cursor.toTop();
        try {
            read.open(cursor, batchRows, context);
            isFiltered = read.isOrdinal;
        } catch (SqlException e) {
            throw CairoException.nonCritical().put(e.getFlyweightMessage());
        }
    }

    @Override
    void skipReadRows(long count) {
        read.scan.limitRows(count, Long.MAX_VALUE);
    }

    private void open(int batchRows, int projectedTimestampIndex, SqlExecutionContext context) throws SqlException {
        this.batchRows = batchRows;
        this.context = context;
        read.open(cursor, batchRows, context);
        begin(read.isOrdinal, projectedTimestampIndex);
    }
}
