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

package io.questdb.griffin.engine.table;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;
import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_DESC;

/**
 * Returns the last rows of a page frame scan that a negative LIMIT over the join above it asks for, in the order of the
 * scan, and reads the frames of the scan last one first, see {@link MasterSuffixRows}; returns every row of the scan
 * when the LIMIT keeps no last rows or more than it can hold. Owns the scan and the count.
 */
public final class LastRowsRecordCursorFactory extends AbstractRecordCursorFactory {
    private final int lastRowsOrder;
    private final int rampStartRowCount;
    private RecordCursorFactory base;
    private MasterSuffixLimitFunction count;
    private LastRowsRecordCursor cursor;

    /**
     * Takes the scan and the count, and frees both when it throws.
     */
    public LastRowsRecordCursorFactory(CairoConfiguration configuration, RecordCursorFactory base, MasterSuffixLimitFunction count) {
        super(base.getMetadata());
        this.base = base;
        this.count = count;
        lastRowsOrder = base.getScanDirection() == SCAN_DIRECTION_BACKWARD ? ORDER_ASC : ORDER_DESC;
        // Frames without column data, as a covering index emits, are all listed before the first one is read.
        rampStartRowCount = base.producesMaterializedPageFrames() ? configuration.getSqlPageFrameRampStartRows() : 0;
        try {
            cursor = new LastRowsRecordCursor(configuration, base.getMetadata());
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
        count.getRows().of(cursor);
    }

    /**
     * The cursor returns the last rows of the base in the base's order, so it follows the order advice as the base does.
     */
    @Override
    public boolean followedOrderByAdvice() {
        return base.followedOrderByAdvice();
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        final long lastRowCount = resolveLastRowCount(executionContext);
        if (lastRowCount < 0) {
            return base.getCursor(executionContext);
        }
        final PageFrameCursor frameCursor = base.getPageFrameCursor(executionContext, lastRowsOrder);
        try {
            cursor.of(frameCursor, executionContext, lastRowCount, lastRowsOrder == ORDER_ASC, rampStartRowCount);
        } catch (Throwable th) {
            Misc.free(cursor, th);
            throw th;
        }
        return cursor;
    }

    /**
     * The page frames the open cursor has read.
     */
    @TestOnly
    public int getFrameCount() {
        return cursor.getFrameCount();
    }

    /**
     * The rows of the page frames the open cursor has read.
     */
    @TestOnly
    public long getReadRowCount() {
        return cursor.getReadRowCount();
    }

    @Override
    public int getScanDirection() {
        return base.getScanDirection();
    }

    @Override
    public TableToken getTableToken() {
        return base.getTableToken();
    }

    @Override
    public boolean hasTableScanTimestamp() {
        return base.hasTableScanTimestamp();
    }

    @Override
    public boolean isLegacyStableWithinExecution() {
        return count.isStableWithinExecution() && base.isLegacyStableWithinExecution();
    }

    @Override
    public boolean isNonDeterministic() {
        return count.isNonDeterministic() || base.isNonDeterministic();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return base.recordCursorSupportsRandomAccess();
    }

    @Override
    public void toPlan(PlanSink sink) {
        long lastRowCount = -1;
        try {
            lastRowCount = resolveLastRowCount(sink.getExecutionContext());
        } catch (Exception ignore) {
        }
        sink.type("Last Rows");
        if (lastRowCount < 0) {
            sink.child(base);
        } else {
            sink.attr("limit").val(lastRowCount);
            sink.child(base, lastRowsOrder);
        }
    }

    /**
     * The last rows of the scan the LIMIT asks for; -1 for every row.
     */
    private long resolveLastRowCount(SqlExecutionContext executionContext) throws SqlException {
        Throwable primary = null;
        try {
            count.init(null, executionContext);
            final long value = count.getLong(null);
            return value == Numbers.LONG_NULL ? -1 : -value;
        } catch (Throwable th) {
            primary = th;
            throw th;
        } finally {
            final Throwable failure = Function.cursorClosedBestEffort(primary, count);
            if (primary == null) {
                CairoException.rethrowCleanupFailure(failure);
            }
        }
    }

    @Override
    protected void _close() {
        final LastRowsRecordCursor cursor = this.cursor;
        this.cursor = null;
        final RecordCursorFactory base = this.base;
        this.base = null;
        final MasterSuffixLimitFunction count = this.count;
        this.count = null;

        Throwable failure = Misc.freeBestEffort(null, cursor);
        failure = Misc.freeBestEffort(failure, base);
        failure = Misc.freeBestEffort(failure, count);
        CairoException.rethrowCleanupFailure(failure);
    }
}
