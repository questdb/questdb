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
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import org.jetbrains.annotations.NotNull;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.*;

/**
 * A serial filter that takes the single LIMIT of its query itself. The generator builds it for a WHERE that evaluates
 * differently on a rewind, such as one on rnd_*() or a clock, under a LIMIT that may be negative. A Limit over the
 * Filter would answer a negative LIMIT by counting the rows the filter passes, rewinding and skipping all but the last
 * of them, so it would count the rows of one evaluation of the WHERE and return those of another.
 * <p>
 * A negative value -n reads the page frames of the base from the end once, evaluates the filter for each row it visits
 * and keeps the last n matches, which a rewind replays without evaluating the filter again. A value n of zero or more
 * reads forward and stops after n matches, and NULL, no limit, reads every match. The generator builds this factory
 * only over a base that serves its page frames backward ({@link RecordCursorFactory#supportsNegativeLimitPageFrame()})
 * and for a filter whose functions return the same value for a row whichever rows they evaluated before it
 * ({@link Function#supportsRandomAccess()}), so the backward read is one evaluation of the WHERE.
 * <p>
 * The factory keeps the fail-safe defaults of {@link RecordCursorFactory#isNonDeterministic()} and
 * {@link RecordCursorFactory#isStableWithinExecution()}: its filter evaluates differently on every read, so no two
 * cursors are bound to return the same rows.
 */
public class FilteredLimitRecordCursorFactory extends AbstractRecordCursorFactory {
    private RecordCursorFactory base;
    private FilteredLimitRecordCursor cursor;
    private Function filter;
    private Function limitLoFunction;
    private FilteredNegativeLimitRecordCursor negativeLimitCursor;

    public FilteredLimitRecordCursorFactory(
            @NotNull CairoConfiguration configuration,
            @NotNull RecordCursorFactory base,
            @NotNull Function filter,
            @NotNull Function limitLoFunction
    ) {
        super(base.getMetadata());
        // The row id list stays closed until a cursor opens it, and the negative LIMIT cursor, the only allocation
        // here, frees what it allocated when it fails, so a throw leaves the caller the owner of everything it passed.
        final DirectLongList rows = new DirectLongList(configuration.getPageFrameReduceRowIdListCapacity(), MemoryTag.NATIVE_OFFLOAD, true);
        this.cursor = new FilteredLimitRecordCursor(filter);
        this.negativeLimitCursor = new FilteredNegativeLimitRecordCursor(
                configuration,
                base.getMetadata(),
                rows,
                filter,
                base.getScanDirection() == SCAN_DIRECTION_BACKWARD
        );
        this.base = base;
        this.filter = filter;
        this.limitLoFunction = limitLoFunction;
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        limitLoFunction.init(null, executionContext);
        final long limit = limitLoFunction.getLong(null);
        if (limit < 0 && limit != Numbers.LONG_NULL) {
            final PageFrameCursor frameCursor = base.getPageFrameCursor(executionContext, reverse(getBaseOrder()));
            try {
                negativeLimitCursor.of(frameCursor, executionContext, -limit);
            } catch (Throwable th) {
                // of() binds the frame cursor before anything that can throw, so close() frees it
                negativeLimitCursor.close();
                throw th;
            }
            return negativeLimitCursor;
        }
        final RecordCursor baseCursor = base.getCursor(executionContext);
        try {
            // a NULL limit is no limit
            cursor.of(baseCursor, executionContext, limit == Numbers.LONG_NULL ? Long.MAX_VALUE : limit);
        } catch (Throwable th) {
            Misc.free(baseCursor);
            throw th;
        }
        return cursor;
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
    public boolean implementsLimit() {
        return true;
    }

    // The negative LIMIT cursor serves reads by row id from page frames of its own, but the forward one reads them from
    // the base cursor, so the factory offers what the base offers.
    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return base.recordCursorSupportsRandomAccess();
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Filter");
        final int baseOrder = getBaseOrder();
        int order = baseOrder;
        long limit;
        try {
            limitLoFunction.init(null, sink.getExecutionContext());
            limit = limitLoFunction.getLong(null);
        } catch (Exception e) {
            // the value is unknown, as that of a bind variable without a definition
            limit = Numbers.LONG_NULL;
        }
        if (limit != Numbers.LONG_NULL) {
            if (limit < 0) {
                order = reverse(baseOrder);
                limit = -limit;
            }
            sink.attr("limit").val(limit);
        }
        sink.attr("filter").val(filter);
        sink.child(base, order);
    }

    @Override
    protected void _close() {
        final RecordCursorFactory base = this.base;
        this.base = null;
        this.cursor = null;
        final FilteredNegativeLimitRecordCursor negativeLimitCursor = this.negativeLimitCursor;
        this.negativeLimitCursor = null;
        final Function filter = this.filter;
        this.filter = null;
        final Function limitLoFunction = this.limitLoFunction;
        this.limitLoFunction = null;

        Throwable failure = Misc.freeBestEffort(null, base);
        failure = Misc.freeBestEffort(failure, negativeLimitCursor);
        failure = Misc.freeBestEffort(failure, filter);
        failure = Misc.freeBestEffort(failure, limitLoFunction);
        CairoException.rethrowCleanupFailure(failure);
    }

    private int getBaseOrder() {
        return base.getScanDirection() == SCAN_DIRECTION_BACKWARD ? ORDER_DESC : ORDER_ASC;
    }
}
