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

package io.questdb.griffin.engine.orderby;

import io.questdb.PropertyKey;
import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.RecordComparator;
import io.questdb.std.DirectIntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.NotNull;

public class SortedRecordCursorFactory extends AbstractRecordCursorFactory {
    private final ListColumnFilter sortColumnFilter;
    private RecordCursorFactory base;
    private SortedRecordCursor cursor;

    public SortedRecordCursorFactory(
            @NotNull CairoConfiguration configuration,
            @NotNull RecordMetadata metadata,
            @NotNull RecordCursorFactory base,
            @NotNull RecordSink recordSink,
            @NotNull RecordComparator comparator,
            @NotNull ListColumnFilter sortColumnFilter,
            long valueMaxBytes
    ) {
        super(metadata);
        this.base = base;
        this.sortColumnFilter = sortColumnFilter;
        RecordTreeChain chain = null;
        ObjList<DirectIntList> rankMaps = null;
        try {
            // Lazy variant: the chain skeleton is constructed but the
            // MemoryPages key heap is not allocated until the first cursor's
            // of() binds a MemoryTracker and calls reopen(). RecordChain is
            // lazy by construction. This keeps malloc/free symmetric on the
            // per-query counter from the very first cursor.
            chain = new RecordTreeChain(
                    metadata,
                    recordSink,
                    comparator,
                    configuration.getSqlSortKeyPageSize(),
                    configuration.getSqlSortKeyMaxBytes(),
                    Math.min(configuration.getSqlSmallMapPageSize(), configuration.getSqlSortValuePageSize()),
                    valueMaxBytes,
                    PropertyKey.CAIRO_SQL_SORT_KEY_MAX_BYTES.getPropertyPath(),
                    PropertyKey.CAIRO_SQL_SORT_VALUE_MAX_BYTES.getPropertyPath(),
                    false
            );
            // Hoist rankMaps into a named local so the catch can free the
            // (native-memory-owning) list if the cursor ctor below throws after
            // createRankMaps succeeds. On success, ownership passes to the cursor.
            rankMaps = SortKeyEncoder.createRankMaps(metadata, sortColumnFilter);
            this.cursor = new SortedRecordCursor(chain, comparator, rankMaps);
        } catch (Throwable th) {
            Misc.free(chain, th);
            Misc.freeObjList(rankMaps, th);
            Misc.free(this, th);
            throw th;
        }
    }

    /**
     * Returns the direction of a sort's first key. A first key with a NULL placement reports
     * {@link RecordCursorFactory#SCAN_DIRECTION_OTHER}: its NULLs are not where a scan in either direction has them.
     */
    public static int getScanDirection(ListColumnFilter sortColumnFilter) {
        assert sortColumnFilter.size() > 0;
        final int first = sortColumnFilter.get(0);
        return SortColumn.hasNullOrder(first) ? SCAN_DIRECTION_OTHER : SortedRecordCursorFactory.toOrder(first);
    }

    /**
     * Answers {@link RecordCursorFactory#hasNonNullTimestamp()} for a sort: the sort's timestamp is guaranteed
     * non-null only when the first sort key matches the base's timestamp and the base itself reports a non-null
     * timestamp (rather than promoting a nullable timestamp column solely via {@code ORDER BY}).
     *
     * @param metadata         the sort's metadata
     * @param sortColumnFilter the sort keys, the first one first
     * @param base             the factory whose rows the sort orders
     * @return true when the sort's timestamp is guaranteed non-null
     */
    public static boolean hasNonNullTimestamp(RecordMetadata metadata, ListColumnFilter sortColumnFilter, RecordCursorFactory base) {
        final int timestampIndex = metadata.getTimestampIndex();
        return timestampIndex > -1
                && sortColumnFilter.getColumnIndexFactored(0) == timestampIndex
                && timestampIndex == base.getMetadata().getTimestampIndex()
                && base.hasNonNullTimestamp();
    }

    /**
     * Answers {@link RecordCursorFactory#hasTableScanTimestamp()} for a sort: the sort orders its rows by its first key
     * itself, in the direction it reports, so its timestamp holds a table's designated timestamp when the first key is
     * that timestamp, the base's timestamp, and the base answers true.
     *
     * @param metadata         the sort's metadata
     * @param sortColumnFilter the sort keys, the first one first
     * @param base             the factory whose rows the sort orders
     * @return true when the sort's timestamp is a table's designated timestamp, in the order the sort reports
     */
    public static boolean hasTableScanTimestamp(RecordMetadata metadata, ListColumnFilter sortColumnFilter, RecordCursorFactory base) {
        final int timestampIndex = metadata.getTimestampIndex();
        return timestampIndex > -1
                && sortColumnFilter.getColumnIndexFactored(0) == timestampIndex
                && timestampIndex == base.getMetadata().getTimestampIndex()
                && base.hasTableScanTimestamp();
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    // Sorting re-orders the base rows without introducing value sources.
    @Override
    public boolean isNonDeterministic() {
        return base.isNonDeterministic();
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return base.isStableAcrossRewinds();
    }

    @Override
    public boolean isLegacyStableWithinExecution() {
        return base.isLegacyStableWithinExecution();
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        final RecordCursor baseCursor = base.getCursor(executionContext);
        try {
            cursor.of(baseCursor, executionContext);
            return cursor;
        } catch (Throwable th) {
            cursor.close();
            throw th;
        }
    }

    @Override
    public int getScanDirection() {
        return getScanDirection(sortColumnFilter);
    }

    @Override
    public boolean hasNonNullTimestamp() {
        return hasNonNullTimestamp(getMetadata(), sortColumnFilter, base);
    }

    @Override
    public boolean hasTableScanTimestamp() {
        return hasTableScanTimestamp(getMetadata(), sortColumnFilter, base);
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Sort");
        SortedLightRecordCursorFactory.addSortKeys(sink, sortColumnFilter);
        sink.child(base);
    }

    @Override
    public boolean usesCompiledFilter() {
        return base.usesCompiledFilter();
    }

    @Override
    public boolean usesIndex() {
        return base.usesIndex();
    }

    private static int toOrder(int filter) {
        if (filter >= 0) {
            return SCAN_DIRECTION_FORWARD;
        } else {
            return SCAN_DIRECTION_BACKWARD;
        }
    }

    @Override
    protected void _close() {
        final RecordCursorFactory base = this.base;
        this.base = null;
        final SortedRecordCursor cursor = this.cursor;
        this.cursor = null;
        Throwable failure = Misc.freeBestEffort(null, base);
        failure = Misc.freeBestEffort(failure, cursor);
        CairoException.rethrowCleanupFailure(failure);
    }
}
