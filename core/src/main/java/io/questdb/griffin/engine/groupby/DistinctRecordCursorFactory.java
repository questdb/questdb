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

package io.questdb.griffin.engine.groupby;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * This operator handles cases of selecting distinct values on projections, that
 * include group-by and/or window functions. All other cases are handled by the parallel group-by rewrite.
 * <p>
 * This operator will also implement the limit, if it is present on the query model. The limit is implemented as
 * an early exit when building the hash set of values. The edge cases of the early exit could be "limit 10,20".
 * Here the early exit value is 20 but the actual "limit" is 10, as in return no more than 10 rows. For that reason
 * the operator does not advertise that it follows "limit advice".
 */
public class DistinctRecordCursorFactory extends AbstractRecordCursorFactory {

    private final @Nullable LimitBounds limit;
    // this sink is used to copy recordKeyMap keys to dataMap
    private final RecordSink mapSink;
    private final LimitBounds.Values planLimit = new LimitBounds.Values();
    private RecordCursorFactory base;
    private DistinctRecordCursor cursor;

    public DistinctRecordCursorFactory(
            CairoConfiguration configuration,
            RecordCursorFactory base,
            @Transient @NotNull EntityColumnFilter columnFilter,
            @Transient @NotNull BytecodeAssembler asm,
            @Nullable LimitBounds limit
    ) {
        super(base.getMetadata());
        this.base = base;
        this.limit = limit;
        try {
            final RecordMetadata metadata = base.getMetadata();
            // sink will be storing record columns to map key
            columnFilter.of(metadata.getColumnCount());
            mapSink = RecordSinkFactory.getInstance(configuration, asm, metadata, columnFilter);
            cursor = new DistinctRecordCursor(configuration, metadata, limit);
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        final RecordCursor baseCursor = base.getCursor(executionContext);
        try {
            cursor.of(baseCursor, mapSink, executionContext);
            return cursor;
        } catch (Throwable e) {
            cursor.close();
            throw e;
        }
    }

    @Override
    public int getScanDirection() {
        return base.getScanDirection();
    }

    @Override
    public boolean isNonDeterministic() {
        return limit != null && limit.isNonDeterministic() || base.isNonDeterministic();
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return (limit == null
                || RecordCursorFactory.isFunctionStableWithinExecution(limit.getLoFunction())
                && RecordCursorFactory.isFunctionStableWithinExecution(limit.getHiFunction()))
                && base.isStableAcrossRewinds();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Distinct");
        sink.attr("keys").val(getMetadata());
        if (limit != null && limit.resolve(planLimit)) {
            final long earlyExit = earlyExit(planLimit);
            if (earlyExit != Long.MAX_VALUE) {
                sink.attr("earlyExit").val(earlyExit);
            }
        }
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

    /**
     * The distinct keys the LIMIT reads at most: the hi bound where the LIMIT keeps the first rows, otherwise all.
     */
    private static long earlyExit(LimitBounds.Values limit) {
        return limit.isFirstN() ? limit.getHi() : Long.MAX_VALUE;
    }

    @Override
    protected void _close() {
        final RecordCursorFactory base = this.base;
        this.base = null;
        final DistinctRecordCursor cursor = this.cursor;
        this.cursor = null;

        Throwable failure = Misc.freeBestEffort(null, base);
        failure = Misc.freeBestEffort(failure, cursor);
        if (limit != null) {
            failure = limit.close(failure);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    private static class DistinctRecordCursor implements NoRandomAccessRecordCursor {
        private final IntList columnIndex = new IntList();
        private final Map dataMap;
        private final @Nullable LimitBounds limit;
        private RecordCursor baseCursor;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private long earlyExit;
        private boolean isMapBuilt;
        private boolean isOpen;
        private RecordCursor mapCursor;
        private MapRecord recordA;
        private RecordSink recordSink;

        public DistinctRecordCursor(
                CairoConfiguration configuration,
                RecordMetadata metadata,
                @Nullable LimitBounds limit
        ) {
            // Lazy variant: the map skeleton is constructed but the native heap and
            // hash directory are not allocated until the first cursor's of() binds a
            // MemoryTracker and calls reopen(). This keeps malloc/free symmetric on
            // the per-query counter from the very first cursor.
            this.dataMap = MapFactory.createOrderedMap(configuration, metadata, null, false);
            this.isOpen = false;
            // entity column index because distinct SQL has the same metadata as the base SQL
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                columnIndex.add(i);
            }
            this.limit = limit;
        }

        @Override
        public void close() {
            if (isOpen) {
                isOpen = false;
                baseCursor = Misc.free(baseCursor);
                Misc.free(dataMap);
            }
        }

        @Override
        public Record getRecord() {
            return recordA;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return baseCursor.getSymbolTable(columnIndex);
        }

        @Override
        public boolean hasNext() {
            buildMap();
            return mapCursor.hasNext();
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return baseCursor.newSymbolTable(columnIndex);
        }

        public void of(RecordCursor baseCursor, RecordSink recordSink, SqlExecutionContext executionContext) throws SqlException {
            this.baseCursor = baseCursor;
            if (!isOpen) {
                isOpen = true;
                dataMap.setMemoryTracker(executionContext.getMemoryTracker());
                dataMap.reopen();
            }
            this.isMapBuilt = false;
            this.recordA = dataMap.getRecord();
            this.recordA.setSymbolTableResolver(baseCursor, columnIndex);
            this.recordSink = recordSink;
            this.circuitBreaker = executionContext.getCircuitBreaker();
            if (limit != null) {
                limit.init(baseCursor, executionContext);
                earlyExit = earlyExit(limit.getValues());
            } else {
                earlyExit = Long.MAX_VALUE;
            }
        }

        @Override
        public long preComputedStateSize() {
            return dataMap.size();
        }

        @Override
        public long size() {
            buildMap();
            return dataMap.size();
        }

        @Override
        public void toTop() {
            if (isMapBuilt && mapCursor != null) {
                mapCursor.toTop();
            }
        }

        private void buildMap() {
            if (!isMapBuilt) {
                buildMapSlow();
            }
        }

        private void buildMapSlow() {
            long earlyExit = this.earlyExit;
            Record record = baseCursor.getRecord();
            while (baseCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapKey key = dataMap.withKey();
                recordSink.copy(record, key);
                if (key.create()) {
                    if (earlyExit-- == 0) {
                        break;
                    }
                }
            }
            mapCursor = dataMap.getCursor();
            isMapBuilt = true;
        }
    }
}
