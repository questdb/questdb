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

package io.questdb.legacy.griffin.engine.table;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.HeapRowCursorFactory;
import io.questdb.griffin.engine.table.PageFrameRecordCursorImpl;
import io.questdb.griffin.engine.table.SequentialRowCursorFactory;
import io.questdb.griffin.engine.table.SymbolFunctionRowCursorFactory;
import io.questdb.griffin.engine.table.SymbolIndexFilteredRowCursorFactory;
import io.questdb.griffin.engine.table.SymbolIndexRowCursorFactory;
import io.questdb.legacy.griffin.OrderByMnemonic;
import io.questdb.legacy.griffin.model.IQueryModel;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.Comparator;

public class FilterOnExcludedValuesRecordCursorFactory extends AbstractPageFrameRecordCursorFactory {
    private final int columnIndex;
    private final Comparator<SymbolFunctionRowCursorFactory> comparator;
    private final Comparator<SymbolFunctionRowCursorFactory> comparatorDesc;
    private final ObjList<SymbolFunctionRowCursorFactory> cursorFactories;
    // Points at the next factory to be reused.
    private final int[] cursorFactoriesIdx; // used to disable unneeded factories if there are duplicate excluded keys
    private final IntHashSet excludedKeys = new IntHashSet();
    private final boolean followedOrderByAdvice;
    private final boolean heapCursorUsed;
    private final int indexDirection;
    private final int maxSymbolNotEqualsCount;
    // Drives the cursorFactories sort and the plan's symbolOrder attribute. It keeps reading the
    // withdrawn key-column claim on purpose: recalculateIncludedValues() sorts so that
    // upsertRowCursorFactory() groups equal symbols, and the sort direction is plan-visible, so it
    // must not follow followedOrderByAdvice() into "false".
    private final boolean symbolOrderAsc;
    private PageFrameRecordCursorImpl cursor;
    private Function filter;
    private ObjList<Function> keyExcludedValueFunctions = new ObjList<>();
    private StaticSymbolTable symbolMapReader;

    public FilterOnExcludedValuesRecordCursorFactory(
            @NotNull CairoConfiguration configuration,
            @NotNull RecordMetadata metadata,
            @NotNull PartitionFrameCursorFactory partitionFrameCursorFactory,
            @NotNull @Transient ObjList<Function> keyValues,
            int columnIndex,
            @Nullable Function filter,
            int orderByMnemonic,
            boolean orderByKeyColumn,
            boolean orderByTimestamp,
            int orderDirection,
            int indexDirection,
            @NotNull IntList columnIndexes,
            @NotNull IntList columnSizeShifts,
            int maxSymbolNotEqualsCount
    ) {
        super(metadata, partitionFrameCursorFactory, columnIndexes, columnSizeShifts);
        this.symbolOrderAsc = (orderByKeyColumn || orderByTimestamp) && orderDirection == IQueryModel.ORDER_DIRECTION_ASCENDING;
        this.indexDirection = indexDirection;
        this.maxSymbolNotEqualsCount = maxSymbolNotEqualsCount;
        keyExcludedValueFunctions.addAll(keyValues);
        this.columnIndex = columnIndex;
        this.filter = filter;
        cursorFactoriesIdx = new int[]{0};
        cursorFactories = new ObjList<>(keyValues.size());
        if (orderByMnemonic == OrderByMnemonic.ORDER_BY_INVARIANT && !orderByTimestamp) {
            heapCursorUsed = false;
            cursor = new PageFrameRecordCursorImpl(
                    configuration,
                    metadata,
                    new SequentialRowCursorFactory(cursorFactories, cursorFactoriesIdx),
                    false,
                    filter
            );
        } else {
            heapCursorUsed = true;
            cursor = new PageFrameRecordCursorImpl(
                    configuration,
                    metadata,
                    new HeapRowCursorFactory(cursorFactories, cursorFactoriesIdx),
                    false,
                    filter
            );
        }
        // SequentialRowCursorFactory rebuilds one cursor per key for the page frame it is handed and
        // restarts at key 0 on the next frame, so an "ORDER BY key" claim would hold only while the
        // scan produced a single frame. Only the timestamp claim survives frame concatenation: it
        // forces HeapRowCursorFactory, which emits rows in row-id order within a frame, and the
        // frames themselves arrive in timestamp order.
        this.followedOrderByAdvice = orderByTimestamp;

        comparator = this::compareStrFunctions;
        comparatorDesc = this::compareStrFunctionsDesc;
    }

    @Override
    public boolean followedOrderByAdvice() {
        return followedOrderByAdvice;
    }

    @Override
    public int getScanDirection() {
        if (partitionFrameCursorFactory.getOrder() == PartitionFrameCursorFactory.ORDER_ASC && heapCursorUsed) {
            return SCAN_DIRECTION_FORWARD;
        }
        return SCAN_DIRECTION_OTHER;
    }

    // The per-key index cursors walk forward, so the heap cursor merges the rows of an ascending frame in row id
    // order, the one case getScanDirection() reports a forward scan for.
    @Override
    public boolean hasTableScanTimestamp() {
        return isTimestampTableDesignated();
    }

    public void recalculateIncludedValues(PageFrameCursor pageFrameCursor) {
        cursorFactoriesIdx[0] = 0;
        excludedKeys.clear();
        try {
            symbolMapReader = pageFrameCursor.getSymbolTable(columnIndex);

            // Generate excluded key set.
            for (int i = 0, n = keyExcludedValueFunctions.size(); i < n; i++) {
                final CharSequence value = keyExcludedValueFunctions.getQuick(i).getStrA(null);
                excludedKeys.add(symbolMapReader.keyOf(value));
            }

            // TRUNCATE can reassign symbol keys, so a previous execution's key set cannot be reused.
            for (int k = 0, n = symbolMapReader.getSymbolCount(); k < n; k++) {
                if (!excludedKeys.contains(k)) {
                    upsertRowCursorFactory(k);
                }
            }

            if (symbolMapReader.containsNullValue() && !excludedKeys.contains(SymbolTable.VALUE_IS_NULL)) {
                // If the table contains null values, and they're not excluded, we need to include
                // them to the result set to match the behavior of the NOT IN() SQL function.
                upsertRowCursorFactory(SymbolTable.VALUE_IS_NULL);
            }

            // sorting values makes no sense for heap row cursor
            if (!heapCursorUsed) {
                // sorting here can produce order of cursorFactories different from one shown by explain command
                if (symbolOrderAsc) {
                    cursorFactories.sort(0, cursorFactoriesIdx[0], comparator);
                } else {
                    cursorFactories.sort(0, cursorFactoriesIdx[0], comparatorDesc);
                }
            }
        } finally {
            symbolMapReader = null;
        }
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return RecordCursorFactory.isFunctionStableWithinExecution(filter)
                && RecordCursorFactory.areFunctionsStableWithinExecution(keyExcludedValueFunctions)
                && partitionFrameCursorFactory.isLegacyStableWithinExecution();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("FilterOnExcludedValues");
        if (!heapCursorUsed) { // sorting symbols makes no sense for heap factory
            sink.meta("symbolOrder").val(symbolOrderAsc ? "asc" : "desc");
        }
        sink.attr("symbolFilter").putBaseColumnName(columnIndex).val(" not in ").val(keyExcludedValueFunctions);
        sink.optAttr("filter", filter);
        sink.child(cursor.getRowCursorFactory());
        sink.child(partitionFrameCursorFactory);
    }

    @Override
    public boolean usesIndex() {
        return true;
    }

    /**
     * Orders two per-symbol cursor factories by their symbol value.
     * <p>
     * The two sides must come from {@code valueOf} and {@code valueBOf}: an
     * uncached symbol map answers {@code valueOf} with a single flyweight bound to
     * its char memory, so reading both sides through it hands the comparator the
     * same object twice, which compares equal for every pair and leaves the
     * factories in symbol-key order. {@code valueBOf} is the second flyweight that
     * exists for exactly this.
     */
    private int compareStrFunctions(SymbolFunctionRowCursorFactory a, SymbolFunctionRowCursorFactory b) {
        return Chars.compare(symbolMapReader.valueOf(a.getSymbolKey()), symbolMapReader.valueBOf(b.getSymbolKey()));
    }

    private int compareStrFunctionsDesc(SymbolFunctionRowCursorFactory a, SymbolFunctionRowCursorFactory b) {
        return Chars.compareDescending(symbolMapReader.valueOf(a.getSymbolKey()), symbolMapReader.valueBOf(b.getSymbolKey()));
    }

    private void upsertRowCursorFactory(int symbolKey) {
        if (cursorFactoriesIdx[0] < cursorFactories.size()) {
            // Reuse the existing factory.
            cursorFactories.get(cursorFactoriesIdx[0]).of(symbolKey);
            cursorFactoriesIdx[0]++;
            return;
        }

        final SymbolFunctionRowCursorFactory rowCursorFactory;
        if (filter == null) {
            rowCursorFactory = new SymbolIndexRowCursorFactory(
                    columnIndex,
                    symbolKey,
                    indexDirection,
                    null
            );
        } else {
            rowCursorFactory = new SymbolIndexFilteredRowCursorFactory(
                    columnIndex,
                    symbolKey,
                    filter,
                    indexDirection,
                    null
            );
        }
        cursorFactories.add(rowCursorFactory);
        cursorFactoriesIdx[0]++;
    }

    @Override
    protected void _close() {
        final PageFrameRecordCursorImpl cursor = this.cursor;
        this.cursor = null;
        final Function filter = this.filter;
        this.filter = null;
        final ObjList<Function> keyExcludedValueFunctions = this.keyExcludedValueFunctions;
        this.keyExcludedValueFunctions = null;
        final var rowCursorFactory = cursor != null ? cursor.getRowCursorFactory() : null;
        Throwable failure = null;
        try {
            super._close();
        } catch (Throwable th) {
            failure = th;
        }
        failure = Misc.freeBestEffort(failure, rowCursorFactory);
        // the cursor releases the filter's cursor state on close, so it closes before the filter
        failure = Misc.freeBestEffort(failure, cursor);
        failure = Misc.freeBestEffort(failure, filter);
        failure = Misc.freeObjListBestEffort(failure, keyExcludedValueFunctions);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    protected RecordCursor initRecordCursor(
            PageFrameCursor pageFrameCursor,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (pageFrameCursor.getSymbolTable(columnIndex).getSymbolCount() > maxSymbolNotEqualsCount) {
            throw TableReferenceOutOfDateException.of(partitionFrameCursorFactory.getTableToken());
        }

        Function.init(keyExcludedValueFunctions, pageFrameCursor, executionContext, null);
        recalculateIncludedValues(pageFrameCursor);
        cursor.of(pageFrameCursor, executionContext);
        return cursor;
    }
}
