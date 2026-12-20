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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.IndexOrder;
import io.questdb.griffin.plan.logical.SortDirection;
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
    private final int indexDirection;
    private final boolean isKeyFiltered;
    private final boolean isTableOrder;
    private final int maxSymbolNotEqualsCount;
    private final SortDirection orderDirection;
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
            @NotNull IndexOrder indexOrder,
            SortDirection orderDirection,
            int indexDirection,
            @NotNull IntList columnIndexes,
            @NotNull IntList columnSizeShifts,
            int maxSymbolNotEqualsCount
    ) {
        super(metadata, partitionFrameCursorFactory, columnIndexes, columnSizeShifts);
        this.orderDirection = orderDirection;
        this.indexDirection = indexDirection;
        this.maxSymbolNotEqualsCount = maxSymbolNotEqualsCount;
        this.columnIndex = columnIndex;
        this.filter = filter;
        try {
            keyExcludedValueFunctions.addAll(keyValues);
            cursorFactoriesIdx = new int[]{0};
            cursorFactories = new ObjList<>(keyValues.size());
            // the bit set applies the filter to the merged rows
            isKeyFiltered = filter != null && indexOrder != IndexOrder.TABLE_PER_FRAME;
            cursor = PageFrameRecordCursorImpl.newIndexScanCursor(
                    configuration,
                    metadata,
                    indexOrder,
                    cursorFactories,
                    cursorFactoriesIdx,
                    indexDirection,
                    filter
            );
            followedOrderByAdvice = indexOrder.isRequested();
            isTableOrder = indexOrder.isTableOrder();

            comparator = this::compareStrFunctions;
            comparatorDesc = this::compareStrFunctionsDesc;
        } catch (Throwable th) {
            for (int i = keyExcludedValueFunctions.size(), n = keyValues.size(); i < n; i++) {
                Misc.free(keyValues.getQuick(i), th);
            }
            Misc.free(this, th);
            throw th;
        }
    }

    @Override
    public boolean followedOrderByAdvice() {
        return followedOrderByAdvice;
    }

    @Override
    public int getScanDirection() {
        if (partitionFrameCursorFactory.getOrder() == PartitionFrameCursorFactory.ORDER_ASC && isTableOrder) {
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

            // sorting values makes no sense for a table-order scan
            if (!isTableOrder) {
                // sorting here can produce order of cursorFactories different from one shown by explain command
                if (followedOrderByAdvice && orderDirection == SortDirection.ASCENDING) {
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
    public boolean recordCursorSupportsRandomAccess() {
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("FilterOnExcludedValues");
        if (!isTableOrder) { // sorting symbols makes no sense for a table-order scan
            sink.meta("symbolOrder").val(followedOrderByAdvice && orderDirection == SortDirection.ASCENDING ? "asc" : "desc");
        }
        sink.attr("symbolFilter").putBaseColumnName(columnIndex).val(" not in ").val(keyExcludedValueFunctions);
        if (isKeyFiltered) {
            sink.attr("filter").val(filter);
        }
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
        if (!isKeyFiltered) {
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

        Throwable primary = null;
        try {
            Function.init(keyExcludedValueFunctions, pageFrameCursor, executionContext, null);
            recalculateIncludedValues(pageFrameCursor);
        } catch (Throwable th) {
            primary = th;
            throw th;
        } finally {
            final Throwable cleanup = Function.cursorClosedBestEffort(primary, keyExcludedValueFunctions);
            if (primary == null) {
                CairoException.rethrowCleanupFailure(cleanup);
            }
        }
        cursor.of(pageFrameCursor, executionContext);
        return cursor;
    }
}
