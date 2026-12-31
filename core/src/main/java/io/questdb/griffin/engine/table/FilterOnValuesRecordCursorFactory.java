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
import io.questdb.cairo.sql.RowCursorFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.IndexOrder;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.Comparator;

public class FilterOnValuesRecordCursorFactory extends AbstractPageFrameRecordCursorFactory {
    private static final Comparator<FunctionBasedRowCursorFactory> COMPARATOR = FilterOnValuesRecordCursorFactory::compareStrFunctions;
    private static final Comparator<FunctionBasedRowCursorFactory> COMPARATOR_DESC = FilterOnValuesRecordCursorFactory::compareStrFunctionsDesc;
    private final int columnIndex;
    private final int[] cursorFactoriesIdx;
    private final boolean followedOrderByAdvice;
    private final boolean isTableOrder;
    private final SortDirection orderDirection;
    private PageFrameRecordCursorImpl cursor;
    private ObjList<FunctionBasedRowCursorFactory> cursorFactories;
    private Function filter;

    public FilterOnValuesRecordCursorFactory(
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
            @NotNull IntList columnSizeShifts
    ) {
        super(metadata, partitionFrameCursorFactory, columnIndexes, columnSizeShifts);

        final int nKeyValues = keyValues.size();
        this.columnIndex = columnIndex;
        this.filter = filter;
        this.orderDirection = orderDirection;
        cursorFactories = new ObjList<>(nKeyValues);
        try {
            cursorFactoriesIdx = new int[]{0};
            // the bit set applies the filter to the merged rows
            final Function keyFilter = indexOrder == IndexOrder.TABLE_PER_FRAME ? null : filter;
            for (int i = 0; i < nKeyValues; i++) {
                addSymbolKey(keyValues.get(i), indexDirection, keyFilter);
            }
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
        } catch (Throwable th) {
            for (int i = cursorFactories.size(); i < nKeyValues; i++) {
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

    @Override
    public boolean isNonDeterministic() {
        if (filter != null && filter.isNonDeterministic()) {
            return true;
        }
        for (int i = 0, n = cursorFactories.size(); i < n; i++) {
            if (cursorFactories.getQuick(i).getFunction().isNonDeterministic()) {
                return true;
            }
        }
        return partitionFrameCursorFactory.isNonDeterministic();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("FilterOnValues");
        if (!isTableOrder) { // sorting symbols makes no sense for a table-order scan
            sink.meta("symbolOrder").val(followedOrderByAdvice && orderDirection == SortDirection.ASCENDING ? "asc" : "desc");
        }
        sink.child(cursor.getRowCursorFactory());
        sink.child(partitionFrameCursorFactory);
    }

    @Override
    public boolean usesIndex() {
        return true;
    }

    private static int compareStrFunctions(FunctionBasedRowCursorFactory a, FunctionBasedRowCursorFactory b) {
        return Chars.compare(a.getFunction().getStrA(null), b.getFunction().getStrB(null));
    }

    private static int compareStrFunctionsDesc(FunctionBasedRowCursorFactory a, FunctionBasedRowCursorFactory b) {
        return Chars.compareDescending(a.getFunction().getStrA(null), b.getFunction().getStrB(null));
    }

    private static boolean equals(CharSequence cs1, CharSequence cs2) {
        if (cs1 == null) {
            return cs2 == null;
        } else {
            return cs2 != null && Chars.equals(cs1, cs2);
        }
    }

    private void addSymbolKey(Function symbolFunction, int indexDirection, @Nullable Function filter) {
        final FunctionBasedRowCursorFactory rowCursorFactory;
        if (filter == null) {
            rowCursorFactory = new DeferredSymbolIndexRowCursorFactory(columnIndex, symbolFunction, indexDirection);
        } else {
            rowCursorFactory = new DeferredSymbolIndexFilteredRowCursorFactory(columnIndex, symbolFunction, filter, indexDirection);
        }
        cursorFactories.add(rowCursorFactory);
    }

    private void findDuplicates() {
        // bind variable actual values might repeat, so to remove adjacent duplicates
        // go through the list and if duplicate is found push it to the end of the list
        int idx = 0;
        int max = cursorFactories.size();
        while (idx < max - 1) {
            final CharSequence symbol = symbol(idx++);
            while (idx < max && equals(symbol, symbol(idx))) {
                final FunctionBasedRowCursorFactory tmp = cursorFactories.get(idx);
                cursorFactories.remove(idx);
                cursorFactories.add(tmp);
                max--;
            }
        }
        cursorFactoriesIdx[0] = max;
    }

    private CharSequence symbol(int idx) {
        return cursorFactories.get(idx).getFunction().getSymbol(null);
    }

    @Override
    protected void _close() {
        final PageFrameRecordCursorImpl cursor = this.cursor;
        this.cursor = null;
        final ObjList<FunctionBasedRowCursorFactory> cursorFactories = this.cursorFactories;
        this.cursorFactories = null;
        final Function filter = this.filter;
        this.filter = null;
        final RowCursorFactory rowCursorFactory = cursor != null ? cursor.getRowCursorFactory() : null;
        Throwable failure = null;
        try {
            super._close();
        } catch (Throwable th) {
            failure = th;
        }
        // the cursor releases the filter and row-cursor functions on close, so it closes first
        failure = Misc.freeBestEffort(failure, cursor);
        failure = Misc.freeBestEffort(failure, rowCursorFactory);
        failure = Misc.freeBestEffort(failure, filter);
        failure = Misc.freeObjListBestEffort(failure, cursorFactories);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    protected RecordCursor initRecordCursor(
            PageFrameCursor pageFrameCursor,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        try {
            for (int i = 0, n = cursorFactories.size(); i < n; i++) {
                cursorFactories.getQuick(i).getFunction().init(pageFrameCursor, sqlExecutionContext);
            }

            // sort values to facilitate duplicate removal (even for heap row cursor)
            // sorting here can produce order of cursorFactories different from one shown by explain command
            if (followedOrderByAdvice && orderDirection == SortDirection.ASCENDING) {
                cursorFactories.sort(COMPARATOR);
            } else {
                cursorFactories.sort(COMPARATOR_DESC);
            }

            findDuplicates();
        } catch (Throwable th) {
            RowCursorFactory.cursorClosedBestEffort(th, cursorFactories);
            throw th;
        }

        cursor.of(pageFrameCursor, sqlExecutionContext);
        return cursor;
    }
}
