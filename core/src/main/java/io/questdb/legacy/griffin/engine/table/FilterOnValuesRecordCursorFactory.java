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
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.RowCursorFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.DeferredSymbolIndexFilteredRowCursorFactory;
import io.questdb.griffin.engine.table.DeferredSymbolIndexRowCursorFactory;
import io.questdb.griffin.engine.table.FunctionBasedRowCursorFactory;
import io.questdb.griffin.engine.table.HeapRowCursorFactory;
import io.questdb.griffin.engine.table.PageFrameRecordCursorImpl;
import io.questdb.griffin.engine.table.SequentialRowCursorFactory;
import io.questdb.legacy.griffin.OrderByMnemonic;
import io.questdb.legacy.griffin.model.IQueryModel;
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
    private final boolean heapCursorUsed;
    // Drives the cursorFactories sort and the plan's symbolOrder attribute. It keeps reading the
    // withdrawn key-column claim on purpose: initRecordCursor sorts so that findDuplicates() sees
    // equal symbols adjacently, and the sort direction is plan-visible, so it must not follow
    // followedOrderByAdvice() into "false".
    private final boolean symbolOrderAsc;
    private PageFrameRecordCursorImpl cursor;
    private ObjList<FunctionBasedRowCursorFactory> cursorFactories;
    private Function filter;
    private RowCursorFactory rowCursorFactory;

    public FilterOnValuesRecordCursorFactory(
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
            @NotNull IntList columnSizeShifts
    ) {
        super(metadata, partitionFrameCursorFactory, columnIndexes, columnSizeShifts);

        final int nKeyValues = keyValues.size();
        this.columnIndex = columnIndex;
        this.filter = filter;
        this.symbolOrderAsc = (orderByKeyColumn || orderByTimestamp) && orderDirection == IQueryModel.ORDER_DIRECTION_ASCENDING;
        cursorFactories = new ObjList<>(nKeyValues);
        cursorFactoriesIdx = new int[]{0};
        for (int i = 0; i < nKeyValues; i++) {
            addSymbolKey(keyValues.get(i), indexDirection);
        }
        if (orderByMnemonic == OrderByMnemonic.ORDER_BY_INVARIANT && !orderByTimestamp) {
            heapCursorUsed = false;
            rowCursorFactory = new SequentialRowCursorFactory(cursorFactories, cursorFactoriesIdx);
        } else {
            heapCursorUsed = true;
            rowCursorFactory = new HeapRowCursorFactory(cursorFactories, cursorFactoriesIdx);
        }
        cursor = new PageFrameRecordCursorImpl(configuration, metadata, rowCursorFactory, false, filter);
        // SequentialRowCursorFactory rebuilds one cursor per key for the page frame it is handed and
        // restarts at key 0 on the next frame, so an "ORDER BY key" claim would hold only while the
        // scan produced a single frame. Only the timestamp claim survives frame concatenation: it
        // forces HeapRowCursorFactory, which emits rows in row-id order within a frame, and the
        // frames themselves arrive in timestamp order.
        this.followedOrderByAdvice = orderByTimestamp;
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

    @Override
    public boolean isNonDeterministic() {
        if (filter != null && filter.isNonDeterministic()) {
            return true;
        }
        if (cursorFactories != null) {
            for (int i = 0, n = cursorFactories.size(); i < n; i++) {
                if (cursorFactories.getQuick(i).getFunction().isNonDeterministic()) {
                    return true;
                }
            }
        }
        return partitionFrameCursorFactory.isNonDeterministic();
    }

    @Override
    public boolean isStableAcrossRewinds() {
        if (filter != null && !filter.isStableWithinExecution()) {
            return false;
        }
        if (cursorFactories != null) {
            for (int i = 0, n = cursorFactories.size(); i < n; i++) {
                if (!cursorFactories.getQuick(i).getFunction().isStableWithinExecution()) {
                    return false;
                }
            }
        }
        return partitionFrameCursorFactory.isLegacyStableWithinExecution();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("FilterOnValues");
        if (!heapCursorUsed) { // sorting symbols makes no sense for heap factory
            sink.meta("symbolOrder").val(symbolOrderAsc ? "asc" : "desc");
        }
        sink.child(rowCursorFactory);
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

    private void addSymbolKey(Function symbolFunction, int indexDirection) {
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
        final RowCursorFactory rowCursorFactory = this.rowCursorFactory;
        this.rowCursorFactory = null;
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
        failure = Misc.freeObjListBestEffort(failure, cursorFactories);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    protected RecordCursor initRecordCursor(
            PageFrameCursor pageFrameCursor,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        for (int i = 0, n = cursorFactories.size(); i < n; i++) {
            cursorFactories.getQuick(i).getFunction().init(pageFrameCursor, sqlExecutionContext);
        }

        // sort values to facilitate duplicate removal (even for heap row cursor)
        // sorting here can produce order of cursorFactories different from one shown by explain command       
        if (symbolOrderAsc) {
            cursorFactories.sort(COMPARATOR);
        } else {
            cursorFactories.sort(COMPARATOR_DESC);
        }

        findDuplicates();

        cursor.of(pageFrameCursor, sqlExecutionContext);
        return cursor;
    }
}
