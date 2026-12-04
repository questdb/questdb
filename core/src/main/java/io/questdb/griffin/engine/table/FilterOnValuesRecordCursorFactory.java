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
import io.questdb.griffin.OrderByMnemonic;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.model.IQueryModel;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.Comparator;

public class FilterOnValuesRecordCursorFactory extends AbstractPageFrameRecordCursorFactory implements KeyMajorScanFactory {
    private static final Comparator<FunctionBasedRowCursorFactory> COMPARATOR = FilterOnValuesRecordCursorFactory::compareStrFunctions;
    private static final Comparator<FunctionBasedRowCursorFactory> COMPARATOR_DESC = FilterOnValuesRecordCursorFactory::compareStrFunctionsDesc;
    private final int columnIndex;
    private final int[] cursorFactoriesIdx;
    private final boolean followedOrderByAdvice;
    private final boolean heapCursorUsed;
    private final int orderDirection;
    // Drives the cursorFactories sort and the plan's symbolOrder attribute. It keeps reading the
    // key-column claim on purpose: initRecordCursor sorts so that findDuplicates() sees equal
    // symbols adjacently, and the sort direction is plan-visible, so it must not follow
    // followedOrderByAdvice() into "false" for the heap cursor.
    private final boolean symbolOrderAsc;
    private AbstractPageFrameRecordCursor cursor;
    // a single key walked forward keeps the designated timestamp's order, see setKeyMajorTimestampIndex()
    private boolean isKeyMajorForward;
    // what followedOrderByAdvice() answers: a key-major walk no ORDER BY asked for orders nothing
    // the consumer can rely on
    private boolean isOrderByAdviceFollowed;
    private int keyMajorTimestampIndex = -1;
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
        this.orderDirection = orderDirection;
        this.symbolOrderAsc = (orderByKeyColumn || orderByTimestamp) && orderDirection == IQueryModel.ORDER_DIRECTION_ASCENDING;
        cursorFactories = new ObjList<>(nKeyValues);
        cursorFactoriesIdx = new int[]{0};
        for (int i = 0; i < nKeyValues; i++) {
            addSymbolKey(keyValues.get(i), indexDirection);
        }
        if (orderByMnemonic == OrderByMnemonic.ORDER_BY_INVARIANT && !orderByTimestamp) {
            heapCursorUsed = false;
            final SequentialRowCursorFactory sequentialFactory = new SequentialRowCursorFactory(
                    cursorFactories,
                    cursorFactoriesIdx,
                    columnIndex,
                    indexDirection
            );
            rowCursorFactory = sequentialFactory;
            if (orderByKeyColumn) {
                // ORDER BY the key column: walk each key across all page frames, not just
                // within one, so that the output is in key order as a whole
                cursor = new KeyMajorPageFrameRecordCursor(
                        configuration,
                        metadata,
                        sequentialFactory,
                        partitionFrameCursorFactory.getOrder(),
                        filter
                );
            } else {
                cursor = new PageFrameRecordCursorImpl(configuration, metadata, rowCursorFactory, false, filter);
            }
        } else {
            heapCursorUsed = true;
            rowCursorFactory = new HeapRowCursorFactory(cursorFactories, cursorFactoriesIdx);
            cursor = new PageFrameRecordCursorImpl(configuration, metadata, rowCursorFactory, false, filter);
        }
        // The heap cursor merges keys into row order, so it never follows ORDER BY the key column.
        // The sequential cursor does only through KeyMajorPageFrameRecordCursor, which walks each
        // key across all page frames: a per-frame SequentialRowCursorFactory restarts at key 0 on
        // every frame, so its key order holds only within a frame.
        this.followedOrderByAdvice = (orderByKeyColumn && !heapCursorUsed) || orderByTimestamp;
        this.isOrderByAdviceFollowed = followedOrderByAdvice;
    }

    @Override
    public boolean followedOrderByAdvice() {
        return isOrderByAdviceFollowed;
    }

    /**
     * The index of the key column in this factory's metadata.
     */
    public int getKeyColumnIndex() {
        return columnIndex;
    }

    /**
     * Adds the functions of the list's values to the sink, duplicates included, in no particular
     * order. They stay owned by this factory.
     */
    public void getKeyFunctions(ObjList<Function> sink) {
        for (int i = 0, n = cursorFactories.size(); i < n; i++) {
            sink.add(cursorFactories.getQuick(i).getFunction());
        }
    }

    @Override
    public int getKeyMajorColumnIndex() {
        return cursor instanceof KeyMajorPageFrameRecordCursor ? columnIndex : -1;
    }

    @Override
    public int getKeyMajorKeyCount() {
        return cursorFactories.size();
    }

    @Override
    public boolean isKeyMajorAscending() {
        // the values are sorted so when the cursor opens, see initRecordCursor()
        return cursor instanceof KeyMajorPageFrameRecordCursor && followedOrderByAdvice && orderDirection == IQueryModel.ORDER_DIRECTION_ASCENDING;
    }

    /**
     * The rest of the filter this scan applies to the rows its index selects, null for none.
     */
    public @Nullable Function getResidualFilter() {
        return filter;
    }

    @Override
    public int getKeyMajorTimestampIndex() {
        return cursor instanceof KeyMajorPageFrameRecordCursor ? keyMajorTimestampIndex : -1;
    }

    @Override
    public int getScanDirection() {
        if (partitionFrameCursorFactory.getOrder() == PartitionFrameCursorFactory.ORDER_ASC && (heapCursorUsed || isKeyMajorForward)) {
            return SCAN_DIRECTION_FORWARD;
        }
        return SCAN_DIRECTION_OTHER;
    }

    /**
     * Declares the column whose values ascend within each key of a key-major walk that reads
     * every key's rows forward, see {@link KeyMajorScanFactory#getKeyMajorTimestampIndex()}. With
     * a single key, which the walk then reads in table order, the scan is also forward as a whole:
     * the planner keeps the designated timestamp in the metadata.
     *
     * @param timestampIndex the designated timestamp's index in this factory's metadata
     * @param singleKey      whether the scan has a single key
     */
    public void setKeyMajorTimestampIndex(int timestampIndex, boolean singleKey) {
        this.keyMajorTimestampIndex = timestampIndex;
        this.isKeyMajorForward = singleKey && timestampIndex > -1;
    }

    /**
     * Sets what {@link #followedOrderByAdvice()} answers, for a key-major walk the planner chose
     * for a window rather than for an ORDER BY: the walk then follows no advice the consumer gave.
     */
    public void setOrderByAdviceFollowed(boolean followed) {
        this.isOrderByAdviceFollowed = followed;
    }

    @Override
    public boolean hasDistinctKeys() {
        // findDuplicates() leaves each distinct value once in the keys the walk visits, and
        // distinct values are distinct symbol keys
        return true;
    }

    // The per-key index cursors walk forward, so the heap cursor merges the rows of an ascending frame in row id
    // order, a case getScanDirection() reports a forward scan for. getScanDirection() also reports forward for a
    // key-major walk of a single key, which reads that key's rows in table order.
    @Override
    public boolean hasTableScanTimestamp() {
        return isTimestampTableDesignated();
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
        if (cursor instanceof KeyMajorPageFrameRecordCursor) {
            sink.attr("keyMajor").val(true);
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
        final AbstractPageFrameRecordCursor cursor = this.cursor;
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
        failure = Misc.freeBestEffort(failure, filter);
        failure = Misc.freeBestEffort(failure, rowCursorFactory);
        failure = Misc.freeBestEffort(failure, cursor);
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
        if (filter != null) {
            filter.init(cursor, sqlExecutionContext);
        }
        return cursor;
    }
}
