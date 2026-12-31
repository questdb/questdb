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


package io.questdb.griffin.plan.logical;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.StorageOrder;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Proves the order a scan emits its rows in from the order its table keeps them in, see {@link StorageOrder}. A scan
 * that keeps the stored order, see {@link #keepsStoredOrder}, orders its rows by the column of a key when every key
 * before it holds a single value among them: a key the plan pins, see {@link #isPinned}, ties all the rows, so the
 * keys after it order them. Only the column of a key a scan reads, carried unchanged, keeps the key's order; the
 * designated timestamp of a time series is one such key, see {@link StorageOrder#ofDesignatedTimestamp}.
 * <p>
 * The order a scan is declared to read its rows in adds the scan's own designated timestamp to the stored order: a
 * TIMESTAMP clause that designates another column asserts that the column ascends in the order the scan reads its rows
 * in, see {@link #declaredReadDirection}. The planner trusts the assertion where it picks how a scan reads, not where it
 * proves an order from the storage.
 */
public final class StorageOrderProof {

    private StorageOrderProof() {
    }

    /**
     * Whether the scan emits its rows in the order the table keeps them in, or its reverse: the order holds across the
     * table, and the scan's access path, once decided, keeps it, see {@link ScanPlan#isTimestampDropped()}. Before
     * access path planning decides it, the planner plans the scan's consumers for the stored order, which access path
     * planning then keeps where the consumers request it.
     */
    public static boolean keepsStoredOrder(ScanPlan scan) {
        final StorageOrder order = scan.getStorageOrder();
        return order.isGlobal() && order.getKeyCount() > 0 && (!isAccessPathDecided(scan) || !scan.isTimestampDropped());
    }

    /**
     * The scan whose rows {@code plan} emits in their order, with their columns unchanged, through filters, LIMITs,
     * projections and sorts that keep their input's order, once operator planning decides it; null when the plan reads
     * no such scan.
     */
    public static @Nullable ScanPlan orderBase(LogicalPlan plan) {
        while (true) {
            switch (plan) {
                case ScanPlan scan -> {
                    return scan;
                }
                case FilterPlan _, LimitPlan _, ProjectPlan _ -> plan = plan.inputAt(0);
                case SortPlan sort when sort.isPhysicalFactReadable() && sort.getAlgorithm() != null && sort.getAlgorithm().isInputOrder() ->
                        plan = sort.getChild();
                default -> {
                    return null;
                }
            }
        }
    }

    /**
     * True when the scan's rows, read in the order the table keeps them in, are ordered lexicographically by the
     * columns {@code columnIds} of {@code plan}'s output in {@code directions}, with {@code isBackward} the read in the
     * reverse order: a key the plan pins can be left out of the requested keys and of the stored ones. {@code plan}
     * reads the scan, see {@link #orderBase}, and passes its columns unchanged.
     */
    public static boolean isStoredOrder(LogicalPlan plan, ScanPlan scan, IntList columnIds, ObjList<SortDirection> directions, boolean isBackward) {
        return keepsStoredOrder(scan)
                && storedKeys(plan, scan, OrderKeys.scratch(0).ofTable(plan, scan, columnIds, directions), isBackward) == columnIds.size();
    }

    /**
     * The position of the first of the keys {@code columnIds} of {@code plan}'s output that no predicate pins, see
     * {@link #isPinned}: the key whose order decides the order of the rows that the pinned keys tie; -1 when every key
     * is pinned. {@code plan} reads the scan, see {@link #orderBase}, and a read of the scan's stored order delivers
     * the keys, see {@link #readDirection(LogicalPlan, ScanPlan, IntList, ObjList)}, so each carries a table column.
     */
    public static int firstUnpinnedKey(LogicalPlan plan, ScanPlan scan, IntList columnIds) {
        for (int i = 0, n = columnIds.size(); i < n; i++) {
            final int sourceIndex = sourceIndex(plan, scan, columnIds.getQuick(i));
            assert sourceIndex >= 0 : "a key of the stored order carries a table column";
            if (!isPinned(plan, scan, sourceIndex)) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Whether a predicate between {@code top} and the scan it reads, see {@link #orderBase}, or the scan's own residual,
     * keeps only rows that hold a single value in the table column at {@code sourceIndex}: a conjunct compares the
     * column, passed on unchanged, for equality with a value that is constant for the execution, see
     * {@link #pinnedColumn}.
     */
    public static boolean isPinned(LogicalPlan top, ScanPlan scan, int sourceIndex) {
        if (isAccessPathDecided(scan)) {
            if (sourceIndex >= 0 && sourceIndex == scan.getNativeTimestampSourceIndex()
                    && scan.getIntervalScan() == ScanPlan.IntervalScan.STATIC) {
                final LongList intervals = scan.getStaticIntervals();
                if (intervals.size() == 2 && intervals.getQuick(0) == intervals.getQuick(1)) {
                    return true;
                }
            }
            if (isPinnedBy(scan.getResidual(), scan, scan, sourceIndex)) {
                return true;
            }
        }
        for (LogicalPlan plan = top; plan != scan; plan = plan.inputAt(0)) {
            if (plan instanceof FilterPlan filter && isPinnedBy(filter.getPredicate(), filter.getChild(), scan, sourceIndex)) {
                return true;
            }
        }
        return false;
    }

    /**
     * The column an equality pins to a single value, see {@link #isExactEquality}: the column it compares with a value
     * that is constant for the execution; null for any other call.
     */
    public static @Nullable ColumnExpression pinnedColumn(FunctionExpression call) {
        if (!call.isEquality()) {
            return null;
        }
        assert call.getArgumentCount() == 2 : "an equality compares two values";
        final BoundExpression left = call.argumentAt(0);
        final BoundExpression right = call.argumentAt(1);
        final ColumnExpression column;
        final BoundExpression value;
        if (left instanceof ColumnExpression leftColumn) {
            column = leftColumn;
            value = right;
        } else if (right instanceof ColumnExpression rightColumn) {
            column = rightColumn;
            value = left;
        } else {
            return null;
        }
        return isUnchanged(column) && value.isConstantOrRuntimeConstant() && !value.isVolatile()
                && isExactEquality(column.getDataType(), value.getDataType())
                ? column : null;
    }

    /**
     * The table column the column {@code columnId} of {@code plan}'s output carries unchanged from the scan it reads,
     * see {@link #orderBase}, -1 when it carries none, and for {@code columnId} -1, which names no column. A projection
     * that converts the columns of an UPDATE, see {@link ProjectPlan#hasUpdateConversions()}, may give a column
     * reference a type of its own, which carries none.
     */
    public static int sourceIndex(LogicalPlan plan, ScanPlan scan, int columnId) {
        while (plan != scan) {
            if (plan instanceof ProjectPlan project) {
                final int index = project.getOutput().getColumnIndexById(columnId);
                if (index < 0 || !(project.getExpressions().getQuick(index) instanceof ColumnExpression column) || !isUnchanged(column)
                        || column.getDataType() != project.getOutput().getColumnType(index)) {
                    return -1;
                }
                columnId = column.getColumnId();
            }
            plan = plan.inputAt(0);
        }
        final int index = scan.getOutput().getColumnIndexById(columnId);
        if (index >= 0) {
            return scan.getSourceColumnIndexes().getQuick(index);
        }
        return columnId >= 0 && columnId == scan.getNativeTimestampColumnId() ? scan.getNativeTimestampSourceIndex() : -1;
    }

    /**
     * The direction in which to read the rows of each index key so that they come out in {@code direction} by the
     * column {@code columnId} of the scan's output, as the scan is declared to read them: the read of
     * {@link #keyRowsReadDirection}, or, see {@link #declaredReadDirection}, the read the scan's designated timestamp
     * asks for; null otherwise.
     */
    public static @Nullable SortDirection declaredKeyRowsReadDirection(ScanPlan scan, int columnId, SortDirection direction) {
        return declared(scan, columnId, direction, keyRowsReadDirection(scan, scan, columnId, direction));
    }

    /**
     * The direction in which to read the scan's rows so that they come out in {@code direction} by the column
     * {@code columnId} of {@code top}'s output, as the scan is declared to read them: the read of the stored order that
     * delivers it, see {@link #readDirection(LogicalPlan, ScanPlan, int, SortDirection)}, or, for the scan's own
     * designated timestamp, which ascends in the order the scan reads its rows in as its declaration asserts, the read
     * in {@code direction}; null otherwise. {@code top} is the scan or a filter over it, which passes on its columns.
     */
    public static @Nullable SortDirection declaredReadDirection(LogicalPlan top, ScanPlan scan, int columnId, SortDirection direction) {
        return declared(scan, columnId, direction, readDirection(top, scan, columnId, direction));
    }

    /**
     * The direction in which rows read in the order the table keeps them in come out by the table column at
     * {@code sourceIndex}, whatever the access path reads: the direction of the column's key in an order that holds
     * across the table, when every key before it is pinned between {@code top} and the scan, see {@link #isPinned};
     * null when that order does not order the rows by the column. {@code top} reads the scan, see {@link #orderBase}.
     */
    public static @Nullable SortDirection keyDirection(LogicalPlan top, ScanPlan scan, int sourceIndex) {
        final StorageOrder order = scan.getStorageOrder();
        final int key = sourceIndex < 0 || !order.isGlobal() ? -1 : order.indexOf(sourceIndex);
        if (key < 0) {
            return null;
        }
        for (int i = 0; i < key; i++) {
            if (!isPinned(top, scan, order.getColumnIndex(i))) {
                return null;
            }
        }
        return order.isDescending(key) ? SortDirection.DESCENDING : SortDirection.ASCENDING;
    }

    /**
     * The direction in which to read the rows of each index key, which the index keeps in the order the table keeps
     * them in, so that they come out in {@code direction} by the column {@code columnId} of {@code top}'s output, see
     * {@link #keyDirection}: ascending reads them in that order and descending in its reverse; null when no read of
     * that order delivers it. {@code top} reads the scan, see {@link #orderBase}.
     */
    public static @Nullable SortDirection keyRowsReadDirection(LogicalPlan top, ScanPlan scan, int columnId, SortDirection direction) {
        return readDirection(keyDirection(top, scan, sourceIndex(top, scan, columnId)), direction);
    }

    /**
     * The direction in which to read the scan's rows, in the order the table keeps them in, so that they come out
     * ordered lexicographically by the columns {@code columnIds} of {@code plan}'s output in {@code directions}, see
     * {@link #isStoredOrder}: ascending reads them in the stored order, and descending in its reverse where only that
     * read delivers the order; null when neither does. {@code plan} reads the scan, see {@link #orderBase}.
     */
    public static @Nullable SortDirection readDirection(LogicalPlan plan, ScanPlan scan, IntList columnIds, ObjList<SortDirection> directions) {
        if (!keepsStoredOrder(scan)) {
            return null;
        }
        final int keys = storedKeys(plan, scan, OrderKeys.scratch(0).ofTable(plan, scan, columnIds, directions), false);
        return Math.abs(keys) < columnIds.size() ? null : keys < 0 ? SortDirection.DESCENDING : SortDirection.ASCENDING;
    }

    /**
     * The direction in which to read the scan's rows, in the order the table keeps them in, so that they come out in
     * {@code direction} by the column {@code columnId} of {@code top}'s output, see {@link #storedDirection}: ascending
     * reads them in the stored order and descending in its reverse; null when no read of the stored order delivers
     * that order. {@code top} reads the scan, see {@link #orderBase}.
     */
    public static @Nullable SortDirection readDirection(LogicalPlan top, ScanPlan scan, int columnId, SortDirection direction) {
        return readDirection(storedDirection(top, scan, sourceIndex(top, scan, columnId)), direction);
    }

    /**
     * The direction in which the scan's rows, read in the order the table keeps them in, come out by the table column
     * at {@code sourceIndex}: the direction of the column's key, see {@link #keyDirection}, when the scan keeps the
     * stored order, see {@link #keepsStoredOrder}; null otherwise.
     */
    public static @Nullable SortDirection storedDirection(LogicalPlan top, ScanPlan scan, int sourceIndex) {
        return keepsStoredOrder(scan) ? keyDirection(top, scan, sourceIndex) : null;
    }

    /**
     * How many of the leading {@code keys}, columns of the table, the rows of the scan have in the order the table keeps
     * them in, or, with {@code isBackward}, in the reverse of it, see {@link PhysicalProperties#deliveredKeys}. A key of the
     * table that a predicate between {@code top} and the scan pins, see {@link #isPinned}, can be left out.
     */
    static int storedKeys(LogicalPlan top, ScanPlan scan, OrderKeys keys, boolean isBackward) {
        final StorageOrder order = scan.getStorageOrder();
        keys.begin();
        for (int i = 0, n = order.getKeyCount(); i < n; i++) {
            final int column = order.getColumnIndex(i);
            if (!keys.next(column, order.isDescending(i) ? SortDirection.DESCENDING : SortDirection.ASCENDING)
                    && !keys.isPinned(column) && !isPinned(top, scan, column)) {
                break;
            }
        }
        return keys.end(isBackward);
    }

    /**
     * Whether access path planning has decided how the scan reads the table: until then, the predicates over the scan
     * are filters above it, and the scan has no residual.
     */
    static boolean isAccessPathDecided(ScanPlan scan) {
        return scan.isPhysicalFactReadable() && scan.getAccessPath() != null;
    }

    /**
     * Whether an equality of {@code columnType}, the type of a column, with a value of {@code valueType} keeps only rows
     * whose column values are all the same value, as the sort compares them: an exact comparison of values of one type
     * or one family, where a text column compares with a CHAR, such as the literal {@code 'q'}, as with its text. A
     * floating-point equality admits values within its tolerance, and -0.0 equals 0.0; a value of another type, such as
     * a text a bind variable gives a timestamp, pins nothing, whatever the comparison converts it to.
     */
    private static boolean isExactEquality(int columnType, int valueType) {
        final short column = ColumnType.tagOf(columnType);
        final short value = ColumnType.tagOf(valueType);
        return switch (column) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG ->
                    value == ColumnType.BYTE || value == ColumnType.SHORT || value == ColumnType.INT || value == ColumnType.LONG;
            case ColumnType.SYMBOL, ColumnType.STRING, ColumnType.VARCHAR ->
                    value == ColumnType.SYMBOL || value == ColumnType.STRING || value == ColumnType.VARCHAR || value == ColumnType.CHAR;
            case ColumnType.BOOLEAN, ColumnType.CHAR, ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.UUID,
                 ColumnType.IPv4,
                 ColumnType.LONG128, ColumnType.LONG256 -> columnType == valueType;
            default -> false;
        };
    }

    private static @Nullable SortDirection declared(ScanPlan scan, int columnId, SortDirection direction, @Nullable SortDirection read) {
        return read != null || columnId != scan.getOutput().getTimestampColumnId() ? read : direction;
    }

    /**
     * The direction in which to read rows that come out in {@code stored} so that they come out in {@code direction}:
     * ascending when the two agree, descending when they do not; null when the rows come out in no order.
     */
    private static @Nullable SortDirection readDirection(@Nullable SortDirection stored, SortDirection direction) {
        return stored == null ? null : stored == direction ? SortDirection.ASCENDING : SortDirection.DESCENDING;
    }

    /**
     * Whether the reference reads the column itself, see {@link ColumnExpression#isDirectReference()}: a CAST of the
     * column, even to its own type, is no such reference.
     */
    private static boolean isUnchanged(ColumnExpression column) {
        return column.isDirectReference();
    }

    private static boolean isPinnedBy(@Nullable BoundExpression predicate, LogicalPlan input, ScanPlan scan, int sourceIndex) {
        if (!(predicate instanceof FunctionExpression call)) {
            return false;
        }
        if (call.isAnd()) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (isPinnedBy(call.argumentAt(i), input, scan, sourceIndex)) {
                    return true;
                }
            }
            return false;
        }
        final ColumnExpression column = pinnedColumn(call);
        return column != null && sourceIndex(input, scan, column.getColumnId()) == sourceIndex;
    }
}
