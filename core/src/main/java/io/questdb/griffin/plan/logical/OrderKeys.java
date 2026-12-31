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

import io.questdb.std.FiberLocal;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The keys of an order that a consumer asks a plan for, on their way down to the plan that starts the order of the rows,
 * see {@link PhysicalProperties#deliveredKeys}: the columns that carry them in the plan at hand, without those that hold
 * one value in all rows. That plan compares them with the keys of its own order, see {@link #begin}.
 */
final class OrderKeys {
    private static final FiberLocal<ObjList<OrderKeys>> SCRATCH = new FiberLocal<>(ObjList::new);
    // stands for the column of a key that holds one value in all rows
    private static final int PINNED = -1;
    private final IntList columns = new IntList();
    private final ObjList<SortDirection> directions = new ObjList<>();
    // columns of the plan at hand that filters above pinned to a single value, when isPinnable holds
    private final IntList pinned = new IntList();
    // whether an equality on the way down pins a key
    private boolean isPinnable;
    // 1 when the matched keys that no filter pins go in the directions of the order, -1 in the reverse of them, 0 without any
    private int match;
    // the leading keys that the plan at hand delivers
    private int matched;

    static OrderKeys scratch(int depth) {
        final ObjList<OrderKeys> list = SCRATCH.get();
        while (list.size() <= depth) {
            list.add(new OrderKeys());
        }
        return list.getQuick(depth);
    }

    /**
     * Compares the keys with those of the plan at hand from here on, which {@link #next} takes in their order.
     */
    void begin() {
        match = 0;
        matched = 0;
        skipPinned();
    }

    void copyOf(OrderKeys other) {
        columns.clear();
        columns.addAll(other.columns);
        directions.clear();
        directions.addAll(other.directions);
        pinned.clear();
        pinned.addAll(other.pinned);
        isPinnable = other.isPinnable;
    }

    /**
     * Stops equalities below an operator that may synthesize new key values (such as a SAMPLE BY or FILL with FROM/TO)
     * from pinning a key to a single value.
     */
    void disablePinning() {
        isPinnable = false;
    }

    /**
     * The keys that the plan at hand delivers, see {@link PhysicalProperties#deliveredKeys}, with its rows in the order of
     * the keys that {@link #next} took, or in the reverse of it.
     */
    int end(boolean isBackward) {
        return match < 0 && !isBackward || match > 0 && isBackward ? -matched : matched;
    }

    /**
     * The column of the key that {@link #next} matches next, while there is one.
     */
    int first() {
        return columns.getQuick(matched);
    }

    /**
     * Whether a key is left that is not pinned.
     */
    boolean isOpen() {
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (columns.getQuick(i) != PINNED) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether {@code column} of the plan at hand was pinned to a single value by a filter above it.
     */
    boolean isPinned(int column) {
        return column >= 0 && pinned.contains(column);
    }

    /**
     * Follows the keys from a plan with the columns {@code output} to its input with the columns {@code input}, which it
     * passes on by their ids, or by their positions. The keys end at the first one that is no column of the input.
     */
    void move(OutputSchema output, OutputSchema input, boolean isPositional) {
        for (int i = 0; i < columns.size(); i++) {
            final int column = columns.getQuick(i);
            if (column != PINNED) {
                final int source = isPositional ? column : input.getColumnIndexById(output.getColumnId(column));
                if (source < 0 || input.getColumnType(source) != output.getColumnType(column)) {
                    columns.setPos(i);
                    break;
                }
                columns.setQuick(i, source);
            }
        }
        int kept = 0;
        for (int i = 0, n = pinned.size(); i < n; i++) {
            final int column = pinned.getQuick(i);
            final int source = isPositional ? column : input.getColumnIndexById(output.getColumnId(column));
            if (source >= 0 && input.getColumnType(source) == output.getColumnType(column)) {
                pinned.setQuick(kept++, source);
            }
        }
        pinned.setPos(kept);
    }

    /**
     * Follows the keys from a shared read to its producer target via {@link ReadPlan#getTargetColumnIds()}.
     */
    void moveRead(ReadPlan read) {
        final OutputSchema output = read.getOutput();
        final OutputSchema targetOutput = read.getTarget().getOutput();
        final IntList targetIds = read.getTargetColumnIds();
        for (int i = 0; i < columns.size(); i++) {
            final int column = columns.getQuick(i);
            if (column != PINNED) {
                final int source = targetOutput.getColumnIndexById(targetIds.getQuick(column));
                if (source < 0 || targetOutput.getColumnType(source) != output.getColumnType(column)) {
                    columns.setPos(i);
                    break;
                }
                columns.setQuick(i, source);
            }
        }
        int kept = 0;
        for (int i = 0, n = pinned.size(); i < n; i++) {
            final int column = pinned.getQuick(i);
            final int source = targetOutput.getColumnIndexById(targetIds.getQuick(column));
            if (source >= 0 && targetOutput.getColumnType(source) == output.getColumnType(column)) {
                pinned.setQuick(kept++, source);
            }
        }
        pinned.setPos(kept);
    }

    /**
     * Follows the first key that is not pinned, alone, from {@code column} of the plan at hand to {@code source} of its
     * input, -1 for none; a key of another column ends the keys.
     */
    void moveFirst(int column, int source) {
        pinned.clear();
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (columns.getQuick(i) != PINNED) {
                if (columns.getQuick(i) == column && source >= 0) {
                    int end = i + 1;
                    while (end < n && columns.getQuick(end) == PINNED) {
                        end++;
                    }
                    columns.setPos(end);
                    columns.setQuick(i, source);
                } else {
                    columns.setPos(i);
                }
                return;
            }
        }
    }

    /**
     * Follows the keys through {@code project}. A key that it computes by calls that keep the order of a column, see
     * {@link LogicalPlans#orderSourceColumnId}, is the last non-pinned one: rows with one value of it may differ in the
     * column, while consecutive trailing pinned keys hold a single value in all surviving rows.
     */
    void moveThrough(ProjectPlan project) {
        final OutputSchema output = project.getOutput();
        final OutputSchema childOutput = project.getChild().getOutput();
        for (int i = 0; i < columns.size(); i++) {
            final int column = columns.getQuick(i);
            if (column != PINNED) {
                final int source = childOutput.getColumnIndexById(LogicalPlans.orderSourceColumnId(project, output.getColumnId(column)));
                if (source < 0) {
                    columns.setPos(i);
                    break;
                }
                columns.setQuick(i, source);
                if (!(project.getExpressions().getQuick(column) instanceof ColumnExpression passed)
                        || passed.isCast()
                        || passed.getDataType() != output.getColumnType(column)
                        || childOutput.getColumnType(source) != output.getColumnType(column)) {
                    int end = i + 1;
                    while (end < columns.size() && columns.getQuick(end) == PINNED) {
                        end++;
                    }
                    columns.setPos(end);
                    break;
                }
            }
        }
        int kept = 0;
        for (int i = 0, n = pinned.size(); i < n; i++) {
            final int column = pinned.getQuick(i);
            if (project.getExpressions().getQuick(column) instanceof ColumnExpression passed
                    && !passed.isCast()
                    && passed.getDataType() == output.getColumnType(column)) {
                final int source = childOutput.getColumnIndexById(passed.getColumnId());
                if (source >= 0 && childOutput.getColumnType(source) == output.getColumnType(column)) {
                    pinned.setQuick(kept++, source);
                }
            }
        }
        pinned.setPos(kept);
    }

    /**
     * Follows the keys from the columns of {@code scan} to those of its table.
     */
    void moveToTable(ScanPlan scan) {
        final IntList sourceIndexes = scan.getSourceColumnIndexes();
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (columns.getQuick(i) != PINNED) {
                columns.setQuick(i, sourceIndexes.getQuick(columns.getQuick(i)));
            }
        }
        for (int i = 0, n = pinned.size(); i < n; i++) {
            pinned.setQuick(i, sourceIndexes.getQuick(pinned.getQuick(i)));
        }
    }

    /**
     * Takes the next key of the plan at hand. False when that is none of the keys that the consumer asks for next, or goes in
     * the other direction than the keys before it.
     */
    boolean next(int column, SortDirection direction) {
        if (matched == columns.size() || columns.getQuick(matched) != column) {
            return false;
        }
        final int match = directions.getQuick(matched) == direction ? 1 : -1;
        if (match == -this.match) {
            return false;
        }
        this.match = match;
        matched++;
        skipPinned();
        return true;
    }

    /**
     * The order of the values of one column of the plan at hand, ascending, which no filter pins: a column of one value has
     * the order that its place among the keys of the plan gives it, or none.
     */
    OrderKeys of(int column) {
        columns.clear();
        columns.add(column);
        directions.clear();
        directions.add(SortDirection.ASCENDING);
        pinned.clear();
        isPinnable = false;
        return this;
    }

    /**
     * The keys in the columns {@code columnIds} of {@code plan}, each in its direction, up to the first one that it does not
     * have.
     */
    OrderKeys of(LogicalPlan plan, IntList columnIds, ObjList<SortDirection> directions) {
        begin(directions);
        for (int i = 0, n = columnIds.size(); i < n; i++) {
            final int columnId = columnIds.getQuick(i);
            final int column = columnId < 0 ? -1 : plan.getOutput().getColumnIndexById(columnId);
            if (column < 0) {
                break;
            }
            columns.add(column);
        }
        return this;
    }

    /**
     * The keys in the columns {@code columnIds} of {@code top}, by the columns of the table that {@code scan} reads, up to
     * the first one that {@code top} does not pass on from there, see {@link StorageOrderProof#sourceIndex}.
     */
    OrderKeys ofTable(LogicalPlan top, ScanPlan scan, IntList columnIds, ObjList<SortDirection> directions) {
        begin(directions);
        for (int i = 0, n = columnIds.size(); i < n; i++) {
            final int column = StorageOrderProof.sourceIndex(top, scan, columnIds.getQuick(i));
            if (column < 0) {
                break;
            }
            columns.add(StorageOrderProof.isPinned(top, scan, column) ? PINNED : column);
        }
        return this;
    }

    /**
     * Pins the keys whose columns {@code predicate} over rows of {@code input} compares for equality with a constant, see
     * {@link StorageOrderProof#pinnedColumn}.
     */
    void pin(@Nullable BoundExpression predicate, LogicalPlan input) {
        if (!isPinnable || !(predicate instanceof FunctionExpression call)) {
            return;
        }
        if (call.isAnd()) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                pin(call.argumentAt(i), input);
            }
            return;
        }
        final ColumnExpression pinnedColumn = StorageOrderProof.pinnedColumn(call);
        if (pinnedColumn != null) {
            final int column = input.getOutput().getColumnIndexById(pinnedColumn.getColumnId());
            if (column >= 0) {
                if (!pinned.contains(column)) {
                    pinned.add(column);
                }
                for (int i = 0, n = columns.size(); i < n; i++) {
                    if (columns.getQuick(i) == column) {
                        columns.setQuick(i, PINNED);
                    }
                }
            }
        }
    }

    int size() {
        return columns.size();
    }

    private void begin(ObjList<SortDirection> directions) {
        columns.clear();
        this.directions.clear();
        this.directions.addAll(directions);
        pinned.clear();
        isPinnable = true;
    }

    private void skipPinned() {
        while (matched < columns.size() && columns.getQuick(matched) == PINNED) {
            matched++;
        }
    }
}
