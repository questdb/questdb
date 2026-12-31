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
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * A compilation-owned expression description. Populate before publication and do
 * not change it until pool reset; rewrites acquire a replacement expression.
 */
public abstract sealed class BoundExpression implements Mutable
        permits BindVariableExpression, ColumnExpression, ConstantExpression, CursorExpression, FunctionExpression, OuterColumnExpression, TypeExpression {
    /**
     * The aggregate function of the call requires its input in ascending designated timestamp order.
     */
    public static final int ASCENDING_TIMESTAMP = 512;
    /**
     * The aggregate function of the call supports batch computation over contiguous column buffers.
     */
    public static final int BATCH_COMPUTATION = 131072;
    public static final int CONSTANT = 1;
    /**
     * The window function of the call relies on the designated timestamp of its input: its factory read the timestamp
     * or whether the window orders by it. The binder records it from the window context, the function does not report
     * it.
     */
    public static final int DESIGNATED_TIMESTAMP = 4096;
    /**
     * The aggregate function of the call can stop reading its input early.
     */
    public static final int EARLY_EXIT = 256;
    /**
     * The aggregate function of the call is one the fused hash join GROUP BY computes over arguments of the types the
     * call passes: {@link io.questdb.griffin.engine.functions.groupby.HashJoinGroupByAggregates} names the class its
     * factory builds for them, and the function the factory builds agrees.
     */
    public static final int HASH_JOIN_FUSIBLE = 262144;
    /**
     * The window function of the call needs more than one pass over its input.
     */
    public static final int MULTI_PASS = 64;
    public static final int NON_DETERMINISTIC = 4;
    /**
     * The function, or a function under it, does not support parallel execution.
     */
    public static final int NO_PARALLELISM = 128;
    /**
     * The function, or a function under it, does not support random access to its records.
     */
    public static final int NO_RANDOM_ACCESS = 32;
    /**
     * The window function of the call requires its input in the order of its window, which orders by the designated
     * timestamp: its factory read whether the window orders by it. The binder records it from the window context, the
     * function does not report it.
     */
    public static final int ORDERED_INPUT = 8192;
    /**
     * The function, or a function under it, returns random values.
     */
    public static final int RANDOM = 16;
    /**
     * The window function of the call can enumerate the rows its BOOLEAN result keeps, so the light cached window
     * factory can select them itself.
     */
    public static final int ROW_SELECTING = 2048;
    public static final int RUNTIME_CONSTANT = 2;
    /**
     * The aggregate function of the call keeps a fixed-size state in its map value, which a copy of the map value holds
     * whole.
     */
    public static final int SCALAR_STATE = 32768;
    /**
     * The aggregate function of the call keeps all of a group's state in the group's map value, so a stream GROUP BY
     * may copy and merge that state and release it at once.
     */
    public static final int SELF_CONTAINED_STATE = 16384;
    public static final int STABLE_WITHIN_EXECUTION = 8;
    /**
     * The window or aggregate function of the call returns the keys of a static symbol table, see
     * {@link io.questdb.griffin.engine.functions.SymbolFunction#isSymbolTableStatic}, which the factory computing its column reports for that column.
     */
    public static final int STATIC_SYMBOL_TABLE = 65536;
    /**
     * The aggregate function of the call requires the designated timestamp of its input as its second argument.
     */
    public static final int TIMESTAMP_ARGUMENT = 1024;
    /**
     * The aggregate function of the call has a vector implementation, which a vector GROUP BY runs over the column the
     * call passes, of the type it passes, or over every row for {@code count()}, see
     * {@link io.questdb.griffin.engine.groupby.vect.VectorAggregateConstructors}. The function the factory builds does
     * not report it.
     */
    public static final int VECTOR_AGGREGATE = 524288;
    private static final int IN_ALL_SET_THRESHOLD = 16;
    private int dataType = ColumnType.UNDEFINED;
    // Expression sub-queries dropped by folding into this expression during a view definition compile.
    // Lazily created only on that path; clear() empties the list for pooled reuse.
    private @Nullable ObjList<Subquery> foldedSubqueries;
    private int functionFlags;
    // Column ids dropped by folding an IN ALL-dependent expression into this expression during a view definition
    // compile. Discarded automatically if an enclosing plain constant absorbs this expression.
    // The first inAllFoldedColumnCount elements belong to this expression; any trailing elements belong to a
    // conjunction that extended it via FunctionExpression.ofConjunction().
    private int inAllFoldedColumnCount;
    private @Nullable IntHashSet inAllFoldedColumnSet;
    private @Nullable IntList inAllFoldedColumns;
    private @Nullable IntList ownInAllFoldedColumns;
    private int position = -1;

    /**
     * The nesting depth of the expression, as the parser counts it for {@code cairo.sql.expression.max.depth}: the
     * number of calls on the longest path from the expression down to a leaf, 0 for a leaf. Past {@code cap} it stops
     * counting and returns {@code cap + 1}, so it never descends more than {@code cap + 1} levels.
     */
    public static int depth(BoundExpression expression, int cap) {
        if (!(expression instanceof FunctionExpression call)) {
            return 0;
        }
        if (cap == 0) {
            return 1;
        }
        int deepest = 0;
        for (int i = 0, n = call.getArgumentCount(); i < n && deepest < cap; i++) {
            final BoundExpression argument = call.argumentAt(i);
            if (argument != null) {
                deepest = Math.max(deepest, depth(argument, cap - 1));
            }
        }
        return deepest + 1;
    }

    public void addFoldedSubquery(Subquery subquery) {
        if (foldedSubqueries == null) {
            foldedSubqueries = new ObjList<>(1);
        }
        if (foldedSubqueries.indexOf(subquery) < 0) {
            foldedSubqueries.add(subquery);
        }
    }

    public void addInAllFoldedColumn(int columnId) {
        if (inAllFoldedColumns == null) {
            if (ownInAllFoldedColumns == null || ownInAllFoldedColumns.size() > 0) {
                ownInAllFoldedColumns = new IntList(2);
            }
            inAllFoldedColumns = ownInAllFoldedColumns;
            inAllFoldedColumns.add(columnId);
            inAllFoldedColumnCount = 1;
            return;
        }
        if (inAllFoldedColumns.size() != inAllFoldedColumnCount) {
            detachSharedInAllFoldedColumns();
        }
        if (inAllFoldedColumnSet != null && inAllFoldedColumnSet.size() > 0) {
            if (inAllFoldedColumnSet.add(columnId)) {
                inAllFoldedColumns.add(columnId);
                inAllFoldedColumnCount++;
            }
            return;
        }
        if (inAllFoldedColumnCount >= IN_ALL_SET_THRESHOLD) {
            populateInAllColumnSet();
            if (inAllFoldedColumnSet.add(columnId)) {
                inAllFoldedColumns.add(columnId);
                inAllFoldedColumnCount++;
            }
            return;
        }
        if (inAllFoldedColumns.indexOf(columnId, 0, inAllFoldedColumnCount) < 0) {
            inAllFoldedColumns.add(columnId);
            inAllFoldedColumnCount++;
        }
    }

    @Override
    public void clear() {
        dataType = ColumnType.UNDEFINED;
        if (foldedSubqueries != null) {
            foldedSubqueries.clear();
        }
        functionFlags = 0;
        if (ownInAllFoldedColumns != null) {
            ownInAllFoldedColumns.clearAndTrim(OutputSchema.MAX_RETAINED_CAPACITY);
        }
        inAllFoldedColumns = ownInAllFoldedColumns;
        inAllFoldedColumnCount = 0;
        inAllFoldedColumnSet = null;
        position = -1;
    }

    public void clearInAllFoldedColumns() {
        if (ownInAllFoldedColumns != null
                && inAllFoldedColumns == ownInAllFoldedColumns
                && ownInAllFoldedColumns.size() == inAllFoldedColumnCount) {
            ownInAllFoldedColumns.clearAndTrim(OutputSchema.MAX_RETAINED_CAPACITY);
            inAllFoldedColumns = ownInAllFoldedColumns;
        } else {
            inAllFoldedColumns = null;
        }
        inAllFoldedColumnCount = 0;
        inAllFoldedColumnSet = null;
    }

    public void copyFoldedSubqueriesFrom(BoundExpression other) {
        final ObjList<Subquery> source = other.foldedSubqueries;
        if (source == null || source.size() == 0) {
            return;
        }
        if (foldedSubqueries == null) {
            foldedSubqueries = new ObjList<>(source.size());
        }
        if (foldedSubqueries.size() == 0) {
            foldedSubqueries.addAll(source);
        } else {
            for (int i = 0, n = source.size(); i < n; i++) {
                addFoldedSubquery(source.getQuick(i));
            }
        }
    }

    public void copyInAllFoldedColumnsFrom(BoundExpression other) {
        final int sourceCount = other.inAllFoldedColumnCount;
        if (sourceCount == 0) {
            return;
        }
        final IntList source = other.inAllFoldedColumns;
        assert source != null;
        if (inAllFoldedColumnCount == 0) {
            if (inAllFoldedColumns == null) {
                if (ownInAllFoldedColumns == null || ownInAllFoldedColumns.size() > 0) {
                    ownInAllFoldedColumns = new IntList(Math.min(sourceCount, OutputSchema.MAX_RETAINED_CAPACITY));
                }
                inAllFoldedColumns = ownInAllFoldedColumns;
            } else if (inAllFoldedColumns.size() != 0) {
                detachSharedInAllFoldedColumns();
            }
            for (int i = 0; i < sourceCount; i++) {
                inAllFoldedColumns.add(source.getQuick(i));
            }
            inAllFoldedColumnCount = sourceCount;
        } else {
            for (int i = 0; i < sourceCount; i++) {
                addInAllFoldedColumn(source.getQuick(i));
            }
        }
    }

    /**
     * The columns of the rows of a cursor whose plan binding knows, a sub-query's. Null for any other expression, a
     * cursor call included: its function reports its columns once it is instantiated.
     */
    public @Nullable OutputSchema getCursorOutput() {
        return null;
    }

    public int getDataType() {
        return dataType;
    }

    public @Nullable ObjList<Subquery> getFoldedSubqueries() {
        return foldedSubqueries;
    }

    public int getFunctionFlags() {
        return functionFlags;
    }

    public int getInAllFoldedColumn(int index) {
        assert index < inAllFoldedColumnCount && inAllFoldedColumns != null;
        return inAllFoldedColumns.getQuick(index);
    }

    public int getInAllFoldedColumnCount() {
        return inAllFoldedColumnCount;
    }

    public @Nullable IntList getInAllFoldedColumns() {
        if (inAllFoldedColumns == null || inAllFoldedColumns.size() == inAllFoldedColumnCount) {
            return inAllFoldedColumns;
        }
        final IntList list = new IntList(inAllFoldedColumnCount);
        for (int i = 0; i < inAllFoldedColumnCount; i++) {
            list.add(inAllFoldedColumns.getQuick(i));
        }
        return list;
    }

    @TestOnly
    public int getRetainedInAllFoldedColumnsCapacity() {
        return ownInAllFoldedColumns != null ? ownInAllFoldedColumns.capacity() : 0;
    }

    public boolean hasFoldedSubqueries() {
        return foldedSubqueries != null && foldedSubqueries.size() > 0;
    }

    public boolean hasInAllFoldedColumns() {
        return inAllFoldedColumnCount > 0;
    }

    @TestOnly
    public boolean hasRetainedInAllFoldedColumnSet() {
        return inAllFoldedColumnSet != null;
    }

    public int getPosition() {
        return position;
    }

    public boolean isConstant() {
        return (functionFlags & CONSTANT) != 0;
    }

    public boolean isConstantOrRuntimeConstant() {
        return (functionFlags & (CONSTANT | RUNTIME_CONSTANT)) != 0;
    }

    public boolean isRuntimeConstant() {
        return (functionFlags & RUNTIME_CONSTANT) != 0;
    }

    /**
     * Visits the expression and then, unless the visitor skips them, the arguments of a call, depth first; returns
     * false when the visitor stops the walk.
     */
    public final boolean walk(ExpressionVisitor visitor) {
        final TreeWalk action = visitor.visit(this);
        if (action == TreeWalk.STOP) {
            return false;
        }
        if (action == TreeWalk.CONTINUE && this instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                final BoundExpression argument = call.argumentAt(i);
                if (argument != null && !argument.walk(visitor)) {
                    return false;
                }
            }
        }
        return true;
    }

    protected void configure(int dataType, int position) {
        this.dataType = dataType;
        this.position = position;
        this.functionFlags = STABLE_WITHIN_EXECUTION;
    }

    protected void configure(int dataType, int position, int functionFlags) {
        configure(dataType, position);
        this.functionFlags = functionFlags;
    }

    void shareInAllFoldedColumnsFrom(BoundExpression other) {
        if (other.inAllFoldedColumnCount == 0) {
            return;
        }
        assert other.inAllFoldedColumns != null;
        if (other.inAllFoldedColumns.size() == other.inAllFoldedColumnCount) {
            inAllFoldedColumns = other.inAllFoldedColumns;
            inAllFoldedColumnCount = other.inAllFoldedColumnCount;
            inAllFoldedColumnSet = other.inAllFoldedColumnSet;
            other.inAllFoldedColumnSet = null;
        } else {
            copyInAllFoldedColumnsFrom(other);
        }
    }

    private void detachSharedInAllFoldedColumns() {
        if (ownInAllFoldedColumns == null || ownInAllFoldedColumns.size() > 0) {
            ownInAllFoldedColumns = new IntList(Math.min(Math.max(inAllFoldedColumnCount, 2), OutputSchema.MAX_RETAINED_CAPACITY));
        }
        for (int i = 0; i < inAllFoldedColumnCount; i++) {
            ownInAllFoldedColumns.add(inAllFoldedColumns.getQuick(i));
        }
        inAllFoldedColumns = ownInAllFoldedColumns;
        inAllFoldedColumnSet = null;
    }

    private void populateInAllColumnSet() {
        if (inAllFoldedColumnSet == null) {
            inAllFoldedColumnSet = new IntHashSet(Math.min(Math.max(inAllFoldedColumnCount * 2, 32), OutputSchema.MAX_RETAINED_CAPACITY));
        }
        for (int i = 0; i < inAllFoldedColumnCount; i++) {
            inAllFoldedColumnSet.add(inAllFoldedColumns.getQuick(i));
        }
    }
}
