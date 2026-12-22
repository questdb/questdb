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

package io.questdb.griffin.batch;

import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The calls of a window and the columns of its output, through their life in each execution: the input column or the
 * call each output column takes, the symbol tables of the calls' results and the order each call runs its rows in on
 * the materialized path. The window's kernels evaluate the calls, see {@link WindowKernels}, unless a call of the
 * window has none, when legacy's functions evaluate every call, see {@link WindowFunctions}. A {@link StreamingWindow}
 * holds its calls this way, and so does each {@link WindowEvaluator} of a {@link MaterializedWindow}.
 */
abstract class WindowCalls implements QuietCloseable {
    /**
     * The order of a call whose rows run backward in input order.
     */
    static final int BACKWARD = -2;
    /**
     * The order of a call whose rows run in input order.
     */
    static final int FORWARD = -1;
    private final @Nullable IntList callOrders;
    private final int callCount;
    private final RecordMetadata metadata;
    private final ObjList<IntList> orderKeys;
    private final IntList sources;
    SymbolTableSource input;

    /**
     * {@code metadata}: the window's output. {@code sources} names the input column of each output column, or
     * {@code -1 - i} for the result of call {@code i}. {@code callOrders}, null on the streaming path, names the order
     * the rows of each call run in: an index into {@code orderKeys}, the 1-based input columns of an order, negative for
     * DESC, or {@link #FORWARD} or {@link #BACKWARD} for input order.
     */
    WindowCalls(RecordMetadata metadata, IntList sources, int callCount, @Nullable IntList callOrders, ObjList<IntList> orderKeys) {
        this.metadata = metadata;
        this.sources = sources;
        this.callCount = callCount;
        this.callOrders = callOrders;
        this.orderKeys = orderKeys;
    }

    int getCallCount() {
        return callCount;
    }

    int getColumnCount() {
        return sources.size();
    }

    RecordMetadata getMetadata() {
        return metadata;
    }

    /**
     * The order the rows of call {@code index} run in on the materialized path, see the constructor.
     */
    int getOrder(int index) {
        assert callOrders != null;
        return callOrders.getQuick(index);
    }

    ObjList<IntList> getOrderKeys() {
        return orderKeys;
    }

    /**
     * The symbol table of the result of call {@code index} in the open execution, null unless it is a SYMBOL.
     */
    abstract @Nullable SymbolTable getResultSymbolTable(int index);

    /**
     * Whether the SYMBOL result of call {@code index} over rows of {@code input} holds the keys of a static symbol
     * table, as the plan declares it, see {@link io.questdb.griffin.plan.logical.FunctionExpression#isSymbolTableStatic}.
     */
    abstract boolean isResultSymbolTableStatic(int index, RecordMetadata input);

    /**
     * The type of the result of call {@code index}.
     */
    int getResultType(int index) {
        return metadata.getColumnType(columnOf(index));
    }

    /**
     * The input column output column {@code column} takes, or {@code -1 - i} for the result of call {@code i}.
     */
    int getSource(int column) {
        return sources.getQuick(column);
    }

    /**
     * The symbol table of output column {@code column} in the open execution.
     */
    SymbolTable getSymbolTable(int column) {
        final int source = sources.getQuick(column);
        return source >= 0 ? input.getSymbolTable(source) : getResultSymbolTable(-source - 1);
    }

    SymbolTable newSymbolTable(int column) {
        final int source = sources.getQuick(column);
        return source >= 0 ? input.newSymbolTable(source) : newResultSymbolTable(-source - 1);
    }

    /**
     * Opens the calls for an execution over {@code input}, which check {@code circuitBreaker}.
     */
    abstract void open(SymbolTableSource input, SqlExecutionContext executionContext, SqlExecutionCircuitBreaker circuitBreaker) throws SqlException;

    /**
     * Releases the execution, keeping {@code failure} primary; the calls open again for the next execution.
     */
    abstract @Nullable Throwable release(@Nullable Throwable failure);

    /**
     * The output column of the result of call {@code index}.
     */
    int columnOf(int index) {
        return sources.indexOf(-index - 1, 0, sources.size());
    }

    abstract SymbolTable newResultSymbolTable(int index);
}
