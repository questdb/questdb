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

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Expressions over the rows of one input as a plan holds them: one program of the Rust expression engine, see
 * {@link NativeExpressionLowering}, whose roots are the expressions, so that a batch evaluates them together. The program
 * never changes, and every driver of every execution evaluates it through a {@link NativeExpressionState} of its own,
 * which keeps the program for as long as it lives.
 */
final class NativeExpression implements QuietCloseable {
    // what the program reads besides the columns of the input, which each execution provides
    private final NativeBindings bindings;
    // see #canReadAhead
    private final boolean canReadAhead;
    private final ObjList<BoundExpression> expressions;
    // the columns of the input the program reads, and the server columns, which follow them, and their types
    private final IntList columnTypes;
    private final IntList columns;
    // see #hasFixedSizeOutputs
    private final boolean hasFixedSizeOutputs;
    // see #getIdleStateSize
    private final long idleStateSize;
    private final OutputSchema input;
    // the node of the plan, and the states of the drivers of any execution, which may outlive it
    private final AtomicInteger references = new AtomicInteger(1);
    // the types the program gives the expressions
    private final IntList types;
    private long program;

    private NativeExpression(ObjList<BoundExpression> expressions, long program, OutputSchema input, IntList columns, IntList columnTypes, IntList types,
                             NativeBindings bindings) {
        this.expressions = expressions;
        this.program = program;
        this.input = input;
        this.columns = columns;
        this.columnTypes = columnTypes;
        this.types = types;
        this.bindings = bindings;
        boolean isVolatile = false;
        boolean isFixedSize = true;
        for (int i = 0, n = expressions.size(); i < n; i++) {
            isVolatile |= expressions.getQuick(i).isVolatile();
            isFixedSize &= ColumnView.layoutOf(types.getQuick(i), false) == ColumnView.LAYOUT_FIXED;
        }
        this.hasFixedSizeOutputs = isFixedSize;
        this.idleStateSize = NativeExpressions.idleStateSize(program);
        this.canReadAhead = !isVolatile && !bindings.hasServerColumns() && !NativeExpressions.canFail(program);
    }

    /**
     * The program of {@code expressions} over rows of {@code input}, whose columns each batch holds in the order of the
     * schema. The program gives expression {@code i} the type {@code types[i]}, which reads a value of another type as
     * the getter of that type does; {@code types} is null when every expression keeps its own. {@code instantiator}
     * and {@code context}: see {@link NativeLoweringScope}. No expression waits for WAL progress: a program evaluates the
     * rows of a batch together, and cannot stop at a row to wait, see {@link RowPredicate} and
     * {@link BatchLazyProjection}.
     */
    static NativeExpression of(ObjList<BoundExpression> expressions, @Nullable IntList types, OutputSchema input,
                               FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        assert !BatchOpen.canSuspend(expressions);
        final NativeBindings bindings = new NativeBindings();
        bindings.findServerExpressions(expressions);
        final ObjList<BoundExpression> serverExpressions = bindings.getServerExpressions();
        final IntList rootTypes = new IntList(expressions.size());
        try (NativeProgramWriter writer = new NativeProgramWriter()) {
            final NativeLoweringScope scope = new NativeLoweringScope(input, writer, bindings, instantiator, context);
            int serverCount = 0;
            for (int i = 0, n = expressions.size(); i < n; i++) {
                final int type = typeOf(expressions, types, i);
                final BoundExpression expression = expressions.getQuick(i);
                final int value = serverExpressions.getQuiet(serverCount) == expression
                        ? serverColumn(expression, input.getColumnCount() + serverCount++, writer) : scope.lower(expression);
                rootTypes.add(type);
                writer.root(writer.read(value, NativeExpressionLowering.valueType(type)));
            }
            final IntList columns = new IntList();
            final IntList columnTypes = new IntList();
            for (int i = 0, n = writer.getColumns().size(); i < n; i++) {
                final int column = writer.getColumns().getQuick(i);
                final int server = column - input.getColumnCount();
                // the fields of RECORD columns follow, which each batch describes on its own
                if (server < serverCount) {
                    columns.add(column);
                    columnTypes.add(server < 0 ? input.getColumnType(column) : ServerColumns.typeOf(serverExpressions.getQuick(server).getDataType()));
                }
            }
            final long program = NativeExpressions.createProgram(Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT), writer.program(), writer.size());
            return new NativeExpression(new ObjList<>(expressions), program, input, columns, columnTypes, rootTypes, bindings);
        }
    }

    @Override
    public void close() {
        if (references.decrementAndGet() == 0) {
            NativeExpressions.destroyProgram(program);
            program = 0;
        }
    }

    /** Whether the program can evaluate a row before its consumer reads it: no row fails or shows that it ran. */
    boolean canReadAhead() {
        return canReadAhead;
    }

    /**
     * Whether the program computes {@code expressions} over rows of {@code input} as values of {@code types}, see
     * {@link #of}: it is that of the same nodes of the plan in the same order, or of equal ones when none of its rows
     * fails, as an error names the positions of the nodes a program is of.
     */
    boolean computes(ObjList<BoundExpression> expressions, @Nullable IntList types, OutputSchema input) {
        final int n = this.expressions.size();
        if (n != expressions.size()) {
            return false;
        }
        final boolean canBeEqual = canReadAhead && input == this.input;
        for (int i = 0; i < n; i++) {
            final BoundExpression own = this.expressions.getQuick(i);
            final BoundExpression expression = expressions.getQuick(i);
            if (this.types.getQuick(i) != typeOf(expressions, types, i)
                    || own != expression && !(canBeEqual && LogicalPlans.isSameExpression(own, expression))) {
                return false;
            }
        }
        return true;
    }

    NativeBindings getBindings() {
        return bindings;
    }

    /**
     * The types of the columns {@link #getColumns} names, in its order.
     */
    IntList getColumnTypes() {
        return columnTypes;
    }

    /**
     * The columns of the input the program reads, and the {@link ServerColumns server columns}, which follow them.
     */
    IntList getColumns() {
        return columns;
    }

    int getExpressionCount() {
        return types.size();
    }

    int getInputColumnCount() {
        return input.getColumnCount();
    }

    /**
     * The bytes a state of the program takes between two executions, see {@link NativeExpressions#idleStateSize}.
     */
    long getIdleStateSize() {
        return idleStateSize;
    }

    long getProgram() {
        assert program != 0;
        return program;
    }

    int getType(int expression) {
        return types.getQuick(expression);
    }

    /** Whether the values of every expression take the same bytes each. */
    boolean hasFixedSizeOutputs() {
        return hasFixedSizeOutputs;
    }

    /**
     * The state of one driver of an execution that evaluates {@code expressions}, as values of {@code types}, see
     * {@link #of}, over rows of {@code input}, which the caller owns, over the program of the node whose build compiles
     * its expressions with {@code instantiator}, see {@link ExpressionPlanData}; a build outside a plan's node creates a
     * program of its own.
     */
    static NativeExpressionState newState(ObjList<BoundExpression> expressions, @Nullable IntList types, OutputSchema input,
                                          FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        final ExpressionPlanData planData = instantiator.getBatchPlanData();
        if (planData != null) {
            return planData.program(expressions, types, input, instantiator, context).newState(instantiator, input, context);
        }
        try (NativeExpression program = of(expressions, types, input, instantiator, context)) {
            return program.newState(instantiator, input, context);
        }
    }

    /**
     * Adds a holder, which closes the expression too: the program goes with the last of them.
     */
    NativeExpression retain() {
        references.incrementAndGet();
        return this;
    }

    /**
     * A state whose functions {@code instantiator} builds in {@code context}, which holds the expression.
     */
    private NativeExpressionState newState(FunctionInstantiator instantiator, OutputSchema input, SqlExecutionContext context) throws SqlException {
        return new NativeExpressionState(this, new NativeExecutionValues(bindings, instantiator, input, context));
    }

    /** Writes the read of the column {@code index} that Java computes for {@code expression}. */
    private static int serverColumn(BoundExpression expression, int index, NativeProgramWriter writer) {
        final int type = expression.getDataType();
        final int previous = writer.at(expression.getPosition());
        final int column = writer.column(index, ServerColumns.typeOf(type));
        final int value = ColumnType.isSymbol(type) ? NativeExpressionLowering.toSymbol(column, 0, writer) : column;
        writer.at(previous);
        return value;
    }

    private static int typeOf(ObjList<BoundExpression> expressions, @Nullable IntList types, int index) {
        return types != null ? types.getQuick(index) : expressions.getQuick(index).getDataType();
    }
}
