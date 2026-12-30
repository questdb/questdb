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

package io.questdb.griffin.batch.expr;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import org.jetbrains.annotations.Nullable;

/**
 * What {@link NativeExpressionLowering} lowers the expressions of a program with: {@code writer}, which writes them over
 * the columns of {@code input}, and {@code bindings}, which collects what the program reads besides them.
 * {@code context} is the context of the compile, whose configuration sets the limits the program keeps, and
 * {@code instantiator} its compiler of functions; without them the lowering rejects a call that needs one.
 * {@code isChecked}: a slot of an enclosing call checks the arrays of the calls as the execution opens, see
 * {@link NativeSlot#check}.
 */
public record NativeLoweringScope(OutputSchema input, NativeProgramWriter writer, NativeBindings bindings,
                                  @Nullable FunctionInstantiator instantiator,
                                  @Nullable SqlExecutionContext context, boolean isChecked) {

    /**
     * The scope of a whole expression.
     */
    public NativeLoweringScope(OutputSchema input, NativeProgramWriter writer, NativeBindings bindings, @Nullable FunctionInstantiator instantiator,
                               @Nullable SqlExecutionContext context) {
        this(input, writer, bindings, instantiator, context, false);
    }

    /**
     * The flags of {@code call}, with the negation its overload declares.
     */
    static int flagsOf(FunctionExpression call, int flags) {
        return flags | (call.getOverload().isNegated() ? NativeExpressions.FLAG_NEGATED : 0);
    }

    /**
     * The value of {@code instruction}, a set that {@code call} looks a key up in, negated as the overload declares.
     */
    int negated(FunctionExpression call, int flags, int instruction) {
        if (!call.getOverload().isNegated()) {
            return instruction;
        }
        argument(instruction);
        return writer.call(ScalarLowering.Operation.NOT.name(), flags, ColumnType.BOOLEAN, 1);
    }

    /**
     * Lowers {@code expression} as the next argument of the next call, declared as {@code declaredType}.
     */
    void argument(BoundExpression expression, int declaredType) throws SqlException {
        writer.argument(lower(expression), declaredType);
    }

    /**
     * Adds the value {@code instruction} as the next argument of the next call, in its own type.
     */
    void argument(int instruction) {
        writer.argument(instruction, writer.typeOf(instruction));
    }

    /**
     * The constant {@code value} as the next argument of the next call.
     */
    void argument(double value) {
        argument(writer.constant(ColumnType.DOUBLE, Double.doubleToRawLongBits(value), BoundExpression.CONSTANT));
    }

    /**
     * The constant {@code value} of {@code type} as the next argument of the next call.
     */
    void argument(int type, long value) {
        argument(writer.constant(type, value, BoundExpression.CONSTANT));
    }

    /**
     * Lowers argument {@code index} of {@code call} as the next argument of the next call, as its overload declares it.
     */
    void argumentOf(FunctionExpression call, int index) throws SqlException {
        final FunctionFactoryDescriptor overload = call.getOverload();
        argument(call.argumentAt(index), NativeExpressionLowering.declaredType(overload, index));
    }

    /**
     * The SYMBOL column of the input that {@code expression} reads, or -1: a program compares the keys of its rows with
     * those of values that no row changes, see {@link SymbolLookup}.
     */
    int symbolColumn(BoundExpression expression) {
        return expression instanceof ColumnExpression column && ColumnType.isSymbol(column.getDataType()) && bindings.getLocal(column) < 0
                ? input.getColumnIndexById(column.getColumnId()) : -1;
    }

    /**
     * Has the keys of the values of {@code lookup} looked up for the next call, which compares them, and returns its flag.
     */
    int lookUp(SymbolLookup lookup) {
        writer.immediate(bindings.lookUp(lookup));
        return NativeExpressions.FLAG_LOOKED_UP;
    }

    /**
     * This scope for the arguments of a call whose slot checks their arrays.
     */
    NativeLoweringScope checked() {
        return new NativeLoweringScope(input, writer, bindings, instantiator, context, true);
    }

    int lower(BoundExpression expression) throws SqlException {
        return NativeExpressionLowering.lower(expression, this);
    }

    /**
     * The configuration that sets the limits of the results of {@code call}.
     */
    CairoConfiguration requireConfiguration(FunctionExpression call) throws SqlException {
        return requireContext(call).getCairoEngine().getConfiguration();
    }

    /**
     * The context of the compile, which {@code call} needs.
     */
    SqlExecutionContext requireContext(FunctionExpression call) throws SqlException {
        if (context == null) {
            throw NativeExpressionLowering.unsupported(call);
        }
        return context;
    }

    /**
     * The compiler of functions, which {@code expression} needs.
     */
    FunctionInstantiator requireInstantiator(BoundExpression expression) throws SqlException {
        if (instantiator == null) {
            throw NativeExpressionLowering.unsupported(expression);
        }
        return instantiator;
    }
}
