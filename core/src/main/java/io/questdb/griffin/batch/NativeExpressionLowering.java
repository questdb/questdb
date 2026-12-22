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
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.std.ObjList;

/**
 * Lowers a bound expression into a program of the Rust expression engine, see {@link NativeProgramWriter}: a column of
 * the input into the column's index in the input, a constant into its bits, a bind variable into a slot whose value
 * the execution sets when it opens, and a call into the operation its overload lowers to, with its arguments in the
 * order of the operation. A CAST's type argument is the type of the call, so the program does not carry it.
 * <p>
 * The lowering decides nothing: Rust resolves each operation for the types of its arguments, or rejects a program it
 * cannot run when the execution creates it.
 */
public final class NativeExpressionLowering {

    private NativeExpressionLowering() {
    }

    /**
     * Writes {@code expression} over the columns of {@code input} and returns its instruction. {@code binds} collects
     * the bind variables in the order of their slots.
     */
    public static int lower(BoundExpression expression, OutputSchema input, NativeProgramWriter writer, ObjList<BoundExpression> binds)
            throws SqlException {
        final int type = expression.getDataType();
        final int flags = expression.getFunctionFlags() & NativeExpressions.FLAG_MASK;
        if (expression instanceof ColumnExpression column) {
            final int index = input.getColumnIndexById(column.getColumnId());
            if (index < 0) {
                throw SqlException.$(expression.getPosition(), "the batch has no such column");
            }
            return writer.column(index, type);
        }
        if (expression instanceof ConstantExpression constant) {
            final int width = NativeProgramWriter.width(type);
            if (width < 1 || width > 8 || ColumnType.isSymbol(type)) {
                throw unsupported(expression);
            }
            return writer.constant(type, constant.getLongValue(), flags);
        }
        if (expression instanceof BindVariableExpression) {
            int slot = binds.indexOf(expression);
            if (slot < 0) {
                slot = binds.size();
                binds.add(expression);
            }
            return writer.bind(slot, type, flags);
        }
        if (expression instanceof FunctionExpression call) {
            final FunctionFactoryDescriptor overload = call.getOverload();
            final ScalarLowering.Operation operation = overload.getScalarLowering();
            if (operation == null) {
                throw unsupported(expression);
            }
            final int n = call.getArgumentCount();
            final boolean isSwapped = overload.isSwapped() && n == 2;
            int count = 0;
            for (int i = 0; i < n; i++) {
                final int at = isSwapped ? 1 - i : i;
                final BoundExpression argument = call.argumentAt(at);
                if (argument instanceof TypeExpression) {
                    continue;
                }
                writer.argument(lower(argument, input, writer, binds), declaredType(overload, at));
                count++;
            }
            return writer.call(operation.name(), flags | (overload.isNegated() ? NativeExpressions.FLAG_NEGATED : 0), type, count);
        }
        throw unsupported(expression);
    }

    /** The type the overload declares for argument {@code index}; the last declared type repeats for a variadic tail. */
    private static int declaredType(FunctionFactoryDescriptor overload, int index) {
        final int count = overload.getSigArgCount();
        return count == 0 ? ColumnType.UNDEFINED : overload.getArgType(Math.min(index, count - 1));
    }

    private static SqlException unsupported(BoundExpression expression) {
        return SqlException.$(Math.max(expression.getPosition(), 0), "the native expression engine cannot evaluate ")
                .put(expression.getClass().getSimpleName());
    }
}
