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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The functions of the server a program of the Rust expression engine calls: those that act on the server, such as
 * {@code cancel_query()}, whose work is with objects of Java. The engine evaluates the arguments, and the expression
 * around the call; it calls the function for the rows whose value the expression reads and no other, in their order,
 * once per batch, see {@code qdbr/src/kernel/expr/host.rs}.
 * <p>
 * The function is the one the call's own factory builds, over arguments that read the columns the engine passes; an
 * argument that is a constant stays one, and one that is a record stays the function that returns it. A function without
 * an argument the engine passes receives the row of the input itself, as every function that evaluates row by row does.
 * The host never throws into the engine: it keeps the exception of the first row that fails, whose cell error brings back
 * its number.
 */
final class NativeHost implements QuietCloseable {
    private final ObjList<Throwable> errors = new ObjList<>();
    private final ObjList<Function> functions;
    // the row of the operands the function being called reads
    private final BatchRecord operandRow = new BatchRecord();
    // the columns of the operands of each function
    private final ObjList<BatchView> operands;
    // the results of a call, by function, which stay in place until the function's next call
    private final ObjList<ColumnBuffer> results = new ObjList<>();
    // the types the calls declare
    private final IntList resultTypes;
    private final BatchRecord row = new BatchRecord();
    private final ColumnView view = new ColumnView();
    // the functions the execution has started, one that failed to start included
    private int startedCount;
    private @Nullable MemoryTracker tracker;

    NativeHost(ObjList<FunctionExpression> calls, FunctionInstantiator instantiator, OutputSchema input, SqlExecutionContext context) throws SqlException {
        functions = new ObjList<>(calls.size());
        operands = new ObjList<>(calls.size());
        resultTypes = new IntList(calls.size());
        try {
            for (int i = 0, n = calls.size(); i < n; i++) {
                final FunctionExpression call = calls.getQuick(i);
                final int[] operandCount = {0};
                functions.add(newFunction(call, operandCount, instantiator, input, context));
                resultTypes.add(call.getDataType());
                operands.add(new BatchView(operandCount[0]));
            }
        } catch (Throwable th) {
            Misc.freeObjList(functions, th);
            throw th;
        }
    }

    /**
     * Whether the engine passes {@code argument} to the host: a constant is part of the function, and so is a value
     * that no row changes.
     */
    static boolean isOperand(BoundExpression argument) {
        return !isRecordCall(argument) && !PlanRules.hasNoInputRow(argument);
    }

    /** Whether {@code argument} is the call of a function that returns a record, which reads arguments of its own. */
    static boolean isRecordCall(BoundExpression argument) {
        return argument instanceof FunctionExpression && ColumnType.tagOf(argument.getDataType()) == ColumnType.RECORD
                && !PlanRules.hasNoInputRow(argument);
    }

    /** The type in which a value of {@code type} crosses: that of its text for a SYMBOL. */
    static int typeOf(int type) {
        return ColumnType.isSymbol(type) ? ColumnType.STRING : NativeExpressionLowering.valueType(type);
    }

    /**
     * Computes the results of the call at {@code address}, see {@link NativeExpressions#HOST_CALL_SIZE}. The engine
     * calls the method through JNI.
     */
    @SuppressWarnings("unused")
    public void call(long address) {
        long computed = 0;
        try {
            final int number = Unsafe.getInt(address + NativeExpressions.HOST_CALL_FUNCTION_OFFSET);
            final int count = Unsafe.getInt(address + NativeExpressions.HOST_CALL_COUNT_OFFSET);
            final Function function = functions.getQuick(number);
            final int type = resultTypes.getQuick(number);
            ColumnBuffer values = results.getQuiet(number);
            if (values == null) {
                values = new ColumnBuffer(ColumnType.isSymbol(type) ? ColumnType.STRING : type, tracker, count);
                results.extendAndSet(number, values);
            }
            values.clear();
            final BatchView columns = operands.getQuick(number);
            final boolean hasOperands = columns.getColumnCount() > 0;
            if (hasOperands) {
                readOperands(columns, Unsafe.getLong(address + NativeExpressions.HOST_CALL_ARGS_OFFSET), count);
            }
            final long rows = Unsafe.getLong(address + NativeExpressions.HOST_CALL_ROWS_OFFSET);
            try {
                for (; computed < count; computed++) {
                    if (hasOperands) {
                        operandRow.setRow((int) computed);
                        values.append(function, operandRow);
                    } else {
                        row.setRow(Unsafe.getInt(rows + computed * Integer.BYTES));
                        values.append(function, row);
                    }
                }
            } finally {
                values.publish(view, null);
                view.describe(Unsafe.getLong(address + NativeExpressions.HOST_CALL_RESULTS_OFFSET), typeOf(type));
            }
        } catch (Throwable th) {
            Unsafe.putLong(address + NativeExpressions.HOST_CALL_ERROR_OFFSET, errors.size());
            errors.add(th);
        }
        Unsafe.putLong(address + NativeExpressions.HOST_CALL_COMPUTED_OFFSET, computed);
    }

    @Override
    public void close() {
        final Throwable failure = Misc.freeObjListBestEffort(release(null), functions);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(failure, operandRow), row));
    }

    /** The exception of the error {@code number} of the execution. */
    Throwable getError(long number) {
        return errors.getQuick((int) number);
    }

    boolean isEmpty() {
        return functions.size() == 0;
    }

    /** Starts an execution: the functions check the permissions of its principal. */
    void open(SymbolTableSource source, SqlExecutionContext context) throws SqlException {
        tracker = context.getMemoryTracker();
        while (startedCount < functions.size()) {
            functions.getQuick(startedCount++).init(source, context);
        }
    }

    /** Sets the batch whose rows the calls of the next evaluation compute. */
    void of(BatchView input) {
        row.of(input);
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        for (int i = 0; i < startedCount; i++) {
            failure = Function.cursorClosed(failure, functions.getQuick(i));
        }
        startedCount = 0;
        failure = Misc.freeObjListBestEffort(failure, results);
        results.clear();
        errors.clear();
        view.ofAbsent();
        tracker = null;
        return failure;
    }

    void toTop() {
        for (int i = 0, n = functions.size(); i < n; i++) {
            functions.getQuick(i).toTop();
        }
    }

    /** The function of {@code call}, whose operands have the numbers from {@code operandCount} on. */
    private static Function newFunction(FunctionExpression call, int[] operandCount, FunctionInstantiator instantiator, OutputSchema input,
                                        SqlExecutionContext context) throws SqlException {
        return instantiator.instantiateCall(call, argument -> {
            if (isRecordCall(argument)) {
                return newFunction((FunctionExpression) argument, operandCount, instantiator, input, context);
            }
            return isOperand(argument)
                    ? FunctionInstantiator.createColumnFunction(argument.getPosition(), operandCount[0]++, typeOf(argument.getDataType()), false)
                    : instantiator.instantiate(argument, input, context);
        }, context);
    }

    /** Makes {@code operandRow} a row of {@code columns}, whose {@code count} rows the engine describes at {@code address}. */
    private void readOperands(BatchView columns, long address, int count) {
        for (int i = 0, n = columns.getColumnCount(); i < n; i++) {
            final ColumnView column = columns.getColumn(i);
            column.ofOutput(address + (long) i * NativeExpressions.OUTPUT_DESC_SIZE, count, null);
            // the engine writes the type of each array beside it
            column.setHasRowArrayTypes(true);
        }
        columns.setRowCount(count);
        operandRow.of(columns);
    }
}
