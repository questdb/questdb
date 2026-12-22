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
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.RecordFreeFunctionFactory;
import io.questdb.griffin.engine.functions.bool.GuardedFilterFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.SharedRandom;
import io.questdb.griffin.engine.functions.ScalarSubQueryUtils;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.millitime.MillisecondClockImpl;

/**
 * Lowers the calls that read the execution or act on the server:
 * <ul>
 * <li>a value the execution fixes, such as {@code now()}, {@code current_user()} or that of a scalar sub-query, is a
 * {@link NativeSlot slot};
 * <li>a clock and a sequence are operations of Rust, see {@code qdbr/src/kernel/expr/ops/execution.rs};
 * <li>a function that acts on the server is a call of the host, see {@link NativeHost}.
 * </ul>
 */
final class NativeExecutionLowering {
    private static final String HOST = "HOST";
    private static final String SYSTEM_CLOCK = "SYSTEM_CLOCK";

    private NativeExecutionLowering() {
    }

    /** Writes {@code call} and returns its instruction, or -1 when it is none of these calls. */
    static int lower(FunctionExpression call, int flags, NativeLoweringScope scope) throws SqlException {
        final FunctionFactoryDescriptor overload = call.getOverload();
        final ScalarLowering.Operation operation = overload.getScalarLowering();
        if (overload.getImplementation() instanceof RecordFreeFunctionFactory
                || operation == null && overload.getImplementation() instanceof HostFunctionFactory) {
            return host(call, flags, scope);
        }
        if (GuardedFilterFunctionFactory.isGuardedFilter(call)) {
            return guardedFilter(call, flags, scope);
        }
        if (operation == null) {
            return -1;
        }
        return switch (operation) {
            case CANCEL_QUERY, DUMP_MEMORY_USAGE, DUMP_THREAD_STACKS, FLUSH_QUERY_CACHE, RELOAD_CONFIG, TXID_CURRENT ->
                    host(call, flags, scope);
            case CURRENT_USER, SESSION_USER -> NativeExpressionLowering.lowerValue(call, scope.writer(), scope.bindings());
            case CURSOR_EQ -> cursor(call, '=', flags, scope);
            case CURSOR_GT -> cursor(call, '>', flags, scope);
            case CURSOR_LT -> cursor(call, '<', flags, scope);
            case IN_SYMBOL_CURSOR -> inCursor(call, flags, scope);
            case NOW -> scope.writer().bind(scope.bindings().now(call.getDataType()), call.getDataType(), BoundExpression.RUNTIME_CONSTANT);
            case PG_POSTMASTER_START_TIME ->
                    scope.writer().constant(call.getDataType(), Micros.STARTUP_TIMESTAMP, BoundExpression.CONSTANT);
            case RECORD_FIELD -> recordField(call, flags, scope);
            case SYSDATE -> clock(call, 1_000_000, NativeExecutionLowering::readMillis, flags, scope);
            case SYSTIMESTAMP -> clock(call, 1_000, NativeExecutionLowering::readMicros, flags, scope);
            case SYSTIMESTAMP_NS -> clock(call, 1, NativeExecutionLowering::readNanos, flags, scope);
            case TIMESTAMP_SEQUENCE -> sequence(call, flags, scope);
            case TIMESTAMP_SHUFFLE -> shuffle(call, flags, scope);
            default -> -1;
        };
    }

    /** A clock of {@code unit} nanoseconds. {@code clock} reads the time to return, or NULL for that of the system. */
    private static int clock(FunctionExpression call, long unit, Clock clock, int flags, NativeLoweringScope scope) {
        final NativeSlot.Reader reader = (functions, context, values) -> {
            values.appendLong(clock.read(context));
            return 1;
        };
        final int slot = scope.bindings().slot(new NativeSlot(ColumnType.LONG, false, new ObjList<>(), () -> reader));
        scope.argument(scope.writer().bind(slot, ColumnType.LONG, BoundExpression.RUNTIME_CONSTANT));
        scope.writer().immediate(unit);
        return scope.writer().call(SYSTEM_CLOCK, flags, call.getDataType(), 1);
    }

    /**
     * A comparison with the value of a scalar sub-query, in the type the function of the call compares them in: the
     * sub-query's value is a slot, and the operation the one of two values.
     */
    private static int cursor(FunctionExpression call, char operation, int flags, NativeLoweringScope scope) throws SqlException {
        final FunctionFactoryDescriptor overload = call.getOverload();
        final int at = overload.isSwapped() ? 1 : 0;
        final BoundExpression left = call.argumentAt(at);
        final BoundExpression right = call.argumentAt(1 - at);
        final int declared = NativeExpressionLowering.declaredType(overload, at);
        final int leftType = ColumnType.isTimestamp(declared) || ColumnType.isNull(left.getDataType()) ? left.getDataType() : declared;
        final int rightType = cursorType(right, scope);
        final int rightTag = ColumnType.tagOf(rightType);
        final boolean isNullLeft = ColumnType.isNull(leftType);
        final int type;
        final String equal;
        final String less;
        if (ColumnType.isTimestamp(leftType) || isNullLeft && rightTag == ColumnType.TIMESTAMP) {
            type = isNullLeft ? rightType : rightTag == ColumnType.TIMESTAMP ? ColumnType.getHigherPrecisionTimestampType(leftType, rightType) : leftType;
            equal = "EQ_TIMESTAMP";
            less = "LT_TIMESTAMP";
        } else if (leftType == ColumnType.STRING || isNullLeft && (ColumnType.isSymbolOrStringOrVarchar(rightType) || rightTag == ColumnType.CHAR)) {
            type = ColumnType.STRING;
            equal = "EQ_STR";
            less = "LT_STR";
        } else if (leftType == ColumnType.DOUBLE || rightTag == ColumnType.DOUBLE || rightTag == ColumnType.FLOAT) {
            type = ColumnType.DOUBLE;
            equal = "EQ_DOUBLE";
            less = "LT_DOUBLE";
        } else {
            type = ColumnType.LONG;
            equal = "EQ_LONG";
            less = "LT_LONG";
        }
        final NativeProgramWriter writer = scope.writer();
        // a text equals no timestamp when it rounds to one, so its slot holds one value or none
        final boolean isList = operation == '=' && ColumnType.isTimestamp(type) && ColumnType.isVarcharOrString(rightType);
        final ObjList<BoundExpression> operands = new ObjList<>(1);
        operands.add(right);
        final int position = right.getPosition();
        final int slot = scope.bindings().slot(new NativeSlot(isList ? ColumnType.LONG : type, isList, operands,
                () -> NativeCursorReader.scalar(position, type, operation)));
        final int negated = NativeLoweringScope.flagsOf(call, flags);
        if (operation == '>') {
            scope.argument(writer.bind(slot, type, BoundExpression.RUNTIME_CONSTANT));
            operand(left, isNullLeft, type, scope);
            return writer.call(less, negated, ColumnType.BOOLEAN, 2);
        }
        operand(left, isNullLeft, type, scope);
        if (isList) {
            scope.argument(writer.bindList(slot, ColumnType.LONG, BoundExpression.RUNTIME_CONSTANT));
            return scope.negated(call, flags, writer.call(ScalarLowering.Operation.IN_LONG.name(), flags, ColumnType.BOOLEAN, 2));
        }
        scope.argument(writer.bind(slot, type, BoundExpression.RUNTIME_CONSTANT));
        return writer.call(operation == '=' ? equal : less, negated, ColumnType.BOOLEAN, 2);
    }

    /** The type of the one column of {@code cursor}, which a function that returns a cursor tells by its factory alone. */
    private static int cursorType(BoundExpression cursor, NativeLoweringScope scope) throws SqlException {
        if (cursor.getCursorOutput() != null) {
            return cursor.getCursorOutput().getColumnType(0);
        }
        if (scope.instantiator() == null || scope.context() == null) {
            throw NativeExpressionLowering.unsupported(cursor);
        }
        try (Function function = scope.instantiator().instantiate(cursor, scope.input(), scope.context())) {
            return ScalarSubQueryUtils.assertSingleColumn(function.getRecordCursorFactory(), cursor.getPosition()).getColumnType(0);
        }
    }

    /** A filter that applies when its guard, which reads no row, is false: the execution evaluates the guard once. */
    private static int guardedFilter(FunctionExpression call, int flags, NativeLoweringScope scope) throws SqlException {
        final ObjList<BoundExpression> operands = new ObjList<>(1);
        operands.add(GuardedFilterFunctionFactory.guardOf(call));
        final NativeSlot.Reader reader = (functions, context, values) -> {
            values.appendBool(!GuardedFilterFunctionFactory.isFilterApplied(functions.getQuick(0), context));
            return 1;
        };
        final int slot = scope.bindings().slot(new NativeSlot(ColumnType.BOOLEAN, false, operands, () -> reader));
        scope.argument(scope.writer().bind(slot, ColumnType.BOOLEAN, BoundExpression.RUNTIME_CONSTANT));
        scope.argument(GuardedFilterFunctionFactory.filterOf(call), ColumnType.BOOLEAN);
        return scope.writer().call(ScalarLowering.Operation.OR.name(), flags, ColumnType.BOOLEAN, 2);
    }

    /** A call of a function of the server, whose arguments that read a row are the operands. */
    private static int host(FunctionExpression call, int flags, NativeLoweringScope scope) throws SqlException {
        final int count = hostArguments(call, scope);
        scope.writer().immediate(scope.bindings().hostCall(call));
        // every row calls the function, whatever the call declares
        final int volatile_ = flags & ~(BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT);
        final int result = scope.writer().call(HOST, volatile_, NativeHost.typeOf(call.getDataType()), count);
        return ColumnType.isSymbol(call.getDataType()) ? NativeExpressionLowering.toSymbol(result, volatile_, scope.writer()) : result;
    }

    /** Writes the operands of {@code call}, in the order {@link NativeHost} numbers them, and returns their count. */
    private static int hostArguments(FunctionExpression call, NativeLoweringScope scope) throws SqlException {
        int count = 0;
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression argument = call.argumentAt(i);
            if (NativeHost.isRecordCall(argument)) {
                count += hostArguments((FunctionExpression) argument, scope);
            } else if (NativeHost.isOperand(argument)) {
                scope.argument(argument, NativeHost.typeOf(argument.getDataType()));
                count++;
            }
        }
        return count;
    }

    /** {@code symbol IN (sub-query)}: the texts the sub-query returns are the list. */
    private static int inCursor(FunctionExpression call, int flags, NativeLoweringScope scope) throws SqlException {
        final BoundExpression right = call.argumentAt(1);
        scope.argumentOf(call, 0);
        if (ColumnType.isNull(right.getDataType())) {
            scope.argument(scope.writer().nullOf(ColumnType.STRING, BoundExpression.CONSTANT));
        } else {
            final ObjList<BoundExpression> operands = new ObjList<>(1);
            operands.add(right);
            final int position = right.getPosition();
            final int slot = scope.bindings().slot(new NativeSlot(ColumnType.STRING, true, operands, () -> NativeCursorReader.texts(position)));
            scope.argument(scope.writer().bindList(slot, ColumnType.STRING, BoundExpression.RUNTIME_CONSTANT));
        }
        return scope.negated(call, flags, scope.writer().call(ScalarLowering.Operation.IN_SYMBOL.name(), flags, ColumnType.BOOLEAN, 2));
    }

    private static void operand(BoundExpression left, boolean isNull, int type, NativeLoweringScope scope) throws SqlException {
        if (!isNull) {
            scope.argument(left, left.getDataType());
        } else if (type == ColumnType.STRING) {
            scope.argument(scope.writer().nullOf(type, BoundExpression.CONSTANT));
        } else {
            scope.argument(type, type == ColumnType.DOUBLE ? Double.doubleToRawLongBits(Double.NaN) : Numbers.LONG_NULL);
        }
    }

    private static long readMicros(SqlExecutionContext context) {
        return context.isSystemClock() ? Numbers.LONG_NULL : context.getMicrosecondTimestamp();
    }

    private static long readMillis(SqlExecutionContext context) {
        final MillisecondClock clock = context.getCairoEngine().getConfiguration().getMillisecondClock();
        return clock == MillisecondClockImpl.INSTANCE ? Numbers.LONG_NULL : clock.getTicks();
    }

    private static long readNanos(SqlExecutionContext context) {
        return context.isSystemClock() ? Numbers.LONG_NULL : context.getNanosecondTimestamp();
    }

    /**
     * An INT field of a record: of a RECORD column, a column of its own, of a record no row changes, a value, and of any
     * other, a function of the server.
     */
    private static int recordField(FunctionExpression call, int flags, NativeLoweringScope scope) throws SqlException {
        final BoundExpression record = call.argumentAt(0);
        if (record instanceof ColumnExpression column) {
            final int index = scope.input().getColumnIndexById(column.getColumnId());
            if (index < 0) {
                throw SqlException.$(record.getPosition(), "the batch has no such column");
            }
            final CharSequence name = ((ConstantExpression) call.argumentAt(1)).getStrValue();
            final int field = scope.bindings().field(index, scope.input().getMetadata(index).getColumnIndexQuiet(name));
            return scope.writer().column(scope.input().getColumnCount() + field, call.getDataType());
        }
        return NativeHost.isRecordCall(record) ? host(call, flags, scope) : NativeExpressionLowering.lowerValue(call, scope.writer(), scope.bindings());
    }

    /** {@code timestamp_sequence(start, step)}. The sequence of a constant start that is NULL is NULL. */
    private static int sequence(FunctionExpression call, int flags, NativeLoweringScope scope) throws SqlException {
        final BoundExpression first = call.argumentAt(0);
        if (first instanceof ConstantExpression constant) {
            final long start = ColumnType.getTimestampDriver(call.getDataType())
                    .from(FunctionInstantiator.constantFunction(constant).getTimestamp(null), ColumnType.getTimestampType(constant.getDataType()));
            if (start == Numbers.LONG_NULL) {
                return scope.writer().constant(call.getDataType(), start, BoundExpression.CONSTANT);
            }
            scope.argument(ColumnType.LONG, start);
        } else {
            scope.argument(first, ColumnType.LONG);
        }
        scope.argument(call.argumentAt(1), ColumnType.LONG);
        return scope.writer().call(ScalarLowering.Operation.TIMESTAMP_SEQUENCE.name(), flags, call.getDataType(), 2);
    }

    /** {@code timestamp_shuffle(a, b)}: a random timestamp from the earlier of the two on and before the other. */
    private static int shuffle(FunctionExpression call, int flags, NativeLoweringScope scope) throws SqlException {
        if (!(call.argumentAt(0) instanceof ConstantExpression first) || !(call.argumentAt(1) instanceof ConstantExpression last)) {
            throw NativeExpressionLowering.unsupported(call);
        }
        final var driver = ColumnType.getTimestampDriver(call.getDataType());
        final long a = SharedRandom.asTimestamp(FunctionInstantiator.constantFunction(first), driver);
        final long b = SharedRandom.asTimestamp(FunctionInstantiator.constantFunction(last), driver);
        if (a == Numbers.LONG_NULL || b == Numbers.LONG_NULL) {
            return scope.writer().constant(call.getDataType(), Numbers.LONG_NULL, BoundExpression.CONSTANT);
        }
        scope.argument(ColumnType.LONG, Math.min(a, b));
        scope.argument(ColumnType.LONG, Math.max(a, b) - 1);
        scope.bindings().markRandom();
        return scope.writer().call("RND_RANGE", flags, call.getDataType(), 2);
    }

    @FunctionalInterface
    private interface Clock {
        long read(SqlExecutionContext context);
    }
}
