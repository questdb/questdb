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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.rnd.ListFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndBinCCCFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndBinFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndBooleanFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndByteCCFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndByteFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndCharFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndDateCCCFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndDateFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndDoubleArrayFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndDoubleCCFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndDoubleFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndFloatCFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndFloatFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndGeoHashFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndIPv4CCFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndIPv4FunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndIntCCFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndIntFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndIntervalFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndLogFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndLong256FunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndLong256NFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndLongCCFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndLongFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndShortCCFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndShortFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndStrFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndStrRndListFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndStringListFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndSymbolListFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndSymbolWeightedFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndSymbolZipfFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndSymbolZipfNFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndTimestampNanoFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndUuidCCFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndUuidFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndVarcharListFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.SharedRandom;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8String;
import org.jetbrains.annotations.Nullable;

/**
 * Lowers the random functions to the operations of {@code qdbr/src/kernel/expr/ops/random.rs}, which draw the same
 * values from the same sequence. The factory of the call checks its arguments first, so that a wrong one fails as it
 * does in Java, and the operation takes them converted: its integers, its rate of NULLs and its texts.
 */
final class NativeRandomLowering {
    // the lengths a random array takes when the call names none
    private static final int DEFAULT_ARRAY_LENGTH = 16;

    private NativeRandomLowering() {
    }

    static int lower(FunctionExpression call, int flags, NativeLoweringScope scope) throws SqlException {
        final FunctionFactory factory = call.getOverload().getImplementation();
        final SqlExecutionContext context = scope.requireContext(call);
        final int type = call.getDataType();
        if (factory instanceof RndLogFunctionFactory) {
            if (context.getCairoEngine().getConfiguration().isDevModeEnabled()) {
                // it writes to the log of the server
                throw NativeExpressionLowering.unsupported(call);
            }
            return scope.writer().constant(type, 0, BoundExpression.CONSTANT);
        }
        final IntList positions = new IntList();
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            positions.add(call.getArgumentPosition(i));
        }
        if (factory instanceof RndDoubleArrayFunctionFactory) {
            return array(call, flags, positions, scope);
        }
        Misc.free(factory.newInstance(call.getPosition(), constants(call), positions, context.getCairoEngine().getConfiguration(), context));
        final Arguments args = new Arguments(constants(call), scope);
        final String operation = switch (factory) {
            case ListFunctionFactory _ -> args.texts("LIST");
            case RndBinCCCFunctionFactory _ -> args.longs(0, 1).ints(2).as("RND_BINARY");
            case RndBinFunctionFactory _ -> "RND_BINARY";
            case RndBooleanFunctionFactory _ -> "RND_BOOLEAN";
            case RndByteCCFunctionFactory _ ->
                    args.value((byte) args.intAt(0)).value((byte) args.intAt(1)).as("RND_SMALL");
            // a byte from 20 to 127
            case RndByteFunctionFactory _ -> args.value(20).value(127).as("RND_SMALL");
            case RndCharFunctionFactory _ -> "RND_CHAR";
            case RndDateCCCFunctionFactory _ ->
                    args.range(args.functionAt(0).getDate(null), args.functionAt(1).getDate(null)).ints(2).as("RND_RANGE");
            case RndDateFunctionFactory _ -> args.range(0, 9_999_999).as("RND_RANGE");
            case RndDecimalFunctionFactory _ -> args.ints(2).as("RND_DECIMAL");
            case RndDoubleCCFunctionFactory _ -> args.ints(0).as("RND_FLOATING");
            case RndDoubleFunctionFactory _ -> "RND_FLOATING";
            case RndFloatCFunctionFactory _ -> args.ints(0).as("RND_FLOATING");
            case RndFloatFunctionFactory _ -> "RND_FLOATING";
            // the argument is the precision, which the type of the call has
            case RndGeoHashFunctionFactory _ -> "RND_GEOHASH";
            case RndIPv4CCFunctionFactory _ -> args.subnet().ints(1).as("RND_RANGE");
            case RndIntCCFunctionFactory _ -> args.range(args.intAt(0), args.intAt(1)).ints(2).as("RND_RANGE");
            case RndIPv4FunctionFactory _, RndIntFunctionFactory _, RndLongFunctionFactory _,
                 RndShortFunctionFactory _ -> "RND_NUMBER";
            case RndIntervalFunctionFactory _ -> "RND_INTERVAL";
            case RndLong256FunctionFactory _ -> "RND_LONG256";
            case RndLong256NFunctionFactory _ -> args.ints(0).as("RND_LONG256");
            case RndLongCCFunctionFactory _ -> args.longs(0, 1).ints(2).as("RND_RANGE");
            case RndShortCCFunctionFactory _ ->
                    args.value((short) args.intAt(0)).value((short) args.intAt(1)).as("RND_SMALL");
            case RndStrFunctionFactory _, RndVarcharFunctionFactory _ -> args.ints(0, 1, 2).as("RND_TEXT");
            case RndStrRndListFunctionFactory _, RndSymbolFunctionFactory _ -> args.ints(0, 1, 2, 3).as("RND_POOL");
            // a call without texts draws them, of 3 to 10 characters
            case RndStringListFunctionFactory _ when args.size() == 0 ->
                    args.value(3).value(10).value(0).as("RND_TEXT");
            case RndVarcharListFunctionFactory _ when args.size() == 0 ->
                    args.value(3).value(10).value(0).as("RND_TEXT");
            case RndStringListFunctionFactory _, RndSymbolListFunctionFactory _ -> args.texts("RND_LIST");
            case RndVarcharListFunctionFactory _ -> args.varchars("RND_LIST");
            case RndSymbolWeightedFunctionFactory _ -> args.weighted();
            case RndSymbolZipfFunctionFactory _ -> args.zipf();
            case RndSymbolZipfNFunctionFactory _ ->
                    args.value(args.functionAt(1).getDouble(null)).ints(0).as("RND_ZIPF_COUNT");
            case RndTimestampFunctionFactory _, RndTimestampNanoFunctionFactory _ ->
                    args.timestamps(type).ints(2).as("RND_RANGE");
            case RndUuidCCFunctionFactory _ -> args.ints(0).as("RND_UUID");
            case RndUuidFunctionFactory _ -> "RND_UUID";
            default -> throw NativeExpressionLowering.unsupported(call);
        };
        if (!(factory instanceof ListFunctionFactory)) {
            scope.bindings().markRandom();
        }
        return scope.writer().call(operation, flags, type, args.count);
    }

    /**
     * The rate, the longest length and the lengths of the dimensions, of which all but the last may be bind variables.
     */
    private static int array(FunctionExpression call, int flags, IntList positions, NativeLoweringScope scope) throws SqlException {
        final SqlExecutionContext context = scope.requireContext(call);
        final int n = call.getArgumentCount();
        boolean isConstant = true;
        for (int i = 0; i < n && isConstant; i++) {
            isConstant = call.argumentAt(i) instanceof ConstantExpression;
        }
        if (isConstant) {
            Misc.free(call.getOverload().getImplementation().newInstance(call.getPosition(), constants(call), positions,
                    context.getCairoEngine().getConfiguration(), context));
        }
        if (ColumnType.isNull(call.getDataType())) {
            return scope.writer().constant(ColumnType.NULL, 0, BoundExpression.CONSTANT);
        }
        if (n > 1) {
            arrayArgument(call, 1, "nanRate", 0, scope);
        } else {
            scope.argument(ColumnType.INT, 0);
        }
        if (n > 2) {
            // the longest length is unused beside the lengths
            arrayArgument(call, 2, "maxDimLength", n == 3 ? 1 : 0, scope);
        } else {
            scope.argument(ColumnType.INT, DEFAULT_ARRAY_LENGTH);
        }
        scope.argument(ColumnType.INT, context.getCairoEngine().getConfiguration().maxArrayElementCount());
        scope.argument(ColumnType.INT, call.getPosition());
        for (int i = 3; i < n; i++) {
            arrayArgument(call, i, "dimLength", 0, scope);
        }
        scope.bindings().markRandom();
        return scope.writer().call("RND_ARRAY", flags, call.getDataType(), 4 + Math.max(0, n - 3));
    }

    /**
     * An INT argument from {@code min} on, which each execution reads and checks unless it is a constant.
     */
    private static void arrayArgument(FunctionExpression call, int index, String name, int min, NativeLoweringScope scope) throws SqlException {
        final BoundExpression argument = call.argumentAt(index);
        final int position = call.getArgumentPosition(index);
        if (argument instanceof ConstantExpression constant) {
            scope.argument(ColumnType.INT, arrayValue(constant.getLong(), position, name, min));
            return;
        }
        final ObjList<BoundExpression> operands = new ObjList<>(1);
        operands.add(argument);
        final NativeSlot.Reader reader = (functions, context, values) -> {
            values.appendFixedBits(arrayValue(functions.getQuick(0).getLong(null), position, name, min));
            return 1;
        };
        final int slot = scope.bindings().slot(new NativeSlot(ColumnType.INT, false, operands, () -> reader));
        scope.argument(scope.writer().bind(slot, ColumnType.INT, BoundExpression.RUNTIME_CONSTANT));
    }

    private static int arrayValue(long value, int position, String name, int min) throws SqlException {
        final int valid = RndDoubleArrayFunctionFactory.validateArgValue(value, position, name);
        if (valid < min) {
            throw SqlException.$(position, name).put(" must be a positive integer [").put(name).put('=').put(valid).put(']');
        }
        return valid;
    }

    private static @Nullable ObjList<Function> constants(FunctionExpression call) throws SqlException {
        final int n = call.getArgumentCount();
        if (n == 0) {
            return null;
        }
        final ObjList<Function> args = new ObjList<>(n);
        for (int i = 0; i < n; i++) {
            if (!(call.argumentAt(i) instanceof ConstantExpression constant)) {
                throw NativeExpressionLowering.unsupported(call);
            }
            args.add(FunctionInstantiator.constantFunction(constant));
        }
        return args;
    }

    /**
     * Writes the arguments of an operation as constants of the types it takes.
     */
    private static final class Arguments {
        private final @Nullable ObjList<Function> functions;
        private final NativeLoweringScope scope;
        private int count;

        private Arguments(@Nullable ObjList<Function> functions, NativeLoweringScope scope) {
            this.functions = functions;
            this.scope = scope;
        }

        private String as(String operation) {
            return operation;
        }

        private Function functionAt(int index) {
            assert functions != null;
            return functions.getQuick(index);
        }

        private int intAt(int index) {
            return functionAt(index).getInt(null);
        }

        private Arguments ints(int... indexes) {
            for (int index : indexes) {
                value(intAt(index));
            }
            return this;
        }

        private Arguments longs(int lo, int hi) {
            return range(functionAt(lo).getLong(null), functionAt(hi).getLong(null));
        }

        private Arguments range(long lo, long hi) {
            scope.argument(ColumnType.LONG, lo);
            scope.argument(ColumnType.LONG, hi);
            count += 2;
            return this;
        }

        private int size() {
            return functions == null ? 0 : functions.size();
        }

        /**
         * The addresses of a subnet, from the first to the last.
         */
        private Arguments subnet() {
            try {
                final long bounds = Numbers.getBroadcastAddress(functionAt(0).getStrA(null));
                return range((int) (bounds >> 32), (int) bounds);
            } catch (NumericException e) {
                throw new AssertionError("the factory checked the subnet", e);
            }
        }

        private void text(Function text) {
            scope.argument(scope.writer().string(ColumnType.isChar(text.getType()) ? String.valueOf(text.getChar(null)) : text.getStrA(null),
                    BoundExpression.CONSTANT));
            count++;
        }

        private String texts(String operation) {
            for (int i = 0, n = size(); i < n; i++) {
                text(functionAt(i));
            }
            return operation;
        }

        private Arguments timestamps(int type) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(type);
            return range(SharedRandom.asTimestamp(functionAt(0), driver), SharedRandom.asTimestamp(functionAt(1), driver));
        }

        private Arguments value(int value) {
            scope.argument(ColumnType.INT, value);
            count++;
            return this;
        }

        private Arguments value(double value) {
            scope.argument(value);
            count++;
            return this;
        }

        /**
         * The texts as VARCHAR constants, among which the character 0 is NULL.
         */
        private String varchars(String operation) {
            for (int i = 0, n = size(); i < n; i++) {
                final Function text = functionAt(i);
                final Utf8String value;
                if (ColumnType.isChar(text.getType())) {
                    value = text.getChar(null) != 0 ? new Utf8String(text.getChar(null)) : null;
                } else {
                    final CharSequence chars = text.getStrA(null);
                    value = chars != null ? new Utf8String(chars) : null;
                }
                scope.argument(scope.writer().varchar(value, BoundExpression.CONSTANT));
                count++;
            }
            return operation;
        }

        private String weighted() {
            for (int i = 0, n = size(); i < n; i += 2) {
                text(functionAt(i));
                value(functionAt(i + 1).getDouble(null));
            }
            return "RND_WEIGHTED";
        }

        private String zipf() {
            final int last = size() - 1;
            value(functionAt(last).getDouble(null));
            for (int i = 0; i < last; i++) {
                text(functionAt(i));
            }
            return "RND_ZIPF";
        }
    }
}
