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

import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.engine.functions.constants.StringArrayConstant;
import io.questdb.griffin.engine.functions.bool.InCharFunctionFactory;
import io.questdb.griffin.engine.functions.bool.InDoubleFunctionFactory;
import io.questdb.griffin.engine.functions.bool.InIPv4FunctionFactory;
import io.questdb.griffin.engine.functions.bool.InLong256FunctionFactory;
import io.questdb.griffin.engine.functions.bool.InLongFunctionFactory;
import io.questdb.griffin.engine.functions.bool.InStrFunctionFactory;
import io.questdb.griffin.engine.functions.bool.InStrVarcharArrayFunctionFactory;
import io.questdb.griffin.engine.functions.bool.InSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.bool.InUuidFunctionFactory;
import io.questdb.griffin.engine.functions.bool.InVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.bool.InVarcharVarcharArrayFunctionFactory;
import io.questdb.griffin.engine.functions.conditional.DoubleKeyIndex;
import io.questdb.griffin.engine.functions.conditional.PivotSnapFunctionFactory;
import io.questdb.griffin.engine.functions.conditional.SwitchFunctionFactory;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.LongHashSet;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Utf8SequenceHashSet;
import io.questdb.std.Uuid;
import org.jetbrains.annotations.Nullable;

/**
 * Lowers the calls that look a value up in a set: IN, {@code != ALL}, a CASE over a key, and the snap of a pivot's key.
 * <p>
 * The elements of an IN cross as one list of the type of the key. The function of the overload reads each of them, so
 * that an element converts, and fails at its position, as it does in Java. A list of constants is part of the program,
 * which prepares its set once; any other is a slot that each execution fills. So neither the number of elements nor
 * their types show in the program, which counts its instructions in 16 bits.
 */
final class NativeSetLowering {

    private NativeSetLowering() {
    }

    /**
     * Writes {@code call} and returns its instruction, or -1 when it is none of these calls.
     */
    static int lower(FunctionExpression call, int flags, NativeLoweringScope scope) throws SqlException {
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        if (operation == null) {
            return -1;
        }
        return switch (operation) {
            case IN_CHAR, IN_DOUBLE, IN_IPV4, IN_LONG, IN_LONG256, IN_STR, IN_SYMBOL, IN_UUID, IN_VARCHAR ->
                    in(call, operation, flags, scope);
            case IN_VARCHAR_ARRAY, NOT_EQ_ALL -> inArray(call, operation, flags, scope);
            case PIVOT_SNAP -> pivotSnap(call, flags, scope);
            case SWITCH -> choose(call, flags, scope);
            default -> -1;
        };
    }

    /**
     * The elements of {@code args}, from 1 on, as the function of {@code operation} reads them.
     */
    private static int appendElements(ScalarLowering.Operation operation, ObjList<Function> args, IntList positions, ColumnBuffer values) throws SqlException {
        final int n = args.size();
        switch (operation) {
            case IN_CHAR -> {
                final IntHashSet set = new IntHashSet(n);
                for (int i = 1; i < n; i++) {
                    InCharFunctionFactory.addCharToSet(set, args.getQuick(i), positions.getQuick(i));
                }
                for (int i = 0, m = set.size(); i < m; i++) {
                    values.appendFixedBits(set.get(i));
                }
                return set.size();
            }
            case IN_DOUBLE -> {
                for (int i = 1; i < n; i++) {
                    values.appendDouble(InDoubleFunctionFactory.parseValue(positions, args.getQuick(i), i));
                }
            }
            case IN_IPV4 -> {
                final LongHashSet set = InIPv4FunctionFactory.makeIPv4HashSet(n);
                for (int i = 1; i < n; i++) {
                    InIPv4FunctionFactory.addIPv4ToSet(args.getQuick(i), positions.getQuick(i), set);
                }
                for (int i = 0, m = set.size(); i < m; i++) {
                    values.appendFixedBits(set.get(i));
                }
                return set.size();
            }
            case IN_LONG -> {
                for (int i = 1; i < n; i++) {
                    values.appendLong(InLongFunctionFactory.parseValue(positions, args.getQuick(i), i));
                }
            }
            case IN_LONG256 -> {
                final Long256Impl parsed = new Long256Impl();
                for (int i = 1; i < n; i++) {
                    final Function element = args.getQuick(i);
                    switch (ColumnType.tagOf(element.getType())) {
                        case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> {
                            final long value = element.getLong(null);
                            if (value == Numbers.LONG_NULL) {
                                values.appendLong256(Long256Impl.NULL_LONG256);
                            } else {
                                parsed.setAll(value, 0, 0, 0);
                                values.appendLong256(parsed);
                            }
                        }
                        default ->
                                values.appendLong256(InLong256FunctionFactory.parseElement(element, positions.getQuick(i), parsed));
                    }
                }
            }
            case IN_STR -> {
                final CharSequenceHashSet set = new CharSequenceHashSet();
                InStrFunctionFactory.parseToString(args, positions, set);
                return appendTexts(set, values);
            }
            case IN_SYMBOL -> {
                for (int i = 1; i < n; i++) {
                    final Function element = args.getQuick(i);
                    final int type = element.getType();
                    if (!element.isConstant() && !ColumnType.isSymbolOrStringOrVarchar(type) && type != ColumnType.CHAR && type != ColumnType.NULL) {
                        throw SqlException.inconvertibleTypes(positions.getQuick(i), type, ColumnType.nameOf(type),
                                ColumnType.SYMBOL, ColumnType.nameOf(ColumnType.SYMBOL));
                    }
                    values.appendStr(InSymbolFunctionFactory.valueText(element, Misc.getThreadLocalSink()));
                }
            }
            case IN_UUID -> {
                final Uuid parsed = new Uuid();
                for (int i = 1; i < n; i++) {
                    InUuidFunctionFactory.parseElement(args.getQuick(i), positions.getQuick(i), parsed);
                    values.append128(parsed.getLo(), parsed.getHi());
                }
            }
            case IN_VARCHAR -> {
                final Utf8SequenceHashSet set = new Utf8SequenceHashSet();
                InVarcharFunctionFactory.parseToVarchar(args, positions, set);
                return appendTexts(set, values);
            }
            default -> throw new AssertionError(operation);
        }
        return n - 1;
    }

    private static int appendTexts(CharSequenceHashSet texts, ColumnBuffer values) {
        final ObjList<CharSequence> list = texts.getList();
        for (int i = 0, n = list.size(); i < n; i++) {
            values.appendStr(list.getQuick(i));
        }
        return list.size();
    }

    private static int appendTexts(Utf8SequenceHashSet texts, ColumnBuffer values) {
        for (int i = 0, n = texts.size(); i < n; i++) {
            values.appendVarchar(texts.get(i));
        }
        return texts.size();
    }

    /**
     * CASE over a key: the arm of the first WHEN value that equals the key. A program
     * looks up the number of the arm among a run of WHEN values of the type of the key, and compares the key with
     * {@code =} where a value has no such key, or fails to convert to one. A run reads the key the call evaluated once,
     * and a later run is the ELSE of the one before it, so nothing evaluates past the match.
     */
    private static int choose(FunctionExpression call, int flags, NativeLoweringScope scope) throws SqlException {
        final SqlExecutionContext context = scope.requireContext(call);
        final NativeProgramWriter writer = scope.writer();
        final int n = call.getArgumentCount();
        final int count = (n - 1) / 2;
        final BoundExpression otherwise = n % 2 == 0 ? call.argumentAt(n - 1) : null;
        final BoundExpression key = call.argumentAt(0);
        final int keyType = key.getDataType();
        if (ColumnType.isNull(keyType)) {
            final ObjList<Function> values = new ObjList<>(count);
            final IntList positions = new IntList(count);
            try {
                for (int i = 0; i < count; i++) {
                    values.add(whenValue(call.argumentAt(2 * i + 1), scope, context));
                    positions.add(call.argumentAt(2 * i + 1).getPosition());
                }
                scope.argument(ColumnType.INT, SwitchFunctionFactory.nullOperandBranch(values, positions, context));
            } finally {
                Misc.freeObjList(values);
            }
            for (int i = 0; i < count; i++) {
                scope.argument(call.argumentAt(2 * i + 2), call.getDataType());
            }
            return finishChoice(call, flags, count, otherwise == null ? -1 : scope.lower(otherwise), scope);
        }

        // the WHEN values as keys, null for one no key equals, and the comparisons of those that are none
        final ObjList<Function> keys = new ObjList<>(count);
        final ObjList<FunctionExpression> equalities = new ObjList<>(count);
        // the key as a call reads it more than once; a FLOAT is looked up as a DOUBLE.
        // Skip LET for a direct input column so SWITCH_KEY reads the column directly and Rust builds a
        // per-symbol lookup table instead of falling back to row-by-row text comparison.
        final boolean isDirectColumn = key instanceof ColumnExpression column
                && ColumnType.tagOf(keyType) != ColumnType.FLOAT
                && scope.bindings().getLocal(column) < 0
                && scope.input().getColumnIndexById(column.getColumnId()) >= 0;
        int operand = -1;
        final ColumnExpression local;
        if (isDirectColumn) {
            local = (ColumnExpression) key;
        } else {
            operand = scope.lower(key);
            if (ColumnType.tagOf(keyType) == ColumnType.FLOAT) {
                scope.argument(operand);
                operand = writer.call(ScalarLowering.Operation.CAST.name(), flags, ColumnType.DOUBLE, 1);
            }
            local = scope.bindings().local(operand, keyType, key.getPosition());
        }
        Throwable primary = null;
        try {
            for (int i = 0; i < count; i++) {
                final BoundExpression when = call.argumentAt(2 * i + 1);
                Function constant = null;
                Function array = null;
                FunctionExpression equality = null;
                final Function value = whenValue(when, scope, context);
                boolean isValueOwnedByKey = false;
                try {
                    switch (ColumnType.tagOf(keyType)) {
                        case ColumnType.ARRAY -> {
                            array = SwitchFunctionFactory.toOperandKey(value, when.getPosition(), keyType, context);
                            if (array != null) {
                                // = reads NULL and the literal ARRAY[] as arrays of a type
                                equality = equality(local, ColumnType.isNull(array.getType()) ? scope.requireInstantiator(when).bindCast(when, keyType, when.getPosition(), context)
                                        : typed(when, array.getType()), context);
                            }
                        }
                        case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64,
                             ColumnType.DECIMAL128,
                             ColumnType.DECIMAL256, ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT,
                             ColumnType.GEOLONG,
                             ColumnType.INTERVAL, ColumnType.LONG128, ColumnType.LONG256, ColumnType.UUID -> {
                            constant = SwitchFunctionFactory.toOperandKey(value, when.getPosition(), keyType, context);
                            isValueOwnedByKey = constant == value;
                        }
                        default -> {
                            constant = SwitchFunctionFactory.getKey(keyType, value, when.getPosition(), key.getPosition(),
                                    context.getCairoEngine().getConfiguration(), context);
                            isValueOwnedByKey = constant != null;
                        }
                    }
                } catch (SqlException | ImplicitCastException e) {
                    equality = equality(local, when, context);
                } finally {
                    if (array != null && array != value) {
                        Misc.free(array);
                    }
                    if (!isValueOwnedByKey) {
                        Misc.free(value);
                    }
                }
                keys.add(constant);
                equalities.add(equality);
            }
            final int body = chooseFrom(0, call, flags, local, keys, equalities, otherwise, scope);
            return isDirectColumn ? body : writer.let(operand, body, flags);
        } catch (Throwable th) {
            primary = th;
            throw th;
        } finally {
            final Throwable cleanup = Misc.freeObjListBestEffort(primary, keys);
            if (primary == null) {
                CairoException.rethrowCleanupFailure(cleanup);
            }
        }
    }

    private static int chooseFrom(int from, FunctionExpression call, int flags, ColumnExpression key, ObjList<Function> keys,
                                  ObjList<FunctionExpression> equalities, @Nullable BoundExpression otherwise, NativeLoweringScope scope) throws SqlException {
        final int count = keys.size();
        if (from == count) {
            return otherwise == null ? -1 : scope.lower(otherwise);
        }
        final boolean isEquality = equalities.getQuick(from) != null;
        int to = from + 1;
        while (to < count && (equalities.getQuick(to) != null) == isEquality) {
            to++;
        }
        final NativeProgramWriter writer = scope.writer();
        if (isEquality) {
            for (int i = from; i < to; i++) {
                scope.argument(equalities.getQuick(i), ColumnType.BOOLEAN);
                scope.argument(call.argumentAt(2 * i + 2), call.getDataType());
            }
            final int rest = chooseFrom(to, call, flags, key, keys, equalities, otherwise, scope);
            if (rest >= 0) {
                scope.argument(rest);
            }
            return writer.call(ScalarLowering.Operation.CASE.name(), flags, call.getDataType(), 2 * (to - from) + (rest >= 0 ? 1 : 0));
        }
        int arms = 0;
        for (int i = from; i < to; i++) {
            final Function value = keys.getQuick(i);
            if (value != null) {
                if (arms++ == 0) {
                    scope.argument(scope.lower(key));
                }
                scope.argument(keyConstant(value, key.getDataType(), writer));
            }
        }
        if (arms == 0) {
            // no key equals a value of the run, whose arms are out of reach
            if (to < count) {
                return chooseFrom(to, call, flags, key, keys, equalities, otherwise, scope);
            }
            // every row takes the ELSE, in the type of the call
            scope.argument(ColumnType.BOOLEAN, 0);
            scope.argument(ColumnType.NULL, 0);
            if (otherwise != null) {
                scope.argument(scope.lower(otherwise));
            }
            return writer.call(ScalarLowering.Operation.CASE.name(), flags, call.getDataType(), otherwise != null ? 3 : 2);
        }
        scope.argument(writer.call("SWITCH_KEY", flags, ColumnType.INT, arms + 1));
        for (int i = from; i < to; i++) {
            if (keys.getQuick(i) != null) {
                scope.argument(call.argumentAt(2 * i + 2), call.getDataType());
            }
        }
        return finishChoice(call, flags, arms, chooseFrom(to, call, flags, key, keys, equalities, otherwise, scope), scope);
    }

    /**
     * The overload of {@code =} that compares {@code key} with {@code when}, whose errors name the WHEN value.
     */
    private static FunctionExpression equality(ColumnExpression key, BoundExpression when, SqlExecutionContext context) throws SqlException {
        final ObjList<Function> probes = new ObjList<>(2);
        probes.add(FunctionResolver.createColumn(key.getPosition(), 0, key.getDataType(), false));
        probes.add(when instanceof ConstantExpression constant ? FunctionInstantiator.constantFunction(constant)
                : FunctionResolver.createColumn(when.getPosition(), 1, when.getDataType(), false));
        final IntList positions = new IntList(2);
        positions.add(key.getPosition());
        positions.add(when.getPosition());
        final FunctionFactoryDescriptor overload = new FunctionResolver(context.getCairoEngine().getConfiguration(),
                context.getCairoEngine().getFunctionFactoryCache()).selectOverload("=", when.getPosition(), probes, positions, context);
        final ObjList<BoundExpression> args = new ObjList<>(2);
        args.add(key);
        args.add(when);
        FunctionResolver.convertTemporalText(overload, new FunctionResolver.TemporalTextArguments<RuntimeException>() {
            @Override
            public void convertArgument(int index, FunctionFactoryDescriptor conversion, int type) {
                final int position = positions.getQuick(index);
                args.setQuick(index, new FunctionExpression().ofConversion(conversion, args.getQuick(index), new TypeExpression().of(type, position), position));
            }

            @Override
            public int getArgumentCount() {
                return args.size();
            }

            @Override
            public int getArgumentFlags(int index) {
                return args.getQuick(index).getFunctionFlags();
            }

            @Override
            public int getArgumentType(int index) {
                return args.getQuick(index).getDataType();
            }
        }, false);
        return new FunctionExpression().of(overload, args, positions, ColumnType.BOOLEAN, 0, when.getPosition());
    }

    private static int finishChoice(FunctionExpression call, int flags, int arms, int otherwise, NativeLoweringScope scope) {
        if (otherwise >= 0) {
            scope.argument(otherwise);
        }
        return scope.writer().choose(flags, call.getDataType(), 1 + arms + (otherwise >= 0 ? 1 : 0), otherwise >= 0);
    }

    private static int in(FunctionExpression call, ScalarLowering.Operation operation, int flags, NativeLoweringScope scope) throws SqlException {
        final int n = call.getArgumentCount();
        if (n == 1) {
            // Rust answers for the empty list without the key
            return -1;
        }
        boolean isConstant = true;
        boolean isFixed = true;
        for (int i = 1; i < n; i++) {
            final BoundExpression element = call.argumentAt(i);
            isConstant &= element instanceof ConstantExpression;
            isFixed &= element.isConstantOrRuntimeConstant();
        }
        if (!isFixed) {
            return inVarying(call, operation, flags, scope);
        }
        if (!isConstant && scope.context() == null) {
            // a caller without a context sets the values of single expressions alone, so each element is a slot
            return -1;
        }
        for (int i = 1; i < n; i++) {
            if (call.argumentAt(i) instanceof BindVariableExpression bind) {
                bind.markDynamicType();
            }
        }
        scope.argumentOf(call, 0);
        final int type = switch (operation) {
            case IN_CHAR -> ColumnType.CHAR;
            case IN_DOUBLE -> ColumnType.DOUBLE;
            case IN_IPV4 -> ColumnType.IPv4;
            case IN_LONG -> ColumnType.LONG;
            case IN_LONG256 -> ColumnType.LONG256;
            case IN_UUID -> ColumnType.UUID;
            case IN_VARCHAR -> ColumnType.VARCHAR;
            default -> ColumnType.STRING;
        };
        final int symbol = operation == ScalarLowering.Operation.IN_SYMBOL ? scope.symbolColumn(call.argumentAt(0)) : -1;
        scope.argument(list(call, 1, n, type, (args, positions, values) -> appendElements(operation, args, positions, values), symbol, scope));
        return contains(call, operation.name(), flags, symbol, scope);
    }

    /**
     * {@code x IN (array)} and {@code x != ALL(array)} over an array of texts, whose elements are the list.
     */
    private static int inArray(FunctionExpression call, ScalarLowering.Operation operation, int flags, NativeLoweringScope scope) throws SqlException {
        final int declared = ColumnType.tagOf(call.getOverload().getArgType(0));
        final boolean isUtf8 = declared == ColumnType.VARCHAR;
        final String name;
        final Elements elements;
        if (operation == ScalarLowering.Operation.NOT_EQ_ALL) {
            name = operation.name();
            elements = (args, positions, values) -> {
                final StringArrayConstant array = (StringArrayConstant) args.getQuick(1);
                final int count = array.size();
                if (isUtf8) {
                    final var sink = Misc.getThreadLocalUtf8Sink();
                    for (int i = 0; i < count; i++) {
                        sink.clear();
                        sink.put(array.item(i));
                        values.appendVarchar(sink);
                    }
                } else {
                    for (int i = 0; i < count; i++) {
                        values.appendStr(array.item(i));
                    }
                }
                return count;
            };
        } else {
            name = switch (declared) {
                case ColumnType.VARCHAR -> ScalarLowering.Operation.IN_VARCHAR.name();
                case ColumnType.STRING -> ScalarLowering.Operation.IN_STR.name();
                default -> ScalarLowering.Operation.IN_SYMBOL.name();
            };
            elements = (args, positions, values) -> {
                if (isUtf8) {
                    final Utf8SequenceHashSet set = new Utf8SequenceHashSet();
                    InVarcharVarcharArrayFunctionFactory.populate(set, args.getQuick(1).getArray(null));
                    return appendTexts(set, values);
                }
                final CharSequenceHashSet set = new CharSequenceHashSet();
                InStrVarcharArrayFunctionFactory.populate(set, args.getQuick(1).getArray(null));
                return appendTexts(set, values);
            };
        }
        scope.argumentOf(call, 0);
        final int symbol = name.equals(ScalarLowering.Operation.IN_SYMBOL.name()) ? scope.symbolColumn(call.argumentAt(0)) : -1;
        scope.argument(list(call, 1, 2, isUtf8 ? ColumnType.VARCHAR : ColumnType.STRING, elements, symbol, scope));
        return contains(call, name, flags, symbol, scope);
    }

    /**
     * IN over a list with an element that changes from row to row, which only numbers have: the key equals one of the
     * elements, in their order. The constants of the list are one set, looked up at the place of the first of them.
     */
    private static int inVarying(FunctionExpression call, ScalarLowering.Operation operation, int flags, NativeLoweringScope scope) throws SqlException {
        final boolean isFloating = operation == ScalarLowering.Operation.IN_DOUBLE;
        if (!isFloating && operation != ScalarLowering.Operation.IN_LONG) {
            throw NativeExpressionLowering.unsupported(call);
        }
        final NativeProgramWriter writer = scope.writer();
        final int type = isFloating ? ColumnType.DOUBLE : ColumnType.LONG;
        final String equality = isFloating ? ScalarLowering.Operation.EQ_DOUBLE.name() : ScalarLowering.Operation.EQ_LONG.name();
        final int n = call.getArgumentCount();
        final int key = scope.lower(call.argumentAt(0));
        int found = -1;
        for (int i = 1; i < n; i++) {
            if (found >= 0) {
                scope.argument(found);
            }
            writer.argument(writer.ref(key), type);
            int to = i;
            while (to < n && call.argumentAt(to) instanceof ConstantExpression) {
                to++;
            }
            final int match;
            if (to > i) {
                // a text that is no number is NULL here, as it is in a row's element
                scope.argument(quietList(call, i, to, type, scope));
                match = writer.call(operation.name(), flags, ColumnType.BOOLEAN, 2);
                i = to - 1;
            } else {
                final BoundExpression element = call.argumentAt(i);
                int value = scope.lower(element);
                if (ColumnType.isSymbolOrStringOrVarchar(element.getDataType())) {
                    scope.argument(value);
                    value = writer.call(ScalarLowering.Operation.CAST.name(), flags, type, 1);
                }
                writer.argument(value, type);
                match = writer.call(equality, flags, ColumnType.BOOLEAN, 2);
            }
            if (found < 0) {
                found = match;
            } else {
                scope.argument(match);
                found = writer.call(ScalarLowering.Operation.OR.name(), flags, ColumnType.BOOLEAN, 2);
            }
        }
        return writer.let(key, scope.negated(call, flags, found), flags);
    }

    /**
     * The WHEN value {@code value}, a key of {@code keyType}, as a constant of the type the switch looks up.
     */
    private static int keyConstant(Function value, int keyType, NativeProgramWriter writer) {
        final int flags = BoundExpression.CONSTANT;
        return switch (ColumnType.tagOf(keyType)) {
            case ColumnType.STRING, ColumnType.SYMBOL -> writer.string(value.getStrA(null), flags);
            case ColumnType.VARCHAR -> writer.varchar(value.getVarcharA(null), flags);
            case ColumnType.FLOAT, ColumnType.DOUBLE ->
                    writer.constant(ColumnType.DOUBLE, Double.doubleToRawLongBits(value.getDouble(null)), flags);
            case ColumnType.BOOLEAN -> writer.constant(keyType, value.getBool(null) ? 1 : 0, flags);
            case ColumnType.BYTE -> writer.constant(keyType, value.getByte(null), flags);
            case ColumnType.SHORT -> writer.constant(keyType, value.getShort(null), flags);
            case ColumnType.CHAR -> writer.constant(keyType, value.getChar(null), flags);
            case ColumnType.INT -> writer.constant(keyType, value.getInt(null), flags);
            case ColumnType.IPv4 -> writer.constant(keyType, value.getIPv4(null), flags);
            case ColumnType.LONG -> writer.constant(keyType, value.getLong(null), flags);
            case ColumnType.DATE -> writer.constant(keyType, value.getDate(null), flags);
            case ColumnType.DECIMAL8 -> writer.constant(keyType, value.getDecimal8(null), flags);
            case ColumnType.DECIMAL16 -> writer.constant(keyType, value.getDecimal16(null), flags);
            case ColumnType.DECIMAL32 -> writer.constant(keyType, value.getDecimal32(null), flags);
            case ColumnType.DECIMAL64 -> writer.constant(keyType, value.getDecimal64(null), flags);
            case ColumnType.DECIMAL128 -> {
                final Decimal128 key = Misc.getThreadLocalDecimal128();
                value.getDecimal128(null, key);
                yield writer.constant(keyType, 0, 0, key.getHigh(), key.getLow(), flags);
            }
            case ColumnType.DECIMAL256 -> {
                final Decimal256 key = Misc.getThreadLocalDecimal256();
                value.getDecimal256(null, key);
                yield writer.constant(keyType, key.getHh(), key.getHl(), key.getLh(), key.getLl(), flags);
            }
            case ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG ->
                    writer.constant(keyType, GeoHashes.getGeoLong(keyType, value, null), flags);
            case ColumnType.INTERVAL -> {
                final Interval key = value.getInterval(null);
                yield writer.constant(keyType, 0, 0, key.getLo(), key.getHi(), flags);
            }
            case ColumnType.LONG128, ColumnType.UUID ->
                    writer.constant(keyType, 0, 0, value.getLong128Lo(null), value.getLong128Hi(null), flags);
            case ColumnType.LONG256 -> {
                final Long256 key = value.getLong256A(null);
                yield writer.constant(keyType, key.getLong0(), key.getLong1(), key.getLong2(), key.getLong3(), flags);
            }
            case ColumnType.TIMESTAMP -> writer.constant(keyType,
                    ColumnType.getTimestampDriver(keyType).from(value.getTimestamp(null), ColumnType.getTimestampType(value.getType())), flags);
            default -> throw new AssertionError(ColumnType.nameOf(keyType));
        };
    }

    /**
     * The set operation {@code name} of the key and the {@link #list} that {@code call} has as its last arguments, which
     * looked its values up in the dictionary of column {@code symbol}, or -1.
     */
    private static int contains(FunctionExpression call, String name, int flags, int symbol, NativeLoweringScope scope) {
        final int lookup = symbol >= 0 ? NativeExpressions.FLAG_LOOKED_UP : 0;
        return scope.negated(call, flags, scope.writer().call(name, flags | lookup, ColumnType.BOOLEAN, 2));
    }

    /**
     * The list of the values that {@code elements} reads from the arguments {@code [from, to)} of {@code call}: part of
     * the program when they are constants, and otherwise a slot each execution fills. Has the keys of the values, STRINGs,
     * looked up for the next call when it looks them up in the SYMBOL column {@code symbol} of the input, or -1.
     */
    private static int list(FunctionExpression call, int from, int to, int type, Elements elements, int symbol, NativeLoweringScope scope) throws SqlException {
        final ObjList<BoundExpression> operands = new ObjList<>(to - from);
        // the functions of the overloads read the elements after the key
        final IntList positions = new IntList(to - from + 1);
        positions.add(call.getArgumentPosition(0));
        boolean isConstant = true;
        for (int i = from; i < to; i++) {
            final BoundExpression operand = call.argumentAt(i);
            operands.add(operand);
            positions.add(call.getArgumentPosition(i));
            isConstant &= operand instanceof ConstantExpression;
        }
        if (isConstant) {
            final ObjList<Function> args = new ObjList<>(positions.size());
            args.add(null);
            for (int i = 0, n = operands.size(); i < n; i++) {
                args.add(FunctionInstantiator.constantFunction((ConstantExpression) operands.getQuick(i)));
            }
            try (ColumnBuffer values = new ColumnBuffer(type, null, args.size())) {
                values.clear();
                final int count = elements.append(args, positions, values);
                final ColumnView view = new ColumnView();
                values.publish(view, null);
                if (symbol >= 0) {
                    scope.lookUp(SymbolLookup.of(symbol, SymbolLookups.textsOf(view, count)));
                }
                return scope.writer().constantList(type, view, count);
            }
        }
        final NativeSlot.Reader reader = (functions, context, values) -> {
            final ObjList<Function> args = new ObjList<>(functions.size() + 1);
            args.add(null);
            for (int i = 0, n = functions.size(); i < n; i++) {
                args.add(functions.getQuick(i));
            }
            return elements.append(args, positions, values);
        };
        final int slot = scope.bindings().slot(new NativeSlot(type, true, operands, () -> reader));
        if (symbol >= 0) {
            scope.lookUp(SymbolLookup.of(symbol, slot));
        }
        return scope.writer().bindList(slot, type, BoundExpression.RUNTIME_CONSTANT);
    }

    /**
     * The key of a pivot as the IN value it equals, see {@link PivotSnapFunctionFactory}. An execution fails when two
     * of its values are too close to tell apart.
     */
    private static int pivotSnap(FunctionExpression call, int flags, NativeLoweringScope scope) throws SqlException {
        final boolean isFloat = ColumnType.tagOf(call.argumentAt(0).getDataType()) == ColumnType.FLOAT;
        scope.argument(call.argumentAt(0), ColumnType.DOUBLE);
        scope.argument(list(call, 1, call.getArgumentCount(), ColumnType.DOUBLE, (args, positions, values) -> {
            final DoubleKeyIndex index = new DoubleKeyIndex();
            PivotSnapFunctionFactory.populateIndex(index, args, positions, isFloat);
            for (int i = 0, n = index.size(); i < n; i++) {
                values.appendDouble(index.getKey(i));
            }
            return index.size();
        }, -1, scope));
        return scope.writer().call(ScalarLowering.Operation.PIVOT_SNAP.name(), flags, call.getDataType(), 2);
    }

    /**
     * A list of the constants {@code [from, to)} of {@code call} for a list whose elements parse quietly.
     */
    private static int quietList(FunctionExpression call, int from, int to, int type, NativeLoweringScope scope) throws SqlException {
        return list(call, from, to, type, (args, positions, values) -> {
            for (int i = 1, n = args.size(); i < n; i++) {
                final Function element = args.getQuick(i);
                final boolean isText = ColumnType.isSymbolOrStringOrVarchar(element.getType());
                if (type == ColumnType.DOUBLE) {
                    values.appendDouble(isText ? Numbers.parseDoubleQuiet(element.getStrA(null)) : element.getDouble(null));
                } else {
                    values.appendLong(isText ? Numbers.parseLongQuiet(element.getStrA(null)) : element.getLong(null));
                }
            }
            return args.size() - 1;
        }, -1, scope);
    }

    /**
     * The constant {@code array} as an array of {@code type}, which the literal {@code ARRAY[]} takes where it is read.
     */
    private static BoundExpression typed(BoundExpression array, int type) {
        return array.getDataType() == type || !(array instanceof FunctionExpression call) ? array
                : new FunctionExpression().of(call.getOverload(), call.getArguments(), call.getArgumentPositions(), type, call.getFunctionFlags(), call.getPosition());
    }

    /**
     * The value of the constant {@code when}, for the caller to free: a plan holds a constant of some types, such as an
     * array, as a call.
     */
    private static Function whenValue(BoundExpression when, NativeLoweringScope scope, SqlExecutionContext context) throws SqlException {
        if (when instanceof ConstantExpression constant) {
            return FunctionInstantiator.constantFunction(constant);
        }
        return scope.requireInstantiator(when).instantiate(when, scope.input(), context);
    }

    /**
     * Reads the elements of a list from the functions of its arguments.
     */
    @FunctionalInterface
    private interface Elements {
        /**
         * Appends the elements to {@code values} and returns their number. {@code args} holds the functions from index 1
         * on, whose {@code positions} are at the same index.
         */
        int append(ObjList<Function> args, IntList positions, ColumnBuffer values) throws SqlException;
    }
}
