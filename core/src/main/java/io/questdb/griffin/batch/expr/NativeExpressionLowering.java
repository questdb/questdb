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
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.kernel.NativeDateLocales;
import io.questdb.griffin.batch.kernel.NativeColumns;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.engine.functions.PolicyTextFunctionFactory;
import io.questdb.griffin.engine.functions.TemporalTextFunctionFactory;
import io.questdb.griffin.engine.functions.bool.EagerAndFunctionFactory;
import io.questdb.griffin.engine.functions.bool.GuardedFilterFunctionFactory;
import io.questdb.griffin.engine.functions.bool.InSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastStrToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastVarcharToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.conditional.CaseCommon;
import io.questdb.griffin.engine.functions.str.ConcatFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndFunctionFactory;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.std.Chars;
import io.questdb.std.Long256;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.DateLocaleFactory;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.datetime.millitime.DateFormatUtils;
import io.questdb.std.datetime.nanotime.NanosFormatUtils;
import org.jetbrains.annotations.Nullable;

/**
 * Lowers a bound expression into a program of the Rust expression engine, see {@link NativeProgramWriter}: a column of
 * the input into the column's index in the input, a constant into its value, a bind variable into a slot whose value
 * the execution sets when it opens, and a call into the operation its overload lowers to, with its arguments in the
 * order of the operation. A CAST's type argument is the type of the call, so the program does not carry it.
 * <p>
 * The lowering decides nothing: Rust resolves each operation for the types of its arguments, or rejects a program it
 * cannot run when the execution creates it. The calls that need more than their arguments have a lowering of their own:
 * {@link NativeTimeLowering} those over time, {@link NativeSetLowering} those that look a value up in a set, {@link NativeExecutionLowering} those that read the
 * execution or the server, and {@link NativeRandomLowering} the random functions.
 */
public final class NativeExpressionLowering {
    private static final String CAST_REGCLASS = "CAST_REGCLASS";
    private static final String POLICY_TEXT = "POLICY_TEXT";

    private NativeExpressionLowering() {
    }

    /**
     * Checks that every scalar call in {@code expression} declares a batch route, without lowering or instantiating
     * any function. Used by Java-evaluated batch paths (lazy projections, row-by-row filters, server columns) so an
     * unrouted function fails at plan description time before any function is instantiated.
     */
    public static void checkBatchRoutes(BoundExpression expression) throws SqlException {
        if (expression instanceof FunctionExpression call) {
            final FunctionFactoryDescriptor overload = call.getOverload();
            final FunctionFactory implementation = overload.getImplementation();
            if (call.getDataType() == ColumnType.CURSOR || implementation.isCursor()) {
                return;
            }
            if (!hasBatchRoute(call, overload, implementation)) {
                throw SqlException.$(call.getPosition(), "function declares no batch route: ").put(overload.getFactory().getSignature());
            }
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                checkBatchRoutes(call.argumentAt(i));
            }
        }
    }

    /**
     * Writes {@code expression}, one of the program of {@code scope}, and returns its instruction.
     */
    public static int lower(BoundExpression expression, NativeLoweringScope scope) throws SqlException {
        final NativeProgramWriter writer = scope.writer();
        final int previous = writer.at(expression.getPosition());
        final int instruction = lowerAt(expression, scope);
        writer.at(previous);
        return instruction;
    }

    private static boolean hasBatchRoute(FunctionExpression call, FunctionFactoryDescriptor overload, FunctionFactory implementation) {
        return overload.getScalarLowering() != null
                || NativeExecutionLowering.isHostFactory(implementation)
                || implementation instanceof RndFunctionFactory
                || implementation instanceof TemporalTextFunctionFactory
                || implementation instanceof PolicyTextFunctionFactory
                || implementation instanceof EagerAndFunctionFactory
                || GuardedFilterFunctionFactory.isGuardedFilter(call)
                || implementation instanceof CastStrToDecimalFunctionFactory strDec && strDec.getPolicyVariant() == strDec
                || implementation instanceof CastVarcharToDecimalFunctionFactory varDec && varDec.getPolicyVariant() == varDec;
    }

    private static int lowerAt(BoundExpression expression, NativeLoweringScope scope) throws SqlException {
        final NativeProgramWriter writer = scope.writer();
        final int type = expression.getDataType();
        final int flags = flags(expression);
        if (expression instanceof ColumnExpression column) {
            final int local = scope.bindings().getLocal(column);
            if (local >= 0) {
                return writer.ref(local);
            }
            final int index = scope.input().getColumnIndexById(column.getColumnId());
            if (index < 0) {
                throw SqlException.$(expression.getPosition(), "the batch has no such column");
            }
            return writer.column(index, type);
        }
        if (expression instanceof ConstantExpression constant) {
            return lowerConstant(constant, type, flags, writer);
        }
        if (expression instanceof BindVariableExpression || expression instanceof CursorExpression && type != ColumnType.CURSOR) {
            return lowerValue(expression, writer, scope.bindings());
        }
        if (expression instanceof FunctionExpression call) {
            if (ColumnType.isDecimal(type)) {
                checkDecimalConstants(call, scope);
            } else if (type == ColumnType.BOOLEAN) {
                checkCursorCalls(call, scope);
            }
            final int special = lowerSpecial(call, call.getFunctionFlags() & NativeExpressions.FLAG_MASK, scope);
            if (special >= 0) {
                return special;
            }
            final FunctionFactoryDescriptor overload = call.getOverload();
            final ScalarLowering.Operation operation = overload.getScalarLowering();
            if (operation == ScalarLowering.Operation.DATE_TRUNC && !ColumnType.isTimestamp(type)) {
                // a unit no longer than the precision of the value, which stays as it is
                return scope.lower(call.argumentAt(1));
            }
            if (operation == ScalarLowering.Operation.LENGTH_STR) {
                return lowerLength(call.argumentAt(0), scope);
            }
            if (operation == ScalarLowering.Operation.AND && call.getArgumentCount() > 2) {
                return (int) lowerConjunction(call, 0, call.getArgumentCount(), scope);
            }
            final String name = operationName(call, overload, operation);
            final int n = call.getArgumentCount();
            final boolean isSwapped = overload.isSwapped() && n == 2;
            int count = 0;
            for (int i = 0; i < n; i++) {
                final int at = isSwapped ? 1 - i : operation == ScalarLowering.Operation.DATEADD_WITH_TIMEZONE && i < 3 ? 2 - i : i;
                final BoundExpression argument = call.argumentAt(at);
                if (argument instanceof TypeExpression || operation == ScalarLowering.Operation.CAST && at == 1) {
                    // the type of a cast, a text where it has parameters, as varchar(10) has
                    continue;
                }
                final int declared = declaredType(overload, at);
                if (operation == ScalarLowering.Operation.CAST && type == ColumnType.IPv4) {
                    // an address reads a CHAR as the text its overload declares, and a narrower integer as an INT
                    writer.argument(writer.read(scope.lower(argument), declared), declared);
                } else {
                    scope.argument(argument, declared);
                }
                count++;
            }
            if (operation == ScalarLowering.Operation.CAST && !ColumnType.isDecimal(call.argumentAt(0).getDataType()) && !ColumnType.isSymbol(type)) {
                // the errors of a cast show its operand, but for those of a decimal and of a SYMBOL without memory for its texts
                writer.at(call.getArgumentPosition(0));
            }
            int lookup = 0;
            if (operation != null) {
                writeImmediates(call, operation, isSwapped, scope);
                lookup = switch (operation) {
                    case EQ_SYMBOL, EQ_SYMBOL_CHAR, EQ_SYMBOL_STR, EQ_VARCHAR_STR ->
                            lookUpEqual(call, operation, scope);
                    default -> 0;
                };
            }
            return writer.call(name, flags | lookup, type, count);
        }
        throw unsupported(expression);
    }

    /**
     * The flags of the instruction of {@code expression}.
     */
    static int flags(BoundExpression expression) {
        final int flags = expression.getFunctionFlags() & NativeExpressions.FLAG_MASK;
        return expression instanceof FunctionExpression call && call.getOverload().isNegated() ? flags | NativeExpressions.FLAG_NEGATED : flags;
    }

    /**
     * Writes the value of {@code expression}, which no row changes: a slot the execution fills as it opens. A SYMBOL
     * takes the text of the value.
     */
    static int lowerValue(BoundExpression expression, NativeProgramWriter writer, NativeBindings bindings) {
        final int slot = bindings.slot(NativeSlot.value(expression));
        final int type = bindings.getSlots().getQuick(slot).getType();
        final int value = writer.bind(slot, type, BoundExpression.RUNTIME_CONSTANT);
        return ColumnType.isSymbol(expression.getDataType()) ? toSymbol(value, BoundExpression.RUNTIME_CONSTANT, writer) : value;
    }

    static SqlException unsupported(BoundExpression expression) {
        return SqlException.$(Math.max(expression.getPosition(), 0), "the native expression engine cannot evaluate ")
                .put(expression.getClass().getSimpleName());
    }

    private static void checkPattern(FunctionExpression call, String message) throws SqlException {
        final ConstantExpression pattern = constantArgument(call, 1);
        if (FunctionInstantiator.constantFunction(pattern).getStrA(null) == null) {
            throw SqlException.$(pattern.getPosition(), message);
        }
    }

    /**
     * The type the overload declares for argument {@code index}; the last declared type repeats for a variadic tail.
     */
    static int declaredType(FunctionFactoryDescriptor overload, int index) {
        final int count = overload.getSigArgCount();
        return count == 0 ? ColumnType.UNDEFINED : overload.getArgType(Math.min(index, count - 1));
    }

    /**
     * The type of the values a program computes for one of {@code type}: a text for an array of texts, and an INT for a
     * record and a regclass, which stands for a value no reader of a column reads.
     */
    public static int valueType(int type) {
        return NativeColumns.valueType(type);
    }

    /**
     * The year a pattern of {@code type} adds to one of two digits, which each precision takes from the clock when it loads.
     */
    private static int firstYearOfCentury(int type) {
        return type == ColumnType.DATE ? DateFormatUtils.adjustYear(0)
                : ColumnType.isTimestampNano(type) ? NanosFormatUtils.adjustYear(0) : MicrosFormatUtils.adjustYear(0);
    }

    /**
     * {@code value} as a reader of {@code type} reads it. The getter of a timestamp returns the units of the type of the
     * value, which this converts to those of {@code type}.
     */
    static int read(int value, int type, NativeProgramWriter writer) {
        final int timestampType = timestampTypeOf(writer.typeOf(value), type);
        if (timestampType == type) {
            return writer.read(value, type);
        }
        writer.argument(writer.read(value, timestampType), timestampType);
        return writer.call(ScalarLowering.Operation.CAST.name(), 0, type, 1);
    }

    /**
     * The timestamp type in whose units the getter of a timestamp returns a value of {@code valueType}: {@code type}, the
     * one that a reader asks for, where they need no conversion.
     */
    public static int timestampTypeOf(int valueType, int type) {
        final int timestampType = ColumnType.isTimestamp(type) ? ColumnType.getTimestampType(valueType) : ColumnType.UNDEFINED;
        return timestampType == ColumnType.UNDEFINED ? type : timestampType;
    }

    private static int lowerConstant(ConstantExpression constant, int type, int flags, NativeProgramWriter writer) throws SqlException {
        switch (ColumnType.tagOf(type)) {
            case ColumnType.STRING -> {
                return writer.string(constant.getStrValue(), flags);
            }
            case ColumnType.ARRAY_STRING -> {
                return writer.string(constant.getStringArrayValue().text(), flags);
            }
            case ColumnType.SYMBOL -> {
                return toSymbol(writer.string(constant.getStrValue(), flags), flags, writer);
            }
            case ColumnType.VARCHAR -> {
                return writer.varchar(constant.getVarcharValue(), flags);
            }
            case ColumnType.ARRAY, ColumnType.BINARY -> {
                // the only constant of these types is NULL
                return writer.nullOf(type, flags);
            }
            case ColumnType.UUID, ColumnType.LONG128 -> {
                return writer.constant(type, 0, 0, constant.getLong128Lo(), constant.getLong128Hi(), flags);
            }
            case ColumnType.INTERVAL -> {
                return writer.constant(type, 0, 0, constant.getLongValue(), constant.getIntervalHi(), flags);
            }
            case ColumnType.LONG256 -> {
                final Long256 value = constant.getLong256Value();
                return writer.constant(type, value.getLong0(), value.getLong1(), value.getLong2(), value.getLong3(), flags);
            }
            case ColumnType.DECIMAL128, ColumnType.DECIMAL256 -> {
                return writer.constant(type, constant.getDecimalHh(), constant.getDecimalHl(), constant.getDecimalLh(), constant.getLongValue(), flags);
            }
            default -> {
                final int width = NativeProgramWriter.width(type);
                if (width < 1 || width > 8) {
                    throw unsupported(constant);
                }
                return writer.constant(type, constant.getLongValue(), flags);
            }
        }
    }

    /**
     * Has the function of {@code call} reject an operand it cannot read when that is a call that returns a cursor, whose
     * column its factory alone tells: binding, which rejects the column of a sub-query, left it to the function.
     */
    private static void checkCursorCalls(FunctionExpression call, NativeLoweringScope scope) throws SqlException {
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression argument = call.argumentAt(i);
            if (argument.getDataType() == ColumnType.CURSOR && argument.getCursorOutput() == null) {
                scope.requireInstantiator(call).checkOperands(call, scope.input(), scope.requireContext(call));
                return;
            }
        }
    }

    /**
     * Fails the compile for a constant that a CASE, a SWITCH or a COALESCE returns and the decimal type of {@code call}
     * cannot hold, whether or not a row chooses it, as the functions of the call do.
     */
    private static void checkDecimalConstants(FunctionExpression call, NativeLoweringScope scope) throws SqlException {
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        final boolean isCase = operation == ScalarLowering.Operation.CASE;
        final boolean isSwitch = operation == ScalarLowering.Operation.SWITCH;
        if (!isCase && !isSwitch && operation != ScalarLowering.Operation.COALESCE) {
            return;
        }
        final int type = call.getDataType();
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            // the values of a CASE follow their conditions, those of a SWITCH its key and theirs, and the ELSE is last
            final boolean isValue = i == n - 1 || !isCase && !isSwitch || i > 0 && i % 2 == (isCase ? 1 : 0);
            if (isValue && call.argumentAt(i) instanceof ConstantExpression constant && constant.getDataType() != type) {
                CaseCommon.getCastFunction(FunctionInstantiator.constantFunction(constant), constant.getPosition(), type,
                        scope.requireConfiguration(call), scope.requireContext(call)).close();
            }
        }
    }

    /**
     * The name of the operation {@code call} lowers to: that of {@code operation}, but for the calls Rust tells apart.
     */
    private static String operationName(FunctionExpression call, FunctionFactoryDescriptor overload, ScalarLowering.@Nullable Operation operation)
            throws SqlException {
        final FunctionFactory implementation = overload.getImplementation();
        if (implementation instanceof PolicyTextFunctionFactory
                || (implementation instanceof CastStrToDecimalFunctionFactory || implementation instanceof CastVarcharToDecimalFunctionFactory)
                && implementation.getPolicyVariant() == implementation) {
            return POLICY_TEXT;
        }
        if (operation == null) {
            throw SqlException.$(call.getPosition(), "function declares no batch route: ").put(overload.getFactory().getSignature());
        }
        if (operation == ScalarLowering.Operation.CAST
                && FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(1)) == ColumnType.REGCLASS) {
            // the type of the call is INT, which a text casts to as well
            return CAST_REGCLASS;
        }
        if (operation == ScalarLowering.Operation.CONCAT) {
            if (call.getArgumentCount() == 0) {
                throw SqlException.$(call.getPosition(), "no arguments provided");
            }
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                final BoundExpression argument = call.argumentAt(i);
                if (!ConcatFunctionFactory.isSupported(argument.getDataType())) {
                    throw ConcatFunctionFactory.unsupportedType(argument.getDataType(), argument.getPosition());
                }
            }
        }
        return operation.name();
    }

    private static int conjunctionFlags(int leftFlags, int rightFlags) {
        int flags = leftFlags & rightFlags & BoundExpression.CONSTANT;
        flags |= (leftFlags | rightFlags) & (BoundExpression.NON_DETERMINISTIC | BoundExpression.RANDOM
                | BoundExpression.NO_RANDOM_ACCESS | BoundExpression.NO_PARALLELISM | BoundExpression.SERIAL);
        flags |= leftFlags & rightFlags & BoundExpression.STABLE_WITHIN_EXECUTION;
        if ((leftFlags & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) != 0
                && (rightFlags & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) != 0
                && ((leftFlags | rightFlags) & BoundExpression.RUNTIME_CONSTANT) != 0) {
            flags |= BoundExpression.RUNTIME_CONSTANT;
        }
        return flags;
    }

    /**
     * Lowers an n-ary AND into a balanced tree of binary AND instructions so left-to-right short-circuit order and
     * top-level conjunct order stay unchanged while tree depth stays logarithmic.
     */
    private static long lowerConjunction(FunctionExpression call, int lo, int hi, NativeLoweringScope scope) throws SqlException {
        final int count = hi - lo;
        if (count == 1) {
            final BoundExpression operand = call.argumentAt(lo);
            return ((long) operand.getFunctionFlags() << 32) | (scope.lower(operand) & 0xFFFF_FFFFL);
        }
        final int mid = lo + (count >>> 1);
        final long left = lowerConjunction(call, lo, mid, scope);
        final long right = lowerConjunction(call, mid, hi, scope);
        final int combinedFlags = conjunctionFlags((int) (left >>> 32), (int) (right >>> 32));
        final NativeProgramWriter writer = scope.writer();
        writer.argument((int) left, ColumnType.BOOLEAN);
        writer.argument((int) right, ColumnType.BOOLEAN);
        final int instr = writer.call(ScalarLowering.Operation.AND.name(), combinedFlags & NativeExpressions.FLAG_MASK, ColumnType.BOOLEAN, 2);
        return ((long) combinedFlags << 32) | (instr & 0xFFFF_FFFFL);
    }

    /**
     * The number of the locale the names of the dates of {@code call} have, the default one of the server.
     */
    private static int localeOf(FunctionExpression call, NativeLoweringScope scope) throws SqlException {
        return NativeDateLocales.idOf(scope.requireConfiguration(call).getDefaultDateLocale());
    }

    /**
     * Writes the number of characters of {@code text}, -1 for NULL. Java computes that of a slice, of a padded text and
     * of the dump of a BINARY from the lengths of their operands, without the text and the errors only the text has.
     */
    private static int lowerLength(BoundExpression text, NativeLoweringScope scope) throws SqlException {
        final NativeProgramWriter writer = scope.writer();
        final int flags = flags(text);
        if (text instanceof FunctionExpression call && call.getDataType() == ColumnType.STRING && call.getOverload().getScalarLowering() != null) {
            final int n = call.getArgumentCount();
            final BoundExpression first = n > 0 ? call.argumentAt(0) : null;
            switch (call.getOverload().getScalarLowering()) {
                case LPAD, RPAD -> {
                    // the length of a padding reads the texts it pads and fills with
                    lengthOf(first, scope);
                    scope.argument(call.argumentAt(1), ColumnType.INT);
                    if (n > 2) {
                        lengthOf(call.argumentAt(2), scope);
                    }
                    return writer.call("PAD_LENGTH", flags, ColumnType.INT, n);
                }
                case SUBSTRING -> {
                    // a slice to the end of the text never fails, so its text has the length to return
                    if (n == 3) {
                        scope.argument(lowerLength(first, scope));
                        scope.argument(call.argumentAt(1), ColumnType.INT);
                        scope.argument(call.argumentAt(2), ColumnType.INT);
                        return writer.call("SUBSTRING_LENGTH", flags, ColumnType.INT, n);
                    }
                }
                case TO_CHAR_BINARY -> {
                    scope.argument(first, ColumnType.BINARY);
                    scope.argument(writer.call(ScalarLowering.Operation.LENGTH_BINARY.name(), flags, ColumnType.INT, 1));
                    return writer.call("TO_CHAR_BINARY_LENGTH", flags, ColumnType.INT, 1);
                }
                default -> {
                }
            }
        }
        scope.argument(text, ColumnType.STRING);
        return writer.call(ScalarLowering.Operation.LENGTH_STR.name(), flags, ColumnType.INT, 1);
    }

    /**
     * Adds the length of the computed {@code text} as an argument.
     */
    private static void lengthOf(BoundExpression text, NativeLoweringScope scope) throws SqlException {
        scope.argument(text, ColumnType.STRING);
        scope.argument(scope.writer().call(ScalarLowering.Operation.LENGTH_STR.name(), flags(text), ColumnType.INT, 1));
    }

    /**
     * Writes a call that needs more than its arguments, or returns -1 for one that does not. {@code flags} are those of
     * the call without the negation its overload declares, see {@link NativeLoweringScope#flagsOf}.
     */
    private static int lowerSpecial(FunctionExpression call, int flags, NativeLoweringScope scope) throws SqlException {
        if (call.getOverload().getImplementation() instanceof RndFunctionFactory) {
            return NativeRandomLowering.lower(call, flags, scope);
        }
        int special = NativeTimeLowering.lower(call, scope);
        if (special < 0) {
            special = NativeSetLowering.lower(call, flags, scope);
        }
        if (special < 0) {
            special = NativeExecutionLowering.lower(call, flags, scope);
        }
        return special >= 0 ? special : NativeArrayLowering.lower(call, scope);
    }

    /**
     * The symbol whose text is {@code text}.
     */
    static int toSymbol(int text, int flags, NativeProgramWriter writer) {
        writer.argument(text, writer.typeOf(text));
        return writer.call(ScalarLowering.Operation.CAST.name(), flags, ColumnType.SYMBOL, 1);
    }

    /**
     * Has the key of the value looked up with which {@code call}, an {@code operation} whose arguments are lowered,
     * compares a SYMBOL column of the input, when no row changes it and Java knows its text, and returns the flag of the
     * call.
     */
    private static int lookUpEqual(FunctionExpression call, ScalarLowering.Operation operation, NativeLoweringScope scope) {
        final int left = scope.symbolColumn(call.argumentAt(0));
        final int column = left >= 0 ? left : scope.symbolColumn(call.argumentAt(1));
        if (column < 0) {
            return 0;
        }
        final BoundExpression value = call.argumentAt(left >= 0 ? 1 : 0);
        final boolean isVarchar = operation == ScalarLowering.Operation.EQ_VARCHAR_STR;
        final boolean isCompared = switch (ColumnType.tagOf(value.getDataType())) {
            // the comparison converts any other value first
            case ColumnType.CHAR, ColumnType.NULL, ColumnType.STRING, ColumnType.SYMBOL -> !isVarchar;
            case ColumnType.VARCHAR -> isVarchar;
            default -> false;
        };
        if (!isCompared) {
            return 0;
        }
        if (value instanceof ConstantExpression constant) {
            final ObjList<String> texts = new ObjList<>(1);
            texts.add(Chars.toString(InSymbolFunctionFactory.valueText(FunctionInstantiator.constantFunction(constant), Misc.getThreadLocalSink())));
            return scope.lookUp(SymbolLookup.of(column, texts));
        }
        return value instanceof BindVariableExpression || value instanceof CursorExpression
                ? scope.lookUp(SymbolLookup.of(column, scope.bindings().slot(NativeSlot.value(value)))) : 0;
    }

    /**
     * Writes what an operation needs beside its arguments: the limit of its result, the positions its errors show, and
     * the names and years of dates.
     */
    private static void writeImmediates(FunctionExpression call, ScalarLowering.Operation operation, boolean isSwapped, NativeLoweringScope scope)
            throws SqlException {
        final NativeProgramWriter writer = scope.writer();
        switch (operation) {
            case BASE64 -> {
                writer.immediate(scope.requireConfiguration(call).getBinaryEncodingMaxLength());
                writer.immediate(call.argumentAt(1).getPosition());
            }
            case BAR -> {
                // a character of a bar takes three bytes
                writer.immediate(scope.requireConfiguration(call).getStrFunctionMaxBufferLength() / 3);
                writer.immediate(call.argumentAt(3).getPosition());
            }
            // their errors name an argument by its position: a coordinate out of range, a text that is no network, a
            // geohash that is no prefix
            case GEO_DISTANCE_METERS, GEO_WITHIN_RADIUS_LATLON, IPV4_CONTAINED_BY, IPV4_CONTAINED_BY_OR_EQUAL,
                 IPV4_CONTAINS,
                 IPV4_CONTAINS_OR_EQUAL, WITHIN_GEOHASH -> {
                for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                    writer.immediate(call.getArgumentPosition(isSwapped ? 1 - i : i));
                }
            }
            case DATEADD -> writer.immediate(call.argumentAt(1).getPosition());
            case DATEADD_WITH_TIMEZONE -> {
                writer.immediate(NativeDateLocales.idOf(DateLocaleFactory.EN_LOCALE));
                writer.immediate(call.argumentAt(1).getPosition());
                writer.immediate(call.argumentAt(0).getPosition());
                writer.immediate(call.argumentAt(3).getPosition());
            }
            case TIMESTAMP_FLOOR_OFFSET, TIMESTAMP_FLOOR_OFFSET_UTC -> {
                writer.immediate(NativeDateLocales.idOf(DateLocaleFactory.EN_LOCALE));
                writer.immediate(call.argumentAt(3).getPosition());
                writer.immediate(call.argumentAt(4).getPosition());
            }
            case TO_DATE, TO_TIMESTAMP -> {
                if (call.getArgumentCount() == 2) {
                    checkPattern(call, "pattern is required");
                    writer.immediate(localeOf(call, scope));
                    writer.immediate(firstYearOfCentury(call.getDataType()));
                    writer.immediate(DateFormatUtils.adjustYearMillennium(0));
                }
            }
            case TO_PG_DATE -> {
                writer.immediate(NativeDateLocales.idOf(DateLocaleFactory.EN_LOCALE));
                writer.immediate(firstYearOfCentury(ColumnType.DATE));
            }
            case TO_STR -> {
                checkPattern(call, "format must not be null");
                writer.immediate(localeOf(call, scope));
            }
            case TO_TIMEZONE, TO_UTC -> {
                writer.immediate(NativeDateLocales.idOf(DateLocaleFactory.EN_LOCALE));
                writer.immediate(call.argumentAt(1).getPosition());
            }
            case JSON_EXTRACT -> {
                NativeExpressions.linkJson();
                writer.immediate(scope.requireConfiguration(call).getStrFunctionMaxBufferLength());
            }
            case MATCH, NOT_MATCH -> writer.immediate(call.getArgumentPosition(1));
            case REGEXP_REPLACE -> {
                writer.immediate(scope.requireConfiguration(call).getStrFunctionMaxBufferLength());
                writer.immediate(call.getPosition());
                writer.immediate(call.getArgumentPosition(1));
                writer.immediate(call.getArgumentPosition(2));
            }
            case LPAD, REPLACE, RPAD ->
                    writer.immediate(scope.requireConfiguration(call).getStrFunctionMaxBufferLength());
            case SPLIT_PART -> writer.immediate(call.argumentAt(2).getPosition());
            default -> {
            }
        }
    }

    /**
     * The argument at {@code index} of {@code call}, which the overload's signature requires to be a constant: binding
     * folds it into a {@link ConstantExpression}.
     */
    static ConstantExpression constantArgument(FunctionExpression call, int index) {
        final FunctionFactoryDescriptor overload = call.getOverload();
        assert FunctionFactoryDescriptor.isConstant(overload.getArgTypeWithFlags(Math.min(index, overload.getSigArgCount() - 1))) : call.getSignature();
        return (ConstantExpression) call.argumentAt(index);
    }
}
