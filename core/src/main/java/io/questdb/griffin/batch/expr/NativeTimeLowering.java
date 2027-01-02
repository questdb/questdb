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

import io.questdb.griffin.batch.plan.PlanRules;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.kernel.NativeDateLocales;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeTickCalendars;
import io.questdb.griffin.engine.functions.PolicyTextFunctionFactory;
import io.questdb.griffin.engine.functions.TemporalTextFunctionFactory;
import io.questdb.griffin.engine.functions.bool.InTimestampTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.constants.IntervalTextConstant;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.griffin.model.CompiledTickExpression;
import io.questdb.griffin.model.IntervalSearch;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;

/**
 * The part of {@link NativeExpressionLowering} for the calls over time that a program does not hold as the binder built
 * them:
 * <ul>
 * <li>Text that a comparison compares with an instant reads as the values of the operand's type around the instant it
 * spells: an INTERVAL from the first value not before the instant to the last one not after it. The operand equals the
 * text when it lies in the interval, which is empty for text more precise than the operand.</li>
 * <li>An IN searches the ranges its elements spell. The ranges of a list of constants are constants of the program;
 * otherwise those of the elements that no row changes are a list the execution sets as it opens.</li>
 * <li>TODAY, TOMORROW and YESTERDAY read the clock of the execution from a slot, and so does an IN over the text of
 * each row, which may have date variables.</li>
 * </ul>
 */
final class NativeTimeLowering {
    /**
     * A longer list of constants is a list the execution sets: it takes no instructions of the program.
     */
    private static final int MAX_CONSTANT_RANGES = 1024;
    private static final int READ_CEIL = 2;
    /**
     * Not the reading of a comparison: the text converts implicitly.
     */
    private static final int READ_CONVERSION = 0;
    private static final int READ_FLOOR = 1;

    private NativeTimeLowering() {
    }

    /**
     * Writes {@code call} and returns its instruction, or -1 when it lowers as any other call.
     */
    static int lower(FunctionExpression call, NativeLoweringScope scope) throws SqlException {
        final FunctionFactory implementation = call.getOverload().getImplementation();
        final int type = call.getDataType();
        if (implementation instanceof TemporalTextFunctionFactory) {
            return temporalText(call, scope);
        }
        if (implementation instanceof PolicyTextFunctionFactory && (type == ColumnType.DATE || ColumnType.isTimestamp(type))) {
            return text(call.argumentAt(0), type, 0, READ_CONVERSION, true, scope);
        }
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        if (operation == null) {
            return -1;
        }
        return switch (operation) {
            case BETWEEN -> between(call, scope);
            case EQ_DATE, EQ_TIMESTAMP, LT_TIMESTAMP -> comparison(call, operation, scope);
            case EQ_SYMBOL_TIMESTAMP -> symbolEquality(call, scope);
            case INTERVAL -> {
                argument(call.argumentAt(0), scope);
                argument(call.argumentAt(1), scope);
                scope.writer().immediate(call.getPosition());
                yield write("INTERVAL", call, type, 2, scope);
            }
            case IN_TIMESTAMP, IN_TIMESTAMP_INTERVAL -> in(call, scope);
            case TODAY, TOMORROW, YESTERDAY -> day(call, type, scope);
            default -> -1;
        };
    }

    private static void argument(BoundExpression argument, NativeLoweringScope scope) throws SqlException {
        scope.argument(argument, argument.getDataType());
    }

    private static int between(FunctionExpression call, NativeLoweringScope scope) throws SqlException {
        final BoundExpression key = call.argumentAt(0);
        final int keyType = ColumnType.getImplicitTimestampType(key.getDataType());
        final boolean isTemporalKey = ColumnType.isTimestamp(ColumnType.getTimestampType(key.getDataType()));
        argument(key, scope);
        for (int i = 1; i < 3; i++) {
            final BoundExpression endpoint = call.argumentAt(i);
            if (endpoint.getDataType() == ColumnType.CURSOR) {
                cursorBounds(endpoint, keyType, scope);
            } else if (hasTemporalCeil(endpoint)) {
                temporalSide(endpoint, keyType, scope);
            } else if (ColumnType.isTimestamp(key.getDataType()) && ColumnType.isVarcharOrString(endpoint.getDataType()) && isFixed(endpoint)) {
                scope.argument(range(endpoint, keyType, keyType, endpoint.getPosition(), false, scope));
            } else if (!isTemporalKey && (endpoint.getDataType() == ColumnType.TIMESTAMP_NANO || ColumnType.isSymbolOrStringOrVarchar(endpoint.getDataType()))) {
                int lowered = scope.lower(endpoint);
                if (ColumnType.isSymbolOrStringOrVarchar(endpoint.getDataType())) {
                    lowered = scope.writer().read(lowered, ColumnType.TIMESTAMP_NANO);
                }
                scope.argument(scope.writer().read(lowered, ColumnType.LONG));
            } else {
                argument(endpoint, scope);
            }
        }
        return write("BETWEEN", call, call.getDataType(), 3, scope);
    }

    /**
     * A comparison of an instant with text that reads as the values around the instant it spells, or -1 for any other.
     */
    private static int comparison(FunctionExpression call, ScalarLowering.Operation operation, NativeLoweringScope scope) throws SqlException {
        final boolean isSwapped = call.getOverload().isSwapped();
        final BoundExpression left = call.argumentAt(isSwapped ? 1 : 0);
        final BoundExpression right = call.argumentAt(isSwapped ? 0 : 1);
        final int leftType = left.getDataType();
        final int rightType = right.getDataType();
        final boolean isEqual = operation != ScalarLowering.Operation.LT_TIMESTAMP;
        if (isEqual && (hasTemporalCeil(left) || hasTemporalCeil(right))) {
            final int target = operation == ScalarLowering.Operation.EQ_DATE ? ColumnType.DATE
                    : ColumnType.getHigherPrecisionTimestampType(ColumnType.getTimestampType(leftType), ColumnType.getTimestampType(rightType));
            temporalSide(left, target, scope);
            temporalSide(right, target, scope);
            scope.writer().immediate(target);
            return write("EQ_TEMPORAL", call, call.getDataType(), 2, scope);
        }
        if (operation == ScalarLowering.Operation.EQ_DATE) {
            return -1;
        }
        final boolean isLeftText = isRuntimeText(left, rightType);
        if (!isLeftText && !isRuntimeText(right, leftType)) {
            return -1;
        }
        final int target = isLeftText ? rightType : leftType;
        for (int i = 0; i < 2; i++) {
            final BoundExpression side = i == 0 ? left : right;
            if (i == 0 != isLeftText) {
                argument(side, scope);
            } else if (isEqual) {
                scope.argument(range(side, target, target, side.getPosition(), false, scope));
            } else {
                // left of < the text is the last instant it spells, right of it the first
                scope.argument(text(side, target, side.getPosition(), isLeftText ? READ_FLOOR : READ_CEIL, false, scope));
            }
        }
        if (isEqual) {
            scope.writer().immediate(target);
        }
        return write(isEqual ? "EQ_TEMPORAL" : operation.name(), call, call.getDataType(), 2, scope);
    }

    /**
     * Adds an endpoint of a BETWEEN that a sub-query computes: a slot of the first value not before the instant of its
     * row and the last one not after it.
     */
    private static void cursorBounds(BoundExpression endpoint, int keyType, NativeLoweringScope scope) {
        final int slot = scope.bindings().slot(NativeSlot.bounds(endpoint, keyType));
        scope.argument(scope.writer().bind(slot, ColumnType.INTERVAL_RAW, BoundExpression.RUNTIME_CONSTANT));
    }

    /**
     * The day of TODAY, TOMORROW or YESTERDAY in the precision of {@code intervalType}.
     */
    private static int day(FunctionExpression call, int intervalType, NativeLoweringScope scope) throws SqlException {
        now(IntervalUtils.getTimestampTypeByIntervalType(intervalType), scope);
        final int count = call.getArgumentCount();
        if (count > 0) {
            argument(call.argumentAt(0), scope);
        }
        scope.writer().immediate(switch (call.getOverload().getScalarLowering()) {
            case TODAY -> 0;
            case TOMORROW -> 1;
            default -> -1;
        });
        return write("DAY_INTERVAL", call, intervalType, count + 1, scope);
    }

    private static int in(FunctionExpression call, NativeLoweringScope scope) throws SqlException {
        final BoundExpression key = call.argumentAt(0);
        final int count = call.getArgumentCount();
        if (count == 1) {
            argument(key, scope);
            return write("IN_TIMESTAMP", call, call.getDataType(), 1, scope);
        }
        final int intervalType = IntervalUtils.getIntervalType(ColumnType.getImplicitTimestampType(key.getDataType()));
        final BoundExpression right = call.argumentAt(1);
        if (count == 2 && ColumnType.isInterval(right.getDataType())) {
            argument(key, scope);
            if (isDay(right)) {
                // the day has the precision of the key
                scope.argument(day((FunctionExpression) right, intervalType, scope));
            } else {
                argument(right, scope);
            }
            return write("IN_INTERVAL", call, call.getDataType(), 2, scope);
        }
        final int flags = NativeExpressionLowering.flags(call);
        final boolean isLenient = isLenient(call);
        final ObjList<BoundExpression> fixed = new ObjList<>(count);
        for (int i = 1; i < count; i++) {
            if (isFixed(call.argumentAt(i))) {
                fixed.add(call.argumentAt(i));
            }
        }
        final int value = scope.lower(key);
        if (fixed.size() == count - 1) {
            return inRanges(call, value, fixed, intervalType, flags, scope);
        }
        if (IntervalSearch.isSingleIntervalText(count, right.getDataType())) {
            return inText(call, value, 1, true, isLenient, flags, scope);
        }
        // the elements that change from row to row count only where no other element holds the key, which every part of
        // the search reads
        final NativeProgramWriter writer = scope.writer();
        final int partFlags = flags & ~NativeExpressions.FLAG_NEGATED;
        final IntList parts = new IntList(count);
        if (fixed.size() > 0) {
            parts.add(inRanges(call, writer.ref(value), fixed, intervalType, partFlags, scope));
        }
        for (int i = 1; i < count; i++) {
            final BoundExpression element = call.argumentAt(i);
            if (isFixed(element)) {
                continue;
            }
            parts.add(ColumnType.isSymbolOrStringOrVarchar(element.getDataType())
                    ? inText(call, writer.ref(value), i, false, isLenient, partFlags, scope) : scope.lower(element));
        }
        scope.argument(writer.ref(value));
        for (int i = 0, n = parts.size(); i < n; i++) {
            scope.argument(parts.getQuick(i));
        }
        return writer.let(value, writer.call("IN_ELEMENTS", flags, call.getDataType(), 1 + parts.size()), partFlags);
    }

    /**
     * Whether {@code key} is in the ranges of the elements {@code fixed} of an IN, which no row changes: constants of
     * the program, or a slot when a value of the execution or the clock decides them.
     */
    private static int inRanges(FunctionExpression call, int key, ObjList<BoundExpression> fixed, int intervalType, int flags,
                                NativeLoweringScope scope) throws SqlException {
        final int count = fixed.size();
        final ObjList<Function> values = new ObjList<>(count);
        boolean isConstant = true;
        for (int i = 0; i < count && isConstant; i++) {
            if (fixed.getQuick(i) instanceof ConstantExpression constant) {
                values.add(FunctionInstantiator.constantFunction(constant));
                // the intervals of a date variable follow the clock
                isConstant = call.getArgumentCount() > 2 || !isTickText(constant, values.getQuick(0));
            } else {
                isConstant = false;
            }
        }
        final LongList ranges = new LongList();
        if (isConstant) {
            ranges(call, values, scope.requireConfiguration(call), Numbers.LONG_NULL, ranges);
        }
        final NativeProgramWriter writer = scope.writer();
        if (!isConstant || ranges.size() > 2 * MAX_CONSTANT_RANGES) {
            for (int i = 0; i < count; i++) {
                if (fixed.getQuick(i) instanceof BindVariableExpression bind) {
                    bind.markDynamicType();
                }
            }
            final int timestampType = IntervalUtils.getTimestampTypeByIntervalType(intervalType);
            final NativeSlot.Reader reader = (functions, context, out) -> {
                final LongList search = new LongList();
                ranges(call, functions, context.getCairoEngine().getConfiguration(), context.getNow(timestampType), search);
                for (int i = 0, n = search.size(); i < n; i += 2) {
                    out.append128(search.getQuick(i), search.getQuick(i + 1));
                }
                return search.size() / 2;
            };
            final int slot = scope.bindings().slot(new NativeSlot(intervalType, true, fixed, () -> reader));
            scope.argument(key);
            scope.argument(writer.bindList(slot, intervalType, BoundExpression.RUNTIME_CONSTANT));
            return writer.call("IN_RANGES", flags, ColumnType.BOOLEAN, 2);
        }
        scope.argument(key);
        for (int i = 0, n = ranges.size(); i < n; i += 2) {
            scope.argument(interval(ranges.getQuick(i), ranges.getQuick(i + 1), intervalType, scope));
        }
        return writer.call("IN_RANGES", flags, ColumnType.BOOLEAN, 1 + ranges.size() / 2);
    }

    /**
     * Whether {@code key} is in what the text of each row spells: intervals, or as an element of a list an instant
     * before that. Text that spells neither matches no key as the only text; as an element it fails, or is NULL when
     * the call is lenient. Only the only text may have date variables, which read the clock from a slot.
     */
    private static int inText(FunctionExpression call, int key, int index, boolean isOnlyText, boolean isLenient, int flags,
                              NativeLoweringScope scope) throws SqlException {
        final CairoConfiguration configuration = scope.requireConfiguration(call);
        final int keyType = call.argumentAt(0).getDataType();
        final int timestampType = ColumnType.getImplicitTimestampType(keyType);
        final int text = scope.lower(call.argumentAt(index));
        scope.argument(key);
        scope.argument(text);
        if (isOnlyText) {
            now(timestampType, scope);
        }
        final NativeProgramWriter writer = scope.writer();
        writer.immediate(call.getArgumentPosition(index));
        writer.immediate(isLenient ? 1 : 0);
        writer.immediate(keyType == ColumnType.DATE ? ColumnType.DATE : timestampType);
        writer.immediate(NativeDateLocales.idOf(configuration.getDefaultDateLocale()));
        writer.immediate(NativeTickCalendars.idOf(configuration.getFactoryProvider().getTickCalendarServiceFactory().getInstance()));
        writer.immediate(configuration.getSqlIntervalMaxBracketDepth());
        writer.immediate(configuration.getSqlIntervalIncrementalMergeThreshold());
        writer.immediate(configuration.getSqlIntervalMaxIntervalsAfterMerge());
        return writer.call(isOnlyText ? "IN_INTERVAL_TEXT" : "IN_ELEMENT_TEXT", flags, ColumnType.BOOLEAN, isOnlyText ? 3 : 2);
    }

    private static int interval(long start, long end, int type, NativeLoweringScope scope) {
        return scope.writer().constant(type, 0, 0, start, end, BoundExpression.CONSTANT);
    }

    /**
     * Whether {@code expression} is TODAY, TOMORROW or YESTERDAY.
     */
    private static boolean isDay(BoundExpression expression) {
        if (!(expression instanceof FunctionExpression call) || call.getOverload().getScalarLowering() == null) {
            return false;
        }
        return switch (call.getOverload().getScalarLowering()) {
            case TODAY, TOMORROW, YESTERDAY -> true;
            default -> false;
        };
    }

    /**
     * Whether {@code element}, an element of an IN, has one value for all rows.
     */
    private static boolean isFixed(BoundExpression element) {
        return (element.getFunctionFlags() & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) != 0
                && PlanRules.hasNoInputRow(element);
    }

    private static boolean isLenient(FunctionExpression call) throws SqlException {
        final FunctionFactory implementation = call.getOverload().getImplementation();
        return implementation instanceof InTimestampTimestampFunctionFactory && implementation.getPolicyVariant() == implementation;
    }

    /**
     * Whether the value is text that a comparison with a value of {@code otherType} reads when the expression opens.
     */
    private static boolean isRuntimeText(BoundExpression e, int otherType) {
        return ColumnType.isTimestamp(otherType) && ColumnType.isVarcharOrString(e.getDataType())
                && (e.getFunctionFlags() & BoundExpression.RUNTIME_CONSTANT) != 0 && PlanRules.hasNoInputRow(e);
    }

    /**
     * Whether {@code constant} is text whose intervals follow the clock.
     */
    private static boolean isTickText(ConstantExpression constant, Function value) {
        if (!ColumnType.isVarcharOrString(constant.getDataType())) {
            return false;
        }
        final IntervalSearch search = constant.getIntervalSearch();
        if (search != null) {
            return search.getCompiledExpr() != null;
        }
        final CharSequence text = value.getStrA(null);
        return text != null && InTimestampTimestampFunctionFactory.containsDateVariable(text);
    }

    /**
     * Adds the clock of the execution as the next argument, a timestamp of {@code type}.
     */
    private static void now(int type, NativeLoweringScope scope) {
        scope.argument(scope.writer().bind(scope.bindings().slot(NativeSlot.now(type)), type, BoundExpression.RUNTIME_CONSTANT));
    }

    /**
     * The values of {@code operandType} around the instant that text spells, in {@code comparedType}, the type the
     * comparison compares in: a coarser one rounds the first value up and the last one down.
     */
    private static int range(BoundExpression text, int operandType, int comparedType, int position, boolean isLenient, NativeLoweringScope scope) throws SqlException {
        if (text instanceof ConstantExpression constant) {
            final long ceil = readConstantTemporal(constant, operandType, position, true, isLenient);
            final long floor = readConstantTemporal(constant, operandType, position, false, isLenient);
            final TimestampDriver driver = ComparedInstant.getDriver(comparedType);
            return interval(
                    driver.ceilFrom(ceil, operandType),
                    driver.floorFrom(floor, operandType),
                    ColumnType.INTERVAL_RAW,
                    scope
            );
        }
        return range("TEMPORAL_RANGE", text, operandType, comparedType, position, isLenient, scope);
    }

    /**
     * As the range above, for text that is no constant, by the operation {@code name}.
     */
    private static int range(String name, BoundExpression text, int operandType, int comparedType, int position, boolean isLenient, NativeLoweringScope scope) throws SqlException {
        argument(text, scope);
        scope.writer().immediate(position);
        scope.writer().immediate(operandType);
        scope.writer().immediate(comparedType);
        scope.writer().immediate(isLenient ? 1 : 0);
        return write(name, text, ColumnType.INTERVAL_RAW, 1, scope);
    }

    /**
     * Computes the ranges of the elements of an IN that no row changes, see {@link #isFixed}: sorted, disjoint pairs of
     * the first and the last instant, in the precision of the key. {@code values} holds the functions of these
     * elements, opened, in their order. Only text with a date variable reads {@code now}, the clock of the execution in
     * that precision.
     */
    private static void ranges(FunctionExpression call, ObjList<Function> values, CairoConfiguration configuration, long now, LongList out) throws SqlException {
        final BoundExpression key = call.argumentAt(0);
        final int timestampType = ColumnType.getImplicitTimestampType(key.getDataType());
        final int keyType = key.getDataType() == ColumnType.DATE ? ColumnType.DATE : timestampType;
        final int count = call.getArgumentCount();
        final boolean isLenient = isLenient(call);
        out.clear();
        if (IntervalSearch.isSingleIntervalText(count, call.argumentAt(1).getDataType())) {
            textRanges(call.argumentAt(1), values.getQuick(0), keyType, timestampType, configuration, now, isLenient, out);
            return;
        }
        boolean isConstant = true;
        for (int i = 1; i < count; i++) {
            isConstant &= call.argumentAt(i) instanceof ConstantExpression;
        }
        final InTimestampTimestampFunctionFactory.TextElementReader reader = new InTimestampTimestampFunctionFactory.TextElementReader();
        for (int i = 1, at = 0; i < count; i++) {
            if (!isFixed(call.argumentAt(i))) {
                continue;
            }
            final Function value = values.getQuick(at++);
            final int position = call.getArgumentPosition(i);
            if (value instanceof IntervalTextConstant text) {
                out.add(text.getIntervalSearch().getIntervals());
            } else if (isConstant && ColumnType.isSymbolOrStringOrVarchar(value.getType())) {
                // text of a constant list that spells no instant is an error of the SQL text
                reader.read(keyType, configuration, value.getStrA(null), position, out);
            } else {
                InTimestampTimestampFunctionFactory.addElement(out, value, null, keyType, configuration, position, isLenient, reader);
            }
        }
        IntervalUtils.sortAndUnionInPlace(out, 0);
    }

    /**
     * A symbol equals the instant its text spells. A symbol that no row changes reads with the rows all the same, unlike
     * other such text: an execution without rows finds no malformed one.
     */
    private static int symbolEquality(FunctionExpression call, NativeLoweringScope scope) throws SqlException {
        final int at = call.getOverload().isSwapped() ? 1 : 0;
        final BoundExpression symbol = call.argumentAt(at);
        final BoundExpression value = call.argumentAt(1 - at);
        final int type = value.getDataType();
        final FunctionFactory factory = call.getOverload().getImplementation();
        final boolean isLenient = factory.getPolicyVariant() == factory;
        // the error of a malformed symbol has no position
        scope.argument(symbol instanceof ConstantExpression ? range(symbol, type, type, 0, isLenient, scope)
                : range("SYMBOL_RANGE", symbol, type, type, 0, isLenient, scope));
        argument(value, scope);
        scope.writer().immediate(type);
        return write("EQ_TEMPORAL", call, call.getDataType(), 2, scope);
    }

    /**
     * Adds a side of an equality or an endpoint of a BETWEEN that compares in {@code comparedType}.
     */
    private static void temporalSide(BoundExpression side, int comparedType, NativeLoweringScope scope) throws SqlException {
        if (hasTemporalCeil(side)) {
            final FunctionExpression call = (FunctionExpression) side;
            final FunctionFactory factory = call.getOverload().getImplementation();
            final boolean isLenient = factory.getPolicyVariant() == factory;
            scope.argument(range(call.argumentAt(0), call.getDataType(), comparedType, call.getArgumentPosition(0), isLenient, scope));
        } else {
            argument(side, scope);
        }
    }

    /**
     * Text a comparison or a parameter reads as one value.
     */
    private static int temporalText(FunctionExpression call, NativeLoweringScope scope) throws SqlException {
        final FunctionFactory factory = call.getOverload().getImplementation();
        final boolean isCeil = factory.getSignature().contains("_ceil(");
        final int reading = isCeil ? READ_CEIL : hasTemporalCeil(call) ? READ_FLOOR : READ_CONVERSION;
        if (reading == READ_CONVERSION
                && (call.getFunctionFlags() & BoundExpression.RUNTIME_CONSTANT) != 0
                && PlanRules.hasNoInputRow(call)) {
            return NativeExpressionLowering.lowerValue(call, scope.writer(), scope.bindings());
        }
        return text(call.argumentAt(0), call.getDataType(), call.getArgumentPosition(0), reading, factory.getPolicyVariant() == factory, scope);
    }

    private static int text(BoundExpression text, int type, int position, int reading, boolean isLenient, NativeLoweringScope scope) throws SqlException {
        if (reading != READ_CONVERSION && text instanceof ConstantExpression constant) {
            final long value = readConstantTemporal(constant, type, position, reading == READ_CEIL, isLenient);
            return scope.writer().constant(type, value, BoundExpression.CONSTANT);
        }
        argument(text, scope);
        scope.writer().immediate(position);
        scope.writer().immediate(reading);
        scope.writer().immediate(isLenient ? 1 : 0);
        return write("TEMPORAL_TEXT", text, type, 1, scope);
    }

    /**
     * The ranges of the only text of an IN, which it searches as intervals.
     */
    private static void textRanges(
            BoundExpression text,
            Function value,
            int keyType,
            int timestampType,
            CairoConfiguration configuration,
            long now,
            boolean isLenient,
            LongList out
    ) throws SqlException {
        final int position = text.getPosition();
        final int type = value.getType();
        if (!ColumnType.isVarcharOrString(type)) {
            throw SqlException.$(position, "unsupported bind variable type [").put(ColumnType.nameOf(type)).put("] expected one of [STRING or VARCHAR]");
        }
        if (text instanceof ConstantExpression constant) {
            CompiledTickExpression ticks = null;
            if (constant.getIntervalSearch() != null) {
                ticks = constant.getIntervalSearch().getCompiledExpr();
                if (ticks == null) {
                    out.add(constant.getIntervalSearch().getIntervals());
                    return;
                }
            }
            final CharSequence s = value.getStrA(null);
            if (ticks == null && s != null && InTimestampTimestampFunctionFactory.containsDateVariable(s)) {
                ticks = IntervalUtils.compileTickExpr(ColumnType.getTimestampDriver(timestampType), configuration, s, 0, s.length(), position, keyType);
            }
            if (ticks != null) {
                ticks.evaluate(out, now);
                return;
            }
        }
        final ComparedInstant instant = new ComparedInstant();
        final StringSink sink = new StringSink();
        try {
            IntervalSearch.parseIntervals(keyType, configuration, value.getStrA(null), position, instant, out, sink);
        } catch (SqlException e) {
            if (!isLenient) {
                throw e;
            }
            out.clear();
            IntervalSearch.parseIntervals(keyType, configuration, null, position, instant, out, sink);
        }
    }

    private static int write(CharSequence name, BoundExpression expression, int type, int count, NativeLoweringScope scope) {
        return scope.writer().call(name, NativeExpressionLowering.flags(expression), type, count);
    }

    static boolean hasTemporalCeil(BoundExpression e) {
        return e instanceof FunctionExpression fn
                && fn.getOverload().getImplementation() instanceof TemporalTextFunctionFactory
                && hasTemporalCeil(fn.getOverload().getFactory().getSignature());
    }

    static boolean hasTemporalCeil(String signature) {
        return signature.contains("_exact(") || signature.contains("_floor(") || signature.contains("_symmetric(");
    }

    /**
     * The value of {@code type} that a comparison reads constant text as, see {@link #temporalText}.
     */
    static long readConstantTemporal(ConstantExpression constant, int type, int position, boolean isCeil, boolean isLenient) throws SqlException {
        final boolean isVarchar = ColumnType.isVarchar(constant.getDataType());
        return readConstantTemporal(constant, isVarchar, ComparedInstant.getDriver(type), position, isCeil, isLenient, new ComparedInstant());
    }

    static long readConstantTemporal(
            ConstantExpression constant,
            boolean isVarchar,
            TimestampDriver driver,
            int position,
            boolean isCeil,
            boolean isLenient,
            ComparedInstant instant
    ) throws SqlException {
        final Function fn = FunctionInstantiator.constantFunction(constant);
        try {
            if (isVarchar) {
                instant.ofText(driver, fn.getVarcharA(null));
            } else {
                instant.ofText(driver, fn.getStrA(null));
            }
            return isCeil ? instant.getCeil(driver) : instant.getFloor(driver);
        } catch (NumericException e) {
            if (!isLenient) {
                throw SqlException.invalidDate(fn.getStrA(null), position);
            }
            return Numbers.LONG_NULL;
        } catch (ImplicitCastException e) {
            if (!isLenient) {
                throw SqlException.$(position, e.getFlyweightMessage());
            }
            return Numbers.LONG_NULL;
        }
    }
}
