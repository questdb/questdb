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

package io.questdb.griffin.bind;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.TemporalReading;
import io.questdb.griffin.engine.functions.TemporalTextFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastIntToDateFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastLongToDateFunctionFactory;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.constants.DateConstant;
import io.questdb.griffin.engine.functions.constants.IntervalTextConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.griffin.model.IntervalSearch;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.RequirementFact;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

/**
 * Canonicalizes TIMESTAMP and DATE comparison literals, BETWEEN bounds, and IN-list members
 * to the compared operand's precision while reusing scratch pools across calls.
 */
final class TemporalLiteralBinder implements Mutable {
    /**
     * The instant each constant a canonicalization compares with a TIMESTAMP or DATE operand reads as, by the index of
     * its argument, see {@link #readTemporalConstant}: the canonicalization replaces the constant by a value it reads
     * there, see {@link #replaceTemporalConstant}.
     */
    private final ObjList<ComparedInstant> argumentInstants = new ObjList<>();
    private final IntList argumentLeafMarks;
    private final ObjList<BoundExpression> arguments;
    private final FunctionBinder binder;
    /**
     * The stand-ins of the call the binder creates: a call creates its arguments before it canonicalizes its
     * comparison, so each canonicalization reuses all of them.
     */
    private final ObjList<CanonicalTimestampConstant> canonicalTimestamps = new ObjList<>();
    // the text a PIVOT IN value, or a SYMBOL constant compared with a TIMESTAMP, spells, see bindComparedValue() and
    // validateTimestampText()
    private final ComparedInstant comparedInstant = new ComparedInstant();
    private final BindContext ctx;
    // the arguments of the call over two distinct values, see distinctValueComparison()
    private final IntList distinctPositions = new IntList(2);
    private final ObjList<Function> distinctValues = new ObjList<>(2);
    // the indexes of the members a canonicalization drops, see canonicalizeTemporalMembers()
    private final IntList droppedMembers = new IntList();
    // the intervals of a text member a canonicalization reads, see canonicalizeTemporalMembers()
    private final LongList memberIntervals = new LongList();
    private final StringSink memberSink = new StringSink();
    private final FunctionResolver resolver;
    private int canonicalTimestampCount;

    TemporalLiteralBinder(
            FunctionBinder binder,
            BindContext ctx,
            FunctionResolver resolver,
            ObjList<BoundExpression> arguments,
            IntList argumentLeafMarks
    ) {
        this.binder = binder;
        this.ctx = ctx;
        this.resolver = resolver;
        this.arguments = arguments;
        this.argumentLeafMarks = argumentLeafMarks;
    }

    @Override
    public void clear() {
        canonicalTimestampCount = 0;
        distinctPositions.clear();
        distinctValues.clear();
        droppedMembers.clear();
        memberIntervals.clear();
        memberSink.clear();
    }

    static boolean isCaseText(int type) {
        return type == ColumnType.STRING || type == ColumnType.VARCHAR || type == ColumnType.SYMBOL;
    }

    /**
     * A call that searches the intervals of its only text, see {@link FunctionFactory#isIntervalSearch()}: a key of
     * TIMESTAMP, TIMESTAMP_NS or DATE type, a constant one included, and a constant STRING or VARCHAR text, see
     * {@link IntervalSearch#isSingleIntervalText}.
     */
    static boolean isIntervalSearch(FunctionFactoryDescriptor overload, ObjList<Function> args) {
        return overload.getFactory().isIntervalSearch() && args.size() == 2 && FunctionResolver.isTemporal(args.getQuick(0).getType())
                && args.getQuick(1).isConstant() && IntervalSearch.isSingleIntervalText(2, args.getQuick(1).getType());
    }

    /**
     * The intervals the text at {@code index} carries from the binding of the call a rewrite binds again, see
     * {@link IntervalTextConstant}, or null for text the binder has not read.
     */
    private static @Nullable IntervalSearch boundIntervalSearch(ObjList<Function> args, int index) {
        return args.getQuick(index) instanceof IntervalTextConstant text ? text.getIntervalSearch() : null;
    }

    /**
     * STRING, VARCHAR or SYMBOL text that is constant, NULL text included.
     */
    private static boolean isConstantText(Function function) {
        return function.isConstant() && isCaseText(function.getType());
    }

    /**
     * Whether a comparison constant already holds a value at the operand's precision: its type is the operand's.
     */
    private static boolean isOperandTyped(ObjList<Function> args, int index, int operandType) {
        return args.getQuick(index).getType() == operandType;
    }

    /**
     * A TIMESTAMP or DATE constant: a comparison constant the binder brings to the precision of the operand it is
     * compared with.
     */
    private static boolean isTemporalConstant(Function function) {
        return function.isConstant() && FunctionResolver.isTemporal(function.getType());
    }

    /**
     * A TIMESTAMP or DATE value that is not a constant: the side of a comparison whose precision the
     * constants on the other side adopt.
     */
    private static boolean isTemporalOperand(Function function) {
        return !function.isConstant() && FunctionResolver.isTemporal(function.getType());
    }

    /**
     * The text of a STRING, VARCHAR or SYMBOL constant, a literal or the text a fold made; null for NULL text or any
     * other expression.
     */
    private static CharSequence literalText(BoundExpression expression) {
        return expression instanceof ConstantExpression constant ? constant.getText() : null;
    }

    /**
     * The error of text a comparison compares with a TIMESTAMP or DATE that spells no instant, see
     * {@link #timestampTextError(CharSequence, int, CharSequence, int)}.
     */
    private static SqlException timestampTextError(CharSequence operator, BoundExpression argument, boolean isDate, CharSequence text, int position) {
        final boolean isBetween = SqlKeywords.isBetweenKeyword(operator);
        if (!isBetween && !FunctionResolver.isTemporalComparisonOperator(operator) || isDate) {
            return SqlException.invalidDate(text, position);
        }
        final boolean isLiteral = argument instanceof ConstantExpression constant && constant.isStringLiteral();
        if (isBetween) {
            return isLiteral ? SqlException.invalidDate(position) : SqlException.invalidDate(text, position);
        }
        if (Chars.equals(operator, '=') || FunctionResolver.isNotEqualsOperator(operator)) {
            if (Chars.indexOf(text, ';') >= 0) {
                return SqlException.$(position, isLiteral ? "not a timestamp, use IN keyword with intervals" : "Not a date, use IN keyword with intervals");
            }
            return isLiteral ? SqlException.$(position, "invalid timestamp") : SqlException.invalidDate(text, position);
        }
        return isLiteral ? SqlException.position(position).put("Invalid date [str='").put(text).put("']") : SqlException.invalidDate(text, position);
    }

    /**
     * The instant the comparison constant at {@code index} reads as, see {@link #argumentInstants}.
     */
    private ComparedInstant argumentInstant(int index) {
        while (argumentInstants.size() <= index) {
            argumentInstants.add(new ComparedInstant());
        }
        return argumentInstants.getQuick(index);
    }

    /**
     * A stand-in for the TIMESTAMP constant {@code value} at {@code timestampType}, which is not NULL.
     */
    private CanonicalTimestampConstant canonicalTimestamp(long value, int timestampType) {
        if (canonicalTimestampCount == canonicalTimestamps.size()) {
            canonicalTimestamps.add(new CanonicalTimestampConstant());
        }
        return canonicalTimestamps.getQuick(canonicalTimestampCount++).of(value, timestampType);
    }

    /**
     * Rounds the two symmetric bounds of the operand inward to its precision when both are constants, each where the call
     * spells it, toward the other, so a bound the operand holds keeps its value and the text that spells it, folding the
     * call to false when no value lies between them, see {@link TemporalReading#SYMMETRIC}; a single constant bound
     * reaches the operand's precision only when it is exact there, so the call compares it with the other, runtime,
     * bound at its finer precision, at which a text bound then reads. A NULL text bound reads as the NULL of the
     * operand's type.
     */
    private Function canonicalizeTemporalBounds(CharSequence operator, ObjList<Function> args, int operandIndex, int loIndex, int hiIndex)
            throws SqlException {
        final Function operand = args.getQuick(operandIndex);
        final int operandType = operand.getType();
        final boolean isLoText = isConstantText(args.getQuick(loIndex));
        final boolean isHiText = isConstantText(args.getQuick(hiIndex));
        final boolean isLoConstant = isLoText || !operand.isConstant() && isTemporalConstant(args.getQuick(loIndex));
        final boolean isHiConstant = isHiText || !operand.isConstant() && isTemporalConstant(args.getQuick(hiIndex));
        if (!isLoConstant && !isHiConstant) {
            return null;
        }
        final TimestampDriver driver = ComparedInstant.getDriver(operandType);
        long loValue = Numbers.LONG_NULL;
        int loType = operandType;
        if (isLoConstant) {
            final ComparedInstant lo = readComparedConstant(operator, args, loIndex, driver);
            loValue = lo.getValue();
            loType = lo.getType();
        }
        long hiValue = Numbers.LONG_NULL;
        int hiType = operandType;
        if (isHiConstant) {
            final ComparedInstant hi = readComparedConstant(operator, args, hiIndex, driver);
            hiValue = hi.getValue();
            hiType = hi.getType();
        }
        if (isLoConstant && isHiConstant) {
            if (!isLoText && !isHiText && isOperandTyped(args, loIndex, operandType) && isOperandTyped(args, hiIndex, operandType)) {
                return null;
            }
            if (loValue == Numbers.LONG_NULL || hiValue == Numbers.LONG_NULL) {
                replaceTextConstant(args, loIndex, isLoText, loValue, loType, operandType);
                replaceTextConstant(args, hiIndex, isHiText, hiValue, hiType, operandType);
                return null;
            }
            final long low = driver.betweenLo(loValue, loType, hiValue, hiType);
            final long high = driver.betweenHi(loValue, loType, hiValue, hiType);
            if (low > high) {
                return BooleanConstant.FALSE;
            }
            final boolean isLoLower = driver.ceilFrom(loValue, loType) == low;
            replaceTemporalConstant(args, loIndex, isLoLower ? low : high, operandType);
            replaceTemporalConstant(args, hiIndex, isLoLower ? high : low, operandType);
            return null;
        }
        final int index = isLoConstant ? loIndex : hiIndex;
        final boolean isText = isLoConstant ? isLoText : isHiText;
        final long value = isLoConstant ? loValue : hiValue;
        final int type = isLoConstant ? loType : hiType;
        if (!isText && isOperandTyped(args, index, operandType)) {
            return null;
        }
        if (value != Numbers.LONG_NULL && driver.isExactFrom(value, type)) {
            replaceTemporalConstant(args, index, driver.ceilFrom(value, type), operandType);
        } else {
            replaceTextConstant(args, index, isText, value, type, operandType);
        }
        return null;
    }

    /**
     * Brings the constant at {@code index}, which the call compares with the operand at {@code operandIndex}, to the
     * operand's precision as {@code reading} says, see {@link #canonicalizeTemporalComparison}: constant text compared
     * with any TIMESTAMP or DATE operand, and a TIMESTAMP or DATE constant of another type compared with one that is not
     * constant.
     */
    private Function canonicalizeTemporalConstant(
            FunctionFactoryDescriptor overload,
            CharSequence operator,
            ObjList<Function> args,
            int operandIndex,
            int index,
            TemporalReading reading,
            int position,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final Function operand = args.getQuick(operandIndex);
        final int operandType = operand.getType();
        final boolean isText = isConstantText(args.getQuick(index));
        if (!isText && (operand.isConstant() || !isTemporalConstant(args.getQuick(index)) || isOperandTyped(args, index, operandType))) {
            return null;
        }
        final TimestampDriver driver = ComparedInstant.getDriver(operandType);
        final ComparedInstant constant = readComparedConstant(operator, args, index, driver);
        if (constant.getValue() == Numbers.LONG_NULL) {
            replaceTextConstant(args, index, isText, Numbers.LONG_NULL, operandType, operandType);
            return null;
        }
        final long ceil = constant.getCeil(driver);
        final long floor = constant.getFloor(driver);
        final boolean isExact = ceil == floor;
        switch (reading) {
            case CEIL -> replaceTemporalConstant(args, index, ceil, operandType);
            case FLOOR -> replaceTemporalConstant(args, index, floor, operandType);
            default -> {
                assert reading == TemporalReading.EXACT : "a symmetric bound reads with its pair";
                if (!isExact) {
                    return distinctValueComparison(overload, operandIndex, operandType, position, executionContext);
                }
                replaceTemporalConstant(args, index, ceil, operandType);
            }
        }
        return null;
    }

    /**
     * Brings each member of a membership test that the test compares with a TIMESTAMP or DATE key, see
     * {@link FunctionFactory#isMembershipTest}, to the key's precision, in one pass from the first member to the last,
     * so the first member that fails reports its error. A key of any type that holds instants qualifies, a constant
     * one included. A member reads as an instant: a TIMESTAMP or DATE constant, see {@link #readTemporalConstant}, an
     * integral constant over a DATE key, which spells milliseconds as {@code =} reads it, or constant text, which an
     * interval search reads by {@link IntervalSearch#parseElement}, the one rule a list element and the same text bound
     * at runtime read by, and which attaches the intervals of text that spells no instant to the text, see
     * {@link #attachIntervalSearch}. An instant the key holds becomes the key's value, NULL included; one it cannot
     * hold matches no row and drops out of the test, unless the test would be left with a single STRING or VARCHAR
     * member, which an interval search would read as intervals, see {@link IntervalSearch#isSingleIntervalText}. A
     * runtime integral member over a DATE key reads as a DATE, see {@link #convertIntegralToDate}. Returns false when
     * no member can match, otherwise null.
     */
    private Function canonicalizeTemporalMembers(
            FunctionFactory factory,
            ObjList<Function> args,
            IntList positions,
            SqlExecutionContext executionContext
    ) throws SqlException {
        droppedMembers.clear();
        boolean isMatchable = false;
        for (int i = 1, n = args.size(); i < n; i++) {
            final int keyIndex = factory.getComparedTimestampIndex(i);
            final int keyType = keyIndex < 0 ? ColumnType.UNDEFINED : args.getQuick(keyIndex).getType();
            final Function member = args.getQuick(i);
            final int type = member.getType();
            if (!FunctionResolver.isTemporal(keyType)) {
                isMatchable = true;
                continue;
            }
            assert factory.getTemporalReading(i) == TemporalReading.EXACT : "a member matches only the value it spells";
            if (!member.isConstant()) {
                if (keyType == ColumnType.DATE && (type == ColumnType.LONG || type == ColumnType.INT)) {
                    convertIntegralToDate(args, i);
                }
                isMatchable = true;
                continue;
            }
            if (isOperandTyped(args, i, keyType)) {
                isMatchable = true;
                continue;
            }
            final TimestampDriver driver = ComparedInstant.getDriver(keyType);
            final ComparedInstant instant;
            if (isCaseText(type)) {
                assert arguments.getQuick(i) instanceof ConstantExpression : "constant text bound to a non-constant";
                assert factory.isIntervalSearch() : "a membership test over a TIMESTAMP or DATE key reads text as an IN list does";
                final ConstantExpression text = (ConstantExpression) arguments.getQuick(i);
                final IntervalSearch bound = boundIntervalSearch(args, i);
                if (bound != null) {
                    // a rewrite moved the member to a key of another type, which reads it as the key it was bound for
                    final IntervalSearch search = bound.atKeyType(keyType);
                    attachIntervalSearch(args, i, search);
                    isMatchable |= search.getIntervals().size() > 0;
                    continue;
                }
                memberIntervals.clear();
                instant = argumentInstant(i);
                if (!IntervalSearch.parseElement(keyType, executionContext.getCairoEngine().getConfiguration(), text.getText(),
                        text.getPosition(), instant, memberIntervals, memberSink)) {
                    attachIntervalSearch(args, i, IntervalSearch.ofElement(keyType, memberIntervals));
                    isMatchable |= memberIntervals.size() > 0;
                    continue;
                }
            } else if (FunctionResolver.isTemporal(type)) {
                validateTemporalConstant(args, i, driver);
                // a TIMESTAMP or DATE constant carries no text, so it reads as its value
                instant = readTemporalConstant(args, i, driver);
            } else if (keyType == ColumnType.DATE && (type == ColumnType.LONG || type == ColumnType.INT)) {
                instant = argumentInstant(i).of(member.getLong(null), ColumnType.DATE);
            } else {
                isMatchable = true;
                continue;
            }
            final long ceil;
            final long floor;
            try {
                ceil = instant.getCeil(driver);
                floor = instant.getFloor(driver);
            } catch (ImplicitCastException e) {
                throw SqlException.$(arguments.getQuick(i).getPosition(), e.getFlyweightMessage());
            }
            if (ceil == floor) {
                replaceTemporalConstant(args, i, ceil, keyType);
                isMatchable = true;
            } else {
                droppedMembers.add(i);
            }
        }
        final int droppedCount = droppedMembers.size();
        int kept = -1;
        if (droppedCount > 0 && args.size() - droppedCount == 2) {
            int remaining = 1;
            while (droppedMembers.contains(remaining)) {
                remaining++;
            }
            if (IntervalSearch.isSingleIntervalText(2, args.getQuick(remaining).getType())) {
                kept = 0;
            }
        }
        for (int k = droppedCount - 1; k > -1; k--) {
            final int i = droppedMembers.getQuick(k);
            if (k == kept) {
                final ComparedInstant instant = argumentInstants.getQuick(i);
                replaceTemporalConstant(args, i, instant.getValue(), instant.getType());
                continue;
            }
            Misc.free(args.getQuick(i));
            args.remove(i);
            arguments.remove(i);
            argumentLeafMarks.removeIndex(i);
            if (positions != null) {
                positions.removeIndex(i);
            }
        }
        return isMatchable ? null : BooleanConstant.FALSE;
    }

    /**
     * Converts the runtime integral member at {@code index} of a membership test over a DATE key to the DATE it spells
     * in milliseconds, as {@code =} reads such a value, and records the conversion in the bound tree, so every consumer
     * reads a DATE, see {@link #canonicalizeTemporalMembers}.
     */
    private void convertIntegralToDate(ObjList<Function> args, int index) throws SqlException {
        final Function member = args.getQuick(index);
        final boolean isInt = member.getType() == ColumnType.INT;
        final Function conversion = isInt ? new CastIntToDateFunctionFactory.CastIntToDateFunction(member)
                : new CastLongToDateFunctionFactory.CastLongToDateFunction(member);
        final FunctionFactoryDescriptor descriptor = resolver.getFunctionFactoryCache()
                .getCastOverload(isInt ? CastIntToDateFunctionFactory.class : CastLongToDateFunctionFactory.class);
        assert descriptor != null : "integral to DATE cast is not registered";
        args.setQuick(index, binder.captureImplicitConversion(index, conversion, arguments.getQuick(index).getPosition(), descriptor));
    }

    /**
     * The value of the call over two distinct values of the operand's type, the one at {@code operandIndex} and another
     * at every other argument: an {@link TemporalReading#EXACT} argument that spells no value of the operand's type
     * compares with every operand value as a distinct value does, see {@link #canonicalizeTemporalConstant}.
     */
    private Function distinctValueComparison(
            FunctionFactoryDescriptor overload,
            int operandIndex,
            int operandType,
            int position,
            SqlExecutionContext executionContext
    ) throws SqlException {
        distinctValues.clear();
        distinctPositions.clear();
        for (int i = 0, n = overload.getSigArgCount(); i < n; i++) {
            final long value = i == operandIndex ? 0 : 1;
            distinctValues.add(operandType == ColumnType.DATE ? DateConstant.newInstance(value) : TimestampConstant.newInstance(value, operandType));
            distinctPositions.add(position);
        }
        final Function comparison;
        try {
            comparison = overload.getFactory().newInstance(position, distinctValues, distinctPositions,
                    executionContext.getCairoEngine().getConfiguration(), executionContext);
        } finally {
            distinctValues.clear();
            distinctPositions.clear();
        }
        try {
            return BooleanConstant.of(comparison.getBool(null));
        } finally {
            Misc.free(comparison);
        }
    }

    /**
     * Reads the constant at {@code index} that a comparison compares with values of the driver's type as
     * {@link #readTemporalConstant} reads it, and raises where the comparison binds the error of text that spells no
     * instant, see {@link #timestampTextError}, and of an instant outside the range of the driver's precision.
     */
    private ComparedInstant readComparedConstant(CharSequence operator, ObjList<Function> args, int index, TimestampDriver driver)
            throws SqlException {
        final BoundExpression argument = arguments.getQuick(index);
        final ComparedInstant constant;
        try {
            constant = readTemporalConstant(args, index, driver);
        } catch (NumericException e) {
            throw timestampTextError(operator, index, literalText(argument), argument.getPosition());
        }
        try {
            constant.getCeil(driver);
        } catch (ImplicitCastException e) {
            throw SqlException.$(argument.getPosition(), e.getFlyweightMessage());
        }
        return constant;
    }

    /**
     * Reads the comparison constant at {@code index}, a TIMESTAMP or DATE constant or constant text, as the instant it
     * spells for a comparison with values of the driver's type, which it records for the argument, see
     * {@link #argumentInstant}: text by the rule a comparison reads text by, see {@link ComparedInstant#ofText}, NULL
     * text as NULL, and any other constant as its value at its own type.
     *
     * @throws NumericException when the text spells no instant
     */
    private ComparedInstant readTemporalConstant(ObjList<Function> args, int index, TimestampDriver driver) throws NumericException {
        final Function constant = args.getQuick(index);
        final int type = constant.getType();
        final CharSequence text = literalText(arguments.getQuick(index));
        final ComparedInstant instant = argumentInstant(index);
        if (text != null) {
            return instant.ofText(driver, text);
        }
        return isCaseText(type) ? instant.ofNull(driver)
                : instant.of(type == ColumnType.DATE ? constant.getDate(null) : constant.getTimestamp(null), type);
    }

    /**
     * Replaces a comparison constant, which the canonicalization read at {@code index}, see {@link #readTemporalConstant},
     * by a value of {@code type}, the operand's precision or the finer one a single BETWEEN bound keeps. Text that
     * spells the value as a timestamp literal stays the argument's description, see {@link ComparedInstant#isLiteralOf},
     * so normalization attaches it to the converted constant, which shows it, and consumers read it at their own
     * precision; any other text gives way to the value: text rounded to the value no longer spells it, and an epoch
     * number or a zone date spells its instant only in the operand's unit.
     */
    private void replaceTemporalConstant(ObjList<Function> args, int index, long value, int type) {
        final Function replacement = type == ColumnType.DATE ? DateConstant.newInstance(value)
                : value == Numbers.LONG_NULL ? TimestampConstant.newInstance(value, type) : canonicalTimestamp(value, type);
        Misc.free(args.getQuick(index));
        args.setQuick(index, replacement);
        final BoundExpression argument = arguments.getQuick(index);
        if (literalText(argument) == null || !argumentInstants.getQuick(index).isLiteralOf(value, type)) {
            arguments.setQuick(index, binder.constant(replacement, argument.getPosition()).markLiteral()
                    .withAdministrativeFact(RequirementFact.firstAdministrative(argument)));
        }
    }

    /**
     * Replaces constant text by the constant of the instant it spells, at {@code type}, which keeps the text, or by the
     * NULL of {@code operandType} for NULL text; leaves any other constant as it is.
     */
    private void replaceTextConstant(ObjList<Function> args, int index, boolean isText, long value, int type, int operandType) {
        if (isText) {
            replaceTemporalConstant(args, index, value, value == Numbers.LONG_NULL ? operandType : type);
        }
    }

    private void typeQuotedCharAsText(ObjList<Function> args, int index) {
        if (arguments.getQuick(index) instanceof ConstantExpression constant && constant.getDataType() == ColumnType.CHAR
                && constant.isQuotedLiteral()) {
            final Function text = StrConstant.fromValue(String.valueOf(args.getQuick(index).getChar(null)));
            Misc.free(args.getQuick(index));
            args.setQuick(index, text);
            arguments.setQuick(index, binder.constant(text, constant.getPosition()).markLiteral());
        }
    }

    /**
     * Raises, where the comparison binds, the error of a TIMESTAMP or DATE constant the precision of the temporal
     * operand cannot hold, which the comparison would otherwise raise on the first row it reads.
     */
    private void validateTemporalConstant(ObjList<Function> args, int index, TimestampDriver driver) throws SqlException {
        final Function constant = args.getQuick(index);
        final int type = constant.getType();
        if (ColumnType.tagOf(type) != ColumnType.TIMESTAMP && type != ColumnType.DATE) {
            return;
        }
        try {
            driver.ceilFrom(type == ColumnType.DATE ? constant.getDate(null) : constant.getTimestamp(null), type);
        } catch (ImplicitCastException e) {
            throw SqlException.$(arguments.getQuick(index).getPosition(), e.getFlyweightMessage());
        }
    }

    /**
     * Records the intervals of the text at {@code index} of an interval IN, or of an IN list element that spells
     * intervals, on its bound text, for the JIT and interval extraction, and hands them to the factory through the
     * text's constant, which the generator adopts or builds again from the bound text.
     */
    void attachIntervalSearch(ObjList<Function> args, int index, IntervalSearch search) {
        final Function text = args.getQuick(index);
        final ConstantExpression bound = (ConstantExpression) arguments.getQuick(index);
        final ConstantExpression searched = ctx.planNodes.constants.next().of(bound, bound.getSource()).withIntervalSearch(search);
        arguments.setQuick(index, searched);
        args.setQuick(index, FunctionInstantiator.constantFunction(searched));
        Misc.free(text);
    }

    /**
     * Reads {@code value}, STRING, VARCHAR or SYMBOL text, as a comparison with a TIMESTAMP or DATE operand of
     * {@code operandType} reads it under {@code reading}, by the rule of {@link ComparedInstant#ofText}.
     */
    @Nullable BoundExpression bindComparedValue(BoundExpression value, int operandType, TemporalReading reading, boolean isPolicyBinding)
            throws SqlException {
        final int type = value.getDataType();
        assert isCaseText(type) : "text expected";
        final int position = value.getPosition();
        if (!(value instanceof ConstantExpression constant)) {
            // PIVOT, the one caller, has no place in an EXPIRE ROWS policy
            assert !isPolicyBinding : "a PIVOT bound as a part of an EXPIRE ROWS policy";
            return ctx.planNodes.functions.next().ofConversion(TemporalTextFunctionFactory.of(type, operandType, reading),
                    value, ctx.planNodes.types.next().of(operandType, position), position);
        }
        final TimestampDriver driver = ComparedInstant.getDriver(operandType);
        final CharSequence text = constant.getText();
        try {
            comparedInstant.ofText(driver, text);
        } catch (NumericException e) {
            throw timestampTextError("=", value, operandType == ColumnType.DATE, text, position);
        }
        final long ceil;
        final long floor;
        try {
            ceil = comparedInstant.getCeil(driver);
            floor = comparedInstant.getFloor(driver);
        } catch (ImplicitCastException e) {
            throw SqlException.$(position, e.getFlyweightMessage());
        }
        final long instant = switch (reading) {
            case CEIL -> ceil;
            case EXACT -> ceil == floor ? floor : Numbers.LONG_NULL;
            default -> floor;
        };
        if (instant == Numbers.LONG_NULL && text != null) {
            return null;
        }
        return binder.constant(operandType == ColumnType.DATE ? DateConstant.newInstance(instant) : TimestampConstant.newInstance(instant, operandType), position)
                .markLiteral();
    }

    /**
     * Rewrites a comparison of a TIMESTAMP or DATE operand with constants of another precision into the
     * same comparison at the operand's precision, so every consumer compares column-precision values.
     * Returns the boolean the comparison folds to, or null.
     */
    Function canonicalizeTemporalComparison(
            FunctionFactoryDescriptor overload,
            CharSequence operator,
            ObjList<Function> args,
            IntList positions,
            int position,
            SqlExecutionContext executionContext
    ) throws SqlException {
        canonicalTimestampCount = 0;
        final int count = args == null ? 0 : args.size();
        final FunctionFactory factory = overload.getFactory();
        if (factory.isMembershipTest()) {
            return count < 2 || factory.isIntervalSearch() && IntervalSearch.isSingleIntervalText(count, args.getQuick(1).getType())
                    ? null : canonicalizeTemporalMembers(factory, args, positions, executionContext);
        }
        int bound = -1;
        for (int i = 0; i < count; i++) {
            final int operandIndex = factory.getComparedTimestampIndex(i);
            if (operandIndex < 0 || !FunctionResolver.isTemporal(args.getQuick(operandIndex).getType())) {
                continue;
            }
            final TemporalReading reading = factory.getTemporalReading(i);
            final Function folded;
            if (reading != TemporalReading.SYMMETRIC) {
                folded = canonicalizeTemporalConstant(overload, operator, args, operandIndex, i, reading, position, executionContext);
            } else if (bound < 0) {
                bound = i;
                continue;
            } else {
                folded = canonicalizeTemporalBounds(operator, args, operandIndex, bound, i);
            }
            if (folded != null) {
                return folded;
            }
        }
        return null;
    }

    /**
     * Replaces each stand-in among the arguments of a call the binder constructs with the constant it stands in for,
     * which the function may keep.
     */
    void materializeCanonicalTimestamps(ObjList<Function> args) {
        for (int i = 0, n = args == null ? 0 : args.size(); i < n; i++) {
            if (args.getQuick(i) instanceof CanonicalTimestampConstant canonical) {
                args.setQuick(i, canonical.materialize());
            }
        }
    }

    @Nullable IntervalSearch resolveIntervalSearch(ObjList<Function> args, IntList positions, SqlExecutionContext executionContext)
            throws SqlException {
        assert arguments.getQuick(1) instanceof ConstantExpression : "constant text bound to a non-constant";
        final IntervalSearch bound = boundIntervalSearch(args, 1);
        if (bound != null) {
            // a rewrite moved the text to a key of another type, which reads it as the key it was bound for
            final IntervalSearch search = bound.atKeyType(args.getQuick(0).getType());
            return search.getIntervals() != null && search.getIntervals().size() == 0 ? null : search;
        }
        return IntervalSearch.parse(
                args.getQuick(0).getType(),
                executionContext.getCairoEngine().getConfiguration(),
                args.getQuick(1).getStrA(null),
                positions.getQuick(1)
        );
    }

    SqlException timestampTextError(CharSequence operator, int index, CharSequence text, int position) {
        final boolean isBetween = SqlKeywords.isBetweenKeyword(operator);
        final boolean isDate = (isBetween || FunctionResolver.isTemporalComparisonOperator(operator))
                && arguments.getQuick(isBetween ? 0 : 1 - index).getDataType() == ColumnType.DATE;
        return timestampTextError(operator, arguments.getQuick(index), isDate, text, position);
    }

    /**
     * Types the operands compared with a TIMESTAMP or DATE operand, by a comparison, a BETWEEN or an IN list: a
     * quoted one-character literal as the text it spells, as a longer literal is, rather than as a CHAR; and an
     * untyped bind variable compared with a TIMESTAMP operand, or a BETWEEN bound of one, at the operand's
     * precision, so its value parses as the text literal it stands for rather than at the precision of the
     * overload's signature.
     */
    void typeTimestampComparedOperands(CharSequence name, ObjList<Function> args, SqlExecutionContext executionContext) throws SqlException {
        final int count = args.size();
        final boolean isBetween = count == 3 && SqlKeywords.isBetweenKeyword(name);
        if (count > 1 && SqlKeywords.isInKeyword(name) || isBetween) {
            if (isTemporalOperand(args.getQuick(0))) {
                for (int i = 1; i < count; i++) {
                    typeQuotedCharAsText(args, i);
                }
            }
        } else if (count == 2 && FunctionResolver.isTemporalComparisonOperator(name)) {
            for (int i = 0; i < 2; i++) {
                if (isTemporalOperand(args.getQuick(1 - i))) {
                    typeQuotedCharAsText(args, i);
                }
            }
        }
        if (!isBetween && (count != 2 || !FunctionResolver.isTemporalComparisonOperator(name))) {
            return;
        }
        final int type = args.getQuick(isBetween || args.getQuick(1).isUndefined() ? 0 : 1).getType();
        if (ColumnType.tagOf(type) != ColumnType.TIMESTAMP) {
            return;
        }
        for (int i = 0; i < count; i++) {
            if (args.getQuick(i).isUndefined()) {
                args.getQuick(i).assignType(type, executionContext.getBindVariableService());
            }
        }
    }

    /**
     * Raises, where the call binds, the error of a SYMBOL constant that the equality with a TIMESTAMP receives as a
     * SYMBOL and reads by the rule a comparison reads text by, see
     * {@link io.questdb.griffin.engine.functions.eq.EqSymTimestampFunctionFactory}, when it spells no timestamp; a
     * comparison reads any other constant text where it canonicalizes it, see {@link #readComparedConstant}, and a
     * membership test reads its members in {@link #canonicalizeTemporalMembers}.
     */
    void validateTimestampText(FunctionFactoryDescriptor overload, CharSequence operator, ObjList<Function> args) throws SqlException {
        final int count = args == null ? 0 : args.size();
        if (count == 2 && FunctionResolver.isTemporalComparisonOperator(operator)) {
            for (int i = 0; i < 2; i++) {
                final Function symbol = args.getQuick(i);
                final int timestampType = args.getQuick(1 - i).getType();
                if (symbol.getType() == ColumnType.SYMBOL && symbol.isConstant() && ColumnType.tagOf(timestampType) == ColumnType.TIMESTAMP
                        && overload.getFactory().getComparedTimestampIndex(i) < 0) {
                    final CharSequence text = literalText(arguments.getQuick(i));
                    final TimestampDriver driver = ComparedInstant.getDriver(timestampType);
                    try {
                        comparedInstant.ofText(driver, text).getCeil(driver);
                    } catch (NumericException | ImplicitCastException e) {
                        throw timestampTextError(operator, i, text, arguments.getQuick(i).getPosition());
                    }
                }
            }
        }
    }
}
