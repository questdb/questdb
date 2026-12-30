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
import io.questdb.griffin.CompilerTemporaries;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.TemporalReading;
import io.questdb.griffin.engine.functions.TemporalTextFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastIntToDateFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastLongToDateFunctionFactory;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.griffin.model.IntervalSearch;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.RequirementFact;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.RetainedCapacity;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

/**
 * Canonicalizes TIMESTAMP and DATE comparison literals, BETWEEN bounds, and IN-list members
 * to the compared operand's precision while reusing scratch pools across calls.
 */
final class TemporalLiteralBinder implements Mutable {
    static final int FOLD_FALSE = 0;
    static final int FOLD_NONE = -1;
    static final int FOLD_TRUE = 1;
    private static final int MAX_RETAINED_INSTANTS = 64;
    /**
     * The instant each constant a canonicalization compares with a TIMESTAMP or DATE operand reads as, by the index of
     * its argument, see {@link #readTemporalConstant}: the canonicalization replaces the constant by a value it reads
     * there, see {@link #replaceTemporalConstant}.
     */
    private final ObjList<ComparedInstant> argumentInstants = new ObjList<>();
    private final ObjList<BoundExpression> arguments;
    private final FunctionBinder binder;
    // the text a PIVOT IN value, or a SYMBOL constant compared with a TIMESTAMP, spells, see bindComparedValue() and
    // validateTimestampText()
    private final ComparedInstant comparedInstant = new ComparedInstant();
    private final BindContext ctx;
    // the indexes of the members a canonicalization drops, see canonicalizeTemporalMembers()
    private final IntList droppedMembers;
    private final RetainedCapacity instantsRetainedCapacity = new RetainedCapacity(MAX_RETAINED_INSTANTS);
    // the intervals of a text member a canonicalization reads, see canonicalizeTemporalMembers()
    private final LongList memberIntervals;
    private final StringSink memberSink = new StringSink();
    private final FunctionResolver resolver;
    private boolean isLastFoldInAll;
    private int peakInstants;

    TemporalLiteralBinder(
            FunctionBinder binder,
            BindContext ctx,
            FunctionResolver resolver,
            ObjList<BoundExpression> arguments,
            CompilerTemporaries temporaries
    ) {
        this.binder = binder;
        this.ctx = ctx;
        this.resolver = resolver;
        this.arguments = arguments;
        this.droppedMembers = temporaries.newIntList();
        this.memberIntervals = temporaries.newLongList();
    }

    @Override
    public void clear() {
        reset();
        final int keep = instantsRetainedCapacity.endUse(peakInstants);
        peakInstants = 0;
        if (argumentInstants.size() > keep) {
            argumentInstants.remove(keep, argumentInstants.size() - 1);
        }
    }

    void reset() {
        droppedMembers.clear();
        isLastFoldInAll = false;
        memberIntervals.clear();
        memberSink.clear();
    }

    boolean isLastFoldInAll() {
        return isLastFoldInAll;
    }

    static boolean isCaseText(int type) {
        return type == ColumnType.STRING || type == ColumnType.VARCHAR || type == ColumnType.SYMBOL;
    }

    /**
     * A call that searches the intervals of its only text, see {@link FunctionFactory#isIntervalSearch()}: a key of
     * TIMESTAMP, TIMESTAMP_NS or DATE type, a constant one included, and a constant STRING or VARCHAR text, see
     * {@link IntervalSearch#isSingleIntervalText}.
     */
    static boolean isIntervalSearch(FunctionFactoryDescriptor overload, ObjList<BoundExpression> args) {
        return overload.getFactory().isIntervalSearch() && args.size() == 2 && FunctionResolver.isTemporal(args.getQuick(0).getDataType())
                && args.getQuick(1).isConstant() && IntervalSearch.isSingleIntervalText(2, args.getQuick(1).getDataType());
    }

    /**
     * The value of an EXACT comparison over two distinct values: false for {@code =}, true for {@code !=} / {@code <>}.
     */
    private static int distinctValueComparison(CharSequence operator) {
        if (Chars.equals(operator, '=')) {
            return FOLD_FALSE;
        }
        if (FunctionResolver.isNotEqualsOperator(operator)) {
            return FOLD_TRUE;
        }
        throw new IllegalStateException("unexpected EXACT temporal operator: " + operator);
    }

    /**
     * STRING, VARCHAR or SYMBOL text that is constant, NULL text included.
     */
    private static boolean isConstantText(BoundExpression expression) {
        return expression.isConstant() && isCaseText(expression.getDataType());
    }

    /**
     * A TIMESTAMP or DATE constant: a comparison constant the binder brings to the precision of the operand it is
     * compared with.
     */
    private static boolean isTemporalConstant(BoundExpression expression) {
        return expression.isConstant() && FunctionResolver.isTemporal(expression.getDataType());
    }

    /**
     * A TIMESTAMP or DATE value that is not a constant: the side of a comparison whose precision the
     * constants on the other side adopt.
     */
    private static boolean isTemporalOperand(BoundExpression expression) {
        return !expression.isConstant() && FunctionResolver.isTemporal(expression.getDataType());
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
        if (index >= peakInstants) {
            peakInstants = index + 1;
        }
        while (argumentInstants.size() <= index) {
            argumentInstants.add(new ComparedInstant());
        }
        return argumentInstants.getQuick(index);
    }

    /**
     * The intervals the text at {@code index} carries from the binding of the call a rewrite binds again, or null for
     * text the binder has not read.
     */
    private @Nullable IntervalSearch boundIntervalSearch(int index) {
        return arguments.getQuick(index) instanceof ConstantExpression constant ? constant.getIntervalSearch() : null;
    }

    /**
     * Rounds the two symmetric bounds of the operand inward to its precision when both are constants, each where the call
     * spells it, toward the other, so a bound the operand holds keeps its value and the text that spells it, folding the
     * call to false when no value lies between them, see {@link TemporalReading#SYMMETRIC}; a single constant bound
     * reaches the operand's precision only when it is exact there, so the call compares it with the other, runtime,
     * bound at its finer precision, at which a text bound then reads. A NULL text bound reads as the NULL of the
     * operand's type.
     */
    private int canonicalizeTemporalBounds(CharSequence operator, int operandIndex, int loIndex, int hiIndex)
            throws SqlException {
        final BoundExpression operand = arguments.getQuick(operandIndex);
        final int operandType = operand.getDataType();
        final boolean isLoText = isConstantText(arguments.getQuick(loIndex));
        final boolean isHiText = isConstantText(arguments.getQuick(hiIndex));
        final boolean isLoConstant = isLoText || !operand.isConstant() && isTemporalConstant(arguments.getQuick(loIndex));
        final boolean isHiConstant = isHiText || !operand.isConstant() && isTemporalConstant(arguments.getQuick(hiIndex));
        if (!isLoConstant && !isHiConstant) {
            return FOLD_NONE;
        }
        final TimestampDriver driver = ComparedInstant.getDriver(operandType);
        long loValue = Numbers.LONG_NULL;
        int loType = operandType;
        if (isLoConstant) {
            final ComparedInstant lo = readComparedConstant(operator, loIndex, driver);
            loValue = lo.getValue();
            loType = lo.getType();
        }
        long hiValue = Numbers.LONG_NULL;
        int hiType = operandType;
        if (isHiConstant) {
            final ComparedInstant hi = readComparedConstant(operator, hiIndex, driver);
            hiValue = hi.getValue();
            hiType = hi.getType();
        }
        if (isLoConstant && isHiConstant) {
            if (!isLoText && !isHiText && isOperandTyped(loIndex, operandType) && isOperandTyped(hiIndex, operandType)) {
                return FOLD_NONE;
            }
            if (loValue == Numbers.LONG_NULL || hiValue == Numbers.LONG_NULL) {
                replaceTextConstant(loIndex, isLoText, loValue, loType, operandType);
                replaceTextConstant(hiIndex, isHiText, hiValue, hiType, operandType);
                return FOLD_NONE;
            }
            final long low = driver.betweenLo(loValue, loType, hiValue, hiType);
            final long high = driver.betweenHi(loValue, loType, hiValue, hiType);
            if (low > high) {
                return FOLD_FALSE;
            }
            final boolean isLoLower = driver.ceilFrom(loValue, loType) == low;
            replaceTemporalConstant(loIndex, isLoLower ? low : high, operandType);
            replaceTemporalConstant(hiIndex, isLoLower ? high : low, operandType);
            return FOLD_NONE;
        }
        final int index = isLoConstant ? loIndex : hiIndex;
        final boolean isText = isLoConstant ? isLoText : isHiText;
        final long value = isLoConstant ? loValue : hiValue;
        final int type = isLoConstant ? loType : hiType;
        if (!isText && isOperandTyped(index, operandType)) {
            return FOLD_NONE;
        }
        if (value != Numbers.LONG_NULL && driver.isExactFrom(value, type)) {
            replaceTemporalConstant(index, driver.ceilFrom(value, type), operandType);
        } else {
            replaceTextConstant(index, isText, value, type, operandType);
        }
        return FOLD_NONE;
    }

    /**
     * Brings the constant at {@code index}, which the call compares with the operand at {@code operandIndex}, to the
     * operand's precision as {@code reading} says, see {@link #canonicalizeTemporalComparison}: constant text compared
     * with any TIMESTAMP or DATE operand, and a TIMESTAMP or DATE constant of another type compared with one that is not
     * constant.
     */
    private int canonicalizeTemporalConstant(
            CharSequence operator,
            int operandIndex,
            int index,
            TemporalReading reading
    ) throws SqlException {
        final BoundExpression operand = arguments.getQuick(operandIndex);
        final int operandType = operand.getDataType();
        final boolean isText = isConstantText(arguments.getQuick(index));
        if (!isText && (operand.isConstant() || !isTemporalConstant(arguments.getQuick(index)) || isOperandTyped(index, operandType))) {
            return FOLD_NONE;
        }
        final TimestampDriver driver = ComparedInstant.getDriver(operandType);
        final ComparedInstant constant = readComparedConstant(operator, index, driver);
        if (constant.getValue() == Numbers.LONG_NULL) {
            replaceTextConstant(index, isText, Numbers.LONG_NULL, operandType, operandType);
            return FOLD_NONE;
        }
        final long ceil = constant.getCeil(driver);
        final long floor = constant.getFloor(driver);
        final boolean isExact = ceil == floor;
        switch (reading) {
            case CEIL -> replaceTemporalConstant(index, ceil, operandType);
            case FLOOR -> replaceTemporalConstant(index, floor, operandType);
            default -> {
                assert reading == TemporalReading.EXACT : "a symmetric bound reads with its pair";
                if (!isExact) {
                    return distinctValueComparison(operator);
                }
                replaceTemporalConstant(index, ceil, operandType);
            }
        }
        return FOLD_NONE;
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
     * runtime integral member over a DATE key reads as a DATE, see {@link #convertIntegralToDate}. Returns
     * {@link #FOLD_FALSE} when no member can match, otherwise {@link #FOLD_NONE}.
     */
    private int canonicalizeTemporalMembers(
            FunctionFactory factory,
            @Nullable IntList positions,
            SqlExecutionContext executionContext
    ) throws SqlException {
        droppedMembers.clear();
        boolean isMatchable = false;
        for (int i = 1, n = arguments.size(); i < n; i++) {
            final int keyIndex = factory.getComparedTimestampIndex(i);
            final int keyType = keyIndex < 0 ? ColumnType.UNDEFINED : arguments.getQuick(keyIndex).getDataType();
            final BoundExpression member = arguments.getQuick(i);
            final int type = member.getDataType();
            if (!FunctionResolver.isTemporal(keyType)) {
                isMatchable = true;
                continue;
            }
            assert factory.getTemporalReading(i) == TemporalReading.EXACT : "a member matches only the value it spells";
            if (!member.isConstant()) {
                if (keyType == ColumnType.DATE && (type == ColumnType.LONG || type == ColumnType.INT)) {
                    convertIntegralToDate(i);
                }
                isMatchable = true;
                continue;
            }
            if (isOperandTyped(i, keyType)) {
                isMatchable = true;
                continue;
            }
            final TimestampDriver driver = ComparedInstant.getDriver(keyType);
            final ComparedInstant instant;
            if (isCaseText(type)) {
                assert member instanceof ConstantExpression : "constant text bound to a non-constant";
                assert factory.isIntervalSearch() : "a membership test over a TIMESTAMP or DATE key reads text as an IN list does";
                final ConstantExpression text = (ConstantExpression) member;
                final IntervalSearch bound = boundIntervalSearch(i);
                if (bound != null) {
                    // a rewrite moved the member to a key of another type, which reads it as the key it was bound for
                    final IntervalSearch search = bound.atKeyType(keyType);
                    attachIntervalSearch(i, search);
                    isMatchable |= search.getIntervals().size() > 0;
                    continue;
                }
                memberIntervals.clear();
                instant = argumentInstant(i);
                if (!IntervalSearch.parseElement(keyType, executionContext.getCairoEngine().getConfiguration(), text.getText(),
                        text.getPosition(), instant, memberIntervals, memberSink)) {
                    attachIntervalSearch(i, IntervalSearch.ofElement(keyType, memberIntervals));
                    isMatchable |= memberIntervals.size() > 0;
                    continue;
                }
            } else if (FunctionResolver.isTemporal(type)) {
                validateTemporalConstant(i, driver);
                // a TIMESTAMP or DATE constant carries no text, so it reads as its value
                instant = readTemporalConstant(i, driver);
            } else if (keyType == ColumnType.DATE && (type == ColumnType.LONG || type == ColumnType.INT)) {
                final ConstantExpression constant = (ConstantExpression) member;
                final long value = type == ColumnType.INT ? Numbers.intToLong(constant.getIntValue()) : constant.getLongValue();
                instant = argumentInstant(i).of(value, ColumnType.DATE);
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
                replaceTemporalConstant(i, ceil, keyType);
                isMatchable = true;
            } else {
                droppedMembers.add(i);
            }
        }
        if (droppedMembers.size() > 0) {
            if (!isMatchable) {
                for (int i = 0, n = droppedMembers.size(); i < n; i++) {
                    if (arguments.getQuick(droppedMembers.getQuick(i)) instanceof ConstantExpression c && c.isInAllFolded()) {
                        isLastFoldInAll = true;
                        break;
                    }
                }
                return FOLD_FALSE;
            }
            dropMembers(positions);
        } else if (!isMatchable) {
            for (int i = 1, n = arguments.size(); i < n; i++) {
                if (arguments.getQuick(i) instanceof ConstantExpression c && c.isInAllFolded()) {
                    isLastFoldInAll = true;
                    break;
                }
            }
        }
        return isMatchable ? FOLD_NONE : FOLD_FALSE;
    }

    /**
     * Converts the runtime integral member at {@code index} of a membership test over a DATE key to the DATE it spells
     * in milliseconds, as {@code =} reads such a value, and records the conversion in the bound tree, so every consumer
     * reads a DATE, see {@link #canonicalizeTemporalMembers}.
     */
    private void convertIntegralToDate(int index) throws SqlException {
        final BoundExpression member = arguments.getQuick(index);
        final boolean isInt = member.getDataType() == ColumnType.INT;
        final FunctionFactoryDescriptor descriptor = resolver.getFunctionFactoryCache()
                .getCastOverload(isInt ? CastIntToDateFunctionFactory.class : CastLongToDateFunctionFactory.class);
        assert descriptor != null : "integral to DATE cast is not registered";
        binder.captureImplicitConversionBound(index, member.getPosition(), descriptor, ColumnType.DATE);
    }

    /**
     * Removes the members {@link #canonicalizeTemporalMembers} drops, see {@link #droppedMembers}, with their positions,
     * in one pass that moves each member it keeps once. A dropped member stays, as the constant of the instant it
     * spells at that instant's own precision, when it carries an administrative fact, or when it is the first dropped
     * member and the test would otherwise be left with a single STRING or VARCHAR member, which an interval search
     * would read as intervals, see {@link IntervalSearch#isSingleIntervalText}.
     */
    private void dropMembers(@Nullable IntList positions) {
        final int count = arguments.size();
        final int droppedCount = droppedMembers.size();
        // a call binds without positions only when it has no arguments
        assert positions != null && positions.size() == count : "a position for each argument expected";
        int retained = -1;
        if (count - droppedCount == 2) {
            int remaining = 1;
            for (int k = 0; k < droppedCount && droppedMembers.getQuick(k) == remaining; k++) {
                remaining++;
            }
            if (IntervalSearch.isSingleIntervalText(2, arguments.getQuick(remaining).getDataType())) {
                retained = droppedMembers.getQuick(0);
            }
        }
        final boolean isPreservingViewInAll = ctx.isViewDefinitionCompile && ctx.valueSubqueryDepth == 0;
        int kept = droppedMembers.getQuick(0);
        for (int i = kept, k = 0; i < count; i++) {
            if (k < droppedCount && droppedMembers.getQuick(k) == i) {
                k++;
                final BoundExpression arg = arguments.getQuick(i);
                if (i != retained
                        && RequirementFact.firstAdministrative(arg) == null
                        && !(isPreservingViewInAll && (arg.hasInAllFoldedColumns() || arg.hasFoldedSubqueries()))) {
                    continue;
                }
                final ComparedInstant instant = argumentInstants.getQuick(i);
                replaceTemporalConstant(i, instant.getValue(), instant.getType());
            }
            arguments.setQuick(kept, arguments.getQuick(i));
            positions.setQuick(kept, positions.getQuick(i));
            kept++;
        }
        if (kept < count) {
            arguments.remove(kept, count - 1);
            positions.setPos(kept);
        }
    }

    /**
     * Whether a comparison constant already holds a value at the operand's precision: its type is the operand's.
     */
    private boolean isOperandTyped(int index, int operandType) {
        return arguments.getQuick(index).getDataType() == operandType;
    }

    /**
     * Reads the constant at {@code index} that a comparison compares with values of the driver's type as
     * {@link #readTemporalConstant} reads it, and raises where the comparison binds the error of text that spells no
     * instant, see {@link #timestampTextError}, and of an instant outside the range of the driver's precision.
     */
    private ComparedInstant readComparedConstant(CharSequence operator, int index, TimestampDriver driver)
            throws SqlException {
        final BoundExpression argument = arguments.getQuick(index);
        final ComparedInstant constant;
        try {
            constant = readTemporalConstant(index, driver);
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
    private ComparedInstant readTemporalConstant(int index, TimestampDriver driver) throws NumericException {
        final ConstantExpression constant = (ConstantExpression) arguments.getQuick(index);
        final int type = constant.getDataType();
        final CharSequence text = constant.getText();
        final ComparedInstant instant = argumentInstant(index);
        if (text != null) {
            return instant.ofText(driver, text);
        }
        return isCaseText(type) ? instant.ofNull(driver) : instant.of(constant.getLongValue(), type);
    }

    /**
     * Replaces a comparison constant, which the canonicalization read at {@code index}, see {@link #readTemporalConstant},
     * by a value of {@code type}, the operand's precision or the finer one a single BETWEEN bound keeps. Text that
     * spells the value as a timestamp literal stays the argument's description, see {@link ComparedInstant#isLiteralOf},
     * so consumers read it at their own precision; any other text gives way to the value: text rounded to the value no
     * longer spells it, and an epoch number or a zone date spells its instant only in the operand's unit.
     */
    private void replaceTemporalConstant(int index, long value, int type) {
        final BoundExpression argument = arguments.getQuick(index);
        final int position = argument.getPosition();
        final ConstantExpression replacement = type == ColumnType.DATE
                ? ctx.planNodes.constants.next().ofDate(value, position)
                : ctx.planNodes.constants.next().ofTimestamp(value, type, position);
        if (ctx.isViewDefinitionCompile && ctx.valueSubqueryDepth == 0 && binder.hasInAllFolded(argument)) {
            replacement.markInAllFolded();
            binder.collectInAllFoldedColumns(replacement, argument);
        }
        replacement.copyFoldedSubqueriesFrom(argument);
        final CharSequence text = literalText(argument);
        if (text != null && argumentInstants.getQuick(index).isLiteralOf(value, type)) {
            FunctionBinder.markSource(replacement, argument);
            if (ColumnType.isTimestamp(type)) {
                replacement.withTimestampText(text);
            }
        } else {
            replacement.markLiteral().withAdministrativeFact(RequirementFact.firstAdministrative(argument));
        }
        arguments.setQuick(index, replacement);
    }

    /**
     * Replaces constant text by the constant of the instant it spells, at {@code type}, which keeps the text, or by the
     * NULL of {@code operandType} for NULL text; leaves any other constant as it is.
     */
    private void replaceTextConstant(int index, boolean isText, long value, int type, int operandType) {
        if (isText) {
            replaceTemporalConstant(index, value, value == Numbers.LONG_NULL ? operandType : type);
        }
    }

    private void typeQuotedCharAsText(int index) {
        if (arguments.getQuick(index) instanceof ConstantExpression constant && constant.getDataType() == ColumnType.CHAR
                && constant.isQuotedLiteral()) {
            arguments.setQuick(index, ctx.planNodes.constants.next()
                    .ofString(String.valueOf(constant.getCharValue()), constant.getPosition()).markLiteral());
        }
    }

    /**
     * Raises, where the comparison binds, the error of a TIMESTAMP or DATE constant the precision of the temporal
     * operand cannot hold, which the comparison would otherwise raise on the first row it reads.
     */
    private void validateTemporalConstant(int index, TimestampDriver driver) throws SqlException {
        final BoundExpression arg = arguments.getQuick(index);
        final int type = arg.getDataType();
        if (ColumnType.tagOf(type) != ColumnType.TIMESTAMP && type != ColumnType.DATE) {
            return;
        }
        final ConstantExpression constant = (ConstantExpression) arg;
        try {
            driver.ceilFrom(constant.getLongValue(), type);
        } catch (ImplicitCastException e) {
            throw SqlException.$(arg.getPosition(), e.getFlyweightMessage());
        }
    }

    /**
     * Records the intervals of the text at {@code index} of an interval IN, or of an IN list element that spells
     * intervals, on its bound text, for the JIT and interval extraction.
     */
    void attachIntervalSearch(int index, IntervalSearch search) {
        final ConstantExpression bound = (ConstantExpression) arguments.getQuick(index);
        final ConstantExpression searched = ctx.planNodes.constants.next().of(bound, bound.getSource()).withIntervalSearch(search);
        searched.copyFoldedSubqueriesFrom(bound);
        searched.copyInAllFoldedColumnsFrom(bound);
        arguments.setQuick(index, searched);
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
        return (operandType == ColumnType.DATE
                ? ctx.planNodes.constants.next().ofDate(instant, position)
                : ctx.planNodes.constants.next().ofTimestamp(instant, operandType, position)).markLiteral();
    }

    /**
     * Rewrites a comparison of a TIMESTAMP or DATE operand with constants of another precision into the
     * same comparison at the operand's precision, so every consumer compares column-precision values.
     * Returns {@link #FOLD_FALSE} or {@link #FOLD_TRUE} when the comparison folds, otherwise {@link #FOLD_NONE}.
     */
    int canonicalizeTemporalComparison(
            FunctionFactoryDescriptor overload,
            CharSequence operator,
            @Nullable IntList positions,
            SqlExecutionContext executionContext
    ) throws SqlException {
        isLastFoldInAll = false;
        final int count = arguments.size();
        final FunctionFactory factory = overload.getFactory();
        if (factory.isMembershipTest()) {
            return count < 2 || factory.isIntervalSearch() && IntervalSearch.isSingleIntervalText(count, arguments.getQuick(1).getDataType())
                    ? FOLD_NONE : canonicalizeTemporalMembers(factory, positions, executionContext);
        }
        int bound = -1;
        for (int i = 0; i < count; i++) {
            final int operandIndex = factory.getComparedTimestampIndex(i);
            if (operandIndex < 0 || !FunctionResolver.isTemporal(arguments.getQuick(operandIndex).getDataType())) {
                continue;
            }
            final TemporalReading reading = factory.getTemporalReading(i);
            final int folded;
            if (reading != TemporalReading.SYMMETRIC) {
                folded = canonicalizeTemporalConstant(operator, operandIndex, i, reading);
                if (folded != FOLD_NONE) {
                    isLastFoldInAll = arguments.getQuick(i) instanceof ConstantExpression c && c.isInAllFolded();
                    return folded;
                }
            } else if (bound < 0) {
                bound = i;
            } else {
                folded = canonicalizeTemporalBounds(operator, operandIndex, bound, i);
                if (folded != FOLD_NONE) {
                    isLastFoldInAll = arguments.getQuick(bound) instanceof ConstantExpression c && c.isInAllFolded()
                            || arguments.getQuick(i) instanceof ConstantExpression c2 && c2.isInAllFolded();
                    return folded;
                }
            }
        }
        return FOLD_NONE;
    }

    @Nullable IntervalSearch resolveIntervalSearch(IntList positions, SqlExecutionContext executionContext)
            throws SqlException {
        assert arguments.getQuick(1) instanceof ConstantExpression : "constant text bound to a non-constant";
        final ConstantExpression text = (ConstantExpression) arguments.getQuick(1);
        final IntervalSearch bound = text.getIntervalSearch();
        if (bound != null) {
            // a rewrite moved the text to a key of another type, which reads it as the key it was bound for
            final IntervalSearch search = bound.atKeyType(arguments.getQuick(0).getDataType());
            return search.getIntervals() != null && search.getIntervals().size() == 0 ? null : search;
        }
        return IntervalSearch.parse(
                arguments.getQuick(0).getDataType(),
                executionContext.getCairoEngine().getConfiguration(),
                text.getText(),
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
    void typeTimestampComparedOperands(CharSequence name, SqlExecutionContext executionContext) throws SqlException {
        final int count = arguments.size();
        final boolean isBetween = count == 3 && SqlKeywords.isBetweenKeyword(name);
        if (count > 1 && SqlKeywords.isInKeyword(name) || isBetween) {
            if (isTemporalOperand(arguments.getQuick(0))) {
                for (int i = 1; i < count; i++) {
                    typeQuotedCharAsText(i);
                }
            }
        } else if (count == 2 && FunctionResolver.isTemporalComparisonOperator(name)) {
            for (int i = 0; i < 2; i++) {
                if (isTemporalOperand(arguments.getQuick(1 - i))) {
                    typeQuotedCharAsText(i);
                }
            }
        }
        if (!isBetween && (count != 2 || !FunctionResolver.isTemporalComparisonOperator(name))) {
            return;
        }
        final int type = arguments.getQuick(isBetween || arguments.getQuick(1).getDataType() == ColumnType.UNDEFINED ? 0 : 1).getDataType();
        if (ColumnType.tagOf(type) != ColumnType.TIMESTAMP) {
            return;
        }
        for (int i = 0; i < count; i++) {
            if (arguments.getQuick(i).getDataType() == ColumnType.UNDEFINED) {
                arguments.setQuick(i, FunctionResolver.assignBoundType(arguments.getQuick(i), type, ctx.planNodes, executionContext));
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
    void validateTimestampText(FunctionFactoryDescriptor overload, CharSequence operator) throws SqlException {
        final int count = arguments.size();
        if (count == 2 && FunctionResolver.isTemporalComparisonOperator(operator)) {
            for (int i = 0; i < 2; i++) {
                final BoundExpression symbol = arguments.getQuick(i);
                final int timestampType = arguments.getQuick(1 - i).getDataType();
                if (symbol.getDataType() == ColumnType.SYMBOL && symbol.isConstant() && ColumnType.tagOf(timestampType) == ColumnType.TIMESTAMP
                        && overload.getFactory().getComparedTimestampIndex(i) < 0) {
                    final CharSequence text = literalText(symbol);
                    final TimestampDriver driver = ComparedInstant.getDriver(timestampType);
                    try {
                        comparedInstant.ofText(driver, text).getCeil(driver);
                    } catch (NumericException | ImplicitCastException e) {
                        throw timestampTextError(operator, i, text, symbol.getPosition());
                    }
                }
            }
        }
    }
}
