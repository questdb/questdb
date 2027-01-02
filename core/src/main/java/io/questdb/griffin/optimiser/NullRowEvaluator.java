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

package io.questdb.griffin.optimiser;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.engine.functions.bool.AndFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.griffin.plan.logical.RequirementFact;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.RetainedCapacity;
import io.questdb.std.RetainedRoom;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.function.IntPredicate;

/**
 * Evaluates a predicate on the row whose every column it reads is NULL, as the row a join NULL-extends, see
 * {@link #isNullRejecting}. It keeps, for each nesting depth of a call in the predicate, the {@link NullValue} of each
 * argument of the call, a room that {@link #clear()} trims to what the recent statements needed.
 */
final class NullRowEvaluator implements Mutable {
    // stops at a node whose value an execution decides, at a column whose NULL no constant holds, and at a call that may
    // fail on a value of a column, which a reduced join would evaluate on rows an earlier conjunct drops
    private static final ExpressionVisitor FIXED_OVER_NULL_ROW = expression -> switch (expression) {
        case ColumnExpression column -> isNullRepresentable(column.getDataType()) ? TreeWalk.CONTINUE : TreeWalk.STOP;
        case ConstantExpression _, TypeExpression _ -> TreeWalk.CONTINUE;
        case FunctionExpression call ->
                (call.getFunctionFlags() & (BoundExpression.NON_DETERMINISTIC | BoundExpression.RUNTIME_CONSTANT)) == 0
                        && call.getAdministrativeFact() == null
                        && !SqlExecutionRequirements.isObservedCall(call)
                        && Fallibility.isCallInfallible(call) ? TreeWalk.CONTINUE : TreeWalk.STOP;
        default -> TreeWalk.STOP;
    };
    private static final IntPredicate NO_COLUMNS = _ -> false;
    private final ObjList<ArgumentValues> argumentValues = new ObjList<>();
    private final OptimiserContext context;
    private final RetainedCapacity depthRoom = new RetainedCapacity(0);
    private final ObjList<BoundExpression> droppedWithSubqueries = new ObjList<>();
    // the NullValue of the expression fold() returned last
    private int foldedValue;
    private @Nullable IntPredicate nullColumns;
    private int usedDepths;

    NullRowEvaluator(OptimiserContext context) {
        this.context = context;
    }

    /**
     * Ends a statement: trims the room to what the recent statements needed, see {@link RetainedCapacity}, the
     * nesting depths they reached and, at each depth, the arguments of its widest call.
     */
    @Override
    public void clear() {
        final int retainedDepths = depthRoom.endUse(usedDepths);
        usedDepths = 0;
        droppedWithSubqueries.clear();
        if (argumentValues.size() > retainedDepths) {
            argumentValues.remove(retainedDepths, argumentValues.size() - 1);
        }
        for (int i = 0, n = argumentValues.size(); i < n; i++) {
            argumentValues.getQuick(i).trim();
        }
    }

    /**
     * Returns the room, in values, that the evaluator keeps across the nesting depths.
     */
    @TestOnly
    int getCapacity() {
        int capacity = 0;
        for (int i = 0, n = argumentValues.size(); i < n; i++) {
            capacity += argumentValues.getQuick(i).values.capacity();
        }
        return capacity;
    }

    /**
     * Whether the predicate is false on the row whose every column it reads is NULL, as the row a join NULL-extends, in
     * every execution: it reads at least one column, and the {@link NullValue} the factories of its calls declare, see
     * {@link FunctionFactory#getNullArgumentValue}, is false on that row. A part whose value an execution decides, such
     * as a bind variable, a runtime constant, a sub-query or an outer column, has an unknown value, so a comparison
     * that no NULL satisfies, {@code column > $1} for one, rejects NULL while {@code column = $1} does not.
     */
    boolean isNullRejecting(BoundExpression predicate) {
        return nullRowValue(predicate) == NullValue.FALSE;
    }

    /**
     * Whether the predicate is false, in every execution, on every row that holds NULL in the columns {@code nulls}
     * accepts by their ids, whatever its other columns hold, see {@link #isNullRejecting(BoundExpression)}.
     */
    boolean isNullRejecting(BoundExpression predicate, IntPredicate nulls) {
        nullColumns = nulls;
        try {
            return nullValueOf(predicate, 0) == NullValue.FALSE;
        } finally {
            nullColumns = null;
        }
    }

    /**
     * The {@link NullValue} of the predicate on the row whose every column it reads is NULL. {@link NullValue#MAY_FAIL}
     * says that evaluating it there may fail; otherwise the value its calls declare, see
     * {@link FunctionFactory#getNullArgumentValue}, which holds for every execution, see {@link #isNullRejecting}, and
     * {@link NullValue#UNKNOWN} for a predicate that reads no column. A predicate of constants and columns whose calls
     * declare no value, as {@code x = 1} over a SHORT declares none, whose column reads zero in place of NULL, has the
     * value it folds to over the NULL of every column, unless it may fail on a value of a column.
     */
    int nullRowValue(BoundExpression predicate) {
        final int value = nullValueOf(predicate, 0);
        if (value == NullValue.MAY_FAIL) {
            return value;
        }
        if (!LogicalPlans.readsColumn(predicate)) {
            return NullValue.UNKNOWN;
        }
        if (value != NullValue.UNKNOWN || !predicate.walk(FIXED_OVER_NULL_ROW)) {
            return value;
        }
        final BoundExpression folded = overNullRow(predicate);
        return folded == null ? NullValue.MAY_FAIL
                : folded instanceof ConstantExpression constant ? NullValue.of(constant) : context.evaluatePredicate(folded);
    }

    /**
     * The predicate over the row whose every column it reads is NULL, see
     * {@link BoundExpressionRewriter#overNullRow(BoundExpression)}, folded as binding folds constants: each call over
     * constants whose value a constant reads as the call does in place of that value, see
     * {@link OptimiserContext#foldConstantCall}, each call of a type with a NULL whose value there is NULL in every
     * execution in place of that NULL, as binding folds a call that propagates the NULL of an argument, each boolean call
     * whose value there holds in every execution in place of that value, and each AND and OR over a constant in place
     * of what the constant leaves, see {@link AndFunctionFactory#bindCall}. So the function built for each call
     * declares the flags it has. Null when a call over constants fails, as it then does in every execution.
     */
    @Nullable
    BoundExpression overNullRow(BoundExpression predicate) {
        return fold(predicate, 0);
    }

    /**
     * Whether a constant holds the NULL of the type, see {@link ConstantExpression#ofNullOfType}.
     */
    static boolean isNullRepresentable(int type) {
        return !ColumnType.isArray(type) && !ColumnType.isCursor(type) && !ColumnType.isBinary(type);
    }

    /**
     * The expression with the parts that read no column folded as {@link #overNullRow(BoundExpression)} folds them, and
     * its columns as they are; null when a call over constants fails.
     */
    @Nullable
    BoundExpression foldConstants(BoundExpression expression) {
        nullColumns = NO_COLUMNS;
        try {
            return fold(expression, 0);
        } finally {
            nullColumns = null;
        }
    }

    /**
     * The {@link NullValue} of the call on the row whose every column it reads is NULL: the value its factory declares
     * over the values of its arguments, unless reading an argument may fail, which the call may then too: a call over
     * timestamps of different precision converts the coarser one, which fails for a value out of the finer one's range.
     */
    private int callNullValue(FunctionExpression call, int depth) {
        final IntList values = argumentsAt(depth).values;
        values.clear();
        final FunctionFactoryDescriptor overload = call.getOverload();
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression argument = call.argumentAt(i);
            final int value = NullValue.ofArgument(argument, nullValueOf(argument, depth + 1), Fallibility.parameterType(overload, i, argument));
            if (value == NullValue.MAY_FAIL) {
                return NullValue.MAY_FAIL;
            }
            values.add(value);
        }
        return callValue(call, values);
    }

    /**
     * The {@link NullValue} of the call whose arguments have the values, see {@link #callNullValue}.
     */
    private static int callValue(FunctionExpression call, IntList values) {
        boolean hasCoarseTime = false;
        boolean hasNanoTime = false;
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression argument = call.argumentAt(i);
            final int type = argument.getDataType();
            if (ColumnType.isTimestampNano(type)) {
                hasNanoTime = true;
            } else if (values.getQuick(i) != NullValue.NULL && !(argument instanceof ConstantExpression)) {
                hasCoarseTime |= Fallibility.isCoarseTime(type);
            }
        }
        if (hasCoarseTime && hasNanoTime) {
            return NullValue.MAY_FAIL;
        }
        final int value = call.getOverload().getFactory().getNullArgumentValue(call.getArguments(), values);
        if (value == NullValue.UNKNOWN && call.getOverload().getFactory().isFallible(call.getArguments())) {
            return NullValue.MAY_FAIL;
        }
        return call.isCast() ? NullValue.ofCast(value, values.getQuick(0), call.argumentAt(0).getDataType(), call.getDataType()) : value;
    }

    private ArgumentValues argumentsAt(int depth) {
        if (depth == argumentValues.size()) {
            argumentValues.add(new ArgumentValues());
        }
        usedDepths = Math.max(usedDepths, depth + 1);
        return argumentValues.getQuick(depth);
    }

    /**
     * The expression over the row whose every column it reads is NULL, or every column {@link #nullColumns} accepts when
     * the evaluation sets it, folded, see {@link #overNullRow(BoundExpression)}, or null when a call over constants in
     * it fails; sets {@link #foldedValue} to the {@link NullValue} of the folded expression.
     */
    private @Nullable BoundExpression fold(BoundExpression expression, int depth) {
        final BoundExpressionRewriter rewriter = context.getRewriter();
        if (!(expression instanceof FunctionExpression call)) {
            foldedValue = nullValueOf(expression, depth);
            return expression instanceof ColumnExpression column && nullColumns != null && !nullColumns.test(column.getColumnId())
                    ? expression : rewriter.overNullRow(expression);
        }
        final ArgumentValues frame = argumentsAt(depth);
        final IntList values = frame.values;
        final ObjList<BoundExpression> arguments = frame.arguments;
        values.clear();
        arguments.clear();
        try {
            final FunctionFactoryDescriptor overload = call.getOverload();
            boolean isFallible = false;
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                final BoundExpression argument = call.argumentAt(i);
                final BoundExpression folded = fold(argument, depth + 1);
                if (folded == null) {
                    return null;
                }
                arguments.add(folded);
                final int value = NullValue.ofArgument(argument, foldedValue, Fallibility.parameterType(overload, i, argument));
                isFallible |= value == NullValue.MAY_FAIL;
                values.add(value);
            }
            if (call.isAnd() || call.isOr()) {
                final BoundExpression folded = foldConstantOperands(call, arguments, values);
                if (folded != null) {
                    return folded;
                }
            }
            final int value = isFallible ? NullValue.MAY_FAIL : callValue(call, values);
            if (!isCallOrArgumentsObserved(call, arguments)) {
                if (ColumnType.isBoolean(call.getDataType()) && (value == NullValue.TRUE || value == NullValue.FALSE)) {
                    foldedValue = value;
                    final ConstantExpression result = rewriter.newBooleanConstant(value == NullValue.TRUE, call.getPosition(), firstAdministrative(call, arguments));
                    copyTrackedSubqueries(rewriter, result, call, arguments);
                    return result;
                }
                if (value == NullValue.NULL && NullValue.ofNullColumn(call.getDataType()) == NullValue.NULL
                        && isNullRepresentable(call.getDataType())) {
                    // NULL in every execution, as a call that propagates the NULL of an argument, which binding folds
                    foldedValue = value;
                    final ConstantExpression result = rewriter.newNullConstant(call.getDataType(), call.getPosition(), firstAdministrative(call, arguments));
                    copyTrackedSubqueries(rewriter, result, call, arguments);
                    return result;
                }
            }
            final FunctionExpression rebuilt = rewriter.overArguments(call, arguments);
            if ((rebuilt.getFunctionFlags() & (BoundExpression.CONSTANT | BoundExpression.NON_DETERMINISTIC)) != BoundExpression.CONSTANT
                    || SqlExecutionRequirements.isObservedIncludingSubqueries(rebuilt)) {
                foldedValue = value;
                return rebuilt;
            }
            final BoundExpression folded = context.foldConstantCall(rebuilt);
            if (folded != null && folded != rebuilt) {
                copyTrackedSubqueries(rewriter, folded, call, arguments);
            }
            foldedValue = folded instanceof ConstantExpression constant ? NullValue.of(constant) : value;
            return folded;
        } finally {
            arguments.clear();
        }
    }

    private static void copyTrackedSubqueries(
            BoundExpressionRewriter rewriter,
            BoundExpression target,
            FunctionExpression call,
            ObjList<BoundExpression> arguments
    ) {
        target.copyFoldedSubqueriesFrom(call);
        for (int i = 0, n = arguments.size(); i < n; i++) {
            rewriter.collectSubqueriesOnto(target, arguments.getQuick(i));
        }
    }

    private static boolean isCallOrArgumentsObserved(FunctionExpression call, ObjList<BoundExpression> arguments) {
        if (SqlExecutionRequirements.isObservedCall(call)) {
            return true;
        }
        for (int i = 0, n = arguments.size(); i < n; i++) {
            if (SqlExecutionRequirements.isObservedIncludingSubqueries(arguments.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    private static @Nullable RequirementFact firstAdministrative(FunctionExpression call, ObjList<BoundExpression> arguments) {
        for (int i = arguments.size() - 1; i > -1; i--) {
            final RequirementFact fact = RequirementFact.firstAdministrative(arguments.getQuick(i));
            if (fact != null) {
                return fact;
            }
        }
        return call.getAdministrativeFact();
    }

    private static boolean hasTrackedSubqueries(BoundExpressionRewriter rewriter, ObjList<BoundExpression> arguments) {
        for (int i = 0, n = arguments.size(); i < n; i++) {
            if (rewriter.hasTrackedSubqueries(arguments.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * What the AND or the OR over the folded arguments, whose {@link NullValue}s are {@code values}, is when one of them
     * is a constant, which the function then skips: the constant that decides it, or else what the others leave, the
     * last constant when there are none; null when no argument is a constant. Sets {@link #foldedValue} to the
     * {@link NullValue} of what it returns.
     */
    private @Nullable BoundExpression foldConstantOperands(FunctionExpression call, ObjList<BoundExpression> arguments, IntList values) {
        final BoundExpressionRewriter rewriter = context.getRewriter();
        final boolean identity = call.isAnd();
        final int count = arguments.size();
        int deciderIndex = -1;
        boolean hasIdentityConstant = false;
        int observedCount = 0;
        int lastObservedIndex = -1;
        boolean isAllConstants = true;
        for (int i = 0; i < count; i++) {
            final BoundExpression argument = arguments.getQuick(i);
            if (SqlExecutionRequirements.isObservedIncludingSubqueries(argument)) {
                observedCount++;
                lastObservedIndex = i;
            }
            if (argument instanceof ConstantExpression constant) {
                if (constant.getBooleanValue() != identity) {
                    if (deciderIndex < 0) {
                        deciderIndex = i;
                    }
                } else {
                    hasIdentityConstant = true;
                }
            } else {
                isAllConstants = false;
            }
        }
        if (deciderIndex >= 0 && (observedCount == 0 || observedCount == 1 && lastObservedIndex == deciderIndex)) {
            final ConstantExpression decider = (ConstantExpression) arguments.getQuick(deciderIndex);
            final boolean resultValue = decider.getBooleanValue();
            foldedValue = resultValue ? NullValue.TRUE : NullValue.FALSE;
            final RequirementFact fact = firstAdministrative(call, arguments);
            final boolean hasSubqueries = call.hasFoldedSubqueries() || hasTrackedSubqueries(rewriter, arguments);
            if (!hasSubqueries && decider.getDataType() == ColumnType.BOOLEAN && fact == decider.getAdministrativeFact()) {
                return decider;
            }
            final ConstantExpression result = rewriter.newBooleanConstant(resultValue, call.getPosition(), fact);
            if (hasSubqueries) {
                copyTrackedSubqueries(rewriter, result, call, arguments);
            }
            return result;
        }
        if (!hasIdentityConstant) {
            return null;
        }
        if (isAllConstants && deciderIndex < 0 && observedCount == 0) {
            final ConstantExpression last = (ConstantExpression) arguments.getQuick(count - 1);
            foldedValue = identity ? NullValue.TRUE : NullValue.FALSE;
            final RequirementFact fact = firstAdministrative(call, arguments);
            final boolean hasSubqueries = call.hasFoldedSubqueries() || hasTrackedSubqueries(rewriter, arguments);
            if (!hasSubqueries && last.getDataType() == ColumnType.BOOLEAN && fact == last.getAdministrativeFact()) {
                return last;
            }
            final ConstantExpression result = rewriter.newBooleanConstant(identity, call.getPosition(), fact);
            if (hasSubqueries) {
                copyTrackedSubqueries(rewriter, result, call, arguments);
            }
            return result;
        }
        int keptCount = 0;
        int keptIndex = -1;
        boolean hasKeptConstant = false;
        boolean hasDroppedSubqueries = false;
        for (int i = 0; i < count; i++) {
            final BoundExpression argument = arguments.getQuick(i);
            if (argument instanceof ConstantExpression constant
                    && constant.getBooleanValue() == identity
                    && !SqlExecutionRequirements.isObservedIncludingSubqueries(constant)
                    && RequirementFact.firstAdministrative(constant) == null) {
                hasDroppedSubqueries |= rewriter.hasTrackedSubqueries(constant);
            } else {
                keptCount++;
                keptIndex = i;
                hasKeptConstant |= argument instanceof ConstantExpression;
            }
        }
        if (keptCount == count) {
            return null;
        }
        if (keptCount == 1) {
            final BoundExpression keptExpression = arguments.getQuick(keptIndex);
            if (keptExpression instanceof ConstantExpression keptConstant) {
                final boolean resultValue = keptConstant.getBooleanValue();
                foldedValue = resultValue ? NullValue.TRUE : NullValue.FALSE;
                final RequirementFact fact = firstAdministrative(call, arguments);
                final boolean hasSubqueries = call.hasFoldedSubqueries() || hasDroppedSubqueries || rewriter.hasTrackedSubqueries(keptConstant);
                if (!hasSubqueries && keptConstant.getDataType() == ColumnType.BOOLEAN && fact == keptConstant.getAdministrativeFact()) {
                    return keptConstant;
                }
                final ConstantExpression result = rewriter.newBooleanConstant(resultValue, call.getPosition(), fact);
                if (hasSubqueries) {
                    copyTrackedSubqueries(rewriter, result, call, arguments);
                }
                return result;
            }
            if (keptExpression.getDataType() == ColumnType.NULL && !SqlExecutionRequirements.isObservedIncludingSubqueries(keptExpression)) {
                // A ColumnType.NULL expression always evaluates to NULL (boolean false in AND/OR).
                foldedValue = NullValue.FALSE;
                final ConstantExpression result = rewriter.newBooleanConstant(false, call.getPosition(), firstAdministrative(call, arguments));
                copyTrackedSubqueries(rewriter, result, call, arguments);
                return result;
            }
            if (keptExpression.getDataType() == ColumnType.BOOLEAN && call.getAdministrativeFact() == null) {
                foldedValue = values.getQuick(keptIndex);
                if (call.hasFoldedSubqueries() || hasDroppedSubqueries) {
                    final BoundExpression result = rewriter.copy(keptExpression);
                    result.copyFoldedSubqueriesFrom(call);
                    for (int i = 0; i < count; i++) {
                        if (i != keptIndex) {
                            rewriter.collectSubqueriesOnto(result, arguments.getQuick(i));
                        }
                    }
                    return result;
                }
                return keptExpression;
            }
            return null;
        }
        if (hasKeptConstant) {
            return null;
        }
        droppedWithSubqueries.clear();
        try {
            int write = 0;
            for (int i = 0; i < count; i++) {
                final BoundExpression argument = arguments.getQuick(i);
                if (argument instanceof ConstantExpression constant
                        && constant.getBooleanValue() == identity
                        && !SqlExecutionRequirements.isObservedIncludingSubqueries(constant)
                        && RequirementFact.firstAdministrative(constant) == null) {
                    if (hasDroppedSubqueries && rewriter.hasTrackedSubqueries(constant)) {
                        droppedWithSubqueries.add(constant);
                    }
                } else {
                    arguments.setQuick(write, argument);
                    values.setQuick(write++, values.getQuick(i));
                }
            }
            foldedValue = values.getQuick(0);
            for (int i = 1; i < keptCount; i++) {
                final int value = values.getQuick(i);
                foldedValue = foldedValue == NullValue.MAY_FAIL || value == NullValue.MAY_FAIL ? NullValue.MAY_FAIL : NullValue.and(foldedValue, value);
            }
            // an AND, for an OR has two arguments
            arguments.setPos(keptCount);
            final BoundExpression result = rewriter.replaceConjuncts(call, arguments);
            for (int i = 0, n = droppedWithSubqueries.size(); i < n; i++) {
                rewriter.collectSubqueriesOnto(result, droppedWithSubqueries.getQuick(i));
            }
            return result;
        } finally {
            droppedWithSubqueries.clear();
        }
    }

    /**
     * The {@link NullValue} of the expression on the row whose every column it reads is NULL, or every column
     * {@link #nullColumns} accepts when the evaluation sets it; {@code depth} is the nesting of the expression in the
     * predicate, which picks the list of the values of its arguments.
     */
    private int nullValueOf(BoundExpression expression, int depth) {
        return switch (expression) {
            case ColumnExpression column -> nullColumns == null || nullColumns.test(column.getColumnId())
                    ? NullValue.ofNullColumn(column.getDataType()) : NullValue.UNKNOWN;
            case ConstantExpression constant -> NullValue.of(constant);
            case FunctionExpression call -> callNullValue(call, depth);
            default -> NullValue.UNKNOWN;
        };
    }

    private static final class ArgumentValues {
        // the arguments fold() rewrote, which it clears before it returns
        private final ObjList<BoundExpression> arguments = new ObjList<>();
        private final RetainedRoom argumentRoom = new RetainedRoom(arguments.capacity());
        private final IntList values = new IntList();
        private final RetainedRoom room = new RetainedRoom(values.capacity());

        private void trim() {
            argumentRoom.clearAndTrim(arguments);
            room.clearAndTrim(values);
        }
    }
}
