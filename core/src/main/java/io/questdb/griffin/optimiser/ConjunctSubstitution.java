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
import io.questdb.griffin.FunctionFactory.PatternMatch;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter.ConjunctTest;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ComparisonOperator;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Has a conjunct above an operator of the batch engine read the input of the operator: each column it reads gives way to
 * the expression the operator computes for it, a projected value, a key of a GROUP BY, or the column that a branch of a
 * set operation has in its place. So a filter reaches the scans below, which read less for it, and what lies between
 * computes the rows it keeps alone.
 * <p>
 * A conjunct crosses when it and the expressions it takes in have one value for a row, however often and in which order
 * the rows evaluate, and no one can tell that they do. One that reads a column of an outer query stays until decorrelation has bound that column.
 */
final class ConjunctSubstitution implements ConjunctTest {
    private final IntList columnIds = new IntList();
    private final ObjList<BoundExpression> conjuncts = new ObjList<>();
    private final OptimiserContext context;
    private final NullRowEvaluator nullRowEvaluator;
    // the expression of each column of columnIds over input
    private final ObjList<BoundExpression> values = new ObjList<>();
    private final ExpressionVisitor substitutedReads = expression -> switch (expression) {
        case ColumnExpression column -> indexOf(column) > -1 ? TreeWalk.CONTINUE : TreeWalk.STOP;
        case OuterColumnExpression _ -> TreeWalk.STOP;
        default -> TreeWalk.CONTINUE;
    };
    private final ExpressionVisitor infallibleSubstitutions = expression -> {
        if (expression instanceof ColumnExpression column) {
            final int index = indexOf(column);
            if (index > -1 && Fallibility.mayFailOnColumnValue(values.getQuick(index))) {
                return TreeWalk.STOP;
            }
        }
        return TreeWalk.CONTINUE;
    };
    private final ExpressionVisitor variableReads = expression ->
            expression instanceof ColumnExpression column && isConstant(values.getQuick(indexOf(column))) ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private OutputSchema input;
    private final ExpressionVisitor preservedCalls = this::checkPreservedCall;
    private final BoundExpressionRewriter.CallRule convertedReads = this::overConvertedColumns;

    ConjunctSubstitution(OptimiserContext context, NullRowEvaluator nullRowEvaluator) {
        this.context = context;
        this.nullRowEvaluator = nullRowEvaluator;
    }

    /**
     * Whether the conjunct can read the input of the operator.
     */
    @Override
    public boolean test(BoundExpression conjunct) {
        return SqlExecutionRequirements.isMovable(conjunct) && LogicalPlans.readsColumn(conjunct) && conjunct.walk(substitutedReads);
    }

    private static boolean isConstant(BoundExpression expression) {
        return (expression.getFunctionFlags() & BoundExpression.CONSTANT) != 0;
    }

    /**
     * The column that the cast {@code value} reads when the call finds the same over the column itself, for less: it
     * tests the text of a SYMBOL, whose keys it then tests, or compares an integer that the cast widened, or a STRING.
     * Null for any other value.
     */
    private static @Nullable ColumnExpression convertedColumn(FunctionExpression call, BoundExpression value) {
        if (!(value instanceof FunctionExpression cast) || !cast.isCast() || !(cast.argumentAt(0) instanceof ColumnExpression column)) {
            return null;
        }
        final ComparisonOperator comparison = call.getComparisonOperator();
        final boolean isEqualityTest = comparison == ComparisonOperator.EQUAL || comparison == ComparisonOperator.NOT_EQUAL || call.isMembershipTest();
        final int type = cast.getDataType();
        final boolean isSame = switch (ColumnType.tagOf(column.getDataType())) {
            case ColumnType.SYMBOL ->
                    ColumnType.isVarcharOrString(type) && (isEqualityTest || call.getPatternMatch() != PatternMatch.NONE)
                            && hasOnlyTextArguments(call);
            // not the other way round: a VARCHAR may hold bytes that are no text
            case ColumnType.STRING -> ColumnType.isVarchar(type) && isEqualityTest && hasOnlyTextArguments(call);
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT ->
                    LogicalPlans.isInteger(type) && type > column.getDataType()
                            && comparison != null && hasOnlyIntegerValues(call);
            default -> false;
        };
        return isSame ? column : null;
    }

    /**
     * Whether each argument of the call is an integer column or a non-NULL integer constant (which BYTE and SHORT
     * cannot hold, and text constants like '-2147483648' parse differently at narrower integer widths).
     */
    private static boolean hasOnlyIntegerValues(FunctionExpression call) {
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression argument = call.argumentAt(i);
            if (argument instanceof ColumnExpression) {
                if (!LogicalPlans.isInteger(argument.getDataType())) {
                    return false;
                }
            } else if (!(argument instanceof ConstantExpression constant
                    && LogicalPlans.isInteger(constant.getDataType())
                    && NullValue.of(constant) != NullValue.NULL)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether every argument of the call has a text, non-zero CHAR, or NULL type so unwrapping SYMBOL/STRING casts
     * keeps the comparison's parsing and matching semantics intact (a zero CHAR constant matches NULL in VARCHAR
     * comparisons, whereas EqSymCharFunctionFactory's constant column check looks up '\0' in the symbol table).
     */
    private static boolean hasOnlyTextArguments(FunctionExpression call) {
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression argument = call.argumentAt(i);
            final int type = argument.getDataType();
            if (!ColumnType.isSymbolOrStringOrVarchar(type) && !ColumnType.isChar(type) && !ColumnType.isNull(type)) {
                return false;
            }
            if (ColumnType.isChar(type) && argument instanceof ConstantExpression constant && constant.getCharValue() == 0) {
                return false;
            }
        }
        return true;
    }

    private void add(int columnId, BoundExpression value) {
        if (SqlExecutionRequirements.isMovable(value) && (LogicalPlans.columnReads(value, input) & LogicalPlans.READS_OTHER_COLUMN) == 0) {
            columnIds.add(columnId);
            values.add(value);
        }
    }

    private int indexOf(ColumnExpression column) {
        return columnIds.indexOf(column.getColumnId(), 0, columnIds.size());
    }

    /**
     * The call, bound again, over the columns whose conversion it need not read, see {@link #convertedColumn}; null for
     * another call.
     */
    private @Nullable BoundExpression overConvertedColumns(FunctionExpression call) {
        final ObjList<BoundExpression> arguments = context.getCallArguments();
        final int base = arguments.size();
        try {
            boolean isConverted = false;
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                final BoundExpression argument = call.argumentAt(i);
                if (!(argument instanceof ColumnExpression column)) {
                    if (LogicalPlans.readsColumn(argument)) {
                        return null;
                    }
                    arguments.add(context.getRewriter().copy(argument));
                    continue;
                }
                final ColumnExpression converted = convertedColumn(call, values.getQuick(indexOf(column)));
                if (converted == null) {
                    return null;
                }
                isConverted = true;
                arguments.add(context.getRewriter().copy(converted));
            }
            return isConverted ? context.bindCall(call.getName(), call.getPosition(), base, input) : null;
        } catch (SqlException e) {
            return null;
        } finally {
            arguments.setPos(base);
        }
    }

    private TreeWalk checkPreservedCall(BoundExpression expression) {
        return !(expression instanceof FunctionExpression call)
                || call.isAnd() || call.isOr()
                || context.isBoundCallPreserved(call, input)
                ? TreeWalk.CONTINUE : TreeWalk.STOP;
    }

    private void of(OutputSchema input) {
        clear();
        this.input = input;
    }

    /**
     * The predicate, whose conjuncts pass {@link #test}, over the input of the operator, folded where a constant takes
     * the place of a column, as the literal that names a branch of a UNION ALL does; null when it would nest too deep or
     * a call over the constants fails.
     */
    @Nullable
    BoundExpression apply(BoundExpression predicate) throws SqlException {
        if (predicate instanceof FunctionExpression call && call.isAnd()) {
            conjuncts.clear();
            try {
                LogicalPlans.collectConjuncts(call, conjuncts);
                boolean isChanged = false;
                for (int i = 0, n = conjuncts.size(); i < n; i++) {
                    final BoundExpression conjunct = conjuncts.getQuick(i);
                    final BoundExpression rewritten = applySingle(conjunct);
                    if (rewritten == null) {
                        return null;
                    }
                    conjuncts.setQuick(i, rewritten);
                    isChanged |= rewritten != conjunct;
                }
                return isChanged ? context.getRewriter().replaceConjuncts(call, conjuncts) : call;
            } finally {
                conjuncts.clear();
            }
        }
        return applySingle(predicate);
    }

    private @Nullable BoundExpression applySingle(BoundExpression predicate) {
        final boolean hasConstant = !predicate.walk(variableReads);
        final BoundExpression overColumns = context.getRewriter().replaceCalls(predicate, convertedReads);
        final BoundExpression substituted = context.getRewriter().trySubstituteColumns(overColumns, columnIds, values);
        if (substituted == null) {
            return null;
        }
        if (hasConstant) {
            if (!substituted.walk(preservedCalls)) {
                return null;
            }
            return nullRowEvaluator.foldConstants(substituted);
        }
        return substituted;
    }

    void clear() {
        columnIds.clear();
        conjuncts.clear();
        values.clear();
        input = null;
    }

    /**
     * Whether any projected or grouping expression that replaces a column in {@code expression} may fail on a column
     * value.
     */
    boolean mayFailInSubstitution(BoundExpression expression) {
        return !expression.walk(infallibleSubstitutions);
    }

    /**
     * Reads the columns of the branch in the place of those that the conjunct reads, converted as the operation converts
     * them to its own types.
     */
    ConjunctSubstitution ofBranch(SetOperationPlan operation, int branchIndex, BoundExpression conjunct) throws SqlException {
        final OutputSchema branch = operation.inputAt(branchIndex).getOutput();
        of(branch);
        final OutputSchema output = operation.getOutput();
        final int position = conjunct.getPosition();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (!LogicalPlans.readsColumn(conjunct, output.getColumnId(i))) {
                continue;
            }
            final int type = output.getColumnType(i);
            final int branchType = branch.getColumnType(i);
            if (branchType == type) {
                add(output.getColumnId(i), context.columnAt(branch, i, position));
            } else if (!ColumnType.isNull(branchType)) {
                add(output.getColumnId(i), context.bindCast(context.columnAt(branch, i, position), type, position, branch));
            } else if (NullRowEvaluator.isNullRepresentable(type)) {
                add(output.getColumnId(i), context.getRewriter().newNullConstant(type, position));
            }
        }
        return this;
    }

    /**
     * Reads the keys of the GROUP BY, but those that a grouping set rolls up, whose rows no input row of that value
     * decides.
     */
    ConjunctSubstitution ofKeys(AggregatePlan aggregate) {
        of(aggregate.getChild().getOutput());
        final ObjList<BoundExpression> keys = aggregate.getGroupingExpressions();
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (LogicalPlans.isKeyInEveryGroupingSet(aggregate, i)) {
                add(aggregate.getOutput().getColumnId(i), keys.getQuick(i));
            }
        }
        return this;
    }

    ConjunctSubstitution ofProjection(ProjectPlan project) {
        of(project.getChild().getOutput());
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            add(project.getOutput().getColumnId(i), project.getExpressions().getQuick(i));
        }
        return this;
    }
}
