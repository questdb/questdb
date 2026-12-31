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

package io.questdb.griffin.batch.plan;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.expr.BatchPredicate;
import io.questdb.griffin.batch.expr.ExpressionPlanData;
import io.questdb.griffin.batch.expr.NativeExecutionLowering;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.UnaryPlan;
import io.questdb.std.Chars;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;


/**
 * The static rules the planners of a {@link BatchPlanGenerator} share: what an expression or a plan requires of the
 * stage that evaluates it, whether it reads a sub-query, waits for WAL or must run on one driver, and how a plan reads
 * its input.
 */
public final class PlanRules {
    private static final ExpressionVisitor NO_SUBQUERY = expression -> expression instanceof CursorExpression ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private static final ExpressionVisitor PARALLEL_CONJUNCT = conjunct -> runsInParallel(conjunct) ? TreeWalk.CONTINUE : TreeWalk.STOP;

    private PlanRules() {
    }

    private static TreeWalk visitLiveClock(BoundExpression expression) {
        return expression instanceof FunctionExpression call && call.isVolatile() && call.getArgumentCount() == 0
                && SqlKeywords.isClockFunctionKeyword(call.getName()) ? TreeWalk.STOP : TreeWalk.CONTINUE;
    }

    static boolean hasLiveGetter(ProjectPlan project) {
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            final BoundExpression value = project.getExpressions().getQuick(i);
            if (value.getDataType() == ColumnType.BINARY && (value.getFunctionFlags() & BoundExpression.RANDOM) != 0
                    || value.isVolatile() && !value.walk(PlanRules::visitLiveClock)) {
                return true;
            }
        }
        return false;
    }

    static boolean requiresLiveGetters(LogicalPlan plan) {
        while (plan instanceof UnaryPlan stage) {
            switch (BatchStageRule.of(stage).resultGetters(stage)) {
                case LIVE -> {
                    return true;
                }
                case STABLE -> {
                    return false;
                }
                case INPUT -> plan = stage.getChild();
            }
        }
        return plan instanceof SetOperationPlan set && set.getOperation() == SetOperationKind.UNION_ALL
                && (requiresLiveGetters(set.getLeft()) || requiresLiveGetters(set.getRight()));
    }

    public static boolean isEmpty(ScanPlan scan) {
        return scan.getAccessPath() == ScanPlan.AccessPath.EMPTY
                || scan.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES && scan.getIntervalScan() == ScanPlan.IntervalScan.STATIC
                && scan.getStaticIntervals().size() == 0
                || scan.getResidual() != null && scan.getResidualAlgorithm() == FilterPlan.Algorithm.FOLDED_FALSE;
    }

    /**
     * Whether the plan is a filter that folds to false over an input other than the table scan it fuses with, such as
     * the target of a sequenced UPDATE: its rows are those of {@link BatchPlanGenerator#emptied}.
     */
    static boolean isEmptiedFilter(LogicalPlan plan) {
        return plan instanceof FilterPlan filter && filter.getAlgorithm() == FilterPlan.Algorithm.FOLDED_FALSE;
    }

    /**
     * The name, or the name with the first free numeric suffix: a projection inside the plan may repeat a name, such as
     * a computed column and the window argument it shadows, while the names of the plan's output are unique.
     */
    public static String uniqueName(RecordMetadata metadata, CharSequence name) {
        String unique = Chars.toString(name);
        for (int i = 1; metadata.getColumnIndexQuiet(unique) >= 0; i++) {
            unique = Chars.toString(name) + i;
        }
        return unique;
    }

    static boolean isDriverStage(LogicalPlan plan) {
        return plan instanceof UnaryPlan stage && BatchStageRule.of(stage).canRunOnDriver(stage);
    }

    /**
     * Whether the plan proves that a predicate has one value for the execution: a constant, folded, or a runtime
     * constant, which gates its input.
     */
    public static boolean isGate(@Nullable FilterPlan.Algorithm algorithm) {
        return algorithm == FilterPlan.Algorithm.GATE || algorithm != null && algorithm.isFolded();
    }

    /**
     * Whether {@code call} reads {@code argument}, a cursor over the rows of a sub-query, once an execution, before any
     * row: as the scalar of a comparison or a bound of a BETWEEN, or as the list of an IN. A list that waits for WAL
     * progress is none of them, as each function that reads it waits for itself.
     */
    static boolean readsCursorOnce(FunctionExpression call, BoundExpression argument) {
        if (argument.getDataType() != ColumnType.CURSOR || !(argument instanceof CursorExpression)) {
            return false;
        }
        return switch (call.getOverload().getScalarLowering()) {
            case CURSOR_EQ, CURSOR_GT, CURSOR_LT, BETWEEN -> true;
            case IN_SYMBOL_CURSOR -> !SqlExecutionRequirements.requiresLiveWalProgress(argument);
            case null, default -> false;
        };
    }

    /**
     * Whether {@code operand} reads the value of the one column of the one row of its sub-query, a BOOLEAN or a DECIMAL,
     * rather than a cursor over its rows, see {@link CursorExpression#ofScalar}.
     */
    static boolean isScalarValue(CursorExpression operand) {
        return (operand.getFunctionFlags() & BoundExpression.SCALAR_SUBQUERY) != 0
                && (operand.getDataType() == ColumnType.BOOLEAN || ColumnType.isDecimal(operand.getDataType()));
    }

    /**
     * Whether drivers can evaluate {@code expression} in parallel, as they share what it reads of sub-queries, see
     * {@link ExpressionPlanData.ScalarResults}. An execution reads such a sub-query once, so one that is not stable makes
     * the call that reads it no more volatile than its other operands.
     */
    private static boolean runsInParallel(BoundExpression expression) {
        if (expression instanceof CursorExpression operand) {
            // the drivers do not share a DECIMAL that waits for WAL, which its function reads as it opens
            return isScalarValue(operand) && (operand.getDataType() == ColumnType.BOOLEAN || !SqlExecutionRequirements.requiresLiveWalProgress(operand));
        }
        if ((expression.getFunctionFlags() & BoundExpression.SERIAL) != 0) {
            return false;
        }
        if (!(expression instanceof FunctionExpression call)) {
            return !expression.isVolatile();
        }
        // A computed SYMBOL from a host factory interns keys in a single-thread Java dictionary.
        if (ColumnType.isSymbol(call.getDataType()) && !call.isSymbolTableStatic()
                && NativeExecutionLowering.isHostFactory(call.getOverload().getImplementation())) {
            return false;
        }
        boolean readsCursor = false;
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression argument = call.argumentAt(i);
            if (readsCursorOnce(call, argument)) {
                readsCursor = true;
            } else if (!runsInParallel(argument)) {
                return false;
            }
        }
        return readsCursor || !call.isVolatile();
    }

    /**
     * Whether evaluating the expression needs one owner, which calls it row by row in scan order: it does not support
     * parallel execution, a call can see what an earlier call did, as with a random stream or a sequence, or it reads a
     * sub-query in a way that drivers cannot share, see {@link #readsCursorOnce} and {@link #isScalarValue}.
     */
    public static boolean isSerial(BoundExpression expression) {
        return !LogicalPlans.walkConjuncts(expression, PARALLEL_CONJUNCT);
    }

    /**
     * Whether evaluating the expression reads a sub-query.
     */
    static boolean readsSubquery(@Nullable BoundExpression expression) {
        return expression != null && !expression.walk(NO_SUBQUERY);
    }

    public static boolean isSerial(ObjList<? extends BoundExpression> expressions) {
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (isSerial(expressions.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * The conjuncts of {@code predicate} that drivers evaluate and those that one driver evaluates after them, see
     * {@link SplitPredicate}. {@code isDemanded}: whether the rows of that driver are those which the consumer reads, so that
     * it evaluates the conjuncts whose rows others observe, see {@link BatchPredicate#isByRow}.
     */
    static SplitPredicate split(BoundExpression predicate, boolean isDemanded, BoundExpressionRewriter rewriter) throws SqlException {
        final ObjList<BoundExpression> conjuncts = new ObjList<>();
        LogicalPlans.collectConjuncts(predicate, conjuncts);
        final int count = conjuncts.size();
        int serialAt = 0;
        while (serialAt < count && runsInParallel(conjuncts.getQuick(serialAt)) && !(isDemanded && SqlExecutionRequirements.isObserved(conjuncts.getQuick(serialAt)))) {
            serialAt++;
        }
        if (serialAt == count) {
            return new SplitPredicate(predicate, null);
        }
        if (serialAt == 0) {
            return new SplitPredicate(null, predicate);
        }
        return new SplitPredicate(conjunction(conjuncts, 0, serialAt, rewriter), conjunction(conjuncts, serialAt, count, rewriter));
    }

    private static BoundExpression conjunction(ObjList<BoundExpression> conjuncts, int lo, int hi, BoundExpressionRewriter rewriter) throws SqlException {
        BoundExpression all = conjuncts.getQuick(lo);
        for (int i = lo + 1; i < hi; i++) {
            all = rewriter.combineConjunction(all, conjuncts.getQuick(i), conjuncts.getQuick(i).getPosition());
        }
        return all;
    }

    static @Nullable BoundExpression firstUnstable(ObjList<BoundExpression> expressions) {
        for (int i = 0, n = expressions.size(); i < n; i++) {
            final BoundExpression expression = expressions.getQuick(i);
            if (expression.isVolatile()) {
                return expression;
            }
        }
        return null;
    }

    /**
     * Access path planning extracts intervals and keys from a direct scan filter and leaves its remaining predicate
     * on the scan. A sequenced WAL update reads a stub and evaluates the original predicate separately.
     */
    public static @Nullable ScanPlan predicateScan(FilterPlan filter) {
        return filter.getChild() instanceof ScanPlan scan && scan.getAccessPath() != ScanPlan.AccessPath.UPDATE_STUB && !scan.isSharedProducer() ? scan : null;
    }

    /**
     * The input a join can read through stages that forward the same columns and rows.
     */
    public static LogicalPlan joinInput(LogicalPlan plan) {
        while (plan instanceof ProjectPlan project && PhysicalProperties.isPassThroughProjection(project)
                || plan instanceof FilterPlan filter && filter.getAlgorithm() == FilterPlan.Algorithm.FOLDED_TRUE) {
            plan = plan.inputAt(0);
        }
        return plan;
    }

    public static boolean hasUnstableStage(LogicalPlan plan) {
        return plan instanceof ScanPlan scan ? scan.getResidual() != null && scan.getResidual().isVolatile()
                : plan instanceof UnaryPlan stage && BatchStageRule.of(stage).isUnstable(stage);
    }

    /**
     * Whether the drivers of a scan or of a join's segment can run {@code project} over their rows: it computes nothing
     * that runs on one thread, row by row, or combines self-referencing aliases with volatile expressions.
     */
    public static boolean runsInDrivers(ProjectPlan project) {
        return runsInDrivers(project, true);
    }

    /**
     * Unified driver-stage eligibility for {@code project}: when {@code isDemanded} is true, rejects any row-by-row
     * observed expression (including WAL waits); when false (caller checks {@code isConsumerDemanded} separately),
     * rejects only observed calls whose invocation count is externally visible.
     */
    static boolean runsInDrivers(ProjectPlan project, boolean isDemanded) {
        return !isSerial(project.getExpressions())
                && !(isDemanded ? isByRow(project) : hasObservedCall(project))
                && (!BatchOperatorLowering.isReferencing(project) || firstUnstable(project.getExpressions()) == null);
    }

    /**
     * Whether the projection computes a value row by row, and for no row that its consumer does not read, see
     * {@link SqlExecutionRequirements#isObserved}.
     */
    static boolean isByRow(ProjectPlan project) {
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            if (SqlExecutionRequirements.isObserved(project.getExpressions().getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the projection calls a function whose calls others count, see {@link SqlExecutionRequirements#hasObservedCall}.
     */
    static boolean hasObservedCall(ProjectPlan project) {
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            if (SqlExecutionRequirements.hasObservedCall(project.getExpressions().getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    static boolean hasWalWait(ProjectPlan project) {
        return BatchOpen.canSuspend(project.getExpressions());
    }

    public static boolean isIndexRead(ScanPlan.AccessPath accessPath) {
        return switch (accessPath) {
            case SYMBOL_INDEX, EXCLUDED_SYMBOL_INDEX, SYMBOL_SUBQUERY, SYMBOL_PATTERN, SORTED_SYMBOL_INDEX -> true;
            default -> false;
        };
    }

    /**
     * Whether LATEST ON reads its candidate rows through the index of the key column.
     */
    public static boolean isIndexedLatestBy(ScanPlan scan) {
        return switch (scan.getAccessPath()) {
            case LATEST_BY_VALUE, LATEST_BY_VALUES, LATEST_BY_SUBQUERY, LATEST_BY_ALL_INDEXED ->
                    scan.getIndexRead() != ScanPlan.IndexRead.NONE;
            default -> false;
        };
    }

    /**
     * Whether no row changes the value of {@code expression}, which reads no column.
     */
    public static boolean hasNoInputRow(BoundExpression expression) {
        if (expression instanceof FunctionExpression call) {
            if ((call.getFunctionFlags() & BoundExpression.CONSTANT) != 0) {
                return true;
            }
            final int count = call.getArgumentCount();
            if (count == 0) {
                return (call.getFunctionFlags() & BoundExpression.RUNTIME_CONSTANT) != 0;
            }
            for (int i = 0; i < count; i++) {
                if (!hasNoInputRow(call.argumentAt(i))) {
                    return false;
                }
            }
            return true;
        }
        return !(expression instanceof ColumnExpression) && !(expression instanceof OuterColumnExpression);
    }

    /**
     * A predicate by who evaluates it, see {@link #split}: drivers the conjuncts before the first that needs one owner, see
     * {@link #isSerial(BoundExpression)}, or that the demand of the consumer reaches, and one driver the others, over the
     * rows that pass the former, in their order. Null for no conjunct.
     */
    record SplitPredicate(@Nullable BoundExpression parallel, @Nullable BoundExpression serial) {
    }
}
