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
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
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
final class PlanRules {
    private static final ExpressionVisitor NO_SUBQUERY = expression -> expression instanceof CursorExpression ? TreeWalk.STOP : TreeWalk.CONTINUE;

    private PlanRules() {
    }

    private static TreeWalk visitLiveClock(BoundExpression expression) {
        return expression instanceof FunctionExpression call && call.isVolatile() && call.getArgumentCount() == 0
                && SqlKeywords.isClockFunctionKeyword(call.getName()) ? TreeWalk.STOP : TreeWalk.CONTINUE;
    }

    static boolean hasDynamicSymbol(OutputSchema schema) {
        for (int i = 0; i < schema.getColumnCount(); i++) {
            if (ColumnType.isSymbol(schema.getColumnType(i)) && !schema.isSymbolTableStatic(i)) {
                return true;
            }
        }
        return false;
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

    static boolean isEmpty(ScanPlan scan) {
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
    static String uniqueName(RecordMetadata metadata, CharSequence name) {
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
    static boolean isGate(@Nullable FilterPlan.Algorithm algorithm) {
        return algorithm == FilterPlan.Algorithm.GATE || algorithm != null && algorithm.isFolded();
    }

    /**
     * Whether evaluating the expression needs one owner, which calls it row by row in scan order: it does not support
     * parallel execution, a call can see what an earlier call did, as with a random stream or a sequence, or it reads a
     * sub-query, which one owner executes once.
     */
    static boolean isParallelScalarPredicate(BoundExpression predicate) {
        return predicate instanceof FunctionExpression call
                && (call.getFunctionFlags() & (BoundExpression.SCALAR_SUBQUERY | BoundExpression.NO_PARALLELISM)) == BoundExpression.SCALAR_SUBQUERY
                && call.getArgumentCount() == 2 && call.argumentAt(1) instanceof CursorExpression
                && !isSerial(call.argumentAt(0));
    }

    static boolean isSerial(BoundExpression expression) {
        return (expression.getFunctionFlags() & BoundExpression.NO_PARALLELISM) != 0 || expression.isVolatile() || readsSubquery(expression);
    }

    /**
     * Whether evaluating the expression reads a sub-query.
     */
    static boolean readsSubquery(@Nullable BoundExpression expression) {
        return expression != null && !expression.walk(NO_SUBQUERY);
    }

    static boolean readsSubquery(ObjList<BoundExpression> expressions) {
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (readsSubquery(expressions.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    static boolean isSerial(ObjList<BoundExpression> expressions) {
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (isSerial(expressions.getQuick(i))) {
                return true;
            }
        }
        return false;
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
    static @Nullable ScanPlan predicateScan(FilterPlan filter) {
        return filter.getChild() instanceof ScanPlan scan && scan.getAccessPath() != ScanPlan.AccessPath.UPDATE_STUB ? scan : null;
    }

    /**
     * The input a join can read through stages that forward the same columns and rows.
     */
    static LogicalPlan joinInput(LogicalPlan plan) {
        while (plan instanceof ProjectPlan project && PhysicalProperties.isPassThroughProjection(project)
                || plan instanceof FilterPlan filter && filter.getAlgorithm() == FilterPlan.Algorithm.FOLDED_TRUE) {
            plan = plan.inputAt(0);
        }
        return plan;
    }

    static boolean selectsColumns(ObjList<BoundExpression> expressions) {
        for (int i = 0; i < expressions.size(); i++) {
            if (!(expressions.getQuick(i) instanceof ColumnExpression column) || column.isCast()) {
                return false;
            }
        }
        return true;
    }

    static boolean hasUnstableStage(LogicalPlan plan) {
        return plan instanceof ScanPlan scan ? scan.getResidual() != null && scan.getResidual().isVolatile()
                : plan instanceof UnaryPlan stage && BatchStageRule.of(stage).isUnstable(stage);
    }

    static boolean hasWalWait(ProjectPlan project) {
        return BatchOpen.canSuspend(project.getExpressions());
    }

    static boolean isIndexRead(ScanPlan.AccessPath accessPath) {
        return switch (accessPath) {
            case SYMBOL_INDEX, EXCLUDED_SYMBOL_INDEX, SYMBOL_SUBQUERY, SYMBOL_PATTERN, SORTED_SYMBOL_INDEX -> true;
            default -> false;
        };
    }

    /**
     * Whether LATEST ON reads its candidate rows through the index of the key column.
     */
    static boolean isIndexedLatestBy(ScanPlan scan) {
        return switch (scan.getAccessPath()) {
            case LATEST_BY_VALUE, LATEST_BY_VALUES, LATEST_BY_SUBQUERY, LATEST_BY_ALL_INDEXED -> scan.getIndexRead() != ScanPlan.IndexRead.NONE;
            default -> false;
        };
    }
}
