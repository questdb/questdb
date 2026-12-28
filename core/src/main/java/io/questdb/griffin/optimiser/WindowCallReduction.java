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
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.WindowLowering;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanRewriter;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.RequirementFact;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Takes out of windows what no result reads, so that the query does not compute it and no failure there ends it:
 * <ul>
 * <li>A call with the same result in each row is a constant of a projection above the window: one whose frame holds the
 * row it reads for no row, as {@code nth_value(x, 3)} over two rows, and a rank in a window without ORDER BY.
 * <li>A call that reads the current row alone needs neither PARTITION BY nor ORDER BY.
 * </ul>
 * Such a call may have been the one that required the input in the order of the timestamp. Another call that orders by the
 * timestamp in the same direction takes the requirement over: read in that order, the rows stream through its window, which
 * otherwise stores and sorts them, and rows that a sort above ties come in the order they have on the legacy engine.
 * The live view of a window keeps the state of each of its calls, which stay as they are.
 */
final class WindowCallReduction implements OptimiserPass, PlanRewriter {
    private final OptimiserContext context;
    private final IntList keptIndexes;
    private final PlanNodePools planNodes;

    WindowCallReduction(OptimiserContext context, PlanNodePools planNodes, IntList keptIndexes) {
        this.context = context;
        this.planNodes = planNodes;
        this.keptIndexes = keptIndexes;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        return context.isBatch() ? plan.rewriteBottomUp(this) : plan;
    }

    @Override
    public String getName() {
        return "window reduction";
    }

    @Override
    public LogicalPlan rewrite(LogicalPlan plan) {
        return plan instanceof WindowPlan window ? reduce(window) : plan;
    }

    /**
     * Whether the frame of {@code spec} holds the row number {@code rowNumber} of its rows, from 1, for no row.
     */
    private static boolean isBeyondFrame(long rowNumber, WindowSpec spec, int timestampType) {
        final long lo = spec.getFrameLo(timestampType);
        final long hi = spec.getFrameHi(timestampType);
        if (lo == Long.MIN_VALUE || hi == Long.MAX_VALUE) {
            return false;
        }
        if (hi < lo) {
            return true;
        }
        return spec.getFramingMode() == WindowExpression.FRAMING_ROWS && rowNumber > 1
                && hi - lo >= 0 && hi - lo < rowNumber - 1;
    }

    private static boolean isOfCurrentRow(FunctionExpression call, WindowSpec spec, int timestampType) {
        final long lo = spec.getFrameLo(timestampType);
        if (lo > 0 || spec.getFrameHi(timestampType) != 0) {
            return false;
        }
        final boolean isCurrentRow = lo == 0 && spec.getFramingMode() == WindowExpression.FRAMING_ROWS;
        return switch (call.getOverload().getWindowLowering()) {
            case AVG, CORR, COUNT, COVAR_POP, COVAR_SAMP, FIRST_VALUE, KSUM, MAX, MIN, NTH_VALUE, STDDEV_POP, STDDEV_SAMP, SUM, VAR_POP, VAR_SAMP ->
                    isCurrentRow;
            // without ORDER BY the default frame ends at the last row of the partition
            case LAST_VALUE -> isCurrentRow || !spec.isIgnoreNulls() && (spec.getOrderByColumnIds().size() > 0 || !spec.isPartitionFrame());
            case null, default -> false;
        };
    }

    private static void collectSubqueries(BoundExpressionRewriter rewriter, ConstantExpression constant, FunctionExpression call, WindowSpec spec) {
        rewriter.collectSubqueriesOnto(constant, call);
        final ObjList<BoundExpression> partitionBy = spec.getPartitionBy();
        for (int i = 0, n = partitionBy.size(); i < n; i++) {
            rewriter.collectSubqueriesOnto(constant, partitionBy.getQuick(i));
        }
        if (spec.getAnchor() != null) {
            rewriter.collectSubqueriesOnto(constant, spec.getAnchor());
        }
    }

    private static @Nullable RequirementFact firstAdministrative(FunctionExpression call, WindowSpec spec) {
        RequirementFact fact = RequirementFact.firstAdministrative(call);
        if (fact != null) {
            return fact;
        }
        final ObjList<BoundExpression> partitionBy = spec.getPartitionBy();
        for (int i = 0, n = partitionBy.size(); i < n; i++) {
            fact = RequirementFact.firstAdministrative(partitionBy.getQuick(i));
            if (fact != null) {
                return fact;
            }
        }
        return spec.getAnchor() != null ? RequirementFact.firstAdministrative(spec.getAnchor()) : null;
    }

    private static boolean hasSpecSideEffectsOrMetadata(WindowSpec spec, BoundExpressionRewriter rewriter) {
        final ObjList<BoundExpression> partitionBy = spec.getPartitionBy();
        for (int i = 0, n = partitionBy.size(); i < n; i++) {
            final BoundExpression expr = partitionBy.getQuick(i);
            if (SqlExecutionRequirements.isObservedIncludingSubqueries(expr)
                    || RequirementFact.firstAdministrative(expr) != null
                    || rewriter.hasTrackedSubqueries(expr)) {
                return true;
            }
        }
        final BoundExpression anchor = spec.getAnchor();
        return anchor != null && (SqlExecutionRequirements.isObservedIncludingSubqueries(anchor)
                || RequirementFact.firstAdministrative(anchor) != null
                || rewriter.hasTrackedSubqueries(anchor));
    }

    private static boolean isObserved(FunctionExpression call, WindowSpec spec) {
        if (SqlExecutionRequirements.isObservedIncludingSubqueries(call)) {
            return true;
        }
        final ObjList<BoundExpression> partitionBy = spec.getPartitionBy();
        for (int i = 0, n = partitionBy.size(); i < n; i++) {
            if (SqlExecutionRequirements.isObservedIncludingSubqueries(partitionBy.getQuick(i))) {
                return true;
            }
        }
        return spec.getAnchor() != null && SqlExecutionRequirements.isObservedIncludingSubqueries(spec.getAnchor());
    }

    private static boolean isInvertedFrame(WindowSpec spec, int timestampType) {
        final long lo = spec.getFrameLo(timestampType);
        final long hi = spec.getFrameHi(timestampType);
        return lo != Long.MIN_VALUE && hi != Long.MAX_VALUE && hi < lo;
    }

    private static boolean isSameFirstKey(WindowSpec a, WindowSpec b) {
        return a.getOrderByColumnIds().getQuick(0) == b.getOrderByColumnIds().getQuick(0)
                && a.getOrderByDirections().getQuick(0) == b.getOrderByDirections().getQuick(0);
    }

    /**
     * The result of a call that is the same in each row, or null.
     */
    private ConstantExpression constantOf(FunctionExpression call, WindowSpec spec, int timestampType) {
        final WindowLowering.Family family = call.getOverload().getWindowLowering();
        final int position = call.getPosition();
        final ConstantExpression constant = switch (family) {
            case AVG, CORR, COUNT, COVAR_POP, COVAR_SAMP, FIRST_VALUE, KSUM, LAST_VALUE, MAX, MIN, NTH_VALUE, PERCENTILE_CONT, PERCENTILE_DISC,
                 STDDEV_POP, STDDEV_SAMP, SUM, VAR_POP, VAR_SAMP -> {
                final long rowNumber;
                if (family == WindowLowering.Family.NTH_VALUE) {
                    if (!(call.argumentAt(1) instanceof ConstantExpression number)) {
                        yield null;
                    }
                    rowNumber = number.getLong();
                    if (rowNumber < 1) {
                        yield null;
                    }
                } else {
                    rowNumber = 1;
                }
                if (!isBeyondFrame(rowNumber, spec, timestampType)) {
                    yield null;
                }
                // Inverted frames (hi < lo) cannot be lowered to the native window kernel and do not evaluate
                // arguments on LEGACY either (BaseNullFunction is ZERO_PASS); still fold them while preserving
                // administrativeFact and foldedSubqueries below. Non-inverted frames with observed calls stay intact.
                if (!isInvertedFrame(spec, timestampType) && isObserved(call, spec)) {
                    yield null;
                }
                final ConstantExpression result = planNodes.constants.next();
                yield family == WindowLowering.Family.COUNT ? result.ofLong(0, position) : result.ofNullOfType(call.getDataType(), position);
            }
            // all rows are peers
            case CUME_DIST -> spec.getOrderByColumnIds().size() > 0 || isObserved(call, spec) ? null : planNodes.constants.next().ofDouble(1, position);
            case DENSE_RANK, RANK -> spec.getOrderByColumnIds().size() > 0 || isObserved(call, spec) ? null : planNodes.constants.next().ofLong(1, position);
            case PERCENT_RANK -> spec.getOrderByColumnIds().size() > 0 || isObserved(call, spec) ? null : planNodes.constants.next().ofDouble(0, position);
            case null, default -> null;
        };
        if (constant != null) {
            constant.withAdministrativeFact(firstAdministrative(call, spec));
            collectSubqueries(context.getRewriter(), constant, call, spec);
        }
        return constant;
    }

    /**
     * Makes the first call that orders by the first key of {@code order} alone require its input in that order, as a call
     * that the reduction took it from did. A call that requires an order itself keeps the requirement of the window.
     */
    private void passRequiredOrder(WindowPlan window, WindowSpec order) {
        final ObjList<FunctionExpression> functions = window.getFunctions();
        int index = -1;
        for (int i = 0, n = functions.size(); i < n; i++) {
            if ((functions.getQuick(i).getFunctionFlags() & BoundExpression.ORDERED_INPUT) != 0) {
                return;
            }
            final WindowSpec spec = window.getSpecs().getQuick(i);
            if (index < 0 && spec.getOrderByColumnIds().size() == 1 && isSameFirstKey(spec, order)) {
                index = i;
            }
        }
        if (index >= 0) {
            final FunctionExpression call = functions.getQuick(index);
            functions.setQuick(index, planNodes.functions.next().ofWithFlags(call, call.getFunctionFlags() | BoundExpression.ORDERED_INPUT));
        }
    }

    /**
     * Returns the plan that replaces the window: itself, the projection of its constants above it, or that projection
     * alone when no other call is left.
     */
    private LogicalPlan reduce(WindowPlan window) {
        final ObjList<FunctionExpression> functions = window.getFunctions();
        final ObjList<WindowSpec> specs = window.getSpecs();
        final OutputSchema output = window.getOutput();
        final OutputSchema rows = window.getChild().getOutput();
        final int timestampType = rows.getTimestampIndex() < 0 ? ColumnType.UNDEFINED : rows.getColumnType(rows.getTimestampIndex());
        ProjectPlan project = null;
        // the window of a reduced call that required the order of its input, and whether all such calls required one order
        WindowSpec requiredOrder = null;
        boolean isOneOrder = true;
        for (int i = functions.size() - 1; i >= 0; i--) {
            final FunctionExpression call = functions.getQuick(i);
            final WindowSpec spec = specs.getQuick(i);
            if (spec.isCheckpointed()) {
                continue;
            }
            final ConstantExpression constant = constantOf(call, spec, timestampType);
            if (constant != null) {
                if (project == null) {
                    project = context.firstColumns(window, output.getColumnCount());
                }
                project.getExpressions().setQuick(output.getColumnIndexById(window.getFunctionColumnIds().getQuick(i)), constant);
                functions.remove(i);
                specs.remove(i);
                window.getFunctionColumnIds().removeIndex(i);
            } else if (isOfCurrentRow(call, spec, timestampType) && !hasSpecSideEffectsOrMetadata(spec, context.getRewriter())) {
                // nor does it read the timestamp or the order of the rows any more
                final int flags = call.getFunctionFlags() & ~(BoundExpression.DESIGNATED_TIMESTAMP | BoundExpression.ORDERED_INPUT);
                functions.setQuick(i, planNodes.functions.next().ofWithFlags(call, flags));
                specs.setQuick(i, planNodes.windowSpecs.next().ofCurrentRow(spec));
                if ((call.getFunctionFlags() & BoundExpression.ORDERED_INPUT) != 0) {
                    isOneOrder &= requiredOrder == null || isSameFirstKey(requiredOrder, spec);
                    requiredOrder = spec;
                }
            }
        }
        if (requiredOrder != null && isOneOrder) {
            passRequiredOrder(window, requiredOrder);
        }
        if (project == null) {
            return window;
        }
        if (functions.size() == 0) {
            project.replaceInput(0, window.getChild());
            return project;
        }
        keptIndexes.clear();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (project.getExpressions().getQuick(i) instanceof ColumnExpression) {
                keptIndexes.add(i);
            }
        }
        output.retain(keptIndexes);
        return project;
    }
}
