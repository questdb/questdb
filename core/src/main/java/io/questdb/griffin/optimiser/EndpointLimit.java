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

import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.engine.functions.groupby.FirstAggregate;
import io.questdb.griffin.engine.functions.groupby.LastAggregate;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BottomUpPlanVisitor;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;

/**
 * Feeds an aggregate without keys whose values all come from one row of its input only that row:
 * <ul>
 *     <li>a {@link LogicalPlans#isTimestampEndpoint(AggregatePlan) timestamp endpoint}, such as {@code max(ts)}, the first
 *     row in the endpoint's timestamp order;</li>
 *     <li>in the batch engine, calls of first() alone, whatever they compute, the first row of a table, a sort or a
 *     function's rows, and calls of last() alone the last row of a table or a sort. So neither reads the rest of a table,
 *     a sort keeps one row, and a value that fails in a row they do not report does not fail the query.</li>
 * </ul>
 * The aggregate stays in place, so an empty input still yields its single NULL row.
 */
final class EndpointLimit implements OptimiserPass {
    private final ObjectPool<ConstantExpression> constants;
    private final OptimiserContext context;
    private final ObjectPool<LimitPlan> limits;
    private final BottomUpPlanVisitor endpointInputs = this::limitEndpointInput;

    EndpointLimit(OptimiserContext context, ObjectPool<ConstantExpression> constants, ObjectPool<LimitPlan> limits) {
        this.context = context;
        this.constants = constants;
        this.limits = limits;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) {
        limitEndpointInputs(plan);
        return plan;
    }

    @Override
    public String getName() {
        return "endpoint limit";
    }

    /**
     * The row that every aggregate of {@code calls} reports a value of, which first() or last() computes, or NONE. A
     * volatile argument, such as a random number, is computed for each row, as each call may change what the next returns.
     */
    private static FunctionFactory.EndpointRow endpointRow(ObjList<FunctionExpression> calls) {
        FunctionFactory.EndpointRow row = FunctionFactory.EndpointRow.NONE;
        for (int i = 0, n = calls.size(); i < n; i++) {
            final FunctionExpression call = calls.getQuick(i);
            final FunctionFactory function = call.getOverload().getImplementation();
            if (!(function instanceof FirstAggregate || function instanceof LastAggregate) || call.isVolatile()
                    || i > 0 && call.getEndpointRow() != row) {
                return FunctionFactory.EndpointRow.NONE;
            }
            row = call.getEndpointRow();
        }
        return row;
    }

    private boolean limitEndpointInput(LogicalPlan plan) {
        if (!(plan instanceof AggregatePlan aggregate)) {
            return true;
        }
        if (LogicalPlans.isTimestampEndpoint(aggregate)) {
            limitInput(aggregate);
        } else if (context.isBatch() && aggregate.isSingleGroup()) {
            final LogicalPlan source = LogicalPlans.skipProjectsAndFilters(aggregate.getChild());
            final boolean isTableOrSort = source instanceof ScanPlan || source instanceof SortPlan;
            switch (endpointRow(aggregate.getAggregates())) {
                case FIRST -> {
                    if (isTableOrSort || source instanceof FunctionSourcePlan) {
                        limitInput(aggregate, aggregate.getChild(), 1);
                    }
                }
                case LAST -> {
                    if (isTableOrSort) {
                        limitInput(aggregate, aggregate.getChild(), -1);
                    }
                }
                case NONE -> {
                }
            }
        }
        return true;
    }

    private void limitEndpointInputs(LogicalPlan plan) {
        plan.walkBottomUp(endpointInputs);
    }

    private void limitInput(AggregatePlan aggregate) {
        final FunctionExpression call = aggregate.getAggregates().getQuick(0);
        LogicalPlan input = aggregate.getChild();
        if (LogicalPlans.isTimestampEndpointBackward(call)) {
            input = context.sorted(input, input.getOutput().getTimestampColumnId(), SortDirection.DESCENDING, call.getPosition());
        }
        limitInput(aggregate, input, 1);
    }

    /**
     * The aggregate reads {@code count} rows of {@code input}, from its end where the count is negative.
     */
    private void limitInput(AggregatePlan aggregate, LogicalPlan input, int count) {
        final int position = aggregate.getAggregates().getQuick(0).getPosition();
        final LimitPlan limit = limits.next().of(input, constants.next().ofInt(count, position), null, position);
        limit.deriveOutput();
        aggregate.replaceInput(0, limit);
    }
}
