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

import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.bind.OuterJoinReduction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.JoinGraph;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.std.ObjList;

/**
 * Reduces the outer inputs of a bound join as {@link FilterPushdown#reduceOuterJoins} reduces the steps of an ordered
 * one, over copies of its inputs in written order, see {@link OuterJoinReduction}. Each conjunct of the join's graph
 * filters the rows after the input whose ON clause states it, a WHERE conjunct those after the last input, and the ON
 * clause of an outer input filters its rows once a filter after it reduces it to INNER.
 */
final class WrittenOrderReduction implements OuterJoinReduction {
    private final OptimiserContext context;
    private final FilterPushdown filterPushdown;
    private final JoinPlan join = JoinPlan.FACTORY.newInstance();
    private final ObjList<JoinInput> steps = new ObjList<>();

    WrittenOrderReduction(OptimiserContext context, FilterPushdown filterPushdown) {
        this.context = context;
        this.filterPushdown = filterPushdown;
    }

    @Override
    public boolean reduce(JoinPlan bound, JoinGraph graph, ObjList<JoinKind> types, SqlExecutionContext executionContext) throws SqlException {
        final ObjList<JoinInput> inputs = bound.getInputs();
        final int last = inputs.size() - 1;
        try {
            for (int i = 0; i <= last; i++) {
                final JoinInput input = inputs.getQuick(i);
                if (i == steps.size()) {
                    steps.add(JoinInput.FACTORY.newInstance());
                }
                final JoinInput step = steps.getQuick(i);
                step.clear();
                if (input.getUnnest() != null) {
                    step.ofUnnest(input.getUnnest(), input.getBindingAlias(), input.getPosition());
                } else {
                    step.of(input.getInput(), input.getJoinType(), input.getBindingAlias(), input.getPosition());
                }
                if (input.getJoinType().isBarrier()) {
                    step.setOnResidual(input.getOnResidual());
                }
                join.addInput(step);
            }
            final ObjList<BoundExpression> residuals = graph.getResiduals();
            for (int r = 0, n = residuals.size(); r < n; r++) {
                int position = 0;
                for (int o = 0, owners = graph.getResidualOwnerCount(r); o < owners && position < last; o++) {
                    final int owner = graph.getResidualOwner(r, o);
                    position = owner < 0 ? last : Math.max(position, owner);
                }
                final BoundExpression residual = residuals.getQuick(r);
                final JoinInput step = steps.getQuick(position);
                step.setPostJoinFilter(context.getRewriter().combineConjunction(residual, step.getPostJoinFilter(), residual.getPosition()));
            }
            context.of(executionContext, context.isTimestampRequired());
            filterPushdown.reduceOuterJoins(join, null);
            boolean isReduced = false;
            for (int i = 0; i <= last; i++) {
                final JoinKind type = inputs.getQuick(i).getJoinType();
                final JoinKind reduced = steps.getQuick(i).getJoinType();
                final JoinKind written = type.isOuter() && !reduced.isOuter() ? JoinKind.INNER : reduced;
                types.add(written);
                isReduced |= written != type;
            }
            return isReduced;
        } finally {
            join.clear();
            for (int i = 0, n = Math.min(last + 1, steps.size()); i < n; i++) {
                steps.getQuick(i).clear();
            }
        }
    }
}
