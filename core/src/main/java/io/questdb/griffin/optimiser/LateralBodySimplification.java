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
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.PlanStage;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.std.ObjList;

/**
 * Simplifies the bodies of LATERAL joins before {@link Decorrelation}, which then maps the outer columns a body reads to
 * columns of the body, or lifts their readers above the join, where it would otherwise join the distinct outer values to
 * the body:
 * <ul>
 * <li>merges the projections that a derived table nests over a table read or a join, and their filters, see
 * {@link ProjectionMerge#mergeNestedProjections};
 * <li>reduces the outer steps of a join whose NULL-extended rows the WHERE clause over the join or a later step of it
 * drops, see {@link FilterPushdown#reduceOuterJoins}: the distinct outer values cross into the inputs of a step that
 * stays RIGHT or FULL, see {@link OuterJoinCarriers}.
 * </ul>
 * {@link ProjectionMerge} and {@link FilterPushdown} run over the whole plan after the decorrelation.
 */
final class LateralBodySimplification implements OptimiserPass {
    private final FilterPushdown filterPushdown;
    private final ProjectionMerge projectionMerge;

    LateralBodySimplification(FilterPushdown filterPushdown, ProjectionMerge projectionMerge) {
        this.filterPushdown = filterPushdown;
        this.projectionMerge = projectionMerge;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        simplify(plan, false, false);
        return plan;
    }

    @Override
    public String getName() {
        return "LATERAL body simplification";
    }

    @Override
    public PlanStage getRequiredStage() {
        return PlanStage.JOINS_ORDERED;
    }

    private static LogicalPlan filteredPlan(FilterPlan filter) {
        LogicalPlan plan = filter.getChild();
        while (plan instanceof FilterPlan || plan instanceof SortPlan || plan instanceof DistinctPlan) {
            plan = plan.inputAt(0);
        }
        return plan;
    }

    /**
     * @param isBody   whether the plan is in the body of a LATERAL join
     * @param isMerged whether the projection above the filters and sorts over the plan merged those beneath it
     */
    private void simplify(LogicalPlan plan, boolean isBody, boolean isMerged) throws SqlException {
        if (plan instanceof JoinPlan join) {
            if (isBody) {
                filterPushdown.reduceOuterJoins(join, null);
            }
            final ObjList<JoinInput> inputs = join.getInputs();
            for (int i = 0, n = inputs.size(); i < n; i++) {
                final JoinInput input = inputs.getQuick(i);
                if (input.getInput() != null) {
                    simplify(input.getInput(), isBody || input.isDependent(), false);
                }
            }
            return;
        }
        if (isBody) {
            if (plan instanceof ProjectPlan project && !isMerged) {
                projectionMerge.mergeNestedProjections(project);
            }
            if (plan instanceof FilterPlan filter && filteredPlan(filter) instanceof JoinPlan join) {
                filterPushdown.reduceOuterJoins(join, filter.getPredicate());
            }
            isMerged = plan instanceof ProjectPlan || isMerged && (plan instanceof FilterPlan || plan instanceof SortPlan);
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            simplify(plan.inputAt(i), isBody, isMerged);
        }
    }
}
