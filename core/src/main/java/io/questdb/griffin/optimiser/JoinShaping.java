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
import io.questdb.griffin.SqlHints;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.PlanHints;
import io.questdb.griffin.plan.logical.PlanRewriter;
import io.questdb.std.ObjList;

/**
 * Joins the groups of inputs that the hints of a query join on their own, see {@link JoinPlan#getNestedGroups}, each as
 * the right side of one step of the join, see {@link JoinRegrouping}. Join ordering, which checked the hints, put the
 * inputs of each group next to each other. Runs after filter pushdown, which derives and pushes the conditions of a join
 * along its left-deep order.
 */
final class JoinShaping implements OptimiserPass {
    private final OptimiserContext context;
    private final JoinRegrouping regrouping;
    private final PlanRewriter shapes = this::shape;

    JoinShaping(OptimiserContext context, JoinRegrouping regrouping) {
        this.context = context;
        this.regrouping = regrouping;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        final PlanHints hints = context.getPlanHints();
        return hints.isDeclared(SqlHints.LEADING_HINT) || hints.isDeclared(SqlHints.PLACE_GROUP_BY_HINT) ? plan.rewriteBottomUp(shapes) : plan;
    }

    @Override
    public String getName() {
        return "join shape";
    }

    /**
     * Drops the shape the hints give the join, whose rows a sub-query of one group reads from another one.
     */
    private void dropGroups(JoinPlan join, ObjList<JoinInput> groups, int from) {
        for (int i = from, n = groups.size(); i < n; i += 2) {
            final int start = Math.max(join.getOrderedInputs().indexOf(groups.getQuick(i)), 0);
            ignorePlacedGroupBy(join, start, join.getOrderedInputs().indexOf(groups.getQuick(i + 1)), PlanHints.FORBIDDEN);
        }
        context.getPlanHints().ignore(SqlHints.LEADING_HINT, join, PlanHints.FORBIDDEN);
    }

    /**
     * Leaves the steps {@code start} to {@code end}, if a place_group_by hint names them, to the GROUP BY over the join.
     */
    private void ignorePlacedGroupBy(JoinPlan join, int start, int end, String reason) {
        boolean isGroupByPlaced = false;
        for (int i = start; i <= end; i++) {
            final JoinInput step = join.getOrderedInputs().getQuick(i);
            isGroupByPlaced |= step.isGroupByPlaced();
            step.setGroupByPlaced(false);
        }
        if (isGroupByPlaced) {
            context.getPlanHints().ignore(SqlHints.PLACE_GROUP_BY_HINT, join, reason);
        }
    }

    private LogicalPlan shape(LogicalPlan plan) throws SqlException {
        if (!(plan instanceof JoinPlan join) || join.getNestedGroups().size() == 0) {
            return plan;
        }
        final ObjList<JoinInput> groups = join.getNestedGroups();
        for (int i = 0; i < groups.size(); i += 2) {
            final JoinInput first = groups.getQuick(i);
            final JoinInput last = groups.getQuick(i + 1);
            final int start = join.getOrderedInputs().indexOf(first);
            final int end = join.getOrderedInputs().indexOf(last);
            if (start == 0 && end == join.getOrderedInputs().size() - 1) {
                // a rewrite took away the inputs that would join the group
                ignorePlacedGroupBy(join, start, end, PlanHints.EVERY_INPUT);
                continue;
            }
            final JoinInput joined = start > -1 && start < end ? regrouping.nest(join, start, end, true) : null;
            if (joined == null) {
                dropGroups(join, groups, i);
                break;
            }
            for (int k = i + 2, n = groups.size(); k < n; k++) {
                if (groups.getQuick(k) == first || groups.getQuick(k) == last) {
                    groups.setQuick(k, joined);
                }
            }
        }
        groups.clear();
        return join;
    }
}
