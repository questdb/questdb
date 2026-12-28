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
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.std.BoolList;
import io.questdb.std.IntHashSet;

/**
 * Replaces each source read of a decorrelated plan, see {@link SourceReadPlan}, whose source serves it no shared
 * cursor, see {@link LogicalPlans#sharedReadTarget}, and which the generator would build again for it, see
 * {@link SourceReadPlan.Shape#REREADABLE}, with a projection of the read's columns from a copy of the source, which the
 * later passes plan like any other plan: a filter the domain's GROUP BY runs, an index that yields the distinct keys.
 * It runs after filter placement, so the copy holds the filters placement moved into the source, and places the filter
 * placement left over a read into the copy, see {@link FilterPushdown#pushIntoInput}. It decides every read
 * before it replaces any: a read whose source holds a source read stays, since a copy of a source copies the copies in
 * it, which would double the plan at each nested LATERAL join, unless no copy of the source's rows can hold a column
 * the query reads, see {@link SourceReadPlan.Shape#UNREADABLE}: the generator could neither build the source again for
 * the read nor share a copy of its rows, so the read takes a copy of the source's plan.
 */
final class SourceReadInlining implements OptimiserPass {
    private final ColumnReads columnReads;
    private final OptimiserContext context;
    private final LogicalPlanCopier copier;
    private final FilterPushdown filterPushdown;
    private final BoolList inlinedReads = new BoolList();
    private final PlanNodePools planNodes;
    private final IntHashSet queryReadColumnIds = new IntHashSet();
    private final IntHashSet readColumnIds = new IntHashSet();
    private ProjectPlan lastInlined;
    private int readIndex;

    SourceReadInlining(
            OptimiserContext context,
            PlanNodePools planNodes,
            LogicalPlanCopier copier,
            ColumnReads columnReads,
            FilterPushdown filterPushdown
    ) {
        this.context = context;
        this.planNodes = planNodes;
        this.copier = copier;
        this.columnReads = columnReads;
        this.filterPushdown = filterPushdown;
    }

    /**
     * Whether the plan only filters, projects and appends the rows of its leaves, so that reading them again costs less
     * than keeping them.
     */
    private static boolean isStreamed(LogicalPlan plan) {
        final int inputCount = plan.inputCount();
        if (inputCount > 0 && !(plan instanceof FilterPlan) && !(plan instanceof ProjectPlan)
                && !(plan instanceof SetOperationPlan operation && operation.getOperation() == SetOperationKind.UNION_ALL)) {
            return false;
        }
        for (int i = 0; i < inputCount; i++) {
            if (!isStreamed(plan.inputAt(i))) {
                return false;
            }
        }
        return true;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        if (!context.hasSharedSources()) {
            return plan;
        }
        inlinedReads.clear();
        columnReads.ofPlan(plan, queryReadColumnIds);
        decideReads(plan);
        readIndex = 0;
        inlineReads(plan);
        return plan;
    }

    @Override
    public void clear() {
        copier.clear();
        inlinedReads.clear();
        queryReadColumnIds.clear();
        if (readColumnIds.size() > 0) {
            readColumnIds.clear();
        }
        lastInlined = null;
        readIndex = 0;
    }

    @Override
    public String getName() {
        return "source read inlining";
    }

    /**
     * Records, for each source read under the plan, in the order {@link #inlineReads} meets them, whether it replaces
     * the read, see {@link #isInlinable}.
     */
    private void decideReads(LogicalPlan plan) {
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            final LogicalPlan input = plan.inputAt(i);
            if (input instanceof SourceReadPlan read) {
                inlinedReads.add(isInlinable(read));
            } else {
                decideReads(input);
            }
        }
    }

    /**
     * A projection of the source read's columns from a copy of its source, under the read's own column ids.
     */
    private ProjectPlan inline(SourceReadPlan read) throws SqlException {
        final OutputSchema sourceOutput = read.getSource().getInput().getOutput();
        final LogicalPlan copy = copier.copy(read.getSource().getInput(), read.getPosition());
        final ProjectPlan project = planNodes.projects.next().of(copy, read.getPosition());
        final OutputSchema output = read.getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final int index = sourceOutput.getColumnIndexById(read.getTargetColumnIds().getQuick(i));
            final int type = output.getColumnType(i);
            project.getExpressions().add(context.column(copy.getOutput().getColumnId(index), type, read.getPosition()));
            project.getOutput().addColumnAs(copy.getOutput(), index, output.getColumnId(i), output.getColumnName(i), output.isVisible(i));
            if (index == copy.getOutput().getTimestampIndex()) {
                project.getOutput().setTimestampIndex(i);
            }
        }
        lastInlined = project;
        return project;
    }

    /**
     * Replaces the source reads under the plan that {@link #decideReads} chose, and places a filter over a replaced
     * read into the copy that replaces it.
     */
    private void inlineReads(LogicalPlan plan) throws SqlException {
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            final LogicalPlan input = plan.inputAt(i);
            if (input instanceof SourceReadPlan read) {
                if (inlinedReads.get(readIndex++)) {
                    plan.replaceInput(i, inline(read));
                }
                continue;
            }
            inlineReads(input);
            if (input instanceof FilterPlan filter && filter.getChild() == lastInlined) {
                // the copy may hold the same condition already, whose constants a pushed one would share
                filter.of(lastInlined, context.getRewriter().copy(filter.getPredicate()), filter.getPosition());
                plan.replaceInput(i, filterPushdown.pushIntoInput(filter));
            }
        }
    }

    /**
     * Whether no GROUP BY of the read's source may serve the read a shared cursor, see
     * {@link LogicalPlans#sharedReadTarget} and {@link PlanToFactoryRules#mayServeSharedCursors}, and the generator
     * would build the source again for the read, see {@link SourceReadPlan.Shape#REREADABLE}, or could neither build it
     * again nor copy its rows, judged by the columns the query reads, see {@link SourceReadPlan.Shape#UNREADABLE}. The
     * batch engine shares the rows of any source, so there the read keeps every source but one it streams, see
     * {@link #isStreamed}.
     */
    private boolean isInlinable(SourceReadPlan read) {
        final LogicalPlan source = read.getTarget();
        final AggregatePlan target = LogicalPlans.sharedReadTarget(source);
        if (target != null && PlanToFactoryRules.mayServeSharedCursors(target)) {
            return false;
        }
        columnReads.ofSourceRead(read, readColumnIds);
        final SourceReadPlan.Shape shape = PlanToFactoryRules.sourceReadShape(source, context.isParallelGroupByEnabled(), readColumnIds, queryReadColumnIds);
        return shape == SourceReadPlan.Shape.UNREADABLE
                || shape == SourceReadPlan.Shape.REREADABLE && (!context.isBatch() || source.isNotMaterialized() || !source.isMaterialized() && isStreamed(source));
    }
}
