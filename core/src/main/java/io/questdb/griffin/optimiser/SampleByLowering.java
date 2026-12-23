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

import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanRewriter;
import io.questdb.griffin.plan.logical.PlanStage;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.UniqueColumnNames;
import io.questdb.std.ObjList;

/**
 * Picks the operator that computes each SAMPLE BY, which the binder binds as a {@link SampleByPlan} grouped by its
 * bucket, below a sort by the bucket where the query states no order, see {@link SortPlan#isSampleByBucketOrder()}.
 * {@link #isCursor} picks from the facts the binder records. A GROUP BY over the bucket takes the grouping as an
 * {@link AggregatePlan}, which floors the timestamp into the bucket and emits its groups in no order. The SAMPLE BY
 * cursor buckets the rows itself as its input emits them in timestamp order: it groups by the timestamp in place of
 * the bucket and designates it, reads its keys as columns of a projection below it, which a join input always gets,
 * and needs no sort above it. Column pruning drops its bucket key where its query level reads no bucket, see
 * {@link GroupingPlan#isSampleByBucketRead()}.
 */
final class SampleByLowering implements OptimiserPass {
    private final CharacterStore characterStore;
    private final OptimiserContext context;
    private final PlanVisitor limitVisitor = SampleByLowering::keepLimitedCursor;
    private final PlanRewriter lowerer = this::lower;
    private final PlanNodePools planNodes;
    private final UniqueColumnNames takenNames;
    private ProjectPlan targetProject;
    private final ExpressionVisitor columnProjector = this::projectReadColumn;

    SampleByLowering(OptimiserContext context, PlanNodePools planNodes, CharacterStore characterStore, UniqueColumnNames takenNames) {
        this.context = context;
        this.planNodes = planNodes;
        this.characterStore = characterStore;
        this.takenNames = takenNames;
    }

    @Override
    public void clear() {
        targetProject = null;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        plan.walkTopDown(limitVisitor);
        return plan.rewriteBottomUp(lowerer);
    }

    @Override
    public String getName() {
        return "SAMPLE BY lowering";
    }

    @Override
    public PlanStage getRequiredStage() {
        return PlanStage.BOUND;
    }

    /**
     * True when the facts of the SAMPLE BY pick the cursor rather than a GROUP BY over its bucket: where only the
     * cursor computes the clause, see {@link GroupingPlan#isSampleByCursorRequired()}, and over a source other than a
     * table read that does not declare its timestamp, or that the clause bounds or fills, where the input designates
     * the timestamp and the cursor steps through the stride. The cursor keeps the order and the timestamp it publishes
     * to the consumers above it, and streams. Grouping sets group over the bucket, since each set repeats the rows.
     */
    static boolean isCursor(GroupingPlan sampleBy) {
        return !sampleBy.hasGroupingSets() && (sampleBy.isSampleByCursorRequired() || !sampleBy.hasSampleByTableInput()
                && sampleBy.hasSampleByDesignatedInput() && sampleBy.hasSampleBySteppableStride()
                && (!sampleBy.hasSampleByTimestampDeclaration() || sampleBy.hasSampleByRange() || sampleBy.hasSampleByFill()));
    }

    /**
     * Drops the sort by the bucket over the cursor, which emits that order already, and designates the column the
     * sort designated in the sort's input, which delivers the rows in that column's order.
     */
    private static LogicalPlan dropSort(SortPlan sort) {
        final LogicalPlan input = sort.getChild();
        input.getOutput().setTimestampColumnId(sort.getColumnIds().getQuick(0));
        return input;
    }

    /**
     * True when the cursor may read the values of the SAMPLE BY from a symbol index: first() and last() alone, unfilled.
     */
    private static boolean isFirstLast(SampleByPlan sample) {
        final ObjList<FunctionExpression> aggregates = sample.getAggregates();
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            final FunctionFactory.PartialMerge merge = aggregates.getQuick(i).getPartialMerge();
            if (merge != FunctionFactory.PartialMerge.FIRST && merge != FunctionFactory.PartialMerge.LAST) {
                return false;
            }
        }
        return !sample.hasSampleByFill();
    }

    /**
     * True when a GROUP BY over the bucket may emit its first groups before it reads all rows: every aggregate keeps its
     * state in the group's map value and the bucket ascends with the timestamp, which local days need not.
     */
    private static boolean isStreamed(SampleByPlan sample) {
        final ObjList<FunctionExpression> aggregates = sample.getAggregates();
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            if ((aggregates.getQuick(i).getFunctionFlags() & BoundExpression.SELF_CONTAINED_STATE) == 0) {
                return false;
            }
        }
        return LogicalPlans.orderSourceIndex(sample.getChild(), sample.getGroupingExpressions().getQuick(sample.getBucketKeyIndex())) >= 0;
    }

    /**
     * Keeps the cursor for a SAMPLE BY over a sub-query under a LIMIT in the order of the buckets, where the cursor
     * stops at the LIMIT and a GROUP BY would read all rows.
     */
    private static TreeWalk keepLimitedCursor(LogicalPlan plan) {
        if (!(plan instanceof LimitPlan limit)) {
            return TreeWalk.CONTINUE;
        }
        LogicalPlan input = limit.getChild();
        int orderColumnId = -1;
        while (input instanceof ProjectPlan || input instanceof FillPlan || input instanceof SortPlan) {
            if (input instanceof SortPlan sort && !sort.isSampleByBucketOrder()) {
                if (sort.getDirections().getQuick(0) != SortDirection.ASCENDING) {
                    return TreeWalk.CONTINUE;
                }
                orderColumnId = sort.getColumnIds().getQuick(0);
            } else if (input instanceof ProjectPlan project && orderColumnId >= 0) {
                final ColumnExpression column = LogicalPlans.passedColumn(project, orderColumnId);
                if (column == null) {
                    return TreeWalk.CONTINUE;
                }
                orderColumnId = column.getColumnId();
            }
            input = input.inputAt(0);
        }
        if (input instanceof SampleByPlan sample && sample.hasSampleBySubQueryInput() && !isStreamed(sample)
                && (orderColumnId < 0 || orderColumnId == sample.getOutput().getColumnId(sample.getBucketKeyIndex()))) {
            sample.setSampleByTableInput(false);
        }
        return TreeWalk.CONTINUE;
    }

    /**
     * The grouping a sort by the SAMPLE BY bucket orders, under the projection and the fill between them.
     */
    private static LogicalPlan sampledGrouping(SortPlan sort) {
        LogicalPlan plan = sort.getChild();
        while (plan instanceof ProjectPlan || plan instanceof FillPlan) {
            plan = plan.inputAt(0);
        }
        return plan;
    }

    private LogicalPlan lower(LogicalPlan plan) {
        return switch (plan) {
            case SampleByPlan sample -> {
                if (sample.hasSampleBySubQueryInput() && isFirstLast(sample)) {
                    sample.setSampleByTableInput(false);
                }
                yield isCursor(sample) ? lowerToCursor(sample) : lowerToAggregate(sample);
            }
            case SortPlan sort when sort.isSampleByBucketOrder() && sampledGrouping(sort) instanceof SampleByPlan ->
                    dropSort(sort);
            default -> plan;
        };
    }

    private AggregatePlan lowerToAggregate(SampleByPlan sample) {
        final AggregatePlan aggregate = planNodes.aggregates.next().of(sample.getChild(), sample.getPosition());
        aggregate.copyGroupingFrom(sample);
        aggregate.getOutput().copyFrom(sample.getOutput());
        return aggregate;
    }

    private SampleByPlan lowerToCursor(SampleByPlan sample) {
        final int bucketKeyIndex = sample.getBucketKeyIndex();
        assert bucketKeyIndex >= 0 : "the binder groups every SAMPLE BY by its bucket, which column pruning drops only after lowering";
        final ObjList<BoundExpression> keys = sample.getGroupingExpressions();
        final BoundExpression bucket = keys.getQuick(bucketKeyIndex);
        if (!(bucket instanceof ColumnExpression)) {
            keys.setQuick(bucketKeyIndex, context.column(sample.getTimestampColumnId(), bucket.getDataType(), bucket.getPosition()));
        }
        sample.getOutput().setTimestampIndex(bucketKeyIndex);
        projectKeys(sample);
        return sample;
    }

    /**
     * Gives the cursor a projection of its input that computes each key the cursor does not read as a column of its
     * input and passes the columns the cursor reads: the keys, of which the bucket only where the query reads it, see
     * {@link GroupingPlan#isSampleByBucketRead()}, the aggregates' arguments, then the timestamp it buckets. The cursor
     * reads the computed keys as columns of the projection. A join input gets the projection even where every key is a
     * column.
     */
    private void projectKeys(SampleByPlan sample) {
        final ObjList<BoundExpression> keys = sample.getGroupingExpressions();
        boolean hasComputedKey = sample.isJoinInput();
        for (int i = 0, n = keys.size(); i < n && !hasComputedKey; i++) {
            hasComputedKey = !(keys.getQuick(i) instanceof ColumnExpression column) || !column.isDirectReference();
        }
        if (!hasComputedKey) {
            return;
        }
        final ProjectPlan project = planNodes.projects.next().of(sample.getChild(), sample.getPosition());
        final OutputSchema input = project.getChild().getOutput();
        final OutputSchema output = project.getOutput();
        takenNames.clear();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final BoundExpression key = keys.getQuick(i);
            if (i == sample.getBucketKeyIndex() && !sample.isSampleByBucketRead()) {
                continue;
            }
            if (key instanceof ColumnExpression column && column.isDirectReference()) {
                projectReads(key, project);
                continue;
            }
            final int columnId = planNodes.nextColumnId();
            final CharSequence name = takenNames.take(sample.getOutput().getColumnName(i), characterStore);
            project.getExpressions().add(key);
            if (key instanceof ColumnExpression column) {
                final int index = input.getColumnIndexById(column.getColumnId());
                assert key.getDataType() == input.getColumnType(index) : "cast column expression changes type";
                output.addColumnAs(input, index, columnId, name, false);
            } else {
                output.add(columnId, name, key.getDataType(), false);
            }
            keys.setQuick(i, planNodes.columns.next().of(columnId, key.getDataType(), key.getPosition(), false));
        }
        final ObjList<FunctionExpression> aggregates = sample.getAggregates();
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            projectReads(aggregates.getQuick(i), project);
        }
        final int timestampId = sample.getTimestampColumnId();
        projectReads(context.column(input, timestampId, sample.getPosition()), project);
        sample.replaceInput(0, project);
    }

    /**
     * Passes each column of the input the expression reads through the projection, once, under its name, and
     * designates the input's timestamp.
     */
    private void projectReads(BoundExpression expression, ProjectPlan project) {
        targetProject = project;
        try {
            expression.walk(columnProjector);
        } finally {
            targetProject = null;
        }
    }

    private TreeWalk projectReadColumn(BoundExpression expression) {
        if (expression instanceof ColumnExpression column) {
            final OutputSchema output = targetProject.getOutput();
            if (output.getColumnIndexById(column.getColumnId()) < 0) {
                final OutputSchema input = targetProject.getChild().getOutput();
                final int index = input.getColumnIndexById(column.getColumnId());
                targetProject.getExpressions().add(column);
                output.addColumnAs(input, index, column.getColumnId(), takenNames.take(input.getColumnName(index), characterStore),
                        input.isVisible(index), input.getColumnQualifier(index));
                if (index == input.getTimestampIndex()) {
                    output.setTimestampIndex(output.getColumnCount() - 1);
                }
            }
        }
        return TreeWalk.CONTINUE;
    }
}
