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
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanRewriter;
import io.questdb.griffin.plan.logical.PlanStage;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.UniqueColumnNames;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.millitime.Dates;

/**
 * Picks the operator that computes each SAMPLE BY, which the binder binds as a {@link SampleByPlan} grouped by its
 * bucket, below a sort by the bucket where the query states no order, see {@link SortPlan#isSampleByBucketOrder()}.
 * {@link #isCursor} picks from the facts the binder records. A GROUP BY over the bucket takes the grouping as an
 * {@link AggregatePlan}, which floors the timestamp into the bucket and emits its groups in no order. The SAMPLE BY
 * cursor buckets the rows itself as its input emits them in timestamp order: it groups by the timestamp in place of
 * the bucket and designates it, reads its keys as columns of a projection below it, which a join input always gets,
 * and needs no sort above it, unless the sort is by a value that does not keep the order of the bucket, see
 * {@link #isBucketOrder}. Column pruning drops its bucket key where its query level reads no bucket, see
 * {@link GroupingPlan#isSampleByBucketRead()}.
 */
final class SampleByLowering implements OptimiserPass {
    private final CharacterStore characterStore;
    private final OptimiserContext context;
    private final PlanRewriter lowerer = this::lower;
    private final PlanNodePools planNodes;
    private final UniqueColumnNames takenNames;
    private boolean hasMutated;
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
        hasMutated = false;
        return plan.rewriteBottomUp(lowerer);
    }

    boolean hasMutated() {
        return hasMutated;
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
     * to the consumers above it, and streams. Grouping sets group over the bucket, since each set repeats the rows, and
     * so does a SAMPLE BY whose rows have no order that its engine relies on, see
     * {@link GroupingPlan#isSampleByOrderDeclared()}.
     */
    static boolean isCursor(GroupingPlan sampleBy) {
        return !sampleBy.hasGroupingSets() && (sampleBy.isSampleByCursorRequired() || !sampleBy.isSampleByOrderDeclared() && !sampleBy.hasSampleByTableInput()
                && sampleBy.hasSampleByDesignatedInput() && sampleBy.hasSampleBySteppableStride()
                && (!sampleBy.hasSampleByTimestampDeclaration() || sampleBy.hasSampleByRange() || sampleBy.hasSampleByFill()));
    }

    /**
     * Drops the sort by the bucket over the cursor, which emits that order already, and designates the column the
     * sort designated in the sort's input, which delivers the rows in that column's order.
     */
    private LogicalPlan dropSort(SortPlan sort) {
        hasMutated = true;
        final LogicalPlan input = sort.getChild();
        input.getOutput().setTimestampColumnId(sort.getColumnIds().getQuick(0));
        input.copyMaterializationFrom(sort);
        context.getPlanHints().copyTarget(sort, input);
        return input;
    }

    /**
     * True when the order of the bucket, in which the SAMPLE BY cursor below {@code sort} emits its rows, is the order
     * {@code sort} asks for: the projections, the fill and the HAVING filter between them pass the bucket on, or a
     * value that keeps its order. Local time does not, which repeats an hour when the clocks go back.
     */
    private static boolean isBucketOrder(SortPlan sort) {
        int columnId = sort.getColumnIds().getQuick(0);
        LogicalPlan plan = sort.getChild();
        while (plan instanceof ProjectPlan || plan instanceof FillPlan || plan instanceof FilterPlan) {
            if (plan instanceof ProjectPlan project) {
                columnId = LogicalPlans.requestedSourceColumnId(project, columnId);
            }
            plan = plan.inputAt(0);
        }
        return plan instanceof SampleByPlan sample && columnId == sample.getOutput().getTimestampColumnId();
    }

    /**
     * True when the SAMPLE BY states a non-zero or runtime offset. A non-zero offset turns
     * {@code timestamp_floor_utc} into a floor from that origin, which clamps every timestamp before
     * the offset (including pre-1970 timestamps in sub-queries) into a single bucket instead of
     * stepping backward on the calendar grid as the SAMPLE BY cursor does.
     */
    private static boolean hasNonZeroOffset(SampleByPlan sample) {
        final BoundExpression offset = sample.getOffset();
        if (offset == null) {
            return false;
        }
        if (!(offset instanceof ConstantExpression constant)) {
            return true;
        }
        final CharSequence value = constant.getStrValue();
        if (value == null) {
            return false;
        }
        final long parsed = Dates.parseOffset(value);
        return parsed == Numbers.LONG_NULL || Numbers.decodeLowInt(parsed) != 0;
    }

    private LogicalPlan lower(LogicalPlan plan) {
        if (context.isBatch() && plan instanceof GroupingPlan grouping && grouping.isSampleBy()) {
            grouping.setSampleByOrderDeclared(
                    !(grouping instanceof SampleByPlan sample && hasNonZeroOffset(sample))
                            && TimeOrder.isDeclared(grouping.getChild())
            );
        }
        return switch (plan) {
            case SampleByPlan sample -> isCursor(sample) ? lowerToCursor(sample) : lowerToAggregate(sample);
            case SortPlan sort when sort.isSampleByBucketOrder() && isBucketOrder(sort) -> dropSort(sort);
            default -> plan;
        };
    }

    private AggregatePlan lowerToAggregate(SampleByPlan sample) {
        hasMutated = true;
        final AggregatePlan aggregate = planNodes.aggregates.next().of(sample.getChild(), sample.getPosition());
        aggregate.copyGroupingFrom(sample);
        aggregate.getOutput().copyFrom(sample.getOutput());
        aggregate.copyMaterializationFrom(sample);
        context.getPlanHints().copyTarget(sample, aggregate);
        return aggregate;
    }

    private SampleByPlan lowerToCursor(SampleByPlan sample) {
        hasMutated = true;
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
            }
        }
        return TreeWalk.CONTINUE;
    }
}
