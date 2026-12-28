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
import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.FilteredAggregateFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.SqlHints;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.PlanHints;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanRewriter;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.UniqueColumnNames;
import io.questdb.std.IntHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import org.jetbrains.annotations.Nullable;

/**
 * Follows the place_group_by hint: aggregates the rows of the join input that holds the tables the hint names before
 * the join reads them, one row per value of the columns that anything above the input reads, and the GROUP BY above the
 * join merges these partial values, see {@link FunctionFactory.PartialMerge}. All rows of a partial group join the same
 * rows, since the joins read them through those columns alone, so a merged value counts each of them as often as the
 * join pairs it, whether or not the keys of the joins are unique:
 * <ul>
 * <li>a sum or a count over the input is the sum of the partial values, a count(*) that of the partial row counts, and
 * an average the sum of the partial sums over that of the partial counts;</li>
 * <li>min() and max(), which read a repeated value once, merge their partial values, and read the columns of any other
 * input as they are.</li>
 * </ul>
 * A row that an outer join NULL-extends holds NULL for every partial value, which the merge skips as the aggregate
 * skips the NULL of its argument; it counts as the one row that it is in a count(*).
 * <p>
 * The partial GROUP BY pays off where its groups have many rows each, which takes statistics to tell, so the hint alone
 * asks for it.
 * <p>
 * Runs after filter pushdown, so the partial groups hold no column that only a condition on the input reads, and after
 * {@link JoinShaping}, which joins the tables that the hint names into one input.
 */
final class PartialAggregation implements OptimiserPass {
    private static final int MAX_CACHED_FILTERED_DESCRIPTORS = 64;
    private static final String CONSTANT_KEY = "the joins and the GROUP BY read no column of its tables";
    private static final String FALLIBLE_AGGREGATE = "an aggregate may fail on rows that the joins drop";
    private static final String NO_GROUP_BY = "no GROUP BY reads the rows of the join directly";
    private static final String NULL_EXTENDED_VALUE = "an aggregate has a value over the NULLs of an outer join";
    private static final String OTHER_TABLE = "an aggregate reads a table that it does not name";
    private static final String SAMPLE_BY = "a SAMPLE BY merges no partial aggregates";
    private static final String SHARED_ROWS = "a sub-query reads the rows of its tables";
    private static final String UNGROUPED_TYPE = "the joins read a column of its tables that no GROUP BY keys on";
    private static final String UNSPLIT_AGGREGATE = "an aggregate does not split in two";
    private final CharacterStore characterStore;
    private final OptimiserContext context;
    private final ObjObjHashMap<FunctionFactoryDescriptor, FunctionFactoryDescriptor> filteredDescriptors = new ObjObjHashMap<>();
    private final PlanRewriter groupings = this::place;
    /**
     * Per aggregate of the GROUP BY, the aggregate that merges the partial counts of an average, null for any other.
     */
    private final ObjList<FunctionExpression> mergedCounts = new ObjList<>();
    /**
     * Per aggregate of the GROUP BY, the aggregate that merges its partial values, null for one that stays as it is.
     */
    private final ObjList<FunctionExpression> merges = new ObjList<>();
    private final NullRowEvaluator nullRowEvaluator;
    private final ObjList<FunctionExpression> partials = new ObjList<>();
    /**
     * The columns that the partial aggregation adds to its keys, in the order of {@link #partials}.
     */
    private final OutputSchema partialOutput = new OutputSchema();
    /**
     * The plans from the input of the GROUP BY down to the join that reads the input to aggregate.
     */
    private final ObjList<LogicalPlan> path = new ObjList<>();
    /**
     * Per plan of {@link #path}, the step of a join that leads to the input to aggregate, null for any other plan.
     */
    private final ObjList<JoinInput> pathSteps = new ObjList<>();
    private final PlanNodePools planNodes;
    /**
     * The columns that something above the input to aggregate reads.
     */
    private final IntHashSet readColumnIds = new IntHashSet();
    private final ExpressionVisitor columnReads = expression -> {
        if (expression instanceof ColumnExpression column) {
            readColumnIds.add(column.getColumnId());
        }
        return TreeWalk.CONTINUE;
    };
    private final PlanExpressionVisitor planReads = new PlanExpressionVisitor() {
        @Override
        public int visitColumnId(int columnId, int position) {
            readColumnIds.add(columnId);
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            isStable &= SqlExecutionRequirements.isMovable(expression);
            expression.walk(columnReads);
            return expression;
        }
    };
    private final UniqueColumnNames takenNames;
    private boolean isNullExtended;
    /**
     * Whether every expression that {@link #planReads} visited has one value for a row, however often it evaluates.
     */
    private boolean isStable;
    private JoinInput placed;
    private final PlanVisitor sharedReads = plan ->
            plan instanceof SourceReadPlan read && pathSteps.indexOf(read.getSource()) > -1 ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private final PlanVisitor unplaced = this::ignoreUnplaced;

    PartialAggregation(
            OptimiserContext context,
            PlanNodePools planNodes,
            NullRowEvaluator nullRowEvaluator,
            CharacterStore characterStore,
            UniqueColumnNames takenNames
    ) {
        this.context = context;
        this.planNodes = planNodes;
        this.nullRowEvaluator = nullRowEvaluator;
        this.characterStore = characterStore;
        this.takenNames = takenNames;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        if (!context.getPlanHints().isDeclared(SqlHints.PLACE_GROUP_BY_HINT)) {
            return plan;
        }
        try {
            final LogicalPlan rewritten = plan.rewriteBottomUp(groupings);
            rewritten.walkTopDown(unplaced);
            return rewritten;
        } finally {
            clear();
        }
    }

    @Override
    public void clear() {
        mergedCounts.clear();
        merges.clear();
        partialOutput.clear();
        partials.clear();
        path.clear();
        pathSteps.clear();
        readColumnIds.clear();
        placed = null;
    }

    @Override
    public String getName() {
        return "partial aggregation";
    }

    /**
     * Whether the join may NULL-extend the rows of the step.
     */
    private static boolean isNullExtended(JoinPlan join, JoinInput step) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        return !LogicalPlans.canPushJoinFilter(steps, steps.indexOf(step), steps.size() - 1);
    }

    private void addColumnReads(FunctionExpression call, int from) {
        for (int i = from, n = call.getArgumentCount(); i < n; i++) {
            call.argumentAt(i).walk(columnReads);
        }
    }

    /**
     * The column that holds the partial value, which an equal partial aggregate already computes or a new one does.
     */
    private ColumnExpression addPartial(FunctionExpression partial) {
        int index = 0;
        final int count = partials.size();
        while (index < count && !LogicalPlans.isSameExpression(partials.getQuick(index), partial)) {
            index++;
        }
        if (index == count) {
            partials.add(partial);
            partialOutput.addFunctionColumn(context.newColumnId(), partial.getName(), partial, false);
        }
        return context.columnAt(partialOutput, index, partial.getPosition());
    }

    /**
     * Aggregates the rows of the input and gives each plan above it the columns that hold the partial values in place
     * of those that only the partial aggregation reads.
     */
    private void aggregateInput() {
        final LogicalPlan input = placed.getInput();
        final OutputSchema inputOutput = input.getOutput();
        final int position = placed.getPosition();
        final AggregatePlan partial = planNodes.aggregates.next().of(input, position);
        partial.setExplicitGrouping(true);
        final OutputSchema output = partial.getOutput();
        for (int i = 0, n = inputOutput.getColumnCount(); i < n; i++) {
            if (readColumnIds.contains(inputOutput.getColumnId(i))) {
                partial.getGroupingExpressions().add(context.columnAt(inputOutput, i, position));
                output.addColumnFrom(inputOutput, i);
                if (input instanceof JoinPlan) {
                    // several inputs of the join may have a column of that name
                    output.setColumnName(output.getColumnCount() - 1, context.joinedName(inputOutput, inputOutput.getColumnId(i)), null);
                }
            }
        }
        takenNames.of(output);
        for (int i = 0, n = partials.size(); i < n; i++) {
            partialOutput.setColumnName(i, takenNames.take(partialOutput.getColumnName(i), characterStore), null);
            partial.getAggregates().add(partials.getQuick(i));
            output.addColumnFrom(partialOutput, i);
        }
        placed.setInput(partial);
        placed.setGroupByPlaced(false);
        for (int i = path.size() - 1; i > -1; i--) {
            realign(path.getQuick(i));
        }
    }

    private BoundExpression castTo(BoundExpression value, int type, OutputSchema input) throws SqlException {
        final int position = value.getPosition();
        return value.getDataType() == type ? value : context.bindCast(value, type, position, input);
    }

    /**
     * The aggregate under the FILTER predicates that {@code call} holds after the first {@code argumentCount} arguments.
     */
    private FunctionExpression filtered(FunctionExpression aggregate, FunctionExpression call, int argumentCount) throws SqlException {
        FunctionExpression filtered = aggregate;
        for (int i = argumentCount, n = call.getArgumentCount(); i < n; i++) {
            filtered = planNodes.functions.next().ofFiltered(filtered, filteredDescriptor(filtered.getOverload()),
                    context.getRewriter().copy(call.argumentAt(i)));
        }
        return filtered;
    }

    private FunctionFactoryDescriptor filteredDescriptor(FunctionFactoryDescriptor base) throws SqlException {
        FunctionFactoryDescriptor descriptor = filteredDescriptors.get(base);
        if (descriptor == null) {
            descriptor = new FunctionFactoryDescriptor(new FilteredAggregateFactory(base));
            if (filteredDescriptors.size() < MAX_CACHED_FILTERED_DESCRIPTORS) {
                filteredDescriptors.put(base, descriptor);
            }
        }
        return descriptor;
    }

    /**
     * Finds the join input to aggregate under the plan, past projections, filters and joins, and collects the way to it
     * into {@link #path}.
     */
    private boolean findPlaced(LogicalPlan plan) {
        final int depth = path.size();
        path.add(plan);
        pathSteps.add(null);
        switch (plan) {
            case ProjectPlan project when !project.hasTimestampDeclaration() -> {
                if (findPlaced(project.getChild())) {
                    return true;
                }
            }
            case FilterPlan filter -> {
                if (findPlaced(filter.getChild())) {
                    return true;
                }
            }
            case JoinPlan join -> {
                final ObjList<JoinInput> steps = join.getOrderedInputs();
                for (int i = 0, n = steps.size(); i < n; i++) {
                    final JoinInput step = steps.getQuick(i);
                    pathSteps.setQuick(depth, step);
                    if (step.isGroupByPlaced()) {
                        placed = step;
                        return true;
                    }
                    if (step.getInput() != null && !step.getJoinType().isFiltering() && findPlaced(step.getInput())) {
                        return true;
                    }
                }
            }
            default -> {
            }
        }
        path.setQuick(depth, null);
        path.setPos(depth);
        pathSteps.setQuick(depth, null);
        pathSteps.setPos(depth);
        return false;
    }

    private void ignore(JoinPlan join, JoinInput step, String reason) {
        step.setGroupByPlaced(false);
        context.getPlanHints().ignore(SqlHints.PLACE_GROUP_BY_HINT, join, reason);
    }

    private TreeWalk ignoreUnplaced(LogicalPlan plan) {
        if (plan instanceof JoinPlan join) {
            final ObjList<JoinInput> steps = join.getOrderedInputs();
            for (int i = 0, n = steps.size(); i < n; i++) {
                if (steps.getQuick(i).isGroupByPlaced()) {
                    ignore(join, steps.getQuick(i), NO_GROUP_BY);
                }
            }
        }
        return TreeWalk.CONTINUE;
    }

    /**
     * The aggregate as the input to aggregate computes it, over the columns of that input: it reads the projections on
     * the way through. Null when a column it reads does not come from the input alone, when a projection column reads
     * another one of its projection, or when it has a value over the row that an outer join on the way NULL-extends.
     * {@code argumentCount} is the number of its arguments before its FILTER predicates.
     */
    private @Nullable FunctionExpression lower(FunctionExpression call, int argumentCount) {
        FunctionExpression lowered = call;
        for (int i = 0, n = path.size(); i < n; i++) {
            if (path.getQuick(i) instanceof ProjectPlan project) {
                lowered = (FunctionExpression) context.getRewriter().substituteProjection(lowered, project);
                if (!LogicalPlans.readsOnly(lowered, project.getChild().getOutput())) {
                    return null;
                }
            } else if (path.getQuick(i) instanceof JoinPlan join && argumentCount > 0 && isNullExtended(join, pathSteps.getQuick(i))
                    && nullRowEvaluator.nullRowValue(lowered.argumentAt(0)) != NullValue.NULL) {
                return null;
            }
        }
        return LogicalPlans.readsOnly(lowered, placed.getInput().getOutput()) ? lowered : null;
    }

    /**
     * Whether the columns of the input to aggregate that something above it reads can key a GROUP BY.
     */
    private @Nullable String keyReason() {
        final OutputSchema output = placed.getInput().getOutput();
        boolean isKeyed = false;
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (readColumnIds.contains(output.getColumnId(i))) {
                final int type = output.getColumnType(i);
                if (ColumnType.isBinary(type) || ColumnType.isArray(type) || !ColumnType.isPersisted(type)) {
                    return UNGROUPED_TYPE;
                }
                isKeyed = true;
            }
        }
        // a partial aggregation without keys has a row over no rows, which the join would read
        return isKeyed ? null : CONSTANT_KEY;
    }

    /**
     * Why no partial aggregate over the input computes the aggregate, for which {@link #lower} found none.
     */
    private String lowerReason(FunctionExpression aggregate) {
        return isNullExtended && lower(aggregate, 0) != null ? NULL_EXTENDED_VALUE : OTHER_TABLE;
    }

    /**
     * Has the GROUP BY merge the partial values, and returns the plan that computes its columns from the merged ones:
     * the GROUP BY itself, or a projection over it where a column is not one merged value.
     */
    private LogicalPlan merge(AggregatePlan aggregate) throws SqlException {
        final ObjList<FunctionExpression> aggregates = aggregate.getAggregates();
        final OutputSchema output = aggregate.getOutput();
        final int keyCount = aggregate.getGroupingExpressions().size();
        final int position = aggregate.getPosition();
        final int count = aggregates.size();
        // a count over no partial value is a count over no row
        final boolean hasEmptyMerge = keyCount == 0 || aggregate.hasGroupingSets() || isNullExtended;
        ProjectPlan project = null;
        for (int i = 0; i < count; i++) {
            final FunctionExpression merge = merges.getQuick(i);
            if (merge == null) {
                continue;
            }
            final FunctionExpression original = aggregates.getQuick(i);
            final boolean isCount = original.withoutAggregateFilters().getOverload().getFactory().isNonNullRowCount();
            final FunctionExpression mergedCount = mergedCounts.getQuick(i);
            if (mergedCount == null && merge.getDataType() == original.getDataType()
                    && !(isCount && (hasEmptyMerge || merge.getOverload().getImplementation() instanceof FilteredAggregateFactory))) {
                aggregates.setQuick(i, merge);
                output.setSymbolTableStatic(keyCount + i, merge.isSymbolTableStatic());
                continue;
            }
            if (project == null) {
                project = planNodes.projects.next().of(aggregate, position);
                project.getOutput().copyFrom(output);
                for (int k = 0, n = keyCount + count; k < n; k++) {
                    project.getExpressions().add(context.columnAt(output, k, position));
                }
            }
            aggregates.setQuick(i, merge);
            output.setColumnId(keyCount + i, context.newColumnId());
            output.setColumnType(keyCount + i, merge.getDataType());
            BoundExpression value = context.columnAt(output, keyCount + i, original.getPosition());
            if (mergedCount != null) {
                aggregates.add(mergedCount);
                takenNames.of(output);
                output.addFunctionColumn(context.newColumnId(), takenNames.take(mergedCount.getName(), characterStore), mergedCount, false);
                value = context.bindCall("/", original.getPosition(), value,
                        castTo(context.columnAt(output, output.getColumnCount() - 1, original.getPosition()), ColumnType.DOUBLE, output), output);
            } else if (isCount) {
                value = context.bindCall("coalesce", original.getPosition(), value,
                        context.bindEmptyGroupValue(FunctionFactory.EmptyGroupValue.ZERO, merge.getDataType(), original.getPosition(), output), output);
            }
            project.getExpressions().setQuick(keyCount + i, castTo(value, original.getDataType(), output));
        }
        return project != null ? project : aggregate;
    }

    private LogicalPlan place(LogicalPlan plan) throws SqlException {
        if (!(plan instanceof AggregatePlan aggregate)) {
            return plan;
        }
        LogicalPlan top = aggregate;
        while (true) {
            path.clear();
            pathSteps.clear();
            if (!findPlaced(aggregate.getChild())) {
                return top;
            }
            final String reason = split(aggregate);
            if (reason != null) {
                final int last = path.size() - 1;
                ignore((JoinPlan) path.getQuick(last), pathSteps.getQuick(last), reason);
                continue;
            }
            aggregateInput();
            final LogicalPlan merged = merge(aggregate);
            // no aggregate that merges partial values splits again, so one projection computes the columns of the GROUP BY
            assert top == aggregate || merged == aggregate;
            top = merged == aggregate ? top : merged;
        }
    }

    private void realign(LogicalPlan plan) {
        switch (plan) {
            case ProjectPlan project -> {
                final OutputSchema input = project.getChild().getOutput();
                final OutputSchema output = project.getOutput();
                for (int i = output.getColumnCount() - 1; i > -1; i--) {
                    if (!readColumnIds.contains(output.getColumnId(i))) {
                        project.getExpressions().remove(i);
                        output.remove(i);
                    }
                }
                for (int i = 0, n = partialOutput.getColumnCount(); i < n; i++) {
                    final int index = input.getColumnIndexById(partialOutput.getColumnId(i));
                    project.getExpressions().add(context.columnAt(input, index, project.getPosition()));
                    output.addColumnFrom(input, index);
                }
                if (output.getColumnIndexById(output.getTimestampColumnId()) < 0 || input.getTimestampColumnId() < 0) {
                    output.setTimestampColumnId(-1);
                }
            }
            case FilterPlan filter -> filter.deriveOutput();
            case JoinPlan join -> join.deriveOutput();
            default -> throw new IllegalStateException("a GROUP BY reads the rows of a join through projections, filters and joins");
        }
    }

    /**
     * Splits every aggregate of the GROUP BY into a partial one over the input and one that merges its values, and
     * collects the columns of the input that anything else reads. Returns why the plan ignores the hint, null when it
     * can follow it; changes no plan.
     */
    private @Nullable String split(AggregatePlan aggregate) throws SqlException {
        partialOutput.clear();
        partials.clear();
        mergedCounts.clear();
        merges.clear();
        readColumnIds.clear();
        if (aggregate.getBucketKeyIndex() >= 0 || aggregate.getTimestampColumnId() >= 0) {
            return SAMPLE_BY;
        }
        isNullExtended = false;
        for (int i = 0, n = path.size(); i < n; i++) {
            if (path.getQuick(i) instanceof JoinPlan join) {
                isNullExtended |= isNullExtended(join, pathSteps.getQuick(i));
            }
        }
        if (!aggregate.getChild().walkTopDown(sharedReads)) {
            return SHARED_ROWS;
        }
        isStable = true;
        for (int i = 0, n = aggregate.getGroupingExpressions().size(); i < n; i++) {
            planReads.visitExpression(aggregate.getGroupingExpressions().getQuick(i));
        }
        for (int i = 0, n = aggregate.getAggregates().size(); i < n; i++) {
            final String reason = split(aggregate.getAggregates().getQuick(i));
            if (reason != null) {
                return reason;
            }
        }
        for (int i = 0, n = path.size(); i < n; i++) {
            if (path.getQuick(i) instanceof ProjectPlan project) {
                // a column may read one before it in the projection
                for (int k = project.getOutput().getColumnCount() - 1; k > -1; k--) {
                    if (readColumnIds.contains(project.getOutput().getColumnId(k))) {
                        project.visitOutputReads(k, planReads);
                    }
                }
            } else {
                path.getQuick(i).visitReads(planReads);
            }
        }
        // what evaluates for each joined row would evaluate for each partial group
        return isStable ? keyReason() : PlanHints.VOLATILE_INPUT;
    }

    private @Nullable String split(FunctionExpression call) throws SqlException {
        final FunctionExpression aggregate = call.withoutAggregateFilters();
        final int argumentCount = aggregate.getArgumentCount();
        final boolean isFiltered = call.getArgumentCount() > argumentCount;
        final FunctionFactory.PartialMerge merge = aggregate.getPartialMerge();
        if (merge != FunctionFactory.PartialMerge.SUM && merge != FunctionFactory.PartialMerge.AVERAGE && merge != FunctionFactory.PartialMerge.MIN
                && merge != FunctionFactory.PartialMerge.MAX || argumentCount > 1) {
            return UNSPLIT_AGGREGATE;
        }
        // the predicates of a count(*) that is one over a NULL-extended row stay above, where they read that row
        FunctionExpression lowered = argumentCount == 0 && isFiltered && isNullExtended ? null : lower(call, argumentCount);
        final boolean isFilterAbove = isFiltered && lowered == null;
        if (isFilterAbove) {
            lowered = lower(aggregate, argumentCount);
        }
        if (!SqlExecutionRequirements.isMovable(call) || lowered != null && !SqlExecutionRequirements.isMovable(lowered)) {
            return PlanHints.VOLATILE_INPUT;
        }
        final boolean isRepeatable = merge == FunctionFactory.PartialMerge.MIN || merge == FunctionFactory.PartialMerge.MAX;
        if (lowered == null || Fallibility.mayFailOnColumnValue(lowered)) {
            if (isRepeatable) {
                addColumnReads(call, 0);
                merges.add(null);
                mergedCounts.add(null);
                return null;
            }
            return lowered == null ? lowerReason(aggregate) : FALLIBLE_AGGREGATE;
        }
        final int position = call.getPosition();
        final OutputSchema input = placed.getInput().getOutput();
        FunctionExpression mergedCount = null;
        final FunctionExpression merged;
        if (merge == FunctionFactory.PartialMerge.AVERAGE) {
            final BoundExpression argument = lowered.argumentAt(0);
            if (!LogicalPlans.isPrimitiveNumber(argument.getDataType())) {
                return UNSPLIT_AGGREGATE;
            }
            final BoundExpression value = castTo(argument, ColumnType.DOUBLE, input);
            final FunctionExpression count = context.bindAggregate("count", position, context.getRewriter().copy(value), input);
            final ColumnExpression sums = addPartial(filtered(context.bindAggregate("sum", position, value, input), lowered, 1));
            final ColumnExpression counts = addPartial(filtered(count, lowered, 1));
            merged = context.bindAggregate("sum", position, sums, partialOutput);
            mergedCount = context.bindAggregate("sum", position, counts, partialOutput);
        } else {
            BoundExpression value = addPartial(lowered);
            if (argumentCount == 0 && isNullExtended) {
                value = context.bindCall("coalesce", position, value, planNodes.constants.next().ofLong(1, position), partialOutput);
            }
            merged = context.bindAggregate(switch (merge) {
                case MIN -> "min";
                case MAX -> "max";
                default -> "sum";
            }, position, value, partialOutput);
        }
        if (isFilterAbove) {
            addColumnReads(call, argumentCount);
        }
        merges.add(isFilterAbove ? filtered(merged, call, argumentCount) : merged);
        mergedCounts.add(isFilterAbove && mergedCount != null ? filtered(mergedCount, call, argumentCount) : mergedCount);
        return null;
    }
}
