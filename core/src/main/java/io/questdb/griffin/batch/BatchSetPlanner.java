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
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.BatchAggregatePlanner.Fusion;
import io.questdb.griffin.batch.BatchAggregatePlanner.FusionInput;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.BatchAggregatePlanner.hasDirectAggregateArguments;
import static io.questdb.griffin.batch.PlanRules.firstUnstable;
import static io.questdb.griffin.batch.PlanRules.hasDynamicSymbol;
import static io.questdb.griffin.batch.PlanRules.isDriverStage;
import static io.questdb.griffin.batch.PlanRules.isEmpty;
import static io.questdb.griffin.batch.PlanRules.isGate;
import static io.questdb.griffin.batch.PlanRules.isSerial;
import static io.questdb.griffin.batch.PlanRules.requiresLiveGetters;
import static io.questdb.griffin.batch.PlanRules.selectsColumns;

/**
 * Plans the set operations for {@link BatchPlanGenerator}.
 */
final class BatchSetPlanner {
    private final BatchPlanGenerator generator;
    private final GenerationState state;

    BatchSetPlanner(BatchPlanGenerator generator) {
        this.generator = generator;
        this.state = generator.state;
    }

    /**
     * Describes a branch of a set operation, or the branches of a merge that the set operation's merge took over.
     */
    private static void addSetBranch(ExplainNode operation, ExplainNode branch, boolean isMergedInto) {
        if (isMergedInto) {
            for (int i = 0, n = branch.getChildCount(); i < n; i++) {
                operation.child(branch.getChild(i));
            }
        } else {
            operation.child(branch);
        }
    }

    private static boolean canUseNativeSetKeys(SetOperationPlan set, AggregatePlan aggregate) {
        if (!set.isCastRequired()) {
            return true;
        }
        final OutputSchema left = set.getLeft().getOutput();
        final OutputSchema right = set.getRight().getOutput();
        for (int i = 0; i < left.getColumnCount(); i++) {
            if (left.getColumnType(i) != right.getColumnType(i)) {
                return false;
            }
        }
        return !readsSetSymbol(aggregate, set);
    }

    private static boolean readsSetSymbol(AggregatePlan aggregate, SetOperationPlan set) {
        final OutputSchema input = aggregate.getChild().getOutput();
        final ExpressionVisitor visit = expression -> {
            if (expression instanceof ColumnExpression column) {
                final int index = input.getColumnIndexById(column.getColumnId());
                if (index < 0 || set.getSymbolColumns().contains(index) || ColumnType.isSymbol(set.getLeft().getOutput().getColumnType(index))) {
                    return TreeWalk.STOP;
                }
            }
            return TreeWalk.CONTINUE;
        };
        for (int i = 0; i < aggregate.getGroupingExpressions().size(); i++) {
            if (!aggregate.getGroupingExpressions().getQuick(i).walk(visit)) {
                return true;
            }
        }
        for (int i = 0; i < aggregate.getAggregates().size(); i++) {
            if (!aggregate.getAggregates().getQuick(i).walk(visit)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isCast(RecordMetadata from, RecordMetadata to) {
        for (int i = 0, n = from.getColumnCount(); i < n; i++) {
            if (from.getColumnType(i) != to.getColumnType(i)) {
                return true;
            }
        }
        return false;
    }

    private static String setOperationName(SetOperationPlan operation) {
        return switch (operation.getOperation()) {
            case UNION -> "Union";
            case UNION_ALL -> operation.isMerged() ? "Merge Union All" : "Union All";
            case EXCEPT -> "Except";
            case EXCEPT_ALL -> "Except All";
            case INTERSECT -> "Intersect";
            case INTERSECT_ALL -> "Intersect All";
        };
    }

    private boolean canAggregateSetScans(SetOperationPlan operation, AggregatePlan aggregate) {
        if (!hasDirectAggregateArguments(aggregate)) {
            return false;
        }
        if (operation.getOperation() != SetOperationKind.UNION_ALL) {
            return canUseNativeSetKeys(operation, aggregate) && operation.getRightBranchSort() == null
                    && isSetScan(operation.getLeft(), false) && isSetScan(operation.getRight(), false);
        }
        if (LogicalPlans.isCount(aggregate) && operation.walkTopDown(node ->
                node instanceof FilterPlan || node instanceof ScanPlan scan && scan.getResidual() != null ? TreeWalk.STOP : TreeWalk.CONTINUE)) {
            return false;
        }
        return canAggregateUnionScans(operation, aggregate);
    }

    private boolean canAggregateUnionScans(LogicalPlan plan, AggregatePlan aggregate) {
        while (plan instanceof ProjectPlan project && PhysicalProperties.isPassThroughProjection(project)
                && !generator.sharedResults.isShared(plan)) {
            plan = project.getChild();
        }
        if (plan instanceof SetOperationPlan set) {
            return !generator.sharedResults.isShared(plan)
                    && set.getOperation() == SetOperationKind.UNION_ALL && !set.isMerged() && set.getRightBranchSort() == null
                    && (!set.isSymbolRestorationRequired() || set.getSymbolColumns().size() == 0) && canUseNativeSetKeys(set, aggregate)
                    && !readsSetSymbol(aggregate, set)
                    && canAggregateUnionScans(set.getLeft(), aggregate) && canAggregateUnionScans(set.getRight(), aggregate);
        }
        return isSetScan(plan, true);
    }

    private boolean isSetScan(LogicalPlan plan, boolean allowFilters) {
        while (!generator.sharedResults.isShared(plan)) {
            if (plan instanceof ProjectPlan project && selectsColumns(project.getExpressions())
                    || allowFilters && plan instanceof FilterPlan filter && isDriverStage(filter)) {
                plan = plan.inputAt(0);
            } else {
                return plan instanceof ScanPlan scan && !scan.isUpdate() && !isEmpty(scan) && scan.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES
                        && (allowFilters || scan.getIntervalScan() == ScanPlan.IntervalScan.NONE)
                        && (scan.getResidual() == null || allowFilters && !isGate(scan.getResidualAlgorithm()) && !isSerial(scan.getResidual()));
            }
        }
        return false;
    }

    private Subplan unionBranch(LogicalPlan plan, boolean deferProjects, boolean result) throws SqlException {
        if (!deferProjects || generator.sharedResults.isShared(plan)) {
            return generator.subplan(plan);
        }
        if (result && requiresLiveGetters(plan)) {
            return generator.deferredInput(plan, true);
        }
        if (plan instanceof SetOperationPlan operation) {
            return setOperationSubplan(operation, state.chain.size(), true, null);
        }
        if (!(plan instanceof ProjectPlan project) || firstUnstable(project.getExpressions()) == null) {
            return generator.subplan(plan);
        }
        return generator.deferredProjection(project, unionBranch(project.getChild(), true, false), true);
    }

    /**
     * The branch with its columns cast to the types of {@code metadata}. The branch stays the caller's on failure.
     */
    private PipelineDescriptor cast(PipelineDescriptor branch, RecordMetadata branchMetadata, RecordMetadata metadata, int position) throws SqlException {
        final ObjList<OperatorDescriptor<?>> stages = new ObjList<>(1);
        stages.add(castProjection(branchMetadata, metadata, position, branch.hasDeferredProjection()));
        return PipelineDescriptor.of(branch, stages);
    }

    /**
     * The projection that casts rows of {@code base} to the column types of {@code metadata}, which the scope keeps the
     * first execution's projection of.
     */
    private CastDescriptor castProjection(RecordMetadata base, RecordMetadata metadata, int position, boolean isDeferred) throws SqlException {
        final CastDescriptor projection = CastDescriptor.of(base, metadata, position, isDeferred, generator.functionInstantiator, state.context());
        projection.describe(state.scope());
        return projection;
    }

    /**
     * Lowers the restoration of the UNION columns that every branch reads as SYMBOL and the union carries as STRING:
     * one dictionary over the union's rows, which the branches' dictionaries cannot share.
     */
    private CastDescriptor restoreSymbols(IntList symbolColumns, RecordMetadata base, GenericRecordMetadata metadata) throws SqlException {
        for (int i = 0, n = base.getColumnCount(); i < n; i++) {
            if (symbolColumns.contains(i)) {
                assert ColumnType.tagOf(base.getColumnType(i)) == ColumnType.STRING;
                metadata.add(new TableColumnMetadata(base.getColumnName(i), ColumnType.SYMBOL, IndexType.NONE, 0, false, null));
            } else {
                metadata.add(base.getColumnMetadata(i));
            }
        }
        metadata.setTimestampIndex(base.getTimestampIndex());
        return castProjection(base, metadata, 0, false);
    }

    /**
     * Generates a set operation and the chain above it over the subplans of its branches, each cast to the column types
     * of the operation: UNION ALL concatenates or merges the branches, UNION keeps the first occurrence of each tuple
     * of the concatenation, INTERSECT and EXCEPT filter the left branch by the tuples of the right one. The operation is
     * described over the descriptors of its branches, so that it builds for each execution where they do, unless a
     * partial aggregate over it reads its rows through the lanes of a segment.
     */
    Subplan setOperationSubplan(SetOperationPlan operation, int base, boolean deferOutput,
                                @Nullable SetAggregate inherited) throws SqlException {
        final SetOperationKind kind = operation.getOperation();
        final int drivers = state.parallelism().getDrivers();
        Fusion parallelAggregate = null;
        final Fusion candidate;
        SetAggregate direct = inherited;
        if (drivers > 1 && base < state.chain.size() && state.chain.getLast() instanceof AggregatePlan aggregate
                && !hasDynamicSymbol(operation.getLeft().getOutput()) && !hasDynamicSymbol(operation.getRight().getOutput())
                && (!operation.isSymbolRestorationRequired() || operation.getSymbolColumns().size() == 0 || !readsSetSymbol(aggregate, operation))
                && (candidate = Fusion.choose(aggregate, FusionInput.UNORDERED_LANES)) != null) {
            final boolean directScans = canAggregateSetScans(operation, aggregate);
            if (directScans) {
                direct = new SetAggregate(kind, candidate);
            }
            if (directScans || kind != SetOperationKind.UNION_ALL) {
                parallelAggregate = candidate;
            }
        }
        final ObjList<ExplainNode> explained = new ObjList<>();
        final ObjList<OperatorDescriptor<?>> operators = new ObjList<>();
        PipelineDescriptor left = null;
        PipelineDescriptor right = null;
        SourceDescriptor<?> source = null;
        RecordMetadata metadata;
        ExplainNode node;
        try {
            final boolean deferProjects = kind == SetOperationKind.UNION_ALL && !operation.isMerged()
                    && operation.getRightBranchSort() == null && (!operation.isSymbolRestorationRequired() || operation.getSymbolColumns().size() == 0)
                    && (deferOutput || state.chain.size() > base && (state.chain.getLast() instanceof ProjectPlan || state.chain.getLast() instanceof FilterPlan));
            final boolean result = operation == generator.deferredResultStage;
            final Subplan leftPlan = direct == null ? unionBranch(operation.getLeft(), deferProjects, result)
                    : generator.subplan(operation.getLeft(), new SetScan(direct, false));
            left = leftPlan.pipeline();
            final Subplan rightPlan = direct == null ? unionBranch(operation.getRight(), deferProjects, result)
                    : generator.subplan(operation.getRight(), new SetScan(direct, !kind.isUnion()));
            right = rightPlan.pipeline();
            ExplainNode leftNode = leftPlan.node();
            ExplainNode rightNode = rightPlan.node();
            final int orderIndex = operation.getOutput().getColumnIndexById(operation.getRequestedOrderColumnId());
            final boolean isDescending = operation.getRequestedOrderDirection() == SortDirection.DESCENDING;
            if (operation.getRightBranchSort() != null) {
                final IntList keys = new IntList(1);
                keys.add(isDescending ? -orderIndex - 1 : orderIndex + 1);
                final ObjList<OperatorDescriptor<?>> sort = new ObjList<>(1);
                sort.add(new SortDescriptor(generator.configuration, rightPlan.metadata(), keys));
                right = PipelineDescriptor.of(right, sort);
                rightNode = new ExplainNode("Sort").detail("keys", generator.explainer.orderText(operation.getRight().getOutput(), orderIndex, isDescending, true))
                        .output(operation.getRight().getOutput()).child(rightNode);
            }
            final GenericRecordMetadata common;
            if (operation.isCastRequired()) {
                common = new GenericRecordMetadata();
                for (int i = 0, n = leftPlan.metadata().getColumnCount(); i < n; i++) {
                    common.add(new TableColumnMetadata(Chars.toString(operation.getOutput().getColumnName(i)), operation.getCastTypes().getQuick(i)));
                }
                if (direct == null && isCast(leftPlan.metadata(), common)) {
                    left = cast(left, leftPlan.metadata(), common, operation.getPosition());
                    leftNode = generator.explainer.explainCast(operation.getLeft().getOutput(), leftPlan.metadata(), common).child(leftNode);
                }
                if (direct == null && isCast(rightPlan.metadata(), common)) {
                    right = cast(right, rightPlan.metadata(), common, operation.getRightPosition());
                    rightNode = generator.explainer.explainCast(operation.getRight().getOutput(), rightPlan.metadata(), common).child(rightNode);
                }
            } else {
                common = GenericRecordMetadata.copyOfNew(leftPlan.metadata());
            }
            common.setTimestampIndex(PhysicalProperties.timestampIndex(operation));
            metadata = common;
            node = new ExplainNode(setOperationName(operation)).output(metadata);
            boolean isLeftMerge = false;
            boolean isRightMerge = false;
            if (parallelAggregate != null) {
                final Handle<ObjList<BatchPartialAggregate>> partials = direct != null ? direct.partials : new Handle<>("partial aggregates");
                // the lanes of the branches' scans, or of the fan-out over the operation
                final int laneCount = direct != null ? direct.laneCount : drivers;
                final PipelineDescriptor first = left;
                final PipelineDescriptor second = right;
                left = right = null;
                source = partialAggregateInput(kind, metadata, direct, parallelAggregate, partials, first, second);
                if (kind != SetOperationKind.UNION_ALL) {
                    node.workers(drivers).note("workers share hash partitions");
                }
                // the branches pass first occurrences on through the concatenation where the groups' layout is read
                metadata = parallelAggregate.finish(generator.aggregates, metadata, operators, explained, partials,
                        laneCount, kind == SetOperationKind.UNION_ALL && generator.deliveries.of(parallelAggregate.plan().getChild()).mode() == BatchDelivery.Mode.ORDERED);
            } else {
                switch (kind) {
                    case UNION_ALL -> {
                        if (operation.isMerged()) {
                            isLeftMerge = MergeDescriptor.isMergeOf(left, orderIndex, !isDescending);
                            isRightMerge = MergeDescriptor.isMergeOf(right, orderIndex, !isDescending);
                            source = MergeDescriptor.of(metadata, left, right, orderIndex, !isDescending);
                            node.detail("order", generator.explainer.orderText(operation.getOutput(), orderIndex, isDescending, false));
                        } else {
                            source = ConcatDescriptor.of(left, right);
                        }
                        left = right = null;
                    }
                    case UNION -> {
                        final BatchSetFilter.Layout layout = BatchSetFilter.layout(generator.mapConfiguration, generator.asm, metadata, kind);
                        source = ConcatDescriptor.of(left, right);
                        left = right = null;
                        operators.add(new SetFilterDescriptor(layout, metadata.getColumnCount(), kind, null));
                    }
                    default -> {
                        final BatchSetFilter.Layout layout = BatchSetFilter.layout(generator.mapConfiguration, generator.asm, metadata, kind);
                        source = left;
                        left = null;
                        operators.add(new SetFilterDescriptor(layout, metadata.getColumnCount(), kind, right));
                        right = null;
                    }
                }
            }
            addSetBranch(node, leftNode, isLeftMerge);
            addSetBranch(node, rightNode, isRightMerge);
            if (parallelAggregate == null && kind.isUnion() && operation.isSymbolRestorationRequired() && operation.getSymbolColumns().size() > 0) {
                final GenericRecordMetadata restored = new GenericRecordMetadata();
                operators.add(restoreSymbols(operation.getSymbolColumns(), metadata, restored));
                node = generator.explainer.explainCast(operation.getOutput(), metadata, restored).child(node);
                metadata = restored;
            }
        } catch (Throwable th) {
            Misc.freeObjList(operators, th);
            Misc.free(source, th);
            Misc.free(left, th);
            Misc.free(right, th);
            throw th;
        }
        final boolean distributeGroups = kind == SetOperationKind.UNION_ALL && parallelAggregate == null && drivers > 1
                && base < state.chain.size() && Fusion.choose(state.chain.getLast(), FusionInput.ORDERED_ROWS) != null;
        return generator.pipeline(source, metadata, node, base, state.chain.size() - (parallelAggregate == null ? 1 : 2), null, null,
                operators, explained, distributeGroups);
    }

    /**
     * The segment of the lanes of a set operation over the batches of {@code source}, rows of {@code metadata}: each
     * driver's lane adds the tuples of its rows to the directory, or passes the rows the operation keeps on to the
     * partial state of {@code aggregate}, which joins the list the execution holds under {@code partials}; the lanes
     * deliver to their local sinks. The execution runs as many lanes as drivers. Takes {@code source}, also on failure.
     */
    FanOutSegmentDescriptor setSegment(SourceDescriptor<?> source, RecordMetadata metadata, BatchSetDirectory.Descriptor directory,
                                       @Nullable Fusion aggregate, @Nullable Handle<ObjList<BatchPartialAggregate>> partials) throws SqlException {
        assert (aggregate == null) == (partials == null);
        final ObjList<OperatorDescriptor<?>> stages = new ObjList<>(2);
        final FanOutSegmentDescriptor segment;
        try {
            stages.add(directory.lane(aggregate == null));
            if (aggregate != null) {
                aggregate.addPartial(generator.aggregates, metadata, stages, partials, false, false);
            }
            segment = new FanOutSegmentDescriptor(generator.configuration, source, metadata, null, stages, metadata, BatchDelivery.LOCAL_SINKS, true);
        } catch (Throwable th) {
            Misc.freeObjList(stages, th);
            Misc.free(source, th);
            throw th;
        }
        try {
            segment.describe(state.scope());
        } catch (Throwable th) {
            Misc.free(segment, th);
            throw th;
        }
        return segment;
    }

    /**
     * The input of the partial aggregate over a set operation, which the lanes of a segment feed: the lanes in the
     * drivers of the scans of the branches, {@code direct}, or the lanes of a fan-out over the concatenation of the
     * branches, which for INTERSECT and EXCEPT probe the tuples that the lanes of a fan-out over the right branch build.
     * The partial state of each lane joins the list the execution holds under {@code partials}. Takes the branches, also
     * on failure.
     */
    private SourceDescriptor<?> partialAggregateInput(SetOperationKind kind, RecordMetadata metadata, @Nullable SetAggregate direct, Fusion aggregate,
                                                      Handle<ObjList<BatchPartialAggregate>> partials, PipelineDescriptor first, PipelineDescriptor second)
            throws SqlException {
        if (direct != null) {
            return kind.isUnion() ? ConcatDescriptor.of(first, second) : new ProbeInputDescriptor(first, second, direct.probe);
        }
        final BatchSetDirectory.Descriptor directory;
        try {
            directory = new BatchSetDirectory.Descriptor(BatchSetFilter.layout(generator.mapConfiguration, generator.asm, metadata, kind),
                    metadata.getColumnCount(), kind);
        } catch (Throwable th) {
            Misc.free(first, th);
            Misc.free(second, th);
            throw th;
        }
        final SourceDescriptor<?> input;
        if (kind == SetOperationKind.UNION) {
            input = ConcatDescriptor.of(first, second);
        } else {
            final FanOutSegmentDescriptor build;
            try {
                build = setSegment(second, metadata, directory, null, null);
            } catch (Throwable th) {
                Misc.free(first, th);
                throw th;
            }
            input = new ProbeInputDescriptor(first, PipelineDescriptor.of(build, new ObjList<>()), null);
        }
        return setSegment(input, metadata, directory, aggregate, partials);
    }

    record SetScan(SetAggregate aggregate, boolean building) {
    }

    /**
     * The partial aggregate over a set operation whose lanes run in the drivers of the scans of its branches: the lanes
     * of the scans that the aggregate reads add their partial states to the list the execution holds under
     * {@code partials}, and for INTERSECT and EXCEPT the drivers of the left branch's scan probe the tuples the lanes
     * of the right branch's scan build.
     */
    final class SetAggregate {
        final Fusion aggregate;
        final SetOperationKind kind;
        private final Handle<ObjList<BatchPartialAggregate>> partials = new Handle<>("partial aggregates");
        private BatchSetDirectory.Descriptor directory;
        // the lanes whose partial states the merge reads, as the description counted them
        private int laneCount;
        // the segment of the left branch's scan of an INTERSECT or EXCEPT, whose drivers probe the directory
        private @Nullable Handle<DriverSegment> probe;

        private SetAggregate(SetOperationKind kind, Fusion aggregate) {
            this.kind = kind;
            this.aggregate = aggregate;
        }

        /**
         * Adds the lane of a driver over rows of {@code metadata} to {@code operators}: with {@code building}, it adds
         * the tuples of its rows to the directory, and otherwise passes the rows the operation keeps on to its partial
         * state.
         */
        void addLane(RecordMetadata metadata, ObjList<OperatorDescriptor<?>> operators, boolean building) throws SqlException {
            if (kind != SetOperationKind.UNION_ALL) {
                if (directory == null) {
                    directory = new BatchSetDirectory.Descriptor(BatchSetFilter.layout(generator.mapConfiguration, generator.asm, metadata, kind),
                            metadata.getColumnCount(), kind);
                }
                operators.add(directory.lane(building));
            }
            if (!building) {
                // the lanes pass first occurrences on where the groups' layout is read, and deliver to local sinks otherwise
                aggregate.addPartial(generator.aggregates, metadata, operators, partials,
                        kind == SetOperationKind.UNION_ALL && generator.deliveries.of(aggregate.plan().getChild()).mode() == BatchDelivery.Mode.ORDERED, true);
            }
        }

        /**
         * Counts the {@code drivers} lanes of the segment the execution holds under {@code segment}, whose lanes the
         * aggregate reads, and probes with its drivers for INTERSECT and EXCEPT.
         */
        void addLanes(Handle<DriverSegment> segment, int drivers) {
            laneCount += drivers;
            if (!kind.isUnion()) {
                assert probe == null : "one branch probes the directory";
                probe = segment;
            }
        }
    }
}
