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
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.DomainReadPlan;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FillMode;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.ForwardingPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationCasts;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SharedReadPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.UnaryPlan;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.BitSet;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import org.jetbrains.annotations.Nullable;

/**
 * Removes the columns no consumer reads, starting from the root's output, with the window calls that
 * compute them, and lays out the outputs of scans, joins and windows over the surviving columns. A projection under
 * each sort and hash build leaves out the columns that only their input itself reads.
 */
final class ColumnPruning implements OptimiserPass {
    private static final PlanVisitor UNSAFE_LEFT_JOIN_SUBTREE = ColumnPruning::checkLeftJoinSubtreeSafety;
    private final AggregateInputOrder aggregateInputOrder;
    private final IntHashSet aggregateReadIds = new IntHashSet();
    private final ObjList<LogicalPlan> alignedPath;
    private final IntHashSet childInputIds = new IntHashSet();
    private final ColumnReads columnReads;
    private final OptimiserContext context;
    // the columns that the sorts and hash builds around the pruned plan copy, those of the innermost last
    private final IntList copiedColumnIds = new IntList();
    private final ObjectPool<ProjectPlan> narrowingProjects;
    private final ProjectionMerge projectionMerge;
    private final ObjList<LogicalPlan> pruneAncestors;
    private final IntHashSet requiredColumnIds;
    private final IntList remappedSymbolColumns;
    private final IntList retainedColumnIndexes;
    private final BitSet retainedColumns = new BitSet();
    private final IntHashSet retainedProjectOutputIds = new IntHashSet();
    private final IntHashSet sharedReadIds = new IntHashSet();
    private final ObjList<SharedReadPlan> sharedReads = new ObjList<>();
    private final ObjList<SourceReadPlan> sourceReads = new ObjList<>();
    private final ObjList<BoundExpression> tmpExpressions;
    private final OutputSchema tmpSchema;
    private final IntHashSet uniqueKeyIds = new IntHashSet();
    private final IntHashSet uniqueNextKeyIds = new IntHashSet();
    private LogicalPlan joinInputPlan;
    private LogicalPlan prunedRoot;
    private OutputSchema walkedOutput;
    private final PlanVisitor sharedReadSearch = plan -> {
        if (plan instanceof SharedReadPlan read) {
            sharedReads.add(read);
        } else if (plan instanceof SourceReadPlan read) {
            sourceReads.add(read);
        }
        return TreeWalk.CONTINUE;
    };
    private final ExpressionVisitor droppedColumnCheck = expression -> {
        if (expression instanceof ColumnExpression column) {
            final int index = walkedOutput.getColumnIndexById(column.getColumnId());
            if (index >= 0 && !retainedColumns.get(index)) {
                return TreeWalk.STOP;
            }
        }
        return TreeWalk.CONTINUE;
    };
    private final ExpressionVisitor referencedColumnRetainer = expression -> {
        if (expression instanceof ColumnExpression column) {
            final int index = walkedOutput.getColumnIndexById(column.getColumnId());
            if (index >= 0) {
                retainColumn(index);
            }
        }
        return TreeWalk.CONTINUE;
    };

    ColumnPruning(
            OptimiserContext context,
            AggregateInputOrder aggregateInputOrder,
            ProjectionMerge projectionMerge,
            ColumnReads columnReads,
            ObjList<BoundExpression> tmpExpressions,
            ObjectPool<ProjectPlan> narrowingProjects,
            IntList retainedColumnIndexes,
            IntList remappedSymbolColumns,
            IntHashSet requiredColumnIds,
            ObjList<LogicalPlan> pruneAncestors,
            ObjList<LogicalPlan> alignedPath,
            OutputSchema tmpSchema
    ) {
        this.context = context;
        this.aggregateInputOrder = aggregateInputOrder;
        this.projectionMerge = projectionMerge;
        this.columnReads = columnReads;
        this.tmpExpressions = tmpExpressions;
        this.narrowingProjects = narrowingProjects;
        this.retainedColumnIndexes = retainedColumnIndexes;
        this.remappedSymbolColumns = remappedSymbolColumns;
        this.requiredColumnIds = requiredColumnIds;
        this.pruneAncestors = pruneAncestors;
        this.alignedPath = alignedPath;
        this.tmpSchema = tmpSchema;
    }

    private static TreeWalk checkLeftJoinSubtreeSafety(LogicalPlan node) {
        if (node.isSharedProducer() || node instanceof SharedReadPlan
                || node instanceof DomainReadPlan || node instanceof SourceReadPlan) {
            return TreeWalk.STOP;
        }
        return switch (node) {
            case ScanPlan _, DistinctPlan _, SortPlan _ -> TreeWalk.CONTINUE;
            case FilterPlan f -> isUnsafeDropExpr(f.getPredicate()) ? TreeWalk.STOP : TreeWalk.CONTINUE;
            case ProjectPlan p -> {
                final ObjList<BoundExpression> exprs = p.getExpressions();
                for (int i = 0, n = exprs.size(); i < n; i++) {
                    if (isUnsafeDropExpr(exprs.getQuick(i))) {
                        yield TreeWalk.STOP;
                    }
                }
                yield TreeWalk.CONTINUE;
            }
            case AggregatePlan a -> {
                final ObjList<BoundExpression> keys = a.getGroupingExpressions();
                for (int i = 0, n = keys.size(); i < n; i++) {
                    if (isUnsafeDropExpr(keys.getQuick(i))) {
                        yield TreeWalk.STOP;
                    }
                }
                final ObjList<FunctionExpression> aggs = a.getAggregates();
                for (int i = 0, n = aggs.size(); i < n; i++) {
                    if (isUnsafeDropExpr(aggs.getQuick(i))) {
                        yield TreeWalk.STOP;
                    }
                }
                yield TreeWalk.CONTINUE;
            }
            case LimitPlan l -> (isUnsafeDropExpr(l.getLo()) || isUnsafeDropExpr(l.getHi()))
                    ? TreeWalk.STOP : TreeWalk.CONTINUE;
            case JoinPlan j -> {
                final ObjList<JoinInput> inputs = j.getInputs();
                for (int i = 1, n = inputs.size(); i < n; i++) {
                    final JoinInput s = inputs.getQuick(i);
                    if (s.getUnnest() != null
                            || isUnsafeDropExpr(s.getOnResidual())
                            || isUnsafeDropExpr(s.getPostJoinFilter())
                            || isUnsafeDropExpr(s.getKeyFilter())) {
                        yield TreeWalk.STOP;
                    }
                }
                yield TreeWalk.CONTINUE;
            }
            // Conservatively reject FunctionSourcePlan, WindowPlan, SampleByPlan, FillPlan, LatestByPlan,
            // HorizonJoinPlan, WindowJoinPlan, SetOperationPlan, GuardedReadPlan, and any future operator.
            default -> TreeWalk.STOP;
        };
    }

    private static boolean isExactIntegralType(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> true;
            default -> false;
        };
    }

    /**
     * True when the plan passes the rows of its input through, or a subset of them, with the columns of its input.
     */
    private static boolean isRowSelection(LogicalPlan plan) {
        return plan instanceof FilterPlan || plan instanceof SortPlan || plan instanceof LimitPlan || plan instanceof LatestByPlan;
    }

    private static boolean isSafeToDropLeftJoinSubtree(LogicalPlan plan) {
        return plan.walkTopDown(UNSAFE_LEFT_JOIN_SUBTREE);
    }

    private static boolean isUnsafeDropExpr(@Nullable BoundExpression expr) {
        return expr != null && (Fallibility.mayFailOnColumnValue(expr)
                || LogicalPlans.isVolatile(expr)
                || SqlExecutionRequirements.isObserved(expr));
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        return prune(plan);
    }

    @Override
    public void clear() {
        joinInputPlan = null;
        prunedRoot = null;
        walkedOutput = null;
        columnReads.clear();
        aggregateReadIds.clear();
        childInputIds.clear();
        retainedColumns.clear();
        retainedProjectOutputIds.clear();
        copiedColumnIds.clear();
        sharedReads.clear();
        sourceReads.clear();
        uniqueKeyIds.clear();
        uniqueNextKeyIds.clear();
        if (sharedReadIds.size() > 0) {
            sharedReadIds.clear();
        }
    }

    @Override
    public String getName() {
        return "column pruning";
    }

    /**
     * Prunes a detached shared producer keeping only the output columns in {@code externalRequiredIds} (plus any
     * columns required by nested shared reads inside {@code root}).
     */
    LogicalPlan pruneWithRequired(LogicalPlan root, IntHashSet externalRequiredIds) throws SqlException {
        return prune(root, externalRequiredIds);
    }

    /**
     * Adds the output columns of the plan that a plan above it reads.
     */
    private void addCopiedColumns(LogicalPlan plan) {
        final OutputSchema output = plan.getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final int columnId = output.getColumnId(i);
            if (requiredColumnIds.contains(columnId)) {
                copiedColumnIds.add(columnId);
            }
        }
    }

    private void alignScanColumns(ProjectPlan project) {
        final WindowJoinPlan windowJoin = project.getChild() instanceof WindowJoinPlan join ? join : null;
        final LogicalPlan top = windowJoin != null ? windowJoin.getMaster() : project.getChild();
        LogicalPlan input = top;
        boolean hasWindow = false;
        while (isRowSelection(input) || input instanceof WindowPlan) {
            hasWindow |= input instanceof WindowPlan;
            input = input.inputAt(0);
        }
        final IntList sourceIndexes;
        if (input instanceof ScanPlan scanPlan) {
            sourceIndexes = scanPlan.getSourceColumnIndexes();
        } else if (input instanceof FunctionSourcePlan source && source.isProjectable()) {
            sourceIndexes = source.getSourceColumnIndexes();
        } else {
            return;
        }
        final LogicalPlan scan = input;
        final OutputSchema output = scan.getOutput();
        retainedColumnIndexes.clear();
        retainedColumns.clear();
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            final BoundExpression expression = project.getExpressions().getQuick(i);
            if (expression instanceof FunctionExpression) {
                retainReferencedColumns(expression, output);
                continue;
            }
            if (!(expression instanceof ColumnExpression column) || !column.isDirectReference()) {
                return;
            }
            final int index = output.getColumnIndexById(column.getColumnId());
            if (index < 0 && (windowJoin != null || hasWindow || project.getOutput().getColumnIndexById(column.getColumnId()) >= 0)) {
                continue;
            }
            assert index >= 0;
            retainColumn(index);
        }
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            retainColumn(i);
        }
        boolean isReordered = false;
        for (int i = 0, n = retainedColumnIndexes.size(); i < n; i++) {
            isReordered |= retainedColumnIndexes.getQuick(i) != i;
        }
        if (!isReordered) {
            return;
        }
        output.retain(retainedColumnIndexes);
        for (int i = 0, n = retainedColumnIndexes.size(); i < n; i++) {
            retainedColumnIndexes.setQuick(i, sourceIndexes.getQuick(retainedColumnIndexes.getQuick(i)));
        }
        sourceIndexes.clear();
        sourceIndexes.addAll(retainedColumnIndexes);
        deriveOutputsAbove(scan, top);
        if (windowJoin != null) {
            windowJoin.deriveOutput(tmpSchema);
        }
    }

    /**
     * A LATEST BY reads its input by column id and keeps its layout, so a projection that only reorders the rows of a
     * LATEST BY over a scan reorders the column projections beneath it instead. The scan aligns with them, which leaves
     * the outer projection nothing to do.
     */
    private void alignLatestByInput(ProjectPlan project) {
        LogicalPlan input = project.getChild();
        boolean hasLatestBy = false;
        while (isRowSelection(input) || input instanceof ProjectPlan inner && LogicalPlans.isColumnProjection(inner)) {
            hasLatestBy |= input instanceof LatestByPlan;
            input = input.inputAt(0);
        }
        if (hasLatestBy && (input instanceof ScanPlan || input instanceof FunctionSourcePlan source && source.isProjectable())
                && isColumnPermutation(project)) {
            permuteColumnsBelow(project);
        }
    }

    /**
     * Lays the outputs of the steps out over the pruned outputs of the inputs. A step of a narrowed join, see
     * {@link #narrowSteps}, keeps the columns its output holds now.
     */
    private void deriveStepOutputs(JoinPlan join) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final OutputSchema output = join.getOutput();
        output.clear();
        for (int i = 0, n = ordered.size(); i < n; i++) {
            final JoinInput step = ordered.getQuick(i);
            final OutputSchema stepOutput = step.getOutput();
            if (step.getUnnest() != null && step.getUnnest().isStandalone()) {
                output.clear();
            }
            output.addColumnsFrom(step.getSourceOutput(), step.getBindingAlias());
            if (join.isNarrowed()) {
                retainedColumnIndexes.clear();
                for (int k = 0, m = output.getColumnCount(); k < m; k++) {
                    if (stepOutput.getColumnIndexById(output.getColumnId(k)) >= 0) {
                        retainedColumnIndexes.add(k);
                    }
                }
                output.retain(retainedColumnIndexes);
            }
            stepOutput.copyFrom(output);
        }
    }

    private void deriveOutputsAbove(LogicalPlan bottom, LogicalPlan top) {
        alignedPath.clear();
        for (LogicalPlan input = top; input != bottom; input = input.inputAt(0)) {
            alignedPath.add(input);
        }
        for (int k = alignedPath.size() - 1; k >= 0; k--) {
            final LogicalPlan node = alignedPath.getQuick(k);
            if (node instanceof WindowPlan window) {
                window.deriveOutput(tmpSchema);
            } else {
                ((ForwardingPlan) node).deriveOutput();
            }
        }
        alignedPath.clear();
    }

    private boolean hasRequiredColumn(OutputSchema output) {
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (requiredColumnIds.contains(output.getColumnId(i))) {
                return true;
            }
        }
        return false;
    }

    private boolean isColumnPermutation(ProjectPlan project) {
        final OutputSchema input = project.getChild().getOutput();
        final int count = project.getExpressions().size();
        if (count != input.getColumnCount() || !LogicalPlans.isColumnProjection(project)) {
            return false;
        }
        for (int i = 0; i < count; i++) {
            final int columnId = ((ColumnExpression) project.getExpressions().getQuick(i)).getColumnId();
            if (input.getColumnIndexById(columnId) < 0 || LogicalPlans.isColumnSelectedBefore(project, i, columnId)) {
                return false;
            }
        }
        return true;
    }

    private boolean isJoinSource() {
        for (int i = pruneAncestors.size() - 2; i >= 0; i--) {
            final LogicalPlan ancestor = pruneAncestors.getQuick(i);
            if (!(ancestor instanceof FilterPlan)) {
                return ancestor instanceof JoinPlan;
            }
        }
        return false;
    }

    // A filter or join reads a non-projectable table function's full record; narrowing it would only add a mapping.
    private boolean isUnnarrowedFunctionSource(FunctionSourcePlan source) {
        if (source.isProjectable()) {
            return false;
        }
        final int depth = pruneAncestors.size();
        return source == joinInputPlan || depth > 1 && pruneAncestors.getQuick(depth - 2) instanceof FilterPlan;
    }

    /**
     * Selects the copied columns from {@code mark} on when the pruned plan outputs others too, which only the plan
     * itself reads, as a filter does; returns the plan otherwise. The columns of a join keep their qualified names.
     */
    private LogicalPlan narrowToCopied(LogicalPlan plan, int mark, int position) {
        final OutputSchema output = plan.getOutput();
        final int count = copiedColumnIds.size();
        if (count - mark == output.getColumnCount()) {
            return plan;
        }
        final ProjectPlan projection = narrowingProjects.next().of(plan, position);
        for (int i = mark; i < count; i++) {
            final int index = output.getColumnIndexById(copiedColumnIds.getQuick(i));
            assert index >= 0;
            projection.getExpressions().add(context.columnAt(output, index, position));
            projection.getOutput().addColumnFrom(output, index);
            if (plan instanceof JoinPlan) {
                // several inputs of the join may have a column of that name
                projection.getOutput().setColumnName(i - mark, context.joinedName(output, output.getColumnId(index)), null);
            }
        }
        return projection;
    }

    private boolean isStepReferencedBySourceRead(JoinInput target) {
        for (int i = 0, n = sourceReads.size(); i < n; i++) {
            if (sourceReads.getQuick(i).getSource() == target) {
                return true;
            }
        }
        return false;
    }

    private boolean isUniqueOnKeys(LogicalPlan plan, ObjList<JoinKey> keys, OutputSchema masterOut, OutputSchema slaveOut) {
        uniqueKeyIds.clear();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinKey key = keys.getQuick(i);
            final int mIdx = masterOut.getColumnIndexById(key.getMasterColumnId());
            final int sIdx = slaveOut.getColumnIndexById(key.getSlaveColumnId());
            if (mIdx < 0 || sIdx < 0) {
                return false;
            }
            final int mType = masterOut.getColumnType(mIdx);
            final int sType = slaveOut.getColumnType(sIdx);
            if (LogicalPlans.isFloatingPoint(mType) || LogicalPlans.isFloatingPoint(sType)) {
                return false;
            }
            if (mType != sType && !(isExactIntegralType(mType) && isExactIntegralType(sType))) {
                return false;
            }
            uniqueKeyIds.add(key.getSlaveColumnId());
        }
        LogicalPlan cur = plan;
        while (true) {
            if (cur instanceof ProjectPlan project) {
                uniqueNextKeyIds.clear();
                final OutputSchema out = project.getOutput();
                final ObjList<BoundExpression> exprs = project.getExpressions();
                for (int i = 0, n = out.getColumnCount(); i < n; i++) {
                    if (uniqueKeyIds.contains(out.getColumnId(i))) {
                        final BoundExpression e = LogicalPlans.skipIdentities(exprs.getQuick(i));
                        if (e instanceof ColumnExpression col && !col.isCast()) {
                            uniqueNextKeyIds.add(col.getColumnId());
                        }
                    }
                }
                uniqueKeyIds.clear();
                uniqueKeyIds.addAll(uniqueNextKeyIds);
                uniqueNextKeyIds.clear();
                cur = project.getChild();
            } else if (cur instanceof FilterPlan filter) {
                cur = filter.getChild();
            } else if (cur instanceof SortPlan sort) {
                cur = sort.getChild();
            } else {
                break;
            }
        }
        if (cur instanceof AggregatePlan agg) {
            if (agg.hasGroupingSets()) {
                return false;
            }
            final int keyCount = agg.getGroupingExpressions().size();
            final OutputSchema out = agg.getOutput();
            for (int i = 0; i < keyCount; i++) {
                if (!uniqueKeyIds.contains(out.getColumnId(i))) {
                    return false;
                }
            }
            return true;
        }
        if (cur instanceof DistinctPlan distinct) {
            final OutputSchema out = distinct.getOutput();
            if (out.getColumnCount() == 0) {
                return false;
            }
            for (int i = 0, n = out.getColumnCount(); i < n; i++) {
                if (!uniqueKeyIds.contains(out.getColumnId(i))) {
                    return false;
                }
            }
            return true;
        }
        return false;
    }

    private boolean isUnusedUniqueLeftJoinDroppable(JoinPlan join, int stepIndex) {
        if (!context.isBatch() || stepIndex <= 0 || join.isSharedProducer()) {
            return false;
        }
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        if (ordered.size() == 2 && join.hasExplicitTimestamp()) {
            return false;
        }
        final JoinInput step = ordered.getQuick(stepIndex);
        if (step.getJoinType() != JoinKind.LEFT_OUTER || step.getInput() == null || step.getUnnest() != null
                || step.isDependent() || step.getPostJoinFilter() != null || step.getOnResidual() != null
                || step.getKeyFilter() != null || step.getKeys().size() == 0) {
            return false;
        }
        final OutputSchema source = step.getSourceOutput();
        for (int c = 0, n = source.getColumnCount(); c < n; c++) {
            if (requiredColumnIds.contains(source.getColumnId(c))) {
                return false;
            }
        }
        if (!isUniqueOnKeys(step.getInput(), step.getKeys(), join.getOutput(), source)) {
            return false;
        }
        return !isStepReferencedBySourceRead(step) && isSafeToDropLeftJoinSubtree(step.getInput());
    }

    /**
     * Has the output of each step but UNNEST hold the columns that the filter of its joined rows, a later step or a
     * consumer of the join reads, as the step copies the values of its input into its rows. The read set holds what the
     * consumers read, and takes the reads of the steps from the last to the first.
     */
    private void narrowSteps(JoinPlan join) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        join.setNarrowed(true);
        boolean hasDroppedLeftJoin = false;
        for (int i = ordered.size() - 1; i >= 0; i--) {
            final JoinInput step = ordered.getQuick(i);
            if (isUnusedUniqueLeftJoinDroppable(join, i)) {
                join.clearFilterConjuncts();
                final OutputSchema stepOut = step.getSourceOutput();
                final OutputSchema joinOut = join.getOutput();
                for (int c = 0, n = stepOut.getColumnCount(); c < n; c++) {
                    final int idx = joinOut.getColumnIndexById(stepOut.getColumnId(c));
                    if (idx >= 0) {
                        joinOut.remove(idx);
                    }
                }
                join.removeInput(step);
                hasDroppedLeftJoin = true;
                continue;
            }
            final boolean isNarrowed = i > 0 && step.getJoinType() != JoinKind.UNNEST;
            columnReads.collectReads(step.getPostJoinFilter());
            if (PlanToFactoryRules.isOnResidualFiltered(step)) {
                columnReads.collectReads(step.getOnResidual());
            }
            final OutputSchema output = step.getOutput();
            output.clear();
            for (int k = 0; k <= i; k++) {
                final OutputSchema source = ordered.getQuick(k).getSourceOutput();
                for (int c = 0, n = source.getColumnCount(); c < n; c++) {
                    if (!isNarrowed || requiredColumnIds.contains(source.getColumnId(c))) {
                        output.addColumnFrom(source, c);
                    }
                }
            }
            columnReads.collectStepReads(ordered, i);
        }
        if (hasDroppedLeftJoin) {
            LogicalPlans.deriveJoinTimestamps(join);
        }
    }

    private void permuteColumnsBelow(ProjectPlan project) {
        LogicalPlan input = project.getChild();
        while (isRowSelection(input)) {
            input = input.inputAt(0);
        }
        if (input instanceof ProjectPlan inner) {
            final OutputSchema output = inner.getOutput();
            retainedColumnIndexes.clear();
            for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
                retainedColumnIndexes.add(output.getColumnIndexById(((ColumnExpression) project.getExpressions().getQuick(i)).getColumnId()));
            }
            permuteProjection(inner);
            if (isColumnPermutation(inner)) {
                permuteColumnsBelow(inner);
            } else {
                alignScanColumns(inner);
            }
            deriveOutputsAbove(inner, project.getChild());
        } else {
            alignScanColumns(project);
        }
    }

    private void permuteProjection(ProjectPlan project) {
        final ObjList<BoundExpression> expressions = project.getExpressions();
        final OutputSchema output = project.getOutput();
        tmpExpressions.clear();
        tmpExpressions.addAll(expressions);
        expressions.clear();
        for (int i = 0, n = retainedColumnIndexes.size(); i < n; i++) {
            expressions.add(tmpExpressions.getQuick(retainedColumnIndexes.getQuick(i)));
        }
        output.retain(retainedColumnIndexes);
        tmpExpressions.clear();
    }

    private LogicalPlan prune(LogicalPlan root) throws SqlException {
        return prune(root, null);
    }

    private LogicalPlan prune(LogicalPlan root, @Nullable IntHashSet externalRequiredIds) throws SqlException {
        pruneAncestors.clear();
        copiedColumnIds.clear();
        sharedReads.clear();
        sourceReads.clear();
        prunedRoot = root;
        root.walkTopDown(sharedReadSearch);
        if (sharedReads.size() > 0) {
            columnReads.ofPlan(root, sharedReadIds);
        }
        if (externalRequiredIds != null) {
            columnReads.ofRequired(externalRequiredIds, requiredColumnIds);
        } else {
            columnReads.of(root, requiredColumnIds);
        }
        requireSharedColumns();
        try {
            pruneColumns(root);
            return prunedRoot;
        } finally {
            prunedRoot = null;
            columnReads.clear();
        }
    }

    private void pruneColumns(LogicalPlan plan) throws SqlException {
        pruneAncestors.add(plan);
        try {
            pruneColumns0(plan);
        } finally {
            final int last = pruneAncestors.size() - 1;
            pruneAncestors.setQuick(last, null);
            pruneAncestors.setPos(last);
        }
    }

    private void pruneColumns0(LogicalPlan plan) throws SqlException {
        switch (plan) {
            case ScanPlan scan -> {
                pruneOutput(scan);
                return;
            }
            case FunctionSourcePlan source -> {
                if (!isUnnarrowedFunctionSource(source) && (source.isProjectable()
                        || !isJoinSource() && (source != joinInputPlan || hasRequiredColumn(source.getOutput())))) {
                    pruneOutput(source);
                }
                return;
            }
            case DomainReadPlan _, GuardedReadPlan _ -> {
                return;
            }
            case SharedReadPlan read -> {
                pruneOutput(read);
                return;
            }
            case SourceReadPlan read -> {
                columnReads.collectInputReads(read);
                return;
            }
            case SampleByPlan sample -> {
                columnReads.retainOutputs(sample);
                pruneOutput(sample);
                columnReads.collectInputReads(sample);
                pruneColumns(sample.getChild());
                return;
            }
            case AggregatePlan aggregate -> {
                final boolean isTrackingReadOutputs = context.isBatch() && aggregate.getReaderCount() == 0;
                if (isTrackingReadOutputs) {
                    aggregateReadIds.clear();
                    final OutputSchema out = aggregate.getOutput();
                    for (int i = 0, n = out.getColumnCount(); i < n; i++) {
                        final int colId = out.getColumnId(i);
                        if (requiredColumnIds.contains(colId)) {
                            aggregateReadIds.add(colId);
                        }
                    }
                }
                columnReads.retainOutputs(aggregate);
                final int previousCount = aggregate.getAggregates().size();
                pruneOutput(aggregate);
                if (isTrackingReadOutputs) {
                    final OutputSchema out = aggregate.getOutput();
                    final int colCount = out.getColumnCount();
                    aggregate.clearReadOutputColumns();
                    if (aggregateReadIds.size() < colCount) {
                        aggregate.setHasReadOutputColumns(true);
                        for (int i = 0; i < colCount; i++) {
                            if (aggregateReadIds.contains(out.getColumnId(i))) {
                                aggregate.addReadOutputColumn(i);
                            }
                        }
                    }
                }
                if (aggregate.getAggregates().size() < previousCount) {
                    aggregateInputOrder.removeInputOrder(aggregate, context.isBatch());
                }
                removeOrderedAggregateInputProjection(aggregate);
                final boolean isRowCount = columnReads.isRowCount(aggregate);
                if (isRowCount) {
                    removeCountInputProjections(aggregate);
                }
                columnReads.collectInputReads(aggregate);
                pruneColumns(aggregate.getChild());
                if (isRowCount) {
                    // Pruning left a computing projection beneath the count selecting no column; the count reads its input.
                    removeCountInputProjections(aggregate);
                }
                return;
            }
            case WindowPlan window -> {
                final LogicalPlan input = window.getChild();
                final IntList functionColumnIds = window.getFunctionColumnIds();
                final ObjList<FunctionExpression> functions = window.getFunctions();
                final ObjList<WindowSpec> specs = window.getSpecs();
                columnReads.collectInputReads(window);
                retainedColumnIndexes.clear();
                for (int i = functionColumnIds.size() - 1; i >= 0; i--) {
                    if (requiredColumnIds.contains(functionColumnIds.getQuick(i))) {
                        retainedColumnIndexes.add(i);
                    }
                }
                final int keptCount = retainedColumnIndexes.size();
                for (int k = 0; k < keptCount; k++) {
                    final int i = retainedColumnIndexes.getQuick(keptCount - 1 - k);
                    if (i != k) {
                        functions.setQuick(k, functions.getQuick(i));
                        specs.setQuick(k, specs.getQuick(i));
                        functionColumnIds.setQuick(k, functionColumnIds.getQuick(i));
                    }
                }
                functions.set(keptCount, functions.size(), null);
                specs.set(keptCount, specs.size(), null);
                functions.setPos(keptCount);
                specs.setPos(keptCount);
                functionColumnIds.setPos(keptCount);
                if (keptCount == 0 && !window.isSharedProducer()) {
                    removeWindow(window);
                    return;
                }
                pruneColumns(input);
                window.deriveOutput(tmpSchema);
                return;
            }
            case JoinPlan join -> {
                if (context.isBatch()) {
                    narrowSteps(join);
                    if (join.getOrderedInputs().size() == 1 && !join.isSharedProducer()
                            && join.getOrderedInputs().getQuick(0).getInput() != null
                            && join.getOrderedInputs().getQuick(0).getPostJoinFilter() == null) {
                        final LogicalPlan sole = join.getOrderedInputs().getQuick(0).getInput();
                        final int depth = pruneAncestors.size();
                        if (depth >= 2) {
                            pruneAncestors.getQuick(depth - 2).replaceInput(join, sole);
                        } else {
                            prunedRoot = sole;
                        }
                        pruneAncestors.setQuick(depth - 1, sole);
                        pruneColumns0(sole);
                        return;
                    }
                }
                columnReads.collectInputReads(join);
                requireSourceColumns(join);
                // A step may read the rows of another input ordered before or (in batch) after it through a source
                // read; requireSourceColumns() collects those target columns before pruning any join input.
                final LogicalPlan previousJoinInput = joinInputPlan;
                try {
                    for (int i = join.getOrderedInputs().size() - 1; i >= 0; i--) {
                        final JoinInput step = join.getOrderedInputs().getQuick(i);
                        if (step.getInput() != null) {
                            joinInputPlan = step.getInput();
                            pruneColumns(step.getInput());
                        }
                    }
                } finally {
                    joinInputPlan = previousJoinInput;
                }
                deriveStepOutputs(join);
                LogicalPlans.deriveJoinTimestamps(join);
                return;
            }
            case WindowJoinPlan windowJoin -> {
                columnReads.collectInputReads(windowJoin);
                for (int i = 0, n = plan.inputCount(); i < n; i++) {
                    pruneColumns(plan.inputAt(i));
                }
                windowJoin.deriveOutput(tmpSchema);
                return;
            }
            case HorizonJoinPlan horizon -> {
                if (context.isBatch()) {
                    horizon.narrowSlaves(requiredColumnIds, retainedColumnIndexes);
                }
                columnReads.collectInputReads(horizon);
                final int masterCount = horizon.getMaster().getOutput().getColumnCount();
                for (int i = 0, n = plan.inputCount(); i < n; i++) {
                    pruneColumns(plan.inputAt(i));
                }
                horizon.deriveOutput(tmpSchema, masterCount);
                return;
            }
            case SetOperationPlan operation -> {
                if (columnReads.isNarrowedUnionAll(operation)) {
                    pruneUnionAll(operation);
                }
                // Set equality observes the complete tuple. Keep branch layouts
                // aligned, narrowing only UNION ALL. Narrowing projections on its
                // edges keep any child's equality keys and hidden ordering intact.
                columnReads.collectInputReads(operation);
                for (int i = 0; i < plan.inputCount(); i++) {
                    pruneColumns(plan.inputAt(i));
                }
                return;
            }
            case ProjectPlan project -> {
                columnReads.retainOutputs(project);
                if (!context.isBatch()) {
                    retainGroupingKeys(project);
                }
                selectProjectOutputs(project);
                pruneOutput(project, retainedProjectOutputIds);
                final LogicalPlan projectInput = project.getChild();
                // A computing projection reads a table function in place; narrowing
                // a source that produces every column anyway only adds a mapping.
                if (!(projectInput instanceof FunctionSourcePlan source) || source.isProjectable()
                        || LogicalPlans.isColumnProjection(project)) {
                    pruneColumns(projectInput);
                }
                alignScanColumns(project);
                alignLatestByInput(project);
                return;
            }
            case FilterPlan _, LatestByPlan _ -> columnReads.collectInputReads(plan);
            case FillPlan fill -> {
                columnReads.collectInputReads(fill);
                pruneFillEntries(fill);
            }
            case DistinctPlan _ -> columnReads.collectInputReads(plan);
            case SortPlan sort -> {
                columnReads.collectInputReads(sort);
                if (sort.getChild() instanceof LatestByPlan || sort.getChild() instanceof FilterPlan) {
                    final LogicalPlan input = sort.getChild();
                    final int mark = copiedColumnIds.size();
                    try {
                        addCopiedColumns(input);
                        pruneColumns(input);
                        // Predicate and partition keys need not occupy the sorted record.
                        final LogicalPlan narrowed = narrowToCopied(input, mark, plan.getPosition());
                        if (narrowed != input) {
                            sort.replaceInput(0, narrowed);
                        } else {
                            sort.deriveOutput();
                        }
                    } finally {
                        copiedColumnIds.setPos(mark);
                    }
                    return;
                }
            }
            case LimitPlan _ -> {
            }
        }
        final ForwardingPlan forwarding = (ForwardingPlan) plan;
        pruneColumns(forwarding.getChild());
        forwarding.deriveOutput();
    }

    private void pruneFillEntries(FillPlan fill) {
        final IntList targets = fill.getTargetColumnIds();
        final IntList sources = fill.getSourceColumnIds();
        final ObjList<FillMode> modes = fill.getModes();
        int retained = 0;
        for (int i = 0, n = targets.size(); i < n; i++) {
            if (requiredColumnIds.contains(targets.getQuick(i))) {
                targets.setQuick(retained, targets.getQuick(i));
                sources.setQuick(retained, sources.getQuick(i));
                modes.setQuick(retained, modes.getQuick(i));
                fill.getTokens().setQuick(retained, fill.getTokens().getQuick(i));
                fill.getValues().setQuick(retained++, fill.getValues().getQuick(i));
            }
        }
        targets.setPos(retained);
        sources.setPos(retained);
        modes.setPos(retained);
        while (fill.getTokens().size() > retained) {
            fill.getTokens().popLast();
            fill.getValues().popLast();
        }
    }

    private void pruneOutput(LogicalPlan plan) {
        pruneOutput(plan, requiredColumnIds);
    }

    private void pruneOutput(LogicalPlan plan, IntHashSet selectedIds) {
        final OutputSchema output = plan.getOutput();
        retainedColumnIndexes.clear();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (selectedIds.contains(output.getColumnId(i))) {
                retainedColumnIndexes.add(i);
            }
        }
        final IntList indexes = switch (plan) {
            case ScanPlan scan -> scan.getSourceColumnIndexes();
            case FunctionSourcePlan source -> source.getSourceColumnIndexes();
            case SharedReadPlan read -> read.getTargetColumnIds();
            default -> null;
        };
        final ProjectPlan project = plan instanceof ProjectPlan projectPlan ? projectPlan : null;
        final ObjList<BoundExpression> expressions = project != null ? project.getExpressions() : null;
        final IntList updateTypes = project != null && project.hasUpdateConversions() ? project.getUpdateTargetTypes() : null;
        final GroupingPlan grouping = plan instanceof GroupingPlan groupingPlan ? groupingPlan : null;
        final ObjList<BoundExpression> keys = grouping == null ? null : grouping.getGroupingExpressions();
        final int keyCount = keys == null ? 0 : keys.size();
        int keptKeyCount = 0;
        int bucketKeyIndex = -1;
        final ObjList<FunctionExpression> aggregates = grouping == null ? null : grouping.getAggregates();
        for (int index = 0, n = retainedColumnIndexes.size(); index < n; index++) {
            final int i = retainedColumnIndexes.getQuick(index);
            if (grouping != null && i == grouping.getBucketKeyIndex()) {
                bucketKeyIndex = keptKeyCount;
            }
            if (indexes != null) {
                indexes.setQuick(index, indexes.getQuick(i));
            }
            if (expressions != null) {
                expressions.setQuick(index, expressions.getQuick(i));
            }
            if (updateTypes != null) {
                updateTypes.setQuick(index, updateTypes.getQuick(i));
            }
            if (keys != null && i < keyCount) {
                keys.setQuick(keptKeyCount++, keys.getQuick(i));
            }
            if (aggregates != null && i >= keyCount) {
                aggregates.setQuick(index - keptKeyCount, aggregates.getQuick(i - keyCount));
            }
        }
        output.retain(retainedColumnIndexes);
        if (indexes != null) {
            indexes.setPos(output.getColumnCount());
        }
        if (updateTypes != null) {
            updateTypes.setPos(output.getColumnCount());
        }
        if (expressions != null) {
            for (int i = output.getColumnCount(), n = expressions.size(); i < n; i++) {
                expressions.setQuick(i, null);
            }
            expressions.setPos(output.getColumnCount());
        }
        if (keys != null) {
            keys.set(keptKeyCount, keys.size(), null);
            keys.setPos(keptKeyCount);
            grouping.setBucketKeyIndex(bucketKeyIndex);
        }
        if (aggregates != null) {
            while (aggregates.size() > output.getColumnCount() - keptKeyCount) {
                aggregates.popLast();
            }
        }
    }

    private void selectProjectOutputs(ProjectPlan project) {
        childInputIds.clear();
        retainedProjectOutputIds.clear();
        final OutputSchema input = project.getChild().getOutput();
        for (int i = 0, n = input.getColumnCount(); i < n; i++) {
            childInputIds.add(input.getColumnId(i));
        }
        final OutputSchema output = project.getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final int columnId = output.getColumnId(i);
            if (requiredColumnIds.contains(columnId)) {
                retainedProjectOutputIds.add(columnId);
            }
        }
        columnReads.collectInputReads(project);
        // Closure adds both input reads and projection aliases. Only aliases need extra output slots;
        // keep raw inputs in requiredColumnIds for the child, without forwarding unused copies.
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final int columnId = output.getColumnId(i);
            if (requiredColumnIds.contains(columnId) && !childInputIds.contains(columnId)) {
                retainedProjectOutputIds.add(columnId);
            }
        }
        // pruneOutput consumes this selection before recursion reuses either scratch set.
    }

    private void pruneUnionAll(SetOperationPlan plan) throws SqlException {
        retainedColumnIndexes.clear();
        retainedColumns.clear();
        final OutputSchema output = plan.getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (requiredColumnIds.contains(output.getColumnId(i))) {
                retainColumn(i);
            }
        }
        if (retainedColumnIndexes.size() == output.getColumnCount()) {
            return;
        }
        // Build both edges before recursion reuses the retained-ordinal list.
        for (int i = 0; i < plan.inputCount(); i++) {
            final LogicalPlan input = plan.inputAt(i);
            final OutputSchema inputSchema = input.getOutput();
            if (input instanceof ProjectPlan branch && !branch.hasUpdateConversions()
                    && inputSchema.getColumnCount() == output.getColumnCount() && !readsDroppedColumn(branch)) {
                permuteProjection(branch);
                continue;
            }
            final ProjectPlan projection = narrowingProjects.next().of(input, input.getPosition());
            for (int k = 0, n = retainedColumnIndexes.size(); k < n; k++) {
                final int index = retainedColumnIndexes.getQuick(k);
                final int columnId = inputSchema.getColumnId(index);
                final int type = inputSchema.getColumnType(index);
                final int position = input instanceof ProjectPlan projected
                        ? projected.getExpressions().getQuick(index).getPosition() : input.getPosition();
                projection.getExpressions().add(context.column(columnId, type, position));
                // This edge only narrows an existing relation: pass through its
                // column identities, without defining new expression occurrences.
                projection.getOutput().addColumnFrom(inputSchema, index);
            }
            plan.replaceInput(i, projection);
        }
        plan.retainColumns(retainedColumnIndexes, remappedSymbolColumns);
        output.retain(retainedColumnIndexes);
        SetOperationCasts.recordCasts(plan);
    }

    /**
     * A kept column can read an earlier column of the same projection by alias.
     */
    private boolean readsDroppedColumn(ProjectPlan project) {
        walkedOutput = project.getOutput();
        try {
            for (int i = 0, n = retainedColumnIndexes.size(); i < n; i++) {
                if (!project.getExpressions().getQuick(retainedColumnIndexes.getQuick(i)).walk(droppedColumnCheck)) {
                    return true;
                }
            }
            return false;
        } finally {
            walkedOutput = null;
        }
    }

    private void removeCountInputProjections(AggregatePlan aggregate) {
        UnaryPlan boundary = null;
        LogicalPlan input = aggregate.getChild();
        while (true) {
            // Only the fused consumer of a HORIZON JOIN reads the join directly, and a shared producer must stay intact.
            if (input instanceof ProjectPlan project && !project.isSharedProducer() && LogicalPlans.isColumnProjection(project)
                    && !(project.getChild() instanceof HorizonJoinPlan horizon && horizon.getConsumer() == HorizonJoinPlan.Consumer.PROJECTION)) {
                projectionMerge.absorbColumnProject(aggregate, project, boundary);
            } else if (input instanceof LimitPlan limit) {
                boundary = limit;
            } else {
                return;
            }
            input = boundary == null ? aggregate.getChild() : boundary.getChild();
        }
    }

    private void removeOrderedAggregateInputProjection(AggregatePlan aggregate) {
        while (true) {
            LogicalPlan candidate = aggregate.getChild();
            UnaryPlan boundary = null;
            while (candidate instanceof LimitPlan limit) {
                boundary = limit;
                candidate = limit.getChild();
            }
            if (!(candidate instanceof ProjectPlan project) || project.isSharedProducer()) {
                return;
            }
            final LogicalPlan input = project.getChild();
            if (project.hasTimestampDeclaration() || !LogicalPlans.isColumnProjection(project)
                    || project.getExpressions().size() != input.getOutput().getColumnCount()
                    || !(input instanceof SortPlan) && !(input instanceof LimitPlan)) {
                return;
            }
            for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
                final ColumnExpression column = (ColumnExpression) project.getExpressions().getQuick(i);
                final int index = input.getOutput().getColumnIndexById(column.getColumnId());
                if (index != i || !Chars.equals(project.getOutput().getColumnName(i), input.getOutput().getColumnName(index))) {
                    return;
                }
            }
            projectionMerge.absorbColumnProject(aggregate, project, boundary);
        }
    }

    /**
     * Replaces a window that computes no column a consumer reads with its input, which prunes in the window's place.
     */
    private void removeWindow(WindowPlan window) throws SqlException {
        final LogicalPlan input = window.getChild();
        final int depth = pruneAncestors.size();
        if (depth >= 2) {
            pruneAncestors.getQuick(depth - 2).replaceInput(window, input);
        } else {
            prunedRoot = input;
        }
        pruneAncestors.setQuick(depth - 1, input);
        pruneColumns0(input);
    }

    /**
     * Requires from each shared plan the columns that the query reads through the shared reads of it: the walk may prune
     * the plan before it reaches a read.
     */
    private void requireSharedColumns() {
        for (int i = 0, n = sharedReads.size(); i < n; i++) {
            final SharedReadPlan read = sharedReads.getQuick(i);
            final OutputSchema output = read.getOutput();
            for (int k = 0, m = output.getColumnCount(); k < m; k++) {
                if (sharedReadIds.contains(output.getColumnId(k))) {
                    requiredColumnIds.add(read.getTargetColumnIds().getQuick(k));
                }
            }
        }
    }

    /**
     * Requires from any input of {@code join} the columns that a {@link SourceReadPlan} targets on it before the join
     * prunes its inputs: a leading hint in the batch engine can place a source read in an earlier step than its target.
     */
    private void requireSourceColumns(JoinPlan join) {
        if (sourceReads.size() == 0) {
            return;
        }
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int i = 0, n = sourceReads.size(); i < n; i++) {
            final SourceReadPlan read = sourceReads.getQuick(i);
            if (ordered.indexOf(read.getSource()) >= 0) {
                requiredColumnIds.addAll(read.getTargetColumnIds());
            }
        }
    }

    private void retainColumn(int index) {
        if (!retainedColumns.getAndSet(index)) {
            retainedColumnIndexes.add(index);
        }
    }

    /**
     * A grouping key stays in the aggregate output anyway; dropping its selection only adds a remapping.
     */
    private void retainGroupingKeys(ProjectPlan project) {
        final LogicalPlan input = LogicalPlans.skipFilters(project.getChild());
        if (project != joinInputPlan || !(input instanceof AggregatePlan aggregate) || !LogicalPlans.isColumnProjection(project)) {
            return;
        }
        final int keyCount = aggregate.getGroupingExpressions().size();
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            final int index = aggregate.getOutput().getColumnIndexById(((ColumnExpression) project.getExpressions().getQuick(i)).getColumnId());
            if (index >= 0 && index < keyCount) {
                requiredColumnIds.add(project.getOutput().getColumnId(i));
            }
        }
    }

    private void retainReferencedColumns(BoundExpression expression, OutputSchema output) {
        walkedOutput = output;
        try {
            expression.walk(referencedColumnRetainer);
        } finally {
            walkedOutput = null;
        }
    }
}
