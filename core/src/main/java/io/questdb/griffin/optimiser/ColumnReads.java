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

import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.DomainReadPlan;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FillMode;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SharedReadPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The columns a plan reads, collected from the root's output down to the scans: a node keeps the output columns its
 * consumers read and those it computes for itself, see {@link #retainOutputs}, and reads the input columns that compute
 * them, see {@link #collectInputReads}. A walk collects a node once it has collected every consumer of the node, so the
 * read set then holds each output column of the node that the query reads. Column pruning removes the columns outside
 * the set, and join ordering lets a node require the designated timestamp of its input, and judges whether a join
 * input yields the same rows on every evaluation, only through the columns in it, so a computation that join ordering
 * finds unread is one that pruning removes.
 */
final class ColumnReads implements Mutable {
    private final ObjIntHashMap<SetOperationPlan> unionAllChain = new ObjIntHashMap<>();
    private final ObjList<SetOperationPlan> unionAllStack = new ObjList<>();
    private boolean hasSharedRead;
    private IntHashSet readColumnIds;
    private final ExpressionVisitor expressionReads = expression -> {
        if (expression instanceof ColumnExpression column) {
            readColumnIds.add(column.getColumnId());
        }
        return TreeWalk.CONTINUE;
    };
    private final PlanVisitor inputReads = plan -> {
        retainOutputs(plan);
        collectInputReads(plan);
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
            expression.walk(expressionReads);
            return expression;
        }
    };

    /**
     * True when the set operation and every set operation directly under it are UNION ALL, memoised in
     * {@link #unionAllChain} so a chain of N set operations takes O(N) time instead of O(N^2).
     */
    private boolean isUnionAllChain(SetOperationPlan plan) {
        final int cached = unionAllChain.get(plan);
        if (cached != -1) {
            return cached != 0;
        }
        final int base = unionAllStack.size();
        SetOperationPlan current = plan;
        boolean isChain = true;
        while (true) {
            final int entry = unionAllChain.get(current);
            if (entry != -1) {
                isChain = entry != 0;
                break;
            }
            if (current.getOperation() != SetOperationKind.UNION_ALL) {
                unionAllChain.put(current, 0);
                isChain = false;
                break;
            }
            if (current.getRight() instanceof SetOperationPlan right && !isUnionAllChain(right)) {
                unionAllStack.add(current);
                isChain = false;
                break;
            }
            unionAllStack.add(current);
            if (!(current.getLeft() instanceof SetOperationPlan left)) {
                break;
            }
            current = left;
        }
        final int value = isChain ? 1 : 0;
        for (int i = base, n = unionAllStack.size(); i < n; i++) {
            unionAllChain.put(unionAllStack.getQuick(i), value);
            unionAllStack.setQuick(i, null);
        }
        unionAllStack.setPos(base);
        return isChain;
    }

    /**
     * The timestamp a time series join binds its master by: one that a sort by another key hides stays read, since
     * order planning may drop that sort and expose it again.
     */
    private static int temporalMasterTimestampId(LogicalPlan master) {
        final int timestampId = master.getOutput().getTimestampColumnId();
        return timestampId < 0 ? LogicalPlans.unorderedTimestampColumnId(master) : timestampId;
    }

    @Override
    public void clear() {
        readColumnIds = null;
        unionAllChain.clear();
        unionAllStack.clear();
    }

    /**
     * Adds the input columns the plan reads to compute the output columns the read set holds, see
     * {@link LogicalPlan#visitOutputReads}. A projection column that reads an earlier column of the projection by alias
     * reads that column too, and so does a fill column the fill fills from another column.
     */
    void collectInputReads(LogicalPlan plan) {
        switch (plan) {
            case ScanPlan _, FunctionSourcePlan _, DomainReadPlan _, LimitPlan _ -> {
            }
            // A source read reads every column it pairs: a decorrelation domain groups by all of them.
            case SourceReadPlan read -> {
                hasSharedRead = true;
                readColumnIds.addAll(read.getTargetColumnIds());
            }
            case SharedReadPlan read -> {
                hasSharedRead = true;
                final OutputSchema output = read.getOutput();
                for (int i = 0, n = output.getColumnCount(); i < n; i++) {
                    if (readColumnIds.contains(output.getColumnId(i))) {
                        readColumnIds.add(read.getTargetColumnIds().getQuick(i));
                    }
                }
            }
            case SampleByPlan sample -> sample.visitReads(planReads);
            // The keys define the groups. A count reads no column: the rows it counts are those of its input, whatever
            // the input computes.
            case AggregatePlan aggregate -> readOutputs(aggregate, aggregate.getGroupingExpressions().size());
            case WindowPlan window -> {
                readOutputs(window, 0);
                final int timestampId = window.getChild().getOutput().getTimestampColumnId();
                if (timestampId >= 0) {
                    for (int i = 0, n = window.getFunctionColumnIds().size(); i < n; i++) {
                        if (readColumnIds.contains(window.getFunctionColumnIds().getQuick(i))) {
                            final FunctionExpression function = window.getFunctions().getQuick(i);
                            if ((function.getFunctionFlags() & BoundExpression.DESIGNATED_TIMESTAMP) != 0
                                    || WindowPlan.readsDesignatedTimestamp(function, window.getSpecs().getQuick(i))) {
                                readColumnIds.add(timestampId);
                                break;
                            }
                        }
                    }
                }
            }
            case JoinPlan join -> {
                final ObjList<JoinInput> steps = LogicalPlans.orderedSteps(join);
                for (int i = 0, n = steps.size(); i < n; i++) {
                    collectTimestampReads(steps, i);
                }
                if (join.hasDependentStep()) {
                    // Decorrelation rewrites the join and may re-read an input whole as a shared source.
                    for (int i = 0, n = steps.size(); i < n; i++) {
                        if (steps.getQuick(i).getInput() != null) {
                            readAllColumns(steps.getQuick(i).getSourceOutput());
                        }
                    }
                }
                join.visitReads(planReads);
            }
            case WindowJoinPlan windowJoin -> {
                readColumnIds.add(windowJoin.getMaster().getOutput().getTimestampColumnId());
                for (int i = 0, n = windowJoin.getSteps().size(); i < n; i++) {
                    readColumnIds.add(windowJoin.getSteps().getQuick(i).getSlave().getOutput().getTimestampColumnId());
                }
                windowJoin.visitReads(planReads);
            }
            case HorizonJoinPlan horizon -> {
                readColumnIds.add(temporalMasterTimestampId(horizon.getMaster()));
                for (int i = 0, n = horizon.getSlaves().size(); i < n; i++) {
                    readColumnIds.add(horizon.getSlaves().getQuick(i).getInput().getOutput().getTimestampColumnId());
                }
                horizon.visitReads(planReads);
            }
            case SetOperationPlan operation -> {
                if (isNarrowedUnionAll(operation)) {
                    readOutputs(operation, 0);
                } else {
                    // Set equality compares whole rows of every input.
                    for (int i = 0, n = operation.inputCount(); i < n; i++) {
                        readAllColumns(operation.inputAt(i).getOutput());
                    }
                }
            }
            case ProjectPlan project -> readOutputClosure(project);
            case FilterPlan filter -> filter.visitReads(planReads);
            case GuardedReadPlan read -> readOutputs(read, 0);
            case SortPlan sort -> sort.visitReads(planReads);
            case LatestByPlan latest -> {
                final LogicalPlan input = latest.getChild();
                final boolean isNativeScan = input instanceof ScanPlan
                        || input instanceof FilterPlan filter && filter.getChild() instanceof ScanPlan;
                if (latest.getTimestampColumnId() >= 0 && !isNativeScan) {
                    readColumnIds.add(latest.getTimestampColumnId());
                }
                readColumnIds.addAll(latest.getKeyColumnIds());
            }
            case FillPlan fill -> {
                readColumnIds.add(fill.getTimestampColumnId());
                LogicalPlan input = fill.getChild();
                while (input instanceof FilterPlan || input instanceof LimitPlan || input instanceof SortPlan) {
                    input = input.inputAt(0);
                }
                if (input instanceof GroupingPlan grouping) {
                    final OutputSchema groupOutput = grouping.getOutput();
                    final int keyCount = Math.min(grouping.getGroupingExpressions().size(), groupOutput.getColumnCount());
                    for (int i = 0; i < keyCount; i++) {
                        readColumnIds.add(groupOutput.getColumnId(i));
                    }
                }
                final IntList targets = fill.getTargetColumnIds();
                for (int i = 0, n = targets.size(); i < n; i++) {
                    if (fill.getModes().getQuick(i) == FillMode.KEY) {
                        readColumnIds.add(targets.getQuick(i));
                    }
                }
                readOutputClosure(fill);
            }
            // Every value contributes to tuple equality, including hidden columns.
            case DistinctPlan distinct -> readAllColumns(distinct.getChild().getOutput());
        }
    }

    /**
     * Adds the columns the expression reads, none for null.
     */
    void collectReads(@Nullable BoundExpression expression) {
        if (expression != null) {
            expression.walk(expressionReads);
        }
    }

    /**
     * Adds the columns that the step at {@code position} of the ordered steps of a join reads of the rows of the steps
     * before it and of its own input.
     */
    void collectStepReads(ObjList<JoinInput> steps, int position) {
        collectTimestampReads(steps, position);
        steps.getQuick(position).visitReads(planReads);
    }

    /**
     * True when the read set holds the column.
     */
    boolean isRead(int columnId) {
        return readColumnIds.contains(columnId);
    }

    /**
     * True when column pruning narrows the set operation to the columns its consumers read: a chain of UNION ALL.
     */
    boolean isNarrowedUnionAll(SetOperationPlan operation) {
        return operation.getOperation() == SetOperationKind.UNION_ALL && isUnionAllChain(operation);
    }

    /**
     * True when the aggregate computes only the count of its input rows.
     */
    boolean isRowCount(AggregatePlan aggregate) {
        return LogicalPlans.isCount(aggregate, readColumnIds);
    }

    /**
     * Collects into {@code readColumnIds} every column the plan reads: its output columns and, under them, the input
     * columns each plan reads to compute the columns it holds that are read.
     */
    void ofPlan(LogicalPlan root, IntHashSet readColumnIds) {
        of(root, readColumnIds);
        int readCount;
        do {
            // a walk may leave a shared plan before it reaches a read of the plan, which adds to its reads
            hasSharedRead = false;
            readCount = readColumnIds.size();
            root.walkTopDown(inputReads);
        } while (hasSharedRead && readColumnIds.size() > readCount);
        clear();
    }

    /**
     * Collects into {@code readColumnIds} the columns the source read reads from its source and, under the source, the
     * input columns each plan reads to compute the columns it holds that are read: whether the source yields the same
     * rows for the read when the generator builds it again depends on those alone, see
     * {@link SourceReadPlan.Shape#REREADABLE}.
     */
    void ofSourceRead(SourceReadPlan read, IntHashSet readColumnIds) {
        clear();
        this.readColumnIds = readColumnIds;
        readColumnIds.clear();
        readColumnIds.addAll(read.getTargetColumnIds());
        read.getTarget().walkTopDown(inputReads);
        clear();
    }

    /**
     * Starts a walk from the root, whose consumer reads all of its output columns, into the given read set.
     */
    void of(LogicalPlan root, IntHashSet readColumnIds) {
        clear();
        this.readColumnIds = readColumnIds;
        readColumnIds.clear();
        readAllColumns(root.getOutput());
    }

    /**
     * Starts a walk from a detached shared producer whose consumers read only {@code externalRequiredIds}.
     */
    void ofRequired(IntHashSet externalRequiredIds, IntHashSet readColumnIds) {
        clear();
        this.readColumnIds = readColumnIds;
        readColumnIds.clear();
        readColumnIds.addAll(externalRequiredIds);
    }

    /**
     * Adds the output columns the plan keeps whether or not a consumer reads them: an aggregate or a SAMPLE BY keeps its
     * grouping keys, which define its groups, and a projection keeps its declared designated timestamp. The SAMPLE BY
     * cursor buckets its rows whether or not a key outputs the bucket, so it keeps its bucket key only where its query
     * level reads the bucket, see {@link GroupingPlan#isSampleByBucketRead()}; a FILL(LINEAR) it performs keeps every
     * aggregate, since its fill values follow the aggregates by position.
     */
    void retainOutputs(LogicalPlan plan) {
        if (plan instanceof GroupingPlan grouping) {
            final OutputSchema output = grouping.getOutput();
            final int prunableKeyIndex = grouping instanceof SampleByPlan && !grouping.isSampleByBucketRead() ? grouping.getBucketKeyIndex() : -1;
            final int keyCount = grouping.getGroupingExpressions().size();
            for (int i = 0; i < keyCount; i++) {
                if (i != prunableKeyIndex) {
                    readColumnIds.add(output.getColumnId(i));
                }
            }
            if (grouping instanceof SampleByPlan sample && sample.getFillModes().size() > 0) {
                for (int i = keyCount, n = output.getColumnCount(); i < n; i++) {
                    readColumnIds.add(output.getColumnId(i));
                }
            }
        } else if (plan instanceof ProjectPlan project && project.hasTimestampDeclaration()) {
            readColumnIds.add(project.getOutput().getTimestampColumnId());
        }
    }

    /**
     * Adds the input columns that compute the output columns of the plan the read set holds, until the set holds every
     * column they read, an output column of the plan included: a projection column may read an earlier column of the
     * projection by alias, and a fill column the previous value of another column the fill fills.
     */
    private void readOutputClosure(LogicalPlan plan) {
        final OutputSchema output = plan.getOutput();
        for (int readCount = -1, count = readOutputCount(output); count != readCount; count = readOutputCount(output)) {
            readCount = count;
            readOutputs(plan, 0);
        }
    }

    private int readOutputCount(OutputSchema output) {
        int count = 0;
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (readColumnIds.contains(output.getColumnId(i))) {
                count++;
            }
        }
        return count;
    }

    /**
     * Adds the designated timestamps that a time series step at {@code position} of the ordered steps of a join binds
     * its rows by.
     */
    private void collectTimestampReads(ObjList<JoinInput> steps, int position) {
        final JoinInput step = steps.getQuick(position);
        if (step.getJoinType().isTemporal()) {
            readColumnIds.add(temporalMasterTimestampId(steps.getQuick(0).getInput()));
            readColumnIds.add(step.getInput().getOutput().getTimestampColumnId());
        }
    }

    private void readAllColumns(OutputSchema output) {
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            readColumnIds.add(output.getColumnId(i));
        }
    }

    /**
     * Adds the input columns that compute the first {@code keptCount} output columns of the plan and the output columns
     * the read set holds.
     */
    private void readOutputs(LogicalPlan plan, int keptCount) {
        final OutputSchema output = plan.getOutput();
        for (int i = output.getColumnCount() - 1; i >= 0; i--) {
            if (i < keptCount || readColumnIds.contains(output.getColumnId(i))) {
                plan.visitOutputReads(i, planReads);
            }
        }
    }
}
