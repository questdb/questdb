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

import io.questdb.ParanoiaState;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.DomainReadPlan;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.HorizonJoinSlave;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.PlanFactRecorder;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.UnnestSpec;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;

/**
 * Copies plan subtrees before physical planning and renames the columns plan nodes read. {@link #copy} copies the facts
 * of the nodes but the physical facts only physical planning records, see
 * {@link io.questdb.griffin.plan.logical.PlanStage}, and gives every column the subtree defines a fresh id, while
 * references to columns defined outside it keep theirs; under {@link ParanoiaState#PLAN_PARANOIA_MODE} it compares the
 * copy with the source fact by fact, see {@link PlanFactRecorder}, so that a fact the source carries and the copy lacks
 * fails the copy; {@link #remap}
 * renames, in place, the columns and outer columns one node reads and forwards. Plan nodes come from the
 * statement's plan-node pools, expressions from the level's {@link BoundExpressionRewriter} and column ids from the
 * {@link OptimiserContext} allocator, so copies live as long as the original; a changed expression is a fresh
 * description, unchanged ones are shared. A copied source read reads the copy of its source when the subtree holds
 * the source, else the source itself, and a copied domain read reads the copy of its producer when the subtree holds
 * the producer, else the producer itself.
 */
final class LogicalPlanCopier implements PlanExpressionVisitor, Mutable {
    private final IntIntHashMap columnIds;
    private final OptimiserContext context;
    private final PlanFactRecorder copiedFacts = ParanoiaState.PLAN_PARANOIA_MODE ? new PlanFactRecorder() : null;
    private final ObjList<JoinInput> copiedInputs = new ObjList<>();
    private final ObjList<AggregatePlan> copiedProducers = new ObjList<>();
    private final ObjList<DomainReadPlan> copiedReads = new ObjList<>();
    private final ObjList<SourceReadPlan> copiedSourceReads = new ObjList<>();
    private final PlanVisitor nodeColumnIds = this::assignNodeColumnIds;
    private final ObjList<JoinInput> originalInputs = new ObjList<>();
    private final ObjList<AggregatePlan> originalProducers = new ObjList<>();
    private final PlanNodePools planNodes;
    private final PlanFactRecorder sourceFacts = ParanoiaState.PLAN_PARANOIA_MODE ? new PlanFactRecorder() : null;
    private IntIntHashMap remappedIds;

    LogicalPlanCopier(OptimiserContext context, PlanNodePools planNodes, IntIntHashMap columnIds) {
        this.context = context;
        this.planNodes = planNodes;
        this.columnIds = columnIds;
    }

    @Override
    public void clear() {
        clearCopies();
        remappedIds = null;
    }

    @Override
    public int visitColumnId(int columnId, int position) {
        return remapColumnId(columnId, remappedIds);
    }

    @Override
    public BoundExpression visitExpression(BoundExpression expression) {
        return context.getRewriter().remapColumns(expression, remappedIds);
    }

    private static int remapColumnId(int columnId, IntIntHashMap columnIds) {
        final int remapped = columnId < 0 ? -1 : columnIds.get(columnId);
        return remapped < 0 ? columnId : remapped;
    }

    private static void remapColumnIds(IntList ids, IntIntHashMap columnIds) {
        for (int i = 0, n = ids.size(); i < n; i++) {
            ids.setQuick(i, remapColumnId(ids.getQuick(i), columnIds));
        }
    }

    private static void remapOutput(OutputSchema output, IntIntHashMap columnIds) {
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            output.setColumnId(i, remapColumnId(output.getColumnId(i), columnIds));
        }
    }

    private void assignColumnIds(OutputSchema output) {
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final int columnId = output.getColumnId(i);
            if (columnIds.keyIndex(columnId) > -1) {
                columnIds.put(columnId, context.newColumnId());
            }
        }
    }

    private int assignNodeColumnIds(LogicalPlan plan) {
        if (plan instanceof JoinPlan join) {
            for (int i = 0, n = join.getInputs().size(); i < n; i++) {
                final UnnestSpec unnest = join.getInputs().getQuick(i).getUnnest();
                if (unnest != null) {
                    assignColumnIds(unnest.getOutput());
                }
            }
        }
        assignColumnIds(plan.getOutput());
        return TreeWalk.CONTINUE;
    }

    private void clearCopies() {
        copiedInputs.clear();
        copiedProducers.clear();
        copiedReads.clear();
        copiedSourceReads.clear();
        originalInputs.clear();
        originalProducers.clear();
    }

    private AggregatePlan cloneAggregate(AggregatePlan aggregate) {
        final AggregatePlan clone = planNodes.aggregates.next().of(aggregate.getChild(), aggregate.getPosition());
        cloneGrouping(aggregate, clone);
        clone.getGroupingSets().addAll(aggregate.getGroupingSets());
        if (aggregate.getReaderCount() > 0) {
            originalProducers.add(aggregate);
            copiedProducers.add(clone);
        }
        return clone;
    }

    private FillPlan cloneFill(FillPlan fill) {
        final FillPlan clone = planNodes.fills.next().of(fill.getChild(), fill.getPosition());
        clone.getModes().addAll(fill.getModes());
        clone.getSourceColumnIds().addAll(fill.getSourceColumnIds());
        clone.getTargetColumnIds().addAll(fill.getTargetColumnIds());
        clone.getTokens().addAll(fill.getTokens());
        clone.getValues().addAll(fill.getValues());
        clone.setFrom(fill.getFrom());
        clone.setTo(fill.getTo());
        clone.setOffset(fill.getOffset());
        clone.setTimezone(fill.getTimezone());
        clone.setPeriod(fill.getStride(), fill.getPeriodUnit(), fill.getPeriodUnitPosition());
        clone.setTimestampColumnId(fill.getTimestampColumnId());
        return clone;
    }

    private void cloneGrouping(GroupingPlan grouping, GroupingPlan clone) {
        clone.getAggregates().addAll(grouping.getAggregates());
        clone.getGroupingExpressions().addAll(grouping.getGroupingExpressions());
        clone.setConstantLeadingGroupBy(grouping.hasConstantLeadingGroupBy());
        clone.setDirectTableInput(grouping.hasDirectTableInput());
        clone.setExplicitGrouping(grouping.hasExplicitGrouping());
        clone.setKeySpellingKept(grouping.hasKeySpellingKept());
        clone.setBucketKeyIndex(grouping.getBucketKeyIndex());
        clone.setOffset(grouping.getOffset());
        clone.setTimezone(grouping.getTimezone());
        clone.setPeriod(grouping.getPeriodToken(), grouping.getStride(), grouping.getPeriodPosition(),
                grouping.getPeriodUnit(), grouping.getPeriodUnitPosition());
        clone.setTimestampColumnId(grouping.getTimestampColumnId());
    }

    private HorizonJoinPlan cloneHorizonJoin(HorizonJoinPlan horizon) {
        final HorizonJoinPlan clone = planNodes.horizonJoinPlans.next().of(horizon.getMaster(), horizon.getMasterAlias(),
                horizon.getHorizonAlias(), horizon.getPosition());
        clone.setConsumer(horizon.getConsumer());
        clone.getOffsets().addAll(horizon.getOffsets());
        clone.getOffsetValues().addAll(horizon.getOffsetValues());
        for (int i = 0, n = horizon.getSlaves().size(); i < n; i++) {
            final HorizonJoinSlave slave = horizon.getSlaves().getQuick(i);
            final HorizonJoinSlave slaveClone = planNodes.horizonJoinSlaves.next().of(slave.getInput(), slave.getAlias(), slave.getPosition());
            for (int k = 0, m = slave.getKeys().size(); k < m; k++) {
                final JoinKey key = slave.getKeys().getQuick(k);
                slaveClone.addKey(key.getMasterColumnId(), key.getSlaveColumnId(), key.getPosition());
            }
            slaveClone.setTableSource(slave.isTableSource());
            clone.getSlaves().add(slaveClone);
        }
        return clone;
    }

    private JoinPlan cloneJoin(JoinPlan join) {
        final JoinPlan clone = planNodes.joins.next().of(join.getPosition());
        for (int i = 0, n = join.getInputs().size(); i < n; i++) {
            clone.getInputs().add(cloneJoinInput(join.getInputs().getQuick(i)));
        }
        for (int i = 0, n = join.getOrderedInputs().size(); i < n; i++) {
            clone.getOrderedInputs().add(copiedInputs.getQuick(originalInputs.indexOf(join.getOrderedInputs().getQuick(i))));
        }
        clone.getFilterConjuncts().addAll(join.getFilterConjuncts());
        clone.getFilterConjunctOrigins().addAll(join.getFilterConjunctOrigins());
        clone.setExplicitTimestamp(join.hasExplicitTimestamp());
        clone.setLeadingCrossJoinFixed(join.isLeadingCrossJoinFixed());
        return clone;
    }

    private JoinInput cloneJoinInput(JoinInput input) {
        final JoinInput clone = planNodes.joinInputs.next();
        if (input.getUnnest() != null) {
            clone.ofUnnest(cloneUnnest(input.getUnnest()), input.getBindingAlias(), input.getPosition());
        } else {
            clone.of(input.getInput(), input.getJoinType(), input.getBindingAlias(), input.getPosition());
        }
        clone.getOutput().copyFrom(input.getOutput());
        for (int i = 0, n = input.getKeys().size(); i < n; i++) {
            final JoinKey key = input.getKeys().getQuick(i);
            clone.addKey(key.getMasterColumnId(), key.getSlaveColumnId(), key.getMasterName(), key.getSlaveName(), key.getPosition());
        }
        clone.setHints(input.getHints());
        clone.setSubquery(input.isSubquery());
        clone.setKeyFilter(input.getKeyFilter());
        clone.setNullExtension(input.getNullExtension());
        clone.setOnResidual(input.getOnResidual());
        clone.setPostJoinFilter(input.getPostJoinFilter());
        clone.setToleranceInterval(input.getToleranceInterval());
        originalInputs.add(input);
        copiedInputs.add(clone);
        if (sourceFacts != null) {
            sourceFacts.pair(input, clone);
        }
        return clone;
    }

    private LogicalPlan cloneNode(LogicalPlan plan) {
        final LogicalPlan clone = switch (plan) {
            case ScanPlan scan -> cloneScan(scan);
            case FunctionSourcePlan source -> context.getFunctionSources().copy(source);
            case FilterPlan filter ->
                    planNodes.filters.next().of(filter.getChild(), filter.getPredicate(), filter.getPosition());
            case ProjectPlan project -> cloneProject(project);
            case SampleByPlan sampleBy -> cloneSampleBy(sampleBy);
            case AggregatePlan aggregate -> cloneAggregate(aggregate);
            case FillPlan fill -> cloneFill(fill);
            case WindowPlan window -> cloneWindow(window);
            case DistinctPlan distinct -> planNodes.distincts.next().of(distinct.getChild(), distinct.getPosition());
            case DomainReadPlan read -> {
                final DomainReadPlan readClone = planNodes.domainReads.next().of(read.getProducer(), read.getPosition());
                readClone.getProducerColumnIds().addAll(read.getProducerColumnIds());
                copiedReads.add(readClone);
                yield readClone;
            }
            case SourceReadPlan read -> {
                final SourceReadPlan readClone = planNodes.sourceReads.next().of(read.getSource(), read.getPosition());
                readClone.getSourceColumnIds().addAll(read.getSourceColumnIds());
                copiedSourceReads.add(readClone);
                planNodes.recordSharedSource();
                yield readClone;
            }
            case LatestByPlan latest -> {
                final LatestByPlan latestClone = planNodes.latestByPlans.next().of(latest.getChild(), latest.getTimestampColumnId(), latest.getPosition());
                latestClone.getKeyColumnIds().addAll(latest.getKeyColumnIds());
                latestClone.setTimestampOrderInherited(latest.isTimestampOrderInherited());
                yield latestClone;
            }
            case JoinPlan join -> cloneJoin(join);
            case WindowJoinPlan windowJoin -> cloneWindowJoin(windowJoin);
            case HorizonJoinPlan horizon -> cloneHorizonJoin(horizon);
            case SetOperationPlan operation -> {
                final SetOperationPlan operationClone = planNodes.setOperations.next().of(operation.getLeft(), operation.getRight(),
                        operation.getOperation(), operation.getPosition(), operation.getRightPosition(), operation.isSymbolRestorationRequired());
                operationClone.getCastTypes().addAll(operation.getCastTypes());
                operationClone.setCastRequired(operation.isCastRequired());
                operationClone.getSymbolColumns().addAll(operation.getSymbolColumns());
                operationClone.setRequestedOrder(operation.getRequestedOrderColumnId(), operation.getRequestedOrderDirection());
                yield operationClone;
            }
            case SortPlan sort -> cloneSort(sort);
            case LimitPlan limit ->
                    planNodes.limits.next().of(limit.getChild(), limit.getLo(), limit.getHi(), limit.getPosition());
        };
        clone.getOutput().copyFrom(plan.getOutput());
        return clone;
    }

    private ProjectPlan cloneProject(ProjectPlan project) {
        final ProjectPlan clone = planNodes.projects.next().of(project.getChild(), project.getPosition());
        clone.getExpressions().addAll(project.getExpressions());
        if (project.hasTimestampDeclaration()) {
            clone.markTimestampDeclaration();
        }
        if (project.isImplied()) {
            clone.markImplied();
        }
        clone.getRequestedOrder().copyFrom(project.getRequestedOrder());
        clone.setRequestedOrderColumnId(project.getRequestedOrderColumnId());
        return clone;
    }

    private SampleByPlan cloneSampleBy(SampleByPlan sampleBy) {
        final SampleByPlan clone = planNodes.sampleByPlans.next().of(sampleBy.getChild(), sampleBy.getPosition());
        cloneGrouping(sampleBy, clone);
        clone.getFillModes().addAll(sampleBy.getFillModes());
        clone.getFillValues().addAll(sampleBy.getFillValues());
        clone.setBucket(sampleBy.getBucket());
        clone.setFrom(sampleBy.getFrom());
        clone.setTo(sampleBy.getTo());
        clone.setFillInput(sampleBy.isFillInput());
        clone.setJoinInput(sampleBy.isJoinInput());
        clone.setTimestampRequired(sampleBy.isTimestampRequired());
        return clone;
    }

    private ScanPlan cloneScan(ScanPlan scan) {
        final ScanPlan clone = planNodes.scans.next().of(scan.getTableToken(), scan.getMetadataVersion(), scan.getPosition(), scan.isUpdate());
        clone.getIndexedColumnIds().addAll(scan.getIndexedColumnIds());
        clone.getReferencedColumnIndexes().addAll(scan.getReferencedColumnIndexes());
        clone.getReferencedColumnNames().addAll(scan.getReferencedColumnNames());
        clone.getReferencedColumnPositions().addAll(scan.getReferencedColumnPositions());
        clone.getSourceColumnIndexes().addAll(scan.getSourceColumnIndexes());
        if (scan.isExpiringRead()) {
            clone.markExpiringRead();
        }
        clone.setHints(scan.getHints());
        if (scan.isSequencedUpdate()) {
            clone.markSequencedUpdate();
        }
        clone.setRandomAccess(scan.isRandomAccess());
        clone.setNativeTimestamp(scan.getNativeTimestampColumnId(), scan.getNativeTimestampType());
        clone.setView(scan.getViewName(), scan.getViewPosition(), scan.getViewDefinition(), scan.isViewReadOverridden());
        clone.getOverriddenReadLenders().addAll(scan.getOverriddenReadLenders());
        clone.getRequestedOrder().copyFrom(scan.getRequestedOrder());
        clone.setLimit(scan.getLimitLo(), scan.getLimitHi());
        clone.setRewound(scan.isRewound());
        clone.setRowOrder(scan.getRowOrder());
        clone.setScanDirection(scan.getScanDirection());
        return clone;
    }

    private SortPlan cloneSort(SortPlan sort) {
        final SortPlan clone = planNodes.sorts.next().of(sort.getChild(), sort.getPosition());
        clone.getColumnIds().addAll(sort.getColumnIds());
        clone.getDirections().addAll(sort.getDirections());
        if (!sort.isLimited()) {
            clone.markUnlimited();
        }
        return clone;
    }

    private UnnestSpec cloneUnnest(UnnestSpec unnest) {
        final UnnestSpec clone = planNodes.unnestSpecs.next().of(unnest.isStandalone(), unnest.hasOrdinality());
        clone.getColumnAliases().addAll(unnest.getColumnAliases());
        clone.getExpressions().addAll(unnest.getExpressions());
        clone.getJsonColumnNames().addAll(unnest.getJsonColumnNames());
        clone.getJsonColumnTypes().addAll(unnest.getJsonColumnTypes());
        clone.getOutput().copyFrom(unnest.getOutput());
        return clone;
    }

    private WindowPlan cloneWindow(WindowPlan window) {
        final WindowPlan clone = planNodes.windowPlans.next().of(window.getChild(), window.getPosition());
        clone.getFunctions().addAll(window.getFunctions());
        for (int i = 0, n = window.getSpecs().size(); i < n; i++) {
            final WindowSpec spec = window.getSpecs().getQuick(i);
            final WindowSpec specClone = planNodes.windowSpecs.next().ofFrame(spec);
            specClone.getPartitionBy().addAll(spec.getPartitionBy());
            specClone.getOrderByColumnIds().addAll(spec.getOrderByColumnIds());
            specClone.getOrderByDirections().addAll(spec.getOrderByDirections());
            specClone.getOrderByNames().addAll(spec.getOrderByNames());
            specClone.getOrderByPositions().addAll(spec.getOrderByPositions());
            clone.getSpecs().add(specClone);
        }
        clone.getFunctionColumnIds().addAll(window.getFunctionColumnIds());
        clone.getQueryOrder().copyFrom(window.getQueryOrder());
        if (window.isSelectOrdered()) {
            clone.markSelectOrdered();
        }
        return clone;
    }

    private WindowJoinPlan cloneWindowJoin(WindowJoinPlan windowJoin) {
        final WindowJoinPlan clone = planNodes.windowJoinPlans.next().of(windowJoin.getMaster(), windowJoin.getPosition());
        for (int i = 0, n = windowJoin.getSteps().size(); i < n; i++) {
            final WindowJoinStep step = windowJoin.getSteps().getQuick(i);
            final WindowJoinStep stepClone = planNodes.windowJoinSteps.next().of(step.getSlave(), step.getMasterAlias(), step.getSlaveAlias(),
                    step.isIncludePrevailing(), step.getPosition());
            stepClone.getAggregateColumnIds().addAll(step.getAggregateColumnIds());
            stepClone.getAggregates().addAll(step.getAggregates());
            stepClone.getMasterScope().copyFrom(step.getMasterScope());
            stepClone.getScope().copyFrom(step.getScope());
            stepClone.setFilter(step.getFilter());
            stepClone.setLo(step.getLo(), step.getLoExpression(), step.getLoSign(), step.getLoTimeUnit(), step.getLoPosition());
            stepClone.setHi(step.getHi(), step.getHiExpression(), step.getHiSign(), step.getHiTimeUnit(), step.getHiPosition());
            stepClone.setTableSource(step.isTableSource());
            clone.getSteps().add(stepClone);
            if (sourceFacts != null) {
                sourceFacts.pair(step, stepClone);
            }
        }
        clone.setEmpty(windowJoin.isEmpty());
        return clone;
    }

    private LogicalPlan copyTree(LogicalPlan plan) {
        final LogicalPlan copy = cloneNode(plan);
        if (sourceFacts != null) {
            sourceFacts.pair(plan, copy);
        }
        remap(copy, columnIds);
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            copy.replaceInput(i, copyTree(plan.inputAt(i)));
        }
        return copy;
    }

    private void shareCopiedSources() {
        for (int i = 0, n = copiedSourceReads.size(); i < n; i++) {
            final SourceReadPlan read = copiedSourceReads.getQuick(i);
            final int index = originalInputs.indexOf(read.getSource());
            if (index > -1) {
                read.setSource(copiedInputs.getQuick(index));
            }
        }
        for (int i = 0, n = copiedReads.size(); i < n; i++) {
            final DomainReadPlan read = copiedReads.getQuick(i);
            final int index = originalProducers.indexOf(read.getProducer());
            if (index > -1) {
                read.setProducer(copiedProducers.getQuick(index));
            }
            read.getProducer().addReader();
        }
    }

    /**
     * Copies the subtree, giving the columns it defines fresh ids.
     */
    LogicalPlan copy(LogicalPlan plan) {
        columnIds.clear();
        clearCopies();
        if (sourceFacts != null) {
            sourceFacts.rename(columnIds);
        }
        plan.walkBottomUp(nodeColumnIds);
        final LogicalPlan copy = copyTree(plan);
        shareCopiedSources();
        if (sourceFacts != null) {
            PlanVerifier.verifyCopy(plan, copy, sourceFacts, copiedFacts);
        }
        return copy;
    }

    /**
     * Copies the join as {@link #copy} does, but reads the rows of each input {@code readInputs} holds through a source
     * read of the input, which pairs a column of its own with each output column of the input, instead of copying the
     * input's plan, see {@link SourceReadPlan}.
     */
    JoinPlan copyReadingInputs(JoinPlan join, ObjList<JoinInput> readInputs) {
        columnIds.clear();
        clearCopies();
        if (sourceFacts != null) {
            sourceFacts.rename(columnIds);
        }
        final ObjList<JoinInput> inputs = join.getInputs();
        for (int i = 0, n = inputs.size(); i < n; i++) {
            final LogicalPlan input = inputs.getQuick(i).getInput();
            if (input != null) {
                if (readInputs.indexOf(inputs.getQuick(i)) > -1) {
                    assignColumnIds(input.getOutput());
                } else {
                    input.walkBottomUp(nodeColumnIds);
                }
            }
        }
        assignNodeColumnIds(join);
        final JoinPlan copy = (JoinPlan) cloneNode(join);
        remap(copy, columnIds);
        for (int i = 0, n = inputs.size(); i < n; i++) {
            final JoinInput input = inputs.getQuick(i);
            final LogicalPlan plan = input.getInput();
            if (plan == null) {
                continue;
            }
            copy.getInputs().getQuick(i).setInput(readInputs.indexOf(input) > -1 ? readInput(input) : copyTree(plan));
        }
        copy.getOutput().setTimestampColumnId(LogicalPlans.joinTimestampColumnId(copy, copy.getOrderedInputs().size()));
        shareCopiedSources();
        if (sourceFacts != null) {
            for (int i = 0, n = inputs.size(); i < n; i++) {
                final JoinInput input = inputs.getQuick(i);
                if (input.getInput() != null && readInputs.indexOf(input) < 0) {
                    PlanVerifier.verifyCopy(input.getInput(), copy.getInputs().getQuick(i).getInput(), sourceFacts, copiedFacts);
                }
            }
        }
        return copy;
    }

    /**
     * A source read of every output column of the input, under the ids {@link #copyReadingInputs} gave them.
     */
    private SourceReadPlan readInput(JoinInput input) {
        final SourceReadPlan read = planNodes.sourceReads.next().of(input, input.getPosition());
        final OutputSchema output = input.getInput().getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final int columnId = output.getColumnId(i);
            read.getOutput().add(remapColumnId(columnId, columnIds), output.getColumnName(i), output.getColumnType(i), output.isVisible(i));
            read.getSourceColumnIds().add(columnId);
        }
        planNodes.recordSharedSource();
        return read;
    }

    /**
     * Renames, in the node itself, every column and outer column it reads or defines that the map holds; the inputs
     * are not visited. Columns the node defines keep their ids unless the map holds them.
     */
    void remap(LogicalPlan plan, IntIntHashMap columnIds) {
        final IntIntHashMap previous = remappedIds;
        remappedIds = columnIds;
        try {
            plan.visitReads(this);
        } finally {
            remappedIds = previous;
        }
        switch (plan) {
            case ScanPlan scan -> {
                remapColumnIds(scan.getIndexedColumnIds(), columnIds);
                remapColumnIds(scan.getRequestedOrder().getColumnIds(), columnIds);
                scan.setNativeTimestamp(remapColumnId(scan.getNativeTimestampColumnId(), columnIds), scan.getNativeTimestampType());
            }
            case ProjectPlan project -> {
                remapColumnIds(project.getRequestedOrder().getColumnIds(), columnIds);
                project.setRequestedOrderColumnId(remapColumnId(project.getRequestedOrderColumnId(), columnIds));
            }
            case DomainReadPlan read -> remapColumnIds(read.getProducerColumnIds(), columnIds);
            case SourceReadPlan read -> remapColumnIds(read.getSourceColumnIds(), columnIds);
            case WindowPlan window -> {
                remapColumnIds(window.getFunctionColumnIds(), columnIds);
                remapColumnIds(window.getQueryOrder().getColumnIds(), columnIds);
            }
            case SetOperationPlan operation ->
                    operation.setRequestedOrder(remapColumnId(operation.getRequestedOrderColumnId(), columnIds), operation.getRequestedOrderDirection());
            case JoinPlan join -> {
                for (int i = 0, n = join.getInputs().size(); i < n; i++) {
                    final JoinInput input = join.getInputs().getQuick(i);
                    remapOutput(input.getOutput(), columnIds);
                    if (input.getUnnest() != null) {
                        remapOutput(input.getUnnest().getOutput(), columnIds);
                    }
                }
            }
            case WindowJoinPlan windowJoin -> {
                for (int i = 0, n = windowJoin.getSteps().size(); i < n; i++) {
                    final WindowJoinStep step = windowJoin.getSteps().getQuick(i);
                    remapColumnIds(step.getAggregateColumnIds(), columnIds);
                    remapOutput(step.getMasterScope(), columnIds);
                    remapOutput(step.getScope(), columnIds);
                }
            }
            default -> {
            }
        }
        remapOutput(plan.getOutput(), columnIds);
    }
}
