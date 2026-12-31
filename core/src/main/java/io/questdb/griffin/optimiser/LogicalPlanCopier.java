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
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.DomainReadPlan;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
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
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ReadPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SharedReadPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.UnnestSpec;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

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
    private final ObjList<JoinInput> copiedInputs = new ObjList<>();
    private final ObjList<AggregatePlan> copiedProducers = new ObjList<>();
    private final ObjList<DomainReadPlan> copiedReads = new ObjList<>();
    private final ObjList<SourceReadPlan> copiedSourceReads = new ObjList<>();
    private final ObjList<JoinInput> originalInputs = new ObjList<>();
    private final ObjList<AggregatePlan> originalProducers = new ObjList<>();
    private final PlanNodePools planNodes;
    private @Nullable PlanFactRecorder copiedFacts;
    private int copyPosition;
    private boolean isVerifyingCopy;
    private IntIntHashMap remappedIds;
    private @Nullable PlanFactRecorder sourceFacts;

    LogicalPlanCopier(OptimiserContext context, PlanNodePools planNodes, IntIntHashMap columnIds) {
        this.context = context;
        this.planNodes = planNodes;
        this.columnIds = columnIds;
    }

    @Override
    public void clear() {
        columnIds.clear();
        clearCopies();
        if (sourceFacts != null) {
            sourceFacts.clear();
            copiedFacts.clear();
        }
        copyPosition = 0;
        isVerifyingCopy = false;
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

    /**
     * The input of {@code readInputs}, the inputs of the root join a copy reads instead of copying, whose plan is
     * {@code input}; null when there is none.
     */
    private static @Nullable JoinInput readInputOf(@Nullable ObjList<JoinInput> readInputs, LogicalPlan input) {
        if (readInputs != null) {
            for (int i = 0, n = readInputs.size(); i < n; i++) {
                final JoinInput readInput = readInputs.getQuick(i);
                if (readInput.getInput() == input) {
                    return readInput;
                }
            }
        }
        return null;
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
                final int newId = context.newColumnId();
                columnIds.put(columnId, newId);
                if (context.isNormalizedFloatKey(columnId)) {
                    context.markNormalizedFloatKey(newId);
                }
            }
        }
    }

    /**
     * Gives a fresh id to each column the subtree defines, inputs first; of an input of the root that
     * {@code readInputs} holds, which the copy reads, only to its output columns, which the read defines.
     */
    private void assignTreeColumnIds(LogicalPlan plan, @Nullable ObjList<JoinInput> readInputs) {
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            final LogicalPlan input = plan.inputAt(i);
            if (readInputOf(readInputs, input) != null) {
                assignColumnIds(input.getOutput());
            } else {
                assignTreeColumnIds(input, null);
            }
        }
        if (plan instanceof JoinPlan join) {
            for (int i = 0, n = join.getInputs().size(); i < n; i++) {
                final UnnestSpec unnest = join.getInputs().getQuick(i).getUnnest();
                if (unnest != null) {
                    assignColumnIds(unnest.getOutput());
                }
            }
        }
        assignColumnIds(plan.getOutput());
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
        clone.copyGroupingFrom(aggregate);
        clone.getGroupingSets().addAll(aggregate.getGroupingSets());
        clone.copyReadOutputColumnsFrom(aggregate);
        clone.setInputOrderKept(aggregate.isInputOrderKept());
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

    private HorizonJoinPlan cloneHorizonJoin(HorizonJoinPlan horizon) {
        final HorizonJoinPlan clone = planNodes.horizonJoinPlans.next().of(horizon.getMaster(), horizon.getMasterAlias(),
                horizon.getHorizonAlias(), horizon.getPosition());
        clone.setConsumer(horizon.getConsumer());
        clone.setNarrowed(horizon.isNarrowed());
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
        clone.setDomainCrossed(join.isDomainCrossed());
        clone.setLeadingCrossJoinFixed(join.isLeadingCrossJoinFixed());
        clone.setNarrowed(join.isNarrowed());
        clone.setOrderHinted(join.isOrderHinted());
        clone.setRuntimeFilterHint(join.getRuntimeFilterHint());
        for (int i = 0, n = join.getNestedGroups().size(); i < n; i++) {
            clone.getNestedGroups().add(copiedInputs.getQuick(originalInputs.indexOf(join.getNestedGroups().getQuick(i))));
        }
        context.getPlanHints().copyTarget(join, clone);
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
        clone.setDecorrelated(input.isDecorrelated());
        clone.setMasterNullingReduced(input.isMasterNullingReduced());
        clone.setReducedJoinType(input.getReducedJoinType());
        if (input.getExpressionSubquery() != null) {
            clone.setExpressionSubquery(input.getExpressionSubquery());
        } else {
            clone.setExpressionSubquery(input.isExpressionSubquery());
        }
        clone.setSubquery(input.isSubquery());
        clone.setWindowHinted(input.isWindowHinted());
        clone.setGroupByPlaced(input.isGroupByPlaced());
        clone.setHintedBuildSide(input.getHintedBuildSide());
        clone.setKeyFilter(input.getKeyFilter());
        clone.setNullExtension(input.getNullExtension());
        clone.setOnResidual(input.getOnResidual());
        clone.setPostJoinFilter(input.getPostJoinFilter());
        clone.setQbName(input.getQbName());
        clone.setToleranceInterval(input.getToleranceInterval());
        originalInputs.add(input);
        copiedInputs.add(clone);
        if (isVerifyingCopy) {
            sourceFacts.pair(input, clone);
        }
        return clone;
    }

    private LogicalPlan cloneNode(LogicalPlan plan) throws SqlException {
        context.recordCopiedNode(copyPosition);
        final LogicalPlan clone = switch (plan) {
            case ScanPlan scan -> cloneScan(scan);
            case FunctionSourcePlan source -> context.getFunctionSources().copy(source);
            case FilterPlan filter -> {
                final FilterPlan filterClone = planNodes.filters.next().of(filter.getChild(), filter.getPredicate(), filter.getPosition());
                filterClone.setLimitCount(filter.getLimitCount());
                if (filter.isHaving()) {
                    filterClone.markHaving();
                }
                yield filterClone;
            }
            case ProjectPlan project -> cloneProject(project);
            case SampleByPlan sampleBy -> cloneSampleBy(sampleBy);
            case AggregatePlan aggregate -> cloneAggregate(aggregate);
            case FillPlan fill -> cloneFill(fill);
            case WindowPlan window -> cloneWindow(window);
            case DistinctPlan distinct -> planNodes.distincts.next().of(distinct.getChild(), distinct.getPosition());
            case DomainReadPlan read -> {
                final DomainReadPlan readClone = planNodes.domainReads.next().of(read.getProducer(), read.getPosition());
                readClone.getTargetColumnIds().addAll(read.getTargetColumnIds());
                copiedReads.add(readClone);
                yield readClone;
            }
            case SharedReadPlan read -> {
                final SharedReadPlan readClone = planNodes.sharedReads.next().of(read.getTarget(), read.getPosition());
                readClone.getTargetColumnIds().addAll(read.getTargetColumnIds());
                yield readClone;
            }
            case SourceReadPlan read -> {
                final SourceReadPlan readClone = context.nextSourceRead(read.getSource(), read.getPosition());
                readClone.getTargetColumnIds().addAll(read.getTargetColumnIds());
                copiedSourceReads.add(readClone);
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
            case GuardedReadPlan read ->
                    planNodes.guardedReads.next().of(read.getFiltered(), read.getOpen(), read.getGuard(), read.getPosition());
            case SetOperationPlan operation -> {
                final SetOperationPlan operationClone = planNodes.setOperations.next().of(operation.getLeft(), operation.getRight(),
                        operation.getOperation(), operation.getPosition(), operation.getRightPosition(), operation.isSymbolRestorationRequired());
                operationClone.getCastTypes().addAll(operation.getCastTypes());
                operationClone.setCastRequired(operation.isCastRequired());
                operationClone.getSymbolColumns().addAll(operation.getSymbolColumns());
                operationClone.setRequestedOrder(operation.getRequestedOrderColumnId(), operation.getRequestedOrderDirection());
                operationClone.setRuntimeFilterHint(operation.getRuntimeFilterHint());
                yield operationClone;
            }
            case SortPlan sort -> cloneSort(sort);
            case LimitPlan limit ->
                    planNodes.limits.next().of(limit.getChild(), limit.getLo(), limit.getHi(), limit.getPosition());
        };
        clone.getOutput().copyFrom(plan.getOutput());
        clone.setRowOrder(plan.getRowOrder());
        if (plan.isMaterialized()) {
            clone.markMaterialized();
            clone.setMaterializedCteId(plan.getMaterializedCteId());
        }
        if (plan.isNotMaterialized()) {
            clone.markNotMaterialized();
        }
        return clone;
    }

    private ProjectPlan cloneProject(ProjectPlan project) {
        final ProjectPlan clone = planNodes.projects.next().of(project.getChild(), project.getPosition());
        clone.getExpressions().addAll(project.getExpressions());
        clone.getUpdateTargetTypes().addAll(project.getUpdateTargetTypes());
        if (project.hasTimestampDeclaration()) {
            clone.markTimestampDeclaration();
        }
        if (project.isTimestampSuppressed()) {
            clone.markTimestampSuppressed();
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
        clone.copyGroupingFrom(sampleBy);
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
        clone.setBindingAlias(scan.getBindingAlias());
        clone.setQbName(scan.getQbName());
        if (scan.isSequencedUpdate()) {
            clone.markSequencedUpdate();
        }
        if (scan.isRowIdKept()) {
            clone.markRowIdKept();
        }
        clone.setRandomAccess(scan.isRandomAccess());
        clone.setNativeTimestamp(scan.getNativeTimestampColumnId(), scan.getNativeTimestampType(), scan.getNativeTimestampSourceIndex());
        clone.setNativeTimestampColumnName(scan.getNativeTimestampColumnName());
        clone.setNativeTimestampUpperBound(scan.getNativeTimestampUpperBound());
        clone.getStorageOrder().copyFrom(scan.getStorageOrder());
        clone.setViewRead(scan.getViewRead());
        clone.getRequestedOrder().copyFrom(scan.getRequestedOrder());
        clone.setLimit(scan.getLimitLo(), scan.getLimitHi());
        clone.setRewound(scan.isRewound());
        if (scan.isRowIdRead()) {
            clone.markRowIdRead(scan.getRowIdFrameReader());
        }
        clone.setScanDirection(scan.getScanDirection());
        return clone;
    }

    private SortPlan cloneSort(SortPlan sort) {
        final SortPlan clone = planNodes.sorts.next().of(sort.getChild(), sort.getPosition());
        clone.getColumnIds().addAll(sort.getColumnIds());
        clone.getDirections().addAll(sort.getDirections());
        clone.getKeyPositions().addAll(sort.getKeyPositions());
        clone.getNullPlacements().addAll(sort.getNullPlacements());
        if (!sort.isLimited()) {
            clone.markUnlimited();
        }
        if (sort.isMarkoutHorizon()) {
            clone.markMarkoutHorizon();
        }
        if (sort.isReversal()) {
            clone.markReversal();
        }
        if (sort.isRowIdRead()) {
            clone.markRowIdRead(sort.getRowIdFrameReader());
        }
        if (sort.isSampleByBucketOrder()) {
            clone.markSampleByBucketOrder();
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
            clone.getSpecs().add(planNodes.windowSpecs.next().of(window.getSpecs().getQuick(i)));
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
            if (isVerifyingCopy) {
                sourceFacts.pair(step, stepClone);
            }
        }
        clone.setEmpty(windowJoin.isEmpty());
        return clone;
    }

    private LogicalPlan copy(LogicalPlan plan, @Nullable ObjList<JoinInput> readInputs, int position) throws SqlException {
        columnIds.clear();
        clearCopies();
        copyPosition = position;
        isVerifyingCopy = ParanoiaState.PLAN_PARANOIA_MODE;
        if (isVerifyingCopy) {
            if (sourceFacts == null) {
                sourceFacts = new PlanFactRecorder();
                copiedFacts = new PlanFactRecorder();
            }
            sourceFacts.rename(columnIds);
        }
        assignTreeColumnIds(plan, readInputs);
        final LogicalPlan copy = copyTree(plan, readInputs);
        shareCopiedSources();
        if (isVerifyingCopy) {
            PlanVerifier.verifyCopy(plan, copy, sourceFacts, copiedFacts);
            isVerifyingCopy = false;
        }
        return copy;
    }

    private LogicalPlan copyTree(LogicalPlan plan, @Nullable ObjList<JoinInput> readInputs) throws SqlException {
        final LogicalPlan copy = cloneNode(plan);
        if (isVerifyingCopy) {
            sourceFacts.pair(plan, copy);
        }
        remap(copy, columnIds);
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            final LogicalPlan input = plan.inputAt(i);
            final JoinInput readInput = readInputOf(readInputs, input);
            copy.replaceInput(i, readInput != null ? readInput(readInput) : copyTree(input, null));
        }
        return copy;
    }

    /**
     * A source read of every output column of the input, under the ids {@link #assignTreeColumnIds} gave them and
     * names of their own, see {@link OptimiserContext#uniqueReadNames}.
     */
    private SourceReadPlan readInput(JoinInput input) throws SqlException {
        context.recordCopiedNode(copyPosition);
        final SourceReadPlan read = context.nextSourceRead(input, input.getPosition());
        final OutputSchema output = input.getInput().getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            read.addColumn(remapColumnId(output.getColumnId(i), columnIds), i, output.isVisible(i));
        }
        context.uniqueReadNames(read);
        return read;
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
     * Copies the subtree, giving the columns it defines fresh ids. Counts each node of the copy against the statement's
     * budget, see {@link OptimiserContext#recordCopiedNode}, which rejects the statement at {@code position}, the
     * position of the plan node that needs the copy.
     */
    LogicalPlan copy(LogicalPlan plan, int position) throws SqlException {
        return copy(plan, null, position);
    }

    /**
     * Copies the join as {@link #copy(LogicalPlan, int)} does, but reads the rows of each of its inputs that
     * {@code readInputs} holds through a source read of the input, which pairs a column of its own with each output
     * column of the input, instead of copying the input's plan, see {@link SourceReadPlan}; the copy of the join then
     * designates the timestamp its steps deliver, as a source read designates none.
     */
    JoinPlan copyReadingInputs(JoinPlan join, ObjList<JoinInput> readInputs, int position) throws SqlException {
        return (JoinPlan) copy(join, readInputs, position);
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
                scan.setNativeTimestamp(remapColumnId(scan.getNativeTimestampColumnId(), columnIds), scan.getNativeTimestampType(),
                        scan.getNativeTimestampSourceIndex());
            }
            case ProjectPlan project -> {
                remapColumnIds(project.getRequestedOrder().getColumnIds(), columnIds);
                project.setRequestedOrderColumnId(remapColumnId(project.getRequestedOrderColumnId(), columnIds));
            }
            case ReadPlan read -> remapColumnIds(read.getTargetColumnIds(), columnIds);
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
            case AggregatePlan _, DistinctPlan _, FillPlan _, FilterPlan _, FunctionSourcePlan _, GuardedReadPlan _,
                 HorizonJoinPlan _, LatestByPlan _, LimitPlan _, SampleByPlan _, SortPlan _ -> {
            }
        }
        remapOutput(plan.getOutput(), columnIds);
    }
}
