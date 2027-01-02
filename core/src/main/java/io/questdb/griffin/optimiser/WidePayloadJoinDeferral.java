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
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.DomainReadPlan;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinNullExtension;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SharedReadPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;

/**
 * Batch-only join payload and cardinality pass:
 * <ul>
 *     <li>Defers unfiltered wide-payload {@code INNER} and {@code LEFT OUTER} lookup steps past
 *     independent selective {@code INNER}, {@code SEMI}, and {@code ANTI} steps in unhinted multi-way
 *     joins so intermediate hash joins stay narrow and probe wide lookups with fewer rows.</li>
 *     <li>Pushes {@code ORDER BY ... LIMIT K} below a trailing unique {@code LEFT OUTER} join whose
 *     sort keys belong strictly to the left side so Top-K runs on the narrow left rows before probing
 *     the wide {@code LEFT OUTER} side while keeping a final sort over the {@code <= K} rows.</li>
 *     <li>Prunes unused unique {@code LEFT OUTER} steps whose right side is guaranteed to produce at
 *     most one row per left row (including single-row/keyless aggregates, {@code LIMIT 1}, and unique
 *     {@code GROUP BY}/{@code DISTINCT} steps with infallible, non-volatile {@code ON} residuals).</li>
 * </ul>
 */
final class WidePayloadJoinDeferral implements OptimiserPass {
    private static final long MAX_TOP_K = 1_000_000L;
    private static final PlanVisitor NO_SOURCE_READS = plan -> plan instanceof SourceReadPlan ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private static final int WIDE_PAYLOAD_BYTES = 24;

    private final ObjList<ProjectPlan> aboveSortProjects = new ObjList<>();
    private final ObjList<ProjectPlan> belowSortProjects = new ObjList<>();
    private final IntIntHashMap columnRefCounts = new IntIntHashMap(16, 0.5, -1);
    private final OptimiserContext context;
    private final IntList mappedSortIds = new IntList();
    private final ObservedFinder observedFinder = new ObservedFinder();
    private final PlanNodePools planNodes;
    private final ObjHashSet<JoinInput> sourceReadTargets = new ObjHashSet<>();
    private final IntHashSet stepColumnIds = new IntHashSet();
    private final IntHashSet uniqueKeyIds = new IntHashSet();
    private final IntHashSet uniqueNextKeyIds = new IntHashSet();
    private boolean hasStepColumnRef;
    private final ExpressionVisitor stepRefChecker = expr -> {
        if (expr instanceof ColumnExpression col && stepColumnIds.contains(col.getColumnId())) {
            hasStepColumnRef = true;
            return TreeWalk.STOP;
        }
        return TreeWalk.CONTINUE;
    };
    private int refDelta;
    private final ExpressionVisitor colRefVisitor = expr -> {
        if (expr instanceof ColumnExpression col) {
            addColumnRef(col.getColumnId(), refDelta);
        } else if (expr instanceof OuterColumnExpression outer) {
            addColumnRef(outer.getColumnId(), refDelta);
        } else if (expr instanceof CursorExpression cursor && cursor.getPlan() != null) {
            addOutputColumnRefs(cursor.getPlan().getOutput(), refDelta);
            adjustPlanReferences(cursor.getPlan(), refDelta);
        }
        return TreeWalk.CONTINUE;
    };
    private final PlanExpressionVisitor columnRefCollector = new PlanExpressionVisitor() {
        @Override
        public int visitColumnId(int columnId, int position) {
            addColumnRef(columnId, refDelta);
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            expression.walk(colRefVisitor);
            return expression;
        }
    };

    WidePayloadJoinDeferral(OptimiserContext context, PlanNodePools planNodes) {
        this.context = context;
        this.planNodes = planNodes;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        if (!context.isBatch()) {
            return plan;
        }
        try {
            collectGlobalReferences(plan);
            return visit(plan);
        } finally {
            clear();
        }
    }

    @Override
    public void clear() {
        aboveSortProjects.clear();
        belowSortProjects.clear();
        columnRefCounts.clear();
        mappedSortIds.clear();
        sourceReadTargets.clear();
        stepColumnIds.clear();
        uniqueKeyIds.clear();
        uniqueNextKeyIds.clear();
        hasStepColumnRef = false;
        refDelta = 0;
    }

    @Override
    public String getName() {
        return "wide payload join deferral";
    }

    private static boolean hasFallibleOrVolatileCondition(JoinInput step) {
        return OptimiserPlanChecks.isUnsafeExpr(step.getOnResidual())
                || OptimiserPlanChecks.isUnsafeExpr(step.getPostJoinFilter())
                || OptimiserPlanChecks.isUnsafeExpr(step.getKeyFilter());
    }

    private static boolean isPureProject(ProjectPlan project) {
        if (project.hasTimestampDeclaration() || project.isMaterialized() || project.isSharedProducer()) {
            return false;
        }
        final ObjList<BoundExpression> exprs = project.getExpressions();
        for (int i = 0, n = exprs.size(); i < n; i++) {
            if (OptimiserPlanChecks.isUnsafeExpr(exprs.getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    private static boolean isUnfilteredLookup(LogicalPlan plan) {
        final LogicalPlan source = LogicalPlans.skipProjects(plan);
        return source instanceof ScanPlan || source instanceof FunctionSourcePlan;
    }

    private static void syncJoinStepOutputsIfPopulated(JoinPlan join) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        boolean hasPopulated = false;
        for (int i = 0, n = ordered.size(); i < n; i++) {
            if (ordered.getQuick(i).getOutput().getColumnCount() > 0) {
                hasPopulated = true;
                break;
            }
        }
        if (!hasPopulated) {
            return;
        }
        for (int i = 0, n = ordered.size(); i < n; i++) {
            final OutputSchema out = ordered.getQuick(i).getOutput();
            out.clear();
            for (int k = 0; k <= i; k++) {
                final JoinInput step = ordered.getQuick(k);
                if (step.getUnnest() != null && step.getUnnest().isStandalone()) {
                    out.clear();
                }
                out.addColumnsFrom(step.getSourceOutput());
            }
        }
    }

    private static int temporalMasterTimestampId(LogicalPlan master) {
        final int timestampId = master.getOutput().getTimestampColumnId();
        return timestampId < 0 ? LogicalPlans.unorderedTimestampColumnId(master) : timestampId;
    }

    private void addColumnRef(int colId, int delta) {
        if (colId < 0) {
            return;
        }
        final int cur = columnRefCounts.get(colId);
        final int next = (cur < 0 ? 0 : cur) + delta;
        if (next <= 0) {
            columnRefCounts.remove(colId);
        } else {
            columnRefCounts.put(colId, next);
        }
    }

    private void addColumnRefs(IntList columnIds, int delta) {
        for (int i = 0, n = columnIds.size(); i < n; i++) {
            addColumnRef(columnIds.getQuick(i), delta);
        }
    }

    private void addOutputColumnRefs(OutputSchema output, int delta) {
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            addColumnRef(output.getColumnId(i), delta);
        }
    }

    private void adjustPlanReferences(LogicalPlan node, int delta) {
        final int prevDelta = refDelta;
        refDelta = delta;
        try {
            adjustPlanReferences0(node);
        } finally {
            refDelta = prevDelta;
        }
    }

    private void adjustPlanReferences0(LogicalPlan node) {
        switch (node) {
            case SourceReadPlan read -> {
                if (refDelta > 0) {
                    sourceReadTargets.add(read.getSource());
                }
                addColumnRefs(read.getTargetColumnIds(), refDelta);
            }
            case SharedReadPlan read -> addColumnRefs(read.getTargetColumnIds(), refDelta);
            case DomainReadPlan read -> addColumnRefs(read.getTargetColumnIds(), refDelta);
            case DistinctPlan distinct -> addOutputColumnRefs(distinct.getChild().getOutput(), refDelta);
            case GuardedReadPlan _, SetOperationPlan _ -> {
                for (int i = 0, n = node.inputCount(); i < n; i++) {
                    addOutputColumnRefs(node.inputAt(i).getOutput(), refDelta);
                }
            }
            case WindowPlan window -> {
                final int timestampId = window.getChild().getOutput().getTimestampColumnId();
                if (timestampId >= 0) {
                    for (int i = 0, n = window.getFunctions().size(); i < n; i++) {
                        final FunctionExpression function = window.getFunctions().getQuick(i);
                        if ((function.getFunctionFlags() & BoundExpression.DESIGNATED_TIMESTAMP) != 0
                                || WindowPlan.readsDesignatedTimestamp(function, window.getSpecs().getQuick(i))) {
                            addColumnRef(timestampId, refDelta);
                            break;
                        }
                    }
                }
            }
            case WindowJoinPlan windowJoin -> {
                addColumnRef(windowJoin.getMaster().getOutput().getTimestampColumnId(), refDelta);
                for (int i = 0, n = windowJoin.getSteps().size(); i < n; i++) {
                    addColumnRef(windowJoin.getSteps().getQuick(i).getSlave().getOutput().getTimestampColumnId(), refDelta);
                }
            }
            case HorizonJoinPlan horizon -> {
                addColumnRef(temporalMasterTimestampId(horizon.getMaster()), refDelta);
                for (int i = 0, n = horizon.getSlaves().size(); i < n; i++) {
                    addColumnRef(horizon.getSlaves().getQuick(i).getInput().getOutput().getTimestampColumnId(), refDelta);
                }
            }
            case JoinPlan join -> {
                final ObjList<JoinInput> steps = LogicalPlans.orderedSteps(join);
                for (int i = 0, n = steps.size(); i < n; i++) {
                    final JoinInput step = steps.getQuick(i);
                    if (step.getJoinType().isTemporal()) {
                        final LogicalPlan masterInput = steps.getQuick(0).getInput();
                        if (masterInput != null) {
                            addColumnRef(temporalMasterTimestampId(masterInput), refDelta);
                        }
                        if (step.getInput() != null) {
                            addColumnRef(step.getInput().getOutput().getTimestampColumnId(), refDelta);
                        }
                    }
                }
                if (join.hasDependentStep()) {
                    for (int i = 0, n = steps.size(); i < n; i++) {
                        if (steps.getQuick(i).getInput() != null) {
                            addOutputColumnRefs(steps.getQuick(i).getSourceOutput(), refDelta);
                        }
                    }
                }
                if (join.hasExplicitTimestamp()) {
                    addColumnRef(join.getOutput().getTimestampColumnId(), refDelta);
                }
            }
            default -> {
            }
        }
        node.visitReads(columnRefCollector);
        for (int i = 0, n = node.inputCount(); i < n; i++) {
            adjustPlanReferences0(node.inputAt(i));
        }
    }

    private void adjustStepReads(JoinInput step, int delta) {
        final int prevDelta = refDelta;
        refDelta = delta;
        try {
            step.visitReads(columnRefCollector);
        } finally {
            refDelta = prevDelta;
        }
    }

    private void collectGlobalReferences(LogicalPlan root) {
        columnRefCounts.clear();
        sourceReadTargets.clear();
        final OutputSchema rootOut = root.getOutput();
        for (int i = 0, n = rootOut.getColumnCount(); i < n; i++) {
            addColumnRef(rootOut.getColumnId(i), 1);
        }
        adjustPlanReferences(root, 1);
    }

    private void deferWideLookupSteps(JoinPlan join) {
        if (join.isOrderHinted() || join.isSharedProducer() || join.isMaterialized() || join.isNarrowed()) {
            return;
        }
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final int n = ordered.size();
        if (n < 3) {
            return;
        }
        for (int i = 1; i < n; i++) {
            final JoinInput step = ordered.getQuick(i);
            final JoinKind kind = step.getJoinType();
            if (step.getInput() == null || step.getUnnest() != null || step.isDependent()
                    || kind.isTemporal() || kind.isMasterNulling() || kind.isMasterNullExtensionRead()) {
                return;
            }
        }
        boolean isChanged = false;
        // Scan backwards so dependent lookup chains (e.g. customer -> nation) defer together past selective joins.
        for (int i = n - 2; i >= 1; i--) {
            final JoinInput step = ordered.getQuick(i);
            if (!isWideDeferrableLookupStep(step)) {
                continue;
            }
            stepColumnIds.clear();
            final OutputSchema stepOut = step.getSourceOutput();
            for (int c = 0, m = stepOut.getColumnCount(); c < m; c++) {
                stepColumnIds.add(stepOut.getColumnId(c));
            }
            int target = i;
            for (int j = i + 1; j < n; j++) {
                final JoinInput next = ordered.getQuick(j);
                if (hasStepColumnRead(next)) {
                    break;
                }
                if (!isSelectiveJumpableStep(next)) {
                    break;
                }
                target = j;
            }
            if (target > i) {
                ordered.remove(i);
                ordered.insert(target, 1, step);
                isChanged = true;
            }
        }
        if (isChanged) {
            syncJoinStepOutputsIfPopulated(join);
            LogicalPlans.deriveJoinTimestamps(join);
        }
    }

    private void dropUnusedUniqueLeftJoins(JoinPlan join) {
        if (join.isSharedProducer() || join.isMaterialized() || join.isNarrowed()
                || join.getFilterConjuncts().size() > 0) {
            return;
        }
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        if (ordered.size() < 2) {
            return;
        }
        boolean isChanged = false;
        for (int i = ordered.size() - 1; i >= 1; i--) {
            final JoinInput step = ordered.getQuick(i);
            if (tryDropUnusedUniqueLeftJoin(join, step)) {
                isChanged = true;
            }
        }
        if (isChanged) {
            syncJoinStepOutputsIfPopulated(join);
            LogicalPlans.deriveJoinTimestamps(join);
        }
    }

    private boolean hasExprStepColumnRead(BoundExpression expr) {
        if (expr == null) {
            return false;
        }
        hasStepColumnRef = false;
        expr.walk(stepRefChecker);
        return hasStepColumnRef;
    }

    private boolean hasStepColumnRead(JoinInput step) {
        final ObjList<JoinKey> keys = step.getKeys();
        for (int k = 0, m = keys.size(); k < m; k++) {
            if (stepColumnIds.contains(keys.getQuick(k).getMasterColumnId())) {
                return true;
            }
        }
        return hasExprStepColumnRead(step.getOnResidual())
                || hasExprStepColumnRead(step.getPostJoinFilter())
                || hasExprStepColumnRead(step.getKeyFilter());
    }

    private boolean hasWideNonKeyPayload(JoinInput step) {
        final OutputSchema out = step.getSourceOutput();
        final ObjList<JoinKey> keys = step.getKeys();
        int nonKeyBytes = 0;
        for (int i = 0, n = out.getColumnCount(); i < n; i++) {
            final int colId = out.getColumnId(i);
            boolean isKey = false;
            for (int k = 0, m = keys.size(); k < m; k++) {
                if (keys.getQuick(k).getSlaveColumnId() == colId) {
                    isKey = true;
                    break;
                }
            }
            if (isKey || columnRefCounts.get(colId) <= 0) {
                continue;
            }
            final int type = out.getColumnType(i);
            if (ColumnType.isVarSize(type) || ColumnType.tagOf(type) == ColumnType.LONG256 || ColumnType.tagOf(type) == ColumnType.UUID) {
                return true;
            }
            final int size = ColumnType.sizeOf(type);
            if (size > 0) {
                nonKeyBytes += size;
                if (nonKeyBytes >= WIDE_PAYLOAD_BYTES) {
                    return true;
                }
            }
        }
        return false;
    }

    private boolean isSelectiveJumpableStep(JoinInput step) {
        if (sourceReadTargets.contains(step) || hasFallibleOrVolatileCondition(step)
                || step.getInput() != null && observedFinder.hasObserved(step.getInput())) {
            return false;
        }
        return switch (step.getJoinType()) {
            case SEMI, ANTI -> true;
            case INNER -> !isUnfilteredLookup(step.getInput())
                    || step.getOnResidual() != null
                    || step.getPostJoinFilter() != null;
            default -> false;
        };
    }

    private boolean isWideDeferrableLookupStep(JoinInput step) {
        final JoinKind kind = step.getJoinType();
        if (kind != JoinKind.INNER && !(kind == JoinKind.LEFT_OUTER && step.getNullExtension() == JoinNullExtension.BY_KEYS)) {
            return false;
        }
        if (!step.isKeyed() || step.getHintedBuildSide() != null || step.getOnResidual() != null
                || step.getPostJoinFilter() != null || step.getKeyFilter() != null
                || sourceReadTargets.contains(step)) {
            return false;
        }
        final LogicalPlan input = step.getInput();
        if (input == null || !input.walkTopDown(NO_SOURCE_READS)
                || !OptimiserPlanChecks.isSafeDroppableSubtree(input)
                || observedFinder.hasObserved(input)) {
            return false;
        }
        if (kind == JoinKind.INNER && !isUnfilteredLookup(input)) {
            return false;
        }
        return hasWideNonKeyPayload(step);
    }

    private LogicalPlan pushTopKBelowUniqueLeftJoin(LimitPlan limit) {
        if (limit.isMaterialized() || limit.isSharedProducer()
                || !(limit.getLo() instanceof ConstantExpression loConst)) {
            return limit;
        }
        final long lo = LogicalPlans.limitValue(loConst);
        if (lo == Numbers.LONG_NULL) {
            return limit;
        }
        if (limit.getHi() == null) {
            if (lo <= 0 || lo > MAX_TOP_K) {
                return limit;
            }
        } else {
            if (!(limit.getHi() instanceof ConstantExpression hiConst)) {
                return limit;
            }
            final long hi = LogicalPlans.limitValue(hiConst);
            if (lo < 0 || hi <= lo || hi > MAX_TOP_K) {
                return limit;
            }
        }

        aboveSortProjects.clear();
        LogicalPlan cur = limit.getChild();
        while (cur instanceof ProjectPlan project) {
            if (!isPureProject(project)) {
                return limit;
            }
            aboveSortProjects.add(project);
            cur = project.getChild();
        }
        if (!(cur instanceof SortPlan sort) || sort.isMarkoutHorizon() || sort.isMaterialized() || sort.isSharedProducer()
                || sort.getColumnIds().size() == 0) {
            return limit;
        }

        belowSortProjects.clear();
        cur = sort.getChild();
        while (cur instanceof ProjectPlan project) {
            if (!isPureProject(project)) {
                return limit;
            }
            belowSortProjects.add(project);
            cur = project.getChild();
        }
        if (!(cur instanceof JoinPlan join) || join.isMaterialized() || join.isSharedProducer() || join.isNarrowed()
                || join.hasExplicitTimestamp() || join.getFilterConjuncts().size() > 0) {
            return limit;
        }
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        if (ordered.size() != 2) {
            return limit;
        }
        final JoinInput masterStep = ordered.getQuick(0);
        final JoinInput slaveStep = ordered.getQuick(1);
        final LogicalPlan master = masterStep.getInput();
        final LogicalPlan slave = slaveStep.getInput();
        if (master == null || slave == null || master instanceof LimitPlan
                || master.isMaterialized() || master.isSharedProducer()
                || masterStep.getUnnest() != null
                || masterStep.getOnResidual() != null
                || masterStep.getPostJoinFilter() != null
                || masterStep.getKeyFilter() != null
                || slaveStep.getJoinType() != JoinKind.LEFT_OUTER
                || slaveStep.getNullExtension() != JoinNullExtension.BY_KEYS
                || slaveStep.isDependent()
                || slaveStep.getUnnest() != null
                || slaveStep.getOnResidual() != null
                || slaveStep.getPostJoinFilter() != null
                || slaveStep.getKeyFilter() != null
                || sourceReadTargets.contains(masterStep)
                || sourceReadTargets.contains(slaveStep)
                || !OptimiserPlanChecks.isSafeDroppableSubtree(slave)) {
            return limit;
        }
        final boolean isUniqueRight = LogicalPlans.isAtMostOneRow(slave)
                || slaveStep.getKeys().size() > 0 && OptimiserPlanChecks.isUniqueOnKeys(
                slave, slaveStep.getKeys(), join.getOutput(), slaveStep.getSourceOutput(), uniqueKeyIds, uniqueNextKeyIds
        );
        if (!isUniqueRight) {
            return limit;
        }

        // Verify every sort key traces directly to a column of the master side.
        final OutputSchema masterOut = master.getOutput();
        mappedSortIds.clear();
        final IntList sortCols = sort.getColumnIds();
        for (int i = 0, n = sortCols.size(); i < n; i++) {
            int colId = sortCols.getQuick(i);
            for (int p = 0, pn = belowSortProjects.size(); p < pn; p++) {
                final ProjectPlan project = belowSortProjects.getQuick(p);
                final ColumnExpression passed = LogicalPlans.passedColumn(project, colId);
                if (passed == null || !passed.isDirectReference() || passed.isCast()) {
                    return limit;
                }
                colId = passed.getColumnId();
            }
            if (masterOut.getColumnIndexById(colId) < 0) {
                return limit;
            }
            mappedSortIds.add(colId);
        }

        final SortPlan innerSort = planNodes.sorts.next().of(master, sort.getPosition());
        innerSort.getColumnIds().addAll(mappedSortIds);
        innerSort.getDirections().addAll(sort.getDirections());
        innerSort.getKeyPositions().addAll(sort.getKeyPositions());
        innerSort.getNullPlacements().addAll(sort.getNullPlacements());
        innerSort.deriveOutput();

        final BoundExpression innerLo = context.getRewriter().copy(limit.getLo());
        final BoundExpression innerHi = limit.getHi() != null ? context.getRewriter().copy(limit.getHi()) : null;
        final LimitPlan innerLimit = planNodes.limits.next().of(innerSort, innerLo, innerHi, limit.getPosition());
        innerLimit.deriveOutput();

        masterStep.setInput(innerLimit);
        syncJoinStepOutputsIfPopulated(join);
        LogicalPlans.deriveJoinTimestamps(join);
        for (int p = belowSortProjects.size() - 1; p >= 0; p--) {
            LogicalPlans.deriveNodeTimestamp(belowSortProjects.getQuick(p));
        }
        LogicalPlans.deriveNodeTimestamp(sort);
        for (int p = aboveSortProjects.size() - 1; p >= 0; p--) {
            LogicalPlans.deriveNodeTimestamp(aboveSortProjects.getQuick(p));
        }
        return limit.getChild();
    }

    private boolean tryDropUnusedUniqueLeftJoin(JoinPlan join, JoinInput step) {
        // Leave unused LEFT JOIN dropping to ColumnPruning when preserving view subqueries so
        // dropped expression subqueries remain recorded for CREATE VIEW RBAC and dependency checks.
        if (context.getRewriter().isPreservingViewSubqueries()) {
            return false;
        }
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        if (ordered.size() == 2 && join.hasExplicitTimestamp()) {
            return false;
        }
        if (step.getJoinType() != JoinKind.LEFT_OUTER || step.getInput() == null || step.getUnnest() != null
                || step.isDependent() || step.getPostJoinFilter() != null || step.getKeyFilter() != null) {
            return false;
        }
        if (OptimiserPlanChecks.isUnsafeExpr(step.getOnResidual()) || sourceReadTargets.contains(step)) {
            return false;
        }
        final OutputSchema source = step.getSourceOutput();
        final boolean isUnique = LogicalPlans.isAtMostOneRow(step.getInput())
                || step.getKeys().size() > 0 && OptimiserPlanChecks.isUniqueOnKeys(
                step.getInput(), step.getKeys(), join.getOutput(), source, uniqueKeyIds, uniqueNextKeyIds
        );
        if (!isUnique || !OptimiserPlanChecks.isSafeDroppableSubtree(step.getInput())) {
            return false;
        }
        // Temporarily remove this step's own reads so we test whether any external site (outer JoinPlan,
        // sibling steps, parent operators, or subqueries) still references any column of this step.
        adjustStepReads(step, -1);
        boolean isReferencedOutside = false;
        for (int c = 0, n = source.getColumnCount(); c < n; c++) {
            if (columnRefCounts.get(source.getColumnId(c)) > 0) {
                isReferencedOutside = true;
                break;
            }
        }
        if (isReferencedOutside) {
            adjustStepReads(step, 1);
            return false;
        }
        // Permanently drop step: step's own reads are already decremented; also decrement its dropped input subtree.
        adjustPlanReferences(step.getInput(), -1);
        final OutputSchema joinOut = join.getOutput();
        for (int c = 0, n = source.getColumnCount(); c < n; c++) {
            final int idx = joinOut.getColumnIndexById(source.getColumnId(c));
            if (idx >= 0) {
                joinOut.remove(idx);
            }
        }
        join.removeInput(step);
        return true;
    }

    private LogicalPlan visit(LogicalPlan plan) throws SqlException {
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            final LogicalPlan child = plan.inputAt(i);
            final LogicalPlan rewritten = visit(child);
            if (rewritten != child) {
                plan.replaceInput(i, rewritten);
            }
        }
        if (plan instanceof JoinPlan join) {
            dropUnusedUniqueLeftJoins(join);
            deferWideLookupSteps(join);
        } else if (plan instanceof LimitPlan limit) {
            return pushTopKBelowUniqueLeftJoin(limit);
        }
        LogicalPlans.deriveNodeTimestamp(plan);
        return plan;
    }
}
