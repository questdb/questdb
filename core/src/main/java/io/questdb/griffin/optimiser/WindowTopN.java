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
import io.questdb.griffin.WindowLowering;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ComparisonOperator;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.ForwardingPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

/**
 * Rewrites ranked {@code row_number()} filters in the batch engine:
 * <ul>
 *     <li>Unpartitioned {@code row_number() OVER (ORDER BY ...) <= K} (or {@code < K}, {@code = K},
 *     {@code IN (...)}) pushes {@code SortPlan + LimitPlan(K)} below the {@link WindowPlan} so a
 *     bounded Top-K heap replaces a full sort while keeping the filter above the window intact.</li>
 *     <li>Partitioned {@code row_number() OVER (PARTITION BY keys ORDER BY ts DESC) = 1} (or
 *     {@code <= 1}, {@code < 2}) over a non-null native designated timestamp scan rewrites to a
 *     {@link LatestByPlan} plus a constant {@code 1L} projection, leaving any extra filter conjuncts
 *     above the {@link LatestByPlan}.</li>
 * </ul>
 */
final class WindowTopN implements OptimiserPass {
    private static final long MAX_TOP_N = 1_000_000L;
    private final OptimiserContext context;
    private final ObjList<BoundExpression> conjuncts = new ObjList<>();
    private final IntList keyColumnIds = new IntList();
    private final PlanNodePools planNodes;
    private final ObjList<ProjectPlan> projections = new ObjList<>();
    private long extractedLong;
    private boolean hasExtractedExactOne;

    WindowTopN(OptimiserContext context, PlanNodePools planNodes) {
        this.context = context;
        this.planNodes = planNodes;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        if (!context.isBatch()) {
            return plan;
        }
        return visit(plan, false);
    }

    @Override
    public void clear() {
        conjuncts.clear();
        keyColumnIds.clear();
        projections.clear();
    }

    @Override
    public String getName() {
        return "window top-N";
    }

    private static boolean areEqualSpecs(WindowSpec a, WindowSpec b) {
        if (a.getOrderByColumnIds().size() != b.getOrderByColumnIds().size()
                || a.getPartitionBy().size() != b.getPartitionBy().size()
                || a.getAnchorKind() != b.getAnchorKind()
                || a.getNullsDescPos() != 0
                || b.getNullsDescPos() != 0) {
            return false;
        }
        for (int i = 0, n = a.getOrderByColumnIds().size(); i < n; i++) {
            if (a.getOrderByColumnIds().getQuick(i) != b.getOrderByColumnIds().getQuick(i)
                    || a.getOrderByDirections().getQuick(i) != b.getOrderByDirections().getQuick(i)) {
                return false;
            }
        }
        for (int i = 0, n = a.getPartitionBy().size(); i < n; i++) {
            if (!LogicalPlans.isSameExpression(a.getPartitionBy().getQuick(i), b.getPartitionBy().getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    private boolean extractConstantLong(BoundExpression expr) {
        if (!(expr instanceof ConstantExpression constant) || constant.isNull()) {
            return false;
        }
        final int tag = ColumnType.tagOf(constant.getDataType());
        if (tag == ColumnType.BYTE || tag == ColumnType.SHORT || tag == ColumnType.INT || tag == ColumnType.LONG) {
            extractedLong = constant.getLongValue();
            return true;
        }
        return false;
    }

    private long extractUpperBound(ObjList<BoundExpression> conjuncts, int columnId) {
        long best = Long.MAX_VALUE;
        boolean isExactOne = false;
        for (int i = 0, n = conjuncts.size(); i < n; i++) {
            final BoundExpression conjunct = conjuncts.getQuick(i);
            if (!(conjunct instanceof FunctionExpression call)) {
                continue;
            }
            final ComparisonOperator op = call.getComparisonOperator();
            if (op != null && call.getArgumentCount() == 2) {
                final BoundExpression left = call.argumentAt(0);
                final BoundExpression right = call.argumentAt(1);
                ComparisonOperator normalized = null;
                BoundExpression rhs = null;
                if (left instanceof ColumnExpression col && col.isDirectReference() && col.getColumnId() == columnId) {
                    normalized = op;
                    rhs = right;
                } else if (right instanceof ColumnExpression col && col.isDirectReference() && col.getColumnId() == columnId) {
                    normalized = op.mirror();
                    rhs = left;
                }
                if (normalized != null && extractConstantLong(rhs)) {
                    final long val = extractedLong;
                    final long bound = switch (normalized) {
                        case LESS_OR_EQUAL, EQUAL -> val < 0 ? 0 : val;
                        case LESS -> val <= 1 ? 0 : val - 1;
                        default -> Long.MAX_VALUE;
                    };
                    if (bound < best) {
                        best = bound;
                    }
                    if (bound == 1 && (normalized == ComparisonOperator.EQUAL
                            || normalized == ComparisonOperator.LESS_OR_EQUAL
                            || normalized == ComparisonOperator.LESS)) {
                        isExactOne = true;
                    }
                }
            } else if (call.isMembershipTest() && call.getArgumentCount() >= 2
                    && call.argumentAt(0) instanceof ColumnExpression col && col.isDirectReference() && col.getColumnId() == columnId) {
                long maxVal = Long.MIN_VALUE;
                boolean isAllConstant = true;
                for (int k = 1, m = call.getArgumentCount(); k < m; k++) {
                    if (!extractConstantLong(call.argumentAt(k))) {
                        isAllConstant = false;
                        break;
                    }
                    if (extractedLong > maxVal) {
                        maxVal = extractedLong;
                    }
                }
                if (isAllConstant) {
                    final long bound = maxVal < 0 ? 0 : maxVal;
                    if (bound < best) {
                        best = bound;
                    }
                    if (bound == 1 && call.getArgumentCount() == 2 && maxVal == 1) {
                        isExactOne = true;
                    }
                }
            }
        }
        hasExtractedExactOne = isExactOne && best == 1;
        return best;
    }

    private static boolean hasNonNullNativeTimestampScan(LogicalPlan plan, int tsColId) {
        if (plan.getOutput().getTimestampColumnId() != tsColId) {
            return false;
        }
        LogicalPlan cur = plan;
        int curTsId = tsColId;
        while (true) {
            switch (cur) {
                case ScanPlan scan -> {
                    return !scan.getTableToken().isLiveView()
                            && scan.getOutput().getTimestampIndex() >= 0
                            && scan.getNativeTimestampColumnId() == curTsId;
                }
                case FilterPlan filter -> {
                    if (Fallibility.mayFailOnColumnValue(filter.getPredicate())
                            || SqlExecutionRequirements.isObserved(filter.getPredicate())
                            || filter.getPredicate().isVolatile()) {
                        return false;
                    }
                    cur = filter.getChild();
                }
                case ProjectPlan project -> {
                    if (!isPureProject(project)) {
                        return false;
                    }
                    final ColumnExpression passed = LogicalPlans.passedColumn(project, curTsId);
                    if (passed == null || !passed.isDirectReference() || passed.isCast()) {
                        return false;
                    }
                    curTsId = passed.getColumnId();
                    cur = project.getChild();
                }
                default -> {
                    return false;
                }
            }
        }
    }

    private static boolean isPureProject(ProjectPlan project) {
        final ObjList<BoundExpression> expressions = project.getExpressions();
        for (int i = 0, n = expressions.size(); i < n; i++) {
            final BoundExpression expr = expressions.getQuick(i);
            if (!LogicalPlans.isOrderIndependent(expr)
                    || SqlExecutionRequirements.isObserved(expr)
                    || Fallibility.mayFailOnColumnValue(expr)) {
                return false;
            }
        }
        return true;
    }

    private static boolean isSupportedLatestByKeyType(int columnType) {
        return switch (ColumnType.tagOf(columnType)) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.CHAR, ColumnType.SHORT, ColumnType.INT,
                 ColumnType.IPv4, ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.FLOAT,
                 ColumnType.DOUBLE, ColumnType.LONG256, ColumnType.STRING, ColumnType.VARCHAR,
                 ColumnType.VARCHAR_SLICE, ColumnType.SYMBOL, ColumnType.UUID, ColumnType.GEOBYTE,
                 ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG, ColumnType.LONG128 -> true;
            default -> false;
        };
    }

    private int mapWindowColumnUp(int windowColId) {
        int colId = windowColId;
        for (int i = projections.size() - 1; i >= 0; i--) {
            final ProjectPlan project = projections.getQuick(i);
            final ObjList<BoundExpression> expressions = project.getExpressions();
            int mapped = -1;
            for (int k = 0, m = expressions.size(); k < m; k++) {
                if (expressions.getQuick(k) instanceof ColumnExpression col
                        && col.isDirectReference() && !col.isCast() && col.getColumnId() == colId) {
                    mapped = project.getOutput().getColumnId(k);
                    break;
                }
            }
            if (mapped < 0) {
                return -1;
            }
            colId = mapped;
        }
        return colId;
    }

    private static void deriveJoinTimestamps(JoinPlan join) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        for (int i = 0, n = steps.size(); i < n; i++) {
            steps.getQuick(i).getOutput().setTimestampColumnId(LogicalPlans.joinTimestampColumnId(join, i + 1));
        }
        join.getOutput().setTimestampColumnId(LogicalPlans.joinTimestampColumnId(join, steps.size()));
    }

    private static boolean hasTemporalJoinStep(JoinPlan join) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        for (int i = 1, n = steps.size(); i < n; i++) {
            if (!steps.getQuick(i).getJoinType().isRelational()) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasTimestampWindowFunction(WindowPlan window) {
        final ObjList<FunctionExpression> functions = window.getFunctions();
        final ObjList<WindowSpec> specs = window.getSpecs();
        for (int i = 0, n = functions.size(); i < n; i++) {
            final FunctionExpression fn = functions.getQuick(i);
            if ((fn.getFunctionFlags() & BoundExpression.DESIGNATED_TIMESTAMP) != 0
                    || WindowPlan.readsDesignatedTimestamp(fn, specs.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    private static int projectedTimestampIndex(ProjectPlan project, int childTsColId) {
        if (childTsColId < 0) {
            return -1;
        }
        final ObjList<BoundExpression> expressions = project.getExpressions();
        final OutputSchema output = project.getOutput();
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (expressions.getQuick(i) instanceof ColumnExpression col
                    && col.isDirectReference()
                    && !col.isCast()
                    && col.getColumnId() == childTsColId
                    && ColumnType.isTimestamp(output.getColumnType(i))) {
                return i;
            }
        }
        return -1;
    }

    private LogicalPlan rewrite(LogicalPlan plan, boolean isTimestampRequired) throws SqlException {
        if (!(plan instanceof FilterPlan filter)
                || filter.getLimitCount() != null
                || Fallibility.mayFailOnColumnValue(filter.getPredicate())
                || SqlExecutionRequirements.isObserved(filter.getPredicate())
                || filter.getPredicate().isVolatile()) {
            return plan;
        }
        projections.clear();
        LogicalPlan cur = filter.getChild();
        while (cur instanceof ProjectPlan project) {
            if (!isPureProject(project) || project.hasTimestampDeclaration() || project.isMaterialized() || project.isSharedProducer()) {
                return plan;
            }
            projections.add(project);
            cur = project.getChild();
        }
        if (!(cur instanceof WindowPlan window) || window.isMaterialized() || window.isSharedProducer()) {
            return plan;
        }
        final ObjList<FunctionExpression> functions = window.getFunctions();
        final ObjList<WindowSpec> specs = window.getSpecs();
        final int fnCount = functions.size();
        if (fnCount == 0) {
            return plan;
        }
        final WindowSpec firstSpec = specs.getQuick(0);
        if (firstSpec.getAnchorKind() != WindowExpression.ANCHOR_KIND_NONE
                || firstSpec.getOrderByColumnIds().size() == 0
                || firstSpec.getNullsDescPos() != 0) {
            return plan;
        }
        for (int i = 0; i < fnCount; i++) {
            if (functions.getQuick(i).getOverload().getWindowLowering() != WindowLowering.Family.ROW_NUMBER) {
                return plan;
            }
            if (specs.getQuick(i).getNullsDescPos() != 0 || i > 0 && !areEqualSpecs(firstSpec, specs.getQuick(i))) {
                return plan;
            }
        }
        conjuncts.clear();
        LogicalPlans.collectConjuncts(filter.getPredicate(), conjuncts);
        long bestBound = Long.MAX_VALUE;
        boolean isBestExactOne = false;
        for (int i = 0; i < fnCount; i++) {
            final int filterColId = mapWindowColumnUp(window.getFunctionColumnIds().getQuick(i));
            if (filterColId < 0) {
                continue;
            }
            final long bound = extractUpperBound(conjuncts, filterColId);
            if (bound < bestBound) {
                bestBound = bound;
                isBestExactOne = hasExtractedExactOne;
            } else if (bound == 1 && hasExtractedExactOne) {
                isBestExactOne = true;
            }
        }
        if (bestBound < 1 || bestBound > MAX_TOP_N) {
            return plan;
        }
        if (firstSpec.getPartitionBy().size() == 0) {
            return rewriteUnpartitionedTopN(filter, window, firstSpec, bestBound, isTimestampRequired);
        }
        if (isBestExactOne) {
            return rewritePartitionedLatestBy(filter, window, firstSpec);
        }
        return plan;
    }

    private LogicalPlan rewritePartitionedLatestBy(FilterPlan filter, WindowPlan window, WindowSpec spec) {
        if (spec.getOrderByColumnIds().size() != 1
                || spec.getOrderByDirections().getQuick(0) != SortDirection.DESCENDING
                || spec.getNullsDescPos() != 0) {
            return filter;
        }
        final int tsColId = spec.getOrderByColumnIds().getQuick(0);
        final LogicalPlan input = window.getChild();
        if (tsColId < 0 || !hasNonNullNativeTimestampScan(input, tsColId)) {
            return filter;
        }
        final OutputSchema inputSchema = input.getOutput();
        final ObjList<BoundExpression> partitionBy = spec.getPartitionBy();
        keyColumnIds.clear();
        for (int i = 0, n = partitionBy.size(); i < n; i++) {
            if (!(partitionBy.getQuick(i) instanceof ColumnExpression col)
                    || !col.isDirectReference()
                    || col.isCast()) {
                return filter;
            }
            final int colId = col.getColumnId();
            if (colId == tsColId) {
                return filter;
            }
            final int colIdx = inputSchema.getColumnIndexById(colId);
            if (colIdx < 0 || !isSupportedLatestByKeyType(inputSchema.getColumnType(colIdx))) {
                return filter;
            }
            if (!keyColumnIds.contains(colId)) {
                keyColumnIds.add(colId);
            }
        }
        if (keyColumnIds.size() == 0) {
            return filter;
        }
        final LatestByPlan latest = planNodes.latestByPlans.next().of(input, tsColId, window.getPosition());
        latest.getKeyColumnIds().addAll(keyColumnIds);
        latest.setTimestampOrderInherited(LogicalPlans.scanThroughFilter(input) == null);
        latest.deriveOutput();

        final ProjectPlan project = planNodes.projects.next().of(latest, window.getPosition());
        final OutputSchema windowOut = window.getOutput();
        final OutputSchema latestOut = latest.getOutput();
        final IntList fnIds = window.getFunctionColumnIds();
        for (int i = 0, n = windowOut.getColumnCount(); i < n; i++) {
            final int colId = windowOut.getColumnId(i);
            if (fnIds.contains(colId)) {
                project.getExpressions().add(planNodes.constants.next().ofLong(1L, window.getPosition()));
                project.getOutput().addColumnFrom(windowOut, i);
            } else {
                final int latestIdx = latestOut.getColumnIndexById(colId);
                project.getExpressions().add(context.column(colId, latestOut.getColumnType(latestIdx), window.getPosition()));
                project.getOutput().addColumnFrom(windowOut, i);
            }
        }
        project.getOutput().setTimestampIndex(windowOut.getTimestampIndex());
        if (projections.size() > 0) {
            projections.getLast().replaceInput(0, project);
        } else {
            filter.replaceInput(0, project);
        }
        if (conjuncts.size() == 1) {
            return filter.getChild();
        }
        return filter;
    }

    private LogicalPlan rewriteUnpartitionedTopN(
            FilterPlan filter,
            WindowPlan window,
            WindowSpec spec,
            long topK,
            boolean isTimestampRequired
    ) {
        final LogicalPlan input = window.getChild();
        if (input instanceof LimitPlan || input.isMaterialized() || input.isSharedProducer()) {
            return filter;
        }
        final OutputSchema inputSchema = input.getOutput();
        final IntList orderIds = spec.getOrderByColumnIds();
        final ObjList<SortDirection> orderDirs = spec.getOrderByDirections();
        final IntList orderPos = spec.getOrderByPositions();
        for (int i = 0, n = orderIds.size(); i < n; i++) {
            final int colId = orderIds.getQuick(i);
            if (colId < 0 || inputSchema.getColumnIndexById(colId) < 0) {
                return filter;
            }
        }
        final int inputTsColId = inputSchema.getTimestampColumnId();
        final int firstOrderColId = orderIds.getQuick(0);
        final int firstOrderIdx = inputSchema.getColumnIndexById(firstOrderColId);
        final int sortTsColId = ColumnType.isTimestamp(inputSchema.getColumnType(firstOrderIdx)) ? firstOrderColId : -1;
        final boolean isPreservingDesignatedTimestamp = sortTsColId == inputTsColId
                && (inputTsColId < 0 || orderDirs.getQuick(0) == SortDirection.ASCENDING);
        if (!isPreservingDesignatedTimestamp && isTimestampRequired) {
            return filter;
        }

        final SortPlan sort = planNodes.sorts.next().of(input, window.getPosition());
        sort.getColumnIds().addAll(orderIds);
        sort.getDirections().addAll(orderDirs);
        sort.getKeyPositions().addAll(orderPos);
        sort.deriveOutput();

        final LimitPlan limit = planNodes.limits.next().of(
                sort,
                planNodes.constants.next().ofInt((int) topK, filter.getPosition()),
                null,
                filter.getPosition()
        );
        limit.deriveOutput();
        window.replaceInput(0, limit);
        final int newTsColId = limit.getOutput().getTimestampColumnId();
        if (window.getOutput().getTimestampColumnId() != newTsColId) {
            window.getOutput().setTimestampColumnId(newTsColId);
            LogicalPlan child = window;
            for (int i = projections.size() - 1; i >= 0; i--) {
                final ProjectPlan project = projections.getQuick(i);
                project.getOutput().setTimestampIndex(
                        projectedTimestampIndex(project, child.getOutput().getTimestampColumnId())
                );
                child = project;
            }
            filter.deriveOutput();
        }
        return filter;
    }

    private LogicalPlan visit(LogicalPlan plan, boolean isTimestampRequired) throws SqlException {
        final boolean isProtected = plan.isMaterialized() || plan.isSharedProducer();
        final boolean isEffectiveRequired = isTimestampRequired || isProtected;
        final boolean isTemporalJoin = plan instanceof JoinPlan join && hasTemporalJoinStep(join);
        boolean isInputTimestampChanged = false;
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            final LogicalPlan child = plan.inputAt(i);
            final int prevTsColId = child.getOutput().getTimestampColumnId();
            final boolean isChildTimestampRequired = switch (plan) {
                case SampleByPlan _, FillPlan _, LatestByPlan _, HorizonJoinPlan _, WindowJoinPlan _,
                     GuardedReadPlan _, SetOperationPlan _ -> true;
                case AggregatePlan aggregate ->
                        aggregate.getTimestampColumnId() >= 0 || aggregate.getOutput().getTimestampIndex() >= 0;
                case SortPlan sort -> sort.isMarkoutHorizon();
                case ProjectPlan project ->
                        project.hasTimestampDeclaration() || isEffectiveRequired && project.getOutput().getTimestampIndex() >= 0;
                case WindowPlan window -> isEffectiveRequired || hasTimestampWindowFunction(window);
                case JoinPlan join -> isTemporalJoin
                        || ((isEffectiveRequired || join.hasExplicitTimestamp())
                        && join.getOrderedInputs().size() > 0
                        && child == join.getOrderedInputs().getQuick(0).getInput());
                case FilterPlan _, LimitPlan _, DistinctPlan _ -> isEffectiveRequired;
                default -> true;
            };
            final LogicalPlan rewritten = visit(child, isChildTimestampRequired);
            if (rewritten != child) {
                plan.replaceInput(i, rewritten);
            }
            if (rewritten.getOutput().getTimestampColumnId() != prevTsColId) {
                isInputTimestampChanged = true;
            }
        }
        if (isInputTimestampChanged) {
            if (plan instanceof ForwardingPlan forwarding) {
                forwarding.deriveOutput();
            } else if (plan instanceof ProjectPlan project && !project.hasTimestampDeclaration()) {
                project.getOutput().setTimestampIndex(
                        projectedTimestampIndex(project, project.getChild().getOutput().getTimestampColumnId())
                );
            } else if (plan instanceof WindowPlan window) {
                window.getOutput().setTimestampColumnId(window.getChild().getOutput().getTimestampColumnId());
            } else if (plan instanceof JoinPlan join) {
                deriveJoinTimestamps(join);
            }
        }
        return rewrite(plan, isEffectiveRequired);
    }
}
