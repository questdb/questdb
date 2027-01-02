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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.WindowLowering;
import io.questdb.griffin.engine.orderby.SortKeyEncoder;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ComparisonOperator;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.ForwardingPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinNullExtension;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.NullPlacement;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

/**
 * Rewrites ranked {@code row_number()}, {@code rank()}, and {@code dense_rank() <= 1} filters in the batch engine:
 * <ul>
 *     <li>Unpartitioned {@code row_number() OVER (ORDER BY ...) <= K} (or {@code < K}, {@code = K},
 *     {@code IN (...)}) pushes {@code SortPlan + LimitPlan(K)} below the {@link WindowPlan} so a
 *     bounded Top-K heap replaces a full sort while keeping the filter above the window intact.</li>
 *     <li>Unpartitioned {@code rank() OVER (ORDER BY ...) <= K} (and {@code dense_rank() <= 1}) over
 *     a pure scan/filter/project input pre-filters rows against the K-th sort key threshold via a
 *     bounded Top-K threshold subplan LEFT JOINed to the input so {@code rank()} runs only on the
 *     top-K rows and their ties while preserving exact SQL tie and NULL semantics.</li>
 *     <li>Partitioned {@code row_number() OVER (PARTITION BY keys ORDER BY ts DESC) = 1} (or
 *     {@code <= 1}, {@code < 2}) over a non-null native designated timestamp scan rewrites to a
 *     {@link LatestByPlan} plus a constant {@code 1L} projection, leaving any extra filter conjuncts
 *     above the {@link LatestByPlan}.</li>
 * </ul>
 */
final class WindowTopN implements OptimiserPass {
    private static final int MAX_RANK_KEY_COLUMNS = 4;
    private static final int MAX_RANK_INPUT_NODES = 16;
    private static final long MAX_TOP_N = 1_000_000L;
    private static final ExpressionVisitor NO_WITHIN = expression ->
            expression instanceof FunctionExpression call
                    && call.getPatternMatch() == FunctionFactory.PatternMatch.GEOHASH_PREFIX
                    ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private final CairoConfiguration configuration;
    private final OptimiserContext context;
    private final ObjList<BoundExpression> conjuncts = new ObjList<>();
    private final LogicalPlanCopier copier;
    private final IntList keyColumnIds = new IntList();
    private final PlanNodePools planNodes;
    private final ObjList<ProjectPlan> projections = new ObjList<>();
    private final IntList threshKeyIds = new IntList();
    private long extractedLong;
    private boolean hasExtractedExactOne;

    WindowTopN(CairoConfiguration configuration, OptimiserContext context, PlanNodePools planNodes, LogicalPlanCopier copier) {
        this.configuration = configuration;
        this.context = context;
        this.planNodes = planNodes;
        this.copier = copier;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        if (!context.isBatch()) {
            return plan;
        }
        return visit(plan, context.isTimestampRequired(), false);
    }

    @Override
    public void clear() {
        conjuncts.clear();
        keyColumnIds.clear();
        projections.clear();
        threshKeyIds.clear();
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
                || b.getNullsDescPos() != 0
                || !a.hasSameOrderNullPlacements(b)) {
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

    private boolean hasNonNullNativeTimestampScan(LogicalPlan plan, int tsColId) {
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
                            || filter.getPredicate().isVolatile()
                            || (configuration.useWithinLatestByOptimisation()
                            && !LogicalPlans.walkConjuncts(filter.getPredicate(), NO_WITHIN))) {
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
                    || LogicalPlans.isUnstableWithinExecution(expr)
                    || LogicalPlans.hasSubquery(expr)
                    || SqlExecutionRequirements.isObserved(expr)
                    || Fallibility.mayFailOnColumnValue(expr)) {
                return false;
            }
        }
        return true;
    }

    private static boolean isSupportedRankThresholdType(int columnType) {
        // FLOAT/DOUBLE are excluded because QuestDB window ranking compares floating-point peers
        // with a 1e-10 tolerance and groups non-finite values together, unlike exact SQL <= / >=.
        // STRING/SYMBOL are excluded because QuestDB sorts them by UTF-16 code units while SQL
        // < / <= / > / >= compares Unicode code points (which diverge on supplementary 4-byte UTF-8).
        return switch (ColumnType.tagOf(columnType)) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG,
                 ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.VARCHAR,
                 ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32,
                 ColumnType.DECIMAL64, ColumnType.DECIMAL128, ColumnType.DECIMAL256 -> true;
            default -> false;
        };
    }

    private static boolean isNullableRankKeyType(int columnType) {
        return switch (ColumnType.tagOf(columnType)) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT -> false;
            default -> true;
        };
    }

    private static boolean isCopyableRankInput(LogicalPlan plan) {
        int nodes = 0;
        LogicalPlan cur = plan;
        while (cur != null) {
            if (++nodes > MAX_RANK_INPUT_NODES || cur.isMaterialized() || cur.isSharedProducer()) {
                return false;
            }
            switch (cur) {
                case ScanPlan scan -> {
                    return !scan.getTableToken().isLiveView() && !scan.isUpdate();
                }
                case FilterPlan filter -> {
                    if (filter.getLimitCount() != null
                            || LogicalPlans.hasSubquery(filter.getPredicate())
                            || LogicalPlans.isUnstableWithinExecution(filter.getPredicate())
                            || SqlExecutionRequirements.isObserved(filter.getPredicate())
                            || Fallibility.mayFailOnColumnValue(filter.getPredicate())) {
                        return false;
                    }
                    cur = filter.getChild();
                }
                case ProjectPlan project -> {
                    if (!isPureProject(project) || project.hasTimestampDeclaration()) {
                        return false;
                    }
                    cur = project.getChild();
                }
                default -> {
                    return false;
                }
            }
        }
        return false;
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

    private LogicalPlan rewrite(LogicalPlan plan, boolean isTimestampRequired, boolean isOrderObserved) throws SqlException {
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
        boolean isAllRowNumber = true;
        for (int i = 0; i < fnCount; i++) {
            final WindowLowering.Family family = functions.getQuick(i).getOverload().getWindowLowering();
            if (family != WindowLowering.Family.ROW_NUMBER
                    && family != WindowLowering.Family.RANK
                    && family != WindowLowering.Family.DENSE_RANK) {
                return plan;
            }
            if (family != WindowLowering.Family.ROW_NUMBER) {
                isAllRowNumber = false;
            }
            if (specs.getQuick(i).getNullsDescPos() != 0 || i > 0 && !areEqualSpecs(firstSpec, specs.getQuick(i))) {
                return plan;
            }
        }
        conjuncts.clear();
        LogicalPlans.collectConjuncts(filter.getPredicate(), conjuncts);
        long bestRowNumberBound = Long.MAX_VALUE;
        boolean isBestExactOne = false;
        long bestRankBound = Long.MAX_VALUE;
        for (int i = 0; i < fnCount; i++) {
            final int filterColId = mapWindowColumnUp(window.getFunctionColumnIds().getQuick(i));
            if (filterColId < 0) {
                continue;
            }
            final WindowLowering.Family family = functions.getQuick(i).getOverload().getWindowLowering();
            final long bound = extractUpperBound(conjuncts, filterColId);
            if (family == WindowLowering.Family.ROW_NUMBER) {
                if (bound < bestRowNumberBound) {
                    bestRowNumberBound = bound;
                    isBestExactOne = hasExtractedExactOne;
                } else if (bound == 1 && hasExtractedExactOne) {
                    isBestExactOne = true;
                }
            } else if (family == WindowLowering.Family.RANK || family == WindowLowering.Family.DENSE_RANK && bound == 1) {
                if (bound < bestRankBound) {
                    bestRankBound = bound;
                }
            }
        }
        if (firstSpec.getPartitionBy().size() == 0) {
            if (bestRowNumberBound >= 1 && bestRowNumberBound <= MAX_TOP_N) {
                return rewriteUnpartitionedTopN(filter, window, firstSpec, bestRowNumberBound, isTimestampRequired, isOrderObserved);
            }
            if (bestRankBound >= 1 && bestRankBound <= MAX_TOP_N) {
                return rewriteUnpartitionedRankTopN(filter, window, firstSpec, bestRankBound, isTimestampRequired, isOrderObserved);
            }
            return plan;
        }
        if (isAllRowNumber && bestRowNumberBound == 1 && isBestExactOne) {
            return rewritePartitionedLatestBy(filter, window, firstSpec, isTimestampRequired, isOrderObserved);
        }
        return plan;
    }

    private LogicalPlan rewritePartitionedLatestBy(FilterPlan filter, WindowPlan window, WindowSpec spec, boolean isTimestampRequired, boolean isOrderObserved) {
        if (spec.getOrderByColumnIds().size() != 1
                || spec.getOrderByDirections().getQuick(0) != SortDirection.DESCENDING
                || spec.getNullsDescPos() != 0
                || spec.hasNullPlacement()) {
            return filter;
        }
        final int tsColId = spec.getOrderByColumnIds().getQuick(0);
        final LogicalPlan input = window.getChild();
        if (tsColId < 0 || !hasNonNullNativeTimestampScan(input, tsColId)) {
            return filter;
        }
        if ((isTimestampRequired || isOrderObserved) && LogicalPlans.scanThroughFilter(input) == null) {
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
        latest.setInputOrderPreserved(true);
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
        if (projections.size() > 0) {
            projections.getLast().replaceInput(0, project);
        } else {
            filter.replaceInput(0, project);
        }
        LogicalPlans.deriveNodeTimestamp(project);
        for (int i = projections.size() - 1; i >= 0; i--) {
            LogicalPlans.deriveNodeTimestamp(projections.getQuick(i));
        }
        if (conjuncts.size() == 1) {
            return filter.getChild();
        }
        LogicalPlans.deriveNodeTimestamp(filter);
        return filter;
    }

    private LogicalPlan rewriteUnpartitionedTopN(
            FilterPlan filter,
            WindowPlan window,
            WindowSpec spec,
            long topK,
            boolean isTimestampRequired,
            boolean isOrderObserved
    ) {
        final LogicalPlan input = window.getChild();
        if (input instanceof LimitPlan || input.isMaterialized() || input.isSharedProducer()) {
            return filter;
        }
        final OutputSchema inputSchema = input.getOutput();
        final IntList orderIds = spec.getOrderByColumnIds();
        final ObjList<SortDirection> orderDirs = spec.getOrderByDirections();
        final IntList orderPos = spec.getOrderByPositions();
        final boolean hasNullPlacement = spec.hasNullPlacement();
        for (int i = 0, n = orderIds.size(); i < n; i++) {
            final int colId = orderIds.getQuick(i);
            final int idx = colId < 0 ? -1 : inputSchema.getColumnIndexById(colId);
            if (idx < 0 || hasNullPlacement && !SortKeyEncoder.isEncodable(ColumnType.tagOf(inputSchema.getColumnType(idx)))) {
                return filter;
            }
        }
        final int inputTsColId = inputSchema.getTimestampColumnId();
        final int firstOrderColId = orderIds.getQuick(0);
        final int firstOrderIdx = inputSchema.getColumnIndexById(firstOrderColId);
        final int sortTsColId = ColumnType.isTimestamp(inputSchema.getColumnType(firstOrderIdx))
                && spec.getOrderByNullPlacement(0) == null ? firstOrderColId : -1;
        final boolean isPreservingDesignatedTimestamp = sortTsColId == inputTsColId
                && (inputTsColId < 0 || orderDirs.getQuick(0) == SortDirection.ASCENDING);
        if (isOrderObserved || !isPreservingDesignatedTimestamp && isTimestampRequired) {
            return filter;
        }

        final SortPlan sort = planNodes.sorts.next().of(input, window.getPosition());
        sort.getColumnIds().addAll(orderIds);
        sort.getDirections().addAll(orderDirs);
        sort.getKeyPositions().addAll(orderPos);
        if (hasNullPlacement) {
            for (int i = 0, n = orderIds.size(); i < n; i++) {
                final NullPlacement placement = spec.getOrderByNullPlacement(i);
                if (placement != null) {
                    sort.setNullPlacement(i, placement);
                }
            }
        }
        sort.deriveOutput();

        final LimitPlan limit = planNodes.limits.next().of(
                sort,
                planNodes.constants.next().ofInt((int) topK, filter.getPosition()),
                null,
                filter.getPosition()
        );
        limit.deriveOutput();
        window.replaceInput(0, limit);
        LogicalPlans.deriveNodeTimestamp(window);
        for (int i = projections.size() - 1; i >= 0; i--) {
            LogicalPlans.deriveNodeTimestamp(projections.getQuick(i));
        }
        LogicalPlans.deriveNodeTimestamp(filter);
        return filter;
    }

    private static String threshKeyName(int index) {
        return switch (index) {
            case 0 -> "__qdb_rk_k_0";
            case 1 -> "__qdb_rk_k_1";
            case 2 -> "__qdb_rk_k_2";
            default -> "__qdb_rk_k_3";
        };
    }

    private BoundExpression bindIsNull(int colId, int colType, OutputSchema schema, int pos) throws SqlException {
        return context.bindCall("=", pos, context.column(colId, colType, pos), planNodes.constants.next().ofNull(pos).markLiteral(), schema);
    }

    private BoundExpression bindIsNotNull(int colId, int colType, OutputSchema schema, int pos) throws SqlException {
        return context.bindCall("!=", pos, context.column(colId, colType, pos), planNodes.constants.next().ofNull(pos).markLiteral(), schema);
    }

    private BoundExpression buildRankThresholdPredicate(
            OutputSchema joinOut,
            OutputSchema inputSchema,
            WindowSpec spec,
            IntList orderIds,
            ObjList<SortDirection> orderDirs,
            int hasKColId,
            int pos
    ) throws SqlException {
        final int keyCount = orderIds.size();
        BoundExpression acc = null;
        for (int i = keyCount - 1; i >= 0; i--) {
            final int aId = orderIds.getQuick(i);
            final int bId = threshKeyIds.getQuick(i);
            final int type = inputSchema.getColumnType(inputSchema.getColumnIndexById(aId));
            final boolean isDesc = orderDirs.getQuick(i) == SortDirection.DESCENDING;
            final NullPlacement placement = spec.getOrderByNullPlacement(i);
            final boolean isNullsFirst = placement != null ? placement == NullPlacement.FIRST : !isDesc;
            final boolean isNullable = isNullableRankKeyType(type);
            if (i == keyCount - 1) {
                // a <=_ord b according to (isDesc, isNullsFirst)
                final BoundExpression cmp = context.bindCall(
                        isDesc ? ">=" : "<=",
                        pos,
                        context.column(aId, type, pos),
                        context.column(bId, type, pos),
                        joinOut
                );
                if (!isNullable) {
                    acc = cmp;
                } else if (!isNullsFirst) {
                    final BoundExpression bNull = bindIsNull(bId, type, joinOut, pos);
                    final BoundExpression aNotNullAndCmp = context.getRewriter().combineConjunction(
                            bindIsNotNull(aId, type, joinOut, pos), cmp, pos);
                    acc = context.bindCall("or", pos, bNull, aNotNullAndCmp, joinOut);
                } else {
                    final BoundExpression aNull = bindIsNull(aId, type, joinOut, pos);
                    final BoundExpression bNotNullAndCmp = context.getRewriter().combineConjunction(
                            bindIsNotNull(bId, type, joinOut, pos), cmp, pos);
                    acc = context.bindCall("or", pos, aNull, bNotNullAndCmp, joinOut);
                }
            } else {
                // (a <_ord b) OR (a ==_ord b AND acc)
                final BoundExpression strictCmp = context.bindCall(
                        isDesc ? ">" : "<",
                        pos,
                        context.column(aId, type, pos),
                        context.column(bId, type, pos),
                        joinOut
                );
                final BoundExpression eqCmp = context.bindCall(
                        "=",
                        pos,
                        context.column(aId, type, pos),
                        context.column(bId, type, pos),
                        joinOut
                );
                final BoundExpression ltExpr;
                final BoundExpression eqExpr;
                if (!isNullable) {
                    ltExpr = strictCmp;
                    eqExpr = eqCmp;
                } else {
                    ltExpr = !isNullsFirst
                            ? context.getRewriter().combineConjunction(
                            bindIsNotNull(aId, type, joinOut, pos),
                            context.bindCall("or", pos, bindIsNull(bId, type, joinOut, pos), strictCmp, joinOut),
                            pos
                    )
                            : context.getRewriter().combineConjunction(
                            bindIsNotNull(bId, type, joinOut, pos),
                            context.bindCall("or", pos, bindIsNull(aId, type, joinOut, pos), strictCmp, joinOut),
                            pos
                    );
                    final BoundExpression bothNull = context.getRewriter().combineConjunction(
                            bindIsNull(aId, type, joinOut, pos),
                            bindIsNull(bId, type, joinOut, pos),
                            pos
                    );
                    final BoundExpression bothNotNullAndEq = context.getRewriter().combineConjunction(
                            context.getRewriter().combineConjunction(
                                    bindIsNotNull(aId, type, joinOut, pos),
                                    bindIsNotNull(bId, type, joinOut, pos),
                                    pos
                            ),
                            eqCmp,
                            pos
                    );
                    eqExpr = context.bindCall("or", pos, bothNull, bothNotNullAndEq, joinOut);
                }
                final BoundExpression tieAndRest = context.getRewriter().combineConjunction(eqExpr, acc, pos);
                acc = context.bindCall("or", pos, ltExpr, tieAndRest, joinOut);
            }
        }
        final BoundExpression hasKNull = bindIsNull(hasKColId, ColumnType.INT, joinOut, pos);
        return context.bindCall("or", pos, hasKNull, acc, joinOut);
    }

    private LogicalPlan rewriteUnpartitionedRankTopN(
            FilterPlan filter,
            WindowPlan window,
            WindowSpec spec,
            long topK,
            boolean isTimestampRequired,
            boolean isOrderObserved
    ) throws SqlException {
        final LogicalPlan input = window.getChild();
        if (input instanceof LimitPlan || !isCopyableRankInput(input)) {
            return filter;
        }
        final OutputSchema inputSchema = input.getOutput();
        final IntList orderIds = spec.getOrderByColumnIds();
        final ObjList<SortDirection> orderDirs = spec.getOrderByDirections();
        final IntList orderPos = spec.getOrderByPositions();
        final int keyCount = orderIds.size();
        if (keyCount == 0 || keyCount > MAX_RANK_KEY_COLUMNS) {
            return filter;
        }
        for (int i = 0; i < keyCount; i++) {
            final int colId = orderIds.getQuick(i);
            final int idx = colId < 0 ? -1 : inputSchema.getColumnIndexById(colId);
            if (idx < 0 || !isSupportedRankThresholdType(inputSchema.getColumnType(idx))) {
                return filter;
            }
        }
        final int inputTsColId = inputSchema.getTimestampColumnId();
        final int firstOrderColId = orderIds.getQuick(0);
        final int firstOrderIdx = inputSchema.getColumnIndexById(firstOrderColId);
        final int sortTsColId = ColumnType.isTimestamp(inputSchema.getColumnType(firstOrderIdx))
                && spec.getOrderByNullPlacement(0) == null ? firstOrderColId : -1;
        final boolean isPreservingDesignatedTimestamp = sortTsColId == inputTsColId
                && (inputTsColId < 0 || orderDirs.getQuick(0) == SortDirection.ASCENDING);
        if (isOrderObserved || !isPreservingDesignatedTimestamp && isTimestampRequired) {
            return filter;
        }

        final int pos = window.getPosition();
        final LogicalPlan threshBase = copier.copy(input, pos);
        final OutputSchema copiedSchema = threshBase.getOutput();
        final SortPlan threshSort = planNodes.sorts.next().of(threshBase, pos);
        for (int i = 0; i < keyCount; i++) {
            final int srcIdx = inputSchema.getColumnIndexById(orderIds.getQuick(i));
            threshSort.getColumnIds().add(copiedSchema.getColumnId(srcIdx));
            threshSort.getDirections().add(orderDirs.getQuick(i));
            threshSort.getKeyPositions().add(orderPos.getQuick(i));
            final NullPlacement placement = spec.getOrderByNullPlacement(i);
            if (placement != null) {
                threshSort.setNullPlacement(i, placement);
            }
        }
        threshSort.deriveOutput();

        final LimitPlan threshLimit;
        if (topK == 1) {
            threshLimit = planNodes.limits.next().of(
                    threshSort,
                    planNodes.constants.next().ofInt(1, filter.getPosition()),
                    null,
                    filter.getPosition()
            );
        } else {
            threshLimit = planNodes.limits.next().of(
                    threshSort,
                    planNodes.constants.next().ofInt((int) (topK - 1), filter.getPosition()),
                    planNodes.constants.next().ofInt((int) topK, filter.getPosition()),
                    filter.getPosition()
            );
        }
        threshLimit.deriveOutput();

        final ProjectPlan threshProject = planNodes.projects.next().of(threshLimit, pos);
        final OutputSchema limitOut = threshLimit.getOutput();
        threshKeyIds.clear();
        for (int i = 0; i < keyCount; i++) {
            final int copiedColId = threshSort.getColumnIds().getQuick(i);
            final int copiedIdx = limitOut.getColumnIndexById(copiedColId);
            final int outColId = context.newColumnId();
            threshProject.getExpressions().add(context.column(copiedColId, limitOut.getColumnType(copiedIdx), pos));
            threshProject.getOutput().addColumnAs(limitOut, copiedIdx, outColId, threshKeyName(i), true);
            threshKeyIds.add(outColId);
        }
        final int hasKColId = context.newColumnId();
        threshProject.getExpressions().add(planNodes.constants.next().ofInt(1, pos));
        threshProject.getOutput().add(hasKColId, "__qdb_rk_has_k", ColumnType.INT, true);
        LogicalPlans.deriveNodeTimestamp(threshProject);

        final JoinPlan join = context.joinOf(input, pos);
        final JoinInput threshStep = planNodes.joinInputs.next().of(
                threshProject,
                JoinKind.LEFT_OUTER,
                context.uniqueInputAlias(join, "__qdb_rk_thresh"),
                pos
        );
        threshStep.setOnResidual(planNodes.constants.next().ofBoolean(true, pos));
        threshStep.setNullExtension(JoinNullExtension.BY_KEYS);
        join.getInputs().add(threshStep);
        join.getOrderedInputs().add(threshStep);
        join.addMissingInputColumns();
        LogicalPlans.deriveJoinTimestamps(join);

        final BoundExpression pred = buildRankThresholdPredicate(join.getOutput(), inputSchema, spec, orderIds, orderDirs, hasKColId, pos);
        final FilterPlan preFilter = planNodes.filters.next().of(join, pred, pos);
        preFilter.deriveOutput();

        final LogicalPlan narrowed = context.withoutAddedColumns(preFilter, inputSchema.getColumnCount());
        LogicalPlans.deriveTimestamps(narrowed);

        window.replaceInput(0, narrowed);
        LogicalPlans.deriveNodeTimestamp(window);
        for (int i = projections.size() - 1; i >= 0; i--) {
            LogicalPlans.deriveNodeTimestamp(projections.getQuick(i));
        }
        LogicalPlans.deriveNodeTimestamp(filter);
        return filter;
    }

    private LogicalPlan visit(LogicalPlan plan, boolean isTimestampRequired, boolean isOrderObserved) throws SqlException {
        final boolean isProtected = plan.isMaterialized() || plan.isSharedProducer();
        final boolean isEffectiveRequired = isTimestampRequired || isProtected;
        final boolean isEffectiveOrderObserved = isOrderObserved || isProtected;
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            final LogicalPlan child = plan.inputAt(i);
            final boolean isChildTimestampRequired = LogicalPlans.isChildTimestampRequired(plan, child, isEffectiveRequired);
            final boolean isChildOrderObserved = switch (plan) {
                case SampleByPlan _, FillPlan _, LatestByPlan _, HorizonJoinPlan _, WindowJoinPlan _,
                     GuardedReadPlan _, LimitPlan _ -> true;
                case AggregatePlan aggregate -> !LogicalPlans.isAggregateOrderIndependent(aggregate);
                case SortPlan _ -> false;
                case ProjectPlan project ->
                        isEffectiveOrderObserved || !LogicalPlans.areOrderIndependent(project.getExpressions());
                case FilterPlan filter ->
                        isEffectiveOrderObserved || !LogicalPlans.isOrderIndependent(filter.getPredicate());
                case WindowPlan window -> isEffectiveOrderObserved || !LogicalPlans.isInputOrderIgnored(window);
                case JoinPlan _, DistinctPlan _, SetOperationPlan _ -> isEffectiveOrderObserved;
                default -> true;
            };
            final LogicalPlan rewritten = visit(child, isChildTimestampRequired, isChildOrderObserved);
            if (rewritten != child) {
                plan.replaceInput(i, rewritten);
            }
        }
        LogicalPlans.deriveNodeTimestamp(plan);
        return rewrite(plan, isEffectiveRequired, isEffectiveOrderObserved);
    }
}
