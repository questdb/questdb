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

package io.questdb.test.griffin.batch;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FillMode;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.IndexOrder;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.junit.Assert;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;

final class PlanOrder {
    enum Mode {SEQUENCE, UNORDERED, KEYS, CUT}

    private static final double FLOAT_TOLERANCE = 1e-5;
    final LogicalPlan boundary;
    final LimitPlan limit;
    final Mode mode;
    private final boolean[] isFpColumn;
    private final int[] keys;
    private final double[] tolerance;

    private PlanOrder(Mode mode, int[] keys, double[] tolerance, boolean[] isFpColumn, LimitPlan limit, LogicalPlan boundary) {
        this.mode = mode;
        this.keys = keys;
        this.tolerance = tolerance;
        this.isFpColumn = isFpColumn;
        this.limit = limit;
        this.boundary = boundary;
    }

    private static boolean[] fpColumnFlags(OutputSchema output) {
        final int n = output.getColumnCount();
        final boolean[] flags = new boolean[n];
        for (int i = 0; i < n; i++) {
            final int tag = ColumnType.tagOf(output.getColumnType(i));
            flags[i] = tag == ColumnType.FLOAT || tag == ColumnType.DOUBLE;
        }
        return flags;
    }

    /**
     * Whether an aggregate of the plan under {@code node} computes a function whose value follows the order of its
     * input, see {@link FunctionFactory.OrderDependence#INPUT_ORDER}.
     */
    static boolean readsInputOrder(LogicalPlan node) {
        if (node instanceof GroupingPlan group) {
            for (int i = 0, n = group.getAggregates().size(); i < n; i++) {
                if (group.getAggregates().getQuick(i).getOverload().getOrderDependence() == FunctionFactory.OrderDependence.INPUT_ORDER) {
                    return true;
                }
            }
        }
        for (int i = 0, n = node.inputCount(); i < n; i++) {
            if (readsInputOrder(node.inputAt(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a join of the plan under {@code node} reads a set operation that keys its rows. BATCH joins the GROUP BY or
     * the join it runs instead, so it may build another side than legacy, and a join designates a timestamp only when the
     * side it builds is fixed, see {@link JoinInput#isMasterOrderLost}.
     */
    static boolean joinsKeyedSetOperation(LogicalPlan node) {
        return joinsKeyedSetOperation(node, false);
    }

    static PlanOrder of(LogicalPlan node) {
        return of(node, null);
    }

    /**
     * The order in which a test expects the rows of the plan under {@code root}, whose statement sorts them itself when
     * {@code isSorted}: that of the plan, where a join delivers its rows in any order, as BATCH picks the side it
     * builds, and at least the order of a designated timestamp, also through an ASOF or a LT JOIN of these rows. The rows make one sequence where a sort that legacy left
     * out orders them, or where an operation that reads the order of its input makes the rows themselves depend on it.
     */
    static PlanOrder ofExpected(LogicalPlan root, boolean isSorted) {
        final PlanOrder order = of(root, null, false);
        if (order.mode == Mode.CUT) {
            return new PlanOrder(Mode.SEQUENCE, null, order.tolerance, order.isFpColumn, null, null);
        }
        if (order.mode == Mode.UNORDERED && order.limit == null) {
            // a join that may read either side first gives up the timestamp that its output names
            final int timestampIndex = joinsKeyedSetOperation(root) ? -1 : PhysicalProperties.timestampIndex(root);
            if (timestampIndex >= 0) {
                return new PlanOrder(Mode.KEYS, new int[]{timestampIndex}, order.tolerance, order.isFpColumn, null, null);
            }
            if (isSorted) {
                return new PlanOrder(Mode.SEQUENCE, null, order.tolerance, order.isFpColumn, null, null);
            }
        }
        return order;
    }

    /**
     * The order in which a test expects the rows under the projections at {@code root}, see {@link #ofExpected}, when it
     * leaves some of them open and the projections pass their columns on without the keys that rank them; null otherwise.
     * A LIMIT may lie above the projections or below them. The boundary is the node whose rows hold the keys, without
     * the LIMIT.
     */
    static PlanOrder ofHiddenKeys(LogicalPlan root, boolean isSorted) {
        if (projectedColumns(root) == null || of(root, null, false).mode != Mode.CUT) {
            return null;
        }
        final LimitPlan upper = root instanceof LimitPlan limit ? limit : null;
        final LogicalPlan ranked = LogicalPlans.skipProjects(upper != null ? upper.getChild() : root);
        final PlanOrder order = ofExpected(ranked, isSorted);
        if (order.mode == Mode.SEQUENCE || upper != null && order.limit != null) {
            return null;
        }
        final LimitPlan limit = upper != null ? upper : order.limit;
        return new PlanOrder(order.mode, order.keys, order.tolerance, order.isFpColumn, limit, order.limit != null ? order.limit.getChild() : ranked);
    }

    static PlanOrder of(LogicalPlan node, LimitPlan ignored) {
        return of(node, ignored, true);
    }

    /**
     * The order of the rows of {@code node} without the bounds of the LIMIT {@code ignored}. {@code isLegacyOrder}: a
     * join delivers the rows in legacy's order, that of its master, and legacy ranks the rows of equal sort keys by
     * their row ids, see {@link #hasOpenTieOrder}.
     */
    private static PlanOrder of(LogicalPlan node, LimitPlan ignored, boolean isLegacyOrder) {
        if (node == ignored) {
            return of(ignored.getChild(), null, isLegacyOrder);
        }
        final PlanOrder input = node.inputCount() == 0 ? null : of(node.inputAt(0), ignored, isLegacyOrder);
        final OutputSchema output = node.getOutput();
        final double[] tolerance = new double[output.getColumnCount()];
        final boolean[] isFpColumn = fpColumnFlags(output);
        // the columns that the node passes on stay as far off, also above a cut
        for (int i = 0; input != null && !(node instanceof GroupingPlan) && i < tolerance.length; i++) {
            final int from = sourceColumn(node, i);
            if (from >= 0) {
                tolerance[i] = input.tolerance[from];
            } else if (node instanceof ProjectPlan project) {
                tolerance[i] = computedTolerance(project.getExpressions().getQuick(i), node.inputAt(0).getOutput(), input.tolerance);
            }
        }
        final boolean isHiddenKeyCut = isHiddenKeyProjectionCut(node, input, ignored, isLegacyOrder);
        if (node instanceof DistinctPlan && input != null && input.limit == null) {
            // DISTINCT depends only on the set of input rows, never on their order: dropping hidden sort/bucket keys
            // in a projection directly beneath DISTINCT is not a real order cut (unlike an order-dependent aggregate or LIMIT).
            if (input.mode != Mode.CUT || isHiddenKeyCut) {
                return new PlanOrder(Mode.UNORDERED, null, tolerance, isFpColumn, null, null);
            }
        }
        final boolean absorbsHiddenKeyCut = isHiddenKeyCut && (
                node instanceof SortPlan
                        || node instanceof GroupingPlan group && isOrderIndependent(group)
                        || node instanceof JoinPlan join && isNonTemporalJoin(join)
                        || node instanceof SetOperationPlan set && set.getOperation().isRowKeyed()
        );
        if (input != null && !(node instanceof ProjectPlan) && !absorbsHiddenKeyCut && (input.mode == Mode.CUT || input.limit != null)) {
            return new PlanOrder(Mode.CUT, null, tolerance, isFpColumn, input.limit, input.boundary != null ? input.boundary : input.limit);
        }
        if (node instanceof GroupingPlan group) {
            int count = group.getGroupingExpressions().size();
            boolean hasOrderCut = false;
            for (int i = 0; i < group.getAggregates().size(); i++) {
                final FunctionExpression call = group.getAggregates().getQuick(i);
                // a value that follows the order of the input reads an order the input leaves open
                if (input != null && input.mode != Mode.SEQUENCE && call.getOverload().getOrderDependence() != FunctionFactory.OrderDependence.NONE) {
                    hasOrderCut = true;
                }
                tolerance[count + i] = Math.max(
                        accumulationTolerance(call),
                        input != null ? computedTolerance(call, group.getChild().getOutput(), input.tolerance) : 0
                );
            }
            if (hasOrderCut) {
                return new PlanOrder(Mode.CUT, null, tolerance, isFpColumn, null, group.getChild());
            }
            if (group instanceof SampleByPlan sample) {
                if (!PlanToFactoryRules.isKeyedSampleBy(sample)) {
                    return new PlanOrder(Mode.SEQUENCE, null, tolerance, isFpColumn, null, null);
                }
                final int bucketKeyIndex = sample.getBucketKeyIndex();
                if (bucketKeyIndex >= 0) {
                    return new PlanOrder(Mode.KEYS, new int[]{bucketKeyIndex}, tolerance, isFpColumn, null, null);
                }
                return new PlanOrder(Mode.UNORDERED, null, tolerance, isFpColumn, null, null);
            }
            if (group instanceof AggregatePlan agg && agg.getAlgorithm() != null && agg.getStreamKeyIndex() >= 0) {
                if (count == 1) {
                    return new PlanOrder(Mode.SEQUENCE, null, tolerance, isFpColumn, null, null);
                }
                return new PlanOrder(Mode.KEYS, new int[]{agg.getStreamKeyIndex()}, tolerance, isFpColumn, null, null);
            }
            final boolean ordered = count == 0;
            return new PlanOrder(ordered ? Mode.SEQUENCE : Mode.UNORDERED, null, tolerance, isFpColumn, null, null);
        }
        if (input == null) {
            // a read of several index keys for an aggregate without keys delivers them key by key within each page frame
            final boolean isKeyPerFrame = node instanceof ScanPlan scan
                    && scan.getAccessPath() != null && scan.getIndexOrder() == IndexOrder.KEY_PER_FRAME;
            return new PlanOrder(isKeyPerFrame ? Mode.UNORDERED : Mode.SEQUENCE, null, tolerance, isFpColumn, null, null);
        }
        Mode mode = absorbsHiddenKeyCut ? Mode.UNORDERED : input.mode;
        LogicalPlan boundary = absorbsHiddenKeyCut ? null : input.boundary;
        LimitPlan limit = input.limit;
        int[] keys = absorbsHiddenKeyCut ? null : input.keys;
        if (node instanceof LatestByPlan latest) {
            if (mode != Mode.SEQUENCE) {
                return new PlanOrder(Mode.CUT, null, tolerance, isFpColumn, null, node.inputAt(0));
            }
            if (latest.getAlgorithm() == LatestByPlan.Algorithm.LIGHT) {
                mode = Mode.UNORDERED;
            }
        } else if (node instanceof SortPlan sort) {
            if (isUniqueGroupingSort(sort, output, tolerance)) {
                mode = Mode.SEQUENCE;
                keys = null;
            } else if (mode != Mode.SEQUENCE || isLegacyOrder && hasOpenTieOrder(sort)) {
                mode = Mode.KEYS;
                keys = new int[sort.getColumnIds().size()];
                for (int i = 0; i < keys.length; i++) {
                    keys[i] = output.getColumnIndexById(sort.getColumnIds().getQuick(i));
                    Assert.assertTrue("missing sort key", keys[i] >= 0);
                }
            }
        } else if (node instanceof SetOperationPlan set) {
            // BATCH runs every set operation but UNION ALL as a GROUP BY or a Hash Semi or Anti Join
            if (set.getOperation().isRowKeyed() || of(set.getRight(), ignored, isLegacyOrder).mode != Mode.SEQUENCE || mode != Mode.SEQUENCE) {
                mode = Mode.UNORDERED;
            }
        } else if (node instanceof JoinPlan join) {
            for (int i = 1; i < join.getInputs().size(); i++) {
                final JoinInput step = join.getInputs().getQuick(i);
                final LogicalPlan right = step.getInput();
                final boolean rightUnordered = right != null && of(right, ignored, isLegacyOrder).mode != Mode.SEQUENCE;
                // a row of the master of an ASOF or a LT JOIN finds its match by its own time, whichever row of that time comes first
                final boolean isMatchedByRow = !isLegacyOrder && (step.getJoinType() == JoinKind.ASOF || step.getJoinType() == JoinKind.LT);
                if (step.getJoinType().isTemporal() && (rightUnordered || mode != Mode.SEQUENCE && !isMatchedByRow)) {
                    return new PlanOrder(Mode.CUT, null, tolerance, isFpColumn, null, rightUnordered ? right : join.inputAt(0));
                }
                if (!step.getJoinType().isTemporal() || step.isKeyed() && step.getJoinType().isMasterNulling() || rightUnordered || mode != Mode.SEQUENCE) {
                    mode = Mode.UNORDERED;
                    keys = null;
                }
            }
        } else if (node instanceof FillPlan fill) {
            final int tsIndex = output.getColumnIndexById(fill.getTimestampColumnId());
            if (tsIndex >= 0) {
                boolean hasKeys = LogicalPlans.skipFilters(fill.getChild()) instanceof AggregatePlan agg && agg.hasGroupingSets();
                final IntList targets = fill.getTargetColumnIds();
                final ObjList<FillMode> modes = fill.getModes();
                for (int i = 0, n = output.getColumnCount(); !hasKeys && i < n; i++) {
                    if (i == tsIndex) {
                        continue;
                    }
                    final int target = targets.indexOf(output.getColumnId(i), 0, targets.size());
                    if (target < 0 || modes.getQuick(target) == FillMode.KEY) {
                        hasKeys = true;
                    }
                }
                if (hasKeys) {
                    mode = Mode.KEYS;
                    keys = new int[]{tsIndex};
                } else {
                    mode = Mode.SEQUENCE;
                    keys = null;
                }
            }
            for (int i = 0, n = fill.getTargetColumnIds().size(); i < n; i++) {
                if (fill.getModes().getQuick(i) == FillMode.PREV_COLUMN) {
                    final int dst = output.getColumnIndexById(fill.getTargetColumnIds().getQuick(i));
                    final int src = fill.getChild().getOutput().getColumnIndexById(fill.getSourceColumnIds().getQuick(i));
                    if (dst >= 0 && src >= 0) {
                        tolerance[dst] = Math.max(tolerance[dst], input.tolerance[src]);
                    }
                }
            }
        } else if (node instanceof LimitPlan bound && mode != Mode.SEQUENCE) {
            limit = bound;
        } else if (node instanceof WindowJoinPlan windowJoin) {
            final ObjList<WindowJoinStep> steps = windowJoin.getSteps();
            for (int s = 0, m = steps.size(); s < m; s++) {
                final WindowJoinStep step = steps.getQuick(s);
                final ObjList<FunctionExpression> aggs = step.getAggregates();
                final IntList aggIds = step.getAggregateColumnIds();
                for (int i = 0, n = aggs.size(); i < n; i++) {
                    final int colIdx = output.getColumnIndexById(aggIds.getQuick(i));
                    if (colIdx >= 0) {
                        tolerance[colIdx] = accumulationTolerance(aggs.getQuick(i));
                    }
                }
            }
        } else if (node instanceof WindowPlan window) {
            final ObjList<FunctionExpression> functions = window.getFunctions();
            final IntList functionIds = window.getFunctionColumnIds();
            for (int i = 0, n = functions.size(); i < n; i++) {
                final int colIdx = output.getColumnIndexById(functionIds.getQuick(i));
                if (colIdx >= 0) {
                    tolerance[colIdx] = accumulationTolerance(functions.getQuick(i));
                }
            }
            if (mode != Mode.SEQUENCE) {
                mode = Mode.CUT;
                boundary = node.inputAt(0);
            }
        }
        if (node instanceof ProjectPlan && input.limit != null && mode != Mode.CUT) {
            boolean identical = tolerance.length == input.tolerance.length;
            for (int i = 0; identical && i < tolerance.length; i++) {
                identical = sourceColumn(node, i) == i;
            }
            if (!identical) {
                return new PlanOrder(Mode.CUT, null, tolerance, isFpColumn, input.limit, input.limit);
            }
        }
        if (keys != null && node instanceof ProjectPlan && mode != Mode.CUT) {
            final int[] mapped = new int[keys.length];
            Arrays.fill(mapped, -1);
            for (int i = 0; i < tolerance.length; i++) {
                final int from = sourceColumn(node, i);
                for (int j = 0; j < keys.length; j++) {
                    if (from == keys[j]) {
                        mapped[j] = i;
                    }
                }
            }
            if (Arrays.stream(mapped).anyMatch(i -> i < 0)) {
                return new PlanOrder(Mode.CUT, null, tolerance, isFpColumn, input.limit, node.inputAt(0));
            }
            keys = mapped;
        }
        return new PlanOrder(mode, keys, tolerance, isFpColumn, limit, boundary);
    }

    private static double accumulationTolerance(FunctionExpression call) {
        return switch (call.getName()) {
            // sum_t is the sum of the tests
            case "sum", "sum_t", "avg", "ksum", "nsum", "geomean", "haversine_dist_deg", "corr", "covar_pop",
                 "covar_samp", "regr_intercept", "regr_r2", "regr_slope",
                 "stddev", "stddev_pop", "stddev_samp", "var_pop", "var_samp", "variance", "vwap", "weighted_avg",
                 "weighted_stddev", "weighted_stddev_freq", "weighted_stddev_rel" ->
                    switch (ColumnType.tagOf(call.getDataType())) {
                        case ColumnType.DOUBLE -> 1e-12;
                        case ColumnType.FLOAT -> FLOAT_TOLERANCE;
                        default -> 0;
                    };
            // the third and fourth moments raise the rounding of a merge of partial states to the power of their order
            case "skewness", "skewness_pop", "skewness_samp", "kurtosis", "kurtosis_pop", "kurtosis_samp" -> 1e-9;
            default -> 0;
        };
    }

    /**
     * The tolerance of a value that {@code expression} computes from columns of {@code source}: a floating point value is
     * as far off as all the columns it reads together, and any other must be equal. Two sums that nearly cancel are
     * further off, which a test has to say for itself.
     */
    private static double computedTolerance(BoundExpression expression, OutputSchema source, double[] sourceTolerance) {
        final int type = ColumnType.tagOf(expression.getDataType());
        if (type != ColumnType.DOUBLE && type != ColumnType.FLOAT) {
            return 0;
        }
        final double[] sum = {0};
        expression.walk(read -> {
            if (read instanceof ColumnExpression column) {
                final int index = source.getColumnIndexById(column.getColumnId());
                sum[0] += index >= 0 ? sourceTolerance[index] : 0;
            }
            return TreeWalk.CONTINUE;
        });
        return type == ColumnType.FLOAT && sum[0] > 0 ? Math.max(sum[0], FLOAT_TOLERANCE) : sum[0];
    }

    /**
     * Whether the engines may rank the rows of equal keys of a sort by row id differently (doc 03): a composite input's
     * row ids are legacy's, and over a backward scan the row ids follow the frames each plan's scan cuts.
     */
    private static boolean hasOpenTieOrder(SortPlan sort) {
        final SortPlan.Algorithm algorithm = sort.getAlgorithm();
        if (algorithm == null) {
            return false;
        }
        switch (algorithm) {
            case LIGHT, LIMITED, PRESORTED_LIMITED -> {
                final LogicalPlan input = sortInput(sort);
                if (input instanceof SampleByPlan sample && !PlanToFactoryRules.isKeyedSampleBy(sample)
                        && sort.getColumnIds().contains(sample.getTimestampColumnId())) {
                    return false;
                }
                if (input instanceof AggregatePlan agg && agg.getAlgorithm() != null && agg.getStreamKeyIndex() >= 0
                        && agg.getGroupingExpressions().size() == 1
                        && sort.getColumnIds().contains(agg.getOutput().getColumnId(agg.getStreamKeyIndex()))) {
                    return false;
                }
                if (!(input instanceof ScanPlan scan)) {
                    return true;
                }
                if (scan.getScanDirection() == SortDirection.DESCENDING) {
                    return true;
                }
                return isDescendingTimestampSort(sort, scan);
            }
            case MATERIALIZED, COPIED_LIMITED, PRESORTED_COPIED_LIMITED -> {
                final LogicalPlan input = sortInput(sort);
                if (input instanceof WindowPlan) {
                    return true;
                }
                return input instanceof ScanPlan scan
                        && (scan.getScanDirection() == SortDirection.DESCENDING || isDescendingTimestampSort(sort, scan));
            }
            default -> {
                return false;
            }
        }
    }

    private static boolean isHiddenKeyProjectionCut(LogicalPlan node, PlanOrder input, LimitPlan ignored, boolean isLegacyOrder) {
        if (input == null || input.mode != Mode.CUT || input.limit != null || input.boundary == null) {
            return false;
        }
        LogicalPlan cursor = node.inputAt(0);
        boolean sawProject = false;
        while (cursor != null && cursor != input.boundary) {
            if (cursor instanceof ProjectPlan) {
                sawProject = true;
            } else if (!(cursor instanceof FilterPlan)) {
                return false;
            }
            cursor = cursor.inputAt(0);
        }
        return sawProject && cursor == input.boundary
                && of(input.boundary, ignored, isLegacyOrder).mode == Mode.KEYS;
    }

    private static boolean isNonTemporalJoin(JoinPlan join) {
        for (int i = 1, n = join.getInputs().size(); i < n; i++) {
            if (join.getInputs().getQuick(i).getJoinType().isTemporal()) {
                return false;
            }
        }
        return true;
    }

    private static boolean isOrderIndependent(GroupingPlan group) {
        for (int i = 0, n = group.getAggregates().size(); i < n; i++) {
            if (group.getAggregates().getQuick(i).getOverload().getOrderDependence() != FunctionFactory.OrderDependence.NONE) {
                return false;
            }
        }
        return true;
    }

    private static boolean isDescendingTimestampSort(SortPlan sort, ScanPlan scan) {
        if (sort.getColumnIds().size() == 0 || sort.getDirections().getQuick(0) != SortDirection.DESCENDING) {
            return false;
        }
        int colId = sort.getColumnIds().getQuick(0);
        for (LogicalPlan node = sort.getChild(); node != scan; node = node.inputAt(0)) {
            if (node instanceof ProjectPlan project) {
                colId = LogicalPlans.orderSourceColumnId(project, colId);
                if (colId < 0) {
                    return false;
                }
            }
        }
        return colId == scan.getOutput().getTimestampColumnId();
    }

    private static LogicalPlan sortInput(SortPlan sort) {
        LogicalPlan input = sort.getChild();
        while (input instanceof ProjectPlan || input instanceof FilterPlan || input instanceof LimitPlan
                || input instanceof SortPlan nested && !nested.requiresSort()) {
            input = input.inputAt(0);
        }
        return input;
    }

    private static boolean isUniqueGroupingSort(SortPlan sort, OutputSchema output, double[] tolerance) {
        final IntList sortIds = sort.getColumnIds();
        // A tolerant sort key (e.g. AVG(double) whose partial sums may differ within floating-point tolerance)
        // leaves ties within tolerance open, so later keys cannot fix a strict sequence order across engines.
        for (int s = 0, sn = sortIds.size(); s < sn; s++) {
            final int colIdx = output.getColumnIndexById(sortIds.getQuick(s));
            if (colIdx >= 0 && tolerance[colIdx] > 0) {
                return false;
            }
        }
        for (LogicalPlan source = sort.getChild(); source != null; source = source.inputAt(0)) {
            if (source instanceof GroupingPlan group) {
                if (group instanceof AggregatePlan agg && agg.hasGroupingSets()) {
                    return false;
                }
                final int keyCount = group.getGroupingExpressions().size();
                if (keyCount == 0) {
                    return true;
                }
                if (sortIds.size() < keyCount) {
                    return false;
                }
                final OutputSchema groupOut = group.getOutput();
                for (int k = 0; k < keyCount; k++) {
                    if (!sortCoversColumn(sort, source, groupOut.getColumnId(k), sortIds)) {
                        return false;
                    }
                }
                return true;
            }
            if (source instanceof LatestByPlan latest) {
                final IntList latestKeys = latest.getKeyColumnIds();
                if (latestKeys.size() == 0) {
                    return true;
                }
                if (sortIds.size() >= latestKeys.size()) {
                    boolean isCovered = true;
                    for (int k = 0, n = latestKeys.size(); k < n; k++) {
                        if (!sortCoversColumn(sort, source, latestKeys.getQuick(k), sortIds)) {
                            isCovered = false;
                            break;
                        }
                    }
                    if (isCovered) {
                        return true;
                    }
                }
                // LATEST ON only subsets rows from its input, preserving uniqueness of underlying grouping keys.
                continue;
            }
            if (!(source instanceof ProjectPlan || source instanceof FilterPlan || source instanceof LimitPlan
                    || source instanceof SortPlan || source instanceof DistinctPlan)) {
                return false;
            }
        }
        return false;
    }

    private static boolean sortCoversColumn(SortPlan sort, LogicalPlan source, int targetColumnId, IntList sortIds) {
        for (int s = 0, sn = sortIds.size(); s < sn; s++) {
            int id = sortIds.getQuick(s);
            for (LogicalPlan p = sort.getChild(); p != source && id >= 0; p = p.inputAt(0)) {
                if (p instanceof ProjectPlan project) {
                    final ColumnExpression col = LogicalPlans.passedColumn(project, id);
                    id = col != null && !col.isCast() ? col.getColumnId() : -1;
                }
            }
            if (id == targetColumnId) {
                return true;
            }
        }
        return false;
    }

    private static boolean joinsKeyedSetOperation(LogicalPlan node, boolean isJoined) {
        if (isJoined && node instanceof SetOperationPlan set && set.getOperation().isRowKeyed()) {
            return true;
        }
        if (node instanceof JoinPlan join) {
            final ObjList<JoinInput> ordered = join.getOrderedInputs();
            for (int i = 1, n = ordered.size(); i < n; i++) {
                final JoinInput step = ordered.getQuick(i);
                if (step.getJoinType() == JoinKind.INNER
                        && step.isKeyed()
                        && !step.isMasterBuildHinted()
                        && (step.getAlgorithm() == JoinInput.Algorithm.HASH
                        || step.getBuildSide() == BuildSide.FIXED_MASTER)
                        && step.getInput() != null
                        && PlanToFactoryRules.copyRejectedColumn(step.getInput()) < 0) {
                    return true;
                }
            }
        }
        for (int i = 0, n = node.inputCount(); i < n; i++) {
            if (joinsKeyedSetOperation(node.inputAt(i), isJoined || node instanceof JoinPlan)) {
                return true;
            }
        }
        return false;
    }

    /**
     * The columns of the first node under the projections at {@code root}, or under a LIMIT there, that the columns of
     * the root pass on, or null when one of them is computed or no projection is there.
     */
    static int[] projectedColumns(LogicalPlan root) {
        if (root instanceof LimitPlan limit) {
            root = limit.getChild();
        }
        if (!(root instanceof ProjectPlan)) {
            return null;
        }
        final int[] columns = new int[root.getOutput().getColumnCount()];
        Arrays.setAll(columns, i -> i);
        for (LogicalPlan node = root; node instanceof ProjectPlan; node = node.inputAt(0)) {
            for (int i = 0; i < columns.length; i++) {
                columns[i] = sourceColumn(node, columns[i]);
                if (columns[i] < 0) {
                    return null;
                }
            }
        }
        return columns;
    }

    static int sourceColumn(LogicalPlan node, int column) {
        final OutputSchema source = node.inputAt(0).getOutput();
        if (node instanceof ProjectPlan project) {
            if (project.getExpressions().getQuick(column) instanceof ColumnExpression expression) {
                return source.getColumnIndexById(expression.getColumnId());
            }
            return -1;
        }
        return source.getColumnIndexById(node.getOutput().getColumnId(column));
    }

    void compare(List<List<String>> reference, List<List<String>> result) {
        compareSlice(reference, 0, reference.size(), result);
    }

    /**
     * Compares tab/newline-encoded {@code legacyRows} and {@code batchRows} directly without materializing
     * {@code List<List<String>>} for the full result set, keeping memory compact for multi-million-row fuzz runs.
     * Precondition: {@code mode != Mode.CUT && limit == null && boundary == null}.
     */
    void compareEncoded(CharSequence legacyRows, CharSequence batchRows, int columnCount) {
        assert mode != Mode.CUT && limit == null && boundary == null;
        final int legacyLimit = stripTrailingNewlines(legacyRows);
        final int batchLimit = stripTrailingNewlines(batchRows);
        final int legacyCount = countEncodedRows(legacyRows, legacyLimit);
        final int batchCount = countEncodedRows(batchRows, batchLimit);
        Assert.assertEquals("row count", legacyCount, batchCount);
        if (legacyCount == 0) {
            return;
        }
        final boolean allZeroTol = isAllZeroTolerance();
        final boolean hasFp = hasFpColumn();
        final int[] lStarts = new int[columnCount];
        final int[] lEnds = new int[columnCount];
        final int[] bStarts = new int[columnCount];
        final int[] bEnds = new int[columnCount];
        if (mode == Mode.SEQUENCE) {
            int lPos = 0;
            int bPos = 0;
            for (int row = 0; row < legacyCount; row++) {
                final int lEnd = nextRowEnd(legacyRows, lPos, legacyLimit);
                final int bEnd = nextRowEnd(batchRows, bPos, batchLimit);
                final int lCols = parseCellBounds(legacyRows, lPos, lEnd, lStarts, lEnds);
                final int bCols = parseCellBounds(batchRows, bPos, bEnd, bStarts, bEnds);
                if (!sameEncodedRow(legacyRows, lStarts, lEnds, lCols, batchRows, bStarts, bEnds, bCols)) {
                    Assert.fail("row " + row + ": " + formatEncodedRow(legacyRows, lPos, lEnd)
                            + " != " + formatEncodedRow(batchRows, bPos, bEnd));
                }
                lPos = lEnd + 1;
                bPos = bEnd + 1;
            }
            return;
        }
        if (mode == Mode.UNORDERED) {
            checkEncodedMembers(legacyRows, 0, legacyLimit, batchRows, 0, batchLimit, legacyCount, columnCount, allZeroTol, hasFp, lStarts, lEnds, bStarts, bEnds);
            return;
        }
        // Mode.KEYS: compare one tie-group at a time in lockstep.
        final int[] refStarts = new int[columnCount];
        final int[] refEnds = new int[columnCount];
        int lPos = 0;
        int bPos = 0;
        int row = 0;
        while (row < legacyCount) {
            final int groupLStart = lPos;
            int lEnd = nextRowEnd(legacyRows, lPos, legacyLimit);
            final int refCols = parseCellBounds(legacyRows, lPos, lEnd, refStarts, refEnds);
            int groupLEnd = lEnd;
            lPos = lEnd + 1;
            int groupSize = 1;
            while (row + groupSize < legacyCount) {
                final int nextEnd = nextRowEnd(legacyRows, lPos, legacyLimit);
                parseCellBounds(legacyRows, lPos, nextEnd, lStarts, lEnds);
                if (!sameEncodedKeys(legacyRows, refStarts, refEnds, legacyRows, lStarts, lEnds)) {
                    break;
                }
                groupLEnd = nextEnd;
                lPos = nextEnd + 1;
                groupSize++;
            }
            if (groupSize == 1) {
                final int bEnd = nextRowEnd(batchRows, bPos, batchLimit);
                final int bCols = parseCellBounds(batchRows, bPos, bEnd, bStarts, bEnds);
                if (!sameEncodedRow(legacyRows, refStarts, refEnds, refCols, batchRows, bStarts, bEnds, bCols)) {
                    Assert.fail("unexpected row or multiplicity " + formatEncodedRow(batchRows, bPos, bEnd));
                }
                bPos = bEnd + 1;
            } else {
                final int groupBStart = bPos;
                int groupBEnd = bPos;
                for (int g = 0; g < groupSize; g++) {
                    groupBEnd = nextRowEnd(batchRows, bPos, batchLimit);
                    bPos = groupBEnd + 1;
                }
                checkEncodedMembers(legacyRows, groupLStart, groupLEnd, batchRows, groupBStart, groupBEnd, groupSize, columnCount, allZeroTol, hasFp, lStarts, lEnds, bStarts, bEnds);
            }
            row += groupSize;
        }
    }

    private void checkEncodedMembers(
            CharSequence legacyRows,
            int legacyStart,
            int legacyEnd,
            CharSequence batchRows,
            int batchStart,
            int batchEnd,
            int rowCount,
            int columnCount,
            boolean allZeroTol,
            boolean hasFp,
            int[] aStarts,
            int[] aEnds,
            int[] bStarts,
            int[] bEnds
    ) {
        if (allZeroTol) {
            int capacity = 16;
            int mask = capacity - 1;
            int[] starts = new int[capacity];
            int[] ends = new int[capacity];
            int[] counts = new int[capacity];
            Arrays.fill(starts, -1);
            int unique = 0;

            int pos = legacyStart;
            for (int r = 0; r < rowCount; r++) {
                final int end = nextRowEnd(legacyRows, pos, legacyEnd);
                final int aCols = hasFp ? parseCellBounds(legacyRows, pos, end, aStarts, aEnds) : columnCount;
                final int hash = hasFp
                        ? hashRowNormalized(legacyRows, aStarts, aEnds, aCols)
                        : hashSlice(legacyRows, pos, end);
                int slot = hash & mask;
                while (true) {
                    final int s = starts[slot];
                    if (s == -1) {
                        starts[slot] = pos;
                        ends[slot] = end;
                        counts[slot] = 1;
                        if (++unique * 2 >= capacity) {
                            final int newCapacity = capacity << 1;
                            final int newMask = newCapacity - 1;
                            final int[] newStarts = new int[newCapacity];
                            final int[] newEnds = new int[newCapacity];
                            final int[] newCounts = new int[newCapacity];
                            Arrays.fill(newStarts, -1);
                            for (int i = 0; i < capacity; i++) {
                                final int os = starts[i];
                                if (os != -1) {
                                    final int oe = ends[i];
                                    final int rh;
                                    if (hasFp) {
                                        final int rc = parseCellBounds(legacyRows, os, oe, bStarts, bEnds);
                                        rh = hashRowNormalized(legacyRows, bStarts, bEnds, rc);
                                    } else {
                                        rh = hashSlice(legacyRows, os, oe);
                                    }
                                    int ns = rh & newMask;
                                    while (newStarts[ns] != -1) {
                                        ns = (ns + 1) & newMask;
                                    }
                                    newStarts[ns] = os;
                                    newEnds[ns] = oe;
                                    newCounts[ns] = counts[i];
                                }
                            }
                            capacity = newCapacity;
                            mask = newMask;
                            starts = newStarts;
                            ends = newEnds;
                            counts = newCounts;
                        }
                        break;
                    }
                    final boolean eq = hasFp
                            ? sameExactRowNormalized(legacyRows, aStarts, aEnds, aCols, legacyRows, s, ends[slot], bStarts, bEnds)
                            : sameSlice(legacyRows, pos, end, legacyRows, s, ends[slot]);
                    if (eq) {
                        counts[slot]++;
                        break;
                    }
                    slot = (slot + 1) & mask;
                }
                pos = end + 1;
            }

            pos = batchStart;
            for (int r = 0; r < rowCount; r++) {
                final int end = nextRowEnd(batchRows, pos, batchEnd);
                final int aCols = hasFp ? parseCellBounds(batchRows, pos, end, aStarts, aEnds) : columnCount;
                final int hash = hasFp
                        ? hashRowNormalized(batchRows, aStarts, aEnds, aCols)
                        : hashSlice(batchRows, pos, end);
                int slot = hash & mask;
                boolean matched = false;
                while (true) {
                    final int s = starts[slot];
                    if (s == -1) {
                        break;
                    }
                    final boolean eq = hasFp
                            ? sameExactRowNormalized(batchRows, aStarts, aEnds, aCols, legacyRows, s, ends[slot], bStarts, bEnds)
                            : sameSlice(batchRows, pos, end, legacyRows, s, ends[slot]);
                    if (eq) {
                        if (counts[slot] > 0) {
                            counts[slot]--;
                            matched = true;
                        }
                        break;
                    }
                    slot = (slot + 1) & mask;
                }
                if (!matched) {
                    Assert.fail("unexpected row or multiplicity " + formatEncodedRow(batchRows, pos, end));
                }
                pos = end + 1;
            }
            return;
        }

        // Non-zero tolerance: index legacy rows by exact columns using compact primitive bucket lists.
        final int[] legStarts = new int[rowCount];
        final int[] legEnds = new int[rowCount];
        final int[] nextRow = new int[rowCount];
        final boolean[] used = new boolean[rowCount];
        int capacity = 16;
        int mask = capacity - 1;
        int[] bucketHead = new int[capacity];
        int[] bucketTail = new int[capacity];
        Arrays.fill(bucketHead, -1);
        int uniqueBuckets = 0;

        int pos = legacyStart;
        for (int r = 0; r < rowCount; r++) {
            final int end = nextRowEnd(legacyRows, pos, legacyEnd);
            legStarts[r] = pos;
            legEnds[r] = end;
            nextRow[r] = -1;
            final int aCols = parseCellBounds(legacyRows, pos, end, aStarts, aEnds);
            final int hash = hashExactColumns(legacyRows, aStarts, aEnds, aCols);
            int slot = hash & mask;
            while (true) {
                final int head = bucketHead[slot];
                if (head == -1) {
                    bucketHead[slot] = r;
                    bucketTail[slot] = r;
                    if (++uniqueBuckets * 2 >= capacity) {
                        final int newCapacity = capacity << 1;
                        final int newMask = newCapacity - 1;
                        final int[] newHead = new int[newCapacity];
                        final int[] newTail = new int[newCapacity];
                        Arrays.fill(newHead, -1);
                        for (int i = 0; i < capacity; i++) {
                            final int oh = bucketHead[i];
                            if (oh != -1) {
                                final int rc = parseCellBounds(legacyRows, legStarts[oh], legEnds[oh], bStarts, bEnds);
                                int ns = hashExactColumns(legacyRows, bStarts, bEnds, rc) & newMask;
                                while (newHead[ns] != -1) {
                                    ns = (ns + 1) & newMask;
                                }
                                newHead[ns] = oh;
                                newTail[ns] = bucketTail[i];
                            }
                        }
                        capacity = newCapacity;
                        mask = newMask;
                        bucketHead = newHead;
                        bucketTail = newTail;
                    }
                    break;
                }
                final int bCols = parseCellBounds(legacyRows, legStarts[head], legEnds[head], bStarts, bEnds);
                if (sameExactColumns(legacyRows, aStarts, aEnds, aCols, legacyRows, bStarts, bEnds, bCols)) {
                    nextRow[bucketTail[slot]] = r;
                    bucketTail[slot] = r;
                    break;
                }
                slot = (slot + 1) & mask;
            }
            pos = end + 1;
        }

        pos = batchStart;
        for (int r = 0; r < rowCount; r++) {
            final int end = nextRowEnd(batchRows, pos, batchEnd);
            final int aCols = parseCellBounds(batchRows, pos, end, aStarts, aEnds);
            final int hash = hashExactColumns(batchRows, aStarts, aEnds, aCols);
            int slot = hash & mask;
            boolean matched = false;
            while (true) {
                final int head = bucketHead[slot];
                if (head == -1) {
                    break;
                }
                final int bCols = parseCellBounds(legacyRows, legStarts[head], legEnds[head], bStarts, bEnds);
                if (sameExactColumns(batchRows, aStarts, aEnds, aCols, legacyRows, bStarts, bEnds, bCols)) {
                    for (int cand = head; cand >= 0; cand = nextRow[cand]) {
                        if (used[cand]) {
                            continue;
                        }
                        final int cCols = parseCellBounds(legacyRows, legStarts[cand], legEnds[cand], bStarts, bEnds);
                        if (sameEncodedRow(batchRows, aStarts, aEnds, aCols, legacyRows, bStarts, bEnds, cCols)) {
                            used[cand] = true;
                            matched = true;
                            break;
                        }
                    }
                    break;
                }
                slot = (slot + 1) & mask;
            }
            if (!matched) {
                Assert.fail("unexpected row or multiplicity " + formatEncodedRow(batchRows, pos, end));
            }
            pos = end + 1;
        }
    }

    private boolean isAllZeroTolerance() {
        for (double v : tolerance) {
            if (v != 0) {
                return false;
            }
        }
        return true;
    }

    private boolean hasFpColumn() {
        for (boolean f : isFpColumn) {
            if (f) {
                return true;
            }
        }
        return false;
    }

    private static int stripTrailingNewlines(CharSequence rows) {
        int limit = rows.length();
        while (limit > 0 && rows.charAt(limit - 1) == '\n') {
            limit--;
        }
        return limit;
    }

    private static int countEncodedRows(CharSequence rows, int limit) {
        if (limit == 0) {
            return 0;
        }
        int count = 1;
        for (int i = 0; i < limit; i++) {
            if (rows.charAt(i) == '\n') {
                count++;
            }
        }
        return count;
    }

    private static int nextRowEnd(CharSequence rows, int start, int limit) {
        final int nl = Chars.indexOf(rows, start, limit, '\n');
        return nl < 0 ? limit : nl;
    }

    private static int parseCellBounds(CharSequence rows, int start, int end, int[] cellStarts, int[] cellEnds) {
        int col = 0;
        while (start < end) {
            final int tab = Chars.indexOf(rows, start, end, '\t');
            Assert.assertTrue("unterminated encoded cell", tab >= 0);
            if (col < cellStarts.length) {
                cellStarts[col] = start;
                cellEnds[col] = tab;
            }
            col++;
            start = tab + 1;
        }
        return col;
    }

    private static int mix32(int h) {
        h ^= h >>> 16;
        h *= 0x85ebca6b;
        h ^= h >>> 13;
        h *= 0xc2b2ae35;
        return h ^ (h >>> 16);
    }

    private static int hashSlice(CharSequence s, int start, int end) {
        int h = 1;
        for (int i = start; i < end; i++) {
            h = 31 * h + s.charAt(i);
        }
        return mix32(h);
    }

    private static int hashCellNormalized(int h, CharSequence s, int start, int end, boolean isFp) {
        if (isFp && end - start == 4 && isNegZeroLiteral(s, start)) {
            h = 31 * h + '0';
            h = 31 * h + '.';
            h = 31 * h + '0';
        } else {
            for (int i = start; i < end; i++) {
                h = 31 * h + s.charAt(i);
            }
        }
        return 31 * h + '\t';
    }

    private int hashRowNormalized(CharSequence s, int[] starts, int[] ends, int cols) {
        int h = 1;
        for (int i = 0; i < cols; i++) {
            h = hashCellNormalized(h, s, starts[i], ends[i], isFp(i));
        }
        return mix32(h);
    }

    private int hashExactColumns(CharSequence s, int[] starts, int[] ends, int cols) {
        int h = 1;
        for (int i = 0; i < cols; i++) {
            if (i >= tolerance.length || tolerance[i] == 0) {
                h = hashCellNormalized(h, s, starts[i], ends[i], isFp(i));
            }
        }
        return mix32(h);
    }

    private boolean sameExactRowNormalized(
            CharSequence a, int[] aStarts, int[] aEnds, int aCols,
            CharSequence b, int bRowStart, int bRowEnd, int[] bStarts, int[] bEnds
    ) {
        final int bCols = parseCellBounds(b, bRowStart, bRowEnd, bStarts, bEnds);
        if (aCols != bCols) {
            return false;
        }
        for (int i = 0; i < aCols; i++) {
            if (!sameSlice(a, aStarts[i], aEnds[i], b, bStarts[i], bEnds[i])
                    && !(isFp(i) && isSignedZeroPair(a, aStarts[i], aEnds[i], b, bStarts[i], bEnds[i]))) {
                return false;
            }
        }
        return true;
    }

    private boolean sameExactColumns(
            CharSequence a, int[] aStarts, int[] aEnds, int aCols,
            CharSequence b, int[] bStarts, int[] bEnds, int bCols
    ) {
        if (aCols != bCols) {
            return false;
        }
        for (int i = 0; i < aCols; i++) {
            if (i >= tolerance.length || tolerance[i] == 0) {
                if (!sameSlice(a, aStarts[i], aEnds[i], b, bStarts[i], bEnds[i])
                        && !(isFp(i) && isSignedZeroPair(a, aStarts[i], aEnds[i], b, bStarts[i], bEnds[i]))) {
                    return false;
                }
            }
        }
        return true;
    }

    private boolean sameEncodedKeys(
            CharSequence a, int[] aStarts, int[] aEnds,
            CharSequence b, int[] bStarts, int[] bEnds
    ) {
        for (int col : keys) {
            Assert.assertTrue("sort key must be observed below a projection that hides it", col >= 0);
            if (!sameCellSlice(a, aStarts[col], aEnds[col], b, bStarts[col], bEnds[col], tolerance[col], isFp(col))) {
                return false;
            }
            if (tolerance[col] != 0) {
                return true;
            }
        }
        return true;
    }

    private boolean sameEncodedRow(
            CharSequence a, int[] aStarts, int[] aEnds, int aCols,
            CharSequence b, int[] bStarts, int[] bEnds, int bCols
    ) {
        if (aCols != bCols) {
            return false;
        }
        for (int i = 0; i < aCols; i++) {
            if (!sameCellSlice(a, aStarts[i], aEnds[i], b, bStarts[i], bEnds[i], tolerance[i], isFp(i))) {
                return false;
            }
        }
        return true;
    }

    private static boolean sameCellSlice(
            CharSequence a, int aStart, int aEnd,
            CharSequence b, int bStart, int bEnd,
            double tol, boolean isFp
    ) {
        if (sameSlice(a, aStart, aEnd, b, bStart, bEnd)) {
            return true;
        }
        if (isFp && isSignedZeroPair(a, aStart, aEnd, b, bStart, bEnd)) {
            return true;
        }
        if (tol == 0 || aStart == aEnd || bStart == bEnd || isNullLiteral(a, aStart, aEnd) || isNullLiteral(b, bStart, bEnd)) {
            return false;
        }
        final double x = Double.parseDouble(a.subSequence(aStart, aEnd).toString());
        final double y = Double.parseDouble(b.subSequence(bStart, bEnd).toString());
        return Double.isFinite(x) && Double.isFinite(y) && Math.abs(x - y) <= tol * Math.max(Math.abs(x), Math.abs(y));
    }

    private static boolean sameSlice(CharSequence a, int aStart, int aEnd, CharSequence b, int bStart, int bEnd) {
        final int len = aEnd - aStart;
        if (len != bEnd - bStart) {
            return false;
        }
        for (int i = 0; i < len; i++) {
            if (a.charAt(aStart + i) != b.charAt(bStart + i)) {
                return false;
            }
        }
        return true;
    }

    private static boolean isSignedZeroPair(CharSequence a, int aStart, int aEnd, CharSequence b, int bStart, int bEnd) {
        final int aLen = aEnd - aStart;
        final int bLen = bEnd - bStart;
        if (aLen == 3 && bLen == 4) {
            return isZeroLiteral(a, aStart) && isNegZeroLiteral(b, bStart);
        }
        if (aLen == 4 && bLen == 3) {
            return isNegZeroLiteral(a, aStart) && isZeroLiteral(b, bStart);
        }
        return false;
    }

    private static boolean isZeroLiteral(CharSequence s, int start) {
        return s.charAt(start) == '0' && s.charAt(start + 1) == '.' && s.charAt(start + 2) == '0';
    }

    private static boolean isNegZeroLiteral(CharSequence s, int start) {
        return s.charAt(start) == '-' && s.charAt(start + 1) == '0' && s.charAt(start + 2) == '.' && s.charAt(start + 3) == '0';
    }

    private static boolean isNullLiteral(CharSequence s, int start, int end) {
        return end - start == 4
                && s.charAt(start) == 'n'
                && s.charAt(start + 1) == 'u'
                && s.charAt(start + 2) == 'l'
                && s.charAt(start + 3) == 'l';
    }

    private static String formatEncodedRow(CharSequence rows, int start, int end) {
        final List<String> cells = new ArrayList<>();
        while (start < end) {
            final int tab = Chars.indexOf(rows, start, end, '\t');
            if (tab < 0) {
                cells.add(rows.subSequence(start, end).toString());
                break;
            }
            cells.add(rows.subSequence(start, tab).toString());
            start = tab + 1;
        }
        return cells.toString();
    }

    void requireUnordered() {
        Assert.assertEquals("the plan requires a stronger order", Mode.UNORDERED, mode);
    }

    boolean hasChoice(List<List<String>> reference, int lo, int hi) {
        return switch (mode) {
            case UNORDERED -> lo < hi && (lo > 0 || hi < reference.size());
            case KEYS -> lo < hi && (lo > 0 && sameKeys(reference.get(lo - 1), reference.get(lo))
                    || hi < reference.size() && sameKeys(reference.get(hi - 1), reference.get(hi)));
            default -> false;
        };
    }

    void compareSlice(List<List<String>> reference, int lo, int hi, List<List<String>> result) {
        compareSlice(reference, reference, this, lo, hi, result);
    }

    /**
     * Compares {@code result} with the rows {@code lo} to {@code hi} of {@code projected}, which hold values of the rows
     * of {@code reference} at the same places: this order ranks the reference, whose keys a projection may leave out, and
     * {@code output} is that of the projected columns.
     */
    void compareSlice(List<List<String>> reference, List<List<String>> projected, PlanOrder output, int lo, int hi, List<List<String>> result) {
        Assert.assertEquals("row count", hi - lo, result.size());
        if (mode == Mode.CUT) {
            throw new AssertionError("compare each engine with legacy above its own cut");
        }
        if (mode == Mode.SEQUENCE) {
            for (int i = lo; i < hi; i++) {
                if (!output.sameRow(projected.get(i), result.get(i - lo))) {
                    Assert.fail("row " + i + ": " + projected.get(i) + " != " + result.get(i - lo));
                }
            }
            return;
        }
        if (mode == Mode.UNORDERED) {
            output.checkMembers(projected, result);
            return;
        }
        for (int i = lo; i < hi; ) {
            int start = i;
            int end = i + 1;
            while (start > 0 && sameKeys(reference.get(i), reference.get(start - 1))) {
                start--;
            }
            while (end < reference.size() && sameKeys(reference.get(i), reference.get(end))) {
                end++;
            }
            int next = Math.min(hi, end);
            output.checkMembers(projected.subList(start, end), result.subList(i - lo, next - lo));
            i = next;
        }
    }

    void checkMembers(List<List<String>> reference, List<List<String>> result) {
        if (Arrays.stream(tolerance).allMatch(value -> value == 0)) {
            final var counts = new HashMap<List<String>, Integer>();
            for (var row : reference) {
                counts.merge(normalizeSignedZeros(row), 1, Integer::sum);
            }
            for (var row : result) {
                final List<String> normalized = normalizeSignedZeros(row);
                int count = counts.getOrDefault(normalized, 0);
                Assert.assertTrue("unexpected row or multiplicity " + row, count > 0);
                counts.put(normalized, count - 1);
            }
            return;
        }
        // a row matches only a row whose columns without a tolerance are equal, so each row searches the reference rows
        // that share those columns, in reference order, instead of the whole run: a run of rows that tie on a tolerant
        // sort key can hold the whole result
        final var available = new HashMap<List<String>, List<List<String>>>();
        for (var row : reference) {
            available.computeIfAbsent(exactColumns(row), key -> new ArrayList<>()).add(row);
        }
        for (List<String> row : result) {
            final List<List<String>> candidates = available.get(exactColumns(row));
            int i = 0;
            while (candidates != null && i < candidates.size() && !sameRow(row, candidates.get(i))) {
                i++;
            }
            Assert.assertTrue("unexpected row or multiplicity " + row, candidates != null && i < candidates.size());
            candidates.remove(i);
        }
    }

    /**
     * The values of {@code row} in its columns without a tolerance, which {@link #sameRow} compares by equality,
     * normalizing signed zero ({@code -0.0} -> {@code 0.0}) on FLOAT/DOUBLE columns where SQL treats them as tied.
     */
    private List<String> exactColumns(List<String> row) {
        final List<String> values = new ArrayList<>();
        for (int i = 0, n = row.size(); i < n; i++) {
            if (i >= tolerance.length || tolerance[i] == 0) {
                values.add(normalizeCell(row.get(i), isFp(i)));
            }
        }
        return values;
    }

    private boolean isFp(int col) {
        return col >= 0 && col < isFpColumn.length && isFpColumn[col];
    }

    private List<String> normalizeSignedZeros(List<String> row) {
        boolean hasNegZero = false;
        for (int i = 0, n = row.size(); i < n; i++) {
            if (isFp(i) && "-0.0".equals(row.get(i))) {
                hasNegZero = true;
                break;
            }
        }
        if (!hasNegZero) {
            return row;
        }
        final List<String> normalized = new ArrayList<>(row.size());
        for (int i = 0, n = row.size(); i < n; i++) {
            normalized.add(normalizeCell(row.get(i), isFp(i)));
        }
        return normalized;
    }

    private static String normalizeCell(String value, boolean isFp) {
        return isFp && "-0.0".equals(value) ? "0.0" : value;
    }

    /**
     * Whether the rows tie on the sort keys. A key an aggregate accumulates ties within its tolerance, and the keys
     * after it do not order rows that tie on it: each engine sorts by its own rounding of the key, so rows that tie
     * within the tolerance may come in either order. On FLOAT/DOUBLE sort keys, {@code -0.0} and {@code 0.0} compare
     * equal in SQL and therefore tie.
     */
    boolean sameKeys(List<String> a, List<String> b) {
        for (int col : keys) {
            Assert.assertTrue("sort key must be observed below a projection that hides it", col >= 0);
            if (!sameValue(a.get(col), b.get(col), tolerance[col], isFp(col))) {
                return false;
            }
            if (tolerance[col] != 0) {
                return true;
            }
        }
        return true;
    }

    private boolean sameRow(List<String> a, List<String> b) {
        if (a.size() != b.size()) {
            return false;
        }
        for (int i = 0; i < a.size(); i++) {
            if (!sameValue(a.get(i), b.get(i), tolerance[i], isFp(i))) {
                return false;
            }
        }
        return true;
    }

    private static boolean sameValue(String a, String b, double tolerance, boolean isFp) {
        if (Objects.equals(a, b)) {
            return true;
        }
        if (isFp && (("0.0".equals(a) && "-0.0".equals(b)) || ("-0.0".equals(a) && "0.0".equals(b)))) {
            return true;
        }
        if (tolerance == 0 || a == null || b == null || a.isEmpty() || b.isEmpty() || a.equals("null") || b.equals("null")) {
            return false;
        }
        final double x = Double.parseDouble(a);
        final double y = Double.parseDouble(b);
        return Double.isFinite(x) && Double.isFinite(y) && Math.abs(x - y) <= tolerance * Math.max(Math.abs(x), Math.abs(y));
    }
}
