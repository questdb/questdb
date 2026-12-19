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
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FillMode;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.IndexOrder;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.junit.Assert;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;

final class PlanOrder {
    enum Mode { SEQUENCE, UNORDERED, KEYS, CUT }

    final LogicalPlan boundary;
    final LimitPlan limit;
    final Mode mode;
    private final int[] keys;
    private final double[] tolerance;

    private PlanOrder(Mode mode, int[] keys, double[] tolerance, LimitPlan limit, LogicalPlan boundary) {
        this.mode = mode;
        this.keys = keys;
        this.tolerance = tolerance;
        this.limit = limit;
        this.boundary = boundary;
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

    static PlanOrder of(LogicalPlan node) {
        return of(node, null);
    }

    static PlanOrder of(LogicalPlan node, LimitPlan ignored) {
        if (node == ignored) {
            return of(ignored.getChild(), null);
        }
        final PlanOrder input = node.inputCount() == 0 ? null : of(node.inputAt(0), ignored);
        final OutputSchema output = node.getOutput();
        final double[] tolerance = new double[output.getColumnCount()];
        if (input != null && !(node instanceof ProjectPlan) && (input.mode == Mode.CUT || input.limit != null)) {
            return new PlanOrder(Mode.CUT, null, tolerance, input.limit, input.boundary != null ? input.boundary : input.limit);
        }
        if (node instanceof GroupingPlan group) {
            int count = group.getGroupingExpressions().size();
            for (int i = 0; i < group.getAggregates().size(); i++) {
                final FunctionExpression call = group.getAggregates().getQuick(i);
                // a value that follows the order of the input reads an order the input leaves open
                if (input != null && input.mode != Mode.SEQUENCE && call.getOverload().getOrderDependence() != FunctionFactory.OrderDependence.NONE) {
                    return new PlanOrder(Mode.CUT, null, tolerance, null, group.getChild());
                }
                tolerance[count + i] = accumulationTolerance(call);
            }
            if (group instanceof SampleByPlan sample) {
                if (!PlanToFactoryRules.isKeyedSampleBy(sample)) {
                    return new PlanOrder(Mode.SEQUENCE, null, tolerance, null, null);
                }
                final int bucketKeyIndex = sample.getBucketKeyIndex();
                if (bucketKeyIndex >= 0) {
                    return new PlanOrder(Mode.KEYS, new int[]{bucketKeyIndex}, tolerance, null, null);
                }
                return new PlanOrder(Mode.UNORDERED, null, tolerance, null, null);
            }
            final boolean ordered = count == 0 || PlanToFactoryRules.postingDistinctScan((AggregatePlan) group) != null;
            return new PlanOrder(ordered ? Mode.SEQUENCE : Mode.UNORDERED, null, tolerance, null, null);
        }
        if (input == null) {
            // a read of several index keys for an aggregate without keys delivers them key by key within each page frame
            final boolean isKeyPerFrame = node instanceof ScanPlan scan && scan.getIndexOrder() == IndexOrder.KEY_PER_FRAME;
            return new PlanOrder(isKeyPerFrame ? Mode.UNORDERED : Mode.SEQUENCE, null, tolerance, null, null);
        }
        for (int i = 0; i < tolerance.length; i++) {
            final int from = sourceColumn(node, i);
            if (from >= 0) {
                tolerance[i] = input.tolerance[from];
            }
        }
        Mode mode = input.mode;
        LogicalPlan boundary = input.boundary;
        LimitPlan limit = input.limit;
        int[] keys = input.keys;
        if (node instanceof LatestByPlan latest) {
            if (mode != Mode.SEQUENCE) {
                return new PlanOrder(Mode.CUT, null, tolerance, null, node.inputAt(0));
            }
            if (latest.getAlgorithm() == LatestByPlan.Algorithm.LIGHT) {
                mode = Mode.UNORDERED;
            }
        } else if (node instanceof SortPlan sort && (mode != Mode.SEQUENCE || hasOpenTieOrder(sort))) {
            mode = Mode.KEYS;
            keys = new int[sort.getColumnIds().size()];
            for (int i = 0; i < keys.length; i++) {
                keys[i] = output.getColumnIndexById(sort.getColumnIds().getQuick(i));
                Assert.assertTrue("missing sort key", keys[i] >= 0);
            }
        } else if (node instanceof SetOperationPlan set && set.getOperation().isUnion()) {
            final PlanOrder right = of(set.getRight(), ignored);
            if (right.mode != Mode.SEQUENCE || mode != Mode.SEQUENCE) {
                mode = Mode.UNORDERED;
            }
        } else if (node instanceof JoinPlan join) {
            for (int i = 1; i < join.getInputs().size(); i++) {
                final JoinInput step = join.getInputs().getQuick(i);
                final LogicalPlan right = step.getInput();
                final boolean rightUnordered = right != null && of(right, ignored).mode != Mode.SEQUENCE;
                if (step.getJoinType().isTemporal() && (rightUnordered || mode != Mode.SEQUENCE)) {
                    return new PlanOrder(Mode.CUT, null, tolerance, null, rightUnordered ? right : join.inputAt(0));
                }
                if ((step.isKeyed() && step.getJoinType().isMasterNulling()) || rightUnordered) {
                    mode = Mode.UNORDERED;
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
        } else if (node instanceof WindowPlan && mode != Mode.SEQUENCE) {
            mode = Mode.CUT;
            boundary = node.inputAt(0);
        }
        if (node instanceof ProjectPlan && input.limit != null && mode != Mode.CUT) {
            boolean identical = tolerance.length == input.tolerance.length;
            for (int i = 0; identical && i < tolerance.length; i++) {
                identical = sourceColumn(node, i) == i;
            }
            if (!identical) {
                return new PlanOrder(Mode.CUT, null, tolerance, input.limit, input.limit);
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
                return new PlanOrder(Mode.CUT, null, tolerance, input.limit, node.inputAt(0));
            }
            keys = mapped;
        }
        return new PlanOrder(mode, keys, tolerance, limit, boundary);
    }

    private static double accumulationTolerance(FunctionExpression call) {
        return switch (call.getName()) {
            case "sum", "avg", "ksum", "nsum", "geomean", "corr", "covar_pop", "covar_samp", "regr_intercept", "regr_r2", "regr_slope",
                 "stddev", "stddev_pop", "stddev_samp", "var_pop", "var_samp", "variance", "vwap", "weighted_avg",
                 "weighted_stddev", "weighted_stddev_freq", "weighted_stddev_rel" -> switch (ColumnType.tagOf(call.getDataType())) {
                case ColumnType.DOUBLE -> 1e-12;
                case ColumnType.FLOAT -> 1e-5;
                default -> 0;
            };
            // the third and fourth moments raise the rounding of a merge of partial states to the power of their order
            case "skewness", "skewness_pop", "skewness_samp", "kurtosis", "kurtosis_pop", "kurtosis_samp" -> 1e-9;
            default -> 0;
        };
    }

    /**
     * Whether the engines may rank the rows of equal keys of a sort by row id differently (doc 03): a composite input's
     * row ids are legacy's, and over a backward scan the row ids follow the frames each plan's scan cuts.
     */
    private static boolean hasOpenTieOrder(SortPlan sort) {
        switch (sort.getAlgorithm()) {
            case LIGHT, LIMITED, PRESORTED_LIMITED -> {
                LogicalPlan input = sort.getChild();
                while (input instanceof ProjectPlan || input instanceof FilterPlan || input instanceof LimitPlan
                        || input instanceof SortPlan nested && !nested.requiresSort()) {
                    input = input.inputAt(0);
                }
                return !(input instanceof ScanPlan scan) || scan.getScanDirection() == SortDirection.DESCENDING;
            }
            default -> {
                return false;
            }
        }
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
        Assert.assertEquals("row count", hi - lo, result.size());
        if (mode == Mode.CUT) {
            throw new AssertionError("compare each engine with legacy above its own cut");
        }
        if (mode == Mode.SEQUENCE) {
            for (int i = lo; i < hi; i++) {
                if (!sameRow(reference.get(i), result.get(i - lo))) {
                    Assert.fail("row " + i + ": " + reference.get(i) + " != " + result.get(i - lo));
                }
            }
            return;
        }
        if (mode == Mode.UNORDERED) {
            checkMembers(reference, result);
            return;
        }
        for (int i = lo; i < hi;) {
            int start = i;
            int end = i + 1;
            while (start > 0 && sameKeys(reference.get(i), reference.get(start - 1))) {
                start--;
            }
            while (end < reference.size() && sameKeys(reference.get(i), reference.get(end))) {
                end++;
            }
            int next = Math.min(hi, end);
            checkMembers(reference.subList(start, end), result.subList(i - lo, next - lo));
            i = next;
        }
    }

    void checkMembers(List<List<String>> reference, List<List<String>> result) {
        if (Arrays.stream(tolerance).allMatch(value -> value == 0)) {
            final var counts = new HashMap<List<String>, Integer>();
            for (var row : reference) {
                counts.merge(row, 1, Integer::sum);
            }
            for (var row : result) {
                int count = counts.getOrDefault(row, 0);
                Assert.assertTrue("unexpected row or multiplicity " + row, count > 0);
                counts.put(row, count - 1);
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
     * The values of {@code row} in its columns without a tolerance, which {@link #sameRow} compares by equality.
     */
    private List<String> exactColumns(List<String> row) {
        final List<String> values = new ArrayList<>();
        for (int i = 0, n = row.size(); i < n; i++) {
            if (i >= tolerance.length || tolerance[i] == 0) {
                values.add(row.get(i));
            }
        }
        return values;
    }

    /**
     * Whether the rows tie on the sort keys. A key an aggregate accumulates ties within its tolerance, and the keys
     * after it do not order rows that tie on it: each engine sorts by its own rounding of the key, so rows that tie
     * within the tolerance may come in either order.
     */
    boolean sameKeys(List<String> a, List<String> b) {
        for (int col : keys) {
            Assert.assertTrue("sort key must be observed below a projection that hides it", col >= 0);
            if (!sameValue(a.get(col), b.get(col), tolerance[col])) {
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
            if (!sameValue(a.get(i), b.get(i), tolerance[i])) {
                return false;
            }
        }
        return true;
    }

    private static boolean sameValue(String a, String b, double tolerance) {
        if (Objects.equals(a, b)) {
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
