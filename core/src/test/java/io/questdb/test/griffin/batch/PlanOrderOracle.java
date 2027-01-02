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

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.RecordToRowCopier;
import io.questdb.griffin.RecordToRowCopierUtils;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlanPrinter;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanStage;
import io.questdb.griffin.plan.logical.PlanTable;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.CharSequenceObjHashMap;
import io.questdb.std.Chars;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.FlyweightCharSequence;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;
import io.questdb.test.griffin.fuzz.FuzzQueryProbe;
import io.questdb.test.griffin.fuzz.GeneratedQuery;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;

import java.math.BigDecimal;
import java.math.MathContext;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

public final class PlanOrderOracle {
    private static final AtomicLong CUT_ID = new AtomicLong();
    // what may hold the words of a clause without being one: texts, quoted names and comments
    private static final Pattern NO_CLAUSE = Pattern.compile("'(?:[^']|'')*'|\"[^\"]*\"|--[^\\n]*|/\\*.*?\\*/", Pattern.DOTALL);
    private static final Pattern ORDER_BY = Pattern.compile("\\border\\s+by\\b", Pattern.CASE_INSENSITIVE);
    private final SqlExecutionContext context;
    private final CairoEngine engine;

    public PlanOrderOracle(CairoEngine engine, SqlExecutionContext context) {
        this.engine = engine;
        this.context = context;
    }

    public Captured capture(String sql, SqlCompilerImpl compiler) throws SqlException {
        final LogicalPlan root = compiler.getPlanForTesting();
        final PlanOrder rootOrder = PlanOrder.of(root);
        if (rootOrder.mode != PlanOrder.Mode.CUT) {
            return null;
        }
        final QueryEngine mode = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        try {
            if (mode != QueryEngine.LEGACY && rootOrder.boundary != null) {
                try (SqlCompilerImpl legacyCompiler = new SqlCompilerImpl(engine);
                     RecordCursorFactory ignored = legacyCompiler.compile(sql, context).getRecordCursorFactory()) {
                    final LogicalPlan legacyRoot = legacyCompiler.getPlanForTesting();
                    final PlanOrder legacyOrder = PlanOrder.of(legacyRoot);
                    // When LEGACY itself leaves the entire output unordered with no LIMIT (for example,
                    // a SetOperationPlan that BATCH lowered to a Stream Group By whose stream key was
                    // cast away), no order cut is needed: PlanOrderOracle.compare checks multiset equality.
                    if (legacyOrder.mode == PlanOrder.Mode.UNORDERED && legacyOrder.limit == null) {
                        return null;
                    }
                    // When BATCH adds a cut-local projection (such as CSE) whose column IDs do not exist in LEGACY,
                    // or lowers a SetOperationPlan so BATCH's boundary path would descend into a set-op branch in LEGACY,
                    // cut at LEGACY's boundary instead so both engines materialize and replay the common child.
                    if (legacyOrder.mode == PlanOrder.Mode.CUT && legacyOrder.boundary != null
                            && (!SubtreeCompiler.containsAllColumnIds(legacyOrder.boundary.getOutput(), rootOrder.boundary.getOutput())
                            || crossesLoweredSetOperation(root, legacyRoot, rootOrder.boundary))) {
                        final Case query = new Case(sql, legacyRoot, List.of());
                        return query.hasChoice() ? query.capture(mode, null) : null;
                    }
                }
            }
            final Case query = new Case(sql, root, List.of());
            return query.hasChoice() ? query.capture(mode, null) : null;
        } finally {
            context.setQueryEngine(mode);
        }
    }

    public void compare(String sql, CharSequence legacyRows, CharSequence batchRows) throws Exception {
        final QueryEngine previous = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
             RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final LogicalPlan plan = compiler.getPlanForTesting();
            final int columnCount = factory.getMetadata().getColumnCount();
            final PlanOrder order = PlanOrder.of(plan);
            if (order.mode != PlanOrder.Mode.CUT && order.limit == null && order.boundary == null) {
                if (sameEncodedRows(legacyRows, batchRows, columnCount)) {
                    return;
                }
                order.compareEncoded(legacyRows, batchRows, columnCount);
                return;
            }
            final Case query = new Case(sql, plan, parse(legacyRows));
            query.compare(parse(batchRows));
        } finally {
            context.setQueryEngine(previous);
        }
    }

    /**
     * Asserts that {@code actual}, the rows that the batch engine returned for {@code sql}, are {@code expected}, those a
     * test expects of legacy, but for what the plan leaves open, see {@link PlanOrder#ofExpected}: the order of rows that
     * no ORDER BY of the statement and no timestamp orders, and the last digits of floating-point sums. Both are printed
     * as tests print rows, with a header.
     */
    public void comparePrinted(String sql, CharSequence expected, CharSequence actual) throws SqlException {
        final QueryEngine previous = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
             RecordCursorFactory ignored = compiler.compile(sql, context).getRecordCursorFactory()) {
            final LogicalPlan root = compiler.getPlanForTesting();
            final List<List<String>> expectedRows = printedRows(expected);
            final List<List<String>> actualRows = printedRows(actual);
            // SHOW and its like have no plan, and a text may hold the tab or the line feed that separates the cells
            if (root == null || !hasCells(expectedRows, root.getOutput().getColumnCount())
                    || !hasCells(actualRows, root.getOutput().getColumnCount()) || !expectedRows.getFirst().equals(actualRows.getFirst())) {
                TestUtils.assertEquals(expected, actual);
            } else {
                new Case(sql, root, expectedRows.subList(1, expectedRows.size()), true).compare(actualRows.subList(1, actualRows.size()));
            }
        } catch (AssertionError e) {
            throw new AssertionError(e.getMessage() + ", expected:\n" + expected + "\nactual:\n" + actual, e);
        } finally {
            context.setQueryEngine(previous);
        }
    }

    /**
     * Whether the engines may designate different timestamps for {@code sql}, see
     * {@link PlanOrder#joinsKeyedSetOperation}.
     */
    public boolean hasOpenDesignation(String sql) throws SqlException {
        final QueryEngine previous = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
             RecordCursorFactory ignored = compiler.compile(sql, context).getRecordCursorFactory()) {
            return PlanOrder.joinsKeyedSetOperation(compiler.getPlanForTesting());
        } finally {
            context.setQueryEngine(previous);
        }
    }

    /**
     * A scalar slope is checked against its exact moments and a discrete percentile against the rank of the observed zero.
     * A parallel merge can give exact zero where the serial accumulation leaves a residual. Check both observed
     * row sets against serial legacy. Substitute its result for a reported zero only in a group whose actual pairs
     * give n * sum(x*y) == sum(x) * sum(y) in exact arithmetic. For skewness, check the third central moment
     * of the original operands before accepting round-off around an independently established zero.
     */
    public void compareMoment(String sql, GeneratedQuery.MomentInputs operands, CharSequence first, CharSequence second) throws Exception {
        final QueryEngine previous = context.getQueryEngine();
        final boolean parallel = context.isParallelGroupByEnabled();
        context.setQueryEngine(QueryEngine.LEGACY);
        context.setParallelGroupByEnabled(false);
        try {
            if (operands.scalarCheck() == GeneratedQuery.ScalarCheck.DISCRETE_PERCENTILE) {
                comparePercentileZero(operands.sql(), first, second);
                return;
            }
            if (operands.scalarCheck() == GeneratedQuery.ScalarCheck.SLOPE) {
                compareScalarSlope(sql, operands.sql(), first, second);
                return;
            }
            final boolean skewness = operands.operandCount() == 1;
            final Map<List<String>, CentralMoment> groups = new HashMap<>();
            try (RecordCursorFactory input = engine.select(operands.sql(), context);
                 RecordCursor cursor = input.getCursor(context)) {
                final RecordMetadata metadata = input.getMetadata();
                final int keyCount = metadata.getColumnCount() - operands.operandCount();
                final StringSink encodedKey = new StringSink();
                final RowDecoder decoder = new RowDecoder();
                final var record = cursor.getRecord();
                while (FuzzQueryProbe.materialize(cursor, metadata, keyCount, encodedKey, 1) == 1) {
                    final double x = record.getDouble(keyCount);
                    final double y = skewness ? x : record.getDouble(keyCount + 1);
                    if (Numbers.isFinite(x) && Numbers.isFinite(y)) {
                        final List<String> key = keyCount == 0 ? List.of() : decoder.row(encodedKey, 0, encodedKey.length() - 1);
                        groups.computeIfAbsent(key, k -> new CentralMoment()).add(x, y, skewness);
                    }
                    encodedKey.clear();
                }
            }
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                 RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final List<List<String>> serial = read(factory, context);
                final Case query = new Case(sql, compiler.getPlanForTesting(), serial);
                final Map<List<String>, String> residuals = new HashMap<>();
                final var seenKeys = new HashSet<List<String>>();
                // A LIMIT can cut through tied keys. Its full input contains every eligible group.
                for (List<String> row : query.reference) {
                    final List<String> key = row.subList(0, row.size() - 1);
                    Assert.assertTrue("ambiguous encoded group key", seenKeys.add(key));
                    final CentralMoment group = groups.get(key);
                    final String value = row.getLast();
                    if (group != null && !"null".equals(value)) {
                        if (skewness && group.hasZeroThirdMoment() && isSkewnessRoundoff(value)) {
                            residuals.put(key, "0.0");
                            row.set(row.size() - 1, "0.0");
                        } else if (!skewness && group.hasZeroCovariance() && Double.parseDouble(value) != 0) {
                            residuals.put(key, value);
                        }
                    }
                }
                boolean replaced = false;
                for (CharSequence encoded : List.of(first, second)) {
                    final List<List<String>> rows = parse(encoded);
                    for (List<String> row : rows) {
                        final String serialValue = residuals.get(row.subList(0, row.size() - 1));
                        if (serialValue != null && !"null".equals(row.getLast()) && (skewness ? isSkewnessRoundoff(row.getLast()) : Double.parseDouble(row.getLast()) == 0)) {
                            row.set(row.size() - 1, serialValue);
                            replaced = true;
                        }
                    }
                    query.compare(rows);
                }
                Assert.assertTrue("no exact zero explained the difference", replaced);
            }
        } finally {
            context.setParallelGroupByEnabled(parallel);
            context.setQueryEngine(previous);
        }
    }

    private void comparePercentileZero(String inputSql, CharSequence first, CharSequence second) throws SqlException {
        Assert.assertTrue("expected opposite signs of a single zero",
                Chars.equals(first, "0.0\t\n") && Chars.equals(second, "-0.0\t\n")
                        || Chars.equals(first, "-0.0\t\n") && Chars.equals(second, "0.0\t\n"));
        long finite = 0, below = 0, positiveZeros = 0, negativeZeros = 0;
        double percentile = Double.NaN;
        try (RecordCursorFactory input = engine.select(inputSql, context); RecordCursor cursor = input.getCursor(context)) {
            final var record = cursor.getRecord();
            while (cursor.hasNext()) {
                final double value = record.getDouble(0);
                if (!Double.isFinite(value)) {
                    continue;
                }
                final double p = record.getDouble(1);
                Assert.assertTrue(p >= 0 && p <= 1 && (finite == 0 || p == percentile));
                percentile = p;
                finite++;
                if (value < 0) {
                    below++;
                } else if (value == 0) {
                    if (Double.doubleToRawLongBits(value) < 0) {
                        negativeZeros++;
                    } else {
                        positiveZeros++;
                    }
                }
            }
        }
        Assert.assertTrue("both signed zeros must occur in the aggregate input", negativeZeros > 0 && positiveZeros > 0);
        // Zero is the quantile only when the first rank meeting p lands in the zero run.
        Assert.assertTrue("the requested rank must select a zero",
                (below == 0 || (double) below / finite < percentile)
                        && percentile <= (double) (below + positiveZeros + negativeZeros) / finite);
    }

    private void compareScalarSlope(String sql, String inputSql, CharSequence first, CharSequence second) throws Exception {
        long count = 0;
        BigDecimal sumX = BigDecimal.ZERO, sumY = BigDecimal.ZERO, sumXX = BigDecimal.ZERO, sumXY = BigDecimal.ZERO;
        try (RecordCursorFactory input = engine.select(inputSql, context); RecordCursor cursor = input.getCursor(context)) {
            final var record = cursor.getRecord();
            while (cursor.hasNext()) {
                final double y = record.getDouble(0);
                final double x = record.getDouble(1);
                if (Double.isFinite(x) && Double.isFinite(y)) {
                    final BigDecimal a = new BigDecimal(x);
                    final BigDecimal b = new BigDecimal(y);
                    sumX = sumX.add(a);
                    sumY = sumY.add(b);
                    sumXX = sumXX.add(a.multiply(a));
                    sumXY = sumXY.add(a.multiply(b));
                    count++;
                }
            }
        }
        // The numerator and denominator are exact for the binary values the aggregate actually read.
        final BigDecimal n = BigDecimal.valueOf(count);
        final BigDecimal denominator = n.multiply(sumXX).subtract(sumX.multiply(sumX));
        final String expected = denominator.signum() == 0 ? "null"
                : n.multiply(sumXY).subtract(sumX.multiply(sumY)).divide(denominator, MathContext.DECIMAL128).toString();
        final List<List<String>> reference = List.of(List.of(expected));
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
             RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            Assert.assertEquals(1, factory.getMetadata().getColumnCount());
            final PlanOrder order = PlanOrder.of(compiler.getPlanForTesting());
            for (CharSequence observed : List.of(first, second)) {
                final List<List<String>> rows = parse(observed);
                Assert.assertEquals(1, rows.size());
                Assert.assertEquals(1, rows.getFirst().size());
                order.checkMembers(reference, rows);
            }
        }
    }

    /**
     * Sliding-frame window statistics ({@code covar_pop}, {@code covar_samp}, {@code var_pop}, {@code var_samp},
     * {@code variance}, {@code stddev}, {@code stddev_pop}, {@code stddev_samp}) evaluate the removable naive
     * sum-of-products formula in different summation orders across engines (ring-buffer add/subtract vs. chunked
     * prefix/suffix sums). Catastrophic cancellation and running add/subtract drift leave residuals bounded by the
     * ULP magnitude of the running prefix and frame sums, both when the true central moment is exact zero and when
     * it is small relative to earlier rows in the partition. This check evaluates every sliding-moment frame in exact
     * {@link BigDecimal} arithmetic, verifies that every observed value in both engines matches an exact frame within
     * its cancellation/drift bound and multiplicity, canonicalizes unambiguously matched values to the exact
     * {@link BigDecimal} value, and re-runs the full {@link Case#compare} oracle.
     */
    public boolean compareWindowMoment(String sql, CharSequence legacyRows, CharSequence batchRows) throws Exception {
        final QueryEngine previous = context.getQueryEngine();
        final boolean parallel = context.isParallelGroupByEnabled();
        context.setQueryEngine(QueryEngine.LEGACY);
        context.setParallelGroupByEnabled(false);
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
             RecordCursorFactory ignored = compiler.compile(sql, context).getRecordCursorFactory()) {
            final LogicalPlan root = compiler.getPlanForTesting();
            final WindowPlan window = findTopWindowPlan(root);
            if (window == null) {
                return false;
            }
            final int outCols = root.getOutput().getColumnCount();
            final int[] outToWindowFn = mapOutputToSlidingMoment(root, window);
            boolean hasCandidate = false;
            for (int col = 0; col < outCols; col++) {
                if (outToWindowFn[col] >= 0) {
                    hasCandidate = true;
                    break;
                }
            }
            if (!hasCandidate) {
                return false;
            }
            final WindowMomentStats[] columnStats = new WindowMomentStats[outCols];
            for (int col = 0; col < outCols; col++) {
                final int fnIdx = outToWindowFn[col];
                if (fnIdx < 0) {
                    continue;
                }
                columnStats[col] = evaluateSlidingWindowMoment(sql, window, fnIdx);
            }
            final List<List<String>> first = parse(legacyRows);
            final List<List<String>> second = parse(batchRows);
            boolean replaced = false;
            for (int col = 0; col < outCols; col++) {
                final WindowMomentStats stats = columnStats[col];
                if (stats == null) {
                    continue;
                }
                final int firstStatus = canonicalizeMomentColumn(first, col, stats);
                if (firstStatus < 0) {
                    return false;
                }
                final int secondStatus = canonicalizeMomentColumn(second, col, stats);
                if (secondStatus < 0) {
                    return false;
                }
                if (firstStatus > 0 || secondStatus > 0) {
                    replaced = true;
                }
            }
            if (!replaced) {
                return false;
            }
            final Case query = new Case(sql, root, first);
            if (query.reference != first && !query.reference.isEmpty() && query.reference.getFirst().size() == outCols) {
                for (int col = 0; col < outCols; col++) {
                    final WindowMomentStats stats = columnStats[col];
                    if (stats != null && canonicalizeMomentColumn(query.reference, col, stats) < 0) {
                        return false;
                    }
                }
            }
            query.compare(second);
            return true;
        } finally {
            context.setParallelGroupByEnabled(parallel);
            context.setQueryEngine(previous);
        }
    }

    private static WindowPlan findTopWindowPlan(LogicalPlan root) {
        LogicalPlan node = root;
        while (node instanceof LimitPlan || node instanceof SortPlan || node instanceof ProjectPlan) {
            node = node.inputAt(0);
        }
        return node instanceof WindowPlan w ? w : null;
    }

    private static boolean isSlidingWindowMoment(FunctionExpression call, WindowSpec spec) {
        final String name = call.getName();
        final boolean isMoment = switch (name) {
            case "covar_pop", "covar_samp", "var_pop", "var_samp", "variance", "stddev", "stddev_pop", "stddev_samp" ->
                    true;
            default -> false;
        };
        if (!isMoment) {
            return false;
        }
        final boolean isWhole = spec.getRowsLo() == Long.MIN_VALUE && spec.getRowsHi() == Long.MAX_VALUE
                && spec.getExclusionKind() == WindowExpression.EXCLUDE_NO_OTHERS;
        final boolean isRunning = spec.getRowsLo() == Long.MIN_VALUE && spec.getRowsHi() == 0
                && spec.getExclusionKind() == WindowExpression.EXCLUDE_NO_OTHERS;
        return !isWhole && !isRunning;
    }

    private static int[] mapOutputToSlidingMoment(LogicalPlan root, WindowPlan window) {
        final int outCols = root.getOutput().getColumnCount();
        final int[] map = new int[outCols];
        Arrays.fill(map, -1);
        final OutputSchema winOut = window.getOutput();
        for (int col = 0; col < outCols; col++) {
            int colId = root.getOutput().getColumnId(col);
            LogicalPlan node = root;
            while (node != window && colId >= 0) {
                if (node instanceof ProjectPlan project) {
                    final int idx = project.getOutput().getColumnIndexById(colId);
                    if (idx >= 0 && project.getExpressions().getQuick(idx) instanceof ColumnExpression ref && !ref.isCast()) {
                        colId = ref.getColumnId();
                    } else {
                        colId = -1;
                    }
                }
                node = node.inputAt(0);
            }
            if (colId >= 0) {
                final int fnIdx = window.getFunctionColumnIds().indexOf(colId, 0, window.getFunctionColumnIds().size());
                if (fnIdx >= 0 && winOut.getColumnIndexById(colId) >= 0
                        && isSlidingWindowMoment(window.getFunctions().getQuick(fnIdx), window.getSpecs().getQuick(fnIdx))) {
                    map[col] = fnIdx;
                }
            }
        }
        return map;
    }

    private static int canonicalizeMomentColumn(List<List<String>> rows, int col, WindowMomentStats stats) {
        final List<ExactBucket> buckets = stats.buckets;
        final int bucketCount = buckets.size();
        final long[] used = new long[bucketCount];
        boolean changed = false;
        for (List<String> row : rows) {
            final String raw = row.get(col);
            if (raw == null || raw.isEmpty() || "null".equals(raw)) {
                continue;
            }
            final double v = Double.parseDouble(raw);
            if (!Double.isFinite(v)) {
                return -1;
            }
            final double minTarget = v - stats.maxBound;
            final double maxTarget = v + stats.maxBound;
            int lo = 0;
            int hi = bucketCount;
            while (lo < hi) {
                final int mid = (lo + hi) >>> 1;
                if (buckets.get(mid).value < minTarget) {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            int match = -1;
            boolean ambiguous = false;
            for (int k = lo; k < bucketCount && buckets.get(k).value <= maxTarget; k++) {
                final ExactBucket b = buckets.get(k);
                if (Math.abs(v - b.value) <= b.bound) {
                    if (match >= 0) {
                        ambiguous = true;
                        break;
                    }
                    match = k;
                }
            }
            if (match < 0) {
                return -1;
            }
            if (ambiguous) {
                continue;
            }
            used[match]++;
            final ExactBucket matched = buckets.get(match);
            if (used[match] > matched.count) {
                return -1;
            }
            if (!matched.canonical.equals(raw)) {
                row.set(col, matched.canonical);
                changed = true;
            }
        }
        return changed ? 1 : 0;
    }

    private WindowMomentStats evaluateSlidingWindowMoment(String sql, WindowPlan window, int fnIdx) throws SqlException {
        final FunctionExpression call = window.getFunctions().getQuick(fnIdx);
        final WindowSpec spec = window.getSpecs().getQuick(fnIdx);
        final String name = call.getName();
        final boolean isBivariate = name.equals("covar_pop") || name.equals("covar_samp");
        final boolean isSample = name.equals("covar_samp") || name.equals("var_samp") || name.equals("variance")
                || name.equals("stddev") || name.equals("stddev_samp");
        final boolean isStddev = name.startsWith("stddev");
        final int partCount = spec.getPartitionBy().size();
        final int orderCount = spec.getOrderByColumnIds().size();
        final int argCount = isBivariate ? 2 : 1;
        if (call.getArguments().size() < argCount) {
            return null;
        }
        final boolean isRange = spec.getFramingMode() == WindowExpression.FRAMING_RANGE;
        if (isRange && orderCount != 1) {
            return null;
        }

        final Map<String, List<WindowInputRow>> partitions = new HashMap<>();
        final int[] orderTypes = new int[orderCount];
        try (WindowInputCompiler inputCompiler = new WindowInputCompiler(engine, fnIdx, argCount);
             RecordCursorFactory factory = inputCompiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            final RecordMetadata meta = factory.getMetadata();
            for (int i = 0; i < orderCount; i++) {
                orderTypes[i] = meta.getColumnType(partCount + i);
                if (!isSupportedOrderType(orderTypes[i])) {
                    return null;
                }
            }
            if (isRange && !ColumnType.isTimestamp(orderTypes[0])) {
                return null;
            }
            final int arg0Type = meta.getColumnType(partCount + orderCount);
            final int arg1Type = isBivariate ? meta.getColumnType(partCount + orderCount + 1) : ColumnType.DOUBLE;
            final StringSink partKeySink = new StringSink();
            final var record = cursor.getRecord();
            int rowIdx = 0;
            while (FuzzQueryProbe.materialize(cursor, meta, partCount, partKeySink, 1) == 1) {
                final String partKey = partCount == 0 ? "" : partKeySink.toString();
                partKeySink.clear();
                final Object[] orderVals = new Object[orderCount];
                for (int i = 0; i < orderCount; i++) {
                    orderVals[i] = readOrderValue(record, partCount + i, orderTypes[i]);
                }
                final double y = readNumericAsDouble(record, partCount + orderCount, arg0Type);
                final double x = isBivariate ? readNumericAsDouble(record, partCount + orderCount + 1, arg1Type) : y;
                partitions.computeIfAbsent(partKey, k -> new ArrayList<>())
                        .add(new WindowInputRow(rowIdx++, orderVals, y, x));
            }
        }

        final int tsType = isRange ? orderTypes[0] : ColumnType.TIMESTAMP;
        final long rawLo = spec.getFrameLo(tsType);
        final long rawHi = spec.getRowsHi() == 0 && spec.getExclusionKind() == WindowExpression.EXCLUDE_CURRENT_ROW
                ? 0L : spec.getFrameHi(tsType);
        final boolean excludeCurrent = spec.getExclusionKind() == WindowExpression.EXCLUDE_CURRENT_ROW;
        final Comparator<WindowInputRow> comparator = buildOrderComparator(orderTypes, spec.getOrderByDirections());
        final boolean orderAsc = orderCount == 0 || spec.getOrderByDirections().getQuick(0) == SortDirection.ASCENDING;

        final List<ExactFrame> frames = new ArrayList<>();
        for (List<WindowInputRow> part : partitions.values()) {
            if (orderCount > 0) {
                part.sort(comparator);
            }
            final int m = part.size();
            final double[] prefixAbsProd = new double[m + 1];
            final double[] prefixAbsY = new double[m + 1];
            final double[] prefixAbsX = new double[m + 1];
            for (int i = 0; i < m; i++) {
                final WindowInputRow r = part.get(i);
                final boolean finite = Double.isFinite(r.y) && Double.isFinite(r.x);
                prefixAbsProd[i + 1] = prefixAbsProd[i] + (finite ? Math.abs(r.y * r.x) : 0.0);
                prefixAbsY[i + 1] = prefixAbsY[i] + (finite ? Math.abs(r.y) : 0.0);
                prefixAbsX[i + 1] = prefixAbsX[i] + (finite ? Math.abs(r.x) : 0.0);
            }
            for (int i = 0; i < m; i++) {
                final WindowInputRow cur = part.get(i);
                final int lo;
                final int hi;
                if (!isRange) {
                    lo = rawLo == Long.MIN_VALUE ? 0 : (int) Math.max(0L, Math.min(m, i + rawLo));
                    hi = rawHi == Long.MAX_VALUE ? m - 1 : (int) Math.max(-1L, Math.min(m - 1L, i + rawHi));
                } else {
                    final long curTs = (Long) cur.orderVals[0];
                    if (curTs == Numbers.LONG_NULL) {
                        continue;
                    }
                    int rangeLo = 0;
                    int rangeHi = m - 1;
                    if (orderAsc) {
                        final long minTs = rawLo == Long.MIN_VALUE ? Long.MIN_VALUE : saturatingAdd(curTs, rawLo);
                        final long maxTs = rawHi == Long.MAX_VALUE ? Long.MAX_VALUE : saturatingAdd(curTs, rawHi);
                        while (rangeLo < m && ((Long) part.get(rangeLo).orderVals[0]) < minTs) {
                            rangeLo++;
                        }
                        while (rangeHi >= rangeLo && ((Long) part.get(rangeHi).orderVals[0]) > maxTs) {
                            rangeHi--;
                        }
                    } else {
                        final long maxTs = rawLo == Long.MIN_VALUE ? Long.MAX_VALUE : saturatingSub(curTs, rawLo);
                        final long minTs = rawHi == Long.MAX_VALUE ? Long.MIN_VALUE : saturatingSub(curTs, rawHi);
                        while (rangeLo < m && ((Long) part.get(rangeLo).orderVals[0]) > maxTs) {
                            rangeLo++;
                        }
                        while (rangeHi >= rangeLo && ((Long) part.get(rangeHi).orderVals[0]) < minTs) {
                            rangeHi--;
                        }
                    }
                    lo = rangeLo;
                    hi = rangeHi;
                }
                long n = 0;
                BigDecimal sumY = BigDecimal.ZERO;
                BigDecimal sumX = BigDecimal.ZERO;
                BigDecimal sumXY = BigDecimal.ZERO;
                double frameAbsProd = 0.0;
                double frameSumY = 0.0;
                double frameSumX = 0.0;
                for (int j = lo; j <= hi; j++) {
                    if (excludeCurrent && j == i) {
                        continue;
                    }
                    final WindowInputRow r = part.get(j);
                    if (Double.isFinite(r.y) && Double.isFinite(r.x)) {
                        final BigDecimal by = new BigDecimal(r.y);
                        final BigDecimal bx = isBivariate ? new BigDecimal(r.x) : by;
                        sumY = sumY.add(by);
                        sumX = sumX.add(bx);
                        sumXY = sumXY.add(by.multiply(bx));
                        frameAbsProd += Math.abs(r.y * r.x);
                        frameSumY += r.y;
                        frameSumX += r.x;
                        n++;
                    }
                }
                final long denom = isSample ? n - 1 : n;
                if (denom <= 0) {
                    continue;
                }
                final int watermark = Math.min(m, Math.max(i, hi) + 1);
                final double crossDrift = (prefixAbsX[watermark] * Math.abs(frameSumY)
                        + prefixAbsY[watermark] * Math.abs(frameSumX)) / n;
                final double scale = Math.max(
                        Math.max(Math.max(prefixAbsProd[watermark], frameAbsProd), Math.abs(frameSumY * frameSumX) / n),
                        crossDrift
                );
                double bound = 1024.0 * Math.ulp(Math.max(scale, 1.0)) / denom;
                final BigDecimal num = BigDecimal.valueOf(n).multiply(sumXY).subtract(sumX.multiply(sumY));
                final double exactVal;
                if (num.signum() == 0) {
                    exactVal = 0.0;
                    if (isStddev) {
                        bound = Math.sqrt(bound);
                    }
                } else {
                    final double rawExact = num.divide(
                            BigDecimal.valueOf(n).multiply(BigDecimal.valueOf(denom)),
                            MathContext.DECIMAL128
                    ).doubleValue();
                    if (!Double.isFinite(rawExact)) {
                        return null;
                    }
                    if (isStddev) {
                        exactVal = Math.sqrt(Math.max(0.0, rawExact));
                        bound = exactVal > 0.0 ? Math.min(Math.sqrt(bound), bound / exactVal) : Math.sqrt(bound);
                    } else {
                        exactVal = rawExact == 0.0 ? 0.0 : rawExact;
                    }
                    bound = Math.max(bound, 1e-12 * Math.abs(exactVal));
                }
                frames.add(new ExactFrame(exactVal, bound));
            }
        }
        if (frames.isEmpty()) {
            return null;
        }
        frames.sort(Comparator.comparingDouble(ExactFrame::value));
        final List<ExactBucket> buckets = new ArrayList<>();
        double globalMaxBound = 0.0;
        int idx = 0;
        while (idx < frames.size()) {
            final double val = frames.get(idx).value;
            double maxBound = frames.get(idx).bound;
            long count = 1;
            idx++;
            while (idx < frames.size() && frames.get(idx).value == val) {
                maxBound = Math.max(maxBound, frames.get(idx).bound);
                count++;
                idx++;
            }
            globalMaxBound = Math.max(globalMaxBound, maxBound);
            buckets.add(new ExactBucket(val, maxBound, count, val == 0.0 ? "0.0" : Double.toString(val)));
        }
        return new WindowMomentStats(buckets, globalMaxBound);
    }

    private static long saturatingAdd(long a, long b) {
        final long r = a + b;
        if (((a ^ r) & (b ^ r)) < 0) {
            return b < 0 ? Long.MIN_VALUE : Long.MAX_VALUE;
        }
        return r;
    }

    private static long saturatingSub(long a, long b) {
        return b == Long.MIN_VALUE ? Long.MAX_VALUE : saturatingAdd(a, -b);
    }

    private static boolean isSupportedOrderType(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT,
                 ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.FLOAT, ColumnType.DOUBLE,
                 ColumnType.STRING, ColumnType.VARCHAR, ColumnType.SYMBOL -> true;
            default -> false;
        };
    }

    private static Object readOrderValue(io.questdb.cairo.sql.Record record, int col, int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN -> record.getBool(col);
            case ColumnType.BYTE -> (long) record.getByte(col);
            case ColumnType.SHORT -> (long) record.getShort(col);
            case ColumnType.CHAR -> (long) record.getChar(col);
            case ColumnType.INT -> {
                final int v = record.getInt(col);
                yield v == Numbers.INT_NULL ? Numbers.LONG_NULL : (long) v;
            }
            case ColumnType.LONG -> record.getLong(col);
            case ColumnType.DATE -> record.getDate(col);
            case ColumnType.TIMESTAMP -> record.getTimestamp(col);
            case ColumnType.FLOAT -> (double) record.getFloat(col);
            case ColumnType.DOUBLE -> record.getDouble(col);
            case ColumnType.STRING -> {
                final CharSequence cs = record.getStrA(col);
                yield cs == null ? null : cs.toString();
            }
            case ColumnType.VARCHAR -> {
                final Utf8Sequence u = record.getVarcharA(col);
                yield u == null ? null : Utf8s.toString(u);
            }
            case ColumnType.SYMBOL -> {
                final CharSequence cs = record.getSymA(col);
                yield cs == null ? null : cs.toString();
            }
            default -> null;
        };
    }

    private static double readNumericAsDouble(io.questdb.cairo.sql.Record record, int col, int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BYTE -> record.getByte(col);
            case ColumnType.SHORT -> record.getShort(col);
            case ColumnType.INT -> {
                final int v = record.getInt(col);
                yield v == Numbers.INT_NULL ? Double.NaN : (double) v;
            }
            case ColumnType.LONG -> {
                final long v = record.getLong(col);
                yield v == Numbers.LONG_NULL ? Double.NaN : (double) v;
            }
            case ColumnType.FLOAT -> record.getFloat(col);
            case ColumnType.DOUBLE -> record.getDouble(col);
            default -> Double.NaN;
        };
    }

    private static Comparator<WindowInputRow> buildOrderComparator(int[] orderTypes, ObjList<SortDirection> directions) {
        return (a, b) -> {
            for (int i = 0; i < orderTypes.length; i++) {
                final int cmp = compareOrderValues(a.orderVals[i], b.orderVals[i], orderTypes[i]);
                if (cmp != 0) {
                    return directions.getQuick(i) == SortDirection.DESCENDING ? -cmp : cmp;
                }
            }
            return Integer.compare(a.inputIndex, b.inputIndex);
        };
    }

    private static int compareOrderValues(Object a, Object b, int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN -> Boolean.compare((Boolean) a, (Boolean) b);
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT,
                 ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP -> Long.compare((Long) a, (Long) b);
            case ColumnType.FLOAT, ColumnType.DOUBLE -> {
                final double da = (Double) a;
                final double db = (Double) b;
                final boolean na = Double.isNaN(da);
                final boolean nb = Double.isNaN(db);
                if (na && nb) {
                    yield 0;
                }
                if (na) {
                    yield -1;
                }
                if (nb) {
                    yield 1;
                }
                yield Double.compare(da, db);
            }
            case ColumnType.STRING, ColumnType.VARCHAR, ColumnType.SYMBOL -> {
                if (a == null && b == null) {
                    yield 0;
                }
                if (a == null) {
                    yield -1;
                }
                if (b == null) {
                    yield 1;
                }
                yield ((String) a).compareTo((String) b);
            }
            default -> 0;
        };
    }

    private record ExactFrame(double value, double bound) {
    }

    private record ExactBucket(double value, double bound, long count, String canonical) {
    }

    private record WindowInputRow(int inputIndex, Object[] orderVals, double y, double x) {
    }

    private record WindowMomentStats(List<ExactBucket> buckets, double maxBound) {
    }

    private static final class WindowInputCompiler extends SqlCompilerImpl {
        private final int argCount;
        private final int fnIdx;

        WindowInputCompiler(CairoEngine engine, int fnIdx, int argCount) {
            super(engine);
            this.fnIdx = fnIdx;
            this.argCount = argCount;
        }

        @Override
        protected RecordCursorFactory generateSelectOneShot(QueryModel model, Subquery subquery, SqlExecutionContext context, boolean log)
                throws SqlException {
            if (subquery != null) {
                return super.generateSelectOneShot(model, subquery, context, log);
            }
            final WindowPlan window = findTopWindowPlan(getPlanForTesting());
            Assert.assertNotNull(window);
            final LogicalPlan child = window.getChild();
            final OutputSchema childOut = child.getOutput();
            final WindowSpec spec = window.getSpecs().getQuick(fnIdx);
            final FunctionExpression call = window.getFunctions().getQuick(fnIdx);
            final ProjectPlan project = new ProjectPlan().of(child, window.getPosition());
            int nextId = 1_000_000;
            for (int i = 0, n = spec.getPartitionBy().size(); i < n; i++) {
                final BoundExpression expr = spec.getPartitionBy().getQuick(i);
                project.getOutput().add(nextId++, "p" + i, expr.getDataType(), true);
                if (expr instanceof ColumnExpression ref) {
                    final int srcIdx = childOut.getColumnIndexById(ref.getColumnId());
                    if (srcIdx >= 0) {
                        project.getOutput().setSymbolTableStatic(project.getOutput().getColumnCount() - 1, childOut.isSymbolTableStatic(srcIdx));
                    }
                }
                project.getExpressions().add(expr);
            }
            for (int i = 0, n = spec.getOrderByColumnIds().size(); i < n; i++) {
                final int id = spec.getOrderByColumnIds().getQuick(i);
                final int srcIdx = childOut.getColumnIndexById(id);
                project.getOutput().addColumnAs(childOut, srcIdx, nextId++, "o" + i, true);
                project.getExpressions().add(new ColumnExpression().of(id, childOut.getColumnType(srcIdx), window.getPosition()));
            }
            for (int i = 0; i < argCount; i++) {
                final BoundExpression arg = call.argumentAt(i);
                project.getOutput().add(nextId++, "a" + i, arg.getDataType(), true);
                project.getExpressions().add(arg);
            }
            project.setStage(window.getStage());
            return generatePlan(project, context);
        }
    }

    /**
     * Verifies whether a difference between {@code firstRows} and {@code secondRows} is explained purely by
     * {@code mode()} frequency ties (multiple values sharing the exact maximum frequency in a group, where each
     * engine or hash-map layout may pick a different tied mode). Recomputes exact value frequencies per group
     * directly from the aggregate's input, requires every {@code mode()} output cell on both sides to be a true
     * maximum-frequency mode for its group, and compares all remaining columns and row order via {@link Case#compare}.
     */
    public boolean matchesModeTies(String sql, CharSequence firstRows, CharSequence secondRows) throws Exception {
        final QueryEngine previous = context.getQueryEngine();
        final boolean isParallel = context.isParallelGroupByEnabled();
        context.setQueryEngine(QueryEngine.LEGACY);
        context.setParallelGroupByEnabled(false);
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
             RecordCursorFactory ignored = compiler.compile(sql, context).getRecordCursorFactory()) {
            final LogicalPlan root = compiler.getPlanForTesting();
            final AggregatePlan group = findTopAggregateWithMode(root);
            if (group == null || group.hasGroupingSets()) {
                return false;
            }
            final List<List<String>> first = parse(firstRows);
            final List<List<String>> second = parse(secondRows);
            if (first.size() != second.size()) {
                return false;
            }
            final OutputSchema rootOut = root.getOutput();
            final OutputSchema groupOut = group.getOutput();
            final int keyCount = group.getGroupingExpressions().size();
            final ObjList<FunctionExpression> aggs = group.getAggregates();

            final int[] keyOutIndices = new int[keyCount];
            Arrays.fill(keyOutIndices, -1);
            final boolean[] keyIsFp = new boolean[keyCount];
            for (int k = 0; k < keyCount; k++) {
                final int tag = ColumnType.tagOf(groupOut.getColumnType(k));
                keyIsFp[k] = tag == ColumnType.FLOAT || tag == ColumnType.DOUBLE;
            }

            final IntList modeOutCols = new IntList();
            final IntList modeAggIndices = new IntList();
            final boolean[] modeIsFp = new boolean[aggs.size()];
            for (int outIdx = 0, outCount = rootOut.getColumnCount(); outIdx < outCount; outIdx++) {
                final int grpColIdx = traceOutputToGroupColumn(root, group, outIdx);
                if (grpColIdx < 0) {
                    continue;
                }
                if (grpColIdx < keyCount) {
                    keyOutIndices[grpColIdx] = outIdx;
                } else {
                    final int aggIdx = grpColIdx - keyCount;
                    final FunctionExpression call = aggs.getQuick(aggIdx);
                    if ("mode".equals(call.getName()) && call.getArgumentCount() == 1) {
                        modeOutCols.add(outIdx);
                        modeAggIndices.add(aggIdx);
                        final int tag = ColumnType.tagOf(call.getDataType());
                        modeIsFp[aggIdx] = tag == ColumnType.FLOAT || tag == ColumnType.DOUBLE;
                    }
                }
            }
            if (modeOutCols.size() == 0) {
                return false;
            }
            for (int k = 0; k < keyCount; k++) {
                if (keyOutIndices[k] < 0) {
                    return false;
                }
            }

            final List<Integer> groupPath = new ArrayList<>();
            if (!findPath(root, group, groupPath)) {
                return false;
            }
            final List<List<String>> inputRows;
            try (ModeInputCompiler inputCompiler = new ModeInputCompiler(engine, groupPath, modeAggIndices);
                 RecordCursorFactory inputFactory = inputCompiler.compile(sql, context).getRecordCursorFactory()) {
                inputRows = read(inputFactory, context);
            }
            if (inputRows.isEmpty()) {
                return false;
            }

            final int modeCount = modeOutCols.size();
            final String[] modeNullSentinels = new String[modeCount];
            for (int m = 0; m < modeCount; m++) {
                final FunctionExpression call = aggs.getQuick(modeAggIndices.getQuick(m));
                modeNullSentinels[m] = nullSentinelForType(call.argumentAt(0).getDataType());
            }
            final List<Map<List<String>, Map<String, Integer>>> countsPerMode = new ArrayList<>(modeCount);
            for (int m = 0; m < modeCount; m++) {
                countsPerMode.add(new HashMap<>());
            }
            for (List<String> row : inputRows) {
                final List<String> key = new ArrayList<>(keyCount);
                for (int k = 0; k < keyCount; k++) {
                    key.add(normalizeZero(row.get(k), keyIsFp[k]));
                }
                for (int m = 0; m < modeCount; m++) {
                    final String val = normalizeZero(row.get(keyCount + m), modeIsFp[modeAggIndices.getQuick(m)]);
                    final Map<String, Integer> freq = countsPerMode.get(m).computeIfAbsent(key, ignoredKey -> new HashMap<>());
                    final String nullSentinel = modeNullSentinels[m];
                    if (nullSentinel == null || !nullSentinel.equals(val)) {
                        freq.merge(val, 1, Integer::sum);
                    }
                }
            }

            final List<Map<List<String>, Set<String>>> validModesPerSlot = new ArrayList<>(modeCount);
            for (int m = 0; m < modeCount; m++) {
                final String nullSentinel = modeNullSentinels[m];
                final Map<List<String>, Set<String>> validByKey = new HashMap<>();
                for (Map.Entry<List<String>, Map<String, Integer>> entry : countsPerMode.get(m).entrySet()) {
                    int maxFreq = 0;
                    for (int f : entry.getValue().values()) {
                        if (f > maxFreq) {
                            maxFreq = f;
                        }
                    }
                    final Set<String> best = new HashSet<>();
                    if (maxFreq == 0) {
                        if (nullSentinel != null) {
                            best.add(nullSentinel);
                        }
                    } else {
                        for (Map.Entry<String, Integer> ve : entry.getValue().entrySet()) {
                            if (ve.getValue() == maxFreq) {
                                best.add(ve.getKey());
                            }
                        }
                    }
                    validByKey.put(entry.getKey(), best);
                }
                validModesPerSlot.add(validByKey);
            }

            final Map<List<String>, List<String>> firstModeValsByKey = new HashMap<>();
            for (List<String> row : first) {
                final List<String> key = extractModeGroupKey(row, keyOutIndices, keyIsFp);
                final List<String> vals = new ArrayList<>(modeCount);
                for (int m = 0; m < modeCount; m++) {
                    final int outCol = modeOutCols.getQuick(m);
                    final boolean isFp = modeIsFp[modeAggIndices.getQuick(m)];
                    final String val = row.get(outCol);
                    final Set<String> valid = validModesPerSlot.get(m).get(key);
                    if (valid == null || !valid.contains(normalizeZero(val, isFp))) {
                        return false;
                    }
                    vals.add(val);
                }
                firstModeValsByKey.put(key, vals);
            }

            final List<List<String>> normalizedSecond = new ArrayList<>(second.size());
            for (List<String> row : second) {
                final List<String> key = extractModeGroupKey(row, keyOutIndices, keyIsFp);
                final List<String> copy = new ArrayList<>(row);
                final List<String> firstVals = firstModeValsByKey.get(key);
                for (int m = 0; m < modeCount; m++) {
                    final int outCol = modeOutCols.getQuick(m);
                    final boolean isFp = modeIsFp[modeAggIndices.getQuick(m)];
                    final String val = row.get(outCol);
                    final Set<String> valid = validModesPerSlot.get(m).get(key);
                    if (valid == null || !valid.contains(normalizeZero(val, isFp))) {
                        return false;
                    }
                    if (firstVals != null) {
                        copy.set(outCol, firstVals.get(m));
                    }
                }
                normalizedSecond.add(copy);
            }

            new Case(sql, root, first).compare(normalizedSecond);
            return true;
        } finally {
            context.setParallelGroupByEnabled(isParallel);
            context.setQueryEngine(previous);
        }
    }

    private static List<String> extractModeGroupKey(List<String> row, int[] keyOutIndices, boolean[] keyIsFp) {
        final List<String> key = new ArrayList<>(keyOutIndices.length);
        for (int k = 0; k < keyOutIndices.length; k++) {
            key.add(normalizeZero(row.get(keyOutIndices[k]), keyIsFp[k]));
        }
        return key;
    }

    private static AggregatePlan findTopAggregateWithMode(LogicalPlan root) {
        LogicalPlan cur = root;
        while (cur instanceof LimitPlan || cur instanceof SortPlan || cur instanceof ProjectPlan || cur instanceof FilterPlan) {
            cur = cur.inputAt(0);
        }
        if (cur instanceof AggregatePlan agg) {
            for (int i = 0, n = agg.getAggregates().size(); i < n; i++) {
                final FunctionExpression call = agg.getAggregates().getQuick(i);
                if ("mode".equals(call.getName()) && call.getArgumentCount() == 1) {
                    return agg;
                }
            }
        }
        return null;
    }

    private static String normalizeZero(String val, boolean isFp) {
        return isFp && "-0.0".equals(val) ? "0.0" : val;
    }

    /**
     * Exact SQL NULL encoding produced by {@link FuzzQueryProbe#materialize} / {@link CursorPrinter#printColumn}
     * for {@code colType}, or {@code null} when the type has no SQL NULL representation.
     */
    private static String nullSentinelForType(int colType) {
        return switch (ColumnType.tagOf(colType)) {
            case ColumnType.STRING, ColumnType.SYMBOL, ColumnType.VARCHAR -> "\\N";
            case ColumnType.INT, ColumnType.LONG, ColumnType.FLOAT, ColumnType.DOUBLE,
                 ColumnType.NULL, ColumnType.ARRAY -> "null";
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.BOOLEAN -> null;
            default -> "";
        };
    }

    private static int traceOutputToGroupColumn(LogicalPlan root, AggregatePlan group, int outIdx) {
        int colId = root.getOutput().getColumnId(outIdx);
        LogicalPlan cur = root;
        while (cur != group && colId >= 0) {
            if (cur instanceof ProjectPlan project) {
                final int idx = project.getOutput().getColumnIndexById(colId);
                if (idx < 0 || !(project.getExpressions().getQuick(idx) instanceof ColumnExpression ref) || ref.isCast()) {
                    return -1;
                }
                colId = ref.getColumnId();
            }
            cur = cur.inputAt(0);
        }
        return colId >= 0 ? group.getOutput().getColumnIndexById(colId) : -1;
    }

    private static final class ModeInputCompiler extends SqlCompilerImpl {
        private final List<Integer> groupPath;
        private final IntList modeAggIndices;

        ModeInputCompiler(CairoEngine engine, List<Integer> groupPath, IntList modeAggIndices) {
            super(engine);
            this.groupPath = groupPath;
            this.modeAggIndices = modeAggIndices;
        }

        @Override
        protected RecordCursorFactory generateSelectOneShot(QueryModel model, Subquery subquery, SqlExecutionContext context, boolean log)
                throws SqlException {
            if (subquery != null) {
                return super.generateSelectOneShot(model, subquery, context, log);
            }
            LogicalPlan node = getPlanForTesting();
            for (int next : groupPath) {
                node = node.inputAt(next);
            }
            final AggregatePlan group = (AggregatePlan) node;
            final LogicalPlan child = group.getChild();
            final OutputSchema childOut = child.getOutput();
            final ProjectPlan project = new ProjectPlan().of(child, group.getPosition());
            int nextId = 1_000_000;
            final ObjList<BoundExpression> groupExprs = group.getGroupingExpressions();
            for (int k = 0, n = groupExprs.size(); k < n; k++) {
                final BoundExpression expr = groupExprs.getQuick(k);
                project.getOutput().add(nextId++, "k" + k, expr.getDataType(), true);
                if (expr instanceof ColumnExpression ref) {
                    final int srcIdx = childOut.getColumnIndexById(ref.getColumnId());
                    if (srcIdx >= 0) {
                        project.getOutput().setSymbolTableStatic(project.getOutput().getColumnCount() - 1, childOut.isSymbolTableStatic(srcIdx));
                    }
                }
                project.getExpressions().add(expr);
            }
            for (int m = 0, n = modeAggIndices.size(); m < n; m++) {
                final FunctionExpression call = group.getAggregates().getQuick(modeAggIndices.getQuick(m));
                final BoundExpression arg = call.argumentAt(0);
                project.getOutput().add(nextId++, "m" + m, arg.getDataType(), true);
                if (arg instanceof ColumnExpression ref) {
                    final int srcIdx = childOut.getColumnIndexById(ref.getColumnId());
                    if (srcIdx >= 0) {
                        project.getOutput().setSymbolTableStatic(project.getOutput().getColumnCount() - 1, childOut.isSymbolTableStatic(srcIdx));
                    }
                }
                project.getExpressions().add(arg);
            }
            project.setStage(group.getStage());
            return generatePlan(project, context);
        }
    }

    /**
     * Compares the batch rows of {@code sql} with legacy's serial plan when an aggregate of {@code sql} computes a
     * function whose value follows the order of its input, such as mode(), which breaks a tie by the slot order of the
     * map its values built: legacy's parallel plan merges the states of its workers as they split the rows, see
     * ModeLongGroupByFunction.merge(), where the batch engine accumulates such a function in input order, as legacy's
     * serial plan does. Returns false when no aggregate of {@code sql} follows the order of its input.
     */
    public boolean compareSerially(String sql, CharSequence batchRows) throws Exception {
        final QueryEngine previous = context.getQueryEngine();
        final boolean isParallel = context.isParallelGroupByEnabled();
        context.setQueryEngine(QueryEngine.LEGACY);
        context.setParallelGroupByEnabled(false);
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
             RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final LogicalPlan root = compiler.getPlanForTesting();
            if (!PlanOrder.readsInputOrder(root)) {
                return false;
            }
            new Case(sql, root, read(factory, context)).compare(parse(batchRows));
            return true;
        } finally {
            context.setParallelGroupByEnabled(isParallel);
            context.setQueryEngine(previous);
        }
    }

    /**
     * A sort on literal keys may return its input in order. A materializing legacy sort can evaluate a projected cast
     * past a positive LIMIT. Read the same legacy projection without the sort, compare every selected value, and check
     * that the remaining rows actually raise the original cast error.
     */
    public boolean matchesConstantSortPrefix(String sql, CharSequence batchRows, String message, int position) {
        final QueryEngine previous = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
             RecordCursorFactory original = compiler.compile(sql, context).getRecordCursorFactory()) {
            if (!(compiler.getPlanForTesting() instanceof LimitPlan limit) || limit.getHi() != null
                    || !(limit.getLo() instanceof ConstantExpression bound) || !(limit.getChild() instanceof SortPlan sort)
                    || !(sort.getChild() instanceof ProjectPlan projection)) {
                return false;
            }
            final long count = LogicalPlans.limitValue(bound);
            if (count <= 0 || sort.getColumnIds().size() == 0) {
                return false;
            }
            for (int i = 0, n = sort.getColumnIds().size(); i < n; i++) {
                final int index = projection.getOutput().getColumnIndexById(sort.getColumnIds().getQuick(i));
                if (!(projection.getExpressions().getQuick(index) instanceof ConstantExpression key && key.isLiteral())) {
                    return false;
                }
            }
            try (SubtreeCompiler subtree = new SubtreeCompiler(engine, List.of(0, 0), null, false, null, null, null);
                 RecordCursorFactory projected = subtree.compile(sql, context).getRecordCursorFactory();
                 RecordCursor cursor = projected.getCursor(context)) {
                final RecordMetadata metadata = projected.getMetadata();
                final StringSink rows = new StringSink();
                if (FuzzQueryProbe.materialize(cursor, metadata, metadata.getColumnCount(), rows, count) != count
                        || !Chars.equals(rows, batchRows)) {
                    return false;
                }
                rows.clear();
                try {
                    FuzzQueryProbe.materialize(cursor, metadata, metadata.getColumnCount(), rows);
                } catch (ImplicitCastException later) {
                    return later.getPosition() == position && Chars.equals(message, later.getFlyweightMessage());
                }
                return false;
            }
        } catch (SqlException | ImplicitCastException failedPrefix) {
            return false;
        } finally {
            context.setQueryEngine(previous);
        }
    }

    void verify(String sql, Check check) throws Exception {
        final QueryEngine previous = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
             RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final Case query = new Case(sql, compiler.getPlanForTesting(), read(factory, context));
            final boolean capture = query.order.mode == PlanOrder.Mode.CUT && query.hasChoice();
            if (capture) {
                try (Captured reference = query.capture(QueryEngine.LEGACY, null)) {
                    reference.verify(read(reference.factory(), context));
                }
            }
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory batch = engine.select(sql, context);
                 Captured observed = capture ? query.capture(QueryEngine.BATCH, null) : null) {
                final RecordMetadata expected = factory.getMetadata();
                final RecordMetadata actual = batch.getMetadata();
                Assert.assertEquals(expected.getColumnCount(), actual.getColumnCount());
                for (int i = 0; i < expected.getColumnCount(); i++) {
                    Assert.assertEquals(expected.getColumnName(i), actual.getColumnName(i));
                    Assert.assertEquals(expected.getColumnType(i), actual.getColumnType(i));
                }
                Assert.assertEquals(expected.getTimestampIndex(), actual.getTimestampIndex());
                if (expected.getTimestampIndex() >= 0) {
                    Assert.assertEquals(factory.getScanDirection(), batch.getScanDirection());
                }
                final List<List<String>> rows = read(observed != null ? observed.factory() : batch, context);
                if (observed == null) {
                    query.compare(rows);
                } else {
                    observed.verify(rows);
                }
                check.accept(query, rows);
            }
        } finally {
            context.setQueryEngine(previous);
        }
    }

    private static boolean crossesLoweredSetOperation(LogicalPlan batchRoot, LogicalPlan legacyRoot, LogicalPlan batchBoundary) {
        final List<Integer> path = new ArrayList<>();
        if (!findPath(batchRoot, batchBoundary, path)) {
            return false;
        }
        LogicalPlan batchNode = batchRoot;
        LogicalPlan legacyNode = legacyRoot;
        for (int next : path) {
            if (legacyNode instanceof SetOperationPlan && !(batchNode instanceof SetOperationPlan)) {
                return true;
            }
            if (next < 0 || next >= legacyNode.inputCount()) {
                return true;
            }
            batchNode = batchNode.inputAt(next);
            legacyNode = legacyNode.inputAt(next);
        }
        return false;
    }

    private static boolean findPath(LogicalPlan root, LogicalPlan node, List<Integer> path) {
        if (root == node) {
            return true;
        }
        for (int i = 0; i < root.inputCount(); i++) {
            path.add(i);
            if (findPath(root.inputAt(i), node, path)) {
                return true;
            }
            path.removeLast();
        }
        return false;
    }

    private static boolean hasCells(List<List<String>> rows, int columnCount) {
        for (List<String> row : rows) {
            if (row.size() != columnCount) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether {@code sql} has an ORDER BY of its own, outside of parentheses.
     */
    private static boolean hasOrderBy(String sql) {
        final String clauses = NO_CLAUSE.matcher(sql).replaceAll(" ");
        final StringBuilder outside = new StringBuilder();
        int depth = 0;
        for (int i = 0, n = clauses.length(); i < n; i++) {
            final char c = clauses.charAt(i);
            depth += c == '(' ? 1 : c == ')' ? -1 : 0;
            if (depth == 0) {
                outside.append(c);
            }
        }
        return ORDER_BY.matcher(outside).find();
    }

    /**
     * The rows of {@code factory} as a test prints them.
     */
    private static List<List<String>> print(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink printed = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), printed, true, false);
        }
        final List<List<String>> rows = printedRows(printed);
        return rows.subList(1, rows.size());
    }

    private static List<List<String>> printedRows(CharSequence printed) {
        final List<List<String>> rows = new ArrayList<>();
        for (String row : printed.toString().split("\n")) {
            rows.add(List.of(row.split("\t", -1)));
        }
        return rows;
    }

    // LIMIT and other ambiguous boundaries are checked independently even when both engines return identical text.
    private static boolean sameEncodedRows(CharSequence a, CharSequence b, int columnCount) {
        final int n = a.length();
        if (n != b.length()) {
            return false;
        }
        int cells = 0;
        for (int i = 0; i < n; i++) {
            final char c = a.charAt(i);
            if (c != b.charAt(i)) {
                return false;
            }
            if (c == '\t') {
                cells++;
            } else if (c == '\n') {
                if (cells != columnCount || i == 0 || a.charAt(i - 1) != '\t') {
                    return false;
                }
                cells = 0;
            }
        }
        return n == 0 || a.charAt(n - 1) == '\n';
    }

    static List<List<String>> parse(CharSequence rows) {
        final List<List<String>> result = new ArrayList<>();
        final RowDecoder decoder = new RowDecoder();
        int limit = rows.length();
        while (limit > 0 && rows.charAt(limit - 1) == '\n') {
            limit--;
        }
        for (int start = 0; start < limit; ) {
            final int newline = Chars.indexOf(rows, start, limit, '\n');
            final int end = newline < 0 ? limit : newline;
            result.add(decoder.row(rows, start, end));
            start = end + 1;
        }
        return result;
    }

    /**
     * The class, position and message of {@code failure}.
     */
    private static String describe(Exception failure) {
        final StringSink sink = new StringSink();
        sink.put(failure.getClass().getSimpleName());
        if (failure instanceof FlyweightMessageContainer container) {
            sink.put(" [").put(container.getPosition()).put("] ").put(container.getFlyweightMessage());
        } else {
            sink.put(' ').put(String.valueOf(failure.getMessage()));
        }
        return sink.toString();
    }

    private static List<List<String>> read(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final List<List<String>> rows = new ArrayList<>();
        final RowDecoder decoder = new RowDecoder();
        final StringSink encoded = new StringSink();
        final StringSink cell = new StringSink();
        final RecordMetadata metadata = factory.getMetadata();
        final int columns = metadata.getColumnCount();
        try (RecordCursor cursor = factory.getCursor(context)) {
            final var record = cursor.getRecord();
            while (cursor.hasNext()) {
                encoded.clear();
                FuzzQueryProbe.appendRow(record, metadata, columns, encoded, cell);
                if (columns > 0) {
                    rows.add(decoder.row(encoded, 0, encoded.length() - 1));
                }
            }
        }
        return rows;
    }

    private static String replayColumn(int index) {
        return "v" + index;
    }

    private static boolean isSkewnessRoundoff(String value) {
        // Skewness is dimensionless. This bound applies only after exact arithmetic proves its numerator is zero.
        return Math.abs(Double.parseDouble(value)) <= 8 * Math.ulp(1.0);
    }

    private static final class CentralMoment {
        private long count;
        private BigDecimal sumX = BigDecimal.ZERO;
        private BigDecimal sumXY = BigDecimal.ZERO;
        private BigDecimal sumY = BigDecimal.ZERO;

        private void add(double x, double y, boolean skewness) {
            // BigDecimal(double) represents the binary operands seen by the aggregate exactly.
            final BigDecimal a = new BigDecimal(x);
            final BigDecimal b = skewness ? a.multiply(a) : new BigDecimal(y);
            count++;
            sumX = sumX.add(a);
            sumY = sumY.add(b);
            sumXY = sumXY.add(a.multiply(b));
        }

        private boolean hasZeroCovariance() {
            return count > 1 && sumXY.multiply(BigDecimal.valueOf(count)).compareTo(sumX.multiply(sumY)) == 0;
        }

        private boolean hasZeroThirdMoment() {
            // With y = x², sumXY is the raw third moment. Clear denominators before comparing.
            final BigDecimal n = BigDecimal.valueOf(count);
            return count > 1 && n.multiply(sumY).compareTo(sumX.multiply(sumX)) > 0
                    && n.pow(2).multiply(sumXY).add(BigDecimal.valueOf(2).multiply(sumX.pow(3)))
                    .compareTo(BigDecimal.valueOf(3).multiply(n).multiply(sumX).multiply(sumY)) == 0;
        }
    }

    @FunctionalInterface
    interface Check {
        void accept(Case query, List<List<String>> actual) throws Exception;
    }

    final class Case {
        final PlanOrder order;
        final List<List<String>> reference;
        private final PlanOrder boundaryOrder;
        // the columns of the reference that a projection above it returns, null when the case returns them all
        private final int[] columns;
        private final List<List<String>> expected;
        private final int hi;
        private final int lo;
        // the expected rows are those of a test, see PlanOrder#ofExpected
        private final boolean isPrinted;
        private final OutputSchema replayTargetOutput;
        // the path of the node the replay table stands for, and the table, when the case is the part of a plan above a cut
        private final List<Integer> replayPath;
        private final String replayTable;
        private final LogicalPlan root;
        private final String sql;

        Case(String sql, LogicalPlan root, List<List<String>> expected) throws SqlException {
            this(sql, root, expected, false);
        }

        Case(String sql, LogicalPlan root, List<List<String>> expected, boolean isPrinted) throws SqlException {
            this(sql, root, expected, isPrinted, null, null, null);
        }

        private Case(
                String sql,
                LogicalPlan root,
                List<List<String>> expected,
                boolean isPrinted,
                List<Integer> replayPath,
                String replayTable,
                OutputSchema replayTargetOutput
        )
                throws SqlException {
            this.sql = sql;
            this.root = root;
            this.isPrinted = isPrinted;
            this.order = isPrinted ? PlanOrder.ofExpected(root, hasOrderBy(sql)) : PlanOrder.of(root);
            final PlanOrder hiddenKeys = isPrinted ? PlanOrder.ofHiddenKeys(root, hasOrderBy(sql)) : null;
            columns = hiddenKeys != null ? PlanOrder.projectedColumns(root) : null;
            final LimitPlan limit = hiddenKeys != null ? hiddenKeys.limit : order.limit;
            this.expected = expected;
            this.replayPath = replayPath;
            this.replayTable = replayTable;
            this.replayTargetOutput = replayTargetOutput;
            final LogicalPlan input = hiddenKeys != null ? hiddenKeys.boundary : limit != null ? limit.getChild() : order.boundary;
            if (input == null) {
                reference = expected;
                boundaryOrder = order;
            } else {
                final boolean isPositiveLimit = limit != null && limit.getLo() instanceof ConstantExpression loConst && LogicalPlans.limitValue(loConst) > 0;
                try (SubtreeCompiler compiler = subtreeCompiler(input, isPositiveLimit);
                     RecordCursorFactory child = compiler.compile(sql, context).getRecordCursorFactory()) {
                    reference = isPrinted ? print(child, context) : read(child, context);
                    if (compiler.isReferenceReversed()) {
                        Collections.reverse(reference);
                    }
                }
                boundaryOrder = isPrinted ? PlanOrder.ofExpected(input, false) : PlanOrder.of(input);
            }
            if (limit != null) {
                final LimitBounds.Values bounds = new LimitBounds.Values();
                final boolean hasHi = limit.getHi() != null;
                bounds.of(bound(limit.getLo()), hasHi ? bound(limit.getHi()) : 0, hasHi, limit.getPosition());
                if (bounds.getLo() == Numbers.LONG_NULL || bounds.getHi() == Numbers.LONG_NULL) {
                    lo = hi = 0;
                } else {
                    lo = index(bounds.getLo());
                    hi = bounds.getLo() < 0 && bounds.getHi() == 0 ? reference.size() : Math.max(lo, index(bounds.getHi()));
                }
            } else {
                lo = 0;
                hi = reference.size();
            }
        }

        void compare(List<List<String>> rows) {
            if (order.mode == PlanOrder.Mode.CUT) {
                Assert.assertFalse("must replay above each input", hasChoice());
                final PlanOrder unbounded = PlanOrder.of(root, order.limit);
                if (unbounded.mode == PlanOrder.Mode.CUT) {
                    Assert.assertEquals(expected, rows);
                } else {
                    unbounded.compare(expected, rows);
                }
            } else if (columns != null) {
                final List<List<String>> projected = new ArrayList<>(reference.size());
                for (List<String> row : reference) {
                    projected.add(Arrays.stream(columns).mapToObj(row::get).toList());
                }
                boundaryOrder.compareSlice(reference, projected, order, lo, hi, rows);
            } else {
                boundaryOrder.compareSlice(reference, lo, hi, rows);
            }
        }

        boolean hasChoice() {
            return order.limit != null
                    ? boundaryOrder.hasChoice(reference, lo, hi) || PlanOrder.of(root, order.limit).mode == PlanOrder.Mode.CUT
                    : order.mode == PlanOrder.Mode.CUT;
        }

        void replay(QueryEngine mode, String fixtureValues, List<List<String>> rows) throws SqlException {
            try (Captured captured = capture(mode, fixtureValues)) {
                captured.verify(read(captured.factory(), context));
                captured.verify(rows);
            }
        }

        private Captured capture(QueryEngine mode, String fixtureValues) throws SqlException {
            Assert.assertEquals(PlanOrder.Mode.CUT, order.mode);
            final QueryEngine previous = context.getQueryEngine();
            context.setQueryEngine(mode);
            final String name = "oracle_cut_" + CUT_ID.incrementAndGet();
            boolean created = false;
            SubtreeCompiler upperCompiler = null;
            try (SubtreeCompiler subtree = subtreeCompiler(order.boundary);
                 RecordCursorFactory cut = subtree.compile(sql, context).getRecordCursorFactory()) {
                final RecordMetadata metadata = cut.getMetadata();
                final StringBuilder ddl = new StringBuilder("create table ").append(name).append('(');
                final StringBuilder stored = new StringBuilder("select ");
                for (int i = 0; i < metadata.getColumnCount(); i++) {
                    if (i > 0) {
                        ddl.append(',');
                        stored.append(',');
                    }
                    // The table names its columns by position, as a cut may name a column as no table column can be
                    // named; nor can a table hold the NULL type: a VARCHAR column stands for it, which the copier
                    // leaves NULL, and the reads below restore the NULL-typed column.
                    final boolean isNullType = ColumnType.isNull(metadata.getColumnType(i));
                    ddl.append(replayColumn(i)).append(' ').append(ColumnType.nameOf(isNullType ? ColumnType.VARCHAR : metadata.getColumnType(i)));
                    stored.append(isNullType ? "null" : replayColumn(i));
                }
                engine.execute(ddl.append(')').toString(), context);
                created = true;
                if (fixtureValues == null) {
                    try (TableWriter writer = engine.getWriter(engine.verifyTableName(name), "order comparison");
                         RecordCursor cursor = cut.getCursor(context)) {
                        final EntityColumnFilter columns = new EntityColumnFilter();
                        columns.of(metadata.getColumnCount());
                        final RecordToRowCopier copier = RecordToRowCopierUtils.generateCopier(
                                new BytecodeAssembler(), metadata, writer.getMetadata(), columns, engine.getConfiguration()
                        );
                        SqlCompilerImpl.copyUnordered(context, cursor, writer, copier);
                        writer.commit();
                    }
                } else {
                    engine.execute("insert into " + name + " values " + fixtureValues, context);
                }
                context.setQueryEngine(QueryEngine.LEGACY);
                final List<List<String>> input;
                try (RecordCursorFactory materialized = engine.select(stored.append(" from ").append(name).toString(), context)) {
                    input = read(materialized, context);
                }
                boundaryOrder.compareSlice(reference, lo, hi, input);
                context.setQueryEngine(mode);
                upperCompiler = replayCompiler(name);
                final RecordCursorFactory upper = upperCompiler.compile(sql, context).getRecordCursorFactory();
                return new Captured(this, name, input, upperCompiler, upper);
            } catch (Throwable th) {
                if (upperCompiler != null) {
                    upperCompiler.close();
                }
                if (created) {
                    engine.execute("drop table " + name, context);
                }
                context.setQueryEngine(previous);
                throw th;
            }
        }

        private long bound(BoundExpression expression) throws SqlException {
            if (expression instanceof ConstantExpression value) {
                return value.getLongValue();
            }
            final LogicalPlanPrinter printer = new LogicalPlanPrinter();
            printer.of(root, null);
            try (RecordCursorFactory factory = engine.select("select (" + printer.expressionText(expression) + ")::long", context);
                 RecordCursor cursor = factory.getCursor(context)) {
                Assert.assertTrue(cursor.hasNext());
                return cursor.getRecord().getLong(0);
            }
        }

        /**
         * Compiles the statement into the factory of {@code subtree}, a node of this case's plan; above a cut, with the
         * replay table in place of the node it stands for.
         */
        private SubtreeCompiler subtreeCompiler(LogicalPlan subtree) {
            return subtreeCompiler(subtree, false);
        }

        private SubtreeCompiler subtreeCompiler(LogicalPlan subtree, boolean isPositiveLimit) {
            return new SubtreeCompiler(engine, pathTo(subtree), subtree.getOutput(), isPositiveLimit, replayPath, replayTable, replayTargetOutput);
        }

        /**
         * Compiles the statement with {@code table} in place of the cut: the part of the plan above the cut over the
         * rows an engine delivered there.
         */
        private SubtreeCompiler replayCompiler(String table) {
            return new SubtreeCompiler(engine, List.of(), null, false, pathTo(order.boundary), table, order.boundary.getOutput());
        }

        private List<Integer> pathTo(LogicalPlan node) {
            final List<Integer> path = new ArrayList<>();
            Assert.assertTrue(findPath(root, node, path));
            return path;
        }

        /**
         * True when the part of the plan above the cut only projects rows that the cut delivers sorted, so rows of one
         * run of equal keys may follow in either engine's order.
         */
        private boolean isProjectedSort() {
            LogicalPlan node = root;
            while (node instanceof ProjectPlan && node != order.boundary) {
                node = node.inputAt(0);
            }
            return node == order.boundary && boundaryOrder.mode == PlanOrder.Mode.KEYS;
        }

        private int index(long bound) {
            final int size = reference.size();
            return (int) Math.max(0, Math.min(size, bound < 0 ? size + bound : bound));
        }
    }

    public final class Captured implements AutoCloseable {
        private final SubtreeCompiler compiler;
        private final RecordCursorFactory factory;
        private final List<List<String>> input;
        private final Case query;
        private final String table;

        private Captured(Case query, String table, List<List<String>> input, SubtreeCompiler compiler, RecordCursorFactory factory) {
            this.query = query;
            this.table = table;
            this.input = input;
            this.compiler = compiler;
            this.factory = factory;
        }

        @Override
        public void close() throws SqlException {
            try {
                factory.close();
            } finally {
                try {
                    compiler.close();
                } finally {
                    engine.execute("drop table " + table, context);
                }
            }
        }

        public RecordCursorFactory factory() {
            return factory;
        }

        public void verify(CharSequence encoded) throws SqlException {
            verify(parse(encoded));
        }

        /**
         * Asserts that legacy run above the cut over the same rows fails as the engine did with {@code failure}, of the
         * same class, message and position: the part above the cut reads other values over another engine's rows, such
         * as the first() of a group they deliver in another order, and only some of them may fail.
         */
        public void verifyFailure(Exception failure) throws SqlException {
            // the failure may be a flyweight of this thread, which legacy's failure rewrites
            final String observed = describe(failure);
            final QueryEngine previous = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.LEGACY);
            try (SubtreeCompiler replay = query.replayCompiler(table);
                 RecordCursorFactory reference = replay.compile(query.sql, context).getRecordCursorFactory()) {
                read(reference, context);
            } catch (SqlException | RuntimeException e) {
                final String replayed = describe(e);
                if (!replayed.equals(observed)) {
                    throw new AssertionError(query.sql + ": legacy above the cut failed with " + replayed + " where the engine failed with " + observed, e);
                }
                return;
            } finally {
                context.setQueryEngine(previous);
            }
            throw new AssertionError(query.sql + ": legacy above the cut returned its rows where the engine failed with " + observed);
        }

        /**
         * Compares {@code actual} with legacy run above the cut over the same rows, by the order the part above the cut
         * promises over an ordered input: a LIMIT over a run of equal keys may keep any rows of the run. A part that
         * only projects sorted rows compares run by run, and a part that cuts again compares in sequence.
         */
        private void verify(List<List<String>> actual) throws SqlException {
            final QueryEngine previous = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.LEGACY);
            try (SubtreeCompiler replay = query.replayCompiler(table);
                 RecordCursorFactory reference = replay.compile(query.sql, context).getRecordCursorFactory()) {
                final List<List<String>> replayed = read(reference, context);
                if (query.isProjectedSort()) {
                    Assert.assertEquals(input.size(), replayed.size());
                    query.boundaryOrder.compareSlice(input, replayed, query.order, 0, input.size(), actual);
                } else {
                    final Case upper = new Case(
                            query.sql,
                            replay.getReplayedRoot(),
                            replayed,
                            false,
                            query.pathTo(query.order.boundary),
                            table,
                            query.order.boundary.getOutput()
                    );
                    if (upper.order.mode == PlanOrder.Mode.CUT) {
                        Assert.assertEquals(query.sql, replayed, actual);
                    } else {
                        upper.compare(actual);
                    }
                }
            } finally {
                context.setQueryEngine(previous);
            }
        }
    }

    /**
     * Compiles a statement into the factory of the node at {@code generatedPath} of its plan, with the scan of
     * {@code replayTable} in place of the node at {@code replayPath} when the table is set.
     */
    private static final class SubtreeCompiler extends SqlCompilerImpl {
        private final List<Integer> generatedPath;
        private final OutputSchema generatedTargetOutput;
        private final boolean isPositiveLimit;
        private final List<Integer> replayPath;
        private final String replayTable;
        private final OutputSchema replayTargetOutput;
        private boolean referenceReversed;
        private LogicalPlan replayedRoot;

        SubtreeCompiler(
                CairoEngine engine,
                List<Integer> generatedPath,
                OutputSchema generatedTargetOutput,
                boolean isPositiveLimit,
                List<Integer> replayPath,
                String replayTable,
                OutputSchema replayTargetOutput
        ) {
            super(engine);
            this.generatedPath = generatedPath;
            this.generatedTargetOutput = generatedTargetOutput;
            this.isPositiveLimit = isPositiveLimit;
            this.replayPath = replayPath;
            this.replayTable = replayTable;
            this.replayTargetOutput = replayTargetOutput;
        }

        /**
         * The plan of the last compiled statement with the replay table in place.
         */
        LogicalPlan getReplayedRoot() {
            return replayedRoot;
        }

        boolean isReferenceReversed() {
            return referenceReversed;
        }

        @Override
        protected RecordCursorFactory generateSelectOneShot(QueryModel model, Subquery subquery, SqlExecutionContext context, boolean log)
                throws SqlException {
            if (subquery != null) {
                return super.generateSelectOneShot(model, subquery, context, log);
            }
            LogicalPlan root = getPlanForTesting();
            if (replayTable != null) {
                root = replay(root, context);
            }
            replayedRoot = root;
            LogicalPlan node = resolveGeneratedNode(root);
            // When executing a cut subtree standalone on BATCH, materialize all output columns of any
            // AggregatePlan inside the cut (even below FilterPlan/ProjectPlan wrappers such as grouped CTEs)
            // so the cut table matches LEGACY's column values rather than leaving unprojected group keys NULL.
            clearAggregateReadOutputColumns(node);
            if (generatedTargetOutput != null && !sameOutputColumns(node.getOutput(), generatedTargetOutput)
                    && containsAllColumnIds(node.getOutput(), generatedTargetOutput)) {
                node = projectTargetColumns(node, generatedTargetOutput);
            }
            return generatePlan(node, context);
        }

        private static void clearAggregateReadOutputColumns(LogicalPlan plan) {
            if (plan instanceof AggregatePlan agg && agg.hasReadOutputColumns()) {
                agg.clearReadOutputColumns();
            }
            for (int i = 0, n = plan.inputCount(); i < n; i++) {
                clearAggregateReadOutputColumns(plan.inputAt(i));
            }
        }

        private static boolean containsAllColumnIds(OutputSchema actual, OutputSchema target) {
            for (int i = 0, n = target.getColumnCount(); i < n; i++) {
                if (actual.getColumnIndexById(target.getColumnId(i)) < 0) {
                    return false;
                }
            }
            return true;
        }

        private static boolean sameColumnTypes(OutputSchema actual, OutputSchema target) {
            final int n = target.getColumnCount();
            if (actual.getColumnCount() != n) {
                return false;
            }
            for (int i = 0; i < n; i++) {
                if (actual.getColumnType(i) != target.getColumnType(i)) {
                    return false;
                }
            }
            return true;
        }

        private static boolean sameOutputColumns(OutputSchema actual, OutputSchema target) {
            final int n = target.getColumnCount();
            if (actual.getColumnCount() != n) {
                return false;
            }
            for (int i = 0; i < n; i++) {
                if (actual.getColumnId(i) != target.getColumnId(i)) {
                    return false;
                }
            }
            return true;
        }

        private static ProjectPlan projectTargetColumns(LogicalPlan node, OutputSchema target) {
            final OutputSchema actual = node.getOutput();
            final ProjectPlan project = new ProjectPlan().of(node, node.getPosition());
            for (int i = 0, n = target.getColumnCount(); i < n; i++) {
                final int colIdx = actual.getColumnIndexById(target.getColumnId(i));
                project.getOutput().addColumnFrom(actual, colIdx);
                project.getExpressions().add(
                        new ColumnExpression().of(actual.getColumnId(colIdx), actual.getColumnType(colIdx), node.getPosition())
                );
            }
            project.setStage(node.getStage());
            return project;
        }

        private LogicalPlan resolveGeneratedNode(LogicalPlan root) {
            referenceReversed = false;
            boolean crossedNegativeLimit = false;
            LogicalPlan node = root;
            boolean validPath = true;
            for (int next : generatedPath) {
                if (next < 0 || next >= node.inputCount()) {
                    validPath = false;
                    break;
                }
                final LimitPlan limit = node instanceof LimitPlan bound ? bound : null;
                node = node.inputAt(next);
                if (limit != null) {
                    readEveryRow(node, limit);
                    if (isPositiveLimit && limit.getLo() instanceof ConstantExpression loConst && LogicalPlans.limitValue(loConst) < 0) {
                        // BATCH NegativeLimitReversal adds an outer re-sort above the positive LimitPlan,
                        // so BATCH's generatedPath is one step deeper than LEGACY's; stop right at limit.getChild().
                        referenceReversed = true;
                        crossedNegativeLimit = true;
                        break;
                    }
                }
            }
            if (validPath && (generatedTargetOutput == null || containsAllColumnIds(node.getOutput(), generatedTargetOutput))) {
                return node;
            }
            if (generatedTargetOutput != null) {
                final PlanOrder altOrder = PlanOrder.of(root);
                LogicalPlan alt = altOrder.limit != null ? altOrder.limit.getChild() : altOrder.boundary;
                while (alt instanceof ProjectPlan && !containsAllColumnIds(alt.getOutput(), generatedTargetOutput)) {
                    alt = alt.inputAt(0);
                }
                if (alt != null && (containsAllColumnIds(alt.getOutput(), generatedTargetOutput)
                        || sameColumnTypes(alt.getOutput(), generatedTargetOutput))) {
                    if (altOrder.limit != null) {
                        readEveryRow(alt, altOrder.limit);
                        if (isPositiveLimit && altOrder.limit.getLo() instanceof ConstantExpression loConst
                                && LogicalPlans.limitValue(loConst) < 0) {
                            referenceReversed = true;
                        }
                    } else if (crossedNegativeLimit) {
                        referenceReversed = true;
                    }
                    return alt;
                }
            }
            return node;
        }

        /**
         * Takes the count of {@code limit} from the scans and the filters under {@code node}, its input, where order
         * planning recorded it: they read for the LIMIT alone the rows it may keep, and without it they read them all.
         */
        private static void readEveryRow(LogicalPlan node, LimitPlan limit) {
            node.walkBottomUp(input -> {
                if (input instanceof ScanPlan scan && scan.getLimitLo() == limit.getLo()) {
                    scan.readMasterSuffix(null, null);
                } else if (input instanceof FilterPlan filter && filter.getLimitCount() == limit.getLo()) {
                    final PlanStage stage = filter.getStage();
                    filter.setStage(PlanStage.DECORRELATED);
                    filter.setLimitCount(null);
                    filter.setStage(stage);
                }
                return true;
            });
        }

        private LogicalPlan replay(LogicalPlan root, SqlExecutionContext context) throws SqlException {
            LogicalPlan node = root;
            LogicalPlan parent = null;
            int edge = -1;
            boolean validPath = true;
            for (int next : replayPath) {
                if (next < 0 || next >= node.inputCount()) {
                    validPath = false;
                    break;
                }
                parent = node;
                edge = next;
                node = node.inputAt(next);
            }
            if (!validPath || (replayTargetOutput != null && !containsAllColumnIds(node.getOutput(), replayTargetOutput))) {
                final PlanOrder altOrder = PlanOrder.of(root);
                LogicalPlan alt = altOrder.boundary;
                while (alt instanceof ProjectPlan && replayTargetOutput != null
                        && !containsAllColumnIds(alt.getOutput(), replayTargetOutput)) {
                    alt = alt.inputAt(0);
                }
                if (alt != null && (replayTargetOutput == null || containsAllColumnIds(alt.getOutput(), replayTargetOutput))) {
                    final List<Integer> altPath = new ArrayList<>();
                    if (findPath(root, alt, altPath)) {
                        node = root;
                        parent = null;
                        edge = -1;
                        for (int next : altPath) {
                            parent = node;
                            edge = next;
                            node = node.inputAt(next);
                        }
                    }
                }
            }
            final var token = context.getCairoEngine().verifyTableName(replayTable);
            final var table = getPlanTablesForTesting().acquire(token, 0, context);
            final OutputSchema output = node.getOutput();
            final OutputSchema storedOutput = replayTargetOutput != null && containsAllColumnIds(output, replayTargetOutput)
                    ? replayTargetOutput : output;
            final ScanPlan scan = new ScanPlan().of(token, table.getMetadataVersion(), node.getPosition());
            final IntList storedColumns = new IntList();
            for (int col = 0; col < storedOutput.getColumnCount(); col++) {
                if (!ColumnType.isNull(storedOutput.getColumnType(col))) {
                    Assert.assertEquals(storedOutput.getColumnType(col), table.getColumnType(col));
                    storedColumns.add(col);
                    scan.getSourceColumnIndexes().add(col);
                }
            }
            scan.getOutput().copyFrom(storedOutput);
            scan.getOutput().retain(storedColumns);
            for (int i = 0, n = storedColumns.size(); i < n; i++) {
                final int col = storedColumns.getQuick(i);
                scan.getOutput().setColumnName(i, replayColumn(col), null);
                scan.getOutput().setSymbolTableStatic(i, table.isSymbolTableStatic(col));
            }
            scan.readFrames();
            scan.setStage(node.getStage());
            final ProjectPlan replay = replayProjection(scan, output, storedOutput, node, table);
            if (parent == null) {
                return replay;
            }
            final PlanStage stage = parent.getStage();
            parent.setStage(PlanStage.DECORRELATED);
            parent.replaceInput(edge, replay);
            parent.setStage(stage);
            return root;
        }

        /**
         * Projects the scan of the stored columns to the output of the replaced node, its names, and a NULL constant
         * for each NULL-typed or pruned column that the scan does not read.
         */
        private static ProjectPlan replayProjection(
                ScanPlan scan,
                OutputSchema output,
                OutputSchema storedOutput,
                LogicalPlan node,
                PlanTable table
        ) {
            final ProjectPlan project = new ProjectPlan().of(scan, node.getPosition());
            project.getOutput().copyFrom(output);
            for (int col = 0; col < output.getColumnCount(); col++) {
                final int storedIdx = storedOutput.getColumnIndexById(output.getColumnId(col));
                final int colType = output.getColumnType(col);
                final boolean isNull = storedIdx < 0 || ColumnType.isNull(colType) || ColumnType.isNull(storedOutput.getColumnType(storedIdx));
                if (isNull) {
                    project.getExpressions().add(
                            ColumnType.isNull(colType) || ColumnType.isArray(colType) || colType == ColumnType.ARRAY_STRING
                                    ? new ConstantExpression().ofNull(node.getPosition())
                                    : new ConstantExpression().ofNullOfType(colType, node.getPosition())
                    );
                } else {
                    project.getExpressions().add(
                            new ColumnExpression().of(output.getColumnId(col), colType, node.getPosition())
                    );
                    project.getOutput().setSymbolTableStatic(col, table.isSymbolTableStatic(storedIdx));
                }
            }
            project.setStage(node.getStage());
            return project;
        }
    }

    /**
     * Owns immutable cell strings while each decoded row remains independently mutable.
     */
    private static final class RowDecoder {
        private static final int MAX_CACHED_CELLS = 8192;
        private final CharSequenceObjHashMap<String> cells = new CharSequenceObjHashMap<>();
        private final FlyweightCharSequence span = new FlyweightCharSequence();
        private int width = 4;

        private List<String> row(CharSequence encoded, int start, int end) {
            final List<String> row = new ArrayList<>(width);
            while (start < end) {
                final int tab = Chars.indexOf(encoded, start, end, '\t');
                Assert.assertTrue("unterminated encoded cell", tab >= 0);
                span.of(encoded, start, tab - start);
                final int index = cells.keyIndex(span);
                if (index < 0) {
                    row.add(cells.valueAt(index));
                } else {
                    final String value = span.toString();
                    row.add(value);
                    if (cells.size() < MAX_CACHED_CELLS) {
                        cells.putAt(index, value, value);
                    }
                }
                start = tab + 1;
            }
            width = row.size();
            return row;
        }
    }

}
