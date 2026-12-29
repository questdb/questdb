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
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlanPrinter;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanStage;
import io.questdb.griffin.plan.logical.PlanTable;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.CharSequenceObjHashMap;
import io.questdb.std.Chars;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.str.FlyweightCharSequence;
import io.questdb.std.str.StringSink;
import io.questdb.test.griffin.fuzz.FuzzQueryProbe;
import io.questdb.test.griffin.fuzz.GeneratedQuery;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;

import java.math.BigDecimal;
import java.math.MathContext;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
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
        if (PlanOrder.of(root).mode != PlanOrder.Mode.CUT) {
            return null;
        }
        final QueryEngine mode = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        try {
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
            if (sameEncodedRows(legacyRows, batchRows, factory.getMetadata().getColumnCount())) {
                final PlanOrder order = PlanOrder.of(plan);
                if (order.mode != PlanOrder.Mode.CUT && order.limit == null && order.boundary == null) {
                    return;
                }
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

    /** The rows of {@code factory} as a test prints them. */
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
            // When executing an AggregatePlan standalone as a cut on BATCH, materialize all of its output columns
            // so the cut table matches LEGACY's column values rather than leaving pruned-for-consumer columns NULL.
            if (node instanceof AggregatePlan agg && agg.hasReadOutputColumns()) {
                agg.clearReadOutputColumns();
            }
            if (generatedTargetOutput != null && !sameOutputColumns(node.getOutput(), generatedTargetOutput)
                    && containsAllColumnIds(node.getOutput(), generatedTargetOutput)) {
                node = projectTargetColumns(node, generatedTargetOutput);
            }
            return generatePlan(node, context);
        }

        private static boolean containsAllColumnIds(OutputSchema actual, OutputSchema target) {
            for (int i = 0, n = target.getColumnCount(); i < n; i++) {
                if (actual.getColumnIndexById(target.getColumnId(i)) < 0) {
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
                        break;
                    }
                }
            }
            if (validPath && (generatedTargetOutput == null || containsAllColumnIds(node.getOutput(), generatedTargetOutput))) {
                return node;
            }
            if (generatedTargetOutput != null) {
                final PlanOrder altOrder = PlanOrder.of(root);
                final LogicalPlan alt = altOrder.limit != null ? altOrder.limit.getChild() : altOrder.boundary;
                if (alt != null && containsAllColumnIds(alt.getOutput(), generatedTargetOutput)) {
                    if (altOrder.limit != null) {
                        readEveryRow(alt, altOrder.limit);
                        if (isPositiveLimit && altOrder.limit.getLo() instanceof ConstantExpression loConst
                                && LogicalPlans.limitValue(loConst) < 0) {
                            referenceReversed = true;
                        }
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
                if (altOrder.boundary != null && (replayTargetOutput == null || containsAllColumnIds(altOrder.boundary.getOutput(), replayTargetOutput))) {
                    final List<Integer> altPath = new ArrayList<>();
                    if (findPath(root, altOrder.boundary, altPath)) {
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

    /** Owns immutable cell strings while each decoded row remains independently mutable. */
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
