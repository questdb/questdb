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

package io.questdb.test.griffin;

import io.questdb.Metrics;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.LongHashSet;
import io.questdb.std.Numbers;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * The ON residuals of the batch engine's SEMI and ANTI joins with keys, which its key sets decide: a comparison of a
 * build column with a probing column of one integer type, which a summary of the build values of each key decides,
 * and any other residual, which the probes evaluate over the candidate pairs of build rows the set emits. Expected
 * rows come from a model of the rows in the test that compares values as QuestDB does: NULL equals NULL as a join key,
 * {@code <>} reads NULL as a value, {@code <} and {@code >} fail on NULL, and {@code <=} and {@code >=} hold for two
 * NULLs and fail for one, see {@link Numbers#lessThan}.
 */
public class SemiJoinResidualTest extends AbstractCairoTest {
    private static final String[] OPERATORS = {"<>", "<", "<=", ">", ">="};

    @Override
    public void setUp() {
        super.setUp();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
    }

    @Override
    public void tearDown() throws Exception {
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        super.tearDown();
    }

    @Test
    public void testFailingPairs() throws Exception {
        // a probe row whose first candidate passes reads no further one, a candidate that fails included; the rows before
        // the first one whose candidate fails come first, so that a LIMIT that needs no more raises no error, and the
        // error comes after them
        assertMemoryLeak(() -> {
            execute("CREATE TABLE u (k INT, v INT, s VARCHAR)");
            // DECIMAL(3, 0) does not hold 5_000 and 6_000, and x is no timestamp
            execute("INSERT INTO u VALUES (1, 100, '2024-01-01'), (1, 5_000, '2024-01-02'), (2, 200, 'x'), (3, 7, NULL), (4, 5_000, NULL), (4, 300, NULL), (5, 6_000, NULL)");
            execute("CREATE TABLE t AS (SELECT id, k, m::DECIMAL(5, 0) m, ts::TIMESTAMP ts FROM ("
                    + "SELECT 1 id, 1 k, 50 m, '2024-01-01' ts UNION ALL SELECT 2, 2, 50, '2024-01-02' UNION ALL SELECT 3, 3, 50, '2024-01-01' "
                    + "UNION ALL SELECT 4, 9, 50, '2024-01-03' UNION ALL SELECT 5, 1, 60, '2024-01-01' UNION ALL SELECT 6, 5, 50, '2024-01-01' "
                    + "UNION ALL SELECT 7, 2, 60, '2024-01-01'))");
            // a step with a key reads the candidates its key set emits: key 5 of row 6 fails, and row 1's second one does not
            final String keyed = "EXISTS (SELECT 1 FROM u WHERE u.k = t.k AND u.v::DECIMAL(3, 0) > t.m)";
            assertFailsAfter("SELECT t.id FROM t WHERE " + keyed, "1\n2\n5\n", "inconvertible value: 6000");
            assertFailsAfter("SELECT t.id FROM t WHERE NOT " + keyed, "3\n4\n", "inconvertible value: 6000");
            // a step without one reads every build row: row 4 matches no timestamp before the text that is none
            assertFailsAfter("SELECT t.id FROM t WHERE t.ts IN (SELECT s FROM u)", "1\n2\n3\n", "inconvertible value: `x` [VARCHAR -> TIMESTAMP]");
            assertFailsAfter("SELECT t.id FROM t WHERE t.id <> 1 AND t.ts NOT IN (SELECT s FROM u WHERE k <> 1)", "", "inconvertible value: `x` [VARCHAR -> TIMESTAMP]");
        });
    }

    @Test
    public void testPairsAgainstModel() throws Exception {
        // residuals no summary decides, over keys of thousands of build rows each, so a probe batch takes many calls;
        // filters on both sides map the rows of the batches the key sets read
        assertMemoryLeak(() -> {
            final int buildRows = 5_000;
            final int probeRows = 3_000;
            execute("""
                    CREATE TABLE u AS (SELECT
                        CASE WHEN x % 50 = 0 THEN NULL ELSE (x % 3)::INT END k,
                        CASE WHEN x % 41 = 0 THEN NULL ELSE (x * 7 % 1_000)::INT END v,
                        CASE WHEN x % 37 = 0 THEN NULL ELSE ('s' || (x % 13))::VARCHAR END s,
                        x % 7 <> 0 kept
                    FROM long_sequence(5_000))""");
            execute("""
                    CREATE TABLE t AS (SELECT x::INT id,
                        CASE WHEN x % 29 = 0 THEN NULL ELSE (x % 4)::INT END k,
                        CASE WHEN x % 31 = 0 THEN NULL ELSE (x * 13 % 1_100)::INT END v,
                        CASE WHEN x % 23 = 0 THEN NULL ELSE ('s' || (x % 17))::VARCHAR END s
                    FROM long_sequence(3_000))""");
            final Integer[] uk = new Integer[buildRows];
            final Integer[] uv = new Integer[buildRows];
            final String[] us = new String[buildRows];
            final boolean[] kept = new boolean[buildRows];
            final boolean[] all = new boolean[buildRows];
            for (int i = 0; i < buildRows; i++) {
                final long x = i + 1;
                uk[i] = x % 50 == 0 ? null : (int) (x % 3);
                uv[i] = x % 41 == 0 ? null : (int) (x * 7 % 1_000);
                us[i] = x % 37 == 0 ? null : "s" + (x % 13);
                kept[i] = x % 7 != 0;
                all[i] = true;
            }
            final Integer[] tk = new Integer[probeRows];
            final Integer[] tv = new Integer[probeRows];
            final String[] ts = new String[probeRows];
            for (int i = 0; i < probeRows; i++) {
                final long x = i + 1;
                tk[i] = x % 29 == 0 ? null : (int) (x % 4);
                tv[i] = x % 31 == 0 ? null : (int) (x * 13 % 1_100);
                ts[i] = x % 23 == 0 ? null : "s" + (x % 17);
            }
            // u.v + 1 > t.v, where NULL + 1 is NULL and > fails on NULL
            final PairResidual plusOne = (b, p) -> uv[b] != null && tv[p] != null && uv[b] + 1 > tv[p];
            assertPairs("u.v + 1 > t.v", "true", "true", plusOne, uk, all, tk, null);
            // VARCHAR values, where NULL <> NULL fails and a value <> NULL holds
            final PairResidual differs = (b, p) -> !Objects.equals(us[b], ts[p]);
            assertPairs("u.s <> t.s", "true", "true", differs, uk, all, tk, null);
            // two comparisons, under filters of both inputs
            final PairResidual both = (b, p) -> !Objects.equals(uv[b], tv[p]) && us[b] != null && ts[p] != null && us[b].compareTo(ts[p]) < 0;
            final boolean[] probeKept = new boolean[probeRows];
            for (int i = 0; i < probeRows; i++) {
                probeKept[i] = (i + 1) % 3 != 0;
            }
            assertPairs("u.v <> t.v AND u.s < t.s", "u.kept", "t.id % 3 <> 0", both, uk, kept, tk, probeKept);
            // a residual that fails for most pairs, so most probe rows read every build row of their key
            final PairResidual rare = (b, p) -> uv[b] != null && tv[p] != null && uv[b] * 2 > tv[p] + 1_990;
            assertPairs("u.v * 2 > t.v + 1_990", "u.kept", "true", rare, uk, kept, tk, null);
        });
    }

    @Test
    public void testResidualResumesPairsAfterWaits() throws Exception {
        // a residual that waits evaluates one pair at a time and pauses at the first evaluation of some pairs: the probe
        // keeps the pair pending and evaluates it again when the wait is over, on four drivers and on one
        assertMemoryLeak(() -> {
            final int n = 300;
            execute("CREATE TABLE t AS (SELECT x id, x % 5 k, x v FROM long_sequence(300))");
            execute("CREATE TABLE u AS (SELECT x % 5 k, x v FROM long_sequence(300))");
            // the largest v of each key of u: 300 for 0, 296 for 1, 297 for 2, 298 for 3 and 299 for 4
            final StringSink semi = new StringSink();
            final StringSink anti = new StringSink();
            semi.put("id\n");
            anti.put("id\n");
            for (int id = 1; id <= n; id++) {
                final int k = id % 5;
                final int largest = k == 0 ? 300 : 295 + k;
                (largest > id + 250 ? semi : anti).put(id).put('\n');
            }
            final TestWorkerPool pool = new TestWorkerPool("semi-residual-wait", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (int workers : new int[]{4, 1}) {
                    try (SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, workers)) {
                        // the residual reads both inputs, so no input filters by test_latched_counter() before the join
                        final String subquery = "(SELECT * FROM u WHERE u.k = t.k AND CASE WHEN u.v > t.v + 250 THEN test_latched_counter() ELSE false END)";
                        final String plan = explain(compiler, context, "SELECT id FROM t WHERE EXISTS " + subquery);
                        TestUtils.assertContains(plan, "Hash Semi Join");
                        TestUtils.assertContains(plan, "filter: case(_xQdbA1.v > t.v + 250, test_latched_counter(), false)");
                        assertPausedPairs(compiler, context, "SELECT id FROM t WHERE EXISTS " + subquery + " ORDER BY id", semi.toString());
                        assertPausedPairs(compiler, context, "SELECT id FROM t WHERE NOT EXISTS " + subquery + " ORDER BY id", anti.toString());
                    }
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testSummaryOfAddedColumn() throws Exception {
        // the build reads v from rows written before the column existed, in the partition the column was added to and
        // in an earlier one, and from rows written after, for each type: those rows hold NULL, where NULL < x and
        // NULL > x fail and NULL <= NULL holds, and 0 in BYTE and SHORT, which hold no NULL
        assertMemoryLeak(() -> {
            for (String type : new String[]{"BYTE", "SHORT", "INT", "LONG", "DATE", "TIMESTAMP"}) {
                final boolean hasNull = !type.equals("BYTE") && !type.equals("SHORT");
                execute("DROP TABLE IF EXISTS t");
                execute("DROP TABLE IF EXISTS u");
                execute("CREATE TABLE t (id INT, k INT, v " + type + ")");
                execute("INSERT INTO t VALUES (1, 1, 5::" + type + "), (2, 1, NULL), (3, 2, 5::" + type + "), (4, 2, NULL), (5, 3, 0::" + type + "), "
                        + "(6, 3, NULL), (7, 4, 1::" + type + ")");
                execute("CREATE TABLE u (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO u VALUES (1, '2024-01-01T00:00:00'), (2, '2024-01-02T00:00:00'), (3, '2024-01-02T01:00:00')");
                execute("ALTER TABLE u ADD COLUMN v " + type);
                execute("INSERT INTO u (k, ts, v) VALUES (2, '2024-01-02T02:00:00', 3::" + type + "), (3, '2024-01-03T00:00:00', NULL), "
                        + "(4, '2024-01-03T01:00:00', 2::" + type + ")");
                // key 1 holds NULL alone, key 2 NULL and 3, key 3 NULL twice and key 4 holds 2; in BYTE and SHORT the
                // NULLs of both tables read 0
                final String[][] cases = hasNull ? new String[][]{
                        {"u.v < t.v", "id\n3\n"},
                        {"u.v <= t.v", "id\n2\n3\n4\n6\n"},
                        {"u.v > t.v", "id\n7\n"},
                        {"u.v <> t.v", "id\n1\n3\n4\n5\n7\n"},
                } : new String[][]{
                        {"u.v < t.v", "id\n1\n3\n"},
                        {"u.v <= t.v", "id\n1\n2\n3\n4\n5\n6\n"},
                        {"u.v > t.v", "id\n4\n7\n"},
                        {"u.v <> t.v", "id\n1\n3\n4\n7\n"},
                };
                for (String[] c : cases) {
                    final String sql = "SELECT id FROM t WHERE EXISTS (SELECT * FROM u WHERE u.k = t.k AND " + c[0] + ") ORDER BY id";
                    TestUtils.assertContains(explainPlan(sql), "decides the filter from ");
                    assertQuery(sql).noRandomAccess().returns(c[1]);
                }
            }
        });
    }

    @Test
    public void testSummaryAgainstModel() throws Exception {
        // a comparison of a build column with a probing column of one integer type, for each type, operator and order
        // of the operands, over keys of one value, of every value of the type, of NULL and the largest value, of no
        // value, and NULL keys, which match NULL keys
        assertMemoryLeak(() -> {
            final String[] types = {"BYTE", "SHORT", "INT", "LONG", "DATE", "TIMESTAMP", "TIMESTAMP_NS"};
            final long[][] domains = {
                    {Byte.MIN_VALUE, Byte.MIN_VALUE + 1, -1, 0, 1, Byte.MAX_VALUE - 1, Byte.MAX_VALUE},
                    {Short.MIN_VALUE, Short.MIN_VALUE + 1, -1, 0, 1, Short.MAX_VALUE - 1, Short.MAX_VALUE},
                    {Numbers.INT_NULL, Integer.MIN_VALUE + 1, -1, 0, 1, Integer.MAX_VALUE - 1, Integer.MAX_VALUE},
                    {Numbers.LONG_NULL, Long.MIN_VALUE + 1, -1, 0, 1, Long.MAX_VALUE - 1, Long.MAX_VALUE},
                    {Numbers.LONG_NULL, -86_400_000L, -1, 0, 1, 1_700_000_000_000L, 253_402_300_799_999L},
                    {Numbers.LONG_NULL, -86_400_000_000L, -1, 0, 1, 1_700_000_000_000_000L, 253_402_300_799_999_999L},
                    {Numbers.LONG_NULL, -86_400_000_000_000L, -1, 0, 1, 1_700_000_000_000_000_000L, Long.MAX_VALUE}
            };
            for (int i = 0; i < types.length; i++) {
                assertSummaries(types[i], domains[i], i >= 2, false);
                assertSummaries(types[i], domains[i], i >= 2, true);
            }
        });
    }

    private static String literal(String type, boolean hasNull, long value) {
        if (hasNull && value == (type.equals("INT") ? Numbers.INT_NULL : Numbers.LONG_NULL)) {
            return "NULL";
        }
        return "(" + value + ")::" + type;
    }

    /**
     * {@code left OP right} as QuestDB compares values of a type: a type that holds NULL compares as
     * {@link Numbers#lessThan} does, where {@code <>} reads NULL as a value, and BYTE and SHORT compare values.
     */
    private static boolean compare(String operator, String type, boolean hasNull, long left, long right) {
        final long nullValue = type.equals("INT") ? Numbers.INT_NULL : Numbers.LONG_NULL;
        final boolean isNull = hasNull && (left == nullValue || right == nullValue);
        return switch (operator) {
            case "<>" -> left != right;
            case "<" -> !isNull && left < right;
            case "<=" -> left == right || !isNull && left < right;
            case ">" -> !isNull && left > right;
            default -> left == right || !isNull && left > right;
        };
    }

    /**
     * Asserts that {@code sql} emits the ids {@code rows}, one a line, and then raises {@code error}, and that each LIMIT
     * the rows reach raises none.
     */
    private void assertFailsAfter(String sql, String rows, String error) throws Exception {
        for (int limit = 1, n = (int) rows.lines().count(); limit <= n; limit++) {
            final StringSink expected = new StringSink();
            expected.put("id\n");
            rows.lines().limit(limit).forEach(row -> expected.put(row).put('\n'));
            assertQuery(sql + " LIMIT " + limit).noRandomAccess().sizeMayVary().returns(expected);
        }
        final StringSink read = new StringSink();
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final Throwable e = Assert.assertThrows(Throwable.class, () -> {
                while (cursor.hasNext()) {
                    read.put(cursor.getRecord().getInt(0)).put('\n');
                }
            });
            TestUtils.assertContains(e.getMessage(), error);
        }
        TestUtils.assertEquals(rows, read);
    }

    /**
     * Asserts the rows of t that pass {@code probeFilter} and have, or have not, a row of u that passes
     * {@code buildFilter} with the same key and the residual {@code residual}, against {@code model}: build row
     * {@code b} pairs with probe row {@code p} when {@code buildKept[b]} and the keys match, NULL matching NULL, and
     * the model passes; probe row {@code p} counts when {@code probeKept} is null or {@code probeKept[p]}.
     */
    private void assertPairs(String residual, String buildFilter, String probeFilter, PairResidual model, Integer[] buildKeys,
                             boolean[] buildKept, Integer[] probeKeys, boolean[] probeKept) throws Exception {
        final StringSink semi = new StringSink();
        final StringSink anti = new StringSink();
        semi.put("id\n");
        anti.put("id\n");
        for (int p = 0; p < probeKeys.length; p++) {
            if (probeKept != null && !probeKept[p]) {
                continue;
            }
            boolean isMatched = false;
            for (int b = 0; b < buildKeys.length && !isMatched; b++) {
                isMatched = buildKept[b] && Objects.equals(buildKeys[b], probeKeys[p]) && model.passes(b, p);
            }
            (isMatched ? semi : anti).put(p + 1).put('\n');
        }
        final String subquery = "(SELECT * FROM u WHERE " + buildFilter + " AND u.k = t.k AND " + residual + ")";
        final String filter = "SELECT id FROM t WHERE " + probeFilter + " AND ";
        final String plan = explainPlan(filter + "EXISTS " + subquery);
        TestUtils.assertContains(plan, "Hash Semi Join");
        Assert.assertFalse(plan, plan.contains("decides the filter"));
        assertQuery(filter + "EXISTS " + subquery + " ORDER BY id").noRandomAccess().returns(semi.toString());
        assertQuery(filter + "NOT EXISTS " + subquery + " ORDER BY id").noRandomAccess().returns(anti.toString());
    }

    /**
     * Asserts the SEMI and ANTI rows of each comparison of {@code type} over the values of {@code domain}, against the
     * comparison of values. With {@code isFiltered}, a filter of each input drops every other row of its table, so its
     * batches map their rows, and a build that read a dropped one would find a value of key 3, which it has none of.
     */
    private void assertSummaries(String type, long[] domain, boolean hasNull, boolean isFiltered) throws Exception {
        execute("DROP TABLE IF EXISTS t");
        execute("DROP TABLE IF EXISTS u");
        execute("CREATE TABLE t (id INT, k INT, v " + type + ")");
        execute("CREATE TABLE u (id INT, k INT, v " + type + ")");
        // the probe rows: every key, a key no build row has and NULL, with every value
        final ArrayList<Integer> probeKeys = new ArrayList<>();
        final ArrayList<Long> probeValues = new ArrayList<>();
        final StringSink insert = new StringSink();
        insert.put("INSERT INTO t VALUES ");
        final Integer[] keys = {0, 1, 2, 3, null};
        int id = 0;
        for (Integer key : keys) {
            for (long value : domain) {
                insert.put(id > 0 ? ", " : "").put('(').put(++id).put(", ").put(key == null ? "NULL" : key.toString()).put(", ")
                        .put(literal(type, hasNull, value)).put(')');
                if (isFiltered) {
                    insert.put(", (0, 1, ").put(literal(type, hasNull, domain[id % domain.length])).put(')');
                }
                probeKeys.add(key);
                probeValues.add(value);
            }
        }
        execute(insert.toString());
        // the build rows: key 0 one value, key 1 every value, key 2 the smallest and the largest, NULL two values
        final ArrayList<Integer> buildKeys = new ArrayList<>();
        final ArrayList<Long> buildValues = new ArrayList<>();
        insert.clear();
        insert.put("INSERT INTO u VALUES ");
        final Integer[] rowKeys = {0, 1, 1, 1, 1, 1, 1, 1, 2, 2, null, null, 4};
        final long[] rowValues = {domain[2], domain[0], domain[1], domain[2], domain[3], domain[4], domain[5], domain[6], domain[0], domain[6],
                domain[2], domain[4], domain[5]};
        for (int i = 0; i < rowKeys.length; i++) {
            insert.put(i > 0 ? ", " : "").put('(').put(i + 1).put(", ").put(rowKeys[i] == null ? "NULL" : rowKeys[i].toString()).put(", ")
                    .put(literal(type, hasNull, rowValues[i])).put(')');
            if (isFiltered) {
                insert.put(", (0, 3, ").put(literal(type, hasNull, domain[i % domain.length])).put(')');
            }
            buildKeys.add(rowKeys[i]);
            buildValues.add(rowValues[i]);
        }
        execute(insert.toString());
        for (String operator : OPERATORS) {
            for (boolean isBuildFirst : new boolean[]{true, false}) {
                final String residual = isBuildFirst ? "u.v " + operator + " t.v" : "t.v " + operator + " u.v";
                final StringSink semi = new StringSink();
                final StringSink anti = new StringSink();
                semi.put("id\n");
                anti.put("id\n");
                for (int p = 0; p < probeKeys.size(); p++) {
                    boolean isMatched = false;
                    for (int b = 0; b < buildKeys.size() && !isMatched; b++) {
                        isMatched = Objects.equals(buildKeys.get(b), probeKeys.get(p)) && (isBuildFirst
                                ? compare(operator, type, hasNull, buildValues.get(b), probeValues.get(p))
                                : compare(operator, type, hasNull, probeValues.get(p), buildValues.get(b)));
                    }
                    (isMatched ? semi : anti).put(p + 1).put('\n');
                }
                final String subquery = "(SELECT * FROM u WHERE " + (isFiltered ? "u.id > 0 AND " : "") + "u.k = t.k AND " + residual + ")";
                final String filter = "SELECT id FROM t WHERE " + (isFiltered ? "t.id > 0 AND " : "");
                final String plan = explainPlan(filter + "EXISTS " + subquery);
                TestUtils.assertContains(plan, "operation 1 decides the filter from ");
                TestUtils.assertContains(plan, " _xQdbA1.v per key");
                assertQuery(filter + "EXISTS " + subquery + " ORDER BY id").noRandomAccess().returns(semi.toString());
                assertQuery(filter + "NOT EXISTS " + subquery + " ORDER BY id").noRandomAccess().returns(anti.toString());
            }
        }
    }

    /**
     * Polls the batch result of {@code sql} under a task-wait sink, where {@code test_latched_counter()} pauses on a
     * wait at the first evaluation of each pair whose LONG columns 0 and 1 give a number divisible by 7, and asserts
     * that it returns {@code expected} after some waits. The waits become ready when a poll returns.
     */
    private static void assertPausedPairs(SqlCompiler compiler, SqlExecutionContextImpl context, String sql, String expected) throws Exception {
        final LongHashSet paused = new LongHashSet();
        final ConcurrentLinkedQueue<Runnable> wakes = new ConcurrentLinkedQueue<>();
        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
            @Override
            public boolean canReadAhead() {
                return true;
            }

            @Override
            public boolean onGet(Record rec, int count) {
                final long pair = rec.getLong(0) * 1_000 + rec.getLong(1);
                final TaskWait.Sink sink = TaskWait.current();
                if (pair % 7 == 0 && sink != null) {
                    // drivers evaluate the function on several workers
                    synchronized (paused) {
                        if (!paused.add(pair)) {
                            return true;
                        }
                    }
                    sink.accept(new TaskWait() {
                        @Override
                        public void arm(Runnable wake) {
                            wakes.add(wake);
                        }

                        @Override
                        public void close() {
                        }

                        @Override
                        public int getReason() {
                            return FiberWaitCoordinator.REASON_PROGRESS;
                        }
                    });
                    throw QueryPendingException.INSTANCE;
                }
                return true;
            }
        });
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        final TaskWait.Sink previous = TaskWait.enter(wait -> {
        });
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory(); RecordCursor cursor = factory.getCursor(context)) {
            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
            final RecordMetadata metadata = factory.getMetadata();
            final StringSink actual = new StringSink();
            CursorPrinter.println(metadata, actual);
            ResultBatch.Status status;
            while ((status = result.poll()) != ResultBatch.Status.END) {
                if (status == ResultBatch.Status.FAILED) {
                    throw result.getFailure();
                }
                for (Runnable wake; (wake = wakes.poll()) != null; ) {
                    wake.run();
                }
                while (result.remaining() > 0) {
                    CursorPrinter.println(result.nextRow(), metadata, actual);
                }
            }
            TestUtils.assertEquals(sql, expected, actual);
            synchronized (paused) {
                Assert.assertTrue(sql, paused.size() > 0);
            }
        } finally {
            TaskWait.enter(previous);
            TestLatchedCounterFunctionFactory.reset(null);
            context.setQueryEngine(previousEngine);
        }
    }

    private static String explain(SqlCompiler compiler, SqlExecutionContextImpl context, String sql) throws Exception {
        final StringSink plan = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
        } finally {
            context.setQueryEngine(previousEngine);
        }
        return plan.toString();
    }

    private String explainPlan(String sql) throws Exception {
        final StringSink plan = new StringSink();
        printSql("EXPLAIN " + sql, plan);
        return plan.toString();
    }

    @FunctionalInterface
    private interface PairResidual {
        boolean passes(int buildRow, int probeRow);
    }
}
