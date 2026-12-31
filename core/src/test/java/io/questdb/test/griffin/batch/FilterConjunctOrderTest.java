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

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Filters of the batch engine that swap their conjuncts while they run: whatever the order they are written in, a query
 * returns the mathematically expected rows, or the expected error.
 */
public class FilterConjunctOrderTest extends AbstractCairoTest {
    private static final String ERROR = "error: ";
    // enough batches for each pair of neighbours to change places
    private static final int ROWS = 200_000;
    private static final String TABLE = """
            CREATE TABLE t AS (
                SELECT
                    x,
                    CASE WHEN x % 11 = 0 THEN NULL ELSE (x % 97)::INT END i,
                    CASE WHEN x % 13 = 0 THEN NULL ELSE x * 31 END l,
                    CASE WHEN x % 17 = 0 THEN NULL ELSE (x % 1000) / 1000.0 END d,
                    CASE WHEN x % 19 = 0 THEN NULL ELSE 'text ' || (x * 7919 % 100_003) END s,
                    CASE WHEN x > 100_000 THEN 'bad' ELSE (x % 10)::STRING END bad,
                    timestamp_sequence('1970-01-01', 1_000_000) ts
                FROM long_sequence(200_000)
            ) TIMESTAMP(ts) PARTITION BY DAY
            """;

    @Test
    public void testEveryOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute(TABLE);
            final ObjList<String> orders = orders("s LIKE '%7%'", "i > 40", "l % 5 <> 2", "d < 0.7 OR d IS NULL");
            final String expected = expectedCountAndSum(ROWS, true, true, true, true, false, null);
            for (int i = 0, n = orders.size(); i < n; i++) {
                TestUtils.assertEquals(orders.getQuick(i), expected, printBatch(sql(orders.getQuick(i))));
            }
            // the rows and not only what they add up to
            TestUtils.assertEquals(
                    expectedSelectedRows(false, Integer.MAX_VALUE),
                    printBatch("SELECT x, s FROM t WHERE s LIKE '%7%' AND l % 5 <> 2 AND i = 1")
            );
            TestUtils.assertEquals(
                    expectedSelectedRows(true, 100),
                    printBatch("SELECT x, s FROM t WHERE s LIKE '%7%' AND l % 5 <> 2 AND i = 1 ORDER BY ts DESC LIMIT 100")
            );
        });
    }

    /**
     * A cast that fails for the rows past the middle, which it reaches when no guard precedes it.
     */
    @Test
    public void testFailingConjunct() throws Exception {
        assertMemoryLeak(() -> {
            execute(TABLE);
            final String guard = "x <= " + ROWS / 2;
            final String cast = "bad::DECIMAL(4, 2) >= 0m";
            final ObjList<String> orders = orders(guard, cast, "s LIKE '%7%'", "l % 5 <> 2");
            final String expected = expectedCountAndSum(ROWS, true, false, true, false, true, null);
            for (int i = 0, n = orders.size(); i < n; i++) {
                final String order = orders.getQuick(i);
                final String actual = printBatch(sql(order));
                if (order.indexOf(guard) < order.indexOf(cast)) {
                    TestUtils.assertEquals(order, expected, actual);
                } else {
                    TestUtils.assertEquals(order, ERROR + "inconvertible value: `bad` [STRING -> DECIMAL(4,2)]\n", actual);
                }
            }
        });
    }

    @Test
    public void testMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute(TABLE);
            final String sql = sql("s LIKE '%7%' AND l % 5 <> 2 AND i > 40");
            final String expected = expectedCountAndSum(ROWS, true, true, true, false, false, null);
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            int failures = 0;
            int successes = 0;
            try {
                for (long limit = 1L << 10; limit <= 1L << 25; limit *= 2) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    try (SqlExecutionContext context = TestUtils.createSqlExecutionCtx(engine)) {
                        context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                        final String actual = print(engine, context, sql);
                        if (actual.contains(ERROR)) {
                            TestUtils.assertContains(actual, "memory limit exceeded");
                            failures++;
                        } else {
                            TestUtils.assertEquals(expected, actual);
                            successes++;
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
            Assert.assertTrue(failures + " failures", failures > 0);
            Assert.assertTrue(successes + " successes", successes > 0);
        });
    }

    @Test
    public void testParallel() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 20_000);
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("conjunct-order", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, _, context) -> {
                    engine.execute(TABLE, context);
                    context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    final ObjList<String> orders = orders("s LIKE '%7%'", "i > 40", "l % 5 <> 2");
                    final String expected = expectedCountAndSum(ROWS, true, true, true, false, false, null);
                    for (int i = 0, n = orders.size(); i < n; i++) {
                        final String order = orders.getQuick(i);
                        TestUtils.assertEquals(order, expected, print(engine, context, sql(order)));
                    }
                },
                configuration,
                LOG
        ));
    }

    /**
     * A random conjunct draws for the rows that the conjuncts written before it keep, so its rows tell its place.
     */
    @Test
    public void testRandomConjunct() throws Exception {
        assertMemoryLeak(() -> {
            execute(TABLE);
            final ObjList<String> orders = orders("rnd_int(0, 9, 0) < 5", "s LIKE '%7%'", "l % 5 <> 2", "i > 40");
            for (int i = 0, n = orders.size(); i < n; i++) {
                final String order = orders.getQuick(i);
                TestUtils.assertEquals(order, expectedOrderCountAndSum(ROWS, order), printBatch(sql(order)));
            }
        });
    }

    /**
     * Drivers evaluate the conjuncts written before a random one, which draws on one driver in the order of the rows.
     */
    @Test
    public void testRandomConjunctFollowsThoseOfDrivers() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 20_000);
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("random-conjunct", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, _, context) -> {
                    engine.execute(TABLE, context);
                    engine.execute("CREATE TABLE u AS (SELECT x, x % 7 w FROM long_sequence(150_000))", context);
                    context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    final String random = "rnd_int(0, 9, 0) < 5";
                    // the filter that drivers evaluate, null for none, and the one that one driver does, then the query
                    final String[][] cases = {
                            {"i > 40 AND l % 5 != 2", random, "SELECT x, s FROM t WHERE i > 40 AND l % 5 <> 2 AND " + random},
                            {"i > 40", random + " AND l % 5 != 2", "SELECT x, s FROM t WHERE i > 40 AND " + random + " AND l % 5 <> 2"},
                            {null, random + " AND i > 40", "SELECT x, s FROM t WHERE " + random + " AND i > 40"},
                            // the filter over a join, which reads both its inputs
                            {"t.i + u.w > 90", random, "SELECT t.x, u.w FROM t JOIN u ON t.x = u.x WHERE t.i + u.w > 90 AND " + random},
                            // the filter over groups that drivers put out, in the order of the sort or in none: then every value passes
                            {"s > 100000000", random, "SELECT * FROM (SELECT i, sum(x) s FROM t GROUP BY i ORDER BY i) WHERE s > 100_000_000 AND " + random},
                            {"s > 100000000", "rnd_int(0, 9, 0) < 10",
                                    "SELECT * FROM (SELECT * FROM (SELECT i, sum(x) s FROM t GROUP BY i) WHERE s > 100_000_000 AND rnd_int(0, 9, 0) < 10) ORDER BY i"},
                    };
                    for (int idx = 0; idx < cases.length; idx++) {
                        final String[] test = cases[idx];
                        final String plan = print(engine, context, "EXPLAIN " + test[2]);
                        TestUtils.assertContains(plan, " - filter: " + test[1] + '\n');
                        if (test[0] != null) {
                            TestUtils.assertContains(plan, "filter: " + test[0] + '\n');
                        }
                        Assert.assertEquals(plan, test[0] != null, plan.lines().filter(line -> line.contains(" - filter: ")).count() == 2);
                        final String expected = expectedDriverRandomCase(idx);
                        TestUtils.assertEquals(test[2], expected, print(engine, context, test[2]));
                    }
                },
                configuration,
                LOG
        ));
    }

    /**
     * Two random calls draw row by row from one sequence, so the rows tell which rows drew, and in which order.
     */
    @Test
    public void testRandomConjunctsShareTheirSequence() throws Exception {
        assertMemoryLeak(() -> {
            execute(TABLE.replace("long_sequence(200_000)", "long_sequence(10_000)"));
            for (String random : new String[]{
                    // every row draws both numbers when nothing precedes them
                    "rnd_int(0, 9, 0) + rnd_int(0, 9, 0) < 9",
                    // the second draws for the rows that the first keeps
                    "rnd_int(0, 9, 0) < 7 AND rnd_int(0, 9, 0) > 1"
            }) {
                final ObjList<String> orders = orders(random, "s LIKE '%7%'", "l % 5 <> 2", "i > 40");
                for (int i = 0, n = orders.size(); i < n; i++) {
                    final String order = orders.getQuick(i);
                    TestUtils.assertEquals(order, expectedOrderCountAndSum(10_000, order), printBatch(sql(order)));
                }
            }
        });
    }

    private static void addOrders(String order, ObjList<String> conjuncts, ObjList<String> orders) {
        if (conjuncts.size() == 0) {
            orders.add(order);
        }
        for (int i = 0, n = conjuncts.size(); i < n; i++) {
            final ObjList<String> rest = new ObjList<>(conjuncts);
            rest.remove(i);
            addOrders(order.isEmpty() ? "(" + conjuncts.getQuick(i) + ")" : order + " AND (" + conjuncts.getQuick(i) + ")", rest, orders);
        }
    }

    private static String expectedCountAndSum(
            int rows,
            boolean checkS,
            boolean checkI,
            boolean checkL,
            boolean checkD,
            boolean checkHalf,
            String randomExpr
    ) {
        long count = 0;
        long sum = 0;
        final Rnd rnd = randomExpr != null ? new Rnd(11, 13) : null;
        for (long x = 1; x <= rows; x++) {
            if (checkHalf && x > rows / 2) {
                continue;
            }
            if (checkI && !matchesI(x)) {
                continue;
            }
            if (checkL && !matchesL(x)) {
                continue;
            }
            if (checkD && !matchesD(x)) {
                continue;
            }
            if (checkS && !matchesS(x)) {
                continue;
            }
            if (rnd != null && !evalRandom(randomExpr, rnd)) {
                continue;
            }
            count++;
            sum += x;
        }
        return count + "\t" + sum + "\n";
    }

    private static String expectedDriverRandomCase(int idx) {
        final StringSink sink = new StringSink();
        final Rnd rnd = new Rnd(11, 13);
        switch (idx) {
            case 0 -> {
                for (long x = 1; x <= ROWS; x++) {
                    if (matchesI(x) && matchesL(x) && nextRndInt0To9(rnd) < 5) {
                        appendRowXS(sink, x);
                    }
                }
            }
            case 1 -> {
                for (long x = 1; x <= ROWS; x++) {
                    if (matchesI(x) && nextRndInt0To9(rnd) < 5 && matchesL(x)) {
                        appendRowXS(sink, x);
                    }
                }
            }
            case 2 -> {
                for (long x = 1; x <= ROWS; x++) {
                    if (nextRndInt0To9(rnd) < 5 && matchesI(x)) {
                        appendRowXS(sink, x);
                    }
                }
            }
            case 3 -> {
                for (long x = 1; x <= 150_000; x++) {
                    if (x % 11 != 0) {
                        final long w = x % 7;
                        if ((x % 97) + w > 90 && nextRndInt0To9(rnd) < 5) {
                            sink.put(x).put('\t').put(w).put('\n');
                        }
                    }
                }
            }
            case 4, 5 -> {
                final long[] sums = new long[97];
                long nullSum = 0;
                for (long x = 1; x <= ROWS; x++) {
                    if (x % 11 == 0) {
                        nullSum += x;
                    } else {
                        sums[(int) (x % 97)] += x;
                    }
                }
                if (nullSum > 100_000_000L && (idx == 5 || nextRndInt0To9(rnd) < 5)) {
                    sink.put("null\t").put(nullSum).put('\n');
                }
                for (int k = 0; k < 97; k++) {
                    if (sums[k] > 100_000_000L && (idx == 5 || nextRndInt0To9(rnd) < 5)) {
                        sink.put(k).put('\t').put(sums[k]).put('\n');
                    }
                }
            }
            default -> throw new AssertionError(idx);
        }
        return sink.toString();
    }

    private static String expectedOrderCountAndSum(int rows, String order) {
        final String[] parts = order.split("\\) AND \\(");
        for (int i = 0; i < parts.length; i++) {
            String p = parts[i].trim();
            if (p.startsWith("(")) {
                p = p.substring(1);
            }
            if (p.endsWith(")")) {
                p = p.substring(0, p.length() - 1);
            }
            parts[i] = p;
        }
        long count = 0;
        long sum = 0;
        final Rnd rnd = new Rnd(11, 13);
        rowLoop:
        for (long x = 1; x <= rows; x++) {
            for (String p : parts) {
                final boolean pass = switch (p) {
                    case "s LIKE '%7%'" -> matchesS(x);
                    case "l % 5 <> 2" -> matchesL(x);
                    case "i > 40" -> matchesI(x);
                    default -> evalRandom(p, rnd);
                };
                if (!pass) {
                    continue rowLoop;
                }
            }
            count++;
            sum += x;
        }
        return count + "\t" + sum + "\n";
    }

    private static String expectedSelectedRows(boolean desc, int limit) {
        final StringSink sink = new StringSink();
        int emitted = 0;
        final long start = desc ? ROWS : 1;
        final long end = desc ? 0 : ROWS + 1;
        final long step = desc ? -1 : 1;
        for (long x = start; x != end && emitted < limit; x += step) {
            if (x % 11 != 0 && (x % 97) == 1 && matchesL(x) && matchesS(x)) {
                appendRowXS(sink, x);
                emitted++;
            }
        }
        return sink.toString();
    }

    private static void appendRowXS(StringSink sink, long x) {
        sink.put(x).put('\t');
        if (x % 19 != 0) {
            sink.put("text ").put((x * 7919) % 100_003);
        }
        sink.put('\n');
    }

    private static boolean evalRandom(String expr, Rnd rnd) {
        return switch (expr) {
            case "rnd_int(0, 9, 0) < 5" -> nextRndInt0To9(rnd) < 5;
            case "rnd_int(0, 9, 0) + rnd_int(0, 9, 0) < 9" -> nextRndInt0To9(rnd) + nextRndInt0To9(rnd) < 9;
            case "rnd_int(0, 9, 0) < 7 AND rnd_int(0, 9, 0) > 1" -> nextRndInt0To9(rnd) < 7 && nextRndInt0To9(rnd) > 1;
            default -> throw new AssertionError(expr);
        };
    }

    private static boolean matchesD(long x) {
        return x % 17 == 0 || ((x % 1000) / 1000.0) < 0.7;
    }

    private static boolean matchesI(long x) {
        return x % 11 != 0 && (x % 97) > 40;
    }

    private static boolean matchesL(long x) {
        return x % 13 == 0 || ((x * 31) % 5) != 2;
    }

    private static boolean matchesS(long x) {
        if (x % 19 == 0) {
            return false;
        }
        long v = (x * 7919) % 100_003;
        while (v > 0) {
            if (v % 10 == 7) {
                return true;
            }
            v /= 10;
        }
        return false;
    }

    private static int nextRndInt0To9(Rnd rnd) {
        rnd.nextInt(); // nanRate = 0 + 1 -> never NULL, still advances PRNG
        return rnd.nextPositiveInt() % 10;
    }

    /**
     * The conjunctions of {@code conjuncts} in every order.
     */
    private static ObjList<String> orders(String... conjuncts) {
        final ObjList<String> orders = new ObjList<>();
        addOrders("", new ObjList<>(conjuncts), orders);
        return orders;
    }

    private static String print(String sql) throws Exception {
        return print(engine, sqlExecutionContext, sql);
    }

    /**
     * The rows of {@code sql} and the error that ends them, if any.
     */
    private static String print(CairoEngine engine, SqlExecutionContext context, String sql) throws Exception {
        final StringSink sink = new StringSink();
        final QueryEngine previous = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = engine.select(sql, context)) {
            context.setRandom(new Rnd(11, 13));
            try (RecordCursor cursor = factory.getCursor(context)) {
                while (cursor.hasNext()) {
                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
                }
            }
        } catch (CairoException | ImplicitCastException e) {
            sink.put(ERROR).put(((FlyweightMessageContainer) e).getFlyweightMessage()).put('\n');
        } finally {
            context.setQueryEngine(previous);
        }
        return sink.toString();
    }

    /**
     * The rows of the batch engine without compiled filters, which would take a conjunction as a whole.
     */
    private static String printBatch(String sql) throws Exception {
        final int jitMode = sqlExecutionContext.getJitMode();
        sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
        try {
            return print(sql);
        } finally {
            sqlExecutionContext.setJitMode(jitMode);
        }
    }

    private static String sql(String filter) {
        return "SELECT count() n, sum(x) s FROM t WHERE " + filter;
    }
}
