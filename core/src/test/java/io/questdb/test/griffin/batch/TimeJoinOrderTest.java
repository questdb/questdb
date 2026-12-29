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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * The joins by time over inputs in any order: a table, its rows in descending order, and the same rows shuffled or in two
 * runs, whose time a TIMESTAMP clause names. Each has the rows of the LEGACY engine over the tables, and sorts an input
 * only where it reads it as time goes on.
 */
public class TimeJoinOrderTest extends AbstractCairoTest {
    // each join of the inputs $m and $s, whose rows the first columns tell apart, and the columns to sort these by
    private static final String[][] JOINS = {
            {"SELECT m.id, s.id sid FROM $m m ASOF JOIN $s s", "id"},
            {"SELECT m.id, s.id sid FROM $m m ASOF JOIN $s s ON (k)", "id"},
            {"SELECT m.id, s.id sid FROM $m m ASOF JOIN $s s ON (k) TOLERANCE 20s", "id"},
            {"SELECT m.id, s.id sid FROM $m m LT JOIN $s s ON (g)", "id"},
            {"SELECT m.id, s.id sid, r.id rid FROM $m m ASOF JOIN $s s ON (k) LT JOIN $s r", "id"},
            {"SELECT m.id, s.id sid FROM $m m SPLICE JOIN $s s", "id, sid"},
            {"SELECT m.id, s.id sid FROM $m m SPLICE JOIN $s s ON (g)", "id, sid"},
            {"SELECT m.id, h.offset, s.id sid FROM $m m HORIZON JOIN $s s ON (g) LIST (-30s, 0s, 10s) AS h", "id, offset"},
            {"SELECT h.offset, count() c, sum(s.id) FROM $m m HORIZON JOIN $s s RANGE FROM -5s TO 5s STEP 1s AS h", "offset"},
            {"SELECT m.id, count(s.id) c, sum(s.id) t FROM $m m WINDOW JOIN $s s ON (g) RANGE BETWEEN 30 SECONDS PRECEDING AND 2 SECONDS FOLLOWING EXCLUDE PREVAILING", "id"},
            {"SELECT m.id, max(s.id) t, first(s.id) f FROM $m m WINDOW JOIN $s s RANGE BETWEEN 10 SECONDS PRECEDING AND 10 SECONDS PRECEDING INCLUDE PREVAILING", "id"},
    };
    private static final String[] SOURCES = {
            "$t",
            "(SELECT * FROM $t ORDER BY ts DESC)",
            "((SELECT * FROM $t_shuffled) TIMESTAMP(ts))",
            "((SELECT * FROM $t WHERE id % 3 > 0 UNION ALL SELECT * FROM $t WHERE id % 3 = 0) TIMESTAMP(ts))"
    };

    @Test
    public void testCollectsNoRowAfterTheLastMatchOnFourWorkers() throws Exception {
        testCollectsNoRowAfterTheLastMatch(4);
    }

    @Test
    public void testCollectsNoRowAfterTheLastMatchOnOneWorker() throws Exception {
        testCollectsNoRowAfterTheLastMatch(1);
    }

    @Test
    public void testCollectsNoRowAfterTheLastMatchUnderLimitedMemoryOnFourWorkers() throws Exception {
        testCollectsNoRowAfterTheLastMatchUnderLimitedMemory(4);
    }

    @Test
    public void testCollectsNoRowAfterTheLastMatchUnderLimitedMemoryOnOneWorker() throws Exception {
        testCollectsNoRowAfterTheLastMatchUnderLimitedMemory(1);
    }

    @Test
    public void testMissingTimestamp() throws Exception {
        runOnWorkers(4, (compiler, context) -> {
            for (String join : new String[]{"ASOF JOIN", "LT JOIN", "SPLICE JOIN"}) {
                assertFails(compiler, context, "SELECT * FROM m_shuffled m " + join + " s", 27, "left side");
                assertFails(compiler, context, "SELECT * FROM m " + join + " s_shuffled s", 16, "right side");
            }
        });
    }

    @Test
    public void testMergesRowsThatOneDriverPutsOut() throws Exception {
        runOnWorkers(4, (compiler, context) -> {
            for (String join : new String[]{"ASOF JOIN $s s", "ASOF JOIN $s s ON (k) TOLERANCE 20s", "LT JOIN $s s ON (g)"}) {
                for (String left : new String[]{
                        "(m LIMIT 3)",
                        "(m LIMIT 100, 2_500)",
                        "(m WHERE id < 0 LIMIT 5)",
                        // drivers compute the last column
                        "(SELECT *, upper(rpad(g || k, 20, 'x')) FROM (m LIMIT 2_500))"
                }) {
                    final String sql = "SELECT m.id, s.id sid FROM " + left + " m " + join;
                    final String expected = rows(compiler, context, QueryEngine.LEGACY, sql.replace("$s", "s"), "id");
                    // a deterministic non-fallible computed projection over a table scan uses Frame Lookup
                    final String projected = sql.replace("$s", "(SELECT ts, k, g, id + 0 id FROM s)");
                    TestUtils.assertEquals(projected, expected, rows(compiler, context, QueryEngine.BATCH, projected, "id"));
                    assertPlan(compiler, context, projected, " Join Frame Lookup", "Ordered Build");
                    // a single-stream ordered LIMIT right sweeps without materializing an Ordered Build
                    final String limitRight = sql.replace("$s", "(SELECT * FROM s LIMIT 6_000)");
                    TestUtils.assertEquals(limitRight, expected, rows(compiler, context, QueryEngine.BATCH, limitRight, "id"));
                    assertPlan(compiler, context, limitRight, " Join Sweep", "Ordered Build");
                    // a parallel in-order non-table right sweeps for brief left LIMITs and builds in parallel for non-brief lefts
                    final boolean isBriefLeft = left.equals("(m LIMIT 3)") || left.equals("(m WHERE id < 0 LIMIT 5)");
                    final String nonTable = sql.replace("$s", "((SELECT * FROM s WHERE id % 2 = 0 UNION ALL SELECT * FROM s WHERE id % 2 = 1 ORDER BY ts) TIMESTAMP(ts))");
                    TestUtils.assertEquals(nonTable, expected, rows(compiler, context, QueryEngine.BATCH, nonTable, "id"));
                    if (isBriefLeft) {
                        assertPlan(compiler, context, nonTable, " Join Sweep", "Ordered Build");
                    } else {
                        assertPlan(compiler, context, nonTable, "Ordered Build", " Join Sweep");
                    }
                    // it needs both sides in time order, and a table is searched
                    final String sorted = sql.replace("$s", "((SELECT * FROM s_shuffled) TIMESTAMP(ts))");
                    TestUtils.assertEquals(sorted, expected, rows(compiler, context, QueryEngine.BATCH, sorted, "id"));
                    assertPlan(compiler, context, sorted, "Ordered Build", " Join Sweep");
                    assertPlan(compiler, context, sql.replace("$s", "s"), " Join Frame Lookup", " Join Sweep");
                }
            }
            // a step after one that the drivers of a scan run is theirs, too: computed table projection uses Frame Lookup,
            // a single-stream LIMIT right sweeps, and a parallel non-table right uses Ordered Build
            assertPlan(compiler, context, "SELECT m.id, s.id sid, r.id rid FROM m ASOF JOIN s ASOF JOIN (SELECT ts, id + 0 id FROM s) r", " Join Frame Lookup", "Ordered Build");
            assertPlan(compiler, context, "SELECT m.id, s.id sid, r.id rid FROM m ASOF JOIN s ASOF JOIN (SELECT * FROM s LIMIT 6_000) r", " Join Sweep", "Ordered Build");
            assertPlan(compiler, context, "SELECT m.id, s.id sid, r.id rid FROM m ASOF JOIN s ASOF JOIN ((SELECT * FROM s WHERE id % 2 = 0 UNION ALL SELECT * FROM s WHERE id % 2 = 1 ORDER BY ts) TIMESTAMP(ts)) r", "Ordered Build", " Join Sweep");
        });
    }

    @Test
    public void testOneDriver() throws Exception {
        testInputsInAnyOrder(1);
    }

    @Test
    public void testReadsTheRowsOfDriversInOrder() throws Exception {
        runOnWorkers(4, (compiler, context) -> {
            for (String joins : new String[]{
                    "m ASOF JOIN s SPLICE JOIN s q",
                    "m ASOF JOIN (SELECT ts, k, id + 0 id FROM s) s ON (k) SPLICE JOIN s q ON (k)",
                    "m JOIN (SELECT k, max(id) id FROM s) s ON (k) SPLICE JOIN s q"
            }) {
                // nothing above the joins reads an order
                final String sql = "SELECT count() c, sum(m.id * s.id) a, sum(m.id * q.id) b FROM " + joins;
                TestUtils.assertEquals(joins, rows(compiler, context, QueryEngine.LEGACY, sql, "c"), rows(compiler, context, QueryEngine.BATCH, sql, "c"));
            }
        });
    }

    @Test
    public void testSortsOnlyWhatIsReadInTimeOrder() throws Exception {
        runOnWorkers(4, (compiler, context) -> {
            for (String[] join : JOINS) {
                final boolean isSplice = join[0].contains("SPLICE");
                final boolean isHorizon = join[0].contains("HORIZON");
                final boolean isWindow = join[0].contains("WINDOW");
                final boolean isAggregated = join[0].startsWith("SELECT h.offset");
                for (int m = 0; m < SOURCES.length; m++) {
                    for (int s = 0; s < SOURCES.length; s++) {
                        final String sql = join(join[0], m, s);
                        final StringSink plan = new StringSink();
                        context.setQueryEngine(QueryEngine.BATCH);
                        TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                        final int slaves = join[0].split("\\$s").length - 1;
                        // a join looks its left rows up in a table as time goes on, and in a build of any other rows in any
                        // order; both sides of a SPLICE advance together. The scan of a table delivers either order.
                        // Under an aggregate nobody sees the sort of a slave, which then is the table as well.
                        final boolean isLeftOrdered = isSplice || s == 0 && !isWindow || s == 1 && isAggregated;
                        final int left = m > 1 && isLeftOrdered ? 1 : 0;
                        // the sort that a query asks for under a build stays, unless an aggregate makes the order of the
                        // rows irrelevant, or the scan under a HORIZON or WINDOW JOIN delivers it
                        final int right = s > 1 && isSplice || s == 1 && !isSplice && !isHorizon && !isWindow && !isAggregated ? slaves : 0;
                        // the branches of a UNION ALL that are in time order merge instead of a sort
                        final int sorts = countOf(plan.toString(), "Sort ") - countOf(plan.toString(), "Partial Sort ") + countOf(plan.toString(), "Merge Union All");
                        Assert.assertEquals(sql + '\n' + plan, left + right, sorts);
                    }
                }
            }
        });
    }

    @Test
    public void testWorkers() throws Exception {
        testInputsInAnyOrder(4);
    }

    private static void assertFails(SqlCompiler compiler, SqlExecutionContext context, String sql, int position, String side) {
        for (QueryEngine engine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
            context.setQueryEngine(engine);
            try {
                compiler.compile(sql, context).getRecordCursorFactory().close();
                Assert.fail(sql);
            } catch (SqlException e) {
                Assert.assertEquals(sql, position, e.getPosition());
                TestUtils.assertEquals(sql, side + " of time series join has no timestamp"
                        + (engine == QueryEngine.BATCH ? ", name one with TIMESTAMP(column)" : ""), e.getFlyweightMessage());
            }
        }
    }

    private static void assertPlan(SqlCompiler compiler, SqlExecutionContext context, String sql, String part, String missing) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink plan = new StringSink();
        TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
        TestUtils.assertContains(plan, part);
        TestUtils.assertNotContains(plan, missing);
    }

    private static int countOf(String text, String part) {
        int count = 0;
        for (int i = text.indexOf(part); i >= 0; i = text.indexOf(part, i + 1)) {
            count++;
        }
        return count;
    }

    private static String join(String join, int master, int slave) {
        return join.replace("$m", SOURCES[master].replace("$t", "m")).replace("$s", SOURCES[slave].replace("$t", "s"));
    }

    private static String rows(SqlCompiler compiler, SqlExecutionContext context, QueryEngine engine, String sql, String columns) throws SqlException {
        context.setQueryEngine(engine);
        final StringSink sink = new StringSink();
        TestUtils.printSql(compiler, context, "SELECT * FROM (" + sql + ") ORDER BY " + columns, sink);
        return sink.toString();
    }

    private void runOnWorkers(int workers, Check check) throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(workers, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            // no two rows of a table have one time, so each match is one row
            engine.execute("CREATE TABLE m AS (SELECT x id, (x % 7)::INT k, ('g' || x % 5)::SYMBOL g, (x * 3_000_000)::TIMESTAMP ts "
                    + "FROM long_sequence(4_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE s AS (SELECT x id, (x % 11)::INT k, ('g' || x % 6)::SYMBOL g, (x * 2_000_000 + 1_000)::TIMESTAMP ts "
                    + "FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE m_shuffled AS (SELECT * FROM m ORDER BY id * 7_919 % 4_001)", context);
            engine.execute("CREATE TABLE s_shuffled AS (SELECT * FROM s ORDER BY id * 7_919 % 6_007)", context);
            check.run(compiler, context);
        }, configuration, LOG));
    }

    private void testCollectsNoRowAfterTheLastMatch(int workers) throws Exception {
        runOnWorkers(workers, (compiler, context) -> {
            final CairoEngine engine = context.getCairoEngine();
            // a batch of right rows ends with the time of the last left row, which the next batch goes on with
            engine.execute("CREATE TABLE l AS (SELECT x id, (x * 1_024)::TIMESTAMP ts FROM long_sequence(4)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE r AS (SELECT x id, least(x, 4_096)::TIMESTAMP ts FROM long_sequence(4_100)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO r SELECT 4_100 + x, (4_096 + x)::TIMESTAMP FROM long_sequence(10_000)", context);
            engine.execute("CREATE TABLE ln AS (SELECT id, ts::TIMESTAMP_NS ts FROM l) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE rn AS (SELECT id, ts::TIMESTAMP_NS ts FROM r) TIMESTAMP(ts) PARTITION BY DAY", context);
            for (String left : new String[]{"l", "ln", "(l WHERE ts <= 3_072)", "(l WHERE ts > 5_000)"}) {
                for (String right : new String[]{"r", "rn"}) {
                    for (String join : new String[]{
                            "SELECT l.id, r.id rid FROM $l l ASOF JOIN $r r",
                            "SELECT l.id, r.id rid FROM $l l LT JOIN $r r",
                            "SELECT l.id, r.id rid, q.id qid FROM $l l ASOF JOIN $r r LT JOIN $r q",
                            "SELECT l.id, h.offset, r.id rid FROM $l l HORIZON JOIN $r r LIST (-1024U, -1U, 0s, 5U, 3000U) AS h",
                            "SELECT l.id, h.offset, r.id rid FROM $l l HORIZON JOIN $r r LIST (-1024U, -512U) AS h",
                            "SELECT l.id, max(r.id) rid, count() c FROM $l l WINDOW JOIN $r r RANGE BETWEEN 3 MICROSECONDS PRECEDING AND CURRENT ROW EXCLUDE PREVAILING",
                            "SELECT l.id, max(r.id) rid, count() c FROM $l l WINDOW JOIN $r r RANGE BETWEEN CURRENT ROW AND 3 MILLISECONDS FOLLOWING EXCLUDE PREVAILING",
                            "SELECT l.id, max(r.id) rid, count() c FROM $l l WINDOW JOIN $r r RANGE BETWEEN 9 MICROSECONDS PRECEDING AND 7 MICROSECONDS PRECEDING INCLUDE PREVAILING"
                    }) {
                        final String sql = join.replace("$l", left);
                        final String expected = rows(compiler, context, QueryEngine.LEGACY, sql.replace("$r", right), "id, rid");
                        // the drivers collect the rows of a projection that computes a column
                        final String collected = sql.replace("$r", "(SELECT id + 0 id, ts FROM " + right + ")");
                        TestUtils.assertEquals(collected, expected, rows(compiler, context, QueryEngine.BATCH, collected, "id, rid"));
                    }
                }
            }
        });
    }

    private void testCollectsNoRowAfterTheLastMatchUnderLimitedMemory(int workers) throws Exception {
        runOnWorkers(workers, (compiler, context) -> {
            final CairoEngine engine = context.getCairoEngine();
            engine.execute("CREATE TABLE l AS (SELECT x id, (x * 1_000)::TIMESTAMP ts FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE r AS (SELECT x id, (x * 1_000)::TIMESTAMP ts FROM long_sequence(1_000_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE r_empty (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", context);
            // Use an ordered UNION ALL on ASOF/LT so the right side genuinely builds an Ordered Build (a plain
            // projection over table r uses Frame Lookup, and a single-stream LIMIT sweeps without materializing all 1M rows).
            final String wide = "(SELECT id, ts, rpad(id::VARCHAR, 200, 'x') t FROM r)";
            final String wideSubquery = "((SELECT id, ts, rpad(id::VARCHAR, 200, 'x') t FROM r"
                    + " UNION ALL SELECT id, ts, rpad(id::VARCHAR, 200, 'x') t FROM r_empty ORDER BY ts) TIMESTAMP(ts))";
            for (String join : new String[]{
                    "SELECT max(length(r.t)) n, max(r.id) id FROM $l l ASOF JOIN " + wideSubquery + " r",
                    "SELECT max(length(r.t)) n, max(r.id) + 1 id FROM $l l LT JOIN " + wideSubquery + " r",
                    "SELECT max(length(r.t)) n, max(r.id) id FROM $l l HORIZON JOIN " + wide + " r LIST (-1s, 0s) AS h",
                    "SELECT max(length(t)) n, max(id) id FROM (SELECT last(r.t) t, last(r.id) id FROM $l l WINDOW JOIN " + wide
                            + " r RANGE BETWEEN 5 MILLISECONDS PRECEDING AND CURRENT ROW EXCLUDE PREVAILING)"
            }) {
                context.setQueryEngine(QueryEngine.BATCH);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
                try {
                    for (String left : new String[]{"l", "(r WHERE ts <= 1_000_000)"}) {
                        final StringSink sink = new StringSink();
                        TestUtils.printSql(compiler, context, join.replace("$l", left), sink);
                        TestUtils.assertEquals(join, "n\tid\n200\t1000\n", sink);
                    }
                    if (workers == 1 && (join.contains(" ASOF ") || join.contains(" LT "))) {
                        // a sweep on one driver keeps few rows, however far it reads
                        continue;
                    }
                    // the last of these left rows needs all right rows
                    try {
                        TestUtils.printSql(compiler, context, join.replace("$l", "(r WHERE id % 1_000 = 0)"), new StringSink());
                        Assert.fail(join);
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }
        });
    }

    private void testInputsInAnyOrder(int workers) throws Exception {
        runOnWorkers(workers, (compiler, context) -> {
            for (String[] join : JOINS) {
                final String expected = rows(compiler, context, QueryEngine.LEGACY, join(join[0], 0, 0), join[1]);
                for (int m = 0; m < SOURCES.length; m++) {
                    for (int s = 0; s < SOURCES.length; s++) {
                        final String sql = join(join[0], m, s);
                        TestUtils.assertEquals(sql, expected, rows(compiler, context, QueryEngine.BATCH, sql, join[1]));
                    }
                }
            }
        });
    }

    @FunctionalInterface
    private interface Check {
        void run(SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
