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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * A GROUP BY over groups whose keys its own keys contain aggregates each part of them in one driver, without partial
 * states and a merge. Each query states how many of its GROUP BYs do; the rows come from legacy, which runs the third
 * element of a query that it does not support.
 */
public class RowPartitioningTest extends AbstractCairoTest {
    private static final String WHOLE_GROUPS_NOTE = "finds each group in one part of its input";
    private static final Object[][] QUERIES = {
            // the same key, more keys, other aggregates
            {1, "SELECT a, m, count(*) c FROM (SELECT a, max(b) m FROM t GROUP BY a) GROUP BY a, m ORDER BY a, m"},
            {1, "SELECT m, a, sum(s) z, avg(s) v FROM (SELECT a, b, max(v) m, sum(v) s FROM t GROUP BY a, b) GROUP BY b, m, a ORDER BY a, m, z"},
            {1, "SELECT a, m, count_distinct(b) c, last(b) g FROM (SELECT a, b, max(v) % 3 m FROM t GROUP BY a, b HAVING b = 2) GROUP BY a, b, m ORDER BY a, m"},
            // three levels: the second keeps the parts of the first for the third
            {2, "SELECT a, m, n, count(*) c FROM (SELECT a, m, max(s) n FROM (SELECT a, b % 2 m, sum(v) s FROM t GROUP BY a, b % 2) GROUP BY a, m) GROUP BY a, m, n ORDER BY a, m"},
            // the keys pass HAVING and a projection under other names; one is computed below the first GROUP BY
            {1, "SELECT x, y, sum(c) z FROM (SELECT x, b y, c FROM (SELECT a + 1 x, b, count(*) c FROM t GROUP BY a + 1, b)) WHERE c > 1 GROUP BY x, y ORDER BY x, y"},
            // each type of key, NULL included
            {1, "SELECT s, m, count(*) c FROM (SELECT s, max(v) m FROM t GROUP BY s) GROUP BY s, m ORDER BY s"},
            {1, "SELECT w, m, count(*) c FROM (SELECT w, max(v) m FROM t GROUP BY w) GROUP BY w, m ORDER BY w"},
            {1, "SELECT d, m, count(*) c FROM (SELECT d, max(v) m FROM t GROUP BY d) GROUP BY d, m ORDER BY d"},
            {1, "SELECT u, m, count(*) c FROM (SELECT u, max(v) m FROM t GROUP BY u) GROUP BY u, m ORDER BY m, u"},
            // joins that these rows probe keep them in their morsels; the other side of an INNER join's key equals the key
            {1, "SELECT a, n, sum(s) z FROM (SELECT a, sum(v) s FROM t GROUP BY a) JOIN r ON a = k GROUP BY a, n ORDER BY a, n"},
            {1, "SELECT k, n, sum(s) z FROM (SELECT a, sum(v) s FROM t GROUP BY a) JOIN r ON a = k GROUP BY k, n ORDER BY k, n"},
            {1, "SELECT rw, count(*) c FROM (SELECT s, sum(v) z FROM t GROUP BY s) q JOIN (SELECT w rw, n FROM r) ON q.s = rw GROUP BY rw ORDER BY rw"},
            {1, "SELECT a, n, sum(s) z FROM (SELECT a, sum(v) s FROM t GROUP BY a) LEFT JOIN r ON a = k GROUP BY a, n ORDER BY a, n"},
            {1, "SELECT a, m, count(*) c FROM (SELECT a, max(b) m FROM t GROUP BY a) WHERE a IN (SELECT k FROM r) GROUP BY a, m ORDER BY a",
                    "SELECT a, max(b) m, 1L c FROM t JOIN (SELECT DISTINCT k FROM r) ON a = k ORDER BY a"},
            {1, "SELECT a, m, count(*) c FROM (SELECT a, max(b) m FROM t GROUP BY a) q WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.k = q.a) GROUP BY a, m ORDER BY a",
                    "SELECT a, max(b) m, 1L c FROM t LEFT JOIN (SELECT DISTINCT k, 1 one FROM r) ON a = k WHERE one IS NULL ORDER BY a"},
            // the step after it aggregates again by a key of its own
            {1, "SELECT n, sum(z) y FROM (SELECT k, n, sum(s) z FROM (SELECT a, sum(v) s FROM t GROUP BY a) JOIN r ON a = k GROUP BY k, n) GROUP BY n ORDER BY n"},
            // a key is missing
            {0, "SELECT m, count(*) c FROM (SELECT a, max(b) m FROM t GROUP BY a) GROUP BY m ORDER BY m"},
            {0, "SELECT a, sum(s) z FROM (SELECT a, b, sum(v) s FROM t GROUP BY a, b) GROUP BY a ORDER BY a"},
            {0, "SELECT sum(s) z, count(*) c FROM (SELECT a, sum(v) s FROM t GROUP BY a)"},
            // a value computed from a key is not the key
            {0, "SELECT x, count(*) c FROM (SELECT a % 10 x, s FROM (SELECT a, sum(v) s FROM t GROUP BY a)) GROUP BY x ORDER BY x"},
            {0, "SELECT x, count(*) c FROM (SELECT a::LONG x, s FROM (SELECT a, sum(v) s FROM t GROUP BY a)) GROUP BY x ORDER BY x"},
            // the build key of a LEFT join is NULL for rows of many parts
            {0, "SELECT k, sum(s) z FROM (SELECT a, sum(v) s FROM t GROUP BY a) LEFT JOIN r ON a = k GROUP BY k ORDER BY k"},
            // the rows of the other side that nothing matched are in morsels of their own
            {0, "SELECT a, sum(s) z, count(*) c FROM (SELECT a, sum(v) s FROM t GROUP BY a) FULL JOIN r ON a = k GROUP BY a ORDER BY a"},
            {0, "SELECT a, sum(s) z, count(*) c FROM r RIGHT JOIN (SELECT a, sum(v) s FROM t GROUP BY a) ON a = k AND n > 3 GROUP BY a, s ORDER BY a"},
            // DOUBLEs that compare equal may group apart
            {0, "SELECT e, count(*) c FROM (SELECT d, sum(v) s FROM t GROUP BY d) JOIN (SELECT n / 2.0 e FROM r) ON d = e GROUP BY e ORDER BY e"},
            // both branches hold rows of a key
            {0, "SELECT a, sum(s) z FROM (SELECT a, sum(v) s FROM t GROUP BY a UNION ALL SELECT k, count(*) FROM r GROUP BY k) GROUP BY a ORDER BY a"},
    };

    @Test
    public void testGroupsOfManyBatchesInEachPart() throws Exception {
        // too few groups to partition them, so a morsel is a share of them that takes several batches
        final String sql = "SELECT x, m, count(*) c, sum(m) s FROM (SELECT v % 50_000 x, max(v) m FROM t GROUP BY v % 50_000) GROUP BY x, m ORDER BY x";
        assertOnWorkers((compiler, context) -> {
            assertWholeGroups(1, sql, compiler, context);
            assertRows(sql, sql, compiler, context);
        }, 60_000, 997);
    }

    @Test
    public void testGroupsOfOnePart() throws Exception {
        // one driver merges the few groups of all drivers
        assertOnWorkers(RowPartitioningTest::assertQueries, 20_000, 997);
    }

    @Test
    public void testGroupsOfSeveralParts() throws Exception {
        // the drivers partition groups by a hash of the key once they have 65_536 of them together
        assertOnWorkers(RowPartitioningTest::assertQueries, 150_000, 99_991);
    }

    @Test
    public void testNoRows() throws Exception {
        // a join may build the side without rows, whose parts are then not those of its output
        assertOnWorkers((compiler, context) -> {
            for (Object[] query : QUERIES) {
                assertRows((String) query[1], (String) query[query.length - 1], compiler, context);
            }
        }, 0, 997);
    }

    /**
     * Runs {@code queries} on 4 workers over a table of {@code rows} rows with {@code keys} values of its key {@code a}.
     */
    private static void assertOnWorkers(Queries queries, int rows, int keys) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("row-partitioning", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                // the drivers of a few rows show what those of many do
                engine.getBatchTestHooks().setSmallDataShared(true);
                engine.execute("CREATE TABLE t AS (SELECT CASE WHEN x % 11 = 0 THEN NULL ELSE (x % " + keys + ")::INT END a, (x % 7)::INT b, x v,"
                        + " CASE WHEN x % 13 = 0 THEN NULL ELSE (x % 5)::SYMBOL END s, CASE WHEN x % 17 = 0 THEN NULL ELSE (x % 401)::VARCHAR END w,"
                        + " CASE WHEN x % 19 = 0 THEN NULL ELSE (x % 301) / 2.0 END d, to_uuid(x % 101, 1) u"
                        + " FROM long_sequence(" + rows + "))", context);
                engine.execute("CREATE TABLE r AS (SELECT CASE WHEN x % 23 = 0 THEN NULL ELSE (x % 1_500)::INT END k, x % 9 n,"
                        + " (x % 6)::VARCHAR w FROM long_sequence(3_000))", context);
                queries.run(compiler, context);
            }, configuration, LOG);
        });
    }

    private static void assertQueries(SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        for (Object[] query : QUERIES) {
            assertWholeGroups((int) query[0], (String) query[1], compiler, context);
            assertRows((String) query[1], (String) query[query.length - 1], compiler, context);
        }
    }

    /**
     * Checks that two executions of one plan of {@code sql} return the rows of {@code reference} on legacy.
     */
    private static void assertRows(String sql, String reference, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final StringSink expected = new StringSink();
        context.setQueryEngine(QueryEngine.LEGACY);
        TestUtils.printSql(compiler, context, reference, expected);
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink rows = new StringSink();
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int i = 0; i < 2; i++) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), rows);
                    TestUtils.assertEquals(sql, expected, rows);
                }
            }
        }
    }

    /**
     * Checks that {@code count} GROUP BYs of {@code sql} aggregate whole groups in a part of their input.
     */
    private static void assertWholeGroups(int count, String sql, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final StringSink sink = new StringSink();
        context.setQueryEngine(QueryEngine.BATCH);
        TestUtils.printSql(compiler, context, "EXPLAIN " + sql, sink);
        final String plan = sink.toString();
        Assert.assertEquals(sql + '\n' + plan, count, plan.lines().filter(line -> line.endsWith(WHOLE_GROUPS_NOTE)).count());
    }

    @FunctionalInterface
    private interface Queries {
        void run(SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
