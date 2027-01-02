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
 * Semi-join reduction: the batch engine restricts the rows a GROUP BY that a join reads aggregates to the grouping keys
 * that a filtered input of the join holds, by a SEMI step over that input's rows. The expectations come from the rows
 * by hand: QuestDB compares NULL equal to NULL, in join keys as in {@code =}, so the NULL key of {@code d} matches the
 * NULL group of {@code f}, where DuckDB and PostgreSQL match none; the tests note each result where they differ. The
 * legacy engine, which the reduction leaves alone, returns the same rows where it runs the query.
 */
public class SemiJoinReductionTest extends AbstractCairoTest {
    private static final String CORRELATED_AVG = """
            SELECT f.id FROM f JOIN d ON d.k = f.k
            WHERE d.x = 'keep' AND f.q < (SELECT avg(q) FROM f f2 WHERE f2.k = d.k)
            ORDER BY f.id""";
    private static final String D = "CREATE TABLE d (k INT, x SYMBOL)";
    private static final String D_ROWS = """
            INSERT INTO d VALUES
                (1, 'keep'), (2, 'drop'), (3, 'keep'), (NULL, 'keep'), (4, 'drop'), (6, 'keep')""";
    private static final String F = "CREATE TABLE f (id INT, k INT, q INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY";
    // the sums of q by k: 1 -> 9, 2 -> 10, 3 -> 8, 5 -> 1, 6 -> NULL, NULL -> 10, 38 in all
    private static final String F_ROWS = """
            INSERT INTO f VALUES
                (1, 1, 1, '2024-01-01T00:00:01'), (2, 1, 5, '2024-01-01T00:00:02'), (3, 2, 1, '2024-01-01T00:00:03'),
                (4, 2, 9, '2024-01-01T00:00:04'), (5, 3, 4, '2024-01-01T00:00:05'), (6, 3, 4, '2024-01-01T00:00:06'),
                (7, NULL, 2, '2024-01-01T00:00:07'), (8, NULL, 8, '2024-01-01T00:00:08'), (9, 5, 1, '2024-01-01T00:00:09'),
                (10, 1, 3, '2024-01-01T00:00:10'), (12, 6, NULL, '2024-01-01T00:00:12')""";
    private static final String H = "CREATE TABLE h (id INT, flag BOOLEAN)";
    private static final String H_ROWS = """
            INSERT INTO h VALUES
                (1, true), (2, false), (3, true), (4, true), (5, false), (6, true), (7, true), (8, true), (9, true), (10, false)""";
    private static final String KEPT_SUMS = """
            k\ts
            null\t10
            1\t9
            3\t8
            6\tnull
            """;
    // the rows of key 3, whose q adds up to 8
    private static final String[] ONE_KEY_INPUTS = {
            "SELECT k, q FROM f WHERE k = 3 LIMIT 5",
            "SELECT k, q FROM f WHERE k = 3 ORDER BY q, id LIMIT 5",
            "SELECT f.k, f.q FROM f JOIN h ON h.id = f.id WHERE f.k = 3",
            "SELECT f.k, f.q + h.id - f.id q FROM f JOIN h ON h.id = f.id WHERE f.k = 3",
            "SELECT f.k, f.q FROM f LEFT JOIN h ON h.id = f.id WHERE f.k = 3 AND (h.flag OR f.q > 0)",
            "SELECT k, q FROM f WHERE k = 3 AND id = 5 UNION ALL SELECT k, q FROM f WHERE id = 6 AND k = 3",
            "SELECT k, 2 * q q FROM (SELECT k, q FROM f WHERE k = 3 AND id = 5 UNION ALL SELECT f.k, h.id - f.id FROM f JOIN h ON h.id = f.id WHERE f.k = 3)",
    };
    private static final String UNCORRELATED_SUMS = """
            SELECT d.k, g.s FROM d JOIN (SELECT k, sum(q) s FROM f GROUP BY k) g ON g.k = d.k
            WHERE d.x = 'keep' ORDER BY d.k""";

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
    public void testAntiJoinedAggregate() throws Exception {
        // NOT EXISTS over groups of f whose sums exceed 8, which keys 1 and NULL have; the ANTI step matches each kept
        // row of d with the groups of its key alone, so the reduced GROUP BY drops the rows of a key no kept row has.
        // DuckDB keeps 7 and 8 as well: their NULL key matches no group there
        assertMemoryLeak(() -> {
            createTables();
            final String sql = """
                    SELECT f.id FROM f JOIN d ON d.k = f.k
                    WHERE d.x = 'keep' AND NOT EXISTS (SELECT 1 FROM f f2 WHERE f2.k = d.k GROUP BY f2.k HAVING sum(f2.q) > 8)
                    ORDER BY f.id""";
            assertReduced(sql, 1);
            assertRows(sql, """
                    id
                    5
                    6
                    12
                    """);
        });
    }

    @Test
    public void testBindVariables() throws Exception {
        // the SEMI step reads the input under the filter of each execution's bind value
        assertMemoryLeak(() -> {
            createTables();
            final String sql = """
                    SELECT f.id FROM f JOIN d ON d.k = f.k
                    WHERE d.x = $1 AND f.q < (SELECT avg(q) FROM f f2 WHERE f2.k = d.k)
                    ORDER BY f.id""";
            bindVariableService.clear();
            bindVariableService.setStr(0, "keep");
            assertReduced(sql, 1);
            assertRows(sql, """
                    id
                    1
                    7
                    """);
            // key 2 averages 5: only its q of 1 is below
            bindVariableService.setStr(0, "drop");
            assertRows(sql, """
                    id
                    3
                    """);
            bindVariableService.setStr(0, "none");
            assertRows(sql, "id\n");
        });
    }

    @Test
    public void testCorrelatedAggregate() throws Exception {
        // decorrelation groups f by k for the averages, 3 for key 1, 4 for key 3 and 5 for NULL; the join keeps the keys
        // of the kept rows of d, so the GROUP BY reads only their rows. Row 12 compares NULL with the NULL average of
        // key 6. DuckDB keeps 1 alone: the correlated equality matches no NULL key there
        assertMemoryLeak(() -> {
            createTables();
            assertReduced(CORRELATED_AVG, 1);
            assertRows(CORRELATED_AVG, """
                    id
                    1
                    7
                    """);
            assertLegacyRows(CORRELATED_AVG, """
                    id
                    1
                    7
                    """);
        });
    }

    @Test
    public void testFilteredAggregateInputJoin() throws Exception {
        // the minimum of q over the flagged rows of each key; = keeps NULL against NULL, so the step joins LEFT, and the
        // SEMI step joins the join the GROUP BY reads, after f2. Key 6 has no flagged row: its NULL minimum equals the
        // NULL q of row 12. DuckDB keeps 1, 5 and 6: NULL equals nothing there
        assertMemoryLeak(() -> {
            createTables();
            final String sql = """
                    SELECT f.id FROM f JOIN d ON d.k = f.k
                    WHERE d.x = 'keep' AND f.q = (SELECT min(f2.q) FROM f f2 JOIN h ON h.id = f2.id WHERE f2.k = d.k AND h.flag)
                    ORDER BY f.id""";
            final String plan = explainPlan(sql);
            assertReduced(plan, sql, 1);
            TestUtils.assertContains(plan, "Hash Left Join");
            final String expected = """
                    id
                    1
                    5
                    6
                    7
                    12
                    """;
            assertRows(sql, expected);
            assertLegacyRows(sql, expected);
        });
    }

    @Test
    public void testFilteredInputAfterTheAggregate() throws Exception {
        // the join reads the GROUP BY before the filtered input, which the SEMI step reads first then, from a copy of a
        // table or from the shared rows of a Parquet file. DuckDB keeps 1 and 3: NULL equals nothing there
        assertMemoryLeak(() -> {
            createTables();
            encodeTable("d", "d.parquet");
            inputRoot = root;
            execute("CREATE TABLE e (k INT)");
            execute("INSERT INTO e VALUES (3), (5), (1), (NULL)");
            for (String input : new String[]{"d", "read_parquet('d.parquet') d"}) {
                final String sql = "SELECT e.k, g.s FROM e JOIN (SELECT k, sum(q) s FROM f GROUP BY k) g ON g.k = e.k JOIN " + input
                        + " ON d.k = g.k WHERE d.x = 'keep' ORDER BY e.k";
                assertReduced(sql, 1);
                final String expected = """
                        k\ts
                        null\t10
                        1\t9
                        3\t8
                        """;
                assertRows(sql, expected);
                assertLegacyRows(sql, expected);
            }
        });
    }

    @Test
    public void testInputsWithSeveralKeys() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String[][] inputs = {
                    // a range of keys
                    {"SELECT k, q FROM f WHERE k > 0", "1\t9\n3\t8\n6\tnull\n"},
                    // one branch has a single key, or each of them has another one
                    {"SELECT k, q FROM f WHERE k = 1 UNION ALL SELECT k, q FROM f WHERE q > 1", "null\t10\n1\t17\n3\t8\n"},
                    {"SELECT k, q FROM f WHERE q > 1 UNION ALL SELECT k, q FROM f WHERE k = 1", "null\t10\n1\t17\n3\t8\n"},
                    {"SELECT k, q FROM f WHERE k = 1 UNION ALL SELECT k, q FROM f WHERE k = 3", "1\t9\n3\t8\n"},
                    // the rows that the LEFT join extends have NULL
                    {"SELECT g.k, f.q FROM f LEFT JOIN (SELECT id, k FROM f WHERE k = 3) g ON g.id = f.id", "null\t30\n3\t8\n"},
            };
            for (String[] input : inputs) {
                final String sql = "SELECT d.k, g.s FROM d JOIN (SELECT k, sum(q) s FROM (" + input[0] + ") GROUP BY k) g ON g.k = d.k WHERE d.x = 'keep' ORDER BY d.k";
                assertReduced(sql, 1);
                assertRows(sql, "k\ts\n" + input[1]);
            }
        });
    }

    @Test
    public void testInsideSubqueryPredicate() throws Exception {
        // f.k IN a filtered d, and q above half the sum of its key; the reduction reads the input of the IN's SEMI step.
        // Row 8 has the NULL key, which the NULL of d holds, and 8 is above 10 / 2. DuckDB keeps 2 alone
        assertMemoryLeak(() -> {
            createTables();
            final String sql = """
                    SELECT f.id FROM f
                    WHERE f.k IN (SELECT k FROM d WHERE x = 'keep') AND f.q > (SELECT 0.5 * sum(q) FROM f f2 WHERE f2.k = f.k)
                    ORDER BY f.id""";
            assertReduced(sql, 2);
            assertRows(sql, """
                    id
                    2
                    8
                    """);
        });
    }

    @Test
    public void testJoinUnderProjections() throws Exception {
        // the GROUP BY reads the join through a projection: that of a derived table, or one that leaves out the computed key
        // of the join. The SEMI step drops the rows of f before the join reads them all the same
        assertMemoryLeak(() -> {
            createTables();
            final String[][] inputs = {
                    {"SELECT f.k, f.q FROM f JOIN h ON h.id * 2 = f.id", "null\t8\n1\t8\n3\t4\n6\tnull\n"},
                    {"SELECT f.k, f.q + h.id q FROM f JOIN h ON h.id = f.id", "null\t25\n1\t22\n3\t19\n"},
                    {"SELECT k, q + 1 q FROM (SELECT f.k, f.q + h.id q FROM f JOIN h ON h.id * 2 = f.id)", "null\t13\n1\t16\n3\t8\n6\tnull\n"},
            };
            for (String[] input : inputs) {
                final String sql = "SELECT d.k, g.s FROM d JOIN (SELECT k, sum(q) s FROM (" + input[0] + ") GROUP BY k) g ON g.k = d.k WHERE d.x = 'keep' ORDER BY d.k";
                final String plan = explainPlan(sql);
                assertReduced(plan, sql, 1);
                final int semiJoin = plan.indexOf("Hash Semi Join");
                final int probe = plan.indexOf('\n', semiJoin) + 1;
                TestUtils.assertContains(plan.substring(probe, plan.indexOf('\n', probe)), "Table Scan");
                assertRows(sql, "k\ts\n" + input[1]);
                assertLegacyRows(sql, "k\ts\n" + input[1]);
            }
        });
    }

    @Test
    public void testLegacyEngineKeepsPlan() throws Exception {
        // only the batch engine runs SEMI steps
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            final String plan = explainPlan(UNCORRELATED_SUMS);
            Assert.assertFalse(plan, plan.contains("Semi"));
            assertQuery(UNCORRELATED_SUMS).returns(KEPT_SUMS);
        });
    }

    @Test
    public void testNotReduced() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // no filter reduces d: the GROUP BY reads every key d holds anyway
            assertNotReduced("SELECT d.k, g.s FROM d JOIN (SELECT k, sum(q) s FROM f GROUP BY k) g ON g.k = d.k ORDER BY d.k", """
                    k\ts
                    null\t10
                    1\t9
                    2\t10
                    3\t8
                    6\tnull
                    """);
            // d filters a table of six rows, and the GROUP BY reads five: a read of d costs more than the group it saves
            execute("CREATE TABLE s (k INT, q INT)");
            execute("INSERT INTO s VALUES (1, 4), (1, 5), (4, 7), (NULL, 3), (6, 1)");
            assertNotReduced("""
                    SELECT d.k, g.s FROM d JOIN (SELECT k, sum(q) s FROM s GROUP BY k) g ON g.k = d.k
                    WHERE d.x = 'keep' ORDER BY d.k""", """
                    k\ts
                    null\t3
                    1\t9
                    6\t1
                    """);
            // nor does it pay below a join whose key an input computes, which the GROUP BY reads through a projection
            assertNotReduced("""
                    SELECT d.k, g.s FROM d JOIN (SELECT s.k, sum(s.q) s FROM s JOIN h ON h.id * 2 = s.q GROUP BY s.k) g ON g.k = d.k
                    WHERE d.x = 'keep' ORDER BY d.k""", """
                    k\ts
                    1\t4
                    """);
            // a filter leaves the GROUP BY one key, for which another read of d keeps all rows or none
            assertNotReduced("""
                    SELECT d.k, g.s FROM d JOIN (SELECT k, sum(q) s FROM f GROUP BY k) g ON g.k = d.k
                    WHERE d.x = 'keep' AND d.k = 1""", """
                    k\ts
                    1\t9
                    """);
            for (String input : ONE_KEY_INPUTS) {
                assertNotReduced("SELECT d.k, g.s FROM d JOIN (SELECT k, sum(q) s FROM (" + input + ") GROUP BY k) g ON g.k = d.k WHERE d.x = 'keep'", """
                        k\ts
                        3\t8
                        """);
            }
            // the LIMIT keeps the first three groups, NULL, 1 and 2, which a reduced input would change
            assertNotReduced("""
                    SELECT d.k, g.s FROM d JOIN (SELECT k, sum(q) s FROM f GROUP BY k ORDER BY k LIMIT 3) g ON g.k = d.k
                    WHERE d.x = 'keep' ORDER BY d.k""", """
                    k\ts
                    null\t10
                    1\t9
                    """);
            // the grand total of the rollup holds a NULL key, which no row of f has
            assertNotReduced("""
                    SELECT d.k, g.s FROM d JOIN (SELECT k, sum(q) s FROM f GROUP BY ROLLUP(k)) g ON g.k = d.k
                    WHERE d.x = 'keep' ORDER BY d.k, g.s""", """
                    k\ts
                    null\t10
                    null\t38
                    1\t9
                    3\t8
                    6\tnull
                    """);
            // SAMPLE BY groups by the bucket
            assertNotReduced("""
                    SELECT d.k, g.s FROM d JOIN (SELECT ts, k, sum(q) s FROM f SAMPLE BY 1d) g ON g.k = d.k
                    WHERE d.x = 'keep' ORDER BY d.k""", KEPT_SUMS);
            // the FULL join keeps rows of e that no row of d matches
            execute("CREATE TABLE e (k INT)");
            execute("INSERT INTO e VALUES (1), (9)");
            assertNotReduced("""
                    SELECT d.k, g.s, e.k ek FROM d JOIN (SELECT k, sum(q) s FROM f GROUP BY k) g ON g.k = d.k FULL JOIN e ON e.k = d.k
                    WHERE d.x = 'keep' OR d.x IS NULL ORDER BY d.k, e.k""", """
                    k\ts\tek
                    null\t10\tnull
                    null\tnull\t9
                    1\t9\t1
                    3\t8\tnull
                    6\tnull\tnull
                    """);
        });
    }

    @Test
    public void testParallelAgainstLegacy() throws Exception {
        // a fact table of 300_000 rows over 20_000 keys, a tenth of whose dimension rows the filter keeps, on four
        // workers; the legacy engine, which aggregates every key, is the oracle
        final TestWorkerPool pool = new TestWorkerPool("reduction", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE pf AS (SELECT x id, CASE WHEN x % 101 = 0 THEN NULL ELSE (x * 7 % 20_000)::INT END k,
                        (x * 13 % 97)::INT q, timestamp_sequence('2024-01-01', 2_000_000) ts
                    FROM long_sequence(300_000)) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE pd AS (SELECT CASE WHEN x = 7 THEN NULL ELSE x::INT END k, (x % 10)::INT c
                    FROM long_sequence(20_000))""", context);
            assertAgainstLegacy(compiler, context, """
                    SELECT count() n, sum(pf.id) s FROM pf JOIN pd ON pd.k = pf.k
                    WHERE pd.c = 3 AND pf.q < (SELECT avg(q) FROM pf p2 WHERE p2.k = pd.k)""");
            assertAgainstLegacy(compiler, context, """
                    SELECT count() n, sum(pd.k) s, sum(g.t) t FROM pd JOIN (SELECT k, sum(q) t, count() m FROM pf GROUP BY k) g ON g.k = pd.k
                    WHERE pd.c = 7""");
            assertAgainstLegacy(compiler, context, """
                    SELECT count() n, sum(pf.id) s FROM pf JOIN pd ON pd.k = pf.k
                    WHERE pd.c < 2 AND pf.q = (SELECT max(q) FROM pf p2 WHERE p2.k = pd.k AND p2.id % 2 = 0)""");
        }, configuration, LOG));
    }

    @Test
    public void testParquetSourceSharesRows() throws Exception {
        // read_parquet() may yield other rows to a second cursor, so the generator computes the filtered input once and
        // the SEMI step reads its shared result; SubplanSharing likewise shares the identical filtered table scan once
        // via zero-copy handed-out batches rather than scanning and filtering the table twice
        assertMemoryLeak(() -> {
            createTables();
            encodeTable("d", "d.parquet");
            inputRoot = root;
            final String sql = """
                    SELECT f.id FROM f JOIN read_parquet('d.parquet') d ON d.k = f.k
                    WHERE d.x = 'keep' AND f.q < (SELECT avg(q) FROM f f2 WHERE f2.k = d.k)
                    ORDER BY f.id""";
            final String plan = explainPlan(sql);
            assertReduced(plan, sql, 1);
            TestUtils.assertContains(plan, "Shared Result #1");
            TestUtils.assertContains(plan, "Shared Read #1");
            assertRows(sql, """
                    id
                    1
                    7
                    """);
            final String tablePlan = explainPlan(CORRELATED_AVG);
            assertReduced(tablePlan, CORRELATED_AVG, 1);
            TestUtils.assertContains(tablePlan, "Shared Result #1");
            TestUtils.assertContains(tablePlan, "Shared Read #1");
            TestUtils.assertContains(tablePlan, "rows: handed out to 2 readers");
        });
    }

    @Test
    public void testSelfJoinedSource() throws Exception {
        // the GROUP BY reads a join that binds d as the query's source does, so the SEMI step takes an alias of its own
        // and the join holds the columns of both. The sums of the keys of d are those of f, and NULL joins NULL
        assertMemoryLeak(() -> {
            createTables();
            final String sql = """
                    SELECT d.k, g.s FROM d JOIN (SELECT f.k, sum(f.q) s FROM f JOIN d ON d.k = f.k GROUP BY f.k) g ON g.k = d.k
                    WHERE d.x = 'keep' ORDER BY d.k""";
            assertReduced(sql, 1);
            assertRows(sql, KEPT_SUMS);
            assertLegacyRows(sql, KEPT_SUMS);
        });
    }

    @Test
    public void testUncorrelatedAggregate() throws Exception {
        // a GROUP BY that the query joins itself takes the reduction as a decorrelated one does
        assertMemoryLeak(() -> {
            createTables();
            assertReduced(UNCORRELATED_SUMS, 1);
            assertRows(UNCORRELATED_SUMS, KEPT_SUMS);
            assertLegacyRows(UNCORRELATED_SUMS, KEPT_SUMS);
        });
    }

    private static void assertAgainstLegacy(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final StringSink plan = new StringSink();
        final StringSink expected = new StringSink();
        final StringSink actual = new StringSink();
        withQueryEngine(QueryEngine.BATCH, context, () -> {
            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
            TestUtils.assertContains(plan, "Hash Semi Join");
            TestUtils.printSql(compiler, context, sql, actual);
        });
        withQueryEngine(QueryEngine.LEGACY, context, () -> TestUtils.printSql(compiler, context, sql, expected));
        TestUtils.assertEquals(sql, expected, actual);
        Assert.assertNotEquals(sql, "n\ts\n0\tnull\n", actual.toString());
    }

    private static void assertReduced(String sql, int semiJoinCount) throws Exception {
        assertReduced(explainPlan(sql), sql, semiJoinCount);
    }

    /**
     * Asserts that the plan holds {@code semiJoinCount} SEMI joins, the last of them under a GROUP BY: the reduction.
     */
    private static void assertReduced(String plan, String sql, int semiJoinCount) {
        int count = 0;
        for (int i = plan.indexOf("Hash Semi Join"); i > -1; i = plan.indexOf("Hash Semi Join", i + 1)) {
            count++;
        }
        Assert.assertEquals(sql + '\n' + plan, semiJoinCount, count);
        final int groupBy = plan.lastIndexOf("Group By");
        final int semiJoin = plan.lastIndexOf("Hash Semi Join");
        Assert.assertTrue(plan, groupBy > -1 && semiJoin > groupBy && column(plan, semiJoin) > column(plan, groupBy));
    }

    private static void createTables() throws Exception {
        execute(D);
        execute(D_ROWS);
        execute(F);
        execute(F_ROWS);
        execute(H);
        execute(H_ROWS);
    }

    private static String explainPlan(String sql) throws Exception {
        final StringSink plan = new StringSink();
        printSql("EXPLAIN " + sql, plan);
        return plan.toString();
    }

    /**
     * The column of the plan's text at {@code index}, which the depth of the operator that starts there decides.
     */
    private static int column(String plan, int index) {
        return index - plan.lastIndexOf('\n', index) - 1;
    }

    private void assertLegacyRows(String sql, String expected) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        try {
            assertQuery(sql).returns(expected);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private void assertNotReduced(String sql, String expected) throws Exception {
        final String plan = explainPlan(sql);
        Assert.assertFalse(sql + '\n' + plan, plan.contains("Semi"));
        assertRows(sql, expected);
    }

    private void assertRows(String sql, String expected) throws Exception {
        assertQuery(sql).noRandomAccess().returns(expected);
    }
}
