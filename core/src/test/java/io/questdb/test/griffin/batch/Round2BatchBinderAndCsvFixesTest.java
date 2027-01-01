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

import io.questdb.ParanoiaState;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileTime;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Exhaustive regression tests for Round-2 Java binder, batch planner, and read_csv fixes:
 * P1-22 (window-over-aggregate ORDER BY aggregate beside same-name alias),
 * P1-30 (correlated scalar subquery beside GROUP BY .. HAVING),
 * P1-24 (CTAS/INSERT computed SYMBOL below tail-copying LIMIT),
 * P1-28 (pruned grouping key with subquery in counted/fused groups),
 * P0-15 (read_csv unterminated/odd header quote),
 * P1-45 (read_csv cached plan invalidation on file replacement).
 */
public class Round2BatchBinderAndCsvFixesTest extends AbstractCairoTest {
    private static final String[] ALL_CSV_MODES = {"mmap", "io", "direct_io"};

    @Override
    @Before
    public void setUp() {
        super.setUp();
        inputRoot = root;
    }

    @Override
    @After
    public void tearDown() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        super.tearDown();
    }

    @Test
    public void testCtasAndInsertComputedSymbolUnderNegativeAndDynamicLimit() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE n1 AS (SELECT x::TIMESTAMP ts, x id, 'v' || (x % 7) s FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("CREATE TABLE cn AS (SELECT x id, '\u8000' s FROM long_sequence(3))");
                execute("CREATE TABLE kv AS (SELECT (x % 5)::INT k, x id, 'p' || (x % 4) s FROM long_sequence(30))");

                // 1. Exact H1 CTAS reproducer (non-WAL and WAL): negative LIMIT -3 over filtered computed SYMBOL.
                assertCtasParity("n2", "SELECT s::SYMBOL y FROM n1 WHERE id > 5 LIMIT -3",
                        "y\nv6\nv0\nv1\n", false);
                assertCtasParity("n2_wal", "SELECT ts, s::SYMBOL y FROM n1 WHERE id > 5 LIMIT -3",
                        "y\nv6\nv0\nv1\n", true);

                // 2. Negative range LIMIT -a, -b and mixed LIMIT n, -m.
                assertCtasParity("n3", "SELECT s::SYMBOL y, id FROM n1 WHERE id > 5 LIMIT -5, -2",
                        "y\tid\nv4\t46\nv5\t47\nv6\t48\n", false);
                assertCtasParity("n4", "SELECT s::SYMBOL y, id FROM n1 WHERE id > 45 LIMIT 1, -2",
                        "y\tid\nv5\t47\nv6\t48\n", false);

                // 3. Exact silent-NULL '\u8000' reproducer: must store "\u8000", never NULL.
                assertCtasParity("q_u8000", "SELECT s::SYMBOL y FROM cn WHERE id > 0 LIMIT -1",
                        "y\n\u8000\n", false);

                // 4. Positive constant LIMIT keeps working on both engines.
                assertCtasParity("n_pos", "SELECT s::SYMBOL y, id FROM n1 WHERE id > 5 LIMIT 3",
                        "y\tid\nv6\t6\nv0\t7\nv1\t8\n", false);
                assertCtasParity("n_pos_range", "SELECT s::SYMBOL y, id FROM n1 WHERE id > 5 LIMIT 2, 5",
                        "y\tid\nv1\t8\nv2\t9\nv3\t10\n", false);

                // 5. Computed SYMBOL expressions (concat, LONG::SYMBOL, VARCHAR::SYMBOL, referencing projection) under LIMIT -3.
                assertCtasParity("n_expr",
                        "SELECT concat('c_', id)::SYMBOL y, (id % 3)::SYMBOL m, id + 1 a, a + 1 b FROM n1 WHERE id > 40 LIMIT -3",
                        "y\tm\ta\tb\nc_48\t0\t49\t50\nc_49\t1\t50\t51\nc_50\t2\t51\t52\n", false);

                // 6. Computed SYMBOL over GROUP BY and DISTINCT under LIMIT -2.
                assertCtasParity("n_gb",
                        "SELECT ('g' || k)::SYMBOL y, sum(id) s FROM kv GROUP BY k ORDER BY k LIMIT -2",
                        "y\ts\ng3\t93\ng4\t99\n", false);
                assertCtasParity("n_sub",
                        "SELECT ('g' || k)::SYMBOL y, s FROM (SELECT k, sum(id) s FROM kv GROUP BY k ORDER BY k) WHERE s > 0 LIMIT -2",
                        "y\ts\ng3\t93\ng4\t99\n", false);

                // 7. INSERT AS SELECT with negative LIMIT and with dynamic bind variable LIMIT $1.
                for (QueryEngine eng : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    final String tbl = "ins_" + eng.name().toLowerCase();
                    execute("CREATE TABLE " + tbl + " (y SYMBOL, id LONG)");
                    final QueryEngine prev = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(eng);
                    try {
                        execute("INSERT INTO " + tbl + " SELECT s::SYMBOL y, id FROM n1 WHERE id > 5 LIMIT -3");
                        TestUtils.assertEquals(
                                eng + " negative LIMIT",
                                "y\tid\nv6\t48\nv0\t49\nv1\t50\n",
                                runSql(eng, "SELECT * FROM " + tbl)
                        );

                        execute("TRUNCATE TABLE " + tbl);
                        sqlExecutionContext.getBindVariableService().clear();
                        sqlExecutionContext.getBindVariableService().setLong(0, -2);
                        execute("INSERT INTO " + tbl + " SELECT s::SYMBOL y, id FROM n1 WHERE id > 5 LIMIT $1");
                        TestUtils.assertEquals(
                                eng + " bind -2",
                                "y\tid\nv0\t49\nv1\t50\n",
                                runSql(eng, "SELECT * FROM " + tbl)
                        );

                        execute("TRUNCATE TABLE " + tbl);
                        sqlExecutionContext.getBindVariableService().clear();
                        sqlExecutionContext.getBindVariableService().setLong(0, 2);
                        execute("INSERT INTO " + tbl + " SELECT s::SYMBOL y, id FROM n1 WHERE id > 5 LIMIT $1");
                        TestUtils.assertEquals(
                                eng + " bind +2",
                                "y\tid\nv6\t6\nv0\t7\n",
                                runSql(eng, "SELECT * FROM " + tbl)
                        );
                    } finally {
                        sqlExecutionContext.getBindVariableService().clear();
                        sqlExecutionContext.setQueryEngine(prev);
                    }
                }

                // 8. NULL values, nested LIMIT, LIMIT NULL, and multi-worker parallel CTAS/INSERT.
                execute("CREATE TABLE n_null (id LONG, s VARCHAR)");
                execute("INSERT INTO n_null VALUES (1, 'a'), (2, NULL), (3, 'b'), (4, NULL)");
                assertCtasParity("n_null_ctas", "SELECT s::SYMBOL y, id FROM n_null WHERE id > 0 LIMIT -3",
                        "y\tid\n\t2\nb\t3\n\t4\n", false);
                assertCtasParity("n_nested_lim", "SELECT s::SYMBOL y, id FROM (SELECT s, id FROM n1 WHERE id > 5 LIMIT 10) LIMIT -2",
                        "y\tid\nv0\t14\nv1\t15\n", false);
                assertCtasParity("n_mixed_neg_lim", "SELECT s::SYMBOL y, id FROM n1 WHERE id > 45 LIMIT 1, -1",
                        "y\tid\nv5\t47\nv6\t48\nv0\t49\n", false);
                try (SqlExecutionContextImpl parCtx = new SqlExecutionContextImpl(engine, 4).with(sqlExecutionContext.getSecurityContext())) {
                    parCtx.setQueryEngine(QueryEngine.BATCH);
                    execute("CREATE TABLE n_par_ctas AS (SELECT s::SYMBOL y, id FROM n1 WHERE id > 5 LIMIT -3)", parCtx);
                    TestUtils.assertEquals("y\tid\nv6\t48\nv0\t49\nv1\t50\n", runSql(QueryEngine.BATCH, "SELECT * FROM n_par_ctas"));
                }

                // 9. Deferred unstable projection under negative LIMIT evaluates only the 4 emitted tail rows.
                final String deferredSql = "SELECT x, timestamp_sequence(0, 7) t, rnd_long(0, 50, 3) r FROM long_sequence(15) WHERE x > 2 LIMIT -4";
                final Rnd refRnd = new Rnd();
                final StringSink expectedDeferred = new StringSink();
                expectedDeferred.put("x\tt\tr\n");
                for (int i = 0; i < 4; i++) {
                    expectedDeferred.put(12L + i).put('\t');
                    MicrosFormatUtils.appendDateTimeUSec(expectedDeferred, i * 7L);
                    expectedDeferred.put('\t');
                    if ((refRnd.nextInt() % 4) == 1) {
                        expectedDeferred.put("null");
                    } else {
                        expectedDeferred.put(refRnd.nextPositiveLong() % 51);
                    }
                    expectedDeferred.put('\n');
                }
                sqlExecutionContext.setRandom(new Rnd());
                final String batchDeferred = runSql(QueryEngine.BATCH, deferredSql);
                TestUtils.assertEquals(expectedDeferred.toString(), batchDeferred);
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testCorrelatedScalarSubqueryBesideGroupByHavingReadsInputColumn() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE ab (a INT, b INT, c INT)");
                execute("INSERT INTO ab VALUES (1, 8, 100), (2, 7, 200), (3, 6, 300), (1, 8, 101)");
                execute("CREATE TABLE u (id INT, w INT)");
                execute("INSERT INTO u VALUES (1, 10), (2, 20), (3, 30), (6, 60), (7, 70), (8, 80)");

                // Exact H5 reproducer: `b AS a`, `GROUP BY 1, ab.a HAVING count() > 0`.
                // `u.id = a` MUST bind to input column `ab.a` (1, 2, 3 -> 10, 20, 30), NOT alias `b AS a` (8, 7, 6 -> 80, 70, 60).
                final String expectedByInputA = """
                        a\tm
                        6\t30
                        7\t20
                        8\t10
                        """;
                assertBatchExact(
                        "SELECT b AS a, (SELECT max(w) FROM u WHERE u.id = a) m FROM ab GROUP BY 1, ab.a HAVING count() > 0 ORDER BY a",
                        expectedByInputA
                );

                // Qualified `ab.a` gives the exact same result.
                assertBatchExact(
                        "SELECT b AS a, (SELECT max(w) FROM u WHERE u.id = ab.a) m FROM ab GROUP BY 1, ab.a HAVING count() > 0 ORDER BY a",
                        expectedByInputA
                );

                // Without HAVING: also resolves `a` to input column `ab.a`.
                assertBatchExact(
                        "SELECT b AS a, (SELECT max(w) FROM u WHERE u.id = a) m FROM ab GROUP BY 1, ab.a ORDER BY a",
                        expectedByInputA
                );

                // Referencing `b` / `ab.b` binds to input column `ab.b` (6, 7, 8 -> 60, 70, 80).
                final String expectedByInputB = """
                        a\tm
                        6\t60
                        7\t70
                        8\t80
                        """;
                assertBatchExact(
                        "SELECT b AS a, (SELECT max(w) FROM u WHERE u.id = b) m FROM ab GROUP BY 1, ab.a HAVING count() > 0 ORDER BY a",
                        expectedByInputB
                );
                assertBatchExact(
                        "SELECT b AS a, (SELECT max(w) FROM u WHERE u.id = ab.b) m FROM ab GROUP BY 1, ab.a HAVING count() > 0 ORDER BY a",
                        expectedByInputB
                );

                // Table alias on FROM + expression combining aggregate and correlated subquery + HAVING on input column.
                assertBatchExact(
                        "SELECT x.b AS a, count() + (SELECT max(w) FROM u WHERE u.id = x.a) m FROM ab x GROUP BY 1, x.a HAVING x.b > 6 ORDER BY a",
                        """
                                a\tm
                                7\t21
                                8\t12
                                """
                );
                assertBatchExact(
                        "SELECT x.b AS a, count() + (SELECT max(w) FROM u WHERE u.id = x.a) m FROM ab x GROUP BY 1, x.a HAVING a > 1 ORDER BY a",
                        """
                                a\tm
                                6\t31
                                7\t21
                                """
                );

                // Over a JOIN with qualified grouping keys, duplicate qualified grouping keys (implicit aggregation),
                // NULL keys, GROUPING SETS, and ambiguous unqualified column rejection.
                assertBatchExact(
                        "SELECT t1.b AS a, (SELECT max(w) FROM u WHERE u.id = t1.a) m FROM ab t1 JOIN (SELECT DISTINCT a FROM ab) t2 ON t1.a = t2.a GROUP BY 1, t1.a HAVING count() > 0 ORDER BY a",
                        expectedByInputA
                );
                assertBatchExact(
                        "SELECT t1.a, t1.a AS a2, count() n, (SELECT max(w) FROM u WHERE u.id = t1.a) m FROM ab t1 JOIN (SELECT DISTINCT a FROM ab) t2 ON t1.a = t2.a ORDER BY t1.a",
                        """
                                a\ta2\tn\tm
                                1\t1\t2\t10
                                2\t2\t1\t20
                                3\t3\t1\t30
                                """
                );
                execute("CREATE TABLE ab_null (a INT, b INT)");
                execute("INSERT INTO ab_null VALUES (1, 8), (NULL, 7)");
                assertBatchExact(
                        "SELECT b AS a, (SELECT max(w) FROM u WHERE u.id = a) m FROM ab_null GROUP BY 1, ab_null.a HAVING count() > 0 ORDER BY a",
                        """
                                a\tm
                                7\tnull
                                8\t10
                                """
                );
                assertBatchExact(
                        "SELECT b AS a, (SELECT max(w) FROM u WHERE u.id = a) m FROM ab GROUP BY GROUPING SETS ((b, ab.a), (b)) HAVING count() > 0 ORDER BY a, m",
                        """
                                a\tm
                                6\tnull
                                6\t30
                                7\tnull
                                7\t20
                                8\tnull
                                8\t10
                                """
                );

                // Window over aggregate + correlated scalar subquery beside alias collision.
                assertBatchExact(
                        "SELECT b AS a, rank() OVER (ORDER BY count()) r, (SELECT max(w) FROM u WHERE u.id = a) m FROM ab GROUP BY 1, ab.a HAVING count() > 0 ORDER BY a",
                        """
                                a\tr\tm
                                6\t1\t30
                                7\t1\t20
                                8\t3\t10
                                """
                );

                // Misuse checks: ungrouped column `c`, hidden aggregate name `count`, and ambiguous unqualified `a` across JOIN must fail at exact positions.
                final String badC = "SELECT b AS a, (SELECT max(w) FROM u WHERE u.id = c) m FROM ab GROUP BY 1, ab.a HAVING count() > 0";
                assertBatchFails(badC, badC.indexOf("= c") + 2, "Invalid column: c");
                final String badCount = "SELECT b AS a, (SELECT max(w) FROM u WHERE u.id = count) m FROM ab GROUP BY 1, ab.a HAVING count() > 0";
                assertBatchFails(badCount, badCount.indexOf("= count") + 2, "Invalid column: count");
                final String ambigJoin = "SELECT t1.b AS a, (SELECT max(w) FROM u WHERE u.id = a) m FROM ab t1 JOIN ab t2 ON t1.a = t2.a GROUP BY 1, t1.a";
                assertBatchFails(ambigJoin, ambigJoin.indexOf("= a") + 2, "Invalid column: a");
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testImplicitGroupingKeyWithCorrelatedScalarSubquery() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE trades (sym SYMBOL, price INT)");
                execute("""
                        INSERT INTO trades VALUES
                            ('A', 10),
                            ('A', 20),
                            ('B', 30),
                            ('B', 40),
                            ('B', 50),
                            ('B', 60)
                        """);

                // avg('A') = 15.0 (10 false, 20 true); avg('B') = 45.0 (30, 40 false; 50, 60 true).
                // Grouping key `price > (SELECT avg(...))` must group by the computed boolean (4 groups, not 6 raw rows).
                assertBatchExact(
                        """
                                SELECT sym,
                                       price > (SELECT avg(t2.price) FROM trades t2 WHERE t2.sym = t.sym) above,
                                       count() c
                                FROM trades t
                                ORDER BY sym, above
                                """,
                        """
                                sym\tabove\tc
                                A\tfalse\t1
                                A\ttrue\t1
                                B\tfalse\t2
                                B\ttrue\t2
                                """
                );

                // Correlated grouping key without selecting the correlation column `sym`.
                assertBatchExact(
                        """
                                SELECT price > (SELECT avg(t2.price) FROM trades t2 WHERE t2.sym = t.sym) above,
                                       count() c
                                FROM trades t
                                ORDER BY above
                                """,
                        """
                                above\tc
                                false\t3
                                true\t3
                                """
                );

                // With HAVING and additional aggregate.
                assertBatchExact(
                        """
                                SELECT sym,
                                       price > (SELECT avg(t2.price) FROM trades t2 WHERE t2.sym = t.sym) above,
                                       count() c,
                                       sum(price) s
                                FROM trades t
                                HAVING count() > 1
                                ORDER BY sym, above
                                """,
                        """
                                sym\tabove\tc\ts
                                B\tfalse\t2\t70
                                B\ttrue\t2\t110
                                """
                );

                // Mixed correlated + uncorrelated scalar subqueries in the same implicit grouping key.
                assertBatchExact(
                        """
                                SELECT sym,
                                       price > (SELECT avg(t2.price) FROM trades t2 WHERE t2.sym = t.sym)
                                           AND price < (SELECT max(price) FROM trades) mid_high,
                                       count() c
                                FROM trades t
                                ORDER BY sym, mid_high
                                """,
                        """
                                sym\tmid_high\tc
                                A\tfalse\t1
                                A\ttrue\t1
                                B\tfalse\t3
                                B\ttrue\t1
                                """
                );

                // Mixed correlated scalar + uncorrelated multi-row IN subquery (uncorrelated IN stays unlifted while correlated lifts).
                assertBatchExact(
                        """
                                SELECT sym,
                                       price > (SELECT avg(t2.price) FROM trades t2 WHERE t2.sym = t.sym)
                                           AND sym IN (SELECT sym FROM trades WHERE price >= 30) flag,
                                       count() c
                                FROM trades t
                                ORDER BY sym, flag
                                """,
                        """
                                sym\tflag\tc
                                A\tfalse\t2
                                B\tfalse\t2
                                B\ttrue\t2
                                """
                );

                // Mixed correlated scalar + uncorrelated native boolean cursor operand.
                assertBatchExact(
                        """
                                SELECT sym,
                                       price > (SELECT avg(t2.price) FROM trades t2 WHERE t2.sym = t.sym)
                                           AND (SELECT count() > 0 FROM trades) flag,
                                       count() c
                                FROM trades t
                                ORDER BY sym, flag
                                """,
                        """
                                sym\tflag\tc
                                A\tfalse\t1
                                A\ttrue\t1
                                B\tfalse\t2
                                B\ttrue\t2
                                """
                );

                // NULL correlation key produces NULL subquery result -> `price > NULL` is false.
                execute("INSERT INTO trades VALUES (NULL, 100)");
                assertBatchExact(
                        """
                                SELECT sym,
                                       price > (SELECT avg(t2.price) FROM trades t2 WHERE t2.sym = t.sym) above,
                                       count() c
                                FROM trades t
                                ORDER BY sym, above
                                """,
                        """
                                sym\tabove\tc
                                \tfalse\t1
                                A\tfalse\t1
                                A\ttrue\t1
                                B\tfalse\t2
                                B\ttrue\t2
                                """
                );
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testWindowOverAggregateChainedAliasesHavingAndDistinctOrder() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t (k SYMBOL, v LONG)");
                execute("INSERT INTO t VALUES ('a', 4), ('a', 6), ('b', 10), ('b', 20), ('c', 20)");

                // 25 chained aliases beside window-over-aggregate: each alias binds once and produces exact values.
                final StringBuilder chained = new StringBuilder();
                chained.append("SELECT k, sum(v) a0");
                for (int i = 1; i <= 25; i++) {
                    chained.append(", a").append(i - 1).append(" + a").append(i - 1).append(" a").append(i);
                }
                chained.append(", rank() OVER (ORDER BY sum(v)) r, rank() OVER (ORDER BY a24) r2 FROM t GROUP BY k ORDER BY a24");
                final StringBuilder expectedHeader = new StringBuilder("k");
                for (int i = 0; i <= 25; i++) {
                    expectedHeader.append("\ta").append(i);
                }
                expectedHeader.append("\tr\tr2\n");
                final String[][] groups = {{"a", "10", "1"}, {"c", "20", "2"}, {"b", "30", "3"}};
                for (String[] g : groups) {
                    expectedHeader.append(g[0]);
                    long val = Long.parseLong(g[1]);
                    for (int i = 0; i <= 25; i++) {
                        expectedHeader.append('\t').append(val);
                        val <<= 1;
                    }
                    expectedHeader.append('\t').append(g[2]).append('\t').append(g[2]).append('\n');
                }
                assertLegacyAndBatchExact(chained.toString(), expectedHeader.toString());

                // ORDER BY -sum must negate alias `-sum(v) AS sum` (giving +sum(v)), not match SELECT `-sum(v)`.
                assertLegacyAndBatchExact(
                        "SELECT k, -sum(v) AS sum, rank() OVER (ORDER BY sum(v)) r FROM t GROUP BY k ORDER BY -sum LIMIT 1",
                        "k\tsum\tr\na\t-10\t1\n"
                );
                assertLegacyAndBatchExact(
                        "SELECT k, -sum(v) AS sum, sum + 1 AS s2, rank() OVER (ORDER BY sum(v)) r FROM t GROUP BY k ORDER BY sum + 1 LIMIT 1",
                        "k\tsum\ts2\tr\nb\t-30\t-29\t3\n"
                );

                // HAVING referencing a SELECT alias beside window-over-aggregate.
                assertLegacyAndBatchExact(
                        "SELECT k, sum(v) + 1 AS s, rank() OVER (ORDER BY sum(v)) r FROM t GROUP BY k HAVING s > 15 ORDER BY k",
                        "k\ts\tr\nb\t31\t2\nc\t21\t1\n"
                );
                assertLegacyAndBatchExact(
                        "SELECT k, sum(v) AS s, rank() OVER (ORDER BY sum(v)) r FROM t GROUP BY k HAVING s > 15 ORDER BY k",
                        "k\ts\tr\nb\t30\t2\nc\t20\t1\n"
                );

                // SELECT DISTINCT with ORDER BY matching or computing over selected window/aggregate/alias expressions.
                assertLegacyAndBatchExact(
                        "SELECT DISTINCT k, rank() OVER (ORDER BY sum(v)) r FROM t GROUP BY k ORDER BY rank() OVER (ORDER BY sum(v))",
                        "k\tr\na\t1\nc\t2\nb\t3\n"
                );
                assertLegacyAndBatchExact(
                        "SELECT DISTINCT k, sum(v) + 1 AS p, rank() OVER (ORDER BY sum(v)) r FROM t GROUP BY k ORDER BY sum(v) + 1",
                        "k\tp\tr\na\t11\t1\nc\t21\t2\nb\t31\t3\n"
                );
                assertLegacyAndBatchExact(
                        "SELECT DISTINCT k, -sum(v) AS sum, rank() OVER (ORDER BY sum(v)) r FROM t GROUP BY k ORDER BY -sum",
                        "k\tsum\tr\na\t-10\t1\nc\t-20\t2\nb\t-30\t3\n"
                );
                assertLegacyAndBatchExact(
                        "SELECT DISTINCT k, sum(v) AS s, rank() OVER (ORDER BY sum(v)) r FROM t GROUP BY k ORDER BY sum(v) + 1",
                        "k\ts\tr\na\t10\t1\nc\t20\t2\nb\t30\t3\n"
                );
                assertLegacyAndBatchExact(
                        "SELECT DISTINCT k, -sum(v) AS sum, rank() OVER (ORDER BY sum(v)) r FROM t GROUP BY k ORDER BY sum(v) + 1",
                        "k\tsum\tr\na\t-10\t1\nc\t-20\t2\nb\t-30\t3\n"
                );
                assertLegacyAndBatchExact(
                        "SELECT DISTINCT k, rank() OVER (ORDER BY sum(v)) r FROM t GROUP BY k ORDER BY rank() OVER (ORDER BY sum(v)) + 1",
                        "k\tr\na\t1\nc\t2\nb\t3\n"
                );
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testOrderByAggregateBesideSameNameAliasWindowOverAggregate() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                // k='a': sum(v)=10, sum(w)=300; k='b': sum(v)=30, sum(w)=100; k='c': sum(v)=20, sum(w)=200
                execute("CREATE TABLE t (k SYMBOL, v LONG, w LONG)");
                execute("INSERT INTO t VALUES ('a', 4, 100), ('a', 6, 200), ('b', 10, 40), ('b', 20, 60), ('c', 20, 200)");
                execute("CREATE TABLE ab (a INT, b INT, v LONG)");
                execute("INSERT INTO ab VALUES (1, 30, 5), (2, 20, 15), (3, 10, 25)");

                // 1. Exact P1-22 reproducer: ORDER BY sum(v) LIMIT 1 must sort by sum(v) (10 < 20 < 30 -> 'a'),
                // NOT by alias `-sum(v) AS sum` (-30 < -20 < -10 -> 'b').
                assertLegacyAndBatchExact(
                        "SELECT k, -sum(v) AS sum, rank() OVER (ORDER BY sum(v)) r FROM t GROUP BY k ORDER BY sum(v) LIMIT 1",
                        "k\tsum\tr\na\t-10\t1\n"
                );

                // Full ascending and descending order by aggregate sum(v).
                assertLegacyAndBatchExact(
                        "SELECT k, -sum(v) AS sum, rank() OVER (ORDER BY sum(v)) r FROM t GROUP BY k ORDER BY sum(v)",
                        "k\tsum\tr\na\t-10\t1\nc\t-20\t2\nb\t-30\t3\n"
                );
                assertLegacyAndBatchExact(
                        "SELECT k, -sum(v) AS sum, rank() OVER (ORDER BY sum(v)) r FROM t GROUP BY k ORDER BY sum(v) DESC LIMIT 1",
                        "k\tsum\tr\nb\t-30\t3\n"
                );

                // 2. Explicit ORDER BY alias `sum` and ordinal `2` MUST still sort by `-sum(v) AS sum` (-30 -> 'b').
                assertLegacyAndBatchExact(
                        "SELECT k, -sum(v) AS sum, rank() OVER (ORDER BY sum(v)) r FROM t GROUP BY k ORDER BY sum LIMIT 1",
                        "k\tsum\tr\nb\t-30\t3\n"
                );
                assertLegacyAndBatchExact(
                        "SELECT k, -sum(v) AS sum, rank() OVER (ORDER BY sum(v)) r FROM t GROUP BY k ORDER BY 2 LIMIT 1",
                        "k\tsum\tr\nb\t-30\t3\n"
                );

                // 3. Expressions in ORDER BY using sum(v) vs alias sum.
                assertLegacyAndBatchExact(
                        "SELECT k, -sum(v) AS sum, rank() OVER (ORDER BY sum(v)) r FROM t GROUP BY k ORDER BY sum(v) + 1 LIMIT 1",
                        "k\tsum\tr\na\t-10\t1\n"
                );
                assertLegacyAndBatchExact(
                        "SELECT k, -sum(v) AS sum, rank() OVER (ORDER BY sum(v)) r FROM t GROUP BY k ORDER BY sum + 1 LIMIT 1",
                        "k\tsum\tr\nb\t-30\t3\n"
                );

                // 4. Window output itself aliased as `sum`, ORDER BY sum(v) still sorts by aggregate sum(v).
                assertLegacyAndBatchExact(
                        "SELECT k, -sum(v) AS neg_s, rank() OVER (ORDER BY sum(v) DESC) AS sum FROM t GROUP BY k ORDER BY sum(v) LIMIT 1",
                        "k\tneg_s\tsum\na\t-10\t3\n"
                );

                // 5. Multiple ORDER BY keys mixing direct aggregate column id and expressions with computed alias (both orders).
                assertLegacyAndBatchExact(
                        "SELECT k, -sum(v) AS sum, rank() OVER (ORDER BY sum(v)) + 10 AS r2 FROM t GROUP BY k ORDER BY r2 % 2, sum(v)",
                        "k\tsum\tr2\nc\t-20\t12\na\t-10\t11\nb\t-30\t13\n"
                );
                assertLegacyAndBatchExact(
                        "SELECT k, -sum(v) AS sum, rank() OVER (ORDER BY sum(v)) + 10 AS r2 FROM t GROUP BY k ORDER BY r2 % 2, sum(v) + 1",
                        "k\tsum\tr2\nc\t-20\t12\na\t-10\t11\nb\t-30\t13\n"
                );
                assertLegacyAndBatchExact(
                        "SELECT k, -sum(v) AS sum, rank() OVER (ORDER BY sum(v)) + 10 AS r2 FROM t GROUP BY k ORDER BY r2 + sum(v) LIMIT 1",
                        "k\tsum\tr2\na\t-10\t11\n"
                );
                assertLegacyAndBatchExact(
                        "SELECT k, -sum(v) AS sum, rank() OVER (ORDER BY sum(v)) + 10 AS r2 FROM t GROUP BY k ORDER BY sum(v), r2 + 1",
                        "k\tsum\tr2\na\t-10\t11\nc\t-20\t12\nb\t-30\t13\n"
                );

                // 6. Multiple aggregates of the same function name beside aliases `sum` and `sum1`.
                assertLegacyAndBatchExact(
                        "SELECT k, -sum(v) AS sum, -sum(w) AS sum1, rank() OVER (ORDER BY sum(v)) r FROM t GROUP BY k ORDER BY sum(w) LIMIT 1",
                        "k\tsum\tsum1\tr\nb\t-30\t-100\t3\n"
                );

                // 7. Qualified grouping key `ab.a` in ORDER BY beside colliding SELECT alias `b AS a` (vs bare alias `ORDER BY a`).
                assertLegacyAndBatchExact(
                        "SELECT b AS a, -a AS b, rank() OVER (ORDER BY sum(v)) r FROM ab GROUP BY ab.a, ab.b ORDER BY ab.a LIMIT 1",
                        "a\tb\tr\n30\t-1\t1\n"
                );
                assertLegacyAndBatchExact(
                        "SELECT b AS a, -a AS b, rank() OVER (ORDER BY sum(v)) r FROM ab GROUP BY ab.a, ab.b ORDER BY a LIMIT 1",
                        "a\tb\tr\n10\t-3\t3\n"
                );

                // 8. With HAVING, SELECT DISTINCT (both valid and unselected ORDER BY aggregate rejection), NULLs, and SUBSAMPLE lttb.
                assertLegacyAndBatchExact(
                        "SELECT k, -sum(v) AS sum, rank() OVER (ORDER BY sum(v)) r FROM t GROUP BY k HAVING count() > 0 ORDER BY sum(v) LIMIT 1",
                        "k\tsum\tr\na\t-10\t1\n"
                );
                assertLegacyAndBatchExact(
                        "SELECT DISTINCT k, -sum(v) AS sum, sum(v) AS pos_sum, rank() OVER (ORDER BY sum(v)) r FROM t GROUP BY k ORDER BY sum(v) LIMIT 1",
                        "k\tsum\tpos_sum\tr\na\t-10\t10\t1\n"
                );
                // Unselected aggregate in SELECT DISTINCT ORDER BY must fail with orderNotSelected at exact position.
                final String distinctUnselected = "SELECT DISTINCT k, -sum(v) AS sum, rank() OVER (ORDER BY sum(v)) r FROM t GROUP BY k ORDER BY sum(v)";
                for (QueryEngine eng : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    assertEngineFails(eng, distinctUnselected, distinctUnselected.lastIndexOf("sum(v)"), "ORDER BY expressions must appear in select list");
                }
                // NULL values in sum(v) beside same-name alias.
                execute("CREATE TABLE t_null (k SYMBOL, v LONG)");
                execute("INSERT INTO t_null VALUES ('a', NULL), ('b', 10), ('c', 20)");
                assertLegacyAndBatchExact(
                        "SELECT k, -sum(v) AS sum, rank() OVER (ORDER BY sum(v)) r FROM t_null GROUP BY k ORDER BY sum(v)",
                        "k\tsum\tr\na\tnull\t1\nb\t-10\t2\nc\t-20\t3\n"
                );
                // SUBSAMPLE lttb + window-over-aggregate: exercises OrderBinder ordering != null with both direct sum(v) and compound sum(v) + 1 vs alias sum + 1.
                execute("CREATE TABLE ts_agg (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO ts_agg VALUES ('2024-01-01T00:00:00.000000Z', 30), ('2024-01-01T01:00:00.000000Z', 10), ('2024-01-01T02:00:00.000000Z', 20), ('2024-01-01T03:00:00.000000Z', 40)");
                assertLegacyAndBatchExact(
                        "SELECT ts, -sum(v) AS sum, rank() OVER (ORDER BY sum(v)) r FROM ts_agg GROUP BY ts SUBSAMPLE lttb(r, 2) ORDER BY sum(v) LIMIT 1",
                        "ts\tsum\tr\n2024-01-01T00:00:00.000000Z\t-30\t3\n"
                );
                assertLegacyAndBatchExact(
                        "SELECT ts, -sum(v) AS sum, rank() OVER (ORDER BY sum(v)) r FROM ts_agg GROUP BY ts SUBSAMPLE lttb(r, 2) ORDER BY sum(v) + 1 LIMIT 1",
                        "ts\tsum\tr\n2024-01-01T00:00:00.000000Z\t-30\t3\n"
                );
                assertLegacyAndBatchExact(
                        "SELECT ts, -sum(v) AS sum, rank() OVER (ORDER BY sum(v)) r FROM ts_agg GROUP BY ts SUBSAMPLE lttb(r, 2) ORDER BY sum + 1 LIMIT 1",
                        "ts\tsum\tr\n2024-01-01T03:00:00.000000Z\t-40\t4\n"
                );
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testPrunedGroupingKeyWithSubqueryAndFusedGroups() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t AS (SELECT x::INT v, (x % 3)::INT k FROM long_sequence(20))");
                execute("CREATE TABLE t_one AS (SELECT 10::INT v FROM long_sequence(5))");
                execute("CREATE TABLE t_empty (v INT, k INT)");

                // Exact P1-28 reproducers:
                // 1) count() over GROUP BY (v > (SELECT 6)) -> countedGroups (parallel) and serial count-over-groups
                // 2) sum(n) over GROUP BY (v > (SELECT 6)) -> fusedGroups / matchFusedOuterAgg
                // 3) ORDER BY n DESC LIMIT 2 over GROUP BY (v > (SELECT 6)) -> fusedGroups / matchFusedTopN
                final String countSql = "SELECT count() c FROM (SELECT v > (SELECT 6) p, count() n FROM t GROUP BY 1)";
                final String sumSql = "SELECT sum(n) s FROM (SELECT v > (SELECT 6) p, count() n FROM t GROUP BY 1)";
                final String topNSql = "SELECT p, n FROM (SELECT v > (SELECT 6) p, count() n FROM t GROUP BY 1) ORDER BY n DESC LIMIT 2";
                final String oneGroupSql = "SELECT count() c FROM (SELECT v > (SELECT 6) p, count() n FROM t_one GROUP BY 1)";
                final String emptySql = "SELECT count() c FROM (SELECT v > (SELECT 6) p, count() n FROM t_empty GROUP BY 1)";
                final String aggFilterSubquerySql = "SELECT sum(n) s FROM (SELECT k, count() FILTER (WHERE v > (SELECT 6)) n FROM t GROUP BY k)";

                final String topNPrunedKeySql = "SELECT n FROM (SELECT v > (SELECT 6) p, count() n FROM t GROUP BY 1) ORDER BY n DESC LIMIT 2";
                final String ctePrunedSql = "WITH g AS (SELECT v > (SELECT 6) p, count() n FROM t GROUP BY 1) SELECT count() c FROM g";
                final String twoSubqKeySql = "SELECT count() c FROM (SELECT (v > (SELECT 6) AND v < (SELECT 15)) p, count() n FROM t GROUP BY 1)";
                execute("CREATE TABLE t_null_v (v INT)");
                execute("INSERT INTO t_null_v VALUES (NULL), (5), (10)");
                final String nullKeySql = "SELECT count() c FROM (SELECT v > (SELECT 6) p, count() n FROM t_null_v GROUP BY 1)";
                execute("CREATE VIEW v_pruned AS (SELECT v > (SELECT 6) p, count() n FROM t GROUP BY 1)");
                final String viewPrunedSql = "SELECT count() c FROM v_pruned";

                // Verify both serial (1 worker) and parallel (4 workers) execution paths.
                for (int workers : new int[]{1, 4}) {
                    try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, workers).with(sqlExecutionContext.getSecurityContext())) {
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        TestUtils.assertEquals("workers=" + workers + " count", "c\n2\n", runSqlWithCtx(ctx, countSql));
                        TestUtils.assertEquals("workers=" + workers + " sum", "s\n20\n", runSqlWithCtx(ctx, sumSql));
                        TestUtils.assertEquals("workers=" + workers + " topN", "p\tn\ntrue\t14\nfalse\t6\n", runSqlWithCtx(ctx, topNSql));
                        TestUtils.assertEquals("workers=" + workers + " topNPrunedKey", "n\n14\n6\n", runSqlWithCtx(ctx, topNPrunedKeySql));
                        TestUtils.assertEquals("workers=" + workers + " ctePruned", "c\n2\n", runSqlWithCtx(ctx, ctePrunedSql));
                        TestUtils.assertEquals("workers=" + workers + " viewPruned", "c\n2\n", runSqlWithCtx(ctx, viewPrunedSql));
                        TestUtils.assertEquals("workers=" + workers + " twoSubqKey", "c\n2\n", runSqlWithCtx(ctx, twoSubqKeySql));
                        TestUtils.assertEquals("workers=" + workers + " nullKey", "c\n2\n", runSqlWithCtx(ctx, nullKeySql));
                        TestUtils.assertEquals("workers=" + workers + " oneGroup", "c\n1\n", runSqlWithCtx(ctx, oneGroupSql));
                        TestUtils.assertEquals("workers=" + workers + " empty", "c\n0\n", runSqlWithCtx(ctx, emptySql));
                        TestUtils.assertEquals("workers=" + workers + " aggFilter", "s\n14\n", runSqlWithCtx(ctx, aggFilterSubquerySql));

                        // Verify EXPLAIN shows Subquery #1 and does not trip subquery-claim assertions.
                        TestUtils.assertContains(runSqlWithCtx(ctx, "EXPLAIN " + countSql), "Subquery #1");
                        TestUtils.assertContains(runSqlWithCtx(ctx, "EXPLAIN " + sumSql), "Subquery #1");
                        TestUtils.assertContains(runSqlWithCtx(ctx, "EXPLAIN " + topNSql), "Subquery #1");

                        // Verify reusing a compiled factory across multiple executions (cached plan path).
                        try (RecordCursorFactory factory = select(countSql, ctx)) {
                            for (int pass = 0; pass < 2; pass++) {
                                final StringSink out = new StringSink();
                                try (RecordCursor cursor = factory.getCursor(ctx)) {
                                    CursorPrinter.println(cursor, factory.getMetadata(), out);
                                }
                                TestUtils.assertEquals("workers=" + workers + " cached pass " + pass, "c\n2\n", out);
                            }
                        }
                    }
                }

                // Two-pass cursor verification on every query under BATCH.
                assertBatchExact(countSql, "c\n2\n");
                assertBatchExact(sumSql, "s\n20\n");
                assertBatchExact(topNSql, "p\tn\ntrue\t14\nfalse\t6\n");
                assertBatchExact(oneGroupSql, "c\n1\n");
                assertBatchExact(emptySql, "c\n0\n");
                assertBatchExact(aggFilterSubquerySql, "s\n14\n");
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testReadCsvCachedPlanInvalidatesOnFileReplacement() throws Exception {
        assertMemoryLeak(() -> {
            final String file = "cached_plan_swap.csv";
            final Path target = Path.of(root, file);
            final Path staging = Path.of(root, "cached_plan_swap.tmp");

            // 1. Atomic rename replacement with identical size and swapped columns: id,price,qty -> id,qty,price.
            final String v1 = "id,price,qty\n1,10,3\n";
            final String v2 = "id,qty,price\n1,3,10\n";
            Assert.assertEquals(v1.length(), v2.length());

            for (QueryEngine eng : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                final String[] modes = eng == QueryEngine.LEGACY ? new String[]{"mmap"} : ALL_CSV_MODES;
                for (String mode : modes) {
                    writeCsv(file, v1);
                    final QueryEngine prev = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(eng);
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                    try {
                        final String sql = "SELECT id, price, qty FROM read_csv('" + file + "')";
                        try (RecordCursorFactory factory = select(sql)) {
                            // First open: original file.
                            TestUtils.assertEquals("id\tprice\tqty\n1\t10\t3\n", readAll(factory));
                            // Second open on unchanged file: cached plan stays valid!
                            TestUtils.assertEquals("id\tprice\tqty\n1\t10\t3\n", readAll(factory));

                            // Atomically replace file (new inode, identical byte size) with swapped column order.
                            Files.writeString(staging, v2, StandardCharsets.UTF_8);
                            Files.move(staging, target, StandardCopyOption.REPLACE_EXISTING);

                            // Cached plan MUST throw TableReferenceOutOfDateException.
                            assertCursorOutOfDate(factory, eng + "/" + mode + " rename swap");
                        }

                        // Recompiled plan reads the new column order accurately.
                        TestUtils.assertEquals(
                                eng + "/" + mode + " recompiled swap",
                                "id\tprice\tqty\n1\t10\t3\n",
                                runSql(eng, sql)
                        );

                        // 2. Replace with headerless file (different size/content): old plan must invalidate so first row is not lost.
                        final String countSql = "SELECT count(*) c FROM read_csv('" + file + "')";
                        try (RecordCursorFactory factory = select(countSql)) {
                            TestUtils.assertEquals("c\n1\n", readAll(factory));
                            writeCsv(file, "1,10,3\n2,20,6\n3,30,9\n");
                            assertCursorOutOfDate(factory, eng + "/" + mode + " headerless replacement");
                        }
                        TestUtils.assertEquals(eng + "/" + mode + " recompiled headerless", "c\n3\n", runSql(eng, countSql));

                        // 3. Empty file (explicit schema) replaced by populated file, AND non-empty -> empty -> cached plan invalidates.
                        writeCsv(file, "");
                        final String explicitSql = "SELECT count(*) c FROM read_csv('" + file + "', ',', true, 'id LONG, price LONG, qty LONG')";
                        try (RecordCursorFactory factory = select(explicitSql)) {
                            TestUtils.assertEquals("c\n0\n", readAll(factory));
                            writeCsv(file, "id,price,qty\n1,10,3\n2,20,6\n");
                            assertCursorOutOfDate(factory, eng + "/" + mode + " empty-to-nonempty");
                        }
                        TestUtils.assertEquals(eng + "/" + mode + " recompiled nonempty", "c\n2\n", runSql(eng, explicitSql));

                        try (RecordCursorFactory factory = select(explicitSql)) {
                            TestUtils.assertEquals("c\n2\n", readAll(factory));
                            writeCsv(file, "");
                            assertCursorOutOfDate(factory, eng + "/" + mode + " nonempty-to-empty");
                        }
                        TestUtils.assertEquals(eng + "/" + mode + " recompiled empty", "c\n0\n", runSql(eng, explicitSql));

                        // 4. Same-size IN-PLACE overwrite with identical mtime (simulating same OS clock tick on Linux/Windows):
                        // prefix content fingerprint MUST still invalidate the cached plan!
                        writeCsv(file, v1);
                        final FileTime frozenMtime = Files.getLastModifiedTime(target);
                        try (RecordCursorFactory factory = select(sql)) {
                            TestUtils.assertEquals("id\tprice\tqty\n1\t10\t3\n", readAll(factory));
                            Files.writeString(target, v2, StandardCharsets.UTF_8);
                            Files.setLastModifiedTime(target, frozenMtime);
                            assertCursorOutOfDate(factory, eng + "/" + mode + " in-place same-size same-mtime swap");
                        }
                        TestUtils.assertEquals(
                                eng + "/" + mode + " recompiled in-place swap",
                                "id\tprice\tqty\n1\t10\t3\n",
                                runSql(eng, sql)
                        );
                    } finally {
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                        sqlExecutionContext.setQueryEngine(prev);
                    }
                }
            }
        });
    }

    @Test
    public void testReadCsvUnterminatedHeaderQuoteThrowsAcrossAllModes() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Exact P0-15 reproducer 1: >256 KiB file with odd quote in header `id,size "` + explicit schema.
            final StringBuilder big = new StringBuilder(300_000);
            big.append("id,size \"\n");
            for (int i = 1; i <= 25_000; i++) {
                big.append(i).append(",item_").append(i).append('\n');
            }
            Assert.assertTrue("file must exceed 256 KiB sniff sample", big.length() > 262_144);
            writeCsv("hbig.csv", big.toString());
            assertCsvFailsAllModes(
                    "SELECT count(*) FROM read_csv('hbig.csv', ',', true, 'id LONG, size VARCHAR')",
                    "unterminated quoted field in CSV header"
            );

            // 2. Exact P0-15 reproducer 2: small file with mid-field odd quote in header + quoted field in data (no schema and explicit schema).
            writeCsv("hquote_small.csv", "id,t\"t\n1,abc\n2,\"d,ef\"\n");
            assertCsvFailsAllModes("SELECT * FROM read_csv('hquote_small.csv')", "unterminated quoted field in CSV header");
            assertCsvFailsAllModes(
                    "SELECT * FROM read_csv('hquote_small.csv', ',', true, 'id LONG, size VARCHAR')",
                    "unterminated quoted field in CSV header"
            );

            // 3. Mid-field odd quote in header PLUS a second stray quote in data (even total file quote parity!): still rejected!
            writeCsv("hquote_even_total.csv", "id,t\"t\n1,abc\n2,\"d,ef\"\n3,5\" pipe\n");
            assertCsvFailsAllModes("SELECT * FROM read_csv('hquote_even_total.csv')", "unterminated quoted field in CSV header");

            // 4. Unclosed opening quote in header (small and >256 KiB, with and without trailing data).
            writeCsv("hquote_open.csv", "id,\"unclosed\n1,abc\n2,def\n");
            assertCsvFailsAllModes(
                    "SELECT * FROM read_csv('hquote_open.csv', ',', true, 'id LONG, size VARCHAR')",
                    "unterminated quoted field in CSV header"
            );
            writeCsv("hquote_only_open.csv", "id,\"unclosed");
            assertCsvFailsAllModes(
                    "SELECT * FROM read_csv('hquote_only_open.csv', ',', true, 'id LONG, size VARCHAR')",
                    "unterminated quoted field in CSV header"
            );

            // 5. >256 KiB properly opened quoted header that NEVER closes before EOF -> runtime throws across all modes.
            final StringBuilder hugeUnclosed = new StringBuilder(300_000);
            hugeUnclosed.append("id,\"");
            for (int i = 0; i < 280_000; i++) {
                hugeUnclosed.append('a');
            }
            hugeUnclosed.append("\n1,abc\n");
            writeCsv("hbig_unclosed.csv", hugeUnclosed.toString());
            assertCsvFailsAllModes(
                    "SELECT count(*) FROM read_csv('hbig_unclosed.csv', ',', true, 'id LONG, size VARCHAR')",
                    "unterminated quoted field in CSV header"
            );

            // 6. >256 KiB properly opened quoted header that DOES close -> succeeds and returns the data row!
            final StringBuilder hugeClosed = new StringBuilder(300_000);
            hugeClosed.append("id,\"");
            for (int i = 0; i < 280_000; i++) {
                hugeClosed.append('a');
            }
            hugeClosed.append("\"\n1,abc\n");
            writeCsv("hbig_closed.csv", hugeClosed.toString());
            assertCsvAllModesExact(
                    "SELECT id, size FROM read_csv('hbig_closed.csv', ',', true, 'id LONG, size VARCHAR')",
                    "id\tsize\n1\tabc\n"
            );

            // 7. Valid header-only files without trailing newline MUST still return 0 rows cleanly.
            writeCsv("hdr_no_nl.csv", "id,name");
            assertCsvAllModesExact(
                    "SELECT * FROM read_csv('hdr_no_nl.csv', ',', true, 'id LONG, name VARCHAR')",
                    "id\tname\n"
            );
            writeCsv("hdr_quoted_no_nl.csv", "\"id\",\"name\"");
            assertCsvAllModesExact(
                    "SELECT * FROM read_csv('hdr_quoted_no_nl.csv', ',', true, 'id LONG, name VARCHAR')",
                    "id\tname\n"
            );
            // 8. UTF-8 BOM + malformed header, trailing text after closing quote, headerless auto-detect malformed quote,
            // and >256 KiB unclosed header followed by a stray mid-field quote (even total parity).
            writeCsv("hdr_bom_bad.csv", "\uFEFFid,t\"t\n1,abc\n2,\"d,ef\"\n");
            assertCsvFailsAllModes(
                    "SELECT * FROM read_csv('hdr_bom_bad.csv', ',', true, 'id LONG, size VARCHAR')",
                    "unterminated quoted field in CSV header"
            );
            writeCsv("hdr_trail_text.csv", "id,\"col\"extra\n1,abc\n2,\"d,ef\"\n");
            assertCsvFailsAllModes(
                    "SELECT * FROM read_csv('hdr_trail_text.csv', ',', true, 'id LONG, size VARCHAR')",
                    "unterminated quoted field in CSV header"
            );
            writeCsv("headerless_bad_quote.csv", "1,\"unclosed\n2,abc\n");
            assertCsvFailsAllModes("SELECT * FROM read_csv('headerless_bad_quote.csv')", "unterminated quoted field in CSV");

            final StringBuilder hugeUnclosedWithStray = new StringBuilder(300_000);
            hugeUnclosedWithStray.append("id,\"");
            for (int i = 0; i < 280_000; i++) {
                hugeUnclosedWithStray.append('a');
            }
            hugeUnclosedWithStray.append("\n20000,5\" pipe\n20001,ok\n");
            writeCsv("hbig_unclosed_stray.csv", hugeUnclosedWithStray.toString());
            assertCsvFailsAllModes(
                    "SELECT count(*) FROM read_csv('hbig_unclosed_stray.csv', ',', true, 'id LONG, size VARCHAR')",
                    "unterminated quoted field in CSV header"
            );

            // 9. Valid >256 KiB semicolon-delimited file queried with auto-delimiter must NOT falsely blame "unterminated quoted field in CSV header".
            final StringBuilder semiBig = new StringBuilder(300_000);
            semiBig.append("\"col1\";\"");
            for (int i = 0; i < 280_000; i++) {
                semiBig.append('b');
            }
            semiBig.append("\"\n1;2\n");
            writeCsv("hbig_semi_valid.csv", semiBig.toString());
            assertCsvAllModesExact(
                    "SELECT col1 FROM read_csv('hbig_semi_valid.csv', ';', true, 'col1 LONG, col2 LONG')",
                    "col1\n1\n"
            );
            assertCsvFailsAllModes("SELECT * FROM read_csv('hbig_semi_valid.csv')", "could not parse any complete row from CSV sample");

            // 10. Multi-worker read_csv with small LIMIT (P1-47 openReaders guard) returns exact rows cleanly.
            final StringBuilder quotedMulti = new StringBuilder(1_000_000);
            quotedMulti.append("id,label\n");
            for (int i = 1; i <= 25_000; i++) {
                quotedMulti.append(i).append(",\"row_").append(i).append(",val\"\n");
            }
            writeCsv("quoted_limit.csv", quotedMulti.toString());
            try (SqlExecutionContextImpl parCtx = new SqlExecutionContextImpl(engine, 4).with(sqlExecutionContext.getSecurityContext())) {
                parCtx.setQueryEngine(QueryEngine.BATCH);
                TestUtils.assertEquals(
                        "id\tlabel\n1\trow_1,val\n2\trow_2,val\n3\trow_3,val\n4\trow_4,val\n5\trow_5,val\n",
                        runSqlWithCtx(parCtx, "SELECT id, label FROM read_csv('quoted_limit.csv') LIMIT 5")
                );
            }
        });
    }

    @Test
    public void testReadCsvPrefixIoErrorThrowsCairoException() throws Exception {
        final AtomicBoolean isFailRead = new AtomicBoolean();
        final TestFilesFacadeImpl faultFf = new TestFilesFacadeImpl() {
            @Override
            public long read(long fd, long buf, long len, long offset) {
                if (isFailRead.get() && offset == 0) {
                    return -1;
                }
                return super.read(fd, buf, len, offset);
            }
        };
        assertMemoryLeak(faultFf, () -> {
            writeCsv("io_err.csv", "id,val\n1,10\n2,20\n");
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
                try (RecordCursorFactory factory = select("SELECT id, val FROM read_csv('io_err.csv')")) {
                    isFailRead.set(true);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        // Trigger scan execution (open happens on cursor / first fetch).
                        while (cursor.hasNext()) {
                            cursor.getRecord();
                        }
                        Assert.fail("expected CairoException on prefix read failure");
                    } catch (TableReferenceOutOfDateException e) {
                        Assert.fail("OS read error must not be misclassified as TableReferenceOutOfDateException: " + e);
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "could not read CSV prefix");
                    } finally {
                        isFailRead.set(false);
                    }
                    // Recovery: the same compiled factory must still succeed once I/O recovers.
                    TestUtils.assertEquals("id\tval\n1\t10\n2\t20\n", readAll(factory));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    private void assertBatchExact(String sql, String expected) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            assertQuery(sql).noLeakCheck().noRandomAccess().sizeMayVary().returns(expected);
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private void assertBatchFails(String sql, int expectedPosition, String expectedMsg) {
        assertEngineFails(QueryEngine.BATCH, sql, expectedPosition, expectedMsg);
    }

    private void assertEngineFails(QueryEngine engineMode, String sql, int expectedPosition, String expectedMsg) {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(engineMode);
        try {
            printSql(sql, new StringSink());
            Assert.fail("expected failure in " + engineMode + " for: " + sql);
        } catch (SqlException e) {
            TestUtils.assertContains(engineMode + ": " + e.getFlyweightMessage(), e.getFlyweightMessage(), expectedMsg);
            Assert.assertEquals(engineMode + " error position for: " + sql, expectedPosition, e.getPosition());
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private void assertCtasParity(String baseTable, String selectSql, String expected, boolean isWal) throws Exception {
        for (QueryEngine eng : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
            final String tbl = baseTable + "_" + eng.name().toLowerCase();
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(eng);
            try {
                if (isWal) {
                    execute("CREATE TABLE " + tbl + " AS (" + selectSql + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
                    drainWalQueue();
                    TestUtils.assertEquals(eng + " WAL CTAS " + selectSql, expected, runSql(eng, "SELECT y FROM " + tbl));
                } else {
                    execute("CREATE TABLE " + tbl + " AS (" + selectSql + ")");
                    TestUtils.assertEquals(eng + " CTAS " + selectSql, expected, runSql(eng, "SELECT * FROM " + tbl));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        }
    }

    private void assertCsvAllModesExact(String sql, String expected) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            TestUtils.assertEquals("LEGACY: " + sql, expected, runSql(QueryEngine.LEGACY, sql));
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            for (String mode : ALL_CSV_MODES) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                TestUtils.assertEquals("BATCH(" + mode + "): " + sql, expected, runSql(QueryEngine.BATCH, sql));
            }
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private void assertCsvFailsAllModes(String sql, String expectedMsg) {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            assertExecutionFails(sql, expectedMsg, "LEGACY");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            for (String mode : ALL_CSV_MODES) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                assertExecutionFails(sql, expectedMsg, "BATCH(" + mode + ")");
            }
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private void assertCursorOutOfDate(RecordCursorFactory factory, String label) throws Exception {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                // drain to force open if lazy
            }
            Assert.fail("expected TableReferenceOutOfDateException for " + label);
        } catch (TableReferenceOutOfDateException expected) {
            // expected
        }
    }

    private void assertExecutionFails(String sql, String expectedMsg, String label) {
        try {
            printSql(sql, new StringSink());
            Assert.fail("expected error in " + label + " for: " + sql);
        } catch (SqlException | CairoException e) {
            TestUtils.assertContains(label + ": " + e.getFlyweightMessage(), e.getFlyweightMessage(), expectedMsg);
        } catch (Exception e) {
            Assert.fail("unexpected exception type in " + label + ": " + e);
        }
    }

    private void assertLegacyAndBatchExact(String sql, String expected) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            assertQuery(sql).noLeakCheck().sizeMayVary().returns(expected);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            assertQuery(sql).noLeakCheck().noRandomAccess().sizeMayVary().returns(expected);
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private String readAll(RecordCursorFactory factory) throws Exception {
        final StringSink out = new StringSink();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), out);
        }
        return out.toString();
    }

    private String runSql(QueryEngine engineMode, String sql) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(engineMode);
        try {
            final StringSink out = new StringSink();
            printSql(sql, out);
            return out.toString();
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private String runSqlWithCtx(SqlExecutionContextImpl ctx, String sql) throws Exception {
        final StringSink out = new StringSink();
        try (RecordCursorFactory factory = select(sql, ctx)) {
            try (RecordCursor cursor = factory.getCursor(ctx)) {
                CursorPrinter.println(cursor, factory.getMetadata(), out);
            }
        }
        return out.toString();
    }

    private void writeCsv(String fileName, String content) throws Exception {
        Files.writeString(Path.of(root, fileName), content, StandardCharsets.UTF_8);
    }
}
