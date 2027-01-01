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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Comprehensive deterministic tests for Batch-only OLAP optimiser rewrites, wide-payload join
 * deferral, Top-K pushdown, rank() Top-K with ties, volatile materialized CTE sharing with
 * timestamp preservation, build-side fixes, and linear scaling under PLAN_PARANOIA_MODE.
 */
public class BatchGeneralOptimiserRewritesTest extends AbstractCairoTest {

    @Test
    public void testDisjunctionFactoringDeepOrAndLinearScaling() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t (id INT, a INT, v INT)");
                execute("CREATE TABLE u (id INT, a INT, v INT)");
                execute("INSERT INTO t SELECT x::INT, (x % 50)::INT, (x * 3)::INT FROM long_sequence(100)");
                execute("INSERT INTO u SELECT x::INT, (x % 50)::INT, (x * 5)::INT FROM long_sequence(100)");

                // 1. Deep factored disjunction over a join: compiles without StackOverflowError in both engines.
                final StringBuilder orSql = new StringBuilder("SELECT count() FROM t JOIN u ON (");
                for (int i = 1; i <= 400; i++) {
                    if (i > 1) {
                        orSql.append(" OR ");
                    }
                    orSql.append("(t.a = u.a AND t.id = ").append(i).append(')');
                }
                orSql.append(')');
                final String deepOr = orSql.toString();
                TestUtils.assertEquals("count\n200\n", runSql(QueryEngine.BATCH, deepOr));

                // 2. Linear scaling of SqlOptimiser shared-producer isolation across many chained MATERIALIZED CTEs.
                final StringBuilder cteSql = new StringBuilder("WITH c0 AS MATERIALIZED (SELECT a, sum(v) s FROM t GROUP BY a)");
                for (int i = 1; i <= 12; i++) {
                    cteSql.append(", c").append(i)
                            .append(" AS MATERIALIZED (SELECT a, s + ").append(i)
                            .append(" s FROM c").append(i - 1)
                            .append(" WHERE a >= ").append(i).append(')');
                }
                cteSql.append(" SELECT count(), sum(x.s + y.s) FROM c12 x JOIN c12 y ON x.a = y.a");
                final String chainedCte = cteSql.toString();
                TestUtils.assertEquals("count\tsum\n38\t31236\n", runSql(QueryEngine.BATCH, chainedCte));
                TestUtils.assertContains(explainSql(QueryEngine.BATCH, chainedCte), "Shared Read");

                // 3. Linear deduplication of many identical EXISTS predicates in SemiJoinPlacement (correlated EXISTS is BATCH-only).
                final StringBuilder semiSql = new StringBuilder("SELECT count() FROM t WHERE ");
                for (int i = 0; i < 20; i++) {
                    if (i > 0) {
                        semiSql.append(" AND ");
                    }
                    semiSql.append("EXISTS (SELECT 1 FROM u WHERE u.a = t.a AND u.v > 20)");
                }
                final String dupSemi = semiSql.toString();
                TestUtils.assertEquals("count\n100\n", runSql(QueryEngine.BATCH, dupSemi));
                final String dupSemiPlan = explainSql(QueryEngine.BATCH, dupSemi);
                Assert.assertEquals("expected duplicate SEMI steps to be collapsed to 1 in:\n" + dupSemiPlan,
                        1, countOccurrences(dupSemiPlan, "Semi"));
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testExistsLimitAndUncorrelatedExistsUnderOr() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE d (id INT, a INT)");
                execute("CREATE TABLE u (k INT, y INT, c VARCHAR)");
                execute("INSERT INTO d VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, NULL)");
                execute("INSERT INTO u VALUES (1, 15, '10'), (1, 25, '20'), (2, 5, 'bad'), (3, 35, '30'), (4, NULL, '40')");

                // 1. EXISTS (... ORDER BY ... LIMIT 1) with constant projection SELECT 1 drops both LIMIT and Sort on BATCH.
                final String qExistsLimitSort = "SELECT id FROM d WHERE EXISTS (SELECT 1 FROM u WHERE u.k = d.id ORDER BY u.y DESC LIMIT 1) ORDER BY id";
                final String expectedExistsLimit = "id\n1\n2\n3\n4\n";
                TestUtils.assertEquals(expectedExistsLimit, runSql(QueryEngine.BATCH, qExistsLimitSort));
                final String batchPlan = explainSql(QueryEngine.BATCH, qExistsLimitSort);
                Assert.assertFalse("BATCH should not rank with Window for EXISTS (.. LIMIT 1):\n" + batchPlan,
                        batchPlan.contains("Window"));
                // Only outer ORDER BY id sort should remain; inner u.y DESC sort must be dropped.
                Assert.assertEquals("expected only outer sort in:\n" + batchPlan, 1, countOccurrences(batchPlan, "Sort"));

                // LEGACY LATERAL LIMIT 1 check (Decorrelation runs on LEGACY for LATERAL; must remain untouched).
                final String qLateralLimit = "SELECT d.id, l.y FROM d LEFT JOIN LATERAL (SELECT u.y FROM u WHERE u.k = d.id ORDER BY u.y DESC LIMIT 1) l ON true ORDER BY d.id";
                final String expectedLateralLimit = "id\ty\n1\t25\n2\t5\n3\t35\n4\tnull\n5\tnull\n";
                TestUtils.assertEquals(expectedLateralLimit, runSql(QueryEngine.LEGACY, qLateralLimit));
                TestUtils.assertEquals(expectedLateralLimit, runSql(QueryEngine.BATCH, qLateralLimit));
                TestUtils.assertContains(explainSql(QueryEngine.LEGACY, qLateralLimit), "Window");

                // 2. Pure-inequality EXISTS with LIMIT 1 strips LIMIT 1 and rewrites to scalar max(u.y) comparison on BATCH.
                final String qRangeExistsLimit = "SELECT id FROM d WHERE EXISTS (SELECT 1 FROM u WHERE u.y > d.a LIMIT 1) ORDER BY id";
                TestUtils.assertEquals("id\n1\n2\n3\n", runSql(QueryEngine.BATCH, qRangeExistsLimit));
                final String rangeBatchPlan = explainSql(QueryEngine.BATCH, qRangeExistsLimit);
                Assert.assertFalse("BATCH should not use Window for range EXISTS LIMIT 1:\n" + rangeBatchPlan,
                        rangeBatchPlan.contains("Window"));
                TestUtils.assertContains(rangeBatchPlan, "max");

                // 3. Uncorrelated EXISTS below OR attaches LIMIT 1 and drops inner ORDER BY on BATCH (non-empty and empty inner).
                final String qUncorrExistsOr = "SELECT id FROM d WHERE d.id = 1 OR EXISTS (SELECT 1 FROM u WHERE u.y > 20 ORDER BY u.k DESC) ORDER BY id";
                TestUtils.assertEquals("id\n1\n2\n3\n4\n5\n", runSql(QueryEngine.BATCH, qUncorrExistsOr));
                final String uncorrPlan = explainSql(QueryEngine.BATCH, qUncorrExistsOr);
                TestUtils.assertContains(uncorrPlan, "limit:");
                Assert.assertEquals("expected only outer sort (inner ORDER BY under EXISTS LIMIT 1 dropped):\n" + uncorrPlan,
                        1, countOccurrences(uncorrPlan, "Sort"));

                final String qUncorrExistsOrEmpty = "SELECT id FROM d WHERE d.id = 1 OR EXISTS (SELECT 1 FROM u WHERE u.y > 999 ORDER BY u.k DESC) ORDER BY id";
                TestUtils.assertEquals("id\n1\n", runSql(QueryEngine.BATCH, qUncorrExistsOrEmpty));

                // 4. Negative guard: fallible CHAR::INT cast inside EXISTS (... LIMIT 1) must NOT drop LIMIT 1.
                execute("CREATE TABLE bad_u (k INT, s CHAR)");
                execute("INSERT INTO bad_u VALUES (1, '5'), (1, 'x')");
                final String qFallibleLimit = "SELECT id FROM d WHERE id = 1 AND EXISTS (SELECT s::INT FROM bad_u WHERE bad_u.k = d.id LIMIT 1)";
                final String falliblePlan = explainSql(QueryEngine.BATCH, qFallibleLimit);
                TestUtils.assertContains(falliblePlan, "Window");

                // 5. M1: EXISTS (... ORDER BY ... NULLS LAST LIMIT 1) strips LIMIT 1 (no Window) while keeping sort safely.
                final String qNullsLastLimit = "SELECT id FROM d WHERE EXISTS (SELECT 1 FROM u WHERE u.k = d.id ORDER BY u.y DESC NULLS LAST LIMIT 1) ORDER BY id";
                TestUtils.assertEquals(expectedExistsLimit, runSql(QueryEngine.BATCH, qNullsLastLimit));
                Assert.assertFalse("BATCH should not rank with Window for EXISTS (.. NULLS LAST LIMIT 1)",
                        explainSql(QueryEngine.BATCH, qNullsLastLimit).contains("Window"));
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testJoinSidesAndUnionAllBuildSide() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE few1 (k INT, v INT)");
                execute("CREATE TABLE few2 (k INT, v INT)");
                execute("CREATE TABLE big (k INT, v INT)");
                execute("INSERT INTO few1 SELECT x::INT, (x * 2)::INT FROM long_sequence(10)");
                execute("INSERT INTO few2 SELECT (x + 10)::INT, (x * 3)::INT FROM long_sequence(10)");
                execute("INSERT INTO big SELECT (x % 100)::INT, x::INT FROM long_sequence(10_000)");

                // physical.md M2: UNION ALL small side (20 rows) joined to big table (10,000 rows)
                // must pick BuildSide.SMALLER (building the small UNION ALL) on BATCH, not force big build.
                final String qUnionMaster = "SELECT count(), sum(b.v) FROM (SELECT k FROM few1 UNION ALL SELECT k FROM few2) u JOIN big b ON u.k = b.k";
                TestUtils.assertEquals("count\tsum\n2000\t9921000\n", runSql(QueryEngine.BATCH, qUnionMaster));
                final String planUnionMaster = explainSql(QueryEngine.BATCH, qUnionMaster);
                TestUtils.assertContains(planUnionMaster, "builds the input that reports fewer rows");

                // Swapped: small master joined to big UNION ALL slave also gets dynamic smaller-side choice on BATCH.
                final String qUnionSlave = "SELECT count(), sum(u.v) FROM few1 f JOIN (SELECT k, v FROM big UNION ALL SELECT k, v FROM big) u ON f.k = u.k";
                TestUtils.assertEquals("count\tsum\n2000\t9911000\n", runSql(QueryEngine.BATCH, qUnionSlave));
                final String planUnionSlave = explainSql(QueryEngine.BATCH, qUnionSlave);
                TestUtils.assertContains(planUnionSlave, "builds the input that reports fewer rows");

                // LEGACY plan must remain unaffected.
                final String legacyUnionPlan = explainSql(QueryEngine.LEGACY, qUnionMaster);
                Assert.assertFalse("LEGACY plan must not use batch dynamic build note:\n" + legacyUnionPlan,
                        legacyUnionPlan.contains("builds the input that reports fewer rows"));

                // new-java.md M2 + H3: medium unfiltered table (6,000 rows > FEW_ROWS=4096) joined to filtered
                // large table leaving 20 rows must use dynamic smaller-side choice under both parallel and parallel(1) (SerialJoinSides).
                execute("CREATE TABLE med (k INT, v INT)");
                execute("INSERT INTO med SELECT x::INT, x::INT FROM long_sequence(6_000)");
                final String qMedVsFiltered = "SELECT count(), sum(b.v) FROM med m JOIN big b ON m.k = b.k WHERE b.v <= 20";
                final String expectedMed = "count\tsum\n20\t210\n";
                TestUtils.assertEquals(expectedMed, runSql(QueryEngine.BATCH, qMedVsFiltered));
                TestUtils.assertContains(explainSql(QueryEngine.BATCH, qMedVsFiltered), "builds the input that reports fewer rows");
                final String qMedSerial = "SELECT /*+ parallel(1) */ count(), sum(b.v) FROM med m JOIN big b ON m.k = b.k WHERE b.v <= 20";
                TestUtils.assertEquals(expectedMed, runSql(QueryEngine.BATCH, qMedSerial));
                TestUtils.assertContains(explainSql(QueryEngine.BATCH, qMedSerial), "builds the input that reports fewer rows");

                // Tighter slave bound (LIMIT 5) vs small master (500 rows <= FEW_ROWS=4096) under parallel and SerialJoinSides (parallel(1)):
                // unfiltered LIMIT 5 builds slave statically; filtered LIMIT 5 exercises dynamic smaller-side choice in JoinSides & SerialJoinSides.
                execute("CREATE TABLE small500 (k INT, v INT)");
                execute("INSERT INTO small500 SELECT x::INT, x::INT FROM long_sequence(500)");
                final String qSmallVsTightBound = "SELECT count(), sum(s.v) FROM small500 s JOIN (SELECT k, v FROM big LIMIT 5) b ON s.k = b.k";
                final String expectedSmall = "count\tsum\n5\t15\n";
                TestUtils.assertEquals(expectedSmall, runSql(QueryEngine.BATCH, qSmallVsTightBound));
                final String smallPlan = explainSql(QueryEngine.BATCH, qSmallVsTightBound);
                Assert.assertTrue("expected Hash Build on LIMIT 5 slave in:\n" + smallPlan,
                        smallPlan.indexOf("Hash Build") >= 0 && smallPlan.indexOf("Hash Build") < smallPlan.indexOf("Limit"));
                final String qSmallSerial = "SELECT /*+ parallel(1) */ count(), sum(s.v) FROM small500 s JOIN (SELECT k, v FROM big LIMIT 5) b ON s.k = b.k";
                TestUtils.assertEquals(expectedSmall, runSql(QueryEngine.BATCH, qSmallSerial));

                final String qSmallVsFilteredLimit = "SELECT count(), sum(s.v) FROM small500 s JOIN (SELECT k, v FROM big WHERE v > 0 LIMIT 5) b ON s.k = b.k";
                TestUtils.assertEquals(expectedSmall, runSql(QueryEngine.BATCH, qSmallVsFilteredLimit));
                final String qSmallVsFilteredLimitSerial = "SELECT /*+ parallel(1) */ count(), sum(s.v) FROM small500 s JOIN (SELECT k, v FROM big WHERE v > 0 LIMIT 5) b ON s.k = b.k";
                TestUtils.assertEquals(expectedSmall, runSql(QueryEngine.BATCH, qSmallVsFilteredLimitSerial));
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testMaterializedVolatileCteWithTimestampRequired() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t (ts TIMESTAMP, id INT, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO t SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L), (x % 10)::INT, x::DOUBLE FROM long_sequence(100)");

                // 1. C3: duplicate timestamps & multi-key ORDER BY in MATERIALIZED CTE must NOT replace a timestamp-requiring
                // reader with an unstable SortPlan(ts) over unordered SharedReadPlan (tie order must match LEGACY!).
                execute("CREATE TABLE dup_ts (ts TIMESTAMP, id INT, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO dup_ts VALUES
                            ('2024-01-01T00:00:00.000000Z', 1, 10.0),
                            ('2024-01-01T00:00:00.000000Z', 2, 20.0),
                            ('2024-01-01T00:00:00.000000Z', 3, 30.0),
                            ('2024-01-01T00:00:01.000000Z', 1, 40.0),
                            ('2024-01-01T00:00:01.000000Z', 2, 50.0),
                            ('2024-01-01T00:00:02.000000Z', 1, 60.0)
                        """);
                final String qDupTsAsof = """
                        WITH c AS MATERIALIZED (
                            SELECT ts, id, v FROM dup_ts ORDER BY ts ASC, id DESC
                        )
                        SELECT a.ts, a.id aid, a.v av, b.id bid, b.v bv
                        FROM c a ASOF JOIN c b
                        ORDER BY a.ts, aid
                        """;
                TestUtils.assertEquals("""
                        ts\taid\tav\tbid\tbv
                        2024-01-01T00:00:00.000000Z\t1\t10.0\t1\t10.0
                        2024-01-01T00:00:00.000000Z\t2\t20.0\t1\t10.0
                        2024-01-01T00:00:00.000000Z\t3\t30.0\t1\t10.0
                        2024-01-01T00:00:01.000000Z\t1\t40.0\t1\t40.0
                        2024-01-01T00:00:01.000000Z\t2\t50.0\t1\t40.0
                        2024-01-01T00:00:02.000000Z\t1\t60.0\t1\t60.0
                        """, runSql(QueryEngine.BATCH, qDupTsAsof));

                final String qDupTsFirstLastTwap = """
                        WITH c AS MATERIALIZED (
                            SELECT ts, id, v FROM dup_ts ORDER BY ts ASC, id DESC
                        )
                        SELECT a.f1, a.l1, b.tw
                        FROM (SELECT first(v) f1, last(v) l1 FROM c) a
                        CROSS JOIN (SELECT twap(v, ts) tw FROM c) b
                        """;
                TestUtils.assertEquals("f1\tl1\ttw\n30.0\t60.0\t25.0\n", runSql(QueryEngine.BATCH, qDupTsFirstLastTwap));

                // 2. When timestamp-requiring producer is first and non-timestamp consumer is second,
                // SubplanSharing shares the volatile MATERIALIZED CTE once while keeping exact timestamp order on reader 1.
                final String qTsFirstThenCount = """
                        WITH c AS MATERIALIZED (
                            SELECT ts, id, rnd_int(1, 1_000_000, 0)::DOUBLE r FROM t
                        )
                        SELECT a.tw IS NOT NULL has_tw, b.cnt
                        FROM (SELECT twap(r, ts) tw FROM c) a
                        CROSS JOIN (SELECT count() cnt FROM c) b
                        """;
                TestUtils.assertContains(explainSql(QueryEngine.BATCH, qTsFirstThenCount), "Shared Read");
                TestUtils.assertEquals("has_tw\tcnt\ntrue\t100\n", runSqlOnce(QueryEngine.BATCH, qTsFirstThenCount));

                // 3. Volatile MATERIALIZED CTE joined on non-timestamp keys computes rnd_int ONCE.
                final String qVolatileJoin = """
                        WITH c AS MATERIALIZED (
                            SELECT id, rnd_int(0, 1_000_000, 0) r FROM t
                        )
                        SELECT count() FROM c a JOIN c b ON a.id = b.id AND a.r = b.r
                        """;
                TestUtils.assertContains(explainSql(QueryEngine.BATCH, qVolatileJoin), "Shared Read");
                TestUtils.assertEquals("count\n100\n", runSqlOnce(QueryEngine.BATCH, qVolatileJoin));

                // 4. C5: chained MATERIALIZED CTEs a -> b where b is eliminated (WHERE false) while a survives in root.
                final String qChainedDroppedProducer = """
                        WITH a AS MATERIALIZED (SELECT ts, id, v FROM t WHERE id <= 3),
                             b AS MATERIALIZED (SELECT ts, id, v * 2 v2 FROM a WHERE id = 1)
                        SELECT id, v2 v FROM b WHERE false
                        UNION ALL
                        SELECT id, v FROM a
                        ORDER BY id, v
                        """;
                final StringSink expectedChainedDropped = new StringSink();
                expectedChainedDropped.put("id\tv\n");
                for (int id = 0; id <= 3; id++) {
                    for (int k = 0; k < 10; k++) {
                        final int v = id == 0 ? (k + 1) * 10 : k * 10 + id;
                        expectedChainedDropped.put(id).put('\t').put((double) v).put('\n');
                    }
                }
                TestUtils.assertEquals(expectedChainedDropped, runSql(QueryEngine.BATCH, qChainedDroppedProducer));
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testRedundantSortEliminationAndOrderSensitiveGuards() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE a (ts TIMESTAMP, k INT, v INT, s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
                execute("CREATE TABLE b (k INT, w INT)");
                execute("""
                        INSERT INTO a VALUES
                            ('2024-01-01T00:00:00.000000Z', 1, 30, 'c'),
                            ('2024-01-01T00:00:01.000000Z', 1, 10, 'a'),
                            ('2024-01-01T00:00:02.000000Z', 1, 20, 'b'),
                            ('2024-01-01T00:00:03.000000Z', 2, 50, 'e'),
                            ('2024-01-01T00:00:04.000000Z', 2, 40, 'd')
                        """);
                execute("INSERT INTO b VALUES (1, 100), (2, 200), (3, 300)");

                // 1. ORDER BY below GROUP BY dropped on BATCH.
                final String qGroup = "SELECT k, sum(v) s FROM (SELECT k, v FROM a ORDER BY v DESC) GROUP BY k ORDER BY k";
                TestUtils.assertEquals("k\ts\n1\t60\n2\t90\n", runSql(QueryEngine.BATCH, qGroup));
                Assert.assertEquals("only outer ORDER BY k should remain", 1, countOccurrences(explainSql(QueryEngine.BATCH, qGroup), "Sort"));

                // 2. ORDER BY below count() over INNER JOIN and CROSS JOIN dropped on BATCH.
                final String qCountJoin = "SELECT count() FROM (SELECT k, v FROM a ORDER BY v DESC) x JOIN (SELECT k, w FROM b ORDER BY w DESC) y ON x.k = y.k";
                TestUtils.assertEquals("count\n5\n", runSql(QueryEngine.BATCH, qCountJoin));
                Assert.assertEquals("no Sort should remain under count() over join", 0, countOccurrences(explainSql(QueryEngine.BATCH, qCountJoin), "Sort"));

                final String qCountCross = "SELECT count() FROM (SELECT k, v FROM a ORDER BY v DESC) x CROSS JOIN (SELECT k, w FROM b ORDER BY w DESC) y";
                TestUtils.assertEquals("count\n15\n", runSql(QueryEngine.BATCH, qCountCross));
                Assert.assertEquals("no Sort should remain under count() over cross join", 0, countOccurrences(explainSql(QueryEngine.BATCH, qCountCross), "Sort"));

                // 3. ORDER BY inside IN subquery dropped on BATCH (INT IN is BATCH-only; SYMBOL IN runs on both).
                final String qInSort = "SELECT k, v FROM a WHERE k IN (SELECT k FROM b ORDER BY w DESC) ORDER BY k, v";
                TestUtils.assertEquals("k\tv\n1\t10\n1\t20\n1\t30\n2\t40\n2\t50\n", runSql(QueryEngine.BATCH, qInSort));
                Assert.assertEquals("only outer ORDER BY should remain for IN subquery", 1, countOccurrences(explainSql(QueryEngine.BATCH, qInSort), "Sort"));

                execute("CREATE TABLE sym_a (s SYMBOL, v INT)");
                execute("CREATE TABLE sym_b (s SYMBOL, w INT)");
                execute("INSERT INTO sym_a VALUES ('x', 10), ('y', 20), ('z', 30)");
                execute("INSERT INTO sym_b VALUES ('x', 2), ('z', 1)");
                final String qSymInSort = "SELECT s, v FROM sym_a WHERE s IN (SELECT s FROM sym_b ORDER BY w DESC) ORDER BY s, v";
                TestUtils.assertEquals("s\tv\nx\t10\nz\t30\n", runSql(QueryEngine.BATCH, qSymInSort));
                Assert.assertEquals("only outer ORDER BY should remain for SYMBOL IN subquery on BATCH",
                        1, countOccurrences(explainSql(QueryEngine.BATCH, qSymInSort), "Sort"));

                // 4. ORDER BY below DISTINCT under outer GROUP BY dropped on BATCH.
                final String qDistinctGroup = "SELECT count() FROM (SELECT DISTINCT k, v FROM (SELECT k, v FROM a ORDER BY v DESC))";
                TestUtils.assertEquals("count\n5\n", runSql(QueryEngine.BATCH, qDistinctGroup));
                Assert.assertEquals("no Sort should remain under count(DISTINCT)", 0, countOccurrences(explainSql(QueryEngine.BATCH, qDistinctGroup), "Sort"));

                // 5. ORDER BY below count() over LIMIT (positive, range, negative) dropped on BATCH when pure.
                final String qCountLimit = "SELECT count() FROM (SELECT k, v FROM a ORDER BY v DESC LIMIT 3)";
                TestUtils.assertEquals("count\n3\n", runSql(QueryEngine.BATCH, qCountLimit));
                Assert.assertEquals("no Sort should remain under count() over LIMIT", 0, countOccurrences(explainSql(QueryEngine.BATCH, qCountLimit), "Sort"));

                final String qCountNegLimit = "SELECT count() FROM (SELECT k, v FROM a ORDER BY v DESC LIMIT -3)";
                TestUtils.assertEquals("count\n3\n", runSql(QueryEngine.BATCH, qCountNegLimit));
                final String qCountRangeLimit = "SELECT count() FROM (SELECT k, v FROM a ORDER BY v DESC LIMIT 1, 4)";
                TestUtils.assertEquals("count\n3\n", runSql(QueryEngine.BATCH, qCountRangeLimit));

                // C6: fallible CHAR::INT expression read ABOVE ORDER BY ... LIMIT 1 under count() must NOT drop the sort
                // (first row by ord ASC has safe '5', second row has invalid 'x').
                execute("CREATE TABLE bad_lim (ord INT, c CHAR)");
                execute("INSERT INTO bad_lim VALUES (2, 'x'), (1, '5')");
                final String qFallibleOverLimit = "SELECT count() FROM (SELECT c::INT val FROM (SELECT ord, c FROM bad_lim ORDER BY ord ASC LIMIT 1)) WHERE val > 0";
                TestUtils.assertEquals("count\n1\n", runSql(QueryEngine.LEGACY, qFallibleOverLimit));
                TestUtils.assertEquals("count\n1\n", runSql(QueryEngine.BATCH, qFallibleOverLimit));
                TestUtils.assertContains(explainSql(QueryEngine.BATCH, qFallibleOverLimit), "Top K");
                final String qCountArgOverLimit = "SELECT count(val) FROM (SELECT c::INT val FROM (SELECT ord, c FROM bad_lim ORDER BY ord ASC LIMIT 1))";
                TestUtils.assertEquals("count\n1\n", runSql(QueryEngine.LEGACY, qCountArgOverLimit));
                TestUtils.assertEquals("count\n1\n", runSql(QueryEngine.BATCH, qCountArgOverLimit));
                TestUtils.assertContains(explainSql(QueryEngine.BATCH, qCountArgOverLimit), "Top K");

                // N2: bare count() -> ProjectPlan(fallible) -> LimitPlan(1) -> SortPlan(ord ASC) (no WHERE).
                // When val is unread everywhere, ColumnPruning removes c::INT on both engines before OrderPlanning
                // safely drops the remaining sort; when ProjectPlan survives ColumnPruning via a shared MATERIALIZED
                // CTE (both before SubplanSharing and after aggregate pruning), AggregateInputOrder preserves Top K
                // and sharing keeps a single scan of bad_lim.
                final String qBareCountFallible = "SELECT count() FROM (SELECT c::INT val FROM (SELECT ord, c FROM bad_lim ORDER BY ord ASC LIMIT 1))";
                TestUtils.assertEquals("count\n1\n", runSql(QueryEngine.LEGACY, qBareCountFallible));
                TestUtils.assertEquals("count\n1\n", runSql(QueryEngine.BATCH, qBareCountFallible));

                final String qBareCountSharedFallible = """
                        WITH m AS MATERIALIZED (SELECT c::INT val FROM (SELECT ord, c FROM bad_lim ORDER BY ord ASC LIMIT 1))
                        SELECT a.cnt, b.val v
                        FROM (SELECT count() cnt FROM m) a
                        CROSS JOIN (SELECT val FROM m) b
                        """;
                TestUtils.assertEquals("cnt\tv\n1\t5\n", runSql(QueryEngine.LEGACY, qBareCountSharedFallible));
                TestUtils.assertEquals("cnt\tv\n1\t5\n", runSql(QueryEngine.BATCH, qBareCountSharedFallible));
                final String sharedFalliblePlan = explainSql(QueryEngine.BATCH, qBareCountSharedFallible);
                TestUtils.assertContains(sharedFalliblePlan, "Top K");
                Assert.assertEquals("shared materialized fallible CTE should scan bad_lim once in:\n" + sharedFalliblePlan,
                        1, countOccurrences(sharedFalliblePlan, "bad_lim"));

                final String qPrunedSharedCountFallible = """
                        WITH m AS MATERIALIZED (SELECT c::INT val FROM (SELECT ord, c FROM bad_lim ORDER BY ord ASC LIMIT 1))
                        SELECT a.cnt, b.val v
                        FROM (SELECT cnt FROM (SELECT count() cnt, sum(val) unused_sum FROM m)) a
                        CROSS JOIN (SELECT val FROM m) b
                        """;
                TestUtils.assertEquals("cnt\tv\n1\t5\n", runSql(QueryEngine.LEGACY, qPrunedSharedCountFallible));
                TestUtils.assertEquals("cnt\tv\n1\t5\n", runSql(QueryEngine.BATCH, qPrunedSharedCountFallible));
                final String prunedSharedFalliblePlan = explainSql(QueryEngine.BATCH, qPrunedSharedCountFallible);
                TestUtils.assertContains(prunedSharedFalliblePlan, "Top K");
                Assert.assertEquals("pruned shared fallible CTE should scan bad_lim once in:\n" + prunedSharedFalliblePlan,
                        1, countOccurrences(prunedSharedFalliblePlan, "bad_lim"));

                // 6. Order-sensitive aggregates MUST NOT drop the sort: first(), last(), string_agg(), isOrdered(), twap().
                final String[][] orderSensitive = {
                        {"SELECT k, first(v), last(v) FROM (SELECT k, v FROM a ORDER BY v DESC) GROUP BY k ORDER BY k", "k\tfirst\tlast\n1\t30\t10\n2\t50\t40\n"},
                        {"SELECT k, string_agg(s, ',') FROM (SELECT k, s FROM a ORDER BY s DESC) GROUP BY k ORDER BY k", "k\tstring_agg\n1\tc,b,a\n2\te,d\n"},
                        {"SELECT isOrdered(v) FROM (SELECT v FROM a ORDER BY v ASC)", "isOrdered\ntrue\n"},
                        {"SELECT twap(v::DOUBLE, ts) FROM (SELECT ts, v FROM a ORDER BY ts ASC)", "twap\n27.5\n"}
                };
                for (String[] q : orderSensitive) {
                    TestUtils.assertEquals("order-sensitive mismatch for: " + q[0], q[1], runSql(QueryEngine.BATCH, q[0]));
                }
                // Verify sort is preserved for first/last on BATCH.
                Assert.assertTrue("Sort must be kept for first/last",
                        countOccurrences(explainSql(QueryEngine.BATCH, orderSensitive[0][0]), "Sort") >= 2);

                // 7. Verify LEGACY plans are completely unaffected (LEGACY keeps sort under explicit GROUP BY without outer ORDER BY, while BATCH drops it).
                final String qGroupNoOuterOrder = "SELECT k, sum(v) s FROM (SELECT k, v FROM a ORDER BY v DESC) GROUP BY k";
                final String legacyGroupPlan = explainSql(QueryEngine.LEGACY, qGroupNoOuterOrder);
                TestUtils.assertContains(legacyGroupPlan, "sort");
                Assert.assertEquals("BATCH must drop inner sort under explicit GROUP BY without outer ORDER BY",
                        0, countOccurrences(explainSql(QueryEngine.BATCH, qGroupNoOuterOrder), "Sort"));
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testSemiJoinPlacementAndFilterPushdownExtensions() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE customer (c_custkey INT, c_name VARCHAR)");
                execute("CREATE TABLE orders (o_orderkey INT, o_custkey INT, o_total DOUBLE)");
                execute("CREATE TABLE lineitem (l_orderkey INT, l_qty INT)");
                execute("INSERT INTO customer SELECT x::INT, concat('cust_', x) FROM long_sequence(50)");
                execute("INSERT INTO orders SELECT x::INT, ((x % 50) + 1)::INT, (x * 10.0)::DOUBLE FROM long_sequence(100)");
                execute("INSERT INTO lineitem SELECT ((x % 100) + 1)::INT, ((x % 40) + 1)::INT FROM long_sequence(500)");

                // 1. TPC-H Q18 shape without leading hint: selective SEMI step moves before unfiltered INNER steps on BATCH.
                final String q18 = """
                        SELECT c.c_name, o.o_orderkey, sum(l.l_qty) s
                        FROM customer c
                        JOIN orders o ON c.c_custkey = o.o_custkey
                        JOIN lineitem l ON o.o_orderkey = l.l_orderkey
                        WHERE o.o_orderkey IN (
                            SELECT l_orderkey FROM lineitem GROUP BY l_orderkey HAVING sum(l_qty) > 120
                        )
                        GROUP BY c.c_name, o.o_orderkey
                        ORDER BY s DESC, o.o_orderkey
                        """;
                TestUtils.assertEquals("""
                        c_name\to_orderkey\ts
                        cust_41\t40\t160
                        cust_31\t80\t160
                        cust_40\t39\t155
                        cust_30\t79\t155
                        cust_39\t38\t150
                        cust_29\t78\t150
                        cust_38\t37\t145
                        cust_28\t77\t145
                        cust_21\t20\t140
                        cust_37\t36\t140
                        cust_11\t60\t140
                        cust_27\t76\t140
                        cust_1\t100\t140
                        cust_20\t19\t135
                        cust_36\t35\t135
                        cust_10\t59\t135
                        cust_26\t75\t135
                        cust_50\t99\t135
                        cust_19\t18\t130
                        cust_35\t34\t130
                        cust_9\t58\t130
                        cust_25\t74\t130
                        cust_49\t98\t130
                        cust_18\t17\t125
                        cust_34\t33\t125
                        cust_8\t57\t125
                        cust_24\t73\t125
                        cust_48\t97\t125
                        """, runSql(QueryEngine.BATCH, q18));
                final String q18Plan = explainSql(QueryEngine.BATCH, q18);
                TestUtils.assertContains(q18Plan, "Semi");
                // Selective Semi step should run BEFORE unfiltered lineitem join (appears deeper/later in top-down EXPLAIN).
                Assert.assertTrue("expected Semi join deeper than outer Hash Join in:\n" + q18Plan,
                        q18Plan.indexOf("Hash Join") < q18Plan.indexOf("Semi"));

                // 2. FilterPushdown M6: range pulled out of ORDER BY / LIMIT derived table & pushed across join.
                final String qLimitedFact = """
                        SELECT count(), sum(o.o_total)
                        FROM orders o
                        JOIN (SELECT l_orderkey FROM lineitem WHERE l_orderkey > 80 ORDER BY l_orderkey LIMIT 200) g
                            ON o.o_orderkey = g.l_orderkey
                        """;
                TestUtils.assertEquals("count\tsum\n100\t90500.0\n", runSql(QueryEngine.BATCH, qLimitedFact));
                final String limitedFactPlan = explainSql(QueryEngine.BATCH, qLimitedFact);
                TestUtils.assertContains(limitedFactPlan, "o_orderkey > 80");

                // 3. FilterPushdown L0: identical range written on both sides of a join is not duplicated.
                final String qDupRange = "SELECT count() FROM orders o JOIN lineitem l ON o.o_orderkey = l.l_orderkey WHERE o.o_orderkey > 50 AND l.l_orderkey > 50";
                TestUtils.assertEquals("count\n250\n", runSql(QueryEngine.BATCH, qDupRange));
                final String dupRangePlan = explainSql(QueryEngine.BATCH, qDupRange);
                Assert.assertEquals("o_orderkey > 50 should appear once in:\n" + dupRangePlan, 1, countOccurrences(dupRangePlan, "o_orderkey > 50"));
                Assert.assertEquals("l_orderkey > 50 should appear once in:\n" + dupRangePlan, 1, countOccurrences(dupRangePlan, "l_orderkey > 50"));

                // 4. SemiJoinReduction M8 / join.md L5: equal-sized tables with GROUP BY + fallible CHAR::INT cast on empty side.
                execute("CREATE TABLE f1 (k INT, s CHAR)");
                execute("CREATE TABLE f2 (k INT, v INT)");
                execute("INSERT INTO f1 VALUES (1, '5'), (2, 'x'), (3, '7')");
                execute("INSERT INTO f2 VALUES (99, 1), (100, 2), (101, 3)");
                final String qFallibleSjr = """
                        SELECT count()
                        FROM (SELECT k FROM f1 WHERE k = 1 AND s::INT > 0) a
                        JOIN (SELECT k, sum(v) sv FROM f2 GROUP BY k) b ON a.k = b.k
                        """;
                TestUtils.assertEquals("count\n0\n", runSql(QueryEngine.BATCH, qFallibleSjr));
                // Also with bad row not excluded by filter when other side is empty -> empty build side short-circuits join to 0 rows.
                execute("CREATE TABLE empty_g (k INT, v INT)");
                final String qEmptySide = """
                        SELECT count()
                        FROM (SELECT k, sum(v) sv FROM empty_g GROUP BY k) g
                        JOIN (SELECT k FROM f1 WHERE s::INT > 0) b ON g.k = b.k
                        """;
                TestUtils.assertEquals("count\n0\n", runSql(QueryEngine.BATCH, qEmptySide));

                // 5. M2: SemiJoinPlacement must not move selective SEMI ahead of an INNER step whose projection is fallible;
                // unread s::INT v is pruned by ColumnPruning so the query succeeds with count 2.
                execute("CREATE TABLE safe_k (k INT)");
                execute("INSERT INTO safe_k VALUES (1), (3)");
                final String qFallibleSemiOrder = """
                        SELECT count()
                        FROM (SELECT k, s::INT v FROM f1) a
                        JOIN safe_k sk ON a.k = sk.k
                        WHERE a.k IN (SELECT l_orderkey FROM lineitem WHERE l_qty > 15)
                        """;
                TestUtils.assertEquals("count\n2\n", runSql(QueryEngine.BATCH, qFallibleSemiOrder));
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testSubplanSharingTpchQ15Q22AndDistinctCte() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE supplier (s_suppkey INT, s_name VARCHAR)");
                execute("CREATE TABLE lineitem (l_suppkey INT, l_price DOUBLE, l_disc DOUBLE, l_shipdate TIMESTAMP) TIMESTAMP(l_shipdate) PARTITION BY DAY");
                execute("INSERT INTO supplier SELECT x::INT, concat('supp_', x) FROM long_sequence(20)");
                execute("""
                        INSERT INTO lineitem
                        SELECT ((x % 20) + 1)::INT,
                               (10.0 + (x % 7))::DOUBLE,
                               0.05,
                               timestamp_sequence('1996-01-01T00:00:00.000000Z', 3_600_000_000L)
                        FROM long_sequence(200)
                        """);

                // 1. TPC-H Q15 shape: revenue CTE read by main join and scalar max(total_revenue) subquery.
                final String q15 = """
                        WITH revenue AS (
                            SELECT l_suppkey AS supplier_no, sum(l_price * (1.0 - l_disc)) AS total_revenue
                            FROM lineitem
                            WHERE l_shipdate >= '1996-01-01' AND l_shipdate < '1996-01-08'
                            GROUP BY l_suppkey
                        )
                        SELECT s.s_suppkey, s.s_name, r.total_revenue
                        FROM supplier s
                        JOIN revenue r ON s.s_suppkey = r.supplier_no
                        WHERE r.total_revenue = (SELECT max(total_revenue) FROM revenue)
                        ORDER BY s.s_suppkey
                        """;
                TestUtils.assertEquals("s_suppkey\ts_name\ttotal_revenue\n7\tsupp_7\t115.9\n", runSql(QueryEngine.BATCH, q15));
                TestUtils.assertContains(explainSql(QueryEngine.BATCH, q15), "Shared Read");

                // 2. TPC-H Q22 shape: customer filtered by substring(c_phone, 1, 2) IN (...) shared with
                // scalar subquery that has extra conjunct c_acctbal > 0.0.
                execute("CREATE TABLE customer (c_custkey INT, c_phone VARCHAR, c_acctbal DOUBLE)");
                execute("CREATE TABLE orders (o_orderkey INT, o_custkey INT)");
                execute("""
                        INSERT INTO customer VALUES
                            (1, '13-111-1111', 500.0),
                            (2, '13-222-2222', 100.0),
                            (3, '31-333-3333', 900.0),
                            (4, '31-444-4444', -50.0),
                            (5, '23-555-5555', 700.0),
                            (6, '99-666-6666', 999.0),
                            (7, '13-777-7777', 800.0)
                        """);
                execute("INSERT INTO orders VALUES (10, 1)");
                final String q22 = """
                        SELECT cntrycode, count() numcust, sum(c_acctbal) totacctbal
                        FROM (
                            SELECT substring(c_phone, 1, 2) cntrycode, c_acctbal
                            FROM customer
                            WHERE substring(c_phone, 1, 2) IN ('13', '31', '23')
                              AND c_acctbal > (
                                  SELECT avg(c_acctbal)
                                  FROM customer
                                  WHERE c_acctbal > 0.0
                                    AND substring(c_phone, 1, 2) IN ('13', '31', '23')
                              )
                              AND NOT EXISTS (SELECT 1 FROM orders WHERE o_custkey = c_custkey)
                        )
                        GROUP BY cntrycode
                        ORDER BY cntrycode
                        """;
                TestUtils.assertEquals("""
                        cntrycode\tnumcust\ttotacctbal
                        13\t1\t800.0
                        23\t1\t700.0
                        31\t1\t900.0
                        """, runSql(QueryEngine.BATCH, q22));

                // Q22-like common-filter query without correlated NOT EXISTS runs on BOTH engines.
                final String q22NoCorr = """
                        SELECT count() numcust, sum(c_acctbal) totacctbal
                        FROM customer
                        WHERE substring(c_phone, 1, 2) IN ('13', '31', '23')
                          AND c_acctbal > (
                              SELECT avg(c_acctbal)
                              FROM customer
                              WHERE c_acctbal > 0.0
                                AND substring(c_phone, 1, 2) IN ('13', '31', '23')
                          )
                        """;
                TestUtils.assertEquals("numcust\ttotacctbal\n3\t2400.0\n", runSql(QueryEngine.BATCH, q22NoCorr));
                Assert.assertFalse("LEGACY plan must not contain Shared Read",
                        explainSql(QueryEngine.LEGACY, q22NoCorr).contains("Shared Read"));

                // C4: UNION ALL producer dominance (branch 1 reads scalar on another table before branch 2's customer filter).
                execute("CREATE TABLE other_bal (id INT, bal DOUBLE)");
                execute("INSERT INTO other_bal VALUES (100, 100.0), (101, 900.0)");
                final String qUnionBranch1First = """
                        SELECT id FROM other_bal
                        WHERE bal > (
                            SELECT avg(c_acctbal) FROM customer
                            WHERE c_acctbal > 0.0 AND substring(c_phone, 1, 2) IN ('13', '31', '23')
                        )
                        UNION ALL
                        SELECT c_custkey FROM customer
                        WHERE substring(c_phone, 1, 2) IN ('13', '31', '23')
                          AND c_acctbal > (
                              SELECT avg(c_acctbal) FROM customer
                              WHERE c_acctbal > 0.0 AND substring(c_phone, 1, 2) IN ('13', '31', '23')
                          )
                        ORDER BY id
                        """;
                final String expectedUnionBal = "id\n3\n5\n7\n101\n";
                TestUtils.assertEquals(expectedUnionBal, runSql(QueryEngine.BATCH, qUnionBranch1First));

                // Reverse UNION ALL (branch 1 produces shared customer filter, branch 2 reuses scalar row).
                final String qUnionBranch2Second = """
                        SELECT c_custkey id FROM customer
                        WHERE substring(c_phone, 1, 2) IN ('13', '31', '23')
                          AND c_acctbal > (
                              SELECT avg(c_acctbal) FROM customer
                              WHERE c_acctbal > 0.0 AND substring(c_phone, 1, 2) IN ('13', '31', '23')
                          )
                        UNION ALL
                        SELECT id FROM other_bal
                        WHERE bal > (
                            SELECT avg(c_acctbal) FROM customer
                            WHERE c_acctbal > 0.0 AND substring(c_phone, 1, 2) IN ('13', '31', '23')
                        )
                        ORDER BY id
                        """;
                TestUtils.assertEquals(expectedUnionBal, runSql(QueryEngine.BATCH, qUnionBranch2Second));

                // C4: fallible and volatile conjuncts in factorSharedScalarFilters must not be factored unsafely.
                execute("CREATE TABLE cust_code (c_custkey INT, c_phone VARCHAR, c_acctbal DOUBLE, c_tag CHAR)");
                execute("INSERT INTO cust_code VALUES (1, '13-111', 500.0, '5'), (2, '99-222', 900.0, 'x'), (3, '13-333', 800.0, '9')");
                final String qFallibleFactor = """
                        SELECT count() FROM cust_code
                        WHERE substring(c_phone, 1, 2) IN ('13', '31')
                          AND c_tag::INT > 0
                          AND c_acctbal > (
                              SELECT avg(c_acctbal) FROM cust_code
                              WHERE c_acctbal > 0.0 AND substring(c_phone, 1, 2) IN ('13', '31')
                          )
                        """;
                TestUtils.assertEquals("count\n1\n", runSql(QueryEngine.BATCH, qFallibleFactor));

                final String qVolatileFactor = """
                        SELECT count() FROM customer
                        WHERE substring(c_phone, 1, 2) IN ('13', '31', '23')
                          AND rnd_int(1, 2, 0) > 0
                          AND c_acctbal > (
                              SELECT avg(c_acctbal) FROM customer
                              WHERE c_acctbal > 0.0 AND substring(c_phone, 1, 2) IN ('13', '31', '23') AND rnd_int(1, 2, 0) > 0
                          )
                        """;
                TestUtils.assertEquals("count\n3\n", runSqlOnce(QueryEngine.BATCH, qVolatileFactor));

                // 3. Repeated DISTINCT CTE shared once on BATCH.
                final String qDistinctCte = """
                        WITH d AS (SELECT DISTINCT l_suppkey k FROM lineitem)
                        SELECT count() FROM d a JOIN d b ON a.k = b.k
                        """;
                TestUtils.assertEquals("count\n20\n", runSql(QueryEngine.BATCH, qDistinctCte));
                TestUtils.assertContains(explainSql(QueryEngine.BATCH, qDistinctCte), "Shared Read");

                // 4. Two GROUP BYs over an AS MATERIALIZED filtered CTE share the filtered scan once on BATCH;
                // without MATERIALIZED, plain filtered scans are not auto-materialized.
                final String qMatFiltered = """
                        WITH m AS MATERIALIZED (SELECT l_suppkey k, l_price FROM lineitem WHERE l_price > 12.0)
                        SELECT a.k, a.s1, b.s2
                        FROM (SELECT k, sum(l_price) s1 FROM m GROUP BY k) a
                        JOIN (SELECT k, count() s2 FROM m GROUP BY k) b
                            ON a.k = b.k
                        ORDER BY a.k
                        """;
                final String qPlainFiltered = """
                        SELECT a.k, a.s1, b.s2
                        FROM (SELECT l_suppkey k, sum(l_price) s1 FROM lineitem WHERE l_price > 12.0 GROUP BY l_suppkey) a
                        JOIN (SELECT l_suppkey k, count() s2 FROM lineitem WHERE l_price > 12.0 GROUP BY l_suppkey) b
                            ON a.k = b.k
                        ORDER BY a.k
                        """;
                final String expectedMatFiltered = """
                        k\ts1\ts2
                        1\t103.0\t7
                        2\t74.0\t5
                        3\t58.0\t4
                        4\t71.0\t5
                        5\t85.0\t6
                        6\t100.0\t7
                        7\t103.0\t7
                        8\t89.0\t6
                        9\t74.0\t5
                        10\t58.0\t4
                        11\t71.0\t5
                        12\t85.0\t6
                        13\t100.0\t7
                        14\t103.0\t7
                        15\t89.0\t6
                        16\t74.0\t5
                        17\t58.0\t4
                        18\t71.0\t5
                        19\t85.0\t6
                        20\t100.0\t7
                        """;
                TestUtils.assertEquals(expectedMatFiltered, runSql(QueryEngine.BATCH, qMatFiltered));
                TestUtils.assertEquals(expectedMatFiltered, runSql(QueryEngine.BATCH, qPlainFiltered));
                TestUtils.assertContains(explainSql(QueryEngine.BATCH, qMatFiltered), "Shared Read");
                Assert.assertFalse("plain filtered scan without MATERIALIZED should not be auto-shared",
                        explainSql(QueryEngine.BATCH, qPlainFiltered).contains("Shared Read"));
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testWidePayloadJoinDeferralAndTopKPushdownBelowUniqueLeftJoin() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE orders (o_key INT, o_cust INT, o_val INT)");
                execute("CREATE TABLE customer (c_cust INT, c_nat INT, c_name VARCHAR, c_addr VARCHAR, c_comment VARCHAR)");
                execute("CREATE TABLE nation (n_nat INT, n_name VARCHAR)");
                execute("CREATE TABLE lineitem (l_key INT, l_flag SYMBOL, l_qty INT)");
                execute("INSERT INTO nation VALUES (1, 'ALGERIA'), (2, 'ARGENTINA'), (3, 'BRAZIL')");
                execute("""
                        INSERT INTO customer
                        SELECT x::INT, ((x % 3) + 1)::INT,
                               concat('customer_name_', x),
                               concat('long_address_payload_', x),
                               concat('comment_payload_', x)
                        FROM long_sequence(40)
                        """);
                execute("INSERT INTO orders SELECT x::INT, ((x % 40) + 1)::INT, (x * 7 % 100)::INT FROM long_sequence(100)");
                execute("INSERT INTO lineitem SELECT ((x % 100) + 1)::INT, CASE WHEN x % 5 = 0 THEN 'R' ELSE 'N' END::SYMBOL, (x % 20)::INT FROM long_sequence(300)");

                // 1. Multi-table join with wide customer -> nation lookup deferred past selective filtered lineitem on BATCH.
                final String qWideChain = """
                        SELECT c.c_name, c.c_addr, n.n_name, sum(l.l_qty) sq
                        FROM orders o
                        JOIN customer c ON o.o_cust = c.c_cust
                        JOIN nation n ON c.c_nat = n.n_nat
                        JOIN lineitem l ON o.o_key = l.l_key
                        WHERE o.o_val > 20 AND l.l_flag = 'R'
                        GROUP BY c.c_name, c.c_addr, n.n_name
                        ORDER BY sq DESC, c.c_name
                        """;
                TestUtils.assertEquals("""
                        c_name\tc_addr\tn_name\tsq
                        customer_name_12\tlong_address_payload_12\tALGERIA\t90
                        customer_name_17\tlong_address_payload_17\tBRAZIL\t90
                        customer_name_37\tlong_address_payload_37\tARGENTINA\t90
                        customer_name_27\tlong_address_payload_27\tALGERIA\t30
                        customer_name_32\tlong_address_payload_32\tBRAZIL\t30
                        customer_name_7\tlong_address_payload_7\tARGENTINA\t30
                        customer_name_2\tlong_address_payload_2\tBRAZIL\t0
                        customer_name_22\tlong_address_payload_22\tARGENTINA\t0
                        """, runSql(QueryEngine.BATCH, qWideChain));

                // 2. Wide LEFT JOIN deferred past independent selective INNER JOIN on BATCH.
                final String qWideLeft = """
                        SELECT o.o_key, c.c_name, c.c_comment, l.l_qty
                        FROM orders o
                        LEFT JOIN customer c ON o.o_cust = c.c_cust
                        JOIN lineitem l ON o.o_key = l.l_key
                        WHERE l.l_flag = 'R'
                        ORDER BY o.o_key, l.l_qty
                        """;
                final StringSink expectedWideLeft = new StringSink();
                final StringSink expectedHinted = new StringSink();
                expectedWideLeft.put("o_key\tc_name\tc_comment\tl_qty\n");
                expectedHinted.put("o_key\tc_name\tl_qty\n");
                for (int ok = 1; ok <= 100; ok += 5) {
                    final int cust = (ok % 40) + 1;
                    final int qty = (ok - 1) % 20;
                    for (int rep = 0; rep < 3; rep++) {
                        expectedWideLeft.put(ok).put("\tcustomer_name_").put(cust)
                                .put("\tcomment_payload_").put(cust).put('\t').put(qty).put('\n');
                        expectedHinted.put(ok).put("\tcustomer_name_").put(cust)
                                .put('\t').put(qty).put('\n');
                    }
                }
                TestUtils.assertEquals(expectedWideLeft, runSql(QueryEngine.BATCH, qWideLeft));
                final String wideLeftPlan = explainSql(QueryEngine.BATCH, qWideLeft);
                // After deferring LEFT JOIN customer past filtered INNER JOIN lineitem, customer should appear at the outer (earlier in EXPLAIN) join step.
                final int leftPos = wideLeftPlan.indexOf("Hash Left Join");
                final int innerPos = wideLeftPlan.indexOf("Hash Join");
                Assert.assertTrue("expected Hash Left Join deferred above Hash Join in:\n" + wideLeftPlan,
                        leftPos >= 0 && innerPos >= 0 && leftPos < innerPos);

                // 3. Explicit leading hint must NOT be overridden.
                final String qHinted = """
                        SELECT /*+ leading(o c l) */ o.o_key, c.c_name, l.l_qty
                        FROM orders o
                        LEFT JOIN customer c ON o.o_cust = c.c_cust
                        JOIN lineitem l ON o.o_key = l.l_key
                        WHERE l.l_flag = 'R'
                        ORDER BY o.o_key, l.l_qty
                        """;
                TestUtils.assertEquals(expectedHinted, runSql(QueryEngine.BATCH, qHinted));
                final String hintedPlan = explainSql(QueryEngine.BATCH, qHinted);
                final int hintedInner = hintedPlan.indexOf("Hash Join");
                final int hintedLeft = hintedPlan.indexOf("Hash Left Join");
                Assert.assertTrue("leading hint order must be respected:\n" + hintedPlan,
                        hintedInner >= 0 && hintedLeft >= 0 && hintedInner < hintedLeft);

                // 4. Top-K pushdown below unique LEFT JOIN (both LIMIT K and LIMIT lo, hi).
                final String qTopKLeft = """
                        SELECT o.o_key, o.o_val, g.cname, g.caddr
                        FROM orders o
                        LEFT JOIN (
                            SELECT c_cust, max(c_name) cname, max(c_addr) caddr
                            FROM customer
                            GROUP BY c_cust
                        ) g ON o.o_cust = g.c_cust
                        ORDER BY o.o_val DESC, o.o_key ASC
                        LIMIT 7
                        """;
                TestUtils.assertEquals("""
                        o_key\to_val\tcname\tcaddr
                        57\t99\tcustomer_name_18\tlong_address_payload_18
                        14\t98\tcustomer_name_15\tlong_address_payload_15
                        71\t97\tcustomer_name_32\tlong_address_payload_32
                        28\t96\tcustomer_name_29\tlong_address_payload_29
                        85\t95\tcustomer_name_6\tlong_address_payload_6
                        42\t94\tcustomer_name_3\tlong_address_payload_3
                        99\t93\tcustomer_name_20\tlong_address_payload_20
                        """, runSql(QueryEngine.BATCH, qTopKLeft));
                final String topKLeftPlan = explainSql(QueryEngine.BATCH, qTopKLeft);
                // Pushed Limit/Top-K appears below the Left join on BATCH.
                Assert.assertTrue("expected Limit below Left join on BATCH:\n" + topKLeftPlan,
                        topKLeftPlan.indexOf("Left") < topKLeftPlan.lastIndexOf("limit:"));

                final String qTopKLeftOffset = """
                        SELECT o.o_key, o.o_val, g.cname
                        FROM orders o
                        LEFT JOIN (
                            SELECT c_cust, max(c_name) cname
                            FROM customer
                            GROUP BY c_cust
                        ) g ON o.o_cust = g.c_cust
                        ORDER BY o.o_val DESC, o.o_key ASC
                        LIMIT 3, 10
                        """;
                TestUtils.assertEquals("""
                        o_key\to_val\tcname
                        28\t96\tcustomer_name_29
                        85\t95\tcustomer_name_6
                        42\t94\tcustomer_name_3
                        99\t93\tcustomer_name_20
                        56\t92\tcustomer_name_17
                        13\t91\tcustomer_name_14
                        70\t90\tcustomer_name_31
                        """, runSql(QueryEngine.BATCH, qTopKLeftOffset));

                // Negative guard: Top-K sorting on a right-side column must NOT push below LEFT JOIN.
                final String qTopKRightKey = """
                        SELECT o.o_key, g.cname
                        FROM orders o
                        LEFT JOIN (
                            SELECT c_cust, max(c_name) cname
                            FROM customer
                            GROUP BY c_cust
                        ) g ON o.o_cust = g.c_cust
                        ORDER BY g.cname DESC, o.o_key ASC
                        LIMIT 5
                        """;
                TestUtils.assertEquals("""
                        o_key\tcname
                        8\tcustomer_name_9
                        48\tcustomer_name_9
                        88\tcustomer_name_9
                        7\tcustomer_name_8
                        47\tcustomer_name_8
                        """, runSql(QueryEngine.BATCH, qTopKRightKey));

                // 5. Extended unused unique LEFT JOIN pruning (keyless GROUP BY, LIMIT 1, and unique GROUP BY with ON residual).
                final String qKeylessLeft = "SELECT count(), sum(o.o_val) FROM orders o LEFT JOIN (SELECT max(c_nat) m FROM customer) g ON true";
                TestUtils.assertEquals("count\tsum\n100\t4950\n", runSql(QueryEngine.BATCH, qKeylessLeft));
                Assert.assertFalse("keyless GROUP BY unused LEFT JOIN should be pruned on BATCH",
                        explainSql(QueryEngine.BATCH, qKeylessLeft).contains("customer"));

                final String qLimit1Left = "SELECT count(), sum(o.o_val) FROM orders o LEFT JOIN (SELECT c_cust, c_name FROM customer LIMIT 1) g ON o.o_cust = g.c_cust";
                TestUtils.assertEquals("count\tsum\n100\t4950\n", runSql(QueryEngine.BATCH, qLimit1Left));
                Assert.assertFalse("LIMIT 1 unused LEFT JOIN should be pruned on BATCH",
                        explainSql(QueryEngine.BATCH, qLimit1Left).contains("customer"));

                final String qResidualLeft = """
                        SELECT count(), sum(o.o_val)
                        FROM orders o
                        LEFT JOIN (SELECT c_cust, max(c_nat) m FROM customer GROUP BY c_cust) g
                            ON o.o_cust = g.c_cust AND g.m > 1
                        """;
                TestUtils.assertEquals("count\tsum\n100\t4950\n", runSql(QueryEngine.BATCH, qResidualLeft));
                Assert.assertFalse("unique GROUP BY unused LEFT JOIN with safe ON residual should be pruned on BATCH",
                        explainSql(QueryEngine.BATCH, qResidualLeft).contains("customer"));

                // LEGACY must still keep the customer scan (zero LEGACY plan changes).
                TestUtils.assertContains(explainSql(QueryEngine.LEGACY, qKeylessLeft), "customer");
                TestUtils.assertContains(explainSql(QueryEngine.LEGACY, qResidualLeft), "customer");

                // Negative guard: fallible CHAR::INT ON residual must NOT drop the unused LEFT JOIN (throws ImplicitCastException on both engines).
                execute("CREATE TABLE bad_cust (c_cust INT, c_code CHAR)");
                execute("INSERT INTO bad_cust VALUES (1, 'x'), (2, '3')");
                final String qFallibleResidual = """
                        SELECT count()
                        FROM orders o
                        LEFT JOIN (SELECT c_cust, max(c_code) cn FROM bad_cust GROUP BY c_cust) g
                            ON o.o_cust = g.c_cust AND g.cn::INT > 0
                        """;
                TestUtils.assertContains(explainSql(QueryEngine.BATCH, qFallibleResidual), "bad_cust");
                try {
                    runSql(QueryEngine.BATCH, qFallibleResidual);
                    Assert.fail("expected ImplicitCastException for fallible ON residual");
                } catch (ImplicitCastException ignored) {
                    // expected
                }

                // 6. C2: Nested JoinPlan with leading((o g) l): g's column is referenced ONLY by the outer join step l;
                // WidePayloadJoinDeferral must NOT drop g from the inner nested JoinPlan!
                final String qNestedJoinRef = """
                        SELECT /*+ leading((o g) l) */ o.o_key, l.l_qty
                        FROM orders o
                        LEFT JOIN (SELECT c_cust, max(c_nat) m FROM customer GROUP BY c_cust) g ON o.o_cust = g.c_cust
                        JOIN lineitem l ON g.m = l.l_qty
                        WHERE l.l_flag = 'R'
                        ORDER BY o.o_key, l.l_qty
                        """;
                TestUtils.assertEquals("o_key\tl_qty\n", runSql(QueryEngine.BATCH, qNestedJoinRef));

                // 7. H1: Explicit TIMESTAMP(ts) on a 2-way unique LEFT JOIN under ORDER BY ... LIMIT must keep exact parity and timestamp.
                execute("CREATE TABLE ts_orders (ts TIMESTAMP, o_key INT, o_cust INT, o_val INT) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO ts_orders SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L), x::INT, ((x % 40) + 1)::INT, (x * 7 % 100)::INT FROM long_sequence(50)");
                final String qExplicitTsLeftTopK = """
                        SELECT ts, o_key, cname
                        FROM (
                            SELECT o.ts, o.o_key, o.o_val, g.cname
                            FROM ts_orders o
                            LEFT JOIN (SELECT c_cust, max(c_name) cname FROM customer GROUP BY c_cust) g ON o.o_cust = g.c_cust
                        ) TIMESTAMP(ts)
                        ORDER BY o_val DESC, o_key ASC
                        LIMIT 5
                        """;
                TestUtils.assertEquals("""
                        ts\to_key\tcname
                        2024-01-01T00:00:13.000000Z\t14\tcustomer_name_15
                        2024-01-01T00:00:27.000000Z\t28\tcustomer_name_29
                        2024-01-01T00:00:41.000000Z\t42\tcustomer_name_3
                        2024-01-01T00:00:12.000000Z\t13\tcustomer_name_14
                        2024-01-01T00:00:26.000000Z\t27\tcustomer_name_28
                        """, runSql(QueryEngine.BATCH, qExplicitTsLeftTopK));

                // 8. N1: Implicit reads from DistinctPlan, SetOperationPlan, and OuterColumnExpression inside LATERAL
                // must keep unique LEFT JOIN steps whose columns feed SELECT DISTINCT * or UNION ALL branches.
                execute("CREATE TABLE lat_keys (k INT)");
                execute("INSERT INTO lat_keys VALUES (1), (2), (3), (4), (5)");
                execute("CREATE TABLE dup_orders (o_key INT, o_cust INT, o_val INT)");
                execute("INSERT INTO dup_orders VALUES (1, 1, 10), (1, 2, 10), (2, 1, 20), (2, 1, 20), (3, 99, 30)");
                final String qLateralDistinctStar = """
                        SELECT k.k, x.o_key, x.o_val
                        FROM lat_keys k
                        CROSS JOIN LATERAL (
                            SELECT DISTINCT *
                            FROM dup_orders o
                            LEFT JOIN (SELECT c_cust, max(c_nat) m FROM customer GROUP BY c_cust) g
                                ON o.o_cust = g.c_cust
                            WHERE o.o_key = k.k
                        ) x
                        ORDER BY k.k, x.o_key, x.o_val
                        """;
                TestUtils.assertEquals("""
                        k\to_key\to_val
                        1\t1\t10
                        1\t1\t10
                        2\t2\t20
                        3\t3\t30
                        """, runSql(QueryEngine.BATCH, qLateralDistinctStar));

                final String qLateralUnionAllStar = """
                        SELECT k.k, x.o_key, x.o_val
                        FROM lat_keys k
                        CROSS JOIN LATERAL (
                            SELECT *
                            FROM dup_orders o
                            LEFT JOIN (SELECT c_cust, max(c_nat) m FROM customer GROUP BY c_cust) g
                                ON o.o_cust = g.c_cust
                            WHERE o.o_key = k.k
                            UNION ALL
                            SELECT o2.o_key, o2.o_cust, o2.o_val, 0, 0
                            FROM dup_orders o2
                            WHERE o2.o_key = k.k
                        ) x
                        ORDER BY k.k, x.o_key, x.o_val
                        """;
                TestUtils.assertEquals("""
                        k\to_key\to_val
                        1\t1\t10
                        1\t1\t10
                        1\t1\t10
                        1\t1\t10
                        2\t2\t20
                        2\t2\t20
                        2\t2\t20
                        2\t2\t20
                        3\t3\t30
                        3\t3\t30
                        """, runSql(QueryEngine.BATCH, qLateralUnionAllStar));

                // Outer LEFT JOIN column read only via OuterColumnExpression inside LATERAL body must NOT be dropped.
                final String qOuterLateralRead = """
                        SELECT o.o_key, l.qty
                        FROM dup_orders o
                        LEFT JOIN (SELECT c_cust, max(c_nat) m FROM customer GROUP BY c_cust) g
                            ON o.o_cust = g.c_cust
                        CROSS JOIN LATERAL (
                            SELECT count() qty FROM lineitem li WHERE li.l_qty = g.m
                        ) l
                        ORDER BY o.o_key, l.qty
                        """;
                TestUtils.assertEquals("""
                        o_key\tqty
                        1\t15
                        1\t15
                        2\t15
                        2\t15
                        3\t0
                        """, runSql(QueryEngine.BATCH, qOuterLateralRead));
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testWindowTopNRankWithTiesNullsAndTypes() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("""
                        CREATE TABLE rw (
                            id INT,
                            bi BYTE,
                            sh SHORT,
                            iv INT,
                            lv LONG,
                            dt DATE,
                            ts TIMESTAMP,
                            str STRING,
                            vc VARCHAR,
                            sym SYMBOL,
                            dec DECIMAL(10, 2),
                            dv DOUBLE,
                            fv FLOAT
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """);
                execute("""
                        INSERT INTO rw VALUES
                            (1,  1,  10,  100,  1000L, '2024-01-01', '2024-01-01T00:00:01.000000Z', 'c',  'vc3', 's2', 10.50m, 1.0,        1.0f),
                            (2,  2,  20,  200,  2000L, '2024-01-02', '2024-01-01T00:00:02.000000Z', 'a',  'vc1', 's1', 20.50m, 1.000000000001, 2.0f),
                            (3,  2,  20,  200,  2000L, '2024-01-02', '2024-01-01T00:00:03.000000Z', 'a',  'vc1', 's1', 20.50m, 2.0,        2.0f),
                            (4,  3,  30,  200,  2000L, '2024-01-03', '2024-01-01T00:00:04.000000Z', 'b',  'vc2', 's3', 20.50m, NULL,       NULL),
                            (5,  3,  30,  300,  3000L, NULL,         '2024-01-01T00:00:05.000000Z', NULL, NULL,  NULL, NULL,   -0.0,       -0.0f),
                            (6,  3,  30,  300,  3000L, NULL,         '2024-01-01T00:00:06.000000Z', NULL, NULL,  NULL, NULL,    0.0,        0.0f),
                            (7,  4,  40,  NULL, NULL,  '2024-01-04', '2024-01-01T00:00:07.000000Z', 'd',  'vc4', 's4', 30.00m, 1.0/0.0,    1.0f/0.0f),
                            (8,  4,  40,  NULL, NULL,  '2024-01-04', '2024-01-01T00:00:08.000000Z', 'd',  'vc4', 's4', 30.00m, -1.0/0.0,  -1.0f/0.0f),
                            (9,  5,  50,  50,   500L,  '2024-01-05', '2024-01-01T00:00:09.000000Z', 'b',  'vc2', 's2',  5.00m, 5.0,        5.0f),
                            (10, 5,  50,  200,  1500L, '2024-01-02', '2024-01-01T00:00:10.000000Z', 'a',  'vc1', 's1', 20.50m, 5.0,        5.0f)
                        """);

                // 1. Single-key rank() <= K across DESC and ASC, ties at boundary K, K=1, K > row count, NULLs at K.
                final String[] queries = {
                        // Ties at boundary K=3 (4 rows share iv=200 after two rows with iv=300!)
                        "SELECT id, iv, rk FROM (SELECT id, iv, rank() OVER (ORDER BY iv DESC) rk FROM rw) WHERE rk <= 3 ORDER BY rk, id",
                        // K=1 with ties
                        "SELECT id, iv, rk FROM (SELECT id, iv, rank() OVER (ORDER BY iv DESC) rk FROM rw) WHERE rk = 1 ORDER BY rk, id",
                        // ASC with NULLS FIRST where K=2 lands on NULL
                        "SELECT id, iv, rk FROM (SELECT id, iv, rank() OVER (ORDER BY iv ASC) rk FROM rw) WHERE rk <= 2 ORDER BY rk, id",
                        // ASC with NULLS FIRST where K=4 crosses from NULL to non-NULL
                        "SELECT id, iv, rk FROM (SELECT id, iv, rank() OVER (ORDER BY iv ASC) rk FROM rw) WHERE rk <= 4 ORDER BY rk, id",
                        // DESC with NULLS LAST where K=9 lands on NULL (all trailing NULLs included!)
                        "SELECT id, iv, rk FROM (SELECT id, iv, rank() OVER (ORDER BY iv DESC) rk FROM rw) WHERE rk <= 9 ORDER BY rk, id",
                        // K larger than table size (n < K -> all rows returned)
                        "SELECT id, iv, rk FROM (SELECT id, iv, rank() OVER (ORDER BY iv DESC) rk FROM rw) WHERE rk <= 50 ORDER BY rk, id",
                        // Multi-column ORDER BY with ties and NULLs
                        "SELECT id, iv, lv, rk FROM (SELECT id, iv, lv, rank() OVER (ORDER BY iv DESC, lv ASC) rk FROM rw) WHERE rk <= 4 ORDER BY rk, id",
                        // dense_rank() <= 1 / = 1 rewritten; dense_rank() <= 3 untouched and exact
                        "SELECT id, iv, dr FROM (SELECT id, iv, dense_rank() OVER (ORDER BY iv DESC) dr FROM rw) WHERE dr <= 1 ORDER BY dr, id",
                        "SELECT id, iv, dr FROM (SELECT id, iv, dense_rank() OVER (ORDER BY iv DESC) dr FROM rw) WHERE dr <= 3 ORDER BY dr, id",
                        // All supported types
                        "SELECT id, bi, rk FROM (SELECT id, bi, rank() OVER (ORDER BY bi DESC) rk FROM rw) WHERE rk <= 3 ORDER BY rk, id",
                        "SELECT id, sh, rk FROM (SELECT id, sh, rank() OVER (ORDER BY sh ASC) rk FROM rw) WHERE rk <= 3 ORDER BY rk, id",
                        "SELECT id, dt, rk FROM (SELECT id, dt, rank() OVER (ORDER BY dt DESC) rk FROM rw) WHERE rk <= 3 ORDER BY rk, id",
                        "SELECT id, ts, rk FROM (SELECT id, ts, rank() OVER (ORDER BY ts ASC) rk FROM rw) WHERE rk <= 3 ORDER BY rk, id",
                        "SELECT id, str, rk FROM (SELECT id, str, rank() OVER (ORDER BY str ASC) rk FROM rw) WHERE rk <= 3 ORDER BY rk, id",
                        "SELECT id, vc, rk FROM (SELECT id, vc, rank() OVER (ORDER BY vc DESC) rk FROM rw) WHERE rk <= 3 ORDER BY rk, id",
                        "SELECT id, sym, rk FROM (SELECT id, sym, rank() OVER (ORDER BY sym ASC) rk FROM rw) WHERE rk <= 3 ORDER BY rk, id",
                        "SELECT id, dec, rk FROM (SELECT id, dec, rank() OVER (ORDER BY dec DESC) rk FROM rw) WHERE rk <= 4 ORDER BY rk, id",
                        // FLOAT / DOUBLE (excluded from key threshold rewrite due to 1e-10 tolerance; must still match LEGACY!)
                        "SELECT id, dv, rk FROM (SELECT id, dv, rank() OVER (ORDER BY dv ASC) rk FROM rw) WHERE rk <= 4 ORDER BY rk, id",
                        "SELECT id, fv, rk FROM (SELECT id, fv, rank() OVER (ORDER BY fv DESC) rk FROM rw) WHERE rk <= 4 ORDER BY rk, id"
                };

                final String[] expectedRank = {
                        // 0: Ties at boundary K=3
                        "id\tiv\trk\n5\t300\t1\n6\t300\t1\n2\t200\t3\n3\t200\t3\n4\t200\t3\n10\t200\t3\n",
                        // 1: K=1 with ties
                        "id\tiv\trk\n5\t300\t1\n6\t300\t1\n",
                        // 2: ASC with NULLS FIRST where K=2 lands on NULL
                        "id\tiv\trk\n7\tnull\t1\n8\tnull\t1\n",
                        // 3: ASC with NULLS FIRST where K=4 crosses from NULL to non-NULL
                        "id\tiv\trk\n7\tnull\t1\n8\tnull\t1\n9\t50\t3\n1\t100\t4\n",
                        // 4: DESC with NULLS LAST where K=9 lands on NULL
                        "id\tiv\trk\n5\t300\t1\n6\t300\t1\n2\t200\t3\n3\t200\t3\n4\t200\t3\n10\t200\t3\n1\t100\t7\n9\t50\t8\n7\tnull\t9\n8\tnull\t9\n",
                        // 5: K > row count
                        "id\tiv\trk\n5\t300\t1\n6\t300\t1\n2\t200\t3\n3\t200\t3\n4\t200\t3\n10\t200\t3\n1\t100\t7\n9\t50\t8\n7\tnull\t9\n8\tnull\t9\n",
                        // 6: Multi-column ORDER BY iv DESC, lv ASC
                        "id\tiv\tlv\trk\n5\t300\t3000\t1\n6\t300\t3000\t1\n10\t200\t1500\t3\n2\t200\t2000\t4\n3\t200\t2000\t4\n4\t200\t2000\t4\n",
                        // 7: dense_rank() <= 1
                        "id\tiv\tdr\n5\t300\t1\n6\t300\t1\n",
                        // 8: dense_rank() <= 3
                        "id\tiv\tdr\n5\t300\t1\n6\t300\t1\n2\t200\t2\n3\t200\t2\n4\t200\t2\n10\t200\t2\n1\t100\t3\n",
                        // 9: bi DESC
                        "id\tbi\trk\n9\t5\t1\n10\t5\t1\n7\t4\t3\n8\t4\t3\n",
                        // 10: sh ASC
                        "id\tsh\trk\n1\t10\t1\n2\t20\t2\n3\t20\t2\n",
                        // 11: dt DESC
                        "id\tdt\trk\n9\t2024-01-05T00:00:00.000Z\t1\n7\t2024-01-04T00:00:00.000Z\t2\n8\t2024-01-04T00:00:00.000Z\t2\n",
                        // 12: ts ASC
                        "id\tts\trk\n1\t2024-01-01T00:00:01.000000Z\t1\n2\t2024-01-01T00:00:02.000000Z\t2\n3\t2024-01-01T00:00:03.000000Z\t3\n",
                        // 13: str ASC
                        "id\tstr\trk\n5\t\t1\n6\t\t1\n2\ta\t3\n3\ta\t3\n10\ta\t3\n",
                        // 14: vc DESC
                        "id\tvc\trk\n7\tvc4\t1\n8\tvc4\t1\n1\tvc3\t3\n",
                        // 15: sym ASC
                        "id\tsym\trk\n5\t\t1\n6\t\t1\n2\ts1\t3\n3\ts1\t3\n10\ts1\t3\n",
                        // 16: dec DESC
                        "id\tdec\trk\n7\t30.00\t1\n8\t30.00\t1\n2\t20.50\t3\n3\t20.50\t3\n4\t20.50\t3\n10\t20.50\t3\n",
                        // 17: dv ASC (1.0/0.0 and -1.0/0.0 evaluate to NaN/NULL; -0.0 and 0.0 are peers)
                        "id\tdv\trk\n4\tnull\t1\n7\tnull\t1\n8\tnull\t1\n5\t-0.0\t4\n6\t0.0\t4\n",
                        // 18: fv DESC
                        "id\tfv\trk\n9\t5.0\t1\n10\t5.0\t1\n2\t2.0\t3\n3\t2.0\t3\n"
                };

                for (int i = 0; i < queries.length; i++) {
                    final String batch = runSql(QueryEngine.BATCH, queries[i]);
                    TestUtils.assertEquals("rank query #" + i + " diverged: " + queries[i], expectedRank[i], batch);
                }

                // Assert BATCH plan actually uses the bounded Top-K threshold pre-filter (Left join + limit) for rank() <= 3,
                // while LEGACY plan does not.
                final String batchRankPlan = explainSql(QueryEngine.BATCH, queries[0]);
                TestUtils.assertContains(batchRankPlan, "Left");
                TestUtils.assertContains(batchRankPlan, "limit:");
                final String legacyRankPlan = explainSql(QueryEngine.LEGACY, queries[0]);
                Assert.assertFalse("LEGACY plan must not contain rank threshold Left join:\n" + legacyRankPlan,
                        legacyRankPlan.contains("Left"));

                // Assert dense_rank() <= 3 is NOT rewritten via threshold join (only dense_rank() <= 1 is).
                Assert.assertFalse("dense_rank() <= 3 must not use threshold Left join",
                        explainSql(QueryEngine.BATCH, queries[8]).contains("Left"));
                TestUtils.assertContains(explainSql(QueryEngine.BATCH, queries[7]), "Left");

                // Empty table and all-NULL table edge cases.
                execute("CREATE TABLE empty_rw (id INT, iv INT)");
                final String qEmpty = "SELECT id, rk FROM (SELECT id, rank() OVER (ORDER BY iv DESC) rk FROM empty_rw) WHERE rk <= 3";
                TestUtils.assertEquals("id\trk\n", runSql(QueryEngine.BATCH, qEmpty));

                execute("CREATE TABLE all_null_rw (id INT, iv INT)");
                execute("INSERT INTO all_null_rw VALUES (1, NULL), (2, NULL), (3, NULL), (4, NULL), (5, NULL)");
                final String qAllNullDesc = "SELECT id, rk FROM (SELECT id, rank() OVER (ORDER BY iv DESC) rk FROM all_null_rw) WHERE rk <= 2 ORDER BY id";
                final String qAllNullAsc = "SELECT id, rk FROM (SELECT id, rank() OVER (ORDER BY iv ASC) rk FROM all_null_rw) WHERE rk <= 2 ORDER BY id";
                final String expectedAllNull = "id\trk\n1\t1\n2\t1\n3\t1\n4\t1\n5\t1\n";
                TestUtils.assertEquals(expectedAllNull, runSql(QueryEngine.BATCH, qAllNullDesc));
                TestUtils.assertEquals(expectedAllNull, runSql(QueryEngine.BATCH, qAllNullAsc));

                // WindowTopN M1 timestamp & order-dependence safety for rank() <= K:
                // 1) CTAS PARTITION BY DAY must preserve designated timestamp!
                final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    execute("CREATE TABLE ctas_rank AS (SELECT ts, iv FROM (SELECT ts, iv, rank() OVER (ORDER BY iv DESC) rk FROM rw) WHERE rk <= 3) PARTITION BY DAY");
                    try (TableReader reader = getReader("ctas_rank")) {
                        Assert.assertEquals("CTAS over rank() <= 3 must preserve designated timestamp", 0, reader.getMetadata().getTimestampIndex());
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(prevEngine);
                }
                // 2) twap(iv, ts) and first(iv)/last(iv) over rank() <= 3 preserve ascending timestamp order!
                final String qTwapRank = "SELECT twap(iv::DOUBLE, ts) FROM (SELECT ts, iv, rank() OVER (ORDER BY iv DESC) rk FROM rw) WHERE rk <= 3";
                final String qFirstLastRank = "SELECT first(iv), last(iv) FROM (SELECT ts, iv, rank() OVER (ORDER BY iv DESC) rk FROM rw) WHERE rk <= 3";
                TestUtils.assertEquals("twap\n262.5\n", runSql(QueryEngine.BATCH, qTwapRank));
                TestUtils.assertEquals("first\tlast\n200\t200\n", runSql(QueryEngine.BATCH, qFirstLastRank));

                // 3) C1: 4-byte UTF-8 U+1F600 vs U+E000 (UTF-16 surrogate pair < U+E000, while Unicode code point > U+E000):
                // STRING and SYMBOL sort by UTF-16 code units (must NOT use threshold pre-filter); VARCHAR sorts by UTF-8.
                execute("CREATE TABLE utf4_rw (id INT, str STRING, sym SYMBOL, vc VARCHAR)");
                execute("INSERT INTO utf4_rw VALUES (1, '\uD83D\uDE00', '\uD83D\uDE00', '\uD83D\uDE00'), (2, '\uE000', '\uE000', '\uE000'), (3, 'a', 'a', 'a'), (4, NULL, NULL, NULL)");
                final String[] utf4Queries = {
                        "SELECT id, rk FROM (SELECT id, rank() OVER (ORDER BY str ASC) rk FROM utf4_rw) WHERE rk <= 2 ORDER BY rk, id",
                        "SELECT id, rk FROM (SELECT id, rank() OVER (ORDER BY str DESC) rk FROM utf4_rw) WHERE rk <= 1 ORDER BY rk, id",
                        "SELECT id, rk FROM (SELECT id, rank() OVER (ORDER BY sym ASC) rk FROM utf4_rw) WHERE rk <= 2 ORDER BY rk, id",
                        "SELECT id, rk FROM (SELECT id, rank() OVER (ORDER BY sym DESC) rk FROM utf4_rw) WHERE rk <= 1 ORDER BY rk, id",
                        "SELECT id, rk FROM (SELECT id, rank() OVER (ORDER BY vc ASC) rk FROM utf4_rw) WHERE rk <= 2 ORDER BY rk, id",
                        "SELECT id, rk FROM (SELECT id, rank() OVER (ORDER BY vc DESC) rk FROM utf4_rw) WHERE rk <= 1 ORDER BY rk, id"
                };
                final String[] expectedUtf4 = {
                        "id\trk\n4\t1\n3\t2\n",
                        "id\trk\n2\t1\n",
                        "id\trk\n4\t1\n3\t2\n",
                        "id\trk\n2\t1\n",
                        "id\trk\n4\t1\n3\t2\n",
                        "id\trk\n1\t1\n"
                };
                for (int i = 0; i < utf4Queries.length; i++) {
                    TestUtils.assertEquals("utf4 rank #" + i, expectedUtf4[i], runSql(QueryEngine.BATCH, utf4Queries[i]));
                }
                Assert.assertFalse("STRING rank must not use threshold Left join", explainSql(QueryEngine.BATCH, utf4Queries[0]).contains("Left"));
                Assert.assertFalse("SYMBOL rank must not use threshold Left join", explainSql(QueryEngine.BATCH, utf4Queries[2]).contains("Left"));
                TestUtils.assertContains(explainSql(QueryEngine.BATCH, utf4Queries[4]), "Left");

                // 4) H2: scalar subquery in ProjectPlan below WindowPlan, volatile filter, fallible CHAR::INT filter/project, and NULLS LAST guards.
                final String qScalarProjRank = "SELECT id, adj, rk FROM (SELECT id, adj, rank() OVER (ORDER BY iv DESC) rk FROM (SELECT id, iv, iv + (SELECT min(iv) FROM rw) adj FROM rw)) WHERE rk <= 3 ORDER BY rk, id";
                TestUtils.assertEquals("""
                        id\tadj\trk
                        5\t350\t1
                        6\t350\t1
                        2\t250\t3
                        3\t250\t3
                        4\t250\t3
                        10\t250\t3
                        """, runSql(QueryEngine.BATCH, qScalarProjRank));
                Assert.assertFalse("scalar subquery in ProjectPlan below WindowPlan must not trigger threshold Left join",
                        explainSql(QueryEngine.BATCH, qScalarProjRank).contains("Left"));

                final String qVolatileFilterRank = "SELECT id, rk FROM (SELECT id, rank() OVER (ORDER BY iv DESC) rk FROM rw WHERE rnd_int(1, 2, 0) > 0) WHERE rk <= 3 ORDER BY rk, id";
                TestUtils.assertEquals("id\trk\n5\t1\n6\t1\n2\t3\n3\t3\n4\t3\n10\t3\n", runSqlOnce(QueryEngine.BATCH, qVolatileFilterRank));
                Assert.assertFalse("volatile filter below WindowPlan must not trigger threshold Left join",
                        explainSql(QueryEngine.BATCH, qVolatileFilterRank).contains("Left"));

                final String qOuterNullsFirst = "SELECT id, iv, rk FROM (SELECT id, iv, rank() OVER (ORDER BY iv DESC) rk FROM rw) WHERE rk <= 9 ORDER BY iv DESC NULLS FIRST, id";
                TestUtils.assertEquals("""
                        id\tiv\trk
                        7\tnull\t9
                        8\tnull\t9
                        5\t300\t1
                        6\t300\t1
                        2\t200\t3
                        3\t200\t3
                        4\t200\t3
                        10\t200\t3
                        1\t100\t7
                        9\t50\t8
                        """, runSql(QueryEngine.BATCH, qOuterNullsFirst));

                execute("CREATE TABLE bad_rw (id INT, iv INT, ch CHAR)");
                execute("INSERT INTO bad_rw VALUES (1, 10, '5'), (2, 20, 'x')");
                final String qFallibleRankProj = "SELECT id, rk FROM (SELECT id, ch::INT v, rank() OVER (ORDER BY iv DESC) rk FROM bad_rw) WHERE rk <= 1";
                Assert.assertFalse("fallible ProjectPlan below WindowPlan must not trigger threshold Left join",
                        explainSql(QueryEngine.BATCH, qFallibleRankProj).contains("Left"));
                final String qFallibleRankFilter = "SELECT id, rk FROM (SELECT id, rank() OVER (ORDER BY iv DESC) rk FROM bad_rw WHERE ch::INT > 0) WHERE rk <= 1";
                Assert.assertFalse("fallible FilterPlan below WindowPlan must not trigger threshold Left join",
                        explainSql(QueryEngine.BATCH, qFallibleRankFilter).contains("Left"));
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testScalarSubqueryFilterPreservesIntervalPruning() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE ts_prune (ts TIMESTAMP, k SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO ts_prune
                        SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L),
                               ('s' || (x % 3))::SYMBOL,
                               (x % 10)::DOUBLE
                        FROM long_sequence(240)
                        """);

                double total = 0.0;
                int totalCnt = 0;
                for (int x = 1; x <= 240; x++) {
                    if (x % 3 != 0) {
                        total += x % 10;
                        totalCnt++;
                    }
                }
                final double avg = total / totalCnt;
                int expectedCnt = 0;
                double expectedSum = 0.0;
                for (int x = 193; x <= 240; x++) {
                    if (x % 3 != 0 && (x % 10) > avg) {
                        expectedCnt++;
                        expectedSum += x % 10;
                    }
                }
                final String expected = "c\ts\n" + expectedCnt + "\t" + expectedSum + "\n";

                // Common filter predicate beside a timestamp range and a scalar subquery must keep
                // Interval Scan pruning rather than materializing the full filtered table via Shared Read.
                final String sql = """
                        SELECT count() c, sum(v) s
                        FROM ts_prune
                        WHERE k IN ('s1', 's2')
                          AND ts >= '2024-01-09'
                          AND v > (SELECT avg(v) FROM ts_prune WHERE k IN ('s1', 's2'))
                        """;
                TestUtils.assertEquals(expected, runSql(QueryEngine.LEGACY, sql));
                TestUtils.assertEquals(expected, runSql(QueryEngine.BATCH, sql));
                final String batchPlan = explainSql(QueryEngine.BATCH, sql);
                TestUtils.assertContains(batchPlan, "Interval Scan");
                Assert.assertFalse("must not materialize full scan via Shared Read:\n" + batchPlan,
                        batchPlan.contains("Shared Read"));
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    private static int countOccurrences(String haystack, String needle) {
        int count = 0;
        int idx = 0;
        while ((idx = haystack.indexOf(needle, idx)) >= 0) {
            count++;
            idx += needle.length();
        }
        return count;
    }

    private String explainSql(QueryEngine engine, String sql) throws Exception {
        return runSql(engine, "EXPLAIN " + sql);
    }

    private String runSql(QueryEngine engine, String sql) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(engine);
        try (RecordCursorFactory factory = select(sql);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final StringSink first = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), first);
            cursor.toTop();
            final StringSink second = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), second);
            TestUtils.assertEquals("toTop() second pass diverged on " + engine + " for: " + sql, first, second);
            return first.toString();
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    /**
     * Single-pass execution helper strictly for genuinely non-deterministic queries (e.g., rnd_int()).
     */
    private String runSqlOnce(QueryEngine engine, String sql) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(engine);
        try (RecordCursorFactory factory = select(sql);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final StringSink sink = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
            return sink.toString();
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }
}
