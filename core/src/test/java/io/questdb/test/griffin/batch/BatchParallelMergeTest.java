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
import io.questdb.cairo.read.ColumnReadMode;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.ExchangeEvidence;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Exhaustive verification of parallel ordered {@code UNION ALL} merges ({@code PhysicalParallelMerge} /
 * {@code ParallelMergeInput} / {@code MergeRanges} / descending {@code Slices}): N-way merges, ASC/DESC,
 * ties, NULLs, mixed TIMESTAMP/TIMESTAMP_NS, shared SYMBOL restoration, branch filters/projections,
 * native/Parquet/WAL partitions, downstream pipeline fusion, brief-LIMIT and 1-thread fast paths,
 * fallbacks, and tight memory-limit zero-leak behavior.
 */
public class BatchParallelMergeTest extends AbstractCairoTest {

    @Test(timeout = 120_000)
    public void testTwoThreeAndEightWayOrderedMergeAscAndDesc() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            // 8 branches with interleaved timestamps totaling > 80_000 rows (> PARALLEL_MERGE_MIN_ROWS = 65_536)
            for (int b = 0; b < 8; b++) {
                engine.execute("CREATE TABLE m" + b + " AS ("
                        + "SELECT (x * 1_000 + " + (b * 111) + ")::TIMESTAMP ts, "
                        + b + "::INT src, x::LONG seq, ('v' || (x % 17))::VARCHAR tag "
                        + "FROM long_sequence(10_500)"
                        + ") TIMESTAMP(ts) PARTITION BY DAY", context);
            }

            final String twoWay = "SELECT ts, src, seq, tag FROM m0 UNION ALL SELECT ts, src, seq, tag FROM m1";
            final String threeWay = twoWay + " UNION ALL SELECT ts, src, seq, tag FROM m2";
            final StringBuilder eightWay = new StringBuilder();
            for (int b = 0; b < 8; b++) {
                if (b > 0) {
                    eightWay.append(" UNION ALL ");
                }
                eightWay.append("SELECT ts, src, seq, tag FROM m").append(b);
            }

            // Grow m0 and m1 so even 2-way exceeds 65_536 rows and splits into multiple parallel ranges.
            engine.execute("INSERT INTO m0 SELECT ((x + 10_500) * 1_000)::TIMESTAMP, 0, x + 10_500, ('v' || (x % 17))::VARCHAR FROM long_sequence(25_000)", context);
            engine.execute("INSERT INTO m1 SELECT ((x + 10_500) * 1_000 + 500)::TIMESTAMP, 1, x + 10_500, ('v' || (x % 17))::VARCHAR FROM long_sequence(25_000)", context);

            for (String base : new String[]{twoWay, threeWay, eightWay.toString()}) {
                for (String dir : new String[]{"ASC", "DESC"}) {
                    final String sql = base + " ORDER BY ts " + dir;
                    final String plan = explain(compiler, context, sql);
                    TestUtils.assertContains(plan, "Merge Union All");
                    TestUtils.assertContains(plan, "merges time ranges in parallel");
                    assertMergeWorkers(plan, 4);

                    final ExchangeEvidence evidence = new ExchangeEvidence();
                    assertMatchesLegacy(sql, compiler, context, evidence);
                    Assert.assertTrue("expected multiple parallel range morsels for " + sql + ", got " + evidence.getMorsels(),
                            evidence.getMorsels() > 1);
                }
            }
        });
    }

    @Test(timeout = 120_000)
    public void testDisjointDateRangesSingleBranchPassThrough() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 8_192);
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            // 3 completely disjoint days (30_000 rows each = 90_000 total); day 2 converted to Parquet
            engine.execute("CREATE TABLE d0 AS (SELECT timestamp_sequence('2024-01-01', 1_000_000) ts, 0::INT b, x::LONG v FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE d1 AS (SELECT timestamp_sequence('2024-01-02', 1_000_000) ts, 1::INT b, x::LONG v FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE d2 AS (SELECT timestamp_sequence('2024-01-03', 1_000_000) ts, 2::INT b, x::LONG v FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("ALTER TABLE d1 CONVERT PARTITION TO PARQUET LIST '2024-01-02'", context);

            final String base = "SELECT ts, b, v FROM d0 UNION ALL SELECT ts, b, v FROM d1 UNION ALL SELECT ts, b, v FROM d2";
            for (String dir : new String[]{"ASC", "DESC"}) {
                final String sql = base + " ORDER BY ts " + dir;
                final String plan = explain(compiler, context, sql);
                TestUtils.assertContains(plan, "merges time ranges in parallel");
                assertMatchesLegacy(sql, compiler, context, null);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testIdenticalTimestampsStrictBranchTieOrder() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            // Case 1: 100% identical single timestamp across 4 branches (80_000 rows total)
            for (int b = 0; b < 4; b++) {
                engine.execute("CREATE TABLE same" + b + " AS ("
                        + "SELECT '2024-06-01T12:00:00.000000Z'::TIMESTAMP ts, "
                        + b + "::INT branch, x::LONG row_num "
                        + "FROM long_sequence(20_000)"
                        + ") TIMESTAMP(ts) PARTITION BY DAY", context);
            }
            final String allSame = "SELECT ts, branch, row_num FROM same0"
                    + " UNION ALL SELECT ts, branch, row_num FROM same1"
                    + " UNION ALL SELECT ts, branch, row_num FROM same2"
                    + " UNION ALL SELECT ts, branch, row_num FROM same3";
            for (String dir : new String[]{"ASC", "DESC"}) {
                final String sql = allSame + " ORDER BY ts " + dir;
                final String plan = explain(compiler, context, sql);
                TestUtils.assertContains(plan, "merges time ranges in parallel");
                assertMatchesLegacy(sql, compiler, context, null);
            }

            // Case 2: Multiple heavy-tie timestamp buckets across 4 branches (80_000 rows total)
            for (int b = 0; b < 4; b++) {
                engine.execute("CREATE TABLE ties" + b + " AS ("
                        + "SELECT (((x - 1) / 500) * 1_000_000)::TIMESTAMP ts, "
                        + b + "::INT branch, x::LONG row_num "
                        + "FROM long_sequence(20_000)"
                        + ") TIMESTAMP(ts) PARTITION BY DAY", context);
            }
            final String multiTies = "SELECT ts, branch, row_num FROM ties0"
                    + " UNION ALL SELECT ts, branch, row_num FROM ties1"
                    + " UNION ALL SELECT ts, branch, row_num FROM ties2"
                    + " UNION ALL SELECT ts, branch, row_num FROM ties3";
            for (String dir : new String[]{"ASC", "DESC"}) {
                final String sql = multiTies + " ORDER BY ts " + dir;
                final ExchangeEvidence evidence = new ExchangeEvidence();
                assertMatchesLegacy(sql, compiler, context, evidence);
                Assert.assertTrue("expected parallel ranges for heavy ties", evidence.getMorsels() > 1);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testNullTimestampsAndAllNullBranches() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            // Non-designated ordered tables can store leading NULL timestamps; designated tables cannot, so test
            // both NULL-bearing and normal timestamp-partitioned tables (including empty branch).
            engine.execute("CREATE TABLE n0 (ts TIMESTAMP, b INT, v LONG) TIMESTAMP(ts) PARTITION BY NONE", context);
            engine.execute("CREATE TABLE n1 (ts TIMESTAMP, b INT, v LONG) TIMESTAMP(ts) PARTITION BY NONE", context);
            engine.execute("CREATE TABLE n_empty (ts TIMESTAMP, b INT, v LONG) TIMESTAMP(ts) PARTITION BY DAY", context);

            engine.execute("INSERT INTO n0 SELECT (x * 1_000)::TIMESTAMP, 0, x FROM long_sequence(40_000)", context);
            engine.execute("INSERT INTO n1 SELECT (x * 1_000 + 500)::TIMESTAMP, 1, x FROM long_sequence(40_000)", context);

            // Empty branch merged with populated branches
            final String withEmpty = "SELECT ts, b, v FROM n0 UNION ALL SELECT ts, b, v FROM n_empty UNION ALL SELECT ts, b, v FROM n1";
            for (String dir : new String[]{"ASC", "DESC"}) {
                final String sql = withEmpty + " ORDER BY ts " + dir;
                final String plan = explain(compiler, context, sql);
                TestUtils.assertContains(plan, "merges time ranges in parallel");
                assertMatchesLegacy(sql, compiler, context, null);
            }

            // All empty branches -> 0 rows cleanly
            final String allEmpty = "SELECT ts, b, v FROM n_empty UNION ALL SELECT ts, b, v FROM n_empty";
            for (String dir : new String[]{"ASC", "DESC"}) {
                assertMatchesLegacy(allEmpty + " ORDER BY ts " + dir, compiler, context, null);
            }

            // Tables with NULL timestamps via CAST/non-designated order (ordered merge with NULLs first in ASC, last in DESC)
            engine.execute("CREATE TABLE raw_null0 AS ("
                    + "SELECT CASE WHEN x <= 500 THEN NULL::TIMESTAMP ELSE (x * 1_000)::TIMESTAMP END ts, 0::INT b, x::LONG v "
                    + "FROM long_sequence(40_000))", context);
            engine.execute("CREATE TABLE raw_null1 AS ("
                    + "SELECT CASE WHEN x <= 300 THEN NULL::TIMESTAMP ELSE (x * 1_000 + 500)::TIMESTAMP END ts, 1::INT b, x::LONG v "
                    + "FROM long_sequence(40_000))", context);
            final String nullMerge = "SELECT ts, b, v FROM raw_null0 UNION ALL SELECT ts, b, v FROM raw_null1";
            for (String dir : new String[]{"ASC", "DESC"}) {
                assertMatchesLegacy(nullMerge + " ORDER BY ts " + dir, compiler, context, null);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testMixedTimestampAndTimestampNsCast() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            // Mix exact microsecond ties (us * 1000 == ns) and sub-microsecond nanos (+500ns)
            engine.execute("CREATE TABLE t_us AS ("
                    + "SELECT (x * 100)::TIMESTAMP ts, 0::INT src, x::LONG v "
                    + "FROM long_sequence(40_000)"
                    + ") TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE t_ns AS ("
                    + "SELECT ((x * 100_000) + CASE WHEN x % 2 = 0 THEN 0 ELSE 500 END)::TIMESTAMP_NS ts, 1::INT src, x::LONG v "
                    + "FROM long_sequence(40_000)"
                    + ") TIMESTAMP(ts) PARTITION BY DAY", context);

            // 1) Mixed TIMESTAMP_NS + TIMESTAMP via order-preserving TIMESTAMP_NS -> TIMESTAMP cast with designated timestamp:
            // hits parallel Merge Union All with mixed FrameTable units (branch 0 nano -> output micro, branch 1 micro),
            // verifying exact tie placement across sub-microsecond (+500ns) values that truncate to the same microsecond!
            final String mixedNarrow = "((SELECT ts::TIMESTAMP AS ts, src, v FROM t_ns) TIMESTAMP(ts)) UNION ALL SELECT ts, src, v FROM t_us";
            for (String dir : new String[]{"ASC", "DESC"}) {
                final String sql = mixedNarrow + " ORDER BY ts " + dir;
                final String plan = explain(compiler, context, sql);
                TestUtils.assertContains(plan, "Merge Union All");
                TestUtils.assertContains(plan, "merges time ranges in parallel");
                final ExchangeEvidence evidence = new ExchangeEvidence();
                assertMatchesLegacy(sql, compiler, context, evidence);
                Assert.assertTrue("expected parallel ranges for mixed TIMESTAMP_NS/TIMESTAMP", evidence.getMorsels() > 1);
            }

            // Also reverse branch order (t_us first, t_ns cast second) so ties test branch 0 < branch 1 both ways
            final String mixedNarrowRev = "SELECT ts, src, v FROM t_us UNION ALL ((SELECT ts::TIMESTAMP AS ts, src, v FROM t_ns) TIMESTAMP(ts))";
            for (String dir : new String[]{"ASC", "DESC"}) {
                final String sql = mixedNarrowRev + " ORDER BY ts " + dir;
                final String plan = explain(compiler, context, sql);
                TestUtils.assertContains(plan, "merges time ranges in parallel");
                assertMatchesLegacy(sql, compiler, context, null);
            }

            // 2) Both branches native TIMESTAMP_NS -> parallel Merge Union All
            engine.execute("CREATE TABLE t_ns2 AS ("
                    + "SELECT ((x * 100_000) + 250)::TIMESTAMP_NS ts, 2::INT src, x::LONG v "
                    + "FROM long_sequence(40_000)"
                    + ") TIMESTAMP(ts) PARTITION BY DAY", context);
            final String bothNs = "SELECT ts, src, v FROM t_ns UNION ALL SELECT ts, src, v FROM t_ns2";
            for (String dir : new String[]{"ASC", "DESC"}) {
                final String sql = bothNs + " ORDER BY ts " + dir;
                final String plan = explain(compiler, context, sql);
                TestUtils.assertContains(plan, "merges time ranges in parallel");
                assertMatchesLegacy(sql, compiler, context, null);
            }

            // 3) Implicit widening cast TIMESTAMP + TIMESTAMP_NS (matches legacy)
            final String implicitCast = "SELECT ts, src, v FROM t_us UNION ALL SELECT ts, src, v FROM t_ns";
            for (String dir : new String[]{"ASC", "DESC"}) {
                assertMatchesLegacy(implicitCast + " ORDER BY ts " + dir, compiler, context, null);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testSharedSymbolRestorationAndChainedCasts() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            // 3 tables with overlapping/distinct SYMBOL vocabularies
            engine.execute("CREATE TABLE s0 AS (SELECT (x * 1_000)::TIMESTAMP ts, ('sym_' || (x % 13))::SYMBOL s, x::INT v FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE s1 AS (SELECT (x * 1_000 + 300)::TIMESTAMP ts, ('sym_' || ((x + 5) % 19))::SYMBOL s, x::INT v FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE s2 AS (SELECT (x * 1_000 + 600)::TIMESTAMP ts, ('other_' || (x % 11))::SYMBOL s, x::INT v FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY DAY", context);

            final String symSql = "SELECT ts, s, v FROM s0 UNION ALL SELECT ts, s, v FROM s1 UNION ALL SELECT ts, s, v FROM s2";
            for (String dir : new String[]{"ASC", "DESC"}) {
                final String sql = symSql + " ORDER BY ts " + dir;
                final String plan = explain(compiler, context, sql);
                TestUtils.assertContains(plan, "merges time ranges in parallel");
                assertMatchesLegacy(sql, compiler, context, null);
            }

            // Chained casts: DATE -> TIMESTAMP -> STRING across 3 merged branches (matches BatchEngineTest semantics)
            engine.execute("CREATE TABLE c0 AS (SELECT (x * 86_400_000)::DATE d, (x * 1_000)::TIMESTAMP ts FROM long_sequence(25_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE c1 AS (SELECT (x * 86_400_000_000)::TIMESTAMP d, (x * 1_000 + 300)::TIMESTAMP ts FROM long_sequence(25_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE c2 AS (SELECT ('tag_' || x)::STRING d, (x * 1_000 + 600)::TIMESTAMP ts FROM long_sequence(25_000)) TIMESTAMP(ts) PARTITION BY DAY", context);

            final String chainSql = "SELECT d, ts FROM c0 UNION ALL SELECT d, ts FROM c1 UNION ALL SELECT d, ts FROM c2 ORDER BY ts";
            final String chainPlan = explain(compiler, context, chainSql);
            TestUtils.assertContains(chainPlan, "merges time ranges in parallel");
            // Verify batch matches 1-thread batch (nested union cast semantics: DATE->TIMESTAMP->STRING)
            final String batch4 = rows(compiler, context, QueryEngine.BATCH, chainSql);
            final String batch1 = rows(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ d, ts FROM (" + chainSql + ")");
            TestUtils.assertEquals(batch1, batch4);
        });
    }

    @Test(timeout = 120_000)
    public void testBranchFiltersAndComputedProjections() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 8_192);
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE f0 AS (SELECT (x * 1_000)::TIMESTAMP ts, (x % 10)::INT k, x::LONG v, ('s' || (x % 7))::SYMBOL sym FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE f1 AS (SELECT (x * 1_000 + 500)::TIMESTAMP ts, (x % 10)::INT k, x::LONG v, ('s' || (x % 7))::SYMBOL sym FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("ALTER TABLE f1 CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);

            final String sql = "SELECT ts, k, v * 2 + 1 AS w, concat('a_', sym) AS label FROM f0 WHERE k IN (1, 3, 5) AND v > 100"
                    + " UNION ALL "
                    + "SELECT ts, k, v * 3 - 1 AS w, concat('b_', sym) AS label FROM f1 WHERE sym = 's2' OR k = 7";
            for (String dir : new String[]{"ASC", "DESC"}) {
                final String q = sql + " ORDER BY ts " + dir;
                final String plan = explain(compiler, context, q);
                TestUtils.assertContains(plan, "merges time ranges in parallel");
                assertMatchesLegacy(q, compiler, context, null);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testNativeParquetMixedAndWalTables() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 8_192);
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            // NO_WAL mixed native + Parquet
            engine.execute("CREATE TABLE p0 (ts TIMESTAMP, src INT, v LONG, txt VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("CREATE TABLE p1 (ts TIMESTAMP, src INT, v LONG, txt VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO p0 SELECT timestamp_sequence('2024-01-01', 2_000_000), 0, x, ('p0_' || x)::VARCHAR FROM long_sequence(20_000)", context);
            engine.execute("INSERT INTO p0 SELECT timestamp_sequence('2024-01-02', 2_000_000), 0, x + 20_000, ('p0_' || x)::VARCHAR FROM long_sequence(20_000)", context);
            engine.execute("INSERT INTO p1 SELECT timestamp_sequence('2024-01-01T00:00:01', 2_000_000), 1, x, ('p1_' || x)::VARCHAR FROM long_sequence(20_000)", context);
            engine.execute("INSERT INTO p1 SELECT timestamp_sequence('2024-01-02T00:00:01', 2_000_000), 1, x + 20_000, ('p1_' || x)::VARCHAR FROM long_sequence(20_000)", context);

            // Convert day 1 of p0 and BOTH days of p1 to Parquet -> tests native+Parquet mixed AND all-Parquet branches
            engine.execute("ALTER TABLE p0 CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);
            engine.execute("ALTER TABLE p1 CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'", context);

            final String pqSql = "SELECT ts, src, v, txt FROM p0 UNION ALL SELECT ts, src, v, txt FROM p1";
            for (String dir : new String[]{"ASC", "DESC"}) {
                final String q = pqSql + " ORDER BY ts " + dir;
                final String plan = explain(compiler, context, q);
                TestUtils.assertContains(plan, "merges time ranges in parallel");
                assertMatchesLegacy(q, compiler, context, null);
            }

            // WAL tables with out-of-order inserts
            engine.execute("CREATE TABLE w0 (ts TIMESTAMP, src INT, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
            engine.execute("CREATE TABLE w1 (ts TIMESTAMP, src INT, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
            engine.execute("INSERT INTO w0 SELECT timestamp_sequence('2024-03-02', 1_000_000), 0, x FROM long_sequence(20_000)", context);
            engine.execute("INSERT INTO w0 SELECT timestamp_sequence('2024-03-01', 1_000_000), 0, x + 20_000 FROM long_sequence(20_000)", context);
            engine.execute("INSERT INTO w1 SELECT timestamp_sequence('2024-03-01T00:00:00.5', 1_000_000), 1, x FROM long_sequence(40_000)", context);
            drainWalQueue(engine);

            final String walSql = "SELECT ts, src, v FROM w0 UNION ALL SELECT ts, src, v FROM w1";
            for (String dir : new String[]{"ASC", "DESC"}) {
                final String q = walSql + " ORDER BY ts " + dir;
                final String plan = explain(compiler, context, q);
                TestUtils.assertContains(plan, "merges time ranges in parallel");
                assertMatchesLegacy(q, compiler, context, null);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testDownstreamPipelineFusionZeroIntermediateGather() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE a AS (SELECT timestamp_sequence('2024-01-01', 1_000_000) ts, (x % 12)::INT k, ('s' || (x % 8))::SYMBOL sym, x::LONG v FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE b AS (SELECT timestamp_sequence('2024-01-01T00:00:00.5', 1_000_000) ts, (x % 12)::INT k, ('s' || (x % 8))::SYMBOL sym, (x * 2)::LONG v FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE c AS (SELECT timestamp_sequence('2024-01-01', 2_000_000) ts, (x % 12)::INT k, (x * 10)::LONG price FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY DAY", context);

            final String unionAsc = "(SELECT ts, k, sym, v FROM a UNION ALL SELECT ts, k, sym, v FROM b ORDER BY ts)";

            // 1) SAMPLE BY fused directly over parallel Merge Union All (0 intermediate Ordered Gather)
            final String sampleBySql = "SELECT ts, count(), sum(v) FROM " + unionAsc + " SAMPLE BY 1h";
            final String samplePlan = explain(compiler, context, sampleBySql);
            TestUtils.assertContains(samplePlan, "Merge Union All");
            TestUtils.assertContains(samplePlan, "merges time ranges in parallel");
            Assert.assertFalse("unexpected intermediate Ordered Gather in SAMPLE BY over Merge Union All:\n" + samplePlan,
                    hasGatherBetween(samplePlan, "Stream Group By", "Merge Union All")
                            || hasGatherBetween(samplePlan, "Sample By", "Merge Union All"));
            assertMatchesLegacy(sampleBySql, compiler, context, null);

            // 2) ASOF JOIN FRAME_LOOKUP fused directly over parallel Merge Union All (0 intermediate Ordered Gather)
            final String asofSql = "SELECT u.ts, u.v, c.price FROM " + unionAsc + " u ASOF JOIN c";
            final String asofPlan = explain(compiler, context, asofSql);
            TestUtils.assertContains(asofPlan, "Merge Union All");
            TestUtils.assertContains(asofPlan, "merges time ranges in parallel");
            Assert.assertFalse("unexpected intermediate Ordered Gather in ASOF JOIN over Merge Union All:\n" + asofPlan,
                    hasGatherBetween(asofPlan, "Asof Join", "Merge Union All"));
            assertMatchesLegacy(asofSql, compiler, context, null);

            // 3) Order-sensitive GROUP BY sym and Stream GROUP BY ts fused directly over parallel Merge Union All (0 intermediate Ordered Gather)
            final String groupBySql = "SELECT sym, first(v), last(v), count() FROM " + unionAsc + " GROUP BY sym ORDER BY sym";
            final String groupPlan = explain(compiler, context, groupBySql);
            TestUtils.assertContains(groupPlan, "Merge Union All");
            TestUtils.assertContains(groupPlan, "merges time ranges in parallel");
            Assert.assertFalse("unexpected intermediate Ordered Gather in GROUP BY over Merge Union All:\n" + groupPlan,
                    hasGatherBetween(groupPlan, "Partial Group By", "Merge Union All"));
            assertMatchesLegacy(groupBySql, compiler, context, null);

            final String streamGroupSql = "SELECT ts, count(), sum(v) FROM " + unionAsc + " GROUP BY ts";
            final String streamGroupPlan = explain(compiler, context, streamGroupSql);
            TestUtils.assertContains(streamGroupPlan, "Merge Union All");
            TestUtils.assertContains(streamGroupPlan, "merges time ranges in parallel");
            Assert.assertFalse("unexpected intermediate Ordered Gather in Stream GROUP BY over Merge Union All:\n" + streamGroupPlan,
                    hasGatherBetween(streamGroupPlan, "Stream Group By", "Merge Union All"));
            assertMatchesLegacy(streamGroupSql, compiler, context, null);

            // 4) WINDOW over parallel ordered UNION ALL (0 intermediate Ordered Gather between Window and Merge)
            final String windowSql = "SELECT ts, v, sum(v) OVER (ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) s FROM " + unionAsc;
            final String windowPlan = explain(compiler, context, windowSql);
            TestUtils.assertContains(windowPlan, "Merge Union All");
            TestUtils.assertContains(windowPlan, "merges time ranges in parallel");
            Assert.assertFalse("unexpected intermediate Ordered Gather in WINDOW over Merge Union All:\n" + windowPlan,
                    hasGatherBetween(windowPlan, "Window", "Merge Union All"));
            assertMatchesLegacy(windowSql, compiler, context, null);
        });
    }

    @Test(timeout = 120_000)
    public void testBriefLimitAndNegativeLimitGuardrails() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE la AS (SELECT timestamp_sequence('2024-01-01', 1_000_000) ts, 0::INT b, x::LONG v FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE lb AS (SELECT timestamp_sequence('2024-01-01T00:00:00.5', 1_000_000) ts, 1::INT b, x::LONG v FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY DAY", context);

            // Brief LIMIT 10 -> serial streaming Merge Union All (Workers = 1, note "streams rows for a small LIMIT")
            for (String dir : new String[]{"ASC", "DESC"}) {
                final String briefSql = "SELECT ts, b, v FROM la UNION ALL SELECT ts, b, v FROM lb ORDER BY ts " + dir + " LIMIT 10";
                final String plan = explain(compiler, context, briefSql);
                TestUtils.assertContains(plan, "Merge Union All");
                TestUtils.assertContains(plan, "streams rows for a small LIMIT");
                assertMergeWorkers(plan, 1);
                Assert.assertFalse("brief LIMIT should not use parallel range merge:\n" + plan,
                        plan.contains("merges time ranges in parallel"));
                assertMatchesLegacy(briefSql, compiler, context, null);
            }

            // Negative LIMIT -10 (last 10 rows) in ASC and DESC
            for (String dir : new String[]{"ASC", "DESC"}) {
                final String negLimitSql = "SELECT ts, b, v FROM la UNION ALL SELECT ts, b, v FROM lb ORDER BY ts " + dir + " LIMIT -10";
                assertMatchesLegacy(negLimitSql, compiler, context, null);
            }

            // LIMIT 0 in ASC and DESC -> 0 rows cleanly
            for (String dir : new String[]{"ASC", "DESC"}) {
                final String zeroLimitSql = "SELECT ts, b, v FROM la UNION ALL SELECT ts, b, v FROM lb ORDER BY ts " + dir + " LIMIT 0";
                assertMatchesLegacy(zeroLimitSql, compiler, context, null);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testFallbacksUnseekableRightBranchSortObservedAndFallible() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE fa AS (SELECT (x * 1_000)::TIMESTAMP ts, x::LONG v, ('100')::VARCHAR s FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE fb AS (SELECT (x * 1_000 + 500)::TIMESTAMP ts, x::LONG v, CASE WHEN x = 500 THEN 'bad' ELSE '200' END::VARCHAR s FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);

            // 1) Unseekable subquery branch (Function Scan) -> falls back cleanly to serial Merge Union All
            final String unseekable = "SELECT ts, v FROM fa UNION ALL SELECT (x * 1_000 + 250)::TIMESTAMP ts, x v FROM long_sequence(100) ORDER BY ts";
            final String unseekablePlan = explain(compiler, context, unseekable);
            Assert.assertFalse("unseekable branch must not use parallel merge:\n" + unseekablePlan,
                    unseekablePlan.contains("merges time ranges in parallel"));
            assertMatchesLegacy(unseekable, compiler, context, null);

            // 2) rightBranchSort != null on drivers > 1 without brief LIMIT -> uses parallel Partial Sort + Sort
            final String rightSorted = "SELECT ts, v FROM fa UNION ALL (SELECT * FROM ((SELECT (x * 1_000 + 250)::TIMESTAMP ts, x v FROM long_sequence(5_000)) TIMESTAMP(ts)) ORDER BY ts DESC LIMIT 3_000) ORDER BY ts";
            final String rightSortedPlan = explain(compiler, context, rightSorted);
            TestUtils.assertContains(rightSortedPlan, "Merge Union All");
            TestUtils.assertContains(rightSortedPlan, "Partial Sort");
            assertMatchesLegacy(rightSorted, compiler, context, null);

            // 3) Observed / non-deterministic expression in branch -> falls back cleanly
            final String observed = "SELECT ts, rnd_int(1, 10, 0) r FROM fa UNION ALL SELECT ts, rnd_int(1, 10, 0) r FROM fb ORDER BY ts";
            final String observedPlan = explain(compiler, context, observed);
            Assert.assertFalse("non-deterministic branch must not use parallel merge:\n" + observedPlan,
                    observedPlan.contains("merges time ranges in parallel"));
            final String obsRows = rows(compiler, context, QueryEngine.BATCH, observed);
            Assert.assertEquals(80_001, obsRows.lines().count());

            // 4) Fallible branch filter (VARCHAR->DECIMAL cast error on 'bad' at x=500 in fb) -> falls back to preserve error order & zero leaks
            final String fallible = "SELECT ts, v FROM fa WHERE s::DECIMAL(10, 2) > 0 UNION ALL SELECT ts, v FROM fb WHERE s::DECIMAL(10, 2) > 0 ORDER BY ts";
            final String falliblePlan = explain(compiler, context, fallible);
            Assert.assertFalse("fallible branch filter must not use parallel merge:\n" + falliblePlan,
                    falliblePlan.contains("merges time ranges in parallel"));
            try {
                rows(compiler, context, QueryEngine.BATCH, fallible);
                Assert.fail("expected cast failure on invalid decimal 'bad'");
            } catch (ImplicitCastException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
            }
            // Error-order preservation when branch 0 fails at a later timestamp than branch 1: matches 1-thread serial batch
            engine.execute("CREATE TABLE err_a AS (SELECT (x * 1_000)::TIMESTAMP ts, CASE WHEN x = 800 THEN 'bad_a' ELSE '1' END::VARCHAR s FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE err_b AS (SELECT (x * 1_000 + 500)::TIMESTAMP ts, CASE WHEN x = 10 THEN 'bad_b' ELSE '1' END::VARCHAR s FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            final String errOrderSql = "SELECT ts FROM err_a WHERE s::DECIMAL(10, 2) > 0 UNION ALL SELECT ts FROM err_b WHERE s::DECIMAL(10, 2) > 0 ORDER BY ts";
            String serialMsg = null;
            try {
                rows(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ ts FROM (" + errOrderSql + ")");
                Assert.fail("expected serial cast failure");
            } catch (ImplicitCastException e) {
                serialMsg = e.getFlyweightMessage().toString();
            }
            try {
                rows(compiler, context, QueryEngine.BATCH, errOrderSql);
                Assert.fail("expected 4-worker cast failure");
            } catch (ImplicitCastException e) {
                TestUtils.assertEquals("error-order mismatch between serial and 4-worker merge", serialMsg, e.getFlyweightMessage().toString());
            }
            // Connection and tables still work cleanly after failure
            assertMatchesLegacy("SELECT count() FROM fa", compiler, context, null);
        });
    }

    @Test(timeout = 120_000)
    public void testTightMemoryTrackerRepeatedExecBindVarsAndWorkerCounts() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 8_192);

        // 1) Tight memory tracker on Parquet parallel merge (both backpressure success and OOM zero-leak)
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            for (int b = 0; b < 2; b++) {
                engine.execute("CREATE TABLE mp" + b + " AS ("
                        + "SELECT (x * 1_000 + " + (b * 500) + ")::TIMESTAMP ts, " + b + "::INT src, "
                        + "x::LONG v, rpad(x::VARCHAR, 48, 'z')::VARCHAR pad "
                        + "FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
                engine.execute("ALTER TABLE mp" + b + " CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            }
            final String sql = "SELECT ts, src, v, pad FROM mp0 UNION ALL SELECT ts, src, v, pad FROM mp1 ORDER BY ts";
            final String expected = rows(compiler, context, QueryEngine.LEGACY, sql);

            final long prevLimit = configuration.getQueryMemoryLimitBytes();
            try {
                // Moderate tight limit (8 MiB): must succeed cleanly under backpressure
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
                final String actual = rows(compiler, context, QueryEngine.BATCH, sql);
                TestUtils.assertEquals(expected, actual);

                // Tiny limit (128 KiB): must throw memory limit error cleanly with zero leak
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128L << 10);
                try {
                    rows(compiler, context, QueryEngine.BATCH, sql);
                    Assert.fail("expected memory limit exceeded");
                } catch (CairoException e) {
                    Assert.assertTrue("expected OOM/memory limit error, got: " + e.getMessage(),
                            e.isOutOfMemory() || e.getMessage().toLowerCase().contains("memory"));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, prevLimit);
            }

            // 2) Repeated execution on SAME compiled factory with bind variables, toTop(), and scale transitions
            final String bindSql = "SELECT ts, src, v FROM mp0 WHERE v >= $1 UNION ALL SELECT ts, src, v FROM mp1 WHERE v >= $1 ORDER BY ts DESC";
            final BindVariableService bind = context.getBindVariableService();
            bind.clear();
            bind.setLong(0, 1L);
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(bindSql, context).getRecordCursorFactory()) {
                for (long threshold : new long[]{1L, 35_000L, 100L, 40_001L}) {
                    bind.setLong(0, threshold);
                    final String exp = rows(compiler, context, QueryEngine.LEGACY, bindSql);
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final StringSink pass1 = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), pass1);
                        TestUtils.assertEquals("pass 1 threshold=" + threshold, exp, pass1.toString());

                        cursor.toTop();
                        final StringSink pass2 = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), pass2);
                        TestUtils.assertEquals("pass 2 (toTop) threshold=" + threshold, exp, pass2.toString());
                    }
                }
            }
        });

        // 3) Bit-exact agreement across sharedQueryWorkerCount = 0, 1, 4, 8 (including fixed-morsel rounded FP sum)
        final String[] outputs = new String[4];
        final String[] fpOutputs = new String[4];
        final int[] workerCounts = {0, 1, 4, 8};
        for (int idx = 0; idx < workerCounts.length; idx++) {
            final int workers = workerCounts[idx];
            final int slot = idx;
            final String mergeSql = "SELECT ts, src, v FROM w_a UNION ALL SELECT ts, src, v FROM w_b ORDER BY ts";
            final String fpSql = "SELECT round(sum(d), 6) FROM (SELECT ts, d FROM w_a UNION ALL SELECT ts, d FROM w_b ORDER BY ts)";
            if (workers == 0) {
                assertMemoryLeak(() -> {
                    execute("CREATE TABLE w_a AS (SELECT (x * 1_000)::TIMESTAMP ts, 0::INT src, x::LONG v, (x * 0.1337)::DOUBLE d FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY");
                    execute("CREATE TABLE w_b AS (SELECT (x * 1_000 + 500)::TIMESTAMP ts, 1::INT src, x::LONG v, (x * 0.7331)::DOUBLE d FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY");
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    try (SqlCompiler compiler = engine.getSqlCompiler()) {
                        // On 0 workers (drivers == 1): direct serial Merge Union All with 0 Gather
                        final String plan = explain(compiler, sqlExecutionContext, mergeSql);
                        Assert.assertFalse("0-worker plan must not contain Gather:\n" + plan, plan.contains("Gather"));
                        Assert.assertFalse("0-worker plan must not use parallel merge:\n" + plan, plan.contains("merges time ranges in parallel"));
                        outputs[slot] = rows(compiler, sqlExecutionContext, QueryEngine.BATCH, mergeSql);
                        fpOutputs[slot] = rows(compiler, sqlExecutionContext, QueryEngine.BATCH, fpSql);
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                });
            } else {
                assertOnWorkers(workers, (engine, compiler, context, runtime) -> {
                    engine.execute("CREATE TABLE w_a AS (SELECT (x * 1_000)::TIMESTAMP ts, 0::INT src, x::LONG v, (x * 0.1337)::DOUBLE d FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
                    engine.execute("CREATE TABLE w_b AS (SELECT (x * 1_000 + 500)::TIMESTAMP ts, 1::INT src, x::LONG v, (x * 0.7331)::DOUBLE d FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
                    outputs[slot] = rows(compiler, context, QueryEngine.BATCH, mergeSql);
                    fpOutputs[slot] = rows(compiler, context, QueryEngine.BATCH, fpSql);
                });
            }
        }
        for (int i = 1; i < workerCounts.length; i++) {
            TestUtils.assertEquals("merge output mismatch workers=" + workerCounts[i], outputs[0], outputs[i]);
            TestUtils.assertEquals("fixed-morsel FP sum mismatch workers=" + workerCounts[i], fpOutputs[0], fpOutputs[i]);
        }
    }

    @Test(timeout = 120_000)
    public void testRuntimeSmallDataShortcutAndZeroLaunches() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            // Small tables (1_000 + 1_000 <= 65_536) on a 4-worker parallel merge plan:
            // MergeRanges collapses to 1 range and host.useOwner() runs with ZERO fiber launches!
            engine.execute("CREATE TABLE sm0 AS (SELECT (x * 1_000)::TIMESTAMP ts, 0::INT b, x::LONG v FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE sm1 AS (SELECT (x * 1_000 + 500)::TIMESTAMP ts, 1::INT b, x::LONG v FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY", context);

            for (String dir : new String[]{"ASC", "DESC"}) {
                final String sql = "SELECT ts, b, v FROM sm0 UNION ALL SELECT ts, b, v FROM sm1 ORDER BY ts " + dir;
                final String expected = rows(compiler, context, QueryEngine.LEGACY, sql);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    final ExchangeEvidence evidence = new ExchangeEvidence();
                    final String actual = rowsWithEvidence(factory, context, evidence);
                    TestUtils.assertEquals(sql, expected, actual);
                    Assert.assertEquals("small ordered merge should run on owner with 0 launches for " + sql,
                            launches, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                    Assert.assertEquals("small ordered merge should collapse to 1 range", 1, evidence.getMorsels());
                }
            }
        });
    }

    @Test(timeout = 120_000)
    public void testNegativePre1970MixedTimestampAndTimestampNsBoundaries() throws Exception {
        // 1) Exhaustive MergeRanges boundary math verification across negative pre-1970, zero, and positive
        //    mixed TIMESTAMP / TIMESTAMP_NS values (-2_000ns, -1_500ns, -1_000ns, -999ns, -1ns, 0ns, +500ns, +1_000ns
        //    interleaved with -2us..+2us and Long.MIN_VALUE+1 / Long.MAX_VALUE) in both ASC & DESC!
        final String mathErr = BatchTestHooks.verifyMergeRangesNegativeMixedPrecision();
        Assert.assertNull(mathErr, mathErr);

        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            // 2) End-to-end SQL on non-designated negative pre-1970 TIMESTAMP_NS + TIMESTAMP tables (> 80_000 rows)
            //    spanning negative values, exact boundaries around 0, and positive values (designated timestamps reject < 1970-01-01).
            engine.execute("CREATE TABLE neg_ns (ts TIMESTAMP_NS, src INT, v LONG)", context);
            engine.execute("CREATE TABLE neg_us (ts TIMESTAMP, src INT, v LONG)", context);

            engine.execute("INSERT INTO neg_ns SELECT ((x - 20_001) * 1_000 - 500)::TIMESTAMP_NS, 0, x FROM long_sequence(20_000)", context);
            engine.execute("INSERT INTO neg_ns VALUES "
                    + "((-2_000)::TIMESTAMP_NS, 0, 100_001), "
                    + "((-1_500)::TIMESTAMP_NS, 0, 100_002), "
                    + "((-1_000)::TIMESTAMP_NS, 0, 100_003), "
                    + "((-999)::TIMESTAMP_NS, 0, 100_004), "
                    + "((-500)::TIMESTAMP_NS, 0, 100_005), "
                    + "((-1)::TIMESTAMP_NS, 0, 100_006), "
                    + "(0::TIMESTAMP_NS, 0, 100_007), "
                    + "(500::TIMESTAMP_NS, 0, 100_008), "
                    + "(999::TIMESTAMP_NS, 0, 100_009), "
                    + "(1_000::TIMESTAMP_NS, 0, 100_010)", context);
            engine.execute("INSERT INTO neg_ns SELECT (1_500 + x * 1_000 + CASE WHEN x % 2 = 0 THEN 0 ELSE 500 END)::TIMESTAMP_NS, 0, 200_000 + x FROM long_sequence(20_000)", context);

            engine.execute("INSERT INTO neg_us SELECT (x - 20_003)::TIMESTAMP, 1, x FROM long_sequence(20_000)", context);
            engine.execute("INSERT INTO neg_us VALUES "
                    + "((-2)::TIMESTAMP, 1, 100_001), "
                    + "((-1)::TIMESTAMP, 1, 100_002), "
                    + "(0::TIMESTAMP, 1, 100_003), "
                    + "(1::TIMESTAMP, 1, 100_004)", context);
            engine.execute("INSERT INTO neg_us SELECT (1 + x)::TIMESTAMP, 1, 200_000 + x FROM long_sequence(20_000)", context);

            for (String dir : new String[]{"ASC", "DESC"}) {
                assertMatchesLegacy("SELECT ts::TIMESTAMP AS ts, src, v FROM neg_ns UNION ALL SELECT ts, src, v FROM neg_us ORDER BY ts " + dir + ", src, v",
                        compiler, context, null);
            }

            // 3) End-to-end parallel Merge Union All on designated TIMESTAMP_NS + TIMESTAMP tables (> 80_000 rows)
            //    with dense ties right at epoch 0 (0ns, 1ns, 500ns, 999ns, 1_000ns, 1_500ns interleaved with 0us, 1us, 2us)
            engine.execute("CREATE TABLE z_ns (ts TIMESTAMP_NS, src INT, v LONG) TIMESTAMP(ts) PARTITION BY NONE", context);
            engine.execute("CREATE TABLE z_us (ts TIMESTAMP, src INT, v LONG) TIMESTAMP(ts) PARTITION BY NONE", context);
            engine.execute("INSERT INTO z_ns VALUES "
                    + "(0::TIMESTAMP_NS, 0, 1), (1::TIMESTAMP_NS, 0, 2), (500::TIMESTAMP_NS, 0, 3), "
                    + "(999::TIMESTAMP_NS, 0, 4), (1_000::TIMESTAMP_NS, 0, 5), (1_500::TIMESTAMP_NS, 0, 6)", context);
            engine.execute("INSERT INTO z_ns SELECT (2_000 + x * 1_000 + CASE WHEN x % 3 = 0 THEN 0 WHEN x % 3 = 1 THEN 500 ELSE 999 END)::TIMESTAMP_NS, 0, 10 + x FROM long_sequence(40_000)", context);
            engine.execute("INSERT INTO z_us VALUES (0::TIMESTAMP, 1, 1), (1::TIMESTAMP, 1, 2), (2::TIMESTAMP, 1, 3)", context);
            engine.execute("INSERT INTO z_us SELECT (2 + x)::TIMESTAMP, 1, 10 + x FROM long_sequence(40_000)", context);

            final String nsFirst = "((SELECT ts::TIMESTAMP AS ts, src, v FROM z_ns) TIMESTAMP(ts)) UNION ALL SELECT ts, src, v FROM z_us";
            final String usFirst = "SELECT ts, src, v FROM z_us UNION ALL ((SELECT ts::TIMESTAMP AS ts, src, v FROM z_ns) TIMESTAMP(ts))";
            for (String base : new String[]{nsFirst, usFirst}) {
                for (String dir : new String[]{"ASC", "DESC"}) {
                    final String sql = base + " ORDER BY ts " + dir;
                    final String plan = explain(compiler, context, sql);
                    TestUtils.assertContains(plan, "Merge Union All");
                    TestUtils.assertContains(plan, "merges time ranges in parallel");
                    final ExchangeEvidence evidence = new ExchangeEvidence();
                    assertMatchesLegacy(sql, compiler, context, evidence);
                    Assert.assertTrue("expected multi-range split across epoch-0 mixed boundaries for " + sql,
                            evidence.getMorsels() > 1);
                }
            }
        });
    }

    @Test(timeout = 120_000)
    public void testExplicitIoDirectIoAndMergeRangesQueryPendingResume() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 8_192);
        final String prevMode = configuration.getBatchReadMode().getName();
        final boolean prevDirect = configuration.isBatchReadDirectIoEnabled();
        try {
            for (boolean directIo : new boolean[]{false, true}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED, String.valueOf(directIo));
                assertOnWorkers(4, (engine, compiler, context, runtime) -> {
                    engine.execute("CREATE TABLE io0 (ts TIMESTAMP, src INT, v LONG, txt VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
                    engine.execute("CREATE TABLE io1 (ts TIMESTAMP, src INT, v LONG, txt VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
                    for (int day = 1; day <= 3; day++) {
                        engine.execute("INSERT INTO io0 SELECT timestamp_sequence('2024-02-0" + day + "', 2_000_000), 0, x + " + (day * 20_000) + ", ('a_' || x)::VARCHAR FROM long_sequence(14_000)", context);
                        engine.execute("INSERT INTO io1 SELECT timestamp_sequence('2024-02-0" + day + "T00:00:01', 2_000_000), 1, x + " + (day * 20_000) + ", ('b_' || x)::VARCHAR FROM long_sequence(14_000)", context);
                    }
                    engine.execute("ALTER TABLE io0 CONVERT PARTITION TO PARQUET LIST '2024-02-02'", context);
                    engine.execute("ALTER TABLE io1 CONVERT PARTITION TO PARQUET LIST '2024-02-01', '2024-02-03'", context);

                    final String base = "SELECT ts, src, v, txt FROM io0 UNION ALL SELECT ts, src, v, txt FROM io1";
                    for (String dir : new String[]{"ASC", "DESC"}) {
                        final String sql = base + " ORDER BY ts " + dir;
                        final String plan = explain(compiler, context, sql);
                        TestUtils.assertContains(plan, "merges time ranges in parallel");
                        final ExchangeEvidence evidence = new ExchangeEvidence();
                        assertMatchesLegacy(sql, compiler, context, evidence);
                        Assert.assertTrue("expected multi-range split under io/direct_io=" + directIo, evidence.getMorsels() > 1);
                    }

                    // Explicit QueryPendingException suspension & resume mid-sampling inside MergeRanges.prepare()
                    if (!directIo) {
                        for (String dir : new String[]{"ASC", "DESC"}) {
                            final String sql = base + " ORDER BY ts " + dir;
                            final String expected = rows(compiler, context, QueryEngine.LEGACY, sql);
                            final AtomicInteger seen = new AtomicInteger();
                            final AtomicInteger suspended = new AtomicInteger();
                            final AtomicReference<TaskWait> pendingWait = new AtomicReference<>();
                            engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                                // Only inject during MergeRanges.prepare() (pipeline == null, stage == sampleBranch >= 0)
                                if (pipeline == null && stage >= 0) {
                                    final int n = seen.incrementAndGet();
                                    // Suspend twice: once mid-branch 0 and once mid-branch 1
                                    if (n == 5 || (stage == 1 && suspended.get() == 1)) {
                                        suspended.incrementAndGet();
                                        sink.accept(new TaskWait() {
                                            @Override
                                            public void arm(Runnable wake) {
                                                wake.run();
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
                                }
                            });
                            try {
                                context.setQueryEngine(QueryEngine.BATCH);
                                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                                     RecordCursor cursor = factory.getCursor(context)) {
                                    final StringSink actual = new StringSink();
                                    final TaskWait.Sink prevSink = TaskWait.enter(pendingWait::set);
                                    try {
                                        CursorPrinter.println(factory.getMetadata(), actual);
                                        while (true) {
                                            try {
                                                if (!cursor.hasNext()) {
                                                    break;
                                                }
                                            } catch (QueryPendingException e) {
                                                Assert.assertNotNull("expected live TaskWait on MergeRanges suspension", pendingWait.getAndSet(null));
                                                continue;
                                            }
                                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                                        }
                                    } finally {
                                        TaskWait.enter(prevSink);
                                    }
                                    TestUtils.assertEquals("resumed MergeRanges output mismatch for " + sql, expected, actual.toString());
                                    Assert.assertEquals("expected 2 suspensions inside MergeRanges.prepare() for " + sql, 2, suspended.get());
                                }
                            } finally {
                                engine.getBatchTestHooks().setPendingInjection(null);
                            }
                        }
                    }
                });
            }
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED, String.valueOf(prevDirect));
        }
    }

    @Test(timeout = 120_000)
    public void testDescendingParallelMergeWithStaticAndRuntimeTimestampIntervals() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 8_192);
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            // 4-day native + Parquet multi-partition tables (> 80_000 rows in selected interval)
            engine.execute("CREATE TABLE iv0 (ts TIMESTAMP, src INT, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("CREATE TABLE iv1 (ts TIMESTAMP, src INT, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            for (int day = 1; day <= 4; day++) {
                engine.execute("INSERT INTO iv0 SELECT timestamp_sequence('2024-04-0" + day + "', 2_000_000), 0, " + (day * 100_000) + " + x FROM long_sequence(30_000)", context);
                engine.execute("INSERT INTO iv1 SELECT timestamp_sequence('2024-04-0" + day + "T00:00:01', 2_000_000), 1, " + (day * 100_000) + " + x FROM long_sequence(30_000)", context);
            }
            engine.execute("ALTER TABLE iv0 CONVERT PARTITION TO PARQUET LIST '2024-04-02', '2024-04-03'", context);
            engine.execute("ALTER TABLE iv1 CONVERT PARTITION TO PARQUET LIST '2024-04-02'", context);

            // 1) Static timestamp intervals across native & Parquet partitions in DESC and ASC
            final String staticSql = "SELECT ts, src, v FROM iv0 WHERE ts BETWEEN '2024-04-02' AND '2024-04-03T18:00:00'"
                    + " UNION ALL "
                    + "SELECT ts, src, v FROM iv1 WHERE ts BETWEEN '2024-04-02' AND '2024-04-03T18:00:00'";
            for (String dir : new String[]{"DESC", "ASC"}) {
                final String q = staticSql + " ORDER BY ts " + dir;
                final String plan = explain(compiler, context, q);
                TestUtils.assertContains(plan, "merges time ranges in parallel");
                final ExchangeEvidence evidence = new ExchangeEvidence();
                assertMatchesLegacy(q, compiler, context, evidence);
                Assert.assertTrue("expected parallel ranges for static interval " + dir, evidence.getMorsels() > 1);
            }

            // 2) Runtime bind-variable timestamp intervals across multiple partitions in DESC (repeated with different bounds)
            final String runtimeSql = "SELECT ts, src, v FROM iv0 WHERE ts >= $1 AND ts <= $2"
                    + " UNION ALL "
                    + "SELECT ts, src, v FROM iv1 WHERE ts >= $1 AND ts <= $2 ORDER BY ts DESC";
            final BindVariableService bind = context.getBindVariableService();
            bind.clear();
            bind.setTimestamp(0, io.questdb.std.datetime.microtime.MicrosFormatUtils.parseTimestamp("2024-04-01T12:00:00.000000Z"));
            bind.setTimestamp(1, io.questdb.std.datetime.microtime.MicrosFormatUtils.parseTimestamp("2024-04-04T06:00:00.000000Z"));
            final String runtimePlan = explain(compiler, context, runtimeSql);
            TestUtils.assertContains(runtimePlan, "merges time ranges in parallel");
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(runtimeSql, context).getRecordCursorFactory()) {
                final String[][] bounds = {
                        {"2024-04-01T12:00:00.000000Z", "2024-04-04T06:00:00.000000Z"},
                        {"2024-04-02T00:00:00.000000Z", "2024-04-03T12:00:00.000000Z"},
                        {"2024-04-05T00:00:00.000000Z", "2024-04-06T00:00:00.000000Z"}
                };
                for (String[] pair : bounds) {
                    bind.setTimestamp(0, io.questdb.std.datetime.microtime.MicrosFormatUtils.parseTimestamp(pair[0]));
                    bind.setTimestamp(1, io.questdb.std.datetime.microtime.MicrosFormatUtils.parseTimestamp(pair[1]));
                    final String expected = rows(compiler, context, QueryEngine.LEGACY, runtimeSql);
                    context.setQueryEngine(QueryEngine.BATCH);
                    final String actual = rowsWithEvidence(factory, context, null);
                    TestUtils.assertEquals("runtime interval " + pair[0] + ".." + pair[1], expected, actual);
                }
            }
        });
    }

    @Test(timeout = 120_000)
    public void testAlterAddColumnTopsAndDropPartitionAscAndDesc() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 8_192);
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE alt0 (ts TIMESTAMP, src INT, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("CREATE TABLE alt1 (ts TIMESTAMP, src INT, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO alt0 SELECT timestamp_sequence('2024-05-01', 2_000_000), 0, x FROM long_sequence(25_000)", context);
            engine.execute("INSERT INTO alt1 SELECT timestamp_sequence('2024-05-01T00:00:01', 2_000_000), 1, x FROM long_sequence(25_000)", context);

            // ALTER TABLE ADD COLUMN creates LAYOUT_ABSENT column tops on day 1 partitions
            engine.execute("ALTER TABLE alt0 ADD COLUMN extra LONG", context);
            engine.execute("ALTER TABLE alt0 ADD COLUMN note VARCHAR", context);
            engine.execute("ALTER TABLE alt1 ADD COLUMN extra LONG", context);
            engine.execute("ALTER TABLE alt1 ADD COLUMN note VARCHAR", context);

            engine.execute("INSERT INTO alt0 SELECT timestamp_sequence('2024-05-02', 2_000_000), 0, x + 25_000, x * 10, ('n0_' || x)::VARCHAR FROM long_sequence(25_000)", context);
            engine.execute("INSERT INTO alt1 SELECT timestamp_sequence('2024-05-02T00:00:01', 2_000_000), 1, x + 25_000, x * 20, ('n1_' || x)::VARCHAR FROM long_sequence(25_000)", context);
            engine.execute("ALTER TABLE alt1 CONVERT PARTITION TO PARQUET LIST '2024-05-01'", context);

            final String base = "SELECT ts, src, v, extra, note FROM alt0 UNION ALL SELECT ts, src, v, extra, note FROM alt1";
            for (String dir : new String[]{"ASC", "DESC"}) {
                final String q = base + " ORDER BY ts " + dir;
                final String plan = explain(compiler, context, q);
                TestUtils.assertContains(plan, "merges time ranges in parallel");
                final ExchangeEvidence evidence = new ExchangeEvidence();
                assertMatchesLegacy(q, compiler, context, evidence);
                Assert.assertTrue("expected parallel ranges over column tops " + dir, evidence.getMorsels() > 1);
            }

            // ALTER TABLE DROP PARTITION: drop day 1 of alt0 AND drop all partitions of alt1 (empty branch)
            engine.execute("ALTER TABLE alt0 DROP PARTITION LIST '2024-05-01'", context);
            engine.execute("ALTER TABLE alt1 DROP PARTITION LIST '2024-05-01', '2024-05-02'", context);
            for (String dir : new String[]{"ASC", "DESC"}) {
                final String q = base + " ORDER BY ts " + dir;
                assertMatchesLegacy(q, compiler, context, null);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testFallibleOpsCastLayersStackedTimestampCastsAndWalWaitFallbacks() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE fb_a AS (SELECT (x * 1_000)::TIMESTAMP ts, x::INT iv, ('abc' || x)::VARCHAR txt, 'a'::CHAR ch, ('10.' || (x % 10))::VARCHAR dec_s FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE fb_b AS (SELECT (x * 1_000 + 500)::TIMESTAMP ts, x::INT iv, ('def' || x)::VARCHAR txt, 'b'::CHAR ch, (x::DECIMAL(10, 2)) dec_v FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);

            // 1) Per-row fallible branch expressions (SUBSTRING, RPAD, DATEADD with TZ, CAST(ts -> TIMESTAMP_NS)) decline parallel merge
            final String[] fallibleBranchQueries = {
                    "SELECT ts, substring(txt, 1, 2) s FROM fb_a UNION ALL SELECT ts, substring(txt, 1, 2) s FROM fb_b ORDER BY ts",
                    "SELECT ts, rpad(txt, 12, 'x') s FROM fb_a UNION ALL SELECT ts, rpad(txt, 12, 'x') s FROM fb_b ORDER BY ts",
                    "SELECT ts, dateadd('d', 1, ts, 'UTC') z FROM fb_a UNION ALL SELECT ts, dateadd('d', 1, ts, 'UTC') z FROM fb_b ORDER BY ts",
                    "SELECT ts, ts::TIMESTAMP_NS ns FROM fb_a UNION ALL SELECT ts, ts::TIMESTAMP_NS ns FROM fb_b ORDER BY ts",
            };
            for (String sql : fallibleBranchQueries) {
                final String plan = explain(compiler, context, sql);
                Assert.assertFalse("fallible branch op must decline parallel merge:\n" + plan,
                        plan.contains("merges time ranges in parallel"));
                assertMatchesLegacy(sql, compiler, context, null);
            }
            // Constant-zone to_timezone() validates once at setup and never fails per row, so parallel merge stays enabled
            final String constZoneSql = "SELECT ts, to_timezone(ts, 'UTC') z FROM fb_a UNION ALL SELECT ts, to_timezone(ts, 'UTC') z FROM fb_b ORDER BY ts";
            TestUtils.assertContains(explain(compiler, context, constZoneSql), "merges time ranges in parallel");
            assertMatchesLegacy(constZoneSql, compiler, context, null);

            // 2) Fallible SetOperationPlan CastLayers (CHAR UNION ALL INT, VARCHAR UNION ALL DECIMAL) decline parallel merge
            final String charInt = "SELECT ts, ch AS v FROM fb_a UNION ALL SELECT ts, iv AS v FROM fb_b ORDER BY ts";
            final String charIntPlan = explain(compiler, context, charInt);
            Assert.assertFalse("CHAR->INT CastLayer must decline parallel merge:\n" + charIntPlan,
                    charIntPlan.contains("merges time ranges in parallel"));

            final String varcharDec = "SELECT ts, dec_s AS v FROM fb_a UNION ALL SELECT ts, dec_v AS v FROM fb_b ORDER BY ts";
            final String varcharDecPlan = explain(compiler, context, varcharDec);
            Assert.assertFalse("VARCHAR->DECIMAL CastLayer must decline parallel merge:\n" + varcharDecPlan,
                    varcharDecPlan.contains("merges time ranges in parallel"));
            assertMatchesLegacy(varcharDec, compiler, context, null);

            // 3) Stacked TIMESTAMP_NS -> TIMESTAMP -> TIMESTAMP_NS preserves exact ordering (never splits by raw ns!)
            engine.execute("CREATE TABLE st_ns0 AS (SELECT (x * 1_000 + 800)::TIMESTAMP_NS ts, 0::INT src, x::LONG v FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE st_ns1 AS (SELECT (x * 1_000 + 200)::TIMESTAMP_NS ts, 1::INT src, x::LONG v FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            final String stacked = "((SELECT (ts::TIMESTAMP)::TIMESTAMP_NS AS ts, src, v FROM st_ns0) TIMESTAMP(ts)) UNION ALL SELECT ts, src, v FROM st_ns1";
            for (String dir : new String[]{"ASC", "DESC"}) {
                final String sql = stacked + " ORDER BY ts " + dir;
                final String plan = explain(compiler, context, sql);
                Assert.assertFalse("stacked ns->us->ns must decline parallel merge:\n" + plan,
                        plan.contains("merges time ranges in parallel"));
                assertMatchesLegacy(sql, compiler, context, null);
            }

            // 4) WAL-waiting branch residual & runtime interval decline parallel merge cleanly
            engine.execute("CREATE TABLE wal_w (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
            engine.execute("INSERT INTO wal_w VALUES ('1970-01-01T00:00:00.010000Z')", context);
            drainWalQueue(engine);
            final String walResidual = "SELECT ts, iv FROM fb_a WHERE iv > 0 AND wait_wal_table('wal_w') UNION ALL SELECT ts, iv FROM fb_b ORDER BY ts";
            final String walPlan = explain(compiler, context, walResidual);
            Assert.assertFalse("WAL-waiting residual must decline parallel merge:\n" + walPlan,
                    walPlan.contains("merges time ranges in parallel"));
            assertMatchesLegacy(walResidual, compiler, context, null);

            final String walRuntimeInterval = "SELECT ts, iv FROM fb_a WHERE ts > CASE WHEN wait_wal_table('wal_w') THEN 10_000::TIMESTAMP END"
                    + " UNION ALL SELECT ts, iv FROM fb_b ORDER BY ts";
            final String walRuntimePlan = explain(compiler, context, walRuntimeInterval);
            Assert.assertFalse("WAL-waiting runtime interval must decline parallel merge:\n" + walRuntimePlan,
                    walRuntimePlan.contains("merges time ranges in parallel"));
            assertMatchesLegacy(walRuntimeInterval, compiler, context, null);

            final String walSubqueryInterval = "SELECT ts, iv FROM fb_a WHERE ts >= (SELECT max(ts) FROM wal_w WHERE wait_wal_table('wal_w'))"
                    + " UNION ALL SELECT ts, iv FROM fb_b ORDER BY ts";
            final String walSubqueryPlan = explain(compiler, context, walSubqueryInterval);
            Assert.assertFalse("WAL-waiting subquery runtime interval must decline parallel merge:\n" + walSubqueryPlan,
                    walSubqueryPlan.contains("merges time ranges in parallel"));
            assertMatchesLegacy(walSubqueryInterval, compiler, context, null);

            final String nonWaitingSubqueryInterval = "SELECT ts, iv FROM fb_a WHERE ts >= (SELECT max(ts) FROM wal_w)"
                    + " UNION ALL SELECT ts, iv FROM fb_b ORDER BY ts";
            assertMatchesLegacy(nonWaitingSubqueryInterval, compiler, context, null);

            // 5) rightBranchSort with observed expression on right branch declines parallel Partial Sort cleanly
            engine.execute("CREATE TABLE unsorted_r AS (SELECT ((5_001 - x) * 1_000 + 250)::TIMESTAMP ts, x::LONG v FROM long_sequence(5_000))", context);
            TestLatchedCounterFunctionFactory.reset(null);
            final String rightObserved = "SELECT ts, iv::LONG v FROM fb_a UNION ALL ((SELECT ts, v FROM unsorted_r WHERE test_latched_counter()) TIMESTAMP(ts)) ORDER BY ts";
            final String rightObservedPlan = explain(compiler, context, rightObserved);
            TestUtils.assertContains(rightObservedPlan, "Merge Union All");
            Assert.assertFalse("observed rightBranchSort must not use parallel Partial Sort:\n" + rightObservedPlan,
                    rightObservedPlan.contains("Partial Sort"));
            final String obsOut = rows(compiler, context, QueryEngine.BATCH, rightObserved);
            Assert.assertEquals(45_001, obsOut.lines().count());
            Assert.assertEquals(5_000, TestLatchedCounterFunctionFactory.getCount());
        });
    }

    @Test(timeout = 120_000)
    public void testRustAuthoritativeCanFailRowEliminatesFallibilityDrift() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE dr_a AS ("
                    + "SELECT (x * 1_000)::TIMESTAMP ts, x::INT iv, ('abc' || (x % 50))::VARCHAR txt, "
                    + "('s' || (x % 10))::SYMBOL sym, ('10.' || (x % 10))::VARCHAR dec_s, '10.0.0.1'::IPv4 ip "
                    + "FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE dr_b AS ("
                    + "SELECT (x * 1_000 + 500)::TIMESTAMP ts, x::INT iv, ('def' || (x % 50))::VARCHAR txt, "
                    + "('s' || (x % 10))::SYMBOL sym, (x::DECIMAL(10, 2)) dec_v, '10.0.0.2'::IPv4 ip, "
                    + "(x * 1_000_000)::TIMESTAMP_NS ts2 "
                    + "FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE dr_ns_a AS ("
                    + "SELECT (x * 1_000_000)::TIMESTAMP_NS ts, (x * 1_000_000)::TIMESTAMP_NS ts2, (x * 1_000)::TIMESTAMP ts_us, x::INT iv "
                    + "FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE dr_ns_b AS ("
                    + "SELECT (x * 1_000_000 + 500_000)::TIMESTAMP_NS ts, (x * 1_000_000 + 500_000)::TIMESTAMP_NS ts2, (x * 1_000 + 500)::TIMESTAMP ts_us, x::INT iv "
                    + "FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE dr_dec_a AS ("
                    + "SELECT (x * 1_000)::TIMESTAMP ts, (x % 100)::DECIMAL(70, 0) d70, (x % 100)::DECIMAL(76, 0) d76, (x % 100)::DECIMAL(17, 0) d17 "
                    + "FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE dr_dec_b AS ("
                    + "SELECT (x * 1_000 + 500)::TIMESTAMP ts, (x % 100)::DECIMAL(70, 0) d70, (x % 100)::DECIMAL(76, 0) d76, (x % 100)::DECIMAL(17, 0) d17 "
                    + "FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY", context);

            // 1) Pure CAST(text AS SYMBOL) inside branch filter/residual AND pure projection runs in parallel with zero -ea assertion failure
            final String[] pureInternParallel = {
                    "SELECT ts, iv, txt FROM dr_a WHERE txt::SYMBOL = 'abc1' UNION ALL SELECT ts, iv, txt FROM dr_b WHERE txt::SYMBOL = 'def2' ORDER BY ts",
                    "SELECT ts, txt::SYMBOL s FROM dr_a UNION ALL SELECT ts, txt::SYMBOL s FROM dr_b ORDER BY ts",
            };
            for (String sql : pureInternParallel) {
                final String plan = explain(compiler, context, sql);
                TestUtils.assertContains(plan, "merges time ranges in parallel");
                assertMatchesLegacy(sql, compiler, context, null);
            }

            // 2) ProjectPlan and CastLayer mixing pure SYMBOL interning with a genuinely fallible sibling MUST decline parallel merge
            final String[] mixedInternAndFallible = {
                    "SELECT ts, txt::SYMBOL s, substring(txt, 1, 2) sub FROM dr_a UNION ALL SELECT ts, txt::SYMBOL s, substring(txt, 1, 2) sub FROM dr_b ORDER BY ts",
                    "SELECT ts, sym, dec_s AS d FROM dr_a UNION ALL SELECT ts, sym, dec_v AS d FROM dr_b ORDER BY ts",
            };
            for (String sql : mixedInternAndFallible) {
                final String plan = explain(compiler, context, sql);
                Assert.assertFalse("SYMBOL + fallible sibling must decline parallel merge:\n" + plan,
                        plan.contains("merges time ranges in parallel"));
                assertMatchesLegacy(sql, compiler, context, null);
            }

            // 3) INTERVAL_TIMESTAMP -> INTERVAL_TIMESTAMP_NS widening cast (CastLayer) declines cleanly
            final String intervalWiden = "SELECT ts, interval(ts, ts) AS iv FROM dr_a UNION ALL SELECT ts, interval(ts2, ts2) AS iv FROM dr_b ORDER BY ts";
            final String intervalPlan = explain(compiler, context, intervalWiden);
            Assert.assertFalse("INTERVAL widening cast must decline parallel merge:\n" + intervalPlan,
                    intervalPlan.contains("merges time ranges in parallel"));
            assertMatchesLegacy(intervalWiden, compiler, context, null);

            // 4) BETWEEN and < mixing TIMESTAMP_NS column with microsecond TIMESTAMP (runtime constant, bind var, column, literal)
            final BindVariableService bind = context.getBindVariableService();
            bind.clear();
            bind.setTimestamp(0, 1_000L);
            bind.setTimestamp(1, 10_000_000L);
            final String[] temporalMixDeclined = {
                    "SELECT ts, iv FROM dr_ns_a WHERE ts2 BETWEEN $1 AND $2 UNION ALL SELECT ts, iv FROM dr_ns_b ORDER BY ts",
                    "SELECT ts, iv FROM dr_ns_a WHERE ts2 < $2 UNION ALL SELECT ts, iv FROM dr_ns_b ORDER BY ts",
                    "SELECT ts, iv FROM dr_ns_a WHERE ts2 BETWEEN ts_us AND ts_us UNION ALL SELECT ts, iv FROM dr_ns_b ORDER BY ts",
                    "SELECT ts, iv FROM dr_ns_a WHERE ts2 < ts_us UNION ALL SELECT ts, iv FROM dr_ns_b ORDER BY ts",
                    "SELECT ts, iv FROM dr_ns_a WHERE ts2 BETWEEN now() - 1_000_000 AND now() UNION ALL SELECT ts, iv FROM dr_ns_b ORDER BY ts",
                    "SELECT ts, CASE WHEN iv > 0 THEN '2024-01-01'::TIMESTAMP ELSE ts2 END AS t FROM dr_ns_a UNION ALL SELECT ts, ts2 AS t FROM dr_ns_b ORDER BY ts",
            };
            for (String sql : temporalMixDeclined) {
                final String plan = explain(compiler, context, sql);
                Assert.assertFalse("TIMESTAMP_NS + microsecond TIMESTAMP comparison/conversion must decline parallel merge:\n" + plan,
                        plan.contains("merges time ranges in parallel"));
                assertMatchesLegacy(sql, compiler, context, null);
            }
            // Constant-folded microsecond/DATE literals (bound directly to TIMESTAMP_NS by SQL binder) run cleanly with zero -ea crash
            final String[] temporalMixConstantFolded = {
                    "SELECT ts, iv FROM dr_ns_a WHERE ts2 BETWEEN '1970-01-01T00:00:00.001000Z'::TIMESTAMP AND '1970-01-01T00:00:10.000000Z'::TIMESTAMP"
                            + " UNION ALL SELECT ts, iv FROM dr_ns_b ORDER BY ts",
                    "SELECT ts, iv FROM dr_ns_a WHERE ts2 < '1970-01-01T00:00:10.000000Z'::TIMESTAMP"
                            + " UNION ALL SELECT ts, iv FROM dr_ns_b ORDER BY ts",
                    "SELECT ts, iv FROM dr_ns_a WHERE ts2 BETWEEN '1970-01-01'::DATE AND '1970-01-02'::DATE"
                            + " UNION ALL SELECT ts, iv FROM dr_ns_b ORDER BY ts",
                    "SELECT ts, iv FROM dr_ns_a WHERE ts BETWEEN '1970-01-01T00:00:00.001000Z'::TIMESTAMP AND '1970-01-01T00:00:10.000000Z'::TIMESTAMP"
                            + " UNION ALL SELECT ts, iv FROM dr_ns_b ORDER BY ts",
            };
            for (String sql : temporalMixConstantFolded) {
                assertMatchesLegacy(sql, compiler, context, null);
            }

            // 5) Unfolded constant implicit conversions (COALESCE/CASE widening constant TIMESTAMP -> TIMESTAMP_NS) decline cleanly
            final String[] unfoldedConstantConversions = {
                    "SELECT ts, COALESCE(ts2, '2024-01-01'::TIMESTAMP) AS c FROM dr_ns_a UNION ALL SELECT ts, ts2 AS c FROM dr_ns_b ORDER BY ts",
                    "SELECT ts, CASE WHEN iv > 0 THEN ts2 ELSE '2024-01-01'::TIMESTAMP END AS c FROM dr_ns_a UNION ALL SELECT ts, ts2 AS c FROM dr_ns_b ORDER BY ts",
                    "SELECT ts, CASE WHEN iv > 0 THEN '2024-01-01'::TIMESTAMP ELSE ts2 END AS c FROM dr_ns_a UNION ALL SELECT ts, ts2 AS c FROM dr_ns_b ORDER BY ts",
            };
            for (String sql : unfoldedConstantConversions) {
                final String plan = explain(compiler, context, sql);
                Assert.assertFalse("unfolded constant conversion must decline parallel merge:\n" + plan,
                        plan.contains("merges time ranges in parallel"));
                assertMatchesLegacy(sql, compiler, context, null);
            }
            // Infallible constant text -> IPv4 (invalid IPv4 returns NULL in QuestDB) stays parallel safely
            final String ipv4Case = "SELECT ts, CASE WHEN iv > 0 THEN ip ELSE '10.0.0.3' END AS c FROM dr_a UNION ALL SELECT ts, ip AS c FROM dr_b ORDER BY ts";
            assertMatchesLegacy(ipv4Case, compiler, context, null);

            // 6) DECIMAL precision overflow arithmetic (70 + 7 > 76, 76 + 1 > 76, bind INT 70 + 10 > 76) declines cleanly;
            //    exact narrowed literal arithmetic (d70 * 1, d17 + 1L) stays parallel safely with zero -ea crash
            bind.clear();
            bind.setInt(0, 1);
            final String[] decimalPrecisionDeclined = {
                    "SELECT ts, d70 * 1_000_000 AS p FROM dr_dec_a UNION ALL SELECT ts, d70 * 1_000_000 AS p FROM dr_dec_b ORDER BY ts",
                    "SELECT ts, d76 + 1L AS s FROM dr_dec_a UNION ALL SELECT ts, d76 + 1L AS s FROM dr_dec_b ORDER BY ts",
                    "SELECT ts, d70 * $1 AS p FROM dr_dec_a UNION ALL SELECT ts, d70 * $1 AS p FROM dr_dec_b ORDER BY ts",
            };
            for (String sql : decimalPrecisionDeclined) {
                final String plan = explain(compiler, context, sql);
                Assert.assertFalse("fallible DECIMAL arithmetic must decline parallel merge:\n" + plan,
                        plan.contains("merges time ranges in parallel"));
                assertMatchesLegacy(sql, compiler, context, null);
            }
            for (String sql : new String[]{
                    "SELECT ts, d70 * 1 AS p FROM dr_dec_a UNION ALL SELECT ts, d70 * 1 AS p FROM dr_dec_b ORDER BY ts",
                    "SELECT ts, d17 + 1L AS s FROM dr_dec_a UNION ALL SELECT ts, d17 + 1L AS s FROM dr_dec_b ORDER BY ts",
            }) {
                assertMatchesLegacy(sql, compiler, context, null);
            }

            // 7) Server-call expressions (deterministic RecordFreeFunctionFactory test_match() and txid_current()) decline cleanly
            final String serverMatch = "SELECT ts, iv FROM dr_a WHERE test_match() UNION ALL SELECT ts, iv FROM dr_b ORDER BY ts";
            final String serverMatchPlan = explain(compiler, context, serverMatch);
            Assert.assertFalse("server-call test_match() must decline parallel merge:\n" + serverMatchPlan,
                    serverMatchPlan.contains("merges time ranges in parallel"));
            assertMatchesLegacy(serverMatch, compiler, context, null);

            final String serverTxid = "SELECT ts, txid_current() > 0 AS ok FROM dr_a UNION ALL SELECT ts, txid_current() > 0 AS ok FROM dr_b ORDER BY ts";
            final String serverTxidPlan = explain(compiler, context, serverTxid);
            Assert.assertFalse("server-call txid_current() must decline parallel merge:\n" + serverTxidPlan,
                    serverTxidPlan.contains("merges time ranges in parallel"));
            assertMatchesLegacy(serverTxid, compiler, context, null);
        });
    }

    private static void assertMatchesLegacy(String sql, SqlCompiler compiler, SqlExecutionContext context, ExchangeEvidence evidence) throws SqlException {
        final String expected = rows(compiler, context, QueryEngine.LEGACY, sql);
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final String actual = rowsWithEvidence(factory, context, evidence);
            TestUtils.assertEquals(sql, expected, actual);
        }
    }

    private static void assertMergeWorkers(String plan, int expectedWorkers) {
        final boolean matched = plan.lines().anyMatch(line -> line.contains("Merge Union All") && line.endsWith(" " + expectedWorkers + " |"));
        Assert.assertTrue("expected Merge Union All with Workers=" + expectedWorkers + " in plan:\n" + plan, matched);
    }

    private static boolean hasGatherBetween(String plan, String upperOp, String lowerOp) {
        boolean inSpan = false;
        for (String line : plan.split("\n")) {
            if (line.contains(upperOp)) {
                inSpan = true;
            } else if (line.contains(lowerOp)) {
                return false;
            } else if (inSpan && line.contains("Gather")) {
                return true;
            }
        }
        return false;
    }

    private static void assertOnWorkers(int workers, WorkerTest test) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("batch-parallel-merge", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            final DefaultTestCairoConfiguration isolatedConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public ColumnReadMode getBatchReadMode() {
                    return configuration.getBatchReadMode();
                }

                @Override
                public int getPartitionEncoderParquetRowGroupSize() {
                    return configuration.getPartitionEncoderParquetRowGroupSize();
                }

                @Override
                public long getQueryMemoryLimitBytes() {
                    return configuration.getQueryMemoryLimitBytes();
                }

                @Override
                public boolean isBatchReadDirectIoEnabled() {
                    return configuration.isBatchReadDirectIoEnabled();
                }

                @Override
                public ScanReadMode resolveBatchReadMode() {
                    return configuration.resolveBatchReadMode();
                }
            };
            TestUtils.execute(pool, (engine, compiler, context) -> test.run(engine, compiler, context, pool.getFiberRuntime()), isolatedConfig, LOG);
        });
    }

    private static String explain(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink sink = new StringSink();
        TestUtils.printSql(compiler, context, "EXPLAIN " + sql, sink);
        return sink.toString();
    }

    private static String rows(SqlCompiler compiler, SqlExecutionContext context, QueryEngine queryEngine, String sql) throws SqlException {
        context.setQueryEngine(queryEngine);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return rowsWithEvidence(factory, context, null);
        }
    }

    private static String rowsWithEvidence(RecordCursorFactory factory, SqlExecutionContext context, ExchangeEvidence evidence) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
            if (evidence != null) {
                ((BatchRecordCursorFactory) factory.getBaseFactory()).readExchangeEvidence(evidence);
            }
        }
        return sink.toString();
    }

    @FunctionalInterface
    private interface WorkerTest {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, FiberRuntime runtime) throws Exception;
    }
}
