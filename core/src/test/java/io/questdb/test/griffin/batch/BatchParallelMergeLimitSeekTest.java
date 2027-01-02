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
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.PlanAnalysis;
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
 * Exhaustive tests for O(K log N) K-way ordered rank-window LIMIT seek in {@code MergeRanges} /
 * {@code ParallelMergeInput}, O(1) row counting ({@code countsRows()}/{@code calculateSize()}/{@code reportedSize()}),
 * and contiguous-run block copies in {@code BatchMerge}.
 */
public class BatchParallelMergeLimitSeekTest extends AbstractCairoTest {

    @Test(timeout = 120_000)
    public void testSeekOffsetsNegativeLimitsAndLargeClippedWindowsAscAndDesc() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4_096);
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            // 20 daily partitions x 4_000 rows = 80_000 rows per branch -> 160_000 total.
            // Mix Native and Parquet partitions across both branches.
            engine.execute("CREATE TABLE a (ts TIMESTAMP, src INT, v LONG, tag VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("CREATE TABLE b (ts TIMESTAMP, src INT, v LONG, tag VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            for (int day = 1; day <= 20; day++) {
                final String dayStr = String.format("2024-01-%02d", day);
                engine.execute("INSERT INTO a SELECT timestamp_sequence('" + dayStr + "', 10_000_000), 0, "
                        + ((day - 1L) * 4_000L) + " + x, ('a_' || x)::VARCHAR FROM long_sequence(4_000)", context);
                engine.execute("INSERT INTO b SELECT timestamp_sequence('" + dayStr + "T00:00:05', 10_000_000), 1, "
                        + ((day - 1L) * 4_000L) + " + x, ('b_' || x)::VARCHAR FROM long_sequence(4_000)", context);
            }
            // Convert even days of a and all odd days of b to Parquet
            for (int day = 1; day <= 20; day++) {
                final String dayStr = String.format("2024-01-%02d", day);
                if (day % 2 == 0) {
                    engine.execute("ALTER TABLE a CONVERT PARTITION TO PARQUET LIST '" + dayStr + "'", context);
                } else {
                    engine.execute("ALTER TABLE b CONVERT PARTITION TO PARQUET LIST '" + dayStr + "'", context);
                }
            }

            final String base = "SELECT ts, src, v, tag FROM a UNION ALL SELECT ts, src, v, tag FROM b";
            final String[] smallWindowLimits = {
                    "LIMIT 0",
                    "LIMIT 10, 10",
                    "LIMIT 0, 1",
                    "LIMIT 159_999, 160_000",
                    "LIMIT 140_000, 140_010",
                    "LIMIT 160_000, 160_010",
                    "LIMIT 500_000, 500_010",
                    "LIMIT -1",
                    "LIMIT -10",
                    "LIMIT -50, -40",
                    "LIMIT 140_000, -19_990",
                    "LIMIT 150_000, -20_000",
                    "LIMIT -1_000_000, -999_990"
            };

            for (String dir : new String[]{"ASC", "DESC"}) {
                for (String lim : smallWindowLimits) {
                    final String sql = base + " ORDER BY ts " + dir + " " + lim;
                    final PlanAnalysis evidence4 = PlanAnalysis.forMetrics();
                    assertMatchesSerial(sql, engine, compiler, context, evidence4);
                    Assert.assertTrue("small seeked window should use <= 1 morsel for " + sql + ", got " + evidence4.getMetric(PlanAnalysis.Metric.MORSELS),
                            evidence4.getMetric(PlanAnalysis.Metric.MORSELS) <= 1);
                    Assert.assertTrue("small seeked window should decode at most 4 Parquet frames for " + sql + ", got " + evidence4.getMetric(PlanAnalysis.Metric.FRAME_DECODES),
                            evidence4.getMetric(PlanAnalysis.Metric.FRAME_DECODES) <= 4);

                    // 1-thread parity + EXPLAIN stability (no Gather, no parallel merge note)
                    final String sql1 = "SELECT /*+ parallel(1) */ ts, src, v, tag FROM (" + sql + ")";
                    final String plan1 = explain(compiler, context, sql1);
                    Assert.assertFalse("1T seeked merge must not have Gather:\n" + plan1, plan1.contains("Gather"));
                    Assert.assertFalse("1T seeked merge must not say parallel:\n" + plan1, plan1.contains("merges time ranges in parallel"));
                    assertMatchesSerial(sql1, engine, compiler, context, null);
                }

                // Zero fiber launches for deep-offset small window on 4-worker runtime
                final String deepSql = base + " ORDER BY ts " + dir + " LIMIT 140_000, 140_010";
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(deepSql, context).getRecordCursorFactory()) {
                    final long launchesBefore = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    final String out = rowsWithEvidence(factory, context, null);
                    Assert.assertEquals(11L, out.lines().count());
                    Assert.assertEquals("deep-offset small LIMIT should run on owner with 0 launches: " + deepSql,
                            launchesBefore, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                }

                // Large clipped windows (> PARALLEL_MERGE_MIN_ROWS = 65_536) must split across multiple parallel ranges!
                for (String largeLim : new String[]{"LIMIT 20_000, 140_000", "LIMIT 20_000, -20_000", "LIMIT -1_000_000"}) {
                    final String sql = base + " ORDER BY ts " + dir + " " + largeLim;
                    final PlanAnalysis evidence = PlanAnalysis.forMetrics();
                    final String actual = assertMatchesSerial(sql, engine, compiler, context, evidence);
                    Assert.assertTrue("large clipped window should run multiple parallel morsels for " + sql
                                    + ", got " + evidence.getMetric(PlanAnalysis.Metric.MORSELS),
                            evidence.getMetric(PlanAnalysis.Metric.MORSELS) > 1);
                    Assert.assertTrue(actual.lines().count() > 65_536L);
                }
            }
        });
    }

    @Test(timeout = 120_000)
    public void testHundredPercentDuplicateTimestampsAndMidBucketTieBoundaries() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            // Case 1: 100% identical single timestamp across 4 branches (80_000 rows total)
            for (int b = 0; b < 4; b++) {
                engine.execute("CREATE TABLE dup" + b + " AS ("
                        + "SELECT '2024-06-01T12:00:00.000000Z'::TIMESTAMP ts, "
                        + b + "::INT branch, x::LONG seq "
                        + "FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            }
            final String allDup = "SELECT ts, branch, seq FROM dup0"
                    + " UNION ALL SELECT ts, branch, seq FROM dup1"
                    + " UNION ALL SELECT ts, branch, seq FROM dup2"
                    + " UNION ALL SELECT ts, branch, seq FROM dup3";

            final String[] dupLimits = {
                    "LIMIT 0, 10",
                    "LIMIT 19_995, 20_005", // crosses branch 0 -> branch 1 seam
                    "LIMIT 39_995, 40_005", // crosses branch 1 -> branch 2 seam
                    "LIMIT 59_995, 60_005", // crosses branch 2 -> branch 3 seam
                    "LIMIT 79_990, 80_000", // exact tail
                    "LIMIT -15",
                    "LIMIT -40_005, -39_995",
                    "LIMIT 79_995, 80_010", // hi exceeds totalRows
                    "LIMIT 80_000, 80_010"  // empty
            };
            for (String dir : new String[]{"ASC", "DESC"}) {
                for (String lim : dupLimits) {
                    final String sql = allDup + " ORDER BY ts " + dir + " " + lim;
                    assertMatchesSerial(sql, engine, compiler, context, null);
                    assertMatchesSerial("SELECT /*+ parallel(1) */ ts, branch, seq FROM (" + sql + ")",
                            engine, compiler, context, null);
                }
            }

            // Case 2: Heavy multi-bucket ties (500 identical timestamps per branch -> 2_000 rows per tie bucket)
            for (int b = 0; b < 4; b++) {
                engine.execute("CREATE TABLE tb" + b + " AS ("
                        + "SELECT (((x - 1) / 500) * 1_000_000)::TIMESTAMP ts, "
                        + b + "::INT branch, x::LONG seq "
                        + "FROM long_sequence(25_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            }
            final String multiBucket = "SELECT ts, branch, seq FROM tb0"
                    + " UNION ALL SELECT ts, branch, seq FROM tb1"
                    + " UNION ALL SELECT ts, branch, seq FROM tb2"
                    + " UNION ALL SELECT ts, branch, seq FROM tb3";

            final String[] bucketLimits = {
                    "LIMIT 40_300, 40_320", // both t_lo and t_hi strictly inside the SAME tie bucket
                    "LIMIT 40_300, 42_500", // t_lo mid-bucket, t_hi mid-next-bucket
                    "LIMIT 5_300, 85_700",  // large multi-range clipped window (> 65_536) with mid-bucket t_lo & t_hi
                    "LIMIT -3_200, -1_100",
                    "LIMIT -750"
            };
            for (String dir : new String[]{"ASC", "DESC"}) {
                for (String lim : bucketLimits) {
                    final String sql = multiBucket + " ORDER BY ts " + dir + " " + lim;
                    final PlanAnalysis evidence = PlanAnalysis.forMetrics();
                    assertMatchesSerial(sql, engine, compiler, context, evidence);
                    if (lim.contains("85_700")) {
                        Assert.assertTrue("expected multi-range clipped split for " + sql,
                                evidence.getMetric(PlanAnalysis.Metric.MORSELS) > 1);
                    }
                    assertMatchesSerial("SELECT /*+ parallel(1) */ ts, branch, seq FROM (" + sql + ")",
                            engine, compiler, context, null);
                }
            }
        });
    }

    @Test(timeout = 120_000)
    public void testMixedTimestampAndTimestampNsLimitSeek() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            // Mix exact microsecond ties (us * 1000 == ns) and sub-microsecond nanos (+0ns, +500ns, +999ns)
            engine.execute("CREATE TABLE m_us (ts TIMESTAMP, src INT, v LONG) TIMESTAMP(ts) PARTITION BY NONE", context);
            engine.execute("CREATE TABLE m_ns (ts TIMESTAMP_NS, src INT, v LONG) TIMESTAMP(ts) PARTITION BY NONE", context);
            engine.execute("INSERT INTO m_us VALUES (0::TIMESTAMP, 0, 1), (1::TIMESTAMP, 0, 2), (2::TIMESTAMP, 0, 3)", context);
            engine.execute("INSERT INTO m_us SELECT (2 + x)::TIMESTAMP, 0, 10 + x FROM long_sequence(50_000)", context);
            engine.execute("INSERT INTO m_ns VALUES (0::TIMESTAMP_NS, 1, 1), (500::TIMESTAMP_NS, 1, 2), (999::TIMESTAMP_NS, 1, 3), (1_000::TIMESTAMP_NS, 1, 4), (1_500::TIMESTAMP_NS, 1, 5)", context);
            engine.execute("INSERT INTO m_ns SELECT (2_000 + x * 1_000 + CASE WHEN x % 3 = 0 THEN 0 WHEN x % 3 = 1 THEN 500 ELSE 999 END)::TIMESTAMP_NS, 1, 10 + x FROM long_sequence(50_000)", context);

            final String nsFirst = "((SELECT ts::TIMESTAMP AS ts, src, v FROM m_ns) TIMESTAMP(ts)) UNION ALL SELECT ts, src, v FROM m_us";
            final String usFirst = "SELECT ts, src, v FROM m_us UNION ALL ((SELECT ts::TIMESTAMP AS ts, src, v FROM m_ns) TIMESTAMP(ts))";
            final String[] limits = {
                    "LIMIT 0, 12",
                    "LIMIT 3, 9",
                    "LIMIT 75_000, 75_020",
                    "LIMIT 10_000, 85_000",
                    "LIMIT -15",
                    "LIMIT -30_000, -29_985",
                    "LIMIT 75_000, -25_000"
            };
            for (String base : new String[]{nsFirst, usFirst}) {
                for (String dir : new String[]{"ASC", "DESC"}) {
                    for (String lim : limits) {
                        final String sql = base + " ORDER BY ts " + dir + " " + lim;
                        assertMatchesSerial(sql, engine, compiler, context, null);
                        assertMatchesSerial("SELECT /*+ parallel(1) */ ts, src, v FROM (" + sql + ")",
                                engine, compiler, context, null);
                    }
                }
            }
        });
    }

    @Test(timeout = 120_000)
    public void testBindVariableLimitReuseAndToTop() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE bv0 AS (SELECT (x * 1_000)::TIMESTAMP ts, 0::INT src, x::LONG v FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE bv1 AS (SELECT (x * 1_000 + 500)::TIMESTAMP ts, 1::INT src, x::LONG v FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY DAY", context);

            final long[][] twoArgCases = {
                    {0L, 10L},
                    {80_000L, 80_012L},
                    {10_000L, 85_000L}, // transitions to multi-range clipped parallel merge
                    {100_000L, 100_010L}, // empty
                    {50L, 50L}, // lo == hi
                    {-15L, 0L},
                    {-60L, -45L},
                    {80_000L, -19_985L},
                    {0L, 5L} // back to tiny first-N
            };

            final BindVariableService bind = context.getBindVariableService();
            for (boolean singleThread : new boolean[]{false, true}) {
                for (String dir : new String[]{"ASC", "DESC"}) {
                    final String coreSql = "SELECT ts, src, v FROM bv0 UNION ALL SELECT ts, src, v FROM bv1 ORDER BY ts " + dir + " LIMIT $1, $2";
                    final String sql = singleThread ? "SELECT /*+ parallel(1) */ ts, src, v FROM (" + coreSql + ")" : coreSql;

                    bind.clear();
                    bind.setLong(0, 0L);
                    bind.setLong(1, 10L);
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        for (long[] pair : twoArgCases) {
                            bind.setLong(0, pair[0]);
                            bind.setLong(1, pair[1]);
                            final String expected = serialRows(coreSql, engine, compiler, context);
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                final StringSink pass1 = new StringSink();
                                CursorPrinter.println(cursor, factory.getMetadata(), pass1);
                                TestUtils.assertEquals("pass1 (" + pair[0] + "," + pair[1] + ") dir=" + dir + " 1T=" + singleThread,
                                        expected, pass1.toString());

                                cursor.toTop();
                                final StringSink pass2 = new StringSink();
                                CursorPrinter.println(cursor, factory.getMetadata(), pass2);
                                TestUtils.assertEquals("pass2 toTop (" + pair[0] + "," + pair[1] + ")",
                                        expected, pass2.toString());
                            }
                        }
                    }

                    // Single-arg LIMIT $1 transitioning between small positive, large positive, zero, and negative
                    final String oneArgCore = "SELECT ts, src, v FROM bv0 UNION ALL SELECT ts, src, v FROM bv1 ORDER BY ts " + dir + " LIMIT $1";
                    final String oneArgSql = singleThread ? "SELECT /*+ parallel(1) */ ts, src, v FROM (" + oneArgCore + ")" : oneArgCore;
                    bind.clear();
                    bind.setLong(0, 10L);
                    try (RecordCursorFactory factory = compiler.compile(oneArgSql, context).getRecordCursorFactory()) {
                        for (long val : new long[]{10L, -10L, 0L, 75_000L, -1L, 5L}) {
                            bind.setLong(0, val);
                            final String expected = serialRows(oneArgCore, engine, compiler, context);
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                final StringSink actual = new StringSink();
                                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                TestUtils.assertEquals("1-arg LIMIT " + val + " dir=" + dir + " 1T=" + singleThread,
                                        expected, actual.toString());
                            }
                        }
                    }
                }
            }
        });
    }

    @Test(timeout = 120_000)
    public void testParquetIntervalsEmptySingleRowColumnTopsWalAndFallbacks() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4_096);
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            // 1) Multi-partition native + Parquet with interval filter (including mid-row-group Parquet slice!)
            engine.execute("CREATE TABLE iv0 (ts TIMESTAMP, src INT, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("CREATE TABLE iv1 (ts TIMESTAMP, src INT, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            for (int day = 1; day <= 4; day++) {
                engine.execute("INSERT INTO iv0 SELECT timestamp_sequence('2024-04-0" + day + "', 2_000_000), 0, " + (day * 100_000) + " + x FROM long_sequence(25_000)", context);
                engine.execute("INSERT INTO iv1 SELECT timestamp_sequence('2024-04-0" + day + "T00:00:01', 2_000_000), 1, " + (day * 100_000) + " + x FROM long_sequence(25_000)", context);
            }
            engine.execute("ALTER TABLE iv0 CONVERT PARTITION TO PARQUET LIST '2024-04-02', '2024-04-03'", context);
            engine.execute("ALTER TABLE iv1 CONVERT PARTITION TO PARQUET LIST '2024-04-02', '2024-04-03'", context);

            final String intervalBase = "SELECT ts, src, v FROM iv0 WHERE ts BETWEEN '2024-04-02T02:30:00' AND '2024-04-03T11:15:00'"
                    + " UNION ALL "
                    + "SELECT ts, src, v FROM iv1 WHERE ts BETWEEN '2024-04-02T02:30:00' AND '2024-04-03T11:15:00'";
            for (String dir : new String[]{"ASC", "DESC"}) {
                for (String lim : new String[]{"LIMIT 50_000, 50_015", "LIMIT -15", "LIMIT 5_000, -5_000"}) {
                    assertMatchesSerial(intervalBase + " ORDER BY ts " + dir + " " + lim, engine, compiler, context, null);
                }
            }

            // 2) Empty branch, single-row branch, all-empty branches
            engine.execute("CREATE TABLE empty_t (ts TIMESTAMP, src INT, v LONG) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE one_t (ts TIMESTAMP, src INT, v LONG) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO one_t VALUES ('2024-04-02T06:00:00.000000Z', 2, 999_999)", context);

            for (String dir : new String[]{"ASC", "DESC"}) {
                assertMatchesSerial("SELECT ts, src, v FROM iv0 UNION ALL SELECT ts, src, v FROM empty_t UNION ALL SELECT ts, src, v FROM one_t ORDER BY ts " + dir + " LIMIT 75_000, 75_020",
                        engine, compiler, context, null);
                assertMatchesSerial("SELECT ts, src, v FROM one_t UNION ALL SELECT ts, src, v FROM empty_t ORDER BY ts " + dir + " LIMIT 0, 1",
                        engine, compiler, context, null);
                assertMatchesSerial("SELECT ts, src, v FROM one_t UNION ALL SELECT ts, src, v FROM empty_t ORDER BY ts " + dir + " LIMIT -1",
                        engine, compiler, context, null);
                assertMatchesSerial("SELECT ts, src, v FROM empty_t UNION ALL SELECT ts, src, v FROM empty_t ORDER BY ts " + dir + " LIMIT 10, 20",
                        engine, compiler, context, null);
            }

            // 3) Column tops (ALTER TABLE ADD COLUMN) + WAL out-of-order inserts
            engine.execute("CREATE TABLE wal0 (ts TIMESTAMP, src INT, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
            engine.execute("CREATE TABLE wal1 (ts TIMESTAMP, src INT, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
            engine.execute("INSERT INTO wal0 SELECT timestamp_sequence('2024-05-02', 1_000_000), 0, x FROM long_sequence(25_000)", context);
            engine.execute("ALTER TABLE wal0 ADD COLUMN extra VARCHAR", context);
            engine.execute("ALTER TABLE wal1 ADD COLUMN extra VARCHAR", context);
            engine.execute("INSERT INTO wal0 SELECT timestamp_sequence('2024-05-01', 1_000_000), 0, x + 25_000, ('w0_' || x)::VARCHAR FROM long_sequence(25_000)", context);
            engine.execute("INSERT INTO wal1 SELECT timestamp_sequence('2024-05-01T00:00:00.5', 1_000_000), 1, x, ('w1_' || x)::VARCHAR FROM long_sequence(50_000)", context);
            drainWalQueue(engine);

            for (String dir : new String[]{"ASC", "DESC"}) {
                for (String lim : new String[]{"LIMIT 70_000, 70_015", "LIMIT -15"}) {
                    assertMatchesSerial("SELECT ts, src, v, extra FROM wal0 UNION ALL SELECT ts, src, v, extra FROM wal1 ORDER BY ts " + dir + " " + lim,
                            engine, compiler, context, null);
                }
            }

            // 4) Filtered branch fallback, outer filter fallback, and outer projection over seeked LIMIT (StageAccess.isExactRowLimit!)
            for (String dir : new String[]{"ASC", "DESC"}) {
                // Filtered branch -> must NOT engage rank seek, exact results
                final String filteredBranch = "SELECT ts, src, v FROM iv0 WHERE v % 3 = 0 UNION ALL SELECT ts, src, v FROM iv1 WHERE v % 5 = 0 ORDER BY ts " + dir;
                for (String lim : new String[]{"LIMIT 20_000, 20_015", "LIMIT -15", "LIMIT -40, -25"}) {
                    assertMatchesSerial(filteredBranch + " " + lim, engine, compiler, context, null);
                }
                // Outer filter between merge and LIMIT
                final String outerFilter = "SELECT ts, src, v FROM (SELECT ts, src, v FROM iv0 UNION ALL SELECT ts, src, v FROM iv1 ORDER BY ts " + dir + ") WHERE v % 4 = 1 LIMIT 20_000, 20_015";
                assertMatchesSerial(outerFilter, engine, compiler, context, null);
                // Outer projection between merge and LIMIT (exercises BatchPipeline.StageAccess.isExactRowLimit)
                final String outerProj = "SELECT ts, src, v * 2 + 1 AS w FROM (SELECT ts, src, v FROM iv0 UNION ALL SELECT ts, src, v FROM iv1 ORDER BY ts " + dir + ") LIMIT 150_000, 150_015";
                assertMatchesSerial(outerProj, engine, compiler, context, null);
            }

            // 5) Downstream retaining consumer (CTE + hash join + sort) over seeked LIMIT
            final String cteJoinSql = "WITH u AS (SELECT ts, src, v FROM iv0 UNION ALL SELECT ts, src, v FROM iv1 ORDER BY ts LIMIT 150_000, 150_200) "
                    + "SELECT u.ts, u.src, u.v, u2.v AS v2 FROM u JOIN u u2 ON u.v = u2.v ORDER BY u.ts, u.src";
            assertMatchesSerial(cteJoinSql, engine, compiler, context, null);
        });
    }

    @Test(timeout = 120_000)
    public void testCountsRowsAndReportedSizeUnfilteredAndFiltered() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4_096);
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE c0 AS (SELECT timestamp_sequence('2024-01-01', 1_000_000) ts, 0::INT src, x::LONG v FROM long_sequence(45_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE c1 AS (SELECT timestamp_sequence('2024-01-01T00:00:00.5', 1_000_000) ts, 1::INT src, x::LONG v FROM long_sequence(55_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("ALTER TABLE c1 CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);

            context.setQueryEngine(QueryEngine.BATCH);
            // Unfiltered ordered UNION ALL reports exact cursor.size() == 100_000
            final String unfiltered = "SELECT ts, src, v FROM c0 UNION ALL SELECT ts, src, v FROM c1 ORDER BY ts";
            try (RecordCursorFactory factory = compiler.compile(unfiltered, context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                Assert.assertEquals(100_000L, cursor.size());
            }
            // Limited ordered UNION ALL reports exact cursor.size() == 10 for both positive offset and negative LIMIT
            for (String lim : new String[]{"LIMIT 70_000, 70_010", "LIMIT -10", "LIMIT 99_995, 100_020", "LIMIT 200_000, 200_010"}) {
                final long expectedSize = switch (lim) {
                    case "LIMIT 70_000, 70_010", "LIMIT -10" -> 10L;
                    case "LIMIT 99_995, 100_020" -> 5L;
                    default -> 0L;
                };
                try (RecordCursorFactory factory = compiler.compile(unfiltered + " " + lim, context).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertEquals("cursor.size() for " + lim, expectedSize, cursor.size());
                }
            }
            // Filtered ordered UNION ALL reports cursor.size() == -1
            final String filtered = "SELECT ts, src, v FROM c0 WHERE v > 100 UNION ALL SELECT ts, src, v FROM c1 ORDER BY ts";
            try (RecordCursorFactory factory = compiler.compile(filtered, context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                Assert.assertEquals(-1L, cursor.size());
            }
            // COUNT(*) over ordered UNION ALL (including with LIMIT) runs O(1) with 0 Parquet frame decodes
            for (String[] tc : new String[][]{
                    {"SELECT count(*) FROM (" + unfiltered + ")", "count\n100000\n"},
                    {"SELECT count(*) FROM (" + unfiltered + " LIMIT 70_000, 70_010)", "count\n10\n"},
                    {"SELECT count(*) FROM (" + unfiltered + " LIMIT -25)", "count\n25\n"},
            }) {
                final PlanAnalysis evidence = PlanAnalysis.forMetrics();
                try (RecordCursorFactory factory = compiler.compile(tc[0], context).getRecordCursorFactory()) {
                    final String actual = rowsWithEvidence(factory, context, evidence);
                    TestUtils.assertEquals(tc[0], tc[1], actual);
                    Assert.assertEquals("expected 0 Parquet frame decodes for " + tc[0],
                            0L, evidence.getMetric(PlanAnalysis.Metric.FRAME_DECODES));
                }
            }
        });
    }

    @Test(timeout = 120_000)
    public void testQueryPendingResumeDuringSeekAndTightMemoryLimitParquet() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4_096);
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("CREATE TABLE r0 (ts TIMESTAMP, src INT, v LONG, pad VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("CREATE TABLE r1 (ts TIMESTAMP, src INT, v LONG, pad VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            for (int day = 1; day <= 6; day++) {
                final String dayStr = String.format("2024-07-%02d", day);
                engine.execute("INSERT INTO r0 SELECT timestamp_sequence('" + dayStr + "', 4_000_000), 0, " + (day * 20_000) + " + x, rpad(x::VARCHAR, 32, 'a')::VARCHAR FROM long_sequence(15_000)", context);
                engine.execute("INSERT INTO r1 SELECT timestamp_sequence('" + dayStr + "T00:00:02', 4_000_000), 1, " + (day * 20_000) + " + x, rpad(x::VARCHAR, 32, 'b')::VARCHAR FROM long_sequence(15_000)", context);
            }

            // 1) QueryPendingException suspension & resume right inside MergeRanges rank seek (native unopened partitions)
            final String base = "SELECT ts, src, v, pad FROM r0 UNION ALL SELECT ts, src, v, pad FROM r1";
            for (String dir : new String[]{"ASC", "DESC"}) {
                final String sql = base + " ORDER BY ts " + dir + " LIMIT 140_000, 140_015";
                final String expected = serialRows(sql, engine, compiler, context);
                final AtomicInteger suspended = new AtomicInteger();
                final AtomicReference<TaskWait> pendingWait = new AtomicReference<>();
                engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                    if (pipeline == null && stage >= 0 && suspended.get() < 2) {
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
                });
                try {
                    // Release cached readers so native partitions start unopened and trigger tryEnsurePartitionOpened during seek
                    engine.releaseInactive();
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
                                    Assert.assertNotNull("expected TaskWait on seek suspension", pendingWait.getAndSet(null));
                                    continue;
                                }
                                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                            }
                        } finally {
                            TaskWait.enter(prevSink);
                        }
                        TestUtils.assertEquals("resumed seek output mismatch for " + sql, expected, actual.toString());
                        Assert.assertTrue("expected >= 1 suspension during MergeRanges rank seek for " + sql, suspended.get() >= 1);
                    }
                } finally {
                    engine.getBatchTestHooks().setPendingInjection(null);
                }
            }

            // 2) Convert all partitions to Parquet and test tight memory limits (backpressure success + tiny OOM zero-leak)
            for (int day = 1; day <= 6; day++) {
                final String dayStr = String.format("2024-07-%02d", day);
                engine.execute("ALTER TABLE r0 CONVERT PARTITION TO PARQUET LIST '" + dayStr + "'", context);
                engine.execute("ALTER TABLE r1 CONVERT PARTITION TO PARQUET LIST '" + dayStr + "'", context);
            }
            final String pqSeekSql = base + " ORDER BY ts ASC LIMIT 140_000, 140_015";
            final String pqExpected = serialRows(pqSeekSql, engine, compiler, context);
            final long prevLimit = configuration.getQueryMemoryLimitBytes();
            try {
                // Moderate limit: succeeds cleanly with zero leak
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
                final String actual = rows(compiler, context, QueryEngine.BATCH, pqSeekSql);
                TestUtils.assertEquals(pqExpected, actual);

                // Tiny limit (32 KiB): throws memory limit error cleanly with zero native leak in ParquetTsCache
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 32L << 10);
                try {
                    rows(compiler, context, QueryEngine.BATCH, pqSeekSql);
                    Assert.fail("expected memory limit exceeded on Parquet rank seek");
                } catch (CairoException e) {
                    Assert.assertTrue("expected memory limit error, got: " + e.getMessage(),
                            e.isOutOfMemory() || e.getMessage().toLowerCase().contains("memory"));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, prevLimit);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testContiguousBlockRunsAndTwentyWayMergeWithTexts() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            // 1) Contiguous block runs of 4 (native gather), 8, 16, 256, and 2_000 (bulk stretch copy)
            //    with VARCHAR, STRING, BINARY, SYMBOL, LONG, NULLs, and column tops!
            for (int blockSize : new int[]{4, 8, 16, 256, 2_000}) {
                final String ta = "blk_" + blockSize + "_a";
                final String tb = "blk_" + blockSize + "_b";
                engine.execute("CREATE TABLE " + ta + " AS ("
                        + "SELECT ((((x - 1) / " + blockSize + ") * 2 * " + blockSize + " + ((x - 1) % " + blockSize + ")) * 1_000)::TIMESTAMP ts, "
                        + "0::INT src, x::LONG v, "
                        + "CASE WHEN x % 7 = 0 THEN NULL ELSE ('vc_a_' || x)::VARCHAR END vc, "
                        + "CASE WHEN x % 11 = 0 THEN NULL ELSE ('st_a_' || x)::STRING END st, "
                        + "('sym_' || (x % 13))::SYMBOL sym "
                        + "FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
                engine.execute("CREATE TABLE " + tb + " AS ("
                        + "SELECT (((((x - 1) / " + blockSize + ") * 2 + 1) * " + blockSize + " + ((x - 1) % " + blockSize + ")) * 1_000)::TIMESTAMP ts, "
                        + "1::INT src, x::LONG v, "
                        + "CASE WHEN x % 9 = 0 THEN NULL ELSE ('vc_b_' || x)::VARCHAR END vc, "
                        + "CASE WHEN x % 13 = 0 THEN NULL ELSE ('st_b_' || x)::STRING END st, "
                        + "('sym_' || ((x + 5) % 17))::SYMBOL sym "
                        + "FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY DAY", context);

                for (String dir : new String[]{"ASC", "DESC"}) {
                    final String sql = "SELECT ts, src, v, vc, st, sym FROM " + ta
                            + " UNION ALL SELECT ts, src, v, vc, st, sym FROM " + tb
                            + " ORDER BY ts " + dir;
                    assertMatchesSerial(sql, engine, compiler, context, null);
                    assertMatchesSerial("SELECT /*+ parallel(1) */ ts, src, v, vc, st, sym FROM (" + sql + ")",
                            engine, compiler, context, null);
                    // Also with LIMIT seek on block-structured tables
                    assertMatchesSerial(sql + " LIMIT 31_000, 31_025", engine, compiler, context, null);
                }
            }

            // 2) 20-way merge (> NativeSort INLINE_STREAMS = 16) with full scan and LIMIT seek
            final StringBuilder union20 = new StringBuilder();
            for (int b = 0; b < 20; b++) {
                engine.execute("CREATE TABLE w20_" + b + " AS ("
                        + "SELECT (x * 1_000 + " + (b * 37) + ")::TIMESTAMP ts, "
                        + b + "::INT src, x::LONG v, ('t' || " + b + " || '_' || (x % 23))::VARCHAR vc "
                        + "FROM long_sequence(4_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
                if (b > 0) {
                    union20.append(" UNION ALL ");
                }
                union20.append("SELECT ts, src, v, vc FROM w20_").append(b);
            }
            for (String dir : new String[]{"ASC", "DESC"}) {
                final String fullSql = union20 + " ORDER BY ts " + dir;
                assertMatchesSerial(fullSql, engine, compiler, context, null);
                assertMatchesSerial(fullSql + " LIMIT 65_000, 65_025", engine, compiler, context, null);
                assertMatchesSerial(fullSql + " LIMIT -25", engine, compiler, context, null);
                assertMatchesSerial("SELECT /*+ parallel(1) */ ts, src, v, vc FROM (" + fullSql + " LIMIT 65_000, 65_025)",
                        engine, compiler, context, null);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testExplicitIoAndDirectIoLimitSeek() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4_096);
        final String prevMode = configuration.getBatchReadMode().getName();
        try {
            for (String mode : new String[]{"io", "direct_io"}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                assertOnWorkers(4, (engine, compiler, context, runtime) -> {
                    engine.execute("CREATE TABLE m0 (ts TIMESTAMP, src INT, v LONG, txt VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
                    engine.execute("CREATE TABLE m1 (ts TIMESTAMP, src INT, v LONG, txt VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
                    for (int day = 1; day <= 4; day++) {
                        engine.execute("INSERT INTO m0 SELECT timestamp_sequence('2024-08-0" + day + "', 2_000_000), 0, " + (day * 30_000) + " + x, ('a_' || x)::VARCHAR FROM long_sequence(20_000)", context);
                        engine.execute("INSERT INTO m1 SELECT timestamp_sequence('2024-08-0" + day + "T00:00:01', 2_000_000), 1, " + (day * 30_000) + " + x, ('b_' || x)::VARCHAR FROM long_sequence(20_000)", context);
                    }
                    engine.execute("ALTER TABLE m0 CONVERT PARTITION TO PARQUET LIST '2024-08-02', '2024-08-04'", context);
                    engine.execute("ALTER TABLE m1 CONVERT PARTITION TO PARQUET LIST '2024-08-01', '2024-08-03'", context);

                    final String base = "SELECT ts, src, v, txt FROM m0 UNION ALL SELECT ts, src, v, txt FROM m1";
                    for (String dir : new String[]{"ASC", "DESC"}) {
                        for (String lim : new String[]{"LIMIT 140_000, 140_015", "LIMIT -15", "LIMIT 20_000, 120_000"}) {
                            assertMatchesSerial(base + " ORDER BY ts " + dir + " " + lim, engine, compiler, context, null);
                            assertMatchesSerial("SELECT /*+ parallel(1) */ ts, src, v, txt FROM (" + base + " ORDER BY ts " + dir + " " + lim + ")",
                                    engine, compiler, context, null);
                        }
                    }
                });
            }
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
        }
    }

    private static String assertMatchesSerial(
            String sql,
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            PlanAnalysis evidence
    ) throws SqlException {
        final String expected = serialRows(sql, engine, compiler, context);
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final String actual = rowsWithEvidence(factory, context, evidence);
            TestUtils.assertEquals(sql, expected, actual);
            return actual;
        }
    }

    private static void assertOnWorkers(int workers, WorkerTest test) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("batch-parallel-merge-seek", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            final DefaultTestCairoConfiguration isolatedConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public ScanReadMode getBatchReadMode() {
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

    private static String rowsWithEvidence(RecordCursorFactory factory, SqlExecutionContext context, PlanAnalysis evidence) throws SqlException {
        final StringSink sink = new StringSink();
        try (
                BatchMetrics ignored = evidence != null ? BatchMetrics.open(evidence) : null;
                RecordCursor cursor = factory.getCursor(context)
        ) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }

    private static String serialRows(
            String sql,
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context
    ) throws SqlException {
        final BatchTestHooks hooks = engine.getBatchTestHooks();
        final boolean prevDeclined = hooks.isParallelMergeDeclined();
        hooks.setParallelMergeDeclined(true);
        try (SqlExecutionContextImpl serialCtx = new SqlExecutionContextImpl(engine, 1)) {
            serialCtx.with(context.getSecurityContext(), context.getBindVariableService(), null, -1, null);
            return rows(compiler, serialCtx, QueryEngine.BATCH, sql);
        } finally {
            hooks.setParallelMergeDeclined(prevDeclined);
        }
    }

    @FunctionalInterface
    private interface WorkerTest {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, FiberRuntime runtime) throws Exception;
    }
}
