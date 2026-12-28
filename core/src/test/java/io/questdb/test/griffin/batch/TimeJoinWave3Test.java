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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.PartitionDeltaStats;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PartitionFrameSource;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.cairo.sql.PartitionFrameStateFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.join.JoinTestHooks;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.RecordFreeFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.CairoTestConfiguration;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Wave-3 time-series join coverage tests: Parquet delta/non-designated timestamps (C1), tight
 * memory limits on wide VARCHAR windows and large Parquet row groups (H1, M1, M3, M4), empty-window
 * fast path modes (H3), SPLICE boundary/skew/mixed-precision/cancellation stress (M2, L5), kept
 * factory reuse across DDL and OOM, planning unit tests, single-worker unkeyed ASOF/LT, and
 * ExecutionMemory / DriverSegment cleanup invariants (M5, M6).
 */
public class TimeJoinWave3Test extends AbstractCairoTest {
    private static volatile boolean isParquetDeltaActive;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        configurationFactory = (root, telemetry, overrides) -> new CairoTestConfiguration(root, telemetry, overrides) {
            @Override
            public PartitionFrameStateFactory newPartitionFrameStateFactory(TableToken tableToken) {
                if (isParquetDeltaActive) {
                    return new ParquetDeltaStateFactory(this, tableToken);
                }
                return super.newPartitionFrameStateFactory(tableToken);
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    /**
     * Test #1 (C1 & R2-C1): Delta-modified Parquet partitions (partitionFrameState != 0) and
     * non-designated timestamp columns (both ts2 < ts1 and ts2 > ts1, native and Parquet, across
     * SPLICE, ASOF, and WINDOW JOIN through FrameTable) must never invoke unguarded
     * rowGroupMinTimestamp() or use ts1 partitionTimestamps, must exercise multi-range TimeRanges
     * (morsels > 1), and must match LEGACY exactly.
     */
    @Test
    public void testSpliceJoinParquetDeltaModifiedAndNonDesignatedTimestamp() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("time-w3-c1", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_000);
        try {
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                // Part A: direct non-designated timestamp columns on tables whose designated
                // timestamp ts1 lies in 2024-06-01, while ts2_early < ts1 (2024-01-01) and
                // ts2_late > ts1 (2024-12-01).
                engine.execute(
                        "CREATE TABLE l_nd AS ("
                                + "SELECT x::INT id, ('k' || (x % 17))::SYMBOL k, "
                                + "timestamp_sequence('2024-06-01', 60_000_000L) ts1, "
                                + "timestamp_sequence('2024-01-01', 30_000_000L) ts2_early, "
                                + "timestamp_sequence('2024-12-01', 30_000_000L) ts2_late "
                                + "FROM long_sequence(12_000)"
                                + ") TIMESTAMP(ts1) PARTITION BY DAY",
                        context
                );
                engine.execute(
                        "CREATE TABLE r_nd AS ("
                                + "SELECT x::INT id, ('k' || (x % 17))::SYMBOL k, "
                                + "timestamp_sequence('2024-06-01', 60_000_000L) ts1, "
                                + "timestamp_sequence('2024-01-01T00:00:15', 30_000_000L) ts2_early, "
                                + "timestamp_sequence('2024-12-01T00:00:15', 30_000_000L) ts2_late "
                                + "FROM long_sequence(12_000)"
                                + ") TIMESTAMP(ts1) PARTITION BY DAY",
                        context
                );

                // Reference tables whose designated timestamp equals ts2_early / ts2_late so LEGACY
                // can serve as an independent oracle for WINDOW JOIN (LEGACY forbids `(tbl TIMESTAMP(col))`
                // on the right side of WINDOW JOIN, whereas BATCH supports it through FrameTable/WindowSlices).
                engine.execute(
                        "CREATE TABLE l_nd_early AS (SELECT id, k, ts2_early ts FROM l_nd) TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute(
                        "CREATE TABLE r_nd_early AS (SELECT id, k, ts2_early ts FROM r_nd) TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute(
                        "CREATE TABLE l_nd_late AS (SELECT id, k, ts2_late ts FROM l_nd) TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute(
                        "CREATE TABLE r_nd_late AS (SELECT id, k, ts2_late ts FROM r_nd) TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );

                // Verify both native and Parquet formats, and both ts2_early < ts1 and ts2_late > ts1.
                for (boolean isParquet : new boolean[]{false, true}) {
                    if (isParquet) {
                        engine.execute("ALTER TABLE l_nd CONVERT PARTITION TO PARQUET WHERE ts1 >= 0", context);
                        engine.execute("ALTER TABLE r_nd CONVERT PARTITION TO PARQUET WHERE ts1 >= 0", context);
                    }
                    for (String col : new String[]{"ts2_early", "ts2_late"}) {
                        // Direct (tbl TIMESTAMP(col)) routes through FrameTable (not Ordered Build).
                        final String spliceAgg = "SELECT count(), sum(l.id), sum(r.id) "
                                + "FROM (l_nd TIMESTAMP(" + col + ")) l "
                                + "SPLICE JOIN (r_nd TIMESTAMP(" + col + ")) r ON (k)";
                        final String splicePlan = printSql(engine, compiler, context, "EXPLAIN " + spliceAgg, QueryEngine.BATCH);
                        Assert.assertTrue("expected parallel Splice Join for " + col + " parquet=" + isParquet + "\n" + splicePlan,
                                splicePlan.contains("Splice Join"));
                        assertMatchesLegacyParallel(engine, compiler, context, spliceAgg);

                        final String spliceOrd = "SELECT l.id, r.id, l." + col + ", r." + col + " "
                                + "FROM (l_nd TIMESTAMP(" + col + ")) l "
                                + "SPLICE JOIN (r_nd TIMESTAMP(" + col + ")) r ON (k) LIMIT 200";
                        assertMatchesLegacy(engine, compiler, context, spliceOrd);

                        final String asofSql = "SELECT count(), sum(l.id), sum(r.id) "
                                + "FROM (l_nd TIMESTAMP(" + col + ")) l "
                                + "ASOF JOIN (r_nd TIMESTAMP(" + col + ")) r ON (k)";
                        final String asofPlan = printSql(engine, compiler, context, "EXPLAIN " + asofSql, QueryEngine.BATCH);
                        Assert.assertTrue("expected Frame Lookup on ASOF for " + col + " parquet=" + isParquet + "\n" + asofPlan,
                                asofPlan.contains("Frame Lookup"));
                        assertMatchesLegacy(engine, compiler, context, asofSql);

                        final String ltSql = "SELECT count(), sum(l.id), sum(r.id) "
                                + "FROM (l_nd TIMESTAMP(" + col + ")) l "
                                + "LT JOIN (r_nd TIMESTAMP(" + col + ")) r ON (k)";
                        final String ltPlan = printSql(engine, compiler, context, "EXPLAIN " + ltSql, QueryEngine.BATCH);
                        Assert.assertTrue("expected Frame Lookup on LT for " + col + " parquet=" + isParquet + "\n" + ltPlan,
                                ltPlan.contains("Frame Lookup"));
                        assertMatchesLegacy(engine, compiler, context, ltSql);

                        final String suffix = col.equals("ts2_early") ? "early" : "late";
                        final String windowRefSql = "SELECT count(), sum(c), sum(s) FROM ("
                                + "SELECT l.id, count(r.id) c, sum(r.id) s "
                                + "FROM l_nd_" + suffix + " l "
                                + "WINDOW JOIN r_nd_" + suffix + " r ON (k) "
                                + "RANGE BETWEEN 5 MINUTES PRECEDING AND 5 MINUTES FOLLOWING INCLUDE PREVAILING)";
                        final String windowSql = "SELECT count(), sum(c), sum(s) FROM ("
                                + "SELECT l.id, count(r.id) c, sum(r.id) s "
                                + "FROM ((SELECT id, k, " + col + " FROM l_nd ORDER BY " + col + ") TIMESTAMP(" + col + ")) l "
                                + "WINDOW JOIN (r_nd TIMESTAMP(" + col + ")) r ON (k) "
                                + "RANGE BETWEEN 5 MINUTES PRECEDING AND 5 MINUTES FOLLOWING INCLUDE PREVAILING)";
                        final String windowPlan = printSql(engine, compiler, context, "EXPLAIN " + windowSql, QueryEngine.BATCH);
                        Assert.assertFalse("expected WindowSlices (no Ordered Build) for " + col + " parquet=" + isParquet + "\n" + windowPlan,
                                windowPlan.contains("Ordered Build"));
                        final String expectedWin = printSql(engine, compiler, context, windowRefSql, QueryEngine.LEGACY);
                        final String actualWin = printSql(engine, compiler, context, windowSql, QueryEngine.BATCH);
                        TestUtils.assertEquals("WINDOW JOIN " + col + " parquet=" + isParquet, expectedWin, actualWin);
                    }
                }

                // Part B: Delta-modified Parquet partition (partitionFrameState != 0 on partition 0),
                // running multi-range SPLICE JOIN (morsels > 1) so FrameTable.timeNear runs on Delta frames.
                engine.execute(
                        "CREATE TABLE l_dp AS ("
                                + "SELECT x::INT id, ('k' || (x % 13))::SYMBOL k, "
                                + "timestamp_sequence('2024-01-01', 30_000_000L) ts "
                                + "FROM long_sequence(15_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute(
                        "CREATE TABLE r_dp AS ("
                                + "SELECT x::INT id, ('k' || (x % 13))::SYMBOL k, "
                                + "timestamp_sequence('2024-01-01T00:00:10', 30_000_000L) ts "
                                + "FROM long_sequence(15_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute("ALTER TABLE l_dp CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                engine.execute("ALTER TABLE r_dp CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);

                final String deltaSql = "SELECT count(), sum(l.id), sum(r.id) FROM l_dp l SPLICE JOIN r_dp r ON (k)";
                final String deltaOrderedSql = "SELECT l.id, r.id, l.ts, r.ts FROM l_dp l SPLICE JOIN r_dp r ON (k) LIMIT 4_500";
                final String deltaSmallLimitSql = "SELECT l.id, r.id, l.ts, r.ts FROM l_dp l SPLICE JOIN r_dp r ON (k) LIMIT 150";
                // Capture LEGACY results before activating the synthetic delta flag on partition 0.
                final String expectedAgg = printSql(engine, compiler, context, deltaSql, QueryEngine.LEGACY);
                final String expectedOrd = printSql(engine, compiler, context, deltaOrderedSql, QueryEngine.LEGACY);
                final String expectedSmall = printSql(engine, compiler, context, deltaSmallLimitSql, QueryEngine.LEGACY);

                isParquetDeltaActive = true;
                try {
                    markPartitionHasDelta(engine, "l_dp");
                    markPartitionHasDelta(engine, "r_dp");
                    final PlanAnalysis aggEv = PlanAnalysis.forMetrics();
                    TestUtils.assertEquals(expectedAgg, printSqlWithEvidence(engine, compiler, context, deltaSql, QueryEngine.BATCH, aggEv));
                    Assert.assertTrue("expected multi-range parallel SPLICE on Delta Parquet, morsels=" + aggEv.getMetric(PlanAnalysis.Metric.MORSELS),
                            aggEv.getMetric(PlanAnalysis.Metric.MORSELS) > 1);
                    final PlanAnalysis ordEv = PlanAnalysis.forMetrics();
                    TestUtils.assertEquals(expectedOrd, printSqlWithEvidence(engine, compiler, context, deltaOrderedSql, QueryEngine.BATCH, ordEv));
                    Assert.assertTrue("expected multi-range ordered SPLICE on Delta Parquet, morsels=" + ordEv.getMetric(PlanAnalysis.Metric.MORSELS),
                            ordEv.getMetric(PlanAnalysis.Metric.MORSELS) > 1);
                    TestUtils.assertEquals(expectedSmall, printSql(engine, compiler, context, deltaSmallLimitSql, QueryEngine.BATCH));
                } finally {
                    isParquetDeltaActive = false;
                    engine.releaseAllReaders();
                    engine.releaseAllWriters();
                }
            }, configuration, LOG));
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000_000);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        }
    }

    /**
     * Tests #2, #3, #5 (H1, H2, M3, M4): WINDOW JOIN over Parquet partitions with wide VARCHARs
     * (16 KiB) under a tight query memory limit and wide-then-small windows shrinking summary blocks.
     */
    @Test
    public void testWindowJoinWideVarcharTightLimitAndBlocksShrink() throws Exception {
        assertMemoryLeak(() -> {
            // Wide 16 KiB VARCHAR on Parquet right table under tight 1 MiB query limit.
            execute("CREATE TABLE wl AS ("
                    + "SELECT (x % 3)::INT k, x::LONG id, timestamp_sequence('2024-01-01', 4_000_000L) ts "
                    + "FROM long_sequence(40)"
                    + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE wr AS ("
                    + "SELECT (x % 3)::INT k, x::LONG v, rpad('wide-' || x, 16384, 'x')::VARCHAR payload, "
                    + "timestamp_sequence('2024-01-01', 1_000_000L) ts "
                    + "FROM long_sequence(160)"
                    + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE wr CONVERT PARTITION TO PARQUET WHERE ts >= 0");

            final String wideSql = "SELECT wl.id, count(wr.payload) c, sum(wr.v) s "
                    + "FROM wl WINDOW JOIN wr ON (k) "
                    + "RANGE BETWEEN CURRENT ROW AND 2 SECONDS FOLLOWING EXCLUDE PREVAILING";
            final String expectedWide = printSql(engine, sqlExecutionContext, wideSql, QueryEngine.LEGACY);

            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 20);
            try {
                TestUtils.assertEquals(expectedWide, printSql(engine, sqlExecutionContext, wideSql, QueryEngine.BATCH));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // Wide-window then narrow-window slices under a tight 1 MiB limit (M3 blocks shrinking).
            execute("CREATE TABLE ml AS ("
                    + "SELECT (x % 2)::INT k, x::LONG id, "
                    + "CASE WHEN x <= 10 THEN timestamp_sequence('2024-01-01T00:05:00', 1_000_000L) "
                    + "ELSE timestamp_sequence('2024-01-01T00:20:00', 10_000_000L) END ts "
                    + "FROM long_sequence(150)"
                    + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE mr AS ("
                    + "SELECT (x % 2)::INT k, x::LONG v, timestamp_sequence('2024-01-01', 1_000_000L) ts "
                    + "FROM long_sequence(3_000)"
                    + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE mr CONVERT PARTITION TO PARQUET WHERE ts >= 0");

            final String blocksSql = "SELECT ml.id, count(mr.v) c, sum(mr.v) s, min(mr.v) mn, max(mr.v) mx "
                    + "FROM ml WINDOW JOIN mr ON (k) "
                    + "RANGE BETWEEN 300 SECONDS PRECEDING AND 300 SECONDS FOLLOWING EXCLUDE PREVAILING";
            final String expectedBlocks = printSql(engine, sqlExecutionContext, blocksSql, QueryEngine.LEGACY);

            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 20);
            try {
                TestUtils.assertEquals(expectedBlocks, printSql(engine, sqlExecutionContext, blocksSql, QueryEngine.BATCH));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    /**
     * Test #4 (H3): WINDOW JOIN empty-window fast path across INCLUDE/EXCLUDE PREVAILING, SYMBOL,
     * NULL timestamps, count/sum/first/last, FOLLOWING..FOLLOWING, mixed TIMESTAMP/TIMESTAMP_NS,
     * and prevailing aggregate Query error mid-batch.
     */
    @Test
    public void testWindowJoinEmptyWindowFastPathModesAndPrevailing() throws Exception {
        assertMemoryLeak(() -> {
            // Leading NULL timestamps (ascending order so NULLs precede non-NULL timestamps),
            // overlapping rows at 2024-01-01, and far-future rows at 2024-01-05 (empty-window fast path).
            execute("CREATE TABLE el AS ("
                    + "SELECT x::INT id, ('s' || (x % 3))::SYMBOL k, "
                    + "CASE WHEN x <= 6 THEN NULL::TIMESTAMP "
                    + "WHEN x <= 12 THEN ('2024-01-01T00:00:00'::TIMESTAMP + (x - 7) * 5_000_000L) "
                    + "ELSE ('2024-01-05T00:00:00'::TIMESTAMP + (x - 13) * 10_000_000L) END ts "
                    + "FROM long_sequence(120)"
                    + ")");
            execute("CREATE TABLE er AS ("
                    + "SELECT ('s' || (x % 3))::SYMBOL k, (x * 10)::LONG v, "
                    + "('tag' || x)::SYMBOL tag, timestamp_sequence('2024-01-01', 10_000_000L) ts "
                    + "FROM long_sequence(12)"
                    + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE el_ns AS (SELECT id, k, ts::TIMESTAMP_NS ts FROM el)");
            execute("CREATE TABLE er_ns AS (SELECT k, v, tag, ts::TIMESTAMP_NS ts FROM er) TIMESTAMP(ts) PARTITION BY DAY");

            // Designated-timestamp ordered tables so WINDOW JOIN runs on WindowSlices (not Ordered Build),
            // hitting the empty-window fast path across batches 0..N.
            execute("CREATE TABLE el_ord AS ("
                    + "SELECT x::INT id, ('s' || (x % 3))::SYMBOL k, "
                    + "CASE WHEN x <= 12 THEN ('2024-01-01T00:00:00'::TIMESTAMP + (x - 1) * 5_000_000L) "
                    + "ELSE ('2024-01-05T00:00:00'::TIMESTAMP + (x - 13) * 10_000_000L) END ts "
                    + "FROM long_sequence(2_500)"
                    + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE el_ord_ns AS (SELECT id, k, ts::TIMESTAMP_NS ts FROM el_ord) TIMESTAMP(ts) PARTITION BY DAY");

            final String[] slicedQueries = {
                    "SELECT el_ord.id, count(er.v) c, sum(er.v) s, first(er.v) f, last(er.v) l, last(er.tag) t "
                            + "FROM el_ord WINDOW JOIN er ON (k) "
                            + "RANGE BETWEEN 5 SECONDS PRECEDING AND 5 SECONDS FOLLOWING INCLUDE PREVAILING",
                    "SELECT el_ord.id, count(er.v) c, sum(er.v) s, first(er.v) f, last(er.v) l, last(er.tag) t "
                            + "FROM el_ord WINDOW JOIN er ON (k) "
                            + "RANGE BETWEEN 5 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
                    "SELECT el_ord.id, count(er.v) c, sum(er.v) s, first(er.v) f, last(er.v) l "
                            + "FROM el_ord WINDOW JOIN er ON (k) "
                            + "RANGE BETWEEN 10 SECONDS FOLLOWING AND 20 SECONDS FOLLOWING EXCLUDE PREVAILING",
                    "SELECT el_ord.id, count(er.v) c, sum(er.v) s, first(er.v) f, last(er.v) l "
                            + "FROM el_ord WINDOW JOIN er ON (k) "
                            + "RANGE BETWEEN 10 SECONDS FOLLOWING AND 20 SECONDS FOLLOWING INCLUDE PREVAILING",
                    // Leading NULL timestamps ordered by ts on WindowSlices
                    "SELECT el.id, count(er.v) c, sum(er.v) s, first(er.v) f, last(er.v) l, last(er.tag) t "
                            + "FROM ((SELECT id, k, ts FROM el ORDER BY ts) TIMESTAMP(ts)) el WINDOW JOIN er ON (k) "
                            + "RANGE BETWEEN 5 SECONDS PRECEDING AND 5 SECONDS FOLLOWING INCLUDE PREVAILING",
                    "SELECT el.id, count(er.v) c, sum(er.v) s, first(er.v) f, last(er.v) l, last(er.tag) t "
                            + "FROM ((SELECT id, k, ts FROM el ORDER BY ts) TIMESTAMP(ts)) el WINDOW JOIN er ON (k) "
                            + "RANGE BETWEEN 5 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
                    // Mixed TIMESTAMP x TIMESTAMP_NS and TIMESTAMP_NS x TIMESTAMP on WindowSlices
                    "SELECT el_ord.id, count(er_ns.v) c, sum(er_ns.v) s, first(er_ns.v) f, last(er_ns.v) l "
                            + "FROM el_ord WINDOW JOIN er_ns ON (k) "
                            + "RANGE BETWEEN 5 SECONDS PRECEDING AND 5 SECONDS FOLLOWING INCLUDE PREVAILING",
                    "SELECT el_ord_ns.id, count(er.v) c, sum(er.v) s, first(er.v) f, last(er.v) l "
                            + "FROM el_ord_ns WINDOW JOIN er ON (k) "
                            + "RANGE BETWEEN 5 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
            };
            // Declared TIMESTAMP(ts) over unordered non-designated table (Ordered Build path with leading NULLs)
            final String[] buildQueries = {
                    "SELECT el.id, count(er.v) c, sum(er.v) s, first(er.v) f, last(er.v) l, last(er.tag) t "
                            + "FROM (el TIMESTAMP(ts)) WINDOW JOIN er ON (k) "
                            + "RANGE BETWEEN 5 SECONDS PRECEDING AND 5 SECONDS FOLLOWING INCLUDE PREVAILING",
                    "SELECT el.id, count(er.v) c, sum(er.v) s, first(er.v) f, last(er.v) l, last(er.tag) t "
                            + "FROM (el TIMESTAMP(ts)) WINDOW JOIN er ON (k) "
                            + "RANGE BETWEEN 5 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
                    "SELECT el.id, count(er_ns.v) c, sum(er_ns.v) s, first(er_ns.v) f, last(er_ns.v) l "
                            + "FROM (el TIMESTAMP(ts)) WINDOW JOIN er_ns ON (k) "
                            + "RANGE BETWEEN 5 SECONDS PRECEDING AND 5 SECONDS FOLLOWING INCLUDE PREVAILING",
                    "SELECT el_ns.id, count(er.v) c, sum(er.v) s, first(er.v) f, last(er.v) l "
                            + "FROM (el_ns TIMESTAMP(ts)) WINDOW JOIN er ON (k) "
                            + "RANGE BETWEEN 5 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING",
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String sql : slicedQueries) {
                    final String plan = printSql(engine, compiler, sqlExecutionContext, "EXPLAIN " + sql, QueryEngine.BATCH);
                    Assert.assertFalse("expected WindowSlices (no Ordered Build) for: " + sql + "\n" + plan,
                            plan.contains("Ordered Build"));
                    assertMatchesLegacy(engine, compiler, sqlExecutionContext, sql);
                }
                for (String sql : buildQueries) {
                    assertMatchesLegacy(engine, compiler, sqlExecutionContext, sql);
                }
            }

            // Prevailing Query error mid-batch on empty-window fast path (H3):
            // approx_median on negative value fails at row 11 after emitting preceding rows 1..10 cleanly.
            execute("CREATE TABLE err_r (k SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO err_r VALUES ('k0', 10, '2024-01-01T00:00:00'), ('k1', -5, '2024-01-01T00:00:01')");
            execute("CREATE TABLE err_l AS ("
                    + "SELECT x::INT id, (CASE WHEN x <= 10 THEN 'k0' ELSE 'k1' END)::SYMBOL k, "
                    + "timestamp_sequence('2024-01-10', 1_000_000L) ts "
                    + "FROM long_sequence(25)"
                    + ") TIMESTAMP(ts) PARTITION BY DAY");
            final String errSql = "SELECT err_l.id, approx_median(err_r.v, 2) m "
                    + "FROM err_l WINDOW JOIN err_r ON (k) "
                    + "RANGE BETWEEN 5 SECONDS PRECEDING AND 5 SECONDS FOLLOWING INCLUDE PREVAILING";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(errSql);
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final int[] emitted = new int[1];
                final CairoException ex = Assert.assertThrows(CairoException.class, () -> {
                    while (cursor.hasNext()) {
                        Assert.assertEquals(emitted[0] + 1, cursor.getRecord().getInt(0));
                        emitted[0]++;
                    }
                });
                TestUtils.assertContains(ex.getFlyweightMessage(), "negative");
                Assert.assertEquals("exact 10 preceding rows must emit before row 11 fails", 10, emitted[0]);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    /**
     * Test #6 (M1): All-Parquet SPLICE JOIN with 3 large row groups per side (300k rows at 100k
     * rows/RG) must fall back to a single range (morsels == 1) under a tight 32 MiB limit where
     * MIN_LIMITED_RANGE_ROWS <= limitedRows < rgRows, and run parallel ranges (morsels > 1) under
     * a generous 1 GiB limit, both matching LEGACY.
     */
    @Test
    public void testSpliceJoinParquetLargeRowGroupsTightMemoryLimit() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("time-w3-m1", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        try {
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute(
                        "CREATE TABLE lp AS ("
                                + "SELECT x::INT id, (x % 32)::INT k, "
                                + "timestamp_sequence('2024-01-01', 1_000_000L) ts "
                                + "FROM long_sequence(300_000)"
                                + ") TIMESTAMP(ts) PARTITION BY YEAR",
                        context
                );
                engine.execute(
                        "CREATE TABLE rp AS ("
                                + "SELECT x::INT id, (x % 32)::INT k, "
                                + "timestamp_sequence('2024-01-01T00:00:00.500000', 1_000_000L) ts "
                                + "FROM long_sequence(300_000)"
                                + ") TIMESTAMP(ts) PARTITION BY YEAR",
                        context
                );
                engine.execute("ALTER TABLE lp CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                engine.execute("ALTER TABLE rp CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);

                final String sql = "SELECT count(), sum(lp.id), sum(rp.id) FROM lp SPLICE JOIN rp ON (k)";
                final String expected = printSql(engine, compiler, context, sql, QueryEngine.LEGACY);

                // Tight 32 MiB limit: limitedRows < maxParquetFrameRows (100_000) -> M1 falls back to single range (morsels == 1).
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 32L << 20);
                try {
                    final PlanAnalysis tightEv = PlanAnalysis.forMetrics();
                    TestUtils.assertEquals(expected, printSqlWithEvidence(engine, compiler, context, sql, QueryEngine.BATCH, tightEv));
                    Assert.assertEquals("expected M1 single-range fallback under 32 MiB limit", 1, tightEv.getMetric(PlanAnalysis.Metric.MORSELS));
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }

                // Generous 1 GiB limit: limitedRows >= 100_000 -> parallel multi-range (morsels > 1).
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 30);
                try {
                    final PlanAnalysis wideEv = PlanAnalysis.forMetrics();
                    TestUtils.assertEquals(expected, printSqlWithEvidence(engine, compiler, context, sql, QueryEngine.BATCH, wideEv));
                    Assert.assertTrue("expected parallel ranges under 1 GiB limit, morsels=" + wideEv.getMetric(PlanAnalysis.Metric.MORSELS),
                            wideEv.getMetric(PlanAnalysis.Metric.MORSELS) > 1);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }, configuration, LOG));
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000_000);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        }
    }

    /**
     * Test #7 (M2, L5): SPLICE JOIN boundary & skew stress over Parquet / mixed partitions with
     * small page frames so every test exercises genuine multi-range parallel execution (morsels > 1):
     * equal timestamps straddling RG/partition/native-to-Parquet boundaries (with & without LIMIT),
     * empty partitions interspersed, single-row Parquet RGs, pre-1970 timestamps, mixed
     * TIMESTAMP x TIMESTAMP_NS (including far-future year-2500 timestamps), sparse Round 0 -> dense
     * Rounds (M2 reshard), all-NULL Round 0 -> non-NULL Round 1, and mid-execution cancellation.
     */
    @Test
    public void testSpliceJoinParquetBoundarySkewMixedPrecisionAndEmptyPartitions() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("time-w3-t7", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        try {
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                // 1) Equal timestamps straddling RG/partition/native-to-Parquet boundaries + empty partitions.
                engine.execute("CREATE TABLE bl (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
                engine.execute("CREATE TABLE br (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
                engine.execute(
                        "INSERT INTO bl "
                                + "SELECT x::INT, (x % 7)::INT, '1970-01-01T00:00:00'::TIMESTAMP + (x / 5) * 1_000_000L FROM long_sequence(2_000) "
                                + "UNION ALL "
                                + "SELECT (10_000 + x)::INT, (x % 7)::INT, '1970-01-02T23:59:59.999000'::TIMESTAMP + (x / 20) * 1_000L FROM long_sequence(2_500) "
                                + "UNION ALL "
                                + "SELECT (20_000 + x)::INT, (x % 7)::INT, '1970-01-05T00:00:00'::TIMESTAMP + (x / 10) * 1_000_000L FROM long_sequence(2_000)",
                        context
                );
                engine.execute(
                        "INSERT INTO br "
                                + "SELECT x::INT, (x % 7)::INT, '1970-01-01T00:00:00'::TIMESTAMP + (x / 5) * 1_000_000L FROM long_sequence(2_000) "
                                + "UNION ALL "
                                + "SELECT (10_000 + x)::INT, (x % 7)::INT, '1970-01-02T23:59:59.999000'::TIMESTAMP + (x / 20) * 1_000L FROM long_sequence(2_500) "
                                + "UNION ALL "
                                + "SELECT (20_000 + x)::INT, (x % 7)::INT, '1970-01-05T00:00:00'::TIMESTAMP + (x / 10) * 1_000_000L FROM long_sequence(2_000)",
                        context
                );
                // Mix Parquet and native partitions across boundaries.
                engine.execute("ALTER TABLE bl CONVERT PARTITION TO PARQUET LIST '1970-01-01', '1970-01-02'", context);
                engine.execute("ALTER TABLE br CONVERT PARTITION TO PARQUET LIST '1970-01-01', '1970-01-03'", context);

                assertMatchesLegacyParallel(engine, compiler, context,
                        "SELECT count(), sum(bl.id), sum(br.id) FROM bl SPLICE JOIN br ON (k)");
                assertMatchesLegacyParallel(engine, compiler, context,
                        "SELECT bl.id, br.id, bl.ts, br.ts FROM bl SPLICE JOIN br ON (k) LIMIT 3_500");
                assertMatchesLegacy(engine, compiler, context,
                        "SELECT bl.id, br.id, bl.ts, br.ts FROM bl SPLICE JOIN br ON (k) LIMIT 300");

                // Pre-1970 timestamps via direct non-designated timestamp column on Parquet tables.
                engine.execute(
                        "CREATE TABLE pre_l AS ("
                                + "SELECT x::INT id, (x % 5)::INT k, "
                                + "timestamp_sequence('1970-01-01', 1_000_000L) ts, "
                                + "('1969-12-01T00:00:00'::TIMESTAMP + x * 1_000_000L) pre_ts FROM long_sequence(3_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute(
                        "CREATE TABLE pre_r AS ("
                                + "SELECT x::INT id, (x % 5)::INT k, "
                                + "timestamp_sequence('1970-01-01', 1_000_000L) ts, "
                                + "('1969-12-01T00:00:00.500000'::TIMESTAMP + x * 1_000_000L) pre_ts FROM long_sequence(3_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute("ALTER TABLE pre_l CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                engine.execute("ALTER TABLE pre_r CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                assertMatchesLegacyParallel(engine, compiler, context,
                        "SELECT count(), sum(l.id), sum(r.id) "
                                + "FROM (pre_l TIMESTAMP(pre_ts)) l "
                                + "SPLICE JOIN (pre_r TIMESTAMP(pre_ts)) r ON (k)");

                // 2) Single-row Parquet RGs across many days + empty days interspersed.
                engine.execute("CREATE TABLE sr_l (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
                engine.execute("CREATE TABLE sr_r (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
                engine.execute(
                        "INSERT INTO sr_l SELECT x::INT, (x % 3)::INT, ('2024-01-01'::TIMESTAMP + x * 2 * 86_400_000_000L) FROM long_sequence(20)",
                        context
                );
                engine.execute(
                        "INSERT INTO sr_r SELECT x::INT, (x % 3)::INT, ('2024-01-01'::TIMESTAMP + (x * 2 + 1) * 86_400_000_000L) FROM long_sequence(20)",
                        context
                );
                engine.execute("ALTER TABLE sr_l CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                engine.execute("ALTER TABLE sr_r CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                assertMatchesLegacy(engine, compiler, context,
                        "SELECT sr_l.id, sr_r.id, sr_l.ts, sr_r.ts FROM sr_l SPLICE JOIN sr_r ON (k)");

                // 3) Mixed TIMESTAMP x TIMESTAMP_NS (including far-future microsecond timestamps past year 2262 testing L5 clamping).
                engine.execute(
                        "CREATE TABLE mp_u AS ("
                                + "SELECT x::INT id, (x % 11)::INT k, "
                                + "timestamp_sequence('2024-01-01', 10_000_000L) ts "
                                + "FROM long_sequence(8_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute(
                        "INSERT INTO mp_u SELECT (10_000 + x)::INT, (x % 11)::INT, "
                                + "timestamp_sequence('2500-01-01', 10_000_000L) FROM long_sequence(1_500)",
                        context
                );
                engine.execute(
                        "CREATE TABLE mp_n AS ("
                                + "SELECT x::INT id, (x % 11)::INT k, "
                                + "timestamp_sequence('2024-01-01', 10_000_000L)::TIMESTAMP_NS ts "
                                + "FROM long_sequence(8_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute("ALTER TABLE mp_u CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                engine.execute("ALTER TABLE mp_n CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                assertMatchesLegacyParallel(engine, compiler, context,
                        "SELECT count(), sum(mp_u.id), sum(mp_n.id) FROM mp_u SPLICE JOIN mp_n ON (k)");
                assertMatchesLegacyParallel(engine, compiler, context,
                        "SELECT count(), sum(mp_n.id), sum(mp_u.id) FROM mp_n SPLICE JOIN mp_u ON (k)");

                // 4) Sparse Round 0 (<= FEW_KEYS) -> high-cardinality Rounds 1..N (M2) + all-NULL Round 0 -> non-NULL Round 1.
                engine.execute(
                        "CREATE TABLE sk_l AS ("
                                + "SELECT x::INT id, "
                                + "CASE WHEN x <= 4_000 THEN (x % 3)::INT ELSE (x % 3_000)::INT END k, "
                                + "('pl-' || x)::VARCHAR p, "
                                + "timestamp_sequence('2024-01-01', 5_000_000L) ts "
                                + "FROM long_sequence(32_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute(
                        "CREATE TABLE sk_r AS ("
                                + "SELECT x::INT id, "
                                + "CASE WHEN x <= 4_000 THEN (x % 3)::INT ELSE (x % 3_000)::INT END k, "
                                + "('pr-' || x)::VARCHAR p, "
                                + "timestamp_sequence('2024-01-01T00:00:02', 5_000_000L) ts "
                                + "FROM long_sequence(32_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute("ALTER TABLE sk_l CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                engine.execute("ALTER TABLE sk_r CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                assertMatchesLegacyParallel(engine, compiler, context,
                        "SELECT count(), sum(sk_l.id), sum(sk_r.id), count(sk_l.p), count(sk_r.p) FROM sk_l SPLICE JOIN sk_r ON (k)");

                engine.execute(
                        "CREATE TABLE nl_l AS ("
                                + "SELECT x::INT id, CASE WHEN x <= 6_000 THEN NULL::INT ELSE (x % 500)::INT END k, "
                                + "timestamp_sequence('2024-01-01', 5_000_000L) ts FROM long_sequence(20_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute(
                        "CREATE TABLE nl_r AS ("
                                + "SELECT x::INT id, CASE WHEN x <= 6_000 THEN NULL::INT ELSE (x % 500)::INT END k, "
                                + "timestamp_sequence('2024-01-01T00:00:02', 5_000_000L) ts FROM long_sequence(20_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute("ALTER TABLE nl_l CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                engine.execute("ALTER TABLE nl_r CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                assertMatchesLegacyParallel(engine, compiler, context,
                        "SELECT count(), sum(nl_l.id), sum(nl_r.id) FROM nl_l SPLICE JOIN nl_r ON (k)");

                // 5) Cancellation mid-execution on multi-range parallel Parquet SPLICE JOIN leaves zero leaks & factory reusable.
                final SqlExecutionCircuitBreaker prevBreaker = context.getCircuitBreaker();
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT sk_l.id, sk_r.id, sk_l.ts, sk_r.ts FROM sk_l SPLICE JOIN sk_r ON (k)", context
                ).getRecordCursorFactory()) {
                    ((SqlExecutionContextImpl) context).with(breaker);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        int seen = 0;
                        while (cursor.hasNext()) {
                            seen++;
                            if (seen == 500) {
                                breaker.cancel();
                            }
                        }
                    } catch (CairoException expected) {
                        TestUtils.assertContains(expected.getFlyweightMessage(), "cancelled");
                    } finally {
                        ((SqlExecutionContextImpl) context).with(prevBreaker);
                    }
                    // Factory must still succeed cleanly with multi-range execution after cancellation.
                    try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(64_000L, rows);
                        final long morsels = metrics.get(PlanAnalysis.Metric.MORSELS);
                        Assert.assertTrue("expected multi-range SPLICE after cancel, morsels=" + morsels,
                                morsels > 1);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }, configuration, LOG));
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000_000);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        }
    }

    /**
     * Test #8: Kept-object factory reuse across TRUNCATE, ALTER TABLE DROP PARTITION,
     * CONVERT PARTITION TO PARQUET / NATIVE, and OOM failure for both multi-range SPLICE JOIN and
     * WINDOW JOIN.
     */
    @Test
    public void testSpliceAndWindowJoinFactoryReuseAcrossDdlAndOom() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("time-w3-t8", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
        try {
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute(
                        "CREATE TABLE dl AS ("
                                + "SELECT x::INT id, ('k' || (x % 9))::SYMBOL k, ('v' || x)::VARCHAR t, "
                                + "timestamp_sequence('2024-01-01', 60_000_000L) ts FROM long_sequence(5_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute(
                        "CREATE TABLE dr AS ("
                                + "SELECT x::INT id, ('k' || (x % 9))::SYMBOL k, ('r' || x)::VARCHAR t, "
                                + "timestamp_sequence('2024-01-01T00:00:30', 60_000_000L) ts FROM long_sequence(5_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );

                final String spliceSql = "SELECT count(), sum(dl.id), sum(dr.id) FROM dl SPLICE JOIN dr ON (k)";
                final String windowSql = "SELECT dl.id, count(dr.id) c, sum(dr.id) s "
                        + "FROM dl WINDOW JOIN dr ON (k) "
                        + "RANGE BETWEEN 10 MINUTES PRECEDING AND 10 MINUTES FOLLOWING EXCLUDE PREVAILING";

                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory spliceFactory = compiler.compile(spliceSql, context).getRecordCursorFactory();
                     RecordCursorFactory windowFactory = compiler.compile(windowSql, context).getRecordCursorFactory()) {
                    // 1) Initial native run (multi-range SPLICE)
                    assertFactoryMatchesLegacy(engine, compiler, context, spliceFactory, spliceSql, true);
                    assertFactoryMatchesLegacy(engine, compiler, context, windowFactory, windowSql, false);

                    // 2) Convert to Parquet and reuse same compiled factories
                    engine.execute("ALTER TABLE dl CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                    engine.execute("ALTER TABLE dr CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                    assertFactoryMatchesLegacy(engine, compiler, context, spliceFactory, spliceSql, true);
                    assertFactoryMatchesLegacy(engine, compiler, context, windowFactory, windowSql, false);

                    // 3) Convert back to native and reuse
                    engine.execute("ALTER TABLE dl CONVERT PARTITION TO NATIVE WHERE ts >= 0", context);
                    engine.execute("ALTER TABLE dr CONVERT PARTITION TO NATIVE WHERE ts >= 0", context);
                    assertFactoryMatchesLegacy(engine, compiler, context, spliceFactory, spliceSql, true);
                    assertFactoryMatchesLegacy(engine, compiler, context, windowFactory, windowSql, false);

                    // 4) Drop a partition and reuse
                    engine.execute("ALTER TABLE dl DROP PARTITION LIST '2024-01-02'", context);
                    engine.execute("ALTER TABLE dr DROP PARTITION LIST '2024-01-03'", context);
                    assertFactoryMatchesLegacy(engine, compiler, context, spliceFactory, spliceSql, true);
                    assertFactoryMatchesLegacy(engine, compiler, context, windowFactory, windowSql, false);

                    // 5) Force an OOM failure under an impossibly tiny limit, then reuse after restoring limit
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024L);
                    try {
                        context.setQueryEngine(QueryEngine.BATCH);
                        Assert.assertThrows(CairoException.class, () -> drainFactory(spliceFactory, context));
                        Assert.assertThrows(CairoException.class, () -> drainFactory(windowFactory, context));
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                    assertFactoryMatchesLegacy(engine, compiler, context, spliceFactory, spliceSql, true);
                    assertFactoryMatchesLegacy(engine, compiler, context, windowFactory, windowSql, false);

                    // 6) Truncate, insert new rows with different symbols, and reuse
                    engine.execute("TRUNCATE TABLE dl", context);
                    engine.execute("TRUNCATE TABLE dr", context);
                    assertFactoryMatchesLegacy(engine, compiler, context, spliceFactory, spliceSql, false);
                    assertFactoryMatchesLegacy(engine, compiler, context, windowFactory, windowSql, false);

                    engine.execute(
                            "INSERT INTO dl SELECT x::INT, ('z' || (x % 5))::SYMBOL, 'new' || x, "
                                    + "timestamp_sequence('2024-02-01', 120_000_000L) FROM long_sequence(2_400)",
                            context
                    );
                    engine.execute(
                            "INSERT INTO dr SELECT x::INT, ('z' || (x % 5))::SYMBOL, 'new' || x, "
                                    + "timestamp_sequence('2024-02-01T00:01:00', 120_000_000L) FROM long_sequence(2_400)",
                            context
                    );
                    assertFactoryMatchesLegacy(engine, compiler, context, spliceFactory, spliceSql, true);
                    assertFactoryMatchesLegacy(engine, compiler, context, windowFactory, windowSql, false);
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }, configuration, LOG));
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000_000);
        }
    }

    /**
     * Test #9: Direct unit tests for SpliceInput.planWidth and SpliceInput.planRangeRows covering
     * all concurrency tiers, ordered/unordered caps, rowCount = 0, Parquet RG alignment, and M1
     * indivisible-Parquet-RG fallback.
     */
    @Test
    public void testSpliceInputPlanWidthAndRangeRows() {
        // planWidth across worker counts 1, 8, 9, 16, 32, 64, 128
        Assert.assertEquals(2, JoinTestHooks.planSpliceWidth(1, true));
        Assert.assertEquals(16, JoinTestHooks.planSpliceWidth(8, true));
        Assert.assertEquals(16, JoinTestHooks.planSpliceWidth(9, true));
        Assert.assertEquals(16, JoinTestHooks.planSpliceWidth(16, true));
        Assert.assertEquals(32, JoinTestHooks.planSpliceWidth(32, true));
        Assert.assertEquals(32, JoinTestHooks.planSpliceWidth(64, true));
        Assert.assertEquals(32, JoinTestHooks.planSpliceWidth(128, true));

        Assert.assertEquals(2, JoinTestHooks.planSpliceWidth(1, false));
        Assert.assertEquals(16, JoinTestHooks.planSpliceWidth(8, false));
        Assert.assertEquals(18, JoinTestHooks.planSpliceWidth(9, false));
        Assert.assertEquals(32, JoinTestHooks.planSpliceWidth(16, false));
        Assert.assertEquals(64, JoinTestHooks.planSpliceWidth(32, false));
        Assert.assertEquals(64, JoinTestHooks.planSpliceWidth(64, false));
        Assert.assertEquals(64, JoinTestHooks.planSpliceWidth(128, false));

        // rowCount = 0 returns positive floor without throwing
        final long zeroRows = JoinTestHooks.planSpliceRangeRows(
                0, 100_000, 8, 32, 0, 0, true, false, false, 0, false
        );
        Assert.assertTrue(zeroRows > 0);

        // hasCopiedTexts under memory limit forces single range (0)
        Assert.assertEquals(0, JoinTestHooks.planSpliceRangeRows(
                1_000_000, 100_000, 8, 64, 0, 0, false, false, true, 64L << 20, true
        ));

        // Very tight memory limit (< MIN_LIMITED_RANGE_ROWS) forces single range (0)
        Assert.assertEquals(0, JoinTestHooks.planSpliceRangeRows(
                1_000_000, 100_000, 8, 64, 0, 0, false, false, true, 1L << 20, false
        ));

        // M1: limitedRows >= MIN_LIMITED_RANGE_ROWS (8,192) but < maxParquetFrameRows (100_000) -> single range (0)
        Assert.assertEquals(0, JoinTestHooks.planSpliceRangeRows(
                1_000_000, 100_000, 8, 40, 100_000, 100_000, false, false, true, 32L << 20, false
        ));
        // Native (maxParquetFrameRows = 0) with the same limit stays parallel (>= 8,192)
        Assert.assertTrue(JoinTestHooks.planSpliceRangeRows(
                1_000_000, 100_000, 8, 40, 0, 0, false, false, true, 32L << 20, false
        ) >= 8_192);
        // Parquet with generous limit (limitedRows >= maxParquetFrameRows) stays parallel
        Assert.assertTrue(JoinTestHooks.planSpliceRangeRows(
                10_000_000, 100_000, 8, 40, 50_000, 50_000, false, false, true, 512L << 20, false
        ) >= 50_000);

        // Parquet RG alignment snaps range rows up to parquetRowGroupRows when within [MIN_RANGE_ROWS, ceiling]
        final long aligned = JoinTestHooks.planSpliceRangeRows(
                1_000_000, 100_000, 8, 32, 80_000, 80_000, false, false, false, 0, false
        );
        Assert.assertEquals(80_000, aligned);

        // Ordered unlimited caps live bytes (256 MiB) for wide rows when !isFixed; isFixed ignores orderedCap
        final long orderedWide = JoinTestHooks.planSpliceRangeRows(
                50_000_000, 100_000, 32, 2_048, 0, 0, true, false, false, 0, false
        );
        final long fixedWide = JoinTestHooks.planSpliceRangeRows(
                50_000_000, 100_000, 32, 2_048, 0, 0, true, true, false, 0, false
        );
        Assert.assertTrue("expected orderedWide (" + orderedWide + ") < fixedWide (" + fixedWide + ")", orderedWide < fixedWide);
    }

    /**
     * Test #10: 1-worker unkeyed unfiltered TableAsofDriver fast path covering NULL timestamps,
     * exact matches, tolerance, LT vs ASOF, empty right table, out-of-range left timestamps, and
     * > 512 row multi-batch scans.
     */
    @Test
    public void testAsofAndLtJoinUnkeyedUnfilteredSingleWorker() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("time-w3-t10", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            // Leading NULL timestamps (ascending timestamp order), before-range, exact/between, and after-range rows.
            engine.execute("CREATE TABLE al (id INT, ts TIMESTAMP)", context);
            engine.execute(
                    "INSERT INTO al SELECT x::INT, "
                            + "CASE WHEN x <= 20 THEN NULL::TIMESTAMP "
                            + "WHEN x <= 120 THEN ('2023-12-31T00:00:00'::TIMESTAMP + x * 1_000_000L) "
                            + "WHEN x <= 1_300 THEN ('2024-01-01T00:00:00'::TIMESTAMP + (x - 120) * 5_000_000L) "
                            + "ELSE ('2024-01-02T00:00:00'::TIMESTAMP + (x - 1_300) * 10_000_000L) END "
                            + "FROM long_sequence(1_600)",
                    context
            );
            engine.execute("CREATE TABLE ar (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", context);

            final String[] queries = {
                    "SELECT al.id, ar.v, al.ts FROM (al TIMESTAMP(ts)) ASOF JOIN ar",
                    "SELECT al.id, ar.v, al.ts FROM (al TIMESTAMP(ts)) LT JOIN ar",
                    "SELECT al.id, ar.v, al.ts FROM (al TIMESTAMP(ts)) ASOF JOIN ar TOLERANCE 10s",
                    "SELECT al.id, ar.v, al.ts FROM (al TIMESTAMP(ts)) LT JOIN ar TOLERANCE 10s",
            };
            // Empty right table
            for (String sql : queries) {
                assertMatchesLegacy(engine, compiler, context, sql);
            }
            // Populated right table with exact matches, between-row timestamps, and tolerance misses
            engine.execute(
                    "INSERT INTO ar SELECT x::INT, timestamp_sequence('2024-01-01T00:00:00', 10_000_000L) FROM long_sequence(650)",
                    context
            );
            for (String sql : queries) {
                assertMatchesLegacy(engine, compiler, context, sql);
            }
        }, configuration, LOG));
    }

    /**
     * Test #11 (M5 + DriverSegment): Verifies ExecutionMemory.end() keeps and renews all objects at or
     * below MAX_IDLE_BYTES and destroys all above budget, and that a synchronous failure in
     * DriverSegment.openDrivers on driver i releases driver i cleanly without leaking FrameTable holds
     * or memory.
     */
    @Test
    public void testExecutionMemoryPhase3OrderAndDriverSegmentOpenFailure() throws Exception {
        // Part A: ExecutionMemory.end() keeps and renews all objects at/below MAX_IDLE_BYTES, and destroys all above.
        assertMemoryLeak(() -> {
            final int[] sequence = new int[4];
            final int[] renewCount = new int[1];
            final int[] destroyCount = new int[1];
            final ExecutionMemory memory = new ExecutionMemory(null);
            long extra = 0;
            try {
                memory.setNext();
                memory.begin(null);
                final long smallBlock = 4096;
                final long[] addr1 = new long[]{memory.calloc(smallBlock)};
                final long[] addr2 = new long[]{memory.calloc(smallBlock)};
                final ExecutionMemory.Kept first = new ExecutionMemory.Kept() {
                    @Override
                    public void destroy() {
                        destroyCount[0]++;
                        if (addr1[0] != 0) {
                            addr1[0] = memory.free(addr1[0], smallBlock);
                            memory.remove(this);
                        }
                    }

                    @Override
                    public void renew() {
                        sequence[renewCount[0]++] = 1;
                    }
                };
                final ExecutionMemory.Kept second = new ExecutionMemory.Kept() {
                    @Override
                    public void destroy() {
                        destroyCount[0]++;
                        if (addr2[0] != 0) {
                            addr2[0] = memory.free(addr2[0], smallBlock);
                            memory.remove(this);
                        }
                    }

                    @Override
                    public int getMemoryTag() {
                        return MemoryTag.NATIVE_JOIN_MAP;
                    }

                    @Override
                    public void renew() {
                        sequence[renewCount[0]++] = 2;
                    }
                };
                memory.add(first);
                memory.add(second);
                Assert.assertNull(memory.end(false, null));
                Assert.assertEquals(2, renewCount[0]);
                Assert.assertEquals(2, sequence[0]);
                Assert.assertEquals(1, sequence[1]);
                Assert.assertEquals(0, destroyCount[0]);

                // Exceeding MAX_IDLE_BYTES renews once, sees excess remains, and destroys all kept objects cleanly.
                memory.begin(null);
                extra = memory.calloc(ExecutionMemory.MAX_IDLE_BYTES);
                Assert.assertNull(memory.end(false, null));
                Assert.assertEquals(4, renewCount[0]);
                Assert.assertEquals(2, destroyCount[0]);
                Assert.assertEquals(0L, addr1[0] | addr2[0]);

                memory.begin(null);
                extra = memory.free(extra, ExecutionMemory.MAX_IDLE_BYTES);
                Assert.assertNull(memory.end(false, null));
            } finally {
                if (extra != 0) {
                    memory.begin(null);
                    memory.free(extra, ExecutionMemory.MAX_IDLE_BYTES);
                    memory.end(true, null);
                }
                memory.close();
            }
        });

        // Part B: Synchronous failure during DriverSegment.openDrivers on driver 1 releases driver 1 cleanly.
        final TestWorkerPool pool = new TestWorkerPool("time-w3-t11", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            final DriverOpenFaultFactory fault = new DriverOpenFaultFactory();
            final var factories = engine.getFunctionFactoryCache().getFactories();
            factories.put("driver_open_fault", new ObjList<>(new FunctionFactoryDescriptor(fault)));
            try {
                engine.execute(
                        "CREATE TABLE fl AS (SELECT x::INT id, ('k' || (x % 5))::SYMBOL k, "
                                + "timestamp_sequence('2024-01-01', 1_000_000L) ts FROM long_sequence(20_000)) "
                                + "TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute(
                        "CREATE TABLE fr AS (SELECT x::INT v, ('k' || (x % 5))::SYMBOL k, "
                                + "timestamp_sequence('2024-01-01', 1_000_000L) ts FROM long_sequence(20_000)) "
                                + "TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                final String sql = "SELECT fl.id, fr.v, driver_open_fault() f FROM fl ASOF JOIN fr ON (k)";
                final String expected = printSql(engine, compiler, context, sql, QueryEngine.LEGACY);

                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // Fail synchronously on driver 1's beginOpen (init call #2) after driver 1 opened its FrameTable hold.
                    fault.failOnCall.set(2);
                    fault.calls.set(0);
                    final IllegalStateException ex = Assert.assertThrows(IllegalStateException.class, () -> {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            while (cursor.hasNext()) {
                                cursor.getRecord().getInt(0);
                            }
                        }
                    });
                    Assert.assertEquals("driver open fault", ex.getMessage());
                    Assert.assertEquals("all FrameTable readers must be released after partial open failure",
                            0, engine.getBusyReaderCount());

                    // Subsequent execution of the same compiled factory succeeds cleanly.
                    fault.failOnCall.set(0);
                    TestUtils.assertEquals(expected, printFactory(factory, context));
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            } finally {
                factories.remove("driver_open_fault");
            }
        }, configuration, LOG));
    }

    @Test
    public void testMixedPrecisionExtremeTimestampsAndNullTimeJoins() throws Exception {
        assertMemoryLeak(() -> {
            // Left TIMESTAMP (micros) spanning pre-1677, epoch, year 2603 (> 2262 nano max), and NULL.
            execute("CREATE TABLE ml (id INT, ts TIMESTAMP)");
            execute("""
                    INSERT INTO ml VALUES
                    (1, NULL),
                    (2, '1600-01-01T00:00:00.000000Z'),
                    (3, '1970-01-01T00:00:00.000000Z'),
                    (4, '2603-01-01T00:00:00.000000Z')
                    """);
            // Right TIMESTAMP_NS containing epoch and Long.MAX_VALUE nanos (2262-04-11T23:47:16.854775807Z).
            // Non-partitioned table allows Long.MAX_VALUE::TIMESTAMP_NS (designated partitions cap at 2261-12-31).
            execute("CREATE TABLE rn (v INT, ts TIMESTAMP_NS)");
            execute("""
                    INSERT INTO rn VALUES
                    (10, '1970-01-01T00:00:00.000000000Z'),
                    (20, 9223372036854775807::TIMESTAMP_NS)
                    """);

            final String mlOrdered = "((SELECT id, ts FROM ml ORDER BY ts) TIMESTAMP(ts))";
            final String rnOrdered = "((SELECT v, ts FROM rn ORDER BY ts) TIMESTAMP(ts))";

            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // ASOF without tolerance: year 2603 matches Long.MAX_VALUE ns; pre-1677 and NULL do not match.
                assertQuery("SELECT l.id, r.v FROM " + mlOrdered + " l ASOF JOIN " + rnOrdered + " r ORDER BY l.id")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                id\tv
                                1\tnull
                                2\tnull
                                3\t10
                                4\t20
                                """);

                // LT without tolerance: year 2603 is strictly after Long.MAX_VALUE ns and must still match row 20.
                assertQuery("SELECT l.id, r.v FROM " + mlOrdered + " l LT JOIN " + rnOrdered + " r ORDER BY l.id")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                id\tv
                                1\tnull
                                2\tnull
                                3\tnull
                                4\t20
                                """);

                // ASOF with 1s tolerance: year 2603 is ~341 years after 2262 and must NOT match row 20.
                assertQuery("SELECT l.id, r.v FROM " + mlOrdered + " l ASOF JOIN " + rnOrdered + " r TOLERANCE 1s ORDER BY l.id")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                id\tv
                                1\tnull
                                2\tnull
                                3\t10
                                4\tnull
                                """);

                // WINDOW JOIN: year 2603 has 0 rows inside [2603-1s, 2603+1s] (EXCLUDE PREVAILING) and 1 prevailing row (INCLUDE PREVAILING);
                // NULL left timestamp has 0 rows in both modes.
                assertQuery("SELECT l.id, count(r.v) c FROM " + mlOrdered + " l WINDOW JOIN " + rnOrdered + " r "
                        + "RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND FOLLOWING EXCLUDE PREVAILING ORDER BY l.id")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                id\tc
                                1\t0
                                2\t0
                                3\t1
                                4\t0
                                """);

                assertQuery("SELECT l.id, count(r.v) c, last(r.v) lv FROM " + mlOrdered + " l WINDOW JOIN " + rnOrdered + " r "
                        + "RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND FOLLOWING INCLUDE PREVAILING ORDER BY l.id")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                id\tc\tlv
                                1\t0\tnull
                                2\t0\tnull
                                3\t1\t10
                                4\t1\t20
                                """);

                // HORIZON JOIN with NULL left timestamp must not throw overflow and must leave horizon/right NULL.
                assertQuery("SELECT l.id, h.offset, h.timestamp, last(r.v) lv FROM " + mlOrdered + " l HORIZON JOIN " + rnOrdered + " r "
                        + "RANGE FROM -1s TO 1s STEP 1s AS h GROUP BY l.id, h.offset, h.timestamp ORDER BY l.id, h.offset")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                id\toffset\ttimestamp\tlv
                                1\t-1000000\t\tnull
                                1\t0\t\tnull
                                1\t1000000\t\tnull
                                2\t-1000000\t1599-12-31T23:59:59.000000Z\tnull
                                2\t0\t1600-01-01T00:00:00.000000Z\tnull
                                2\t1000000\t1600-01-01T00:00:01.000000Z\tnull
                                3\t-1000000\t1969-12-31T23:59:59.000000Z\tnull
                                3\t0\t1970-01-01T00:00:00.000000Z\t10
                                3\t1000000\t1970-01-01T00:00:01.000000Z\t10
                                4\t-1000000\t2602-12-31T23:59:59.000000Z\t20
                                4\t0\t2603-01-01T00:00:00.000000Z\t20
                                4\t1000000\t2603-01-01T00:00:01.000000Z\t20
                                """);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    private static void assertFactoryMatchesLegacy(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            RecordCursorFactory batchFactory,
            String sql,
            boolean expectParallel
    ) throws SqlException {
        final String expected = printSql(engine, compiler, context, sql, QueryEngine.LEGACY);
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            final PlanAnalysis evidence = PlanAnalysis.forMetrics();
            TestUtils.assertEquals(expected, printFactory(batchFactory, context, evidence));
            if (expectParallel) {
                final long morsels = evidence.getMetric(PlanAnalysis.Metric.MORSELS);
                Assert.assertTrue("expected multi-range execution (morsels > 1) for: " + sql
                        + ", got morsels=" + morsels, morsels > 1);
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertMatchesLegacy(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws SqlException {
        final String expected = printSql(engine, compiler, context, sql, QueryEngine.LEGACY);
        final String actual = printSql(engine, compiler, context, sql, QueryEngine.BATCH);
        TestUtils.assertEquals(sql, expected, actual);
    }

    private static void assertMatchesLegacyParallel(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws SqlException {
        final String expected = printSql(engine, compiler, context, sql, QueryEngine.LEGACY);
        final PlanAnalysis evidence = PlanAnalysis.forMetrics();
        final String actual = printSqlWithEvidence(engine, compiler, context, sql, QueryEngine.BATCH, evidence);
        TestUtils.assertEquals(sql, expected, actual);
        final long morsels = evidence.getMetric(PlanAnalysis.Metric.MORSELS);
        Assert.assertTrue("expected multi-range parallel execution (morsels > 1) for: " + sql
                + ", got morsels=" + morsels, morsels > 1);
    }

    private static void drainFactory(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(context)) {
            while (cursor.hasNext()) {
                cursor.getRecord().getLong(0);
            }
        }
    }

    private static void markPartitionHasDelta(CairoEngine engine, String table) {
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        try (TableWriter writer = TestUtils.newOffPoolWriter(engine.getConfiguration(), engine.verifyTableName(table), engine)) {
            final long ts = writer.getTxWriter().getPartitionTimestampByIndex(0);
            writer.getTxWriter().setPartitionDeltaActiveByTimestamp(ts);
            writer.getTxWriter().setPartitionHasDelta(0, true);
            writer.bumpPartitionTableVersion();
        }
    }

    @Test
    public void testMixedPrecisionToleranceIntraBatchAndBoundariesMatchesLegacy() throws Exception {
        for (int workers : new int[]{1, 4}) {
            final TestWorkerPool pool = new TestWorkerPool("time-mix-tol", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                // Right microsecond designated-timestamp table (1970-01-01+).
                engine.execute(
                        """
                                CREATE TABLE r_us (
                                    id LONG,
                                    k INT,
                                    flag INT,
                                    ts TIMESTAMP
                                ) TIMESTAMP(ts) PARTITION BY DAY""",
                        context
                );
                engine.execute(
                        """
                                INSERT INTO r_us VALUES
                                    (3, 7, 1, '1970-01-01T00:00:00.000790Z'),
                                    (4, 7, 1, '1970-01-01T00:00:00.000791Z'),
                                    (5, 7, 0, '1970-01-01T00:00:00.000792Z'),
                                    (6, 7, 1, '1970-01-01T00:00:00.001000Z')""",
                        context
                );
                // Non-designated right table allowing negative pre-1970 timestamps too.
                engine.execute(
                        """
                                CREATE TABLE r_us_pre1970 (
                                    id LONG,
                                    k INT,
                                    ts TIMESTAMP
                                )""",
                        context
                );
                engine.execute(
                        """
                                INSERT INTO r_us_pre1970 VALUES
                                    (1, 7, '1969-12-31T23:59:59.999208Z'),
                                    (2, 7, '1969-12-31T23:59:59.999209Z'),
                                    (3, 7, '1970-01-01T00:00:00.000790Z'),
                                    (4, 7, '1970-01-01T00:00:00.000791Z')""",
                        context
                );
                // Left nanosecond table with equal-microsecond `through` ties and inverted `after`
                // bounds in a single batch (791_000_008 ns before 791_000_005 ns under 7ns tolerance),
                // plus unsorted/descending timestamps and negative pre-1970 timestamps.
                engine.execute(
                        """
                                CREATE TABLE l_ns_unsorted (
                                    id LONG,
                                    k INT,
                                    ts TIMESTAMP_NS
                                )""",
                        context
                );
                engine.execute(
                        """
                                INSERT INTO l_ns_unsorted VALUES
                                    (10, 7, '1970-01-01T00:00:00.000791008Z'),
                                    (11, 7, '1970-01-01T00:00:00.000791005Z'),
                                    (12, 7, '1970-01-01T00:00:00.000791009Z'),
                                    (13, 7, '1970-01-01T00:00:00.000791001Z'),
                                    (14, 7, '1969-12-31T23:59:59.999209008Z'),
                                    (15, 7, '1969-12-31T23:59:59.999209005Z'),
                                    (16, 7, '1970-01-01T00:00:00.001000000Z'),
                                    (17, 7, '1970-01-01T00:00:00.000790000Z')""",
                        context
                );
                engine.execute(
                        """
                                CREATE TABLE l_ns_ord AS (
                                    SELECT * FROM l_ns_unsorted WHERE ts >= '1970-01-01' ORDER BY ts
                                ) TIMESTAMP(ts) PARTITION BY DAY""",
                        context
                );
                // Right nanosecond table + left microsecond table (MICRO x NANO).
                engine.execute(
                        """
                                CREATE TABLE r_ns (
                                    id LONG,
                                    k INT,
                                    ts TIMESTAMP_NS
                                ) TIMESTAMP(ts) PARTITION BY DAY""",
                        context
                );
                engine.execute(
                        """
                                INSERT INTO r_ns VALUES
                                    (2, 7, '1970-01-01T00:00:00.000100000Z'),
                                    (3, 7, '1970-01-01T00:00:00.000100500Z'),
                                    (4, 7, '1970-01-01T00:00:00.000102000Z')""",
                        context
                );
                engine.execute(
                        """
                                CREATE TABLE l_us_unsorted (
                                    id LONG,
                                    k INT,
                                    ts TIMESTAMP
                                )""",
                        context
                );
                engine.execute(
                        """
                                INSERT INTO l_us_unsorted VALUES
                                    (1, 7, '1970-01-01T00:00:00.000102Z'),
                                    (2, 7, '1970-01-01T00:00:00.000100Z'),
                                    (3, 7, '1970-01-01T00:00:00.000101Z'),
                                    (4, 7, '1969-12-31T23:59:59.999999Z')""",
                        context
                );

                // Exact intra-batch repro of High #1: `l_ns_unsorted` has equal-microsecond `through`
                // with inverted `after` (791_000_008 ns before 791_000_005 ns under TOLERANCE 7n) in a
                // single batch. Compare against the sorted-input LEGACY oracle AND explicit expected rows
                // (10: 8ns diff -> null, 11: 5ns diff -> 4, 12: 9ns diff -> null, 13: 1ns diff -> 4).
                final String exactIntraBatchLt = "id\trid\n"
                        + "10\tnull\n"
                        + "11\t4\n"
                        + "12\tnull\n"
                        + "13\t4\n"
                        + "14\tnull\n"
                        + "15\tnull\n"
                        + "16\tnull\n"
                        + "17\tnull\n";
                for (String sql : new String[]{
                        "SELECT l.id, r.id rid FROM (l_ns_unsorted TIMESTAMP(ts)) l LT JOIN (r_us WHERE flag = 1) r TOLERANCE 7n ORDER BY l.id",
                        "SELECT l.id, r.id rid FROM (l_ns_unsorted TIMESTAMP(ts)) l LT JOIN r_us r ON (k) TOLERANCE 7n ORDER BY l.id",
                }) {
                    final String actual = printSql(engine, compiler, context, sql, QueryEngine.BATCH);
                    TestUtils.assertEquals("workers=" + workers + " " + sql, exactIntraBatchLt, actual);
                }

                // [batchSql, legacyOracleSql] pairs covering sorted and unsorted inputs, ASOF and LT,
                // NANO x MICRO and MICRO x NANO, tolerance = 0, large tolerance, and pre-1970 timestamps.
                final String[][] sqlPairs = {
                        {
                                "SELECT l.id, r.id rid FROM l_ns_ord l LT JOIN (r_us WHERE flag = 1) r TOLERANCE 7n ORDER BY l.id",
                                "SELECT l.id, r.id rid FROM l_ns_ord l LT JOIN (r_us WHERE flag = 1) r TOLERANCE 7n ORDER BY l.id"
                        },
                        {
                                "SELECT l.id, r.id rid FROM l_ns_ord l LT JOIN r_us r ON (k) TOLERANCE 7n ORDER BY l.id",
                                "SELECT l.id, r.id rid FROM l_ns_ord l LT JOIN r_us r ON (k) TOLERANCE 7n ORDER BY l.id"
                        },
                        {
                                "SELECT l.id, r.id rid FROM (l_ns_unsorted TIMESTAMP(ts)) l ASOF JOIN (r_us WHERE flag = 1) r TOLERANCE 7n ORDER BY l.id",
                                "SELECT l.id, r.id rid FROM ((SELECT * FROM l_ns_unsorted ORDER BY ts) TIMESTAMP(ts)) l ASOF JOIN (r_us WHERE flag = 1) r TOLERANCE 7n ORDER BY l.id"
                        },
                        {
                                "SELECT l.id, r.id rid FROM (l_ns_unsorted TIMESTAMP(ts)) l ASOF JOIN r_us r ON (k) TOLERANCE 7n ORDER BY l.id",
                                "SELECT l.id, r.id rid FROM ((SELECT * FROM l_ns_unsorted ORDER BY ts) TIMESTAMP(ts)) l ASOF JOIN r_us r ON (k) TOLERANCE 7n ORDER BY l.id"
                        },
                        {
                                "SELECT l.id, r.id rid FROM l_ns_ord l ASOF JOIN r_us r ON (k) TOLERANCE 1n ORDER BY l.id",
                                "SELECT l.id, r.id rid FROM l_ns_ord l ASOF JOIN r_us r ON (k) TOLERANCE 1n ORDER BY l.id"
                        },
                        {
                                "SELECT l.id, r.id rid FROM (l_ns_unsorted TIMESTAMP(ts)) l ASOF JOIN r_us r ON (k) TOLERANCE 36500d ORDER BY l.id",
                                "SELECT l.id, r.id rid FROM ((SELECT * FROM l_ns_unsorted ORDER BY ts) TIMESTAMP(ts)) l ASOF JOIN r_us r ON (k) TOLERANCE 36500d ORDER BY l.id"
                        },
                        // Pre-1970 negative timestamps across NANO x MICRO with inverted `after` ties.
                        {
                                "SELECT l.id, r.id rid FROM (l_ns_unsorted TIMESTAMP(ts)) l ASOF JOIN (r_us_pre1970 TIMESTAMP(ts)) r ON (k) TOLERANCE 7n ORDER BY l.id",
                                "SELECT l.id, r.id rid FROM ((SELECT * FROM l_ns_unsorted ORDER BY ts) TIMESTAMP(ts)) l ASOF JOIN ((SELECT * FROM r_us_pre1970 ORDER BY ts) TIMESTAMP(ts)) r ON (k) TOLERANCE 7n ORDER BY l.id"
                        },
                        {
                                "SELECT l.id, r.id rid FROM (l_ns_unsorted TIMESTAMP(ts)) l LT JOIN (r_us_pre1970 TIMESTAMP(ts)) r ON (k) TOLERANCE 7n ORDER BY l.id",
                                "SELECT l.id, r.id rid FROM ((SELECT * FROM l_ns_unsorted ORDER BY ts) TIMESTAMP(ts)) l LT JOIN ((SELECT * FROM r_us_pre1970 ORDER BY ts) TIMESTAMP(ts)) r ON (k) TOLERANCE 7n ORDER BY l.id"
                        },
                        // MICRO x NANO ASOF & LT with small tolerances.
                        {
                                "SELECT l.id, r.id rid FROM (l_us_unsorted TIMESTAMP(ts)) l ASOF JOIN r_ns r ON (k) TOLERANCE 2U ORDER BY l.id",
                                "SELECT l.id, r.id rid FROM ((SELECT * FROM l_us_unsorted ORDER BY ts) TIMESTAMP(ts)) l ASOF JOIN r_ns r ON (k) TOLERANCE 2U ORDER BY l.id"
                        },
                        {
                                "SELECT l.id, r.id rid FROM (l_us_unsorted TIMESTAMP(ts)) l LT JOIN r_ns r ON (k) TOLERANCE 2U ORDER BY l.id",
                                "SELECT l.id, r.id rid FROM ((SELECT * FROM l_us_unsorted ORDER BY ts) TIMESTAMP(ts)) l LT JOIN r_ns r ON (k) TOLERANCE 2U ORDER BY l.id"
                        },
                        {
                                "SELECT l.id, r.id rid FROM (l_us_unsorted TIMESTAMP(ts)) l ASOF JOIN r_ns r ON (k) TOLERANCE 1n ORDER BY l.id",
                                "SELECT l.id, r.id rid FROM ((SELECT * FROM l_us_unsorted ORDER BY ts) TIMESTAMP(ts)) l ASOF JOIN r_ns r ON (k) TOLERANCE 1n ORDER BY l.id"
                        },
                };
                for (String[] pair : sqlPairs) {
                    final String expected = printSql(engine, compiler, context, pair[1], QueryEngine.LEGACY);
                    final String actual = printSql(engine, compiler, context, pair[0], QueryEngine.BATCH);
                    TestUtils.assertEquals("workers=" + workers + " " + pair[0], expected, actual);
                }
                engine.execute("DROP TABLE r_us", context);
                engine.execute("DROP TABLE r_us_pre1970", context);
                engine.execute("DROP TABLE l_ns_unsorted", context);
                engine.execute("DROP TABLE l_ns_ord", context);
                engine.execute("DROP TABLE r_ns", context);
                engine.execute("DROP TABLE l_us_unsorted", context);
            }, configuration, LOG));
        }
    }

    @Test
    public void testWindowJoinSymbolAggregateAcrossEmptyAndNonEmptySlicesMatchesLegacy() throws Exception {
        for (int workers : new int[]{1, 4}) {
            final TestWorkerPool pool = new TestWorkerPool("time-win-sym", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 64);
            try {
                assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
                    // Left table spans wide time gaps so many window slices are empty and others non-empty.
                    engine.execute(
                            """
                                    CREATE TABLE wl_sym_ord AS (
                                        SELECT x id, (x % 4)::INT k,
                                            (CASE WHEN x % 3 = 0 THEN x * 60_000_000 ELSE x * 1_000_000 END)::TIMESTAMP ts
                                        FROM long_sequence(300)
                                        ORDER BY ts
                                    ) TIMESTAMP(ts) PARTITION BY HOUR""",
                            context
                    );
                    // Right table has SYMBOL column with sparse timestamps and filtered gaps across frames.
                    engine.execute(
                            """
                                    CREATE TABLE wr_sym AS (
                                        SELECT x id, (x % 4)::INT k,
                                            CASE WHEN x % 7 = 0 THEN NULL ELSE ('sym_' || (x % 19))::SYMBOL END sym,
                                            (x % 5)::INT flag,
                                            (x * 1_500_000)::TIMESTAMP ts
                                        FROM long_sequence(400)
                                    ) TIMESTAMP(ts) PARTITION BY HOUR""",
                            context
                    );
                    engine.execute(
                            """
                                    CREATE TABLE wr_sym_f1 AS (
                                        SELECT * FROM wr_sym WHERE flag = 1
                                    ) TIMESTAMP(ts) PARTITION BY HOUR""",
                            context
                    );

                    final String[][] sqlPairs = {
                            {
                                    "SELECT l.id, first(r.sym) fs, last(r.sym) ls, count_distinct(r.sym) ds "
                                            + "FROM wl_sym_ord l WINDOW JOIN wr_sym r ON (k) "
                                            + "RANGE BETWEEN 2 SECONDS PRECEDING AND 2 SECONDS FOLLOWING INCLUDE PREVAILING",
                                    "SELECT l.id, first(r.sym) fs, last(r.sym) ls, count_distinct(r.sym) ds "
                                            + "FROM wl_sym_ord l WINDOW JOIN wr_sym r ON (k) "
                                            + "RANGE BETWEEN 2 SECONDS PRECEDING AND 2 SECONDS FOLLOWING INCLUDE PREVAILING"
                            },
                            {
                                    "SELECT l.id, first(r.sym) fs, last(r.sym) ls, count_distinct(r.sym) ds "
                                            + "FROM wl_sym_ord l WINDOW JOIN wr_sym r ON (k) "
                                            + "RANGE BETWEEN 2 SECONDS PRECEDING AND 2 SECONDS FOLLOWING EXCLUDE PREVAILING",
                                    "SELECT l.id, first(r.sym) fs, last(r.sym) ls, count_distinct(r.sym) ds "
                                            + "FROM wl_sym_ord l WINDOW JOIN wr_sym r ON (k) "
                                            + "RANGE BETWEEN 2 SECONDS PRECEDING AND 2 SECONDS FOLLOWING EXCLUDE PREVAILING"
                            },
                            {
                                    "SELECT l.id, first(r.sym) fs, last(r.sym) ls, count_distinct(r.sym) ds "
                                            + "FROM wl_sym_ord l WINDOW JOIN (SELECT * FROM wr_sym WHERE flag = 1) r ON (k) "
                                            + "RANGE BETWEEN 10 SECONDS PRECEDING AND 10 SECONDS FOLLOWING EXCLUDE PREVAILING",
                                    "SELECT l.id, first(r.sym) fs, last(r.sym) ls, count_distinct(r.sym) ds "
                                            + "FROM wl_sym_ord l WINDOW JOIN wr_sym_f1 r ON (k) "
                                            + "RANGE BETWEEN 10 SECONDS PRECEDING AND 10 SECONDS FOLLOWING EXCLUDE PREVAILING"
                            },
                            {
                                    "SELECT l.id, first(r.sym) fs, last(r.sym) ls "
                                            + "FROM wl_sym_ord l WINDOW JOIN wr_sym r "
                                            + "RANGE BETWEEN 500 MILLISECONDS PRECEDING AND 500 MILLISECONDS FOLLOWING EXCLUDE PREVAILING",
                                    "SELECT l.id, first(r.sym) fs, last(r.sym) ls "
                                            + "FROM wl_sym_ord l WINDOW JOIN wr_sym r "
                                            + "RANGE BETWEEN 500 MILLISECONDS PRECEDING AND 500 MILLISECONDS FOLLOWING EXCLUDE PREVAILING"
                            },
                    };
                    for (String[] pair : sqlPairs) {
                        final String expected = printSql(engine, compiler, context, pair[1], QueryEngine.LEGACY);
                        final String actual = printSql(engine, compiler, context, pair[0], QueryEngine.BATCH);
                        TestUtils.assertEquals("workers=" + workers + " " + pair[0], expected, actual);
                    }
                    engine.execute("DROP TABLE wl_sym_ord", context);
                    engine.execute("DROP TABLE wr_sym", context);
                    engine.execute("DROP TABLE wr_sym_f1", context);
                }, configuration, LOG));
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000_000);
            }
        }
    }

    private static String printFactory(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        return printFactory(factory, context, null);
    }

    private static String printFactory(
            RecordCursorFactory factory,
            SqlExecutionContext context,
            PlanAnalysis evidence
    ) throws SqlException {
        final StringSink sink = new StringSink();
        try (
                BatchMetrics ignored = evidence != null ? BatchMetrics.open(evidence) : null;
                RecordCursor cursor = factory.getCursor(context)
        ) {
            println(factory.getMetadata(), cursor, sink);
        }
        return sink.toString();
    }

    private static String printSql(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            QueryEngine mode
    ) throws SqlException {
        return printSqlWithEvidence(engine, compiler, context, sql, mode, null);
    }

    private static String printSqlWithEvidence(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            QueryEngine mode,
            PlanAnalysis evidence
    ) throws SqlException {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(mode);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return printFactory(factory, context, evidence);
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static String printSql(
            CairoEngine engine,
            SqlExecutionContext context,
            String sql,
            QueryEngine mode
    ) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            return printSql(engine, compiler, context, sql, mode);
        }
    }

    private static final class DriverOpenFaultFactory implements RecordFreeFunctionFactory {
        final AtomicInteger calls = new AtomicInteger();
        final AtomicInteger failOnCall = new AtomicInteger();

        @Override
        public Constness getConstness() {
            return Constness.ROW;
        }

        @Override
        public int getResultType(IntList argTypes) {
            return ColumnType.BOOLEAN;
        }

        @Override
        public String getSignature() {
            return "driver_open_fault()";
        }

        @Override
        public Function newInstance(
                int position,
                ObjList<Function> args,
                IntList argPositions,
                CairoConfiguration configuration,
                SqlExecutionContext sqlExecutionContext
        ) {
            class Fault extends BooleanFunction implements RecordFreeFunctionFactory.Bool {
                @Override
                public boolean getBool() {
                    return true;
                }

                @Override
                public boolean getBool(Record rec) {
                    return true;
                }

                @Override
                public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                    final int target = failOnCall.get();
                    if (target > 0 && calls.incrementAndGet() == target) {
                        throw new IllegalStateException("driver open fault");
                    }
                }
            }
            return new Fault();
        }
    }

    /**
     * PartitionFrameStateFactory exposing an existing Parquet partition with a non-zero
     * partitionFrameState (simulating a Delta-modified Parquet partition without changing rows).
     */
    private static final class ParquetDeltaStateFactory implements PartitionFrameStateFactory {
        private final CairoConfiguration configuration;
        private final Map<ParquetSource, MappedParquet> mapped = new HashMap<>();
        private final Map<Long, ParquetSource> states = new HashMap<>();
        private final TableToken token;

        private ParquetDeltaStateFactory(CairoConfiguration configuration, TableToken token) {
            this.configuration = configuration;
            this.token = token;
        }

        @Override
        public void bind(long state) {
        }

        @Override
        public void close() {
            try {
                Assert.assertTrue("leaked Parquet delta states", states.isEmpty());
            } finally {
                for (MappedParquet mp : mapped.values()) {
                    unmap(mp.metaAddr, mp.metaSize);
                    unmap(mp.dataAddr, mp.dataSize);
                }
                mapped.clear();
            }
        }

        @Override
        public void destroy(long state) {
            states.remove(state);
            // Shared Parquet base mappings outlive a single snapshot (matching TableReader.destroyPartitionFrameStates);
            // close() unmaps them when the TableReader closes.
            Unsafe.free(state, PartitionFrameState.HEADER_BYTES, MemoryTag.NATIVE_DEFAULT);
        }

        @Override
        public long getLogicalRowCount(long state) {
            return PartitionFrameState.getBasePartitionRowCount(state);
        }

        @Override
        public void mapParquet(long state) {
            if (PartitionFrameState.getParquetAddr(state) != 0) {
                return;
            }
            final ParquetSource source = states.get(state);
            MappedParquet mp = mapped.get(source);
            if (mp == null) {
                try (Path path = partitionPath(source.partitionTimestamp, source.nameTxn)) {
                    final int len = path.size();
                    path.concat("_pm");
                    final long metaSize = PartitionFrameState.getParquetMetadataSize(state);
                    final long metaAddr = mapFile(path, metaSize);
                    path.trimTo(len).concat("data.parquet");
                    final long dataSize = PartitionFrameState.getParquetFileSize(state);
                    final long dataAddr = mapFile(path, dataSize);
                    mp = new MappedParquet(metaAddr, metaSize, dataAddr, dataSize);
                    mapped.put(source, mp);
                }
            }
            Unsafe.putLong(state + 7L * Long.BYTES, mp.metaAddr);
            Unsafe.putLong(state + 9L * Long.BYTES, mp.dataAddr);
        }

        @Override
        public long open(TableReader reader, int partitionIndex, long readerSeqTxn) {
            final long rows = reader.getTxFile().getPartitionSize(partitionIndex);
            final long nameTxn = reader.getTxFile().getPartitionNameTxn(partitionIndex);
            final long partitionTimestamp = reader.getTxFile().getPartitionTimestampByIndex(partitionIndex);
            final long metadataBytes;
            final long parquetBytes;
            try (Path path = partitionPath(partitionTimestamp, nameTxn)) {
                final int len = path.size();
                final java.nio.file.Path pmPath = java.nio.file.Path.of(path.concat("_pm").toString());
                final byte[] header = Files.readAllBytes(pmPath);
                metadataBytes = ByteBuffer.wrap(header).order(ByteOrder.LITTLE_ENDIAN).getLong();
                path.trimTo(len).concat("data.parquet");
                parquetBytes = configuration.getFilesFacade().length(path.$());
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
            final long state = Unsafe.calloc(PartitionFrameState.HEADER_BYTES, MemoryTag.NATIVE_DEFAULT);
            Unsafe.putLong(state + 2L * Long.BYTES, rows);
            Unsafe.putLong(state + 5L * Long.BYTES, rows);
            Unsafe.putLong(state + 6L * Long.BYTES, nameTxn);
            Unsafe.putLong(state + 8L * Long.BYTES, metadataBytes);
            Unsafe.putLong(state + 10L * Long.BYTES, parquetBytes);
            final ParquetSource source = new ParquetSource(partitionTimestamp, nameTxn, metadataBytes);
            final MappedParquet mp = mapped.get(source);
            if (mp != null) {
                Unsafe.putLong(state + 7L * Long.BYTES, mp.metaAddr);
                Unsafe.putLong(state + 9L * Long.BYTES, mp.dataAddr);
            }
            states.put(state, source);
            return state;
        }

        @Override
        public void readSource(long state, PartitionFrameSource target) {
            final ParquetSource source = states.get(state);
            target.of(PartitionFrameSource.PARQUET, source.nameTxn, -1, source.metadataBytes, 0);
        }

        @Override
        public void readStats(long state, PartitionDeltaStats target) {
            target.of(getLogicalRowCount(state), Long.MAX_VALUE, Long.MIN_VALUE);
        }

        private long mapFile(Path file, long size) {
            final FilesFacade ff = configuration.getFilesFacade();
            final long fd = ff.openRO(file.$());
            Assert.assertTrue("cannot open " + file, fd > -1);
            try {
                return TableUtils.mapRO(ff, fd, size, 0, MemoryTag.MMAP_DEFAULT);
            } finally {
                ff.close(fd);
            }
        }

        private Path partitionPath(long partitionTimestamp, long nameTxn) {
            final Path path = new Path().of(configuration.getDbRoot()).concat(token);
            TableUtils.setPathForNativePartition(path, ColumnType.TIMESTAMP, PartitionBy.DAY, partitionTimestamp, nameTxn);
            return path;
        }

        private void unmap(long addr, long size) {
            if (addr != 0) {
                configuration.getFilesFacade().munmap(addr, size, MemoryTag.MMAP_DEFAULT);
            }
        }

        private record MappedParquet(long metaAddr, long metaSize, long dataAddr, long dataSize) {
        }

        private record ParquetSource(long partitionTimestamp, long nameTxn, long metadataBytes) {
        }
    }
}
