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
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.PartitionFrameStateFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.CheckWalTransactionsJob;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.datetime.nanotime.NanosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Verifies {@code SAMPLE BY ALIGN TO FIRST OBSERVATION} optimizations:
 * <ul>
 *     <li>Item 1A: eliminates spurious {@link io.questdb.griffin.batch.agg.FirstObservation} allocation and synchronization
 *     on calendar-aligned, timezone-aligned, offset-aligned, and {@code FROM}-aligned queries (including runtime
 *     bind-variable flips between calendar and first-observation alignment).</li>
 *     <li>Item 1B: seeds {@link io.questdb.griffin.batch.agg.FirstObservation} single-threaded from {@code MorselScan}
 *     (Tier 1 O(1) zero-IO on {@code mmap}/{@code io}/{@code direct_io}, Tier 2 O(log N) first-frame peek with
 *     single-consume {@code peekedFrame} reuse on {@code mmap} native/Parquet), eliminating worker waits.</li>
 *     <li>Item 1D: preserves zero-tax single-thread execution at compile time ({@code PARALLEL(1)}, 0 workers) and
 *     runtime ({@code activeDriverCount == 1} on cached multi-driver plans).</li>
 *     <li>Tier 3 fallback: hardens selective filters with empty leading morsels under tight memory limits.</li>
 * </ul>
 */
public class BatchSampleByFirstObservationTest extends AbstractCairoTest {

    @Test(timeout = 120_000)
    public void testEdgeCasesEmptySingleRowNullsComputedTimestampLimitCteUnionAndWorkerCounts() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            // Non-zero minute/second/microsecond origin so calendar != first observation
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT (x % 8)::INT k, x v,
                               timestamp_sequence('2024-01-01T00:13:27.123456Z', 30_000_000) ts
                        FROM long_sequence(40_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("CREATE TABLE empty_t (k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("""
                    CREATE TABLE one_row AS (
                        SELECT 1::INT k, 42L v, '2024-01-01T00:17:09.000123Z'::TIMESTAMP ts
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            final long tStart = MicrosFormatUtils.parseTimestamp("2024-01-01T00:13:27.123456Z");
            final List<SbRow> tRows = buildSequence(tStart, 30_000_000L, 40_000, 8);
            final String tKeyed1h = sampleByFixed(tRows, HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0);
            final String tProjected1h = sampleByFixed(tRows, HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "t\tk\tsum\n", 0);
            final String tUnkeyed1h = sampleByFixed(tRows, HOUR_US, true, Numbers.LONG_NULL, false, false, false, false, "ts\ts\n", 0);

            // Empty table & 1-row table with forced multi-driver sharing
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                final PlanAnalysis emptyEv = assertBatchReturnsWithEvidence(
                        compiler, context,
                        "SELECT ts, k, sum(v) FROM empty_t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                        "ts\tk\tsum\n"
                );
                Assert.assertEquals("empty table should not peek", 0, emptyEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                Assert.assertEquals("empty table should not wait", 0, emptyEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));

                final PlanAnalysis oneRowEv = assertBatchReturnsWithEvidence(
                        compiler, context,
                        "SELECT ts, k, sum(v) FROM one_row SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                        "ts\tk\tsum\n2024-01-01T00:17:09.000123Z\t1\t42\n"
                );
                Assert.assertEquals("1-row table should open once", 1, oneRowEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                Assert.assertEquals("1-row table should seed via O(1) peek", 1, oneRowEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                Assert.assertEquals("1-row table should incur zero waits", 0, oneRowEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));

                // All-NULL timestamps and leading NULL timestamps followed by valid timestamps
                assertBatchReturns(
                        compiler, context,
                        "SELECT ts, sum(v) FROM (SELECT NULL::TIMESTAMP ts, x v FROM long_sequence(200)) TIMESTAMP(ts) SAMPLE BY 1h ALIGN TO FIRST OBSERVATION",
                        "ts\tsum\n\t20100\n"
                );
                assertBatchReturns(
                        compiler, context,
                        "SELECT ts, sum(v) FROM ("
                                + "SELECT CASE WHEN x <= 50 THEN NULL::TIMESTAMP ELSE dateadd('m', x::INT, '2024-01-01T00:19:00'::TIMESTAMP) END ts, x v "
                                + "FROM long_sequence(200)"
                                + ") TIMESTAMP(ts) SAMPLE BY 1h ALIGN TO FIRST OBSERVATION",
                        """
                                ts\tsum
                                \t1275
                                2024-01-01T01:10:00.000000Z\t4830
                                2024-01-01T02:10:00.000000Z\t8430
                                2024-01-01T03:10:00.000000Z\t5565
                                """
                );
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }

            // Computed/shifted timestamp and cast timestamp must NOT peek raw scan timestamp
            final List<SbRow> shiftedRows = new ArrayList<>(tRows.size());
            final List<SbRow> nsCastRows = new ArrayList<>(tRows.size());
            for (SbRow r : tRows) {
                shiftedRows.add(new SbRow(r.ts + 7L, r.k, r.v, r.extra));
                nsCastRows.add(new SbRow(r.ts * 1_000L, r.k, r.v, r.extra));
            }
            final PlanAnalysis shiftedEv = assertBatchReturnsWithEvidence(
                    compiler, context,
                    "SELECT t, count(), sum(v) FROM (SELECT dateadd('u', 7, ts) t, v FROM t) TIMESTAMP(t) SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY t",
                    sampleByFixed(shiftedRows, HOUR_US, true, Numbers.LONG_NULL, false, true, false, false, "t\tcount\tsum\n", 0)
            );
            Assert.assertEquals("shifted timestamp must not peek scan origin", 0, shiftedEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));

            final PlanAnalysis castNsEv = assertBatchReturnsWithEvidence(
                    compiler, context,
                    "SELECT t, count(), sum(v) FROM (SELECT ts::TIMESTAMP_NS t, v FROM t) TIMESTAMP(t) SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY t",
                    sampleByFixed(nsCastRows, HOUR_NS, true, Numbers.LONG_NULL, false, true, false, true, "t\tcount\tsum\n", 0)
            );
            Assert.assertEquals("cast TIMESTAMP_NS must not peek raw TIMESTAMP origin", 0, castNsEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));

            // Pure pass-through projection subquery DOES peek scan origin
            final PlanAnalysis projectedEv = assertBatchReturnsWithEvidence(
                    compiler, context,
                    "SELECT t, k, sum(v) FROM (SELECT ts t, k, v FROM t) TIMESTAMP(t) SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY t, k",
                    tProjected1h
            );
            Assert.assertEquals("pass-through projection should peek scan origin", 1, projectedEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
            Assert.assertEquals("pass-through projection should have zero waits", 0, projectedEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));

            // LIMIT 1, LIMIT 10 (brief delivery / leading driver), and LIMIT -5
            final Object[][] limits = {{"LIMIT 1", 1}, {"LIMIT 10", 10}, {"LIMIT -5", -5}};
            for (Object[] entry : limits) {
                final String limit = (String) entry[0];
                final int limVal = (Integer) entry[1];
                final PlanAnalysis limEv = assertBatchReturnsWithEvidence(
                        compiler, context,
                        "SELECT ts, k, sum(v) FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k " + limit,
                        sampleByFixed(tRows, HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", limVal)
                );
                Assert.assertEquals("LIMIT " + limit + " should incur zero waits", 0, limEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
            }

            // Runtime gate disables scan peek and returns exact results for both true and false gates
            final BindVariableService binds = context.getBindVariableService();
            final String gatedSql = "SELECT ts, k, sum(v) FROM t WHERE $1 = 1 SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k";
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(gatedSql, context).getRecordCursorFactory()) {
                for (int flag : new int[]{1, 0, 1}) {
                    binds.clear();
                    binds.setInt(0, flag);
                    final String expected = flag == 1 ? tKeyed1h : "ts\tk\tsum\n";
                    context.setQueryEngine(QueryEngine.BATCH);
                    final PlanAnalysis gateEv = PlanAnalysis.forMetrics();
                    final String actual = rowsWithEvidence(factory, context, gateEv);
                    TestUtils.assertEquals("gate flag=" + flag, expected, actual);
                    Assert.assertEquals("gated scan must not peek origin", 0, gateEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                }
            }

            // CTE (single-use and shared multi-use)
            assertBatchReturns(
                    compiler, context,
                    "WITH base AS (SELECT ts, k, v FROM t) "
                            + "SELECT ts, k, sum(v) FROM base SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                    tKeyed1h
            );
            assertBatchReturns(
                    compiler, context,
                    "WITH base AS (SELECT ts, k, v FROM t WHERE v <= 20_000) "
                            + "SELECT ts, sum(v) s FROM base SAMPLE BY 2h ALIGN TO FIRST OBSERVATION "
                            + "UNION ALL "
                            + "SELECT ts, sum(v) s FROM base SAMPLE BY 3h ALIGN TO FIRST OBSERVATION "
                            + "ORDER BY ts, s",
                    expectedUnion2h3h(tRows.subList(0, 20_000))
            );

            // UNION ALL of two SAMPLE BY ALIGN TO FIRST OBSERVATION branches: both branches seed via O(1) peek
            final PlanAnalysis unionEv = assertBatchReturnsWithEvidence(
                    compiler, context,
                    "(SELECT ts, sum(v) s FROM t SAMPLE BY 2h ALIGN TO FIRST OBSERVATION) "
                            + "UNION ALL "
                            + "(SELECT ts, sum(v) s FROM t SAMPLE BY 3h ALIGN TO FIRST OBSERVATION) "
                            + "ORDER BY ts, s",
                    expectedUnion2h3h(tRows)
            );
            Assert.assertEquals("UNION ALL of two SAMPLE BY branches should open twice", 2, unionEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
            Assert.assertEquals("UNION ALL of two SAMPLE BY branches should peek twice", 2, unionEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
            Assert.assertEquals("UNION ALL of two SAMPLE BY branches should incur zero waits", 0, unionEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));

            // FILL(PREV), FILL(NULL), FILL(LINEAR) with ALIGN TO FIRST OBSERVATION (dense 30s spacing -> zero gaps)
            for (String fill : new String[]{"FILL(PREV)", "FILL(NULL)", "FILL(LINEAR)"}) {
                final PlanAnalysis fillEv = assertBatchReturnsWithEvidence(
                        compiler, context,
                        "SELECT ts, sum(v) s FROM t SAMPLE BY 1h " + fill + " ALIGN TO FIRST OBSERVATION",
                        tUnkeyed1h
                );
                Assert.assertEquals(fill + " should peek scan origin", 1, fillEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                Assert.assertEquals(fill + " should have zero waits", 0, fillEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
            }

            // EXPLAIN: parallel(4) runs multi-worker Sample By; parallel(1) collapses to single-box zero-Gather plan
            final String parallelPlan = rows(compiler, context,
                    "EXPLAIN SELECT ts, k, sum(v) FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k");
            TestUtils.assertContains("expected Sample By in parallel plan:\n" + parallelPlan, parallelPlan, "Sample By");
            TestUtils.assertContains("expected 4 workers in parallel plan:\n" + parallelPlan, parallelPlan, "4");

            final String singleSql = "SELECT /*+ parallel(1) */ ts, k, sum(v) FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k";
            final String singlePlan = rows(compiler, context, "EXPLAIN " + singleSql);
            Assert.assertFalse("unexpected Gather in parallel(1) plan:\n" + singlePlan, singlePlan.contains("Gather"));
            final long launchesBefore = runtime.getLaunchCount(LaunchResult.LAUNCHED);
            final PlanAnalysis singleEv = assertBatchReturnsWithEvidence(compiler, context, singleSql, tKeyed1h);
            Assert.assertEquals("parallel(1) must launch 0 fibers", launchesBefore, runtime.getLaunchCount(LaunchResult.LAUNCHED));
            Assert.assertEquals("parallel(1) must not open FirstObservation", 0, singleEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
            Assert.assertEquals("parallel(1) must not peek FirstObservation", 0, singleEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
            Assert.assertEquals("parallel(1) must not wait FirstObservation", 0, singleEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
        });

        // Verify across sharedQueryWorkerCount = 0, 1, and 8
        final long wStart = MicrosFormatUtils.parseTimestamp("2024-01-01T00:07:11.000000Z");
        final String w0Expected = sampleByFixed(buildSequence(wStart, 60_000_000L, 25_000, 6), HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0);
        final String wnExpected = sampleByFixed(buildSequence(wStart, 60_000_000L, 40_000, 6), HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0);
        for (int workers : new int[]{0, 1, 8}) {
            if (workers == 0) {
                assertMemoryLeak(() -> {
                    execute("""
                            CREATE TABLE w0 AS (
                                SELECT (x % 6)::INT k, x v,
                                       timestamp_sequence('2024-01-01T00:07:11.000000Z', 60_000_000) ts
                                FROM long_sequence(25_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""");
                    final String sql = "SELECT ts, k, sum(v) FROM w0 SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k";
                    try (SqlCompiler compiler = engine.getSqlCompiler()) {
                        final PlanAnalysis ev = assertBatchReturnsWithEvidence(compiler, sqlExecutionContext, sql, w0Expected);
                        Assert.assertEquals("workers=0 must not open FirstObservation", 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                        Assert.assertEquals("workers=0 must not peek FirstObservation", 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                        Assert.assertEquals("workers=0 must not wait FirstObservation", 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
                    }
                });
            } else {
                assertOnWorkers(workers, (engine, compiler, context, runtime) -> {
                    engine.execute("""
                            CREATE TABLE wn AS (
                                SELECT (x % 6)::INT k, x v,
                                       timestamp_sequence('2024-01-01T00:07:11.000000Z', 60_000_000) ts
                                FROM long_sequence(40_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""", context);
                    final String sql = "SELECT ts, k, sum(v) FROM wn SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k";
                    final PlanAnalysis ev = assertBatchReturnsWithEvidence(compiler, context, sql, wnExpected);
                    // With 1+ shared query workers, execution runs workerCount+1 drivers (>= 2) in parallel.
                    Assert.assertEquals("workers=" + workers + " should open FirstObservation once", 1, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                    Assert.assertEquals("workers=" + workers + " should seed via O(1) peek", 1, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                    Assert.assertEquals("workers=" + workers + " should incur zero waits", 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
                });
            }
        }
    }

    @Test(timeout = 120_000)
    public void testMutationsDropDetachTruncateO3AddColumnAndCursorReuse() throws Exception {
        for (String readMode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
            assertOnWorkers(4, (engine, compiler, context, runtime) -> {
                // Multi-day table with non-zero minute offset so calendar != first observation
                engine.execute("""
                        CREATE TABLE mut AS (
                            SELECT (x % 10)::INT k, x v,
                                   timestamp_sequence('2024-01-01T00:11:13.000000Z', 10_000_000) ts
                            FROM long_sequence(40_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY""", context);

                final long day2Start = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z");
                final List<SbRow> mutRows = new ArrayList<>(
                        buildSequence(MicrosFormatUtils.parseTimestamp("2024-01-01T00:11:13.000000Z"), 10_000_000L, 40_000, 10)
                );

                final String sql = "SELECT ts, k, sum(v) FROM mut SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k";
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // 1) Baseline run + toTop() re-read
                    assertFactoryReturns(context, factory, sampleByFixed(mutRows, HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0), true, 1, 1, 0, readMode + " baseline");

                    // 2) DROP first partition -> minTimestamp advances to 2024-01-02
                    engine.execute("ALTER TABLE mut DROP PARTITION LIST '2024-01-01'", context);
                    mutRows.removeIf(r -> r.ts < day2Start);
                    assertFactoryReturns(context, factory, sampleByFixed(mutRows, HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0), true, 1, 1, 0, readMode + " after DROP PARTITION");

                    // 3) O3 insert BEFORE current minTimestamp -> minTimestamp moves backward
                    engine.execute("INSERT INTO mut VALUES (7, 999999, '2024-01-01T17:23:41.000000Z')", context);
                    mutRows.add(0, new SbRow(MicrosFormatUtils.parseTimestamp("2024-01-01T17:23:41.000000Z"), 7, 999_999L, Numbers.LONG_NULL));
                    assertFactoryReturns(context, factory, sampleByFixed(mutRows, HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0), true, 1, 1, 0, readMode + " after O3 before minTs");

                    // 4) DETACH first partition -> minTimestamp advances again
                    engine.execute("ALTER TABLE mut DETACH PARTITION LIST '2024-01-01'", context);
                    mutRows.removeIf(r -> r.ts < day2Start);
                    assertFactoryReturns(context, factory, sampleByFixed(mutRows, HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0), true, 1, 1, 0, readMode + " after DETACH PARTITION");

                    // 5) TRUNCATE TABLE -> empty table (0 rows, 0 peeks, 0 waits)
                    engine.execute("TRUNCATE TABLE mut", context);
                    mutRows.clear();
                    assertFactoryReturns(context, factory, "ts\tk\tsum\n", false, 0, 0, 0, readMode + " after TRUNCATE");

                    // 6) Single row after TRUNCATE (activeDriverCount == 1 -> 0 opens, 0 peeks, 0 waits)
                    engine.execute("INSERT INTO mut VALUES (3, 77, '2024-01-05T03:07:19.123456Z')", context);
                    mutRows.add(new SbRow(MicrosFormatUtils.parseTimestamp("2024-01-05T03:07:19.123456Z"), 3, 77L, Numbers.LONG_NULL));
                    assertFactoryReturns(context, factory, "ts\tk\tsum\n2024-01-05T03:07:19.123456Z\t3\t77\n", false, 0, 0, 0, readMode + " single row after TRUNCATE");

                    // 7) Repopulate large table -> back to multi-driver O(1) peek
                    engine.execute("""
                            INSERT INTO mut
                            SELECT (x % 10)::INT, x, timestamp_sequence('2024-01-06T00:29:05.000000Z', 10_000_000)
                            FROM long_sequence(40_000)""", context);
                    mutRows.addAll(buildSequence(MicrosFormatUtils.parseTimestamp("2024-01-06T00:29:05.000000Z"), 10_000_000L, 40_000, 10));
                    assertFactoryReturns(context, factory, sampleByFixed(mutRows, HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0), true, 1, 1, 0, readMode + " repopulated");
                }

                // 8) ADD COLUMN after data exists
                engine.execute("ALTER TABLE mut ADD COLUMN extra LONG", context);
                engine.execute("""
                        INSERT INTO mut
                        SELECT (x % 10)::INT, x, timestamp_sequence('2024-01-12T00:05:00.000000Z', 10_000_000), x * 3
                        FROM long_sequence(20_000)""", context);
                final long addStart = MicrosFormatUtils.parseTimestamp("2024-01-12T00:05:00.000000Z");
                for (long x = 1; x <= 20_000; x++) {
                    mutRows.add(new SbRow(addStart + (x - 1) * 10_000_000L, (int) (x % 10), x, x * 3L));
                }
                final PlanAnalysis addColEv = assertBatchReturnsWithEvidence(
                        compiler, context,
                        "SELECT ts, k, sum(v), sum(extra) FROM mut SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                        sampleByFixed(mutRows, HOUR_US, true, Numbers.LONG_NULL, true, false, true, false, "ts\tk\tsum\tsum1\n", 0)
                );
                Assert.assertEquals(readMode + " ADD COLUMN opens", 1, addColEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                Assert.assertEquals(readMode + " ADD COLUMN peeks", 1, addColEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                Assert.assertEquals(readMode + " ADD COLUMN waits", 0, addColEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
            });
        }
    }

    @Test(timeout = 120_000)
    public void testSpuriousFirstObservationEliminationItem1A() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            // Spans US DST spring-forward (2024-03-10) and fall-back (2024-11-03) with non-zero minute offset
            engine.execute("""
                    CREATE TABLE dst AS (
                        SELECT (x % 6)::INT k, x v,
                               timestamp_sequence('2024-03-09T00:17:00.000000Z', 600_000_000) ts
                        FROM long_sequence(40_000)
                    ) TIMESTAMP(ts) PARTITION BY MONTH""", context);

            final List<SbRow> dstRows = buildSequence(MicrosFormatUtils.parseTimestamp("2024-03-09T00:17:00.000000Z"), 600_000_000L, 40_000, 6);
            final String dstCal1h = sampleByFixed(dstRows, HOUR_US, false, 0L, true, false, false, false, "ts\tk\tsum\n", 0);
            final String dstOff15m = sampleByFixed(dstRows, HOUR_US, false, 15L * 60_000_000L, true, false, false, false, "ts\tk\tsum\n", 0);
            final String dstNy1d = sampleByZonedDay(dstRows, ZoneId.of("America/New_York"));
            final long fromMar10 = MicrosFormatUtils.parseTimestamp("2024-03-10T00:13:00.000000Z");
            final long toMar15 = MicrosFormatUtils.parseTimestamp("2024-03-15T00:00:00.000000Z");
            final String dstFromOnly = sampleByFixed(filterTs(dstRows, fromMar10, Long.MAX_VALUE), HOUR_US, false, fromMar10, true, false, false, false, "ts\tk\tsum\n", 0);
            final String dstFromToPrev = sampleByFixedFillPrev(filterTs(dstRows, fromMar10, toMar15), HOUR_US, fromMar10, toMar15);

            // Every compile-time calendar/timezone/offset/FROM query must allocate/open/peek/wait ZERO FirstObservation
            // Note: for sub-day 1h stride, UTC, 00:00, +02:00, and America/New_York (-05:00 standard offset) all step
            // on whole hours and therefore produce identical 1h UTC buckets.
            final String[][] calendarQueries = {
                    {"SELECT ts, k, sum(v) FROM dst SAMPLE BY 1h ALIGN TO CALENDAR ORDER BY ts, k", dstCal1h},
                    {"SELECT ts, k, sum(v) FROM dst SAMPLE BY 1h ALIGN TO CALENDAR WITH OFFSET '00:15' ORDER BY ts, k", dstOff15m},
                    {"SELECT ts, k, sum(v) FROM dst SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE 'UTC' ORDER BY ts, k", dstCal1h},
                    {"SELECT ts, k, sum(v) FROM dst SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE '00:00' ORDER BY ts, k", dstCal1h},
                    {"SELECT ts, k, sum(v) FROM dst SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE '+02:00' ORDER BY ts, k", dstCal1h},
                    {"SELECT ts, k, sum(v) FROM dst SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE 'America/New_York' ORDER BY ts, k", dstCal1h},
                    {"SELECT ts, k, sum(v) FROM dst SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'America/New_York' ORDER BY ts, k", dstNy1d},
                    {"SELECT ts, k, sum(v) FROM dst SAMPLE BY 1h FROM '2024-03-10T00:13:00.000000Z' ORDER BY ts, k", dstFromOnly},
                    {"SELECT ts, k, sum(v) FROM dst SAMPLE BY 1h FROM '2024-03-10T00:13:00.000000Z' TO '2024-03-15T00:00:00.000000Z' FILL(PREV) ORDER BY ts, k", dstFromToPrev},
            };
            for (String[] entry : calendarQueries) {
                final String sql = entry[0];
                final PlanAnalysis ev = assertBatchReturnsWithEvidence(compiler, context, sql, entry[1]);
                Assert.assertEquals("spurious FirstObservation open for: " + sql, 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                Assert.assertEquals("spurious FirstObservation peek for: " + sql, 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                Assert.assertEquals("spurious FirstObservation wait for: " + sql, 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
            }

            // Runtime bind variable for TIME ZONE under ALIGN TO CALENDAR: offset is '00:00', so even NULL zone stays calendar-aligned
            final BindVariableService binds = context.getBindVariableService();
            final String tzBindSql = "SELECT ts, k, sum(v) FROM dst SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE $1 ORDER BY ts, k";
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(tzBindSql, context).getRecordCursorFactory()) {
                final String[] zones = {"America/New_York", null, "+02:00", null, "UTC"};
                for (String zone : zones) {
                    binds.clear();
                    binds.setStr(0, zone);
                    context.setQueryEngine(QueryEngine.BATCH);
                    final PlanAnalysis ev = PlanAnalysis.forMetrics();
                    final String actual = rowsWithEvidence(factory, context, ev);
                    TestUtils.assertEquals("tz bind=" + zone, dstCal1h, actual);
                    Assert.assertEquals("ALIGN TO CALENDAR TIME ZONE bind=" + zone + " must skip FirstObservation open", 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                    Assert.assertEquals("ALIGN TO CALENDAR TIME ZONE bind=" + zone + " must skip FirstObservation peek", 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                    Assert.assertEquals("ALIGN TO CALENDAR TIME ZONE bind=" + zone + " must have 0 waits", 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
                }
            }
        });

        // Default alignment = FIRST OBSERVATION (offset == null): exercises compile-time FROM suppression,
        // runtime FROM $1 calendar alignment, and FROM CAST(NULL AS TIMESTAMP) first-observation fallback + O(1) peek.
        setProperty(PropertyKey.CAIRO_SQL_SAMPLEBY_DEFAULT_ALIGNMENT_CALENDAR, "false");
        try {
            assertOnWorkers(4, (engine, compiler, context, runtime) -> {
                engine.execute("""
                        CREATE TABLE dst_fo AS (
                            SELECT (x % 6)::INT k, x v,
                                   timestamp_sequence('2024-03-09T00:17:00.000000Z', 600_000_000) ts
                            FROM long_sequence(40_000)
                        ) TIMESTAMP(ts) PARTITION BY MONTH""", context);

                final List<SbRow> dstFoRows = buildSequence(MicrosFormatUtils.parseTimestamp("2024-03-09T00:17:00.000000Z"), 600_000_000L, 40_000, 6);
                final long fromMar10 = 1_710_029_580_000_000L; // 2024-03-10T00:13:00Z
                final long fromMar11 = 1_710_115_980_000_000L; // 2024-03-11T00:13:00Z
                final String dstFoImplicit = sampleByFixed(dstFoRows, HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0);
                final String dstFoMar10 = sampleByFixed(filterTs(dstFoRows, fromMar10, Long.MAX_VALUE), HOUR_US, false, fromMar10, true, false, false, false, "ts\tk\tsum\n", 0);
                final String dstFoMar11 = sampleByFixed(filterTs(dstFoRows, fromMar11, Long.MAX_VALUE), HOUR_US, false, fromMar11, true, false, false, false, "ts\tk\tsum\n", 0);

                // Implicit first-observation alignment (no ALIGN TO clause) -> opens=1, peeks=1, waits=0
                final PlanAnalysis implicitFoEv = assertBatchReturnsWithEvidence(
                        compiler, context,
                        "SELECT ts, k, sum(v) FROM dst_fo SAMPLE BY 1h ORDER BY ts, k",
                        dstFoImplicit
                );
                Assert.assertEquals("implicit first-obs opens", 1, implicitFoEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                Assert.assertEquals("implicit first-obs peeks", 1, implicitFoEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                Assert.assertEquals("implicit first-obs waits", 0, implicitFoEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));

                // Constant non-null FROM with offset == null -> compile-time FirstObservation elimination (opens=0)
                final PlanAnalysis constFromEv = assertBatchReturnsWithEvidence(
                        compiler, context,
                        "SELECT ts, k, sum(v) FROM dst_fo SAMPLE BY 1h FROM '2024-03-10T00:13:00.000000Z' ORDER BY ts, k",
                        dstFoMar10
                );
                Assert.assertEquals("constant FROM must skip FirstObservation open", 0, constFromEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                Assert.assertEquals("constant FROM must skip FirstObservation peek", 0, constFromEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                Assert.assertEquals("constant FROM must skip FirstObservation wait", 0, constFromEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));

                // Runtime bind variable for FROM with offset == null: SampleByGrid treats any FROM bind as calendar-aligned (even NULL)
                final BindVariableService binds = context.getBindVariableService();
                final String fromBindSql = "SELECT ts, k, sum(v) FROM dst_fo SAMPLE BY 1h FROM $1 ORDER BY ts, k";
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(fromBindSql, context).getRecordCursorFactory()) {
                    final long[] fromValues = {fromMar10, Long.MIN_VALUE, fromMar11};
                    final String[] fromExpected = {dstFoMar10, "ts\tk\tsum\n", dstFoMar11};
                    for (int i = 0; i < fromValues.length; i++) {
                        final long fromTs = fromValues[i];
                        binds.clear();
                        binds.setTimestamp(0, fromTs);
                        context.setQueryEngine(QueryEngine.BATCH);
                        final PlanAnalysis ev = PlanAnalysis.forMetrics();
                        final String actual = rowsWithEvidence(factory, context, ev);
                        TestUtils.assertEquals("from bind=" + fromTs, fromExpected[i], actual);
                        Assert.assertEquals("FROM bind must skip FirstObservation open", 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                        Assert.assertEquals("FROM bind must skip FirstObservation peek", 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                        Assert.assertEquals("FROM bind must skip FirstObservation wait", 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
                    }
                }

                // Constant CAST(NULL AS TIMESTAMP) for FROM with offset == null -> first observation aligned
                // (SampleByBinder attaches a FROM range comparison filter, so ts >= NULL returns 0 rows)
                final PlanAnalysis nullFromEv = assertBatchReturnsWithEvidence(
                        compiler, context,
                        "SELECT ts, k, sum(v) FROM dst_fo SAMPLE BY 1h FROM CAST(NULL AS TIMESTAMP) ORDER BY ts, k",
                        "ts\tk\tsum\n"
                );
                Assert.assertEquals("FROM CAST(NULL) should open FirstObservation", 1, nullFromEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                Assert.assertEquals("FROM CAST(NULL) should not peek filtered scan", 0, nullFromEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
            });
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_SAMPLEBY_DEFAULT_ALIGNMENT_CALENDAR, "true");
        }
    }

    @Test(timeout = 120_000)
    public void testTier1OriginPeekAcrossReadModesFormatsWalAndTimestampTypes() throws Exception {
        for (String mode : new String[]{"mmap", "io", "direct_io"}) {
            final String tag = mode;
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4_096);

            assertOnWorkers(4, (engine, compiler, context, runtime) -> {
                // 1) NO_WAL native partitioned TIMESTAMP (non-zero minute/second/microsecond origin)
                engine.execute("""
                        CREATE TABLE t_native AS (
                            SELECT (x % 12)::INT k, x v,
                                   timestamp_sequence('2024-01-01T00:13:07.123456Z', 10_000_000) ts
                            FROM long_sequence(40_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY""", context);

                // 2) WITH_WAL native partitioned TIMESTAMP
                engine.execute("""
                        CREATE TABLE t_wal (
                            k INT, v LONG, ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL""", context);
                engine.execute("""
                        INSERT INTO t_wal
                        SELECT (x % 12)::INT, x, timestamp_sequence('2024-01-01T00:19:03.654321Z', 10_000_000)
                        FROM long_sequence(40_000)""", context);
                drainWal(engine);

                // 3) Parquet partitioned TIMESTAMP
                engine.execute("""
                        CREATE TABLE t_pq AS (
                            SELECT (x % 12)::INT k, x v,
                                   timestamp_sequence('2024-01-01T00:23:11.000555Z', 10_000_000) ts
                            FROM long_sequence(40_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY""", context);
                engine.execute("ALTER TABLE t_pq CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);

                // 4) Non-partitioned (PARTITION BY NONE) TIMESTAMP (sized to span multiple long morsels on both mmap and io)
                engine.execute("""
                        CREATE TABLE t_unpart AS (
                            SELECT (x % 8)::INT k, x v,
                                   timestamp_sequence('2024-01-01T00:31:05.000000Z', 10_000_000) ts
                            FROM long_sequence(140_000)
                        ) TIMESTAMP(ts) PARTITION BY NONE""", context);

                // 5) Nanosecond TIMESTAMP_NS partitioned (native + Parquet mixed)
                engine.execute("""
                        CREATE TABLE t_ns AS (
                            SELECT (x % 10)::INT k, x v,
                                   timestamp_sequence_ns('2024-01-01T00:17:29.123456789Z'::TIMESTAMP_NS, 10_000_000_000L) ts
                            FROM long_sequence(40_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY""", context);
                engine.execute("ALTER TABLE t_ns CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);

                final List<SbRow> nativeRows = buildSequence(MicrosFormatUtils.parseTimestamp("2024-01-01T00:13:07.123456Z"), 10_000_000L, 40_000, 12);
                final List<SbRow> walRows = buildSequence(MicrosFormatUtils.parseTimestamp("2024-01-01T00:19:03.654321Z"), 10_000_000L, 40_000, 12);
                final List<SbRow> pqRows = buildSequence(MicrosFormatUtils.parseTimestamp("2024-01-01T00:23:11.000555Z"), 10_000_000L, 40_000, 12);
                final List<SbRow> unpartRows = buildSequence(MicrosFormatUtils.parseTimestamp("2024-01-01T00:31:05.000000Z"), 10_000_000L, 140_000, 8);
                final List<SbRow> nsRows = buildSequence(NanosFormatUtils.parseNSecUTC("2024-01-01T00:17:29.123456789Z"), 10_000_000_000L, 40_000, 10);

                final long jan1Start = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
                final long jan2Start = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z");
                final long jan3Start = MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z");
                final long jan4Start = MicrosFormatUtils.parseTimestamp("2024-01-04T00:00:00.000000Z");
                final List<SbRow> nativeBetween = filterTs(nativeRows, Long.MIN_VALUE, jan3Start + 1L);
                final List<SbRow> nativeDays1And3 = new ArrayList<>();
                for (SbRow r : nativeRows) {
                    if ((r.ts >= jan1Start && r.ts < jan2Start) || (r.ts >= jan3Start && r.ts < jan4Start)) {
                        nativeDays1And3.add(r);
                    }
                }

                final String native1h = sampleByFixed(nativeRows, HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0);
                final String pq1h = sampleByFixed(pqRows, HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0);
                final String[][] queries = {
                        // Unfiltered keyed & unkeyed
                        {"SELECT ts, k, sum(v) FROM t_native SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k", native1h},
                        {"SELECT ts, count(), sum(v) FROM t_native SAMPLE BY 2h ALIGN TO FIRST OBSERVATION", sampleByFixed(nativeRows, 2 * HOUR_US, true, Numbers.LONG_NULL, false, true, false, false, "ts\tcount\tsum\n", 0)},
                        // Interval covering minTimestamp (single and intrinsic multi-interval with leading empty interval)
                        {"SELECT ts, k, sum(v) FROM t_native WHERE ts >= '2024-01-01T00:00:00.000000Z' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k", native1h},
                        {"SELECT ts, k, sum(v) FROM t_native WHERE ts BETWEEN '2023-12-31T00:00:00Z' AND '2024-01-03T00:00:00Z' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k", sampleByFixed(nativeBetween, HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0)},
                        {"SELECT ts, k, sum(v) FROM t_native WHERE ts IN '2023-01-01' OR ts IN '2024-01-01' OR ts IN '2024-01-03' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k", sampleByFixed(nativeDays1And3, HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0)},
                        // WAL table
                        {"SELECT ts, k, sum(v) FROM t_wal SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k", sampleByFixed(walRows, HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0)},
                        // Parquet table
                        {"SELECT ts, k, sum(v) FROM t_pq SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k", pq1h},
                        {"SELECT ts, k, sum(v) FROM t_pq WHERE ts >= '2024-01-01T00:00:00Z' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k", pq1h},
                        // Non-partitioned table
                        {"SELECT ts, k, sum(v) FROM t_unpart SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k", sampleByFixed(unpartRows, HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0)},
                        // Nanosecond TIMESTAMP_NS (mixed Parquet + native)
                        {"SELECT ts, k, sum(v) FROM t_ns SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k", sampleByFixed(nsRows, HOUR_NS, true, Numbers.LONG_NULL, true, false, false, true, "ts\tk\tsum\n", 0)},
                };

                for (String[] entry : queries) {
                    final String sql = entry[0];
                    final PlanAnalysis ev = assertBatchReturnsWithEvidence(compiler, context, sql, entry[1]);
                    Assert.assertEquals(tag + " opens for " + sql, 1, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                    // PARTITION BY NONE leaves _txn minTimestamp unset: mmap peeks row 0 via Tier 2, io avoids blocking open()
                    final long expectedPeeks = sql.contains("t_unpart") && !"mmap".equals(mode) ? 0 : 1;
                    Assert.assertEquals(tag + " peek for " + sql, expectedPeeks, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                    if (expectedPeeks == 1) {
                        Assert.assertEquals(tag + " zero waits for " + sql, 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
                    }
                }
            });
        }
    }

    @Test(timeout = 120_000)
    public void testTier2FirstFramePeekMidTableIntervalNativeAndParquet() throws Exception {
        // 1) mmap mode: Tier 2 peeks first frame for native mid-table intervals and Parquet rgLo == 0,
        //    falls back cleanly to Tier 3 for Parquet mid-row-group (rgLo > 0), and serves peekedFrame exactly once.
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4_096);
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            // 5 days, 1 row every 10s => 8_640 rows/day, 43_200 rows total
            engine.execute("""
                    CREATE TABLE mid_nat AS (
                        SELECT (x % 10)::INT k, x v,
                               timestamp_sequence('2024-01-01T00:03:07.000000Z', 10_000_000) ts
                        FROM long_sequence(43_200)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            engine.execute("""
                    CREATE TABLE mid_pq AS (
                        SELECT (x % 10)::INT k, x v,
                               timestamp_sequence('2024-01-01T00:03:07.000000Z', 10_000_000) ts
                        FROM long_sequence(43_200)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("ALTER TABLE mid_pq CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);

            final List<SbRow> midRows = buildSequence(MicrosFormatUtils.parseTimestamp("2024-01-01T00:03:07.000000Z"), 10_000_000L, 43_200, 10);
            final long jan1_0617 = MicrosFormatUtils.parseTimestamp("2024-01-01T06:17:00.000000Z");
            final long jan2_0000 = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z");
            final long jan2_0325 = MicrosFormatUtils.parseTimestamp("2024-01-02T03:25:00.000000Z");
            final long jan3_0000 = MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z");
            final long jan4_0000 = MicrosFormatUtils.parseTimestamp("2024-01-04T00:00:00.000000Z");
            final long jan5_0000 = MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z");
            final long jan1_0411 = MicrosFormatUtils.parseTimestamp("2024-01-01T04:11:00.000000Z");
            final long jan1_2200 = MicrosFormatUtils.parseTimestamp("2024-01-01T22:00:00.000000Z");
            final long jan3_0100 = MicrosFormatUtils.parseTimestamp("2024-01-03T01:00:00.000000Z");

            final List<SbRow> midDays2And4 = new ArrayList<>();
            final List<SbRow> midDisjoint = new ArrayList<>();
            final List<SbRow> midResidualOr = new ArrayList<>();
            for (SbRow r : midRows) {
                if ((r.ts >= jan2_0000 && r.ts < jan3_0000) || (r.ts >= jan4_0000 && r.ts < jan5_0000)) {
                    midDays2And4.add(r);
                }
                if ((r.ts >= jan1_0411 && r.ts <= jan1_2200) || (r.ts >= jan3_0100 && r.ts <= jan5_0000)) {
                    midDisjoint.add(r);
                }
                if ((r.ts >= jan1_0411 && r.ts <= jan1_2200) || r.k == 5) {
                    midResidualOr.add(r);
                }
            }
            final String midJan2_0325Exp = sampleByFixed(filterTs(midRows, jan2_0325, Long.MAX_VALUE), HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0);
            final String midJan2_0000Exp = sampleByFixed(filterTs(midRows, jan2_0000, Long.MAX_VALUE), HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0);

            // Mid-table native interval inside partition 0 (partitionLo > 0), inside partition 1, and intrinsic multi-interval
            final String[][] nativeTier2Queries = {
                    {"SELECT ts, k, sum(v) FROM mid_nat WHERE ts >= '2024-01-01T06:17:00Z' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                            sampleByFixed(filterTs(midRows, jan1_0617, Long.MAX_VALUE), HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0)},
                    {"SELECT ts, k, sum(v) FROM mid_nat WHERE ts >= '2024-01-02T03:25:00Z' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                            midJan2_0325Exp},
                    {"SELECT ts, k, sum(v) FROM mid_nat WHERE ts IN '2024-01-02' OR ts IN '2024-01-04' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                            sampleByFixed(midDays2And4, HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0)},
            };
            for (String[] entry : nativeTier2Queries) {
                final String sql = entry[0];
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // Run twice + toTop() inside assertFactoryReturns to guarantee peekedFrame is consumed once and reset cleanly
                    assertFactoryReturns(context, factory, entry[1], true, 1, 1, 0, "native Tier 2 run 1: " + sql);
                    assertFactoryReturns(context, factory, entry[1], true, 1, 1, 0, "native Tier 2 run 2: " + sql);
                }
            }

            // Disjoint BETWEEN OR extracts into intrinsic multi-intervals with no residual filter -> uses Tier 2 peek (peeks == 1)
            final PlanAnalysis disjointBetweenEv = assertBatchReturnsWithEvidence(
                    compiler, context,
                    "SELECT ts, k, sum(v) FROM mid_nat WHERE (ts BETWEEN '2024-01-01T04:11:00Z' AND '2024-01-01T22:00:00Z') OR (ts BETWEEN '2024-01-03T01:00:00Z' AND '2024-01-05T00:00:00Z') SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                    sampleByFixed(midDisjoint, HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0)
            );
            Assert.assertEquals("disjoint BETWEEN OR extracts intrinsic intervals and peeks scan origin", 1, disjointBetweenEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));

            // A genuine residual OR filter (mixing a non-timestamp predicate) must safely skip scan peek (peeks == 0)
            final PlanAnalysis residualOrEv = assertBatchReturnsWithEvidence(
                    compiler, context,
                    "SELECT ts, k, sum(v) FROM mid_nat WHERE (ts BETWEEN '2024-01-01T04:11:00Z' AND '2024-01-01T22:00:00Z') OR k = 5 SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                    sampleByFixed(midResidualOr, HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0)
            );
            Assert.assertEquals("residual OR filter must not peek scan origin", 0, residualOrEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));

            // Intervals strictly before minTs or strictly after maxTs -> exact intervalSize() == 0 short-circuits
            // before FirstObservation.open() (0 opens, 0 peeks, 0 waits)
            for (String emptyIntervalSql : new String[]{
                    "SELECT ts, k, sum(v) FROM mid_nat WHERE ts < '2024-01-01T00:00:00Z' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                    "SELECT ts, k, sum(v) FROM mid_nat WHERE ts > '2024-12-31T00:00:00Z' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
            }) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(emptyIntervalSql, context).getRecordCursorFactory()) {
                    assertFactoryReturns(context, factory, "ts\tk\tsum\n", true, 0, 0, 0, "empty interval: " + emptyIntervalSql);
                }
            }

            // Parquet partition 2 start boundary -> rgLo == 0 -> Tier 2 zero-decode RG-min peek!
            final String pqRg0Sql = "SELECT ts, k, sum(v) FROM mid_pq WHERE ts >= '2024-01-02T00:00:00Z' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k";
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(pqRg0Sql, context).getRecordCursorFactory()) {
                assertFactoryReturns(context, factory, midJan2_0000Exp, true, 1, 1, 0, "Parquet Tier 2 rgLo==0 run 1");
                assertFactoryReturns(context, factory, midJan2_0000Exp, true, 1, 1, 0, "Parquet Tier 2 rgLo==0 run 2");
            }

            // Parquet mid-row-group cut (rgLo > 0) -> cleanly falls back to Tier 3 (peeks == 0), exact results across reuse + toTop()
            final String pqMidRgSql = "SELECT ts, k, sum(v) FROM mid_pq WHERE ts >= '2024-01-02T03:25:00Z' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k";
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(pqMidRgSql, context).getRecordCursorFactory()) {
                for (int run = 0; run < 2; run++) {
                    context.setQueryEngine(QueryEngine.BATCH);
                    final PlanAnalysis ev = PlanAnalysis.forMetrics();
                    final String actual = rowsWithEvidenceAndToTop(factory, context, ev);
                    TestUtils.assertEquals("Parquet mid-RG run=" + run, midJan2_0325Exp, actual);
                    Assert.assertEquals("Parquet mid-RG opens", 1, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                    Assert.assertEquals("Parquet mid-RG must not use Tier 2 peek", 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                }
            }
        });

        // 2) io and direct_io modes: mid-table interval never blocks open() -> falls back to Tier 3 cleanly
        final List<SbRow> midIoRows = filterTs(
                buildSequence(MicrosFormatUtils.parseTimestamp("2024-01-01T00:03:07.000000Z"), 10_000_000L, 43_200, 10),
                MicrosFormatUtils.parseTimestamp("2024-01-02T03:25:00.000000Z"),
                Long.MAX_VALUE
        );
        final String midIoExp = sampleByFixed(midIoRows, HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0);
        for (String mode : new String[]{"io", "direct_io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
            assertOnWorkers(4, (engine, compiler, context, runtime) -> {
                engine.execute("""
                        CREATE TABLE mid_io AS (
                            SELECT (x % 10)::INT k, x v,
                                   timestamp_sequence('2024-01-01T00:03:07.000000Z', 10_000_000) ts
                            FROM long_sequence(43_200)
                        ) TIMESTAMP(ts) PARTITION BY DAY""", context);
                final String sql = "SELECT ts, k, sum(v) FROM mid_io WHERE ts >= '2024-01-02T03:25:00Z' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k";
                final PlanAnalysis ev = assertBatchReturnsWithEvidence(compiler, context, sql, midIoExp);
                Assert.assertEquals("io mid-table interval opens (mode=" + mode + ")", 1, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                Assert.assertEquals("io mid-table interval must not block to peek (mode=" + mode + ")", 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
            });
        }
    }

    @Test(timeout = 120_000)
    public void testTier3SelectiveFilterEmptyLeadingMorselsAndTightMemoryLimit() throws Exception {
        for (String readMode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
            // Small page frames so K empty leading morsels span 1, 4, and 16+ morsels deterministically
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4_096);
            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 2_048);

            assertOnWorkers(4, (engine, compiler, context, runtime) -> {
                engine.execute("""
                        CREATE TABLE sel AS (
                            SELECT (x % 8)::INT k, x v,
                                   timestamp_sequence('2024-01-01T00:09:17.000000Z', 5_000_000) ts
                            FROM long_sequence(90_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY""", context);

                // Thresholds that eliminate leading morsels K = 1 (~5k), K = 4 (~20k), K = 16 (~70k), and ALL rows (100k)
                final List<SbRow> selRows = buildSequence(MicrosFormatUtils.parseTimestamp("2024-01-01T00:09:17.000000Z"), 5_000_000L, 90_000, 8);
                final long[] thresholds = {5_000, 20_000, 70_000, 100_000};
                final String[] unkeyedExpected = new String[thresholds.length];
                final String[] keyedExpected = new String[thresholds.length];
                for (int tIdx = 0; tIdx < thresholds.length; tIdx++) {
                    final long thr = thresholds[tIdx];
                    final List<SbRow> filtered = thr >= 90_000 ? List.of() : selRows.subList((int) thr, selRows.size());
                    unkeyedExpected[tIdx] = sampleByFixed(filtered, HOUR_US, true, Numbers.LONG_NULL, false, false, false, false, "ts\tsum\n", 0);
                    keyedExpected[tIdx] = sampleByFixed(filtered, HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0);
                }
                final long[] memLimits = {0, 256 * 1024, 1024 * 1024};

                for (long limitBytes : memLimits) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limitBytes);
                    try {
                        for (int tIdx = 0; tIdx < thresholds.length; tIdx++) {
                            final long threshold = thresholds[tIdx];
                            // Unkeyed streaming SAMPLE BY fits cleanly even under 256 KiB tight memory limit
                            final String unkeyedSql = "SELECT ts, sum(v) FROM sel WHERE v > " + threshold
                                    + " SAMPLE BY 1h ALIGN TO FIRST OBSERVATION";
                            final PlanAnalysis unkeyedEv = assertBatchReturnsWithEvidence(compiler, context, unkeyedSql, unkeyedExpected[tIdx]);
                            Assert.assertEquals(
                                    readMode + " unkeyed limit=" + limitBytes + " threshold=" + threshold + " must not peek residual scan",
                                    0,
                                    unkeyedEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS)
                            );
                            Assert.assertEquals(
                                    readMode + " unkeyed limit=" + limitBytes + " threshold=" + threshold + " opens",
                                    1,
                                    unkeyedEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS)
                            );

                            // Keyed SAMPLE BY + ORDER BY tested under unlimited and 1 MiB limits
                            if (limitBytes != 256 * 1024) {
                                final String keyedSql = "SELECT ts, k, sum(v) FROM sel WHERE v > " + threshold
                                        + " SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k";
                                final PlanAnalysis keyedEv = assertBatchReturnsWithEvidence(compiler, context, keyedSql, keyedExpected[tIdx]);
                                Assert.assertEquals(
                                        readMode + " keyed limit=" + limitBytes + " threshold=" + threshold + " must not peek residual scan",
                                        0,
                                        keyedEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS)
                                );
                                Assert.assertEquals(
                                        readMode + " keyed limit=" + limitBytes + " threshold=" + threshold + " opens",
                                        1,
                                        keyedEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS)
                                );
                            }
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                }
            });
        }
    }

    @Test(timeout = 120_000)
    public void testDeltaPartitionDisablesOriginPeekAcrossReadModes() throws Exception {
        for (String readMode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
            final boolean[] hasDelta = {false};
            assertOnWorkersWithDelta(4, hasDelta, (engine, compiler, context, runtime) -> {
                // Partition 0 starts at epoch 0 (1970-01-01) so DeltaStates.addDelta() marks it active.
                engine.execute("""
                        CREATE TABLE delta_t AS (
                            SELECT (x % 8)::INT k, x v,
                                   timestamp_sequence('1970-01-01T00:13:07.000000Z', 10_000_000) ts
                            FROM long_sequence(40_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY""", context);
                hasDelta[0] = true;
                DeltaStates.addDelta(engine, "delta_t");
                final String deltaExp = sampleByFixed(
                        buildSequence(MicrosFormatUtils.parseTimestamp("1970-01-01T00:13:07.000000Z"), 10_000_000L, 40_000, 8),
                        HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0
                );
                final String sql = "SELECT ts, k, sum(v) FROM delta_t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k";
                final PlanAnalysis ev = assertBatchReturnsWithEvidence(compiler, context, sql, deltaExp);
                Assert.assertEquals(readMode + " delta partition opens", 1, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                Assert.assertEquals(readMode + " delta partition must disable scan origin peek", 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
            });
        }
    }

    @Test(timeout = 120_000)
    public void testJoinSidesAdaptiveWindowAndGuardedInput() throws Exception {
        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("""
                    CREATE TABLE big_sb AS (
                        SELECT (x % 10)::INT k, x v,
                               timestamp_sequence('2024-01-01T00:17:09.000000Z', 10_000_000) ts
                        FROM long_sequence(40_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("CREATE TABLE small_dim AS (SELECT x::INT k, (x * 100)::LONG w FROM long_sequence(100))", context);

            final List<SbRow> bigSbRows = buildSequence(MicrosFormatUtils.parseTimestamp("2024-01-01T00:17:09.000000Z"), 10_000_000L, 40_000, 10);
            final List<long[]> bigUnkeyedBuckets = computeUnkeyedBuckets(bigSbRows, HOUR_US);
            final List<long[]> bigKeyedBuckets = computeKeyedBuckets(bigSbRows, HOUR_US);

            // 1) JoinSides (BuildSide.SMALLER) with asymmetric driver counts (probe = 4, build = 1):
            //    master (small_dim) reports its row count (100 <= FEW_ROWS) so JoinSides builds small_dim on 1 driver
            //    and probes the 4-driver SAMPLE BY ALIGN TO FIRST OBSERVATION slave without clobbering its driver count.
            final String[][] joinSidesQueries = {
                    {"SELECT count(), sum(a.s), sum(b.w) FROM small_dim b "
                            + "JOIN (SELECT ts, sum(v) s FROM big_sb SAMPLE BY 1h ALIGN TO FIRST OBSERVATION) a ON a.s > b.w",
                            expectedJoinSides(bigUnkeyedBuckets, false)},
                    {"SELECT count(), sum(a.s), sum(b.w) FROM small_dim b "
                            + "CROSS JOIN (SELECT ts, sum(v) s FROM big_sb SAMPLE BY 1h ALIGN TO FIRST OBSERVATION) a",
                            expectedJoinSides(bigUnkeyedBuckets, true)},
            };
            for (String[] entry : joinSidesQueries) {
                final String sql = entry[0];
                final String plan = rows(compiler, context, "EXPLAIN " + sql);
                TestUtils.assertContains("expected JoinSides BuildSide.SMALLER in plan:\n" + plan,
                        plan, "builds the input that reports fewer rows");
                final PlanAnalysis ev = assertBatchReturnsWithEvidence(compiler, context, sql, entry[1]);
                Assert.assertEquals("JoinSides opens for " + sql, 1, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                Assert.assertEquals("JoinSides peeks for " + sql, 1, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                Assert.assertEquals("JoinSides waits for " + sql, 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
            }

            // 2) AdaptiveWindowInput over SAMPLE BY ALIGN TO FIRST OBSERVATION in both streamed (!isStored) and stored (isStored) modes
            final String winSql = "SELECT ts, s, avg(s) OVER (ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) a "
                    + "FROM (SELECT ts, sum(v) s FROM big_sb SAMPLE BY 1h ALIGN TO FIRST OBSERVATION)";
            final String winExpected = expectedAvg5Preceding(bigUnkeyedBuckets);
            for (long threshold : new long[]{1_000_000, 10}) {
                engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(threshold);
                try {
                    final PlanAnalysis ev = assertBatchReturnsWithEvidence(compiler, context, winSql, winExpected);
                    Assert.assertEquals("AdaptiveWindow threshold=" + threshold + " opens", 1, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                    Assert.assertEquals("AdaptiveWindow threshold=" + threshold + " peeks", 1, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                    Assert.assertEquals("AdaptiveWindow threshold=" + threshold + " waits", 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
                } finally {
                    engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
                }
            }

            // 3) GuardedInput (EitherInput / Conditional Filter) flipping between filtered and unfiltered branches
            //    while joined with a parallel SAMPLE BY ALIGN TO FIRST OBSERVATION, plus guarded_filter over SAMPLE BY.
            engine.execute("""
                    CREATE TABLE g_right AS (
                        SELECT (x % 10)::INT k, (x * 3)::LONG w,
                               timestamp_sequence('2024-01-01T00:00:00.000000Z', 60_000_000) ts
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            final String guardedSql = "SELECT a.ts, a.k, a.s, count(b.w) c FROM "
                    + "(SELECT ts, k, sum(v) s FROM big_sb SAMPLE BY 1h ALIGN TO FIRST OBSERVATION) a "
                    + "LEFT JOIN g_right b ON a.k = b.k WHERE b.ts >= $1 "
                    + "GROUP BY a.ts, a.k, a.s ORDER BY a.ts, a.k";
            final BindVariableService binds = context.getBindVariableService();
            binds.clear();
            binds.setStr(0, "2024-01-03T00:00:00.000000Z");
            final String guardedPlan = rows(compiler, context, "EXPLAIN " + guardedSql);
            TestUtils.assertContains("expected Conditional Filter (GuardedInput) in plan:\n" + guardedPlan,
                    guardedPlan, "Conditional Filter");

            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(guardedSql, context).getRecordCursorFactory()) {
                final String[] tsBounds = {"2024-01-03T00:00:00.000000Z", null, "2024-01-02T00:00:00.000000Z", null};
                for (String bound : tsBounds) {
                    binds.clear();
                    binds.setStr(0, bound);
                    final String expected = expectedGuardedJoin(bigKeyedBuckets, bound);
                    context.setQueryEngine(QueryEngine.BATCH);
                    final PlanAnalysis ev = PlanAnalysis.forMetrics();
                    final String actual = rowsWithEvidence(factory, context, ev);
                    TestUtils.assertEquals("GuardedInput bound=" + bound, expected, actual);
                    Assert.assertEquals("GuardedInput SAMPLE BY opens bound=" + bound, 1, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                    Assert.assertEquals("GuardedInput SAMPLE BY peeks bound=" + bound, 1, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                    Assert.assertEquals("GuardedInput SAMPLE BY waits bound=" + bound, 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
                }
            }

            // Guarded filter over SAMPLE BY flipping between filtered and unfiltered executions on the same factory
            engine.execute("CREATE TABLE g_left AS (SELECT (x - 1)::INT k FROM long_sequence(12))", context);
            final String guardedFilterSql = "SELECT l.k, r.ts, r.s FROM g_left l LEFT JOIN "
                    + "(SELECT ts, k, sum(v) s FROM big_sb SAMPLE BY 1h ALIGN TO FIRST OBSERVATION) r "
                    + "ON l.k = r.k WHERE r.k >= $1 ORDER BY l.k, r.ts";
            binds.clear();
            binds.setInt(0, 5);
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(guardedFilterSql, context).getRecordCursorFactory()) {
                for (int val : new int[]{5, Integer.MIN_VALUE, 7, Integer.MIN_VALUE}) {
                    binds.clear();
                    binds.setInt(0, val);
                    final String expected = expectedGuardedFilter(bigKeyedBuckets, val);
                    context.setQueryEngine(QueryEngine.BATCH);
                    final PlanAnalysis ev = PlanAnalysis.forMetrics();
                    final String actual = rowsWithEvidence(factory, context, ev);
                    TestUtils.assertEquals("guarded_filter bind=" + val, expected, actual);
                    Assert.assertEquals("guarded_filter SAMPLE BY opens", 1, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                    Assert.assertEquals("guarded_filter SAMPLE BY peeks", 1, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                    Assert.assertEquals("guarded_filter SAMPLE BY waits", 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
                }
            }
        });
    }

    @Test(timeout = 120_000)
    public void testTier2EarlyCloseAndTier3FailureRecovery() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4_096);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 2_048);

        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            engine.execute("""
                    CREATE TABLE rec AS (
                        SELECT (x % 8)::INT k, x v,
                               timestamp_sequence('2024-01-01T00:05:11.000000Z', 10_000_000) ts
                        FROM long_sequence(43_200)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            final List<SbRow> recRows = buildSequence(MicrosFormatUtils.parseTimestamp("2024-01-01T00:05:11.000000Z"), 10_000_000L, 43_200, 8);
            final List<SbRow> recFromJan2 = filterTs(recRows, MicrosFormatUtils.parseTimestamp("2024-01-02T03:25:00.000000Z"), Long.MAX_VALUE);

            // 1) Tier 2 peekedFrame early close (close cursor after 1 row, then reopen same factory for full read)
            final String tier2StreamingSql = "SELECT ts, sum(v) s FROM rec WHERE ts >= '2024-01-02T03:25:00Z' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION";
            final String tier2Expected = sampleByFixed(recFromJan2, HOUR_US, true, Numbers.LONG_NULL, false, false, false, false, "ts\ts\n", 0);
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(tier2StreamingSql, context).getRecordCursorFactory()) {
                // Early close after reading a single row
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                }
                // Full reopen on the same factory must see every row with zero drops/duplicates
                final PlanAnalysis ev = PlanAnalysis.forMetrics();
                final String actual = rowsWithEvidenceAndToTop(factory, context, ev);
                TestUtils.assertEquals("Tier 2 reopen after early close", tier2Expected, actual);
                Assert.assertEquals("Tier 2 reopen opens", 1, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                Assert.assertEquals("Tier 2 reopen peeks", 1, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                Assert.assertEquals("Tier 2 reopen waits", 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
            }

            // Tier 2 mid-table interval with LIMIT 1
            final PlanAnalysis lim1Ev = assertBatchReturnsWithEvidence(
                    compiler, context,
                    "SELECT ts, sum(v) s FROM rec WHERE ts >= '2024-01-02T03:25:00Z' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION LIMIT 1",
                    sampleByFixed(recFromJan2, HOUR_US, true, Numbers.LONG_NULL, false, false, false, false, "ts\ts\n", 1)
            );
            Assert.assertEquals("Tier 2 LIMIT 1 peeks", 1, lim1Ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
            Assert.assertEquals("Tier 2 LIMIT 1 waits", 0, lim1Ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));

            // 2) Tier 3 cancellation and OOM failure followed by clean reuse of the same compiled factory
            final String tier3Sql = "SELECT ts, k, sum(v) FROM rec WHERE v > 20_000 SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k";
            final String tier3Expected = sampleByFixed(recRows.subList(20_000, recRows.size()), HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0);
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(tier3Sql, context).getRecordCursorFactory()) {
                // 2a) Cancellation failure -> verify error, then reset and reuse factory cleanly
                final SqlExecutionCircuitBreaker savedBreaker = context.getCircuitBreaker();
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                ((SqlExecutionContextImpl) context).with(breaker);
                try {
                    final CairoException cancelEx = Assert.assertThrows(CairoException.class, () -> {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            breaker.cancel();
                            while (cursor.hasNext()) {
                                // consume until interrupted
                            }
                        }
                    });
                    Assert.assertTrue("expected interruption error, got: " + cancelEx.getFlyweightMessage(), cancelEx.isInterruption());
                    breaker.reset();
                    final PlanAnalysis afterCancelEv = PlanAnalysis.forMetrics();
                    TestUtils.assertEquals("Tier 3 reuse after cancel", tier3Expected, rowsWithEvidence(factory, context, afterCancelEv));
                    Assert.assertEquals("Tier 3 reuse after cancel opens", 1, afterCancelEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                    Assert.assertEquals("Tier 3 reuse after cancel peeks", 0, afterCancelEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                } finally {
                    ((SqlExecutionContextImpl) context).with(savedBreaker);
                }

                // 2b) OOM failure under 4 KiB memory limit -> verify error, lift limit, reuse factory cleanly
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4 * 1024);
                try {
                    final CairoException oomEx = Assert.assertThrows(CairoException.class, () -> rows(factory, context));
                    TestUtils.assertContains(oomEx.getFlyweightMessage(), "memory limit exceeded");
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                final PlanAnalysis afterOomEv = PlanAnalysis.forMetrics();
                TestUtils.assertEquals("Tier 3 reuse after OOM", tier3Expected, rowsWithEvidence(factory, context, afterOomEv));
                Assert.assertEquals("Tier 3 reuse after OOM opens", 1, afterOomEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                Assert.assertEquals("Tier 3 reuse after OOM peeks", 0, afterOomEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
            }
        });
    }

    @Test(timeout = 120_000)
    public void testTimestampNsParquetTier2AndDisabledParquetStatistics() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4_096);

        assertOnWorkers(4, (engine, compiler, context, runtime) -> {
            // 1) Multi-day TIMESTAMP_NS Parquet table (8_640 rows/day, 43_200 rows total)
            engine.execute("""
                    CREATE TABLE mid_pq_ns AS (
                        SELECT (x % 10)::INT k, x v,
                               timestamp_sequence_ns('2024-01-01T00:03:07.123456789Z'::TIMESTAMP_NS, 10_000_000_000L) ts
                        FROM long_sequence(43_200)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("ALTER TABLE mid_pq_ns CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);

            final List<SbRow> nsMidRows = buildSequence(NanosFormatUtils.parseNSecUTC("2024-01-01T00:03:07.123456789Z"), 10_000_000_000L, 43_200, 10);
            final String nsRg0Exp = sampleByFixed(
                    filterTs(nsMidRows, NanosFormatUtils.parseNSecUTC("2024-01-02T00:00:00.000000000Z"), Long.MAX_VALUE),
                    HOUR_NS, true, Numbers.LONG_NULL, true, false, false, true, "ts\tk\tsum\n", 0
            );
            final String nsMidRgExp = sampleByFixed(
                    filterTs(nsMidRows, NanosFormatUtils.parseNSecUTC("2024-01-02T03:25:00.000000000Z"), Long.MAX_VALUE),
                    HOUR_NS, true, Numbers.LONG_NULL, true, false, false, true, "ts\tk\tsum\n", 0
            );

            // rgLo == 0 (start of partition 2) -> Tier 2 zero-decode RG-min peek on TIMESTAMP_NS
            final String nsRg0Sql = "SELECT ts, k, sum(v) FROM mid_pq_ns WHERE ts >= '2024-01-02T00:00:00Z'::TIMESTAMP_NS SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k";
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(nsRg0Sql, context).getRecordCursorFactory()) {
                assertFactoryReturns(context, factory, nsRg0Exp, true, 1, 1, 0, "TIMESTAMP_NS Parquet Tier 2 rgLo==0 run 1");
                assertFactoryReturns(context, factory, nsRg0Exp, true, 1, 1, 0, "TIMESTAMP_NS Parquet Tier 2 rgLo==0 run 2");
            }

            // rgLo > 0 (mid-row-group cut) -> clean Tier 3 fallback on TIMESTAMP_NS
            final String nsMidRgSql = "SELECT ts, k, sum(v) FROM mid_pq_ns WHERE ts >= '2024-01-02T03:25:00Z'::TIMESTAMP_NS SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k";
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(nsMidRgSql, context).getRecordCursorFactory()) {
                for (int run = 0; run < 2; run++) {
                    context.setQueryEngine(QueryEngine.BATCH);
                    final PlanAnalysis ev = PlanAnalysis.forMetrics();
                    final String actual = rowsWithEvidenceAndToTop(factory, context, ev);
                    TestUtils.assertEquals("TIMESTAMP_NS Parquet mid-RG run=" + run, nsMidRgExp, actual);
                    Assert.assertEquals("TIMESTAMP_NS Parquet mid-RG opens", 1, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                    Assert.assertEquals("TIMESTAMP_NS Parquet mid-RG peeks", 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                }
            }
        });

        // 2) Parquet with statistics disabled: _pm sidecar still records designated-timestamp min_stat -> Tier 2 peek succeeds
        final String noStatExp = sampleByFixed(
                filterTs(
                        buildSequence(MicrosFormatUtils.parseTimestamp("2024-01-01T00:03:07.000000Z"), 10_000_000L, 43_200, 10),
                        MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z"),
                        Long.MAX_VALUE
                ),
                HOUR_US, true, Numbers.LONG_NULL, true, false, false, false, "ts\tk\tsum\n", 0
        );
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_STATISTICS_ENABLED, "false");
        try {
            assertOnWorkers(4, (engine, compiler, context, runtime) -> {
                engine.execute("""
                        CREATE TABLE mid_pq_nostat AS (
                            SELECT (x % 10)::INT k, x v,
                                   timestamp_sequence('2024-01-01T00:03:07.000000Z', 10_000_000) ts
                            FROM long_sequence(43_200)
                        ) TIMESTAMP(ts) PARTITION BY DAY""", context);
                engine.execute("ALTER TABLE mid_pq_nostat CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);

                final String noStatSql = "SELECT ts, k, sum(v) FROM mid_pq_nostat WHERE ts >= '2024-01-02T00:00:00Z' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k";
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(noStatSql, context).getRecordCursorFactory()) {
                    assertFactoryReturns(context, factory, noStatExp, true, 1, 1, 0, "Parquet statistics=false Tier 2 rgLo==0");
                }
            });
        } finally {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_STATISTICS_ENABLED, "true");
        }
    }

    private static final long HOUR_NS = 3_600_000_000_000L;
    private static final long HOUR_US = 3_600_000_000L;

    private static void appendTimestamp(StringSink sink, long ts, boolean isNano) {
        if (isNano) {
            NanosTimestampDriver.INSTANCE.append(sink, ts);
        } else {
            MicrosTimestampDriver.INSTANCE.append(sink, ts);
        }
    }

    private static void assertBatchReturns(SqlCompiler compiler, SqlExecutionContext context, String sql, String expected) throws SqlException {
        assertBatchReturnsWithEvidence(compiler, context, sql, expected);
    }

    private static PlanAnalysis assertBatchReturnsWithEvidence(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        final PlanAnalysis ev = PlanAnalysis.forMetrics();
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final String actual = rowsWithEvidence(factory, context, ev);
            TestUtils.assertEquals(sql, expected, actual);
        } finally {
            context.setQueryEngine(previousEngine);
        }
        return ev;
    }

    private static void assertFactoryReturns(
            SqlExecutionContext context,
            RecordCursorFactory factory,
            String expected,
            boolean checkToTop,
            long expectedOpens,
            long expectedPeeks,
            long expectedWaits,
            String label
    ) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            final PlanAnalysis ev = PlanAnalysis.forMetrics();
            final String actual = checkToTop ? rowsWithEvidenceAndToTop(factory, context, ev) : rowsWithEvidence(factory, context, ev);
            TestUtils.assertEquals(label, expected, actual);
            Assert.assertEquals(label + " opens", expectedOpens, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
            Assert.assertEquals(label + " peeks", expectedPeeks, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
            Assert.assertEquals(label + " waits", expectedWaits, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static List<SbRow> buildSequence(long startTs, long step, int count, int kMod) {
        final List<SbRow> rows = new ArrayList<>(count);
        for (long x = 1; x <= count; x++) {
            rows.add(new SbRow(startTs + (x - 1) * step, (int) (x % kMod), x, Numbers.LONG_NULL));
        }
        return rows;
    }

    private static List<long[]> computeKeyedBuckets(List<SbRow> rows, long step) {
        final long origin = rows.get(0).ts;
        final TreeMap<Long, TreeMap<Integer, Long>> byBucket = new TreeMap<>();
        for (SbRow r : rows) {
            final long bucket = origin + Math.floorDiv(r.ts - origin, step) * step;
            byBucket.computeIfAbsent(bucket, _ -> new TreeMap<>()).merge(r.k, r.v, Long::sum);
        }
        final List<long[]> out = new ArrayList<>();
        for (Map.Entry<Long, TreeMap<Integer, Long>> be : byBucket.entrySet()) {
            for (Map.Entry<Integer, Long> ke : be.getValue().entrySet()) {
                out.add(new long[]{be.getKey(), ke.getKey(), ke.getValue()});
            }
        }
        return out;
    }

    private static List<long[]> computeUnkeyedBuckets(List<SbRow> rows, long step) {
        final long origin = rows.get(0).ts;
        final TreeMap<Long, Long> byBucket = new TreeMap<>();
        for (SbRow r : rows) {
            final long bucket = origin + Math.floorDiv(r.ts - origin, step) * step;
            byBucket.merge(bucket, r.v, Long::sum);
        }
        final List<long[]> out = new ArrayList<>(byBucket.size());
        for (Map.Entry<Long, Long> e : byBucket.entrySet()) {
            out.add(new long[]{e.getKey(), e.getValue()});
        }
        return out;
    }

    private static String expectedAvg5Preceding(List<long[]> buckets) {
        final StringSink sink = new StringSink();
        sink.put("ts\ts\ta\n");
        for (int i = 0, n = buckets.size(); i < n; i++) {
            final int lo = Math.max(0, i - 5);
            long sum = 0;
            for (int j = lo; j <= i; j++) {
                sum += buckets.get(j)[1];
            }
            MicrosTimestampDriver.INSTANCE.append(sink, buckets.get(i)[0]);
            sink.put('\t').put(buckets.get(i)[1]).put('\t');
            Numbers.append(sink, (double) sum / (i - lo + 1));
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedGuardedFilter(List<long[]> keyedBuckets, int minK) {
        final StringSink sink = new StringSink();
        sink.put("k\tts\ts\n");
        if (minK == Integer.MIN_VALUE) {
            // In QuestDB, NULL >= NULL is true, while non-NULL >= NULL is false.
            // Keys 10 and 11 in g_left have no match in big_sb (k in 0..9), so r.k is NULL.
            sink.put("10\t\tnull\n11\t\tnull\n");
            return sink.toString();
        }
        final List<long[]> filtered = new ArrayList<>();
        for (long[] row : keyedBuckets) {
            if ((int) row[1] >= minK) {
                filtered.add(row);
            }
        }
        filtered.sort((a, b) -> {
            final int cmp = Long.compare(a[1], b[1]);
            return cmp != 0 ? cmp : Long.compare(a[0], b[0]);
        });
        for (long[] row : filtered) {
            sink.put((int) row[1]).put('\t');
            MicrosTimestampDriver.INSTANCE.append(sink, row[0]);
            sink.put('\t').put(row[2]).put('\n');
        }
        return sink.toString();
    }

    private static String expectedGuardedJoin(List<long[]> keyedBuckets, String boundStr) throws Exception {
        final StringSink sink = new StringSink();
        sink.put("ts\tk\ts\tc\n");
        if (boundStr == null) {
            // Every k in 0..9 matches rows in g_right (all with non-NULL b.ts), so post-join b.ts >= NULL rejects all rows.
            return sink.toString();
        }
        final long boundTs = MicrosFormatUtils.parseTimestamp(boundStr);
        final long gBase = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
        final long[] rightCntByK = new long[10];
        for (long x = 1; x <= 5_000; x++) {
            final long ts = gBase + (x - 1) * 60_000_000L;
            if (ts >= boundTs) {
                rightCntByK[(int) (x % 10)]++;
            }
        }
        for (long[] row : keyedBuckets) {
            final long cnt = rightCntByK[(int) row[1]];
            if (cnt > 0) {
                MicrosTimestampDriver.INSTANCE.append(sink, row[0]);
                sink.put('\t').put((int) row[1]).put('\t').put(row[2]).put('\t').put(cnt).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedJoinSides(List<long[]> buckets, boolean isCross) {
        long count = 0;
        long sumA = 0;
        long sumB = 0;
        for (long[] bucket : buckets) {
            final long s = bucket[1];
            for (int x = 1; x <= 100; x++) {
                final long w = x * 100L;
                if (isCross || s > w) {
                    count++;
                    sumA += s;
                    sumB += w;
                }
            }
        }
        return "count\tsum\tsum1\n" + count + '\t' + sumA + '\t' + sumB + '\n';
    }

    private static String expectedUnion2h3h(List<SbRow> rows) {
        final List<long[]> combined = new ArrayList<>();
        combined.addAll(computeUnkeyedBuckets(rows, 2 * HOUR_US));
        combined.addAll(computeUnkeyedBuckets(rows, 3 * HOUR_US));
        combined.sort((a, b) -> {
            final int cmp = Long.compare(a[0], b[0]);
            return cmp != 0 ? cmp : Long.compare(a[1], b[1]);
        });
        final StringSink sink = new StringSink();
        sink.put("ts\ts\n");
        for (long[] row : combined) {
            MicrosTimestampDriver.INSTANCE.append(sink, row[0]);
            sink.put('\t').put(row[1]).put('\n');
        }
        return sink.toString();
    }

    private static List<SbRow> filterTs(List<SbRow> rows, long fromInclusive, long toExclusive) {
        final List<SbRow> out = new ArrayList<>();
        for (SbRow r : rows) {
            if (r.ts >= fromInclusive && r.ts < toExclusive) {
                out.add(r);
            }
        }
        return out;
    }

    private static String sampleByFixed(
            List<SbRow> rows,
            long step,
            boolean firstObs,
            long originOverride,
            boolean keyed,
            boolean withCount,
            boolean withExtra,
            boolean isNano,
            String header,
            int limit
    ) {
        if (rows.isEmpty()) {
            return header;
        }
        final long origin = firstObs ? rows.get(0).ts : (originOverride != Numbers.LONG_NULL ? originOverride : 0L);
        final List<String> lines = new ArrayList<>();
        final StringSink line = new StringSink();
        if (keyed) {
            final TreeMap<Long, TreeMap<Integer, long[]>> map = new TreeMap<>();
            for (SbRow r : rows) {
                final long bucket = origin + Math.floorDiv(r.ts - origin, step) * step;
                final long[] agg = map.computeIfAbsent(bucket, _ -> new TreeMap<>())
                        .computeIfAbsent(r.k, _ -> new long[]{0L, 0L, 0L, 0L});
                agg[0]++;
                agg[1] += r.v;
                if (r.extra != Numbers.LONG_NULL) {
                    agg[2] += r.extra;
                    agg[3] = 1L;
                }
            }
            for (Map.Entry<Long, TreeMap<Integer, long[]>> be : map.entrySet()) {
                for (Map.Entry<Integer, long[]> ke : be.getValue().entrySet()) {
                    line.clear();
                    appendTimestamp(line, be.getKey(), isNano);
                    line.put('\t').put(ke.getKey());
                    final long[] agg = ke.getValue();
                    if (withCount) {
                        line.put('\t').put(agg[0]);
                    }
                    line.put('\t').put(agg[1]);
                    if (withExtra) {
                        line.put('\t');
                        if (agg[3] == 0L) {
                            line.put("null");
                        } else {
                            line.put(agg[2]);
                        }
                    }
                    line.put('\n');
                    lines.add(line.toString());
                }
            }
        } else {
            final TreeMap<Long, long[]> map = new TreeMap<>();
            for (SbRow r : rows) {
                final long bucket = origin + Math.floorDiv(r.ts - origin, step) * step;
                final long[] agg = map.computeIfAbsent(bucket, _ -> new long[]{0L, 0L});
                agg[0]++;
                agg[1] += r.v;
            }
            for (Map.Entry<Long, long[]> be : map.entrySet()) {
                line.clear();
                appendTimestamp(line, be.getKey(), isNano);
                final long[] agg = be.getValue();
                if (withCount) {
                    line.put('\t').put(agg[0]);
                }
                line.put('\t').put(agg[1]).put('\n');
                lines.add(line.toString());
            }
        }

        final int total = lines.size();
        final int lo;
        final int hi;
        if (limit > 0) {
            lo = 0;
            hi = Math.min(limit, total);
        } else if (limit < 0) {
            lo = Math.max(0, total + limit);
            hi = total;
        } else {
            lo = 0;
            hi = total;
        }
        final StringSink out = new StringSink();
        out.put(header);
        for (int i = lo; i < hi; i++) {
            out.put(lines.get(i));
        }
        return out.toString();
    }

    private static String sampleByFixedFillPrev(List<SbRow> rows, long step, long fromTs, long toExclusive) {
        final StringSink sink = new StringSink();
        sink.put("ts\tk\tsum\n");
        if (rows.isEmpty()) {
            return sink.toString();
        }
        final TreeSet<Integer> keys = new TreeSet<>();
        final Map<Long, Map<Integer, Long>> byBucket = new HashMap<>();
        for (SbRow r : rows) {
            keys.add(r.k);
            final long bucket = fromTs + Math.floorDiv(r.ts - fromTs, step) * step;
            byBucket.computeIfAbsent(bucket, _ -> new HashMap<>()).merge(r.k, r.v, Long::sum);
        }
        final Map<Integer, Long> prev = new HashMap<>();
        for (long b = fromTs; b < toExclusive; b += step) {
            final Map<Integer, Long> cur = byBucket.get(b);
            for (Integer k : keys) {
                Long val = cur != null ? cur.get(k) : null;
                if (val != null) {
                    prev.put(k, val);
                } else {
                    val = prev.get(k);
                }
                MicrosTimestampDriver.INSTANCE.append(sink, b);
                sink.put('\t').put(k).put('\t');
                if (val == null) {
                    sink.put("null");
                } else {
                    sink.put(val);
                }
                sink.put('\n');
            }
        }
        return sink.toString();
    }

    private static String sampleByZonedDay(List<SbRow> rows, ZoneId zone) {
        final TreeMap<Long, TreeMap<Integer, Long>> byBucket = new TreeMap<>();
        for (SbRow r : rows) {
            final Instant inst = Instant.ofEpochSecond(Math.floorDiv(r.ts, 1_000_000L), Math.floorMod(r.ts, 1_000_000L) * 1_000L);
            final Instant dayStart = inst.atZone(zone).toLocalDate().atStartOfDay(zone).toInstant();
            final long bucketUs = dayStart.getEpochSecond() * 1_000_000L + dayStart.getNano() / 1_000L;
            byBucket.computeIfAbsent(bucketUs, _ -> new TreeMap<>()).merge(r.k, r.v, Long::sum);
        }
        final StringSink sink = new StringSink();
        sink.put("ts\tk\tsum\n");
        for (Map.Entry<Long, TreeMap<Integer, Long>> be : byBucket.entrySet()) {
            for (Map.Entry<Integer, Long> ke : be.getValue().entrySet()) {
                MicrosTimestampDriver.INSTANCE.append(sink, be.getKey());
                sink.put('\t').put(ke.getKey()).put('\t').put(ke.getValue()).put('\n');
            }
        }
        return sink.toString();
    }

    private void assertOnWorkers(int workers, WorkerTest test) throws Exception {
        assertOnWorkersWithDelta(workers, null, test);
    }

    private void assertOnWorkersWithDelta(int workers, boolean[] hasDelta, WorkerTest test) throws Exception {
        assertMemoryLeak(() -> {
            final String isolatedRoot = temp.newFolder().getAbsolutePath();
            final CairoConfiguration isolatedConfig = new CairoConfigurationWrapper(configuration) {
                @Override
                public @NotNull String getDbRoot() {
                    return isolatedRoot;
                }

                @Override
                public PartitionFrameStateFactory newPartitionFrameStateFactory(TableToken tableToken) {
                    return hasDelta != null && hasDelta[0]
                            ? new DeltaStates(null)
                            : super.newPartitionFrameStateFactory(tableToken);
                }
            };
            final TestWorkerPool pool = new TestWorkerPool("batch-sampleby-first-obs", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> test.run(engine, compiler, context, pool.getFiberRuntime()), isolatedConfig, LOG);
        });
    }

    private static String rows(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        return rowsWithEvidence(factory, context, null);
    }

    private static void drainWal(CairoEngine engine) {
        try (
                ApplyWal2TableJob apply = new ApplyWal2TableJob(engine, 1);
                CheckWalTransactionsJob check = new CheckWalTransactionsJob(engine)
        ) {
            apply.drain(0);
            check.run();
            apply.drain(0);
        }
    }

    private static String rows(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return rowsWithEvidence(factory, context, null);
        } finally {
            context.setQueryEngine(previousEngine);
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

    private static String rowsWithEvidenceAndToTop(RecordCursorFactory factory, SqlExecutionContext context, PlanAnalysis evidence) throws SqlException {
        final StringSink firstPass = new StringSink();
        final StringSink secondPass = new StringSink();
        try (
                BatchMetrics ignored = evidence != null ? BatchMetrics.open(evidence) : null;
                RecordCursor cursor = factory.getCursor(context)
        ) {
            CursorPrinter.println(cursor, factory.getMetadata(), firstPass);
            cursor.toTop();
            CursorPrinter.println(cursor, factory.getMetadata(), secondPass);
        }
        TestUtils.assertEquals("toTop() second pass mismatch", firstPass, secondPass);
        return firstPass.toString();
    }

    private record SbRow(long ts, int k, long v, long extra) {
    }

    @FunctionalInterface
    private interface WorkerTest {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, FiberRuntime runtime) throws Exception;
    }
}
