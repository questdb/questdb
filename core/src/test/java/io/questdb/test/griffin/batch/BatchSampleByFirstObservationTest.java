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
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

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

            // Empty table & 1-row table with forced multi-driver sharing
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                final PlanAnalysis emptyEv = assertMatchesLegacyWithEvidence(
                        compiler, context,
                        "SELECT ts, k, sum(v) FROM empty_t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k"
                );
                Assert.assertEquals("empty table should not peek", 0, emptyEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                Assert.assertEquals("empty table should not wait", 0, emptyEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));

                final PlanAnalysis oneRowEv = assertMatchesLegacyWithEvidence(
                        compiler, context,
                        "SELECT ts, k, sum(v) FROM one_row SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k"
                );
                Assert.assertEquals("1-row table should open once", 1, oneRowEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                Assert.assertEquals("1-row table should seed via O(1) peek", 1, oneRowEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                Assert.assertEquals("1-row table should incur zero waits", 0, oneRowEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));

                // All-NULL timestamps and leading NULL timestamps followed by valid timestamps
                assertMatchesLegacy(
                        compiler, context,
                        "SELECT ts, sum(v) FROM (SELECT NULL::TIMESTAMP ts, x v FROM long_sequence(200)) TIMESTAMP(ts) SAMPLE BY 1h ALIGN TO FIRST OBSERVATION"
                );
                assertMatchesLegacy(
                        compiler, context,
                        "SELECT ts, sum(v) FROM ("
                                + "SELECT CASE WHEN x <= 50 THEN NULL::TIMESTAMP ELSE dateadd('m', x::INT, '2024-01-01T00:19:00'::TIMESTAMP) END ts, x v "
                                + "FROM long_sequence(200)"
                                + ") TIMESTAMP(ts) SAMPLE BY 1h ALIGN TO FIRST OBSERVATION"
                );
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }

            // Computed/shifted timestamp and cast timestamp must NOT peek raw scan timestamp
            final PlanAnalysis shiftedEv = assertMatchesLegacyWithEvidence(
                    compiler, context,
                    "SELECT t, count(), sum(v) FROM (SELECT dateadd('u', 7, ts) t, v FROM t) TIMESTAMP(t) SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY t"
            );
            Assert.assertEquals("shifted timestamp must not peek scan origin", 0, shiftedEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));

            final PlanAnalysis castNsEv = assertMatchesLegacyWithEvidence(
                    compiler, context,
                    "SELECT t, count(), sum(v) FROM (SELECT ts::TIMESTAMP_NS t, v FROM t) TIMESTAMP(t) SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY t"
            );
            Assert.assertEquals("cast TIMESTAMP_NS must not peek raw TIMESTAMP origin", 0, castNsEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));

            // Pure pass-through projection subquery DOES peek scan origin
            final PlanAnalysis projectedEv = assertMatchesLegacyWithEvidence(
                    compiler, context,
                    "SELECT t, k, sum(v) FROM (SELECT ts t, k, v FROM t) TIMESTAMP(t) SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY t, k"
            );
            Assert.assertEquals("pass-through projection should peek scan origin", 1, projectedEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
            Assert.assertEquals("pass-through projection should have zero waits", 0, projectedEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));

            // LIMIT 1, LIMIT 10 (brief delivery / leading driver), and LIMIT -5
            for (String limit : new String[]{"LIMIT 1", "LIMIT 10", "LIMIT -5"}) {
                final PlanAnalysis limEv = assertMatchesLegacyWithEvidence(
                        compiler, context,
                        "SELECT ts, k, sum(v) FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k " + limit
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
                    final String expected = rows(compiler, context, QueryEngine.LEGACY, gatedSql);
                    context.setQueryEngine(QueryEngine.BATCH);
                    final PlanAnalysis gateEv = PlanAnalysis.forMetrics();
                    final String actual = rowsWithEvidence(factory, context, gateEv);
                    TestUtils.assertEquals("gate flag=" + flag, expected, actual);
                    Assert.assertEquals("gated scan must not peek origin", 0, gateEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                }
            }

            // CTE (single-use and shared multi-use)
            assertMatchesLegacy(
                    compiler, context,
                    "WITH base AS (SELECT ts, k, v FROM t) "
                            + "SELECT ts, k, sum(v) FROM base SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k"
            );
            assertMatchesLegacy(
                    compiler, context,
                    "WITH base AS (SELECT ts, k, v FROM t WHERE v <= 20_000) "
                            + "SELECT ts, sum(v) s FROM base SAMPLE BY 2h ALIGN TO FIRST OBSERVATION "
                            + "UNION ALL "
                            + "SELECT ts, sum(v) s FROM base SAMPLE BY 3h ALIGN TO FIRST OBSERVATION "
                            + "ORDER BY ts, s"
            );

            // UNION ALL of two SAMPLE BY ALIGN TO FIRST OBSERVATION branches: both branches seed via O(1) peek
            final PlanAnalysis unionEv = assertMatchesLegacyWithEvidence(
                    compiler, context,
                    "(SELECT ts, sum(v) s FROM t SAMPLE BY 2h ALIGN TO FIRST OBSERVATION) "
                            + "UNION ALL "
                            + "(SELECT ts, sum(v) s FROM t SAMPLE BY 3h ALIGN TO FIRST OBSERVATION) "
                            + "ORDER BY ts, s"
            );
            Assert.assertEquals("UNION ALL of two SAMPLE BY branches should open twice", 2, unionEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
            Assert.assertEquals("UNION ALL of two SAMPLE BY branches should peek twice", 2, unionEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
            Assert.assertEquals("UNION ALL of two SAMPLE BY branches should incur zero waits", 0, unionEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));

            // FILL(PREV), FILL(NULL), FILL(LINEAR) with ALIGN TO FIRST OBSERVATION
            for (String fill : new String[]{"FILL(PREV)", "FILL(NULL)", "FILL(LINEAR)"}) {
                final PlanAnalysis fillEv = assertMatchesLegacyWithEvidence(
                        compiler, context,
                        "SELECT ts, sum(v) s FROM t SAMPLE BY 1h " + fill + " ALIGN TO FIRST OBSERVATION"
                );
                Assert.assertEquals(fill + " should peek scan origin", 1, fillEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                Assert.assertEquals(fill + " should have zero waits", 0, fillEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
            }

            // EXPLAIN: parallel(4) runs multi-worker Sample By; parallel(1) collapses to single-box zero-Gather plan
            final String parallelPlan = rows(compiler, context, QueryEngine.BATCH,
                    "EXPLAIN SELECT ts, k, sum(v) FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k");
            TestUtils.assertContains("expected Sample By in parallel plan:\n" + parallelPlan, parallelPlan, "Sample By");
            TestUtils.assertContains("expected 4 workers in parallel plan:\n" + parallelPlan, parallelPlan, "4");

            final String singleSql = "SELECT /*+ parallel(1) */ ts, k, sum(v) FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k";
            final String singlePlan = rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + singleSql);
            Assert.assertFalse("unexpected Gather in parallel(1) plan:\n" + singlePlan, singlePlan.contains("Gather"));
            final long launchesBefore = runtime.getLaunchCount(LaunchResult.LAUNCHED);
            final PlanAnalysis singleEv = assertMatchesLegacyWithEvidence(compiler, context, singleSql, singleSql.replace("/*+ parallel(1) */ ", ""));
            Assert.assertEquals("parallel(1) must launch 0 fibers", launchesBefore, runtime.getLaunchCount(LaunchResult.LAUNCHED));
            Assert.assertEquals("parallel(1) must not open FirstObservation", 0, singleEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
            Assert.assertEquals("parallel(1) must not peek FirstObservation", 0, singleEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
            Assert.assertEquals("parallel(1) must not wait FirstObservation", 0, singleEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
        });

        // Verify across sharedQueryWorkerCount = 0, 1, and 8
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
                        final PlanAnalysis ev = assertMatchesLegacyWithEvidence(compiler, sqlExecutionContext, sql);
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
                    final PlanAnalysis ev = assertMatchesLegacyWithEvidence(compiler, context, sql);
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

                final String sql = "SELECT ts, k, sum(v) FROM mut SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k";
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // 1) Baseline run + toTop() re-read
                    assertFactoryMatchesLegacy(compiler, context, factory, sql, true, 1, 1, 0, readMode + " baseline");

                    // 2) DROP first partition -> minTimestamp advances to 2024-01-02
                    engine.execute("ALTER TABLE mut DROP PARTITION LIST '2024-01-01'", context);
                    assertFactoryMatchesLegacy(compiler, context, factory, sql, true, 1, 1, 0, readMode + " after DROP PARTITION");

                    // 3) O3 insert BEFORE current minTimestamp -> minTimestamp moves backward
                    engine.execute("INSERT INTO mut VALUES (7, 999999, '2024-01-01T17:23:41.000000Z')", context);
                    assertFactoryMatchesLegacy(compiler, context, factory, sql, true, 1, 1, 0, readMode + " after O3 before minTs");

                    // 4) DETACH first partition -> minTimestamp advances again
                    engine.execute("ALTER TABLE mut DETACH PARTITION LIST '2024-01-01'", context);
                    assertFactoryMatchesLegacy(compiler, context, factory, sql, true, 1, 1, 0, readMode + " after DETACH PARTITION");

                    // 5) TRUNCATE TABLE -> empty table (0 rows, 0 peeks, 0 waits)
                    engine.execute("TRUNCATE TABLE mut", context);
                    assertFactoryMatchesLegacy(compiler, context, factory, sql, false, 0, 0, 0, readMode + " after TRUNCATE");

                    // 6) Single row after TRUNCATE (activeDriverCount == 1 -> 0 opens, 0 peeks, 0 waits)
                    engine.execute("INSERT INTO mut VALUES (3, 77, '2024-01-05T03:07:19.123456Z')", context);
                    assertFactoryMatchesLegacy(compiler, context, factory, sql, false, 0, 0, 0, readMode + " single row after TRUNCATE");

                    // 7) Repopulate large table -> back to multi-driver O(1) peek
                    engine.execute("""
                            INSERT INTO mut
                            SELECT (x % 10)::INT, x, timestamp_sequence('2024-01-06T00:29:05.000000Z', 10_000_000)
                            FROM long_sequence(40_000)""", context);
                    assertFactoryMatchesLegacy(compiler, context, factory, sql, true, 1, 1, 0, readMode + " repopulated");
                }

                // 8) ADD COLUMN after data exists
                engine.execute("ALTER TABLE mut ADD COLUMN extra LONG", context);
                engine.execute("""
                        INSERT INTO mut
                        SELECT (x % 10)::INT, x, timestamp_sequence('2024-01-12T00:05:00.000000Z', 10_000_000), x * 3
                        FROM long_sequence(20_000)""", context);
                final PlanAnalysis addColEv = assertMatchesLegacyWithEvidence(
                        compiler, context,
                        "SELECT ts, k, sum(v), sum(extra) FROM mut SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k"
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

            // Every compile-time calendar/timezone/offset/FROM query must allocate/open/peek/wait ZERO FirstObservation
            final String[] calendarQueries = {
                    "SELECT ts, k, sum(v) FROM dst SAMPLE BY 1h ALIGN TO CALENDAR ORDER BY ts, k",
                    "SELECT ts, k, sum(v) FROM dst SAMPLE BY 1h ALIGN TO CALENDAR WITH OFFSET '00:15' ORDER BY ts, k",
                    "SELECT ts, k, sum(v) FROM dst SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE 'UTC' ORDER BY ts, k",
                    "SELECT ts, k, sum(v) FROM dst SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE '00:00' ORDER BY ts, k",
                    "SELECT ts, k, sum(v) FROM dst SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE '+02:00' ORDER BY ts, k",
                    "SELECT ts, k, sum(v) FROM dst SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE 'America/New_York' ORDER BY ts, k",
                    "SELECT ts, k, sum(v) FROM dst SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'America/New_York' ORDER BY ts, k",
                    "SELECT ts, k, sum(v) FROM dst SAMPLE BY 1h FROM '2024-03-10T00:13:00.000000Z' ORDER BY ts, k",
                    "SELECT ts, k, sum(v) FROM dst SAMPLE BY 1h FROM '2024-03-10T00:13:00.000000Z' TO '2024-03-15T00:00:00.000000Z' FILL(PREV) ORDER BY ts, k",
            };
            for (String sql : calendarQueries) {
                final PlanAnalysis ev = assertMatchesLegacyWithEvidence(compiler, context, sql);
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
                    final String expected = rows(compiler, context, QueryEngine.LEGACY, tzBindSql);
                    context.setQueryEngine(QueryEngine.BATCH);
                    final PlanAnalysis ev = PlanAnalysis.forMetrics();
                    final String actual = rowsWithEvidence(factory, context, ev);
                    TestUtils.assertEquals("tz bind=" + zone, expected, actual);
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

                // Implicit first-observation alignment (no ALIGN TO clause) -> opens=1, peeks=1, waits=0
                final PlanAnalysis implicitFoEv = assertMatchesLegacyWithEvidence(
                        compiler, context,
                        "SELECT ts, k, sum(v) FROM dst_fo SAMPLE BY 1h ORDER BY ts, k"
                );
                Assert.assertEquals("implicit first-obs opens", 1, implicitFoEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                Assert.assertEquals("implicit first-obs peeks", 1, implicitFoEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                Assert.assertEquals("implicit first-obs waits", 0, implicitFoEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));

                // Constant non-null FROM with offset == null -> compile-time FirstObservation elimination (opens=0)
                final PlanAnalysis constFromEv = assertMatchesLegacyWithEvidence(
                        compiler, context,
                        "SELECT ts, k, sum(v) FROM dst_fo SAMPLE BY 1h FROM '2024-03-10T00:13:00.000000Z' ORDER BY ts, k"
                );
                Assert.assertEquals("constant FROM must skip FirstObservation open", 0, constFromEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                Assert.assertEquals("constant FROM must skip FirstObservation peek", 0, constFromEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                Assert.assertEquals("constant FROM must skip FirstObservation wait", 0, constFromEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));

                // Runtime bind variable for FROM with offset == null: SampleByGrid treats any FROM bind as calendar-aligned (even NULL)
                final BindVariableService binds = context.getBindVariableService();
                final String fromBindSql = "SELECT ts, k, sum(v) FROM dst_fo SAMPLE BY 1h FROM $1 ORDER BY ts, k";
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(fromBindSql, context).getRecordCursorFactory()) {
                    final long[] fromValues = {
                            1_710_029_580_000_000L, // 2024-03-10T00:13:00Z
                            Long.MIN_VALUE,         // NULL bind
                            1_710_115_980_000_000L, // 2024-03-11T00:13:00Z
                    };
                    for (long fromTs : fromValues) {
                        binds.clear();
                        binds.setTimestamp(0, fromTs);
                        final String expected = rows(compiler, context, QueryEngine.LEGACY, fromBindSql);
                        context.setQueryEngine(QueryEngine.BATCH);
                        final PlanAnalysis ev = PlanAnalysis.forMetrics();
                        final String actual = rowsWithEvidence(factory, context, ev);
                        TestUtils.assertEquals("from bind=" + fromTs, expected, actual);
                        Assert.assertEquals("FROM bind must skip FirstObservation open", 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                        Assert.assertEquals("FROM bind must skip FirstObservation peek", 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                        Assert.assertEquals("FROM bind must skip FirstObservation wait", 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
                    }
                }

                // Constant CAST(NULL AS TIMESTAMP) for FROM with offset == null -> first observation aligned
                // (SampleByBinder attaches a FROM range comparison filter, so FirstObservation opens via Tier 3)
                final PlanAnalysis nullFromEv = assertMatchesLegacyWithEvidence(
                        compiler, context,
                        "SELECT ts, k, sum(v) FROM dst_fo SAMPLE BY 1h FROM CAST(NULL AS TIMESTAMP) ORDER BY ts, k"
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

                final String[] queries = {
                        // Unfiltered keyed & unkeyed
                        "SELECT ts, k, sum(v) FROM t_native SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                        "SELECT ts, count(), sum(v) FROM t_native SAMPLE BY 2h ALIGN TO FIRST OBSERVATION",
                        // Interval covering minTimestamp (single and intrinsic multi-interval with leading empty interval)
                        "SELECT ts, k, sum(v) FROM t_native WHERE ts >= '2024-01-01T00:00:00.000000Z' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                        "SELECT ts, k, sum(v) FROM t_native WHERE ts BETWEEN '2023-12-31T00:00:00Z' AND '2024-01-03T00:00:00Z' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                        "SELECT ts, k, sum(v) FROM t_native WHERE ts IN '2023-01-01' OR ts IN '2024-01-01' OR ts IN '2024-01-03' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                        // WAL table
                        "SELECT ts, k, sum(v) FROM t_wal SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                        // Parquet table
                        "SELECT ts, k, sum(v) FROM t_pq SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                        "SELECT ts, k, sum(v) FROM t_pq WHERE ts >= '2024-01-01T00:00:00Z' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                        // Non-partitioned table
                        "SELECT ts, k, sum(v) FROM t_unpart SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                        // Nanosecond TIMESTAMP_NS (mixed Parquet + native)
                        "SELECT ts, k, sum(v) FROM t_ns SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                };

                for (String sql : queries) {
                    final PlanAnalysis ev = assertMatchesLegacyWithEvidence(compiler, context, sql);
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

            // Mid-table native interval inside partition 0 (partitionLo > 0), inside partition 1, and intrinsic multi-interval
            final String[] nativeTier2Queries = {
                    "SELECT ts, k, sum(v) FROM mid_nat WHERE ts >= '2024-01-01T06:17:00Z' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                    "SELECT ts, k, sum(v) FROM mid_nat WHERE ts >= '2024-01-02T03:25:00Z' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                    "SELECT ts, k, sum(v) FROM mid_nat WHERE ts IN '2024-01-02' OR ts IN '2024-01-04' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
            };
            for (String sql : nativeTier2Queries) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // Run twice + toTop() inside assertFactoryMatchesLegacy to guarantee peekedFrame is consumed once and reset cleanly
                    assertFactoryMatchesLegacy(compiler, context, factory, sql, true, 1, 1, 0, "native Tier 2 run 1: " + sql);
                    assertFactoryMatchesLegacy(compiler, context, factory, sql, true, 1, 1, 0, "native Tier 2 run 2: " + sql);
                }
            }

            // Disjoint BETWEEN OR extracts into intrinsic multi-intervals with no residual filter -> uses Tier 2 peek (peeks == 1)
            final PlanAnalysis disjointBetweenEv = assertMatchesLegacyWithEvidence(
                    compiler, context,
                    "SELECT ts, k, sum(v) FROM mid_nat WHERE (ts BETWEEN '2024-01-01T04:11:00Z' AND '2024-01-01T22:00:00Z') OR (ts BETWEEN '2024-01-03T01:00:00Z' AND '2024-01-05T00:00:00Z') SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k"
            );
            Assert.assertEquals("disjoint BETWEEN OR extracts intrinsic intervals and peeks scan origin", 1, disjointBetweenEv.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));

            // A genuine residual OR filter (mixing a non-timestamp predicate) must safely skip scan peek (peeks == 0)
            final PlanAnalysis residualOrEv = assertMatchesLegacyWithEvidence(
                    compiler, context,
                    "SELECT ts, k, sum(v) FROM mid_nat WHERE (ts BETWEEN '2024-01-01T04:11:00Z' AND '2024-01-01T22:00:00Z') OR k = 5 SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k"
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
                    assertFactoryMatchesLegacy(compiler, context, factory, emptyIntervalSql, true, 0, 0, 0, "empty interval: " + emptyIntervalSql);
                }
            }

            // Parquet partition 2 start boundary -> rgLo == 0 -> Tier 2 zero-decode RG-min peek!
            final String pqRg0Sql = "SELECT ts, k, sum(v) FROM mid_pq WHERE ts >= '2024-01-02T00:00:00Z' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k";
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(pqRg0Sql, context).getRecordCursorFactory()) {
                assertFactoryMatchesLegacy(compiler, context, factory, pqRg0Sql, true, 1, 1, 0, "Parquet Tier 2 rgLo==0 run 1");
                assertFactoryMatchesLegacy(compiler, context, factory, pqRg0Sql, true, 1, 1, 0, "Parquet Tier 2 rgLo==0 run 2");
            }

            // Parquet mid-row-group cut (rgLo > 0) -> cleanly falls back to Tier 3 (peeks == 0), exact results across reuse + toTop()
            final String pqMidRgSql = "SELECT ts, k, sum(v) FROM mid_pq WHERE ts >= '2024-01-02T03:25:00Z' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k";
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(pqMidRgSql, context).getRecordCursorFactory()) {
                final String expected = rows(compiler, context, QueryEngine.LEGACY, pqMidRgSql);
                for (int run = 0; run < 2; run++) {
                    context.setQueryEngine(QueryEngine.BATCH);
                    final PlanAnalysis ev = PlanAnalysis.forMetrics();
                    final String actual = rowsWithEvidenceAndToTop(factory, context, ev);
                    TestUtils.assertEquals("Parquet mid-RG run=" + run, expected, actual);
                    Assert.assertEquals("Parquet mid-RG opens", 1, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                    Assert.assertEquals("Parquet mid-RG must not use Tier 2 peek", 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                }
            }
        });

        // 2) io and direct_io modes: mid-table interval never blocks open() -> falls back to Tier 3 cleanly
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
                final PlanAnalysis ev = assertMatchesLegacyWithEvidence(compiler, context, sql);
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
                final long[] thresholds = {5_000, 20_000, 70_000, 100_000};
                final long[] memLimits = {0, 256 * 1024, 1024 * 1024};

                for (long limitBytes : memLimits) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limitBytes);
                    try {
                        for (long threshold : thresholds) {
                            // Unkeyed streaming SAMPLE BY fits cleanly even under 256 KiB tight memory limit
                            final String unkeyedSql = "SELECT ts, sum(v) FROM sel WHERE v > " + threshold
                                    + " SAMPLE BY 1h ALIGN TO FIRST OBSERVATION";
                            final PlanAnalysis unkeyedEv = assertMatchesLegacyWithEvidence(compiler, context, unkeyedSql);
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
                                final PlanAnalysis keyedEv = assertMatchesLegacyWithEvidence(compiler, context, keyedSql);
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
                final String sql = "SELECT ts, k, sum(v) FROM delta_t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k";
                final PlanAnalysis ev = assertMatchesLegacyWithEvidence(compiler, context, sql);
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

            // 1) JoinSides (BuildSide.SMALLER) with asymmetric driver counts (probe = 4, build = 1):
            //    master (small_dim) reports its row count (100 <= FEW_ROWS) so JoinSides builds small_dim on 1 driver
            //    and probes the 4-driver SAMPLE BY ALIGN TO FIRST OBSERVATION slave without clobbering its driver count.
            final String[] joinSidesQueries = {
                    "SELECT count(), sum(a.s), sum(b.w) FROM small_dim b "
                            + "JOIN (SELECT ts, sum(v) s FROM big_sb SAMPLE BY 1h ALIGN TO FIRST OBSERVATION) a ON a.s > b.w",
                    "SELECT count(), sum(a.s), sum(b.w) FROM small_dim b "
                            + "CROSS JOIN (SELECT ts, sum(v) s FROM big_sb SAMPLE BY 1h ALIGN TO FIRST OBSERVATION) a",
            };
            for (String sql : joinSidesQueries) {
                final String plan = rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + sql);
                TestUtils.assertContains("expected JoinSides BuildSide.SMALLER in plan:\n" + plan,
                        plan, "builds the input that reports fewer rows");
                final PlanAnalysis ev = assertMatchesLegacyWithEvidence(compiler, context, sql);
                Assert.assertEquals("JoinSides opens for " + sql, 1, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                Assert.assertEquals("JoinSides peeks for " + sql, 1, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                Assert.assertEquals("JoinSides waits for " + sql, 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
            }

            // 2) AdaptiveWindowInput over SAMPLE BY ALIGN TO FIRST OBSERVATION in both streamed (!isStored) and stored (isStored) modes
            final String winSql = "SELECT ts, s, avg(s) OVER (ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) a "
                    + "FROM (SELECT ts, sum(v) s FROM big_sb SAMPLE BY 1h ALIGN TO FIRST OBSERVATION)";
            for (long threshold : new long[]{1_000_000, 10}) {
                engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(threshold);
                try {
                    final PlanAnalysis ev = assertMatchesLegacyWithEvidence(compiler, context, winSql);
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
            final String guardedPlan = rows(compiler, context, QueryEngine.BATCH, "EXPLAIN " + guardedSql);
            TestUtils.assertContains("expected Conditional Filter (GuardedInput) in plan:\n" + guardedPlan,
                    guardedPlan, "Conditional Filter");

            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(guardedSql, context).getRecordCursorFactory()) {
                final String[] tsBounds = {"2024-01-03T00:00:00.000000Z", null, "2024-01-02T00:00:00.000000Z", null};
                for (String bound : tsBounds) {
                    binds.clear();
                    binds.setStr(0, bound);
                    final String expected = rows(compiler, context, QueryEngine.LEGACY, guardedSql);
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
                    final String expected = rows(compiler, context, QueryEngine.LEGACY, guardedFilterSql);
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

            // 1) Tier 2 peekedFrame early close (close cursor after 1 row, then reopen same factory for full read)
            final String tier2StreamingSql = "SELECT ts, sum(v) s FROM rec WHERE ts >= '2024-01-02T03:25:00Z' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION";
            final String tier2Expected = rows(compiler, context, QueryEngine.LEGACY, tier2StreamingSql);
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
            final PlanAnalysis lim1Ev = assertMatchesLegacyWithEvidence(
                    compiler, context,
                    "SELECT ts, sum(v) s FROM rec WHERE ts >= '2024-01-02T03:25:00Z' SAMPLE BY 1h ALIGN TO FIRST OBSERVATION LIMIT 1"
            );
            Assert.assertEquals("Tier 2 LIMIT 1 peeks", 1, lim1Ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
            Assert.assertEquals("Tier 2 LIMIT 1 waits", 0, lim1Ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));

            // 2) Tier 3 cancellation and OOM failure followed by clean reuse of the same compiled factory
            final String tier3Sql = "SELECT ts, k, sum(v) FROM rec WHERE v > 20_000 SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k";
            final String tier3Expected = rows(compiler, context, QueryEngine.LEGACY, tier3Sql);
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

            // rgLo == 0 (start of partition 2) -> Tier 2 zero-decode RG-min peek on TIMESTAMP_NS
            final String nsRg0Sql = "SELECT ts, k, sum(v) FROM mid_pq_ns WHERE ts >= '2024-01-02T00:00:00Z'::TIMESTAMP_NS SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k";
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(nsRg0Sql, context).getRecordCursorFactory()) {
                assertFactoryMatchesLegacy(compiler, context, factory, nsRg0Sql, true, 1, 1, 0, "TIMESTAMP_NS Parquet Tier 2 rgLo==0 run 1");
                assertFactoryMatchesLegacy(compiler, context, factory, nsRg0Sql, true, 1, 1, 0, "TIMESTAMP_NS Parquet Tier 2 rgLo==0 run 2");
            }

            // rgLo > 0 (mid-row-group cut) -> clean Tier 3 fallback on TIMESTAMP_NS
            final String nsMidRgSql = "SELECT ts, k, sum(v) FROM mid_pq_ns WHERE ts >= '2024-01-02T03:25:00Z'::TIMESTAMP_NS SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k";
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(nsMidRgSql, context).getRecordCursorFactory()) {
                final String expected = rows(compiler, context, QueryEngine.LEGACY, nsMidRgSql);
                for (int run = 0; run < 2; run++) {
                    context.setQueryEngine(QueryEngine.BATCH);
                    final PlanAnalysis ev = PlanAnalysis.forMetrics();
                    final String actual = rowsWithEvidenceAndToTop(factory, context, ev);
                    TestUtils.assertEquals("TIMESTAMP_NS Parquet mid-RG run=" + run, expected, actual);
                    Assert.assertEquals("TIMESTAMP_NS Parquet mid-RG opens", 1, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
                    Assert.assertEquals("TIMESTAMP_NS Parquet mid-RG peeks", 0, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
                }
            }
        });

        // 2) Parquet with statistics disabled: _pm sidecar still records designated-timestamp min_stat -> Tier 2 peek succeeds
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
                    assertFactoryMatchesLegacy(compiler, context, factory, noStatSql, true, 1, 1, 0, "Parquet statistics=false Tier 2 rgLo==0");
                }
            });
        } finally {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_STATISTICS_ENABLED, "true");
        }
    }

    private static void assertFactoryMatchesLegacy(
            SqlCompiler compiler,
            SqlExecutionContext context,
            RecordCursorFactory factory,
            String sql,
            boolean checkToTop,
            long expectedOpens,
            long expectedPeeks,
            long expectedWaits,
            String label
    ) throws SqlException {
        final String expected = rows(compiler, context, QueryEngine.LEGACY, sql);
        context.setQueryEngine(QueryEngine.BATCH);
        final PlanAnalysis ev = PlanAnalysis.forMetrics();
        final String actual = checkToTop ? rowsWithEvidenceAndToTop(factory, context, ev) : rowsWithEvidence(factory, context, ev);
        TestUtils.assertEquals(label, expected, actual);
        Assert.assertEquals(label + " opens", expectedOpens, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_OPENS));
        Assert.assertEquals(label + " peeks", expectedPeeks, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_PEEKS));
        Assert.assertEquals(label + " waits", expectedWaits, ev.getMetric(PlanAnalysis.Metric.FIRST_OBSERVATION_WAITS));
    }

    private static void assertMatchesLegacy(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        assertMatchesLegacyWithEvidence(compiler, context, sql, sql);
    }

    private static PlanAnalysis assertMatchesLegacyWithEvidence(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        return assertMatchesLegacyWithEvidence(compiler, context, sql, sql);
    }

    private static PlanAnalysis assertMatchesLegacyWithEvidence(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String batchSql,
            String legacySql
    ) throws SqlException {
        final String expected = rows(compiler, context, QueryEngine.LEGACY, legacySql);
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        final PlanAnalysis ev = PlanAnalysis.forMetrics();
        try (RecordCursorFactory factory = compiler.compile(batchSql, context).getRecordCursorFactory()) {
            final String actual = rowsWithEvidence(factory, context, ev);
            TestUtils.assertEquals(batchSql, expected, actual);
        } finally {
            context.setQueryEngine(previousEngine);
        }
        return ev;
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

    @FunctionalInterface
    private interface WorkerTest {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, FiberRuntime runtime) throws Exception;
    }
}
