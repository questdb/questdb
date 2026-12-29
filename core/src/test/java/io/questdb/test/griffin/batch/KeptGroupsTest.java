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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.PlanAnalysis.Metric;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;

/**
 * The hash and the stream GROUP BY keep small objects from one execution of a factory to the next.
 */
public class KeptGroupsTest extends AbstractKeptMemoryTest {
    public KeptGroupsTest() {
        super(
                false,
                "SELECT count(*) c, sum(v) s, min(v) lo, max(w) hi FROM t WHERE v <= $1::LONG",
                "SELECT count_distinct(v) d, string_agg(w, ',') t FROM t WHERE v <= $1::LONG AND v % 100 = 1",
                "SELECT k, count(*) c, sum(v) s FROM t WHERE v <= $1::LONG GROUP BY k",
                "SELECT v / 2 k, count(*) c, sum(v) s FROM t WHERE v <= $1::LONG GROUP BY k",
                "SELECT w, first(v) f, last(v) l, max(w) hi FROM t WHERE v <= $1::LONG GROUP BY w",
                "SELECT k, w, count_distinct(v) d, mode(k) m FROM t WHERE v <= $1::LONG GROUP BY k, w",
                "SELECT s, count(*) c FROM t WHERE v <= $1::LONG GROUP BY s",
                "SELECT k, s, sum(v) t FROM t WHERE v <= $1::LONG GROUP BY GROUPING SETS ((k), (s), ())",
                "SELECT DISTINCT k, s FROM t WHERE v <= $1::LONG",
                "SELECT ts, count(*) c, sum(v) s FROM t WHERE v <= $1::LONG GROUP BY ts",
                "SELECT timestamp_floor('1m', ts) m, first(v) f, max(w) hi FROM t WHERE v <= $1::LONG GROUP BY m",
                "SELECT timestamp_floor('1h', ts) h, w, count(*) c, string_agg(s, ',') a FROM t WHERE v <= $1::LONG GROUP BY h, w"
        );
    }

    /**
     * A LIMIT ends an execution whose groups are read in part, or found in part where the rows arrive in the order of the
     * key. Any of the groups may pass it.
     */
    @Test
    public void testLimitEndsTheExecution() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final String[] queries = {
                "SELECT v / 2 k, count(*) c, sum(v) s FROM t WHERE v <= $1::LONG GROUP BY k",
                "SELECT k, w, count_distinct(v) d, mode(k) m FROM t WHERE v <= $1::LONG GROUP BY k, w",
                "SELECT ts, count(*) c, sum(v) s FROM t WHERE v <= $1::LONG GROUP BY ts",
                "SELECT ts, w, string_agg(s, ',') a FROM t WHERE v <= $1::LONG GROUP BY ts, w",
        };
        assertOnWorkers((engine, compiler, context) -> {
            final long[] rows = {1, 1_000, 50_000};
            final long[] limits = {1, 7, 3_000, 100_000};
            for (String sql : queries) {
                final ObjList<List<String>> expected = new ObjList<>();
                for (long count : rows) {
                    expected.add(Arrays.asList(legacyRows(sql, count, compiler, context).split("\n")));
                }
                final long before = operatorMemory();
                try (RecordCursorFactory factory = compile(sql + " LIMIT $2::LONG", compiler, context)) {
                    final long compiled = idleMemory();
                    for (int i = 0; i < 24; i++) {
                        final int size = rnd.nextInt(rows.length);
                        final long limit = limits[rnd.nextInt(limits.length)];
                        engine.getBatchTestHooks().setSmallDataShared(rnd.nextBoolean());
                        context.getBindVariableService().setLong(0, rows[size]);
                        context.getBindVariableService().setLong(1, limit);
                        final List<String> all = expected.getQuick(size);
                        final List<String> passed = Arrays.asList(rows(factory, context).split("\n"));
                        Assert.assertEquals(sql, Math.min(limit, all.size()), passed.size());
                        Assert.assertTrue(sql + ", rows=" + rows[size] + ", limit=" + limit, new HashSet<>(all).containsAll(passed));
                        Assert.assertEquals(sql, passed.size(), new HashSet<>(passed).size());
                        final long idle = idleMemory() - compiled;
                        Assert.assertTrue(sql + ", idle=" + idle, idle <= MAX_IDLE_BYTES);
                    }
                }
                Assert.assertEquals(sql, before, operatorMemory());
            }
        });
    }

    /**
     * A driver that leads the others to the end of the input hands them no bucket: the later executions make no copy of one,
     * however many morsels it reads.
     */
    @Test
    public void testLeadingDriverHandsOverNoBucket() throws Exception {
        Assume.assumeFalse("no driver leads others where its reads wait for a device", configuration.getBatchReadMode().isExplicit());
        assertOnWorkers((engine, compiler, context) -> {
            // the time in which the first driver reads alone does not pass
            setCurrentMicros(0);
            // 28 partitions of 720 rows, so that a driver keeps all of its lists
            engine.execute("CREATE TABLE b AS (SELECT (x % 3)::INT k, x v, timestamp_sequence(0, 5_000_000) ts FROM long_sequence(20_160)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            for (String sql : new String[]{
                    "SELECT ts, sum(v) s FROM b SAMPLE BY 7h",
                    "SELECT ts, k, sum(v) s FROM b SAMPLE BY 7h",
            }) {
                final String expected = legacyRows(sql, 0, compiler, context);
                try (RecordCursorFactory factory = compile(sql, compiler, context)) {
                    for (int i = 0; i < 5; i++) {
                        final PlanAnalysis evidence = PlanAnalysis.forMetrics();
                        final long before = Unsafe.getMallocCount() + Unsafe.getReallocCount();
                        final String actual = rowsWithEvidence(factory, context, evidence);
                        final long allocations = Unsafe.getMallocCount() + Unsafe.getReallocCount() - before;
                        Assert.assertEquals(sql, expected, actual);
                        Assert.assertEquals(sql, 1, evidence.getMetric(Metric.ACTIVE_DRIVERS));
                        // 28 partitions, and the last bucket
                        Assert.assertTrue(sql + ", morsels=" + evidence.getMetric(Metric.MORSELS), evidence.getMetric(Metric.MORSELS) > 28);
                        if (i > 1) {
                            Assert.assertEquals(sql, 0, allocations);
                        }
                    }
                }
            }
        });
    }

    /**
     * The groups of a query of few rows leave room for its order, so that the later executions make neither.
     */
    @Test
    public void testTheGroupsLeaveRoomForTheOrder() throws Exception {
        // hash groups, the sort, the output batches of both, the fetch reader, and the native fetch struct stay kept
        final boolean isExplicitIo = configuration.getBatchReadMode().isExplicit();
        final String sql = "SELECT k, count(*) c FROM f GROUP BY k ORDER BY k";
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE f AS (SELECT * FROM t LIMIT 5)", context);
            final String expected = legacyRows(sql, 5, compiler, context);
            final long groups = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
            final long orders = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TREE_CHAIN);
            try (RecordCursorFactory factory = compile(sql, compiler, context)) {
                for (int i = 0; i < 5; i++) {
                    final long before = Unsafe.getMallocCount() + Unsafe.getReallocCount();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        while (cursor.hasNext()) {
                            Assert.assertNotNull(cursor.getRecord());
                        }
                    }
                    final long allocations = Unsafe.getMallocCount() + Unsafe.getReallocCount() - before;
                    Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION) > groups);
                    Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TREE_CHAIN) > orders);
                    // the second one may still hand the lists of its steps around; explicit io scans return -1 for
                    // workBound() so worker drivers race on the single morsel and allocate non-kept driver state
                    if (i > 1 && !isExplicitIo) {
                        Assert.assertEquals(0, allocations);
                    }
                }
                Assert.assertEquals(expected, rows(factory, context));
            }
        });
    }

    /**
     * Kept fetches stay isolated across separate memory trackers, re-describe cleanly when a memory limit toggles
     * whether costly VARCHAR sort keys are copied or located, and leak nothing after OOM failures.
     */
    @Test
    public void testKeptFetchAcrossTrackersAndMemoryLimits() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            final String groupedSql = "SELECT k, count(*) c, string_agg(w, ',') a FROM t WHERE v <= $1::LONG GROUP BY k ORDER BY a, k";
            final String scanSql = "SELECT v, k, w FROM t WHERE v <= $1::LONG ORDER BY k, v";
            for (String sql : new String[]{groupedSql, scanSql}) {
                final String expectedFew = legacyRows(sql, 20, compiler, context);
                final String expectedMore = legacyRows(sql, 200, compiler, context);
                final long before = operatorMemory();
                try (RecordCursorFactory factory = compile(sql, compiler, context)) {
                    for (int i = 0; i < 4; i++) {
                        final long count = (i & 1) == 0 ? 20 : 200;
                        final String expected = (i & 1) == 0 ? expectedFew : expectedMore;
                        // Toggle a generous query memory limit on odd iterations so RetainedGroups switches
                        // located columns between executions of the same compiled factory.
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, (i & 1) == 0 ? 0 : 1L << 30);
                        final BindVariableServiceImpl binds = new BindVariableServiceImpl(configuration);
                        binds.setLong(0, count);
                        try (
                                MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(context.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                                SqlExecutionContextImpl isolated = new SqlExecutionContextImpl(engine, 4)
                        ) {
                            isolated.with(context.getSecurityContext(), binds, null, -1, null);
                            isolated.setMemoryTracker(tracker);
                            isolated.setQueryEngine(QueryEngine.BATCH);
                            Assert.assertEquals(sql + ", iter=" + i, expected, rows(factory, isolated));
                            Assert.assertEquals(sql + ", iter=" + i, 0, tracker.getUsed());
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                    }
                    // Tight limit triggers OOM cleanly with zero leaked bytes, and a subsequent execution succeeds.
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_024);
                    final BindVariableServiceImpl failBinds = new BindVariableServiceImpl(configuration);
                    failBinds.setLong(0, 200);
                    try (
                            MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(context.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                            SqlExecutionContextImpl failing = new SqlExecutionContextImpl(engine, 4)
                    ) {
                        failing.with(context.getSecurityContext(), failBinds, null, -1, null);
                        failing.setMemoryTracker(tracker);
                        failing.setQueryEngine(QueryEngine.BATCH);
                        try {
                            rows(factory, failing);
                            Assert.fail("expected OOM for " + sql);
                        } catch (CairoException e) {
                            Assert.assertTrue(e.getFlyweightMessage().toString(), e.isOutOfMemory());
                        }
                        Assert.assertEquals(sql, 0, tracker.getUsed());
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                    context.getBindVariableService().setLong(0, 20);
                    Assert.assertEquals(sql, expectedFew, rows(factory, context));
                }
                Assert.assertEquals(sql, before, operatorMemory());
            }
        });
    }

    /**
     * Exercises ExecutionMemory.end() multi-tag overflow (Phase 2 destroying an overflowing operator tag while
     * preserving non-overflowing ones, and Phase 4 re-shrinking a surviving overflowing tag when total kept memory
     * still exceeds MAX_IDLE_BYTES), plus kept FetchedRows reuse in LateRead (window) and IoRowFetch (io read mode).
     */
    @Test
    public void testMultiTagOverflowPhase4ShrinkAndKeptFetchReuse() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            // 1. Multi-tag overflow & Phase 4 shrink: HashGroups with few groups (so SortedRows stays small <= MAX_IDLE_BYTES)
            // while string_agg grows HashGroups past MAX_IDLE_BYTES -> Phase 1/2 shrinks/drops HashGroups while SortedRows stays kept.
            final String multiTagSql = "SELECT v % 12 k, count(*) c, string_agg(w, ',') a FROM t WHERE v <= $1::LONG GROUP BY k ORDER BY c DESC, k LIMIT 5";
            final String expectedLarge = legacyRows(multiTagSql, 15_000, compiler, context);
            final String expectedMedium = legacyRows(multiTagSql, 2_400, compiler, context);
            final String expectedSmall = legacyRows(multiTagSql, 15, compiler, context);
            final long beforeAll = operatorMemory();
            final long ordersBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TREE_CHAIN);
            try (RecordCursorFactory factory = compile(multiTagSql, compiler, context)) {
                final long compiled = idleMemory();
                // Large string_agg overflows HashGroups (> MAX_IDLE_BYTES) while 12-row SortedRows stays tiny (< MAX_IDLE_BYTES):
                // Phase 1/2 handles the overflowing HashGroups tag while leaving SortedRows kept.
                context.getBindVariableService().setLong(0, 15_000);
                Assert.assertEquals(expectedLarge, rows(factory, context));
                final long idleAfterLarge = idleMemory() - compiled;
                Assert.assertTrue("idle=" + idleAfterLarge, idleAfterLarge <= MAX_IDLE_BYTES);
                Assert.assertTrue("small sort stays kept across large HashGroups overflow",
                        Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TREE_CHAIN) > ordersBefore);

                // Medium HashGroups (overflowing before renew, shrinking below MAX_IDLE_BYTES while combined with
                // SortedRows > MAX_IDLE_BYTES) exercises Phase 4 total-excess shrink rather than Phase 5 destruction.
                context.getBindVariableService().setLong(0, 2_400);
                Assert.assertEquals(expectedMedium, rows(factory, context));
                final long idleAfterMedium = idleMemory() - compiled;
                Assert.assertTrue("idle=" + idleAfterMedium, idleAfterMedium <= MAX_IDLE_BYTES);
                Assert.assertTrue("sort stays kept after medium execution",
                        Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TREE_CHAIN) > ordersBefore);

                // Small follow-up stays within budget and matches LEGACY.
                context.getBindVariableService().setLong(0, 15);
                Assert.assertEquals(expectedSmall, rows(factory, context));
                Assert.assertTrue(idleMemory() - compiled <= MAX_IDLE_BYTES);
            }
            Assert.assertEquals(beforeAll, operatorMemory());

            // 2. Kept FetchedRows reuse in LateRead (window with unreferenced wide payload column read late over Parquet
            // partitions so ScanRows.isRepublishCheap() is false in mmap mode and IoRetainedRows.isRepublishCheap() is false in io mode).
            engine.execute("""
                    CREATE TABLE wl AS (
                        SELECT x v, (x % 3)::INT k, ('wide-' || lpad(x::STRING, 80, 'x'))::VARCHAR wide,
                            ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + x * 12 * 3_600_000_000L) ts
                        FROM long_sequence(10)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("ALTER TABLE wl CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-05'", context);
            final String lateReadSql = "SELECT v, k, wide, row_number() OVER (PARTITION BY k ORDER BY v DESC) rn FROM wl";
            final String expectedWindow = legacyRows(lateReadSql, 10, compiler, context);
            final long beforeWindow = operatorMemory();
            final boolean isExplicitIo = configuration.getBatchReadMode().isExplicit();
            try (RecordCursorFactory factory = compile(lateReadSql, compiler, context)) {
                final long compiled = idleMemory();
                long firstAllocs = 0;
                long steadyAllocs = Long.MAX_VALUE;
                for (int i = 0; i < 5; i++) {
                    final PlanAnalysis evidence = PlanAnalysis.forMetrics();
                    final long allocBefore = Unsafe.getMallocCount() + Unsafe.getReallocCount();
                    final String actual = rowsWithEvidence(factory, context, evidence);
                    final long allocs = Unsafe.getMallocCount() + Unsafe.getReallocCount() - allocBefore;
                    Assert.assertEquals(expectedWindow, actual);
                    if (isExplicitIo) {
                        Assert.assertTrue("LateRead io must refetch late column: iter=" + i + ", rows=" + evidence.getMetric(Metric.REFETCHED_ROWS),
                                evidence.getMetric(Metric.REFETCHED_ROWS) > 0);
                    } else {
                        Assert.assertTrue("LateRead Parquet must decode late column: iter=" + i + ", decodes=" + evidence.getMetric(Metric.FETCH_DECODES),
                                evidence.getMetric(Metric.FETCH_DECODES) > 0);
                    }
                    if (i == 0) {
                        firstAllocs = allocs;
                    } else if (i >= 2) {
                        steadyAllocs = Math.min(steadyAllocs, allocs);
                    }
                    Assert.assertTrue("window idle=" + (idleMemory() - compiled), idleMemory() - compiled <= MAX_IDLE_BYTES);
                }
                Assert.assertTrue("kept LateRead fetch should reduce steady-state allocations: first=" + firstAllocs + ", steady=" + steadyAllocs,
                        steadyAllocs < firstAllocs);
            }
            Assert.assertEquals(beforeWindow, operatorMemory());

            // 3. Kept FetchedRows reuse in IoRowFetch (explicit io read mode with wide VARCHAR column > 64 bytes).
            final String previousReadMode = configuration.getBatchReadMode().getName();
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            try {
                final String ioFetchSql = "SELECT v, k, wide FROM wl ORDER BY k, v DESC";
                final String expectedIo = legacyRows(ioFetchSql, 10, compiler, context);
                final long beforeIo = operatorMemory();
                try (RecordCursorFactory factory = compile(ioFetchSql, compiler, context)) {
                    final long compiled = idleMemory();
                    for (int i = 0; i < 4; i++) {
                        final PlanAnalysis evidence = PlanAnalysis.forMetrics();
                        final String actual = rowsWithEvidence(factory, context, evidence);
                        Assert.assertEquals(expectedIo, actual);
                        Assert.assertTrue("IoRowFetch must refetch wide column: iter=" + i + ", rows=" + evidence.getMetric(Metric.REFETCHED_ROWS),
                                evidence.getMetric(Metric.REFETCHED_ROWS) > 0);
                        Assert.assertTrue("io idle=" + (idleMemory() - compiled), idleMemory() - compiled <= MAX_IDLE_BYTES);
                    }
                }
                Assert.assertEquals(beforeIo, operatorMemory());
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, previousReadMode);
            }
            engine.execute("DROP TABLE wl", context);
        });
    }

    /**
     * Parallel ungrouped aggregations and SAMPLE BY queries keep their drivers and sampler state across repeated
     * executions while staying within {@link #MAX_IDLE_BYTES} and leaking nothing on close.
     */
    @Test
    public void testParallelSumAndSampleByReuseDriversWithinIdleBudget() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            // 12 daily partitions of 10_000 rows so open native partitions run in parallel across workers.
            engine.execute("""
                    CREATE TABLE p AS (
                        SELECT (x % 5)::INT k, x v,
                            timestamp_sequence(0, 8_640_000L) ts
                        FROM long_sequence(120_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            final String[] queries = {
                    "SELECT sum(v) s FROM p",
                    "SELECT ts, sum(v) s FROM p SAMPLE BY 6h",
                    "SELECT ts, sum(v) s FROM p SAMPLE BY 6h ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, sum(v) s FROM p SAMPLE BY 12h",
                    "SELECT ts, sum(v) s FROM p SAMPLE BY 6h LIMIT 5",
            };
            final boolean isExplicitIo = configuration.getBatchReadMode().isExplicit();
            for (String sql : queries) {
                final String expected = legacyRows(sql, 0, compiler, context);
                final long before = operatorMemory();
                try (RecordCursorFactory factory = compile(sql, compiler, context)) {
                    final long compiled = idleMemory();
                    long firstAllocs = 0;
                    long steadyAllocs = Long.MAX_VALUE;
                    for (int i = 0; i < 5; i++) {
                        final PlanAnalysis evidence = PlanAnalysis.forMetrics();
                        final long allocBefore = Unsafe.getMallocCount() + Unsafe.getReallocCount();
                        final String actual = rowsWithEvidence(factory, context, evidence);
                        final long allocs = Unsafe.getMallocCount() + Unsafe.getReallocCount() - allocBefore;
                        Assert.assertEquals(sql + ", iter=" + i, expected, actual);
                        final long idle = idleMemory() - compiled;
                        Assert.assertTrue(sql + ", iter=" + i + ", idle=" + idle, idle <= MAX_IDLE_BYTES);
                        if (i == 0) {
                            firstAllocs = allocs;
                        } else if (i >= 2) {
                            steadyAllocs = Math.min(steadyAllocs, allocs);
                        }
                    }
                    if (!isExplicitIo) {
                        Assert.assertTrue(sql + ", first=" + firstAllocs + ", steady=" + steadyAllocs,
                                steadyAllocs < firstAllocs);
                        if (sql.equals("SELECT sum(v) s FROM p")) {
                            Assert.assertEquals(sql, 0, steadyAllocs);
                        }
                    }
                }
                Assert.assertEquals(sql, before, operatorMemory());
            }
            engine.execute("DROP TABLE p", context);
        });
    }

    /**
     * Verifies kept parallel {@code SampleByBuckets}, {@code StreamGroups}, {@code HashGroups}, and
     * {@code NativePredicate} across {@code cursor.toTop()}, cancellation and memory-limit failures (no leaks,
     * clean subsequent run), and idle excess-driver trimming.
     */
    @Test
    public void testParallelKeptOperatorsToTopErrorAndExcessDriverTrimming() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE pt AS (
                        SELECT (x % 500)::INT k, ('s' || (x % 20))::SYMBOL s, x v,
                            timestamp_sequence(0, 8_640_000L) ts
                        FROM long_sequence(120_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            final String[] queries = {
                    "SELECT sum(v) s FROM pt WHERE v > 10 AND k < 400",
                    "SELECT k, sum(v) s FROM pt WHERE v > 0 GROUP BY k",
                    "SELECT ts, sum(v) s FROM pt WHERE v > 0 SAMPLE BY 6h",
                    "SELECT ts, s, sum(v) s2 FROM pt WHERE v > 0 SAMPLE BY 6h",
            };
            // 1. cursor.toTop(), cancellation failure, and memory-limit failure on reused cached factories
            for (String sql : queries) {
                final String expected = legacyRows(sql, 0, compiler, context);
                final long before = operatorMemory();
                try (RecordCursorFactory factory = compile(sql, compiler, context)) {
                    final long compiled = idleMemory();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertEquals(sql + " pass 1", expected, formatCursor(cursor, factory));
                        cursor.toTop();
                        Assert.assertEquals(sql + " pass 2 (toTop)", expected, formatCursor(cursor, factory));
                    }
                    final long idleAfterToTop = idleMemory() - compiled;
                    Assert.assertTrue(sql + " idle=" + idleAfterToTop, idleAfterToTop <= MAX_IDLE_BYTES);

                    // Cancellation cleans up without leaking and leaves the factory reusable.
                    final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                        @Override
                        public void statefulThrowExceptionIfTrippedTimeThrottled() {
                            statefulThrowExceptionIfTrippedNoThrottle();
                        }
                    };
                    try (SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 4)
                            .with(context.getSecurityContext(), null, null, -1, breaker)) {
                        cancelCtx.setQueryEngine(context.getQueryEngine());
                        try (RecordCursor c = factory.getCursor(cancelCtx)) {
                            breaker.cancel();
                            while (c.hasNext()) {
                                // trips cancellation
                            }
                            Assert.fail("expected cancellation on " + sql);
                        } catch (CairoException expectedCancel) {
                            Assert.assertTrue(expectedCancel.getFlyweightMessage().toString(), expectedCancel.isInterruption());
                        }
                    }
                    Assert.assertTrue(sql + " idle after cancel", idleMemory() - compiled <= MAX_IDLE_BYTES);
                    Assert.assertEquals(sql + " after cancel", expected, rowsWithEvidence(factory, context, null));

                    // Tight memory limit fails cleanly without leaking and leaves the factory reusable.
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_024);
                    try (
                            MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(context.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                            SqlExecutionContextImpl failing = new SqlExecutionContextImpl(engine, 4)
                    ) {
                        failing.with(context.getSecurityContext(), null, null, -1, null);
                        failing.setMemoryTracker(tracker);
                        failing.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursor c = factory.getCursor(failing)) {
                            while (c.hasNext()) {
                                // hits memory limit
                            }
                            Assert.fail("expected OOM on " + sql);
                        } catch (CairoException expectedOom) {
                            Assert.assertTrue(expectedOom.getFlyweightMessage().toString(), expectedOom.isOutOfMemory());
                        }
                        Assert.assertEquals(sql, 0, tracker.getUsed());
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                    Assert.assertTrue(sql + " idle after OOM", idleMemory() - compiled <= MAX_IDLE_BYTES);
                    Assert.assertEquals(sql + " after OOM", expected, rowsWithEvidence(factory, context, null));
                }
                Assert.assertEquals(sql, before, operatorMemory());
            }

            // 2. High-cardinality parallel StreamGroups & HashGroups exceed MAX_IDLE_BYTES during execution
            //    and trim excess parallel drivers/buffers in renew() so idle stays <= MAX_IDLE_BYTES.
            for (String sql : new String[]{
                    "SELECT v % 2_000 k2, sum(v) s FROM pt GROUP BY k2",
                    "SELECT ts, v % 2_000 k2, sum(v) s FROM pt SAMPLE BY 12h",
            }) {
                final String expected = legacyRows(sql, 0, compiler, context);
                final long before = operatorMemory();
                try (RecordCursorFactory factory = compile(sql, compiler, context)) {
                    final long compiled = idleMemory();
                    for (int i = 0; i < 3; i++) {
                        Assert.assertEquals(sql + " iter=" + i, expected,
                                rowsWithEvidence(factory, context, null));
                        final long idle = idleMemory() - compiled;
                        Assert.assertTrue(sql + " iter=" + i + " idle=" + idle, idle <= MAX_IDLE_BYTES);
                    }
                }
                Assert.assertEquals(sql, before, operatorMemory());
            }
            engine.execute("DROP TABLE pt", context);
        });
    }

    /**
     * Verifies Q37/Q38-shaped selective multi-conjunct filtering, {@code StageFew} lasting-page
     * preservation on {@code VARCHAR} keys, and warm multi-driver {@code HashGroups} + {@code FusedTopN}
     * worker reuse across consecutive executions, {@code toTop()}, empty results, and OOM recovery.
     */
    @Test
    public void testParallelFusedTopNSelectiveFilterWarmReuseAndIdleTrim() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE hits_small AS (
                        SELECT
                            CASE WHEN x % 64 = 3 THEN 62 ELSE (x % 50)::INT END counter_id,
                            (10 + (x % 30))::INT event_date,
                            CASE WHEN x % 19 = 0 THEN 1 ELSE 0 END is_refresh,
                            CASE WHEN x % 17 = 0 THEN 0 ELSE 1 END is_link,
                            CASE WHEN x % 23 = 0 THEN 1 ELSE 0 END is_download,
                            CASE WHEN x % 31 = 0 THEN NULL::VARCHAR
                                 ELSE ('https://questdb.io/hits/path/' || (x % 2_000) || '/payload_abcdefghijklmnopqrstuvwxyz')::VARCHAR
                            END url,
                            timestamp_sequence(0, 8_640_000L) ts
                        FROM long_sequence(120_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            final String sql = """
                    SELECT url, count(*) c
                    FROM hits_small
                    WHERE is_refresh = 0
                      AND is_link <> 0
                      AND is_download = 0
                      AND event_date >= 10
                      AND event_date <= 40
                      AND url IS NOT NULL
                      AND counter_id = $1::LONG
                    GROUP BY url
                    ORDER BY c DESC, url
                    LIMIT 10""";
            final String expected62 = legacyRows(sql, 62, compiler, context);
            final String expectedEmpty = legacyRows(sql, 999_999, compiler, context);
            Assert.assertFalse("expected non-empty Q37 result", expected62.isEmpty());
            Assert.assertEquals("expected empty result for missing counter_id", "", expectedEmpty);

            final long before = operatorMemory();
            try (RecordCursorFactory factory = compile(sql, compiler, context)) {
                final long compiled = idleMemory();
                // 1. Repeated hot executions with matching and empty-chunk binds stay exact and within MAX_IDLE_BYTES.
                for (int i = 0; i < 4; i++) {
                    context.getBindVariableService().setLong(0, 62);
                    Assert.assertEquals("iter=" + i, expected62, rows(factory, context));
                    final long idle = idleMemory() - compiled;
                    Assert.assertTrue("iter=" + i + " idle=" + idle, idle <= MAX_IDLE_BYTES);
                }
                // Empty-chunk short-circuit pass followed by matching pass.
                context.getBindVariableService().setLong(0, 999_999);
                Assert.assertEquals("empty bind", expectedEmpty, rows(factory, context));
                Assert.assertTrue("idle after empty", idleMemory() - compiled <= MAX_IDLE_BYTES);

                // 2. cursor.toTop() on warm parallel FusedTopN.
                context.getBindVariableService().setLong(0, 62);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    final StringSink pass1 = new StringSink();
                    CursorPrinter.println(cursor, factory.getMetadata(), pass1, false, false);
                    Assert.assertEquals("toTop pass 1", expected62, pass1.toString().stripTrailing());
                    cursor.toTop();
                    final StringSink pass2 = new StringSink();
                    CursorPrinter.println(cursor, factory.getMetadata(), pass2, false, false);
                    Assert.assertEquals("toTop pass 2", expected62, pass2.toString().stripTrailing());
                }
                Assert.assertTrue("idle after toTop", idleMemory() - compiled <= MAX_IDLE_BYTES);

                // 3. Tight memory limit fails cleanly without leaking and leaves factory reusable.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_024);
                try (
                        MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(context.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                        SqlExecutionContextImpl failing = new SqlExecutionContextImpl(engine, 4)
                ) {
                    failing.with(context.getSecurityContext(), context.getBindVariableService(), null, -1, null);
                    failing.setMemoryTracker(tracker);
                    failing.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursor c = factory.getCursor(failing)) {
                        while (c.hasNext()) {
                            // hits memory limit
                        }
                        Assert.fail("expected OOM on Q37 FusedTopN");
                    } catch (CairoException expectedOom) {
                        Assert.assertTrue(expectedOom.getFlyweightMessage().toString(), expectedOom.isOutOfMemory());
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                Assert.assertTrue("idle after OOM", idleMemory() - compiled <= MAX_IDLE_BYTES);
                context.getBindVariableService().setLong(0, 62);
                Assert.assertEquals("after OOM", expected62, rows(factory, context));
            }
            Assert.assertEquals("operator memory leak", before, operatorMemory());
            engine.execute("DROP TABLE hits_small", context);
        });
    }

    private static String formatCursor(RecordCursor cursor, RecordCursorFactory factory) {
        final StringSink sink = new StringSink();
        CursorPrinter.println(cursor, factory.getMetadata(), sink, false, false);
        final String[] lines = sink.toString().split("\n");
        Arrays.sort(lines);
        return String.join("\n", lines);
    }

    @Override
    void assertPlan(String sql, String plan) {
        Assert.assertEquals(sql, sql.contains("ts"), plan.contains("Stream Group By"));
    }

    private static String rowsWithEvidence(RecordCursorFactory factory, SqlExecutionContext context, @org.jetbrains.annotations.Nullable PlanAnalysis evidence)
            throws SqlException {
        final StringSink sink = new StringSink();
        final PlanAnalysis previous = evidence != null ? io.questdb.griffin.batch.BatchTestHooks.setMetrics(evidence) : null;
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink, false, false);
        } finally {
            if (evidence != null) {
                io.questdb.griffin.batch.BatchTestHooks.setMetrics(previous);
            }
        }
        final String[] lines = sink.toString().split("\n");
        Arrays.sort(lines);
        return String.join("\n", lines);
    }
}
