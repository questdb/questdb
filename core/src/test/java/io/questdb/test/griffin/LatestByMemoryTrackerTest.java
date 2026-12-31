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
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.table.AsyncLatestByAtom;
import io.questdb.griffin.engine.table.AsyncLatestByRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestByAllFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestByAllIndexedRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestByAllSymbolsFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestByRecordCursorFactory;
import io.questdb.mp.Sequence;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.LimitedMemoryTracker;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * SQL-level tests that exercise the per-query memory limit through the LATEST BY
 * rowid lists ({@link io.questdb.std.DirectLongList}), together
 * with the LATEST BY hash maps wired alongside them (the dominant allocator on
 * the map-backed paths).
 * <p>
 * Three families are covered:
 * <ul>
 *     <li>indexed LATEST BY ({@code LatestByAllIndexedRecordCursor}) - a
 *     {@code rows} list sized to the symbol cardinality;</li>
 *     <li>non-indexed LATEST BY ({@code LatestByAllRecordCursor}) - a per-key
 *     map plus a {@code rows} list, both scaling with key cardinality, and its
 *     parallel twin ({@code AsyncLatestByRecordCursor}), whose per-worker maps
 *     and {@code rows} list scale the same way;</li>
 *     <li>LATEST BY over a sub-query ({@code LatestByRecordCursorFactory}) - a
 *     per-key map plus a {@code rowIndexes} list.</li>
 * </ul>
 * Each owning cursor binds the active workload's MemoryTracker before the first
 * allocation (lazy construction + reopen) and frees against the same tracker at
 * cursor close, so the malloc/free pairs are charged symmetrically and a runaway
 * query fails at the offending allocation site.
 * <p>
 * The per-query limit is applied per test in {@link #setUpSortPageSize()} via
 * {@code setProperty} so it survives the per-test override reset; the provider
 * reads it live on each tracker acquisition. Tests that should breach the limit
 * use a high-cardinality key; tests that should succeed use a handful of keys.
 */
public class LatestByMemoryTrackerTest extends AbstractCairoTest {

    private static final int HIGH_CARDINALITY = 50_000;
    private static final int SYMBOL_SET_CARDINALITY = 8_000;

    @Before
    public void setUpSortPageSize() {
        // The per-query limit, re-applied per test because tearDown clears
        // property overrides; the provider reads it live on each acquisition.
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128 * 1024L);
        // The deterministic ORDER BY in the success queries routes to the
        // non-light EncodedSort over the non-random-access LATEST BY sub-query,
        // whose RecordChain now charges the per-query tracker with a 16 MB value
        // page by default. Shrink it so the sort fits under the limit; the LATEST
        // BY structures the breach tests target are unaffected. Re-applied per
        // test because tearDown clears property overrides.
        setProperty(PropertyKey.CAIRO_SQL_SORT_VALUE_PAGE_SIZE, 16 * 1024L);
    }

    @Test
    public void testLatestByIndexedFailsOnHighCardinality() throws Exception {
        // Indexed symbol with HIGH_CARDINALITY distinct values: LatestByAllIndexedRecordCursor
        // sizes its rows list to the symbol count, so the single setCapacity() realloc
        // (~400 KiB) crosses the 128 KiB per-query limit.
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE tab_idx AS (" +
                            "  SELECT (x * 1_000_000L)::timestamp ts, ('s' || x)::symbol sym, x v" +
                            "  FROM long_sequence(" + HIGH_CARDINALITY + ")" +
                            "), INDEX(sym) TIMESTAMP(ts) PARTITION BY DAY"
            );
            drainWalQueue();
            assertBreach("SELECT * FROM tab_idx LATEST ON ts PARTITION BY sym", LatestByAllIndexedRecordCursorFactory.class);
        });
    }

    @Test
    public void testLatestByIndexedSucceedsOnLowCardinality() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_idx_small (ts TIMESTAMP, sym SYMBOL INDEX, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute(
                    "INSERT INTO tab_idx_small VALUES" +
                            "  ('2024-01-01T00:00:00.000000Z', 'a', 1)," +
                            "  ('2024-01-01T00:00:01.000000Z', 'b', 2)," +
                            "  ('2024-01-01T00:00:02.000000Z', 'a', 3)," +
                            "  ('2024-01-01T00:00:03.000000Z', 'b', 4)"
            );
            drainWalQueue();
            // Raise the per-query limit for this success case so returns()'s extra cursor passes
            // (a second read, calculateSize(), the variable-column and factory-property checks) fit
            // alongside the ORDER BY sort's key buffer. The breach tests keep the tight 128 KiB
            // limit from setUpSortPageSize(); the LATEST BY structures here stay well under 1 MiB.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024L);
            assertQuery("SELECT sym, v FROM tab_idx_small LATEST ON ts PARTITION BY sym ORDER BY sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns("sym\tv\n" +
                            "a\t3\n" +
                            "b\t4\n");
        });
    }

    @Test
    public void testLatestByNonIndexedFailsOnHighCardinality() throws Exception {
        // Non-indexed LONG key: LatestByAllRecordCursor grows both a per-key map and the
        // rows list to the key cardinality; both are tracker-bound and breach the limit.
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE tab_noidx AS (" +
                            "  SELECT (x * 1_000_000L)::timestamp ts, x k, x v" +
                            "  FROM long_sequence(" + HIGH_CARDINALITY + ")" +
                            ") TIMESTAMP(ts) PARTITION BY DAY"
            );
            drainWalQueue();
            assertBreach("SELECT * FROM tab_noidx LATEST ON ts PARTITION BY k", AsyncLatestByRecordCursorFactory.class);
            sqlExecutionContext.setParallelLatestByEnabled(false);
            assertBreach("SELECT * FROM tab_noidx LATEST ON ts PARTITION BY k", LatestByAllFilteredRecordCursorFactory.class);
        });
    }

    @Test
    public void testLatestByNonIndexedSucceedsOnLowCardinality() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_noidx_small (ts TIMESTAMP, k LONG, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute(
                    "INSERT INTO tab_noidx_small VALUES" +
                            "  ('2024-01-01T00:00:00.000000Z', 1, 10)," +
                            "  ('2024-01-01T00:00:01.000000Z', 2, 20)," +
                            "  ('2024-01-01T00:00:02.000000Z', 1, 30)," +
                            "  ('2024-01-01T00:00:03.000000Z', 2, 40)"
            );
            drainWalQueue();
            // Raise the per-query limit for this success case so returns()'s extra cursor passes fit
            // alongside the ORDER BY sort's key buffer; see testLatestByIndexedSucceedsOnLowCardinality.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024L);
            assertQuery("SELECT k, v FROM tab_noidx_small LATEST ON ts PARTITION BY k ORDER BY k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("k\tv\n" +
                            "1\t30\n" +
                            "2\t40\n");
        });
    }

    @Test
    public void testLatestBySubQueryFailsOnHighCardinality() throws Exception {
        // LATEST BY over a SAMPLE BY base (no random access) routes to
        // LatestByRecordCursorFactory, whose latestByMap and rowIndexes are tracker-bound.
        // SAMPLE BY is not tracker-wired, so it feeds the rows through without breaching;
        // the LATEST BY map/list growth trips the limit.
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE tab_sub AS (" +
                            "  SELECT (x * 1_000_000L)::timestamp ts, x k, x v" +
                            "  FROM long_sequence(" + HIGH_CARDINALITY + ")" +
                            ") TIMESTAMP(ts) PARTITION BY DAY"
            );
            drainWalQueue();
            assertBreach(
                    "WITH yy AS (SELECT ts, k, max(v) v FROM tab_sub SAMPLE BY 1s ALIGN TO FIRST OBSERVATION) " +
                            "SELECT * FROM yy LATEST ON ts PARTITION BY k",
                    LatestByRecordCursorFactory.class
            );
        });
    }

    @Test
    public void testLatestBySubQuerySucceedsOnLowCardinality() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_sub_small (ts TIMESTAMP, k LONG, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute(
                    "INSERT INTO tab_sub_small VALUES" +
                            "  ('2024-01-01T00:00:00.000000Z', 1, 10)," +
                            "  ('2024-01-01T00:00:01.000000Z', 2, 20)," +
                            "  ('2024-01-01T00:00:02.000000Z', 1, 30)," +
                            "  ('2024-01-01T00:00:03.000000Z', 2, 40)"
            );
            drainWalQueue();
            // Raise the per-query limit for this success case so returns()'s extra cursor passes fit
            // alongside the ORDER BY sort's key buffer; see testLatestByIndexedSucceedsOnLowCardinality.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024L);
            assertQuery("WITH yy AS (SELECT ts, k, max(v) v FROM tab_sub_small SAMPLE BY 1s ALIGN TO FIRST OBSERVATION) " +
                    "SELECT k, v FROM yy LATEST ON ts PARTITION BY k ORDER BY k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("k\tv\n" +
                            "1\t30\n" +
                            "2\t40\n");
        });
    }

    @Test
    public void testLatestBySymbolSetsFailOnHighCardinality() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE symbol_sets AS (SELECT ('s' || x)::SYMBOL a, ('t' || x)::SYMBOL b,"
                    + " ('u' || x)::SYMBOL c, x v, (x * 1_000_000L)::TIMESTAMP ts FROM long_sequence("
                    + SYMBOL_SET_CARDINALITY + ")) TIMESTAMP(ts) PARTITION BY DAY");
            for (String keys : new String[]{"a, b", "a, b, c"}) {
                assertBreach("SELECT * FROM symbol_sets LATEST ON ts PARTITION BY " + keys,
                        LatestByAllSymbolsFilteredRecordCursorFactory.class);
            }
        });
    }

    @Test
    public void testRepeatedCursorRunsReleaseAllocations() throws Exception {
        // Repeat the same non-indexed LATEST BY many times: close/reopen cycles through the
        // map and the rows list must release every byte they allocate. assertMemoryLeak
        // around the loop is the load-bearing check - a malloc/free asymmetry would show up
        // as a residual native allocation count at the end of the test.
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE tab_loop AS (" +
                            "  SELECT (x * 1_000_000L)::timestamp ts, x % 10 k, x v" +
                            "  FROM long_sequence(1000)" +
                            ") TIMESTAMP(ts) PARTITION BY DAY"
            );
            drainWalQueue();
            for (boolean isParallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelLatestByEnabled(isParallel);
                try (SqlCompiler compiler = engine.getSqlCompiler();
                     RecordCursorFactory factory = compiler.compile(
                             "SELECT * FROM tab_loop LATEST ON ts PARTITION BY k", sqlExecutionContext
                     ).getRecordCursorFactory()) {
                    assertInTree(factory, isParallel ? AsyncLatestByRecordCursorFactory.class : LatestByAllFilteredRecordCursorFactory.class);
                    for (int i = 0; i < 20; i++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            long rows = 0;
                            while (cursor.hasNext()) {
                                rows++;
                            }
                            Assert.assertEquals(10, rows);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testOpenFailureReleasesAllocations() throws Exception {
        // Drive the breach during cursor open() instead of during the scan: with the rows list
        // sized far above the limit, of() first allocates the LATEST BY map and then rows.reopen()
        // breaches, orphaning the map unless the failed open frees it under the still-bound tracker.
        // The key cardinality is small so the scan itself never breaches - only open does. Reusing
        // one factory across opens under assertMemoryLeak catches the resulting leak / counter desync.
        setProperty(PropertyKey.CAIRO_SQL_LATEST_BY_ROW_COUNT, 100_000);
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE tab_open AS (" +
                            "  SELECT (x * 1_000_000L)::timestamp ts, x % 100 k, x v" +
                            "  FROM long_sequence(1000)" +
                            ") TIMESTAMP(ts) PARTITION BY DAY"
            );
            drainWalQueue();
            for (boolean isParallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelLatestByEnabled(isParallel);
                try (SqlCompiler compiler = engine.getSqlCompiler();
                     RecordCursorFactory factory = compiler.compile(
                             "SELECT * FROM tab_open LATEST ON ts PARTITION BY k", sqlExecutionContext
                     ).getRecordCursorFactory()) {
                    assertInTree(factory, isParallel ? AsyncLatestByRecordCursorFactory.class : LatestByAllFilteredRecordCursorFactory.class);
                    for (int i = 0; i < 5; i++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertNotNull(cursor);
                            Assert.fail("expected a per-query memory breach during cursor open");
                        } catch (CairoException e) {
                            Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                            TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testParquetMonotonicCacheCapsBufferedFramesUnderTightLimit() throws Exception {
        // D1 regression: PageFrameMemoryPool.maxCachedBuffers(MONOTONIC) must remain capped at 4
        // even when setRecordAtRows() declares winning rows across many Parquet partitions, so
        // monotonic Pass-2 emission evicts visited frames instead of retaining all partitions and
        // breaching a per-query MemoryTracker limit.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 20_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_pq_mono ("
                    + "ts TIMESTAMP, k LONG,"
                    + " v1 VARCHAR, v2 VARCHAR, v3 VARCHAR, v4 VARCHAR,"
                    + " v5 VARCHAR, v6 VARCHAR, v7 VARCHAR, v8 VARCHAR"
                    + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (int day = 1; day <= 20; day++) {
                final String d = day < 10 ? "0" + day : String.valueOf(day);
                final int keyBase = (day - 1) * 10;
                execute("INSERT INTO tab_pq_mono SELECT"
                        + " timestamp_sequence('2024-01-" + d + "', 1_000_000L),"
                        + " " + keyBase + " + (x % 10),"
                        + " ('p1_' || x)::VARCHAR, ('p2_' || x)::VARCHAR, ('p3_' || x)::VARCHAR, ('p4_' || x)::VARCHAR,"
                        + " ('p5_' || x)::VARCHAR, ('p6_' || x)::VARCHAR, ('p7_' || x)::VARCHAR, ('p8_' || x)::VARCHAR"
                        + " FROM long_sequence(20_000)");
            }
            drainWalQueue();
            execute("ALTER TABLE tab_pq_mono CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            drainWalQueue();

            final String narrowQuery = "SELECT ts, k, v1 FROM tab_pq_mono LATEST ON ts PARTITION BY k";
            final String wideQuery = "SELECT * FROM tab_pq_mono LATEST ON ts PARTITION BY k";

            try (SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(engine, 2)) {
                ctx.setParallelLatestByEnabled(true);
                for (int i = 0; i < 2; i++) {
                    final String query = i == 0 ? narrowQuery : wideQuery;
                    // 20 frames x 20K rows:
                    // - narrow (ts, k, v1): ~640 KiB/frame -> 4 MONOTONIC frames fit under 4 MiB (20 frames would need ~13 MiB)
                    // - wide (ts, k, v1..v8): ~2.9 MiB/frame -> 4 MONOTONIC frames fit under 16 MiB (20 frames would need ~58 MiB)
                    final long limitBytes = i == 0 ? 4 * 1024 * 1024L : 16 * 1024 * 1024L;
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limitBytes);
                    try (SqlCompiler compiler = engine.getSqlCompiler();
                         RecordCursorFactory factory = compiler.compile(query, ctx).getRecordCursorFactory()) {
                        assertInTree(factory, AsyncLatestByRecordCursorFactory.class);
                        final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);
                        final PageFrameMemoryPool ownerPool = atom.getFilterContext().getOwnerMemoryPool();
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            long rows = 0;
                            while (cursor.hasNext()) {
                                rows++;
                                Assert.assertTrue(
                                        "MONOTONIC Pass-2 must cap cached frames at " + ParquetDecodeHint.MONOTONIC.getMaxCachedBuffers()
                                                + ", observed " + ownerPool.getCachedFrameCount(),
                                        ownerPool.getCachedFrameCount() <= ParquetDecodeHint.MONOTONIC.getMaxCachedBuffers()
                                );
                            }
                            Assert.assertEquals(200L, rows);
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                    }
                }
            }
        });
    }

    @Test
    public void testParquetRecordAtRowsChargedToMemoryTracker() throws Exception {
        // D6 regression: PageFrameMemoryPool.recordAtRows must be charged to the active
        // MemoryTracker on Parquet LATEST ON and released symmetrically on cursor close.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 10_000);
        // Disable provider-managed wrapper so ctx.setMemoryTracker(generous) directly observes
        // every allocation made by AsyncLatestByRecordCursor and PageFrameMemoryPool.
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_pq_mt (ts TIMESTAMP, k LONG, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (int day = 1; day <= 4; day++) {
                execute("INSERT INTO tab_pq_mt SELECT timestamp_sequence('2024-01-0" + day + "', 1_000_000L),"
                        + " x % 2_000, x FROM long_sequence(10_000)");
            }
            drainWalQueue();
            execute("ALTER TABLE tab_pq_mt CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            drainWalQueue();

            final String query = "SELECT * FROM tab_pq_mt LATEST ON ts PARTITION BY k";
            try (SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(engine, 1)) {
                ctx.setParallelLatestByEnabled(true);
                try (SqlCompiler compiler = engine.getSqlCompiler();
                     RecordCursorFactory factory = compiler.compile(query, ctx).getRecordCursorFactory()) {
                    assertInTree(factory, AsyncLatestByRecordCursorFactory.class);
                    final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);
                    final RecordCursorFactory inner = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;

                    // Trigger buildRows() via calculateSize() without decoding Pass-2 Parquet frames
                    // so ownerPool holds 0 cached row-filtered frame bytes; the tracker drop on
                    // setRecordAtRows(null) then isolates recordAtRows (~16 KiB) alone.
                    final PageFrameMemoryPool ownerPool = atom.getFilterContext().getOwnerMemoryPool();
                    final RecordCursor.Counter sizeCounter = new RecordCursor.Counter();
                    try (LimitedMemoryTracker generous = new LimitedMemoryTracker(64 * 1024 * 1024L)) {
                        ctx.setMemoryTracker(generous);
                        try (RecordCursor cursor = inner.getCursor(ctx)) {
                            cursor.calculateSize(ctx.getCircuitBreaker(), sizeCounter);
                            Assert.assertEquals(2_000L, sizeCounter.get());
                            Assert.assertEquals(
                                    "ownerPool must not cache Pass-2 frame buffers before emission",
                                    0L,
                                    ownerPool.getCachedBytes()
                            );
                            // Calling setRecordAtRows(null) frees recordAtRows immediately; with 0 cached
                            // frame buffers, the tracker drop proves recordAtRows itself was charged.
                            final long usedBeforeClear = generous.getUsed();
                            cursor.setRecordAtRows(null);
                            final long usedAfterClear = generous.getUsed();
                            final long recordAtRowsBytes = usedBeforeClear - usedAfterClear;
                            Assert.assertTrue(
                                    "expected recordAtRows bytes to be charged to MemoryTracker [before="
                                            + usedBeforeClear + ", after=" + usedAfterClear + "]",
                                    recordAtRowsBytes >= 2_000L * Long.BYTES
                            );
                            cursor.toTop();
                            Assert.assertEquals(2_000L, countCursor(cursor));
                        } finally {
                            ctx.setMemoryTracker(null);
                        }
                        Assert.assertEquals(0L, generous.getUsed());
                    }
                }
            }
        });
    }

    @Test
    public void testTrackedOomBackoffRecoversAfterTransientSpikeAndPairsThreshold() throws Exception {
        // Bounded-tracker OOM fallback uses exponential backoff so a transient unselective
        // bind-variable spike does not permanently lock a cached factory into serial execution,
        // and pairs (availableBytes, maxTotalRows) instead of merging max(bytes) with min(rows).
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 32 * 1024);
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 32);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 1_000);
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_oom_rec (ts TIMESTAMP, grp INT, k VARCHAR, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            for (int day = 1; day <= 4; day++) {
                execute("INSERT INTO tab_oom_rec SELECT timestamp_sequence('2024-01-0" + day + "', 1_000_000L),"
                        + " CASE WHEN x <= 50 THEN 0 ELSE 1 END,"
                        + " CASE WHEN x <= 50 THEN ('small_' || (x % 20))::VARCHAR ELSE ('ORD-' || ((x - 51) % 25_000))::VARCHAR END,"
                        + " x FROM long_sequence(40_000)");
            }

            final WorkerPool pool = new TestWorkerPool("oomRec", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try (SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(engine, 4)) {
                final BindVariableServiceImpl bvs = new BindVariableServiceImpl(configuration);
                ctx.with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(), bvs, null);
                final String query = "SELECT * FROM tab_oom_rec WHERE grp = :g LATEST ON ts PARTITION BY k";

                // Find a tight limit where grp=1 (25K recurring VARCHAR keys across 4 partitions)
                // fits serially (~1x) but OOMs in 4-worker parallel (~4x replicated across workers).
                bvs.setInt("g", 1);
                final StringSink expectedLarge = new StringSink();
                long lo = 512 * 1024L;
                long hi = 32 * 1024 * 1024L;
                ctx.setParallelLatestByEnabled(false);
                try {
                    TestUtils.printSql(engine, ctx, query, expectedLarge);
                    while (hi - lo > 64 * 1024L) {
                        final long mid = (lo + hi) >>> 1;
                        boolean isOk;
                        try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(mid)) {
                            ctx.setMemoryTracker(tracker);
                            try (SqlCompiler compiler = engine.getSqlCompiler();
                                 RecordCursorFactory f = compiler.compile(query, ctx).getRecordCursorFactory()) {
                                final RecordCursorFactory inner = f instanceof QueryProgress ? f.getBaseFactory() : f;
                                try (RecordCursor c = inner.getCursor(ctx)) {
                                    Assert.assertEquals(25_000L, countCursor(c));
                                    isOk = true;
                                }
                            } catch (CairoException e) {
                                Assert.assertTrue(e.isOutOfMemory());
                                isOk = false;
                            } finally {
                                ctx.setMemoryTracker(null);
                            }
                            Assert.assertEquals(0L, tracker.getUsed());
                        }
                        if (isOk) {
                            hi = mid;
                        } else {
                            lo = mid;
                        }
                    }
                } finally {
                    ctx.setParallelLatestByEnabled(true);
                }

                final long tightLimit = hi + 256 * 1024L;
                final Sequence reducePubSeq = engine.getMessageBus().getUnorderedPageFrameReducePubSeq();
                try (SqlCompiler compiler = engine.getSqlCompiler();
                     RecordCursorFactory factory = compiler.compile(query, ctx).getRecordCursorFactory()) {
                    assertInTree(factory, AsyncLatestByRecordCursorFactory.class);
                    final AsyncLatestByAtom atom = (AsyncLatestByAtom) TestUtils.findAtom(factory, query);
                    final RecordCursorFactory inner = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;

                    // Run 0: selective bind var (g=0, 20 keys) runs parallel under tightLimit.
                    bvs.setInt("g", 0);
                    long pubBefore = reducePubSeq.current();
                    try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(tightLimit)) {
                        ctx.setMemoryTracker(tracker);
                        try (RecordCursor cursor = inner.getCursor(ctx)) {
                            Assert.assertEquals(20L, countCursor(cursor));
                        } finally {
                            ctx.setMemoryTracker(null);
                        }
                        Assert.assertEquals(0L, tracker.getUsed());
                    }
                    Assert.assertTrue("Run 0 selective query should run parallel", reducePubSeq.current() > pubBefore);

                    // Run 1: transient unselective spike (g=1, 79,800 keys) OOMs in parallel and falls back cleanly.
                    bvs.setInt("g", 1);
                    pubBefore = reducePubSeq.current();
                    try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(tightLimit)) {
                        ctx.setMemoryTracker(tracker);
                        try (RecordCursor cursor = inner.getCursor(ctx)) {
                            final StringSink actual = new StringSink();
                            CursorPrinter.println(cursor, inner.getMetadata(), actual);
                            TestUtils.assertEquals(expectedLarge, actual);
                        } finally {
                            ctx.setMemoryTracker(null);
                        }
                        Assert.assertEquals(0L, tracker.getUsed());
                    }
                    Assert.assertTrue("Run 1 spike should attempt parallel before OOM fallback", reducePubSeq.current() > pubBefore);

                    // Runs 2..9 (8 backoff runs): selective query (g=0) skips parallel during backoff window.
                    bvs.setInt("g", 0);
                    pubBefore = reducePubSeq.current();
                    for (int run = 0; run < 8; run++) {
                        try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(tightLimit)) {
                            ctx.setMemoryTracker(tracker);
                            try (RecordCursor cursor = inner.getCursor(ctx)) {
                                Assert.assertEquals(20L, countCursor(cursor));
                            } finally {
                                ctx.setMemoryTracker(null);
                            }
                            Assert.assertEquals(0L, tracker.getUsed());
                        }
                    }
                    Assert.assertEquals("8 backoff runs should stay local", pubBefore, reducePubSeq.current());

                    // Run 10: backoff exhausted -> re-probes parallel, succeeds, and clears OOM hint.
                    pubBefore = reducePubSeq.current();
                    try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(tightLimit)) {
                        ctx.setMemoryTracker(tracker);
                        try (RecordCursor cursor = inner.getCursor(ctx)) {
                            Assert.assertEquals(20L, countCursor(cursor));
                        } finally {
                            ctx.setMemoryTracker(null);
                        }
                        Assert.assertEquals(0L, tracker.getUsed());
                    }
                    Assert.assertTrue("Run 10 must re-probe and recover to parallel", reducePubSeq.current() > pubBefore);

                    // Run 11: stays parallel immediately after recovery.
                    pubBefore = reducePubSeq.current();
                    try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(tightLimit)) {
                        ctx.setMemoryTracker(tracker);
                        try (RecordCursor cursor = inner.getCursor(ctx)) {
                            Assert.assertEquals(20L, countCursor(cursor));
                        } finally {
                            ctx.setMemoryTracker(null);
                        }
                        Assert.assertEquals(0L, tracker.getUsed());
                    }
                    Assert.assertTrue("Run 11 must remain parallel after recovery", reducePubSeq.current() > pubBefore);

                    // Paired threshold and exponential backoff check on atom directly:
                    // OOM 1 at (1000, 10000) followed by OOM 2 at (2000, 50000) must store the paired
                    // (2000, 50000) threshold rather than merging max(bytes)=2000 with min(rows)=10000.
                    atom.clearParallelOomHint();
                    atom.recordParallelOom(1_000L, 10_000L);
                    atom.recordParallelOom(2_000L, 50_000L);
                    try (LimitedMemoryTracker tracker1500 = new LimitedMemoryTracker(1_500L)) {
                        Assert.assertFalse(
                                "paired threshold (2000, 50000) must not suppress smaller row count 10000",
                                atom.shouldSkipParallelAfterOom(tracker1500, 10_000L)
                        );
                        // Second consecutive OOM doubled the backoff window from 8 to 16.
                        for (int i = 0; i < 16; i++) {
                            Assert.assertTrue(
                                    "expected backoff skip #" + i,
                                    atom.shouldSkipParallelAfterOom(tracker1500, 50_000L)
                            );
                        }
                        Assert.assertFalse(
                                "17th call after 2nd OOM must re-probe",
                                atom.shouldSkipParallelAfterOom(tracker1500, 50_000L)
                        );
                    }
                }
            } finally {
                pool.halt();
            }
        });
    }

    private static long countCursor(RecordCursor cursor) {
        long n = 0;
        while (cursor.hasNext()) {
            n++;
        }
        return n;
    }

    private static void assertBreach(String sql, Class<?> expectedFactory) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            final CompiledQuery cq = compiler.compile(sql, sqlExecutionContext);
            try (RecordCursorFactory factory = cq.getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                assertInTree(factory, expectedFactory);
                //noinspection StatementWithEmptyBody
                while (cursor.hasNext()) {
                    // drain until breach
                }
                Assert.fail("expected per-query memory breach");
            } catch (CairoException e) {
                Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
            }
        }
    }

    private static void assertInTree(RecordCursorFactory factory, Class<?> factoryClass) {
        RecordCursorFactory cur = factory;
        while (cur != null) {
            if (factoryClass.isInstance(cur)) {
                return;
            }
            RecordCursorFactory next = cur.getBaseFactory();
            if (next == cur) {
                break;
            }
            cur = next;
        }
        Assert.fail("expected " + factoryClass.getSimpleName() + " in base chain of " + factory.getClass().getSimpleName());
    }
}
