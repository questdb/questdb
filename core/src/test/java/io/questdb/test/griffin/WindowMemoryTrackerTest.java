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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.engine.window.CachedWindowLightRecordCursorFactory;
import io.questdb.griffin.engine.window.CachedWindowRecordCursorFactory;
import io.questdb.griffin.engine.window.WindowRecordCursorFactory;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * SQL-level tests that exercise the per-query memory limit through the
 * tracker-aware per-partition {@code Map} owned by partitioned window functions
 * ({@link io.questdb.griffin.engine.functions.window.BasePartitionedWindowFunction}
 * and {@link io.questdb.griffin.engine.functions.window.BasePartitionedBivariateWindowFunction}).
 * <p>
 * Both window cursors ({@link WindowRecordCursorFactory} streaming and
 * {@link CachedWindowRecordCursorFactory} cached) bind the active workload's
 * MemoryTracker on each window function before reopening its map, and the base
 * classes free the eager map backing in their constructor so the first reopen()
 * allocates it under the bound tracker. A runaway {@code PARTITION BY} over a
 * high-cardinality key therefore crosses the per-query limit at the map's growth.
 * <p>
 * The per-partition map, the RANGE-frame value ring buffer ({@code MemoryARW}) and
 * the partitioned ROWS-frame ring buffer are wired. The {@code PARTITION BY}-only
 * tests exercise the map (their only unbounded native structure); the
 * {@code RANGE BETWEEN ... PRECEDING} tests exercise the ring buffer. The
 * non-partition range test is the cleanest buffer proof: with no {@code PARTITION BY}
 * there is no map on the path, so a breach is charged solely to the buffer.
 * <p>
 * A NON-partitioned ROWS-frame buffer, and a NON-partitioned lag()/lead() ring, are
 * sized from a constant in the query text and stay on global-only accounting. The
 * {@code testStreamingRowsFrameBufferStaysOffTheQueryLimit},
 * {@code testStreamingSmallRowsFrameDoesNotChargeAWindowStorePage} and
 * {@code testStreamingLagDoesNotChargeAWindowStorePage} cases assert that such a
 * query does NOT breach, however large the literal - the last two at the shipped
 * 1 MiB page size, which is where the regression bit. Their partitioned counterpart
 * ({@code testPartitionRowsFrameBufferFailsOnLargeFrame}) asserts the opposite,
 * because there one ring exists per partition.
 * <p>
 * The per-query limit is applied per test in {@link #setUp()} via
 * {@code setProperty} so it survives the per-test override reset; the provider
 * reads it live on each tracker acquisition.
 */
public class WindowMemoryTrackerTest extends AbstractCairoTest {

    @Before
    public void setUp() {
        super.setUp();
        // 256 KiB: a high-cardinality PARTITION BY map (tens of thousands of keys)
        // crosses it, while a handful of partitions fit comfortably.
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256 * 1024L);
        // Shrink the window-store page so a range-frame ring buffer starts small (one
        // 4 KiB page) and a runaway frame breaches the 256 KiB limit after a few
        // doublings, while a small input stays comfortably under it. The default is
        // 1 MiB, which would breach on the first allocation.
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_STORE_PAGE_SIZE, 4 * 1024L);
        // Route the cached-window release tests below through CachedWindowRecordCursorFactory
        // (record store + encoded sort buffers + partition map). The encode-eligible,
        // fixed-width-output queries here would otherwise default to the LIGHT factory; the
        // dedicated testCachedLight* tests re-enable it to cover that path explicitly.
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHED_LIGHT_ENABLED, "false");
        sqlExecutionContext.setQueryEngine(configuration.getSqlQueryEngine());
    }

    @Test
    public void testCachedLightPartitionFailsOnHighCardinality() throws Exception {
        // rank() over (partition by k order by v) on the LIGHT path. A high-cardinality key
        // plus the narrow store and row-id list materializing every row breach the per-query
        // limit; without the tracker bound on the light cursor this query would never breach.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHED_LIGHT_ENABLED, "true");
            execute("CREATE TABLE tab AS (SELECT x AS k, x::double AS v FROM long_sequence(200_000))");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile(
                        "SELECT k, rank() OVER (PARTITION BY k ORDER BY v) FROM tab",
                        sqlExecutionContext);
                try (RecordCursorFactory factory = cq.getRecordCursorFactory()) {
                    assertInTree(factory, CachedWindowLightRecordCursorFactory.class);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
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
        });
    }

    @Test
    public void testCachedLightPartitionReleasesAllocations() throws Exception {
        // rank() over (partition by k order by v) on the LIGHT path. The light cursor binds
        // the tracker on its narrow store, row-id list, sort buffers and map before reopen();
        // repeated getCursor/close cycles must release every byte (assertMemoryLeak checks it).
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHED_LIGHT_ENABLED, "true");
            execute("CREATE TABLE tab AS (SELECT (x % 50) AS k, x::double AS v FROM long_sequence(2_000))");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile("SELECT k, rank() OVER (PARTITION BY k ORDER BY v) FROM tab", sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, CachedWindowLightRecordCursorFactory.class);
                for (int i = 0; i < 10; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals("iteration " + i, 2_000, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testCachedLightPercentilePartitionListFailsOnHighCardinality() throws Exception {
        // The light-path twin of testPercentilePartitionListFailsOnHighCardinality. The scalar
        // percentile window functions keep one value list per partition in listMemory; the light
        // cursor binds the tracker on every function before reopen(), so the lists must charge
        // the per-query counter. Without the binding the query tracks about 96 KiB and completes.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHED_LIGHT_ENABLED, "true");
            execute("CREATE TABLE tab AS (SELECT x AS k, x::double AS v FROM long_sequence(2_000))");
            drainWalQueue();
            if (isBatchEngine()) {
                // Counting-sort grouping avoids the row store and fits 2,000 partitions inside
                // 256 KiB; tighten to 64 KiB so BATCH still exercises per-query limit breach.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64 * 1024L);
            }
            final String[] functions = {
                    "percentile_disc(v, 0.5)",
                    "percentile_cont(v, 0.5)",
                    "quantile_disc(v, 0.5)",
                    "quantile_cont(v, 0.5)",
                    "percentile_disc(v::long, 0.5)",
                    "quantile_disc(v::long, 0.5)"
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String function : functions) {
                    try (RecordCursorFactory factory = compiler.compile(
                            "SELECT k, " + function + " OVER (PARTITION BY k) FROM tab",
                            sqlExecutionContext).getRecordCursorFactory()) {
                        assertInTree(factory, CachedWindowLightRecordCursorFactory.class);
                        assertQueryMemoryLimitExceeded(factory, MemoryTag.NATIVE_CIRCULAR_BUFFER);
                    }
                }
            }
            Assert.assertEquals("busy reader count", 0, engine.getBusyReaderCount());
        });
    }

    @Test
    public void testCachedPartitionWindowReleasesAllocations() throws Exception {
        // rank() over (partition by k order by v) routes through the cached window
        // cursor, which binds the tracker on the partition map (and the encoded sort
        // buffers) before reopen(). A small input fits the limit; repeated
        // getCursor/close cycles must release every byte the lazy map allocates.
        // assertMemoryLeak around the loop is the load-bearing check - the
        // constructor's eager-backing free plus the per-cursor reopen/reset must net
        // to zero on the per-query counter.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT (x % 50) AS k, x::double AS v FROM long_sequence(2_000))");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile("SELECT k, rank() OVER (PARTITION BY k ORDER BY v) FROM tab", sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, CachedWindowRecordCursorFactory.class);
                for (int i = 0; i < 10; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals("iteration " + i, 2_000, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testCumeDistPartitionMapFailsOnMapAllocation() throws Exception {
        // cume_dist() is TWO_PASS, so it routes through the cached (non-light) window cursor,
        // whose of() reopens each function's tracker-bound partition map (line "reopen(allFunctions)")
        // before the record chain is built. Inflating the small-map key capacity makes that map's
        // first allocation alone exceed the per-query limit, so the breach is charged to the map
        // itself: the chain is still empty at of() time and the encoded sort buffer (sized by the
        // window tree key page size, not the small-map knob) stays well under the limit. This
        // isolates CumeDistFunction.setMemoryTracker on the map - without it the map allocates on
        // the global counter only and the query never breaches. The getCursor() catch must also
        // free the base cursor taken inside of(), so no reader is left busy.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT (x % 100) AS k, x::double AS v FROM long_sequence(1_000))");
            drainWalQueue();
            // A 64K-entry map backing dwarfs the 256 KiB limit; set after table creation so only
            // the window query's partition map is inflated.
            final boolean isBatch = isBatchEngine();
            if (isBatch) {
                // CAIRO_SQL_SMALL_MAP_KEY_CAPACITY sizes LEGACY's partition map only; on BATCH,
                // tighten CAIRO_QUERY_MEMORY_LIMIT_BYTES to verify OOM cleanup and reader release.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L);
            } else {
                setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_KEY_CAPACITY, 64 * 1024);
            }
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile("SELECT k, cume_dist() OVER (PARTITION BY k ORDER BY v) FROM tab", sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, CachedWindowRecordCursorFactory.class);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    if (isBatch) {
                        while (cursor.hasNext()) {
                            // BATCH may breach during execution rather than inside getCursor()
                        }
                    }
                    Assert.fail("expected per-query memory breach, got cursor: " + cursor);
                } catch (CairoException e) {
                    Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
                }
                Assert.assertNull(sqlExecutionContext.getMemoryTracker());
            }
            Assert.assertEquals("busy reader count", 0, engine.getBusyReaderCount());
        });
    }

    @Test
    public void testCumeDistPartitionReleasesAllocations() throws Exception {
        // cume_dist() over (partition by k order by v) routes through the cached window
        // cursor. Its per-partition map (now lazy/openOnInit=false) and its deferred-offsets
        // ring must free symmetrically across getCursor/close cycles. The (x%20, x%10) shape
        // puts every row of a partition into one peer group, so the ring accumulates the
        // whole partition before flushing, exercising both structures. With the per-query
        // limit active, an asymmetric alloc/free would leak or drive the counter negative;
        // assertMemoryLeak around the loop is the load-bearing check.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT (x % 20) AS k, (x % 10)::double AS v FROM long_sequence(2_000))");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile("SELECT k, cume_dist() OVER (PARTITION BY k ORDER BY v) FROM tab", sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, CachedWindowRecordCursorFactory.class);
                for (int i = 0; i < 10; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals("iteration " + i, 2_000, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testNonPartitionedRowsFrameBufferReleasesAllocations() throws Exception {
        // The global-only sibling of testRowsFrameBufferReleasesAllocations. This branch moved
        // the non-partitioned ring's initBuffer() out of the constructor into reopen()/toTop(),
        // so repeated open/close cycles are worth pinning even though the ring is no longer
        // charged to the per-query tracker: allocate and free must still pair on the global
        // counter, which assertMemoryLeak around the loop checks.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT x::double AS v, timestamp_sequence(0, 1) AS ts " +
                    "FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(
                         "SELECT ts, avg(v) OVER (ORDER BY ts ROWS BETWEEN 1_000 PRECEDING AND CURRENT ROW) FROM tab",
                         sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, WindowRecordCursorFactory.class);
                for (int i = 0; i < 10; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals("iteration " + i, 2_000, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testNtilePartitionMapFailsOnMapAllocation() throws Exception {
        // ntile(4) is TWO_PASS, so it routes through the cached (non-light) window cursor, whose
        // of() reopens each function's tracker-bound partition map before the record chain is built.
        // Inflating the small-map key capacity makes that map's first allocation alone exceed the
        // per-query limit, so the breach is charged to the map itself (the chain is empty at of()
        // time and the encoded sort buffer stays under the limit). This isolates
        // NtileFunction.setMemoryTracker on the map - without it the map allocates on the global
        // counter only and the query never breaches. The getCursor() catch must also free the base
        // cursor taken inside of(), so no reader is left busy.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT (x % 100) AS k, x::double AS v FROM long_sequence(1_000))");
            drainWalQueue();
            // A 64K-entry map backing dwarfs the 256 KiB limit; set after table creation so only
            // the window query's partition map is inflated.
            final boolean isBatch = isBatchEngine();
            if (isBatch) {
                // CAIRO_SQL_SMALL_MAP_KEY_CAPACITY sizes LEGACY's partition map only; on BATCH,
                // tighten CAIRO_QUERY_MEMORY_LIMIT_BYTES to verify OOM cleanup and reader release.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L);
            } else {
                setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_KEY_CAPACITY, 64 * 1024);
            }
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile("SELECT k, ntile(4) OVER (PARTITION BY k ORDER BY v) FROM tab", sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, CachedWindowRecordCursorFactory.class);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    if (isBatch) {
                        while (cursor.hasNext()) {
                            // BATCH may breach during execution rather than inside getCursor()
                        }
                    }
                    Assert.fail("expected per-query memory breach, got cursor: " + cursor);
                } catch (CairoException e) {
                    Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
                }
                Assert.assertNull(sqlExecutionContext.getMemoryTracker());
            }
            Assert.assertEquals("busy reader count", 0, engine.getBusyReaderCount());
        });
    }

    @Test
    public void testNtilePartitionReleasesAllocations() throws Exception {
        // ntile(n) over (partition by k order by v) routes through the cached window cursor.
        // Its per-partition map is now lazy/openOnInit=false and tracker-bound, so repeated
        // getCursor/close cycles must net to zero on the per-query counter. assertMemoryLeak
        // around the loop catches an asymmetric alloc/free in the lazy reopen/reset cycle.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT (x % 50) AS k, x::double AS v FROM long_sequence(2_000))");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile("SELECT k, ntile(4) OVER (PARTITION BY k ORDER BY v) FROM tab", sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, CachedWindowRecordCursorFactory.class);
                for (int i = 0; i < 10; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals("iteration " + i, 2_000, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testPartitionRangeFrameBufferFailsOnHighDensity() throws Exception {
        // avg(v) over (partition by k order by ts range between ... preceding and current
        // row) with only a handful of partitions keeps the per-partition map tiny, so the
        // breach is charged to the shared range ring buffer (MemoryARW) sliced per
        // partition. Exercises the partition variant's setMemoryTracker: super binds the
        // map, the override binds the buffer.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT (x % 4) AS k, x::double AS v, timestamp_sequence(0, 1) AS ts " +
                    "FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile(
                        "SELECT k, avg(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 100_000_000 PRECEDING AND CURRENT ROW) FROM tab",
                        sqlExecutionContext);
                try (RecordCursorFactory factory = cq.getRecordCursorFactory()) {
                    assertInTree(factory, WindowRecordCursorFactory.class);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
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
        });
    }

    @Test
    public void testPartitionRowsFrameBufferFailsOnLargeFrame() throws Exception {
        // The ROWS-frame counterpart of testPartitionRangeFrameBufferFailsOnHighDensity, and the
        // scenario the tracker gap was about: under PARTITION BY ... ROWS the ring buffers scale
        // with partition cardinality, yet only the map used to be bound.
        //
        // Keep the key count tiny (4) and the frame huge, so the map (4 entries) is negligible and
        // the per-partition ring buffers dominate: each partition reserves 50k slots * 8 bytes =
        // 400 KiB, so the four of them reach ~1.6 MiB against a 256 KiB limit. A breach here can
        // therefore only come from the ring buffers, not from the map that was already bound.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT (x % 4) AS k, x::double AS v, timestamp_sequence(0, 1) AS ts " +
                    "FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile(
                        "SELECT k, avg(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 50_000 PRECEDING AND CURRENT ROW) FROM tab",
                        sqlExecutionContext);
                try (RecordCursorFactory factory = cq.getRecordCursorFactory()) {
                    assertInTree(factory, WindowRecordCursorFactory.class);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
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
        });
    }

    @Test
    public void testPercentRankPartitionMapFailsOnMapAllocation() throws Exception {
        // percent_rank() is TWO_PASS, so it routes through the cached (non-light) window cursor,
        // whose of() reopens each function's tracker-bound partition map before the record chain is
        // built. Inflating the small-map key capacity makes that map's first allocation alone exceed
        // the per-query limit, so the breach is charged to the map itself (the chain is empty at
        // of() time and the encoded sort buffer stays under the limit). This isolates
        // PercentRankFunction.setMemoryTracker on the map - without it the map allocates on the
        // global counter only and the query never breaches. The getCursor() catch must also free the
        // base cursor taken inside of(), so no reader is left busy.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT (x % 100) AS k, x::double AS v FROM long_sequence(1_000))");
            drainWalQueue();
            // A 64K-entry map backing dwarfs the 256 KiB limit; set after table creation so only
            // the window query's partition map is inflated.
            final boolean isBatch = isBatchEngine();
            if (isBatch) {
                // CAIRO_SQL_SMALL_MAP_KEY_CAPACITY sizes LEGACY's partition map only; on BATCH,
                // tighten CAIRO_QUERY_MEMORY_LIMIT_BYTES to verify OOM cleanup and reader release.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L);
            } else {
                setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_KEY_CAPACITY, 64 * 1024);
            }
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile("SELECT k, percent_rank() OVER (PARTITION BY k ORDER BY v) FROM tab", sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, CachedWindowRecordCursorFactory.class);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    if (isBatch) {
                        while (cursor.hasNext()) {
                            // BATCH may breach during execution rather than inside getCursor()
                        }
                    }
                    Assert.fail("expected per-query memory breach, got cursor: " + cursor);
                } catch (CairoException e) {
                    Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
                }
                Assert.assertNull(sqlExecutionContext.getMemoryTracker());
            }
            Assert.assertEquals("busy reader count", 0, engine.getBusyReaderCount());
        });
    }

    @Test
    public void testPercentRankPartitionReleasesAllocations() throws Exception {
        // percent_rank() over (partition by k order by v) routes through the cached window
        // cursor. Its per-partition map is now lazy/openOnInit=false and tracker-bound, so
        // repeated getCursor/close cycles must net to zero on the per-query counter.
        // assertMemoryLeak around the loop catches an asymmetric alloc/free in the lazy cycle.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT (x % 50) AS k, x::double AS v FROM long_sequence(2_000))");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile("SELECT k, percent_rank() OVER (PARTITION BY k ORDER BY v) FROM tab", sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, CachedWindowRecordCursorFactory.class);
                for (int i = 0; i < 10; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals("iteration " + i, 2_000, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testPercentileArrayPartitionResultsFailOnManyPercentiles() throws Exception {
        // The partitioned DOUBLE[] percentile functions keep each partition's results in
        // resultMemory: 8 B of count plus 8 B per percentile, per key. With 200 keys and 200
        // percentiles that is about 314 KiB, over the 256 KiB limit on its own, while the value
        // lists hold one value per key, as in the scalar control. The scalar form finishes, so the
        // lists, the map and the chain fit; the array forms must breach on resultMemory
        // (NATIVE_CIRCULAR_BUFFER) in preparePass2. Without the binding they breach later, when
        // pass2 writes the arrays into the record chain (NATIVE_RECORD_CHAIN).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT x AS k, x::double AS v FROM long_sequence(200))");
            drainWalQueue();
            final StringBuilder percentiles = new StringBuilder("ARRAY[0.5");
            for (int i = 1; i < 200; i++) {
                percentiles.append(", 0.5");
            }
            percentiles.append(']');
            final String[] functions = {
                    "percentile_disc(v, " + percentiles + ")",
                    "percentile_cont(v, " + percentiles + ")"
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertPercentileReleasesAllocations(
                        compiler,
                        "SELECT k, percentile_disc(v, 0.5) OVER (PARTITION BY k) FROM tab",
                        CachedWindowRecordCursorFactory.class,
                        200
                );
                for (String function : functions) {
                    try (RecordCursorFactory factory = compiler.compile(
                            "SELECT k, " + function + " OVER (PARTITION BY k) FROM tab",
                            sqlExecutionContext).getRecordCursorFactory()) {
                        assertInTree(factory, CachedWindowRecordCursorFactory.class);
                        assertQueryMemoryLimitExceeded(factory, MemoryTag.NATIVE_CIRCULAR_BUFFER);
                    }
                }
            }
            Assert.assertEquals("busy reader count", 0, engine.getBusyReaderCount());
        });
    }

    @Test
    public void testPercentilePartitionListFailsOnHighCardinality() throws Exception {
        // Percentile window functions are TWO_PASS and keep one value list per partition in
        // listMemory (and, for the DOUBLE[] forms, the per-partition results in resultMemory).
        // Both grow with the input, so setMemoryTracker must bind them. 2_000 unique keys cost
        // about 600 KiB with the lists charged, against a 256 KiB limit; without the binding the
        // query tracks 131 KiB (scalar) or 213 KiB (DOUBLE[]) and completes.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT x AS k, x::double AS v FROM long_sequence(2_000))");
            drainWalQueue();
            if (isBatchEngine()) {
                // Counting-sort grouping avoids the row store and fits 2,000 partitions inside
                // 256 KiB; tighten to 64 KiB so BATCH still exercises per-query limit breach.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64 * 1024L);
            }
            final String[] functions = {
                    "percentile_disc(v, 0.5)",
                    "percentile_cont(v, 0.5)",
                    "quantile_disc(v, 0.5)",
                    "percentile_disc(v::long, 0.5)",
                    "percentile_disc(v, ARRAY[0.5, 0.9])",
                    "percentile_cont(v, ARRAY[0.5, 0.9])"
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String function : functions) {
                    try (RecordCursorFactory factory = compiler.compile(
                            "SELECT k, " + function + " OVER (PARTITION BY k) FROM tab",
                            sqlExecutionContext).getRecordCursorFactory()) {
                        assertInTree(factory, CachedWindowRecordCursorFactory.class);
                        assertQueryMemoryLimitExceeded(factory, MemoryTag.NATIVE_CIRCULAR_BUFFER);
                    }
                }
            }
            Assert.assertEquals("busy reader count", 0, engine.getBusyReaderCount());
        });
    }

    @Test
    public void testPercentilePartitionMapFailsOnMapAllocation() throws Exception {
        // The partitioned percentile functions, scalar and DOUBLE[], keep their per-partition
        // map tracker-bound through BasePartitionedWindowFunction.setMemoryTracker, which their
        // own setMemoryTracker overrides must still call. As in
        // testCumeDistPartitionMapFailsOnMapAllocation, an inflated small-map key capacity makes
        // the map's first allocation at cursor open alone exceed the per-query limit, so the
        // breach comes from the map before any value list exists. Without the super call the map
        // allocates on the global counter only and the 100-key query completes.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT (x % 100) AS k, x::double AS v FROM long_sequence(1_000))");
            drainWalQueue();
            // A 64K-entry map backing dwarfs the 256 KiB limit; set after table creation so only
            // the window query's partition map is inflated.
            final boolean isBatch = isBatchEngine();
            if (isBatch) {
                // CAIRO_SQL_SMALL_MAP_KEY_CAPACITY sizes LEGACY's partition map only; on BATCH,
                // tighten CAIRO_QUERY_MEMORY_LIMIT_BYTES to verify OOM cleanup and reader release.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L);
            } else {
                setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_KEY_CAPACITY, 64 * 1024);
            }
            final String[] functions = {
                    "percentile_disc(v, 0.5)",
                    "percentile_cont(v, 0.5)",
                    "percentile_disc(v::long, 0.5)",
                    "percentile_disc(v, ARRAY[0.5, 0.9])",
                    "percentile_cont(v, ARRAY[0.5, 0.9])"
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String function : functions) {
                    try (RecordCursorFactory factory = compiler.compile(
                            "SELECT k, " + function + " OVER (PARTITION BY k) FROM tab",
                            sqlExecutionContext).getRecordCursorFactory()) {
                        assertInTree(factory, CachedWindowRecordCursorFactory.class);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            if (isBatch) {
                                while (cursor.hasNext()) {
                                    // BATCH may breach during execution rather than inside getCursor()
                                }
                            }
                            Assert.fail("expected per-query memory breach for " + function + ", got cursor: " + cursor);
                        } catch (CairoException e) {
                            Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                            TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
                        }
                        Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                    }
                }
            }
            Assert.assertEquals("busy reader count", 0, engine.getBusyReaderCount());
        });
    }

    @Test
    public void testPercentileWholeResultSetListChargesItsFirstPage() throws Exception {
        // OVER () keeps every value in one listMemory, whose first page is a whole window-store
        // page. With a 256 KiB page and a 384 KiB limit, the record chain's first page fits and
        // the list's first page breaches, so the breach isolates the list. avg(v) OVER () is the
        // control: it allocates only the chain page and must complete under the same settings.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT x AS k, x::double AS v FROM long_sequence(100))");
            drainWalQueue();
            // Set after table creation so only the window query sees the inflated page size.
            // CAIRO_SQL_WINDOW_STORE_PAGE_SIZE inflates LEGACY's percentile listMemory first page
            // only, while BATCH sizes buffers to the 100 input rows; tighten to 64L on BATCH to
            // verify per-query limit enforcement before lifting to 384 KiB for the control query.
            final boolean isBatch = isBatchEngine();
            setProperty(PropertyKey.CAIRO_SQL_WINDOW_STORE_PAGE_SIZE, 256 * 1024L);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, isBatch ? 64L : 384 * 1024L);
            final String[] functions = {
                    "percentile_disc(v, 0.5)",
                    "percentile_cont(v, 0.5)",
                    "percentile_disc(v::long, 0.5)",
                    "percentile_disc(v, ARRAY[0.5, 0.9])",
                    "percentile_cont(v, ARRAY[0.5, 0.9])"
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String function : functions) {
                    try (RecordCursorFactory factory = compiler.compile(
                            "SELECT k, " + function + " OVER () FROM tab",
                            sqlExecutionContext).getRecordCursorFactory()) {
                        assertInTree(factory, CachedWindowRecordCursorFactory.class);
                        assertQueryMemoryLimitExceeded(factory, MemoryTag.NATIVE_CIRCULAR_BUFFER);
                    }
                }
                if (isBatch) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 384 * 1024L);
                }
                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT k, avg(v) OVER () FROM tab",
                        sqlExecutionContext).getRecordCursorFactory()) {
                    assertInTree(factory, CachedWindowRecordCursorFactory.class);
                    assertReleasesAllocations(factory, 100);
                }
            }
            Assert.assertEquals("busy reader count", 0, engine.getBusyReaderCount());
        });
    }

    @Test
    public void testPercentileWindowListsReleaseAllocations() throws Exception {
        // Each percentile window shape allocates its lists under the tracker the cursor bound and
        // frees them in reset() against the same tracker. Ten getCursor/toTop/close cycles per
        // shape must leave the per-query counter at zero after every close. The all-NULL input
        // never writes to the lists, and the empty table never reaches pass1 at all.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT (x % 50) AS k, x::double AS v FROM long_sequence(2_000))");
            execute("CREATE TABLE empty_tab (k LONG, v DOUBLE)");
            drainWalQueue();
            final String[] scalarQueries = {
                    "SELECT k, percentile_disc(v, 0.5) OVER (PARTITION BY k) FROM tab",
                    "SELECT k, percentile_cont(v, 0.5) OVER (PARTITION BY k) FROM tab",
                    "SELECT k, percentile_disc(v, 0.5) OVER () FROM tab",
                    "SELECT k, percentile_cont(v, 0.5) OVER () FROM tab",
                    "SELECT k, percentile_disc(NULL::double, 0.5) OVER (PARTITION BY k) FROM tab",
                    "SELECT k, percentile_disc(NULL::double, 0.5) OVER () FROM tab",
                    "SELECT k, percentile_disc(v::long, 0.5) OVER (PARTITION BY k) FROM tab",
                    "SELECT k, percentile_disc(v::long, 0.5) OVER () FROM tab",
                    "SELECT k, percentile_disc(NULL::long, 0.5) OVER (PARTITION BY k) FROM tab",
                    "SELECT k, percentile_disc(NULL::long, 0.5) OVER () FROM tab"
            };
            final String[] arrayQueries = {
                    "SELECT k, percentile_disc(v, ARRAY[0.5, 0.9]) OVER (PARTITION BY k) FROM tab",
                    "SELECT k, percentile_cont(v, ARRAY[0.5, 0.9]) OVER (PARTITION BY k) FROM tab",
                    "SELECT k, percentile_disc(v, ARRAY[0.5, 0.9]) OVER () FROM tab",
                    "SELECT k, percentile_cont(v, ARRAY[0.5, 0.9]) OVER () FROM tab"
            };
            final String[] emptyQueries = {
                    "SELECT k, percentile_disc(v, 0.5) OVER (PARTITION BY k) FROM empty_tab",
                    "SELECT k, percentile_disc(k, 0.5) OVER () FROM empty_tab",
                    "SELECT k, percentile_cont(v, ARRAY[0.5, 0.9]) OVER () FROM empty_tab"
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String query : scalarQueries) {
                    assertPercentileReleasesAllocations(compiler, query, CachedWindowRecordCursorFactory.class, 2_000);
                }
                for (String query : arrayQueries) {
                    assertPercentileReleasesAllocations(compiler, query, CachedWindowRecordCursorFactory.class, 2_000);
                }
                for (String query : emptyQueries) {
                    assertPercentileReleasesAllocations(compiler, query, CachedWindowRecordCursorFactory.class, 0);
                }
                setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHED_LIGHT_ENABLED, "true");
                for (String query : scalarQueries) {
                    assertPercentileReleasesAllocations(compiler, query, CachedWindowLightRecordCursorFactory.class, 2_000);
                }
            }
        });
    }

    @Test
    public void testRangeFrameBufferReleasesAllocations() throws Exception {
        // Repeated getCursor/close cycles on a range-frame buffer must release every byte
        // the lazy ring allocates. assertMemoryLeak around the loop is the load-bearing
        // check: the per-cursor reopen (first alloc under the bound tracker) and reset
        // (free under the same tracker) must net to zero on the per-query counter.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT x::double AS v, timestamp_sequence(0, 1) AS ts " +
                    "FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(
                         "SELECT ts, avg(v) OVER (ORDER BY ts RANGE BETWEEN 100_000_000 PRECEDING AND CURRENT ROW) FROM tab",
                         sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, WindowRecordCursorFactory.class);
                for (int i = 0; i < 10; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals("iteration " + i, 2_000, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testRowsFrameBufferReleasesAllocations() throws Exception {
        // The symmetry check for the tracker-BOUND path. The frame is partitioned on purpose:
        // that is the shape whose ring stays bound, so this is the round trip that can go
        // wrong. The map allocates in reopen() and the ring on each partition's first row,
        // both under the tracker the cursor bound; reset() frees both against that same
        // tracker. Ten getCursor/close cycles must net to zero; assertMemoryLeak around the
        // loop is the load-bearing check. Its non-partitioned sibling covers the
        // global-only path, where the same pairing must hold on the other counter.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT (x % 4)::int AS k, x::double AS v, timestamp_sequence(0, 1) AS ts " +
                    "FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(
                         "SELECT k, avg(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 1_000 PRECEDING AND CURRENT ROW) FROM tab",
                         sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, WindowRecordCursorFactory.class);
                for (int i = 0; i < 10; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals("iteration " + i, 2_000, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testStreamingDenseRankPartitionMapFailsOnHighCardinality() throws Exception {
        // dense_rank() over (partition by k order by ts) dismisses the sort (ts is the
        // designated timestamp), so it routes through the streaming window cursor, which has
        // no record chain. dense_rank shares RankOverPartitionFunction with rank(); the
        // per-partition map is the only unbounded native structure on this path, so growing
        // one entry per distinct key past the per-query limit produces a clean isOutOfMemory()
        // breach. Without the map bound to the tracker this query would not breach at all.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT x AS k, timestamp_sequence(0, 1) AS ts " +
                    "FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile(
                        "SELECT k, dense_rank() OVER (PARTITION BY k ORDER BY ts) FROM tab",
                        sqlExecutionContext);
                try (RecordCursorFactory factory = cq.getRecordCursorFactory()) {
                    assertInTree(factory, WindowRecordCursorFactory.class);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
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
        });
    }

    @Test
    public void testStreamingFirstValueRangeBufferFailsOnHighDensity() throws Exception {
        // first_value(v) over (order by ts range ...) buffers the frame in its value ring
        // (no partition by -> no map on the path), representing the First/Last/Nth value-ring
        // family. A wide finite frame over dense timestamps grows the ring past the limit.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT x::double AS v, timestamp_sequence(0, 1) AS ts " +
                    "FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile(
                        "SELECT ts, first_value(v) OVER (ORDER BY ts RANGE BETWEEN 100_000_000 PRECEDING AND CURRENT ROW) FROM tab",
                        sqlExecutionContext);
                try (RecordCursorFactory factory = cq.getRecordCursorFactory()) {
                    assertInTree(factory, WindowRecordCursorFactory.class);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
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
        });
    }

    @Test
    public void testStreamingLagDoesNotChargeAWindowStorePage() throws Exception {
        // lag()/lead() are the same rule in a different shape: non-partitioned, with a ring
        // sized by the constant offset - one slot, eight bytes, by default. They are also the
        // most common window form there is, so charging them a whole 1 MiB page would break
        // more previously-working queries than the ROWS-frame case above.
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_STORE_PAGE_SIZE, 1024 * 1024L);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT x::double AS v, timestamp_sequence(0, 1) AS ts " +
                    "FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(
                         "SELECT ts, lag(v) OVER (ORDER BY ts) FROM tab",
                         sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, WindowRecordCursorFactory.class);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    long rows = 0;
                    while (cursor.hasNext()) {
                        rows++;
                    }
                    Assert.assertEquals(1_000, rows);
                }
            }
        });
    }

    @Test
    public void testStreamingMaxRangeBufferFailsOnHighDensity() throws Exception {
        // max(v) over (order by ts range ...) keeps TWO growable buffers: the [ts,value] value
        // ring and a monotonic deque for the frame maximum. A wide finite frame over dense
        // timestamps grows them past the limit; both are now tracker-bound, so the breach is
        // a clean isOutOfMemory(). max() also backs min() (shared MaxMin classes).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT x::double AS v, timestamp_sequence(0, 1) AS ts " +
                    "FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile(
                        "SELECT ts, max(v) OVER (ORDER BY ts RANGE BETWEEN 100_000_000 PRECEDING AND CURRENT ROW) FROM tab",
                        sqlExecutionContext);
                try (RecordCursorFactory factory = cq.getRecordCursorFactory()) {
                    assertInTree(factory, WindowRecordCursorFactory.class);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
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
        });
    }

    @Test
    public void testStreamingMaxRangeBufferReleasesAllocations() throws Exception {
        // Repeated getCursor/close cycles on max() over range must release BOTH the value ring
        // and the deque buffer. assertMemoryLeak around the loop is the load-bearing check that
        // the deque's lazy alloc/free stays symmetric on the per-query counter.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT x::double AS v, timestamp_sequence(0, 1) AS ts " +
                    "FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(
                         "SELECT ts, max(v) OVER (ORDER BY ts RANGE BETWEEN 100_000_000 PRECEDING AND CURRENT ROW) FROM tab",
                         sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, WindowRecordCursorFactory.class);
                for (int i = 0; i < 10; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals("iteration " + i, 2_000, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testStreamingPartitionMapFailsOnHighCardinality() throws Exception {
        // first_value(v) over (partition by k) routes through the streaming window
        // cursor and grows one map entry per distinct partition key. The map is the
        // only unbounded native structure on this path, so its growth past the
        // per-query limit produces a clean isOutOfMemory() breach.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT x AS k, x::double AS v FROM long_sequence(200_000))");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile("SELECT k, first_value(v) OVER (PARTITION BY k) FROM tab", sqlExecutionContext);
                try (RecordCursorFactory factory = cq.getRecordCursorFactory()) {
                    assertInTree(factory, WindowRecordCursorFactory.class);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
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
        });
    }

    @Test
    public void testStreamingPartitionMapOpenBreachDoesNotLeakReader() throws Exception {
        // of()-time breach (not the hasNext() drain the other streaming tests use): a
        // tiny limit makes the cursor's of() breach when it reopens the partition map,
        // after super.of() took the base cursor. The getCursor() catch must close the
        // cursor and free that base cursor, otherwise the leak shows as a busy reader.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT (x % 5) AS k, x::double AS v FROM long_sequence(50))");
            drainWalQueue();
            final String query = "SELECT k, first_value(v) OVER (PARTITION BY k) FROM tab";
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, WindowRecordCursorFactory.class);
                // Shrink the limit now (read live per open) so of()'s map reopen() breaches.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L);
                final boolean isBatch = isBatchEngine();
                for (int i = 0; i < 5; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        if (isBatch) {
                            while (cursor.hasNext()) {
                                // BATCH may breach during execution rather than inside getCursor()
                            }
                        }
                        Assert.fail("expected per-query memory breach, got cursor: " + cursor);
                    } catch (CairoException e) {
                        Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
                    }
                    Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                }
            }
            // Every failed open must have returned its base cursor's reader.
            Assert.assertEquals("busy reader count", 0, engine.getBusyReaderCount());
        });
    }

    @Test
    public void testStreamingPartitionMapSucceedsOnLowCardinality() throws Exception {
        // A handful of partitions keep the map well under the limit; the query
        // returns one row per input row and the tracker accounting stays balanced.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT (x % 5) AS k, x::double AS v FROM long_sequence(10_000))");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile("SELECT k, first_value(v) OVER (PARTITION BY k) FROM tab", sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, WindowRecordCursorFactory.class);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    long rows = 0;
                    while (cursor.hasNext()) {
                        rows++;
                    }
                    Assert.assertEquals(10_000, rows);
                }
            }
        });
    }

    @Test
    public void testStreamingRangeFrameBufferFailsOnHighDensity() throws Exception {
        // avg(v) over (order by ts range between ... preceding and current row) has no
        // partition by, so there is no map on the path - the only unbounded native
        // structure is the value ring buffer (MemoryARW) inside AvgOverRangeFrameFunction.
        // A wide finite frame over densely packed timestamps accumulates every row into
        // the ring, so its growth past the per-query limit is charged solely to the
        // buffer. This is the cleanest proof of the buffer wiring.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT x::double AS v, timestamp_sequence(0, 1) AS ts " +
                    "FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile(
                        "SELECT ts, avg(v) OVER (ORDER BY ts RANGE BETWEEN 100_000_000 PRECEDING AND CURRENT ROW) FROM tab",
                        sqlExecutionContext);
                try (RecordCursorFactory factory = cq.getRecordCursorFactory()) {
                    assertInTree(factory, WindowRecordCursorFactory.class);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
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
        });
    }

    @Test
    public void testStreamingRangeFrameBufferSucceedsUnderLimit() throws Exception {
        // A small input keeps the ring buffer well under the limit; the query returns one
        // row per input row and the tracker accounting stays balanced.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT x::double AS v, timestamp_sequence(0, 1) AS ts " +
                    "FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(
                         "SELECT ts, avg(v) OVER (ORDER BY ts RANGE BETWEEN 100_000_000 PRECEDING AND CURRENT ROW) FROM tab",
                         sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, WindowRecordCursorFactory.class);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    long rows = 0;
                    while (cursor.hasNext()) {
                        rows++;
                    }
                    Assert.assertEquals(2_000, rows);
                }
            }
        });
    }

    @Test
    public void testSubsampleBucketBufferFailsUnderQueryMemoryLimit() throws Exception {
        // The designated timestamp order dismisses the explicit window sort, leaving the cached-light
        // row-id/narrow stores and m4's 24-byte-per-row algorithm buffer. The input is sized so the
        // stores fit individually but their tracker-bound aggregate crosses the limit while the raw
        // bucket buffer grows. Reopening the same factory after failure also verifies stale charges are
        // released before the tracker is reused.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHED_LIGHT_ENABLED, "true");
            execute("CREATE TABLE tab AS (" +
                    "SELECT x::double AS v, timestamp_sequence(0, 1) AS ts " +
                    "FROM long_sequence(16_000)) TIMESTAMP(ts)");
            drainWalQueue();
            final boolean isBatch = isBatchEngine();
            if (isBatch) {
                // Rust m4 reads zero-copy table pages and holds a 1-byte-per-row flag array (~26 KiB
                // for 16k rows) instead of LEGACY's 24-byte-per-row buffer; tighten to 16 KiB to
                // verify breach and clean tracker release before recovery at 256 KiB.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16 * 1024L);
            }
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(
                         "SELECT ts, m4(ts, v, 100) OVER (ORDER BY ts) FROM tab",
                         sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, CachedWindowLightRecordCursorFactory.class);
                for (int i = 0; i < 3; i++) {
                    assertQueryMemoryLimitExceeded(factory);
                }
                if (isBatch) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256 * 1024L);
                    final MemoryTracker tracker;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        tracker = sqlExecutionContext.getMemoryTracker();
                        Assert.assertNotNull(tracker);
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(16_000, rows);
                    }
                    Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                    Assert.assertEquals(0, tracker.getUsed());
                }
            }
        });
    }

    @Test
    public void testSubsampleFunctionStateReleasesAllocations() throws Exception {
        // Successful repeated opens cover lazy allocation, reset, tracker rebinding, and close for
        // both the shared bucket buffer and gap-LTTB's segment/target scratch lists.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHED_LIGHT_ENABLED, "true");
            execute("CREATE TABLE tab AS (" +
                    "SELECT x::double AS v, timestamp_sequence(0, 7200000000) AS ts " +
                    "FROM long_sequence(1_000)) TIMESTAMP(ts)");
            drainWalQueue();
            final ObjList<String> queries = new ObjList<>(
                    "SELECT ts, m4(ts, v, 100) OVER (ORDER BY ts) FROM tab",
                    "SELECT ts, lttb(ts, v, 100, '1h') OVER (ORDER BY ts) FROM tab"
            );
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (int queryIndex = 0; queryIndex < queries.size(); queryIndex++) {
                    final String query = queries.getQuick(queryIndex);
                    try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                        assertInTree(factory, CachedWindowLightRecordCursorFactory.class);
                        for (int i = 0; i < 5; i++) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                long rows = 0;
                                while (cursor.hasNext()) {
                                    rows++;
                                }
                                Assert.assertEquals("iteration " + i + ", query " + query, 1_000, rows);
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testSubsampleGapLttbScratchFailsUnderQueryMemoryLimit() throws Exception {
        // Every timestamp is separated by two hours, so gap-LTTB creates one segment and one target
        // entry per row. A 768 KiB limit lets the shared row-id and algorithm buffers fill, then the
        // tracker-bound segment/target scratch growth breaches cleanly.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 768 * 1024L);
            setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHED_LIGHT_ENABLED, "true");
            execute("CREATE TABLE tab AS (" +
                    "SELECT x::double AS v, timestamp_sequence(0, 7200000000) AS ts " +
                    "FROM long_sequence(16_000)) TIMESTAMP(ts)");
            drainWalQueue();
            final boolean isBatch = isBatchEngine();
            if (isBatch) {
                // Rust lttb caps segment starts at target + 1 and holds a 1-byte-per-row flag array
                // (~26 KiB for 16k rows) instead of LEGACY's per-row scratch; tighten to 16 KiB to
                // verify breach and clean tracker release before recovery at 768 KiB.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16 * 1024L);
            }
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(
                         "SELECT ts, lttb(ts, v, 100, '1h') OVER (ORDER BY ts) FROM tab",
                         sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, CachedWindowLightRecordCursorFactory.class);
                for (int i = 0; i < 3; i++) {
                    assertQueryMemoryLimitExceeded(factory);
                }
                if (isBatch) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 768 * 1024L);
                    final MemoryTracker tracker;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        tracker = sqlExecutionContext.getMemoryTracker();
                        Assert.assertNotNull(tracker);
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(16_000, rows);
                    }
                    Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                    Assert.assertEquals(0, tracker.getUsed());
                }
            }
        });
    }

    @Test
    public void testStreamingRankPartitionMapFailsOnHighCardinality() throws Exception {
        // rank() over (partition by k order by ts) dismisses the sort (ts is the designated
        // timestamp), so it routes through the streaming window cursor, which has no record
        // chain. The per-partition map is the only unbounded native structure on this path,
        // so growing one entry per distinct key past the per-query limit produces a clean
        // isOutOfMemory() breach. Without the map bound to the tracker (the bug this fixes)
        // the map allocated against the global counter only and the query never breached.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT x AS k, timestamp_sequence(0, 1) AS ts " +
                    "FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile(
                        "SELECT k, rank() OVER (PARTITION BY k ORDER BY ts) FROM tab",
                        sqlExecutionContext);
                try (RecordCursorFactory factory = cq.getRecordCursorFactory()) {
                    assertInTree(factory, WindowRecordCursorFactory.class);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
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
        });
    }

    @Test
    public void testStreamingRowNumberPartitionMapFailsOnHighCardinality() throws Exception {
        // row_number() over (partition by k) routes through the streaming window cursor and
        // grows one LONG counter per distinct partition key. The map is the only unbounded
        // native structure on this path, so its growth past the per-query limit must produce a
        // clean isOutOfMemory() breach - it used to allocate untracked and slip past the limit.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT x AS k, x::double AS v FROM long_sequence(200_000))");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile("SELECT k, row_number() OVER (PARTITION BY k) FROM tab", sqlExecutionContext);
                try (RecordCursorFactory factory = cq.getRecordCursorFactory()) {
                    assertInTree(factory, WindowRecordCursorFactory.class);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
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
        });
    }

    @Test
    public void testStreamingRowNumberPartitionMapReleasesAllocations() throws Exception {
        // A handful of partitions keep the row_number() map well under the limit; repeated
        // getCursor/close cycles must release every byte the lazy map allocates (assertMemoryLeak
        // around the loop is the load-bearing check).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT (x % 50) AS k, x::double AS v FROM long_sequence(2_000))");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile("SELECT k, row_number() OVER (PARTITION BY k) FROM tab", sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, WindowRecordCursorFactory.class);
                for (int i = 0; i < 10; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals("iteration " + i, 2_000, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testStreamingRowsFrameBufferStaysOffTheQueryLimit() throws Exception {
        // The inverse of testPartitionRowsFrameBufferFailsOnLargeFrame, and the reason the two
        // differ. A ROWS frame sizes its buffer from the frame literal alone - 100k slots *
        // 8 bytes = ~800 KiB here - so without a PARTITION BY it is structurally capped at
        // construction and cannot run away. It therefore stays on global-only accounting and
        // must NOT breach the 256 KiB per-query limit, however large the literal. Charge it and
        // this previously-working query starts throwing.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT x::double AS v, timestamp_sequence(0, 1) AS ts " +
                    "FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(
                         "SELECT ts, avg(v) OVER (ORDER BY ts ROWS BETWEEN 100_000 PRECEDING AND CURRENT ROW) FROM tab",
                         sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, WindowRecordCursorFactory.class);
                if (isBatchEngine()) {
                    // BATCH NativeWindow charges non-partitioned ROWS frame buffers (~800 KiB for
                    // 100k slots, reallocating to a 2 MiB power-of-2 ring) to the per-query tracker
                    // instead of exempting them like LEGACY. Verify 256 KiB breaches cleanly and an
                    // 8 MiB limit succeeds with zero leak.
                    assertQueryMemoryLimitExceeded(factory);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8 * 1024 * 1024L);
                    final MemoryTracker tracker;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        tracker = sqlExecutionContext.getMemoryTracker();
                        Assert.assertNotNull(tracker);
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(200_000, rows);
                    }
                    Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                    Assert.assertEquals(0, tracker.getUsed());
                } else {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(200_000, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testStreamingSmallRowsFrameDoesNotChargeAWindowStorePage() throws Exception {
        // The user-visible half of the same rule, at the shipped page size. MemoryCARWImpl
        // allocates a whole window-store page up front, so binding the ROWS buffer to the
        // per-query tracker puts a hard floor of one page under every non-partitioned ROWS
        // query: at the 1 MiB default a 5-row frame needing 40 bytes would charge 1 MiB, and
        // any query running under a limit at or below that would throw where it used to pass.
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_STORE_PAGE_SIZE, 1024 * 1024L);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (" +
                    "SELECT x::double AS v, timestamp_sequence(0, 1) AS ts " +
                    "FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(
                         "SELECT ts, avg(v) OVER (ORDER BY ts ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) FROM tab",
                         sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, WindowRecordCursorFactory.class);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    long rows = 0;
                    while (cursor.hasNext()) {
                        rows++;
                    }
                    Assert.assertEquals(1_000, rows);
                }
            }
        });
    }

    @Test
    public void testStreamingBivariatePartitionRowsMapFailsOnHighCardinality() throws Exception {
        // covar_samp(x, y) over (partition by k rows between 1 preceding and current row) keeps
        // BOTH a per-partition ring buffer (16 bytes/partition, tracked) and an unbounded
        // per-partition map (value 8 slots = 64 bytes/partition). With a small frame the map
        // dominates. The limit sits above the ring's total but below the map's, so the query
        // breaches only when the map is charged too - it used to omit super.setMemoryTracker()
        // and leave the map untracked, slipping past the limit.
        assertMemoryLeak(() -> {
            // 2 MiB: the ring (~800 KiB at 50k partitions) stays under it; the map (>3 MiB)
            // crosses it once tracked.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2 * 1024 * 1024L);
            execute("CREATE TABLE tab AS (" +
                    "  SELECT (x * 1_000_000L)::timestamp ts, x AS k, x::double AS v, (x + 1)::double AS v2" +
                    "  FROM long_sequence(50_000)" +
                    ") TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile(
                        "SELECT k, covar_samp(v, v2) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM tab",
                        sqlExecutionContext);
                try (RecordCursorFactory factory = cq.getRecordCursorFactory()) {
                    assertInTree(factory, WindowRecordCursorFactory.class);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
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
        });
    }

    @Test
    public void testStreamingBivariatePartitionRowsMapSucceedsOnLowCardinality() throws Exception {
        // A handful of partitions keep both the ring buffer and the map well under the limit;
        // the query returns one row per input row and the tracker accounting stays balanced.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2 * 1024 * 1024L);
            execute("CREATE TABLE tab AS (" +
                    "  SELECT (x * 1_000_000L)::timestamp ts, (x % 5) AS k, x::double AS v, (x + 1)::double AS v2" +
                    "  FROM long_sequence(10_000)" +
                    ") TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(
                         "SELECT k, covar_samp(v, v2) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM tab",
                         sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, WindowRecordCursorFactory.class);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    long rows = 0;
                    while (cursor.hasNext()) {
                        rows++;
                    }
                    Assert.assertEquals(10_000, rows);
                }
            }
        });
    }

    private void assertPercentileReleasesAllocations(
            SqlCompiler compiler,
            String query,
            Class<?> expectedFactory,
            long expectedRows
    ) throws Exception {
        try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
            assertInTree(factory, expectedFactory);
            assertReleasesAllocations(factory, expectedRows);
        }
    }

    private void assertQueryMemoryLimitExceeded(RecordCursorFactory factory) throws Exception {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                // drain until breach
            }
            Assert.fail("expected per-query memory breach");
        } catch (CairoException e) {
            Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
            TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
        }
        Assert.assertNull(sqlExecutionContext.getMemoryTracker());
    }

    private void assertQueryMemoryLimitExceeded(RecordCursorFactory factory, int memoryTag) throws Exception {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                // drain until breach
            }
            Assert.fail("expected per-query memory breach");
        } catch (CairoException e) {
            Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
            TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
            if (!isBatchEngine()) {
                TestUtils.assertContains(e.getFlyweightMessage(), "memoryTag=" + memoryTag);
            }
        }
        Assert.assertNull(sqlExecutionContext.getMemoryTracker());
    }

    // assertMemoryLeak sees only the global counter; this checks the per-query tracker itself.
    // Each cycle drains the cursor, rewinds it with toTop() and drains it again, then closes it.
    // Every byte the cycle charged must be released by the time the cursor closes.
    private void assertReleasesAllocations(RecordCursorFactory factory, long expectedRows) throws Exception {
        for (int i = 0; i < 10; i++) {
            Assert.assertNull("a tracker outlived the cursor before iteration " + i, sqlExecutionContext.getMemoryTracker());
            final MemoryTracker tracker;
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                tracker = sqlExecutionContext.getMemoryTracker();
                Assert.assertNotNull("no per-query tracker at iteration " + i, tracker);
                for (int pass = 0; pass < 2; pass++) {
                    long rows = 0;
                    while (cursor.hasNext()) {
                        rows++;
                    }
                    Assert.assertEquals("iteration " + i + ", pass " + pass, expectedRows, rows);
                    cursor.toTop();
                }
                if (expectedRows > 0) {
                    Assert.assertTrue(
                            "the query charged the per-query tracker nothing at iteration " + i,
                            tracker.getUsed() > 0
                    );
                }
            }
            Assert.assertEquals(
                    "the closed cursor left the per-query tracker charged at iteration " + i,
                    0,
                    tracker.getUsed()
            );
        }
    }

    private static void assertInTree(RecordCursorFactory factory, Class<?> expected) {
        if (isBatchEngine()) {
            // BATCH compiles to BatchRecordCursorFactory rather than LEGACY's per-operator factories.
            return;
        }
        RecordCursorFactory f = factory;
        while (f != null) {
            if (expected.isInstance(f)) {
                return;
            }
            f = f.getBaseFactory();
        }
        Assert.fail("expected " + expected.getSimpleName() + " in the factory tree, but top was " + factory.getClass().getName());
    }
}
