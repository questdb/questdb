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
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.orderby.EncodedSortLimitedLightRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncTopKRecordCursorFactory;
import io.questdb.griffin.engine.window.CachedWindowRecordCursorFactory;
import io.questdb.std.MemoryTracker;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * SQL-level tests that exercise the per-query memory limit through the
 * tracker-aware sort buffer family
 * ({@link io.questdb.griffin.engine.AbstractRedBlackTree},
 * {@link io.questdb.griffin.engine.orderby.LongTreeChain},
 * {@link io.questdb.griffin.engine.orderby.LimitedSizeLongTreeChain}).
 * <p>
 * {@link io.questdb.griffin.engine.orderby.SortedLightRecordCursorFactory},
 * {@link io.questdb.griffin.engine.orderby.LimitedSizeSortedLightRecordCursorFactory},
 * {@link io.questdb.griffin.engine.window.CachedWindowRecordCursorFactory},
 * and {@link io.questdb.griffin.engine.table.AsyncTopKAtom} construct their
 * tree chains with deferred allocation (lazy mode) and bind the active
 * workload's MemoryTracker before the first cursor open. The malloc/free
 * pairs that follow are charged symmetrically to the per-query counter;
 * a runaway sort crosses the limit and fails at the offending allocation
 * site.
 * <p>
 * The two {@code AsyncTopK} tests here breach through the atom's <em>encoded</em>
 * buffer, not its tree chain: with the default
 * {@code cairo.sql.orderby.sort.enabled=true} the atom never picks the tree.
 * <p>
 * The per-query limit is applied per test in {@link #setUp()} via
 * {@code setProperty} so it survives the per-test override reset; the provider
 * reads it live on each tracker acquisition. Tests that should breach the limit
 * use large workloads; tests that should succeed use small ones.
 */
public class SortMemoryTrackerTest extends AbstractCairoTest {

    @Before
    public void setUp() {
        super.setUp();
        // 512 KiB: large enough for the 128 KiB key + 128 KiB value initial
        // sort allocations on small inputs, small enough that a runaway sort
        // breaches after one or two heap doublings.
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512 * 1024L);
        // Shrink the CachedWindow record store page (default 1 MiB) so its
        // tracker-bound RecordArray fits under the limit on small partitions; a
        // large partition still grows it past the limit. The defaults would
        // breach on the very first record-store page.
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_STORE_PAGE_SIZE, 64 * 1024L);
        // Route the cached-window tests below through the tree-based CachedWindowRecordCursorFactory
        // (record store + encoded sort buffers). The encode-eligible, fixed-width-output queries
        // here would otherwise default to the LIGHT factory; that path's tracker binding is covered
        // explicitly by WindowMemoryTrackerTest's testCachedLight* tests.
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHED_LIGHT_ENABLED, "false");
        sqlExecutionContext.setQueryEngine(configuration.getSqlQueryEngine());
    }

    @Test
    public void testAsyncTopKFailsOnLargeTopN() throws Exception {
        // A parallel ORDER BY ... LIMIT N with a fixed-width key (LONG x) takes AsyncTopK's encoded path:
        // reopen() binds the per-query tracker on the owner plus one EncodedTopKBuffer per worker, whose
        // combined initial entry heaps cross the per-query limit during the cursor's open. The breach
        // surfaces with isOutOfMemory() set; without the binding the buffers escape the limit and the
        // query completes.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT x, x::timestamp ts FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            final String sql = "SELECT * FROM tab WHERE x > 0 ORDER BY x LIMIT 50_000";
            try (SqlExecutionContext parallelCtx = TestUtils.createSqlExecutionCtx(engine, 4);
                 SqlCompiler compiler = engine.getSqlCompiler()) {
                parallelCtx.setQueryEngine(sqlExecutionContext.getQueryEngine());
                try (RecordCursorFactory factory = compiler.compile(sql, parallelCtx).getRecordCursorFactory()) {
                    assertInTree(factory, AsyncTopKRecordCursorFactory.class, parallelCtx);
                    try (RecordCursor cursor = factory.getCursor(parallelCtx)) {
                        while (cursor.hasNext()) {
                            // drain until breach
                        }
                        Assert.fail("expected per-query memory breach");
                    } catch (CairoException e) {
                        Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
                    }
                    Assert.assertNull(parallelCtx.getMemoryTracker());
                }
            }
        });
    }

    @Test
    public void testAsyncTopKOpenFailureReleasesAllocations() throws Exception {
        // A varchar key takes AsyncTopK's encoded path - SortKeyEncoder.isSupported() accepts every type
        // ORDER BY accepts, varchar included - and the encoded buffer's variable-key heap is sized off
        // CAIRO_SQL_SORT_KEY_PAGE_SIZE; inflating it past the limit breaches in reopen() at cursor open,
        // regardless of worker count. Reusing one factory across opens checks the failed-open cleanup:
        // without it the page frame sequence is never reset and the next open trips a stale-state
        // assertion. The tree-chain arm of the same atom is covered by
        // ParallelTopKFuzzTest.testParallelTopKTreeChain, which is the only way to reach it: it needs
        // cairo.sql.orderby.sort.enabled=false, not a key type the encoder declines.
        final boolean isBatch = isBatchEngine(sqlExecutionContext);
        if (!isBatch) {
            setProperty(PropertyKey.CAIRO_SQL_SORT_KEY_PAGE_SIZE, 2 * 1024 * 1024L);
        }
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT x, cast(x AS varchar) k, x::timestamp ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            final String sql = "SELECT * FROM tab WHERE x > 0 ORDER BY k LIMIT 10";
            if (isBatch) {
                // CAIRO_SQL_SORT_KEY_PAGE_SIZE sizes LEGACY's EncodedTopKBuffer only; on BATCH,
                // tighten CAIRO_QUERY_MEMORY_LIMIT_BYTES so repeated executions breach and recover cleanly.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L);
            }
            try (SqlExecutionContext parallelCtx = TestUtils.createSqlExecutionCtx(engine, 4);
                 SqlCompiler compiler = engine.getSqlCompiler()) {
                parallelCtx.setQueryEngine(sqlExecutionContext.getQueryEngine());
                try (RecordCursorFactory factory = compiler.compile(sql, parallelCtx).getRecordCursorFactory()) {
                    assertInTree(factory, AsyncTopKRecordCursorFactory.class, parallelCtx);
                    for (int i = 0; i < 5; i++) {
                        try (RecordCursor cursor = factory.getCursor(parallelCtx)) {
                            if (isBatch) {
                                while (cursor.hasNext()) {
                                    // BATCH may breach during execution rather than inside getCursor()
                                }
                            }
                            Assert.fail("expected a per-query memory breach at iteration " + i);
                        } catch (CairoException e) {
                            Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                            TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
                        }
                        Assert.assertNull(parallelCtx.getMemoryTracker());
                    }
                    if (isBatch) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512 * 1024L);
                        final MemoryTracker tracker;
                        try (RecordCursor cursor = factory.getCursor(parallelCtx)) {
                            tracker = parallelCtx.getMemoryTracker();
                            Assert.assertNotNull(tracker);
                            long rows = 0;
                            while (cursor.hasNext()) {
                                rows++;
                            }
                            Assert.assertEquals(10, rows);
                        }
                        Assert.assertNull(parallelCtx.getMemoryTracker());
                        Assert.assertEquals(0, tracker.getUsed());
                    }
                }
            }
        });
    }

    @Test
    public void testCachedWindowFailsOnLargePartition() throws Exception {
        // Window functions over an unordered base feed a CachedWindowRecordCursor
        // that builds one tree per ordered group. The tree key/value heaps grow
        // with the partition; a large partition breaches the per-query limit.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT x AS k FROM long_sequence(50_000))");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile(
                        "SELECT k, row_number() OVER (ORDER BY k) AS rn FROM tab",
                        sqlExecutionContext
                );
                try (RecordCursorFactory factory = cq.getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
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
        });
    }

    @Test
    public void testCachedWindowOpenFailureReleasesAllocations() throws Exception {
        // CachedWindowRecordCursor.of() eagerly sizes each encoded sort buffer to the
        // base row count before any rows are read, so a large base breaches the
        // per-query limit during cursor open. Reusing one factory across opens catches
        // the failed-open cleanup: without freeing the cursor on a breach, isOpen stays
        // true and the next open skips reopen() -> no breach -> stale, mischarged sort
        // buffers.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT x AS k FROM long_sequence(200_000))");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(
                         "SELECT k, row_number() OVER (ORDER BY k) AS rn FROM tab",
                         sqlExecutionContext
                 ).getRecordCursorFactory()) {
                assertInTree(factory, CachedWindowRecordCursorFactory.class, sqlExecutionContext);
                final boolean isBatch = isBatchEngine(sqlExecutionContext);
                for (int i = 0; i < 5; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        if (isBatch) {
                            while (cursor.hasNext()) {
                                // BATCH may breach during sort execution rather than inside getCursor()
                            }
                        }
                        Assert.fail("expected a per-query memory breach at iteration " + i);
                    } catch (CairoException e) {
                        Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
                    }
                    Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                }
            }
        });
    }

    @Test
    public void testCachedWindowSucceedsOnSmallPartition() throws Exception {
        // Same window function on a small partition fits the limit and returns
        // the expected row numbers.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT x AS k FROM long_sequence(5))");
            drainWalQueue();
            final String sql = "SELECT k, row_number() OVER (ORDER BY k) AS rn FROM tab ORDER BY k";
            final String expected = "k\trn\n" +
                    "1\t1\n" +
                    "2\t2\n" +
                    "3\t3\n" +
                    "4\t4\n" +
                    "5\t5\n";
            if (isBatchEngine(sqlExecutionContext)) {
                assertQuery(sql)
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns(expected);
            } else {
                assertQuery(sql)
                        .noLeakCheck()
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testEncodedSortLimitFailsOnLargeTopN() throws Exception {
        // A zero-worker context disables parallel top-K, so this ORDER BY ... LIMIT N with a fixed-width
        // key (LONG x) takes the single-threaded EncodedSortLimitedLightRecordCursor. of() binds the tracker
        // on its EncodedTopKBuffer; the entry heap then grows past the limit as the build drains the base.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT x, x::timestamp ts FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            try (SqlExecutionContext singleThreadedCtx = TestUtils.createSqlExecutionCtx(engine, 0);
                 SqlCompiler compiler = engine.getSqlCompiler()) {
                singleThreadedCtx.setQueryEngine(sqlExecutionContext.getQueryEngine());
                final CompiledQuery cq = compiler.compile(
                        "SELECT * FROM tab WHERE x > 0 ORDER BY x LIMIT 50_000",
                        singleThreadedCtx
                );
                try (RecordCursorFactory factory = cq.getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(singleThreadedCtx)) {
                    assertInTree(factory, EncodedSortLimitedLightRecordCursorFactory.class, singleThreadedCtx);
                    while (cursor.hasNext()) {
                        // drain until breach
                    }
                    Assert.fail("expected per-query memory breach");
                } catch (CairoException e) {
                    Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
                }
                Assert.assertNull(singleThreadedCtx.getMemoryTracker());
            }
        });
    }

    @Test
    public void testOrderByFailsOnLargeInput() throws Exception {
        // ORDER BY on a non-encodable column (varchar) routes through
        // SortedLightRecordCursorFactory which builds a LongTreeChain over the
        // full result set. The chain's key and value heaps grow with the input;
        // a large input breaches the per-query limit.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT cast(x AS varchar) k FROM long_sequence(50_000))");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile(
                        "SELECT * FROM tab ORDER BY k DESC",
                        sqlExecutionContext
                );
                try (RecordCursorFactory factory = cq.getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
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
        });
    }

    @Test
    public void testOrderByLimitFailsOnLargeTopN() throws Exception {
        // ORDER BY ... LIMIT N on a non-encodable column with a large positive
        // N routes through LimitedSizeSortedLightRecordCursorFactory which
        // builds a LimitedSizeLongTreeChain holding up to N records. With N
        // close to the input size the chain's key/value heaps grow past the
        // per-query limit and breach at the offending realloc.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT cast(x AS varchar) k FROM long_sequence(50_000))");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile(
                        "SELECT * FROM tab ORDER BY k DESC LIMIT 50_000",
                        sqlExecutionContext
                );
                try (RecordCursorFactory factory = cq.getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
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
        });
    }

    @Test
    public void testOrderByLimitSucceedsOnSmallInput() throws Exception {
        // ORDER BY ... LIMIT N on a non-encodable column with a small input
        // goes through LimitedSizeSortedLightRecordCursorFactory; the chain
        // stays well below the limit and the query returns the expected top
        // rows.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT cast(x AS varchar) k FROM long_sequence(20))");
            drainWalQueue();
            final String sql = "SELECT * FROM tab ORDER BY k DESC LIMIT 5";
            final String expected = "k\n" +
                    "9\n" +
                    "8\n" +
                    "7\n" +
                    "6\n" +
                    "5\n";
            if (isBatchEngine(sqlExecutionContext)) {
                assertQuery(sql)
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns(expected);
            } else {
                assertQuery(sql)
                        .noLeakCheck()
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testOrderBySucceedsOnSmallInput() throws Exception {
        // ORDER BY without LIMIT on a non-encodable column with a small input
        // goes through SortedLightRecordCursorFactory; the LongTreeChain's
        // initial heaps cover the full dataset with no growth and the query
        // returns the expected sorted rows.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT cast(x AS varchar) k FROM long_sequence(5))");
            drainWalQueue();
            final String sql = "SELECT * FROM tab ORDER BY k DESC";
            final String expected = "k\n" +
                    "5\n" +
                    "4\n" +
                    "3\n" +
                    "2\n" +
                    "1\n";
            if (isBatchEngine(sqlExecutionContext)) {
                assertQuery(sql)
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns(expected);
            } else {
                assertQuery(sql)
                        .noLeakCheck()
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testRepeatedCursorRunsReleaseAllocations() throws Exception {
        // Repeat the same ORDER BY many times to verify that close/reopen cycles
        // through the tree chain release every byte they allocated. The load-bearing
        // check is assertMemoryLeak around the loop: a malloc/free asymmetry would
        // manifest as a residual native allocation count at the end of the test.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT cast(x AS varchar) k FROM long_sequence(50))");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile("SELECT * FROM tab ORDER BY k DESC", sqlExecutionContext).getRecordCursorFactory()) {
                for (int i = 0; i < 20; i++) {
                    final MemoryTracker tracker;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        tracker = sqlExecutionContext.getMemoryTracker();
                        Assert.assertNotNull(tracker);
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(50, rows);
                    }
                    Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                    Assert.assertEquals("tracker leak at iteration " + i, 0, tracker.getUsed());
                }
            }
        });
    }

    private static void assertInTree(RecordCursorFactory factory, Class<?> factoryClass, SqlExecutionContext ctx) {
        if (isBatchEngine(ctx)) {
            // BATCH compiles to BatchRecordCursorFactory rather than LEGACY's per-operator factories.
            return;
        }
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
