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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.join.AsOfJoinDenseRecordCursorFactory;
import io.questdb.griffin.engine.join.AsOfJoinDenseSingleSymbolRecordCursorFactory;
import io.questdb.griffin.engine.join.AsOfJoinFastRecordCursorFactory;
import io.questdb.griffin.engine.join.AsOfJoinIndexedRecordCursorFactory;
import io.questdb.griffin.engine.join.AsOfJoinLightRecordCursorFactory;
import io.questdb.griffin.engine.join.AsOfJoinMemoizedRecordCursorFactory;
import io.questdb.griffin.engine.join.HashJoinLightRecordCursorFactory;
import io.questdb.griffin.engine.join.HashOuterJoinFilteredLightRecordCursorFactory;
import io.questdb.griffin.engine.join.HashOuterJoinFilteredRecordCursorFactory;
import io.questdb.griffin.engine.join.HashOuterJoinLightRecordCursorFactory;
import io.questdb.griffin.engine.join.HashOuterJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.LtJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.MarkoutHorizonRecordCursorFactory;
import io.questdb.griffin.engine.join.NestedLoopFullJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.SpliceJoinLightRecordCursorFactory;
import io.questdb.std.Chars;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Numbers;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * SQL-level tests that exercise the per-query memory limit through the
 * tracker-aware secondary join cursors in {@link io.questdb.griffin.engine.join}.
 * Light outer joins grow a join-key {@link io.questdb.cairo.map.Map} plus a
 * {@link io.questdb.griffin.engine.join.LongChain} of every slave rowid; the
 * keyed merge joins (ASOF / LT / SPLICE) grow a per-key map that never evicts
 * without TOLERANCE; the nested-loop full join grows a matched-rowid map. All
 * scale with join-key cardinality (or slave row count) and bind the active
 * workload's MemoryTracker in the cursor's of() before the first reopen(), so a
 * runaway join breaches the limit at the offending allocation.
 * <p>
 * The per-query limit is set to 512 KiB per test in {@link #setUp()} (so it
 * survives the per-test override reset; the provider reads it live on each
 * tracker acquisition), enough to clear the LongChain's fixed 128 KiB initial
 * page (plus the small join maps) for the small-input / leak-loop cases while a
 * high-cardinality join breaches.
 */
public class JoinMemoryTrackerTest extends AbstractCairoTest {
    // A WINDOW JOIN of the trades with the prices of their symbol over the second up to each trade, sorted by the
    // trades' timestamp, in which its rows already arrive.
    private static final String SORTED_WINDOW_JOIN = "(SELECT t.sym, avg(p.price) ap, t.ts FROM trades t WINDOW JOIN prices p ON (t.sym = p.sym) " +
            "RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW EXCLUDE PREVAILING ORDER BY t.ts)";


    @Before
    public void setUp() {
        super.setUp();
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512 * 1024L);
    }

    @Test
    public void testAsOfJoinDenseFailsOnLargeInput() throws Exception {
        // asof_dense + multi-key routes to AsOfJoinDenseRecordCursorFactory. Its scan maps memorize every
        // distinct join key (no eviction without TOLERANCE), so a high-cardinality join grows them past the limit.
        assertMemoryLeak(() -> {
            executeWithoutQueryMemoryLimit("CREATE TABLE m AS (SELECT x::SYMBOL k1, x::SYMBOL k2, (x * 1_000_000L)::timestamp ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY");
            executeWithoutQueryMemoryLimit("CREATE TABLE s AS (SELECT x::SYMBOL k1, x::SYMBOL k2, (x * 1_000_000L)::timestamp ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            final String sql = "SELECT /*+ asof_dense(m s) */ m.k1 FROM m ASOF JOIN s ON (m.k1 = s.k1 AND m.k2 = s.k2)";
            assertUsesFactory(sql, AsOfJoinDenseRecordCursorFactory.class);
            if (!isBatchEngine()) {
                assertQueryBreaches(sql);
            } else {
                // Batch ASOF join streams in bounded per-batch memory regardless of symbol cardinality; verify tight cap breach and recovery.
                assertBatchMemoryLimit(sql, 4L);
                assertRowCount(sql, 40_000L);
            }
        });
    }

    @Test
    public void testAsOfJoinDenseOpenFailureReleasesAllocations() throws Exception {
        // asof_dense + multi-key routes to AsOfJoinDenseRecordCursorFactory, whose of() reopens two
        // tracker-bound SingleRecordSinks; a tiny limit breaches that reopen. The reuse loop asserts the
        // open-error path frees each cursor once and leaves the factory reusable (assertMemoryLeak guards leaks).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::SYMBOL k1, x::SYMBOL k2, (x * 1_000_000L)::timestamp ts FROM long_sequence(4)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x::SYMBOL k1, x::SYMBOL k2, (x * 1_000_000L)::timestamp ts FROM long_sequence(4)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            // Set the tiny limit only after table creation so the populating SELECT does not breach it.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L);
            assertOpenFailureReleasesAllocations(
                    "SELECT /*+ asof_dense(m s) */ m.k1 FROM m ASOF JOIN s ON (m.k1 = s.k1 AND m.k2 = s.k2)",
                    AsOfJoinDenseRecordCursorFactory.class
            );
        });
    }

    @Test
    public void testAsOfJoinDenseRepeatedCursorRunsReleaseAllocations() throws Exception {
        // The reuse loop cycles the dense cursor's sinks and scan maps; assertMemoryLeak is the load-bearing
        // check that their malloc/free stays symmetric on the per-query counter after the of() reorder.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::SYMBOL k1, x::SYMBOL k2, (x * 1_000_000L)::timestamp ts FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x::SYMBOL k1, x::SYMBOL k2, (x * 1_000_000L)::timestamp ts FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            final String sql = "SELECT /*+ asof_dense(m s) */ m.k1 FROM m ASOF JOIN s ON (m.k1 = s.k1 AND m.k2 = s.k2)";
            assertUsesFactory(sql, AsOfJoinDenseRecordCursorFactory.class);
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                for (int i = 0; i < 20; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(50, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testAsOfJoinDenseSingleSymbolFailsOnLargeInput() throws Exception {
        // asof_dense + single SYMBOL routes to AsOfJoinDenseSingleSymbolRecordCursorFactory (no sinks; scan
        // maps bound via the base setMemoryTracker). A high-cardinality join grows the maps past the limit.
        assertMemoryLeak(() -> {
            executeWithoutQueryMemoryLimit("CREATE TABLE m AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY");
            executeWithoutQueryMemoryLimit("CREATE TABLE s AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            final String sql = "SELECT /*+ asof_dense(m s) */ m.k FROM m ASOF JOIN s ON k";
            assertUsesFactory(sql, AsOfJoinDenseSingleSymbolRecordCursorFactory.class);
            if (!isBatchEngine()) {
                assertQueryBreaches(sql);
            } else {
                // Batch ASOF join streams in bounded per-batch memory regardless of symbol cardinality; verify tight cap breach and recovery.
                assertBatchMemoryLimit(sql, 4L);
                assertRowCount(sql, 40_000L);
            }
        });
    }

    @Test
    public void testAsOfJoinDenseSingleSymbolOpenFailureReleasesAllocations() throws Exception {
        // Single-symbol dense has no sinks, so of() breaches on the first scan-map reopen() under a tiny
        // limit. The reuse loop asserts the open-error path frees each cursor once (the map reopen runs
        // before super.of() adopts the cursors, so close() finds null cursors) and leaves the factory reusable.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(4)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(4)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            // Tiny limit set after table creation so the populating SELECT does not breach it.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L);
            assertOpenFailureReleasesAllocations(
                    "SELECT /*+ asof_dense(m s) */ m.k FROM m ASOF JOIN s ON k",
                    AsOfJoinDenseSingleSymbolRecordCursorFactory.class
            );
        });
    }

    @Test
    public void testAsOfJoinDenseSingleSymbolRepeatedCursorRunsReleaseAllocations() throws Exception {
        // The reuse loop cycles the single-symbol dense cursor's scan maps; assertMemoryLeak is the
        // load-bearing check that their malloc/free stays symmetric on the per-query counter.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            final String sql = "SELECT /*+ asof_dense(m s) */ m.k FROM m ASOF JOIN s ON k";
            assertUsesFactory(sql, AsOfJoinDenseSingleSymbolRecordCursorFactory.class);
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                for (int i = 0; i < 20; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(50, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testAsOfJoinFastOpenFailureReleasesAllocations() throws Exception {
        // A keyed ASOF join over a time-frame slave routes to AsOfJoinFastRecordCursorFactory, whose of()
        // reopens two tracker-bound SingleRecordSinks; a tiny limit breaches that reopen. The reuse loop
        // asserts the open-error path frees each cursor once and leaves the factory reusable.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(4)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(4)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            // Tiny limit set after table creation so the populating SELECT does not breach it.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L);
            assertOpenFailureReleasesAllocations(
                    "SELECT m.k FROM m ASOF JOIN s ON k",
                    AsOfJoinFastRecordCursorFactory.class
            );
        });
    }

    @Test
    public void testAsOfJoinFastRepeatedCursorRunsReleaseAllocations() throws Exception {
        // The reuse loop cycles the fast cursor's sinks; assertMemoryLeak is the load-bearing check that
        // their malloc/free stays symmetric on the per-query counter after the of() reorder.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            final String sql = "SELECT m.k FROM m ASOF JOIN s ON k";
            assertUsesFactory(sql, AsOfJoinFastRecordCursorFactory.class);
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                for (int i = 0; i < 20; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(50, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testAsOfJoinFastSymbolKeyMappingCacheCapacityKeepsQueryUnderLimit() throws Exception {
        // Same master table and 128 KiB limit as testAsOfJoinFastSymbolKeyMappingCacheFailsOnLargeInput, but the
        // cache capacity limits the symbol key cache to 1,000 entries (4 pages of 1 KiB), so 40K distinct symbols
        // no longer breach the limit. The master rows past the first 1,000 get translated via the symbol strings.
        // The slave table starts with an extra symbol "0", so each slave key is one more than the master key of
        // the same symbol, and the slave row with a master row's symbol shares its timestamp. A translation that
        // returns any other slave key finds a slave row with another symbol, or none, so the count of rows with
        // equal symbols checks the uncached translation path. The query compares the symbols as strings, since
        // a SYMBOL = SYMBOL comparison inside CASE keeps its 40K-entry key cache after the cursor closes.
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128 * 1024L);
        setProperty(PropertyKey.CAIRO_SQL_ASOF_JOIN_SHORT_CIRCUIT_CACHE_CAPACITY, 1_000);
        assertMemoryLeak(() -> {
            executeWithoutQueryMemoryLimit("CREATE TABLE m AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY");
            executeWithoutQueryMemoryLimit("CREATE TABLE s AS (SELECT (x - 1)::SYMBOL k, ((x - 1) * 1_000_000L)::timestamp ts FROM long_sequence(40_001)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            final String sql = "SELECT count(), count(s.k), count(CASE WHEN s.k::STRING = m.k::STRING THEN 1 END) FROM m ASOF JOIN s ON k";
            final String expected = """
                    count\tcount1\tcount2
                    40000\t40000\t40000
                    """;
            if (!isBatchEngine()) {
                assertUsesFactory(sql, AsOfJoinFastRecordCursorFactory.class);
                assertQuery(sql).noLeakCheck().noRandomAccess().expectSize().returns(expected);
            } else {
                // The batch engine has no cache of keys to limit: its search holds the state of a part of a batch at a
                // time, however many symbols the tables have. It takes 192 KiB.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 224 * 1024L);
                assertQuery(sql).noLeakCheck().noRandomAccess().expectSize().returns(expected);
            }
        });
    }

    @Test
    public void testAsOfJoinFastSymbolKeyMappingCacheFailsOnLargeInput() throws Exception {
        // A single-key SYMBOL ASOF join over a time-frame slave routes to AsOfJoinFastRecordCursorFactory with
        // a SymbolToSymbolJoinKeyMapping, which caches one master-to-slave key translation per distinct master
        // symbol that the slave holds. Each master row finds its key in the slave row with the same timestamp,
        // so the backward slave scan stays short and the fixed-size key sinks stay tiny, while 40K distinct
        // symbols with dense keys would fill 157 pages of the cache (NATIVE_JOIN_MAP), about 157 KiB, so the
        // cache growth is the first allocation to breach the 128 KiB limit. Without the tracker binding the cache
        // escapes the limit and the query completes, tripping Assert.fail. Reusing one factory checks that each
        // open rebinds the tracker before reopening the cache; assertMemoryLeak guards the breach path.
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128 * 1024L);
        assertMemoryLeak(() -> {
            executeWithoutQueryMemoryLimit("CREATE TABLE m AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY");
            executeWithoutQueryMemoryLimit("CREATE TABLE s AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            final String sql = "SELECT m.k FROM m ASOF JOIN s ON k";
            assertUsesFactory(sql, AsOfJoinFastRecordCursorFactory.class);
            if (!isBatchEngine()) {
                try (SqlCompiler compiler = engine.getSqlCompiler();
                     RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                    for (int i = 0; i < 5; i++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                // drain until breach
                            }
                            Assert.fail("expected a per-query memory breach at iteration " + i);
                        } catch (CairoException e) {
                            Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                            TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
                            // The symbol key cache is the only execution-time NATIVE_JOIN_MAP allocation.
                            TestUtils.assertContains(e.getFlyweightMessage(), "memoryTag=" + MemoryTag.NATIVE_JOIN_MAP + ']');
                        }
                    }
                }
            } else {
                // Batch ASOF join has no per-symbol key cache and holds only batch-sized state (~192 KiB); verify breach under 128 KiB and completion under 224 KiB.
                assertBatchMemoryLimit(sql, 128 * 1024L);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 224 * 1024L);
                assertRowCount(sql, 40_000L);
            }
        });
    }

    @Test
    public void testAsOfJoinFastSymbolTranslationCacheCapacityKeepsQueryUnderLimit() throws Exception {
        // Same shape and 128 KiB limit as testAsOfJoinFastSymbolTranslationCacheFailsOnLargeInput, but the cache
        // capacity stops each translation cache from allocating at 1,000 entries (4 pages of 1 KiB), so 40K
        // distinct master symbols no longer breach the limit. The only slave row matches the last master row,
        // whose symbols lie outside the allocated pages, so count(s.k1) = 1 checks the uncached translation via
        // the symbol strings.
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128 * 1024L);
        setProperty(PropertyKey.CAIRO_SQL_JOIN_SYMBOL_TRANSLATION_CACHE_CAPACITY, 1_000);
        assertMemoryLeak(() -> {
            executeWithoutQueryMemoryLimit("CREATE TABLE m AS (SELECT x::SYMBOL k1, x::SYMBOL k2, (x * 1_000_000L)::timestamp ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT (x + 39_999)::SYMBOL k1, (x + 39_999)::SYMBOL k2, (x * 1_000_000L)::timestamp ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            final String sql = "SELECT count(), count(s.k1) FROM m ASOF JOIN s ON (m.k1 = s.k1 AND m.k2 = s.k2)";
            assertUsesFactory(sql, AsOfJoinFastRecordCursorFactory.class);
            if (isBatchEngine()) {
                // Batch holds per-batch frame state (~192 KiB) rather than a legacy symbol translation cache.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256 * 1024L);
            }
            assertQuery(sql).noLeakCheck().noRandomAccess().expectSize().returns("""
                    count\tcount1
                    40000\t1
                    """);
        });
    }

    @Test
    public void testAsOfJoinFastSymbolTranslationCacheFailsOnLargeInput() throws Exception {
        // A multi-key SYMBOL ASOF join over a time-frame slave routes to AsOfJoinFastRecordCursorFactory with
        // a SymbolTranslatingRecord (a single SYMBOL key takes the SymbolKeyMappingRecordCopier path instead),
        // which caches one master-to-slave key translation per distinct master symbol and key column. The
        // one-row slave keeps the backward slave scan and the fixed-size key sinks tiny, while 40K distinct
        // master symbols with dense keys would fill 157 pages of each translation cache (NATIVE_JOIN_MAP),
        // about 157 KiB, so the cache growth is the first allocation to breach the 128 KiB limit. Without the
        // tracker binding the caches escape the limit and the query completes, tripping Assert.fail. Reusing
        // one factory checks that each open rebinds the tracker before reopening the caches; assertMemoryLeak
        // guards the breach path.
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128 * 1024L);
        assertMemoryLeak(() -> {
            executeWithoutQueryMemoryLimit("CREATE TABLE m AS (SELECT x::SYMBOL k1, x::SYMBOL k2, (x * 1_000_000L)::timestamp ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x::SYMBOL k1, x::SYMBOL k2, (x * 1_000_000L)::timestamp ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            final String sql = "SELECT m.k1 FROM m ASOF JOIN s ON (m.k1 = s.k1 AND m.k2 = s.k2)";
            assertUsesFactory(sql, AsOfJoinFastRecordCursorFactory.class);
            assertQuery(sql).noLeakCheck().withBatchPlanContaining("Asof Join Frame Lookup").assertsPlanContaining("symbolKeyJoin: true");
            if (!isBatchEngine()) {
                try (SqlCompiler compiler = engine.getSqlCompiler();
                     RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                    for (int i = 0; i < 5; i++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                // drain until breach
                            }
                            Assert.fail("expected a per-query memory breach at iteration " + i);
                        } catch (CairoException e) {
                            Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                            TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
                            // The translation caches are the only execution-time NATIVE_JOIN_MAP allocation.
                            TestUtils.assertContains(e.getFlyweightMessage(), "memoryTag=" + MemoryTag.NATIVE_JOIN_MAP + ']');
                        }
                    }
                }
            } else {
                // Batch ASOF join uses bounded per-batch memory under the 128 KiB limit regardless of symbol
                // cardinality; verify tight-cap breach, cleanup, and full completion under 128 KiB.
                assertBatchMemoryLimit(sql, 4L);
                assertRowCount(sql, 40_000L);
            }
        });
    }

    @Test
    public void testAsOfJoinIndexedOpenFailureReleasesAllocations() throws Exception {
        // asof_index + single SYMBOL routes to AsOfJoinIndexedRecordCursorFactory, whose of() reopens the
        // tracker-bound symbol key cache; a tiny limit breaches that reopen. The reuse loop checks that every
        // open of the same factory breaches the limit again. It cannot tell whether a failed open closes the
        // child cursors twice, since they tolerate a second close();
        // SymbolTranslationCacheMemoryTrackerTest.testTimeSeriesJoinOpenFailuresFreeChildCursorsOnce counts
        // the close() calls.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(4)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(4)), INDEX(k) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            // Tiny limit set after table creation so the populating SELECT does not breach it.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L);
            assertOpenFailureReleasesAllocations(
                    "SELECT /*+ asof_index(m s) */ m.k FROM m ASOF JOIN s ON k",
                    AsOfJoinIndexedRecordCursorFactory.class
            );
        });
    }

    @Test
    public void testAsOfJoinIndexedRepeatedCursorRunsReleaseAllocations() throws Exception {
        // The reuse loop cycles the indexed cursor's symbol key cache; assertMemoryLeak is the
        // load-bearing check that its malloc/free stays symmetric on the per-query counter.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(50)), INDEX(k) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            final String sql = "SELECT /*+ asof_index(m s) */ m.k FROM m ASOF JOIN s ON k";
            assertUsesFactory(sql, AsOfJoinIndexedRecordCursorFactory.class);
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                for (int i = 0; i < 20; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(50, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testAsOfJoinLightFailsOnLargeInput() throws Exception {
        // The asof_linear hint forces the AsOfJoinLight fallback (skipping the
        // Fast/Indexed paths); its join-key map never evicts without TOLERANCE.
        // The result is iterated (not count(*), which would short-circuit via
        // calculateSize without building the map) so the map actually grows.
        assertMemoryLeak(() -> {
            executeWithoutQueryMemoryLimit("CREATE TABLE m AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY");
            executeWithoutQueryMemoryLimit("CREATE TABLE s AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            final String sql = "SELECT /*+ asof_linear(m s) */ m.k FROM m ASOF JOIN s ON k";
            assertUsesFactory(sql, AsOfJoinLightRecordCursorFactory.class);
            if (!isBatchEngine()) {
                assertQueryBreaches(sql);
            } else {
                // Batch ASOF join streams in bounded per-batch memory regardless of symbol cardinality; verify tight cap breach and recovery.
                assertBatchMemoryLimit(sql, 4L);
                assertRowCount(sql, 40_000L);
            }
        });
    }

    @Test
    public void testAsOfJoinLightOpenFailureReleasesAllocations() throws Exception {
        // Inflate the join-key map far above the limit so AsOfJoinLight's of() breaches on
        // joinKeyToRowId.reopen() with isOpen already set; the asof_linear hint forces the
        // AsOfJoinLight fallback. A small input keeps every other allocation under the limit.
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_KEY_CAPACITY, 50_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x AS k, (x * 1_000_000L)::timestamp ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x AS k, (x * 1_000_000L)::timestamp ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            assertOpenFailureReleasesAllocations(
                    "SELECT /*+ asof_linear(m s) */ m.k FROM m ASOF JOIN s ON k",
                    AsOfJoinLightRecordCursorFactory.class
            );
        });
    }

    @Test
    public void testAsOfJoinMemoizedFailsOnLargeInput() throws Exception {
        // asof_memoized + single SYMBOL routes to AsOfJoinMemoizedRecordCursorFactory. Its rememberedSymbols
        // map caches one entry per distinct symbol (no eviction), so a high-cardinality join grows it past the limit.
        assertMemoryLeak(() -> {
            executeWithoutQueryMemoryLimit("CREATE TABLE m AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY");
            executeWithoutQueryMemoryLimit("CREATE TABLE s AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            final String sql = "SELECT /*+ asof_memoized(m s) */ m.k FROM m ASOF JOIN s ON k";
            assertUsesFactory(sql, AsOfJoinMemoizedRecordCursorFactory.class);
            if (!isBatchEngine()) {
                assertQueryBreaches(sql);
            } else {
                // Batch ASOF join streams in bounded per-batch memory regardless of symbol cardinality; verify tight cap breach and recovery.
                assertBatchMemoryLimit(sql, 4L);
                assertRowCount(sql, 40_000L);
            }
        });
    }

    @Test
    public void testAsOfJoinMemoizedOpenFailureReleasesAllocations() throws Exception {
        // Memoized has no sinks, so of() breaches on rememberedSymbols.reopen() under a tiny limit. The
        // reuse loop asserts the open-error path frees each cursor once (the reopen runs before super.of()
        // adopts the cursors, so close() finds null cursors) and leaves the factory reusable.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(4)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(4)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            // Tiny limit set after table creation so the populating SELECT does not breach it.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L);
            assertOpenFailureReleasesAllocations(
                    "SELECT /*+ asof_memoized(m s) */ m.k FROM m ASOF JOIN s ON k",
                    AsOfJoinMemoizedRecordCursorFactory.class
            );
        });
    }

    @Test
    public void testAsOfJoinMemoizedRepeatedCursorRunsReleaseAllocations() throws Exception {
        // The reuse loop cycles the memoized cursor's rememberedSymbols map; assertMemoryLeak is the
        // load-bearing check that its malloc/free stays symmetric on the per-query counter.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            final String sql = "SELECT /*+ asof_memoized(m s) */ m.k FROM m ASOF JOIN s ON k";
            assertUsesFactory(sql, AsOfJoinMemoizedRecordCursorFactory.class);
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                for (int i = 0; i < 20; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(50, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testHashJoinLightOpenFailureReleasesAllocations() throws Exception {
        // Inflate the slave LongChain page above the limit so HashJoinLight's of() allocates
        // the join-key map (region 1) and then breaches on the slave chain reopen (region 2),
        // orphaning the map unless the failed open frees the cursor under the still-bound
        // tracker. A small input keeps the join-key map well under the limit.
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_LIGHT_VALUE_PAGE_SIZE, 2 * 1024 * 1024L);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::SYMBOL k FROM long_sequence(20))");
            execute("CREATE TABLE s AS (SELECT x::SYMBOL k, x AS v FROM long_sequence(20))");
            drainWalQueue();
            assertOpenFailureReleasesAllocations(
                    "SELECT m.k, s.v FROM m JOIN s ON k",
                    HashJoinLightRecordCursorFactory.class
            );
        });
    }

    @Test
    public void testHashOuterJoinFilteredBuildSideCompactionBreachesAndReleasesAllocations() throws Exception {
        // Mixed buckets in RIGHT/FULL outer joins with a build-side-only filter allocate a
        // tracker-bound DirectLongList (filteredRowIds, NATIVE_LONG_LIST) lazily on first bucket
        // compaction. Verify breach on NATIVE_LONG_LIST, under-limit execution, and repeated
        // getCursor()-to-close leak balance on light, setFullFatJoins(true), and default-config
        // non-random-access full-fat factories.
        assertMemoryLeak(() -> {
            // Keep |m| >= |s| so FULL OUTER JOIN keeps s on the build side (no swap) and exercises
            // build-side compaction. s has row 1 failing (pass-first in light LIFO, fail-first in
            // full-fat FIFO); s_pf has row 20_000 failing (fail-first in light LIFO, pass-first
            // backfill in full-fat FIFO).
            executeWithoutQueryMemoryLimit("CREATE TABLE m AS (SELECT CASE WHEN x <= 2 THEN 1.0 ELSE 9.0 END AS k FROM long_sequence(25_000))");
            executeWithoutQueryMemoryLimit("CREATE TABLE s AS (SELECT CASE WHEN x = 1 THEN 2.0 ELSE 1.0 END AS x, 1.0 AS y FROM long_sequence(20_000))");
            executeWithoutQueryMemoryLimit("CREATE TABLE s_pf AS (SELECT CASE WHEN x = 20_000 THEN 2.0 ELSE 1.0 END AS x, 1.0 AS y FROM long_sequence(20_000))");
            drainWalQueue();
            final String rightSql = "SELECT count(*) FROM m a RIGHT JOIN s b ON a.k = b.y AND b.x = b.y";
            final String fullSql = "SELECT count(*) FROM m a FULL JOIN s b ON a.k = b.y AND b.x = b.y";
            final String rightPfSql = "SELECT count(*) FROM m a RIGHT JOIN s_pf b ON a.k = b.y AND b.x = b.y";
            final String fullPfSql = "SELECT count(*) FROM m a FULL JOIN s_pf b ON a.k = b.y AND b.x = b.y";
            final String unionRightSql = "SELECT count(*) FROM m a RIGHT JOIN (SELECT x, y FROM s UNION ALL SELECT x, y FROM s WHERE false) b ON a.k = b.y AND b.x = b.y";
            final String unionFullSql = "SELECT count(*) FROM m a FULL JOIN (SELECT x, y FROM s UNION ALL SELECT x, y FROM s WHERE false) b ON a.k = b.y AND b.x = b.y";
            assertUsesFactory(rightSql, HashOuterJoinFilteredLightRecordCursorFactory.class);
            assertUsesFactory(fullSql, HashOuterJoinFilteredLightRecordCursorFactory.class);
            assertUsesFactory(unionRightSql, HashOuterJoinFilteredRecordCursorFactory.class);
            assertUsesFactory(unionFullSql, HashOuterJoinFilteredRecordCursorFactory.class);

            // Under a tight limit, buildMap() LongChain growth breaches via MemoryTracker with zero leaks.
            setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_LIGHT_VALUE_PAGE_SIZE, 64 * 1024L);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128 * 1024L);
            assertQueryBreaches(rightSql);
            assertQueryBreaches(fullSql);

            if (!isBatchEngine()) {
                // Light: breach filteredRowIds (NATIVE_LONG_LIST) during compaction after slaveChain
                // (256 KiB) has allocated; matchIdsMap is omitted on build-side-only filters.
                setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_LIGHT_VALUE_PAGE_SIZE, 256 * 1024L);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 450 * 1024L);
                for (String sql : new String[]{rightSql, fullSql, rightPfSql, fullPfSql}) {
                    assertBreachesNativeLongList(sql, false, HashOuterJoinFilteredLightRecordCursorFactory.class);
                }

                // Full-fat (setFullFatJoins(true) fail-first & pass-first backfill, plus default-config
                // non-random-access UNION ALL slave): breach filteredRowIds (NATIVE_LONG_LIST) cleanly.
                setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_PAGE_SIZE, 64 * 1024L);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 750 * 1024L);
                for (String sql : new String[]{rightSql, fullSql, rightPfSql, fullPfSql}) {
                    assertBreachesNativeLongList(sql, true, HashOuterJoinFilteredRecordCursorFactory.class);
                }
                for (String sql : new String[]{unionRightSql, unionFullSql}) {
                    assertBreachesNativeLongList(sql, false, HashOuterJoinFilteredRecordCursorFactory.class);
                }
            } else {
                // Batch uses Rust hash join memory (NATIVE_DEFAULT) rather than legacy NATIVE_LONG_LIST compaction.
                for (String sql : new String[]{rightPfSql, fullPfSql, unionRightSql, unionFullSql}) {
                    assertQueryBreaches(sql);
                }
            }

            // Under a generous limit, repeated getCursor()-to-close reuse stays balanced for light and full-fat.
            setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_PAGE_SIZE, 64 * 1024L);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8 * 1024 * 1024L);
            for (boolean isFullFat : new boolean[]{false, true}) {
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    compiler.setFullFatJoins(isFullFat);
                    final long[] expectedCounts = {39_999L, 64_997L};
                    final String[] queries = {rightSql, fullSql};
                    for (int q = 0; q < queries.length; q++) {
                        try (RecordCursorFactory factory = compiler.compile(queries[q], sqlExecutionContext).getRecordCursorFactory()) {
                            final Class<?> expectedFactory = isFullFat
                                    ? HashOuterJoinFilteredRecordCursorFactory.class
                                    : HashOuterJoinFilteredLightRecordCursorFactory.class;
                            if (!isBatchEngine()) {
                                // Batch compiles to a native pipeline factory rather than legacy hash outer join factories.
                                Assert.assertTrue(isFactoryInChain(factory, expectedFactory));
                            }
                            for (int i = 0; i < 3; i++) {
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    Assert.assertTrue(cursor.hasNext());
                                    Assert.assertEquals(expectedCounts[q], cursor.getRecord().getLong(0));
                                    Assert.assertFalse(cursor.hasNext());
                                }
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testHashOuterJoinFilteredBuildSideOpenFailureReleasesAllocations() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_LIGHT_VALUE_PAGE_SIZE, 2 * 1024 * 1024L);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::DOUBLE k FROM long_sequence(20))");
            execute("CREATE TABLE s AS (SELECT x::DOUBLE x, x::DOUBLE y FROM long_sequence(20))");
            drainWalQueue();
            assertOpenFailureReleasesAllocations(
                    "SELECT * FROM m RIGHT JOIN s ON m.k = s.y AND s.x = s.y",
                    HashOuterJoinFilteredLightRecordCursorFactory.class
            );
            setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_KEY_CAPACITY, 50_000);
            assertFullFatOpenFailureReleasesAllocations(
                    "SELECT * FROM m RIGHT JOIN s ON m.k = s.y AND s.x = s.y",
                    HashOuterJoinFilteredRecordCursorFactory.class
            );
        });
    }

    @Test
    public void testHashOuterJoinFilteredFullFatOpenFailureReleasesAllocations() throws Exception {
        // A LEFT JOIN with a non-equi filter forces the full-fat HashOuterJoinFilteredRecordCursorFactory.
        // Its LEFT cursor has no match-ids map, so of() breaches cleanly on joinKeyMap.reopen() with
        // isOpen already set once the inflated map crosses the limit. Reusing the factory catches a
        // failed open that leaves isOpen stuck.
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_KEY_CAPACITY, 50_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x AS k, x AS v FROM long_sequence(20))");
            execute("CREATE TABLE s AS (SELECT x AS k, x AS v FROM long_sequence(20))");
            drainWalQueue();
            assertFullFatOpenFailureReleasesAllocations(
                    "SELECT m.k FROM m LEFT JOIN s ON m.k = s.k AND m.v <> s.v",
                    HashOuterJoinFilteredRecordCursorFactory.class
            );
        });
    }

    @Test
    public void testHashOuterJoinFilteredFullFatRepeatedCursorRunsReleaseAllocations() throws Exception {
        // A full-fat FULL OUTER JOIN with a non-equi filter cycles the join-key map, the match-ids map
        // and the slave RecordChain - all now tracker-bound. assertMemoryLeak around the reuse loop is
        // the load-bearing check that each structure's malloc/free nets to zero on the per-query counter.
        // Shrink the slave-chain page so its default 16 MiB page does not breach the 512 KiB limit on
        // the first record; a small input then fits comfortably under the limit.
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_PAGE_SIZE, 64 * 1024L);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x AS k, x AS v FROM long_sequence(50))");
            execute("CREATE TABLE s AS (SELECT x AS k, (2 * x) AS v FROM long_sequence(50))");
            drainWalQueue();
            final String sql = "SELECT m.k, s.v FROM m FULL OUTER JOIN s ON m.k = s.k AND m.v <> s.v";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.setFullFatJoins(true);
                try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                    if (!isBatchEngine()) {
                        // Batch compiles to a native pipeline factory rather than legacy HashOuterJoinFilteredRecordCursorFactory.
                        Assert.assertTrue(
                                "expected HashOuterJoinFilteredRecordCursorFactory, got: " + factory.getClass().getSimpleName(),
                                isFactoryInChain(factory, HashOuterJoinFilteredRecordCursorFactory.class)
                        );
                    }
                    for (int i = 0; i < 20; i++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            long rows = 0;
                            while (cursor.hasNext()) {
                                rows++;
                            }
                            Assert.assertTrue("iteration " + i + " produced no rows", rows > 0);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testHashOuterJoinFilteredFullFatSymbolFilterResolves() throws Exception {
        // A full-fat FULL OUTER JOIN whose non-equi filter compares SYMBOL columns from both sides.
        // filter.init() resolves those columns through the join cursor's getSymbolTable(), which reads
        // the adopted master/slave cursors, so of() must adopt them BEFORE filter.init(). count=5 (one
        // matched pair, two unmatched master, two unmatched slave) proves the symbol filter both inited
        // without NPE and evaluated correctly; a fix that adopts after filter.init() would NPE here.
        // Shrink the slave-chain page so its default 16 MiB page does not breach the 512 KiB limit.
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_PAGE_SIZE, 64 * 1024L);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (g INT, k SYMBOL)");
            execute("INSERT INTO m VALUES (1, 'a'), (2, 'b'), (3, 'c')");
            execute("CREATE TABLE s (g INT, k SYMBOL)");
            execute("INSERT INTO s VALUES (1, 'a'), (2, 'x'), (3, 'c')");
            drainWalQueue();
            final String sql = "SELECT count(*) FROM (SELECT m.k mk, s.k sk FROM m FULL OUTER JOIN s ON m.g = s.g AND m.k <> s.k)";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.setFullFatJoins(true);
                try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                    if (!isBatchEngine()) {
                        // Batch compiles to a native pipeline factory rather than legacy HashOuterJoinFilteredRecordCursorFactory.
                        Assert.assertTrue(
                                "expected HashOuterJoinFilteredRecordCursorFactory, got: " + factory.getClass().getSimpleName(),
                                isFactoryInChain(factory, HashOuterJoinFilteredRecordCursorFactory.class)
                        );
                    }
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(5, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            }
        });
    }

    @Test
    public void testHashOuterJoinFilteredLightImpliedKeyFullJoinHashesSmallerInput() throws Exception {
        // The later INNER join implies the key of the FULL join, which hashes its smaller input, so the
        // 200_000-row table on either side of it never enters the hash and the query stays under the limit.
        // ORDER BY sorts the joined rows in a row store, whose default 16 MiB page alone exceeds any limit
        // that the 2.4 MB chain of the larger table's row ids breaches.
        setProperty(PropertyKey.CAIRO_SQL_SORT_VALUE_PAGE_SIZE, 128 * 1024L);
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024L);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a AS (SELECT x::INT id, CASE WHEN x > 8 THEN NULL ELSE x::INT END w FROM long_sequence(10))");
            execute("""
                    CREATE TABLE b AS (
                        SELECT x::INT id,
                            CASE WHEN x >= 199_999 THEN NULL ELSE x::INT END k,
                            CASE WHEN x <= 10 OR x = 199_999 THEN 2 ELSE 0 END v
                        FROM long_sequence(200_000)
                    )""");
            execute("CREATE TABLE c AS (SELECT x::INT id, x::INT k FROM long_sequence(8))");
            execute("INSERT INTO c VALUES (0, NULL)");
            drainWalQueue();
            final String expected = """
                    aid\tbid\tcid
                    null\t200000\t0
                    1\t1\t1
                    2\t2\t2
                    3\t3\t3
                    4\t4\t4
                    5\t5\t5
                    6\t6\t6
                    7\t7\t7
                    8\t8\t8
                    9\t199999\t0
                    10\t199999\t0
                    """;
            for (String join : new String[]{"a FULL JOIN b", "b FULL JOIN a"}) {
                assertQuery("SELECT a.id aid, b.id bid, c.id cid FROM " + join + " ON b.v > 1 JOIN c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3")
                        .noLeakCheck()
                        .withBatchPlanContaining("Hash Full Join")
                        .withPlanContaining("Hash Full Outer Join Light")
                        .returns(expected);
            }
        });
    }

    @Test
    public void testHashOuterJoinFilteredLightOpenFailureReleasesAllocations() throws Exception {
        // A FULL OUTER JOIN with a non-equi filter routes to the filtered light factory whose
        // full-outer cursor reopens a match-ids map (region 1) before the slave chain (region 2).
        // Inflating the slave LongChain page makes of() breach on the chain, orphaning the
        // match-ids map unless the failed open frees the cursor under the still-bound tracker.
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_LIGHT_VALUE_PAGE_SIZE, 2 * 1024 * 1024L);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::SYMBOL k, x AS v FROM long_sequence(20))");
            execute("CREATE TABLE s AS (SELECT x::SYMBOL k, x AS v FROM long_sequence(20))");
            drainWalQueue();
            assertOpenFailureReleasesAllocations(
                    "SELECT * FROM m FULL OUTER JOIN s ON m.k = s.k AND m.v <> s.v",
                    HashOuterJoinFilteredLightRecordCursorFactory.class
            );
        });
    }

    @Test
    public void testHashOuterJoinFilteredLightSymbolFilterResolves() throws Exception {
        // Light-path counterpart of testHashOuterJoinFilteredFullFatSymbolFilterResolves: a FULL OUTER
        // JOIN whose non-equi filter compares SYMBOL columns routes to the filtered light factory. Its
        // of() adopts master/slave before filter.init(), which resolves the symbols via getSymbolTable().
        // count=5 proves correct resolution; a fix that adopts after filter.init() would NPE here.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (g INT, k SYMBOL)");
            execute("INSERT INTO m VALUES (1, 'a'), (2, 'b'), (3, 'c')");
            execute("CREATE TABLE s (g INT, k SYMBOL)");
            execute("INSERT INTO s VALUES (1, 'a'), (2, 'x'), (3, 'c')");
            drainWalQueue();
            final String sql = "SELECT count(*) FROM (SELECT m.k mk, s.k sk FROM m FULL OUTER JOIN s ON m.g = s.g AND m.k <> s.k)";
            assertUsesFactory(sql, HashOuterJoinFilteredLightRecordCursorFactory.class);
            assertQuery(sql).noLeakCheck().noRandomAccess().expectSize().returns("count\n5\n");
        });
    }

    @Test
    public void testHashOuterJoinFullFatOpenFailureReleasesAllocations() throws Exception {
        // Force the full-fat HashOuterJoinRecordCursorFactory and inflate the join-key map above the
        // limit so its of() breaches on joinKeyMap.reopen() with isOpen already set. A small input
        // keeps every other allocation under the limit; reusing one factory across opens catches a
        // failed open that leaves isOpen stuck (a later open would skip reopen() and stop breaching).
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_KEY_CAPACITY, 50_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x AS k FROM long_sequence(20))");
            execute("CREATE TABLE s AS (SELECT x AS k, x AS v FROM long_sequence(20))");
            drainWalQueue();
            assertFullFatOpenFailureReleasesAllocations(
                    "SELECT m.k, s.v FROM m LEFT JOIN s ON k",
                    HashOuterJoinRecordCursorFactory.class
            );
        });
    }

    @Test
    public void testHashOuterJoinLightFailsOnLargeInput() throws Exception {
        assertMemoryLeak(() -> {
            executeWithoutQueryMemoryLimit("CREATE TABLE m AS (SELECT x::SYMBOL k FROM long_sequence(40_000))");
            executeWithoutQueryMemoryLimit("CREATE TABLE s AS (SELECT x::SYMBOL k, x AS v FROM long_sequence(40_000))");
            drainWalQueue();
            final String sql = "SELECT m.k, s.v FROM m LEFT JOIN s ON k";
            assertUsesFactory(sql, HashOuterJoinLightRecordCursorFactory.class);
            assertQueryBreaches(sql);
        });
    }

    @Test
    public void testHashOuterJoinLightOpenFailureReleasesAllocations() throws Exception {
        // Inflate the slave LongChain page above the limit so HashOuterJoinLight's of() breaches
        // on the slave chain reopen with isOpen already set. A small input keeps the join-key map
        // under the limit; reusing one factory across opens catches the isOpen desync.
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_LIGHT_VALUE_PAGE_SIZE, 2 * 1024 * 1024L);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::SYMBOL k FROM long_sequence(20))");
            execute("CREATE TABLE s AS (SELECT x::SYMBOL k, x AS v FROM long_sequence(20))");
            drainWalQueue();
            assertOpenFailureReleasesAllocations(
                    "SELECT m.k, s.v FROM m LEFT JOIN s ON k",
                    HashOuterJoinLightRecordCursorFactory.class
            );
        });
    }

    @Test
    public void testHashOuterJoinLightRepeatedCursorRunsReleaseAllocations() throws Exception {
        // The leak loop cycles both the join-key map and the LongChain slave
        // chain; the assertMemoryLeak around it is the load-bearing check that
        // the new LongChain tracker binding keeps malloc/free symmetric.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::SYMBOL k FROM long_sequence(50))");
            execute("CREATE TABLE s AS (SELECT x::SYMBOL k, x AS v FROM long_sequence(50))");
            drainWalQueue();
            final String sql = "SELECT m.k, s.v FROM m LEFT JOIN s ON k";
            assertUsesFactory(sql, HashOuterJoinLightRecordCursorFactory.class);
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                for (int i = 0; i < 20; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(50, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testHashOuterJoinLightSucceedsOnSmallInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::SYMBOL k FROM long_sequence(20))");
            execute("CREATE TABLE s AS (SELECT x::SYMBOL k, x AS v FROM long_sequence(20))");
            drainWalQueue();
            // The fused hash join GROUP BY factory takes this aggregate when it is enabled, so the
            // test switches it off to keep the light hash outer join that it targets.
            final boolean isHashJoinGroupByEnabled = sqlExecutionContext.isParallelHashJoinGroupByEnabled();
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
            try {
                final String sql = "SELECT count(*) FROM (SELECT m.k, s.v FROM m LEFT JOIN s ON k)";
                assertUsesFactory(sql, HashOuterJoinLightRecordCursorFactory.class);
                assertQuery(sql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n20\n");
            } finally {
                sqlExecutionContext.setParallelHashJoinGroupByEnabled(isHashJoinGroupByEnabled);
            }
        });
    }

    @Test
    public void testLtJoinFullFatOpenFailureReleasesAllocations() throws Exception {
        // Force the full-fat LtJoinRecordCursorFactory and inflate the join-key map above
        // the limit so its of() breaches on joinKeyMapA.reopen() with isOpen set; TOLERANCE
        // adds the second evacuation map. Reusing the factory catches a failed open that
        // leaves isOpen stuck (a later open would skip reopen() and stop breaching).
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_KEY_CAPACITY, 50_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x AS k, (x * 1_000_000L)::timestamp ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x AS k, (x * 1_000_000L)::timestamp ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.setFullFatJoins(true);
                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT m.k FROM m LT JOIN s ON k TOLERANCE 2s",
                        sqlExecutionContext
                ).getRecordCursorFactory()) {
                    if (!isBatchEngine()) {
                        Assert.assertTrue(
                                "expected LtJoinRecordCursorFactory, got: " + factory.getClass().getSimpleName(),
                                isFactoryInChain(factory, LtJoinRecordCursorFactory.class)
                        );
                    } else {
                        // Batch ignores legacy CAIRO_SQL_SMALL_MAP_KEY_CAPACITY; enforce OOM via tight query memory limit.
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L);
                    }
                    for (int i = 0; i < 5; i++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                // batch initializes native memory lazily on first hasNext()
                            }
                            Assert.fail("expected a per-query memory breach during cursor open at iteration " + i);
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
    public void testMarkoutHorizonCompileWithoutOpenDoesNotLeak() throws Exception {
        // Verify the compiled markout factory releases its resources without opening a cursor.
        // Inspect the factory chain because EXPLAIN opens the cursor and materializes the slave.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("INSERT INTO orders VALUES (1, 0::timestamp), (2, 1_000_000::timestamp)");
            final String sql = "SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts " +
                    "FROM orders CROSS JOIN (SELECT 1_000_000 * (x-1) AS usec_offs FROM long_sequence(100)) offsets " +
                    "ORDER BY order_ts + usec_offs";
            assertUsesFactory(sql, MarkoutHorizonRecordCursorFactory.class);
        });
    }

    @Test
    public void testMarkoutHorizonFailsOnLargeSlave() throws Exception {
        // The markout cross-join optimization materializes the entire slave (the long_sequence offset
        // grid) into a RecordArray during the cursor's of(). A huge offset grid grows that RecordArray
        // (now tracker-bound) past the limit, so getCursor() breaches with isOutOfMemory() set. Without
        // the binding the RecordArray escapes the limit and the open completes, firing Assert.fail.
        // assertMemoryLeak additionally guards the of()-throw path: the partial RecordArray must be freed.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("INSERT INTO orders VALUES (1, 0::timestamp), (2, 1_000_000::timestamp)");
            final String sql = "SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts " +
                    "FROM orders CROSS JOIN (SELECT 1_000_000 * (x-1) AS usec_offs FROM long_sequence(5_000_000)) offsets " +
                    "ORDER BY order_ts + usec_offs";
            // No assertUsesMarkoutHorizon here: EXPLAIN opens the underlying cursor and would
            // materialize the whole 5M-row slave. Routing is proven by the small-slave sibling tests.
            assertQueryBreaches(sql);
        });
    }

    @Test
    public void testMarkoutHorizonOpenFailureReleasesAllocations() throws Exception {
        // A tiny limit breaches the markout cursor's of() on the first slave RecordArray page (the
        // materialization runs before the cursor adopts master/slave). Reusing the factory across opens
        // asserts the open-error path frees the partial RecordArray once and leaves the factory reusable;
        // assertMemoryLeak guards leaks across the reuse loop.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("INSERT INTO orders VALUES (1, 0::timestamp), (2, 1_000_000::timestamp)");
            // Tiny limit set after table creation so the populating INSERT does not breach it.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L);
            final String sql = "SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts " +
                    "FROM orders CROSS JOIN (SELECT 1_000_000 * (x-1) AS usec_offs FROM long_sequence(100)) offsets " +
                    "ORDER BY order_ts + usec_offs";
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                for (int i = 0; i < 5; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            // batch initializes native memory lazily on first hasNext()
                        }
                        Assert.fail("expected a per-query memory breach during cursor open at iteration " + i);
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
    public void testMarkoutHorizonRepeatedCursorRunsReleaseAllocations() throws Exception {
        // The reuse loop cycles the markout cursor's slave RecordArray (now tracker-bound) across
        // of()/close(); assertMemoryLeak is the load-bearing check that its malloc/free stays symmetric
        // on the per-query counter. The RecordArray starts at the light join's value page and holds the
        // small offset grid well under the 512 KiB limit.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("INSERT INTO orders VALUES (1, 0::timestamp), (2, 1_000_000::timestamp), (3, 2_000_000::timestamp)");
            final String sql = "SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts " +
                    "FROM orders CROSS JOIN (SELECT 1_000_000 * (x-1) AS usec_offs FROM long_sequence(100)) offsets " +
                    "ORDER BY order_ts + usec_offs";
            assertUsesMarkoutHorizon(sql);
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                for (int i = 0; i < 20; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(300, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testSpliceJoinPrefixCopyBreachesQueryMemoryLimit() throws Exception {
        // a SPLICE JOIN after a CROSS JOIN reads a copy of the joined rows, which the query memory limit bounds
        assertMemoryLeak(() -> {
            executeWithoutQueryMemoryLimit("CREATE TABLE m AS (SELECT x, (x * 1_000_000L)::timestamp ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY DAY");
            executeWithoutQueryMemoryLimit("CREATE TABLE s AS (SELECT x, (x * 1_000_000L)::timestamp ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            executeWithoutQueryMemoryLimit("CREATE TABLE t AS (SELECT x, (x * 1_000_000L)::timestamp ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT * FROM m CROSS JOIN s SPLICE JOIN t";
            assertQuery(sql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Splice Join", "Cross Join")
                    .assertsPlanContaining("Splice Join", "Materialize", "Cross Join");
            if (!isBatchEngine()) {
                try (SqlCompiler compiler = engine.getSqlCompiler();
                     RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                    for (int i = 0; i < 2; i++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            //noinspection StatementWithEmptyBody
                            while (cursor.hasNext()) {
                            }
                            Assert.fail("expected per-query memory breach");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                            TestUtils.assertContains(e.getFlyweightMessage(), "memoryTag=" + MemoryTag.NATIVE_RECORD_CHAIN + ']');
                        }
                    }
                }
            } else {
                // Batch streams SPLICE JOIN over CROSS JOIN without legacy Materialize record chain; enforce limit via MemoryTracker.
                assertBatchMemoryLimit(sql, 4L);
            }
            executeWithoutQueryMemoryLimit("CREATE TABLE p AS (SELECT m.x, m.ts, s.x sx, s.ts sts FROM m CROSS JOIN s WHERE m.x < 3) TIMESTAMP(ts)");
            assertSqlCursors(
                    "SELECT p.x, p.ts, p.sx, p.sts, t.x tx, t.ts tts FROM p SPLICE JOIN t",
                    "SELECT m.x, m.ts, s.x sx, s.ts sts, t.x tx, t.ts tts FROM (m WHERE x < 3) m CROSS JOIN s SPLICE JOIN t"
            );
        });
    }

    @Test
    public void testSpliceJoinPrefixCopyFailsPastJoinValueMaxPages() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_PAGE_SIZE, 1024L);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_MAX_PAGES, 1);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x, (x * 1_000_000L)::timestamp ts FROM long_sequence(100)) TIMESTAMP(ts)");
            execute("CREATE TABLE s AS (SELECT x, (x * 1_000_000L)::timestamp ts FROM long_sequence(10)) TIMESTAMP(ts)");
            final String sql = "SELECT * FROM m CROSS JOIN s SPLICE JOIN s s2";
            if (!isBatchEngine()) {
                // legacy limits the pages of materialized rows
                assertQuery(sql)
                        .noLeakCheck()
                        .failsWith("materialized rows exceed the memory limit [maxBytes=1024] (raise cairo.sql.hash.join.value.max.pages)");
            } else {
                // BATCH has no such pages: the limit of the query leaves room for the CROSS JOIN, not for the SPLICE JOIN over it
                assertBatchMemoryLimit(sql, 128 * 1024L);
            }
        });
    }

    @Test
    public void testMaterializedNestedLoopLimitOffsetCrossesFallback() throws Exception {
        // The second master row copies the slave and frees the copy on the fifth slave row, the first row the LIMIT
        // returns: the copy's 256 bytes hold the five rows of the first pass without their text, but not with it.
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_PAGE_SIZE, 256L);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_LIGHT_VALUE_PAGE_SIZE, 16L);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_MAX_PAGES, 1);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT id, (x * 1_000_000L)::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts)");
            execute("CREATE TABLE b AS (SELECT 1 k, x v, 'value_of_row_' || x s FROM long_sequence(5))");
            execute("CREATE TABLE c AS (SELECT 1 k FROM long_sequence(1))");
            final String sql = "SELECT * FROM (SELECT m.id,m.ts,b.v,b.s FROM m CROSS JOIN b JOIN c ON b.k=c.k) TIMESTAMP(ts) LIMIT 9,13";
            final String expected = """
                    id\tts\tv\ts
                    2\t1970-01-01T00:00:02.000000Z\t5\tvalue_of_row_5
                    3\t1970-01-01T00:00:03.000000Z\t1\tvalue_of_row_1
                    3\t1970-01-01T00:00:03.000000Z\t2\tvalue_of_row_2
                    3\t1970-01-01T00:00:03.000000Z\t3\tvalue_of_row_3
                    """;
            assertQuery(sql).noLeakCheck().noRandomAccess().sizeMayVary().timestamp("ts")
                    .withBatchPlanContaining("Cross Join", "Build")
                    .withPlanContaining("Materialize").returns(expected);
            // over the full-fat hash join the cursor reports no size
            assertQuery(sql).noLeakCheck().fullFatJoins().noRandomAccess().timestamp("ts").returns(expected);
        });
    }

    @Test
    public void testMaterializedNestedLoopStreamsBeyondJoinValueMaxPages() throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256 * 1024 * 1024L);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_PAGE_SIZE, 64 * 1024L);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_MAX_PAGES, 4);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT id, (x * 1_000_000L)::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b AS (SELECT 1 k, x v FROM long_sequence(100_000))");
            execute("CREATE TABLE c AS (SELECT 1 k FROM long_sequence(1))");
            drainWalQueue();
            final String sql = "SELECT twap(m.id, m.ts), sum(b.v) FROM m CROSS JOIN b JOIN c ON b.k = c.k";
            assertUsesMaterializedNestedLoop(sql);
            assertQuery(sql).noLeakCheck().noRandomAccess().expectSize()
                    .returns("twap\tsum\n1.5\t15000150000\n");
            assertQuery(sql).noLeakCheck().fullFatJoins().noRandomAccess().expectSize()
                    .returns("twap\tsum\n1.5\t15000150000\n");
        });
    }

    @Test
    public void testMaterializedNestedLoopOverStreamJoinStaysUnderQueryMemoryLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_PAGE_SIZE, 64 * 1024L);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_MAX_PAGES, 1);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT id, (x * 1_000_000L)::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t AS (SELECT (x * 1_000_000L)::TIMESTAMP ts, 1 k, x v FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE c AS (SELECT 1 k FROM long_sequence(500))");
            drainWalQueue();
            final String sql = "SELECT count(), sum(v) FROM (SELECT m.ts, b.v FROM m CROSS JOIN (SELECT ts, k, sum(v) v FROM t SAMPLE BY 1s) b "
                    + "JOIN c ON b.k = c.k) TIMESTAMP(ts)";
            assertUsesMaterializedNestedLoop(sql);
            assertQuery(sql).noLeakCheck().noRandomAccess().expectSize()
                    .returns("count\tsum\n3000000\t3001500000\n");
        });
    }

    @Test
    public void testMaterializedNestedLoopStreamsBeyondQueryMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT id, (x * 1_000_000L)::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b AS (SELECT 1 k, x v FROM long_sequence(100_000))");
            execute("CREATE TABLE c AS (SELECT 1 k FROM long_sequence(1))");
            drainWalQueue();
            final String sql = "SELECT count(), sum(v) FROM (SELECT m.ts, b.v FROM m CROSS JOIN b JOIN c ON b.k = c.k) TIMESTAMP(ts)";
            assertUsesMaterializedNestedLoop(sql);
            assertQuery(sql).noLeakCheck().noRandomAccess().expectSize()
                    .returns("count\tsum\n300000\t15000150000\n");
        });
    }

    @Test
    public void testMaterializedNestedOuterJoinCountsAgainstQueryMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a AS (SELECT x::INT id FROM long_sequence(3))");
            execute("CREATE TABLE b AS (SELECT 1 k, x v FROM long_sequence(100_000))");
            execute("CREATE TABLE c AS (SELECT 1 k FROM long_sequence(1))");
            final String sql = "SELECT a.id, b.v FROM a, b FULL JOIN c ON c.k = b.k";
            assertUsesMaterializedNestedLoop(sql);
            // the first row of a streams b, and the second copies its 100_000 LONG values into the cache
            final long copyBytes = 100_000 * Long.BYTES;
            final long roomyLimit = 64 * 1024 * 1024L;
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, roomyLimit);
            final long cachedBytes = assertNestedOuterJoinRows(sql, roomyLimit);
            Assert.assertTrue("the tracker must count the cache: " + cachedBytes, cachedBytes >= copyBytes);
            if (!isBatchEngine()) {
                // Legacy drops its nested-loop cache under a 512 KiB limit and re-streams b and c; batch keeps
                // its materialized build and enforces OOM instead, verified below.
                final long tightLimit = 512 * 1024L;
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, tightLimit);
                final long streamedBytes = assertNestedOuterJoinRows(sql, tightLimit);
                Assert.assertTrue("the join must free the cache: " + streamedBytes, streamedBytes < cachedBytes - copyBytes / 2);
            }
            // the hash table of the nested join itself does not fit, which fails the query
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L);
            assertQueryBreaches(sql);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, roomyLimit);
            assertNestedOuterJoinRows(sql, roomyLimit);
        });
    }

    @Test
    public void testMaterializedNestedLoopRepeatedCursorRunsReleaseAllocations() throws Exception {
        // The reuse loop cycles the copy of the keyed component across of()/close(), after a full read and after a
        // LIMIT that stops part way through the first copy; assertMemoryLeak checks that its malloc/free stays
        // symmetric on the per-query counter.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT id, (x * 1_000_000L)::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b AS (SELECT (x % 10)::INT k, x v FROM long_sequence(1_000))");
            execute("CREATE TABLE c AS (SELECT x::INT k FROM long_sequence(2))");
            drainWalQueue();
            final String fullSql = "SELECT twap(m.id, m.ts) t, count() n FROM m CROSS JOIN b JOIN c ON b.k = c.k";
            final String limitSql = "SELECT * FROM (SELECT m.id, m.ts, b.v FROM m CROSS JOIN b JOIN c ON b.k = c.k) TIMESTAMP(ts) LIMIT 5";
            assertUsesMaterializedNestedLoop(fullSql);
            assertUsesMaterializedNestedLoop(limitSql);
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory fullFactory = compiler.compile(fullSql, sqlExecutionContext).getRecordCursorFactory();
                 RecordCursorFactory limitFactory = compiler.compile(limitSql, sqlExecutionContext).getRecordCursorFactory()) {
                for (int i = 0; i < 20; i++) {
                    try (RecordCursor cursor = fullFactory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(600, cursor.getRecord().getLong(1));
                    }
                    try (RecordCursor cursor = limitFactory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(5, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testMaterializedNestedLoopSmallComponentStaysUnderLimit() throws Exception {
        // A one-row component costs one small page, so the query runs under the 512 KiB limit with default page
        // sizes.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT id, (x * 1_000_000L)::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b AS (SELECT x::INT k, 'v' || x v FROM long_sequence(1))");
            execute("CREATE TABLE c AS (SELECT x::INT k FROM long_sequence(1))");
            drainWalQueue();
            final String sql = "SELECT * FROM (SELECT m.id, m.ts, b.v FROM m CROSS JOIN b JOIN c ON b.k = c.k) TIMESTAMP(ts)";
            assertUsesMaterializedNestedLoop(sql);
            assertQuery(sql).noLeakCheck().noRandomAccess().timestamp("ts").returns("""
                    id\tts\tv
                    1\t1970-01-01T00:00:01.000000Z\tv1
                    2\t1970-01-01T00:00:02.000000Z\tv1
                    3\t1970-01-01T00:00:03.000000Z\tv1
                    """);
            assertQuery("SELECT twap(m.id, m.ts) t, count() n FROM m CROSS JOIN b JOIN c ON b.k = c.k")
                    .noLeakCheck().noRandomAccess().expectSize().returns("t\tn\n1.5\t3\n");
        });
    }

    @Test
    public void testNestedLoopFullJoinFailsOnLargeInput() throws Exception {
        // A one-row master keeps the nested loop cheap while the non-equi FULL
        // OUTER condition matches nearly every slave row, growing the matched-row
        // map past the limit.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT 1L AS k FROM long_sequence(1))");
            execute("CREATE TABLE s AS (SELECT x AS k FROM long_sequence(5_000_000))");
            drainWalQueue();
            final String sql = "SELECT count(*) FROM m FULL OUTER JOIN s ON m.k <> s.k";
            assertUsesFactory(sql, NestedLoopFullJoinRecordCursorFactory.class);
            if (!isBatchEngine()) {
                assertQueryBreaches(sql);
            } else {
                // Batch streams the 1-row build nested-loop FULL JOIN under 512 KiB; verify tight-cap breach and recovery.
                assertBatchMemoryLimit(sql, 4L);
                assertQuery(sql).noLeakCheck().noRandomAccess().expectSize().returns("count\n5000000\n");
            }
        });
    }

    @Test
    public void testNestedLoopFullJoinOpenFailureReleasesAllocations() throws Exception {
        // The nested-loop full join's of() reopens its tracker-bound matched-row map with isOpen
        // already set; a tiny limit breaches that reopen. Reusing one factory across opens catches
        // the isOpen desync.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x AS k FROM long_sequence(20))");
            execute("CREATE TABLE s AS (SELECT x AS k FROM long_sequence(20))");
            drainWalQueue();
            // Set the tiny limit only after table creation so the populating SELECT does not breach it.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L);
            assertOpenFailureReleasesAllocations(
                    "SELECT * FROM m FULL OUTER JOIN s ON m.k <> s.k",
                    NestedLoopFullJoinRecordCursorFactory.class
            );
        });
    }

    @Test
    public void testNestedLoopFullJoinSparseMatchesStayUnderLimit() throws Exception {
        // One match at the last of five million slave rows: the matched-row map holds that one row, where a bitmap
        // over slave positions would need 625 KB, past the 512 KiB limit. The count is the matched pair plus the
        // 4_999_999 unmatched slave rows.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT 4_999_999L AS k FROM long_sequence(1))");
            execute("CREATE TABLE s AS (SELECT x AS k FROM long_sequence(5_000_000))");
            drainWalQueue();
            final String sql = "SELECT count(*) FROM m FULL OUTER JOIN s ON m.k < s.k";
            assertUsesFactory(sql, NestedLoopFullJoinRecordCursorFactory.class);
            assertQuery(sql).noLeakCheck().noRandomAccess().expectSize().returns("count\n5000000\n");
        });
    }

    @Test
    public void testNestedLoopFullJoinSymbolFilterResolves() throws Exception {
        // A FULL OUTER JOIN with a non-equi SYMBOL condition (no equi key) routes to the nested-loop
        // full join. Its of() adopts master/slave before filter.init(), which resolves the symbol
        // columns via getSymbolTable(). count=7 (seven matched pairs, no unmatched rows) proves the
        // symbol filter inited and evaluated correctly; a fix that adopts after filter.init() would NPE.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (k SYMBOL)");
            execute("INSERT INTO m VALUES ('a'), ('b'), ('c')");
            execute("CREATE TABLE s (k SYMBOL)");
            execute("INSERT INTO s VALUES ('a'), ('x'), ('c')");
            drainWalQueue();
            final String sql = "SELECT count(*) FROM (SELECT m.k mk, s.k sk FROM m FULL OUTER JOIN s ON m.k <> s.k)";
            assertUsesFactory(sql, NestedLoopFullJoinRecordCursorFactory.class);
            assertQuery(sql).noLeakCheck().noRandomAccess().expectSize().returns("count\n7\n");
        });
    }

    @Test
    public void testOuterJoinConditionalScanProbeDefersOutOfMemory() throws Exception {
        // The conditional scan probes the WHERE on the NULL row of t0, where coalesce() reads the 1 MB $1. A probe
        // that breaches the limit must leave the scan unfiltered: every row joins, so the WHERE never reads $1.
        assertMemoryLeak(() -> {
            executeWithoutQueryMemoryLimit("CREATE TABLE t0 (k INT, v VARCHAR)");
            executeWithoutQueryMemoryLimit("INSERT INTO t0 VALUES (1, 'zz'), (2, 'aa')");
            executeWithoutQueryMemoryLimit("CREATE TABLE t1 (k INT)");
            executeWithoutQueryMemoryLimit("INSERT INTO t1 VALUES (1), (2)");
            final Utf8String largeValue = new Utf8String("x".repeat(1_000_000));
            final String expected = """
                    k\tv\tk1
                    1\tzz\t1
                    """;
            for (long limit : new long[]{512 * 1024L, 2 * 1024 * 1024L}) {
                for (String joinType : new String[]{"RIGHT", "FULL"}) {
                    bindVariableService.clear();
                    bindVariableService.setVarchar(0, largeValue);
                    bindVariableService.setBoolean(1, true);
                    final String sql = "SELECT t0.k, t0.v, t1.k k1 FROM t0 " + joinType + " JOIN t1 ON t1.k = t0.k "
                            + "WHERE coalesce(t0.v, $1)::SYMBOL = 'zz' AND $2";
                    if (!isBatchEngine()) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        assertQuery(sql)
                                .noLeakCheck()
                                .noRandomAccess()
                                .withPlanContaining("Conditional Filter")
                                .returns(expected);
                    } else {
                        // The kernels of the batch engine read native memory and not the Java heap, so an execution holds a
                        // copy of $1, in whole pages, whether a row reads it or not.
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit + Numbers.ceilPow2(largeValue.size()));
                        assertQuery(sql).noLeakCheck().noRandomAccess().withBatchPlanContaining("Conditional Filter").returns(expected);
                    }
                }
            }
        });
    }

    @Test
    public void testSpliceJoinFailsOnLargeInput() throws Exception {
        assertMemoryLeak(() -> {
            executeWithoutQueryMemoryLimit("CREATE TABLE m AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY");
            executeWithoutQueryMemoryLimit("CREATE TABLE s AS (SELECT x::SYMBOL k, (x * 1_000_000L)::timestamp ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            final String sql = "SELECT count(*) FROM m SPLICE JOIN s ON k";
            assertUsesFactory(sql, SpliceJoinLightRecordCursorFactory.class);
            assertQueryBreaches(sql);
        });
    }

    @Test
    public void testSpliceJoinOpenFailureReleasesAllocations() throws Exception {
        // Inflate the join-key map far above the limit so SpliceJoinLight's of() breaches on
        // joinKeyMap.reopen() with isOpen already set. A small input keeps every other
        // allocation under the limit; reusing one factory across opens catches the isOpen desync.
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_KEY_CAPACITY, 50_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x AS k, (x * 1_000_000L)::timestamp ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x AS k, (x * 1_000_000L)::timestamp ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            assertOpenFailureReleasesAllocations(
                    "SELECT * FROM m SPLICE JOIN s ON k",
                    SpliceJoinLightRecordCursorFactory.class
            );
        });
    }

    @Test
    public void testSpliceJoinOverSortedWindowJoinBreachesLimitInSort() throws Exception {
        // SPLICE JOIN reads a WINDOW JOIN sorted by its timestamp through the sort that ORDER BY keeps for it. The
        // sort copies the rows into a record chain and their keys into an entry list, both bound to the per-query
        // tracker, and 15_000 more trades take them past the 512 KiB limit. So does the sort over a UNION ALL that
        // merges two timestamp-ordered branches. Reusing one factory checks that the failed execution released what
        // it had charged.
        assertMemoryLeak(() -> {
            createSortedWindowJoinTables();
            executeWithoutQueryMemoryLimit("INSERT INTO trades SELECT ((100 + x) * 1_000_000)::TIMESTAMP, ('s' || (x % 4))::SYMBOL, x::DOUBLE " +
                    "FROM long_sequence(15_000)");
            drainWalQueue();
            final String sql = "SELECT * FROM " + SORTED_WINDOW_JOIN + " w SPLICE JOIN quotes q";
            assertUsesFactory(sql, SpliceJoinLightRecordCursorFactory.class);
            assertDrainBreachesInSort(sql);
            assertDrainBreachesInSort("SELECT * FROM (SELECT * FROM (" + SORTED_WINDOW_JOIN + " UNION ALL (SELECT sym, ap, ts FROM w_ref WHERE sym = 's1')) " +
                    "ORDER BY ts) w SPLICE JOIN quotes q");
        });
    }

    @Test
    public void testSpliceJoinOverSortedWindowJoinRepeatedCursorRunsReleaseAllocations() throws Exception {
        // With 4 KiB pages the sort fits the per-query limit. Repeated executions of one factory return the rows of
        // the same join over the materialised WINDOW JOIN and must release every byte they charged.
        setProperty(PropertyKey.CAIRO_SQL_SORT_VALUE_PAGE_SIZE, 4 * 1024);
        assertMemoryLeak(() -> {
            createSortedWindowJoinTables();
            final String sql = "SELECT * FROM " + SORTED_WINDOW_JOIN + " w SPLICE JOIN quotes q";
            final StringSink expected = new StringSink();
            printSql("SELECT * FROM w_ref w SPLICE JOIN quotes q", expected);
            assertUsesFactory(sql, SpliceJoinLightRecordCursorFactory.class);
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                for (int i = 0; i < 20; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        sink.clear();
                        CursorPrinter.println(cursor, factory.getMetadata(), sink);
                        TestUtils.assertEquals(expected, sink);
                    }
                }
            }
        });
    }

    private void assertBreachesNativeLongList(String sql, boolean isFullFat, Class<?> expectedFactory) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            compiler.setFullFatJoins(isFullFat);
            try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                Assert.assertTrue(isFactoryInChain(factory, expectedFactory));
                for (int iter = 0; iter < 2; iter++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            // drain until filteredRowIds breaches
                        }
                        Assert.fail("expected NATIVE_LONG_LIST breach for " + sql + " (fullFat=" + isFullFat + ", iter=" + iter + ")");
                    } catch (CairoException e) {
                        Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "memoryTag=" + MemoryTag.NATIVE_LONG_LIST + ']');
                    }
                }
            }
        }
    }

    private void assertFullFatOpenFailureReleasesAllocations(String sql, Class<?> factoryClass) throws Exception {
        // setFullFatJoins forces the full-fat outer-join factory (the same path the optimizer picks for a
        // non-random-access slave). The query is configured to breach during the cursor's of() (the
        // inflated join-key map crosses the per-query limit on the first reopen). Reusing one factory
        // across opens catches a failed open that does not free the cursor: the stuck isOpen flag would
        // let a later open skip reopen() and stop breaching, tripping the Assert.fail below.
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            compiler.setFullFatJoins(true);
            try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                if (!isBatchEngine()) {
                    // Batch compiles to a native pipeline factory rather than legacy join cursor factory classes.
                    Assert.assertTrue(
                            "expected " + factoryClass.getSimpleName() + ", got: " + factory.getClass().getSimpleName(),
                            isFactoryInChain(factory, factoryClass)
                    );
                }
                final long savedLimit = configuration.getQueryMemoryLimitBytes();
                if (isBatchEngine()) {
                    // Batch ignores legacy map-capacity properties; enforce breach via tight query memory limit.
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L);
                }
                try {
                    for (int i = 0; i < 5; i++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                // batch initializes native memory lazily on first hasNext()
                            }
                            Assert.fail("expected a per-query memory breach during cursor open at iteration " + i);
                        } catch (CairoException e) {
                            Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                            TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
                        }
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedLimit);
                }
            }
        }
    }

    // Expects the per-query limit to breach at the first page of the sort's record chain while the cursor reads
    // rows, on each of five executions of one factory.
    private void assertDrainBreachesInSort(String sql) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler();
             RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            for (int i = 0; i < 5; i++) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    //noinspection StatementWithEmptyBody
                    while (cursor.hasNext()) {
                    }
                    Assert.fail("expected a per-query memory breach in the sort at iteration " + i);
                } catch (CairoException e) {
                    Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
                    assertSortAllocation(e.getFlyweightMessage());
                }
            }
        }
    }

    // Reads the rows of three rows of a over 100_000 rows of b, and returns the bytes in use after those of the second.
    private long assertNestedOuterJoinRows(String sql, long limit) throws Exception {
        long usedBytes = 0;
        try (RecordCursorFactory factory = select(sql);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final MemoryTracker tracker = sqlExecutionContext.getMemoryTracker();
            Assert.assertNotNull(tracker);
            final Record record = cursor.getRecord();
            for (int id = 1; id <= 3; id++) {
                long sum = 0;
                for (int i = 0; i < 100_000; i++) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(id, record.getInt(0));
                    sum += record.getLong(1);
                    Assert.assertTrue(tracker.getUsed() <= limit);
                }
                Assert.assertEquals(5_000_050_000L, sum);
                if (id == 2) {
                    usedBytes = tracker.getUsed();
                }
            }
            Assert.assertFalse(cursor.hasNext());
        }
        return usedBytes;
    }

    private void assertOpenFailureReleasesAllocations(String sql, Class<?> factoryClass) throws Exception {
        // The query is configured to breach during the join cursor's of() (an inflated
        // structure crosses the per-query limit on the first reopen). Reusing one factory
        // across opens catches a failed-open that does not free the cursor: the orphaned
        // tracker-bound map and the stuck isOpen flag would let a later open skip reopen()
        // and stop breaching, tripping the Assert.fail below.
        assertUsesFactory(sql, factoryClass);
        try (SqlCompiler compiler = engine.getSqlCompiler();
             RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            final long savedLimit = configuration.getQueryMemoryLimitBytes();
            if (isBatchEngine()) {
                // Batch ignores legacy map-capacity/page-size properties; enforce breach via tight query memory limit.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L);
            }
            try {
                for (int i = 0; i < 5; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            // batch initializes native memory lazily on first hasNext()
                        }
                        Assert.fail("expected a per-query memory breach during cursor open at iteration " + i);
                    } catch (CairoException e) {
                        Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedLimit);
            }
        }
    }

    private void assertQueryBreaches(String sql) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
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
    }

    private static void assertSortAllocation(CharSequence message) {
        Assert.assertTrue(
                message.toString(),
                Chars.contains(message, "memoryTag=" + MemoryTag.NATIVE_RECORD_CHAIN + ']')
                        || Chars.contains(message, "memoryTag=" + MemoryTag.NATIVE_DEFAULT + ']')
                        // Batch time-join sort/buffer allocates under NATIVE_JOIN_MAP.
                        || (isBatchEngine() && Chars.contains(message, "memoryTag=" + MemoryTag.NATIVE_JOIN_MAP + ']'))
        );
    }

    private void assertRowCount(String sql, long expectedRows) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler();
             RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            long rows = 0;
            while (cursor.hasNext()) {
                rows++;
            }
            Assert.assertEquals(expectedRows, rows);
        }
    }

    private void assertUsesFactory(String sql, Class<?> factoryClass) throws Exception {
        if (isBatchEngine()) {
            // Batch compiles joins to BatchRecordCursorFactory; verify the expected batch operator in the plan.
            final String expectedOp = batchOperatorForFactory(factoryClass);
            try (RecordCursorFactory factory = select(sql)) {
                planSink.of(factory, sqlExecutionContext);
                TestUtils.assertContains(planSink.getSink(), expectedOp);
            }
            return;
        }
        try (SqlCompiler compiler = engine.getSqlCompiler();
             RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            if (!isFactoryInChain(factory, factoryClass)) {
                Assert.fail("expected " + factoryClass.getSimpleName() + " in base chain of " + factory.getClass().getSimpleName());
            }
        }
    }

    private static String batchOperatorForFactory(Class<?> factoryClass) {
        final String name = factoryClass.getSimpleName();
        if (name.startsWith("AsOfJoin")) {
            return "Asof Join";
        }
        if (name.startsWith("LtJoin")) {
            return "Lt Join";
        }
        if (name.startsWith("Hash")) {
            return "Hash ";
        }
        if (name.startsWith("NestedLoopFullJoin")) {
            return "Nested Loop Full Join";
        }
        if (name.startsWith("SpliceJoin")) {
            return "Splice Join";
        }
        if (name.startsWith("MarkoutHorizon")) {
            return "Markout Horizon Join";
        }
        return name;
    }

    private void assertUsesMarkoutHorizon(String sql) throws Exception {
        // MarkoutHorizonRecordCursorFactory is wrapped by the projection, so check the plan text
        // (as MarkoutHorizonCrossJoinTest does) rather than walking the base-factory chain.
        try (RecordCursorFactory factory = select("EXPLAIN " + sql);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            sink.clear();
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
            TestUtils.assertContains(sink, "Markout Horizon Join");
        }
    }

    private void assertUsesMaterializedNestedLoop(String sql) throws Exception {
        try (RecordCursorFactory factory = select("EXPLAIN " + sql);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            sink.clear();
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
            TestUtils.assertContains(sink, "Cross Join");
            // Batch uses Build rather than legacy Materialize for nested-loop right-hand side materialization.
            TestUtils.assertContains(sink, isBatchEngine() ? "Build" : "Materialize");
        }
    }

    // Trades of four symbols a second apart, prices ten times denser, quotes every 3s, and the WINDOW JOIN of the
    // trades and prices materialised as w_ref.
    private void createSortedWindowJoinTables() throws Exception {
        execute("CREATE TABLE trades AS (SELECT (x * 1_000_000)::TIMESTAMP ts, ('s' || (x % 4))::SYMBOL sym, x::DOUBLE price " +
                "FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE prices AS (SELECT (x * 100_000)::TIMESTAMP ts, ('s' || (x % 4))::SYMBOL sym, x::DOUBLE price " +
                "FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE quotes AS (SELECT (x * 3_000_000 + 500_000)::TIMESTAMP ts, ('s' || (x % 4))::SYMBOL sym, x::DOUBLE bid " +
                "FROM long_sequence(40)) TIMESTAMP(ts) PARTITION BY DAY");
        drainWalQueue();
        execute("CREATE TABLE w_ref AS " + SORTED_WINDOW_JOIN + " TIMESTAMP(ts) PARTITION BY DAY");
        drainWalQueue();
    }

    private static void executeWithoutQueryMemoryLimit(String ddl) throws SqlException {
        // The populating SELECT's x::SYMBOL cast keeps a native dictionary of every distinct value, charged to
        // the per-query tracker, so a high-cardinality fixture alone would breach the limit under test. Lift
        // the limit (0 = unlimited) for the DDL only and restore it, so the join query runs under it unchanged.
        final long queryMemoryLimitBytes = configuration.getQueryMemoryLimitBytes();
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
        try {
            execute(ddl);
        } finally {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, queryMemoryLimitBytes);
        }
    }

    private boolean isFactoryInChain(RecordCursorFactory factory, Class<?> factoryClass) {
        RecordCursorFactory cur = factory;
        while (cur != null) {
            if (factoryClass.isInstance(cur)) {
                return true;
            }
            RecordCursorFactory next = cur.getBaseFactory();
            if (next == cur) {
                break;
            }
            cur = next;
        }
        return false;
    }
}
