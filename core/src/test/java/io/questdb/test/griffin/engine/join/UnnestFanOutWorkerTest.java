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

package io.questdb.test.griffin.engine.join;

import io.questdb.DefaultFactoryProvider;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.cairo.sql.async.WorkStealingStrategy;
import io.questdb.cairo.sql.async.WorkStealingStrategyFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.griffin.engine.join.UnnestRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncFilterAtom;
import io.questdb.griffin.engine.table.AsyncFilterFanOut;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Numbers;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.json.SimdJsonParser;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The workers of a parallel filter count the rows that UNNEST returns for the rows of their page frames, for a
 * negative LIMIT over UNNEST, each with a copy of the UNNEST expressions of its own, see AsyncFilterFanOut. The
 * query thread only collects the counts. Every test runs on a pool of workers, and the owner of a query that a
 * test gates waits until a worker took a copy, see FanOutGatedStrategy, so that a worker counts at least one
 * page frame. Tables of 2_000 rows span 20 page frames of 100 rows.
 */
public class UnnestFanOutWorkerTest extends AbstractCairoTest {
    private static final String JSON_HEADER = "id\tv\n";
    // every row passes the filter, x runs from 1
    private static final String JSON_SQL = "SELECT t.id, u.v FROM tw t, UNNEST(t.j COLUMNS(v INT)) u WHERE t.x > 0";
    private static final int WORKER_COUNT = 4;
    // counts down when the owner of a gated query starts to wait for a worker to take a copy, see FanOutGatedStrategy
    private static volatile CountDownLatch ownerWaiting;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        // one reduce queue, which the query threads of parallel queries steal the tasks of each other from
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        AbstractCairoTest.setUpStatic();
    }

    @Override
    @Before
    public void setUp() {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 100);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        // test_fault() is a constant outside dev mode
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull WorkStealingStrategy getWorkStealingStrategy(
                    @NotNull CairoConfiguration configuration,
                    int workerCount,
                    @NotNull StatefulAtom atom
            ) {
                return new FanOutGatedStrategy(WorkStealingStrategyFactory.getInstance(configuration, workerCount), atom);
            }
        };
        super.setUp();
        TestFaultFunctionFactory.disarm();
    }

    @Test
    public void testArrayNegativeLimitCountedRowListsBypassMemoryTracker() throws Exception {
        // Bounded counted-row staging lists stay on the global NATIVE_OFFLOAD counter rather than
        // charging cairo.query.memory.limit.bytes, keeping LIMIT -10000 and LIMIT -1 consistent
        // with LIMIT -10001 and LIMIT 10000 under tight per-query memory limits.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 10_000);
        withPool(context -> {
            execute("""
                    CREATE TABLE t_arr_mem AS (
                        SELECT x::INT id, 1::INT x,
                            ARRAY[x::DOUBLE] arr,
                            timestamp_sequence('2024-01-01', 8_640_000L) ts
                        FROM long_sequence(80_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String baseSql = "SELECT t.id, u.v FROM t_arr_mem t, UNNEST(t.arr) u(v) WHERE t.x > 0 ";
            final long offloadBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD);
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                context.setJitMode(jitMode);
                for (long memLimit : new long[]{0L, 256L, 200L * 1024, 512L * 1024}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, memLimit);
                    try {
                        for (int limit : new int[]{-10_000, -10_001, -1}) {
                            try (RecordCursorFactory factory = select(baseSql + "LIMIT " + limit, context)) {
                                final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
                                if (limit == -10_000) {
                                    Assert.assertNotNull(fanOut);
                                    fanOut.getLocks().setTestAcquireLatch(new CountDownLatch(1));
                                }
                                try (RecordCursor cursor = factory.getCursor(context)) {
                                    int rows = 0;
                                    int firstId = -1;
                                    int lastId = -1;
                                    while (cursor.hasNext()) {
                                        final int id = cursor.getRecord().getInt(0);
                                        if (rows == 0) {
                                            firstId = id;
                                        }
                                        lastId = id;
                                        rows++;
                                    }
                                    final int expectedRows = -limit;
                                    Assert.assertEquals(expectedRows, rows);
                                    Assert.assertEquals(80_000 - expectedRows + 1, firstId);
                                    Assert.assertEquals(80_000, lastId);
                                    final MemoryTracker tracker = context.getMemoryTracker();
                                    Assert.assertNotNull(tracker);
                                    Assert.assertEquals(0L, tracker.getUsed());
                                } finally {
                                    if (fanOut != null) {
                                        fanOut.getLocks().setTestAcquireLatch(null);
                                    }
                                }
                                if (limit == -10_000) {
                                    Assert.assertTrue(fanOut.getWorkerCountedRowCount() > 0);
                                    Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                                }
                            }
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                    }
                }
            }
            Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBefore);
        });
    }

    @Test
    public void testArrayNegativeLimitGlobalRssOomFallback() throws Exception {
        // Under tight global RSS headroom, countedRows.reopen() and pre-sizing task.filteredRows
        // before copying counted pairs must trigger OOM fallback instead of aborting the query,
        // preserving exact rows (no silent drop), zero leaks, and clean factory reuse across both
        // worker-pool and owner-inline execution.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 100_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000_000);
        final long colOverhead = 2L * configuration.getPageFrameReduceColumnListCapacity() * Long.BYTES;
        withPool(context -> {
            execute("""
                    CREATE TABLE t10k_rss AS (
                        SELECT x::INT id, 1::INT x,
                            ARRAY[x::DOUBLE] arr,
                            timestamp_sequence('2024-01-01', 1_000L) ts
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    CREATE TABLE t25k_8192_rss AS (
                        SELECT x::INT id,
                            CASE WHEN x > 25_000 - 8_192 THEN 1 ELSE 0 END::INT x,
                            ARRAY[x::DOUBLE] arr,
                            timestamp_sequence('2024-01-01', 1_000L) ts
                        FROM long_sequence(25_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    CREATE TABLE t_empty_rss AS (
                        SELECT x::INT id, 1::INT x,
                            ARRAY[]::DOUBLE[] arr,
                            timestamp_sequence('2024-01-01', 1_000L) ts
                        FROM long_sequence(1_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);

            final String sql10k = "SELECT t.id, u.v FROM t10k_rss t, UNNEST(t.arr) u(v) WHERE t.x > 0 LIMIT -10_000";
            final String sql8192 = "SELECT t.id, u.v FROM t25k_8192_rss t, UNNEST(t.arr) u(v) WHERE t.x > 0 LIMIT -8192";
            final String sqlLim1 = "SELECT t.id, u.v FROM t25k_8192_rss t, UNNEST(t.arr) u(v) WHERE t.x > 0 LIMIT -1";
            final String sqlEmpty = "SELECT t.id, u.v FROM t_empty_rss t, UNNEST(t.arr) u(v) WHERE t.x > 0 LIMIT -10";

            // Warm up the reduce pool so one-time task ring setup does not perturb RSS headroom.
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                context.setJitMode(jitMode);
                assertArrayRange(context, sql10k, 10_000, 1, 10_000, -1L, false);
            }

            // JIT on 10k single-element frame:
            //   filterPeak = 80_000 + colOverhead
            //   :196 band  = [filterPeak, filterPeak + 127] (128 B)
            //   fallback   = [filterPeak + 128, filterPeak + 262_143]
            //   :241 band  = [filterPeak + 262_144, filterPeak + 262_144 + 79_999] (80_000 B)
            final long jitFilterPeak = 10_000L * Long.BYTES + colOverhead;
            final long[] jitHeadrooms = {
                    jitFilterPeak,
                    jitFilterPeak + 127L,
                    jitFilterPeak + 128L,
                    jitFilterPeak + 262_144L,
                    jitFilterPeak + 262_144L + 79_999L,
                    jitFilterPeak + 262_144L + 80_000L
            };
            context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            for (long h : jitHeadrooms) {
                assertArrayRange(context, sql10k, 10_000, 1, 10_000, h, true);
            }

            // Non-JIT on 10k single-element frame:
            //   filterPeak = 16_384 * 8 + colOverhead = 131_072 + colOverhead
            //   :241 band  = [filterPeak + 262_144, filterPeak + 262_144 + 28_927] (28_928 B)
            final long nonJit10kPeak = 16_384L * Long.BYTES + colOverhead;
            final long[] nonJit10kHeadrooms = {
                    nonJit10kPeak,
                    nonJit10kPeak + 127L,
                    nonJit10kPeak + 128L,
                    nonJit10kPeak + 262_144L,
                    nonJit10kPeak + 262_144L + 28_927L,
                    nonJit10kPeak + 262_144L + 28_928L
            };
            context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            for (long h : nonJit10kHeadrooms) {
                assertArrayRange(context, sql10k, 10_000, 1, 10_000, h, true);
            }

            // Non-JIT matching 8_192 single-element rows in a 25k frame (+65_536 B window at :241)
            // and LIMIT -1 (128 B window at :196).
            final long nonJit8192Peak = 8_192L * Long.BYTES + colOverhead;
            final long[] nonJit8192Headrooms = {
                    nonJit8192Peak,
                    nonJit8192Peak + 127L,
                    nonJit8192Peak + 128L,
                    nonJit8192Peak + 131_072L,
                    nonJit8192Peak + 131_072L + 65_535L,
                    nonJit8192Peak + 131_072L + 65_536L
            };
            for (long h : nonJit8192Headrooms) {
                assertArrayRange(context, sql8192, 8_192, 16_809, 25_000, h, true);
            }
            for (long h : new long[]{nonJit8192Peak, nonJit8192Peak + 127L, nonJit8192Peak + 128L}) {
                assertArrayRange(context, sqlLim1, 1, 25_000, 25_000, h, true);
            }

            // Zero-fan-out frame (all empty arrays -> countedRows.size() == 0) must not call
            // DirectLongList.setCapacity(0) or shrink task.filteredRows.
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                context.setJitMode(jitMode);
                assertArrayRange(context, sqlEmpty, 0, -1, -1, -1L, true);
            }
        });

        // Owner-inline path (slot == -1, no background pool workers) hits the same fallback bands
        // and keeps a cached factory reusable across runs.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t10k_owner_rss AS (
                        SELECT x::INT id, 1::INT x,
                            ARRAY[x::DOUBLE] arr,
                            timestamp_sequence('2024-01-01', 1_000L) ts
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String sql = "SELECT t.id, u.v FROM t10k_owner_rss t, UNNEST(t.arr) u(v) WHERE t.x > 0 LIMIT -10_000";
            final long jitFilterPeak = 10_000L * Long.BYTES + colOverhead;
            try (SqlExecutionContextImpl context = newContext()) {
                context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                assertArrayRange(context, sql, 10_000, 1, 10_000, -1L, false);
                final long offloadBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD);
                try (RecordCursorFactory factory = select(sql, context)) {
                    final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
                    Assert.assertNotNull(fanOut);
                    for (long h : new long[]{jitFilterPeak, jitFilterPeak + 262_144L, jitFilterPeak + 262_144L + 79_999L}) {
                        runArrayRangeWithRssHeadroom(factory, context, 10_000, 1, 10_000, h);
                        Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                        // Reuse the same cached factory with unrestricted RSS.
                        runArrayRangeWithRssHeadroom(factory, context, 10_000, 1, 10_000, -1L);
                        Assert.assertTrue(fanOut.getOwnerCountedRowCount() > 0);
                    }
                }
                Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBefore);
            }
        });
    }

    @Test
    public void testArrayNegativeLimitGlobalRssOomFallbackWithDeferredError() throws Exception {
        // When a per-row deferred non-OOM error fires after a large valid prefix in the same frame,
        // pre-sizing task.filteredRows must still fall back on global RSS OOM instead of aborting
        // with a spurious OOM: owner sequential evaluation then reports the real error when LIMIT
        // reaches the failing row, or succeeds when LIMIT stops before it.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 100_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000_000);
        final long colOverhead = 2L * configuration.getPageFrameReduceColumnListCapacity() * Long.BYTES;
        withPool(context -> {
            execute("""
                    CREATE TABLE t_defer_rss AS (
                        SELECT x::INT id, 1::INT x,
                            CASE WHEN x = 1 THEN ARRAY[1.0, 2.0, 3.0] ELSE ARRAY[1.0] END a,
                            CASE WHEN x = 1 THEN ARRAY[1.0, 2.0] ELSE ARRAY[1.0] END b,
                            timestamp_sequence('2024-01-01', 1_000L) ts
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            final String baseSql = "SELECT t.id, u.v FROM t_defer_rss t, UNNEST(t.a * t.b) u(v) WHERE t.x > 0 ";
            // Warm up pool
            assertArrayRange(context, baseSql + "LIMIT -5", 5, 9_996, 10_000, -1L, false);

            final long jitFilterPeak = 10_000L * Long.BYTES + colOverhead;
            final long offloadBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD);
            // LIMIT -10_000 reaches row 1 after 9_999 valid rows (countedRows = 19_998 longs,
            // rows realloc = +79_984 B). Leaving 64 B above filterPeak covers the owner's 8 B
            // NATIVE_ND_ARRAY scratch buffer for t.a * t.b while staying inside the 128 B :196 band.
            try (RecordCursorFactory factory = select(baseSql + "LIMIT -10_000", context)) {
                final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
                Assert.assertNotNull(fanOut);
                for (long h : new long[]{jitFilterPeak + 64L, jitFilterPeak + 262_144L + 16_000L, jitFilterPeak + 262_144L + 60_000L}) {
                    fanOut.getLocks().setTestAcquireLatch(new CountDownLatch(1));
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final long rssAtOpen = Unsafe.getRssMemUsed();
                        Unsafe.setRssMemLimit(rssAtOpen + h);
                        try {
                            //noinspection StatementWithEmptyBody
                            while (cursor.hasNext()) {
                            }
                            Assert.fail("expected incompatible shapes error at h=" + h);
                        } catch (CairoException e) {
                            Unsafe.setRssMemLimit(0);
                            Assert.assertFalse("spurious OOM instead of real error at h=" + h + ": " + e.getFlyweightMessage(), e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "arrays have incompatible shapes [leftShape=[3], rightShape=[2]]");
                        } finally {
                            Unsafe.setRssMemLimit(0);
                        }
                    } finally {
                        fanOut.getLocks().setTestAcquireLatch(null);
                    }
                    Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                }
            }

            // LIMIT -9999 stops right before failing row 1 and must succeed across both bands.
            for (long h : new long[]{jitFilterPeak + 64L, jitFilterPeak + 262_144L + 16_000L, jitFilterPeak + 262_144L + 60_000L}) {
                assertArrayRange(context, baseSql + "LIMIT -9999", 9_999, 2, 10_000, h, true);
            }
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBefore);
        });
    }

    @Test
    public void testArrayRows() throws Exception {
        // two arrays run to the longer one, and WITH ORDINALITY numbers the elements; the copies count the
        // arrays alone. Rows 0 to 4 hold elements in one array or the other, the rest none.
        withPool(context -> {
            execute("""
                    CREATE TABLE tz AS (
                        SELECT x::INT id, (x % 7)::INT x,
                            CASE WHEN x < 3 THEN ARRAY[x::DOUBLE, x + 0.5] ELSE ARRAY[]::DOUBLE[] END a,
                            CASE WHEN x BETWEEN 3 AND 4 THEN ARRAY[x::DOUBLE] END b,
                            timestamp_sequence('2024-01-01', 3_600_000_000L) ts
                        FROM long_sequence(2_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String sql = "SELECT t.id, u.a, u.b, u.n FROM tz t, UNNEST(t.a, t.b) WITH ORDINALITY u(a, b, n) WHERE t.x <> 0";
            assertGatedRows(context, sql + " LIMIT -3", """
                    id\ta\tb\tn
                    2\t2.5\tnull\t2
                    3\tnull\t3.0\t1
                    4\tnull\t4.0\t1
                    """);
            assertGatedRows(context, sql + " LIMIT -6", """
                    id\ta\tb\tn
                    1\t1.0\tnull\t1
                    1\t1.5\tnull\t2
                    2\t2.0\tnull\t1
                    2\t2.5\tnull\t2
                    3\tnull\t3.0\t1
                    4\tnull\t4.0\t1
                    """);
        });
    }

    @Test
    public void testBindVariableLimit() throws Exception {
        // One factory reads with negative, positive and NULL limits, and with a negative one beyond
        // cairo.sql.max.negative.limit: only a negative LIMIT within it counts the rows above the scan, and a
        // read that counts none returns the rows of the filter, not the pairs of a counting read.
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 50);
        withPool(context -> {
            createJsonTable();
            bindVariableService.clear();
            bindVariableService.setLong(0, -3);
            try (RecordCursorFactory factory = select(JSON_SQL + " LIMIT $1", context)) {
                for (int i = 0; i < 2; i++) {
                    assertBoundRows(factory, context, -3, JSON_HEADER + "3\t3\n4\t4\n5\t5\n");
                    assertBoundRows(factory, context, 2, JSON_HEADER + "1\t1\n2\t2\n");
                    assertBoundRows(factory, context, Numbers.LONG_NULL, JSON_HEADER + "1\t1\n2\t2\n3\t3\n4\t4\n5\t5\n");
                    assertBoundRows(factory, context, -100, JSON_HEADER + "1\t1\n2\t2\n3\t3\n4\t4\n5\t5\n");
                    assertBoundRows(factory, context, -1, JSON_HEADER + "5\t5\n");
                }
            }
        });
    }

    @Test
    public void testConstantNonNegativeLimitSkipsFanOutCompilation() throws Exception {
        // Constant positive, zero, and NULL LIMITs never activate negative-LIMIT fan-out counting, so
        // SqlCodeGenerator must not compile AsyncFilterFanOut or per-worker UnnestFanOut copies for them,
        // while constant negative and bind-variable LIMITs still compile worker copies.
        withPool(context -> {
            createJsonTable();
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                context.setJitMode(jitMode);
                for (String limit : new String[]{"LIMIT 2", "LIMIT 0", "LIMIT NULL::LONG"}) {
                    try (RecordCursorFactory factory = select(JSON_SQL + " " + limit, context)) {
                        Assert.assertNull("expected no fan-out for " + limit, findScanAtom(factory).getFanOut());
                    }
                }
                assertRows(context, JSON_SQL + " LIMIT 2", JSON_HEADER + "1\t1\n2\t2\n");
                assertRows(context, JSON_SQL + " LIMIT 0", JSON_HEADER);
                assertRows(context, JSON_SQL + " LIMIT NULL::LONG", JSON_HEADER + "1\t1\n2\t2\n3\t3\n4\t4\n5\t5\n");

                try (RecordCursorFactory factory = select(JSON_SQL + " LIMIT -3", context)) {
                    Assert.assertNotNull(findScanAtom(factory).getFanOut());
                }
                bindVariableService.clear();
                bindVariableService.setLong(0, -3);
                try (RecordCursorFactory factory = select(JSON_SQL + " LIMIT $1", context)) {
                    Assert.assertNotNull(findScanAtom(factory).getFanOut());
                }
            }
        });
    }

    @Test
    public void testCopyFailsToCompile() throws Exception {
        // The code generator compiles the UNNEST expression for UNNEST itself and once more for each worker. A
        // copy that fails to compile fails the query, and the copies compiled before it free their functions.
        withPool(context -> {
            createJsonTable();
            final String sql = "SELECT t.id, u.v FROM tw t, UNNEST(CASE WHEN test_fault() THEN t.j END COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -3";
            TestFaultFunctionFactory.armCloseFailures();
            TestFaultFunctionFactory.disarm();
            try (RecordCursorFactory ignored = select(sql, context)) {
                Assert.assertEquals(1 + WORKER_COUNT, TestFaultFunctionFactory.created());
            }
            for (int failingCopy = 0; failingCopy < WORKER_COUNT; failingCopy++) {
                TestFaultFunctionFactory.armCloseFailures();
                TestFaultFunctionFactory.disarm();
                TestFaultFunctionFactory.armToFailAfterCompiles(1 + failingCopy);
                try {
                    select(sql, context).close();
                    Assert.fail("expected the copy " + failingCopy + " to fail");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "test_fault: injected compile failure");
                    Assert.assertEquals(sql.indexOf("test_fault()"), e.getPosition());
                } finally {
                    TestFaultFunctionFactory.disarm();
                }
                // the function of UNNEST and of every copy compiled before the failure are closed
                Assert.assertEquals(1 + failingCopy, TestFaultFunctionFactory.created());
                Assert.assertEquals(1 + failingCopy, TestFaultFunctionFactory.closeCalls());
            }
            TestFaultFunctionFactory.disarm();
            assertGatedRows(context, sql, JSON_HEADER + "3\t3\n4\t4\n5\t5\n");
        });
    }

    @Test
    public void testCopyFailsToCount() throws Exception {
        // A copy that fails while it counts the rows of a frame fails the query, releases its slot, and leaves
        // the factory ready for the next read.
        withPool(context -> {
            createJsonTable();
            final String sql = "SELECT t.id, u.v FROM tw t, UNNEST(CASE WHEN test_fault() THEN t.j END COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -3";
            try (RecordCursorFactory factory = select(sql, context)) {
                final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
                Assert.assertNotNull(fanOut);
                for (int calls : new int[]{0, 150, 1_000}) {
                    fanOut.getLocks().setTestAcquireLatch(new CountDownLatch(1));
                    TestFaultFunctionFactory.armToFailAfter(calls);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                        Assert.fail("expected the count to fail after " + calls + " rows");
                    } catch (Throwable e) {
                        TestUtils.assertContains(e.getMessage(), "test_fault: injected failure");
                    } finally {
                        TestFaultFunctionFactory.disarm();
                        fanOut.getLocks().setTestAcquireLatch(null);
                    }
                    Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                    assertGatedFactoryRows(factory, context, JSON_HEADER + "3\t3\n4\t4\n5\t5\n");
                }
            }
        });
    }

    @Test
    public void testCopyFailsToInit() throws Exception {
        // The read initializes the copies ahead of the function of UNNEST. A copy that fails to initialize fails
        // the read, and the factory reads again once it does not.
        withPool(context -> {
            createJsonTable();
            final String sql = "SELECT t.id, u.v FROM tw t, UNNEST(CASE WHEN test_fault() THEN t.j END COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -3";
            try (RecordCursorFactory factory = select(sql, context)) {
                for (int failingCopy = 0; failingCopy < WORKER_COUNT; failingCopy++) {
                    TestFaultFunctionFactory.armToFailAfterInits(failingCopy);
                    try (RecordCursor ignored = factory.getCursor(context)) {
                        Assert.fail("expected the copy " + failingCopy + " to fail to initialize");
                    } catch (Throwable e) {
                        TestUtils.assertContains(e.getMessage(), "test_fault: injected init failure");
                    } finally {
                        TestFaultFunctionFactory.disarm();
                    }
                    assertGatedFactoryRows(factory, context, JSON_HEADER + "3\t3\n4\t4\n5\t5\n");
                }
            }
        });
    }

    @Test
    public void testErrorOutsideLimitWindowMultiFrame() throws Exception {
        // Older rows in an earlier partition (dispatched concurrently behind the newest partition)
        // have incompatible array/matrix shapes for t.a * t.b, ARRAY[t.a, t.b], and matmul().
        // LIMIT -10 is satisfied by the newer partition alone, so out-of-window worker errors must
        // never fail the query or poison the newer frame; widening the LIMIT past the newer rows
        // must still report the exact error.
        withPool(context -> {
            createErrorMultiFrameTables();
            final String mulSql = "SELECT t.id, u.v FROM te t, UNNEST(t.a * t.b) u(v) WHERE t.x > 10";
            final String arraySql = "SELECT t.id, u.v FROM te t, UNNEST(ARRAY[t.a, t.b]) u(v) WHERE t.x > 10";
            final String matmulSql = "SELECT t.id, u.v FROM tm t, UNNEST(matmul(t.m, t.n)) u(v) WHERE t.x > 10";

            final String expectedMul = """
                    id\tv
                    10\t16.0
                    10\t27.0
                    11\t18.0
                    11\t30.0
                    12\t20.0
                    12\t33.0
                    13\t22.0
                    13\t36.0
                    14\t24.0
                    14\t39.0
                    """;
            final String expectedArray = """
                    id\tv
                    10\t[8.0,9.0]
                    10\t[2.0,3.0]
                    11\t[9.0,10.0]
                    11\t[2.0,3.0]
                    12\t[10.0,11.0]
                    12\t[2.0,3.0]
                    13\t[11.0,12.0]
                    13\t[2.0,3.0]
                    14\t[12.0,13.0]
                    14\t[2.0,3.0]
                    """;
            final String expectedMatmul = """
                    id\tv
                    5\t[7.0]
                    6\t[9.0]
                    7\t[11.0]
                    8\t[13.0]
                    9\t[15.0]
                    10\t[17.0]
                    11\t[19.0]
                    12\t[21.0]
                    13\t[23.0]
                    14\t[25.0]
                    """;

            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                context.setJitMode(jitMode);
                assertGatedRows(context, mulSql + " LIMIT -10", expectedMul);
                assertGatedRows(context, arraySql + " LIMIT -10", expectedArray);
                assertGatedRows(context, matmulSql + " LIMIT -10", expectedMatmul);
                for (int i = 0; i < 30; i++) {
                    assertRows(context, mulSql + " LIMIT -10", expectedMul);
                }
                for (int i = 0; i < 20; i++) {
                    assertRows(context, arraySql + " LIMIT -10", expectedArray);
                    assertRows(context, matmulSql + " LIMIT -10", expectedMatmul);
                }
                assertFails(context, mulSql + " LIMIT -25", "arrays have incompatible shapes [leftShape=[3], rightShape=[2]]");
                assertFails(context, arraySql + " LIMIT -25", "array shapes don't match");
                assertFails(context, matmulSql + " LIMIT -13", "left array row length doesn't match right array column length");
            }

            // Adding a newer empty-array partition forces Wave 1 to find 0 rows so Wave 2 dispatches
            // the valid partition and the older failing partition concurrently, exercising inter-frame
            // error deferral past the Wave-1 single-frame probe.
            execute("INSERT INTO te VALUES (100, 20, ARRAY[]::DOUBLE[], ARRAY[]::DOUBLE[], '2024-01-03T00:01:00.000000Z')");
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                context.setJitMode(jitMode);
                assertGatedRows(context, mulSql + " LIMIT -10", expectedMul);
                assertFails(context, mulSql + " LIMIT -25", "arrays have incompatible shapes [leftShape=[3], rightShape=[2]]");
            }
        });
    }

    @Test
    public void testErrorOutsideLimitWindowParquetPartitions() throws Exception {
        // Both multi-frame and partial-frame out-of-window UNNEST errors over Parquet partitions
        // must succeed when LIMIT -10 is met before the bad rows, and still throw when widened.
        withPool(context -> {
            createErrorMultiFrameTables();
            createErrorPartialFrameTable();
            execute("ALTER TABLE te CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'");
            execute("ALTER TABLE tp CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'");

            final String mulSql = "SELECT t.id, u.v FROM te t, UNNEST(t.a * t.b) u(v) WHERE t.x > 10";
            final String partialSql = "SELECT t.id, u.v FROM tp t, UNNEST(t.a * t.b) u(v) WHERE t.x > 10";
            final String expectedMul = """
                    id\tv
                    10\t16.0
                    10\t27.0
                    11\t18.0
                    11\t30.0
                    12\t20.0
                    12\t33.0
                    13\t22.0
                    13\t36.0
                    14\t24.0
                    14\t39.0
                    """;
            final String expectedPartial = """
                    id\tv
                    7\t14.0
                    8\t16.0
                    9\t18.0
                    10\t20.0
                    11\t22.0
                    12\t24.0
                    13\t26.0
                    14\t28.0
                    15\t30.0
                    16\t32.0
                    """;

            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                context.setJitMode(jitMode);
                assertGatedRows(context, mulSql + " LIMIT -10", expectedMul);
                assertGatedRows(context, partialSql + " LIMIT -10", expectedPartial);
                for (int i = 0; i < 10; i++) {
                    assertRows(context, mulSql + " LIMIT -10", expectedMul);
                    assertRows(context, partialSql + " LIMIT -10", expectedPartial);
                }
                assertFails(context, mulSql + " LIMIT -25", "arrays have incompatible shapes [leftShape=[3], rightShape=[2]]");
                assertFails(context, partialSql + " LIMIT -13", "arrays have incompatible shapes [leftShape=[3], rightShape=[2]]");
            }
        });
    }

    @Test
    public void testErrorOutsideLimitWindowPartialFrame() throws Exception {
        // Frame 0 (Day 2) has 6 compatible 1-element rows; Frame 1 (Day 1) has 2 older failing
        // rows, empty/NULL rows, and 6 newer compatible rows. Counting Frame 1 independently up to
        // rowLimit=10 reaches the failing older rows, but Frame 0 + the 4 newest rows of Frame 1
        // already satisfy LIMIT -10. Must succeed on 4 workers, and still fail when widened to
        // LIMIT -13.
        final String partialSql = "SELECT t.id, u.v FROM tp t, UNNEST(t.a * t.b) u(v) WHERE t.x > 10";
        final String expectedPartial = """
                id\tv
                7\t14.0
                8\t16.0
                9\t18.0
                10\t20.0
                11\t22.0
                12\t24.0
                13\t26.0
                14\t28.0
                15\t30.0
                16\t32.0
                """;
        withPool(context -> {
            createErrorPartialFrameTable();
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                context.setJitMode(jitMode);
                assertGatedRows(context, partialSql + " LIMIT -10", expectedPartial);
                for (int i = 0; i < 20; i++) {
                    assertRows(context, partialSql + " LIMIT -10", expectedPartial);
                }
                assertFails(context, partialSql + " LIMIT -13", "arrays have incompatible shapes [leftShape=[3], rightShape=[2]]");
            }
        });
    }

    @Test
    public void testErrorOutsideLimitWindowPartialFrameConcurrentWave() throws Exception {
        // Partition 2024-01-03 (task 0) has an empty array so Wave 1 yields 0 rows and keeps
        // remainingRowLimit=10. Wave 2 dispatches Day 2 (task 1, 6 valid rows) and Day 1 (task 2,
        // 6 valid newer rows followed by 2 failing older rows) concurrently. Deterministic hooks
        // force task 2 to record its deferred error before task 1 is collected, so when the active
        // sequence advances to task 2, nextReduced() must deliver task 2's valid prefix rows
        // instead of throwing the deferred error immediately.
        final String partialSql = "SELECT t.id, u.v FROM tp t, UNNEST(t.a * t.b) u(v) WHERE t.x > 10";
        final String expectedPartial = """
                id\tv
                7\t14.0
                8\t16.0
                9\t18.0
                10\t20.0
                11\t22.0
                12\t24.0
                13\t26.0
                14\t28.0
                15\t30.0
                16\t32.0
                """;
        withPool(context -> {
            createErrorPartialFrameTable();
            execute("INSERT INTO tp VALUES (100, 20, ARRAY[]::DOUBLE[], ARRAY[]::DOUBLE[], '2024-01-03T00:01:00.000000Z')");
            final AtomicBoolean isWaitingForTask2Error = new AtomicBoolean();
            final AtomicBoolean isTask2ErrorRecorded = new AtomicBoolean();
            PageFrameSequence.setPerFrameErrorHookForTesting(taskIndex -> {
                if (taskIndex == 2) {
                    isTask2ErrorRecorded.set(true);
                }
            });
            PageFrameSequence.setReducedCheckHookForTesting(taskIndex -> {
                if (taskIndex == 1 && isWaitingForTask2Error.get()) {
                    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
                    while (!isTask2ErrorRecorded.get()) {
                        if (System.nanoTime() > deadline) {
                            throw new AssertionError("task 2 did not record deferred error before task 1 collection");
                        }
                        Os.pause();
                    }
                }
            });
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    context.setJitMode(jitMode);
                    isTask2ErrorRecorded.set(false);
                    isWaitingForTask2Error.set(true);
                    try {
                        assertRows(context, partialSql + " LIMIT -10", expectedPartial);
                    } finally {
                        isWaitingForTask2Error.set(false);
                    }
                    Assert.assertTrue("expected task 2 deferred error to be recorded during Wave 2", isTask2ErrorRecorded.get());
                    assertFails(context, partialSql + " LIMIT -13", "arrays have incompatible shapes [leftShape=[3], rightShape=[2]]");
                }
            } finally {
                PageFrameSequence.setReducedCheckHookForTesting(null);
                PageFrameSequence.setPerFrameErrorHookForTesting(null);
            }
        });
    }

    @Test
    public void testErrorOutsideLimitWindowPartialFrameSingleWorker() throws Exception {
        // Zero speculative dispatch (1 worker, dispatchLimit = 1): exercises local reduction of
        // Frame 1 after Frame 0 already yielded 6 rows.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
        final String partialSql = "SELECT t.id, u.v FROM tp t, UNNEST(t.a * t.b) u(v) WHERE t.x > 10";
        final String expectedPartial = """
                id\tv
                7\t14.0
                8\t16.0
                9\t18.0
                10\t20.0
                11\t22.0
                12\t24.0
                13\t26.0
                14\t28.0
                15\t30.0
                16\t32.0
                """;
        assertMemoryLeak(() -> {
            createErrorPartialFrameTable();
            try (SqlExecutionContextImpl singleContext = new SqlExecutionContextImpl(engine, 1)
                    .with(AllowAllSecurityContext.INSTANCE, bindVariableService, null, -1, null)) {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    singleContext.setJitMode(jitMode);
                    assertRows(singleContext, partialSql + " LIMIT -10", expectedPartial);
                    assertFails(singleContext, partialSql + " LIMIT -13", "arrays have incompatible shapes [leftShape=[3], rightShape=[2]]");
                }
            }
        });
    }

    @Test
    public void testForeignQueryThreadCounts() throws Exception {
        // No worker runs, and the owner of query A waits until a thread takes a copy of A, so the frames of A wait
        // in the reduce queue until the query thread of query B steals them, as it waits for its own frames: B
        // counts the rows of A with a copy of A, not with the fan-out of A, which only the owner of A reads.
        assertMemoryLeak(() -> {
            createJsonTable();
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                try (
                        SqlExecutionContextImpl contextA = newContext();
                        SqlExecutionContextImpl contextB = newContext()
                ) {
                    contextA.setJitMode(jitMode);
                    contextB.setJitMode(jitMode);
                    try (
                            RecordCursorFactory factoryA = select(JSON_SQL + " LIMIT -3", contextA);
                            RecordCursorFactory factoryB = select(JSON_SQL + " LIMIT -2", contextB)
                    ) {
                        final AsyncFilterFanOut fanOutA = findScanAtom(factoryA).getFanOut();
                        Assert.assertNotNull(fanOutA);
                        ownerWaiting = new CountDownLatch(1);
                        fanOutA.getLocks().setTestAcquireLatch(new CountDownLatch(1));
                        final AtomicReference<Throwable> failure = new AtomicReference<>();
                        final StringBuilder idsA = new StringBuilder();
                        final Thread threadA = new Thread(() -> {
                            try (RecordCursor cursor = factoryA.getCursor(contextA)) {
                                while (cursor.hasNext()) {
                                    idsA.append(cursor.getRecord().getInt(0)).append(',');
                                }
                            } catch (Throwable th) {
                                failure.set(th);
                            } finally {
                                Path.clearThreadLocals();
                            }
                        });
                        try {
                            threadA.start();
                            Assert.assertTrue(ownerWaiting.await(30, TimeUnit.SECONDS));
                            try (RecordCursor cursor = factoryB.getCursor(contextB)) {
                                assertCursorTwoPass(JSON_HEADER + "4\t4\n5\t5\n", cursor, factoryB.getMetadata());
                            }
                            threadA.join();
                        } finally {
                            fanOutA.getLocks().setTestAcquireLatch(null);
                            ownerWaiting = null;
                            threadA.join();
                        }
                        if (failure.get() != null) {
                            throw new AssertionError(failure.get());
                        }
                        Assert.assertEquals("3,4,5,", idsA.toString());
                        Assert.assertTrue(fanOutA.getWorkerCountedRowCount() > 0);
                        Assert.assertEquals(0, fanOutA.getLocks().getAcquiredSlotCount());
                    }
                }
            }
        });
    }

    @Test
    public void testFuzzAgainstModel() throws Exception {
        // JSON documents and arrays of zero to three elements, NULL in one row of five, empty arrays written as
        // [] and [ ], a NULL x in one row of ten; a model of the table gives the rows of every LIMIT, through the
        // JIT and the Java filter, over page frames of random size
        final Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1 + rnd.nextInt(8));
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 8 + rnd.nextInt(120));
        withPool(context -> {
            for (int iteration = 0; iteration < 10; iteration++) {
                context.setJitMode(rnd.nextBoolean() ? SqlJitMode.JIT_MODE_ENABLED : SqlJitMode.JIT_MODE_DISABLED);
                execute("DROP TABLE IF EXISTS tf");
                execute("CREATE TABLE tf (x INT, arr DOUBLE[], j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                final int rowCount = 1 + rnd.nextInt(1_000);
                final int threshold = rnd.nextInt(10);
                final StringBuilder insert = new StringBuilder("INSERT INTO tf VALUES ");
                final StringBuilder expectedArray = new StringBuilder();
                final StringBuilder expectedJson = new StringBuilder();
                final int[] expectedRowStarts = new int[rowCount * 3 + 1];
                final int[] expectedJsonRowStarts = new int[rowCount * 3 + 1];
                int expectedRowCount = 0;
                for (int r = 0; r < rowCount; r++) {
                    final boolean isNullX = rnd.nextInt(10) == 0;
                    final int x = rnd.nextInt(15);
                    final boolean isNull = rnd.nextInt(5) == 0;
                    final int len = rnd.nextInt(4);
                    if (r > 0) {
                        insert.append(',');
                    }
                    insert.append('(').append(isNullX ? "NULL" : Integer.toString(x)).append(',');
                    final StringBuilder json = new StringBuilder();
                    if (isNull) {
                        insert.append("NULL,NULL");
                    } else {
                        insert.append("ARRAY[");
                        json.append(len == 0 && rnd.nextBoolean() ? "[ " : "[");
                        for (int e = 0; e < len; e++) {
                            if (e > 0) {
                                insert.append(',');
                                json.append(',');
                            }
                            insert.append(r).append(".5");
                            json.append(r);
                        }
                        insert.append(']');
                        if (len == 0) {
                            insert.append("::DOUBLE[]");
                        }
                        json.append(']');
                        insert.append(",'").append(json).append('\'');
                    }
                    // one row an hour, so the table spans several DAY partitions
                    insert.append(',').append((long) r * 3_600_000_000L).append("::TIMESTAMP)");
                    if (!isNullX && x > threshold && !isNull) {
                        for (int e = 0; e < len; e++) {
                            expectedRowStarts[expectedRowCount] = expectedArray.length();
                            expectedJsonRowStarts[expectedRowCount] = expectedJson.length();
                            expectedRowCount++;
                            expectedArray.append(x).append('\t').append(r).append(".5\n");
                            expectedJson.append(x).append('\t').append(r).append('\n');
                        }
                    }
                }
                expectedRowStarts[expectedRowCount] = expectedArray.length();
                expectedJsonRowStarts[expectedRowCount] = expectedJson.length();
                execute(insert);
                final String arraySql = "SELECT t.x, u.val FROM tf t, UNNEST(t.arr) u(val) WHERE t.x > " + threshold;
                final String jsonSql = "SELECT t.x, u.v FROM tf t, UNNEST(t.j COLUMNS(v INT)) u WHERE t.x > " + threshold;
                for (int k = 0; k < 4; k++) {
                    final int n = 1 + rnd.nextInt(expectedRowCount + 3);
                    final int from = Math.max(0, expectedRowCount - n);
                    assertRows(context, arraySql + " LIMIT -" + n, "x\tval\n" + expectedArray.substring(expectedRowStarts[from], expectedRowStarts[expectedRowCount]));
                    assertRows(context, jsonSql + " LIMIT -" + n, "x\tv\n" + expectedJson.substring(expectedJsonRowStarts[from], expectedJsonRowStarts[expectedRowCount]));
                }
            }
        });
    }

    @Test
    public void testJsonExtractNegativeLimitAllocatesLazilyAndBounded() throws Exception {
        // Per-worker VARCHAR json_extract() copies must not allocate 1 MiB / 2 MiB output sinks
        // at compile time or getCursor() time, must size stateA lazily to the input document
        // without ever opening unused stateB, and must deflate back to 0 on cursor close.
        withPool(context -> {
            execute("""
                    CREATE TABLE tj AS (
                        SELECT x::INT id, x::INT x,
                            CASE WHEN x <= 5 THEN '{"items":[' || x || ']}' ELSE '{"items":[]}' END::VARCHAR j,
                            timestamp_sequence('2024-01-01', 864_000_000L) ts
                        FROM long_sequence(2_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String sql = "SELECT t.id, u.v FROM tj t CROSS JOIN UNNEST(json_extract(t.j, '$.items') COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -3";
            final String expected = JSON_HEADER + "3\t3\n4\t4\n5\t5\n";

            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                context.setJitMode(jitMode);
                final long sinkBeforeCompile = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                try (RecordCursorFactory factory = select(sql, context)) {
                    final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
                    Assert.assertNotNull(fanOut);
                    // Only JsonUnnestSource's column name sink (32 B) is allocated at compile time;
                    // JsonExtractFunction copies allocate 0 bytes of output sink memory.
                    Assert.assertTrue(
                            "unexpected compile-time UTF8 sink bytes=" + (Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBeforeCompile),
                            Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBeforeCompile <= 64
                    );

                    final long defAfterCompile = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                    final long sinkAfterCompile = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);

                    for (int run = 0; run < 2; run++) {
                        fanOut.getLocks().setTestAcquireLatch(new CountDownLatch(1));
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            // Before reading any row, only the tiny JSON pointer sinks (1 + WORKER_COUNT) exist,
                            // never (1 + WORKER_COUNT) * 2 MiB of pre-allocated output sinks.
                            final long sinkAtOpen = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkAfterCompile;
                            Assert.assertTrue("expected small sink delta at open, got=" + sinkAtOpen, sinkAtOpen > 0 && sinkAtOpen < 4 * 1024);

                            assertCursorTwoPass(expected, cursor, factory.getMetadata());

                            // Even after workers scanned 2,000 rows, live sinks stay sized to the small JSON docs.
                            final long sinkAtScanEnd = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkAfterCompile;
                            Assert.assertTrue("expected bounded live sink bytes, got=" + sinkAtScanEnd, sinkAtScanEnd > 0 && sinkAtScanEnd < 64 * 1024);
                        } finally {
                            fanOut.getLocks().setTestAcquireLatch(null);
                        }
                        Assert.assertTrue(fanOut.getWorkerCountedRowCount() > 0);
                        Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defAfterCompile);
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkAfterCompile);
                    }
                }
            }
        });
    }

    @Test
    public void testJsonExtractNegativeLimitChargesMemoryTracker() throws Exception {
        // Per-worker and owner JsonExtractFunction buffers (SimdJsonParser, jsonSink, destUtf8Sink)
        // must charge the active per-query MemoryTracker so cairo.query.memory.limit.bytes bounds
        // large JSON documents even when the extracted array handed to JsonUnnestSource is tiny.
        withPool(context -> {
            final int docSize = 4 * 1024 * 1024;
            final StringBuilder sb = new StringBuilder(docSize + 64);
            sb.append("{\"rows\":[");
            final String item = "{\"k\":1,\"v\":\"ab\"}";
            for (int i = 0; sb.length() + item.length() + 30 < docSize; i++) {
                if (i > 0) {
                    sb.append(',');
                }
                sb.append(item);
            }
            sb.append("],\"a\":[1,2,3]}");
            final Utf8String largeDoc = new Utf8String(sb.toString());

            execute("CREATE TABLE tj_mem (x INT, d VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final TableToken token = engine.verifyTableName("tj_mem");
            final long baseDay = 1_704_067_200_000_000L;
            try (TableWriter writer = engine.getWriter(token, "test-json-extract-memory-tracker")) {
                for (int p = 0; p < 16; p++) {
                    final long dayTs = baseDay + p * 86_400_000_000L;
                    for (int r = 0; r < 2; r++) {
                        final TableWriter.Row row = writer.newRow(dayTs + r * 1_000L);
                        row.putInt(0, p * 10 + r + 1);
                        row.putVarchar(1, largeDoc);
                        row.append();
                    }
                }
                writer.commit();
            }

            final String expected = """
                    x\tv
                    152\t1
                    152\t2
                    152\t3
                    """;
            final String[] queries = {
                    "SELECT t.x, u.v FROM tj_mem t, UNNEST(json_extract(t.d, '$.a') COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -3",
                    "SELECT t.x, u.v FROM tj_mem t, UNNEST(CASE WHEN t.x > 0 THEN json_extract(t.d, '$.a') ELSE '[]' END COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -3"
            };

            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                context.setJitMode(jitMode);
                final String filterName = jitMode == SqlJitMode.JIT_MODE_ENABLED ? "Async JIT Filter" : "Async Filter";
                for (String sql : queries) {
                    assertQuery(sql)
                            .withContext(context)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .sizeMayVary()
                            .withPlan(
                                    "Limit value: -3 skip-rows: baseRows-3 take-rows-max: 3\n"
                                            + "    SelectedRecord\n"
                                            + "        Unnest\n"
                                            + "          columns: [v]\n"
                                            + "            " + filterName + " workers: 4\n"
                                            + "              fan-out limit: 3\n"
                                            + "              filter: 0<x\n"
                                            + "                PageFrame\n"
                                            + "                    Row backward scan\n"
                                            + "                    Frame backward scan on: tj_mem\n"
                            )
                            .returns(expected);

                    try (RecordCursorFactory factory = select(sql, context)) {
                        final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
                        Assert.assertNotNull(fanOut);
                        final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                        final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);

                        // Unlimited run charges per-worker and owner JsonExtractFunction buffers to MemoryTracker
                        // and deflates cleanly to 0 on cursor close.
                        fanOut.getLocks().setTestAcquireLatch(new CountDownLatch(1));
                        long usedWhileOpen;
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            assertCursorTwoPass(expected, cursor, factory.getMetadata());
                            final MemoryTracker tracker = context.getMemoryTracker();
                            Assert.assertNotNull(tracker);
                            usedWhileOpen = tracker.getUsed();
                        } finally {
                            fanOut.getLocks().setTestAcquireLatch(null);
                        }
                        Assert.assertTrue("expected JsonExtractFunction buffers charged to MemoryTracker, used=" + usedWhileOpen, usedWhileOpen > 20L * 1024 * 1024);
                        Assert.assertTrue(fanOut.getWorkerCountedRowCount() > 0);
                        Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);

                        // A 1 MiB per-query memory limit must reject the 4 MiB JSON extraction cleanly,
                        // release worker locks, deflate buffers, and leave the cached factory reusable.
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576L);
                        fanOut.getLocks().setTestAcquireLatch(new CountDownLatch(1));
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            //noinspection StatementWithEmptyBody
                            while (cursor.hasNext()) {
                            }
                            Assert.fail("expected query memory limit exceeded");
                        } catch (CairoException e) {
                            Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        } finally {
                            fanOut.getLocks().setTestAcquireLatch(null);
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                        }
                        Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);

                        // Lifting the limit lets the same cached factory succeed and recycles the tracker at used == 0.
                        assertGatedFactoryRows(factory, context, expected);
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                    }
                }
            }
        });
    }

    @Test
    public void testJsonExtractNegativeLimitDeflatesAfterCursorClose() throws Exception {
        withPool(context -> {
            final int elements = 20_000;
            final StringBuilder sb = new StringBuilder(600_000);
            sb.append("{\"items\":[");
            for (int i = 0; i < elements; i++) {
                if (i > 0) {
                    sb.append(',');
                }
                sb.append("{\"a\":").append(i).append(",\"s\":\"abcde\"}");
            }
            sb.append("]}");
            createLargeJsonTable(new Utf8String(sb.toString()));

            final String sql = "SELECT t.x, u.a, u.s FROM tl t CROSS JOIN UNNEST(json_extract(t.j, '$.items') COLUMNS(a INT, s VARCHAR)) u WHERE t.x > 0 LIMIT -5";
            final String expected = """
                    x\ta\ts
                    1600\t19995\tabcde
                    1600\t19996\tabcde
                    1600\t19997\tabcde
                    1600\t19998\tabcde
                    1600\t19999\tabcde
                    """;
            try (RecordCursorFactory factory = select(sql, context)) {
                final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                for (int run = 0; run < 2; run++) {
                    assertGatedFactoryRows(factory, context, expected);
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                }
            }
        });
    }

    @Test
    public void testJsonExtractNegativeLimitDeflatesOversizedBuffersBetweenFrames() throws Exception {
        // Wave 1 probes Frame 0 alone (currentDispatchLimit == 1), inflating json_extract() to
        // ~25 MiB (20 MiB SimdJsonParser + 4 MiB jsonSink + 1 MiB destUtf8Sink) for a 4 MiB doc.
        // Frame 1 is a Parquet partition whose filter() decode needs ~6 MiB and yields 0 UNNEST rows.
        // Under a 28 MiB limit, per-frame deflation keeps Wave 1 (25 MiB), Wave 2 (~6 MiB), and final
        // owner extraction (25 MiB) under 28 MiB.
        withPool(context -> {
            createNativeAndParquetBigJsonTable(
                    "t_json_extract_deflate",
                    new Utf8String("{\"a\":[10]}"),
                    new Utf8String("{\"a\":[]}"),
                    makeJsonObjectWithTinyArray(30, 4 * 1024 * 1024 - 128)
            );
            final String sql = "SELECT t.x, u.v, length(t.pad) pad_len FROM t_json_extract_deflate t CROSS JOIN UNNEST(json_extract(t.doc, '$.a') COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -2";
            assertNegativeLimitDeflatesAcrossParquetFrame(context, sql);
        });
    }

    @Test
    public void testJsonExtractRuntimeConstEqSurvivesPerFrameDeflation() throws Exception {
        // EqVarcharFunctionFactory.HalfRuntimeConstFunc must copy right.getVarcharA(null) into its
        // own sink rather than aliasing JsonExtractFunction's destUtf8Sink, which per-frame buffer
        // deflation closes (impl = 0L) between frames.
        withPool(context -> {
            final long baseDay = 1_704_067_200_000_000L;
            final long dayMicros = 86_400_000_000L;
            final String bigVal = "b".repeat(66 * 1024);
            execute("CREATE TABLE t_rt_eq (x INT, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableWriter writer = engine.getWriter(engine.verifyTableName("t_rt_eq"), "t_rt_eq")) {
                final String[] vals = {"foo", "", "日本語🚀", null, bigVal, "foo", "other", "foo", "other", "foo", "other", "foo"};
                for (int i = 0; i < vals.length; i++) {
                    final TableWriter.Row row = writer.newRow(baseDay + i * dayMicros);
                    row.putInt(0, i + 1);
                    if (vals[i] != null) {
                        row.putVarchar(1, new Utf8String(vals[i]));
                    }
                    row.append();
                }
                writer.commit();
            }

            final String parallelEqSql = "SELECT t.x, u.e FROM t_rt_eq t CROSS JOIN UNNEST(CASE WHEN t.v = json_extract($1, '$.a') THEN ARRAY[10.0] ELSE ARRAY[20.0] END) AS u(e) WHERE t.x > 0 LIMIT -12";
            final String ownerSeqNeqSql = "SELECT t.x, u.v FROM t_rt_eq t CROSS JOIN UNNEST(CASE WHEN (SELECT max(x) FROM t_rt_eq) > 0 AND t.v != json_extract($1, '$.a') THEN '[1]'::VARCHAR ELSE '[2]'::VARCHAR END COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -1";
            final String exactBoundaryJson = makeJsonObjectWithStringValue("foo", 65_473);
            final String emptyValJson = makeJsonObjectWithStringValue("", 70 * 1024);
            final String utf8ValJson = makeJsonObjectWithStringValue("日本語🚀", 70 * 1024);
            final String missingKeyJson = "{\"other\":1,\"p\":\"" + "p".repeat(70 * 1024) + "\"}";
            final String largeExtractedValJson = "{\"a\":\"" + bigVal + "\"}";
            final String unlimitedTriggerJson = makeJsonObjectWithStringValue("foo", 2_500 * 1024);

            final String expectedFoo = """
                    x\te
                    1\t10.0
                    2\t20.0
                    3\t20.0
                    4\t20.0
                    5\t20.0
                    6\t10.0
                    7\t20.0
                    8\t10.0
                    9\t20.0
                    10\t10.0
                    11\t20.0
                    12\t10.0
                    """;

            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                context.setJitMode(jitMode);
                try (RecordCursorFactory factory = select(parallelEqSql, context)) {
                    Assert.assertNotNull(findScanAtom(factory).getFanOut());

                    // Under an 8 MiB memory limit (64 KiB floor at 4 workers), exact boundary 65,473 B
                    // triggers destUtf8Sink deflation between frames.
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L * 1024 * 1024);
                    try {
                        bindVariableService.clear();
                        bindVariableService.setVarchar(0, new Utf8String(exactBoundaryJson));
                        assertGatedFactoryRows(factory, context, expectedFoo);

                        bindVariableService.clear();
                        bindVariableService.setVarchar(0, new Utf8String(emptyValJson));
                        assertGatedFactoryRows(factory, context, """
                                x\te
                                1\t20.0
                                2\t10.0
                                3\t20.0
                                4\t20.0
                                5\t20.0
                                6\t20.0
                                7\t20.0
                                8\t20.0
                                9\t20.0
                                10\t20.0
                                11\t20.0
                                12\t20.0
                                """);

                        bindVariableService.clear();
                        bindVariableService.setVarchar(0, new Utf8String(utf8ValJson));
                        assertGatedFactoryRows(factory, context, """
                                x\te
                                1\t20.0
                                2\t20.0
                                3\t10.0
                                4\t20.0
                                5\t20.0
                                6\t20.0
                                7\t20.0
                                8\t20.0
                                9\t20.0
                                10\t20.0
                                11\t20.0
                                12\t20.0
                                """);

                        bindVariableService.clear();
                        bindVariableService.setVarchar(0, new Utf8String(missingKeyJson));
                        assertGatedFactoryRows(factory, context, """
                                x\te
                                1\t20.0
                                2\t20.0
                                3\t20.0
                                4\t10.0
                                5\t20.0
                                6\t20.0
                                7\t20.0
                                8\t20.0
                                9\t20.0
                                10\t20.0
                                11\t20.0
                                12\t20.0
                                """);

                        // Extracted string itself > 64 KiB exercises HalfRuntimeConstFunc.cursorClosed() capacity reset.
                        bindVariableService.clear();
                        bindVariableService.setVarchar(0, new Utf8String(largeExtractedValJson));
                        assertGatedFactoryRows(factory, context, """
                                x\te
                                1\t20.0
                                2\t20.0
                                3\t20.0
                                4\t20.0
                                5\t10.0
                                6\t20.0
                                7\t20.0
                                8\t20.0
                                9\t20.0
                                10\t20.0
                                11\t20.0
                                12\t20.0
                                """);
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                    }

                    // Under default unlimited mode (2 MiB cap), raising the string buffer max above 2 MiB
                    // ensures a 2.5 MiB JSON bind parameter genuinely inflates and deflates destUtf8Sink.
                    setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 4 * 1024 * 1024);
                    try (RecordCursorFactory unlimitedFactory = select(parallelEqSql, context)) {
                        Assert.assertNotNull(findScanAtom(unlimitedFactory).getFanOut());
                        bindVariableService.clear();
                        bindVariableService.setVarchar(0, new Utf8String(unlimitedTriggerJson));
                        assertGatedFactoryRows(unlimitedFactory, context, expectedFoo);
                    } finally {
                        setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 1024 * 1024);
                    }
                }

                // Owner-sequential path (subquery forces workerFanOut == null) with != on 1 row.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L * 1024 * 1024);
                try (RecordCursorFactory factory = select(ownerSeqNeqSql, context)) {
                    Assert.assertNull(findScanAtom(factory).getFanOut());
                    bindVariableService.clear();
                    bindVariableService.setVarchar(0, new Utf8String(exactBoundaryJson));
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        assertCursorTwoPass("x\tv\n12\t2\n", cursor, factory.getMetadata());
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }
            }
            bindVariableService.clear();
        });
    }

    @Test
    public void testJsonExtractWrappedAndOwnerSequentialDeflatesOversizedBuffersBetweenFrames() throws Exception {
        // Composite wrappers (Unary/Binary/Ternary/MultiArg) must forward per-frame oversized buffer
        // deflation to nested json_extract() calls, and sequential owner counting (when a subquery
        // disables per-worker fan-out copies) must deflate ownerFanOut between frames as well.
        withPool(context -> {
            createNativeAndParquetBigJsonTable(
                    "t_json_wrap_deflate",
                    new Utf8String("{\"a\":[10]}"),
                    new Utf8String("{\"a\":[]}"),
                    makeJsonObjectWithTinyArray(30, 4 * 1024 * 1024 - 128)
            );

            final String expected = """
                    x\tv\tpad_len
                    1\t10\t0
                    3\t30\t0
                    """;
            final String[] parallelWrappedQueries = {
                    "SELECT t.x, u.v, length(t.pad) pad_len FROM t_json_wrap_deflate t CROSS JOIN UNNEST(CASE WHEN t.x > 0 THEN json_extract(t.doc, '$.a') ELSE '[]' END COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -2",
                    "SELECT t.x, u.v, length(t.pad) pad_len FROM t_json_wrap_deflate t CROSS JOIN UNNEST(coalesce(json_extract(t.doc, '$.a'), '[]') COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -2",
                    "SELECT t.x, u.v, length(t.pad) pad_len FROM t_json_wrap_deflate t CROSS JOIN UNNEST(replace(json_extract(t.doc, '$.a'), '30', '30')::VARCHAR COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -2",
                    "SELECT t.x, u.v, length(t.pad) pad_len FROM t_json_wrap_deflate t CROSS JOIN UNNEST(trim(json_extract(t.doc, '$.a')) COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -2"
            };
            final String ownerSequentialSql = "SELECT t.x, u.v, length(t.pad) pad_len FROM t_json_wrap_deflate t CROSS JOIN UNNEST(CASE WHEN (SELECT max(x) FROM t_json_wrap_deflate) > 0 THEN json_extract(t.doc, '$.a') ELSE '[]' END COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -2";

            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 28L * 1024 * 1024);
            try {
                for (String sql : parallelWrappedQueries) {
                    try (RecordCursorFactory factory = select(sql, context)) {
                        Assert.assertNotNull(sql, findScanAtom(factory).getFanOut());
                        assertGatedFactoryRows(factory, context, expected);
                    }
                }
                // Subquery forces owner-only sequential collectFanOutRows() (workerFanOut == null).
                try (RecordCursorFactory factory = select(ownerSequentialSql, context)) {
                    Assert.assertNull(findScanAtom(factory).getFanOut());
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        assertCursorTwoPass(expected, cursor, factory.getMetadata());
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
            }

            // Owner counting of empty-array 4 MiB frames must deflate buffers above the active cap
            // before cursor close: > 2 MiB (parser + 4 MiB jsonSink) under default limit = 0, and
            // > 179.2 KiB (including 1 MiB destUtf8Sink) under a 28 MiB query memory limit (4 workers).
            final long baseDay = 1_704_067_200_000_000L;
            final long dayMicros = 86_400_000_000L;
            execute("CREATE TABLE t_json_empty_big (x INT, doc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final Utf8String emptyBigDoc = new Utf8String("{\"a\":[],\"pad\":\"" + "p".repeat(4 * 1024 * 1024 - 128) + "\"}");
            try (TableWriter writer = engine.getWriter(engine.verifyTableName("t_json_empty_big"), "t_json_empty_big")) {
                for (int d = 0; d < 2; d++) {
                    final TableWriter.Row row = writer.newRow(baseDay + d * dayMicros);
                    row.putInt(0, d + 1);
                    row.putVarchar(1, emptyBigDoc);
                    row.append();
                }
                writer.commit();
            }
            final String emptyOwnerSql = "SELECT t.x, u.v FROM t_json_empty_big t CROSS JOIN UNNEST(CASE WHEN (SELECT max(x) FROM t_json_empty_big) > 0 THEN json_extract(t.doc, '$.a') ELSE '[]' END COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -2";
            final long openBefore = SimdJsonParser.getOpenCount();
            final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
            try (RecordCursorFactory factory = select(emptyOwnerSql, context)) {
                Assert.assertNull(findScanAtom(factory).getFanOut());

                // Default limit = 0 (2 MiB cap): 20 MiB parser and 4 MiB jsonSink deflate; 1 MiB destUtf8Sink stays within cap.
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertFalse(cursor.hasNext());
                    Assert.assertEquals(openBefore, SimdJsonParser.getOpenCount());
                    final long sinkDelta = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore;
                    Assert.assertTrue(
                            "expected 4 MiB jsonSink deflated and 1 MiB destUtf8Sink warm under limit=0, delta=" + sinkDelta,
                            sinkDelta >= 1024 * 1024L && sinkDelta <= 1024 * 1024L + 4096L
                    );
                }

                // Active 28 MiB limit (~179.2 KiB cap at 4 workers): 1 MiB destUtf8Sink also deflates while cursor is open.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 28L * 1024 * 1024);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertFalse(cursor.hasNext());
                    Assert.assertEquals(openBefore, SimdJsonParser.getOpenCount());
                    final long sinkDelta = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore;
                    Assert.assertTrue("expected all oversized sinks deflated under limit, delta=" + sinkDelta, sinkDelta < 4096L);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }
            }
            Assert.assertEquals(openBefore, SimdJsonParser.getOpenCount());
        });
    }

    @Test
    public void testJsonExtractWrappedInMultiArgFunctionDeflatesAfterCursorClose() throws Exception {
        // MultiArgFunction wrappers (CASE, 3-arg coalesce, ARRAY[...]) must forward cursorClosed()
        // to nested JsonExtractFunction instances on both the owner and per-worker fan-out copies so
        // no cursor-scoped JSON sinks remain pinned across executions of a cached factory.
        withPool(context -> {
            execute("""
                    CREATE TABLE tmw AS (
                        SELECT x::INT id, x::INT x,
                            CASE WHEN x <= 5 THEN '{"items":[' || x || '],"ts":"2024-01-01T00:00:0' || x || '.000000Z"}'
                                 ELSE '{"items":[],"ts":"2024-01-01T00:00:00.000000Z"}' END::VARCHAR j,
                            timestamp_sequence('2024-01-01', 864_000_000L) ts
                        FROM long_sequence(2_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String[] jsonQueries = {
                    "SELECT t.id, u.v FROM tmw t CROSS JOIN UNNEST(CASE WHEN t.x > 0 THEN json_extract(t.j, '$.items') ELSE '[]' END COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -3",
                    "SELECT t.id, u.v FROM tmw t CROSS JOIN UNNEST(coalesce(json_extract(t.j, '$.missing'), json_extract(t.j, '$.items'), '[]') COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -3"
            };
            final String expectedJson = JSON_HEADER + "3\t3\n4\t4\n5\t5\n";

            for (String sql : jsonQueries) {
                try (RecordCursorFactory factory = select(sql, context)) {
                    final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
                    Assert.assertNotNull(fanOut);
                    final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                    final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                    for (int run = 0; run < 2; run++) {
                        assertGatedFactoryRows(factory, context, expectedJson);
                        Assert.assertTrue(fanOut.getWorkerCountedRowCount() > 0);
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                    }
                }
            }

            // Typed TIMESTAMP json_extract() inside ARRAY[...] (FunctionArrayFunction implements MultiArgFunction).
            final String arraySql = "SELECT t.id, u.v FROM tmw t CROSS JOIN UNNEST(CASE WHEN t.id <= 5 THEN ARRAY[json_extract(t.j, '$.ts')::timestamp::double] ELSE ARRAY[]::DOUBLE[] END) u(v) WHERE t.x > 0 LIMIT -2";
            final String expectedArray = """
                    id\tv
                    4\t1.704067204E15
                    5\t1.704067205E15
                    """;
            try (RecordCursorFactory factory = select(arraySql, context)) {
                final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
                Assert.assertNotNull(fanOut);
                final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                for (int run = 0; run < 2; run++) {
                    assertGatedFactoryRows(factory, context, expectedArray);
                    Assert.assertTrue(fanOut.getWorkerCountedRowCount() > 0);
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                }
            }
        });
    }

    @Test
    public void testJsonNegativeLimitDeflatesBuffersAndChargesMemoryTracker() throws Exception {
        withPool(context -> {
            final int elements = 50_000;
            final StringBuilder sb = new StringBuilder(1_300_000);
            sb.append('[');
            for (int i = 0; i < elements; i++) {
                if (i > 0) {
                    sb.append(',');
                }
                sb.append("{\"a\":").append(i).append(",\"s\":\"abcde\"}");
            }
            sb.append(']');
            createLargeJsonTable(new Utf8String(sb.toString()));

            final String sql = "SELECT t.x, u.a, u.s FROM tl t CROSS JOIN UNNEST(t.j COLUMNS(a INT, s VARCHAR)) u WHERE t.x > 0 LIMIT -5";
            final String expected = """
                    x\ta\ts
                    1600\t49995\tabcde
                    1600\t49996\tabcde
                    1600\t49997\tabcde
                    1600\t49998\tabcde
                    1600\t49999\tabcde
                    """;
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                context.setJitMode(jitMode);
                try (RecordCursorFactory factory = select(sql, context)) {
                    final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
                    Assert.assertNotNull(fanOut);
                    final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                    final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);

                    for (int run = 0; run < 2; run++) {
                        assertGatedFactoryRows(factory, context, expected);
                        Assert.assertTrue(fanOut.getWorkerCountedRowCount() > 0);
                        Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                        // Held factory releases all grown JSON buffers back to 0 on cursor close.
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                    }

                    // Tight per-query memory limit blocks worker/owner JSON allocations cleanly and recovers.
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512 * 1024L);
                    fanOut.getLocks().setTestAcquireLatch(new CountDownLatch(1));
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                        Assert.fail("expected query memory limit exceeded");
                    } catch (CairoException e) {
                        Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    } finally {
                        fanOut.getLocks().setTestAcquireLatch(null);
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                    }
                    Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);

                    // Lifting the limit lets the same cached factory execute cleanly and verifies
                    // the recycled PerQueryMemoryTracker returns with used == 0.
                    assertGatedFactoryRows(factory, context, expected);
                }
            }
        });
    }

    @Test
    public void testJsonNegativeLimitDeflatesOversizedBuffersBetweenFrames() throws Exception {
        // Bare UNNEST(t.doc COLUMNS(v INT)) counterpart: Wave 1 inflates JsonUnnestSource to ~24 MiB
        // (20 MiB SimdJsonParser + 4 MiB jsonSink) on Frame 0; Wave 2 decodes Frame 1's 6 MiB Parquet
        // partition (0 UNNEST rows). Under a 28 MiB limit, per-frame deflation keeps every phase under 28 MiB.
        withPool(context -> {
            createNativeAndParquetBigJsonTable(
                    "t_json_raw_deflate",
                    new Utf8String("[{\"v\":10}]"),
                    new Utf8String("[]"),
                    makeSingleElementJsonArray(30, 4 * 1024 * 1024 - 128)
            );
            final String sql = "SELECT t.x, u.v, length(t.pad) pad_len FROM t_json_raw_deflate t CROSS JOIN UNNEST(t.doc COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -2";
            assertNegativeLimitDeflatesAcrossParquetFrame(context, sql);
        });
    }

    @Test
    public void testJsonNegativeLimitEmptyTableReleasesCleanly() throws Exception {
        withPool(context -> {
            execute("CREATE TABLE te_empty (id INT, x INT, j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT t.id, u.v FROM te_empty t, UNNEST(t.j COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -5";
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                context.setJitMode(jitMode);
                assertRows(context, sql, JSON_HEADER);
            }
        });
    }

    @Test
    public void testJsonNegativeLimitRetentionAdaptsToMemoryLimit() throws Exception {
        // Per-buffer retention scales with effectiveLimit / (32 * (W + 1)), clamped to [64 KiB, 2 MiB].
        // Verify unlimited (2 MiB), generous limit (512 MiB -> 2 MiB), upper ceiling clamp (1 GiB -> 2 MiB),
        // worker-scaled proportional cap (28 MiB at 4 workers -> 179.2 KiB), lower floor clamp (4 MiB -> 64 KiB),
        // lifting the limit back to 0, and a null MemoryTracker.
        withPool(context -> {
            final long baseDay = 1_704_067_200_000_000L;
            final long dayMicros = 86_400_000_000L;
            final int frameCount = 25;
            final Utf8String hitDoc10k = makeJsonObjectWithTinyArray(10, 10 * 1024);
            final Utf8String emptyDoc10k = new Utf8String("{\"a\":[],\"p\":\"" + "x".repeat(10 * 1024 - 16) + "\"}");
            final Utf8String hitDoc = makeJsonObjectWithTinyArray(10, 70 * 1024);
            final Utf8String emptyDoc = new Utf8String("{\"a\":[],\"p\":\"" + "x".repeat(70 * 1024 - 16) + "\"}");
            final Utf8String hitDoc500k = makeJsonObjectWithTinyArray(10, 500 * 1024);
            final Utf8String emptyDoc500k = new Utf8String("{\"a\":[],\"p\":\"" + "x".repeat(500 * 1024 - 16) + "\"}");
            final Utf8String rawArr = makeSingleElementJsonArray(10, 70 * 1024);
            execute("CREATE TABLE t_json_warm_adapt (x INT, doc VARCHAR, doc10k VARCHAR, doc500k VARCHAR, arr VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableWriter writer = engine.getWriter(engine.verifyTableName("t_json_warm_adapt"), "t_json_warm_adapt")) {
                for (int d = 0; d < frameCount; d++) {
                    final TableWriter.Row row = writer.newRow(baseDay + d * dayMicros);
                    row.putInt(0, d + 1);
                    row.putVarchar(1, d == 0 ? hitDoc : emptyDoc);
                    row.putVarchar(2, d == 0 ? hitDoc10k : emptyDoc10k);
                    row.putVarchar(3, d == 0 ? hitDoc500k : emptyDoc500k);
                    row.putVarchar(4, rawArr);
                    row.append();
                }
                writer.commit();
            }

            final String extractSql = "SELECT t.x, u.v FROM t_json_warm_adapt t CROSS JOIN UNNEST(json_extract(t.doc, '$.a') COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -1";
            final String extractExpected = "x\tv\n1\t10\n";
            try (RecordCursorFactory factory = select(extractSql, context)) {
                final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
                Assert.assertNotNull(fanOut);

                // Unlimited (limit = 0): parsers stay warm across all 25 frames.
                long opensBefore = SimdJsonParser.getTotalOpenCount();
                assertGatedFactoryRows(factory, context, extractExpected);
                Assert.assertTrue(fanOut.getWorkerCountedRowCount() > 0);
                long opensUnlimited = SimdJsonParser.getTotalOpenCount() - opensBefore;
                Assert.assertTrue(
                        "expected warm parsers under limit=0, totalOpens=" + opensUnlimited,
                        opensUnlimited > 0 && opensUnlimited <= WORKER_COUNT + 4
                );

                // Generous limit (512 MiB -> 2 MiB cap at 4 workers): parsers still stay warm across all 25 frames.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512L * 1024 * 1024);
                try {
                    opensBefore = SimdJsonParser.getTotalOpenCount();
                    assertGatedFactoryRows(factory, context, extractExpected);
                    long opensGenerousLimit = SimdJsonParser.getTotalOpenCount() - opensBefore;
                    Assert.assertTrue(
                            "expected warm parsers under generous 512 MiB limit, totalOpens=" + opensGenerousLimit,
                            opensGenerousLimit > 0 && opensGenerousLimit <= WORKER_COUNT + 4
                    );
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }

                // Worker-scaled limit (28 MiB / (32 * 5) = 179.2 KiB < 358 KiB parser < 896 KiB = 28 MiB / 32):
                // deflates per frame only when divided by copyCount (W + 1).
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 28L * 1024 * 1024);
                try {
                    opensBefore = SimdJsonParser.getTotalOpenCount();
                    assertGatedFactoryRows(factory, context, extractExpected);
                    long opensProportional = SimdJsonParser.getTotalOpenCount() - opensBefore;
                    Assert.assertTrue(
                            "expected per-frame deflation under 28 MiB limit with copyCount scaling, totalOpens=" + opensProportional,
                            opensProportional >= frameCount
                    );
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }

                // Back to unlimited (limit = 0): same cached factory keeps parsers warm again.
                opensBefore = SimdJsonParser.getTotalOpenCount();
                assertGatedFactoryRows(factory, context, extractExpected);
                long opensUnlimitedAgain = SimdJsonParser.getTotalOpenCount() - opensBefore;
                Assert.assertTrue(
                        "expected warm parsers after lifting limit, totalOpens=" + opensUnlimitedAgain,
                        opensUnlimitedAgain > 0 && opensUnlimitedAgain <= WORKER_COUNT + 4
                );

                // Null MemoryTracker also selects the default 2 MiB cap and keeps parsers warm.
                try (SqlExecutionContextImpl noTrackerContext = new SqlExecutionContextImpl(engine, WORKER_COUNT) {
                    @Override
                    public @Nullable MemoryTracker getMemoryTracker() {
                        return null;
                    }
                }) {
                    noTrackerContext.with(AllowAllSecurityContext.INSTANCE, bindVariableService, null, -1, null);
                    opensBefore = SimdJsonParser.getTotalOpenCount();
                    assertGatedFactoryRows(factory, noTrackerContext, extractExpected);
                    long opensNullTracker = SimdJsonParser.getTotalOpenCount() - opensBefore;
                    Assert.assertTrue(
                            "expected warm parsers with null MemoryTracker, totalOpens=" + opensNullTracker,
                            opensNullTracker > 0 && opensNullTracker <= WORKER_COUNT + 4
                    );
                }
            }

            // Lower floor clamp: at 4 MiB (4 MiB / 160 = 26.2 KiB, clamped up to 64 KiB),
            // a 10 KiB doc (~51 KiB parser <= 64 KiB) stays warm instead of thrashing per frame.
            final String floorSql = "SELECT t.x, u.v FROM t_json_warm_adapt t CROSS JOIN UNNEST(json_extract(t.doc10k, '$.a') COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -1";
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L * 1024 * 1024);
            try (RecordCursorFactory factory = select(floorSql, context)) {
                final long opensBefore = SimdJsonParser.getTotalOpenCount();
                assertGatedFactoryRows(factory, context, extractExpected);
                final long opensFloor = SimdJsonParser.getTotalOpenCount() - opensBefore;
                Assert.assertTrue(
                        "expected 64 KiB lower floor to keep 51 KiB parser warm at 4 MiB limit, totalOpens=" + opensFloor,
                        opensFloor > 0 && opensFloor <= WORKER_COUNT + 4
                );
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
            }

            // Upper ceiling clamp: at 1 GiB (1 GiB / 160 = 6.4 MiB, clamped down to 2 MiB),
            // a 500 KiB doc (~2.5 MiB parser > 2 MiB) still deflates per frame.
            final String ceilingSql = "SELECT t.x, u.v FROM t_json_warm_adapt t CROSS JOIN UNNEST(json_extract(t.doc500k, '$.a') COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -1";
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024L * 1024 * 1024);
            try (RecordCursorFactory factory = select(ceilingSql, context)) {
                final long opensBefore = SimdJsonParser.getTotalOpenCount();
                assertGatedFactoryRows(factory, context, extractExpected);
                final long opensCeiling = SimdJsonParser.getTotalOpenCount() - opensBefore;
                Assert.assertTrue(
                        "expected 2 MiB upper ceiling to deflate 2.5 MiB parser at 1 GiB limit, totalOpens=" + opensCeiling,
                        opensCeiling >= frameCount
                );
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
            }

            // Bare UNNEST(t.arr COLUMNS(v INT)) on 70 KiB arrays also stays warm under limit = 0.
            final String rawSql = "SELECT t.x, u.v FROM t_json_warm_adapt t CROSS JOIN UNNEST(t.arr COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -25";
            final StringBuilder rawExpected = new StringBuilder("x\tv\n");
            for (int d = 1; d <= frameCount; d++) {
                rawExpected.append(d).append("\t10\n");
            }
            try (RecordCursorFactory factory = select(rawSql, context)) {
                final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
                Assert.assertNotNull(fanOut);
                final long opensBefore = SimdJsonParser.getTotalOpenCount();
                assertGatedFactoryRows(factory, context, rawExpected.toString());
                final long rawOpens = SimdJsonParser.getTotalOpenCount() - opensBefore;
                Assert.assertTrue(
                        "expected warm parsers for bare UNNEST under limit=0, totalOpens=" + rawOpens,
                        rawOpens > 0 && rawOpens <= WORKER_COUNT + 4
                );
            }
        });
    }

    @Test
    public void testJsonNegativeLimitStopsIntraFrameCountingAtRemainingLimit() throws Exception {
        // Frame 0 (Day 2) contributes 3 of the 5 rows needed by LIMIT -5; Frame 1 (Day 1) ends with
        // 2 tiny rows preceded by 3 older 1 MB JSON arrays. Workers must bound Frame 1 by the
        // remaining 2 rows rather than the full LIMIT 5, never parsing the older 1 MB documents.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
        withPool(context -> {
            final Utf8String doc1MB = makeJsonArrayOfApproxBytes(1_000_000);
            final Utf8String small = new Utf8String("[2]");
            execute("CREATE TABLE t_intra (x INT, j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final TableToken token = engine.verifyTableName("t_intra");
            final long baseDay = 1_704_067_200_000_000L;
            try (TableWriter writer = engine.getWriter(token, "t_intra")) {
                for (int r = 0; r < 3; r++) {
                    final TableWriter.Row row = writer.newRow(baseDay + r * 1_000L);
                    row.putInt(0, r + 1);
                    row.putVarchar(1, doc1MB);
                    row.append();
                }
                for (int r = 3; r < 5; r++) {
                    final TableWriter.Row row = writer.newRow(baseDay + r * 1_000L);
                    row.putInt(0, r + 1);
                    row.putVarchar(1, small);
                    row.append();
                }
                final long day1 = baseDay + 86_400_000_000L;
                for (int r = 0; r < 3; r++) {
                    final TableWriter.Row row = writer.newRow(day1 + r * 1_000L);
                    row.putInt(0, 100 + r);
                    row.putVarchar(1, small);
                    row.append();
                }
                writer.commit();
            }

            final String baseSql = "SELECT t.x, u.v FROM t_intra t, UNNEST(t.j COLUMNS(v INT)) u WHERE t.x > 0 ";
            final String expected = """
                    x\tv
                    4\t2
                    5\t2
                    100\t2
                    101\t2
                    102\t2
                    """;

            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024 * 1024);
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    context.setJitMode(jitMode);
                    try (RecordCursorFactory factory = select(baseSql + "LIMIT -5", context)) {
                        final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
                        Assert.assertNotNull(fanOut);
                        fanOut.getLocks().setTestAcquireLatch(new CountDownLatch(1));
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            assertCursorTwoPass(expected, cursor, factory.getMetadata());
                            final MemoryTracker tracker = context.getMemoryTracker();
                            Assert.assertNotNull(tracker);
                            Assert.assertTrue("unexpected JSON parse memory: " + tracker.getUsed(), tracker.getUsed() < 64 * 1024);
                        } finally {
                            fanOut.getLocks().setTestAcquireLatch(null);
                        }
                        Assert.assertEquals(5, fanOut.getOwnerCountedRowCount() + fanOut.getWorkerCountedRowCount());
                        Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                    }

                    // Widening to LIMIT -6 genuinely reaches row 3's 1 MB array and must trip 2 MiB.
                    assertFails(context, baseSql + "LIMIT -6", "query memory limit exceeded");
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
            }
        });
    }

    @Test
    public void testJsonNegativeLimitWave1ProbeSkipsOlderFramesAndReleasesWorkerBuffers() throws Exception {
        withPool(context -> {
            final Utf8String doc1MB = makeJsonArrayOfApproxBytes(1_000_000);
            final Utf8String doc1MiB = makeJsonArrayOfApproxBytes(1_048_576);
            final Utf8String tiny = new Utf8String("[1]");
            final Utf8String smallObj = new Utf8String("[{\"a\":1,\"s\":\"x\"}]");
            final long baseDay = 1_704_067_200_000_000L;

            // Table A: newest partition has 10 tiny rows satisfying LIMIT -5; 15 older partitions hold 1 MB arrays.
            execute("CREATE TABLE t_inter (x INT, j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableWriter writer = engine.getWriter(engine.verifyTableName("t_inter"), "t_inter")) {
                for (int p = 0; p < 15; p++) {
                    final TableWriter.Row row = writer.newRow(baseDay + p * 86_400_000_000L);
                    row.putInt(0, p + 1);
                    row.putVarchar(1, doc1MB);
                    row.append();
                }
                final long lastDay = baseDay + 15 * 86_400_000_000L;
                for (int r = 0; r < 10; r++) {
                    final TableWriter.Row row = writer.newRow(lastDay + r * 1_000L);
                    row.putInt(0, 1_000 + r);
                    row.putVarchar(1, tiny);
                    row.append();
                }
                writer.commit();
            }

            // Table B: every partition has 4 small rows, a 1 MiB array (>40k elements), and a trailing small row
            // so backward scanning hits the small row first (growing jsonSink to 2 MiB on the 1 MiB row).
            execute("CREATE TABLE t_j1mib (x INT, j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableWriter writer = engine.getWriter(engine.verifyTableName("t_j1mib"), "t_j1mib")) {
                for (int p = 0; p < 16; p++) {
                    final long dayTs = baseDay + p * 86_400_000_000L;
                    for (int r = 0; r < 4; r++) {
                        final TableWriter.Row row = writer.newRow(dayTs + r * 1_000L);
                        row.putInt(0, p * 10 + r + 1);
                        row.putVarchar(1, smallObj);
                        row.append();
                    }
                    final TableWriter.Row bigRow = writer.newRow(dayTs + 100_000L);
                    bigRow.putInt(0, (p + 1) * 100);
                    bigRow.putVarchar(1, doc1MiB);
                    bigRow.append();
                    final TableWriter.Row tailSmall = writer.newRow(dayTs + 200_000L);
                    tailSmall.putInt(0, (p + 1) * 100 + 1);
                    tailSmall.putVarchar(1, smallObj);
                    tailSmall.append();
                }
                writer.commit();
            }

            final String interSql = "SELECT t.x, u.v FROM t_inter t, UNNEST(t.j COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -5";
            final String expectedInter = """
                    x\tv
                    1005\t1
                    1006\t1
                    1007\t1
                    1008\t1
                    1009\t1
                    """;
            final String bigSql = "SELECT t.x, u.a, u.s FROM t_j1mib t CROSS JOIN UNNEST(t.j COLUMNS(a INT, s VARCHAR)) u WHERE t.x > 0 LIMIT -5";

            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                context.setJitMode(jitMode);

                // Part A: Wave-1 single-frame probe satisfies LIMIT -5 in Frame 0 under 2 MiB without
                // ever dispatching Frames 1..15.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024 * 1024);
                try (RecordCursorFactory factory = select(interSql, context)) {
                    final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
                    Assert.assertNotNull(fanOut);
                    fanOut.getLocks().setTestAcquireLatch(new CountDownLatch(1));
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        assertCursorTwoPass(expectedInter, cursor, factory.getMetadata());
                        final MemoryTracker tracker = context.getMemoryTracker();
                        Assert.assertNotNull(tracker);
                        Assert.assertTrue("unexpected inter-frame memory: " + tracker.getUsed(), tracker.getUsed() < 64 * 1024);
                        Assert.assertEquals(1, findDispatchedTaskCount(factory));
                    } finally {
                        fanOut.getLocks().setTestAcquireLatch(null);
                    }
                    Assert.assertEquals(5, fanOut.getWorkerCountedRowCount());
                    Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }

                // Part B: 10 MiB fits owner extraction (~8.3 MiB) but cannot hold worker (7 MiB) +
                // owner (8.3 MiB) simultaneously or 4 workers (28 MiB). Releasing worker buffers at
                // the end of fetchAllFrames() lets the gated worker run succeed cleanly under 10 MiB.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 10L * 1024 * 1024);
                try (RecordCursorFactory factory = select(bigSql, context)) {
                    final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
                    Assert.assertNotNull(fanOut);
                    final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                    final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                    fanOut.getLocks().setTestAcquireLatch(new CountDownLatch(1));
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        int rows = 0;
                        int lastX = -1;
                        while (cursor.hasNext()) {
                            lastX = cursor.getRecord().getInt(0);
                            rows++;
                        }
                        Assert.assertEquals(5, rows);
                        Assert.assertEquals(1_601, lastX);
                        Assert.assertEquals(1, findDispatchedTaskCount(factory));
                        final MemoryTracker tracker = context.getMemoryTracker();
                        Assert.assertNotNull(tracker);
                        Assert.assertTrue("expected owner-only memory <= 10 MiB, got=" + tracker.getUsed(), tracker.getUsed() <= 10L * 1024 * 1024);
                    } finally {
                        fanOut.getLocks().setTestAcquireLatch(null);
                    }
                    Assert.assertTrue(fanOut.getWorkerCountedRowCount() > 0);
                    Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }
            }
        });
    }

    @Test
    public void testJsonNegativeLimitWorkerOomFallbackToOwner() throws Exception {
        withPool(context -> {
            final long baseDay = 1_704_067_200_000_000L;

            // Table 1: 4 partitions, each with 1 row holding a 1-element 1 MiB JSON array.
            // LIMIT -4 genuinely requires all 4 partitions; 1 owner needs 6 MiB while 4 workers need 24 MiB.
            execute("CREATE TABLE t_need4 (x INT, j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableWriter writer = engine.getWriter(engine.verifyTableName("t_need4"), "t_need4")) {
                for (int p = 0; p < 4; p++) {
                    final TableWriter.Row row = writer.newRow(baseDay + p * 86_400_000_000L);
                    row.putInt(0, p + 1);
                    row.putVarchar(1, makeSingleElementJsonArray(p + 1, 1_048_576));
                    row.append();
                }
                writer.commit();
            }

            // Table 2: Frame 0 has a tiny row while Frames 1..3 hold 1 MiB 1-element arrays
            // (so Wave 1 allocates ~5 KiB and Wave 2 triggers concurrent worker OOM fallback).
            execute("CREATE TABLE t_mixed4 (x INT, j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableWriter writer = engine.getWriter(engine.verifyTableName("t_mixed4"), "t_mixed4")) {
                for (int p = 0; p < 3; p++) {
                    final TableWriter.Row row = writer.newRow(baseDay + p * 86_400_000_000L);
                    row.putInt(0, p + 1);
                    row.putVarchar(1, makeSingleElementJsonArray(p + 1, 1_048_576));
                    row.append();
                }
                final TableWriter.Row last = writer.newRow(baseDay + 3 * 86_400_000_000L);
                last.putInt(0, 4);
                last.putVarchar(1, new Utf8String("[{\"v\":4}]"));
                last.append();
                writer.commit();
            }

            // Table 3: Wave-2 speculative OOM past LIMIT: Frame 0 empty, Frame 1 has 5 tiny rows,
            // Frames 2..5 hold 1 MB JSON arrays.
            final Utf8String doc1MB = makeJsonArrayOfApproxBytes(1_000_000);
            execute("CREATE TABLE t_wave2_oom (x INT, j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableWriter writer = engine.getWriter(engine.verifyTableName("t_wave2_oom"), "t_wave2_oom")) {
                for (int p = 0; p < 4; p++) {
                    final TableWriter.Row row = writer.newRow(baseDay + p * 86_400_000_000L);
                    row.putInt(0, p + 1);
                    row.putVarchar(1, doc1MB);
                    row.append();
                }
                final long day4 = baseDay + 4 * 86_400_000_000L;
                for (int r = 0; r < 5; r++) {
                    final TableWriter.Row row = writer.newRow(day4 + r * 1_000L);
                    row.putInt(0, 100 + r);
                    row.putVarchar(1, new Utf8String("[10]"));
                    row.append();
                }
                final TableWriter.Row emptyRow = writer.newRow(baseDay + 5 * 86_400_000_000L);
                emptyRow.putInt(0, 200);
                emptyRow.putVarchar(1, new Utf8String("[]"));
                emptyRow.append();
                writer.commit();
            }

            final String expected4 = """
                    x\tv
                    1\t1
                    2\t2
                    3\t3
                    4\t4
                    """;
            final String expectedWave2 = """
                    x\tv
                    100\t10
                    101\t10
                    102\t10
                    103\t10
                    104\t10
                    """;

            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                context.setJitMode(jitMode);

                // Part A: genuine multi-frame need succeeds at 8, 12, and 20 MiB via fallback,
                // rejects cleanly at 2 MiB (genuine OOM below single-owner footprint), and recovers
                // on the same cached factory across repeated runs and bind-variable cycling.
                final String need4Sql = "SELECT t.x, u.v FROM t_need4 t, UNNEST(t.j COLUMNS(v INT)) u WHERE t.x > 0 LIMIT $1";
                bindVariableService.clear();
                bindVariableService.setLong(0, -4);
                try (RecordCursorFactory factory = select(need4Sql, context)) {
                    final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
                    Assert.assertNotNull(fanOut);
                    final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                    final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);

                    for (long memLimit : new long[]{8L * 1024 * 1024, 12L * 1024 * 1024, 20L * 1024 * 1024}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, memLimit);
                        try {
                            bindVariableService.setLong(0, -4);
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                assertCursorTwoPass(expected4, cursor, factory.getMetadata());
                                final MemoryTracker tracker = context.getMemoryTracker();
                                Assert.assertNotNull(tracker);
                                Assert.assertTrue("expected <= 8 MiB on owner fallback, got=" + tracker.getUsed(), tracker.getUsed() <= 8L * 1024 * 1024);
                            }
                            Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                            Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                            Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                        }
                    }

                    // 2 MiB is below single-owner 6 MiB: fallback retries on owner and reports exact OOM.
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024 * 1024);
                    try {
                        bindVariableService.setLong(0, -4);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            //noinspection StatementWithEmptyBody
                            while (cursor.hasNext()) {
                            }
                            Assert.fail("expected query memory limit exceeded");
                        } catch (CairoException e) {
                            Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        }
                        Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                    }

                    // Cached factory remains reusable across negative, positive, NULL, and >maxNegativeLimit binds.
                    assertBoundRows(factory, context, -4, expected4);
                    assertBoundRows(factory, context, 2, "x\tv\n1\t1\n2\t2\n");
                    assertBoundRows(factory, context, Numbers.LONG_NULL, expected4);
                    assertBoundRows(factory, context, -1, "x\tv\n4\t4\n");
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                }

                // Part B: mixed small Frame 0 + 1 MiB Frames 1..3 succeeds under 8 MiB via Wave-2 fallback.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L * 1024 * 1024);
                try {
                    assertRows(context, "SELECT t.x, u.v FROM t_mixed4 t, UNNEST(t.j COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -4", expected4);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }

                // Part C: Wave-2 speculative OOM on Frames 2..5 past LIMIT -5 must not fail the query;
                // widening to LIMIT -6 must still fail with query memory limit exceeded.
                final String wave2Base = "SELECT t.x, u.v FROM t_wave2_oom t, UNNEST(t.j COLUMNS(v INT)) u WHERE t.x > 0 ";
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024 * 1024);
                try {
                    for (int rep = 0; rep < 5; rep++) {
                        assertRows(context, wave2Base + "LIMIT -5", expectedWave2);
                    }
                    assertFails(context, wave2Base + "LIMIT -6", "query memory limit exceeded");
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }
            }

            // Part D: Parquet partitions (including split row-group sub-frames) with fallback under memory limit.
            execute("ALTER TABLE t_mixed4 CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'");
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 12L * 1024 * 1024);
            try {
                context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                assertRows(context, "SELECT t.x, u.v FROM t_mixed4 t, UNNEST(t.j COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -4", expected4);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
            }
        });
    }

    @Test
    public void testJsonNegativeLimitWorkerOomFallbackWithoutPoolWorkers() throws Exception {
        // With no pool workers running, a foreign query thread steals Frame 0 of query A and triggers
        // recoverable worker OOM fallback while another frame is queued. Query A's awaitInFlightTasks()
        // steals the remaining queued work on the owner thread without deadlocking and returns exact rows.
        assertMemoryLeak(() -> {
            final long baseDay = 1_704_067_200_000_000L;
            execute("CREATE TABLE t_fsteer (x INT, j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableWriter writer = engine.getWriter(engine.verifyTableName("t_fsteer"), "t_fsteer")) {
                for (int p = 0; p < 3; p++) {
                    final TableWriter.Row row = writer.newRow(baseDay + p * 86_400_000_000L);
                    row.putInt(0, p + 1);
                    row.putVarchar(1, makeSingleElementJsonArray(p + 1, 1_048_576));
                    row.append();
                }
                final TableWriter.Row last = writer.newRow(baseDay + 3 * 86_400_000_000L);
                last.putInt(0, 4);
                last.putVarchar(1, new Utf8String("[{\"v\":4}]"));
                last.append();
                writer.commit();
            }
            createJsonTable();

            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L * 1024 * 1024);
            try (
                    SqlExecutionContextImpl contextA = newContext();
                    SqlExecutionContextImpl contextB = newContext();
                    RecordCursorFactory factoryA = select("SELECT t.x, u.v FROM t_fsteer t, UNNEST(t.j COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -4", contextA);
                    RecordCursorFactory factoryB = select(JSON_SQL + " LIMIT -2", contextB)
            ) {
                final AsyncFilterFanOut fanOutA = findScanAtom(factoryA).getFanOut();
                Assert.assertNotNull(fanOutA);
                ownerWaiting = new CountDownLatch(1);
                fanOutA.getLocks().setTestAcquireLatch(new CountDownLatch(1));
                final AtomicReference<Throwable> failure = new AtomicReference<>();
                final StringBuilder rowsA = new StringBuilder();
                final Thread threadA = new Thread(() -> {
                    try (RecordCursor cursor = factoryA.getCursor(contextA)) {
                        while (cursor.hasNext()) {
                            rowsA.append(cursor.getRecord().getInt(0)).append(':').append(cursor.getRecord().getInt(1)).append(',');
                        }
                    } catch (Throwable th) {
                        failure.set(th);
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
                try {
                    threadA.start();
                    Assert.assertTrue(ownerWaiting.await(30, TimeUnit.SECONDS));
                    try (RecordCursor cursor = factoryB.getCursor(contextB)) {
                        assertCursorTwoPass(JSON_HEADER + "4\t4\n5\t5\n", cursor, factoryB.getMetadata());
                    }
                    threadA.join();
                } finally {
                    fanOutA.getLocks().setTestAcquireLatch(null);
                    ownerWaiting = null;
                    threadA.join();
                }
                if (failure.get() != null) {
                    throw new AssertionError(failure.get());
                }
                Assert.assertEquals("1:1,2:2,3:3,4:4,", rowsA.toString());
                Assert.assertEquals(0, fanOutA.getLocks().getAcquiredSlotCount());
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
            }
        });
    }

    @Test
    public void testJsonNonArrayLargeObjectsUnderMemoryLimit() throws Exception {
        withPool(context -> {
            final Utf8String obj128KiB = new Utf8String(makeJsonObjectOfSize(128 * 1024));
            final Utf8String obj1MiB = new Utf8String(makeJsonObjectOfSize(1024 * 1024));

            execute("CREATE TABLE tobj (x INT, j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final TableToken token = engine.verifyTableName("tobj");
            final long baseDay = 1_704_067_200_000_000L;
            try (TableWriter writer = engine.getWriter(token, "test-large-json-obj")) {
                final TableWriter.Row r1 = writer.newRow(baseDay);
                r1.putInt(0, 1);
                r1.putVarchar(1, new Utf8String("[42]"));
                r1.append();

                final TableWriter.Row r2 = writer.newRow(baseDay + 1_000L);
                r2.putInt(0, 2);
                r2.putVarchar(1, new Utf8String("\uFEFF[99]"));
                r2.append();

                // Partitions 1..15 hold 128 KiB objects (4 workers * 5 * 128 KiB > 2 MiB if parsed);
                // partition 15 also holds a 1 MiB object (5 * 1 MiB > 2 MiB even on 1 worker if parsed).
                // Keeping 2 rows per partition ensures Parquet frame decode stays well under the 2 MiB limit.
                for (int p = 1; p < 16; p++) {
                    final long dayTs = baseDay + p * 86_400_000_000L;
                    for (int r = 0; r < 2; r++) {
                        final TableWriter.Row row = writer.newRow(dayTs + r * 1_000L);
                        row.putInt(0, p * 10 + r + 1);
                        row.putVarchar(1, obj128KiB);
                        row.append();
                    }
                    if (p == 15) {
                        final TableWriter.Row bigRow = writer.newRow(dayTs + 100_000L);
                        bigRow.putInt(0, 1_000);
                        bigRow.putVarchar(1, obj1MiB);
                        bigRow.append();
                    }
                }
                writer.commit();
            }

            // Control table with a 1 MiB valid JSON array that must still trip the 2 MiB query memory limit.
            final StringBuilder arr1MiB = new StringBuilder(1024 * 1024 + 64);
            arr1MiB.append('[');
            while (arr1MiB.length() < 1024 * 1024) {
                if (arr1MiB.length() > 1) {
                    arr1MiB.append(',');
                }
                arr1MiB.append('1');
            }
            arr1MiB.append(']');
            execute("CREATE TABLE tarr (x INT, j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableWriter writer = engine.getWriter(engine.verifyTableName("tarr"), "test-large-json-arr")) {
                final TableWriter.Row row = writer.newRow(baseDay);
                row.putInt(0, 1);
                row.putVarchar(1, new Utf8String(arr1MiB.toString()));
                row.append();
                writer.commit();
            }

            final String plainSql = "SELECT t.x, u.v FROM tobj t, UNNEST(t.j COLUMNS(v INT)) u";
            final String allObjPlainSql = plainSql + " WHERE t.x > 10";
            final String negLimitSql = plainSql + " WHERE t.x > 0 LIMIT -10";
            final String allObjNegLimitSql = plainSql + " WHERE t.x > 10 LIMIT -10";
            final String expectedHeader = "x\tv\n";
            final String expectedRows = expectedHeader + "1\t42\n2\t99\n";

            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024 * 1024);
            try {
                // Positive control: a 1 MiB JSON array trips the active 2 MiB per-query limit.
                try (
                        RecordCursorFactory factory = select("SELECT t.x, u.v FROM tarr t, UNNEST(t.j COLUMNS(v INT)) u", context);
                        RecordCursor cursor = factory.getCursor(context)
                ) {
                    //noinspection StatementWithEmptyBody
                    while (cursor.hasNext()) {
                    }
                    Assert.fail("expected query memory limit exceeded for 1 MiB JSON array");
                } catch (CairoException e) {
                    Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                }

                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    context.setJitMode(jitMode);
                    assertRows(context, plainSql, expectedRows);
                    assertRows(context, allObjPlainSql, expectedHeader);

                    for (String[] tc : new String[][]{{negLimitSql, expectedRows}, {allObjNegLimitSql, expectedHeader}}) {
                        try (RecordCursorFactory factory = select(tc[0], context)) {
                            final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
                            Assert.assertNotNull(fanOut);
                            assertGatedFactoryRows(factory, context, tc[1]);
                            Assert.assertTrue(fanOut.getWorkerCountedRowCount() > 0);
                            Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                        }
                    }
                }

                // Also verify Parquet partitions (VarcharSlice with tailPadding == 0): converting
                // 4 partitions keeps total Parquet row-group decode memory (<= 768 KiB) well below
                // the 2 MiB limit regardless of how many frames workers cache concurrently.
                execute("ALTER TABLE tobj CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-05'");
                context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                assertRows(context, plainSql, expectedRows);
                assertGatedRows(context, negLimitSql, expectedRows);
                assertGatedRows(context, allObjNegLimitSql, expectedHeader);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
            }
        });
    }

    @Test
    public void testJsonRows() throws Exception {
        // Rows 1 to 5 hold an element each, and the rest of the 2_000 rows empty arrays, which the read reads
        // back through: the read counts the rows of each frame from its last row, every row of the 19 frames
        // that hold empty arrays alone, and the last 98 rows of the first frame, which reach the 3 rows of the
        // LIMIT at row 3. A worker counts at least the frame that it took a copy for.
        withPool(context -> {
            createJsonTable();
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                context.setJitMode(jitMode);
                try (RecordCursorFactory factory = select(JSON_SQL + " LIMIT -3", context)) {
                    final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
                    Assert.assertNotNull(fanOut);
                    assertGatedFactoryRows(factory, context, JSON_HEADER + "3\t3\n4\t4\n5\t5\n");
                    Assert.assertEquals(1_900 + 98, fanOut.getOwnerCountedRowCount() + fanOut.getWorkerCountedRowCount());
                    Assert.assertTrue(fanOut.getWorkerCountedRowCount() > 0);
                    Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                }
            }
        });
    }

    @Test
    public void testParallelQueries() throws Exception {
        // Two queries read at the same time on the pool, so a query thread that waits for its own frames can
        // count a frame of the other query, with a copy of the other query.
        withPool(context -> {
            createJsonTable();
            final int threadCount = 2;
            final CyclicBarrier start = new CyclicBarrier(threadCount);
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final AtomicInteger readCount = new AtomicInteger();
            final Thread[] threads = new Thread[threadCount];
            for (int t = 0; t < threadCount; t++) {
                threads[t] = new Thread(() -> {
                    try (
                            SqlExecutionContextImpl threadContext = newContext();
                            RecordCursorFactory factory = select(JSON_SQL + " LIMIT -4", threadContext)
                    ) {
                        start.await();
                        for (int i = 0; i < 20; i++) {
                            try (RecordCursor cursor = factory.getCursor(threadContext)) {
                                final StringBuilder ids = new StringBuilder();
                                while (cursor.hasNext()) {
                                    ids.append(cursor.getRecord().getInt(0)).append(',');
                                }
                                Assert.assertEquals("2,3,4,5,", ids.toString());
                            }
                            readCount.incrementAndGet();
                        }
                    } catch (Throwable th) {
                        failure.compareAndSet(null, th);
                    } finally {
                        Path.clearThreadLocals();
                    }
                });
                threads[t].start();
            }
            for (Thread thread : threads) {
                thread.join();
            }
            if (failure.get() != null) {
                throw new AssertionError(failure.get());
            }
            Assert.assertEquals(threadCount * 20, readCount.get());
        });
    }

    @Test
    public void testParquetPartitions() throws Exception {
        // a worker decodes the Parquet row group of its frame, and counts the rows of UNNEST on the decoded columns
        withPool(context -> {
            createJsonTable();
            execute("ALTER TABLE tw CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-20'");
            assertGatedRows(context, JSON_SQL + " LIMIT -3", JSON_HEADER + "3\t3\n4\t4\n5\t5\n");
            execute("ALTER TABLE tw CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-20'");
            assertGatedRows(context, JSON_SQL + " LIMIT -3", JSON_HEADER + "3\t3\n4\t4\n5\t5\n");
        });
    }

    @Test
    public void testReadAfterFailedOpen() throws Exception {
        // A read that fails to open clears none of its state, so the next read of the factory sets its own: a
        // positive LIMIT after a negative one that failed counts no rows above the scan, and returns the rows of
        // the filter.
        withPool(context -> {
            createJsonTable();
            bindVariableService.clear();
            bindVariableService.setLong(0, -3);
            final String sql = "SELECT t.id, u.v FROM tw t, UNNEST(CASE WHEN test_fault() THEN t.j END COLUMNS(v INT)) u WHERE t.x > 0 LIMIT $1";
            try (RecordCursorFactory factory = select(sql, context)) {
                TestFaultFunctionFactory.armToFailAfterInits(0);
                try (RecordCursor ignored = factory.getCursor(context)) {
                    Assert.fail("expected the read to fail to open");
                } catch (Throwable e) {
                    TestUtils.assertContains(e.getMessage(), "test_fault: injected init failure");
                } finally {
                    TestFaultFunctionFactory.disarm();
                }
                assertBoundRows(factory, context, 2, JSON_HEADER + "1\t1\n2\t2\n");
                assertBoundRows(factory, context, -2, JSON_HEADER + "4\t4\n5\t5\n");
            }
        });
    }

    @Test
    public void testSubQueryCountsOnQueryThread() throws Exception {
        // A copy of an UNNEST expression with a sub-query would run the sub-query once more, so the scan holds no
        // copies, and the query thread counts the rows of the frames that it collects; the sub-query sits on
        // either side of an operator, and among the arguments of a function
        withPool(context -> {
            createJsonTable();
            final String[] expressions = {
                    "CASE WHEN (SELECT max(id) FROM tw) > 0 THEN t.j END",
                    "CASE WHEN 0 < (SELECT max(id) FROM tw) THEN t.j END",
                    "CASE WHEN (SELECT max(id) FROM tw) > 0 THEN t.j ELSE t.j END"
            };
            for (String expression : expressions) {
                final String sql = "SELECT t.id, u.v FROM tw t, UNNEST(" + expression + " COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -3";
                try (RecordCursorFactory factory = select(sql, context)) {
                    Assert.assertNull(findScanAtom(factory).getFanOut());
                }
                assertQuery(sql)
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .sizeMayVary()
                        .withPlanContaining("fan-out limit: 3")
                        .returns(JSON_HEADER + "3\t3\n4\t4\n5\t5\n");
            }
        });
    }

    @Test
    public void testUnstableRndIntervalSkipsFanOut() throws Exception {
        // rnd_interval() is random and unstable within execution, so UNNEST expressions calling it must not
        // attach per-worker AsyncFilterFanOut copies that would race on executionContext.getRandom().
        withPool(context -> {
            createJsonTable();
            execute("""
                    CREATE TABLE ta AS (
                        SELECT x::INT id, (x % 7 + 1)::INT x,
                            ARRAY[x::DOUBLE, x + 0.5] arr,
                            timestamp_sequence('1995-01-01T00:00:00.000000Z', 1_728_000_000L) ts
                        FROM long_sequence(2_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String[] queries = {
                    "SELECT t.id, u.v FROM tw t, UNNEST(CASE WHEN t.ts < interval_start(rnd_interval()) THEN t.j ELSE '[]'::VARCHAR END COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -3",
                    "SELECT t.id, u.v FROM ta t, UNNEST(CASE WHEN t.ts < interval_start(rnd_interval()) THEN t.arr ELSE ARRAY[]::DOUBLE[] END) u(v) WHERE t.x > 0 LIMIT -4"
            };
            try {
                for (String sql : queries) {
                    try (RecordCursorFactory factory = select(sql, context)) {
                        Assert.assertNull(sql, findScanAtom(factory).getFanOut());
                        planSink.of(factory, context);
                        Assert.assertFalse(planSink.getSink().toString(), planSink.getSink().toString().contains("fan-out limit:"));

                        String expected = null;
                        for (int rep = 0; rep < 10; rep++) {
                            context.setRandom(new Rnd(123456789L, 987654321L));
                            sink.clear();
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                println(factory, cursor);
                            }
                            final String actual = sink.toString();
                            if (expected == null) {
                                expected = actual;
                            } else {
                                Assert.assertEquals("non-deterministic output across fixed-seed repeats: " + sql, expected, actual);
                            }
                        }
                    }
                }
            } finally {
                context.setRandom(null);
            }
        });
    }

    private void assertArrayRange(
            SqlExecutionContextImpl context,
            String sql,
            int expectedRows,
            int expectedFirstId,
            int expectedLastId,
            long rssHeadroom,
            boolean gateOnWorker
    ) throws Exception {
        final long offloadBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD);
        try (RecordCursorFactory factory = select(sql, context)) {
            final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
            Assert.assertNotNull(fanOut);
            if (gateOnWorker) {
                fanOut.getLocks().setTestAcquireLatch(new CountDownLatch(1));
            }
            try {
                runArrayRangeWithRssHeadroom(factory, context, expectedRows, expectedFirstId, expectedLastId, rssHeadroom);
            } finally {
                if (gateOnWorker) {
                    fanOut.getLocks().setTestAcquireLatch(null);
                }
            }
            Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
        }
        Assert.assertEquals("NATIVE_OFFLOAD leak at headroom=" + rssHeadroom, 0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBefore);
    }

    private void assertBoundRows(RecordCursorFactory factory, SqlExecutionContextImpl context, long limit, String expected) throws Exception {
        bindVariableService.setLong(0, limit);
        try (RecordCursor cursor = factory.getCursor(context)) {
            assertCursorTwoPass(expected, cursor, factory.getMetadata());
        }
    }

    private void assertFails(SqlExecutionContextImpl context, String sql, String expectedError) {
        try (
                RecordCursorFactory factory = select(sql, context);
                RecordCursor cursor = factory.getCursor(context)
        ) {
            //noinspection StatementWithEmptyBody
            while (cursor.hasNext()) {
            }
            Assert.fail("expected query to fail: " + sql);
        } catch (Throwable e) {
            TestUtils.assertContains(e.getMessage(), expectedError);
        }
    }

    // gates the read on a worker taking a copy, see FanOutGatedStrategy
    private void assertGatedFactoryRows(RecordCursorFactory factory, SqlExecutionContextImpl context, String expected) throws Exception {
        final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
        Assert.assertNotNull(fanOut);
        fanOut.getLocks().setTestAcquireLatch(new CountDownLatch(1));
        try (RecordCursor cursor = factory.getCursor(context)) {
            assertCursorTwoPass(expected, cursor, factory.getMetadata());
        } finally {
            fanOut.getLocks().setTestAcquireLatch(null);
        }
    }

    private void assertGatedRows(SqlExecutionContextImpl context, String sql, String expected) throws Exception {
        try (RecordCursorFactory factory = select(sql, context)) {
            assertGatedFactoryRows(factory, context, expected);
        }
        assertRows(context, sql, expected);
    }

    private void assertNegativeLimitDeflatesAcrossParquetFrame(SqlExecutionContextImpl context, String sql) throws Exception {
        final String expected = """
                x\tv\tpad_len
                1\t10\t0
                3\t30\t0
                """;
        for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
            context.setJitMode(jitMode);
            assertRows(context, sql, expected);
            try (RecordCursorFactory factory = select(sql, context)) {
                final AsyncFilterFanOut fanOut = findScanAtom(factory).getFanOut();
                Assert.assertNotNull(fanOut);
                final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);

                // Positive control: 20 MiB is below single-frame 24-25 MiB and must still reject with OOM.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 20L * 1024 * 1024);
                try {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                        Assert.fail("expected query memory limit exceeded at 20 MiB");
                    } catch (CairoException e) {
                        Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    }
                    Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }

                // 28 MiB fits Wave 1 (24-25 MiB) and Wave 2 (~6 MiB) separately, but fails if Wave 1
                // retains its buffers across frames into Wave 2's Parquet decode.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 28L * 1024 * 1024);
                try {
                    assertGatedFactoryRows(factory, context, expected);
                    Assert.assertEquals(0, fanOut.getLocks().getAcquiredSlotCount());
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);

                    assertRows(context, sql, expected);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }
            }
        }
    }

    private void assertRows(SqlExecutionContextImpl context, String sql, String expected) throws Exception {
        assertQuery(sql)
                .withContext(context)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .sizeMayVary()
                .returns(expected);
    }

    private static void createErrorMultiFrameTables() throws SqlException {
        execute("CREATE TABLE te (id INT, x INT, a DOUBLE[], b DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO te VALUES
                (1, 20, ARRAY[1.0, 2.0, 3.0], ARRAY[1.0, 2.0], '2024-01-01T01:00:00.000000Z'),
                (2, 20, ARRAY[1.0, 2.0, 3.0], ARRAY[1.0, 2.0], '2024-01-01T02:00:00.000000Z')
                """);
        for (int i = 1; i <= 12; i++) {
            execute("INSERT INTO te VALUES ("
                    + (i + 2) + ", 20, ARRAY[" + i + ".0, " + (i + 1) + ".0], ARRAY[2.0, 3.0], '2024-01-02T00:"
                    + String.format("%02d", i) + ":00.000000Z')");
        }

        execute("CREATE TABLE tm (id INT, x INT, m DOUBLE[][], n DOUBLE[][], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO tm VALUES
                (1, 20, ARRAY[[1.0, 2.0]], ARRAY[[1.0]], '2024-01-01T01:00:00.000000Z'),
                (2, 20, ARRAY[[1.0, 2.0]], ARRAY[[1.0]], '2024-01-01T02:00:00.000000Z')
                """);
        for (int i = 1; i <= 12; i++) {
            execute("INSERT INTO tm VALUES ("
                    + (i + 2) + ", 20, ARRAY[[" + i + ".0, 1.0]], ARRAY[[2.0], [1.0]], '2024-01-02T00:"
                    + String.format("%02d", i) + ":00.000000Z')");
        }
    }

    private static void createErrorPartialFrameTable() throws SqlException {
        execute("CREATE TABLE tp (id INT, x INT, a DOUBLE[], b DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO tp VALUES
                (1, 20, ARRAY[1.0, 2.0, 3.0], ARRAY[1.0, 2.0], '2024-01-01T00:01:00.000000Z'),
                (2, 20, ARRAY[1.0, 2.0, 3.0], ARRAY[1.0, 2.0], '2024-01-01T00:02:00.000000Z'),
                (3, 20, ARRAY[]::DOUBLE[], ARRAY[]::DOUBLE[], '2024-01-01T00:03:00.000000Z'),
                (4, 20, NULL, NULL, '2024-01-01T00:04:00.000000Z')
                """);
        for (int id = 5; id <= 10; id++) {
            execute("INSERT INTO tp VALUES ("
                    + id + ", 20, ARRAY[" + id + ".0], ARRAY[2.0], '2024-01-01T01:"
                    + String.format("%02d", id) + ":00.000000Z')");
        }
        for (int id = 11; id <= 16; id++) {
            execute("INSERT INTO tp VALUES ("
                    + id + ", 20, ARRAY[" + id + ".0], ARRAY[2.0], '2024-01-02T01:"
                    + String.format("%02d", id) + ":00.000000Z')");
        }
    }

    private static void createLargeJsonTable(Utf8String bigJson) throws SqlException {
        execute("DROP TABLE IF EXISTS tl");
        execute("CREATE TABLE tl (x INT, j VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        final TableToken token = engine.verifyTableName("tl");
        final Utf8String smallJson = new Utf8String("[{\"a\":1,\"s\":\"x\"}]");
        final long baseDay = 1_704_067_200_000_000L;
        try (TableWriter writer = engine.getWriter(token, "test-large-json")) {
            for (int p = 0; p < 16; p++) {
                final long dayTs = baseDay + p * 86_400_000_000L;
                for (int r = 0; r < 4; r++) {
                    final TableWriter.Row row = writer.newRow(dayTs + r * 1_000L);
                    row.putInt(0, p * 10 + r + 1);
                    row.putVarchar(1, smallJson);
                    row.append();
                }
                final TableWriter.Row bigRow = writer.newRow(dayTs + 100_000L);
                bigRow.putInt(0, (p + 1) * 100);
                bigRow.putVarchar(1, bigJson);
                bigRow.append();
            }
            writer.commit();
        }
    }

    // rows 1 to 5 hold the element of their id, the rest empty arrays, written [] and [ ]; 100 rows a day make
    // 20 DAY partitions of a page frame each
    private static void createJsonTable() throws SqlException {
        execute("""
                CREATE TABLE tw AS (
                    SELECT x::INT id, x::INT x,
                        CASE WHEN x <= 5 THEN '[' || x || ']' WHEN x % 2 = 0 THEN '[]' ELSE '[ ]' END::VARCHAR j,
                        timestamp_sequence('2024-01-01', 864_000_000L) ts
                    FROM long_sequence(2_000)
                ) TIMESTAMP(ts) PARTITION BY DAY
                """);
    }

    private static void createNativeAndParquetBigJsonTable(
            String tableName,
            Utf8String day0Doc,
            Utf8String day1Doc,
            Utf8String day2Doc
    ) throws SqlException {
        final long baseDay = 1_704_067_200_000_000L;
        final long dayMicros = 86_400_000_000L;
        execute("CREATE TABLE " + tableName + " (x INT, doc VARCHAR, pad VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        try (TableWriter writer = engine.getWriter(engine.verifyTableName(tableName), tableName)) {
            final TableWriter.Row r0 = writer.newRow(baseDay);
            r0.putInt(0, 1);
            r0.putVarchar(1, day0Doc);
            r0.putVarchar(2, new Utf8String(""));
            r0.append();

            final TableWriter.Row r1 = writer.newRow(baseDay + dayMicros);
            r1.putInt(0, 2);
            r1.putVarchar(1, day1Doc);
            r1.putVarchar(2, makeAsciiVarchar(6 * 1024 * 1024));
            r1.append();

            final TableWriter.Row r2 = writer.newRow(baseDay + 2 * dayMicros);
            r2.putInt(0, 3);
            r2.putVarchar(1, day2Doc);
            r2.putVarchar(2, new Utf8String(""));
            r2.append();

            writer.commit();
        }
        execute("ALTER TABLE " + tableName + " CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-02' AND ts < '2024-01-03'");
    }

    // the filter of the scan of the first table of the level, below the joins and UNNEST
    private static int findDispatchedTaskCount(RecordCursorFactory factory) {
        RecordCursorFactory current = factory;
        while (current != null) {
            if (current instanceof AsyncFilteredRecordCursorFactory filter) {
                return filter.getDispatchedTaskCount();
            }
            if (current instanceof AsyncJitFilteredRecordCursorFactory filter) {
                return filter.getDispatchedTaskCount();
            }
            current = current instanceof UnnestRecordCursorFactory unnest ? unnest.getUnnestBaseFactory() : current.getBaseFactory();
        }
        throw new AssertionError("no parallel filter");
    }

    private static AsyncFilterAtom findScanAtom(RecordCursorFactory factory) {
        RecordCursorFactory current = factory;
        while (current != null) {
            if (current instanceof AsyncFilteredRecordCursorFactory filter) {
                return filter.getAtom();
            }
            if (current instanceof AsyncJitFilteredRecordCursorFactory filter) {
                return filter.getAtom();
            }
            current = current instanceof UnnestRecordCursorFactory unnest ? unnest.getUnnestBaseFactory() : current.getBaseFactory();
        }
        throw new AssertionError("no parallel filter");
    }

    private static Utf8String makeAsciiVarchar(int totalBytes) {
        final StringBuilder sb = new StringBuilder(totalBytes);
        for (int i = 0; i < totalBytes; i++) {
            sb.append((char) ('a' + (i % 26)));
        }
        return new Utf8String(sb.toString());
    }

    private static Utf8String makeJsonArrayOfApproxBytes(int targetBytes) {
        final StringBuilder sb = new StringBuilder(targetBytes + 64);
        sb.append('[');
        int i = 0;
        while (sb.length() + 30 < targetBytes) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append("{\"a\":").append(i).append(",\"s\":\"abcde\"}");
            i++;
        }
        sb.append(']');
        return new Utf8String(sb.toString());
    }

    private static String makeJsonObjectOfSize(int totalBytes) {
        final String prefix = "{\"k\":\"";
        final String suffix = "\"}";
        final StringBuilder sb = new StringBuilder(totalBytes);
        sb.append(prefix);
        for (int i = 0, n = Math.max(0, totalBytes - prefix.length() - suffix.length()); i < n; i++) {
            sb.append((char) ('a' + (i % 26)));
        }
        sb.append(suffix);
        return sb.toString();
    }

    private static String makeJsonObjectWithStringValue(String value, int totalBytes) {
        final String prefix = "{\"a\":\"" + value + "\",\"p\":\"";
        final String suffix = "\"}";
        final StringBuilder sb = new StringBuilder(totalBytes);
        sb.append(prefix);
        for (int i = 0, n = Math.max(0, totalBytes - prefix.length() - suffix.length()); i < n; i++) {
            sb.append((char) ('a' + (i % 26)));
        }
        sb.append(suffix);
        return sb.toString();
    }

    private static Utf8String makeJsonObjectWithTinyArray(int value, int totalBytes) {
        final String prefix = "{\"a\":[" + value + "],\"p\":\"";
        final String suffix = "\"}";
        final StringBuilder sb = new StringBuilder(totalBytes);
        sb.append(prefix);
        for (int i = 0, n = Math.max(0, totalBytes - prefix.length() - suffix.length()); i < n; i++) {
            sb.append((char) ('a' + (i % 26)));
        }
        sb.append(suffix);
        return new Utf8String(sb.toString());
    }

    private static Utf8String makeSingleElementJsonArray(int value, int totalBytes) {
        final String prefix = "[{\"v\":" + value + ",\"pad\":\"";
        final String suffix = "\"}]";
        final StringBuilder sb = new StringBuilder(totalBytes);
        sb.append(prefix);
        for (int i = 0, n = Math.max(0, totalBytes - prefix.length() - suffix.length()); i < n; i++) {
            sb.append((char) ('a' + (i % 26)));
        }
        sb.append(suffix);
        return new Utf8String(sb.toString());
    }

    private static SqlExecutionContextImpl newContext() {
        return new SqlExecutionContextImpl(engine, WORKER_COUNT).with(AllowAllSecurityContext.INSTANCE, bindVariableService, null, -1, null);
    }

    private static void runArrayRangeWithRssHeadroom(
            RecordCursorFactory factory,
            SqlExecutionContextImpl context,
            int expectedRows,
            int expectedFirstId,
            int expectedLastId,
            long rssHeadroom
    ) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(context)) {
            if (rssHeadroom >= 0) {
                Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + rssHeadroom);
            }
            try {
                int rows = 0;
                int firstId = -1;
                int lastId = -1;
                while (cursor.hasNext()) {
                    final int id = cursor.getRecord().getInt(0);
                    if (rows == 0) {
                        firstId = id;
                    }
                    lastId = id;
                    rows++;
                }
                Unsafe.setRssMemLimit(0);
                Assert.assertEquals("row count at headroom=" + rssHeadroom, expectedRows, rows);
                Assert.assertEquals("firstId at headroom=" + rssHeadroom, expectedFirstId, firstId);
                Assert.assertEquals("lastId at headroom=" + rssHeadroom, expectedLastId, lastId);

                // Verify second pass via toTop() stays consistent after OOM fallback.
                cursor.toTop();
                int secondRows = 0;
                int secondFirstId = -1;
                int secondLastId = -1;
                while (cursor.hasNext()) {
                    final int id = cursor.getRecord().getInt(0);
                    if (secondRows == 0) {
                        secondFirstId = id;
                    }
                    secondLastId = id;
                    secondRows++;
                }
                Assert.assertEquals(expectedRows, secondRows);
                Assert.assertEquals(expectedFirstId, secondFirstId);
                Assert.assertEquals(expectedLastId, secondLastId);
            } finally {
                Unsafe.setRssMemLimit(0);
            }
        }
    }

    private void withPool(PoolTest test) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool(WORKER_COUNT);
            TestUtils.setupWorkerPool(pool, engine);
            pool.start();
            try (SqlExecutionContextImpl context = newContext()) {
                test.run(context);
            } finally {
                pool.halt();
            }
        });
    }

    @FunctionalInterface
    private interface PoolTest {
        void run(SqlExecutionContextImpl context) throws Exception;
    }

    // Holds the owner of a query off its own frames until a worker took a copy of the UNNEST expressions, when
    // a test installed a latch on the locks of the copies.
    private static class FanOutGatedStrategy implements WorkStealingStrategy {
        private final StatefulAtom atom;
        private final WorkStealingStrategy strategy;

        private FanOutGatedStrategy(WorkStealingStrategy strategy, StatefulAtom atom) {
            this.strategy = strategy;
            this.atom = atom;
        }

        @Override
        public WorkStealingStrategy of(AtomicInteger startedCounter) {
            strategy.of(startedCounter);
            return this;
        }

        @Override
        public void onBeforeDirectSteal() {
            awaitWorkerCopy();
            strategy.onBeforeDirectSteal();
        }

        @Override
        public boolean shouldSteal(int finishedCount) {
            awaitWorkerCopy();
            return strategy.shouldSteal(finishedCount);
        }

        private void awaitWorkerCopy() {
            final CountDownLatch latch = testAcquireLatch();
            if (latch != null) {
                final CountDownLatch waiting = ownerWaiting;
                if (waiting != null) {
                    waiting.countDown();
                }
                try {
                    if (!latch.await(30, TimeUnit.SECONDS)) {
                        throw new AssertionError("timed out waiting for a worker to take a copy");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError("interrupted waiting for a worker to take a copy", e);
                }
            }
        }

        private @Nullable CountDownLatch testAcquireLatch() {
            if (atom instanceof AsyncFilterAtom filterAtom) {
                final AsyncFilterFanOut fanOut = filterAtom.getFanOut();
                if (fanOut != null) {
                    return fanOut.getLocks().getTestAcquireLatch();
                }
            }
            return null;
        }
    }
}
