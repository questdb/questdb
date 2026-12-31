/*******************************************************************************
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

package io.questdb.test.cairo.covering;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.AdaptiveSymbolPatternRecordCursorFactory;
import io.questdb.griffin.engine.table.CoveringIndexRecordCursorFactory;
import io.questdb.griffin.engine.table.SymbolPatternIndexRecordCursorFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.std.MemoryTracker;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Proves that native memory allocated by the parallel covered-index decode path is
 * charged to (and therefore capped by) the per-query memory tracker, exactly like the
 * parquet decode path.
 * <p>
 * A low-selectivity {@code sym = 'A'} over many partitions materializes a wide covered
 * VARCHAR for every matched row into per-worker covered decode buffers. Those buffers
 * dwarf the rest of the query's working set, so a per-query limit that comfortably fits
 * the group-by map, address cache and filter scratch must still be breached by the
 * covered decode alone. A narrow {@code sym = 'RARE'} control proves the covered path
 * runs fine under the same limit when its decode footprint is small - i.e. the breach is
 * caused specifically by the covered decode growing past the ceiling, not by unrelated
 * machinery.
 */
public class CoveringIndexMemoryLimitTest extends AbstractCairoTest {

    private static final long QUERY_MEMORY_LIMIT = 8 * 1024 * 1024L;

    @Override
    @Before
    public void setUp() {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_ENABLED, "true");
        // Many small page frames so the covered scan fans out across the worker pool and
        // every worker's pool retains covered buffers for the whole query.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, QUERY_MEMORY_LIMIT);
        super.setUp();
    }

    @Test
    public void testCoveredDecodeIsCappedByPerQueryLimit() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            TestUtils.execute(
                    pool,
                    (engine, compiler, sqlExecutionContext) -> {
                        engine.execute(
                                "CREATE TABLE t (" +
                                        "  ts TIMESTAMP," +
                                        "  sym SYMBOL INDEX TYPE POSTING INCLUDE (grp, payload)," +
                                        "  grp VARCHAR," +
                                        "  payload LONG" +
                                        ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                                sqlExecutionContext
                        );
                        // ~100k rows over many day-partitions. Nearly all are sym='A' with a wide
                        // (200-byte) covered VARCHAR, so decoding the covered 'A' set materializes
                        // roughly 100k * ~200B ~ 20MB of covered buffers - far above the 8MB limit.
                        // A sprinkling of sym='RARE' rows gives a tiny covered set for the control.
                        engine.execute(
                                "INSERT INTO t SELECT" +
                                        "  (x * 600000000L)::timestamp," +
                                        "  CASE WHEN x % 10000 = 0 THEN 'RARE' ELSE 'A' END," +
                                        "  rpad(('g' || (x % 7))::varchar, 200, 'x')," +
                                        "  x" +
                                        " FROM long_sequence(100000)",
                                sqlExecutionContext
                        );
                        engine.releaseAllWriters();

                        // Control: the covered decode path runs fine under the same limit when the
                        // matched (covered) set is tiny. Proves the query is otherwise valid and the
                        // limit is not tripped by unrelated machinery.
                        final String rareSql = "SELECT grp, sum(payload) FROM t WHERE sym = 'RARE' GROUP BY grp ORDER BY grp";
                        final String breachSql = "SELECT grp, sum(payload) FROM t WHERE sym = 'A' GROUP BY grp ORDER BY grp";
                        final StringSink sink = new StringSink();
                        TestUtils.printSql(
                                engine,
                                sqlExecutionContext,
                                rareSql,
                                sink
                        );

                        // Breach: the low-selectivity covered decode must push the per-query tracker
                        // past its ceiling. Before covered buffers are charged to the tracker this
                        // query completes on global-only accounting and no breach is raised.
                        final boolean isBatch = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH;
                        if (isBatch) {
                            // BATCH streams covered index runs through CoveredIndexRows in budget-bounded
                            // morsel buffers instead of materializing all 100k rows (~20 MiB) at once, so
                            // 8 MiB completes cleanly. Verify exact results, then tighten to 152 KiB where
                            // 'RARE' still fits (~138 KiB baseline across both worker pool modes) and 'A'
                            // breaches the per-query tracker (~166 KiB single-driver / ~803 KiB 4-worker).
                            final String rareExpected = buildCoveredDecodeExpected(true);
                            final String breachExpected = buildCoveredDecodeExpected(false);
                            TestUtils.assertEquals(rareExpected, sink);
                            printSqlAndAssertTrackerReleased(compiler, sqlExecutionContext, breachSql, sink);
                            TestUtils.assertEquals(breachExpected, sink);
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 152 * 1024L);
                            try {
                                printSqlAndAssertTrackerReleased(compiler, sqlExecutionContext, rareSql, sink);
                                TestUtils.assertEquals(rareExpected, sink);
                                try {
                                    TestUtils.printSql(engine, sqlExecutionContext, breachSql, sink);
                                    Assert.fail("expected a per-query memory breach from covered decode");
                                } catch (CairoException e) {
                                    Assert.assertTrue(
                                            "expected isOutOfMemory(), got: " + e.getFlyweightMessage(),
                                            e.isOutOfMemory()
                                    );
                                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                                    TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
                                }
                                Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                            } finally {
                                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, QUERY_MEMORY_LIMIT);
                            }
                            printSqlAndAssertTrackerReleased(compiler, sqlExecutionContext, breachSql, sink);
                            TestUtils.assertEquals(breachExpected, sink);
                            return;
                        }
                        try {
                            TestUtils.printSql(
                                    engine,
                                    sqlExecutionContext,
                                    breachSql,
                                    sink
                            );
                            Assert.fail("expected a per-query memory breach from covered decode");
                        } catch (CairoException e) {
                            Assert.assertTrue(
                                    "expected isOutOfMemory(), got: " + e.getFlyweightMessage(),
                                    e.isOutOfMemory()
                            );
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        }
                        Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testEagerPatternCoveringFramesAreCappedByPerQueryLimit() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(() -> 4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, sqlExecutionContext) -> {
                        engine.execute(
                                "CREATE TABLE pattern_t (" +
                                        "  ts TIMESTAMP," +
                                        "  sym SYMBOL INDEX TYPE POSTING INCLUDE (payload)," +
                                        "  payload VARCHAR" +
                                        ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                                sqlExecutionContext
                        );
                        // Four matching symbols cover exactly 2% of the rows, keeping the adaptive
                        // route inside its 1/50 admission boundary. Only matching rows carry a wide
                        // value, so fixture creation stays small while eager merged frames retain
                        // more than the 8 MiB query limit.
                        engine.execute(
                                "INSERT INTO pattern_t SELECT" +
                                        "  (x * 1000L)::timestamp," +
                                        "  CASE WHEN x % 50 = 0" +
                                        "    THEN 'match' || ((x / 50) % 4)" +
                                        "    ELSE 'other'" +
                                        "  END," +
                                        "  CASE WHEN x % 50 = 0" +
                                        "    THEN rpad('x'::varchar, 1000, 'x')" +
                                        "    ELSE 'x'::varchar" +
                                        "  END" +
                                        " FROM long_sequence(500_000)",
                                sqlExecutionContext
                        );
                        engine.releaseAllWriters();

                        final boolean isBatch = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH;
                        final String patternSql = "SELECT sym, sum(length(payload))" +
                                " FROM pattern_t" +
                                " WHERE sym LIKE 'match%'" +
                                " GROUP BY sym ORDER BY sym";
                        if (isBatch) {
                            // AdaptiveSymbolPatternRecordCursorFactory and CoveringIndexRecordCursorFactory
                            // are LEGACY-only factories; BATCH streams pattern covering runs in bounded
                            // morsel buffers instead of merging eager covering frames (with 1k-row frames,
                            // each frame has ~20 matching rows). Tighten to 32 KiB to verify per-query OOM
                            // enforcement, tracker release, and recovery at 8 MiB.
                            final StringSink sink = new StringSink();
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 32 * 1024L);
                            CairoException failure = null;
                            try {
                                TestUtils.printSql(engine, sqlExecutionContext, patternSql, sink);
                            } catch (CairoException e) {
                                failure = e;
                            } finally {
                                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, QUERY_MEMORY_LIMIT);
                            }
                            if (failure == null) {
                                Assert.fail("expected eager pattern covering frames to breach the per-query memory limit");
                            }
                            Assert.assertTrue(
                                    "expected isOutOfMemory(), got: " + failure.getFlyweightMessage(),
                                    failure.isOutOfMemory()
                            );
                            TestUtils.assertContains(failure.getFlyweightMessage(), "query memory limit exceeded");
                            TestUtils.assertContains(failure.getFlyweightMessage(), "workload=QUERY");
                            Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                            printSqlAndAssertTrackerReleased(compiler, sqlExecutionContext, patternSql, sink);
                            TestUtils.assertEquals(
                                    """
                                            sym\tsum
                                            match0\t2500000
                                            match1\t2500000
                                            match2\t2500000
                                            match3\t2500000
                                            """,
                                    sink
                            );
                            return;
                        }
                        AdaptiveSymbolPatternRecordCursorFactory.resetTestCounters();
                        CoveringIndexRecordCursorFactory.resetCoveredRowsWrittenForTesting();
                        SymbolPatternIndexRecordCursorFactory.isRouteCounterEnabled = true;
                        try {
                            final StringSink sink = new StringSink();
                            CairoException failure = null;
                            try {
                                TestUtils.printSql(
                                        engine,
                                        sqlExecutionContext,
                                        patternSql,
                                        sink
                                );
                            } catch (CairoException e) {
                                failure = e;
                            }
                            Assert.assertEquals(1, AdaptiveSymbolPatternRecordCursorFactory.testCoveringInvocations.get());
                            Assert.assertEquals(0, AdaptiveSymbolPatternRecordCursorFactory.testScanInvocations.get());
                            Assert.assertTrue(
                                    "the eager multi-key covering merge must materialize rows before the breach",
                                    CoveringIndexRecordCursorFactory.getCoveredRowsWrittenForTesting() > 0
                            );
                            if (failure == null) {
                                Assert.fail("expected eager pattern covering frames to breach the per-query memory limit");
                            }
                            Assert.assertTrue(
                                    "expected isOutOfMemory(), got: " + failure.getFlyweightMessage(),
                                    failure.isOutOfMemory()
                            );
                            TestUtils.assertContains(failure.getFlyweightMessage(), "query memory limit exceeded");
                            TestUtils.assertContains(failure.getFlyweightMessage(), "workload=QUERY");
                        } finally {
                            SymbolPatternIndexRecordCursorFactory.isRouteCounterEnabled = false;
                            AdaptiveSymbolPatternRecordCursorFactory.resetTestCounters();
                            CoveringIndexRecordCursorFactory.resetCoveredRowsWrittenForTesting();
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    private static String buildCoveredDecodeExpected(boolean isRare) {
        final long[] sums = new long[7];
        for (long x = 1; x <= 100_000; x++) {
            final boolean isRowRare = (x % 10_000) == 0;
            if (isRowRare == isRare) {
                sums[(int) (x % 7)] += x;
            }
        }
        final String pad = "x".repeat(198);
        final StringSink expected = new StringSink();
        expected.put("grp\tsum\n");
        for (int g = 0; g < sums.length; g++) {
            expected.put('g').put(g).put(pad).put('\t').put(sums[g]).put('\n');
        }
        return expected.toString();
    }

    private static void printSqlAndAssertTrackerReleased(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String sql,
            StringSink sink
    ) throws SqlException {
        sink.clear();
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
            final MemoryTracker tracker;
            try (RecordCursor cursor = factory.getCursor(ctx)) {
                tracker = ctx.getMemoryTracker();
                Assert.assertNotNull(tracker);
                CursorPrinter.println(cursor, factory.getMetadata(), sink);
            }
            Assert.assertNull(ctx.getMemoryTracker());
            Assert.assertEquals(0, tracker.getUsed());
        }
    }
}
