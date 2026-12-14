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

package io.questdb.test.griffin.engine.table;

import io.questdb.DefaultFactoryProvider;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.cairo.sql.async.WorkStealingStrategy;
import io.questdb.cairo.sql.async.WorkStealingStrategyFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.join.UnnestRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHorizonJoinProjectionRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.jit.JitUtil;
import io.questdb.test.AbstractCairoTest;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntSupplier;

/**
 * A LIMIT over a parallel filter or a HORIZON JOIN projection sizes the page frame tasks that it
 * keeps in flight to the rows its reader reads. No worker pool runs here: the query owner reduces
 * every frame itself, one at a time in frame order, so the dispatch limit and the number of
 * reduced frames follow from the rows read.
 * <p>
 * Table t holds one row with v = 0 per page frame: x runs from 1 to 100_000, each hourly
 * partition holds 1_000 rows and makes one page frame, and v = x % 1_000 is 0 on the last row of
 * each frame. The expected limits apply the rules of AdaptiveDispatchLimit with an initial limit
 * of 4: the larger of 4, the collected frames rounded down to a power of two and, when the reader
 * announced its rows, min(ceil(rowsLeft * collectedFrames / max(foundRows, 1)), 4 + collectedFrames).
 */
public class LimitedReadDispatchTest extends AbstractCairoTest {
    private static final int INITIAL_LIMIT = 4;
    // The reduce task counter of the last page frame sequence that a cursor opened.
    private static volatile AtomicInteger reducedFrameCount;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        // room for every frame of t in flight
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 128);
        AbstractCairoTest.setUpStatic();
    }

    @Override
    @Before
    public void setUp() {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1_000);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HORIZON_JOIN_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, INITIAL_LIMIT);
        // The page frame sequence hands its reduce task counter to the strategy it binds.
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull WorkStealingStrategy getWorkStealingStrategy(
                    @NotNull CairoConfiguration configuration,
                    int workerCount,
                    @NotNull StatefulAtom atom
            ) {
                final WorkStealingStrategy strategy = WorkStealingStrategyFactory.getInstance(configuration, workerCount);
                return new WorkStealingStrategy() {
                    @Override
                    public WorkStealingStrategy of(AtomicInteger startedCounter) {
                        reducedFrameCount = startedCounter;
                        strategy.of(startedCounter);
                        return this;
                    }

                    @Override
                    public void onBeforeDirectSteal() {
                        strategy.onBeforeDirectSteal();
                    }

                    @Override
                    public boolean shouldSteal(int finishedCount) {
                        return strategy.shouldSteal(finishedCount);
                    }
                };
            }
        };
        super.setUp();
    }

    @Test
    public void testSingleTailFrameDispatchesInFirstWave() throws Exception {
        assertMemoryLeak(() -> {
            // 2, 5 (= INITIAL_LIMIT + 1), and 6 (= INITIAL_LIMIT + 2) hourly frames of 1_000 rows each
            execute("CREATE TABLE t2 AS (SELECT x, x % 1_000 v, timestamp_sequence(0, 3_600_000) ts FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE t5 AS (SELECT x, x % 1_000 v, timestamp_sequence(0, 3_600_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE q5 AS (SELECT x y, timestamp_sequence(0, 3_600_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE t6 AS (SELECT x, x % 1_000 v, timestamp_sequence(0, 3_600_000) ts FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE q6 AS (SELECT x y, timestamp_sequence(0, 3_600_000) ts FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE s AS (SELECT x, x y FROM long_sequence(10))");

            try (SqlExecutionContextImpl multiWorkerCtx = new SqlExecutionContextImpl(engine, INITIAL_LIMIT)) {
                multiWorkerCtx.with(
                        configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(),
                        bindVariableService,
                        null,
                        -1,
                        null
                );

                // F = INITIAL_LIMIT + 1 = 5 with workerCount = 4 dispatches all 5 tasks in Wave 1
                // across Java filter, JIT filter, INNER JOIN, and HORIZON JOIN projection.
                multiWorkerCtx.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                Assert.assertEquals(5, firstWavePublishedTasks("SELECT * FROM t5 WHERE abs(v) = -1 LIMIT 0, 10", multiWorkerCtx));
                Assert.assertEquals(4, firstWavePublishedTasks("SELECT * FROM t6 WHERE abs(v) = -1 LIMIT 0, 10", multiWorkerCtx));

                if (JitUtil.isJitSupported()) {
                    multiWorkerCtx.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                    Assert.assertEquals(5, firstWavePublishedTasks("SELECT * FROM t5 WHERE v = -1 LIMIT 0, 10", multiWorkerCtx));
                    Assert.assertEquals(4, firstWavePublishedTasks("SELECT * FROM t6 WHERE v = -1 LIMIT 0, 10", multiWorkerCtx));
                }

                Assert.assertEquals(5, firstWavePublishedTasks("SELECT a.x, b.y FROM t5 a JOIN s b ON a.x = b.x WHERE a.v = -1 LIMIT 0, 10", multiWorkerCtx));
                Assert.assertEquals(4, firstWavePublishedTasks("SELECT a.x, b.y FROM t6 a JOIN s b ON a.x = b.x WHERE a.v = -1 LIMIT 0, 10", multiWorkerCtx));

                final int prevSmallMin = configuration.getSqlSmallPageFrameMinRows();
                final int prevSmallMax = configuration.getSqlSmallPageFrameMaxRows();
                setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 1_000);
                setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
                try {
                    Assert.assertEquals(5, firstWavePublishedTasks("SELECT a.x, h.offset, b.y FROM t5 a HORIZON JOIN q5 b LIST (0s) AS h WHERE a.v = -1 LIMIT 10", multiWorkerCtx));
                    Assert.assertEquals(4, firstWavePublishedTasks("SELECT a.x, h.offset, b.y FROM t6 a HORIZON JOIN q6 b LIST (0s) AS h WHERE a.v = -1 LIMIT 10", multiWorkerCtx));
                } finally {
                    setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, prevSmallMin);
                    setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, prevSmallMax);
                }

                // When workerCount < INITIAL_LIMIT (default single-worker context), Wave 1 stays capped at INITIAL_LIMIT
                Assert.assertEquals(4, firstWavePublishedTasks("SELECT * FROM t5 WHERE v = -1 LIMIT 0, 10", sqlExecutionContext));

                // initialLimit == 1 stays strictly non-speculative even when F == 2 and workerCount == 4
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
                try {
                    Assert.assertEquals(1, firstWavePublishedTasks("SELECT * FROM t2 WHERE v = -1 LIMIT 0, 10", multiWorkerCtx));
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, INITIAL_LIMIT);
                }
            }
        });
    }

    private static void assertRows(RecordCursor cursor, int rowCount) {
        for (int i = 1; i <= rowCount; i++) {
            Assert.assertTrue(cursor.hasNext());
            Assert.assertEquals(i * 1_000L, cursor.getRecord().getLong(0));
        }
    }

    private static RecordCursorFactory findAsyncFilterInPlan(RecordCursorFactory factory, SqlExecutionContext ctx) {
        final RecordCursorFactory[] found = new RecordCursorFactory[1];
        final TextPlanSink sink = new TextPlanSink() {
            @Override
            public PlanSink child(Plannable p) {
                if (p instanceof AsyncJitFilteredRecordCursorFactory || p instanceof AsyncFilteredRecordCursorFactory) {
                    Assert.assertNull("one parallel filter", found[0]);
                    found[0] = (RecordCursorFactory) p;
                }
                return super.child(p);
            }
        };
        sink.of(factory, ctx);
        Assert.assertNotNull("no parallel filter under " + factory.getClass().getName(), found[0]);
        return found[0];
    }

    private static void findFactory(RecordCursorFactory factory, Class<? extends RecordCursorFactory> factoryClass) {
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            if (f.getClass() == factoryClass) {
                return;
            }
        }
        throw new AssertionError("no " + factoryClass.getName() + " under " + factory.getClass().getName());
    }

    private void assertRowsFrom(RecordCursor cursor, int first, int last) {
        for (int i = first; i <= last; i++) {
            Assert.assertTrue(cursor.hasNext());
            Assert.assertEquals(i * 1_000L, cursor.getRecord().getLong(0));
        }
    }

    // ta mirrors t, with an array of the expression in each row
    private void createUnnestTable(String arrayExpression) throws Exception {
        execute("CREATE TABLE ta AS ("
                + "SELECT x, v, " + arrayExpression + " arr, ts FROM ("
                + "SELECT x, x % 1_000 v, timestamp_sequence(0, 3_600_000) ts FROM long_sequence(100_000))"
                + ") TIMESTAMP(ts) PARTITION BY HOUR");
    }

    private void createTables() throws Exception {
        execute("""
                CREATE TABLE t AS (
                    SELECT x, x % 1_000 v, timestamp_sequence(0, 3_600_000) ts
                    FROM long_sequence(100_000)
                ) TIMESTAMP(ts) PARTITION BY HOUR
                """);
        execute("""
                CREATE TABLE q AS (
                    SELECT x y, timestamp_sequence(0, 3_600_000) ts
                    FROM long_sequence(100_000)
                ) TIMESTAMP(ts) PARTITION BY HOUR
                """);
    }

    private int firstWavePublishedTasks(String sql, SqlExecutionContext ctx) throws Exception {
        final int[] wave1Published = {-1};
        final long pubBefore = engine.getMessageBus().getPageFrameReducePubSeq(0).current();
        PageFrameSequence.setReducedCheckHookForTesting(taskIndex -> {
            if (taskIndex == 0 && wave1Published[0] == -1) {
                wave1Published[0] = (int) (engine.getMessageBus().getPageFrameReducePubSeq(0).current() - pubBefore);
            }
        });
        try (RecordCursorFactory factory = select(sql, ctx);
             RecordCursor cursor = factory.getCursor(ctx)) {
            Assert.assertFalse(cursor.hasNext());
        } finally {
            PageFrameSequence.setReducedCheckHookForTesting(null);
        }
        return wave1Published[0];
    }
}
