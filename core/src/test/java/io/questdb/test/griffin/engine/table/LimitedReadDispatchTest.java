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
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_ENABLED, "false");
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
    public void testCloseSkipsTheFramesTheReaderLeftUnstarted() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            try (RecordCursorFactory factory = select("SELECT * FROM t WHERE v = 0 LIMIT 0, 60")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    // the first row comes from frame 0, while frames 1 to 3 wait in the queue
                    Assert.assertTrue(cursor.hasNext());
                }
                Assert.assertEquals(1, reducedFrameCount.get());

                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertRows(cursor, 60);
                    // frames 60 to 90 wait in the queue: from frame 32 on, the limit of 32 kept 32 frames in flight
                    Assert.assertEquals(32, dispatchLimitOf(factory).getAsInt());
                }
                Assert.assertEquals(60, reducedFrameCount.get());
            }
        });
    }

    @Test
    public void testHorizonJoinLimitSizesToTheRowsLeft() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // two offsets: each master row that passes the filter makes two rows
            final String horizon = "SELECT a.x, h.offset, b.y FROM t a HORIZON JOIN q b LIST (0s, 1s) AS h WHERE a.v = 0";
            try (RecordCursorFactory factory = select(horizon + " LIMIT 0, 60")) {
                final IntSupplier limit = dispatchLimitOf(factory);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(INITIAL_LIMIT, limit.getAsInt());
                    // frame 0 makes 2 rows: 58 rows left project 29 frames, capped at 4 + 1 = 5
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1_000, cursor.getRecord().getLong(0));
                    Assert.assertEquals(5, limit.getAsInt());
                    // 10 rows read from frames 0 to 4: 50 rows left project 25 frames, capped at 4 + 5 = 9
                    for (int i = 1; i < 10; i++) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                    Assert.assertEquals(5_000, cursor.getRecord().getLong(0));
                    Assert.assertEquals(9, limit.getAsInt());

                    // toTop() restarts the read, and the LIMIT skips no row
                    cursor.toTop();
                    Assert.assertEquals(INITIAL_LIMIT, limit.getAsInt());
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(5, limit.getAsInt());
                }
            }
            try (RecordCursorFactory factory = select(horizon + " LIMIT 50, 60")) {
                final IntSupplier limit = dispatchLimitOf(factory);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    // 50 rows skipped in frames 0 to 24, the 51st read from frame 25: 8 rows left at
                    // 2 rows per frame take 4 frames, the 26 collected frames keep the limit at 16
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(26_000, cursor.getRecord().getLong(0));
                    Assert.assertEquals(16, limit.getAsInt());
                }
            }
        });
    }

    @Test
    public void testJavaFilterLimitSizesToTheRowsLeft() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            createTables();
            assertFilterLimitSizesToTheRowsLeft(AsyncFilteredRecordCursorFactory.class);
        });
    }

    @Test
    public void testJitFilterLimitSizesToTheRowsLeft() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            createTables();
            assertFilterLimitSizesToTheRowsLeft(AsyncJitFilteredRecordCursorFactory.class);
        });
    }

    @Test
    public void testLimitWithoutRowsGrowsWithTheFramesRead() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            try (RecordCursorFactory factory = select("SELECT * FROM t WHERE v = -1 LIMIT 0, 10")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertFalse(cursor.hasNext());
                    // 10 rows at 1 row, as none was found, per 100 frames, capped at 4 + 100 = 104
                    Assert.assertEquals(104, dispatchLimitOf(factory).getAsInt());
                    // rewinding after reading every frame lifts the dispatch cap
                    cursor.toTop();
                    Assert.assertEquals(Integer.MAX_VALUE, dispatchLimitOf(factory).getAsInt());
                    Assert.assertFalse(cursor.hasNext());
                }
            }
        });
    }

    @Test
    public void testNestedLoopRightJoinLiftsLimitAfterFirstFullScan() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE u AS (SELECT (x * 2_500) y FROM long_sequence(4))");

            // Java filter, JIT filter (when supported) and HORIZON JOIN projection on the rescanned master
            final String[] queries = {
                    "SELECT a.x, b.y FROM (SELECT x FROM t WHERE abs(v) = 0) a RIGHT JOIN u b ON a.x < b.y",
                    "SELECT a.x, b.y FROM (SELECT x FROM t WHERE v = 0) a RIGHT JOIN u b ON a.x < b.y",
                    "SELECT a.x, b.y FROM (SELECT a.x, h.offset, b.y qy FROM t a HORIZON JOIN q b LIST (0s) AS h WHERE a.v = 0) a RIGHT JOIN u b ON a.x < b.y"
            };
            for (String query : queries) {
                try (RecordCursorFactory factory = select(query + " LIMIT 1_000_000")) {
                    final IntSupplier limit = dispatchLimitInPlan(factory);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(INITIAL_LIMIT, limit.getAsInt());
                        // scan 1 for y = 2_500 matches x = 1_000 and 2_000 from frames 0 and 1
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(1_000, cursor.getRecord().getLong(0));
                        Assert.assertEquals(INITIAL_LIMIT, limit.getAsInt());
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(2_000, cursor.getRecord().getLong(0));
                        Assert.assertEquals(INITIAL_LIMIT, limit.getAsInt());

                        // row 3 advances to y = 5_000 after scan 1 exhausted all 100 frames and rewound
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(1_000, cursor.getRecord().getLong(0));
                        Assert.assertEquals(5_000, cursor.getRecord().getLong(1));
                        Assert.assertEquals(Integer.MAX_VALUE, limit.getAsInt());

                        int remaining = 0;
                        while (cursor.hasNext()) {
                            remaining++;
                            Assert.assertEquals(Integer.MAX_VALUE, limit.getAsInt());
                        }
                        // y = 2_500 (2), 5_000 (4), 7_500 (7), 10_000 (9): 22 rows total, 3 already read
                        Assert.assertEquals(19, remaining);
                    }
                    // reopening the factory resets the limit back to INITIAL_LIMIT
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(INITIAL_LIMIT, limit.getAsInt());
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(INITIAL_LIMIT, limit.getAsInt());
                    }
                }
            }

            // a LIMIT filled on scan 1 never exhausts the master and stays capped across toTop()
            try (RecordCursorFactory factory = select("SELECT a.x, b.y FROM (SELECT x FROM t WHERE v = 0) a RIGHT JOIN u b ON a.x < b.y LIMIT 2")) {
                final IntSupplier limit = dispatchLimitInPlan(factory);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertFalse(cursor.hasNext());
                    Assert.assertEquals(2, reducedFrameCount.get());
                    Assert.assertEquals(INITIAL_LIMIT, limit.getAsInt());

                    cursor.toTop();
                    Assert.assertEquals(INITIAL_LIMIT, limit.getAsInt());
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(INITIAL_LIMIT, limit.getAsInt());
                }
            }

            // a rescanned inner LIMIT that stops early keeps its dispatch cap on every pass
            try (RecordCursorFactory factory = select(
                    "SELECT m.k, b.x FROM (SELECT x k FROM long_sequence(3)) m"
                            + " CROSS JOIN (SELECT x FROM t WHERE v = 0 LIMIT 0, 2) b"
            )) {
                final IntSupplier limit = dispatchLimitInPlan(factory);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    int count = 0;
                    while (cursor.hasNext()) {
                        count++;
                        Assert.assertEquals(INITIAL_LIMIT, limit.getAsInt());
                    }
                    Assert.assertEquals(6, count);
                }
            }
        });
    }

    @Test
    public void testParquetLocalPrefixSingleTailTaskAndTailWindowDispatch() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, 10);
        assertMemoryLeak(() -> {
            // 5 (= INITIAL_LIMIT + 1) and 6 (= INITIAL_LIMIT + 2) Parquet row groups of 100 rows each.
            execute("CREATE TABLE pq5 AS (SELECT x::INT id, (x % 5)::INT k, x::INT v,"
                    + " timestamp_sequence('2024-01-01'::TIMESTAMP, 1_000_000L) ts FROM long_sequence(500))"
                    + " TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO pq5 VALUES (999, 0, 0, '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE pq5 CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            execute("ALTER TABLE pq5 DROP PARTITION LIST '2024-01-02'");

            execute("CREATE TABLE pq6 AS (SELECT x::INT id, (x % 5)::INT k, x::INT v,"
                    + " timestamp_sequence('2024-01-01'::TIMESTAMP, 1_000_000L) ts FROM long_sequence(600))"
                    + " TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO pq6 VALUES (999, 0, 0, '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE pq6 CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            execute("ALTER TABLE pq6 DROP PARTITION LIST '2024-01-02'");

            execute("CREATE TABLE pq_a (k INT)");
            execute("INSERT INTO pq_a VALUES (1), (2)");
            execute("CREATE TABLE pq_w (k INT)");
            execute("INSERT INTO pq_w VALUES (1), (2)");

            try (SqlExecutionContextImpl multiWorkerCtx = new SqlExecutionContextImpl(engine, INITIAL_LIMIT)) {
                multiWorkerCtx.with(
                        configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(),
                        bindVariableService,
                        null,
                        -1,
                        null
                );

                // Forward RIGHT JOIN ... LIMIT 10 missing in RG 0's 10-row local prefix:
                // After task 0 runs locally, pq5 has 5 remaining tasks (= INITIAL_LIMIT + 1) so Wave 1
                // absorbs all 5 into parallel dispatch; pq6 has 6 remaining tasks and stays capped at 4.
                multiWorkerCtx.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                Assert.assertEquals(
                        5,
                        firstParallelWavePublishedTasks(
                                "SELECT t.id, w.k FROM pq5 t JOIN pq_a a ON t.k = a.k AND abs(t.v) = -1 RIGHT JOIN pq_w w ON a.k = w.k LIMIT 10",
                                multiWorkerCtx,
                                1,
                                false
                        )
                );
                Assert.assertEquals(
                        4,
                        firstParallelWavePublishedTasks(
                                "SELECT t.id, w.k FROM pq6 t JOIN pq_a a ON t.k = a.k AND abs(t.v) = -1 RIGHT JOIN pq_w w ON a.k = w.k LIMIT 10",
                                multiWorkerCtx,
                                1,
                                false
                        )
                );
                if (JitUtil.isJitSupported()) {
                    multiWorkerCtx.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                    Assert.assertEquals(
                            5,
                            firstParallelWavePublishedTasks(
                                    "SELECT t.id, w.k FROM pq5 t JOIN pq_a a ON t.k = a.k AND t.v * 3 = -1 RIGHT JOIN pq_w w ON a.k = w.k LIMIT 10",
                                    multiWorkerCtx,
                                    1,
                                    false
                            )
                    );
                    Assert.assertEquals(
                            4,
                            firstParallelWavePublishedTasks(
                                    "SELECT t.id, w.k FROM pq6 t JOIN pq_a a ON t.k = a.k AND t.v * 3 = -1 RIGHT JOIN pq_w w ON a.k = w.k LIMIT 10",
                                    multiWorkerCtx,
                                    1,
                                    false
                            )
                    );
                }

                // Backward LIMIT -10 (AsyncTailWindowRecordCursor) calls 1-arg rampUpFrameSizes() without
                // Parquet prefix capping: pq5 keeps 5 uncut row groups (not 6) and dispatches all 5 in Wave 1.
                multiWorkerCtx.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                Assert.assertEquals(
                        5,
                        firstParallelWavePublishedTasks(
                                "SELECT t.id, w.k FROM pq5 t JOIN pq_w w ON t.k = w.k WHERE abs(t.v) = -1 LIMIT -10",
                                multiWorkerCtx,
                                0,
                                true
                        )
                );
            }
        });
    }

    @Test
    public void testPushedDownLimitSizesToTheRowsLeft() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            try (RecordCursorFactory factory = select("SELECT * FROM t WHERE v = 0 LIMIT 60")) {
                final IntSupplier limit = dispatchLimitOf(factory);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(INITIAL_LIMIT, limit.getAsInt());
                    Assert.assertTrue(cursor.hasNext());
                    // 59 rows left at 1 row per frame project 59 frames, capped at 4 + 1 = 5
                    Assert.assertEquals(5, limit.getAsInt());
                }
            }
        });
    }

    @Test
    public void testRampedFramesDoNotInflateDispatchLimit() throws Exception {
        // High worker count (W=32) with ramped frames on a mid-scan RIGHT JOIN ... LIMIT 5:
        // 1) MAX_RAMP_WORKER_DIVISOR (16) bounds the ramped frame count instead of dividing by W=32.
        // 2) Row-weighted effectiveFrameCount keeps AdaptiveDispatchLimit from inflating on tiny
        //    leading empty ramped frames ahead of full-size 10_000-row frames, preventing full-table
        //    over-dispatch into the 128-slot reduce queue.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 100);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 10_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, 100);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 16);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ramped_t AS ("
                    + "SELECT x::INT id, (x % 5)::INT k, x::INT x, timestamp_sequence('2024-01-01'::TIMESTAMP, 100_000L) ts "
                    + "FROM long_sequence(600_000)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE ramped_w (k INT)");
            execute("INSERT INTO ramped_w VALUES (1), (2), (7)");

            final String sql = "SELECT t.id, w.k FROM ramped_t t RIGHT JOIN ramped_w w ON t.k = w.k WHERE t.x > 40_000 LIMIT 5";
            final int[] expectedIds = {40_001, 40_002, 40_006, 40_007, 40_011};
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 32)) {
                ctx.with(
                        configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(),
                        bindVariableService,
                        null,
                        -1,
                        null
                );
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    if (jitMode == SqlJitMode.JIT_MODE_ENABLED && !JitUtil.isJitSupported()) {
                        continue;
                    }
                    ctx.setJitMode(jitMode);
                    try (RecordCursorFactory factory = select(sql, ctx)) {
                        final RecordCursorFactory filter = findAsyncFilterInPlan(factory, ctx);
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            int count = 0;
                            while (cursor.hasNext()) {
                                Assert.assertEquals(expectedIds[count], cursor.getRecord().getInt(0));
                                count++;
                            }
                            Assert.assertEquals(expectedIds.length, count);

                            final int frameCount;
                            final int dispatched;
                            final int dispatchLimit;
                            long dispatchedRows = 0;
                            if (filter instanceof AsyncJitFilteredRecordCursorFactory jit) {
                                frameCount = jit.getFrameCount();
                                dispatched = jit.getDispatchedTaskCount();
                                dispatchLimit = jit.getDispatchLimit();
                                for (int i = 0; i < dispatched; i++) {
                                    dispatchedRows += jit.getFrameRowCount(i);
                                }
                            } else {
                                final AsyncFilteredRecordCursorFactory java = (AsyncFilteredRecordCursorFactory) filter;
                                frameCount = java.getFrameCount();
                                dispatched = java.getDispatchedTaskCount();
                                dispatchLimit = java.getDispatchLimit();
                                for (int i = 0; i < dispatched; i++) {
                                    dispatchedRows += java.getFrameRowCount(i);
                                }
                            }

                            // Capped divisor (16) keeps total frames well below uncapped W=32 (~210 frames).
                            Assert.assertTrue("expected bounded frameCount (<= 150), got " + frameCount, frameCount <= 150);
                            // Row-weighted effectiveFrameCount prevents saturating QCAP (128) or dispatching the whole table.
                            Assert.assertTrue(
                                    "expected bounded dispatchedTaskCount (< frameCount - 30), got " + dispatched + " of " + frameCount,
                                    dispatched < frameCount - 30
                            );
                            Assert.assertTrue(
                                    "expected dispatchedRows < 300_000 (50% of table), got " + dispatchedRows,
                                    dispatchedRows < 300_000
                            );
                            Assert.assertTrue(
                                    "expected bounded dispatchLimit (<= 24), got " + dispatchLimit,
                                    dispatchLimit <= 24
                            );
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testReadOfEveryRowIsUnlimited() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            try (RecordCursorFactory factory = select("SELECT * FROM t WHERE v = 0")) {
                final IntSupplier limit = dispatchLimitOf(factory);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(Integer.MAX_VALUE, limit.getAsInt());
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(Integer.MAX_VALUE, limit.getAsInt());
                }
            }
            // the LIMIT reads every row past the fifth, as questdb-connect renders OFFSET 5
            try (RecordCursorFactory factory = select("SELECT * FROM t WHERE v = 0 LIMIT 5, 9_223_372_036_854_775_807")) {
                final IntSupplier limit = dispatchLimitOf(factory);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(INITIAL_LIMIT, limit.getAsInt());
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(6_000, cursor.getRecord().getLong(0));
                    Assert.assertEquals(Integer.MAX_VALUE, limit.getAsInt());
                }
            }
        });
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

    @Test
    public void testSparseLeadingFramesBoundDispatchRamp() throws Exception {
        assertMemoryLeak(() -> {
            // 100 hourly frames of 1_000 rows each; f = frame index in [0..99]
            execute("""
                    CREATE TABLE sparse_t AS (
                        SELECT x, ((x - 1) / 1_000)::INT f,
                               CASE WHEN ((x - 1) / 1_000) = 1 THEN 'hit_f1'::VARCHAR
                                    WHEN ((x - 1) / 1_000) = 15 THEN 'hit_f15'::VARCHAR
                                    WHEN ((x - 1) / 1_000) = 84 THEN 'hit_f84'::VARCHAR
                                    ELSE 'miss'::VARCHAR END vc,
                               timestamp_sequence(0, 3_600_000) ts
                        FROM long_sequence(100_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            execute("CREATE TABLE sparse_s AS (SELECT x, x y FROM long_sequence(100_000))");

            // 1 empty leading frame -> dense hit at frame 1 on LIMIT 100:
            // dispatch limit ramps smoothly (4 + 2 = 6 after frames 0..1) and published tasks
            // stay bounded at 1 + (4 + 1) = 6 instead of saturating QCAP (128).
            final String[] oneEmptyQueries = {
                    "SELECT * FROM sparse_t WHERE vc = 'hit_f1' LIMIT 100",
                    "SELECT * FROM sparse_t WHERE f = 1 LIMIT 100"
            };
            for (String sql : oneEmptyQueries) {
                try (RecordCursorFactory factory = select(sql)) {
                    final IntSupplier limit = dispatchLimitOf(factory);
                    final IntSupplier dispatched = dispatchedTaskCountOf(factory);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        int count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(100, count);
                        // Frame 0 empty (limit = 5), frame 1 supplies all 100 rows (limit = 4, needed = 1)
                        Assert.assertEquals(INITIAL_LIMIT, limit.getAsInt());
                        Assert.assertEquals(6, dispatched.getAsInt());
                    }
                    Assert.assertEquals(2, reducedFrameCount.get());
                }
            }

            // 15 empty leading frames -> hit at frame 15 on LIMIT 10 and LIMIT 100 (forward & DESC):
            // before collecting frame 15, dispatch limit is 4 + 15 = 19, so total dispatched tasks
            // are bounded at 15 + 19 = 34 rather than saturating QCAP (128).
            final String[] fifteenEmptyQueries = {
                    "SELECT * FROM sparse_t WHERE vc = 'hit_f15' LIMIT 10",
                    "SELECT * FROM sparse_t WHERE vc = 'hit_f15' LIMIT 100",
                    "SELECT * FROM sparse_t WHERE f = 15 LIMIT 10",
                    "SELECT * FROM sparse_t WHERE vc = 'hit_f84' ORDER BY ts DESC LIMIT 100"
            };
            for (String sql : fifteenEmptyQueries) {
                try (RecordCursorFactory factory = select(sql)) {
                    final IntSupplier dispatched = dispatchedTaskCountOf(factory);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        int count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertTrue(count == 10 || count == 100);
                        Assert.assertEquals(34, dispatched.getAsInt());
                    }
                    Assert.assertEquals(16, reducedFrameCount.get());
                }
            }

            // Unknown-row-count INNER JOIN with 15 empty leading frames: ramps via 4 + c instead
            // of jumping to Integer.MAX_VALUE / QCAP (128) at frame 4.
            try (RecordCursorFactory factory = select(
                    "SELECT a.x, b.y FROM sparse_t a JOIN sparse_s b ON a.x = b.x WHERE a.vc = 'hit_f15' LIMIT 10"
            )) {
                final IntSupplier limit = dispatchLimitInPlan(factory);
                final IntSupplier dispatched = dispatchedTaskCountInPlan(factory);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    int count = 0;
                    while (cursor.hasNext()) {
                        count++;
                    }
                    Assert.assertEquals(10, count);
                    // Frame 15 returned 1_000 rows, so collectedRowCount > 0 returns to highestOneBit(16) = 16
                    Assert.assertEquals(16, limit.getAsInt());
                    Assert.assertEquals(34, dispatched.getAsInt());
                }
                Assert.assertEquals(16, reducedFrameCount.get());
            }

            // Lowering cairo.sql.parallel.filter.dispatch.limit to 1 shifts the ramp down proportionally:
            // 1 empty frame -> 1 + (1 + 1) = 3 dispatched; 15 empty frames -> 15 + (1 + 15) = 31 dispatched.
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
            try {
                try (RecordCursorFactory factory = select("SELECT * FROM sparse_t WHERE vc = 'hit_f1' LIMIT 100")) {
                    final IntSupplier dispatched = dispatchedTaskCountOf(factory);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        int count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(100, count);
                        Assert.assertEquals(3, dispatched.getAsInt());
                    }
                    Assert.assertEquals(2, reducedFrameCount.get());
                }
                try (RecordCursorFactory factory = select("SELECT * FROM sparse_t WHERE vc = 'hit_f15' LIMIT 100")) {
                    final IntSupplier dispatched = dispatchedTaskCountOf(factory);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        int count = 0;
                        while (cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(100, count);
                        Assert.assertEquals(31, dispatched.getAsInt());
                    }
                    Assert.assertEquals(16, reducedFrameCount.get());
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, INITIAL_LIMIT);
            }
        });
    }

    @Test
    public void testUnnestFanOutLimitReadsTheLastFrames() throws Exception {
        // The last row of each frame holds one element and the other rows an empty array, so the negative
        // LIMIT under UNNEST finds one row per frame, from the last frame back.
        assertMemoryLeak(() -> {
            createUnnestTable("CASE WHEN v = 0 THEN ARRAY[x::DOUBLE] ELSE ARRAY[]::DOUBLE[] END");
            try (RecordCursorFactory factory = select("SELECT t.x, u.e FROM ta t, UNNEST(t.arr) u(e) WHERE t.v >= 0 LIMIT -60")) {
                final IntSupplier limit = negativeLimitDispatchLimitOf(factory);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertRowsFrom(cursor, 41, 100);
                    Assert.assertFalse(cursor.hasNext());
                    // the scan reduced the last 60 of the 100 frames
                    Assert.assertEquals(60, reducedFrameCount.get());
                    // 1 row left at 1 row per frame: the 60 collected frames keep the limit at 32
                    Assert.assertEquals(32, limit.getAsInt());
                }
            }
        });
    }

    @Test
    public void testUnnestFanOutLimitCountsTheRowsOfUnnest() throws Exception {
        // the last row of each frame unnests into three rows, so 60 rows take the last 20 frames
        assertMemoryLeak(() -> {
            createUnnestTable("CASE WHEN v = 0 THEN ARRAY[x::DOUBLE, x::DOUBLE, x::DOUBLE] ELSE ARRAY[]::DOUBLE[] END");
            try (RecordCursorFactory factory = select("SELECT t.x, u.e FROM ta t, UNNEST(t.arr) u(e) WHERE t.v >= 0 LIMIT -60")) {
                final IntSupplier limit = negativeLimitDispatchLimitOf(factory);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    for (int i = 81; i <= 100; i++) {
                        for (int j = 0; j < 3; j++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(i * 1_000L, cursor.getRecord().getLong(0));
                        }
                    }
                    Assert.assertFalse(cursor.hasNext());
                    Assert.assertEquals(20, reducedFrameCount.get());
                    // 1 row left at 3 rows per frame: the 20 collected frames keep the limit at 16
                    Assert.assertEquals(16, limit.getAsInt());
                }
            }
        });
    }

    @Test
    public void testUnnestFanOutLimitWithoutRowsGrowsWithTheFramesRead() throws Exception {
        // every array is empty, so the scan reads every frame and finds no row
        assertMemoryLeak(() -> {
            createUnnestTable("ARRAY[]::DOUBLE[]");
            try (RecordCursorFactory factory = select("SELECT t.x, u.e FROM ta t, UNNEST(t.arr) u(e) WHERE t.v >= 0 LIMIT -10")) {
                final IntSupplier limit = negativeLimitDispatchLimitOf(factory);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(INITIAL_LIMIT, limit.getAsInt());
                    Assert.assertFalse(cursor.hasNext());
                    Assert.assertEquals(100, reducedFrameCount.get());
                    // 10 rows at 1 row, as none was found, per 100 frames, capped at 4 + 100 = 104
                    Assert.assertEquals(104, limit.getAsInt());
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

    private static IntSupplier dispatchLimitInPlan(RecordCursorFactory factory) {
        final IntSupplier[] found = new IntSupplier[1];
        final TextPlanSink sink = new TextPlanSink() {
            @Override
            public PlanSink child(Plannable p) {
                if (p instanceof AsyncJitFilteredRecordCursorFactory jitFilter) {
                    Assert.assertNull("one parallel cursor", found[0]);
                    found[0] = jitFilter::getDispatchLimit;
                } else if (p instanceof AsyncFilteredRecordCursorFactory filter) {
                    Assert.assertNull("one parallel cursor", found[0]);
                    found[0] = filter::getDispatchLimit;
                } else if (p instanceof AsyncHorizonJoinProjectionRecordCursorFactory horizon) {
                    Assert.assertNull("one parallel cursor", found[0]);
                    found[0] = horizon::getDispatchLimit;
                }
                return super.child(p);
            }
        };
        sink.of(factory, sqlExecutionContext);
        Assert.assertNotNull("no parallel cursor under " + factory.getClass().getName(), found[0]);
        return found[0];
    }

    private static IntSupplier dispatchLimitOf(RecordCursorFactory factory) {
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            if (f instanceof AsyncJitFilteredRecordCursorFactory jitFilter) {
                return jitFilter::getDispatchLimit;
            }
            if (f instanceof AsyncFilteredRecordCursorFactory filter) {
                return filter::getDispatchLimit;
            }
            if (f instanceof AsyncHorizonJoinProjectionRecordCursorFactory horizon) {
                return horizon::getDispatchLimit;
            }
        }
        throw new AssertionError("no parallel cursor under " + factory.getClass().getName());
    }

    private static IntSupplier dispatchedTaskCountInPlan(RecordCursorFactory factory) {
        final IntSupplier[] found = new IntSupplier[1];
        final TextPlanSink sink = new TextPlanSink() {
            @Override
            public PlanSink child(Plannable p) {
                if (p instanceof AsyncJitFilteredRecordCursorFactory jitFilter) {
                    Assert.assertNull("one parallel cursor", found[0]);
                    found[0] = jitFilter::getDispatchedTaskCount;
                } else if (p instanceof AsyncFilteredRecordCursorFactory filter) {
                    Assert.assertNull("one parallel cursor", found[0]);
                    found[0] = filter::getDispatchedTaskCount;
                }
                return super.child(p);
            }
        };
        sink.of(factory, sqlExecutionContext);
        Assert.assertNotNull("no parallel cursor under " + factory.getClass().getName(), found[0]);
        return found[0];
    }

    private static IntSupplier dispatchedTaskCountOf(RecordCursorFactory factory) {
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            if (f instanceof AsyncJitFilteredRecordCursorFactory jitFilter) {
                return jitFilter::getDispatchedTaskCount;
            }
            if (f instanceof AsyncFilteredRecordCursorFactory filter) {
                return filter::getDispatchedTaskCount;
            }
        }
        throw new AssertionError("no parallel cursor under " + factory.getClass().getName());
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

    // the dispatch limit of the negative LIMIT cursor of the filter under UNNEST
    private static IntSupplier negativeLimitDispatchLimitOf(RecordCursorFactory factory) {
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            if (f instanceof UnnestRecordCursorFactory unnest) {
                final RecordCursorFactory base = unnest.getUnnestBaseFactory();
                if (base instanceof AsyncJitFilteredRecordCursorFactory jitFilter) {
                    return jitFilter::getNegativeLimitDispatchLimit;
                }
                if (base instanceof AsyncFilteredRecordCursorFactory filter) {
                    return filter::getNegativeLimitDispatchLimit;
                }
            }
        }
        throw new AssertionError("no parallel filter under UNNEST in " + factory.getClass().getName());
    }

    private static void findFactory(RecordCursorFactory factory, Class<? extends RecordCursorFactory> factoryClass) {
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            if (f.getClass() == factoryClass) {
                return;
            }
        }
        throw new AssertionError("no " + factoryClass.getName() + " under " + factory.getClass().getName());
    }

    private void assertFilterLimitSizesToTheRowsLeft(Class<? extends RecordCursorFactory> filterFactoryClass) throws Exception {
        try (RecordCursorFactory factory = select("SELECT * FROM t WHERE v = 0 LIMIT 0, 60")) {
            // the filter runs on the factory class the test asks for
            findFactory(factory, filterFactoryClass);
            final IntSupplier limit = dispatchLimitOf(factory);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                // LimitRecordCursorFactory announced a limited read, no frame is collected yet
                Assert.assertEquals(INITIAL_LIMIT, limit.getAsInt());
                // the first row comes from frame 0: 59 rows left project 59 frames, capped at 4 + 1 = 5
                assertRows(cursor, 1);
                Assert.assertEquals(5, limit.getAsInt());
                assertRowsFrom(cursor, 2, 10);
                // 50 rows left, 10 frames collected: project 50 frames, capped at 4 + 10 = 14
                Assert.assertEquals(14, limit.getAsInt());
                assertRowsFrom(cursor, 11, 60);
                // 1 row left at 1 row per frame: the 60 collected frames keep the limit at 32
                Assert.assertEquals(32, limit.getAsInt());
                Assert.assertFalse(cursor.hasNext());

                // toTop() restarts the read, and the LIMIT skips no row, which collects frame 0
                cursor.toTop();
                Assert.assertEquals(5, limit.getAsInt());
                assertRows(cursor, 10);
                Assert.assertEquals(14, limit.getAsInt());
            }
        }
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

    private int firstParallelWavePublishedTasks(
            String sql,
            SqlExecutionContext ctx,
            int firstParallelTaskIndex,
            boolean isExpectEmpty
    ) throws Exception {
        final int[] wave1Published = {-1};
        final long pubBefore = engine.getMessageBus().getPageFrameReducePubSeq(0).current();
        PageFrameSequence.setReducedCheckHookForTesting(taskIndex -> {
            if (taskIndex == firstParallelTaskIndex && wave1Published[0] == -1) {
                wave1Published[0] = (int) (engine.getMessageBus().getPageFrameReducePubSeq(0).current() - pubBefore);
            }
        });
        try (RecordCursorFactory factory = select(sql, ctx);
             RecordCursor cursor = factory.getCursor(ctx)) {
            final RecordCursorFactory filter = findAsyncFilterInPlan(factory, ctx);
            int rowCount = 0;
            while (cursor.hasNext()) {
                rowCount++;
            }
            if (isExpectEmpty) {
                Assert.assertEquals(0, rowCount);
                // AsyncTailWindowRecordCursor keeps Parquet RGs uncut (5 frames, not 6).
                final int frameCount = filter instanceof AsyncJitFilteredRecordCursorFactory jit
                        ? jit.getFrameCount()
                        : ((AsyncFilteredRecordCursorFactory) filter).getFrameCount();
                Assert.assertEquals(5, frameCount);
            } else {
                Assert.assertEquals(2, rowCount);
            }
        } finally {
            PageFrameSequence.setReducedCheckHookForTesting(null);
        }
        return wave1Published[0];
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
