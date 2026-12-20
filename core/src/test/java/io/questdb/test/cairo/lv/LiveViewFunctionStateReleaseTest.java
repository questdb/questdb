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

package io.questdb.test.cairo.lv;

import io.questdb.PropertyKey;
import io.questdb.cairo.lv.LiveViewCheckpointRepairSession;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewRepairRuntime;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * A refresh turn initializes the functions of the view's compiled plans and must release
 * their cursor-scoped state before it ends. VARCHAR json_extract() allocates two result
 * buffers of {@code cairo.sql.string.function.buffer.max.size} in init(), and the typed
 * variant one, and cursorClosed() frees them, so the NATIVE_DIRECT_UTF8_SINK tag shows
 * whether a turn left them allocated. json_extract() keeps a small padded copy of the last
 * JSON document it parsed until it closes, so the assertions allow less than one buffer.
 */
public class LiveViewFunctionStateReleaseTest extends AbstractLiveViewTest {
    private static final String FIRST_ROWS = """
            INSERT INTO base (ts, sym, px, j) VALUES
              ('2026-08-07T12:00:00.000000Z','A',1.0,'{"k":"a"}'),
              ('2026-08-07T12:00:01.000000Z','B',2.0,'{"k":"bb"}'),
              ('2026-08-07T12:00:02.000000Z','A',4.0,NULL),
              ('2026-08-07T12:00:03.000000Z','A',8.0,'{"k":"a"}')""";
    private static final String SECOND_ROWS = """
            INSERT INTO base (ts, sym, px, j) VALUES
              ('2026-08-07T12:00:04.000000Z','B',16.0,'{"k":"a"}'),
              ('2026-08-07T12:00:05.000000Z','A',32.0,'{"k":"ccc"}')""";
    private static final String WINDOW = "PARTITION BY sym ORDER BY ts ROWS 10 PRECEDING";

    @Test
    public void testAnchorExpressionReleasesFunctionState() throws Exception {
        // The anchor moves to the next day at 12:00:03, which resets each partition's sum.
        assertMemoryLeak(() -> assertViewKeepsNoFunctionState(
                "SELECT ts, sym, j, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts"
                        + " ANCHOR EXPRESSION timestamp_floor('1d', json_extract(j, '$.t')::timestamp))",
                "SELECT ts, sym, j, sum(px) OVER (PARTITION BY sym, timestamp_floor('1d', json_extract(j, '$.t')::timestamp)"
                        + " ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) s FROM base",
                """
                        INSERT INTO base (ts, sym, px, j) VALUES
                          ('2026-08-07T12:00:00.000000Z','A',1.0,'{"t":"2026-08-07T00:00:00.000000Z"}'),
                          ('2026-08-07T12:00:01.000000Z','B',2.0,'{"t":"2026-08-07T00:00:00.000000Z"}'),
                          ('2026-08-07T12:00:02.000000Z','A',4.0,'{"t":"2026-08-07T00:00:00.000000Z"}'),
                          ('2026-08-07T12:00:03.000000Z','A',8.0,'{"t":"2026-08-08T00:00:00.000000Z"}')""",
                """
                        INSERT INTO base (ts, sym, px, j) VALUES
                          ('2026-08-07T12:00:04.000000Z','B',16.0,'{"t":"2026-08-08T00:00:00.000000Z"}'),
                          ('2026-08-07T12:00:05.000000Z','A',32.0,'{"t":"2026-08-08T00:00:00.000000Z"}')""",
                """
                        ts\tsym\tj\ts
                        2026-08-07T12:00:00.000000Z\tA\t{"t":"2026-08-07T00:00:00.000000Z"}\t1.0
                        2026-08-07T12:00:01.000000Z\tB\t{"t":"2026-08-07T00:00:00.000000Z"}\t2.0
                        2026-08-07T12:00:02.000000Z\tA\t{"t":"2026-08-07T00:00:00.000000Z"}\t5.0
                        2026-08-07T12:00:03.000000Z\tA\t{"t":"2026-08-08T00:00:00.000000Z"}\t8.0
                        2026-08-07T12:00:04.000000Z\tB\t{"t":"2026-08-08T00:00:00.000000Z"}\t16.0
                        2026-08-07T12:00:05.000000Z\tA\t{"t":"2026-08-08T00:00:00.000000Z"}\t40.0
                        """
        ));
    }

    @Test
    public void testFilterReleasesFunctionState() throws Exception {
        assertMemoryLeak(() -> assertViewKeepsNoFunctionState(
                "SELECT ts, sym, px, sum(px) OVER (" + WINDOW + ") s FROM base WHERE json_extract(j, '$.k') = 'a'",
                """
                        ts\tsym\tpx\ts
                        2026-08-07T12:00:00.000000Z\tA\t1.0\t1.0
                        2026-08-07T12:00:03.000000Z\tA\t8.0\t9.0
                        2026-08-07T12:00:04.000000Z\tB\t16.0\t16.0
                        """
        ));
    }

    @Test
    public void testInputProjectionReleasesFunctionState() throws Exception {
        // The planner evaluates json_extract() in a projection below the window.
        assertMemoryLeak(() -> assertViewKeepsNoFunctionState(
                "SELECT ts, sym, json_extract(j, '$.k') k, sum(px) OVER (" + WINDOW + ") s FROM base",
                """
                        ts\tsym\tk\ts
                        2026-08-07T12:00:00.000000Z\tA\ta\t1.0
                        2026-08-07T12:00:01.000000Z\tB\tbb\t2.0
                        2026-08-07T12:00:02.000000Z\tA\t\t5.0
                        2026-08-07T12:00:03.000000Z\tA\ta\t13.0
                        2026-08-07T12:00:04.000000Z\tB\ta\t18.0
                        2026-08-07T12:00:05.000000Z\tA\tccc\t45.0
                        """
        ));
    }

    @Test
    public void testMixedPartitionKeysReleaseFunctionState() throws Exception {
        // Window functions over different PARTITION BY keys share no checkpoint key projector.
        assertMemoryLeak(() -> {
            assertViewKeepsNoFunctionState(
                    "SELECT ts, sym, px, sum(px) OVER (" + WINDOW + ") s,"
                            + " sum(px) OVER (PARTITION BY length(json_extract(j, '$.k')) ORDER BY ts ROWS 10 PRECEDING) t FROM base",
                    """
                            ts\tsym\tpx\ts\tt
                            2026-08-07T12:00:00.000000Z\tA\t1.0\t1.0\t1.0
                            2026-08-07T12:00:01.000000Z\tB\t2.0\t2.0\t2.0
                            2026-08-07T12:00:02.000000Z\tA\t4.0\t5.0\t4.0
                            2026-08-07T12:00:03.000000Z\tA\t8.0\t13.0\t9.0
                            2026-08-07T12:00:04.000000Z\tB\t16.0\t18.0\t25.0
                            2026-08-07T12:00:05.000000Z\tA\t32.0\t45.0\t32.0
                            """
            );
            Assert.assertNull(engine.getLiveViewRegistry().getViewInstance("lv").getCompiledPlan()
                    .getWindowFactory().getCheckpointKeyProjector());
        });
    }

    @Test
    public void testOutputProjectionReleasesFunctionState() throws Exception {
        // The planner evaluates json_extract() in a projection above the window, beside the
        // window function's result.
        assertMemoryLeak(() -> assertViewKeepsNoFunctionState(
                "SELECT ts, sym, json_extract(j, '$.k') = 'a' AND sum(px) OVER (" + WINDOW + ") > 1 s FROM base",
                """
                        ts\tsym\ts
                        2026-08-07T12:00:00.000000Z\tA\tfalse
                        2026-08-07T12:00:01.000000Z\tB\tfalse
                        2026-08-07T12:00:02.000000Z\tA\tfalse
                        2026-08-07T12:00:03.000000Z\tA\ttrue
                        2026-08-07T12:00:04.000000Z\tB\ttrue
                        2026-08-07T12:00:05.000000Z\tA\tfalse
                        """
        ));
    }

    @Test
    public void testParkedRepairReleasesFunctionState() throws Exception {
        // An out-of-order row two days below the head repairs in the isolated runtime, whose
        // plan is a second compile with a filter of its own. A one-row replay budget parks the
        // repair at the end of every turn, and the turn that resumes it initializes the filter
        // again before it reads a row.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_PER_SEGMENT_ENABLED, "false");
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tx (created_at TIMESTAMP, account_id SYMBOL NOCACHE INDEX CAPACITY 4,"
                    + " amount DOUBLE, j VARCHAR) TIMESTAMP(created_at) PARTITION BY HOUR WAL");
            final StringBuilder seed = new StringBuilder();
            for (int day = 2; day <= 4; day++) {
                for (int account = 1; account <= 4; account++) {
                    if (!seed.isEmpty()) {
                        seed.append(", ");
                    }
                    seed.append(txRow(day, account, account, account == 4 ? "b" : "a"));
                }
            }
            execute("INSERT INTO tx (created_at, account_id, amount, j) VALUES " + seed);
            drainWalQueue();
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS"
                    + " SELECT created_at, account_id, sum(amount) OVER w AS cumulative_sum FROM tx"
                    + " WHERE json_extract(j, '$.k') = 'a'"
                    + " WINDOW w AS (PARTITION BY account_id ORDER BY created_at ANCHOR DAILY '00:00')");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                execute("INSERT INTO tx (created_at, account_id, amount, j) VALUES "
                        + txRow(5, 1, 1, "a") + ", " + txRow(5, 2, 2, "a"));
                drainWalQueue();
                driveRefreshToQuiescence(job);
                final long before = utf8SinkMemory();

                execute("INSERT INTO tx (created_at, account_id, amount, j) VALUES " + txRow(2, 3, 1, "a"));
                drainWalQueue();
                driveUntilParked(job, "lv");
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                final LiveViewRepairRuntime runtime = instance.getRepairRuntime();
                final LiveViewCheckpointRepairSession parked = instance.getSuspendedRepair();
                Assert.assertNotNull("the repair must run in the isolated runtime", runtime);
                Assert.assertSame(runtime.getWindowFactory(), parked.getWindowFactory());
                assertKeptNoFunctionState(before);

                driveRefreshToQuiescence(job);
                Assert.assertNull(instance.getSuspendedRepair());
                assertKeptNoFunctionState(before);
            }
            assertNoRefreshFaults("lv");
            TestUtils.assertSqlCursors(
                    engine,
                    sqlExecutionContext,
                    "SELECT created_at, account_id, sum(amount) OVER (PARTITION BY account_id,"
                            + " timestamp_floor('1d', created_at) ORDER BY created_at"
                            + " ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cumulative_sum"
                            + " FROM tx WHERE json_extract(j, '$.k') = 'a' ORDER BY 2, 1",
                    "(lv) ORDER BY 2, 1",
                    LOG,
                    true
            );
        });
    }

    @Test
    public void testPartitionByReleasesFunctionState() throws Exception {
        // NULL JSON yields a key of its own; length() reads it as -1.
        assertMemoryLeak(() -> assertViewKeepsNoFunctionState(
                "SELECT ts, sym, sum(px) OVER (PARTITION BY length(json_extract(j, '$.k')) ORDER BY ts ROWS 10 PRECEDING) s FROM base",
                """
                        ts\tsym\ts
                        2026-08-07T12:00:00.000000Z\tA\t1.0
                        2026-08-07T12:00:01.000000Z\tB\t2.0
                        2026-08-07T12:00:02.000000Z\tA\t4.0
                        2026-08-07T12:00:03.000000Z\tA\t9.0
                        2026-08-07T12:00:04.000000Z\tB\t25.0
                        2026-08-07T12:00:05.000000Z\tA\t32.0
                        """
        ));
    }

    @Test
    public void testRepairReleasesKeyFunctionState() throws Exception {
        // An out-of-order row in an expression-keyed ROWS view runs the repair's key discovery,
        // which initializes the checkpoint key projector's own copy of the PARTITION BY
        // expression.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            final String viewSql = "SELECT ts, sym, sum(px) OVER (PARTITION BY length(json_extract(j, '$.k'))"
                    + " ORDER BY ts ROWS 10 PRECEDING) s FROM base";
            createBaseAndView(viewSql);
            execute(FIRST_ROWS);
            execute(SECOND_ROWS);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                final long before = utf8SinkMemory();
                execute("INSERT INTO base (ts, sym, px, j) VALUES ('2026-08-07T12:00:02.500000Z','B',64.0,'{\"k\":\"a\"}')");
                drainWalQueue();
                final long repairsBefore = countHeadMissRepairs(job);
                driveRefreshToQuiescence(job);
                Assert.assertEquals("the row must be repaired in place", repairsBefore + 1, countHeadMissRepairs(job));
                assertKeptNoFunctionState(before);
            }
            assertViewMatches(
                    viewSql,
                    """
                            ts\tsym\ts
                            2026-08-07T12:00:00.000000Z\tA\t1.0
                            2026-08-07T12:00:01.000000Z\tB\t2.0
                            2026-08-07T12:00:02.000000Z\tA\t4.0
                            2026-08-07T12:00:02.500000Z\tB\t65.0
                            2026-08-07T12:00:03.000000Z\tA\t73.0
                            2026-08-07T12:00:04.000000Z\tB\t89.0
                            2026-08-07T12:00:05.000000Z\tA\t32.0
                            """
            );
        });
    }

    @Test
    public void testTurnOverInvalidatedViewFindsNoPlan() throws Exception {
        // Invalidation frees the view's compiled plans. A turn that reaches the view afterwards
        // returns without refreshing it and has no plan to release.
        assertMemoryLeak(() -> {
            createBaseAndView("SELECT ts, sym, px, sum(px) OVER (" + WINDOW + ") s FROM base WHERE json_extract(j, '$.k') = 'a'");
            execute(FIRST_ROWS);
            refreshKeepingNoFunctionState();
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            engine.invalidateLiveView(instance, "test invalidation");
            Assert.assertTrue(instance.isInvalid());
            Assert.assertNull(instance.getCompiledPlan());
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                Assert.assertFalse(job.refreshInstanceForTest(instance, instance.getLastProcessedSeqTxn()));
            }
            Assert.assertTrue(instance.isInvalid());
            Assert.assertNull(instance.getCompiledPlan());
        });
    }

    @Test
    public void testWindowFunctionArgumentReleasesFunctionState() throws Exception {
        // length() reads NULL JSON as -1, and a framed sum() returns DOUBLE.
        assertMemoryLeak(() -> assertViewKeepsNoFunctionState(
                "SELECT ts, sym, sum(length(json_extract(j, '$.k'))) OVER (" + WINDOW + ") s FROM base",
                """
                        ts\tsym\ts
                        2026-08-07T12:00:00.000000Z\tA\t1.0
                        2026-08-07T12:00:01.000000Z\tB\t2.0
                        2026-08-07T12:00:02.000000Z\tA\t0.0
                        2026-08-07T12:00:03.000000Z\tA\t1.0
                        2026-08-07T12:00:04.000000Z\tB\t3.0
                        2026-08-07T12:00:05.000000Z\tA\t4.0
                        """
        ));
    }

    private static String txRow(int day, int hour, int account, String key) {
        return "('2026-01-0" + day + "T0" + hour + ":00:00.000000Z', 'acct-" + account + "', 1.0, '{\"k\":\"" + key + "\"}')";
    }

    private static long utf8SinkMemory() {
        return Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
    }

    private void assertKeptNoFunctionState(long before) {
        final long kept = utf8SinkMemory() - before;
        final int bufferSize = configuration.getStrFunctionMaxBufferLength();
        if (kept >= bufferSize) {
            Assert.fail("the refresh kept " + kept + " bytes of UTF-8 sinks, json_extract() buffers are " + bufferSize + " bytes each");
        }
    }

    private void assertViewKeepsNoFunctionState(String viewSql, String expected) throws Exception {
        assertViewKeepsNoFunctionState(viewSql, viewSql, FIRST_ROWS, SECOND_ROWS, expected);
    }

    private void assertViewKeepsNoFunctionState(
            String viewSql,
            String recomputeSql,
            String firstRows,
            String secondRows,
            String expected
    ) throws Exception {
        createBaseAndView(viewSql);
        execute(firstRows);
        refreshKeepingNoFunctionState();
        // The second turn initializes the functions again after the first released them.
        execute(secondRows);
        refreshKeepingNoFunctionState();
        assertViewMatches(recomputeSql, expected);
    }

    private void assertViewMatches(String recomputeSql, String expected) throws Exception {
        assertNoRefreshFaults("lv");
        assertQuery("SELECT * FROM lv")
                .noLeakCheck()
                .timestamp("ts")
                .expectSize()
                .returns(expected);
        TestUtils.assertSqlCursors(
                engine,
                sqlExecutionContext,
                "(" + recomputeSql + ") ORDER BY 2, 1",
                "(lv) ORDER BY 2, 1",
                LOG,
                true
        );
    }

    private void createBaseAndView(String viewSql) throws Exception {
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, px DOUBLE, j VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + viewSql);
    }

    private void refreshKeepingNoFunctionState() {
        drainWalQueue();
        final long before = utf8SinkMemory();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveSeedToCompletion(job, "lv");
            driveRefreshToQuiescence(job);
        }
        assertKeptNoFunctionState(before);
    }
}
