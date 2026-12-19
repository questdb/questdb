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

package io.questdb.test.cairo.mv;

import io.questdb.Bootstrap;
import io.questdb.PropBootstrapConfiguration;
import io.questdb.PropertyKey;
import io.questdb.cairo.*;
import io.questdb.cairo.file.BlockFileWriter;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewTimerJob;
import io.questdb.cairo.wal.WalPurgeJob;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlParser;
import io.questdb.client.Sender;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.line.LineUdpSender;
import io.questdb.client.network.NetworkFacadeImpl;
import io.questdb.cutlass.http.processors.LineHttpProcessorState;
import io.questdb.log.LogFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.network.Net;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.test.TestServerMain;
import io.questdb.test.TestTimestampType;
import io.questdb.test.cutlass.http.SendAndReceiveRequestBuilder;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

import static io.questdb.cairo.wal.WalUtils.WAL_NAME_BASE;
import static io.questdb.test.cairo.mv.MatViewPeriodRefreshTest.replaceRange;
import static io.questdb.test.cairo.mv.MatViewTest.parseFloorPartialTimestamp;
import static io.questdb.test.tools.TestUtils.assertContains;

@RunWith(Parameterized.class)
public class MatViewReloadOnRestartTest extends AbstractBootstrapTest {
    private static final String[] PORTS_DISABLED_ENVS = {
            PropertyKey.DEV_MODE_ENABLED.getEnvVarName(), "true",
            PropertyKey.LINE_TCP_ENABLED.getEnvVarName(), "false",
            PropertyKey.LINE_UDP_ENABLED.getEnvVarName(), "false",
            PropertyKey.HTTP_MIN_ENABLED.getEnvVarName(), "false",
            PropertyKey.HTTP_ENABLED.getEnvVarName(), "false",
            PropertyKey.PG_ENABLED.getEnvVarName(), "false"
    };
    private static final LogCapture capture = new LogCapture();
    private final TestTimestampType timestampType;

    public MatViewReloadOnRestartTest(TestTimestampType timestampType) {
        this.timestampType = timestampType;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> testParams() {
        return Arrays.asList(new Object[][]{
                {TestTimestampType.MICRO}, {TestTimestampType.NANO}
        });
    }

    private static void assertSql(TestServerMain serverMain, final String expected, final String sql) {
        serverMain.assertSql(sql, expected);
    }

    private static void createMatView(TestServerMain serverMain) {
        execute(serverMain, "create materialized view price_1h as (select sym, last(price) as price, ts from base_price sample by 1h) partition by DAY");
    }

    private static void execute(TestServerMain serverMain, final String sql) {
        serverMain.execute(sql);
    }

    private static Bootstrap newBootstrapWithClock(MicrosecondClock microsecondClock, Map<String, String> envs) {
        Map<String, String> env = new HashMap<>(System.getenv());
        env.putAll(envs);
        return new Bootstrap(
                new PropBootstrapConfiguration() {
                    @Override
                    public Map<String, String> getEnv() {
                        return env;
                    }
                },
                getServerMainArgs()
        ) {
            @Override
            public MicrosecondClock getMicrosecondClock() {
                return microsecondClock != null ? microsecondClock : super.getMicrosecondClock();
            }
        };
    }

    @NotNull
    private static TestServerMain startMainPortsDisabled() {
        return startWithEnvVariables0(PORTS_DISABLED_ENVS);
    }

    // The extra settings come after the ones that disable the ports, so they can override them.
    @NotNull
    private static TestServerMain startMainPortsDisabled(MicrosecondClock microsecondClock, String... extraEnvs) {
        assert extraEnvs.length % 2 == 0;
        ((MicrosTimestampDriver) (MicrosTimestampDriver.INSTANCE)).setTicker(microsecondClock);
        ((NanosTimestampDriver) (NanosTimestampDriver.INSTANCE)).setTicker((NanosecondClock) () -> NanosTimestampDriver.INSTANCE.fromMicros(microsecondClock.getTicks()));

        final String[] envs = Arrays.copyOf(PORTS_DISABLED_ENVS, PORTS_DISABLED_ENVS.length + extraEnvs.length);
        System.arraycopy(extraEnvs, 0, envs, PORTS_DISABLED_ENVS.length, extraEnvs.length);
        return startWithEnvVariables0(microsecondClock, envs);
    }

    private static TestServerMain startWithEnvVariables0(String... envs) {
        return startWithEnvVariables0(null, envs);
    }

    private static TestServerMain startWithEnvVariables0(MicrosecondClock microsecondClock, String... envs) {
        assert envs.length % 2 == 0;

        Map<String, String> envMap = new HashMap<>();
        for (int i = 0; i < envs.length; i += 2) {
            envMap.put(envs[i], envs[i + 1]);
        }
        TestServerMain serverMain = new TestServerMain(newBootstrapWithClock(microsecondClock, envMap)) {
            @Override
            protected void setupMatViewJobs(
                    WorkerPool mvWorkerPool,
                    CairoEngine engine,
                    int sharedQueryWorkerCount
            ) {
            }

            @Override
            protected void setupWalApplyJob(
                    WorkerPool workerPool,
                    CairoEngine engine,
                    int sharedQueryWorkerCount
            ) {
            }
        };
        serverMain.start();
        return serverMain;
    }

    @Before
    @Override
    public void setUp() {
        LogFactory.enableGuaranteedLogging(LineHttpProcessorState.class);
        super.setUp();
        capture.start();
        TestUtils.unchecked(() -> createDummyConfiguration());
    }

    @After
    @Override
    public void tearDown() throws Exception {
        capture.stop();
        super.tearDown();
        LogFactory.disableGuaranteedLogging(LineHttpProcessorState.class);
    }

    @Test
    public void testBootLoadKeepsViewValidOnBaseTableTruncateInGap() throws Exception {
        // The boot path (buildViewGraphs, forceCreateState=false) loads a view whose base table was truncated in
        // the unscanned WAL gap past its persisted last-refresh base txn as valid, as the promote-hydrate path
        // does. The first refresh scans the gap: the TRUNCATE cut drops the interval of the 12:30 row written
        // before the truncate, so the view keeps its 12:00 bucket and adds the 20:00 bucket written after it.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain main1 = startMainPortsDisabled()) {
                execute(main1, "create table b (sym symbol, val double, ts timestamp) timestamp(ts) partition by DAY WAL");
                execute(main1, "create materialized view bm as (select ts, count() cnt from b sample by 1h) partition by DAY");
                execute(main1, "insert into b values ('a', 1.0, '2024-09-10T12:00')");
                try (var refreshJob = createMatViewRefreshJob(main1.getEngine())) {
                    drainWalAndMatViewQueues(refreshJob, main1.getEngine());
                }
                // A row before the truncate, the truncate and a later bucket; apply ONLY the base WAL, so the view
                // stays behind with the truncate sitting in the gap past its persisted last-refresh base txn.
                execute(main1, "insert into b values ('a', 2.0, '2024-09-10T12:30')");
                execute(main1, "truncate table b");
                execute(main1, "insert into b values ('a', 9.0, '2024-09-10T20:00')");
                drainWalQueue(main1.getEngine());
            }

            try (final TestServerMain main2 = startMainPortsDisabled()) {
                try (var refreshJob = createMatViewRefreshJob(main2.getEngine())) {
                    drainWalAndMatViewQueues(refreshJob, main2.getEngine());
                }
                assertSql(
                        main2,
                        "view_status\tinvalidation_reason\tcaught_up\nvalid\t\ttrue\n",
                        "select view_status, invalidation_reason, refresh_base_table_txn = base_table_txn caught_up from materialized_views where view_name = 'bm'"
                );
                assertSql(
                        main2,
                        """
                                ts\tcnt
                                2024-09-10T12:00:00.000000Z\t1
                                2024-09-10T20:00:00.000000Z\t1
                                """,
                        "bm order by ts"
                );
            }
        });
    }

    @Test
    public void testMatViewsCheckUpdates() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain main1 = startWithEnvVariables0(
                    PropertyKey.DEV_MODE_ENABLED.getEnvVarName(), "true",
                    PropertyKey.HTTP_MIN_ENABLED.getEnvVarName(), "false",
                    PropertyKey.PG_ENABLED.getEnvVarName(), "false"
            )) {
                executeWithRewriteTimestamp(main1);

                createMatView(main1);

                execute(
                        main1,
                        "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                                ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                                ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                                ",('gbpusd', 1.321, '2024-09-10T13:02')"
                );
                drainWalQueue(main1.getEngine());

                try (MatViewRefreshJob refreshJob = createMatViewRefreshJob(main1.getEngine())) {
                    drainWalAndMatViewQueues(refreshJob, main1.getEngine());

                    assertSql(
                            main1,
                            replaceExpectedTimestamp(
                                    """
                                            sym\tprice\tts
                                            gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                            jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                            gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                            """),
                            "price_1h order by ts, sym"
                    );

                    execute(
                            main1, "insert into base_price values('gbpusd', 1.319, '2024-09-10T12:05')" +
                                    ",('gbpusd', 1.325, '2024-09-10T13:03')"
                    );

                    drainWalAndMatViewQueues(refreshJob, main1.getEngine());

                    String expected = """
                            sym\tprice\tts
                            gbpusd\t1.319\t2024-09-10T12:00:00.000000Z
                            jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                            gbpusd\t1.325\t2024-09-10T13:00:00.000000Z
                            """;

                    assertSql(main1, replaceExpectedTimestamp(expected), "select sym, last(price) as price, ts from base_price sample by 1h order by ts, sym");
                    assertSql(main1, replaceExpectedTimestamp(expected), "price_1h order by ts, sym");

                    assertLineError(Transport.HTTP, main1, refreshJob, replaceExpectedTimestamp(expected));
                    assertLineError(Transport.UDP, main1, refreshJob, replaceExpectedTimestamp(expected));
                    assertLineError(Transport.TCP, main1, refreshJob, replaceExpectedTimestamp(expected));
                }

                new SendAndReceiveRequestBuilder().withPort(HTTP_PORT).execute(
                        """
                                POST /imp?name=price_1h HTTP/1.1\r
                                Host: localhost:9010\r
                                User-Agent: curl/7.71.1\r
                                Accept: */*\r
                                Content-Length: 243\r
                                Content-Type: multipart/form-data; boundary=----WebKitFormBoundaryOsOAD9cPKyHuxyBV\r
                                \r
                                ------WebKitFormBoundaryOsOAD9cPKyHuxyBV\r
                                Content-Disposition: form-data; name="data"\r
                                \r
                                col_a,ts\r
                                1000,1000\r
                                2000,2000\r
                                3000,3000\r
                                \r
                                ------WebKitFormBoundaryOsOAD9cPKyHuxyBV--""",
                        """
                                HTTP/1.1 200 OK\r
                                Server: questDB/1.0\r
                                Date: Thu, 1 Jan 1970 00:00:00 GMT\r
                                Transfer-Encoding: chunked\r
                                Content-Type: text/plain; charset=utf-8\r
                                \r
                                2f\r
                                cannot modify materialized view [view=price_1h]\r
                                00\r
                                """
                );
            }
        });
    }

    // Regression: a pre-first-refresh backfill must survive a server restart even when max(base_ts)
    // later retreats into the backfilled row's [R, R+LIMIT) window (see the in-memory variant
    // testMatViewBackfillFrontierSurvivesBaseRetreatBeforeFirstRefresh in MatViewTest).
    //
    // Here max(base_ts) lands BETWEEN R and R+LIMIT after the drop, so REPLACE_RANGE.hi WOULD cover R
    // if the boundary retreated. max(view_ts) cannot protect R because R IS the view's max (it is the
    // only row), so the protection rests entirely on the backfillFrontier. Before the fix the frontier
    // was in-memory only and reset to Long.MIN_VALUE on restart, letting the boundary slide back over R
    // and a FULL refresh silently wipe it. The fix persists the frontier to the _mv.s state file (block
    // type MAT_VIEW_STATE_FORMAT_EXTRA_FROZEN_MSG_TYPE) on the backfill apply path and restores it on
    // restart, so the boundary stays pinned and R survives.
    //
    // The control variant testBackfillSurvivesBaseRetreatWithoutRestart runs the same sequence WITHOUT
    // the restart; both must now agree that R survives.
    @Test
    public void testBackfillSurvivesBaseRetreatAcrossRestart() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestMicroClock testClock = new TestMicroClock(parseFloorPartialTimestamp("2024-09-12T00:00:00.000000Z"));

            // The frontier is advanced on the WAL apply path (reconstructBackfillFrontier) to the
            // minimal protective anchor for the backfilled row: bucketEnd + LIMIT. R = 09-10T18:00
            // (1h bucket end 09-10T19:00) + 2 days = 09-12T19:00. (The commit-time validator no
            // longer advances it -- see testMatViewBackfillFrontierAdvancesOnApplyNotCommit.)
            final long expectedFrontier = timestampType.getDriver().parseFloorLiteral("2024-09-12T19:00:00.000000Z");

            try (final TestServerMain main1 = startMainPortsDisabled(testClock)) {
                executeWithRewriteTimestamp(main1);

                // THREE base rows; 09-12T12:00 is the intermediate row that becomes base_max after
                // we drop 09-13.
                execute(
                        main1,
                        "insert into base_price values('a', 5.0, '2024-09-10T12:00')" +
                                ",('a', 7.0, '2024-09-12T12:00')" +
                                ",('a', 9.0, '2024-09-13T12:00')"
                );
                execute(
                        main1,
                        "create materialized view price_1h refresh manual deferred as " +
                                "select sym, last(price) as price, ts from base_price sample by 1h;"
                );
                execute(main1, "alter materialized view price_1h set refresh limit 2 days;");
                drainWalQueue(main1.getEngine());

                final TableToken viewToken = main1.getEngine().getTableTokenIfExists("price_1h");
                Assert.assertNotNull(viewToken);
                final MatViewState viewState = main1.getEngine().getMatViewStateStore().getViewState(viewToken);
                Assert.assertNotNull(viewState);

                // Pre-first-refresh window: do NOT refresh. Wall clock 09-13T12:30.
                // anchor = min(max(base)=09-13T12:00, now) = 09-13T12:00; boundary = 09-11T12:00.
                // Backfill R = 09-10T18:00 < 09-11T12:00 -> ACCEPTED (frozen). The apply path then
                // records backfillFrontier = bucketEnd(09-10T19:00) + LIMIT(2d) = 09-12T19:00, the
                // minimal anchor that keeps R frozen (boundary stays at-or-above R's bucket end).
                testClock.micros.set(parseFloorPartialTimestamp("2024-09-13T12:30:00.000000Z"));
                execute(main1, "insert into price_1h values('a', 1.0, '2024-09-10T18:00')");
                drainWalQueue(main1.getEngine());

                // R is present, and the frontier was recorded, BEFORE the restart.
                assertSql(
                        main1,
                        replaceExpectedTimestamp("""
                                sym\tprice\tts
                                a\t1.0\t2024-09-10T18:00:00.000000Z
                                """),
                        "price_1h order by ts"
                );
                Assert.assertEquals(expectedFrontier, viewState.getBackfillFrontier());
            }

            // RESTART. The frontier is persisted to _mv.s and must be restored (no longer MIN_VALUE).
            try (final TestServerMain main2 = startMainPortsDisabled(testClock)) {
                final TableToken viewToken = main2.getEngine().getTableTokenIfExists("price_1h");
                Assert.assertNotNull(viewToken);
                final MatViewState viewState = main2.getEngine().getMatViewStateStore().getViewState(viewToken);
                Assert.assertNotNull(viewState);
                Assert.assertEquals("backfill frontier must be restored from _mv.s on restart", expectedFrontier, viewState.getBackfillFrontier());

                // R is still present after restart (it lives in the view table on disk).
                assertSql(
                        main2,
                        replaceExpectedTimestamp("""
                                sym\tprice\tts
                                a\t1.0\t2024-09-10T18:00:00.000000Z
                                """),
                        "price_1h order by ts"
                );

                // Drop 09-13 so max(base_ts) retreats to 09-12T12:00, which sits BETWEEN
                // R=09-10T18:00 and R+2d=09-12T18:00.
                execute(main2, "alter table base_price drop partition list '2024-09-13'");
                drainWalQueue(main2.getEngine());

                try (MatViewRefreshJob refreshJob = createMatViewRefreshJob(main2.getEngine())) {
                    execute(main2, "refresh materialized view price_1h full;");
                    drainWalAndMatViewQueues(refreshJob, main2.getEngine());
                }

                // VERDICT: R SURVIVES. The restored frontier (09-12T19:00) keeps the boundary at
                // 09-10T19:00, the backfilled bucket's exclusive end, so REPLACE_RANGE never reaches R.
                // 09-12 is recomputed from base; 09-13 is gone (its base partition was dropped). Crucially,
                // NO base-derived row appears at 09-10T12:00 -- that would mean the boundary retreated and
                // wiped the user's backfill.
                assertSql(
                        main2,
                        replaceExpectedTimestamp("""
                                sym\tprice\tts
                                a\t1.0\t2024-09-10T18:00:00.000000Z
                                a\t7.0\t2024-09-12T12:00:00.000000Z
                                """),
                        "price_1h order by ts"
                );
            }
        });
    }

    // Crash-replay path: a backfill committed to the WAL but NOT yet applied (so the validator's
    // in-memory frontier advance is lost on restart AND _mv.s was never updated) must have its
    // frontier RECONSTRUCTED when the WAL is replayed on restart. This is the same code path a
    // replica hits applying replicated backfills. The reload harness no-ops the WAL apply job, so
    // leaving out drainWalQueue() before closing main1 faithfully simulates a crash between commit
    // and apply. After restart the frontier starts at MIN (nothing persisted), and the replay must
    // bring it back so the backfill survives a subsequent base-retreat + FULL refresh.
    @Test
    public void testBackfillFrontierReconstructedOnReplay() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestMicroClock testClock = new TestMicroClock(parseFloorPartialTimestamp("2024-09-12T00:00:00.000000Z"));

            try (final TestServerMain main1 = startMainPortsDisabled(testClock)) {
                executeWithRewriteTimestamp(main1);
                execute(
                        main1,
                        "insert into base_price values('a', 5.0, '2024-09-10T12:00')" +
                                ",('a', 7.0, '2024-09-12T12:00')" +
                                ",('a', 9.0, '2024-09-13T12:00')"
                );
                execute(
                        main1,
                        "create materialized view price_1h refresh manual deferred as " +
                                "select sym, last(price) as price, ts from base_price sample by 1h;"
                );
                execute(main1, "alter materialized view price_1h set refresh limit 2 days;");
                drainWalQueue(main1.getEngine());

                // Backfill R = 09-10T18:00 (frozen below the 09-11T12:00 boundary). The INSERT commits
                // to the WAL (validator accepts, advances main1's in-memory accepted-backfill frontier) but
                // we deliberately DO NOT drainWalQueue -> the txn is never applied, so _mv.s is never
                // updated. Closing main1 here = a crash between commit and apply.
                testClock.micros.set(parseFloorPartialTimestamp("2024-09-13T12:30:00.000000Z"));
                execute(main1, "insert into price_1h values('a', 1.0, '2024-09-10T18:00')");
                // no drainWalQueue: simulate crash before apply
            }

            try (final TestServerMain main2 = startMainPortsDisabled(testClock)) {
                final TableToken viewToken = main2.getEngine().getTableTokenIfExists("price_1h");
                Assert.assertNotNull(viewToken);
                final MatViewState viewState = main2.getEngine().getMatViewStateStore().getViewState(viewToken);
                Assert.assertNotNull(viewState);

                // Nothing was applied/persisted before the crash, so the frontier starts unset.
                Assert.assertEquals("frontier must be unset before replay", Long.MIN_VALUE, viewState.getBackfillFrontier());

                // Replay the pending WAL: this applies the backfill and must reconstruct the frontier
                // from the applied txn (the validator does not run on replay).
                drainWalQueue(main2.getEngine());
                Assert.assertTrue(
                        "frontier must be reconstructed from the replayed backfill",
                        viewState.getBackfillFrontier() != Long.MIN_VALUE
                );

                // The backfilled row is now in the view.
                assertSql(
                        main2,
                        replaceExpectedTimestamp("""
                                sym\tprice\tts
                                a\t1.0\t2024-09-10T18:00:00.000000Z
                                """),
                        "price_1h order by ts"
                );

                // Retreat max(base_ts) into [R, R+LIMIT) and FULL-refresh. Without the reconstructed
                // frontier the boundary would slide back over R and wipe it.
                execute(main2, "alter table base_price drop partition list '2024-09-13'");
                drainWalQueue(main2.getEngine());
                try (MatViewRefreshJob refreshJob = createMatViewRefreshJob(main2.getEngine())) {
                    execute(main2, "refresh materialized view price_1h full;");
                    drainWalAndMatViewQueues(refreshJob, main2.getEngine());
                }

                // R survives.
                assertSql(
                        main2,
                        replaceExpectedTimestamp("""
                                sym\tprice\tts
                                a\t1.0\t2024-09-10T18:00:00.000000Z
                                a\t7.0\t2024-09-12T12:00:00.000000Z
                                """),
                        "price_1h order by ts"
                );
            }
        });
    }

    // A backfill accepted and sequenced, not applied when the server stops: the boot load seeds the accepted-backfill
    // frontier from the view's unapplied WAL, so a refresh after the restart that runs before the view's WAL applies the
    // backfill keeps its bucket, although the base's newest partition is gone and max(base_ts) moved back.
    @Test
    public void testBackfillSurvivesRestartBeforeApply() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestMicroClock testClock = new TestMicroClock(parseFloorPartialTimestamp("2024-09-11T06:00:00.000000Z"));
            // bucket end 09-10T12:00 + 1h
            final long expectedFrontier = timestampType.getDriver().parseFloorLiteral("2024-09-10T13:00:00.000000Z");
            try (final TestServerMain main1 = startMainPortsDisabled(testClock)) {
                executeWithRewriteTimestamp(main1);
                execute(
                        main1,
                        "insert into base_price values('a', 1.0, '2024-09-10T10:30')" +
                                ",('a', 2.0, '2024-09-10T11:00')" +
                                ",('a', 3.0, '2024-09-11T05:00')"
                );
                execute(
                        main1,
                        "create materialized view price_1h refresh manual deferred as " +
                                "select sym, last(price) as price, ts from base_price sample by 1h;"
                );
                execute(main1, "alter materialized view price_1h set refresh limit 1 hour;");
                drainWalQueue(main1.getEngine());
                // the view's WAL keeps the backfill unapplied up to the stop
                execute(main1, "alter materialized view price_1h suspend wal");
                // floor: min(09-11T05:00, 09-11T06:00) - 1h = 09-11T04:00
                execute(main1, "insert into price_1h values('b', 99.0, '2024-09-10T11:20')");
                final MatViewState viewState = main1.getEngine().getMatViewStateStore().getViewState(main1.getEngine().verifyTableName("price_1h"));
                Assert.assertEquals(expectedFrontier, viewState.getAcceptedBackfillFrontier());
                execute(main1, "alter table base_price drop partition list '2024-09-11'");
                drainWalQueue(main1.getEngine());
            }

            try (final TestServerMain main2 = startMainPortsDisabled(testClock)) {
                final CairoEngine engine = main2.getEngine();
                final MatViewState viewState = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1h"));
                Assert.assertEquals(expectedFrontier, viewState.getAcceptedBackfillFrontier());
                Assert.assertEquals(Long.MIN_VALUE, viewState.getBackfillFrontier());
                // the FULL anchors on max(base_ts) 09-10T11:00; the seeded frontier keeps its boundary at 12:00
                try (MatViewRefreshJob refreshJob = createMatViewRefreshJob(engine)) {
                    execute(main2, "refresh materialized view price_1h full;");
                    drainMatViewQueue(refreshJob);
                }
                execute(main2, "alter materialized view price_1h resume wal");
                drainWalQueue(engine);
                assertSql(
                        main2,
                        replaceExpectedTimestamp("""
                                sym\tprice\tts
                                b\t99.0\t2024-09-10T11:20:00.000000Z
                                """),
                        "price_1h order by ts"
                );
                Assert.assertEquals(expectedFrontier, viewState.getBackfillFrontier());
            }
        });
    }

    // Control: identical sequence to testBackfillSurvivesBaseRetreatAcrossRestart but with NO restart,
    // so the in-memory backfillFrontier stays alive. R must survive here too -- the across-restart test
    // proves the persisted frontier reproduces this same outcome after a reload.
    @Test
    public void testBackfillSurvivesBaseRetreatWithoutRestart() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TestMicroClock testClock = new TestMicroClock(parseFloorPartialTimestamp("2024-09-12T00:00:00.000000Z"));
            // Apply-path frontier = bucketEnd(09-10T19:00) + LIMIT(2d) = 09-12T19:00 (the minimal
            // anchor that keeps R frozen); the commit-time validator no longer advances it.
            final long expectedFrontier = timestampType.getDriver().parseFloorLiteral("2024-09-12T19:00:00.000000Z");

            try (final TestServerMain main1 = startMainPortsDisabled(testClock)) {
                executeWithRewriteTimestamp(main1);

                execute(
                        main1,
                        "insert into base_price values('a', 5.0, '2024-09-10T12:00')" +
                                ",('a', 7.0, '2024-09-12T12:00')" +
                                ",('a', 9.0, '2024-09-13T12:00')"
                );
                execute(
                        main1,
                        "create materialized view price_1h refresh manual deferred as " +
                                "select sym, last(price) as price, ts from base_price sample by 1h;"
                );
                execute(main1, "alter materialized view price_1h set refresh limit 2 days;");
                drainWalQueue(main1.getEngine());

                final TableToken viewToken = main1.getEngine().getTableTokenIfExists("price_1h");
                Assert.assertNotNull(viewToken);
                final MatViewState viewState = main1.getEngine().getMatViewStateStore().getViewState(viewToken);
                Assert.assertNotNull(viewState);

                testClock.micros.set(parseFloorPartialTimestamp("2024-09-13T12:30:00.000000Z"));
                execute(main1, "insert into price_1h values('a', 1.0, '2024-09-10T18:00')");
                drainWalQueue(main1.getEngine());

                assertSql(
                        main1,
                        replaceExpectedTimestamp("""
                                sym\tprice\tts
                                a\t1.0\t2024-09-10T18:00:00.000000Z
                                """),
                        "price_1h order by ts"
                );
                Assert.assertEquals(expectedFrontier, viewState.getBackfillFrontier());

                // Drop 09-13; frontier stays alive in memory (no restart).
                execute(main1, "alter table base_price drop partition list '2024-09-13'");
                drainWalQueue(main1.getEngine());
                Assert.assertEquals(expectedFrontier, viewState.getBackfillFrontier());

                try (MatViewRefreshJob refreshJob = createMatViewRefreshJob(main1.getEngine())) {
                    execute(main1, "refresh materialized view price_1h full;");
                    drainWalAndMatViewQueues(refreshJob, main1.getEngine());
                }

                // R survives: the live frontier (09-12T19:00) keeps the boundary at 09-10T19:00,
                // the backfilled bucket's exclusive end, so REPLACE_RANGE never reaches R.
                assertSql(
                        main1,
                        replaceExpectedTimestamp("""
                                sym\tprice\tts
                                a\t1.0\t2024-09-10T18:00:00.000000Z
                                a\t7.0\t2024-09-12T12:00:00.000000Z
                                """),
                        "price_1h order by ts"
                );
            }
        });
    }

    @Test
    public void testMatViewsRefreshIntervalsReloadOnServerStart() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long now = parseFloorPartialTimestamp("2024-01-01T01:01:01.000001Z");
            final TestMicroClock testClock = new TestMicroClock(now);

            final LongList expectedIntervals = new LongList();
            final TimestampDriver timestampDriver = timestampType.getDriver();
            expectedIntervals.add(timestampDriver.parseFloorLiteral("2024-09-11T12:01"), timestampDriver.parseFloorLiteral("2024-09-11T12:02"));
            expectedIntervals.add(timestampDriver.parseFloorLiteral("2024-09-12T03:01"), timestampDriver.parseFloorLiteral("2024-09-12T23:02"));

            try (final TestServerMain main1 = startMainPortsDisabled(
                    testClock,
                    PropertyKey.CAIRO_MAT_VIEW_REFRESH_INTERVALS_UPDATE_PERIOD.getEnvVarName(), "10s"
            )) {
                executeWithRewriteTimestamp(main1);

                execute(
                        main1,
                        "create materialized view price_1h refresh manual as " +
                                "select sym, last(price) as price, ts from base_price sample by 1h;"
                );

                execute(
                        main1,
                        "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-10T12:01')" +
                                ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                                ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                                ",('gbpusd', 1.321, '2024-09-10T13:02')"
                );

                final MatViewTimerJob timerJob = new MatViewTimerJob(main1.getEngine());
                drainMatViewTimerQueue(timerJob);

                final TableToken viewToken = main1.getEngine().getTableTokenIfExists("price_1h");
                Assert.assertNotNull(viewToken);
                final MatViewState viewState = main1.getEngine().getMatViewStateStore().getViewState(viewToken);
                Assert.assertNotNull(viewState);

                try (var refreshJob = createMatViewRefreshJob(main1.getEngine())) {
                    drainWalAndMatViewQueues(refreshJob, main1.getEngine());

                    // nothing is cached after a successful refresh
                    Assert.assertEquals(-1, viewState.getRefreshIntervalsBaseTxn());
                    Assert.assertEquals(0, viewState.getRefreshIntervals().size());

                    assertSql(
                            main1,
                            replaceExpectedTimestamp("""
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    """),
                            "price_1h order by ts, sym"
                    );

                    execute(
                            main1,
                            "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-11T12:01')" +
                                    ",('jpyusd', 103.21, '2024-09-11T12:02')"
                    );
                    execute(
                            main1,
                            "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-12T13:01')" +
                                    ",('jpyusd', 103.21, '2024-09-12T13:02')"
                    );
                    execute(
                            main1,
                            "insert into base_price(sym, price, ts) values('gbpusd', 1.320, '2024-09-12T03:01')" +
                                    ",('jpyusd', 103.21, '2024-09-12T23:02')"
                    );
                    // tick timer job to enqueue caching task
                    testClock.micros.addAndGet(Micros.MINUTE_MICROS);
                    drainMatViewTimerQueue(timerJob);
                    drainWalAndMatViewQueues(refreshJob, main1.getEngine());

                    // the newly inserted intervals should be in the cache
                    Assert.assertEquals(4, viewState.getRefreshIntervalsBaseTxn());
                    TestUtils.assertEquals(expectedIntervals, viewState.getRefreshIntervals());

                    // range refresh shouldn't mess up txn intervals
                    execute(main1, "refresh materialized view price_1h range from '2024-09-11' to '2024-09-12';");
                    drainWalAndMatViewQueues(refreshJob, main1.getEngine());
                }
            }

            try (final TestServerMain main2 = startMainPortsDisabled(testClock)) {
                final TableToken viewToken = main2.getEngine().getTableTokenIfExists("price_1h");
                Assert.assertNotNull(viewToken);
                final MatViewState viewState = main2.getEngine().getMatViewStateStore().getViewState(viewToken);
                Assert.assertNotNull(viewState);

                // the txn intervals should stay as they are
                Assert.assertEquals(4, viewState.getRefreshIntervalsBaseTxn());
                TestUtils.assertEquals(expectedIntervals, viewState.getRefreshIntervals());

                execute(main2, "refresh materialized view price_1h incremental;");

                drainWalAndMatViewQueues(main2.getEngine());

                final String expected = """
                        sym\tprice\tts
                        gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                        jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                        gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                        gbpusd\t1.32\t2024-09-11T12:00:00.000000Z
                        jpyusd\t103.21\t2024-09-11T12:00:00.000000Z
                        gbpusd\t1.32\t2024-09-12T03:00:00.000000Z
                        gbpusd\t1.32\t2024-09-12T13:00:00.000000Z
                        jpyusd\t103.21\t2024-09-12T13:00:00.000000Z
                        jpyusd\t103.21\t2024-09-12T23:00:00.000000Z
                        """;

                assertSql(main2, replaceExpectedTimestamp(expected), "select sym, last(price) as price, ts from base_price sample by 1h order by ts, sym");
                assertSql(main2, replaceExpectedTimestamp(expected), "price_1h order by ts, sym");
            }
        });
    }

    @Test
    public void testMatViewsReloadOnServerStart() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain main1 = startMainPortsDisabled()) {
                executeWithRewriteTimestamp(main1);

                createMatView(main1);

                execute(
                        main1,
                        "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                                ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                                ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                                ",('gbpusd', 1.321, '2024-09-10T13:02')"
                );
                try (var refreshJob = createMatViewRefreshJob(main1.getEngine())) {
                    drainWalAndMatViewQueues(refreshJob, main1.getEngine());

                    assertSql(
                            main1,
                            replaceExpectedTimestamp("""
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    """),
                            "price_1h order by ts, sym"
                    );

                    execute(
                            main1, "insert into base_price values('gbpusd', 1.319, '2024-09-10T12:05')" +
                                    ",('gbpusd', 1.325, '2024-09-10T13:03')"
                    );
                    drainWalAndMatViewQueues(refreshJob, main1.getEngine());
                }

                String expected = """
                        sym\tprice\tts
                        gbpusd\t1.319\t2024-09-10T12:00:00.000000Z
                        jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                        gbpusd\t1.325\t2024-09-10T13:00:00.000000Z
                        """;

                assertSql(main1, replaceExpectedTimestamp(expected), "select sym, last(price) as price, ts from base_price sample by 1h order by ts, sym");
                assertSql(main1, replaceExpectedTimestamp(expected), "price_1h order by ts, sym");
            }

            try (final TestServerMain main2 = startMainPortsDisabled()) {
                String expected = """
                        sym\tprice\tts
                        gbpusd\t1.319\t2024-09-10T12:00:00.000000Z
                        jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                        gbpusd\t1.325\t2024-09-10T13:00:00.000000Z
                        """;

                assertSql(main2, replaceExpectedTimestamp(expected), "select sym, last(price) as price, ts from base_price sample by 1h order by ts, sym");
                assertSql(main2, replaceExpectedTimestamp(expected), "price_1h order by ts, sym");

                execute(
                        main2,
                        "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:10')" +
                                ",('gbpusd', 1.327, '2024-09-10T13:03')"
                );

                drainWalAndMatViewQueues(main2.getEngine());

                expected = """
                        sym\tprice\tts
                        gbpusd\t1.32\t2024-09-10T12:00:00.000000Z
                        jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                        gbpusd\t1.327\t2024-09-10T13:00:00.000000Z
                        """;

                assertSql(main2, replaceExpectedTimestamp(expected), "select sym, last(price) as price, ts from base_price sample by 1h order by ts, sym");
                assertSql(main2, replaceExpectedTimestamp(expected), "price_1h order by ts, sym");
            }
        });
    }

    @Test
    public void testMatViewsReloadOnServerStartAppliedAllWal() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain main1 = startMainPortsDisabled()) {
                executeWithRewriteTimestamp(main1);

                createMatView(main1);

                execute(
                        main1,
                        "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                                ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                                ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                                ",('gbpusd', 1.321, '2024-09-10T13:02')"
                );

                try (MatViewRefreshJob refreshJob = createMatViewRefreshJob(main1.getEngine())) {
                    drainWalAndMatViewQueues(refreshJob, main1.getEngine());

                    assertSql(
                            main1,
                            replaceExpectedTimestamp("""
                                    sym\tprice\tts
                                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                    """),
                            "price_1h order by ts, sym"
                    );

                    execute(
                            main1, "insert into base_price values('gbpusd', 1.319, '2024-09-10T12:05')" +
                                    ",('gbpusd', 1.325, '2024-09-10T13:03')"
                    );
                    drainWalAndMatViewQueues(refreshJob, main1.getEngine());
                }

                // apply WAL and remove WAL files. Under ADAPTIVE two things keep the WAL: the purge floor is
                // held back to the last durable epoch, and the mat-view's WAL writer keeps its active segment
                // locked. Do what production does when a table goes idle: close the writers (the graceful-close
                // epoch advances durableEpochSeqTxn to the committed frontier) and release the WAL and view-WAL
                // writers, which unlocks the segment. Do not call engine.clear() here: it resets the in-memory
                // tracker's durableEpochSeqTxn to 0, which would hold the purge floor at 0.
                drainWalQueue(main1.getEngine());
                main1.getEngine().releaseAllWriters();
                main1.getEngine().releaseAllWalWriters();
                main1.getEngine().releaseAllViewWalWriters();
                TableToken token = main1.getEngine().getTableTokenIfExists("price_1h");
                if (main1.getEngine().getConfiguration().getCommitMode() == CommitMode.ADAPTIVE) {
                    // The purge floor is the older of the two save points, which recovery falls back to; one more
                    // save point at the applied cut moves the older one past the WAL.
                    try (TableWriter writer = main1.getEngine().getWriter(token, "test")) {
                        writer.advanceDurableEpoch(main1.getEngine().getConfiguration().getMicrosecondClock().getTicks() / 1000L);
                    }
                }
                try (WalPurgeJob purgeJob = new WalPurgeJob(main1.getEngine())) {
                    purgeJob.drain(0);
                }
                // assert that WAL files are removed
                try (Path path = new Path()) {
                    CairoConfiguration configuration = main1.getEngine().getConfiguration();
                    path.of(configuration.getDbRoot()).concat(token).concat(WAL_NAME_BASE).put(1);
                    Assert.assertFalse(configuration.getFilesFacade().exists(path.$()));
                }
            }

            try (final TestServerMain main2 = startMainPortsDisabled()) {
                TableToken token = main2.getEngine().getTableTokenIfExists("price_1h");
                MatViewState state = main2.getEngine().getMatViewStateStore().getViewState(token);
                Assert.assertNotNull(state);
                long refreshTxn = state.getLastRefreshBaseTxn();
                Assert.assertEquals(2, refreshTxn); // two inserts into base table

                String expected = """
                        sym\tprice\tts
                        gbpusd\t1.319\t2024-09-10T12:00:00.000000Z
                        jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                        gbpusd\t1.325\t2024-09-10T13:00:00.000000Z
                        """;

                assertSql(main2, replaceExpectedTimestamp(expected), "select sym, last(price) as price, ts from base_price sample by 1h order by ts, sym");
                assertSql(main2, replaceExpectedTimestamp(expected), "price_1h order by ts, sym");

                execute(
                        main2,
                        "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:10')" +
                                ",('gbpusd', 1.327, '2024-09-10T13:03')"
                );

                drainWalAndMatViewQueues(main2.getEngine());

                expected = """
                        sym\tprice\tts
                        gbpusd\t1.32\t2024-09-10T12:00:00.000000Z
                        jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                        gbpusd\t1.327\t2024-09-10T13:00:00.000000Z
                        """;

                assertSql(main2, replaceExpectedTimestamp(expected), "select sym, last(price) as price, ts from base_price sample by 1h order by ts, sym");
                assertSql(main2, replaceExpectedTimestamp(expected), "price_1h order by ts, sym");
            }
        });
    }

    @Test
    public void testMatViewsReloadOnServerStartCorruptedDefinitionFile() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            String viewDirName;
            try (final TestServerMain main1 = startMainPortsDisabled()) {
                executeWithRewriteTimestamp(main1);

                createMatView(main1);

                execute(
                        main1,
                        "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                                ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                                ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                                ",('gbpusd', 1.321, '2024-09-10T13:02')"
                );
                drainWalAndMatViewQueues(main1.getEngine());
                assertSql(
                        main1,
                        replaceExpectedTimestamp("""
                                sym\tprice\tts
                                gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                """),
                        "price_1h order by ts, sym"
                );

                TableToken tableToken = main1.getEngine().getTableTokenIfExists("price_1h");
                viewDirName = tableToken.getDirName();
            }

            // Delete _mv file.
            TestFilesFacadeImpl.INSTANCE.remove(dbPath.trimTo(dbPathLen).concat(viewDirName).concat(MatViewDefinition.MAT_VIEW_DEFINITION_FILE_NAME).$());

            // The mat view should be skipped on server start.
            try (final TestServerMain main2 = startMainPortsDisabled()) {
                drainMatViewQueue(main2.getEngine());
                assertSql(
                        main2,
                        """
                                count()
                                0
                                """,
                        "select count() from materialized_views();"
                );
            }
        });
    }

    @Test
    public void testMatViewsReloadOnServerStartUnreadableDefinitionFile() throws Exception {
        // The view's _mv file is cut inside its header: the load skips the view, reading no definition and creating no
        // state for it, while the other view loads.
        TestUtils.assertMemoryLeak(() -> {
            String viewDirName;
            try (final TestServerMain main1 = startMainPortsDisabled()) {
                executeWithRewriteTimestamp(main1);
                createMatView(main1);
                execute(main1, "create materialized view price_1d as (select sym, last(price) as price, ts from base_price sample by 1d) partition by month");
                execute(main1, "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')");
                drainWalAndMatViewQueues(main1.getEngine());
                viewDirName = main1.getEngine().verifyTableName("price_1h").getDirName();
            }

            final FilesFacade ff = TestFilesFacadeImpl.INSTANCE;
            final long fd = ff.openRW(dbPath.trimTo(dbPathLen).concat(viewDirName).concat(MatViewDefinition.MAT_VIEW_DEFINITION_FILE_NAME).$(), CairoConfiguration.O_NONE);
            Assert.assertTrue(fd > -1);
            try {
                Assert.assertTrue(ff.truncate(fd, 8));
            } finally {
                ff.close(fd);
            }

            try (final TestServerMain main2 = startMainPortsDisabled()) {
                // the start loads the views before it returns: the intact view has its definition and state
                final CairoEngine engine2 = main2.getEngine();
                final TableToken intactToken = engine2.verifyTableName("price_1d");
                Assert.assertNotNull(engine2.getDependentViewGraph().getViewDefinition(intactToken));
                Assert.assertNotNull(engine2.getMatViewStateStore().getViewState(intactToken));
                final TableToken unreadableToken = engine2.verifyTableName("price_1h");
                Assert.assertNull(engine2.getDependentViewGraph().getViewDefinition(unreadableToken));
                Assert.assertNull(engine2.getMatViewStateStore().getViewState(unreadableToken));
                drainMatViewQueue(main2.getEngine());
                assertSql(
                        main2,
                        """
                                view_name
                                price_1d
                                """,
                        "select view_name from materialized_views();"
                );
            }
        });
    }

    @Test
    public void testMatViewsReloadOnServerStartInvalidState() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain main1 = startMainPortsDisabled()) {
                executeWithRewriteTimestamp(main1);

                createMatView(main1);

                execute(
                        main1,
                        "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                                ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                                ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                                ",('gbpusd', 1.321, '2024-09-10T13:02')"
                );
                try (MatViewRefreshJob refreshJob = createMatViewRefreshJob(main1.getEngine())) {
                    drainWalAndMatViewQueues(refreshJob, main1.getEngine());

                    assertSql(
                            main1,
                            replaceExpectedTimestamp(
                                    """
                                            sym\tprice\tts
                                            gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                            jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                            gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                            """),
                            "price_1h order by ts, sym"
                    );

                    execute(
                            main1,
                            "insert into base_price values('gbpusd', 1.319, '2024-09-10T12:05')" +
                                    ",('gbpusd', 1.325, '2024-09-10T13:03')"
                    );

                    drainWalAndMatViewQueues(refreshJob, main1.getEngine());

                    String expected = """
                            sym\tprice\tts
                            gbpusd\t1.319\t2024-09-10T12:00:00.000000Z
                            jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                            gbpusd\t1.325\t2024-09-10T13:00:00.000000Z
                            """;

                    assertSql(main1, replaceExpectedTimestamp(expected), "select sym, last(price) as price, ts from base_price sample by 1h order by ts, sym");
                    assertSql(main1, replaceExpectedTimestamp(expected), "price_1h order by ts, sym");

                    // A base TRUNCATE no longer invalidates the view. A base rename still does, and renaming
                    // the base back leaves the view invalid, with a base that FULL can rebuild it from.
                    execute(main1, "rename table base_price to base_price_tmp");
                    execute(main1, "rename table base_price_tmp to base_price");
                    drainWalAndMatViewQueues(refreshJob, main1.getEngine());
                    assertSql(
                            main1,
                            """
                                    view_name\tview_status\tinvalidation_reason
                                    price_1h\tinvalid\ttable rename operation
                                    """,
                            "select view_name, view_status, invalidation_reason from materialized_views()"
                    );
                }
            }

            try (final TestServerMain main2 = startMainPortsDisabled()) {
                assertSql(
                        main2,
                        """
                                view_name\tview_status\tinvalidation_reason
                                price_1h\tinvalid\ttable rename operation
                                """,
                        "select view_name, view_status, invalidation_reason from materialized_views()"
                );

                execute(main2, "refresh materialized view price_1h full;");
                drainWalAndMatViewQueues(main2.getEngine());

                assertSql(
                        main2,
                        """
                                view_name\tview_status\tinvalidation_reason
                                price_1h\tvalid\t
                                """,
                        "select view_name, view_status, invalidation_reason from materialized_views()"
                );
            }

            try (final TestServerMain main3 = startMainPortsDisabled()) {
                assertSql(
                        main3,
                        """
                                view_name\tview_status\tinvalidation_reason
                                price_1h\tvalid\t
                                """,
                        "select view_name, view_status, invalidation_reason from materialized_views()"
                );
            }
        });
    }

    @Test
    public void testMatViewsReloadOnServerStartMissingBaseTable() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain main1 = startMainPortsDisabled()) {
                executeWithRewriteTimestamp(main1);

                createMatView(main1);

                execute(
                        main1,
                        "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                                ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                                ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                                ",('gbpusd', 1.321, '2024-09-10T13:02')"
                );
                drainWalAndMatViewQueues(main1.getEngine());
                assertSql(
                        main1,
                        replaceExpectedTimestamp(
                                """
                                        sym\tprice\tts
                                        gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                        jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                        gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                        """),
                        "price_1h order by ts, sym"
                );

                // Drop base table.
                execute(main1, "drop table base_price");
            }

            // The mat view should be skipped on server start.
            try (final TestServerMain main2 = startMainPortsDisabled()) {
                drainWalAndMatViewQueues(main2.getEngine());

                // The mat view should be loaded, but left in invalid state.
                assertSql(
                        main2,
                        """
                                view_name\tview_status
                                price_1h\tinvalid
                                """,
                        "select view_name, view_status from materialized_views();"
                );
            }
        });
    }

    @Test
    public void testMatViewsReloadOnServerStartNonWalBaseTable() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain main1 = startMainPortsDisabled()) {
                executeWithRewriteTimestamp(main1);

                createMatView(main1);

                execute(
                        main1,
                        "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                                ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                                ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                                ",('gbpusd', 1.321, '2024-09-10T13:02')"
                );
                drainWalAndMatViewQueues(main1.getEngine());
                assertSql(
                        main1,
                        replaceExpectedTimestamp(
                                """
                                        sym\tprice\tts
                                        gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                                        jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                                        gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                                        """),
                        "price_1h order by ts, sym"
                );

                // Convert base table to non-WAL.
                execute(main1, "alter table base_price set type bypass wal");
            }

            // The mat view should be skipped on server start.
            try (final TestServerMain main2 = startMainPortsDisabled()) {
                drainWalAndMatViewQueues(main2.getEngine());

                // The mat view should be loaded, but marked as invalid after refresh.
                assertSql(
                        main2,
                        """
                                view_name\tview_status
                                price_1h\tinvalid
                                """,
                        "select view_name, view_status from materialized_views();"
                );
            }
        });
    }

    @Test
    public void testMatViewsReloadOnServerStartWithChangedAliasRules() throws Exception {
        // QuestDB 8.x, and any release run with cairo.sql.column.alias.expression.enabled=false, names an
        // unaliased avg(price) "avg". After a restart under the expression rules, the startup refresh compiles
        // the stored query, which now names that column "avg(price)". The view keeps its columns and keeps
        // refreshing, incrementally and in full.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain main1 = startWithEnvVariables0(
                    PropertyKey.DEV_MODE_ENABLED.getEnvVarName(), "true",
                    PropertyKey.LINE_TCP_ENABLED.getEnvVarName(), "false",
                    PropertyKey.LINE_UDP_ENABLED.getEnvVarName(), "false",
                    PropertyKey.HTTP_MIN_ENABLED.getEnvVarName(), "false",
                    PropertyKey.HTTP_ENABLED.getEnvVarName(), "false",
                    PropertyKey.PG_ENABLED.getEnvVarName(), "false",
                    PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED.getEnvVarName(), "false"
            )) {
                executeWithRewriteTimestamp(main1);
                execute(main1, "insert into base_price values('gbpusd', 1.5, '2024-09-10T12:01')");
                // created the way versions before the explicit column name rules created it
                SqlParser.setMatViewExplicitNamesCheckSkipped(true);
                try {
                    execute(main1, "create materialized view price_1d as (select ts, sym, avg(price) from base_price sample by 1d) partition by DAY");
                } finally {
                    SqlParser.setMatViewExplicitNamesCheckSkipped(false);
                }
                try (var refreshJob = createMatViewRefreshJob(main1.getEngine())) {
                    drainWalAndMatViewQueues(refreshJob, main1.getEngine());
                }
                assertSql(main1, replaceExpectedTimestamp("ts\tsym\tavg\n2024-09-10T00:00:00.000000Z\tgbpusd\t1.5\n"), "price_1d");
            }

            try (final TestServerMain main2 = startWithEnvVariables0(
                    PropertyKey.DEV_MODE_ENABLED.getEnvVarName(), "true",
                    PropertyKey.LINE_TCP_ENABLED.getEnvVarName(), "false",
                    PropertyKey.LINE_UDP_ENABLED.getEnvVarName(), "false",
                    PropertyKey.HTTP_MIN_ENABLED.getEnvVarName(), "false",
                    PropertyKey.HTTP_ENABLED.getEnvVarName(), "false",
                    PropertyKey.PG_ENABLED.getEnvVarName(), "false",
                    PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED.getEnvVarName(), "true"
            )) {
                try (var refreshJob = createMatViewRefreshJob(main2.getEngine())) {
                    drainWalAndMatViewQueues(refreshJob, main2.getEngine());
                    assertSql(
                            main2,
                            "view_status\tinvalidation_reason\nvalid\t\n",
                            "select view_status, invalidation_reason from materialized_views where view_name = 'price_1d'"
                    );

                    execute(main2, "insert into base_price values('gbpusd', 2.5, '2024-09-11T12:01')");
                    drainWalAndMatViewQueues(refreshJob, main2.getEngine());
                    assertSql(
                            main2,
                            replaceExpectedTimestamp("ts\tsym\tavg\n2024-09-10T00:00:00.000000Z\tgbpusd\t1.5\n2024-09-11T00:00:00.000000Z\tgbpusd\t2.5\n"),
                            "price_1d"
                    );

                    execute(main2, "refresh materialized view price_1d full");
                    drainWalAndMatViewQueues(refreshJob, main2.getEngine());
                    assertSql(
                            main2,
                            "view_status\tinvalidation_reason\nvalid\t\n",
                            "select view_status, invalidation_reason from materialized_views where view_name = 'price_1d'"
                    );
                    assertSql(
                            main2,
                            replaceExpectedTimestamp("ts\tsym\tavg\n2024-09-10T00:00:00.000000Z\tgbpusd\t1.5\n2024-09-11T00:00:00.000000Z\tgbpusd\t2.5\n"),
                            "price_1d"
                    );
                }
            }
        });
    }

    @Test
    public void testMatViewsReloadOnServerStartWithEpochWeekOrigin() throws Exception {
        // a weekly view stored with an epoch origin, which CREATE now refuses, loads; ALTER ... AS moves it off it
        final String epochWeeks = "SELECT timestamp_floor('1w', ts, '1970-01-01') ts, sum(x) s FROM b ORDER BY ts";
        final String mondayWeeks = "SELECT timestamp_floor('1w', ts) ts, sum(x) s FROM b ORDER BY ts";
        final String epochDays = "SELECT timestamp_floor('1d', ts, '1970-01-01') ts, sum(x) s FROM b";
        final String views = "select view_name, view_sql, view_status from materialized_views() order by view_name";
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain main1 = startMainPortsDisabled()) {
                final String type = timestampType.getTypeName();
                execute(main1, "create table b (ts " + type + ", x long) timestamp(ts) partition by DAY WAL");
                execute(main1, "insert into b values ('2024-01-16T00:00:00.000000Z', 1000)");
                execute(main1, "create materialized view wk as (" + mondayWeeks + ") partition by DAY");
                execute(main1, "create materialized view dv as (" + epochDays + ") partition by DAY");
                drainWalAndMatViewQueues(main1.getEngine());
                final CairoEngine engine = main1.getEngine();
                final CairoConfiguration configuration = engine.getConfiguration();
                final TableToken viewToken = engine.verifyTableName("wk");
                final FilesFacade ff = configuration.getFilesFacade();
                final String fileName = MatViewDefinition.MAT_VIEW_DEFINITION_FILE_NAME;
                final MatViewDefinition definition = engine.getDependentViewGraph().getViewDefinition(viewToken);
                Assert.assertNotNull(definition);
                definition.setMatViewSqlForTesting(epochWeeks);
                try (
                        Path path = new Path();
                        BlockFileWriter writer = new BlockFileWriter(ff, configuration.getCommitMode())
                ) {
                    writer.of(path.of(configuration.getDbRoot()).concat(viewToken).concat(fileName).$());
                    MatViewDefinition.append(definition, writer);
                } finally {
                    definition.setMatViewSqlForTesting(mondayWeeks);
                }
            }

            try (final TestServerMain main2 = startMainPortsDisabled()) {
                try (var refreshJob = createMatViewRefreshJob(main2.getEngine())) {
                    drainWalAndMatViewQueues(refreshJob, main2.getEngine());
                    final String header = "view_name\tview_sql\tview_status\ndv\t" + epochDays + "\tvalid\n";
                    assertSql(main2, header + "wk\t" + epochWeeks + "\tvalid\n", views);
                    assertSql(main2, replaceExpectedTimestamp("ts\ts\n2024-01-15T00:00:00.000000Z\t1000\n"), "wk");

                    final String alterEpochWeeks = "alter materialized view wk as (" + epochWeeks + ")";
                    try {
                        main2.getEngine().execute(alterEpochWeeks, main2.getSqlExecutionContext());
                        Assert.fail("ALTER ... AS must refuse the epoch origin of weekly timestamp_floor()");
                    } catch (SqlException e) {
                        TestUtils.assertEquals(
                                "timestamp_floor() in a materialized view does not support a from origin, "
                                        + "use the offset argument",
                                e.getFlyweightMessage()
                        );
                        Assert.assertEquals(alterEpochWeeks.indexOf("'1970"), e.getPosition());
                    }
                    execute(main2, "alter materialized view wk as (" + mondayWeeks + ")");
                    execute(main2, "insert into b values ('2024-01-12T00:00:00.000000Z', 100), "
                            + "('2024-01-13T00:00:00.000000Z', 5)");
                    drainWalAndMatViewQueues(refreshJob, main2.getEngine());
                    assertSql(main2, header + "wk\t" + mondayWeeks + "\tvalid\n", views);
                    assertSql(
                            main2,
                            replaceExpectedTimestamp("""
                                    ts\ts
                                    2024-01-08T00:00:00.000000Z\t105
                                    2024-01-15T00:00:00.000000Z\t1000
                                    """),
                            "wk"
                    );
                    assertSql(
                            main2,
                            replaceExpectedTimestamp("""
                                    ts\ts
                                    2024-01-12T00:00:00.000000Z\t100
                                    2024-01-13T00:00:00.000000Z\t5
                                    2024-01-16T00:00:00.000000Z\t1000
                                    """),
                            "dv"
                    );
                }
            }
        });
    }

    @Test
    public void testPeriodMatViewRefreshesFromRecordedPeriodHiAfterRestart() throws Exception {
        // The view records the end of the last complete period even though no base row lies before it. After a
        // restart, the period refresh starts there and recomputes the bucket [04:00, 08:00) whose rows a range
        // replace deleted before their period completed.
        TestUtils.assertMemoryLeak(() -> {
            // The 7h periods end at 05:00, 12:00 and 19:00 on 2022-01-02, and the 4h bucket [04:00, 08:00) crosses 05:00.
            final TestMicroClock testClock = new TestMicroClock(parseFloorPartialTimestamp("2022-01-02T10:00:00.000000Z"));
            final String viewSql = "select min(v) as min_v, max(v) as max_v, ts from base sample by 4h";
            try (final TestServerMain main1 = startMainPortsDisabled(testClock)) {
                execute(main1, "create table base (v int, ts " + timestampType.getTypeName() + ") timestamp(ts) partition by DAY WAL");
                execute(main1, "create materialized view mv refresh immediate period (length 7h) as " + viewSql);
                final CairoEngine engine1 = main1.getEngine();
                final TimestampDriver driver = timestampType.getDriver();
                try (var refreshJob = createMatViewRefreshJob(engine1)) {
                    drainWalAndMatViewQueues(refreshJob, engine1);
                    replaceRange(engine1, driver, "2022-01-02T00:13", "2022-01-02T17:00", 1, "2022-01-02T07:34", "2022-01-02T09:38");
                    drainWalAndMatViewQueues(refreshJob, engine1);
                    replaceRange(engine1, driver, "2022-01-02T05:24", "2022-01-02T22:12", 2, "2022-01-02T12:45");
                    drainWalAndMatViewQueues(refreshJob, engine1);
                }
                assertSql(
                        main1,
                        replaceExpectedTimestamp("""
                                min_v\tmax_v\tts
                                1\t1\t2022-01-02T04:00:00.000000Z
                                """),
                        "mv"
                );
                assertSql(
                        main1,
                        """
                                refresh_period_hi
                                2022-01-02T05:00:00.000000Z
                                """,
                        "select refresh_period_hi from materialized_views()"
                );
            }

            testClock.micros.set(parseFloorPartialTimestamp("2022-01-02T19:00:00.000000Z"));
            try (final TestServerMain main2 = startMainPortsDisabled(testClock)) {
                final CairoEngine engine2 = main2.getEngine();
                try (var refreshJob = createMatViewRefreshJob(engine2)) {
                    final MatViewTimerJob timerJob = new MatViewTimerJob(engine2);
                    drainMatViewTimerQueue(timerJob);
                    drainWalAndMatViewQueues(refreshJob, engine2);
                }
                final String expected = replaceExpectedTimestamp("""
                        min_v\tmax_v\tts
                        2\t2\t2022-01-02T12:00:00.000000Z
                        """);
                assertSql(main2, expected, "mv");
                assertSql(main2, expected, viewSql);
                assertSql(
                        main2,
                        """
                                refresh_period_hi
                                2022-01-02T19:00:00.000000Z
                                """,
                        "select refresh_period_hi from materialized_views()"
                );
            }
        });
    }

    @Test
    public void testPeriodMatViewRefreshesRowOnLastTickOfPeriodAfterUpgrade() throws Exception {
        // Older releases record no period end while no base row lies in a complete period. After an upgrade, the first
        // refresh starts at the base table's first row, which here lies on the last tick of a complete period.
        TestUtils.assertMemoryLeak(() -> {
            // The 7h periods end at 05:00, 12:00 and 19:00 on 2022-01-02.
            final TestMicroClock testClock = new TestMicroClock(parseFloorPartialTimestamp("2022-01-02T10:00:00.000000Z"));
            final String viewSql = "select min(v) as min_v, max(v) as max_v, ts from base sample by 1h";
            final String lastTickBeforeNoon = ColumnType.isTimestampMicro(timestampType.getTimestampType())
                    ? "2022-01-02T11:59:59.999999"
                    : "2022-01-02T11:59:59.999999999";
            try (final TestServerMain main1 = startMainPortsDisabled(testClock)) {
                execute(main1, "create table base (v int, ts " + timestampType.getTypeName() + ") timestamp(ts) partition by DAY WAL");
                execute(main1, "create materialized view mv refresh immediate period (length 7h) as " + viewSql);
                final CairoEngine engine1 = main1.getEngine();
                try (var refreshJob = createMatViewRefreshJob(engine1)) {
                    drainWalAndMatViewQueues(refreshJob, engine1);
                    // The row lies in the incomplete period, so the refresh of its transaction trims it.
                    execute(main1, "insert into base values (1, '" + lastTickBeforeNoon + "')");
                    drainWalAndMatViewQueues(refreshJob, engine1);
                }
                assertSql(main1, "min_v\tmax_v\tts\n", "mv");

                // Write the state that an older release leaves behind: the base transaction refreshed, no period end.
                final TableToken viewToken = engine1.verifyTableName("mv");
                final MatViewState viewState = engine1.getMatViewStateStore().getViewState(viewToken);
                try (WalWriter walWriter = engine1.getWalWriter(viewToken)) {
                    walWriter.resetMatViewState(
                            viewState.getLastRefreshBaseTxn(),
                            viewState.getLastRefreshFinishTimestampUs(),
                            false,
                            null,
                            Numbers.LONG_NULL,
                            null,
                            -1
                    );
                }
                drainWalQueue(engine1);
            }

            // The period that ends at 12:00 is complete, and the one that ends at 19:00 is not.
            testClock.micros.set(parseFloorPartialTimestamp("2022-01-02T12:30:00.000000Z"));
            try (final TestServerMain main2 = startMainPortsDisabled(testClock)) {
                final CairoEngine engine2 = main2.getEngine();
                // base_table_txn reads the base table's txn tracker, which stays at -1 until CheckWalTransactionsJob
                // first scans the table. The server runs that job on a worker thread that may not have run yet, so
                // drainWalQueue() runs the scan on this thread. No WAL transaction is left to apply.
                drainWalQueue(engine2);
                assertSql(
                        main2,
                        """
                                refresh_period_hi\trefresh_base_table_txn\tbase_table_txn
                                \t1\t1
                                """,
                        "select refresh_period_hi, refresh_base_table_txn, base_table_txn from materialized_views()"
                );
                final String expected = replaceExpectedTimestamp("""
                        min_v\tmax_v\tts
                        1\t1\t2022-01-02T11:00:00.000000Z
                        """);
                try (var refreshJob = createMatViewRefreshJob(engine2)) {
                    // The server start enqueued an incremental refresh of the view, and the period timer fires for 12:00.
                    final MatViewTimerJob timerJob = new MatViewTimerJob(engine2);
                    drainMatViewTimerQueue(timerJob);
                    drainWalAndMatViewQueues(refreshJob, engine2);
                    assertSql(main2, expected, "mv");
                    assertSql(
                            main2,
                            """
                                    refresh_period_hi
                                    2022-01-02T12:00:00.000000Z
                                    """,
                            "select refresh_period_hi from materialized_views()"
                    );

                    testClock.micros.set(parseFloorPartialTimestamp("2022-01-02T19:00:00.000000Z"));
                    drainMatViewTimerQueue(timerJob);
                    drainWalAndMatViewQueues(refreshJob, engine2);
                }
                assertSql(main2, expected, "mv");
                assertSql(main2, expected, viewSql);
                assertSql(
                        main2,
                        """
                                refresh_period_hi
                                2022-01-02T19:00:00.000000Z
                                """,
                        "select refresh_period_hi from materialized_views()"
                );
            }
        });
    }

    @Test
    public void testPeriodMatViewsReloadOnServerStart() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long start = MicrosFormatUtils.parseUTCTimestamp("2024-12-12T00:00:00.000000Z");
            final TestMicroClock testClock = new TestMicroClock(start);

            final String firstExpected = """
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                    """;

            try (final TestServerMain main1 = startMainPortsDisabled(testClock)) {
                executeWithRewriteTimestamp(main1);

                execute(
                        main1,
                        "create materialized view price_1h refresh incremental period(length 1d) as " +
                                "select sym, last(price) as price, ts from base_price sample by 1h;"
                );

                execute(
                        main1,
                        "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                                ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                                ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                                ",('gbpusd', 1.321, '2024-09-10T13:02')"
                );

                try (var refreshJob = createMatViewRefreshJob(main1.getEngine())) {
                    final MatViewTimerJob timerJob = new MatViewTimerJob(main1.getEngine());
                    drainMatViewTimerQueue(timerJob);
                    drainWalAndMatViewQueues(refreshJob, main1.getEngine());

                    assertSql(
                            main1,
                            replaceExpectedTimestamp(firstExpected),
                            "price_1h order by ts, sym"
                    );
                }
            }

            try (final TestServerMain main2 = startMainPortsDisabled(testClock)) {
                assertSql(main2, replaceExpectedTimestamp(firstExpected), "select sym, last(price) as price, ts from base_price sample by 1h order by ts, sym");
                assertSql(main2, replaceExpectedTimestamp(firstExpected), "price_1h order by ts, sym");

                assertSql(
                        main2,
                        """
                                view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_status\tinvalidation_reason\trefresh_period_hi\trefresh_base_table_txn\ttimer_time_zone\ttimer_start\ttimer_interval\ttimer_interval_unit\tperiod_length\tperiod_length_unit\tperiod_delay\tperiod_delay_unit
                                price_1h\timmediate\tbase_price\t\t2024-12-12T00:00:00.000000Z\tvalid\t\t2024-12-12T00:00:00.000000Z\t1\t\t2024-12-12T00:00:00.000000Z\t0\t\t1\tDAY\t0\t
                                """,
                        "select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                                "view_status, invalidation_reason, refresh_period_hi, refresh_base_table_txn, " +
                                "timer_time_zone, timer_start, timer_interval, timer_interval_unit, " +
                                "period_length, period_length_unit, period_delay, period_delay_unit " +
                                "from materialized_views();"
                );
            }
        });
    }

    @Test
    public void testTimerMatViewsReloadOnServerStart1() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final String startStr = "2024-12-12T00:00:00.000000Z";
            final long start = MicrosFormatUtils.parseUTCTimestamp(startStr);
            final TestMicroClock testClock = new TestMicroClock(start);

            final String firstExpected = """
                    sym\tprice\tts
                    gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                    jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                    gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                    """;

            try (final TestServerMain main1 = startMainPortsDisabled(testClock)) {
                executeWithRewriteTimestamp(main1);

                execute(
                        main1,
                        "create materialized view price_1h as " +
                                "select sym, last(price) as price, ts from base_price sample by 1h"
                );

                execute(
                        main1,
                        "create materialized view price_1h_t refresh every 1h start '" + startStr + "' as " +
                                "select sym, last(price) as price, ts from base_price sample by 1h"
                );

                execute(
                        main1,
                        "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                                ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                                ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                                ",('gbpusd', 1.321, '2024-09-10T13:02')"
                );

                try (var refreshJob = createMatViewRefreshJob(main1.getEngine())) {
                    drainWalAndMatViewQueues(refreshJob, main1.getEngine());

                    assertSql(
                            main1,
                            replaceExpectedTimestamp(firstExpected),
                            "price_1h order by ts, sym"
                    );

                    final MatViewTimerJob timerJob = new MatViewTimerJob(main1.getEngine());
                    drainMatViewTimerQueue(timerJob);
                    drainWalAndMatViewQueues(refreshJob, main1.getEngine());

                    assertSql(
                            main1,
                            replaceExpectedTimestamp(firstExpected),
                            "price_1h_t order by ts, sym"
                    );
                }
            }

            testClock.micros.addAndGet(Micros.HOUR_MICROS);
            try (final TestServerMain main2 = startMainPortsDisabled(testClock)) {
                assertSql(
                        main2,
                        """
                                view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_status\tinvalidation_reason\trefresh_period_hi\trefresh_base_table_txn\ttimer_time_zone\ttimer_start\ttimer_interval\ttimer_interval_unit\tperiod_length\tperiod_length_unit\tperiod_delay\tperiod_delay_unit
                                price_1h\timmediate\tbase_price\t\t2024-12-12T00:00:00.000000Z\tvalid\t\t\t1\t\t\t0\t\t0\t\t0\t
                                price_1h_t\ttimer\tbase_price\t\t2024-12-12T00:00:00.000000Z\tvalid\t\t\t1\t\t2024-12-12T00:00:00.000000Z\t1\tHOUR\t0\t\t0\t
                                """,
                        "select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, last_refresh_finish_timestamp, " +
                                "view_status, invalidation_reason, refresh_period_hi, refresh_base_table_txn, " +
                                "timer_time_zone, timer_start, timer_interval, timer_interval_unit, " +
                                "period_length, period_length_unit, period_delay, period_delay_unit " +
                                "from materialized_views() " +
                                "order by view_name;"
                );

                assertSql(main2, replaceExpectedTimestamp(firstExpected), "select sym, last(price) as price, ts from base_price sample by 1h order by ts, sym");
                assertSql(main2, replaceExpectedTimestamp(firstExpected), "price_1h order by ts, sym");
                assertSql(main2, replaceExpectedTimestamp(firstExpected), "price_1h_t order by ts, sym");

                final String secondExpected = """
                        sym\tprice\tts
                        gbpusd\t1.333\t2024-09-10T12:00:00.000000Z
                        jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                        gbpusd\t1.444\t2024-09-10T13:00:00.000000Z
                        """;

                execute(
                        main2,
                        "insert into base_price values('gbpusd', 1.333, '2024-09-10T12:10')" +
                                ",('gbpusd', 1.444, '2024-09-10T13:03')"
                );

                drainWalAndMatViewQueues(main2.getEngine());

                assertSql(main2, replaceExpectedTimestamp(secondExpected), "price_1h order by ts, sym");

                final MatViewTimerJob timerJob = new MatViewTimerJob(main2.getEngine());
                drainMatViewTimerQueue(timerJob);
                drainWalAndMatViewQueues(main2.getEngine());

                assertSql(main2, replaceExpectedTimestamp(secondExpected), "select sym, last(price) as price, ts from base_price sample by 1h order by ts, sym");
                assertSql(main2, replaceExpectedTimestamp(secondExpected), "price_1h_t order by ts, sym");
            }
        });
    }

    @Test
    public void testTimerMatViewsReloadOnServerStart2() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final String startStr = "2024-12-12T00:00:00.000000Z";
            final long start = MicrosFormatUtils.parseUTCTimestamp(startStr);
            // Set the clock to an earlier timestamp.
            final TestMicroClock testClock = new TestMicroClock(start - Micros.DAY_MICROS);

            // Timer refresh should not kick in during the first server start.
            final String firstExpected = "sym\tprice\tts\n";

            try (final TestServerMain main1 = startMainPortsDisabled(testClock)) {
                executeWithRewriteTimestamp(main1);

                execute(
                        main1,
                        "create materialized view price_1h refresh every 1h deferred start '" + startStr + "' as (" +
                                "select sym, last(price) as price, ts from base_price sample by 1h" +
                                ") partition by DAY"
                );

                execute(
                        main1,
                        "insert into base_price values('gbpusd', 1.320, '2024-09-10T12:01')" +
                                ",('gbpusd', 1.323, '2024-09-10T12:02')" +
                                ",('jpyusd', 103.21, '2024-09-10T12:02')" +
                                ",('gbpusd', 1.321, '2024-09-10T13:02')"
                );

                try (var refreshJob = createMatViewRefreshJob(main1.getEngine())) {
                    final MatViewTimerJob timerJob = new MatViewTimerJob(main1.getEngine());
                    drainMatViewTimerQueue(timerJob);
                    drainWalAndMatViewQueues(refreshJob, main1.getEngine());

                    assertSql(
                            main1,
                            firstExpected,
                            "price_1h order by ts, sym"
                    );
                }
            }

            // Now the timer refresh should happen.
            testClock.micros.set(start);
            try (final TestServerMain main2 = startMainPortsDisabled(testClock)) {
                assertSql(main2, firstExpected, "price_1h order by ts, sym");

                final MatViewTimerJob timerJob = new MatViewTimerJob(main2.getEngine());
                drainMatViewTimerQueue(timerJob);
                drainWalAndMatViewQueues(main2.getEngine());

                final String secondExpected = """
                        sym\tprice\tts
                        gbpusd\t1.323\t2024-09-10T12:00:00.000000Z
                        jpyusd\t103.21\t2024-09-10T12:00:00.000000Z
                        gbpusd\t1.321\t2024-09-10T13:00:00.000000Z
                        """;

                assertSql(main2, replaceExpectedTimestamp(secondExpected), "select sym, last(price) as price, ts from base_price sample by 1h order by ts, sym");
                assertSql(main2, replaceExpectedTimestamp(secondExpected), "price_1h order by ts, sym");
            }
        });
    }

    private void assertLineError(Transport transport, TestServerMain main, MatViewRefreshJob refreshJob, String expected) {
        try (Sender sender = buildLineSender(transport)) {
            sender.table("price_1h").stringColumn("sym", "gbpusd")
                    .doubleColumn("price", 1.330)
                    .atNow();
            sender.flush();
        } catch (LineSenderException e) {
            assertContains(e.getMessage(), "cannot modify materialized view");
        }

        // TCP/UDP does not throw exception when error is detected, but logs the error
        // we can assert for all transports that the error is logged
        capture.waitFor("error in line 1: table: price_1h; cannot modify materialized view: price_1h");

        refreshJob.run();
        drainWalQueue(main.getEngine());
        assertSql(main, expected, "price_1h order by ts, sym");
    }

    private Sender buildLineSender(Transport transport) {
        return switch (transport) {
            case UDP -> new LineUdpSender(
                    NetworkFacadeImpl.INSTANCE,
                    0,
                    Net.parseIPv4("127.0.0.1"),
                    ILP_PORT, 200, 1
            );
            case TCP -> Sender.builder(Sender.Transport.TCP)
                    .address("localhost")
                    .port(ILP_PORT)
                    .build();
            default -> Sender.builder(Sender.Transport.HTTP)
                    .address("localhost")
                    .port(HTTP_PORT)
                    .build();
        };
    }

    private void executeWithRewriteTimestamp(TestServerMain serverMain) {
        String sql = "create table base_price (" +
                "sym varchar, price double, ts #TIMESTAMP" +
                ") timestamp(ts) partition by DAY WAL";
        sql = sql.replaceAll("#TIMESTAMP", timestampType.getTypeName());
        execute(serverMain, sql);
    }

    private String replaceExpectedTimestamp(String expected) {
        return ColumnType.isTimestampMicro(timestampType.getTimestampType()) ? expected : expected.replaceAll(".000000Z", ".000000000Z");
    }

    enum Transport {
        HTTP,
        UDP,
        TCP
    }
}
