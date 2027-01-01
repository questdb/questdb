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

package io.questdb.test;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.mv.MatViewBackfillValidator;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.wal.WalTxnType;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.client.LineSenderServerException;
import io.questdb.client.Sender;
import io.questdb.client.SenderError;
import io.questdb.client.cutlass.http.client.Fragment;
import io.questdb.client.cutlass.http.client.HttpClient;
import io.questdb.client.cutlass.http.client.HttpClientFactory;
import io.questdb.client.cutlass.http.client.Response;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketSender;
import io.questdb.griffin.SqlParser;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.FilesFacade;
import io.questdb.std.Numbers;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.ExhaustedReaderPool;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.postgresql.util.PSQLException;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.regex.Pattern;

import static io.questdb.test.AbstractCairoTest.parseFloorPartialTimestamp;

public class ServerMainMatViewBackfillTest extends AbstractBootstrapTest {
    // the budget of the band fuzz, 100 steps per round, shared with MatViewBackfillProtectionFuzzTest
    private static final String BACKFILL_FUZZ_ROUNDS_PROPERTY = "questdb.fuzz.matview.backfill.rounds";
    private static final long HOUR_MICROS = 3_600_000_000L;
    private static final Log LOG = LogFactory.getLog(ServerMainMatViewBackfillTest.class);
    // view v's refusal of its row at 12:45
    private static final String MANAGED_ZONE_MESSAGE = managedZoneMessage("v");
    // the failed remap of a 64 KiB WAL page that RollbackFaultFacade injects, as the WAL writer reports it
    private static final String MMAP_FAULT_REGEX = "io\\.questdb\\.cairo\\.CairoException: \\[-?\\d+] could not mmap column \\[fd=\\d+, size=65536]";
    // a view without REFRESH LIMIT that gains one once its WAL applies an ALTER: a retry after the apply can pass
    private static final String PENDING_LIMIT_MESSAGE = "cannot modify materialized view until its REFRESH LIMIT applies [view=v]";
    // the kinds of a fuzz flush's view row, see testMixedTableBackfillFlushFuzz()
    private static final int VIEW_ROW_FROZEN = 0;
    private static final int VIEW_ROW_MANAGED = 1;
    private static final int VIEW_ROW_SERVER_STAMPED = 2;

    @Override
    @Before
    public void setUp() {
        super.setUp();
        TestUtils.unchecked(() -> createDummyConfiguration());
        dbPath.parent().$();
    }

    @Test
    public void testBackfillRightAfterLimitAddedDuringRunningRefresh() throws Exception {
        // A view without REFRESH LIMIT over a base of a few hundred hourly rows with gaps, a few hours wide and whole
        // days, starts a refresh that reads no limit: its initial build after CREATE ... REFRESH IMMEDIATE, or a
        // REFRESH ... FULL once it is built. The view refreshes one bucket per commit, and its SQL filters on
        // test_latched_counter(), which pauses the refresh at a random row of its query, after it planned and
        // published the floor of its lowest bucket. ALTER adds a limit while the refresh pauses. Once the ALTER
        // applies, a backfill below the base's first row is accepted, and one in a gap or inside the base's range
        // is refused. Then the refresh goes on, and backfills of every kind land while it runs, and 20 more after it
        // ends. Oracle: every refusal is the managed-zone refusal, and once the refresh ends and the view's WAL
        // applies, every accepted backfill is in the view exactly once at its timestamp, and no refused one is.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final int rounds = Integer.getInteger(BACKFILL_FUZZ_ROUNDS_PROPERTY, 3);
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true",
                    PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE.getEnvVarName(), "1",
                    PropertyKey.CAIRO_MAT_VIEW_INSERT_AS_SELECT_BATCH_SIZE.getEnvVarName(), "1",
                    // no timer refreshes: a refresh that the round starts is the only one
                    PropertyKey.CAIRO_MAT_VIEW_REFRESH_INTERVALS_UPDATE_PERIOD.getEnvVarName(), "1h",
                    // test_latched_counter()
                    PropertyKey.DEBUG_ENABLE_TEST_FACTORIES.getEnvVarName(), "true"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                final RefreshPause pause = new RefreshPause();
                // a view's query takes the callback when the refresh compiles it
                TestLatchedCounterFunctionFactory.reset(pause);
                try {
                    for (int round = 0; round < rounds; round++) {
                        runBackfillRightAfterLimitRound(serverMain, engine, rnd, pause, round);
                    }
                } finally {
                    pause.release();
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }
        });
    }

    @Test
    public void testConcurrentBackfillAndRefreshFuzz() throws Exception {
        // Concurrency fuzz for the frozen-zone backfill path. While the worker pool runs
        // IMMEDIATE refreshes (triggered by an advancing base frontier), the test thread
        // hammers the view with frozen-zone backfills. Every backfill sits below the
        // boundary, and the boundary only rises, so the gate and the commit-time validator
        // must accept all of them and no concurrent refresh (REPLACE_RANGE + boundary-floor
        // publish) may lose or corrupt any. This stresses the validator-floor read vs
        // refresh-floor publish race and the dual-WAL-writer + apply-ordering interaction
        // that the deterministic C1/C1' tests only cover sequentially.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                serverMain.execute("create table base_price (sym symbol, price double, ts timestamp) timestamp(ts) partition by DAY WAL");
                serverMain.execute("insert into base_price values('a', 1.0, '2024-09-10T12:00')");
                serverMain.awaitTxn("base_price", 1);
                serverMain.execute("create materialized view price_1h refresh immediate as " +
                        "select sym, last(price) price, ts from base_price sample by 1h");
                serverMain.execute("alter materialized view price_1h set refresh limit 1 hour");

                // Wait for SET REFRESH LIMIT to apply (ground-truth poll on the gate predicate).
                final TableToken viewToken = engine.verifyTableName("price_1h");
                long deadline = System.currentTimeMillis() + 60_000;
                while (!engine.isBackfillableMatView(viewToken) && System.currentTimeMillis() < deadline) {
                    Os.sleep(5);
                }
                Assert.assertTrue("SET REFRESH LIMIT did not apply in time", engine.isBackfillableMatView(viewToken));

                final int backfills = 300;
                final long bucketMicros = 3_600_000_000L; // 1h
                // Distinct frozen buckets, descending from just below the initial boundary
                // (base max 12:00, limit 1h -> boundary 11:00). The boundary only rises as
                // base advances, so every backfill stays frozen for the whole run.
                final long frozenTop = parseFloorPartialTimestamp("2024-09-10T10:00:00.000000Z");
                long advanceTs = parseFloorPartialTimestamp("2024-09-10T13:00:00.000000Z");

                int rejected = 0;
                for (int i = 0; i < backfills; i++) {
                    // Randomised cadence/step for the base frontier -> the boundary-movement
                    // pattern (and so the overlap with refreshes) varies run-to-run. Each
                    // advance triggers an IMMEDIATE auto-refresh on the worker pool, racing the
                    // backfills. Base stays below the real wall clock.
                    if (rnd.nextInt(8) == 0) {
                        serverMain.execute("insert into base_price values('a', 2.0, " + advanceTs + "::timestamp)");
                        advanceTs += bucketMicros * (1 + rnd.nextInt(4));
                    }
                    final long ts = frozenTop - (long) i * bucketMicros; // distinct, descending, all frozen
                    try {
                        serverMain.execute("insert into price_1h values('a', " + (i + 1) + ", " + ts + "::timestamp)");
                    } catch (Exception rejectedEx) {
                        // Count only an expected engine/SQL rejection; let Errors (AssertionError,
                        // OutOfMemoryError) propagate so a real failure fails the test fast instead
                        // of being miscounted as a rejection.
                        rejected++;
                    }
                }
                Assert.assertEquals("frozen backfills must never be rejected", 0, rejected);

                // Wait for all WAL (backfills + concurrent refreshes) to apply, then verify every
                // frozen backfill survived: rows below the boundary must equal the backfill count
                // (refresh only materialises managed-zone rows at-or-above 11:00).
                deadline = System.currentTimeMillis() + 120_000;
                boolean survived = false;
                while (System.currentTimeMillis() < deadline) {
                    try {
                        serverMain.assertSql(
                                "select count() from price_1h where ts < '2024-09-10T11:00:00.000000Z'",
                                "count\n" + backfills + "\n"
                        );
                        survived = true;
                        break;
                    } catch (AssertionError e) {
                        Os.sleep(50);
                    }
                }
                Assert.assertTrue("not all frozen backfills survived concurrent refresh", survived);
            }
        });
    }

    @Test
    public void testConcurrentBackfillAndRefreshWithFullViewReaderPoolFuzz() throws Exception {
        // As testConcurrentBackfillAndRefreshFuzz(), but queries hold every pooled reader of the view during half of the
        // backfills: the validator then reads the view's read-only partitions from its _txn file, which the worker
        // pool's WAL apply commits backfills and refreshes to meanwhile. Backfills follow each base row until the view
        // has refreshed it, so a refresh is due, running or backing off throughout the loop.
        // The view's partition of 2024-08 is sealed, and the backfills go to its two sides in turn: a WAL writer that
        // stays on one side checks its rows against what its last look at the partitions found, without another look.
        // A refresh that finds no free reader either backs off, for a second by default, which would leave the
        // backfills no refresh to race. This server retries it after a millisecond, and without a limit, as the default
        // ten retries would run out while the pool is full.
        // Oracle: the view accepts every backfill, and holds it and the bucket of every base row exactly once.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        createDummyConfiguration(
                PropertyKey.CAIRO_MAT_VIEW_REFRESH_BUSY_RETRY_LIMIT.getPropertyPath() + "=" + Integer.MAX_VALUE,
                PropertyKey.CAIRO_MAT_VIEW_REFRESH_BUSY_RETRY_TIMEOUT.getPropertyPath() + "=1"
        );
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = ServerMainMatViewSealedBackfillTest.startSealingServer()) {
                final CairoEngine engine = serverMain.getEngine();
                createBackfillableView(serverMain, engine);
                serverMain.execute("INSERT INTO v VALUES ('s', 0.0, '2024-08-15')");
                ServerMainMatViewSealedBackfillTest.seal(engine, "2024-08-01");
                final TableToken viewToken = engine.verifyTableName("v");
                final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
                // The slower the refreshes, the more backfills the loop below makes, so no hour depends on their count.
                // Each backfill goes to one of the 200 hours up to the last bucket below the boundary, 11:00, which
                // only rises from here on, or of the 200 before the sealed partition. Some share an hour, none a price.
                final long[] backfillTops = {parseFloorPartialTimestamp("2024-09-10T10:00"), parseFloorPartialTimestamp("2024-07-31T23:00")};
                final StringSink backfilledRows = new StringSink();
                int backfillCount = 0;
                // base row n has price n and a bucket of its own; createBackfillableView() inserted the first two
                final StringSink refreshedRows = new StringSink();
                refreshedRows.put("""
                        a\t1.0\t2024-09-10T09:00:00.000000Z
                        a\t2.0\t2024-09-10T12:00:00.000000Z
                        """);
                long baseTs = parseFloorPartialTimestamp("2024-09-10T12:00");
                for (int baseRow = 3; baseRow <= 42; baseRow++) {
                    baseTs += HOUR_MICROS;
                    serverMain.execute("INSERT INTO base_price VALUES ('a', " + baseRow + ", " + baseTs + "::TIMESTAMP)");
                    refreshedRows.put("a\t").put(baseRow).put(".0\t").put(Micros.toUSecString(baseTs)).put('\n');
                    final long baseTxn = seqTxn(engine, "base_price");
                    final long deadline = System.currentTimeMillis() + 60_000;
                    do {
                        Assert.assertTrue("the view did not refresh in time [baseTxn=" + baseTxn + ']', System.currentTimeMillis() < deadline);
                        final long ts = backfillTops[backfillCount % 2] - rnd.nextInt(200) * HOUR_MICROS;
                        try (ExhaustedReaderPool ignored = rnd.nextBoolean() ? new ExhaustedReaderPool(engine, viewToken) : null) {
                            serverMain.execute("INSERT INTO v VALUES ('b', " + backfillCount + ", " + ts + "::TIMESTAMP)");
                        }
                        backfilledRows.put("b\t").put(backfillCount).put(".0\t").put(Micros.toUSecString(ts)).put('\n');
                        backfillCount++;
                    } while (viewState.getLastRefreshBaseTxn() < baseTxn);
                }

                final int checksWithoutFreeReader = ServerMainMatViewSealedBackfillTest.getBusyViewReaders();
                LOG.info().$("backfills around a sealed partition [backfills=").$(backfillCount)
                        .$(", checksWithoutFreeReader=").$(checksWithoutFreeReader)
                        .I$();
                // Of the 40 backfills or more, half find no free reader. A running refresh holds one of the view's
                // pooled WAL writers, so a backfill can get the writer of the backfill before the last one, which was
                // on the same side.
                Assert.assertTrue("checksWithoutFreeReader=" + checksWithoutFreeReader, checksWithoutFreeReader >= 5);

                awaitRefreshed(engine, "v", seqTxn(engine, "base_price"), true);
                // no memory usage check: it reads process-wide counters per memory tag, which the started server's
                // threads change on their own
                new QueryAssertion(engine, serverMain.getSqlExecutionContext(), null, "SELECT sym, price, ts FROM v ORDER BY sym, price")
                        .noLeakCheck()
                        .noMemoryUsageCheck()
                        .expectSize()
                        .returns("sym\tprice\tts\n" + refreshedRows + backfilledRows + "s\t0.0\t2024-08-15T00:00:00.000000Z\n");
            }
        });
    }

    @Test
    public void testConcurrentBackfillBandAndRefreshFuzz() throws Exception {
        // Band mode of the concurrency fuzz above: backfills land around backfill_max_ts, from three buckets below its
        // floor to three above, each with a symbol of its own, while the worker pool runs IMMEDIATE refreshes under
        // REFRESH LIMIT. The view is DEFERRED and gets its limit before its first refresh, which the first base commit
        // of the loop starts while the backfills go on, so no refresh without a limit races that ALTER. The loop moves
        // base ingestion across buckets, writes base rows into the band, so that refreshes replace its buckets, runs
        // REFRESH FULL, drops the newest base partition now and then, which moves the boundary's anchor back, and
        // changes the limit among 1, 2 and 3 hours: the first refresh under a limit has no floor committed under it,
        // and the running refresh floor and the accepted-backfill frontier keep the backfills it would replace. A
        // quarter into the loop, and now and then after, the view switches to IMMEDIATE PERIOD (LENGTH 10s) and back:
        // a period timer is due at once, and its first refresh after the switch starts at lastPeriodHi, unset unless an
        // earlier period refresh set it and no FULL refresh without a period cleared it since, so at the base's first
        // row, publishes its floor and folds the accepted bucket ends while the band backfills commit. The period cap,
        // lastPeriodHi or the start of the incomplete 10-second period, lies near the wall clock, far above the band.
        // Now and then, and once halfway, the limit goes and comes back: a REFRESH FULL or a base row starts a refresh
        // that reads no limit, which the backfills right after the limit returns race.
        // Oracle: every accepted backfill is in the view exactly once at its timestamp, no refused one is, and every
        // refusal is the managed-zone refusal. An ALTER that extends the limit recomputes the newly managed zone and
        // may overwrite the backfills accepted under a shorter limit, as documented, so those count at most once; a
        // backfill accepted under the new limit or a longer one keeps its bucket frozen under it. An ALTER that removes
        // the limit may overwrite every backfill accepted before it, as documented, so those count at most once too,
        // after the oracle checked them right before the removal, once the refreshes caught up and the view's WAL
        // applied.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final int steps = 100 * Integer.getInteger(BACKFILL_FUZZ_ROUNDS_PROPERTY, 3);
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                serverMain.execute("create table base_price (sym symbol, price double, ts timestamp) timestamp(ts) partition by DAY WAL");
                // base rows an hour apart, far behind the wall clock, so that max(base_ts) is the anchor and each
                // forward row moves the boundary a bucket on
                long baseTs = (System.currentTimeMillis() * 1000L / HOUR_MICROS - 400) * HOUR_MICROS;
                serverMain.execute("insert into base_price select 'a', 1.0, (" + baseTs + " + x * " + HOUR_MICROS + ")::timestamp from long_sequence(30)");
                serverMain.awaitTxn("base_price", 1);
                baseTs += 31 * HOUR_MICROS;
                serverMain.execute("create materialized view price_1h refresh immediate deferred as " +
                        "select sym, last(price) price, ts from base_price sample by 1h");
                setRefreshLimit(serverMain, engine, "price_1h", true);
                final MatViewState viewState = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1h"));
                int limitHours = 1;

                final Map<String, Long> accepted = new HashMap<>();
                // the limit each backfill was accepted under
                final Map<String, Integer> acceptedLimitHours = new HashMap<>();
                // accepted under a shorter limit than a later ALTER set, or before a later ALTER removed the limit
                final Set<String> mayBeOverwritten = new HashSet<>();
                boolean isPeriodView = false;
                int periodSwitchCount = 0;
                int periodHiChangeCount = 0;
                long seenLastPeriodHi = Numbers.LONG_NULL;
                int refusedCount = 0;
                int acceptedAtFloorCount = 0;
                int refusedBelowFloorCount = 0;
                int runningFloorSeenCount = 0;
                int partitionDropCount = 0;
                int bandBaseRowCount = 0;
                int fullRefreshCount = 0;
                int limitChangeCount = 0;
                int limitRemovalCount = 0;
                // the backfills that a check before a removal found in the view exactly once
                int checkedBeforeRemovalCount = 0;
                for (int i = 0; i < steps; i++) {
                    final int op = rnd.nextInt(16);
                    if ((op == 7 && rnd.nextInt(4) == 0) || (i == steps / 2 && limitRemovalCount == 0)) {
                        // the limit goes and comes back, with a refresh that reads no limit in between; the removal
                        // may overwrite the backfills accepted before it, so the oracle checks them first, once the
                        // refreshes caught up and the view's WAL applied. The DEFERRED view has no refresh to catch up
                        // with before the loop's first base commit or REFRESH FULL starts its first one.
                        awaitRefreshed(engine, "price_1h", viewState.getLastRefreshBaseTxn() == -1 ? -1 : seqTxn(engine, "base_price"), true);
                        checkedBeforeRemovalCount += assertBandBackfillRows(serverMain, accepted, mayBeOverwritten);
                        mayBeOverwritten.addAll(accepted.keySet());
                        alterRefreshLimit(serverMain, viewState, 0);
                        if (rnd.nextBoolean()) {
                            serverMain.execute("refresh materialized view price_1h full");
                            fullRefreshCount++;
                        } else {
                            serverMain.execute("insert into base_price values('a', " + i + ", " + (baseTs + rnd.nextInt(60) * 60_000_000L) + "::timestamp)");
                            baseTs += HOUR_MICROS;
                        }
                        limitHours = 1 + rnd.nextInt(3);
                        alterRefreshLimit(serverMain, viewState, limitHours);
                        limitRemovalCount++;
                    } else if (op < 4) {
                        serverMain.execute("insert into base_price values('a', " + i + ", " + (baseTs + rnd.nextInt(60) * 60_000_000L) + "::timestamp)");
                        baseTs += HOUR_MICROS;
                    } else if (op == 4) {
                        // the newest partition goes, max(base_ts) moves back by up to a day
                        final String newestDay = Micros.toUSecString(baseTs - HOUR_MICROS).substring(0, 10);
                        try {
                            serverMain.execute("alter table base_price drop partition list '" + newestDay + "'");
                            partitionDropCount++;
                        } catch (CairoException | AssertionError e) {
                            // the base holds that day only, or the drop raced the WAL apply: the next one goes
                            LOG.info().$("partition drop skipped [day=").$(newestDay).$(", msg=").$(e.getMessage()).I$();
                        }
                    } else if (op == 5) {
                        // a base row in the band: the refresh of its commit replaces its bucket when it is managed;
                        // none while a FULL that read no limit holds the floor at 1970-01-01, far below the base
                        final long floor = readBackfillMaxTs(serverMain);
                        if (floor != 0) {
                            final long bandTs = floor + (rnd.nextInt(7) - 3) * HOUR_MICROS - (1 + rnd.nextInt(59)) * 60_000_000L;
                            serverMain.execute("insert into base_price values('a', " + i + ", " + bandTs + "::timestamp)");
                            bandBaseRowCount++;
                        }
                    } else if (op == 6) {
                        serverMain.execute("refresh materialized view price_1h full");
                        fullRefreshCount++;
                    } else if (op == 7) {
                        final int newLimitHours = 1 + rnd.nextInt(3);
                        if (newLimitHours != limitHours) {
                            for (Map.Entry<String, Integer> e : acceptedLimitHours.entrySet()) {
                                if (e.getValue() < newLimitHours) {
                                    mayBeOverwritten.add(e.getKey());
                                }
                            }
                            alterRefreshLimit(serverMain, viewState, newLimitHours);
                            limitHours = newLimitHours;
                            limitChangeCount++;
                        }
                    }
                    if ((op == 8 && rnd.nextInt(4) == 0) || (i == steps / 4 && !isPeriodView)) {
                        isPeriodView = !isPeriodView;
                        serverMain.execute("alter materialized view price_1h set refresh immediate" + (isPeriodView ? " period (length 10s)" : ""));
                        final long deadline = System.currentTimeMillis() + 60_000;
                        while ((viewState.getViewDefinition().getPeriodLength() > 0) != isPeriodView) {
                            Assert.assertTrue("SET REFRESH did not apply in time", System.currentTimeMillis() < deadline);
                            Os.sleep(1);
                        }
                        periodSwitchCount++;
                    }
                    final long lastPeriodHi = viewState.getLastPeriodHi();
                    if (lastPeriodHi != seenLastPeriodHi) {
                        seenLastPeriodHi = lastPeriodHi;
                        periodHiChangeCount++;
                    }
                    if (viewState.getRunningRefreshFrozenBoundaryFloor() != Numbers.LONG_NULL) {
                        runningFloorSeenCount++;
                    }
                    final long floor = readBackfillMaxTs(serverMain);
                    if (floor == 0) {
                        // a FULL that read no limit holds the floor at 1970-01-01 until it knows its range
                        continue;
                    }
                    final int bucketOffset = rnd.nextInt(7) - 3;
                    final long ts = floor + bucketOffset * HOUR_MICROS - (1 + rnd.nextInt(59)) * 60_000_000L;
                    final String sym = "b" + i;
                    try {
                        serverMain.execute("insert into price_1h values('" + sym + "', 1.0, " + ts + "::timestamp)");
                        accepted.put(sym, ts);
                        acceptedLimitHours.put(sym, limitHours);
                        if (bucketOffset == 0) {
                            acceptedAtFloorCount++;
                        }
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "backfill row falls in or past the managed zone of materialized view [view=price_1h");
                        assertManagedZoneRefusalMarker(e);
                        refusedCount++;
                        if (bucketOffset <= 0) {
                            // the floor moved down between the read and the check: a drop applied, or a refresh
                            // published its running floor
                            refusedBelowFloorCount++;
                        }
                    }
                }
                LOG.info().$("band backfills [accepted=").$(accepted.size())
                        .$(", acceptedAtFloor=").$(acceptedAtFloorCount)
                        .$(", mayBeOverwritten=").$(mayBeOverwritten.size())
                        .$(", refused=").$(refusedCount)
                        .$(", refusedBelowReadFloor=").$(refusedBelowFloorCount)
                        .$(", runningFloorSeen=").$(runningFloorSeenCount)
                        .$(", partitionDrops=").$(partitionDropCount)
                        .$(", bandBaseRows=").$(bandBaseRowCount)
                        .$(", fullRefreshes=").$(fullRefreshCount)
                        .$(", limitChanges=").$(limitChangeCount)
                        .$(", limitRemovals=").$(limitRemovalCount)
                        .$(", checkedBeforeRemoval=").$(checkedBeforeRemovalCount)
                        .$(", periodSwitches=").$(periodSwitchCount)
                        .$(", periodHiChanges=").$(periodHiChangeCount)
                        .I$();
                // rows three buckets above the floor are always refused, rows three below it accepted unless a drop
                // moved the floor a day back in between
                Assert.assertTrue(refusedCount > 0);
                Assert.assertFalse(accepted.isEmpty());
                Assert.assertTrue(periodSwitchCount > 0);
                Assert.assertTrue(limitRemovalCount > 0);

                awaitRefreshed(engine, "price_1h", seqTxn(engine, "base_price"), true);
                assertBandBackfillRows(serverMain, accepted, mayBeOverwritten);
            }
        });
    }

    @Test
    public void testHttpExecViewInsertRefusalRollbackFaultLoggedCritical() throws Exception {
        // An INSERT over /exec writes 5,000 rows into the view, one past its frozen zone, so the view refuses the commit,
        // and the rollback of the refused transaction fails: the files facade fails the mmap that remaps the transaction's
        // first WAL page, as the 5,000 rows of 16-byte WAL timestamps span two 64 KiB pages. The client gets the refusal,
        // and /exec logs the refusal's message alone, so the WAL writer logs the fault, which distressed it, as a critical
        // line with the fault's stack trace. The pool expels the writer, and the next INSERT lands through a new one. A
        // refusal whose rollback succeeds logs no critical line.
        final RollbackFaultFacade ff = new RollbackFaultFacade();
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithEnvVariables(
                    ff,
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true",
                    PropertyKey.CAIRO_WAL_WRITER_DATA_APPEND_PAGE_SIZE.getEnvVarName(), "65536"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createBackfillableView(serverMain, engine);
                final TableToken viewToken = engine.verifyTableName("v");
                final long viewSeqTxn = seqTxn(engine, "v");
                final ViewWriterReleases writerReleases = new ViewWriterReleases();
                engine.setPoolListener(writerReleases);
                final int walId = installRollbackFault(engine, viewToken, ff);
                final int releasedCount = writerReleases.getReleasedCount();
                capture.start();
                final String insert = twoPageInsertSql("f");
                Assert.assertEquals(
                        "400 {\"query\":\"" + insert + "\",\"error\":\"" + MANAGED_ZONE_MESSAGE + "\",\"position\":0}",
                        execOverHttp(serverMain, insert)
                );
                writerReleases.awaitReleased(releasedCount + 1);
                capture.drain();
                Assert.assertEquals(1, ff.faultCount.get());
                assertDiscardedRows(capture, 5_000, "00:00", "12:45", MANAGED_ZONE_MESSAGE);
                assertRollbackFaultCriticalLine(capture, walId);
                // the refusal's message names no fault
                assertLogCount(
                        capture,
                        "Z E i\\.q\\.c\\.h\\.p\\.JsonQueryProcessorState \\[\\d+] error \\[msg="
                                + Pattern.quote("`" + MANAGED_ZONE_MESSAGE + "`, errno=-1, q=`" + insert + "`]") + "\\r?\\n",
                        1
                );
                Assert.assertEquals(1, writerReleases.expelledCount.get());
                Assert.assertEquals(viewSeqTxn, seqTxn(engine, "v"));

                Assert.assertEquals("200 {\"dml\":\"OK\"}", execOverHttp(serverMain, "INSERT INTO v VALUES ('f', 42.0, '2024-09-10T01:00')"));
                Assert.assertEquals(viewSeqTxn + 1, seqTxn(engine, "v"));
                awaitRefreshed(engine, "v", 1, true);
                // none of the 5,000 rows landed
                serverMain.assertSql("select * from v where sym = 'f'", """
                        sym\tprice\tts
                        f\t42.0\t2024-09-10T01:00:00.000000Z
                        """);

                // a clean refusal through the new writer, whose validator is the view's own
                capture.start();
                final String managedRowInsert = "INSERT INTO v VALUES ('g', 1.0, '2024-09-10T12:45')";
                Assert.assertEquals(
                        "400 {\"query\":\"" + managedRowInsert + "\",\"error\":\"" + MANAGED_ZONE_MESSAGE + "\",\"position\":0}",
                        execOverHttp(serverMain, managedRowInsert)
                );
                capture.drain();
                assertDiscardedRows(capture, 1, "12:45", "12:45", MANAGED_ZONE_MESSAGE);
                assertLogCount(capture, "Z C i\\.q\\.c\\.w\\.WalWriter ", 0);
                Assert.assertEquals(1, ff.faultCount.get());
                Assert.assertEquals(1, writerReleases.expelledCount.get());
                Assert.assertEquals(viewSeqTxn + 1, seqTxn(engine, "v"));
                serverMain.assertSql("select count() from v where sym = 'g'", "count\n0\n");
                serverMain.assertSql(
                        "select view_status, invalidation_reason from materialized_views() where view_name = 'v'",
                        "view_status\tinvalidation_reason\n" +
                                "valid\t\n"
                );
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testIlpBackfillCannotAddViewColumn() throws Exception {
        // A line protocol backfill into a view with REFRESH LIMIT must not add a column the view lacks: a view's
        // columns change only through ALTER MATERIALIZED VIEW, which refuses the change on a view whose SQL relies
        // on generated column names. The line names a frozen-zone row, which the commit-time check would accept.
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                serverMain.execute("create table base_price (sym symbol, price double, ts timestamp) timestamp(ts) partition by DAY WAL");
                serverMain.execute("insert into base_price values ('a', 1.0, '2024-09-10T09:10'), ('a', 2.0, '2024-09-10T12:00')");
                serverMain.awaitTxn("base_price", 1);
                final String[] viewNames = {"named_http", "named_tcp", "gen_http", "gen_tcp"};
                for (String viewName : viewNames) {
                    if (viewName.startsWith("gen")) {
                        // a view of the previous version, whose SQL relies on generated column names
                        SqlParser.setMatViewExplicitNamesCheckSkipped(true);
                        try {
                            serverMain.execute("create materialized view " + viewName + " as (select sym, last(price), ts from base_price sample by 1h)");
                        } finally {
                            SqlParser.setMatViewExplicitNamesCheckSkipped(false);
                        }
                    } else {
                        serverMain.execute("create materialized view " + viewName + " as (select sym, last(price) price, ts from base_price sample by 1h)");
                    }
                }
                // the first build covers every bucket; the limit then freezes the ones below 11:00
                for (String viewName : viewNames) {
                    awaitRefreshed(engine, viewName, 1, false);
                    serverMain.execute("alter materialized view " + viewName + " set refresh limit 1 hour");
                }
                for (String viewName : viewNames) {
                    awaitRefreshed(engine, viewName, 1, true);
                }

                // frozen zone: base max 12:00, limit 1h -> boundary 11:00
                final long frozenTs = parseFloorPartialTimestamp("2024-09-10T08:00");
                for (String viewName : new String[]{"named_http", "gen_http"}) {
                    try (Sender sender = Sender.builder(Sender.Transport.HTTP).address("localhost:" + serverMain.getHttpServerPort()).build()) {
                        sender.table(viewName)
                                .symbol("sym", "a")
                                .doubleColumn("extra", 42.0)
                                .at(frozenTs, ChronoUnit.MICROS);
                        sender.flush();
                        Assert.fail("expected the line to be refused [view=" + viewName + ']');
                    } catch (LineSenderException e) {
                        TestUtils.assertContains(e.getMessage(), "table: " + viewName + ", column: extra does not exist; "
                                + "add columns to a materialized view with ALTER MATERIALIZED VIEW ... ADD COLUMN");
                    }
                }

                capture.start();
                for (String viewName : new String[]{"named_tcp", "gen_tcp"}) {
                    try (Sender sender = Sender.builder(Sender.Transport.TCP).address("localhost").port(ILP_PORT).build()) {
                        sender.table(viewName)
                                .symbol("sym", "a")
                                .doubleColumn("extra", 42.0)
                                .at(frozenTs, ChronoUnit.MICROS);
                        sender.flush();
                    }
                    // the line either fails or, without the check, adds the column
                    capture.waitForRegex("could not write ILP message \\[tableName=" + viewName + "|columnName=extra");
                }
                capture.assertNotLogged("columnName=extra");

                // the next refresh: the views keep their columns and stay valid
                serverMain.execute("insert into base_price values ('a', 3.0, '2024-09-10T13:10')");
                serverMain.awaitTxn("base_price", 2);
                for (String viewName : viewNames) {
                    awaitRefreshed(engine, viewName, 2, true);
                    final String valueColumn = viewName.startsWith("gen") ? "last" : "price";
                    serverMain.assertSql(
                            "select \"column\", type from table_columns('" + viewName + "')",
                            "column\ttype\n" +
                                    "sym\tSYMBOL\n" +
                                    valueColumn + "\tDOUBLE\n" +
                                    "ts\tTIMESTAMP\n"
                    );
                    serverMain.assertSql(
                            "select view_status, invalidation_reason from materialized_views() where view_name = '" + viewName + "'",
                            "view_status\tinvalidation_reason\n" +
                                    "valid\t\n"
                    );
                    serverMain.assertSql(
                            "select * from " + viewName,
                            "sym\t" + valueColumn + "\tts\n" +
                                    "a\t1.0\t2024-09-10T09:00:00.000000Z\n" +
                                    "a\t2.0\t2024-09-10T12:00:00.000000Z\n" +
                                    "a\t3.0\t2024-09-10T13:00:00.000000Z\n"
                    );
                }
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testIlpBackfillRejectedAfterRefreshLimitRemoved() throws Exception {
        // A line protocol connection keeps the table it resolved, past the backfill gate, for as long as it stays open.
        // Rows it sends after ALTER MATERIALIZED VIEW ... SET REFRESH LIMIT 0 meet the commit-time check, which refuses
        // them with the SQL gate's text "[view=v]"; the line protocol gate over HTTP says "materialized view: v".
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true",
                    // a TCP connection keeps an idle table for 10 minutes rather than 500 ms, so its next line reuses it
                    PropertyKey.LINE_TCP_MIN_IDLE_MS_BEFORE_WRITER_RELEASE.getEnvVarName(), "600000"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                serverMain.execute("create table base_price (sym symbol, price double, ts timestamp) timestamp(ts) partition by DAY WAL");
                serverMain.execute("insert into base_price values ('a', 1.0, '2024-09-10T09:10'), ('a', 2.0, '2024-09-10T12:00')");
                serverMain.awaitTxn("base_price", 1);
                final String[] viewNames = {"v_http", "v_tcp"};
                for (String viewName : viewNames) {
                    serverMain.execute("create materialized view " + viewName + " as (select sym, last(price) price, ts from base_price sample by 1h)");
                }
                // the first build covers every bucket; the limit then freezes the ones below 11:00
                for (String viewName : viewNames) {
                    awaitRefreshed(engine, viewName, 1, false);
                    serverMain.execute("alter materialized view " + viewName + " set refresh limit 1 hour");
                }
                for (String viewName : viewNames) {
                    awaitRefreshed(engine, viewName, 1, true);
                }

                // frozen zone: base max 12:00, limit 1h -> boundary 11:00
                final long frozenTs = parseFloorPartialTimestamp("2024-09-10T08:00");
                final long managedTs = parseFloorPartialTimestamp("2024-09-10T12:00");
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + serverMain.getHttpServerPort())
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    sender.table("v_http").symbol("sym", "a").doubleColumn("price", 5.0).at(frozenTs, ChronoUnit.MICROS);
                    sender.flush();
                    setRefreshLimit(serverMain, engine, "v_http", false);

                    sender.table("v_http").symbol("sym", "a").doubleColumn("price", 99.0).at(managedTs, ChronoUnit.MICROS);
                    try {
                        sender.flush();
                        Assert.fail("the stale connection's commit must be refused");
                    } catch (LineSenderException e) {
                        TestUtils.assertContains(e.getMessage(), "cannot modify materialized view [view=v_http]");
                    }
                    // the failed commit dropped the connection's table, so the retry meets the line protocol gate
                    try {
                        sender.flush();
                        Assert.fail("the retry must be refused by the gate");
                    } catch (LineSenderException e) {
                        TestUtils.assertContains(e.getMessage(), "cannot modify materialized view: v_http");
                    }
                }

                capture.start();
                try (Sender sender = Sender.builder(Sender.Transport.TCP).address("localhost").port(ILP_PORT).build()) {
                    sender.table("v_tcp").symbol("sym", "a").doubleColumn("price", 5.0).at(frozenTs, ChronoUnit.MICROS);
                    sender.flush();
                    awaitCount(serverMain, "select count() from v_tcp where ts = '2024-09-10T08:00:00.000000Z'", 1);
                    setRefreshLimit(serverMain, engine, "v_tcp", false);

                    sender.table("v_tcp").symbol("sym", "a").doubleColumn("price", 99.0).at(managedTs, ChronoUnit.MICROS);
                    sender.flush();
                    // the connection's commit fails: the line protocol gate fails a line without committing
                    capture.waitForRegex("commit[^\\n]*\\[table=v_tcp[^\\n]*cannot modify materialized view \\[view=v_tcp\\]");
                    // the connection stays open, so the commit interval commits the row: its refusal is bad data, not a
                    // server fault, so the interval commit logs it as an error, not as critical
                    capture.waitForRegex("Z E \\S+ commit failed \\[table=v_tcp~\\d+,ex=[^\\n]*cannot modify materialized view \\[view=v_tcp\\]");
                }
                Assert.assertEquals(0, capture.countLoggedRE("Z C \\S+ commit failed \\[table=v_tcp~"));
                // and without a stack trace
                capture.drain();
                assertCommitErrorWithoutStackTrace(capture, "v_tcp", "cannot modify materialized view [view=v_tcp]");

                for (String viewName : viewNames) {
                    awaitRefreshed(engine, viewName, 1, false);
                    serverMain.assertSql(
                            "select * from " + viewName,
                            """
                                    sym\tprice\tts
                                    a\t5.0\t2024-09-10T08:00:00.000000Z
                                    a\t1.0\t2024-09-10T09:00:00.000000Z
                                    a\t2.0\t2024-09-10T12:00:00.000000Z
                                    """
                    );
                    serverMain.assertSql(
                            "select view_status, invalidation_reason from materialized_views() where view_name = '" + viewName + "'",
                            "view_status\tinvalidation_reason\n" +
                                    "valid\t\n"
                    );
                }
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testIlpHttpCachedViewHandleWhileLimitReAddedIsRetried() throws Exception {
        // A keep-alive connection keeps the view it resolved past the backfill gate. Once SET REFRESH LIMIT 0 applied and
        // a new SET REFRESH LIMIT waits in the view's WAL, which SUSPEND WAL holds there, a request that writes a plain
        // table's row and a view row through it is refused before any table commits, with a status the sender retries.
        // Once RESUME WAL let the ALTER apply, the sender's next flush of the kept rows commits the request once.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createBackfillableView(serverMain, engine);
                final TableToken viewToken = engine.verifyTableName("v");
                final long frozenTs = parseFloorPartialTimestamp("2024-09-10T08:00");
                try (Sender sender = Sender.builder(Sender.Transport.HTTP)
                        .address("localhost:" + serverMain.getHttpServerPort())
                        .retryTimeoutMillis(0)
                        .build()
                ) {
                    sender.table("v").symbol("sym", "a").doubleColumn("price", 5.0).at(frozenTs, ChronoUnit.MICROS);
                    sender.flush();
                    setRefreshLimit(serverMain, engine, "v", false);
                    // no WAL apply run of the view is in progress, which could apply the ALTER below despite the
                    // suspension
                    awaitRefreshed(engine, "v", 1, false);
                    serverMain.execute("alter materialized view v suspend wal");
                    serverMain.execute("alter materialized view v set refresh limit 1 hour");
                    Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken));
                    final long tSeqTxn = seqTxn(engine, "t");
                    final long viewSeqTxn = seqTxn(engine, "v");

                    sender.table("t").longColumn("x", 1).at(parseFloorPartialTimestamp("2024-09-10T00:00"), ChronoUnit.MICROS);
                    sender.table("v").symbol("sym", "a").doubleColumn("price", 6.0).at(frozenTs - HOUR_MICROS, ChronoUnit.MICROS);
                    try {
                        sender.flush();
                        Assert.fail("the request must be refused while the view's limit waits in its WAL");
                    } catch (LineSenderException e) {
                        Assert.assertTrue(e.isRetryable());
                        TestUtils.assertContains(e.getMessage(), "Could not flush buffer: commit error for table: v, errno: -1, "
                                + "error: " + PENDING_LIMIT_MESSAGE + " [http-status=503, id: ");
                        TestUtils.assertContains(e.getMessage(), ", code: retry operation]");
                    }
                    Assert.assertEquals(tSeqTxn, seqTxn(engine, "t"));
                    Assert.assertEquals(viewSeqTxn, seqTxn(engine, "v"));

                    serverMain.execute("alter materialized view v resume wal");
                    awaitRefreshed(engine, "v", 1, true);
                    sender.flush();
                }
                awaitCount(serverMain, "select count() from t", 1);
                awaitCount(serverMain, "select count() from v where ts = '2024-09-10T07:00:00.000000Z'", 1);
                awaitRefreshed(engine, "v", 1, true);
                serverMain.assertSql("select * from v", """
                        sym\tprice\tts
                        a\t6.0\t2024-09-10T07:00:00.000000Z
                        a\t5.0\t2024-09-10T08:00:00.000000Z
                        a\t1.0\t2024-09-10T09:00:00.000000Z
                        a\t2.0\t2024-09-10T12:00:00.000000Z
                        """);
            }
        });
    }

    @Test
    public void testIlpHttpStaleViewHandleRefusedBeforeOtherTables() throws Exception {
        // A keep-alive connection keeps the view it resolved past the backfill gate. Once ALTER ... SET REFRESH LIMIT 0
        // has applied, a request that writes a plain table's row and a view row through it is refused before any table
        // commits, with the gate's message, as a client error the sender does not send again. The sender's next
        // connection meets the gate itself.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createBackfillableView(serverMain, engine);
                final long frozenTs = parseFloorPartialTimestamp("2024-09-10T08:00");
                try (Sender sender = Sender.builder(Sender.Transport.HTTP).address("localhost:" + serverMain.getHttpServerPort()).build()) {
                    sender.table("v").symbol("sym", "a").doubleColumn("price", 5.0).at(frozenTs, ChronoUnit.MICROS);
                    sender.flush();
                    setRefreshLimit(serverMain, engine, "v", false);
                    final long tSeqTxn = seqTxn(engine, "t");
                    final long viewSeqTxn = seqTxn(engine, "v");

                    sender.table("t").longColumn("x", 1).at(parseFloorPartialTimestamp("2024-09-10T00:00"), ChronoUnit.MICROS);
                    sender.table("v").symbol("sym", "a").doubleColumn("price", 6.0).at(frozenTs - HOUR_MICROS, ChronoUnit.MICROS);
                    try {
                        sender.flush();
                        Assert.fail("the stale connection's request must be refused");
                    } catch (LineSenderException e) {
                        Assert.assertFalse(e.isRetryable());
                        TestUtils.assertContains(e.getMessage(), "Could not flush buffer: commit error for table: v, errno: -1, "
                                + "error: cannot modify materialized view [view=v] [http-status=400, id: ");
                        TestUtils.assertContains(e.getMessage(), ", code: invalid]");
                    }
                    Assert.assertEquals(tSeqTxn, seqTxn(engine, "t"));
                    Assert.assertEquals(viewSeqTxn, seqTxn(engine, "v"));

                    sender.reset();
                    sender.table("v").symbol("sym", "a").doubleColumn("price", 6.0).at(frozenTs - HOUR_MICROS, ChronoUnit.MICROS);
                    try {
                        sender.flush();
                        Assert.fail("the next connection must meet the gate");
                    } catch (LineSenderException e) {
                        TestUtils.assertContains(e.getMessage(), "error in line 1: table: v; cannot modify materialized view: v");
                    }
                    sender.reset();
                }
                serverMain.assertSql("select count() from t", "count\n0\n");
                awaitRefreshed(engine, "v", 1, false);
                serverMain.assertSql("select * from v", """
                        sym\tprice\tts
                        a\t5.0\t2024-09-10T08:00:00.000000Z
                        a\t1.0\t2024-09-10T09:00:00.000000Z
                        a\t2.0\t2024-09-10T12:00:00.000000Z
                        """);
            }
        });
    }

    @Test
    public void testIlpTcpCommitFaultStaysCritical() throws Exception {
        // An ILP/TCP commit that fails for another reason than a clean refusal of the sender's rows is a server fault,
        // which the commit interval logs as one critical line with the stack trace: a CairoException without a refusal
        // marker, a refusal of either marker that carries another failure, as WalWriter reports a refusal whose rollback
        // failed, and a RuntimeException. A validator on the view's writer that fails only for user rows forces them.
        // A new connection's row lands afterward.
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createBackfillableView(serverMain, engine);
                final TableToken viewToken = engine.verifyTableName("v");
                final long viewSeqTxn = seqTxn(engine, "v");
                final ViewWriterReleases writerReleases = new ViewWriterReleases();
                engine.setPoolListener(writerReleases);
                final ForcedCommitFault[] faults = {
                        new ForcedCommitFault(
                                () -> CairoException.nonCritical().put("simulated commit fault"),
                                "simulated commit fault",
                                false,
                                "io.questdb.cairo.CairoException: [-1] simulated commit fault",
                                null
                        ),
                        // as WalWriter reports a refusal whose rollback failed, on a writer that stays healthy here
                        new ForcedCommitFault(
                                () -> {
                                    final CairoException refusal = CairoException.managedZoneRefusal().put("simulated managed zone refusal");
                                    refusal.addSuppressed(new RuntimeException("simulated rollback fault"));
                                    return refusal;
                                },
                                "simulated managed zone refusal",
                                false,
                                "io.questdb.cairo.CairoException: [-1] simulated managed zone refusal",
                                "java.lang.RuntimeException: simulated rollback fault"
                        ),
                        new ForcedCommitFault(
                                () -> {
                                    final CairoException refusal = CairoException.schemaMismatch().put("simulated schema mismatch");
                                    refusal.addSuppressed(new RuntimeException("simulated rollback fault"));
                                    return refusal;
                                },
                                "simulated schema mismatch",
                                false,
                                "io.questdb.cairo.CairoException: [-1] simulated schema mismatch",
                                "java.lang.RuntimeException: simulated rollback fault"
                        ),
                        // the validator fault distresses the writer, which the pool then expels
                        new ForcedCommitFault(
                                () -> new RuntimeException("simulated validator fault"),
                                "simulated validator fault",
                                false,
                                "java.lang.RuntimeException: simulated validator fault",
                                null
                        )
                };
                for (ForcedCommitFault fault : faults) {
                    final AtomicInteger thrownCount = installCommitFault(engine, viewToken, fault.factory());
                    final int releasedCount = writerReleases.getReleasedCount();
                    capture.start();
                    try (Sender sender = newTcpSender()) {
                        sender.table("v").symbol("sym", "a").doubleColumn("price", 7.0)
                                .at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
                        sender.flush();
                        // the connection stays open, so the commit interval, not the close, commits the row
                        capture.waitForRegex("LineTcpConnectionContext commit failed \\[table=v~\\d+,ex=[^\\n]*" + Pattern.quote(fault.text()));
                    }
                    // the connection's writer of the view is back in the pool, or expelled from it, so the next fault goes
                    // on the writer that the next connection takes
                    writerReleases.awaitReleased(releasedCount + 1);
                    capture.drain();
                    Assert.assertEquals("forced faults [fault=" + fault.text() + ']', 1, thrownCount.get());
                    assertIntervalCommitCriticalLine(capture, fault.text());
                    assertLoggedWithStackTrace(
                            capture,
                            "could not commit \\[table=v~\\d+, e=" + Pattern.quote(fault.rendering()),
                            fault.suppressedRendering() != null ? Pattern.quote(fault.suppressedRendering()) : null
                    );
                }
                Assert.assertEquals(viewSeqTxn, seqTxn(engine, "v"));

                // the view's own validator checks the next connection's rows again, as on a writer that the pool creates
                try (WalWriter viewWriter = engine.getWalWriter(viewToken)) {
                    viewWriter.setPreCommitValidator(new MatViewBackfillValidator(engine, viewToken));
                }
                sendFreshViewRow(serverMain, "x");
                serverMain.assertSql("select * from v where sym = 'x'", """
                        sym\tprice\tts
                        x\t2.0\t2024-09-10T02:00:00.000000Z
                        """);
                Assert.assertEquals(viewSeqTxn + 1, seqTxn(engine, "v"));
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testIlpTcpManagedZoneRowDiscardsViewCommit() throws Exception {
        // ILP/TCP refuses a managed-zone view row only at the view's commit, which discards every row of the commit,
        // the valid frozen-zone ones included: the sender is told nothing. This is accepted, since ILP backfill is for
        // rare error recovery. The server logs the discarded rows, so that the user knows what to send again, and logs
        // the failed commit as an error without a stack trace, not as a critical server fault. The view keeps its rows
        // and stays valid, and a new connection's frozen-zone row lands.
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createBackfillableView(serverMain, engine);
                final long viewSeqTxn = seqTxn(engine, "v");
                capture.start();
                try (Sender sender = Sender.builder(Sender.Transport.TCP).address("localhost").port(ILP_PORT).build()) {
                    sender.table("v").symbol("sym", "a").doubleColumn("price", 6.0)
                            .at(parseFloorPartialTimestamp("2024-09-10T07:00"), ChronoUnit.MICROS);
                    sender.table("v").symbol("sym", "a").doubleColumn("price", 95.0)
                            .at(parseFloorPartialTimestamp("2024-09-10T12:45"), ChronoUnit.MICROS);
                    sender.flush();
                    // the connection stays open, so the commit interval, not the close, commits the rows
                    capture.waitForRegex("pre-commit check refused the transaction, discarding its rows \\[table=v~\\d+, rows=2,"
                            + " minTs=2024-09-10T07:00:00.000000Z, maxTs=2024-09-10T12:45:00.000000Z,"
                            + " reason=backfill row falls in or past the managed zone of materialized view \\[view=v, maxRowTs=2024-09-10T12:45:00.000000Z");
                    capture.waitForRegex("Z E \\S+ commit failed \\[table=v~\\d+,ex=[^\\n]*backfill row falls in or past the managed zone");
                }
                Assert.assertEquals(0, capture.countLoggedRE("Z C \\S+ commit failed \\[table=v~"));
                capture.drain();
                assertCommitErrorWithoutStackTrace(capture, "v", MANAGED_ZONE_MESSAGE);
                Assert.assertEquals(viewSeqTxn, seqTxn(engine, "v"));

                try (Sender sender = Sender.builder(Sender.Transport.TCP).address("localhost").port(ILP_PORT).build()) {
                    sender.table("v").symbol("sym", "a").doubleColumn("price", 7.0)
                            .at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
                    sender.flush();
                }
                awaitCount(serverMain, "select count() from v where ts = '2024-09-10T08:00:00.000000Z'", 1);
                awaitRefreshed(engine, "v", 1, true);
                // the 07:00 row went with the refused commit
                serverMain.assertSql("select * from v", """
                        sym\tprice\tts
                        a\t7.0\t2024-09-10T08:00:00.000000Z
                        a\t1.0\t2024-09-10T09:00:00.000000Z
                        a\t2.0\t2024-09-10T12:00:00.000000Z
                        """);
                serverMain.assertSql(
                        "select view_status, invalidation_reason from materialized_views() where view_name = 'v'",
                        "view_status\tinvalidation_reason\n" +
                                "valid\t\n"
                );
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testIlpTcpViewCommitFailureSeverity() throws Exception {
        // A validator on the view's writer forces a failure at the commit of user rows, at the max-uncommitted-rows commit
        // and at the commit as the connection closes. A clean refusal, the table refusing the sender's rows and nothing
        // else failing, is the sender's bad data: the server logs its message without a stack trace, and answers the line
        // that met it at the max-uncommitted-rows commit as a refused line, with one error line. Every other failure is a
        // server fault, logged with its stack trace and, at the max-uncommitted-rows commit, with two critical lines: a
        // refusal that carries another failure, a CairoException without a refusal marker, and a RuntimeException.
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithoutIntervalCommits(
                    null,
                    PropertyKey.CAIRO_MAX_UNCOMMITTED_ROWS.getEnvVarName(), "3"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createBackfillableView(serverMain, engine);
                final TableToken viewToken = engine.verifyTableName("v");
                final long viewSeqTxn = seqTxn(engine, "v");
                final ViewWriterReleases writerReleases = new ViewWriterReleases();
                engine.setPoolListener(writerReleases);
                final ForcedCommitFault[] faults = {
                        new ForcedCommitFault(
                                () -> CairoException.schemaMismatch().put("simulated schema mismatch"),
                                "simulated schema mismatch",
                                true,
                                null,
                                null
                        ),
                        new ForcedCommitFault(
                                () -> CairoException.managedZoneRefusal().put("simulated managed zone refusal"),
                                "simulated managed zone refusal",
                                true,
                                null,
                                null
                        ),
                        // as WalWriter reports a refusal whose rollback failed, on a writer that stays healthy here
                        new ForcedCommitFault(
                                () -> {
                                    final CairoException refusal = CairoException.managedZoneRefusal().put("simulated refusal");
                                    refusal.addSuppressed(new RuntimeException("simulated rollback fault"));
                                    return refusal;
                                },
                                "simulated refusal",
                                false,
                                "io.questdb.cairo.CairoException: [-1] simulated refusal",
                                "java.lang.RuntimeException: simulated rollback fault"
                        ),
                        new ForcedCommitFault(
                                () -> CairoException.nonCritical().put("simulated commit fault"),
                                "simulated commit fault",
                                false,
                                "io.questdb.cairo.CairoException: [-1] simulated commit fault",
                                null
                        ),
                        // the validator fault distresses the writer, which the pool then expels
                        new ForcedCommitFault(
                                () -> new RuntimeException("simulated validator fault"),
                                "simulated validator fault",
                                false,
                                "java.lang.RuntimeException: simulated validator fault",
                                null
                        )
                };
                for (ForcedCommitFault fault : faults) {
                    for (boolean isThresholdCommit : new boolean[]{true, false}) {
                        final AtomicInteger thrownCount = installCommitFault(engine, viewToken, fault.factory());
                        final int releasedCount = writerReleases.getReleasedCount();
                        capture.start();
                        if (isThresholdCommit) {
                            sendUntilDropped("x", sender -> writeViewRows(sender, "x", "07:00", "08:00", "06:00"));
                        } else {
                            try (Sender sender = newTcpSender()) {
                                writeViewRows(sender, "x", "07:00");
                            }
                        }
                        // the connection's writer of the view is back in the pool, or expelled from it
                        writerReleases.awaitReleased(releasedCount + 1);
                        capture.drain();
                        Assert.assertEquals("forced faults [fault=" + fault.text() + ", isThresholdCommit=" + isThresholdCommit + ']', 1, thrownCount.get());
                        if (isThresholdCommit) {
                            if (fault.isCleanRefusal()) {
                                assertRefusedLine(capture, fault.text());
                            } else {
                                assertWriterFaultLines(capture, fault.text());
                                assertLoggedWithStackTrace(
                                        capture,
                                        "could not commit \\[table=v~\\d+, e=" + Pattern.quote(fault.rendering()),
                                        fault.suppressedRendering() != null ? Pattern.quote(fault.suppressedRendering()) : null
                                );
                            }
                        } else {
                            assertNoCriticalIlpLine(capture);
                            if (fault.isCleanRefusal()) {
                                assertCloseCommitErrorWithoutStackTrace(capture, fault.text());
                            } else {
                                assertLoggedWithStackTrace(
                                        capture,
                                        "cannot commit writer transaction, rolling back before releasing it \\[table=v~\\d+,ex=" + Pattern.quote(fault.rendering()),
                                        fault.suppressedRendering() != null ? Pattern.quote(fault.suppressedRendering()) : null
                                );
                            }
                        }
                    }
                }
                Assert.assertEquals(viewSeqTxn, seqTxn(engine, "v"));
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testIlpTcpViewCommitRefusalAtDefaultUncommittedRows() throws Exception {
        // At the default cairo.max.uncommitted.rows, 500,000, the last of a connection's 500,000 view rows commits them. A
        // row past the frozen zone among them gets the commit refused, which the server answers as a refused line, as at
        // any threshold. The refused transaction spans several WAL pages, so its rollback remaps the first one.
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithoutIntervalCommits(null)) {
                final CairoEngine engine = serverMain.getEngine();
                Assert.assertEquals(500_000, engine.getConfiguration().getMaxUncommittedRows());
                createBackfillableView(serverMain, engine);
                serverMain.assertSql(
                        "select maxUncommittedRows from tables() where table_name = 'v'",
                        "maxUncommittedRows\n500000\n"
                );
                capture.start();
                // row 500,001 never lands: the refused line drops the connection
                sendUntilDropped("d", sender -> {
                    writeRowsAroundManagedRow(sender, "d", 500_000);
                    writeViewRows(sender, "d", "06:00");
                });
                capture.drain();
                assertDiscardedRows(capture, 500_000, "00:00", "12:45", MANAGED_ZONE_MESSAGE);
                assertRefusedLine(capture, MANAGED_ZONE_MESSAGE);
                sendFreshViewRow(serverMain, "d");
                serverMain.assertSql("select count() from v where sym = 'd'", "count\n1\n");
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testIlpTcpViewCommitRefusalAtIntervalKeepsConnection() throws Exception {
        // The commit interval commits a connection's view rows outside any line, so the view's refusal of them refuses no
        // line: the connection stays open, and the sender's next row lands. The server logs the refusal as an error
        // without a stack trace, as at the max-uncommitted-rows commit.
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createBackfillableView(serverMain, engine);
                capture.start();
                try (Sender sender = newTcpSender()) {
                    writeViewRows(sender, "s", "07:00", "12:45");
                    sender.flush();
                    capture.waitForRegex("Z E \\S+ commit failed \\[table=v~\\d+,ex=" + Pattern.quote(MANAGED_ZONE_MESSAGE) + ']');
                    writeViewRows(sender, "s", "08:00");
                    sender.flush();
                    awaitCount(serverMain, "select count() from v where sym = 's'", 1);
                }
                capture.drain();
                assertDiscardedRows(capture, 2, "07:00", "12:45", MANAGED_ZONE_MESSAGE);
                assertCommitErrorWithoutStackTrace(capture, "v", MANAGED_ZONE_MESSAGE);
                assertLogCount(capture, "could not process line data", 0);
                assertNoCriticalIlpLine(capture);
                awaitRefreshed(engine, "v", 1, true);
                // the 07:00 row went with the refused commit
                serverMain.assertSql("select sym, price, ts from v where sym = 's'", """
                        sym\tprice\tts
                        s\t8.0\t2024-09-10T08:00:00.000000Z
                        """);
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testIlpTcpViewCommitRefusalAtOneUncommittedRow() throws Exception {
        // At cairo.max.uncommitted.rows=1 every view row commits alone: the view refuses the row past its frozen zone
        // alone, which the server answers as a refused line, and the row before it lands.
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithoutIntervalCommits(
                    null,
                    PropertyKey.CAIRO_MAX_UNCOMMITTED_ROWS.getEnvVarName(), "1"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createBackfillableView(serverMain, engine);
                capture.start();
                // 08:00 never lands: the refused line drops the connection
                sendUntilDropped("m", sender -> writeViewRows(sender, "m", "07:00", "12:45", "08:00"));
                capture.drain();
                assertDiscardedRows(capture, 1, "12:45", "12:45", MANAGED_ZONE_MESSAGE);
                assertRefusedLine(capture, MANAGED_ZONE_MESSAGE);
                sendFreshViewRow(serverMain, "m");
                awaitRefreshed(engine, "v", 1, true);
                serverMain.assertSql("select * from v order by sym, ts", """
                        sym\tprice\tts
                        a\t1.0\t2024-09-10T09:00:00.000000Z
                        a\t2.0\t2024-09-10T12:00:00.000000Z
                        m\t2.0\t2024-09-10T02:00:00.000000Z
                        m\t7.0\t2024-09-10T07:00:00.000000Z
                        """);
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testIlpTcpViewCommitRefusalAtUncommittedRows() throws Exception {
        // ILP/TCP commits a connection's view rows at every cairo.max.uncommitted.rows-th row, 3 here, and as the
        // connection closes. The view refuses a commit with a row past its frozen zone, which discards every row since
        // the previous commit: the sender's bad data. The server answers the line that met the refused commit as a refused
        // line, with one error line and no stack trace, never a critical line, and drops the connection, as at any
        // refused line. A new connection's row lands. The managed row comes before the row that commits, is it, or comes
        // after a commit; valid rows commit; the commit as the connection closes refuses a managed row; and the view
        // refuses every row once its REFRESH LIMIT is gone.
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithoutIntervalCommits(
                    null,
                    PropertyKey.CAIRO_MAX_UNCOMMITTED_ROWS.getEnvVarName(), "3"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createBackfillableView(serverMain, engine);

                // the managed row before the row that commits: row 3 commits rows 1-3, and 06:00 never lands
                capture.start();
                sendUntilDropped("s1", sender -> writeViewRows(sender, "s1", "07:00", "12:45", "08:00", "06:00"));
                capture.drain();
                assertDiscardedRows(capture, 3, "07:00", "12:45", MANAGED_ZONE_MESSAGE);
                assertRefusedLine(capture, MANAGED_ZONE_MESSAGE);
                sendFreshViewRow(serverMain, "s1");

                // the managed row commits rows 1-3
                capture.start();
                sendUntilDropped("s2", sender -> writeViewRows(sender, "s2", "07:00", "08:00", "12:45", "06:00"));
                capture.drain();
                assertDiscardedRows(capture, 3, "07:00", "12:45", MANAGED_ZONE_MESSAGE);
                assertRefusedLine(capture, MANAGED_ZONE_MESSAGE);
                sendFreshViewRow(serverMain, "s2");

                // the managed row after a commit: rows 1-3 land, row 6 commits rows 4-6, and 03:00 never lands
                capture.start();
                sendUntilDropped("s3", sender -> writeViewRows(sender, "s3", "07:00", "08:00", "06:00", "12:45", "05:00", "04:00", "03:00"));
                capture.drain();
                assertDiscardedRows(capture, 3, "04:00", "12:45", MANAGED_ZONE_MESSAGE);
                assertRefusedLine(capture, MANAGED_ZONE_MESSAGE);
                sendFreshViewRow(serverMain, "s3");

                // valid rows: row 3 commits rows 1-3, and the close the rest, on a connection that stays open
                capture.start();
                try (Sender sender = newTcpSender()) {
                    writeViewRows(sender, "s4", "07:00", "08:00", "06:00", "05:00");
                    sender.flush();
                    writeViewRows(sender, "s4", "04:00");
                    sender.flush();
                }
                awaitCount(serverMain, "select count() from v where sym = 's4'", 5);
                capture.drain();
                assertLogCount(capture, "pre-commit check refused the transaction", 0);
                assertLogCount(capture, "could not process line data", 0);
                assertNoCriticalIlpLine(capture);

                // the managed row below the threshold: the commit as the connection closes is refused
                capture.start();
                try (Sender sender = newTcpSender()) {
                    writeViewRows(sender, "s5", "07:00", "12:45");
                }
                capture.waitForRegex("cannot commit writer transaction, rolling back before releasing it \\[table=v~\\d+,");
                capture.drain();
                assertDiscardedRows(capture, 2, "07:00", "12:45", MANAGED_ZONE_MESSAGE);
                assertCloseCommitErrorWithoutStackTrace(capture, MANAGED_ZONE_MESSAGE);
                assertNoCriticalIlpLine(capture);
                sendFreshViewRow(serverMain, "s5");

                // the connection keeps the view it resolved while the view had its REFRESH LIMIT, and its next commit
                // after SET REFRESH LIMIT 0 is refused; runs last, since the view takes no backfill afterward
                capture.start();
                sendUntilDropped("s6", sender -> {
                    writeViewRows(sender, "s6", "07:00", "08:00", "06:00");
                    sender.flush();
                    awaitCount(serverMain, "select count() from v where sym = 's6'", 3);
                    setRefreshLimit(serverMain, engine, "v", false);
                    writeViewRows(sender, "s6", "05:00", "04:00", "03:00");
                });
                capture.drain();
                assertDiscardedRows(capture, 3, "03:00", "05:00", "cannot modify materialized view [view=v]");
                assertRefusedLine(capture, "cannot modify materialized view [view=v]");

                awaitRefreshed(engine, "v", 1, false);
                serverMain.assertSql("select * from v order by sym, ts", """
                        sym\tprice\tts
                        a\t1.0\t2024-09-10T09:00:00.000000Z
                        a\t2.0\t2024-09-10T12:00:00.000000Z
                        s1\t2.0\t2024-09-10T02:00:00.000000Z
                        s2\t2.0\t2024-09-10T02:00:00.000000Z
                        s3\t2.0\t2024-09-10T02:00:00.000000Z
                        s3\t6.0\t2024-09-10T06:00:00.000000Z
                        s3\t7.0\t2024-09-10T07:00:00.000000Z
                        s3\t8.0\t2024-09-10T08:00:00.000000Z
                        s4\t4.0\t2024-09-10T04:00:00.000000Z
                        s4\t5.0\t2024-09-10T05:00:00.000000Z
                        s4\t6.0\t2024-09-10T06:00:00.000000Z
                        s4\t7.0\t2024-09-10T07:00:00.000000Z
                        s4\t8.0\t2024-09-10T08:00:00.000000Z
                        s5\t2.0\t2024-09-10T02:00:00.000000Z
                        s6\t6.0\t2024-09-10T06:00:00.000000Z
                        s6\t7.0\t2024-09-10T07:00:00.000000Z
                        s6\t8.0\t2024-09-10T08:00:00.000000Z
                        """);
                serverMain.assertSql(
                        "select view_status, invalidation_reason from materialized_views() where view_name = 'v'",
                        "view_status\tinvalidation_reason\n" +
                                "valid\t\n"
                );
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testIlpTcpViewCommitRefusalAtUncommittedRowsWithoutDisconnectOnError() throws Exception {
        // With line.tcp.disconnect.on.error=false a refused line keeps the connection: the view's refused commit at the
        // max-uncommitted-rows row discards the rows since the previous commit, and the rows after that row land.
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithoutIntervalCommits(
                    null,
                    PropertyKey.CAIRO_MAX_UNCOMMITTED_ROWS.getEnvVarName(), "3",
                    PropertyKey.LINE_TCP_DISCONNECT_ON_ERROR.getEnvVarName(), "false"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createBackfillableView(serverMain, engine);
                capture.start();
                try (Sender sender = newTcpSender()) {
                    // row 3 commits rows 1-3, which the view refuses, and row 6 commits rows 4-6 through a new handle of
                    // the view
                    writeViewRows(sender, "k", "07:00", "12:45", "08:00", "06:00", "05:00", "04:00");
                    sender.flush();
                    awaitCount(serverMain, "select count() from v where sym = 'k'", 3);
                    // the close commits it
                    writeViewRows(sender, "k", "03:00");
                }
                awaitCount(serverMain, "select count() from v where sym = 'k'", 4);
                capture.drain();
                assertDiscardedRows(capture, 3, "07:00", "12:45", MANAGED_ZONE_MESSAGE);
                assertRefusedLine(capture, MANAGED_ZONE_MESSAGE);
                awaitRefreshed(engine, "v", 1, true);
                serverMain.assertSql("select * from v order by sym, ts", """
                        sym\tprice\tts
                        a\t1.0\t2024-09-10T09:00:00.000000Z
                        a\t2.0\t2024-09-10T12:00:00.000000Z
                        k\t3.0\t2024-09-10T03:00:00.000000Z
                        k\t4.0\t2024-09-10T04:00:00.000000Z
                        k\t5.0\t2024-09-10T05:00:00.000000Z
                        k\t6.0\t2024-09-10T06:00:00.000000Z
                        """);
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testIlpTcpViewCommitRefusalRollbackFaultAtIntervalStaysCritical() throws Exception {
        // The commit interval commits a connection's view rows, which the view refuses, and the rollback of the refused
        // transaction fails: the files facade fails the mmap that remaps the transaction's first WAL page, as the 5,000
        // rows of 16-byte WAL timestamps span two 64 KiB pages. The writer is distressed, a server fault on top of the
        // sender's bad data, so the server logs the refusal with its stack trace and the rollback fault, and the commit
        // interval logs it as one ILP critical line, where the max-uncommitted-rows commit logs two. The WAL writer logs
        // the failed rollback as a critical line of its own, with the fault's stack trace. The commit interval refuses no
        // line: the connection stays open, and its next row closes the distressed writer, which the pool expels, and
        // lands through a new one.
        final RollbackFaultFacade ff = new RollbackFaultFacade();
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithEnvVariables(
                    ff,
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true",
                    PropertyKey.CAIRO_WAL_WRITER_DATA_APPEND_PAGE_SIZE.getEnvVarName(), "65536",
                    // a 2 s commit interval commits the 5,000 rows at once: split across two commits, the refused
                    // transaction could stay inside one WAL page, and its rollback would not remap
                    PropertyKey.LINE_TCP_COMMIT_INTERVAL_FRACTION.getEnvVarName(), "0",
                    PropertyKey.LINE_TCP_COMMIT_INTERVAL_DEFAULT.getEnvVarName(), "2000",
                    // the idle release of the connection's table lies past the test, so it does not close the entry first
                    PropertyKey.LINE_TCP_MIN_IDLE_MS_BEFORE_WRITER_RELEASE.getEnvVarName(), "600000"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createBackfillableView(serverMain, engine);
                final TableToken viewToken = engine.verifyTableName("v");
                final long viewSeqTxn = seqTxn(engine, "v");
                final ViewWriterReleases writerReleases = new ViewWriterReleases();
                engine.setPoolListener(writerReleases);
                final int walId = installRollbackFault(engine, viewToken, ff);
                final int releasedCount = writerReleases.getReleasedCount();
                capture.start();
                try (Sender sender = newTcpSender()) {
                    writeRowsAroundManagedRow(sender, "f", 5_000);
                    sender.flush();
                    capture.waitForRegex("LineTcpConnectionContext commit failed \\[table=v~\\d+,ex=[^\\n]*" + Pattern.quote(MANAGED_ZONE_MESSAGE));
                    writeViewRows(sender, "f", "01:00");
                    sender.flush();
                    awaitCount(serverMain, "select count() from v where sym = 'f'", 1);
                }
                // the distressed writer was expelled from the pool, and the new one went back to it
                writerReleases.awaitReleased(releasedCount + 2);
                capture.drain();
                Assert.assertEquals(1, ff.faultCount.get());
                assertDiscardedRows(capture, 5_000, "00:00", "12:45", MANAGED_ZONE_MESSAGE);
                assertLoggedWithStackTrace(
                        capture,
                        "could not commit \\[table=v~\\d+, e=" + Pattern.quote("io.questdb.cairo.CairoException: [-1] " + MANAGED_ZONE_MESSAGE),
                        MMAP_FAULT_REGEX
                );
                assertIntervalCommitCriticalLine(capture, MANAGED_ZONE_MESSAGE);
                assertRollbackFaultCriticalLine(capture, walId);
                // Every other critical line is the commit interval retrying the distressed writer, which it does only when
                // an interval elapses before the next row arrives.
                final String distressedMessage = "WAL writer is distressed and cannot be used any more [table=v, wal=" + walId + ']';
                assertLogCount(
                        capture,
                        "Z C i\\.q\\.c\\.l\\.t\\.",
                        1 + capture.countLoggedRE("Z C i\\.q\\.c\\.l\\.t\\.LineTcpConnectionContext commit failed \\[table=v~\\d+,ex="
                                + Pattern.quote("io.questdb.cairo.CommitFailedException: " + distressedMessage))
                );
                assertLogCount(capture, "could not process line data", 0);
                assertLogCount(capture, "closing writer because of error", 0);
                // the next row closed the connection's entry of the distressed writer
                assertLogCount(capture, "Z E i\\.q\\.c\\.l\\.t\\.TableUpdateDetails cannot commit writer transaction, rolling back before releasing it \\[table=v~\\d+,ex="
                        + Pattern.quote("io.questdb.cairo.CairoException: [0] " + distressedMessage), 1);
                Assert.assertEquals(1, writerReleases.expelledCount.get());
                awaitRefreshed(engine, "v", 1, true);
                // none of the 5,000 rows landed
                serverMain.assertSql("select * from v where sym = 'f'", """
                        sym\tprice\tts
                        f\t1.0\t2024-09-10T01:00:00.000000Z
                        """);
                Assert.assertEquals(viewSeqTxn + 1, seqTxn(engine, "v"));
                serverMain.assertSql(
                        "select view_status, invalidation_reason from materialized_views() where view_name = 'v'",
                        "view_status\tinvalidation_reason\n" +
                                "valid\t\n"
                );
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testIlpTcpViewCommitRefusalRollbackFaultStaysCritical() throws Exception {
        // The view refuses a commit of a connection's rows, and the rollback of the refused transaction fails: the files
        // facade fails the mmap that remaps the transaction's first WAL page, as the 5,000 rows of 16-byte WAL timestamps
        // span two 64 KiB pages. The writer is distressed, a server fault on top of the sender's bad data, so the server
        // logs the refusal with its stack trace and the rollback fault, and answers the line that met the commit at
        // cairo.max.uncommitted.rows as a writer fault, with two ILP critical lines. The pool expels the writer, and a new
        // connection's row lands. The commit as the connection closes fails the same way, without the ILP critical lines.
        // At either commit the WAL writer logs the failed rollback as a critical line of its own, with the fault's stack
        // trace.
        final RollbackFaultFacade ff = new RollbackFaultFacade();
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithoutIntervalCommits(
                    ff,
                    PropertyKey.CAIRO_MAX_UNCOMMITTED_ROWS.getEnvVarName(), "5000",
                    PropertyKey.CAIRO_WAL_WRITER_DATA_APPEND_PAGE_SIZE.getEnvVarName(), "65536"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createBackfillableView(serverMain, engine);
                final TableToken viewToken = engine.verifyTableName("v");
                final long viewSeqTxn = seqTxn(engine, "v");
                final ViewWriterReleases writerReleases = new ViewWriterReleases();
                engine.setPoolListener(writerReleases);

                // at the max-uncommitted-rows commit, at row 5,000
                final int walId = installRollbackFault(engine, viewToken, ff);
                int releasedCount = writerReleases.getReleasedCount();
                capture.start();
                sendUntilDropped("f", sender -> writeRowsAroundManagedRow(sender, "f", 5_000));
                writerReleases.awaitReleased(releasedCount + 1);
                capture.drain();
                Assert.assertEquals(1, ff.faultCount.get());
                assertDiscardedRows(capture, 5_000, "00:00", "12:45", MANAGED_ZONE_MESSAGE);
                assertLoggedWithStackTrace(
                        capture,
                        "could not commit \\[table=v~\\d+, e=" + Pattern.quote("io.questdb.cairo.CairoException: [-1] " + MANAGED_ZONE_MESSAGE),
                        MMAP_FAULT_REGEX
                );
                assertWriterFaultLines(capture, MANAGED_ZONE_MESSAGE);
                assertRollbackFaultCriticalLine(capture, walId);
                // the connection's close finds the writer distressed
                assertLogCount(capture, "Z E i\\.q\\.c\\.l\\.t\\.TableUpdateDetails cannot commit writer transaction, rolling back before releasing it \\[table=v~\\d+,ex="
                        + Pattern.quote("io.questdb.cairo.CairoException: [0] WAL writer is distressed and cannot be used any more [table=v, wal=" + walId + ']'), 1);
                Assert.assertEquals(1, writerReleases.expelledCount.get());
                releasedCount = writerReleases.getReleasedCount();
                sendFreshViewRow(serverMain, "f");
                writerReleases.awaitReleased(releasedCount + 1);
                serverMain.assertSql("select * from v where sym = 'f'", """
                        sym\tprice\tts
                        f\t2.0\t2024-09-10T02:00:00.000000Z
                        """);
                Assert.assertEquals(viewSeqTxn + 1, seqTxn(engine, "v"));

                // at the commit as the connection closes
                final int closeWalId = installRollbackFault(engine, viewToken, ff);
                releasedCount = writerReleases.getReleasedCount();
                capture.start();
                try (Sender sender = newTcpSender()) {
                    writeRowsAroundManagedRow(sender, "g", 4_500);
                }
                writerReleases.awaitReleased(releasedCount + 1);
                capture.drain();
                Assert.assertEquals(2, ff.faultCount.get());
                assertDiscardedRows(capture, 4_500, "00:00", "12:45", MANAGED_ZONE_MESSAGE);
                assertLoggedWithStackTrace(
                        capture,
                        "cannot commit writer transaction, rolling back before releasing it \\[table=v~\\d+,ex="
                                + Pattern.quote("io.questdb.cairo.CairoException: [-1] " + MANAGED_ZONE_MESSAGE),
                        MMAP_FAULT_REGEX
                );
                assertNoCriticalIlpLine(capture);
                assertRollbackFaultCriticalLine(capture, closeWalId);
                Assert.assertEquals(2, writerReleases.expelledCount.get());
                sendFreshViewRow(serverMain, "g");
                serverMain.assertSql("select * from v where sym = 'g'", """
                        sym\tprice\tts
                        g\t2.0\t2024-09-10T02:00:00.000000Z
                        """);
                Assert.assertEquals(viewSeqTxn + 2, seqTxn(engine, "v"));
                awaitRefreshed(engine, "v", 1, true);
                serverMain.assertSql(
                        "select view_status, invalidation_reason from materialized_views() where view_name = 'v'",
                        "view_status\tinvalidation_reason\n" +
                                "valid\t\n"
                );
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testIlpTcpViewCommitRefusalWithMultiByteViewName() throws Exception {
        // A view whose name has 2- and 3-byte UTF-8 chars refuses an ILP/TCP sender's rows at the max-uncommitted-rows
        // commit and at the commit as the connection closes. Every line that the server logs for the refusals carries
        // the name intact, as valid UTF-8: the discarded rows, the refused commit, the refused line and the refused
        // commit at the close. The name has no 4-byte char: the refused line logs the line's table name as UTF-8 through
        // Utf8s.putSafe(), which renders a supplementary char as "??" (Utf8sTest#testPutSafeValidFourByteSequence).
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithoutIntervalCommits(
                    null,
                    PropertyKey.CAIRO_MAX_UNCOMMITTED_ROWS.getEnvVarName(), "3"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                final String viewName = "вью_価格";
                final String refusal = managedZoneMessage(viewName);
                createBackfillableView(serverMain, engine, viewName);

                // row 3 commits rows 1-3, which the view refuses, and the refused line drops the connection
                capture.start();
                sendUntilDropped(viewName, "s", sender -> writeRowsToView(sender, viewName, "s", "07:00", "12:45", "08:00"));
                capture.drain();
                assertDiscardedRows(capture, viewName, 3, "07:00", "12:45", refusal);
                assertRefusedLine(capture, viewName, refusal);

                // the commit as the connection closes refuses rows 1-2
                capture.start();
                try (Sender sender = newTcpSender()) {
                    writeRowsToView(sender, viewName, "s", "07:00", "12:45");
                }
                capture.waitForRegex("cannot commit writer transaction, rolling back before releasing it \\[table=");
                capture.drain();
                assertDiscardedRows(capture, viewName, 2, "07:00", "12:45", refusal);
                assertCloseCommitErrorWithoutStackTrace(capture, viewName, refusal);
                assertNoCriticalIlpLine(capture);

                // the view still takes rows, and neither refused commit left one
                sendFreshViewRow(serverMain, viewName, "s");
                awaitRefreshed(engine, viewName, 1, true);
                serverMain.assertSql("select * from " + viewName + " order by sym, ts", """
                        sym\tprice\tts
                        a\t1.0\t2024-09-10T09:00:00.000000Z
                        a\t2.0\t2024-09-10T12:00:00.000000Z
                        s\t2.0\t2024-09-10T02:00:00.000000Z
                        """);
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testIlpTcpViewDropWithUncommittedRows() throws Exception {
        assertIlpTcpViewDropWithUncommittedRows(true);
    }

    @Test
    public void testIlpTcpViewDropWithUncommittedRowsWithoutDisconnectOnError() throws Exception {
        assertIlpTcpViewDropWithUncommittedRows(false);
    }

    @Test
    public void testIlpTcpViewLineWithoutTimestampRefusedAlone() throws Exception {
        // An ILP/TCP view line without a timestamp takes the server's time, which lies past every floor of the frozen
        // zone at every retry: the line is refused as it appends, as a bad line, logged as an error, not as critical.
        // The connection drops, as on any refused line, and the frozen-zone row it sent before the line commits as the
        // connection closes, rather than going with a refused commit of the view. The view stays valid, and a new
        // connection's frozen-zone row lands.
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createBackfillableView(serverMain, engine);
                capture.start();
                try (Sender sender = Sender.builder(Sender.Transport.TCP).address("localhost").port(ILP_PORT).build()) {
                    sender.table("v").symbol("sym", "a").doubleColumn("price", 6.0)
                            .at(parseFloorPartialTimestamp("2024-09-10T07:00"), ChronoUnit.MICROS);
                    sender.table("v").symbol("sym", "a").doubleColumn("price", 95.0).atNow();
                    sender.flush();
                    // the line is refused, or, without the check, the view's commit is
                    capture.waitForRegex("could not process line data 1 \\[table=v, |pre-commit check refused the transaction, discarding its rows \\[table=v~");
                }
                capture.assertNotLogged("pre-commit check refused the transaction");
                Assert.assertEquals(1, capture.countLoggedRE("Z E \\S+ \\[\\d+] could not process line data 1 \\[table=v, msg=could not write ILP message \\[tableName=v, "
                        + "error=table: v; backfill row without a designated timestamp takes the server's time, which falls in or past the managed zone "
                        + "of the materialized view], errno=-1]"));
                awaitCount(serverMain, "select count() from v where ts = '2024-09-10T07:00:00.000000Z'", 1);

                try (Sender sender = Sender.builder(Sender.Transport.TCP).address("localhost").port(ILP_PORT).build()) {
                    sender.table("v").symbol("sym", "a").doubleColumn("price", 7.0)
                            .at(parseFloorPartialTimestamp("2024-09-10T08:00"), ChronoUnit.MICROS);
                    sender.flush();
                }
                awaitCount(serverMain, "select count() from v where ts = '2024-09-10T08:00:00.000000Z'", 1);
                awaitRefreshed(engine, "v", 1, true);
                capture.drain();
                Assert.assertEquals(0, capture.countLoggedRE("Z C i\\.q\\.c\\.l\\.t\\."));
                serverMain.assertSql("select * from v", """
                        sym\tprice\tts
                        a\t6.0\t2024-09-10T07:00:00.000000Z
                        a\t7.0\t2024-09-10T08:00:00.000000Z
                        a\t1.0\t2024-09-10T09:00:00.000000Z
                        a\t2.0\t2024-09-10T12:00:00.000000Z
                        """);
                serverMain.assertSql(
                        "select view_status, invalidation_reason from materialized_views() where view_name = 'v'",
                        "view_status\tinvalidation_reason\n" +
                                "valid\t\n"
                );
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testMixedTableBackfillFlushFuzz() throws Exception {
        // ILP/HTTP and QWP flushes write rows of 1-17 plain tables and 0-3 rows of a REFRESH LIMIT view, in random
        // order. A view row lies in the frozen zone, in the managed zone, or has no timestamp and takes the server's
        // time. A flush with a row without a timestamp is refused for good, ILP/HTTP 400 or a terminal QWP
        // SCHEMA_MISMATCH. Otherwise a flush with a managed-zone row is refused until the boundary moves past the row,
        // ILP/HTTP 503 or a retriable QWP WRITE_ERROR, which a sender that does not retry, or takes one strike, gives up
        // on. The senders' auto-flush is off, so each flush goes out as one ILP/HTTP request or one QWP frame, and a
        // refused flush commits nothing. On the first such refusal of each protocol, and now and then after, the test
        // lifts the refusal instead: a base row two hours past the base max moves the boundary past the flush's managed
        // rows, and the sender's retry of the same rows lands the flush. A flush that lands commits every row once. The
        // tables' row counts must match that model.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final String commitMode = switch (rnd.nextInt(3)) {
            case 0 -> "nosync";
            case 1 -> "adaptive";
            default -> "sync";
        };
        // the first five flushes have shapes of their own, see below
        final int flushCount = Math.max(5, Integer.getInteger("questdb.fuzz.backfill.flushes", 40));
        LOG.info().$("mixed backfill flush fuzz [commitMode=").$(commitMode).$(", flushes=").$(flushCount).I$();
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true",
                    PropertyKey.CAIRO_COMMIT_MODE.getEnvVarName(), commitMode
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createBackfillableView(serverMain, engine);
                // the ILP/HTTP connection's table map grows past 16 entries
                final int plainTableCount = 17;
                for (int i = 0; i < plainTableCount; i++) {
                    serverMain.execute("create table p" + i + " (x long, ts timestamp) timestamp(ts) partition by DAY WAL");
                }
                for (int i = 0; i < plainTableCount; i++) {
                    serverMain.awaitTable("p" + i);
                }
                final long[] expectedPlainRows = new long[plainTableCount];
                long expectedViewRows = 0;
                int refusedFlushes = 0;
                int acceptedFlushes = 0;
                int liftedHttpFlushes = 0;
                int liftedQwpFlushes = 0;
                int serverStampedHttpFlushes = 0;
                int serverStampedQwpFlushes = 0;
                // frozen-zone view rows fall before the view's 09:00 bucket; base max 12:00 puts the boundary bucket
                // floor at 11:00, and managed-zone rows in the base max's bucket, which a lift freezes
                final long frozenLo = parseFloorPartialTimestamp("2024-09-08T00:00");
                long baseMaxTs = parseFloorPartialTimestamp("2024-09-10T12:00");
                long baseTxn = 1;
                final long plainTs = parseFloorPartialTimestamp("2024-09-10T00:00");
                final String httpAddress = "localhost:" + serverMain.getHttpServerPort();
                // flush() alone sends: the client's auto-flush sends the rows buffered so far once its 1 s interval
                // has passed, which a slow host lets happen in the middle of a batch
                try (Sender httpSender = Sender.builder(Sender.Transport.HTTP)
                        .address(httpAddress)
                        .retryTimeoutMillis(0)
                        .disableAutoFlush()
                        .build()
                ) {
                    for (int flush = 0; flush < flushCount; flush++) {
                        // shapes in every run: a managed-zone row over ILP/HTTP, then over QWP, both lifted as the
                        // first managed-zone refusal of their protocol; a row without a timestamp over each protocol;
                        // a frozen-zone row
                        final int viewRowCount = flush < 5 ? 1 : rnd.nextInt(4);
                        final int[] viewRowKinds = new int[viewRowCount];
                        boolean hasManagedRow = false;
                        boolean hasServerStampedRow = false;
                        for (int i = 0; i < viewRowCount; i++) {
                            viewRowKinds[i] = switch (flush) {
                                case 0, 1 -> VIEW_ROW_MANAGED;
                                case 2, 3 -> VIEW_ROW_SERVER_STAMPED;
                                case 4 -> VIEW_ROW_FROZEN;
                                default -> drawViewRowKind(rnd);
                            };
                            hasManagedRow |= viewRowKinds[i] == VIEW_ROW_MANAGED;
                            hasServerStampedRow |= viewRowKinds[i] == VIEW_ROW_SERVER_STAMPED;
                        }
                        // the plain tables the flush writes, and the rows of each
                        final int[] plainRows = new int[plainTableCount];
                        final int tablesInFlush = 1 + rnd.nextInt(plainTableCount);
                        int rowCount = viewRowCount;
                        for (int i = 0; i < tablesInFlush; i++) {
                            final int rows = 1 + rnd.nextInt(3);
                            plainRows[rnd.nextInt(plainTableCount)] += rows;
                            rowCount += rows;
                        }
                        // a random order of the flush's rows: -1 - i for view row i, else a plain table index
                        final int[] order = new int[rowCount];
                        int n = 0;
                        for (int i = 0; i < viewRowCount; i++) {
                            order[n++] = -1 - i;
                        }
                        for (int t = 0; t < plainTableCount; t++) {
                            for (int r = 0; r < plainRows[t]; r++) {
                                order[n++] = t;
                            }
                        }
                        for (int i = rowCount - 1; i > 0; i--) {
                            final int j = rnd.nextInt(i + 1);
                            final int swap = order[i];
                            order[i] = order[j];
                            order[j] = swap;
                        }
                        final boolean isHttp = flush < 4 ? flush % 2 == 0 : rnd.nextBoolean();
                        // a refusal that the boundary's move lifts: the first of each protocol, and one in 8 after
                        final boolean isLifted = !hasServerStampedRow && hasManagedRow
                                && ((isHttp ? liftedHttpFlushes : liftedQwpFlushes) == 0 || rnd.nextInt(8) == 0);
                        if (isHttp) {
                            writeFuzzRows(httpSender, order, viewRowKinds, flush, frozenLo, baseMaxTs, plainTs);
                            LineSenderException refusal = null;
                            try {
                                httpSender.flush();
                            } catch (LineSenderException e) {
                                refusal = e;
                            }
                            Assert.assertEquals(
                                    "a flush with a managed-zone row or a row without a timestamp, and only such a flush, is refused [flush="
                                            + flush + ", e=" + (refusal != null ? refusal.getMessage() : null) + ']',
                                    hasManagedRow || hasServerStampedRow,
                                    refusal != null
                            );
                            if (hasServerStampedRow) {
                                Assert.assertFalse(refusal.isRetryable());
                                // the server numbers a request's rows from 1 and refuses the request at its first row
                                // without a timestamp: the line shows that the flush went out as one request
                                TestUtils.assertContains(refusal.getMessage(), "error in line " + firstServerStampedLine(order, viewRowKinds)
                                        + ": table: v; backfill row without a designated timestamp takes the server's time, "
                                        + "which falls in or past the managed zone of the materialized view [http-status=400, ");
                                serverStampedHttpFlushes++;
                                httpSender.reset();
                            } else if (hasManagedRow) {
                                Assert.assertTrue(refusal.isRetryable());
                                TestUtils.assertContains(refusal.getMessage(), "backfill row falls in or past the managed zone of materialized view [view=v, ");
                                TestUtils.assertContains(refusal.getMessage(), "[http-status=503, ");
                                if (isLifted) {
                                    baseMaxTs += 2 * HOUR_MICROS;
                                    liftBoundary(serverMain, engine, baseMaxTs, ++baseTxn);
                                    // the sender keeps the rows of the failed flush
                                    httpSender.flush();
                                    liftedHttpFlushes++;
                                } else {
                                    httpSender.reset();
                                }
                            }
                        } else {
                            final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
                            final CompletableFuture<SenderError> firstErrorFut = new CompletableFuture<>();
                            final CompletableFuture<SenderError> terminalFut = new CompletableFuture<>();
                            // flushAndGetSequence() alone sends: the client's auto-flush sends the rows buffered so far
                            // once the first of them is 100 ms old, which a stall in writeFuzzRows() can reach. The
                            // WebSocket transport refuses disableAutoFlush(), so the test turns off each trigger: rows
                            // and bytes with 0, the interval with Integer.MAX_VALUE.
                            final Sender.LineSenderBuilder qwpBuilder = Sender.builder(Sender.Transport.WEBSOCKET)
                                    .address(httpAddress)
                                    .autoFlushRows(0)
                                    .autoFlushBytes(0)
                                    .autoFlushIntervalMillis(Integer.MAX_VALUE)
                                    .errorHandler(err -> {
                                        errors.add(err);
                                        firstErrorFut.complete(err);
                                        if (err.getAppliedPolicy() == SenderError.Policy.TERMINAL) {
                                            terminalFut.complete(err);
                                        }
                                    });
                            if (isLifted) {
                                qwpBuilder.maxFrameRejections(1_000);
                            } else {
                                qwpBuilder.maxFrameRejections(1).poisonMinEscalationWindowMillis(0);
                            }
                            final QwpWebSocketSender qwpSender = (QwpWebSocketSender) qwpBuilder.build();
                            try {
                                writeFuzzRows(qwpSender, order, viewRowKinds, flush, frozenLo, baseMaxTs, plainTs);
                                long fsn = -1;
                                try {
                                    fsn = qwpSender.flushAndGetSequence();
                                } catch (LineSenderServerException e) {
                                    // the I/O thread latched the terminal before the flush's own error poll ran
                                }
                                if (hasServerStampedRow) {
                                    final SenderError terminal = terminalFut.get(30, TimeUnit.SECONDS);
                                    Assert.assertEquals("errors: " + errors, 1, errors.size());
                                    // the flush went out as the fresh sender's only frame
                                    Assert.assertEquals("errors: " + errors, 0, terminal.getFromFsn());
                                    Assert.assertEquals("errors: " + errors, 0, terminal.getToFsn());
                                    Assert.assertSame(SenderError.Category.SCHEMA_MISMATCH, terminal.getCategory());
                                    Assert.assertEquals("backfill row without a designated timestamp takes the server's time, "
                                            + "which falls in or past the managed zone of materialized view [view=v]", terminal.getServerMessage());
                                    serverStampedQwpFlushes++;
                                } else if (hasManagedRow) {
                                    final SenderError refusal = firstErrorFut.get(30, TimeUnit.SECONDS);
                                    // the flush went out as the fresh sender's only frame
                                    Assert.assertEquals("errors: " + errors, 0, refusal.getFromFsn());
                                    Assert.assertEquals("errors: " + errors, 0, refusal.getToFsn());
                                    Assert.assertSame(SenderError.Category.WRITE_ERROR, refusal.getCategory());
                                    Assert.assertSame(SenderError.Policy.RETRIABLE, refusal.getAppliedPolicy());
                                    TestUtils.assertContains(refusal.getServerMessage(), "backfill row falls in or past the managed zone of materialized view [view=v, ");
                                    if (isLifted) {
                                        Assert.assertTrue("test setup: the flush must publish [flush=" + flush + ']', fsn > -1);
                                        baseMaxTs += 2 * HOUR_MICROS;
                                        liftBoundary(serverMain, engine, baseMaxTs, ++baseTxn);
                                        Assert.assertTrue("the replay must land [flush=" + flush + ']', qwpSender.awaitAckedFsn(fsn, 60_000));
                                        for (int i = 0, m = errors.size(); i < m; i++) {
                                            Assert.assertSame("errors: " + errors, SenderError.Policy.RETRIABLE, errors.get(i).getAppliedPolicy());
                                        }
                                        liftedQwpFlushes++;
                                    } else {
                                        // one strike: the sender gives up on the frame at once
                                        final SenderError terminal = terminalFut.get(30, TimeUnit.SECONDS);
                                        Assert.assertEquals("errors: " + errors, 2, errors.size());
                                        Assert.assertSame(SenderError.Category.PROTOCOL_VIOLATION, terminal.getCategory());
                                    }
                                } else {
                                    Assert.assertTrue("the flush must be acknowledged [flush=" + flush + ']', qwpSender.awaitAckedFsn(fsn, 30_000));
                                    Assert.assertTrue("errors: " + errors, errors.isEmpty());
                                }
                            } finally {
                                try {
                                    qwpSender.close();
                                } catch (LineSenderServerException e) {
                                    // the latched terminal, asserted above
                                }
                            }
                        }
                        if (!hasServerStampedRow && (!hasManagedRow || isLifted)) {
                            acceptedFlushes++;
                            expectedViewRows += viewRowCount;
                            for (int t = 0; t < plainTableCount; t++) {
                                expectedPlainRows[t] += plainRows[t];
                            }
                        } else {
                            refusedFlushes++;
                        }
                    }
                }
                LOG.info().$("mixed backfill flush fuzz [accepted=").$(acceptedFlushes)
                        .$(", refused=").$(refusedFlushes)
                        .$(", liftedHttp=").$(liftedHttpFlushes)
                        .$(", liftedQwp=").$(liftedQwpFlushes)
                        .$(", serverStampedHttp=").$(serverStampedHttpFlushes)
                        .$(", serverStampedQwp=").$(serverStampedQwpFlushes)
                        .I$();
                Assert.assertTrue(liftedHttpFlushes > 0);
                Assert.assertTrue(liftedQwpFlushes > 0);
                Assert.assertTrue(serverStampedHttpFlushes > 0);
                Assert.assertTrue(serverStampedQwpFlushes > 0);
                for (int t = 0; t < plainTableCount; t++) {
                    awaitCount(serverMain, "select count() from p" + t, expectedPlainRows[t]);
                }
                awaitCount(serverMain, "select count() from v where sym = 'b'", expectedViewRows);
                awaitRefreshed(engine, "v", baseTxn, true);
                // the refreshes' rows: the 09:00 and 12:00 buckets, and the bucket of each lift's base row
                serverMain.assertSql("select count() from v where sym = 'a'", "count\n" + (2 + liftedHttpFlushes + liftedQwpFlushes) + "\n");
                serverMain.assertSql("select count() from v where sym = 'c'", "count\n0\n");
                serverMain.assertSql(
                        "select view_status, invalidation_reason from materialized_views() where view_name = 'v'",
                        "view_status\tinvalidation_reason\n" +
                                "valid\t\n"
                );
            }
        });
    }

    @Test
    public void testPgWirePreparedRefreshLimitAlterRecordsEachExecution() throws Exception {
        // A pg-wire connection keeps ALTER MATERIALIZED VIEW ... SET REFRESH LIMIT prepared on the server and runs it
        // twice. Each execution writes the ALTER to the view's WAL, where SUSPEND WAL holds it, and records it: a QWP
        // write meanwhile is refused with a status the sender retries, and lands once RESUME WAL let the ALTER apply.
        // Between the executions SET REFRESH LIMIT 0 applies, and a QWP write is refused at the first strike.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                serverMain.execute("create table base_price (sym symbol, price double, ts timestamp) timestamp(ts) partition by DAY WAL");
                serverMain.execute("insert into base_price values ('a', 1.0, '2024-09-10T09:10'), ('a', 2.0, '2024-09-10T12:00')");
                serverMain.awaitTxn("base_price", 1);
                serverMain.execute("create materialized view v as (select sym, last(price) price, ts from base_price sample by 1h)");
                awaitRefreshed(engine, "v", 1, false);
                final TableToken viewToken = engine.verifyTableName("v");
                final Properties properties = new Properties();
                properties.setProperty("user", "admin");
                properties.setProperty("password", "quest");
                // the server keeps the statement prepared from its first execution
                properties.setProperty("prepareThreshold", "-1");
                try (
                        Connection connection = DriverManager.getConnection(getPgConnectionUri(serverMain.getPgWireServerPort()), properties);
                        PreparedStatement alter = connection.prepareStatement("alter materialized view v set refresh limit 1 hour")
                ) {
                    for (int execution = 0; execution < 2; execution++) {
                        // no WAL apply run of the view is in progress, which could apply the ALTER below despite the
                        // suspension
                        awaitRefreshed(engine, "v", 1, false);
                        serverMain.execute("alter materialized view v suspend wal");
                        alter.execute();
                        Assert.assertFalse(engine.isBackfillableMatView(viewToken));
                        Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken));
                        final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
                        final CompletableFuture<SenderError> firstErrorFut = new CompletableFuture<>();
                        try (QwpWebSocketSender sender = (QwpWebSocketSender) Sender.builder(Sender.Transport.WEBSOCKET)
                                .address("localhost:" + serverMain.getHttpServerPort())
                                .errorHandler(err -> {
                                    errors.add(err);
                                    firstErrorFut.complete(err);
                                })
                                .build()
                        ) {
                            sender.table("v").symbol("sym", "b").doubleColumn("price", execution)
                                    .at(parseFloorPartialTimestamp("2024-09-10T08:00") - execution * HOUR_MICROS, ChronoUnit.MICROS);
                            final long fsn = sender.flushAndGetSequence();
                            final SenderError refusal = firstErrorFut.get(60, TimeUnit.SECONDS);
                            Assert.assertSame(SenderError.Category.WRITE_ERROR, refusal.getCategory());
                            Assert.assertSame(SenderError.Policy.RETRIABLE, refusal.getAppliedPolicy());
                            Assert.assertEquals(PENDING_LIMIT_MESSAGE, refusal.getServerMessage());
                            serverMain.execute("alter materialized view v resume wal");
                            awaitRefreshed(engine, "v", 1, true);
                            Assert.assertTrue("the replay must land", sender.awaitAckedFsn(fsn, 60_000));
                        }
                        for (int i = 0, n = errors.size(); i < n; i++) {
                            final SenderError error = errors.get(i);
                            Assert.assertSame("errors: " + errors, SenderError.Policy.RETRIABLE, error.getAppliedPolicy());
                            Assert.assertEquals(PENDING_LIMIT_MESSAGE, error.getServerMessage());
                        }
                        awaitCount(serverMain, "select count() from v where sym = 'b'", execution + 1);
                        if (execution == 0) {
                            setRefreshLimit(serverMain, engine, "v", false);
                            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken));
                            assertQwpPermanentViewRefusal(serverMain);
                        }
                    }
                }
                awaitRefreshed(engine, "v", 1, true);
                serverMain.assertSql("select * from v", """
                        sym\tprice\tts
                        b\t1.0\t2024-09-10T07:00:00.000000Z
                        b\t0.0\t2024-09-10T08:00:00.000000Z
                        a\t1.0\t2024-09-10T09:00:00.000000Z
                        a\t2.0\t2024-09-10T12:00:00.000000Z
                        """);
            }
        });
    }

    @Test
    public void testPgWireViewCommitRefusalRollbackFaultLoggedCritical() throws Exception {
        // A pg-wire INSERT in autocommit writes 5,000 rows into the view, one past its frozen zone. The commit checks the
        // rows before any table commits, and the frozen zone can shrink before the view's commit checks them again, as
        // when a refresh starts in between: a validator that passes its first check and runs the view's own on the
        // second forces that order. The commit refuses the rows, and the rollback of the refused transaction fails: the
        // files facade fails the mmap that remaps the transaction's first WAL page. The client gets the refusal's message
        // alone, so the WAL writer logs the fault, which distressed it, as a critical line with the fault's stack trace.
        // The connection stays open, the pool expels the writer, and the connection's next INSERT lands through a new one.
        final RollbackFaultFacade ff = new RollbackFaultFacade();
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithEnvVariables(
                    ff,
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true",
                    PropertyKey.CAIRO_WAL_WRITER_DATA_APPEND_PAGE_SIZE.getEnvVarName(), "65536"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createBackfillableView(serverMain, engine);
                final TableToken viewToken = engine.verifyTableName("v");
                final long viewSeqTxn = seqTxn(engine, "v");
                final ViewWriterReleases writerReleases = new ViewWriterReleases();
                engine.setPoolListener(writerReleases);
                final int walId = installRollbackFault(engine, viewToken, ff, 1);
                final int releasedCount = writerReleases.getReleasedCount();
                final Properties properties = new Properties();
                properties.setProperty("user", "admin");
                properties.setProperty("password", "quest");
                try (
                        Connection connection = DriverManager.getConnection(getPgConnectionUri(serverMain.getPgWireServerPort()), properties);
                        Statement statement = connection.createStatement()
                ) {
                    capture.start();
                    try {
                        statement.executeUpdate(twoPageInsertSql("p"));
                        Assert.fail("the view must refuse the INSERT");
                    } catch (PSQLException e) {
                        Assert.assertNotNull(e.getServerErrorMessage());
                        TestUtils.assertEquals(MANAGED_ZONE_MESSAGE, e.getServerErrorMessage().getMessage());
                    }
                    writerReleases.awaitReleased(releasedCount + 1);
                    capture.drain();
                    Assert.assertFalse(connection.isClosed());
                    Assert.assertEquals(1, ff.faultCount.get());
                    assertDiscardedRows(capture, 5_000, "00:00", "12:45", MANAGED_ZONE_MESSAGE);
                    assertRollbackFaultCriticalLine(capture, walId);
                    Assert.assertEquals(1, writerReleases.expelledCount.get());
                    Assert.assertEquals(viewSeqTxn, seqTxn(engine, "v"));

                    Assert.assertEquals(1, statement.executeUpdate("INSERT INTO v VALUES ('p', 42.0, '2024-09-10T01:00')"));
                }
                Assert.assertEquals(viewSeqTxn + 1, seqTxn(engine, "v"));
                awaitRefreshed(engine, "v", 1, true);
                // none of the 5,000 rows landed
                serverMain.assertSql("select * from v where sym = 'p'", """
                        sym\tprice\tts
                        p\t42.0\t2024-09-10T01:00:00.000000Z
                        """);
                serverMain.assertSql(
                        "select view_status, invalidation_reason from materialized_views() where view_name = 'v'",
                        "view_status\tinvalidation_reason\n" +
                                "valid\t\n"
                );
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testQwpDurableAckRetryReplaysUndurableFrames() throws Exception {
        // A sender that asks for a durable ack trims a frame only once the server reports its commit durable, so a
        // retry replays from the oldest frame that is not durable yet: frames before the refused one, which the server
        // committed and acknowledged, go again and commit again. Frame 0, a row of t, commits but stays undurable for
        // the server's 5 second group window; frame 1, a managed-zone view row, is refused until a refresh moves the
        // boundary past it. t gets frame 0's row once per attempt that sent it, the at-least-once cost of a retry, and
        // the view its row once. The sender holds each replay for 2 seconds, so that the refresh most likely lands
        // first, well within the group window.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true",
                    PropertyKey.CAIRO_COMMIT_MODE.getEnvVarName(), "adaptive",
                    // a table's first apply would publish a durable epoch at once; the group window alone moves the
                    // durable frontier here
                    PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL.getEnvVarName(), "-1",
                    PropertyKey.CAIRO_ADAPTIVE_COMMIT_GROUP_WINDOW.getEnvVarName(), "5000000"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createBackfillableView(serverMain, engine);
                final long tSeqTxn = seqTxn(engine, "t");
                final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
                final CompletableFuture<SenderError> firstErrorFut = new CompletableFuture<>();
                final QwpWebSocketSender sender = (QwpWebSocketSender) Sender.builder(Sender.Transport.WEBSOCKET)
                        .address("localhost:" + serverMain.getHttpServerPort())
                        .requestDurableAck("local")
                        .errorHandler(err -> {
                            errors.add(err);
                            firstErrorFut.complete(err);
                        })
                        .reconnectInitialBackoffMillis(2_000)
                        .maxFrameRejections(1_000)
                        .build();
                final long framesReplayed;
                try {
                    sender.table("t").longColumn("x", 1).at(parseFloorPartialTimestamp("2024-09-10T00:00"), ChronoUnit.MICROS);
                    Assert.assertEquals(0, sender.flushAndGetSequence());
                    sender.table("v").symbol("sym", "a").doubleColumn("price", 95.0)
                            .at(parseFloorPartialTimestamp("2024-09-10T12:45"), ChronoUnit.MICROS);
                    Assert.assertEquals(1, sender.flushAndGetSequence());
                    final SenderError refusal = firstErrorFut.get(60, TimeUnit.SECONDS);
                    Assert.assertSame(SenderError.Category.WRITE_ERROR, refusal.getCategory());
                    Assert.assertSame(SenderError.Policy.RETRIABLE, refusal.getAppliedPolicy());
                    Assert.assertEquals(MANAGED_ZONE_MESSAGE, refusal.getServerMessage());
                    Assert.assertEquals(1, refusal.getFromFsn());
                    liftBoundary(serverMain, engine, parseFloorPartialTimestamp("2024-09-10T14:00"), 2);
                    Assert.assertTrue("the replay must land and turn durable", sender.awaitAckedFsn(1, 60_000));
                    framesReplayed = sender.cursorSendLoopForTest().getTotalFramesReplayed();
                } finally {
                    sender.close();
                }
                final int retries = errors.size();
                for (int i = 0; i < retries; i++) {
                    final SenderError error = errors.get(i);
                    Assert.assertSame("errors: " + errors, SenderError.Policy.RETRIABLE, error.getAppliedPolicy());
                    Assert.assertEquals(MANAGED_ZONE_MESSAGE, error.getServerMessage());
                }
                // each retry replays frame 1, and frame 0 too while its commit is not durable
                final long frameZeroReplays = framesReplayed - retries;
                LOG.info().$("durable-ack backfill retries [retries=").$(retries).$(", framesReplayed=").$(framesReplayed).I$();
                Assert.assertTrue("frame 0 must be replayed before its commit turns durable [framesReplayed=" + framesReplayed
                        + ", retries=" + retries + ']', frameZeroReplays >= 1);
                Assert.assertEquals(tSeqTxn + 1 + frameZeroReplays, seqTxn(engine, "t"));
                awaitCount(serverMain, "select count() from t", 1 + frameZeroReplays);
                serverMain.assertSql("select x, count() from t", "x\tcount\n1\t" + (1 + frameZeroReplays) + "\n");
                awaitCount(serverMain, "select count() from v where ts = '2024-09-10T12:45:00.000000Z'", 1);
                awaitRefreshed(engine, "v", 2, true);
                serverMain.assertSql("select * from v", """
                        sym\tprice\tts
                        a\t1.0\t2024-09-10T09:00:00.000000Z
                        a\t2.0\t2024-09-10T12:00:00.000000Z
                        a\t95.0\t2024-09-10T12:45:00.000000Z
                        a\t3.0\t2024-09-10T14:00:00.000000Z
                        """);
            }
        });
    }

    @Test
    public void testQwpManagedZoneRowAfterBlockAtUncommittedRowsCapIsRetried() throws Exception {
        // A block that reaches the connection's max-uncommitted-rows cap cannot join a commit batch, so its frame
        // takes the normal path, where the appender commits the block's table at the cap before the frame's next
        // block appends. A managed-zone view block after it is refused as it appends, as a write error the sender
        // retries: each attempt commits the capped table's rows again, the at-least-once cost of a retry, and the
        // attempt after a refresh moved the boundary past the view row lands the frame. The sender holds each replay
        // for 2 seconds, so that the refresh most likely lands first, and retries for as long as it takes.
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true",
                    PropertyKey.QWP_MAX_UNCOMMITTED_ROWS.getEnvVarName(), "2"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                createBackfillableView(serverMain, engine);
                final long tSeqTxn = seqTxn(engine, "t");
                final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
                final CompletableFuture<SenderError> firstErrorFut = new CompletableFuture<>();
                final QwpWebSocketSender sender = (QwpWebSocketSender) Sender.builder(Sender.Transport.WEBSOCKET)
                        .address("localhost:" + serverMain.getHttpServerPort())
                        .errorHandler(err -> {
                            errors.add(err);
                            firstErrorFut.complete(err);
                        })
                        .reconnectInitialBackoffMillis(2_000)
                        .maxFrameRejections(1_000)
                        .build();
                try {
                    final long rowTs = parseFloorPartialTimestamp("2024-09-10T00:00");
                    sender.table("t").longColumn("x", 1).at(rowTs, ChronoUnit.MICROS);
                    sender.table("t").longColumn("x", 2).at(rowTs + 1, ChronoUnit.MICROS);
                    sender.table("v").symbol("sym", "a").doubleColumn("price", 95.0)
                            .at(parseFloorPartialTimestamp("2024-09-10T12:45"), ChronoUnit.MICROS);
                    final long fsn = sender.flushAndGetSequence();
                    final SenderError refusal = firstErrorFut.get(60, TimeUnit.SECONDS);
                    Assert.assertSame(SenderError.Category.WRITE_ERROR, refusal.getCategory());
                    Assert.assertSame(SenderError.Policy.RETRIABLE, refusal.getAppliedPolicy());
                    Assert.assertEquals(MANAGED_ZONE_MESSAGE, refusal.getServerMessage());
                    liftBoundary(serverMain, engine, parseFloorPartialTimestamp("2024-09-10T14:00"), 2);
                    Assert.assertTrue("the replay must land", sender.awaitAckedFsn(fsn, 60_000));
                } finally {
                    sender.close();
                }
                final int retries = errors.size();
                for (int i = 0; i < retries; i++) {
                    final SenderError error = errors.get(i);
                    Assert.assertSame("errors: " + errors, SenderError.Category.WRITE_ERROR, error.getCategory());
                    Assert.assertSame(SenderError.Policy.RETRIABLE, error.getAppliedPolicy());
                    Assert.assertEquals(MANAGED_ZONE_MESSAGE, error.getServerMessage());
                }
                // every attempt commits t's two rows at the cap, the refused ones and the one that lands
                final int attempts = retries + 1;
                Assert.assertEquals(tSeqTxn + attempts, seqTxn(engine, "t"));
                awaitCount(serverMain, "select count() from t", 2L * attempts);
                serverMain.assertSql("select x, count() from t order by x", "x\tcount\n1\t" + attempts + "\n2\t" + attempts + "\n");
                awaitCount(serverMain, "select count() from v where ts = '2024-09-10T12:45:00.000000Z'", 1);
                awaitRefreshed(engine, "v", 2, true);
                serverMain.assertSql("select * from v", """
                        sym\tprice\tts
                        a\t1.0\t2024-09-10T09:00:00.000000Z
                        a\t2.0\t2024-09-10T12:00:00.000000Z
                        a\t95.0\t2024-09-10T12:45:00.000000Z
                        a\t3.0\t2024-09-10T14:00:00.000000Z
                        """);
            }
        });
    }

    @Test
    public void testStaleBackfillAcrossRefreshLimitChangesFuzz() throws Exception {
        // One pg-wire connection keeps an INSERT prepared on the server while the view's REFRESH LIMIT goes back and
        // forth between 0 and 1 hour, and IMMEDIATE refreshes run as the base advances. An execution lands exactly
        // when the applied limit is 1 hour; otherwise its commit is refused with the backfill gate's message, or, while
        // a SET REFRESH LIMIT 1 HOUR that SUSPEND WAL holds waits in the view's WAL, with the refusal that a later
        // execution can pass, which one does once RESUME WAL let the ALTER apply.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true"
            )) {
                final CairoEngine engine = serverMain.getEngine();
                serverMain.execute("create table base_price (sym symbol, price double, ts timestamp) timestamp(ts) partition by DAY WAL");
                serverMain.execute("insert into base_price values('a', 1.0, '2024-09-10T12:00')");
                serverMain.awaitTxn("base_price", 1);
                serverMain.execute("create materialized view price_1h refresh immediate as " +
                        "select sym, last(price) price, ts from base_price sample by 1h");
                awaitRefreshed(engine, "price_1h", 1, false);
                setRefreshLimit(serverMain, engine, "price_1h", true);

                final Properties properties = new Properties();
                properties.setProperty("user", "admin");
                properties.setProperty("password", "quest");
                // the server keeps the statement prepared from its first execution
                properties.setProperty("prepareThreshold", "-1");
                int acceptedCount = 0;
                int refusedCount = 0;
                try (
                        Connection connection = DriverManager.getConnection(getPgConnectionUri(serverMain.getPgWireServerPort()), properties);
                        PreparedStatement insert = connection.prepareStatement("insert into price_1h values ('a', ?, ?)")
                ) {
                    // One frozen bucket per execution, descending from 09:00: base max 12:00 and the limit of 1 hour
                    // put the boundary at 11:00, and it only rises as the base advances.
                    long backfillTs = parseFloorPartialTimestamp("2024-09-10T09:00");
                    long advanceTs = parseFloorPartialTimestamp("2024-09-10T13:00");
                    // both outcomes in every run: an execution under the limit, then one after its removal
                    executeBackfill(insert, backfillTs, true);
                    acceptedCount++;
                    backfillTs -= HOUR_MICROS;
                    boolean isLimitSet = false;
                    setRefreshLimit(serverMain, engine, "price_1h", false);
                    executeBackfill(insert, backfillTs, false);
                    refusedCount++;
                    backfillTs -= HOUR_MICROS;
                    // and the limit on its way, which a later execution passes
                    setRefreshLimitWhileExecuting(serverMain, engine, insert, backfillTs);
                    refusedCount++;
                    acceptedCount++;
                    backfillTs -= HOUR_MICROS;
                    setRefreshLimit(serverMain, engine, "price_1h", false);

                    for (int step = 0; step < 200; step++) {
                        switch (rnd.nextInt(5)) {
                            case 0 -> {
                                isLimitSet = !isLimitSet;
                                setRefreshLimit(serverMain, engine, "price_1h", isLimitSet);
                            }
                            case 4 -> {
                                if (!isLimitSet) {
                                    setRefreshLimitWhileExecuting(serverMain, engine, insert, backfillTs);
                                    isLimitSet = true;
                                    refusedCount++;
                                    acceptedCount++;
                                    backfillTs -= HOUR_MICROS;
                                }
                            }
                            case 1 -> {
                                // triggers an IMMEDIATE refresh; the base stays below the real wall clock
                                serverMain.execute("insert into base_price values('a', 2.0, " + advanceTs + "::timestamp)");
                                advanceTs += HOUR_MICROS * (1 + rnd.nextInt(4));
                            }
                            default -> {
                                executeBackfill(insert, backfillTs, isLimitSet);
                                if (isLimitSet) {
                                    acceptedCount++;
                                } else {
                                    refusedCount++;
                                }
                                backfillTs -= HOUR_MICROS;
                            }
                        }
                    }
                }
                LOG.info().$("backfill executions [accepted=").$(acceptedCount).$(", refused=").$(refusedCount).I$();

                // every accepted backfill lands, and no refused one: refreshes write only buckets from 12:00 on
                awaitRefreshed(engine, "price_1h", 1, false);
                serverMain.assertSql(
                        "select count() from price_1h where ts < '2024-09-10T11:00:00.000000Z'",
                        "count\n" + acceptedCount + '\n'
                );
            }
        });
    }

    // Sets the view's REFRESH LIMIT in hours, 0 removing it, and waits until the view's definition has it.
    private static void alterRefreshLimit(TestServerMain serverMain, MatViewState viewState, int limitHours) {
        serverMain.execute("alter materialized view price_1h set refresh limit " + limitHours + " hours");
        final long deadline = System.currentTimeMillis() + 60_000;
        while (viewState.getViewDefinition().getRefreshLimitHoursOrMonths() != limitHours) {
            Assert.assertTrue("SET REFRESH LIMIT did not apply in time", System.currentTimeMillis() < deadline);
            Os.sleep(1);
        }
    }

    // Every accepted backfill of the band fuzz is in price_1h exactly once at its timestamp, and no refused one is; one
    // that a later ALTER may overwrite counts at most once. The first query leaves out the row of each backfill a later
    // ALTER may overwrite at its timestamp, there or not, and must return every other accepted backfill once at its
    // timestamp, and nothing else; the second finds a backfill with more than one row. A refresh of the worker pool that
    // removes the row of an overwritable backfill while the check runs changes neither result. Returns how many count
    // exactly once.
    private static int assertBandBackfillRows(TestServerMain serverMain, Map<String, Long> accepted, Set<String> mayBeOverwritten) throws Exception {
        final StringSink sql = new StringSink();
        sql.put("SELECT sym, ts FROM price_1h WHERE sym != 'a'");
        final StringSink expected = new StringSink();
        expected.put("sym\tts\n");
        boolean hasOverwritable = false;
        int exactlyOnceCount = 0;
        for (Map.Entry<String, Long> e : new TreeMap<>(accepted).entrySet()) {
            if (mayBeOverwritten.contains(e.getKey())) {
                sql.put(hasOverwritable ? ", '" : " AND concat(sym, '@', ts::long) NOT IN ('").put(e.getKey()).put('@').put(e.getValue()).put('\'');
                hasOverwritable = true;
            } else {
                expected.put(e.getKey()).put('\t').put(Micros.toUSecString(e.getValue())).put('\n');
                exactlyOnceCount++;
            }
        }
        if (hasOverwritable) {
            sql.put(')');
        }
        sql.put(" ORDER BY sym");
        // no memory usage check: it reads process-wide counters per memory tag, which the started server's threads
        // change on their own
        new QueryAssertion(serverMain.getEngine(), serverMain.getSqlExecutionContext(), null, sql)
                .noLeakCheck()
                .noMemoryUsageCheck()
                .returns(expected);
        new QueryAssertion(serverMain.getEngine(), serverMain.getSqlExecutionContext(), null, "SELECT sym FROM (SELECT sym, count() AS row_count FROM price_1h WHERE sym != 'a') WHERE row_count > 1")
                .noLeakCheck()
                .noMemoryUsageCheck()
                .returns("sym\n");
        return exactlyOnceCount;
    }

    // The commit of view v's rows as an ILP/TCP connection closed failed for the refusal, which the server logged once,
    // as an error without a stack trace.
    private static void assertCloseCommitErrorWithoutStackTrace(LogCapture capture, String refusal) {
        assertCloseCommitErrorWithoutStackTrace(capture, "v", refusal);
    }

    // As assertCloseCommitErrorWithoutStackTrace(LogCapture, String), for the view named viewName.
    private static void assertCloseCommitErrorWithoutStackTrace(LogCapture capture, String viewName, String refusal) {
        assertLogCount(
                capture,
                "Z E i\\.q\\.c\\.l\\.t\\.TableUpdateDetails cannot commit writer transaction, rolling back before releasing it \\[table="
                        + Pattern.quote(viewName) + "~\\d+,ex=" + Pattern.quote(refusal) + "]\\r?\\n",
                1
        );
        assertLogCount(capture, "cannot commit writer transaction[^\\n]*\\n\\s+at ", 0);
    }

    // The commit of the table's ILP rows failed for the refusal, which the server logged once, as an error without a
    // stack trace.
    private static void assertCommitErrorWithoutStackTrace(LogCapture capture, String tableName, String refusal) {
        assertLogCount(
                capture,
                "Z E i\\.q\\.c\\.l\\.t\\.TableUpdateDetails could not commit \\[table=" + tableName + "~\\d+, e=" + Pattern.quote(refusal) + "]\\r?\\n",
                1
        );
        assertLogCount(capture, "could not commit \\[table=" + tableName + "~\\d+, e=[^\\n]*\\n\\s+at ", 0);
    }

    // The view's writer refused one transaction and discarded its rows, from minTime to maxTime on 2024-09-10, such as
    // "07:00", for the reason.
    private static void assertDiscardedRows(LogCapture capture, int rowCount, String minTime, String maxTime, String reason) {
        assertDiscardedRows(capture, "v", rowCount, minTime, maxTime, reason);
    }

    // As assertDiscardedRows(LogCapture, int, String, String, String), for the view named viewName.
    private static void assertDiscardedRows(LogCapture capture, String viewName, int rowCount, String minTime, String maxTime, String reason) {
        assertLogCount(capture, "pre-commit check refused the transaction", 1);
        assertLogCount(
                capture,
                "Z E i\\.q\\.c\\.w\\.WalWriter pre-commit check refused the transaction, discarding its rows \\[table="
                        + Pattern.quote(viewName) + "~\\d+, "
                        + Pattern.quote("rows=" + rowCount + ", minTs=2024-09-10T" + minTime + ":00.000000Z, maxTs=2024-09-10T" + maxTime
                        + ":00.000000Z, reason=" + reason + ']'),
                1
        );
    }

    // DROP MATERIALIZED VIEW drops view v while an ILP/TCP connection holds the view's WAL writer with a frozen-zone row,
    // and the connection goes on with more rows of the view and a row of table t. The writer commits the view's rows at
    // cairo.max.uncommitted.rows, 3 here, or, with fewer rows, as the connection closes. Either commit finds no state of
    // the dropped view, which the view's validator lets through, and the sequencer refuses the commit as one into a
    // dropped table. At the max-uncommitted-rows commit, the server closes the writer and goes on with the next line
    // rather than refusing the line, so the row of t after it lands, under line.tcp.disconnect.on.error too. At the
    // commit as the connection closes, the server logs no failure. The server logs no critical line, suspends no WAL
    // table and releases every WAL writer of the connection, and no line creates a table named v.
    private static void assertIlpTcpViewDropWithUncommittedRows(boolean isDisconnectOnError) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try (final TestServerMain serverMain = startWithoutIntervalCommits(
                    null,
                    PropertyKey.CAIRO_MAX_UNCOMMITTED_ROWS.getEnvVarName(), "3",
                    PropertyKey.LINE_TCP_DISCONNECT_ON_ERROR.getEnvVarName(), Boolean.toString(isDisconnectOnError)
            )) {
                final CairoEngine engine = serverMain.getEngine();
                // set before v and t exist, so that it counts every take and release of their WAL writers
                final HeldWalWriters heldWriters = new HeldWalWriters();
                engine.setPoolListener(heldWriters);
                createBackfillableView(serverMain, engine);
                final long tableRowTsLo = parseFloorPartialTimestamp("2024-09-10");
                // the rows sent to t so far: row x has x in column x, at x hours past tableRowTsLo
                long tableRowCount = 0;
                for (boolean isThresholdCommit : new boolean[]{true, false}) {
                    if (!isThresholdCommit) {
                        // v again, over the same base, as the previous case dropped it
                        serverMain.execute("create materialized view v as (select sym, last(price) price, ts from base_price sample by 1h)");
                        awaitRefreshed(engine, "v", 1, false);
                        setRefreshLimit(serverMain, engine, "v", true);
                        awaitRefreshed(engine, "v", 1, true);
                    }
                    capture.start();
                    try (Sender sender = newTcpSender()) {
                        writeViewRows(sender, "d", "07:00");
                        tableRowCount++;
                        sender.table("t").longColumn("x", tableRowCount).at(tableRowTsLo + tableRowCount * HOUR_MICROS, ChronoUnit.MICROS);
                        sender.flush();
                        // the connection took the writer of t for the line after the view row, so it holds the writer of v
                        // with that row
                        heldWriters.awaitHeld(1, 1);
                        serverMain.execute("drop materialized view v");
                        if (isThresholdCommit) {
                            // 06:00 is row 3 of the writer, so its line meets the max-uncommitted-rows commit
                            writeViewRows(sender, "d", "08:00", "06:00");
                        } else {
                            writeViewRows(sender, "d", "08:00");
                        }
                        tableRowCount++;
                        sender.table("t").longColumn("x", tableRowCount).at(tableRowTsLo + tableRowCount * HOUR_MICROS, ChronoUnit.MICROS);
                    }
                    // the server released the connection's writers, and t applied the connection's rows
                    heldWriters.awaitHeld(0, 0);
                    serverMain.awaitTxn("t", isThresholdCommit ? 1 : 2);
                    capture.drain();
                    // the view's validator let the commit through, and the server refused no line
                    assertLogCount(capture, "pre-commit check refused the transaction", 0);
                    assertLogCount(capture, "could not process line data", 0);
                    // the max-uncommitted-rows commit closed the writer, and the commit at the close logged nothing
                    assertLogCount(
                            capture,
                            "Z I i\\.q\\.c\\.l\\.t\\.LineTcpMeasurementScheduler closing writer because table has been dropped \\(1\\) \\[table=v]",
                            isThresholdCommit ? 1 : 0
                    );
                    assertLogCount(capture, "cannot commit writer transaction", 0);
                    assertNoCriticalIlpLine(capture);
                    serverMain.assertSql("select x from t", isThresholdCommit ? "x\n1\n2\n" : "x\n1\n2\n3\n4\n");
                    serverMain.assertSql("select table_name from tables() where table_name = 'v'", "table_name\n");
                    serverMain.assertSql("select name from wal_tables() where suspended", "name\n");
                }
            } finally {
                capture.stop();
            }
        });
    }

    // The commit interval logged the failed commit of view v's rows as a server fault: one critical line that quotes the
    // failure, with the stack trace, and no error line.
    private static void assertIntervalCommitCriticalLine(LogCapture capture, String failure) {
        assertLogCount(
                capture,
                "Z C i\\.q\\.c\\.l\\.t\\.LineTcpConnectionContext commit failed \\[table=v~\\d+,ex="
                        + Pattern.quote("io.questdb.cairo.CommitFailedException: " + failure) + "\\r?\\n(\\tat [^\\n]*\\n)+",
                1
        );
        assertLogCount(capture, "Z E \\S+ commit failed \\[table=v~", 0);
    }

    private static void assertLogCount(LogCapture capture, String regex, int expectedCount) {
        Assert.assertEquals(regex, expectedCount, capture.countLoggedRE(regex));
    }

    // The table update details logged the failure once, as the line that the regex matches, with the failure's stack
    // trace and, when the failure carries one, the suppressed failure that the other regex matches.
    private static void assertLoggedWithStackTrace(LogCapture capture, String lineRegex, @Nullable String suppressedRegex) {
        assertLogCount(
                capture,
                "Z E i\\.q\\.c\\.l\\.t\\.TableUpdateDetails " + lineRegex + "\\r?\\n(\\tat [^\\n]*\\n)+"
                        + (suppressedRegex != null ? "\\tSuppressed: " + suppressedRegex + "\\r?\\n" : ""),
                1
        );
    }

    // A refusal of rows past the boundary, which refreshes, base rows and the clock move on, so a later write of the
    // same rows can pass: it carries the managed-zone marker, not the schema-mismatch marker of a refusal that repeats
    // at every write.
    private static void assertManagedZoneRefusalMarker(CairoException e) {
        Assert.assertTrue(e.isManagedZoneRefusal());
        Assert.assertFalse(e.isSchemaMismatch());
        Assert.assertFalse(e.isCritical());
    }

    private static void assertNoCriticalIlpLine(LogCapture capture) {
        assertLogCount(capture, "Z C i\\.q\\.c\\.l\\.t\\.", 0);
        assertLogCount(capture, "closing writer because of error", 0);
    }

    // The server answered the view's clean refusal of an ILP/TCP sender's rows as a refused line: one error line that
    // quotes the refusal, and no critical line. It logged the refused commit once, without a stack trace.
    private static void assertRefusedLine(LogCapture capture, String refusal) {
        assertRefusedLine(capture, "v", refusal);
    }

    // As assertRefusedLine(LogCapture, String), for the view named viewName.
    private static void assertRefusedLine(LogCapture capture, String viewName, String refusal) {
        assertNoCriticalIlpLine(capture);
        assertLogCount(
                capture,
                "Z E i\\.q\\.c\\.l\\.t\\.LineTcpConnectionContext \\[\\d+] could not process line data 1 "
                        + Pattern.quote("[table=" + viewName + ", msg=could not write ILP message [tableName=" + viewName + ", error=" + refusal + "], errno=-1]"),
                1
        );
        assertCommitErrorWithoutStackTrace(capture, viewName, refusal);
    }

    // The WAL writer of view v with the WAL id logged the failed rollback of a refused transaction once, as the only
    // critical line it logged: the failed remap of a 64 KiB WAL page that RollbackFaultFacade injects, with its stack
    // trace.
    private static void assertRollbackFaultCriticalLine(LogCapture capture, int walId) {
        assertLogCount(capture, "Z C i\\.q\\.c\\.w\\.WalWriter ", 1);
        assertLogCount(
                capture,
                "Z C i\\.q\\.c\\.w\\.WalWriter could not roll back the refused transaction, WAL writer will be closed \\[table=v~\\d+, walId="
                        + walId + ", ex=" + MMAP_FAULT_REGEX + "\\r?\\n(\\tat [^\\n]*\\n)+]\\r?\\n",
                1
        );
    }

    // The server answered the ILP/TCP line whose commit of view rows failed as a writer fault: two critical lines that
    // quote the failure, and no refused-line error.
    private static void assertWriterFaultLines(LogCapture capture, String failure) {
        assertLogCount(capture, "Z C i\\.q\\.c\\.l\\.t\\.", 2);
        assertLogCount(
                capture,
                "Z C i\\.q\\.c\\.l\\.t\\.LineTcpMeasurementScheduler closing writer because of error "
                        + Pattern.quote("[table=v, ex=io.questdb.cairo.CommitFailedException: " + failure) + "\\r?\\n",
                1
        );
        assertLogCount(
                capture,
                "Z C i\\.q\\.c\\.l\\.t\\.LineTcpConnectionContext \\[\\d+] could not process line data 1 "
                        + Pattern.quote("[table=v, msg=could not write ILP message to WAL [tableName=v, error=" + failure + "], errno=0]"),
                1
        );
        assertLogCount(capture, "Z E i\\.q\\.c\\.l\\.t\\.LineTcpConnectionContext \\[\\d+] could not process line data 1 ", 0);
    }

    // Waits until the count query returns the expected count, as the WAL apply catches up.
    private static void awaitCount(TestServerMain serverMain, String countSql, long expectedCount) {
        final String expected = "count\n" + expectedCount + '\n';
        final long deadline = System.currentTimeMillis() + 120_000;
        while (true) {
            try {
                serverMain.assertSql(countSql, expected);
                return;
            } catch (AssertionError e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }
                Os.sleep(50);
            }
        }
    }

    private static void awaitLatchFree(MatViewState viewState) {
        final long deadline = System.currentTimeMillis() + 60_000;
        while (viewState.isLocked()) {
            Assert.assertTrue("materialized view latch is still held", System.currentTimeMillis() < deadline);
            Os.sleep(1);
        }
    }

    // Waits until the view has refreshed up to the base txn, its WAL has applied and, when asked, it accepts backfill.
    private static void awaitRefreshed(CairoEngine engine, String viewName, long baseTxn, boolean isBackfillable) {
        final TableToken viewToken = engine.verifyTableName(viewName);
        final long deadline = System.currentTimeMillis() + 60_000;
        while (System.currentTimeMillis() < deadline) {
            final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
            final SeqTxnTracker viewTxnTracker = engine.getTableSequencerAPI().getTxnTracker(viewToken);
            if ((!isBackfillable || engine.isBackfillableMatView(viewToken)) && viewState != null && viewState.getLastRefreshBaseTxn() >= baseTxn
                    && viewTxnTracker.getWriterTxn() >= viewTxnTracker.getSeqTxn()) {
                return;
            }
            Os.sleep(10);
        }
        Assert.fail("materialized view did not refresh in time [view=" + viewName + ", baseTxn=" + baseTxn + ']');
    }

    // A WAL base table with rows at 09:10 and 12:00 on 2024-09-10 and a view v of its 1h buckets with REFRESH LIMIT
    // 1 HOUR: base max 12:00 puts the boundary bucket floor at 11:00. Plain WAL tables t and t2 take other rows.
    private static void createBackfillableView(TestServerMain serverMain, CairoEngine engine) {
        createBackfillableView(serverMain, engine, "v");
    }

    // As createBackfillableView(TestServerMain, CairoEngine), with the view named viewName.
    private static void createBackfillableView(TestServerMain serverMain, CairoEngine engine, String viewName) {
        serverMain.execute("create table base_price (sym symbol, price double, ts timestamp) timestamp(ts) partition by DAY WAL");
        serverMain.execute("insert into base_price values ('a', 1.0, '2024-09-10T09:10'), ('a', 2.0, '2024-09-10T12:00')");
        serverMain.awaitTxn("base_price", 1);
        serverMain.execute("create materialized view " + viewName + " as (select sym, last(price) price, ts from base_price sample by 1h)");
        awaitRefreshed(engine, viewName, 1, false);
        setRefreshLimit(serverMain, engine, viewName, true);
        awaitRefreshed(engine, viewName, 1, true);
        serverMain.execute("create table t (x long, ts timestamp) timestamp(ts) partition by DAY WAL");
        serverMain.execute("create table t2 (x long, ts timestamp) timestamp(ts) partition by DAY WAL");
        serverMain.awaitTable("t");
        serverMain.awaitTable("t2");
    }

    // A backfill timestamp of the base that runBackfillRightAfterLimitRound() writes: below the base's first row for
    // kind 0, in the base's missing day 4 or 13 for kind 1, and anywhere inside the base's range for kind 2.
    private static long drawRightAfterLimitBackfillTs(Rnd rnd, int kind, long baseLo, long baseMin, long baseMax) {
        return switch (kind) {
            case 0 -> baseMin - (1 + rnd.nextInt(48 * 60)) * 60_000_000L;
            case 1 -> baseLo + (4 + 9L * rnd.nextInt(2)) * 24 * HOUR_MICROS + rnd.nextInt(24 * 60) * 60_000_000L;
            default -> baseMin + rnd.nextLong(baseMax - baseMin);
        };
    }

    // A fuzz flush's view row: now and then without a timestamp, else in the frozen or, a third of the time, the
    // managed zone.
    private static int drawViewRowKind(Rnd rnd) {
        if (rnd.nextInt(8) == 0) {
            return VIEW_ROW_SERVER_STAMPED;
        }
        return rnd.nextInt(3) == 0 ? VIEW_ROW_MANAGED : VIEW_ROW_FROZEN;
    }

    // Flushes a frozen-zone row into view v from a QWP sender that halts at the first strike: the view has no REFRESH
    // LIMIT and gains none without a DDL, so the row is refused as a terminal SCHEMA_MISMATCH, and it does not land.
    private static void assertQwpPermanentViewRefusal(TestServerMain serverMain) throws Exception {
        final CairoEngine engine = serverMain.getEngine();
        final long viewSeqTxn = seqTxn(engine, "v");
        final CopyOnWriteArrayList<SenderError> errors = new CopyOnWriteArrayList<>();
        final CompletableFuture<SenderError> terminalFut = new CompletableFuture<>();
        try (QwpWebSocketSender sender = (QwpWebSocketSender) Sender.builder(Sender.Transport.WEBSOCKET)
                .address("localhost:" + serverMain.getHttpServerPort())
                .errorHandler(err -> {
                    errors.add(err);
                    if (err.getAppliedPolicy() == SenderError.Policy.TERMINAL) {
                        terminalFut.complete(err);
                    }
                })
                .maxFrameRejections(1)
                .poisonMinEscalationWindowMillis(0)
                .build()
        ) {
            sender.table("v").symbol("sym", "c").doubleColumn("price", 9.0)
                    .at(parseFloorPartialTimestamp("2024-09-10T06:00"), ChronoUnit.MICROS);
            try {
                sender.flush();
            } catch (LineSenderServerException e) {
                // the I/O thread latched the terminal before the flush's own error poll ran
            }
            final SenderError terminal = terminalFut.get(60, TimeUnit.SECONDS);
            Assert.assertEquals("the first error is the terminal one: " + errors, 1, errors.size());
            Assert.assertSame(SenderError.Category.SCHEMA_MISMATCH, terminal.getCategory());
            Assert.assertEquals("cannot modify materialized view [view=v]", terminal.getServerMessage());
        } catch (LineSenderServerException e) {
            // close() reports the latched terminal that the handler saw
            Assert.assertSame(SenderError.Category.SCHEMA_MISMATCH, e.getServerError().getCategory());
        }
        Assert.assertEquals(viewSeqTxn, seqTxn(engine, "v"));
    }

    // Runs the statement over /exec through the HTTP client, and returns the answer's status code and body, as
    // "<status> <body>".
    static String execOverHttp(TestServerMain serverMain, String sql) {
        try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance()) {
            return execOverHttp(httpClient, serverMain, sql);
        }
    }

    // As execOverHttp(TestServerMain, String), on the client's connection.
    static String execOverHttp(HttpClient httpClient, TestServerMain serverMain, String sql) {
        final HttpClient.Request request = httpClient.newRequest("localhost", serverMain.getHttpServerPort());
        return sendRequest(request.GET().url("/exec").query("query", sql));
    }

    // Sends the request, and returns the answer's status code and body, as "<status> <body>".
    static String sendRequest(HttpClient.Request request) {
        try (HttpClient.ResponseHeaders headers = request.send()) {
            headers.await();
            final StringSink body = new StringSink();
            final Response response = headers.getResponse();
            Fragment fragment;
            while ((fragment = response.recv()) != null) {
                Utf8s.utf8ToUtf16(fragment.lo(), fragment.hi(), body);
            }
            return headers.getStatusCode().asAsciiCharSequence() + " " + body;
        }
    }

    private static void executeBackfill(PreparedStatement insert, long ts, boolean isAccepted) throws Exception {
        insert.setDouble(1, 1.0);
        insert.setString(2, Micros.toUSecString(ts));
        if (isAccepted) {
            Assert.assertEquals(1, insert.executeUpdate());
            return;
        }
        try {
            insert.executeUpdate();
            Assert.fail("the INSERT must fail while the view has no REFRESH LIMIT [ts=" + ts + ']');
        } catch (PSQLException e) {
            Assert.assertNotNull(e.getServerErrorMessage());
            TestUtils.assertEquals("cannot modify materialized view [view=price_1h]", e.getServerErrorMessage().getMessage());
        }
    }

    // The line of a fuzz flush's first view row without a timestamp, counting the flush's rows from 1 in the order that
    // writeFuzzRows() writes them.
    private static int firstServerStampedLine(int[] order, int[] viewRowKinds) {
        for (int i = 0, n = order.length; i < n; i++) {
            if (order[i] < 0 && viewRowKinds[-1 - order[i]] == VIEW_ROW_SERVER_STAMPED) {
                return i + 1;
            }
        }
        throw new AssertionError("the flush has no view row without a timestamp");
    }

    // Installs on the view's pooled WAL writer, which the next connection's writer of the view takes, a validator that
    // throws the fault at a commit of user rows and checks any other commit as the view's own validator does. Returns
    // the count of the faults it threw.
    private static AtomicInteger installCommitFault(CairoEngine engine, TableToken viewToken, Supplier<RuntimeException> fault) {
        final AtomicInteger thrownCount = new AtomicInteger();
        final MatViewBackfillValidator validator = new MatViewBackfillValidator(engine, viewToken);
        try (WalWriter viewWriter = engine.getWalWriter(viewToken)) {
            viewWriter.setPreCommitValidator((txnType, dedupMode, txnMinTs, txnMaxTs) -> {
                if (txnType == WalTxnType.DATA && dedupMode == WalUtils.WAL_DEDUP_MODE_DEFAULT && txnMaxTs > -1) {
                    thrownCount.incrementAndGet();
                    throw fault.get();
                }
                validator.validate(txnType, dedupMode, txnMinTs, txnMaxTs);
            });
        }
        return thrownCount;
    }

    // Installs on the view's pooled WAL writer, which the next connection's writer of the view takes, the view's own
    // validator, which arms the files facade to fail the thread's next mmap when it refuses rows past the frozen zone:
    // the remap of the refused transaction's first WAL page as the writer rolls the transaction back. Returns the
    // writer's WAL id.
    private static int installRollbackFault(CairoEngine engine, TableToken viewToken, RollbackFaultFacade ff) {
        return installRollbackFault(engine, viewToken, ff, 0);
    }

    // As installRollbackFault(CairoEngine, TableToken, RollbackFaultFacade), with the validator passing its first
    // passedCheckCount checks unchecked: a pg-wire COMMIT checks the rows before it commits them, which checks them
    // again, and a frozen zone that shrinks in between refuses them only at the commit.
    private static int installRollbackFault(CairoEngine engine, TableToken viewToken, RollbackFaultFacade ff, int passedCheckCount) {
        final MatViewBackfillValidator validator = new MatViewBackfillValidator(engine, viewToken);
        final AtomicInteger checkCount = new AtomicInteger();
        try (WalWriter viewWriter = engine.getWalWriter(viewToken)) {
            viewWriter.setPreCommitValidator((txnType, dedupMode, txnMinTs, txnMaxTs) -> {
                if (checkCount.incrementAndGet() <= passedCheckCount) {
                    return;
                }
                try {
                    validator.validate(txnType, dedupMode, txnMinTs, txnMaxTs);
                } catch (CairoException e) {
                    if (e.isManagedZoneRefusal()) {
                        ff.faultThread = Thread.currentThread();
                    }
                    throw e;
                }
            });
            return viewWriter.getWalId();
        }
    }

    // Moves the boundary of view v, IMMEDIATE with REFRESH LIMIT 1 HOUR, past the bucket an hour below the base row's:
    // inserts the base row, which is base_price's txn baseTxn, and waits for the view's refresh of it.
    private static void liftBoundary(TestServerMain serverMain, CairoEngine engine, long baseRowTs, long baseTxn) {
        serverMain.execute("insert into base_price values ('a', 3.0, " + baseRowTs + "::timestamp)");
        serverMain.awaitTxn("base_price", baseTxn);
        awaitRefreshed(engine, "v", baseTxn, true);
    }

    // The refusal of a row at 12:45 by a view that createBackfillableView() created: base max 12:00 and REFRESH LIMIT
    // 1 HOUR put the view's boundary bucket floor at 11:00.
    private static String managedZoneMessage(String viewName) {
        return "backfill row falls in or past the managed zone of materialized view [view=" + viewName + ", "
                + "maxRowTs=2024-09-10T12:45:00.000000Z, rowBucket=[2024-09-10T12:00:00.000000Z, 2024-09-10T13:00:00.000000Z), "
                + "boundaryBucketFloor=2024-09-10T11:00:00.000000Z]; backfill bucket end must be at-or-before the boundary bucket floor";
    }

    private static Sender newTcpSender() {
        return Sender.builder(Sender.Transport.TCP).address("localhost").port(ILP_PORT).build();
    }

    // materialized_views() leaves a view out while the view's first refresh creates its state file, so the read waits
    // for the view's row
    private static long readBackfillMaxTs(TestServerMain serverMain) throws Exception {
        final long deadline = System.currentTimeMillis() + 60_000;
        while (true) {
            try (
                    RecordCursorFactory factory = serverMain.getEngine().select(
                            "select backfill_max_ts from materialized_views() where view_name = 'price_1h'",
                            serverMain.getSqlExecutionContext()
                    );
                    RecordCursor cursor = factory.getCursor(serverMain.getSqlExecutionContext())
            ) {
                if (cursor.hasNext()) {
                    return cursor.getRecord().getTimestamp(0);
                }
            }
            Assert.assertTrue("materialized_views() does not list price_1h", System.currentTimeMillis() < deadline);
            Os.sleep(1);
        }
    }

    // A round of testBackfillRightAfterLimitAddedDuringRunningRefresh() over table base_<round> and view v_<round>.
    private static void runBackfillRightAfterLimitRound(
            TestServerMain serverMain,
            CairoEngine engine,
            Rnd rnd,
            RefreshPause pause,
            int round
    ) throws Exception {
        final String baseName = "base_" + round;
        final String viewName = "v_" + round;
        final String viewSql = "select sym, last(price) price, ts from " + baseName + " where test_latched_counter() sample by 1h";
        // 364 hourly rows over 20 days from 2024-01-01, without the first six hours of every 37 and days 4 and 13,
        // so that partitions are missing too
        final long baseLo = parseFloorPartialTimestamp("2024-01-01T00:00");
        serverMain.execute("create table " + baseName + " (sym symbol, price double, ts timestamp) timestamp(ts) partition by DAY WAL");
        serverMain.execute("insert into " + baseName + " select 'a', x, (" + baseLo + " + x * " + HOUR_MICROS + ")::timestamp"
                + " from long_sequence(480) where x % 37 >= 6 and (x / 24) % 9 <> 4");
        serverMain.awaitTxn(baseName, 1);
        final long baseMin = baseLo + 6 * HOUR_MICROS;
        final long baseMax = baseLo + 480 * HOUR_MICROS;
        final boolean isFull = rnd.nextBoolean();
        // the refresh evaluates the filter once per base row, 364 times, and pauses at one of the first 300
        final int pauseRow = 1 + rnd.nextInt(300);
        final MatViewState viewState;
        // the view's refresh sequence before the FULL, which moves it as it ends; the initial build ends when it
        // moves the refresh position off -1
        final long refreshSeq;
        if (isFull) {
            serverMain.execute("create materialized view " + viewName + " as (" + viewSql + ")");
            awaitRefreshed(engine, viewName, 1, false);
            viewState = engine.getMatViewStateStore().getViewState(engine.verifyTableName(viewName));
            // the build moves the sequence before it releases the latch
            awaitLatchFree(viewState);
            refreshSeq = viewState.getRefreshSeq();
            pause.arm(pauseRow);
            serverMain.execute("refresh materialized view " + viewName + " full");
        } else {
            pause.arm(pauseRow);
            serverMain.execute("create materialized view " + viewName + " refresh immediate as (" + viewSql + ")");
            viewState = engine.getMatViewStateStore().getViewState(engine.verifyTableName(viewName));
            refreshSeq = -1;
        }
        pause.awaitReached(viewName);
        Assert.assertTrue(viewState.isLocked());
        setRefreshLimit(serverMain, engine, viewName, true);

        final Map<String, Long> accepted = new HashMap<>();
        final Set<String> refused = new HashSet<>();
        int backfillCount = 0;
        // While the refresh pauses, its floor is the one of its lowest bucket, the base's first row at 06:00: the
        // view accepts a backfill below it, and refuses one at or above it.
        for (int i = 0; i < 6; i++) {
            final int kind = i % 3;
            final long ts = drawRightAfterLimitBackfillTs(rnd, kind, baseLo, baseMin, baseMax);
            final String sym = "b" + backfillCount++;
            final boolean isAccepted = tryRightAfterLimitBackfill(serverMain, viewName, sym, ts);
            Assert.assertEquals(
                    "backfill while the refresh pauses [view=" + viewName + ", ts=" + Micros.toUSecString(ts) + ']',
                    kind == 0,
                    isAccepted
            );
            if (isAccepted) {
                accepted.put(sym, ts);
            } else {
                refused.add(sym);
            }
        }
        pause.release();

        // backfills while the refresh runs on, and 20 more once it ended
        final long deadline = System.currentTimeMillis() + 120_000;
        int backfillsAfterRefresh = 0;
        while (backfillsAfterRefresh < 20) {
            Assert.assertTrue("the refresh did not end in time [view=" + viewName + ']', System.currentTimeMillis() < deadline);
            if (!viewState.isLocked() && viewState.getLastRefreshBaseTxn() >= 1 && viewState.getRefreshSeq() > refreshSeq) {
                backfillsAfterRefresh++;
            }
            final long ts = drawRightAfterLimitBackfillTs(rnd, rnd.nextInt(3), baseLo, baseMin, baseMax);
            final String sym = "b" + backfillCount++;
            if (tryRightAfterLimitBackfill(serverMain, viewName, sym, ts)) {
                accepted.put(sym, ts);
            } else {
                refused.add(sym);
            }
        }
        LOG.info().$("backfills right after the limit [round=").$(round)
                .$(", full=").$(isFull)
                .$(", pauseRow=").$(pauseRow)
                .$(", accepted=").$(accepted.size())
                .$(", refused=").$(refused.size())
                .I$();

        awaitRefreshed(engine, viewName, 1, true);
        final StringSink expected = new StringSink();
        expected.put("sym\tts\n");
        for (Map.Entry<String, Long> e : new TreeMap<>(accepted).entrySet()) {
            expected.put(e.getKey()).put('\t').put(Micros.toUSecString(e.getValue())).put('\n');
        }
        try {
            // no memory usage check: it reads process-wide counters per memory tag, which the started server's
            // threads change on their own
            new QueryAssertion(engine, serverMain.getSqlExecutionContext(), null, "select sym, ts from " + viewName + " where sym != 'a' order by sym")
                    .noLeakCheck()
                    .noMemoryUsageCheck()
                    .returns(expected);
        } catch (AssertionError e) {
            throw new AssertionError("backfills in the view [round=" + round + ", full=" + isFull + ", pauseRow=" + pauseRow + ']', e);
        }
    }

    // Sends a frozen-zone row of view v with the symbol at 02:00 over a new ILP/TCP connection and waits until it lands:
    // after a refusal, the view and the server still take rows.
    private static void sendFreshViewRow(TestServerMain serverMain, String sym) {
        sendFreshViewRow(serverMain, "v", sym);
    }

    // As sendFreshViewRow(TestServerMain, String), to the view named viewName.
    private static void sendFreshViewRow(TestServerMain serverMain, String viewName, String sym) {
        try (Sender sender = newTcpSender()) {
            writeRowsToView(sender, viewName, sym, "02:00");
        }
        awaitCount(serverMain, "select count() from " + viewName + " where sym = '" + sym + "' and ts = '2024-09-10T02:00:00.000000Z'", 1);
    }

    // Sends the rows that the writer writes over a new ILP/TCP connection, then rows of view v with the symbol at 01:00,
    // which must never land, until a flush fails: the server dropped the connection, as it does at a refused line under
    // the default line.tcp.disconnect.on.error.
    private static void sendUntilDropped(String sym, Consumer<Sender> rowWriter) {
        sendUntilDropped("v", sym, rowWriter);
    }

    // As sendUntilDropped(String, Consumer), with the rows at 01:00 sent to the view named viewName.
    private static void sendUntilDropped(String viewName, String sym, Consumer<Sender> rowWriter) {
        final long deadline = System.currentTimeMillis() + 60_000;
        try (Sender sender = newTcpSender()) {
            rowWriter.accept(sender);
            sender.flush();
            while (true) {
                Assert.assertTrue("the server kept the connection", System.currentTimeMillis() < deadline);
                Os.sleep(50);
                writeRowsToView(sender, viewName, sym, "01:00");
                sender.flush();
            }
        } catch (LineSenderException e) {
            // a flush failed, or the close, which flushes again what the failed flush kept
            TestUtils.assertContains(e.getMessage(), "send error");
        }
    }

    private static long seqTxn(CairoEngine engine, String tableName) {
        return engine.getTableSequencerAPI().lastTxn(engine.verifyTableName(tableName));
    }

    // Sets the REFRESH LIMIT of price_1h, which has none, to 1 hour while SUSPEND WAL holds the ALTER in the view's WAL,
    // and executes the INSERT meanwhile: its commit is refused with the refusal a later execution can pass. Then RESUME
    // WAL lets the ALTER apply, and the INSERT executes again and lands.
    private static void setRefreshLimitWhileExecuting(TestServerMain serverMain, CairoEngine engine, PreparedStatement insert, long ts) throws Exception {
        final TableToken viewToken = engine.verifyTableName("price_1h");
        // no WAL apply run of the view is in progress, which could apply the ALTER below despite the suspension: the
        // base applied, and the view refreshed it all
        final long baseTxn = engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("base_price"));
        serverMain.awaitTxn("base_price", baseTxn);
        awaitRefreshed(engine, "price_1h", baseTxn, false);
        serverMain.execute("alter materialized view price_1h suspend wal");
        serverMain.execute("alter materialized view price_1h set refresh limit 1 hour");
        Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken));
        insert.setDouble(1, 1.0);
        insert.setString(2, Micros.toUSecString(ts));
        try {
            insert.executeUpdate();
            Assert.fail("the INSERT must fail while the view's REFRESH LIMIT waits in its WAL [ts=" + ts + ']');
        } catch (PSQLException e) {
            Assert.assertNotNull(e.getServerErrorMessage());
            TestUtils.assertEquals("cannot modify materialized view until its REFRESH LIMIT applies [view=price_1h]", e.getServerErrorMessage().getMessage());
        }
        serverMain.execute("alter materialized view price_1h resume wal");
        final long deadline = System.currentTimeMillis() + 60_000;
        while (!engine.isBackfillableMatView(viewToken)) {
            Assert.assertTrue("SET REFRESH LIMIT did not apply in time", System.currentTimeMillis() < deadline);
            Os.sleep(5);
        }
        executeBackfill(insert, ts, true);
    }

    // Sets the view's REFRESH LIMIT to 1 hour, or removes it, and waits until the change has applied.
    private static void setRefreshLimit(TestServerMain serverMain, CairoEngine engine, String viewName, boolean isLimitSet) {
        serverMain.execute("alter materialized view " + viewName + " set refresh limit " + (isLimitSet ? "1 hour" : "0 hour"));
        final TableToken viewToken = engine.verifyTableName(viewName);
        final long deadline = System.currentTimeMillis() + 60_000;
        while (engine.isBackfillableMatView(viewToken) != isLimitSet) {
            if (System.currentTimeMillis() > deadline) {
                Assert.fail("SET REFRESH LIMIT did not apply in time [view=" + viewName + ", isLimitSet=" + isLimitSet + ']');
            }
            Os.sleep(5);
        }
    }

    // Starts the server with materialized views and with the settings, on the files facade, the default one when null.
    // Only the max-uncommitted-rows commit and the commit as a connection closes commit ILP/TCP rows: the commit
    // interval and the idle release of a connection's table lie past any test.
    private static TestServerMain startWithoutIntervalCommits(@Nullable FilesFacade ff, String... envs) {
        final String[] commitEnvs = {
                PropertyKey.CAIRO_MAT_VIEW_ENABLED.getEnvVarName(), "true",
                PropertyKey.LINE_TCP_COMMIT_INTERVAL_FRACTION.getEnvVarName(), "0",
                PropertyKey.LINE_TCP_COMMIT_INTERVAL_DEFAULT.getEnvVarName(), "60000",
                PropertyKey.LINE_TCP_MIN_IDLE_MS_BEFORE_WRITER_RELEASE.getEnvVarName(), "600000"
        };
        final String[] allEnvs = Arrays.copyOf(commitEnvs, commitEnvs.length + envs.length);
        System.arraycopy(envs, 0, allEnvs, commitEnvs.length, envs.length);
        return ff != null ? startWithEnvVariables(ff, allEnvs) : startWithEnvVariables(allEnvs);
    }

    // Inserts a row with the symbol at ts into the view of runBackfillRightAfterLimitRound(): returns true when the view
    // accepts it, and false when it refuses it with the managed-zone refusal.
    private static boolean tryRightAfterLimitBackfill(TestServerMain serverMain, String viewName, String sym, long ts) {
        try {
            serverMain.execute("insert into " + viewName + " values('" + sym + "', 1.0, " + ts + "::timestamp)");
            return true;
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "backfill row falls in or past the managed zone of materialized view [view=" + viewName);
            assertManagedZoneRefusalMarker(e);
            return false;
        }
    }

    // An INSERT into view v of 5,000 rows with the symbol, a microsecond apart from 2024-09-10T00:00, but for row 2,501 at
    // 12:45, past the frozen zone. Their 16-byte WAL timestamps span two 64 KiB WAL pages.
    private static String twoPageInsertSql(String sym) {
        return "INSERT INTO v SELECT '" + sym + "', x::DOUBLE, "
                + "(CASE WHEN x = 2_501 THEN 1_725_972_300_000_000 ELSE 1_725_926_399_999_999 + x END)::TIMESTAMP FROM long_sequence(5_000)";
    }

    // Writes a fuzz flush's rows in the given order: -1 - i is view row i, of the kind viewRowKinds[i], any other value
    // the index of the plain table that takes the next row. A client-timestamped view row has symbol b, in the frozen
    // zone from frozenLo or in the managed zone from managedLo, a view row without a timestamp symbol c. Timestamps
    // differ per flush and row.
    private static void writeFuzzRows(Sender sender, int[] order, int[] viewRowKinds, int flush, long frozenLo, long managedLo, long plainTs) {
        for (int i = 0, n = order.length; i < n; i++) {
            final int target = order[i];
            if (target < 0) {
                final int viewRow = -1 - target;
                switch (viewRowKinds[viewRow]) {
                    case VIEW_ROW_SERVER_STAMPED ->
                            sender.table("v").symbol("sym", "c").doubleColumn("price", flush).atNow();
                    case VIEW_ROW_MANAGED -> sender.table("v").symbol("sym", "b").doubleColumn("price", flush)
                            .at(managedLo + flush * 1_000L + viewRow, ChronoUnit.MICROS);
                    default -> sender.table("v").symbol("sym", "b").doubleColumn("price", flush)
                            .at(frozenLo + flush * 1_000L + viewRow, ChronoUnit.MICROS);
                }
            } else {
                sender.table("p" + target).longColumn("x", flush).at(plainTs + flush * 1_000L + i, ChronoUnit.MICROS);
            }
        }
    }

    // Writes rowCount rows of view v with the symbol: frozen-zone rows from 2024-09-10T00:00 a microsecond apart, priced
    // by their index, and a row at 12:45, past the frozen zone, as row rowCount / 2 + 1.
    private static void writeRowsAroundManagedRow(Sender sender, String sym, int rowCount) {
        final long frozenLo = parseFloorPartialTimestamp("2024-09-10T00:00");
        for (int i = 0, n = rowCount - 1; i < n; i++) {
            if (i == rowCount / 2) {
                writeViewRows(sender, sym, "12:45");
            }
            sender.table("v").symbol("sym", sym).doubleColumn("price", i).at(frozenLo + i, ChronoUnit.MICROS);
        }
    }

    // As writeViewRows(), to the view named viewName.
    private static void writeRowsToView(Sender sender, String viewName, String sym, String... times) {
        final long dayStart = parseFloorPartialTimestamp("2024-09-10");
        for (String time : times) {
            final long ts = parseFloorPartialTimestamp("2024-09-10T" + time);
            sender.table(viewName).symbol("sym", sym).doubleColumn("price", (double) (ts - dayStart) / HOUR_MICROS).at(ts, ChronoUnit.MICROS);
        }
    }

    // Writes rows of view v with the symbol at the times of 2024-09-10, such as "07:00". A row's price is its time in
    // hours: 7.0 at 07:00.
    private static void writeViewRows(Sender sender, String sym, String... times) {
        writeRowsToView(sender, "v", sym, times);
    }

    // A failure that a validator on the view's writer throws at the commit of user rows, and the text it carries. Unless
    // it is a clean refusal, the server logs it with its stack trace: as its rendering, and the rendering of the failure
    // it carries as suppressed, if any.
    private record ForcedCommitFault(
            Supplier<RuntimeException> factory,
            String text,
            boolean isCleanRefusal,
            @Nullable String rendering,
            @Nullable String suppressedRendering
    ) {
    }

    // Counts the WAL writers of view v and of table t that threads hold: taken from their pool, which reports EV_CREATE
    // the first time it fills a slot and EV_GET afterwards, and neither back in it nor expelled from it.
    private static class HeldWalWriters implements PoolListener {
        private final AtomicInteger tableHeldCount = new AtomicInteger();
        private final AtomicInteger viewHeldCount = new AtomicInteger();

        @Override
        public void onEvent(byte factoryType, long thread, TableToken tableToken, short event, short segment, short position) {
            if (factoryType != PoolListener.SRC_WAL_WRITER || tableToken == null) {
                return;
            }
            final AtomicInteger heldCount;
            if ("v".equals(tableToken.getTableName())) {
                heldCount = viewHeldCount;
            } else if ("t".equals(tableToken.getTableName())) {
                heldCount = tableHeldCount;
            } else {
                return;
            }
            if (event == PoolListener.EV_CREATE || event == PoolListener.EV_GET) {
                heldCount.incrementAndGet();
            } else if (event == PoolListener.EV_RETURN || event == PoolListener.EV_OUT_OF_POOL_CLOSE) {
                heldCount.decrementAndGet();
            }
        }

        // Waits until threads hold exactly the counts of WAL writers of v and of t.
        void awaitHeld(int expectedViewHeldCount, int expectedTableHeldCount) {
            final long deadline = System.currentTimeMillis() + 60_000;
            while (viewHeldCount.get() != expectedViewHeldCount || tableHeldCount.get() != expectedTableHeldCount) {
                Assert.assertTrue(
                        "held WAL writers [v=" + viewHeldCount.get() + ", t=" + tableHeldCount.get() + ']',
                        System.currentTimeMillis() < deadline
                );
                Os.sleep(10);
            }
        }
    }

    // Pauses a materialized view refresh inside its query: a view whose SQL filters on test_latched_counter() calls it
    // for each row the refresh reads. Once armed, the row that brings the count of rows to the armed one blocks its
    // thread until the test releases it.
    private static class RefreshPause implements TestLatchedCounterFunctionFactory.Callback {
        private final AtomicInteger remainingRows = new AtomicInteger();
        private volatile CountDownLatch reached = new CountDownLatch(0);
        private volatile CountDownLatch released = new CountDownLatch(0);

        @Override
        public boolean onGet(Record rec, int count) {
            if (remainingRows.decrementAndGet() == 0) {
                reached.countDown();
                try {
                    released.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return true;
        }

        // Pauses the row that brings the count of rows read from now on to the given one.
        void arm(int rowCount) {
            reached = new CountDownLatch(1);
            released = new CountDownLatch(1);
            remainingRows.set(rowCount);
        }

        void awaitReached(String viewName) throws InterruptedException {
            Assert.assertTrue("the refresh did not pause in time [view=" + viewName + ']', reached.await(60, TimeUnit.SECONDS));
        }

        void release() {
            released.countDown();
        }
    }

    // Fails the next mmap of the thread that a test arms it for, once, and counts the failures.
    private static class RollbackFaultFacade extends TestFilesFacadeImpl {
        private final AtomicInteger faultCount = new AtomicInteger();
        private volatile Thread faultThread;

        @Override
        public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
            if (faultThread == Thread.currentThread()) {
                faultThread = null;
                faultCount.incrementAndGet();
                return FilesFacade.MAP_FAILED;
            }
            return super.mmap(fd, len, offset, flags, memoryTag);
        }
    }

    // Counts the WAL writers of view v that went back to their pool, and those that the pool expelled, as it does a
    // distressed writer.
    private static class ViewWriterReleases implements PoolListener {
        private final AtomicInteger expelledCount = new AtomicInteger();
        private final AtomicInteger returnedCount = new AtomicInteger();

        @Override
        public void onEvent(byte factoryType, long thread, TableToken tableToken, short event, short segment, short position) {
            if (factoryType == PoolListener.SRC_WAL_WRITER && tableToken != null && "v".equals(tableToken.getTableName())) {
                if (event == PoolListener.EV_RETURN) {
                    returnedCount.incrementAndGet();
                } else if (event == PoolListener.EV_OUT_OF_POOL_CLOSE) {
                    expelledCount.incrementAndGet();
                }
            }
        }

        // Waits until the writers that went back or were expelled number at least the count.
        void awaitReleased(int count) {
            final long deadline = System.currentTimeMillis() + 60_000;
            while (getReleasedCount() < count) {
                Assert.assertTrue("the view's writer did not go back to its pool in time", System.currentTimeMillis() < deadline);
                Os.sleep(10);
            }
        }

        int getReleasedCount() {
            return returnedCount.get() + expelledCount.get();
        }
    }
}
