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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.file.BlockFileUtils;
import io.questdb.cairo.file.BlockFileWriter;
import io.questdb.cairo.mv.ForwardingMatViewStateStore;
import io.questdb.cairo.mv.MatViewBackfillValidator;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateReader;
import io.questdb.cairo.mv.MatViewStateStore;
import io.questdb.cairo.mv.MatViewStateStoreImpl;
import io.questdb.cairo.mv.MatViewTimerJob;
import io.questdb.cairo.mv.NoOpMatViewStateStore;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.cairo.wal.seq.TransactionLogCursor;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberRuntimeState;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.TestTimestampType;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The backfill records of a materialized view with {@code REFRESH LIMIT}, the frontier anchor and the bucket end of
 * its backfills, keep a refresh from replacing an accepted backfill when the refresh boundary's anchor moves back.
 * A node keeps them in memory, for the backfills its WAL has not applied, and in the view's {@code _mv.s} state
 * file, for the applied ones. These tests cover the nodes that refresh no views and the role switches between them:
 * <ul>
 * <li>A node without live state for the view, a replica or a demoted primary, keeps the records of the backfills it
 * applies in the state file, and keeps the file's records when it applies a refresh commit or an invalidation.</li>
 * <li>A promote records the backfills that the view's WAL holds unapplied, as a restart does, but past any definition
 * event, since it records no pending definition.</li>
 * <li>A promote loads the view while the WAL apply runs: the walk of the unapplied WAL runs before the state file
 * read, and every state file write keeps the file's records, so a backfill that applies meanwhile keeps its record
 * in memory and on disk.</li>
 * <li>A failed state file write that would persist a new bucket end alone stops the backfill's apply until RESUME
 * WAL.</li>
 * <li>The WAL apply of a node without live state keeps its bucket sampler on the view definition that the view graph
 * holds: it builds the sampler at the first backfill it applies under the definition, or reuses the one the definition
 * keeps.</li>
 * </ul>
 * The engine's state store forwards to a delegate that a demote swaps for the no-op store and a promote for a store
 * that {@link CairoEngine#hydrateMatViewStateStore(MatViewStateStore)} loads, as the enterprise role switch does.
 * <p>
 * Setup: base rows at D-3 12:00, D-2 12:00 and D 12:00, D = 2024-09-13; a MANUAL DEFERRED view with SAMPLE BY 1h and
 * {@code REFRESH LIMIT 48 HOURS}; the clock at D 12:30. The own floor is {@code floor_1h(min(D 12:00, D 12:30) -
 * 48h) = D-2 12:00}, so the check accepts b at D-3 18:00: bucket end D-3 19:00, frontier anchor D-3 19:00 + 48h =
 * D-1 19:00. The new primary's clock reads D-2 12:00, behind the old one's: its anchor {@code min(D 12:00, D-2 12:00)}
 * gives the boundary D-4 12:00, and a FULL refresh would replace b's bucket from the base's first row, D-3 12:00. The
 * records keep the boundary at b's bucket end, D-3 19:00. Backfill rows carry the price 99.0.
 */
@RunWith(Parameterized.class)
public class MatViewBackfillStateFileTest extends AbstractCairoTest {
    // the view after the new primary's FULL refresh, which keeps b: the boundary stays at D-3 19:00, so the base row
    // at D-3 12:00 stays out of the view, in the frozen zone
    private static final String ROWS_WITH_BACKFILL = """
            sym\tprice\tts
            b\t99.0\t2024-09-10T18:00:00.000000Z
            a\t2.0\t2024-09-11T12:00:00.000000Z
            a\t3.0\t2024-09-13T12:00:00.000000Z
            """;
    private static final String VIEW_SQL = "SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h";
    private static ForwardingMatViewStateStore forwardingStore;
    private final TestTimestampType timestampType;

    public MatViewBackfillStateFileTest(TestTimestampType timestampType) {
        this.timestampType = timestampType;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> params() {
        return Arrays.asList(new Object[][]{
                {TestTimestampType.MICRO}, {TestTimestampType.NANO}
        });
    }

    @BeforeClass
    public static void setUpStatic() throws Exception {
        AbstractCairoTest.engineFactory = conf -> new CairoEngine(conf) {
            @Override
            protected MatViewStateStore createMatViewStateStore() {
                forwardingStore = new ForwardingMatViewStateStore(super.createMatViewStateStore());
                return forwardingStore;
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @AfterClass
    public static void tearDownStatic() {
        AbstractCairoTest.tearDownStatic();
        AbstractCairoTest.engineFactory = null;
        forwardingStore = null;
    }

    @Override
    @Before
    public void setUp() {
        super.setUp();
        // a test that failed while the node was a replica leaves the no-op store installed
        if (!(forwardingStore.getDelegate() instanceof MatViewStateStoreImpl)) {
            forwardingStore.swapDelegate(new MatViewStateStoreImpl(engine));
        }
    }

    @Test
    public void testBackfillBeforeAddColumnCommitsWhenLaterBackfillStateWriteFails() throws Exception {
        // [b1 (below frontier), NONE (ADD COLUMN), b2 (advancing frontier)] with _mv.s write failure:
        // b1 stops before the structural ADD COLUMN txn so b1 and ADD COLUMN apply cleanly, and only b2 suspends.
        final AtomicBoolean isStateWriteFailing = new AtomicBoolean();
        assertMemoryLeak(stateWriteFailingFilesFacade(isStateWriteFailing), () -> {
            createViewWithAppliedBackfill();
            insertBackfill("b1", "2024-09-10T15:00:00");
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT");
            execute("INSERT INTO price_1h (sym, price, ts) VALUES ('b2', 99.0, '2024-09-11T05:00:00')");

            isStateWriteFailing.set(true);
            drainWalQueue();
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                    sym\tprice\tts\textra
                    b1\t99.0\t2024-09-10T15:00:00.000000Z\tnull
                    b\t99.0\t2024-09-10T18:00:00.000000Z\tnull
                    """));
            assertBackfillRecords(readStateFile());

            isStateWriteFailing.set(false);
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                    sym\tprice\tts\textra
                    b1\t99.0\t2024-09-10T15:00:00.000000Z\tnull
                    b\t99.0\t2024-09-10T18:00:00.000000Z\tnull
                    b2\t99.0\t2024-09-11T05:00:00.000000Z\tnull
                    """));
            assertStateFileRecords(ts("2024-09-13T06:00:00"), ts("2024-09-11T06:00:00"));
        });
    }

    @Test
    public void testBackfillBeforeAlterAsCommitsWhenLaterBackfillStateWriteFails() throws Exception {
        // [b1 (below frontier), MAT_VIEW_DEFINITION (ALTER ... AS), b2 (advancing frontier)] with _mv.s write failure:
        // b1 stops before MAT_VIEW_DEFINITION so b1 and ALTER ... AS apply cleanly, and only b2 suspends.
        final AtomicBoolean isStateWriteFailing = new AtomicBoolean();
        assertMemoryLeak(stateWriteFailingFilesFacade(isStateWriteFailing), () -> {
            createViewWithAppliedBackfill();
            insertBackfill("b1", "2024-09-10T15:00:00");
            execute("ALTER MATERIALIZED VIEW price_1h AS (SELECT sym, max(price) AS price, ts FROM base_price SAMPLE BY 1h)");
            insertBackfill("b2", "2024-09-11T05:00:00");

            isStateWriteFailing.set(true);
            drainWalQueue();
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken()));
            TestUtils.assertEquals(
                    "SELECT sym, max(price) AS price, ts FROM base_price SAMPLE BY 1h",
                    viewState().getViewDefinition().getMatViewSql()
            );
            assertViewRows("""
                    sym\tprice\tts
                    b1\t99.0\t2024-09-10T15:00:00.000000Z
                    b\t99.0\t2024-09-10T18:00:00.000000Z
                    """);
            assertBackfillRecords(readStateFile());

            isStateWriteFailing.set(false);
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows("""
                    sym\tprice\tts
                    b1\t99.0\t2024-09-10T15:00:00.000000Z
                    b\t99.0\t2024-09-10T18:00:00.000000Z
                    b2\t99.0\t2024-09-11T05:00:00.000000Z
                    """);
            assertStateFileRecords(ts("2024-09-13T06:00:00"), ts("2024-09-11T06:00:00"));
        });
    }

    @Test
    public void testBackfillBeforeMatViewDataCommitsWhenLaterBackfillStateWriteFails() throws Exception {
        // [b1 (below frontier), MAT_VIEW_DATA (FULL refresh), b2 (advancing frontier)] with _mv.s write failure:
        // b1 stops before MAT_VIEW_DATA so b1 and the FULL refresh commit, and only b2 suspends.
        final AtomicBoolean isStateWriteFailing = new AtomicBoolean();
        assertMemoryLeak(stateWriteFailingFilesFacade(isStateWriteFailing), () -> {
            createViewWithAppliedBackfill();
            insertBackfill("b1", "2024-09-10T15:00:00");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            insertBackfill("b2", "2024-09-11T05:00:00");

            isStateWriteFailing.set(true);
            drainWalQueue();
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows("""
                    sym\tprice\tts
                    b1\t99.0\t2024-09-10T15:00:00.000000Z
                    b\t99.0\t2024-09-10T18:00:00.000000Z
                    a\t2.0\t2024-09-11T12:00:00.000000Z
                    a\t3.0\t2024-09-13T12:00:00.000000Z
                    """);
            assertBackfillRecords(readStateFile());

            isStateWriteFailing.set(false);
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows("""
                    sym\tprice\tts
                    b1\t99.0\t2024-09-10T15:00:00.000000Z
                    b\t99.0\t2024-09-10T18:00:00.000000Z
                    b2\t99.0\t2024-09-11T05:00:00.000000Z
                    a\t2.0\t2024-09-11T12:00:00.000000Z
                    a\t3.0\t2024-09-13T12:00:00.000000Z
                    """);
            assertStateFileRecords(ts("2024-09-13T06:00:00"), ts("2024-09-11T06:00:00"));
        });
    }

    @Test
    public void testBackfillBeforeReplaceRangeCommitsWhenLaterBackfillStateWriteFails() throws Exception {
        // [b1 (below frontier), DATA (REPLACE_RANGE), b2 (advancing frontier)] with _mv.s write failure:
        // b1 stops before DATA+REPLACE_RANGE so b1 and REPLACE_RANGE commit cleanly, and only b2 suspends.
        final AtomicBoolean isStateWriteFailing = new AtomicBoolean();
        assertMemoryLeak(stateWriteFailingFilesFacade(isStateWriteFailing), () -> {
            createViewWithAppliedBackfill();
            insertBackfill("b1", "2024-09-10T15:00:00");
            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-13T12:00' TO '2024-09-13T13:00'");
            drainMatViewQueue(engine);
            insertBackfill("b2", "2024-09-11T05:00:00");

            isStateWriteFailing.set(true);
            drainWalQueue();
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows("""
                    sym\tprice\tts
                    b1\t99.0\t2024-09-10T15:00:00.000000Z
                    b\t99.0\t2024-09-10T18:00:00.000000Z
                    a\t3.0\t2024-09-13T12:00:00.000000Z
                    """);
            assertBackfillRecords(readStateFile());

            isStateWriteFailing.set(false);
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows("""
                    sym\tprice\tts
                    b1\t99.0\t2024-09-10T15:00:00.000000Z
                    b\t99.0\t2024-09-10T18:00:00.000000Z
                    b2\t99.0\t2024-09-11T05:00:00.000000Z
                    a\t3.0\t2024-09-13T12:00:00.000000Z
                    """);
            assertStateFileRecords(ts("2024-09-13T06:00:00"), ts("2024-09-11T06:00:00"));
        });
    }

    @Test
    public void testBackfillBeforeSqlLimitShrinkCommitsWhenLaterBackfillStateWriteFails() throws Exception {
        // [b1 (below frontier), SQL SET REFRESH LIMIT 1 HOUR, b2 (advancing bucket end under 1h)] with _mv.s write
        // failure: b1 stops before SQL so b1 and SET REFRESH LIMIT 1 HOUR apply, b2 suspends, and RESUME WAL persists
        // the exact post-shrink frontier (b's 2024-09-12T19:00) and b2's bucket end (2024-09-11T06:00).
        final AtomicBoolean isStateWriteFailing = new AtomicBoolean();
        assertMemoryLeak(stateWriteFailingFilesFacade(isStateWriteFailing), () -> {
            createViewWithAppliedBackfill();
            insertBackfill("b1", "2024-09-10T15:00:00");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            insertBackfill("b2", "2024-09-11T05:00:00");

            isStateWriteFailing.set(true);
            drainWalQueue();
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken()));
            Assert.assertEquals(1, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
            assertViewRows("""
                    sym\tprice\tts
                    b1\t99.0\t2024-09-10T15:00:00.000000Z
                    b\t99.0\t2024-09-10T18:00:00.000000Z
                    """);
            assertBackfillRecords(readStateFile());

            isStateWriteFailing.set(false);
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows("""
                    sym\tprice\tts
                    b1\t99.0\t2024-09-10T15:00:00.000000Z
                    b\t99.0\t2024-09-10T18:00:00.000000Z
                    b2\t99.0\t2024-09-11T05:00:00.000000Z
                    """);
            assertStateFileRecords(ts("2024-09-12T19:00:00"), ts("2024-09-11T06:00:00"));
        });
    }

    @Test
    public void testBackfillBehindRefreshCommitPersistsRecordsBeforeCommit() throws Exception {
        // The view's WAL holds a FULL refresh commit, then b. The WAL apply commits a refresh's replace-range commit
        // alone, so b applies in a block that starts with b, and the apply writes b's records to the state file
        // before it commits b. A promote's walk of the unapplied WAL relies on that: a backfill it finds applied has
        // its records in the file. The writes fail here: the refresh commit applies and logs its failed state write,
        // while b's apply stops before its commit and suspends the view's WAL. Had b's block started with the refresh
        // commit, b would commit before its records reach the file. RESUME WAL applies b with its records, which a
        // restart loads.
        final AtomicBoolean isStateWriteFailing = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (isStateWriteFailing.get() && Utf8s.containsAscii(name, MatViewState.MAT_VIEW_STATE_FILE_NAME)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-11T12:00'), ('a', 3.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            insertBackfill("b", "2024-09-10T18:00:00");

            isStateWriteFailing.set(true);
            drainWalQueue();
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows("""
                    sym\tprice\tts
                    a\t2.0\t2024-09-11T12:00:00.000000Z
                    a\t3.0\t2024-09-13T12:00:00.000000Z
                    """);
            Assert.assertEquals(Long.MIN_VALUE, viewState().getPersistedBackfillFrontier());

            isStateWriteFailing.set(false);
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            assertViewRows(ROWS_WITH_BACKFILL);
            assertBackfillRecords(readStateFile());
            restartEngine((restarted, context) -> {
                final MatViewState restartedState = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName("price_1h"));
                Assert.assertNotNull(restartedState);
                Assert.assertEquals(ts("2024-09-12T19:00:00"), restartedState.getBackfillFrontier());
                Assert.assertEquals(ts("2024-09-10T19:00:00"), restartedState.getBackfillBucketEnd());
            });
        });
    }

    @Test
    public void testBucketEndOnlyPersistFailureStopsApplyUntilResumeWal() throws Exception {
        // A non-period MANUAL view with LIMIT 48h: at D 10:00 (D = 2024-09-10) q1 at D-2 08:20 applies with the
        // frontier anchor D-2 09:00 + 48h = D 09:00. The limit shrinks to 1h, and q2 at D-1 05:00 applies with the
        // anchor D-1 06:00 + 1h = D-1 07:00, below the frontier, while its bucket end D-1 06:00 is the highest. The
        // apply writes the new bucket end to the state file before it commits q2; that write fails, so the apply
        // stops and suspends the view's WAL with q2 not in the view, and the file keeps the bucket end D-2 09:00.
        // RESUME WAL applies q2 and persists D-1 06:00, which a restart loads.
        final AtomicBoolean isStateWriteFailing = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (isStateWriteFailing.get() && Utf8s.containsAscii(name, MatViewState.MAT_VIEW_STATE_FILE_NAME)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-07T12:00'), ('a', 3.0, '2024-09-10T09:59')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-10T10:00:00");
            insertBackfill("q1", "2024-09-08T08:20:00");
            drainWalQueue();
            final MatViewState state = viewState();
            Assert.assertEquals(ts("2024-09-10T09:00:00"), state.getPersistedBackfillFrontier());
            Assert.assertEquals(ts("2024-09-08T09:00:00"), state.getPersistedBackfillBucketEnd());
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();

            isStateWriteFailing.set(true);
            insertBackfill("q2", "2024-09-09T05:00:00");
            drainWalQueue();
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken()));
            final String rowsWithoutQ2 = """
                    sym\tprice\tts
                    q1\t99.0\t2024-09-08T08:20:00.000000Z
                    """;
            assertViewRows(rowsWithoutQ2);
            // the state records q2 in memory, ahead of the file
            Assert.assertEquals(ts("2024-09-09T06:00:00"), state.getBackfillBucketEnd());
            Assert.assertEquals(ts("2024-09-08T09:00:00"), state.getPersistedBackfillBucketEnd());
            assertStateFileRecords(ts("2024-09-10T09:00:00"), ts("2024-09-08T09:00:00"));
            // a second apply attempt on a suspended WAL changes nothing
            drainWalQueue();
            assertViewRows(rowsWithoutQ2);

            isStateWriteFailing.set(false);
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows("""
                    sym\tprice\tts
                    q1\t99.0\t2024-09-08T08:20:00.000000Z
                    q2\t99.0\t2024-09-09T05:00:00.000000Z
                    """);
            Assert.assertEquals(ts("2024-09-10T09:00:00"), state.getPersistedBackfillFrontier());
            Assert.assertEquals(ts("2024-09-09T06:00:00"), state.getPersistedBackfillBucketEnd());
            assertStateFileRecords(ts("2024-09-10T09:00:00"), ts("2024-09-09T06:00:00"));
            restartEngine((restarted, context) -> {
                final MatViewState restartedState = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName("price_1h"));
                Assert.assertNotNull(restartedState);
                Assert.assertEquals(ts("2024-09-10T09:00:00"), restartedState.getBackfillFrontier());
                Assert.assertEquals(ts("2024-09-09T06:00:00"), restartedState.getBackfillBucketEnd());
            });
        });
    }

    @Test
    public void testContiguousBackfillsPersistLaterFrontierBeforeFirstCommits() throws Exception {
        // [b1 (below frontier), b2 (advancing frontier)] are contiguous DATA+DEFAULT txns that commitWalInsertTransactions
        // can seal in one block. The pre-commit scan starting at b1 advances across b2 and persists b2's frontier before
        // committing either txn; when _mv.s write fails, WAL suspends before b1 or b2 commits.
        final AtomicBoolean isStateWriteFailing = new AtomicBoolean();
        assertMemoryLeak(stateWriteFailingFilesFacade(isStateWriteFailing), () -> {
            createViewWithAppliedBackfill();
            insertBackfill("b1", "2024-09-10T15:00:00");
            insertBackfill("b2", "2024-09-11T05:00:00");

            isStateWriteFailing.set(true);
            drainWalQueue();
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T18:00:00.000000Z
                    """);
            assertBackfillRecords(readStateFile());

            isStateWriteFailing.set(false);
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows("""
                    sym\tprice\tts
                    b1\t99.0\t2024-09-10T15:00:00.000000Z
                    b\t99.0\t2024-09-10T18:00:00.000000Z
                    b2\t99.0\t2024-09-11T05:00:00.000000Z
                    """);
            assertStateFileRecords(ts("2024-09-13T06:00:00"), ts("2024-09-11T06:00:00"));
        });
    }

    @Test
    public void testInvalidationAppliedWithoutStateKeepsBackfillRecords() throws Exception {
        // The primary applies b and commits an invalidation of the view, which the node applies after a demote. The
        // invalidation carries no backfill records: the node keeps the file's, and the promote loads them.
        assertMemoryLeak(() -> {
            createViewWithAcceptedBackfill();
            drainWalQueue();
            engine.getMatViewStateStore().enqueueInvalidate(viewToken(), "test invalidation");
            drainMatViewQueue(engine);
            demote();
            drainWalQueue();
            final MatViewStateReader file = readStateFile();
            Assert.assertTrue(file.isInvalid());
            TestUtils.assertEquals("test invalidation", file.getInvalidationReason());
            assertBackfillRecords(file);
            Assert.assertEquals(Numbers.LONG_NULL, file.getFrozenBoundaryFloor());

            promote();
            final MatViewState state = viewState();
            Assert.assertTrue(state.isInvalid());
            Assert.assertEquals(ts("2024-09-12T19:00:00"), state.getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-10T19:00:00"), state.getBackfillBucketEnd());
        });
    }

    @Test
    public void testLiveStateBackfillKeepsRecordsOfBackfillAppliedDuringPromote() throws Exception {
        // After the promote, c at D-4 05:00 (bucket end D-4 06:00, anchor D-2 06:00) applies: the rewrite keeps b's
        // records, which the file holds and the state lacks.
        assertMemoryLeak(() -> {
            final MatViewState state = promoteWhileBackfillApplies();
            insertBackfill("c", "2024-09-09T05:00:00");
            drainWalQueue();
            assertBackfillRecordsKept(state);
        });
    }

    @Test
    public void testLiveStateInvalidationKeepsRecordsOfBackfillAppliedDuringPromote() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewState state = promoteWhileBackfillApplies();
            engine.getMatViewStateStore().enqueueInvalidate(viewToken(), "test invalidation");
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertTrue(readStateFile().isInvalid());
            assertBackfillRecordsKept(state);
        });
    }

    @Test
    public void testLiveStateRefreshCommitKeepsRecordsOfBackfillAppliedDuringPromote() throws Exception {
        assertMemoryLeak(() -> {
            final MatViewState state = promoteWhileBackfillApplies();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(baseTableTxn(), readStateFile().getLastRefreshBaseTxn());
            assertBackfillRecordsKept(state);
        });
    }

    @Test
    public void testPromoteKeepsBackfillAppliedWithoutState() throws Exception {
        // The primary accepts b, and the node applies it after a demote: it writes b's records to the state file,
        // which the view never had, before it commits b. The promote loads them, and the new primary's FULL refresh
        // keeps b.
        assertMemoryLeak(() -> {
            createViewWithAcceptedBackfill();
            demote();
            drainWalQueue();
            final MatViewStateReader file = readStateFile();
            assertBackfillRecords(file);
            Assert.assertEquals(Numbers.LONG_NULL, file.getFrozenBoundaryFloor());
            Assert.assertEquals(0, file.getFrozenBoundaryLimitHoursOrMonths());
            Assert.assertEquals(-1, file.getLastRefreshBaseTxn());

            promote();
            final MatViewState state = viewState();
            Assert.assertEquals(ts("2024-09-12T19:00:00"), state.getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-10T19:00:00"), state.getBackfillBucketEnd());
            Assert.assertEquals(Long.MIN_VALUE, state.getAcceptedBackfillFrontier());
            refreshFullBehindOldClock();
            assertViewRows(ROWS_WITH_BACKFILL);
        });
    }

    @Test
    public void testPromoteKeepsBackfillThatAppliesWhileStoreLoads() throws Exception {
        // An IMMEDIATE view, built before the limit is set, so the view holds the base's rows. The promote's load
        // ends the view with its refresh kickstart, after the state file read; b applies there, as the WAL apply
        // runs while a promote loads. The walk of the unapplied WAL ran before the read and recorded b, so the new
        // primary's FULL refresh keeps it. Had the walk run after the read, b would be in neither record.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-11T12:00'), ('a', 3.0, '2024-09-13T12:00')");
            setClock("2024-09-13T12:30:00");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH IMMEDIATE AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            insertBackfill("b", "2024-09-10T18:00:00");
            demote();
            final AtomicBoolean isBackfillApplied = new AtomicBoolean();
            final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine) {
                @Override
                public void enqueueIncrementalRefresh(TableToken matViewToken) {
                    if (isBackfillApplied.compareAndSet(false, true)) {
                        drainWalQueue();
                    }
                    super.enqueueIncrementalRefresh(matViewToken);
                }
            };
            engine.hydrateMatViewStateStore(target);
            Assert.assertTrue(isBackfillApplied.get());
            install(target);
            final MatViewState state = viewState();
            Assert.assertEquals(ts("2024-09-12T19:00:00"), state.getAcceptedBackfillFrontier());
            Assert.assertEquals(ts("2024-09-10T19:00:00"), state.getAcceptedBackfillBucketEnd());
            assertBackfillRecords(readStateFile());
            refreshFullBehindOldClock();
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T12:00:00.000000Z
                    b\t99.0\t2024-09-10T18:00:00.000000Z
                    a\t2.0\t2024-09-11T12:00:00.000000Z
                    a\t3.0\t2024-09-13T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testPromoteSeedsBackfillBelowUnappliedDefinition() throws Exception {
        // ALTER ... AS follows b, and both wait in the view's WAL at the promote. A restart records the definition
        // as pending and stops its walk there; a promote records no pendingDefinitionSeqTxn, so its walk goes on
        // and records b, while recording pendingRefreshWalSeqTxn for the unapplied definition so FULL defers until
        // b and ALTER ... AS apply and then runs under the new SQL while keeping b.
        assertMemoryLeak(() -> {
            createViewWithAcceptedBackfill();
            final String maxSql = "SELECT sym, max(price) AS price, ts FROM base_price SAMPLE BY 1h";
            execute("ALTER MATERIALIZED VIEW price_1h AS (" + maxSql + ")");
            demote();
            promote();
            final MatViewState state = viewState();
            Assert.assertEquals(-1, state.getPendingDefinitionSeqTxn());
            Assert.assertTrue(state.getPendingRefreshWalSeqTxn() > 0);
            Assert.assertEquals(ts("2024-09-12T19:00:00"), state.getAcceptedBackfillFrontier());
            Assert.assertEquals(ts("2024-09-10T19:00:00"), state.getAcceptedBackfillBucketEnd());
            // First refreshFullBehindOldClock defers FULL until drainWalQueue() applies b and ALTER ... AS and wakes FULL.
            refreshFullBehindOldClock();
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(-1, state.getPendingRefreshWalSeqTxn());
            Assert.assertEquals(maxSql, state.getViewDefinition().getMatViewSql());
            assertViewRows(ROWS_WITH_BACKFILL);
        });
    }

    @Test
    public void testPromoteSeedsUnappliedBackfill() throws Exception {
        // The primary accepts b and the node is demoted before b applies; nothing recorded b on the node. The
        // promote records b from the view's WAL, and the new primary's FULL refresh, which runs before b applies,
        // keeps b's bucket frozen. Without the record it replaces the bucket from D-3 12:00, deleting b once b applies
        // before the refresh's commit.
        assertMemoryLeak(() -> {
            createViewWithAcceptedBackfill();
            demote();
            promote();
            final MatViewState state = viewState();
            Assert.assertEquals(ts("2024-09-12T19:00:00"), state.getAcceptedBackfillFrontier());
            Assert.assertEquals(ts("2024-09-10T19:00:00"), state.getAcceptedBackfillBucketEnd());
            Assert.assertEquals(Long.MIN_VALUE, state.getBackfillFrontier());
            Assert.assertEquals(-1, state.getPendingDefinitionSeqTxn());
            refreshFullBehindOldClock();
            assertViewRows(ROWS_WITH_BACKFILL);
        });
    }

    @Test
    public void testRefreshCommitAppliedWithoutStateKeepsBackfillRecords() throws Exception {
        // The primary applies b and a FULL refresh, whose boundary floor, D-2 12:00 under the 48h limit, the state
        // file holds. It commits another FULL refresh, which the node applies after a demote. The refresh commit
        // carries no backfill records: the node keeps the file's, and drops the floor, which describes the old
        // primary's refresh. The promote loads the records.
        assertMemoryLeak(() -> {
            createViewWithAcceptedBackfill();
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            final MatViewStateReader primaryFile = readStateFile();
            assertBackfillRecords(primaryFile);
            Assert.assertEquals(ts("2024-09-11T12:00:00"), primaryFile.getFrozenBoundaryFloor());
            Assert.assertEquals(48, primaryFile.getFrozenBoundaryLimitHoursOrMonths());
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            demote();
            drainWalQueue();
            final MatViewStateReader file = readStateFile();
            Assert.assertEquals(baseTableTxn(), file.getLastRefreshBaseTxn());
            assertBackfillRecords(file);
            Assert.assertEquals(Numbers.LONG_NULL, file.getFrozenBoundaryFloor());
            Assert.assertEquals(0, file.getFrozenBoundaryLimitHoursOrMonths());

            promote();
            Assert.assertEquals(ts("2024-09-12T19:00:00"), viewState().getBackfillFrontier());
            refreshFullBehindOldClock();
            assertViewRows(ROWS_WITH_BACKFILL);
        });
    }

    @Test
    public void testRefreshLimitExtendAddRemoveInSingleBatch() throws Exception {
        // Single-pass replay across SET REFRESH LIMIT remove (48h -> 0), add (0 -> 48h with empty REPLACE_RANGE),
        // and extend (1h -> 48h).
        assertMemoryLeak(() -> {
            // 1. Remove (48h -> 0): b1 under 48h, then SQL SET REFRESH LIMIT 0, then b2 under no limit.
            // Pre-commit scan on b1 must stop before SQL so b2 does not advance _mv.s under the stale 48h limit.
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-11T12:00'), ('a', 3.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                appendViewRow(writer, "b1", "2024-09-10T05:00:00");
                writer.commit();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOURS");
                appendViewRow(writer, "b2", "2024-09-11T05:00:00");
                writer.commit();
            }
            drainWalQueue();
            assertStateFileRecords(ts("2024-09-12T06:00:00"), ts("2024-09-10T06:00:00"));
            promote();
            Assert.assertEquals(0, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
            Assert.assertEquals(ts("2024-09-12T06:00:00"), viewState().getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-10T06:00:00"), viewState().getBackfillBucketEnd());

            // 2. Add (0 -> 48h) with empty DATA+REPLACE_RANGE (maxTs = -1) before SQL.
            execute("CREATE MATERIALIZED VIEW price_add REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            final TableToken addToken = engine.verifyTableName("price_add");
            try (WalWriter writer = engine.getWalWriter(addToken)) {
                demote();
                writer.commitWithParams(ts("2024-09-13T12:00:00"), ts("2024-09-13T13:00:00"), WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);
                execute("ALTER MATERIALIZED VIEW price_add SET REFRESH LIMIT 48 HOURS");
                appendViewRow(writer, "b", "2024-09-10T18:00:00");
                writer.commit();
            }
            drainWalQueue();
            final MatViewStateReader addFile = readStateFile(addToken);
            Assert.assertEquals(ts("2024-09-12T19:00:00"), addFile.getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-10T19:00:00"), addFile.getBackfillBucketEnd());
            promote();

            // 3. Extend (1h -> 48h): b1 under 1h, SQL SET REFRESH LIMIT 48 HOURS, b2 under 48h.
            execute("CREATE MATERIALIZED VIEW price_ext REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_ext SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            final TableToken extToken = engine.verifyTableName("price_ext");
            try (WalWriter writer = engine.getWalWriter(extToken)) {
                demote();
                appendViewRow(writer, "b1", "2024-09-10T05:00:00");
                writer.commit();
                execute("ALTER MATERIALIZED VIEW price_ext SET REFRESH LIMIT 48 HOURS");
                appendViewRow(writer, "b2", "2024-09-10T18:00:00");
                writer.commit();
            }
            drainWalQueue();
            final MatViewStateReader extFile = readStateFile(extToken);
            Assert.assertEquals(ts("2024-09-12T19:00:00"), extFile.getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-10T19:00:00"), extFile.getBackfillBucketEnd());
        });
    }

    @Test
    public void testRefreshLimitShrinkCalendarTimeZoneView() throws Exception {
        // ALIGN TO CALENDAR TIME ZONE 'Asia/Kolkata' (UTC+05:30): 09:15 UTC = 14:45 IST -> bucket [08:30, 09:30) UTC.
        // Under 1h limit, anchor is 09:30 + 1h = 10:30 UTC (not 09:30 + 1 month = 2024-10-10T09:30 UTC).
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T08:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" +
                    "SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE 'Asia/Kolkata'" +
                    ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 MONTH");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-10T11:30' TO '2024-09-10T12:30'");
            drainMatViewQueue(engine);
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                appendViewRow(writer, "b", "2024-09-10T09:15:00");
                writer.commit();
            }
            drainWalQueue();

            assertStateFileRecords(ts("2024-09-10T10:30:00"), ts("2024-09-10T09:30:00"));
            promote();
            Assert.assertEquals(ts("2024-09-10T10:30:00"), viewState().getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-10T09:30:00"), viewState().getBackfillBucketEnd());

            execute("INSERT INTO base_price VALUES ('live', 5.0, '2024-09-10T12:15:00')");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T09:15:00.000000Z
                    a\t2.0\t2024-09-10T11:30:00.000000Z
                    live\t5.0\t2024-09-10T11:30:00.000000Z
                    """);
        });
    }

    @Test
    public void testRefreshLimitShrinkInLiveStateModePreservesHigherPreShrinkAnchor() throws Exception {
        // Live-state mode (MatViewStateStoreImpl active) with 48 HOURS -> 1 HOUR shrink in one WAL apply pass:
        // b1 at 2024-09-10T05:00 (bucketEnd 06:00, anchor under 48h = 2024-09-12T06:00), SQL SET REFRESH LIMIT 1 HOUR,
        // b2 at 2024-09-11T05:00 (bucketEnd 06:00, anchor under 1h = 2024-09-11T07:00 < b1's anchor).
        // Frontier must stay at b1's 2024-09-12T06:00 (not b2 + 48h = 2024-09-13T06:00) while bucketEnd advances to b2.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-11T12:00'), ('a', 3.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            insertBackfill("b1", "2024-09-10T05:00:00");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            insertBackfill("b2", "2024-09-11T05:00:00");
            drainWalQueue();

            final MatViewState state = viewState();
            Assert.assertEquals(ts("2024-09-12T06:00:00"), state.getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-11T06:00:00"), state.getBackfillBucketEnd());
            assertStateFileRecords(ts("2024-09-12T06:00:00"), ts("2024-09-11T06:00:00"));

            restartEngine((restarted, context) -> {
                final MatViewState restartedState = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName("price_1h"));
                Assert.assertNotNull(restartedState);
                Assert.assertEquals(ts("2024-09-12T06:00:00"), restartedState.getBackfillFrontier());
                Assert.assertEquals(ts("2024-09-11T06:00:00"), restartedState.getBackfillBucketEnd());
            });
        });
    }

    @Test
    public void testRefreshLimitShrinkInSingleBatchWithPreShrinkBackfills() throws Exception {
        // Existing _mv.s plus multi-txn contiguous backfill runs before and after SQL SET REFRESH LIMIT 1 HOUR:
        // [b1, b2, SQL SET REFRESH LIMIT 1 HOUR, b3, b4] replayed in one pass on a demoted node.
        // Pre-shrink b1/b2 apply under 1 MONTH; post-shrink b3/b4 apply under 1 HOUR (frontier = 2024-09-10T11:00,
        // not 2024-10-10T10:00).
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-01T12:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 MONTH");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            // Seed existing _mv.s before the single-pass replay.
            insertBackfill("b0", "2024-08-01T05:00:00");
            drainWalQueue();
            assertStateFileRecords(ts("2024-09-01T06:00:00"), ts("2024-08-01T06:00:00"));

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                appendViewRow(writer, "b1", "2024-08-05T05:00:00");
                writer.commit();
                appendViewRow(writer, "b2", "2024-08-06T05:00:00");
                writer.commit();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                appendViewRow(writer, "b3", "2024-09-10T08:30:00");
                writer.commit();
                appendViewRow(writer, "b4", "2024-09-10T09:30:00");
                writer.commit();
            }
            drainWalQueue();

            assertStateFileRecords(ts("2024-09-10T11:00:00"), ts("2024-09-10T10:00:00"));
            promote();
            Assert.assertEquals(ts("2024-09-10T11:00:00"), viewState().getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-10T10:00:00"), viewState().getBackfillBucketEnd());

            execute("INSERT INTO base_price VALUES ('live', 5.0, '2024-09-10T12:15:00')");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();
            assertViewRows("""
                    sym\tprice\tts
                    b0\t99.0\t2024-08-01T05:00:00.000000Z
                    b1\t99.0\t2024-08-05T05:00:00.000000Z
                    b2\t99.0\t2024-08-06T05:00:00.000000Z
                    b3\t99.0\t2024-09-10T08:30:00.000000Z
                    b4\t99.0\t2024-09-10T09:30:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    live\t5.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testRefreshLimitShrinkInSingleBatchWithReplaceRange() throws Exception {
        // Replaying [DATA (REPLACE_RANGE), SQL SET REFRESH LIMIT 1 HOUR, DATA (DEFAULT) backfill at 09:30] in one
        // ApplyWal2TableJob pass on a view that started with REFRESH LIMIT 1 MONTH (no prior _mv.s) must persist the
        // post-shrink frontier (10:00 + 1h = 11:00, not 10:00 + 1 month = 2024-10-10T10:00). After promote and
        // restart, INCREMENTAL and FULL refreshes materialize live base rows while keeping the frozen backfill intact.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T08:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 MONTH");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-10T12:00' TO '2024-09-10T13:00'");
            drainMatViewQueue(engine);
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                appendViewRow(writer, "b", "2024-09-10T09:30:00");
                writer.commit();
            }
            drainWalQueue();

            assertStateFileRecords(ts("2024-09-10T11:00:00"), ts("2024-09-10T10:00:00"));
            promote();
            Assert.assertEquals(ts("2024-09-10T11:00:00"), viewState().getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-10T10:00:00"), viewState().getBackfillBucketEnd());

            execute("INSERT INTO base_price VALUES ('live', 5.0, '2024-09-10T12:15:00')");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();
            final String expectedRows = """
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T09:30:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    live\t5.0\t2024-09-10T12:00:00.000000Z
                    """;
            assertViewRows(expectedRows);

            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            assertViewRows(expectedRows);

            restartEngine((restarted, context) -> {
                final MatViewState restartedState = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName("price_1h"));
                Assert.assertNotNull(restartedState);
                Assert.assertEquals(ts("2024-09-10T11:00:00"), restartedState.getBackfillFrontier());
                Assert.assertEquals(ts("2024-09-10T10:00:00"), restartedState.getBackfillBucketEnd());
            });
        });
    }

    @Test
    public void testReplaceRangeBeforeBackfillCommitsWhenStateWriteFails() throws Exception {
        // [DATA (REPLACE_RANGE), DATA (DEFAULT, b)] with _mv.s write failure: DATA+REPLACE_RANGE skips the pre-commit
        // backfill persist and commits cleanly (matching MAT_VIEW_DATA), while b suspends before commit. RESUME WAL
        // applies b and persists its records.
        final AtomicBoolean isStateWriteFailing = new AtomicBoolean();
        assertMemoryLeak(stateWriteFailingFilesFacade(isStateWriteFailing), () -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-11T12:00'), ('a', 3.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");
            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-13T12:00' TO '2024-09-13T13:00'");
            drainMatViewQueue(engine);
            insertBackfill("b", "2024-09-10T18:00:00");

            isStateWriteFailing.set(true);
            drainWalQueue();
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows("""
                    sym\tprice\tts
                    a\t3.0\t2024-09-13T12:00:00.000000Z
                    """);
            Assert.assertEquals(Long.MIN_VALUE, viewState().getPersistedBackfillFrontier());

            isStateWriteFailing.set(false);
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T18:00:00.000000Z
                    a\t3.0\t2024-09-13T12:00:00.000000Z
                    """);
            assertBackfillRecords(readStateFile());
        });
    }

    @Test
    public void testSkippedBackfillByCoveringReplaceRangeReconstructsFrontier() throws Exception {
        // Single-pass replay of [DATA (REPLACE_RANGE [t0,t1)), DATA (DEFAULT, b in [t0,t1)), covering DATA (REPLACE_RANGE [t0,t1))]:
        // trySkipWalTransactions skips the first two txns together into post-commit reconstructBackfillFrontier without
        // tripping assert isDataType, the view holds only the covering range's row, and _mv.s records b's frontier.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 3.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            final long t0 = ts("2024-09-10T18:00:00");
            final long t1 = ts("2024-09-10T19:00:00");
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                appendViewRow(writer, "r1", "2024-09-10T18:10:00");
                writer.commitWithParams(t0, t1, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);
                appendViewRow(writer, "b", "2024-09-10T18:20:00");
                writer.commit();
                appendViewRow(writer, "r2", "2024-09-10T18:30:00");
                writer.commitWithParams(t0, t1, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);
            }

            final long physicalRowsBefore = engine.getMetrics().tableWriterMetrics().getPhysicallyWrittenRows();
            drainWalQueue();
            Assert.assertEquals(1, engine.getMetrics().tableWriterMetrics().getPhysicallyWrittenRows() - physicalRowsBefore);
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows("""
                    sym\tprice\tts
                    r2\t99.0\t2024-09-10T18:30:00.000000Z
                    """);
            assertBackfillRecords(readStateFile());
        });
    }

    @Test
    public void testSkippedBackfillAcrossAddColumnAndTruncateReconstructsFrontier() throws Exception {
        // Single-pass replay of [DATA (DEFAULT, b), NONE (ADD COLUMN), TRUNCATE]:
        // trySkipWalTransactions skips b across the structural ADD COLUMN up to the barrier without tripping
        // assert isDataType, the view ends empty with the new column, and _mv.s records b's frontier.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 3.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            insertBackfill("b", "2024-09-10T18:20:00");
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT");
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                writer.truncateSoft();
            }

            final long physicalRowsBefore = engine.getMetrics().tableWriterMetrics().getPhysicallyWrittenRows();
            drainWalQueue();
            Assert.assertEquals(0, engine.getMetrics().tableWriterMetrics().getPhysicallyWrittenRows() - physicalRowsBefore);
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns("""
                    sym\tprice\tts\textra
                    """);
            assertBackfillRecords(readStateFile());
        });
    }

    @Test
    public void testStatelessApplyBuildsBucketSamplerOnce() throws Exception {
        // The node is demoted before b applies, so the first bucket sampler of the view's definition comes from an
        // apply without live state: b's apply builds it and keeps it on the definition that the view graph holds, and
        // b1's apply reuses it. b at D-3 18:00: bucket end D-3 19:00, frontier anchor D-1 19:00; b1 at D-2 05:00:
        // bucket end D-2 06:00, anchor D 06:00. The SQL gate refuses a write into a view without state, so b1 comes
        // through a WAL writer that the node opened as a primary. The promote loads b1's records.
        assertMemoryLeak(() -> {
            createViewWithAcceptedBackfill();
            try (
                    ApplyWal2TableJob job = new ApplyWal2TableJob(engine, 0);
                    WalWriter writer = engine.getWalWriter(viewToken())
            ) {
                demote();
                final MatViewDefinition definition = engine.getDependentViewGraph().getViewDefinition(viewToken());
                Assert.assertNotNull(definition);
                Assert.assertNull(definition.getWalApplyBucketSampler());
                drainWalQueue(job);
                Assert.assertSame(definition, engine.getDependentViewGraph().getViewDefinition(viewToken()));
                final TimestampSampler sampler = definition.getWalApplyBucketSampler();
                Assert.assertNotNull(sampler);
                assertBackfillRecords(readStateFile());
                appendViewRow(writer, "b1", "2024-09-11T05:00:00");
                writer.commit();
                drainWalQueue(job);
                Assert.assertSame(definition, engine.getDependentViewGraph().getViewDefinition(viewToken()));
                Assert.assertSame(sampler, definition.getWalApplyBucketSampler());
                assertStateFileRecords(ts("2024-09-13T06:00:00"), ts("2024-09-11T06:00:00"));
            }
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T18:00:00.000000Z
                    b1\t99.0\t2024-09-11T05:00:00.000000Z
                    """);
            promote();
            Assert.assertEquals(ts("2024-09-13T06:00:00"), viewState().getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-11T06:00:00"), viewState().getBackfillBucketEnd());
        });
    }

    @Test
    public void testStatelessApplyReusesBucketSampler() throws Exception {
        // The WAL apply keeps the bucket sampler on the view definition, which the view graph of a demoted primary
        // still holds: the applies without live state reuse the sampler that b0's apply built on the primary, and write
        // the records of their backfills to the state file. b1 at D-2 05:00: bucket end D-2 06:00, frontier anchor D
        // 06:00; b2 at D-2 06:30: bucket end D-2 07:00, anchor D 07:00. The SQL gate refuses a write into a view
        // without state, so b1 and b2 come through a WAL writer that the node opened as a primary. The promote loads
        // b2's records.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-11T12:00'), ('a', 3.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");
            try (ApplyWal2TableJob job = new ApplyWal2TableJob(engine, 0)) {
                insertBackfill("b0", "2024-09-10T18:00:00");
                drainWalQueue(job);
                final MatViewDefinition definition = viewState().getViewDefinition();
                Assert.assertSame(definition, engine.getDependentViewGraph().getViewDefinition(viewToken()));
                final TimestampSampler sampler = definition.getWalApplyBucketSampler();
                Assert.assertNotNull(sampler);
                assertStateFileRecords(ts("2024-09-12T19:00:00"), ts("2024-09-10T19:00:00"));
                try (WalWriter writer = engine.getWalWriter(viewToken())) {
                    demote();
                    appendViewRow(writer, "b1", "2024-09-11T05:00:00");
                    writer.commit();
                    drainWalQueue(job);
                    Assert.assertSame(sampler, definition.getWalApplyBucketSampler());
                    assertStateFileRecords(ts("2024-09-13T06:00:00"), ts("2024-09-11T06:00:00"));
                    appendViewRow(writer, "b2", "2024-09-11T06:30:00");
                    writer.commit();
                    drainWalQueue(job);
                    Assert.assertSame(sampler, definition.getWalApplyBucketSampler());
                    assertStateFileRecords(ts("2024-09-13T07:00:00"), ts("2024-09-11T07:00:00"));
                }
            }
            assertViewRows("""
                    sym\tprice\tts
                    b0\t99.0\t2024-09-10T18:00:00.000000Z
                    b1\t99.0\t2024-09-11T05:00:00.000000Z
                    b2\t99.0\t2024-09-11T06:30:00.000000Z
                    """);
            promote();
            Assert.assertEquals(ts("2024-09-13T07:00:00"), viewState().getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-11T07:00:00"), viewState().getBackfillBucketEnd());
        });
    }

    @Test
    public void testBootShrink48hTo1hBelowMatViewDefinitionDoesNotInflateFrontier() throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                writer.appendMatViewDefinition("base_price", VIEW_SQL, false, MatViewState.BASE_TABLE_ID_UNKNOWN, 0);
                appendViewRow(writer, "b", "2024-09-13T10:30:00");
                writer.commit();
            }

            restartEngine((restarted, context) -> {
                final TableToken token = restarted.verifyTableName("price_1h");
                final MatViewState state = restarted.getMatViewStateStore().getViewState(token);
                Assert.assertNotNull(state);
                Assert.assertEquals(Long.MIN_VALUE, state.getAcceptedBackfillFrontier());
                Assert.assertEquals(Long.MIN_VALUE, state.getAcceptedBackfillBucketEnd());
            });
        });
    }

    @Test
    public void testBootZeroToNonZeroFullRefreshPreservesBackfill() throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                appendViewRow(writer, "b", "2024-09-10T10:20:00");
                writer.commit();
            }

            restartEngine((restarted, context) -> {
                restarted.execute("REFRESH MATERIALIZED VIEW price_1h FULL", context);
                drainMatViewQueue(restarted);
                drainWalQueue(restarted);
                drainMatViewQueue(restarted);
                drainWalQueue(restarted);
                assertQuery("price_1h ORDER BY ts, sym").withEngine(restarted).withContext(context)
                        .timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                                sym\tprice\tts
                                b\t99.0\t2024-09-10T10:20:00.000000Z
                                a\t2.0\t2024-09-10T12:00:00.000000Z
                                """));
            });
        });
    }

    @Test
    public void testPromoteExtend1hTo48hDoesNotUnderSeedFrontier() throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-11T12:00'), ('a', 3.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
                appendViewRow(writer, "b", "2024-09-10T18:00:00");
                writer.commit();
            }

            promote();
            Assert.assertEquals(Long.MIN_VALUE, viewState().getAcceptedBackfillFrontier());
            Assert.assertEquals(Long.MIN_VALUE, viewState().getAcceptedBackfillBucketEnd());
            setClock("2024-09-11T12:00:00");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();
            drainMatViewQueue(engine);
            drainWalQueue();
            assertViewRows(ROWS_WITH_BACKFILL);
            Assert.assertEquals(ts("2024-09-12T19:00:00"), viewState().getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-10T19:00:00"), viewState().getBackfillBucketEnd());
        });
    }

    @Test
    public void testDemoteMidApplySwapBetweenReconstructAndPersistPreservesFrontier() throws Exception {
        // Demote (real -> NoOp) between pre-commit reconstructBackfillFrontier and
        // persistMatViewBackfillFrontier. Failing the WAL data column open aborts commitWalInsertTransactions
        // before the post-commit reconstruct, proving the pre-commit persist wrote _mv.s using statelessBackfill*.
        final AtomicBoolean failPriceOpen = new AtomicBoolean();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (failPriceOpen.get() && Utf8s.endsWithAscii(name, Files.SEPARATOR + "price.d")) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createViewWithAcceptedBackfill();
            final MatViewStateStore realDelegate = forwardingStore.getDelegate();
            final AtomicBoolean demotedOnReconstruct = new AtomicBoolean();
            forwardingStore.swapDelegate(new ForwardingMatViewStateStore(realDelegate) {
                @Override
                public MatViewState getViewState(TableToken matViewToken) {
                    final MatViewState state = super.getViewState(matViewToken);
                    if (matViewToken.equals(viewToken()) && demotedOnReconstruct.compareAndSet(false, true)) {
                        Misc.free(forwardingStore.swapDelegate(NoOpMatViewStateStore.INSTANCE));
                    }
                    return state;
                }
            });
            failPriceOpen.set(true);
            drainWalQueue();
            failPriceOpen.set(false);
            Assert.assertTrue("hook must fire inside reconstructBackfillFrontier", demotedOnReconstruct.get());
            assertStateFileRecords(ts("2024-09-12T19:00:00"), ts("2024-09-10T19:00:00"));
        });
    }

    @Test
    public void testPromoteMidApplySwapBetweenReconstructAndPersistPreservesFrontier() throws Exception {
        // Promote (NoOp -> real) between pre-commit reconstructBackfillFrontier and
        // persistMatViewBackfillFrontier. Failing the WAL data column open aborts commitWalInsertTransactions
        // before the post-commit reconstruct, proving the pre-commit persist itself wrote _mv.s and updated state.
        final AtomicBoolean failPriceOpen = new AtomicBoolean();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (failPriceOpen.get() && Utf8s.endsWithAscii(name, Files.SEPARATOR + "price.d")) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createViewWithAcceptedBackfill();
            demote();
            final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target);
            Assert.assertEquals(Long.MIN_VALUE, target.getViewState(viewToken()).getBackfillFrontier());
            final AtomicBoolean swappedOnReconstruct = new AtomicBoolean();
            install(new NoOpMatViewStateStore() {
                @Override
                public MatViewState getViewState(TableToken matViewToken) {
                    if (matViewToken.equals(viewToken()) && swappedOnReconstruct.compareAndSet(false, true)) {
                        forwardingStore.swapDelegate(target);
                    }
                    return null;
                }
            });
            failPriceOpen.set(true);
            drainWalQueue();
            failPriceOpen.set(false);
            Assert.assertTrue("hook must fire inside reconstructBackfillFrontier", swappedOnReconstruct.get());
            assertStateFileRecords(ts("2024-09-12T19:00:00"), ts("2024-09-10T19:00:00"));
            Assert.assertEquals(ts("2024-09-12T19:00:00"), viewState().getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-10T19:00:00"), viewState().getBackfillBucketEnd());
        });
    }

    @Test
    public void testPromoteMidApplySwapBetweenSqlAndDataShrinkReconstructsUnderNewLimit() throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                appendViewRow(writer, "b", "2024-09-13T10:30:00");
                writer.commit();
            }

            final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target);
            // Target's MatViewState holds stale 48 HOURS definition. Install it right after SQL updates
            // dependentViewGraph to 1 HOUR (during NoOp's updateViewDefinition), before DATA runs
            // reconstructBackfillFrontier.
            final AtomicBoolean swappedAfterSql = new AtomicBoolean();
            install(new NoOpMatViewStateStore() {
                @Override
                public void updateViewDefinition(TableToken matViewToken, MatViewDefinition newDefinition) {
                    if (matViewToken.equals(viewToken()) && swappedAfterSql.compareAndSet(false, true)) {
                        forwardingStore.swapDelegate(target);
                    }
                }
            });
            drainWalQueue();
            Assert.assertTrue("hook must fire after SQL updates dependentViewGraph", swappedAfterSql.get());
            // Under 1 HOUR limit, bucket end 11:00 -> frontier anchor 12:00 (NOT 48h -> 09-15T11:00).
            assertStateFileRecords(ts("2024-09-13T12:00:00"), ts("2024-09-13T11:00:00"));
        });
    }

    @Test
    public void testPromoteMidApplySwapBetweenSqlAndDataZeroToNonZeroPersistsFrontier() throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                appendViewRow(writer, "b", "2024-09-10T10:20:00");
                writer.commit();
            }

            final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target);
            // Target's MatViewState holds stale limit 0. Install it right after SQL updates
            // dependentViewGraph to 1 HOUR, before DATA runs reconstructBackfillFrontier.
            final AtomicBoolean swappedAfterSql = new AtomicBoolean();
            install(new NoOpMatViewStateStore() {
                @Override
                public void updateViewDefinition(TableToken matViewToken, MatViewDefinition newDefinition) {
                    if (matViewToken.equals(viewToken()) && swappedAfterSql.compareAndSet(false, true)) {
                        forwardingStore.swapDelegate(target);
                    }
                }
            });
            drainWalQueue();
            Assert.assertTrue("hook must fire after SQL updates dependentViewGraph", swappedAfterSql.get());
            // Under 1 HOUR limit, bucket end 11:00 -> frontier anchor 12:00 (NOT dropped due to stale limit 0).
            assertStateFileRecords(ts("2024-09-10T12:00:00"), ts("2024-09-10T11:00:00"));
        });
    }

    @Test
    public void testPromoteMonthToHourShrinkDoesNotInflateFrontier() throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-08-10T12:00'), ('a', 2.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 MONTH");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                appendViewRow(writer, "b", "2024-09-13T10:30:00");
                writer.commit();
            }

            promote();
            Assert.assertEquals(Long.MIN_VALUE, viewState().getAcceptedBackfillFrontier());
            Assert.assertEquals(Long.MIN_VALUE, viewState().getAcceptedBackfillBucketEnd());
            drainWalQueue();
            execute("INSERT INTO base_price VALUES ('live', 5.0, '2024-09-13T12:15:00')");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-13T10:30:00.000000Z
                    a\t2.0\t2024-09-13T12:00:00.000000Z
                    live\t5.0\t2024-09-13T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testPromotePeriodViewZeroToNonZeroPreservesBackfill() throws Exception {
        assertMemoryLeak(() -> {
            setClock("2024-09-10T10:00:00");
            createBase("('a', 0.5, '2024-09-10T09:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED PERIOD (LENGTH 1h) AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();

            execute("INSERT INTO base_price VALUES ('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T11:00'), ('a', 3.0, '2024-09-10T12:00')");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                appendViewRow(writer, "b", "2024-09-10T10:20:00");
                writer.commit();
            }

            promote();
            // Enqueue period-timer range refresh (rangeFrom = LONG_NULL) before WAL drains.
            engine.getMatViewStateStore().enqueueRangeRefresh(viewToken(), Numbers.LONG_NULL, ts("2024-09-10T12:00:00"));
            drainMatViewQueue(engine);
            drainWalQueue();
            drainMatViewQueue(engine);
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    a\t0.5\t2024-09-10T09:00:00.000000Z
                    b\t99.0\t2024-09-10T10:20:00.000000Z
                    a\t2.0\t2024-09-10T11:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testPromotePreSqlBackfillSeededWhilePostSqlNotSeeded() throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                // Pre-SQL backfill under 48 HOURS: bucket end 09-10T16:00 -> frontier 09-12T16:00.
                appendViewRow(writer, "b1", "2024-09-10T15:00:00");
                writer.commit();
                // Shrink limit to 1 HOUR, then post-SQL backfill at 09-13T10:30 (bucket end 11:00 -> frontier 12:00 under 1h).
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                appendViewRow(writer, "b2", "2024-09-13T10:30:00");
                writer.commit();
            }

            promote();
            // Only b1 is seeded under 48 HOURS; b2 must NOT inflate acceptedBackfillFrontier to 09-15T11:00.
            Assert.assertEquals(ts("2024-09-12T16:00:00"), viewState().getAcceptedBackfillFrontier());
            Assert.assertEquals(ts("2024-09-10T16:00:00"), viewState().getAcceptedBackfillBucketEnd());
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();
            drainMatViewQueue(engine);
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    b1\t99.0\t2024-09-10T15:00:00.000000Z
                    b2\t99.0\t2024-09-13T10:30:00.000000Z
                    a\t2.0\t2024-09-13T12:00:00.000000Z
                    """);
            Assert.assertEquals(ts("2024-09-13T12:00:00"), viewState().getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-13T11:00:00"), viewState().getBackfillBucketEnd());
        });
    }

    @Test
    public void testPromoteShrink48hTo1hDoesNotInflateFrontierAndSkipsNoLiveRows() throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                appendViewRow(writer, "b", "2024-09-13T10:30:00");
                writer.commit();
            }

            promote();
            Assert.assertEquals(Long.MIN_VALUE, viewState().getAcceptedBackfillFrontier());
            Assert.assertEquals(Long.MIN_VALUE, viewState().getAcceptedBackfillBucketEnd());
            drainWalQueue();
            execute("INSERT INTO base_price VALUES ('live', 5.0, '2024-09-13T12:15:00')");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-13T10:30:00.000000Z
                    a\t2.0\t2024-09-13T12:00:00.000000Z
                    live\t5.0\t2024-09-13T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testPromoteShrink48hTo1hPreDrainFullRefreshPreservesBackfill() throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                appendViewRow(writer, "b", "2024-09-13T10:30:00");
                writer.commit();
            }

            promote();
            Assert.assertEquals(Long.MIN_VALUE, viewState().getAcceptedBackfillFrontier());
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();
            drainMatViewQueue(engine);
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-13T10:30:00.000000Z
                    a\t2.0\t2024-09-13T12:00:00.000000Z
                    """);
            Assert.assertEquals(ts("2024-09-13T12:00:00"), viewState().getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-13T11:00:00"), viewState().getBackfillBucketEnd());
        });
    }

    @Test
    public void testPromoteZeroToNonZeroImmediateKickstartPreservesBackfill() throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH IMMEDIATE DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                appendViewRow(writer, "b", "2024-09-10T10:20:00");
                writer.commit();
            }

            promote();
            drainMatViewQueue(engine);
            drainWalQueue();
            drainMatViewQueue(engine);
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T10:20:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testFiberModeDefersAndReconcilesPendingRefreshWal() throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH IMMEDIATE DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                appendViewRow(writer, "b", "2024-09-10T10:20:00");
                writer.commit();
            }

            promote();
            final long pending = viewState().getPendingRefreshWalSeqTxn();
            Assert.assertTrue(pending > 0);
            runRefreshOnFiber();
            Assert.assertTrue(viewState().hasDeferredRefreshWalForTesting());
            Assert.assertEquals(pending, viewState().getPendingRefreshWalSeqTxn());

            drainWalQueue();
            runRefreshOnFiber();
            drainWalQueue();
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(0, engine.getMetrics().healthMetrics().unhandledErrorsCount());
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T10:20:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testPromoteMidApplySwapBeforeMatViewDataCarriesFrontier() throws Exception {
        // Promote swap landing between post-commit reconstructBackfillFrontier and carriedBackfillFrontier
        // inside the MAT_VIEW_DATA branch must advance state and write the reconstructed frontier to _mv.s.
        assertMemoryLeak(() -> {
            createViewWithAcceptedBackfill();
            // Queue a MAT_VIEW_DATA commit (via FULL refresh) right after the unapplied backfill so both land in one apply run.
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            demote();
            final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target);
            // Count getViewState calls during apply: #1 pre-commit reconstruct, #2 pre-commit persist,
            // #3 post-commit reconstruct (for DATA(b)) or MAT_VIEW_DATA -> swap on call #3!
            final AtomicInteger calls = new AtomicInteger();
            install(new NoOpMatViewStateStore() {
                @Override
                public MatViewState getViewState(TableToken matViewToken) {
                    if (matViewToken.equals(viewToken()) && calls.incrementAndGet() == 3) {
                        forwardingStore.swapDelegate(target);
                    }
                    return null;
                }
            });
            drainWalQueue();
            Assert.assertTrue("hook must fire inside post-commit reconstruct", calls.get() >= 3);
            assertStateFileRecords(ts("2024-09-12T19:00:00"), ts("2024-09-10T19:00:00"));
            Assert.assertEquals(ts("2024-09-12T19:00:00"), viewState().getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-10T19:00:00"), viewState().getBackfillBucketEnd());
        });
    }

    @Test
    public void testPromoteMidBatchFailureAfterSqlAndDataWakesRefreshes() throws Exception {
        // Under isWalApplySuspendedWriteDenied == false, a batch containing [SQL(0 -> 1h), DATA(b), failing txn]
        // commits SQL and DATA(b) before failing and suspending the view. Per-case recordMatViewWalApplied +
        // redeliverParkedMatViewWork must wake both deferred incremental and parked FULL refreshes immediately.
        node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, false);
        final AtomicBoolean failAddCol = new AtomicBoolean();
        final StringSink colFile = new StringSink();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (failAddCol.get() && colFile.length() > 0 && Utf8s.containsAscii(name, colFile)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");
            colFile.put(viewToken().getDirName()).put(Files.SEPARATOR).put(TableUtils.META_SWAP_FILE_NAME);

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                appendViewRow(writer, "b", "2024-09-10T10:20:00");
                writer.commit();
                // Subsequent failing SQL transaction in the same batch.
                execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN bad_col INT");
            }

            promote();
            // Queue both incremental and FULL refreshes before WAL drains: both wait on pendingRefreshWalSeqTxn.
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            Assert.assertTrue(viewState().hasDeferredRefreshWalForTesting());
            Assert.assertTrue(viewState().getPendingRefreshWalSeqTxn() > 0);

            failAddCol.set(true);
            drainWalQueue();
            failAddCol.set(false);
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken()));
            // Deferred refresh and parked FULL must have been woken when DATA(b) committed.
            Assert.assertFalse(viewState().hasDeferredRefreshWalForTesting());
            drainMatViewQueue(engine);
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(1, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
            Assert.assertEquals(ts("2024-09-10T12:00:00"), viewState().getBackfillFrontier());

            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            assertQuery("SELECT sym, price, ts FROM price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T10:20:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """));
        });
    }

    @Test
    public void testPromoteMidBatchFailureAfterSqlTruncateAndInvalidateWakesRefreshes() throws Exception {
        // Verify case SQL, case TRUNCATE, and case MAT_VIEW_INVALIDATE each call recordMatViewWalApplied +
        // redeliverParkedMatViewWork immediately when crossing pendingRefreshWalSeqTxn before a later txn fails.
        node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, false);
        final AtomicBoolean failAddCol = new AtomicBoolean();
        final StringSink colFile = new StringSink();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (failAddCol.get() && colFile.length() > 0 && Utf8s.containsAscii(name, colFile)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");
            colFile.put(viewToken().getDirName()).put(Files.SEPARATOR).put(TableUtils.META_SWAP_FILE_NAME);

            // Case 1: barrier crossed on case SQL alone (before failing ADD COLUMN).
            demote();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            final long sqlTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN bad_col INT");

            promote();
            Assert.assertEquals(sqlTxn, viewState().getPendingRefreshWalSeqTxn());
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainMatViewQueue(engine);
            Assert.assertTrue(viewState().hasDeferredRefreshWalForTesting());

            failAddCol.set(true);
            drainWalQueue();
            failAddCol.set(false);
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken()));
            Assert.assertFalse(viewState().hasDeferredRefreshWalForTesting());
            drainMatViewQueue(engine);
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(1, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());

            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();

            // Case 2: barrier set manually to TRUNCATE txn, followed by failing txn in the same batch.
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                writer.truncateSoft();
            }
            final long truncateTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN bad_col2 INT");
            viewState().recordPendingRefreshWalSeqTxn(truncateTxn);
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainMatViewQueue(engine);
            Assert.assertTrue(viewState().hasDeferredRefreshWalForTesting());

            failAddCol.set(true);
            drainWalQueue();
            failAddCol.set(false);
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken()));
            Assert.assertFalse(viewState().hasDeferredRefreshWalForTesting());
            drainMatViewQueue(engine);
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());

            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();

            // Case 3: barrier set to MAT_VIEW_INVALIDATE txn, followed by failing txn in the same batch.
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                writer.resetMatViewState(0, currentMicros, false, null, Numbers.LONG_NULL, null, -1, MatViewState.BASE_TABLE_ID_UNKNOWN, null);
            }
            final long invTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN bad_col3 INT");
            viewState().recordPendingRefreshWalSeqTxn(invTxn);
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainMatViewQueue(engine);
            Assert.assertTrue(viewState().hasDeferredRefreshWalForTesting());

            failAddCol.set(true);
            drainWalQueue();
            failAddCol.set(false);
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken()));
            Assert.assertFalse(viewState().hasDeferredRefreshWalForTesting());
            drainMatViewQueue(engine);
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());

            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
        });
    }

    @Test
    public void testPromoteUnappliedSqlChainedTransitionsAndRemoveLimit() throws Exception {
        // Subcase 1: chained 0 -> 1h -> 0 (no trailing backfill): reconciles to limit 0.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            demote();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOURS");
            promote();
            Assert.assertTrue(viewState().getPendingRefreshWalSeqTxn() > 0);
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(0, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T10:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);

            // Subcase 2: chained 48h -> 0 -> 1h + DATA(b).
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");
            execute("INSERT INTO base_price VALUES ('a', 3.0, '2024-09-13T12:00')");
            drainWalQueue();

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOURS");
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                appendViewRow(writer, "b", "2024-09-13T10:30:00");
                writer.commit();
            }
            promote();
            Assert.assertEquals(Long.MIN_VALUE, viewState().getAcceptedBackfillFrontier());
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(1, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
            Assert.assertEquals(ts("2024-09-13T12:00:00"), viewState().getBackfillFrontier());
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T10:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    b\t99.0\t2024-09-13T10:30:00.000000Z
                    a\t3.0\t2024-09-13T12:00:00.000000Z
                    """);

            // Subcase 3: remove limit 1h -> 0h -> FULL refreshes all rows including frozen range.
            demote();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOURS");
            promote();
            Assert.assertTrue(viewState().getPendingRefreshWalSeqTxn() > 0);
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(0, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T10:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    a\t3.0\t2024-09-13T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testPromoteUncommittedWalLagDoesNotPrematurelyAdvanceWalAppliedSeqTxn() throws Exception {
        // When a DATA commit is buffered into TableWriter WAL LAG (writer.getAppliedSeqTxn() > writer.getSeqTxn()),
        // ApplyWal2TableJob must pass writer.getSeqTxn() to recordMatViewWalApplied so walAppliedSeqTxn never
        // advances past uncommitted LAG that could be discarded on a subsequent failure in the same batch.
        node1.setProperty(PropertyKey.CAIRO_WAL_MAX_LAG_TXN_COUNT, 10);
        node1.setProperty(PropertyKey.CAIRO_WAL_MAX_LAG_SIZE, 1024 * 1024);
        node1.setProperty(PropertyKey.CAIRO_O3_MAX_LAG, 600_000L);
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");
            // Seed an applied row at 10:30 so a subsequent backfill at 10:20 is out-of-order and enters WAL LAG.
            insertBackfill("b0", "2024-09-10T10:30:00");
            drainWalQueue();

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 2 HOURS");
                appendViewRow(writer, "b1", "2024-09-10T10:20:00");
                writer.commit();
            }
            final long lagDataSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken());

            promote();
            Assert.assertEquals(lagDataSeqTxn, viewState().getPendingRefreshWalSeqTxn());
            // Apply WAL: SQL commits (lagDataSeqTxn - 1), then O3 DATA(b1) enters WAL LAG without committing _txn.
            drainWalQueue();
            final long committedSeqTxn = engine.readMatViewAppliedSeqTxn(viewToken());
            Assert.assertTrue("expected committed seqTxn <= walAppliedSeqTxn", viewState().getWalAppliedSeqTxn() <= committedSeqTxn);
            if (committedSeqTxn < lagDataSeqTxn) {
                // DATA(b1) remained in uncommitted WAL LAG: walAppliedSeqTxn must NOT have reached lagDataSeqTxn.
                Assert.assertTrue(viewState().getWalAppliedSeqTxn() < lagDataSeqTxn);
                // Advance clock past o3MaxLag and commit an in-order row to flush LAG.
                setClock("2024-09-10T12:50:00");
                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                drainWalAndMatViewQueues();
            } else {
                // If TableWriter flushed LAG immediately, barrier is reached and FULL completes cleanly.
                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                drainWalAndMatViewQueues();
            }
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            assertViewRows("""
                    sym\tprice\tts
                    b1\t99.0\t2024-09-10T10:20:00.000000Z
                    b0\t99.0\t2024-09-10T10:30:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testPromoteWindowP1ConcurrentAlterBaseAndTimerSyncsStore() throws Exception {
        // Window P1: ApplyWal2TableJob applies ALTER ... WITH BASE base_price2 (and timer ALTER) after
        // target.createViewState(oldDef) runs and before loadMatViewUnappliedWal reads _txn.
        // target.syncViewDefinition must register base_price2 in lastNotifiedTxnByTableName and enqueue
        // timerTask.ofUpdate so MatViewTimerJob schedules under the new timer and new base commits trigger refresh.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:00')");
            execute("CREATE TABLE base_price2 (sym SYMBOL, price DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_price2 VALUES ('x', 10.0, '2024-09-10T10:00')");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            // Queue ALTER ... WITH BASE base_price2 + ALTER SET REFRESH EVERY 1h (sequenced, not yet applied), then demote.
            execute("ALTER MATERIALIZED VIEW price_1h WITH BASE base_price2 AS (SELECT sym, last(price) AS price, ts FROM base_price2 SAMPLE BY 1h)");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH EVERY 1h START '2024-09-10T00:00:00.000000Z';");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            demote();

            final AtomicBoolean appliedInP1 = new AtomicBoolean();
            final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine) {
                @Override
                public void createViewState(MatViewDefinition viewDefinition) {
                    super.createViewState(viewDefinition);
                    if (viewDefinition.getMatViewToken().equals(viewToken()) && appliedInP1.compareAndSet(false, true)) {
                        // Simulate ApplyWal2TableJob applying the ALTERs concurrently in Window P1.
                        drainWalQueue();
                    }
                }
            };
            engine.hydrateMatViewStateStore(target);
            install(target);
            Assert.assertTrue("Window P1 hook must fire", appliedInP1.get());
            final MatViewDefinition syncedDef = viewState().getViewDefinition();
            Assert.assertEquals("base_price2", syncedDef.getBaseTableName());
            Assert.assertEquals(MatViewDefinition.REFRESH_TYPE_TIMER, syncedDef.getRefreshType());
            Assert.assertEquals(1, syncedDef.getRefreshLimitHoursOrMonths());

            // Drain MatViewTimerJob to verify timerTask.ofUpdate registered the new timer.
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            Assert.assertTrue("timer must be registered after syncViewDefinition", viewState().getRegisteredTimerCount() >= 2);

            // Switch to IMMEDIATE on base_price2 via a second Window P1 test: verify lastNotifiedTxnByTableName works.
            execute("CREATE TABLE base_price3 (sym SYMBOL, price DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_price3 VALUES ('z', 20.0, '2024-09-10T12:00')");
            drainWalQueue();
            execute("ALTER MATERIALIZED VIEW price_1h WITH BASE base_price3 AS (SELECT sym, last(price) AS price, ts FROM base_price3 SAMPLE BY 1h)");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE");
            demote();
            final AtomicBoolean appliedInP1Immediate = new AtomicBoolean();
            final MatViewStateStoreImpl target2 = new MatViewStateStoreImpl(engine) {
                @Override
                public void createViewState(MatViewDefinition viewDefinition) {
                    super.createViewState(viewDefinition);
                    if (viewDefinition.getMatViewToken().equals(viewToken()) && appliedInP1Immediate.compareAndSet(false, true)) {
                        drainWalQueue();
                    }
                }
            };
            engine.hydrateMatViewStateStore(target2);
            install(target2);
            Assert.assertTrue(appliedInP1Immediate.get());
            Assert.assertEquals("base_price3", viewState().getViewDefinition().getBaseTableName());
            Assert.assertEquals(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, viewState().getViewDefinition().getRefreshType());

            // Resume/full refresh on base_price3, then insert a new row into base_price3 and verify IMMEDIATE notification fires.
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            execute("INSERT INTO base_price3 VALUES ('z2', 30.0, '2024-09-10T12:10')");
            drainWalAndMatViewQueues();
            assertViewRows("""
                    sym\tprice\tts
                    z\t20.0\t2024-09-10T12:00:00.000000Z
                    z2\t30.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testPromoteWindowP1RetryExhaustionDisablesSeedingAndSetsBarrier() throws Exception {
        // Window P1 sandwich retry exhaustion: dependentViewGraph changes on every one of the 4 attempts
        // between defBefore and defAfter. loadMatViewUnappliedWal must disable seeding and record
        // pendingRefreshWalSeqTxn = lastTxn so refreshes reconcile once WAL settles.
        final AtomicInteger txnOpensDuringPromote = new AtomicInteger();
        final AtomicBoolean isMonitoringTxnOpen = new AtomicBoolean();
        final StringSink txnFile = new StringSink();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                final long fd = super.openRO(name);
                if (isMonitoringTxnOpen.get() && txnFile.length() > 0 && Utf8s.endsWithAscii(name, txnFile)) {
                    final int attempt = txnOpensDuringPromote.incrementAndGet();
                    if (attempt <= 4) {
                        // Update dependentViewGraph with a fresh MatViewDefinition between defBefore and defAfter.
                        final MatViewDefinition current = engine.getDependentViewGraph().getViewDefinition(viewToken());
                        final MatViewDefinition next = new MatViewDefinition();
                        next.init(
                                current.getRefreshType(),
                                current.isDeferred(),
                                timestampType.getTimestampType(),
                                current.getMatViewToken(),
                                current.getMatViewSql(),
                                current.getBaseTableName(),
                                current.getSamplingInterval(),
                                current.getSamplingIntervalUnit(),
                                current.getTimeZone(),
                                current.getTimeZoneOffset(),
                                current.getRefreshLimitHoursOrMonths() + 1,
                                current.getTimerInterval(),
                                current.getTimerUnit(),
                                current.getTimerStartUs(),
                                current.getTimerTimeZone(),
                                current.getPeriodLength(),
                                current.getPeriodLengthUnit(),
                                current.getPeriodDelay(),
                                current.getPeriodDelayUnit(),
                                current.isPassthrough()
                        );
                        engine.getDependentViewGraph().updateViewDefinition(viewToken(), next);
                    }
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> {
            createViewWithAcceptedBackfill();
            txnFile.put(viewToken().getDirName()).put(Files.SEPARATOR).put(TableUtils.TXN_FILE_NAME);
            demote();
            final long expectedLastTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
            final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
            isMonitoringTxnOpen.set(true);
            engine.hydrateMatViewStateStore(target);
            isMonitoringTxnOpen.set(false);
            install(target);

            Assert.assertTrue("all 4 sandwich attempts must run", txnOpensDuringPromote.get() >= 4);
            Assert.assertEquals(Long.MIN_VALUE, viewState().getAcceptedBackfillFrontier());
            Assert.assertEquals(Long.MIN_VALUE, viewState().getAcceptedBackfillBucketEnd());
            Assert.assertEquals(expectedLastTxn, viewState().getPendingRefreshWalSeqTxn());
        });
    }

    @Test
    public void testPromoteWindowP2AppliedBeforeSwapReconcilesViaDiskAndSkipsManual() throws Exception {
        // Window P2: [SQL, DATA] applies while NoOp is still installed, between hydrateMatViewStateStore(target)
        // and swapDelegate(target). Covers:
        // 1. Reconcile via disk fallback when SeqTxnTracker has stale writerTxn (< pendingSeqTxn).
        // 2. Reconcile of empty view (no _mv.s file on disk).
        // 3. Reconcile inside refreshDependentViewsIncremental when IMMEDIATE -> MANUAL altered in Window P2.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH IMMEDIATE DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                appendViewRow(writer, "b", "2024-09-10T10:20:00");
                writer.commit();
            }

            final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target);
            // Apply WAL while NoOp is still installed (Window P2).
            drainWalQueue();
            // Reset SeqTxnTracker writerTxn back to UNINITIALIZED_TXN so disk fallback must be used.
            final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(viewToken());
            tracker.updateWriterTxns(SeqTxnTracker.UNINITIALIZED_TXN, SeqTxnTracker.UNINITIALIZED_TXN);
            install(target);

            Assert.assertTrue(viewState().getPendingRefreshWalSeqTxn() > 0);
            Assert.assertEquals(-1, viewState().getWalAppliedSeqTxn());
            Assert.assertEquals(SeqTxnTracker.UNINITIALIZED_TXN, tracker.getWriterTxn());
            // Kickstarted immediate refresh reconciles via disk readMatViewAppliedSeqTxn, syncs def + _mv.s, and preserves b!
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(1, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
            Assert.assertEquals(ts("2024-09-10T12:00:00"), viewState().getBackfillFrontier());
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T10:20:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);

            // Subcase 2: IMMEDIATE -> MANUAL altered in Window P2, reconciled inside refreshDependentViewsIncremental.
            demote();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH MANUAL");
            final MatViewStateStoreImpl target2 = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target2);
            // Hydrated target2 still thinks view is IMMEDIATE and has pendingRefreshWalSeqTxn > 0.
            Assert.assertEquals(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, target2.getViewState(viewToken()).getViewDefinition().getRefreshType());
            Assert.assertTrue(target2.getViewState(viewToken()).getPendingRefreshWalSeqTxn() > 0);
            drainWalQueue();
            // Also force stale non-UNINITIALIZED writerTxn (< pendingSeqTxn) to cover stale writerTxn disk fallback.
            final long pending2 = target2.getViewState(viewToken()).getPendingRefreshWalSeqTxn();
            tracker.updateWriterTxns(pending2 - 1, pending2 - 1);
            install(target2);
            // Clear the boot/promote kickstart task so the base commit drives refreshDependentViewsIncremental.
            target2.getTaskQueue().clear();
            final long intervalsSeqBefore = viewState().getRefreshIntervalsSeq();
            final long lastBaseTxnBefore = viewState().getLastRefreshBaseTxn();
            execute("INSERT INTO base_price VALUES ('live', 9.0, '2024-09-10T12:15')");
            drainWalAndMatViewQueues();
            // refreshDependentViewsIncremental reconciled IMMEDIATE -> MANUAL, incremented refreshIntervalsSeq, and skipped refresh!
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(MatViewDefinition.REFRESH_TYPE_MANUAL, viewState().getViewDefinition().getRefreshType());
            Assert.assertTrue(viewState().getRefreshIntervalsSeq() > intervalsSeqBefore);
            Assert.assertEquals(lastBaseTxnBefore, viewState().getLastRefreshBaseTxn());

            // Subcase 3: empty view with no _mv.s on disk (SQL only) applied in Window P2.
            execute("CREATE MATERIALIZED VIEW empty_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            demote();
            execute("ALTER MATERIALIZED VIEW empty_1h SET REFRESH LIMIT 1 HOUR");
            final MatViewStateStoreImpl target3 = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target3);
            drainWalQueue();
            install(target3);
            final TableToken emptyToken = engine.verifyTableName("empty_1h");
            final MatViewState emptyState = engine.getMatViewStateStore().getViewState(emptyToken);
            Assert.assertNotNull(emptyState);
            Assert.assertTrue(emptyState.getPendingRefreshWalSeqTxn() > 0);
            execute("REFRESH MATERIALIZED VIEW empty_1h INCREMENTAL");
            drainWalAndMatViewQueues();
            Assert.assertEquals(-1, emptyState.getPendingRefreshWalSeqTxn());
            Assert.assertEquals(1, emptyState.getViewDefinition().getRefreshLimitHoursOrMonths());
        });
    }

    @Test
    public void testReconcileRetryOomFallbackAcrossAllFourEntryPoints() throws Exception {
        // Inject _mv.s read failure + OutOfMemoryError on task queue append during scheduleReconcileRetry
        // across all 4 pre-lock entry points (FULL, INCREMENTAL, PERIOD RANGE, IMMEDIATE dependent views).
        // Verify zero throws escape, unhandledErrors == 0, notifyBaseRefreshed and refreshSeq stay intact,
        // and reenqueueFailedPendingTasks() redelivers and completes every refresh after recovery.
        final AtomicBoolean failStateRead = new AtomicBoolean();
        final StringSink stateFile = new StringSink();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (failStateRead.get() && stateFile.length() > 0 && Utf8s.endsWithAscii(name, stateFile)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            setClock("2024-09-10T10:00:00");
            createBase("('a', 0.5, '2024-09-10T09:00'), ('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH IMMEDIATE DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW sibling_1h REFRESH IMMEDIATE DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW period_1h REFRESH MANUAL DEFERRED PERIOD (LENGTH 1h) AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("REFRESH MATERIALIZED VIEW period_1h FULL");
            drainWalAndMatViewQueues();
            setClock("2024-09-10T12:30:00");

            // Entry point 1: FULL refresh OOM fallback.
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                appendViewRow(writer, "b", "2024-09-10T10:20:00");
                writer.commit();
            }
            final MatViewStateStoreImpl target1 = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target1);
            drainWalQueue();
            install(target1);
            target1.getTaskQueue().clear();
            stateFile.clear();
            stateFile.put(viewToken().getDirName()).put(Files.SEPARATOR).put(MatViewState.MAT_VIEW_STATE_FILE_NAME);
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            failStateRead.set(true);
            target1.setOnTaskQueueAppendForTesting(() -> {
                throw new OutOfMemoryError("simulated queue growth OOM");
            });
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 0)) {
                job.run();
            }
            Assert.assertEquals(0, engine.getMetrics().healthMetrics().unhandledErrorsCount());
            Assert.assertTrue(viewState().getPendingRefreshWalSeqTxn() > 0);
            // Recover _mv.s and queue append -> reenqueueFailedPendingTasks() redelivers FULL and preserves b!
            failStateRead.set(false);
            target1.setOnTaskQueueAppendForTesting(null);
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T10:20:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);

            // Entry point 2: INCREMENTAL refresh OOM fallback (assert refreshSeq increments).
            final long currentApplied = engine.readMatViewAppliedSeqTxn(viewToken());
            viewState().recordPendingRefreshWalSeqTxn(currentApplied);
            final long refreshSeqBefore = viewState().getRefreshSeq();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            failStateRead.set(true);
            target1.setOnTaskQueueAppendForTesting(() -> {
                throw new OutOfMemoryError("simulated queue growth OOM");
            });
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 0)) {
                job.run();
            }
            Assert.assertEquals(0, engine.getMetrics().healthMetrics().unhandledErrorsCount());
            Assert.assertEquals(refreshSeqBefore + 1, viewState().getRefreshSeq());
            Assert.assertEquals(currentApplied, viewState().getPendingRefreshWalSeqTxn());
            failStateRead.set(false);
            target1.setOnTaskQueueAppendForTesting(null);
            drainMatViewQueue(engine);
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());

            // Entry point 3: IMMEDIATE refreshDependentViewsIncremental OOM fallback (assert sibling refreshes + notifyBaseRefreshed works).
            viewState().recordPendingRefreshWalSeqTxn(currentApplied);
            execute("INSERT INTO base_price VALUES ('c', 3.0, '2024-09-10T12:10')");
            drainWalQueue();
            failStateRead.set(true);
            target1.setOnTaskQueueAppendForTesting(() -> {
                throw new OutOfMemoryError("simulated queue growth OOM");
            });
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 0)) {
                job.run();
            }
            Assert.assertEquals(0, engine.getMetrics().healthMetrics().unhandledErrorsCount());
            Assert.assertEquals(currentApplied, viewState().getPendingRefreshWalSeqTxn());
            // Sibling still refreshed despite price_1h failing reconcile + OOM on retry!
            drainWalQueue();
            assertQuery("sibling_1h WHERE sym = 'c'").timestamp("ts").noLeakCheck().returns(replaceTs("""
                    sym\tprice\tts
                    c\t3.0\t2024-09-10T12:00:00.000000Z
                    """));
            failStateRead.set(false);
            target1.setOnTaskQueueAppendForTesting(null);
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            assertQuery("price_1h WHERE sym = 'c'").timestamp("ts").noLeakCheck().returns(replaceTs("""
                    sym\tprice\tts
                    c\t3.0\t2024-09-10T12:00:00.000000Z
                    """));

            // Entry point 4: PERIOD rangeRefresh OOM fallback.
            final TableToken periodToken = engine.verifyTableName("period_1h");
            final MatViewState periodState = engine.getMatViewStateStore().getViewState(periodToken);
            Assert.assertNotNull(periodState);
            stateFile.clear();
            stateFile.put(periodToken.getDirName()).put(Files.SEPARATOR).put(MatViewState.MAT_VIEW_STATE_FILE_NAME);
            final long periodApplied = engine.readMatViewAppliedSeqTxn(periodToken);
            periodState.recordPendingRefreshWalSeqTxn(periodApplied);
            target1.enqueueRangeRefresh(periodToken, Numbers.LONG_NULL, ts("2024-09-10T12:00:00"));
            failStateRead.set(true);
            target1.setOnTaskQueueAppendForTesting(() -> {
                throw new OutOfMemoryError("simulated queue growth OOM");
            });
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 0)) {
                job.run();
            }
            Assert.assertEquals(0, engine.getMetrics().healthMetrics().unhandledErrorsCount());
            Assert.assertEquals(periodApplied, periodState.getPendingRefreshWalSeqTxn());
            failStateRead.set(false);
            target1.setOnTaskQueueAppendForTesting(null);
            drainMatViewQueue(engine);
            Assert.assertEquals(-1, periodState.getPendingRefreshWalSeqTxn());
        });
    }

    @Test
    public void testReconcileStateFileReadFailureDefersSafelyAcrossAllFourEntryPoints() throws Exception {
        // Inject _mv.s read failure (without OOM) during reconcilePendingRefreshWal across all 4 entry points:
        // verify zero unhandledErrors, barrier stays set, sibling refreshes and notifyBaseRefreshed still fires,
        // refreshSeq increments, and once _mv.s becomes readable all refreshes complete cleanly.
        final AtomicBoolean failStateRead = new AtomicBoolean();
        final StringSink stateFile = new StringSink();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (failStateRead.get() && stateFile.length() > 0 && Utf8s.endsWithAscii(name, stateFile)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            setClock("2024-09-10T10:00:00");
            createBase("('a', 0.5, '2024-09-10T09:00'), ('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH IMMEDIATE DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW sibling_1h REFRESH IMMEDIATE DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW period_1h REFRESH MANUAL DEFERRED PERIOD (LENGTH 1h) AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("REFRESH MATERIALIZED VIEW period_1h FULL");
            drainWalAndMatViewQueues();
            setClock("2024-09-10T12:30:00");

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                appendViewRow(writer, "b", "2024-09-10T10:20:00");
                writer.commit();
            }
            final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target);
            drainWalQueue();
            install(target);
            target.getTaskQueue().clear();
            stateFile.clear();
            stateFile.put(viewToken().getDirName()).put(Files.SEPARATOR).put(MatViewState.MAT_VIEW_STATE_FILE_NAME);

            // 1. FULL refresh retries via deferRefreshSameKind.
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            failStateRead.set(true);
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 0)) {
                job.run();
                Assert.assertEquals(0, engine.getMetrics().healthMetrics().unhandledErrorsCount());
                Assert.assertTrue(viewState().getPendingRefreshWalSeqTxn() > 0);
                failStateRead.set(false);
                while (job.run()) {
                    // drain
                }
            }
            drainWalQueue();
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T10:20:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);

            // 2. INCREMENTAL refresh increments refreshSeq and retries via deferRefreshSameKind.
            final long applied = engine.readMatViewAppliedSeqTxn(viewToken());
            viewState().recordPendingRefreshWalSeqTxn(applied);
            final long seqBefore = viewState().getRefreshSeq();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            failStateRead.set(true);
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 0)) {
                job.run();
                Assert.assertEquals(0, engine.getMetrics().healthMetrics().unhandledErrorsCount());
                Assert.assertEquals(seqBefore + 1, viewState().getRefreshSeq());
                Assert.assertEquals(applied, viewState().getPendingRefreshWalSeqTxn());
                failStateRead.set(false);
                while (job.run()) {
                    // drain
                }
            }
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());

            // 3. IMMEDIATE refreshDependentViewsIncremental: sibling refreshes, notifyBaseRefreshed works for next commit.
            viewState().recordPendingRefreshWalSeqTxn(applied);
            execute("INSERT INTO base_price VALUES ('d1', 4.0, '2024-09-10T12:10')");
            drainWalQueue();
            failStateRead.set(true);
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 0)) {
                job.run();
                Assert.assertEquals(0, engine.getMetrics().healthMetrics().unhandledErrorsCount());
                Assert.assertEquals(applied, viewState().getPendingRefreshWalSeqTxn());
                failStateRead.set(false);
                while (job.run()) {
                    // drain
                }
            }
            drainWalQueue();
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            // Next base commit still notifies because notifyBaseRefreshed ran normally.
            execute("INSERT INTO base_price VALUES ('d2', 5.0, '2024-09-10T12:15')");
            drainWalAndMatViewQueues();
            assertQuery("price_1h WHERE sym = 'd2'").timestamp("ts").noLeakCheck().returns(replaceTs("""
                    sym\tprice\tts
                    d2\t5.0\t2024-09-10T12:00:00.000000Z
                    """));
            assertQuery("sibling_1h WHERE sym = 'd2'").timestamp("ts").noLeakCheck().returns(replaceTs("""
                    sym\tprice\tts
                    d2\t5.0\t2024-09-10T12:00:00.000000Z
                    """));

            // 4. PERIOD rangeRefresh retries via deferRefreshSameKind.
            final TableToken periodToken = engine.verifyTableName("period_1h");
            final MatViewState periodState = engine.getMatViewStateStore().getViewState(periodToken);
            Assert.assertNotNull(periodState);
            stateFile.clear();
            stateFile.put(periodToken.getDirName()).put(Files.SEPARATOR).put(MatViewState.MAT_VIEW_STATE_FILE_NAME);
            final long periodApplied = engine.readMatViewAppliedSeqTxn(periodToken);
            periodState.recordPendingRefreshWalSeqTxn(periodApplied);
            target.enqueueRangeRefresh(periodToken, Numbers.LONG_NULL, ts("2024-09-10T12:00:00"));
            failStateRead.set(true);
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 0)) {
                job.run();
                Assert.assertEquals(0, engine.getMetrics().healthMetrics().unhandledErrorsCount());
                Assert.assertEquals(periodApplied, periodState.getPendingRefreshWalSeqTxn());
                failStateRead.set(false);
                while (job.run()) {
                    // drain
                }
            }
            Assert.assertEquals(-1, periodState.getPendingRefreshWalSeqTxn());
        });
    }

    @Test
    public void testTimezoneGridUnappliedLimitChangeOnPromote() throws Exception {
        // ALIGN TO CALENDAR TIME ZONE 'Asia/Kolkata' (+05:30): verify unapplied 48h -> 1h shrink and 0 -> 1h
        // transitions preserve backfills and compute exact timezone-aligned bucket ends and frontiers.
        final String tzSql = "SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h ALIGN TO CALENDAR TIME ZONE 'Asia/Kolkata'";
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + tzSql + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                // Asia/Kolkata (+05:30) 1h bucket for 10:15Z is [09:30Z, 10:30Z) -> bucketEnd = 10:30Z, frontier under 1h = 11:30Z.
                appendViewRow(writer, "b", "2024-09-13T10:15:00");
                writer.commit();
            }

            promote();
            Assert.assertEquals(Long.MIN_VALUE, viewState().getAcceptedBackfillFrontier());
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(ts("2024-09-13T11:30:00"), viewState().getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-13T10:30:00"), viewState().getBackfillBucketEnd());
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-13T10:15:00.000000Z
                    a\t2.0\t2024-09-13T11:30:00.000000Z
                    """);
        });
    }

    @Test
    public void testUnreadableWalEventAndResumeFromTxnRecovery() throws Exception {
        // Unreadable WAL event below a backfill sets pendingRefreshWalSeqTxn and prevents stale-limit seeding;
        // RESUME WAL FROM TXN skips past the unreadable txn and wakes the deferred refresh.
        final AtomicBoolean failEventOpen = new AtomicBoolean();
        final StringSink viewWalDir = new StringSink();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (viewWalDir.length() > 0 && Utf8s.containsAscii(name, viewWalDir)
                        && Utf8s.endsWithAscii(name, Files.SEPARATOR + WalUtils.EVENT_FILE_NAME)
                        && failEventOpen.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");
            viewWalDir.put(viewToken().getDirName()).put(Files.SEPARATOR).put(WalUtils.WAL_NAME_BASE);

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                appendViewRow(writer, "b", "2024-09-10T10:20:00");
                writer.commit();
            }
            final long lastTxn = engine.getTableSequencerAPI().lastTxn(viewToken());

            // Promote when newest event file fails to open -> unreadSeqTxn sets pendingRefreshWalSeqTxn, no seeding.
            final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
            failEventOpen.set(true);
            engine.hydrateMatViewStateStore(target);
            Assert.assertFalse(failEventOpen.get());
            install(target);
            Assert.assertEquals(Long.MIN_VALUE, viewState().getAcceptedBackfillFrontier());
            Assert.assertEquals(lastTxn, viewState().getPendingRefreshWalSeqTxn());

            // Queue incremental refresh: defers on pendingRefreshWalSeqTxn.
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainMatViewQueue(engine);
            Assert.assertTrue(viewState().hasDeferredRefreshWalForTesting());

            // Simulate WAL suspension on unreadable event, then RESUME WAL FROM TXN skips past lastTxn.
            engine.getTableSequencerAPI().suspendTable(viewToken(), io.questdb.cairo.ErrorTag.NONE, "simulated corrupt event");
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL FROM TXN " + (lastTxn + 1));
            drainWalQueue();
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertFalse(viewState().hasDeferredRefreshWalForTesting());
        });
    }

    @Test
    public void testUserRangeRefreshNotBlockedByPendingRefreshWal() throws Exception {
        // User REFRESH ... RANGE bypasses REFRESH LIMIT and explicitly overwrites [rangeFrom, rangeTo],
        // so it must NOT defer on pendingRefreshWalSeqTxn.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            demote();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            promote();
            final long pending = viewState().getPendingRefreshWalSeqTxn();
            Assert.assertTrue(pending > 0);

            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-10T12:00' TO '2024-09-10T13:00'");
            drainMatViewQueue(engine);
            // User RANGE ran without clearing or waiting on pendingRefreshWalSeqTxn.
            Assert.assertEquals(pending, viewState().getPendingRefreshWalSeqTxn());
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testWallClockEnabledSkipsPendingRefreshWal() throws Exception {
        // With CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED=true, promote skips SQL/DATA/NONE barriers and
        // backfill seeding, while an unapplied MAT_VIEW_DEFINITION still sets pendingRefreshWalSeqTxn (since
        // ALTER ... AS stays active in wall-clock mode). Boot records pendingDefinitionSeqTxn / pendingRefreshLimitSeqTxn
        // without setting pendingRefreshWalSeqTxn.
        node1.setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, true);
        final AtomicBoolean failEventOpen = new AtomicBoolean();
        final StringSink viewWalDir = new StringSink();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (failEventOpen.get() && viewWalDir.length() > 0 && Utf8s.containsAscii(name, viewWalDir)
                        && Utf8s.endsWithAscii(name, Files.SEPARATOR + WalUtils.EVENT_FILE_NAME)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");
            viewWalDir.put(viewToken().getDirName()).put(Files.SEPARATOR).put(WalUtils.WAL_NAME_BASE);

            // SQL + DATA (no MAT_VIEW_DEFINITION) leaves pendingRefreshWalSeqTxn unset on promote.
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                appendViewRow(writer, "b", "2024-09-10T10:20:00");
                writer.commit();
            }

            promote();
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(Long.MIN_VALUE, viewState().getAcceptedBackfillFrontier());

            // Adding an unapplied MAT_VIEW_DEFINITION records its seqTxn as pendingRefreshWalSeqTxn on promote
            // even in wall-clock mode, without seeding acceptedBackfillFrontier.
            final long defSeqTxn;
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                defSeqTxn = writer.appendMatViewDefinition("base_price", VIEW_SQL, false, MatViewState.BASE_TABLE_ID_UNKNOWN, 0);
            }

            promote();
            Assert.assertEquals(defSeqTxn, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(Long.MIN_VALUE, viewState().getAcceptedBackfillFrontier());

            restartEngine((restarted, context) -> {
                final MatViewState restartedState = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName("price_1h"));
                Assert.assertNotNull(restartedState);
                Assert.assertEquals(-1, restartedState.getPendingRefreshWalSeqTxn());
                Assert.assertTrue(restartedState.getPendingDefinitionSeqTxn() > 0);
                Assert.assertEquals(Long.MIN_VALUE, restartedState.getAcceptedBackfillFrontier());
            });

            // Wall-clock enabled with a non-zero limit (48h) and unreadable event on boot also skips barrier and seeding.
            drainWalQueue();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                appendViewRow(writer, "b2", "2024-09-10T10:25:00");
                writer.commit();
            }
            failEventOpen.set(true);
            try {
                restartEngine((restarted, context) -> {
                    final MatViewState restartedState = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName("price_1h"));
                    Assert.assertNotNull(restartedState);
                    Assert.assertEquals(-1, restartedState.getPendingRefreshWalSeqTxn());
                    Assert.assertEquals(Long.MIN_VALUE, restartedState.getAcceptedBackfillFrontier());
                });
            } finally {
                failEventOpen.set(false);
            }
        });
    }

    @Test
    public void testBootMultipleMatViewDefinitionsAndBelowDefinitionBackfillAndUnreadableEvent() throws Exception {
        // Covers:
        // 1. Boot walk with [DATA(b1), MAT_VIEW_DEFINITION #1, MAT_VIEW_DEFINITION #2, DATA(b2)] (no SQL):
        //    b2 above MAT_VIEW_DEFINITION #2 is seeded; b1 below is not added; #1 hits hasPendingDefinition == true.
        // 2. Boot walk with [unreadable event, MAT_VIEW_DEFINITION, DATA(b)]: hits hasPendingDefinition break on NONE.
        // 3. Boot and promote with unreadable _txn file: readMatViewAppliedSeqTxn returns -1 and exits cleanly.
        final AtomicInteger failTxnOpenCountdown = new AtomicInteger(-1);
        final AtomicBoolean failEventOpen = new AtomicBoolean();
        final AtomicInteger eventOpenCountdown = new AtomicInteger(-1);
        final StringSink txnFile = new StringSink();
        final StringSink viewWalDir = new StringSink();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (txnFile.length() > 0 && Utf8s.endsWithAscii(name, txnFile)) {
                    final int rem = failTxnOpenCountdown.get();
                    if (rem > 0 && failTxnOpenCountdown.decrementAndGet() == 0) {
                        return -1;
                    }
                }
                if (failEventOpen.get() && viewWalDir.length() > 0 && Utf8s.containsAscii(name, viewWalDir)
                        && Utf8s.endsWithAscii(name, Files.SEPARATOR + WalUtils.EVENT_FILE_NAME)) {
                    if (eventOpenCountdown.decrementAndGet() == 0) {
                        return -1;
                    }
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");
            txnFile.put(viewToken().getDirName()).put(Files.SEPARATOR).put(TableUtils.TXN_FILE_NAME);
            viewWalDir.put(viewToken().getDirName()).put(Files.SEPARATOR).put(WalUtils.WAL_NAME_BASE);

            // Case 1: [DATA(b1 at 09-10T18:00), MAT_VIEW_DEFINITION #1, MAT_VIEW_DEFINITION #2, DATA(b2 at 09-10T15:00)]
            // Because b1 > b2 in timestamp, seeding only b2 proves b1 below MAT_VIEW_DEFINITION was NOT added.
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                appendViewRow(writer, "b1", "2024-09-10T18:00:00");
                writer.commit();
                writer.appendMatViewDefinition("base_price", VIEW_SQL, false, MatViewState.BASE_TABLE_ID_UNKNOWN, 0);
                writer.appendMatViewDefinition("base_price", VIEW_SQL, false, MatViewState.BASE_TABLE_ID_UNKNOWN, 0);
                appendViewRow(writer, "b2", "2024-09-10T15:00:00");
                writer.commit();
            }

            // Unreadable _txn on promote returns early cleanly.
            failTxnOpenCountdown.set(1);
            final MatViewStateStoreImpl promoteTarget = new MatViewStateStoreImpl(engine);
            try {
                engine.hydrateMatViewStateStore(promoteTarget);
                Assert.assertEquals(0, failTxnOpenCountdown.get());
                final MatViewState promoteState = promoteTarget.getViewState(viewToken());
                Assert.assertNotNull(promoteState);
                Assert.assertEquals(Long.MIN_VALUE, promoteState.getAcceptedBackfillFrontier());
                Assert.assertEquals(-1, promoteState.getPendingRefreshWalSeqTxn());
            } finally {
                promoteTarget.close();
                failTxnOpenCountdown.set(-1);
            }

            // Unreadable _txn on boot returns early cleanly (open #1 is TableMetadata, open #2 is readMatViewAppliedSeqTxn).
            engine.releaseInactive();
            engine.releaseAllWriters();
            try (CairoEngine restarted = new CairoEngine(configuration)) {
                restarted.load();
                failTxnOpenCountdown.set(2);
                try {
                    restarted.buildViewGraphs();
                } finally {
                    failTxnOpenCountdown.set(-1);
                }
                final MatViewState restartedState = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName("price_1h"));
                Assert.assertNotNull(restartedState);
                Assert.assertEquals(Long.MIN_VALUE, restartedState.getAcceptedBackfillFrontier());
                Assert.assertEquals(-1, restartedState.getPendingDefinitionSeqTxn());
            }

            // Normal boot: only b2 (15:00 -> bucketEnd 16:00 -> frontier 09-12T16:00) is seeded, not b1 (18:00 -> 19:00).
            restartEngine((restarted, context) -> {
                final MatViewState restartedState = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName("price_1h"));
                Assert.assertNotNull(restartedState);
                Assert.assertEquals(ts("2024-09-12T16:00:00"), restartedState.getAcceptedBackfillFrontier());
                Assert.assertEquals(ts("2024-09-10T16:00:00"), restartedState.getAcceptedBackfillBucketEnd());
                Assert.assertTrue(restartedState.getPendingDefinitionSeqTxn() > 0);
                Assert.assertEquals(-1, restartedState.getPendingRefreshWalSeqTxn());
            });

            // Case 2: Boot with [unreadable event in wal1/0, MAT_VIEW_DEFINITION in wal2/0, DATA(b2) in wal2/0]:
            // Failing the 2nd WAL event file open (the older segment below MAT_VIEW_DEFINITION) hits
            // type == NONE with hasPendingDefinition == true -> breaks and sets pendingRefreshWalSeqTxn!
            drainWalQueue();
            promote();
            // Write an older segment (wal1) and a newer segment (wal2) by using two WalWriters.
            try (WalWriter writer1 = engine.getWalWriter(viewToken())) {
                demote();
                appendViewRow(writer1, "b_old", "2024-09-10T14:00:00");
                writer1.commit();
                try (WalWriter writer2 = engine.getWalWriter(viewToken())) {
                    writer2.appendMatViewDefinition("base_price", VIEW_SQL, false, MatViewState.BASE_TABLE_ID_UNKNOWN, 0);
                    appendViewRow(writer2, "b_new", "2024-09-10T15:00:00");
                    writer2.commit();
                }
            }
            eventOpenCountdown.set(2);
            failEventOpen.set(true);
            try {
                restartEngine((restarted, context) -> {
                    final MatViewState restartedState = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName("price_1h"));
                    Assert.assertNotNull(restartedState);
                    Assert.assertEquals(Long.MIN_VALUE, restartedState.getAcceptedBackfillFrontier());
                    Assert.assertTrue(restartedState.getPendingDefinitionSeqTxn() > 0);
                    Assert.assertTrue(restartedState.getPendingRefreshWalSeqTxn() > 0);
                });
            } finally {
                failEventOpen.set(false);
            }
            // Also verify MatViewStateStoreImpl.syncViewDefinition CAS-failure branch (no timer update on mismatch).
            promote();
            final MatViewDefinition staleDef = new MatViewDefinition();
            final MatViewDefinition currentDef = viewState().getViewDefinition();
            engine.getMatViewStateStore().syncViewDefinition(viewToken(), viewState(), staleDef, currentDef);
            Assert.assertSame(currentDef, viewState().getViewDefinition());
        });
    }

    @Test
    public void testDeferOrReconcileRaceBetweenBarrierCheckAndRequestDeferredRefreshWal() throws Exception {
        // Exercises the two concurrent race-recovery branches in MatViewRefreshJob.deferOrReconcilePendingRefreshWal:
        // 1. WAL advances walAppliedSeqTxn between first isRefreshWalBarrierReached() and requestDeferredRefreshWal(),
        //    so requestDeferredRefreshWal() returns false -> reconciles immediately (both success and _mv.s read failure).
        // 2. WAL advances _txn on disk (Window P2, walAppliedSeqTxn stays -1) between requestDeferredRefreshWal()
        //    and the second isRefreshWalBarrierReached() -> clears deferred flag and reconciles (both success and failure).
        // isMatViewWalApplied() reads _txn only while the view's SeqTxnTracker is uninitialized, so each race first
        // resets the tracker through notifyWalTxnRepublisher(), as the WAL notification-queue-full path does.
        final AtomicReference<Runnable> onTxnClose = new AtomicReference<>();
        final AtomicReference<Runnable> onTxnOpen = new AtomicReference<>();
        final AtomicBoolean failStateRead = new AtomicBoolean();
        final StringSink txnFile = new StringSink();
        final StringSink stateFile = new StringSink();
        final AtomicReference<Long> trackedTxnFd = new AtomicReference<>(-1L);
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                final boolean res = super.close(fd);
                if (fd == trackedTxnFd.get()) {
                    trackedTxnFd.set(-1L);
                    final Runnable r = onTxnClose.getAndSet(null);
                    if (r != null) {
                        r.run();
                    }
                }
                return res;
            }

            @Override
            public long openRO(LPSZ name) {
                if (failStateRead.get() && stateFile.length() > 0 && Utf8s.endsWithAscii(name, stateFile)) {
                    return -1;
                }
                if (txnFile.length() > 0 && Utf8s.endsWithAscii(name, txnFile)) {
                    final Runnable r = onTxnOpen.getAndSet(null);
                    if (r != null) {
                        final StringSink savedPath = new StringSink();
                        savedPath.put(name);
                        r.run();
                        // Restore thread-local Path.PATH2 in case r.run() (drainWalQueue) overwrote it.
                        final long fd = super.openRO(Path.PATH2.get().of(savedPath).$());
                        if (onTxnClose.get() != null) {
                            trackedTxnFd.set(fd);
                        }
                        return fd;
                    }
                    final long fd = super.openRO(name);
                    if (onTxnClose.get() != null) {
                        trackedTxnFd.set(fd);
                    }
                    return fd;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");
            txnFile.put(viewToken().getDirName()).put(Files.SEPARATOR).put(TableUtils.TXN_FILE_NAME);
            stateFile.put(viewToken().getDirName()).put(Files.SEPARATOR).put(MatViewState.MAT_VIEW_STATE_FILE_NAME);

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                appendViewRow(writer, "b", "2024-09-10T10:20:00");
                writer.commit();
            }
            promote();
            final long pending = viewState().getPendingRefreshWalSeqTxn();
            Assert.assertTrue(pending > 0);

            // Race 1a: requestDeferredRefreshWal returns false, reconcile fails on _mv.s -> scheduleReconcileRetry!
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            failStateRead.set(true);
            onTxnClose.set(() -> {
                drainWalQueue();
                // walAppliedSeqTxn is now >= pending, so requestDeferredRefreshWal(pending) returns false.
            });
            engine.notifyWalTxnRepublisher(viewToken());
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 0)) {
                job.run();
                Assert.assertNull(onTxnClose.get());
                Assert.assertEquals(pending, viewState().getPendingRefreshWalSeqTxn());
                Assert.assertFalse(viewState().hasDeferredRefreshWalForTesting());
                // Race 1b: now allow _mv.s read, reset walAppliedSeqTxn? Instead, set a fresh barrier and trigger Race 1b!
                failStateRead.set(false);
                while (job.run()) {
                    // drain retry -> succeeds!
                }
            }
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());

            // Race 1b: requestDeferredRefreshWal returns false, reconcile succeeds immediately!
            final long appliedNow = engine.readMatViewAppliedSeqTxn(viewToken());
            final long fakePending = appliedNow + 1;
            viewState().recordPendingRefreshWalSeqTxn(fakePending);
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            onTxnClose.set(() -> viewState().recordWalAppliedSeqTxn(fakePending));
            engine.notifyWalTxnRepublisher(viewToken());
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 0)) {
                job.run();
            }
            Assert.assertNull(onTxnClose.get());
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());

            // Race 2a: second isRefreshWalBarrierReached returns true (disk _txn advances while walAppliedSeqTxn lags),
            // reconcile fails on _mv.s -> clears deferred flag and calls scheduleReconcileRetry!
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 2 HOURS");
                appendViewRow(writer, "b2", "2024-09-10T09:20:00");
                writer.commit();
            }
            promote();
            final long pending2 = viewState().getPendingRefreshWalSeqTxn();
            Assert.assertTrue(pending2 > 0);
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            // First _txn open returns old _txn (< pending2); after requestDeferredRefreshWal(pending2) succeeds,
            // second _txn open applies WAL on a background thread (preserving this thread's Path.PATH2) under NoOp
            // so _txn on disk >= pending2 while walAppliedSeqTxn stays -1, then enables failStateRead for reconcile.
            final AtomicInteger txnOpens = new AtomicInteger();
            onTxnOpen.set(() -> {
                if (txnOpens.incrementAndGet() == 1) {
                    onTxnOpen.set(() -> {
                        final MatViewStateStore saved = forwardingStore.swapDelegate(NoOpMatViewStateStore.INSTANCE);
                        try {
                            drainWalQueue();
                        } finally {
                            forwardingStore.swapDelegate(saved);
                        }
                        failStateRead.set(true);
                    });
                }
            });
            engine.notifyWalTxnRepublisher(viewToken());
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 0)) {
                job.run();
                Assert.assertNull(onTxnOpen.get());
                Assert.assertFalse("clearDeferredRefreshWal must have cleared flag", viewState().hasDeferredRefreshWalForTesting());
                Assert.assertEquals(pending2, viewState().getPendingRefreshWalSeqTxn());
                failStateRead.set(false);
                while (job.run()) {
                    // drain retry
                }
            }
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());

            // Race 2b: second isRefreshWalBarrierReached returns true, reconcile succeeds immediately!
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                appendViewRow(writer, "b3", "2024-09-10T09:10:00");
                writer.commit();
            }
            promote();
            final long pending3 = viewState().getPendingRefreshWalSeqTxn();
            Assert.assertTrue(pending3 > 0);
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            onTxnOpen.set(() -> onTxnOpen.set(() -> {
                final MatViewStateStore saved = forwardingStore.swapDelegate(NoOpMatViewStateStore.INSTANCE);
                try {
                    drainWalQueue();
                } finally {
                    forwardingStore.swapDelegate(saved);
                }
            }));
            engine.notifyWalTxnRepublisher(viewToken());
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 0)) {
                job.run();
            }
            Assert.assertNull(onTxnOpen.get());
            Assert.assertFalse(viewState().hasDeferredRefreshWalForTesting());
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(1, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
        });
    }

    @Test
    public void testPromoteUncommittedWalLagBuffersBeforeCommitAndDoesNotAdvanceWalAppliedSeqTxn() throws Exception {
        // When O3 DATA(b1) is followed by a second O3 DATA txn and WAL apply stops after b1 with
        // maxBlockRowCount=1 and table time quota 0, b1 enters uncommitted WAL LAG
        // (writer.getSeqTxn() < writer.getAppliedSeqTxn()). ApplyWal2TableJob must pass writer.getSeqTxn()
        // so walAppliedSeqTxn stays below lagDataSeqTxn and pendingRefreshWalSeqTxn stays set until LAG flushes.
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, false);
        node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, 0);
        node1.setProperty(PropertyKey.DEBUG_WAL_APPLY_MAX_TXN_BLOCK_SIZE, 1);
        node1.setProperty(PropertyKey.CAIRO_WAL_MAX_LAG_TXN_COUNT, 10);
        node1.setProperty(PropertyKey.CAIRO_WAL_MAX_LAG_SIZE, 1024 * 1024);
        node1.setProperty(PropertyKey.CAIRO_O3_MAX_LAG, 600_000L);
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");
            // Seed an applied row at 10:30 so b1 (10:20) and b2 (10:15) are out-of-order.
            insertBackfill("b0", "2024-09-10T10:30:00");
            drainWalQueue();

            final long sqlSeqTxn;
            final long lagDataSeqTxn;
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 2 HOURS");
                sqlSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
                appendViewRow(writer, "b1", "2024-09-10T10:20:00");
                writer.commit();
                lagDataSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
                promote();
                Assert.assertEquals(lagDataSeqTxn, viewState().getPendingRefreshWalSeqTxn());
                // Follow b1 with a second O3 DATA txn so WalTxnDetails does not stamp b1 with FORCE_FULL_COMMIT.
                appendViewRow(writer, "b2", "2024-09-10T10:15:00");
                writer.commit();
            }

            engine.getTableSequencerAPI().getTxnTracker(viewToken()).getMemPressureControl().setMaxBlockRowCount(1);
            testMicrosClock = () -> ++currentMicros;
            try {
                try (ApplyWal2TableJob walApplyJob = createWalApplyJob(engine)) {
                    // First apply SQL (sqlSeqTxn), stopping after one txn because table time quota is 0.
                    while (engine.readMatViewAppliedSeqTxn(viewToken()) < sqlSeqTxn) {
                        Assert.assertTrue(walApplyJob.run());
                    }
                    // Next tick applies O3 DATA(b1) into uncommitted WAL LAG without committing _txn.
                    Assert.assertTrue(walApplyJob.run());
                }

                final long committedSeqTxn = engine.readMatViewAppliedSeqTxn(viewToken());
                Assert.assertEquals(sqlSeqTxn, committedSeqTxn);
                Assert.assertTrue(committedSeqTxn < lagDataSeqTxn);
                Assert.assertEquals(sqlSeqTxn, viewState().getWalAppliedSeqTxn());
                Assert.assertTrue(viewState().getWalAppliedSeqTxn() < lagDataSeqTxn);
                Assert.assertEquals(lagDataSeqTxn, viewState().getPendingRefreshWalSeqTxn());

                // A FULL refresh must remain deferred until WAL LAG flushes past lagDataSeqTxn.
                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                drainMatViewQueue(engine);
                Assert.assertEquals(lagDataSeqTxn, viewState().getPendingRefreshWalSeqTxn());

                // Apply b2 (last WAL txn, FORCE_FULL_COMMIT), flushing LAG and unblocking FULL refresh.
                drainWalAndMatViewQueues();
                Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
                Assert.assertEquals(2, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
                assertViewRows("""
                        sym\tprice\tts
                        b2\t99.0\t2024-09-10T10:15:00.000000Z
                        b1\t99.0\t2024-09-10T10:20:00.000000Z
                        b0\t99.0\t2024-09-10T10:30:00.000000Z
                        a\t2.0\t2024-09-10T12:00:00.000000Z
                        """);
            } finally {
                testMicrosClock = defaultMicrosecondClock;
            }
        });
    }

    @Test
    public void testPromoteWindowP2SyncViewDefinitionEnqueuesTimerUpdate() throws Exception {
        // Window P2: ALTER SET REFRESH EVERY 1h applies under NoOp after hydrateMatViewStateStore.
        // Draining MatViewTimerJob before reconciliation registers only 1 timer (MANUAL);
        // reconcilePendingRefreshWal then calls syncViewDefinition which enqueues timerTask.ofUpdate,
        // increasing registeredTimerCount from 1 to 2 on the next MatViewTimerJob drain.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            demote();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH EVERY 1h START '2024-09-10T00:00:00.000000Z';");
            final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target);
            // Apply ALTER while NoOp is still installed (Window P2).
            drainWalQueue();
            install(target);

            // Drain MatViewTimerJob while viewState still holds MANUAL: addViewState's ofAdd registers 1 timer.
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            Assert.assertEquals(MatViewDefinition.REFRESH_TYPE_MANUAL, viewState().getViewDefinition().getRefreshType());
            Assert.assertEquals(1, viewState().getRegisteredTimerCount());
            Assert.assertTrue(viewState().getPendingRefreshWalSeqTxn() > 0);

            // Trigger reconcilePendingRefreshWal -> syncViewDefinition updates definition and enqueues ofUpdate.
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainMatViewQueue(engine);
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(MatViewDefinition.REFRESH_TYPE_TIMER, viewState().getViewDefinition().getRefreshType());

            drainMatViewTimerQueue(timerJob);
            Assert.assertEquals(2, viewState().getRegisteredTimerCount());
        });
    }

    @Test
    public void testReconcileFullRefreshOomFallbackOnInvalidViewRequestsPendingFullRefresh() throws Exception {
        // FULL_REFRESH reconcile _mv.s read failure + queue OOM on an invalid view must call
        // requestPendingFullRefreshReenqueue (not requestPendingIncrementalRefreshReenqueue, which skips
        // invalid views and leaves fullRefreshOwner stranded).
        final AtomicBoolean failStateRead = new AtomicBoolean();
        final StringSink stateFile = new StringSink();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (failStateRead.get() && stateFile.length() > 0 && Utf8s.endsWithAscii(name, stateFile)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            // Invalidate the view so only a FULL_REFRESH can restore validity and clear fullRefreshOwner.
            engine.getMatViewStateStore().enqueueInvalidate(viewToken(), "test invalidation");
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertTrue(viewState().isInvalid());

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                appendViewRow(writer, "b", "2024-09-10T10:20:00");
                writer.commit();
            }
            final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target);
            drainWalQueue();
            install(target);
            Assert.assertTrue(viewState().isInvalid());
            Assert.assertTrue(viewState().getPendingRefreshWalSeqTxn() > 0);

            stateFile.put(viewToken().getDirName()).put(Files.SEPARATOR).put(MatViewState.MAT_VIEW_STATE_FILE_NAME);
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            failStateRead.set(true);
            target.setOnTaskQueueAppendForTesting(() -> {
                throw new OutOfMemoryError("simulated queue growth OOM");
            });
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 0)) {
                job.run();
            }
            Assert.assertEquals(0, engine.getMetrics().healthMetrics().unhandledErrorsCount());
            Assert.assertTrue(viewState().isInvalid());
            Assert.assertTrue(viewState().isPendingInvalidation());
            Assert.assertTrue(viewState().getPendingRefreshWalSeqTxn() > 0);

            // Recover _mv.s and queue append -> reenqueueFailedPendingTasks() redelivers FULL refresh.
            failStateRead.set(false);
            target.setOnTaskQueueAppendForTesting(null);
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertFalse(viewState().isInvalid());
            Assert.assertFalse(viewState().isPendingInvalidation());
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(1, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T10:20:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testPromoteUnreadableTxnLogPartBelowBackfillSetsBarrierAndSkipsSeeding() throws Exception {
        // When TransactionLogCursor.hasNext() throws CairoException on an unreadable _txn_parts file below
        // an unapplied DATA backfill, loadMatViewUnappliedWal must treat the txn as unreadable, reset
        // candidateMaxBucketEnd (no stale-limit seeding), and record pendingRefreshWalSeqTxn = backfillSeqTxn.
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 1);
        final AtomicBoolean failPartOpen = new AtomicBoolean();
        final StringSink failingPart = new StringSink();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (failingPart.length() > 0 && Utf8s.endsWithAscii(name, failingPart)
                        && failPartOpen.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRO(name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                if (failingPart.length() > 0 && Utf8s.endsWithAscii(name, failingPart)
                        && failPartOpen.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRONoCache(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-11T12:00'), ('a', 3.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            final long olderSeqTxn;
            final long backfillSeqTxn;
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                appendViewRow(writer, "b0", "2024-09-10T17:00:00");
                writer.commit();
                olderSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
                appendViewRow(writer, "b1", "2024-09-10T18:00:00");
                writer.commit();
                backfillSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
            }

            failingPart.put(viewToken().getDirName()).put(Files.SEPARATOR).put(WalUtils.SEQ_DIR).put(Files.SEPARATOR)
                    .put(WalUtils.TXNLOG_PARTS_DIR).put(Files.SEPARATOR).put(olderSeqTxn - 1);
            final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
            failPartOpen.set(true);
            engine.hydrateMatViewStateStore(target);
            Assert.assertFalse("expected _txn_parts open failure to fire", failPartOpen.get());
            install(target);

            Assert.assertEquals(Long.MIN_VALUE, viewState().getAcceptedBackfillFrontier());
            Assert.assertEquals(Long.MIN_VALUE, viewState().getAcceptedBackfillBucketEnd());
            Assert.assertEquals(backfillSeqTxn, viewState().getPendingRefreshWalSeqTxn());

            // Once the part file is readable again, WAL applies and FULL refresh reconciles cleanly.
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            assertViewRows("""
                    sym\tprice\tts
                    b0\t99.0\t2024-09-10T17:00:00.000000Z
                    b1\t99.0\t2024-09-10T18:00:00.000000Z
                    a\t2.0\t2024-09-11T12:00:00.000000Z
                    a\t3.0\t2024-09-13T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testPromoteWindowP1ConcurrentAlterToImmediateKickstartsRefresh() throws Exception {
        // Window P1: promote a valid MANUAL DEFERRED view with unrefreshed base rows while
        // ALTER SET REFRESH IMMEDIATE applies inside createViewState. loadMatViewIntoStore must re-read
        // state.getViewDefinition() after loadMatViewUnappliedWal so it sees REFRESH_TYPE_IMMEDIATE
        // and enqueues the kickstart incremental refresh without any manual REFRESH.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            // Queue ALTER SET REFRESH IMMEDIATE (sequenced, not yet applied), then demote.
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE");
            demote();

            final AtomicBoolean appliedInP1 = new AtomicBoolean();
            final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine) {
                @Override
                public void createViewState(MatViewDefinition viewDefinition) {
                    super.createViewState(viewDefinition);
                    if (viewDefinition.getMatViewToken().equals(viewToken()) && appliedInP1.compareAndSet(false, true)) {
                        drainWalQueue();
                    }
                }
            };
            engine.hydrateMatViewStateStore(target);
            install(target);

            Assert.assertTrue("Window P1 hook must fire", appliedInP1.get());
            Assert.assertFalse(viewState().isInvalid());
            Assert.assertEquals(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, viewState().getViewDefinition().getRefreshType());

            // Drain MatViewRefreshJob without issuing any manual REFRESH: the kickstarted IMMEDIATE refresh populates rows.
            drainMatViewQueue(engine);
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T10:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testCorruptedChecksumStateFileSuspendsPreCommitWithoutOverwriting() throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-11T12:00'), ('a', 3.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();

            final java.nio.file.Path stateFile = Paths.get(
                    configuration.getDbRoot(),
                    viewToken().getDirName(),
                    MatViewState.MAT_VIEW_STATE_FILE_NAME
            );
            final byte[] corrupted = java.nio.file.Files.readAllBytes(stateFile);
            final ByteBuffer header = ByteBuffer.wrap(corrupted).order(ByteOrder.LITTLE_ENDIAN);
            final long version = header.getLong(BlockFileUtils.HEADER_VERSION_OFFSET);
            Assert.assertTrue(version >= 1);
            final long regionOffset = BlockFileUtils.HEADER_SIZE
                    + header.getLong((int) BlockFileUtils.getRegionOffsetOffset(version));
            final int checksumPos = (int) (regionOffset + BlockFileUtils.REGION_CHECKSUM_OFFSET);
            Assert.assertTrue(corrupted.length > checksumPos);
            corrupted[checksumPos] ^= 0x5A;
            java.nio.file.Files.write(stateFile, corrupted);

            // Verify ofCommitted() accepts the committed header while getCursor() rejects the bad checksum.
            try (Path p = new Path(); BlockFileReader reader = new BlockFileReader(configuration)) {
                p.of(configuration.getDbRoot()).concat(viewToken()).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME);
                Assert.assertTrue(reader.ofCommitted(p.$()));
                try {
                    reader.getCursor();
                    Assert.fail("expected checksum mismatch");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "block file checksum mismatch");
                }
            }

            insertBackfill("b", "2024-09-10T18:00:00");
            drainWalQueue();
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows("""
                    sym\tprice\tts
                    a\t2.0\t2024-09-11T12:00:00.000000Z
                    a\t3.0\t2024-09-13T12:00:00.000000Z
                    """);
            Assert.assertEquals(Long.MIN_VALUE, viewState().getPersistedBackfillFrontier());
            Assert.assertArrayEquals(corrupted, java.nio.file.Files.readAllBytes(stateFile));
        });
    }

    @Test
    public void testTransientReadFaultOnExistingStateFileSuspendsPreCommitPrimaryAndReplica() throws Exception {
        final AtomicBoolean isStateReadFailing = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (isStateReadFailing.get() && Utf8s.containsAscii(name, MatViewState.MAT_VIEW_STATE_FILE_NAME)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-11T12:00'), ('a', 3.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();

            final long baseTxn = baseTableTxn();
            final int baseId = engine.verifyTableName("base_price").getTableId();

            // Live-state primary: transient openRO failure on committed _mv.s suspends WAL before committing b.
            insertBackfill("b", "2024-09-10T18:00:00");
            isStateReadFailing.set(true);
            drainWalQueue();
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows("""
                    sym\tprice\tts
                    a\t2.0\t2024-09-11T12:00:00.000000Z
                    a\t3.0\t2024-09-13T12:00:00.000000Z
                    """);
            Assert.assertEquals(Long.MIN_VALUE, viewState().getPersistedBackfillFrontier());

            isStateReadFailing.set(false);
            final MatViewStateReader untouchedPrimary = readStateFile();
            Assert.assertEquals(baseTxn, untouchedPrimary.getLastRefreshBaseTxn());
            Assert.assertEquals(baseId, untouchedPrimary.getBaseTableId());
            Assert.assertEquals(Long.MIN_VALUE, untouchedPrimary.getBackfillFrontier());
            Assert.assertEquals(Long.MIN_VALUE, untouchedPrimary.getBackfillBucketEnd());

            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows(ROWS_WITH_BACKFILL);
            final MatViewStateReader primaryAfterResume = readStateFile();
            Assert.assertEquals(baseTxn, primaryAfterResume.getLastRefreshBaseTxn());
            Assert.assertEquals(baseId, primaryAfterResume.getBaseTableId());
            assertBackfillRecords(primaryAfterResume);

            // Demoted replica (NoOpMatViewStateStore): transient openRO failure suspends WAL before committing b2.
            insertBackfill("b2", "2024-09-11T05:00:00");
            demote();
            isStateReadFailing.set(true);
            drainWalQueue();
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows(ROWS_WITH_BACKFILL);

            isStateReadFailing.set(false);
            final MatViewStateReader untouchedReplica = readStateFile();
            Assert.assertEquals(baseTxn, untouchedReplica.getLastRefreshBaseTxn());
            Assert.assertEquals(baseId, untouchedReplica.getBaseTableId());
            assertBackfillRecords(untouchedReplica);

            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(viewToken()));
            final MatViewStateReader replicaAfterResume = readStateFile();
            Assert.assertEquals(baseTxn, replicaAfterResume.getLastRefreshBaseTxn());
            Assert.assertEquals(baseId, replicaAfterResume.getBaseTableId());
            Assert.assertEquals(ts("2024-09-13T06:00:00"), replicaAfterResume.getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-11T06:00:00"), replicaAfterResume.getBackfillBucketEnd());

            promote();
            refreshFullBehindOldClock();
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T18:00:00.000000Z
                    b2\t99.0\t2024-09-11T05:00:00.000000Z
                    a\t2.0\t2024-09-11T12:00:00.000000Z
                    a\t3.0\t2024-09-13T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testTransientReadFaultOnInvalidatedStateFilePreservesAllFields() throws Exception {
        final AtomicBoolean isStateReadFailing = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (isStateReadFailing.get() && Utf8s.containsAscii(name, MatViewState.MAT_VIEW_STATE_FILE_NAME)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-11T12:00'), ('a', 3.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();

            final long baseTxn = baseTableTxn();
            final int baseId = engine.verifyTableName("base_price").getTableId();
            final long refreshTs = parseFloorPartialTimestamp("2024-09-13T12:30:00.000000Z");
            final long periodHi = ts("2024-09-13T12:00:00");
            final LongList intervals = new LongList();
            intervals.add(ts("2024-09-11T12:00:00"), ts("2024-09-13T12:00:00"));
            final long intervalsBaseTxn = baseTxn + 1;
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                writer.resetMatViewState(
                        baseTxn,
                        refreshTs,
                        true,
                        "base table altered",
                        periodHi,
                        intervals,
                        intervalsBaseTxn,
                        baseId,
                        "backlog lost"
                );
            }
            drainWalQueue();

            insertBackfill("b", "2024-09-10T18:00:00");
            isStateReadFailing.set(true);
            drainWalQueue();
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows("""
                    sym\tprice\tts
                    a\t2.0\t2024-09-11T12:00:00.000000Z
                    a\t3.0\t2024-09-13T12:00:00.000000Z
                    """);

            isStateReadFailing.set(false);
            final MatViewStateReader untouched = readStateFile();
            Assert.assertTrue(untouched.isInvalid());
            TestUtils.assertEquals("base table altered", untouched.getInvalidationReason());
            Assert.assertEquals(baseTxn, untouched.getLastRefreshBaseTxn());
            Assert.assertEquals(refreshTs, untouched.getLastRefreshTimestampUs());
            Assert.assertEquals(periodHi, untouched.getLastPeriodHi());
            TestUtils.assertEquals(intervals, untouched.getRefreshIntervals());
            Assert.assertEquals(intervalsBaseTxn, untouched.getRefreshIntervalsBaseTxn());
            Assert.assertEquals(baseId, untouched.getBaseTableId());
            TestUtils.assertEquals("backlog lost", untouched.getBacklogLostReason());
            Assert.assertEquals(Long.MIN_VALUE, untouched.getBackfillFrontier());
            Assert.assertEquals(Long.MIN_VALUE, untouched.getBackfillBucketEnd());

            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows(ROWS_WITH_BACKFILL);

            final MatViewStateReader resumed = readStateFile();
            Assert.assertTrue(resumed.isInvalid());
            TestUtils.assertEquals("base table altered", resumed.getInvalidationReason());
            Assert.assertEquals(baseTxn, resumed.getLastRefreshBaseTxn());
            Assert.assertEquals(refreshTs, resumed.getLastRefreshTimestampUs());
            Assert.assertEquals(periodHi, resumed.getLastPeriodHi());
            TestUtils.assertEquals(intervals, resumed.getRefreshIntervals());
            Assert.assertEquals(intervalsBaseTxn, resumed.getRefreshIntervalsBaseTxn());
            Assert.assertEquals(baseId, resumed.getBaseTableId());
            TestUtils.assertEquals("backlog lost", resumed.getBacklogLostReason());
            assertBackfillRecords(resumed);
        });
    }

    @Test
    public void testTransientReadFaultOnPostCommitPersistIsCaughtWithoutSuspendingWal() throws Exception {
        final AtomicBoolean isStateReadFailing = new AtomicBoolean();
        final AtomicInteger readFaultCount = new AtomicInteger();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (isStateReadFailing.get() && Utf8s.containsAscii(name, MatViewState.MAT_VIEW_STATE_FILE_NAME)) {
                    readFaultCount.incrementAndGet();
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-11T12:00'), ('a', 3.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            final long baseTxn = baseTableTxn();

            final long t0 = ts("2024-09-10T18:00:00");
            final long t1 = ts("2024-09-10T19:00:00");
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                appendViewRow(writer, "r1", "2024-09-10T18:10:00");
                writer.commitWithParams(t0, t1, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);
                appendViewRow(writer, "b", "2024-09-10T18:20:00");
                writer.commit();
                appendViewRow(writer, "r2", "2024-09-10T18:30:00");
                writer.commitWithParams(t0, t1, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);
            }

            // Batch starts with DATA+REPLACE_RANGE, so pre-commit persist is skipped and only post-commit runs.
            // The post-commit catch handles the CairoException without suspending the WAL.
            isStateReadFailing.set(true);
            drainWalQueue();
            Assert.assertTrue("expected post-commit _mv.s read fault to fire", readFaultCount.get() >= 1);
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows("""
                    sym\tprice\tts
                    r2\t99.0\t2024-09-10T18:30:00.000000Z
                    a\t2.0\t2024-09-11T12:00:00.000000Z
                    a\t3.0\t2024-09-13T12:00:00.000000Z
                    """);

            isStateReadFailing.set(false);
            final MatViewStateReader untouched = readStateFile();
            Assert.assertEquals(baseTxn, untouched.getLastRefreshBaseTxn());
            Assert.assertEquals(Long.MIN_VALUE, untouched.getBackfillFrontier());
            Assert.assertEquals(Long.MIN_VALUE, untouched.getBackfillBucketEnd());

            // Subsequent backfill on the healthy view persists cleanly.
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                appendViewRow(writer, "b2", "2024-09-11T05:00:00");
                writer.commit();
            }
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(viewToken()));
            final MatViewStateReader afterHealthyBackfill = readStateFile();
            Assert.assertEquals(baseTxn, afterHealthyBackfill.getLastRefreshBaseTxn());
            Assert.assertEquals(ts("2024-09-13T06:00:00"), afterHealthyBackfill.getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-11T06:00:00"), afterHealthyBackfill.getBackfillBucketEnd());
        });
    }

    @Test
    public void testTruncatedHeaderStateFileSuspendsPreCommitWithoutOverwriting() throws Exception {
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-11T12:00'), ('a', 3.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();

            final java.nio.file.Path stateFile = Paths.get(
                    configuration.getDbRoot(),
                    viewToken().getDirName(),
                    MatViewState.MAT_VIEW_STATE_FILE_NAME
            );
            final byte[] original = java.nio.file.Files.readAllBytes(stateFile);
            final byte[] truncated = Arrays.copyOf(original, 16);
            java.nio.file.Files.write(stateFile, truncated);

            insertBackfill("b", "2024-09-10T18:00:00");
            drainWalQueue();
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows("""
                    sym\tprice\tts
                    a\t2.0\t2024-09-11T12:00:00.000000Z
                    a\t3.0\t2024-09-13T12:00:00.000000Z
                    """);
            Assert.assertEquals(Long.MIN_VALUE, viewState().getPersistedBackfillFrontier());
            Assert.assertArrayEquals(truncated, java.nio.file.Files.readAllBytes(stateFile));
        });
    }

    @Test
    public void testVersionZeroStateFileFromMmapFaultSelfHealsOnResumeWal() throws Exception {
        final AtomicBoolean isStateMmapFailing = new AtomicBoolean();
        final AtomicLong stateFd = new AtomicLong(-1);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (isStateMmapFailing.get() && fd == stateFd.get()) {
                    return -1;
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (Utf8s.containsAscii(name, MatViewState.MAT_VIEW_STATE_FILE_NAME)) {
                    stateFd.set(fd);
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-11T12:00'), ('a', 3.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED PERIOD (LENGTH 1h) AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");
            insertBackfill("b", "2024-09-10T18:00:00");

            // First backfill attempt fails mmap() after allocate() extends _mv.s with version == 0.
            isStateMmapFailing.set(true);
            drainWalQueue();
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows("sym\tprice\tts\n");
            Assert.assertEquals(Long.MIN_VALUE, viewState().getPersistedBackfillFrontier());
            try (Path p = new Path(); BlockFileReader reader = new BlockFileReader(configuration)) {
                p.of(configuration.getDbRoot()).concat(viewToken()).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME);
                Assert.assertTrue(ff.exists(p.$()));
                Assert.assertTrue(ff.length(p.$()) >= BlockFileUtils.HEADER_SIZE);
                Assert.assertFalse(reader.ofCommitted(p.$()));
            }

            // Fault clears: RESUME WAL treats the uncommitted version == 0 _mv.s as absent and persists the frontier.
            isStateMmapFailing.set(false);
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T18:00:00.000000Z
                    """);
            assertBackfillRecords(readStateFile());
            Assert.assertEquals(ts("2024-09-12T19:00:00"), viewState().getPersistedBackfillFrontier());
            Assert.assertEquals(ts("2024-09-10T19:00:00"), viewState().getPersistedBackfillBucketEnd());

            restartEngine((restarted, restartedContext) -> {
                final MatViewState restartedState = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName("price_1h"));
                Assert.assertNotNull(restartedState);
                Assert.assertEquals(ts("2024-09-12T19:00:00"), restartedState.getBackfillFrontier());
                Assert.assertEquals(ts("2024-09-10T19:00:00"), restartedState.getBackfillBucketEnd());
                setClock("2024-09-11T13:30:00");
                restarted.execute("REFRESH MATERIALIZED VIEW price_1h FULL", restartedContext);
                drainMatViewQueue(restarted);
                drainWalQueue(restarted);
                assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").withEngine(restarted).withContext(restartedContext).noLeakCheck().expectSize().returns(replaceTs("""
                        sym\tprice\tts
                        b\t99.0\t2024-09-10T18:00:00.000000Z
                        a\t2.0\t2024-09-11T12:00:00.000000Z
                        """));
            });
        });
    }

    @Test
    public void testZeroByteStateFileFromAllocateFaultSelfHealsOnResumeWal() throws Exception {
        final AtomicBoolean isStateAllocateFailing = new AtomicBoolean();
        final AtomicLong stateFd = new AtomicLong(-1);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean allocate(long fd, long size) {
                if (isStateAllocateFailing.get() && fd == stateFd.get()) {
                    return false;
                }
                return super.allocate(fd, size);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (Utf8s.containsAscii(name, MatViewState.MAT_VIEW_STATE_FILE_NAME)) {
                    stateFd.set(fd);
                }
                return fd;
            }
        };
        assertMemoryLeak(ff, () -> {
            createViewWithAcceptedBackfill();

            // First backfill attempt fails allocate() after openRW() creates a 0-byte _mv.s.
            isStateAllocateFailing.set(true);
            drainWalQueue();
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows("sym\tprice\tts\n");
            Assert.assertEquals(Long.MIN_VALUE, viewState().getPersistedBackfillFrontier());
            try (Path p = new Path()) {
                p.of(configuration.getDbRoot()).concat(viewToken()).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME);
                Assert.assertTrue(ff.exists(p.$()));
                Assert.assertEquals(0, ff.length(p.$()));
            }

            // Fault clears: RESUME WAL overwrites the uncommitted 0-byte _mv.s and persists b's frontier.
            isStateAllocateFailing.set(false);
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(viewToken()));
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T18:00:00.000000Z
                    """);
            assertBackfillRecords(readStateFile());
            Assert.assertEquals(ts("2024-09-12T19:00:00"), viewState().getPersistedBackfillFrontier());
            Assert.assertEquals(ts("2024-09-10T19:00:00"), viewState().getPersistedBackfillBucketEnd());

            // Subsequent backfill advances both frontier and bucket end monotonically.
            insertBackfill("b2", "2024-09-11T05:00:00");
            drainWalQueue();
            assertStateFileRecords(ts("2024-09-13T06:00:00"), ts("2024-09-11T06:00:00"));

            // After a limit shrink, a higher backfill raises bucket end alone while keeping the higher frontier.
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            insertBackfill("b3", "2024-09-11T08:00:00");
            drainWalQueue();
            assertStateFileRecords(ts("2024-09-13T06:00:00"), ts("2024-09-11T09:00:00"));

            restartEngine((restarted, restartedContext) -> {
                final MatViewState restartedState = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName("price_1h"));
                Assert.assertNotNull(restartedState);
                Assert.assertEquals(ts("2024-09-13T06:00:00"), restartedState.getBackfillFrontier());
                Assert.assertEquals(ts("2024-09-11T09:00:00"), restartedState.getBackfillBucketEnd());
                // Under 1h limit, effectiveAnchor = max(clock 09-10T12:00, backfillFrontier 09-13T06:00) = 09-13T06:00,
                // so the frozen boundary is max(09-13T05:00, backfillBucketEnd 09-11T09:00) = 09-13T05:00: b, b2, b3
                // stay protected, a@09-10T12:00 and a@09-11T12:00 remain in the frozen zone, and a@09-13T12:00 refreshes.
                setClock("2024-09-10T12:00:00");
                restarted.execute("REFRESH MATERIALIZED VIEW price_1h FULL", restartedContext);
                drainMatViewQueue(restarted);
                drainWalQueue(restarted);
                assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").withEngine(restarted).withContext(restartedContext).noLeakCheck().expectSize().returns(replaceTs("""
                        sym\tprice\tts
                        b\t99.0\t2024-09-10T18:00:00.000000Z
                        b2\t99.0\t2024-09-11T05:00:00.000000Z
                        b3\t99.0\t2024-09-11T08:00:00.000000Z
                        a\t3.0\t2024-09-13T12:00:00.000000Z
                        """));
            });
        });
    }

    @Test
    public void testBootNonZeroLimitSingleUnreadableBackfillDefersAndPreservesBackfill() throws Exception {
        // Boot on a REFRESH LIMIT 1 HOUR view whose only unapplied WAL txn is a single unreadable DATA(backfill):
        // loadMatViewUnappliedWal() observes WalTxnType.NONE with newestBackfillSeqTxn == -1 and hasPriorUnread == false,
        // so refreshLimitHoursOrMonths != 0 sets pendingRefreshWalSeqTxn = backfillSeqTxn and defers FULL refresh
        // until the backfill applies.
        final AtomicBoolean failBackfillOnce = new AtomicBoolean();
        final AtomicReference<String> backfillSuffix = new AtomicReference<>();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                final String target = backfillSuffix.get();
                if (target != null && Utf8s.endsWithAscii(name, target) && failBackfillOnce.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            final long appliedSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
            insertBackfill("b", "2024-09-10T10:20:00");
            final long backfillSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
            Assert.assertEquals(appliedSeqTxn + 1, backfillSeqTxn);

            backfillSuffix.set(eventFileSuffixForSeqTxn(backfillSeqTxn));
            failBackfillOnce.set(true);

            restartEngine((restarted, context) -> {
                Assert.assertFalse(failBackfillOnce.get());
                final TableToken token = restarted.verifyTableName("price_1h");
                final MatViewState state = restarted.getMatViewStateStore().getViewState(token);
                Assert.assertNotNull(state);
                Assert.assertEquals(1, state.getViewDefinition().getRefreshLimitHoursOrMonths());
                Assert.assertEquals(backfillSeqTxn, state.getPendingRefreshWalSeqTxn());
                Assert.assertEquals(Long.MIN_VALUE, state.getAcceptedBackfillFrontier());

                // Move the clock behind b's bucket so a premature FULL refresh would overwrite b.
                setClock("2024-09-10T10:30:00");
                restarted.execute("REFRESH MATERIALIZED VIEW price_1h FULL", context);
                drainMatViewQueue(restarted);
                Assert.assertNotNull(state.getPendingFullRefreshOwnerForTesting());
                Assert.assertEquals(backfillSeqTxn, restarted.getTableSequencerAPI().lastTxn(token));

                drainWalQueue(restarted);
                drainMatViewQueue(restarted);
                drainWalQueue(restarted);
                Assert.assertEquals(-1, state.getPendingRefreshWalSeqTxn());
                Assert.assertNull(state.getPendingFullRefreshOwnerForTesting());
                Assert.assertEquals(1, state.getViewDefinition().getRefreshLimitHoursOrMonths());
                Assert.assertEquals(ts("2024-09-10T12:00:00"), state.getBackfillFrontier());
                assertQuery("price_1h ORDER BY ts, sym").withEngine(restarted).withContext(context)
                        .timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                                sym\tprice\tts
                                b\t99.0\t2024-09-10T10:20:00.000000Z
                                a\t2.0\t2024-09-10T12:00:00.000000Z
                                """));
            });
        });
    }

    @Test
    public void testBootZeroLimitSingleUnreadableAboveDefinitionSetsNoRefreshWalBarrier() throws Exception {
        // Boot on a REFRESH LIMIT == 0 view with [DATA(REPLACE_RANGE), MAT_VIEW_DEFINITION, unreadable MAT_VIEW_INVALIDATE]:
        // walk continues past MAT_VIEW_DEFINITION because unreadSeqTxn >= 0, finds no SQL or second unreadable below,
        // and leaves pendingRefreshWalSeqTxn == -1 while still recording pendingDefinitionSeqTxn and pendingRefreshLimitSeqTxn.
        final AtomicBoolean failInvOnce = new AtomicBoolean();
        final AtomicReference<String> invSuffix = new AtomicReference<>();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                final String target = invSuffix.get();
                if (target != null && Utf8s.endsWithAscii(name, target) && failInvOnce.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            final long defSeqTxn;
            final long invSeqTxn;
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                final long rowTs = ts("2024-09-10T12:00:00");
                final TableWriter.Row row = writer.newRow(rowTs);
                row.putSym(0, "a");
                row.putDouble(1, 2.0);
                row.append();
                writer.commitWithParams(rowTs, ts("2024-09-10T13:00:00"), WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);
                writer.rollSegment();
                defSeqTxn = writer.appendMatViewDefinition("base_price", VIEW_SQL, false, MatViewState.BASE_TABLE_ID_UNKNOWN, 0);
                writer.rollSegment();
                writer.resetMatViewState(1, 77, true, "test invalidation", Numbers.LONG_NULL, null, -1, 12_345);
                invSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
            }
            Assert.assertEquals(defSeqTxn + 1, invSeqTxn);
            final String defFile = eventFileSuffixForSeqTxn(defSeqTxn);
            final String invFile = eventFileSuffixForSeqTxn(invSeqTxn);
            Assert.assertNotEquals(defFile, invFile);
            invSuffix.set(invFile);
            failInvOnce.set(true);

            restartEngine((restarted, context) -> {
                Assert.assertFalse(failInvOnce.get());
                final MatViewState state = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName("price_1h"));
                Assert.assertNotNull(state);
                Assert.assertEquals(defSeqTxn, state.getPendingDefinitionSeqTxn());
                Assert.assertEquals(-1, state.getPendingRefreshWalSeqTxn());
                Assert.assertTrue(state.isBackfillOpening());
            });
        });
    }

    @Test
    public void testBootZeroLimitSqlBelowDefinitionAndUnreadableBackfillDefersAndPreservesBackfill() throws Exception {
        // Boot on a REFRESH LIMIT == 0 view with [SQL(0->1h), MAT_VIEW_DEFINITION, unreadable DATA(backfill)]:
        // walk must not break early at MAT_VIEW_DEFINITION when unreadSeqTxn >= 0; hitting SQL below folds
        // unreadSeqTxn into pendingRefreshWalSeqTxn so the backfill survives after recovery.
        final AtomicBoolean failBackfillOnce = new AtomicBoolean();
        final AtomicReference<String> backfillSuffix = new AtomicReference<>();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                final String target = backfillSuffix.get();
                if (target != null && Utf8s.endsWithAscii(name, target) && failBackfillOnce.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            final long sqlSeqTxn;
            final long defSeqTxn;
            final long backfillSeqTxn;
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                sqlSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
                defSeqTxn = writer.appendMatViewDefinition("base_price", VIEW_SQL, false, MatViewState.BASE_TABLE_ID_UNKNOWN, 0);
                writer.rollSegment();
                appendViewRow(writer, "b", "2024-09-10T10:20:00");
                writer.commit();
                backfillSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
            }
            final String sqlFile = eventFileSuffixForSeqTxn(sqlSeqTxn);
            final String defFile = eventFileSuffixForSeqTxn(defSeqTxn);
            final String backfillFile = eventFileSuffixForSeqTxn(backfillSeqTxn);
            Assert.assertNotEquals(sqlFile, defFile);
            Assert.assertNotEquals(defFile, backfillFile);
            Assert.assertNotEquals(sqlFile, backfillFile);
            backfillSuffix.set(backfillFile);
            failBackfillOnce.set(true);

            restartEngine((restarted, context) -> {
                Assert.assertFalse(failBackfillOnce.get());
                final TableToken token = restarted.verifyTableName("price_1h");
                final MatViewState state = restarted.getMatViewStateStore().getViewState(token);
                Assert.assertNotNull(state);
                Assert.assertEquals(defSeqTxn, state.getPendingDefinitionSeqTxn());
                Assert.assertEquals(backfillSeqTxn, state.getPendingRefreshWalSeqTxn());
                Assert.assertEquals(Long.MIN_VALUE, state.getAcceptedBackfillFrontier());

                restarted.getMatViewStateStore().enqueueFullRefresh(token);
                drainMatViewQueue(restarted);
                Assert.assertNotNull(state.getPendingFullRefreshOwnerForTesting());
                Assert.assertEquals(backfillSeqTxn, restarted.getTableSequencerAPI().lastTxn(token));

                drainWalQueue(restarted);
                drainMatViewQueue(restarted);
                drainWalQueue(restarted);
                Assert.assertFalse(state.isDefinitionPending());
                Assert.assertEquals(-1, state.getPendingRefreshWalSeqTxn());
                Assert.assertNull(state.getPendingFullRefreshOwnerForTesting());
                Assert.assertEquals(1, state.getViewDefinition().getRefreshLimitHoursOrMonths());
                Assert.assertEquals(ts("2024-09-10T12:00:00"), state.getBackfillFrontier());
                assertQuery("price_1h ORDER BY ts, sym").withEngine(restarted).withContext(context)
                        .timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                                sym\tprice\tts
                                b\t99.0\t2024-09-10T10:20:00.000000Z
                                a\t2.0\t2024-09-10T12:00:00.000000Z
                                """));
            });
        });
    }

    @Test
    public void testBootZeroLimitSqlThenUnreadableBackfillDefersAndPreservesBackfill() throws Exception {
        // Boot on a REFRESH LIMIT == 0 view with [SQL(0->1h), unreadable DATA(backfill)]:
        // the single NONE above SQL does not set the barrier, then SQL folds unreadSeqTxn so the barrier
        // covers the trailing unreadable backfill (not just sqlSeqTxn).
        final AtomicBoolean failBackfillOnce = new AtomicBoolean();
        final AtomicReference<String> backfillSuffix = new AtomicReference<>();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                final String target = backfillSuffix.get();
                if (target != null && Utf8s.endsWithAscii(name, target) && failBackfillOnce.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            final long sqlSeqTxn;
            final long backfillSeqTxn;
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                sqlSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
                appendViewRow(writer, "b", "2024-09-10T10:20:00");
                writer.commit();
                backfillSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
            }
            Assert.assertNotEquals(eventFileSuffixForSeqTxn(sqlSeqTxn), eventFileSuffixForSeqTxn(backfillSeqTxn));
            backfillSuffix.set(eventFileSuffixForSeqTxn(backfillSeqTxn));
            failBackfillOnce.set(true);

            restartEngine((restarted, context) -> {
                Assert.assertFalse(failBackfillOnce.get());
                final TableToken token = restarted.verifyTableName("price_1h");
                final MatViewState state = restarted.getMatViewStateStore().getViewState(token);
                Assert.assertNotNull(state);
                Assert.assertEquals(backfillSeqTxn, state.getPendingRefreshWalSeqTxn());
                Assert.assertEquals(Long.MIN_VALUE, state.getAcceptedBackfillFrontier());

                restarted.execute("REFRESH MATERIALIZED VIEW price_1h FULL", context);
                drainMatViewQueue(restarted);
                Assert.assertNotNull(state.getPendingFullRefreshOwnerForTesting());
                Assert.assertEquals(backfillSeqTxn, restarted.getTableSequencerAPI().lastTxn(token));

                drainWalQueue(restarted);
                drainMatViewQueue(restarted);
                drainWalQueue(restarted);
                Assert.assertEquals(-1, state.getPendingRefreshWalSeqTxn());
                Assert.assertNull(state.getPendingFullRefreshOwnerForTesting());
                Assert.assertEquals(1, state.getViewDefinition().getRefreshLimitHoursOrMonths());
                Assert.assertEquals(ts("2024-09-10T12:00:00"), state.getBackfillFrontier());
                assertQuery("price_1h ORDER BY ts, sym").withEngine(restarted).withContext(context)
                        .timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                                sym\tprice\tts
                                b\t99.0\t2024-09-10T10:20:00.000000Z
                                a\t2.0\t2024-09-10T12:00:00.000000Z
                                """));
            });
        });
    }

    @Test
    public void testBootZeroLimitTwoUnreadableRecordsDefersAndPreservesBackfill() throws Exception {
        // Boot on a REFRESH LIMIT == 0 view with [unreadable SQL(0->1h), unreadable DATA(backfill)]:
        // the second NONE observes hasPriorUnread == true and sets pendingRefreshWalSeqTxn = backfillSeqTxn.
        final AtomicBoolean failSqlOnce = new AtomicBoolean();
        final AtomicBoolean failBackfillOnce = new AtomicBoolean();
        final AtomicReference<String> sqlSuffix = new AtomicReference<>();
        final AtomicReference<String> backfillSuffix = new AtomicReference<>();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                final String s = sqlSuffix.get();
                if (s != null && Utf8s.endsWithAscii(name, s) && failSqlOnce.compareAndSet(true, false)) {
                    return -1;
                }
                final String b = backfillSuffix.get();
                if (b != null && Utf8s.endsWithAscii(name, b) && failBackfillOnce.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            final long sqlSeqTxn;
            final long backfillSeqTxn;
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                sqlSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
                appendViewRow(writer, "b", "2024-09-10T10:20:00");
                writer.commit();
                backfillSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
            }
            final String sqlFile = eventFileSuffixForSeqTxn(sqlSeqTxn);
            final String backfillFile = eventFileSuffixForSeqTxn(backfillSeqTxn);
            Assert.assertNotEquals(sqlFile, backfillFile);
            sqlSuffix.set(sqlFile);
            backfillSuffix.set(backfillFile);
            failSqlOnce.set(true);
            failBackfillOnce.set(true);

            restartEngine((restarted, context) -> {
                Assert.assertFalse(failSqlOnce.get());
                Assert.assertFalse(failBackfillOnce.get());
                final TableToken token = restarted.verifyTableName("price_1h");
                final MatViewState state = restarted.getMatViewStateStore().getViewState(token);
                Assert.assertNotNull(state);
                Assert.assertEquals(backfillSeqTxn, state.getPendingRefreshWalSeqTxn());
                Assert.assertEquals(Long.MIN_VALUE, state.getAcceptedBackfillFrontier());

                restarted.execute("REFRESH MATERIALIZED VIEW price_1h FULL", context);
                drainMatViewQueue(restarted);
                Assert.assertNotNull(state.getPendingFullRefreshOwnerForTesting());
                Assert.assertEquals(backfillSeqTxn, restarted.getTableSequencerAPI().lastTxn(token));

                drainWalQueue(restarted);
                drainMatViewQueue(restarted);
                drainWalQueue(restarted);
                Assert.assertEquals(-1, state.getPendingRefreshWalSeqTxn());
                Assert.assertNull(state.getPendingFullRefreshOwnerForTesting());
                Assert.assertEquals(1, state.getViewDefinition().getRefreshLimitHoursOrMonths());
                Assert.assertEquals(ts("2024-09-10T12:00:00"), state.getBackfillFrontier());
                assertQuery("price_1h ORDER BY ts, sym").withEngine(restarted).withContext(context)
                        .timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                                sym\tprice\tts
                                b\t99.0\t2024-09-10T10:20:00.000000Z
                                a\t2.0\t2024-09-10T12:00:00.000000Z
                                """));
            });
        });
    }

    @Test
    public void testBootZeroLimitUnreadableSqlBelowDefinitionAndUnreadableBackfillDefersAndPreservesBackfill() throws Exception {
        // Boot on a REFRESH LIMIT == 0 view with [unreadable SQL(0->1h), MAT_VIEW_DEFINITION, unreadable DATA(backfill)]:
        // covers hasPriorUnread == true with hasPendingDefinition == true across MAT_VIEW_DEFINITION.
        final AtomicBoolean failSqlOnce = new AtomicBoolean();
        final AtomicBoolean failBackfillOnce = new AtomicBoolean();
        final AtomicReference<String> sqlSuffix = new AtomicReference<>();
        final AtomicReference<String> backfillSuffix = new AtomicReference<>();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                final String s = sqlSuffix.get();
                if (s != null && Utf8s.endsWithAscii(name, s) && failSqlOnce.compareAndSet(true, false)) {
                    return -1;
                }
                final String b = backfillSuffix.get();
                if (b != null && Utf8s.endsWithAscii(name, b) && failBackfillOnce.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            final long sqlSeqTxn;
            final long defSeqTxn;
            final long backfillSeqTxn;
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                sqlSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
                defSeqTxn = writer.appendMatViewDefinition("base_price", VIEW_SQL, false, MatViewState.BASE_TABLE_ID_UNKNOWN, 0);
                writer.rollSegment();
                appendViewRow(writer, "b", "2024-09-10T10:20:00");
                writer.commit();
                backfillSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
            }
            final String sqlFile = eventFileSuffixForSeqTxn(sqlSeqTxn);
            final String defFile = eventFileSuffixForSeqTxn(defSeqTxn);
            final String backfillFile = eventFileSuffixForSeqTxn(backfillSeqTxn);
            Assert.assertNotEquals(sqlFile, defFile);
            Assert.assertNotEquals(defFile, backfillFile);
            Assert.assertNotEquals(sqlFile, backfillFile);
            sqlSuffix.set(sqlFile);
            backfillSuffix.set(backfillFile);
            failSqlOnce.set(true);
            failBackfillOnce.set(true);

            restartEngine((restarted, context) -> {
                Assert.assertFalse(failSqlOnce.get());
                Assert.assertFalse(failBackfillOnce.get());
                final TableToken token = restarted.verifyTableName("price_1h");
                final MatViewState state = restarted.getMatViewStateStore().getViewState(token);
                Assert.assertNotNull(state);
                Assert.assertEquals(defSeqTxn, state.getPendingDefinitionSeqTxn());
                Assert.assertEquals(backfillSeqTxn, state.getPendingRefreshWalSeqTxn());
                Assert.assertEquals(Long.MIN_VALUE, state.getAcceptedBackfillFrontier());

                restarted.getMatViewStateStore().enqueueFullRefresh(token);
                drainMatViewQueue(restarted);
                Assert.assertNotNull(state.getPendingFullRefreshOwnerForTesting());
                Assert.assertEquals(backfillSeqTxn, restarted.getTableSequencerAPI().lastTxn(token));

                drainWalQueue(restarted);
                drainMatViewQueue(restarted);
                drainWalQueue(restarted);
                Assert.assertFalse(state.isDefinitionPending());
                Assert.assertEquals(-1, state.getPendingRefreshWalSeqTxn());
                Assert.assertNull(state.getPendingFullRefreshOwnerForTesting());
                Assert.assertEquals(1, state.getViewDefinition().getRefreshLimitHoursOrMonths());
                Assert.assertEquals(ts("2024-09-10T12:00:00"), state.getBackfillFrontier());
                assertQuery("price_1h ORDER BY ts, sym").withEngine(restarted).withContext(context)
                        .timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                                sym\tprice\tts
                                b\t99.0\t2024-09-10T10:20:00.000000Z
                                a\t2.0\t2024-09-10T12:00:00.000000Z
                                """));
            });
        });
    }

    @Test
    public void testBootZeroLimitUnreadableSqlBelowReadableBackfillDefersAndPreservesBackfill() throws Exception {
        // Boot on a REFRESH LIMIT == 0 view with [unreadable SQL(0->1h), readable DATA(backfill)]:
        // the backward walk records newestBackfillSeqTxn on DATA, then NONE sees newestBackfillSeqTxn > -1
        // and sets pendingRefreshWalSeqTxn = backfillSeqTxn.
        final AtomicBoolean failSqlOnce = new AtomicBoolean();
        final AtomicReference<String> sqlSuffix = new AtomicReference<>();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                final String target = sqlSuffix.get();
                if (target != null && Utf8s.endsWithAscii(name, target) && failSqlOnce.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            final long sqlSeqTxn;
            final long backfillSeqTxn;
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                sqlSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
                appendViewRow(writer, "b", "2024-09-10T10:20:00");
                writer.commit();
                backfillSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
            }
            final String sqlFile = eventFileSuffixForSeqTxn(sqlSeqTxn);
            Assert.assertNotEquals(sqlFile, eventFileSuffixForSeqTxn(backfillSeqTxn));
            sqlSuffix.set(sqlFile);
            failSqlOnce.set(true);

            restartEngine((restarted, context) -> {
                Assert.assertFalse(failSqlOnce.get());
                final TableToken token = restarted.verifyTableName("price_1h");
                final MatViewState state = restarted.getMatViewStateStore().getViewState(token);
                Assert.assertNotNull(state);
                Assert.assertEquals(backfillSeqTxn, state.getPendingRefreshWalSeqTxn());
                Assert.assertEquals(Long.MIN_VALUE, state.getAcceptedBackfillFrontier());

                restarted.execute("REFRESH MATERIALIZED VIEW price_1h FULL", context);
                drainMatViewQueue(restarted);
                Assert.assertNotNull(state.getPendingFullRefreshOwnerForTesting());
                Assert.assertEquals(backfillSeqTxn, restarted.getTableSequencerAPI().lastTxn(token));

                drainWalQueue(restarted);
                drainMatViewQueue(restarted);
                drainWalQueue(restarted);
                Assert.assertEquals(-1, state.getPendingRefreshWalSeqTxn());
                Assert.assertNull(state.getPendingFullRefreshOwnerForTesting());
                Assert.assertEquals(1, state.getViewDefinition().getRefreshLimitHoursOrMonths());
                Assert.assertEquals(ts("2024-09-10T12:00:00"), state.getBackfillFrontier());
                assertQuery("price_1h ORDER BY ts, sym").withEngine(restarted).withContext(context)
                        .timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                                sym\tprice\tts
                                b\t99.0\t2024-09-10T10:20:00.000000Z
                                a\t2.0\t2024-09-10T12:00:00.000000Z
                                """));
            });
        });
    }

    @Test
    public void testPromoteZeroLimitConcurrentSqlApplyPurgeAndTrailingBackfillSyncsDefinition() throws Exception {
        // Concurrency test on promote (isRecordingPendingDefinition == false) for a REFRESH LIMIT == 0 view:
        // while hydrateMatViewStateStore pauses at openRO of the single unapplied SQL(SET REFRESH LIMIT 1 HOUR),
        // a worker commits a trailing frozen-zone backfill, applies both transactions against NoOpMatViewStateStore
        // (updating dependentViewGraph and _mv.s while dropping store definition update), and removes SQL's _event
        // file so hydrate observes a single WalTxnType.NONE. Promote must still set pendingRefreshWalSeqTxn so
        // reconcilePendingRefreshWal syncs state.viewDefinition to 1 HOUR, preserves the backfill, and accepts new ones.
        final AtomicBoolean pauseOnce = new AtomicBoolean();
        final AtomicReference<String> sqlSuffix = new AtomicReference<>();
        final AtomicReference<Thread> hydrateThreadRef = new AtomicReference<>();
        final CountDownLatch hydrateAtEventOpen = new CountDownLatch(1);
        final CountDownLatch workerDone = new CountDownLatch(1);
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                final String target = sqlSuffix.get();
                if (target != null
                        && Thread.currentThread() == hydrateThreadRef.get()
                        && Utf8s.endsWithAscii(name, target)
                        && pauseOnce.compareAndSet(true, false)) {
                    hydrateAtEventOpen.countDown();
                    try {
                        Assert.assertTrue("timed out waiting for worker", workerDone.await(30, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    }
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            demote();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            final long sqlSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
            final String sqlFile = eventFileSuffixForSeqTxn(sqlSeqTxn);
            sqlSuffix.set(sqlFile);

            final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
            final AtomicReference<Throwable> workerError = new AtomicReference<>();
            final AtomicReference<Throwable> hydrateError = new AtomicReference<>();

            final Thread worker = new Thread(() -> {
                try {
                    Assert.assertTrue("timed out waiting for hydrate", hydrateAtEventOpen.await(30, TimeUnit.SECONDS));
                    // Commit a trailing frozen-zone backfill in a new segment after hydrate read lastTxn == sqlSeqTxn.
                    try (WalWriter writer = engine.getWalWriter(viewToken())) {
                        writer.rollSegment();
                        appendViewRow(writer, "b", "2024-09-10T10:20:00");
                        writer.commit();
                    }
                    final long backfillSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
                    Assert.assertEquals(sqlSeqTxn + 1, backfillSeqTxn);
                    Assert.assertNotEquals(sqlFile, eventFileSuffixForSeqTxn(backfillSeqTxn));
                    // Apply both SQL and trailing backfill while NoOpMatViewStateStore is still installed.
                    drainWalQueue();
                    // Simulate WalPurgeJob purging SQL's applied segment so hydrate's openRO returns -1 (WalTxnType.NONE).
                    try (Path path = new Path()) {
                        path.of(configuration.getDbRoot()).concat(sqlFile);
                        Assert.assertTrue(configuration.getFilesFacade().removeQuiet(path.$()));
                    }
                } catch (Throwable th) {
                    workerError.set(th);
                } finally {
                    workerDone.countDown();
                    Path.clearThreadLocals();
                }
            });

            final Thread hydrate = new Thread(() -> {
                try {
                    engine.hydrateMatViewStateStore(target);
                } catch (Throwable th) {
                    hydrateError.set(th);
                } finally {
                    Path.clearThreadLocals();
                }
            });
            hydrateThreadRef.set(hydrate);
            pauseOnce.set(true);

            worker.start();
            hydrate.start();
            hydrate.join(30_000);
            worker.join(30_000);
            Assert.assertFalse("hydrate thread still alive", hydrate.isAlive());
            Assert.assertFalse("worker thread still alive", worker.isAlive());
            if (workerError.get() != null) {
                throw new AssertionError("worker failed", workerError.get());
            }
            if (hydrateError.get() != null) {
                throw new AssertionError("hydrate failed", hydrateError.get());
            }
            Assert.assertFalse("hydrate hook must fire", pauseOnce.get());

            final MatViewState hydratedState = target.getViewState(viewToken());
            Assert.assertNotNull(hydratedState);
            Assert.assertEquals(sqlSeqTxn, hydratedState.getPendingRefreshWalSeqTxn());
            // loadMatViewIntoStore() re-syncs viewDefinition against dependentViewGraph after reading persisted state,
            // so Window P2 SQL apply is already observed in hydratedState while pendingRefreshWalSeqTxn stays armed.
            Assert.assertEquals(1, hydratedState.getViewDefinition().getRefreshLimitHoursOrMonths());
            install(target);

            // FULL refresh reconciles pendingRefreshWalSeqTxn, syncs state.viewDefinition to 1 HOUR, and keeps b.
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(1, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
            Assert.assertEquals(ts("2024-09-10T12:00:00"), viewState().getBackfillFrontier());
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T10:20:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);

            // MatViewBackfillValidator must accept a new frozen-zone backfill under the synced 1 HOUR definition.
            insertBackfill("b2", "2024-09-10T10:25:00");
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T10:20:00.000000Z
                    b2\t99.0\t2024-09-10T10:25:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testPromoteZeroLimitSingleUnreadableSqlTransientOpenFailureSetsBarrierAndSyncs() throws Exception {
        // Promote on a REFRESH LIMIT == 0 view with a single unapplied SQL(SET REFRESH LIMIT 1 HOUR) whose _event
        // suffers a transient openRO failure (WalTxnType.NONE): promote sets pendingRefreshWalSeqTxn, refresh defers
        // until WAL apply, and reconcilePendingRefreshWal syncs state.viewDefinition to 1 HOUR so backfills succeed.
        final AtomicBoolean failSqlOnce = new AtomicBoolean();
        final AtomicReference<String> sqlSuffix = new AtomicReference<>();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                final String target = sqlSuffix.get();
                if (target != null && Utf8s.endsWithAscii(name, target) && failSqlOnce.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-10T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-10T12:30:00");

            demote();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            final long sqlSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken());
            sqlSuffix.set(eventFileSuffixForSeqTxn(sqlSeqTxn));

            final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
            failSqlOnce.set(true);
            engine.hydrateMatViewStateStore(target);
            Assert.assertFalse(failSqlOnce.get());
            install(target);

            Assert.assertEquals(sqlSeqTxn, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(0, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());

            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainMatViewQueue(engine);
            Assert.assertTrue(viewState().hasDeferredRefreshWalForTesting());

            drainWalQueue();
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertFalse(viewState().hasDeferredRefreshWalForTesting());
            Assert.assertEquals(1, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());

            insertBackfill("b", "2024-09-10T10:20:00");
            drainWalQueue();
            Assert.assertEquals(ts("2024-09-10T12:00:00"), viewState().getBackfillFrontier());
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T10:20:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testPromoteWindowP2BackfillLimitFortyEightHoursToOneHour() throws Exception {
        // Window P2 limit shrink (48 HOURS -> 1 HOUR): backfill at now-2h must succeed under the applied 1 HOUR
        // definition instead of failing with managedZoneRefusal under stale 48 HOURS, while pendingRefreshWalSeqTxn
        // remains intact until the subsequent refresh runs.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            demote();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");

            final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target);
            // Window P2: SQL applies against NoOpMatViewStateStore before swapDelegate(target).
            drainWalQueue();
            install(target);

            final long pending = viewState().getPendingRefreshWalSeqTxn();
            Assert.assertTrue(pending > 0);
            Assert.assertEquals(1, engine.getDependentViewGraph().getViewDefinition(viewToken()).getRefreshLimitHoursOrMonths());

            // 10:30 bucket [10:00, 11:00) is frozen under applied 1 HOUR (floor 11:00), managed under stale 48 HOURS.
            insertBackfill("b", "2024-09-13T10:30:00");
            Assert.assertEquals(1, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
            Assert.assertEquals(pending, viewState().getPendingRefreshWalSeqTxn());

            drainWalQueue();
            assertStateFileRecords(ts("2024-09-13T12:00:00"), ts("2024-09-13T11:00:00"));

            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-13T10:30:00.000000Z
                    a\t2.0\t2024-09-13T12:00:00.000000Z
                    """);

            restartEngine((restarted, context) -> {
                final MatViewState restartedState = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName("price_1h"));
                Assert.assertNotNull(restartedState);
                Assert.assertEquals(ts("2024-09-13T12:00:00"), restartedState.getBackfillFrontier());
                Assert.assertEquals(ts("2024-09-13T11:00:00"), restartedState.getBackfillBucketEnd());
            });
        });
    }

    @Test
    public void testPromoteWindowP2BackfillLimitOneHourToFortyEightHours() throws Exception {
        // Window P2 limit increase (1 HOUR -> 48 HOURS): managed-zone backfill at now-2h must be rejected with
        // managedZoneRefusal without corrupting _mv.s, while a genuine frozen-zone backfill under 48 HOURS succeeds
        // and survives REFRESH FULL and restart.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            demote();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");

            final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target);
            // Window P2: SQL applies against NoOpMatViewStateStore before swapDelegate(target).
            drainWalQueue();
            install(target);

            final long pending = viewState().getPendingRefreshWalSeqTxn();
            Assert.assertTrue(pending > 0);
            Assert.assertEquals(48, engine.getDependentViewGraph().getViewDefinition(viewToken()).getRefreshLimitHoursOrMonths());

            try {
                insertBackfill("b_bad", "2024-09-13T10:30:00");
                Assert.fail("Managed-zone backfill at now-2h must fail under applied 48 HOURS limit");
            } catch (CairoException e) {
                Assert.assertTrue(e.isManagedZoneRefusal());
            }
            Assert.assertEquals(48, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
            Assert.assertEquals(pending, viewState().getPendingRefreshWalSeqTxn());
            assertStateFileAbsentOrEmptyFrontier();

            restartEngine((restarted, context) -> {
                final MatViewState restartedState = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName("price_1h"));
                Assert.assertNotNull(restartedState);
                Assert.assertEquals(Long.MIN_VALUE, restartedState.getBackfillFrontier());
                Assert.assertEquals(Long.MIN_VALUE, restartedState.getBackfillBucketEnd());
            });

            // Genuine frozen-zone backfill under 48 HOURS (floor 2024-09-11T12:00) succeeds.
            insertBackfill("b", "2024-09-10T18:00:00");
            drainWalQueue();
            assertStateFileRecords(ts("2024-09-12T19:00:00"), ts("2024-09-10T19:00:00"));

            refreshFullBehindOldClock();
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T18:00:00.000000Z
                    a\t2.0\t2024-09-13T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testPromoteWindowP2BackfillLimitOneHourToZero() throws Exception {
        // Window P2 limit removal (1 HOUR -> 0):
        // 1. Entry-point gates (isBackfillableMatView and isMatViewBackfillOpening) sync to 0 and return false,
        //    leaving pendingRefreshWalSeqTxn intact for the next refresh.
        // 2. A pre-opened WalWriter that bypassed the entry-point gate hits MatViewBackfillValidator.precheck and
        //    validate, syncing to 0 and throwing non-retriable schemaMismatch (managedZoneRefusal == false).
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            // Case 1: gates sync before any validator call.
            demote();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOURS");
            final MatViewStateStoreImpl target1 = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target1);
            drainWalQueue();
            install(target1);

            final long pending1 = viewState().getPendingRefreshWalSeqTxn();
            Assert.assertTrue(pending1 > 0);
            Assert.assertEquals(0, engine.getDependentViewGraph().getViewDefinition(viewToken()).getRefreshLimitHoursOrMonths());
            assertQuery("SELECT refresh_limit FROM materialized_views() WHERE view_name = 'price_1h'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            refresh_limit
                            0
                            """);

            Assert.assertFalse(engine.isBackfillableMatView(viewToken()));
            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken()));
            Assert.assertEquals(0, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
            Assert.assertEquals(pending1, viewState().getPendingRefreshWalSeqTxn());
            assertExceptionNoLeakCheck("INSERT INTO price_1h VALUES ('b', 99.0, '2024-09-13T10:30:00')", 12, "cannot modify materialized view");

            // Case 2: pre-opened WalWriter hits checkBackfill directly without calling isBackfillableMatView first.
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOURS");
                final MatViewStateStoreImpl target2 = new MatViewStateStoreImpl(engine);
                engine.hydrateMatViewStateStore(target2);
                drainWalQueue();
                install(target2);

                final long pending2 = viewState().getPendingRefreshWalSeqTxn();
                Assert.assertTrue(pending2 > 0);
                // Confirm state is still stale before validator runs.
                Assert.assertEquals(1, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());

                appendViewRow(writer, "b", "2024-09-13T10:30:00");
                try {
                    writer.validateUncommittedUserRows();
                    Assert.fail("precheck must reject backfill after Window P2 1 HOUR -> 0");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isSchemaMismatch());
                    Assert.assertFalse(e.isManagedZoneRefusal());
                }
                Assert.assertEquals(0, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
                Assert.assertEquals(pending2, viewState().getPendingRefreshWalSeqTxn());

                try {
                    writer.commit();
                    Assert.fail("validate must reject backfill after Window P2 1 HOUR -> 0");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isSchemaMismatch());
                    Assert.assertFalse(e.isManagedZoneRefusal());
                }
                writer.rollback();
            }

            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-10T12:00:00.000000Z
                    a\t2.0\t2024-09-13T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testPromoteWindowP2BackfillLimitZeroToOneHour() throws Exception {
        // Window P2 limit addition (0 -> 1 HOUR):
        // 1. Calling isMatViewBackfillOpening first syncs state.viewDefinition and returns true.
        // 2. Calling isBackfillableMatView first in a separate Window P2 cycle also syncs and returns true.
        // 3. Backfill succeeds before any refresh and survives REFRESH FULL and restart.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            // Cycle 1: exercise isMatViewBackfillOpening BEFORE isBackfillableMatView.
            demote();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            final MatViewStateStoreImpl target1 = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target1);
            drainWalQueue();
            install(target1);

            final long pending1 = viewState().getPendingRefreshWalSeqTxn();
            Assert.assertTrue(pending1 > 0);
            Assert.assertEquals(0, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
            Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken()));
            Assert.assertEquals(1, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
            Assert.assertEquals(pending1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertTrue(engine.isBackfillableMatView(viewToken()));

            // Cycle 2: exercise isBackfillableMatView BEFORE isMatViewBackfillOpening on a fresh Window P2 0 -> 1 HOUR.
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOURS");
            drainWalQueue();
            demote();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            final MatViewStateStoreImpl target2 = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target2);
            drainWalQueue();
            install(target2);

            final long pending2 = viewState().getPendingRefreshWalSeqTxn();
            Assert.assertTrue(pending2 > 0);
            Assert.assertEquals(0, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
            Assert.assertTrue(engine.isBackfillableMatView(viewToken()));
            Assert.assertEquals(1, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
            Assert.assertEquals(pending2, viewState().getPendingRefreshWalSeqTxn());

            insertBackfill("b", "2024-09-13T10:30:00");
            drainWalQueue();
            assertStateFileRecords(ts("2024-09-13T12:00:00"), ts("2024-09-13T11:00:00"));

            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-13T10:30:00.000000Z
                    a\t2.0\t2024-09-13T12:00:00.000000Z
                    """);

            restartEngine((restarted, context) -> {
                final MatViewState restartedState = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName("price_1h"));
                Assert.assertNotNull(restartedState);
                Assert.assertEquals(ts("2024-09-13T12:00:00"), restartedState.getBackfillFrontier());
                Assert.assertEquals(ts("2024-09-13T11:00:00"), restartedState.getBackfillBucketEnd());
            });
        });
    }

    @Test
    public void testPromoteWindowP2BackfillMonthsPeriodModesAndPrePromoteStateOverlay() throws Exception {
        // Covers:
        // 1. MONTHS limit transition (1 HOUR -> 2 MONTHS -> 0) on a TIMER view in Window P2.
        // 2. PERIOD length transition (non-period -> PERIOD (LENGTH 1d)) on an invalid view in Window P2.
        // 3. Pre-promote backfill applied in Window P2: syncing viewDefinition on a subsequent backfill check leaves
        //    pendingRefreshWalSeqTxn intact so the later REFRESH FULL overlays _mv.s and keeps the pre-promote backfill.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-07-01T12:00'), ('a', 2.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH EVERY 1h DEFERRED START '2024-09-13T00:00:00.000000Z' AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            // 1. 1 HOUR -> 2 MONTHS in Window P2: row at 2024-09-01 is managed under 2 MONTHS, frozen under stale 1 HOUR.
            demote();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 2 MONTHS");
            final MatViewStateStoreImpl target1 = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target1);
            drainWalQueue();
            install(target1);

            try {
                insertBackfill("b_bad", "2024-09-01T10:30:00");
                Assert.fail("Row inside 2 MONTHS managed zone must be rejected");
            } catch (CairoException e) {
                Assert.assertTrue(e.isManagedZoneRefusal());
            }
            Assert.assertEquals(-2, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());

            // 2 MONTHS -> 0 in Window P2: gates reject.
            demote();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOURS");
            final MatViewStateStoreImpl target2 = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target2);
            drainWalQueue();
            install(target2);
            Assert.assertFalse(engine.isBackfillableMatView(viewToken()));
            Assert.assertEquals(0, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());

            // 2. Invalid view + Window P2 adding PERIOD (LENGTH 1d) with 1 HOUR limit:
            //    row at 2024-09-13T10:30 is inside the 1d period [2024-09-13T00:00, 2024-09-14T00:00) and must be refused.
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH MANUAL");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            engine.getMatViewStateStore().enqueueInvalidate(viewToken(), "test invalidation");
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertTrue(viewState().isInvalid());

            demote();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH MANUAL PERIOD (LENGTH 1d)");
            final MatViewStateStoreImpl target3 = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target3);
            drainWalQueue();
            install(target3);
            Assert.assertTrue(viewState().isInvalid());

            try {
                insertBackfill("b_period", "2024-09-13T10:30:00");
                Assert.fail("Row inside applied PERIOD (LENGTH 1d) must be refused");
            } catch (CairoException e) {
                Assert.assertTrue(e.isManagedZoneRefusal());
            }
            Assert.assertEquals(1, viewState().getViewDefinition().getPeriodLength());
            Assert.assertEquals('d', viewState().getViewDefinition().getPeriodLengthUnit());

            // 3. Pre-promote backfill applied in Window P2 alongside a limit change:
            //    syncing on a post-promote gate/backfill check must NOT clear pendingRefreshWalSeqTxn so REFRESH FULL
            //    overlays _mv.s and preserves the pre-promote backfill when clock moves back.
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH MANUAL");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertFalse(viewState().isInvalid());

            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
                appendViewRow(writer, "b_pre", "2024-09-10T18:00:00");
                writer.commit();
            }
            final MatViewStateStoreImpl target4 = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target4);
            drainWalQueue();
            install(target4);

            final long pending4 = viewState().getPendingRefreshWalSeqTxn();
            Assert.assertTrue(pending4 > 0);
            Assert.assertEquals(Long.MIN_VALUE, viewState().getBackfillFrontier());
            // Backfill gate syncs viewDefinition, yet leaves pendingRefreshWalSeqTxn intact.
            Assert.assertTrue(engine.isBackfillableMatView(viewToken()));
            Assert.assertEquals(pending4, viewState().getPendingRefreshWalSeqTxn());

            // Move clock back behind b_pre's anchor and run FULL refresh: overlay of _mv.s keeps b_pre!
            setClock("2024-09-11T12:00:00");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(ts("2024-09-12T19:00:00"), viewState().getBackfillFrontier());
            assertViewRows("""
                    sym\tprice\tts
                    b_pre\t99.0\t2024-09-10T18:00:00.000000Z
                    a\t2.0\t2024-09-13T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testPromoteWindowP2BackfillWithBaseMatViewDefinition() throws Exception {
        // Window P2 WalTxnType.MAT_VIEW_DEFINITION (ALTER ... WITH BASE base_new AS ...):
        // Subcase A tests a pre-hydrate queued MAT_VIEW_DEFINITION (which records pendingRefreshWalSeqTxn > 0) applied
        // in Window P2; Subcase B tests a late-arriving MAT_VIEW_DEFINITION replicated after hydrateMatViewStateStore
        // (leaving pendingRefreshWalSeqTxn == -1). In both cases, backfill validation must sync state.viewDefinition
        // (even on a pre-opened WalWriter with a warm cachedBaseToken == base_price, and even after base_price is
        // dropped so stale def0 would fall back to wall-clock now), rejecting managed-zone rows without corrupting _mv.s.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-13T12:00')");
            execute("CREATE TABLE base_new (sym SYMBOL, price DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_new VALUES ('n', 5.0, '2024-09-10T12:00')");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            // Subcase A: pre-opened WalWriter warmed on base_price, then pre-hydrate Window P2 switches base to base_new.
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                // Warm cachedBaseToken == base_price with a valid frozen-zone row far in the past.
                appendViewRow(writer, "b0", "2024-09-09T10:30:00");
                writer.commit();
                drainWalQueue();
                assertStateFileRecords(ts("2024-09-09T12:00:00"), ts("2024-09-09T11:00:00"));

                execute("ALTER MATERIALIZED VIEW price_1h WITH BASE base_new AS (SELECT sym, last(price) AS price, ts FROM base_new SAMPLE BY 1h)");
                demote();
                final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
                engine.hydrateMatViewStateStore(target);
                final long expectedPending = target.getViewState(viewToken()).getPendingRefreshWalSeqTxn();
                Assert.assertTrue(expectedPending > 0);
                drainWalQueue();
                install(target);

                // State is stale on base_price while graph holds base_new, and pendingRefreshWalSeqTxn stays set.
                Assert.assertEquals("base_price", viewState().getViewDefinition().getBaseTableName());
                Assert.assertEquals("base_new", engine.getDependentViewGraph().getViewDefinition(viewToken()).getBaseTableName());
                Assert.assertEquals(expectedPending, viewState().getPendingRefreshWalSeqTxn());

                // 2024-09-13T10:30 is frozen under stale base_price (max 09-13T12:00), but 3 days inside managed zone
                // under applied base_new (max 09-10T12:00 -> floor 09-10T11:00).
                appendViewRow(writer, "b_bad", "2024-09-13T10:30:00");
                try {
                    writer.commit();
                    Assert.fail("Managed-zone backfill under applied base_new must be rejected");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isManagedZoneRefusal());
                }
                writer.rollback();

                Assert.assertEquals("base_new", viewState().getViewDefinition().getBaseTableName());
                // syncMatViewDefinition leaves pendingRefreshWalSeqTxn intact so the next refresh still overlays _mv.s.
                Assert.assertEquals(expectedPending, viewState().getPendingRefreshWalSeqTxn());
                // _mv.s must remain at b0's frontier, uncorrupted by b_bad.
                assertStateFileRecords(ts("2024-09-09T12:00:00"), ts("2024-09-09T11:00:00"));

                // Genuine frozen-zone row for base_new (2024-09-10T10:30 -> bucket end 11:00 <= floor 11:00) succeeds.
                appendViewRow(writer, "b_ok", "2024-09-10T10:30:00");
                writer.commit();
            }
            drainWalQueue();
            assertStateFileRecords(ts("2024-09-10T12:00:00"), ts("2024-09-10T11:00:00"));

            restartEngine((restarted, context) -> {
                final MatViewState restartedState = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName("price_1h"));
                Assert.assertNotNull(restartedState);
                Assert.assertEquals(ts("2024-09-10T12:00:00"), restartedState.getBackfillFrontier());
                Assert.assertEquals(ts("2024-09-10T11:00:00"), restartedState.getBackfillBucketEnd());
            });

            // Subcase B: Late-arriving Window P2 MAT_VIEW_DEFINITION (replicated after hydrateMatViewStateStore, so
            // pendingRefreshWalSeqTxn == -1) switches base_new -> base_third AND drops base_new before backfill runs,
            // so stale def0 would have fallen back to wall-clock now (2024-09-13T12:30).
            execute("CREATE TABLE base_third (sym SYMBOL, price DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_third VALUES ('t', 7.0, '2024-09-10T12:00')");
            drainWalQueue();

            demote();
            final MatViewStateStoreImpl target2 = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target2);
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                writer.appendMatViewDefinition(
                        "base_third",
                        "SELECT sym, last(price) AS price, ts FROM base_third SAMPLE BY 1h",
                        true,
                        MatViewState.BASE_TABLE_ID_UNKNOWN,
                        0
                );
            }
            drainWalQueue();
            execute("DROP TABLE base_new");
            drainWalQueue();
            install(target2);

            Assert.assertEquals("base_new", viewState().getViewDefinition().getBaseTableName());
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            try {
                insertBackfill("b_bad2", "2024-09-13T10:30:00");
                Assert.fail("Managed-zone backfill under base_third must be rejected even after old base was dropped");
            } catch (CairoException e) {
                Assert.assertTrue(e.isManagedZoneRefusal());
            }
            Assert.assertEquals("base_third", viewState().getViewDefinition().getBaseTableName());
            assertStateFileRecords(ts("2024-09-10T12:00:00"), ts("2024-09-10T11:00:00"));
        });
    }

    @Test
    public void testPromoteWindowP2DekkerOrderingWithFullRefresh() throws Exception {
        // Verifies Dekker ordering between MatViewBackfillValidator.checkBackfill (with syncMatViewDefinition) and
        // MatViewRefreshJob.readFullRefreshDefinition across a Window P2 0 -> 1 HOUR transition:
        // Part A1: FULL publishes RUNNING_REFRESH_FLOOR_ALL_ROWS before checkBackfill reads it -> backfill is refused
        //          with managedZoneRefusal, and FULL re-reads 1 HOUR and skips truncate.
        // Part A2: checkBackfill syncs 0 -> 1 HOUR and pauses in onBackfillCheckedForTesting before FULL enters
        //          readFullRefreshDefinition -> FULL sees 1 HOUR, skips truncate, and never deletes an accepted row.
        // Part B:  Multi-round CyclicBarrier race between checkBackfill and MatViewRefreshJob (reconcilePendingRefreshWal
        //          -> readFullRefreshDefinition -> FULL) across Window P2 0 -> 1 HOUR (pendingRefreshWalSeqTxn > -1).
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            // Part A1: FULL legitimately reads limit == 0 and publishes RUNNING_REFRESH_FLOOR_ALL_ROWS, then pauses
            // at onAllRowsRunningRefreshFloorPublishedForTesting while SET REFRESH LIMIT 1 HOUR applies against NoOp
            // (updating dependentViewGraph to 1 HOUR while state.viewDefinition remains 0). checkBackfill syncs 0 -> 1
            // HOUR and must still be refused by RUNNING_REFRESH_FLOOR_ALL_ROWS; FULL then re-reads 1 HOUR and skips truncate.
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(0, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());

            final CountDownLatch floorPublished = new CountDownLatch(1);
            final CountDownLatch backfillDone = new CountDownLatch(1);
            final AtomicReference<Throwable> refreshErrorA1 = new AtomicReference<>();
            final AtomicInteger allRowsPublicationsA1 = new AtomicInteger();

            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 0)) {
                job.setOnAllRowsRunningRefreshFloorPublishedForTesting(() -> {
                    allRowsPublicationsA1.incrementAndGet();
                    floorPublished.countDown();
                    try {
                        Assert.assertTrue("timed out waiting for backfill", backfillDone.await(30, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                });
                final Thread refreshThread = new Thread(() -> {
                    try {
                        while (job.run()) {
                            // drain refresh
                        }
                    } catch (Throwable th) {
                        refreshErrorA1.set(th);
                    } finally {
                        floorPublished.countDown();
                        Path.clearThreadLocals();
                    }
                });
                refreshThread.start();
                try {
                    Assert.assertTrue("timed out waiting for all-rows floor", floorPublished.await(30, TimeUnit.SECONDS));
                    // Apply SET REFRESH LIMIT 1 HOUR against NoOp so dependentViewGraph advances to 1 HOUR while
                    // state.viewDefinition remains at 0 until checkBackfill calls syncMatViewDefinition().
                    final MatViewStateStore savedStore = forwardingStore.swapDelegate(NoOpMatViewStateStore.INSTANCE);
                    try {
                        execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                        drainWalQueue();
                    } finally {
                        forwardingStore.swapDelegate(savedStore);
                    }
                    Assert.assertEquals(0, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
                    Assert.assertEquals(1, engine.getDependentViewGraph().getViewDefinition(viewToken()).getRefreshLimitHoursOrMonths());
                    try (WalWriter writer = engine.getWalWriter(viewToken())) {
                        appendViewRow(writer, "b_refused", "2024-09-13T10:30:00");
                        try {
                            writer.commit();
                            Assert.fail("Backfill must be refused while RUNNING_REFRESH_FLOOR_ALL_ROWS is published");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isManagedZoneRefusal());
                        }
                        writer.rollback();
                    } finally {
                        backfillDone.countDown();
                    }
                    refreshThread.join(30_000);
                    Assert.assertFalse("refresh thread still alive", refreshThread.isAlive());
                } finally {
                    backfillDone.countDown();
                    refreshThread.join(30_000);
                }
            }
            if (refreshErrorA1.get() != null) {
                throw new AssertionError("Part A1 refresh failed", refreshErrorA1.get());
            }
            Assert.assertEquals(1, allRowsPublicationsA1.get());
            Assert.assertEquals(1, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
            drainWalQueue();
            // FULL re-read 1 HOUR, skipped truncate, and populated only the managed bucket (12:00), not 09-10T12:00.
            assertViewRows("""
                    sym\tprice\tts
                    a\t2.0\t2024-09-13T12:00:00.000000Z
                    """);

            // Part A2: checkBackfill syncs 0 -> 1 HOUR and pauses at onBackfillCheckedForTesting before FULL runs
            // readFullRefreshDefinition. FULL observes 1 HOUR immediately (0 all-rows floor publications), pauses
            // before publishing its own floor, backfill records acceptedBackfillFrontier and completes, then FULL
            // folds acceptedBackfillFrontier and keeps the accepted backfill row.
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOURS");
            drainWalQueue();
            demote();
            final MatViewStateStoreImpl targetA2 = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(targetA2);
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            install(targetA2);
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(0, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());

            final CountDownLatch backfillChecked = new CountDownLatch(1);
            final CountDownLatch refreshAtFloorPublish = new CountDownLatch(1);
            final CountDownLatch releaseBackfill = new CountDownLatch(1);
            final CountDownLatch releaseRefresh = new CountDownLatch(1);
            final AtomicInteger allRowsPublicationsA2 = new AtomicInteger();
            final AtomicReference<Throwable> refreshErrorA2 = new AtomicReference<>();
            final AtomicReference<Throwable> backfillErrorA2 = new AtomicReference<>();

            try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 0)) {
                job.setOnAllRowsRunningRefreshFloorPublishedForTesting(allRowsPublicationsA2::incrementAndGet);
                job.setOnBeforeRunningRefreshFloorPublishForTesting(() -> {
                    refreshAtFloorPublish.countDown();
                    try {
                        Assert.assertTrue("timed out waiting to release refresh", releaseRefresh.await(30, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                });

                final Thread backfillThread = new Thread(() -> {
                    try (WalWriter writer = engine.getWalWriter(viewToken())) {
                        final MatViewBackfillValidator validator = new MatViewBackfillValidator(engine, viewToken());
                        validator.setOnBackfillCheckedForTesting(() -> {
                            backfillChecked.countDown();
                            try {
                                Assert.assertTrue("timed out waiting to release backfill", releaseBackfill.await(30, TimeUnit.SECONDS));
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new AssertionError(e);
                            }
                        });
                        writer.setPreCommitValidator(validator);
                        appendViewRow(writer, "b_kept", "2024-09-13T10:30:00");
                        writer.commit();
                    } catch (Throwable th) {
                        backfillErrorA2.set(th);
                    } finally {
                        backfillChecked.countDown();
                        Path.clearThreadLocals();
                    }
                });

                final Thread refreshThread = new Thread(() -> {
                    try {
                        while (job.run()) {
                            // drain refresh
                        }
                    } catch (Throwable th) {
                        refreshErrorA2.set(th);
                    } finally {
                        refreshAtFloorPublish.countDown();
                        Path.clearThreadLocals();
                    }
                });

                backfillThread.start();
                try {
                    Assert.assertTrue("timed out waiting for backfill check", backfillChecked.await(30, TimeUnit.SECONDS));
                    // Backfill already CAS-synced viewDefinition to 1 HOUR.
                    Assert.assertEquals(1, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
                    execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                    refreshThread.start();
                    Assert.assertTrue("timed out waiting for refresh before floor publish", refreshAtFloorPublish.await(30, TimeUnit.SECONDS));
                    // Let backfill record acceptedBackfillFrontier and commit before FULL publishes its floor.
                    releaseBackfill.countDown();
                    backfillThread.join(30_000);
                    Assert.assertFalse("backfill thread still alive", backfillThread.isAlive());
                    releaseRefresh.countDown();
                    refreshThread.join(30_000);
                    Assert.assertFalse("refresh thread still alive", refreshThread.isAlive());
                } finally {
                    releaseBackfill.countDown();
                    releaseRefresh.countDown();
                    backfillThread.join(30_000);
                    refreshThread.join(30_000);
                }
            }
            if (backfillErrorA2.get() != null) {
                throw new AssertionError("Part A2 backfill failed", backfillErrorA2.get());
            }
            if (refreshErrorA2.get() != null) {
                throw new AssertionError("Part A2 refresh failed", refreshErrorA2.get());
            }
            Assert.assertEquals(0, allRowsPublicationsA2.get());
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    b_kept\t99.0\t2024-09-13T10:30:00.000000Z
                    a\t2.0\t2024-09-13T12:00:00.000000Z
                    """);

            // Part B: Multi-round CyclicBarrier race between checkBackfill (syncMatViewDefinition) and
            // MatViewRefreshJob (reconcilePendingRefreshWal -> readFullRefreshDefinition -> FULL) across Window P2
            // 0 -> 1 HOUR (pendingRefreshWalSeqTxn > -1). Every accepted backfill must survive FULL, and any refusal
            // must be managedZoneRefusal (never schemaMismatch).
            for (int round = 0; round < 5; round++) {
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOURS");
                drainWalQueue();
                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                drainMatViewQueue(engine);
                drainWalQueue();

                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
                engine.hydrateMatViewStateStore(target);
                drainWalQueue();
                install(target);
                Assert.assertTrue(viewState().getPendingRefreshWalSeqTxn() > 0);
                Assert.assertEquals(0, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());

                final String sym = "r" + round;
                final CyclicBarrier barrier = new CyclicBarrier(2);
                final AtomicBoolean accepted = new AtomicBoolean();
                final AtomicReference<Throwable> t1Err = new AtomicReference<>();
                final AtomicReference<Throwable> t2Err = new AtomicReference<>();

                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                try (MatViewRefreshJob job = new MatViewRefreshJob(engine, 0)) {
                    final Thread refreshThread = new Thread(() -> {
                        try {
                            barrier.await(30, TimeUnit.SECONDS);
                            while (job.run()) {
                                // drain refresh
                            }
                        } catch (Throwable th) {
                            t1Err.set(th);
                        } finally {
                            Path.clearThreadLocals();
                        }
                    });
                    final Thread backfillThread = new Thread(() -> {
                        try (WalWriter writer = engine.getWalWriter(viewToken())) {
                            appendViewRow(writer, sym, "2024-09-13T10:30:00");
                            barrier.await(30, TimeUnit.SECONDS);
                            try {
                                writer.commit();
                                accepted.set(true);
                            } catch (CairoException e) {
                                Assert.assertTrue("Expected managedZoneRefusal, got: " + e.getMessage(), e.isManagedZoneRefusal());
                                Assert.assertFalse(e.isSchemaMismatch());
                                writer.rollback();
                            }
                        } catch (Throwable th) {
                            t2Err.set(th);
                        } finally {
                            Path.clearThreadLocals();
                        }
                    });
                    refreshThread.start();
                    backfillThread.start();
                    refreshThread.join(30_000);
                    backfillThread.join(30_000);
                    Assert.assertFalse("refresh thread alive in round " + round, refreshThread.isAlive());
                    Assert.assertFalse("backfill thread alive in round " + round, backfillThread.isAlive());
                }
                if (t1Err.get() != null) {
                    throw new AssertionError("Part B refresh failed in round " + round, t1Err.get());
                }
                if (t2Err.get() != null) {
                    throw new AssertionError("Part B backfill failed in round " + round, t2Err.get());
                }
                drainWalQueue();
                Assert.assertEquals(1, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
                Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
                if (accepted.get()) {
                    assertQuery("SELECT count() FROM price_1h WHERE sym = '" + sym + "'").noLeakCheck().noRandomAccess().expectSize().returns("""
                            count
                            1
                            """);
                }
            }
        });
    }

    @Test
    public void testPromoteWindowP2LateAppliedSqlWithNoPendingRefreshWal() throws Exception {
        // When a SQL ALTER arrives and applies in Window P2 AFTER loadMatViewUnappliedWal returned early (no unapplied
        // WAL existed during hydration), pendingRefreshWalSeqTxn == -1 yet state.viewDefinition is stale.
        // All four REFRESH LIMIT transitions must still sync accurately on gates and validator.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            // 1. 1 HOUR -> 0 with pendingRefreshWalSeqTxn == -1.
            demote();
            final MatViewStateStoreImpl t1 = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(t1);
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOURS");
            drainWalQueue();
            install(t1);
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertFalse(engine.isBackfillableMatView(viewToken()));
            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken()));
            Assert.assertEquals(0, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());

            // 2. 0 -> 1 HOUR with pendingRefreshWalSeqTxn == -1.
            demote();
            final MatViewStateStoreImpl t2 = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(t2);
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            install(t2);
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken()));
            Assert.assertTrue(engine.isBackfillableMatView(viewToken()));
            Assert.assertEquals(1, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());

            // 3. 1 HOUR -> 48 HOURS with pendingRefreshWalSeqTxn == -1.
            demote();
            final MatViewStateStoreImpl t3 = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(t3);
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            drainWalQueue();
            install(t3);
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            try {
                insertBackfill("b_bad", "2024-09-13T10:30:00");
                Assert.fail("Managed-zone backfill must be rejected under late-applied 48 HOURS");
            } catch (CairoException e) {
                Assert.assertTrue(e.isManagedZoneRefusal());
            }
            Assert.assertEquals(48, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
            assertStateFileAbsentOrEmptyFrontier();

            // 4. 48 HOURS -> 1 HOUR with pendingRefreshWalSeqTxn == -1.
            demote();
            final MatViewStateStoreImpl t4 = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(t4);
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            install(t4);
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            insertBackfill("b_ok", "2024-09-13T10:30:00");
            drainWalQueue();
            Assert.assertEquals(1, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
            assertStateFileRecords(ts("2024-09-13T12:00:00"), ts("2024-09-13T11:00:00"));
        });
    }

    @Test
    public void testSyncMatViewDefinitionCallCountAndEdgeCases() throws Exception {
        // Verifies:
        // 1. Steady-state backfill gates, precheck, and commits perform 0 syncViewDefinition calls.
        // 2. Window P2 SQL drift and MAT_VIEW_DEFINITION drift each trigger exactly 1 syncViewDefinition call on the
        //    first backfill check, followed by 0 calls on subsequent steady-state checks and commits.
        // 3. Window P2 with SQL still unapplied (graphDef == stateDef) triggers 0 syncViewDefinition calls.
        // 4. Edge cases: demoted NoOp store (state == null), non-mat-view token, and wall-clock mode enabled.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-13T12:00')");
            execute("CREATE TABLE base_alt (sym SYMBOL, price DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_alt VALUES ('x', 5.0, '2024-09-13T12:00')");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            final AtomicInteger syncCalls = new AtomicInteger();
            final MatViewStateStoreImpl inner = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(inner);
            final ForwardingMatViewStateStore countingDelegate = new ForwardingMatViewStateStore(inner) {
                @Override
                public void syncViewDefinition(
                        TableToken matViewToken,
                        MatViewState state,
                        MatViewDefinition expected,
                        MatViewDefinition updated
                ) {
                    syncCalls.incrementAndGet();
                    super.syncViewDefinition(matViewToken, state, expected, updated);
                }
            };
            install(countingDelegate);

            // 1. Steady-state: 0 syncViewDefinition calls across gates, INSERT, precheck, and multiple WalWriter commits.
            Assert.assertTrue(engine.isBackfillableMatView(viewToken()));
            Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken()));
            insertBackfill("b1", "2024-09-13T10:10:00");
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                appendViewRow(writer, "b2", "2024-09-13T10:15:00");
                writer.validateUncommittedUserRows();
                writer.commit();
                appendViewRow(writer, "b3", "2024-09-13T10:20:00");
                writer.validateUncommittedUserRows();
                writer.commit();
            }
            drainWalQueue();
            Assert.assertEquals(0, syncCalls.get());

            // 2a. Window P2 SQL drift: exactly 1 syncViewDefinition call, then 0 on subsequent calls.
            demote();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 2 HOURS");
            final MatViewStateStoreImpl innerSql = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(innerSql);
            drainWalQueue();
            install(new ForwardingMatViewStateStore(innerSql) {
                @Override
                public void syncViewDefinition(
                        TableToken matViewToken,
                        MatViewState state,
                        MatViewDefinition expected,
                        MatViewDefinition updated
                ) {
                    syncCalls.incrementAndGet();
                    super.syncViewDefinition(matViewToken, state, expected, updated);
                }
            });
            Assert.assertTrue(engine.isBackfillableMatView(viewToken()));
            Assert.assertEquals(1, syncCalls.get());
            Assert.assertTrue(engine.isBackfillableMatView(viewToken()));
            Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken()));
            insertBackfill("b4", "2024-09-13T09:10:00");
            drainWalQueue();
            Assert.assertEquals(1, syncCalls.get());

            // 2b. Window P2 MAT_VIEW_DEFINITION drift: exactly 1 syncViewDefinition call, then 0 on subsequent calls.
            execute("ALTER MATERIALIZED VIEW price_1h WITH BASE base_alt AS (SELECT sym, last(price) AS price, ts FROM base_alt SAMPLE BY 1h)");
            demote();
            final MatViewStateStoreImpl innerDef = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(innerDef);
            drainWalQueue();
            install(new ForwardingMatViewStateStore(innerDef) {
                @Override
                public void syncViewDefinition(
                        TableToken matViewToken,
                        MatViewState state,
                        MatViewDefinition expected,
                        MatViewDefinition updated
                ) {
                    syncCalls.incrementAndGet();
                    super.syncViewDefinition(matViewToken, state, expected, updated);
                }
            });
            insertBackfill("b5", "2024-09-13T09:20:00");
            Assert.assertEquals(2, syncCalls.get());
            Assert.assertEquals("base_alt", viewState().getViewDefinition().getBaseTableName());
            insertBackfill("b6", "2024-09-13T09:25:00");
            drainWalQueue();
            Assert.assertEquals(2, syncCalls.get());

            // 3. Unapplied SQL (graphDef == stateDef, pendingRefreshWalSeqTxn > -1): 0 syncViewDefinition calls.
            demote();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOURS");
            final MatViewStateStoreImpl innerUnapplied = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(innerUnapplied);
            install(new ForwardingMatViewStateStore(innerUnapplied) {
                @Override
                public void syncViewDefinition(
                        TableToken matViewToken,
                        MatViewState state,
                        MatViewDefinition expected,
                        MatViewDefinition updated
                ) {
                    syncCalls.incrementAndGet();
                    super.syncViewDefinition(matViewToken, state, expected, updated);
                }
            });
            Assert.assertTrue(viewState().getPendingRefreshWalSeqTxn() > 0);
            Assert.assertTrue(engine.isBackfillableMatView(viewToken()));
            Assert.assertEquals(2, syncCalls.get());
            drainWalQueue();

            // 4. Edge cases: non-mat-view token, demoted NoOp store (state == null), and wall-clock mode enabled.
            Assert.assertFalse(engine.isBackfillableMatView(engine.verifyTableName("base_price")));
            Assert.assertFalse(engine.isMatViewBackfillOpening(engine.verifyTableName("base_price")));

            demote();
            Assert.assertFalse(engine.isBackfillableMatView(viewToken()));
            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken()));

            promote();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            node1.setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, true);
            Assert.assertFalse(engine.isBackfillableMatView(viewToken()));
            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken()));
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                appendViewRow(writer, "b_wc", "2024-09-13T09:30:00");
                try {
                    writer.commit();
                    Assert.fail("Validator must reject backfill when wall-clock mode is enabled");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isSchemaMismatch());
                    Assert.assertFalse(e.isManagedZoneRefusal());
                }
                writer.rollback();
            }

            // 5. Concurrent DROP MATERIALIZED VIEW (graphDef == null): syncMatViewDefinition returns stateDef safely.
            node1.setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, false);
            final TableToken droppedToken = viewToken();
            final MatViewState savedState = viewState();
            final MatViewDefinition savedDef = savedState.getViewDefinition();
            execute("DROP MATERIALIZED VIEW price_1h");
            drainWalQueue();
            Assert.assertNull(engine.getDependentViewGraph().getViewDefinition(droppedToken));
            Assert.assertSame(savedDef, engine.syncMatViewDefinition(droppedToken, savedState));
            Assert.assertEquals(2, syncCalls.get());
        });
    }

    @Test
    public void testSyncMatViewDefinitionCasLossReturnsNewerDefinition() throws Exception {
        // When a concurrent ALTER advances dependentViewGraph and state to def2 (0 HOURS) before
        // syncViewDefinition() executes its CAS from def0 (1 HOUR) to def1 (2 HOURS), the CAS fails,
        // syncMatViewDefinition() returns def2 (not stale graphDef def1), isBackfillableMatView()
        // returns false, and state.getViewDefinition() remains def2.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            setClock("2024-09-13T12:30:00");

            final TableToken token = viewToken();
            final AtomicInteger syncCalls = new AtomicInteger();

            for (int i = 0; i < 2; i++) {
                final boolean isViaGate = i == 1;
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                drainWalQueue();

                // Window P2 drift: hydrated state holds def0 (1 HOUR), dependentViewGraph holds def1 (2 HOURS).
                demote();
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 2 HOURS");
                final MatViewStateStoreImpl inner = new MatViewStateStoreImpl(engine);
                engine.hydrateMatViewStateStore(inner);
                drainWalQueue();

                final MatViewState state = inner.getViewState(token);
                Assert.assertNotNull(state);
                final MatViewDefinition def0 = state.getViewDefinition();
                final MatViewDefinition def1 = engine.getDependentViewGraph().getViewDefinition(token);
                Assert.assertNotNull(def0);
                Assert.assertNotNull(def1);
                Assert.assertEquals(1, def0.getRefreshLimitHoursOrMonths());
                Assert.assertEquals(2, def1.getRefreshLimitHoursOrMonths());

                final AtomicReference<MatViewDefinition> def2Ref = new AtomicReference<>();
                install(new ForwardingMatViewStateStore(inner) {
                    @Override
                    public void syncViewDefinition(
                            TableToken matViewToken,
                            MatViewState viewState,
                            MatViewDefinition expected,
                            MatViewDefinition updated
                    ) {
                        syncCalls.incrementAndGet();
                        Assert.assertSame(def0, expected);
                        Assert.assertSame(def1, updated);
                        try {
                            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOURS");
                            drainWalQueue();
                        } catch (Exception e) {
                            throw new AssertionError("Failed to advance definition to 0 HOURS", e);
                        }
                        final MatViewDefinition def2 = engine.getDependentViewGraph().getViewDefinition(matViewToken);
                        Assert.assertNotNull(def2);
                        Assert.assertEquals(0, def2.getRefreshLimitHoursOrMonths());
                        Assert.assertSame(def2, viewState.getViewDefinition());
                        def2Ref.set(def2);
                        super.syncViewDefinition(matViewToken, viewState, expected, updated);
                    }
                });

                if (isViaGate) {
                    Assert.assertFalse(engine.isBackfillableMatView(token));
                } else {
                    final MatViewDefinition returned = engine.syncMatViewDefinition(token, state);
                    Assert.assertNotNull(def2Ref.get());
                    Assert.assertSame(def2Ref.get(), returned);
                    Assert.assertNotSame(def1, returned);
                    Assert.assertEquals(0, returned.getRefreshLimitHoursOrMonths());
                }

                Assert.assertEquals(i + 1, syncCalls.get());
                Assert.assertNotNull(def2Ref.get());
                Assert.assertSame(def2Ref.get(), state.getViewDefinition());
                Assert.assertEquals(0, state.getViewDefinition().getRefreshLimitHoursOrMonths());
                Assert.assertSame(def2Ref.get(), engine.getDependentViewGraph().getViewDefinition(token));
            }
        });
    }

    @Test
    public void testPromoteWindowP2LateAppliedLimitZeroToOneHourFullRefreshPreservesFrozenZone() throws Exception {
        // Window P2 SET REFRESH LIMIT 0 -> 1 HOUR with pendingRefreshWalSeqTxn == -1:
        // hydrateMatViewStateStore loads limit = 0 with no unapplied WAL, then ApplyWal2TableJob applies
        // SET REFRESH LIMIT 1 HOUR against NoOpMatViewStateStore before swapDelegate(target).
        // REFRESH FULL must reconcile state.viewDefinition via DependentViewGraph and preserve frozen-zone rows
        // (including rows whose base partition was dropped) instead of calling fencedTruncateSoft().
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T10:00'), ('a', 2.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            // Commit a frozen-zone backfill row 'b' at 2024-09-10T10:20, then clear limit to 0 so the view holds
            // committed historical row 'b' while having limit = 0 before promote.
            insertBackfill("b", "2024-09-10T10:20:00");
            drainWalQueue();
            execute("ALTER TABLE base_price DROP PARTITION LIST '2024-09-10'");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOURS");
            drainWalQueue();

            // Window P2: hydrate with limit = 0 and no unapplied WAL, then apply SET REFRESH LIMIT 1 HOUR against NoOp.
            demote();
            final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target);
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            drainWalQueue();
            install(target);

            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(0, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
            Assert.assertEquals(1, engine.getDependentViewGraph().getViewDefinition(viewToken()).getRefreshLimitHoursOrMonths());

            // REFRESH FULL must see limit = 1 HOUR and preserve frozen-zone row 'b' instead of truncating it.
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();

            Assert.assertEquals(1, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
            assertViewRows("""
                    sym\tprice\tts
                    b\t99.0\t2024-09-10T10:20:00.000000Z
                    a\t2.0\t2024-09-13T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testPromoteWindowP2LateAppliedAlterAsRefreshesWithNewSqlAcrossAllModes() throws Exception {
        // Window P2 ALTER ... AS (min(price) -> max(price)) applied after hydrateMatViewStateStore against
        // NoOpMatViewStateStore leaves pendingRefreshWalSeqTxn == -1 and state.viewDefinition stale on min(price).
        // Every refresh mode (FULL, INCREMENTAL, RANGE, IMMEDIATE) and MANUAL -> IMMEDIATE + RESUME must reconcile
        // against DependentViewGraph and execute the new max(price) SQL.
        final String minSql = "SELECT sym, min(price) AS price, ts FROM base_price SAMPLE BY 1h";
        final String maxSql = "SELECT sym, max(price) AS price, ts FROM base_price SAMPLE BY 1h";
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-13T12:05'), ('a', 9.0, '2024-09-13T12:15')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + minSql + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            // 1. REFRESH FULL after late Window P2 ALTER ... AS (min -> max).
            demote();
            final MatViewStateStoreImpl tFull = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(tFull);
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                writer.appendMatViewDefinition("base_price", maxSql, false, MatViewState.BASE_TABLE_ID_UNKNOWN, 0);
            }
            drainWalQueue();
            install(tFull);
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(minSql, viewState().getViewDefinition().getMatViewSql());
            Assert.assertEquals(maxSql, engine.getDependentViewGraph().getViewDefinition(viewToken()).getMatViewSql());

            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(maxSql, viewState().getViewDefinition().getMatViewSql());
            assertViewRows("""
                    sym\tprice\tts
                    a\t9.0\t2024-09-13T12:00:00.000000Z
                    """);

            // 2. REFRESH INCREMENTAL after late Window P2 ALTER ... AS (max -> min).
            demote();
            final MatViewStateStoreImpl tInc = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(tInc);
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                writer.appendMatViewDefinition("base_price", minSql, false, MatViewState.BASE_TABLE_ID_UNKNOWN, 0);
            }
            drainWalQueue();
            install(tInc);
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(maxSql, viewState().getViewDefinition().getMatViewSql());

            execute("INSERT INTO base_price VALUES ('a', 5.0, '2024-09-13T12:20')");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(minSql, viewState().getViewDefinition().getMatViewSql());
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-13T12:00:00.000000Z
                    """);

            // 3. User REFRESH RANGE after late Window P2 ALTER ... AS (min -> max).
            demote();
            final MatViewStateStoreImpl tRange = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(tRange);
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                writer.appendMatViewDefinition("base_price", maxSql, false, MatViewState.BASE_TABLE_ID_UNKNOWN, 0);
            }
            drainWalQueue();
            install(tRange);
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(minSql, viewState().getViewDefinition().getMatViewSql());

            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-13T12:00' TO '2024-09-13T13:00'");
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(maxSql, viewState().getViewDefinition().getMatViewSql());
            assertViewRows("""
                    sym\tprice\tts
                    a\t9.0\t2024-09-13T12:00:00.000000Z
                    """);

            // 4. IMMEDIATE refresh after late Window P2 MANUAL -> IMMEDIATE and max -> min.
            demote();
            final MatViewStateStoreImpl tImm = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(tImm);
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE");
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                writer.appendMatViewDefinition("base_price", minSql, false, MatViewState.BASE_TABLE_ID_UNKNOWN, 0);
            }
            drainWalQueue();
            install(tImm);
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(MatViewDefinition.REFRESH_TYPE_MANUAL, viewState().getViewDefinition().getRefreshType());
            Assert.assertEquals(maxSql, viewState().getViewDefinition().getMatViewSql());

            execute("INSERT INTO base_price VALUES ('a', 0.5, '2024-09-13T12:25')");
            drainWalAndMatViewQueues();
            Assert.assertEquals(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, viewState().getViewDefinition().getRefreshType());
            Assert.assertEquals(minSql, viewState().getViewDefinition().getMatViewSql());
            assertViewRows("""
                    sym\tprice\tts
                    a\t0.5\t2024-09-13T12:00:00.000000Z
                    """);

            // 4b. Pre-hydrate MANUAL -> IMMEDIATE with pendingRefreshWalSeqTxn > 0 applied in Window P2:
            // refreshDependentViewsIncremental syncs MANUAL -> IMMEDIATE, reconciles pendingRefreshWalSeqTxn, and refreshes.
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH MANUAL");
            drainWalQueue();
            demote();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE");
            final MatViewStateStoreImpl tImmPending = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(tImmPending);
            Assert.assertTrue(tImmPending.getViewState(viewToken()).getPendingRefreshWalSeqTxn() > 0);
            Assert.assertEquals(MatViewDefinition.REFRESH_TYPE_MANUAL, tImmPending.getViewState(viewToken()).getViewDefinition().getRefreshType());
            drainWalQueue();
            install(tImmPending);
            Assert.assertTrue(viewState().getPendingRefreshWalSeqTxn() > 0);
            Assert.assertEquals(MatViewDefinition.REFRESH_TYPE_MANUAL, viewState().getViewDefinition().getRefreshType());

            execute("INSERT INTO base_price VALUES ('a', 0.25, '2024-09-13T12:25:30')");
            drainWalAndMatViewQueues();
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, viewState().getViewDefinition().getRefreshType());
            assertViewRows("""
                    sym\tprice\tts
                    a\t0.25\t2024-09-13T12:00:00.000000Z
                    """);

            // 5. RESUME after late Window P2 ALTER ... AS (broken -> max) on an invalid view.
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH MANUAL");
            drainWalQueue();
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                writer.appendMatViewDefinition("base_price", "SELECT sym, min(no_such_col) AS price, ts FROM base_price SAMPLE BY 1h", false, MatViewState.BASE_TABLE_ID_UNKNOWN, 0);
            }
            drainWalQueue();
            execute("INSERT INTO base_price VALUES ('a', 10.0, '2024-09-13T12:26')");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertTrue(viewState().isInvalid());

            demote();
            final MatViewStateStoreImpl tResume = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(tResume);
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                writer.appendMatViewDefinition("base_price", maxSql, false, MatViewState.BASE_TABLE_ID_UNKNOWN, 0);
            }
            drainWalQueue();
            install(tResume);
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertTrue(viewState().isInvalid());

            execute("REFRESH MATERIALIZED VIEW price_1h RESUME");
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertFalse(viewState().isInvalid());
            Assert.assertEquals(maxSql, viewState().getViewDefinition().getMatViewSql());
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainMatViewQueue(engine);
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    a\t10.0\t2024-09-13T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testPromoteWithQueuedMatViewDefinitionDefersRefreshUntilApplied() throws Exception {
        // When an ALTER MATERIALIZED VIEW ... AS (WalTxnType.MAT_VIEW_DEFINITION) is already queued in the view's WAL
        // before promote runs hydrateMatViewStateStore, promote records pendingRefreshWalSeqTxn so FULL and
        // INCREMENTAL refreshes defer until ApplyWal2TableJob applies the definition instead of running with stale SQL.
        final String minSql = "SELECT sym, min(price) AS price, ts FROM base_price SAMPLE BY 1h";
        final String maxSql = "SELECT sym, max(price) AS price, ts FROM base_price SAMPLE BY 1h";
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-13T12:05'), ('a', 9.0, '2024-09-13T12:15')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + minSql + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            // 1. Default mode: queued ALTER ... AS defers FULL refresh until WAL apply passes it, then runs maxSql.
            execute("ALTER MATERIALIZED VIEW price_1h AS (" + maxSql + ")");
            demote();
            promote();
            final long pendingFull = viewState().getPendingRefreshWalSeqTxn();
            Assert.assertTrue(pendingFull > 0);
            Assert.assertEquals(minSql, viewState().getViewDefinition().getMatViewSql());

            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            // Deferred: still at old definition and no rows written yet.
            Assert.assertEquals(pendingFull, viewState().getPendingRefreshWalSeqTxn());
            assertViewRows("""
                    sym\tprice\tts
                    """);

            // WAL apply applies MAT_VIEW_DEFINITION and wakes the parked FULL refresh.
            drainWalQueue();
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(maxSql, viewState().getViewDefinition().getMatViewSql());
            assertViewRows("""
                    sym\tprice\tts
                    a\t9.0\t2024-09-13T12:00:00.000000Z
                    """);

            // 2. Queued ALTER ... AS + INCREMENTAL refresh with wall-clock mode enabled: still defers and reconciles.
            node1.setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, true);
            execute("INSERT INTO base_price VALUES ('a', 0.5, '2024-09-13T12:20')");
            drainWalQueue();
            execute("ALTER MATERIALIZED VIEW price_1h AS (" + minSql + ")");
            demote();
            promote();
            final long pendingInc = viewState().getPendingRefreshWalSeqTxn();
            Assert.assertTrue(pendingInc > 0);
            Assert.assertEquals(maxSql, viewState().getViewDefinition().getMatViewSql());

            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainMatViewQueue(engine);
            Assert.assertEquals(pendingInc, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertTrue(viewState().hasDeferredRefreshWalForTesting());

            drainWalQueue();
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
            Assert.assertEquals(minSql, viewState().getViewDefinition().getMatViewSql());
            assertViewRows("""
                    sym\tprice\tts
                    a\t0.5\t2024-09-13T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testSingleNodeDropBaseRestartWithBaseResumePreservesStateAndGapRows() throws Exception {
        // B1: restarting a single node while a view's base table is missing must load _mv.s before checking
        // base existence so lastRefreshBaseTxn, baseTableId, lastPeriodHi, and lastRefreshFrozenBoundaryFloor
        // are preserved instead of wiped to -1 / LONG_NULL.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-11T12:00'), ('a', 3.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();
            final int b1Id = engine.verifyTableName("base_price").getTableId();
            final long b1Txn = baseTableTxn();
            Assert.assertTrue(b1Txn > 0);
            Assert.assertEquals(b1Txn, viewState().getLastRefreshBaseTxn());

            // Replacement base has differing values on 2024-09-10 and 2024-09-13 and a gap on 2024-09-11.
            execute("CREATE TABLE base_b2 (sym SYMBOL, price DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_b2 VALUES ('a', 100.0, '2024-09-10T12:00'), ('a', 300.0, '2024-09-13T12:00')");
            drainWalQueue();

            // Drop base table without draining mat view queue yet, then restart: loadMatViewIntoStore must
            // load _mv.s first so the enqueued invalidation persists the real lastRefreshBaseTxn & baseTableId.
            execute("DROP TABLE base_price");
            drainWalQueue();

            restartEngine((restarted, context) -> {
                final TableToken vt = restarted.verifyTableName("price_1h");
                final MatViewState st = restarted.getMatViewStateStore().getViewState(vt);
                Assert.assertNotNull(st);
                Assert.assertEquals(b1Txn, st.getLastRefreshBaseTxn());
                Assert.assertEquals(b1Id, st.getBaseTableId());
                drainMatViewQueue(restarted);
                drainWalQueue(restarted);
                Assert.assertTrue(st.isInvalid());
                Assert.assertEquals(b1Txn, st.getLastRefreshBaseTxn());
                Assert.assertEquals(b1Id, st.getBaseTableId());

                restarted.execute("ALTER MATERIALIZED VIEW price_1h WITH BASE base_b2 AS (SELECT sym, last(price) AS price, ts FROM base_b2 SAMPLE BY 1h)", context);
                drainWalAndMatViewQueues(restarted);

                // Plain RESUME must refuse because the view had refreshed on the old base (backlog lost).
                try {
                    restarted.execute("REFRESH MATERIALIZED VIEW price_1h RESUME", context);
                    Assert.fail("expected plain RESUME to refuse after WITH BASE");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "SKIP BACKLOG");
                }

                // RESUME SKIP BACKLOG advances to b2's current txn and preserves all 3 historical rows including gap 2024-09-11.
                restarted.execute("REFRESH MATERIALIZED VIEW price_1h RESUME SKIP BACKLOG", context);
                drainWalAndMatViewQueues(restarted);
                Assert.assertFalse(st.isInvalid());
                Assert.assertEquals(restarted.getTableSequencerAPI().lastTxn(restarted.verifyTableName("base_b2")), st.getLastRefreshBaseTxn());
                assertQuery("price_1h ORDER BY ts, sym")
                        .withEngine(restarted)
                        .withContext(context)
                        .timestamp("ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns(replaceTs("""
                                sym\tprice\tts
                                a\t1.0\t2024-09-10T12:00:00.000000Z
                                a\t2.0\t2024-09-11T12:00:00.000000Z
                                a\t3.0\t2024-09-13T12:00:00.000000Z
                                """));
            });
        });
    }

    @Test
    public void testSingleNodeDropBaseRestartPreservesFrozenBoundaryFloorOnLaggingFullRefresh() throws Exception {
        // B1 lagging-clock FULL refresh: DROP base + restart must preserve lastRefreshFrozenBoundaryFloor
        // in _mv.s so a subsequent REFRESH FULL under a lagging clock keeps frozen materialized rows.
        assertMemoryLeak(() -> {
            setClock("2024-09-13T12:30:00");
            createBase("('a', 10.0, '2024-09-11T00:00'), ('a', 30.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            execute("INSERT INTO base_price VALUES ('a', 35.0, '2024-09-13T12:10')");
            drainWalAndMatViewQueues();
            final long expectedFloor = ts("2024-09-11T12:00:00");
            Assert.assertEquals(expectedFloor, viewState().getLastRefreshFrozenBoundaryFloor());

            execute("CREATE TABLE base_b2 (sym SYMBOL, price DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_b2 VALUES ('a', 777.0, '2024-09-11T00:00'), ('a', 300.0, '2024-09-13T12:00')");
            drainWalQueue();

            execute("DROP TABLE base_price");
            drainWalAndMatViewQueues();

            restartEngine((restarted, context) -> {
                final TableToken vt = restarted.verifyTableName("price_1h");
                final MatViewState st = restarted.getMatViewStateStore().getViewState(vt);
                Assert.assertNotNull(st);
                Assert.assertTrue(st.isInvalid());
                Assert.assertEquals(expectedFloor, st.getLastRefreshFrozenBoundaryFloor());
                Assert.assertEquals(48, st.getLastRefreshFrozenBoundaryLimitHoursOrMonths());
                drainWalAndMatViewQueues(restarted);
                Assert.assertEquals(expectedFloor, st.getLastRefreshFrozenBoundaryFloor());

                restarted.execute("ALTER MATERIALIZED VIEW price_1h WITH BASE base_b2 AS (SELECT sym, last(price) AS price, ts FROM base_b2 SAMPLE BY 1h)", context);
                drainWalAndMatViewQueues(restarted);

                // Lagging clock before frozen floor: REFRESH FULL must preserve frozen row 2024-09-11T00:00 (10.0).
                setClock("2024-09-10T12:00:00");
                restarted.execute("REFRESH MATERIALIZED VIEW price_1h FULL", context);
                drainWalAndMatViewQueues(restarted);
                assertQuery("price_1h ORDER BY ts, sym")
                        .withEngine(restarted)
                        .withContext(context)
                        .timestamp("ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns(replaceTs("""
                                sym\tprice\tts
                                a\t10.0\t2024-09-11T00:00:00.000000Z
                                a\t300.0\t2024-09-13T12:00:00.000000Z
                                """));
            });
        });
    }

    @Test
    public void testLoadMatViewReadStateMmapFaultOnMissingBaseBootPreservesStateFile() throws Exception {
        assertLoadMatViewReadStateFaultPreservesStateFile(false, true, false);
    }

    @Test
    public void testLoadMatViewReadStateMmapFaultOnMissingBasePromotePreservesStateFile() throws Exception {
        assertLoadMatViewReadStateFaultPreservesStateFile(false, true, true);
    }

    @Test
    public void testLoadMatViewReadStateMmapFaultOnNonWalBaseBootPreservesStateFile() throws Exception {
        assertLoadMatViewReadStateFaultPreservesStateFile(true, true, false);
    }

    @Test
    public void testLoadMatViewReadStateMmapFaultOnNonWalBasePromotePreservesStateFile() throws Exception {
        assertLoadMatViewReadStateFaultPreservesStateFile(true, true, true);
    }

    @Test
    public void testLoadMatViewReadStateOpenFaultOnMissingBaseBootPreservesStateFile() throws Exception {
        assertLoadMatViewReadStateFaultPreservesStateFile(false, false, false);
    }

    @Test
    public void testLoadMatViewReadStateOpenFaultOnMissingBasePromotePreservesStateFile() throws Exception {
        assertLoadMatViewReadStateFaultPreservesStateFile(false, false, true);
    }

    @Test
    public void testLoadMatViewReadStateOpenFaultOnNonWalBaseBootPreservesStateFile() throws Exception {
        assertLoadMatViewReadStateFaultPreservesStateFile(true, false, false);
    }

    @Test
    public void testLoadMatViewReadStateOpenFaultOnNonWalBasePromotePreservesStateFile() throws Exception {
        assertLoadMatViewReadStateFaultPreservesStateFile(true, false, true);
    }

    @Test
    public void testPromoteWithUnappliedAndWindowP2WithBaseResumeDoesNotInvalidate() throws Exception {
        // B2: unapplied replicated WITH BASE b2 + RESUME (where b2.lastTxn > b1.lastTxn, or b1 is dropped),
        // as well as Window P2 apply of the same sequence, must not durably invalidate the healthy migrated view.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-10T12:00')");
            execute("CREATE TABLE base_b2 (sym SYMBOL, price DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (int i = 1; i <= 5; i++) {
                execute("INSERT INTO base_b2 VALUES ('b', " + i + ".0, '2024-09-10T1" + i + ":00')");
            }
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();
            final TableToken b2Token = engine.verifyTableName("base_b2");
            final long b2Txn = engine.getTableSequencerAPI().lastTxn(b2Token);
            Assert.assertTrue(b2Txn > baseTableTxn());

            // Subcase A (zero Window P2 race): replicated MAT_VIEW_DEFINITION(base_b2) + RESUME(base_b2, txn=b2Txn)
            // sit unapplied in the view's WAL when promote hydrates the state store.
            demote();
            final String b2Sql = "SELECT sym, last(price) AS price, ts FROM base_b2 SAMPLE BY 1h";
            try (WalWriter walWriter = engine.getWalWriter(viewToken())) {
                walWriter.appendMatViewDefinition("base_b2", b2Sql, true, b2Token.getTableId(), 0);
                walWriter.resetMatViewState(b2Txn, 0, false, null, Numbers.LONG_NULL, null, -1, b2Token.getTableId(), null);
            }
            promote();
            Assert.assertFalse(viewState().isInvalid());
            Assert.assertTrue(viewState().getPendingPromoteDefinitionSeqTxn() > 0);
            drainWalAndMatViewQueues();
            Assert.assertFalse(viewState().isInvalid());
            Assert.assertEquals("base_b2", viewState().getViewDefinition().getBaseTableName());
            Assert.assertEquals(b2Txn, viewState().getLastRefreshBaseTxn());

            // Subcase B (Window P2 apply + dropped old base): WITH BASE base_b3 + RESUME + DROP TABLE base_b2
            // apply against NoOpMatViewStateStore while promote hydrates target; view must remain valid on base_b3.
            execute("CREATE TABLE base_b3 (sym SYMBOL, price DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (int i = 1; i <= 7; i++) {
                execute("INSERT INTO base_b3 VALUES ('c', " + i + ".0, '2024-09-11T1" + i + ":00')");
            }
            drainWalQueue();
            final TableToken b3Token = engine.verifyTableName("base_b3");
            final long b3Txn = engine.getTableSequencerAPI().lastTxn(b3Token);
            final String b3Sql = "SELECT sym, last(price) AS price, ts FROM base_b3 SAMPLE BY 1h";
            demote();
            try (WalWriter walWriter = engine.getWalWriter(viewToken())) {
                walWriter.appendMatViewDefinition("base_b3", b3Sql, true, b3Token.getTableId(), 0);
                walWriter.resetMatViewState(b3Txn, 0, false, null, Numbers.LONG_NULL, null, -1, b3Token.getTableId(), null);
            }
            // Drop old base_b2 before promote even while view's WAL is still unapplied (zero-race dropped old base).
            execute("DROP TABLE base_b2");
            promote();
            Assert.assertFalse(viewState().isInvalid());
            drainWalAndMatViewQueues();
            Assert.assertFalse(viewState().isInvalid());
            Assert.assertEquals("base_b3", viewState().getViewDefinition().getBaseTableName());
            Assert.assertEquals(b3Txn, viewState().getLastRefreshBaseTxn());
        });
    }

    @Test
    public void testPromoteWithQueuedMatViewDefinitionBlocksRangeRefresh() throws Exception {
        // B3: post-promote user REFRESH ... RANGE must wait for (or refuse while WAL suspended) a queued
        // MAT_VIEW_DEFINITION instead of running stale SQL and committing wrong rows.
        final String minSql = "SELECT sym, min(price) AS price, ts FROM base_price SAMPLE BY 1h";
        final String maxSql = "SELECT sym, max(price) AS price, ts FROM base_price SAMPLE BY 1h";
        assertMemoryLeak(() -> {
            for (boolean wallClock : new boolean[]{false, true}) {
                node1.setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, wallClock);
                execute("DROP MATERIALIZED VIEW IF EXISTS price_1h");
                execute("DROP TABLE IF EXISTS base_price");
                drainWalQueue();
                createBase("('a', 1.0, '2024-09-13T12:05'), ('a', 9.0, '2024-09-13T12:15')");
                execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + minSql + ") PARTITION BY DAY");
                drainWalAndMatViewQueues();

                execute("ALTER MATERIALIZED VIEW price_1h AS (" + maxSql + ")");
                demote();
                promote();
                final long promoteDefTxn = viewState().getPendingPromoteDefinitionSeqTxn();
                Assert.assertTrue("wallClock=" + wallClock, promoteDefTxn > 0);
                Assert.assertEquals(-1, viewState().getPendingDefinitionSeqTxn());

                // 1. Direct enqueued RANGE before WAL applies must fail with pending-definition error, keeping view valid.
                engine.getMatViewStateStore().enqueueRangeRefresh(viewToken(), ts("2024-09-13T12:00:00"), ts("2024-09-13T13:00:00"));
                drainMatViewQueue(engine);
                Assert.assertFalse(viewState().isInvalid());
                TestUtils.assertContains(viewState().getLastRefreshError(), "is not applied yet");
                assertViewRows("""
                        sym\tprice\tts
                        """);

                // 2. Suspended WAL must refuse SQL REFRESH ... RANGE.
                execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
                try {
                    execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-13T12:00:00' TO '2024-09-13T13:00:00'");
                    Assert.fail("expected REFRESH ... RANGE to refuse while WAL is suspended");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "WAL");
                }
                execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");

                // 3. With WAL active, SQL REFRESH ... RANGE waits for the queued definition to apply, then computes max(price) = 9.0.
                final AtomicBoolean waitHit = new AtomicBoolean();
                viewState().setOnDefinitionWaitForTesting(() -> {
                    waitHit.set(true);
                    drainWalQueue();
                });
                try {
                    execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-13T12:00:00' TO '2024-09-13T13:00:00'");
                } finally {
                    viewState().setOnDefinitionWaitForTesting(null);
                }
                Assert.assertTrue("wallClock=" + wallClock, waitHit.get());
                Assert.assertEquals(-1, viewState().getPendingPromoteDefinitionSeqTxn());
                drainMatViewQueue(engine);
                drainWalQueue();
                Assert.assertFalse(viewState().isInvalid());
                Assert.assertNull(viewState().getLastRefreshError());
                assertViewRows("""
                        sym\tprice\tts
                        a\t9.0\t2024-09-13T12:00:00.000000Z
                        """);

                // 4. Window P2 already applied before install: RANGE must not deadlock even if WAL is suspended afterwards.
                execute("ALTER MATERIALIZED VIEW price_1h AS (" + minSql + ")");
                demote();
                final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
                engine.hydrateMatViewStateStore(target);
                drainWalQueue();
                install(target);
                // Direct enqueued RANGE on already-applied Window P2 clears pendingPromoteDefinitionSeqTxn and runs minSql.
                Assert.assertTrue(viewState().getPendingPromoteDefinitionSeqTxn() > 0);
                engine.getMatViewStateStore().enqueueRangeRefresh(viewToken(), ts("2024-09-13T12:00:00"), ts("2024-09-13T13:00:00"));
                drainMatViewQueue(engine);
                drainWalQueue();
                Assert.assertEquals(-1, viewState().getPendingPromoteDefinitionSeqTxn());
                assertViewRows("""
                        sym\tprice\tts
                        a\t1.0\t2024-09-13T12:00:00.000000Z
                        """);

                // SQL REFRESH ... RANGE on already-applied Window P2 also clears pendingPromoteDefinitionSeqTxn without deadlock even if WAL is later suspended.
                execute("ALTER MATERIALIZED VIEW price_1h AS (" + maxSql + ")");
                demote();
                final MatViewStateStoreImpl target2 = new MatViewStateStoreImpl(engine);
                engine.hydrateMatViewStateStore(target2);
                drainWalQueue();
                install(target2);
                execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
                execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-13T12:00:00' TO '2024-09-13T13:00:00'");
                Assert.assertEquals(-1, viewState().getPendingPromoteDefinitionSeqTxn());
                execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
                drainMatViewQueue(engine);
                drainWalQueue();
                assertViewRows("""
                        sym\tprice\tts
                        a\t9.0\t2024-09-13T12:00:00.000000Z
                        """);
            }
        });
    }

    @Test
    public void testPromoteWithQueuedMatViewDefinitionBlocksViewAlter() throws Exception {
        // B4: post-promote ALTER MATERIALIZED VIEW ... ADD/DROP COLUMN and ALTER ... AS must wait for
        // (or refuse while WAL suspended) a promote-queued MAT_VIEW_DEFINITION instead of validating stale SQL.
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-13T12:05')");
            execute("CREATE TABLE base_new (sym SYMBOL, price DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_new VALUES ('a', 5.0, '2024-09-13T12:05')");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();

            // 1. ADD COLUMN incompatible type behind queued ALTER ... AS exposing `extra` as DOUBLE.
            execute("ALTER MATERIALIZED VIEW price_1h AS (SELECT sym, last(price) AS price, max(price) AS extra, ts FROM base_price SAMPLE BY 1h)");
            demote();
            promote();
            Assert.assertTrue(viewState().getPendingPromoteDefinitionSeqTxn() > 0);

            execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
            try {
                execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra UUID");
                Assert.fail("expected ADD COLUMN to refuse while WAL is suspended");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "WAL");
            }
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");

            final AtomicBoolean waitHit = new AtomicBoolean();
            viewState().setOnDefinitionWaitForTesting(() -> {
                waitHit.set(true);
                drainWalQueue();
            });
            try {
                try {
                    execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra UUID");
                    Assert.fail("expected incompatible type refusal after queued ALTER ... AS applies");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible types: DOUBLE -> UUID");
                }
            } finally {
                viewState().setOnDefinitionWaitForTesting(null);
            }
            Assert.assertTrue(waitHit.get());
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra DOUBLE");
            drainWalAndMatViewQueues();

            // 2. Chained ALTER ... AS against stale base behind queued WITH BASE base_new.
            execute("ALTER MATERIALIZED VIEW price_1h WITH BASE base_new AS (SELECT sym, last(price) AS price, ts FROM base_new SAMPLE BY 1h)");
            demote();
            promote();
            Assert.assertTrue(viewState().getPendingPromoteDefinitionSeqTxn() > 0);

            waitHit.set(false);
            viewState().setOnDefinitionWaitForTesting(() -> {
                waitHit.set(true);
                drainWalQueue();
            });
            try {
                try {
                    execute("ALTER MATERIALIZED VIEW price_1h AS (SELECT sym, min(price) AS price, ts FROM base_price SAMPLE BY 1h)");
                    Assert.fail("expected stale-base ALTER ... AS to fail after queued WITH BASE base_new applies");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "base_new");
                }
            } finally {
                viewState().setOnDefinitionWaitForTesting(null);
            }
            Assert.assertTrue(waitHit.get());
            execute("ALTER MATERIALIZED VIEW price_1h AS (SELECT sym, min(price) AS price, ts FROM base_new SAMPLE BY 1h)");
            drainWalAndMatViewQueues();
            Assert.assertEquals("base_new", viewState().getViewDefinition().getBaseTableName());
            Assert.assertEquals("SELECT sym, min(price) AS price, ts FROM base_new SAMPLE BY 1h", viewState().getViewDefinition().getMatViewSql());

            // 3. View dropped while waiting for a promote-queued definition reports matViewDoesNotExist.
            execute("ALTER MATERIALIZED VIEW price_1h AS (SELECT sym, max(price) AS price, ts FROM base_new SAMPLE BY 1h)");
            demote();
            promote();
            Assert.assertTrue(viewState().getPendingPromoteDefinitionSeqTxn() > 0);
            viewState().setOnDefinitionWaitForTesting(() -> {
                try {
                    execute("DROP MATERIALIZED VIEW price_1h");
                } catch (SqlException e) {
                    throw new RuntimeException(e);
                }
            });
            try {
                execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra2 DOUBLE");
                Assert.fail("expected matViewDoesNotExist when view is dropped during promote wait");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "materialized view does not exist");
            }
        });
    }

    @Test
    public void testPromoteDefinitionWaitDoesNotPollTxnFileOnDisk() throws Exception {
        // M5: waiting in MatViewAlter.awaitPendingDefinitionOrRefuse() on a post-promote pending
        // MAT_VIEW_DEFINITION must not poll _txn on disk on every spin iteration.
        final AtomicBoolean isCounting = new AtomicBoolean();
        final AtomicInteger txnOpenCount = new AtomicInteger();
        final FilesFacade countingFf = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (isCounting.get() && Utf8s.containsAscii(name, "price_1h") && Utf8s.endsWithAscii(name, TableUtils.TXN_FILE_NAME)) {
                    txnOpenCount.incrementAndGet();
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(countingFf, () -> {
            createBase("('a', 1.0, '2024-09-13T12:05'), ('a', 9.0, '2024-09-13T12:15')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();

            // 1. Initialized writerTxn (< pendingPromoteSeqTxn): 0 _txn disk opens across multiple wait spins.
            execute("ALTER MATERIALIZED VIEW price_1h AS (SELECT sym, max(price) AS price, ts FROM base_price SAMPLE BY 1h)");
            demote();
            promote();
            Assert.assertTrue(viewState().getPendingPromoteDefinitionSeqTxn() > 0);
            Assert.assertTrue(engine.getTableSequencerAPI().getTxnTracker(viewToken()).getWriterTxn() >= 0);

            final AtomicInteger spinCount = new AtomicInteger();
            final Runnable[] seamHolder = new Runnable[1];
            txnOpenCount.set(0);
            isCounting.set(true);
            seamHolder[0] = () -> {
                if (spinCount.incrementAndGet() >= 5) {
                    isCounting.set(false);
                    drainWalQueue();
                } else {
                    viewState().setOnDefinitionWaitForTesting(seamHolder[0]);
                }
            };
            viewState().setOnDefinitionWaitForTesting(seamHolder[0]);
            try {
                execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-13T12:00:00' TO '2024-09-13T13:00:00'");
            } finally {
                viewState().setOnDefinitionWaitForTesting(null);
                isCounting.set(false);
            }
            Assert.assertEquals(5, spinCount.get());
            Assert.assertEquals(0, txnOpenCount.get());
            Assert.assertEquals(-1, viewState().getPendingPromoteDefinitionSeqTxn());
            drainMatViewQueue(engine);
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    a\t9.0\t2024-09-13T12:00:00.000000Z
                    """);

            // 2. Uninitialized writerTxn (e.g. after notifyWalTxnRepublisher): at most 1 _txn disk open on loop entry,
            // 0 during wait spins, and wakes cleanly once WAL applies.
            execute("ALTER MATERIALIZED VIEW price_1h AS (SELECT sym, min(price) AS price, ts FROM base_price SAMPLE BY 1h)");
            demote();
            promote();
            Assert.assertTrue(viewState().getPendingPromoteDefinitionSeqTxn() > 0);
            engine.getTableSequencerAPI().updateWriterTxns(viewToken(), SeqTxnTracker.UNINITIALIZED_TXN, SeqTxnTracker.UNINITIALIZED_TXN);
            Assert.assertEquals(SeqTxnTracker.UNINITIALIZED_TXN, engine.getTableSequencerAPI().getTxnTracker(viewToken()).getWriterTxn());

            spinCount.set(0);
            txnOpenCount.set(0);
            isCounting.set(true);
            seamHolder[0] = () -> {
                if (spinCount.incrementAndGet() >= 5) {
                    isCounting.set(false);
                    drainWalQueue();
                } else {
                    viewState().setOnDefinitionWaitForTesting(seamHolder[0]);
                }
            };
            viewState().setOnDefinitionWaitForTesting(seamHolder[0]);
            try {
                execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-13T12:00:00' TO '2024-09-13T13:00:00'");
            } finally {
                viewState().setOnDefinitionWaitForTesting(null);
                isCounting.set(false);
            }
            Assert.assertEquals(5, spinCount.get());
            Assert.assertEquals(1, txnOpenCount.get());
            Assert.assertEquals(-1, viewState().getPendingPromoteDefinitionSeqTxn());
            drainMatViewQueue(engine);
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    a\t1.0\t2024-09-13T12:00:00.000000Z
                    """);

            // 3. Uninitialized writerTxn when WAL already applied on disk (Window P2 + republisher reset):
            // the single entry check reads _txn, sees applied seqTxn >= pendingPromoteSeqTxn, and does not deadlock.
            execute("ALTER MATERIALIZED VIEW price_1h AS (SELECT sym, max(price) AS price, ts FROM base_price SAMPLE BY 1h)");
            demote();
            final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(target);
            drainWalQueue();
            install(target);
            engine.getTableSequencerAPI().updateWriterTxns(viewToken(), SeqTxnTracker.UNINITIALIZED_TXN, SeqTxnTracker.UNINITIALIZED_TXN);
            execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");

            txnOpenCount.set(0);
            isCounting.set(true);
            try {
                execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-13T12:00:00' TO '2024-09-13T13:00:00'");
            } finally {
                isCounting.set(false);
            }
            Assert.assertEquals(1, txnOpenCount.get());
            Assert.assertEquals(-1, viewState().getPendingPromoteDefinitionSeqTxn());
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainMatViewQueue(engine);
            drainWalQueue();
            assertViewRows("""
                    sym\tprice\tts
                    a\t9.0\t2024-09-13T12:00:00.000000Z
                    """);

            // 4. Loop wakes when writerTxn advances to pendingPromoteSeqTxn even if walAppliedSeqTxn has not yet
            // been recorded on viewState (e.g. ApplyWal2TableJob updated SeqTxnTracker before recordMatViewWalApplied).
            execute("ALTER MATERIALIZED VIEW price_1h AS (SELECT sym, min(price) AS price, ts FROM base_price SAMPLE BY 1h)");
            demote();
            promote();
            final long pendingTxn4 = viewState().getPendingPromoteDefinitionSeqTxn();
            Assert.assertTrue(pendingTxn4 > 0);
            spinCount.set(0);
            txnOpenCount.set(0);
            isCounting.set(true);
            seamHolder[0] = () -> {
                if (spinCount.incrementAndGet() >= 2) {
                    engine.getTableSequencerAPI().updateWriterTxns(viewToken(), pendingTxn4, pendingTxn4);
                } else {
                    viewState().setOnDefinitionWaitForTesting(seamHolder[0]);
                }
            };
            viewState().setOnDefinitionWaitForTesting(seamHolder[0]);
            try {
                execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-13T12:00:00' TO '2024-09-13T13:00:00'");
            } finally {
                viewState().setOnDefinitionWaitForTesting(null);
                isCounting.set(false);
            }
            Assert.assertEquals(2, spinCount.get());
            Assert.assertEquals(0, txnOpenCount.get());
            Assert.assertEquals(-1, viewState().getPendingPromoteDefinitionSeqTxn());
            drainWalAndMatViewQueues();
        });
    }

    @Test
    public void testReconcilePendingRefreshWalHandlesUncommittedStateFile() throws Exception {
        // B8: reconcilePendingRefreshWal() must use BlockFileReader.ofCommitted() so a 0-byte or version-0
        // uncommitted _mv.s alongside a queued SQL (boot) or MAT_VIEW_DEFINITION (promote) clears
        // pendingRefreshWalSeqTxn and refreshes instead of livelocking forever.
        assertMemoryLeak(() -> {
            for (boolean isVersionZero : new boolean[]{false, true}) {
                for (boolean isPromote : new boolean[]{false, true}) {
                    execute("DROP MATERIALIZED VIEW IF EXISTS price_1h");
                    execute("DROP TABLE IF EXISTS base_price");
                    drainWalQueue();

                    setClock("2024-09-13T12:30:00");
                    createBase("('a', 1.0, '2024-09-13T12:05'), ('a', 9.0, '2024-09-13T12:15')");
                    execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
                    drainWalQueue();

                    // Leave an uncommitted _mv.s (either 0-byte or header-only version 0).
                    try (Path path = new Path()) {
                        path.of(configuration.getDbRoot()).concat(viewToken()).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME);
                        if (isVersionZero) {
                            try (BlockFileWriter writer = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode())) {
                                writer.of(path.$());
                                // Close without calling commit() -> version stays 0 on disk.
                            }
                        } else {
                            final long fd = configuration.getFilesFacade().openRW(path.$(), configuration.getWriterFileOpenOpts());
                            Assert.assertTrue(fd > 0);
                            configuration.getFilesFacade().close(fd);
                        }
                    }

                    if (isPromote) {
                        execute("ALTER MATERIALIZED VIEW price_1h AS (SELECT sym, max(price) AS price, ts FROM base_price SAMPLE BY 1h)");
                        demote();
                        promote();
                        Assert.assertTrue(viewState().getPendingRefreshWalSeqTxn() > 0);
                        drainWalQueue();
                        execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                        drainMatViewQueue(engine);
                        drainWalQueue();
                        Assert.assertEquals(-1, viewState().getPendingRefreshWalSeqTxn());
                        assertViewRows("""
                                sym\tprice\tts
                                a\t9.0\t2024-09-13T12:00:00.000000Z
                                """);
                    } else {
                        execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
                        restartEngine((restarted, context) -> {
                            final TableToken vt = restarted.verifyTableName("price_1h");
                            final MatViewState st = restarted.getMatViewStateStore().getViewState(vt);
                            Assert.assertNotNull(st);
                            Assert.assertTrue(st.getPendingRefreshWalSeqTxn() > 0);
                            drainWalQueue(restarted);
                            restarted.execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL", context);
                            drainMatViewQueue(restarted);
                            drainWalQueue(restarted);
                            Assert.assertEquals(-1, st.getPendingRefreshWalSeqTxn());
                            assertQuery("price_1h ORDER BY ts, sym")
                                    .withEngine(restarted)
                                    .withContext(context)
                                    .timestamp("ts")
                                    .noLeakCheck()
                                    .expectSize()
                                    .returns(replaceTs("""
                                            sym\tprice\tts
                                            a\t9.0\t2024-09-13T12:00:00.000000Z
                                            """));
                        });
                    }
                }
            }
        });
    }

    @Test
    public void testRefreshJobSyncViewDefinitionSteadyStateZeroCallsAndWindowP2SingleCall() throws Exception {
        // Verifies MatViewRefreshJob performs 0 syncViewDefinition calls in steady state across FULL, INCREMENTAL,
        // RANGE, and IMMEDIATE refreshes, and exactly 1 call on the first refresh after Window P2 drift.
        final String minSql = "SELECT sym, min(price) AS price, ts FROM base_price SAMPLE BY 1h";
        final String maxSql = "SELECT sym, max(price) AS price, ts FROM base_price SAMPLE BY 1h";
        assertMemoryLeak(() -> {
            createBase("('a', 1.0, '2024-09-13T12:05'), ('a', 9.0, '2024-09-13T12:15')");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH IMMEDIATE DEFERRED AS (" + minSql + ") PARTITION BY DAY");
            drainWalQueue();
            setClock("2024-09-13T12:30:00");

            final AtomicInteger syncCalls = new AtomicInteger();
            demote();
            final MatViewStateStoreImpl steadyInner = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(steadyInner);
            install(new ForwardingMatViewStateStore(steadyInner) {
                @Override
                public void syncViewDefinition(
                        TableToken matViewToken,
                        MatViewState state,
                        MatViewDefinition expected,
                        MatViewDefinition updated
                ) {
                    syncCalls.incrementAndGet();
                    super.syncViewDefinition(matViewToken, state, expected, updated);
                }
            });

            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();
            execute("INSERT INTO base_price VALUES ('a', 2.0, '2024-09-13T12:20')");
            drainWalAndMatViewQueues();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainMatViewQueue(engine);
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-09-13T12:00' TO '2024-09-13T13:00'");
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(0, syncCalls.get());

            // Window P2 drift: exactly 1 syncViewDefinition call on the first refresh, 0 on subsequent refreshes.
            demote();
            final MatViewStateStoreImpl p2Inner = new MatViewStateStoreImpl(engine);
            engine.hydrateMatViewStateStore(p2Inner);
            try (WalWriter writer = engine.getWalWriter(viewToken())) {
                writer.appendMatViewDefinition("base_price", maxSql, false, MatViewState.BASE_TABLE_ID_UNKNOWN, 0);
            }
            drainWalQueue();
            install(new ForwardingMatViewStateStore(p2Inner) {
                @Override
                public void syncViewDefinition(
                        TableToken matViewToken,
                        MatViewState state,
                        MatViewDefinition expected,
                        MatViewDefinition updated
                ) {
                    syncCalls.incrementAndGet();
                    super.syncViewDefinition(matViewToken, state, expected, updated);
                }
            });

            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(1, syncCalls.get());
            Assert.assertEquals(maxSql, viewState().getViewDefinition().getMatViewSql());
            assertViewRows("""
                    sym\tprice\tts
                    a\t9.0\t2024-09-13T12:00:00.000000Z
                    """);

            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();
            Assert.assertEquals(1, syncCalls.get());
        });
    }

    private static WorkerPool newFiberHostPool() {
        return new WorkerPool(new WorkerPoolConfiguration() {
            @Override
            public int getFiberMaxLiveCount() {
                return 1;
            }

            @Override
            public int getFiberRetainedCount() {
                return 1;
            }

            @Override
            public String getPoolName() {
                return "mat-view-state-file-fiber-test";
            }

            @Override
            public int getWorkerCount() {
                return 1;
            }

            @Override
            public WorkerPoolMode getWorkerPoolMode() {
                return WorkerPoolMode.FIBER_HOST;
            }
        });
    }

    private static void runRefreshOnFiber() throws Exception {
        final WorkerPool pool = newFiberHostPool();
        final FiberRuntime runtime = pool.getFiberRuntime();
        final MatViewRefreshJob job = new MatViewRefreshJob(engine, 1, runtime);
        pool.assign(job);
        try {
            while (job.run()) {
                TestUtils.assertEventually(() -> {
                    runtime.drain(8);
                    Assert.assertEquals(0, runtime.getOutstandingTaskCount());
                });
            }
        } finally {
            runtime.beginQuiesce();
            TestUtils.assertEventually(() -> {
                runtime.drain(8);
                Assert.assertEquals(FiberRuntimeState.CLOSED, runtime.state());
            });
            Assert.assertTrue(pool.haltWithin(TimeUnit.SECONDS.toNanos(10)));
        }
    }

    private static MatViewStateReader readStateFile() {
        return readStateFile(viewToken());
    }

    private static MatViewStateReader readStateFile(TableToken token) {
        try (Path path = new Path(); BlockFileReader reader = new BlockFileReader(configuration)) {
            reader.of(path.of(configuration.getDbRoot()).concat(token).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$());
            return new MatViewStateReader().of(reader, token);
        }
    }

    private static FilesFacade stateWriteFailingFilesFacade(AtomicBoolean isStateWriteFailing) {
        return new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (isStateWriteFailing.get() && Utf8s.containsAscii(name, MatViewState.MAT_VIEW_STATE_FILE_NAME)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
    }

    private static void setClock(String ts) {
        currentMicros = parseFloorPartialTimestamp(ts + ".000000Z");
    }

    private static MatViewState viewState() {
        final MatViewState state = engine.getMatViewStateStore().getViewState(viewToken());
        Assert.assertNotNull(state);
        return state;
    }

    private static TableToken viewToken() {
        return engine.verifyTableName("price_1h");
    }

    private void appendViewRow(WalWriter writer, String sym, String ts) {
        final TableWriter.Row row = writer.newRow(ts(ts));
        row.putSym(0, sym);
        row.putDouble(1, 99.0);
        row.append();
    }

    // b's records: frontier anchor D-1 19:00, bucket end D-3 19:00
    private void assertBackfillRecords(MatViewStateReader file) {
        Assert.assertEquals(ts("2024-09-12T19:00:00"), file.getBackfillFrontier());
        Assert.assertEquals(ts("2024-09-10T19:00:00"), file.getBackfillBucketEnd());
    }

    private void assertLoadMatViewReadStateFaultPreservesStateFile(
            boolean isNonWalBase,
            boolean isMmapFault,
            boolean isPromote
    ) throws Exception {
        final AtomicInteger faultCount = new AtomicInteger();
        final AtomicBoolean isFaultArmed = new AtomicBoolean();
        final AtomicLong txnLogFd = new AtomicLong(-1);
        final StringSink txnLogSuffix = new StringSink();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                if (fd != -1) {
                    txnLogFd.compareAndSet(fd, -1);
                }
                return super.close(fd);
            }

            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (isFaultArmed.get() && isMmapFault && fd != -1 && fd == txnLogFd.get()) {
                    faultCount.incrementAndGet();
                    return -1;
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long openRO(LPSZ name) {
                if (isFaultArmed.get() && txnLogSuffix.length() > 0 && Utf8s.endsWithAscii(name, txnLogSuffix)) {
                    if (!isMmapFault) {
                        faultCount.incrementAndGet();
                        return -1;
                    }
                    final long fd = super.openRO(name);
                    txnLogFd.set(fd);
                    return fd;
                }
                return super.openRO(name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                if (isFaultArmed.get() && txnLogSuffix.length() > 0 && Utf8s.endsWithAscii(name, txnLogSuffix)) {
                    if (!isMmapFault) {
                        faultCount.incrementAndGet();
                        return -1;
                    }
                    final long fd = super.openRONoCache(name);
                    txnLogFd.set(fd);
                    return fd;
                }
                return super.openRONoCache(name);
            }
        };

        assertMemoryLeak(ff, () -> {
            setClock("2024-09-13T12:30:00");
            createBase("('a', 10.0, '2024-09-11T00:00'), ('a', 2.0, '2024-09-11T12:00'), ('a', 30.0, '2024-09-13T12:00')");
            execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
            execute("INSERT INTO base_price VALUES ('a', 35.0, '2024-09-13T12:10')");
            drainWalAndMatViewQueues();

            final int b1Id = engine.verifyTableName("base_price").getTableId();
            final long b1Txn = baseTableTxn();
            final long expectedFloor = ts("2024-09-11T12:00:00");
            Assert.assertTrue(b1Txn > 0);
            Assert.assertEquals(b1Txn, viewState().getLastRefreshBaseTxn());
            Assert.assertEquals(b1Id, viewState().getBaseTableId());
            Assert.assertEquals(expectedFloor, viewState().getLastRefreshFrozenBoundaryFloor());
            Assert.assertEquals(48, viewState().getLastRefreshFrozenBoundaryLimitHoursOrMonths());

            execute("CREATE TABLE base_b2 (sym SYMBOL, price DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_b2 VALUES ('a', 777.0, '2024-09-11T00:00'), ('a', 300.0, '2024-09-13T12:00')");
            drainWalQueue();

            execute("DROP TABLE base_price");
            drainWalQueue();
            if (isNonWalBase) {
                execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            }

            txnLogSuffix.clear();
            txnLogSuffix.put(viewToken().getDirName())
                    .put(Files.SEPARATOR).put(WalUtils.SEQ_DIR)
                    .put(Files.SEPARATOR).put(WalUtils.TXNLOG_FILE_NAME);

            // The load fails on the fault, so the view's state stays as the load created it, not read from _mv.s.
            try {
                if (isPromote) {
                    demote();
                    isFaultArmed.set(true);
                    try {
                        promote();
                    } finally {
                        isFaultArmed.set(false);
                    }
                    Assert.assertTrue(faultCount.get() > 0);
                    Assert.assertEquals(-1, viewState().getLastRefreshBaseTxn());
                    drainWalAndMatViewQueues();
                } else {
                    engine.releaseInactive();
                    engine.releaseAllWriters();
                    try (
                            CairoEngine restarted = new CairoEngine(configuration);
                            SqlExecutionContext restartedContext = TestUtils.createSqlExecutionCtx(restarted)
                    ) {
                        restarted.load();
                        isFaultArmed.set(true);
                        try {
                            restarted.buildViewGraphs();
                        } finally {
                            isFaultArmed.set(false);
                        }
                        Assert.assertTrue(faultCount.get() > 0);
                        final MatViewState restartedState = restarted.getMatViewStateStore().getViewState(viewToken());
                        Assert.assertNotNull(restartedState);
                        Assert.assertEquals(-1, restartedState.getLastRefreshBaseTxn());
                        drainWalAndMatViewQueues(restarted);
                    }
                }
            } finally {
                isFaultArmed.set(false);
            }

            // _mv.s on disk must keep its real state instead of being overwritten with -1 / LONG_NULL / 0.
            final MatViewStateReader persisted = readStateFile();
            Assert.assertEquals(b1Txn, persisted.getLastRefreshBaseTxn());
            Assert.assertEquals(b1Id, persisted.getBaseTableId());
            Assert.assertEquals(expectedFloor, persisted.getFrozenBoundaryFloor());
            Assert.assertEquals(48, persisted.getFrozenBoundaryLimitHoursOrMonths());

            // Recover cleanly after the transient fault clears: WITH BASE + RESUME SKIP BACKLOG must preserve
            // gap row 2024-09-11T12:00 (2.0), and lagging-clock REFRESH FULL must preserve frozen row 2024-09-11T00:00 (10.0).
            if (isPromote) {
                demote();
                promote();
                drainWalAndMatViewQueues();
                execute("ALTER MATERIALIZED VIEW price_1h WITH BASE base_b2 AS (SELECT sym, last(price) AS price, ts FROM base_b2 SAMPLE BY 1h)");
                drainWalAndMatViewQueues();
                execute("REFRESH MATERIALIZED VIEW price_1h RESUME SKIP BACKLOG");
                drainWalAndMatViewQueues();
                assertViewRows("""
                        sym\tprice\tts
                        a\t10.0\t2024-09-11T00:00:00.000000Z
                        a\t2.0\t2024-09-11T12:00:00.000000Z
                        a\t35.0\t2024-09-13T12:00:00.000000Z
                        """);

                setClock("2024-09-10T12:00:00");
                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                drainWalAndMatViewQueues();
                assertViewRows("""
                        sym\tprice\tts
                        a\t10.0\t2024-09-11T00:00:00.000000Z
                        a\t300.0\t2024-09-13T12:00:00.000000Z
                        """);
            } else {
                restartEngine((restarted, context) -> {
                    drainWalAndMatViewQueues(restarted);
                    final TableToken vt = restarted.verifyTableName("price_1h");
                    final MatViewState st = restarted.getMatViewStateStore().getViewState(vt);
                    Assert.assertNotNull(st);
                    Assert.assertTrue(st.isInvalid());
                    Assert.assertEquals(b1Txn, st.getLastRefreshBaseTxn());
                    Assert.assertEquals(b1Id, st.getBaseTableId());
                    Assert.assertEquals(expectedFloor, st.getLastRefreshFrozenBoundaryFloor());
                    Assert.assertEquals(48, st.getLastRefreshFrozenBoundaryLimitHoursOrMonths());

                    restarted.execute("ALTER MATERIALIZED VIEW price_1h WITH BASE base_b2 AS (SELECT sym, last(price) AS price, ts FROM base_b2 SAMPLE BY 1h)", context);
                    drainWalAndMatViewQueues(restarted);
                    restarted.execute("REFRESH MATERIALIZED VIEW price_1h RESUME SKIP BACKLOG", context);
                    drainWalAndMatViewQueues(restarted);
                    assertQuery("price_1h ORDER BY ts, sym")
                            .withEngine(restarted)
                            .withContext(context)
                            .timestamp("ts")
                            .noLeakCheck()
                            .expectSize()
                            .returns(replaceTs("""
                                    sym\tprice\tts
                                    a\t10.0\t2024-09-11T00:00:00.000000Z
                                    a\t2.0\t2024-09-11T12:00:00.000000Z
                                    a\t35.0\t2024-09-13T12:00:00.000000Z
                                    """));

                    setClock("2024-09-10T12:00:00");
                    restarted.execute("REFRESH MATERIALIZED VIEW price_1h FULL", context);
                    drainWalAndMatViewQueues(restarted);
                    assertQuery("price_1h ORDER BY ts, sym")
                            .withEngine(restarted)
                            .withContext(context)
                            .timestamp("ts")
                            .noLeakCheck()
                            .expectSize()
                            .returns(replaceTs("""
                                    sym\tprice\tts
                                    a\t10.0\t2024-09-11T00:00:00.000000Z
                                    a\t300.0\t2024-09-13T12:00:00.000000Z
                                    """));
                });
            }
        });
    }

    // The state file keeps b's records after the live state's write, the state takes them, and a restart loads them.
    private void assertBackfillRecordsKept(MatViewState state) throws Exception {
        assertBackfillRecords(readStateFile());
        Assert.assertEquals(ts("2024-09-12T19:00:00"), state.getBackfillFrontier());
        Assert.assertEquals(ts("2024-09-10T19:00:00"), state.getBackfillBucketEnd());
        Assert.assertEquals(ts("2024-09-12T19:00:00"), state.getPersistedBackfillFrontier());
        Assert.assertEquals(ts("2024-09-10T19:00:00"), state.getPersistedBackfillBucketEnd());
        restartEngine((restarted, context) -> {
            final MatViewState restartedState = restarted.getMatViewStateStore().getViewState(restarted.verifyTableName("price_1h"));
            Assert.assertNotNull(restartedState);
            Assert.assertEquals(ts("2024-09-12T19:00:00"), restartedState.getBackfillFrontier());
            Assert.assertEquals(ts("2024-09-10T19:00:00"), restartedState.getBackfillBucketEnd());
        });
    }

    private void assertStateFileAbsentOrEmptyFrontier() {
        try (Path path = new Path()) {
            path.of(configuration.getDbRoot()).concat(viewToken()).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME);
            if (configuration.getFilesFacade().exists(path.$())) {
                final MatViewStateReader file = readStateFile();
                Assert.assertEquals(Long.MIN_VALUE, file.getBackfillFrontier());
                Assert.assertEquals(Long.MIN_VALUE, file.getBackfillBucketEnd());
            }
        }
    }

    private void assertStateFileRecords(long frontier, long bucketEnd) {
        final MatViewStateReader file = readStateFile();
        Assert.assertEquals(frontier, file.getBackfillFrontier());
        Assert.assertEquals(bucketEnd, file.getBackfillBucketEnd());
    }

    private void assertViewRows(String expected) throws Exception {
        assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs(expected));
    }

    private long baseTableTxn() {
        return engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("base_price"));
    }

    private void createBase(String rows) throws Exception {
        execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO base_price VALUES " + rows);
        drainWalQueue();
    }

    // The setup of the class comment: b accepted, its transaction sequenced in the view's WAL and not applied.
    private void createViewWithAcceptedBackfill() throws Exception {
        createBase("('a', 1.0, '2024-09-10T12:00'), ('a', 2.0, '2024-09-11T12:00'), ('a', 3.0, '2024-09-13T12:00')");
        execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS (" + VIEW_SQL + ") PARTITION BY DAY");
        execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 48 HOURS");
        drainWalQueue();
        setClock("2024-09-13T12:30:00");
        insertBackfill("b", "2024-09-10T18:00:00");
    }

    // Same setup as createViewWithAcceptedBackfill(), with b already applied and persisted in _mv.s.
    private void createViewWithAppliedBackfill() throws Exception {
        createViewWithAcceptedBackfill();
        drainWalQueue();
        assertBackfillRecords(readStateFile());
    }

    // The node stops refreshing views: its WAL apply runs on no view state, as on a replica.
    private void demote() {
        Misc.free(forwardingStore.swapDelegate(NoOpMatViewStateStore.INSTANCE));
    }

    private String eventFileSuffixForSeqTxn(long seqTxn) {
        try (TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(viewToken(), seqTxn - 1)) {
            Assert.assertTrue(cursor.hasNext());
            Assert.assertEquals(seqTxn, cursor.getTxn());
            return viewToken().getDirName() + Files.SEPARATOR
                    + WalUtils.WAL_NAME_BASE + cursor.getWalId() + Files.SEPARATOR
                    + cursor.getSegmentId() + Files.SEPARATOR
                    + WalUtils.EVENT_FILE_NAME;
        }
    }

    private void insertBackfill(String sym, String ts) throws Exception {
        execute("INSERT INTO price_1h VALUES ('" + sym + "', 99.0, '" + ts + "')");
    }

    private void install(MatViewStateStore target) {
        Misc.free(forwardingStore.swapDelegate(target));
    }

    private void promote() {
        final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
        engine.hydrateMatViewStateStore(target);
        install(target);
    }

    // The view as createViewWithAcceptedBackfill() leaves it; after a demote, the promote loads the view, and b
    // applies before the new store is installed: the file holds b's records, the state only the accepted ones.
    private MatViewState promoteWhileBackfillApplies() throws Exception {
        createViewWithAcceptedBackfill();
        demote();
        final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
        engine.hydrateMatViewStateStore(target);
        drainWalQueue();
        install(target);
        final MatViewState state = viewState();
        Assert.assertEquals(Long.MIN_VALUE, state.getBackfillFrontier());
        Assert.assertEquals(ts("2024-09-12T19:00:00"), state.getAcceptedBackfillFrontier());
        assertBackfillRecords(readStateFile());
        return state;
    }

    // The new primary's clock reads D-2 12:00, and it runs a FULL refresh, then applies the view's WAL.
    private void refreshFullBehindOldClock() throws Exception {
        setClock("2024-09-11T12:00:00");
        execute("REFRESH MATERIALIZED VIEW price_1h FULL");
        drainMatViewQueue(engine);
        drainWalQueue();
    }

    private String replaceTs(String expected) {
        return ColumnType.isTimestampMicro(timestampType.getTimestampType()) ? expected : expected.replace(".000000Z", ".000000000Z");
    }

    // Stops the engine and starts another one on the same data directory, which loads the views from disk.
    private void restartEngine(RestartedEngineCheck check) throws Exception {
        engine.releaseInactive();
        engine.releaseAllWriters();
        try (
                CairoEngine restarted = new CairoEngine(configuration);
                SqlExecutionContext restartedContext = TestUtils.createSqlExecutionCtx(restarted)
        ) {
            restarted.load();
            restarted.buildViewGraphs();
            check.run(restarted, restartedContext);
        }
    }

    private long ts(String ts) {
        return timestampType.getDriver().fromMicros(parseFloorPartialTimestamp(ts + ".000000Z"));
    }

    @FunctionalInterface
    private interface RestartedEngineCheck {
        void run(CairoEngine restarted, SqlExecutionContext context) throws Exception;
    }
}
