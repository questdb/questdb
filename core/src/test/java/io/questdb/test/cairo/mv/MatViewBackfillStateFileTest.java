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

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.mv.ForwardingMatViewStateStore;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateReader;
import io.questdb.cairo.mv.MatViewStateStore;
import io.questdb.cairo.mv.MatViewStateStoreImpl;
import io.questdb.cairo.mv.NoOpMatViewStateStore;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.std.FilesFacade;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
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

import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.atomic.AtomicBoolean;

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
        // as pending, which every refresh waits for, and stops its walk there; a promote records no pending
        // definition, so its walk goes on and records b, and the FULL refresh that runs before either applies keeps b.
        assertMemoryLeak(() -> {
            createViewWithAcceptedBackfill();
            execute("ALTER MATERIALIZED VIEW price_1h AS (SELECT sym, max(price) AS price, ts FROM base_price SAMPLE BY 1h)");
            demote();
            promote();
            final MatViewState state = viewState();
            Assert.assertEquals(-1, state.getPendingDefinitionSeqTxn());
            Assert.assertEquals(ts("2024-09-12T19:00:00"), state.getAcceptedBackfillFrontier());
            Assert.assertEquals(ts("2024-09-10T19:00:00"), state.getAcceptedBackfillBucketEnd());
            refreshFullBehindOldClock();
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
