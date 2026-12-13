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
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.mv.MatViewBackfillValidator;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateStoreImpl;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.wal.DefaultWalListener;
import io.questdb.cairo.wal.WalListener;
import io.questdb.cairo.wal.WalTxnType;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cutlass.http.DefaultHttpServerConfiguration;
import io.questdb.cutlass.http.processors.LineHttpProcessorConfiguration;
import io.questdb.cutlass.line.tcp.DefaultColumnTypes;
import io.questdb.cutlass.qwp.server.QwpTudCache;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.griffin.engine.ops.AlterOperationBuilder;
import io.questdb.std.Files;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.wal.WalEventFlushFaultFacade;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * A materialized view without REFRESH LIMIT refuses backfill, and the refusal is permanent unless the view gains a
 * limit without user action: once its WAL applies an ALTER MATERIALIZED VIEW ... SET REFRESH LIMIT that a statement on
 * this node is writing or sequenced, or that its WAL held unapplied at boot. Covers the records behind
 * {@link CairoEngine#isMatViewBackfillOpening(TableToken)}: the statement's, the boot load's claims, the WAL apply's
 * per transaction, per run and by RESUME WAL FROM TXN, and the order in which the check reads them.
 */
public class MatViewRefreshLimitPendingTest extends AbstractCairoTest {
    // the refusal of a view that gains no limit without a DDL
    private static final String GATE_MESSAGE = "cannot modify materialized view [view=price_1h]";
    // the SQL of ALTER MATERIALIZED VIEW ... AS: the view's columns, with the highest price of the hour
    private static final String MAX_SQL = "SELECT sym, max(price) AS price, ts FROM base_price SAMPLE BY 1h";
    // the refusal of a view that gains a limit once its WAL applies an ALTER
    private static final String PENDING_MESSAGE = "cannot modify materialized view until its REFRESH LIMIT applies [view=price_1h]";

    @Test
    public void testBackfillOpeningReadsCountBeforePending() throws Exception {
        // A statement leaves the count of statements in flight only after it recorded its ALTER, so a check that reads
        // the count first sees the statement either in flight or recorded. Here the statement records and leaves the
        // count right after the check read the count: the check still answers that a limit is on its way.
        assertMemoryLeak(() -> {
            createRefreshedView();
            final TableToken viewToken = viewToken();
            final MatViewState state = viewState();
            final long limitSeqTxn = viewSeqTxn() + 1;
            final CountDownLatch sequenced = new CountDownLatch(1);
            final CountDownLatch released = new CountDownLatch(1);
            final AtomicReference<Throwable> statementFailure = new AtomicReference<>();
            state.setOnRefreshLimitSequencedForTesting(() -> {
                sequenced.countDown();
                try {
                    Assert.assertTrue(released.await(30, TimeUnit.SECONDS));
                } catch (Throwable th) {
                    statementFailure.compareAndSet(null, th);
                }
            });
            final Thread statement = new Thread(() -> {
                try (SqlExecutionContext context = TestUtils.createSqlExecutionCtx(engine)) {
                    engine.execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR", context);
                } catch (Throwable th) {
                    statementFailure.compareAndSet(null, th);
                } finally {
                    Path.clearThreadLocals();
                }
            });
            statement.start();
            try {
                Assert.assertTrue(sequenced.await(30, TimeUnit.SECONDS));
                // the view's sequencer holds the ALTER, its state does not record it yet
                Assert.assertEquals(limitSeqTxn, viewSeqTxn());
                Assert.assertEquals(-1, state.getPendingRefreshLimitSeqTxnForTesting());
                final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
                state.setOnBackfillOpeningCountReadForTesting(() -> {
                    try {
                        released.countDown();
                        statement.join();
                        Assert.assertEquals(limitSeqTxn, state.getPendingRefreshLimitSeqTxnForTesting());
                    } catch (Throwable th) {
                        seamFailure.compareAndSet(null, th);
                    }
                });
                Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken));
                if (seamFailure.get() != null) {
                    throw new AssertionError(seamFailure.get());
                }
            } finally {
                released.countDown();
                statement.join();
            }
            if (statementFailure.get() != null) {
                throw new AssertionError(statementFailure.get());
            }
            Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken));
            drainWalQueue();
            Assert.assertTrue(engine.isBackfillableMatView(viewToken));
        });
    }

    @Test
    public void testBackfillOpeningReadsDefinitionAfterCount() throws Exception {
        // The WAL apply of the ALTER runs right after the check read the count: the check reads both records and the
        // definition after it, and finds the limit applied. A check that read the definition first would miss both the
        // pending record, passed by then, and the limit.
        assertMemoryLeak(() -> {
            createRefreshedView();
            final TableToken viewToken = viewToken();
            final MatViewState state = viewState();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            final long limitSeqTxn = viewSeqTxn();
            state.setOnBackfillOpeningCountReadForTesting(() -> drainWalQueue());
            Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken));
            Assert.assertEquals(limitSeqTxn, state.getWalAppliedSeqTxnForTesting());
            Assert.assertEquals(limitSeqTxn, state.getPendingRefreshLimitSeqTxnForTesting());
            Assert.assertTrue(engine.isBackfillableMatView(viewToken));
        });
    }

    @Test
    public void testBackfillOpeningReadsDefinitionAfterRecords() throws Exception {
        // The WAL apply installs the limit before it records the ALTER as passed, so a check that reads the records
        // before the definition finds the ALTER pending or the limit installed. Here the apply runs right after the
        // check read the records: the definition the check reads next has the limit.
        assertMemoryLeak(() -> {
            createRefreshedView();
            final TableToken viewToken = viewToken();
            final MatViewState state = viewState();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            final long limitSeqTxn = viewSeqTxn();
            Assert.assertEquals(limitSeqTxn, state.getPendingRefreshLimitSeqTxnForTesting());
            final AtomicReference<String> afterApply = new AtomicReference<>();
            state.setOnBackfillOpeningRecordsReadForTesting(() -> {
                drainWalQueue();
                afterApply.set("walApplied=" + state.getWalAppliedSeqTxnForTesting() + ", limit=" + state.getViewDefinition().getRefreshLimitHoursOrMonths());
            });
            Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken));
            Assert.assertEquals("walApplied=" + limitSeqTxn + ", limit=1", afterApply.get());
            Assert.assertTrue(engine.isBackfillableMatView(viewToken));
        });
    }

    @Test
    public void testBootClaimOfDefinitionEventEndsAtItsApply() throws Exception {
        // The boot load claims a definition event as a pending REFRESH LIMIT, since it stands for the ALTERs below it,
        // and the WAL apply ends the claim as it applies the event, before the next transaction of its run. Here SET
        // REFRESH LIMIT 0 below the event removes the view's limit, so from the event's apply on the refusal is
        // permanent again. The limit of 1 hour holds until the restart, so a frozen-zone backfill lands in the view's
        // WAL above the event. A refresh that deferred on the event lets the test look at the view as the event's
        // apply wakes it.
        assertMemoryLeak(() -> {
            createRefreshedView();
            setRefreshLimit("1 HOUR");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOUR");
            final long zeroLimitSeqTxn = viewSeqTxn();
            execute("ALTER MATERIALIZED VIEW price_1h AS (" + MAX_SQL + ")");
            final long definitionSeqTxn = viewSeqTxn();
            Assert.assertEquals(definitionSeqTxn, viewState().getPendingDefinitionSeqTxn());
            // the 08:00 bucket ends at the 11:00 boundary bucket floor or below
            execute("INSERT INTO price_1h VALUES ('a', 7.0, '2024-09-10T08:00')");
            final long backfillSeqTxn = viewSeqTxn();
            Assert.assertEquals(zeroLimitSeqTxn + 2, backfillSeqTxn);
            restartEngine((restarted, context) -> {
                final TableToken viewToken = restarted.verifyTableName("price_1h");
                final MatViewState state = restarted.getMatViewStateStore().getViewState(viewToken);
                Assert.assertEquals(definitionSeqTxn, state.getPendingDefinitionSeqTxn());
                Assert.assertEquals(definitionSeqTxn, state.getPendingRefreshLimitSeqTxnForTesting());
                Assert.assertTrue(restarted.isBackfillableMatView(viewToken));
                Assert.assertTrue(restarted.isMatViewBackfillOpening(viewToken));
                // a refresh defers on the pending definition
                restarted.getMatViewStateStore().enqueueIncrementalRefresh(viewToken);
                drainMatViewQueue(restarted);
                Assert.assertTrue(state.hasDeferredDefinitionRefreshForTesting());
                final AtomicReference<String> atDefinitionApply = new AtomicReference<>();
                state.setOnDeferredDefinitionClaimForTesting(() -> atDefinitionApply.set(
                        "opening=" + restarted.isMatViewBackfillOpening(viewToken)
                                + ", backfillable=" + restarted.isBackfillableMatView(viewToken)
                                + ", walApplied=" + state.getWalAppliedSeqTxnForTesting()
                                + ", writerTxn=" + restarted.getTableSequencerAPI().getTxnTracker(viewToken).getWriterTxn()
                ));
                drainWalQueue(restarted);
                // within the run, before the backfill above the event applies
                Assert.assertEquals(
                        "opening=false, backfillable=false, walApplied=" + definitionSeqTxn + ", writerTxn=" + (zeroLimitSeqTxn - 1),
                        atDefinitionApply.get()
                );
                Assert.assertEquals(backfillSeqTxn, state.getWalAppliedSeqTxnForTesting());
                Assert.assertFalse(restarted.isMatViewBackfillOpening(viewToken));
                assertQwpGateRefusal(restarted, false);
                assertViewRows(restarted, context, """
                        sym\tprice\tts
                        a\t7.0\t2024-09-10T08:00:00.000000Z
                        a\t8.0\t2024-09-10T10:00:00.000000Z
                        a\t9.0\t2024-09-10T12:00:00.000000Z
                        """);
            });
        });
    }

    @Test
    public void testBootClaimsConservativeAlter() throws Exception {
        // The view's WAL keeps an ALTER as its statement text alone, so the boot load claims any SQL transaction it
        // holds unapplied as a pending REFRESH LIMIT: a SET TTL counts until its apply passes it. A statement on this
        // node records only a SET REFRESH LIMIT to a non-zero limit, so the same SET TTL counts for nothing before the
        // restart. Refresh commits are no ALTERs: a view whose WAL holds only those claims nothing.
        assertMemoryLeak(() -> {
            createRefreshedView();
            execute("INSERT INTO base_price VALUES ('a', 10.0, '2024-09-10T12:10')");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainMatViewQueue(engine);
            final long refreshSeqTxn = viewSeqTxn();
            Assert.assertTrue(engine.getTableSequencerAPI().getTxnTracker(viewToken()).getWriterTxn() < refreshSeqTxn);
            restartEngine((restarted, context) -> {
                final TableToken viewToken = restarted.verifyTableName("price_1h");
                final MatViewState state = restarted.getMatViewStateStore().getViewState(viewToken);
                Assert.assertEquals(-1, state.getPendingRefreshLimitSeqTxnForTesting());
                Assert.assertFalse(restarted.isMatViewBackfillOpening(viewToken));
                assertQwpGateRefusal(restarted, false);
                drainWalQueue(restarted);
                Assert.assertEquals(refreshSeqTxn, state.getWalAppliedSeqTxnForTesting());
            });

            execute("ALTER MATERIALIZED VIEW price_1h SET TTL 2 DAYS");
            final long ttlSeqTxn = viewSeqTxn();
            Assert.assertEquals(-1, viewState().getPendingRefreshLimitSeqTxnForTesting());
            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken()));
            assertQwpGateRefusal(engine, false);
            restartEngine((restarted, context) -> {
                final TableToken viewToken = restarted.verifyTableName("price_1h");
                final MatViewState state = restarted.getMatViewStateStore().getViewState(viewToken);
                Assert.assertEquals(ttlSeqTxn, state.getPendingRefreshLimitSeqTxnForTesting());
                Assert.assertTrue(restarted.isMatViewBackfillOpening(viewToken));
                assertQwpGateRefusal(restarted, true);
                drainWalQueue(restarted);
                Assert.assertEquals(ttlSeqTxn, state.getWalAppliedSeqTxnForTesting());
                Assert.assertFalse(restarted.isMatViewBackfillOpening(viewToken));
                assertQwpGateRefusal(restarted, false);
            });
        });
    }

    @Test
    public void testBootClaimsDefinitionEventAboveRefreshLimit() throws Exception {
        // The boot load walks the view's unapplied WAL from the newest record down and stops at a definition event, so
        // it never reads the SET REFRESH LIMIT below one. It claims the event instead, which stands for every ALTER below
        // it: the view answers as one that gains a limit until its WAL applies the event.
        assertMemoryLeak(() -> {
            createRefreshedView();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            final long limitSeqTxn = viewSeqTxn();
            execute("ALTER MATERIALIZED VIEW price_1h AS (" + MAX_SQL + ")");
            final long definitionSeqTxn = viewSeqTxn();
            Assert.assertEquals(limitSeqTxn + 1, definitionSeqTxn);
            restartEngine((restarted, context) -> {
                final TableToken viewToken = restarted.verifyTableName("price_1h");
                final MatViewState state = restarted.getMatViewStateStore().getViewState(viewToken);
                Assert.assertEquals(definitionSeqTxn, state.getPendingDefinitionSeqTxn());
                Assert.assertEquals(definitionSeqTxn, state.getPendingRefreshLimitSeqTxnForTesting());
                Assert.assertFalse(restarted.isBackfillableMatView(viewToken));
                Assert.assertTrue(restarted.isMatViewBackfillOpening(viewToken));
                assertQwpGateRefusal(restarted, true);
                drainWalQueue(restarted);
                Assert.assertTrue(state.hasAppliedDefinition(definitionSeqTxn));
                Assert.assertEquals(MAX_SQL, state.getViewDefinition().getMatViewSql());
                Assert.assertEquals(definitionSeqTxn, state.getWalAppliedSeqTxnForTesting());
                Assert.assertTrue(restarted.isBackfillableMatView(viewToken));
                Assert.assertTrue(restarted.isMatViewBackfillOpening(viewToken));
            });
        });
    }

    @Test
    public void testBootClaimsUnappliedRefreshLimit() throws Exception {
        // A restart between the ALTER's return and its apply loses the statement's record. The boot load finds the
        // ALTER unapplied in the view's WAL and claims it, so the view answers as one that gains a limit until the WAL
        // apply, which runs once the engine is up, applies it. A later SET REFRESH LIMIT 0 makes the refusal permanent
        // again from its apply on.
        assertMemoryLeak(() -> {
            createRefreshedView();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            final long limitSeqTxn = viewSeqTxn();
            Assert.assertFalse(engine.isBackfillableMatView(viewToken()));
            Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken()));
            restartEngine((restarted, context) -> {
                final TableToken viewToken = restarted.verifyTableName("price_1h");
                final MatViewState state = restarted.getMatViewStateStore().getViewState(viewToken);
                Assert.assertEquals(limitSeqTxn, state.getPendingRefreshLimitSeqTxnForTesting());
                Assert.assertEquals(-1, state.getWalAppliedSeqTxnForTesting());
                Assert.assertFalse(restarted.isBackfillableMatView(viewToken));
                Assert.assertTrue(restarted.isMatViewBackfillOpening(viewToken));
                assertQwpGateRefusal(restarted, true);
                drainWalQueue(restarted);
                Assert.assertEquals(limitSeqTxn, state.getWalAppliedSeqTxnForTesting());
                Assert.assertTrue(restarted.isBackfillableMatView(viewToken));
                Assert.assertTrue(restarted.isMatViewBackfillOpening(viewToken));
                restarted.execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOUR", context);
                drainWalQueue(restarted);
                Assert.assertFalse(restarted.isBackfillableMatView(viewToken));
                Assert.assertFalse(restarted.isMatViewBackfillOpening(viewToken));
                assertQwpGateRefusal(restarted, false);
            });
        });
    }

    @Test
    public void testBootClaimsUnreadableRecordUntilItsRunEnds() throws Exception {
        // The boot load cannot read the newest record of the view's unapplied WAL. The record may be a SET REFRESH
        // LIMIT, so the load claims it, and the claim lasts until the WAL apply run that passes the record ends, which
        // reads the record fine: a refresh commit, so the refusal is permanent again. NOSYNC: under ADAPTIVE the
        // engine's recovery pass reads the view's WAL before the load.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        final AtomicBoolean isFailingEventOpen = new AtomicBoolean();
        final StringSink viewWalDir = new StringSink();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (viewWalDir.length() > 0 && Utf8s.containsAscii(name, viewWalDir)
                        && Utf8s.endsWithAscii(name, Files.SEPARATOR + WalUtils.EVENT_FILE_NAME)
                        && isFailingEventOpen.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createRefreshedView();
            viewWalDir.put(viewToken().getDirName()).put(Files.SEPARATOR).put(WalUtils.WAL_NAME_BASE);
            execute("INSERT INTO base_price VALUES ('a', 10.0, '2024-09-10T12:10')");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainMatViewQueue(engine);
            final long refreshSeqTxn = viewSeqTxn();
            restartEngine(restarted -> isFailingEventOpen.set(true), (restarted, context) -> {
                Assert.assertFalse("the boot load opened the view's newest event file", isFailingEventOpen.get());
                final TableToken viewToken = restarted.verifyTableName("price_1h");
                final MatViewState state = restarted.getMatViewStateStore().getViewState(viewToken);
                Assert.assertEquals(refreshSeqTxn, state.getPendingRefreshLimitSeqTxnForTesting());
                Assert.assertTrue(restarted.isMatViewBackfillOpening(viewToken));
                assertQwpGateRefusal(restarted, true);
                drainWalQueue(restarted);
                Assert.assertEquals(refreshSeqTxn, state.getWalAppliedSeqTxnForTesting());
                Assert.assertFalse(restarted.isMatViewBackfillOpening(viewToken));
                assertQwpGateRefusal(restarted, false);
                assertViewRows(restarted, context, """
                        sym\tprice\tts
                        a\t8.0\t2024-09-10T10:00:00.000000Z
                        a\t10.0\t2024-09-10T12:00:00.000000Z
                        """);
            });
        });
    }

    @Test
    public void testPromoteClaimsNoPendingRefreshLimit() throws Exception {
        // A promote loads the view's state while the WAL apply runs, which can apply what the view's WAL holds before
        // the new state is installed, so the load claims none of it as pendingRefreshLimitSeqTxn or pendingDefinitionSeqTxn:
        // neither the SET REFRESH LIMIT and the definition event that wait in the view's WAL, nor the record it cannot read.
        // It still seeds the accepted-backfill frontier from the pre-SQL backfill under the applied 1 HOUR limit, skips
        // seeding post-SQL backfills under the stale limit, and records pendingRefreshWalSeqTxn so refreshes reconcile
        // after WAL apply catches up.
        final AtomicBoolean isFailingEventOpen = new AtomicBoolean();
        final StringSink viewWalDir = new StringSink();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (viewWalDir.length() > 0 && Utf8s.containsAscii(name, viewWalDir)
                        && Utf8s.endsWithAscii(name, Files.SEPARATOR + WalUtils.EVENT_FILE_NAME)
                        && isFailingEventOpen.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createRefreshedView();
            setRefreshLimit("1 HOUR");
            viewWalDir.put(viewToken().getDirName()).put(Files.SEPARATOR).put(WalUtils.WAL_NAME_BASE);
            // Pre-SQL backfill under the applied 1 HOUR limit: bucket end 07:00 + 1h = 08:00.
            execute("INSERT INTO price_1h VALUES ('a', 5.0, '2024-09-10T06:00')");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 2 HOURS");
            execute("ALTER MATERIALIZED VIEW price_1h AS (" + MAX_SQL + ")");
            // Post-SQL backfills: 08:00 must NOT be seeded under the stale 1 HOUR limit, and 07:00 is unreadable.
            execute("INSERT INTO price_1h VALUES ('a', 7.0, '2024-09-10T08:00')");
            execute("INSERT INTO price_1h VALUES ('a', 6.0, '2024-09-10T07:00')");
            final long expectedBarrierSeqTxn = viewSeqTxn();
            final MatViewStateStoreImpl target = new MatViewStateStoreImpl(engine);
            try {
                isFailingEventOpen.set(true);
                engine.hydrateMatViewStateStore(target);
                Assert.assertFalse("the promote opened the view's newest event file", isFailingEventOpen.get());
                final MatViewState state = target.getViewState(viewToken());
                Assert.assertNotNull(state);
                Assert.assertEquals(-1, state.getPendingRefreshLimitSeqTxnForTesting());
                Assert.assertEquals(-1, state.getPendingDefinitionSeqTxn());
                // Only the pre-SQL 06:00 backfill is seeded under 1 HOUR (07:00 + 1h = 08:00), not the post-SQL 08:00 one.
                Assert.assertEquals(parseFloorPartialTimestamp("2024-09-10T08:00"), state.getAcceptedBackfillFrontier());
                Assert.assertEquals(expectedBarrierSeqTxn, state.getPendingRefreshWalSeqTxn());
            } finally {
                target.close();
            }
            drainWalQueue();
        });
    }

    @Test
    public void testRefreshLimitAddedThenRemovedInOneRunIsTerminalBeforeRunEnds() throws Exception {
        // One WAL apply run applies SET REFRESH LIMIT 1 HOUR, then SET REFRESH LIMIT 0 HOUR twice, each replacing the
        // view's definition as it applies. The run records each ALTER as passed before it starts the next one, so from
        // the apply of the second ALTER on, the view, again without a limit, answers as one that gains none, before the
        // run ends. The view's definition file opens once per ALTER apply, before the ALTER replaces the definition.
        final AtomicBoolean isObserving = new AtomicBoolean();
        final StringSink definitionFile = new StringSink();
        final StringSink observed = new StringSink();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (isObserving.get() && definitionFile.length() > 0 && Utf8s.endsWithAscii(name, definitionFile)) {
                    final TableToken viewToken = engine.verifyTableName("price_1h");
                    observed.put("opening=").put(engine.isMatViewBackfillOpening(viewToken))
                            .put(", backfillable=").put(engine.isBackfillableMatView(viewToken))
                            .put(", writerTxn=").put(engine.getTableSequencerAPI().getTxnTracker(viewToken).getWriterTxn())
                            .put('\n');
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            createRefreshedView();
            final TableToken viewToken = viewToken();
            definitionFile.put(viewToken.getDirName()).put(Files.SEPARATOR).put(MatViewDefinition.MAT_VIEW_DEFINITION_FILE_NAME);
            final long writerTxn = engine.getTableSequencerAPI().getTxnTracker(viewToken).getWriterTxn();
            Assert.assertEquals(viewSeqTxn(), writerTxn);
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOUR");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOUR");
            Assert.assertEquals(writerTxn + 3, viewSeqTxn());
            Assert.assertEquals(writerTxn + 1, viewState().getPendingRefreshLimitSeqTxnForTesting());
            Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken));
            isObserving.set(true);
            try {
                drainWalQueue();
            } finally {
                isObserving.set(false);
            }
            TestUtils.assertEquals(
                    "opening=true, backfillable=false, writerTxn=" + writerTxn + '\n'
                            + "opening=true, backfillable=true, writerTxn=" + writerTxn + '\n'
                            + "opening=false, backfillable=false, writerTxn=" + writerTxn + '\n',
                    observed
            );
            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken));
            assertQwpGateRefusal(engine, false);
        });
    }

    @Test
    public void testRefreshLimitAlterFailingAtWalAppendRecordsNothing() throws Exception {
        // A SET REFRESH LIMIT whose write to the view's WAL fails before the sequencer takes the ALTER records nothing
        // and leaves the count of statements in flight, so the view keeps the permanent refusal. The next SET REFRESH
        // LIMIT sequences and records its ALTER. ADAPTIVE flushes the view's event file before sequencing, which the
        // test fails once.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        final WalEventFlushFaultFacade ff = new WalEventFlushFaultFacade();
        assertMemoryLeak(ff, () -> {
            createRefreshedView();
            final TableToken viewToken = viewToken();
            final long viewSeqTxn = viewSeqTxn();
            // the pooled WAL writer of the view opens its segment before the fault arms
            engine.getWalWriter(viewToken).close();
            ff.failEventFlush(viewToken.getDirName() + File.separator, false);
            try {
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
                Assert.fail("the ALTER's write to the view's WAL must fail");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "test: prepare failed");
            }
            Assert.assertTrue(ff.hasFired());
            Assert.assertEquals(viewSeqTxn, viewSeqTxn());
            Assert.assertEquals(-1, viewState().getPendingRefreshLimitSeqTxnForTesting());
            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken));
            assertQwpGateRefusal(engine, false);

            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            Assert.assertEquals(viewSeqTxn + 1, viewSeqTxn());
            Assert.assertEquals(viewSeqTxn + 1, viewState().getPendingRefreshLimitSeqTxnForTesting());
            Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken));
            assertQwpGateRefusal(engine, true);
            drainWalQueue();
            Assert.assertTrue(engine.isBackfillableMatView(viewToken));
        });
    }

    @Test
    public void testRefreshLimitApplyFailureKeepsRefusalRetriableUntilResume() throws Exception {
        // The WAL apply of SET REFRESH LIMIT fails to write the view's definition and suspends the view's WAL: the
        // limit is still on its way, so the refusal stays one a retry can pass. RESUME WAL applies the ALTER, and a
        // frozen-zone backfill lands.
        final AtomicBoolean isFailingDefinitionWrite = new AtomicBoolean();
        final StringSink definitionFile = new StringSink();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (definitionFile.length() > 0 && Utf8s.endsWithAscii(name, definitionFile) && isFailingDefinitionWrite.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            createRefreshedView();
            final TableToken viewToken = viewToken();
            definitionFile.put(viewToken.getDirName()).put(Files.SEPARATOR).put(MatViewDefinition.MAT_VIEW_DEFINITION_FILE_NAME);
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            final long limitSeqTxn = viewSeqTxn();
            isFailingDefinitionWrite.set(true);
            drainWalQueue();
            Assert.assertFalse("the apply opened the view's definition file", isFailingDefinitionWrite.get());
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken));
            Assert.assertEquals(limitSeqTxn - 1, viewState().getWalAppliedSeqTxnForTesting());
            Assert.assertFalse(engine.isBackfillableMatView(viewToken));
            Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken));
            assertQwpGateRefusal(engine, true);

            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(viewToken));
            Assert.assertEquals(limitSeqTxn, viewState().getWalAppliedSeqTxnForTesting());
            Assert.assertTrue(engine.isBackfillableMatView(viewToken));
            execute("INSERT INTO price_1h VALUES ('a', 7.0, '2024-09-10T08:00')");
            drainWalQueue();
            assertViewRows(engine, sqlExecutionContext, """
                    sym\tprice\tts
                    a\t7.0\t2024-09-10T08:00:00.000000Z
                    a\t8.0\t2024-09-10T10:00:00.000000Z
                    a\t9.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testRefreshLimitAlterWithoutContextCountsNothing() throws Exception {
        // An ALTER operation that reaches the view's WAL writer without an execution context cannot be written to the
        // WAL, and fails as before: the view counts no SET REFRESH LIMIT in flight for it.
        assertMemoryLeak(() -> {
            createRefreshedView();
            final TableToken viewToken = viewToken();
            final long viewSeqTxn = viewSeqTxn();
            final AlterOperation alter = new AlterOperationBuilder()
                    .ofSetMatViewRefreshLimit(0, viewToken, viewToken.getTableId(), 1)
                    .build();
            alter.withSecurityContext(AllowAllSecurityContext.INSTANCE);
            Assert.assertNull(alter.getRefreshLimitViewState());
            try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
                walWriter.apply(alter, true);
                Assert.fail("an ALTER without a context must not reach the view's WAL");
            } catch (CairoException e) {
                TestUtils.assertEquals("failed to commit ALTER SQL to WAL, sql context is empty [table=price_1h]", e.getFlyweightMessage());
            }
            Assert.assertEquals(viewSeqTxn, viewSeqTxn());
            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken));
        });
    }

    @Test
    public void testResumeWalFromTxnPastRefreshLimitIsTerminal() throws Exception {
        // RESUME WAL FROM TXN skips the view's WAL past a SET REFRESH LIMIT, which then never applies: the view gains no
        // limit, and the refusal is permanent again as soon as RESUME returns, at the gate and at the commit.
        assertMemoryLeak(() -> {
            createRefreshedView();
            final TableToken viewToken = viewToken();
            execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            final long limitSeqTxn = viewSeqTxn();
            drainWalQueue();
            Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken));
            assertQwpGateRefusal(engine, true);

            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL FROM TXN " + (limitSeqTxn + 1));
            Assert.assertEquals(limitSeqTxn, viewState().getWalAppliedSeqTxnForTesting());
            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken));
            assertQwpGateRefusal(engine, false);
            final MatViewBackfillValidator validator = new MatViewBackfillValidator(engine, viewToken);
            final long frozenTs = parseFloorPartialTimestamp("2024-09-10T08:00");
            try {
                validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, frozenTs, frozenTs);
                Assert.fail("the view gained no limit");
            } catch (CairoException e) {
                TestUtils.assertEquals(GATE_MESSAGE, e.getFlyweightMessage());
                Assert.assertTrue(e.isSchemaMismatch());
                Assert.assertFalse(e.isManagedZoneRefusal());
            }
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(viewToken));
            Assert.assertEquals(0, viewState().getViewDefinition().getRefreshLimitHoursOrMonths());
            Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken));
        });
    }

    @Test
    public void testWalApplyOfViewWithoutStateRecordsNothing() throws Exception {
        // A node with materialized views disabled keeps no view states, and still applies a view's WAL: a SET TTL
        // that waits there applies, and the WAL apply's records of its progress have no state to go to.
        assertMemoryLeak(() -> {
            createRefreshedView();
            execute("ALTER MATERIALIZED VIEW price_1h SET TTL 2 DAYS");
            final long ttlSeqTxn = viewSeqTxn();
            setProperty(PropertyKey.CAIRO_MAT_VIEW_ENABLED, "false");
            restartEngine((restarted, context) -> {
                final TableToken viewToken = restarted.verifyTableName("price_1h");
                Assert.assertNull(restarted.getMatViewStateStore().getViewState(viewToken));
                drainWalQueue(restarted);
                Assert.assertFalse(restarted.getTableSequencerAPI().isSuspended(viewToken));
                Assert.assertEquals(ttlSeqTxn, restarted.getTableSequencerAPI().getTxnTracker(viewToken).getWriterTxn());
                try (TableMetadata metadata = restarted.getTableMetadata(viewToken)) {
                    Assert.assertEquals(48, metadata.getTtlHoursOrMonths());
                }
                Assert.assertFalse(restarted.isMatViewBackfillOpening(viewToken));
            });
        });
    }

    @Test
    public void testWriteAtRefreshLimitSequencerCommitCountsAsPending() throws Exception {
        // The view's sequencer commits the ALTER and tells the WAL listener before the statement's write to the view's
        // WAL returns, and so before the statement records the ALTER: a write at that moment finds the statement counted
        // in flight, which it is from before its write to the WAL, and the gate answers with the refusal a retry can
        // pass.
        assertMemoryLeak(() -> {
            createRefreshedView();
            final TableToken viewToken = viewToken();
            final MatViewState state = viewState();
            final long limitSeqTxn = viewSeqTxn() + 1;
            final StringSink observed = new StringSink();
            final AtomicReference<Throwable> listenerFailure = new AtomicReference<>();
            final WalListener listener = engine.getWalListener();
            // The sequencer calls the listener under its write lock, so the callback stays off the view's sequencer and
            // takes the ALTER's seqTxn from the call.
            engine.setWalListener(new DefaultWalListener() {
                @Override
                public void dataTxnCommitted(TableToken tableToken, long txn, long timestamp, int walId, int segmentId, int segmentTxn) {
                    if (!viewToken.equals(tableToken)) {
                        return;
                    }
                    try {
                        observed.put("txn=").put(txn)
                                .put(", opening=").put(engine.isMatViewBackfillOpening(viewToken))
                                .put(", pending=").put(state.getPendingRefreshLimitSeqTxnForTesting())
                                .put(", backfillable=").put(engine.isBackfillableMatView(viewToken))
                                .put('\n');
                        assertQwpGateRefusal(engine, true);
                    } catch (Throwable th) {
                        listenerFailure.compareAndSet(null, th);
                    }
                }
            });
            try {
                execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            } finally {
                engine.setWalListener(listener);
            }
            TestUtils.assertEquals("txn=" + limitSeqTxn + ", opening=true, pending=-1, backfillable=false\n", observed);
            if (listenerFailure.get() != null) {
                throw new AssertionError(listenerFailure.get());
            }
            Assert.assertEquals(limitSeqTxn, viewSeqTxn());
            Assert.assertEquals(limitSeqTxn, state.getPendingRefreshLimitSeqTxnForTesting());
            Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken));
            drainWalQueue();
            Assert.assertTrue(engine.isBackfillableMatView(viewToken));
        });
    }

    @Test
    public void testWriteDuringRefreshLimitStatementCountsAsPending() throws Exception {
        // The view's sequencer holds the ALTER before the statement records it: a write in that window finds the
        // statement in flight, and the gate answers with the refusal a retry can pass.
        assertMemoryLeak(() -> {
            createRefreshedView();
            final TableToken viewToken = viewToken();
            final MatViewState state = viewState();
            final long limitSeqTxn = viewSeqTxn() + 1;
            final AtomicReference<Throwable> seamFailure = new AtomicReference<>();
            final AtomicInteger seamRuns = new AtomicInteger();
            state.setOnRefreshLimitSequencedForTesting(() -> {
                try {
                    seamRuns.incrementAndGet();
                    Assert.assertEquals(limitSeqTxn, viewSeqTxn());
                    Assert.assertEquals(-1, state.getPendingRefreshLimitSeqTxnForTesting());
                    Assert.assertFalse(engine.isBackfillableMatView(viewToken));
                    Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken));
                    assertQwpGateRefusal(engine, true);
                } catch (Throwable th) {
                    seamFailure.compareAndSet(null, th);
                }
            });
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            if (seamFailure.get() != null) {
                throw new AssertionError(seamFailure.get());
            }
            Assert.assertEquals(1, seamRuns.get());
            Assert.assertEquals(limitSeqTxn, state.getPendingRefreshLimitSeqTxnForTesting());
            Assert.assertTrue(engine.isMatViewBackfillOpening(viewToken));
            drainWalQueue();
            Assert.assertTrue(engine.isBackfillableMatView(viewToken));
        });
    }

    // The QWP gate's refusal of a write into the view: one the client retries while the view gains a limit without user
    // action, else one it does not.
    private static void assertQwpGateRefusal(CairoEngine engine, boolean isRetriable) {
        final LineHttpProcessorConfiguration lineConfig = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(engine.getConfiguration());
        try (QwpTudCache cache = new QwpTudCache(engine, true, true, new DefaultColumnTypes(lineConfig), PartitionBy.DAY)) {
            cache.getTableUpdateDetails(AllowAllSecurityContext.INSTANCE, new Utf8String("price_1h"), null, null, 1);
            Assert.fail("the gate must refuse the view");
        } catch (CairoException e) {
            Assert.assertFalse(e.isCritical());
            if (isRetriable) {
                TestUtils.assertEquals(PENDING_MESSAGE, e.getFlyweightMessage());
                Assert.assertTrue(e.isManagedZoneRefusal());
                Assert.assertFalse(e.isSchemaMismatch());
            } else {
                TestUtils.assertEquals(GATE_MESSAGE, e.getFlyweightMessage());
                Assert.assertTrue(e.isSchemaMismatch());
                Assert.assertFalse(e.isManagedZoneRefusal());
            }
        }
    }

    // The base holds rows at 10:10 and 12:00 on 2024-09-10, the FULL refresh builds the view's 10:00 and 12:00 buckets,
    // and the clock reads 12:30: with REFRESH LIMIT 1 HOUR the frozen zone ends at the 11:00 bucket floor. The view has
    // no limit.
    private static void createRefreshedView() throws Exception {
        execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL DEFERRED AS "
                + "(SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h) PARTITION BY DAY");
        execute("INSERT INTO base_price VALUES ('a', 8.0, '2024-09-10T10:10'), ('a', 9.0, '2024-09-10T12:00')");
        drainWalQueue();
        execute("REFRESH MATERIALIZED VIEW price_1h FULL");
        drainWalAndMatViewQueues();
        currentMicros = parseFloorPartialTimestamp("2024-09-10T12:30");
        Assert.assertFalse(engine.isBackfillableMatView(viewToken()));
        Assert.assertFalse(engine.isMatViewBackfillOpening(viewToken()));
    }

    private static void setRefreshLimit(String limit) throws Exception {
        execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT " + limit);
        drainWalAndMatViewQueues();
    }

    private static long viewSeqTxn() {
        return engine.getTableSequencerAPI().lastTxn(viewToken());
    }

    private static MatViewState viewState() {
        return engine.getMatViewStateStore().getViewState(viewToken());
    }

    private static TableToken viewToken() {
        return engine.verifyTableName("price_1h");
    }

    private void assertViewRows(CairoEngine engine, SqlExecutionContext context, String expected) throws Exception {
        assertQuery("price_1h ORDER BY ts").withEngine(engine).withContext(context).timestamp("ts").noLeakCheck().expectSize().returns(expected);
    }

    // Opens a new engine on the database, as a restart does, and runs the check on it, see AlterMatViewAsTest.
    private void restartEngine(RestartedEngineCheck check) throws Exception {
        restartEngine(restarted -> {
        }, check);
    }

    // As restartEngine() above, running the action on the new engine before it loads the tables and views.
    private void restartEngine(Consumer<CairoEngine> beforeLoad, RestartedEngineCheck check) throws Exception {
        engine.releaseInactive();
        engine.releaseAllWriters();
        try (
                CairoEngine restarted = new CairoEngine(configuration);
                SqlExecutionContext restartedContext = TestUtils.createSqlExecutionCtx(restarted)
        ) {
            beforeLoad.accept(restarted);
            restarted.load();
            restarted.buildViewGraphs();
            check.run(restarted, restartedContext);
        }
    }

    @FunctionalInterface
    private interface RestartedEngineCheck {
        void run(CairoEngine restarted, SqlExecutionContext context) throws Exception;
    }
}
