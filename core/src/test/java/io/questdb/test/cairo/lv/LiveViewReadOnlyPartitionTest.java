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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.Job;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.concurrent.atomic.AtomicBoolean;

public class LiveViewReadOnlyPartitionTest extends AbstractLiveViewTest {

    @Test
    public void testColdRestartInitializesReadOnlyPartitionCeilingAndBlocksRawWalEmission() throws Exception {
        assertMemoryLeak(() -> {
            final long day1 = MicrosTimestampDriver.floor("2024-01-01");
            final long day2 = MicrosTimestampDriver.floor("2024-01-02");
            currentMicros = day1;

            final File coldRoot = temp.newFolder();
            final CairoConfiguration coldConfig = new DefaultTestCairoConfiguration(coldRoot.getAbsolutePath()) {
                @Override
                public MicrosecondClock getMicrosecondClock() {
                    return () -> currentMicros;
                }
            };

            try (CairoEngine warmEngine = new CairoEngine(coldConfig)) {
                warmEngine.load();
                warmEngine.buildViewGraphs();
                try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(warmEngine);
                     LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, warmEngine, 1)) {
                    warmEngine.execute("CREATE TABLE base_ro (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                    warmEngine.execute("CREATE TABLE base_rw (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                    warmEngine.execute("CREATE LIVE VIEW lv_ro FLUSH EVERY 1s START FROM BEGINNING AS "
                            + "SELECT ts, k, v, sum(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 7 DAYS PRECEDING AND CURRENT ROW) AS total FROM base_ro WHERE k = 'a'", ctx);
                    warmEngine.execute("CREATE LIVE VIEW lv_rw FLUSH EVERY 1s START FROM BEGINNING AS "
                            + "SELECT ts, k, v, sum(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 7 DAYS PRECEDING AND CURRENT ROW) AS total FROM base_rw", ctx);

                    warmEngine.execute("INSERT INTO base_ro VALUES ('2024-01-01T01:00:00', 'a', 10), ('2024-01-02T01:00:00', 'b', 20)", ctx);
                    warmEngine.execute("INSERT INTO base_rw VALUES ('2024-01-01T01:00:00', 'a', 10)", ctx);
                    drainWalQueue(warmEngine);

                    // Soft-link attach 2024-01-01 on base_ro so it is persisted as read-only in _txn.
                    attachPartitionSoftLink(warmEngine, ctx, "base_ro", "2024-01-01");

                    currentMicros += 2 * Micros.SECOND_MICROS;
                    while (refreshJob.run(Job.RUNNING_STATUS)) {
                    }
                    drainWalQueue(warmEngine);
                }
            }

            // Boot a fresh CairoEngine over the same dbRoot to simulate a cold restart.
            try (CairoEngine coldEngine = new CairoEngine(coldConfig)) {
                coldEngine.load();
                coldEngine.buildViewGraphs();

                final TableToken roToken = coldEngine.verifyTableName("base_ro");
                final TableToken rwToken = coldEngine.verifyTableName("base_rw");
                final SeqTxnTracker roTracker = coldEngine.getTableSequencerAPI().getTxnTracker(roToken);
                final SeqTxnTracker rwTracker = coldEngine.getTableSequencerAPI().getTxnTracker(rwToken);
                Assert.assertEquals(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_UNKNOWN, roTracker.getMaxReadOnlyPartitionCeil());
                Assert.assertEquals(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_UNKNOWN, rwTracker.getMaxReadOnlyPartitionCeil());

                try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(coldEngine);
                     LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, coldEngine, 1)) {
                    // Sequence an in-order write into read-only day 1 on base_ro and a normal write on base_rw
                    // WITHOUT applying WAL yet; then run LiveViewRefreshJob before any TableWriter opens.
                    coldEngine.execute("INSERT INTO base_ro VALUES ('2024-01-01T02:00:00', 'a', 999)", ctx);
                    coldEngine.execute("INSERT INTO base_rw VALUES ('2024-01-01T02:00:00', 'a', 25)", ctx);

                    currentMicros += 2 * Micros.SECOND_MICROS;
                    while (refreshJob.run(Job.RUNNING_STATUS)) {
                    }

                    Assert.assertEquals(day2, roTracker.getMaxReadOnlyPartitionCeil());
                    Assert.assertEquals(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_NONE, rwTracker.getMaxReadOnlyPartitionCeil());

                    // Before WAL apply, lv_ro must not emit the unapplied row targeting read-only day 1.
                    assertQueryOnEngine(coldEngine, ctx, "SELECT ts, k, v, total FROM lv_ro", """
                            ts\tk\tv\ttotal
                            2024-01-01T01:00:00.000000Z\ta\t10\t10.0
                            """);

                    // Apply WAL (base_ro drops v=999), then refresh and verify lv_ro still excludes v=999
                    // while lv_rw emits v=25 normally.
                    drainWalQueue(coldEngine);
                    currentMicros += 2 * Micros.SECOND_MICROS;
                    while (refreshJob.run(Job.RUNNING_STATUS)) {
                    }
                    drainWalQueue(coldEngine);

                    assertQueryOnEngine(coldEngine, ctx, "SELECT ts, k, v, total FROM lv_ro", """
                            ts\tk\tv\ttotal
                            2024-01-01T01:00:00.000000Z\ta\t10\t10.0
                            """);
                    assertQueryOnEngine(coldEngine, ctx, "SELECT ts, k, v, total FROM lv_rw", """
                            ts\tk\tv\ttotal
                            2024-01-01T01:00:00.000000Z\ta\t10\t10.0
                            2024-01-01T02:00:00.000000Z\ta\t25\t35.0
                            """);
                }
            }
        });
    }

    @Test
    public void testDownstreamEventChecksWriterTxnBeforeReadOnlyCeil() throws Exception {
        assertMemoryLeak(() -> {
            final long day1 = MicrosTimestampDriver.floor("2024-01-01");
            final long day2 = MicrosTimestampDriver.floor("2024-01-02");
            final byte downstreamTxnType = 64;
            currentMicros = day1;

            execute("CREATE TABLE base_d4 (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv_d4 FLUSH EVERY 60s START FROM BEGINNING AS "
                    + "SELECT ts, k, v, sum(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 7 DAYS PRECEDING AND CURRENT ROW) AS total FROM base_d4");
            execute("INSERT INTO base_d4 VALUES ('2024-01-01T01:00:00', 'a', 10)");
            drainWalQueue();

            final TableToken baseToken = engine.verifyTableName("base_d4");
            try (LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(refreshJob);
                drainWalQueue();

                // Install a SeqTxnTracker that detects if drainBaseWal reads maxReadOnlyPartitionCeil
                // before writerTxn on a downstream event (reversing TableWriter.commitSeqTxn ->
                // ApplyWal2TableJob.updateWriterTxns). If the inverted order were used, simulating
                // concurrent apply publication between the two reads would let drainBaseWal see
                // stale ceil=NONE and fresh writerTxn=2 and walk straight into txn 3 (v=999).
                final AtomicBoolean armed = new AtomicBoolean();
                final AtomicBoolean afterIsReadOnlyCheck = new AtomicBoolean();
                final AtomicBoolean writerTxnCheckedInDrain = new AtomicBoolean();
                final AtomicBoolean invertedReadOrder = new AtomicBoolean();
                final SeqTxnTracker raceTracker = new SeqTxnTracker(configuration) {
                    @Override
                    public long getMaxReadOnlyPartitionCeil() {
                        final long ceil = super.getMaxReadOnlyPartitionCeil();
                        if (armed.get()) {
                            if (!afterIsReadOnlyCheck.get()) {
                                afterIsReadOnlyCheck.set(true);
                            } else if (!writerTxnCheckedInDrain.get()) {
                                invertedReadOrder.set(true);
                                // Simulate concurrent apply publishing ceil then writerTxn between the two reads.
                                setMaxReadOnlyPartitionCeil(day2);
                                updateWriterTxns(2L, 2L);
                            }
                        }
                        return ceil;
                    }

                    @Override
                    public long getWriterTxn() {
                        if (armed.get() && afterIsReadOnlyCheck.get()) {
                            writerTxnCheckedInDrain.set(true);
                        }
                        return super.getWriterTxn();
                    }
                };
                raceTracker.initTxns(1L, 1L, false);
                raceTracker.setMaxReadOnlyPartitionCeil(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_NONE);
                raceTracker.recordApplied(1L, 1L, false);
                engine.getTableSequencerAPI().setTxnTracker(baseToken, raceTracker);

                // Sequence a downstream event (txn 2) followed by a DATA commit targeting day 1 (txn 3),
                // without applying WAL yet.
                try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
                    walWriter.appendCustomEvent(downstreamTxnType, mem -> mem.putLong(day1));
                }
                execute("INSERT INTO base_d4 VALUES ('2024-01-01T02:00:00', 'a', 999)");

                currentMicros += Micros.SECOND_MICROS;
                armed.set(true);
                try {
                    refreshJob.run(Job.RUNNING_STATUS);
                } finally {
                    armed.set(false);
                }

                Assert.assertTrue("drainBaseWal must check writerTxn on downstream event", writerTxnCheckedInDrain.get());
                Assert.assertFalse("drainBaseWal must not read maxReadOnlyPartitionCeil before writerTxn", invertedReadOrder.get());
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv_d4");
                Assert.assertNotNull(instance);
                Assert.assertEquals("phantom row from txn 3 must not enter lead tier", 0L, instance.getLeadRowCount());
                assertQuery("SELECT ts, k, v, total FROM lv_d4")
                        .timestamp("ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                ts\tk\tv\ttotal
                                2024-01-01T01:00:00.000000Z\ta\t10\t10.0
                                """);

                // Now simulate ApplyWal2TableJob having completed txn 2 (ceil=day2 published before writerTxn=2):
                // drainBaseWal reads writerTxn=2 >= 2, then reads ceil=day2 > latestSeenTs and still breaks before txn 3.
                raceTracker.setMaxReadOnlyPartitionCeil(day2);
                raceTracker.updateWriterTxns(2L, 2L);
                afterIsReadOnlyCheck.set(false);
                writerTxnCheckedInDrain.set(false);
                // Keep lead-path entry by checking through isReadOnlyPartitionBase directly: since ceil=day2
                // is already above latestSeenTs, isReadOnlyPartitionBase routes through applied base too.
                currentMicros += Micros.SECOND_MICROS;
                refreshJob.run(Job.RUNNING_STATUS);
                Assert.assertEquals(0L, instance.getLeadRowCount());
                assertQuery("SELECT ts, k, v, total FROM lv_d4")
                        .timestamp("ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                ts\tk\tv\ttotal
                                2024-01-01T01:00:00.000000Z\ta\t10\t10.0
                                """);
            }
        });
    }

    @Test
    public void testForceDropPartitionListUpdatesReadOnlyPartitionCeiling() throws Exception {
        assertMemoryLeak(() -> {
            final long day1 = MicrosTimestampDriver.floor("2020-01-01");
            final long day2 = MicrosTimestampDriver.floor("2020-01-02");
            currentMicros = day1;

            execute("CREATE TABLE base_force (k SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv_force FLUSH EVERY 60s START FROM BEGINNING AS "
                    + "SELECT k, v, sum(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 7 DAYS PRECEDING AND CURRENT ROW) AS total, ts FROM base_force WHERE k = 'a'");
            execute("INSERT INTO base_force VALUES ('a', 1, '2020-01-01T01:00:00'), ('b', 9, '2020-01-02T01:00:00')");
            drainWalQueue();

            attachPartitionSoftLink("base_force", "2020-01-01");

            final TableToken baseToken = engine.verifyTableName("base_force");
            final TableToken lvToken = engine.verifyTableName("lv_force");
            final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(baseToken);
            Assert.assertEquals(day2, tracker.getMaxReadOnlyPartitionCeil());

            try (LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(refreshJob);
                drainWalQueue();

                // Force-drop the sole read-only partition while leaving writable 2020-01-02 behind.
                execute("ALTER TABLE base_force FORCE DROP PARTITION LIST '2020-01-01'");
                Assert.assertEquals(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_NONE, tracker.getMaxReadOnlyPartitionCeil());

                // Insert into active day 2 within the 60s FLUSH EVERY window: lead mode must reflect it immediately
                // without waiting for FLUSH EVERY or writer reopen.
                execute("INSERT INTO base_force VALUES ('a', 10, '2020-01-02T02:00:00')");
                drainWalQueue();
                currentMicros += Micros.SECOND_MICROS;
                while (refreshJob.run(Job.RUNNING_STATUS)) {
                }

                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv_force");
                Assert.assertNotNull(instance);
                Assert.assertEquals(1L, instance.getLeadRowCount());
                assertQuery("SELECT k, v, total, ts FROM lv_force")
                        .timestamp("ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tv\ttotal\tts
                                a\t1\t1.0\t2020-01-01T01:00:00.000000Z
                                a\t10\t11.0\t2020-01-02T02:00:00.000000Z
                                """);
            }
        });
    }

    @Test
    public void testHistoricalReadOnlyPartitionPreservesInMemoryLeadOnActivePartition() throws Exception {
        assertMemoryLeak(() -> {
            final long day1 = MicrosTimestampDriver.floor("2020-01-01");
            final long day2 = MicrosTimestampDriver.floor("2020-01-02");
            currentMicros = day1;

            execute("CREATE TABLE base_lead (k SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv_all FLUSH EVERY 60s START FROM BEGINNING AS "
                    + "SELECT k, v, sum(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 7 DAYS PRECEDING AND CURRENT ROW) AS total, ts FROM base_lead");
            execute("CREATE LIVE VIEW lv_filtered FLUSH EVERY 60s START FROM BEGINNING AS "
                    + "SELECT k, v, sum(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 7 DAYS PRECEDING AND CURRENT ROW) AS total, ts FROM base_lead WHERE k = 'f'");

            execute("INSERT INTO base_lead VALUES "
                    + "('a', 1, '2020-01-01T01:00:00'), "
                    + "('f', 1, '2020-01-01T01:00:00'), "
                    + "('a', 2, '2020-01-02T01:00:00')");
            drainWalQueue();

            attachPartitionSoftLink("base_lead", "2020-01-01");

            final TableToken baseToken = engine.verifyTableName("base_lead");
            final TableToken lvAllToken = engine.verifyTableName("lv_all");
            final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(baseToken);
            Assert.assertEquals(day2, tracker.getMaxReadOnlyPartitionCeil());

            try (LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, engine, 1)) {
                // Initial refresh flushes both views at T0.
                driveRefreshToQuiescence(refreshJob);
                drainWalQueue();

                // Insert into writable active day 2 at T0 + 1s (59s before FLUSH EVERY 60s):
                // lv_all's latestSeenTs is already in day 2 (>= day2 ceiling), so lead mode stays active
                // and exposes the new row immediately.
                execute("INSERT INTO base_lead VALUES ('a', 10, '2020-01-02T02:00:00')");
                drainWalQueue();
                currentMicros += Micros.SECOND_MICROS;
                while (refreshJob.run(Job.RUNNING_STATUS)) {
                }

                final LiveViewInstance allInstance = engine.getLiveViewRegistry().getViewInstance("lv_all");
                Assert.assertNotNull(allInstance);
                Assert.assertEquals(1L, allInstance.getLeadRowCount());
                assertQuery("SELECT k, v, total, ts FROM lv_all")
                        .timestamp("ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tv\ttotal\tts
                                a\t1\t1.0\t2020-01-01T01:00:00.000000Z
                                f\t1\t1.0\t2020-01-01T01:00:00.000000Z
                                a\t2\t3.0\t2020-01-02T01:00:00.000000Z
                                a\t10\t13.0\t2020-01-02T02:00:00.000000Z
                                """);

                // A late O3 insert aimed at read-only day 1 is dropped by WAL apply; neither lv_all
                // (routed through crossCommitO3 -> o3Replay) nor lv_filtered (latestSeenTs < day2 ceiling,
                // gated on applied base) may emit it.
                execute("INSERT INTO base_lead VALUES ('a', 999, '2020-01-01T02:00:00'), ('f', 888, '2020-01-01T02:00:00')");
                drainWalQueue();
                currentMicros += 61 * Micros.SECOND_MICROS;
                driveRefreshToQuiescence(refreshJob);
                drainWalQueue();

                assertQuery("SELECT k, v, total, ts FROM lv_all")
                        .timestamp("ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tv\ttotal\tts
                                a\t1\t1.0\t2020-01-01T01:00:00.000000Z
                                f\t1\t1.0\t2020-01-01T01:00:00.000000Z
                                a\t2\t3.0\t2020-01-02T01:00:00.000000Z
                                a\t10\t13.0\t2020-01-02T02:00:00.000000Z
                                """);
                assertQuery("SELECT k, v, total, ts FROM lv_filtered")
                        .timestamp("ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tv\ttotal\tts
                                f\t1\t1.0\t2020-01-01T01:00:00.000000Z
                                """);
            }
        });
    }

    @Test
    public void testReadOnlySkipSurvivesClearingLastReadOnlyPartition() throws Exception {
        assertMemoryLeak(() -> {
            final long day1 = MicrosTimestampDriver.floor("2020-01-01");
            currentMicros = day1;

            execute("CREATE TABLE base_clear (k SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv_clear FLUSH EVERY 60s START FROM BEGINNING AS "
                    + "SELECT k, v, sum(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 7 DAYS PRECEDING AND CURRENT ROW) AS total, ts FROM base_clear WHERE k = 'a'");

            execute("INSERT INTO base_clear VALUES ('a', 1, '2020-01-01T01:00:00'), ('b', 9, '2020-01-02T01:00:00')");
            drainWalQueue();
            attachPartitionSoftLink("base_clear", "2020-01-01");

            final TableToken baseToken = engine.verifyTableName("base_clear");
            final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(baseToken);

            try (LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(refreshJob);
                drainWalQueue();

                // Insert into read-only day 1 (applied and dropped -> readOnlySkippedSeqTxn recorded),
                // then immediately DROP PARTITION LIST '2020-01-01' so maxReadOnlyPartitionCeil flips to NONE
                // BEFORE LiveViewRefreshJob refreshes.
                execute("INSERT INTO base_clear VALUES ('a', 99, '2020-01-01T02:00:00')");
                execute("ALTER TABLE base_clear DROP PARTITION LIST '2020-01-01'");
                drainWalQueue();
                Assert.assertEquals(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_NONE, tracker.getMaxReadOnlyPartitionCeil());
                Assert.assertNotEquals(Numbers.LONG_NULL, tracker.getReadOnlySkippedSeqTxn());

                // Refresh within the 60s window first (must not prematurely drain raw WAL as lead),
                // then after 60s flush window (must route through applied base and never emit v=99).
                currentMicros += Micros.SECOND_MICROS;
                while (refreshJob.run(Job.RUNNING_STATUS)) {
                }
                currentMicros += 61 * Micros.SECOND_MICROS;
                driveRefreshToQuiescence(refreshJob);
                drainWalQueue();

                assertQuery("SELECT k, v, total, ts FROM lv_clear")
                        .timestamp("ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tv\ttotal\tts
                                a\t1\t1.0\t2020-01-01T01:00:00.000000Z
                                """);

                // Subsequent writes to writable day 2 resume in-memory lead mode once past readOnlySkippedSeqTxn.
                execute("INSERT INTO base_clear VALUES ('a', 10, '2020-01-02T02:00:00')");
                drainWalQueue();
                currentMicros += Micros.SECOND_MICROS;
                while (refreshJob.run(Job.RUNNING_STATUS)) {
                }

                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv_clear");
                Assert.assertNotNull(instance);
                Assert.assertEquals(1L, instance.getLeadRowCount());
                assertQuery("SELECT k, v, total, ts FROM lv_clear")
                        .timestamp("ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tv\ttotal\tts
                                a\t1\t1.0\t2020-01-01T01:00:00.000000Z
                                a\t10\t11.0\t2020-01-02T02:00:00.000000Z
                                """);
            }
        });
    }

    @Test
    public void testRestartAfterReadOnlySkipAndClearExcludesDroppedRow() throws Exception {
        assertMemoryLeak(() -> {
            final long day1 = MicrosTimestampDriver.floor("2024-01-01");
            currentMicros = day1;

            final File coldRoot = temp.newFolder();
            final CairoConfiguration coldConfig = new DefaultTestCairoConfiguration(coldRoot.getAbsolutePath()) {
                @Override
                public MicrosecondClock getMicrosecondClock() {
                    return () -> currentMicros;
                }
            };

            try (CairoEngine warmEngine = new CairoEngine(coldConfig)) {
                warmEngine.load();
                warmEngine.buildViewGraphs();
                try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(warmEngine);
                     LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, warmEngine, 1)) {
                    // Case 1: LV flushed past soft-link ATTACH, then read-only DATA dropped + DROP PARTITION clears RO, then restart.
                    warmEngine.execute("CREATE TABLE base_cleared (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                    warmEngine.execute("CREATE LIVE VIEW lv_cleared FLUSH EVERY 60s START FROM BEGINNING AS "
                            + "SELECT ts, k, v, sum(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 7 DAYS PRECEDING AND CURRENT ROW) AS total FROM base_cleared WHERE k = 'a'", ctx);
                    warmEngine.execute("INSERT INTO base_cleared VALUES ('2024-01-01T01:00:00', 'a', 10), ('2024-01-02T01:00:00', 'b', 20)", ctx);
                    drainWalQueue(warmEngine);
                    attachPartitionSoftLink(warmEngine, ctx, "base_cleared", "2024-01-01");

                    // Case 2: LV seeded on empty table (lastProcessedSeqTxn == 0), then all RO activity + clear happens before restart.
                    warmEngine.execute("CREATE TABLE base_empty_lag (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                    warmEngine.execute("CREATE LIVE VIEW lv_empty_lag FLUSH EVERY 60s START FROM BEGINNING AS "
                            + "SELECT ts, k, v, sum(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 7 DAYS PRECEDING AND CURRENT ROW) AS total FROM base_empty_lag WHERE k = 'a'", ctx);

                    // Case 3: Same as Case 1, except a new post-restart commit is applied before LiveViewRefreshJob runs.
                    warmEngine.execute("CREATE TABLE base_post_apply (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                    warmEngine.execute("CREATE LIVE VIEW lv_post_apply FLUSH EVERY 60s START FROM BEGINNING AS "
                            + "SELECT ts, k, v, sum(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 7 DAYS PRECEDING AND CURRENT ROW) AS total FROM base_post_apply WHERE k = 'a'", ctx);
                    warmEngine.execute("INSERT INTO base_post_apply VALUES ('2024-01-01T01:00:00', 'a', 10), ('2024-01-02T01:00:00', 'b', 20)", ctx);
                    drainWalQueue(warmEngine);
                    attachPartitionSoftLink(warmEngine, ctx, "base_post_apply", "2024-01-01");

                    // Initial refresh for all three views.
                    currentMicros += 2 * Micros.SECOND_MICROS;
                    while (refreshJob.run(Job.RUNNING_STATUS)) {
                    }
                    drainWalQueue(warmEngine);

                    // Populate base_empty_lag after its LV is active at lastProcessedSeqTxn == 0.
                    warmEngine.execute("INSERT INTO base_empty_lag VALUES ('2024-01-01T01:00:00', 'a', 10), ('2024-01-02T01:00:00', 'b', 20)", ctx);
                    drainWalQueue(warmEngine);
                    attachPartitionSoftLink(warmEngine, ctx, "base_empty_lag", "2024-01-01");

                    // Sequence rows targeting read-only day 1 (dropped by WAL apply) and then DROP PARTITION
                    // to clear the sole read-only partition before shutting down — WITHOUT refreshing the LVs.
                    for (String tbl : new String[]{"base_cleared", "base_empty_lag", "base_post_apply"}) {
                        warmEngine.execute("INSERT INTO " + tbl + " VALUES ('2024-01-01T02:00:00', 'a', 999)", ctx);
                        warmEngine.execute("ALTER TABLE " + tbl + " DROP PARTITION LIST '2024-01-01'", ctx);
                    }
                    drainWalQueue(warmEngine);
                }
            }

            // Restart: in-memory SeqTxnTracker.readOnlySkippedSeqTxn is lost (LONG_NULL) and _txn has no RO partitions.
            try (CairoEngine coldEngine = new CairoEngine(coldConfig)) {
                coldEngine.load();
                coldEngine.buildViewGraphs();

                final TableToken clearedToken = coldEngine.verifyTableName("base_cleared");
                final TableToken emptyLagToken = coldEngine.verifyTableName("base_empty_lag");
                final TableToken postApplyToken = coldEngine.verifyTableName("base_post_apply");
                Assert.assertEquals(Numbers.LONG_NULL, coldEngine.getTableSequencerAPI().getTxnTracker(clearedToken).getReadOnlySkippedSeqTxn());
                Assert.assertEquals(Numbers.LONG_NULL, coldEngine.getTableSequencerAPI().getTxnTracker(emptyLagToken).getReadOnlySkippedSeqTxn());
                Assert.assertEquals(Numbers.LONG_NULL, coldEngine.getTableSequencerAPI().getTxnTracker(postApplyToken).getReadOnlySkippedSeqTxn());

                try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(coldEngine);
                     LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, coldEngine, 1)) {
                    // For Case 3, apply a new post-restart commit before LiveViewRefreshJob runs so
                    // tracker.isInitialised() is true and trackedFrom starts at the new commit.
                    coldEngine.execute("INSERT INTO base_post_apply VALUES ('2024-01-02T02:00:00', 'a', 30)", ctx);
                    drainWalQueue(coldEngine);

                    currentMicros += 2 * Micros.SECOND_MICROS;
                    while (refreshJob.run(Job.RUNNING_STATUS)) {
                    }
                    drainWalQueue(coldEngine);

                    // None of the three views may materialize the pre-restart dropped row (v=999).
                    assertQueryOnEngine(coldEngine, ctx, "SELECT ts, k, v, total FROM lv_cleared", """
                            ts\tk\tv\ttotal
                            2024-01-01T01:00:00.000000Z\ta\t10\t10.0
                            """);
                    assertQueryOnEngine(coldEngine, ctx, "SELECT ts, k, v, total FROM lv_empty_lag", """
                            ts\tk\tv\ttotal
                            """);
                    assertQueryOnEngine(coldEngine, ctx, "SELECT ts, k, v, total FROM lv_post_apply", """
                            ts\tk\tv\ttotal
                            2024-01-01T01:00:00.000000Z\ta\t10\t10.0
                            2024-01-02T02:00:00.000000Z\ta\t30\t40.0
                            """);

                    Assert.assertFalse(coldEngine.getLiveViewRegistry().getViewInstance("lv_cleared").isInvalid());
                    Assert.assertFalse(coldEngine.getLiveViewRegistry().getViewInstance("lv_empty_lag").isInvalid());
                    Assert.assertFalse(coldEngine.getLiveViewRegistry().getViewInstance("lv_post_apply").isInvalid());

                    // After catching up past the pre-restart range, normal lead mode resumes on base_cleared.
                    coldEngine.execute("INSERT INTO base_cleared VALUES ('2024-01-02T02:00:00', 'a', 15)", ctx);
                    drainWalQueue(coldEngine);
                    currentMicros += Micros.SECOND_MICROS;
                    while (refreshJob.run(Job.RUNNING_STATUS)) {
                    }
                    final LiveViewInstance clearedInstance = coldEngine.getLiveViewRegistry().getViewInstance("lv_cleared");
                    Assert.assertNotNull(clearedInstance);
                    Assert.assertEquals(1L, clearedInstance.getLeadRowCount());
                    assertQueryOnEngine(coldEngine, ctx, "SELECT ts, k, v, total FROM lv_cleared", """
                            ts\tk\tv\ttotal
                            2024-01-01T01:00:00.000000Z\ta\t10\t10.0
                            2024-01-02T02:00:00.000000Z\ta\t15\t25.0
                            """);
                }
            }
        });
    }

    @Test
    public void testSeqTxnTrackerInitMaxReadOnlyPartitionCeilCasSemantics() {
        final SeqTxnTracker tracker = new SeqTxnTracker(configuration);
        Assert.assertEquals(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_UNKNOWN, tracker.getMaxReadOnlyPartitionCeil());

        final long ceil = MicrosTimestampDriver.floor("2024-01-02");
        tracker.initMaxReadOnlyPartitionCeil(ceil);
        Assert.assertEquals(ceil, tracker.getMaxReadOnlyPartitionCeil());

        // Subsequent init calls must not overwrite an already-initialized value.
        tracker.initMaxReadOnlyPartitionCeil(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_NONE);
        Assert.assertEquals(ceil, tracker.getMaxReadOnlyPartitionCeil());

        // Authoritative writer publication overwrites any value and blocks later init calls.
        tracker.setMaxReadOnlyPartitionCeil(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_NONE);
        Assert.assertEquals(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_NONE, tracker.getMaxReadOnlyPartitionCeil());
        tracker.initMaxReadOnlyPartitionCeil(ceil);
        Assert.assertEquals(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_NONE, tracker.getMaxReadOnlyPartitionCeil());

        // recordReadOnlySkipped is monotonic.
        Assert.assertEquals(Numbers.LONG_NULL, tracker.getReadOnlySkippedSeqTxn());
        tracker.recordReadOnlySkipped(5L);
        Assert.assertEquals(5L, tracker.getReadOnlySkippedSeqTxn());
        tracker.recordReadOnlySkipped(3L);
        Assert.assertEquals(5L, tracker.getReadOnlySkippedSeqTxn());
        tracker.recordReadOnlySkipped(8L);
        Assert.assertEquals(8L, tracker.getReadOnlySkippedSeqTxn());
    }

    private void assertQueryOnEngine(CairoEngine targetEngine, SqlExecutionContext ctx, String sql, String expected) throws Exception {
        sink.clear();
        targetEngine.print(sql, sink, ctx);
        TestUtils.assertEquals(expected, sink);
    }

    private void attachPartitionSoftLink(String tableName, String partitionName) throws Exception {
        attachPartitionSoftLink(engine, sqlExecutionContext, tableName, partitionName);
    }

    private void attachPartitionSoftLink(CairoEngine targetEngine, SqlExecutionContext ctx, String tableName, String partitionName) throws Exception {
        final TableToken tt = targetEngine.verifyTableName(tableName);
        targetEngine.execute("ALTER TABLE " + tableName + " DETACH PARTITION LIST '" + partitionName + "'", ctx);
        drainWalQueue(targetEngine);

        final File dbRoot = new File(targetEngine.getConfiguration().getDbRoot().toString());
        final File detachedDir = new File(new File(dbRoot, tt.getDirName()), partitionName + TableUtils.DETACHED_DIR_MARKER);
        Assert.assertTrue("detached dir must exist: " + detachedDir, detachedDir.isDirectory());

        final File externalDir = new File(temp.newFolder(), partitionName);
        Assert.assertTrue(detachedDir.renameTo(externalDir));

        final File attachableLink = new File(new File(dbRoot, tt.getDirName()), partitionName + TableUtils.ATTACHABLE_DIR_MARKER);
        Files.createSymbolicLink(attachableLink.toPath(), externalDir.toPath());

        targetEngine.execute("ALTER TABLE " + tableName + " ATTACH PARTITION LIST '" + partitionName + "'", ctx);
        drainWalQueue(targetEngine);
    }
}
