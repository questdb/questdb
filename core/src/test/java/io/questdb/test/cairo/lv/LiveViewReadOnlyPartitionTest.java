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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.lv.LiveViewCheckpointRecoveryPhase;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.wal.WalTxnTypeHandler;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.Job;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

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
                    assertQuery("SELECT ts, k, v, total FROM lv_ro")
                            .withEngine(coldEngine)
                            .withContext(ctx)
                            .timestamp("ts")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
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

                    assertQuery("SELECT ts, k, v, total FROM lv_ro")
                            .withEngine(coldEngine)
                            .withContext(ctx)
                            .timestamp("ts")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    ts\tk\tv\ttotal
                                    2024-01-01T01:00:00.000000Z\ta\t10\t10.0
                                    """);
                    assertQuery("SELECT ts, k, v, total FROM lv_rw")
                            .withEngine(coldEngine)
                            .withContext(ctx)
                            .timestamp("ts")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    ts\tk\tv\ttotal
                                    2024-01-01T01:00:00.000000Z\ta\t10\t10.0
                                    2024-01-01T02:00:00.000000Z\ta\t25\t35.0
                                    """);
                }
            }
        });
    }

    @Test
    public void testDownstreamEventAllowsLeadAfterAppliedNonSealingEvents() throws Exception {
        assertMemoryLeak(() -> {
            final long day1 = MicrosTimestampDriver.floor("2024-01-01");
            final byte partitionDropType = 66;
            final byte partitionConversionLicenceType = 67;
            currentMicros = day1;

            execute("CREATE TABLE base_ds_ok (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv_ds_ok FLUSH EVERY 60s START FROM BEGINNING AS "
                    + "SELECT ts, k, v, sum(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 7 DAYS PRECEDING AND CURRENT ROW) AS total FROM base_ds_ok");
            execute("INSERT INTO base_ds_ok VALUES ('2024-01-01T01:00:00', 'a', 10)");
            drainWalQueue();

            final TableToken baseToken = engine.verifyTableName("base_ds_ok");
            try (LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(refreshJob);
                drainWalQueue();

                final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(baseToken);
                // Sequence two non-sealing downstream events (types 66 & 67) followed by a DATA commit.
                try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
                    walWriter.appendCustomEvent(partitionDropType, mem -> mem.putLong(day1));
                    walWriter.appendCustomEvent(partitionConversionLicenceType, mem -> mem.putLong(day1));
                }
                execute("INSERT INTO base_ds_ok VALUES ('2024-01-01T02:00:00', 'a', 20)");

                // Simulate apply having processed both non-sealing downstream events (txns 2 & 3)
                // without creating any read-only partition (ceil stays NONE).
                tracker.setMaxReadOnlyPartitionCeil(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_NONE);
                tracker.updateWriterTxns(3L, 4L);

                currentMicros += Micros.SECOND_MICROS;
                while (refreshJob.run(Job.RUNNING_STATUS)) {
                }

                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv_ds_ok");
                Assert.assertNotNull(instance);
                Assert.assertEquals("applied non-sealing downstream events must allow lead drain of subsequent DATA",
                        1L, instance.getLeadRowCount());
                assertQuery("SELECT ts, k, v, total FROM lv_ds_ok")
                        .timestamp("ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                ts\tk\tv\ttotal
                                2024-01-01T01:00:00.000000Z\ta\t10\t10.0
                                2024-01-01T02:00:00.000000Z\ta\t20\t30.0
                                """);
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
                final AtomicBoolean ceilCheckedAfterWriterTxnInDrain = new AtomicBoolean();
                final AtomicBoolean invertedReadOrder = new AtomicBoolean();
                final AtomicBoolean publishOnWriterTxnCheck = new AtomicBoolean();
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
                            } else {
                                ceilCheckedAfterWriterTxnInDrain.set(true);
                            }
                        }
                        return ceil;
                    }

                    @Override
                    public long getWriterTxn() {
                        if (armed.get() && afterIsReadOnlyCheck.get()) {
                            writerTxnCheckedInDrain.set(true);
                            if (publishOnWriterTxnCheck.compareAndSet(true, false)) {
                                // Simulate ApplyWal2TableJob completing txn 2 concurrently after
                                // isReadOnlyPartitionBase returned false, right before drainBaseWal
                                // inspects writerTxn and then maxReadOnlyPartitionCeil.
                                setMaxReadOnlyPartitionCeil(day2);
                                updateWriterTxns(2L, 3L);
                            }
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

                // Phase 2: leave ceil=NONE so isReadOnlyPartitionBase returns false and refreshInstance
                // enters drainBaseWal; then concurrently publish ceil=day2 and writerTxn=2 right when
                // drainBaseWal checks writerTxn on txn 2. drainBaseWal must proceed to read ceil=day2,
                // see isReadOnlyCeilAboveFrontier == true, and break before txn 3 (v=999).
                afterIsReadOnlyCheck.set(false);
                writerTxnCheckedInDrain.set(false);
                ceilCheckedAfterWriterTxnInDrain.set(false);
                publishOnWriterTxnCheck.set(true);
                // Advance past the apply-lag deferral deadline armed by Phase 1 while staying inside FLUSH EVERY 60s,
                // and re-notify so the job drives the view to unapplied seqTxn 3 rather than stopping at writerTxn 1.
                final long deferUntilUs = instance.getApplyLagDeferUntilUs();
                if (deferUntilUs != Numbers.LONG_NULL && currentMicros <= deferUntilUs) {
                    currentMicros = deferUntilUs + Micros.MILLI_MICROS;
                } else {
                    currentMicros += Micros.SECOND_MICROS;
                }
                engine.notifyLiveViewBaseTableCommit(baseToken, 3L);
                armed.set(true);
                try {
                    refreshJob.run(Job.RUNNING_STATUS);
                } finally {
                    armed.set(false);
                }

                Assert.assertTrue("phase 2 must enter drainBaseWal and check writerTxn", writerTxnCheckedInDrain.get());
                Assert.assertTrue("phase 2 must read maxReadOnlyPartitionCeil after writerTxn in drainBaseWal",
                        ceilCheckedAfterWriterTxnInDrain.get());
                Assert.assertEquals("phantom row from txn 3 must not enter lead tier after concurrent seal",
                        0L, instance.getLeadRowCount());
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
    public void testDownstreamEventStopsLeadOnConcurrentPendingReadOnlySkip() throws Exception {
        assertMemoryLeak(() -> {
            final long day1 = MicrosTimestampDriver.floor("2024-01-01");
            final byte downstreamTxnType = 64;
            currentMicros = day1;

            execute("CREATE TABLE base_ds_skip (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv_ds_skip FLUSH EVERY 60s START FROM BEGINNING AS "
                    + "SELECT ts, k, v, sum(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 7 DAYS PRECEDING AND CURRENT ROW) AS total FROM base_ds_skip");
            execute("INSERT INTO base_ds_skip VALUES ('2024-01-01T01:00:00', 'a', 10)");
            drainWalQueue();

            final TableToken baseToken = engine.verifyTableName("base_ds_skip");
            try (LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(refreshJob);
                drainWalQueue();

                final AtomicBoolean armed = new AtomicBoolean();
                final AtomicBoolean afterIsReadOnlyCheck = new AtomicBoolean();
                final AtomicBoolean checkedCeilInDrain = new AtomicBoolean();
                final AtomicBoolean publishSkipOnDrain = new AtomicBoolean(true);
                final SeqTxnTracker raceTracker = new SeqTxnTracker(configuration) {
                    @Override
                    public long getMaxReadOnlyPartitionCeil() {
                        final long ceil = super.getMaxReadOnlyPartitionCeil();
                        if (armed.get()) {
                            if (!afterIsReadOnlyCheck.get()) {
                                afterIsReadOnlyCheck.set(true);
                            } else {
                                checkedCeilInDrain.set(true);
                            }
                        }
                        return ceil;
                    }

                    @Override
                    public long getWriterTxn() {
                        if (armed.get() && afterIsReadOnlyCheck.get() && publishSkipOnDrain.compareAndSet(true, false)) {
                            // Simulate concurrent seal + read-only skip + clear while drainBaseWal is in flight:
                            // ceil is back to NONE, but readOnlySkippedSeqTxn=2 > lastProcessedSeqTxn=1.
                            recordReadOnlySkipped(2L);
                            updateWriterTxns(2L, 3L);
                        }
                        return super.getWriterTxn();
                    }
                };
                raceTracker.initTxns(1L, 1L, false);
                raceTracker.setMaxReadOnlyPartitionCeil(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_NONE);
                raceTracker.recordApplied(1L, 1L, false);
                engine.getTableSequencerAPI().setTxnTracker(baseToken, raceTracker);

                try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
                    walWriter.appendCustomEvent(downstreamTxnType, mem -> mem.putLong(day1));
                }
                execute("INSERT INTO base_ds_skip VALUES ('2024-01-01T02:00:00', 'a', 999)");

                currentMicros += Micros.SECOND_MICROS;
                armed.set(true);
                try {
                    refreshJob.run(Job.RUNNING_STATUS);
                } finally {
                    armed.set(false);
                }

                Assert.assertTrue("drainBaseWal must check maxReadOnlyPartitionCeil before hasPendingReadOnlySkip",
                        checkedCeilInDrain.get());
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv_ds_skip");
                Assert.assertNotNull(instance);
                Assert.assertEquals("phantom row from txn 3 must not enter lead tier when hasPendingReadOnlySkip triggers",
                        0L, instance.getLeadRowCount());
                assertQuery("SELECT ts, k, v, total FROM lv_ds_skip")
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
    public void testPostRestartClearAfterPreRestartReadOnlySkipExcludesDroppedRow() throws Exception {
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
                    for (String suffix : new String[]{"drop", "trunc", "force"}) {
                        warmEngine.execute("CREATE TABLE base_post_" + suffix + " (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                        warmEngine.execute("CREATE LIVE VIEW lv_post_" + suffix + " FLUSH EVERY 60s START FROM BEGINNING AS "
                                + "SELECT ts, k, v, sum(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 7 DAYS PRECEDING AND CURRENT ROW) AS total FROM base_post_" + suffix + " WHERE k = 'a'", ctx);
                        warmEngine.execute("INSERT INTO base_post_" + suffix + " VALUES ('2024-01-01T01:00:00', 'a', 10), ('2024-01-02T01:00:00', 'b', 20)", ctx);
                    }
                    drainWalQueue(warmEngine);
                    for (String suffix : new String[]{"drop", "trunc", "force"}) {
                        attachPartitionSoftLink(warmEngine, ctx, "base_post_" + suffix, "2024-01-01");
                    }

                    // Initial refresh while day 1 is already read-only.
                    currentMicros += 2 * Micros.SECOND_MICROS;
                    while (refreshJob.run(Job.RUNNING_STATUS)) {
                    }
                    drainWalQueue(warmEngine);

                    // Pre-restart DATA commit targeting read-only day 1 is applied and dropped,
                    // BEFORE LiveViewRefreshJob refreshes, while day 1 stays read-only across shutdown.
                    for (String suffix : new String[]{"drop", "trunc", "force"}) {
                        warmEngine.execute("INSERT INTO base_post_" + suffix + " VALUES ('2024-01-01T02:00:00', 'a', 999)", ctx);
                    }
                    drainWalQueue(warmEngine);
                }
            }

            // Cold restart: clear the read-only partition post-restart via DROP PARTITION, TRUNCATE,
            // and non-WAL FORCE DROP PARTITION BEFORE LiveViewRefreshJob's first refresh.
            try (CairoEngine coldEngine = new CairoEngine(coldConfig)) {
                coldEngine.load();
                coldEngine.buildViewGraphs();

                try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(coldEngine);
                     LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, coldEngine, 1)) {
                    coldEngine.execute("ALTER TABLE base_post_drop DROP PARTITION LIST '2024-01-01'", ctx);
                    coldEngine.execute("TRUNCATE TABLE base_post_trunc", ctx);
                    drainWalQueue(coldEngine);
                    // FORCE DROP runs directly on TableWriter without any WAL entry or prior tracker lookup.
                    coldEngine.execute("ALTER TABLE base_post_force FORCE DROP PARTITION LIST '2024-01-01'", ctx);

                    for (String suffix : new String[]{"drop", "trunc", "force"}) {
                        final TableToken tt = coldEngine.verifyTableName("base_post_" + suffix);
                        final SeqTxnTracker tracker = coldEngine.getTableSequencerAPI().getTxnTracker(tt);
                        Assert.assertEquals(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_NONE, tracker.getMaxReadOnlyPartitionCeil());
                        Assert.assertTrue("expected lowered-ceiling signal for " + suffix, tracker.hasReadOnlyPartitionCeilLowered());
                    }

                    currentMicros += 2 * Micros.SECOND_MICROS;
                    while (refreshJob.run(Job.RUNNING_STATUS)) {
                    }
                    drainWalQueue(coldEngine);

                    // None of the three views may materialize the pre-restart skipped row (v=999).
                    for (String suffix : new String[]{"drop", "trunc", "force"}) {
                        assertQuery("SELECT ts, k, v, total FROM lv_post_" + suffix)
                                .withEngine(coldEngine)
                                .withContext(ctx)
                                .timestamp("ts")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        ts\tk\tv\ttotal
                                        2024-01-01T01:00:00.000000Z\ta\t10\t10.0
                                        """);
                        Assert.assertFalse(coldEngine.getLiveViewRegistry().getViewInstance("lv_post_" + suffix).isInvalid());
                    }

                    // Once caught up past the pre-restart range, normal lead mode resumes.
                    coldEngine.execute("INSERT INTO base_post_drop VALUES ('2024-01-02T02:00:00', 'a', 15)", ctx);
                    drainWalQueue(coldEngine);
                    currentMicros += Micros.SECOND_MICROS;
                    while (refreshJob.run(Job.RUNNING_STATUS)) {
                    }
                    final LiveViewInstance dropInstance = coldEngine.getLiveViewRegistry().getViewInstance("lv_post_drop");
                    Assert.assertNotNull(dropInstance);
                    Assert.assertEquals(1L, dropInstance.getLeadRowCount());
                    assertQuery("SELECT ts, k, v, total FROM lv_post_drop")
                            .withEngine(coldEngine)
                            .withContext(ctx)
                            .timestamp("ts")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    ts\tk\tv\ttotal
                                    2024-01-01T01:00:00.000000Z\ta\t10\t10.0
                                    2024-01-02T02:00:00.000000Z\ta\t15\t25.0
                                    """);
                }
            }
        });
    }

    @Test
    public void testPreRestartScanCachesSegmentAndSkipsIdleAndReplicaTicks() throws Exception {
        assertMemoryLeak(() -> {
            final long day1 = MicrosTimestampDriver.floor("2024-01-01");
            currentMicros = day1;

            final AtomicInteger walEventOpenCount = new AtomicInteger();
            final AtomicBoolean countWalEventOpens = new AtomicBoolean();
            final FilesFacade countingFf = new FilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    if (countWalEventOpens.get()
                            && Utf8s.containsAscii(name, "base_scan")
                            && Utf8s.endsWithAscii(name, "_event")) {
                        walEventOpenCount.incrementAndGet();
                    }
                    return super.openRO(name);
                }
            };

            final File coldRoot = temp.newFolder();
            final CairoConfiguration coldConfig = new DefaultTestCairoConfiguration(coldRoot.getAbsolutePath()) {
                @Override
                public FilesFacade getFilesFacade() {
                    return countingFf;
                }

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
                    warmEngine.execute("CREATE TABLE base_scan (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                    warmEngine.execute("CREATE LIVE VIEW lv_scan FLUSH EVERY 60s START FROM BEGINNING AS "
                            + "SELECT ts, k, v, sum(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 7 DAYS PRECEDING AND CURRENT ROW) AS total FROM base_scan", ctx);
                    warmEngine.execute("CREATE TABLE base_scan_risk (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                    warmEngine.execute("CREATE LIVE VIEW lv_scan_risk FLUSH EVERY 60s START FROM BEGINNING AS "
                            + "SELECT ts, k, v, sum(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 7 DAYS PRECEDING AND CURRENT ROW) AS total FROM base_scan_risk", ctx);
                    warmEngine.execute("INSERT INTO base_scan VALUES ('2024-01-01T00:00:00', 'a', 1)", ctx);
                    warmEngine.execute("INSERT INTO base_scan_risk VALUES ('2024-01-01T00:00:00', 'a', 1)", ctx);
                    drainWalQueue(warmEngine);

                    currentMicros += 2 * Micros.SECOND_MICROS;
                    while (refreshJob.run(Job.RUNNING_STATUS)) {
                    }
                    drainWalQueue(warmEngine);

                    // Commit 8 DATA transactions in the same WAL segment on base_scan, and 7 DATA + 1 non-DATA
                    // (ADD COLUMN) in the same WAL segment on base_scan_risk, without refreshing the LVs.
                    for (int i = 1; i <= 8; i++) {
                        warmEngine.execute("INSERT INTO base_scan VALUES ('2024-01-01T00:0" + i + ":00', 'a', " + i + ")", ctx);
                    }
                    for (int i = 1; i <= 7; i++) {
                        warmEngine.execute("INSERT INTO base_scan_risk VALUES ('2024-01-01T00:0" + i + ":00', 'a', " + i + ")", ctx);
                    }
                    warmEngine.execute("ALTER TABLE base_scan_risk ADD COLUMN extra INT", ctx);
                    drainWalQueue(warmEngine);
                }
            }

            // 1. Primary restart:
            //    - On base_scan_risk (7 DATA + 1 ADD COLUMN in one segment, !flushDue): hasPreRestartReadOnlyRisk
            //      scans all 8 commits with a SINGLE _event open (segment-cached) and returns true, so coupled
            //      mode skips until flushDue; subsequent !flushDue ticks hit the per-instance cache with 0 opens.
            //    - On base_scan (8 DATA commits, !flushDue): lead mode drains all 8 rows into RAM, and subsequent
            //      idle ticks open _event 0 times.
            try (CairoEngine coldEngine = new CairoEngine(coldConfig)) {
                coldEngine.load();
                coldEngine.buildViewGraphs();
                // Initialize SeqTxnTracker.writerTxn for base tables just as CheckWalTransactionsJob does on boot.
                drainWalQueue(coldEngine);
                try (LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, coldEngine, 1)) {
                    final LiveViewInstance scanInstance = coldEngine.getLiveViewRegistry().getViewInstance("lv_scan");
                    final LiveViewInstance riskInstance = coldEngine.getLiveViewRegistry().getViewInstance("lv_scan_risk");
                    Assert.assertNotNull(scanInstance);
                    Assert.assertNotNull(riskInstance);
                    // Stamp lastFlushTimeUs so !flushDue holds during the initial scan.
                    scanInstance.setLastFlushTimeUs(currentMicros);
                    riskInstance.setLastFlushTimeUs(currentMicros);

                    // First run drives both lv_scan (into RAM lead) and lv_scan_risk (stops at !flushDue).
                    walEventOpenCount.set(0);
                    countWalEventOpens.set(true);
                    try {
                        currentMicros += Micros.SECOND_MICROS;
                        while (refreshJob.run(Job.RUNNING_STATUS)) {
                        }
                    } finally {
                        countWalEventOpens.set(false);
                    }
                    // lv_scan drained 8 rows into RAM lead; lv_scan_risk stayed at 0 lead rows due to pre-restart risk.
                    Assert.assertEquals(8L, scanInstance.getLeadRowCount());
                    Assert.assertEquals(0L, riskInstance.getLeadRowCount());
                    Assert.assertTrue("expected cached pre-restart risk on lv_scan_risk",
                            riskInstance.isCachedPreRestartReadOnlyRisk());

                    // Subsequent ticks while !flushDue must do 0 _event opens on BOTH views:
                    // lv_scan hits the idle (!flushDue && seqTxn <= refreshedUpTo) fast path, and
                    // lv_scan_risk (where seqTxn > refreshedUpTo still holds!) hits the per-instance cache.
                    walEventOpenCount.set(0);
                    countWalEventOpens.set(true);
                    try {
                        for (int i = 0; i < 5; i++) {
                            currentMicros += Micros.SECOND_MICROS;
                            refreshJob.run(Job.RUNNING_STATUS);
                        }
                    } finally {
                        countWalEventOpens.set(false);
                    }
                    Assert.assertEquals("idle and cached-risk ticks during !flushDue must not open WAL _event files",
                            0, walEventOpenCount.get());
                }
            }

            // 1b. Verify segment-cached scan in isolation on base_scan_risk: scanning all 8 commits in
            //     one WAL segment (7 DATA + 1 ADD COLUMN) opens base_scan_risk's _event file exactly ONCE.
            try (CairoEngine riskOnlyEngine = new CairoEngine(coldConfig)) {
                riskOnlyEngine.load();
                riskOnlyEngine.buildViewGraphs();
                drainWalQueue(riskOnlyEngine);
                try (LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, riskOnlyEngine, 1)) {
                    final LiveViewInstance scanInstance = riskOnlyEngine.getLiveViewRegistry().getViewInstance("lv_scan");
                    final LiveViewInstance riskInstance = riskOnlyEngine.getLiveViewRegistry().getViewInstance("lv_scan_risk");
                    Assert.assertNotNull(scanInstance);
                    Assert.assertNotNull(riskInstance);
                    // Suppress lv_scan (already caught up) so only lv_scan_risk runs hasPreRestartReadOnlyRisk.
                    scanInstance.setLastFlushTimeUs(currentMicros);
                    scanInstance.setRefreshedUpToSeqTxn(9L);
                    riskInstance.setLastFlushTimeUs(currentMicros);

                    walEventOpenCount.set(0);
                    countWalEventOpens.set(true);
                    try {
                        currentMicros += Micros.SECOND_MICROS;
                        refreshJob.run(Job.RUNNING_STATUS);
                    } finally {
                        countWalEventOpens.set(false);
                    }
                    Assert.assertEquals("segment-cached scan across 8 commits in 1 segment must open _event once",
                            1, walEventOpenCount.get());
                    Assert.assertTrue(riskInstance.isCachedPreRestartReadOnlyRisk());
                }
            }

            // 2. Gap > 256 commits short-circuits BEFORE opening TransactionLogCursor / _event files.
            try (CairoEngine gapEngine = new CairoEngine(coldConfig)) {
                gapEngine.load();
                gapEngine.buildViewGraphs();
                for (String baseName : new String[]{"base_scan", "base_scan_risk"}) {
                    final TableToken baseToken = gapEngine.verifyTableName(baseName);
                    final SeqTxnTracker tracker = gapEngine.getTableSequencerAPI().getTxnTracker(baseToken);
                    tracker.initTxns(300L, 300L, false);
                    tracker.setMaxReadOnlyPartitionCeil(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_NONE);
                }

                try (LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, gapEngine, 1)) {
                    for (String lvName : new String[]{"lv_scan", "lv_scan_risk"}) {
                        final LiveViewInstance instance = gapEngine.getLiveViewRegistry().getViewInstance(lvName);
                        Assert.assertNotNull(instance);
                        instance.setLastFlushTimeUs(currentMicros);
                    }

                    walEventOpenCount.set(0);
                    countWalEventOpens.set(true);
                    try {
                        for (int i = 0; i < 3; i++) {
                            currentMicros += Micros.SECOND_MICROS;
                            refreshJob.run(Job.RUNNING_STATUS);
                        }
                    } finally {
                        countWalEventOpens.set(false);
                    }
                    Assert.assertEquals("gap > 256 must short-circuit without opening WAL _event files", 0, walEventOpenCount.get());
                }
            }

            // 3. Read-only replica must skip isReadOnlyPartitionBase completely even when flushDue == true
            //    (maxReadOnlyPartitionCeil stays UNKNOWN for both base tables instead of probing _txn / WAL).
            try (CairoEngine replicaEngine = new CairoEngine(coldConfig)) {
                replicaEngine.load();
                replicaEngine.buildViewGraphs();
                drainWalQueue(replicaEngine);
                final TableToken scanToken = replicaEngine.verifyTableName("base_scan");
                final TableToken riskToken = replicaEngine.verifyTableName("base_scan_risk");
                final SeqTxnTracker scanTracker = replicaEngine.getTableSequencerAPI().getTxnTracker(scanToken);
                final SeqTxnTracker riskTracker = replicaEngine.getTableSequencerAPI().getTxnTracker(riskToken);
                Assert.assertEquals(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_UNKNOWN, scanTracker.getMaxReadOnlyPartitionCeil());
                Assert.assertEquals(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_UNKNOWN, riskTracker.getMaxReadOnlyPartitionCeil());

                try (LiveViewRefreshJob replicaJob = new LiveViewRefreshJob(0, replicaEngine, 1) {
                    @Override
                    protected boolean prefersAppliedBaseRefresh() {
                        return true;
                    }
                }) {
                    replicaJob.run(Job.RUNNING_STATUS);
                    Assert.assertEquals(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_UNKNOWN, scanTracker.getMaxReadOnlyPartitionCeil());
                    Assert.assertEquals(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_UNKNOWN, riskTracker.getMaxReadOnlyPartitionCeil());
                }
            }
        });
    }

    @Test
    public void testPreRestartWalSegmentNonDataEventExcludesDroppedRowAtZeroTruncateVersion() throws Exception {
        // Exercises LiveViewRefreshJob.hasPreRestartReadOnlyRisk()'s WAL-segment non-DATA event check
        // (walId > 0, segmentTxn >= 0, !WalTxnType.isDataType(...)) when truncateVersion == 0 and
        // maxReadOnlyPartitionCeil == READ_ONLY_PARTITION_CEIL_NONE after a cold restart (e.g.,
        // sealing a partition, discarding a write to it, then clearing read_only via a downstream
        // event without dropping/truncating partitions).
        final byte sealType = 64;
        final byte unsealType = 65;
        final WalTxnTypeHandler sealUnsealHandler = (walTxnType, writer, cursor, seqTxn) -> {
            if (walTxnType == sealType) {
                writer.getTxWriter().setPartitionReadOnly(0, true);
                writer.getTxWriter().bumpPartitionTableVersion();
                writer.commitSeqTxn(seqTxn);
                return 1;
            }
            if (walTxnType == unsealType) {
                writer.getTxWriter().setPartitionReadOnly(0, false);
                writer.getTxWriter().bumpPartitionTableVersion();
                writer.commitSeqTxn(seqTxn);
                return 1;
            }
            return 0;
        };

        for (boolean flushPastSeal : new boolean[]{true, false}) {
            assertMemoryLeak(() -> {
                final long day1 = MicrosTimestampDriver.floor("2024-01-01");
                currentMicros = day1;

                final File rootDir = temp.newFolder();
                final CairoConfiguration cfg = new DefaultTestCairoConfiguration(rootDir.getAbsolutePath()) {
                    @Override
                    public MicrosecondClock getMicrosecondClock() {
                        return () -> currentMicros;
                    }
                };

                try (CairoEngine warmEngine = new CairoEngine(cfg) {
                    @Override
                    public WalTxnTypeHandler getWalTxnTypeHandler() {
                        return sealUnsealHandler;
                    }
                }) {
                    warmEngine.load();
                    warmEngine.buildViewGraphs();
                    try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(warmEngine);
                         LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, warmEngine, 1)) {
                        warmEngine.execute("CREATE TABLE base_zero_tv (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                        warmEngine.execute("CREATE LIVE VIEW lv_zero_tv FLUSH EVERY 60s START FROM BEGINNING AS "
                                + "SELECT ts, k, v, sum(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 7 DAYS PRECEDING AND CURRENT ROW) AS total FROM base_zero_tv", ctx);
                        warmEngine.execute("CREATE TABLE base_set_param (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                        warmEngine.execute("CREATE LIVE VIEW lv_set_param FLUSH EVERY 60s START FROM BEGINNING AS "
                                + "SELECT ts, k, v, sum(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 7 DAYS PRECEDING AND CURRENT ROW) AS total FROM base_set_param", ctx);

                        warmEngine.execute("INSERT INTO base_zero_tv VALUES ('2024-01-01T01:00:00', 'a', 10)", ctx);
                        warmEngine.execute("INSERT INTO base_set_param VALUES ('2024-01-01T01:00:00', 'a', 10)", ctx);
                        drainWalQueue(warmEngine);
                        while (refreshJob.run(Job.RUNNING_STATUS)) {
                        }
                        drainWalQueue(warmEngine);

                        final TableToken baseToken = warmEngine.verifyTableName("base_zero_tv");
                        try (WalWriter walWriter = warmEngine.getWalWriter(baseToken)) {
                            walWriter.appendCustomEvent(sealType, mem -> mem.putLong(day1));
                        }
                        drainWalQueue(warmEngine);
                        if (flushPastSeal) {
                            currentMicros += 61 * Micros.SECOND_MICROS;
                            while (refreshJob.run(Job.RUNNING_STATUS)) {
                            }
                            drainWalQueue(warmEngine);
                        }

                        // Discarded write targeting sealed day 1, followed by unseal (truncateVersion stays 0)
                        // and a valid day-2 write.
                        warmEngine.execute("INSERT INTO base_zero_tv VALUES ('2024-01-01T02:00:00', 'a', 999)", ctx);
                        try (WalWriter walWriter = warmEngine.getWalWriter(baseToken)) {
                            walWriter.appendCustomEvent(unsealType, mem -> mem.putLong(day1));
                        }
                        warmEngine.execute("INSERT INTO base_zero_tv VALUES ('2024-01-02T01:00:00', 'a', 20)", ctx);

                        // Also queue a WAL-segment WalTxnType.SQL event (SET PARAM) at truncateVersion == 0.
                        warmEngine.execute("INSERT INTO base_set_param VALUES ('2024-01-01T02:00:00', 'a', 20)", ctx);
                        warmEngine.execute("ALTER TABLE base_set_param SET PARAM maxUncommittedRows = 100", ctx);
                        drainWalQueue(warmEngine);

                        try (TableReader reader = warmEngine.getReader(baseToken)) {
                            Assert.assertEquals(0L, reader.getTxFile().getTruncateVersion());
                            Assert.assertEquals(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_NONE,
                                    reader.getTxFile().getMaxReadOnlyPartitionCeil());
                        }
                    }
                }

                // Cold restart: both tables have truncateVersion == 0 and ceil == NONE, so
                // hasPreRestartReadOnlyRisk() must detect the WAL-segment non-DATA events.
                try (CairoEngine coldEngine = new CairoEngine(cfg) {
                    @Override
                    public WalTxnTypeHandler getWalTxnTypeHandler() {
                        return sealUnsealHandler;
                    }
                }) {
                    coldEngine.load();
                    coldEngine.buildViewGraphs();
                    drainWalQueue(coldEngine);
                    try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(coldEngine);
                         LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, coldEngine, 1)) {
                        final LiveViewInstance zeroTvInstance = coldEngine.getLiveViewRegistry().getViewInstance("lv_zero_tv");
                        final LiveViewInstance setParamInstance = coldEngine.getLiveViewRegistry().getViewInstance("lv_set_param");
                        Assert.assertNotNull(zeroTvInstance);
                        Assert.assertNotNull(setParamInstance);
                        zeroTvInstance.setLastFlushTimeUs(currentMicros);
                        setParamInstance.setLastFlushTimeUs(currentMicros);

                        // Within FLUSH EVERY window: both views must detect pre-restart risk and hold off lead drain.
                        currentMicros += Micros.SECOND_MICROS;
                        while (refreshJob.run(Job.RUNNING_STATUS)) {
                        }
                        Assert.assertTrue("expected cached pre-restart risk (flushPastSeal=" + flushPastSeal + ")",
                                zeroTvInstance.isCachedPreRestartReadOnlyRisk());
                        Assert.assertEquals(0L, zeroTvInstance.getLeadRowCount());
                        Assert.assertTrue("expected cached pre-restart risk for SET PARAM",
                                setParamInstance.isCachedPreRestartReadOnlyRisk());
                        Assert.assertEquals(0L, setParamInstance.getLeadRowCount());

                        // Past FLUSH EVERY: coupled refresh catches up from applied base and excludes dropped v=999.
                        currentMicros += 61 * Micros.SECOND_MICROS;
                        while (refreshJob.run(Job.RUNNING_STATUS)) {
                        }
                        drainWalQueue(coldEngine);

                        assertQuery("SELECT ts, k, v, total FROM lv_zero_tv")
                                .withEngine(coldEngine)
                                .withContext(ctx)
                                .timestamp("ts")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        ts\tk\tv\ttotal
                                        2024-01-01T01:00:00.000000Z\ta\t10\t10.0
                                        2024-01-02T01:00:00.000000Z\ta\t20\t30.0
                                        """);

                        // Subsequent write after catch-up resumes in-memory lead mode.
                        coldEngine.execute("INSERT INTO base_zero_tv VALUES ('2024-01-02T02:00:00', 'a', 5)", ctx);
                        drainWalQueue(coldEngine);
                        currentMicros += Micros.SECOND_MICROS;
                        while (refreshJob.run(Job.RUNNING_STATUS)) {
                        }
                        Assert.assertEquals(1L, zeroTvInstance.getLeadRowCount());
                        assertQuery("SELECT ts, k, v, total FROM lv_zero_tv")
                                .withEngine(coldEngine)
                                .withContext(ctx)
                                .timestamp("ts")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        ts\tk\tv\ttotal
                                        2024-01-01T01:00:00.000000Z\ta\t10\t10.0
                                        2024-01-02T01:00:00.000000Z\ta\t20\t30.0
                                        2024-01-02T02:00:00.000000Z\ta\t5\t35.0
                                        """);
                    }
                }
            });
        }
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
                    assertQuery("SELECT ts, k, v, total FROM lv_cleared")
                            .withEngine(coldEngine)
                            .withContext(ctx)
                            .timestamp("ts")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    ts\tk\tv\ttotal
                                    2024-01-01T01:00:00.000000Z\ta\t10\t10.0
                                    """);
                    assertQuery("SELECT ts, k, v, total FROM lv_empty_lag")
                            .withEngine(coldEngine)
                            .withContext(ctx)
                            .timestamp("ts")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    ts\tk\tv\ttotal
                                    """);
                    assertQuery("SELECT ts, k, v, total FROM lv_post_apply")
                            .withEngine(coldEngine)
                            .withContext(ctx)
                            .timestamp("ts")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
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
                    assertQuery("SELECT ts, k, v, total FROM lv_cleared")
                            .withEngine(coldEngine)
                            .withContext(ctx)
                            .timestamp("ts")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    ts\tk\tv\ttotal
                                    2024-01-01T01:00:00.000000Z\ta\t10\t10.0
                                    2024-01-02T02:00:00.000000Z\ta\t15\t25.0
                                    """);
                }
            }
        });
    }

    @Test
    public void testDetachSoftLinkedPartitionPublishesClearedReadOnlyCeil() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_ALL_PARTITION_OPERATIONS_ALLOWED, true);
        assertMemoryLeak(() -> {
            currentMicros = MicrosTimestampDriver.floor("2025-01-02T12:00:00");
            execute("CREATE TABLE base_detach (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv_detach FLUSH EVERY 60s START FROM BEGINNING AS "
                    + "SELECT ts, k, v, sum(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 7 DAYS PRECEDING AND CURRENT ROW) AS total FROM base_detach WHERE k = 'a'");

            execute("INSERT INTO base_detach VALUES ('2025-01-01T01:00:00', 'a', 10), ('2025-01-02T01:00:00', 'b', 20), ('2025-01-03T01:00:00', 'b', 30)");
            drainWalQueue();

            attachPartitionSoftLink("base_detach", "2025-01-02");

            final TableToken baseToken = engine.verifyTableName("base_detach");
            final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(baseToken);
            Assert.assertEquals(MicrosTimestampDriver.floor("2025-01-03"), tracker.getMaxReadOnlyPartitionCeil());

            try (LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, engine, 1)) {
                currentMicros += 61 * Micros.SECOND_MICROS;
                while (refreshJob.run(Job.RUNNING_STATUS)) {
                }
                drainWalQueue();

                // Detaching the only soft-linked partition must immediately publish the cleared ceiling
                // so live views whose frontier sits below the detached partition resume lead mode.
                execute("ALTER TABLE base_detach DETACH PARTITION LIST '2025-01-02'");
                drainWalQueue();

                Assert.assertEquals(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_NONE, tracker.getMaxReadOnlyPartitionCeil());
                Assert.assertTrue(tracker.hasReadOnlyPartitionCeilLowered());

                execute("INSERT INTO base_detach VALUES ('2025-01-01T02:00:00', 'a', 15)");
                drainWalQueue();

                currentMicros += Micros.SECOND_MICROS;
                while (refreshJob.run(Job.RUNNING_STATUS)) {
                }

                final LiveViewInstance lvInstance = engine.getLiveViewRegistry().getViewInstance("lv_detach");
                Assert.assertNotNull(lvInstance);
                Assert.assertEquals(1L, lvInstance.getLeadRowCount());
                assertQuery("SELECT ts, k, v, total FROM lv_detach")
                        .timestamp("ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                ts\tk\tv\ttotal
                                2025-01-01T01:00:00.000000Z\ta\t10\t10.0
                                2025-01-01T02:00:00.000000Z\ta\t15\t25.0
                                """);
            }
        });
    }

    @Test
    public void testReadOnlyTransitionFlushesUnflushedLeadWithoutDoubleFeed() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, true);
        assertMemoryLeak(() -> {
            currentMicros = MicrosTimestampDriver.floor("2025-01-04T00:00:00");
            execute("CREATE TABLE base_lead_ro (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");

            // Prepare an external partition directory detached from base_lead_ro itself (matching table_id)
            // for a future soft-linked attach, then drop the temporary future day before creating the live view.
            execute("INSERT INTO base_lead_ro VALUES ('2025-01-01T00:00:00', 'a', 10), ('2025-01-03T00:00:00', 'a', 100), ('2025-01-04T00:00:00', 'a', 200)");
            drainWalQueue();
            final TableToken baseToken = engine.verifyTableName("base_lead_ro");
            execute("ALTER TABLE base_lead_ro DETACH PARTITION LIST '2025-01-03'");
            execute("ALTER TABLE base_lead_ro DROP PARTITION LIST '2025-01-04'");
            drainWalQueue();

            final File dbRoot = new File(engine.getConfiguration().getDbRoot().toString());
            final File detachedDir = new File(new File(dbRoot, baseToken.getDirName()), "2025-01-03" + TableUtils.DETACHED_DIR_MARKER);
            final File externalDir = new File(temp.newFolder(), "2025-01-03");
            Assert.assertTrue(detachedDir.renameTo(externalDir));
            final File attachableLink = new File(new File(dbRoot, baseToken.getDirName()), "2025-01-03" + TableUtils.ATTACHABLE_DIR_MARKER);
            Files.createSymbolicLink(attachableLink.toPath(), externalDir.toPath());

            execute("CREATE LIVE VIEW lv_lead_ro FLUSH EVERY 60s START FROM BEGINNING AS "
                    + "SELECT ts, k, v, sum(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 7 DAYS PRECEDING AND CURRENT ROW) AS total FROM base_lead_ro");

            try (LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, engine, 1)) {
                // Complete initial backfill, then flush one incremental commit to stamp lastFlushTimeUs.
                currentMicros += 61 * Micros.SECOND_MICROS;
                while (refreshJob.run(Job.RUNNING_STATUS)) {
                }
                drainWalQueue();

                execute("INSERT INTO base_lead_ro VALUES ('2025-01-01T01:00:00', 'a', 10)");
                drainWalQueue();
                currentMicros += 61 * Micros.SECOND_MICROS;
                while (refreshJob.run(Job.RUNNING_STATUS)) {
                }
                drainWalQueue();

                // Next commit within FLUSH EVERY 60s is absorbed into the un-flushed in-memory lead.
                execute("INSERT INTO base_lead_ro VALUES ('2025-01-02T00:00:00', 'a', 5)");
                drainWalQueue();
                currentMicros += Micros.SECOND_MICROS;
                while (refreshJob.run(Job.RUNNING_STATUS)) {
                }

                final LiveViewInstance lvInstance = engine.getLiveViewRegistry().getViewInstance("lv_lead_ro");
                Assert.assertNotNull(lvInstance);
                Assert.assertEquals(1L, lvInstance.getLeadRowCount());
                Assert.assertTrue(lvInstance.getRefreshedUpToSeqTxn() > lvInstance.getLastProcessedSeqTxn());

                // Bypass WAL under suspended.write.denied=true to attach a soft-linked partition above
                // the live view's frontier: maxReadOnlyPartitionCeil rises without recording a WAL divergence.
                execute("ALTER TABLE base_lead_ro SUSPEND WAL");
                execute("ALTER TABLE base_lead_ro ATTACH PARTITION LIST '2025-01-03'");
                execute("ALTER TABLE base_lead_ro RESUME WAL");
                execute("INSERT INTO base_lead_ro VALUES ('2025-01-04T00:00:00', 'a', 20)");
                drainWalQueue();

                // Next flush-due refresh sees readOnlyBase=true and isRangeProvablyClean=true while
                // un-flushed lead rows exist; it must flush the lead once rather than double-feeding it.
                currentMicros += 61 * Micros.SECOND_MICROS;
                while (refreshJob.run(Job.RUNNING_STATUS)) {
                }
                drainWalQueue();

                Assert.assertEquals(0L, lvInstance.getLeadRowCount());
                Assert.assertEquals(lvInstance.getLastProcessedSeqTxn(), lvInstance.getRefreshedUpToSeqTxn());
                assertQuery("SELECT ts, k, v, total FROM lv_lead_ro")
                        .timestamp("ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                ts\tk\tv\ttotal
                                2025-01-01T00:00:00.000000Z\ta\t10\t10.0
                                2025-01-01T01:00:00.000000Z\ta\t10\t20.0
                                2025-01-02T00:00:00.000000Z\ta\t5\t25.0
                                2025-01-04T00:00:00.000000Z\ta\t20\t45.0
                                """);
            }
        });
    }

    @Test
    public void testColdRestartTimelineRestoreAcrossDownstreamEvent() throws Exception {
        // B1: checkpoint timeline replay (replayToApplied) must not break or throw
        // LiveViewApplyLagException on downstream WAL events (types 64..67), whether
        // CheckWalTransactionsJob initialized writerTxn first (leaving maxReadOnlyPartitionCeil
        // UNKNOWN) or LiveViewRefreshJob ran first (writerTxn == -1).
        for (final boolean initTrackerBeforeRestore : new boolean[]{false, true}) {
            assertMemoryLeak(() -> {
                final long day1 = MicrosTimestampDriver.floor("2024-01-01");
                final long day2 = MicrosTimestampDriver.floor("2024-01-02");
                final byte downstreamType = 66;
                currentMicros = day1;

                final File coldRoot = temp.newFolder();
                final CairoConfiguration coldConfig = new DefaultTestCairoConfiguration(coldRoot.getAbsolutePath()) {
                    @Override
                    public MicrosecondClock getMicrosecondClock() {
                        return () -> currentMicros;
                    }
                };
                final WalTxnTypeHandler noOpHandler = (walTxnType, writer, cursor, seqTxn) -> 0;

                try (CairoEngine warmEngine = new CairoEngine(coldConfig) {
                    @Override
                    public WalTxnTypeHandler getWalTxnTypeHandler() {
                        return noOpHandler;
                    }
                }) {
                    warmEngine.load();
                    warmEngine.buildViewGraphs();
                    try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(warmEngine);
                         LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, warmEngine, 1)) {
                        warmEngine.execute("CREATE TABLE base_cp_ds (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                        warmEngine.execute("CREATE LIVE VIEW lv_cp_ds FLUSH EVERY 1s START FROM BEGINNING AS "
                                + "SELECT ts, k, v, sum(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 7 DAYS PRECEDING AND CURRENT ROW) AS total FROM base_cp_ds", ctx);
                        warmEngine.execute("INSERT INTO base_cp_ds VALUES ('2024-01-01T01:00:00', 'a', 10), ('2024-01-02T01:00:00', 'a', 20)", ctx);
                        drainWalQueue(warmEngine);

                        // First flush seals checkpoint root #1 at baseSeqTxn=1.
                        currentMicros += 2 * Micros.SECOND_MICROS;
                        while (refreshJob.run(Job.RUNNING_STATUS)) {
                        }
                        drainWalQueue(warmEngine);

                        // Drop older partition retained by the live view so a fallback rebuild would
                        // be refused by the restatement guard, then append a downstream WAL event + DATA
                        // within the 5-minute checkpoint cadence so the replay gap spans the event.
                        warmEngine.execute("ALTER TABLE base_cp_ds DROP PARTITION LIST '2024-01-01'", ctx);
                        final TableToken baseToken = warmEngine.verifyTableName("base_cp_ds");
                        try (WalWriter walWriter = warmEngine.getWalWriter(baseToken)) {
                            walWriter.appendCustomEvent(downstreamType, mem -> mem.putLong(day2));
                        }
                        warmEngine.execute("INSERT INTO base_cp_ds VALUES ('2024-01-02T02:00:00', 'a', 30)", ctx);
                        drainWalQueue(warmEngine);

                        currentMicros += 2 * Micros.SECOND_MICROS;
                        while (refreshJob.run(Job.RUNNING_STATUS)) {
                        }
                        drainWalQueue(warmEngine);

                        final LiveViewInstance warmInstance = warmEngine.getLiveViewRegistry().getViewInstance("lv_cp_ds");
                        Assert.assertNotNull(warmInstance);
                        Assert.assertTrue("replay gap must span the downstream event",
                                warmInstance.getLastProcessedSeqTxn() > warmInstance.getHeadCheckpointBaseSeqTxn());
                    }
                }

                try (CairoEngine coldEngine = new CairoEngine(coldConfig) {
                    @Override
                    public WalTxnTypeHandler getWalTxnTypeHandler() {
                        return noOpHandler;
                    }
                }) {
                    coldEngine.load();
                    coldEngine.buildViewGraphs();
                    if (initTrackerBeforeRestore) {
                        // Mirror CheckWalTransactionsJob initializing writerTxn while maxReadOnlyPartitionCeil stays UNKNOWN.
                        drainWalQueue(coldEngine);
                    }
                    final TableToken baseToken = coldEngine.verifyTableName("base_cp_ds");
                    final SeqTxnTracker tracker = coldEngine.getTableSequencerAPI().getTxnTracker(baseToken);
                    Assert.assertEquals(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_UNKNOWN, tracker.getMaxReadOnlyPartitionCeil());

                    try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(coldEngine);
                         LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, coldEngine, 1)) {
                        currentMicros += 2 * Micros.SECOND_MICROS;
                        while (refreshJob.run(Job.RUNNING_STATUS)) {
                        }
                        drainWalQueue(coldEngine);

                        final LiveViewInstance coldInstance = coldEngine.getLiveViewRegistry().getViewInstance("lv_cp_ds");
                        Assert.assertNotNull(coldInstance);
                        Assert.assertEquals(
                                "timeline restore must succeed with initTrackerBeforeRestore=" + initTrackerBeforeRestore,
                                LiveViewCheckpointRecoveryPhase.ROUTE_TIMELINE_RESTORE,
                                coldInstance.getCheckpointRestoreRoute()
                        );
                        Assert.assertFalse(coldInstance.isInvalid());
                        Assert.assertEquals(0L, coldInstance.getCheckpointRebuildAttempts());
                        Assert.assertEquals(0L, coldInstance.getCheckpointTimelineResets());

                        // Subsequent writes must keep refreshing normally after timeline restore.
                        coldEngine.execute("INSERT INTO base_cp_ds VALUES ('2024-01-02T03:00:00', 'a', 40)", ctx);
                        drainWalQueue(coldEngine);
                        currentMicros += 2 * Micros.SECOND_MICROS;
                        while (refreshJob.run(Job.RUNNING_STATUS)) {
                        }
                        drainWalQueue(coldEngine);

                        assertQuery("SELECT ts, k, v, total FROM lv_cp_ds")
                                .withEngine(coldEngine)
                                .withContext(ctx)
                                .timestamp("ts")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        ts\tk\tv\ttotal
                                        2024-01-01T01:00:00.000000Z\ta\t10\t10.0
                                        2024-01-02T01:00:00.000000Z\ta\t20\t30.0
                                        2024-01-02T02:00:00.000000Z\ta\t30\t60.0
                                        2024-01-02T03:00:00.000000Z\ta\t40\t100.0
                                        """);
                    }
                }
            });
        }
    }

    @Test
    public void testPreRestartNonWalDropAfterReadOnlySkipExcludesDroppedRow() throws Exception {
        // D1: when a read-only partition discards a pre-restart DATA commit and is then dropped
        // before restart without writing a non-DATA WAL transaction (via enforceTtl() inside a DATA
        // commit or via FORCE DROP PARTITION), post-restart catch-up must still route through the
        // applied base rather than materializing the discarded row from raw WAL.
        for (final boolean useTtlDrop : new boolean[]{true, false}) {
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
                        final String ddl = useTtlDrop
                                ? "CREATE TABLE base_nonwal_drop (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY TTL 2 DAYS WAL"
                                : "CREATE TABLE base_nonwal_drop (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL";
                        warmEngine.execute(ddl, ctx);
                        warmEngine.execute("CREATE LIVE VIEW lv_nonwal_drop FLUSH EVERY 60s START FROM BEGINNING AS "
                                + "SELECT ts, k, v, sum(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 7 DAYS PRECEDING AND CURRENT ROW) AS total FROM base_nonwal_drop WHERE k = 'a'", ctx);
                        warmEngine.execute("INSERT INTO base_nonwal_drop VALUES ('2024-01-01T01:00:00', 'a', 10), ('2024-01-02T01:00:00', 'b', 20)", ctx);
                        drainWalQueue(warmEngine);

                        attachPartitionSoftLink(warmEngine, ctx, "base_nonwal_drop", "2024-01-01");

                        currentMicros += 2 * Micros.SECOND_MICROS;
                        while (refreshJob.run(Job.RUNNING_STATUS)) {
                        }
                        drainWalQueue(warmEngine);

                        // Pre-restart DATA commit into read-only day 1 is discarded on apply.
                        warmEngine.execute("INSERT INTO base_nonwal_drop VALUES ('2024-01-01T02:00:00', 'a', 999)", ctx);
                        drainWalQueue(warmEngine);

                        if (useTtlDrop) {
                            // Advance clock past TTL and insert day 5 so enforceTtl() drops day 1 inside a DATA commit.
                            currentMicros = MicrosTimestampDriver.floor("2024-01-05") + Micros.HOUR_MICROS;
                            warmEngine.execute("INSERT INTO base_nonwal_drop VALUES ('2024-01-05T01:00:00', 'a', 30)", ctx);
                            drainWalQueue(warmEngine);
                        } else {
                            // Drop read-only day 1 via FORCE DROP PARTITION (bypasses WAL).
                            warmEngine.execute("ALTER TABLE base_nonwal_drop FORCE DROP PARTITION LIST '2024-01-01'", ctx);
                            warmEngine.execute("INSERT INTO base_nonwal_drop VALUES ('2024-01-05T01:00:00', 'a', 30)", ctx);
                            drainWalQueue(warmEngine);
                        }
                    }
                }

                try (CairoEngine coldEngine = new CairoEngine(coldConfig)) {
                    coldEngine.load();
                    coldEngine.buildViewGraphs();
                    drainWalQueue(coldEngine);
                    try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(coldEngine);
                         LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, coldEngine, 1)) {
                        currentMicros += 120 * Micros.SECOND_MICROS;
                        while (refreshJob.run(Job.RUNNING_STATUS)) {
                        }
                        drainWalQueue(coldEngine);

                        assertQuery("SELECT ts, k, v, total FROM lv_nonwal_drop")
                                .withEngine(coldEngine)
                                .withContext(ctx)
                                .timestamp("ts")
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        ts\tk\tv\ttotal
                                        2024-01-01T01:00:00.000000Z\ta\t10\t10.0
                                        2024-01-05T01:00:00.000000Z\ta\t30\t40.0
                                        """);
                    }
                }
            });
        }
    }

    @Test
    public void testRuntimeRestoreAcrossDownstreamEventWithReadOnlyPartitionAboveRoot() throws Exception {
        // B1: warm runtime restore (triggered by benign base metadata drift + O3 write) must not
        // break on downstream WAL events when a read-only partition sits above the checkpoint root.
        assertMemoryLeak(() -> {
            final long day1 = MicrosTimestampDriver.floor("2024-01-01");
            final byte sealType = 64;
            currentMicros = day1;

            final File rootDir = temp.newFolder();
            final CairoConfiguration cfg = new DefaultTestCairoConfiguration(rootDir.getAbsolutePath()) {
                @Override
                public MicrosecondClock getMicrosecondClock() {
                    return () -> currentMicros;
                }
            };
            final WalTxnTypeHandler noOpHandler = (walTxnType, writer, cursor, seqTxn) -> 0;

            try (CairoEngine customEngine = new CairoEngine(cfg) {
                @Override
                public WalTxnTypeHandler getWalTxnTypeHandler() {
                    return noOpHandler;
                }
            }) {
                customEngine.load();
                customEngine.buildViewGraphs();
                try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(customEngine);
                     LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, customEngine, 1)) {
                    customEngine.execute("CREATE TABLE base_rt_ds (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                    customEngine.execute("CREATE LIVE VIEW lv_rt_ds FLUSH EVERY 1s START FROM BEGINNING AS "
                            + "SELECT ts, k, v, sum(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 7 DAYS PRECEDING AND CURRENT ROW) AS total FROM base_rt_ds", ctx);
                    customEngine.execute("INSERT INTO base_rt_ds VALUES ('2023-12-31T01:00:00', 'a', 10), ('2024-01-01T01:00:00', 'a', 20)", ctx);
                    drainWalQueue(customEngine);

                    // First flush seals checkpoint root #1 at baseSeqTxn=1.
                    currentMicros += 2 * Micros.SECOND_MICROS;
                    while (refreshJob.run(Job.RUNNING_STATUS)) {
                    }
                    drainWalQueue(customEngine);

                    // Drop older retained partition, advance active partition to day 2 so day 1 can be
                    // soft-link attached read-only (above root's 2024-01-01T01:00), emit a downstream WAL
                    // event, and flush day 2 data within the 5-minute checkpoint cadence.
                    customEngine.execute("ALTER TABLE base_rt_ds DROP PARTITION LIST '2023-12-31'", ctx);
                    customEngine.execute("INSERT INTO base_rt_ds VALUES ('2024-01-02T01:00:00', 'a', 30)", ctx);
                    drainWalQueue(customEngine);
                    attachPartitionSoftLink(customEngine, ctx, "base_rt_ds", "2024-01-01");
                    final TableToken baseToken = customEngine.verifyTableName("base_rt_ds");
                    try (WalWriter walWriter = customEngine.getWalWriter(baseToken)) {
                        walWriter.appendCustomEvent(sealType, mem -> mem.putLong(day1));
                    }
                    customEngine.execute("INSERT INTO base_rt_ds VALUES ('2024-01-02T02:00:00', 'a', 40)", ctx);
                    drainWalQueue(customEngine);

                    currentMicros += 2 * Micros.SECOND_MICROS;
                    while (refreshJob.run(Job.RUNNING_STATUS)) {
                    }
                    drainWalQueue(customEngine);

                    // Trigger runtime restore via benign ADD COLUMN + O3 write into writable day 2.
                    customEngine.execute("ALTER TABLE base_rt_ds ADD COLUMN extra INT", ctx);
                    customEngine.execute("INSERT INTO base_rt_ds VALUES ('2024-01-02T00:30:00', 'a', 5, 1)", ctx);
                    drainWalQueue(customEngine);

                    currentMicros += 2 * Micros.SECOND_MICROS;
                    while (refreshJob.run(Job.RUNNING_STATUS)) {
                    }
                    drainWalQueue(customEngine);

                    final LiveViewInstance instance = customEngine.getLiveViewRegistry().getViewInstance("lv_rt_ds");
                    Assert.assertNotNull(instance);
                    Assert.assertFalse("runtime restore must not enter REBUILD_BLOCKED", instance.isInvalid());
                    Assert.assertTrue("expected checkpoint runtime restore to succeed",
                            instance.getCheckpointRuntimeRestores() >= 1);
                    assertQuery("SELECT ts, k, v, total FROM lv_rt_ds")
                            .withEngine(customEngine)
                            .withContext(ctx)
                            .timestamp("ts")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    ts\tk\tv\ttotal
                                    2023-12-31T01:00:00.000000Z\ta\t10\t10.0
                                    2024-01-01T01:00:00.000000Z\ta\t20\t30.0
                                    2024-01-02T00:30:00.000000Z\ta\t5\t35.0
                                    2024-01-02T01:00:00.000000Z\ta\t30\t65.0
                                    2024-01-02T02:00:00.000000Z\ta\t40\t105.0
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
        Assert.assertFalse(tracker.hasReadOnlyPartitionCeilLowered());
        tracker.setMaxReadOnlyPartitionCeil(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_NONE);
        Assert.assertTrue(tracker.hasReadOnlyPartitionCeilLowered());
        Assert.assertEquals(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_NONE, tracker.getMaxReadOnlyPartitionCeil());
        tracker.initMaxReadOnlyPartitionCeil(ceil);
        Assert.assertEquals(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_NONE, tracker.getMaxReadOnlyPartitionCeil());

        // Setting UNKNOWN -> NONE does not report a lowered read-only ceiling.
        final SeqTxnTracker cleanTracker = new SeqTxnTracker(configuration);
        cleanTracker.setMaxReadOnlyPartitionCeil(SeqTxnTracker.READ_ONLY_PARTITION_CEIL_NONE);
        Assert.assertFalse(cleanTracker.hasReadOnlyPartitionCeilLowered());

        // recordReadOnlySkipped is monotonic.
        Assert.assertEquals(Numbers.LONG_NULL, tracker.getReadOnlySkippedSeqTxn());
        tracker.recordReadOnlySkipped(5L);
        Assert.assertEquals(5L, tracker.getReadOnlySkippedSeqTxn());
        tracker.recordReadOnlySkipped(3L);
        Assert.assertEquals(5L, tracker.getReadOnlySkippedSeqTxn());
        tracker.recordReadOnlySkipped(8L);
        Assert.assertEquals(8L, tracker.getReadOnlySkippedSeqTxn());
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
