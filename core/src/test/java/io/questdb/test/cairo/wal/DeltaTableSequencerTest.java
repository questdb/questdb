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

package io.questdb.test.cairo.wal;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ErrorTag;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMARW;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.WalEventCursor;
import io.questdb.cairo.wal.WalTxnTypeHandler;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.cairo.wal.seq.TableSequencerCursorHolder;
import io.questdb.cairo.wal.seq.TableTransactionLog;
import io.questdb.cairo.wal.seq.TableTransactionLogFile;
import io.questdb.cairo.wal.seq.TableTransactionLogV1;
import io.questdb.cairo.wal.seq.TransactionLogCursor;
import io.questdb.std.MemoryTag;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static io.questdb.cairo.wal.WalUtils.*;

public class DeltaTableSequencerTest extends AbstractCairoTest {
    private static final AtomicInteger deltaRecoveryCalls = new AtomicInteger();
    private static final AtomicReference<Consumer<TableToken>> onNotifyWalTxnCommitted = new AtomicReference<>();

    @BeforeClass
    public static void setUpStatic() throws Exception {
        engineFactory = configuration -> new CairoEngine(configuration) {
            @Override
            public WalTxnTypeHandler getWalTxnTypeHandler() {
                return new WalTxnTypeHandler() {
                    @Override
                    public int applyUnknownWalTxn(byte walTxnType, TableWriter writer, WalEventCursor cursor, long seqTxn) {
                        return 0;
                    }

                    @Override
                    public long recoverDeltaTable(CairoEngine engine, TableToken tableToken) {
                        deltaRecoveryCalls.incrementAndGet();
                        return DELTA_RECOVERY_SKIPPED;
                    }
                };
            }

            @Override
            public boolean isDeltaTableSupported() {
                return true;
            }

            @Override
            public boolean notifyWalTxnCommitted(@NotNull TableToken tableToken) {
                final boolean isPublished = super.notifyWalTxnCommitted(tableToken);
                final Consumer<TableToken> hook = onNotifyWalTxnCommitted.get();
                if (hook != null) {
                    hook.accept(tableToken);
                }
                return isPublished;
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testEmptyDeltaPartitionedJournal() throws Exception {
        testEmptyJournal(true, 16);
    }

    @Test
    public void testEmptyDeltaUnpartitionedJournal() throws Exception {
        testEmptyJournal(true, 0);
    }

    @Test
    public void testEmptyWalPartitionedJournal() throws Exception {
        testEmptyJournal(false, 16);
    }

    @Test
    public void testEmptyWalUnpartitionedJournal() throws Exception {
        testEmptyJournal(false, 0);
    }

    @Test
    public void testReloadAndReopenKeepCallerCursorV1() throws Exception {
        assertReloadAndReopenKeepCallerCursor(0);
    }

    @Test
    public void testReloadAndReopenKeepCallerCursorV2() throws Exception {
        assertReloadAndReopenKeepCallerCursor(16);
    }

    @Test
    public void testResumeTableClearsSuspendedBeforeNotifying() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE d (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY DELTA");
            final TableToken deltaToken = engine.verifyTableName("d");
            final SeqTxnTracker deltaTracker = engine.getTableSequencerAPI().getTxnTracker(deltaToken);
            deltaTracker.initTxns(0, 1, false);
            execute("ALTER TABLE d SUSPEND WAL WITH 'DISK FULL', 'test suspension'");
            Assert.assertTrue(deltaTracker.isSuspended());
            Assert.assertTrue(engine.isWalApplySuspended(deltaToken));

            final AtomicBoolean isDeltaNotified = new AtomicBoolean();
            final AtomicBoolean isDeltaSuspendedAtNotify = new AtomicBoolean(true);
            final AtomicBoolean isDeltaWalApplySuspendedAtNotify = new AtomicBoolean(true);
            final AtomicReference<ErrorTag> deltaErrorTagAtNotify = new AtomicReference<>();
            final AtomicReference<String> deltaErrorMessageAtNotify = new AtomicReference<>();
            deltaRecoveryCalls.set(0);
            onNotifyWalTxnCommitted.set(token -> {
                if (token.equals(deltaToken) && isDeltaNotified.compareAndSet(false, true)) {
                    isDeltaSuspendedAtNotify.set(deltaTracker.isSuspended());
                    isDeltaWalApplySuspendedAtNotify.set(engine.isWalApplySuspended(deltaToken));
                    deltaErrorTagAtNotify.set(deltaTracker.getErrorTag());
                    deltaErrorMessageAtNotify.set(deltaTracker.getErrorMessage());
                    // Simulate an apply worker winning the race immediately on the resume notification.
                    try (ApplyWal2TableJob job = createWalApplyJob(engine)) {
                        job.drain(0);
                    }
                }
            });
            try {
                execute("ALTER TABLE d RESUME WAL");
            } finally {
                onNotifyWalTxnCommitted.set(null);
            }
            Assert.assertTrue("RESUME WAL must publish a WAL apply notification", isDeltaNotified.get());
            Assert.assertFalse("tracker must be unsuspended before notifying", isDeltaSuspendedAtNotify.get());
            Assert.assertFalse("hard suspension must be lifted before notifying", isDeltaWalApplySuspendedAtNotify.get());
            Assert.assertEquals(ErrorTag.NONE, deltaErrorTagAtNotify.get());
            Assert.assertEquals("", deltaErrorMessageAtNotify.get());
            Assert.assertEquals("ApplyWal2TableJob must not drop the resume wake-up", 1, deltaRecoveryCalls.get());

            // Regular WAL table with a pending idle save-point request must also see !isSuspended() at notify time.
            execute("CREATE TABLE w (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO w VALUES ('2024-01-01', 1)");
            drainWalQueue();
            final TableToken walToken = engine.verifyTableName("w");
            final SeqTxnTracker walTracker = engine.getTableSequencerAPI().getTxnTracker(walToken);
            execute("ALTER TABLE w SUSPEND WAL WITH 'DISK FULL', 'wal suspension'");
            execute("INSERT INTO w VALUES ('2024-01-02', 2)");
            walTracker.requestIdleEpoch(1L);

            final AtomicBoolean isWalNotified = new AtomicBoolean();
            final AtomicBoolean isWalSuspendedAtNotify = new AtomicBoolean(true);
            final AtomicBoolean isWalApplySuspendedAtNotify = new AtomicBoolean(true);
            onNotifyWalTxnCommitted.set(token -> {
                if (token.equals(walToken) && isWalNotified.compareAndSet(false, true)) {
                    isWalSuspendedAtNotify.set(walTracker.isSuspended());
                    isWalApplySuspendedAtNotify.set(engine.isWalApplySuspended(walToken));
                }
            });
            try {
                execute("ALTER TABLE w RESUME WAL");
            } finally {
                onNotifyWalTxnCommitted.set(null);
            }
            Assert.assertTrue("RESUME WAL must publish a WAL apply notification", isWalNotified.get());
            Assert.assertFalse("tracker must be unsuspended before notifying", isWalSuspendedAtNotify.get());
            Assert.assertFalse("hard suspension must be lifted before notifying", isWalApplySuspendedAtNotify.get());
            try (ApplyWal2TableJob job = createWalApplyJob(engine)) {
                job.drain(0);
            }
            assertQuery("SELECT x FROM w ORDER BY x").noLeakCheck().expectSize().returns("x\n1\n2\n");
        });
    }

    @Test
    public void testUnknownJournalFormatRejected() throws Exception {
        assertMemoryLeak(() -> {
            TableToken token = createDelta();
            try (Path path = new Path(); MemoryCMARW mem = Vm.getCMARWInstance()) {
                path.of(configuration.getDbRoot()).concat(token).concat(SEQ_DIR);
                int seqPathLen = path.size();
                mem.smallFile(configuration.getFilesFacade(), path.concat(TXNLOG_FILE_NAME).$(), MemoryTag.MMAP_DEFAULT);
                mem.putInt(0, WAL_SEQUENCER_FORMAT_VERSION_V2 + 1);
                mem.close(false);
                path.trimTo(seqPathLen);
                final String expected = "unsupported transaction log version [version=" + (WAL_SEQUENCER_FORMAT_VERSION_V2 + 1);
                TestUtils.assertContains(Assert.assertThrows(CairoException.class,
                        () -> TableTransactionLog.readMaxStructureVersion(configuration.getFilesFacade(), path)).getFlyweightMessage(), expected);
                TestUtils.assertContains(Assert.assertThrows(CairoException.class,
                        () -> engine.getTableSequencerAPI().lastTxn(token)).getFlyweightMessage(), expected);
            }
        });
    }

    private void assertReloadAndReopenKeepCallerCursor(int partTransactionCount) throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, partTransactionCount);
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (int i = 0; i < 3; i++) {
                execute("INSERT INTO t VALUES (" + i + ", " + i + ")");
            }
            TableToken token = engine.verifyTableName("t");
            // The apply job reloads the sequencer while it iterates the carrier's shared cursor.
            try (TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(token, 0)) {
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(1, cursor.getTxn());
                engine.getTableSequencerAPI().reload(token);
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(2, cursor.getTxn());
                Assert.assertTrue(engine.getTableSequencerAPI().releaseAll());
                Assert.assertEquals(3, engine.getTableSequencerAPI().lastTxn(token));
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(3, cursor.getTxn());
                Assert.assertFalse(cursor.hasNext());
            }
        });
    }

    private TableToken createDelta() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 0);
        execute("CREATE TABLE d (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY DELTA");
        TableToken token = engine.verifyTableName("d");
        Assert.assertTrue(engine.getTableSequencerAPI().releaseAll());
        return token;
    }

    private void testEmptyJournal(boolean isDelta, int partTransactionCount) throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, partTransactionCount);
            execute("CREATE TABLE d (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + (isDelta ? "DELTA" : "WAL"));
            TableToken token = engine.verifyTableName("d");
            int recordFormat = partTransactionCount == 0 ? WAL_SEQUENCER_FORMAT_VERSION_V1 : WAL_SEQUENCER_FORMAT_VERSION_V2;
            try (Path path = new Path(); MemoryCMARW mem = Vm.getCMARWInstance()) {
                path.of(configuration.getDbRoot()).concat(token).concat(SEQ_DIR);
                int seqPathLen = path.size();
                mem.smallFile(configuration.getFilesFacade(), path.concat(TXNLOG_FILE_NAME).$(), MemoryTag.MMAP_DEFAULT);
                Assert.assertEquals(recordFormat, mem.getInt(0));
                Assert.assertEquals(0, mem.getLong(TableTransactionLogFile.MAX_TXN_OFFSET_64));
                Assert.assertEquals(partTransactionCount, mem.getInt(TableTransactionLogFile.HEADER_SEQ_PART_SIZE_32));
                if (partTransactionCount == 0) {
                    // Reserved header bytes are not a previous transaction when maxTxn is zero.
                    mem.putLong(TableTransactionLogFile.HEADER_SIZE - TableTransactionLogV1.RECORD_SIZE, 123456789L);
                }
                mem.close(false);
                path.trimTo(seqPathLen);
                Assert.assertEquals(0, TableTransactionLog.readMaxStructureVersion(configuration.getFilesFacade(), path));
                for (int i = 0; i < 2; i++) {
                    Assert.assertTrue(engine.getTableSequencerAPI().releaseAll());
                    Assert.assertEquals(0, engine.getTableSequencerAPI().lastTxn(token));
                    try (
                            TableSequencerCursorHolder holder = new TableSequencerCursorHolder();
                            TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(token, 0, holder)
                    ) {
                        Assert.assertEquals(recordFormat, cursor.getVersion());
                        Assert.assertEquals(partTransactionCount, cursor.getPartitionSize());
                        Assert.assertEquals(0, cursor.getMaxTxn());
                        Assert.assertFalse(cursor.hasNext());
                        cursor.toTop();
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            }
        });
    }
}
