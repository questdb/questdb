/*******************************************************************************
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

package io.questdb.test.cairo.crash;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ErrorTag;
import io.questdb.cairo.RecoveryCoordinator;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.wal.WalSkips;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.seq.TransactionLogCursor;
import io.questdb.std.LongList;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.Set;

/**
 * Loses power at every durability operation of {@code ALTER TABLE ... RESUME WAL FROM TXN} and of the apply that
 * skips what it recorded. Whatever the log holds after the restart decides the table's rows: every inserted id but
 * the ones that a SKIP record ({@link WalUtils#SKIP_WAL_ID}) of the log names. A table that skipped a transaction
 * without a record has lost it, and one that applied a transaction the log skips suspends.
 * <p>
 * The id of a row is the transaction that inserted it.
 */
@RunWith(Parameterized.class)
public class WalSkipCrashSweepTest extends AbstractAdaptiveCrashTest {
    private final String commitMode;
    private final int seqPartTxnCount;

    public WalSkipCrashSweepTest(int seqPartTxnCount, String commitMode) {
        this.seqPartTxnCount = seqPartTxnCount;
        this.commitMode = commitMode;
    }

    // Both log formats: 0 is V1, and a V2 log with 2 records in a part starts new parts among the records of a sweep.
    @Parameterized.Parameters(name = "seqPart={0}, commitMode={1}")
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][]{{0, "sync"}, {0, "adaptive"}, {2, "sync"}, {2, "adaptive"}});
    }

    @Override
    public void setUp() {
        super.setUp();
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, commitMode);
        setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, seqPartTxnCount);
    }

    /**
     * The first power loss leaves a record that the table did not act on. The next start finds it ahead of the
     * transactions it skips, and loses power again while it applies.
     */
    @Test
    public void testApplyOfRecordFoundAhead() throws Exception {
        runWithCrashFacade(() -> {
            final int recordPoint = findRecordPoint();
            final int count = applyRecordFoundAhead(recordPoint, 0);
            Assert.assertTrue("the apply must flush", count > 0);
            for (int k = 1; k <= count; k++) {
                applyRecordFoundAhead(recordPoint, k);
            }
        });
    }

    /**
     * Two skips, each with transactions after it that are not applied yet: the second one rewrites the file of the
     * first, and names a transaction before the first one's record.
     */
    @Test
    public void testResume() throws Exception {
        runWithCrashFacade(() -> {
            final int count = resumeTwice(0);
            Assert.assertTrue("the skips must flush", count > 0);
            for (int k = 1; k <= count; k++) {
                resumeTwice(k);
            }
        });
    }

    private static void insert(int id) throws Exception {
        execute("INSERT INTO t VALUES (" + id + ", '2024-01-01T00:00:0" + id + ".000000Z')");
    }

    private static void suspend(TableToken token) {
        engine.getTableSequencerAPI().suspendTable(token, ErrorTag.NONE, "test");
    }

    // Returns the number of durability operations of the apply.
    private int applyRecordFoundAhead(int recordPoint, int crashPoint) throws Exception {
        final Set<Long> baselineFds = new HashSet<>(crashFf.noCacheOpenFdsSnapshot());
        final TableToken token = createTableWithPendingTxns();
        runWithPowerLossAt(recordPoint, () -> execute("ALTER TABLE t RESUME WAL FROM TXN 4"));
        simulateRestart(new TableToken[]{token});
        reclaimLingeringNonCacheFds(baselineFds);
        new RecoveryCoordinator(engine).recover();
        Assert.assertEquals("the record is in the log", 5, engine.getTableSequencerAPI().lastTxn(token));
        markDurableBaseline();

        final int count = runWithPowerLossAt(crashPoint, () -> {
            engine.notifyWalTxnRepublisher(token);
            drainWalQueue();
        });
        if (crashPoint > 0) {
            recoverAfterCrash(new TableToken[]{token});
        }
        assertRecovered(token, 5, "crash point " + crashPoint);
        assertIds(1, 4, 6);
        dropTable(baselineFds);
        return count;
    }

    private void assertIds(long... ids) throws Exception {
        assertIds(new LongList(ids), "");
    }

    private void assertIds(LongList ids, String message) throws Exception {
        final StringBuilder expected = new StringBuilder("id\n");
        for (int i = 0, n = ids.size(); i < n; i++) {
            expected.append(ids.getQuick(i)).append('\n');
        }
        try {
            assertQuery("SELECT id FROM t").noLeakCheck().expectSize().returns(expected.toString());
        } catch (AssertionError e) {
            throw new AssertionError(message, e);
        }
    }

    // Checks the rows against the log, before and after one more insert.
    private void assertRecovered(TableToken token, long minLastTxn, String message) throws Exception {
        final long lastTxn = engine.getTableSequencerAPI().lastTxn(token);
        Assert.assertTrue(message + ", lastTxn=" + lastTxn, lastTxn >= minLastTxn);
        assertRowsMatchLog(token, message);
        insert((int) lastTxn + 1);
        drainWalQueue();
        assertRowsMatchLog(token, message + ", after another insert");
    }

    private void assertRowsMatchLog(TableToken token, String message) throws Exception {
        final LongList ids = new LongList();
        final LongList skips = new LongList();
        try (TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(token, 0)) {
            while (cursor.hasNext()) {
                if (cursor.getWalId() == WalUtils.SKIP_WAL_ID) {
                    skips.add(WalSkips.getSkipFrom(cursor), WalSkips.getSkipTo(cursor));
                } else {
                    ids.add(cursor.getTxn());
                }
            }
        }
        for (int i = 0, n = skips.size(); i < n; i += 2) {
            for (int j = ids.size() - 1; j > -1; j--) {
                if (ids.getQuick(j) >= skips.getQuick(i) && ids.getQuick(j) <= skips.getQuick(i + 1)) {
                    ids.removeIndex(j);
                }
            }
        }
        Assert.assertFalse(
                message + ", suspended: " + engine.getTableSequencerAPI().getTxnTracker(token).getErrorMessage(),
                anyTableSuspended(token)
        );
        assertIds(ids, message);
    }

    // Transaction 1 is applied, and 2 to 4 wait.
    private TableToken createTableWithPendingTxns() throws Exception {
        execute("CREATE TABLE t (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        final TableToken token = engine.verifyTableName("t");
        insert(1);
        drainWalQueue();
        suspend(token);
        insert(2);
        insert(3);
        insert(4);
        markDurableBaseline();
        return token;
    }

    private void dropTable(Set<Long> baselineFds) throws Exception {
        execute("DROP TABLE t");
        drainWalQueue();
        releaseEngineHandles();
        drainPurgeJob();
        reclaimLingeringNonCacheFds(baselineFds);
    }

    // Returns the first durability operation of a resume that loses the skip and keeps its record.
    private int findRecordPoint() throws Exception {
        for (int k = 1; ; k++) {
            final Set<Long> baselineFds = new HashSet<>(crashFf.noCacheOpenFdsSnapshot());
            final TableToken token = createTableWithPendingTxns();
            runWithPowerLossAt(k, () -> execute("ALTER TABLE t RESUME WAL FROM TXN 4"));
            simulateRestart(new TableToken[]{token});
            reclaimLingeringNonCacheFds(baselineFds);
            new RecoveryCoordinator(engine).recover();
            final boolean isRecorded = engine.getTableSequencerAPI().lastTxn(token) == 5;
            dropTable(baselineFds);
            if (isRecorded) {
                return k;
            }
        }
    }

    // Returns the number of durability operations of the two skips and the apply.
    private int resumeTwice(int crashPoint) throws Exception {
        final Set<Long> baselineFds = new HashSet<>(crashFf.noCacheOpenFdsSnapshot());
        final TableToken token = createTableWithPendingTxns();
        // The last transaction of the log that a completed statement made durable.
        final long[] durableTxn = {4};
        final int count = runWithPowerLossAt(crashPoint, () -> {
            execute("ALTER TABLE t RESUME WAL FROM TXN 3");
            durableTxn[0] = 5;
            suspend(token);
            insert(6);
            execute("ALTER TABLE t RESUME WAL FROM TXN 4");
            durableTxn[0] = 7;
            insert(8);
            drainWalQueue();
        });
        if (crashPoint > 0) {
            recoverAfterCrash(new TableToken[]{token});
        }
        assertRecovered(token, durableTxn[0], "crash point " + crashPoint);
        if (crashPoint == 0) {
            assertIds(1, 4, 6, 8, 9);
        }
        dropTable(baselineFds);
        return count;
    }

    // Runs the action, with a power loss at its given durability operation unless it is 0, and returns how many it had.
    private int runWithPowerLossAt(int crashPoint, Action action) throws Exception {
        final int before = crashFf.durabilityOpCount();
        if (crashPoint > 0) {
            crashFf.armCrashAt(before + crashPoint);
        }
        try {
            action.run();
        } catch (CrashSimulationError ignored) {
        } catch (CairoException e) {
            if (crashFf.getFiredCrash() == null) {
                throw e;
            }
        } finally {
            final boolean hasFired = crashFf.getFiredCrash() != null;
            crashFf.armCrashAt(-1);
            if (crashPoint > 0) {
                Assert.assertTrue("no power loss at " + crashPoint, hasFired);
            }
        }
        return crashFf.durabilityOpCount() - before;
    }

    @FunctionalInterface
    private interface Action {
        void run() throws Exception;
    }
}
