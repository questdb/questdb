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

package io.questdb.test.cairo.lv;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.std.Files;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static io.questdb.cairo.lv.LiveViewRefreshStats.SEGMENT_REPAIR_COUNT;

/**
 * Live view log lines write the names users choose for views, base tables and columns as UTF-8.
 * {@code LogRecord.$(CharSequence)} writes only the low byte of each char, so a name that is not
 * ASCII came out garbled, or as bytes that are not UTF-8 at all. Under JUnit the log validates
 * UTF-8 and throws a {@code LogError} from such a line, which the refresh job counted as a refresh
 * failure.
 * <p>
 * The cases read the real log through {@link LogCapture}: the event recorder renders the text of
 * {@code $} and {@code $safe} alike, so only the log shows the bytes. No case can lose a line:
 * {@code start()} returns once the console writer's ring is empty, the test thread is the only
 * thread that logs, and no case logs as many lines as the ring holds.
 * <p>
 * The names take one value class each: ASCII, whose bytes stay as they were; a 2-byte char whose
 * low byte is no UTF-8 on its own; 2-byte chars whose low bytes are printable ASCII, which a low-byte
 * write garbles silently; 3-byte chars; a surrogate pair, 4 bytes. None of them has a canonical
 * decomposition, so a file system that normalizes names keeps each view's directory as created.
 */
public class LiveViewLogNameTest extends AbstractLiveViewTest {
    // The base of the anchored view: 2-byte chars, the last with a low byte that is no UTF-8 on its own.
    private static final String ANCHORED_BASE = "\u0431\u0430\u0437\u0430\u00f8";
    private static final String CJK_NAME = "\u4e2d\u6587";
    private static final String CYRILLIC_NAME = "\u0436\u0438\u0432";
    private static final String EMOJI_NAME = "\uD83D\uDE00";
    private static final String FAILURE_VIEW_SQL = "SELECT created_at, amount, sum(amount) OVER (PARTITION BY account_id "
            + "ORDER BY created_at ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) s FROM tx";
    private static final String LATIN_NAME = "lv\u00f8";
    // The key column is not projected, so the view carries no sparse publication keys.
    private static final String ROUTINE_VIEW_SQL = "SELECT ts, x, sum(x) OVER (PARTITION BY sym ORDER BY ts "
            + "ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) s FROM base";
    private static final String SPARSE_KEY_COLUMN = "\u043a\u043b\u044e\u0447";
    private static final String SPARSE_TIMESTAMP_COLUMN = "\u0442\u0441";
    private static final String SPARSE_VIEW = "lv\u00f8_\u4e2d";

    @Test
    public void testRefreshFailureLineLogsANonAsciiViewNameAsUtf8() throws Exception {
        final LiveViewBaseAmountOpenFault fault = new LiveViewBaseAmountOpenFault();
        final LogCapture capture = new LogCapture();
        try {
            assertMemoryLeak(fault, () -> {
                execute("CREATE TABLE tx (created_at TIMESTAMP, account_id SYMBOL, amount DOUBLE) "
                        + "TIMESTAMP(created_at) PARTITION BY DAY WAL");
                execute("INSERT INTO tx VALUES ('2026-01-01T09:00:00.000000Z', 'acct-1', 1.0), "
                        + "('2026-01-02T09:10:00.000000Z', 'acct-2', 2.0)");
                drainWalQueue();
                fault.of(engine.verifyTableName("tx").getDirName());
                capture.start();
                final String[] names = {LATIN_NAME, CYRILLIC_NAME};
                for (String name : names) {
                    // The seed's reader opens the base's partitions afresh, which the fault needs.
                    engine.releaseAllReaders();
                    execute("CREATE LIVE VIEW \"" + name + "\" FLUSH EVERY 100ms START FROM BEGINNING AS " + FAILURE_VIEW_SQL);
                    final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance(name);
                    fault.failOpensIn("2026-01-01");
                    try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                        drainJob(job);
                        Assert.assertEquals("the seed fails once", 1, instance.getRefreshFaultCount());
                        Assert.assertFalse(instance.isInvalid());
                        fault.failOpensIn(null);
                        driveSeedToCompletion(job, name);
                    }
                    Assert.assertEquals("the seed recovers with no other failure", 1, instance.getRefreshFaultCount());
                    Assert.assertFalse(instance.isInvalid());
                }
                capture.stop();
                for (String name : names) {
                    capture.assertLogged("live view refresh failed [view=" + name + ", retryCount=1, error=");
                    assertQuery("SELECT * FROM \"" + name + "\"")
                            .noLeakCheck()
                            .timestamp("created_at")
                            .expectSize()
                            .returns("""
                                    created_at\tamount\ts
                                    2026-01-01T09:00:00.000000Z\t1.0\t1.0
                                    2026-01-02T09:10:00.000000Z\t2.0\t2.0
                                    """);
                }
            });
        } finally {
            capture.stop();
        }
    }

    @Test
    public void testRoutineLinesLogNonAsciiViewNamesAsUtf8() throws Exception {
        final LogCapture capture = new LogCapture();
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base VALUES ('2026-01-01T00:00:00.000000Z', 'a', 1.0), "
                        + "('2026-01-01T00:01:00.000000Z', 'a', 2.0)");
                drainWalQueue();
                capture.start();
                final String[] names = {"lv_ascii", LATIN_NAME, CYRILLIC_NAME, CJK_NAME, EMOJI_NAME};
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    for (String name : names) {
                        execute("CREATE LIVE VIEW \"" + name + "\" FLUSH EVERY 100ms START FROM BEGINNING AS " + ROUTINE_VIEW_SQL);
                        driveSeedToCompletion(job, name);
                    }
                    driveRefreshToQuiescence(job);
                }
                for (String name : names) {
                    assertNoRefreshFaults(name);
                }
                // The restore logs the name the view's persisted definition holds.
                restartLiveViewsAndRecover();
                capture.stop();
                for (String name : names) {
                    capture.assertLogged("live view seed sweep completed [view=" + name + ", seedTargetSeqTxn=");
                    capture.assertLogged("restored live view from checkpoint timeline [view=" + name + ", generation=");
                    assertNoRefreshFaults(name);
                    assertQuery("SELECT * FROM \"" + name + "\"")
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .returns("""
                                    ts\tx\ts
                                    2026-01-01T00:00:00.000000Z\t1.0\t1.0
                                    2026-01-01T00:01:00.000000Z\t2.0\t3.0
                                    """);
                }
            });
        } finally {
            capture.stop();
        }
    }

    @Test
    public void testSparsePublicationKeysLineLogsNonAsciiNamesAsUtf8() throws Exception {
        final LogCapture capture = new LogCapture();
        try {
            assertMemoryLeak(() -> {
                final String ts = '"' + SPARSE_TIMESTAMP_COLUMN + '"';
                final String key = '"' + SPARSE_KEY_COLUMN + '"';
                execute("CREATE TABLE base (" + ts + " TIMESTAMP, " + key + " SYMBOL, x DOUBLE) TIMESTAMP(" + ts + ") PARTITION BY DAY WAL");
                capture.start();
                execute("CREATE LIVE VIEW \"" + SPARSE_VIEW + "\" FLUSH EVERY 100ms START FROM BEGINNING AS SELECT " + ts + ", " + key
                        + ", x, sum(x) OVER (PARTITION BY " + key + " ORDER BY " + ts + " ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) s FROM base");
                capture.stop();
                capture.assertLogged("live view carries sparse publication dedup keys [view=" + SPARSE_VIEW
                        + ", timestamp=" + SPARSE_TIMESTAMP_COLUMN + ", key=" + SPARSE_KEY_COLUMN + ']');
                Assert.assertNotNull(engine.getLiveViewRegistry().getViewInstance(SPARSE_VIEW));
                assertQuery("SELECT * FROM \"" + SPARSE_VIEW + "\"")
                        .noLeakCheck()
                        .timestamp(SPARSE_TIMESTAMP_COLUMN)
                        .expectSize()
                        .returns(SPARSE_TIMESTAMP_COLUMN + '\t' + SPARSE_KEY_COLUMN + "\tx\ts\n");
            });
        } finally {
            capture.stop();
        }
    }

    @Test
    public void testUndecomposableChangeSetLineLogsANonAsciiBaseTableNameAsUtf8() throws Exception {
        // One root per commit, as LiveViewCheckpointSegmentRepairTest's correction in one closed segment
        // runs, which decomposes the deep commit below into its anchor segments.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final ChangeSetWalkOpenFault fault = new ChangeSetWalkOpenFault();
        final LogCapture capture = new LogCapture();
        try {
            assertMemoryLeak(fault, () -> {
                final String base = '"' + ANCHORED_BASE + '"';
                execute("CREATE TABLE " + base + " (created_at TIMESTAMP, account_id SYMBOL NOCACHE INDEX CAPACITY 4, amount DOUBLE) "
                        + "TIMESTAMP(created_at) PARTITION BY HOUR WAL");
                execute("INSERT INTO " + base + " VALUES " + anchoredRow(2, 1, "acct-1") + ", " + anchoredRow(2, 2, "acct-2") + ", "
                        + anchoredRow(3, 1, "acct-1") + ", " + anchoredRow(3, 2, "acct-2") + ", "
                        + anchoredRow(4, 1, "acct-1") + ", " + anchoredRow(4, 2, "acct-2"));
                drainWalQueue();
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS "
                        + "SELECT created_at, account_id, sum(amount) OVER w AS cumulative_sum, count(account_id) OVER w AS cumulative_count "
                        + "FROM " + base + " WINDOW w AS (PARTITION BY account_id ORDER BY created_at ANCHOR DAILY '00:00')");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveRefreshToQuiescence(job);
                    // Head rows, so the three seeded days are closed segments below the fifth.
                    execute("INSERT INTO " + base + " VALUES " + anchoredRow(5, 1, "acct-1") + ", " + anchoredRow(5, 2, "acct-2"));
                    drainWalQueue();
                    driveRefreshToQuiescence(job);
                    capture.start();
                    fault.arm();
                    // Rows in the second day and at the head: the repair walks the commit's WAL segment to
                    // place them, and the walk cannot open its event file.
                    execute("INSERT INTO " + base + " VALUES " + anchoredRow(2, 3, "acct-1") + ", " + anchoredRow(5, 3, "acct-2"));
                    drainWalQueue();
                    driveRefreshToQuiescence(job);
                    capture.stop();
                    capture.assertLogged("live view O3 change set could not be decomposed into anchor segments [baseTable="
                            + ANCHORED_BASE + ", fromSeqTxn=");
                    Assert.assertEquals("the walk fails to open the event file once", 1, fault.getFailedOpens());
                    Assert.assertEquals(
                            "the declined decomposition leaves the change set to the union range",
                            0,
                            job.getStatsForTest().get(SEGMENT_REPAIR_COUNT)
                    );
                }
                assertNoRefreshFaults("lv");
                assertQuery("SELECT * FROM lv")
                        .noLeakCheck()
                        .timestamp("created_at")
                        .expectSize()
                        .returns("""
                                created_at\taccount_id\tcumulative_sum\tcumulative_count
                                2026-01-02T01:00:00.000000Z\tacct-1\t1.0\t1
                                2026-01-02T02:00:00.000000Z\tacct-2\t1.0\t1
                                2026-01-02T03:00:00.000000Z\tacct-1\t2.0\t2
                                2026-01-03T01:00:00.000000Z\tacct-1\t1.0\t1
                                2026-01-03T02:00:00.000000Z\tacct-2\t1.0\t1
                                2026-01-04T01:00:00.000000Z\tacct-1\t1.0\t1
                                2026-01-04T02:00:00.000000Z\tacct-2\t1.0\t1
                                2026-01-05T01:00:00.000000Z\tacct-1\t1.0\t1
                                2026-01-05T02:00:00.000000Z\tacct-2\t1.0\t1
                                2026-01-05T03:00:00.000000Z\tacct-2\t2.0\t2
                                """);
            });
        } finally {
            capture.stop();
        }
    }

    // One row of account at hour on 2026-01-day, amount 1.0, as an INSERT tuple. With a daily anchor
    // the day is also the row's segment.
    private static String anchoredRow(int day, int hour, String account) {
        return "('2026-01-" + String.format("%02d", day) + "T" + String.format("%02d", hour) + ":00:00.000000Z', '" + account + "', 1.0)";
    }

    /**
     * Fails, once, the open of a base WAL segment's event file that the O3 change-set walk makes:
     * the open made while {@code classifyChangeSetSegments} is on the stack. Every other open goes
     * ahead, the drain's of the same file included. The failed open reports a missing file.
     */
    private static final class ChangeSetWalkOpenFault extends TestFilesFacadeImpl {
        private final AtomicInteger failedOpens = new AtomicInteger();
        private final AtomicBoolean isArmed = new AtomicBoolean();
        private final AtomicBoolean isMissingFileErrnoPending = new AtomicBoolean();

        @Override
        public int errno() {
            return isMissingFileErrnoPending.compareAndSet(true, false) ? CairoException.ERRNO_FILE_DOES_NOT_EXIST : super.errno();
        }

        @Override
        public long openRO(LPSZ name) {
            return isFailing(name) ? -1 : super.openRO(name);
        }

        @Override
        public long openRONoCache(LPSZ name) {
            return isFailing(name) ? -1 : super.openRONoCache(name);
        }

        void arm() {
            isArmed.set(true);
        }

        int getFailedOpens() {
            return failedOpens.get();
        }

        private static boolean isChangeSetWalk() {
            return StackWalker.getInstance().walk(frames -> frames.anyMatch(
                    frame -> LiveViewRefreshJob.class.getName().equals(frame.getClassName())
                            && "classifyChangeSetSegments".equals(frame.getMethodName())
            ));
        }

        private boolean isFailing(LPSZ name) {
            if (isArmed.get()
                    && Utf8s.endsWithAscii(name, Files.SEPARATOR + WalUtils.EVENT_FILE_NAME)
                    && isChangeSetWalk()
                    && isArmed.compareAndSet(true, false)) {
                failedOpens.incrementAndGet();
                isMissingFileErrnoPending.set(true);
                return true;
            }
            return false;
        }
    }
}
