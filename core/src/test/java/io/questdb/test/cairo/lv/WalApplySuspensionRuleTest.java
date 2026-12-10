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

import io.questdb.cairo.TableToken;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.wal.DefaultWalListener;
import io.questdb.cairo.wal.WalListener;
import io.questdb.std.FilesFacade;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.std.TestFilesFacadeImpl;
import org.junit.Assert;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;
import org.junit.runner.Description;
import org.junit.runners.model.Statement;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * {@link WalApplySuspensionRule}: what it reports and what it passes. Each case runs a statement under
 * a rule of its own.
 */
public class WalApplySuspensionRuleTest extends AbstractLiveViewTest {

    @Test
    public void testFailsATestThatReplacesTheWalListener() throws Throwable {
        // A listener the test installs displaces the rule's, which then sees no suspension: the rule
        // fails the test, and still puts back the listener it found.
        final WalListener before = engine.getWalListener();
        final AssertionError error = assertRuleThrows(
                new WalApplySuspensionRule(() -> engine),
                () -> engine.setWalListener(DefaultWalListener.INSTANCE)
        );
        Assert.assertEquals(WalApplySuspensionRule.LOST_LISTENER_MESSAGE, error.getMessage());
        Assert.assertEquals(0, error.getSuppressed().length);
        Assert.assertSame(before, engine.getWalListener());
    }

    @Test
    public void testFailsATestThatReplacesTheWalListenerAheadOfItsFailure() throws Throwable {
        final AssertionError symptom = new AssertionError("symptom");
        final AssertionError error = assertRuleThrows(new WalApplySuspensionRule(() -> engine), () -> {
            engine.setWalListener(DefaultWalListener.INSTANCE);
            throw symptom;
        });
        Assert.assertEquals(WalApplySuspensionRule.LOST_LISTENER_MESSAGE, error.getMessage());
        assertSuppressedOnly(symptom, error);
    }

    @Test
    public void testHandsEveryCallOnToTheListenerItReplaced() throws Throwable {
        // The rule's listener stands in for the one it found for the duration of the test only, and
        // that listener keeps hearing about the tables the test creates, writes to and drops.
        final WalListener before = engine.getWalListener();
        final StringBuilder calls = new StringBuilder();
        final WalListener counting = new DefaultWalListener() {
            @Override
            public void dataTxnCommitted(TableToken tableToken, long txn, long timestamp, int walId, int segmentId, int segmentTxn) {
                calls.append("dataTxnCommitted ").append(tableToken.getTableName()).append(' ').append(txn).append('\n');
            }

            @Override
            public void tableCreated(TableToken tableToken, long timestamp, int partitionBy, int timestampType) {
                calls.append("tableCreated ").append(tableToken.getTableName()).append('\n');
            }

            @Override
            public void tableDropped(TableToken tableToken, long txn, long timestamp) {
                calls.append("tableDropped ").append(tableToken.getTableName()).append('\n');
            }
        };
        engine.setWalListener(counting);
        try {
            final WalApplySuspensionRule rule = new WalApplySuspensionRule(() -> engine);
            Assert.assertFalse(WalApplySuspensionRule.isInstalledOn(engine));
            rule.apply(statementOf(() -> assertMemoryLeak(() -> {
                Assert.assertTrue(WalApplySuspensionRule.isInstalledOn(engine));
                execute("CREATE TABLE t (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO t VALUES ('2026-04-01T00:00:00.000000Z', 1)");
                drainWalQueue();
                execute("DROP TABLE t");
                drainWalQueue();
            })), Description.EMPTY).evaluate();
            Assert.assertSame(counting, engine.getWalListener());
            Assert.assertEquals(
                    """
                            tableCreated t
                            dataTxnCommitted t 1
                            tableDropped t
                            """,
                    calls.toString()
            );
        } finally {
            engine.setWalListener(before);
        }
    }

    @Test
    public void testPassesACleanTest() throws Throwable {
        final WalListener before = engine.getWalListener();
        new WalApplySuspensionRule(() -> engine).apply(statementOf(() -> assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES ('2026-04-01T00:00:00.000000Z', 1), ('2026-04-02T00:00:00.000000Z', 2)");
            drainWalQueue();
            assertQuery("SELECT count() FROM base").noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");
        })), Description.EMPTY).evaluate();
        Assert.assertSame(before, engine.getWalListener());
    }

    @Test
    public void testPassesOperatorSuspensions() throws Throwable {
        // An operator's SUSPEND WAL, of a table or of a live view, is no apply failure, nor is a DROP
        // of the suspended table or view, or a drive after it.
        new WalApplySuspensionRule(() -> engine).apply(statementOf(() -> assertMemoryLeak(() -> {
            setCurrentMicros(0);
            execute("CREATE TABLE t (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t VALUES ('2026-04-01T00:00:00.000000Z', 1)");
            drainWalQueue();
            execute("CREATE TABLE base (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            createCountingView();
            final TableToken tToken = engine.verifyTableName("t");
            final TableToken lvToken = engine.verifyTableName("lv");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base VALUES ('2026-04-01T00:00:00.000000Z', 1)");
                drainWalQueue();
                driveRefreshToQuiescence(job);

                execute("ALTER TABLE t SUSPEND WAL");
                Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(tToken));
                execute("DROP TABLE t");
                drainWalQueue();
                driveRefreshToQuiescence(job);

                execute("ALTER LIVE VIEW lv SUSPEND WAL WITH 'DISK FULL', 'manual halt'");
                Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(lvToken));
                execute("INSERT INTO base VALUES ('2026-04-01T01:00:00.000000Z', 2)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                execute("DROP LIVE VIEW lv");
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }
        })), Description.EMPTY).evaluate();
    }

    @Test
    public void testReportsABaseSuspensionAResumeHealed() throws Throwable {
        final String[] baseDir = new String[1];
        final AtomicBoolean isFaultArmed = new AtomicBoolean();
        final AssertionError error = assertRuleThrows(new WalApplySuspensionRule(() -> engine), () -> assertMemoryLeak(dayTwoColumnOpenFault(baseDir, isFaultArmed), () -> {
            suspendBaseOnItsDayTwoApply(baseDir, isFaultArmed);
            resumeBaseAndAssertItCaughtUp();
        }));
        assertReportsDayTwoSuspension(error, baseDir[0]);
        Assert.assertEquals(0, error.getSuppressed().length);
    }

    @Test
    public void testReportsALiveViewSuspensionTheSameDriveHealed() throws Throwable {
        // A live view's table heals on its next inline apply, and here that apply comes in the same
        // drive: a late row's repair lands the block whose forward flush failed. No poll of the
        // suspended flag after the drive sees the suspension; the rule's listener heard it.
        final String[] lvDir = new String[1];
        final AtomicBoolean isFaultArmed = new AtomicBoolean();
        final AssertionError error = assertRuleThrows(new WalApplySuspensionRule(() -> engine), () -> assertMemoryLeak(dayTwoColumnOpenFault(lvDir, isFaultArmed), () -> {
            setCurrentMicros(0);
            execute("CREATE TABLE base (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            createCountingView();
            final TableToken lvToken = engine.verifyTableName("lv");
            lvDir[0] = lvToken.getDirName();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base VALUES ('2026-04-01T00:00:00.000000Z', 1), ('2026-04-01T02:00:00.000000Z', 3)");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                setCurrentMicros(2_000_000L);
                execute("INSERT INTO base VALUES ('2026-04-02T00:00:00.000000Z', 2)");
                execute("INSERT INTO base VALUES ('2026-04-01T01:00:00.000000Z', 4)");
                drainWalQueue();
                isFaultArmed.set(true);
                driveRefreshToQuiescence(job);
                Assert.assertFalse("the fault must have fired", isFaultArmed.get());
                Assert.assertFalse("the drive's repair lands the block the failed flush left", engine.getTableSequencerAPI().isSuspended(lvToken));
            }
            drainWalQueue();
            assertQuery("SELECT ts, x, rn FROM lv ORDER BY ts").noLeakCheck().timestamp("ts").expectSize()
                    .returns("""
                            ts\tx\trn
                            2026-04-01T00:00:00.000000Z\t1\t1
                            2026-04-01T01:00:00.000000Z\t4\t2
                            2026-04-01T02:00:00.000000Z\t3\t3
                            2026-04-02T00:00:00.000000Z\t2\t4
                            """);
        }));
        assertReportsDayTwoSuspension(error, lvDir[0]);
        Assert.assertEquals(0, error.getSuppressed().length);
    }

    @Test
    public void testReportsASuspensionAheadOfTheTestFailure() throws Throwable {
        // The suspension is what made the test fail: the rule reports it, with the failure
        // suppressed under it.
        final String[] baseDir = new String[1];
        final AtomicBoolean isFaultArmed = new AtomicBoolean();
        final AssertionError symptom = new AssertionError("symptom");
        final AssertionError error = assertRuleThrows(new WalApplySuspensionRule(() -> engine), () -> assertMemoryLeak(dayTwoColumnOpenFault(baseDir, isFaultArmed), () -> {
            suspendBaseOnItsDayTwoApply(baseDir, isFaultArmed);
            resumeBaseAndAssertItCaughtUp();
            throw symptom;
        }));
        assertReportsDayTwoSuspension(error, baseDir[0]);
        assertSuppressedOnly(symptom, error);
    }

    @Test
    public void testReportsASuspensionOfATableTheTestDropped() throws Throwable {
        final String[] baseDir = new String[1];
        final AtomicBoolean isFaultArmed = new AtomicBoolean();
        final AssertionError error = assertRuleThrows(new WalApplySuspensionRule(() -> engine), () -> assertMemoryLeak(dayTwoColumnOpenFault(baseDir, isFaultArmed), () -> {
            suspendBaseOnItsDayTwoApply(baseDir, isFaultArmed);
            execute("DROP TABLE base");
            drainWalQueue();
        }));
        assertReportsDayTwoSuspension(error, baseDir[0]);
        Assert.assertEquals(0, error.getSuppressed().length);
    }

    @Test
    public void testRethrowsTheTestFailureWithoutASuspension() throws Throwable {
        final AssertionError symptom = new AssertionError("symptom");
        final AssertionError error = assertRuleThrows(new WalApplySuspensionRule(() -> engine), () -> assertMemoryLeak(() -> {
            throw symptom;
        }));
        Assert.assertSame(symptom, error);
        Assert.assertEquals(0, error.getSuppressed().length);
    }

    // What the rule reports for a table whose day-two apply failed on dayTwoColumnOpenFault: the
    // writer fails the apply with "bulk update failed and will be rolled back", errno 0, which
    // ApplyWal2TableJob suspends the table with under no error tag.
    private static void assertReportsDayTwoSuspension(AssertionError error, String tableDir) {
        Assert.assertEquals(
                WalApplySuspensionRule.SUSPENSION_MESSAGE
                        + "[table=" + tableDir + ", errorTag=NONE, error=bulk update failed and will be rolled back]",
                error.getMessage()
        );
    }

    private static AssertionError assertRuleThrows(WalApplySuspensionRule rule, ThrowingRunnable test) {
        return Assert.assertThrows(AssertionError.class, () -> rule.apply(statementOf(test), Description.EMPTY).evaluate());
    }

    private static void assertSuppressedOnly(AssertionError suppressed, AssertionError error) {
        Assert.assertEquals(1, error.getSuppressed().length);
        Assert.assertSame(suppressed, error.getSuppressed()[0]);
    }

    private static void createCountingView() throws Exception {
        execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS SELECT ts, x, "
                + "count(*) OVER (PARTITION BY 0 ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base WHERE x > 0");
    }

    // LiveViewTest.testSuspendedLiveViewCanBeResumed's fault: the open of x.d in the table's
    // 2026-04-02 partition fails once. The writer opens it on an O3 open-column task, which logs the
    // error and fails the apply with "bulk update failed and will be rolled back", errno 0.
    private static FilesFacade dayTwoColumnOpenFault(String[] tableDir, AtomicBoolean isArmed) {
        return new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (isArmed.get()
                        && tableDir[0] != null
                        && Utf8s.endsWithAscii(name, "x.d")
                        && Utf8s.containsAscii(name, tableDir[0])
                        && Utf8s.containsAscii(name, "2026-04-02")
                        && isArmed.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
    }

    private static Statement statementOf(ThrowingRunnable test) {
        return new Statement() {
            @Override
            public void evaluate() throws Throwable {
                test.run();
            }
        };
    }

    // Creates base, applies its first commit and fails the apply of its second, on day two:
    // ApplyWal2TableJob suspends base at seqTxn 2.
    private static void suspendBaseOnItsDayTwoApply(String[] baseDir, AtomicBoolean isFaultArmed) throws Exception {
        execute("CREATE TABLE base (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
        final TableToken baseToken = engine.verifyTableName("base");
        baseDir[0] = baseToken.getDirName();
        execute("INSERT INTO base VALUES ('2026-04-01T00:00:00.000000Z', 1)");
        drainWalQueue();
        isFaultArmed.set(true);
        execute("INSERT INTO base VALUES ('2026-04-02T00:00:00.000000Z', 2)");
        drainWalQueue();
        Assert.assertFalse("the fault must have fired", isFaultArmed.get());
        Assert.assertTrue("the failed apply suspends base", engine.getTableSequencerAPI().isSuspended(baseToken));
    }

    private void resumeBaseAndAssertItCaughtUp() throws Exception {
        execute("ALTER TABLE base RESUME WAL");
        drainWalQueue();
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("base")));
        assertQuery("SELECT count() FROM base").noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");
    }
}
