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

package io.questdb.test.cairo;

import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.StagedTableWriter;
import io.questdb.cairo.StagedTableWriterBatch;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

/**
 * Scripted staged writers record every step of the protocol, so its order needs no timing and no Delta tables.
 */
public class StagedTableWriterBatchTest extends AbstractCairoTest {
    private final StagedTableWriterBatch<String> batch = new StagedTableWriterBatch<>();
    private final ObjList<String> dropped = new ObjList<>();
    private final StringBuilder log = new StringBuilder();
    private final StagedTableWriterBatch.CommitCallback<String> callback = new StagedTableWriterBatch.CommitCallback<>() {
        @Override
        public void commitNonStagedUnderFence() {
            log.append("wal;");
        }

        @Override
        public void onAllStagedDropped() {
            log.append("allDropped;");
        }
    };

    @Test
    public void testAcquiresAndAcceptsInTableIdOrderAfterNonStagedWriters() throws Throwable {
        add(3, Fail.NONE);
        add(1, Fail.NONE);
        add(2, Fail.NONE);
        batch.execute(engine, true, dropped, false, callback);
        Assert.assertEquals("acquire1;acquire2;acquire3;stage1;stage2;stage3;wal;accept1;accept2;accept3;finish3;finish2;finish1;", log.toString());
        Assert.assertEquals("[]", dropped.toString());
    }

    @Test
    public void testBusyTableReleasesTheOthersWhileItWaits() throws Throwable {
        add(3, Fail.NONE);
        add(2, Fail.BUSY_ONCE);
        add(1, Fail.NONE);
        batch.execute(engine, true, dropped, false, callback);
        Assert.assertEquals("acquire1;acquire2;release1;wait2;acquire1;acquire2;acquire3;stage1;stage2;stage3;wal;accept1;accept2;accept3;finish3;finish2;finish1;", log.toString());
        Assert.assertEquals("[]", dropped.toString());
    }

    @Test
    public void testChainThrowablePromotesErrorAndPreventsCycles() {
        Assert.assertNull(StagedTableWriterBatch.chainThrowable(null, null));

        final CairoException c1 = CairoException.nonCritical().put("c1");
        Assert.assertSame(c1, StagedTableWriterBatch.chainThrowable(null, c1));
        Assert.assertSame(c1, StagedTableWriterBatch.chainThrowable(c1, null));
        Assert.assertSame(c1, StagedTableWriterBatch.chainThrowable(c1, c1));

        // Secondary Error must be promoted over non-Error primary.
        final OutOfMemoryError oom1 = new OutOfMemoryError("oom1");
        final Throwable promoted = StagedTableWriterBatch.chainThrowable(c1, oom1);
        Assert.assertSame(oom1, promoted);
        Assert.assertEquals(1, promoted.getSuppressed().length);
        Assert.assertSame(c1, promoted.getSuppressed()[0]);
        assertNoThrowableCycle(promoted);

        // Primary Error wins over non-Error secondary.
        final OutOfMemoryError oom2 = new OutOfMemoryError("oom2");
        final CairoException c2 = CairoException.nonCritical().put("c2");
        final Throwable keptError = StagedTableWriterBatch.chainThrowable(oom2, c2);
        Assert.assertSame(oom2, keptError);
        Assert.assertEquals(1, keptError.getSuppressed().length);
        Assert.assertSame(c2, keptError.getSuppressed()[0]);
        assertNoThrowableCycle(keptError);

        // E(cause = S1): chaining (S1, E) must promote E without creating S1 -> suppressed E -> cause S1 cycle or duplicate suppressed.
        final CairoException rawSync = CairoException.dataSyncFailureCarry(5, "fsync").put("raw sync");
        final CairoError fatal = new CairoError(rawSync);
        final Throwable chainedCause = StagedTableWriterBatch.chainThrowable(rawSync, fatal);
        Assert.assertSame(fatal, chainedCause);
        Assert.assertSame(rawSync, chainedCause.getCause());
        Assert.assertEquals(0, chainedCause.getSuppressed().length);
        Assert.assertEquals(0, rawSync.getSuppressed().length);
        assertNoThrowableCycle(chainedCause);

        // Pre-suppressed OOM(suppressed = [primary]): chaining (primary, OOM) must not duplicate or cycle.
        final CairoException primary = CairoException.nonCritical().put("primary");
        final OutOfMemoryError preSuppressedOom = new OutOfMemoryError("pre-suppressed oom");
        preSuppressedOom.addSuppressed(primary);
        final Throwable chainedPreSuppressed = StagedTableWriterBatch.chainThrowable(primary, preSuppressedOom);
        Assert.assertSame(preSuppressedOom, chainedPreSuppressed);
        Assert.assertEquals(1, chainedPreSuppressed.getSuppressed().length);
        Assert.assertSame(primary, chainedPreSuppressed.getSuppressed()[0]);
        assertNoThrowableCycle(chainedPreSuppressed);

        // Equal-severity Error where secondary already carries primary as suppressed must return secondary without cycling.
        final OutOfMemoryError primaryOom = new OutOfMemoryError("primary oom");
        final CairoError fatalWithOom = new CairoError(CairoException.dataSyncFailureCarry(5, "fsync").put("sync2"));
        fatalWithOom.addSuppressed(primaryOom);
        final Throwable chainedErrorContainment = StagedTableWriterBatch.chainThrowable(primaryOom, fatalWithOom);
        Assert.assertSame(fatalWithOom, chainedErrorContainment);
        Assert.assertEquals(1, chainedErrorContainment.getSuppressed().length);
        Assert.assertSame(primaryOom, chainedErrorContainment.getSuppressed()[0]);
        assertNoThrowableCycle(chainedErrorContainment);

        // Non-Error wrapping primary Error must never demote Error or form a cycle.
        final OutOfMemoryError rootOom = new OutOfMemoryError("root oom");
        final RuntimeException wrappedOom = new RuntimeException(rootOom);
        final Throwable nonDemoted = StagedTableWriterBatch.chainThrowable(rootOom, wrappedOom);
        Assert.assertSame(rootOom, nonDemoted);
        Assert.assertEquals(0, nonDemoted.getSuppressed().length);
        assertNoThrowableCycle(nonDemoted);

        // Transitive reachability via cause + suppressed must not duplicate or cycle.
        final CairoException leaf = CairoException.nonCritical().put("leaf");
        final RuntimeException mid = new RuntimeException("mid");
        mid.addSuppressed(leaf);
        final CairoError top = new CairoError(mid);
        final Throwable chainedTransitive = StagedTableWriterBatch.chainThrowable(leaf, top);
        Assert.assertSame(top, chainedTransitive);
        Assert.assertEquals(0, top.getSuppressed().length);
        assertNoThrowableCycle(chainedTransitive);
    }

    @Test
    public void testDropAbortsTheBatchUnlessIgnored() {
        add(1, Fail.NONE);
        add(2, Fail.STAGE);
        final CairoException ex = Assert.assertThrows(CairoException.class, () -> batch.execute(engine, false, null, false, callback));
        Assert.assertTrue(ex.isTableDropped());
        Assert.assertEquals("acquire1;acquire2;stage1;stage2;finish2(failed);finish1(failed);", log.toString());
    }

    @Test
    public void testDroppedWhileAccepting() throws Throwable {
        assertOnlyTheDroppedTableIsSkipped(Fail.ACCEPT, "acquire1;acquire2;acquire3;stage1;stage2;stage3;wal;accept1;accept2;accept3;finish3;finish2;finish1;");
    }

    @Test
    public void testDroppedWhileAcquiring() throws Throwable {
        assertOnlyTheDroppedTableIsSkipped(Fail.ACQUIRE, "acquire1;acquire2;release1;finish2(failed);acquire1;acquire3;stage1;stage3;wal;accept1;accept3;finish3;finish1;");
    }

    @Test
    public void testDroppedWhileStaging() throws Throwable {
        assertOnlyTheDroppedTableIsSkipped(Fail.STAGE, "acquire1;acquire2;acquire3;stage1;stage2;finish2(failed);stage3;wal;accept1;accept3;finish3;finish1;");
    }

    @Test
    public void testDroppedWhileWaiting() throws Throwable {
        assertOnlyTheDroppedTableIsSkipped(Fail.WAIT, "acquire1;acquire2;release1;wait2;finish2(failed);acquire1;acquire3;stage1;stage3;wal;accept1;accept3;finish3;finish1;");
    }

    @Test
    public void testEveryStagedTableDropped() throws Throwable {
        add(2, Fail.ACQUIRE);
        add(1, Fail.ACQUIRE);
        batch.execute(engine, true, dropped, false, callback);
        Assert.assertEquals("acquire1;finish1(failed);acquire2;finish2(failed);allDropped;", log.toString());
        Assert.assertEquals("[t1,t2]", dropped.toString());
    }

    @Test
    public void testExecuteAndAbortPreparedPromoteErrorCleanupAndPreventCycles() {
        // 1. execute() with raw non-Error failure and finishStagedCommit throwing CairoError(cause = failure).
        final CairoException rawSync1 = CairoException.dataSyncFailureCarry(5, "fsync").put("raw sync exec");
        final TableToken tok1 = new TableToken("t1", "t1~1", null, 1, true, false, false);
        batch.addPrepared(new Writer(1, Fail.NONE) {
            @Override
            public void finishStagedCommit(@Nullable Throwable failure) {
                super.finishStagedCommit(failure);
                throw new CairoError(failure);
            }
        }, tok1, "t1");
        final Throwable execSyncThrown = Assert.assertThrows(Throwable.class, () -> batch.execute(engine, false, null, false, () -> {
            throw rawSync1;
        }));
        Assert.assertTrue("expected CairoError to win over raw CairoException: " + execSyncThrown, execSyncThrown instanceof CairoError);
        Assert.assertSame(rawSync1, execSyncThrown.getCause());
        Assert.assertEquals(0, execSyncThrown.getSuppressed().length);
        assertNoThrowableCycle(execSyncThrown);

        // 2. execute() with non-Error primary failure and finishStagedCommit throwing OOM(suppressed = [primary]).
        final CairoException primaryExec = CairoException.nonCritical().put("primary exec failure");
        final OutOfMemoryError cleanupOomExec = new OutOfMemoryError("cleanup oom exec");
        batch.addPrepared(new Writer(1, Fail.NONE) {
            @Override
            public void finishStagedCommit(@Nullable Throwable failure) {
                super.finishStagedCommit(failure);
                if (failure != null) {
                    cleanupOomExec.addSuppressed(failure);
                }
                throw cleanupOomExec;
            }
        }, tok1, "t1");
        final Throwable execOomThrown = Assert.assertThrows(Throwable.class, () -> batch.execute(engine, false, null, false, () -> {
            throw primaryExec;
        }));
        Assert.assertSame(cleanupOomExec, execOomThrown);
        Assert.assertEquals(1, execOomThrown.getSuppressed().length);
        Assert.assertSame(primaryExec, execOomThrown.getSuppressed()[0]);
        assertNoThrowableCycle(execOomThrown);

        // 3. abortPrepared(rawSync) where finishStagedCommit throws CairoError(cause = rawSync).
        final CairoException rawSync2 = CairoException.dataSyncFailureCarry(5, "fsync").put("raw sync abort");
        batch.addPrepared(new Writer(1, Fail.NONE) {
            @Override
            public void finishStagedCommit(@Nullable Throwable failure) {
                super.finishStagedCommit(failure);
                throw new CairoError(failure);
            }
        }, tok1, "t1");
        final Throwable abortSyncResult = batch.abortPrepared(rawSync2);
        Assert.assertTrue("expected CairoError from abortPrepared: " + abortSyncResult, abortSyncResult instanceof CairoError);
        Assert.assertSame(rawSync2, abortSyncResult.getCause());
        Assert.assertEquals(0, abortSyncResult.getSuppressed().length);
        assertNoThrowableCycle(abortSyncResult);

        // 4. abortPrepared(primary) where finishStagedCommit throws bare OutOfMemoryError.
        final CairoException primaryAbort = CairoException.nonCritical().put("primary abort failure");
        final OutOfMemoryError cleanupOomAbort = new OutOfMemoryError("cleanup oom abort");
        batch.addPrepared(new Writer(1, Fail.NONE) {
            @Override
            public void finishStagedCommit(@Nullable Throwable failure) {
                super.finishStagedCommit(failure);
                throw cleanupOomAbort;
            }
        }, tok1, "t1");
        final Throwable abortOomResult = batch.abortPrepared(primaryAbort);
        Assert.assertSame(cleanupOomAbort, abortOomResult);
        Assert.assertEquals(1, abortOomResult.getSuppressed().length);
        Assert.assertSame(primaryAbort, abortOomResult.getSuppressed()[0]);
        assertNoThrowableCycle(abortOomResult);
    }

    @Test
    public void testFailureAfterAcceptanceStillMarksBatchAccepted() {
        add(1, Fail.AFTER_ACCEPT);
        add(2, Fail.NONE);
        final boolean[] sawAcceptedAny = new boolean[1];
        final boolean[] sawFirstAccepted = new boolean[1];
        final CairoException ex = Assert.assertThrows(CairoException.class, () -> batch.execute(engine, true, dropped, false, new StagedTableWriterBatch.CommitCallback<>() {
            @Override
            public @Nullable Throwable afterFinish(StagedTableWriterBatch<String> completed, @Nullable Throwable primaryFailure) {
                sawAcceptedAny[0] = completed.hasAcceptedAny();
                sawFirstAccepted[0] = completed.isAccepted(0);
                return null;
            }

            @Override
            public void commitNonStagedUnderFence() {
                log.append("wal;");
            }
        }));
        Assert.assertTrue(ex.isCritical());
        Assert.assertTrue(sawAcceptedAny[0]);
        Assert.assertFalse("failing entry must stay non-accepted so finishAll passes primaryFailure", sawFirstAccepted[0]);
        Assert.assertEquals("acquire1;acquire2;stage1;stage2;wal;accept1;finish2(failed);finish1(failed);", log.toString());
    }

    @Test
    public void testTwoWritersOfOneTableAreRefused() {
        add(2, Fail.NONE);
        add(1, Fail.NONE);
        add(2, Fail.NONE);
        Assert.assertThrows(TableReferenceOutOfDateException.class, () -> batch.execute(engine, true, dropped, false, callback));
        Assert.assertEquals("finish2(failed);finish2(failed);finish1(failed);", log.toString());
    }

    private static void assertNoThrowableCycle(Throwable root) {
        final Set<Throwable> visiting = Collections.newSetFromMap(new IdentityHashMap<>());
        assertNoThrowableCycle0(root, visiting);
    }

    private static void assertNoThrowableCycle0(Throwable node, Set<Throwable> visiting) {
        Assert.assertTrue("detected circular Throwable cause/suppressed cycle at " + node, visiting.add(node));
        final Throwable cause = node.getCause();
        if (cause != null) {
            assertNoThrowableCycle0(cause, visiting);
        }
        for (Throwable sup : node.getSuppressed()) {
            assertNoThrowableCycle0(sup, visiting);
        }
        visiting.remove(node);
    }

    private void add(int tableId, Fail fail) {
        final String name = "t" + tableId;
        batch.addPrepared(new Writer(tableId, fail), new TableToken(name, name + "~" + tableId, null, tableId, true, false, false), name);
    }

    private void assertOnlyTheDroppedTableIsSkipped(Fail fail, String expectedLog) throws Throwable {
        add(3, Fail.NONE);
        add(2, fail);
        add(1, Fail.NONE);
        batch.execute(engine, true, dropped, false, callback);
        Assert.assertEquals(expectedLog, log.toString());
        Assert.assertEquals("[t2]", dropped.toString());
    }

    private enum Fail {
        ACCEPT, ACQUIRE, AFTER_ACCEPT, BUSY_ONCE, NONE, STAGE, WAIT
    }

    private class Writer implements StagedTableWriter {
        private final Fail fail;
        private final int id;
        private boolean accepted;
        private boolean isBusy;

        private Writer(int id, Fail fail) {
            this.id = id;
            this.fail = fail;
            this.isBusy = fail == Fail.BUSY_ONCE || fail == Fail.WAIT;
        }

        @Override
        public void acceptAndPublishStagedCommit() {
            if (fail == Fail.AFTER_ACCEPT) {
                Assert.assertTrue(SuspensionScope.hasAnyRoleSwitchLock());
                log.append("accept").append(id).append(';');
                accepted = true;
                throw CairoException.critical(0).put("injected post-accept failure");
            }
            step("accept", Fail.ACCEPT);
        }

        @Override
        public void awaitStagedPublicationRetry(long deadlineNanos) {
            step("wait", Fail.WAIT);
            isBusy = false;
        }

        @Override
        public void finishStagedCommit(@Nullable Throwable failure) {
            log.append("finish").append(id).append(failure != null ? "(failed);" : ";");
        }

        @Override
        public boolean hasAcceptedStagedCommit() {
            return accepted;
        }

        @Override
        public @Nullable TableToken prepareForStagedCommit() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void releaseAcquiredStagedPublication() {
            log.append("release").append(id).append(';');
        }

        @Override
        public void stagePreparedCommit() {
            step("stage", Fail.STAGE);
        }

        @Override
        public boolean tryAcquireStagedPublication() {
            step("acquire", Fail.ACQUIRE);
            return !isBusy;
        }

        private void step(String name, Fail at) {
            // Only the short accept step may hold up a role switch.
            Assert.assertEquals(name, at == Fail.ACCEPT, SuspensionScope.hasAnyRoleSwitchLock());
            log.append(name).append(id).append(';');
            if (fail == at) {
                throw CairoException.tableDropped(new TableToken("t" + id, "t" + id + "~" + id, null, id, true, false, false));
            }
        }
    }
}
