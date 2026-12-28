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
    public void testBypassWaitingCommandsForwardsFlagWithoutBlockingCarrier() throws Throwable {
        final Writer writer = new Writer(1, Fail.BUSY_ONCE);
        batch.addPrepared(writer, new TableToken("t1", "t1~1", null, 1, true, false, false), "t1");
        final SuspensionScope.CarrierScope scope = SuspensionScope.scope();
        final SuspensionScope.Mode previous = SuspensionScope.enter(SuspensionScope.Mode.FIBER);
        try {
            batch.execute(engine, false, null, true, callback);
        } finally {
            SuspensionScope.restoreMode(scope, previous);
        }
        Assert.assertTrue(writer.sawAcquireBypass);
        Assert.assertTrue(writer.sawWaitBypass);
        Assert.assertTrue("mixed commit must not switch carrier to blocking mode", writer.fiberModeDuringWait);
        Assert.assertEquals("acquire1;wait1;acquire1;stage1;wal;accept1;finish1;", log.toString());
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
        private boolean fiberModeDuringWait;
        private boolean isBusy;
        private boolean sawAcquireBypass;
        private boolean sawWaitBypass;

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
            awaitStagedPublicationRetry(deadlineNanos, false);
        }

        @Override
        public void awaitStagedPublicationRetry(long deadlineNanos, boolean bypassWaitingCommands) {
            sawWaitBypass = bypassWaitingCommands;
            fiberModeDuringWait = SuspensionScope.isFiberMode();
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
            return tryAcquireStagedPublication(false);
        }

        @Override
        public boolean tryAcquireStagedPublication(boolean bypassWaitingCommands) {
            sawAcquireBypass = bypassWaitingCommands;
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
