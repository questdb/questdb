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
import io.questdb.cairo.RecoveryCoordinator;
import io.questdb.cairo.TableToken;
import org.junit.Assert;
import org.junit.Test;

/**
 * Exhaustive durability-op power-loss sweep for WAL {@code RENAME TABLE}, verifying that the
 * single-header-advance swap in {@code GrowOnlyTableNameRegistryStore.writeSwapEntries} and
 * {@code TableNameRegistryRW.renameToNew} never leaves both names visible, neither name visible,
 * a corrupted {@code tables.d}, a suspended table, or a resurrected dropped table.
 */
public class RenameTableCrashTest extends AbstractCrashConsistencyTest {

    @Test
    public void testWalRenameTablePowerLossSweepAdaptive() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        runRenameSweep();
    }

    @Test
    public void testWalRenameTablePowerLossSweepSync() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        runRenameSweep();
    }

    private void crashAndReloadRegistry(String oldName, String newName) {
        crashFf.powerLoss();
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        engine.releaseCrashOrphanedWalWriters();
        engine.releaseAllWalWriters();
        engine.releaseInactiveTableSequencers();
        engine.releaseAllWriters();
        // Release the tables.d mapping before rollback so reloadTableNames() reads the rolled-back file.
        engine.closeNameRegistry();
        crashFf.crash(engine.getConfiguration().getDbRoot());
        Assert.assertTrue("tables.d must reload cleanly without falling back to directory scan", engine.reloadTableNames());
        for (String name : new String[]{oldName, newName}) {
            final TableToken tt = engine.getTableTokenIfExists(name);
            if (tt != null) {
                if (engine.getTableSequencerAPI().isSuspended(tt)) {
                    engine.getTableSequencerAPI().getTxnTracker(tt).setUnsuspended();
                }
                engine.getTxnScoreboardPool().remove(tt);
                engine.getTableSequencerAPI().resetForReboot(tt);
                engine.notifyWalTxnRepublisher(tt);
            }
        }
        new RecoveryCoordinator(engine).recover();
        drainWalQueue();
    }

    private void runRenameSweep() throws Exception {
        final CrashFaultFilesFacade ff = new CrashFaultFilesFacade();
        ff.modelSharedJournal = false;
        runWithCrashFacade(ff, () -> {
            // Re-open tables.d through crashFf so every tables.d msync is recorded and rolled back on crash.
            engine.closeNameRegistry();
            Assert.assertTrue(engine.reloadTableNames());

            // Seed a dropped WAL table to detect any accidental tables.d wipe/fallback to directory scan.
            execute("CREATE TABLE dropped_sentinel (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO dropped_sentinel VALUES ('2024-01-01T00:00:00.000000Z', 99)");
            drainWalQueue();
            execute("DROP TABLE dropped_sentinel");
            drainWalQueue();

            int op = 1;
            for (; ; op++) {
                final String oldName = "ren_old_" + op;
                final String newName = "ren_new_" + op;
                execute("CREATE TABLE " + oldName + " (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO " + oldName + " VALUES ('2024-01-01T00:00:00.000000Z', 1), ('2024-01-01T01:00:00.000000Z', 2)");
                drainWalQueue();
                engine.releaseAllReaders();
                engine.releaseAllWriters();
                engine.releaseAllWalWriters();
                markDurableBaseline();

                final int opsBefore = crashFf.durabilityOpCount();
                crashFf.armCrashAt(opsBefore + op);
                try {
                    execute("RENAME TABLE " + oldName + " TO " + newName);
                    drainWalQueue();
                } catch (CrashSimulationError ignore) {
                    // Simulated power loss at durability op `op`.
                }
                final boolean isDone = crashFf.isCrashArmed();
                crashFf.armCrashAt(0);
                final String where = isDone
                        ? "power loss after RENAME TABLE (op=" + op + ")"
                        : "power loss at op=" + op + " (" + crashFf.durabilityOpLog().get(opsBefore + op - 1) + ")";

                crashAndReloadRegistry(oldName, newName);

                // Dropped sentinel must never resurrect.
                Assert.assertNull(where + ": dropped_sentinel resurrected", engine.getTableTokenIfExists("dropped_sentinel"));

                final TableToken oldToken = engine.getTableTokenIfExists(oldName);
                final TableToken newToken = engine.getTableTokenIfExists(newName);
                Assert.assertTrue(
                        where + ": expected exactly one of " + oldName + " or " + newName
                                + " [old=" + oldToken + ", new=" + newToken + ']',
                        (oldToken != null) ^ (newToken != null)
                );
                if (isDone) {
                    Assert.assertNotNull(where + ": completed RENAME TABLE must persist new name", newToken);
                    Assert.assertNull(where + ": completed RENAME TABLE must drop old name", oldToken);
                }

                final TableToken activeToken = newToken != null ? newToken : oldToken;
                final String activeName = activeToken.getTableName();
                Assert.assertFalse(
                        where + ": table must not be suspended after recovery",
                        engine.getTableSequencerAPI().isSuspended(activeToken)
                );

                // All baseline rows must be intact regardless of which name survived the crash.
                assertQuery("SELECT count(), sum(v) FROM " + activeName)
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("count\tsum\n2\t3\n");

                // When tables.d and sequencer agree on the rename state (either both pre-rename
                // with lastTxn == 1, or both post-rename with newToken present), new writes must
                // also succeed cleanly. (In the single-op window after seq/_txnlog+_meta syncs
                // txn 2 and before tables.d msyncs, tables.d itself stays consistent at oldName
                // and reads succeed, while sequencer already carries newName.)
                if (newToken != null || engine.getTableSequencerAPI().lastTxn(activeToken) < 2L) {
                    execute("INSERT INTO " + activeName + " VALUES ('2024-01-01T02:00:00.000000Z', 3)");
                    drainWalQueue();
                    assertQuery("SELECT count(), sum(v) FROM " + activeName)
                            .noLeakCheck()
                            .expectSize()
                            .noRandomAccess()
                            .returns("count\tsum\n3\t6\n");
                }

                // Clean up this iteration's table so later sweeps stay small and fast.
                execute("DROP TABLE " + activeName);
                drainWalQueue();

                if (isDone) {
                    break;
                }
            }
            Assert.assertTrue("expected RENAME TABLE sweep to cover >2 durability ops, got " + op, op > 2);
        });
    }
}
