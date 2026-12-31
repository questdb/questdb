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

package io.questdb.test.cairo.wal;

import io.questdb.PropertyKey;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.DurableEpochManifest;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.frm.file.CompositeFrameCache;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.SyncAttributingFilesFacade;
import org.junit.Assert;
import org.junit.Test;

/**
 * The commit-pointer sync gate: {@code _txn} ({@code TxWriter.commit}), {@code _cv}
 * ({@code ColumnVersionWriter.doCommit}) and the index files ({@code BitmapIndexWriter.commit} /
 * {@code PostingIndexWriter.commit}) decide per-commit durability from {@link CommitMode#appliesColumnSync},
 * like the column data they describe. Under ADAPTIVE apply does not flush them; the durable epoch does.
 * {@link SyncAttributingFilesFacade} counts per-file barriers separately from filesystem-wide syncs.
 */
public class CommitPointerSyncGateTest extends AbstractCairoTest {

    @Test
    public void testAdaptiveCachedIndexIsLazyPerApplyButForcedByEpoch() throws Exception {
        assertAdaptiveIndexSync(true, new SyncAttributingFilesFacade());
    }

    @Test
    public void testAdaptiveCachedIndexRequiresMsyncWhenSyncfsFlushesOneFile() throws Exception {
        assertAdaptiveIndexSync(true, new SyncAttributingFilesFacade() {
            @Override
            public boolean isSyncfsFileSystemWide() {
                return false;
            }
        });
    }

    @Test
    public void testAdaptiveIndexIsLazyPerApplyButForcedByEpoch() throws Exception {
        assertAdaptiveIndexSync(false, new SyncAttributingFilesFacade());
    }

    /**
     * ADAPTIVE does not flush {@code _txn}/{@code _cv} on every apply, but the durable epoch forces both,
     * so the laziness never costs crash safety. Both halves are asserted on the same table in one run.
     */
    @Test
    public void testAdaptiveIsLazyPerApplyButForcedByEpoch() throws Exception {
        final SyncAttributingFilesFacade facade = new SyncAttributingFilesFacade();
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        // Big enough that no cadence/backlog epoch can fire inside the measurement window; the epoch under
        // test is triggered explicitly below.
        node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, "1h");
        node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_MAX_ROWS, 100_000_000);
        assertMemoryLeak(facade, () -> {
            execute("create table t (ts timestamp, v long) timestamp(ts) partition by day wal");
            final String dir = engine.verifyTableName("t").getDirName();

            // Warm-up: the first apply batch always epochs (lastEpochTs == 0). The two rows also establish a
            // max timestamp, and the ADD COLUMN sets up the apply-path shape that dirties _cv (see below).
            execute("insert into t values ('2024-01-01T00:00:00.000000Z', 1)");
            execute("insert into t values ('2024-01-01T00:00:10.000000Z', 2)");
            execute("alter table t add column extra long");
            drainWalQueue();

            // Steady-state apply: no epoch is due, so nothing may be flushed. The row lands out of order
            // into a partition that carries a column top: ColumnVersionWriter.commit() returns early unless
            // it has changes, and only an O3 rewrite of a partition with a column top changes _cv. With any
            // other shape the _cv assertion reads 0 under every commit mode and proves nothing.
            facade.clearCounters();
            execute("insert into t values ('2024-01-01T00:00:05.000000Z', 3, 4)");
            drainWalQueue();

            Assert.assertEquals(
                    "ADAPTIVE must not flush _txn on the apply path (lazy apply; the epoch is the anchor)",
                    0, facade.barrierCount(dir + "/_txn"));
            Assert.assertEquals(
                    "ADAPTIVE must not flush _cv on the apply path",
                    0, facade.barrierCount(dir + "/_cv"));

            // The durable epoch forces both, regardless of mode.
            facade.clearCounters();
            try (TableWriter w = getWriter(engine.verifyTableName("t"))) {
                w.advanceDurableEpoch(System.currentTimeMillis());
            }
            Assert.assertTrue(
                    "the durable epoch MUST force _txn durable (msync + fsync), independent of commit mode",
                    facade.barrierCount(dir + "/_txn") > 0);
            Assert.assertTrue(
                    "the durable epoch MUST force _cv durable, independent of commit mode",
                    facade.barrierCount(dir + "/_cv") > 0);
            Assert.assertTrue(
                    "the durable epoch MUST fsync the save point file that holds the _txn copy",
                    facade.fsyncCount(dir + "/" + DurableEpochManifest.FILE_NAME) > 0);
        });
    }

    /**
     * Pure-function contract for {@code CommitMode.fromString}: an unrecognised token maps to
     * {@link CommitMode#UNKNOWN}, never to a mode. {@code PropServerConfiguration} turns that into a startup
     * failure, so a typo'd {@code cairo.commit.mode=syncc} cannot silently select a weaker durability
     * grade than the operator asked for.
     */
    @Test
    public void testFromStringRejectsUnrecognisedTokens() {
        Assert.assertEquals(CommitMode.UNKNOWN, CommitMode.fromString("syncc"));
        Assert.assertEquals(CommitMode.UNKNOWN, CommitMode.fromString(""));
        Assert.assertEquals(CommitMode.UNKNOWN, CommitMode.fromString("adaptive2"));
        Assert.assertEquals(CommitMode.UNKNOWN, CommitMode.fromString("unset"));
        Assert.assertEquals(CommitMode.UNKNOWN, CommitMode.fromString(null));

        // Recognised modes, case-insensitively.
        Assert.assertEquals(CommitMode.NOSYNC, CommitMode.fromString("NoSync"));
        Assert.assertEquals(CommitMode.SYNC, CommitMode.fromString("SYNC"));
        Assert.assertEquals(CommitMode.ASYNC, CommitMode.fromString("async"));
        Assert.assertEquals(CommitMode.ADAPTIVE, CommitMode.fromString("Adaptive"));
    }

    /**
     * A {@code nosync} instance must not flush the commit pointers at all. The paired arm is
     * {@link #testSyncInstanceFlushesCommitPointers}; together they fix the polarity of the gate, so a
     * regression that inverts it fails one arm.
     */
    @Test
    public void testNosyncInstanceDoesNotFlushCommitPointers() throws Exception {
        final SyncAttributingFilesFacade facade = new SyncAttributingFilesFacade();
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        assertMemoryLeak(facade, () -> {
            execute("create table lazy (ts timestamp, v long) timestamp(ts) partition by day wal");
            final String lazyDir = engine.verifyTableName("lazy").getDirName();

            execute("insert into lazy values ('2024-01-01T00:00:00.000000Z', 1)");
            drainWalQueue();

            facade.clearCounters();
            execute("insert into lazy values ('2024-01-01T00:00:01.000000Z', 2)");
            drainWalQueue();

            Assert.assertEquals(
                    "a NOSYNC instance must not flush _txn",
                    0, facade.barrierCount(lazyDir + "/_txn"));
            Assert.assertEquals(
                    "a NOSYNC instance must not flush _cv",
                    0, facade.barrierCount(lazyDir + "/_cv"));
        });
    }

    /**
     * A {@code sync} instance flushes its {@code _txn} on every commit, an eager grade that ADAPTIVE does
     * not share (see {@link #testAdaptiveIsLazyPerApplyButForcedByEpoch}).
     */
    @Test
    public void testSyncInstanceFlushesCommitPointers() throws Exception {
        final SyncAttributingFilesFacade facade = new SyncAttributingFilesFacade();
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        assertMemoryLeak(facade, () -> {
            execute("create table eager (ts timestamp, v long) timestamp(ts) partition by day wal");
            final String eagerDir = engine.verifyTableName("eager").getDirName();

            execute("insert into eager values ('2024-01-01T00:00:00.000000Z', 1)");
            drainWalQueue();

            facade.clearCounters();
            execute("insert into eager values ('2024-01-01T00:00:01.000000Z', 2)");
            drainWalQueue();

            Assert.assertTrue(
                    "a SYNC instance MUST flush _txn on every commit",
                    facade.barrierCount(eagerDir + "/_txn") > 0);
        });
    }

    /**
     * {@code structuralCommitMode} maps ADAPTIVE onto SYNC and leaves every other mode alone.
     * One-shot structural writers (table conversion, WAL staging creation, checkpoint restore) run
     * outside any table writer and outside the epoch's coverage, so they must not inherit the apply-path
     * laziness; this helper keeps them at the {@code != NOSYNC} grade.
     */
    @Test
    public void testStructuralCommitModeKeepsAdaptiveSitesEager() {
        Assert.assertEquals(CommitMode.SYNC, CommitMode.structuralCommitMode(CommitMode.ADAPTIVE));
        Assert.assertEquals(CommitMode.NOSYNC, CommitMode.structuralCommitMode(CommitMode.NOSYNC));
        Assert.assertEquals(CommitMode.SYNC, CommitMode.structuralCommitMode(CommitMode.SYNC));
        Assert.assertEquals(CommitMode.ASYNC, CommitMode.structuralCommitMode(CommitMode.ASYNC));

        // ADAPTIVE mapped as structural flushes; NOSYNC does not.
        Assert.assertTrue(CommitMode.appliesColumnSync(CommitMode.structuralCommitMode(CommitMode.ADAPTIVE)));
        Assert.assertFalse(CommitMode.appliesColumnSync(CommitMode.structuralCommitMode(CommitMode.NOSYNC)));
    }

    private static void assertAdaptiveIndexSync(boolean isMergeAppendEnabled, SyncAttributingFilesFacade facade) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, isMergeAppendEnabled);
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, "1h");
        node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_MAX_ROWS, 100_000_000);
        assertMemoryLeak(facade, () -> {
            execute("CREATE TABLE ti (ts TIMESTAMP, s SYMBOL INDEX, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String dir = engine.verifyTableName("ti").getDirName();
            final String keyPath = dir + "/2024-01-01/s.k";
            final String valuePath = dir + "/2024-01-01/s.v";

            // The first apply advances the epoch. Measure the next apply with a new symbol.
            execute("INSERT INTO ti VALUES ('2024-01-01T00:00:00.000000Z', 'a', 1)");
            drainWalQueue();

            facade.clearCounters();
            execute("INSERT INTO ti VALUES ('2024-01-01T00:00:01.000000Z', 'b', 2)");
            drainWalQueue();
            Assert.assertEquals("ADAPTIVE apply must not flush the index keys", 0, facade.barrierCount(keyPath));
            Assert.assertEquals("ADAPTIVE apply must not flush the index values", 0, facade.barrierCount(valuePath));
            Assert.assertEquals("ADAPTIVE apply must not call syncfs", 0, facade.syncfsCount());

            try (TableWriter writer = getWriter("ti")) {
                final CompositeFrameCache cache = writer.getCompositeFrameCache();
                if (isMergeAppendEnabled) {
                    Assert.assertNotNull(cache);
                    Assert.assertEquals(1, cache.getReusableCount(writer.getTxn()));
                } else {
                    Assert.assertNull(cache);
                }
                facade.clearCounters();
                writer.advanceDurableEpoch(System.currentTimeMillis());

                if (isMergeAppendEnabled && facade.isSyncfsFileSystemWide()) {
                    Assert.assertEquals("the epoch must call syncfs once", 1, facade.syncfsCount());
                    Assert.assertEquals("syncfs already covers the cached index keys", 0, facade.barrierCount(keyPath));
                    Assert.assertEquals("syncfs already covers the cached index values", 0, facade.barrierCount(valuePath));
                } else {
                    // Count synchronous msync calls so the partition sweep's fsync cannot mask a missing flush.
                    Assert.assertTrue("the epoch must msync the index keys", facade.msyncCount(keyPath, false) > 0);
                    Assert.assertTrue("the epoch must msync the index values", facade.msyncCount(valuePath, false) > 0);
                }
            }
        });
    }
}
