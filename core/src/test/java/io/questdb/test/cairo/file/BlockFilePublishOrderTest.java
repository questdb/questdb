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

package io.questdb.test.cairo.file;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.file.AppendableBlock;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.file.BlockFileUtils;
import io.questdb.cairo.file.BlockFileWriter;
import io.questdb.cairo.file.ReadableBlock;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

/**
 * Data before pointer for the block-file A/B region scheme. {@link BlockFileWriter#commit()} writes the new
 * region into the inactive area, then bumps the version word at offset 0 to select it. The two sit on
 * different pages, so without a barrier a crash can leave the version word durable and its region not, and
 * {@link io.questdb.cairo.file.BlockFileReader} then refuses the file, losing a view or mat-view definition.
 * One test asserts ordering, since a whole-file crash snapshot cannot express "page 0 durable, tail not": the
 * sync that makes the region durable happens while the version word still names the previous region.
 * The others fail a sync. {@link BlockFileWriter#commit()} leaves the new region selected once it published it, and
 * {@link BlockFileWriter#commitOrRevert()} selects the previous one again.
 */
public class BlockFilePublishOrderTest extends AbstractCairoTest {

    private static final int MSG_TYPE = 1;

    @Test
    public void testCommitKeepsTheBlockItPublishedWhenItsLastSyncFails() throws Exception {
        // A commit syncs twice, before and after it publishes the version that names the new region. It throws when
        // either fails, but only the first failure leaves the block of the last successful commit in force.
        final FailingSyncFacade ff = new FailingSyncFacade();
        assertMemoryLeak(ff, () -> {
            try (
                    Path path = new Path();
                    BlockFileWriter writer = new BlockFileWriter(ff, CommitMode.SYNC);
                    BlockFileReader reader = new BlockFileReader(engine.getConfiguration())
            ) {
                path.of(engine.getConfiguration().getDbRoot()).concat("defn_failed_last_sync.d");
                assertCommitFails(writer, ff, path, 1, 1, 10, false);
                Assert.assertFalse(reader.ofCommitted(path.$()));
                assertCommitFails(writer, ff, path, 2, 2, 10, false);
                assertBlock(reader, path, 2, 10);

                assertCommitFails(writer, ff, path, 1, 3, 1_000, false);
                assertBlock(reader, path, 2, 10);
                assertCommitFails(writer, ff, path, 2, 4, 1_000, false);
                assertBlock(reader, path, 4, 1_000);

                commit(writer, path, 5, 5, false);
                assertBlock(reader, path, 5, 5);
            }
        });
    }

    @Test
    public void testCommitOrRevertDoesNotReuseAFailedVersion() throws Exception {
        // BlockFileReader accepts the region it copied when the version is still the one it started from, so one
        // version must never name two regions: the failed commit's, and then the next commit's
        final FailingSyncFacade ff = new FailingSyncFacade();
        assertMemoryLeak(ff, () -> {
            try (
                    Path path = new Path();
                    BlockFileWriter writer = new BlockFileWriter(ff, CommitMode.SYNC)
            ) {
                path.of(engine.getConfiguration().getDbRoot()).concat("defn_failed_version.d");
                commit(writer, path, 1, 10, true);
                final long version = readVersion(writer, path);
                assertCommitFails(writer, ff, path, 2, -1, 10, true);
                final long failedVersion = version + 1;
                Assert.assertNotEquals(failedVersion, readVersion(writer, path));
                commit(writer, path, 2, 10, true);
                Assert.assertTrue(readVersion(writer, path) > failedVersion);
            }
        });
    }

    @Test
    public void testCommitOrRevertKeepsPreviousBlock() throws Exception {
        // Whichever of its two syncs fails, the commit fails, and readers must still find the block of the last
        // successful one.
        final FailingSyncFacade ff = new FailingSyncFacade();
        assertMemoryLeak(ff, () -> {
            try (
                    Path path = new Path();
                    BlockFileWriter writer = new BlockFileWriter(ff, CommitMode.SYNC);
                    BlockFileReader reader = new BlockFileReader(engine.getConfiguration())
            ) {
                path.of(engine.getConfiguration().getDbRoot()).concat("defn_failed_commit.d");
                for (int failingSync = 1; failingSync <= 2; failingSync++) {
                    ff.removeQuiet(path.$());
                    // the first commit has no previous block to keep
                    assertCommitFails(writer, ff, path, failingSync, -1, 10, true);
                    Assert.assertFalse(reader.ofCommitted(path.$()));

                    // the sizes make the writer place the new region both after and before the one in force
                    commit(writer, path, 1, 10, true);
                    assertBlock(reader, path, 1, 10);
                    assertCommitFails(writer, ff, path, failingSync, -2, 1_000, true);
                    assertBlock(reader, path, 1, 10);
                    assertCommitFails(writer, ff, path, failingSync, -3, 5, true);
                    assertBlock(reader, path, 1, 10);

                    commit(writer, path, 2, 2_000, true);
                    assertBlock(reader, path, 2, 2_000);
                    assertCommitFails(writer, ff, path, failingSync, -4, 1, true);
                    assertBlock(reader, path, 2, 2_000);
                    commit(writer, path, 3, 1, true);
                    assertBlock(reader, path, 3, 1);
                }
            }
        });
    }

    @Test
    public void testRegionIsDurableBeforeTheVersionWordNamesIt() throws Exception {
        final VersionAtSyncFacade ff = new VersionAtSyncFacade();
        assertMemoryLeak(ff, () -> {
            try (Path path = new Path()) {
                path.of(engine.getConfiguration().getDbRoot()).concat("defn_order.d");

                // Region 1, so there is a previous version for the second commit to supersede.
                try (BlockFileWriter writer = new BlockFileWriter(ff, CommitMode.SYNC)) {
                    writer.of(path.$());
                    final AppendableBlock block = writer.append();
                    block.putLong(1L);
                    block.commit(MSG_TYPE);
                    writer.commit();
                }

                // Region 2. Watch what the version word says at every sync this commit performs.
                ff.watch(path.toString());
                try (BlockFileWriter writer = new BlockFileWriter(ff, CommitMode.SYNC)) {
                    writer.of(path.$());
                    final AppendableBlock block = writer.append();
                    for (int i = 0; i < 512; i++) {
                        block.putLong(i);
                    }
                    block.commit(MSG_TYPE);
                    final long versionBefore = ff.readVersion();
                    writer.commit();
                    ff.unwatch();

                    Assert.assertFalse("commit() performed no sync at all under CommitMode.SYNC, so the "
                            + "test is not exercising the path under test", ff.versionsAtSync.isEmpty());
                    Assert.assertEquals(
                            "DATA BEFORE POINTER violated: every sync in commit() ran with the version word "
                                    + "ALREADY advanced to " + ff.versionsAtSync.get(0) + ", so nothing made "
                                    + "the new region durable before the header started naming it. The "
                                    + "version word (offset 0) and the region (file tail) are different "
                                    + "pages with independent writeback, so a crash here can leave a durable "
                                    + "version selecting a region that never reached the device -- and "
                                    + "BlockFileReader refuses the whole file on checksum mismatch instead "
                                    + "of falling back to the previous region. These files hold view and "
                                    + "mat-view DEFINITIONS, which nothing can re-derive.",
                            versionBefore,
                            (long) ff.versionsAtSync.get(0)
                    );
                }
            }
        });
    }

    private static void assertBlock(BlockFileReader reader, Path path, long expectedValue, int expectedCount) {
        reader.of(path.$());
        final BlockFileReader.BlockCursor cursor = reader.getCursor();
        Assert.assertTrue(cursor.hasNext());
        final ReadableBlock block = cursor.next();
        Assert.assertEquals((long) expectedCount * Long.BYTES, block.length());
        for (int i = 0; i < expectedCount; i++) {
            Assert.assertEquals(expectedValue, block.getLong((long) i * Long.BYTES));
        }
        Assert.assertFalse(cursor.hasNext());
        reader.close();
    }

    private static void assertCommitFails(
            BlockFileWriter writer,
            FailingSyncFacade ff,
            Path path,
            int failingSync,
            long value,
            int count,
            boolean isReverted
    ) {
        ff.failingSync = failingSync;
        try {
            commit(writer, path, value, count, isReverted);
            Assert.fail("expected sync " + failingSync + " to fail the commit");
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "sync " + failingSync + " failed");
        } finally {
            ff.failingSync = 0;
        }
    }

    // opens the file, and commits a block of count longs, all equal to value, with commitOrRevert() when isReverted
    private static void commit(BlockFileWriter writer, Path path, long value, int count, boolean isReverted) {
        try (BlockFileWriter w = writer) {
            w.of(path.$());
            final AppendableBlock block = w.append();
            for (int i = 0; i < count; i++) {
                block.putLong(value);
            }
            block.commit(MSG_TYPE);
            if (isReverted) {
                w.commitOrRevert();
            } else {
                w.commit();
            }
        }
    }

    private static long readVersion(BlockFileWriter writer, Path path) {
        try (BlockFileWriter w = writer) {
            w.of(path.$());
            return w.getVersionVolatile();
        }
    }

    // fails the given sync of a commit, counted from 1; 0 fails none
    private static final class FailingSyncFacade extends TestFilesFacadeImpl {
        private int failingSync;
        private int syncCount;

        @Override
        public void msync(long addr, long len, boolean async) {
            if (++syncCount == failingSync) {
                throw CairoException.critical(0).put("sync ").put(syncCount).put(" failed");
            }
            super.msync(addr, len, async);
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            syncCount = 0;
            return super.openRW(name, opts);
        }
    }

    private static final class VersionAtSyncFacade extends TestFilesFacadeImpl {
        final List<Long> versionsAtSync = new ArrayList<>();
        private long mappedAddr = -1;
        private String watched;

        @Override
        public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
            final long addr = super.mmap(fd, len, offset, flags, memoryTag);
            if (watched != null && offset == 0 && addr != -1) {
                mappedAddr = addr;
            }
            return addr;
        }

        @Override
        public void msync(long addr, long len, boolean async) {
            if (watched != null) {
                versionsAtSync.add(Unsafe.getUnsafe().getLong(addr + BlockFileUtils.HEADER_VERSION_OFFSET));
            }
            super.msync(addr, len, async);
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            return super.openRW(name, opts);
        }

        long readVersion() {
            return mappedAddr != -1 ? Unsafe.getUnsafe().getLong(mappedAddr + BlockFileUtils.HEADER_VERSION_OFFSET) : -1;
        }

        void unwatch() {
            watched = null;
        }

        void watch(String path) {
            watched = path;
            versionsAtSync.clear();
            mappedAddr = -1;
        }
    }
}
