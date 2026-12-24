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

package io.questdb.test.cairo.file;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.file.AppendableBlock;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.file.BlockFileUtils;
import io.questdb.cairo.file.BlockFileWriter;
import io.questdb.cairo.file.ReadableBlock;
import io.questdb.cairo.file.WritableBlock;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMARW;
import io.questdb.cairo.wal.LocalDurabilityPolicy;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.BinarySequence;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.GcUtf8String;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;

import static io.questdb.cairo.vm.Vm.STRING_LENGTH_BYTES;

@RunWith(Parameterized.class)
public class BlockFileTest extends AbstractCairoTest {
    protected final static Log LOG = LogFactory.getLog(BlockFileTest.class);
    private static final byte MSG_TYPE_A1 = 1;
    private static final byte MSG_TYPE_A2 = 2;
    private static final short MSG_TYPE_ALL = 5;
    private static final short MSG_TYPE_B = 3;
    private static final short MSG_TYPE_C = 4;
    private static final short MSG_TYPE_NLONGS = 6;
    protected static int commitMode = CommitMode.NOSYNC;

    public BlockFileTest(int commitMode) {
        BlockFileTest.commitMode = commitMode;
    }

    @Parameterized.Parameters(name = "mode={0}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][]{
                {CommitMode.NOSYNC},
                {CommitMode.SYNC},
                {CommitMode.ASYNC},
                {CommitMode.ADAPTIVE}
        });
    }

    @Before
    public void setUp() {
        super.setUp();
        FilesFacade ff = configuration.getFilesFacade();
        ff.remove(getDefinitionFilePath().$());
    }

    @Test
    public void testCreateEmptyDefinitionFile() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = getDefinitionFilePath()) {
                FilesFacade ff = configuration.getFilesFacade();
                Assert.assertTrue(ff.touch(path.$()));

                try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
                    writer.of(path.$());
                    Assert.assertEquals(ff.getPageSize(), ff.length(path.$()));
                    Assert.assertEquals(0, writer.getVersionVolatile());
                    Assert.assertEquals(0, writer.getRegionOffset(0));
                    Assert.assertEquals(0, writer.getRegionOffset(1));
                } catch (Exception e) {
                    TestUtils.assertContains(e.getMessage(), "Empty definition file");
                }
            }
        });
    }

    @Test
    public void testOfCommittedFileCutInsideHeader() throws Exception {
        // No writer leaves a file shorter than its header: BlockFileWriter.of() extends an empty file to a page at
        // once. ofCommitted() reports such a file as damaged, as of() does.
        assertMemoryLeak(() -> {
            try (Path path = getDefinitionFilePath()) {
                FilesFacade ff = configuration.getFilesFacade();
                final long fd = ff.openRW(path.$(), CairoConfiguration.O_NONE);
                Assert.assertTrue(fd > -1);
                try {
                    Assert.assertTrue(ff.truncate(fd, 8));
                } finally {
                    ff.close(fd);
                }

                try (BlockFileReader reader = new BlockFileReader(configuration)) {
                    reader.ofCommitted(path.$());
                    Assert.fail("expected the file to be refused");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "block file too small [expected=40, actual=8, path=");
                }
            }
        });
    }

    @Test
    public void testOfCommittedFollowsFirstWrite() throws Exception {
        // A writer's first write goes through two states that hold no committed block: the file it creates, empty
        // until it extends it, and the extended file whose version stays 0 until the commit. ofCommitted() returns
        // false in both, and the same reader reads the block once the writer commits it. The reader read another
        // file before.
        assertMemoryLeak(() -> {
            try (
                    Path path = getDefinitionFilePath();
                    Path otherPath = new Path().of(configuration.getDbRoot()).concat("test").concat("other.d");
                    BlockFileReader reader = new BlockFileReader(configuration)
            ) {
                FilesFacade ff = configuration.getFilesFacade();
                ff.removeQuiet(otherPath.$());
                try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
                    writer.of(otherPath.$());
                    commitMsgA1(writer.append(), 1);
                    commitMsgA2(writer.append(), 1);
                    writer.commit();
                }
                Assert.assertTrue(reader.ofCommitted(otherPath.$()));
                readBlocks(reader, 2, 1);

                Assert.assertTrue(ff.touch(path.$()));
                Assert.assertEquals(0, ff.length(path.$()));
                Assert.assertFalse(reader.ofCommitted(path.$()));

                try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
                    writer.of(path.$());
                    Assert.assertEquals(ff.getPageSize(), ff.length(path.$()));
                    Assert.assertEquals(0, writer.getVersionVolatile());
                    Assert.assertFalse(reader.ofCommitted(path.$()));
                    // of() keeps refusing the file
                    try {
                        reader.of(path.$());
                        Assert.fail("expected the uncommitted file to be refused");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "cannot read block file, expected at least 1 commited data block");
                    }

                    commitMsgA1(writer.append(), 1);
                    writer.commit();
                    Assert.assertTrue(reader.ofCommitted(path.$()));
                    readBlocks(reader, 1, 1);
                }
            }
        });
    }

    @Test
    public void testOfCommittedMissingFile() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = getDefinitionFilePath()) {
                try (BlockFileReader reader = new BlockFileReader(configuration)) {
                    reader.ofCommitted(path.$());
                    Assert.fail("expected the missing file to be refused");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "cannot open block file [path=");
                }
            }
        });
    }

    @Test
    public void testReadEmptyDefinitionFile() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = getDefinitionFilePath()) {
                FilesFacade ff = configuration.getFilesFacade();
                Assert.assertTrue(ff.touch(path.$()));

                try (BlockFileReader reader = new BlockFileReader(configuration)) {
                    reader.of(path.$());
                    Assert.fail("expected the empty file to be refused");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getMessage(), "block file too small [expected=40, actual=0");
                }
            }
        });
    }

    @Test
    public void testReadEmptyDefinitionFile2() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = getDefinitionFilePath()) {
                FilesFacade ff = configuration.getFilesFacade();

                // size > HEADER_SIZE
                // version = 0
                try (MemoryCMARW mem = Vm.getCMARWInstance()) {
                    mem.of(ff, path.$(), ff.getPageSize(), ff.getPageSize(), 0);
                    mem.putInt(0, 0);
                }

                try (BlockFileReader reader = new BlockFileReader(configuration)) {
                    reader.of(path.$());
                    Assert.fail("expected the uncommitted file to be refused");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getMessage(), "cannot read block file, expected at least 1 commited data block");
                }
            }
        });
    }

    @Test
    public void testOfClosesFileOnZeroVersion() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    Path zeroVersionPath = getDefinitionFilePath();
                    Path validPath = new Path().of(root).concat("valid_def_file")
            ) {
                FilesFacade ff = configuration.getFilesFacade();
                try (MemoryCMARW mem = Vm.getCMARWInstance()) {
                    mem.of(ff, zeroVersionPath.$(), ff.getPageSize(), ff.getPageSize(), 0);
                    mem.putInt(0, 0);
                }
                try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
                    writer.of(validPath.$());
                    commitMsgA1(writer.append(), 1);
                    writer.commit();
                }

                try (BlockFileReader reader = new BlockFileReader(configuration)) {
                    final long mmapBefore = io.questdb.std.Unsafe.getMemUsedByTag(MemoryTag.MMAP_DEFAULT);
                    try {
                        reader.of(zeroVersionPath.$());
                        Assert.fail("Expected exception on zero-version block file");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "expected at least 1 commited data block");
                    }
                    // Even before closing the reusable reader, failed of() must have closed and unmapped the file.
                    Assert.assertEquals(mmapBefore, io.questdb.std.Unsafe.getMemUsedByTag(MemoryTag.MMAP_DEFAULT));

                    // Reusing the same reader on a valid file works cleanly.
                    reader.of(validPath.$());
                    Assert.assertTrue(reader.getCursor().hasNext());
                }
            }
        });
    }

    @Test
    public void testReadNonExistingDefinitionFile() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = getDefinitionFilePath()) {
                try (BlockFileReader reader = new BlockFileReader(configuration)) {
                    reader.of(path.$());
                    Assert.fail("Expected exception");
                } catch (Exception e) {
                    TestUtils.assertContains(e.getMessage(), "cannot open block file");
                }
            }
        });
    }

    @Test
    public void testReadWriteAppendNewRegion() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = getDefinitionFilePath()) {
                FilesFacade ff = configuration.getFilesFacade();
                long prevRegionOffset;
                long prevRegionLength;
                try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
                    writer.of(path.$());
                    int regionLength = BlockFileUtils.REGION_HEADER_SIZE;
                    regionLength += commitMsgA1(writer.append(), 1);
                    regionLength += BlockFileUtils.BLOCK_HEADER_SIZE;
                    regionLength += commitMsgA2(writer.append(), 1);
                    regionLength += BlockFileUtils.BLOCK_HEADER_SIZE;
                    writer.commit();
                    assertRegionOffset(writer, 1, regionLength, 0);
                    prevRegionOffset = writer.getRegionOffset(writer.getVersionVolatile());
                    prevRegionLength = writer.getRegionLength(writer.getVersionVolatile());
                }

                try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
                    writer.of(path.$());
                    int regionLength = BlockFileUtils.REGION_HEADER_SIZE;
                    regionLength += commitMsgA1(writer.append(), 2);
                    regionLength += BlockFileUtils.BLOCK_HEADER_SIZE;
                    writer.commit();
                    assertRegionOffset(writer, 2, regionLength, prevRegionOffset + prevRegionLength);
                }

                readAllBlocks(path, 1, 2);
            }
        });
    }

    @Test
    public void testReadWriteAppendNewRegionNoSpace() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = getDefinitionFilePath()) {
                FilesFacade ff = configuration.getFilesFacade();
                long prevRegionOffset;
                long prevRegionLength;
                try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
                    writer.of(path.$());
                    int regionLength = BlockFileUtils.REGION_HEADER_SIZE;
                    regionLength += commitMsgA1(writer.append(), 1);
                    regionLength += BlockFileUtils.BLOCK_HEADER_SIZE;
                    regionLength += commitMsgA2(writer.append(), 1);
                    regionLength += BlockFileUtils.BLOCK_HEADER_SIZE;
                    writer.commit();
                    assertRegionOffset(writer, 1, regionLength, 0);
                    prevRegionOffset = writer.getRegionOffset(writer.getVersionVolatile());
                    prevRegionLength = writer.getRegionLength(writer.getVersionVolatile());
                }

                try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
                    writer.of(path.$());
                    int regionLength = BlockFileUtils.REGION_HEADER_SIZE;
                    regionLength += commitMsgA1(writer.append(), 2);
                    regionLength += BlockFileUtils.BLOCK_HEADER_SIZE;
                    writer.commit();
                    assertRegionOffset(writer, 2, regionLength, prevRegionOffset + prevRegionLength);
                    prevRegionOffset = writer.getRegionOffset(writer.getVersionVolatile());
                    prevRegionLength = writer.getRegionLength(writer.getVersionVolatile());
                }

                // message C will not fit into the same region
                try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
                    writer.of(path.$());
                    int regionLength = BlockFileUtils.REGION_HEADER_SIZE;
                    regionLength += commitMsgC(writer.append());
                    regionLength += BlockFileUtils.BLOCK_HEADER_SIZE;
                    writer.commit();
                    assertRegionOffset(writer, 3, regionLength, prevRegionOffset + prevRegionLength);
                }

                readAllBlocks(path, 1, 3);
            }
        });
    }

    @Test
    public void testReadWriteChecksum() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = getDefinitionFilePath()) {
                FilesFacade ff = configuration.getFilesFacade();
                try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
                    writer.of(path.$());
                    AppendableBlock memory1 = writer.append();
                    commitMsgA1(memory1, 1);
                    writer.commit();
                }
                readAllBlocks(path, 1, 1);

                // corrupt data
                try (MemoryCMARW mem = Vm.getCMARWInstance()) {
                    mem.smallFile(ff, path.$(), MemoryTag.MMAP_DEFAULT);
                    mem.putInt(BlockFileUtils.HEADER_SIZE + BlockFileUtils.REGION_HEADER_SIZE + 8, -42);
                }

                try {
                    readAllBlocks(path, 1, 0);
                    Assert.fail("checksum mismatch expected");
                } catch (Exception e) {
                    TestUtils.assertContains(e.getMessage(), "block file checksum mismatch");
                }
            }
        });
    }

    @Test
    public void testReadWriteConcurrently() throws Exception {
        assertMemoryLeak(() -> {
            FilesFacade ff = configuration.getFilesFacade();
            Rnd rnd = TestUtils.generateRandom(LOG);
            int readerThreads = 4;
            CyclicBarrier start = new CyclicBarrier(readerThreads + 1);
            AtomicInteger errorCounter = new AtomicInteger();
            AtomicInteger done = new AtomicInteger();
            int iterations = 1000;
            Thread writerThread = new Thread(() -> {
                try (Path path = getDefinitionFilePath()) {
                    final long pageSize = ff.getPageSize();
                    long maxCommitedRegionLength = 0;
                    BlockFileWriter writer = new BlockFileWriter(ff, commitMode);
                    writer.of(path.$());
                    try {
                        for (int i = 0; i < iterations; i++) {
                            int msg = rnd.nextInt(6);
                            // Reopen the writer occasionally.
                            if (rnd.nextInt(100) > 95) {
                                Misc.free(writer);
                                writer = new BlockFileWriter(ff, commitMode);
                                writer.of(path.$());
                            }
                            switch (msg) {
                                case 0:
                                    commitMsgA1(writer.append(), i + 1);
                                    break;
                                case 1:
                                    commitMsgA2(writer.append(), i + 1);
                                    break;
                                case 2:
                                    commitMsgB(writer.append());
                                    break;
                                case 3:
                                    commitMsgC(writer.append());
                                    break;
                                case 4:
                                    commitAllTypesMsgAppendAPI(writer.append());
                                    break;
                                case 5:
                                    // generate several pages of longs
                                    int bound = (int) pageSize / Long.BYTES;
                                    int numLongs = bound / 2 + rnd.nextInt(bound);
                                    commitLongsMsgAppendAPI(writer.append(), numLongs);
                                    break;
                            }
                            writer.commit();
                            maxCommitedRegionLength = Math.max(
                                    maxCommitedRegionLength,
                                    writer.getRegionLength(writer.getVersionVolatile())
                            );
                            // start reading after first commit
                            if (i == 0) {
                                start.await();
                            }
                        }
                    } finally {
                        Misc.free(writer);
                    }

                    long maxCommitSize = maxCommitedRegionLength + BlockFileUtils.HEADER_SIZE;
                    // file grows in pages, never truncated
                    long actualSize = ((maxCommitSize / pageSize) + 1) * pageSize;
                    long fileSize = ff.length(path.$());
                    // A truly random data file can grow if Size(v) > Size(v-2) + Size(v-3) + ... + Size(1), where v is the version.
                    // In this test, we generate a maximum of 2 pages of data per commit,
                    // so the file should not grow beyond 3 versions of the maximum size.
                    Assert.assertTrue(fileSize < 3 * actualSize);
                } catch (Throwable th) {
                    LOG.error().$("Error in writer thread: ").$(th).$();
                    errorCounter.incrementAndGet();
                } finally {
                    done.incrementAndGet();
                }
            });

            Thread[] readers = new Thread[readerThreads];
            for (int t = 0; t < readerThreads; t++) {
                Thread readerThread = new Thread(() -> {
                    try (Path path = getDefinitionFilePath()) {
                        start.await();
                        for (int i = 0; i < iterations; i++) {
                            Os.pause(); // interleave reads and writes
                            readAllBlocks(path, 1, -1);
                        }
                    } catch (Throwable th) {
                        LOG.error().$("Error in reader thread: ").$(th).$();
                        errorCounter.incrementAndGet();
                    }
                });
                readers[t] = readerThread;
                readerThread.start();
            }

            writerThread.start();
            writerThread.join();
            for (int th = 0; th < readerThreads; th++) {
                readers[th].join();
            }
            Assert.assertEquals(0, errorCounter.get());
        });
    }

    @Test
    public void testReadWriteOverwriteNewRegion() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = getDefinitionFilePath()) {
                FilesFacade ff = configuration.getFilesFacade();
                long prevRegionOffset;
                long prevRegionLength;
                try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
                    writer.of(path.$());
                    int regionLength = BlockFileUtils.REGION_HEADER_SIZE;
                    regionLength += commitMsgA1(writer.append(), 1);
                    regionLength += BlockFileUtils.BLOCK_HEADER_SIZE;
                    regionLength += commitMsgA2(writer.append(), 1);
                    regionLength += BlockFileUtils.BLOCK_HEADER_SIZE;
                    writer.commit();
                    assertRegionOffset(writer, 1, regionLength, 0);
                    prevRegionOffset = writer.getRegionOffset(writer.getVersionVolatile());
                    prevRegionLength = writer.getRegionLength(writer.getVersionVolatile());
                }

                try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
                    writer.of(path.$());
                    int regionLength = BlockFileUtils.REGION_HEADER_SIZE;
                    regionLength += commitMsgA1(writer.append(), 2);
                    regionLength += BlockFileUtils.BLOCK_HEADER_SIZE;
                    writer.commit();
                    assertRegionOffset(writer, 2, regionLength, prevRegionOffset + prevRegionLength);
                }

                // this version will overwrite the previous region
                try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
                    writer.of(path.$());
                    int regionLength = BlockFileUtils.REGION_HEADER_SIZE;
                    regionLength += commitMsgB(writer.append());
                    regionLength += BlockFileUtils.BLOCK_HEADER_SIZE;
                    writer.commit();
                    assertRegionOffset(writer, 3, regionLength, 0);
                }

                readAllBlocks(path, 1, 3);
            }
        });
    }

    @Test
    public void testReadWriteSimple() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = getDefinitionFilePath()) {
                FilesFacade ff = configuration.getFilesFacade();
                try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
                    writer.of(path.$());

                    AppendableBlock memory1 = writer.append();
                    commitMsgA1(memory1, 1);
                    final int commitedLength = memory1.length();

                    WritableBlock memory2 = writer.reserve(commitedLength);
                    Assert.assertEquals(commitedLength, memory2.length());
                    commitMsgA1RW(memory2);

                    AppendableBlock memory3 = writer.append();
                    commitMsgA2(memory3, 1);

                    writer.commit();
                }

                readAllBlocks(path, 3, 1);
            }
        });
    }

    @Test
    public void testReadWriteSimpleAllTypes() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = getDefinitionFilePath()) {
                FilesFacade ff = configuration.getFilesFacade();
                try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
                    writer.of(path.$());

                    // No blocks were committed yet, so commit must fail.
                    try {
                        writer.commit();
                        Assert.fail();
                    } catch (CairoException ignored) {
                    }

                    AppendableBlock memory1 = writer.append();
                    commitAllTypesMsgAppendAPI(memory1);
                    final int commitedLength = memory1.length();

                    WritableBlock memory2 = writer.reserve(commitedLength);
                    Assert.assertEquals(commitedLength, memory2.length());
                    commitAllTypesMsgWriteAPI(memory2);
                    Assert.assertEquals(commitedLength, memory2.length());

                    AppendableBlock memory3 = writer.append();
                    commitAllTypesMsgAppendAPI(memory3);

                    writer.commit();
                    try {
                        writer.commit();
                        Assert.fail();
                    } catch (CairoException ignored) {
                    }
                }

                readAllBlocks(path, 3, 1);
            }
        });
    }

    @Test
    public void testResolveCommitMode() {
        // ADAPTIVE downgrades to NOSYNC only when local durability is disabled (a replica):
        Assert.assertEquals(CommitMode.NOSYNC,
                LocalDurabilityPolicy.resolveCommitMode(CommitMode.ADAPTIVE, LocalDurabilityPolicy.REPLICA_SKIP));
        Assert.assertEquals(CommitMode.ADAPTIVE,
                LocalDurabilityPolicy.resolveCommitMode(CommitMode.ADAPTIVE, LocalDurabilityPolicy.ALWAYS_ON));
        // explicit SYNC/ASYNC are preserved regardless of policy (only ADAPTIVE is policy-sensitive):
        Assert.assertEquals(CommitMode.SYNC,
                LocalDurabilityPolicy.resolveCommitMode(CommitMode.SYNC, LocalDurabilityPolicy.REPLICA_SKIP));
        Assert.assertEquals(CommitMode.ASYNC,
                LocalDurabilityPolicy.resolveCommitMode(CommitMode.ASYNC, LocalDurabilityPolicy.REPLICA_SKIP));
        // NOSYNC stays NOSYNC:
        Assert.assertEquals(CommitMode.NOSYNC,
                LocalDurabilityPolicy.resolveCommitMode(CommitMode.NOSYNC, LocalDurabilityPolicy.REPLICA_SKIP));
    }

    @Test
    public void testCommitFsyncAndMsyncBarriers() throws Exception {
        testCommitFsyncAndMsyncBarriers(new BarrierRecordingFilesFacade());
    }

    @Test
    public void testCommitFsyncAndMsyncBarriersOnWindows() throws Exception {
        testCommitFsyncAndMsyncBarriers(new BarrierRecordingFilesFacade() {
            @Override
            public boolean isRestrictedFileSystem() {
                return true;
            }
        });
    }

    @Test
    public void testPrePublishFsyncFailurePreservesPreviousVersion() throws Exception {
        final BarrierRecordingFilesFacade trackFf = new BarrierRecordingFilesFacade();
        assertMemoryLeak(trackFf, () -> {
            try (Path path = getDefinitionFilePath()) {
                FilesFacade ff = configuration.getFilesFacade();
                trackFf.watchFile(path.toString());

                try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
                    writer.of(path.$());
                    commitMsgA1(writer.append(), 1);
                    writer.commit();

                    trackFf.setFailNextFsync(true);
                    final int numLongs = (int) (ff.getPageSize() / Long.BYTES) + 64;
                    commitLongsMsgAppendAPI(writer.append(), numLongs);
                    if (commitMode == CommitMode.SYNC || commitMode == CommitMode.ADAPTIVE) {
                        try {
                            writer.commit();
                            Assert.fail("Expected injected fsync failure under commitMode=" + CommitMode.toString(commitMode));
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "injected fsync failure");
                        }
                        Assert.assertEquals(1, writer.getVersionVolatile());
                    } else {
                        writer.commit();
                        Assert.assertEquals(2, writer.getVersionVolatile());
                    }
                }

                if (commitMode == CommitMode.SYNC || commitMode == CommitMode.ADAPTIVE) {
                    readAllBlocks(path, 1, 1);

                    trackFf.setFailNextFsync(false);
                    try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
                        writer.of(path.$());
                        commitMsgA2(writer.append(), 2);
                        trackFf.startCommitWatch();
                        writer.commit();
                        trackFf.stopCommitWatch();
                        assertCommitBarriers(trackFf, commitMode, 1, 2, ff.length(path.$()), true);

                        commitMsgA2(writer.append(), 3);
                        trackFf.startCommitWatch();
                        writer.commit();
                        trackFf.stopCommitWatch();
                        assertCommitBarriers(trackFf, commitMode, 2, 3, ff.length(path.$()), false);
                    }
                    readAllBlocks(path, 1, 3);
                }
            }
        });
    }

    @Test
    public void testSetCommitModeGovernsSync() throws Exception {
        final BarrierRecordingFilesFacade trackFf = new BarrierRecordingFilesFacade();
        assertMemoryLeak(trackFf, () -> {
            try (Path path = getDefinitionFilePath()) {
                FilesFacade ff = configuration.getFilesFacade();
                Assert.assertTrue(ff.touch(path.$()));
                trackFf.watchFile(path.toString());

                try (BlockFileWriter writer = new BlockFileWriter(ff, CommitMode.NOSYNC)) {
                    writer.of(path.$());
                    final long fileSize = ff.length(path.$());

                    commitMsgA1(writer.append(), 1);
                    trackFf.startCommitWatch();
                    writer.commit();
                    trackFf.stopCommitWatch();
                    assertCommitBarriers(trackFf, CommitMode.NOSYNC, 0, 1, fileSize, false);

                    writer.setCommitMode(CommitMode.ASYNC);
                    commitMsgA1(writer.append(), 2);
                    trackFf.startCommitWatch();
                    writer.commit();
                    trackFf.stopCommitWatch();
                    assertCommitBarriers(trackFf, CommitMode.ASYNC, 1, 2, fileSize, false);

                    writer.setCommitMode(CommitMode.SYNC);
                    commitMsgA1(writer.append(), 3);
                    trackFf.startCommitWatch();
                    writer.commit();
                    trackFf.stopCommitWatch();
                    assertCommitBarriers(trackFf, CommitMode.SYNC, 2, 3, fileSize, true);

                    writer.setCommitMode(CommitMode.ADAPTIVE);
                    commitMsgA1(writer.append(), 4);
                    trackFf.startCommitWatch();
                    writer.commit();
                    trackFf.stopCommitWatch();
                    assertCommitBarriers(trackFf, CommitMode.ADAPTIVE, 3, 4, fileSize, false);

                    final int numLongs = (int) (ff.getPageSize() / Long.BYTES) + 64;
                    commitLongsMsgAppendAPI(writer.append(), numLongs);
                    trackFf.startCommitWatch();
                    writer.commit();
                    trackFf.stopCommitWatch();
                    assertCommitBarriers(trackFf, CommitMode.ADAPTIVE, 4, 5, ff.length(path.$()), true);

                    writer.setCommitMode(CommitMode.NOSYNC);
                    commitMsgA1(writer.append(), 6);
                    trackFf.startCommitWatch();
                    writer.commit();
                    trackFf.stopCommitWatch();
                    assertCommitBarriers(trackFf, CommitMode.NOSYNC, 5, 6, ff.length(path.$()), false);
                }
            }
        });
    }

    private static void assertCommitBarriers(
            BarrierRecordingFilesFacade trackFf,
            int mode,
            long prevVersion,
            long nextVersion,
            long expectedMinFileSize,
            boolean expectFsync
    ) {
        Assert.assertEquals("unexpected sync on non-target fd or address", 0, trackFf.getUnexpectedSyncCount());
        if (mode == CommitMode.NOSYNC || mode == CommitMode.ASYNC) {
            Assert.assertEquals("mode " + CommitMode.toString(mode) + " must not call msync", 0, trackFf.getMsyncCount());
            Assert.assertEquals("mode " + CommitMode.toString(mode) + " must not call fsync", 0, trackFf.getFsyncCount());
            Assert.assertEquals(Collections.emptyList(), trackFf.getEvents());
            return;
        }

        Assert.assertEquals("mode " + CommitMode.toString(mode) + " must call msync twice per commit", 2, trackFf.getMsyncCount());
        if (trackFf.isRestrictedFileSystem()) {
            // Windows msync does not reach the device: each barrier needs its own fsync, the file grown or not.
            Assert.assertEquals(
                    Arrays.asList(
                            "msync(sync)@v" + prevVersion,
                            "fsync@v" + prevVersion,
                            "msync(sync)@v" + nextVersion,
                            "fsync@v" + nextVersion
                    ),
                    trackFf.getEvents()
            );
        } else if (expectFsync) {
            Assert.assertEquals("mode " + CommitMode.toString(mode) + " must call fsync once on create/grow", 1, trackFf.getFsyncCount());
            Assert.assertEquals(
                    Arrays.asList(
                            "msync(sync)@v" + prevVersion,
                            "fsync@v" + prevVersion,
                            "msync(sync)@v" + nextVersion
                    ),
                    trackFf.getEvents()
            );
            final LongList fsyncFileLengths = trackFf.getFsyncFileLengths();
            Assert.assertEquals(1, fsyncFileLengths.size());
            Assert.assertTrue(
                    "pre-publish fsync must observe file length >= " + expectedMinFileSize + ", got " + fsyncFileLengths.getQuick(0),
                    fsyncFileLengths.getQuick(0) >= expectedMinFileSize
            );
        } else {
            Assert.assertEquals("mode " + CommitMode.toString(mode) + " must not call fsync without grow", 0, trackFf.getFsyncCount());
            Assert.assertEquals(
                    Arrays.asList(
                            "msync(sync)@v" + prevVersion,
                            "msync(sync)@v" + nextVersion
                    ),
                    trackFf.getEvents()
            );
        }
    }

    private static void assertRegionOffset(BlockFileWriter writer, long expectedVersion, int expectedRegionLength, long expectedRegionOffset) {
        final long version = writer.getVersionVolatile();
        Assert.assertEquals(expectedVersion, version);
        final long regionOffset = writer.getRegionOffset(version);
        final long regionLength = writer.getRegionLength(version);
        Assert.assertEquals(expectedRegionOffset, regionOffset);
        Assert.assertEquals(expectedRegionLength, regionLength);
    }

    private static void commitAllTypesMsgAppendAPI(AppendableBlock memory) {
        BinarySequence binarySequence = new BinarySequence() {
            @Override
            public byte byteAt(long index) {
                return index % 2 == 0 ? (byte) 0 : (byte) 1;
            }

            @Override
            public long length() {
                return 42;
            }
        };

        memory.skip(42);
        memory.putBin(binarySequence);
        memory.putBool(true);
        memory.putByte((byte) 123);
        memory.putChar('A');
        memory.putDouble(123.456);
        memory.putFloat(78.9f);
        memory.putInt(123456);
        memory.putLong(123456789L);
        memory.putShort((short) 12345);
        memory.putStr("Hello, World!");
        memory.putVarchar(new GcUtf8String("Hello, UTF-8 World!"));
        memory.commit(MSG_TYPE_ALL);
        try {
            memory.commit(MSG_TYPE_ALL);
            Assert.fail();
        } catch (CairoException ignored) {
        }
    }

    private static void commitAllTypesMsgWriteAPI(WritableBlock memory) {
        BinarySequence binarySequence = new BinarySequence() {
            @Override
            public byte byteAt(long index) {
                return index % 2 == 0 ? (byte) 0 : (byte) 1;
            }

            @Override
            public long length() {
                return 42;
            }
        };

        long offset = 42; // skip 42 bytes
        memory.putBin(offset, binarySequence);
        offset += 8 + 42;
        memory.putBool(offset, true);
        offset += 1;
        memory.putByte(offset, (byte) 123);
        offset += 1;
        memory.putChar(offset, 'A');
        offset += 2;
        memory.putDouble(offset, 123.456);
        offset += 8;
        memory.putFloat(offset, 78.9f);
        offset += 4;
        memory.putInt(offset, 123456);
        offset += 4;
        memory.putLong(offset, 123456789L);
        offset += 8;
        memory.putShort(offset, (short) 12345);
        offset += 2;
        memory.putStr(offset, "Hello, World!");
        offset += Vm.getStorageLength("Hello, World!");
        memory.putVarchar(offset, new GcUtf8String("Hello, UTF-8 World!"));

        memory.commit(MSG_TYPE_ALL);
        try {
            memory.commit(MSG_TYPE_ALL);
            Assert.fail();
        } catch (CairoException ignored) {
        }
    }

    private static void commitLongsMsgAppendAPI(AppendableBlock memory, int numLongs) {
        memory.putInt(numLongs);
        for (int i = 0; i < numLongs; i++) {
            memory.putLong(i);
        }
        memory.commit(MSG_TYPE_NLONGS);
        try {
            memory.commit(MSG_TYPE_NLONGS);
            Assert.fail();
        } catch (CairoException ignored) {
        }
    }

    private static int commitMsgA1(AppendableBlock memory, long regionVersion) {
        memory.putStr("Hello");
        memory.putLong(regionVersion);
        memory.putVarchar(new GcUtf8String("World"));
        memory.putInt(456);
        memory.commit(MSG_TYPE_A1);
        return memory.length();
    }

    private static void commitMsgA1RW(WritableBlock memory) {
        String hello = "Hello";
        Utf8Sequence worldUtf8 = new GcUtf8String("World");
        int offset = 0;
        memory.putStr(offset, hello);
        offset += Vm.getStorageLength(hello);
        memory.putLong(offset, 1);
        offset += Long.BYTES;
        memory.putVarchar(offset, worldUtf8);
        offset += STRING_LENGTH_BYTES + worldUtf8.size();
        memory.putInt(offset, 456);
        memory.commit(MSG_TYPE_A1);
    }

    private static int commitMsgA2(AppendableBlock memory, long regionVersion) {
        memory.putLong(regionVersion);
        memory.putStr("Hello");
        memory.putInt(456);
        memory.putStr("World");
        memory.commit(MSG_TYPE_A2);
        return memory.length();
    }

    private static int commitMsgB(AppendableBlock memory) {
        memory.putStr("Hello");
        memory.putStr("World");
        memory.commit(MSG_TYPE_B);
        return memory.length();
    }

    private static int commitMsgC(AppendableBlock memory) {
        memory.putStr("Hello");
        final int count = 10;
        for (int i = 0; i < count; i++) {
            memory.putInt(i);
            memory.putStr("World");
        }
        memory.commit(MSG_TYPE_C);
        return memory.length();
    }

    private static Path getDefinitionFilePath() {
        Path path = new Path().of(configuration.getDbRoot()).concat("test").slash();
        FilesFacade ff = configuration.getFilesFacade();
        ff.mkdirs(path, configuration.getMkDirMode());
        return path.of(configuration.getDbRoot()).concat("test").concat(MatViewDefinition.MAT_VIEW_DEFINITION_FILE_NAME);
    }

    private static void readAllBlocks(Path path, int expectedBlocks, long expectedRegionVersion) {
        readAllBlocks(path, configuration, expectedBlocks, expectedRegionVersion);
    }

    private static void readAllBlocks(Path path, CairoConfiguration configuration, int expectedBlocks, long expectedRegionVersion) {
        try (BlockFileReader reader = new BlockFileReader(configuration)) {
            reader.of(path.$());
            readBlocks(reader, expectedBlocks, expectedRegionVersion);
        }
    }

    private static long readAllTypesMsg(ReadableBlock memory) {
        long offset = 42;
        BinarySequence readBinarySequence = memory.getBin(offset);
        Assert.assertNotNull(readBinarySequence);
        Assert.assertEquals(42, readBinarySequence.length());
        for (int i = 0; i < 42; i++) {
            Assert.assertEquals(i % 2 == 0 ? (byte) 0 : (byte) 1, readBinarySequence.byteAt(i));
        }
        offset += 8 + 42;

        Assert.assertTrue(memory.getBool(offset));
        offset += 1;

        Assert.assertEquals((byte) 123, memory.getByte(offset));
        offset += 1;

        Assert.assertEquals('A', memory.getChar(offset));
        offset += 2;

        Assert.assertEquals(123.456, memory.getDouble(offset), 0.0001);
        offset += 8;

        Assert.assertEquals(78.9f, memory.getFloat(offset), 0.0001);
        offset += 4;

        Assert.assertEquals(123456, memory.getInt(offset));
        offset += 4;

        Assert.assertEquals(123456789L, memory.getLong(offset));
        offset += 8;

        Assert.assertEquals((short) 12345, memory.getShort(offset));
        offset += 2;

        Assert.assertEquals("Hello, World!", memory.getStr(offset).toString());
        offset += Vm.getStorageLength("Hello, World!");

        Utf8Sequence readUtf8Sequence = memory.getVarchar(offset);
        Assert.assertEquals("Hello, UTF-8 World!", readUtf8Sequence.toString());
        return offset + STRING_LENGTH_BYTES + readUtf8Sequence.size();
    }

    private static void readBlocks(BlockFileReader reader, int expectedBlocks, long expectedRegionVersion) {
        int blockCount = 0;
        BlockFileReader.BlockCursor cursor = reader.getCursor();
        if (expectedRegionVersion != -1) {
            Assert.assertEquals(expectedRegionVersion, cursor.getRegionVersion());
        }
        final long regionVersion = cursor.getRegionVersion();
        while (cursor.hasNext()) {
            ReadableBlock block = cursor.next();
            final int type = block.type();
            final long msgLen = block.length();
            switch (type) {
                case MSG_TYPE_A1:
                    readMsgA1(block, regionVersion);
                    break;
                case MSG_TYPE_A2:
                    readMsgA2(block, regionVersion);
                    break;
                case MSG_TYPE_B:
                    readMsgB(block);
                    break;
                case MSG_TYPE_C:
                    readMsgC(block);
                    break;
                case MSG_TYPE_ALL:
                    long len = readAllTypesMsg(block);
                    Assert.assertEquals(msgLen, len);
                    break;
                case MSG_TYPE_NLONGS:
                    readLongsMsg(block);
                    break;
                default:
                    Assert.fail("Unexpected type");
            }
            blockCount++;
        }
        Assert.assertEquals(expectedBlocks, blockCount);
    }

    private static void readLongsMsg(ReadableBlock memory) {
        long offset = 0;
        int numLongs = memory.getInt(offset);
        offset += Integer.BYTES;
        for (int i = 0; i < numLongs; i++) {
            Assert.assertEquals(i, memory.getLong(offset));
            offset += Long.BYTES;
        }
    }

    private static void readMsgA1(ReadableBlock memory, long regionVersion) {
        Assert.assertEquals(MSG_TYPE_A1, memory.type());
        long offset = 0;
        CharSequence str = memory.getStr(offset);
        Assert.assertEquals("Hello", str.toString());
        offset += Vm.getStorageLength(str);
        Assert.assertEquals(regionVersion, memory.getLong(offset));
        offset += Long.BYTES;
        Utf8Sequence var = memory.getVarchar(offset);
        Assert.assertEquals("World", var.toString());
        offset += (STRING_LENGTH_BYTES + var.size());
        Assert.assertEquals(456, memory.getInt(offset));
    }

    private static void readMsgA2(ReadableBlock memory, long regionVersion) {
        Assert.assertEquals(MSG_TYPE_A2, memory.type());
        long offset = 0;
        Assert.assertEquals(regionVersion, memory.getLong(offset));
        offset += Long.BYTES;
        CharSequence str = memory.getStr(offset);
        Assert.assertEquals("Hello", str.toString());
        offset += Vm.getStorageLength(str);
        Assert.assertEquals(456, memory.getInt(offset));
        offset += Integer.BYTES;
        str = memory.getStr(offset);
        Assert.assertEquals("World", str.toString());
    }

    private static void readMsgB(ReadableBlock memory) {
        Assert.assertEquals(MSG_TYPE_B, memory.type());
        long offset = 0;
        CharSequence str = memory.getStr(offset);
        Assert.assertEquals("Hello", str.toString());
        offset += Vm.getStorageLength(str);
        str = memory.getStr(offset);
        Assert.assertEquals("World", str.toString());
    }

    private static void readMsgC(ReadableBlock memory) {
        Assert.assertEquals(MSG_TYPE_C, memory.type());
        long offset = 0;
        CharSequence str = memory.getStr(offset);
        Assert.assertEquals("Hello", str.toString());
        offset += Vm.getStorageLength(str);
        final int count = 10;
        for (int i = 0; i < count; i++) {
            Assert.assertEquals(i, memory.getInt(offset));
            offset += Integer.BYTES;
            str = memory.getStr(offset);
            Assert.assertEquals("World", str.toString());
            offset += Vm.getStorageLength(str);
        }
    }

    private void testCommitFsyncAndMsyncBarriers(BarrierRecordingFilesFacade trackFf) throws Exception {
        assertMemoryLeak(trackFf, () -> {
            try (Path path = getDefinitionFilePath()) {
                FilesFacade ff = configuration.getFilesFacade();
                trackFf.watchFile(path.toString());

                final long initialFileSize;
                final long grownFileSize;
                try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
                    writer.of(path.$());
                    initialFileSize = ff.length(path.$());

                    // Commit 1 (v0 -> v1): initial commit on a newly created block file.
                    commitMsgA1(writer.append(), 1);
                    trackFf.startCommitWatch();
                    writer.commit();
                    trackFf.stopCommitWatch();
                    assertCommitBarriers(trackFf, commitMode, 0, 1, initialFileSize, true);

                    // Commit 2 (v1 -> v2): grow past the initial mapping so mremap runs before the barriers.
                    final int numLongs = (int) (ff.getPageSize() / Long.BYTES) + 64;
                    commitLongsMsgAppendAPI(writer.append(), numLongs);
                    trackFf.startCommitWatch();
                    writer.commit();
                    trackFf.stopCommitWatch();

                    grownFileSize = ff.length(path.$());
                    Assert.assertTrue("commit 2 must grow the block file past its initial mapping", grownFileSize > initialFileSize);
                    Assert.assertTrue("commit 2 must trigger mremap on the grown block file", trackFf.getRemapCount() > 0);
                    assertCommitBarriers(trackFf, commitMode, 1, 2, grownFileSize, true);
                }

                // Commit 3 (v2 -> v3): reopen the writer and reuse region A at offset 0 without growing.
                try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
                    writer.of(path.$());
                    commitMsgA1(writer.append(), 3);
                    trackFf.startCommitWatch();
                    writer.commit();
                    trackFf.stopCommitWatch();

                    Assert.assertEquals(0, writer.getRegionOffset(3));
                    assertCommitBarriers(trackFf, commitMode, 2, 3, grownFileSize, false);
                }

                readAllBlocks(path, 1, 3);
            }
        });
    }

    /**
     * Records ordered {@code msync} and {@code fsync} barriers on the watched block file, together with the
     * header version word and file length observed at each barrier. Tracks the header mapping across both
     * {@code mmap} and {@code mremap} so growing commits keep observing the live header page.
     */
    private static class BarrierRecordingFilesFacade extends TestFilesFacadeImpl {
        private final List<String> events = new ArrayList<>();
        private final LongList fsyncFileLengths = new LongList();
        private int fsyncCount;
        private boolean isFailNextFsync;
        private boolean isWatching;
        private long mappedAddr = -1;
        private int msyncCount;
        private int remapCount;
        private long targetFd = -1;
        private String targetPath;
        private int unexpectedSyncCount;

        @Override
        public boolean close(long fd) {
            if (fd == targetFd) {
                targetFd = -1;
                mappedAddr = -1;
            }
            return super.close(fd);
        }

        @Override
        public void fsync(long fd) {
            if (isFailNextFsync && fd == targetFd) {
                isFailNextFsync = false;
                throw CairoException.critical(0).put("injected fsync failure");
            }
            if (isWatching) {
                if (targetFd != -1 && fd == targetFd) {
                    Assert.assertNotEquals("block file must stay mapped during fsync", -1L, mappedAddr);
                    fsyncCount++;
                    final long version = Unsafe.getLongVolatile(mappedAddr + BlockFileUtils.HEADER_VERSION_OFFSET);
                    events.add("fsync@v" + version);
                    fsyncFileLengths.add(super.length(fd));
                } else {
                    unexpectedSyncCount++;
                }
            }
            super.fsync(fd);
        }

        public List<String> getEvents() {
            return new ArrayList<>(events);
        }

        public int getFsyncCount() {
            return fsyncCount;
        }

        public LongList getFsyncFileLengths() {
            return fsyncFileLengths;
        }

        public int getMsyncCount() {
            return msyncCount;
        }

        public int getRemapCount() {
            return remapCount;
        }

        public int getUnexpectedSyncCount() {
            return unexpectedSyncCount;
        }

        @Override
        public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
            final long addr = super.mmap(fd, len, offset, flags, memoryTag);
            if (fd == targetFd && offset == 0 && addr != -1) {
                mappedAddr = addr;
            }
            return addr;
        }

        @Override
        public long mremap(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
            final long newAddr = super.mremap(fd, addr, previousSize, newSize, offset, mode, memoryTag);
            if (fd == targetFd && offset == 0 && newAddr != -1) {
                mappedAddr = newAddr;
                remapCount++;
            }
            return newAddr;
        }

        @Override
        public void msync(long addr, long len, boolean async) {
            if (isWatching) {
                if (targetFd != -1 && addr == mappedAddr) {
                    msyncCount++;
                    final long version = Unsafe.getLongVolatile(mappedAddr + BlockFileUtils.HEADER_VERSION_OFFSET);
                    events.add((async ? "msync(async)@v" : "msync(sync)@v") + version);
                } else {
                    unexpectedSyncCount++;
                }
            }
            super.msync(addr, len, async);
        }

        @Override
        public void munmap(long address, long size, int memoryTag) {
            if (address == mappedAddr) {
                mappedAddr = -1;
            }
            super.munmap(address, size, memoryTag);
        }

        @Override
        public long openCleanRW(LPSZ name, long size) {
            final long fd = super.openCleanRW(name, size);
            trackTargetFd(fd, name);
            return fd;
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            final long fd = super.openRW(name, opts);
            trackTargetFd(fd, name);
            return fd;
        }

        public void setFailNextFsync(boolean isFailNextFsync) {
            this.isFailNextFsync = isFailNextFsync;
        }

        public void startCommitWatch() {
            events.clear();
            fsyncFileLengths.clear();
            msyncCount = 0;
            fsyncCount = 0;
            remapCount = 0;
            unexpectedSyncCount = 0;
            isWatching = true;
        }

        public void stopCommitWatch() {
            isWatching = false;
        }

        public void watchFile(String path) {
            targetPath = path;
            targetFd = -1;
            mappedAddr = -1;
            isFailNextFsync = false;
            stopCommitWatch();
        }

        private void trackTargetFd(long fd, LPSZ name) {
            if (fd > -1 && targetPath != null && Utf8String.newInstance(name).toString().equals(targetPath)) {
                targetFd = fd;
            }
        }
    }
}
