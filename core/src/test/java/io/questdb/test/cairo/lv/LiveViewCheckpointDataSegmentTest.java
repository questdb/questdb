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
import io.questdb.cairo.lv.LiveViewCheckpointDataSegmentReader;
import io.questdb.cairo.lv.LiveViewCheckpointDataSegmentWriter;
import io.questdb.cairo.lv.LiveViewCheckpointLayout;
import io.questdb.cairo.lv.LiveViewCheckpointMetaSegmentReader;
import io.questdb.cairo.lv.LiveViewCheckpointMetaSegmentWriter;
import io.questdb.cairo.lv.LiveViewCheckpointPageRef;
import io.questdb.cairo.lv.LiveViewCheckpointStateCodec;
import io.questdb.cairo.lv.LiveViewCheckpointStatePageRef;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.vm.api.MemoryA;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

public class LiveViewCheckpointDataSegmentTest extends AbstractCairoTest {

    private static final int CODEC = 3;
    private static final int FLAGS = 0x5;
    private static final String LV_DIR = "lv_data_segment";
    private static final int PAGE_KIND = 0x31;

    @Before
    public void setUp() {
        super.setUp();
        final FilesFacade ff = configuration.getFilesFacade();
        try (Path path = new Path()) {
            checkpointsDir(path).concat(LiveViewCheckpointLayout.DATA_DIR_NAME).slash();
            ff.mkdirs(path, configuration.getMkDirMode());
            checkpointsDir(path).concat(LiveViewCheckpointLayout.META_DIR_NAME).slash();
            ff.mkdirs(path, configuration.getMkDirMode());
        }
    }

    @Test
    public void testAdaptiveCodecPagesRoundTripThroughSegmentReferences() throws Exception {
        assertMemoryLeak(() -> {
            final int rowCount = 128;
            final LiveViewCheckpointStatePageRef timestampRef = new LiveViewCheckpointStatePageRef();
            final LiveViewCheckpointStatePageRef doubleRef = new LiveViewCheckpointStatePageRef();
            final long fileLength;
            final int timestampCodec;
            final int doubleCodec;
            try (LiveViewCheckpointStateCodec.Scratch source = new LiveViewCheckpointStateCodec.Scratch(null);
                 LiveViewCheckpointDataSegmentWriter writer = new LiveViewCheckpointDataSegmentWriter(configuration);
                 Path dir = new Path()) {
                final long timestampAddress = source.timestampsAddress();
                final long doubleAddress = source.valuesAddress();
                for (int i = 0; i < rowCount; i++) {
                    Unsafe.putLong(timestampAddress + (long) i * Long.BYTES, 1_000_000L + i * 1_000L);
                    Unsafe.putLong(doubleAddress + (long) i * Long.BYTES, Double.doubleToRawLongBits(42.5));
                }

                writer.of(checkpointsDir(dir), 13);
                timestampCodec = LiveViewCheckpointStateCodec.encodeTimestamps(
                        writer.beginPage(), source, timestampAddress, rowCount
                );
                writer.endPage(timestampRef, rowCount * Long.BYTES, PAGE_KIND, timestampCodec, rowCount, 0);
                doubleCodec = LiveViewCheckpointStateCodec.encodeDoubles(
                        writer.beginPage(), source, doubleAddress, rowCount
                );
                writer.endPage(doubleRef, rowCount * Long.BYTES, PAGE_KIND + 1, doubleCodec, rowCount, 0);
                // A regular cadence and a constant value both compress, so the
                // stored pages are far shorter than the rows they carry.
                Assert.assertEquals(LiveViewCheckpointStateCodec.COVERING_LONG, timestampCodec);
                Assert.assertEquals(LiveViewCheckpointStateCodec.COVERING_DOUBLE, doubleCodec);
                fileLength = writer.commit();
            }

            try (LiveViewCheckpointStateCodec.Scratch target = new LiveViewCheckpointStateCodec.Scratch(null);
                 LiveViewCheckpointDataSegmentReader reader = new LiveViewCheckpointDataSegmentReader(configuration);
                 Path dir = new Path()) {
                reader.of(checkpointsDir(dir), 13, fileLength);

                reader.openPage(timestampRef, PAGE_KIND, timestampCodec, 0, rowCount, rowCount * Long.BYTES);
                final int timestampBytes = LiveViewCheckpointStateCodec.decodeLongs(
                        reader.getPageAddress(),
                        reader.getPageStoredLength(),
                        timestampCodec,
                        rowCount,
                        target.timestampsAddress(),
                        LiveViewCheckpointStateCodec.CHUNK_ROWS,
                        target
                );
                reader.assertFullyConsumed(timestampBytes, rowCount * Long.BYTES, rowCount);

                reader.openPage(doubleRef, PAGE_KIND + 1, doubleCodec, 0, rowCount, rowCount * Long.BYTES);
                final int doubleBytes = LiveViewCheckpointStateCodec.decodeDoubles(
                        reader.getPageAddress(),
                        reader.getPageStoredLength(),
                        doubleCodec,
                        rowCount,
                        target.valuesAddress(),
                        LiveViewCheckpointStateCodec.CHUNK_ROWS,
                        target
                );
                reader.assertFullyConsumed(doubleBytes, rowCount * Long.BYTES, rowCount);

                for (int i = 0; i < rowCount; i++) {
                    Assert.assertEquals(1_000_000L + i * 1_000L, Unsafe.getLong(target.timestampsAddress() + (long) i * Long.BYTES));
                    Assert.assertEquals(
                            Double.doubleToRawLongBits(42.5),
                            Unsafe.getLong(target.valuesAddress() + (long) i * Long.BYTES)
                    );
                }
            }
        });
    }

    @Test
    public void testCommitFlushesAsTheCommitModeSays() throws Exception {
        final int[] flushes = {0};
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public void msync(long addr, long len, boolean async) {
                Assert.assertFalse(async);
                flushes[0]++;
                super.msync(addr, len, false);
            }
        };
        assertMemoryLeak(ff, () -> {
            final String[] modes = {"nosync", "async", "sync", "adaptive"};
            final int[] expectedFlushes = {0, 0, 1, 1};
            for (int i = 0; i < modes.length; i++) {
                setProperty(PropertyKey.CAIRO_COMMIT_MODE, modes[i]);
                flushes[0] = 0;
                final WrittenPage page = writeLongPage(30 + i, 42 + i);
                Assert.assertEquals(modes[i], expectedFlushes[i], flushes[0]);
                try (
                        LiveViewCheckpointDataSegmentReader reader = new LiveViewCheckpointDataSegmentReader(configuration);
                        Path dir = new Path()
                ) {
                    reader.of(checkpointsDir(dir), 30 + i, page.fileLength);
                    reader.openPage(page.ref, PAGE_KIND, CODEC, FLAGS, 1, Long.BYTES);
                    Assert.assertEquals(42 + i, reader.getLong(0));
                }
            }
        });
    }

    @Test
    public void testCrashTempAndFinalPublicationBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            final LiveViewCheckpointStatePageRef ref = new LiveViewCheckpointStatePageRef();
            try (LiveViewCheckpointDataSegmentWriter writer = new LiveViewCheckpointDataSegmentWriter(configuration);
                 Path dir = new Path()) {
                writer.of(checkpointsDir(dir), 7);
                writer.beginPage().putLong(11);
                writer.endPage(ref, Long.BYTES, PAGE_KIND, CODEC, 1, 0);
                // Simulate a crash during the data-write phase: close without rename.
            }
            try (Path path = new Path()) {
                Assert.assertTrue(configuration.getFilesFacade().exists(dataTmpPath(path, 7).$()));
                Assert.assertFalse(configuration.getFilesFacade().exists(dataPath(path, 7).$()));
            }

            // A retry may overwrite the stale temp and publishes only the exact
            // bytes written by the successful attempt.
            final WrittenPage page = writeLongPage(7, 22);
            Assert.assertEquals(Long.BYTES, page.fileLength);
            try (Path path = new Path()) {
                Assert.assertFalse(configuration.getFilesFacade().exists(dataTmpPath(path, 7).$()));
                Assert.assertTrue(configuration.getFilesFacade().exists(dataPath(path, 7).$()));
            }

            try (LiveViewCheckpointDataSegmentWriter writer = new LiveViewCheckpointDataSegmentWriter(configuration);
                 Path dir = new Path()) {
                try {
                    writer.of(checkpointsDir(dir), 7);
                    Assert.fail("expected immutable segment id reuse to fail");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "already published");
                }
            }
        });
    }

    @Test
    public void testExactFileLengthIsRequired() throws Exception {
        assertMemoryLeak(() -> {
            final WrittenPage page = writeLongPage(8, 42);
            try (LiveViewCheckpointDataSegmentReader reader = new LiveViewCheckpointDataSegmentReader(configuration);
                 Path dir = new Path()) {
                try {
                    reader.of(checkpointsDir(dir), 8, page.fileLength + 1);
                    Assert.fail("expected directory/file length mismatch");
                } catch (CairoException e) {
                    Assert.assertEquals(CairoException.LV_CHECKPOINT_TIMELINE_INVALID, e.getErrno());
                    TestUtils.assertContains(e.getFlyweightMessage(), "data segment file length mismatch");
                }
            }

            // Truncation after metadata publication is rejected before mapping or
            // touching the referenced page.
            final FilesFacade ff = configuration.getFilesFacade();
            try (Path path = new Path()) {
                final long fd = ff.openRW(dataPath(path, 8).$(), 0);
                try {
                    Assert.assertTrue(ff.truncate(fd, page.fileLength - 1));
                } finally {
                    ff.close(fd);
                }
            }
            try (LiveViewCheckpointDataSegmentReader reader = new LiveViewCheckpointDataSegmentReader(configuration);
                 Path dir = new Path()) {
                try {
                    reader.of(checkpointsDir(dir), 8, page.fileLength);
                    Assert.fail("expected truncated segment rejection");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "data segment file length mismatch");
                }
            }
        });
    }

    @Test
    public void testMetadataReferenceAndPackedPagesRoundTrip() throws Exception {
        assertMemoryLeak(() -> {
            final LiveViewCheckpointStatePageRef first = new LiveViewCheckpointStatePageRef();
            final LiveViewCheckpointStatePageRef second = new LiveViewCheckpointStatePageRef();
            final long fileLength;
            try (LiveViewCheckpointDataSegmentWriter writer = new LiveViewCheckpointDataSegmentWriter(configuration);
                 Path dir = new Path()) {
                writer.of(checkpointsDir(dir), 3);
                writer.beginPage().putLong(0x1122_3344_5566_7788L);
                writer.endPage(first, 16, PAGE_KIND, CODEC, 2, FLAGS);
                final MemoryA payload = writer.beginPage();
                payload.putInt(17);
                payload.putInt(19);
                writer.endPage(second, 8, PAGE_KIND + 1, CODEC + 1, 2, 0);
                fileLength = writer.commit();
            }
            Assert.assertEquals(2L * Long.BYTES, fileLength);
            Assert.assertEquals(0, first.getOffset());
            Assert.assertEquals(Long.BYTES, second.getOffset());

            // StatePageRef is itself persisted only inside a checksummed metadata page.
            final LiveViewCheckpointPageRef metadataRef = new LiveViewCheckpointPageRef();
            try (LiveViewCheckpointMetaSegmentWriter writer = new LiveViewCheckpointMetaSegmentWriter(configuration);
                 Path dir = new Path()) {
                writer.of(checkpointsDir(dir), 5);
                final MemoryA metadata = writer.beginPage(0x61);
                first.writeTo(metadata);
                second.writeTo(metadata);
                writer.endPage(metadataRef);
                writer.commit();
            }

            final LiveViewCheckpointStatePageRef decodedFirst = new LiveViewCheckpointStatePageRef();
            final LiveViewCheckpointStatePageRef decodedSecond = new LiveViewCheckpointStatePageRef();
            try (LiveViewCheckpointMetaSegmentReader reader = new LiveViewCheckpointMetaSegmentReader(configuration);
                 Path dir = new Path()) {
                reader.of(checkpointsDir(dir), 5);
                reader.openPage(metadataRef);
                decodedFirst.readFrom(reader, 0);
                decodedSecond.readFrom(reader, LiveViewCheckpointStatePageRef.BYTES);
            }

            try (LiveViewCheckpointDataSegmentReader reader = new LiveViewCheckpointDataSegmentReader(configuration);
                 Path dir = new Path()) {
                reader.of(checkpointsDir(dir), 3, fileLength);
                reader.openPage(decodedFirst, PAGE_KIND, CODEC, FLAGS, 2, 16);
                Assert.assertEquals(0x1122_3344_5566_7788L, reader.getLong(0));
                reader.assertFullyConsumed(Long.BYTES, 16, 2);

                reader.openPage(decodedSecond, PAGE_KIND + 1, CODEC + 1, 0, 2, 8);
                Assert.assertEquals(17, reader.getInt(0));
                Assert.assertEquals(19, reader.getInt(Integer.BYTES));
                reader.assertFullyConsumed(2L * Integer.BYTES, 8, 2);
            }
        });
    }

    @Test
    public void testPayloadHasNoProductionChecksum() throws Exception {
        assertMemoryLeak(() -> {
            final WrittenPage page = writeLongPage(10, 0x0102_0304_0506_0708L);
            Assert.assertEquals(Long.BYTES, page.fileLength);
            final FilesFacade ff = configuration.getFilesFacade();
            try (Path path = new Path()) {
                final long fd = ff.openRW(dataPath(path, 10).$(), 0);
                final long address = ff.mmap(fd, page.fileLength, 0, Files.MAP_RW, MemoryTag.MMAP_DEFAULT);
                try {
                    final byte value = Unsafe.getByte(address);
                    Unsafe.getUnsafe().putByte(address, (byte) (value ^ 0x7f));
                } finally {
                    ff.munmap(address, page.fileLength, MemoryTag.MMAP_DEFAULT);
                    ff.close(fd);
                }
            }
            try (LiveViewCheckpointDataSegmentReader reader = new LiveViewCheckpointDataSegmentReader(configuration);
                 Path dir = new Path()) {
                reader.of(checkpointsDir(dir), 10, page.fileLength);
                reader.openPage(page.ref, PAGE_KIND, CODEC, FLAGS, 1, Long.BYTES);
                Assert.assertNotEquals(0x0102_0304_0506_0708L, reader.getLong(0));
            }
        });
    }

    @Test
    public void testStagedPagesAreChargedToTheTracker() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_MEMORY_LIMIT_BYTES, 1_048_576);
        assertMemoryLeak(() -> {
            final LiveViewCheckpointStatePageRef ref = new LiveViewCheckpointStatePageRef();
            final MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                    AllowAllSecurityContext.INSTANCE,
                    1,
                    MemoryTrackerWorkload.LIVE_VIEW_REFRESH
            );
            try (LiveViewCheckpointDataSegmentWriter staged = new LiveViewCheckpointDataSegmentWriter(configuration)) {
                // A discard and a close both give the pages back, and a discarded writer stages again.
                for (int i = 0; i < 2; i++) {
                    staged.ofStaged(tracker);
                    Assert.assertTrue(staged.isEmpty());
                    writeLongs(staged, ref, 0, 25_000);
                    Assert.assertTrue("200,000 bytes must be on the tracker", tracker.getUsed() >= 200_000);
                    staged.discard();
                    Assert.assertEquals(0, tracker.getUsed());
                }
                staged.ofStaged(tracker);
                writeLongs(staged, ref, 0, 1);
                Assert.assertTrue(tracker.getUsed() > 0);
                staged.close();
                Assert.assertEquals(0, tracker.getUsed());

                // Past the limit the page fails, and what was written before it still goes back.
                staged.ofStaged(tracker);
                try {
                    writeLongs(staged, ref, 0, 200_000);
                    Assert.fail("expected a memory limit breach");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                }
                staged.discard();
                Assert.assertEquals(0, tracker.getUsed());
            } finally {
                tracker.close();
            }
        });
    }

    @Test
    public void testStagedPagesMatchAFileSegment() throws Exception {
        // The staged pages outgrow the writer's first 64 KiB. Their references carry the offsets, lengths and framing of
        // a file segment's and no segment id a reader takes, and their bytes make the same file.
        assertMemoryLeak(() -> {
            final int[] pageRows = {1, 10_000, 3, 5_000};
            final LiveViewCheckpointStatePageRef[] fileRefs = new LiveViewCheckpointStatePageRef[pageRows.length];
            final LiveViewCheckpointStatePageRef[] stagedRefs = new LiveViewCheckpointStatePageRef[pageRows.length];
            final long fileLength;
            try (
                    LiveViewCheckpointDataSegmentWriter writer = new LiveViewCheckpointDataSegmentWriter(configuration);
                    LiveViewCheckpointDataSegmentWriter staged = new LiveViewCheckpointDataSegmentWriter(configuration);
                    Path dir = new Path()
            ) {
                writer.of(checkpointsDir(dir), 21);
                staged.ofStaged(null);
                for (int i = 0; i < pageRows.length; i++) {
                    writeLongs(writer, fileRefs[i] = new LiveViewCheckpointStatePageRef(), 100 * i, pageRows[i]);
                    writeLongs(staged, stagedRefs[i] = new LiveViewCheckpointStatePageRef(), 100 * i, pageRows[i]);
                }
                for (int i = 0; i < pageRows.length; i++) {
                    final long address = staged.addressOfPage(stagedRefs[i].getOffset(), stagedRefs[i].getStoredLength());
                    Assert.assertEquals(100 * i, Unsafe.getLong(address));
                    Assert.assertEquals(100 * i + pageRows[i] - 1, Unsafe.getLong(address + (pageRows[i] - 1) * 8L));
                }
                fileLength = writer.commit();

                writer.of(checkpointsDir(dir), 22);
                writer.appendStaged(staged);
                Assert.assertEquals(fileLength, writer.commit());
            }
            Assert.assertEquals(15_004 * Long.BYTES, fileLength);
            try (Path expected = new Path(); Path actual = new Path()) {
                TestUtils.assertFileContentsEquals(dataPath(expected, 21), dataPath(actual, 22));
            }
            try (
                    LiveViewCheckpointDataSegmentReader reader = new LiveViewCheckpointDataSegmentReader(configuration);
                    Path dir = new Path()
            ) {
                reader.of(checkpointsDir(dir), 22, fileLength);
                for (int i = 0; i < pageRows.length; i++) {
                    final LiveViewCheckpointStatePageRef ref = stagedRefs[i];
                    Assert.assertFalse(ref.isNull());
                    assertPageRejected(reader, ref, "segment mismatch");
                    ref.of(22, ref.getOffset(), ref.getStoredLength(), ref.getDecodedLength(), ref.getPageKind(), ref.getCodec(), ref.getRowCount(), ref.getFlags());
                    Assert.assertEquals(fileRefs[i].getOffset(), ref.getOffset());
                    Assert.assertEquals(fileRefs[i].getStoredLength(), ref.getStoredLength());
                    reader.openPage(ref, PAGE_KIND, CODEC, FLAGS, pageRows[i], pageRows[i] * Long.BYTES);
                    Assert.assertEquals(100 * i, reader.getLong(0));
                    Assert.assertEquals(100 * i + pageRows[i] - 1, reader.getLong((pageRows[i] - 1) * 8L));
                }
            }
        });
    }

    @Test
    public void testStagedSegmentRefusesToCommit() throws Exception {
        assertMemoryLeak(() -> {
            final LiveViewCheckpointStatePageRef ref = new LiveViewCheckpointStatePageRef();
            try (
                    LiveViewCheckpointDataSegmentWriter staged = new LiveViewCheckpointDataSegmentWriter(configuration);
                    Path dir = new Path()
            ) {
                staged.ofStaged(null);
                writeLongs(staged, ref, 7, 1);
                try {
                    staged.commit();
                    Assert.fail("expected the staged segment to refuse a commit");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "staged live view checkpoint data segment has no file to commit");
                }
                // The writer is still open and holds its page, so neither mode may open it again.
                Assert.assertEquals(7, Unsafe.getLong(staged.addressOfPage(0, Long.BYTES)));
                try {
                    staged.ofStaged(null);
                    Assert.fail("expected an open writer to refuse a second open");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "live view checkpoint data segment writer already open");
                }
                try {
                    staged.of(checkpointsDir(dir), 23);
                    Assert.fail("expected an open writer to refuse a second open");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "live view checkpoint data segment writer already open");
                }
                // Once discarded, the same writer writes a file.
                staged.discard();
                staged.of(checkpointsDir(dir), 23);
                writeLongs(staged, ref, 8, 1);
                Assert.assertEquals(23, ref.getSegmentId());
                Assert.assertEquals(Long.BYTES, staged.commit());
            }
        });
    }

    @Test
    public void testStatFailureIsIoErrorNotCorruption() throws Exception {
        // A negative stat result covers two different worlds. A MISSING segment is
        // structural invalidity - the directory references a file that is not there -
        // and raises the timeline-invalid errno the restore fallback keys on. Any
        // other stat failure (EACCES, EIO, a transient NFS blip) is an IO error:
        // condemning the root on one blip would make restore skip an intact root, so
        // the reader surfaces the raw errno instead and stays reusable once the blip
        // clears.
        final boolean[] failNextLength = {false};
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public int errno() {
                return failNextLength[0] ? CairoException.ERRNO_EACCES_LINUX : super.errno();
            }

            @Override
            public long length(LPSZ name) {
                if (failNextLength[0]) {
                    return -1;
                }
                return super.length(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            final WrittenPage page = writeLongPage(9, 42);
            try (LiveViewCheckpointDataSegmentReader reader = new LiveViewCheckpointDataSegmentReader(configuration);
                 Path dir = new Path()) {
                failNextLength[0] = true;
                try {
                    reader.of(checkpointsDir(dir), 9, page.fileLength);
                    Assert.fail("expected the injected stat failure to surface as an IO error");
                } catch (CairoException e) {
                    Assert.assertEquals(CairoException.ERRNO_EACCES_LINUX, e.getErrno());
                    TestUtils.assertContains(e.getFlyweightMessage(), "could not read live view checkpoint data segment length");
                } finally {
                    failNextLength[0] = false;
                }

                // The failed open left no stale mapping behind: the reader refuses
                // reads instead of serving whatever it held before.
                try {
                    reader.getFileLength();
                    Assert.fail("expected the failed open to leave the reader closed");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "data segment reader is not open");
                }

                // Once the blip clears, the same reader serves the same, un-condemned
                // segment.
                reader.of(checkpointsDir(dir), 9, page.fileLength);
                reader.openPage(page.ref, PAGE_KIND, CODEC, FLAGS, 1, Long.BYTES);
                Assert.assertEquals(42, reader.getLong(0));
            }

            // A segment the directory references but that does not exist on disk is
            // corruption, not an IO error: the stat's ENOENT falls through to the
            // length mismatch and raises the timeline-invalid errno.
            try (LiveViewCheckpointDataSegmentReader reader = new LiveViewCheckpointDataSegmentReader(configuration);
                 Path dir = new Path()) {
                try {
                    reader.of(checkpointsDir(dir), 10, page.fileLength);
                    Assert.fail("expected the missing segment to surface as corruption");
                } catch (CairoException e) {
                    Assert.assertEquals(CairoException.LV_CHECKPOINT_TIMELINE_INVALID, e.getErrno());
                    TestUtils.assertContains(e.getFlyweightMessage(), "data segment file length mismatch");
                }
            }
        });
    }

    @Test
    public void testStrictReferenceAndDecoderBounds() throws Exception {
        assertMemoryLeak(() -> {
            final WrittenPage page = writeLongPage(12, 99);
            try (LiveViewCheckpointDataSegmentReader reader = new LiveViewCheckpointDataSegmentReader(configuration);
                 Path dir = new Path()) {
                reader.of(checkpointsDir(dir), 12, page.fileLength);
                assertPageRejected(reader, new LiveViewCheckpointStatePageRef(), "null data page reference");
                assertPageRejected(reader, copy(page.ref).of(13, 0, 8, 8, PAGE_KIND, CODEC, 1, FLAGS), "segment mismatch");
                assertPageRejected(reader, copy(page.ref).of(12, -1, 8, 8, PAGE_KIND, CODEC, 1, FLAGS), "range out of bounds");
                assertPageRejected(reader, copy(page.ref).of(12, Long.MAX_VALUE, 8, 8, PAGE_KIND, CODEC, 1, FLAGS), "range out of bounds");
                assertPageRejected(reader, copy(page.ref).of(12, 0, 0, 8, PAGE_KIND, CODEC, 1, FLAGS), "range out of bounds");
                assertPageRejected(reader, copy(page.ref).of(12, 0, 8, -1, PAGE_KIND, CODEC, 1, FLAGS), "decoded length");
                assertPageRejected(reader, copy(page.ref).of(12, 0, 8, 9, PAGE_KIND, CODEC, 1, FLAGS), "decoded length");
                assertPageRejected(reader, copy(page.ref).of(12, 0, 8, 8, PAGE_KIND + 1, CODEC, 1, FLAGS), "kind mismatch");
                assertPageRejected(reader, copy(page.ref).of(12, 0, 8, 8, PAGE_KIND, CODEC + 1, 1, FLAGS), "codec mismatch");
                assertPageRejected(reader, copy(page.ref).of(12, 0, 8, 8, PAGE_KIND, CODEC, 1, FLAGS | 8), "flags unsupported");
                assertPageRejected(reader, copy(page.ref).of(12, 0, 8, 8, PAGE_KIND, CODEC, -1, FLAGS), "row count");
                assertPageRejected(reader, copy(page.ref).of(12, 0, 8, 8, PAGE_KIND, CODEC, 2, FLAGS), "row count");

                reader.openPage(page.ref, PAGE_KIND, CODEC, FLAGS, 1, Long.BYTES);
                try {
                    reader.getLong(1);
                    Assert.fail("expected bounded field read rejection");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "data page read out of bounds");
                }
                try {
                    reader.assertFullyConsumed(7, 8, 1);
                    Assert.fail("expected trailing encoded byte rejection");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "consume reference exactly");
                }
                try {
                    reader.assertFullyConsumed(8, 7, 1);
                    Assert.fail("expected decoded length mismatch");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "consume reference exactly");
                }
                try {
                    reader.assertFullyConsumed(8, 8, 0);
                    Assert.fail("expected decoded row-count mismatch");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "consume reference exactly");
                }
            }
        });
    }

    private static LiveViewCheckpointStatePageRef copy(LiveViewCheckpointStatePageRef ref) {
        return new LiveViewCheckpointStatePageRef().of(
                ref.getSegmentId(),
                ref.getOffset(),
                ref.getStoredLength(),
                ref.getDecodedLength(),
                ref.getPageKind(),
                ref.getCodec(),
                ref.getRowCount(),
                ref.getFlags()
        );
    }

    private static Path checkpointsDir(Path path) {
        return path.of(configuration.getDbRoot()).concat(LV_DIR).concat("_checkpoints");
    }

    private static Path dataPath(Path path, long segmentId) {
        try (Path dir = new Path()) {
            return LiveViewCheckpointLayout.dataSegmentPath(path, checkpointsDir(dir), segmentId);
        }
    }

    private static Path dataTmpPath(Path path, long segmentId) {
        try (Path dir = new Path()) {
            return LiveViewCheckpointLayout.dataSegmentTmpPath(path, checkpointsDir(dir), segmentId);
        }
    }

    private static void assertPageRejected(
            LiveViewCheckpointDataSegmentReader reader,
            LiveViewCheckpointStatePageRef ref,
            CharSequence message
    ) {
        try {
            reader.openPage(ref, PAGE_KIND, CODEC, FLAGS, 1, Long.BYTES);
            Assert.fail("expected malformed state-page reference rejection");
        } catch (CairoException e) {
            Assert.assertEquals(CairoException.LV_CHECKPOINT_TIMELINE_INVALID, e.getErrno());
            TestUtils.assertContains(e.getFlyweightMessage(), message);
        }
    }

    // One page of count ascending longs from first on.
    private static void writeLongs(LiveViewCheckpointDataSegmentWriter writer, LiveViewCheckpointStatePageRef ref, long first, int count) {
        final MemoryA page = writer.beginPage();
        for (int i = 0; i < count; i++) {
            page.putLong(first + i);
        }
        writer.endPage(ref, count * Long.BYTES, PAGE_KIND, CODEC, count, FLAGS);
    }

    private WrittenPage writeLongPage(long segmentId, long value) {
        final WrittenPage result = new WrittenPage();
        try (LiveViewCheckpointDataSegmentWriter writer = new LiveViewCheckpointDataSegmentWriter(configuration);
             Path dir = new Path()) {
            writer.of(checkpointsDir(dir), segmentId);
            writer.beginPage().putLong(value);
            writer.endPage(result.ref, Long.BYTES, PAGE_KIND, CODEC, 1, FLAGS);
            result.fileLength = writer.commit();
        }
        return result;
    }

    private static final class WrittenPage {
        private long fileLength;
        private final LiveViewCheckpointStatePageRef ref = new LiveViewCheckpointStatePageRef();
    }
}
