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

package io.questdb.test.cairo;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.ColumnVersionWriter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.PartitionGeometryFile;
import io.questdb.cairo.RecoveryCoordinator;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.TxWriter;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryMR;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongToIntFunction;

/**
 * Every commit mode stores a checksum trailer after each {@code _cv} area. An older release does not know the
 * trailer: it rewrites an area in place and leaves the trailer's magic next to data it never checksummed, which
 * this release would then read as a torn area. So every table this release writes is downgrade-locked in
 * {@code _meta} ({@link ColumnType#DOWNGRADE_LOCKED_STORAGE_VERSION}), which an older release refuses to open.
 * A start with {@code cairo.commit.mode.adaptive.downgrade=true} removes the trailers and the lock
 * ({@code RecoveryCoordinator.unlockTablesForDowngrade}) and writes neither while it runs: the documented way
 * back to an older release.
 */
public class DowngradeLockTest extends AbstractCairoTest {
    // The geometry ref packs 4 bits of generation (TxReader.PARTITION_GEOMETRY_MAX_GENERATION, which is protected).
    private static final int GEOMETRY_GENERATION_COUNT = 16;
    private static final String NON_WAL_TABLE = "create table t (ts timestamp, v long) timestamp(ts) partition by day bypass wal";
    // The _pm footer flags of the scratchpad section (carries dedup sort entry) and the index row map section.
    private static final long PM_INDEX_ROW_MAP_BIT = 1L << 32;
    private static final long PM_SCRATCHPAD_BIT = 1L << 1;
    private static final String WAL_TABLE = "create table t (ts timestamp, v long) timestamp(ts) partition by day wal";

    @Test
    public void testAdaptiveLocks() throws Exception {
        assertCommitModeLocks("adaptive");
    }

    @Test
    public void testAsyncLocks() throws Exception {
        assertCommitModeLocks("async");
    }

    @Test
    public void testCheckpointImageIsLocked() throws Exception {
        // The engine refuses CHECKPOINT CREATE on Windows, which has no sync(2).
        Assume.assumeFalse(Os.isWindows());
        // NOSYNC, the shipped default: the mode that stored no trailer before.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        assertMemoryLeak(() -> {
            execute(WAL_TABLE);
            execute("insert into t values ('2024-09-01T00:00:00.000000Z', 1)");
            execute("alter table t add column s symbol");
            drainWalQueue();
            final TableToken token = engine.verifyTableName("t");
            try {
                execute("CHECKPOINT CREATE");
                try (Path path = new Path()) {
                    path.of(configuration.getCheckpointRoot()).concat(configuration.getDbDirectory()).concat(token);
                    Assert.assertEquals(ColumnType.DOWNGRADE_LOCKED_STORAGE_VERSION, metaStorageVersion(path));
                    Assert.assertTrue("a checkpoint image must carry a _cv trailer", cvLiveAreaHasTrailer(path));
                    assertOlderReleaseRefuses(path);
                }
            } finally {
                execute("CHECKPOINT RELEASE");
            }
        });
    }

    @Test
    public void testCheckpointImageOfDowngradeStartIsUnlocked() throws Exception {
        // The engine refuses CHECKPOINT CREATE on Windows, which has no sync(2).
        Assume.assumeFalse(Os.isWindows());
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        setProperty(PropertyKey.CAIRO_COMMIT_MODE_ADAPTIVE_DOWNGRADE, "true");
        assertMemoryLeak(() -> {
            execute(WAL_TABLE);
            execute("insert into t values ('2024-09-01T00:00:00.000000Z', 1)");
            execute("alter table t add column s symbol");
            drainWalQueue();
            final TableToken token = engine.verifyTableName("t");
            try {
                execute("CHECKPOINT CREATE");
                try (Path path = new Path()) {
                    path.of(configuration.getCheckpointRoot()).concat(configuration.getDbDirectory()).concat(token);
                    Assert.assertEquals(ColumnType.VERSION, metaStorageVersion(path));
                    Assert.assertFalse("a checkpoint image of a downgrade start must carry no _cv trailer", cvAnyAreaHasTrailer(path));
                    assertOlderReleaseOpens(path);
                }
            } finally {
                execute("CHECKPOINT RELEASE");
            }
        });
    }

    @Test
    public void testCompositeGeometryWithDedupSortTrailerIsReadableByOlderReleases() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (" +
                    "SELECT cast(x AS int) i, rnd_str(5, 16, 2) s," +
                    " timestamp_sequence('2024-01-01', 1_000_000L) ts" +
                    " FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, i)");
            drainWalQueue();
            execute("INSERT INTO t SELECT cast(x AS int) + 100_000 i, rnd_str(5, 16, 2) s," +
                    " timestamp_sequence('2024-01-03', 1_000_000L) ts FROM long_sequence(1_000)");
            drainWalQueue();
            for (int i = 0; i < 2; i++) {
                execute("INSERT INTO t SELECT cast(x AS int) + 300_000 i, rnd_str(5, 16, 2) s," +
                        " timestamp_sequence('2024-01-01T01:00:00', 1_000_000L) ts FROM long_sequence(200)");
                drainWalQueue();
            }
            final TableToken token = engine.verifyTableName("t");
            engine.releaseAllWriters();
            engine.releaseAllReaders();

            // Even without adaptive downgrade, every record starts with the 4.1.x-4.2.2 GEOM format
            // (and carries a DSV1 trailer on disk when pieces claim a dedup sort version).
            assertOlderReleaseReadsGeometry(token);
            try (TableReader reader = engine.getReader(token);
                 PartitionGeometryFile gf = new PartitionGeometryFile(MemoryTag.NATIVE_DEFAULT);
                 Path path = new Path()) {
                final TxReader txFile = reader.getTxFile();
                Assert.assertTrue(txFile.isPartitionComposite(0));
                final long ref = txFile.getGeometryRef(0);
                TableUtils.setPathForNativePartition(
                        tablePath(path, token),
                        reader.getMetadata().getTimestampType(),
                        reader.getPartitionedBy(),
                        txFile.getPartitionTimestampByIndex(0),
                        txFile.getPartitionNameTxn(0)
                );
                gf.read(configuration.getFilesFacade(), path, TxReader.geometryGeneration(ref), TxReader.geometryOffset(ref));
                Assert.assertEquals(
                        "dedup composite record must include the DSV1 trailer",
                        PartitionGeometryFile.maxRecordSize(gf.getPieceCount()),
                        gf.getReadRecordSize()
                );
                boolean hasClaim = false;
                for (int p = 0; p < gf.getPieceCount(); p++) {
                    if (gf.getPieceDedupSortVersion(p) != PartitionGeometryFile.DEDUP_SORT_VERSION_UNSET) {
                        hasClaim = true;
                        break;
                    }
                }
                Assert.assertTrue("expected at least one piece with a dedup sort version", hasClaim);
            }
        });
    }

    @Test
    public void testParquetDedupSortSectionIsReadableByOlderReleases() throws Exception {
        // Dedup sort metadata is encoded as a TLV entry inside SCRATCHPAD (bit 1), keeping
        // INDEX_ROW_MAP (bit 32) immediately before the CRC so BOTH 4.2.0-4.2.2's Rust forward
        // section walker AND Java backward offset calculation locate INDEX_ROW_MAP accurately.
        assertMemoryLeak(() -> {
            final TableToken token = createParquetPartitionWithBothSections();
            final String expectedIndexRowMap = pmIndexRowMap(token);
            Assert.assertEquals(PM_SCRATCHPAD_BIT | PM_INDEX_ROW_MAP_BIT, pmSectionFlags(token));
            Assert.assertEquals(expectedIndexRowMap, readPmIndexRowMapAsOlderRelease(token));
        });
    }

    @Test
    public void testTxnWriterStampInvalidatesDedupSortedBitAfterOlderBinaryWrite() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, k long, v long) timestamp(ts) partition by day wal dedup upsert keys(ts, k)");
            execute("insert into t values ('2024-09-01T00:00:00.000000Z', 2, 1), ('2024-09-01T00:00:00.000000Z', 1, 2), ('2024-09-02T00:00:00.000000Z', 1, 3)");
            drainWalQueue();
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            final TableToken token = engine.verifyTableName("t");
            assertDedupSortedBits(token, "11");

            // 1. Simulate a 4.0-4.2.2 commit: active slot's writer stamp is stale (e.g. 0 from pre-4.2.3
            //    or from an earlier txn) while bit 57 stays set in the partition table.
            corruptActiveTxnWriterStamp(token, 0);
            engine.releaseAllReaders();
            assertDedupSortedBits(token, "00");

            // 2. A stamp that names no writer version for the record's txn, such as a bare XOR constant that is not
            //    mixed with it, makes the reader conservatively ignore bit 57.
            corruptActiveTxnWriterStamp(token, 0x5458_5732);
            engine.releaseAllReaders();
            assertDedupSortedBits(token, "00");

            // 3. A commitPartitionRange on partition 1 must strip stale bit 57 from untouched partition 0
            //    instead of laundering it under a fresh V1 stamp.
            try (Path path = new Path(); TxWriter txWriter = new TxWriter(configuration.getFilesFacade(), configuration)) {
                tablePath(path, token).concat(TableUtils.TXN_FILE_NAME);
                txWriter.ofRW(path.$());
                Assert.assertFalse(txWriter.isPartitionDedupSorted(0));
                Assert.assertFalse(txWriter.isPartitionDedupSorted(1));
                txWriter.commitPartitionRange(CommitMode.NOSYNC, 1, 2, 1);
            }
            engine.releaseAllReaders();
            assertDedupSortedBits(token, "00");

            // 4. Repeat with stale stamp followed by ordinary WAL commits (including fast-path appends):
            //    insert two fresh dedup-sorted partitions (both get bit 57 = 1), corrupt the active stamp,
            //    then append twice into a new partition (full + fast path): old partitions stay 0, only the
            //    newly written partition becomes 1.
            execute("insert into t values ('2024-09-03T00:00:00.000000Z', 1, 4), ('2024-09-04T00:00:00.000000Z', 1, 5)");
            drainWalQueue();
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            assertDedupSortedBits(token, "0011");

            corruptActiveTxnWriterStamp(token, 0);
            engine.releaseAllReaders();
            assertDedupSortedBits(token, "0000");

            // Append into a new partition (2024-09-05) and then another append into it (fast path).
            // Old partitions 0..3 must stay 0; only the newly written partition 4 becomes 1.
            execute("insert into t values ('2024-09-05T00:00:00.000000Z', 1, 6)");
            drainWalQueue();
            execute("insert into t values ('2024-09-05T00:00:01.000000Z', 1, 7)");
            drainWalQueue();
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            assertDedupSortedBits(token, "00001");
            assertQuery("t").timestamp("ts").expectSize().returns("""
                    ts\tk\tv
                    2024-09-01T00:00:00.000000Z\t1\t2
                    2024-09-01T00:00:00.000000Z\t2\t1
                    2024-09-02T00:00:00.000000Z\t1\t3
                    2024-09-03T00:00:00.000000Z\t1\t4
                    2024-09-04T00:00:00.000000Z\t1\t5
                    2024-09-05T00:00:00.000000Z\t1\t6
                    2024-09-05T00:00:01.000000Z\t1\t7
                    """);
        });
    }

    @Test
    public void testTxnWriterStampOfPreviousReleaseKeepsDedupSortedBits() throws Exception {
        // The previous release stamps its records with writer version 1, which maintains bit 57 but predates the
        // conversion licence. After the upgrade, a reader, the writer that opens such a record and the writer's first
        // commit keep the bits.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, k long, v long) timestamp(ts) partition by day wal dedup upsert keys(ts, k)");
            execute("insert into t values ('2024-09-01T00:00:00.000000Z', 2, 1), ('2024-09-01T00:00:00.000000Z', 1, 2), ('2024-09-02T00:00:00.000000Z', 1, 3)");
            drainWalQueue();
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            final TableToken token = engine.verifyTableName("t");
            assertDedupSortedBits(token, "11");

            stampActiveTxnWriterVersion(token, TableUtils.TX_WRITER_VERSION_DEDUP_SORT);
            engine.releaseAllReaders();
            assertDedupSortedBits(token, "11");
            try (Path path = new Path(); TxWriter txWriter = new TxWriter(configuration.getFilesFacade(), configuration)) {
                tablePath(path, token).concat(TableUtils.TXN_FILE_NAME);
                txWriter.ofRW(path.$());
                Assert.assertTrue(txWriter.isPartitionDedupSorted(0));
                Assert.assertTrue(txWriter.isPartitionDedupSorted(1));
            }

            // The first commit after the upgrade writes a new partition only.
            execute("insert into t values ('2024-09-03T00:00:00.000000Z', 1, 4)");
            drainWalQueue();
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            assertDedupSortedBits(token, "111");
            assertQuery("t").timestamp("ts").expectSize().returns("""
                    ts\tk\tv
                    2024-09-01T00:00:00.000000Z\t1\t2
                    2024-09-01T00:00:00.000000Z\t2\t1
                    2024-09-02T00:00:00.000000Z\t1\t3
                    2024-09-03T00:00:00.000000Z\t1\t4
                    """);
        });
    }

    @Test
    public void testDowngradeStartFailureLeavesTableLocked() throws Exception {
        final AtomicBoolean isCvReadFailing = new AtomicBoolean();
        final AtomicBoolean isMetaWriteFailing = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            private long cvFd = -1;
            private long metaFd = -1;

            @Override
            public boolean close(long fd) {
                if (fd == cvFd) {
                    cvFd = -1;
                }
                if (fd == metaFd) {
                    metaFd = -1;
                }
                return super.close(fd);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (isCvReadFailing.get() && Utf8s.endsWithAscii(name, TableUtils.COLUMN_VERSION_FILE_NAME)) {
                    cvFd = fd;
                }
                if (isMetaWriteFailing.get() && Utf8s.endsWithAscii(name, TableUtils.META_FILE_NAME)) {
                    metaFd = fd;
                }
                return fd;
            }

            @Override
            public long read(long fd, long buf, long len, long offset) {
                if (fd == cvFd) {
                    return -1;
                }
                return super.read(fd, buf, len, offset);
            }

            @Override
            public long write(long fd, long address, long len, long offset) {
                if (fd == metaFd) {
                    return -1;
                }
                return super.write(fd, address, len, offset);
            }
        };
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        assertMemoryLeak(ff, () -> {
            execute(NON_WAL_TABLE);
            execute("insert into t values ('2024-09-01T00:00:00.000000Z', 1)");
            execute("update t set v = 10");
            execute("update t set v = 11");
            execute("update t set v = 12");
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            final TableToken token = engine.verifyTableName("t");
            try (Path path = new Path()) {
                tablePath(path, token);
                Assert.assertEquals(3, cvMagicCount(path));

                // _cv cannot be read: the start fails and changes nothing.
                isCvReadFailing.set(true);
                try {
                    downgradeStart(token);
                    Assert.fail("the downgrade start must fail when it cannot read _cv");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "could not read _cv");
                }
                isCvReadFailing.set(false);
                Assert.assertEquals(ColumnType.DOWNGRADE_LOCKED_STORAGE_VERSION, metaStorageVersion(path));
                Assert.assertEquals(3, cvMagicCount(path));
                assertOlderReleaseRefuses(path);

                // _meta cannot be written: the trailers are gone, the lock stays, and this release still reads
                // the table.
                isMetaWriteFailing.set(true);
                try {
                    downgradeStart(token);
                    Assert.fail("the downgrade start must fail when it cannot write _meta");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "could not write");
                }
                isMetaWriteFailing.set(false);
                Assert.assertEquals(ColumnType.DOWNGRADE_LOCKED_STORAGE_VERSION, metaStorageVersion(path));
                Assert.assertEquals(0, cvMagicCount(path));
                assertOlderReleaseRefuses(path);
                assertQuery("t").timestamp("ts").expectSize().returns("ts\tv\n2024-09-01T00:00:00.000000Z\t12\n");
                engine.releaseAllReaders();

                // The next downgrade start finishes the job.
                downgradeStart(token);
                Assert.assertEquals(ColumnType.VERSION, metaStorageVersion(path));
                Assert.assertEquals(0, cvMagicCount(path));
                assertOlderReleaseOpens(path);
                assertQuery("t").timestamp("ts").expectSize().returns("ts\tv\n2024-09-01T00:00:00.000000Z\t12\n");
            }
        });
    }

    @Test
    public void testDowngradeStartKeepsColumnVersionDataThatReadsAsTrailer() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        assertMemoryLeak(() -> {
            execute(NON_WAL_TABLE);
            execute("insert into t values ('2024-09-01T00:00:00.000000Z', 1)");
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            final TableToken token = engine.verifyTableName("t");
            try (Path path = new Path()) {
                tablePath(path, token);
                // A column top that reads as the trailer magic. No table produces the value, but nothing in the
                // format forbids the word in the data, and the downgrade start must not take it for a trailer.
                // Two commits put it into both areas the header names.
                final int len = path.size();
                try (ColumnVersionWriter w = new ColumnVersionWriter(configuration, path.concat(TableUtils.COLUMN_VERSION_FILE_NAME).$(), true)) {
                    final long partitionTimestamp = MicrosTimestampDriver.floor("2024-09-01T00:00:00.000000Z");
                    w.upsert(partitionTimestamp, 1, 5, TableUtils.CV_CHECKSUM_MAGIC);
                    w.commit();
                    w.upsert(partitionTimestamp, 0, 6, 0);
                    w.commit();
                } finally {
                    path.trimTo(len);
                }
                Assert.assertEquals(ColumnType.DOWNGRADE_LOCKED_STORAGE_VERSION, metaStorageVersion(path));
                Assert.assertEquals("two words of data and two trailers", 4, cvMagicCount(path));
                Assert.assertEquals(2, cvMagicCountInNamedData(path));

                downgradeStart(token);
                Assert.assertEquals(ColumnType.VERSION, metaStorageVersion(path));
                Assert.assertFalse(cvAnyAreaHasTrailer(path));
                Assert.assertEquals("the data of both areas must stay", 2, cvMagicCount(path));
                Assert.assertEquals(2, cvMagicCountInNamedData(path));
            }
        });
    }

    @Test
    public void testDowngradeStartKeepsCompositeMarker() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken token = createCompositeTable();
            try (Path path = new Path()) {
                tablePath(path, token);
                Assert.assertEquals(ColumnType.DOWNGRADE_LOCKED_COMPOSITE_STORAGE_VERSION, metaStorageVersion(path));

                downgradeStart(token);
                // The lock goes, the composite marker stays: 10.2.0 reads composite partitions, older releases
                // do not. It reads only the geometry record format before the dedup sort version, so the start
                // rewrites each composite partition's current record in that format.
                Assert.assertEquals(ColumnType.COMPOSITE_STORAGE_VERSION, metaStorageVersion(path));
                assertOlderReleaseReadsGeometry(token);
                Assert.assertFalse(cvAnyAreaHasTrailer(path));
                final int len = path.size();
                try (MemoryMR mem = Vm.getCMRInstance()) {
                    path.concat(TableUtils.META_FILE_NAME);
                    mem.smallFile(configuration.getFilesFacade(), path.$(), MemoryTag.MMAP_DEFAULT);
                    TableUtils.validateMetaVersion(path.$(), mem, TableUtils.META_OFFSET_VERSION, ColumnType.VERSION, ColumnType.COMPOSITE_STORAGE_VERSION);
                } finally {
                    path.trimTo(len);
                }

                // A writer of the downgrade start leaves it that way, its composite records included.
                execute("INSERT INTO t SELECT cast(x AS int) + 500_000 i, rnd_str(5, 16, 2) s," +
                        " timestamp_sequence('2024-01-04', 1_000_000L) ts FROM long_sequence(10)");
                drainWalQueue();
                final String recordsBefore = compositeGeometryRecords(token);
                execute("INSERT INTO t SELECT cast(x AS int) + 600_000 i, rnd_str(5, 16, 2) s," +
                        " timestamp_sequence('2024-01-01T02:00:00', 1_000_000L) ts FROM long_sequence(100)");
                drainWalQueue();
                engine.releaseAllWriters();
                engine.releaseAllReaders();
                Assert.assertNotEquals("the O3 commit must publish a composite record", recordsBefore, compositeGeometryRecords(token));
                Assert.assertEquals(ColumnType.COMPOSITE_STORAGE_VERSION, metaStorageVersion(path));
                assertOlderReleaseReadsGeometry(token);
                assertQuery("select count() from t").noRandomAccess().expectSize().returns("count\n21510\n");

                // The way back up reads those records and writes GEOM records again.
                setProperty(PropertyKey.CAIRO_COMMIT_MODE_ADAPTIVE_DOWNGRADE, "false");
                engine.getTableSequencerAPI().resetForReboot(token);
                new RecoveryCoordinator(engine).recover();
                execute("INSERT INTO t SELECT cast(x AS int) + 700_000 i, rnd_str(5, 16, 2) s," +
                        " timestamp_sequence('2024-01-01T03:00:00', 1_000_000L) ts FROM long_sequence(100)");
                drainWalQueue();
                engine.releaseAllWriters();
                engine.releaseAllReaders();
                assertOlderReleaseReadsGeometry(token);
                assertQuery("select count() from t").noRandomAccess().expectSize().returns("count\n21610\n");
                assertQuery("select count() from t where i > 600_000").noRandomAccess().expectSize().returns("count\n200\n");
            }
        });
    }

    @Test
    public void testDowngradeStartRemovesLeftoverTrailers() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        assertMemoryLeak(() -> {
            execute(NON_WAL_TABLE);
            execute("insert into t values ('2024-09-01T00:00:00.000000Z', 1)");
            // Three _cv commits of one size: the third reuses the start of the file and leaves the trailer of
            // the first behind, outside both areas the header names. An older release that later ends an area
            // right before it would make this release read that area as torn.
            execute("update t set v = 10");
            execute("update t set v = 11");
            execute("update t set v = 12");
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            final TableToken token = engine.verifyTableName("t");
            try (Path path = new Path()) {
                tablePath(path, token);
                Assert.assertEquals(ColumnType.DOWNGRADE_LOCKED_STORAGE_VERSION, metaStorageVersion(path));
                Assert.assertTrue(cvLiveAreaHasTrailer(path));
                Assert.assertEquals("the fixture must leave one trailer outside the two named areas", 3, cvMagicCount(path));

                downgradeStart(token);
                Assert.assertEquals(ColumnType.VERSION, metaStorageVersion(path));
                Assert.assertEquals("the downgrade start must remove every _cv trailer, named or not", 0, cvMagicCount(path));
                assertOlderReleaseOpens(path);
                assertQuery("t").timestamp("ts").expectSize().returns("ts\tv\n2024-09-01T00:00:00.000000Z\t12\n");
            }
        });
    }

    @Test
    public void testDowngradeStartSkipsWhatItCannotUnlock() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        assertMemoryLeak(() -> {
            // Healthy, without _meta, with a _meta too short to hold a version and without _cv.
            for (String table : new String[]{"t", "no_meta", "short_meta", "no_cv"}) {
                execute(NON_WAL_TABLE.replace("table t", "table " + table));
                execute("insert into " + table + " values ('2024-09-01T00:00:00.000000Z', 1)");
                execute("alter table " + table + " add column s symbol");
            }
            // Never changed, so _cv holds no area: as the writer leaves it, and cut to the header, as created.
            for (String table : new String[]{"bare_cv", "fresh_cv"}) {
                execute(NON_WAL_TABLE.replace("table t", "table " + table));
                execute("insert into " + table + " values ('2024-09-01T00:00:00.000000Z', 1)");
            }
            // A view has no _meta at all.
            execute("create view vw as (select * from t)");
            engine.releaseAllWriters();
            engine.releaseAllReaders();

            final FilesFacade ff = configuration.getFilesFacade();
            try (Path path = new Path()) {
                tablePath(path, engine.verifyTableName("no_meta")).concat(TableUtils.META_FILE_NAME);
                Assert.assertTrue(ff.removeQuiet(path.$()));

                tablePath(path, engine.verifyTableName("short_meta")).concat(TableUtils.META_FILE_NAME);
                long fd = TableUtils.openRW(ff, path.$(), LOG, configuration.getWriterFileOpenOpts());
                try {
                    Assert.assertTrue(ff.truncate(fd, TableUtils.META_OFFSET_VERSION + 2));
                } finally {
                    ff.close(fd);
                }

                tablePath(path, engine.verifyTableName("no_cv")).concat(TableUtils.COLUMN_VERSION_FILE_NAME);
                Assert.assertTrue(ff.removeQuiet(path.$()));

                tablePath(path, engine.verifyTableName("fresh_cv")).concat(TableUtils.COLUMN_VERSION_FILE_NAME);
                fd = TableUtils.openRW(ff, path.$(), LOG, configuration.getWriterFileOpenOpts());
                try {
                    Assert.assertTrue(ff.length(fd) >= ColumnVersionReader.HEADER_SIZE);
                    Assert.assertTrue(ff.truncate(fd, ColumnVersionReader.HEADER_SIZE));
                } finally {
                    ff.close(fd);
                }

                for (String table : new String[]{"bare_cv", "fresh_cv"}) {
                    tablePath(path, engine.verifyTableName(table));
                    Assert.assertEquals(table, ColumnType.DOWNGRADE_LOCKED_STORAGE_VERSION, metaStorageVersion(path));
                    Assert.assertEquals(table, 0, cvMagicCount(path));
                }

                downgradeStart(engine.verifyTableName("t"));

                // The start leaves the damaged tables to their writers and unlocks the rest.
                tablePath(path, engine.verifyTableName("no_meta")).concat(TableUtils.META_FILE_NAME);
                Assert.assertFalse("the start must not create a _meta", ff.exists(path.$()));
                tablePath(path, engine.verifyTableName("short_meta")).concat(TableUtils.META_FILE_NAME);
                Assert.assertEquals(TableUtils.META_OFFSET_VERSION + 2, ff.length(path.$()));
                for (String table : new String[]{"t", "no_cv", "bare_cv", "fresh_cv"}) {
                    tablePath(path, engine.verifyTableName(table));
                    Assert.assertEquals(table, ColumnType.VERSION, metaStorageVersion(path));
                    assertOlderReleaseOpens(path);
                }
                tablePath(path, engine.verifyTableName("fresh_cv")).concat(TableUtils.COLUMN_VERSION_FILE_NAME);
                Assert.assertEquals(ColumnVersionReader.HEADER_SIZE, ff.length(path.$()));
                tablePath(path, engine.verifyTableName("no_cv")).concat(TableUtils.COLUMN_VERSION_FILE_NAME);
                Assert.assertFalse("the start must not create a _cv", ff.exists(path.$()));
                tablePath(path, engine.verifyTableName("t"));
                Assert.assertEquals(0, cvMagicCount(path));
                assertQuery("select count() from t").noRandomAccess().expectSize().returns("count\n1\n");
                assertQuery("select count() from bare_cv").noRandomAccess().expectSize().returns("count\n1\n");
                assertQuery("select count() from fresh_cv").noRandomAccess().expectSize().returns("count\n1\n");
            }
        });
    }

    @Test
    public void testDowngradeStartUnlocksNonWalTableAfterNosync() throws Exception {
        assertLockedThenUnlocked(NON_WAL_TABLE, "nosync");
    }

    @Test
    public void testDowngradeStartUnlocksNonWalTableAfterSync() throws Exception {
        assertLockedThenUnlocked(NON_WAL_TABLE, "sync");
    }

    @Test
    public void testDowngradeStartUnlocksWalTableAfterAdaptive() throws Exception {
        assertLockedThenUnlocked(WAL_TABLE, "adaptive");
    }

    @Test
    public void testDowngradeStartUnlocksWalTableAfterNosync() throws Exception {
        assertLockedThenUnlocked(WAL_TABLE, "nosync");
    }

    @Test
    public void testDowngradeWriterKeepsLockTheStartDidNotRemove() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        assertMemoryLeak(() -> {
            execute(WAL_TABLE);
            execute("insert into t values ('2024-09-01T00:00:00.000000Z', 1)");
            execute("alter table t add column s symbol");
            drainWalQueue();
            engine.releaseAllWriters();
            final TableToken token = engine.verifyTableName("t");
            try (Path path = new Path()) {
                tablePath(path, token);
                Assert.assertEquals(ColumnType.DOWNGRADE_LOCKED_STORAGE_VERSION, metaStorageVersion(path));

                // The setting without its start: the unlock pass did not run, so the _cv area the writer does
                // not rewrite still holds a trailer, and the writer must not unlock the table on its own.
                setProperty(PropertyKey.CAIRO_COMMIT_MODE_ADAPTIVE_DOWNGRADE, "true");
                execute("alter table t add column u int");
                execute("insert into t values ('2024-09-02T00:00:00.000000Z', 2, 'a', 3)");
                drainWalQueue();
                engine.releaseAllWriters();
                Assert.assertEquals(ColumnType.DOWNGRADE_LOCKED_STORAGE_VERSION, metaStorageVersion(path));
                Assert.assertFalse("a commit of a downgrade start must not store a _cv trailer", cvLiveAreaHasTrailer(path));
                Assert.assertTrue("the other _cv area keeps its trailer until a downgrade start", cvAnyAreaHasTrailer(path));
                assertOlderReleaseRefuses(path);
                assertQuery("select count() from t").noRandomAccess().expectSize().returns("count\n2\n");
            }
        });
    }

    @Test
    public void testNosyncLocks() throws Exception {
        assertCommitModeLocks("nosync");
    }

    @Test
    public void testStaleTxnWriterStampDoesNotLeaveWriterInTransactionOnConvertToParquet() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, s symbol index, k long, v long) timestamp(ts) partition by day wal dedup upsert keys(ts, k)");
            execute("""
                    insert into t values
                    ('2024-09-01T00:00:00.000000Z', 'a', 2, 1),
                    ('2024-09-01T00:00:00.000000Z', 'b', 1, 2),
                    ('2024-09-02T00:00:00.000000Z', 'c', 1, 3)
                    """);
            drainWalQueue();
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            final TableToken token = engine.verifyTableName("t");
            assertDedupSortedBits(token, "11");

            // Downgrade, simulate a commit on 4.0-4.2.2 (stale writer stamp while bit 57 stays set), then upgrade back.
            downgradeStart(token);
            corruptActiveTxnWriterStamp(token, 0);
            setProperty(PropertyKey.CAIRO_COMMIT_MODE_ADAPTIVE_DOWNGRADE, "false");
            engine.releaseAllWriters();
            engine.releaseAllReaders();

            // Hold a reader open across the healing commit to verify it reloads the cleared bit 57.
            try (TableReader reader = engine.getReader(token)) {
                Assert.assertFalse(reader.getTxFile().isPartitionDedupSorted(0));
                Assert.assertFalse(reader.getTxFile().isPartitionDedupSorted(1));

                execute("alter table t convert partition to parquet list '2024-09-01'");
                drainWalQueue();
                Assert.assertFalse("table must not suspend on CONVERT PARTITION TO PARQUET", engine.getTableSequencerAPI().isSuspended(token));

                reader.reload();
                Assert.assertTrue(reader.getTxFile().isPartitionParquet(0));
                Assert.assertFalse(reader.getTxFile().isPartitionDedupSorted(1));
            }
            assertQuery("t").timestamp("ts").expectSize().returns("""
                    ts\ts\tk\tv
                    2024-09-01T00:00:00.000000Z\tb\t1\t2
                    2024-09-01T00:00:00.000000Z\ta\t2\t1
                    2024-09-02T00:00:00.000000Z\tc\t1\t3
                    """);
        });
    }

    @Test
    public void testStaleTxnWriterStampDoesNotLeaveWriterInTransactionOnDropIndex() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, s symbol index, k long, v long) timestamp(ts) partition by day wal dedup upsert keys(ts, k)");
            execute("""
                    insert into t values
                    ('2024-09-01T00:00:00.000000Z', 'a', 2, 1),
                    ('2024-09-01T00:00:00.000000Z', 'b', 1, 2),
                    ('2024-09-02T00:00:00.000000Z', 'c', 1, 3)
                    """);
            drainWalQueue();
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            final TableToken token = engine.verifyTableName("t");
            assertDedupSortedBits(token, "11");

            // Downgrade, simulate a commit on 4.0-4.2.2 (stale writer stamp while bit 57 stays set), then upgrade back.
            downgradeStart(token);
            corruptActiveTxnWriterStamp(token, 0);
            setProperty(PropertyKey.CAIRO_COMMIT_MODE_ADAPTIVE_DOWNGRADE, "false");
            engine.releaseAllWriters();
            engine.releaseAllReaders();

            try (TableReader reader = engine.getReader(token)) {
                Assert.assertFalse(reader.getTxFile().isPartitionDedupSorted(0));
                Assert.assertFalse(reader.getTxFile().isPartitionDedupSorted(1));

                execute("alter table t alter column s drop index");
                drainWalQueue();
                Assert.assertFalse("table must not suspend on DROP INDEX", engine.getTableSequencerAPI().isSuspended(token));

                reader.reload();
                Assert.assertFalse(reader.getMetadata().isColumnIndexed(reader.getMetadata().getColumnIndex("s")));
                Assert.assertFalse(reader.getTxFile().isPartitionDedupSorted(0));
                Assert.assertFalse(reader.getTxFile().isPartitionDedupSorted(1));
            }
            assertQuery("t").timestamp("ts").expectSize().returns("""
                    ts\ts\tk\tv
                    2024-09-01T00:00:00.000000Z\tb\t1\t2
                    2024-09-01T00:00:00.000000Z\ta\t2\t1
                    2024-09-02T00:00:00.000000Z\tc\t1\t3
                    """);
        });
    }

    @Test
    public void testStaleTxnWriterStampDoesNotLeaveWriterInTransactionOnOpen() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, k long, v long) timestamp(ts) partition by day wal dedup upsert keys(ts, k)");
            execute("insert into t values ('2024-09-01T00:00:00.000000Z', 1, 1), ('2024-09-02T00:00:00.000000Z', 1, 2)");
            drainWalQueue();
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            final TableToken token = engine.verifyTableName("t");
            assertDedupSortedBits(token, "11");

            downgradeStart(token);
            corruptActiveTxnWriterStamp(token, 0);
            setProperty(PropertyKey.CAIRO_COMMIT_MODE_ADAPTIVE_DOWNGRADE, "false");
            engine.releaseAllWriters();
            engine.releaseAllReaders();

            final long rollbacksBefore = engine.getMetrics().tableWriterMetrics().getRollbackCount();
            try (TableWriter writer = getWriter(token)) {
                Assert.assertFalse("reopened writer must not appear inTransaction", writer.inTransaction());
            }
            Assert.assertEquals(
                    "returning an unused writer to the pool must not trigger a rollback",
                    rollbacksBefore,
                    engine.getMetrics().tableWriterMetrics().getRollbackCount()
            );
        });
    }

    @Test
    public void testStorageVersionMarkers() {
        Assert.assertEquals(ColumnType.VERSION, ColumnType.storageVersion(false, false, false));
        Assert.assertEquals(ColumnType.COMPOSITE_STORAGE_VERSION, ColumnType.storageVersion(true, false, false));
        Assert.assertEquals(ColumnType.DOWNGRADE_LOCKED_STORAGE_VERSION, ColumnType.storageVersion(false, false, true));
        Assert.assertEquals(ColumnType.DOWNGRADE_LOCKED_COMPOSITE_STORAGE_VERSION, ColumnType.storageVersion(true, false, true));
        Assert.assertEquals(ColumnType.DELTA_STORAGE_VERSION, ColumnType.storageVersion(false, true, false));
        Assert.assertEquals(ColumnType.DELTA_STORAGE_VERSION, ColumnType.storageVersion(true, true, false));
        Assert.assertEquals(ColumnType.DOWNGRADE_LOCKED_DELTA_STORAGE_VERSION, ColumnType.storageVersion(false, true, true));
        Assert.assertEquals(ColumnType.DOWNGRADE_LOCKED_DELTA_STORAGE_VERSION, ColumnType.storageVersion(true, true, true));
        Assert.assertEquals(ColumnType.MAX_STORAGE_VERSION, ColumnType.DOWNGRADE_LOCKED_DELTA_STORAGE_VERSION);
        for (int v = ColumnType.VERSION; v <= ColumnType.MAX_STORAGE_VERSION; v++) {
            final boolean composite = ColumnType.isCompositeStorageVersion(v);
            final boolean delta = ColumnType.isDeltaStorageVersion(v);
            final boolean locked = ColumnType.isDowngradeLockedStorageVersion(v);
            if (v == ColumnType.VERSION || v >= ColumnType.COMPOSITE_STORAGE_VERSION) {
                Assert.assertEquals(v, ColumnType.storageVersion(composite, delta, locked));
            } else {
                // Migration-step numbers in between carry no marker.
                Assert.assertFalse(composite);
                Assert.assertFalse(delta);
                Assert.assertFalse(locked);
            }
        }
    }

    @Test
    public void testSyncLocks() throws Exception {
        assertCommitModeLocks("sync");
    }

    /**
     * The exact-match check a release before 10.1 runs on open, and the range check 10.1 runs: both must accept
     * the table.
     */
    private static void assertOlderReleaseOpens(Path tablePath) {
        final int len = tablePath.size();
        try (MemoryMR mem = Vm.getCMRInstance()) {
            tablePath.concat(TableUtils.META_FILE_NAME);
            mem.smallFile(configuration.getFilesFacade(), tablePath.$(), MemoryTag.MMAP_DEFAULT);
            TableUtils.validateMetaVersion(tablePath.$(), mem, TableUtils.META_OFFSET_VERSION, ColumnType.VERSION);
            TableUtils.validateMetaVersion(tablePath.$(), mem, TableUtils.META_OFFSET_VERSION, ColumnType.VERSION, ColumnType.COMPOSITE_STORAGE_VERSION);
        } finally {
            tablePath.trimTo(len);
        }
    }

    /**
     * Reads the table's geometry by the rule of 10.2.0 ({@link #assertOlderReleaseReadsGeometryRecord}): the current
     * record of every composite partition, and the record at offset 0 of every {@code _geometry} file in every
     * partition directory. 10.2.0's purge of a retired generation reads that record for the txn the generation became
     * current at, which must precede any later retirement; a record there that does not verify lets it delete the
     * file without asking whether a reader or a save point still holds the generation.
     */
    private static void assertOlderReleaseReadsGeometry(TableToken token) throws IOException {
        int compositeCount = 0;
        try (TableReader reader = engine.getReader(token); Path path = new Path()) {
            final TxReader txFile = reader.getTxFile();
            for (int i = 0, n = reader.getPartitionCount(); i < n; i++) {
                for (int generation = 0; generation < GEOMETRY_GENERATION_COUNT; generation++) {
                    final ByteBuffer file = geometryFile(reader, token, path, i, generation);
                    if (file != null) {
                        final String recordName = path + " at offset 0";
                        assertOlderReleaseReadsGeometryRecord(file, 0, recordName);
                        Assert.assertTrue(
                                "writer txn of " + recordName,
                                file.getLong(PartitionGeometryFile.HEADER_OFFSET_WRITER_TXN_64) <= txFile.getTxn()
                        );
                    }
                }
                if (!txFile.isPartitionComposite(i)) {
                    continue;
                }
                compositeCount++;
                final long ref = txFile.getGeometryRef(i);
                final ByteBuffer file = geometryFile(reader, token, path, i, TxReader.geometryGeneration(ref));
                Assert.assertNotNull(file);
                final int offset = (int) TxReader.geometryOffset(ref);
                Assert.assertEquals(txFile.getPartitionSize(i), assertOlderReleaseReadsGeometryRecord(file, offset, path + " at offset " + offset));
                Assert.assertEquals(txFile.getPartitionSize(i), file.getLong(offset + PartitionGeometryFile.HEADER_OFFSET_LIVE_ROWS_64));
            }
        }
        Assert.assertTrue("no composite partition to check", compositeCount > 0);
    }

    /**
     * Reads the record at {@code offset} of {@code file} by the rule of 4.1.x-4.2.2, which knows only the base
     * {@code GEOM} record format: magic {@link PartitionGeometryFile#MAGIC}, pieces of
     * {@link PartitionGeometryFile#PIECE_SIZE} bytes and a checksum over that layout. Returns the sum of the
     * pieces' row counts.
     */
    private static long assertOlderReleaseReadsGeometryRecord(ByteBuffer file, int offset, String recordName) {
        final int magic = file.getInt(offset + PartitionGeometryFile.HEADER_OFFSET_MAGIC_32);
        Assert.assertEquals("magic of " + recordName, PartitionGeometryFile.MAGIC, magic);
        final int pieceCount = file.getInt(offset + PartitionGeometryFile.HEADER_OFFSET_PIECE_COUNT_32);
        Assert.assertTrue(pieceCount > 0 && pieceCount <= 1 << 20);
        final int piecesLo = offset + PartitionGeometryFile.HEADER_SIZE;
        final int recordHi = piecesLo + pieceCount * PartitionGeometryFile.PIECE_SIZE;
        Assert.assertTrue(recordHi <= file.limit());
        long h = 0xcbf29ce484222325L;
        h = mix(h, magic);
        h = mix(h, pieceCount);
        h = mix(h, file.getLong(offset + PartitionGeometryFile.HEADER_OFFSET_WRITER_TXN_64));
        h = mix(h, file.getLong(offset + PartitionGeometryFile.HEADER_OFFSET_PHYSICAL_ROWS_64));
        h = mix(h, file.getLong(offset + PartitionGeometryFile.HEADER_OFFSET_LIVE_ROWS_64));
        h = mix(h, file.getLong(offset + PartitionGeometryFile.HEADER_OFFSET_LAST_WRITE_MICROS_64));
        h = mix(h, file.getLong(offset + PartitionGeometryFile.HEADER_OFFSET_SEQ_TXN_64));
        long rowCount = 0;
        for (int p = piecesLo; p < recordHi; p += Long.BYTES) {
            h = mix(h, file.getLong(p));
            if ((p - piecesLo) % PartitionGeometryFile.PIECE_SIZE == PartitionGeometryFile.PIECE_OFFSET_ROW_COUNT_64) {
                rowCount += file.getLong(p);
            }
        }
        Assert.assertEquals("checksum of " + recordName, file.getLong(offset + PartitionGeometryFile.HEADER_OFFSET_CHECKSUM_64), h);
        return rowCount;
    }

    /**
     * The exact-match check a release before 10.1 runs on open, and the range check 10.1 runs, which accepts
     * at most {@link ColumnType#COMPOSITE_STORAGE_VERSION}: both must refuse the table.
     */
    private static void assertOlderReleaseRefuses(Path tablePath) {
        final int len = tablePath.size();
        try (MemoryMR mem = Vm.getCMRInstance()) {
            tablePath.concat(TableUtils.META_FILE_NAME);
            mem.smallFile(configuration.getFilesFacade(), tablePath.$(), MemoryTag.MMAP_DEFAULT);
            try {
                TableUtils.validateMetaVersion(tablePath.$(), mem, TableUtils.META_OFFSET_VERSION, ColumnType.VERSION);
                Assert.fail("a release that only knows ColumnType.VERSION opens a downgrade-locked table");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "metadata version does not match runtime version");
            }
            try {
                TableUtils.validateMetaVersion(tablePath.$(), mem, TableUtils.META_OFFSET_VERSION, ColumnType.VERSION, ColumnType.COMPOSITE_STORAGE_VERSION);
                Assert.fail("a release that knows composite partitions but no _cv trailer opens a downgrade-locked table");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "metadata version does not match runtime version");
            }
        } finally {
            tablePath.trimTo(len);
        }
    }

    private static void assertDedupSortedBits(TableToken token, String expected) {
        try (TableReader reader = engine.getReader(token)) {
            final StringBuilder actual = new StringBuilder();
            for (int i = 0, n = reader.getPartitionCount(); i < n; i++) {
                actual.append(reader.getTxFile().isPartitionDedupSorted(i) ? '1' : '0');
            }
            Assert.assertEquals(expected, actual.toString());
        }
    }

    /**
     * The format and the location of each composite partition's current geometry record, as {@code _txn} names it.
     */
    private static String compositeGeometryRecords(TableToken token) throws IOException {
        final StringBuilder sink = new StringBuilder();
        try (TableReader reader = engine.getReader(token); Path path = new Path()) {
            final TxReader txFile = reader.getTxFile();
            for (int i = 0, n = reader.getPartitionCount(); i < n; i++) {
                if (txFile.isPartitionComposite(i)) {
                    final long ref = txFile.getGeometryRef(i);
                    final int magic = geometryFile(reader, token, path, i, TxReader.geometryGeneration(ref)).getInt((int) TxReader.geometryOffset(ref));
                    sink.append(magic == PartitionGeometryFile.MAGIC ? "GEOM" : Integer.toHexString(magic))
                            .append('@').append(TxReader.geometryGeneration(ref)).append(':').append(TxReader.geometryOffset(ref)).append(' ');
                }
            }
        }
        return sink.toString();
    }

    /**
     * Overwrites the active A/B slot's base-header writer stamp in {@code _txn} with {@code stampValue}
     * (simulating a commit by an older binary that did not update the stamp, or by a newer unknown version).
     */
    private static void corruptActiveTxnWriterStamp(TableToken token, int stampValue) {
        writeActiveTxnWriterStamp(token, txn -> stampValue);
    }

    private static boolean cvAreaHasTrailer(FilesFacade ff, long fd, Path path, long tempMem8b, int offsetField, int sizeField) {
        final long offset = TableUtils.readLongOrFail(ff, fd, offsetField, tempMem8b, path.$());
        final long size = TableUtils.readLongOrFail(ff, fd, sizeField, tempMem8b, path.$());
        if (offset < ColumnVersionReader.HEADER_SIZE || offset + size + TableUtils.CV_CHECKSUM_TRAILER_SIZE > ff.length(fd)) {
            return false;
        }
        return TableUtils.readLongOrFail(ff, fd, offset + size, tempMem8b, path.$()) == TableUtils.CV_CHECKSUM_MAGIC;
    }

    private static boolean cvAnyAreaHasTrailer(Path tablePath) {
        return cvHasTrailer(tablePath, true);
    }

    private static boolean cvHasTrailer(Path tablePath, boolean anyArea) {
        final FilesFacade ff = configuration.getFilesFacade();
        final int len = tablePath.size();
        final long tempMem8b = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
        try {
            tablePath.concat(TableUtils.COLUMN_VERSION_FILE_NAME);
            final long fd = TableUtils.openRO(ff, tablePath.$(), LOG);
            try {
                final long version = TableUtils.readLongOrFail(ff, fd, ColumnVersionReader.OFFSET_VERSION_64, tempMem8b, tablePath.$());
                final boolean liveIsA = (version & 1L) == 0L;
                final boolean a = cvAreaHasTrailer(ff, fd, tablePath, tempMem8b, ColumnVersionReader.OFFSET_OFFSET_A_64, ColumnVersionReader.OFFSET_SIZE_A_64);
                final boolean b = cvAreaHasTrailer(ff, fd, tablePath, tempMem8b, ColumnVersionReader.OFFSET_OFFSET_B_64, ColumnVersionReader.OFFSET_SIZE_B_64);
                return anyArea ? (a || b) : (liveIsA ? a : b);
            } finally {
                ff.close(fd);
            }
        } finally {
            Unsafe.free(tempMem8b, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            tablePath.trimTo(len);
        }
    }

    private static boolean cvLiveAreaHasTrailer(Path tablePath) {
        return cvHasTrailer(tablePath, false);
    }

    /**
     * How many times the trailer magic occurs in {@code _cv} past the header, in the named areas or not. The
     * tables of this test hold no column version data that reads as the magic.
     */
    private static int cvMagicCount(Path tablePath) {
        final FilesFacade ff = configuration.getFilesFacade();
        final int len = tablePath.size();
        final long tempMem8b = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
        try {
            tablePath.concat(TableUtils.COLUMN_VERSION_FILE_NAME);
            final long fd = TableUtils.openRO(ff, tablePath.$(), LOG);
            try {
                int count = 0;
                for (long offset = ColumnVersionReader.HEADER_SIZE, n = ff.length(fd); offset + Long.BYTES <= n; offset += Long.BYTES) {
                    if (TableUtils.readLongOrFail(ff, fd, offset, tempMem8b, tablePath.$()) == TableUtils.CV_CHECKSUM_MAGIC) {
                        count++;
                    }
                }
                return count;
            } finally {
                ff.close(fd);
            }
        } finally {
            Unsafe.free(tempMem8b, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            tablePath.trimTo(len);
        }
    }

    /**
     * How many words of the data of the two areas the {@code _cv} header names read as the trailer magic.
     */
    private static int cvMagicCountInNamedData(Path tablePath) {
        final FilesFacade ff = configuration.getFilesFacade();
        final int len = tablePath.size();
        final long tempMem8b = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
        try {
            tablePath.concat(TableUtils.COLUMN_VERSION_FILE_NAME);
            final long fd = TableUtils.openRO(ff, tablePath.$(), LOG);
            try {
                int count = 0;
                final int[] fields = {
                        ColumnVersionReader.OFFSET_OFFSET_A_64, ColumnVersionReader.OFFSET_SIZE_A_64,
                        ColumnVersionReader.OFFSET_OFFSET_B_64, ColumnVersionReader.OFFSET_SIZE_B_64
                };
                for (int i = 0; i < fields.length; i += 2) {
                    final long offset = TableUtils.readLongOrFail(ff, fd, fields[i], tempMem8b, tablePath.$());
                    final long size = TableUtils.readLongOrFail(ff, fd, fields[i + 1], tempMem8b, tablePath.$());
                    Assert.assertTrue("the header must name two written areas", offset >= ColumnVersionReader.HEADER_SIZE && size > 0);
                    for (long o = offset; o < offset + size; o += Long.BYTES) {
                        if (TableUtils.readLongOrFail(ff, fd, o, tempMem8b, tablePath.$()) == TableUtils.CV_CHECKSUM_MAGIC) {
                            count++;
                        }
                    }
                }
                return count;
            } finally {
                ff.close(fd);
            }
        } finally {
            Unsafe.free(tempMem8b, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            tablePath.trimTo(len);
        }
    }

    /**
     * {@code _geometry.<generation>} of partition {@code partitionIndex}, or null when its directory has no such file.
     * Leaves {@code path} at the file.
     */
    private static ByteBuffer geometryFile(TableReader reader, TableToken token, Path path, int partitionIndex, int generation) throws IOException {
        geometryFilePath(reader, token, path, partitionIndex, generation);
        final java.nio.file.Path file = Paths.get(path.toString());
        if (!Files.exists(file)) {
            return null;
        }
        return ByteBuffer.wrap(Files.readAllBytes(file)).order(ByteOrder.LITTLE_ENDIAN);
    }

    private static void geometryFilePath(TableReader reader, TableToken token, Path path, int partitionIndex, int generation) {
        final TxReader txFile = reader.getTxFile();
        TableUtils.setPathForNativePartition(
                tablePath(path, token),
                reader.getMetadata().getTimestampType(),
                reader.getPartitionedBy(),
                txFile.getPartitionTimestampByIndex(partitionIndex),
                txFile.getPartitionNameTxn(partitionIndex)
        );
        path.concat(TableUtils.PARTITION_GEOMETRY_FILE_NAME).put('.').put(generation);
    }

    private static int metaStorageVersion(Path tablePath) {
        final int len = tablePath.size();
        try (MemoryMR mem = Vm.getCMRInstance()) {
            tablePath.concat(TableUtils.META_FILE_NAME);
            mem.smallFile(configuration.getFilesFacade(), tablePath.$(), MemoryTag.MMAP_DEFAULT);
            return mem.getInt(TableUtils.META_OFFSET_VERSION);
        } finally {
            tablePath.trimTo(len);
        }
    }

    // The step of the geometry record checksum.
    private static long mix(long h, long v) {
        h ^= v;
        h *= 0x100000001b3L;
        return h;
    }

    /**
     * The {@code _pm} of the first partition, as {@code _txn} names it.
     */
    private static Path parquetMetadataPath(Path path, TableToken token) {
        try (TableReader reader = engine.getReader(token)) {
            TableUtils.setPathForParquetPartitionMetadata(
                    tablePath(path, token),
                    reader.getMetadata().getTimestampType(),
                    reader.getPartitionedBy(),
                    reader.getTxFile().getPartitionTimestampByIndex(0),
                    reader.getTxFile().getPartitionNameTxn(0)
            );
            return path;
        }
    }

    private static long parquetPartitionNameTxn(TableToken token) {
        try (TableReader reader = engine.getReader(token)) {
            Assert.assertTrue(reader.getTxFile().isPartitionParquet(0));
            return reader.getTxFile().getPartitionNameTxn(0);
        }
    }

    /**
     * Parses the first partition's {@code _pm} footer using 4.2.0-4.2.2 section-walking rules:
     * only {@code SEQ_TXN} (bit 0), {@code SCRATCHPAD} (bit 1), and {@code INDEX_ROW_MAP} (bit 32)
     * are known, and unknown optional bit 3 ({@code DEDUP_SORT_VERSION}) is ignored.
     */
    private static String readPmIndexRowMapAsOlderRelease(TableToken token) throws IOException {
        final long parquetFileSize;
        try (TableReader reader = engine.getReader(token); Path path = new Path()) {
            parquetFileSize = reader.getTxFile().getPartitionParquetFileSize(0);
            parquetMetadataPath(path, token);
            final ByteBuffer pm = ByteBuffer.wrap(Files.readAllBytes(Paths.get(path.toString()))).order(ByteOrder.LITTLE_ENDIAN);
            int size = (int) pm.getLong(0);
            while (true) {
                final int footerLen = pm.getInt(size - Integer.BYTES);
                final int footer = size - Integer.BYTES - footerLen;
                if (pm.getLong(footer) + pm.getInt(footer + 8) + 8 == parquetFileSize) {
                    final int rgCount = pm.getInt(footer + 12);
                    final long flags = pm.getLong(footer + 32);
                    Assert.assertTrue((flags & PM_INDEX_ROW_MAP_BIT) != 0);
                    int cursor = footer + 40 + rgCount * 4;
                    if ((flags & 1L) != 0) {
                        cursor += 8; // SEQ_TXN
                    }
                    if ((flags & 2L) != 0) {
                        final int entryCount = pm.getInt(cursor);
                        cursor += 4;
                        for (int e = 0; e < entryCount; e++) {
                            final int len = pm.getInt(cursor + 4);
                            cursor += 8 + len;
                        }
                    }
                    final long indexRowCount = pm.getLong(cursor);
                    cursor += 8;
                    final StringBuilder sink = new StringBuilder().append(indexRowCount).append(':');
                    for (int i = 0; i < rgCount; i++) {
                        sink.append(' ').append(pm.getLong(cursor));
                        cursor += 8;
                    }
                    final int crcOffset = footer + footerLen - Integer.BYTES;
                    // Both Rust forward walking (cursor == crcOffset) AND Java backward offset
                    // (crcOffset - indexRowMapSize) must land on the exact same INDEX_ROW_MAP bytes!
                    Assert.assertEquals("INDEX_ROW_MAP must sit immediately before CRC", crcOffset, cursor);
                    return sink.toString();
                }
                final int prevSize = (int) pm.getLong(footer + 24);
                Assert.assertTrue("no _pm footer names the parquet file size", prevSize > 0 && prevSize < size);
                size = prevSize;
            }
        }
    }

    /**
     * The index row count and the first index row of each row group, as the first partition's {@code _pm} holds them.
     */
    private static String pmIndexRowMap(TableToken token) {
        try (TableReader reader = engine.getReader(token)) {
            reader.openPartition(0);
            final ParquetMetaFileReader pm = reader.getAndInitParquetPartitionDecoder(0).metadata();
            Assert.assertTrue(pm.hasIndexRowMap());
            final StringBuilder sink = new StringBuilder().append(pm.getIndexRowCount()).append(':');
            long rowGroupStartRow = 0;
            for (int i = 0, n = pm.getRowGroupCount(); i < n; i++) {
                sink.append(' ').append(pm.getRowGroupIndexRowLo(i, rowGroupStartRow));
                rowGroupStartRow += pm.getRowGroupSize(i);
            }
            return sink.toString();
        }
    }

    /**
     * The dedup sort and index row map flags of the {@code _pm} footer that describes the first partition's parquet
     * file, found as a reader finds it: the footer chain is walked back from the committed size until a footer names
     * that parquet file size.
     */
    private static long pmSectionFlags(TableToken token) throws IOException {
        final long parquetFileSize;
        try (TableReader reader = engine.getReader(token); Path path = new Path()) {
            parquetFileSize = reader.getTxFile().getPartitionParquetFileSize(0);
            parquetMetadataPath(path, token);
            final ByteBuffer pm = ByteBuffer.wrap(Files.readAllBytes(Paths.get(path.toString()))).order(ByteOrder.LITTLE_ENDIAN);
            int size = (int) pm.getLong(0);
            while (true) {
                final int footer = size - Integer.BYTES - pm.getInt(size - Integer.BYTES);
                if (pm.getLong(footer) + pm.getInt(footer + 8) + 8 == parquetFileSize) {
                    return pm.getLong(footer + 32) & (PM_SCRATCHPAD_BIT | PM_INDEX_ROW_MAP_BIT);
                }
                final int prevSize = (int) pm.getLong(footer + 24);
                Assert.assertTrue("no _pm footer names the parquet file size", prevSize > 0 && prevSize < size);
                size = prevSize;
            }
        }
    }

    /**
     * Overwrites the active A/B slot's base-header writer stamp in {@code _txn} with the one a binary of
     * {@code writerVersion} publishes the slot's record under.
     */
    private static void stampActiveTxnWriterVersion(TableToken token, int writerVersion) {
        writeActiveTxnWriterStamp(token, txn -> TableUtils.txnWriterVersionStamp(txn, writerVersion));
    }

    private static Path tablePath(Path path, TableToken token) {
        return path.of(configuration.getDbRoot()).concat(token);
    }

    private static void writeActiveTxnWriterStamp(TableToken token, LongToIntFunction stampOfTxn) {
        final FilesFacade ff = configuration.getFilesFacade();
        final long tempMem8b = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
        try (Path path = new Path()) {
            tablePath(path, token).concat(TableUtils.TXN_FILE_NAME);
            final long fd = TableUtils.openRW(ff, path.$(), LOG, configuration.getWriterFileOpenOpts());
            try {
                // The version of the live record is its txn.
                final long version = TableUtils.readLongOrFail(ff, fd, TableUtils.TX_BASE_OFFSET_VERSION_64, tempMem8b, path.$());
                final long stampOffset = (version & 1L) == 0L
                        ? TableUtils.TX_BASE_OFFSET_WRITER_STAMP_A_32
                        : TableUtils.TX_BASE_OFFSET_WRITER_STAMP_B_32;
                TableUtils.writeIntOrFail(ff, fd, stampOffset, stampOfTxn.applyAsInt(version), tempMem8b, path);
            } finally {
                ff.close(fd);
            }
        } finally {
            Unsafe.free(tempMem8b, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private void assertCommitModeLocks(String commitMode) throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, commitMode);
        assertMemoryLeak(() -> {
            execute(WAL_TABLE);
            execute("insert into t values ('2024-09-01T00:00:00.000000Z', 1)");
            execute("alter table t add column s symbol");
            execute("insert into t values ('2024-09-02T00:00:00.000000Z', 2, 'a')");
            drainWalQueue();
            engine.releaseAllWriters();
            try (Path path = new Path()) {
                tablePath(path, engine.verifyTableName("t"));
                Assert.assertEquals(ColumnType.DOWNGRADE_LOCKED_STORAGE_VERSION, metaStorageVersion(path));
                Assert.assertTrue("a commit must store a _cv trailer under " + commitMode, cvLiveAreaHasTrailer(path));
                assertOlderReleaseRefuses(path);
            }
        });
    }

    private void assertLockedThenUnlocked(String createTable, String commitMode) throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, commitMode);
        assertMemoryLeak(() -> {
            execute(createTable);
            execute("insert into t values ('2024-09-01T00:00:00.000000Z', 1)");
            // A column change puts a record into _cv, so the area has a size and a trailer to remove.
            execute("alter table t add column s symbol");
            execute("insert into t values ('2024-09-02T00:00:00.000000Z', 2, 'a')");
            drainWalQueue();
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            final TableToken token = engine.verifyTableName("t");

            try (Path path = new Path()) {
                tablePath(path, token);
                Assert.assertEquals(ColumnType.DOWNGRADE_LOCKED_STORAGE_VERSION, metaStorageVersion(path));
                Assert.assertTrue("a commit must store a _cv trailer", cvLiveAreaHasTrailer(path));
                assertOlderReleaseRefuses(path);

                // A start without the setting keeps the lock, in the same mode and in NOSYNC.
                engine.getTableSequencerAPI().resetForReboot(token);
                new RecoveryCoordinator(engine).recover();
                Assert.assertEquals(ColumnType.DOWNGRADE_LOCKED_STORAGE_VERSION, metaStorageVersion(path));
                setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
                engine.getTableSequencerAPI().resetForReboot(token);
                new RecoveryCoordinator(engine).recover();
                Assert.assertEquals(ColumnType.DOWNGRADE_LOCKED_STORAGE_VERSION, metaStorageVersion(path));
                Assert.assertTrue(cvLiveAreaHasTrailer(path));

                // The way down: a downgrade start removes the trailers of both areas and the lock.
                downgradeStart(token);
                Assert.assertEquals(ColumnType.VERSION, metaStorageVersion(path));
                Assert.assertFalse("the downgrade start must remove every _cv trailer", cvAnyAreaHasTrailer(path));
                assertOlderReleaseOpens(path);

                // The table is intact, and the writes of the downgrade start keep it that way.
                assertQuery("t").timestamp("ts").expectSize().returns("ts\tv\ts\n2024-09-01T00:00:00.000000Z\t1\t\n2024-09-02T00:00:00.000000Z\t2\ta\n");
                execute("alter table t add column u int");
                execute("insert into t values ('2024-09-03T00:00:00.000000Z', 3, 'b', 4)");
                drainWalQueue();
                engine.releaseAllWriters();
                Assert.assertEquals(ColumnType.VERSION, metaStorageVersion(path));
                Assert.assertFalse(cvAnyAreaHasTrailer(path));
                assertOlderReleaseOpens(path);
                assertQuery("select count() from t").noRandomAccess().expectSize().returns("count\n3\n");

                // Running again is a no-op.
                engine.releaseAllReaders();
                engine.getTableSequencerAPI().resetForReboot(token);
                new RecoveryCoordinator(engine).recover();
                Assert.assertEquals(ColumnType.VERSION, metaStorageVersion(path));
                Assert.assertFalse(cvAnyAreaHasTrailer(path));

                // The way back up: without the setting the next writer locks the table again and its commits
                // store trailers again.
                setProperty(PropertyKey.CAIRO_COMMIT_MODE_ADAPTIVE_DOWNGRADE, "false");
                setProperty(PropertyKey.CAIRO_COMMIT_MODE, commitMode);
                engine.getTableSequencerAPI().resetForReboot(token);
                new RecoveryCoordinator(engine).recover();
                Assert.assertEquals("only a writer locks a table", ColumnType.VERSION, metaStorageVersion(path));
                execute("alter table t add column w int");
                execute("insert into t values ('2024-09-04T00:00:00.000000Z', 4, 'c', 5, 6)");
                drainWalQueue();
                engine.releaseAllWriters();
                Assert.assertEquals(ColumnType.DOWNGRADE_LOCKED_STORAGE_VERSION, metaStorageVersion(path));
                Assert.assertTrue(cvLiveAreaHasTrailer(path));
                assertOlderReleaseRefuses(path);
                assertQuery("t").timestamp("ts").expectSize().returns("""
                        ts\tv\ts\tu\tw
                        2024-09-01T00:00:00.000000Z\t1\t\tnull\tnull
                        2024-09-02T00:00:00.000000Z\t2\ta\tnull\tnull
                        2024-09-03T00:00:00.000000Z\t3\tb\t4\tnull
                        2024-09-04T00:00:00.000000Z\t4\tc\t5\t6
                        """);
            }
        });
    }

    /**
     * A composite day that is not the last partition, as CompositeStorageVersionTest builds it.
     */
    private TableToken createCompositeTable() throws Exception {
        execute("CREATE TABLE t AS (" +
                "SELECT cast(x AS int) i, rnd_str(5, 16, 2) s," +
                " timestamp_sequence('2024-01-01', 1_000_000L) ts" +
                " FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY DAY WAL");
        drainWalQueue();
        execute("INSERT INTO t SELECT cast(x AS int) + 100_000 i, rnd_str(5, 16, 2) s," +
                " timestamp_sequence('2024-01-03', 1_000_000L) ts FROM long_sequence(1_000)");
        drainWalQueue();
        for (int i = 0; i < 2; i++) {
            execute("INSERT INTO t SELECT cast(x AS int) + 300_000 i, rnd_str(5, 16, 2) s," +
                    " timestamp_sequence('2024-01-01T01:00:00', 1_000_000L) ts FROM long_sequence(200)");
            drainWalQueue();
        }
        final TableToken token = engine.verifyTableName("t");
        try (TableReader reader = engine.getReader(token)) {
            Assert.assertTrue("fixture produced no composite partition", reader.getTxFile().hasCompositePartitions());
        }
        engine.releaseAllWriters();
        engine.releaseAllReaders();
        return token;
    }

    /**
     * A dedup table with an indexed symbol whose parquet partition 2024-01-01 an O3 commit updated in place: the
     * partition's {@code _pm} footer holds both the dedup sort section and the index row map.
     */
    private TableToken createParquetPartitionWithBothSections() throws Exception {
        // Small row groups and permissive rewrite thresholds keep the O3 merge in place.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "1.0");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, Long.MAX_VALUE);
        execute("create table t (s symbol index, v int, ts timestamp) timestamp(ts) partition by day wal dedup upsert keys(ts, s)");
        execute("""
                insert into t values
                ('a', 1, '2024-01-01T01:00:00.000000Z'), ('b', 2, '2024-01-01T02:00:00.000000Z'),
                ('c', 3, '2024-01-01T03:00:00.000000Z'), ('a', 4, '2024-01-01T04:00:00.000000Z'),
                ('b', 5, '2024-01-01T05:00:00.000000Z'), (null, 6, '2024-01-01T06:00:00.000000Z'),
                ('a', 7, '2024-01-01T07:00:00.000000Z'), ('b', 8, '2024-01-01T08:00:00.000000Z'),
                ('c', 9, '2024-01-01T09:00:00.000000Z'), ('a', 10, '2024-01-01T10:00:00.000000Z'),
                ('b', 11, '2024-01-01T11:00:00.000000Z'), ('c', 12, '2024-01-01T12:00:00.000000Z'),
                ('a', 99, '2024-01-02T00:00:00.000000Z')
                """);
        drainWalQueue();
        execute("alter table t convert partition to parquet list '2024-01-01'");
        drainWalQueue();
        final TableToken token = engine.verifyTableName("t");
        final long nameTxn = parquetPartitionNameTxn(token);
        execute("""
                insert into t values
                ('b', 500, '2024-01-01T05:00:00.000000Z'),
                ('a', 501, '2024-01-01T05:00:00.000000Z'),
                ('c', 502, '2024-01-01T07:30:00.000000Z')
                """);
        drainWalQueue();
        engine.releaseAllWriters();
        engine.releaseAllReaders();
        Assert.assertEquals("the O3 merge must update the parquet partition in place", nameTxn, parquetPartitionNameTxn(token));
        Assert.assertEquals(PM_SCRATCHPAD_BIT | PM_INDEX_ROW_MAP_BIT, pmSectionFlags(token));
        return token;
    }

    /**
     * A start with {@code cairo.commit.mode.adaptive.downgrade=true}, which the server accepts under NOSYNC only.
     */
    private void downgradeStart(TableToken token) {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        setProperty(PropertyKey.CAIRO_COMMIT_MODE_ADAPTIVE_DOWNGRADE, "true");
        engine.getTableSequencerAPI().resetForReboot(token);
        new RecoveryCoordinator(engine).recover();
    }
}
