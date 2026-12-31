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

package io.questdb.test.cairo.read;

import io.questdb.PropertyKey;
import io.questdb.cairo.AbstractPartitionFrameCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.FullPartitionFrameCursorFactory;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.read.FileReadPool;
import io.questdb.cairo.read.FileReadQueue;
import io.questdb.cairo.read.IoFdCache;
import io.questdb.cairo.read.IoPartition;
import io.questdb.cairo.read.IoTableReader;
import io.questdb.cairo.read.ParquetFile;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.table.ParquetFooterCache;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.std.DirectIntList;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileTime;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static io.questdb.cairo.TableUtils.PARQUET_PARTITION_NAME;

/**
 * Tests {@link ParquetFile#readMetadata(LPSZ, long)} edge cases: concurrent MVCC appends
 * (both small <= 64 KiB and large > 64 KiB metadata files), negative stat errno propagation,
 * and corrupt header sizes.
 */
public class ParquetFileTest extends AbstractCairoTest {

    @Test
    public void testCorruptMetadataHeaderSizesRejectedWithoutLeak() throws Exception {
        assertMemoryLeak(() -> {
            final Path pmPath = new Path();
            try {
                final java.nio.file.Path tmp = java.nio.file.Path.of(root, "corrupt_pm");
                // 1. Header size < HEADER_FIXED_SIZE
                final byte[] smallBad = new byte[128];
                writeLeLong(smallBad, (int) ParquetMetaFileReader.HEADER_PARQUET_META_FILE_SIZE_OFF, 8L);
                Files.write(tmp, smallBad);
                pmPath.of(tmp.toString());
                final ParquetFile file1 = new ParquetFile(TestFilesFacadeImpl.INSTANCE);
                try {
                    final CairoException err = Assert.assertThrows(CairoException.class, () -> file1.readMetadata(pmPath.$(), 1024));
                    TestUtils.assertContains(err.getFlyweightMessage(), "invalid _pm file: size");
                } finally {
                    Assert.assertNull(file1.close());
                }

                // 2. Header size > actual file length (even after re-stat)
                final byte[] oversized = new byte[128];
                writeLeLong(oversized, (int) ParquetMetaFileReader.HEADER_PARQUET_META_FILE_SIZE_OFF, 4096L);
                Files.write(tmp, oversized);
                final ParquetFile file2 = new ParquetFile(TestFilesFacadeImpl.INSTANCE);
                try {
                    final CairoException err = Assert.assertThrows(CairoException.class, () -> file2.readMetadata(pmPath.$(), 1024));
                    TestUtils.assertContains(err.getFlyweightMessage(), "invalid _pm file: size");
                } finally {
                    Assert.assertNull(file2.close());
                }

                // 3. Large file (> 64 KiB) with header size > actual length
                final byte[] largeBad = new byte[70 * 1024];
                writeLeLong(largeBad, (int) ParquetMetaFileReader.HEADER_PARQUET_META_FILE_SIZE_OFF, 200_000L);
                Files.write(tmp, largeBad);
                final ParquetFile file3 = new ParquetFile(TestFilesFacadeImpl.INSTANCE);
                try {
                    final CairoException err = Assert.assertThrows(CairoException.class, () -> file3.readMetadata(pmPath.$(), 1024));
                    TestUtils.assertContains(err.getFlyweightMessage(), "invalid _pm file: size");
                } finally {
                    Assert.assertNull(file3.close());
                }
            } finally {
                pmPath.close();
            }
        });
    }

    @Test
    public void testNegativeStatLengthPreservesErrno() throws Exception {
        assertMemoryLeak(() -> {
            final java.nio.file.Path tmp = java.nio.file.Path.of(root, "stat_err_pm");
            Files.write(tmp, new byte[128]);
            final FilesFacade failingStat = new TestFilesFacadeImpl() {
                @Override
                public int errno() {
                    return 13; // EACCES
                }

                @Override
                public long length(long fd) {
                    return -1;
                }
            };
            try (Path pmPath = new Path().of(tmp.toString())) {
                final ParquetFile file = new ParquetFile(failingStat);
                try {
                    final CairoException err = Assert.assertThrows(CairoException.class, () -> file.readMetadata(pmPath.$(), 1024));
                    Assert.assertEquals(13, err.getErrno());
                    TestUtils.assertContains(err.getFlyweightMessage(), "could not stat _pm file");
                } finally {
                    Assert.assertNull(file.close());
                }
            }
        });
    }

    @Test
    public void testConcurrentMvccAppendReReadsSmallAndLargeMetadata() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pm_t (x LONG, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO pm_t SELECT x, 'v' || x, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP FROM long_sequence(100)");
            execute("INSERT INTO pm_t VALUES (999, 'tail', '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE pm_t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            final java.nio.file.Path dir = java.nio.file.Path.of(root, engine.verifyTableName("pm_t").getDirName());
            engine.releaseInactive();
            final java.nio.file.Path parquetPath;
            final java.nio.file.Path pmRealPath;
            try (Stream<java.nio.file.Path> walk = Files.walk(dir)) {
                parquetPath = walk.filter(p -> p.getFileName().toString().equals(PARQUET_PARTITION_NAME)).findFirst().orElseThrow();
            }
            pmRealPath = parquetPath.resolveSibling(TableUtils.PARQUET_METADATA_FILE_NAME);
            final byte[] realPm = Files.readAllBytes(pmRealPath);
            final long parquetSize = Files.size(parquetPath);
            final long realMetaSize = readLeLong(realPm, (int) ParquetMetaFileReader.HEADER_PARQUET_META_FILE_SIZE_OFF);
            Assert.assertTrue(realMetaSize >= ParquetMetaFileReader.HEADER_FIXED_SIZE && realMetaSize <= realPm.length);

            // 1. Small metadata path (<= 64 KiB): first ff.length() returns smaller pre-append length,
            //    header reports realMetaSize > fileLen, second ff.length() returns realPm.length -> succeeds.
            final AtomicInteger smallLengthCalls = new AtomicInteger();
            final FilesFacade smallAppendFf = new TestFilesFacadeImpl() {
                @Override
                public long length(long fd) {
                    if (smallLengthCalls.getAndIncrement() == 0) {
                        return ParquetMetaFileReader.HEADER_FIXED_SIZE;
                    }
                    return super.length(fd);
                }
            };
            try (Path pmPath = new Path().of(pmRealPath.toString())) {
                final ParquetFile smallFile = new ParquetFile(smallAppendFf);
                try {
                    smallFile.readMetadata(pmPath.$(), parquetSize);
                    Assert.assertEquals(2, smallLengthCalls.get());
                    Assert.assertEquals(1, smallFile.getMetadata().getRowGroupCount());
                } finally {
                    Assert.assertNull(smallFile.close());
                }
            }

            // 2. Large metadata path (> 64 KiB): create a genuine valid > 64 KiB _pm file (many columns x many row groups)
            //    and simulate an MVCC append where the first ff.length() returns 65 KiB (< real size) and the re-stat
            //    returns the real length -> ParquetFile must re-stat, read full metadata, and parse exact row group count.
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100);
            final StringBuilder ddl = new StringBuilder("CREATE TABLE pm_large (ts TIMESTAMP");
            final StringBuilder ins = new StringBuilder("INSERT INTO pm_large SELECT ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP");
            final StringBuilder tail = new StringBuilder("INSERT INTO pm_large VALUES ('2024-01-02T00:00:00.000000Z'");
            for (int c = 0; c < 30; c++) {
                ddl.append(", c").append(c).append(" VARCHAR");
                ins.append(", 'col_").append(c).append("_' || x");
                tail.append(", 'tail'");
            }
            ddl.append(") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            ins.append(" FROM long_sequence(5_000)");
            tail.append(')');
            execute(ddl.toString());
            execute(ins.toString());
            execute(tail.toString());
            execute("ALTER TABLE pm_large CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            final java.nio.file.Path largeDir = java.nio.file.Path.of(root, engine.verifyTableName("pm_large").getDirName());
            engine.releaseInactive();
            final java.nio.file.Path largeParquetPath;
            try (Stream<java.nio.file.Path> walk = Files.walk(largeDir)) {
                largeParquetPath = walk.filter(p -> p.getFileName().toString().equals(PARQUET_PARTITION_NAME)).findFirst().orElseThrow();
            }
            final java.nio.file.Path largePmPath = largeParquetPath.resolveSibling(TableUtils.PARQUET_METADATA_FILE_NAME);
            final byte[] largePm = Files.readAllBytes(largePmPath);
            final long largeParquetSize = Files.size(largeParquetPath);
            final long largeMetaSize = readLeLong(largePm, (int) ParquetMetaFileReader.HEADER_PARQUET_META_FILE_SIZE_OFF);
            Assert.assertTrue("expected genuine > 64 KiB _pm metadata file, got " + largeMetaSize, largeMetaSize > 65 * 1024);

            final AtomicInteger largeLengthCalls = new AtomicInteger();
            final FilesFacade largeAppendFf = new TestFilesFacadeImpl() {
                @Override
                public long length(long fd) {
                    if (largeLengthCalls.getAndIncrement() == 0) {
                        return 65 * 1024;
                    }
                    return super.length(fd);
                }
            };
            try (Path pmPath = new Path().of(largePmPath.toString())) {
                final ParquetFile largeFile = new ParquetFile(largeAppendFf);
                try {
                    largeFile.readMetadata(pmPath.$(), largeParquetSize);
                    Assert.assertEquals(2, largeLengthCalls.get());
                    Assert.assertEquals(50, largeFile.getMetadata().getRowGroupCount());
                } finally {
                    Assert.assertNull(largeFile.close());
                }
            }
        });
    }

    @Test
    public void testParquetFileOpenCacheHitLengthFailureReleasesCachedFd() throws Exception {
        if (Os.isWindows()) {
            return;
        }
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pq_trunc_hit (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO pq_trunc_hit SELECT x, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP FROM long_sequence(500)");
            execute("INSERT INTO pq_trunc_hit VALUES (0, '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE pq_trunc_hit CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            final java.nio.file.Path tableDir = java.nio.file.Path.of(root, engine.verifyTableName("pq_trunc_hit").getDirName());
            final java.nio.file.Path pqPath;
            try (Stream<java.nio.file.Path> walk = Files.walk(tableDir)) {
                pqPath = walk.filter(p -> p.getFileName().toString().equals(PARQUET_PARTITION_NAME)).findFirst().orElseThrow();
            }

            final IntList cols = new IntList();
            cols.add(0);
            cols.add(1);
            try (IoFdCache fdCache = new IoFdCache(8);
                 TableReader metaReader = getReader("pq_trunc_hit");
                 FullPartitionFrameCursorFactory frames = new FullPartitionFrameCursorFactory(
                         metaReader.getTableToken(),
                         metaReader.getMetadataVersion(),
                         TestUtils.tableDescriptor(metaReader.getMetadata()),
                         PartitionFrameCursorFactory.ORDER_ASC,
                         null,
                         false
                 );
                 IoTableReader ioReader = new IoTableReader(configuration)) {
                final AbstractPartitionFrameCursorFactory.Snapshot snapshot = new AbstractPartitionFrameCursorFactory.Snapshot();
                frames.setSnapshotColumns(cols, true);
                frames.setSnapshot(snapshot);
                final TableReader tr = frames.openReader(sqlExecutionContext, cols);
                try {
                    ioReader.setFdCache(fdCache);
                    ioReader.of(tr, cols, false, false, null);

                    // 1. Warm open populates IoFdCache with data.parquet FD.
                    final IoPartition p1 = ioReader.acquirePartition(0);
                    p1.checkFiles();
                    p1.release();
                    Assert.assertEquals(1, fdCache.getSize());
                    Assert.assertEquals(1, fdCache.getMisses());

                    // 2. Truncate data.parquet IN PLACE (same dev/ino -> cache HIT!) below committed parquetFileSize.
                    try (FileChannel ch = FileChannel.open(pqPath, StandardOpenOption.WRITE)) {
                        ch.truncate(16);
                    }

                    // 3. Second open hits IoFdCache, detects actualSize < expected size, throws, and releases hit cleanly!
                    final long hitsBefore = fdCache.getHits();
                    final IoPartition p2 = ioReader.acquirePartition(0);
                    try {
                        final CairoException err = Assert.assertThrows(CairoException.class, p2::checkFiles);
                        TestUtils.assertContains(err.getFlyweightMessage(), "parquet partition file too short");
                        Assert.assertEquals("truncated same-inode file must hit cache before length check", hitsBefore + 1, fdCache.getHits());
                    } finally {
                        p2.release();
                    }
                    ioReader.clear();
                } finally {
                    tr.releaseFrameCursor();
                    Misc.free(snapshot);
                }
            }
        });
    }

    @Test
    public void testParquetMetaCacheHitEvictionTtlAndInPlacePmInvalidation() throws Exception {
        if (Os.isWindows()) {
            return;
        }
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE pq_meta_unit AS (
                        SELECT x,
                               ('v_' || x)::VARCHAR v,
                               ('2024-01-01'::TIMESTAMP + ((x - 1) / 300) * 86_400_000_000L + ((x - 1) % 300) * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(900)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("ALTER TABLE pq_meta_unit CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02', '2024-01-03'");

            final String tableDirName = engine.verifyTableName("pq_meta_unit").getDirName();
            final java.nio.file.Path tableDir = java.nio.file.Path.of(root, tableDirName);
            final java.nio.file.Path firstPm;
            try (Stream<java.nio.file.Path> walk = Files.walk(tableDir)) {
                firstPm = walk
                        .filter(p -> p.getFileName().toString().equals(TableUtils.PARQUET_METADATA_FILE_NAME))
                        .sorted()
                        .findFirst()
                        .orElseThrow();
            }

            final IntList cols = new IntList();
            cols.add(0);
            cols.add(1);
            cols.add(2);

            final AtomicLong nowUs = new AtomicLong(1_000_000L);
            final MicrosecondClock clock = nowUs::get;
            final long singleMetaBytes;

            // 1. Warm sync hit, _pm mtime invalidation, evictTable, and TTL releaseInactive
            try (IoFdCache fdCache = new IoFdCache(16, IoFdCache.DEFAULT_MAX_PARQUET_META_BYTES, clock, 60_000L);
                 TableReader metaReader = getReader("pq_meta_unit");
                 FullPartitionFrameCursorFactory frames = new FullPartitionFrameCursorFactory(
                         metaReader.getTableToken(),
                         metaReader.getMetadataVersion(),
                         TestUtils.tableDescriptor(metaReader.getMetadata()),
                         PartitionFrameCursorFactory.ORDER_ASC,
                         null,
                         false
                 );
                 IoTableReader ioReader = new IoTableReader(configuration)) {
                final AbstractPartitionFrameCursorFactory.Snapshot snapshot = new AbstractPartitionFrameCursorFactory.Snapshot();
                frames.setSnapshotColumns(cols, true);
                frames.setSnapshot(snapshot);
                final TableReader tr = frames.openReader(sqlExecutionContext, cols);
                try {
                    ioReader.setFdCache(fdCache);
                    ioReader.of(tr, cols, false, false, null);

                    // Cold open of partition 0 populates both FD cache and CachedParquetMeta.
                    final IoPartition p0Cold = ioReader.acquirePartition(0);
                    p0Cold.checkFiles();
                    Assert.assertEquals(300L, p0Cold.getParquetFile().getMetadata().getPartitionRowCount());
                    p0Cold.release();
                    Assert.assertEquals(1, fdCache.getParquetMetaSize());
                    Assert.assertEquals(1, fdCache.getParquetMetaMisses());
                    Assert.assertEquals(0, fdCache.getParquetMetaHits());
                    singleMetaBytes = fdCache.getParquetMetaBytes();
                    Assert.assertTrue("cached _pm bytes must be positive", singleMetaBytes > 0);

                    // Cached prototype retains its shared Arc<JniParquetMetaReader> handle so warm
                    // explicit-IO partition opens and row-group decodes avoid reparsing _pm metadata.
                    final java.nio.file.Path firstData = firstPm.getParent().resolve(PARQUET_PARTITION_NAME);
                    final long statBuf = Unsafe.malloc(ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_DEFAULT);
                    try (Path dataPath = new Path(); Path metaPath = new Path()) {
                        Assert.assertEquals(0, ParquetFooterCache.statFileIdentity(dataPath.of(firstData.toString()).$().ptr(), statBuf));
                        final long dataDev = Unsafe.getLong(statBuf);
                        final long dataIno = Unsafe.getLong(statBuf + Long.BYTES);
                        final IoFdCache.CachedParquetMeta metaHit = fdCache.tryAcquireParquetMeta(
                                TestFilesFacadeImpl.INSTANCE,
                                metaPath.of(firstPm.toString()).$(),
                                tr.getTxFile().getPartitionParquetFileSize(0),
                                dataDev,
                                dataIno,
                                statBuf
                        );
                        Assert.assertNotNull("expected cached Parquet metadata entry", metaHit);
                        try {
                            Assert.assertTrue("cached prototype must retain shared Arc nativeReaderPtr", metaHit.getPrototype().hasNativeReader());
                            Assert.assertEquals(300L, metaHit.getPrototype().getPartitionRowCount());
                        } finally {
                            metaHit.release();
                        }
                    } finally {
                        Unsafe.free(statBuf, ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_DEFAULT);
                    }
                    Assert.assertEquals(1, fdCache.getParquetMetaHits());

                    // Warm open of partition 0 must hit both FD and _pm cache synchronously (pendingOpen == null).
                    final IoPartition p0Warm = ioReader.acquirePartition(0);
                    Assert.assertNull("warm Parquet hit must complete synchronously with no async FileTask", p0Warm.getPendingOpen());
                    p0Warm.checkFiles();
                    Assert.assertEquals(300L, p0Warm.getParquetFile().getMetadata().getPartitionRowCount());
                    p0Warm.release();
                    Assert.assertEquals(2, fdCache.getParquetMetaHits());
                    Assert.assertEquals(1, fdCache.getParquetMetaMisses());

                    // Mutating _pm mtime in place must invalidate the cached metadata entry cleanly.
                    final FileTime prevTime = Files.getLastModifiedTime(firstPm);
                    Files.setLastModifiedTime(firstPm, FileTime.fromMillis(prevTime.toMillis() + 5_000L));
                    final IoPartition p0Reopen = ioReader.acquirePartition(0);
                    p0Reopen.checkFiles();
                    Assert.assertEquals(300L, p0Reopen.getParquetFile().getMetadata().getPartitionRowCount());
                    p0Reopen.release();
                    Assert.assertEquals("mtime change must trigger metadata cache miss", 2, fdCache.getParquetMetaMisses());
                    Assert.assertEquals(2, fdCache.getParquetMetaHits());

                    // Next open hits the refreshed metadata entry synchronously again.
                    final IoPartition p0Warm2 = ioReader.acquirePartition(0);
                    Assert.assertNull(p0Warm2.getPendingOpen());
                    p0Warm2.checkFiles();
                    p0Warm2.release();
                    Assert.assertEquals(3, fdCache.getParquetMetaHits());

                    // Promote a non-head entry via LRU hit (moveMetaToHead) and verify subsequent sync hit succeeds.
                    final IoPartition p1Cold = ioReader.acquirePartition(1);
                    p1Cold.checkFiles();
                    p1Cold.release();
                    Assert.assertEquals(2, fdCache.getParquetMetaSize());
                    final IoPartition p0Promoted = ioReader.acquirePartition(0);
                    Assert.assertNull(p0Promoted.getPendingOpen());
                    p0Promoted.checkFiles();
                    p0Promoted.release();
                    Assert.assertEquals(4, fdCache.getParquetMetaHits());

                    // TTL sweep expires idle FD + Parquet meta once clock advances past 60s TTL.
                    nowUs.addAndGet(30_000_000L);
                    Assert.assertFalse(fdCache.releaseInactive());
                    Assert.assertEquals(2, fdCache.getParquetMetaSize());
                    nowUs.addAndGet(31_000_000L);
                    Assert.assertTrue(fdCache.releaseInactive());
                    Assert.assertEquals(0, fdCache.getParquetMetaSize());
                    Assert.assertEquals(0L, fdCache.getParquetMetaBytes());
                    Assert.assertEquals(0, fdCache.getSize());

                    // Re-populate and verify evictTable drops both FDs and Parquet metadata.
                    final IoPartition p1 = ioReader.acquirePartition(1);
                    p1.checkFiles();
                    p1.release();
                    Assert.assertEquals(1, fdCache.getParquetMetaSize());
                    Assert.assertTrue(fdCache.evictTable(tableDirName) > 0);
                    Assert.assertEquals(0, fdCache.getParquetMetaSize());
                    Assert.assertEquals(0L, fdCache.getParquetMetaBytes());
                    Assert.assertEquals(0, fdCache.getSize());

                    ioReader.clear();
                } finally {
                    tr.releaseFrameCursor();
                    Misc.free(snapshot);
                }
            }

            // 2. Bounded byte budget (fits exactly 1 entry) forces LRU eviction while an active reader still holds
            //    a reference to the evicted partition 0 metadata: native buffer remains valid until release!
            try (IoFdCache lruCache = new IoFdCache(16, singleMetaBytes, clock, 60_000L);
                 TableReader metaReader = getReader("pq_meta_unit");
                 FullPartitionFrameCursorFactory frames = new FullPartitionFrameCursorFactory(
                         metaReader.getTableToken(),
                         metaReader.getMetadataVersion(),
                         TestUtils.tableDescriptor(metaReader.getMetadata()),
                         PartitionFrameCursorFactory.ORDER_ASC,
                         null,
                         false
                 );
                 IoTableReader ioReader = new IoTableReader(configuration)) {
                final AbstractPartitionFrameCursorFactory.Snapshot snapshot = new AbstractPartitionFrameCursorFactory.Snapshot();
                frames.setSnapshotColumns(cols, true);
                frames.setSnapshot(snapshot);
                final TableReader tr = frames.openReader(sqlExecutionContext, cols);
                try {
                    ioReader.setFdCache(lruCache);
                    ioReader.of(tr, cols, false, false, null);

                    // Hold partition 0 open while opening partition 1; byte cap evicts partition 0 from cache
                    // while partition 0's active reference keeps its native buffer valid until release.
                    final IoPartition held0 = ioReader.acquirePartition(0);
                    held0.checkFiles();
                    Assert.assertEquals(1, lruCache.getParquetMetaSize());
                    final IoPartition held1 = ioReader.acquirePartition(1);
                    held1.checkFiles();
                    Assert.assertEquals(1, lruCache.getParquetMetaSize());
                    Assert.assertTrue(lruCache.getParquetMetaBytes() <= singleMetaBytes);
                    // Evicted partition 0 must still be readable via its retained reference!
                    Assert.assertEquals(300L, held0.getParquetFile().getMetadata().getPartitionRowCount());
                    Assert.assertEquals(300L, held1.getParquetFile().getMetadata().getPartitionRowCount());
                    held1.release();
                    held0.release();
                    ioReader.clear();
                } finally {
                    tr.releaseFrameCursor();
                    Misc.free(snapshot);
                }
            }

            // 3. Concurrent mixed buffered (io) + direct (direct_io) readers sharing one IoFdCache:
            //    buffered and direct FD pools stay isolated while sharing the same CachedParquetMeta entries.
            try (IoFdCache sharedCache = new IoFdCache(32, IoFdCache.DEFAULT_MAX_PARQUET_META_BYTES, clock, 60_000L)) {
                final int threadCount = 6;
                final CountDownLatch start = new CountDownLatch(1);
                final CountDownLatch done = new CountDownLatch(threadCount);
                final AtomicReference<Throwable> concErr = new AtomicReference<>();
                final ObjList<Thread> threads = new ObjList<>(threadCount);
                for (int t = 0; t < threadCount; t++) {
                    final int tid = t;
                    final boolean isDirect = (tid & 1) == 1;
                    final Thread worker = new Thread(() -> {
                        final IntList localCols = new IntList();
                        localCols.add(0);
                        localCols.add(1);
                        localCols.add(2);
                        try (SqlExecutionContextImpl localCtx = new SqlExecutionContextImpl(engine, 1)
                                .with(sqlExecutionContext.getSecurityContext());
                             TableReader metaReader = getReader("pq_meta_unit");
                             FullPartitionFrameCursorFactory frames = new FullPartitionFrameCursorFactory(
                                     metaReader.getTableToken(),
                                     metaReader.getMetadataVersion(),
                                     TestUtils.tableDescriptor(metaReader.getMetadata()),
                                     PartitionFrameCursorFactory.ORDER_ASC,
                                     null,
                                     false
                             );
                             IoTableReader localIoReader = new IoTableReader(configuration)) {
                            final AbstractPartitionFrameCursorFactory.Snapshot snapshot = new AbstractPartitionFrameCursorFactory.Snapshot();
                            frames.setSnapshotColumns(localCols, true);
                            frames.setSnapshot(snapshot);
                            final TableReader tr = frames.openReader(localCtx, localCols);
                            try {
                                localIoReader.setFdCache(sharedCache);
                                localIoReader.of(tr, localCols, false, isDirect, null);
                                Assert.assertTrue(start.await(10, TimeUnit.SECONDS));
                                for (int iter = 0; iter < 20; iter++) {
                                    // Partitions 0 and 1 are converted to Parquet (partition 2 is active native).
                                    final int part = (tid + iter) & 1;
                                    final IoPartition p = localIoReader.acquirePartition(part);
                                    try {
                                        p.checkFiles();
                                        Assert.assertEquals(300L, p.getParquetFile().getMetadata().getPartitionRowCount());
                                    } finally {
                                        p.release();
                                    }
                                }
                                localIoReader.clear();
                            } finally {
                                tr.releaseFrameCursor();
                                Misc.free(snapshot);
                            }
                        } catch (Throwable th) {
                            concErr.compareAndSet(null, th);
                        } finally {
                            Path.clearThreadLocals();
                            done.countDown();
                        }
                    }, "pq-mixed-io-direct-" + tid);
                    threads.add(worker);
                    worker.start();
                }
                start.countDown();
                Assert.assertTrue("mixed io/direct_io cache threads timed out", done.await(30, TimeUnit.SECONDS));
                for (int t = 0; t < threadCount; t++) {
                    threads.getQuick(t).join(5_000);
                }
                if (concErr.get() != null) {
                    throw new AssertionError("mixed io/direct_io cache reader failed", concErr.get());
                }
                Assert.assertEquals("2 Parquet partitions x (buffered + direct) = 4 cached FDs", 4, sharedCache.getSize());
                Assert.assertEquals("buffered and direct readers must share 2 _pm metadata entries", 2, sharedCache.getParquetMetaSize());
                Assert.assertTrue("expected shared _pm cache hits", sharedCache.getParquetMetaHits() > 0);
            }
        });
    }

    @Test
    public void testParquetFadviseRandomOnlyForBufferedParquetNotNativeOrDirect() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE pq_fadvise_mix AS (
                        SELECT x::LONG id,
                               ('v_' || x)::VARCHAR v,
                               ('2024-01-01'::TIMESTAMP + ((x - 1) / 200) * 86_400_000_000L + ((x - 1) % 200) * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(400)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            // Partition 0 (2024-01-01) is Parquet; Partition 1 (2024-01-02) stays native (.d and .i column files).
            execute("ALTER TABLE pq_fadvise_mix CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            final IntList cols = new IntList();
            cols.add(0);
            cols.add(1);
            cols.add(2);

            final CopyOnWriteArrayList<long[]> fadviseRecords = new CopyOnWriteArrayList<>();
            final AtomicLong lastParquetDataFd = new AtomicLong(-1);
            final AtomicBoolean allowCache = new AtomicBoolean(false);
            final AtomicBoolean throwOnFadvise = new AtomicBoolean(false);
            final AtomicBoolean failCloseAfterFadvise = new AtomicBoolean(false);
            final AtomicLong closedAfterFadviseFd = new AtomicLong(-1);

            final FilesFacade spyFf = new TestFilesFacadeImpl() {
                @Override
                public boolean close(long fd) {
                    final boolean closed = super.close(fd);
                    if (throwOnFadvise.get() && fd == lastParquetDataFd.get()) {
                        closedAfterFadviseFd.set(fd);
                        if (failCloseAfterFadvise.get()) {
                            return false;
                        }
                    }
                    return closed;
                }

                @Override
                public void fadvise(long fd, long offset, long len, int advise) {
                    fadviseRecords.add(new long[]{fd, offset, len, advise});
                    if (throwOnFadvise.get()) {
                        throw new RuntimeException("injected parquet fadvise failure");
                    }
                    super.fadvise(fd, offset, len, advise);
                }

                @Override
                public boolean isCachingSafe() {
                    return allowCache.get();
                }

                @Override
                public long openRONoCache(LPSZ name) {
                    final long fd = super.openRONoCache(name);
                    if (Utf8s.endsWithAscii(name, PARQUET_PARTITION_NAME)) {
                        lastParquetDataFd.set(fd);
                    }
                    return fd;
                }
            };

            final CairoConfiguration spyCfg = new DefaultTestCairoConfiguration(root) {
                @Override
                public FilesFacade getFilesFacade() {
                    return spyFf;
                }
            };

            try (
                    TableReader metaReader = getReader("pq_fadvise_mix");
                    FullPartitionFrameCursorFactory frames = new FullPartitionFrameCursorFactory(
                            metaReader.getTableToken(),
                            metaReader.getMetadataVersion(),
                            TestUtils.tableDescriptor(metaReader.getMetadata()),
                            PartitionFrameCursorFactory.ORDER_ASC,
                            null,
                            false
                    );
                    IoTableReader ioReader = new IoTableReader(spyCfg)
            ) {
                final AbstractPartitionFrameCursorFactory.Snapshot snapshot = new AbstractPartitionFrameCursorFactory.Snapshot();
                frames.setSnapshotColumns(cols, true);
                frames.setSnapshot(snapshot);
                final TableReader tr = frames.openReader(sqlExecutionContext, cols);
                try {
                    // 1. Uncached buffered opens: Parquet partition calls fadvise(dataFd, 0, 0, POSIX_FADV_RANDOM)
                    //    once (NOT on _pm); native partition (.d and .i files) calls fadvise ZERO times.
                    allowCache.set(false);
                    ioReader.setFdCache(null);
                    ioReader.of(tr, cols, false, false, null);

                    final IoPartition pqUncached = ioReader.acquirePartition(0);
                    try {
                        pqUncached.checkFiles();
                        Assert.assertEquals(1, fadviseRecords.size());
                        final long[] rec = fadviseRecords.get(0);
                        Assert.assertEquals(lastParquetDataFd.get(), rec[0]);
                        Assert.assertEquals(pqUncached.getParquetFile().getFd(), rec[0]);
                        Assert.assertEquals(0L, rec[1]);
                        Assert.assertEquals(0L, rec[2]);
                        Assert.assertEquals(io.questdb.std.Files.POSIX_FADV_RANDOM, rec[3]);
                    } finally {
                        pqUncached.release();
                    }

                    fadviseRecords.clear();
                    final IoPartition nativeUncached = ioReader.acquirePartition(1);
                    try {
                        nativeUncached.checkFiles();
                        Assert.assertEquals("native partition columns must never receive POSIX_FADV_RANDOM", 0, fadviseRecords.size());
                    } finally {
                        nativeUncached.release();
                    }
                    ioReader.clear();

                    // 2. Uncached direct_io opens: neither Parquet nor native partition calls fadvise.
                    fadviseRecords.clear();
                    ioReader.of(tr, cols, false, true, null);
                    final IoPartition pqDirect = ioReader.acquirePartition(0);
                    try {
                        pqDirect.checkFiles();
                    } finally {
                        pqDirect.release();
                    }
                    final IoPartition nativeDirect = ioReader.acquirePartition(1);
                    try {
                        nativeDirect.checkFiles();
                    } finally {
                        nativeDirect.release();
                    }
                    Assert.assertEquals("direct_io opens must never call fadvise", 0, fadviseRecords.size());
                    ioReader.clear();

                    // 3. Fault injection on uncached buffered open: fadvise failure closes opened Parquet fd
                    //    cleanly (and folds close failure if close also fails) without leaking fd or metadata.
                    for (boolean failClose : new boolean[]{false, true}) {
                        fadviseRecords.clear();
                        lastParquetDataFd.set(-1);
                        closedAfterFadviseFd.set(-1);
                        throwOnFadvise.set(true);
                        failCloseAfterFadvise.set(failClose);
                        ioReader.of(tr, cols, false, false, null);
                        final IoPartition failed = ioReader.acquirePartition(0);
                        try {
                            final RuntimeException err = Assert.assertThrows(RuntimeException.class, failed::checkFiles);
                            Assert.assertEquals("injected parquet fadvise failure", err.getMessage());
                            Assert.assertTrue(lastParquetDataFd.get() >= 0);
                            Assert.assertEquals(lastParquetDataFd.get(), closedAfterFadviseFd.get());
                            Assert.assertEquals(-1L, failed.getParquetFile().getFd());
                            if (failClose) {
                                Assert.assertEquals(1, err.getSuppressed().length);
                                Assert.assertTrue(err.getSuppressed()[0] instanceof CairoException);
                                TestUtils.assertContains(((CairoException) err.getSuppressed()[0]).getFlyweightMessage(), "could not close parquet file");
                            } else {
                                Assert.assertEquals(0, err.getSuppressed().length);
                            }
                        } finally {
                            throwOnFadvise.set(false);
                            failCloseAfterFadvise.set(false);
                            failed.release();
                        }
                        ioReader.clear();
                    }

                    // 4. Cached IoFdCache path (POSIX): cold buffered Parquet open advises once; warm hits
                    //    (both sync via queue and openWithCache hit) do NOT repeat fadvise; cached native
                    //    column opens and cached direct_io Parquet opens NEVER call fadvise.
                    if (!Os.isWindows()) {
                        allowCache.set(true);
                        fadviseRecords.clear();
                        lastParquetDataFd.set(-1);
                        try (IoFdCache fdCache = new IoFdCache(16);
                             FileReadPool pool = new FileReadPool(spyFf, 2, fdCache)) {
                            final FileReadQueue queue = pool.acquireQueue();
                            try {
                                ioReader.setFdCache(fdCache);
                                ioReader.of(tr, cols, false, false, null);

                                // Cold Parquet open populates IoFdCache and calls fadvise once.
                                final IoPartition p0Cold = ioReader.acquirePartition(0);
                                final long cachedParquetFd;
                                try {
                                    p0Cold.checkFiles();
                                    cachedParquetFd = p0Cold.getParquetFile().getFd();
                                    Assert.assertEquals(1, fadviseRecords.size());
                                    final long[] rec = fadviseRecords.get(0);
                                    Assert.assertEquals(cachedParquetFd, rec[0]);
                                    Assert.assertEquals(0L, rec[1]);
                                    Assert.assertEquals(0L, rec[2]);
                                    Assert.assertEquals(io.questdb.std.Files.POSIX_FADV_RANDOM, rec[3]);
                                } finally {
                                    p0Cold.release();
                                }

                                // Warm open via openWithCache (queue == null) reuses cached FD with zero extra fadvise.
                                final IoPartition p0Warm = ioReader.acquirePartition(0);
                                try {
                                    p0Warm.checkFiles();
                                    Assert.assertEquals(cachedParquetFd, p0Warm.getParquetFile().getFd());
                                    Assert.assertEquals("warm cache hit must not repeat fadvise", 1, fadviseRecords.size());
                                } finally {
                                    p0Warm.release();
                                }

                                // Warm native partition open populates IoFdCache for .d and .i with zero fadvise calls.
                                final IoPartition p1NativeCold = ioReader.acquirePartition(1);
                                try {
                                    p1NativeCold.checkFiles();
                                    Assert.assertEquals("cached native column opens must never call fadvise", 1, fadviseRecords.size());
                                } finally {
                                    p1NativeCold.release();
                                }
                                ioReader.clear();

                                // Warm sync hit via FileReadQueue (tryOpenFromCache) reuses cached FD with zero extra fadvise.
                                ioReader.of(tr, cols, false, false, queue);
                                final IoPartition p0Sync = ioReader.acquirePartition(0);
                                try {
                                    Assert.assertNull("warm Parquet hit must complete synchronously", p0Sync.getPendingOpen());
                                    p0Sync.checkFiles();
                                    Assert.assertEquals(cachedParquetFd, p0Sync.getParquetFile().getFd());
                                    Assert.assertEquals(1, fadviseRecords.size());
                                } finally {
                                    p0Sync.release();
                                }
                                ioReader.clear();

                                // Direct_io Parquet open through the same IoFdCache never calls fadvise.
                                ioReader.of(tr, cols, false, true, null);
                                final IoPartition p0DirectCached = ioReader.acquirePartition(0);
                                try {
                                    p0DirectCached.checkFiles();
                                    Assert.assertNotEquals(cachedParquetFd, p0DirectCached.getParquetFile().getFd());
                                    Assert.assertEquals("cached direct_io Parquet open must not call fadvise", 1, fadviseRecords.size());
                                } finally {
                                    p0DirectCached.release();
                                }
                                ioReader.clear();

                                // Cached openWithCache fault injection: when fadvise throws on a cold miss,
                                // opened data.parquet fd is closed, freshMeta is released without memory leak,
                                // and nothing is published into IoFdCache.
                                fdCache.clear();
                                for (boolean failClose : new boolean[]{false, true}) {
                                    fadviseRecords.clear();
                                    lastParquetDataFd.set(-1);
                                    closedAfterFadviseFd.set(-1);
                                    throwOnFadvise.set(true);
                                    failCloseAfterFadvise.set(failClose);
                                    ioReader.of(tr, cols, false, false, null);
                                    final IoPartition failedCached = ioReader.acquirePartition(0);
                                    try {
                                        final RuntimeException err = Assert.assertThrows(RuntimeException.class, failedCached::checkFiles);
                                        Assert.assertEquals("injected parquet fadvise failure", err.getMessage());
                                        Assert.assertTrue(lastParquetDataFd.get() >= 0);
                                        Assert.assertEquals(lastParquetDataFd.get(), closedAfterFadviseFd.get());
                                        Assert.assertEquals(-1L, failedCached.getParquetFile().getFd());
                                        Assert.assertEquals(0, fdCache.getSize());
                                        Assert.assertEquals(0, fdCache.getParquetMetaSize());
                                        if (failClose) {
                                            Assert.assertEquals(1, err.getSuppressed().length);
                                            Assert.assertTrue(err.getSuppressed()[0] instanceof CairoException);
                                            TestUtils.assertContains(((CairoException) err.getSuppressed()[0]).getFlyweightMessage(), "could not close column file");
                                        } else {
                                            Assert.assertEquals(0, err.getSuppressed().length);
                                        }
                                    } finally {
                                        throwOnFadvise.set(false);
                                        failCloseAfterFadvise.set(false);
                                        failedCached.release();
                                    }
                                    ioReader.clear();
                                }
                            } finally {
                                queue.close();
                            }
                        }
                    }
                } finally {
                    tr.releaseFrameCursor();
                    Misc.free(snapshot);
                }
            }
        });
    }

    @Test
    public void testParquetPartitionDecoderLocalFileFadviseRandom() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE pq_dec_fadvise AS (
                        SELECT x::LONG id,
                               ('v_' || x)::VARCHAR v,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(250)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("INSERT INTO pq_dec_fadvise VALUES (999, 'tail', '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE pq_dec_fadvise CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            final java.nio.file.Path tableDir = java.nio.file.Path.of(root, engine.verifyTableName("pq_dec_fadvise").getDirName());
            final java.nio.file.Path pqPath;
            try (Stream<java.nio.file.Path> walk = Files.walk(tableDir)) {
                pqPath = walk.filter(p -> p.getFileName().toString().equals(PARQUET_PARTITION_NAME)).findFirst().orElseThrow();
            }
            final java.nio.file.Path pmPath = pqPath.resolveSibling(TableUtils.PARQUET_METADATA_FILE_NAME);
            final byte[] pmBytes = Files.readAllBytes(pmPath);
            final long pqSize = Files.size(pqPath);

            final long pmAddr = Unsafe.malloc(pmBytes.length, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
            try {
                for (int i = 0; i < pmBytes.length; i++) {
                    Unsafe.getUnsafe().putByte(pmAddr + i, pmBytes[i]);
                }

                final CopyOnWriteArrayList<long[]> fadviseRecords = new CopyOnWriteArrayList<>();
                final AtomicLong lastNoCacheFd = new AtomicLong(-1);
                final AtomicLong lastClosedFd = new AtomicLong(-1);
                final AtomicBoolean failOpen = new AtomicBoolean(false);
                final AtomicBoolean throwOnFadvise = new AtomicBoolean(false);
                final AtomicBoolean failCloseOnThrow = new AtomicBoolean(false);

                final FilesFacade spyFf = new TestFilesFacadeImpl() {
                    @Override
                    public boolean close(long fd) {
                        lastClosedFd.set(fd);
                        final boolean closed = super.close(fd);
                        if (throwOnFadvise.get() && failCloseOnThrow.get()) {
                            return false;
                        }
                        return closed;
                    }

                    @Override
                    public void fadvise(long fd, long offset, long len, int advise) {
                        fadviseRecords.add(new long[]{fd, offset, len, advise});
                        if (throwOnFadvise.get()) {
                            throw new RuntimeException("injected local decoder fadvise failure");
                        }
                        super.fadvise(fd, offset, len, advise);
                    }

                    @Override
                    public long openRONoCache(LPSZ name) {
                        if (failOpen.get()) {
                            return -1;
                        }
                        final long fd = super.openRONoCache(name);
                        lastNoCacheFd.set(fd);
                        return fd;
                    }
                };

                try (
                        DirectIntList columns = new DirectIntList(2, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                        RowGroupBuffers buffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER)
                ) {
                    columns.add(0);
                    columns.add(ColumnType.LONG);

                    // 1. Buffered ofLocalFile advises POSIX_FADV_RANDOM once on first decode and reuses fd.
                    try (ParquetPartitionDecoder decoder = new ParquetPartitionDecoder()) {
                        decoder.ofLocalFile(pmAddr, pmBytes.length, spyFf, pqPath.toString(), pqSize, false, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                        Assert.assertEquals(0, fadviseRecords.size());

                        decoder.decodeRowGroup(buffers, columns, 0, 0, 100);
                        Assert.assertEquals(1, fadviseRecords.size());
                        final long[] rec = fadviseRecords.get(0);
                        Assert.assertEquals(lastNoCacheFd.get(), rec[0]);
                        Assert.assertEquals(0L, rec[1]);
                        Assert.assertEquals(0L, rec[2]);
                        Assert.assertEquals(io.questdb.std.Files.POSIX_FADV_RANDOM, rec[3]);
                        Assert.assertEquals(1L, Unsafe.getLong(buffers.getChunkDataPtr(0)));
                        Assert.assertEquals(100L, Unsafe.getLong(buffers.getChunkDataPtr(0) + 99L * Long.BYTES));

                        // Second decode reuses open localFd without repeating fadvise.
                        decoder.decodeRowGroup(buffers, columns, 0, 100, 250);
                        Assert.assertEquals(1, fadviseRecords.size());
                        Assert.assertEquals(101L, Unsafe.getLong(buffers.getChunkDataPtr(0)));
                        Assert.assertEquals(250L, Unsafe.getLong(buffers.getChunkDataPtr(0) + 149L * Long.BYTES));
                    }

                    // 2. Direct_io ofLocalFile never calls fadvise and decodes exact rows.
                    fadviseRecords.clear();
                    try (ParquetPartitionDecoder decoder = new ParquetPartitionDecoder()) {
                        decoder.ofLocalFile(pmAddr, pmBytes.length, spyFf, pqPath.toString(), pqSize, true, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                        decoder.decodeRowGroup(buffers, columns, 0, 0, 250);
                        Assert.assertEquals("direct_io local decoder must not call fadvise", 0, fadviseRecords.size());
                        Assert.assertEquals(1L, Unsafe.getLong(buffers.getChunkDataPtr(0)));
                        Assert.assertEquals(250L, Unsafe.getLong(buffers.getChunkDataPtr(0) + 249L * Long.BYTES));
                    }

                    // 3. Open failure throws cleanly without calling fadvise or leaking.
                    fadviseRecords.clear();
                    failOpen.set(true);
                    try (ParquetPartitionDecoder decoder = new ParquetPartitionDecoder()) {
                        decoder.ofLocalFile(pmAddr, pmBytes.length, spyFf, pqPath.toString(), pqSize, false, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                        final CairoException err = Assert.assertThrows(
                                CairoException.class,
                                () -> decoder.decodeRowGroup(buffers, columns, 0, 0, 10)
                        );
                        TestUtils.assertContains(err.getFlyweightMessage(), "could not open local parquet file");
                        Assert.assertEquals(0, fadviseRecords.size());
                    } finally {
                        failOpen.set(false);
                    }

                    // 4. Fault injection when fadvise throws: closes openedFd cleanly (and folds close failure),
                    //    leaves localFd == -1 so subsequent retry succeeds without double-close or leak.
                    try (ParquetPartitionDecoder decoder = new ParquetPartitionDecoder()) {
                        decoder.ofLocalFile(pmAddr, pmBytes.length, spyFf, pqPath.toString(), pqSize, false, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                        for (boolean failClose : new boolean[]{false, true}) {
                            fadviseRecords.clear();
                            lastNoCacheFd.set(-1);
                            lastClosedFd.set(-1);
                            throwOnFadvise.set(true);
                            failCloseOnThrow.set(failClose);
                            try {
                                final RuntimeException err = Assert.assertThrows(
                                        RuntimeException.class,
                                        () -> decoder.decodeRowGroup(buffers, columns, 0, 0, 10)
                                );
                                Assert.assertEquals("injected local decoder fadvise failure", err.getMessage());
                                Assert.assertTrue(lastNoCacheFd.get() >= 0);
                                Assert.assertEquals(lastNoCacheFd.get(), lastClosedFd.get());
                                if (failClose) {
                                    Assert.assertEquals(1, err.getSuppressed().length);
                                    Assert.assertTrue(err.getSuppressed()[0] instanceof CairoException);
                                    TestUtils.assertContains(((CairoException) err.getSuppressed()[0]).getFlyweightMessage(), "could not close local parquet file");
                                } else {
                                    Assert.assertEquals(0, err.getSuppressed().length);
                                }
                            } finally {
                                throwOnFadvise.set(false);
                                failCloseOnThrow.set(false);
                            }
                        }

                        // Retry succeeds cleanly, proving localFd remained -1 after failed fadvise.
                        fadviseRecords.clear();
                        decoder.decodeRowGroup(buffers, columns, 0, 0, 10);
                        Assert.assertEquals(1, fadviseRecords.size());
                        Assert.assertEquals(lastNoCacheFd.get(), fadviseRecords.get(0)[0]);
                        Assert.assertEquals(1L, Unsafe.getLong(buffers.getChunkDataPtr(0)));
                        Assert.assertEquals(10L, Unsafe.getLong(buffers.getChunkDataPtr(0) + 9L * Long.BYTES));
                    }
                }
            } finally {
                Unsafe.free(pmAddr, pmBytes.length, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
            }
        });
    }

    private static long readLeLong(byte[] bytes, int offset) {
        long v = 0;
        for (int i = 0; i < 8; i++) {
            v |= (bytes[offset + i] & 0xFFL) << (8 * i);
        }
        return v;
    }

    private static void writeLeLong(byte[] bytes, int offset, long value) {
        for (int i = 0; i < 8; i++) {
            bytes[offset + i] = (byte) (value >>> (8 * i));
        }
    }
}
