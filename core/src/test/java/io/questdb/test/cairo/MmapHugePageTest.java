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

import io.questdb.BuildInformationHolder;
import io.questdb.PropServerConfiguration;
import io.questdb.PropertyKey;
import io.questdb.ServerConfigurationException;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.ReaderScanProfile;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.vm.MemoryCMRImpl;
import io.questdb.griffin.QueryEngine;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.std.Files;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.Os;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Verifies Linux {@code MADV_HUGEPAGE} Transparent Huge Page hint plumbing across
 * {@link Files}, {@link io.questdb.std.MmapCache}, {@link MemoryCMRImpl}, and {@link TableReader}.
 */
public class MmapHugePageTest extends AbstractCairoTest {

    @Test
    public void testAsyncMunmapRevivalSkipsDuplicateHintAndReAdvisesAfterEviction() throws Exception {
        if (!Os.isPosix()) {
            return;
        }
        final HugePageTrackingFilesFacade trackingFf = new HugePageTrackingFilesFacade(false);
        assertMemoryLeak(trackingFf, () -> {
            final boolean prevFsCache = Files.FS_CACHE_ENABLED;
            final boolean prevAsyncMunmap = Files.ASYNC_MUNMAP_ENABLED;
            Files.FS_CACHE_ENABLED = true;
            Files.ASYNC_MUNMAP_ENABLED = true;
            try (Path filePath = new Path().of(root).concat("thp_revival.d")) {
                final long fileSize = 32 * 1024;
                final long rwFd = trackingFf.openCleanRW(filePath.$(), fileSize);
                Assert.assertTrue(rwFd > 0);
                trackingFf.close(rwFd);

                // Keep an anchor RO fd open so FdCache preserves the file's mmapCacheKey across closes.
                final long anchorFd = trackingFf.openRO(filePath.$());
                Assert.assertTrue(anchorFd > 0);
                trackingFf.reset();
                try (MemoryCMRImpl mem = new MemoryCMRImpl()) {
                    mem.setHugePageMinBytes(16 * 1024);
                    mem.of(trackingFf, filePath.$(), fileSize, fileSize, MemoryTag.MMAP_DEFAULT);
                    Assert.assertEquals(1, trackingFf.hugePageCalls.size());
                    final long firstAddr = mem.addressOf(0);
                    mem.close();

                    // Re-open before asyncMunmap drains: MmapCache revives the existing record -> 0 calls
                    final long reuseBefore = Files.getMmapReuseCount();
                    mem.of(trackingFf, filePath.$(), fileSize, fileSize, MemoryTag.MMAP_DEFAULT);
                    Assert.assertEquals(firstAddr, mem.addressOf(0));
                    Assert.assertEquals(reuseBefore + 1, Files.getMmapReuseCount());
                    Assert.assertEquals(1, trackingFf.hugePageCalls.size());
                    mem.close();

                    // Drain async munmap to retire and pool the record -> next open creates fresh mapping -> 1 new call
                    Files.getMmapCache().asyncMunmap();
                    mem.of(trackingFf, filePath.$(), fileSize, fileSize, MemoryTag.MMAP_DEFAULT);
                    Assert.assertEquals(2, trackingFf.hugePageCalls.size());
                } finally {
                    trackingFf.close(anchorFd);
                }
                Files.getMmapCache().asyncMunmap();
            } finally {
                Files.getMmapCache().asyncMunmap();
                Files.FS_CACHE_ENABLED = prevFsCache;
                Files.ASYNC_MUNMAP_ENABLED = prevAsyncMunmap;
            }
        });
    }

    @Test
    public void testBelowMinBytesAndGrowingLastPartitionRemapCrossingThreshold() throws Exception {
        final HugePageTrackingFilesFacade trackingFf = new HugePageTrackingFilesFacade(false);
        setProperty(PropertyKey.CAIRO_MMAP_HUGEPAGE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_MMAP_HUGEPAGE_MIN_BYTES, "64k"); // 65_536 bytes

        assertMemoryLeak(trackingFf, () -> {
            execute(
                    "CREATE TABLE growing_t (" +
                            "a LONG, v VARCHAR, ts TIMESTAMP" +
                            ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL"
            );
            // 4,000 rows -> a.d and ts.d are 32,000 bytes (< 65,536)
            execute(
                    "INSERT INTO growing_t " +
                            "SELECT x, 'non_inlined_growing_varchar_payload_' || x, " +
                            "timestamp_sequence('2020-01-01T00:00:00', 1_000_000L) " +
                            "FROM long_sequence(4000)"
            );
            engine.releaseAllReaders();
            trackingFf.reset();

            try (TableReader reader = getReader("growing_t")) {
                reader.openPartition(0);
                // Below threshold: 0 hugepage calls
                Assert.assertEquals(0, trackingFf.hugePageCalls.size());

                // Grow to 7,000 rows -> 56,000 bytes (still < 65,536): still 0 calls
                execute(
                        "INSERT INTO growing_t " +
                                "SELECT x + 4000, 'non_inlined_growing_varchar_payload_' || (x + 4000), " +
                                "timestamp_sequence('2020-01-01T02:00:00', 1_000_000L) " +
                                "FROM long_sequence(3000)"
                );
                Assert.assertTrue(reader.reload());
                Assert.assertEquals(7_000, reader.size());
                Assert.assertEquals(0, trackingFf.hugePageCalls.size());

                // Grow to 10,000 rows -> 80,000 bytes (>= 65,536): crosses threshold -> advised ONCE per fixed-width .d
                execute(
                        "INSERT INTO growing_t " +
                                "SELECT x + 7000, 'non_inlined_growing_varchar_payload_' || (x + 7000), " +
                                "timestamp_sequence('2020-01-01T04:00:00', 1_000_000L) " +
                                "FROM long_sequence(3000)"
                );
                Assert.assertTrue(reader.reload());
                Assert.assertEquals(10_000, reader.size());
                Assert.assertEquals(1, trackingFf.countCallsEndingWith("a.d"));
                Assert.assertEquals(1, trackingFf.countCallsEndingWith("ts.d"));
                Assert.assertEquals(0, trackingFf.countCallsEndingWith("v.i"));
                Assert.assertEquals(0, trackingFf.countCallsEndingWith("v.d"));
                Assert.assertEquals(2, trackingFf.hugePageCalls.size());

                // Grow again to 15,000 rows -> 120,000 bytes: already advised -> 0 additional calls
                execute(
                        "INSERT INTO growing_t " +
                                "SELECT x + 10000, 'non_inlined_growing_varchar_payload_' || (x + 10000), " +
                                "timestamp_sequence('2020-01-01T06:00:00', 1_000_000L) " +
                                "FROM long_sequence(5000)"
                );
                Assert.assertTrue(reader.reload());
                Assert.assertEquals(15_000, reader.size());
                Assert.assertEquals(2, trackingFf.hugePageCalls.size());

                // Verify mapped data integrity after remap
                final int aColIdx = TableReader.getPrimaryColumnIndex(reader.getColumnBase(0), 0);
                Assert.assertEquals(1L, reader.getColumn(aColIdx).getLong(0));
                Assert.assertEquals(15_000L, reader.getColumn(aColIdx).getLong(14_999L * Long.BYTES));

                // Add a new fixed-width column after data exists: initially absent (NullMemoryCMR / column top),
                // then grows across minBytes on subsequent inserts
                execute("ALTER TABLE growing_t ADD COLUMN b LONG");
                Assert.assertTrue(reader.reload());
                trackingFf.reset();
                // Re-open partition 0 so column b is mapped as NullMemoryCMR (column top == 15,000, columnFilesRowCount == 0)
                Assert.assertEquals(15_000L, reader.openPartition(0));
                int bCallsBefore = 0;
                for (HugePageCall call : trackingFf.hugePageCalls) {
                    if (call.path.contains(Files.SEPARATOR + "b.d")) {
                        bCallsBefore++;
                    }
                }
                Assert.assertEquals(0, bCallsBefore);

                // Insert 10,000 rows with b populated (80,000 bytes >= 65,536): reloadColumnFiles sees
                // NullMemoryCMR for b -> reloads partition -> b.d gets advised ONCE
                execute(
                        "INSERT INTO growing_t " +
                                "SELECT x + 15000, 'non_inlined_growing_varchar_payload_' || (x + 15000), " +
                                "timestamp_sequence('2020-01-01T08:00:00', 1_000_000L), x " +
                                "FROM long_sequence(10000)"
                );
                Assert.assertTrue(reader.reload());
                Assert.assertEquals(25_000, reader.size());
                // Re-open partition 0 after reloadColumnFiles closed it for the newly populated column b
                Assert.assertEquals(25_000L, reader.openPartition(0));
                // Added column files carry a column-name-txn suffix (e.g. b.d.1)
                int bCalls = 0;
                for (HugePageCall call : trackingFf.hugePageCalls) {
                    if (call.path.contains(Files.SEPARATOR + "b.d")) {
                        bCalls++;
                    }
                }
                Assert.assertEquals(1, bCalls);
            }
        });
    }

    @Test
    public void testUncachedAndNoCacheRemapCrossingThresholdAdvisedOnce() throws Exception {
        final HugePageTrackingFilesFacade trackingFf = new HugePageTrackingFilesFacade(true);
        assertMemoryLeak(trackingFf, () -> {
            final boolean prevFsCache = Files.FS_CACHE_ENABLED;
            try (Path filePath = new Path().of(root).concat("thp_uncached.d")) {
                final long initialSize = 8 * 1024;
                final long midSize = 32 * 1024;
                final long largeSize = 64 * 1024;
                final long rwFd = trackingFf.openCleanRW(filePath.$(), largeSize);
                Assert.assertTrue(rwFd > 0);
                trackingFf.close(rwFd);

                // 1) mapRONoCache / mremapNoCache (madviseOpts != -1): crosses 16 KiB threshold ONCE
                trackingFf.reset();
                try (MemoryCMRImpl mem = new MemoryCMRImpl()) {
                    mem.setHugePageMinBytes(16 * 1024);
                    mem.of(trackingFf, filePath.$(), initialSize, initialSize, MemoryTag.MMAP_DEFAULT, 0, trackingFf.getPosixMadvSequential());
                    Assert.assertEquals(0, trackingFf.hugePageCalls.size());

                    mem.changeSize(midSize);
                    Assert.assertEquals(1, trackingFf.hugePageCalls.size());
                    Assert.assertEquals(midSize, trackingFf.hugePageCalls.get(0).len);

                    mem.changeSize(largeSize);
                    Assert.assertEquals(1, trackingFf.hugePageCalls.size());
                }

                // 2) FS_CACHE_ENABLED = false (tryAcquireHugePageHint returns -1): crosses threshold ONCE
                Files.FS_CACHE_ENABLED = false;
                trackingFf.reset();
                try (MemoryCMRImpl mem = new MemoryCMRImpl()) {
                    mem.setHugePageMinBytes(16 * 1024);
                    mem.of(trackingFf, filePath.$(), initialSize, initialSize, MemoryTag.MMAP_DEFAULT, 0, -1);
                    Assert.assertEquals(0, trackingFf.hugePageCalls.size());

                    mem.changeSize(midSize);
                    Assert.assertEquals(1, trackingFf.hugePageCalls.size());
                    Assert.assertEquals(midSize, trackingFf.hugePageCalls.get(0).len);

                    mem.changeSize(largeSize);
                    Assert.assertEquals(1, trackingFf.hugePageCalls.size());
                }
            } finally {
                Files.FS_CACHE_ENABLED = prevFsCache;
            }
        });
    }

    @Test
    public void testConfigValidationDefaultsAndFilesStaticApi() throws Exception {
        assertMemoryLeak(() -> {
            if (Os.isLinux()) {
                Assert.assertTrue("MADV_HUGEPAGE must be positive on Linux", Files.MADV_HUGEPAGE > 0);
            } else {
                Assert.assertEquals(-1, Files.MADV_HUGEPAGE);
            }
            // Safe no-ops for invalid address/len
            Files.madviseHugePage(0, 4096);
            Files.madviseHugePage(4096, 0);
            Files.madviseHugePage(4096, -1);
            FilesFacadeImpl.INSTANCE.madviseHugePage(0, 4096);
            FilesFacadeImpl.INSTANCE.madviseHugePage(4096, 0);

            TestUtils.copyMimeTypes(root);
            final Properties properties = new Properties();
            final CairoConfiguration propCfg = new PropServerConfiguration(
                    root, properties, null, LOG, new BuildInformationHolder()
            ).getCairoConfiguration();
            final CairoConfiguration defaultCfg = new DefaultCairoConfiguration(root);
            Assert.assertTrue(propCfg.isMmapHugePageEnabled());
            Assert.assertTrue(defaultCfg.isMmapHugePageEnabled());
            Assert.assertEquals(2L * Numbers.SIZE_1MB, propCfg.getMmapHugePageMinBytes());
            Assert.assertEquals(2L * Numbers.SIZE_1MB, defaultCfg.getMmapHugePageMinBytes());

            properties.setProperty(PropertyKey.CAIRO_MMAP_HUGEPAGE_ENABLED.getPropertyPath(), "false");
            properties.setProperty(PropertyKey.CAIRO_MMAP_HUGEPAGE_MIN_BYTES.getPropertyPath(), "4m");
            final CairoConfiguration customCfg = new PropServerConfiguration(
                    root, properties, null, LOG, new BuildInformationHolder()
            ).getCairoConfiguration();
            Assert.assertFalse(customCfg.isMmapHugePageEnabled());
            Assert.assertEquals(4L * Numbers.SIZE_1MB, customCfg.getMmapHugePageMinBytes());

            final CairoConfigurationWrapper wrapper = new CairoConfigurationWrapper(customCfg);
            Assert.assertFalse(wrapper.isMmapHugePageEnabled());
            Assert.assertEquals(4L * Numbers.SIZE_1MB, wrapper.getMmapHugePageMinBytes());

            for (String invalid : new String[]{"0", "-1", "wide"}) {
                properties.setProperty(PropertyKey.CAIRO_MMAP_HUGEPAGE_MIN_BYTES.getPropertyPath(), invalid);
                try {
                    new PropServerConfiguration(root, properties, null, LOG, new BuildInformationHolder());
                    Assert.fail("expected ServerConfigurationException for value: " + invalid);
                } catch (ServerConfigurationException e) {
                    TestUtils.assertContains(
                            e.getMessage(),
                            "invalid configuration value [key=cairo.mmap.hugepage.min.bytes, value=" + invalid + ']'
                    );
                }
            }
        });
    }

    @Test
    public void testDisabledConfigEmitsZeroHugePageCalls() throws Exception {
        final HugePageTrackingFilesFacade trackingFf = new HugePageTrackingFilesFacade(false);
        setProperty(PropertyKey.CAIRO_MMAP_HUGEPAGE_ENABLED, "false");
        setProperty(PropertyKey.CAIRO_MMAP_HUGEPAGE_MIN_BYTES, "1");

        assertMemoryLeak(trackingFf, () -> {
            execute(
                    "CREATE TABLE t_disabled (" +
                            "a LONG, v VARCHAR, ts TIMESTAMP" +
                            ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL"
            );
            execute(
                    "INSERT INTO t_disabled " +
                            "SELECT x, 'disabled_payload_' || x, timestamp_sequence('2020-01-01T00:00:00', 1_000_000L) " +
                            "FROM long_sequence(10000)"
            );
            engine.releaseAllReaders();
            trackingFf.reset();

            try (TableReader reader = getReader("t_disabled")) {
                reader.openPartition(0);
                Assert.assertEquals(0, trackingFf.hugePageCalls.size());
            }

            execute("ALTER TABLE t_disabled CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            engine.releaseAllReaders();
            trackingFf.reset();

            try (TableReader reader = getReader("t_disabled")) {
                reader.openPartition(0);
                Assert.assertEquals(0, trackingFf.hugePageCalls.size());
            }
        });
    }

    @Test
    public void testFixedWidthFilesAdvisedOnceAndMmapCacheHitsEmitZeroCalls() throws Exception {
        final HugePageTrackingFilesFacade trackingFf = new HugePageTrackingFilesFacade(false);
        setProperty(PropertyKey.CAIRO_MMAP_HUGEPAGE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_MMAP_HUGEPAGE_MIN_BYTES, "64k"); // 65_536 bytes

        assertMemoryLeak(trackingFf, () -> {
            execute(
                    "CREATE TABLE thp_t (" +
                            "a LONG, b DOUBLE, c INT, s SYMBOL INDEX, v VARCHAR, str STRING, ts TIMESTAMP" +
                            ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL"
            );
            // 20,000 rows in partition 0:
            //   a.d, b.d, ts.d = 160 KiB (>= 64 KiB)
            //   c.d, s.d       =  80 KiB (>= 64 KiB)
            //   v.i            = 320 KiB (aux -> NEVER)
            //   v.d            > 400 KiB (var-size -> NEVER)
            //   str.i          = 160 KiB (aux -> NEVER)
            //   str.d          > 400 KiB (var-size -> NEVER)
            //   s.c/.o/.v/.k   (symbol/index -> NEVER)
            execute(
                    "INSERT INTO thp_t " +
                            "SELECT x, x * 1.5, x::INT, 'sym_' || (x % 500), " +
                            "'non_inlined_varchar_value_' || x, 'string_payload_value_' || x, " +
                            "timestamp_sequence('2020-01-01T00:00:00', 1_000_000L) " +
                            "FROM long_sequence(20000)"
            );
            // Add a second partition so partition 0 is historical (non-last)
            execute(
                    "INSERT INTO thp_t VALUES (1, 1.0, 1, 'sym_0', 'non_inlined_varchar_value_1', 'string_payload_value_1', '2020-01-02T00:00:00')"
            );
            engine.releaseAllReaders();
            trackingFf.reset();

            try (TableReader r1 = getReader("thp_t"); TableReader r2 = getReader("thp_t")) {
                Assert.assertNotSame(r1, r2);
                r1.openPartition(0);

                // Access symbol map (.c/.o/.v/.k) and bitmap index (.k/.v) to prove they never trigger hugepage hints
                Assert.assertNotNull(r1.getSymbolMapReader(3).valueOf(0));
                final IndexReader idxReader = r1.getIndexReader(0, 3, IndexReader.DIR_FORWARD);
                Assert.assertTrue(idxReader.isOpen());

                // Fixed-width .d columns >= 64 KiB: a.d, b.d, c.d, s.d, ts.d -> each advised ONCE
                Assert.assertEquals(1, trackingFf.countCallsEndingWith("a.d"));
                Assert.assertEquals(1, trackingFf.countCallsEndingWith("b.d"));
                Assert.assertEquals(1, trackingFf.countCallsEndingWith("c.d"));
                Assert.assertEquals(1, trackingFf.countCallsEndingWith("s.d"));
                Assert.assertEquals(1, trackingFf.countCallsEndingWith("ts.d"));
                Assert.assertEquals(5, trackingFf.hugePageCalls.size());

                // Never called on .i aux, var-size .d, or symbol/index files
                for (HugePageCall call : trackingFf.hugePageCalls) {
                    Assert.assertFalse("must never advise .i: " + call.path, call.path.endsWith(".i"));
                    Assert.assertFalse("must never advise var-size v.d: " + call.path, call.path.endsWith("v.d"));
                    Assert.assertFalse("must never advise var-size str.d: " + call.path, call.path.endsWith("str.d"));
                    Assert.assertFalse("must never advise .c: " + call.path, call.path.endsWith(".c"));
                    Assert.assertFalse("must never advise .o: " + call.path, call.path.endsWith(".o"));
                    Assert.assertFalse("must never advise .k: " + call.path, call.path.endsWith(".k"));
                    Assert.assertFalse("must never advise .v: " + call.path, call.path.endsWith(".v"));
                    Assert.assertTrue("advised length must be >= minBytes", call.len >= 65_536);
                }

                // Second reader opens the same partition -> MmapCache HIT -> 0 additional hugepage calls & shared address!
                final long reuseBefore = Files.getMmapReuseCount();
                r2.openPartition(0);
                final long addr1 = r1.getColumn(TableReader.getPrimaryColumnIndex(r1.getColumnBase(0), 0)).getPageAddress(0);
                final long addr2 = r2.getColumn(TableReader.getPrimaryColumnIndex(r2.getColumnBase(0), 0)).getPageAddress(0);
                Assert.assertTrue(addr1 != 0);
                Assert.assertEquals("MmapCache sharing must not be bypassed by MADV_HUGEPAGE", addr1, addr2);
                Assert.assertTrue("expected MmapCache reuse count to increase", Files.getMmapReuseCount() > reuseBefore);
                Assert.assertEquals("MmapCache hit must emit 0 madviseHugePage calls", 5, trackingFf.hugePageCalls.size());
            }

            // Concurrent 8-thread race on a cold partition: all converge on same mapping and advise ONCE per column
            engine.releaseAllReaders();
            Files.getMmapCache().asyncMunmap();
            trackingFf.reset();

            final int readerN = 8;
            final TableReader[] readers = new TableReader[readerN];
            final long[] addresses = new long[readerN];
            final CyclicBarrier startBarrier = new CyclicBarrier(readerN);
            final SOCountDownLatch stopLatch = new SOCountDownLatch(readerN);
            final AtomicInteger errors = new AtomicInteger();
            try {
                for (int i = 0; i < readerN; i++) {
                    readers[i] = getReader("thp_t");
                }
                for (int i = 0; i < readerN; i++) {
                    final int idx = i;
                    new Thread(() -> {
                        try {
                            startBarrier.await();
                            readers[idx].openPartition(0);
                            addresses[idx] = readers[idx].getColumn(
                                    TableReader.getPrimaryColumnIndex(readers[idx].getColumnBase(0), 0)
                            ).getPageAddress(0);
                        } catch (Throwable e) {
                            LOG.error().$("concurrent reader open failed: ").$(e).$();
                            errors.incrementAndGet();
                        } finally {
                            Path.clearThreadLocals();
                            stopLatch.countDown();
                        }
                    }).start();
                }
                stopLatch.await();
                Assert.assertEquals(0, errors.get());
                for (int i = 0; i < readerN; i++) {
                    Assert.assertEquals(addresses[0], addresses[i]);
                }
                Assert.assertEquals(1, trackingFf.countCallsEndingWith("a.d"));
                Assert.assertEquals(1, trackingFf.countCallsEndingWith("b.d"));
                Assert.assertEquals(1, trackingFf.countCallsEndingWith("c.d"));
                Assert.assertEquals(1, trackingFf.countCallsEndingWith("s.d"));
                Assert.assertEquals(1, trackingFf.countCallsEndingWith("ts.d"));
                Assert.assertEquals(5, trackingFf.hugePageCalls.size());
            } finally {
                for (TableReader reader : readers) {
                    Misc.free(reader);
                }
            }
        });
    }

    @Test
    public void testAdditionalColumnTypesAndDroppedSlotReuseReset() throws Exception {
        final HugePageTrackingFilesFacade trackingFf = new HugePageTrackingFilesFacade(false);
        setProperty(PropertyKey.CAIRO_MMAP_HUGEPAGE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_MMAP_HUGEPAGE_MIN_BYTES, "64k"); // 65_536 bytes

        assertMemoryLeak(trackingFf, () -> {
            // Fixed-width columns: UUID (16B), IPv4 (4B), LONG256 (32B), TIMESTAMP (8B)
            // Var-size columns: DOUBLE[], BINARY (must NEVER be advised)
            execute(
                    "CREATE TABLE typed_thp (" +
                            "u UUID, ip IPv4, l256 LONG256, arr DOUBLE[], bin BINARY, ts TIMESTAMP" +
                            ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL"
            );
            // 20,000 rows:
            //   u.d    = 320 KiB >= 64 KiB -> advised ONCE
            //   ip.d   =  80 KiB >= 64 KiB -> advised ONCE
            //   l256.d = 640 KiB >= 64 KiB -> advised ONCE
            //   ts.d   = 160 KiB >= 64 KiB -> advised ONCE
            //   arr.i / arr.d / bin.i / bin.d > 64 KiB -> NEVER advised
            execute(
                    "INSERT INTO typed_thp " +
                            "SELECT rnd_uuid4(), (x::INT)::IPv4, to_long256(x, x + 1, x + 2, x + 3), " +
                            "ARRAY[x::DOUBLE, (x + 1)::DOUBLE, (x + 2)::DOUBLE], rnd_bin(32, 32, 0), " +
                            "timestamp_sequence('2020-01-01T00:00:00', 1_000_000L) " +
                            "FROM long_sequence(20000)"
            );
            engine.releaseAllReaders();
            trackingFf.reset();

            try (TableReader reader = getReader("typed_thp")) {
                reader.openPartition(0);
                Assert.assertEquals(1, trackingFf.countCallsEndingWith("u.d"));
                Assert.assertEquals(1, trackingFf.countCallsEndingWith("ip.d"));
                Assert.assertEquals(1, trackingFf.countCallsEndingWith("l256.d"));
                Assert.assertEquals(1, trackingFf.countCallsEndingWith("ts.d"));
                Assert.assertEquals(0, trackingFf.countCallsEndingWith("arr.d"));
                Assert.assertEquals(0, trackingFf.countCallsEndingWith("arr.i"));
                Assert.assertEquals(0, trackingFf.countCallsEndingWith("bin.d"));
                Assert.assertEquals(0, trackingFf.countCallsEndingWith("bin.i"));
                Assert.assertEquals(4, trackingFf.hugePageCalls.size());

                // Drop fixed-width column u and add var-size column v_reused reusing the slot:
                // hugePageMinBytes must reset to 0 so v_reused.d / v_reused.i emit 0 hints
                execute("ALTER TABLE typed_thp DROP COLUMN u");
                execute("ALTER TABLE typed_thp ADD COLUMN v_reused VARCHAR");
                execute(
                        "INSERT INTO typed_thp (ip, l256, arr, bin, ts, v_reused) " +
                                "SELECT (x::INT)::IPv4, to_long256(x, x + 1, x + 2, x + 3), " +
                                "ARRAY[x::DOUBLE, (x + 1)::DOUBLE], rnd_bin(32, 32, 0), " +
                                "timestamp_sequence('2020-01-01T08:00:00', 1_000_000L), " +
                                "'non_inlined_reused_slot_varchar_payload_' || x " +
                                "FROM long_sequence(10000)"
                );
                trackingFf.reset();
                Assert.assertTrue(reader.reload());
                reader.openPartition(0);
                for (HugePageCall call : trackingFf.hugePageCalls) {
                    Assert.assertFalse("reused var-size slot must never be advised: " + call.path, call.path.contains(Files.SEPARATOR + "v_reused."));
                    Assert.assertFalse("arr must never be advised: " + call.path, call.path.contains(Files.SEPARATOR + "arr."));
                    Assert.assertFalse("bin must never be advised: " + call.path, call.path.contains(Files.SEPARATOR + "bin."));
                }
            }
        });
    }

    @Test
    public void testSharedMmapCacheRemapCountGt1AdvisesNewVmaOnce() throws Exception {
        final HugePageTrackingFilesFacade trackingFf = new HugePageTrackingFilesFacade(false);
        setProperty(PropertyKey.CAIRO_MMAP_HUGEPAGE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_MMAP_HUGEPAGE_MIN_BYTES, "64k"); // 65_536 bytes

        assertMemoryLeak(trackingFf, () -> {
            execute(
                    "CREATE TABLE shared_remap_t (" +
                            "a LONG, ts TIMESTAMP" +
                            ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL"
            );
            // 10,000 rows -> 80,000 bytes (>= 65,536)
            execute(
                    "INSERT INTO shared_remap_t " +
                            "SELECT x, timestamp_sequence('2020-01-01T00:00:00', 1_000_000L) " +
                            "FROM long_sequence(10000)"
            );
            engine.releaseAllReaders();
            trackingFf.reset();

            try (TableReader r1 = getReader("shared_remap_t"); TableReader r2 = getReader("shared_remap_t")) {
                r1.openPartition(0);
                Assert.assertEquals(1, trackingFf.countCallsEndingWith("a.d"));
                Assert.assertEquals(1, trackingFf.countCallsEndingWith("ts.d"));
                Assert.assertEquals(2, trackingFf.hugePageCalls.size());

                // Reader 2 attaches to same cached mapping (MmapCache record.count becomes 2) -> 0 new hints
                r2.openPartition(0);
                final long oldAddr1 = r1.getColumn(TableReader.getPrimaryColumnIndex(r1.getColumnBase(0), 0)).getPageAddress(0);
                final long oldAddr2 = r2.getColumn(TableReader.getPrimaryColumnIndex(r2.getColumnBase(0), 0)).getPageAddress(0);
                Assert.assertEquals(oldAddr1, oldAddr2);
                Assert.assertEquals(2, trackingFf.hugePageCalls.size());

                // Grow partition to 15,000 rows (120,000 bytes):
                // Reader 1 remaps while record.count == 2 (> 1) -> allocates new VMA -> advised ONCE per column
                execute(
                        "INSERT INTO shared_remap_t " +
                                "SELECT x + 10000, timestamp_sequence('2020-01-01T04:00:00', 1_000_000L) " +
                                "FROM long_sequence(5000)"
                );
                trackingFf.reset();
                Assert.assertTrue(r1.reload());
                Assert.assertEquals(15_000, r1.size());
                final long newAddr1 = r1.getColumn(TableReader.getPrimaryColumnIndex(r1.getColumnBase(0), 0)).getPageAddress(0);
                Assert.assertNotEquals("count > 1 remap must allocate a new VMA", oldAddr1, newAddr1);
                Assert.assertEquals(1, trackingFf.countCallsEndingWith("a.d"));
                Assert.assertEquals(1, trackingFf.countCallsEndingWith("ts.d"));
                Assert.assertEquals(2, trackingFf.hugePageCalls.size());

                // Reader 2 remaps to the same 120,000-byte size -> hits Reader 1's cached VMA -> 0 extra hints!
                Assert.assertTrue(r2.reload());
                Assert.assertEquals(15_000, r2.size());
                final long newAddr2 = r2.getColumn(TableReader.getPrimaryColumnIndex(r2.getColumnBase(0), 0)).getPageAddress(0);
                Assert.assertEquals("Reader 2 must share Reader 1's new cached VMA", newAddr1, newAddr2);
                Assert.assertEquals(2, trackingFf.hugePageCalls.size());

                // Verify mapped data integrity on both readers
                Assert.assertEquals(15_000L, r1.getColumn(TableReader.getPrimaryColumnIndex(r1.getColumnBase(0), 0)).getLong(14_999L * Long.BYTES));
                Assert.assertEquals(15_000L, r2.getColumn(TableReader.getPrimaryColumnIndex(r2.getColumnBase(0), 0)).getLong(14_999L * Long.BYTES));
            }
        });
    }

    @Test
    public void testUnsupportedPlatformSkipsHugePageHints() throws Exception {
        final HugePageTrackingFilesFacade unsupportedFf = new HugePageTrackingFilesFacade(false, false);
        setProperty(PropertyKey.CAIRO_MMAP_HUGEPAGE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_MMAP_HUGEPAGE_MIN_BYTES, "16k");

        assertMemoryLeak(unsupportedFf, () -> {
            execute(
                    "CREATE TABLE unsupported_thp AS (" +
                            "SELECT x, timestamp_sequence('2020-01-01T00:00:00', 1_000_000L) ts FROM long_sequence(5000)" +
                            ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL"
            );
            engine.releaseAllReaders();
            unsupportedFf.reset();

            try (TableReader reader = getReader("unsupported_thp")) {
                reader.openPartition(0);
                Assert.assertEquals(0, unsupportedFf.hugePageCalls.size());
            }

            // Direct MemoryCMRImpl also short-circuits when isMadviseHugePageSupported() is false
            try (Path filePath = new Path().of(root).concat("unsupported_direct.d"); MemoryCMRImpl mem = new MemoryCMRImpl()) {
                final long fileSize = 32 * 1024;
                final long rwFd = unsupportedFf.openCleanRW(filePath.$(), fileSize);
                Assert.assertTrue(rwFd > 0);
                unsupportedFf.close(rwFd);
                mem.setHugePageMinBytes(16 * 1024);
                mem.of(unsupportedFf, filePath.$(), fileSize, fileSize, MemoryTag.MMAP_DEFAULT);
                Assert.assertEquals(0, unsupportedFf.hugePageCalls.size());
            }
            Assert.assertEquals(Files.MADV_HUGEPAGE > 0, FilesFacadeImpl.INSTANCE.isMadviseHugePageSupported());
        });
    }

    @Test
    public void testParquetDataAdvisedOnceAndMetadataSidecarNeverAdvised() throws Exception {
        final HugePageTrackingFilesFacade trackingFf = new HugePageTrackingFilesFacade(false);
        setProperty(PropertyKey.CAIRO_MMAP_HUGEPAGE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_MMAP_HUGEPAGE_MIN_BYTES, "32k"); // 32_768 bytes

        assertMemoryLeak(trackingFf, () -> {
            execute(
                    "CREATE TABLE pq_thp (" +
                            "a LONG, b DOUBLE, ts TIMESTAMP" +
                            ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL"
            );
            // Partition 0: large enough that data.parquet >= 32 KiB even under adaptive DELTA/BSS encoding
            execute(
                    "INSERT INTO pq_thp " +
                            "SELECT ((x * 2_654_435_761L) ^ (x * 1_597_334_677L)), " +
                            "(((x * 2_246_822_519L) & 1_048_575L) + 0.125) * 1.25, " +
                            "timestamp_sequence('2020-01-01T00:00:00', 1_000_000L) " +
                            "FROM long_sequence(10_000)"
            );
            // Partition 1: tiny (2 rows), data.parquet < 32 KiB
            execute(
                    "INSERT INTO pq_thp " +
                            "SELECT x, x * 1.25, timestamp_sequence('2020-01-02T00:00:00', 1_000_000L) " +
                            "FROM long_sequence(2)"
            );
            // Partition 2: active tail partition so partitions 0 and 1 are both historical and convert to Parquet
            execute(
                    "INSERT INTO pq_thp VALUES (1, 1.0, '2020-01-03T00:00:00')"
            );
            execute("ALTER TABLE pq_thp CONVERT PARTITION TO PARQUET WHERE ts < '2020-01-03'");
            engine.releaseAllReaders();
            trackingFf.reset();

            try (TableReader reader = getReader("pq_thp")) {
                Assert.assertEquals(PartitionFormat.PARQUET, reader.getPartitionFormatFromMetadata(0));
                Assert.assertEquals(PartitionFormat.PARQUET, reader.getPartitionFormatFromMetadata(1));
                reader.openPartition(0);
                Assert.assertEquals(1, trackingFf.hugePageCalls.size());
                final HugePageCall call = trackingFf.hugePageCalls.get(0);
                Assert.assertTrue("expected data.parquet, got: " + call.path, call.path.endsWith("data.parquet"));
                Assert.assertTrue("expected len >= 32768, got: " + call.len, call.len >= 32_768);

                // Partition 1 is < 32 KiB -> 0 additional calls
                reader.openPartition(1);
                Assert.assertEquals(1, trackingFf.hugePageCalls.size());
            }

            // Even with min.bytes = 1, _pm must NEVER receive a hugepage hint
            setProperty(PropertyKey.CAIRO_MMAP_HUGEPAGE_MIN_BYTES, "1");
            engine.releaseAllReaders();
            trackingFf.reset();

            try (TableReader reader = getReader("pq_thp")) {
                reader.openPartition(0);
                reader.openPartition(1);
                Assert.assertEquals(2, trackingFf.hugePageCalls.size());
                for (HugePageCall call : trackingFf.hugePageCalls) {
                    Assert.assertTrue("must only advise data.parquet, got: " + call.path, call.path.endsWith("data.parquet"));
                    Assert.assertFalse("_pm must never be advised: " + call.path, call.path.endsWith("_pm"));
                }
            }
        });
    }

    @Test
    public void testWorksAlongsideM1MapRONoCachePath() throws Exception {
        final HugePageTrackingFilesFacade trackingFf = new HugePageTrackingFilesFacade(true);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_INACTIVE_READER_MAX_OPEN_PARTITIONS, 4);
        setProperty(PropertyKey.CAIRO_MMAP_HUGEPAGE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_MMAP_HUGEPAGE_MIN_BYTES, "16k"); // 16_384 bytes

        assertMemoryLeak(trackingFf, () -> {
            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                // 10 daily partitions, 3,000 rows/day -> a.d is 24,000 bytes >= 16 KiB per partition
                execute(
                        "CREATE TABLE combo_t (" +
                                "a LONG, v VARCHAR, ts TIMESTAMP" +
                                ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL"
                );
                execute(
                        "INSERT INTO combo_t " +
                                "SELECT x, 'combo_non_inlined_payload_' || x || '_' || ((x * 2_654_435_761L) & 2_147_483_647L) || '_' || ((x * 1_597_334_677L) & 2_147_483_647L), " +
                                "timestamp_sequence('2020-01-01T00:00:00', 28_800_000L) " +
                                "FROM long_sequence(30_000)"
                );
                // Convert first 5 partitions to Parquet, leave last 5 partitions Native
                execute("ALTER TABLE combo_t CONVERT PARTITION TO PARQUET WHERE ts < '2020-01-06'");

                engine.releaseAllReaders();
                trackingFf.reset();

                // Drive explicit SEQUENTIAL_EVICT through PageFrameCursor (used by export/QWP) to exercise
                // M1 mapRONoCache alongside M2 hugepage hints on both Parquet and Native partitions.
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                try (
                        RecordCursorFactory factory = select("SELECT a, v FROM combo_t");
                        PageFrameCursor cursor = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC)
                ) {
                    cursor.setScanProfile(ReaderScanProfile.SEQUENTIAL_EVICT);
                    while (cursor.next() != null) {
                        // iterate all partitions
                    }
                }
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);

                // M1 mapRONoCache engaged for 5 Parquet (data.parquet) + 5 Native (a.d, v.i, v.d) = 20 files
                Assert.assertEquals(20, trackingFf.mmapNoCacheCount.get());
                Assert.assertEquals(20, trackingFf.sequentialCount.get());
                Assert.assertEquals(20, trackingFf.dontneedCount.get());

                // M2 hugepage hints fired ONLY for 5 Parquet data.parquet + 5 Native a.d = 10 files (NEVER v.i, v.d, _pm)
                Assert.assertEquals(5, trackingFf.countCallsEndingWith("data.parquet"));
                Assert.assertEquals(5, trackingFf.countCallsEndingWith("a.d"));
                Assert.assertEquals(0, trackingFf.countCallsEndingWith("v.i"));
                Assert.assertEquals(0, trackingFf.countCallsEndingWith("v.d"));
                Assert.assertEquals(0, trackingFf.countCallsEndingWith("_pm"));
                Assert.assertEquals(10, trackingFf.hugePageCalls.size());

                // Also verify full 2-pass cursor consistency via assertQuery().returns()
                assertQuery("SELECT sum(a), count(v) FROM combo_t")
                        .noLeakCheck()
                        .withContext(sqlExecutionContext)
                        .inferRandomAccess()
                        .inferTimestamp()
                        .sizeMayVary()
                        .returns("sum\tcount\n450015000\t30000\n");
            } finally {
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    private record HugePageCall(String path, long address, long len) {
    }

    private static final class HugePageTrackingFilesFacade extends TestFilesFacadeImpl {
        private static final int SYNTHETIC_SEQUENTIAL = Files.POSIX_MADV_SEQUENTIAL != -1 ? Files.POSIX_MADV_SEQUENTIAL : 2;
        private static final int SYNTHETIC_DONTNEED = Files.POSIX_MADV_DONTNEED != -1 ? Files.POSIX_MADV_DONTNEED : 4;

        private final ConcurrentHashMap<Long, String> addrToPath = new ConcurrentHashMap<>();
        private final AtomicInteger dontneedCount = new AtomicInteger();
        private final ConcurrentHashMap<Long, String> fdToPath = new ConcurrentHashMap<>();
        private final List<HugePageCall> hugePageCalls = new ArrayList<>();
        private final AtomicInteger mmapNoCacheCount = new AtomicInteger();
        private final AtomicInteger sequentialCount = new AtomicInteger();
        private final boolean simulateHugePageSupport;
        private final boolean simulateLinuxHints;

        private HugePageTrackingFilesFacade(boolean simulateLinuxHints) {
            this(simulateLinuxHints, true);
        }

        private HugePageTrackingFilesFacade(boolean simulateLinuxHints, boolean simulateHugePageSupport) {
            this.simulateLinuxHints = simulateLinuxHints;
            this.simulateHugePageSupport = simulateHugePageSupport;
        }

        @Override
        public int getPosixMadvDontneed() {
            return simulateLinuxHints ? SYNTHETIC_DONTNEED : super.getPosixMadvDontneed();
        }

        @Override
        public int getPosixMadvSequential() {
            return simulateLinuxHints ? SYNTHETIC_SEQUENTIAL : super.getPosixMadvSequential();
        }

        @Override
        public boolean isMadviseHugePageSupported() {
            return simulateHugePageSupport;
        }

        @Override
        public void madvise(long address, long len, int advise) {
            if (address != 0 && advise > -1) {
                if (advise == getPosixMadvSequential()) {
                    sequentialCount.incrementAndGet();
                } else if (advise == getPosixMadvDontneed()) {
                    dontneedCount.incrementAndGet();
                }
            }
            super.madvise(address, len, advise);
        }

        @Override
        public void madviseHugePage(long address, long len) {
            final String path = addrToPath.getOrDefault(address, "<unknown>");
            synchronized (hugePageCalls) {
                hugePageCalls.add(new HugePageCall(path, address, len));
            }
            super.madviseHugePage(address, len);
        }

        @Override
        public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
            final long addr = super.mmap(fd, len, offset, flags, memoryTag);
            if (addr != MAP_FAILED) {
                final String path = fdToPath.get(fd);
                if (path != null) {
                    addrToPath.put(addr, path);
                }
            }
            return addr;
        }

        @Override
        public long mmapNoCache(long fd, long len, long offset, int flags, int memoryTag) {
            final long addr = super.mmapNoCache(fd, len, offset, flags, memoryTag);
            if (addr != MAP_FAILED) {
                mmapNoCacheCount.incrementAndGet();
                final String path = fdToPath.get(fd);
                if (path != null) {
                    addrToPath.put(addr, path);
                }
            }
            return addr;
        }

        @Override
        public long mremap(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
            final long newAddr = super.mremap(fd, addr, previousSize, newSize, offset, mode, memoryTag);
            if (newAddr != MAP_FAILED) {
                final String path = fdToPath.get(fd);
                if (path != null) {
                    addrToPath.put(newAddr, path);
                }
            }
            return newAddr;
        }

        @Override
        public long mremapNoCache(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
            final long newAddr = super.mremapNoCache(fd, addr, previousSize, newSize, offset, mode, memoryTag);
            if (newAddr != MAP_FAILED) {
                final String path = fdToPath.get(fd);
                if (path != null) {
                    addrToPath.put(newAddr, path);
                }
            }
            return newAddr;
        }

        @Override
        public long openRO(LPSZ name) {
            final long fd = super.openRO(name);
            if (fd > -1) {
                fdToPath.put(fd, lpszToString(name));
            }
            return fd;
        }

        @Override
        public long openRONoCache(LPSZ name) {
            final long fd = super.openRONoCache(name);
            if (fd > -1) {
                fdToPath.put(fd, lpszToString(name));
            }
            return fd;
        }

        private static String lpszToString(LPSZ name) {
            return Utf8s.stringFromUtf8Bytes(name.ptr(), name.ptr() + name.size());
        }

        int countCallsEndingWith(String fileName) {
            final String suffix = Files.SEPARATOR + fileName;
            int count = 0;
            synchronized (hugePageCalls) {
                for (HugePageCall call : hugePageCalls) {
                    if (call.path.endsWith(suffix)) {
                        count++;
                    }
                }
            }
            return count;
        }

        void reset() {
            synchronized (hugePageCalls) {
                hugePageCalls.clear();
            }
            mmapNoCacheCount.set(0);
            sequentialCount.set(0);
            dontneedCount.set(0);
        }
    }
}
