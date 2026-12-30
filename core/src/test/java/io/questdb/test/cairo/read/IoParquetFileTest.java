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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.read.FileReadPool;
import io.questdb.cairo.read.FileReadQueue;
import io.questdb.cairo.read.IoParquetFile;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Tests {@link IoParquetFile} descriptor opening and {@code POSIX_FADV_RANDOM} advisory behavior
 * across buffered ({@code isDirect=false}) and direct ({@code isDirect=true}) explicit-IO paths,
 * including fault cleanup when {@code fadvise} fails.
 */
public class IoParquetFileTest extends AbstractCairoTest {

    @Test
    public void testOpenFdBufferedCallsFadviseRandomAndDirectSkipsIt() throws Exception {
        assertMemoryLeak(() -> {
            final String fileName = "fadvise_open_fd.parquet";
            createTestParquetFile("src_open_fd", fileName, 200);

            final CopyOnWriteArrayList<FadviseCall> fadviseCalls = new CopyOnWriteArrayList<>();
            final AtomicLong lastNoCacheFd = new AtomicLong(-1);
            final FilesFacade spyFf = new TestFilesFacadeImpl() {
                @Override
                public void fadvise(long fd, long offset, long len, int advise) {
                    fadviseCalls.add(new FadviseCall(fd, offset, len, advise));
                    super.fadvise(fd, offset, len, advise);
                }

                @Override
                public long openRONoCache(LPSZ name) {
                    final long fd = super.openRONoCache(name);
                    if (Utf8s.endsWithAscii(name, fileName)) {
                        lastNoCacheFd.set(fd);
                    }
                    return fd;
                }
            };

            try (Path p = new Path().of(root).concat(fileName)) {
                // 1. Buffered openFd calls fadvise(fd, 0, 0, Files.POSIX_FADV_RANDOM) once.
                final long bufferedFd = IoParquetFile.openFd(spyFf, p.$(), false);
                try {
                    Assert.assertEquals(lastNoCacheFd.get(), bufferedFd);
                    Assert.assertEquals(1, fadviseCalls.size());
                    final FadviseCall call = fadviseCalls.get(0);
                    Assert.assertEquals(bufferedFd, call.fd);
                    Assert.assertEquals(0L, call.offset);
                    Assert.assertEquals(0L, call.len);
                    Assert.assertEquals(Files.POSIX_FADV_RANDOM, call.advise);
                } finally {
                    Assert.assertTrue(spyFf.close(bufferedFd));
                }

                // 2. Direct openFd (O_DIRECT) must NOT call fadvise.
                fadviseCalls.clear();
                final long directFd = IoParquetFile.openFd(spyFf, p.$(), true);
                try {
                    Assert.assertTrue(directFd >= 0);
                    Assert.assertEquals(0, fadviseCalls.size());
                } finally {
                    Assert.assertTrue(spyFf.close(directFd));
                }
            }
        });
    }

    @Test
    public void testOpenFdFadviseFailureClosesFdAndFoldsCloseFailure() throws Exception {
        assertMemoryLeak(() -> {
            final String fileName = "fadvise_fail.parquet";
            createTestParquetFile("src_fadvise_fail", fileName, 50);

            // 1. Normal close succeeds when fadvise throws: FD is closed without leaking.
            final AtomicLong openedFd = new AtomicLong(-1);
            final AtomicLong closedFd = new AtomicLong(-1);
            final FilesFacade throwingFadviseFf = new TestFilesFacadeImpl() {
                @Override
                public boolean close(long fd) {
                    closedFd.set(fd);
                    return super.close(fd);
                }

                @Override
                public void fadvise(long fd, long offset, long len, int advise) {
                    throw new RuntimeException("injected fadvise failure");
                }

                @Override
                public long openRONoCache(LPSZ name) {
                    final long fd = super.openRONoCache(name);
                    openedFd.set(fd);
                    return fd;
                }
            };

            try (Path p = new Path().of(root).concat(fileName)) {
                final RuntimeException err = Assert.assertThrows(
                        RuntimeException.class,
                        () -> IoParquetFile.openFd(throwingFadviseFf, p.$(), false)
                );
                Assert.assertEquals("injected fadvise failure", err.getMessage());
                Assert.assertTrue("fd must have been opened", openedFd.get() >= 0);
                Assert.assertEquals("fd must be closed on fadvise failure", openedFd.get(), closedFd.get());
                Assert.assertEquals(0, err.getSuppressed().length);
            }

            // 2. When close() also returns false during cleanup, close failure is folded as suppressed.
            final AtomicBoolean isClosedRealFd = new AtomicBoolean();
            final FilesFacade doubleFailFf = new TestFilesFacadeImpl() {
                @Override
                public boolean close(long fd) {
                    isClosedRealFd.set(super.close(fd));
                    return false;
                }

                @Override
                public void fadvise(long fd, long offset, long len, int advise) {
                    throw new RuntimeException("primary fadvise error");
                }
            };

            try (Path p = new Path().of(root).concat(fileName)) {
                final RuntimeException err = Assert.assertThrows(
                        RuntimeException.class,
                        () -> IoParquetFile.openFd(doubleFailFf, p.$(), false)
                );
                Assert.assertEquals("primary fadvise error", err.getMessage());
                Assert.assertTrue(isClosedRealFd.get());
                Assert.assertEquals(1, err.getSuppressed().length);
                Assert.assertTrue(err.getSuppressed()[0] instanceof CairoException);
                TestUtils.assertContains(((CairoException) err.getSuppressed()[0]).getFlyweightMessage(), "could not close parquet file");
            }
        });
    }

    @Test
    public void testOpenSyncAsyncAndReadFooterOnlyAndReadParquetScanFadvise() throws Exception {
        assertMemoryLeak(() -> {
            final String fileName = "fadvise_scan.parquet";
            createTestParquetFile("src_scan", fileName, 300);

            final CopyOnWriteArrayList<FadviseCall> fadviseCalls = new CopyOnWriteArrayList<>();
            final FilesFacade spyFf = new TestFilesFacadeImpl() {
                @Override
                public void fadvise(long fd, long offset, long len, int advise) {
                    fadviseCalls.add(new FadviseCall(fd, offset, len, advise));
                    super.fadvise(fd, offset, len, advise);
                }
            };

            // 1. readFooterOnly: buffered advises POSIX_FADV_RANDOM; direct does not.
            try (Path p = new Path().of(root).concat(fileName); ParquetFileDecoder decoder = new ParquetFileDecoder()) {
                IoParquetFile.readFooterOnly(spyFf, p.$(), false, decoder);
                Assert.assertEquals(300L, decoder.metadata().getRowCount());
                Assert.assertEquals(1, fadviseCalls.size());
                assertRandomFadvise(fadviseCalls.get(0));

                fadviseCalls.clear();
                decoder.close();
                IoParquetFile.readFooterOnly(spyFf, p.$(), true, decoder);
                Assert.assertEquals(300L, decoder.metadata().getRowCount());
                Assert.assertEquals(0, fadviseCalls.size());
            }

            // 2. IoParquetFile.open synchronous (queue == null) and asynchronous (FileReadPool).
            try (Path p = new Path().of(root).concat(fileName);
                 FileReadPool pool = new FileReadPool(spyFf, 2)) {
                fadviseCalls.clear();
                final IoParquetFile syncBuffered = new IoParquetFile(spyFf, () -> {
                });
                try {
                    Assert.assertTrue(syncBuffered.open(p, false, null));
                    syncBuffered.checkOpen();
                    Assert.assertEquals(300L, syncBuffered.getDecoder().metadata().getRowCount());
                    Assert.assertEquals(1, fadviseCalls.size());
                    Assert.assertEquals(syncBuffered.getFd(), fadviseCalls.get(0).fd);
                    assertRandomFadvise(fadviseCalls.get(0));
                } finally {
                    syncBuffered.release();
                    syncBuffered.closePath();
                }

                fadviseCalls.clear();
                final CountDownLatch asyncDone = new CountDownLatch(1);
                final FileReadQueue queue = pool.acquireQueue();
                final IoParquetFile asyncBuffered = new IoParquetFile(spyFf, asyncDone::countDown);
                try {
                    Assert.assertTrue(asyncBuffered.open(p, false, queue));
                    Assert.assertTrue("timed out waiting for async open", asyncDone.await(10, TimeUnit.SECONDS));
                    Assert.assertNull(asyncBuffered.getPendingOpen());
                    asyncBuffered.checkOpen();
                    Assert.assertEquals(300L, asyncBuffered.getDecoder().metadata().getRowCount());
                    Assert.assertEquals(1, fadviseCalls.size());
                    Assert.assertEquals(asyncBuffered.getFd(), fadviseCalls.get(0).fd);
                    assertRandomFadvise(fadviseCalls.get(0));
                } finally {
                    asyncBuffered.release();
                    asyncBuffered.closePath();
                    queue.close();
                }

                fadviseCalls.clear();
                final IoParquetFile syncDirect = new IoParquetFile(spyFf, () -> {
                });
                try {
                    Assert.assertTrue(syncDirect.open(p, true, null));
                    syncDirect.checkOpen();
                    Assert.assertEquals(300L, syncDirect.getDecoder().metadata().getRowCount());
                    Assert.assertEquals(0, fadviseCalls.size());
                } finally {
                    syncDirect.release();
                    syncDirect.closePath();
                }
            }

            // 3. End-to-end read_parquet() via IoParquetScan in ScanReadMode.IO vs ScanReadMode.DIRECT_IO.
            final AtomicInteger openNoCacheCount = new AtomicInteger();
            final AtomicInteger openDirectCount = new AtomicInteger();
            final FilesFacade scanSpyFf = new TestFilesFacadeImpl() {
                @Override
                public void fadvise(long fd, long offset, long len, int advise) {
                    fadviseCalls.add(new FadviseCall(fd, offset, len, advise));
                    super.fadvise(fd, offset, len, advise);
                }

                @Override
                public long openRODirect(LPSZ name) {
                    if (Utf8s.endsWithAscii(name, fileName)) {
                        openDirectCount.incrementAndGet();
                    }
                    return super.openRODirect(name);
                }

                @Override
                public long openRONoCache(LPSZ name) {
                    if (Utf8s.endsWithAscii(name, fileName)) {
                        openNoCacheCount.incrementAndGet();
                    }
                    return super.openRONoCache(name);
                }
            };

            final String expected = "c\ts\n300\t45150\n";
            for (ScanReadMode mode : new ScanReadMode[]{ScanReadMode.IO, ScanReadMode.DIRECT_IO}) {
                fadviseCalls.clear();
                openNoCacheCount.set(0);
                openDirectCount.set(0);
                final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public ScanReadMode getBatchReadMode() {
                        return mode;
                    }

                    @Override
                    public int getBatchReadWorkerCount() {
                        return 2;
                    }

                    @Override
                    public FilesFacade getFilesFacade() {
                        return scanSpyFf;
                    }

                    @Override
                    public CharSequence getSqlCopyInputRoot() {
                        return root;
                    }

                    @Override
                    public ScanReadMode resolveBatchReadMode() {
                        return mode;
                    }
                };
                try (
                        CairoEngine eng = new CairoEngine(cfg);
                        SqlCompiler compiler = eng.getSqlCompiler();
                        SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(eng, 2)
                ) {
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    final String sql = "SELECT count() c, sum(id) s FROM read_parquet('" + fileName + "')";
                    final StringSink actual = new StringSink();
                    try (
                            RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory();
                            RecordCursor cursor = factory.getCursor(ctx)
                    ) {
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                    }
                    TestUtils.assertEquals(expected, actual);
                }
                if (mode == ScanReadMode.IO) {
                    Assert.assertTrue("expected buffered openRONoCache calls", openNoCacheCount.get() > 0);
                    Assert.assertEquals(0, openDirectCount.get());
                    Assert.assertEquals(
                            "each buffered Parquet open must call fadvise once",
                            openNoCacheCount.get(),
                            fadviseCalls.size()
                    );
                    for (FadviseCall call : fadviseCalls) {
                        assertRandomFadvise(call);
                    }
                } else {
                    Assert.assertTrue("expected direct openRODirect calls", openDirectCount.get() > 0);
                    Assert.assertEquals(0, openNoCacheCount.get());
                    Assert.assertEquals("DIRECT_IO must not call fadvise", 0, fadviseCalls.size());
                }
            }
        });
    }

    private static void assertRandomFadvise(FadviseCall call) {
        Assert.assertTrue("expected valid fd", call.fd >= 0);
        Assert.assertEquals(0L, call.offset);
        Assert.assertEquals(0L, call.len);
        Assert.assertEquals(Files.POSIX_FADV_RANDOM, call.advise);
    }

    private void createTestParquetFile(String tableName, String fileName, int rows) throws Exception {
        execute("CREATE TABLE " + tableName
                + " AS (SELECT x::LONG id, ('val_' || x)::VARCHAR v, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts"
                + " FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        try (
                Path outPath = new Path().of(root).concat(fileName);
                TableReader reader = getReader(tableName);
                PartitionDescriptor descriptor = new PartitionDescriptor()
        ) {
            PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
            PartitionEncoder.encodeWithOptions(
                    descriptor,
                    outPath,
                    ParquetCompression.packCompressionCodecLevel(ParquetCompression.COMPRESSION_UNCOMPRESSED, 0),
                    true,
                    false,
                    100,
                    1024,
                    ParquetVersion.PARQUET_VERSION_V1,
                    0.0
            );
        }
    }

    private record FadviseCall(long fd, long offset, long len, int advise) {
    }
}
