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

package io.questdb.test.cutlass.text;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cutlass.text.Atomicity;
import io.questdb.cutlass.text.CopyImportRequestJob;
import io.questdb.cutlass.text.CopySimdCsvImporter;
import io.questdb.cutlass.text.ParallelCsvFileImporter;
import io.questdb.cutlass.text.SerialCsvFileImporter;
import io.questdb.cutlass.text.TextImportException;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.engine.functions.table.ReadCsvRecordCursorFactory;
import io.questdb.std.FilesFacade;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.File;
import java.io.FileOutputStream;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class CsvImportAndReadHardeningTest extends AbstractCairoTest {

    @BeforeClass
    public static void setUpStatic() throws Exception {
        inputRoot = TestUtils.unchecked(() -> temp.newFolder("csv_hardening_in_" + System.nanoTime()).getAbsolutePath());
        inputWorkRoot = TestUtils.unchecked(() -> temp.newFolder("csv_hardening_work_" + System.nanoTime()).getAbsolutePath());
        AbstractCairoTest.setUpStatic();
    }

    @After
    public void resetFlags() {
        CopySimdCsvImporter.setEnabledForTesting(true);
    }

    @Test
    public void testCopyStrayQuoteInHeaderFallsBackCleanly() throws Exception {
        final File dir = temp.newFolder("stray_hdr_quote_" + System.nanoTime());
        TestUtils.writeStringToFile(new File(dir, "unpart.csv"), "id,h5\"\n1,2\n3,4\n");
        TestUtils.writeStringToFile(
                new File(dir, "part.csv"),
                "id,h5\",ts\n1,2,2024-01-01T00:00:00.000000Z\n3,4,2024-01-02T00:00:00.000000Z\n"
        );
        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t_unpart (id INT, h5 INT)");
                runCopy("COPY t_unpart FROM 'unpart.csv' WITH HEADER true ON ERROR ABORT");
                assertQuery("SELECT id, h5 FROM t_unpart ORDER BY id")
                        .noLeakCheck()
                        .sizeMayVary()
                        .returns("""
                                id\th5
                                1\t2
                                3\t4
                                """);

                execute("CREATE TABLE t_part (id INT, h5 INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                runCopy("COPY t_part FROM 'part.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                assertQuery("SELECT id, h5, ts FROM t_part ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                id\th5\tts
                                1\t2\t2024-01-01T00:00:00.000000Z
                                3\t4\t2024-01-02T00:00:00.000000Z
                                """);
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testCopyUnpartitionedFirstRecordExceedsTwoMegabytesDoesNotImportHeader() throws Exception {
        final File dir = temp.newFolder("big_first_rec_" + System.nanoTime());
        final File csvFile = new File(dir, "wide_first.csv");
        final int bigLen = 2_600_000;
        final String bigPayload = "x".repeat(bigLen);
        try (FileOutputStream fos = new FileOutputStream(csvFile)) {
            fos.write("v,w\n".getBytes(StandardCharsets.UTF_8));
            fos.write(("1," + bigPayload + "\n").getBytes(StandardCharsets.UTF_8));
            fos.write("2,short_tail\n".getBytes(StandardCharsets.UTF_8));
        }

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t_wide (v INT, w VARCHAR)");
                runCopy("COPY t_wide FROM 'wide_first.csv' WITH HEADER true ON ERROR ABORT");
                assertQuery("SELECT v, length(w) len FROM t_wide ORDER BY v")
                        .noLeakCheck()
                        .sizeMayVary()
                        .returns("v\tlen\n1\t" + bigLen + "\n2\t10\n");
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testLegacyParallelCopyDroppedColumnAndReorderedSymbolsAcrossPartitions() throws Exception {
        final File dir = temp.newFolder("reordered_syms_" + System.nanoTime());
        final StringBuilder sb = new StringBuilder("ts,sym_b,id,sym_a\n");
        for (int day = 1; day <= 3; day++) {
            for (int r = 0; r < 10; r++) {
                sb.append("2024-03-0").append(day).append("T00:00:").append(r < 10 ? "0" + r : r).append(".000000Z,")
                        .append("B_d").append(day).append('_').append(r % 3).append(',')
                        .append(day * 100 + r).append(',')
                        .append("A_d").append(day).append('_').append(r % 4).append('\n');
            }
        }
        TestUtils.writeStringToFile(new File(dir, "syms.csv"), sb.toString());

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                execute("""
                        CREATE TABLE t_syms (
                            id INT,
                            drop_col INT,
                            sym_a SYMBOL,
                            sym_b SYMBOL,
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """);
                execute("ALTER TABLE t_syms DROP COLUMN drop_col");

                CopySimdCsvImporter.setEnabledForTesting(false);
                runCopy("COPY t_syms FROM 'syms.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");

                assertQuery("""
                        SELECT id, sym_a, sym_b
                        FROM t_syms
                        WHERE id IN (100, 105, 200, 205, 300, 309)
                        ORDER BY id
                        """)
                        .noLeakCheck()
                        .sizeMayVary()
                        .returns("""
                                id\tsym_a\tsym_b
                                100\tA_d1_0\tB_d1_0
                                105\tA_d1_1\tB_d1_2
                                200\tA_d2_0\tB_d2_0
                                205\tA_d2_1\tB_d2_2
                                300\tA_d3_0\tB_d3_0
                                309\tA_d3_1\tB_d3_0
                                """);
                assertQuery("SELECT count() FROM t_syms").noLeakCheck().noRandomAccess().expectSize().returns("count\n30\n");
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testLegacyParallelCopyPostingIndexTxnRebase() throws Exception {
        final File dir = temp.newFolder("posting_rebase_" + System.nanoTime());
        final StringBuilder sb = new StringBuilder("id,s,ts\n");
        for (int i = 0; i < 1_000; i++) {
            sb.append(i).append(",s").append(i % 7)
                    .append(",2024-04-01T00:")
                    .append(String.format("%02d:%02d", (i / 60) % 60, i % 60))
                    .append(".000000Z\n");
        }
        TestUtils.writeStringToFile(new File(dir, "posting.csv"), sb.toString());

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                execute("""
                        CREATE TABLE t_post_nonwal (
                            id INT,
                            s SYMBOL INDEX TYPE POSTING,
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """);
                execute("""
                        CREATE TABLE t_post_wal (
                            id INT,
                            s SYMBOL INDEX TYPE POSTING,
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL
                        """);

                CopySimdCsvImporter.setEnabledForTesting(false);
                runCopy("COPY t_post_nonwal FROM 'posting.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                runCopy("COPY t_post_wal FROM 'posting.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                drainWalQueue();

                final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
                try {
                    for (QueryEngine qe : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        sqlExecutionContext.setQueryEngine(qe);
                        for (String tbl : new String[]{"t_post_nonwal", "t_post_wal"}) {
                            assertQuery("SELECT count() FROM " + tbl + " WHERE s = 's3'")
                                    .noLeakCheck()
                                    .noRandomAccess()
                                    .expectSize()
                                    .returns("count\n143\n");
                            assertQuery("SELECT count() FROM " + tbl + " WHERE s != 's3'")
                                    .noLeakCheck()
                                    .noRandomAccess()
                                    .expectSize()
                                    .returns("count\n857\n");
                            assertQuery("SELECT count() FROM (SELECT DISTINCT s FROM " + tbl + ")")
                                    .noLeakCheck()
                                    .noRandomAccess()
                                    .expectSize()
                                    .returns("count\n7\n");
                        }
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(prevEngine);
                }

                // Directly verify PostingIndexUtils.rebaseTxnAtSeal with 4 KiB OS page size
                // (< KEY_FILE_RESERVED = 8192) on the partition's .pk file (simulating Linux x86_64).
                final FilesFacade smallPageFf = new TestFilesFacadeImpl() {
                    @Override
                    public long getPageSize() {
                        return 4096L;
                    }
                };
                final TableToken nonWalToken = engine.verifyTableName("t_post_nonwal");
                try (TableReader reader = engine.getReader(nonWalToken); Path partDir = new Path()) {
                    partDir.of(configuration.getDbRoot()).concat(nonWalToken);
                    TableUtils.setPathForNativePartition(
                            partDir,
                            reader.getMetadata().getTimestampType(),
                            reader.getPartitionedBy(),
                            reader.getPartitionTimestampByIndex(0),
                            reader.getTxFile().getPartitionNameTxn(0)
                    );
                    final int dirPlen = partDir.size();
                    final LPSZ pkPath = PostingIndexUtils.keyFileName(partDir, "s", -1L);
                    final long pkLenBefore = smallPageFf.length(pkPath);
                    Assert.assertTrue("expected .pk file >= KEY_FILE_RESERVED", pkLenBefore >= PostingIndexUtils.KEY_FILE_RESERVED);
                    PostingIndexUtils.rebaseTxnAtSeal(smallPageFf, partDir, dirPlen, "s", -1L, 0L, false);
                    Assert.assertEquals("rebase must preserve exact .pk file length", pkLenBefore, smallPageFf.length(pkPath));
                }
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testReadCsvAndCopyAllowAppendOnlyGrowthAfterNewlineAndRejectOverwrite() throws Exception {
        final File dir = temp.newFolder("append_growth_" + System.nanoTime());
        final File csvFile = new File(dir, "growing.csv");
        final StringBuilder initial = new StringBuilder("id,val\n");
        for (int i = 1; i <= 4_000; i++) {
            initial.append(i).append(",row_").append(i).append("_padding_0123456789abcdef\n");
        }
        final String initialContent = initial.toString();

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            // 1. read_csv succeeds across engines & modes when new complete lines are appended mid-read.
            final AtomicBoolean armAppend = new AtomicBoolean();
            final AtomicBoolean appended = new AtomicBoolean();
            final AtomicLong trackedFd = new AtomicLong(-1L);
            final AtomicInteger readCount = new AtomicInteger();
            final FilesFacade appendOnReadFf = new TestFilesFacadeImpl() {
                @Override
                public long openRODirect(LPSZ name) {
                    final long fd = super.openRODirect(name);
                    if (Utf8s.endsWithAscii(name, "growing.csv")) {
                        trackedFd.set(fd);
                        readCount.set(0);
                    }
                    return fd;
                }

                @Override
                public long openRONoCache(LPSZ name) {
                    final long fd = super.openRONoCache(name);
                    if (Utf8s.endsWithAscii(name, "growing.csv")) {
                        trackedFd.set(fd);
                        readCount.set(0);
                    }
                    return fd;
                }

                @Override
                public long read(long fd, long buf, long len, long offset) {
                    final long n = super.read(fd, buf, len, offset);
                    if (armAppend.get() && fd == trackedFd.get() && len > 8_192 && appended.compareAndSet(false, true)) {
                        try (FileOutputStream fos = new FileOutputStream(csvFile, true)) {
                            fos.write("99999,appended_during_read\n".getBytes(StandardCharsets.UTF_8));
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    }
                    return n;
                }
            };

            assertMemoryLeak(appendOnReadFf, () -> {
                final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
                try {
                    for (QueryEngine qe : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        sqlExecutionContext.setQueryEngine(qe);
                        final String[] modes = qe == QueryEngine.LEGACY ? new String[]{"mmap"} : new String[]{"mmap", "io", "direct_io"};
                        for (String mode : modes) {
                            TestUtils.writeStringToFile(csvFile, initialContent);
                            armAppend.set(false);
                            appended.set(false);
                            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                            // Compile first, then arm the mid-read append so growth occurs during cursor read.
                            sink.clear();
                            try (RecordCursorFactory factory = select("SELECT count() c, max(id) m FROM read_csv('growing.csv')")) {
                                armAppend.set(true);
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    println(factory, cursor);
                                } finally {
                                    armAppend.set(false);
                                }
                            }
                            TestUtils.assertEquals("c\tm\n4000\t4000\n", sink);
                            Assert.assertTrue("expected mid-read append to trigger for " + qe + "/" + mode, appended.get());
                            // A subsequent query sees the newly appended row.
                            assertExactSql("SELECT count() c, max(id) m FROM read_csv('growing.csv')", "c\tm\n4001\t99999\n");
                        }
                    }
                } finally {
                    armAppend.set(false);
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                    sqlExecutionContext.setQueryEngine(prevEngine);
                }

                // 2. Serial COPY also allows append-only growth past trailing newline and commits exact initial snapshot.
                TestUtils.writeStringToFile(csvFile, initialContent);
                appended.set(false);
                armAppend.set(true);
                execute("CREATE TABLE t_grow_ser (id INT, val VARCHAR)");
                try (SerialCsvFileImporter importer = new SerialCsvFileImporter(engine)) {
                    importer.of("t_grow_ser", "growing.csv", 1L, (byte) ',', null, null, true, () -> false, Atomicity.SKIP_ALL);
                    importer.process(AllowAllSecurityContext.INSTANCE);
                } finally {
                    armAppend.set(false);
                }
                assertQuery("SELECT count() c, max(id) m FROM t_grow_ser")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("c\tm\n4000\t4000\n");
                Assert.assertTrue("expected mid-read append during serial COPY", appended.get());
            });

            // 3. Concurrent in-place overwrite (same size) still fails cleanly on read_csv and COPY.
            final AtomicBoolean armOverwrite = new AtomicBoolean();
            final AtomicBoolean overwritten = new AtomicBoolean();
            final AtomicLong owFd = new AtomicLong(-1L);
            final AtomicInteger owReads = new AtomicInteger();
            final FilesFacade overwriteOnReadFf = new TestFilesFacadeImpl() {
                @Override
                public long openRODirect(LPSZ name) {
                    final long fd = super.openRODirect(name);
                    if (Utf8s.endsWithAscii(name, "growing.csv")) {
                        owFd.set(fd);
                        owReads.set(0);
                    }
                    return fd;
                }

                @Override
                public long openRONoCache(LPSZ name) {
                    final long fd = super.openRONoCache(name);
                    if (Utf8s.endsWithAscii(name, "growing.csv")) {
                        owFd.set(fd);
                        owReads.set(0);
                    }
                    return fd;
                }

                @Override
                public long read(long fd, long buf, long len, long offset) {
                    final long n = super.read(fd, buf, len, offset);
                    if (armOverwrite.get() && fd == owFd.get() && len > 8_192 && overwritten.compareAndSet(false, true)) {
                        try (RandomAccessFile raf = new RandomAccessFile(csvFile, "rw")) {
                            raf.seek(0);
                            raf.write("XX".getBytes(StandardCharsets.US_ASCII));
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    }
                    return n;
                }
            };
            assertMemoryLeak(overwriteOnReadFf, () -> {
                final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
                try {
                    for (QueryEngine qe : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        sqlExecutionContext.setQueryEngine(qe);
                        TestUtils.writeStringToFile(csvFile, initialContent);
                        armOverwrite.set(false);
                        overwritten.set(false);
                        try (RecordCursorFactory factory = select("SELECT count() c FROM read_csv('growing.csv')")) {
                            armOverwrite.set(true);
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                while (cursor.hasNext()) {
                                    // drain until end-of-read validation
                                }
                                Assert.fail("expected CairoException on concurrent in-place overwrite for " + qe);
                            } catch (CairoException expected) {
                                TestUtils.assertContains(expected.getFlyweightMessage(), "changed while it was read");
                            } finally {
                                armOverwrite.set(false);
                            }
                        }
                        Assert.assertTrue("expected overwrite to trigger for " + qe, overwritten.get());
                    }
                } finally {
                    armOverwrite.set(false);
                    sqlExecutionContext.setQueryEngine(prevEngine);
                }

                TestUtils.writeStringToFile(csvFile, initialContent);
                overwritten.set(false);
                armOverwrite.set(true);
                execute("CREATE TABLE t_ow_ser (id INT, val VARCHAR)");
                try (SerialCsvFileImporter importer = new SerialCsvFileImporter(engine)) {
                    importer.of("t_ow_ser", "growing.csv", 2L, (byte) ',', null, null, true, () -> false, Atomicity.SKIP_ALL);
                    importer.process(AllowAllSecurityContext.INSTANCE);
                    Assert.fail("expected TextImportException on concurrent in-place overwrite");
                } catch (TextImportException expected) {
                    TestUtils.assertContains(expected.getMessage(), "modified concurrently");
                } finally {
                    armOverwrite.set(false);
                }
                assertQuery("SELECT count() FROM t_ow_ser").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            });

            // 4. Concurrent mid-file overwrite combined with append growth must fail cleanly
            //    (never silently mix old and new rows) for both small (<= 256 KiB) and large (> 256 KiB) files.
            final StringBuilder large = new StringBuilder("id,val\n");
            for (int i = 1; i <= 25_000; i++) {
                large.append(i).append(",orig_").append(i).append("_padding_0123456789abcdef\n");
            }
            final String largeContent = large.toString();
            Assert.assertTrue("expected large file > 256 KiB", largeContent.length() > ReadCsvRecordCursorFactory.FileIdentity.FULL_HASH_MAX_BYTES);

            final AtomicBoolean armMidOverwriteAndGrow = new AtomicBoolean();
            final AtomicBoolean midOverwrittenAndGrown = new AtomicBoolean();
            final AtomicLong mixFd = new AtomicLong(-1L);
            final FilesFacade midOverwriteGrowFf = new TestFilesFacadeImpl() {
                @Override
                public long openRODirect(LPSZ name) {
                    final long fd = super.openRODirect(name);
                    if (Utf8s.endsWithAscii(name, "growing.csv")) {
                        mixFd.set(fd);
                    }
                    return fd;
                }

                @Override
                public long openRONoCache(LPSZ name) {
                    final long fd = super.openRONoCache(name);
                    if (Utf8s.endsWithAscii(name, "growing.csv")) {
                        mixFd.set(fd);
                    }
                    return fd;
                }

                @Override
                public long read(long fd, long buf, long len, long offset) {
                    final long n = super.read(fd, buf, len, offset);
                    if (armMidOverwriteAndGrow.get() && fd == mixFd.get() && len > 8_192 && midOverwrittenAndGrown.compareAndSet(false, true)) {
                        try (RandomAccessFile raf = new RandomAccessFile(csvFile, "rw")) {
                            final long fileLen = raf.length();
                            // Overwrite the middle well outside the first/last 4 KiB and append a line at EOF.
                            raf.seek(fileLen / 2L);
                            raf.write("ZZZZZZZZ".getBytes(StandardCharsets.US_ASCII));
                            raf.seek(fileLen);
                            raf.write("999999,appended_after_mid_overwrite\n".getBytes(StandardCharsets.UTF_8));
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    }
                    return n;
                }
            };
            assertMemoryLeak(midOverwriteGrowFf, () -> {
                final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
                try {
                    for (String content : new String[]{initialContent, largeContent}) {
                        for (QueryEngine qe : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                            sqlExecutionContext.setQueryEngine(qe);
                            TestUtils.writeStringToFile(csvFile, content);
                            armMidOverwriteAndGrow.set(false);
                            midOverwrittenAndGrown.set(false);
                            try (RecordCursorFactory factory = select("SELECT count() c FROM read_csv('growing.csv')")) {
                                armMidOverwriteAndGrow.set(true);
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    while (cursor.hasNext()) {
                                        // drain until verification fails
                                    }
                                    Assert.fail("expected CairoException on concurrent mid-file overwrite + growth for " + qe + " (len=" + content.length() + ")");
                                } catch (CairoException expected) {
                                    TestUtils.assertContains(expected.getFlyweightMessage(), "changed while it was read");
                                } finally {
                                    armMidOverwriteAndGrow.set(false);
                                }
                            }
                            Assert.assertTrue("expected mid-overwrite+grow hook to fire for " + qe, midOverwrittenAndGrown.get());
                        }

                        // Serial COPY must also reject concurrent mid-file overwrite + growth and roll back.
                        TestUtils.writeStringToFile(csvFile, content);
                        midOverwrittenAndGrown.set(false);
                        armMidOverwriteAndGrow.set(true);
                        final String tbl = "t_mix_ser_" + content.length();
                        execute("CREATE TABLE " + tbl + " (id INT, val VARCHAR)");
                        try (SerialCsvFileImporter importer = new SerialCsvFileImporter(engine)) {
                            importer.of(tbl, "growing.csv", 3L, (byte) ',', null, null, true, () -> false, Atomicity.SKIP_ALL);
                            importer.process(AllowAllSecurityContext.INSTANCE);
                            Assert.fail("expected TextImportException on concurrent mid-file overwrite + growth (len=" + content.length() + ")");
                        } catch (TextImportException expected) {
                            TestUtils.assertContains(expected.getMessage(), "modified concurrently");
                        } finally {
                            armMidOverwriteAndGrow.set(false);
                        }
                        assertQuery("SELECT count() FROM " + tbl).noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
                    }
                } finally {
                    armMidOverwriteAndGrow.set(false);
                    sqlExecutionContext.setQueryEngine(prevEngine);
                }
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testSerialCopyReportsInitialReadErrorInsteadOfSilentSuccess() throws Exception {
        final File dir = temp.newFolder("serial_read_err_" + System.nanoTime());
        final File csvFile = new File(dir, "fail_read.csv");
        TestUtils.writeStringToFile(csvFile, "id,val\n1,a\n2,b\n");

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            final AtomicLong trackedFd = new AtomicLong(-1L);
            final FilesFacade failingReadFf = new TestFilesFacadeImpl() {
                @Override
                public long openRONoCache(LPSZ name) {
                    final long fd = super.openRONoCache(name);
                    if (Utf8s.endsWithAscii(name, "fail_read.csv")) {
                        trackedFd.set(fd);
                    }
                    return fd;
                }

                @Override
                public long read(long fd, long buf, long len, long offset) {
                    if (fd == trackedFd.get() && len > 0 && offset == 0 && len < 4_096) {
                        return -1L;
                    }
                    return super.read(fd, buf, len, offset);
                }
            };
            assertMemoryLeak(failingReadFf, () -> {
                execute("CREATE TABLE t_read_err (id INT, val VARCHAR)");
                try (SerialCsvFileImporter importer = new SerialCsvFileImporter(engine)) {
                    importer.of("t_read_err", "fail_read.csv", 1L, (byte) ',', null, null, true, () -> false, Atomicity.SKIP_ALL);
                    importer.process(AllowAllSecurityContext.INSTANCE);
                    Assert.fail("expected TextImportException when initial read fails");
                } catch (TextImportException expected) {
                    TestUtils.assertContains(expected.getMessage(), "could not read file");
                }
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    @Test
    public void testReadCsvReplacedFileDoesNotUseCachedFd() throws Exception {
        final File dir = temp.newFolder("replace_csv_" + System.nanoTime());
        final File target = new File(dir, "swap.csv");
        final File replacement = new File(dir, "swap_new.csv");
        TestUtils.writeStringToFile(target, "id,name\n1,old_a\n2,old_b\n");

        final String oldInputRoot = inputRoot;
        inputRoot = dir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
                try {
                    for (QueryEngine qe : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        sqlExecutionContext.setQueryEngine(qe);
                        TestUtils.writeStringToFile(target, "id,name\n1,old_a\n2,old_b\n");
                        assertExactSql("SELECT id, name FROM read_csv('swap.csv') ORDER BY id", "id\tname\n1\told_a\n2\told_b\n");

                        // Atomically replace with a different inode of identical byte length.
                        TestUtils.writeStringToFile(replacement, "id,name\n3,new_x\n4,new_y\n");
                        Files.move(replacement.toPath(), target.toPath(), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);

                        assertExactSql("SELECT id, name FROM read_csv('swap.csv') ORDER BY id", "id\tname\n3\tnew_x\n4\tnew_y\n");
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(prevEngine);
                }
            });
        } finally {
            inputRoot = oldInputRoot;
        }
    }

    private void assertExactSql(String sql, String expected) throws Exception {
        sink.clear();
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            println(factory, cursor);
        }
        TestUtils.assertEquals(expected, sink);
    }

    private void runCopy(String sql) throws Exception {
        try (CopyImportRequestJob job = new CopyImportRequestJob(engine, 2)) {
            try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                while (cursor.hasNext()) {
                    // consume copy id row
                }
            }
            job.drain(0);
        }
    }
}
