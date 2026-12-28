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

package io.questdb.test.griffin.batch;

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.ParquetColumnResolver;
import io.questdb.cairo.sql.ParquetFrameBuffers;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cutlass.parquet.CopyExportRequestJob;
import io.questdb.cutlass.parquet.ParquetExportMode;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.File;
import java.util.Arrays;
import java.util.Collection;

/**
 * End-to-end integration tests for P2 uncompressed {@code PLAIN} fixed-width zero-copy direct reads
 * across {@code mmap}, {@code io}, and {@code direct_io}.
 */
@RunWith(Parameterized.class)
public class ParquetPlainZeroCopyTest extends AbstractCairoTest {
    private final boolean isDirect;
    private final String readMode;

    public ParquetPlainZeroCopyTest(String readMode, boolean isDirect) {
        this.readMode = readMode;
        this.isDirect = isDirect;
    }

    @Parameterized.Parameters(name = "mode={0},direct={1}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][]{
                {"mmap", false},
                {"io", false},
                {"io", true},
        });
    }

    @BeforeClass
    public static void setUpStatic() throws Exception {
        exportRoot = TestUtils.unchecked(() -> temp.newFolder("zc_export").getAbsolutePath());
        inputRoot = exportRoot;
        staticOverrides.setProperty(PropertyKey.CAIRO_SQL_COPY_ROOT, exportRoot);
        staticOverrides.setProperty(PropertyKey.CAIRO_SQL_COPY_EXPORT_ROOT, exportRoot);
        AbstractCairoTest.setUpStatic();
    }

    @Override
    @Before
    public void setUp() {
        super.setUp();
        node1.setProperty(PropertyKey.CAIRO_SQL_COPY_EXPORT_ROOT, exportRoot);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : readMode);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 4_096);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
        engine.getBatchTestHooks().setSmallDataShared(true);
    }

    @Override
    @After
    public void tearDown() throws Exception {
        setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, ParquetMetaFileReader.DEFAULT_MIN_SLICE_ROWS);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        super.tearDown();
    }

    @Test
    public void testAllEligibleAndIneligibleTypesExactLegacyParityWalAndNoWal() throws Exception {
        for (boolean isWal : new boolean[]{false, true}) {
            final String walClause = isWal ? "WAL" : "BYPASS WAL";
            final String tbl = isWal ? "zc_types_wal" : "zc_types_nowal";
            assertMemoryLeak(() -> {
                execute(
                        "CREATE TABLE " + tbl + " ("
                                + "i INT PARQUET(PLAIN, UNCOMPRESSED), "
                                + "ip IPV4 PARQUET(PLAIN, UNCOMPRESSED), "
                                + "g4 GEOHASH(6c) PARQUET(PLAIN, UNCOMPRESSED), "
                                + "d32 DECIMAL(9,2) PARQUET(PLAIN, UNCOMPRESSED), "
                                + "f FLOAT PARQUET(PLAIN, UNCOMPRESSED), "
                                + "l LONG PARQUET(PLAIN, UNCOMPRESSED), "
                                + "dt DATE PARQUET(PLAIN, UNCOMPRESSED), "
                                + "t2 TIMESTAMP PARQUET(PLAIN, UNCOMPRESSED), "
                                + "tn TIMESTAMP_NS PARQUET(PLAIN, UNCOMPRESSED), "
                                + "g8 GEOHASH(12c) PARQUET(PLAIN, UNCOMPRESSED), "
                                + "d64 DECIMAL(18,3) PARQUET(PLAIN, UNCOMPRESSED), "
                                + "d DOUBLE PARQUET(PLAIN, UNCOMPRESSED), "
                                + "l256 LONG256 PARQUET(PLAIN, UNCOMPRESSED), "
                                + "i_null INT PARQUET(PLAIN, UNCOMPRESSED), "
                                + "b BYTE PARQUET(PLAIN, UNCOMPRESSED), "
                                + "sh SHORT PARQUET(PLAIN, UNCOMPRESSED), "
                                + "ch CHAR PARQUET(PLAIN, UNCOMPRESSED), "
                                + "bo BOOLEAN PARQUET(PLAIN, UNCOMPRESSED), "
                                + "u UUID PARQUET(PLAIN, UNCOMPRESSED), "
                                + "d8 DECIMAL(2,1) PARQUET(PLAIN, UNCOMPRESSED), "
                                + "d16 DECIMAL(4,2) PARQUET(PLAIN, UNCOMPRESSED), "
                                + "d128 DECIMAL(38,4) PARQUET(PLAIN, UNCOMPRESSED), "
                                + "d256 DECIMAL(76,10) PARQUET(PLAIN, UNCOMPRESSED), "
                                + "vc VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY, UNCOMPRESSED), "
                                + "s STRING PARQUET(RLE_DICTIONARY, UNCOMPRESSED), "
                                + "sym SYMBOL PARQUET(RLE_DICTIONARY, UNCOMPRESSED), "
                                + "arr DOUBLE[] PARQUET(PLAIN, UNCOMPRESSED), "
                                + "ts TIMESTAMP PARQUET(PLAIN, UNCOMPRESSED)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY " + walClause
                );
                execute(
                        "INSERT INTO " + tbl + " "
                                + "SELECT "
                                + "  (x * 7 - 5000)::INT, "
                                + "  cast((x * 13 + 1)::INT as IPV4), "
                                + "  #u33dc0, "
                                + "  cast((x * 1.25) as DECIMAL(9,2)), "
                                + "  CASE WHEN x = 1 THEN -0.0::FLOAT WHEN x = 2 THEN NaN::FLOAT ELSE (x * 0.5)::FLOAT END, "
                                + "  (x * 1000003L - 9999999L), "
                                + "  ('2024-01-01'::DATE + x * 60000L), "
                                + "  ('2024-01-01'::TIMESTAMP + x * 1000L), "
                                + "  ('2024-01-01'::TIMESTAMP_NS + x * 1000000L), "
                                + "  #u33dc0cpke7v, "
                                + "  cast((x * 10.125) as DECIMAL(18,3)), "
                                + "  CASE WHEN x = 1 THEN -0.0 ELSE x * 1.125 END, "
                                + "  cast(x as LONG256), "
                                + "  CASE WHEN x % 7 = 0 THEN NULL ELSE x::INT END, "
                                + "  (x % 120)::BYTE, "
                                + "  (x % 30000)::SHORT, "
                                + "  (65 + (x % 26))::CHAR, "
                                + "  (x % 2 = 0), "
                                + "  '11111111-1111-1111-1111-' || lpad(x::STRING, 12, '0'), "
                                + "  cast(((x % 9) + 0.5) as DECIMAL(2,1)), "
                                + "  cast(((x % 90) + 0.25) as DECIMAL(4,2)), "
                                + "  cast((x * 100.1234) as DECIMAL(38,4)), "
                                + "  cast((x * 1000.0123456789) as DECIMAL(76,10)), "
                                + "  'vc_' || x, "
                                + "  'str_' || x, "
                                + "  'sym_' || (x % 5), "
                                + "  ARRAY[x::DOUBLE, (x + 1)::DOUBLE], "
                                + "  ('2024-01-01'::TIMESTAMP + x * 1000000L) "
                                + "FROM long_sequence(2500)"
                );
                // Add a column after data exists so col_top > 0 is exercised alongside zero-copy columns.
                execute("ALTER TABLE " + tbl + " ADD COLUMN added_col LONG");
                execute("ALTER TABLE " + tbl + " ALTER COLUMN added_col SET PARQUET(PLAIN, UNCOMPRESSED)");
                execute("INSERT INTO " + tbl + " (i, l, ts, added_col) VALUES (42, 4200, '2024-01-02T00:00:00.000000Z', 999)");
                if (isWal) {
                    drainWalQueue();
                }
                execute("ALTER TABLE " + tbl + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                if (isWal) {
                    drainWalQueue();
                }

                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    // Forward full scan
                    assertMatchesLegacy(compiler, sqlExecutionContext, "SELECT * FROM " + tbl);
                    // Backward full scan
                    assertMatchesLegacy(compiler, sqlExecutionContext, "SELECT * FROM " + tbl + " ORDER BY ts DESC");
                    // Page-index pruned slice
                    assertMatchesLegacy(compiler, sqlExecutionContext, "SELECT i, l, d, f, ip, d32, d64, added_col FROM " + tbl + " WHERE l BETWEEN -9000000 AND -7000000");
                    // ORDER BY pinning BatchLease across sort
                    assertMatchesLegacy(compiler, sqlExecutionContext, "SELECT i, l, d, dt, tn, l256, i_null, b, sh, bo, u FROM " + tbl + " ORDER BY i DESC, l ASC LIMIT 200");
                    // GROUP BY aggregation
                    assertMatchesLegacy(compiler, sqlExecutionContext, "SELECT sym, count(), sum(l), min(i), max(i), avg(d), sum(i_null) FROM " + tbl + " GROUP BY sym ORDER BY sym");
                    // WINDOW function
                    assertMatchesLegacy(compiler, sqlExecutionContext, "SELECT i, l, sum(l) OVER (PARTITION BY sym ORDER BY ts) FROM " + tbl + " LIMIT 200");
                    // Self-JOIN holding BatchLeases
                    assertMatchesLegacy(
                            compiler,
                            sqlExecutionContext,
                            "SELECT a.i, a.l, b.d, b.d64 FROM " + tbl + " a JOIN " + tbl + " b ON a.i = b.i WHERE a.i BETWEEN -4900 AND -4500 ORDER BY a.i"
                    );
                }
            });
        }
    }

    @Test
    public void testDirectDecoderZeroCopyPointerIdentityAndZeroAlloc() throws Exception {
        if (!"mmap".equals(readMode)) {
            return;
        }
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE zc_direct (
                        i0 INT PARQUET(PLAIN, UNCOMPRESSED),
                        i1 INT PARQUET(PLAIN, UNCOMPRESSED),
                        l0 LONG PARQUET(PLAIN, UNCOMPRESSED),
                        l1 LONG PARQUET(PLAIN, UNCOMPRESSED),
                        l2 LONG PARQUET(PLAIN, UNCOMPRESSED),
                        l3 LONG PARQUET(PLAIN, UNCOMPRESSED),
                        d0 DOUBLE PARQUET(PLAIN, UNCOMPRESSED),
                        f0 FLOAT PARQUET(PLAIN, UNCOMPRESSED),
                        ip0 IPV4 PARQUET(PLAIN, UNCOMPRESSED),
                        g4 GEOHASH(6c) PARQUET(PLAIN, UNCOMPRESSED),
                        g8 GEOHASH(12c) PARQUET(PLAIN, UNCOMPRESSED),
                        dec32 DECIMAL(9,2) PARQUET(PLAIN, UNCOMPRESSED),
                        dec64 DECIMAL(18,3) PARQUET(PLAIN, UNCOMPRESSED),
                        l256 LONG256 PARQUET(PLAIN, UNCOMPRESSED),
                        b BYTE PARQUET(PLAIN, UNCOMPRESSED),
                        sh SHORT PARQUET(PLAIN, UNCOMPRESSED),
                        ch CHAR PARQUET(PLAIN, UNCOMPRESSED),
                        bo BOOLEAN PARQUET(PLAIN, UNCOMPRESSED),
                        u UUID PARQUET(PLAIN, UNCOMPRESSED),
                        v VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY, UNCOMPRESSED),
                        ts TIMESTAMP PARQUET(PLAIN, UNCOMPRESSED)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("""
                    INSERT INTO zc_direct
                    SELECT
                        x::INT,
                        (x * 3)::INT,
                        x * 100L,
                        x * 200L + 1,
                        x * 300L + 2,
                        x * 400L + 3,
                        x * 1.5,
                        x * 0.25::FLOAT,
                        cast(x::INT as IPV4),
                        #u33dc0,
                        #u33dc0cpke7v,
                        cast((x * 1.25) as DECIMAL(9,2)),
                        cast((x * 2.125) as DECIMAL(18,3)),
                        cast(x as LONG256),
                        (x % 100)::BYTE,
                        (x % 1000)::SHORT,
                        (65 + (x % 26))::CHAR,
                        (x % 2 = 0),
                        '11111111-1111-1111-1111-' || lpad(x::STRING, 12, '0'),
                        'val_' || x,
                        ('2024-03-01'::TIMESTAMP + x * 1000L)
                    FROM long_sequence(512)""");
            execute("INSERT INTO zc_direct (ts) VALUES ('2024-03-02T00:00:00.000000Z')");
            execute("ALTER TABLE zc_direct CONVERT PARTITION TO PARQUET LIST '2024-03-01'");

            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            try (RecordCursorFactory factory = select("SELECT * FROM zc_direct WHERE ts IN '2024-03-01'")) {
                try (
                        PageFrameCursor pfc = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                        DirectIntList cols = new DirectIntList(4, MemoryTag.NATIVE_DEFAULT);
                        RowGroupBuffers zcBufs = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                        RowGroupBuffers refBufs = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                        ParquetDecodeProgress progress = new ParquetDecodeProgress()
                ) {
                    final PageFrame frame = pfc.next();
                    Assert.assertNotNull(frame);
                    final ParquetPartitionDecoder decoder = (ParquetPartitionDecoder) frame.getParquetDecoder();
                    Assert.assertNotNull(decoder);
                    final long fileAddr = decoder.getFileAddr();
                    final long fileSize = decoder.getFileSize();
                    Assert.assertTrue(fileAddr != 0 && fileSize > 0);

                    int borrowed4ByteCols = 0;
                    int borrowed8ByteCols = 0;
                    final int colCount = decoder.getColumnCount();

                    for (int c = 0; c < colCount; c++) {
                        final int colType = decoder.getColumnType(c);
                        cols.clear();
                        cols.add(c);
                        cols.add(colType);

                        // 1. Reference decode (allowBorrowedData = false) MUST NOT borrow.
                        decoder.decodeRowGroup(refBufs, cols, 0, 10, 210);
                        Assert.assertFalse("legacy/default decode must never borrow", refBufs.isMmapReferenced());

                        // 2. Borrowed decode (allowBorrowedData = true) into a fresh RowGroupBuffers.
                        try (RowGroupBuffers fresh = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER)) {
                            progress.begin(false);
                            decoder.decodeRowGroup(fresh, cols, 0, 10, 210, progress, true);

                            final long zcPtr = fresh.getChunkDataPtr(0);
                            final long zcSize = fresh.getChunkDataSize(0);
                            final long refPtr = refBufs.getChunkDataPtr(0);
                            final long refSize = refBufs.getChunkDataSize(0);
                            Assert.assertEquals("data size mismatch col=" + c, refSize, zcSize);
                            for (long off = 0; off < zcSize; off++) {
                                Assert.assertEquals(
                                        "byte mismatch col=" + c + " off=" + off,
                                        Unsafe.getUnsafe().getByte(refPtr + off),
                                        Unsafe.getUnsafe().getByte(zcPtr + off)
                                );
                            }

                            final short tag = ColumnType.tagOf(colType);
                            final boolean ineligible = tag == ColumnType.BYTE
                                    || tag == ColumnType.SHORT
                                    || tag == ColumnType.CHAR
                                    || tag == ColumnType.BOOLEAN
                                    || tag == ColumnType.UUID
                                    || tag == ColumnType.VARCHAR;
                            if (ineligible) {
                                Assert.assertFalse("ineligible column must not borrow col=" + c, fresh.isMmapReferenced());
                            } else if (fresh.isMmapReferenced()) {
                                Assert.assertEquals("zero-copy decode must have 0 heap data_vec capacity", 0L, fresh.getRetainedCapacity(false));
                                Assert.assertTrue(
                                        "borrowed ptr must lie inside mmap file",
                                        zcPtr >= fileAddr && zcPtr + zcSize <= fileAddr + fileSize
                                );
                                final int width = ColumnType.sizeOf(colType);
                                Assert.assertEquals(0L, zcPtr % Math.min(width, 8));
                                Assert.assertEquals(zcSize, fresh.getRowBytes());
                                if (width == 4) {
                                    borrowed4ByteCols++;
                                } else if (width >= 8) {
                                    borrowed8ByteCols++;
                                }
                            }
                        }
                    }

                    Assert.assertTrue("expected at least one 4-byte PLAIN column to zero-copy borrow", borrowed4ByteCols > 0);
                    Assert.assertTrue("expected at least one 8-byte+ PLAIN column to zero-copy borrow", borrowed8ByteCols > 0);

                    // 3. Subsequent normal decode on same RowGroupBuffers resets isMmapReferenced to false,
                    //    and decodeRowGroupRange never borrows.
                    cols.clear();
                    for (int c = 0; c < colCount; c++) {
                        cols.add(c);
                        cols.add(decoder.getColumnType(c));
                    }
                    decoder.decodeRowGroup(zcBufs, cols, 0, 0, 200, null, true);
                    Assert.assertTrue(zcBufs.isMmapReferenced());
                    decoder.decodeRowGroup(zcBufs, cols, 0, 0, 200, null, false);
                    Assert.assertFalse(zcBufs.isMmapReferenced());

                    decoder.decodeRowGroup(zcBufs, cols, 0, 0, 200, null, true);
                    Assert.assertTrue(zcBufs.isMmapReferenced());
                    decoder.decodeRowGroupRange(zcBufs, cols, 0, 0);
                    Assert.assertFalse("decodeRowGroupRange must never borrow", zcBufs.isMmapReferenced());
                }
            }
        });
    }

    @Test
    public void testMmapZeroCopyWindowCopierNoNeedlessCopyAndBatchLeasePinning() throws Exception {
        // Use 1 MB data pages so each 8000-row column fits in a single uncompressed PLAIN page
        // and triggers zero-copy borrowing (wCap == 0, wRowBytes == pCap).
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE zc_lease (
                        i0 INT PARQUET(PLAIN, UNCOMPRESSED),
                        i1 INT PARQUET(PLAIN, UNCOMPRESSED),
                        l0 LONG PARQUET(PLAIN, UNCOMPRESSED),
                        l1 LONG PARQUET(PLAIN, UNCOMPRESSED),
                        l2 LONG PARQUET(PLAIN, UNCOMPRESSED),
                        l3 LONG PARQUET(PLAIN, UNCOMPRESSED),
                        d0 DOUBLE PARQUET(PLAIN, UNCOMPRESSED),
                        ts TIMESTAMP PARQUET(PLAIN, UNCOMPRESSED)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            for (int day = 1; day <= 4; day++) {
                engine.execute(
                        "INSERT INTO zc_lease "
                                + "SELECT (x + " + (day * 10_000) + ")::INT, "
                                + "  (x * 3)::INT, "
                                + "  (x * 17L + " + day + "), "
                                + "  (x * 29L - " + day + "), "
                                + "  (x * 41L + " + day + "), "
                                + "  (x * 53L - " + day + "), "
                                + "  x * 0.5, "
                                + "  ('2024-04-0" + day + "'::TIMESTAMP + x * 1000L) "
                                + "FROM long_sequence(8000)",
                        context
                );
            }
            engine.execute("INSERT INTO zc_lease VALUES (0, 0, 0, 0, 0, 0, 0.0, '2024-04-05T00:00:00.000000Z')", context);
            for (int day = 1; day <= 4; day++) {
                engine.execute("ALTER TABLE zc_lease CONVERT PARTITION TO PARQUET LIST '2024-04-0" + day + "'", context);
            }

            // Probe partition 2024-04-01 directly to identify the column(s) guaranteed to zero-copy
            // borrow (wCap == 0, isMmapReferenced() == true) across all 8000 rows in a single page.
            final String borrowedCol = findFirstBorrowedColumnName(compiler, context, "zc_lease", "2024-04-01", 8000);
            Assert.assertNotNull("expected at least one single-page PLAIN column in zc_lease to zero-copy borrow", borrowedCol);

            // 1. Dense unfiltered PLAIN scan over the 100%-borrowed column (wCap == 0, wRowBytes == pCap):
            //    WindowCopier must copy 0 bytes across mmap, io, AND direct_io!
            final PlanAnalysis pureDenseEv = readEvidence(
                    compiler,
                    context,
                    "SELECT " + borrowedCol + " FROM zc_lease"
            );
            Assert.assertEquals("uncompressed PLAIN scan must decompress 0 pages", 0L, pureDenseEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
            Assert.assertTrue("dense scan must run parallel BatchDrivers through OrderedGather/WindowCopier",
                    pureDenseEv.getMetric(PlanAnalysis.Metric.MORSELS) > 0L
                            && pureDenseEv.getMetric(PlanAnalysis.Metric.ACTIVE_DRIVERS) > 0
                            && pureDenseEv.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) > 0L);
            Assert.assertEquals(
                    "dense zero-copy PLAIN scan (wCap==0) must copy 0 bytes in WindowCopier (" + readMode + ", direct=" + isDirect + ")",
                    0L,
                    pureDenseEv.getMetric(PlanAnalysis.Metric.WINDOW_COPIED_BYTES)
            );

            // 2. Dense unfiltered PLAIN scan over all columns: WindowCopier must also copy 0 bytes.
            final PlanAnalysis denseEv = readEvidence(
                    compiler,
                    context,
                    "SELECT i0, i1, l0, l1, l2, l3, d0, ts FROM zc_lease"
            );
            Assert.assertEquals("uncompressed PLAIN scan must decompress 0 pages", 0L, denseEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
            Assert.assertEquals(
                    "dense unfiltered PLAIN scan must copy 0 bytes in WindowCopier (" + readMode + ", direct=" + isDirect + ")",
                    0L,
                    denseEv.getMetric(PlanAnalysis.Metric.WINDOW_COPIED_BYTES)
            );

            // 3. Selective filter (~5% rows) over the 100%-borrowed column (wCap == 0):
            //    - In mmap mode, SnapshotPages is not a PooledStorage and wCap == 0 -> WindowCopier copies 0 bytes.
            //    - In io/direct_io mode, WindowCopier copies the sparse filtered rows to release the much larger ChunkStorage.
            final PlanAnalysis selectiveEv = readEvidence(
                    compiler,
                    context,
                    "SELECT " + borrowedCol + " FROM zc_lease WHERE " + borrowedCol + " % 20 = 0"
            );
            Assert.assertEquals("uncompressed PLAIN scan must decompress 0 pages", 0L, selectiveEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
            if ("mmap".equals(readMode)) {
                Assert.assertEquals("mmap zero-copy (wCap==0) must not trigger WindowCopier copies",
                        0L, selectiveEv.getMetric(PlanAnalysis.Metric.WINDOW_COPIED_BYTES));
            } else {
                Assert.assertTrue(
                        "selective filter in " + readMode + " (direct=" + isDirect + ") must exercise WindowCopier",
                        selectiveEv.getMetric(PlanAnalysis.Metric.WINDOW_COPIED_BYTES) > 0L
                );
            }

            // 4. Selective filter feeding ORDER BY + GROUP BY + JOIN + WINDOW so BatchLeases pin SnapshotPages/ChunkStorage.
            final PlanAnalysis sortEv = readEvidence(
                    compiler,
                    context,
                    "SELECT i0, i1, l0, l1, d0, ts FROM zc_lease WHERE i0 % 100 = 0 ORDER BY l0 DESC"
            );
            Assert.assertEquals("uncompressed PLAIN scan must decompress 0 pages", 0L, sortEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));

            readEvidence(compiler, context, "SELECT i0 % 13 AS grp, count(), sum(l0), avg(d0) FROM zc_lease GROUP BY grp ORDER BY grp");
            readEvidence(compiler, context, "SELECT i0, l0, sum(l0) OVER (ORDER BY ts) FROM zc_lease WHERE i0 % 50 = 0");
            readEvidence(
                    compiler,
                    context,
                    "SELECT a.i0, a.l0, b.l1 FROM zc_lease a JOIN zc_lease b ON a.i0 = b.i0 WHERE a.i0 % 200 = 0 ORDER BY a.i0"
            );
        });
    }

    @Test
    public void testIntraRowGroupParallelSlicesPageIndexForwardBackwardToTopAndEarlyLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, 512);
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE zc_slice (
                        k LONG PARQUET(PLAIN, UNCOMPRESSED),
                        x INT PARQUET(PLAIN, UNCOMPRESSED),
                        d DOUBLE PARQUET(PLAIN, UNCOMPRESSED),
                        ts TIMESTAMP PARQUET(PLAIN, UNCOMPRESSED)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            engine.execute("""
                    INSERT INTO zc_slice
                    SELECT x, (x * 5)::INT, x * 0.25, ('2024-05-01'::TIMESTAMP + x * 1000L)
                    FROM long_sequence(12000)""", context);
            engine.execute("INSERT INTO zc_slice VALUES (999999, 1, 1.0, '2024-05-02T00:00:00.000000Z')", context);
            engine.execute("ALTER TABLE zc_slice CONVERT PARTITION TO PARQUET LIST '2024-05-01'", context);

            // Intra-RG parallel slices
            assertMatchesLegacy(compiler, context, "SELECT count(), sum(k), sum(x), min(d), max(d) FROM zc_slice");
            // Page Index pruned slices
            assertMatchesLegacy(compiler, context, "SELECT k, x, d FROM zc_slice WHERE k >= 4000 AND k < 6500");
            // Forward & backward scans
            assertMatchesLegacy(compiler, context, "SELECT k, x, d, ts FROM zc_slice WHERE k BETWEEN 2000 AND 2300 ORDER BY ts ASC");
            assertMatchesLegacy(compiler, context, "SELECT k, x, d, ts FROM zc_slice WHERE k BETWEEN 2000 AND 2300 ORDER BY ts DESC");

            // toTop() re-read consistency
            final String toTopSql = "SELECT k, x, d FROM zc_slice WHERE k >= 1000 AND k < 1500 ORDER BY k DESC";
            final StringSink expected = new StringSink();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.LEGACY);
            TestUtils.printSql(compiler, context, toTopSql, expected);
            context.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory factory = compiler.compile(toTopSql, context).getRecordCursorFactory();
                    RecordCursor cursor = factory.getCursor(context)
            ) {
                TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                cursor.toTop();
                TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
            } finally {
                context.setQueryEngine(previousEngine);
            }

            // Early LIMIT cancel followed by full scan on same factory (verifies 0 refcount leaks)
            final String limitSql = "SELECT k, x, d, ts FROM zc_slice LIMIT 5";
            final StringSink expectedLimit = new StringSink();
            final QueryEngine previousEngine2 = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.LEGACY);
            TestUtils.printSql(compiler, context, limitSql, expectedLimit);
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(limitSql, context).getRecordCursorFactory()) {
                try (RecordCursor c1 = factory.getCursor(context)) {
                    Assert.assertTrue(c1.hasNext());
                    // Close early after reading 1 row!
                }
                try (RecordCursor c2 = factory.getCursor(context)) {
                    TestUtils.assertCursor(expectedLimit, c2, factory.getMetadata(), true, new StringSink());
                }
            } finally {
                context.setQueryEngine(previousEngine2);
            }
        });
    }

    @Test
    public void testDropPartitionWhileCursorOpenAndTightMemoryTracker() throws Exception {
        // Use 1 MB data pages so the 8000-row Parquet partitions fit in single zero-copy PLAIN pages.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
        runParallel((engine, compiler, context) -> {
            // 1. Streaming query over windowed DecodeWindows path: read only row 0 of partition
            //    2024-06-01 (leaving 7999 rows unread in that partition), DROP 2024-06-01, then
            //    drain all remaining rows and verify exact pre-drop LEGACY parity.
            createDropPartitionTable(engine, context, "zc_drop");
            final PlanAnalysis winEv = assertStreamingDropPartitionParity(
                    engine,
                    compiler,
                    context,
                    "zc_drop",
                    "SELECT k, x, d, ts FROM zc_drop"
            );
            Assert.assertTrue("streaming scan must use DecodeWindows", winEv.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) > 0L);

            // 2. Streaming query over non-windowed RangeSelection / decodeNonWindowed path
            //    (drawsInTurns forces batchRowCount = Integer.MAX_VALUE so isWindowedMorsel() is
            //    false in mmap mode): read only row 0 of 2024-06-01, DROP 2024-06-01, drain all.
            createDropPartitionTable(engine, context, "zc_drop_nw");
            final PlanAnalysis nwEv = assertStreamingDropPartitionParity(
                    engine,
                    compiler,
                    context,
                    "zc_drop_nw",
                    "SELECT k, x, d, ts, (rnd_int(0, 1, 0) * 0) r FROM zc_drop_nw WHERE k >= 0 AND rnd_int(0, 1, 0) >= 0"
            );
            if ("mmap".equals(readMode)) {
                Assert.assertEquals("non-windowed RangeSelection must decode 0 windows",
                        0L, nwEv.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
            }

            // 3. Tight MemoryTracker: verify clean eviction/OOM with 0 refcount leaks and full recovery afterwards.
            final String memSql = "SELECT k, x, d, ts FROM zc_drop ORDER BY d DESC, k DESC";
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64 * 1024);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                context.setQueryEngine(QueryEngine.BATCH);
                try (
                        RecordCursorFactory factory = compiler.compile(memSql, context).getRecordCursorFactory();
                        RecordCursor cursor = factory.getCursor(context)
                ) {
                    while (cursor.hasNext()) {
                        cursor.getRecord().getLong(0);
                    }
                } catch (CairoException e) {
                    Assert.assertTrue("expected OOM under 64KB limit, got: " + e.getMessage(), e.isOutOfMemory());
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                context.setQueryEngine(previousEngine);
            }

            // Engine and table remain healthy after OOM.
            assertMatchesLegacy(compiler, context, memSql);
        });
    }

    @Test
    public void testLateMaterializationPhase1BorrowAndPhase2DecodeRemainingColumns() throws Exception {
        // Use 1 MB data pages so each 8000-row column fits in a single uncompressed PLAIN page
        // and Phase 1 filter columns zero-copy borrow.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE zc_late (
                        k0 INT PARQUET(PLAIN, UNCOMPRESSED),
                        k1 INT PARQUET(PLAIN, UNCOMPRESSED),
                        k2 LONG PARQUET(PLAIN, UNCOMPRESSED),
                        k3 LONG PARQUET(PLAIN, UNCOMPRESSED),
                        x INT PARQUET(PLAIN, UNCOMPRESSED),
                        d DOUBLE PARQUET(PLAIN, UNCOMPRESSED),
                        l2 LONG PARQUET(PLAIN, UNCOMPRESSED),
                        v VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY, UNCOMPRESSED),
                        ts TIMESTAMP PARQUET(PLAIN, UNCOMPRESSED)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            for (int day = 1; day <= 4; day++) {
                engine.execute(
                        "INSERT INTO zc_late "
                                + "SELECT (x + " + (day * 10_000) + ")::INT, "
                                + "  (x + " + (day * 10_000) + ")::INT, "
                                + "  x + " + (day * 10_000L) + ", "
                                + "  x + " + (day * 10_000L) + ", "
                                + "  (x * 7)::INT, "
                                + "  x * 0.25, "
                                + "  (x * 31L - " + day + "), "
                                + "  'late_payload_' || x, "
                                + "  ('2024-08-0" + day + "'::TIMESTAMP + x * 1000L) "
                                + "FROM long_sequence(8000)",
                        context
                );
            }
            engine.execute("INSERT INTO zc_late VALUES (999999, 999999, 999999, 999999, 1, 1.5, 42, 'native_tail', '2024-08-05T00:00:00.000000Z')", context);
            for (int day = 1; day <= 4; day++) {
                engine.execute("ALTER TABLE zc_late CONVERT PARTITION TO PARQUET LIST '2024-08-0" + day + "'", context);
            }

            // Pick a filter column among k0..k3 that is proven to zero-copy borrow across all 8000 rows.
            final int filterColIdx = findFirstBorrowedColumnIndex(compiler, context, "zc_late", "2024-08-01", 8000, 4);
            Assert.assertTrue("expected at least one of k0..k3 to zero-copy borrow", filterColIdx >= 0);
            final String filterCol = "k" + filterColIdx;

            // 1. End-to-end windowed DecodeWindows late-materialization (Phase 1 borrows filterCol,
            //    Phase 2 decodes payload columns) across mmap, io, and direct_io.
            final PlanAnalysis sparseEv = readEvidence(
                    compiler,
                    context,
                    "SELECT " + filterCol + ", x, d, l2, ts FROM zc_late WHERE " + filterCol + " % 200 = 0"
            );
            Assert.assertEquals(0L, sparseEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
            Assert.assertTrue(sparseEv.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) > 0L);

            final PlanAnalysis backwardVarEv = readEvidence(
                    compiler,
                    context,
                    "SELECT " + filterCol + ", x, d, l2, v, ts FROM zc_late WHERE " + filterCol + " % 200 = 0 ORDER BY ts DESC"
            );
            Assert.assertEquals(0L, backwardVarEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
            Assert.assertTrue(backwardVarEv.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) > 0L);

            assertMatchesLegacy(compiler, context, "SELECT " + filterCol + ", x, d, l2, ts FROM zc_late WHERE " + filterCol + " % 5 = 0");
            assertMatchesLegacy(compiler, context, "SELECT " + filterCol + ", x, d, l2, v, ts FROM zc_late WHERE " + filterCol + " % 200 = 0 ORDER BY d DESC");

            // 2. Non-windowed RangeSelection path over the same table.
            final PlanAnalysis nwEv = readEvidence(
                    compiler,
                    context,
                    "SELECT " + filterCol + ", x, d, l2, ts, (rnd_int(0, 1, 0) * 0) r FROM zc_late WHERE " + filterCol + " % 200 = 0 AND rnd_int(0, 1, 0) >= 0"
            );
            if ("mmap".equals(readMode)) {
                Assert.assertEquals("non-windowed RangeSelection must decode 0 windows",
                        0L, nwEv.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
            }

            // 3. Direct Phase 1 borrow + Phase 2 decodeRemainingColumns (underlying RangeSelection.readFilterPayload
            //    and ParquetMorselDecoder.populateRemainingColumns) verifying mmapReferenced OR-merging across
            //    column_offset > 0 for both fillWithNulls = false and fillWithNulls = true.
            if ("mmap".equals(readMode)) {
                context.setQueryEngine(QueryEngine.LEGACY);
                try (
                        RecordCursorFactory factory = compiler.compile("SELECT * FROM zc_late WHERE ts IN '2024-08-01'", context).getRecordCursorFactory();
                        PageFrameCursor pfc = factory.getPageFrameCursor(context, PartitionFrameCursorFactory.ORDER_ASC);
                        DirectLongList filteredRows = new DirectLongList(64, MemoryTag.NATIVE_DEFAULT)
                ) {
                    final PageFrame frame = pfc.next();
                    Assert.assertNotNull(frame);
                    final ParquetPartitionDecoder decoder = (ParquetPartitionDecoder) frame.getParquetDecoder();
                    Assert.assertNotNull(decoder);
                    final long fileAddr = decoder.getFileAddr();
                    final long fileSize = decoder.getFileSize();
                    final int rowCount = (int) (frame.getPartitionHi() - frame.getPartitionLo());
                    Assert.assertEquals(8000, rowCount);

                    final int colCount = decoder.getColumnCount();
                    final ColumnMapping mapping = new ColumnMapping();
                    final IntList types = new IntList();
                    for (int c = 0; c < colCount; c++) {
                        mapping.addColumn(c, c, c);
                        types.add(decoder.getColumnType(c));
                    }
                    final IntHashSet filterCols = new IntHashSet();
                    filterCols.add(filterColIdx);
                    final int filterWidth = ColumnType.sizeOf(decoder.getColumnType(filterColIdx));

                    for (int r = 0; r < rowCount; r += 200) {
                        filteredRows.add(r);
                    }

                    for (boolean fillWithNulls : new boolean[]{false, true}) {
                        try (
                                ParquetColumnResolver resolver = new ParquetColumnResolver(engine.getConfiguration());
                                ParquetFrameBuffers buffers = new ParquetFrameBuffers(resolver)
                        ) {
                            resolver.of(mapping, types, null, false);
                            buffers.reopen(context.getMemoryTracker());

                            // Phase 1: borrow filter column alone at columnOffset == 0.
                            resolver.openParquet(decoder, filterCols);
                            buffers.decode(0, 0, rowCount, 0, null, true);
                            Assert.assertTrue("Phase 1 filter column " + filterCol + " must borrow", buffers.isMmapReferenced());
                            Assert.assertEquals("Phase 1 borrow must have 0 owned data_vec capacity", 0L, buffers.getRetainedCapacity(false));
                            final long filterPtr = buffers.getPageAddresses().get(filterColIdx);
                            Assert.assertTrue(
                                    "Phase 1 filter ptr must lie inside mmap file",
                                    filterPtr >= fileAddr && filterPtr + (long) rowCount * filterWidth <= fileAddr + fileSize
                            );

                            // Phase 2: decode remaining columns at columnOffset > 0.
                            resolver.openParquet(decoder, filterCols, false, false);
                            buffers.decodeRemainingColumns(filterCols, 0, 0, rowCount, filteredRows, fillWithNulls);
                            Assert.assertTrue(
                                    "mmapReferenced must stay true after Phase 2 decodeRemainingColumns (fillWithNulls=" + fillWithNulls + ")",
                                    buffers.isMmapReferenced()
                            );
                            Assert.assertEquals("Phase 1 borrowed filter column pointer must remain intact",
                                    filterPtr, buffers.getPageAddresses().get(filterColIdx));

                            final long xPtr = buffers.getPageAddresses().get(4);
                            final long dPtr = buffers.getPageAddresses().get(5);
                            final long l2Ptr = buffers.getPageAddresses().get(6);
                            final long tsPtr = buffers.getPageAddresses().get(8);
                            for (int idx = 0, n = (int) filteredRows.size(); idx < n; idx++) {
                                final int row = (int) filteredRows.get(idx);
                                final int payloadRow = fillWithNulls ? row : idx;
                                final long seq = row + 1L;
                                if (filterWidth == Integer.BYTES) {
                                    Assert.assertEquals((int) (seq + 10_000L), Unsafe.getUnsafe().getInt(filterPtr + (long) row * Integer.BYTES));
                                } else {
                                    Assert.assertEquals(seq + 10_000L, Unsafe.getUnsafe().getLong(filterPtr + (long) row * Long.BYTES));
                                }
                                Assert.assertEquals((int) (seq * 7L), Unsafe.getUnsafe().getInt(xPtr + (long) payloadRow * Integer.BYTES));
                                Assert.assertEquals(seq * 0.25, Unsafe.getUnsafe().getDouble(dPtr + (long) payloadRow * Double.BYTES), 0.0);
                                Assert.assertEquals(seq * 31L - 1L, Unsafe.getUnsafe().getLong(l2Ptr + (long) payloadRow * Long.BYTES));
                                Assert.assertTrue(Unsafe.getUnsafe().getLong(tsPtr + (long) payloadRow * Long.BYTES) > 0L);
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testMixedCompressedUncompressedNonPlainAndNativePartitions() throws Exception {
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE zc_mixed (
                        k LONG PARQUET(PLAIN, UNCOMPRESSED),
                        x INT PARQUET(PLAIN, UNCOMPRESSED),
                        d DOUBLE PARQUET(PLAIN, UNCOMPRESSED),
                        s VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY, UNCOMPRESSED),
                        ts TIMESTAMP PARQUET(PLAIN, UNCOMPRESSED)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            for (int day = 1; day <= 4; day++) {
                engine.execute(
                        "INSERT INTO zc_mixed "
                                + "SELECT x + " + (day * 5000L) + ", "
                                + "  (x % 97)::INT, "
                                + "  x * 0.125, "
                                + "  'day" + day + "_' || x, "
                                + "  ('2024-07-0" + day + "'::TIMESTAMP + x * 1000L) "
                                + "FROM long_sequence(3000)",
                        context
                );
            }
            // Partition 1: UNCOMPRESSED PLAIN (zero-copy eligible)
            engine.execute("ALTER TABLE zc_mixed CONVERT PARTITION TO PARQUET LIST '2024-07-01'", context);
            // Partition 2: SNAPPY compressed (fallback)
            engine.execute("ALTER TABLE zc_mixed ALTER COLUMN k SET PARQUET(PLAIN, SNAPPY)", context);
            engine.execute("ALTER TABLE zc_mixed ALTER COLUMN x SET PARQUET(PLAIN, SNAPPY)", context);
            engine.execute("ALTER TABLE zc_mixed ALTER COLUMN d SET PARQUET(PLAIN, SNAPPY)", context);
            engine.execute("ALTER TABLE zc_mixed CONVERT PARTITION TO PARQUET LIST '2024-07-02'", context);
            // Partition 3: DELTA_BINARY_PACKED / RLE_DICTIONARY (fallback)
            engine.execute("ALTER TABLE zc_mixed ALTER COLUMN k SET PARQUET(DELTA_BINARY_PACKED, UNCOMPRESSED)", context);
            engine.execute("ALTER TABLE zc_mixed ALTER COLUMN x SET PARQUET(RLE_DICTIONARY, UNCOMPRESSED)", context);
            engine.execute("ALTER TABLE zc_mixed ALTER COLUMN d SET PARQUET(RLE_DICTIONARY, UNCOMPRESSED)", context);
            engine.execute("ALTER TABLE zc_mixed CONVERT PARTITION TO PARQUET LIST '2024-07-03'", context);
            // Partition 4: remains native!

            assertMatchesLegacy(compiler, context, "SELECT k, x, d, s, ts FROM zc_mixed");
            assertMatchesLegacy(compiler, context, "SELECT k, x, d, s, ts FROM zc_mixed ORDER BY ts DESC");
            assertMatchesLegacy(compiler, context, "SELECT x, count(), sum(k), avg(d) FROM zc_mixed GROUP BY x ORDER BY x");
            assertMatchesLegacy(compiler, context, "SELECT k, x, d, ts FROM zc_mixed WHERE x < 10 ORDER BY k DESC");
        });
    }

    private static void assertMatchesLegacy(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        readEvidence(compiler, context, sql);
    }

    private static PlanAnalysis assertStreamingDropPartitionParity(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            String tableName,
            String sql
    ) throws Exception {
        final StringSink expected = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        TestUtils.printSql(compiler, context, sql, expected);

        context.setQueryEngine(QueryEngine.BATCH);
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            final StringSink actual = new StringSink();
            final var metadata = factory.getMetadata();
            CursorPrinter.println(metadata, actual);
            Assert.assertTrue(cursor.hasNext());
            CursorPrinter.println(cursor.getRecord(), metadata, actual);

            // Partition 2024-06-01 has 8000 rows; only 1 row has been consumed from the streaming cursor.
            try (SqlExecutionContextImpl dropCtx = new SqlExecutionContextImpl(engine, 1)) {
                dropCtx.with(context.getSecurityContext(), null, null, -1, null);
                engine.execute("ALTER TABLE " + tableName + " DROP PARTITION LIST '2024-06-01'", dropCtx);
            }

            while (cursor.hasNext()) {
                CursorPrinter.println(cursor.getRecord(), metadata, actual);
            }
            TestUtils.assertEquals(expected, actual);
            return metrics.metrics();
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static int findFirstBorrowedColumnIndex(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String tableName,
            String partitionDate,
            int expectedRows,
            int maxCandidates
    ) throws Exception {
        context.setQueryEngine(QueryEngine.LEGACY);
        try (
                RecordCursorFactory factory = compiler.compile("SELECT * FROM " + tableName + " WHERE ts IN '" + partitionDate + "'", context).getRecordCursorFactory();
                PageFrameCursor pfc = factory.getPageFrameCursor(context, PartitionFrameCursorFactory.ORDER_ASC);
                DirectIntList cols = new DirectIntList(2, MemoryTag.NATIVE_DEFAULT)
        ) {
            final PageFrame frame = pfc.next();
            Assert.assertNotNull(frame);
            final ParquetPartitionDecoder decoder = (ParquetPartitionDecoder) frame.getParquetDecoder();
            Assert.assertNotNull(decoder);
            final int limit = Math.min(maxCandidates, decoder.getColumnCount());
            for (int c = 0; c < limit; c++) {
                cols.clear();
                cols.add(c);
                cols.add(decoder.getColumnType(c));
                try (RowGroupBuffers bufs = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER)) {
                    decoder.decodeRowGroup(bufs, cols, 0, 0, expectedRows, null, true);
                    if (bufs.isMmapReferenced() && bufs.getRetainedCapacity(false) == 0L) {
                        return c;
                    }
                }
            }
            return -1;
        }
    }

    private static String findFirstBorrowedColumnName(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String tableName,
            String partitionDate,
            int expectedRows
    ) throws Exception {
        context.setQueryEngine(QueryEngine.LEGACY);
        try (
                RecordCursorFactory factory = compiler.compile("SELECT * FROM " + tableName + " WHERE ts IN '" + partitionDate + "'", context).getRecordCursorFactory();
                PageFrameCursor pfc = factory.getPageFrameCursor(context, PartitionFrameCursorFactory.ORDER_ASC);
                DirectIntList cols = new DirectIntList(2, MemoryTag.NATIVE_DEFAULT)
        ) {
            final PageFrame frame = pfc.next();
            Assert.assertNotNull(frame);
            final ParquetPartitionDecoder decoder = (ParquetPartitionDecoder) frame.getParquetDecoder();
            Assert.assertNotNull(decoder);
            final var metadata = factory.getMetadata();
            for (int c = 0, n = decoder.getColumnCount(); c < n; c++) {
                final int type = decoder.getColumnType(c);
                if (ColumnType.tagOf(type) != ColumnType.INT && ColumnType.tagOf(type) != ColumnType.LONG) {
                    continue;
                }
                cols.clear();
                cols.add(c);
                cols.add(type);
                try (RowGroupBuffers bufs = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER)) {
                    decoder.decodeRowGroup(bufs, cols, 0, 0, expectedRows, null, true);
                    if (bufs.isMmapReferenced() && bufs.getRetainedCapacity(false) == 0L) {
                        return metadata.getColumnName(c);
                    }
                }
            }
            return null;
        }
    }

    private static void createDropPartitionTable(CairoEngine engine, SqlExecutionContext context, String tableName) throws Exception {
        engine.execute(
                "CREATE TABLE " + tableName + " ("
                        + "k LONG PARQUET(PLAIN, UNCOMPRESSED), "
                        + "x INT PARQUET(PLAIN, UNCOMPRESSED), "
                        + "d DOUBLE PARQUET(PLAIN, UNCOMPRESSED), "
                        + "ts TIMESTAMP PARQUET(PLAIN, UNCOMPRESSED)"
                        + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                context
        );
        for (int day = 1; day <= 3; day++) {
            engine.execute(
                    "INSERT INTO " + tableName + " "
                            + "SELECT x + " + (day * 10_000L) + ", "
                            + "  (x * 3)::INT, "
                            + "  x * 0.5, "
                            + "  ('2024-06-0" + day + "'::TIMESTAMP + x * 1000L) "
                            + "FROM long_sequence(8000)",
                    context
            );
        }
        engine.execute("INSERT INTO " + tableName + " VALUES (999999, 0, 0.0, '2024-06-04T00:00:00.000000Z')", context);
        for (int day = 1; day <= 3; day++) {
            engine.execute("ALTER TABLE " + tableName + " CONVERT PARTITION TO PARQUET LIST '2024-06-0" + day + "'", context);
        }
    }

    private static TestWorkerPool newPool() {
        return new TestWorkerPool("plain-zc", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
    }

    private static PlanAnalysis readEvidence(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final StringSink expected = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        TestUtils.printSql(compiler, context, sql, expected);
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
            return metrics.metrics();
        } catch (AssertionError e) {
            throw new AssertionError(sql, e);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    @Test
    public void testUncompressedVarcharSliceBorrowingAndZeroColumnReset() throws Exception {
        if (!"mmap".equals(readMode)) {
            return;
        }
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE zc_vc_m5 (
                        k LONG PARQUET(PLAIN, UNCOMPRESSED),
                        vc_delta VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY, UNCOMPRESSED),
                        vc_dict VARCHAR PARQUET(RLE_DICTIONARY, UNCOMPRESSED),
                        ts TIMESTAMP PARQUET(PLAIN, UNCOMPRESSED)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("""
                    INSERT INTO zc_vc_m5
                    SELECT
                        x,
                        CASE WHEN x % 5 = 0 THEN NULL WHEN x % 5 = 1 THEN '' WHEN x % 5 = 2 THEN 'short' ELSE 'delta-long-uncompressed-value-' || x END,
                        CASE WHEN x % 6 = 0 THEN NULL ELSE 'dict-repeated-uncompressed-string-' || (x % 9) END,
                        ('2024-04-01'::TIMESTAMP + x * 1000L)
                    FROM long_sequence(256)""");
            execute("INSERT INTO zc_vc_m5 (k, ts) VALUES (999, '2024-04-02T00:00:00.000000Z')");
            execute("ALTER TABLE zc_vc_m5 CONVERT PARTITION TO PARQUET LIST '2024-04-01'");

            // M5-C1 & M5-M1 end-to-end: full, selective filtered, ORDER BY, GROUP BY parity
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertMatchesLegacy(compiler, sqlExecutionContext, "SELECT k, vc_delta, vc_dict FROM zc_vc_m5");
                assertMatchesLegacy(compiler, sqlExecutionContext, "SELECT k, vc_delta, vc_dict FROM zc_vc_m5 WHERE k % 11 = 3 ORDER BY k DESC");
                assertMatchesLegacy(compiler, sqlExecutionContext, "SELECT vc_dict, count(), min(k) FROM zc_vc_m5 GROUP BY vc_dict ORDER BY vc_dict");
            }

            // Direct decoder verification:
            // 1) M5-C1: ParquetPartitionDecoder uncompressed VARCHAR_SLICE sets isMmapReferenced()=true
            //    so Batch pins snapshotPages; ParquetFileDecoder (read_parquet()) with allowBorrowedData=false
            //    copies bytes so isMmapReferenced()=false and values survive backing poison+free.
            // 2) M5-M1: decodeRowGroupPacked & decodeRowGroupWithRowFilter with allowBorrowedData=true borrow zero-copy.
            // 3) M5-M2: ParquetFrameBuffers with 0 columns resets stale rowGroupBuffers state.
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            try (
                    RecordCursorFactory factory = select("SELECT * FROM zc_vc_m5 WHERE ts IN '2024-04-01'");
                    PageFrameCursor pfc = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                    DirectIntList cols = new DirectIntList(8, MemoryTag.NATIVE_DEFAULT);
                    DirectLongList filterRows = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
                    RowGroupBuffers borrowedBufs = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                    RowGroupBuffers copiedBufs = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                    ParquetDecodeProgress progress = new ParquetDecodeProgress()
            ) {
                final PageFrame frame = pfc.next();
                Assert.assertNotNull(frame);
                final ParquetPartitionDecoder decoder = (ParquetPartitionDecoder) frame.getParquetDecoder();
                Assert.assertNotNull(decoder);
                for (int r = 0; r < 256; r += 8) {
                    filterRows.add(r);
                }

                // Check both uncompressed VARCHAR_SLICE columns (indices 1, 2).
                for (int colIdx : new int[]{1, 2}) {
                    cols.clear();
                    cols.add(colIdx);
                    cols.add(ColumnType.VARCHAR_SLICE);

                    // Borrowed contiguous decode must report isMmapReferenced() == true.
                    decoder.decodeRowGroup(borrowedBufs, cols, 0, 0, 256, null, true);
                    Assert.assertTrue("uncompressed VARCHAR_SLICE col " + colIdx + " must set mmap_referenced", borrowedBufs.isMmapReferenced());

                    // Borrowed packed & row-filtered decode must also borrow (M5-M1).
                    decoder.decodeRowGroupPacked(borrowedBufs, 0, cols, 0, 0, 256, filterRows.getAddress(), filterRows.size(), false, null, true);
                    Assert.assertTrue("packed uncompressed VARCHAR_SLICE col " + colIdx + " must borrow", borrowedBufs.isMmapReferenced());

                    decoder.decodeRowGroupWithRowFilter(borrowedBufs, 0, cols, 0, 0, 256, filterRows.getAddress(), filterRows.size(), true);
                    Assert.assertTrue("filtered uncompressed VARCHAR_SLICE col " + colIdx + " must borrow", borrowedBufs.isMmapReferenced());

                    // Unpinned ParquetFileDecoder (read_parquet() path, allowBorrowedData = false) on a
                    // temporary cloned parquet buffer must NOT reference mmap and must survive poison + free!
                    final long pqSize = decoder.getFileSize();
                    final long clonedPq = Unsafe.malloc(pqSize, MemoryTag.NATIVE_DEFAULT);
                    try (ParquetFileDecoder fileDec = new ParquetFileDecoder()) {
                        Unsafe.copyMemory(decoder.getFileAddr(), clonedPq, pqSize);
                        fileDec.of(clonedPq, pqSize, MemoryTag.NATIVE_DEFAULT);
                        fileDec.decodeRowGroup(copiedBufs, cols, 0, 0, 256, null, false);
                        Assert.assertFalse("unpinned ParquetFileDecoder VARCHAR_SLICE col " + colIdx + " must not reference mmap", copiedBufs.isMmapReferenced());
                    } finally {
                        // Poison and free backing buffer BEFORE comparing copied slices against borrowed slices!
                        Vect.memset(clonedPq, pqSize, 0xDE);
                        Unsafe.free(clonedPq, pqSize, MemoryTag.NATIVE_DEFAULT);
                    }
                    // Re-decode borrowed on live mmap for byte-by-byte comparison.
                    decoder.decodeRowGroup(borrowedBufs, cols, 0, 0, 256, null, true);
                    final long bAux = borrowedBufs.getChunkAuxPtr(0);
                    final long cAux = copiedBufs.getChunkAuxPtr(0);
                    for (int r = 0; r < 256; r++) {
                        final int bHdr = Unsafe.getInt(bAux + (long) r * 16L);
                        final int cHdr = Unsafe.getInt(cAux + (long) r * 16L);
                        // Ignore bit 1 (ASCII hint from _pm sidecar, which ParquetFileDecoder does not inspect).
                        Assert.assertEquals("header mismatch col " + colIdx + " row " + r, bHdr & ~2, cHdr & ~2);
                        if (bHdr != 4) {
                            final int len = bHdr >>> 4;
                            final long bPtr = Unsafe.getLong(bAux + (long) r * 16L + 8L);
                            final long cPtr = Unsafe.getLong(cAux + (long) r * 16L + 8L);
                            for (int b = 0; b < len; b++) {
                                Assert.assertEquals(
                                        "byte mismatch col " + colIdx + " row " + r + " byte " + b,
                                        Unsafe.getByte(bPtr + b),
                                        Unsafe.getByte(cPtr + b)
                                );
                            }
                        }
                    }
                }

                // M5-M2: ParquetFrameBuffers 0-column decode/decodePacked/decodeRowFiltered must reset stale state.
                final ColumnMapping mapping = new ColumnMapping();
                final IntList colTypes = new IntList();
                final IntHashSet nonEmptyCols = new IntHashSet();
                final IntHashSet emptyCols = new IntHashSet();
                for (int i = 0; i < decoder.getColumnCount(); i++) {
                    final int colId = decoder.getColumnId(i);
                    mapping.addColumn(i, colId, colId);
                    final int t = decoder.getColumnType(i);
                    colTypes.add(ColumnType.tagOf(t) == ColumnType.VARCHAR ? ColumnType.VARCHAR_SLICE : t);
                }
                nonEmptyCols.add(1); // vc_plain (uncompressed VARCHAR_SLICE -> sets mmap_referenced=true)
                try (
                        ParquetColumnResolver resolver = new ParquetColumnResolver(configuration);
                        ParquetFrameBuffers pfb = new ParquetFrameBuffers(resolver)
                ) {
                    resolver.of(mapping, colTypes, null);
                    pfb.reopen(null);

                    resolver.openParquet(decoder, nonEmptyCols);
                    pfb.decode(0, 0, 256, 0, null, true);
                    Assert.assertTrue(pfb.isMmapReferenced());
                    Assert.assertTrue(pfb.getRowBytes() > 0);
                    resolver.openParquet(decoder, emptyCols);
                    pfb.decode(0, 0, 256, 0, null, true);
                    Assert.assertFalse("0-col decode must clear mmap_referenced", pfb.isMmapReferenced());
                    Assert.assertEquals("0-col decode must clear rowBytes", 0L, pfb.getRowBytes());

                    resolver.openParquet(decoder, nonEmptyCols);
                    pfb.decodePacked(0, 0, 256, filterRows.getAddress(), filterRows.size(), false, null, true);
                    Assert.assertTrue(pfb.isMmapReferenced());
                    resolver.openParquet(decoder, emptyCols);
                    pfb.decodePacked(0, 0, 256, filterRows.getAddress(), filterRows.size(), false, null, true);
                    Assert.assertFalse("0-col decodePacked must clear mmap_referenced", pfb.isMmapReferenced());
                    Assert.assertEquals("0-col decodePacked must clear rowBytes", 0L, pfb.getRowBytes());

                    resolver.openParquet(decoder, nonEmptyCols);
                    pfb.decodeRowFiltered(0, 0, 256, filterRows.getAddress(), filterRows.size(), true);
                    Assert.assertTrue(pfb.isMmapReferenced());
                    resolver.openParquet(decoder, emptyCols);
                    pfb.decodeRowFiltered(0, 0, 256, filterRows.getAddress(), filterRows.size(), true);
                    Assert.assertFalse("0-col decodeRowFiltered must clear mmap_referenced", pfb.isMmapReferenced());
                    Assert.assertEquals("0-col decodeRowFiltered must clear rowBytes", 0L, pfb.getRowBytes());
                }
            }
        });
    }

    @Test
    public void testMisalignedPlainParquetExportTimeJoinsLegacyAndBatch() throws Exception {
        // Ensure a 1 MB data page so each column fits in one uncompressed PLAIN page; leading
        // odd-length 1-byte columns force misaligned 4-byte / 8-byte PLAIN page offsets mod 8.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE zc_misaligned (
                        b0 BYTE PARQUET(PLAIN, UNCOMPRESSED),
                        flag BOOLEAN PARQUET(PLAIN, UNCOMPRESSED),
                        k INT PARQUET(PLAIN, UNCOMPRESSED),
                        l0 LONG PARQUET(PLAIN, UNCOMPRESSED),
                        d0 DOUBLE PARQUET(PLAIN, UNCOMPRESSED),
                        dec64 DECIMAL(18,3) PARQUET(PLAIN, UNCOMPRESSED),
                        ts TIMESTAMP PARQUET(PLAIN, UNCOMPRESSED)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("""
                    INSERT INTO zc_misaligned
                    SELECT
                        (x % 7)::BYTE,
                        (x % 2 = 0),
                        (x * 3 - 500)::INT,
                        (x * 101L - 999L),
                        x * 1.25,
                        cast((x * 2.5) as DECIMAL(18,3)),
                        ('2024-05-01'::TIMESTAMP + x * 10_000L)
                    FROM long_sequence(513)""");
            execute("INSERT INTO zc_misaligned (b0, flag, k, l0, d0, dec64, ts) VALUES (1, true, 1, 10, 1.5, cast(2.5 as DECIMAL(18,3)), '2024-05-02T00:00:00.000000Z')");
            execute("ALTER TABLE zc_misaligned CONVERT PARTITION TO PARQUET LIST '2024-05-01'");

            // Second Parquet-partitioned table for ASOF / LT / WINDOW / HORIZON time joins.
            execute("""
                    CREATE TABLE zc_misaligned_rhs (
                        b0 BYTE PARQUET(PLAIN, UNCOMPRESSED),
                        rhs_val DOUBLE PARQUET(PLAIN, UNCOMPRESSED),
                        rhs_cnt LONG PARQUET(PLAIN, UNCOMPRESSED),
                        ts TIMESTAMP PARQUET(PLAIN, UNCOMPRESSED)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("""
                    INSERT INTO zc_misaligned_rhs
                    SELECT
                        (x % 7)::BYTE,
                        x * 0.75,
                        x * 11L,
                        ('2024-05-01'::TIMESTAMP + x * 10_000L - 3_000L)
                    FROM long_sequence(515)""");
            execute("INSERT INTO zc_misaligned_rhs (b0, rhs_val, rhs_cnt, ts) VALUES (1, 9.5, 77, '2024-05-02T00:00:00.000000Z')");
            execute("ALTER TABLE zc_misaligned_rhs CONVERT PARTITION TO PARQUET LIST '2024-05-01'");

            // Verify at least one fixed-width PLAIN column is misaligned mod 8 on disk:
            // default 7-arg decodeRowGroup(..., true) copies to an aligned address, whereas
            // explicit 8-arg decodeRowGroup(..., true, true) borrows the unaligned mmap slice.
            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            try {
                if ("mmap".equals(readMode)) {
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    try (
                            RecordCursorFactory factory = select("SELECT * FROM zc_misaligned WHERE ts IN '2024-05-01'");
                            PageFrameCursor pfc = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                            DirectIntList cols = new DirectIntList(2, MemoryTag.NATIVE_DEFAULT);
                            RowGroupBuffers alignedBufs = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER)
                    ) {
                        final PageFrame frame = pfc.next();
                        Assert.assertNotNull(frame);
                        final ParquetPartitionDecoder decoder = (ParquetPartitionDecoder) frame.getParquetDecoder();
                        Assert.assertNotNull(decoder);
                        int unalignedBorrowedCols = 0;
                        for (int c = 2; c < decoder.getColumnCount(); c++) {
                            final int colType = decoder.getColumnType(c);
                            final int align = Math.min(ColumnType.sizeOf(colType), 8);
                            cols.clear();
                            cols.add(c);
                            cols.add(colType);

                            decoder.decodeRowGroup(alignedBufs, cols, 0, 0, 513, null, true);
                            Assert.assertEquals(
                                    "aligned-only borrow must always yield an aligned pointer col=" + c,
                                    0L,
                                    alignedBufs.getChunkDataPtr(0) % align
                            );

                            try (RowGroupBuffers freshUnaligned = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER)) {
                                decoder.decodeRowGroup(freshUnaligned, cols, 0, 0, 513, null, true, true);
                                if (freshUnaligned.isMmapReferenced()) {
                                    Assert.assertEquals(0L, freshUnaligned.getRetainedCapacity(false));
                                    if (freshUnaligned.getChunkDataPtr(0) % align != 0L) {
                                        Assert.assertFalse("aligned-only borrow must not borrow misaligned col=" + c, alignedBufs.isMmapReferenced());
                                        unalignedBorrowedCols++;
                                    }
                                }
                            }
                        }
                        Assert.assertTrue("expected at least one misaligned PLAIN column in zc_misaligned", unalignedBorrowedCols > 0);
                    }
                }

                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    // (a) COPY ... TO ... WITH FORMAT PARQUET under BATCH (ParquetExportMode.BATCH_COLUMNS ->
                    //     HybridColumnMaterializer) must fall back cleanly on unaligned borrowed pages without UB.
                    final String exportSelect = "SELECT b0, flag, k, l0, d0, dec64, ts FROM zc_misaligned";
                    final String exportName = "misaligned_batch_" + readMode + "_" + isDirect;
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(exportSelect)) {
                        Assert.assertEquals(
                                ParquetExportMode.BATCH_COLUMNS,
                                ParquetExportMode.determineExportMode(factory, false, sqlExecutionContext)
                        );
                    }
                    try (
                            CopyExportRequestJob job = new CopyExportRequestJob(engine);
                            RecordCursorFactory factory = select("COPY (" + exportSelect + ") TO '" + exportName + "' WITH FORMAT PARQUET")
                    ) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                        }
                        Assert.assertTrue(job.run());
                        drainWalQueue();
                    }
                    final String readExported = "read_parquet('" + exportRoot + File.separator + exportName + ".parquet')";
                    assertMatchesLegacy(compiler, sqlExecutionContext, "SELECT count(), sum(k), sum(l0), avg(d0) FROM " + readExported);
                    assertMatchesLegacy(compiler, sqlExecutionContext, "SELECT * FROM " + readExported);

                    // (b) Native time joins (ASOF, LT, WINDOW, HORIZON) over misaligned Parquet TIMESTAMP pages.
                    assertMatchesLegacy(
                            compiler,
                            sqlExecutionContext,
                            "SELECT l.ts, l.k, l.d0, r.rhs_val FROM zc_misaligned l ASOF JOIN zc_misaligned_rhs r ON (b0)"
                    );
                    assertMatchesLegacy(
                            compiler,
                            sqlExecutionContext,
                            "SELECT l.ts, l.k, l.d0, r.rhs_val FROM zc_misaligned l LT JOIN zc_misaligned_rhs r ON (b0)"
                    );
                    assertMatchesLegacy(
                            compiler,
                            sqlExecutionContext,
                            "SELECT l.ts, l.k, sum(r.rhs_val) s FROM zc_misaligned l WINDOW JOIN zc_misaligned_rhs r ON (l.b0 = r.b0) RANGE BETWEEN 1 second PRECEDING AND CURRENT ROW"
                    );
                    assertMatchesLegacy(
                            compiler,
                            sqlExecutionContext,
                            "SELECT l.ts, h.offset, sum(r.rhs_val) s FROM zc_misaligned l HORIZON JOIN zc_misaligned_rhs r ON (l.b0 = r.b0) RANGE FROM -1s TO 1s STEP 1s AS h GROUP BY l.ts, h.offset ORDER BY l.ts, h.offset LIMIT 50"
                    );

                    // (c) & (d) Legacy vectorized aggregations (PageFrameMemoryPool) vs BATCH aggregations
                    //     on both the Parquet table and read_parquet().
                    assertMatchesLegacy(compiler, sqlExecutionContext, "SELECT sum(l0), avg(d0), min(k), max(l0), count() FROM zc_misaligned");
                    assertMatchesLegacy(compiler, sqlExecutionContext, "SELECT b0, count(), sum(l0), avg(d0) FROM zc_misaligned GROUP BY b0 ORDER BY b0");
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    private static void runParallel(CustomisableRunnable runnable) throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(newPool(), runnable, configuration, LOG));
    }
}
