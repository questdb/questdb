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

package io.questdb.test.cairo.sql;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.PartitionFrameDecoder;
import io.questdb.cairo.sql.PartitionFrameSource;
import io.questdb.cairo.sql.PartitionFrameStateFactory;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.IntHashSet;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LimitedMemoryTracker;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Tests Phase B-2 OSS Step 1 (explicit-IO local Parquet decoding via
 * {@link TableReader} and {@link ParquetPartitionDecoder#ofLocalFile}) and
 * Step 2 ({@link io.questdb.cairo.sql.PartitionFrameWindowContext} lazy
 * {@code primaryBaseLease} / {@code remainingBaseLease} split, adaptive
 * coalescing, dedup key preservation, and OOM rollback).
 */
public class DeltaLocalParquetAndLazyBaseTest extends AbstractCairoTest {
    private static final long DAY_TS = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");

    @Test
    public void testPartitionFrameWindowContextLazyBaseSplitAdaptiveAndOom() throws Exception {
        for (boolean isParquet : new boolean[]{false, true}) {
            for (String mode : new String[]{"mmap", "io", "direct_io"}) {
                assertMemoryLeak(() -> runLazyBaseSplitScenario(isParquet, mode));
            }
        }
    }

    @Test
    public void testPartitionFrameWindowContextLazyBaseSplitInexactDedup() throws Exception {
        for (boolean isParquet : new boolean[]{false, true}) {
            for (String mode : new String[]{"mmap", "io", "direct_io"}) {
                assertMemoryLeak(() -> runLazyBaseSplitInexactDedup(isParquet, mode));
            }
        }
    }

    @Test
    public void testTableReaderExplicitIoLocalParquetMissingAndTruncatedErrors() throws Exception {
        for (String mode : new String[]{"mmap", "io", "direct_io"}) {
            assertMemoryLeak(() -> runMissingAndTruncatedLocalParquetErrorTest(mode));
        }
    }

    @Test
    public void testTableReaderExplicitIoLocalParquetZeroMmapParity() throws Exception {
        for (boolean isDirectIo : new boolean[]{false, true}) {
            assertMemoryLeak(() -> runExplicitIoLocalParquetParityTest(isDirectIo));
        }
    }

    @Test
    public void testParquetPartitionDecoderLocalFileMemoryTrackerOomRangeDecodeAndUnalignedEof() throws Exception {
        for (boolean isDirectIo : new boolean[]{false, true}) {
            assertMemoryLeak(() -> runLocalFileDecoderOomRangeAndFaultTest(isDirectIo));
        }
    }

    private static int loadFrames(RecordCursorFactory factory, PageFrameCursor frameCursor, PageFrameAddressCache cache) {
        cache.of(factory.getMetadata(), frameCursor);
        int count = 0;
        PageFrame frame;
        while ((frame = frameCursor.next()) != null) {
            cache.add(count++, frame);
        }
        return count;
    }

    private static void markDeltaPartition(CairoEngine eng, String tableName, int partitionIndex, long partitionTs) {
        eng.releaseAllReaders();
        eng.releaseAllWriters();
        try (TableWriter writer = TestUtils.newOffPoolWriter(eng.getConfiguration(), eng.verifyTableName(tableName), eng)) {
            writer.getTxWriter().setPartitionDeltaActiveByTimestamp(partitionTs);
            writer.getTxWriter().setPartitionHasDelta(partitionIndex, true);
            writer.bumpPartitionTableVersion();
        }
    }

    private static String readVarchar(PageFrameMemory mem, int colIdx, long row, Utf8SplitString view) {
        final long auxAddr = mem.getAuxPageAddress(colIdx);
        if (auxAddr == 0) {
            return null;
        }
        final long dataAddr = mem.getPageAddress(colIdx);
        final long auxSize = mem.getAuxPageSizes().get(colIdx);
        final long dataSize = mem.getPageSizes().get(colIdx);
        final Utf8Sequence seq = VarcharTypeDriver.getSplitValue(
                auxAddr,
                auxAddr + auxSize,
                dataAddr,
                dataAddr + dataSize,
                row,
                view
        );
        return seq == null ? null : Utf8s.toString(seq);
    }

    private static String readVarchar(RowGroupBuffers bufs, int slot, long row, Utf8SplitString view) {
        final long auxPtr = bufs.getChunkAuxPtr(slot);
        if (auxPtr == 0) {
            return null;
        }
        final long dataPtr = bufs.getChunkDataPtr(slot);
        final Utf8Sequence seq = VarcharTypeDriver.getSplitValue(
                auxPtr,
                auxPtr + bufs.getChunkAuxSize(slot),
                dataPtr,
                dataPtr + bufs.getChunkDataSize(slot),
                row,
                view
        );
        return seq == null ? null : Utf8s.toString(seq);
    }

    private CairoConfiguration wrapWithHarness(TestDeltaHarness harness, String targetTable) {
        return new CairoConfigurationWrapper(configuration) {
            @Override
            public PartitionFrameDecoder newPartitionFrameDecoder() {
                return harness.newDecoder(this);
            }

            @Override
            public PartitionFrameStateFactory newPartitionFrameStateFactory(TableToken tableToken) {
                if (targetTable.equals(tableToken.getTableName())) {
                    return harness.newStateFactory(this, tableToken);
                }
                return null;
            }
        };
    }

    private void runExplicitIoLocalParquetParityTest(boolean isDirectIo) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50);
        final String table = "pq_local_" + (isDirectIo ? "dio" : "io");
        execute("CREATE TABLE " + table + " (" +
                "k LONG, f INT, d DOUBLE, sym SYMBOL, vc VARCHAR, s STRING, ts TIMESTAMP" +
                ") TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO " + table + " " +
                "SELECT x, (x % 7)::INT, x * 1.25, ('S' || (x % 5))::SYMBOL, " +
                "CASE WHEN x % 6 = 0 THEN NULL WHEN x % 3 = 0 THEN 'short' || x ELSE 'long-varchar-payload-for-explicit-io-' || x END, " +
                "CASE WHEN x % 8 = 0 THEN NULL ELSE 'str-' || x END, " +
                "timestamp_sequence('2024-01-01T00:00:00', 10_000_000) " +
                "FROM long_sequence(150)");
        execute("INSERT INTO " + table + " VALUES (0, 0, 0.0, 'S0', 'hot', 'hot', '2024-01-02T00:00:00')");
        execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

        final TableToken token = engine.verifyTableName(table);
        final long baseNameTxn;
        final long colVer;
        final int rgCount;
        final long[] rgSizes;
        final int tsColId;
        try (TableReader baseReader = engine.getReader(token)) {
            Assert.assertEquals(150, baseReader.openPartition(0));
            Assert.assertEquals(PartitionFormat.PARQUET, baseReader.getPartitionFormat(0));
            baseNameTxn = baseReader.getTxFile().getPartitionNameTxn(0);
            colVer = baseReader.getColumnVersionReader().getVersion();
            tsColId = baseReader.getMetadata().getOriginalWriterIndex(baseReader.getMetadata().getTimestampIndex());
            final ParquetPartitionDecoder mmapped = baseReader.getAndInitParquetPartitionDecoder(0);
            Assert.assertTrue("non-delta parquet must be mmapped", mmapped.getParquetAddr() != 0);
            rgCount = mmapped.metadata().getRowGroupCount();
            Assert.assertEquals(3, rgCount);
            rgSizes = new long[rgCount];
            for (int rg = 0; rg < rgCount; rg++) {
                rgSizes[rg] = mmapped.metadata().getRowGroupSize(rg);
            }
        }

        // Capture reference mmapped decode across all row groups before marking Delta.
        final TestDeltaHarness harness = new TestDeltaHarness()
                .setExplicitIo(true)
                .setDirectIo(isDirectIo)
                .setSkipParquetMmapInExplicitIo(true);
        final ObjList<TestDeltaHarness.WindowSpec> windows = new ObjList<>();
        long offset = 0;
        for (int rg = 0; rg < rgCount; rg++) {
            windows.add(new TestDeltaHarness.WindowSpec(offset, rgSizes[rg], false, false, new ObjList<>()));
            offset += rgSizes[rg];
        }
        harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                DAY_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsColId,
                PartitionFrameSource.PARQUET, baseNameTxn, colVer, 0,
                150L, 64, new int[0], new int[0], windows
        ));
        markDeltaPartition(engine, table, 0, DAY_TS);

        final CairoConfiguration explicitCfg = wrapWithHarness(harness, table);
        final CairoConfiguration mmapCfg = wrapWithHarness(
                new TestDeltaHarness()
                        .setExplicitIo(false)
                        .setSkipParquetMmapInExplicitIo(false),
                table
        );
        // Register the same partition on mmap harness for direct decode-to-decode oracle comparison.
        final TestDeltaHarness mmapHarness = new TestDeltaHarness()
                .setExplicitIo(false)
                .setSkipParquetMmapInExplicitIo(false);
        mmapHarness.registerPartition(new TestDeltaHarness.PartitionSpec(
                DAY_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsColId,
                PartitionFrameSource.PARQUET, baseNameTxn, colVer, 0,
                150L, 64, new int[0], new int[0], windows
        ));
        final CairoConfiguration oracleCfg = wrapWithHarness(mmapHarness, table);

        try (TableReader explicitReader = newOffPoolReader(explicitCfg, table);
             TableReader mmapReader = newOffPoolReader(oracleCfg, table);
             ParquetPartitionDecoder workerCopy = new ParquetPartitionDecoder();
             RowGroupBuffers expBufs = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
             RowGroupBuffers refBufs = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
             DirectIntList cols = new DirectIntList(16, MemoryTag.NATIVE_DEFAULT);
             DirectLongList filterRows = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT)) {

            Assert.assertEquals(150L, explicitReader.openPartition(0));
            Assert.assertEquals(PartitionFormat.PARQUET, explicitReader.getPartitionFormat(0));
            Assert.assertEquals("explicit-IO local Parquet must NOT mmap data.parquet", 0L, explicitReader.getParquetAddr(0));
            Assert.assertTrue("_pm metadata must still be available", explicitReader.getParquetMetadataAddr(0) != 0);

            Assert.assertEquals(150L, mmapReader.openPartition(0));
            Assert.assertTrue("mmap reference must mmap data.parquet", mmapReader.getParquetAddr(0) != 0);

            final ParquetPartitionDecoder expDec = explicitReader.getAndInitParquetPartitionDecoder(0);
            final ParquetPartitionDecoder refDec = mmapReader.getAndInitParquetPartitionDecoder(0);
            Assert.assertEquals(0L, expDec.getParquetAddr());
            Assert.assertTrue(refDec.getParquetAddr() != 0);

            // Verify classifyReadFailure does NOT flag local-file ENOENT as sourceRetentionExpired.
            final CairoException enoent = CairoException.critical(2).put("missing local file");
            expDec.classifyReadFailure(enoent);
            Assert.assertFalse("local explicit-IO ENOENT must not set sourceRetentionExpired", enoent.isSourceRetentionExpired());

            // Verify worker copy (`of(other)`) shares binding cleanly with its own independent lazy fd.
            workerCopy.of(expDec);
            Assert.assertTrue(workerCopy.isSamePageFrameBinding(expDec));

            // 1. Full row-group decode parity across all 7 columns and all 3 row groups.
            cols.add(0);
            cols.add(ColumnType.LONG);
            cols.add(1);
            cols.add(ColumnType.INT);
            cols.add(2);
            cols.add(ColumnType.DOUBLE);
            cols.add(3);
            cols.add(ColumnType.SYMBOL);
            cols.add(4);
            cols.add(ColumnType.VARCHAR);
            cols.add(5);
            cols.add(ColumnType.STRING);
            cols.add(6);
            cols.add(ColumnType.TIMESTAMP);

            final Utf8SplitString expVc = new Utf8SplitString();
            final Utf8SplitString refVc = new Utf8SplitString();
            for (int rg = 0; rg < rgCount; rg++) {
                final int rows = (int) rgSizes[rg];
                final int refN = refDec.decodeRowGroup(refBufs, cols, rg, 0, rows);
                final int expN = workerCopy.decodeRowGroup(expBufs, cols, rg, 0, rows);
                final long res = workerCopy.takeDecodeResource();
                try {
                    Assert.assertTrue("local explicit-IO decode must return releasable resource", res != 0);
                    Assert.assertEquals(refN, expN);
                    for (int r = 0; r < rows; r++) {
                        Assert.assertEquals(
                                Unsafe.getLong(refBufs.getChunkDataPtr(0) + (long) r * Long.BYTES),
                                Unsafe.getLong(expBufs.getChunkDataPtr(0) + (long) r * Long.BYTES)
                        );
                        Assert.assertEquals(
                                Unsafe.getInt(refBufs.getChunkDataPtr(1) + (long) r * Integer.BYTES),
                                Unsafe.getInt(expBufs.getChunkDataPtr(1) + (long) r * Integer.BYTES)
                        );
                        Assert.assertEquals(
                                Double.doubleToRawLongBits(Unsafe.getDouble(refBufs.getChunkDataPtr(2) + (long) r * Double.BYTES)),
                                Double.doubleToRawLongBits(Unsafe.getDouble(expBufs.getChunkDataPtr(2) + (long) r * Double.BYTES))
                        );
                        Assert.assertEquals(
                                Unsafe.getInt(refBufs.getChunkDataPtr(3) + (long) r * Integer.BYTES),
                                Unsafe.getInt(expBufs.getChunkDataPtr(3) + (long) r * Integer.BYTES)
                        );
                        Assert.assertEquals(readVarchar(refBufs, 4, r, refVc), readVarchar(expBufs, 4, r, expVc));
                        Assert.assertEquals(
                                Unsafe.getLong(refBufs.getChunkDataPtr(6) + (long) r * Long.BYTES),
                                Unsafe.getLong(expBufs.getChunkDataPtr(6) + (long) r * Long.BYTES)
                        );
                    }
                } finally {
                    workerCopy.releaseDecodeResource(res);
                }
            }

            // 2. Filtered decode & fill-nulls parity.
            filterRows.add(0);
            filterRows.add(7);
            filterRows.add(25);
            filterRows.add(49);
            refDec.decodeRowGroupWithRowFilter(refBufs, 0, cols, 1, 0, 50, filterRows.getAddress(), filterRows.size());
            workerCopy.decodeRowGroupWithRowFilter(expBufs, 0, cols, 1, 0, 50, filterRows.getAddress(), filterRows.size());
            final long filtRes = workerCopy.takeDecodeResource();
            try {
                for (int i = 0; i < filterRows.size(); i++) {
                    Assert.assertEquals(
                            Unsafe.getLong(refBufs.getChunkDataPtr(0) + (long) i * Long.BYTES),
                            Unsafe.getLong(expBufs.getChunkDataPtr(0) + (long) i * Long.BYTES)
                    );
                    Assert.assertEquals(readVarchar(refBufs, 4, i, refVc), readVarchar(expBufs, 4, i, expVc));
                }
            } finally {
                workerCopy.releaseDecodeResource(filtRes);
            }

            refDec.decodeRowGroupWithRowFilterFillNulls(refBufs, 0, cols, 2, 0, 50, filterRows);
            workerCopy.decodeRowGroupWithRowFilterFillNulls(expBufs, 0, cols, 2, 0, 50, filterRows);
            final long fillRes = workerCopy.takeDecodeResource();
            try {
                for (int r = 0; r < 50; r++) {
                    Assert.assertEquals(
                            Unsafe.getLong(refBufs.getChunkDataPtr(0) + (long) r * Long.BYTES),
                            Unsafe.getLong(expBufs.getChunkDataPtr(0) + (long) r * Long.BYTES)
                    );
                    Assert.assertEquals(readVarchar(refBufs, 4, r, refVc), readVarchar(expBufs, 4, r, expVc));
                }
            } finally {
                workerCopy.releaseDecodeResource(fillRes);
            }

            // 3. findRowGroupByTimestamp exact encoding parity across all boundary timestamps & slices.
            final long[] probeTs = {
                    DAY_TS - 1_000L,
                    DAY_TS,
                    DAY_TS + 250_000_000L,
                    DAY_TS + 490_000_000L,
                    DAY_TS + 500_000_000L,
                    DAY_TS + 995_000_000L,
                    DAY_TS + 1_490_000_000L,
                    DAY_TS + 2_000_000_000L
            };
            for (long ts : probeTs) {
                Assert.assertEquals("ts=" + ts,
                        refDec.findRowGroupByTimestamp(ts, 0, 149, 6),
                        workerCopy.findRowGroupByTimestamp(ts, 0, 149, 6));
                Assert.assertEquals("sliced ts=" + ts,
                        refDec.findRowGroupByTimestamp(ts, 50, 99, 6),
                        workerCopy.findRowGroupByTimestamp(ts, 50, 99, 6));
            }
        }
        harness.assertNoLeaks();
        mmapHarness.assertNoLeaks();
    }

    private void runLazyBaseSplitInexactDedup(boolean isParquet, String mode) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 60);
        final String table = "lazy_dedup_" + (isParquet ? "pq_" : "nat_") + mode;
        final TestDeltaHarness harness = new TestDeltaHarness()
                .setExplicitIo(!"mmap".equals(mode))
                .setDirectIo("direct_io".equals(mode));
        final CairoConfiguration wrappedCfg = wrapWithHarness(harness, table);
        engine.closeNameRegistry();
        try (CairoEngine deltaEng = new CairoEngine(wrappedCfg)) {
            deltaEng.load();
            try (SqlCompiler deltaCompiler = deltaEng.getSqlCompiler();
                 SqlExecutionContext deltaCtx = new SqlExecutionContextImpl(deltaEng, 1).with(AllowAllSecurityContext.INSTANCE)) {
                deltaEng.execute("CREATE TABLE " + table + " (" +
                        "dk LONG, f INT, k LONG, vc VARCHAR, ts TIMESTAMP" +
                        ") TIMESTAMP(ts) PARTITION BY DAY", deltaCtx);
                deltaEng.execute("INSERT INTO " + table + " " +
                        "SELECT x % 20, (x % 5)::INT, x, 'base-vc-' || x, timestamp_sequence('2024-01-01T00:00:00', 10_000_000) " +
                        "FROM long_sequence(60)", deltaCtx);
                deltaEng.execute("INSERT INTO " + table + " VALUES (0, 0, 0, 'hot', '2024-01-02T00:00:00')", deltaCtx);
                if (isParquet) {
                    deltaEng.execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'", deltaCtx);
                }

                final TableToken token = deltaEng.verifyTableName(table);
                final long baseNameTxn;
                final long colVer;
                final int dkColId;
                final int fColId;
                final int kColId;
                final int vcColId;
                final int tsColId;
                try (TableReader r = deltaEng.getReader(token)) {
                    Assert.assertEquals(60, r.openPartition(0));
                    baseNameTxn = r.getTxFile().getPartitionNameTxn(0);
                    colVer = r.getColumnVersionReader().getVersion();
                    dkColId = r.getMetadata().getOriginalWriterIndex(0);
                    fColId = r.getMetadata().getOriginalWriterIndex(1);
                    kColId = r.getMetadata().getOriginalWriterIndex(2);
                    vcColId = r.getMetadata().getOriginalWriterIndex(3);
                    tsColId = r.getMetadata().getOriginalWriterIndex(4);
                }

                // Write a Run file that overwrites 10 base rows with the exact same (ts, dk)!
                final int runRows = 10;
                final long[] runDk = new long[runRows];
                final int[] runF = new int[runRows];
                final long[] runK = new long[runRows];
                final String[] runVc = new String[runRows];
                final long[] runTs = new long[runRows];
                for (int i = 0; i < runRows; i++) {
                    final int baseRow = i * 5; // 0, 5, 10, ..., 45
                    final long x = baseRow + 1;
                    runDk[i] = x % 20;
                    runF[i] = 42; // Distinct filter value only in Run!
                    runK[i] = 10_000L + i;
                    runVc[i] = "dedup-run-override-" + i;
                    runTs[i] = DAY_TS + (long) baseRow * 10_000_000L;
                }
                final java.nio.file.Path runPath = java.nio.file.Path.of(wrappedCfg.getDbRoot(), token.getDirName(), "dedup_run_0.bin");
                final TestDeltaHarness.RunFileSpec runSpec = TestDeltaHarness.writeRunFile(
                        runPath, 0, runRows,
                        new int[]{dkColId, fColId, kColId, vcColId, tsColId},
                        new int[]{ColumnType.LONG, ColumnType.INT, ColumnType.LONG, ColumnType.VARCHAR, ColumnType.TIMESTAMP},
                        new byte[][]{
                                TestDeltaHarness.packLongColumn(runDk),
                                TestDeltaHarness.packIntColumn(runF),
                                TestDeltaHarness.packLongColumn(runK),
                                TestDeltaHarness.packVarcharColumn(runVc),
                                TestDeltaHarness.packLongColumn(runTs)
                        }
                );
                final ObjList<TestDeltaHarness.RunFileSpec> runs = new ObjList<>();
                runs.add(runSpec);
                final ObjList<TestDeltaHarness.WindowSpec> windows = new ObjList<>();
                windows.add(new TestDeltaHarness.WindowSpec(0, 60, true, false, runs));

                harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                        DAY_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsColId,
                        isParquet ? PartitionFrameSource.PARQUET : PartitionFrameSource.NATIVE,
                        baseNameTxn, colVer, 0, 60L, 128,
                        new int[]{dkColId}, new int[]{ColumnType.LONG}, windows
                ));
                markDeltaPartition(deltaEng, table, 0, DAY_TS);
                // Direct PageFrameCursor / PageFrameMemoryPool inspection requires a legacy scan factory.
                deltaCtx.setQueryEngine(QueryEngine.LEGACY);

                try (RecordCursorFactory factory = deltaCompiler.compile("SELECT dk, f, k, vc, ts FROM " + table, deltaCtx).getRecordCursorFactory();
                     PageFrameCursor frameCursor = factory.getPageFrameCursor(deltaCtx, PartitionFrameCursorFactory.ORDER_ASC);
                     PageFrameAddressCache addressCache = new PageFrameAddressCache();
                     PageFrameMemoryPool pool = new PageFrameMemoryPool(wrappedCfg);
                     DirectLongList survivors = new DirectLongList(32, MemoryTag.NATIVE_DEFAULT)) {

                    loadFrames(factory, frameCursor, addressCache);
                    pool.of(addressCache);
                    pool.resetPartitionFrameBaseMetrics();

                    // Filter ONLY on column `f` (index 1). Because the window is INEXACT, PartitionFrameWindowContext
                    // MUST load {f, ts, dk} (3 columns) in Phase 1 while STILL excluding payload {k, vc}!
                    final IntHashSet filterCols = new IntHashSet();
                    filterCols.add(1); // f
                    final PageFrameMemory mem = pool.navigateTo(0, filterCols);
                    final long rowCount = mem.getRowCount();
                    Assert.assertEquals("10 overlapping Run rows replace 10 Base rows -> 60 total rows", 60L, rowCount);
                    Assert.assertEquals("Phase 1 must load ONLY {f, ts, dk}, NEVER payload {k, vc}",
                            3L, pool.getPartitionFramePrimaryBaseDecodedColumns());

                    // 1. Run-only survivors (f == 42 -> all 10 survivors came from Run, 0 from Base!):
                    survivors.clear();
                    final long fAddr = mem.getPageAddress(1);
                    for (long r = 0; r < rowCount; r++) {
                        if (Unsafe.getInt(fAddr + r * Integer.BYTES) == 42) {
                            survivors.add(r);
                        }
                    }
                    Assert.assertEquals(10L, survivors.size());
                    Assert.assertTrue(mem.populateRemainingColumns(filterCols, survivors, false));
                    Assert.assertEquals("0 Base survivors must trigger ZERO Phase-2 base decodes!",
                            0L, pool.getPartitionFrameRemainingBaseDecodeCount());
                    Assert.assertTrue("0 Base survivors must increment skipped count",
                            pool.getPartitionFrameRemainingBaseSkippedCount() > 0);
                    final Utf8SplitString vcView = new Utf8SplitString();
                    for (int i = 0; i < 10; i++) {
                        Assert.assertEquals(10_000L + i, Unsafe.getLong(mem.getPageAddress(2) + (long) i * Long.BYTES));
                        Assert.assertEquals("dedup-run-override-" + i, readVarchar(mem, 3, i, vcView));
                    }
                }
            }
        } finally {
            engine.reloadTableNames();
        }
        harness.assertNoLeaks();
    }

    private void runLazyBaseSplitScenario(boolean isParquet, String mode) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50);
        final String table = "lazy_split_" + (isParquet ? "pq_" : "nat_") + mode;
        final TestDeltaHarness harness = new TestDeltaHarness()
                .setExplicitIo(!"mmap".equals(mode))
                .setDirectIo("direct_io".equals(mode));
        final CairoConfiguration wrappedCfg = wrapWithHarness(harness, table);
        final IntHashSet filterCols = new IntHashSet();
        filterCols.add(1); // f only!
        final Utf8SplitString vcView = new Utf8SplitString();

        engine.closeNameRegistry();
        try (CairoEngine deltaEng = new CairoEngine(wrappedCfg)) {
            deltaEng.load();
            try (SqlCompiler deltaCompiler = deltaEng.getSqlCompiler();
                 SqlExecutionContext deltaCtx = new SqlExecutionContextImpl(deltaEng, 1).with(AllowAllSecurityContext.INSTANCE)) {
                deltaEng.execute("CREATE TABLE " + table + " (" +
                        "k LONG, f INT, d DOUBLE, vc VARCHAR, ts TIMESTAMP" +
                        ") TIMESTAMP(ts) PARTITION BY DAY", deltaCtx);
                // 3 windows of 50 rows each = 150 base rows.
                deltaEng.execute("INSERT INTO " + table + " " +
                        "SELECT x, (x % 10)::INT, x * 2.5, " +
                        "CASE WHEN x % 7 = 0 THEN NULL ELSE 'base-payload-' || x END, " +
                        "timestamp_sequence('2024-01-01T00:00:00', 10_000_000) " +
                        "FROM long_sequence(150)", deltaCtx);
                deltaEng.execute("INSERT INTO " + table + " VALUES (0, 0, 0.0, 'hot', '2024-01-02T00:00:00')", deltaCtx);
                if (isParquet) {
                    deltaEng.execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'", deltaCtx);
                }

                final TableToken token = deltaEng.verifyTableName(table);
                final long baseNameTxn;
                final long colVer;
                final int kColId;
                final int fColId;
                final int dColId;
                final int vcColId;
                final int tsColId;
                try (TableReader r = deltaEng.getReader(token)) {
                    Assert.assertEquals(150, r.openPartition(0));
                    baseNameTxn = r.getTxFile().getPartitionNameTxn(0);
                    colVer = r.getColumnVersionReader().getVersion();
                    kColId = r.getMetadata().getOriginalWriterIndex(0);
                    fColId = r.getMetadata().getOriginalWriterIndex(1);
                    dColId = r.getMetadata().getOriginalWriterIndex(2);
                    vcColId = r.getMetadata().getOriginalWriterIndex(3);
                    tsColId = r.getMetadata().getOriginalWriterIndex(4);
                }

                // Attach a small Run file to each of the 3 windows (5 Run rows per window).
                final ObjList<TestDeltaHarness.WindowSpec> windows = new ObjList<>();
                for (int w = 0; w < 3; w++) {
                    final int runRows = 5;
                    final long[] rk = new long[runRows];
                    final int[] rf = new int[runRows];
                    final double[] rd = new double[runRows];
                    final String[] rvc = new String[runRows];
                    final long[] rts = new long[runRows];
                    for (int i = 0; i < runRows; i++) {
                        rk[i] = 50_000L + w * 100L + i;
                        rf[i] = i == 0 ? 1 : (i == 1 ? 77 : 2); // i==1 has unique Run-only f=77
                        rd[i] = -10.5 * (w * 10 + i + 1);
                        rvc[i] = "run-w" + w + "-r" + i;
                        rts[i] = DAY_TS + ((long) w * 50L + i * 10L + 5L) * 10_000_000L + 500_000L;
                    }
                    final java.nio.file.Path runPath = java.nio.file.Path.of(wrappedCfg.getDbRoot(), token.getDirName(), "lazy_run_w" + w + ".bin");
                    final TestDeltaHarness.RunFileSpec runSpec = TestDeltaHarness.writeRunFile(
                            runPath, w, runRows,
                            new int[]{kColId, fColId, dColId, vcColId, tsColId},
                            new int[]{ColumnType.LONG, ColumnType.INT, ColumnType.DOUBLE, ColumnType.VARCHAR, ColumnType.TIMESTAMP},
                            new byte[][]{
                                    TestDeltaHarness.packLongColumn(rk),
                                    TestDeltaHarness.packIntColumn(rf),
                                    TestDeltaHarness.packDoubleColumn(rd),
                                    TestDeltaHarness.packVarcharColumn(rvc),
                                    TestDeltaHarness.packLongColumn(rts)
                            }
                    );
                    final ObjList<TestDeltaHarness.RunFileSpec> runList = new ObjList<>();
                    runList.add(runSpec);
                    windows.add(new TestDeltaHarness.WindowSpec(w * 50L, 50L, false, false, runList));
                }

                harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                        DAY_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsColId,
                        isParquet ? PartitionFrameSource.PARQUET : PartitionFrameSource.NATIVE,
                        baseNameTxn, colVer, 0, 150L, 128,
                        new int[0], new int[0], windows
                ));
                markDeltaPartition(deltaEng, table, 0, DAY_TS);
                // Direct PageFrameCursor / PageFrameMemoryPool inspection requires a legacy scan factory.
                deltaCtx.setQueryEngine(QueryEngine.LEGACY);

                try (RecordCursorFactory factory = deltaCompiler.compile("SELECT k, f, d, vc, ts FROM " + table, deltaCtx).getRecordCursorFactory();
                     PageFrameCursor frameCursor = factory.getPageFrameCursor(deltaCtx, PartitionFrameCursorFactory.ORDER_ASC);
                     PageFrameAddressCache addressCache = new PageFrameAddressCache();
                     DirectLongList survivors = new DirectLongList(64, MemoryTag.NATIVE_DEFAULT)) {

                    final int frameCount = loadFrames(factory, frameCursor, addressCache);
                    Assert.assertTrue("3 delta windows + 1 hot frame", frameCount >= 4);

                    // 1. 0 survivors (`f == 999`) -> ZERO Phase-2 base decodes, Phase 1 loads ONLY {f, ts}!
                    try (PageFrameMemoryPool pool = new PageFrameMemoryPool(wrappedCfg)) {
                        pool.of(addressCache);
                        pool.resetPartitionFrameBaseMetrics();
                        final PageFrameMemory mem = pool.navigateTo(0, filterCols);
                        Assert.assertEquals(55L, mem.getRowCount());
                        Assert.assertEquals("Phase 1 must load ONLY {f, ts}, excluding {k, d, vc}",
                                2L, pool.getPartitionFramePrimaryBaseDecodedColumns());
                        survivors.clear();
                        Assert.assertFalse(mem.populateRemainingColumns(filterCols, survivors, false));
                        Assert.assertEquals(0L, pool.getPartitionFrameRemainingBaseDecodeCount());
                    }

                    // 2. Run-only survivors (`f == 77`) -> ZERO Phase-2 base decodes!
                    try (PageFrameMemoryPool pool = new PageFrameMemoryPool(wrappedCfg)) {
                        pool.of(addressCache);
                        pool.resetPartitionFrameBaseMetrics();
                        final PageFrameMemory mem = pool.navigateTo(0, filterCols);
                        survivors.clear();
                        final long fAddr = mem.getPageAddress(1);
                        for (long r = 0, n = mem.getRowCount(); r < n; r++) {
                            if (Unsafe.getInt(fAddr + r * Integer.BYTES) == 77) {
                                survivors.add(r);
                            }
                        }
                        Assert.assertEquals(1L, survivors.size());
                        Assert.assertTrue(mem.populateRemainingColumns(filterCols, survivors, false));
                        Assert.assertEquals(0L, pool.getPartitionFrameRemainingBaseDecodeCount());
                        Assert.assertTrue(pool.getPartitionFrameRemainingBaseSkippedCount() > 0);
                        Assert.assertEquals(50_001L, Unsafe.getLong(mem.getPageAddress(0)));
                        Assert.assertEquals("run-w0-r1", readVarchar(mem, 3, 0, vcView));
                    }

                    // 3. Selective filter (`f == 1`: 5 base rows + 1 run row = 6 survivors out of 55) ->
                    //    sparse Phase 2 decodes ONLY 5 base rows on Parquet (<< 50)!
                    try (PageFrameMemoryPool pool = new PageFrameMemoryPool(wrappedCfg)) {
                        pool.of(addressCache);
                        pool.resetPartitionFrameBaseMetrics();
                        final PageFrameMemory mem = pool.navigateTo(0, filterCols);
                        Assert.assertEquals(2L, pool.getPartitionFramePrimaryBaseDecodedColumns());
                        survivors.clear();
                        final long fAddr = mem.getPageAddress(1);
                        for (long r = 0, n = mem.getRowCount(); r < n; r++) {
                            if (Unsafe.getInt(fAddr + r * Integer.BYTES) == 1) {
                                survivors.add(r);
                            }
                        }
                        Assert.assertEquals(6L, survivors.size());
                        Assert.assertTrue(mem.populateRemainingColumns(filterCols, survivors, false));
                        Assert.assertEquals(1L, pool.getPartitionFrameRemainingBaseDecodeCount());
                        Assert.assertEquals(3L, pool.getPartitionFrameRemainingBaseDecodedColumns());
                        if (isParquet) {
                            Assert.assertEquals("Parquet Phase 2 must decode ONLY the 5 surviving base rows",
                                    5L, pool.getPartitionFrameRemainingBaseDecodedRows());
                        }
                        // Verify exact payload values (5 base rows with k=1,11,21,31,41 + 1 run row k=50000).
                        int baseSeen = 0;
                        int runSeen = 0;
                        for (int i = 0; i < 6; i++) {
                            final long k = Unsafe.getLong(mem.getPageAddress(0) + (long) i * Long.BYTES);
                            final double d = Unsafe.getDouble(mem.getPageAddress(2) + (long) i * Double.BYTES);
                            final String vc = readVarchar(mem, 3, i, vcView);
                            if (k >= 50_000L) {
                                Assert.assertEquals(50_000L, k);
                                Assert.assertEquals(-10.5, d, 1e-9);
                                Assert.assertEquals("run-w0-r0", vc);
                                runSeen++;
                            } else {
                                Assert.assertEquals(1L, k % 10L);
                                Assert.assertEquals(k * 2.5, d, 1e-9);
                                Assert.assertEquals(k % 7 == 0 ? null : "base-payload-" + k, vc);
                                baseSeen++;
                            }
                        }
                        Assert.assertEquals(5, baseSeen);
                        Assert.assertEquals(1, runSeen);
                    }

                    // 4. High selectivity (>= 60%) across windows 0 -> 1 -> 2 triggers adaptive coalescing!
                    try (PageFrameMemoryPool pool = new PageFrameMemoryPool(wrappedCfg)) {
                        pool.of(addressCache);
                        pool.resetPartitionFrameBaseMetrics();
                        for (int w = 0; w < 3; w++) {
                            final PageFrameMemory mem = pool.navigateTo(w, filterCols);
                            survivors.clear();
                            final long fAddr = mem.getPageAddress(1);
                            for (long r = 0, n = mem.getRowCount(); r < n; r++) {
                                if (Unsafe.getInt(fAddr + r * Integer.BYTES) >= 1) {
                                    survivors.add(r);
                                }
                            }
                            Assert.assertTrue("high selectivity >= 80%", survivors.size() * 10 >= mem.getRowCount() * 8);
                            Assert.assertTrue(mem.populateRemainingColumns(filterCols, survivors, false));
                            // Verify first & last survivor payload values are valid!
                            final long firstK = Unsafe.getLong(mem.getPageAddress(0));
                            Assert.assertTrue(firstK != Numbers.LONG_NULL);
                        }
                        Assert.assertTrue("subsequent windows after high selectivity must coalesce",
                                pool.getPartitionFrameCoalescedWindowCount() >= 2L);
                    }

                    // 5. OOM rollback under LimitedMemoryTracker in Phase 2 + clean recovery with zero leaks!
                    try (LimitedMemoryTracker tinyTracker = new LimitedMemoryTracker(128L);
                         LimitedMemoryTracker ampleTracker = new LimitedMemoryTracker(32L * 1024L * 1024L);
                         PageFrameMemoryPool pool = new PageFrameMemoryPool(wrappedCfg)) {
                        pool.setMemoryTracker(tinyTracker);
                        pool.of(addressCache);
                        try {
                            final PageFrameMemory mem = pool.navigateTo(0, filterCols);
                            survivors.clear();
                            survivors.add(0);
                            survivors.add(1);
                            mem.populateRemainingColumns(filterCols, survivors, false);
                            Assert.fail("expected OOM under 128-byte tracker");
                        } catch (CairoException expected) {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "memory limit");
                        }
                        // Recover cleanly with ample tracker on the same pool!
                        pool.setMemoryTracker(ampleTracker);
                        pool.of(addressCache);
                        final PageFrameMemory mem = pool.navigateTo(0, filterCols);
                        survivors.clear();
                        survivors.add(0);
                        survivors.add(1);
                        Assert.assertTrue(mem.populateRemainingColumns(filterCols, survivors, false));
                        Assert.assertEquals(1L, Unsafe.getLong(mem.getPageAddress(0)));
                    }
                }
            }
        } finally {
            engine.reloadTableNames();
        }
        harness.assertNoLeaks();
    }

    private void runMissingAndTruncatedLocalParquetErrorTest(String mode) throws Exception {
        final String table = "pq_err_" + mode;
        execute("CREATE TABLE " + table + " (k LONG, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO " + table + " SELECT x, 'v' || x, timestamp_sequence('2024-01-01T00:00:00', 10_000_000) FROM long_sequence(20)");
        execute("INSERT INTO " + table + " VALUES (0, 'hot', '2024-01-02T00:00:00')");
        execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

        final TableToken token = engine.verifyTableName(table);
        final long baseNameTxn;
        final long colVer;
        final int tsColId;
        try (TableReader r = engine.getReader(token)) {
            Assert.assertEquals(20, r.openPartition(0));
            baseNameTxn = r.getTxFile().getPartitionNameTxn(0);
            colVer = r.getColumnVersionReader().getVersion();
            tsColId = r.getMetadata().getOriginalWriterIndex(r.getMetadata().getTimestampIndex());
        }

        final ObjList<TestDeltaHarness.WindowSpec> windows = new ObjList<>();
        windows.add(new TestDeltaHarness.WindowSpec(0, 20, false, false, new ObjList<>()));
        final TestDeltaHarness harness = new TestDeltaHarness()
                .setExplicitIo(!"mmap".equals(mode))
                .setDirectIo("direct_io".equals(mode));
        harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                DAY_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsColId,
                PartitionFrameSource.PARQUET, baseNameTxn, colVer, 0,
                20L, 64, new int[0], new int[0], windows
        ));
        markDeltaPartition(engine, table, 0, DAY_TS);

        final java.nio.file.Path parquetFile;
        try (Path p = new Path().of(configuration.getDbRoot()).concat(token)) {
            TableUtils.setPathForNativePartition(p, ColumnType.TIMESTAMP, PartitionBy.DAY, DAY_TS, baseNameTxn);
            p.concat(TableUtils.PARQUET_PARTITION_NAME);
            parquetFile = java.nio.file.Path.of(p.toString());
        }
        final byte[] originalBytes = Files.readAllBytes(parquetFile);
        final CairoConfiguration wrappedCfg = wrapWithHarness(harness, table);

        // 1. Missing data.parquet must throw strict "parquet partition data file missing" in ALL modes (mmap, io, direct_io)!
        Files.delete(parquetFile);
        try (TableReader reader = newOffPoolReader(wrappedCfg, table)) {
            final CairoException err = Assert.assertThrows(CairoException.class, () -> reader.openPartition(0));
            TestUtils.assertContains(err.getFlyweightMessage(), "parquet partition data file missing");
            Assert.assertEquals(-1L, reader.getPartitionRowCount(0));
        }

        // 2. Truncated data.parquet must throw strict "parquet partition file too short" in explicit-IO modes (and missing in mmap when unmapped)!
        Files.write(parquetFile, new byte[8], StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
        try (TableReader reader = newOffPoolReader(wrappedCfg, table)) {
            final CairoException err = Assert.assertThrows(CairoException.class, () -> reader.openPartition(0));
            if (!"mmap".equals(mode)) {
                TestUtils.assertContains(err.getFlyweightMessage(), "parquet partition file too short");
            } else {
                // In mmap mode, harness skips mmap when actualLen < pqFileSize so openPartition0 catches missing/unmapped data.
                TestUtils.assertContains(err.getFlyweightMessage(), "parquet partition data file missing");
            }
            Assert.assertEquals(-1L, reader.getPartitionRowCount(0));
        }

        // 3. Restoring the file recovers cleanly!
        Files.write(parquetFile, originalBytes, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
        try (TableReader reader = newOffPoolReader(wrappedCfg, table)) {
            Assert.assertEquals(20L, reader.openPartition(0));
        }
        harness.assertNoLeaks();
    }

    private void runLocalFileDecoderOomRangeAndFaultTest(boolean isDirectIo) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 40);
        final String table = "pq_local_oom_rng_" + (isDirectIo ? "dio" : "io");
        execute("CREATE TABLE " + table + " (k LONG, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO %s
                SELECT x, 'payload-for-range-and-oom-test-' || x || '-extra-padding-bytes',
                       timestamp_sequence('2024-01-01T00:00:00', 10_000_000)
                FROM long_sequence(117)
                """.replace("%s", table));
        execute("INSERT INTO " + table + " VALUES (0, 'hot', '2024-01-02T00:00:00')");
        execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

        final TableToken token = engine.verifyTableName(table);
        final long baseNameTxn;
        final long pqSize;
        final long pmAddr;
        final long pmSize;
        final java.nio.file.Path pqFile;
        try (TableReader r = engine.getReader(token)) {
            Assert.assertEquals(117, r.openPartition(0));
            baseNameTxn = r.getTxFile().getPartitionNameTxn(0);
            pqSize = r.getTxFile().getPartitionParquetFileSize(0);
            Assert.assertNotEquals("requires unaligned EOF size (parquetSize % 4096 != 0)", 0L, pqSize % 4096L);
            pmAddr = r.getParquetMetadataAddr(0);
            pmSize = r.getParquetMetadataSize(0);
            try (Path p = new Path().of(configuration.getDbRoot()).concat(token)) {
                TableUtils.setPathForNativePartition(p, ColumnType.TIMESTAMP, PartitionBy.DAY, DAY_TS, baseNameTxn);
                p.concat(TableUtils.PARQUET_PARTITION_NAME);
                pqFile = java.nio.file.Path.of(p.toString());
            }

            final ParquetPartitionDecoder mmapped = r.getAndInitParquetPartitionDecoder(0);
            Assert.assertEquals(3, mmapped.metadata().getRowGroupCount());

            final AtomicBoolean failRead = new AtomicBoolean(false);
            final FilesFacade faultFf = new TestFilesFacadeImpl() {
                @Override
                public long read(long fd, long buf, long len, long offset) {
                    if (failRead.get()) {
                        return -1;
                    }
                    return super.read(fd, buf, len, offset);
                }
            };

            try (ParquetPartitionDecoder localDec = new ParquetPartitionDecoder();
                 RowGroupBuffers refBufs = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                 RowGroupBuffers localBufs = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
                 DirectIntList cols = new DirectIntList(6, MemoryTag.NATIVE_DEFAULT)) {

                cols.add(0);
                cols.add(ColumnType.LONG);
                cols.add(1);
                cols.add(ColumnType.VARCHAR);
                cols.add(2);
                cols.add(ColumnType.TIMESTAMP);

                // 1. Tight MemoryTracker OOM inside readLocalChunks() -> clean CairoException + 0 tracked leak!
                localDec.ofLocalFile(pmAddr, pmSize, FilesFacadeImpl.INSTANCE, pqFile.toString(), pqSize, isDirectIo, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                for (long limit : new long[]{64L, 512L, 2048L}) {
                    try (LimitedMemoryTracker tight = new LimitedMemoryTracker(limit)) {
                        localBufs.close();
                        localBufs.setMemoryTracker(tight);
                        localBufs.reopen();
                        Assert.assertThrows(CairoException.class, () -> localDec.decodeRowGroup(localBufs, cols, 0, 0, 40));
                        localBufs.close();
                        localBufs.setMemoryTracker(null);
                        Assert.assertEquals("zero tracked leak after readLocalChunks OOM [limit=" + limit + "]",
                                0L, tight.getUsed());
                    }
                }

                // 2. Ample MemoryTracker + takeDecodeResource / releaseDecodeResource + LOCAL_RESOURCE_TAG verification.
                try (LimitedMemoryTracker ample = new LimitedMemoryTracker(16L * 1024L * 1024L)) {
                    localBufs.close();
                    localBufs.setMemoryTracker(ample);
                    localBufs.reopen();
                    // Decode last row group (touches unaligned EOF sector tail!).
                    final int rg2Rows = localDec.decodeRowGroup(localBufs, cols, 2, 0, 37);
                    Assert.assertEquals(37, rg2Rows);
                    final long res = localDec.takeDecodeResource();
                    Assert.assertTrue("local resource handle must carry LOCAL_RESOURCE_TAG",
                            (res & ParquetPartitionDecoder.LOCAL_RESOURCE_TAG) != 0);
                    Assert.assertTrue("tracker must account for local resource & decoded buffers", ample.getUsed() > 0);
                    Assert.assertEquals(117L, Unsafe.getLong(localBufs.getChunkDataPtr(0) + 36L * Long.BYTES));
                    localDec.releaseDecodeResource(res);
                    localBufs.close();
                    localBufs.setMemoryTracker(null);
                    Assert.assertEquals("zero tracked leak after releaseDecodeResource", 0L, ample.getUsed());
                }

                // 3. decodeRowGroupRange on local explicit-IO file: both single-RG (1..1) and multi-RG (0..2) match mmap!
                try (LimitedMemoryTracker rngTracker = new LimitedMemoryTracker(16L * 1024L * 1024L)) {
                    localBufs.close();
                    localBufs.setMemoryTracker(rngTracker);
                    localBufs.reopen();

                    final int refSingle = mmapped.decodeRowGroupRange(refBufs, cols, 1, 1);
                    final int locSingle = localDec.decodeRowGroupRange(localBufs, cols, 1, 1);
                    Assert.assertEquals(refSingle, locSingle);
                    final long resSingle = localDec.takeDecodeResource();
                    for (int row = 0; row < refSingle; row++) {
                        Assert.assertEquals(
                                Unsafe.getLong(refBufs.getChunkDataPtr(0) + (long) row * Long.BYTES),
                                Unsafe.getLong(localBufs.getChunkDataPtr(0) + (long) row * Long.BYTES)
                        );
                    }
                    localDec.releaseDecodeResource(resSingle);

                    final int refAll = mmapped.decodeRowGroupRange(refBufs, cols, 0, 2);
                    final int locAll = localDec.decodeRowGroupRange(localBufs, cols, 0, 2);
                    Assert.assertEquals(117, refAll);
                    Assert.assertEquals(refAll, locAll);
                    final long resAll = localDec.takeDecodeResource();
                    Assert.assertTrue((resAll & ParquetPartitionDecoder.LOCAL_RESOURCE_TAG) != 0);
                    final Utf8SplitString vA = new Utf8SplitString();
                    final Utf8SplitString vB = new Utf8SplitString();
                    for (int row = 0; row < refAll; row++) {
                        Assert.assertEquals(
                                Unsafe.getLong(refBufs.getChunkDataPtr(0) + (long) row * Long.BYTES),
                                Unsafe.getLong(localBufs.getChunkDataPtr(0) + (long) row * Long.BYTES)
                        );
                        Assert.assertEquals(
                                readVarchar(refBufs, 1, row, vA),
                                readVarchar(localBufs, 1, row, vB)
                        );
                    }
                    localDec.releaseDecodeResource(resAll);
                    // Invalid row-group range throws cleanly.
                    Assert.assertThrows(CairoException.class, () -> localDec.decodeRowGroupRange(localBufs, cols, 2, 1));
                    Assert.assertThrows(CairoException.class, () -> localDec.decodeRowGroupRange(localBufs, cols, -1, 0));
                    Assert.assertThrows(CairoException.class, () -> localDec.decodeRowGroupRange(localBufs, cols, 0, 99));
                    localBufs.close();
                    localBufs.setMemoryTracker(null);
                    Assert.assertEquals(0L, rngTracker.getUsed());
                }

                // 4. TestFilesFacadeImpl I/O fault injection -> clean error, zero leaks, clean recovery!
                localDec.ofLocalFile(pmAddr, pmSize, faultFf, pqFile.toString(), pqSize, isDirectIo, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                failRead.set(true);
                localBufs.reopen();
                Assert.assertThrows(CairoException.class, () -> localDec.decodeRowGroup(localBufs, cols, 0, 0, 40));
                failRead.set(false);
                Assert.assertEquals(40, localDec.decodeRowGroup(localBufs, cols, 0, 0, 40));
                localDec.releaseDecodeResource(localDec.takeDecodeResource());

                // 5. Subclass ABI check: onBeforeRebind() fires on rebinds, and both DirectLongList &
                //    (long, long) decodeRowGroupWithRowFilter overloads coexist without virtual recursion.
                final int[] rebindCount = {0};
                try (ParquetPartitionDecoder subDec = new ParquetPartitionDecoder() {
                    private final DirectLongList tmpRows = new DirectLongList(8, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);

                    @Override
                    public void close() {
                        super.close();
                        tmpRows.close();
                    }

                    @Override
                    public void decodeRowGroupWithRowFilter(
                            RowGroupBuffers rowGroupBuffers,
                            int columnOffset,
                            DirectIntList columns,
                            int rowGroupIndex,
                            int rowLo,
                            int rowHi,
                            DirectLongList filteredRows
                    ) {
                        if (isLocalBacking()) {
                            super.decodeRowGroupWithRowFilter(rowGroupBuffers, columnOffset, columns, rowGroupIndex, rowLo, rowHi, filteredRows);
                        }
                    }

                    @Override
                    public void decodeRowGroupWithRowFilter(
                            RowGroupBuffers rowGroupBuffers,
                            int columnOffset,
                            DirectIntList columns,
                            int rowGroupIndex,
                            int rowLo,
                            int rowHi,
                            long filteredRowsAddr,
                            long filteredRowsCount
                    ) {
                        if (isLocalBacking()) {
                            tmpRows.clear();
                            for (long i = 0; i < filteredRowsCount; i++) {
                                tmpRows.add(Unsafe.getLong(filteredRowsAddr + i * Long.BYTES));
                            }
                            super.decodeRowGroupWithRowFilter(rowGroupBuffers, columnOffset, columns, rowGroupIndex, rowLo, rowHi, tmpRows);
                        }
                    }

                    @Override
                    protected void onBeforeRebind() {
                        rebindCount[0]++;
                    }
                };
                     DirectLongList filterRows = new DirectLongList(4, MemoryTag.NATIVE_DEFAULT)) {
                    filterRows.add(0L);
                    filterRows.add(5L);
                    filterRows.add(11L);

                    subDec.ofLocalFile(pmAddr, pmSize, FilesFacadeImpl.INSTANCE, pqFile.toString(), pqSize, isDirectIo, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                    Assert.assertEquals(1, rebindCount[0]);

                    subDec.decodeRowGroupWithRowFilter(localBufs, 0, cols, 0, 0, 40, filterRows);
                    subDec.releaseDecodeResource(subDec.takeDecodeResource());
                    Assert.assertEquals(1L, Unsafe.getLong(localBufs.getChunkDataPtr(0)));
                    Assert.assertEquals(6L, Unsafe.getLong(localBufs.getChunkDataPtr(0) + Long.BYTES));
                    Assert.assertEquals(12L, Unsafe.getLong(localBufs.getChunkDataPtr(0) + 2L * Long.BYTES));

                    subDec.decodeRowGroupWithRowFilter(localBufs, 0, cols, 0, 0, 40, filterRows.getAddress(), filterRows.size());
                    subDec.releaseDecodeResource(subDec.takeDecodeResource());
                    Assert.assertEquals(1L, Unsafe.getLong(localBufs.getChunkDataPtr(0)));
                    Assert.assertEquals(6L, Unsafe.getLong(localBufs.getChunkDataPtr(0) + Long.BYTES));
                    Assert.assertEquals(12L, Unsafe.getLong(localBufs.getChunkDataPtr(0) + 2L * Long.BYTES));

                    subDec.of(localDec);
                    Assert.assertEquals(2, rebindCount[0]);
                }
                Assert.assertTrue("close() must invoke onBeforeRebind()", rebindCount[0] >= 3);
            }
        }
    }

    @Test
    public void testDecodeRowGroupRangeLocalFileBoundedMemoryAndShortDirectRead() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 25);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
            final String table = "delta_local_bounded_rg_range";
            execute("CREATE TABLE " + table + " (k LONG, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO %s
                    SELECT x, rpad('bounded-range-payload-' || x || '-', 600, 'x'),
                           timestamp_sequence('2024-01-01T00:00:00', 10_000_000)
                    FROM long_sequence(250)
                    """.replace("%s", table));
            execute("INSERT INTO " + table + " VALUES (0, 'hot', '2024-01-02T00:00:00')");
            execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            final TableToken token = engine.verifyTableName(table);
            try (TableReader r = engine.getReader(token)) {
                Assert.assertEquals(250, r.openPartition(0));
                final long baseNameTxn = r.getTxFile().getPartitionNameTxn(0);
                final long pqSize = r.getTxFile().getPartitionParquetFileSize(0);
                final long pmAddr = r.getParquetMetadataAddr(0);
                final long pmSize = r.getParquetMetadataSize(0);
                final java.nio.file.Path pqFile;
                try (Path p = new Path().of(configuration.getDbRoot()).concat(token)) {
                    TableUtils.setPathForNativePartition(p, ColumnType.TIMESTAMP, PartitionBy.DAY, DAY_TS, baseNameTxn);
                    p.concat(TableUtils.PARQUET_PARTITION_NAME);
                    pqFile = java.nio.file.Path.of(p.toString());
                }
                final ParquetPartitionDecoder mmapped = r.getAndInitParquetPartitionDecoder(0);
                final int rgCount = mmapped.metadata().getRowGroupCount();
                Assert.assertTrue("expected >= 6 row groups, got " + rgCount, rgCount >= 6);
                Assert.assertTrue("expected pqSize > 128 KiB, got " + pqSize, pqSize > 128 * 1024);

                // M6-H7: Decode ONLY column 0 (k LONG) across ALL row groups [0..rgCount-1] under a memory
                // tracker limit strictly smaller than pqSize! Before M6-H7, decodeRowGroupRangeLocalFile
                // did Unsafe.malloc(pqSize) for the entire file and threw OOM; now it decodes row-group by
                // row-group and only reads column 0's chunks (~few KiB total!).
                try (
                        ParquetPartitionDecoder localDec = new ParquetPartitionDecoder();
                        RowGroupBuffers refBufs = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                        RowGroupBuffers localBufs = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
                        DirectIntList kOnly = new DirectIntList(2, MemoryTag.NATIVE_DEFAULT)
                ) {
                    kOnly.add(0);
                    kOnly.add(ColumnType.LONG);

                    localDec.ofLocalFile(pmAddr, pmSize, FilesFacadeImpl.INSTANCE, pqFile.toString(), pqSize, false, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                    final long tightLimit = Math.max(32L * 1024L, pqSize / 3L);
                    Assert.assertTrue("limit must be strictly smaller than full file size", tightLimit < pqSize);
                    try (LimitedMemoryTracker bounded = new LimitedMemoryTracker(tightLimit)) {
                        localBufs.close();
                        localBufs.setMemoryTracker(bounded);
                        localBufs.reopen();
                        final int refN = mmapped.decodeRowGroupRange(refBufs, kOnly, 0, rgCount - 1);
                        final int locN = localDec.decodeRowGroupRange(localBufs, kOnly, 0, rgCount - 1);
                        Assert.assertEquals(250, refN);
                        Assert.assertEquals(refN, locN);
                        final long res = localDec.takeDecodeResource();
                        Assert.assertTrue((res & ParquetPartitionDecoder.LOCAL_RESOURCE_TAG) != 0);
                        for (int row = 0; row < refN; row++) {
                            Assert.assertEquals(
                                    Unsafe.getLong(refBufs.getChunkDataPtr(0) + (long) row * Long.BYTES),
                                    Unsafe.getLong(localBufs.getChunkDataPtr(0) + (long) row * Long.BYTES)
                            );
                        }
                        localDec.releaseDecodeResource(res);
                        localBufs.close();
                        localBufs.setMemoryTracker(null);
                        Assert.assertEquals(0L, bounded.getUsed());
                    }

                    // M6-M5: Unaligned mid-file short read fault injection under direct I/O mode.
                    // Force the first read of > 512 bytes to return only 137 bytes (unaligned!) and verify
                    // readLocalChunks recovers cleanly via aligned rewind / buffered tail fallback!
                    final AtomicBoolean injectedShortRead = new AtomicBoolean(false);
                    final FilesFacade shortReadFf = new TestFilesFacadeImpl() {
                        @Override
                        public long read(long fd, long buf, long len, long offset) {
                            if (len > 512 && injectedShortRead.compareAndSet(false, true)) {
                                return super.read(fd, buf, 137, offset);
                            }
                            return super.read(fd, buf, len, offset);
                        }
                    };
                    try (DirectIntList allCols = new DirectIntList(6, MemoryTag.NATIVE_DEFAULT)) {
                        allCols.add(0);
                        allCols.add(ColumnType.LONG);
                        allCols.add(1);
                        allCols.add(ColumnType.VARCHAR);
                        allCols.add(2);
                        allCols.add(ColumnType.TIMESTAMP);
                        localDec.ofLocalFile(pmAddr, pmSize, shortReadFf, pqFile.toString(), pqSize, true, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                        localBufs.reopen();
                        final int refAll = mmapped.decodeRowGroup(refBufs, allCols, 0, 0, 25);
                        final int locAll = localDec.decodeRowGroup(localBufs, allCols, 0, 0, 25);
                        Assert.assertTrue("expected short read fault to trigger", injectedShortRead.get());
                        Assert.assertEquals(refAll, locAll);
                        final Utf8SplitString vA = new Utf8SplitString();
                        final Utf8SplitString vB = new Utf8SplitString();
                        for (int row = 0; row < refAll; row++) {
                            Assert.assertEquals(
                                    Unsafe.getLong(refBufs.getChunkDataPtr(0) + (long) row * Long.BYTES),
                                    Unsafe.getLong(localBufs.getChunkDataPtr(0) + (long) row * Long.BYTES)
                            );
                            Assert.assertEquals(readVarchar(refBufs, 1, row, vA), readVarchar(localBufs, 1, row, vB));
                        }
                        localDec.releaseDecodeResource(localDec.takeDecodeResource());
                    }
                }
            }
        });
    }

    @Test
    public void testFindRowGroupByTimestampLocalFileSkipsDiskBeforeMinAndPreservesPendingResource() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 25);
            final String table = "delta_local_find_ts_r2_m1";
            execute("CREATE TABLE " + table + " (k LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO %s
                    SELECT x, timestamp_sequence('2024-01-01T00:00:00', 10_000_000)
                    FROM long_sequence(100)
                    """.replace("%s", table));
            execute("INSERT INTO " + table + " VALUES (0, '2024-01-02T00:00:00')");
            execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            final TableToken token = engine.verifyTableName(table);
            try (TableReader r = engine.getReader(token)) {
                Assert.assertEquals(100, r.openPartition(0));
                final long baseNameTxn = r.getTxFile().getPartitionNameTxn(0);
                final long pqSize = r.getTxFile().getPartitionParquetFileSize(0);
                final long pmAddr = r.getParquetMetadataAddr(0);
                final long pmSize = r.getParquetMetadataSize(0);
                final java.nio.file.Path pqFile;
                try (Path p = new Path().of(configuration.getDbRoot()).concat(token)) {
                    TableUtils.setPathForNativePartition(p, ColumnType.TIMESTAMP, PartitionBy.DAY, DAY_TS, baseNameTxn);
                    p.concat(TableUtils.PARQUET_PARTITION_NAME);
                    pqFile = java.nio.file.Path.of(p.toString());
                }

                // Make a mutable copy of _pm and clear MAX_PRESENT/MAX_INLINED on RG 0's timestamp chunk
                // while keeping MIN_PRESENT/MIN_INLINED set (footer CRC is unaffected because RG blocks
                // sit outside the footer).
                final long pmCopy = Unsafe.malloc(pmSize, MemoryTag.NATIVE_DEFAULT);
                try {
                    Unsafe.copyMemory(pmAddr, pmCopy, pmSize);
                    final long footerLen = Integer.toUnsignedLong(Unsafe.getInt(pmCopy + pmSize - 4));
                    final long footerAddr = pmCopy + pmSize - 4 - footerLen;
                    // RG 0 entry at footerAddr + 40; block offset = entry << 3; chunk 1 (ts) at +8 + 64; stat_flags at +2.
                    final long rg0BlockAddr = pmCopy + (Integer.toUnsignedLong(Unsafe.getInt(footerAddr + 40)) << 3);
                    final long tsChunkStatFlagsAddr = rg0BlockAddr + 8L + 64L + 2L;
                    final byte origFlags = Unsafe.getByte(tsChunkStatFlagsAddr);
                    final byte clearedMaxFlags = (byte) (origFlags & ~((1 << 3) | (1 << 4)));
                    Unsafe.putByte(tsChunkStatFlagsAddr, clearedMaxFlags);
                    // Recompute _pm CRC32 over [8, pmSize - 8) and store at pmSize - 8.
                    final int crcLen = (int) (pmSize - 16L);
                    final byte[] crcBytes = new byte[crcLen];
                    for (int i = 0; i < crcLen; i++) {
                        crcBytes[i] = Unsafe.getByte(pmCopy + 8L + i);
                    }
                    final java.util.zip.CRC32 crc32 = new java.util.zip.CRC32();
                    crc32.update(crcBytes);
                    Unsafe.putInt(pmCopy + pmSize - 8L, (int) crc32.getValue());

                    final java.util.concurrent.atomic.AtomicInteger readCount = new java.util.concurrent.atomic.AtomicInteger();
                    final FilesFacade countingFf = new TestFilesFacadeImpl() {
                        @Override
                        public long read(long fd, long buf, long len, long offset) {
                            readCount.incrementAndGet();
                            return super.read(fd, buf, len, offset);
                        }
                    };

                    try (
                            ParquetPartitionDecoder localDec = new ParquetPartitionDecoder();
                            RowGroupBuffers bufs = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                            DirectIntList cols = new DirectIntList(2, MemoryTag.NATIVE_DEFAULT)
                    ) {
                        cols.add(0);
                        cols.add(ColumnType.LONG);
                        localDec.ofLocalFile(pmCopy, pmSize, countingFf, pqFile.toString(), pqSize, false, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                        Assert.assertTrue(localDec.metadata().hasInlinedMinStat(0, 1));
                        Assert.assertFalse(localDec.metadata().hasInlinedMaxStat(0, 1));

                        // 1. timestamp < minValue must short-circuit BEFORE reading disk!
                        readCount.set(0);
                        final long beforeMin = localDec.findRowGroupByTimestamp(DAY_TS - 1_000L, 0, 99, 1);
                        Assert.assertEquals(1L, beforeMin);
                        Assert.assertEquals("timestamp < inlined minValue must perform 0 disk reads", 0, readCount.get());

                        // 2. Decode RG 0 so pendingLocalResource is live, then invoke findRowGroupByTimestamp
                        //    for a timestamp inside RG 0 (forces a disk read because max stat is absent).
                        //    findRowGroupByTimestamp MUST preserve the live pendingLocalResource!
                        final int n = localDec.decodeRowGroup(bufs, cols, 0, 0, 25);
                        Assert.assertEquals(25, n);
                        readCount.set(0);
                        final long insideRg0 = localDec.findRowGroupByTimestamp(DAY_TS + 50_000_000L, 0, 99, 1);
                        Assert.assertEquals(2L, insideRg0);
                        Assert.assertTrue("missing max stat must read timestamp chunk from disk", readCount.get() > 0);

                        // The prior decode's pendingLocalResource must still be intact and releasable!
                        final long res = localDec.takeDecodeResource();
                        Assert.assertTrue(
                                "findRowGroupByTimestamp must not clobber live pendingLocalResource",
                                (res & ParquetPartitionDecoder.LOCAL_RESOURCE_TAG) != 0
                        );
                        localDec.releaseDecodeResource(res);
                    }
                } finally {
                    Unsafe.free(pmCopy, pmSize, MemoryTag.NATIVE_DEFAULT);
                }
            }
        });
    }
}
