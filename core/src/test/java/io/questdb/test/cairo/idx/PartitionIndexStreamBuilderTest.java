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

package io.questdb.test.cairo.idx;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.ColumnVersionWriter;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.StringTypeDriver;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.idx.BitmapIndexFwdReader;
import io.questdb.cairo.idx.CoveringRowCursor;
import io.questdb.cairo.idx.IndexFactory;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.idx.PartitionIndexStreamBuilder;
import io.questdb.cairo.idx.PostingIndexFwdReader;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.idx.PostingIndexWriter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.cutlass.text.CopyImportRequestJob;
import io.questdb.cutlass.text.CopySimdCsvImporter;
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimals;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.cairo.TableUtils.COLUMN_NAME_TXN_NONE;

/**
 * Exhaustive tests for:
 * <ul>
 *   <li>{@link PostingIndexWriter#enableCoverStreaming()} / {@code PostingSidecarSource} with
 *       non-default {@code columnNameTxn}s (Bug 1 fix)</li>
 *   <li>{@link PartitionIndexStreamBuilder} and {@link PartitionIndexStreamBuilder.Factory}
 *       across all 4 index types, covering {@code INCLUDE (...)}, single-shot dense and
 *       multi-batch streaming modes, {@code buildNativePartitionFromDisk}, concurrent per-column
 *       parallel builds, and fault injection</li>
 *   <li>{@link TableUtils#fsyncStagedParquetPartitionDir} across commit modes and ordering</li>
 *   <li>{@link CopySimdCsvImporter} serial non-partitioned indexed table import (Milestone 2)</li>
 * </ul>
 */
public class PartitionIndexStreamBuilderTest extends AbstractCairoTest {
    private static final byte[] ALL_INDEX_TYPES = {
            IndexType.BITMAP,
            IndexType.POSTING,
            IndexType.POSTING_DELTA,
            IndexType.POSTING_EF
    };

    private static final byte[] POSTING_INDEX_TYPES = {
            IndexType.POSTING,
            IndexType.POSTING_DELTA,
            IndexType.POSTING_EF
    };

    @After
    public void resetTestFlags() {
        CopySimdCsvImporter.setEnabledForTesting(true);
    }

    @Test
    public void testBuildNativePartitionFromDisk() throws Exception {
        assertMemoryLeak(() -> {
            final int rows = 512;
            final int arrType = ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);

            final GenericRecordMetadata meta = new GenericRecordMetadata();
            // col 0: designated timestamp
            meta.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP, IndexType.NONE, 0, false, null, 0, false));
            // col 1: BITMAP indexed symbol
            meta.add(new TableColumnMetadata("sym_bmp", ColumnType.SYMBOL, IndexType.BITMAP, 64, true, null, 1, false));
            // col 2: POSTING_EF covering symbol (includes ts, val_long, vc_normal, vc_inline, str_col, bin_col, arr_col, tombstoned -1)
            final TableColumnMetadata postMeta = new TableColumnMetadata("sym_post", ColumnType.SYMBOL, IndexType.POSTING_EF, 256, true, null, 2, false);
            final IntList covers = new IntList();
            covers.add(0);  // ts (designated timestamp)
            covers.add(3);  // val_long
            covers.add(-1); // tombstoned slot
            covers.add(4);  // vc_normal
            covers.add(5);  // vc_inline (0-byte .d file, non-empty .i file)
            covers.add(6);  // str_col
            covers.add(7);  // bin_col
            covers.add(8);  // arr_col
            postMeta.setCoveringColumnIndices(covers);
            meta.add(postMeta);
            // col 3..8: covered payload columns
            meta.add(new TableColumnMetadata("val_long", ColumnType.LONG, IndexType.NONE, 0, false, null, 3, false));
            meta.add(new TableColumnMetadata("vc_normal", ColumnType.VARCHAR, IndexType.NONE, 0, false, null, 4, false));
            meta.add(new TableColumnMetadata("vc_inline", ColumnType.VARCHAR, IndexType.NONE, 0, false, null, 5, false));
            meta.add(new TableColumnMetadata("str_col", ColumnType.STRING, IndexType.NONE, 0, false, null, 6, false));
            meta.add(new TableColumnMetadata("bin_col", ColumnType.BINARY, IndexType.NONE, 0, false, null, 7, false));
            meta.add(new TableColumnMetadata("arr_col", arrType, IndexType.NONE, 0, false, null, 8, false));
            // col 9: unindexed non-covered column (should never be required on disk)
            meta.add(new TableColumnMetadata("unused_col", ColumnType.DOUBLE, IndexType.NONE, 0, false, null, 9, false));
            meta.setTimestampIndex(0);

            // Mix of COLUMN_NAME_TXN_NONE and non-default columnNameTxns
            final long[] colNameTxns = {
                    COLUMN_NAME_TXN_NONE,
                    3L,
                    5L,
                    7L,
                    9L,
                    COLUMN_NAME_TXN_NONE,
                    11L,
                    13L,
                    15L,
                    COLUMN_NAME_TXN_NONE
            };

            final File partDirFile = temp.newFolder("native_disk_" + System.nanoTime());
            final File emptyDirFile = temp.newFolder("native_disk_empty_" + System.nanoTime());
            final FilesFacade ff = configuration.getFilesFacade();

            try (
                    Path dir = new Path().of(partDirFile.getAbsolutePath());
                    MemoryCARW tsMem = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARW symBmpMem = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARW symPostMem = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARW longMem = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARW vcData = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARW vcAux = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARW vcInlineData = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARW vcInlineAux = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARW strData = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARW strAux = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARW binData = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARW binAux = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARW arrData = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARW arrAux = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    DirectArray arr = new DirectArray()
            ) {
                arr.setType(arrType);
                strAux.putLong(0L);
                binAux.putLong(0L);

                for (int r = 0; r < rows; r++) {
                    tsMem.putLong(1_700_000_000_000_000L + (long) r * 1_000L);
                    symBmpMem.putInt(r % 13 == 0 ? SymbolTable.VALUE_IS_NULL : (r % 9));
                    symPostMem.putInt(r % 17 == 0 ? SymbolTable.VALUE_IS_NULL : (r % 11));
                    longMem.putLong(r % 7 == 0 ? Numbers.LONG_NULL : (r * 100L - 5000L));

                    if (r % 5 == 0) {
                        VarcharTypeDriver.appendValue(vcAux, vcData, null);
                    } else if (r % 5 == 1) {
                        VarcharTypeDriver.appendValue(vcAux, vcData, Utf8String.EMPTY);
                    } else if (r % 5 == 2) {
                        VarcharTypeDriver.appendValue(vcAux, vcData, new Utf8String("s" + r));
                    } else {
                        VarcharTypeDriver.appendValue(vcAux, vcData, new Utf8String("long_utf8_payload_row_" + r));
                    }

                    // Short inlined-only VARCHAR (<= 9 bytes -> vcInlineData stays 0 bytes!)
                    if (r % 4 == 0) {
                        VarcharTypeDriver.appendValue(vcInlineAux, vcInlineData, null);
                    } else {
                        VarcharTypeDriver.appendValue(vcInlineAux, vcInlineData, new Utf8String("a" + (r % 99)));
                    }

                    if (r % 6 == 0) {
                        StringTypeDriver.appendValue(strAux, strData, null);
                    } else if (r % 6 == 1) {
                        StringTypeDriver.appendValue(strAux, strData, "");
                    } else {
                        StringTypeDriver.appendValue(strAux, strData, "str_" + r);
                    }

                    if (r % 8 == 0) {
                        binData.putLong(-1L);
                        binAux.putLong(binData.getAppendOffset());
                    } else if (r % 8 == 1) {
                        binData.putLong(0L);
                        binAux.putLong(binData.getAppendOffset());
                    } else {
                        binData.putLong(Long.BYTES);
                        binData.putLong(r * 31L);
                        binAux.putLong(binData.getAppendOffset());
                    }

                    if (r % 9 == 0) {
                        arr.ofNull();
                        ArrayTypeDriver.appendValue(arrAux, arrData, arr);
                    } else {
                        arr.clear();
                        arr.setType(arrType);
                        arr.setDimLen(0, 2);
                        arr.applyShape();
                        arr.putDouble(0, r * 1.5);
                        arr.putDouble(1, -r * 0.25);
                        ArrayTypeDriver.appendValue(arrAux, arrData, arr);
                    }
                }
                Assert.assertEquals(0L, vcInlineData.getAppendOffset());

                final int dirLen = dir.size();
                writeFileFromMem(ff, TableUtils.dFile(dir.trimTo(dirLen), "ts", colNameTxns[0]), tsMem);
                writeFileFromMem(ff, TableUtils.dFile(dir.trimTo(dirLen), "sym_bmp", colNameTxns[1]), symBmpMem);
                writeFileFromMem(ff, TableUtils.dFile(dir.trimTo(dirLen), "sym_post", colNameTxns[2]), symPostMem);
                writeFileFromMem(ff, TableUtils.dFile(dir.trimTo(dirLen), "val_long", colNameTxns[3]), longMem);
                writeFileFromMem(ff, TableUtils.dFile(dir.trimTo(dirLen), "vc_normal", colNameTxns[4]), vcData);
                writeFileFromMem(ff, TableUtils.iFile(dir.trimTo(dirLen), "vc_normal", colNameTxns[4]), vcAux);
                writeFileFromMem(ff, TableUtils.dFile(dir.trimTo(dirLen), "vc_inline", colNameTxns[5]), vcInlineData);
                writeFileFromMem(ff, TableUtils.iFile(dir.trimTo(dirLen), "vc_inline", colNameTxns[5]), vcInlineAux);
                writeFileFromMem(ff, TableUtils.dFile(dir.trimTo(dirLen), "str_col", colNameTxns[6]), strData);
                writeFileFromMem(ff, TableUtils.iFile(dir.trimTo(dirLen), "str_col", colNameTxns[6]), strAux);
                writeFileFromMem(ff, TableUtils.dFile(dir.trimTo(dirLen), "bin_col", colNameTxns[7]), binData);
                writeFileFromMem(ff, TableUtils.iFile(dir.trimTo(dirLen), "bin_col", colNameTxns[7]), binAux);
                writeFileFromMem(ff, TableUtils.dFile(dir.trimTo(dirLen), "arr_col", colNameTxns[8]), arrData);
                writeFileFromMem(ff, TableUtils.iFile(dir.trimTo(dirLen), "arr_col", colNameTxns[8]), arrAux);
                dir.trimTo(dirLen);

                final PartitionIndexStreamBuilder.Factory factory = PartitionIndexStreamBuilder.Factory.create(
                        configuration,
                        meta,
                        colNameTxns,
                        25L,
                        CommitMode.NOSYNC,
                        true
                );
                Assert.assertTrue(factory.isDesignatedTimestampCovered());
                Assert.assertTrue(factory.hasCoveringIndex());
                Assert.assertFalse(factory.isColumnReferenced(9));

                // Build via LPSZ overload on populated partition and 0-row empty partition
                factory.buildNativePartitionFromDisk(dir.$(), rows);
                try (Path emptyDir = new Path().of(emptyDirFile.getAbsolutePath())) {
                    factory.buildNativePartitionFromDisk(emptyDir.$(), 0L);
                }

                // Verify BITMAP index
                try (BitmapIndexFwdReader bmpReader = new BitmapIndexFwdReader(
                        configuration, dir.trimTo(dirLen), "sym_bmp", colNameTxns[1], 0L, 0L
                )) {
                    for (int k = 0; k <= 9; k++) {
                        final RowCursor cursor = bmpReader.getCursor(k, 0, Long.MAX_VALUE);
                        for (int r = 0; r < rows; r++) {
                            final int expectedKey = TableUtils.toIndexKey(r % 13 == 0 ? SymbolTable.VALUE_IS_NULL : (r % 9));
                            if (expectedKey == k) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(r, cursor.next());
                            }
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }

                // Verify POSTING_EF covering index + pruned versions (1 .pv and 7 live .pc files)
                assertSealedFileCounts(ff, dir.trimTo(dirLen), "sym_post", colNameTxns[2], 1, 7);

                try (
                        ColumnVersionReader cvr = createColumnVersionReader(partDirFile, colNameTxns);
                        PostingIndexFwdReader postReader = new PostingIndexFwdReader(
                                configuration, dir.trimTo(dirLen), "sym_post", colNameTxns[2], 0L, 0L, meta, cvr, 0L, 25L
                        )
                ) {
                    final int[] reqCovers = {0, 1, 2, 3, 4, 5, 6, 7};
                    for (int k = 0; k <= 11; k++) {
                        try (CoveringRowCursor cursor = (CoveringRowCursor) postReader.getCursor(k, 0, Long.MAX_VALUE, reqCovers)) {
                            for (int r = 0; r < rows; r++) {
                                final int expectedKey = TableUtils.toIndexKey(r % 17 == 0 ? SymbolTable.VALUE_IS_NULL : (r % 11));
                                if (expectedKey != k) {
                                    continue;
                                }
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(r, cursor.next());
                                Assert.assertTrue(cursor.isCoveredAvailable(0));
                                Assert.assertFalse(cursor.isCoveredAvailable(2)); // tombstoned
                                Assert.assertEquals(1_700_000_000_000_000L + (long) r * 1_000L, cursor.getCoveredLong(0));
                                Assert.assertEquals(r % 7 == 0 ? Numbers.LONG_NULL : (r * 100L - 5000L), cursor.getCoveredLong(1));

                                final Utf8Sequence vc = cursor.getCoveredVarcharA(3);
                                if (r % 5 == 0) {
                                    Assert.assertNull(vc);
                                } else if (r % 5 == 1) {
                                    Assert.assertNotNull(vc);
                                    Assert.assertEquals(0, vc.size());
                                } else if (r % 5 == 2) {
                                    Assert.assertEquals("s" + r, vc.toString());
                                } else {
                                    Assert.assertEquals("long_utf8_payload_row_" + r, vc.toString());
                                }

                                final Utf8Sequence vcIn = cursor.getCoveredVarcharA(4);
                                if (r % 4 == 0) {
                                    Assert.assertNull(vcIn);
                                } else {
                                    Assert.assertEquals("a" + (r % 99), vcIn.toString());
                                }

                                final CharSequence st = cursor.getCoveredStrA(5);
                                if (r % 6 == 0) {
                                    Assert.assertNull(st);
                                } else if (r % 6 == 1) {
                                    Assert.assertEquals("", st.toString());
                                } else {
                                    Assert.assertEquals("str_" + r, st.toString());
                                }

                                final BinarySequence bin = cursor.getCoveredBin(6);
                                if (r % 8 == 0) {
                                    Assert.assertNull(bin);
                                } else if (r % 8 == 1) {
                                    Assert.assertNotNull(bin);
                                    Assert.assertEquals(0L, bin.length());
                                } else {
                                    Assert.assertNotNull(bin);
                                    Assert.assertEquals(Long.BYTES, bin.length());
                                    Assert.assertEquals(r * 31L, readBinaryLong(bin));
                                }

                                final ArrayView av = cursor.getCoveredArray(7, arrType);
                                if (r % 9 == 0) {
                                    Assert.assertTrue(av.isNull());
                                } else {
                                    Assert.assertFalse(av.isNull());
                                    Assert.assertEquals(2, av.getDimLen(0));
                                    Assert.assertEquals(r * 1.5, av.getDouble(0), 0.0);
                                    Assert.assertEquals(-r * 0.25, av.getDouble(1), 0.0);
                                }
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }

                // Verify empty partition index files open cleanly and yield 0 rows
                try (
                        Path emptyDir = new Path().of(emptyDirFile.getAbsolutePath());
                        BitmapIndexFwdReader bmpEmpty = new BitmapIndexFwdReader(
                                configuration, emptyDir, "sym_bmp", colNameTxns[1], 0L, 0L
                        );
                        PostingIndexFwdReader postEmpty = new PostingIndexFwdReader(
                                configuration, emptyDir, "sym_post", colNameTxns[2], 0L, 0L
                        )
                ) {
                    Assert.assertFalse(bmpEmpty.getCursor(0, 0, Long.MAX_VALUE).hasNext());
                    Assert.assertFalse(postEmpty.getCursor(0, 0, Long.MAX_VALUE).hasNext());
                }
            }
        });
    }

    @Test
    public void testCopySimdCsvSerialIndexedTables() throws Exception {
        final File csvDir = temp.newFolder("simd_serial_idx_" + System.nanoTime());
        final StringBuilder validCsvSb = new StringBuilder();
        validCsvSb.append("id,ts,sym_bmp,sym_post,sym_delta,sym_ef,vc,st\n");
        validCsvSb.append("1,2024-01-01T00:00:01.000000Z,alpha,p1,d1,e1,hello,str1\n");
        validCsvSb.append("2,2024-01-01T00:00:02.000000Z,beta,p2,d2,e2,,str2\n");
        validCsvSb.append("3,2024-01-01T00:00:03.000000Z,,p1,,e1,utf8_text,\n");
        validCsvSb.append("4,2024-01-01T00:00:04.000000Z,alpha,,d1,e3,\"quoted, val\",str4\n");
        validCsvSb.append("5,2024-01-01T00:00:05.000000Z,gamma,p2,d2,e1,tail,str5\n");
        // Append selective filler rows so alpha/p1/d1/e1 stay below batch selectivity thresholds
        for (int i = 6; i <= 100; i++) {
            final int sec = i % 60;
            final int min = i / 60;
            validCsvSb.append(i).append(",2024-01-01T00:")
                    .append(min < 10 ? "0" : "").append(min).append(':')
                    .append(sec < 10 ? "0" : "").append(sec).append(".000000Z,")
                    .append("fill_b_").append(i % 20).append(',')
                    .append("fill_p_").append(i % 20).append(',')
                    .append("fill_d_").append(i % 20).append(',')
                    .append("fill_e_").append(i % 20).append(',')
                    .append("vc_").append(i).append(',')
                    .append("st_").append(i).append('\n');
        }
        final String validCsv = validCsvSb.toString();

        final StringBuilder skipRowCsvSb = new StringBuilder();
        skipRowCsvSb.append("id,ts,sym,vc\n");
        skipRowCsvSb.append("10,2024-01-02T00:00:01.000000Z,k1,v1\n");
        skipRowCsvSb.append("11,not_a_timestamp,k2,v2\n");
        skipRowCsvSb.append("12,2024-01-02T00:00:03.000000Z,k1,v3\n");
        skipRowCsvSb.append("13,2024-01-02T00:00:02.000000Z,k3,v_o3\n");
        skipRowCsvSb.append("14,2024-01-02T00:00:04.000000Z,k1,v4\n");
        for (int i = 15; i < 65; i++) {
            skipRowCsvSb.append(i).append(",2024-01-02T00:01:")
                    .append((i - 15) < 10 ? "0" : "").append(i - 15).append(".000000Z,other_")
                    .append(i % 15).append(",ov_").append(i).append('\n');
        }
        final String skipRowCsv = skipRowCsvSb.toString();

        final String skipAllBadCsv = "id,ts,sym,vc\n"
                + "20,2024-01-03T00:00:01.000000Z,k1,ok1\n"
                + "not_an_int,2024-01-03T00:00:02.000000Z,k2,bad\n";

        final StringBuilder noTsCsvSb = new StringBuilder();
        noTsCsvSb.append("id,sym,vc\n");
        noTsCsvSb.append("1,a,x1\n");
        noTsCsvSb.append("2,,x2\n");
        noTsCsvSb.append("3,a,x3\n");
        noTsCsvSb.append("4,b,x4\n");
        for (int i = 5; i <= 50; i++) {
            noTsCsvSb.append(i).append(",nots_").append(i % 15).append(",nx_").append(i).append('\n');
        }
        final String noTsCsv = noTsCsvSb.toString();

        final String omittedSymCsv = "id,ts,vc\n"
                + "1,2024-01-04T00:00:01.000000Z,o1\n"
                + "2,2024-01-04T00:00:02.000000Z,o2\n";

        TestUtils.writeStringToFile(new File(csvDir, "valid.csv"), validCsv);
        TestUtils.writeStringToFile(new File(csvDir, "skip_row.csv"), skipRowCsv);
        TestUtils.writeStringToFile(new File(csvDir, "skip_all_bad.csv"), skipAllBadCsv);
        TestUtils.writeStringToFile(new File(csvDir, "no_ts.csv"), noTsCsv);
        TestUtils.writeStringToFile(new File(csvDir, "omitted_sym.csv"), omittedSymCsv);

        final String oldInputRoot = inputRoot;
        final String oldInputWorkRoot = inputWorkRoot;
        final File workDir = temp.newFolder("simd_serial_work_" + System.nanoTime());
        inputRoot = csvDir.getAbsolutePath();
        inputWorkRoot = workDir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                final String ddl = """
                        CREATE TABLE %s (
                            id INT,
                            ts TIMESTAMP,
                            sym_bmp SYMBOL INDEX,
                            sym_post SYMBOL INDEX TYPE POSTING,
                            sym_delta SYMBOL INDEX TYPE POSTING DELTA INCLUDE (id, ts),
                            sym_ef SYMBOL INDEX TYPE POSTING EF INCLUDE (id, vc, st),
                            vc VARCHAR,
                            st STRING
                        ) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL""";

                execute(ddl.formatted("ser_idx_legacy"));
                execute(ddl.formatted("ser_idx_simd"));

                CopySimdCsvImporter.setEnabledForTesting(false);
                runCopy("COPY ser_idx_legacy FROM 'valid.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");

                CopySimdCsvImporter.setEnabledForTesting(true);
                runCopy("COPY ser_idx_simd FROM 'valid.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");

                // Exact full-table parity between legacy TextLoader and SIMD serial COPY
                assertSqlCursors("SELECT * FROM ser_idx_legacy", "SELECT * FROM ser_idx_simd");

                // Directly verify all 4 on-disk index files (BITMAP, POSTING, POSTING_DELTA, POSTING_EF)
                // on ser_idx_simd have the exact expected rowIds indexed!
                try (TableReader reader = getReader("ser_idx_simd")) {
                    reader.openPartition(0);
                    assertIndexedRowIds(reader, "sym_bmp", "alpha", 0L, 3L);
                    assertIndexedRowIds(reader, "sym_bmp", null, 2L);
                    assertIndexedRowIds(reader, "sym_post", "p1", 0L, 2L);
                    assertIndexedRowIds(reader, "sym_post", null, 3L);
                    assertIndexedRowIds(reader, "sym_delta", "d1", 0L, 3L);
                    assertIndexedRowIds(reader, "sym_delta", null, 2L);
                    assertIndexedRowIds(reader, "sym_ef", "e1", 0L, 2L, 4L);
                }

                // Verify EXPLAIN & query results across both LEGACY and BATCH engines
                assertQuery("SELECT id, sym_bmp FROM ser_idx_simd WHERE sym_bmp = 'alpha'")
                        .noLeakCheck()
                        .withPlanContaining("Index forward scan on: sym_bmp")
                        .withBatchPlanContaining("Index Scan", "keys: sym_bmp = 'alpha'")
                        .returns("""
                                id\tsym_bmp
                                1\talpha
                                4\talpha
                                """);
                assertQuery("SELECT id, sym_post FROM ser_idx_simd WHERE sym_post = 'p1'")
                        .noLeakCheck()
                        .withPlanContaining("Index forward scan on: sym_post")
                        .withBatchPlanContaining("Index Scan")
                        .returns("""
                                id\tsym_post
                                1\tp1
                                3\tp1
                                """);
                assertQuery("SELECT id, ts FROM ser_idx_simd WHERE sym_delta = 'd1'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("CoveringIndex on: sym_delta")
                        .withBatchPlanContaining("Index Scan", "covering index: sym_delta")
                        .returns("""
                                id\tts
                                1\t2024-01-01T00:00:01.000000Z
                                4\t2024-01-01T00:00:04.000000Z
                                """);
                assertQuery("SELECT id, vc, st FROM ser_idx_simd WHERE sym_ef = 'e1'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("CoveringIndex on: sym_ef")
                        .withBatchPlanContaining("Index Scan", "covering index: sym_ef")
                        .returns("""
                                id\tvc\tst
                                1\thello\tstr1
                                3\tutf8_text\t
                                5\ttail\tstr5
                                """);
                assertQuery("SELECT id FROM ser_idx_simd WHERE sym_bmp IS NULL")
                        .noLeakCheck()
                        .returns("""
                                id
                                3
                                """);

                // Non-partitioned table WITHOUT designated timestamp
                execute("""
                        CREATE TABLE ser_nots_idx (
                            id INT,
                            sym SYMBOL INDEX TYPE POSTING EF INCLUDE (id, vc),
                            vc VARCHAR
                        )""");
                runCopy("COPY ser_nots_idx FROM 'no_ts.csv' WITH HEADER true ON ERROR ABORT");
                assertQuery("SELECT id, vc FROM ser_nots_idx WHERE sym = 'a'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("CoveringIndex on: sym")
                        .withBatchPlanContaining("Index Scan", "covering index: sym")
                        .returns("""
                                id\tvc
                                1\tx1
                                3\tx3
                                """);
                assertQuery("SELECT id, vc FROM ser_nots_idx WHERE sym IS NULL")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                id\tvc
                                2\tx2
                                """);

                // Omitted indexed SYMBOL column in CSV -> all rows indexed as NULL
                execute("""
                        CREATE TABLE ser_omit_idx (
                            id INT,
                            ts TIMESTAMP,
                            sym SYMBOL INDEX TYPE POSTING INCLUDE (id, vc),
                            vc VARCHAR
                        ) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL""");
                runCopy("COPY ser_omit_idx FROM 'omitted_sym.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                assertQuery("SELECT id, vc FROM ser_omit_idx WHERE sym IS NULL")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                id\tvc
                                1\to1
                                2\to2
                                """);

                // ON ERROR SKIP_ROW (bad timestamp + out-of-order timestamp fallback)
                execute("""
                        CREATE TABLE ser_skip_row_idx (
                            id INT,
                            ts TIMESTAMP,
                            sym SYMBOL INDEX TYPE POSTING EF INCLUDE (id, vc),
                            vc VARCHAR
                        ) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL""");
                runCopy("COPY ser_skip_row_idx FROM 'skip_row.csv' WITH HEADER true TIMESTAMP 'ts' FORMAT 'yyyy-MM-ddTHH:mm:ss.SSSUUUZ' ON ERROR SKIP_ROW");
                assertQuery("SELECT id, vc FROM ser_skip_row_idx WHERE sym = 'k1'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("CoveringIndex on: sym")
                        .withBatchPlanContaining("Index Scan", "covering index: sym")
                        .returns("""
                                id\tvc
                                10\tv1
                                12\tv3
                                14\tv4
                                """);

                // ON ERROR ABORT (SKIP_ALL) rollback leaves prior committed rows & indexes intact
                execute("""
                        CREATE TABLE ser_abort_idx (
                            id INT,
                            ts TIMESTAMP,
                            sym SYMBOL INDEX TYPE POSTING INCLUDE (id, vc),
                            vc VARCHAR
                        ) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL""");
                execute("INSERT INTO ser_abort_idx VALUES (1, '2024-01-01T00:00:00.000000Z', 'seed', 'initial')");
                runCopy("COPY ser_abort_idx FROM 'skip_all_bad.csv' WITH HEADER true TIMESTAMP 'ts' ON ERROR ABORT");
                assertQuery("SELECT status FROM " + configuration.getSystemTableNamePrefix() + "text_import_log LIMIT -1")
                        .noLeakCheck()
                        .expectSize()
                        .returns("status\nfailed\n");
                assertQuery("SELECT id, vc FROM ser_abort_idx WHERE sym = 'seed'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("CoveringIndex on: sym")
                        .withBatchPlanContaining("Index Scan", "covering index: sym")
                        .returns("""
                                id\tvc
                                1\tinitial
                                """);
                assertQuery("SELECT count() FROM ser_abort_idx").noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");

                // Subsequent valid COPY into the same table succeeds after rollback
                runCopy("COPY ser_abort_idx FROM 'skip_row.csv' WITH HEADER true TIMESTAMP 'ts' FORMAT 'yyyy-MM-ddTHH:mm:ss.SSSUUUZ' ON ERROR SKIP_ROW");
                assertQuery("SELECT id, vc FROM ser_abort_idx WHERE sym = 'k1'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("CoveringIndex on: sym")
                        .withBatchPlanContaining("Index Scan", "covering index: sym")
                        .returns("""
                                id\tvc
                                10\tv1
                                12\tv3
                                14\tv4
                                """);
            });
        } finally {
            inputRoot = oldInputRoot;
            inputWorkRoot = oldInputWorkRoot;
        }
    }

    @Test
    public void testFaultInjectionClosesHandlesWithoutLeaks() throws Exception {
        final AtomicInteger failOnOpenRwCounter = new AtomicInteger(-1);
        final AtomicBoolean failMmap = new AtomicBoolean(false);
        final FilesFacade faultFf = new TestFilesFacadeImpl() {
            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (failMmap.get()) {
                    return MAP_FAILED;
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final int rem = failOnOpenRwCounter.get();
                if (rem == 0) {
                    failOnOpenRwCounter.set(-1);
                    return -1;
                }
                if (rem > 0) {
                    failOnOpenRwCounter.decrementAndGet();
                }
                return super.openRW(name, opts);
            }
        };

        assertMemoryLeak(faultFf, () -> {
            final GenericRecordMetadata meta = new GenericRecordMetadata();
            meta.add(new TableColumnMetadata("sym_bmp", ColumnType.SYMBOL, IndexType.BITMAP, 64, true, null, 0, false));
            final TableColumnMetadata postMeta = new TableColumnMetadata("sym_post", ColumnType.SYMBOL, IndexType.POSTING_EF, 256, true, null, 1, false);
            final IntList covers = new IntList();
            covers.add(2);
            postMeta.setCoveringColumnIndices(covers);
            meta.add(postMeta);
            meta.add(new TableColumnMetadata("val", ColumnType.LONG, IndexType.NONE, 0, false, null, 2, false));

            final PartitionIndexStreamBuilder.Factory factory = PartitionIndexStreamBuilder.Factory.create(
                    configuration,
                    meta,
                    null,
                    10L,
                    CommitMode.NOSYNC,
                    true
            );

            final int rows = 128;
            final long colDescBytes = 3L * PartitionIndexStreamBuilder.COL_DESC_STRIDE_BYTES;
            final long colDescAddr = Unsafe.malloc(colDescBytes, MemoryTag.NATIVE_DEFAULT);
            final long symBuf = Unsafe.malloc((long) rows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long longBuf = Unsafe.malloc((long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try {
                for (int r = 0; r < rows; r++) {
                    Unsafe.putInt(symBuf + ((long) r << 2), r % 7);
                    Unsafe.putLong(longBuf + ((long) r << 3), r * 10L);
                }
                setColDesc(colDescAddr, 0, symBuf, 0, (long) rows * Integer.BYTES, 0, 0);
                setColDesc(colDescAddr, 1, symBuf, 0, (long) rows * Integer.BYTES, 0, 0);
                setColDesc(colDescAddr, 2, longBuf, 0, (long) rows * Long.BYTES, 0, 0);

                // 1. Failure mid-openPartition (after 1st writer opened, 2nd writer fails openRW)
                final File d1 = temp.newFolder("fault_open_" + System.nanoTime());
                try (Path p = new Path().of(d1.getAbsolutePath())) {
                    failOnOpenRwCounter.set(2);
                    try {
                        factory.openPartition(p.$(), false);
                        Assert.fail("expected CairoException on openRW failure");
                    } catch (CairoException expected) {
                        // expected
                    } finally {
                        failOnOpenRwCounter.set(-1);
                    }
                    Assert.assertTrue("staging dir must be removable with no leaked handles", faultFf.rmdir(p));
                }

                // 2. Failure during pushBatch (sidecar openRW fails)
                final File d2 = temp.newFolder("fault_push_" + System.nanoTime());
                try (Path p = new Path().of(d2.getAbsolutePath())) {
                    try (PartitionIndexStreamBuilder builder = factory.openPartition(p.$(), false)) {
                        failOnOpenRwCounter.set(0);
                        try {
                            builder.pushBatch(0, rows, colDescAddr, 3);
                            Assert.fail("expected CairoException on pushBatch openRW failure");
                        } catch (CairoException expected) {
                            // expected
                        } finally {
                            failOnOpenRwCounter.set(-1);
                        }
                    }
                    Assert.assertTrue("staging dir must be removable after pushBatch failure", faultFf.rmdir(p));
                }

                // 3. Failure during finish (seal openRW fails)
                final File d3 = temp.newFolder("fault_finish_" + System.nanoTime());
                try (Path p = new Path().of(d3.getAbsolutePath())) {
                    try (PartitionIndexStreamBuilder builder = factory.openPartition(p.$(), false)) {
                        builder.pushBatch(0, rows, colDescAddr, 3);
                        failOnOpenRwCounter.set(0);
                        try {
                            builder.finish(rows);
                            Assert.fail("expected CairoException on finish openRW failure");
                        } catch (CairoException expected) {
                            // expected
                        } finally {
                            failOnOpenRwCounter.set(-1);
                        }
                    }
                    Assert.assertTrue("staging dir must be removable after finish failure", faultFf.rmdir(p));
                }

                // 4. Failure during buildSingleBatch
                final File d4 = temp.newFolder("fault_single_" + System.nanoTime());
                try (Path p = new Path().of(d4.getAbsolutePath())) {
                    failOnOpenRwCounter.set(3);
                    try {
                        factory.buildSingleBatch(p.$(), rows, colDescAddr, 3);
                        Assert.fail("expected CairoException on buildSingleBatch openRW failure");
                    } catch (CairoException expected) {
                        // expected
                    } finally {
                        failOnOpenRwCounter.set(-1);
                    }
                    Assert.assertTrue("staging dir must be removable after buildSingleBatch failure", faultFf.rmdir(p));
                }

                // 5. Failure during buildNativePartitionFromDisk (mmap failure unmaps prior mappings cleanly)
                final File d5 = temp.newFolder("fault_disk_" + System.nanoTime());
                try (
                        Path p = new Path().of(d5.getAbsolutePath());
                        MemoryCARW sMem = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                        MemoryCARW lMem = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)
                ) {
                    for (int r = 0; r < rows; r++) {
                        sMem.putInt(r % 7);
                        lMem.putLong(r * 10L);
                    }
                    final int plen = p.size();
                    writeFileFromMem(faultFf, TableUtils.dFile(p.trimTo(plen), "sym_bmp", COLUMN_NAME_TXN_NONE), sMem);
                    writeFileFromMem(faultFf, TableUtils.dFile(p.trimTo(plen), "sym_post", COLUMN_NAME_TXN_NONE), sMem);
                    writeFileFromMem(faultFf, TableUtils.dFile(p.trimTo(plen), "val", COLUMN_NAME_TXN_NONE), lMem);
                    failMmap.set(true);
                    try {
                        factory.buildNativePartitionFromDisk(p.trimTo(plen).$(), rows);
                        Assert.fail("expected CairoException on mmap failure");
                    } catch (CairoException expected) {
                        // expected
                    } finally {
                        failMmap.set(false);
                    }
                    Assert.assertTrue(faultFf.rmdir(p.trimTo(plen)));
                }
            } finally {
                Unsafe.free(longBuf, (long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(symBuf, (long) rows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(colDescAddr, colDescBytes, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testFsyncStagedParquetPartitionDirModesAndOrdering() throws Exception {
        final ObjList<String> fsyncedFiles = new ObjList<>();
        final AtomicBoolean failNextFsync = new AtomicBoolean(false);
        final FilesFacade recordingFf = new TestFilesFacadeImpl() {
            private final LongList trackedFds = new LongList();
            private final ObjList<String> trackedNames = new ObjList<>();

            @Override
            public void fsyncAndClose(long fd) {
                String name = null;
                synchronized (this) {
                    for (int i = trackedFds.size() - 1; i >= 0; i--) {
                        if (trackedFds.getQuick(i) == fd) {
                            name = trackedNames.getQuick(i);
                            trackedFds.removeIndex(i);
                            trackedNames.remove(i);
                            break;
                        }
                    }
                }
                if (failNextFsync.getAndSet(false)) {
                    super.close(fd);
                    throw CairoException.critical(5).put("injected fsync failure [file=").put(name).put(']');
                }
                if (name != null) {
                    fsyncedFiles.add(name);
                }
                super.fsyncAndClose(fd);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                final long fd = super.openRONoCache(name);
                if (fd >= 0) {
                    synchronized (this) {
                        trackedFds.add(fd);
                        trackedNames.add(lpszToString(name));
                    }
                }
                return fd;
            }

            @Override
            public long openRWExisting(LPSZ name) {
                final long fd = super.openRWExisting(name);
                if (fd >= 0) {
                    synchronized (this) {
                        trackedFds.add(fd);
                        trackedNames.add(lpszToString(name));
                    }
                }
                return fd;
            }
        };

        assertMemoryLeak(recordingFf, () -> {
            final GenericRecordMetadata meta = new GenericRecordMetadata();
            meta.add(new TableColumnMetadata("sym_bmp", ColumnType.SYMBOL, IndexType.BITMAP, 64, true, null, 0, false));
            final TableColumnMetadata postMeta = new TableColumnMetadata("sym_post", ColumnType.SYMBOL, IndexType.POSTING_EF, 256, true, null, 1, false);
            final IntList covers = new IntList();
            covers.add(2);
            postMeta.setCoveringColumnIndices(covers);
            meta.add(postMeta);
            meta.add(new TableColumnMetadata("val", ColumnType.LONG, IndexType.NONE, 0, false, null, 2, false));

            final long[] colNameTxns = {2L, 4L, 6L};
            final File dirFile = temp.newFolder("fsync_stage_" + System.nanoTime());

            final int rows = 64;
            final long colDescBytes = 3L * PartitionIndexStreamBuilder.COL_DESC_STRIDE_BYTES;
            final long colDescAddr = Unsafe.malloc(colDescBytes, MemoryTag.NATIVE_DEFAULT);
            final long symBuf = Unsafe.malloc((long) rows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long longBuf = Unsafe.malloc((long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try (Path dir = new Path().of(dirFile.getAbsolutePath())) {
                final int dirLen = dir.size();
                for (int r = 0; r < rows; r++) {
                    Unsafe.putInt(symBuf + ((long) r << 2), r % 5);
                    Unsafe.putLong(longBuf + ((long) r << 3), r * 100L);
                }
                setColDesc(colDescAddr, 0, symBuf, 0, (long) rows * Integer.BYTES, 0, 0);
                setColDesc(colDescAddr, 1, symBuf, 0, (long) rows * Integer.BYTES, 0, 0);
                setColDesc(colDescAddr, 2, longBuf, 0, (long) rows * Long.BYTES, 0, 0);

                final PartitionIndexStreamBuilder.Factory factory = PartitionIndexStreamBuilder.Factory.create(
                        configuration,
                        meta,
                        colNameTxns,
                        10L,
                        CommitMode.NOSYNC,
                        true
                );
                factory.buildSingleBatch(dir.$(), rows, colDescAddr, 3);

                // Touch dummy data.parquet and _pm
                Assert.assertTrue(recordingFf.touch(dir.trimTo(dirLen).concat(TableUtils.PARQUET_PARTITION_NAME).$()));
                Assert.assertTrue(recordingFf.touch(dir.trimTo(dirLen).concat(TableUtils.PARQUET_METADATA_FILE_NAME).$()));
                dir.trimTo(dirLen);

                // 1. NOSYNC: zero fsync calls
                fsyncedFiles.clear();
                TableUtils.fsyncStagedParquetPartitionDir(recordingFf, dir, meta, colNameTxns, CommitMode.NOSYNC);
                Assert.assertEquals(0, fsyncedFiles.size());

                // 2. SYNC and ADAPTIVE (power-loss durable): strict value/sidecar -> key -> data.parquet -> _pm -> dir order
                for (int mode : new int[]{CommitMode.SYNC, CommitMode.ADAPTIVE}) {
                    fsyncedFiles.clear();
                    TableUtils.fsyncStagedParquetPartitionDir(recordingFf, dir, meta, colNameTxns, mode, true);

                    final int bmpV = indexOfSuffix(fsyncedFiles, "sym_bmp.v.2");
                    final int bmpK = indexOfSuffix(fsyncedFiles, "sym_bmp.k.2");
                    final int postPv = indexOfContaining(fsyncedFiles, "sym_post.pv.4.");
                    final int postPc = indexOfContaining(fsyncedFiles, "sym_post.pc0.4.6.");
                    final int postPci = indexOfSuffix(fsyncedFiles, "sym_post.pci.4");
                    final int postPk = indexOfSuffix(fsyncedFiles, "sym_post.pk.4");
                    final int dataParquet = indexOfSuffix(fsyncedFiles, TableUtils.PARQUET_PARTITION_NAME);
                    final int pm = indexOfSuffix(fsyncedFiles, TableUtils.PARQUET_METADATA_FILE_NAME);

                    Assert.assertTrue("expected .v fsync in " + fsyncedFiles, bmpV >= 0);
                    Assert.assertTrue("expected .k fsync", bmpK >= 0);
                    Assert.assertTrue(".v must be fsynced before .k", bmpV < bmpK);

                    Assert.assertTrue("expected .pv fsync", postPv >= 0);
                    Assert.assertTrue("expected .pc0 fsync", postPc >= 0);
                    Assert.assertTrue("expected .pci fsync", postPci >= 0);
                    Assert.assertTrue("expected .pk fsync", postPk >= 0);
                    Assert.assertTrue(".pv must be fsynced before .pk", postPv < postPk);
                    Assert.assertTrue(".pc0 must be fsynced before .pk", postPc < postPk);
                    Assert.assertTrue(".pci must be fsynced before .pk", postPci < postPk);

                    Assert.assertTrue("expected data.parquet fsync", dataParquet >= 0);
                    Assert.assertTrue("expected _pm fsync", pm >= 0);
                    Assert.assertTrue("data.parquet must be fsynced before _pm", dataParquet < pm);

                    if (!recordingFf.isRestrictedFileSystem()) {
                        Assert.assertEquals(dirFile.getAbsolutePath(), fsyncedFiles.getLast());
                    }
                }

                // 3. SYNC with syncDataAndMeta = false: indexes + dir only, no data.parquet or _pm
                fsyncedFiles.clear();
                TableUtils.fsyncStagedParquetPartitionDir(recordingFf, dir, meta, colNameTxns, CommitMode.SYNC, false);
                Assert.assertTrue(indexOfSuffix(fsyncedFiles, "sym_bmp.k.2") >= 0);
                Assert.assertTrue(indexOfSuffix(fsyncedFiles, "sym_post.pk.4") >= 0);
                Assert.assertEquals(-1, indexOfSuffix(fsyncedFiles, TableUtils.PARQUET_PARTITION_NAME));
                Assert.assertEquals(-1, indexOfSuffix(fsyncedFiles, TableUtils.PARQUET_METADATA_FILE_NAME));

                // 4. ASYNC: only key files (.k, .pk), _pm, and dir (not .v/.pv/.pc*/data.parquet)
                fsyncedFiles.clear();
                TableUtils.fsyncStagedParquetPartitionDir(recordingFf, dir, meta, colNameTxns, CommitMode.ASYNC, true);
                Assert.assertEquals(-1, indexOfSuffix(fsyncedFiles, "sym_bmp.v.2"));
                Assert.assertTrue(indexOfSuffix(fsyncedFiles, "sym_bmp.k.2") >= 0);
                Assert.assertEquals(-1, indexOfContaining(fsyncedFiles, "sym_post.pv.4."));
                Assert.assertEquals(-1, indexOfContaining(fsyncedFiles, "sym_post.pc0.4.6."));
                Assert.assertTrue(indexOfSuffix(fsyncedFiles, "sym_post.pk.4") >= 0);
                Assert.assertEquals(-1, indexOfSuffix(fsyncedFiles, TableUtils.PARQUET_PARTITION_NAME));
                Assert.assertTrue(indexOfSuffix(fsyncedFiles, TableUtils.PARQUET_METADATA_FILE_NAME) >= 0);

                // 5. Fault injection on fsyncAndClose propagates (fail-stop)
                failNextFsync.set(true);
                try {
                    TableUtils.fsyncStagedParquetPartitionDir(recordingFf, dir, meta, colNameTxns, CommitMode.SYNC, true);
                    Assert.fail("expected CairoException on fsync failure");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "injected fsync failure");
                }
            } finally {
                Unsafe.free(longBuf, (long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(symBuf, (long) rows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(colDescAddr, colDescBytes, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testLifecycleAndInvalidArgs() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata meta = new GenericRecordMetadata();
            final TableColumnMetadata postMeta = new TableColumnMetadata("sym", ColumnType.SYMBOL, IndexType.POSTING, 256, true, null, 0, false);
            final IntList covers = new IntList();
            covers.add(1);
            postMeta.setCoveringColumnIndices(covers);
            meta.add(postMeta);
            meta.add(new TableColumnMetadata("v", ColumnType.LONG, IndexType.NONE, 0, false, null, 1, false));

            final PartitionIndexStreamBuilder.Factory factory = PartitionIndexStreamBuilder.Factory.create(
                    configuration,
                    meta,
                    null,
                    7L,
                    CommitMode.NOSYNC,
                    true
            );
            Assert.assertEquals(1, factory.getBuilderCount());
            Assert.assertEquals(1, factory.getIndexedColumnCount());

            final int rows = 128;
            final long colDescBytes = 2L * PartitionIndexStreamBuilder.COL_DESC_STRIDE_BYTES;
            final long colDescAddr = Unsafe.malloc(colDescBytes, MemoryTag.NATIVE_DEFAULT);
            final long symBuf = Unsafe.malloc((long) rows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long longBuf = Unsafe.malloc((long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try {
                for (int r = 0; r < rows; r++) {
                    Unsafe.putInt(symBuf + ((long) r << 2), r % 4);
                    Unsafe.putLong(longBuf + ((long) r << 3), r * 11L);
                }
                setColDesc(colDescAddr, 0, symBuf, 0, (long) rows * Integer.BYTES, 0, 0);
                setColDesc(colDescAddr, 1, longBuf, 0, (long) rows * Long.BYTES, 0, 0);

                final File dStream = temp.newFolder("lifecycle_stream_" + System.nanoTime());
                final File dAbort = temp.newFolder("lifecycle_abort_" + System.nanoTime());
                final File dErr = temp.newFolder("lifecycle_err_" + System.nanoTime());

                // Idempotent double finish + double close + idempotent finishForColumn
                try (Path p = new Path().of(dStream.getAbsolutePath());
                     PartitionIndexStreamBuilder b = factory.openPartition(p.$(), false)) {
                    b.pushBatchForColumn(0, 0, 64, colDescAddr, 2);
                    setColDesc(colDescAddr, 0, symBuf + 64L * Integer.BYTES, 0, 64L * Integer.BYTES, 0, 64);
                    setColDesc(colDescAddr, 1, longBuf + 64L * Long.BYTES, 0, 64L * Long.BYTES, 0, 64);
                    b.pushBatchForColumn(0, 64, 64, colDescAddr, 2);
                    b.finishForColumn(0, rows);
                    b.finishForColumn(0, rows);
                    b.finish(rows);
                    b.finish(rows);
                }

                // Idempotent double abort + close
                setColDesc(colDescAddr, 0, symBuf, 0, (long) rows * Integer.BYTES, 0, 0);
                setColDesc(colDescAddr, 1, longBuf, 0, (long) rows * Long.BYTES, 0, 0);
                try (Path p = new Path().of(dAbort.getAbsolutePath());
                     PartitionIndexStreamBuilder b = factory.openPartition(p.$(), false)) {
                    b.pushBatch(0, 32, colDescAddr, 2);
                    b.abort();
                    b.abort();
                }

                // Invalid lifecycle, single-shot double push, and out-of-range builderIdx checks
                try (Path p = new Path().of(dErr.getAbsolutePath())) {
                    try (PartitionIndexStreamBuilder b = factory.openPartition(p.$(), true)) {
                        b.pushBatch(0, 64, colDescAddr, 2);
                        try {
                            b.pushBatch(64, 64, colDescAddr, 2);
                            Assert.fail("single-shot builder must reject 2nd pushBatch");
                        } catch (CairoException expected) {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "only accepts one batch");
                        }
                        try {
                            b.finish(rows);
                            Assert.fail("aborted builder must reject finish");
                        } catch (CairoException expected) {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "aborted or closed");
                        }
                    }

                    try (PartitionIndexStreamBuilder b = factory.openPartition(p.$(), true)) {
                        b.pushBatchForColumn(0, 0, 64, colDescAddr, 2);
                        try {
                            b.pushBatchForColumn(0, 64, 64, colDescAddr, 2);
                            Assert.fail("single-shot builder must reject 2nd pushBatchForColumn");
                        } catch (CairoException expected) {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "only accepts one batch");
                        }
                        try {
                            b.finishForColumn(0, rows);
                            Assert.fail("aborted builder must reject finishForColumn");
                        } catch (CairoException expected) {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "aborted or closed");
                        }
                    }

                    try (PartitionIndexStreamBuilder b = factory.openPartition(p.$(), false)) {
                        try {
                            b.pushBatchForColumn(-1, 0, 16, colDescAddr, 2);
                            Assert.fail("expected invalid builderIdx exception");
                        } catch (CairoException expected) {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "invalid index builder slot");
                        }
                        try {
                            b.finishForColumn(1, rows);
                            Assert.fail("expected invalid builderIdx exception");
                        } catch (CairoException expected) {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "invalid index builder slot");
                        }
                    }

                    try {
                        factory.buildSingleBatchForColumn(-1, p.$(), rows, colDescAddr, 2);
                        Assert.fail("expected invalid builderIdx exception");
                    } catch (CairoException expected) {
                        TestUtils.assertContains(expected.getFlyweightMessage(), "invalid index builder slot");
                    }
                    try {
                        factory.buildSingleBatchForColumn(1, p.$(), rows, colDescAddr, 2);
                        Assert.fail("expected invalid builderIdx exception");
                    } catch (CairoException expected) {
                        TestUtils.assertContains(expected.getFlyweightMessage(), "invalid index builder slot");
                    }

                    // Undersized symbol buffer rejected before out-of-bounds read
                    setColDesc(colDescAddr, 0, symBuf, 0, 4L, 0, 0);
                    try {
                        factory.buildSingleBatch(p.$(), rows, colDescAddr, 2);
                        Assert.fail("expected buffer too small exception");
                    } catch (CairoException expected) {
                        TestUtils.assertContains(expected.getFlyweightMessage(), "indexed symbol buffer too small");
                    }

                    // Negative rowCount / null colDescAddr rejected
                    try {
                        factory.buildSingleBatch(p.$(), -1L, colDescAddr, 2);
                        Assert.fail("expected negative rowCount exception");
                    } catch (CairoException expected) {
                        TestUtils.assertContains(expected.getFlyweightMessage(), "invalid single-batch arguments");
                    }
                    try {
                        factory.buildSingleBatch(p.$(), rows, 0L, 2);
                        Assert.fail("expected null colDescAddr exception");
                    } catch (CairoException expected) {
                        TestUtils.assertContains(expected.getFlyweightMessage(), "null column descriptor address");
                    }
                }
            } finally {
                Unsafe.free(longBuf, (long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(symBuf, (long) rows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(colDescAddr, colDescBytes, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testParallelPerColumnSingleShotAndStreaming() throws Exception {
        assertMemoryLeak(() -> {
            final int totalRows = 1_024;
            final int batchRows = 256;
            final long txnAtSeal = 41L;
            final FilesFacade ff = configuration.getFilesFacade();

            // 4 indexed columns (BITMAP, POSTING, POSTING_DELTA + cover, POSTING_EF + cover) + 3 payload columns
            final GenericRecordMetadata meta = new GenericRecordMetadata();
            meta.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP, IndexType.NONE, 0, false, null, 0, false));
            meta.add(new TableColumnMetadata("sym_bmp", ColumnType.SYMBOL, IndexType.BITMAP, 64, true, null, 1, false));
            meta.add(new TableColumnMetadata("sym_post", ColumnType.SYMBOL, IndexType.POSTING, 256, true, null, 2, false));

            final TableColumnMetadata deltaMeta = new TableColumnMetadata("sym_delta", ColumnType.SYMBOL, IndexType.POSTING_DELTA, 256, true, null, 3, false);
            final IntList deltaCovers = new IntList();
            deltaCovers.add(0); // ts
            deltaCovers.add(5); // val_long
            deltaMeta.setCoveringColumnIndices(deltaCovers);
            meta.add(deltaMeta);

            final TableColumnMetadata efMeta = new TableColumnMetadata("sym_ef", ColumnType.SYMBOL, IndexType.POSTING_EF, 256, true, null, 4, false);
            final IntList efCovers = new IntList();
            efCovers.add(0);  // ts
            efCovers.add(-1); // tombstoned slot
            efCovers.add(5);  // val_long
            efCovers.add(6);  // vc
            efMeta.setCoveringColumnIndices(efCovers);
            meta.add(efMeta);

            meta.add(new TableColumnMetadata("val_long", ColumnType.LONG, IndexType.NONE, 0, false, null, 5, false));
            meta.add(new TableColumnMetadata("vc", ColumnType.VARCHAR, IndexType.NONE, 0, false, null, 6, false));
            meta.setTimestampIndex(0);

            final long[] colNameTxns = {COLUMN_NAME_TXN_NONE, 2L, 4L, 6L, 8L, 10L, 12L};
            final PartitionIndexStreamBuilder.Factory factory = PartitionIndexStreamBuilder.Factory.create(
                    configuration,
                    meta,
                    colNameTxns,
                    txnAtSeal,
                    CommitMode.NOSYNC,
                    true
            );
            final int builderCount = factory.getBuilderCount();
            Assert.assertEquals(4, builderCount);

            final int colCount = meta.getColumnCount();
            final long colDescBytes = (long) colCount * PartitionIndexStreamBuilder.COL_DESC_STRIDE_BYTES;
            final long colDescAddr = Unsafe.malloc(colDescBytes, MemoryTag.NATIVE_DEFAULT);
            final long tsBuf = Unsafe.malloc((long) totalRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long symBmpBuf = Unsafe.malloc((long) totalRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long symPostBuf = Unsafe.malloc((long) totalRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long symDeltaBuf = Unsafe.malloc((long) totalRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long symEfBuf = Unsafe.malloc((long) totalRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long longBuf = Unsafe.malloc((long) totalRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);

            try (
                    MemoryCARW vcData = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARW vcAux = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)
            ) {
                for (int r = 0; r < totalRows; r++) {
                    Unsafe.putLong(tsBuf + ((long) r << 3), 1_700_000_000_000_000L + (long) r * 1_000L);
                    Unsafe.putInt(symBmpBuf + ((long) r << 2), r % 11 == 0 ? SymbolTable.VALUE_IS_NULL : (r % 7));
                    Unsafe.putInt(symPostBuf + ((long) r << 2), r % 13 == 0 ? SymbolTable.VALUE_IS_NULL : (r % 9));
                    Unsafe.putInt(symDeltaBuf + ((long) r << 2), r % 17 == 0 ? SymbolTable.VALUE_IS_NULL : (r % 11));
                    Unsafe.putInt(symEfBuf + ((long) r << 2), r % 19 == 0 ? SymbolTable.VALUE_IS_NULL : (r % 13));
                    Unsafe.putLong(longBuf + ((long) r << 3), r % 5 == 0 ? Numbers.LONG_NULL : (r * 100L));
                    if (r % 6 == 0) {
                        VarcharTypeDriver.appendValue(vcAux, vcData, null);
                    } else {
                        VarcharTypeDriver.appendValue(vcAux, vcData, new Utf8String("par_vc_payload_" + r));
                    }
                }

                // 1) Concurrent Factory.buildSingleBatchForColumn across all 4 columns
                final File singleDirFile = temp.newFolder("par_single_" + System.nanoTime());
                try (Path singleDir = new Path().of(singleDirFile.getAbsolutePath())) {
                    setColDesc(colDescAddr, 0, tsBuf, 0, (long) totalRows * Long.BYTES, 0, 0);
                    setColDesc(colDescAddr, 1, symBmpBuf, 0, (long) totalRows * Integer.BYTES, 0, 0);
                    setColDesc(colDescAddr, 2, symPostBuf, 0, (long) totalRows * Integer.BYTES, 0, 0);
                    setColDesc(colDescAddr, 3, symDeltaBuf, 0, (long) totalRows * Integer.BYTES, 0, 0);
                    setColDesc(colDescAddr, 4, symEfBuf, 0, (long) totalRows * Integer.BYTES, 0, 0);
                    setColDesc(colDescAddr, 5, longBuf, 0, (long) totalRows * Long.BYTES, 0, 0);
                    setColDesc(colDescAddr, 6, vcData.addressOf(0), vcAux.addressOf(0), vcData.getAppendOffset(), vcAux.getAppendOffset(), 0);

                    final LPSZ immutableSingleDir = singleDir.$();
                    runConcurrently(builderCount, builderIdx ->
                            factory.buildSingleBatchForColumn(builderIdx, immutableSingleDir, totalRows, colDescAddr, colCount)
                    );
                    verifyParallelIndexes(ff, singleDirFile, singleDir, meta, colNameTxns, totalRows, txnAtSeal);
                }

                // 2) Concurrent streaming pushBatchForColumn + finishForColumn across all 4 columns
                final File streamDirFile = temp.newFolder("par_stream_" + System.nanoTime());
                final long bTs = Unsafe.malloc((long) batchRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                final long bBmp = Unsafe.malloc((long) batchRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                final long bPost = Unsafe.malloc((long) batchRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                final long bDelta = Unsafe.malloc((long) batchRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                final long bEf = Unsafe.malloc((long) batchRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                final long bLong = Unsafe.malloc((long) batchRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                try (
                        Path streamDir = new Path().of(streamDirFile.getAbsolutePath());
                        MemoryCARW bVcData = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                        MemoryCARW bVcAux = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)
                ) {
                    try (PartitionIndexStreamBuilder builder = factory.openPartition(streamDir.$(), false)) {
                        for (int off = 0; off < totalRows; off += batchRows) {
                            bVcData.truncate();
                            bVcAux.truncate();
                            for (int i = 0; i < batchRows; i++) {
                                final int r = off + i;
                                Unsafe.putLong(bTs + ((long) i << 3), 1_700_000_000_000_000L + (long) r * 1_000L);
                                Unsafe.putInt(bBmp + ((long) i << 2), r % 11 == 0 ? SymbolTable.VALUE_IS_NULL : (r % 7));
                                Unsafe.putInt(bPost + ((long) i << 2), r % 13 == 0 ? SymbolTable.VALUE_IS_NULL : (r % 9));
                                Unsafe.putInt(bDelta + ((long) i << 2), r % 17 == 0 ? SymbolTable.VALUE_IS_NULL : (r % 11));
                                Unsafe.putInt(bEf + ((long) i << 2), r % 19 == 0 ? SymbolTable.VALUE_IS_NULL : (r % 13));
                                Unsafe.putLong(bLong + ((long) i << 3), r % 5 == 0 ? Numbers.LONG_NULL : (r * 100L));
                                if (r % 6 == 0) {
                                    VarcharTypeDriver.appendValue(bVcAux, bVcData, null);
                                } else {
                                    VarcharTypeDriver.appendValue(bVcAux, bVcData, new Utf8String("par_vc_payload_" + r));
                                }
                            }
                            setColDesc(colDescAddr, 0, bTs, 0, (long) batchRows * Long.BYTES, 0, off);
                            setColDesc(colDescAddr, 1, bBmp, 0, (long) batchRows * Integer.BYTES, 0, off);
                            setColDesc(colDescAddr, 2, bPost, 0, (long) batchRows * Integer.BYTES, 0, off);
                            setColDesc(colDescAddr, 3, bDelta, 0, (long) batchRows * Integer.BYTES, 0, off);
                            setColDesc(colDescAddr, 4, bEf, 0, (long) batchRows * Integer.BYTES, 0, off);
                            setColDesc(colDescAddr, 5, bLong, 0, (long) batchRows * Long.BYTES, 0, off);
                            setColDesc(colDescAddr, 6, bVcData.addressOf(0), bVcAux.addressOf(0), bVcData.getAppendOffset(), bVcAux.getAppendOffset(), off);

                            final long batchOffset = off;
                            runConcurrently(builderCount, builderIdx ->
                                    builder.pushBatchForColumn(builderIdx, batchOffset, batchRows, colDescAddr, colCount)
                            );

                            // Poison batch buffers between batches to prove streaming copied everything
                            Unsafe.setMemory(bTs, (long) batchRows * Long.BYTES, (byte) 0xa5);
                            Unsafe.setMemory(bLong, (long) batchRows * Long.BYTES, (byte) 0xa5);
                        }

                        runConcurrently(builderCount, builderIdx ->
                                builder.finishForColumn(builderIdx, totalRows)
                        );
                    }
                    verifyParallelIndexes(ff, streamDirFile, streamDir, meta, colNameTxns, totalRows, txnAtSeal);
                } finally {
                    Unsafe.free(bLong, (long) batchRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                    Unsafe.free(bEf, (long) batchRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                    Unsafe.free(bDelta, (long) batchRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                    Unsafe.free(bPost, (long) batchRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                    Unsafe.free(bBmp, (long) batchRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                    Unsafe.free(bTs, (long) batchRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                }

                // 3) Failure in one concurrent column slot closes only that slot; owner abort/close cleans up all remaining handles
                final File failDirFile = temp.newFolder("par_fail_" + System.nanoTime());
                try (Path failDir = new Path().of(failDirFile.getAbsolutePath())) {
                    setColDesc(colDescAddr, 0, tsBuf, 0, (long) batchRows * Long.BYTES, 0, 0);
                    setColDesc(colDescAddr, 1, symBmpBuf, 0, (long) batchRows * Integer.BYTES, 0, 0);
                    setColDesc(colDescAddr, 2, symPostBuf, 0, 4L, 0, 0); // intentionally undersized -> slot 1 fails
                    setColDesc(colDescAddr, 3, symDeltaBuf, 0, (long) batchRows * Integer.BYTES, 0, 0);
                    setColDesc(colDescAddr, 4, symEfBuf, 0, (long) batchRows * Integer.BYTES, 0, 0);
                    setColDesc(colDescAddr, 5, longBuf, 0, (long) batchRows * Long.BYTES, 0, 0);
                    setColDesc(colDescAddr, 6, vcData.addressOf(0), vcAux.addressOf(0), vcData.getAppendOffset(), vcAux.getAppendOffset(), 0);

                    final AtomicReference<Throwable> slot1Failure = new AtomicReference<>();
                    try (PartitionIndexStreamBuilder builder = factory.openPartition(failDir.$(), false)) {
                        runConcurrently(builderCount, builderIdx -> {
                            try {
                                builder.pushBatchForColumn(builderIdx, 0, batchRows, colDescAddr, colCount);
                            } catch (CairoException e) {
                                if (builderIdx == 1) {
                                    slot1Failure.set(e);
                                } else {
                                    // Another column may also observe isAborted if it enters after slot 1 fails
                                    TestUtils.assertContains(e.getFlyweightMessage(), "aborted");
                                }
                            }
                        });
                        Assert.assertNotNull("slot 1 must fail on undersized symbol buffer", slot1Failure.get());
                        TestUtils.assertContains(slot1Failure.get().getMessage(), "indexed symbol buffer too small");
                        builder.abort();
                    }
                    Assert.assertTrue("staging dir must be removable after concurrent column failure", ff.rmdir(failDir));
                }
            } finally {
                Unsafe.free(longBuf, (long) totalRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(symEfBuf, (long) totalRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(symDeltaBuf, (long) totalRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(symPostBuf, (long) totalRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(symBmpBuf, (long) totalRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(tsBuf, (long) totalRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(colDescAddr, colDescBytes, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testPostingSidecarSourceNonDefaultColumnNameTxns() throws Exception {
        assertMemoryLeak(() -> {
            final int batchRows = 256;
            final int totalRows = 1024;
            final int keyCount = 16;
            final long postingColTxn = 5L;
            final long txnAtSeal = 42L;

            // Cover slots: [0: LONG (txn=7), 1: VARCHAR (txn=11), 2: tombstoned -1, 3: BINARY (txn=13), 4: TIMESTAMP (txn=19)]
            final IntList coverIndices = new IntList();
            coverIndices.add(1);
            coverIndices.add(2);
            coverIndices.add(-1);
            coverIndices.add(3);
            coverIndices.add(4);

            final IntList coverTypes = new IntList();
            coverTypes.add(ColumnType.LONG);
            coverTypes.add(ColumnType.VARCHAR);
            coverTypes.add(-1);
            coverTypes.add(ColumnType.BINARY);
            coverTypes.add(ColumnType.TIMESTAMP);

            final IntList coverShifts = new IntList();
            coverShifts.add(3);
            coverShifts.add(-1);
            coverShifts.add(0);
            coverShifts.add(-1);
            coverShifts.add(3);

            final LongList coverNameTxns = new LongList();
            coverNameTxns.add(7L);
            coverNameTxns.add(11L);
            coverNameTxns.add(COLUMN_NAME_TXN_NONE);
            coverNameTxns.add(13L);
            coverNameTxns.add(19L);

            final File dirFile = temp.newFolder("sidecar_nondefault_txn_" + System.nanoTime());
            final long longBuf = Unsafe.malloc((long) batchRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long tsBuf = Unsafe.malloc((long) batchRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try (
                    Path dir = new Path().of(dirFile.getAbsolutePath());
                    MemoryCARW vcData = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARW vcAux = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARW binData = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARW binAux = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)
            ) {
                final int dirLen = dir.size();
                final LongList addrs = new LongList();
                final LongList auxAddrs = new LongList();
                final LongList tops = new LongList();
                final LongList sizes = new LongList();
                final LongList auxSizes = new LongList();

                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, PostingIndexUtils.ENCODING_EF)) {
                    writer.of(dir.trimTo(dirLen), "sym_renamed", postingColTxn, true);
                    writer.setNextTxnAtSeal(txnAtSeal);
                    writer.enableCoverStreaming();

                    for (int base = 0; base < totalRows; base += batchRows) {
                        vcData.truncate();
                        vcAux.truncate();
                        binData.truncate();
                        binAux.truncate();
                        binAux.putLong(0L);

                        for (int i = 0; i < batchRows; i++) {
                            final long row = base + i;
                            Unsafe.putLong(longBuf + ((long) i << 3), row % 9 == 0 ? Numbers.LONG_NULL : row * 100L);
                            Unsafe.putLong(tsBuf + ((long) i << 3), 1_700_000_000_000_000L + row * 1_000L);
                            if (row % 5 == 0) {
                                VarcharTypeDriver.appendValue(vcAux, vcData, null);
                            } else {
                                VarcharTypeDriver.appendValue(vcAux, vcData, new Utf8String("vc_nondefault_txn_" + row));
                            }
                            if (row % 7 == 0) {
                                binData.putLong(-1L);
                                binAux.putLong(binData.getAppendOffset());
                            } else {
                                binData.putLong(Long.BYTES);
                                binData.putLong(row ^ 0x55AA55AAL);
                                binAux.putLong(binData.getAppendOffset());
                            }
                        }

                        addrs.clear();
                        auxAddrs.clear();
                        tops.clear();
                        sizes.clear();
                        auxSizes.clear();

                        addrs.add(longBuf);
                        addrs.add(vcData.addressOf(0));
                        addrs.add(0L);
                        addrs.add(binData.addressOf(0));
                        addrs.add(tsBuf);

                        auxAddrs.add(0L);
                        auxAddrs.add(vcAux.addressOf(0));
                        auxAddrs.add(0L);
                        auxAddrs.add(binAux.addressOf(0));
                        auxAddrs.add(0L);

                        tops.add(base);
                        tops.add(base);
                        tops.add(0L);
                        tops.add(base);
                        tops.add(base);

                        sizes.add((long) batchRows * Long.BYTES);
                        sizes.add(vcData.getAppendOffset());
                        sizes.add(0L);
                        sizes.add(binData.getAppendOffset());
                        sizes.add((long) batchRows * Long.BYTES);

                        auxSizes.add(0L);
                        auxSizes.add(vcAux.getAppendOffset());
                        auxSizes.add(0L);
                        auxSizes.add(binAux.getAppendOffset());
                        auxSizes.add(0L);

                        writer.configureCovering(addrs, auxAddrs, tops, coverShifts, coverIndices, coverTypes, 5, 4);
                        writer.setCoveredColumnNameTxns(coverNameTxns);
                        writer.setCoveredColumnAddrSizes(sizes, auxSizes);

                        for (int i = 0; i < batchRows; i++) {
                            writer.add((base + i) % keyCount, base + i);
                        }
                        writer.commit();
                        writer.releaseCoveredColumnReadMappings();

                        // Poison batch buffers before sealing / next batch
                        Unsafe.setMemory(longBuf, (long) batchRows * Long.BYTES, (byte) 0xa5);
                        Unsafe.setMemory(tsBuf, (long) batchRows * Long.BYTES, (byte) 0xa5);

                        if (base + batchRows == totalRows / 2) {
                            writer.setNextTxnAtSeal(txnAtSeal);
                            writer.seal();
                        }
                    }

                    writer.setMaxValue(totalRows - 1);
                    writer.setNextTxnAtSeal(txnAtSeal);
                    writer.seal();
                    Assert.assertEquals(1, writer.getGenCount());
                }

                // Build matching RecordMetadata & real ColumnVersionReader with the exact non-default txns
                final GenericRecordMetadata meta = new GenericRecordMetadata();
                meta.add(new TableColumnMetadata("sym_renamed", ColumnType.SYMBOL, IndexType.POSTING_EF, 256, true, null, 0, false));
                meta.add(new TableColumnMetadata("c1", ColumnType.LONG, IndexType.NONE, 0, false, null, 1, false));
                meta.add(new TableColumnMetadata("c2", ColumnType.VARCHAR, IndexType.NONE, 0, false, null, 2, false));
                meta.add(new TableColumnMetadata("c3", ColumnType.BINARY, IndexType.NONE, 0, false, null, 3, false));
                meta.add(new TableColumnMetadata("c4", ColumnType.TIMESTAMP, IndexType.NONE, 0, false, null, 4, false));

                final long[] allTxns = {postingColTxn, 7L, 11L, 13L, 19L};
                try (ColumnVersionReader cvr = createColumnVersionReader(dirFile, allTxns)) {
                    // Pinned below txnAtSeal -> entry must NOT be visible yet
                    try (PostingIndexFwdReader belowPin = new PostingIndexFwdReader(
                            configuration, dir.trimTo(dirLen), "sym_renamed", postingColTxn, 0L, 0L, meta, cvr, 0L, txnAtSeal - 1L
                    )) {
                        Assert.assertFalse(belowPin.getCursor(0, 0, Long.MAX_VALUE).hasNext());
                    }

                    // Pinned at txnAtSeal -> all rows and covered values must match
                    try (PostingIndexFwdReader atPin = new PostingIndexFwdReader(
                            configuration, dir.trimTo(dirLen), "sym_renamed", postingColTxn, 0L, 0L, meta, cvr, 0L, txnAtSeal
                    )) {
                        final int[] reqCovers = {0, 1, 2, 3, 4};
                        for (int k = 0; k < keyCount; k++) {
                            try (CoveringRowCursor cursor = (CoveringRowCursor) atPin.getCursor(k, 0, Long.MAX_VALUE, reqCovers)) {
                                Assert.assertTrue(cursor.isCoveredAvailable(0));
                                Assert.assertTrue(cursor.isCoveredAvailable(1));
                                Assert.assertFalse(cursor.isCoveredAvailable(2));
                                Assert.assertTrue(cursor.isCoveredAvailable(3));
                                Assert.assertTrue(cursor.isCoveredAvailable(4));
                                for (long row = k; row < totalRows; row += keyCount) {
                                    Assert.assertTrue(cursor.hasNext());
                                    Assert.assertEquals(row, cursor.next());
                                    Assert.assertEquals(row % 9 == 0 ? Numbers.LONG_NULL : row * 100L, cursor.getCoveredLong(0));
                                    final Utf8Sequence vc = cursor.getCoveredVarcharA(1);
                                    if (row % 5 == 0) {
                                        Assert.assertNull(vc);
                                    } else {
                                        Assert.assertEquals("vc_nondefault_txn_" + row, vc.toString());
                                    }
                                    final BinarySequence bin = cursor.getCoveredBin(3);
                                    if (row % 7 == 0) {
                                        Assert.assertNull(bin);
                                    } else {
                                        Assert.assertNotNull(bin);
                                        Assert.assertEquals(Long.BYTES, bin.length());
                                        Assert.assertEquals(row ^ 0x55AA55AAL, readBinaryLong(bin));
                                    }
                                    Assert.assertEquals(1_700_000_000_000_000L + row * 1_000L, cursor.getCoveredLong(4));
                                }
                                Assert.assertFalse(cursor.hasNext());
                            }
                        }
                    }
                }
            } finally {
                Unsafe.free(tsBuf, (long) batchRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(longBuf, (long) batchRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testStreamBuilderAllIndexTypesSingleShotAndStreaming() throws Exception {
        assertMemoryLeak(() -> {
            final int totalRows = 1_000;
            final int batchSize = 125;
            final long txnAtSeal = 17L;
            final FilesFacade ff = configuration.getFilesFacade();

            final long symBuf = Unsafe.malloc((long) totalRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long colDescBytes = PartitionIndexStreamBuilder.COL_DESC_STRIDE_BYTES;
            final long colDescAddr = Unsafe.malloc(colDescBytes, MemoryTag.NATIVE_DEFAULT);
            try {
                for (int r = 0; r < totalRows; r++) {
                    final int rawKey = (r % 11 == 0) ? SymbolTable.VALUE_IS_NULL : ((r * 7) % 31);
                    Unsafe.putInt(symBuf + ((long) r << 2), rawKey);
                }

                for (byte indexType : ALL_INDEX_TYPES) {
                    final GenericRecordMetadata meta = new GenericRecordMetadata();
                    meta.add(new TableColumnMetadata("sym", ColumnType.SYMBOL, indexType, 64, true, null, 0, false));
                    final long[] colNameTxns = {3L};
                    final PartitionIndexStreamBuilder.Factory factory = PartitionIndexStreamBuilder.Factory.create(
                            configuration,
                            meta,
                            colNameTxns,
                            txnAtSeal,
                            CommitMode.NOSYNC,
                            true
                    );

                    for (int mode = 0; mode < 3; mode++) {
                        final File dirFile = temp.newFolder("all_types_" + indexType + "_" + mode + "_" + System.nanoTime());
                        try (Path dir = new Path().of(dirFile.getAbsolutePath())) {
                            if (mode == 0) {
                                // Single-shot via buildSingleBatch
                                setColDesc(colDescAddr, 0, symBuf, 0, (long) totalRows * Integer.BYTES, 0, 0);
                                factory.buildSingleBatch(dir.$(), totalRows, colDescAddr, 1);
                            } else if (mode == 1) {
                                // Single-shot via openPartition(..., true) -> pushBatch -> finish
                                setColDesc(colDescAddr, 0, symBuf, 0, (long) totalRows * Integer.BYTES, 0, 0);
                                try (PartitionIndexStreamBuilder builder = factory.openPartition(dir.$(), true)) {
                                    builder.pushBatch(0, totalRows, colDescAddr, 1);
                                    builder.finish(totalRows);
                                }
                            } else {
                                // Multi-batch streaming via openPartition(..., false)
                                try (PartitionIndexStreamBuilder builder = factory.openPartition(dir.$(), false)) {
                                    for (int off = 0; off < totalRows; off += batchSize) {
                                        setColDesc(colDescAddr, 0, symBuf + ((long) off << 2), 0, (long) batchSize * Integer.BYTES, 0, off);
                                        builder.pushBatch(off, batchSize, colDescAddr, 1);
                                    }
                                    builder.finish(totalRows);
                                }
                            }

                            if (IndexType.isPosting(indexType)) {
                                assertSealedFileCounts(ff, dir, "sym", 3L, 1, 0);
                            }

                            try (IndexReader reader = IndexFactory.createReader(
                                    indexType,
                                    IndexReader.DIR_FORWARD,
                                    configuration,
                                    dir,
                                    "sym",
                                    3L,
                                    0L,
                                    0L,
                                    meta,
                                    null,
                                    0L,
                                    txnAtSeal
                            )) {
                                for (int k = 0; k <= 31; k++) {
                                    final RowCursor cursor = reader.getCursor(k, 0, Long.MAX_VALUE);
                                    try {
                                        for (int r = 0; r < totalRows; r++) {
                                            final int rawKey = (r % 11 == 0) ? SymbolTable.VALUE_IS_NULL : ((r * 7) % 31);
                                            if (TableUtils.toIndexKey(rawKey) == k) {
                                                Assert.assertTrue("missing row " + r + " for indexType=" + indexType + ", mode=" + mode, cursor.hasNext());
                                                Assert.assertEquals(r, cursor.next());
                                            }
                                        }
                                        Assert.assertFalse(cursor.hasNext());
                                    } finally {
                                        Misc.freeIfCloseable(cursor);
                                    }
                                }
                            }
                        }
                    }
                }
            } finally {
                Unsafe.free(colDescAddr, colDescBytes, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(symBuf, (long) totalRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testStreamBuilderCoveringAllColumnTypesSingleShotAndStreaming() throws Exception {
        assertMemoryLeak(() -> {
            final int totalRows = 384;
            final int batchRows = 128;
            final int dec8Type = ColumnType.getDecimalType(2, 1);
            final int dec16Type = ColumnType.getDecimalType(4, 2);
            final int dec32Type = ColumnType.getDecimalType(9, 3);
            final int dec64Type = ColumnType.getDecimalType(18, 4);
            final int dec128Type = ColumnType.getDecimalType(38, 6);
            final int dec256Type = ColumnType.getDecimalType(76, 8);
            final int geoByteType = ColumnType.getGeoHashTypeWithBits(5);
            final int geoShortType = ColumnType.getGeoHashTypeWithBits(15);
            final int geoIntType = ColumnType.getGeoHashTypeWithBits(30);
            final int geoLongType = ColumnType.getGeoHashTypeWithBits(60);
            final int arrType = ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);

            final int[] types = {
                    ColumnType.SYMBOL,        // 0: indexed key
                    ColumnType.TIMESTAMP,     // 1: designated timestamp
                    ColumnType.BOOLEAN,       // 2
                    ColumnType.BYTE,          // 3
                    ColumnType.SHORT,         // 4
                    ColumnType.CHAR,          // 5
                    ColumnType.INT,           // 6
                    ColumnType.FLOAT,         // 7
                    ColumnType.LONG,          // 8
                    ColumnType.DOUBLE,        // 9
                    ColumnType.DATE,          // 10
                    ColumnType.TIMESTAMP_NANO,// 11
                    ColumnType.IPv4,          // 12
                    ColumnType.UUID,          // 13
                    ColumnType.LONG256,       // 14
                    geoByteType,              // 15
                    geoShortType,             // 16
                    geoIntType,               // 17
                    geoLongType,              // 18
                    dec8Type,                 // 19
                    dec16Type,                // 20
                    dec32Type,                // 21
                    dec64Type,                // 22
                    dec128Type,               // 23
                    dec256Type,               // 24
                    ColumnType.SYMBOL,        // 25: covered symbol
                    ColumnType.VARCHAR,       // 26
                    ColumnType.STRING,        // 27
                    ColumnType.BINARY,        // 28
                    arrType                   // 29
            };
            final int colCount = types.length;
            final long[] colNameTxns = new long[colCount];
            for (int c = 0; c < colCount; c++) {
                colNameTxns[c] = (c % 2 == 0) ? (c + 10L) : COLUMN_NAME_TXN_NONE;
            }

            // Cover list includes ALL columns 1..29 PLUS a tombstoned -1 slot at position 0 and at the end
            final IntList covers = new IntList();
            covers.add(-1);
            for (int c = 1; c < colCount; c++) {
                covers.add(c);
            }
            covers.add(-1);

            for (byte indexType : POSTING_INDEX_TYPES) {
                final GenericRecordMetadata meta = new GenericRecordMetadata();
                final TableColumnMetadata keyColMeta = new TableColumnMetadata("sym", ColumnType.SYMBOL, indexType, 256, true, null, 0, false);
                keyColMeta.setCoveringColumnIndices(covers);
                meta.add(keyColMeta);
                for (int c = 1; c < colCount; c++) {
                    meta.add(new TableColumnMetadata("c" + c, types[c], IndexType.NONE, 0, ColumnType.isSymbol(types[c]), null, c, false));
                }
                meta.setTimestampIndex(1);

                final PartitionIndexStreamBuilder.Factory factory = PartitionIndexStreamBuilder.Factory.create(
                        configuration,
                        meta,
                        colNameTxns,
                        33L,
                        CommitMode.NOSYNC,
                        true
                );
                Assert.assertTrue(factory.isDesignatedTimestampCovered());
                Assert.assertTrue(factory.hasCoveringIndex());

                for (boolean isSingleShot : new boolean[]{true, false}) {
                    final File dirFile = temp.newFolder("cov_all_" + indexType + "_" + isSingleShot + "_" + System.nanoTime());
                    final long colDescBytes = (long) colCount * PartitionIndexStreamBuilder.COL_DESC_STRIDE_BYTES;
                    final long colDescAddr = Unsafe.malloc(colDescBytes, MemoryTag.NATIVE_DEFAULT);
                    final ObjList<MemoryCARW> dataMems = new ObjList<>(colCount);
                    final ObjList<MemoryCARW> auxMems = new ObjList<>(colCount);
                    try (
                            Path dir = new Path().of(dirFile.getAbsolutePath());
                            DirectArray arr = new DirectArray()
                    ) {
                        for (int c = 0; c < colCount; c++) {
                            dataMems.add(Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT));
                            auxMems.add(ColumnType.isVarSize(types[c])
                                    ? Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)
                                    : null);
                        }

                        if (isSingleShot) {
                            fillAllTypesBatch(0, totalRows, types, dataMems, auxMems, arr, colDescAddr);
                            factory.buildSingleBatch(dir.$(), totalRows, colDescAddr, colCount);
                        } else {
                            try (PartitionIndexStreamBuilder builder = factory.openPartition(dir.$(), false)) {
                                for (int off = 0; off < totalRows; off += batchRows) {
                                    fillAllTypesBatch(off, batchRows, types, dataMems, auxMems, arr, colDescAddr);
                                    builder.pushBatch(off, batchRows, colDescAddr, colCount);
                                    // Poison every batch buffer immediately after pushBatch
                                    for (int c = 0; c < colCount; c++) {
                                        final MemoryCARW dm = dataMems.getQuick(c);
                                        if (dm.getAppendOffset() > 0) {
                                            Unsafe.setMemory(dm.addressOf(0), dm.getAppendOffset(), (byte) 0xa5);
                                        }
                                        final MemoryCARW am = auxMems.getQuick(c);
                                        if (am != null && am.getAppendOffset() > 0) {
                                            Unsafe.setMemory(am.addressOf(0), am.getAppendOffset(), (byte) 0xa5);
                                        }
                                    }
                                }
                                builder.finish(totalRows);
                            }
                        }

                        // Exactly 1 .pv and (colCount - 1) live .pc files (2 tombstoned slots produce no .pc)
                        assertSealedFileCounts(configuration.getFilesFacade(), dir, "sym", colNameTxns[0], 1, colCount - 1);

                        final int[] reqCovers = new int[covers.size()];
                        for (int s = 0; s < reqCovers.length; s++) {
                            reqCovers[s] = s;
                        }
                        try (
                                ColumnVersionReader cvr = createColumnVersionReader(dirFile, colNameTxns);
                                PostingIndexFwdReader reader = new PostingIndexFwdReader(
                                        configuration, dir, "sym", colNameTxns[0], 0L, 0L, meta, cvr, 0L, 33L
                                )
                        ) {
                            for (int k = 0; k <= 8; k++) {
                                try (CoveringRowCursor cursor = (CoveringRowCursor) reader.getCursor(k, 0, Long.MAX_VALUE, reqCovers)) {
                                    Assert.assertFalse(cursor.isCoveredAvailable(0));
                                    Assert.assertFalse(cursor.isCoveredAvailable(covers.size() - 1));
                                    for (int r = 0; r < totalRows; r++) {
                                        final int expectedKey = TableUtils.toIndexKey(r % 13 == 0 ? SymbolTable.VALUE_IS_NULL : (r % 8));
                                        if (expectedKey != k) {
                                            continue;
                                        }
                                        Assert.assertTrue(cursor.hasNext());
                                        Assert.assertEquals(r, cursor.next());
                                        verifyAllTypesRow(cursor, r, arrType);
                                    }
                                    Assert.assertFalse(cursor.hasNext());
                                }
                            }
                        }
                    } finally {
                        for (int c = 0; c < dataMems.size(); c++) {
                            dataMems.getQuick(c).close();
                            if (auxMems.getQuick(c) != null) {
                                auxMems.getQuick(c).close();
                            }
                        }
                        Unsafe.free(colDescAddr, colDescBytes, MemoryTag.NATIVE_DEFAULT);
                    }
                }
            }
        });
    }

    @Test
    public void testStreamBuilderEdgeShapesAndMissingColumns() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Real SQL table after ALTER TABLE ADD COLUMN + RENAME COLUMN -> non-default columnNameTxns
            execute("CREATE TABLE evo_src (ts TIMESTAMP, s0 SYMBOL) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL");
            execute("INSERT INTO evo_src VALUES ('2024-01-01T00:00:00.000000Z', 'a')");
            execute("ALTER TABLE evo_src ADD COLUMN v_cov VARCHAR");
            execute("ALTER TABLE evo_src ADD COLUMN s_idx SYMBOL");
            execute("ALTER TABLE evo_src ALTER COLUMN s_idx ADD INDEX TYPE POSTING EF INCLUDE (v_cov)");
            execute("ALTER TABLE evo_src RENAME COLUMN v_cov TO v_renamed");
            execute("ALTER TABLE evo_src RENAME COLUMN s_idx TO s_renamed");

            final TableToken token = engine.verifyTableName("evo_src");
            try (TableWriter writer = getWriter(token)) {
                final RecordMetadata writerMeta = writer.getMetadata();
                final int colCount = writerMeta.getColumnCount();
                final long[] txns = new long[colCount];
                for (int c = 0; c < colCount; c++) {
                    txns[c] = writer.getColumnNameTxn(0L, c);
                }
                final int symColIdx = writerMeta.getColumnIndex("s_renamed");
                final int covColIdx = writerMeta.getColumnIndex("v_renamed");
                Assert.assertTrue("renamed indexed column must have non-default columnNameTxn", txns[symColIdx] >= 0);
                Assert.assertTrue("renamed cover column must have non-default columnNameTxn", txns[covColIdx] >= 0);

                // Drive PartitionIndexStreamBuilder streaming mode on this real evolved TableWriterMetadata!
                final PartitionIndexStreamBuilder.Factory evoFactory = PartitionIndexStreamBuilder.Factory.create(
                        configuration, writerMeta, txns, 15L, CommitMode.NOSYNC, true
                );
                final File evoDir = temp.newFolder("evo_stream_" + System.nanoTime());
                final long evoDescBytes = (long) colCount * PartitionIndexStreamBuilder.COL_DESC_STRIDE_BYTES;
                final long evoDescAddr = Unsafe.malloc(evoDescBytes, MemoryTag.NATIVE_DEFAULT);
                final long evoSymBuf = Unsafe.malloc(32L * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                try (
                        Path evoPath = new Path().of(evoDir.getAbsolutePath());
                        MemoryCARW evoVcData = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                        MemoryCARW evoVcAux = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)
                ) {
                    for (int c = 0; c < colCount; c++) {
                        setColDesc(evoDescAddr, c, 0L, 0L, 0L, 0L, Long.MAX_VALUE);
                    }
                    try (PartitionIndexStreamBuilder b = evoFactory.openPartition(evoPath.$(), false)) {
                        for (int batch = 0; batch < 2; batch++) {
                            final long rowOff = batch * 32L;
                            evoVcData.truncate();
                            evoVcAux.truncate();
                            for (int i = 0; i < 32; i++) {
                                Unsafe.putInt(evoSymBuf + ((long) i << 2), (int) ((rowOff + i) % 3));
                                VarcharTypeDriver.appendValue(evoVcAux, evoVcData, new Utf8String("evo_renamed_row_" + (rowOff + i)));
                            }
                            setColDesc(evoDescAddr, symColIdx, evoSymBuf, 0L, 32L * Integer.BYTES, 0L, rowOff);
                            setColDesc(evoDescAddr, covColIdx, evoVcData.addressOf(0), evoVcAux.addressOf(0), evoVcData.getAppendOffset(), evoVcAux.getAppendOffset(), rowOff);
                            b.pushBatch(rowOff, 32, evoDescAddr, colCount);
                        }
                        b.finish(64L);
                    }
                    try (
                            ColumnVersionReader cvr = createColumnVersionReader(evoDir, txns);
                            PostingIndexFwdReader reader = new PostingIndexFwdReader(
                                    configuration, evoPath, "s_renamed", txns[symColIdx], 0L, 0L, writerMeta, cvr, 0L, 15L
                            )
                    ) {
                        final int[] req = {0};
                        for (int rawKey = 0; rawKey < 3; rawKey++) {
                            try (CoveringRowCursor cursor = (CoveringRowCursor) reader.getCursor(TableUtils.toIndexKey(rawKey), 0, Long.MAX_VALUE, req)) {
                                Assert.assertTrue(cursor.isCoveredAvailable(0));
                                for (long row = rawKey; row < 64; row += 3) {
                                    Assert.assertTrue(cursor.hasNext());
                                    Assert.assertEquals(row, cursor.next());
                                    Assert.assertEquals("evo_renamed_row_" + row, cursor.getCoveredVarcharA(0).toString());
                                }
                                Assert.assertFalse(cursor.hasNext());
                            }
                        }
                    }
                } finally {
                    Unsafe.free(evoSymBuf, 32L * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                    Unsafe.free(evoDescAddr, evoDescBytes, MemoryTag.NATIVE_DEFAULT);
                }
            }

            // 2. Edge shapes: 0-row, 1-row, all-NULL indexed symbol, all-NULL/missing cover,
            //    all-inlined VARCHAR (dataAddr=0, auxAddr!=0), all-tombstoned covers, non-contiguous rowOffset gaps
            final GenericRecordMetadata meta = new GenericRecordMetadata();
            final TableColumnMetadata keyMeta = new TableColumnMetadata("sym", ColumnType.SYMBOL, IndexType.POSTING_EF, 256, true, null, 0, false);
            final IntList covers = new IntList();
            covers.add(1); // missing LONG cover (colTop = Long.MAX_VALUE)
            covers.add(2); // all-inlined VARCHAR (dataAddr = 0, auxAddr != 0)
            covers.add(-1); // tombstoned
            keyMeta.setCoveringColumnIndices(covers);
            meta.add(keyMeta);
            meta.add(new TableColumnMetadata("missing_long", ColumnType.LONG, IndexType.NONE, 0, false, null, 1, false));
            meta.add(new TableColumnMetadata("inline_vc", ColumnType.VARCHAR, IndexType.NONE, 0, false, null, 2, false));

            final PartitionIndexStreamBuilder.Factory factory = PartitionIndexStreamBuilder.Factory.create(
                    configuration,
                    meta,
                    null,
                    12L,
                    CommitMode.NOSYNC,
                    true
            );

            // 2a. 0-row empty partition (both single-shot and streaming)
            for (boolean single : new boolean[]{true, false}) {
                final File d0 = temp.newFolder("edge_empty_" + single + "_" + System.nanoTime());
                try (
                        Path p = new Path().of(d0.getAbsolutePath());
                        PartitionIndexStreamBuilder b = factory.openPartition(p.$(), single)
                ) {
                    b.finish(0L);
                }
                try (
                        Path p = new Path().of(d0.getAbsolutePath());
                        PostingIndexFwdReader r = new PostingIndexFwdReader(configuration, p, "sym", COLUMN_NAME_TXN_NONE, 0L, 0L)
                ) {
                    Assert.assertFalse(r.getCursor(0, 0, Long.MAX_VALUE).hasNext());
                }
            }

            // 2b. Non-contiguous rowOffset gaps + all-NULL indexed symbol + missing cover + all-inlined VARCHAR
            final File dGaps = temp.newFolder("edge_gaps_" + System.nanoTime());
            final long colDescBytes = 3L * PartitionIndexStreamBuilder.COL_DESC_STRIDE_BYTES;
            final long colDescAddr = Unsafe.malloc(colDescBytes, MemoryTag.NATIVE_DEFAULT);
            try (
                    Path p = new Path().of(dGaps.getAbsolutePath());
                    MemoryCARW vcData = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARW vcAux = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)
            ) {
                try (PartitionIndexStreamBuilder b = factory.openPartition(p.$(), false)) {
                    // Batch 0: rows [0..32) — omitted symbol (dataAddr=0 -> all key 0), missing cover 1, inlined VARCHAR cover 2
                    for (int i = 0; i < 32; i++) {
                        VarcharTypeDriver.appendValue(vcAux, vcData, new Utf8String("b0_" + i));
                    }
                    Assert.assertEquals(0L, vcData.getAppendOffset());
                    setColDesc(colDescAddr, 0, 0L, 0L, 0L, 0L, Long.MAX_VALUE);
                    setColDesc(colDescAddr, 1, 0L, 0L, 0L, 0L, Long.MAX_VALUE);
                    setColDesc(colDescAddr, 2, 0L, vcAux.addressOf(0), 0L, vcAux.getAppendOffset(), 0L);
                    b.pushBatch(0L, 32, colDescAddr, 3);

                    // Empty batch (0 rows) is a clean no-op
                    b.pushBatch(32L, 0, colDescAddr, 3);

                    // Batch 1: rows [100..132) — gap [32..100) simulates dead Parquet row group
                    vcAux.truncate();
                    for (int i = 0; i < 32; i++) {
                        VarcharTypeDriver.appendValue(vcAux, vcData, new Utf8String("b1_" + i));
                    }
                    setColDesc(colDescAddr, 0, 0L, 0L, 0L, 0L, Long.MAX_VALUE);
                    setColDesc(colDescAddr, 1, 0L, 0L, 0L, 0L, Long.MAX_VALUE);
                    setColDesc(colDescAddr, 2, 0L, vcAux.addressOf(0), 0L, vcAux.getAppendOffset(), 100L);
                    b.pushBatch(100L, 32, colDescAddr, 3);
                    b.finish(150L);
                }

                try (PostingIndexFwdReader reader = new PostingIndexFwdReader(
                        configuration, p, "sym", COLUMN_NAME_TXN_NONE, 0L, 0L, meta, null, 0L, 12L
                )) {
                    final int[] req = {0, 1, 2};
                    try (CoveringRowCursor cursor = (CoveringRowCursor) reader.getCursor(0, 0, Long.MAX_VALUE, req)) {
                        for (int i = 0; i < 32; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(i, cursor.next());
                            Assert.assertEquals(Numbers.LONG_NULL, cursor.getCoveredLong(0));
                            Assert.assertEquals("b0_" + i, cursor.getCoveredVarcharA(1).toString());
                        }
                        for (int i = 0; i < 32; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(100L + i, cursor.next());
                            Assert.assertEquals(Numbers.LONG_NULL, cursor.getCoveredLong(0));
                            Assert.assertEquals("b1_" + i, cursor.getCoveredVarcharA(1).toString());
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            } finally {
                Unsafe.free(colDescAddr, colDescBytes, MemoryTag.NATIVE_DEFAULT);
            }

            // 2c. All-covers-tombstoned ([-1, -1]) + 1-row partition (single-shot and streaming)
            final GenericRecordMetadata tombMeta = new GenericRecordMetadata();
            final TableColumnMetadata tombKey = new TableColumnMetadata("sym", ColumnType.SYMBOL, IndexType.POSTING, 256, true, null, 0, false);
            final IntList tombCovers = new IntList();
            tombCovers.add(-1);
            tombCovers.add(-1);
            tombKey.setCoveringColumnIndices(tombCovers);
            tombMeta.add(tombKey);
            final PartitionIndexStreamBuilder.Factory tombFactory = PartitionIndexStreamBuilder.Factory.create(
                    configuration, tombMeta, null, 5L, CommitMode.NOSYNC, true
            );
            final long oneSym = Unsafe.malloc(Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long oneDesc = Unsafe.malloc(PartitionIndexStreamBuilder.COL_DESC_STRIDE_BYTES, MemoryTag.NATIVE_DEFAULT);
            try {
                Unsafe.putInt(oneSym, 4);
                setColDesc(oneDesc, 0, oneSym, 0, Integer.BYTES, 0, 0);
                for (boolean single : new boolean[]{true, false}) {
                    final File d1 = temp.newFolder("edge_tomb_1row_" + single + "_" + System.nanoTime());
                    try (Path p = new Path().of(d1.getAbsolutePath())) {
                        if (single) {
                            tombFactory.buildSingleBatch(p.$(), 1L, oneDesc, 1);
                        } else {
                            try (PartitionIndexStreamBuilder b = tombFactory.openPartition(p.$(), false)) {
                                b.pushBatch(0L, 1, oneDesc, 1);
                                b.finish(1L);
                            }
                        }
                        try (PostingIndexFwdReader reader = new PostingIndexFwdReader(
                                configuration, p, "sym", COLUMN_NAME_TXN_NONE, 0L, 0L, tombMeta, null, 0L, 5L
                        )) {
                            final int[] req = {0, 1};
                            try (CoveringRowCursor cursor = (CoveringRowCursor) reader.getCursor(TableUtils.toIndexKey(4), 0, Long.MAX_VALUE, req)) {
                                Assert.assertFalse(cursor.isCoveredAvailable(0));
                                Assert.assertFalse(cursor.isCoveredAvailable(1));
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(0L, cursor.next());
                                Assert.assertFalse(cursor.hasNext());
                            }
                        }
                    }
                }
            } finally {
                Unsafe.free(oneDesc, PartitionIndexStreamBuilder.COL_DESC_STRIDE_BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(oneSym, Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testStreamBuilderMultiGenAutoSealAndSingleShotSpill() throws Exception {
        // 1. Streaming > MAX_GEN_COUNT (135 batches -> auto-seal at 128 + trailing sparse gens + final seal + prune)
        assertMemoryLeak(() -> {
            final int batchCount = PostingIndexUtils.MAX_GEN_COUNT + 7;
            final int batchRows = 16;
            final int totalRows = batchCount * batchRows;
            final GenericRecordMetadata meta = new GenericRecordMetadata();
            final TableColumnMetadata keyMeta = new TableColumnMetadata("sym", ColumnType.SYMBOL, IndexType.POSTING_DELTA, 256, true, null, 0, false);
            final IntList covers = new IntList();
            covers.add(1);
            keyMeta.setCoveringColumnIndices(covers);
            meta.add(keyMeta);
            meta.add(new TableColumnMetadata("val", ColumnType.LONG, IndexType.NONE, 0, false, null, 1, false));

            final long[] colNameTxns = {2L, 9L};
            final PartitionIndexStreamBuilder.Factory factory = PartitionIndexStreamBuilder.Factory.create(
                    configuration, meta, colNameTxns, 20L, CommitMode.NOSYNC, true
            );

            final File dirFile = temp.newFolder("multigen_autoseal_" + System.nanoTime());
            final long colDescBytes = 2L * PartitionIndexStreamBuilder.COL_DESC_STRIDE_BYTES;
            final long colDescAddr = Unsafe.malloc(colDescBytes, MemoryTag.NATIVE_DEFAULT);
            final long symBuf = Unsafe.malloc((long) batchRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long longBuf = Unsafe.malloc((long) batchRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try (Path dir = new Path().of(dirFile.getAbsolutePath())) {
                try (PartitionIndexStreamBuilder builder = factory.openPartition(dir.$(), false)) {
                    for (int b = 0; b < batchCount; b++) {
                        final long rowOff = (long) b * batchRows;
                        for (int i = 0; i < batchRows; i++) {
                            final long row = rowOff + i;
                            Unsafe.putInt(symBuf + ((long) i << 2), (int) (row % 7));
                            Unsafe.putLong(longBuf + ((long) i << 3), row * 13L);
                        }
                        setColDesc(colDescAddr, 0, symBuf, 0, (long) batchRows * Integer.BYTES, 0, rowOff);
                        setColDesc(colDescAddr, 1, longBuf, 0, (long) batchRows * Long.BYTES, 0, rowOff);
                        builder.pushBatch(rowOff, batchRows, colDescAddr, 2);
                        Unsafe.setMemory(symBuf, (long) batchRows * Integer.BYTES, (byte) 0xa5);
                        Unsafe.setMemory(longBuf, (long) batchRows * Long.BYTES, (byte) 0xa5);
                    }
                    builder.finish(totalRows);
                }

                // Pruned down to 1 .pv and 1 .pc0 despite mid-stream auto-seal + final seal
                assertSealedFileCounts(configuration.getFilesFacade(), dir, "sym", colNameTxns[0], 1, 1);

                try (
                        ColumnVersionReader cvr = createColumnVersionReader(dirFile, colNameTxns);
                        PostingIndexFwdReader reader = new PostingIndexFwdReader(
                                configuration, dir, "sym", colNameTxns[0], 0L, 0L, meta, cvr, 0L, 20L
                        )
                ) {
                    final int[] req = {0};
                    for (int rawKey = 0; rawKey < 7; rawKey++) {
                        try (CoveringRowCursor cursor = (CoveringRowCursor) reader.getCursor(TableUtils.toIndexKey(rawKey), 0, Long.MAX_VALUE, req)) {
                            for (long row = rawKey; row < totalRows; row += 7) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(row, cursor.next());
                                Assert.assertEquals(row * 13L, cursor.getCoveredLong(0));
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }
            } finally {
                Unsafe.free(longBuf, (long) batchRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(symBuf, (long) batchRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(colDescAddr, colDescBytes, MemoryTag.NATIVE_DEFAULT);
            }
        });

        // 2. Single-shot dense build where add() crosses indexer spill budget BEFORE commitDense()
        setProperty(PropertyKey.CAIRO_POSTING_INDEX_INDEXER_SPILL_BYTES_MAX, 16 * 1024);
        assertMemoryLeak(() -> {
            final int totalRows = 8_192;
            final GenericRecordMetadata meta = new GenericRecordMetadata();
            final TableColumnMetadata keyMeta = new TableColumnMetadata("sym", ColumnType.SYMBOL, IndexType.POSTING_EF, 256, true, null, 0, false);
            final IntList covers = new IntList();
            covers.add(1);
            keyMeta.setCoveringColumnIndices(covers);
            meta.add(keyMeta);
            meta.add(new TableColumnMetadata("val", ColumnType.LONG, IndexType.NONE, 0, false, null, 1, false));

            final PartitionIndexStreamBuilder.Factory factory = PartitionIndexStreamBuilder.Factory.create(
                    configuration, meta, null, 55L, CommitMode.NOSYNC, true
            );

            final File dirFile = temp.newFolder("singleshot_spill_" + System.nanoTime());
            final long colDescBytes = 2L * PartitionIndexStreamBuilder.COL_DESC_STRIDE_BYTES;
            final long colDescAddr = Unsafe.malloc(colDescBytes, MemoryTag.NATIVE_DEFAULT);
            final long symBuf = Unsafe.malloc((long) totalRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long longBuf = Unsafe.malloc((long) totalRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try (Path dir = new Path().of(dirFile.getAbsolutePath())) {
                for (int r = 0; r < totalRows; r++) {
                    Unsafe.putInt(symBuf + ((long) r << 2), r % 4);
                    Unsafe.putLong(longBuf + ((long) r << 3), r * 17L);
                }
                setColDesc(colDescAddr, 0, symBuf, 0, (long) totalRows * Integer.BYTES, 0, 0);
                setColDesc(colDescAddr, 1, longBuf, 0, (long) totalRows * Long.BYTES, 0, 0);

                factory.buildSingleBatch(dir.$(), totalRows, colDescAddr, 2);

                // Even after mid-add spill + commitDense() + rebuildSidecars(), only 1 .pv and 1 .pc0 survive
                assertSealedFileCounts(configuration.getFilesFacade(), dir, "sym", COLUMN_NAME_TXN_NONE, 1, 1);

                try (PostingIndexFwdReader reader = new PostingIndexFwdReader(
                        configuration, dir, "sym", COLUMN_NAME_TXN_NONE, 0L, 0L, meta, null, 0L, 55L
                )) {
                    final int[] req = {0};
                    for (int rawKey = 0; rawKey < 4; rawKey++) {
                        try (CoveringRowCursor cursor = (CoveringRowCursor) reader.getCursor(TableUtils.toIndexKey(rawKey), 0, Long.MAX_VALUE, req)) {
                            for (long row = rawKey; row < totalRows; row += 4) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(row, cursor.next());
                                Assert.assertEquals(row * 17L, cursor.getCoveredLong(0));
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }
            } finally {
                Unsafe.free(longBuf, (long) totalRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(symBuf, (long) totalRows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(colDescAddr, colDescBytes, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    private static void assertIndexedRowIds(TableReader reader, String colName, String symVal, long... expectedRows) {
        final int colIdx = reader.getMetadata().getColumnIndex(colName);
        final int rawKey = symVal == null ? SymbolTable.VALUE_IS_NULL : reader.getSymbolMapReader(colIdx).keyOf(symVal);
        Assert.assertTrue("symbol not found: " + symVal, symVal == null || rawKey >= 0);
        final IndexReader indexReader = reader.getIndexReader(0, colIdx, IndexReader.DIR_FORWARD);
        final RowCursor cursor = indexReader.getCursor(TableUtils.toIndexKey(rawKey), 0, Long.MAX_VALUE);
        try {
            for (long expectedRow : expectedRows) {
                Assert.assertTrue("missing indexed row " + expectedRow + " for " + colName + "=" + symVal, cursor.hasNext());
                Assert.assertEquals(expectedRow, cursor.next());
            }
            Assert.assertFalse("unexpected extra indexed row for " + colName + "=" + symVal, cursor.hasNext());
        } finally {
            Misc.freeIfCloseable(cursor);
        }
    }

    private static String lpszToString(LPSZ lpsz) {
        final StringSink sink = new StringSink();
        sink.put(lpsz);
        return sink.toString();
    }

    private static void assertSealedFileCounts(
            FilesFacade ff,
            Path dir,
            CharSequence colName,
            long colNameTxn,
            int expectedPvCount,
            int expectedPcCount
    ) {
        final int[] counts = new int[2];
        final int dirLen = dir.size();
        PostingIndexUtils.scanSealedFiles(ff, dir, dirLen, colName, colNameTxn, new PostingIndexUtils.SealedFileVisitor() {
            @Override
            public void onCoverDataFile(int includeIdx, long coveredColumnNameTxn, long sealTxn) {
                counts[1]++;
            }

            @Override
            public void onValueFile(long sealTxn) {
                counts[0]++;
            }
        });
        Assert.assertEquals("unexpected .pv count for " + colName, expectedPvCount, counts[0]);
        Assert.assertEquals("unexpected .pc count for " + colName, expectedPcCount, counts[1]);
    }

    private static ColumnVersionReader createColumnVersionReader(File dir, long[] colNameTxns) {
        try (Path cvPath = new Path().of(dir.getAbsolutePath()).concat(TableUtils.COLUMN_VERSION_FILE_NAME)) {
            try (ColumnVersionWriter cvw = new ColumnVersionWriter(configuration, cvPath.$(), false)) {
                for (int c = 0; c < colNameTxns.length; c++) {
                    if (colNameTxns[c] != COLUMN_NAME_TXN_NONE) {
                        cvw.upsert(0L, c, colNameTxns[c], 0L);
                    }
                }
                cvw.commit();
            }
            final ColumnVersionReader cvr = new ColumnVersionReader();
            cvr.ofRO(configuration.getFilesFacade(), cvPath.$());
            cvr.readUnsafe();
            return cvr;
        }
    }

    private static void fillAllTypesBatch(
            int rowOffset,
            int rowCount,
            int[] types,
            ObjList<MemoryCARW> dataMems,
            ObjList<MemoryCARW> auxMems,
            DirectArray arr,
            long colDescAddr
    ) {
        final int colCount = types.length;
        for (int c = 0; c < colCount; c++) {
            dataMems.getQuick(c).truncate();
            if (auxMems.getQuick(c) != null) {
                auxMems.getQuick(c).truncate();
                final int tag = ColumnType.tagOf(types[c]);
                if (tag == ColumnType.STRING || tag == ColumnType.BINARY) {
                    auxMems.getQuick(c).putLong(0L);
                }
            }
        }

        final int arrType = types[29];
        for (int i = 0; i < rowCount; i++) {
            final int r = rowOffset + i;
            // 0: indexed SYMBOL
            dataMems.getQuick(0).putInt(r % 13 == 0 ? SymbolTable.VALUE_IS_NULL : (r % 8));
            // 1: designated TIMESTAMP
            dataMems.getQuick(1).putLong(1_700_000_000_000_000L + (long) r * 1_000L);
            // 2: BOOLEAN
            dataMems.getQuick(2).putBool((r & 1) == 0);
            // 3: BYTE
            dataMems.getQuick(3).putByte((byte) (r - 128));
            // 4: SHORT
            dataMems.getQuick(4).putShort((short) (r * 17 - 1000));
            // 5: CHAR
            dataMems.getQuick(5).putChar((char) ('A' + (r % 26)));
            // 6: INT
            dataMems.getQuick(6).putInt(r % 11 == 0 ? Numbers.INT_NULL : (r == 1 ? Integer.MIN_VALUE + 1 : r * 31));
            // 7: FLOAT
            final float fVal = switch (r % 5) {
                case 0 -> Float.NaN;
                case 1 -> -0.0f;
                case 2 -> Float.POSITIVE_INFINITY;
                case 3 -> Float.NEGATIVE_INFINITY;
                default -> r * 0.5f;
            };
            dataMems.getQuick(7).putFloat(fVal);
            // 8: LONG
            dataMems.getQuick(8).putLong(r % 7 == 0 ? Numbers.LONG_NULL : (r == 1 ? Long.MIN_VALUE + 1 : r * 1_000_000L));
            // 9: DOUBLE
            final double dVal = switch (r % 5) {
                case 0 -> Double.NaN;
                case 1 -> -0.0d;
                case 2 -> Double.POSITIVE_INFINITY;
                case 3 -> Double.NEGATIVE_INFINITY;
                default -> r * 1.25d;
            };
            dataMems.getQuick(9).putDouble(dVal);
            // 10: DATE
            dataMems.getQuick(10).putLong(r % 9 == 0 ? Numbers.LONG_NULL : (-86_400_000L + r * 1000L));
            // 11: TIMESTAMP_NS
            dataMems.getQuick(11).putLong(r % 9 == 0 ? Numbers.LONG_NULL : (1_700_000_000_000_000_000L + (long) r * 777L));
            // 12: IPv4
            dataMems.getQuick(12).putInt(r % 10 == 0 ? Numbers.IPv4_NULL : (0x0A00_0000 | r));
            // 13: UUID (16B: lo, hi)
            dataMems.getQuick(13).putLong128(r % 8 == 0 ? Numbers.LONG_NULL : r * 3L, r % 8 == 0 ? Numbers.LONG_NULL : ~((long) r));
            // 14: LONG256 (32B)
            dataMems.getQuick(14).putLong256(r, ~((long) r), r * 5L, ~(r * 5L));
            // 15..18: GEOHASH byte/short/int/long
            dataMems.getQuick(15).putByte((byte) (r % 31));
            dataMems.getQuick(16).putShort((short) (r % 1024));
            dataMems.getQuick(17).putInt(r * 13);
            dataMems.getQuick(18).putLong((long) r * 1_000_003L);
            // 19..24: DECIMAL8..256
            dataMems.getQuick(19).putByte(r % 6 == 0 ? Decimals.DECIMAL8_NULL : (byte) (r % 99));
            dataMems.getQuick(20).putShort(r % 6 == 0 ? Decimals.DECIMAL16_NULL : (short) (r * 3 - 500));
            dataMems.getQuick(21).putInt(r % 6 == 0 ? Decimals.DECIMAL32_NULL : (r * 100 - 10_000));
            dataMems.getQuick(22).putLong(r % 6 == 0 ? Decimals.DECIMAL64_NULL : (r * 10_000L - 500_000L));
            if (r % 6 == 0) {
                dataMems.getQuick(23).putLong(Decimals.DECIMAL128_HI_NULL);
                dataMems.getQuick(23).putLong(Decimals.DECIMAL128_LO_NULL);
                dataMems.getQuick(24).putLong(Decimals.DECIMAL256_HH_NULL);
                dataMems.getQuick(24).putLong(Decimals.DECIMAL256_HL_NULL);
                dataMems.getQuick(24).putLong(Decimals.DECIMAL256_LH_NULL);
                dataMems.getQuick(24).putLong(Decimals.DECIMAL256_LL_NULL);
            } else {
                dataMems.getQuick(23).putLong(r);
                dataMems.getQuick(23).putLong(r * 1000L);
                dataMems.getQuick(24).putLong(0L);
                dataMems.getQuick(24).putLong(r);
                dataMems.getQuick(24).putLong(r * 2L);
                dataMems.getQuick(24).putLong(r * 3L);
            }
            // 25: covered SYMBOL
            dataMems.getQuick(25).putInt(r % 5 == 0 ? SymbolTable.VALUE_IS_NULL : (r % 19));
            // 26: VARCHAR
            if (r % 5 == 0) {
                VarcharTypeDriver.appendValue(auxMems.getQuick(26), dataMems.getQuick(26), null);
            } else if (r % 5 == 1) {
                VarcharTypeDriver.appendValue(auxMems.getQuick(26), dataMems.getQuick(26), Utf8String.EMPTY);
            } else if (r % 5 == 2) {
                VarcharTypeDriver.appendValue(auxMems.getQuick(26), dataMems.getQuick(26), new Utf8String("in" + r));
            } else if (r % 5 == 3) {
                VarcharTypeDriver.appendValue(auxMems.getQuick(26), dataMems.getQuick(26), new Utf8String("emoji_\uD83D\uDE80_" + r));
            } else {
                VarcharTypeDriver.appendValue(auxMems.getQuick(26), dataMems.getQuick(26), new Utf8String("non_inlined_varchar_value_" + r));
            }
            // 27: STRING
            if (r % 4 == 0) {
                StringTypeDriver.appendValue(auxMems.getQuick(27), dataMems.getQuick(27), null);
            } else if (r % 4 == 1) {
                StringTypeDriver.appendValue(auxMems.getQuick(27), dataMems.getQuick(27), "");
            } else {
                StringTypeDriver.appendValue(auxMems.getQuick(27), dataMems.getQuick(27), "str_val_" + r);
            }
            // 28: BINARY
            if (r % 4 == 0) {
                dataMems.getQuick(28).putLong(-1L);
                auxMems.getQuick(28).putLong(dataMems.getQuick(28).getAppendOffset());
            } else if (r % 4 == 1) {
                dataMems.getQuick(28).putLong(0L);
                auxMems.getQuick(28).putLong(dataMems.getQuick(28).getAppendOffset());
            } else {
                dataMems.getQuick(28).putLong(Long.BYTES);
                dataMems.getQuick(28).putLong(r * 73L);
                auxMems.getQuick(28).putLong(dataMems.getQuick(28).getAppendOffset());
            }
            // 29: ARRAY DOUBLE[]
            if (r % 5 == 0) {
                arr.ofNull();
                ArrayTypeDriver.appendValue(auxMems.getQuick(29), dataMems.getQuick(29), arr);
            } else {
                arr.clear();
                arr.setType(arrType);
                arr.setDimLen(0, 2);
                arr.applyShape();
                arr.putDouble(0, r * 2.0);
                arr.putDouble(1, r * -0.5);
                ArrayTypeDriver.appendValue(auxMems.getQuick(29), dataMems.getQuick(29), arr);
            }
        }

        for (int c = 0; c < colCount; c++) {
            final MemoryCARW dm = dataMems.getQuick(c);
            final MemoryCARW am = auxMems.getQuick(c);
            final long dLen = dm.getAppendOffset();
            final long aLen = am != null ? am.getAppendOffset() : 0L;
            setColDesc(
                    colDescAddr,
                    c,
                    dLen > 0 ? dm.addressOf(0) : 0L,
                    aLen > 0 ? am.addressOf(0) : 0L,
                    dLen,
                    aLen,
                    rowOffset
            );
        }
    }

    private static int indexOfContaining(ObjList<String> list, String needle) {
        for (int i = 0, n = list.size(); i < n; i++) {
            if (list.getQuick(i).contains(needle)) {
                return i;
            }
        }
        return -1;
    }

    private static int indexOfSuffix(ObjList<String> list, String suffix) {
        for (int i = 0, n = list.size(); i < n; i++) {
            if (list.getQuick(i).endsWith(suffix)) {
                return i;
            }
        }
        return -1;
    }

    private static long readBinaryLong(BinarySequence bin) {
        long val = 0L;
        for (int i = 0; i < Long.BYTES; i++) {
            val |= (bin.byteAt(i) & 0xFFL) << (i * Byte.SIZE);
        }
        return val;
    }

    private static void runConcurrently(int threadCount, java.util.function.IntConsumer task) throws Exception {
        final CyclicBarrier barrier = new CyclicBarrier(threadCount);
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final ObjList<Thread> threads = new ObjList<>(threadCount);
        for (int t = 0; t < threadCount; t++) {
            final int idx = t;
            final Thread thread = new Thread(() -> {
                try {
                    barrier.await(10, TimeUnit.SECONDS);
                    task.accept(idx);
                } catch (Throwable th) {
                    failure.compareAndSet(null, th);
                } finally {
                    Path.clearThreadLocals();
                }
            }, "idx-par-col-" + idx);
            threads.add(thread);
            thread.start();
        }
        for (int t = 0; t < threadCount; t++) {
            threads.getQuick(t).join(30_000L);
            Assert.assertFalse("worker thread " + t + " did not finish", threads.getQuick(t).isAlive());
        }
        if (failure.get() != null) {
            throw new AssertionError("parallel per-column execution failed", failure.get());
        }
    }

    private static void verifyParallelIndexes(
            FilesFacade ff,
            File dirFile,
            Path dir,
            RecordMetadata meta,
            long[] colNameTxns,
            int totalRows,
            long txnAtSeal
    ) {
        try (BitmapIndexFwdReader bmpReader = new BitmapIndexFwdReader(
                configuration, dir, "sym_bmp", colNameTxns[1], 0L, 0L
        )) {
            for (int k = 0; k <= 7; k++) {
                final RowCursor cursor = bmpReader.getCursor(k, 0, Long.MAX_VALUE);
                for (int r = 0; r < totalRows; r++) {
                    final int expectedKey = TableUtils.toIndexKey(r % 11 == 0 ? SymbolTable.VALUE_IS_NULL : (r % 7));
                    if (expectedKey == k) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(r, cursor.next());
                    }
                }
                Assert.assertFalse(cursor.hasNext());
            }
        }

        assertSealedFileCounts(ff, dir, "sym_post", colNameTxns[2], 1, 0);
        assertSealedFileCounts(ff, dir, "sym_delta", colNameTxns[3], 1, 2);
        assertSealedFileCounts(ff, dir, "sym_ef", colNameTxns[4], 1, 3);

        try (ColumnVersionReader cvr = createColumnVersionReader(dirFile, colNameTxns)) {
            try (PostingIndexFwdReader postReader = new PostingIndexFwdReader(
                    configuration, dir, "sym_post", colNameTxns[2], 0L, 0L, meta, cvr, 0L, txnAtSeal
            )) {
                for (int k = 0; k <= 9; k++) {
                    final RowCursor cursor = postReader.getCursor(k, 0, Long.MAX_VALUE);
                    try {
                        for (int r = 0; r < totalRows; r++) {
                            final int expectedKey = TableUtils.toIndexKey(r % 13 == 0 ? SymbolTable.VALUE_IS_NULL : (r % 9));
                            if (expectedKey == k) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(r, cursor.next());
                            }
                        }
                        Assert.assertFalse(cursor.hasNext());
                    } finally {
                        Misc.freeIfCloseable(cursor);
                    }
                }
            }

            try (PostingIndexFwdReader deltaReader = new PostingIndexFwdReader(
                    configuration, dir, "sym_delta", colNameTxns[3], 0L, 0L, meta, cvr, 0L, txnAtSeal
            )) {
                final int[] reqDelta = {0, 1};
                for (int k = 0; k <= 11; k++) {
                    try (CoveringRowCursor cursor = (CoveringRowCursor) deltaReader.getCursor(k, 0, Long.MAX_VALUE, reqDelta)) {
                        Assert.assertTrue(cursor.isCoveredAvailable(0));
                        Assert.assertTrue(cursor.isCoveredAvailable(1));
                        for (int r = 0; r < totalRows; r++) {
                            final int expectedKey = TableUtils.toIndexKey(r % 17 == 0 ? SymbolTable.VALUE_IS_NULL : (r % 11));
                            if (expectedKey != k) {
                                continue;
                            }
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(r, cursor.next());
                            Assert.assertEquals(1_700_000_000_000_000L + (long) r * 1_000L, cursor.getCoveredLong(0));
                            Assert.assertEquals(r % 5 == 0 ? Numbers.LONG_NULL : (r * 100L), cursor.getCoveredLong(1));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            }

            try (PostingIndexFwdReader efReader = new PostingIndexFwdReader(
                    configuration, dir, "sym_ef", colNameTxns[4], 0L, 0L, meta, cvr, 0L, txnAtSeal
            )) {
                final int[] reqEf = {0, 1, 2, 3};
                for (int k = 0; k <= 13; k++) {
                    try (CoveringRowCursor cursor = (CoveringRowCursor) efReader.getCursor(k, 0, Long.MAX_VALUE, reqEf)) {
                        Assert.assertTrue(cursor.isCoveredAvailable(0));
                        Assert.assertFalse(cursor.isCoveredAvailable(1));
                        Assert.assertTrue(cursor.isCoveredAvailable(2));
                        Assert.assertTrue(cursor.isCoveredAvailable(3));
                        for (int r = 0; r < totalRows; r++) {
                            final int expectedKey = TableUtils.toIndexKey(r % 19 == 0 ? SymbolTable.VALUE_IS_NULL : (r % 13));
                            if (expectedKey != k) {
                                continue;
                            }
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(r, cursor.next());
                            Assert.assertEquals(1_700_000_000_000_000L + (long) r * 1_000L, cursor.getCoveredLong(0));
                            Assert.assertEquals(r % 5 == 0 ? Numbers.LONG_NULL : (r * 100L), cursor.getCoveredLong(2));
                            final Utf8Sequence vc = cursor.getCoveredVarcharA(3);
                            if (r % 6 == 0) {
                                Assert.assertNull(vc);
                            } else {
                                Assert.assertEquals("par_vc_payload_" + r, vc.toString());
                            }
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            }
        }
    }

    private static void setColDesc(
            long colDescAddr,
            int colIdx,
            long dataAddr,
            long auxAddr,
            long dataSize,
            long auxSize,
            long colTop
    ) {
        final long base = colDescAddr + (long) colIdx * PartitionIndexStreamBuilder.COL_DESC_STRIDE_BYTES;
        Unsafe.putLong(base + PartitionIndexStreamBuilder.COL_DESC_OFFSET_DATA_ADDR, dataAddr);
        Unsafe.putLong(base + PartitionIndexStreamBuilder.COL_DESC_OFFSET_AUX_ADDR, auxAddr);
        Unsafe.putLong(base + PartitionIndexStreamBuilder.COL_DESC_OFFSET_DATA_SIZE, dataSize);
        Unsafe.putLong(base + PartitionIndexStreamBuilder.COL_DESC_OFFSET_AUX_SIZE, auxSize);
        Unsafe.putLong(base + PartitionIndexStreamBuilder.COL_DESC_OFFSET_COL_TOP, colTop);
    }

    private static void verifyAllTypesRow(CoveringRowCursor cursor, int r, int arrType) {
        // Cover slots are shifted by +0 (slot 0 is tombstoned -1, slot c corresponds to column c for c=1..29)
        Assert.assertEquals(1_700_000_000_000_000L + (long) r * 1_000L, cursor.getCoveredLong(1));
        Assert.assertEquals((r & 1) == 0 ? (byte) 1 : (byte) 0, cursor.getCoveredByte(2));
        Assert.assertEquals((byte) (r - 128), cursor.getCoveredByte(3));
        Assert.assertEquals((short) (r * 17 - 1000), cursor.getCoveredShort(4));
        Assert.assertEquals((short) ('A' + (r % 26)), cursor.getCoveredShort(5));
        Assert.assertEquals(r % 11 == 0 ? Numbers.INT_NULL : (r == 1 ? Integer.MIN_VALUE + 1 : r * 31), cursor.getCoveredInt(6));

        final float expectedF = switch (r % 5) {
            case 0 -> Float.NaN;
            case 1 -> -0.0f;
            case 2 -> Float.POSITIVE_INFINITY;
            case 3 -> Float.NEGATIVE_INFINITY;
            default -> r * 0.5f;
        };
        Assert.assertEquals(Float.floatToRawIntBits(expectedF), Float.floatToRawIntBits(cursor.getCoveredFloat(7)));
        Assert.assertEquals(r % 7 == 0 ? Numbers.LONG_NULL : (r == 1 ? Long.MIN_VALUE + 1 : r * 1_000_000L), cursor.getCoveredLong(8));

        final double expectedD = switch (r % 5) {
            case 0 -> Double.NaN;
            case 1 -> -0.0d;
            case 2 -> Double.POSITIVE_INFINITY;
            case 3 -> Double.NEGATIVE_INFINITY;
            default -> r * 1.25d;
        };
        Assert.assertEquals(Double.doubleToRawLongBits(expectedD), Double.doubleToRawLongBits(cursor.getCoveredDouble(9)));
        Assert.assertEquals(r % 9 == 0 ? Numbers.LONG_NULL : (-86_400_000L + r * 1000L), cursor.getCoveredLong(10));
        Assert.assertEquals(r % 9 == 0 ? Numbers.LONG_NULL : (1_700_000_000_000_000_000L + (long) r * 777L), cursor.getCoveredLong(11));
        Assert.assertEquals(r % 10 == 0 ? Numbers.IPv4_NULL : (0x0A00_0000 | r), cursor.getCoveredInt(12));
        Assert.assertEquals(r % 8 == 0 ? Numbers.LONG_NULL : r * 3L, cursor.getCoveredLong128Lo(13));
        Assert.assertEquals(r % 8 == 0 ? Numbers.LONG_NULL : ~((long) r), cursor.getCoveredLong128Hi(13));
        Assert.assertEquals(r, cursor.getCoveredLong256_0(14));
        Assert.assertEquals(~((long) r), cursor.getCoveredLong256_1(14));
        Assert.assertEquals(r * 5L, cursor.getCoveredLong256_2(14));
        Assert.assertEquals(~(r * 5L), cursor.getCoveredLong256_3(14));
        Assert.assertEquals((byte) (r % 31), cursor.getCoveredByte(15));
        Assert.assertEquals((short) (r % 1024), cursor.getCoveredShort(16));
        Assert.assertEquals(r * 13, cursor.getCoveredInt(17));
        Assert.assertEquals((long) r * 1_000_003L, cursor.getCoveredLong(18));
        Assert.assertEquals(r % 6 == 0 ? Decimals.DECIMAL8_NULL : (byte) (r % 99), cursor.getCoveredByte(19));
        Assert.assertEquals(r % 6 == 0 ? Decimals.DECIMAL16_NULL : (short) (r * 3 - 500), cursor.getCoveredShort(20));
        Assert.assertEquals(r % 6 == 0 ? Decimals.DECIMAL32_NULL : (r * 100 - 10_000), cursor.getCoveredInt(21));
        Assert.assertEquals(r % 6 == 0 ? Decimals.DECIMAL64_NULL : (r * 10_000L - 500_000L), cursor.getCoveredLong(22));
        if (r % 6 == 0) {
            Assert.assertEquals(Decimals.DECIMAL128_HI_NULL, cursor.getCoveredLong128Lo(23));
            Assert.assertEquals(Decimals.DECIMAL128_LO_NULL, cursor.getCoveredLong128Hi(23));
            Assert.assertEquals(Decimals.DECIMAL256_HH_NULL, cursor.getCoveredLong256_0(24));
            Assert.assertEquals(Decimals.DECIMAL256_HL_NULL, cursor.getCoveredLong256_1(24));
            Assert.assertEquals(Decimals.DECIMAL256_LH_NULL, cursor.getCoveredLong256_2(24));
            Assert.assertEquals(Decimals.DECIMAL256_LL_NULL, cursor.getCoveredLong256_3(24));
        } else {
            Assert.assertEquals(r, cursor.getCoveredLong128Lo(23));
            Assert.assertEquals(r * 1000L, cursor.getCoveredLong128Hi(23));
            Assert.assertEquals(0L, cursor.getCoveredLong256_0(24));
            Assert.assertEquals(r, cursor.getCoveredLong256_1(24));
            Assert.assertEquals(r * 2L, cursor.getCoveredLong256_2(24));
            Assert.assertEquals(r * 3L, cursor.getCoveredLong256_3(24));
        }
        Assert.assertEquals(r % 5 == 0 ? SymbolTable.VALUE_IS_NULL : (r % 19), cursor.getCoveredInt(25));

        final Utf8Sequence vc = cursor.getCoveredVarcharA(26);
        if (r % 5 == 0) {
            Assert.assertNull(vc);
        } else if (r % 5 == 1) {
            Assert.assertNotNull(vc);
            Assert.assertEquals(0, vc.size());
        } else if (r % 5 == 2) {
            Assert.assertEquals("in" + r, vc.toString());
        } else if (r % 5 == 3) {
            Assert.assertEquals("emoji_\uD83D\uDE80_" + r, vc.toString());
        } else {
            Assert.assertEquals("non_inlined_varchar_value_" + r, vc.toString());
        }

        final CharSequence st = cursor.getCoveredStrA(27);
        if (r % 4 == 0) {
            Assert.assertNull(st);
        } else if (r % 4 == 1) {
            Assert.assertEquals("", st.toString());
        } else {
            Assert.assertEquals("str_val_" + r, st.toString());
        }

        final BinarySequence bin = cursor.getCoveredBin(28);
        if (r % 4 == 0) {
            Assert.assertNull(bin);
        } else if (r % 4 == 1) {
            Assert.assertNotNull(bin);
            Assert.assertEquals(0L, bin.length());
        } else {
            Assert.assertNotNull(bin);
            Assert.assertEquals(Long.BYTES, bin.length());
            Assert.assertEquals(r * 73L, readBinaryLong(bin));
        }

        final ArrayView av = cursor.getCoveredArray(29, arrType);
        if (r % 5 == 0) {
            Assert.assertTrue(av.isNull());
        } else {
            Assert.assertFalse(av.isNull());
            Assert.assertEquals(2, av.getDimLen(0));
            Assert.assertEquals(r * 2.0, av.getDouble(0), 0.0);
            Assert.assertEquals(r * -0.5, av.getDouble(1), 0.0);
        }
    }

    private static void writeFileFromMem(FilesFacade ff, LPSZ path, MemoryCARW mem) {
        final long fd = ff.openRW(path, CairoConfiguration.O_NONE);
        Assert.assertTrue("failed to create file: " + path, fd >= 0);
        try {
            final long len = mem.getAppendOffset();
            if (len > 0) {
                Assert.assertEquals(len, ff.write(fd, mem.addressOf(0), len, 0));
            }
        } finally {
            ff.close(fd);
        }
    }

    private void runCopy(String sql) throws Exception {
        try (CopyImportRequestJob job = new CopyImportRequestJob(engine, 2)) {
            try (
                    RecordCursorFactory factory = select(sql);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue(cursor.hasNext());
                Assert.assertNotNull(cursor.getRecord().getStrA(0));
            }
            job.drain(0);
        }
    }
}
