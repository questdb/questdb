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

package io.questdb.test.cairo.o3;

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnPurgeJob;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.O3ParquetCounters;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.idx.PostingIndexChainEntry;
import io.questdb.cairo.idx.PostingIndexChainWriter;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.vm.MemoryCMARWImpl;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.datetime.microtime.MicrosecondClockImpl;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Exhaustive tests for Bulk-Write Path 4 ({@code O3PartitionJob} Parquet covering index
 * single-pass and zero-decode build):
 * <ul>
 *   <li>Fix 4A ({@code writeFreshParquetFromO3}): 0x Parquet decode, 0 temp {@code .d}/{@code .i}
 *       files, single-shot dense build directly from sorted O3 buffers (including WAL rebased aux
 *       and de-strided designated timestamp), full O3 worker parallelism, and
 *       {@code POSTING_INDEX_PUBLISHED}.</li>
 *   <li>Fix 4B ({@code processParquetPartition0} / {@code updateParquetIndexes}): 1x shared
 *       Parquet decode per row group across all indexed + covered columns, 0 temp files, exact
 *       post-commit {@code columnNameTxn} (including covering another indexed SYMBOL column),
 *       non-contiguous {@code indexRowMap} gaps on in-place updates, schema evolution rewrites,
 *       and {@code POSTING_INDEX_PUBLISHED}.</li>
 * </ul>
 */
public class O3ParquetCoveringSinglePassIndexTest extends AbstractCairoTest {
    private static final String RESEAL_LOG_MARKER = "resealing parquet covering index";

    @Test
    public void testCommitModeAdaptivePersistenceAcrossRestart() throws Exception {
        assertCommitModePersistence("adaptive");
    }

    @Test
    public void testCommitModeAsyncPersistenceAcrossRestart() throws Exception {
        assertCommitModePersistence("async");
    }

    @Test
    public void testCommitModeNoSyncPersistenceAcrossRestart() throws Exception {
        assertCommitModePersistence("nosync");
    }

    @Test
    public void testCommitModeSyncPersistenceAcrossRestart() throws Exception {
        assertCommitModePersistence("sync");
    }

    @Test
    public void testFaultInjectionProcessParquetInPlacePc0ZeroLeaks() throws Exception {
        assertFaultInjectionProcessParquet(false, "sym.pc0");
    }

    @Test
    public void testFaultInjectionProcessParquetInPlacePciZeroLeaks() throws Exception {
        assertFaultInjectionProcessParquet(false, "sym.pci");
    }

    @Test
    public void testFaultInjectionProcessParquetRewritePc0ZeroLeaks() throws Exception {
        assertFaultInjectionProcessParquet(true, "sym.pc0");
    }

    @Test
    public void testFaultInjectionProcessParquetRewritePciZeroLeaks() throws Exception {
        assertFaultInjectionProcessParquet(true, "sym.pci");
    }

    @Test
    public void testFaultInjectionWriteFreshParquetPc0ZeroLeaks() throws Exception {
        assertFaultInjectionWriteFreshParquet("sym.pc0");
    }

    @Test
    public void testFaultInjectionWriteFreshParquetPciZeroLeaks() throws Exception {
        assertFaultInjectionWriteFreshParquet("sym.pci");
    }

    @Test
    public void testFaultInjectionWriteFreshParquetPkZeroLeaks() throws Exception {
        assertFaultInjectionWriteFreshParquet("sym.pk");
    }

    @Test
    public void testProcessParquetInPlaceDeadRowGroupGapsSinglePass() throws Exception {
        // 16 rows -> 4 row groups of 4. Disable rewrite so O3 updates in place and leaves dead
        // row-group indexRowMap gaps.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "1.0");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, Long.MAX_VALUE);

        final AtomicBoolean trackIo = new AtomicBoolean(false);
        final AtomicInteger parquetOpenRoCount = new AtomicInteger(0);
        final AtomicInteger tempColFileOpenRwCount = new AtomicInteger(0);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (trackIo.get()
                        && Utf8s.containsAscii(name, "t_ip_cov")
                        && Utf8s.endsWithAscii(name, TableUtils.PARQUET_PARTITION_NAME)) {
                    parquetOpenRoCount.incrementAndGet();
                }
                return super.openRO(name);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                if (trackIo.get()
                        && Utf8s.containsAscii(name, "t_ip_cov")
                        && Utf8s.containsAscii(name, "2024-02-01")
                        && (Utf8s.endsWithAscii(name, ".d") || Utf8s.endsWithAscii(name, ".i")
                        || Utf8s.containsAscii(name, ".d.") || Utf8s.containsAscii(name, ".i."))) {
                    tempColFileOpenRwCount.incrementAndGet();
                }
                return super.openRW(name, opts);
            }
        };

        final LogCapture capture = new LogCapture();
        capture.start();
        try {
            assertMemoryLeak(ff, () -> {
                // Coexistence of ALL 4 index types in one table, PLUS covering another indexed
                // SYMBOL column (sym_bmp), an inlined-only VARCHAR (vc_inline, dataPtr==0 && auxPtr!=0),
                // and an all-NULL row-group column (v_sparse)!
                execute("""
                        CREATE TABLE t_ip_cov (
                            ts TIMESTAMP,
                            sym_bmp SYMBOL INDEX,
                            sym_p SYMBOL INDEX TYPE POSTING INCLUDE (ts, sym_bmp, v_long, vc_mix, vc_inline, v_sparse),
                            sym_pd SYMBOL INDEX TYPE POSTING_DELTA INCLUDE (v_long, vc_inline),
                            sym_pef SYMBOL INDEX TYPE POSTING_EF INCLUDE (ts, sym_bmp, vc_mix),
                            v_long LONG,
                            vc_mix VARCHAR,
                            vc_inline VARCHAR,
                            v_sparse DOUBLE
                        ) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL
                        """);
                execute("""
                        CREATE TABLE t_ip_ref (
                            ts TIMESTAMP,
                            sym_bmp SYMBOL,
                            sym_p SYMBOL,
                            sym_pd SYMBOL,
                            sym_pef SYMBOL,
                            v_long LONG,
                            vc_mix VARCHAR,
                            vc_inline VARCHAR,
                            v_sparse DOUBLE
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL
                        """);

                // 16 rows in 2024-02-01 (4 row groups of 4: hours 0..3, 4..7, 8..11, 12..15).
                // Row groups 0 and 1 have v_sparse all-NULL (chunk dataPtr == 0, size == 0);
                // row groups 2 and 3 have non-NULL v_sparse.
                // vc_inline has ONLY short <= 6B strings or NULL (dataPtr == 0, auxPtr != 0)!
                final String initSql = """
                        SELECT
                            dateadd('h', (x - 1)::INT, '2024-02-01T00:00:00.000000Z'::TIMESTAMP),
                            CASE WHEN x % 6 = 0 THEN NULL ELSE 'B' || (x % 3) END,
                            CASE WHEN x % 7 = 0 THEN NULL ELSE 'P' || (x % 3) END,
                            'D' || (x % 2),
                            'E' || (x % 3),
                            CASE WHEN x % 5 = 0 THEN NULL ELSE x * 10L END,
                            CASE WHEN x % 4 = 0 THEN NULL WHEN x % 4 = 1 THEN '' WHEN x % 4 = 2 THEN 's' || x ELSE 'non_inlined_utf8_\u2603_' || x END,
                            CASE WHEN x % 3 = 0 THEN NULL ELSE 'in' || (x % 9) END,
                            CASE WHEN x <= 8 THEN NULL ELSE x * 2.5 END
                        FROM long_sequence(16)
                        """;
                execute("INSERT INTO t_ip_cov " + initSql);
                execute("INSERT INTO t_ip_ref " + initSql);
                drainWalQueue();

                // Wave 1: O3 insert ONLY into row group 1 (hours 4..7).
                // Row group 0 stays at [0..3], row group 1 ([4..7]) becomes a DEAD GAP,
                // row groups 2 & 3 stay at [8..15], and the merged row group lands at [16..].
                final long inPlaceBefore = O3ParquetCounters.getInPlaceCount();
                parquetOpenRoCount.set(0);
                tempColFileOpenRwCount.set(0);
                trackIo.set(true);

                final String o3Wave1 = """
                        VALUES
                        ('2024-02-01T04:30:00.000000Z', 'B1', 'P0', 'D1', 'E2', 5001L, 'o3_long_payload_wave_one_1', 'w1a', 11.25),
                        ('2024-02-01T05:45:00.000000Z', 'B2', 'P1', 'D0', 'E0', 5002L, '', 'w1b', NULL),
                        ('2024-02-01T06:15:00.000000Z', NULL, NULL, 'D1', 'E1', NULL, NULL, NULL, 33.75)
                        """;
                execute("INSERT INTO t_ip_cov " + o3Wave1);
                drainWalQueue();
                trackIo.set(false);

                Assert.assertTrue("O3 wave 1 must update parquet in place", O3ParquetCounters.getInPlaceCount() > inPlaceBefore);
                // processParquetPartition0 opens data.parquet ONCE for the pre-merge file and ONCE
                // inside updateParquetIndexes for the updated file (shared across ALL 4 indexes).
                Assert.assertEquals(
                        "processParquetPartition0 must open data.parquet exactly twice (1 merge + 1 shared index pass across all 4 indexes)",
                        2,
                        parquetOpenRoCount.get()
                );
                Assert.assertEquals("zero temp .d/.i scratch files must be created", 0, tempColFileOpenRwCount.get());

                // Wave 2: second in-place O3 hitting row group 2 (hours 8..11) -> compounds indexRowMap gaps.
                final long inPlaceBefore2 = O3ParquetCounters.getInPlaceCount();
                final String o3Wave2 = """
                        VALUES
                        ('2024-02-01T09:30:00.000000Z', 'B0', 'P2', 'D0', 'E1', 6001L, 'wave2_str_payload_long', 'w2a', 99.5),
                        ('2024-02-01T10:15:00.000000Z', 'B1', 'P0', 'D1', 'E2', 6002L, 'x', 'w2b', NULL)
                        """;
                execute("INSERT INTO t_ip_cov " + o3Wave2);
                drainWalQueue();
                Assert.assertTrue("O3 wave 2 must update parquet in place", O3ParquetCounters.getInPlaceCount() > inPlaceBefore2);

                execute("INSERT INTO t_ip_ref " + o3Wave1);
                execute("INSERT INTO t_ip_ref " + o3Wave2);
                drainWalQueue();

                capture.drain();
                capture.assertNotLogged(RESEAL_LOG_MARKER);

                // Verify covering plans for all 3 covering posting indexes.
                assertQuery("SELECT ts, sym_bmp, v_long, vc_mix, vc_inline, v_sparse FROM t_ip_cov WHERE sym_p = 'P0' ORDER BY ts")
                        .noLeakCheck()
                        .withBatchPlanContaining("Index Scan", "covering index: sym_p")
                        .assertsPlanContaining("CoveringIndex on: sym_p");
                assertQuery("SELECT v_long, vc_inline FROM t_ip_cov WHERE sym_pd = 'D1' ORDER BY v_long")
                        .noLeakCheck()
                        .withBatchPlanContaining("Index Scan", "covering index: sym_pd")
                        .assertsPlanContaining("CoveringIndex on: sym_pd");
                assertQuery("SELECT ts, sym_bmp, vc_mix FROM t_ip_cov WHERE sym_pef = 'E2' ORDER BY ts")
                        .noLeakCheck()
                        .withBatchPlanContaining("Index Scan", "covering index: sym_pef")
                        .assertsPlanContaining("CoveringIndex on: sym_pef");

                // Verify results before and after simulated restart.
                for (int pass = 0; pass < 2; pass++) {
                    if (pass == 1) {
                        engine.releaseAllReaders();
                        engine.releaseAllWriters();
                    }
                    for (String cond : new String[]{"sym_p = 'P0'", "sym_p = 'P1'", "sym_p = 'P2'", "sym_p IS NULL", "sym_p IN ('P0', 'P2')"}) {
                        assertSqlCursors(
                                "SELECT ts, sym_bmp, v_long, vc_mix, vc_inline, v_sparse FROM t_ip_ref WHERE " + cond + " ORDER BY ts, v_long",
                                "SELECT ts, sym_bmp, v_long, vc_mix, vc_inline, v_sparse FROM t_ip_cov WHERE " + cond + " ORDER BY ts, v_long"
                        );
                    }
                    for (String cond : new String[]{"sym_pd = 'D0'", "sym_pd = 'D1'"}) {
                        assertSqlCursors(
                                "SELECT v_long, vc_inline FROM t_ip_ref WHERE " + cond + " ORDER BY v_long, vc_inline",
                                "SELECT v_long, vc_inline FROM t_ip_cov WHERE " + cond + " ORDER BY v_long, vc_inline"
                        );
                    }
                    for (String cond : new String[]{"sym_pef = 'E0'", "sym_pef = 'E1'", "sym_pef = 'E2'"}) {
                        assertSqlCursors(
                                "SELECT ts, sym_bmp, vc_mix FROM t_ip_ref WHERE " + cond + " ORDER BY ts, vc_mix",
                                "SELECT ts, sym_bmp, vc_mix FROM t_ip_cov WHERE " + cond + " ORDER BY ts, vc_mix"
                        );
                    }
                    for (String cond : new String[]{"sym_bmp = 'B0'", "sym_bmp = 'B1'", "sym_bmp = 'B2'", "sym_bmp IS NULL"}) {
                        assertSqlCursors(
                                "SELECT ts, sym_bmp, v_long FROM t_ip_ref WHERE " + cond + " ORDER BY ts, v_long",
                                "SELECT ts, sym_bmp, v_long FROM t_ip_cov WHERE " + cond + " ORDER BY ts, v_long"
                        );
                    }
                }

                assertPartitionDirHasNoTempFiles("t_ip_cov");
                assertSingleLivePostingVersion("t_ip_cov", "sym_p", 0, 6);
                assertSingleLivePostingVersion("t_ip_cov", "sym_pd", 0, 2);
                assertSingleLivePostingVersion("t_ip_cov", "sym_pef", 0, 3);
            });
        } finally {
            capture.stop();
        }
    }

    @Test
    public void testProcessParquetRewriteSchemaEvolutionAddDropRenameAlterType() throws Exception {
        // Tiny spill budget forces multi-gen spill + seal + prune through PostingSidecarSource
        // with non-default columnNameTxns (>= 0).
        setProperty(PropertyKey.CAIRO_POSTING_INDEX_INDEXER_SPILL_BYTES_MAX, 256);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 16);

        final AtomicBoolean trackO3RewriteIo = new AtomicBoolean(false);
        final AtomicInteger tempColFileOpenRwCount = new AtomicInteger(0);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (trackO3RewriteIo.get()
                        && Utf8s.containsAscii(name, "t_rw_ev")
                        && Utf8s.containsAscii(name, "2024-04-01")
                        && (Utf8s.endsWithAscii(name, ".d") || Utf8s.endsWithAscii(name, ".i")
                        || Utf8s.containsAscii(name, ".d.") || Utf8s.containsAscii(name, ".i."))) {
                    tempColFileOpenRwCount.incrementAndGet();
                }
                return super.openRW(name, opts);
            }
        };

        final LogCapture capture = new LogCapture();
        capture.start();
        try {
            assertMemoryLeak(ff, () -> {
                execute("""
                        CREATE TABLE t_rw_ev (
                            ts TIMESTAMP,
                            sym SYMBOL,
                            s_cov SYMBOL INDEX,
                            c_drop INT,
                            c_ren LONG,
                            c_int_long INT,
                            c_int_vc INT
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL
                        """);
                execute("""
                        CREATE TABLE t_rw_ref (
                            ts TIMESTAMP,
                            sym SYMBOL,
                            s_cov SYMBOL,
                            c_drop INT,
                            c_ren LONG,
                            c_int_long INT,
                            c_int_vc INT
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL
                        """);

                final String initSql = """
                        SELECT
                            dateadd('m', x::INT, '2024-04-01T00:00:00.000000Z'::TIMESTAMP),
                            'A' || (x % 4),
                            'C' || (x % 3),
                            x::INT,
                            x * 10L,
                            x::INT,
                            x::INT
                        FROM long_sequence(64)
                        """;
                execute("INSERT INTO t_rw_ev " + initSql);
                execute("INSERT INTO t_rw_ref " + initSql);
                drainWalQueue();

                // Convert day 1 to Parquet before schema evolution.
                execute("ALTER TABLE t_rw_ev CONVERT PARTITION TO PARQUET LIST '2024-04-01'");
                drainWalQueue();

                // Evolve schema:
                // 1) ALTER COLUMN TYPE (lazy on existing parquet)
                execute("ALTER TABLE t_rw_ev ALTER COLUMN c_int_long TYPE LONG");
                execute("ALTER TABLE t_rw_ev ALTER COLUMN c_int_vc TYPE VARCHAR");
                execute("ALTER TABLE t_rw_ref ALTER COLUMN c_int_long TYPE LONG");
                execute("ALTER TABLE t_rw_ref ALTER COLUMN c_int_vc TYPE VARCHAR");
                // 2) RENAME COLUMN (gives columnNameTxn >= 0)
                execute("ALTER TABLE t_rw_ev RENAME COLUMN c_ren TO c_renamed");
                execute("ALTER TABLE t_rw_ref RENAME COLUMN c_ren TO c_renamed");
                // 3) ADD COLUMN (gives columnNameTxn >= 0, missing from existing parquet)
                execute("ALTER TABLE t_rw_ev ADD COLUMN c_added VARCHAR");
                execute("ALTER TABLE t_rw_ref ADD COLUMN c_added VARCHAR");
                drainWalQueue();

                // 4) Add covering POSTING_DELTA index including converted, renamed, added,
                //    to-be-dropped, designated ts, and another indexed SYMBOL column!
                execute("ALTER TABLE t_rw_ev ALTER COLUMN sym ADD INDEX TYPE POSTING_DELTA INCLUDE (ts, s_cov, c_drop, c_renamed, c_int_long, c_int_vc, c_added)");
                drainWalQueue();

                // 5) DROP COLUMN c_drop -> tombstoned -1 slot inside INCLUDE list!
                execute("ALTER TABLE t_rw_ev DROP COLUMN c_drop");
                execute("ALTER TABLE t_rw_ref DROP COLUMN c_drop");
                drainWalQueue();

                // O3 into the evolved Parquet partition forces a rewrite (hasSchemaChange == true),
                // materializing converted types, adding c_added, dropping c_drop, and rebuilding
                // all indexes in ONE shared decode pass!
                final long rewritesBefore = O3ParquetCounters.getRewriteCount();
                final String o3Sql = """
                        VALUES
                        ('2024-04-01T00:05:30.000000Z', 'A0', 'C1', 9001L, 100001L, '901', 'added_val_1'),
                        ('2024-04-01T00:35:30.000000Z', 'A2', 'C2', 9002L, 100002L, '902', 'added_long_utf8_\u2603_val_2'),
                        ('2024-04-01T00:45:30.000000Z', NULL, NULL, NULL, NULL, NULL, NULL)
                        """;
                tempColFileOpenRwCount.set(0);
                trackO3RewriteIo.set(true);
                execute("INSERT INTO t_rw_ev " + o3Sql);
                drainWalQueue();
                trackO3RewriteIo.set(false);
                execute("INSERT INTO t_rw_ref " + o3Sql);
                drainWalQueue();

                Assert.assertTrue("schema-evolved O3 must trigger parquet rewrite", O3ParquetCounters.getRewriteCount() > rewritesBefore);
                Assert.assertEquals("zero temp .d/.i scratch files must be opened during O3 rewrite", 0, tempColFileOpenRwCount.get());
                capture.drain();
                capture.assertNotLogged(RESEAL_LOG_MARKER);

                assertQuery("SELECT ts, s_cov, c_renamed, c_int_long, c_int_vc, c_added FROM t_rw_ev WHERE sym = 'A0' ORDER BY ts")
                        .noLeakCheck()
                        .withBatchPlanContaining("Index Scan", "covering index: sym")
                        .assertsPlanContaining("CoveringIndex on: sym");

                for (int pass = 0; pass < 2; pass++) {
                    if (pass == 1) {
                        engine.releaseAllReaders();
                        engine.releaseAllWriters();
                    }
                    for (String cond : new String[]{"sym = 'A0'", "sym = 'A1'", "sym = 'A2'", "sym = 'A3'", "sym IS NULL"}) {
                        assertSqlCursors(
                                "SELECT ts, s_cov, c_renamed, c_int_long, c_int_vc, c_added FROM t_rw_ref WHERE " + cond + " ORDER BY ts, c_renamed",
                                "SELECT ts, s_cov, c_renamed, c_int_long, c_int_vc, c_added FROM t_rw_ev WHERE " + cond + " ORDER BY ts, c_renamed"
                        );
                    }
                }

                assertPartitionDirHasNoTempFiles("t_rw_ev");
                // 6 live covering slots (ts, s_cov, c_renamed, c_int_long, c_int_vc, c_added); c_drop is tombstoned (-1).
                assertSingleLivePostingVersion("t_rw_ev", "sym", 0, 6);
            });
        } finally {
            capture.stop();
        }
    }

    @Test
    public void testProcessParquetSingleRowGroupRewriteUsesCommitDenseNoSealRotation() throws Exception {
        // Default rowGroupSize (262144) puts all rows in a single contiguous row group:
        // updateParquetIndexes takes the single-shot dense fast path (PartitionIndexStreamBuilder.buildSingleBatch):
        // - non-covering POSTING (sym_plain): commitDense() stays at sealTxn == 0 with no .pv.1;
        // - covering POSTING (sym): commitDense() writes dense gen-0 directly (zero raw .pc*.*.0
        //   write amp), then rebuildSidecars() rotates to sealTxn == 1 and immediately prunes .pv.0.
        node1.setProperty(PropertyKey.CAIRO_POSTING_INDEX_AUTO_INCLUDE_TIMESTAMP, false);
        final AtomicBoolean trackRewriteIo = new AtomicBoolean(false);
        final AtomicInteger rawGen0SidecarOpens = new AtomicInteger(0);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (trackRewriteIo.get()
                        && Utf8s.containsAscii(name, "t_single_rg")
                        && Utf8s.containsAscii(name, "sym.pc")
                        && !Utf8s.containsAscii(name, "sym.pci")
                        && Utf8s.endsWithAscii(name, ".0")) {
                    rawGen0SidecarOpens.incrementAndGet();
                }
                return super.openRW(name, opts);
            }
        };

        final LogCapture capture = new LogCapture();
        capture.start();
        try {
            assertMemoryLeak(ff, () -> {
                execute("""
                        CREATE TABLE t_single_rg (
                            ts TIMESTAMP,
                            sym_plain SYMBOL INDEX TYPE POSTING,
                            sym SYMBOL INDEX TYPE POSTING INCLUDE (ts, v, tag),
                            v DOUBLE,
                            tag VARCHAR
                        ) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL
                        """);
                execute("""
                        CREATE TABLE t_single_rg_ref (
                            ts TIMESTAMP,
                            sym_plain SYMBOL,
                            sym SYMBOL,
                            v DOUBLE,
                            tag VARCHAR
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL
                        """);

                final String initSql = """
                        SELECT
                            dateadd('s', x::INT, '2024-07-01T00:00:00.000000Z'::TIMESTAMP),
                            'P' || (x % 3),
                            'K' || (x % 5),
                            x * 1.25,
                            'tag_' || x
                        FROM long_sequence(200)
                        """;
                execute("INSERT INTO t_single_rg " + initSql);
                execute("INSERT INTO t_single_rg_ref " + initSql);
                drainWalQueue();

                // Single-RG partition always rewrites on O3.
                final long rewritesBefore = O3ParquetCounters.getRewriteCount();
                final String o3Sql = """
                        VALUES
                        ('2024-07-01T00:00:30.500000Z', 'P0', 'K0', -10.5, 'o3_tag_0'),
                        ('2024-07-01T00:01:30.500000Z', 'P2', 'K4', -20.5, 'o3_tag_4_long_payload')
                        """;
                rawGen0SidecarOpens.set(0);
                trackRewriteIo.set(true);
                execute("INSERT INTO t_single_rg " + o3Sql);
                drainWalQueue();
                trackRewriteIo.set(false);
                execute("INSERT INTO t_single_rg_ref " + o3Sql);
                drainWalQueue();

                Assert.assertTrue(O3ParquetCounters.getRewriteCount() > rewritesBefore);
                Assert.assertEquals("single-shot dense path must never open raw sealTxn=0 sidecar files", 0, rawGen0SidecarOpens.get());
                capture.drain();
                capture.assertNotLogged(RESEAL_LOG_MARKER);

                engine.releaseAllWriters();
                final TableToken token = engine.verifyTableName("t_single_rg");
                final long partitionTs;
                final long partitionNameTxn;
                try (TableReader reader = engine.getReader(token)) {
                    partitionTs = reader.getTxFile().getPartitionTimestampByIndex(0);
                    partitionNameTxn = reader.getTxFile().getPartitionNameTxn(0);
                }
                final FilesFacade rawFf = configuration.getFilesFacade();
                try (Path p = new Path()) {
                    p.of(configuration.getDbRoot()).concat(token);
                    TableUtils.setPathForNativePartition(p, ColumnType.TIMESTAMP, PartitionBy.DAY, partitionTs, partitionNameTxn);
                    final int plen = p.size();

                    // Non-covering POSTING stays at sealTxn=0 via commitDense() with no rotated .pv.1.
                    final LPSZ plainKeyFile = PostingIndexUtils.keyFileName(p.trimTo(plen), "sym_plain", TableUtils.COLUMN_NAME_TXN_NONE);
                    final long plainFileSize = rawFf.length(plainKeyFile);
                    Assert.assertTrue(plainFileSize > 0);
                    try (MemoryCMARWImpl mem = new MemoryCMARWImpl(rawFf, plainKeyFile, rawFf.getPageSize(), plainFileSize, MemoryTag.MMAP_DEFAULT, 0)) {
                        final PostingIndexChainWriter chain = new PostingIndexChainWriter();
                        chain.openExisting(mem);
                        Assert.assertTrue(chain.hasHead());
                        final PostingIndexChainEntry.Snapshot head = new PostingIndexChainEntry.Snapshot();
                        chain.loadHeadEntry(mem, head);
                        Assert.assertEquals("non-covering single dense gen expected", 1, head.genCount);
                        Assert.assertEquals("non-covering single-shot dense path must not rotate sealTxn", 0L, head.sealTxn);
                    }
                    Assert.assertTrue(
                            "non-covering .pv.0 must exist",
                            rawFf.exists(PostingIndexUtils.valueFileName(p.trimTo(plen), "sym_plain", TableUtils.COLUMN_NAME_TXN_NONE, 0L))
                    );
                    Assert.assertFalse(
                            "non-covering rotated .pv.1 must not exist",
                            rawFf.exists(PostingIndexUtils.valueFileName(p.trimTo(plen), "sym_plain", TableUtils.COLUMN_NAME_TXN_NONE, 1L))
                    );

                    // Covering POSTING builds dense gen-0 then rebuildSidecars() rotates to sealTxn=1 and prunes .pv.0.
                    final LPSZ covKeyFile = PostingIndexUtils.keyFileName(p.trimTo(plen), "sym", TableUtils.COLUMN_NAME_TXN_NONE);
                    final long covFileSize = rawFf.length(covKeyFile);
                    Assert.assertTrue(covFileSize > 0);
                    try (MemoryCMARWImpl mem = new MemoryCMARWImpl(rawFf, covKeyFile, rawFf.getPageSize(), covFileSize, MemoryTag.MMAP_DEFAULT, 0)) {
                        final PostingIndexChainWriter chain = new PostingIndexChainWriter();
                        chain.openExisting(mem);
                        Assert.assertTrue(chain.hasHead());
                        final PostingIndexChainEntry.Snapshot head = new PostingIndexChainEntry.Snapshot();
                        chain.loadHeadEntry(mem, head);
                        Assert.assertEquals("covering single dense gen expected", 1, head.genCount);
                        Assert.assertEquals("covering single-shot rebuildSidecars lands at sealTxn=1", 1L, head.sealTxn);
                    }
                    Assert.assertFalse(
                            "superseded covering .pv.0 must be pruned immediately",
                            rawFf.exists(PostingIndexUtils.valueFileName(p.trimTo(plen), "sym", TableUtils.COLUMN_NAME_TXN_NONE, 0L))
                    );
                    Assert.assertTrue(
                            "live covering .pv.1 must exist",
                            rawFf.exists(PostingIndexUtils.valueFileName(p.trimTo(plen), "sym", TableUtils.COLUMN_NAME_TXN_NONE, 1L))
                    );
                }

                for (String k : new String[]{"K0", "K1", "K2", "K3", "K4"}) {
                    assertSqlCursors(
                            "SELECT ts, sym, v, tag FROM t_single_rg_ref WHERE sym = '" + k + "' ORDER BY ts",
                            "SELECT ts, sym, v, tag FROM t_single_rg WHERE sym = '" + k + "' ORDER BY ts"
                    );
                }
                for (String p : new String[]{"P0", "P1", "P2"}) {
                    assertSqlCursors(
                            "SELECT ts, sym_plain, v FROM t_single_rg_ref WHERE sym_plain = '" + p + "' ORDER BY ts",
                            "SELECT ts, sym_plain, v FROM t_single_rg WHERE sym_plain = '" + p + "' ORDER BY ts"
                    );
                }
                assertPartitionDirHasNoTempFiles("t_single_rg");
                assertSingleLivePostingVersion("t_single_rg", "sym", 0, 3);
            });
        } finally {
            capture.stop();
        }
    }

    @Test
    public void testTxnAtSealSnapshotIsolationInPlaceAndRewrite() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "1.0");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, Long.MAX_VALUE);
        setProperty(PropertyKey.CAIRO_SQL_COLUMN_PURGE_RETRY_DELAY, 1);
        setCurrentMicros(MicrosecondClockImpl.INSTANCE.getTicks());

        try {
            assertMemoryLeak(() -> {
                try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                    execute("""
                            CREATE TABLE t_iso (
                                ts TIMESTAMP,
                                sym_other SYMBOL INDEX,
                                sym SYMBOL INDEX TYPE POSTING INCLUDE (ts, v, tag, sym_other),
                                v LONG,
                                tag VARCHAR
                            ) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL
                            """);
                    execute("""
                            CREATE TABLE t_iso_ref (
                                ts TIMESTAMP,
                                sym_other SYMBOL,
                                sym SYMBOL,
                                v LONG,
                                tag VARCHAR
                            ) TIMESTAMP(ts) PARTITION BY DAY WAL
                            """);

                    final String initSql = """
                            SELECT
                                dateadd('h', (x - 1)::INT, '2024-08-01T00:00:00.000000Z'::TIMESTAMP),
                                'O' || (x % 2),
                                'S' || (x % 3),
                                x * 10L,
                                't0_' || x
                            FROM long_sequence(16)
                            """;
                    execute("INSERT INTO t_iso " + initSql);
                    execute("INSERT INTO t_iso_ref " + initSql);
                    drainWalQueue();

                    final String query = "SELECT ts, sym, v, tag, sym_other FROM t_iso WHERE sym = 'S1' ORDER BY ts";
                    final String expectedT0 = queryToString(query);

                    // Phase 1: Pin a cursor at T0 BEFORE committing in-place O3 at T1.
                    final StringSink pinnedT0 = new StringSink();
                    try (
                            RecordCursorFactory factory = select(query);
                            RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                    ) {
                        CursorPrinter.println(factory.getMetadata(), pinnedT0);

                        final long inPlaceBefore = O3ParquetCounters.getInPlaceCount();
                        final String o3Sql = """
                                VALUES
                                ('2024-08-01T04:30:00.000000Z', 'O1', 'S1', 9001L, 't1_new_row'),
                                ('2024-08-01T05:30:00.000000Z', 'O0', 'S1', 9002L, 't1_new_row_long_value')
                                """;
                        execute("INSERT INTO t_iso " + o3Sql);
                        execute("INSERT INTO t_iso_ref " + o3Sql);
                        drainWalQueue();
                        Assert.assertTrue(O3ParquetCounters.getInPlaceCount() > inPlaceBefore);

                        // Fresh reader at T1 sees new rows via covering scan.
                        assertSqlCursors(
                                "SELECT ts, sym, v, tag, sym_other FROM t_iso_ref WHERE sym = 'S1' ORDER BY ts",
                                query
                        );

                        // Pinned cursor at T0 must STILL see ONLY pre-commit T0 covering rows.
                        final Record record = cursor.getRecord();
                        while (cursor.hasNext()) {
                            CursorPrinter.println(record, factory.getMetadata(), pinnedT0);
                        }
                        TestUtils.assertEquals(expectedT0, pinnedT0);
                    }

                    // Once pinned cursor is closed, purge job cleans up superseded version cleanly.
                    setCurrentMicros(MicrosecondClockImpl.INSTANCE.getTicks() + 10_000_000L);
                    purgeJob.run();
                    assertPartitionDirHasNoTempFiles("t_iso");
                    assertSingleLivePostingVersion("t_iso", "sym", 0, 4);

                    // Phase 2: Pin a cursor at T1 BEFORE committing a rewrite O3 at T2 (triggered by ADD COLUMN).
                    final String expectedT1 = queryToString(query);
                    final StringSink pinnedT1 = new StringSink();
                    try (
                            RecordCursorFactory factory = select(query);
                            RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                    ) {
                        CursorPrinter.println(factory.getMetadata(), pinnedT1);

                        execute("ALTER TABLE t_iso ADD COLUMN note VARCHAR");
                        execute("ALTER TABLE t_iso_ref ADD COLUMN note VARCHAR");
                        final long rewritesBefore = O3ParquetCounters.getRewriteCount();
                        final String o3RewriteSql = """
                                VALUES
                                ('2024-08-01T08:30:00.000000Z', 'O1', 'S1', 9501L, 't2_rewrite_row', 'n1')
                                """;
                        execute("INSERT INTO t_iso " + o3RewriteSql);
                        execute("INSERT INTO t_iso_ref " + o3RewriteSql);
                        drainWalQueue();
                        Assert.assertTrue(O3ParquetCounters.getRewriteCount() > rewritesBefore);

                        // Fresh reader at T2 sees T2 rows.
                        assertSqlCursors(
                                "SELECT ts, sym, v, tag, sym_other FROM t_iso_ref WHERE sym = 'S1' ORDER BY ts",
                                query
                        );

                        // Pinned cursor at T1 must STILL see ONLY T1 rows.
                        final Record record = cursor.getRecord();
                        while (cursor.hasNext()) {
                            CursorPrinter.println(record, factory.getMetadata(), pinnedT1);
                        }
                        TestUtils.assertEquals(expectedT1, pinnedT1);
                    }

                    assertPartitionDirHasNoTempFiles("t_iso");
                    assertSingleLivePostingVersion("t_iso", "sym", 0, 4);
                }
            });
        } finally {
            setCurrentMicros(-1);
        }
    }

    @Test
    public void testWriteFreshParquetAllTypesZeroDecodeAndNoTempFiles() throws Exception {
        final AtomicBoolean trackFreshIo = new AtomicBoolean(false);
        final AtomicInteger parquetOpenRoCount = new AtomicInteger(0);
        final AtomicInteger tempColFileOpenRwCount = new AtomicInteger(0);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (trackFreshIo.get()
                        && Utf8s.containsAscii(name, "t_fresh_all")
                        && Utf8s.endsWithAscii(name, TableUtils.PARQUET_PARTITION_NAME)) {
                    parquetOpenRoCount.incrementAndGet();
                }
                return super.openRO(name);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                if (trackFreshIo.get()
                        && Utf8s.containsAscii(name, "t_fresh_all")
                        && Utf8s.containsAscii(name, "2024-01-")
                        && (Utf8s.endsWithAscii(name, ".d") || Utf8s.endsWithAscii(name, ".i")
                        || Utf8s.containsAscii(name, ".d.") || Utf8s.containsAscii(name, ".i."))) {
                    tempColFileOpenRwCount.incrementAndGet();
                }
                return super.openRW(name, opts);
            }
        };

        final LogCapture capture = new LogCapture();
        capture.start();
        try {
            assertMemoryLeak(ff, () -> {
                execute("""
                        CREATE TABLE t_fresh_all (
                            ts TIMESTAMP,
                            sym_bmp SYMBOL INDEX,
                            sym_p SYMBOL INDEX TYPE POSTING INCLUDE (
                                ts, c_bool, c_byte, c_short, c_char, c_int, c_float, c_long, c_double,
                                c_date, c_ts_ns, c_uuid, c_ip, c_l256, c_geo1, c_geo3, c_geo6, c_geo12,
                                c_dec9, c_dec18, c_dec38, c_sym2, c_vc, c_vc_in, c_str, c_bin, c_arr
                            ),
                            sym_pd SYMBOL INDEX TYPE POSTING_DELTA INCLUDE (ts, c_long, c_vc_in),
                            sym_pef SYMBOL INDEX TYPE POSTING_EF INCLUDE (c_double, c_str, c_sym2),
                            c_bool BOOLEAN,
                            c_byte BYTE,
                            c_short SHORT,
                            c_char CHAR,
                            c_int INT,
                            c_float FLOAT,
                            c_long LONG,
                            c_double DOUBLE,
                            c_date DATE,
                            c_ts_ns TIMESTAMP_NS,
                            c_uuid UUID,
                            c_ip IPV4,
                            c_l256 LONG256,
                            c_geo1 GEOHASH(1c),
                            c_geo3 GEOHASH(3c),
                            c_geo6 GEOHASH(6c),
                            c_geo12 GEOHASH(12c),
                            c_dec9 DECIMAL(9, 2),
                            c_dec18 DECIMAL(18, 2),
                            c_dec38 DECIMAL(38, 4),
                            c_sym2 SYMBOL,
                            c_vc VARCHAR,
                            c_vc_in VARCHAR,
                            c_str STRING,
                            c_bin BINARY,
                            c_arr DOUBLE[]
                        ) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL
                        """);
                execute("""
                        CREATE TABLE t_fresh_ref (
                            ts TIMESTAMP,
                            sym_bmp SYMBOL,
                            sym_p SYMBOL,
                            sym_pd SYMBOL,
                            sym_pef SYMBOL,
                            c_bool BOOLEAN,
                            c_byte BYTE,
                            c_short SHORT,
                            c_char CHAR,
                            c_int INT,
                            c_float FLOAT,
                            c_long LONG,
                            c_double DOUBLE,
                            c_date DATE,
                            c_ts_ns TIMESTAMP_NS,
                            c_uuid UUID,
                            c_ip IPV4,
                            c_l256 LONG256,
                            c_geo1 GEOHASH(1c),
                            c_geo3 GEOHASH(3c),
                            c_geo6 GEOHASH(6c),
                            c_geo12 GEOHASH(12c),
                            c_dec9 DECIMAL(9, 2),
                            c_dec18 DECIMAL(18, 2),
                            c_dec38 DECIMAL(38, 4),
                            c_sym2 SYMBOL,
                            c_vc VARCHAR,
                            c_vc_in VARCHAR,
                            c_str STRING,
                            c_bin BINARY,
                            c_arr DOUBLE[]
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL
                        """);

                // Insert 3 days (72 rows) in ONE WAL commit so partitions 2 and 3 exercise
                // srcOooLo > 0 AND MemoryOM WAL aux rebasing, plus an out-of-order 2-day commit
                // exercising the copy+sort non-MemoryOM path with srcOooLo > 0!
                final StringBuilder values = new StringBuilder();
                for (int i = 0; i < 72; i++) {
                    if (i > 0) {
                        values.append(",\n");
                    }
                    final int day = 1 + (i / 24);
                    final int hour = i % 24;
                    final String ts = String.format("2024-01-%02dT%02d:15:00.000000Z", day, hour);
                    appendAllTypesRow(values, ts, i);
                }

                final StringBuilder oooValues = new StringBuilder();
                for (int i = 0; i < 16; i++) {
                    if (i > 0) {
                        oooValues.append(",\n");
                    }
                    final int day = (i % 2 == 0) ? 5 : 4;
                    final int hour = 23 - i;
                    final String ts = String.format("2024-01-%02dT%02d:30:00.000000Z", day, hour);
                    appendAllTypesRow(oooValues, ts, 100 + i);
                }

                trackFreshIo.set(true);
                execute("INSERT INTO t_fresh_all VALUES\n" + values);
                execute("INSERT INTO t_fresh_all VALUES\n" + oooValues);
                drainWalQueue();
                trackFreshIo.set(false);

                // Fix 4A guarantee: 0x Parquet decode, 0 temp .d/.i files, 0 reseal calls!
                Assert.assertEquals("writeFreshParquetFromO3 must perform 0x Parquet decode", 0, parquetOpenRoCount.get());
                Assert.assertEquals("writeFreshParquetFromO3 must write 0 temp .d/.i files", 0, tempColFileOpenRwCount.get());
                capture.drain();
                capture.assertNotLogged(RESEAL_LOG_MARKER);

                execute("INSERT INTO t_fresh_ref VALUES\n" + values);
                execute("INSERT INTO t_fresh_ref VALUES\n" + oooValues);
                drainWalQueue();

                final String allCols = "ts, c_bool, c_byte, c_short, c_char, c_int, c_float, c_long, c_double, "
                        + "c_date, c_ts_ns, c_uuid, c_ip, c_l256, c_geo1, c_geo3, c_geo6, c_geo12, "
                        + "c_dec9, c_dec18, c_dec38, c_sym2, c_vc, c_vc_in, c_str, c_bin, c_arr";

                assertQuery("SELECT " + allCols + " FROM t_fresh_all WHERE sym_p = 'P1' ORDER BY ts")
                        .noLeakCheck()
                        .withBatchPlanContaining("Index Scan", "covering index: sym_p")
                        .assertsPlanContaining("CoveringIndex on: sym_p");
                assertQuery("SELECT ts, c_long, c_vc_in FROM t_fresh_all WHERE sym_pd = 'D0' ORDER BY ts")
                        .noLeakCheck()
                        .withBatchPlanContaining("Index Scan", "covering index: sym_pd")
                        .assertsPlanContaining("CoveringIndex on: sym_pd");
                assertQuery("SELECT c_double, c_str, c_sym2 FROM t_fresh_all WHERE sym_pef = 'E2' ORDER BY c_double")
                        .noLeakCheck()
                        .withBatchPlanContaining("Index Scan", "covering index: sym_pef")
                        .assertsPlanContaining("CoveringIndex on: sym_pef");

                // Verify before and after restart/reopen.
                for (int pass = 0; pass < 2; pass++) {
                    if (pass == 1) {
                        engine.releaseAllReaders();
                        engine.releaseAllWriters();
                    }
                    for (String cond : new String[]{"sym_p = 'P0'", "sym_p = 'P1'", "sym_p = 'P2'", "sym_p IS NULL", "sym_p IN ('P0', 'P2')"}) {
                        assertSqlCursors(
                                "SELECT " + allCols + " FROM t_fresh_ref WHERE " + cond + " ORDER BY ts",
                                "SELECT " + allCols + " FROM t_fresh_all WHERE " + cond + " ORDER BY ts"
                        );
                    }
                    assertSqlCursors(
                            "SELECT ts, c_long, c_vc_in FROM t_fresh_ref WHERE sym_pd = 'D1' ORDER BY ts",
                            "SELECT ts, c_long, c_vc_in FROM t_fresh_all WHERE sym_pd = 'D1' ORDER BY ts"
                    );
                    assertSqlCursors(
                            "SELECT c_double, c_str, c_sym2 FROM t_fresh_ref WHERE sym_pef = 'E1' ORDER BY c_double, c_str",
                            "SELECT c_double, c_str, c_sym2 FROM t_fresh_all WHERE sym_pef = 'E1' ORDER BY c_double, c_str"
                    );
                    assertSqlCursors(
                            "SELECT ts, sym_bmp, c_long FROM t_fresh_ref WHERE sym_bmp = 'B1' ORDER BY ts",
                            "SELECT ts, sym_bmp, c_long FROM t_fresh_all WHERE sym_bmp = 'B1' ORDER BY ts"
                    );
                }

                assertPartitionDirHasNoTempFiles("t_fresh_all");
                for (int p = 0; p < 5; p++) {
                    assertSingleLivePostingVersion("t_fresh_all", "sym_p", p, 27);
                    assertSingleLivePostingVersion("t_fresh_all", "sym_pd", p, 3);
                    assertSingleLivePostingVersion("t_fresh_all", "sym_pef", p, 3);
                }
            });
        } finally {
            capture.stop();
        }
    }

    @Test
    public void testWriteFreshParquetDedupSkip() throws Exception {
        assertWriteFreshParquetDedup("SKIP");
    }

    @Test
    public void testWriteFreshParquetDedupUpsert() throws Exception {
        assertWriteFreshParquetDedup("UPSERT");
    }

    @Test
    public void testWriteFreshParquetSchemaEvolutionAddRenameDropTombstone() throws Exception {
        final AtomicBoolean trackIo = new AtomicBoolean(false);
        final AtomicInteger parquetOpenRoCount = new AtomicInteger(0);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (trackIo.get() && Utf8s.endsWithAscii(name, TableUtils.PARQUET_PARTITION_NAME)) {
                    parquetOpenRoCount.incrementAndGet();
                }
                return super.openRO(name);
            }
        };

        final LogCapture capture = new LogCapture();
        capture.start();
        try {
            assertMemoryLeak(ff, () -> {
                execute("""
                        CREATE TABLE t_fresh_ev (
                            ts TIMESTAMP,
                            sym_orig SYMBOL INDEX TYPE POSTING INCLUDE (ts, v_ren, v_drop),
                            v_ren LONG,
                            v_drop INT
                        ) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL
                        """);
                execute("""
                        CREATE TABLE t_fresh_ev_ref (
                            ts TIMESTAMP,
                            sym_orig SYMBOL,
                            v_ren LONG,
                            v_drop INT
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL
                        """);

                // Evolve schema BEFORE writing fresh Parquet partitions:
                // - RENAME indexed & covered columns (columnNameTxn >= 0)
                // - DROP covered column (tombstoned -1 slot)
                // - ADD new covered column + new indexed covering column (columnNameTxn >= 0)
                execute("ALTER TABLE t_fresh_ev RENAME COLUMN sym_orig TO sym_renamed");
                execute("ALTER TABLE t_fresh_ev RENAME COLUMN v_ren TO v_renamed");
                execute("ALTER TABLE t_fresh_ev DROP COLUMN v_drop");
                execute("ALTER TABLE t_fresh_ev ADD COLUMN v_added VARCHAR");
                execute("ALTER TABLE t_fresh_ev ADD COLUMN sym_added SYMBOL");
                execute("ALTER TABLE t_fresh_ev ALTER COLUMN sym_added ADD INDEX TYPE POSTING_DELTA INCLUDE (ts, v_renamed, v_added)");

                execute("ALTER TABLE t_fresh_ev_ref RENAME COLUMN sym_orig TO sym_renamed");
                execute("ALTER TABLE t_fresh_ev_ref RENAME COLUMN v_ren TO v_renamed");
                execute("ALTER TABLE t_fresh_ev_ref DROP COLUMN v_drop");
                execute("ALTER TABLE t_fresh_ev_ref ADD COLUMN v_added VARCHAR");
                execute("ALTER TABLE t_fresh_ev_ref ADD COLUMN sym_added SYMBOL");
                drainWalQueue();

                final String insertSql = """
                        SELECT
                            dateadd('h', (x - 1)::INT, '2024-10-01T00:00:00.000000Z'::TIMESTAMP),
                            'R' || (x % 3),
                            CASE WHEN x % 5 = 0 THEN NULL ELSE x * 100L END,
                            CASE WHEN x % 4 = 0 THEN NULL WHEN x % 4 = 1 THEN '' ELSE 'added_payload_' || x END,
                            'N' || (x % 4)
                        FROM long_sequence(48)
                        """;

                parquetOpenRoCount.set(0);
                trackIo.set(true);
                execute("INSERT INTO t_fresh_ev " + insertSql);
                drainWalQueue();
                trackIo.set(false);

                Assert.assertEquals("schema-evolved fresh parquet write must do 0x Parquet decode", 0, parquetOpenRoCount.get());
                capture.drain();
                capture.assertNotLogged(RESEAL_LOG_MARKER);

                execute("INSERT INTO t_fresh_ev_ref " + insertSql);
                drainWalQueue();

                assertQuery("SELECT ts, sym_renamed, v_renamed FROM t_fresh_ev WHERE sym_renamed = 'R1' ORDER BY ts")
                        .noLeakCheck()
                        .withBatchPlanContaining("Index Scan", "covering index: sym_renamed")
                        .assertsPlanContaining("CoveringIndex on: sym_renamed");
                assertQuery("SELECT ts, v_renamed, v_added FROM t_fresh_ev WHERE sym_added = 'N2' ORDER BY ts")
                        .noLeakCheck()
                        .withBatchPlanContaining("Index Scan", "covering index: sym_added")
                        .assertsPlanContaining("CoveringIndex on: sym_added");

                for (int pass = 0; pass < 2; pass++) {
                    if (pass == 1) {
                        engine.releaseAllReaders();
                        engine.releaseAllWriters();
                    }
                    for (String k : new String[]{"R0", "R1", "R2"}) {
                        assertSqlCursors(
                                "SELECT ts, sym_renamed, v_renamed FROM t_fresh_ev_ref WHERE sym_renamed = '" + k + "' ORDER BY ts",
                                "SELECT ts, sym_renamed, v_renamed FROM t_fresh_ev WHERE sym_renamed = '" + k + "' ORDER BY ts"
                        );
                    }
                    for (String k : new String[]{"N0", "N1", "N2", "N3"}) {
                        assertSqlCursors(
                                "SELECT ts, v_renamed, v_added FROM t_fresh_ev_ref WHERE sym_added = '" + k + "' ORDER BY ts",
                                "SELECT ts, v_renamed, v_added FROM t_fresh_ev WHERE sym_added = '" + k + "' ORDER BY ts"
                        );
                    }
                }

                assertPartitionDirHasNoTempFiles("t_fresh_ev");
                // sym_renamed has 2 live covering slots (ts, v_renamed) and 1 tombstoned slot (v_drop).
                assertSingleLivePostingVersion("t_fresh_ev", "sym_renamed", 0, 2);
                assertSingleLivePostingVersion("t_fresh_ev", "sym_added", 0, 3);
                assertSingleLivePostingVersion("t_fresh_ev", "sym_renamed", 1, 2);
                assertSingleLivePostingVersion("t_fresh_ev", "sym_added", 1, 3);
            });
        } finally {
            capture.stop();
        }
    }

    private static void appendAllTypesRow(StringBuilder sb, String ts, int i) {
        final boolean isNullRow = (i % 11 == 0);
        final String symBmp = (i % 9 == 0) ? "NULL" : "'B" + (i % 3) + "'";
        final String symP = (i % 10 == 0) ? "NULL" : "'P" + (i % 3) + "'";
        final String symPd = "'D" + (i % 2) + "'";
        final String symPef = "'E" + (i % 3) + "'";
        sb.append("('").append(ts).append("', ")
                .append(symBmp).append(", ")
                .append(symP).append(", ")
                .append(symPd).append(", ")
                .append(symPef).append(", ");
        if (isNullRow) {
            sb.append("false, 0::BYTE, 0::SHORT, NULL, NULL, NULL, NULL, NULL, ")
                    .append("NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, ")
                    .append("NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)");
            return;
        }
        final int v = (i % 100) + 1;
        final String vc;
        if (i % 5 == 1) {
            vc = "''";
        } else if (i % 5 == 2) {
            vc = "'s" + i + "'";
        } else if (i % 5 == 3) {
            vc = "'utf8_emoji_\uD83D\uDE80_row_" + i + "'";
        } else {
            vc = "'long_varchar_payload_value_row_" + i + "'";
        }
        // Strictly <= 6 bytes or NULL so c_vc_in stays 100% inlined (0 data bytes, non-empty aux).
        final String vcIn = (i % 4 == 0) ? "NULL" : "'i" + (i % 99) + "'";
        final String str = (i % 6 == 1) ? "''" : "'str_\u00e9_" + i + "'";
        final String bin;
        if (i % 7 == 1) {
            bin = "from_base64('')";
        } else if (i % 2 == 0) {
            bin = "from_base64('SGVsbG8=')";
        } else {
            bin = "from_base64('AAECAwQFBgc=')";
        }
        final String arr = (i % 8 == 1) ? "NULL" : "ARRAY[" + (v * 1.5) + ", " + (-v * 0.25) + "]";

        sb.append((i % 2 == 0) ? "true" : "false").append(", ")
                .append((v % 120)).append("::BYTE, ")
                .append((v * 3)).append("::SHORT, ")
                .append("'").append((char) ('a' + (i % 26))).append("', ")
                .append(i * 10 - 50).append(", ")
                .append(v).append(".25::FLOAT, ")
                .append(i * 1_000_000L - 500L).append("L, ")
                .append(i + 1).append(".75, ")
                .append("'2024-01-01'::DATE, ")
                .append("'2024-01-01T00:00:00.").append(String.format("%09d", v)).append("Z'::TIMESTAMP_NS, ")
                .append("'00000000-0000-0000-0000-").append(String.format("%012d", v)).append("', ")
                .append("'10.0.1.").append(v).append("', ")
                .append("'0x").append(String.format("%02x", v)).append("'::LONG256, ")
                .append("#9, #9v1, #9v1s2t, #9v1s2t3u4v5w, ")
                .append("'").append(v).append(".12'::DECIMAL(9, 2), ")
                .append("'").append(v).append(".34'::DECIMAL(18, 2), ")
                .append("'").append(v).append(".5678'::DECIMAL(38, 4), ")
                .append("'S2_").append(i % 4).append("', ")
                .append(vc).append(", ")
                .append(vcIn).append(", ")
                .append(str).append(", ")
                .append(bin).append(", ")
                .append(arr).append(')');
    }

    private static void assertPartitionDirHasNoTempFiles(String tableName) {
        final TableToken token = engine.verifyTableName(tableName);
        int liveParquetPartitions = 0;
        try (TableReader reader = engine.getReader(token); Path p = new Path()) {
            final TxReader txFile = reader.getTxFile();
            final int tsType = reader.getMetadata().getTimestampType();
            final int partitionBy = reader.getPartitionedBy();
            for (int i = 0, n = txFile.getPartitionCount(); i < n; i++) {
                if (!txFile.isPartitionParquet(i)) {
                    continue;
                }
                liveParquetPartitions++;
                final long partitionTs = txFile.getPartitionTimestampByIndex(i);
                final long partitionNameTxn = txFile.getPartitionNameTxn(i);
                p.of(configuration.getDbRoot()).concat(token);
                TableUtils.setPathForNativePartition(p, tsType, partitionBy, partitionTs, partitionNameTxn);
                final File partDir = new File(p.toString());
                final String[] names = partDir.list();
                Assert.assertNotNull("live parquet partition dir must exist: " + partDir, names);
                for (String nFile : names) {
                    Assert.assertFalse(
                            "unexpected temp/native column file in live parquet partition " + partDir + ": " + nFile,
                            nFile.endsWith(".d") || nFile.endsWith(".i") || nFile.contains(".d.") || nFile.contains(".i.")
                    );
                }
            }
        }
        Assert.assertTrue("at least one live parquet partition expected for " + tableName, liveParquetPartitions > 0);
    }

    private static void assertSingleLivePostingVersion(
            String tableName,
            String colName,
            int partitionIndex,
            int minExpectedLiveCoverSlots
    ) {
        final TableToken token = engine.verifyTableName(tableName);
        final long partitionTs;
        final long partitionNameTxn;
        final long liveColNameTxn;
        int expectedLiveCoverSlots = 0;
        try (TableReader reader = engine.getReader(token)) {
            partitionTs = reader.getTxFile().getPartitionTimestampByIndex(partitionIndex);
            partitionNameTxn = reader.getTxFile().getPartitionNameTxn(partitionIndex);
            final int colIdx = reader.getMetadata().getColumnIndex(colName);
            final int writerIdx = reader.getMetadata().getWriterIndex(colIdx);
            final IntList coveringCols = reader.getMetadata().getCoveringColumnIndices(colIdx);
            if (coveringCols != null) {
                for (int s = 0, n = coveringCols.size(); s < n; s++) {
                    if (coveringCols.getQuick(s) >= 0) {
                        expectedLiveCoverSlots++;
                    }
                }
            }
            final ColumnVersionReader cvr = reader.getColumnVersionReader();
            liveColNameTxn = cvr.getColumnNameTxn(partitionTs, writerIdx);
        }
        Assert.assertTrue(
                "expected at least " + minExpectedLiveCoverSlots + " live covering slots on " + colName
                        + ", got " + expectedLiveCoverSlots,
                expectedLiveCoverSlots >= minExpectedLiveCoverSlots
        );
        try (Path p = new Path()) {
            p.of(configuration.getDbRoot()).concat(token);
            TableUtils.setPathForNativePartition(p, ColumnType.TIMESTAMP, PartitionBy.DAY, partitionTs, partitionNameTxn);
            final File dir = new File(p.toString());
            final String[] names = dir.list();
            Assert.assertNotNull("partition dir must exist: " + dir, names);

            final String livePvPrefix = liveColNameTxn == TableUtils.COLUMN_NAME_TXN_NONE
                    ? colName + ".pv."
                    : colName + ".pv." + liveColNameTxn + ".";
            final String livePcHost = liveColNameTxn == TableUtils.COLUMN_NAME_TXN_NONE
                    ? "0"
                    : Long.toString(liveColNameTxn);

            int livePvCount = 0;
            final Map<String, Integer> pcCountBySlot = new HashMap<>();
            for (String n : names) {
                if (n.startsWith(livePvPrefix)) {
                    // For liveColNameTxn == -1, filter out versioned files like col.pv.<txn>.<sealTxn>
                    // so only col.pv.<sealTxn> matches.
                    final String rest = n.substring(livePvPrefix.length());
                    if (!rest.contains(".")) {
                        livePvCount++;
                    }
                } else if (n.startsWith(colName + ".pc")) {
                    final String[] parts = n.substring(colName.length() + 1).split("\\.", -1);
                    if (parts.length >= 3 && parts[0].startsWith("pc") && !parts[0].equals("pci") && parts[1].equals(livePcHost)) {
                        pcCountBySlot.merge(parts[0], 1, Integer::sum);
                    }
                }
            }
            Assert.assertEquals(
                    "expected exactly 1 live .pv file for " + colName + " (txn=" + liveColNameTxn + ") in " + dir + ", files=" + Arrays.toString(names),
                    1,
                    livePvCount
            );
            Assert.assertEquals(
                    "expected " + expectedLiveCoverSlots + " live covering sidecar slots for " + colName
                            + " (txn=" + liveColNameTxn + ") in " + dir + ", files=" + Arrays.toString(names),
                    expectedLiveCoverSlots,
                    pcCountBySlot.size()
            );
            for (Map.Entry<String, Integer> entry : pcCountBySlot.entrySet()) {
                Assert.assertEquals(
                        "expected exactly 1 live " + entry.getKey() + " sidecar for " + colName
                                + " (txn=" + liveColNameTxn + ") in " + dir + ", files=" + Arrays.toString(names),
                        1,
                        entry.getValue().intValue()
                );
            }
        }
    }

    private static String queryToString(String sql) throws Exception {
        final StringSink sink = new StringSink();
        try (
                RecordCursorFactory factory = select(sql);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            CursorPrinter.println(factory.getMetadata(), sink);
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                CursorPrinter.println(record, factory.getMetadata(), sink);
            }
        }
        return sink.toString();
    }

    private void assertCommitModePersistence(String mode) throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, mode);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 8);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "1.0");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, Long.MAX_VALUE);

        assertMemoryLeak(() -> {
            final String pq = "t_pq_" + mode;
            final String ref = "t_ref_" + mode;
            execute("CREATE TABLE " + pq + " ("
                    + "ts TIMESTAMP, "
                    + "sym_bmp SYMBOL INDEX, "
                    + "sym_p SYMBOL INDEX TYPE POSTING_EF INCLUDE (ts, v, tag, sym_bmp), "
                    + "v LONG, "
                    + "tag VARCHAR"
                    + ") TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
            execute("CREATE TABLE " + ref + " ("
                    + "ts TIMESTAMP, "
                    + "sym_bmp SYMBOL, "
                    + "sym_p SYMBOL, "
                    + "v LONG, "
                    + "tag VARCHAR"
                    + ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            // 1. Fresh parquet partitions via writeFreshParquetFromO3
            final String initSql = "SELECT "
                    + "dateadd('h', (x - 1)::INT, '2024-03-01T00:00:00.000000Z'::TIMESTAMP), "
                    + "'B' || (x % 3), "
                    + "'P' || (x % 4), "
                    + "CASE WHEN x % 7 = 0 THEN NULL ELSE x * 10L END, "
                    + "CASE WHEN x % 5 = 0 THEN NULL WHEN x % 5 = 1 THEN '' WHEN x % 5 = 2 THEN 's' || x ELSE 'long_tag_payload_' || x END "
                    + "FROM long_sequence(48)";
            execute("INSERT INTO " + pq + " " + initSql);
            execute("INSERT INTO " + ref + " " + initSql);
            drainWalQueue();

            // 2. In-place O3 update into day 1 (24 rows -> 3 row groups of 8)
            final String o3InPlace = "VALUES "
                    + "('2024-03-01T02:30:00.000000Z', 'B1', 'P0', 9901L, 'o3_in1'), "
                    + "('2024-03-01T10:30:00.000000Z', 'B2', 'P1', 9902L, 'o3_in2_long_payload_value'), "
                    + "('2024-03-01T10:45:00.000000Z', NULL, NULL, NULL, NULL)";
            execute("INSERT INTO " + pq + " " + o3InPlace);
            execute("INSERT INTO " + ref + " " + o3InPlace);
            drainWalQueue();

            // 3. Rewrite via ADD COLUMN + O3 into day 2
            execute("ALTER TABLE " + pq + " ADD COLUMN extra INT");
            execute("ALTER TABLE " + ref + " ADD COLUMN extra INT");
            final String o3Rewrite = "VALUES "
                    + "('2024-03-02T05:15:00.000000Z', 'B0', 'P2', 8801L, 'rw_tag', 42)";
            execute("INSERT INTO " + pq + " " + o3Rewrite);
            execute("INSERT INTO " + ref + " " + o3Rewrite);
            drainWalQueue();

            // Simulated restart: release all readers and writers before querying.
            engine.releaseAllReaders();
            engine.releaseAllWriters();

            assertQuery("SELECT ts, sym_p, v, tag, sym_bmp FROM " + pq + " WHERE sym_p = 'P0' ORDER BY ts")
                    .noLeakCheck()
                    .withBatchPlanContaining("Index Scan", "covering index: sym_p")
                    .assertsPlanContaining("CoveringIndex on: sym_p");

            for (String cond : new String[]{"sym_p = 'P0'", "sym_p = 'P1'", "sym_p = 'P2'", "sym_p IS NULL", "sym_p IN ('P0', 'P3')"}) {
                assertSqlCursors(
                        "SELECT ts, sym_p, v, tag, sym_bmp FROM " + ref + " WHERE " + cond + " ORDER BY ts, v",
                        "SELECT ts, sym_p, v, tag, sym_bmp FROM " + pq + " WHERE " + cond + " ORDER BY ts, v"
                );
            }
            assertSqlCursors(
                    "SELECT ts, sym_bmp, v FROM " + ref + " WHERE sym_bmp = 'B1' ORDER BY ts, v",
                    "SELECT ts, sym_bmp, v FROM " + pq + " WHERE sym_bmp = 'B1' ORDER BY ts, v"
            );
            assertPartitionDirHasNoTempFiles(pq);
        });
    }

    private void assertFaultInjectionProcessParquet(boolean forceRewrite, String faultToken) throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        if (forceRewrite) {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "0.0");
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, 0L);
        } else {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "1.0");
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, Long.MAX_VALUE);
        }

        final AtomicBoolean armed = new AtomicBoolean(false);
        final AtomicInteger faults = new AtomicInteger(0);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (armed.get()
                        && Utf8s.containsAscii(name, "2024-05-01")
                        && Utf8s.containsAscii(name, faultToken)
                        && armed.compareAndSet(true, false)) {
                    faults.incrementAndGet();
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };

        assertMemoryLeak(ff, () -> {
            execute("""
                    CREATE TABLE t_fault_upd (
                        ts TIMESTAMP,
                        sym SYMBOL INDEX TYPE POSTING INCLUDE (ts, v, tag),
                        sym2 SYMBOL INDEX TYPE POSTING_DELTA INCLUDE (v),
                        v LONG,
                        tag VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL
                    """);
            execute("""
                    CREATE TABLE t_fault_upd_ref (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        sym2 SYMBOL,
                        v LONG,
                        tag VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);

            final String initSql = """
                    SELECT
                        dateadd('h', (x - 1)::INT, '2024-05-01T00:00:00.000000Z'::TIMESTAMP),
                        'S' || (x % 3),
                        'K' || (x % 2),
                        x * 100L,
                        CASE WHEN x % 4 = 0 THEN NULL ELSE 'v_' || x END
                    FROM long_sequence(16)
                    """;
            execute("INSERT INTO t_fault_upd " + initSql);
            execute("INSERT INTO t_fault_upd_ref " + initSql);
            drainWalQueue();

            final String beforeSnapshot = queryToString("SELECT ts, sym, v, tag FROM t_fault_upd WHERE sym = 'S1' ORDER BY ts");

            // Arm fault during O3 update/rewrite into 2024-05-01.
            armed.set(true);
            final String o3Sql = """
                    VALUES
                    ('2024-05-01T04:30:00.000000Z', 'S1', 'K0', 7771L, 'injected_1'),
                    ('2024-05-01T05:30:00.000000Z', 'S2', 'K1', 7772L, 'injected_2_longer_payload')
                    """;
            execute("INSERT INTO t_fault_upd " + o3Sql);
            drainWalQueue();

            Assert.assertEquals("fault must fire once for " + faultToken + " (rewrite=" + forceRewrite + ")", 1, faults.get());
            Assert.assertTrue(
                    "table must suspend on index build fault",
                    engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t_fault_upd"))
            );

            // Pre-commit snapshot must stay intact and queryable through the covering index.
            TestUtils.assertEquals(
                    beforeSnapshot,
                    queryToString("SELECT ts, sym, v, tag FROM t_fault_upd WHERE sym = 'S1' ORDER BY ts")
            );

            // Release cached readers/writers, resume WAL, and verify full convergence.
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            execute("ALTER TABLE t_fault_upd RESUME WAL");
            drainWalQueue();
            execute("INSERT INTO t_fault_upd_ref " + o3Sql);
            drainWalQueue();

            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t_fault_upd")));
            for (String k : new String[]{"S0", "S1", "S2"}) {
                assertSqlCursors(
                        "SELECT ts, sym, v, tag FROM t_fault_upd_ref WHERE sym = '" + k + "' ORDER BY ts, v",
                        "SELECT ts, sym, v, tag FROM t_fault_upd WHERE sym = '" + k + "' ORDER BY ts, v"
                );
            }
            assertPartitionDirHasNoTempFiles("t_fault_upd");
            assertSingleLivePostingVersion("t_fault_upd", "sym", 0, 3);
            assertSingleLivePostingVersion("t_fault_upd", "sym2", 0, 1);
        });
    }

    private void assertFaultInjectionWriteFreshParquet(String faultToken) throws Exception {
        final AtomicBoolean armed = new AtomicBoolean(false);
        final AtomicInteger faults = new AtomicInteger(0);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (armed.get()
                        && Utf8s.containsAscii(name, "2024-06-01")
                        && Utf8s.containsAscii(name, faultToken)
                        && armed.compareAndSet(true, false)) {
                    faults.incrementAndGet();
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };

        assertMemoryLeak(ff, () -> {
            execute("""
                    CREATE TABLE t_fresh_fault (
                        ts TIMESTAMP,
                        sym SYMBOL INDEX TYPE POSTING_EF INCLUDE (ts, v, tag),
                        v DOUBLE,
                        tag VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL
                    """);
            execute("""
                    CREATE TABLE t_fresh_fault_ref (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        v DOUBLE,
                        tag VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);

            armed.set(true);
            final String insertSql = """
                    SELECT
                        dateadd('m', x::INT, '2024-06-01T00:00:00.000000Z'::TIMESTAMP),
                        'S' || (x % 4),
                        x * 1.5,
                        CASE WHEN x % 3 = 0 THEN NULL ELSE 'fresh_' || x END
                    FROM long_sequence(64)
                    """;
            execute("INSERT INTO t_fresh_fault " + insertSql);
            drainWalQueue();

            Assert.assertEquals("fault must fire once for " + faultToken, 1, faults.get());
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t_fresh_fault")));

            // The failed fresh partition directory must have been cleaned up on catch.
            final File tableDir = new File(configuration.getDbRoot().toString(), engine.verifyTableName("t_fresh_fault").getDirName());
            final String[] leftoverDirs = tableDir.list((_, n) -> n.startsWith("2024-06-01"));
            Assert.assertTrue(
                    "failed fresh parquet partition dir must be removed, found: " + Arrays.toString(leftoverDirs),
                    leftoverDirs == null || leftoverDirs.length == 0
            );

            // Resume WAL and verify fresh partition builds cleanly with 0 leaks and exact results.
            execute("ALTER TABLE t_fresh_fault RESUME WAL");
            drainWalQueue();
            execute("INSERT INTO t_fresh_fault_ref " + insertSql);
            drainWalQueue();

            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("t_fresh_fault")));
            for (String k : new String[]{"S0", "S1", "S2", "S3"}) {
                assertSqlCursors(
                        "SELECT ts, sym, v, tag FROM t_fresh_fault_ref WHERE sym = '" + k + "' ORDER BY ts",
                        "SELECT ts, sym, v, tag FROM t_fresh_fault WHERE sym = '" + k + "' ORDER BY ts"
                );
            }
            assertPartitionDirHasNoTempFiles("t_fresh_fault");
            assertSingleLivePostingVersion("t_fresh_fault", "sym", 0, 3);
        });
    }

    private void assertWriteFreshParquetDedup(String dedupMode) throws Exception {
        final AtomicBoolean trackIo = new AtomicBoolean(false);
        final AtomicInteger parquetOpenRoCount = new AtomicInteger(0);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (trackIo.get() && Utf8s.endsWithAscii(name, TableUtils.PARQUET_PARTITION_NAME)) {
                    parquetOpenRoCount.incrementAndGet();
                }
                return super.openRO(name);
            }
        };

        final LogCapture capture = new LogCapture();
        capture.start();
        try {
            assertMemoryLeak(ff, () -> {
                final String pq = "t_dedup_pq_" + dedupMode;
                final String ref = "t_dedup_ref_" + dedupMode;
                execute("CREATE TABLE " + pq + " ("
                        + "ts TIMESTAMP, "
                        + "sym SYMBOL INDEX TYPE POSTING_EF INCLUDE (ts, v, tag), "
                        + "v LONG, "
                        + "tag VARCHAR"
                        + ") TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL DEDUP " + dedupMode + " KEYS(ts, sym)");
                execute("CREATE TABLE " + ref + " ("
                        + "ts TIMESTAMP, "
                        + "sym SYMBOL, "
                        + "v LONG, "
                        + "tag VARCHAR"
                        + ") TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP " + dedupMode + " KEYS(ts, sym)");

                final String batchWithDups = """
                        VALUES
                        ('2024-09-01T01:00:00.000000Z', 'S0', 10L, 'first_0'),
                        ('2024-09-01T01:00:00.000000Z', 'S0', 20L, 'second_0_long_payload'),
                        ('2024-09-01T02:00:00.000000Z', 'S1', 30L, 'only_1'),
                        ('2024-09-01T02:00:00.000000Z', NULL, 40L, 'null_sym_first'),
                        ('2024-09-01T02:00:00.000000Z', NULL, 50L, 'null_sym_second'),
                        ('2024-09-02T03:00:00.000000Z', 'S0', 60L, 'd2_first'),
                        ('2024-09-02T03:00:00.000000Z', 'S0', 70L, 'd2_second_longer_payload'),
                        ('2024-09-02T04:00:00.000000Z', 'S2', 80L, NULL)
                        """;

                parquetOpenRoCount.set(0);
                trackIo.set(true);
                execute("INSERT INTO " + pq + " " + batchWithDups);
                drainWalQueue();
                trackIo.set(false);

                Assert.assertEquals("fresh dedup parquet write must do 0x Parquet decode", 0, parquetOpenRoCount.get());
                capture.drain();
                capture.assertNotLogged(RESEAL_LOG_MARKER);

                execute("INSERT INTO " + ref + " " + batchWithDups);
                drainWalQueue();

                assertQuery("SELECT ts, sym, v, tag FROM " + pq + " WHERE sym = 'S0' ORDER BY ts")
                        .noLeakCheck()
                        .withBatchPlanContaining("Index Scan", "covering index: sym")
                        .assertsPlanContaining("CoveringIndex on: sym");

                for (String cond : new String[]{"sym = 'S0'", "sym = 'S1'", "sym = 'S2'", "sym IS NULL"}) {
                    assertSqlCursors(
                            "SELECT ts, sym, v, tag FROM " + ref + " WHERE " + cond + " ORDER BY ts",
                            "SELECT ts, sym, v, tag FROM " + pq + " WHERE " + cond + " ORDER BY ts"
                    );
                }
                assertPartitionDirHasNoTempFiles(pq);
                assertSingleLivePostingVersion(pq, "sym", 0, 3);
                assertSingleLivePostingVersion(pq, "sym", 1, 3);
            });
        } finally {
            capture.stop();
        }
    }
}
