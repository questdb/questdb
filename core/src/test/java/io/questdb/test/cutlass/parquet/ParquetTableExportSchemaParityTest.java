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

package io.questdb.test.cutlass.parquet;

import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cutlass.parquet.CopyExportRequestJob;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.io.FileOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

public class ParquetTableExportSchemaParityTest extends AbstractCairoTest {

    @Override
    @Before
    public void setUp() {
        super.setUp();
        final String dir = configuration.getSqlCopyExportRoot().toString();
        inputRoot = dir;
        exportRoot = dir;
    }

    @Test
    public void testCopyTableAfterAddAndRenameColumnMatchesLiveSchema() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_evol (id INT, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t_evol VALUES (1, 10, '2024-01-01T00:00:00Z'), (2, 20, '2024-01-02T00:00:00Z')");
            drainWalQueue();
            execute("ALTER TABLE t_evol CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02T00:00:00Z'");
            drainWalQueue();
            execute("ALTER TABLE t_evol RENAME COLUMN x TO x_new");
            execute("ALTER TABLE t_evol ADD COLUMN extra LONG");
            execute("INSERT INTO t_evol VALUES (3, 30, '2024-01-02T01:00:00Z', 300L)");
            drainWalQueue();

            runExport("COPY t_evol TO 'evol_out' WITH FORMAT PARQUET");

            final String p1 = exportRoot + File.separator + "evol_out" + File.separator + "2024-01-01.parquet";
            final String p2 = exportRoot + File.separator + "evol_out" + File.separator + "2024-01-02.parquet";
            assertQuery("SELECT * FROM read_parquet('" + p1 + "')")
                    .noLeakCheck()
                    .sizeMayVary()
                    .timestamp("ts")
                    .returns("""
                            id\tx_new\tts\textra
                            1\t10\t2024-01-01T00:00:00.000000Z\tnull
                            """);
            assertQuery("SELECT * FROM read_parquet('" + p2 + "')")
                    .noLeakCheck()
                    .sizeMayVary()
                    .timestamp("ts")
                    .returns("""
                            id\tx_new\tts\textra
                            2\t20\t2024-01-02T00:00:00.000000Z\tnull
                            3\t30\t2024-01-02T01:00:00.000000Z\t300
                            """);
        });
    }

    @Test
    public void testCopyTableAfterAlterColumnTypeReencodesConvertedValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_conv (id INT, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t_conv VALUES (1, 10, '2024-01-01T00:00:00Z'), (2, 20, '2024-01-02T00:00:00Z')");
            drainWalQueue();
            execute("ALTER TABLE t_conv CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02T00:00:00Z'");
            drainWalQueue();
            execute("ALTER TABLE t_conv ALTER COLUMN v TYPE DOUBLE");
            execute("INSERT INTO t_conv VALUES (3, 30.5, '2024-01-02T01:00:00Z')");
            drainWalQueue();

            runExport("COPY t_conv TO 'conv_out' WITH FORMAT PARQUET");

            final String p1 = exportRoot + File.separator + "conv_out" + File.separator + "2024-01-01.parquet";
            final String p2 = exportRoot + File.separator + "conv_out" + File.separator + "2024-01-02.parquet";
            assertQuery("SELECT id, v, ts FROM read_parquet('" + p1 + "')")
                    .noLeakCheck()
                    .sizeMayVary()
                    .timestamp("ts")
                    .returns("""
                            id\tv\tts
                            1\t10.0\t2024-01-01T00:00:00.000000Z
                            """);
            assertQuery("SELECT id, v, ts FROM read_parquet('" + p2 + "')")
                    .noLeakCheck()
                    .sizeMayVary()
                    .timestamp("ts")
                    .returns("""
                            id\tv\tts
                            2\t20.0\t2024-01-02T00:00:00.000000Z
                            3\t30.5\t2024-01-02T01:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testCopyTableAfterDropColumnExcludesDroppedColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_drop (id INT, hidden VARCHAR, keep INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t_drop VALUES (1, 'private_val', 100, '2024-01-01T00:00:00Z'), (2, 'other_val', 200, '2024-01-02T00:00:00Z')");
            drainWalQueue();
            execute("ALTER TABLE t_drop CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02T00:00:00Z'");
            drainWalQueue();
            execute("ALTER TABLE t_drop DROP COLUMN hidden");
            drainWalQueue();

            runExport("COPY t_drop TO 'drop_out' WITH FORMAT PARQUET");

            final String p1 = exportRoot + File.separator + "drop_out" + File.separator + "2024-01-01.parquet";
            final String p2 = exportRoot + File.separator + "drop_out" + File.separator + "2024-01-02.parquet";
            assertQuery("SELECT * FROM read_parquet('" + p1 + "')")
                    .noLeakCheck()
                    .sizeMayVary()
                    .timestamp("ts")
                    .returns("""
                            id\tkeep\tts
                            1\t100\t2024-01-01T00:00:00.000000Z
                            """);
            assertQuery("SELECT * FROM read_parquet('" + p2 + "')")
                    .noLeakCheck()
                    .sizeMayVary()
                    .timestamp("ts")
                    .returns("""
                            id\tkeep\tts
                            2\t200\t2024-01-02T00:00:00.000000Z
                            """);
            // Verify dropped column name does not appear in exported schema.
            try (RecordCursorFactory factory = select("SELECT * FROM read_parquet('" + p1 + "')")) {
                Assert.assertEquals(3, factory.getMetadata().getColumnCount());
                Assert.assertEquals(-1, factory.getMetadata().getColumnIndexQuiet("hidden"));
            }
        });
    }

    @Test
    public void testCopyTableDirectCopyBoundsToCommittedSize() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_tail (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t_tail VALUES (1, '2024-01-01T00:00:00Z'), (2, '2024-01-01T01:00:00Z'), (3, '2024-01-02T00:00:00Z')");
            drainWalQueue();
            execute("ALTER TABLE t_tail CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();

            final long committedSize;
            final File onDiskParquet;
            try (TableReader reader = engine.getReader("t_tail"); Path p = new Path()) {
                final TableToken token = reader.getTableToken();
                committedSize = reader.getTxFile().getPartitionParquetFileSize(0);
                p.of(configuration.getDbRoot()).concat(token.getDirName());
                TableUtils.setPathForParquetPartition(
                        p,
                        reader.getMetadata().getTimestampType(),
                        reader.getPartitionedBy(),
                        reader.getPartitionTimestampByIndex(0),
                        reader.getTxFile().getPartitionNameTxn(0)
                );
                onDiskParquet = new File(p.toString());
            }

            // Simulate trailing uncommitted bytes written past the committed footer size.
            try (FileOutputStream fos = new FileOutputStream(onDiskParquet, true)) {
                fos.write(new byte[256]);
            }
            Assert.assertEquals(committedSize + 256, Files.size(onDiskParquet.toPath()));

            runExport("COPY t_tail TO 'tail_out' WITH FORMAT PARQUET");

            final File exported = new File(exportRoot + File.separator + "tail_out" + File.separator + "2024-01-01.parquet");
            Assert.assertEquals("direct copy must copy only committed bytes", committedSize, Files.size(exported.toPath()));
            assertQuery("SELECT id, ts FROM read_parquet('" + exported.getAbsolutePath() + "') ORDER BY id")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            id\tts
                            1\t2024-01-01T00:00:00.000000Z
                            2\t2024-01-01T01:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testCopyTableReencodesWhenOptionsOrArrayEncodingDiffer() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_arr_bf (id INT, bf INT, a DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t_arr_bf VALUES
                        (1, 0, ARRAY[1.0, 2.5], '2024-01-01T00:00:00Z'),
                        (2, 2, ARRAY[3.0, 4.5], '2024-01-01T01:00:00Z'),
                        (3, 4, ARRAY[5.0, 6.5], '2024-01-02T00:00:00Z')
                    """);
            drainWalQueue();
            execute("ALTER TABLE t_arr_bf CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();

            // Export with default standard LIST array encoding and explicit bloom filter option.
            runExport("COPY t_arr_bf TO 'arr_bf_out' WITH FORMAT PARQUET BLOOM_FILTER_COLUMNS 'bf'");

            final String p1 = exportRoot + File.separator + "arr_bf_out" + File.separator + "2024-01-01.parquet";
            assertQuery("SELECT id, bf, a FROM read_parquet('" + p1 + "') ORDER BY id")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            id\tbf\ta
                            1\t0\t[1.0,2.5]
                            2\t2\t[3.0,4.5]
                            """);

            // Confirm bloom filter was actually emitted on the re-encoded Parquet partition.
            ParquetRowGroupFilter.resetRowGroupsSkipped();
            assertQuery("SELECT bf FROM read_parquet('" + p1 + "') WHERE bf = 1")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("bf\n");
            Assert.assertTrue("expected bloom filter row-group skip on re-encoded export", ParquetRowGroupFilter.getRowGroupsSkipped() > 0);

            // Explicit compression/row-group options matching default export codec must still re-encode
            // an already-converted Parquet partition rather than bypassing options via direct copy.
            runExport("COPY t_arr_bf TO 'explicit_opt_out' WITH FORMAT PARQUET COMPRESSION_CODEC LZ4_RAW ROW_GROUP_SIZE 1");
            final String pExplicit = exportRoot + File.separator + "explicit_opt_out" + File.separator + "2024-01-01.parquet";
            try (ParquetFileDecoder fileDecoder = new ParquetFileDecoder(); Path p = new Path().of(pExplicit)) {
                final FilesFacade ff = configuration.getFilesFacade();
                final long fd = ff.openRONoCache(p.$());
                Assert.assertTrue(fd >= 0);
                final long size = ff.length(fd);
                final long addr = ff.mmap(fd, size, 0, io.questdb.std.Files.MAP_RO, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
                try {
                    fileDecoder.of(addr, size, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                    Assert.assertEquals("explicit ROW_GROUP_SIZE 1 must produce 2 row groups for 2 rows", 2, fileDecoder.metadata().getRowGroupCount());
                } finally {
                    ff.munmap(addr, size, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
                    ff.close(fd);
                }
            }
            assertQuery("SELECT id, bf, a FROM read_parquet('" + pExplicit + "') ORDER BY id")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            id\tbf\ta
                            1\t0\t[1.0,2.5]
                            2\t2\t[3.0,4.5]
                            """);
        });
    }

    @Test
    public void testCopyTableDirectCopyAndReencodeHandlePartialReadWrite() throws Exception {
        final AtomicBoolean shortIoActive = new AtomicBoolean();
        final Set<Long> parquetFds = ConcurrentHashMap.newKeySet();
        final FilesFacade shortIoFf = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                parquetFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                final long fd = super.openRONoCache(name);
                if (shortIoActive.get() && fd >= 0 && Utf8s.endsWithAscii(name, ".parquet")) {
                    parquetFds.add(fd);
                }
                return fd;
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (shortIoActive.get() && fd >= 0 && Utf8s.endsWithAscii(name, ".parquet")) {
                    parquetFds.add(fd);
                }
                return fd;
            }

            @Override
            public long read(long fd, long buf, long len, long offset) {
                final long cap = shortIoActive.get() && parquetFds.contains(fd) ? Math.min(len, 128L) : len;
                return super.read(fd, buf, cap, offset);
            }

            @Override
            public long write(long fd, long address, long len, long offset) {
                final long cap = shortIoActive.get() && parquetFds.contains(fd) ? Math.min(len, 128L) : len;
                return super.write(fd, address, cap, offset);
            }
        };
        assertMemoryLeak(shortIoFf, () -> {
            execute("CREATE TABLE t_short_io (id INT, payload VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t_short_io
                    SELECT x::INT, 'row_payload_' || x::VARCHAR, timestamp_sequence('2024-01-01T00:00:00Z', 1_000_000L)
                    FROM long_sequence(20)
                    """);
            execute("INSERT INTO t_short_io VALUES (21, 'next_day', '2024-01-02T00:00:00Z')");
            drainWalQueue();
            execute("ALTER TABLE t_short_io CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();

            // Direct copy under short read/write returns.
            shortIoActive.set(true);
            try {
                runExport("COPY t_short_io TO 'short_direct' WITH FORMAT PARQUET");
            } finally {
                shortIoActive.set(false);
            }
            final String pDirect = exportRoot + File.separator + "short_direct" + File.separator + "2024-01-01.parquet";
            assertQuery("SELECT count() c, sum(id) s FROM read_parquet('" + pDirect + "')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\ts\n20\t210\n");

            // Re-encode path under short write returns (triggered by explicit option).
            shortIoActive.set(true);
            try {
                runExport("COPY t_short_io TO 'short_reencode' WITH FORMAT PARQUET ROW_GROUP_SIZE 5");
            } finally {
                shortIoActive.set(false);
            }
            final String pReencode = exportRoot + File.separator + "short_reencode" + File.separator + "2024-01-01.parquet";
            assertQuery("SELECT count() c, sum(id) s FROM read_parquet('" + pReencode + "')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\ts\n20\t210\n");
        });
    }

    @Test
    public void testCopyTableParquetSkipsDirectCopyWhenDroppedColumnsOrDedupReplacedRowsExist() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Dropped column followed by an O3 insert that rewrites the Parquet partition:
            //    neither the rewritten partition nor the exported file may contain dropped column bytes.
            execute("CREATE TABLE t_drop_exp (id INT, removed_col VARCHAR, keep_col VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t_drop_exp VALUES
                        (1, 'DROPPED_COL_MARKER_ALPHA_987654', 'keep_1', '2024-01-01T00:01:00Z'),
                        (2, 'DROPPED_COL_MARKER_BETA_123456', 'keep_2', '2024-01-01T00:02:00Z'),
                        (3, 'next_day_row', 'keep_3', '2024-01-02T00:01:00Z')
                    """);
            drainWalQueue();
            execute("ALTER TABLE t_drop_exp CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
            execute("ALTER TABLE t_drop_exp DROP COLUMN removed_col");
            // Late insert into the Parquet partition triggers copy_row_group_with_null_columns rewrite.
            execute("INSERT INTO t_drop_exp VALUES (4, 'keep_4', '2024-01-01T00:00:30Z')");
            drainWalQueue();

            runExport("COPY t_drop_exp TO 'drop_exp_out' WITH FORMAT PARQUET");
            final String pDrop = exportRoot + File.separator + "drop_exp_out" + File.separator + "2024-01-01.parquet";
            final String dropRaw = new String(Files.readAllBytes(java.nio.file.Path.of(pDrop)), StandardCharsets.ISO_8859_1);
            Assert.assertFalse("exported parquet must not retain dropped column values", dropRaw.contains("DROPPED_COL_MARKER_ALPHA_987654"));
            Assert.assertFalse("exported parquet must not retain dropped column values", dropRaw.contains("DROPPED_COL_MARKER_BETA_123456"));
            assertQuery("SELECT id, keep_col FROM read_parquet('" + pDrop + "') ORDER BY id")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            id\tkeep_col
                            1\tkeep_1
                            2\tkeep_2
                            4\tkeep_4
                            """);

            // 2. DEDUP UPSERT replacing rows in a Parquet partition leaves superseded row groups
            //    with unused_bytes > 0 in data.parquet; COPY TO must re-encode instead of direct-copying.
            execute("CREATE TABLE t_dedup_exp (id INT, note VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, id)");
            execute("""
                    INSERT INTO t_dedup_exp VALUES
                        (1, 'SUPERSEDED_ROW_MARKER_OLD_11111', '2024-01-01T00:01:00Z'),
                        (2, 'KEEP_ROW_MARKER_22222', '2024-01-01T00:02:00Z'),
                        (3, 'next_day', '2024-01-02T00:01:00Z')
                    """);
            drainWalQueue();
            execute("ALTER TABLE t_dedup_exp CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
            execute("INSERT INTO t_dedup_exp VALUES (1, 'UPDATED_ROW_MARKER_NEW_99999', '2024-01-01T00:01:00Z')");
            drainWalQueue();

            runExport("COPY t_dedup_exp TO 'dedup_exp_out' WITH FORMAT PARQUET");
            final String pDedup = exportRoot + File.separator + "dedup_exp_out" + File.separator + "2024-01-01.parquet";
            final String dedupRaw = new String(Files.readAllBytes(java.nio.file.Path.of(pDedup)), StandardCharsets.ISO_8859_1);
            Assert.assertFalse("exported parquet must not retain superseded dedup row values", dedupRaw.contains("SUPERSEDED_ROW_MARKER_OLD_11111"));
            assertQuery("SELECT id, note FROM read_parquet('" + pDedup + "') ORDER BY id")
                    .noLeakCheck()
                    .sizeMayVary()
                    .returns("""
                            id\tnote
                            1\tUPDATED_ROW_MARKER_NEW_99999
                            2\tKEEP_ROW_MARKER_22222
                            """);
        });
    }

    private void runExport(String sql) throws Exception {
        try (CopyExportRequestJob job = new CopyExportRequestJob(engine)) {
            try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                while (cursor.hasNext()) {
                    // consume export id
                }
            }
            job.drain(0);
        }
        drainWalQueue();
    }
}
