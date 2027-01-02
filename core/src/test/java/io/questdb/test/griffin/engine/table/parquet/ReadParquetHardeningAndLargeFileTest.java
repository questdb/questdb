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

package io.questdb.test.griffin.engine.table.parquet;

import io.questdb.PropertyKey;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.engine.functions.table.ParquetFooterCache;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;

public class ReadParquetHardeningAndLargeFileTest extends AbstractCairoTest {

    @Test
    public void testReadParquetAllColumnTypesWithColumnTopsSerialAndParallel() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 10);
        assertMemoryLeak(() -> {
            final File exportDir = temp.newFolder("pq_col_tops_" + System.nanoTime());
            final String prevInputRoot = inputRoot;
            inputRoot = exportDir.getAbsolutePath();
            try {
                execute("CREATE TABLE t (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO t SELECT x::INT, timestamp_sequence('2024-01-01T00:00:00Z', 1_000_000) FROM long_sequence(25)");

                // Add columns of every supported type after existing rows so row groups 0..2 carry column tops.
                execute("ALTER TABLE t ADD COLUMN c_bool BOOLEAN");
                execute("ALTER TABLE t ADD COLUMN c_byte BYTE");
                execute("ALTER TABLE t ADD COLUMN c_short SHORT");
                execute("ALTER TABLE t ADD COLUMN c_char CHAR");
                execute("ALTER TABLE t ADD COLUMN c_int INT");
                execute("ALTER TABLE t ADD COLUMN c_long LONG");
                execute("ALTER TABLE t ADD COLUMN c_float FLOAT");
                execute("ALTER TABLE t ADD COLUMN c_double DOUBLE");
                execute("ALTER TABLE t ADD COLUMN c_date DATE");
                execute("ALTER TABLE t ADD COLUMN c_ts TIMESTAMP");
                execute("ALTER TABLE t ADD COLUMN c_ts_ns TIMESTAMP_NS");
                execute("ALTER TABLE t ADD COLUMN c_str STRING");
                execute("ALTER TABLE t ADD COLUMN c_vc VARCHAR");
                execute("ALTER TABLE t ADD COLUMN c_sym SYMBOL");
                execute("ALTER TABLE t ADD COLUMN c_bin BINARY");
                execute("ALTER TABLE t ADD COLUMN c_uuid UUID");
                execute("ALTER TABLE t ADD COLUMN c_ip IPv4");
                execute("ALTER TABLE t ADD COLUMN c_l256 LONG256");
                execute("ALTER TABLE t ADD COLUMN c_g8 GEOHASH(1c)");
                execute("ALTER TABLE t ADD COLUMN c_g16 GEOHASH(3c)");
                execute("ALTER TABLE t ADD COLUMN c_g32 GEOHASH(5c)");
                execute("ALTER TABLE t ADD COLUMN c_g64 GEOHASH(8c)");
                execute("ALTER TABLE t ADD COLUMN c_d8 DECIMAL(2, 0)");
                execute("ALTER TABLE t ADD COLUMN c_d16 DECIMAL(4, 1)");
                execute("ALTER TABLE t ADD COLUMN c_d32 DECIMAL(9, 2)");
                execute("ALTER TABLE t ADD COLUMN c_d64 DECIMAL(18, 3)");
                execute("ALTER TABLE t ADD COLUMN c_d128 DECIMAL(38, 4)");
                execute("ALTER TABLE t ADD COLUMN c_d256 DECIMAL(76, 5)");
                execute("ALTER TABLE t ADD COLUMN c_arr DOUBLE[]");

                execute("""
                        INSERT INTO t VALUES (
                            26,
                            '2024-01-01T01:00:00Z',
                            true,
                            7::BYTE,
                            123::SHORT,
                            'Z',
                            42,
                            999_999L,
                            1.25f,
                            3.5,
                            '2024-01-01'::DATE,
                            '2024-01-01T01:00:00.123456Z'::TIMESTAMP,
                            '2024-01-01T01:00:00.123456789Z'::TIMESTAMP_NS,
                            'hello_str',
                            'hello_vc',
                            'sym_val',
                            from_base64('3q2+7w=='),
                            '11111111-2222-3333-4444-555555555555'::UUID,
                            '10.1.2.3'::IPv4,
                            0x01020304,
                            #s,
                            #sp0,
                            #sp052,
                            #sp052w92,
                            12::DECIMAL(2, 0),
                            123.4::DECIMAL(4, 1),
                            1234567.89::DECIMAL(9, 2),
                            123456789012.345::DECIMAL(18, 3),
                            12345678901234567890.1234::DECIMAL(38, 4),
                            123456789012345678901234567890.12345::DECIMAL(76, 5),
                            ARRAY[1.0, 2.0]
                        )
                        """);

                // Encode directly via PartitionEncoder so column_top metadata is present in the Parquet footer.
                final File pqFile = new File(exportDir, "col_tops_all_types.parquet");
                try (
                        var reader = engine.getReader("t");
                        PartitionDescriptor descriptor = new PartitionDescriptor();
                        Path pqPath = new Path()
                ) {
                    PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
                    pqPath.of(pqFile.getAbsolutePath());
                    PartitionEncoder.encodeWithOptions(
                            descriptor,
                            pqPath,
                            0L,
                            true,
                            false,
                            10,
                            4_096,
                            1,
                            0L,
                            0,
                            0.01,
                            0.0,
                            -1,
                            -1L,
                            -1L
                    );
                }

                final String expected = printSql("SELECT * FROM t ORDER BY id");
                final String readSql = "SELECT * FROM read_parquet('col_tops_all_types.parquet') ORDER BY id";
                final String limitSql = "SELECT id, c_int, c_d64, c_arr FROM read_parquet('col_tops_all_types.parquet') LIMIT 15";
                final String expectedLimit = printSql("SELECT id, c_int, c_d64, c_arr FROM t LIMIT 15");

                final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
                try {
                    for (QueryEngine qe : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        sqlExecutionContext.setQueryEngine(qe);
                        for (boolean parallel : new boolean[]{false, true}) {
                            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_READ_PARQUET_ENABLED, String.valueOf(parallel));
                            TestUtils.assertEquals(expected, printSql(readSql));
                            TestUtils.assertEquals(expectedLimit, printSql(limitSql));
                        }
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_PARALLEL_READ_PARQUET_ENABLED, "true");
                    sqlExecutionContext.setQueryEngine(prevEngine);
                }
            } finally {
                inputRoot = prevInputRoot;
            }
        });
    }

    @Test
    public void testReadParquetOversizedFileUsesParallelPageFrameScanOnLegacyAndBatch() throws Exception {
        assertMemoryLeak(() -> {
            final File exportDir = temp.newFolder("pq_oversized_" + System.nanoTime());
            final String prevInputRoot = inputRoot;
            inputRoot = exportDir.getAbsolutePath();
            try {
                execute("CREATE TABLE src (id INT, grp INT, tag SYMBOL, payload VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("""
                        INSERT INTO src
                        SELECT
                            x::INT,
                            (x % 17)::INT,
                            ('tag_' || (x % 11))::SYMBOL,
                            rpad('row_' || x::VARCHAR || '_', 160, 'a')::VARCHAR,
                            timestamp_sequence('2024-02-01T00:00:00Z', 1_000)
                        FROM long_sequence(10_000)
                        """);
                execute("ALTER TABLE src ADD COLUMN late_val LONG");
                execute("ALTER TABLE src ADD COLUMN late_vc VARCHAR");
                execute("""
                        INSERT INTO src
                        SELECT
                            (10_000 + x)::INT,
                            (x % 17)::INT,
                            ('tag_' || (x % 11))::SYMBOL,
                            rpad('late_' || x::VARCHAR || '_', 160, 'b')::VARCHAR,
                            timestamp_sequence('2024-02-01T01:00:00Z', 1_000),
                            x * 10L,
                            'late_v_' || x::VARCHAR
                        FROM long_sequence(2_000)
                        """);

                final File pqFile = new File(exportDir, "oversized.parquet");
                try (
                        var reader = engine.getReader("src");
                        PartitionDescriptor descriptor = new PartitionDescriptor();
                        Path pqPath = new Path()
                ) {
                    PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
                    pqPath.of(pqFile.getAbsolutePath());
                    PartitionEncoder.encodeWithOptions(
                            descriptor,
                            pqPath,
                            0L,
                            true,
                            false,
                            1_000,
                            8_192,
                            1,
                            0L,
                            0,
                            0.01,
                            0.0,
                            -1,
                            -1L,
                            -1L
                    );
                }

                final long fileBytes = Files.size(pqFile.toPath());
                Assert.assertTrue("expected multi-row-group parquet file > 64 KiB, got " + fileBytes, fileBytes > 64_000L);

                // Force file size above the snapshot cap so LEGACY parallel read_parquet()
                // must stream bounded extents via IoParquetFile instead of falling back to serial.
                final long cap = fileBytes / 4L;
                final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
                ParquetFooterCache.setMaxSnapshotFileBytesForTest(cap);
                try {
                    setProperty(PropertyKey.CAIRO_SQL_PARALLEL_READ_PARQUET_ENABLED, "true");
                    final String aggSql = """
                            SELECT
                                count() cnt,
                                sum(id) sum_id,
                                sum(late_val) sum_late,
                                count(late_vc) cnt_late_vc,
                                sum(length(payload)) sum_payload_len
                            FROM read_parquet('oversized.parquet')
                            """;
                    final String expectedAgg = printSql("""
                            SELECT
                                count() cnt,
                                sum(id) sum_id,
                                sum(late_val) sum_late,
                                count(late_vc) cnt_late_vc,
                                sum(length(payload)) sum_payload_len
                            FROM src
                            """);

                    final String filterSql = """
                            SELECT grp, count() c, sum(id) s
                            FROM read_parquet('oversized.parquet')
                            WHERE id >= 2_500 AND id <= 11_000
                            ORDER BY grp
                            """;
                    final String expectedFilter = printSql("""
                            SELECT grp, count() c, sum(id) s
                            FROM src
                            WHERE id >= 2_500 AND id <= 11_000
                            ORDER BY grp
                            """);

                    // Verify LEGACY uses PageFrame (parallel) scan rather than serial ReadParquetRecordCursor.
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    assertQuery("SELECT count() FROM read_parquet('oversized.parquet') WHERE id > 0")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("parquet page frame scan")
                            .returns("count\n12000\n");

                    final String dictFilterSql = """
                            SELECT count() c, sum(id) s, sum(length(payload)) p
                            FROM read_parquet('oversized.parquet')
                            WHERE tag = 'tag_5' AND grp = 3
                            """;
                    final String expectedDictFilter = printSql("""
                            SELECT count() c, sum(id) s, sum(length(payload)) p
                            FROM src
                            WHERE tag = 'tag_5' AND grp = 3
                            """);

                    for (QueryEngine qe : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        sqlExecutionContext.setQueryEngine(qe);
                        assertQuery(aggSql).noLeakCheck().noRandomAccess().expectSize().returns(expectedAgg);
                        TestUtils.assertEquals(expectedFilter, printSql(filterSql));
                        TestUtils.assertEquals(expectedDictFilter, printSql(dictFilterSql));
                        TestUtils.assertEquals(
                                """
                                        id\tlate_val\tlate_vc
                                        1\tnull\t
                                        5000\tnull\t
                                        10001\t10\tlate_v_1
                                        12000\t20000\tlate_v_2000
                                        """,
                                printSql("SELECT id, late_val, late_vc FROM read_parquet('oversized.parquet') WHERE id IN (1, 5000, 10001, 12000) ORDER BY id")
                        );
                    }

                    // Exercise windowed memory-capped decoding (windowPageBytes + ParquetDecodeProgress +
                    // dictionary filtering + decodeRowGroupPacked) on the oversized ioFile-backed parquet file.
                    setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 64L << 10);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
                    try {
                        for (QueryEngine qe : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                            sqlExecutionContext.setQueryEngine(qe);
                            assertQuery(aggSql).noLeakCheck().noRandomAccess().expectSize().returns(expectedAgg);
                            TestUtils.assertEquals(expectedDictFilter, printSql(dictFilterSql));
                            TestUtils.assertEquals(expectedFilter, printSql(filterSql));
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                        setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 32L << 20);
                    }
                } finally {
                    ParquetFooterCache.setMaxSnapshotFileBytesForTest(ParquetFooterCache.DEFAULT_MAX_SNAPSHOT_FILE_BYTES);
                    sqlExecutionContext.setQueryEngine(prevEngine);
                }
            } finally {
                inputRoot = prevInputRoot;
            }
        });
    }

    private String printSql(String sql) throws Exception {
        sink.clear();
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            println(factory, cursor);
        }
        return sink.toString();
    }
}
