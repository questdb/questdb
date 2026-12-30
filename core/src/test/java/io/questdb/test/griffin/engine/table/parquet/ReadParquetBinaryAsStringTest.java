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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cutlass.parquet.CopyExportRequestJob;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.std.BinarySequence;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.atomic.AtomicInteger;

@RunWith(Parameterized.class)
public class ReadParquetBinaryAsStringTest extends AbstractCairoTest {
    private final QueryEngine queryEngine;
    private final boolean isParallel;

    public ReadParquetBinaryAsStringTest(QueryEngine queryEngine, boolean isParallel) {
        this.queryEngine = queryEngine;
        this.isParallel = isParallel;
    }

    @Parameterized.Parameters(name = "engine={0},parallel={1}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][]{
                {QueryEngine.LEGACY, false},
                {QueryEngine.LEGACY, true},
                {QueryEngine.BATCH, false},
                {QueryEngine.BATCH, true},
        });
    }

    @Before
    public void setUp() {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_READ_PARQUET_ENABLED, String.valueOf(isParallel));
        super.setUp();
        inputRoot = root;
    }

    @Test
    public void testBinaryAsStringDefaultAndFalseKeepBinary() throws Exception {
        assertMemoryLeak(() -> {
            writeBinarySampleTable("bin_src");
            encodeParquet("bin_src", "bin_sample.parquet", 3);

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(queryEngine);
            try {
                try (RecordCursorFactory factory = select("SELECT * FROM read_parquet('bin_sample.parquet')")) {
                    final RecordMetadata meta = factory.getMetadata();
                    Assert.assertEquals(ColumnType.INT, meta.getColumnType("id"));
                    Assert.assertEquals(ColumnType.BINARY, meta.getColumnType("url"));
                    Assert.assertEquals(ColumnType.VARCHAR, meta.getColumnType("tag"));
                }
                try (RecordCursorFactory factory = select("SELECT * FROM read_parquet('bin_sample.parquet', false)")) {
                    final RecordMetadata meta = factory.getMetadata();
                    Assert.assertEquals(ColumnType.BINARY, meta.getColumnType("url"));
                }
                // Same file queried immediately after with true must not collide in ParquetFooterCache.
                try (RecordCursorFactory factory = select("SELECT * FROM read_parquet('bin_sample.parquet', true)")) {
                    final RecordMetadata meta = factory.getMetadata();
                    Assert.assertEquals(ColumnType.VARCHAR, meta.getColumnType("url"));
                    Assert.assertEquals(ColumnType.VARCHAR, meta.getColumnType("tag"));
                }
                // Querying again with false still exposes BINARY.
                try (RecordCursorFactory factory = select("SELECT * FROM read_parquet('bin_sample.parquet', false)")) {
                    Assert.assertEquals(ColumnType.BINARY, factory.getMetadata().getColumnType("url"));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testBinaryAsStringFilterLikeRegexGroupByAndRowGroupPruning() throws Exception {
        assertMemoryLeak(() -> {
            writeBinarySampleTable("bin_src");
            // 2 rows per row group across 4 row groups so equality/range predicates prune row groups.
            encodeParquet("bin_src", "bin_rg.parquet", 2);

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(queryEngine);
            try {
                assertQuery("SELECT id, url, length_bytes(url) AS len FROM read_parquet('bin_rg.parquet', true) ORDER BY id")
                        .noLeakCheck()
                        .expectSize()
                        .supportsRandomAccess(queryEngine == QueryEngine.LEGACY)
                        .returns("""
                                id\turl\tlen
                                1\t\t-1
                                2\t\t0
                                3\tabc\t3
                                4\thttps://www.google.com/search?q=questdb\t39
                                5\thttps://news.google.com/top\t27
                                6\t北京_clickbench\t17
                                7\tabc\t3
                                8\thttps://example.org/page\t24
                                """);

                // LIKE filter
                assertQuery("SELECT id, url FROM read_parquet('bin_rg.parquet', true) WHERE url LIKE '%google%' ORDER BY id")
                        .noLeakCheck()
                        .supportsRandomAccess(queryEngine == QueryEngine.LEGACY)
                        .returns("""
                                id\turl
                                4\thttps://www.google.com/search?q=questdb
                                5\thttps://news.google.com/top
                                """);

                // Regex filter
                assertQuery("SELECT id, url FROM read_parquet('bin_rg.parquet', true) WHERE url ~ 'google\\.com/(search|top)' ORDER BY id")
                        .noLeakCheck()
                        .supportsRandomAccess(queryEngine == QueryEngine.LEGACY)
                        .returns("""
                                id\turl
                                4\thttps://www.google.com/search?q=questdb
                                5\thttps://news.google.com/top
                                """);

                // Equality pushdown & row-group pruning
                assertQuery("SELECT id, url FROM read_parquet('bin_rg.parquet', true) WHERE url = 'https://example.org/page'")
                        .noLeakCheck()
                        .supportsRandomAccess(queryEngine == QueryEngine.LEGACY && isParallel)
                        .returns("""
                                id\turl
                                8\thttps://example.org/page
                                """);

                // IS NULL vs empty string distinction
                assertQuery("SELECT count() FROM read_parquet('bin_rg.parquet', true) WHERE url IS NULL")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("""
                                count
                                1
                                """);
                assertQuery("SELECT count() FROM read_parquet('bin_rg.parquet', true) WHERE url = ''")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("""
                                count
                                1
                                """);
                assertQuery("SELECT count() FROM read_parquet('bin_rg.parquet', true) WHERE url IS NOT NULL")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("""
                                count
                                7
                                """);

                // GROUP BY over coerced BINARY column + parquet_scan alias
                assertQuery("SELECT url, count() AS c FROM parquet_scan('bin_rg.parquet', true) WHERE url IS NOT NULL GROUP BY url ORDER BY c DESC, url ASC")
                        .noLeakCheck()
                        .expectSize(queryEngine == QueryEngine.LEGACY)
                        .supportsRandomAccess(queryEngine == QueryEngine.LEGACY)
                        .returns("""
                                url\tc
                                abc\t2
                                \t1
                                https://example.org/page\t1
                                https://news.google.com/top\t1
                                https://www.google.com/search?q=questdb\t1
                                北京_clickbench\t1
                                """);
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testDefaultFalseRejectsReplacedBinaryFileForVarcharSchema() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE v_src (id INT, payload VARCHAR)");
            execute("INSERT INTO v_src VALUES (1, 'hello')");
            encodeParquet("v_src", "swap.parquet", 1);

            execute("CREATE TABLE b_src (id INT, payload BINARY)");
            try (TableWriter writer = newOffPoolWriter("b_src")) {
                final TableWriter.Row row = writer.newRow();
                row.putInt(0, 1);
                row.putBin(1, new ByteArrayBinarySequence("hello".getBytes(StandardCharsets.UTF_8)));
                row.append();
                writer.commit();
            }

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(queryEngine);
            try {
                try (RecordCursorFactory factory = select("SELECT id, payload FROM read_parquet('swap.parquet')")) {
                    // Replace file with one where payload is BINARY instead of VARCHAR.
                    encodeParquet("b_src", "swap.parquet", 1);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        cursor.hasNext();
                        Assert.fail("expected TableReferenceOutOfDateException when binary_as_string is false");
                    } catch (TableReferenceOutOfDateException expected) {
                        // expected
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testReadParquetAvoidsMmapForTruncationSafety() throws Exception {
        // P0-16b: external read_parquet() reads strictly via pread (never mmap/madvise) so
        // concurrent in-place truncation or overwrite of external files cannot raise SIGBUS.
        final AtomicInteger mmapCalls = new AtomicInteger();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (memoryTag == io.questdb.std.MemoryTag.MMAP_PARQUET_PARTITION_DECODER) {
                    mmapCalls.incrementAndGet();
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }
        };
        assertMemoryLeak(ff, () -> {
            writeBinarySampleTable("madv_src");
            encodeParquet("madv_src", "madv_sample.parquet", 4);
            mmapCalls.set(0);

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(queryEngine);
            try {
                assertQuery("SELECT count() FROM read_parquet('madv_sample.parquet', true)")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("""
                                count
                                8
                                """);
                Assert.assertEquals(
                        "external read_parquet must not call mmap",
                        0,
                        mmapCalls.get()
                );
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testRejectsNonBooleanSecondArgument() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_err (id INT)");
            execute("INSERT INTO t_err VALUES (1)");
            encodeParquet("t_err", "err.parquet", 1);

            assertException(
                    "SELECT * FROM read_parquet('err.parquet', 'true')",
                    14,
                    "there is no matching function `read_parquet` with the argument types: (STRING, STRING)"
            );
        });
    }

    @Test
    public void testNonUtf8RawBytesWithBinaryAsString() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE raw_bin_src (id INT, payload BINARY)");
            final byte[] rawBytes = new byte[]{(byte) 0xFF, (byte) 0xFE, 0x00, (byte) 0x80};
            final byte[] asciiBytes = "hello".getBytes(StandardCharsets.UTF_8);
            try (TableWriter writer = newOffPoolWriter("raw_bin_src")) {
                TableWriter.Row row = writer.newRow();
                row.putInt(0, 1);
                row.append();

                row = writer.newRow();
                row.putInt(0, 2);
                row.putBin(1, new ByteArrayBinarySequence(rawBytes));
                row.append();

                row = writer.newRow();
                row.putInt(0, 3);
                row.putBin(1, new ByteArrayBinarySequence(asciiBytes));
                row.append();
                writer.commit();
            }
            encodeParquet("raw_bin_src", "raw_bin.parquet", 2);

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(queryEngine);
            try {
                assertQuery("SELECT id, length_bytes(payload) AS len FROM read_parquet('raw_bin.parquet', true) ORDER BY id")
                        .noLeakCheck()
                        .expectSize()
                        .supportsRandomAccess(queryEngine == QueryEngine.LEGACY)
                        .returns("""
                                id\tlen
                                1\t-1
                                2\t4
                                3\t5
                                """);

                try (RecordCursorFactory factory = select("SELECT id, payload FROM read_parquet('raw_bin.parquet', true) ORDER BY id");
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record rec = cursor.getRecord();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, rec.getInt(0));
                    Assert.assertNull(rec.getVarcharA(1));

                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(2, rec.getInt(0));
                    final Utf8Sequence rawVal = rec.getVarcharA(1);
                    Assert.assertNotNull(rawVal);
                    Assert.assertEquals(rawBytes.length, rawVal.size());
                    for (int i = 0; i < rawBytes.length; i++) {
                        Assert.assertEquals("raw byte mismatch at index " + i, rawBytes[i], rawVal.byteAt(i));
                    }

                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(3, rec.getInt(0));
                    final Utf8Sequence asciiVal = rec.getVarcharA(1);
                    Assert.assertNotNull(asciiVal);
                    Assert.assertEquals("hello", asciiVal.toString());
                    Assert.assertFalse(cursor.hasNext());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testNullSecondArgumentKeepsBinary() throws Exception {
        assertMemoryLeak(() -> {
            writeBinarySampleTable("bin_null_arg_src");
            encodeParquet("bin_null_arg_src", "bin_null_arg.parquet", 4);

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(queryEngine);
            try {
                try (RecordCursorFactory factory = select("SELECT * FROM read_parquet('bin_null_arg.parquet', NULL)")) {
                    final RecordMetadata meta = factory.getMetadata();
                    Assert.assertEquals(ColumnType.BINARY, meta.getColumnType("url"));
                    Assert.assertEquals(ColumnType.VARCHAR, meta.getColumnType("tag"));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testCopyExportAndExplainBinaryAsString() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_COPY_EXPORT_ROOT, root);
        assertMemoryLeak(() -> {
            writeBinarySampleTable("bin_exp_src");
            encodeParquet("bin_exp_src", "bin_exp_src.parquet", 3);

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(queryEngine);
            try {
                // L3: EXPLAIN emits binaryAsString only when true.
                final String explainTrue = explain("SELECT * FROM read_parquet('bin_exp_src.parquet', true)");
                Assert.assertTrue("expected binaryAsString in EXPLAIN when true:\n" + explainTrue,
                        Chars.contains(explainTrue, "binaryAsString"));
                final String explainDefault = explain("SELECT * FROM read_parquet('bin_exp_src.parquet')");
                Assert.assertFalse("unexpected binaryAsString in EXPLAIN by default:\n" + explainDefault,
                        Chars.contains(explainDefault, "binaryAsString"));
                final String explainFalse = explain("SELECT * FROM read_parquet('bin_exp_src.parquet', false)");
                Assert.assertFalse("unexpected binaryAsString in EXPLAIN when false:\n" + explainFalse,
                        Chars.contains(explainFalse, "binaryAsString"));

                // COPY export from read_parquet(..., true) writes url cleanly as VARCHAR.
                try (RecordCursorFactory factory = select("COPY (SELECT id, url FROM read_parquet('bin_exp_src.parquet', true) ORDER BY id) TO 'bin_exp_out' WITH FORMAT PARQUET");
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                }
                try (CopyExportRequestJob job = new CopyExportRequestJob(engine)) {
                    Assert.assertTrue("expected export job to pick up task", job.run());
                }

                try (RecordCursorFactory factory = select("SELECT id, url FROM read_parquet('bin_exp_out.parquet')")) {
                    Assert.assertEquals(ColumnType.VARCHAR, factory.getMetadata().getColumnType("url"));
                }
                assertQuery("SELECT id, url FROM read_parquet('bin_exp_out.parquet') ORDER BY id")
                        .noLeakCheck()
                        .expectSize()
                        .supportsRandomAccess(queryEngine == QueryEngine.LEGACY)
                        .returns("""
                                id\turl
                                1\t
                                2\t
                                3\tabc
                                4\thttps://www.google.com/search?q=questdb
                                5\thttps://news.google.com/top
                                6\t北京_clickbench
                                7\tabc
                                8\thttps://example.org/page
                                """);
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testRleDictionaryEncodedBinaryColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE rle_bin_src (id INT, url BINARY PARQUET(RLE_DICTIONARY))");
            final String[] dictVals = {
                    null,
                    "",
                    "abc",
                    "https://example.org/rle_dict_value",
                    "北京_rle_dict"
            };
            try (TableWriter writer = newOffPoolWriter("rle_bin_src")) {
                for (int i = 0; i < 100; i++) {
                    final TableWriter.Row row = writer.newRow();
                    row.putInt(0, i + 1);
                    final String val = dictVals[i % dictVals.length];
                    if (val != null) {
                        row.putBin(1, new ByteArrayBinarySequence(val.getBytes(StandardCharsets.UTF_8)));
                    }
                    row.append();
                }
                writer.commit();
            }
            encodeParquet("rle_bin_src", "rle_bin.parquet", 50);

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(queryEngine);
            try {
                assertQuery("SELECT count() FROM read_parquet('rle_bin.parquet', true) WHERE url = 'https://example.org/rle_dict_value'")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("""
                                count
                                20
                                """);
                assertQuery("SELECT count() FROM read_parquet('rle_bin.parquet', true) WHERE url LIKE '%rle_dict%'")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("""
                                count
                                40
                                """);
                assertQuery("SELECT count() FROM read_parquet('rle_bin.parquet', true) WHERE url IS NULL")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("""
                                count
                                20
                                """);
                assertQuery("SELECT url, count() AS c FROM read_parquet('rle_bin.parquet', true) GROUP BY url ORDER BY url")
                        .noLeakCheck()
                        .expectSize(queryEngine == QueryEngine.LEGACY)
                        .supportsRandomAccess(queryEngine == QueryEngine.LEGACY)
                        .returns("""
                                url\tc
                                \t20
                                \t20
                                abc\t20
                                https://example.org/rle_dict_value\t20
                                北京_rle_dict\t20
                                """);
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    private String explain(String sql) throws Exception {
        final StringSink sink = new StringSink();
        try (RecordCursorFactory factory = select("EXPLAIN " + sql);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink, false, false);
        }
        return sink.toString();
    }

    private static void encodeParquet(String tableName, String fileName, long rowGroupSize) {
        try (
                Path path = new Path();
                PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                TableReader reader = engine.getReader(tableName)
        ) {
            path.of(root).concat(fileName);
            PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
            PartitionEncoder.encodeWithOptions(
                    partitionDescriptor,
                    path,
                    ParquetCompression.COMPRESSION_UNCOMPRESSED,
                    true,
                    false,
                    rowGroupSize,
                    0,
                    ParquetVersion.PARQUET_VERSION_V1,
                    0.0
            );
        }
    }

    private void writeBinarySampleTable(String tableName) throws Exception {
        execute("CREATE TABLE " + tableName + " (id INT, url BINARY, tag VARCHAR)");
        final String[] urls = {
                null,
                "",
                "abc",
                "https://www.google.com/search?q=questdb",
                "https://news.google.com/top",
                "北京_clickbench",
                "abc",
                "https://example.org/page",
        };
        try (TableWriter writer = newOffPoolWriter(tableName)) {
            for (int i = 0; i < urls.length; i++) {
                final TableWriter.Row row = writer.newRow();
                row.putInt(0, i + 1);
                if (urls[i] != null) {
                    row.putBin(1, new ByteArrayBinarySequence(urls[i].getBytes(StandardCharsets.UTF_8)));
                }
                row.putVarchar(2, new Utf8String("t" + (i + 1)));
                row.append();
            }
            writer.commit();
        }
    }

    private static final class ByteArrayBinarySequence implements BinarySequence {
        private final byte[] bytes;

        private ByteArrayBinarySequence(byte[] bytes) {
            this.bytes = bytes;
        }

        @Override
        public byte byteAt(long index) {
            return bytes[(int) index];
        }

        @Override
        public long length() {
            return bytes.length;
        }
    }
}
