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
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.std.BinarySequence;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.str.Path;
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
    public void testReadParquetAdvisesRandomOnMmap() throws Exception {
        final AtomicInteger randomAdviceCalls = new AtomicInteger();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public void madvise(long address, long len, int advise) {
                if (address != 0 && len > 0 && advise == Files.POSIX_MADV_RANDOM) {
                    randomAdviceCalls.incrementAndGet();
                }
                super.madvise(address, len, advise);
            }
        };
        assertMemoryLeak(ff, () -> {
            writeBinarySampleTable("madv_src");
            encodeParquet("madv_src", "madv_sample.parquet", 4);
            randomAdviceCalls.set(0);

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
                Assert.assertTrue(
                        "expected read_parquet mmap to advise POSIX_MADV_RANDOM",
                        randomAdviceCalls.get() >= 1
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
