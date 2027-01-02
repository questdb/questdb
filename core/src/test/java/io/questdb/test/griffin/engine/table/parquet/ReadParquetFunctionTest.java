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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.SelectedRecordCursorFactory;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.std.DirectIntList;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.nanotime.Nanos;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static io.questdb.cairo.TableUtils.PARQUET_PARTITION_NAME;
import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;

@RunWith(Parameterized.class)
public class ReadParquetFunctionTest extends AbstractCairoTest {
    private final boolean parallel;

    public ReadParquetFunctionTest(boolean parallel) {
        this.parallel = parallel;
    }

    @Parameterized.Parameters(name = "parallel={0}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][]{
                {true},
                {false},
        });
    }

    @Before
    public void setUp() {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_READ_PARQUET_ENABLED, String.valueOf(parallel));
        super.setUp();
        inputRoot = root;
    }

    @Test
    public void testBatchFileSchemaChangeReloadsWithoutMmap() throws Exception {
        // External read_parquet() files are read strictly via pread (never mmap/munmap) to prevent
        // SIGBUS on concurrent truncation/overwrite (P0-16b); verify schema replacement still throws
        // TableReferenceOutOfDateException cleanly with zero mmap/munmap calls and zero leaks.
        final AtomicInteger mmapCalls = new AtomicInteger();
        final AtomicInteger munmapCalls = new AtomicInteger();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (memoryTag == MemoryTag.MMAP_PARQUET_PARTITION_DECODER) {
                    mmapCalls.incrementAndGet();
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public void munmap(long address, long size, int memoryTag) {
                if (memoryTag == MemoryTag.MMAP_PARQUET_PARTITION_DECODER) {
                    munmapCalls.incrementAndGet();
                }
                super.munmap(address, size, memoryTag);
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE x AS (SELECT 7 AS id FROM long_sequence(1))");
            execute("CREATE TABLE y AS (SELECT 9 AS replacement FROM long_sequence(1))");
            encodeParquet("x", "change.parquet", 1);
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                try (
                        Path path = new Path();
                        RecordCursorFactory factory = select("SELECT id + 1 FROM read_parquet('change.parquet')")
                ) {
                    path.of(root).concat("change.parquet").$();
                    ff.remove(path.$());
                    encodeParquet("y", "change.parquet", 1);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        cursor.hasNext();
                        Assert.fail("expected a schema change");
                    } catch (TableReferenceOutOfDateException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), path.asAsciiCharSequence());
                    }
                }
                Assert.assertEquals(0, mmapCalls.get());
                Assert.assertEquals(0, munmapCalls.get());
                assertQuery("SELECT * FROM read_parquet('change.parquet')")
                        .expectSize()
                        .noRandomAccess()
                        .returns("replacement\n9\n");
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testBloomFilterPushdown() throws Exception {
        assertMemoryLeak(() -> {
            final long rows = 5000;
            execute("CREATE TABLE x AS (SELECT" +
                    " CAST(x AS INT) AS id," +
                    " CAST('val_' || x AS VARCHAR) AS name," +
                    " rnd_uuid4() AS uid," +
                    " (CASE WHEN x = 7 THEN 'A' WHEN x % 2 = 0 THEN '0' ELSE 'Z' END)::SYMBOL AS k," +
                    " timestamp_sequence(0, 1_000_000) AS ts" +
                    " FROM long_sequence(" + rows + "))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x");
                    DirectIntList bloomFilterColumnIndexes = new DirectIntList(4, MemoryTag.NATIVE_DEFAULT)
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                bloomFilterColumnIndexes.add(0);
                bloomFilterColumnIndexes.add(1);
                bloomFilterColumnIndexes.add(2);
                bloomFilterColumnIndexes.add(3);

                PartitionEncoder.encodeWithOptions(
                        partitionDescriptor,
                        path,
                        ParquetCompression.COMPRESSION_UNCOMPRESSED,
                        true,
                        false,
                        1000,
                        0,
                        ParquetVersion.PARQUET_VERSION_V1,
                        bloomFilterColumnIndexes.getAddress(),
                        (int) bloomFilterColumnIndexes.size(),
                        0.01,
                        0.0,
                        -1,
                        -1L,
                        -1L
                );
                Assert.assertTrue(Files.exists(path.$()));
                // Every row group's min/max spans A and B. Only the first group's bloom contains A.
                final QueryEngine previous = sqlExecutionContext.getQueryEngine();
                try {
                    for (QueryEngine mode : QueryEngine.values()) {
                        sqlExecutionContext.setQueryEngine(mode);
                        ParquetRowGroupFilter.resetRowGroupsSkipped();
                        try (RecordCursorFactory factory = select("SELECT id FROM read_parquet('x.parquet') WHERE k IN ('A','B')");
                             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(7, cursor.getRecord().getInt(0));
                            Assert.assertFalse(cursor.hasNext());
                        }
                        Assert.assertEquals(4, ParquetRowGroupFilter.getRowGroupsSkipped());
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previous);
                }
                ParquetRowGroupFilter.resetRowGroupsSkipped();
                assertQuery("SELECT id FROM read_parquet('x.parquet') WHERE id = -999")
                        .noLeakCheck()
                        .supportsRandomAccess(parallel)
                        .returns("id\n");
                Assert.assertTrue(ParquetRowGroupFilter.getRowGroupsSkipped() > 0);

                assertQuery("SELECT id FROM read_parquet('x.parquet') WHERE id = 42")
                        .noLeakCheck()
                        .supportsRandomAccess(parallel)
                        .returns("id\n42\n");
                ParquetRowGroupFilter.resetRowGroupsSkipped();
                assertQuery("SELECT name FROM read_parquet('x.parquet') WHERE name = 'no_such_value'")
                        .noLeakCheck()
                        .supportsRandomAccess(parallel)
                        .returns("name\n");
                Assert.assertTrue(ParquetRowGroupFilter.getRowGroupsSkipped() > 0);

                assertQuery("SELECT name FROM read_parquet('x.parquet') WHERE name = 'val_100'")
                        .noLeakCheck()
                        .supportsRandomAccess(parallel)
                        .returns("name\nval_100\n");

                ParquetRowGroupFilter.resetRowGroupsSkipped();
                assertQuery("SELECT id FROM read_parquet('x.parquet') WHERE id IN (-1, -2, -3)")
                        .noLeakCheck()
                        .supportsRandomAccess(parallel)
                        .returns("id\n");
                Assert.assertTrue(ParquetRowGroupFilter.getRowGroupsSkipped() > 0);

                ParquetRowGroupFilter.resetRowGroupsSkipped();
                bindVariableService.clear();
                bindVariableService.setInt("v", -999);
                assertQuery("SELECT id FROM read_parquet('x.parquet') WHERE id = :v")
                        .noLeakCheck()
                        .supportsRandomAccess(parallel)
                        .returns("id\n");
                Assert.assertTrue(ParquetRowGroupFilter.getRowGroupsSkipped() > 0);

                bindVariableService.clear();
                bindVariableService.setInt("v", 42);
                assertQuery("SELECT id FROM read_parquet('x.parquet') WHERE id = :v")
                        .noLeakCheck()
                        .supportsRandomAccess(parallel)
                        .returns("id\n42\n");

                ParquetRowGroupFilter.resetRowGroupsSkipped();
                bindVariableService.clear();
                bindVariableService.setStr("v", "no_such_value");
                assertQuery("SELECT name FROM read_parquet('x.parquet') WHERE name = :v")
                        .noLeakCheck()
                        .supportsRandomAccess(parallel)
                        .returns("name\n");
                Assert.assertTrue(ParquetRowGroupFilter.getRowGroupsSkipped() > 0);

                ParquetRowGroupFilter.resetRowGroupsSkipped();
                bindVariableService.clear();
                bindVariableService.setInt(0, -999);
                assertQuery("SELECT id FROM read_parquet('x.parquet') WHERE id = $1")
                        .noLeakCheck()
                        .supportsRandomAccess(parallel)
                        .returns("id\n");
                Assert.assertTrue(ParquetRowGroupFilter.getRowGroupsSkipped() > 0);

                ParquetRowGroupFilter.resetRowGroupsSkipped();
                assertQuery("SELECT id FROM read_parquet('x.parquet') WHERE id IS NULL")
                        .noLeakCheck()
                        .supportsRandomAccess(parallel)
                        .returns("id\n");
                Assert.assertTrue(ParquetRowGroupFilter.getRowGroupsSkipped() > 0);

                assertQuery("SELECT COUNT(*) cnt FROM read_parquet('x.parquet') WHERE id IS NOT NULL")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("cnt\n" + rows + "\n");

                ParquetRowGroupFilter.resetRowGroupsSkipped();
                assertQuery("SELECT COUNT(*) cnt FROM read_parquet('x.parquet') WHERE id BETWEEN 10 AND 1")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("cnt\n10\n");

                ParquetRowGroupFilter.resetRowGroupsSkipped();
                assertQuery("SELECT COUNT(*) cnt FROM read_parquet('x.parquet') WHERE id BETWEEN -100 AND -50")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("cnt\n0\n");
                Assert.assertTrue(ParquetRowGroupFilter.getRowGroupsSkipped() > 0);
            }
        });
    }

    @Test
    public void testColumnIdsOtherThanPositions() throws Exception {
        // QuestDB writes the writer index of each column as its field id and leaves dropped columns out:
        // c, of writer index 2, sits at position 1 of the file.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT x::INT a, x * 2 b, (x * 3)::INT c FROM long_sequence(5))");
            execute("ALTER TABLE x DROP COLUMN b");
            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
            }
            Assert.assertEquals("[0,2]", parquetColumnIds("x.parquet"));

            for (String query : new String[]{
                    "SELECT c, a FROM %s",
                    "SELECT a, c, c c2 FROM %s",
                    "SELECT sum(a) s1, sum(c) s2, sum(c2) s3 FROM (SELECT a, c, c c2 FROM %s)"
            }) {
                assertSqlCursors(query.replace("%s", "x"), query.replace("%s", "read_parquet('x.parquet')"));
            }
        });
    }

    @Test
    public void testColumnMapping() throws Exception {
        assertMemoryLeak(() -> {
            final long rows = 10;
            execute("create table x as (select" +
                    " case when x % 2 = 0 then rnd_str(4,4,4,2) end as a_str," +
                    " case when x % 2 = 0 then rnd_long() end as a_long," +
                    " case when x % 2 = 0 then rnd_int() end as an_int," +
                    " rnd_timestamp('2015','2016',2) as a_ts," +
                    " rnd_timestamp_ns('2015','2016',2) as a_ns" +
                    " from long_sequence(" + rows + "))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));
                sink.clear();
                sink.put("select a_ts, a_long from read_parquet('x.parquet')");
                // If projection pushdown is not working, a SelectedRecord operator would appear
                // above the parquet scan in the plan.
                final String expectedPlan = parallel ? """
                        parquet page frame scan
                          columns: a_ts,a_long
                        """ : """
                        parquet file sequential scan
                          columns: a_ts,a_long
                        """;
                assertQuery(sink)
                        .noLeakCheck()
                        .withBatchPlan("""
                                -----------------------------------------------
                                | Id | Operation     | Table        | Workers |
                                -----------------------------------------------
                                |  0 | Function Scan | read_parquet |       1 |
                                -----------------------------------------------
                                
                                  0 - path: 'x.parquet'
                                """)
                        .assertsPlan(expectedPlan);

                assertSqlCursors0("select a_ts, a_long from x");
            }
        });
    }

    @Test
    public void testColumnProjectionDifferentOrder() throws Exception {
        assertMemoryLeak(() -> {
            final long rows = 10;
            execute("create table x as (select" +
                    " rnd_str(4,4,4,2) as a_str," +
                    " rnd_long() as a_long," +
                    " rnd_int() as an_int" +
                    " from long_sequence(" + rows + "))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);

                final String expectedPlan = parallel ? """
                        parquet page frame scan
                          columns: an_int,a_long,a_str
                        """ : """
                        parquet file sequential scan
                          columns: an_int,a_long,a_str
                        """;
                sink.clear();
                sink.put("select an_int, a_long, a_str from read_parquet('x.parquet')");
                assertQuery(sink)
                        .noLeakCheck()
                        .withBatchPlan("""
                                -----------------------------------------------
                                | Id | Operation     | Table        | Workers |
                                -----------------------------------------------
                                |  0 | Function Scan | read_parquet |       1 |
                                -----------------------------------------------
                                
                                  0 - path: 'x.parquet'
                                """)
                        .assertsPlan(expectedPlan);
                assertSqlCursors0("select an_int, a_long, a_str from x");
            }
        });
    }

    @Test
    public void testColumnProjectionDuplicatedColumn() throws Exception {
        // A duplicated/crossed projection (v, ts, v as v2) cannot be pushed down into the
        // parquet reader, so the compiled shape is SelectedRecord over the parquet scan.
        // SelectedRecordCursorFactory.getPageFrameCursor used to cast the base page-frame
        // cursor to TablePageFrameCursor unconditionally, so every page-frame consumer
        // (parquet export, QWP egress, parallel GROUP BY) hit a ClassCastException over the
        // plain ReadParquetPageFrameCursor. The projection wrapper needs nothing
        // table-specific for the plain surface, so it hands out a plain PageFrameCursor
        // wrapper over a non-table base and the projected scan works.
        assertMemoryLeak(() -> {
            final long rows = 10;
            execute("create table x as (select x::int v, (x * 1_000_000)::timestamp ts from long_sequence(" + rows + "))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
            }

            // This white-box check exercises LEGACY SelectedRecordCursorFactory page-frame delegation over read_parquet.
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            try (RecordCursorFactory factory = select("select v, ts, v as v2 from read_parquet('x.parquet')")) {
                RecordCursorFactory f = factory;
                while (f != null && !(f instanceof SelectedRecordCursorFactory)) {
                    f = f.getBaseFactory();
                }
                Assert.assertNotNull("the duplicated projection must compile to SelectedRecord over the parquet scan", f);
                if (parallel) {
                    Assert.assertTrue("projection must keep the parquet base page-frame capability", factory.supportsPageFrameCursor());
                    try (PageFrameCursor cursor = factory.getPageFrameCursor(sqlExecutionContext, ORDER_ASC)) {
                        Assert.assertFalse(
                                "the projection wrapper must not claim TablePageFrameCursor over a non-table base",
                                cursor instanceof TablePageFrameCursor
                        );
                        Assert.assertTrue("the parquet base is external", cursor.isExternal());
                        Assert.assertEquals(
                                "column mapping must be projected to the selected column count",
                                3, cursor.getColumnMapping().getColumnCount()
                        );
                        long frameRows = 0;
                        PageFrame frame;
                        while ((frame = cursor.next()) != null) {
                            Assert.assertEquals(3, frame.getColumnCount());
                            frameRows += frame.getPartitionHi() - frame.getPartitionLo();
                        }
                        Assert.assertEquals("every parquet row must flow through the projection", rows, frameRows);
                        Assert.assertEquals(rows, cursor.size());
                        cursor.toTop();
                        Assert.assertNotNull("the cursor must be reusable after toTop", cursor.next());
                    }
                } else {
                    Assert.assertFalse("the serial parquet scan has no page-frame capability", factory.supportsPageFrameCursor());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }

            assertQuery("select v, ts, v as v2 from read_parquet('x.parquet')")
                    // the parallel scan's page-frame record cursor supports random access, the
                    // serial scan's cursor does not
                    .supportsRandomAccess(parallel)
                    .expectSize()
                    .returns("""
                            v\tts\tv2
                            1\t1970-01-01T00:00:01.000000Z\t1
                            2\t1970-01-01T00:00:02.000000Z\t2
                            3\t1970-01-01T00:00:03.000000Z\t3
                            4\t1970-01-01T00:00:04.000000Z\t4
                            5\t1970-01-01T00:00:05.000000Z\t5
                            6\t1970-01-01T00:00:06.000000Z\t6
                            7\t1970-01-01T00:00:07.000000Z\t7
                            8\t1970-01-01T00:00:08.000000Z\t8
                            9\t1970-01-01T00:00:09.000000Z\t9
                            10\t1970-01-01T00:00:10.000000Z\t10
                            """);
        });
    }

    @Test
    public void testColumnProjectionDuplicatedColumnGroupBy() throws Exception {
        // End-to-end page-frame consumer over the duplicated projection: with parallel
        // read_parquet the GROUP BY consumer drives the projected page frames through
        // SelectedRecordCursorFactory.getPageFrameCursor - the exact seam that used to
        // throw ClassCastException. The serial mode covers the record-cursor fallback.
        assertMemoryLeak(() -> {
            execute("create table x as (select x::int v, (x * 1_000_000)::timestamp ts from long_sequence(10))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
            }

            assertQuery("select sum(v) s1, count(ts) c, sum(v2) s2 from (select v, ts, v as v2 from read_parquet('x.parquet'))")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            s1\tc\ts2
                            55\t10\t55
                            """);
        });
    }

    @Test
    public void testColumnProjectionSingleColumn() throws Exception {
        assertMemoryLeak(() -> {
            final long rows = 10;
            execute("create table x as (select" +
                    " rnd_str(4,4,4,2) as a_str," +
                    " rnd_long() as a_long," +
                    " rnd_int() as an_int" +
                    " from long_sequence(" + rows + "))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                sink.clear();
                sink.put("select a_long from read_parquet('x.parquet')");
                // Select single column
                final String expectedPlan = parallel ? """
                        parquet page frame scan
                          columns: a_long
                        """ : """
                        parquet file sequential scan
                          columns: a_long
                        """;
                assertQuery(sink)
                        .noLeakCheck()
                        .withBatchPlan("""
                                -----------------------------------------------
                                | Id | Operation     | Table        | Workers |
                                -----------------------------------------------
                                |  0 | Function Scan | read_parquet |       1 |
                                -----------------------------------------------
                                
                                  0 - path: 'x.parquet'
                                """)
                        .assertsPlan(expectedPlan);
                assertSqlCursors0("select a_long from x");
            }
        });
    }

    @Test
    public void testColumnProjectionWithExpression() throws Exception {
        assertMemoryLeak(() -> {
            final long rows = 10;
            execute("create table x as (select" +
                    " rnd_str(4,4,4,2) as a_str," +
                    " rnd_long() as a_long," +
                    " rnd_int() as an_int" +
                    " from long_sequence(" + rows + "))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);

                final String expectedPlan = parallel ? """
                        VirtualRecord
                          functions: [a_long+1]
                            parquet page frame scan
                              columns: a_long
                        """ : """
                        VirtualRecord
                          functions: [a_long+1]
                            parquet file sequential scan
                              columns: a_long
                        """;
                assertQuery("select a_long + 1 from read_parquet('x.parquet')")
                        .noLeakCheck()
                        .withBatchPlan("""
                                -------------------------------------------------
                                | Id | Operation       | Table        | Workers |
                                -------------------------------------------------
                                |  0 | Projection      |              |       1 |
                                |  1 | └─Function Scan | read_parquet |       1 |
                                -------------------------------------------------
                                
                                  0 - columns: [a_long + 1 AS column]
                                  1 - path: 'x.parquet'
                                """)
                        .assertsPlan(expectedPlan);
            }
        });
    }

    @Test
    public void testCursor() throws Exception {
        testCursor(false);
    }

    @Test
    public void testCursor_rawArrayEncoding() throws Exception {
        testCursor(true);
    }

    @Test
    public void testData() throws Exception {
        assertMemoryLeak(() -> {
            final long rows = 100_000;
            execute("create table x as (select" +
                    " case when x % 2 = 0 then cast(x as int) end id," +
                    " case when x % 2 = 0 then rnd_int() end as a_long," +
                    " case when x % 2 = 0 then rnd_str(4,4,4,2) end as a_str," +
                    " case when x % 2 = 0 then rnd_varchar(1, 40, 1) end as a_varchar," +
                    " case when x % 2 = 0 then rnd_double_array(1) end as an_array," +
                    " case when x % 2 = 0 then rnd_boolean() end a_boolean," +
                    " case when x % 2 = 0 then rnd_short() end a_short," +
                    " case when x % 2 = 0 then rnd_byte() end a_byte," +
                    " case when x % 2 = 0 then rnd_char() end a_char," +
                    " case when x % 2 = 0 then rnd_uuid4() end a_uuid," +
                    " case when x % 2 = 0 then rnd_double() end a_double," +
                    " case when x % 2 = 0 then rnd_float() end a_float," +
                    " case when x % 2 = 0 then rnd_symbol(4,4,4,2) end as a_sym," +
                    " cast(rnd_timestamp('2015','2016',2) as date) as a_date," +
                    " rnd_long256() a_long256," +
                    " to_long128(rnd_long(), rnd_long()) a_long128," +
                    " rnd_ipv4() a_ip," +
                    " rnd_geohash(4) a_geo_byte," +
                    " rnd_geohash(8) a_geo_short," +
                    " rnd_geohash(16) a_geo_int," +
                    " rnd_geohash(32) a_geo_long," +
                    " rnd_bin(10, 20, 2) a_bin," +
                    " rnd_timestamp('2015','2016',2) as a_ts," +
                    " rnd_timestamp_ns('2015','2016',2) as a_ns," +
                    " from long_sequence(" + rows + "))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("select * from read_parquet('x.parquet')");
                assertSqlCursors0("x");
            }
        });
    }

    @Test
    public void testDecimalPushdownAcrossPhysicalEncodings() throws Exception {
        assertMemoryLeak(() -> {
            // PyArrow writes each column at the narrowest physical width its precision allows:
            // INT32/INT64 with store_decimal_as_integer, a FIXED_LEN_BYTE_ARRAY of 1 to 17 bytes
            // otherwise. Every column holds the same values in four row groups:
            // [-9.0, -5.0], [-1.5, 2.5] plus a NULL at id 7, [3.0, 7.0] and [8.0, 9.9].
            final String[] predicates = {
                    "%s = 5", "13\n", "3",
                    "%s = -7", "3\n", "3",
                    "%s = 2.5m", "10\n", "3",
                    "%s = 2.50m", "10\n", "3",
                    "%s = 5 OR %s = -8.5m", "2\n13\n", "2",
                    "%s = -7 OR %s = NULL", "3\n7\n", "2",
                    "%s = NULL", "7\n", "3",
                    "%s < 0", "1\n2\n3\n4\n5\n6\n", "2",
                    "%s < -6.5m", "1\n2\n3\n", "3",
                    "%s <= -5", "1\n2\n3\n4\n5\n", "3",
                    "%s > 7", "16\n17\n18\n19\n20\n", "3",
                    "7 < %s", "16\n17\n18\n19\n20\n", "3",
                    "%s >= 7", "15\n16\n17\n18\n19\n20\n", "2",
                    "%s >= -1.50m", "6\n8\n9\n10\n11\n12\n13\n14\n15\n16\n17\n18\n19\n20\n", "1",
                    "%s > 2.55m", "11\n12\n13\n14\n15\n16\n17\n18\n19\n20\n", "0",
                    "%s > -1 AND %s < 3", "8\n9\n10\n", "3",
                    "%s > 9.9m", "", "4",
            };
            for (String fixture : new String[]{"decimal_int_physical.parquet", "decimal_flba_physical.parquet"}) {
                copyParquetFixture("/parquet/", fixture);
                for (String column : new String[]{"d2", "d4", "d5", "d9", "d11", "d18", "d25", "d40"}) {
                    for (int i = 0; i < predicates.length; i += 3) {
                        assertIdsAndRowGroupsSkipped(
                                "SELECT id FROM read_parquet('" + fixture + "') WHERE " + predicates[i].replace("%s", column),
                                "id\n" + predicates[i + 1],
                                Integer.parseInt(predicates[i + 2])
                        );
                    }
                }
            }
        });
    }

    @Test
    public void testDecimalPushdownIgnoresSignedByteLegacyStatistics() throws Exception {
        assertMemoryLeak(() -> {
            // parquet-mr 1.8.2 records [2.00, 24.00] in the deprecated min/max of this
            // FIXED_LEN_BYTE_ARRAY(11) column, which holds 1.00 to 24.00.
            copyParquetFixture("/sqllogictest/data/parquet-testing/decimal/", "fixed_length_decimal.parquet");
            assertIdsAndRowGroupsSkipped("SELECT value FROM read_parquet('fixed_length_decimal.parquet') WHERE value < 1.5m", "value\n1.00\n", 0);
            assertIdsAndRowGroupsSkipped("SELECT value FROM read_parquet('fixed_length_decimal.parquet') WHERE value = 1", "value\n1.00\n", 0);
            // The same writer's INT64 statistics are numeric and keep pruning.
            copyParquetFixture("/sqllogictest/data/parquet-testing/decimal/", "int64_decimal.parquet");
            assertIdsAndRowGroupsSkipped(
                    "SELECT value FROM read_parquet('int64_decimal.parquet') WHERE value < 10",
                    """
                            value
                            1.00
                            2.00
                            3.00
                            4.00
                            5.00
                            6.00
                            7.00
                            8.00
                            9.00
                            """,
                    0
            );
            assertIdsAndRowGroupsSkipped("SELECT value FROM read_parquet('int64_decimal.parquet') WHERE value > 24", "value\n", 1);
        });
    }

    @Test
    public void testDeprecatedStringStatisticsKeepNonAsciiRows() throws Exception {
        assertMemoryLeak(() -> {
            // parquet-mr 1.8.1 wrote only the deprecated min/max for `comments`, ordered by signed
            // bytes: its upper bound starts with 't' although 82 values start with a non-ASCII byte.
            copyParquetFixture("/sqllogictest/data/parquet-testing/", "userdata1.parquet");
            assertRowGroupsSkipped("SELECT count() FROM read_parquet('userdata1.parquet') WHERE comments > 'u'", "count\n82\n", 0);

            // QuestDB writes min_value/max_value, which order UTF-8 bytes unsigned and keep pruning.
            execute("CREATE TABLE x (v VARCHAR)");
            execute("INSERT INTO x VALUES ('a'), ('bé'), ('bz')");
            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("current_stats.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encodeWithOptions(
                        partitionDescriptor,
                        path,
                        ParquetCompression.COMPRESSION_UNCOMPRESSED,
                        true,
                        false,
                        100,
                        0,
                        ParquetVersion.PARQUET_VERSION_V1,
                        0.0
                );
            }
            assertIdsAndRowGroupsSkipped("SELECT v FROM read_parquet('current_stats.parquet') WHERE v > 'bz'", "v\nbé\n", 0);
            assertIdsAndRowGroupsSkipped("SELECT v FROM read_parquet('current_stats.parquet') WHERE v > 'c'", "v\n", 1);
        });
    }

    @Test
    public void testDesignatedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            final long rows = 100;
            execute(
                    "create table x as (select" +
                            " x id," +
                            " (x*1000000)::timestamp ts" +
                            " from long_sequence(" + rows + ")" +
                            ") timestamp(ts) partition by day"
            );

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                // No sorting is needed since we recognize the designated timestamp.
                final String query = "select * from read_parquet('x.parquet') order by ts";
                final String expectedPlan = parallel ? """
                        parquet page frame scan
                          columns: id,ts
                        """ : """
                        parquet file sequential scan
                          columns: id,ts
                        """;
                assertQuery(query)
                        .noLeakCheck()
                        .withBatchPlan("""
                                -----------------------------------------------
                                | Id | Operation     | Table        | Workers |
                                -----------------------------------------------
                                |  0 | Function Scan | read_parquet |       1 |
                                -----------------------------------------------
                                
                                  0 - path: 'x.parquet'
                                
                                Note
                                  - output ordered by ts
                                """)
                        .assertsPlan(expectedPlan);
                assertQuery(query + " limit 10")
                        .noLeakCheck()
                        .timestamp("ts")
                        .supportsRandomAccess(parallel)
                        .expectSize()
                        .returns("""
                                id\tts
                                1\t1970-01-01T00:00:01.000000Z
                                2\t1970-01-01T00:00:02.000000Z
                                3\t1970-01-01T00:00:03.000000Z
                                4\t1970-01-01T00:00:04.000000Z
                                5\t1970-01-01T00:00:05.000000Z
                                6\t1970-01-01T00:00:06.000000Z
                                7\t1970-01-01T00:00:07.000000Z
                                8\t1970-01-01T00:00:08.000000Z
                                9\t1970-01-01T00:00:09.000000Z
                                10\t1970-01-01T00:00:10.000000Z
                                """);
            }
        });
    }

    @Test
    public void testEmptyRowGroupKeepsDesignatedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            final String fixture = copyFixture("empty_row_group_stats.parquet");
            assertQuery("SELECT * FROM read_parquet('" + fixture + "')")
                    .noLeakCheck()
                    .supportsRandomAccess(parallel)
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            k\tts
                            1\t2024-01-01T00:00:00.000000Z
                            2\t2024-01-02T00:00:00.000000Z
                            1\t2024-01-03T00:00:00.000000Z
                            2\t2024-01-04T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testRowGroupsOutOfTimestampOrder() throws Exception {
        // Each row group sorts by ts and declares it in sorting_columns, but the first row group holds the later rows.
        assertMemoryLeak(() -> {
            for (String fixture : new String[]{"row_groups_out_of_order.parquet", "row_groups_out_of_order_stats.parquet"}) {
                final String file = "read_parquet('" + copyFixture(fixture) + "')";
                assertQuery("SELECT * FROM " + file)
                        .noLeakCheck()
                        .supportsRandomAccess(parallel)
                        .expectSize()
                        .returns("""
                                k\tts
                                1\t2024-01-03T00:00:00.000000Z
                                2\t2024-01-04T00:00:00.000000Z
                                1\t2024-01-01T00:00:00.000000Z
                                2\t2024-01-02T00:00:00.000000Z
                                """);
                assertQuery("SELECT * FROM " + file + " ORDER BY ts")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                k\tts
                                1\t2024-01-01T00:00:00.000000Z
                                2\t2024-01-02T00:00:00.000000Z
                                1\t2024-01-03T00:00:00.000000Z
                                2\t2024-01-04T00:00:00.000000Z
                                """);
                assertExceptionNoLeakCheck("SELECT ts, count() FROM " + file + " SAMPLE BY 1d", 0, "base query does not provide designated TIMESTAMP column");
                assertQuery("SELECT ts, count() c FROM (SELECT * FROM " + file + " ORDER BY ts) SAMPLE BY 1d")
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .returns("""
                                ts\tc
                                2024-01-01T00:00:00.000000Z\t1
                                2024-01-02T00:00:00.000000Z\t1
                                2024-01-03T00:00:00.000000Z\t1
                                2024-01-04T00:00:00.000000Z\t1
                                """);
                final String latestPlan = parallel ? "LatestBy light order_by_timestamp: false" : "LatestBy";
                final String latest = """
                        k\tts
                        1\t2024-01-03T00:00:00.000000Z
                        2\t2024-01-04T00:00:00.000000Z
                        """;
                assertQuery("SELECT * FROM " + file + " LATEST ON ts PARTITION BY k ORDER BY k").noLeakCheck().expectSize()
                        .withPlanContaining(latestPlan)
                        .withBatchPlanContaining("Sort", "Latest By", "Function Scan", "read_parquet")
                        .returns(latest);
                assertQuery("SELECT * FROM (SELECT * FROM " + file + ") LATEST ON ts PARTITION BY k ORDER BY k").noLeakCheck().expectSize()
                        .withPlanContaining(latestPlan)
                        .withBatchPlanContaining("Sort", "Latest By", "Function Scan", "read_parquet")
                        .returns(latest);
            }
        });
    }

    @Test
    public void testRowGroupsWithoutStatisticsDropDesignatedTimestamp() throws Exception {
        // Without timestamp statistics nothing orders one row group after another, but sorting_columns orders a single one.
        assertMemoryLeak(() -> {
            final String noStatistics = "read_parquet('" + copyFixture("empty_row_group.parquet") + "')";
            assertExceptionNoLeakCheck("SELECT ts, count() FROM " + noStatistics + " SAMPLE BY 1d", 0, "base query does not provide designated TIMESTAMP column");
            assertQuery("SELECT ts, count() c FROM (SELECT * FROM " + noStatistics + " ORDER BY ts) SAMPLE BY 1d")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tc
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-02T00:00:00.000000Z\t1
                            2024-01-03T00:00:00.000000Z\t1
                            2024-01-04T00:00:00.000000Z\t1
                            """);

            assertQuery("SELECT * FROM read_parquet('" + copyFixture("single_row_group_no_stats.parquet") + "')")
                    .noLeakCheck()
                    .supportsRandomAccess(parallel)
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            k\tts
                            1\t2024-01-01T00:00:00.000000Z
                            2\t2024-01-02T00:00:00.000000Z
                            1\t2024-01-03T00:00:00.000000Z
                            2\t2024-01-04T00:00:00.000000Z
                            """);

            execute("CREATE TABLE x AS (SELECT x id, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            encodeParquet("x", "x_row_groups.parquet", 10);
            assertQuery("SELECT ts, count() c FROM read_parquet('x_row_groups.parquet') SAMPLE BY 1d")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tc
                            1970-01-01T00:00:00.000000Z\t100
                            """);
        });
    }

    @Test
    public void testDictionaryNumValuesOverBuffer() throws Exception {
        // A foreign parquet whose dictionary page header declares more values than its
        // buffer can hold (each var-width value needs at least a 4-byte length prefix)
        // must surface a clean SQL error, not abort the JVM. Before the guard,
        // BaseVarDictDecoder reserved a Vec sized by the attacker-controlled num_values
        // (up to ~2.1 billion entries), and the allocator refusing that multi-gigabyte
        // request aborts the process over JNI. The committed fixture is a valid
        // dictionary-encoded VARCHAR column ("v") with only the dict header's
        // num_values patched over the buffer size; the
        // generate_dict_num_values_over_buffer_fixture Rust test (core/rust/qdbr)
        // builds and verifies it. Draining the cursor forces the dictionary decode
        // that trips the guard. This is a distinct crash class and decode path from
        // testRleDictionaryIndexBitWidthOver32 (the bit-width unreachable!()), so it
        // pins JNI propagation for the dictionary-construction guard too.
        assertMemoryLeak(() -> {
            final String fixture = "dict_num_values_over_buffer.parquet";
            final byte[] bytes;
            try (java.io.InputStream is = ReadParquetFunctionTest.class.getResourceAsStream(
                    "/sqllogictest/data/parquet-testing/broken/" + fixture)) {
                Assert.assertNotNull("missing test fixture on classpath", is);
                bytes = is.readAllBytes();
            }
            java.nio.file.Files.write(java.nio.file.Paths.get(root, fixture), bytes);

            sink.clear();
            sink.put("SELECT v FROM read_parquet('").put(fixture).put("')");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                try (RecordCursorFactory factory = compiler.compile(sink, sqlExecutionContext).getRecordCursorFactory()) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                            // drain to force the dictionary decode
                        }
                        Assert.fail("expected a decode error for an oversized dictionary num_values");
                    }
                } catch (CairoException e) {
                    // Reaching a clean CairoException here -- rather than a JVM abort
                    // when the allocator refuses the oversized reservation -- is the
                    // contract. Both readers must surface the guard's specific "too
                    // short to hold" message: the parallel reader reports it directly,
                    // and the non-parallel ReadParquetRecordCursor now appends the
                    // underlying cause to its "likely corrupted" wrapper instead of
                    // discarding it (without that, this assertion fails for parallel=false).
                    TestUtils.assertContains(e.getMessage(), "too short to hold");
                }
            }
        });
    }

    @Test
    public void testDottedColumnName() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (colqzx VARCHAR, k INT)");
            execute("INSERT INTO x VALUES ('a', 1), ('b', 2)");
            execute("CREATE TABLE pub (symbol SYMBOL, price DOUBLE)");
            execute("INSERT INTO pub VALUES ('a', 1.0), ('b', 2.0)");
            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
            }
            // A table column cannot hold a dot, so the file gets the name the way another writer would write it.
            final java.nio.file.Path file = java.nio.file.Paths.get(root, "x.parquet");
            final String content = new String(java.nio.file.Files.readAllBytes(file), StandardCharsets.ISO_8859_1);
            java.nio.file.Files.write(file, content.replace("colqzx", "col.zx").getBytes(StandardCharsets.ISO_8859_1));

            assertQuery("SELECT \"col.zx\", k FROM read_parquet('x.parquet')")
                    .noLeakCheck()
                    .supportsRandomAccess(parallel)
                    .expectSize()
                    .returns("col.zx\tk\na\t1\nb\t2\n");
            assertQuery("SELECT * FROM (SELECT \"col.zx\" FROM read_parquet('x.parquet') WHERE \"col.zx\" = 'b')")
                    .noLeakCheck()
                    .supportsRandomAccess(parallel)
                    .returns("col.zx\nb\n");
            assertQuery("SELECT t.\"col.zx\" FROM read_parquet('x.parquet') t ORDER BY \"col.zx\" DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("col.zx\nb\na\n");
            assertQuery("SELECT * FROM pub PIVOT (sum(price) FOR symbol IN (SELECT \"col.zx\" FROM read_parquet('x.parquet')))")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("a\tb\n1.0\t2.0\n");
            assertQuery("SELECT \"t.k\" FROM read_parquet('x.parquet') t")
                    .noLeakCheck()
                    .supportsRandomAccess(parallel)
                    .expectSize()
                    .returns("k\n1\n2\n");
        });
    }

    @Test
    public void testFileDeleted() throws Exception {
        assertMemoryLeak(() -> {
            final long rows = 10;
            execute("create table x as (select" +
                    " case when x % 2 = 0 then cast(x as int) end id," +
                    " rnd_timestamp('2015','2016',2) as a_ts," +
                    " rnd_timestamp_ns('2015','2016',2) as a_ns," +
                    " from long_sequence(" + rows + "))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet").$();
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);

                sink.clear();
                sink.put("select * from read_parquet('x.parquet')");

                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    try (RecordCursorFactory factory = compiler.compile(sink, sqlExecutionContext).getRecordCursorFactory()) {
                        engine.getConfiguration().getFilesFacade().remove(path.$());
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            cursor.hasNext();
                            Assert.fail();
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getMessage(), "could not open, file does not exist");
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testFileDoesNotExist() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path()) {
                path.of(root).concat("x.parquet").$();

                // Assert 0 rows, header only
                try {
                    select("select * from read_parquet('" + path + "')  where 1 = 2").close();
                    Assert.fail();
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getMessage(), "could not open, file does not exist");
                }
            }
        });
    }

    @Test
    public void testFileReplacedWithPartialFieldIds() throws Exception {
        // A compiled read_parquet() query reads the file anew on every run. The file that replaces the one
        // that QuestDB wrote has the same columns, a without a field id and b with field id 0, so the
        // query runs without a recompile. DuckDB reads a = 1, 3 and b = 2, 4 from it.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT (x * 10)::INT a, (x * 100)::INT b FROM long_sequence(3))");
            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("swap.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertEquals("[0,1]", parquetColumnIds("swap.parquet"));
                final String tableRows = """
                        a\tb
                        10\t100
                        20\t200
                        30\t300
                        """;
                try (RecordCursorFactory factory = select("SELECT a, b FROM read_parquet('swap.parquet')")) {
                    assertSwappedFileQuery(factory, tableRows);

                    copyParquetTestFile("partial_field_ids.parquet", "swap.parquet");
                    Assert.assertEquals("[-1,0]", parquetColumnIds("swap.parquet"));
                    assertSwappedFileQuery(factory, """
                            a\tb
                            1\t2
                            3\t4
                            """);

                    Assert.assertTrue(Files.remove(path.$()));
                    PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                    PartitionEncoder.encode(partitionDescriptor, path);
                    assertSwappedFileQuery(factory, tableRows);
                }
            }
        });
    }

    @Test
    public void testFileSchemaChanged() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table x as (select" +
                            " x id," +
                            " timestamp_sequence(0,10000) as ts," +
                            " timestamp_sequence(0,10000)::timestamp_ns as ns" +
                            " from long_sequence(1))"
            );
            execute(
                    "create table y as (select" +
                            " x id," +
                            " timestamp_sequence(0,10000) as ts1," +
                            " timestamp_sequence(0,10000)::timestamp_ns as ns," +
                            " 'foobar' str," +
                            " from long_sequence(1))"
            );

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader readerX = engine.getReader("x");
                    TableReader readerY = engine.getReader("y")
            ) {
                path.of(root).concat("table.parquet").$();
                PartitionEncoder.populateFromTableReader(readerX, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);

                sink.clear();
                sink.put("select * from read_parquet('table.parquet')");

                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    try (RecordCursorFactory factory = compiler.compile(sink, sqlExecutionContext).getRecordCursorFactory()) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                        }

                        // delete the file and populate from y table
                        engine.getConfiguration().getFilesFacade().remove(path.$());
                        PartitionEncoder.populateFromTableReader(readerY, partitionDescriptor, 0);
                        PartitionEncoder.encode(partitionDescriptor, path);

                        // Query the data once again - this time the Parquet schema is different.
                        try {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                cursor.hasNext();
                                Assert.fail();
                            }
                        } catch (TableReferenceOutOfDateException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), path.asAsciiCharSequence());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testLimitOffsetWithMultipleRowGroups() throws Exception {
        assertMemoryLeak(() -> {
            final long rows = 5000;
            execute("create table x as (select" +
                    " x as id," +
                    " rnd_long() as a_long" +
                    " from long_sequence(" + rows + "))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encodeWithOptions(
                        partitionDescriptor,
                        path,
                        ParquetCompression.COMPRESSION_UNCOMPRESSED,
                        true,
                        false,
                        1000,
                        0,
                        ParquetVersion.PARQUET_VERSION_V1,
                        0.0
                );
                Assert.assertTrue(Files.exists(path.$()));
                sink.clear();
                sink.put("select * from read_parquet('x.parquet') limit 100, 500");
                assertSqlCursors0("select * from x limit 100, 500");

                sink.clear();
                sink.put("select * from read_parquet('x.parquet') limit 100, 1950");
                assertSqlCursors0("select * from x limit 100, 1950");

                sink.clear();
                sink.put("select * from read_parquet('x.parquet') limit 999, 2501");
                assertSqlCursors0("select * from x limit 999, 2501");

                sink.clear();
                sink.put("select * from read_parquet('x.parquet') limit 5000, 2");
                assertSqlCursors0("select * from x limit 5000, 2");

                sink.clear();
                sink.put("select * from read_parquet('x.parquet') limit 5001, 2");
                assertSqlCursors0("select * from x limit 5001, 2");

                sink.clear();
                sink.put("select * from read_parquet('x.parquet') limit -2, -1999");
                assertSqlCursors0("select * from x limit -2, -1999");
            }
        });
    }

    @Test
    public void testLimitOffsetWithVarLenColumns() throws Exception {
        // A LIMIT query decodes only a prefix of each row group. For var-len
        // columns on DELTA_LENGTH_BYTE_ARRAY pages the value bytes start after
        // the FULL delta-encoded lengths block; the decoder used to compute
        // their offset from the partially consumed block and served length
        // bytes as values (garbage strings of the right length).
        assertMemoryLeak(() -> {
            final long rows = 5000;
            execute("create table x as (select" +
                    " x as id," +
                    " rnd_str(1, 16, 4) as a_str," +
                    " rnd_varchar(1, 16, 4) as a_varchar," +
                    " rnd_bin(1, 24, 4) as a_bin" +
                    " from long_sequence(" + rows + "))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encodeWithOptions(
                        partitionDescriptor,
                        path,
                        ParquetCompression.COMPRESSION_UNCOMPRESSED,
                        true,
                        false,
                        1000,
                        0,
                        ParquetVersion.PARQUET_VERSION_V1,
                        0.0
                );
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("select * from read_parquet('x.parquet') limit 1");
                assertSqlCursors0("select * from x limit 1");

                sink.clear();
                sink.put("select * from read_parquet('x.parquet') limit 100, 500");
                assertSqlCursors0("select * from x limit 100, 500");

                sink.clear();
                sink.put("select * from read_parquet('x.parquet') limit 999, 2501");
                assertSqlCursors0("select * from x limit 999, 2501");

                sink.clear();
                sink.put("select * from read_parquet('x.parquet') limit -2, -1999");
                assertSqlCursors0("select * from x limit -2, -1999");
            }
        });
    }

    @Test
    public void testMetadata() throws Exception {
        assertMemoryLeak(() -> {
            final long rows = 1;
            execute("create table x as (select" +
                    " x id," +
                    " rnd_boolean() a_boolean," +
                    " rnd_byte() a_byte," +
                    " rnd_short() a_short," +
                    " rnd_int() an_int," +
                    " rnd_long() a_long," +
                    " rnd_float() a_float," +
                    " rnd_double() a_double," +
                    " rnd_varchar('ганьба','слава','добрий','вечір') a_varchar," +
                    " rnd_uuid4() a_uuid," +
                    " cast(timestamp_sequence(600000000000, 700) as date) a_date," +
                    " timestamp_sequence(500000000000, 600) a_ts," +
                    " timestamp_sequence_ns(500000000000000, 600000) a_ns," +
                    " timestamp_sequence(400000000000, 500) designated_ts" +
                    " from long_sequence(" + rows + ")) timestamp(designated_ts) partition by month");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                // Assert 0 rows, header only
                sink.clear();
                sink.put("select * from read_parquet('x.parquet')");

                if (parallel) {
                    assertQuery(sink)
                            .noLeakCheck()
                            .withBatchPlan("""
                                    -----------------------------------------------
                                    | Id | Operation     | Table        | Workers |
                                    -----------------------------------------------
                                    |  0 | Function Scan | read_parquet |       1 |
                                    -----------------------------------------------
                                    
                                      0 - path: 'x.parquet'
                                    
                                    Note
                                      - output ordered by designated_ts
                                    """)
                            .assertsPlan(""" 
                                    parquet page frame scan
                                      columns: id,a_boolean,a_byte,a_short,an_int,a_long,a_float,a_double,a_varchar,a_uuid,a_date,a_ts,a_ns,designated_ts
                                    """);
                } else {
                    assertQuery(sink)
                            .noLeakCheck()
                            .withBatchPlan("""
                                    -----------------------------------------------
                                    | Id | Operation     | Table        | Workers |
                                    -----------------------------------------------
                                    |  0 | Function Scan | read_parquet |       1 |
                                    -----------------------------------------------
                                    
                                      0 - path: 'x.parquet'
                                    
                                    Note
                                      - output ordered by designated_ts
                                    """)
                            .assertsPlan(""" 
                                    parquet file sequential scan
                                      columns: id,a_boolean,a_byte,a_short,an_int,a_long,a_float,a_double,a_varchar,a_uuid,a_date,a_ts,a_ns,designated_ts
                                    """);
                }

                sink.put(" where 1 = 2");
                assertSqlCursors0("x where 1 = 2");
            }
        });
    }

    @Test
    public void testNativeSymbolColumnReadBack() throws Exception {
        // Verifies that read_parquet() can decode SYMBOL columns stored in QuestDB's
        // native parquet encoding (dictionary-encoded BYTE_ARRAY with LocalKeyIsGlobal format).
        // read_parquet() converts SYMBOL to VARCHAR in its metadata, so the Rust decoder
        // must resolve dictionary entries to UTF-8 strings rather than returning INT32 keys.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (id SYMBOL, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES ('AAA', 1, '2024-01-01T00:00:00.000000Z')");
            execute("INSERT INTO x VALUES ('BBB', 2, '2024-01-01T01:00:00.000000Z')");
            execute("INSERT INTO x VALUES ('AAA', 3, '2024-01-01T02:00:00.000000Z')");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                assertQuery("SELECT * FROM read_parquet('x.parquet')")
                        .noLeakCheck()
                        .timestamp("ts")
                        .supportsRandomAccess(parallel)
                        .expectSize()
                        .returns("""
                                id\tval\tts
                                AAA\t1\t2024-01-01T00:00:00.000000Z
                                BBB\t2\t2024-01-01T01:00:00.000000Z
                                AAA\t3\t2024-01-01T02:00:00.000000Z
                                """);
            }
        });
    }

    @Test
    public void testNegatedRangeKeepsNullSentinelValues() throws Exception {
        assertMemoryLeak(() -> {
            // PyArrow stores NaN and integer NULL sentinels as values; every column has null_count=0.
            final String fixture = "null_sentinel_values.parquet";
            try (java.io.InputStream is = ReadParquetFunctionTest.class.getResourceAsStream(
                    "/sqllogictest/data/parquet-testing/" + fixture)) {
                Assert.assertNotNull("missing test fixture on classpath", is);
                java.nio.file.Files.write(java.nio.file.Paths.get(root, fixture), is.readAllBytes());
            }

            final int previousJitMode = sqlExecutionContext.getJitMode();
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jitMode);
                    for (String column : new String[]{"i", "l", "f", "d"}) {
                        final String query = "SELECT p.id FROM long_sequence(2) q JOIN read_parquet('" + fixture
                                + "') p ON q.x = p.id AND NOT (p." + column;
                        for (String comparison : new String[]{" < 2)", " <= 1)", " > 0)", " >= 1)"}) {
                            assertQuery(query + comparison)
                                    .noLeakCheck()
                                    .noRandomAccess()
                                    .expectSize(!parallel)
                                    .returns("id\n1\n");
                        }
                        assertQuery("SELECT p.id FROM long_sequence(2) q JOIN read_parquet('" + fixture
                                + "') p ON q.x = p.id AND NOT (2 > p." + column + ") AND p.id < 2")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize(!parallel)
                                .returns("id\n1\n");

                        ParquetRowGroupFilter.resetRowGroupsSkipped();
                        assertQuery(query + " < 2)")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize(!parallel)
                                .returns("id\n1\n");
                        Assert.assertEquals(0, ParquetRowGroupFilter.getRowGroupsSkipped());

                        ParquetRowGroupFilter.resetRowGroupsSkipped();
                        assertQuery(query + " < 2) AND p.id > 2")
                                .noLeakCheck()
                                .noRandomAccess()
                                .returns("id\n");
                        Assert.assertTrue(ParquetRowGroupFilter.getRowGroupsSkipped() > 0);

                        ParquetRowGroupFilter.resetRowGroupsSkipped();
                        assertQuery("SELECT id FROM read_parquet('" + fixture + "') WHERE " + column + " > 2")
                                .noLeakCheck()
                                .supportsRandomAccess(parallel)
                                .returns("id\n");
                        Assert.assertTrue(ParquetRowGroupFilter.getRowGroupsSkipped() > 0);
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(previousJitMode);
            }
        });
    }

    @Test
    public void testNullFiltersKeepNullSentinelValues() throws Exception {
        assertMemoryLeak(() -> {
            // PyArrow stores NaN and integer NULL sentinels as ordinary non-null values; every column has null_count=0.
            final String fixture = "null_sentinel_values.parquet";
            copyParquetFixture("/sqllogictest/data/parquet-testing/", fixture);

            final int previousJitMode = sqlExecutionContext.getJitMode();
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jitMode);
                    for (String[] col : new String[][]{
                            {"i", "1000000", "null::INT"},
                            {"l", "1000000", "null::LONG"},
                            {"f", "1000000.0", "null::FLOAT"},
                            {"d", "1000000.0", "null::DOUBLE"},
                    }) {
                        final String column = col[0];
                        final String absent = col[1];
                        final String typedNull = col[2];
                        assertIdsAndRowGroupsSkipped(
                                "SELECT id FROM read_parquet('" + fixture + "') WHERE " + column + " IS NULL",
                                "id\n1\n",
                                0
                        );
                        assertIdsAndRowGroupsSkipped(
                                "SELECT id FROM read_parquet('" + fixture + "') WHERE " + column + " = " + typedNull,
                                "id\n1\n",
                                0
                        );
                        assertIdsAndRowGroupsSkipped(
                                "SELECT id FROM read_parquet('" + fixture + "') WHERE " + column + " IN (" + absent + ", NULL)",
                                "id\n1\n",
                                0
                        );
                        assertIdsAndRowGroupsSkipped(
                                "SELECT id FROM read_parquet('" + fixture + "') WHERE " + column + " = " + absent + " OR " + column + " IS NULL",
                                "id\n1\n",
                                0
                        );
                    }

                    // Positive control: `id` holds [1, 2] with null_count=0, so bounds exclude i64::MIN
                    // and IS NULL / NULL-bearing equality filters still prune the row group.
                    assertIdsAndRowGroupsSkipped(
                            "SELECT id FROM read_parquet('" + fixture + "') WHERE id IS NULL",
                            "id\n",
                            1
                    );
                    assertIdsAndRowGroupsSkipped(
                            "SELECT id FROM read_parquet('" + fixture + "') WHERE id IN (1000000, NULL)",
                            "id\n",
                            1
                    );
                    assertIdsAndRowGroupsSkipped(
                            "SELECT id FROM read_parquet('" + fixture + "') WHERE id = 1000000 OR id IS NULL",
                            "id\n",
                            1
                    );
                }
            } finally {
                sqlExecutionContext.setJitMode(previousJitMode);
            }
        });
    }

    @Test
    public void testNegatedFloatingPointRangePrunesFiniteRowGroupsQuestDB8Wrote() throws Exception {
        assertMemoryLeak(() -> {
            // QuestDB 8.3.5 wrote d DOUBLE and f FLOAT, both 1, 2 | NaN, 4 | 5, 6, with created_by "QuestDB version 8.0".
            copyParquetFixture("/parquet/", "questdb_8_3_5_nan.parquet");
            for (String column : new String[]{"d", "f"}) {
                assertRowGroupsSkipped(
                        "SELECT count() FROM read_parquet('questdb_8_3_5_nan.parquet') WHERE NOT (" + column + " < 5.0)",
                        "count\n3\n",
                        1
                );
            }
        });
    }

    @Test
    public void testNegatedFloatingPointRangePrunesOnlyQuestDBWrittenFiniteRowGroups() throws Exception {
        assertMemoryLeak(() -> {
            // Rows 101-150 hold NULLs, row 250 +Infinity and row 350 -Infinity, which QuestDB also reads as NULL.
            execute("""
                    CREATE TABLE x AS (
                        SELECT
                            CASE WHEN x BETWEEN 101 AND 150 THEN NULL WHEN x = 250 THEN power(10.0, 400)
                                WHEN x = 350 THEN -power(10.0, 400) ELSE x::DOUBLE END d,
                            CASE WHEN x BETWEEN 101 AND 150 THEN NULL WHEN x = 250 THEN power(10.0, 400)::FLOAT
                                WHEN x = 350 THEN -power(10.0, 400)::FLOAT ELSE x::FLOAT END f
                        FROM long_sequence(5_000)
                    )
                    """);
            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                for (String file : new String[]{"questdb.parquet", "other.parquet"}) {
                    path.of(root).concat(file);
                    PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                    PartitionEncoder.encodeWithOptions(
                            partitionDescriptor,
                            path,
                            ParquetCompression.COMPRESSION_UNCOMPRESSED,
                            true,
                            false,
                            100,
                            0,
                            ParquetVersion.PARQUET_VERSION_V1,
                            0.0
                    );
                }
            }
            TestUtils.rewriteParquetCreatedBy(root + Files.SEPARATOR + "other.parquet");
            for (String predicate : new String[]{"NOT (d < 4901.0)", "NOT (4901.0 > d)", "NOT (f < 4901.0)"}) {
                final StringSink expected = new StringSink();
                printSql("SELECT count() FROM x WHERE " + predicate, expected);
                // Every row group below 4901 fails the negation except the three holding NULLs and infinities.
                assertRowGroupsSkipped("SELECT count() FROM read_parquet('questdb.parquet') WHERE " + predicate, expected.toString(), 46);
                // Another writer can store NaN as an ordinary value that neither the null count nor the bounds record.
                assertRowGroupsSkipped("SELECT count() FROM read_parquet('other.parquet') WHERE " + predicate, expected.toString(), 0);
            }
        });
    }

    @Test
    public void testNegatedRangePrunesNullFreeRowGroups() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE x AS (
                        SELECT
                            x::INT i,
                            x l,
                            (x * 1_000_000)::TIMESTAMP ts,
                            x::DATE dt,
                            x::INT::IPv4 ip,
                            lpad(x::VARCHAR, 4, '0') s,
                            x::DECIMAL(9,0) dec,
                            x::DOUBLE d,
                            x::FLOAT f
                        FROM long_sequence(5_000)
                    )
                    """);
            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encodeWithOptions(
                        partitionDescriptor,
                        path,
                        ParquetCompression.COMPRESSION_UNCOMPRESSED,
                        true,
                        false,
                        100,
                        0,
                        ParquetVersion.PARQUET_VERSION_V1,
                        0.0
                );
            }
            // The negation keeps the 100 rows from 4901 up, and the statistics prove the other 49 row groups
            // hold no NULL.
            for (String predicate : new String[]{
                    "NOT (i < 4901)",
                    "NOT (4900 >= l)",
                    "NOT (ts < '1970-01-01T01:21:41')",
                    "NOT (dt < 4901::DATE)",
                    "NOT (ip < '0.0.19.37')",
                    "NOT (s < '4901')",
                    "NOT (dec < 4901::DECIMAL(9,0))",
                    "NOT (d < 4901.0)",
                    "NOT (f < 4901.0)"
            }) {
                assertRowGroupsSkipped("SELECT count() FROM read_parquet('x.parquet') WHERE " + predicate, "count\n100\n", 49);
            }
        });
    }

    @Test
    public void testNegatedRangeKeepsPhysicalNulls() throws Exception {
        assertMemoryLeak(() -> {
            // Rows 101-150 hold NULLs, so the second row group has them and the other 49 do not.
            execute("""
                    CREATE TABLE x AS (
                        SELECT CASE WHEN x BETWEEN 101 AND 150 THEN NULL ELSE x::INT END AS val
                        FROM long_sequence(5_000)
                    )
                    """);
            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                for (boolean statisticsEnabled : new boolean[]{true, false}) {
                    path.of(root).concat(statisticsEnabled ? "stats.parquet" : "no_stats.parquet");
                    PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                    PartitionEncoder.encodeWithOptions(
                            partitionDescriptor,
                            path,
                            ParquetCompression.COMPRESSION_UNCOMPRESSED,
                            statisticsEnabled,
                            false,
                            100,
                            0,
                            ParquetVersion.PARQUET_VERSION_V1,
                            0.0
                    );
                }
            }
            // Every row group below 4901 fails the negation, except the one holding NULLs. Without statistics
            // nothing proves a row group NULL-free.
            final String expected = """
                    count\tcount1
                    150\t100
                    """;
            assertRowGroupsSkipped("SELECT count(), count(val) FROM read_parquet('stats.parquet') WHERE NOT (val < 4901)", expected, 48);
            assertRowGroupsSkipped("SELECT count(), count(val) FROM read_parquet('stats.parquet') WHERE NOT (val <= 4900)", expected, 48);
            assertRowGroupsSkipped("SELECT count(), count(val) FROM read_parquet('no_stats.parquet') WHERE NOT (val < 4901)", expected, 0);
        });
    }

    @Test
    public void testOrderBy() throws Exception {
        assertMemoryLeak(() -> {
            final long rows = 10;
            execute("create table x as (select" +
                    " rnd_varchar('foo1', 'foo2', 'foo3') as a_varchar1," +
                    " rnd_varchar('bar1', 'bar2', 'bar3') as a_varchar2" +
                    " from long_sequence(" + rows + "))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("select * from read_parquet('x.parquet') order by a_varchar1, a_varchar2");
                assertSqlCursors0("select * from x order by a_varchar1, a_varchar2");
            }
        });
    }

    @Test
    public void testParquetVarcharAllNulls() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " NULL::VARCHAR AS v" +
                    " FROM long_sequence(100))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT * FROM read_parquet('x.parquet') ORDER BY id");
                assertSqlCursors0("SELECT * FROM x ORDER BY id");
            }
        });
    }

    @Test
    public void testParquetVarcharBasic() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar('hello', 'world', 'foo', 'bar') AS v" +
                    " FROM long_sequence(1000))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT * FROM read_parquet('x.parquet') ORDER BY id");
                assertSqlCursors0("SELECT * FROM x ORDER BY id");
            }
        });
    }

    @Test
    public void testParquetVarcharConcat() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar('hello', 'world') AS v" +
                    " FROM long_sequence(100))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT id, concat(v, '!') AS v2 FROM read_parquet('x.parquet') ORDER BY id");
                assertSqlCursors0("SELECT id, concat(v, '!') AS v2 FROM x ORDER BY id");
            }
        });
    }

    @Test
    public void testParquetVarcharEmptyStrings() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " CASE WHEN x % 2 = 0 THEN '' ELSE rnd_varchar('hello', 'world') END AS v" +
                    " FROM long_sequence(200))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT * FROM read_parquet('x.parquet') ORDER BY id");
                assertSqlCursors0("SELECT * FROM x ORDER BY id");
            }
        });
    }

    @Test
    public void testParquetVarcharGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar('a', 'b', 'c', 'd') AS v" +
                    " FROM long_sequence(1000))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT v, count() FROM read_parquet('x.parquet') GROUP BY v ORDER BY v");
                assertSqlCursors0("SELECT v, count() FROM x GROUP BY v ORDER BY v");
            }
        });
    }

    @Test
    public void testParquetVarcharLargeDataset() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar(1, 50, 0) AS v" +
                    " FROM long_sequence(100_000))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT * FROM read_parquet('x.parquet') ORDER BY id");
                assertSqlCursors0("SELECT * FROM x ORDER BY id");
            }
        });
    }

    @Test
    public void testParquetVarcharLength() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar(1, 40, 0) AS v" +
                    " FROM long_sequence(200))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT id, length(v) AS len FROM read_parquet('x.parquet') ORDER BY id");
                assertSqlCursors0("SELECT id, length(v) AS len FROM x ORDER BY id");
            }
        });
    }

    @Test
    public void testParquetVarcharLongStrings() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar(20, 100, 0) AS v" +
                    " FROM long_sequence(500))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT * FROM read_parquet('x.parquet') ORDER BY id");
                assertSqlCursors0("SELECT * FROM x ORDER BY id");
            }
        });
    }

    @Test
    public void testParquetVarcharMixedTypes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_int() AS an_int," +
                    " rnd_long() AS a_long," +
                    " rnd_double() AS a_double," +
                    " rnd_varchar('foo', 'bar', 'baz') AS a_varchar," +
                    " rnd_boolean() AS a_bool" +
                    " FROM long_sequence(500))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT * FROM read_parquet('x.parquet') ORDER BY id");
                assertSqlCursors0("SELECT * FROM x ORDER BY id");
            }
        });
    }

    @Test
    public void testParquetVarcharMultipleColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar('a1', 'a2', 'a3') AS v1," +
                    " rnd_varchar('b1', 'b2', 'b3') AS v2," +
                    " rnd_varchar('c1', 'c2', 'c3') AS v3" +
                    " FROM long_sequence(500))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT * FROM read_parquet('x.parquet') ORDER BY id");
                assertSqlCursors0("SELECT * FROM x ORDER BY id");
            }
        });
    }

    @Test
    public void testParquetVarcharNonAsciiRoundtrip() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " CASE" +
                    "   WHEN x % 8 = 0 THEN NULL" +
                    "   WHEN x % 8 = 1 THEN CAST('héllo wörld' AS VARCHAR)" +
                    "   WHEN x % 8 = 2 THEN CAST('こんにちは世界' AS VARCHAR)" +
                    "   WHEN x % 8 = 3 THEN CAST('Привет мир' AS VARCHAR)" +
                    "   WHEN x % 8 = 4 THEN CAST('🎉🎊🎈🎁' AS VARCHAR)" +
                    "   WHEN x % 8 = 5 THEN CAST('مرحبا بالعالم' AS VARCHAR)" +
                    "   WHEN x % 8 = 6 THEN CAST('café résumé naïve' AS VARCHAR)" +
                    "   ELSE CAST('混合ABC日本語123' AS VARCHAR)" +
                    " END AS v" +
                    " FROM long_sequence(200))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT * FROM read_parquet('x.parquet') ORDER BY id");
                assertSqlCursors0("SELECT * FROM x ORDER BY id");
            }
        });
    }

    @Test
    public void testParquetVarcharNullCheck() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " CASE WHEN x % 2 = 0 THEN rnd_varchar('yes', 'no') ELSE NULL END AS v" +
                    " FROM long_sequence(200))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT * FROM read_parquet('x.parquet') WHERE v IS NOT NULL ORDER BY id");
                assertSqlCursors0("SELECT * FROM x WHERE v IS NOT NULL ORDER BY id");

                sink.clear();
                sink.put("SELECT * FROM read_parquet('x.parquet') WHERE v IS NULL ORDER BY id");
                assertSqlCursors0("SELECT * FROM x WHERE v IS NULL ORDER BY id");
            }
        });
    }

    @Test
    public void testParquetVarcharOrderBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar('zzz', 'aaa', 'mmm', 'bbb') AS v" +
                    " FROM long_sequence(200))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT * FROM read_parquet('x.parquet') ORDER BY v, id");
                assertSqlCursors0("SELECT * FROM x ORDER BY v, id");
            }
        });
    }

    @Test
    public void testParquetVarcharUnicode() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar('ганьба','слава','добрий','вечір') AS v" +
                    " FROM long_sequence(200))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT * FROM read_parquet('x.parquet') ORDER BY id");
                assertSqlCursors0("SELECT * FROM x ORDER BY id");
            }
        });
    }

    @Test
    public void testParquetVarcharWhereFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " CASE WHEN x % 4 = 0 THEN NULL ELSE rnd_varchar('alpha', 'beta', 'gamma', 'delta') END AS v" +
                    " FROM long_sequence(1000))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT * FROM read_parquet('x.parquet') WHERE v IS NOT NULL ORDER BY id");
                assertSqlCursors0("SELECT * FROM x WHERE v IS NOT NULL ORDER BY id");
            }
        });
    }

    @Test
    public void testParquetVarcharWithNulls() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " CASE WHEN x % 3 = 0 THEN NULL ELSE rnd_varchar('abc', 'def', 'ghi') END AS v" +
                    " FROM long_sequence(500))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT * FROM read_parquet('x.parquet') ORDER BY id");
                assertSqlCursors0("SELECT * FROM x ORDER BY id");
            }
        });
    }

    @Test
    public void testPartialFieldIds() throws Exception {
        // DuckDB wrote these files with field ids on some columns only. Both hold a at position 0 and b, of
        // field id 0, at position 1; a has no field id in partial_field_ids.parquet and field id -3 in
        // negative_field_id.parquet. read_parquet() finds a column by its name, whatever the field ids, and
        // DuckDB reads a = 1, 3 and b = 2, 4 from both. partial_field_ids_empty.parquet holds the columns of
        // partial_field_ids.parquet and no row group.
        assertMemoryLeak(() -> {
            copyParquetTestFile("partial_field_ids.parquet");
            copyParquetTestFile("negative_field_id.parquet");
            copyParquetTestFile("partial_field_ids_empty.parquet");
            Assert.assertEquals("[-1,0]", parquetColumnIds("partial_field_ids.parquet"));
            Assert.assertEquals("[-3,0]", parquetColumnIds("negative_field_id.parquet"));
            Assert.assertEquals("[-1,0]", parquetColumnIds("partial_field_ids_empty.parquet"));
            for (String fileName : new String[]{"partial_field_ids.parquet", "negative_field_id.parquet"}) {
                final String file = "read_parquet('" + fileName + "')";
                assertQuery("SELECT * FROM " + file)
                        .noLeakCheck()
                        .supportsRandomAccess(parallel)
                        .expectSize()
                        .withPlan(parallel ? """
                                parquet page frame scan
                                  columns: a,b
                                """ : """
                                parquet file sequential scan
                                  columns: a,b
                                """)
                        .withBatchPlan("""
                                -----------------------------------------------
                                | Id | Operation     | Table        | Workers |
                                -----------------------------------------------
                                |  0 | Function Scan | read_parquet |       1 |
                                -----------------------------------------------
                                
                                  0 - path: '""" + fileName + "'\n")
                        .returns("""
                                a\tb
                                1\t2
                                3\t4
                                """);
                assertFileScan("SELECT a, b FROM " + file, true, """
                        a\tb
                        1\t2
                        3\t4
                        """);
                assertFileScan("SELECT b, a FROM " + file, true, """
                        b\ta
                        2\t1
                        4\t3
                        """);
                assertFileScan("SELECT a FROM " + file, true, """
                        a
                        1
                        3
                        """);
                assertFileScan("SELECT b FROM " + file, true, """
                        b
                        2
                        4
                        """);
                assertFileScan("SELECT a, a a2, b FROM " + file, true, """
                        a\ta2\tb
                        1\t1\t2
                        3\t3\t4
                        """);
                assertFileScan("SELECT a, b FROM " + file + " WHERE a > 1", false, """
                        a\tb
                        3\t4
                        """);
                assertFileScan("SELECT a, b FROM " + file + " WHERE b = 4", false, """
                        a\tb
                        3\t4
                        """);
                assertAggregate("SELECT sum(a) sa, sum(b) sb FROM " + file, """
                        sa\tsb
                        4\t6
                        """);
                // The GROUP BY reads the page frames of the projection, whose a and a2 share the file column.
                assertAggregate("SELECT sum(a) s1, sum(a2) s2, sum(b) s3 FROM (SELECT a, a a2, b FROM " + file + ")", """
                        s1\ts2\ts3
                        4\t4\t6
                        """);
            }

            final String empty = "read_parquet('partial_field_ids_empty.parquet')";
            assertFileScan("SELECT * FROM " + empty, true, "a\tb\n");
            assertFileScan("SELECT b, a FROM " + empty, true, "b\ta\n");
            assertAggregate("SELECT count() c, sum(a) sa FROM " + empty, """
                    c\tsa
                    0\tnull
                    """);
        });
    }

    @Test
    public void testPartialFieldIdsContexts() throws Exception {
        // read_parquet() of files with field ids on some columns, inside other queries. DuckDB reads a = 1, 3
        // and b = 2, 4 from partial_field_ids.parquet, and b = 0, 10, ..., 90 and a = 0, 1, ..., 9 from
        // partial_field_ids_widths.parquet, whose BIGINT b, without a field id, sits at position 0 and INT a,
        // of field id 0, at position 1.
        assertMemoryLeak(() -> {
            copyParquetTestFile("partial_field_ids.parquet");
            copyParquetTestFile("partial_field_ids_widths.parquet");
            final String narrow = "read_parquet('partial_field_ids.parquet')";
            final String wide = "read_parquet('partial_field_ids_widths.parquet')";
            execute("CREATE TABLE t AS (SELECT x::INT a, x * 100 c FROM long_sequence(3))");

            assertFileScan("SELECT * FROM (SELECT b, a FROM " + wide + ") WHERE a > 7", false, """
                    b\ta
                    80\t8
                    90\t9
                    """);
            assertFileScan("WITH q AS (SELECT a, b FROM " + narrow + ") SELECT b, a FROM q", true, """
                    b\ta
                    2\t1
                    4\t3
                    """);
            // The serial reader's cursor has no random access, so its join is a Hash Join, which counts its rows.
            assertQuery("SELECT x.a, x.b, y.b b2 FROM " + narrow + " x JOIN " + wide + " y ON x.a = y.a")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize(!parallel)
                    .returns("""
                            a\tb\tb2
                            1\t2\t10
                            3\t4\t30
                            """);
            assertQuery("SELECT x.a, x.b, y.b b2 FROM " + wide + " x JOIN " + narrow + " y ON x.a = y.a")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize(!parallel)
                    .returns("""
                            a\tb\tb2
                            1\t10\t2
                            3\t30\t4
                            """);
            assertQuery("SELECT t.a, t.c, r.b FROM t LEFT JOIN " + narrow + " r ON t.a = r.a")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            a\tc\tb
                            1\t100\t2
                            2\t200\tnull
                            3\t300\t4
                            """);
            assertQuery("SELECT r.a, r.b, t.c FROM " + narrow + " r LEFT JOIN t ON r.a = t.a")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            a\tb\tc
                            1\t2\t100
                            3\t4\t300
                            """);
            assertQuery("SELECT a FROM " + narrow + " UNION SELECT b FROM " + narrow)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            a
                            1
                            3
                            2
                            4
                            """);
            assertQuery("SELECT a FROM " + narrow + " EXCEPT SELECT b - 1 FROM " + narrow + " WHERE b = 2")
                    .noLeakCheck()
                    .supportsRandomAccess(parallel)
                    .returns("""
                            a
                            3
                            """);
            assertQuery("SELECT a FROM " + wide + " INTERSECT SELECT (b / 10)::INT FROM " + wide)
                    .noLeakCheck()
                    .supportsRandomAccess(parallel)
                    .returns("""
                            a
                            0
                            1
                            2
                            3
                            4
                            5
                            6
                            7
                            8
                            9
                            """);
            bindVariableService.clear();
            bindVariableService.setInt("a", 7);
            assertFileScan("SELECT a, b FROM " + wide + " WHERE a = :a", false, """
                    a\tb
                    7\t70
                    """);
        });
    }

    @Test
    public void testPartialFieldIdsOfDifferentWidths() throws Exception {
        // DuckDB wrote these files with BIGINT b at position 0 and INT a at position 1. In
        // partial_field_ids_widths.parquet b has no field id and a has field id 0; in
        // repeated_field_ids.parquet both have field id 5. DuckDB reads b = 0, 10, ..., 90 and
        // a = 0, 1, ..., 9 from both.
        assertMemoryLeak(() -> {
            copyParquetTestFile("partial_field_ids_widths.parquet");
            copyParquetTestFile("repeated_field_ids.parquet");
            Assert.assertEquals("[-1,0]", parquetColumnIds("partial_field_ids_widths.parquet"));
            Assert.assertEquals("[5,5]", parquetColumnIds("repeated_field_ids.parquet"));
            final String rows = """
                    b\ta
                    0\t0
                    10\t1
                    20\t2
                    30\t3
                    40\t4
                    50\t5
                    60\t6
                    70\t7
                    80\t8
                    90\t9
                    """;
            for (String fileName : new String[]{"partial_field_ids_widths.parquet", "repeated_field_ids.parquet"}) {
                final String file = "read_parquet('" + fileName + "')";
                assertFileScan("SELECT * FROM " + file, true, rows);
                assertFileScan("SELECT b, a FROM " + file, true, rows);
                assertFileScan("SELECT a, b FROM " + file, true, """
                        a\tb
                        0\t0
                        1\t10
                        2\t20
                        3\t30
                        4\t40
                        5\t50
                        6\t60
                        7\t70
                        8\t80
                        9\t90
                        """);
                assertFileScan("SELECT b FROM " + file, true, """
                        b
                        0
                        10
                        20
                        30
                        40
                        50
                        60
                        70
                        80
                        90
                        """);
                assertAggregate("SELECT sum(b) sb, min(b) min_b, max(b) max_b, sum(a) sa FROM " + file, """
                        sb\tmin_b\tmax_b\tsa
                        450\t0\t90\t45
                        """);
                // The filter reads a, and the rows that pass it read b.
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(jitMode);
                    assertFileScan("SELECT a, b FROM " + file + " WHERE a > 4", false, """
                            a\tb
                            5\t50
                            6\t60
                            7\t70
                            8\t80
                            9\t90
                            """);
                }
                assertQuery("SELECT a, b FROM " + file + " ORDER BY b DESC LIMIT 3")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                a\tb
                                9\t90
                                8\t80
                                7\t70
                                """);
                assertFileScan("SELECT a, b FROM " + file + " LIMIT -3", true, """
                        a\tb
                        7\t70
                        8\t80
                        9\t90
                        """);
                // QuestDB's window sum() returns DOUBLE, DuckDB's returns the integers 0, 10, 30, ..., 450.
                assertQuery("SELECT a, b, sum(b) OVER (ORDER BY a) running FROM " + file)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                a\tb\trunning
                                0\t0\t0.0
                                1\t10\t10.0
                                2\t20\t30.0
                                3\t30\t60.0
                                4\t40\t100.0
                                5\t50\t150.0
                                6\t60\t210.0
                                7\t70\t280.0
                                8\t80\t360.0
                                9\t90\t450.0
                                """);
            }
        });
    }

    @Test
    public void testPartialFieldIdsOtherTypes() throws Exception {
        // DuckDB wrote DOUBLE[] arr, INT x, DECIMAL(38, 10) d, BIGINT y, UUID u and SMALLINT s at positions 0 to
        // 5, with field ids 0, 2 and 4 on x, y and s: each id is the position of the column before, which has
        // none. The expected rows are DuckDB's.
        assertMemoryLeak(() -> {
            copyParquetTestFile("partial_field_ids_types.parquet");
            Assert.assertEquals("[-1,0,-1,2,-1,4]", parquetColumnIds("partial_field_ids_types.parquet"));
            final String file = "read_parquet('partial_field_ids_types.parquet')";
            assertFileScan("SELECT * FROM " + file, true, """
                    arr\tx\td\ty\tu\ts
                    [0.0,-0.25]\t-150\t-1.0000000000\tnull\t11111111-2222-3333-4444-555555555550\t-2000
                    [1.5,-1.25]\t-50\t1234567889.0123456789\t9999999999\t\t-1000
                    null\t50\t2469135779.0246913578\t19999999999\t11111111-2222-3333-4444-555555555552\t0
                    [4.5,-3.25]\tnull\t-9999999999999999999999999999.9999999999\t29999999999\t11111111-2222-3333-4444-555555555553\t1000
                    [6.0,-4.25]\t250\t\t39999999999\t11111111-2222-3333-4444-555555555554\t2000
                    """);
            assertFileScan("SELECT s, u, y, d, x, arr FROM " + file, true, """
                    s\tu\ty\td\tx\tarr
                    -2000\t11111111-2222-3333-4444-555555555550\tnull\t-1.0000000000\t-150\t[0.0,-0.25]
                    -1000\t\t9999999999\t1234567889.0123456789\t-50\t[1.5,-1.25]
                    0\t11111111-2222-3333-4444-555555555552\t19999999999\t2469135779.0246913578\t50\tnull
                    1000\t11111111-2222-3333-4444-555555555553\t29999999999\t-9999999999999999999999999999.9999999999\tnull\t[4.5,-3.25]
                    2000\t11111111-2222-3333-4444-555555555554\t39999999999\t\t250\t[6.0,-4.25]
                    """);
        });
    }

    @Test
    public void testPartialFieldIdsRowGroups() throws Exception {
        // DuckDB wrote 2_500 rows in row groups of 2_048 and 452 rows. b, s, f and n have no field id, and a,
        // ts, d and k have field ids 0, 2, 4 and 6, each the position of the column before. Table expected
        // holds the rows by DuckDB's formulas, with i = x - 1.
        assertMemoryLeak(() -> {
            copyParquetTestFile("partial_field_ids_row_groups.parquet");
            Assert.assertEquals("[-1,0,-1,2,-1,4,-1,6]", parquetColumnIds("partial_field_ids_row_groups.parquet"));
            execute("""
                    CREATE TABLE expected AS (
                        SELECT
                            CASE WHEN i % 7 = 0 THEN NULL ELSE i * 10 END b,
                            CASE WHEN i % 5 = 0 THEN NULL ELSE i::INT END a,
                            CASE WHEN i % 3 = 0 THEN NULL ELSE ('v' || i)::VARCHAR END s,
                            '2024-01-01'::TIMESTAMP + i * 1_000_000 ts,
                            i % 2 = 0 f,
                            i / 4.0 d,
                            NULL::INT n,
                            (i % 100)::INT k
                        FROM (SELECT x - 1 i FROM long_sequence(2_500))
                    )""");
            final String file = "read_parquet('partial_field_ids_row_groups.parquet')";
            // Every column, in file order and reversed, and each column with the one that has its position as id.
            for (String columns : new String[]{
                    "*", "k, n, d, f, ts, s, a, b",
                    "b, a", "a, b", "s, ts", "ts, s", "f, d", "d, f", "n, k", "k, n"
            }) {
                assertSqlCursors("SELECT " + columns + " FROM expected", "SELECT " + columns + " FROM " + file);
            }
            // DuckDB's aggregates of the file.
            assertAggregate(
                    "SELECT count() c, count(b) cb, count(a) ca, count(s) cs, count(n) cn, sum(b) sb, sum(a) sa, sum(d) sd,"
                            + " min(ts) min_ts, max(ts) max_ts, sum(CASE WHEN f THEN 1 ELSE 0 END) fs, sum(k) sk FROM " + file,
                    """
                            c\tcb\tca\tcs\tcn\tsb\tsa\tsd\tmin_ts\tmax_ts\tfs\tsk
                            2500\t2142\t2000\t1666\t0\t26764290\t2500000\t780937.5\t2024-01-01T00:00:00.000000Z\t2024-01-01T00:41:39.000000Z\t1250\t123750
                            """
            );
            for (String query : new String[]{
                    "SELECT k, count() c, count(a) ca, sum(a) sa, sum(b) sb, count(s) cs, sum(d) sd FROM %s GROUP BY k ORDER BY k",
                    "SELECT ts, count() c, sum(a) sa, sum(b) sb, count(s) cs, sum(d) sd, sum(k) sk FROM (SELECT * FROM %s ORDER BY ts) TIMESTAMP(ts) SAMPLE BY 10m",
                    "SELECT * FROM (SELECT * FROM (SELECT * FROM %s ORDER BY ts) TIMESTAMP(ts) LATEST ON ts PARTITION BY k) ORDER BY k"
            }) {
                assertSqlCursors(query.replace("%s", "expected"), query.replace("%s", file));
            }
        });
    }

    @Test
    public void testPartialFieldIdsVarchar() throws Exception {
        // DuckDB wrote INT a, without a field id, at position 0 and VARCHAR b, of field id 0, at position 1, and
        // reads a = 0, 1, ..., 9 and b = v0, v1, ..., v9.
        assertMemoryLeak(() -> {
            copyParquetTestFile("partial_field_ids_varchar.parquet");
            Assert.assertEquals("[-1,0]", parquetColumnIds("partial_field_ids_varchar.parquet"));
            final String file = "read_parquet('partial_field_ids_varchar.parquet')";
            final String rows = """
                    a\tb
                    0\tv0
                    1\tv1
                    2\tv2
                    3\tv3
                    4\tv4
                    5\tv5
                    6\tv6
                    7\tv7
                    8\tv8
                    9\tv9
                    """;
            assertFileScan("SELECT * FROM " + file, true, rows);
            assertFileScan("SELECT a, b FROM " + file, true, rows);
            assertFileScan("SELECT b, a FROM " + file, true, """
                    b\ta
                    v0\t0
                    v1\t1
                    v2\t2
                    v3\t3
                    v4\t4
                    v5\t5
                    v6\t6
                    v7\t7
                    v8\t8
                    v9\t9
                    """);
            assertFileScan("SELECT a FROM " + file, true, """
                    a
                    0
                    1
                    2
                    3
                    4
                    5
                    6
                    7
                    8
                    9
                    """);
            assertFileScan("SELECT b FROM " + file, true, """
                    b
                    v0
                    v1
                    v2
                    v3
                    v4
                    v5
                    v6
                    v7
                    v8
                    v9
                    """);
            assertFileScan("SELECT a, b FROM " + file + " WHERE b = 'v3'", false, """
                    a\tb
                    3\tv3
                    """);
            assertAggregate("SELECT count() c, sum(a) sa, min(b) min_b, max(b) max_b FROM " + file, """
                    c\tsa\tmin_b\tmax_b
                    10\t45\tv0\tv9
                    """);
        });
    }

    @Test
    public void testRleDictionaryIndexBitWidthOver32() throws Exception {
        // A foreign parquet whose RLE_DICTIONARY data page declares a dictionary
        // index bit width > 32 must surface a clean SQL error, not abort the JVM
        // via an unreachable!() in the bitpacked decoder. The committed fixture is
        // a valid dictionary-encoded INT32 column ("v") with only that single page
        // byte patched to 40; the generate_rle_dict_index_bitwidth_fixture Rust
        // test (core/rust/qdbr) builds and verifies it. Draining the cursor forces
        // the page decode that trips the guard.
        assertMemoryLeak(() -> {
            final String fixture = "rle_dict_index_bitwidth_over_32.parquet";
            final byte[] bytes;
            try (java.io.InputStream is = ReadParquetFunctionTest.class.getResourceAsStream(
                    "/sqllogictest/data/parquet-testing/broken/" + fixture)) {
                Assert.assertNotNull("missing test fixture on classpath", is);
                bytes = is.readAllBytes();
            }
            java.nio.file.Files.write(java.nio.file.Paths.get(root, fixture), bytes);

            sink.clear();
            sink.put("SELECT v FROM read_parquet('").put(fixture).put("')");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                try (RecordCursorFactory factory = compiler.compile(sink, sqlExecutionContext).getRecordCursorFactory()) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                            // drain to force page decode
                        }
                        Assert.fail("expected a decode error for an oversized dictionary index bit width");
                    }
                } catch (CairoException e) {
                    // Reaching a clean CairoException here -- rather than a JVM abort
                    // via the bitpacked decoder's unreachable!() -- is the contract.
                    // Both readers must surface the guard's specific "exceeds" detail:
                    // the parallel reader reports it directly, and the non-parallel
                    // ReadParquetRecordCursor now appends the underlying cause to its
                    // "likely corrupted" wrapper instead of discarding it, so a
                    // regression in either reader's path can no longer hide behind the
                    // other's wording. The Rust generate_rle_dict_index_bitwidth_fixture
                    // test pins the exact guard message.
                    TestUtils.assertContains(e.getMessage(), "exceeds");
                }
            }
        });
    }

    @Test
    public void testVarcharSliceCastToSymbol() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar('alpha', 'beta', 'gamma', 'delta') AS v" +
                    " FROM long_sequence(200))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT id, v::SYMBOL AS v FROM read_parquet('x.parquet') ORDER BY id");
                assertSqlCursors0("SELECT id, v::SYMBOL AS v FROM x ORDER BY id");
            }
        });
    }

    @Test
    public void testVarcharSliceCompoundGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar('a', 'b', 'c') AS v," +
                    " (x % 5)::INT AS grp" +
                    " FROM long_sequence(1000))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT v, grp, count() AS cnt FROM read_parquet('x.parquet') GROUP BY v, grp ORDER BY v, grp");
                assertSqlCursors0("SELECT v, grp, count() AS cnt FROM x GROUP BY v, grp ORDER BY v, grp");
            }
        });
    }

    @Test
    public void testVarcharSliceCopyToLarge() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar(5, 30, 1) AS v" +
                    " FROM long_sequence(10_000))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                execute("CREATE TABLE y (id LONG, v VARCHAR)");
                execute("INSERT INTO y SELECT * FROM read_parquet('x.parquet')");

                sink.clear();
                sink.put("SELECT * FROM y ORDER BY id");
                assertSqlCursors0("SELECT * FROM x ORDER BY id");
            }
        });
    }

    @Test
    public void testVarcharSliceDistinct() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar('alpha', 'beta', 'gamma', 'delta') AS v" +
                    " FROM long_sequence(500))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT DISTINCT v FROM read_parquet('x.parquet') ORDER BY v");
                assertSqlCursors0("SELECT DISTINCT v FROM x ORDER BY v");
            }
        });
    }

    @Test
    public void testVarcharSliceEqualityFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar('alpha', 'beta', 'gamma', 'delta') AS v" +
                    " FROM long_sequence(1000))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT * FROM read_parquet('x.parquet') WHERE v = 'alpha' ORDER BY id");
                assertSqlCursors0("SELECT * FROM x WHERE v = 'alpha' ORDER BY id");
            }
        });
    }

    @Test
    public void testVarcharSliceGroupByWithLength() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar('abc', 'de', 'f', 'ghij', NULL) AS v" +
                    " FROM long_sequence(500))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT v, length(v) AS len, count() AS cnt FROM read_parquet('x.parquet') GROUP BY v, length(v) ORDER BY v");
                assertSqlCursors0("SELECT v, length(v) AS len, count() AS cnt FROM x GROUP BY v, length(v) ORDER BY v");
            }
        });
    }

    @Test
    public void testVarcharSliceHighCardinalityGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar(10, 30, 0) AS v" +
                    " FROM long_sequence(10_000))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT v, count() AS cnt FROM read_parquet('x.parquet') GROUP BY v ORDER BY v");
                assertSqlCursors0("SELECT v, count() AS cnt FROM x GROUP BY v ORDER BY v");
            }
        });
    }

    @Test
    public void testVarcharSliceInsertAsSelect() throws Exception {
        // INSERT INTO ... SELECT ... FROM read_parquet() must correctly copy
        // VARCHAR_SLICE columns into a native VARCHAR column.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar('hello', 'world', NULL, '') AS v" +
                    " FROM long_sequence(100))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                execute("CREATE TABLE y (id LONG, v VARCHAR)");
                execute("INSERT INTO y SELECT * FROM read_parquet('x.parquet')");

                sink.clear();
                sink.put("SELECT * FROM y ORDER BY id");
                assertSqlCursors0("SELECT * FROM x ORDER BY id");
            }
        });
    }

    @Test
    public void testVarcharSliceIsNullFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " CASE WHEN x % 3 = 0 THEN NULL ELSE rnd_varchar('a', 'b', 'c') END AS v" +
                    " FROM long_sequence(300))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT * FROM read_parquet('x.parquet') WHERE v IS NULL ORDER BY id");
                assertSqlCursors0("SELECT * FROM x WHERE v IS NULL ORDER BY id");
            }
        });
    }

    @Test
    public void testVarcharSliceJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar('alpha', 'beta', 'gamma') AS v" +
                    " FROM long_sequence(100))");
            execute("CREATE TABLE b AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar('alpha', 'beta', 'delta') AS v," +
                    " rnd_long() AS val" +
                    " FROM long_sequence(100))");

            try (
                    Path pathA = new Path();
                    Path pathB = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader readerA = engine.getReader("a");
                    TableReader readerB = engine.getReader("b")
            ) {
                pathA.of(root).concat("a.parquet");
                PartitionEncoder.populateFromTableReader(readerA, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, pathA);
                Assert.assertTrue(Files.exists(pathA.$()));

                pathB.of(root).concat("b.parquet");
                PartitionEncoder.populateFromTableReader(readerB, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, pathB);
                Assert.assertTrue(Files.exists(pathB.$()));

                sink.clear();
                sink.put("SELECT a.id, a.v, b.val FROM read_parquet('a.parquet') a JOIN read_parquet('b.parquet') b ON a.v = b.v ORDER BY a.id, b.id");
                assertSqlCursors0("SELECT a.id, a.v, b.val FROM a JOIN b ON a.v = b.v ORDER BY a.id, b.id");
            }
        });
    }

    @Test
    public void testVarcharSliceLatestOn() throws Exception {
        // LATEST ON with a VARCHAR_SLICE column from read_parquet() must not
        // throw "invalid type" error.
        // Parallel parquet scan does not support LATEST ON, so skip in parallel mode.
        if (parallel) {
            return;
        }
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " rnd_varchar('a', 'b', 'c') AS v," +
                    " x AS val," +
                    " timestamp_sequence('2024-01-01', 1000000) AS ts" +
                    " FROM long_sequence(20)) TIMESTAMP(ts)");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT * FROM read_parquet('x.parquet') LATEST ON ts PARTITION BY v");
                assertSqlCursors0("SELECT * FROM x LATEST ON ts PARTITION BY v");
            }
        });
    }

    @Test
    public void testVarcharSliceLimitOffset() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar('alpha', 'beta', 'gamma', 'delta') AS v" +
                    " FROM long_sequence(500))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT * FROM read_parquet('x.parquet') ORDER BY id LIMIT 50, 60");
                assertSqlCursors0("SELECT * FROM x ORDER BY id LIMIT 50, 60");
            }
        });
    }

    @Test
    public void testVarcharSliceMultipleRowGroups() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar('alpha', 'beta', 'gamma', 'delta') AS v" +
                    " FROM long_sequence(5000))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encodeWithOptions(
                        partitionDescriptor,
                        path,
                        ParquetCompression.COMPRESSION_UNCOMPRESSED,
                        true,
                        false,
                        1000L,
                        0L,
                        ParquetVersion.PARQUET_VERSION_V1,
                        0.0
                );
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT * FROM read_parquet('x.parquet') ORDER BY id");
                assertSqlCursors0("SELECT * FROM x ORDER BY id");
            }
        });
    }

    @Test
    public void testVarcharSliceOrderByLimitMultipleRowGroups() throws Exception {
        // Regression test: the Async Top K path stores a comparator reference
        // pointing to decoded Parquet row group data. Between frames,
        // releaseDecodedFrameBuffers() frees that data, leaving a dangling pointer.
        // The comparator then reads freed memory, producing wrong sort results.
        // We use many small row groups and ORDER BY varchar LIMIT to trigger
        // the LimitedSizeLongTreeChain cross-frame comparison path.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar(5, 20, 0) AS v" +
                    " FROM long_sequence(50_000))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                // Use a very small row group size (10) to create many row groups
                // (5,000), ensuring the Async Top K workers process many frames
                // and release buffers between them.
                PartitionEncoder.encodeWithOptions(
                        partitionDescriptor,
                        path,
                        ParquetCompression.COMPRESSION_UNCOMPRESSED,
                        true,
                        false,
                        10,
                        0,
                        ParquetVersion.PARQUET_VERSION_V1,
                        0.0
                );
                Assert.assertTrue(Files.exists(path.$()));

                // ORDER BY varchar LIMIT triggers the Async Top K execution plan
                // in the parallel path. Run multiple times to catch non-determinism.
                // Use ORDER BY v, id to break ties deterministically.
                for (int i = 0; i < 5; i++) {
                    sink.clear();
                    sink.put("SELECT * FROM read_parquet('x.parquet') ORDER BY v, id LIMIT 10");
                    assertSqlCursors0("SELECT * FROM x ORDER BY v, id LIMIT 10");
                }
            }
        });
    }

    @Test
    public void testVarcharSliceOrderByWithNulls() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " CASE WHEN x % 4 = 0 THEN NULL ELSE rnd_varchar('alpha', 'beta', 'gamma') END AS v" +
                    " FROM long_sequence(200))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT * FROM read_parquet('x.parquet') ORDER BY v");
                assertSqlCursors0("SELECT * FROM x ORDER BY v");
            }
        });
    }

    @Test
    public void testVarcharSliceSampleBy() throws Exception {
        // SAMPLE BY is not supported in parallel parquet scan mode.
        if (parallel) {
            return;
        }
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " rnd_varchar('a', 'b', 'c') AS v," +
                    " rnd_long() AS val," +
                    " timestamp_sequence('2024-01-01', 1_000_000) AS ts" +
                    " FROM long_sequence(100)) TIMESTAMP(ts)");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT ts, v, count() FROM read_parquet('x.parquet') SAMPLE BY 1s");
                assertSqlCursors0("SELECT ts, v, count() FROM x SAMPLE BY 1s");
            }
        });
    }

    @Test
    public void testVarcharSliceStringFunctions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar('alpha', 'beta', 'gamma', 'delta') AS v" +
                    " FROM long_sequence(200))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT id, substring(v, 1, 3) AS sub, left(v, 2) AS l, right(v, 2) AS r, upper(v) AS u, lower(v) AS lo FROM read_parquet('x.parquet') ORDER BY id");
                assertSqlCursors0("SELECT id, substring(v, 1, 3) AS sub, left(v, 2) AS l, right(v, 2) AS r, upper(v) AS u, lower(v) AS lo FROM x ORDER BY id");
            }
        });
    }

    @Test
    public void testVarcharSliceSubquery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar('alpha', 'beta', 'gamma', 'delta') AS v" +
                    " FROM long_sequence(1000))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT * FROM (SELECT v, count() AS cnt FROM read_parquet('x.parquet') GROUP BY v) WHERE cnt > 1 ORDER BY v");
                assertSqlCursors0("SELECT * FROM (SELECT v, count() AS cnt FROM x GROUP BY v) WHERE cnt > 1 ORDER BY v");
            }
        });
    }

    @Test
    public void testVarcharSliceUnionAllWithString() throws Exception {
        // VARCHAR_SLICE (from read_parquet) UNION ALL with STRING column. The
        // matrix resolves this to STRING, requiring a VARCHAR_SLICE→STRING cast.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE vc AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar('hello', 'world', NULL) AS v" +
                    " FROM long_sequence(10))");
            execute("CREATE TABLE str AS (SELECT" +
                    " x AS id," +
                    " rnd_str(3, 6, 0) AS v" +
                    " FROM long_sequence(10))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("vc")
            ) {
                path.of(root).concat("vc.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                sink.clear();
                sink.put("SELECT * FROM read_parquet('vc.parquet') UNION ALL SELECT * FROM str");
                assertSqlCursors0("SELECT * FROM vc UNION ALL SELECT * FROM str");
            }
        });
    }

    @Test
    public void testVarcharSliceUnionAllWithVarchar() throws Exception {
        // VARCHAR_SLICE (from read_parquet) UNION ALL with native VARCHAR must not
        // trigger an assertion in generateCastFunctions().
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT" +
                    " x AS id," +
                    " rnd_varchar('hello', 'world', NULL) AS v" +
                    " FROM long_sequence(10))");

            try (
                    Path path = new Path();
                    PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                    TableReader reader = engine.getReader("x")
            ) {
                path.of(root).concat("x.parquet");
                PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                PartitionEncoder.encode(partitionDescriptor, path);
                Assert.assertTrue(Files.exists(path.$()));

                // VARCHAR_SLICE (read_parquet) UNION ALL VARCHAR (native table)
                sink.clear();
                sink.put("SELECT * FROM read_parquet('x.parquet') UNION ALL SELECT * FROM x");
                assertSqlCursors0("SELECT * FROM x UNION ALL SELECT * FROM x");

                // VARCHAR (native table) UNION ALL VARCHAR_SLICE (read_parquet)
                sink.clear();
                sink.put("SELECT * FROM x UNION ALL SELECT * FROM read_parquet('x.parquet')");
                assertSqlCursors0("SELECT * FROM x UNION ALL SELECT * FROM x");
            }
        });
    }

    private static void assertSqlCursors0(CharSequence expectedSql) throws SqlException {
        try (SqlCompiler sqlCompiler = engine.getSqlCompiler()) {
            TestUtils.assertSqlCursors(
                    sqlCompiler,
                    sqlExecutionContext,
                    expectedSql,
                    sink,
                    LOG,
                    true
            );
        }
    }

    private static void copyParquetFixture(String directory, String fixture) throws Exception {
        try (java.io.InputStream is = ReadParquetFunctionTest.class.getResourceAsStream(directory + fixture)) {
            Assert.assertNotNull("missing test fixture on classpath", is);
            java.nio.file.Files.write(java.nio.file.Paths.get(root, fixture), is.readAllBytes());
        }
    }

    private void assertIdsAndRowGroupsSkipped(String query, String expected, int expectedSkipped) throws Exception {
        assertQuery(query)
                .noLeakCheck()
                .supportsRandomAccess(parallel)
                .returns(expected);
        drainAndAssertRowGroupsSkipped(query, expectedSkipped);
    }

    private void assertRowGroupsSkipped(String query, String expected, int expectedSkipped) throws Exception {
        assertQuery(query)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns(expected);
        drainAndAssertRowGroupsSkipped(query, expectedSkipped);
    }

    private void drainAndAssertRowGroupsSkipped(String query, int expectedSkipped) throws Exception {
        ParquetRowGroupFilter.resetRowGroupsSkipped();
        try (
                RecordCursorFactory factory = select(query);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            while (cursor.hasNext()) {
                // drain a single pass so the skip counter covers exactly one scan
            }
        }
        Assert.assertEquals(query, expectedSkipped, ParquetRowGroupFilter.getRowGroupsSkipped());
    }

    private static String copyFixture(String fixture) throws java.io.IOException {
        try (java.io.InputStream is = ReadParquetFunctionTest.class.getResourceAsStream("/parquet-unordered/" + fixture)) {
            Assert.assertNotNull("missing test fixture on classpath", is);
            java.nio.file.Files.write(java.nio.file.Paths.get(root, fixture), is.readAllBytes());
        }
        return fixture;
    }

    // Copies a file of sqllogictest's data/parquet-testing directory to the input root.
    private static void copyParquetTestFile(String fileName) throws IOException {
        copyParquetTestFile(fileName, fileName);
    }

    private static void copyParquetTestFile(String fileName, String targetFileName) throws IOException {
        java.nio.file.Files.copy(
                java.nio.file.Paths.get(TestUtils.getTestResourcePath("/sqllogictest/data/parquet-testing/" + fileName)),
                java.nio.file.Paths.get(root, targetFileName),
                java.nio.file.StandardCopyOption.REPLACE_EXISTING
        );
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

    // The field id of each column of the file in the input root, in file order, such as [-1,0]; -1 stands
    // for a column without one.
    private static String parquetColumnIds(String fileName) {
        final FilesFacade ff = configuration.getFilesFacade();
        long fd = -1;
        long addr = 0;
        long fileSize = 0;
        try (Path path = new Path(); ParquetFileDecoder decoder = new ParquetFileDecoder()) {
            fd = TableUtils.openRO(ff, path.of(root).concat(fileName).$(), LOG);
            fileSize = ff.length(fd);
            addr = TableUtils.mapRO(ff, fd, fileSize, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
            decoder.of(addr, fileSize, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
            final StringSink ids = new StringSink();
            ids.put('[');
            for (int i = 0, n = decoder.metadata().getColumnCount(); i < n; i++) {
                if (i > 0) {
                    ids.put(',');
                }
                ids.put(decoder.metadata().getColumnId(i));
            }
            return ids.put(']').toString();
        } finally {
            ff.close(fd);
            ff.munmap(addr, fileSize, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
        }
    }

    // An aggregate of a read_parquet() file: one row, without random access.
    private void assertAggregate(String query, String expected) throws Exception {
        assertQuery(query)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns(expected);
    }

    // A scan of a read_parquet() file, filtered or not: the cursor of the parallel reader supports random
    // access, and the cursor of the serial one does not.
    private void assertFileScan(String query, boolean expectSize, String expected) throws Exception {
        assertQuery(query)
                .noLeakCheck()
                .supportsRandomAccess(parallel)
                .expectSize(expectSize)
                .returns(expected);
    }

    // Runs the factory of a read_parquet() query of swap.parquet, which the test replaces between runs.
    private void assertSwappedFileQuery(RecordCursorFactory factory, String expected) throws Exception {
        assertFactory(factory)
                .withContext(sqlExecutionContext)
                .supportsRandomAccess(parallel)
                .expectSize()
                .returns(expected);
    }

    private void testCursor(boolean rawArrayEncoding) throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_RAW_ARRAY_ENCODING_ENABLED, String.valueOf(rawArrayEncoding));
        assertMemoryLeak(() -> {
            final long rows = 10;
            execute(
                    "create table x as (select" +
                            " case when x % 2 = 0 then cast(x as int) end id," +
                            " case when x % 2 = 0 then rnd_int() end as a_long," +
                            " case when x % 2 = 0 then rnd_str(4,4,4,2) end as a_str," +
                            " case when x % 2 = 0 then rnd_varchar(1, 40, 1) end as a_varchar," +
                            " case when x % 2 = 0 then rnd_double_array(1) end as an_array," +
                            " case when x % 2 = 0 then rnd_boolean() end a_boolean," +
                            " case when x % 2 = 0 then rnd_short() end a_short," +
                            " case when x % 2 = 0 then rnd_byte() end a_byte," +
                            " case when x % 2 = 0 then rnd_char() end a_char," +
                            " case when x % 2 = 0 then rnd_uuid4() end a_uuid," +
                            " case when x % 2 = 0 then rnd_double() end a_double," +
                            " case when x % 2 = 0 then rnd_float() end a_float," +
                            " case when x % 2 = 0 then rnd_symbol(4,4,4,2) end as a_sym," +
                            " cast(rnd_timestamp('2015','2016',2) as date) as a_date," +
                            " rnd_long256() a_long256," +
                            " rnd_ipv4() a_ip," +
                            " rnd_geohash(4) a_geo_byte," +
                            " rnd_geohash(8) a_geo_short," +
                            " rnd_geohash(16) a_geo_int," +
                            " rnd_geohash(32) a_geo_long," +
                            " rnd_bin(10, 20, 2) a_bin," +
                            " timestamp_sequence('2015', " + Micros.DAY_MICROS + ") as a_ts," +
                            " timestamp_sequence_ns('2015', " + Nanos.DAY_NANOS + ") as a_ns," +
                            " from long_sequence(" + rows + ")) timestamp (a_ts) partition by YEAR"
            );
            // create a newer partition, so that 2015 partition is no longer the active one
            execute("insert into x (a_ts) values ('2016-01-01T00:00:00.000Z')");
            drainWalQueue();

            execute("alter table x convert partition to parquet where a_ts > 0");

            engine.releaseInactive();
            try (Path path = new Path()) {
                path.concat(engine.verifyTableName("x")).concat("2015.2").concat(PARQUET_PARTITION_NAME);

                sink.clear();
                sink.put("select * from read_parquet('").put(path).put("')");
                assertQuery(sink)
                        .noLeakCheck()
                        .timestamp("a_ts")
                        .supportsRandomAccess(parallel)
                        .expectSize()
                        .returns("""
                                id\ta_long\ta_str\ta_varchar\tan_array\ta_boolean\ta_short\ta_byte\ta_char\ta_uuid\ta_double\ta_float\ta_sym\ta_date\ta_long256\ta_ip\ta_geo_byte\ta_geo_short\ta_geo_int\ta_geo_long\ta_bin\ta_ts\ta_ns
                                null\tnull\t\t\tnull\tfalse\t0\t0\t\t\tnull\tnull\t\t2015-11-24T20:19:13.843Z\t0x2705e02c613acfc405374f5fbcef4819523eb59d99c647af9840ad8800156d26\t138.69.22.149\t0000\t11001010\t0000101000111011\t10100111010101011100000010101100\t\t2015-01-01T00:00:00.000000Z\t2015-01-01T00:00:00.000000000Z
                                2\t-461611463\tHYRX\t0L#YS\\%~\\2o#/ZUAI6Q,]K+BuHiX\t[0.8001121139739173,0.38642336707855873,0.92050039469858,0.16381374773748514,0.456344569609078,0.8664158914718532,0.40455469747939254,0.4149517697653501,0.5659429139861241,0.05384400312338511]\ttrue\t10633\t99\tU\t516e1efd-8bbc-4cf6-b7b4-f6e41fbfd55f\t0.9566236549439661\t0.11585981\tGPGW\t2015-08-13T19:00:41.832Z\t0x772c8b7f9505620ebbdfe8ff0cd60c64712fde5706d6ea2f545ded49c47eea61\t160.13.39.44\t1011\t01111111\t1001110001101111\t01100001100100000101101000010010\t\t2015-01-02T00:00:00.000000Z\t2015-01-02T00:00:00.000000000Z
                                null\tnull\t\t\tnull\tfalse\t0\t0\t\t\tnull\tnull\t\t2015-03-18T03:51:48.548Z\t0x8151081b8acafaddb0c1415d6f1c1b8d4b0a72b3339b8c7c1872e79ea1032246\t10.242.4.147\t0101\t11011101\t0100111110110111\t11111011010111010100001100001100\t\t2015-01-03T00:00:00.000000Z\t2015-01-03T00:00:00.000000000Z
                                4\t462277692\tCPSW\tc⾩ᷚM䘣⟩Mqk㉳+\u0093ً\uDAF5\uDE17qRӽ-\uDBED\uDC98\uDA30\uDEE01W씌䒙\uD8F2\uDE8E\t[0.5780746276543334,0.40791879008699594,0.12663676991275652,0.21485589614090927]\ttrue\t20602\t34\tR\t75d5b0b0-cb85-4935-bdb4-b866b1f58ae4\t0.09303344348778264\t0.7586254\t\t2015-02-18T07:26:10.141Z\t0x4a27205d291d7f124c83d07de0778e771bd70aaefd486767588c16c272288827\t10.195.39.84\t0010\t00011111\t0000101111100010\t10100011101111000010110110010001\t00000000 ff 70 3a c7 8a b3 14 cd 47 0b 0c 39 12\t2015-01-04T00:00:00.000000Z\t2015-01-04T00:00:00.000000000Z
                                null\tnull\t\t\tnull\tfalse\t0\t0\t\t\tnull\tnull\t\t2015-10-28T22:55:20.040Z\t0x60add80ba563dff19c7a8bc4087de26d94ccc98dfff078f4402416cee4460c10\t141.95.223.227\t0100\t10110011\t1111000100111001\t11000011101010100011100100001101\t00000000 2e 42 fa f5 6e 8f 80 e3 54 b8 07 b1 32 57 ff 9a
                                00000010 ef 88 cb\t2015-01-05T00:00:00.000000Z\t2015-01-05T00:00:00.000000000Z
                                6\t-1912522421\tCPSW\t\t[0.8108032283138068,0.5090837921075583,0.07828020681514525,0.31221963822035725,0.49153268154777974,0.9067923725015784,0.8379891991223047,0.29168465906260244,0.7165847318191405]\tfalse\t-1263\t94\tG\t5b915a23-c7cd-4bdd-a265-e3472b31b408\t0.7653255982993546\t0.1511578\tIBBT\t2015-10-08T17:04:47.213Z\t0xb920fef32b29e2e175c293f14debaf6235974aa062e344d4428960f4997837e7\t144.121.84.78\t1100\t10010111\t1101000000111011\t01101011001011110110101010101100\t00000000 11 e2 a3 24 4e 44 a8 0d fe 27 ec\t2015-01-06T00:00:00.000000Z\t2015-01-06T00:00:00.000000000Z
                                null\tnull\t\t\tnull\tfalse\t0\t0\t\t\tnull\tnull\t\t2015-11-02T02:46:25.381Z\t0xb52d3beafd7e60e76c2bf46366ae0e15674cfe523d1cfeb2ce57f611173ce55d\t108.81.46.184\t1111\t11111100\t0001011011110000\t11010011001111011010010100110010\t00000000 bb 2a 4b af 8f 89 df 35 8f da fe 33 98 80 85 20
                                00000010 53 3b 51\t2015-01-07T00:00:00.000000Z\t2015-01-07T00:00:00.000000000Z
                                8\t346891421\tVTJW\t1naz>A0'wQ@dx+UJo`-\t[0.5169565007469263,0.17094358360735395,0.15369837085455984,0.8461211697505234,0.5449970817079417,0.537020248377422,0.8405815493567417,0.005327467706811806,0.44638626240707313,0.31852531484741486,0.6479617440673516,0.605050319285447,0.7566252942139543,0.12217702189166091]\ttrue\t-21636\t33\tH\t9e0dcffb-7520-4bca-848a-d6b8f6962219\t0.3153349572730255\t0.0032519698\tSXUX\t2015-10-17T02:03:18.991Z\t0x41b1a691af3ce51f91a63337ac2e96836e87bac2e97465292db016df5ec48315\t126.254.162.195\t1110\t11001011\t1001101111110101\t11101000001101101011011100100011\t00000000 16 f3 89 a3 83 64 de d6 fd c4 5b c4 e9 19 47 8d
                                00000010 ad 11 bc\t2015-01-08T00:00:00.000000Z\t2015-01-08T00:00:00.000000000Z
                                null\tnull\t\t\tnull\tfalse\t0\t0\t\t\tnull\tnull\t\t\t0x25ab6a3b3808d94d30ec2498d018efdd67bf677cfe82f2528ebaf26ca19a89b9\t213.3.185.243\t0010\t01011011\t0100011111011011\t11110011001101101110011001111101\t00000000 c5 60 b7 d1 5a 0c e9 db 51 13 4d 59 20 c9 37 a1
                                00000010 00\t2015-01-09T00:00:00.000000Z\t2015-01-09T00:00:00.000000000Z
                                10\t2013697528\t\t\t[0.15274858078119136,0.7887510806568455,0.7468602267994937,0.23567419576658333,0.9976896430755934]\ttrue\t12861\t120\tI\ta0cd12e6-d39f-469a-9f88-06288f4b53ad\t0.9316283568969537\t0.8791439\tGPGW\t2015-03-04T04:42:20.407Z\t0x8ca81bb363d7ac4585afb517c8aee023d107b1affff76a2c79189b578191a8f6\t248.76.18.163\t0011\t11001010\t1101000010010101\t10101011110101111111110000001011\t00000000 87 28 92 a3 9b e3 cb c2 64 8a b0 35\t2015-01-10T00:00:00.000000Z\t2015-01-10T00:00:00.000000000Z
                                """);
            }
        });
    }
}
