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

package io.questdb.test.griffin.engine.table;

import io.questdb.PropertyKey;
import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.FullPartitionFrameCursorFactory;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.IntervalPartitionFrameCursorFactory;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrameDecoder;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.RowCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.LimitRecordCursorFactory;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.table.BwdTableReaderPageFrameCursor;
import io.questdb.griffin.engine.table.ExtraNullColumnCursorFactory;
import io.questdb.griffin.engine.table.PageFrameRecordCursorFactory;
import io.questdb.griffin.engine.table.PageFrameRecordCursorImpl;
import io.questdb.griffin.engine.table.PageFrameRowCursorFactory;
import io.questdb.griffin.engine.table.SelectedRecordCursorFactory;
import io.questdb.griffin.engine.table.SortedSymbolIndexRecordCursorFactory;
import io.questdb.griffin.engine.table.SortedSymbolIndexRowCursorFactory;
import io.questdb.griffin.engine.table.SymbolIndexRowCursorFactory;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.griffin.model.RuntimeIntervalModel;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.cairo.TableModel;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.io.InputStream;
import java.lang.classfile.Attributes;
import java.lang.classfile.ClassFile;
import java.lang.classfile.MethodModel;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;
import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_DESC;

public class PageFrameRecordCursorImplFactoryTest extends AbstractCairoTest {
    // One partition of 100 rows whose first two predate the ADD COLUMN. An ordinary walk cuts that
    // partition into two frames at the column top; a skip walk cuts it at the skip target instead.
    // Both cuts fit inside the default page frame size, so this needs no frame-size override.
    private static final String COLUMN_TOP_TABLE_ADD_COLUMN = "ALTER TABLE t ADD COLUMN pad INT";
    private static final String COLUMN_TOP_TABLE_DDL =
            "CREATE TABLE t (i INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL";
    private static final String COLUMN_TOP_TABLE_DML_ABOVE_TOP = """
            INSERT INTO t
            SELECT (x + 2)::INT, timestamp_sequence('2024-01-01T00:00:02', 1_000_000L), (x + 2)::INT
            FROM long_sequence(98)
            """;
    private static final String COLUMN_TOP_TABLE_DML_BELOW_TOP = """
            INSERT INTO t VALUES
            (1, '2024-01-01T00:00:00.000000Z'),
            (2, '2024-01-01T00:00:01.000000Z')
            """;
    // Three partitions of 5, 5 and 3 rows: a skip of 4 lands inside the first, which leaves the
    // frames of the two that follow numbered one lower than an ordinary walk numbers them.
    private static final String SKIP_WALK_TABLE_DDL =
            "CREATE TABLE bids (i INT, rating STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY";
    private static final String SKIP_WALK_TABLE_DML = """
            INSERT INTO bids VALUES
            (1, 'GOOD', '2000-01-01T00:00:00.000000Z'),
            (2, 'GOOD', '2000-01-01T00:00:01.000000Z'),
            (3, 'SCAM', '2000-01-01T00:00:02.000000Z'),
            (4, 'SCAM', '2000-01-01T00:00:03.000000Z'),
            (5, 'EXCELLENT', '2000-01-01T00:00:04.000000Z'),
            (6, 'SCAM', '2000-01-02T00:00:00.000000Z'),
            (7, 'GOOD', '2000-01-02T00:00:01.000000Z'),
            (8, 'GOOD', '2000-01-02T00:00:02.000000Z'),
            (9, 'GOOD', '2000-01-02T00:00:03.000000Z'),
            (10, 'GOOD', '2000-01-02T00:00:04.000000Z'),
            (11, 'SCAM', '2000-01-03T00:00:00.000000Z'),
            (12, 'UNKNOWN', '2000-01-03T00:00:01.000000Z'),
            (13, 'GOOD', '2000-01-03T00:00:02.000000Z')
            """;

    @Override
    public void setUp() {
        Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.CAIRO_DEFAULT_SYMBOL_INDEX_TYPE, TestUtils.randomSymbolIndexTypeName(rnd));
        super.setUp();
    }

    @Test
    public void testCalculateSizeAfterPartialRead() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, x::TIMESTAMP ts FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY");
            sqlExecutionContext.changePageFrameSizes(100, 100);
            for (String query : new String[]{"SELECT * FROM t", "SELECT * FROM t WHERE ts >= 1 AND ts < 2_000", "SELECT * FROM t ORDER BY ts DESC"}) {
                try (RecordCursorFactory factory = select(query)) {
                    // the read leaves the page frame cursor inside its first partition frame
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final RecordCursor.Counter counter = new RecordCursor.Counter();
                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                        Assert.assertEquals(query, 1_000, counter.get());
                    }
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        cursor.toTop();
                        final RecordCursor.Counter counter = new RecordCursor.Counter();
                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                        Assert.assertEquals(query, 1_000, counter.get());
                    }
                }
            }
        });
    }

    @Test
    public void testFailedOpenReleasesFilterState() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x id, ('k' || (x % 4))::SYMBOL s, ('k' || (x % 4))::SYMBOL s2, timestamp_sequence(0, 1_000) ts
                        FROM long_sequence(100)
                    ), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            final String[][] shapes = {
                    {"s IN ('k1', 'k2')", "FilterOnValues", "id\n1\n", "Frame Scan", "key filter: s IN ('k1', 'k2')"},
                    {"s NOT IN ('k1', 'k2')", "FilterOnExcludedValues", "id\n3\n", "Frame Scan", "key filter: s NOT IN ('k1', 'k2')"},
                    {"s IN (SELECT s FROM t WHERE id = 1)", "FilterOnSubQuery", "id\n1\n", "Index Scan", "keys: s IN (subquery #1)"}
            };
            for (String[] shape : shapes) {
                final String sql = "SELECT id FROM t WHERE " + shape[0] + " AND s = s2 AND id > 0 AND id::STRING ~ $1";
                bindVariableService.clear();
                bindVariableService.setStr(0, "[");
                try (RecordCursorFactory factory = select(sql)) {
                    assertMalformedRegexFailsOpen(factory, sql);
                }
                try (RecordCursorFactory factory = select(sql)) {
                    assertMalformedRegexFailsOpen(factory, sql);
                    bindVariableService.setStr(0, "^[13]$");
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        TestUtils.assertCursor(shape[2], cursor, factory.getMetadata(), true, new StringSink());
                    }
                }
                bindVariableService.setStr(0, "^[13]$");
                assertQuery(sql)
                        .noLeakCheck()
                        .withPlanContaining(shape[1])
                        .withBatchPlanContaining(shape[3], shape[4])
                        .sizeMayVary()
                        .returns(shape[2]);
                // Legacy FilterOnValues/FilterOnExcludedValues/FilterOnSubQuery poll statefulThrowExceptionIfTrippedTimeThrottledOrYield()
                // eagerly during getCursor(); batch cursors open lazily on hasNext().
                withQueryEngine(QueryEngine.LEGACY, () -> {
                    try (RecordCursorFactory factory = select(sql)) {
                        final SqlExecutionCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                            @Override
                            public void statefulThrowExceptionIfTrippedTimeThrottledOrYield() {
                                throw CairoException.queryCancelled();
                            }
                        };
                        final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                        try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                            Assert.fail(sql);
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                        } finally {
                            ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                        }
                    }
                });
            }
        });
    }

    @Test
    public void testFactory_FullPartitionFrameCursorFactory() throws Exception {
        assertMemoryLeak(() -> {
            final int N = 100;
            // Separate two symbol columns with primitive. It will make problems apparent if the index does not shift correctly
            TableToken tableToken;
            TableModel model = new TableModel(configuration, "x", PartitionBy.DAY).
                    col("a", ColumnType.STRING).
                    col("b", ColumnType.SYMBOL).indexed(true, N / 4).
                    col("i", ColumnType.INT).
                    col("c", ColumnType.SYMBOL).indexed(true, N / 4).
                    timestamp();
            tableToken = AbstractCairoTest.create(model);

            final Rnd rnd = new Rnd();
            final String[] symbols = new String[N];
            final int M = 1000;
            final long increment = 1000000 * 60L * 4;

            for (int i = 0; i < N; i++) {
                symbols[i] = rnd.nextChars(8).toString();
            }

            rnd.reset();

            // prepare the data
            long timestamp = 0;
            try (TableWriter writer = newOffPoolWriter(configuration, "x")) {
                for (int i = 0; i < M; i++) {
                    TableWriter.Row row = writer.newRow(timestamp += increment);
                    row.putStr(0, rnd.nextChars(20));
                    row.putSym(1, symbols[rnd.nextPositiveInt() % N]);
                    row.putInt(2, rnd.nextInt());
                    row.putSym(3, symbols[rnd.nextPositiveInt() % N]);
                    row.append();
                }
                writer.commit();
            }

            try (CairoEngine engine = new CairoEngine(configuration)) {
                String value = symbols[N - 10];
                int columnIndex;
                int symbolKey;
                GenericRecordMetadata metadata;
                try (TableReader reader = engine.getReader("x")) {
                    columnIndex = reader.getMetadata().getColumnIndexQuiet("b");
                    symbolKey = reader.getSymbolMapReader(columnIndex).keyOf(value);
                    metadata = GenericRecordMetadata.copyOf(reader.getMetadata());
                }
                RowCursorFactory symbolIndexRowCursorFactory = new SymbolIndexRowCursorFactory(
                        columnIndex,
                        symbolKey,
                        IndexReader.DIR_FORWARD,
                        null
                );
                try (FullPartitionFrameCursorFactory frameFactory = new FullPartitionFrameCursorFactory(tableToken, TableUtils.ANY_TABLE_VERSION, TestUtils.tableDescriptor(metadata), ORDER_ASC, null, false)) {
                    // entity index
                    final IntList columnIndexes = new IntList();
                    final IntList columnSizes = new IntList();
                    populateColumnTypes(metadata, columnIndexes, columnSizes);
                    PageFrameRecordCursorFactory factory = new PageFrameRecordCursorFactory(
                            configuration,
                            metadata,
                            frameFactory,
                            symbolIndexRowCursorFactory,
                            false,
                            null,
                            false,
                            columnIndexes,
                            columnSizes,
                            true,
                            false,
                            false
                    );
                    try (
                            SqlExecutionContext sqlExecutionContext = TestUtils.createSqlExecutionCtx(engine);
                            RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                    ) {
                        Record record = cursor.getRecord();
                        while (cursor.hasNext()) {
                            TestUtils.assertEquals(value, record.getSymA(1));
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testFactory_FullPartitionFrameCursorFactory1() throws Exception {
        // many partitions
        // num of rows is greater than page frame max rows
        final int numOfRows = 10000;
        final long increment = 1000000L * 60 * 60;
        final int skip = 0;
        final long expectedNumOfRows = 10000;

        testFactory_FullPartitionFrameCursorFactory(numOfRows, increment, skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_FullPartitionFrameCursorFactory1_skip() throws Exception {
        // many partitions
        // num of rows is greater than page frame max rows
        final int numOfRows = 10000;
        final long increment = 1000000L * 60 * 60;
        final int skip = 10;
        final long expectedNumOfRows = 10000;

        testFactory_FullPartitionFrameCursorFactory(numOfRows, increment, skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_FullPartitionFrameCursorFactory2() throws Exception {
        // many partitions
        // num of rows is less than page frame max rows
        final int numOfRows = 600;
        final long increment = 1000000L * 60 * 60;
        final int skip = 0;
        final long expectedNumOfRows = 600;

        testFactory_FullPartitionFrameCursorFactory(numOfRows, increment, skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_FullPartitionFrameCursorFactory2_skip() throws Exception {
        // many partitions
        // num of rows is less than page frame max rows
        final int numOfRows = 600;
        final long increment = 1000000L * 60 * 60;
        final int skip = 10;
        final long expectedNumOfRows = 600;

        testFactory_FullPartitionFrameCursorFactory(numOfRows, increment, skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_FullPartitionFrameCursorFactory3() throws Exception {
        // single partition
        // num of rows is greater than page frame max rows
        final int numOfRows = 10000;
        final long increment = 100L;
        final int skip = 0;
        final long expectedNumOfRows = 10000;

        testFactory_FullPartitionFrameCursorFactory(numOfRows, increment, skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_FullPartitionFrameCursorFactory3_skip() throws Exception {
        // single partition
        // num of rows is greater than page frame max rows
        final int numOfRows = 10000;
        final long increment = 100L;
        final int skip = 10;
        final long expectedNumOfRows = 10000;

        testFactory_FullPartitionFrameCursorFactory(numOfRows, increment, skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_FullPartitionFrameCursorFactory4() throws Exception {
        // single partition
        // num of rows is less than page frame max rows
        final int numOfRows = 600;
        final long increment = 100L;
        final int skip = 0;
        final long expectedNumOfRows = 600;

        testFactory_FullPartitionFrameCursorFactory(numOfRows, increment, skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_FullPartitionFrameCursorFactory4_skip() throws Exception {
        // single partition
        // num of rows is less than page frame max rows
        final int numOfRows = 600;
        final long increment = 100L;
        final int skip = 10;
        final long expectedNumOfRows = 600;

        testFactory_FullPartitionFrameCursorFactory(numOfRows, increment, skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_FullPartitionFrameCursorFactory_SymbolIndexFilter1() throws Exception {
        // many partitions
        // num of rows is greater than page frame max rows
        final int numOfRows = 10100;
        final long increment = 1000000L * 60 * 60;
        final int skip = 0;
        final long expectedNumOfRows = 1010;

        testFactory_FullPartitionFrameCursorFactory_SymbolIndexFilter(numOfRows, increment, skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_FullPartitionFrameCursorFactory_SymbolIndexFilter1_skip() throws Exception {
        // many partitions
        // num of rows is greater than page frame max rows
        final int numOfRows = 10100;
        final long increment = 1000000L * 60 * 60;
        final int skip = 20;
        final long expectedNumOfRows = 1010;

        testFactory_FullPartitionFrameCursorFactory_SymbolIndexFilter(numOfRows, increment, skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_FullPartitionFrameCursorFactory_SymbolIndexFilter2() throws Exception {
        // many partitions
        // num of rows is less than page frame max rows
        final int numOfRows = 9100;
        final long increment = 1000000L * 60 * 60;
        final int skip = 0;
        final long expectedNumOfRows = 910;

        testFactory_FullPartitionFrameCursorFactory_SymbolIndexFilter(numOfRows, increment, skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_FullPartitionFrameCursorFactory_SymbolIndexFilter2_skip() throws Exception {
        // many partitions
        // num of rows is less than page frame max rows
        final int numOfRows = 9100;
        final long increment = 1000000L * 60 * 60;
        final int skip = 20;
        final long expectedNumOfRows = 910;

        testFactory_FullPartitionFrameCursorFactory_SymbolIndexFilter(numOfRows, increment, skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_FullPartitionFrameCursorFactory_SymbolIndexFilter3() throws Exception {
        // single partition
        // num of rows is greater than page frame max rows
        final int numOfRows = 10100;
        final long increment = 10L;
        final int skip = 0;
        final long expectedNumOfRows = 1010;

        testFactory_FullPartitionFrameCursorFactory_SymbolIndexFilter(numOfRows, increment, skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_FullPartitionFrameCursorFactory_SymbolIndexFilter3_skip() throws Exception {
        // single partition
        // num of rows is greater than page frame max rows
        final int numOfRows = 10100;
        final long increment = 10L;
        final int skip = 15;
        final long expectedNumOfRows = 1010;

        testFactory_FullPartitionFrameCursorFactory_SymbolIndexFilter(numOfRows, increment, skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_FullPartitionFrameCursorFactory_SymbolIndexFilter4() throws Exception {
        // single partition
        // num of rows is less than page frame max rows
        final int numOfRows = 9100;
        final long increment = 10L;
        final int skip = 0;
        final long expectedNumOfRows = 910;

        testFactory_FullPartitionFrameCursorFactory_SymbolIndexFilter(numOfRows, increment, skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_FullPartitionFrameCursorFactory_SymbolIndexFilter4_skip() throws Exception {
        // single partition
        // num of rows is less than page frame max rows
        final int numOfRows = 9100;
        final long increment = 10L;
        final int skip = 15;
        final long expectedNumOfRows = 910;

        testFactory_FullPartitionFrameCursorFactory_SymbolIndexFilter(numOfRows, increment, skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory1() throws Exception {
        // many partitions
        // interval is the first partition
        // size is less than page frame max rows
        final int numOfRows = 10000;
        final long increment = 1000000L * 60 * 60;
        final long intervalHi = 1000000L * 60 * 60 * 24;
        final int skip = 0;
        final long expectedNumOfRows = 24 + 1;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{0L, intervalHi}), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory1_multipleIntervals() throws Exception {
        // many partitions
        // interval is the first partition
        // size is less than page frame max rows
        final int numOfRows = 10000;
        final long increment = 1000000L * 60 * 60;
        final long intervalLength = 1000000L * 60 * 60 * 12;
        final int skip = 0;
        final long expectedNumOfRows = 3 * (12 + 1);

        final long DAY = 1000000L * 60 * 60 * 24;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{
                0L, intervalLength,
                DAY, DAY + intervalLength,
                2 * DAY, 2 * DAY + intervalLength
        }), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory1_nonZeroStart_multipleIntervals() throws Exception {
        // many partitions
        // interval is the first partition
        // size is less than page frame max rows
        final int numOfRows = 10000;
        final long increment = 1000000L * 60 * 60;
        final long intervalLo = 1000000L * 60 * 60 * 4;
        final long intervalLength = 1000000L * 60 * 60 * 8;
        final int skip = 0;
        final long expectedNumOfRows = 3 * (8 + 1);

        final long DAY = 1000000L * 60 * 60 * 24;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{
                intervalLo, intervalLo + intervalLength,
                intervalLo + DAY, intervalLo + DAY + intervalLength,
                intervalLo + 2 * DAY, intervalLo + 2 * DAY + intervalLength
        }), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory1_skip() throws Exception {
        // many partitions
        // interval is the first partition
        // size is less than page frame max rows
        final int numOfRows = 10000;
        final long increment = 1000000L * 60 * 60;
        final long intervalHi = 1000000L * 60 * 60 * 24;
        final int skip = 10;
        final long expectedNumOfRows = 24 + 1;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{0L, intervalHi}), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory1_skip_multipleIntervals() throws Exception {
        // many partitions
        // interval is the first partition
        // size is less than page frame max rows
        final int numOfRows = 10000;
        final long increment = 1000000L * 60 * 60;
        final long intervalLength = 1000000L * 60 * 60 * 12;
        final int skip = 8;
        final long expectedNumOfRows = 3 * (12 + 1);

        final long DAY = 1000000L * 60 * 60 * 24;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{
                0L, intervalLength,
                DAY, DAY + intervalLength,
                2 * DAY, 2 * DAY + intervalLength
        }), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory1_skip_nonZeroStart_multipleIntervals() throws Exception {
        // many partitions
        // interval is the first partition
        // size is less than page frame max rows
        final int numOfRows = 10000;
        final long increment = 1000000L * 60 * 60;
        final long intervalLo = 1000000L * 60 * 60 * 4;
        final long intervalLength = 1000000L * 60 * 60 * 8;
        final int skip = 6;
        final long expectedNumOfRows = 3 * (8 + 1);

        final long DAY = 1000000L * 60 * 60 * 24;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{
                intervalLo, intervalLo + intervalLength,
                intervalLo + DAY, intervalLo + DAY + intervalLength,
                intervalLo + 2 * DAY, intervalLo + 2 * DAY + intervalLength
        }), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory_openStart() throws Exception {
        // many partitions
        // open lower bound (ts < X), interval spans multiple partitions.
        // The backward interval cursor's calculateSize() once stopped after the
        // first (newest) partition for this shape and undercounted by one.
        final int numOfRows = 10000;
        final long increment = 1000000L * 60 * 60;
        final long intervalHi = 1000000L * 60 * 60 * 24 * 3;
        final int skip = 0;
        final long expectedNumOfRows = 24 * 3 + 1;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{Long.MIN_VALUE, intervalHi}), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory_openStart_skip() throws Exception {
        // many partitions
        // open lower bound (ts < X), interval spans multiple partitions, with a
        // partial iteration before calculateSize() to exercise the mid-scan path.
        final int numOfRows = 10000;
        final long increment = 1000000L * 60 * 60;
        final long intervalHi = 1000000L * 60 * 60 * 24 * 3;
        final int skip = 10;
        final long expectedNumOfRows = 24 * 3 + 1;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{Long.MIN_VALUE, intervalHi}), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory_openEnd() throws Exception {
        // many partitions
        // open upper bound (ts > X), interval spans most partitions. Forward and
        // backward calculateSize() must both walk every partition in the range.
        final int numOfRows = 10000;
        final long increment = 1000000L * 60 * 60;
        final long intervalLo = 1000000L * 60 * 60 * 24 * 3;
        final int skip = 0;
        final long expectedNumOfRows = numOfRows - 24 * 3;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{intervalLo, Long.MAX_VALUE}), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory_openEnd_skip() throws Exception {
        // many partitions
        // open upper bound (ts > X) with a partial iteration before calculateSize().
        final int numOfRows = 10000;
        final long increment = 1000000L * 60 * 60;
        final long intervalLo = 1000000L * 60 * 60 * 24 * 3;
        final int skip = 10;
        final long expectedNumOfRows = numOfRows - 24 * 3;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{intervalLo, Long.MAX_VALUE}), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory2() throws Exception {
        // many partitions
        // interval is 3 partitions
        // size is less than page frame max rows
        final int numOfRows = 10000;
        final long increment = 1000000L * 60 * 60;
        final long intervalHi = 1000000L * 60 * 60 * 24 * 3;
        final int skip = 0;
        final long expectedNumOfRows = 24 * 3 + 1;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{0L, intervalHi}), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory2_nonZeroStart() throws Exception {
        // many partitions
        // interval is 3 partitions
        // size is less than page frame max rows
        final int numOfRows = 10000;
        final long increment = 1000000L * 60 * 60;
        final long start = 1000000L * 60 * 60 * 8;
        final long intervalHi = 1000000L * 60 * 60 * 24 * 3;
        final int skip = 0;
        final long expectedNumOfRows = -8 + 24 * 3 + 1;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{start, intervalHi}), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory2_skip() throws Exception {
        // many partitions
        // interval is 3 partitions
        // size is less than page frame max rows
        final int numOfRows = 10000;
        final long increment = 1000000L * 60 * 60;
        final long intervalHi = 1000000L * 60 * 60 * 24 * 3;
        final int skip = 10;
        final long expectedNumOfRows = 24 * 3 + 1;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{0L, intervalHi}), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory2_skip_nonZeroStart() throws Exception {
        // many partitions
        // interval is 3 partitions
        // size is less than page frame max rows
        final int numOfRows = 10000;
        final long increment = 1000000L * 60 * 60;
        final long start = 1000000L * 60 * 60 * 8;
        final long intervalHi = 1000000L * 60 * 60 * 24 * 3;
        final int skip = 1;
        final long expectedNumOfRows = -8 + 24 * 3 + 1;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{start, intervalHi}), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory3() throws Exception {
        // many partitions
        // interval is the first partition
        // size is greater than page frame max rows
        final int numOfRows = 10000;
        final long increment = 1000000L * 60;
        final long intervalHi = 1000000L * 60 * 60 * 24;
        final int skip = 0;
        final long expectedNumOfRows = 1440 + 1;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{0L, intervalHi}), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory3_multipleIntervals() throws Exception {
        // many partitions
        // interval is the first partition
        // size is greater than page frame max rows
        final int numOfRows = 10000;
        final long increment = 1000000L * 60;
        final long intervalLength = 1000000L * 60 * 60 * 18;
        final int skip = 0;
        final long expectedNumOfRows = 3 * (1080 + 1);

        final long DAY = 1000000L * 60 * 60 * 24;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{
                0L, intervalLength,
                DAY, DAY + intervalLength,
                2 * DAY, 2 * DAY + intervalLength
        }), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory3_nonZeroStart_multipleIntervals() throws Exception {
        // many partitions
        // interval is the first partition
        // size is greater than page frame max rows
        final int numOfRows = 10000;
        final long increment = 1000000L * 60;
        final long intervalLo = 1000000L * 60 * 60 * 4;
        final long intervalLength = 1000000L * 60 * 60 * 18;
        final int skip = 0;
        final long expectedNumOfRows = 3 * (1080 + 1);

        final long DAY = 1000000L * 60 * 60 * 24;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{
                intervalLo, intervalLo + intervalLength,
                intervalLo + DAY, intervalLo + DAY + intervalLength,
                intervalLo + 2 * DAY, intervalLo + 2 * DAY + intervalLength
        }), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory3_skip() throws Exception {
        // many partitions
        // interval is the first partition
        // size is greater than page frame max rows
        final int numOfRows = 10000;
        final long increment = 1000000L * 60;
        final long intervalHi = 1000000L * 60 * 60 * 24;
        final int skip = 10;
        final long expectedNumOfRows = 1440 + 1;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{0L, intervalHi}), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory3_skip_multipleIntervals() throws Exception {
        // many partitions
        // interval is the first partition
        // size is greater than page frame max rows
        final int numOfRows = 10000;
        final long increment = 1000000L * 60;
        final long intervalLength = 1000000L * 60 * 60 * 18;
        final int skip = 100;
        final long expectedNumOfRows = 3 * (1080 + 1);

        final long DAY = 1000000L * 60 * 60 * 24;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{
                0L, intervalLength,
                DAY, DAY + intervalLength,
                2 * DAY, 2 * DAY + intervalLength
        }), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory3_skip_nonZeroStart_multipleIntervals() throws Exception {
        // many partitions
        // interval is the first partition
        // size is greater than page frame max rows
        final int numOfRows = 10000;
        final long increment = 1000000L * 60;
        final long intervalLo = 1000000L * 60 * 60 * 2;
        final long intervalLength = 1000000L * 60 * 60 * 18;
        final int skip = 100;
        final long expectedNumOfRows = 3 * (1080 + 1);

        final long DAY = 1000000L * 60 * 60 * 24;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{
                intervalLo, intervalLo + intervalLength,
                intervalLo + DAY, intervalLo + DAY + intervalLength,
                intervalLo + 2 * DAY, intervalLo + 2 * DAY + intervalLength
        }), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory4() throws Exception {
        // single partition
        // interval is the first partition
        // size is greater than page frame max rows
        final int numOfRows = 10000;
        final long increment = 1L;
        final long intervalHi = 1000000L * 60 * 60 * 24;
        final int skip = 0;
        final long expectedNumOfRows = 10000;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{0L, intervalHi}), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory4_skip() throws Exception {
        // single partition
        // interval is the first partition
        // size is greater than page frame max rows
        final int numOfRows = 10000;
        final long increment = 1L;
        final long intervalHi = 1000000L * 60 * 60 * 24;
        final int skip = 10;
        final long expectedNumOfRows = 10000;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{0L, intervalHi}), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory5() throws Exception {
        // single partition
        // interval is the first partition
        // size is less than page frame max rows
        final int numOfRows = 600;
        final long increment = 10L;
        final long intervalHi = 1000000L * 60 * 60 * 24;
        final int skip = 0;
        final long expectedNumOfRows = 600;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{0L, intervalHi}), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory5_skip() throws Exception {
        // single partition
        // interval is the first partition
        // size is less than page frame max rows
        final int numOfRows = 600;
        final long increment = 10L;
        final long intervalHi = 1000000L * 60 * 60 * 24;
        final int skip = 10;
        final long expectedNumOfRows = 600;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{0L, intervalHi}), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory6() throws Exception {
        // single partition
        // interval does not include full partition
        // size is less than page frame max rows
        final int numOfRows = 600;
        final long increment = 100L;
        final long intervalHi = 1000L * 30;
        final int skip = 0;
        final long expectedNumOfRows = 300 + 1;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{0L, intervalHi}), skip, expectedNumOfRows);
    }

    @Test
    public void testFactory_IntervalPartitionFrameCursorFactory6_skip() throws Exception {
        // single partition
        // interval does not include full partition
        // size is less than page frame max rows
        final int numOfRows = 600;
        final long increment = 100L;
        final long intervalHi = 1000L * 30;
        final int skip = 10;
        final long expectedNumOfRows = 300 + 1;

        testFactory_IntervalPartitionFrameCursorFactory(numOfRows, increment, new LongList(new long[]{0L, intervalHi}), skip, expectedNumOfRows);
    }

    @Test
    public void testHasNextFitsHotInlineSize() throws Exception {
        // C2 does not inline a hot callee whose bytecode exceeds FreqInlineSize, 325 bytes by default, so a larger
        // hasNext() costs every row loop that drives the scan, such as a hash join's build and probe loops, a call.
        final byte[] classBytes;
        try (InputStream in = PageFrameRecordCursorImpl.class.getResourceAsStream("PageFrameRecordCursorImpl.class")) {
            Assert.assertNotNull(in);
            classBytes = in.readAllBytes();
        }
        int codeLength = -1;
        for (MethodModel method : ClassFile.of().parse(classBytes).methods()) {
            if (method.methodName().equalsString("hasNext") && method.methodType().equalsString("()Z")) {
                codeLength = method.findAttribute(Attributes.code()).orElseThrow().codeLength();
            }
        }
        Assert.assertTrue("hasNext() bytecode exceeds the C2 hot inline size", codeLength > 0 && codeLength <= 325);
    }

    @Test
    public void testIndexReaderOfLightweightFrame() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT timestamp_sequence(0, 1_000_000) ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE t ADD COLUMN sym SYMBOL INDEX");
            execute("INSERT INTO t SELECT timestamp_sequence(10_000_000, 1_000_000), 'a' FROM long_sequence(5)");
            execute("INSERT INTO t SELECT timestamp_sequence(86_400_000_000, 1_000_000), 'b' FROM long_sequence(5)");
            // PageFrameCursor is exposed by LEGACY PageFrameRecordCursorFactory; BATCH wraps scans in BatchRecordCursorFactory.
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            try {
                for (int order : new int[]{ORDER_ASC, ORDER_DESC}) {
                    try (
                            RecordCursorFactory factory = select("SELECT ts, sym FROM t");
                            PageFrameCursor frameCursor = factory.getPageFrameCursor(sqlExecutionContext, order)
                    ) {
                        // a lightweight frame describes a partition frame that no page frame has opened yet
                        PageFrame frame;
                        while ((frame = frameCursor.next(Long.MAX_VALUE)) != null) {
                            final long columnTop = frame.getPartitionIndex() == 0 ? 5 : 0;
                            Assert.assertEquals(columnTop, frame.getIndexReader(1, IndexReader.DIR_FORWARD).getColumnTop());
                            Assert.assertEquals(columnTop, frame.getIndexReader(1, IndexReader.DIR_BACKWARD).getColumnTop());
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testPageFrameBwdCursorNoColTops() throws Exception {
        // pageFrameMaxSize < rowCount
        testBwdPageFrameCursor(64, 4, 8, -1);
        testBwdPageFrameCursor(65, 4, 8, -1);
        // pageFrameMaxSize == rowCount
        testBwdPageFrameCursor(64, 32, 64, -1);
        // pageFrameMaxSize > rowCount
        testBwdPageFrameCursor(63, 32, 64, -1);
    }

    @Test
    public void testPageFrameBwdCursorWithColTops() throws Exception {
        // pageFrameMaxSize < rowCount
        testBwdPageFrameCursor(64, 8, 8, 3);
        testBwdPageFrameCursor(64, 8, 8, 8);
        testBwdPageFrameCursor(65, 8, 8, 11);
        // pageFrameMaxSize == rowCount
        testBwdPageFrameCursor(64, 64, 64, 32);
        // pageFrameMaxSize > rowCount
        testBwdPageFrameCursor(63, 64, 64, 61);
    }

    @Test
    public void testPageFrameCursorNoColTops() throws Exception {
        // pageFrameMaxSize < rowCount
        testFwdPageFrameCursor(64, 4, 8, -1);
        testFwdPageFrameCursor(65, 4, 8, -1);
        // pageFrameMaxSize == rowCount
        testFwdPageFrameCursor(64, 32, 64, -1);
        // pageFrameMaxSize > rowCount
        testFwdPageFrameCursor(63, 32, 64, -1);
    }

    @Test
    public void testPageFrameCursorWithColTops() throws Exception {
        // pageFrameMaxSize < rowCount
        testFwdPageFrameCursor(64, 8, 8, 3);
        testFwdPageFrameCursor(64, 8, 8, 8);
        testFwdPageFrameCursor(65, 8, 8, 11);
        // pageFrameMaxSize == rowCount
        testFwdPageFrameCursor(64, 64, 64, 32);
        // pageFrameMaxSize > rowCount
        testFwdPageFrameCursor(63, 64, 64, 61);
    }

    @Test
    public void testPageFrameMemoryRecordOfNullDropsSymbolTableSource() {
        class TestPageFrameMemoryRecord extends PageFrameMemoryRecord {
            private boolean hasSymbolTableSource() {
                return symbolTableSource != null;
            }
        }

        final TestPageFrameMemoryRecord record = new TestPageFrameMemoryRecord();
        try {
            record.of(new SymbolTableSource() {
                @Override
                public SymbolTable getSymbolTable(int columnIndex) {
                    return null;
                }

                @Override
                public SymbolTable newSymbolTable(int columnIndex) {
                    return null;
                }
            });
            Assert.assertTrue(record.hasSymbolTableSource());
            record.of(null);
            Assert.assertFalse(record.hasSymbolTableSource());
        } finally {
            record.close();
        }
    }

    /**
     * A skip walk cuts page frames at the skip target, an ordinary walk cuts them at the partition,
     * column-top and page-frame-size boundaries, and the two number the frames they produce
     * differently. The address cache is keyed by that number and survives toTop(), so a skip walk
     * that runs over the frames of an earlier ordinary walk used to read their addresses and page
     * limits with its own row counts - reading a STRING past the end of its aux page, or returning
     * another partition's rows.
     * <p>
     * The cursor-level tests below drive the cursor directly rather than through assertQuery(): the
     * defect needs a specific call sequence on ONE cursor (walk, then toTop, then a skip of a chosen
     * size), which a query's result alone cannot pin down - QueryAssertion picks its skip sizes at
     * random. The one query-level test, testNestedLimitRereadsTheSameRows(), goes through
     * assertQuery().returns() instead: a nested LIMIT issues that call sequence on its own, so a
     * query's result does pin that one down.
     */
    @Test
    public void testSkipRowsAfterFullWalkReadsTail() throws Exception {
        assertMemoryLeak(() -> {
            createSkipWalkTable();
            try (
                    RecordCursorFactory factory = engine.select("SELECT * FROM bids", sqlExecutionContext);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertEquals(13, walk(cursor, null));
                cursor.toTop();
                skipRows(cursor, 4);
                assertRemainingRows(cursor, """
                        5|EXCELLENT
                        6|SCAM
                        7|GOOD
                        8|GOOD
                        9|GOOD
                        10|GOOD
                        11|SCAM
                        12|UNKNOWN
                        13|GOOD
                        """);
            }
        });
    }

    /**
     * The same defect through the other cut: a skip target that covers a whole partition collapses
     * the two frames a column top splits that partition into.
     */
    @Test
    public void testSkipRowsOverColumnTopAfterFullWalkReadsTail() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE bids (i INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO bids VALUES
                    (1, '2000-01-01T00:00:00.000000Z'),
                    (2, '2000-01-01T00:00:01.000000Z'),
                    (3, '2000-01-01T00:00:02.000000Z')
                    """);
            execute("ALTER TABLE bids ADD COLUMN rating STRING");
            execute("""
                    INSERT INTO bids VALUES
                    (4, '2000-01-01T00:00:03.000000Z', 'SCAM'),
                    (5, '2000-01-01T00:00:04.000000Z', 'EXCELLENT'),
                    (6, '2000-01-02T00:00:00.000000Z', 'SCAM'),
                    (7, '2000-01-02T00:00:01.000000Z', 'GOOD'),
                    (8, '2000-01-02T00:00:02.000000Z', 'GOOD'),
                    (9, '2000-01-02T00:00:03.000000Z', 'GOOD'),
                    (10, '2000-01-02T00:00:04.000000Z', 'GOOD'),
                    (11, '2000-01-03T00:00:00.000000Z', 'SCAM'),
                    (12, '2000-01-03T00:00:01.000000Z', 'UNKNOWN'),
                    (13, '2000-01-03T00:00:02.000000Z', 'GOOD')
                    """);
            try (
                    RecordCursorFactory factory = engine.select("SELECT i, rating FROM bids", sqlExecutionContext);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertEquals(13, walk(cursor, null));
                cursor.toTop();
                skipRows(cursor, 5);
                assertRemainingRows(cursor, """
                        6|SCAM
                        7|GOOD
                        8|GOOD
                        9|GOOD
                        10|GOOD
                        11|SCAM
                        12|UNKNOWN
                        13|GOOD
                        """);
            }
        });
    }

    /**
     * The reverse order: an ordinary walk must not run over the frames a skip walk cached either.
     * A skipped frame carries no addresses at all, so reading its rows returns NULLs rather than
     * throwing.
     */
    @Test
    public void testFullWalkAfterSkipRowsReadsEveryRow() throws Exception {
        assertMemoryLeak(() -> {
            createSkipWalkTable();
            try (
                    RecordCursorFactory factory = engine.select("SELECT * FROM bids", sqlExecutionContext);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                skipRows(cursor, 4);
                Assert.assertEquals(9, walk(cursor, null));
                cursor.toTop();
                assertRemainingRows(cursor, """
                        1|GOOD
                        2|GOOD
                        3|SCAM
                        4|SCAM
                        5|EXCELLENT
                        6|SCAM
                        7|GOOD
                        8|GOOD
                        9|GOOD
                        10|GOOD
                        11|SCAM
                        12|UNKNOWN
                        13|GOOD
                        """);
            }
        });
    }

    /**
     * A layout can be cut by more than one skip: a from-top skip shapes its leading frames and a
     * later mid-walk skip appends its own, differently cut ones. The cursor must not then reuse that
     * layout for a walk that repeats only the leading skip - past the landing it cuts frames where an
     * ordinary walk cuts them, over ordinals the second skip filled with its own frames.
     */
    @Test
    public void testSkipRowsRepeatedAfterMidWalkSkipReadsTail() throws Exception {
        assertMemoryLeak(() -> {
            createSkipWalkTable();
            try (
                    RecordCursorFactory factory = engine.select("SELECT * FROM bids", sqlExecutionContext);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                skipRows(cursor, 4);
                Assert.assertTrue("the skip of 4 left no rows behind", cursor.hasNext());
                skipRows(cursor, 2);
                cursor.toTop();
                skipRows(cursor, 4);
                assertRemainingRows(cursor, """
                        5|EXCELLENT
                        6|SCAM
                        7|GOOD
                        8|GOOD
                        9|GOOD
                        10|GOOD
                        11|SCAM
                        12|UNKNOWN
                        13|GOOD
                        """);
            }
        });
    }

    /**
     * The same two cuts as the test above, but with the mid-walk skip asking for exactly as many rows
     * as the leading one. Only the ordinal the skip was issued at then tells the two cuts apart: the
     * mid-walk skip records its own, non-zero ordinal, which is what stops the last skip below -
     * issued from the top, so at ordinal 0 - from reusing a layout whose frames past the landing are
     * the second skip's, not an ordinary walk's.
     */
    @Test
    public void testSkipRowsRepeatedAfterEqualMidWalkSkipReadsTail() throws Exception {
        assertMemoryLeak(() -> {
            createSkipWalkTable();
            try (
                    RecordCursorFactory factory = engine.select("SELECT * FROM bids", sqlExecutionContext);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                skipRows(cursor, 4);
                Assert.assertTrue("the skip of 4 left no rows behind", cursor.hasNext());
                skipRows(cursor, 4);
                cursor.toTop();
                skipRows(cursor, 4);
                assertRemainingRows(cursor, """
                        5|EXCELLENT
                        6|SCAM
                        7|GOOD
                        8|GOOD
                        9|GOOD
                        10|GOOD
                        11|SCAM
                        12|UNKNOWN
                        13|GOOD
                        """);
            }
        });
    }

    /**
     * A skip issued past the first frame of a walk cannot drop the cache: this walk already handed
     * out frame ordinal 0, and its live row cursor still resolves rows against frameCount - 1. So a
     * mid-walk skip that finds frames of an earlier walk ahead of it has to skip row by row, which
     * leaves the numbering alone. Cutting frames instead renumbers from zero underneath the live row
     * cursor, and the skip of 2 below - which that row cursor absorbs whole - then leaves the next
     * hasNext() resolving frame ordinal -1.
     */
    @Test
    public void testSkipRowsMidWalkAfterFullWalkReadsTail() throws Exception {
        assertMemoryLeak(() -> {
            createSkipWalkTable();
            try (
                    RecordCursorFactory factory = engine.select("SELECT * FROM bids", sqlExecutionContext);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertEquals(13, walk(cursor, null));
                cursor.toTop();
                Assert.assertTrue("the table is not empty, so the first frame must yield a row", cursor.hasNext());
                skipRows(cursor, 2);
                assertRemainingRows(cursor, """
                        4|SCAM
                        5|EXCELLENT
                        6|SCAM
                        7|GOOD
                        8|GOOD
                        9|GOOD
                        10|GOOD
                        11|SCAM
                        12|UNKNOWN
                        13|GOOD
                        """);
            }
        });
    }

    /**
     * The query shape that drives the sequence above: the inner LIMIT issues its skip of 4 from the
     * top of the page frame cursor and the outer one immediately issues a mid-walk skip of 2 through
     * it (LimitRecordCursor.skipRows -> ensureReadyToConsume -> toTop -> base.skipRows, then
     * base.skipRows again). Reading the result twice - which the assertion battery does through
     * toTop() - re-issues the same leading skip over the layout the second skip cut.
     */
    @Test
    public void testNestedLimitRereadsTheSameRows() throws Exception {
        assertQuery("SELECT * FROM (SELECT * FROM bids LIMIT 4, 100) LIMIT 2, 5")
                .ddl(SKIP_WALK_TABLE_DDL, SKIP_WALK_TABLE_DML)
                .timestamp("ts")
                .expectSize()
                .returns("""
                        i\trating\tts
                        7\tGOOD\t2000-01-02T00:00:01.000000Z
                        8\tGOOD\t2000-01-02T00:00:02.000000Z
                        9\tGOOD\t2000-01-02T00:00:03.000000Z
                        """);
    }

    /**
     * The shape a user runs into. A CROSS JOIN sizes its slave, rewinds it, and only then reads it
     * ({@code CrossJoinRecordCursorFactory#getCursor}); the interval scan reports an unknown size, so the
     * slave's LIMIT sizes itself by running {@code PageFrameRecordCursorImpl.skipRows()}. That sizing walk
     * cuts frames at the skip target, the read after the rewind cuts them at the column top, and both
     * number their frames from zero - so the read used to bind the sizing walk's addressless skip frame
     * and report nulls for rows the LIMIT window does hold.
     */
    @Test
    public void testCrossJoinLimitRereadsSkippedSlave() throws Exception {
        assertQuery("""
                SELECT m.x, s.i, s.pad
                FROM long_sequence(2) m
                CROSS JOIN (SELECT i, pad FROM t WHERE ts IN '2024-01-01' LIMIT 10) s
                LIMIT 2,8""")
                .ddl(COLUMN_TOP_TABLE_DDL, COLUMN_TOP_TABLE_DML_BELOW_TOP, COLUMN_TOP_TABLE_ADD_COLUMN, COLUMN_TOP_TABLE_DML_ABOVE_TOP)
                .noRandomAccess()
                .withPlanContaining("Interval forward scan on: t")
                .withBatchPlanContaining("Cross Join", "Interval Scan", "intervals: ts in [2024-01-01, 2024-01-02)")
                .returns("""
                        x\ti\tpad
                        1\t3\t3
                        1\t4\t4
                        1\t5\t5
                        1\t6\t6
                        1\t7\t7
                        1\t8\t8
                        """);
    }

    /**
     * The same rewind, but with a skip that runs past the column top instead of landing before it: a
     * tail LIMIT skips every row but the last ten, which collapses the frames of the whole leading part
     * of the partition into skeletons. The read after the rewind then needs every one of those ordinals
     * back.
     */
    @Test
    public void testCrossJoinTailLimitRereadsSkippedSlave() throws Exception {
        assertQuery("""
                SELECT m.x, s.i, s.pad
                FROM long_sequence(2) m
                CROSS JOIN (SELECT i, pad FROM t WHERE ts IN '2024-01-01' LIMIT -10) s
                LIMIT 2,8""")
                .ddl(COLUMN_TOP_TABLE_DDL, COLUMN_TOP_TABLE_DML_BELOW_TOP, COLUMN_TOP_TABLE_ADD_COLUMN, COLUMN_TOP_TABLE_DML_ABOVE_TOP)
                .noRandomAccess()
                .withPlanContaining("Interval forward scan on: t")
                .withBatchPlanContaining("Cross Join", "Interval Scan", "intervals: ts in [2024-01-01, 2024-01-02)")
                .returns("""
                        x\ti\tpad
                        1\t93\t93
                        1\t94\t94
                        1\t95\t95
                        1\t96\t96
                        1\t97\t97
                        1\t98\t98
                        """);
    }

    /**
     * A skip walk whose rows an order-by then reaches again by row id. The sort walks the LIMIT once,
     * keeps a row id per row, and reads the rows back through {@code recordAt()}; a row id names a frame
     * by its ordinal, so dropping the skip walk's frames must not strand the ids the sort is holding.
     * The assertion battery re-reads the result, which drives that sequence twice.
     */
    @Test
    public void testOrderByOverSkippedLimitReadsByRowId() throws Exception {
        assertQuery("SELECT * FROM (SELECT i, pad FROM t WHERE ts IN '2024-01-01' LIMIT 2,12) ORDER BY i DESC")
                .ddl(COLUMN_TOP_TABLE_DDL, COLUMN_TOP_TABLE_DML_BELOW_TOP, COLUMN_TOP_TABLE_ADD_COLUMN, COLUMN_TOP_TABLE_DML_ABOVE_TOP)
                .withPlanContaining("Encode sort light", "Interval forward scan on: t")
                .withBatchPlanContaining("Sort", "Limit", "Interval Scan", "intervals: ts in [2024-01-01, 2024-01-02)")
                .returns("""
                        i\tpad
                        12\t12
                        11\t11
                        10\t10
                        9\t9
                        8\t8
                        7\t7
                        6\t6
                        5\t5
                        4\t4
                        3\t3
                        """);
    }

    /**
     * The same rewind with a PARQUET frame in the cache. A skip target that covers a whole partition
     * collapses it whatever its format, so the landing frame of the skip walk takes the ordinal the
     * ordinary walk gave the parquet partition - and a parquet ordinal carries a decoder and a row group
     * rather than page addresses, so reusing it reads the wrong partition entirely.
     */
    @Test
    public void testSkipRowsAfterFullWalkReadsTailOverParquetPartition() throws Exception {
        assertMemoryLeak(() -> {
            createSkipWalkTable();
            // 2000-01-03 is the active partition, which leaves the middle one convertible.
            execute("ALTER TABLE bids CONVERT PARTITION TO PARQUET LIST '2000-01-02'");
            try (
                    RecordCursorFactory factory = engine.select("SELECT * FROM bids", sqlExecutionContext);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertEquals(13, walk(cursor, null));
                cursor.toTop();
                skipRows(cursor, 4);
                assertRemainingRows(cursor, """
                        5|EXCELLENT
                        6|SCAM
                        7|GOOD
                        8|GOOD
                        9|GOOD
                        10|GOOD
                        11|SCAM
                        12|UNKNOWN
                        13|GOOD
                        """);
            }
        });
    }

    /**
     * A skip walk, a rewind, then a skip to a DIFFERENT target. The second walk cuts its frames
     * somewhere else than the cached ones are cut, so it must drop them rather than run over them.
     */
    @Test
    public void testSkipRowsAfterRewindWithDifferentTargetReadsTail() throws Exception {
        assertMemoryLeak(() -> {
            createSkipWalkTable();
            try (
                    RecordCursorFactory factory = engine.select("SELECT * FROM bids", sqlExecutionContext);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                skipRows(cursor, 4);
                Assert.assertEquals(9, walk(cursor, null));
                cursor.toTop();
                skipRows(cursor, 7);
                assertRemainingRows(cursor, """
                        8|GOOD
                        9|GOOD
                        10|GOOD
                        11|SCAM
                        12|UNKNOWN
                        13|GOOD
                        """);
            }
        });
    }

    /**
     * A skip walk, a rewind, then the SAME skip again - the one case where the cached frames do describe
     * the walk that is about to run, so the cursor keeps them. This is the shape a CROSS JOIN re-scans its
     * slave with, so it is also what stops the fix from re-pricing every frame on each master row.
     */
    @Test
    public void testSkipRowsRepeatedAfterRewindReadsTail() throws Exception {
        assertMemoryLeak(() -> {
            createSkipWalkTable();
            try (
                    RecordCursorFactory factory = engine.select("SELECT * FROM bids", sqlExecutionContext);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                skipRows(cursor, 4);
                Assert.assertEquals(9, walk(cursor, null));
                cursor.toTop();
                skipRows(cursor, 4);
                assertRemainingRows(cursor, """
                        5|EXCELLENT
                        6|SCAM
                        7|GOOD
                        8|GOOD
                        9|GOOD
                        10|GOOD
                        11|SCAM
                        12|UNKNOWN
                        13|GOOD
                        """);
            }
        });
    }

    /**
     * The same rewind through {@link BwdTableReaderPageFrameCursor}, whose skip walk collapses frames
     * the way the forward one's does. Driven directly so the skip size is pinned down: the planner turns
     * every ORDER BY ts DESC + LIMIT shape this test could use into a Top K or a sort, so SQL alone
     * cannot reach the backward skip walk. The factory assertion holds the test to a frame scan, and the
     * descending row order - which a forward scan cannot produce - holds it to the backward one.
     */
    @Test
    public void testSkipRowsAfterFullWalkReadsTailDescending() throws Exception {
        assertMemoryLeak(() -> {
            createSkipWalkTable();
            try (
                    RecordCursorFactory factory = engine.select("SELECT * FROM bids ORDER BY ts DESC", sqlExecutionContext);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                    // BATCH wraps table scans in BatchRecordCursorFactory rather than legacy PageFrameRecordCursorFactory.
                    Assert.assertTrue(
                            "ORDER BY ts DESC no longer scans page frames, so this test stopped covering the backward cursor",
                            factory.getBaseFactory() instanceof PageFrameRecordCursorFactory
                    );
                }
                Assert.assertEquals(13, walk(cursor, null));
                cursor.toTop();
                skipRows(cursor, 4);
                assertRemainingRows(cursor, """
                        9|GOOD
                        8|GOOD
                        7|GOOD
                        6|SCAM
                        5|EXCELLENT
                        4|SCAM
                        3|SCAM
                        2|GOOD
                        1|GOOD
                        """);
            }
        });
    }

    private static void assertMalformedRegexFailsOpen(RecordCursorFactory factory, String sql) throws Exception {
        try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
            Assert.fail(sql);
        } catch (SqlException e) {
            Assert.assertEquals(sql, sql.indexOf("$1") + 1, e.getPosition());
            TestUtils.assertContains(e.getFlyweightMessage(), "Unclosed character class");
        }
    }

    private static void assertRemainingRows(RecordCursor cursor, String expected) {
        final StringSink actual = new StringSink();
        walk(cursor, actual);
        TestUtils.assertEquals(expected, actual);
    }

    private static void skipRows(RecordCursor cursor, long rowCount) {
        final RecordCursor.Counter counter = new RecordCursor.Counter();
        counter.set(rowCount);
        cursor.skipRows(counter, RecordCursor.UNBOUNDED_ROW_COUNT);
        Assert.assertEquals("skipRows() left rows unskipped", 0, counter.get());
    }

    private static int walk(RecordCursor cursor, @Nullable StringSink sink) {
        final Record record = cursor.getRecord();
        int count = 0;
        while (cursor.hasNext()) {
            count++;
            if (sink != null) {
                sink.put(record.getInt(0)).put('|').put(record.getStrA(1)).put('\n');
            }
        }
        return count;
    }

    private void createSkipWalkTable() throws SqlException {
        execute(SKIP_WALK_TABLE_DDL);
        execute(SKIP_WALK_TABLE_DML);
    }

    private void populateColumnTypes(RecordMetadata metadata, IntList columnIndexes, IntList columnSizes) {
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            columnIndexes.add(i);
            columnSizes.add(Numbers.msb(ColumnType.sizeOf(metadata.getColumnType(i))));
        }
    }

    private void testBwdPageFrameCursor(int rowCount, int minSize, int maxSize, int startTopAt) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, minSize);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, maxSize);

        assertMemoryLeak(() -> {
            TableModel model = new TableModel(configuration, "x", PartitionBy.HOUR).
                    col("i", ColumnType.INT).
                    timestamp();
            TableToken tableToken = AbstractCairoTest.create(model);

            final Rnd rnd = new Rnd();
            final long increment = 1000000 * 60L * 4;

            // memoize Rnd output to be able to iterate it in backwards direction
            int[] rndInts = new int[rowCount];
            long[] rndLongs = new long[rowCount];
            CharSequence[] rndStrs = new CharSequence[rowCount];

            // prepare the data, writing rows in the backward direction
            long timestamp = 0;
            try (TableWriter writer = newOffPoolWriter(configuration, "x")) {
                int iIndex = writer.getColumnIndex("i");
                int jIndex = -1;
                int sIndex = -1;
                for (int i = 0; i < rowCount; i++) {
                    if (i == startTopAt) {
                        writer.addColumn("j", ColumnType.LONG, AllowAllSecurityContext.INSTANCE);
                        jIndex = writer.getColumnIndex("j");
                        writer.addColumn("s", ColumnType.STRING, AllowAllSecurityContext.INSTANCE);
                        sIndex = writer.getColumnIndex("s");
                    }

                    TableWriter.Row row = writer.newRow(timestamp += increment);
                    rndInts[i] = rnd.nextInt();
                    row.putInt(iIndex, rndInts[i]);
                    if (startTopAt > 0 && i >= startTopAt) {
                        rndLongs[i] = rnd.nextLong();
                        row.putLong(jIndex, rndLongs[i]);
                        rndStrs[i] = rnd.nextChars(32).toString();
                        row.putStr(sIndex, rndStrs[i]);
                    }
                    row.append();
                }
                writer.commit();
            }

            try (CairoEngine engine = new CairoEngine(configuration)) {
                GenericRecordMetadata metadata;
                try (TableReader reader = engine.getReader("x")) {
                    metadata = GenericRecordMetadata.copyOf(reader.getMetadata());
                }

                final IntList columnIndexes = new IntList();
                final IntList columnSizes = new IntList();
                populateColumnTypes(metadata, columnIndexes, columnSizes);

                try (FullPartitionFrameCursorFactory frameFactory = new FullPartitionFrameCursorFactory(tableToken, TableUtils.ANY_TABLE_VERSION, TestUtils.tableDescriptor(metadata), ORDER_ASC, null, false)) {
                    PageFrameRowCursorFactory rowCursorFactory = new PageFrameRowCursorFactory(ORDER_ASC); // stub RowCursorFactory
                    try (PageFrameRecordCursorFactory factory = new PageFrameRecordCursorFactory(
                            configuration,
                            metadata,
                            frameFactory,
                            rowCursorFactory,
                            false,
                            null,
                            true,
                            columnIndexes,
                            columnSizes,
                            true,
                            metadata.getTimestampIndex() != -1,
                            false
                    )) {

                        Assert.assertTrue(factory.supportsPageFrameCursor());

                        long ts = (rowCount + 1) * increment;
                        int rowIndex = rowCount - 1;
                        final DirectString dcs = new DirectString();
                        try (
                                SqlExecutionContext sqlExecutionContext = TestUtils.createSqlExecutionCtx(engine);
                                PageFrameCursor cursor = factory.getPageFrameCursor(sqlExecutionContext, ORDER_DESC)
                        ) {
                            PageFrame frame;
                            while ((frame = cursor.next()) != null) {
                                long len = frame.getPartitionHi() - frame.getPartitionLo();
                                Assert.assertTrue(len > 0);
                                Assert.assertTrue(len <= maxSize + minSize);

                                long intColAddr = frame.getPageAddress(0);
                                long tsColAddr = frame.getPageAddress(1);
                                long longColAddr = frame.getPageAddress(2);
                                long iStrColAddr = frame.getAuxPageAddress(3);
                                long dStrColAddr = frame.getPageAddress(3);

                                for (long i = len - 1; i > -1; i--) {
                                    Assert.assertEquals(rndInts[rowIndex], Unsafe.getInt(intColAddr + i * 4L));
                                    Assert.assertEquals(ts -= increment, Unsafe.getLong(tsColAddr + i * 8L));

                                    if (startTopAt > 0 && rowIndex >= startTopAt) {
                                        Assert.assertEquals(rndLongs[rowIndex], Unsafe.getLong(longColAddr + i * 8L));
                                        final long strOffset = Unsafe.getLong(iStrColAddr + i * 8);
                                        dcs.of(dStrColAddr + strOffset + 4, dStrColAddr + Unsafe.getLong(iStrColAddr + i * 8 + 8));
                                        TestUtils.assertEquals(rndStrs[rowIndex], dcs);
                                    }
                                    rowIndex--;
                                }
                            }
                            Assert.assertEquals(-1, rowIndex);
                        }
                    }
                }
            }
        });
        // This method can be called multiple times during the test. Remove created tables.
        tearDown();
        setUp();
    }

    private void testFactory_FullPartitionFrameCursorFactory(long increment, int skip, long expectedNumOfRows, int order) throws SqlException {
        try (CairoEngine engine = new CairoEngine(configuration)) {
            GenericRecordMetadata metadata;
            TableToken tableToken;
            try (TableReader reader = engine.getReader("x")) {
                metadata = GenericRecordMetadata.copyOf(reader.getMetadata());
                tableToken = reader.getTableToken();
            }
            final RowCursorFactory rowFactory = new PageFrameRowCursorFactory(order);
            try (FullPartitionFrameCursorFactory frameFactory = new FullPartitionFrameCursorFactory(tableToken, TableUtils.ANY_TABLE_VERSION, TestUtils.tableDescriptor(metadata), order, null, false)) {
                // entity index
                final IntList columnIndexes = new IntList();
                final IntList columnSizes = new IntList();
                populateColumnTypes(metadata, columnIndexes, columnSizes);
                PageFrameRecordCursorFactory factory = new PageFrameRecordCursorFactory(
                        configuration,
                        metadata,
                        frameFactory,
                        rowFactory,
                        false,
                        null,
                        false,
                        columnIndexes,
                        columnSizes,
                        true,
                        false,
                        false
                );
                try (
                        SqlExecutionContext sqlExecutionContext = TestUtils.createSqlExecutionCtx(engine);
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    RecordCursor.Counter counter = new RecordCursor.Counter();

                    if (skip > 0) {
                        Record record = cursor.getRecord();
                        while (counter.get() < skip && cursor.hasNext()) {
                            Assert.assertEquals((order == ORDER_ASC ? counter.get() : expectedNumOfRows - counter.get() - 1) * increment, record.getTimestamp(3));
                            counter.inc();
                        }
                    }

                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    Assert.assertEquals(expectedNumOfRows, counter.get());
                }
            }
        }
    }

    private void testFactory_FullPartitionFrameCursorFactory(int numOfRows, long increment, int skip, long expectedNumOfRows) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, "10");
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, "1000");

        assertMemoryLeak(() -> {
            final int numOfSymbols = 100;
            final TableModel model = new TableModel(configuration, "x", PartitionBy.DAY).
                    col("a", ColumnType.STRING).
                    col("b", ColumnType.SYMBOL).
                    col("i", ColumnType.INT).
                    timestamp();
            AbstractCairoTest.create(model);

            final Rnd rnd = new Rnd();

            final String[] symbols = new String[numOfSymbols];
            for (int i = 0; i < numOfSymbols; i++) {
                symbols[i] = rnd.nextChars(8).toString();
            }

            rnd.reset();

            // prepare the data
            long timestamp = 0;
            try (TableWriter writer = newOffPoolWriter(configuration, "x")) {
                for (int i = 0; i < numOfRows; i++) {
                    TableWriter.Row row = writer.newRow(timestamp);
                    row.putStr(0, rnd.nextChars(20));
                    row.putSym(1, symbols[rnd.nextPositiveInt() % numOfSymbols]);
                    row.putInt(2, rnd.nextInt());
                    row.append();

                    timestamp += increment;
                }
                writer.commit();
            }

            testFactory_FullPartitionFrameCursorFactory(increment, skip, expectedNumOfRows, ORDER_ASC);
            testFactory_FullPartitionFrameCursorFactory(increment, skip, expectedNumOfRows, ORDER_DESC);
        });
    }

    private void testFactory_FullPartitionFrameCursorFactory_SymbolIndexFilter(int numOfRows, long increment, int skip, long expectedNumOfRows) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, "10");
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, "1000");

        assertMemoryLeak(() -> {
            final int numOfSymbols = 10;
            final TableModel model = new TableModel(configuration, "x", PartitionBy.DAY).
                    col("a", ColumnType.STRING).
                    col("b", ColumnType.SYMBOL).indexed(true, numOfSymbols).
                    col("i", ColumnType.INT).
                    timestamp();
            final TableToken tableToken = AbstractCairoTest.create(model);

            final Rnd rnd = new Rnd();

            final String[] symbols = new String[numOfSymbols];
            for (int i = 0; i < numOfSymbols; i++) {
                symbols[i] = rnd.nextChars(8).toString();
            }

            rnd.reset();

            // prepare the data
            long timestamp = 0;
            try (TableWriter writer = newOffPoolWriter(configuration, "x")) {
                for (int i = 0; i < numOfRows; i++) {
                    TableWriter.Row row = writer.newRow(timestamp);
                    row.putStr(0, rnd.nextChars(20));
                    row.putSym(1, symbols[i % numOfSymbols]);
                    row.putInt(2, rnd.nextInt());
                    row.append();

                    timestamp += increment;
                }
                writer.commit();
            }

            try (CairoEngine engine = new CairoEngine(configuration)) {
                String value = symbols[0];
                int columnIndex;
                int symbolKey;
                GenericRecordMetadata metadata;
                try (TableReader reader = engine.getReader("x")) {
                    columnIndex = reader.getMetadata().getColumnIndexQuiet("b");
                    symbolKey = reader.getSymbolMapReader(columnIndex).keyOf(value);
                    metadata = GenericRecordMetadata.copyOf(reader.getMetadata());
                }
                RowCursorFactory symbolIndexRowCursorFactory = new SymbolIndexRowCursorFactory(
                        columnIndex,
                        symbolKey,
                        IndexReader.DIR_FORWARD,
                        null
                );
                try (FullPartitionFrameCursorFactory frameFactory = new FullPartitionFrameCursorFactory(tableToken, TableUtils.ANY_TABLE_VERSION, TestUtils.tableDescriptor(metadata), ORDER_ASC, null, false)) {
                    // entity index
                    final IntList columnIndexes = new IntList();
                    final IntList columnSizes = new IntList();
                    populateColumnTypes(metadata, columnIndexes, columnSizes);
                    PageFrameRecordCursorFactory factory = new PageFrameRecordCursorFactory(
                            configuration,
                            metadata,
                            frameFactory,
                            symbolIndexRowCursorFactory,
                            false,
                            null,
                            false,
                            columnIndexes,
                            columnSizes,
                            true,
                            false,
                            false
                    );
                    try (
                            SqlExecutionContext sqlExecutionContext = TestUtils.createSqlExecutionCtx(engine);
                            RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                    ) {
                        RecordCursor.Counter counter = new RecordCursor.Counter();

                        if (skip > 0) {
                            Record record = cursor.getRecord();
                            while (counter.get() < skip && cursor.hasNext()) {
                                Assert.assertEquals(counter.get() * numOfSymbols * increment, record.getTimestamp(3));
                                counter.inc();
                            }
                        }

                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                        Assert.assertEquals(expectedNumOfRows, counter.get());
                    }
                }
            }
        });
    }

    private void testFactory_IntervalPartitionFrameCursorFactory(int numOfRows, long increment, LongList intervals, int skip, long expectedNumOfRows) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, "10");
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, "1000");

        assertMemoryLeak(() -> {
            final TableModel model = new TableModel(configuration, "x", PartitionBy.DAY).
                    col("a", ColumnType.STRING).
                    col("b", ColumnType.SYMBOL).
                    col("i", ColumnType.INT).
                    timestamp();
            final TableToken tableToken = AbstractCairoTest.create(model);

            final Rnd rnd = new Rnd();

            final int numOfSymbols = 100;
            final String[] symbols = new String[numOfSymbols];
            for (int i = 0; i < numOfSymbols; i++) {
                symbols[i] = rnd.nextChars(8).toString();
            }

            rnd.reset();

            // prepare the data
            long timestamp = 0;
            try (TableWriter writer = newOffPoolWriter(configuration, "x")) {
                for (int i = 0; i < numOfRows; i++) {
                    TableWriter.Row row = writer.newRow(timestamp);
                    row.putStr(0, rnd.nextChars(20));
                    row.putSym(1, symbols[rnd.nextPositiveInt() % numOfSymbols]);
                    row.putInt(2, rnd.nextInt());
                    row.append();

                    timestamp += increment;
                }
                writer.commit();
            }

            try (CairoEngine engine = new CairoEngine(configuration)) {
                GenericRecordMetadata metadata;
                int timestampType;
                try (TableReader reader = engine.getReader("x")) {
                    metadata = GenericRecordMetadata.copyOf(reader.getMetadata());
                    timestampType = reader.getMetadata().getTimestampType();
                }

                // Exercise both scan directions. calculateSize() must agree with the
                // materialized row count regardless of order; the backward interval
                // cursor in particular once stopped after the first partition.
                assertIntervalCalculateSize(engine, tableToken, metadata, timestampType, intervals, increment, skip, expectedNumOfRows, ORDER_ASC);
                assertIntervalCalculateSize(engine, tableToken, metadata, timestampType, intervals, increment, skip, expectedNumOfRows, ORDER_DESC);
            }
        });
    }

    private void assertIntervalCalculateSize(
            CairoEngine engine,
            TableToken tableToken,
            GenericRecordMetadata metadata,
            int timestampType,
            LongList intervals,
            long increment,
            int skip,
            long expectedNumOfRows,
            int order
    ) throws SqlException {
        final RuntimeIntervalModel intervalModel = new RuntimeIntervalModel(
                ColumnType.getTimestampDriver(timestampType),
                PartitionBy.DAY,
                intervals,
                new ObjList<>()
        );
        final RowCursorFactory rowFactory = new PageFrameRowCursorFactory(order);
        try (IntervalPartitionFrameCursorFactory frameFactory = new IntervalPartitionFrameCursorFactory(
                tableToken, TableUtils.ANY_TABLE_VERSION, intervalModel, TestUtils.tableDescriptor(metadata), order, null, false
        )) {
            final IntList columnIndexes = new IntList();
            final IntList columnSizes = new IntList();
            populateColumnTypes(metadata, columnIndexes, columnSizes);
            PageFrameRecordCursorFactory factory = new PageFrameRecordCursorFactory(
                    configuration,
                    metadata,
                    frameFactory,
                    rowFactory,
                    false,
                    null,
                    false,
                    columnIndexes,
                    columnSizes,
                    true,
                    false,
                    false
            );
            try (
                    SqlExecutionContext sqlExecutionContext = TestUtils.createSqlExecutionCtx(engine);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                RecordCursor.Counter counter = new RecordCursor.Counter();

                if (skip > 0) {
                    Record record = cursor.getRecord();
                    while (counter.get() < skip && cursor.hasNext()) {
                        // Per-row timestamp check only holds for a forward scan with a
                        // closed lower bound; an open lower bound (Long.MIN_VALUE) starts
                        // at the first data row, not at the interval bound.
                        if (order == ORDER_ASC && intervals.getQuick(0) >= 0) {
                            Assert.assertEquals(intervals.getQuick(0) + counter.get() * increment, record.getTimestamp(3));
                        }
                        counter.inc();
                    }
                }

                cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                Assert.assertEquals(expectedNumOfRows, counter.get());
            }
        }
    }

    private void testFwdPageFrameCursor(int rowCount, int minSize, int maxSize, int startTopAt) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, minSize);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, maxSize);

        assertMemoryLeak(() -> {
            TableModel model = new TableModel(configuration, "x", PartitionBy.HOUR).
                    col("i", ColumnType.INT).
                    timestamp();
            TableToken tt = AbstractCairoTest.create(model);

            final Rnd rnd = new Rnd();
            final long increment = 1000000 * 60L * 4;

            // prepare the data
            long timestamp = 0;
            try (TableWriter writer = newOffPoolWriter(configuration, "x")) {
                int iIndex = writer.getColumnIndex("i");
                int jIndex = -1;
                int sIndex = -1;
                for (int i = 0; i < rowCount; i++) {
                    if (i == startTopAt) {
                        writer.addColumn("j", ColumnType.LONG, AllowAllSecurityContext.INSTANCE);
                        jIndex = writer.getColumnIndex("j");
                        writer.addColumn("s", ColumnType.STRING, AllowAllSecurityContext.INSTANCE);
                        sIndex = writer.getColumnIndex("s");
                    }

                    TableWriter.Row row = writer.newRow(timestamp += increment);
                    row.putInt(iIndex, rnd.nextInt());
                    if (startTopAt > 0 && i >= startTopAt) {
                        row.putLong(jIndex, rnd.nextLong());
                        row.putStr(sIndex, rnd.nextChars(32));
                    }
                    row.append();
                }
                writer.commit();
            }

            try (CairoEngine engine = new CairoEngine(configuration)) {
                GenericRecordMetadata metadata;
                try (TableReader reader = engine.getReader("x")) {
                    metadata = GenericRecordMetadata.copyOf(reader.getMetadata());
                }

                final IntList columnIndexes = new IntList();
                final IntList columnSizes = new IntList();
                populateColumnTypes(metadata, columnIndexes, columnSizes);

                try (FullPartitionFrameCursorFactory frameFactory = new FullPartitionFrameCursorFactory(tt, TableUtils.ANY_TABLE_VERSION, TestUtils.tableDescriptor(metadata), ORDER_ASC, null, false)) {
                    PageFrameRowCursorFactory rowCursorFactory = new PageFrameRowCursorFactory(ORDER_ASC); // stub RowCursorFactory
                    try (PageFrameRecordCursorFactory factory = new PageFrameRecordCursorFactory(
                            configuration,
                            metadata,
                            frameFactory,
                            rowCursorFactory,
                            false,
                            null,
                            true,
                            columnIndexes,
                            columnSizes,
                            true,
                            metadata.getTimestampIndex() != -1,
                            false
                    )) {

                        Assert.assertTrue(factory.supportsPageFrameCursor());

                        rnd.reset();
                        long ts = 0;
                        int rowIndex = 0;
                        final DirectString dcs = new DirectString();
                        try (
                                SqlExecutionContext sqlExecutionContext = TestUtils.createSqlExecutionCtx(engine);
                                PageFrameCursor cursor = factory.getPageFrameCursor(sqlExecutionContext, ORDER_ASC)
                        ) {
                            PageFrame frame;
                            while ((frame = cursor.next()) != null) {
                                long len = frame.getPartitionHi() - frame.getPartitionLo();
                                Assert.assertTrue(len > 0);
                                Assert.assertTrue(len <= maxSize + minSize);

                                long intColAddr = frame.getPageAddress(0);
                                long tsColAddr = frame.getPageAddress(1);
                                long longColAddr = frame.getPageAddress(2);
                                long iStrColAddr = frame.getAuxPageAddress(3);
                                long dStrColAddr = frame.getPageAddress(3);

                                for (long i = 0; i < len; i++, rowIndex++) {
                                    Assert.assertEquals(rnd.nextInt(), Unsafe.getInt(intColAddr + i * 4L));
                                    Assert.assertEquals(ts += increment, Unsafe.getLong(tsColAddr + i * 8L));

                                    if (startTopAt > 0 && rowIndex >= startTopAt) {
                                        Assert.assertEquals(rnd.nextLong(), Unsafe.getLong(longColAddr + i * 8L));
                                        final long strOffset = Unsafe.getLong(iStrColAddr + i * 8);
                                        dcs.of(dStrColAddr + strOffset + 4, dStrColAddr + Unsafe.getLong(iStrColAddr + i * 8 + 8));
                                        TestUtils.assertEquals(rnd.nextChars(32), dcs);
                                    }
                                }
                            }
                            Assert.assertEquals(rowCount, rowIndex);
                        }
                    }
                }
            }
        });
        tearDown();
        setUp();
    }

    @Test
    public void testInexactFrameLeadingDecodeAndSkipRows() throws Exception {
        assertMemoryLeak(() -> {
            final int frameRows = 100;
            final long inexactState = allocInexactFrameState(frameRows);
            final long baseBuf = Unsafe.malloc((long) frameRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            for (int i = 0; i < frameRows; i++) {
                Unsafe.getUnsafe().putLong(baseBuf + (long) i * Long.BYTES, i);
            }
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
            metadata.setTimestampIndex(0);
            final RecordCursor.Counter counter = new RecordCursor.Counter();
            final RecordCursor.Counter sizeCounter = new RecordCursor.Counter();

            try {
                // Case 1: Exact 5-row frame 0 + unresolved inexact 100-row frame 1 under skipRows(5, 0)
                // (LimitRecordCursor.calculateSize() for LIMIT 5): must NOT decode frame 1.
                {
                    try (TrackingInexactDecoder decoder = new TrackingInexactDecoder(new int[]{5, 50}, new long[]{0, 10_000})) {
                        final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                            @Override
                            public PartitionFrameDecoder newPartitionFrameDecoder() {
                                return decoder;
                            }
                        };
                        final SyntheticInexactFrame[] frames = {
                                new SyntheticInexactFrame(0, 0, 5, 5, -1, baseBuf, 5L * Long.BYTES, 0),
                                new SyntheticInexactFrame(inexactState, 0, frameRows, 0, -1, baseBuf, (long) frameRows * Long.BYTES, 1)
                        };
                        try (PageFrameRecordCursorImpl cursor = new PageFrameRecordCursorImpl(
                                cfg, metadata, new PageFrameRowCursorFactory(ORDER_ASC), true, null)) {
                            final SyntheticInexactFrameCursor fc = new SyntheticInexactFrameCursor(frames);
                            cursor.of(fc, sqlExecutionContext);

                            // skipRows(5, 0): stops at exact frame 0 boundary, zero decode of frame 1.
                            counter.set(5);
                            cursor.skipRows(counter, 0);
                            Assert.assertEquals(0, counter.get());
                            Assert.assertEquals(0, decoder.leadingCalls);
                            Assert.assertEquals(0, decoder.fullCalls);
                            Assert.assertFalse(cursor.hasNext());
                            sizeCounter.clear();
                            cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), sizeCounter);
                            Assert.assertEquals(0, sizeCounter.get());
                            // Repeat skipRows on already-exhausted cursor is a no-op.
                            counter.set(3);
                            cursor.skipRows(counter, 5);
                            Assert.assertEquals(3, counter.get());

                            // skipRows(2, 0): lands inside exact frame 0 -> exhausts without decoding.
                            cursor.toTop();
                            counter.set(2);
                            cursor.skipRows(counter, 0);
                            Assert.assertEquals(0, counter.get());
                            Assert.assertFalse(cursor.hasNext());

                            // skipRows(0, 0) and negative maxRows (-5): exhausts immediately with 0 decodes.
                            cursor.toTop();
                            counter.set(0);
                            cursor.skipRows(counter, 0);
                            Assert.assertFalse(cursor.hasNext());
                            Assert.assertEquals(0, decoder.leadingCalls);
                            cursor.toTop();
                            counter.set(0);
                            cursor.skipRows(counter, -5);
                            Assert.assertFalse(cursor.hasNext());
                            Assert.assertEquals(0, decoder.leadingCalls);

                            // skipRows(5, 7): skipTarget drops to 0 after exact frame 0 with maxRowsAfterSkip=7 > 0,
                            // continues to frame 1 and decodes leading 7 rows only!
                            cursor.toTop();
                            counter.set(5);
                            cursor.skipRows(counter, 7);
                            Assert.assertEquals(0, counter.get());
                            Assert.assertEquals(1, decoder.leadingCalls);
                            Assert.assertEquals(7, decoder.lastMaxRows);
                            Assert.assertEquals(0, decoder.fullCalls);
                            final Record rec = cursor.getRecord();
                            for (int i = 0; i < 7; i++) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(10_000L + i, rec.getTimestamp(0));
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }

                // Case 2: Unresolved inexact frame 0 (50 survivors out of 100):
                // - skipRows(0, 10) does NOT decode; hasNext() decodes leading 10 once; toTop() pass 2 hits cache.
                // - skipRows(5, 10) decodes leading 15 once (reusing landingMemory), yields [5..15).
                // - skipRows(0, 10) + calculateSize() decodes leading 10 only; skipRows(0, 200) + calculateSize() decodes full.
                // - Mid-frame rowCursor drain with maxRows=0 and maxRows>0.
                // - skipRows(5, Long.MAX_VALUE) does full decode without overflow.
                {
                    try (TrackingInexactDecoder decoder = new TrackingInexactDecoder(new int[]{50}, new long[]{1_000})) {
                        final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                            @Override
                            public PartitionFrameDecoder newPartitionFrameDecoder() {
                                return decoder;
                            }
                        };
                        final SyntheticInexactFrame[] frames = {
                                new SyntheticInexactFrame(inexactState, 0, frameRows, 0, -1, baseBuf, (long) frameRows * Long.BYTES, 0)
                        };
                        try (PageFrameRecordCursorImpl cursor = new PageFrameRecordCursorImpl(
                                cfg, metadata, new PageFrameRowCursorFactory(ORDER_ASC), true, null)) {
                            final SyntheticInexactFrameCursor fc = new SyntheticInexactFrameCursor(frames);
                            cursor.of(fc, sqlExecutionContext);

                            // skipRows(0, 10): zero decodes in skipRows.
                            counter.set(0);
                            cursor.skipRows(counter, 10);
                            Assert.assertEquals(0, decoder.leadingCalls);
                            Assert.assertEquals(0, decoder.fullCalls);
                            final Record rec = cursor.getRecord();
                            for (int i = 0; i < 10; i++) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(1_000L + i, rec.getTimestamp(0));
                            }
                            Assert.assertEquals(1, decoder.leadingCalls);
                            Assert.assertEquals(10, decoder.lastMaxRows);
                            // calculateSize() when rowsProducedSinceSkip == maxRowsAfterSkip returns 0 immediately.
                            sizeCounter.clear();
                            cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), sizeCounter);
                            Assert.assertEquals(0, sizeCounter.get());
                            Assert.assertFalse(cursor.hasNext());

                            // Pass 2: toTop() + skipRows(0, 10) hits pool cache (0 extra decodes).
                            cursor.toTop();
                            counter.set(0);
                            cursor.skipRows(counter, 10);
                            for (int i = 0; i < 10; i++) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(1_000L + i, rec.getTimestamp(0));
                            }
                            Assert.assertFalse(cursor.hasNext());
                            Assert.assertEquals(1, decoder.leadingCalls);

                            // Mid-frame drain: read 2 rows, then skipRows(1, 0) -> drains 1 row and exhausts.
                            cursor.toTop();
                            counter.set(0);
                            cursor.skipRows(counter, 10);
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(1_000L, rec.getTimestamp(0));
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(1_001L, rec.getTimestamp(0));
                            counter.set(1);
                            cursor.skipRows(counter, 0);
                            Assert.assertEquals(0, counter.get());
                            Assert.assertFalse(cursor.hasNext());

                            // Mid-frame drain: read 2 rows, then skipRows(1, 3) -> skips row 2 and yields 3, 4, 5.
                            cursor.toTop();
                            counter.set(0);
                            cursor.skipRows(counter, 10);
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertTrue(cursor.hasNext());
                            counter.set(1);
                            cursor.skipRows(counter, 3);
                            Assert.assertEquals(0, counter.get());
                            for (int i = 3; i < 6; i++) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(1_000L + i, rec.getTimestamp(0));
                            }
                            Assert.assertFalse(cursor.hasNext());

                            // skipRows(5, 10): decodes leading 15 once (reusing landingMemory), yields [5..15).
                            cursor.toTop();
                            final int leadingBefore = decoder.leadingCalls;
                            counter.set(5);
                            cursor.skipRows(counter, 10);
                            Assert.assertEquals(0, counter.get());
                            Assert.assertEquals(leadingBefore + 1, decoder.leadingCalls);
                            Assert.assertEquals(15, decoder.lastMaxRows);
                            Assert.assertEquals(0, decoder.fullCalls);
                            for (int i = 5; i < 15; i++) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(1_000L + i, rec.getTimestamp(0));
                            }
                            Assert.assertFalse(cursor.hasNext());

                            // skipRows(0, 10) + calculateSize() uses leading decode (10).
                            cursor.toTop();
                            counter.set(0);
                            cursor.skipRows(counter, 10);
                            sizeCounter.clear();
                            cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), sizeCounter);
                            Assert.assertEquals(10, sizeCounter.get());
                            Assert.assertEquals(0, decoder.fullCalls);

                            // skipRows(0, 200) + calculateSize() falls back to full decode (remaining >= frameSize).
                            cursor.toTop();
                            counter.set(0);
                            cursor.skipRows(counter, 200);
                            sizeCounter.clear();
                            cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), sizeCounter);
                            Assert.assertEquals(50, sizeCounter.get());
                            Assert.assertEquals(1, decoder.fullCalls);

                            // skipRows(5, Long.MAX_VALUE): overflow-safe full decode, yields remaining 45 rows.
                            cursor.toTop();
                            counter.set(5);
                            cursor.skipRows(counter, Long.MAX_VALUE);
                            Assert.assertEquals(0, counter.get());
                            int count = 0;
                            while (cursor.hasNext()) {
                                Assert.assertEquals(1_005L + count, rec.getTimestamp(0));
                                count++;
                            }
                            Assert.assertEquals(45, count);

                            // skipRows(150, 10): skipTarget >= frameSize (150 >= 100) decodes full frame and exhausts.
                            cursor.toTop();
                            counter.set(150);
                            cursor.skipRows(counter, 10);
                            Assert.assertEquals(100, counter.get());
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }

                // Case 3b: calculateSize() on supportsSizeCalculation()=true cursor with exact + resolved inexact frames
                // and with hasInexactFrames()=false/true after skipRows(0, n) and after hasNext().
                {
                    try (TrackingInexactDecoder decoder = new TrackingInexactDecoder(new int[]{5, 50}, new long[]{0, 20_000})) {
                        final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                            @Override
                            public PartitionFrameDecoder newPartitionFrameDecoder() {
                                return decoder;
                            }
                        };
                        final SyntheticInexactFrame[] frames = {
                                new SyntheticInexactFrame(0, 0, 5, 5, -1, baseBuf, 5L * Long.BYTES, 0),
                                new SyntheticInexactFrame(inexactState, 0, frameRows, 0, 50, baseBuf, (long) frameRows * Long.BYTES, 1)
                        };
                        try (PageFrameRecordCursorImpl cursor = new PageFrameRecordCursorImpl(
                                cfg, metadata, new PageFrameRowCursorFactory(ORDER_ASC), true, null)) {
                            final SyntheticInexactFrameCursor fc = new SyntheticInexactFrameCursor(true, true, frames);
                            cursor.of(fc, sqlExecutionContext);

                            // skipRows(0, 12) + calculateSize(): walks exact frame 0 (5) + resolved inexact frame 1 (50 -> 7 counted).
                            counter.set(0);
                            cursor.skipRows(counter, 12);
                            sizeCounter.clear();
                            cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), sizeCounter);
                            Assert.assertEquals(12, sizeCounter.get());
                            Assert.assertEquals(0, decoder.leadingCalls);
                            Assert.assertEquals(0, decoder.fullCalls);

                            // Unbounded calculateSize() after reading 1 row (frameCount > 0 && hasInexactFrames() == true).
                            cursor.toTop();
                            Assert.assertTrue(cursor.hasNext());
                            sizeCounter.clear();
                            cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), sizeCounter);
                            Assert.assertEquals(54, sizeCounter.get());
                        }

                        // supportsSizeCalculation()=true, hasInexactFrames()=false: unbounded calculateSize() after 1 row
                        // falls through to frameCursor.calculateSize(counter).
                        final SyntheticInexactFrame[] exactOnly = {
                                new SyntheticInexactFrame(0, 0, 5, 5, -1, baseBuf, 5L * Long.BYTES, 0)
                        };
                        try (PageFrameRecordCursorImpl cursor = new PageFrameRecordCursorImpl(
                                cfg, metadata, new PageFrameRowCursorFactory(ORDER_ASC), true, null)) {
                            final SyntheticInexactFrameCursor fc = new SyntheticInexactFrameCursor(true, false, exactOnly);
                            cursor.of(fc, sqlExecutionContext);
                            Assert.assertTrue(cursor.hasNext());
                            sizeCounter.clear();
                            cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), sizeCounter);
                            Assert.assertEquals(4, sizeCounter.get());
                        }
                    }
                }

                // Case 3: Unresolved inexact frame 0 (3 survivors out of 100) followed by RESOLVED inexact
                // frame 1 (resolvedRowCount=50 out of 100) under skipRows(5, 10):
                // verifies landingMemory is reset before frame 1 and frame 1 is decoded with maxRows=12!
                {
                    try (TrackingInexactDecoder decoder = new TrackingInexactDecoder(new int[]{3, 50}, new long[]{1_000, 20_000})) {
                        final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                            @Override
                            public PartitionFrameDecoder newPartitionFrameDecoder() {
                                return decoder;
                            }
                        };
                        final SyntheticInexactFrame[] frames = {
                                new SyntheticInexactFrame(inexactState, 0, frameRows, 0, -1, baseBuf, (long) frameRows * Long.BYTES, 0),
                                new SyntheticInexactFrame(inexactState, 0, frameRows, 0, 50, baseBuf, (long) frameRows * Long.BYTES, 1)
                        };
                        try (PageFrameRecordCursorImpl cursor = new PageFrameRecordCursorImpl(
                                cfg, metadata, new PageFrameRowCursorFactory(ORDER_ASC), true, null)) {
                            final SyntheticInexactFrameCursor fc = new SyntheticInexactFrameCursor(frames);
                            cursor.of(fc, sqlExecutionContext);

                            counter.set(5);
                            cursor.skipRows(counter, 10);
                            Assert.assertEquals(0, counter.get());
                            // Frame 0 decoded with maxRows=15 (exhausted with 3 survivors);
                            // Frame 1 (resolved=50) decoded with maxRows = 2 + 10 = 12!
                            Assert.assertEquals(2, decoder.leadingCalls);
                            Assert.assertEquals(12, decoder.lastMaxRows);
                            Assert.assertEquals(0, decoder.fullCalls);
                            final Record rec = cursor.getRecord();
                            for (int i = 0; i < 10; i++) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(20_002L + i, rec.getTimestamp(0));
                            }
                            Assert.assertFalse(cursor.hasNext());

                            // Resolved frame 1 with unbounded maxRowsAfterSkip (Long.MAX_VALUE) -> full decode.
                            cursor.toTop();
                            counter.set(5);
                            cursor.skipRows(counter, Long.MAX_VALUE);
                            Assert.assertEquals(0, counter.get());
                            Assert.assertTrue(decoder.fullCalls >= 1);
                            int rem = 0;
                            while (cursor.hasNext()) {
                                Assert.assertEquals(20_002L + rem, rec.getTimestamp(0));
                                rem++;
                            }
                            Assert.assertEquals(48, rem);
                        }
                    }
                }

                // Case 4: Backward scan (ORDER_DESC) on unresolved AND warm resolved inexact frame -> canClamp is false.
                {
                    try (TrackingInexactDecoder decoder = new TrackingInexactDecoder(new int[]{20, 30}, new long[]{5_000, 9_000})) {
                        final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                            @Override
                            public PartitionFrameDecoder newPartitionFrameDecoder() {
                                return decoder;
                            }
                        };
                        final SyntheticInexactFrame[] frames = {
                                new SyntheticInexactFrame(inexactState, 0, frameRows, 0, -1, baseBuf, (long) frameRows * Long.BYTES, 0),
                                new SyntheticInexactFrame(inexactState, 0, frameRows, 0, 30, baseBuf, (long) frameRows * Long.BYTES, 1)
                        };
                        try (PageFrameRecordCursorImpl cursor = new PageFrameRecordCursorImpl(
                                cfg, metadata, new PageFrameRowCursorFactory(ORDER_DESC), true, null)) {
                            final SyntheticInexactFrameCursor fc = new SyntheticInexactFrameCursor(frames);
                            cursor.of(fc, sqlExecutionContext);

                            counter.set(2);
                            cursor.skipRows(counter, 5);
                            Assert.assertEquals(0, counter.get());
                            Assert.assertEquals(0, decoder.leadingCalls);
                            Assert.assertEquals(1, decoder.fullCalls);
                            final Record rec = cursor.getRecord();
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(5_017L, rec.getTimestamp(0));

                            // Skip past frame 0 (20 rows) into warm resolved frame 1 (30 rows) under ORDER_DESC:
                            // hits canClamp == false on warm resolved landing frame!
                            cursor.toTop();
                            counter.set(22);
                            cursor.skipRows(counter, 5);
                            Assert.assertEquals(0, counter.get());
                            Assert.assertEquals(0, decoder.leadingCalls);
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(9_027L, rec.getTimestamp(0));
                        }
                    }
                }
            } finally {
                Unsafe.free(baseBuf, (long) frameRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(inexactState, inexactFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testPageFrameWrappersForwardResolvedRowCount() throws Exception {
        final GenericRecordMetadata baseMeta = new GenericRecordMetadata();
        baseMeta.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
        baseMeta.add(new TableColumnMetadata("v", ColumnType.LONG));
        baseMeta.setTimestampIndex(0);

        final GenericRecordMetadata selectedMeta = new GenericRecordMetadata();
        selectedMeta.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
        selectedMeta.setTimestampIndex(0);

        final GenericRecordMetadata paddedMeta = new GenericRecordMetadata();
        paddedMeta.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
        paddedMeta.add(new TableColumnMetadata("v", ColumnType.LONG));
        paddedMeta.add(new TableColumnMetadata("pad", ColumnType.LONG));
        paddedMeta.setTimestampIndex(0);

        final SyntheticInexactFrame resolvedFrame = new SyntheticInexactFrame(0, 0, 100, 0, 42, 0, 0, 0);
        final SyntheticInexactFrame unresolvedFrame = new SyntheticInexactFrame(0, 0, 50, 0, -1, 0, 0, 1);

        final RecordCursorFactory baseFactory = new AbstractRecordCursorFactory(baseMeta) {
            @Override
            public PageFrameCursor getPageFrameCursor(SqlExecutionContext executionContext, int order) {
                SyntheticInexactFrameCursor cursor = new SyntheticInexactFrameCursor(resolvedFrame, unresolvedFrame);
                cursor.getColumnMapping().addColumn(1, 1, 0);
                return cursor;
            }

            @Override
            public boolean recordCursorSupportsRandomAccess() {
                return false;
            }

            @Override
            public boolean supportsPageFrameCursor() {
                return true;
            }
        };

        final IntList crossIndex = new IntList();
        crossIndex.add(0);
        try (SelectedRecordCursorFactory selected = new SelectedRecordCursorFactory(selectedMeta, crossIndex, baseFactory);
             PageFrameCursor cursor = selected.getPageFrameCursor(sqlExecutionContext, ORDER_ASC)) {
            PageFrame first = cursor.next();
            Assert.assertNotNull(first);
            Assert.assertEquals(42L, first.getResolvedRowCount());
            PageFrame second = cursor.next();
            Assert.assertNotNull(second);
            Assert.assertEquals(-1L, second.getResolvedRowCount());
            Assert.assertNull(cursor.next());
        }

        try (ExtraNullColumnCursorFactory padded = new ExtraNullColumnCursorFactory(paddedMeta, 2, baseFactory);
             PageFrameCursor cursor = padded.getPageFrameCursor(sqlExecutionContext, ORDER_ASC)) {
            PageFrame first = cursor.next();
            Assert.assertNotNull(first);
            Assert.assertEquals(42L, first.getResolvedRowCount());
            PageFrame second = cursor.next();
            Assert.assertNotNull(second);
            Assert.assertEquals(-1L, second.getResolvedRowCount());
            Assert.assertNull(cursor.next());
        }
    }

    @Test
    public void testSizeSkipsHasInexactFramesWhenUnknownOrNonEntity() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
            final int[] hasInexactCalls = {0};
            final SyntheticInexactFrameCursor unknownSizeCursor = new SyntheticInexactFrameCursor(false, true) {
                @Override
                public boolean hasInexactFrames() {
                    hasInexactCalls[0]++;
                    return true;
                }

                @Override
                public long size() {
                    return -1;
                }
            };
            try (PageFrameRecordCursorImpl cursor = new PageFrameRecordCursorImpl(
                    configuration, metadata, new PageFrameRowCursorFactory(ORDER_ASC), true, null)) {
                cursor.of(unknownSizeCursor, sqlExecutionContext);
                Assert.assertFalse(cursor.isSizeCheap());
                Assert.assertEquals(-1, cursor.size());
                Assert.assertEquals("size() < 0 must short-circuit before hasInexactFrames()", 0, hasInexactCalls[0]);
            }

            final SyntheticInexactFrameCursor positiveSizeCursor = new SyntheticInexactFrameCursor(false, true) {
                @Override
                public boolean hasInexactFrames() {
                    hasInexactCalls[0]++;
                    return true;
                }

                @Override
                public long size() {
                    return 42;
                }
            };
            try (PageFrameRecordCursorImpl nonEntityCursor = new PageFrameRecordCursorImpl(
                    configuration, metadata, new PageFrameRowCursorFactory(ORDER_ASC), false, null)) {
                nonEntityCursor.of(positiveSizeCursor, sqlExecutionContext);
                Assert.assertEquals(-1, nonEntityCursor.size());
                Assert.assertEquals("non-entity cursor must short-circuit before hasInexactFrames()", 0, hasInexactCalls[0]);
            }
            try (PageFrameRecordCursorImpl entityCursor = new PageFrameRecordCursorImpl(
                    configuration, metadata, new PageFrameRowCursorFactory(ORDER_ASC), true, null)) {
                entityCursor.of(positiveSizeCursor, sqlExecutionContext);
                Assert.assertEquals(-1, entityCursor.size());
                Assert.assertEquals("entity cursor with size >= 0 still checks hasInexactFrames()", 1, hasInexactCalls[0]);
            }
        });
    }

    @Test
    public void testSizeEstimateUsesMetadataWithoutCallingSizeOrInexactCheck() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
            final int[] sizeCalls = {0};
            final int[] hasInexactCalls = {0};
            final SyntheticInexactFrameCursor deltaCursor = new SyntheticInexactFrameCursor(false, true) {
                @Override
                public boolean hasInexactFrames() {
                    hasInexactCalls[0]++;
                    return true;
                }

                @Override
                public long size() {
                    sizeCalls[0]++;
                    return -1;
                }

                @Override
                public long sizeEstimate() {
                    return 1234;
                }

                @Override
                public long sizeUpperBound() {
                    return 1350;
                }
            };
            try (PageFrameRecordCursorImpl entityCursor = new PageFrameRecordCursorImpl(
                    configuration, metadata, new PageFrameRowCursorFactory(ORDER_ASC), true, null)) {
                entityCursor.of(deltaCursor, sqlExecutionContext);
                Assert.assertFalse(entityCursor.isSizeCheap());
                Assert.assertEquals(1234, entityCursor.sizeEstimate());
                Assert.assertEquals(1350, entityCursor.sizeUpperBound());
                Assert.assertEquals("sizeEstimate() must not call size()", 0, sizeCalls[0]);
                Assert.assertEquals("sizeEstimate() must not call hasInexactFrames()", 0, hasInexactCalls[0]);
            }
            try (PageFrameRecordCursorImpl nonEntityCursor = new PageFrameRecordCursorImpl(
                    configuration, metadata, new PageFrameRowCursorFactory(ORDER_ASC), false, null)) {
                nonEntityCursor.of(deltaCursor, sqlExecutionContext);
                Assert.assertEquals(-1, nonEntityCursor.sizeEstimate());
                Assert.assertEquals(-1, nonEntityCursor.sizeUpperBound());
                Assert.assertEquals(0, sizeCalls[0]);
                Assert.assertEquals(0, hasInexactCalls[0]);
            }
        });
    }

    @Test
    public void testInexactKeysOnlyCountRowsAndBackwardZeroReadSkip() throws Exception {
        assertMemoryLeak(() -> {
            final int frameRows = 100;
            final long inexactState = allocInexactFrameState(frameRows);
            final long baseBuf = Unsafe.malloc((long) frameRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try {
                for (int i = 0; i < frameRows; i++) {
                    Unsafe.getUnsafe().putLong(baseBuf + (long) i * Long.BYTES, 1_000L + i);
                }
                final GenericRecordMetadata metadata = new GenericRecordMetadata();
                metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
                metadata.setTimestampIndex(0);
                final RecordCursor.Counter counter = new RecordCursor.Counter();
                final RecordCursor.Counter sizeCounter = new RecordCursor.Counter();

                // Case 1: calculateSize() on unresolved inexact frame uses keys-only countRows (0 full-projection decodes).
                {
                    try (TrackingInexactDecoder decoder = new TrackingInexactDecoder(new int[]{30, 90}, new long[]{1_000, 20_000})) {
                        final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                            @Override
                            public PartitionFrameDecoder newPartitionFrameDecoder() {
                                return decoder;
                            }
                        };
                        final SyntheticInexactFrame[] frames = {
                                new SyntheticInexactFrame(inexactState, 0, frameRows, 0, -1, baseBuf, (long) frameRows * Long.BYTES, 0),
                                new SyntheticInexactFrame(inexactState, 0, frameRows, 0, -1, baseBuf, (long) frameRows * Long.BYTES, 1)
                        };
                        try (PageFrameRecordCursorImpl cursor = new PageFrameRecordCursorImpl(
                                cfg, metadata, new PageFrameRowCursorFactory(ORDER_ASC), true, null)) {
                            cursor.of(new SyntheticInexactFrameCursor(frames), sqlExecutionContext);

                            // Bounded calculateSize() after skipRows(0, 10): keys-only bounded countRows(0, 10).
                            counter.set(0);
                            cursor.skipRows(counter, 10);
                            sizeCounter.clear();
                            cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), sizeCounter);
                            Assert.assertEquals(10, sizeCounter.get());
                            Assert.assertEquals(1, decoder.emptyProjectionLeadingCalls);
                            Assert.assertEquals(0, decoder.fullProjectionLeadingCalls);
                            Assert.assertEquals(0, decoder.fullProjectionFullCalls);

                            // Unbounded calculateSize(): keys-only unbounded countRows on both frames.
                            cursor.toTop();
                            sizeCounter.clear();
                            cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), sizeCounter);
                            Assert.assertEquals(120, sizeCounter.get());
                            Assert.assertEquals(2, decoder.emptyProjectionFullCalls);
                            Assert.assertEquals(0, decoder.fullProjectionLeadingCalls);
                            Assert.assertEquals(0, decoder.fullProjectionFullCalls);

                            // Forward skipRows(105, 5): frame 0 has skipTarget (105) >= frameSize (100) ->
                            // keys-only countRows(0) (30 survivors, skipTarget=75), then frame 1 decodes leading 80.
                            cursor.toTop();
                            decoder.resetCounts();
                            counter.set(105);
                            cursor.skipRows(counter, 5);
                            Assert.assertEquals(0, counter.get());
                            Assert.assertEquals(1, decoder.emptyProjectionFullCalls);
                            Assert.assertEquals(0, decoder.fullProjectionFullCalls);
                            Assert.assertEquals(1, decoder.fullProjectionLeadingCalls);
                            Assert.assertEquals(80, decoder.lastMaxRows);
                            final Record rec = cursor.getRecord();
                            for (int i = 0; i < 5; i++) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(20_075L + i, rec.getTimestamp(0));
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }

                // Case 2: Backward scan (ORDER_DESC) keys-only skipRows(skipTarget >= frameSize) and
                // zero-read skipRows(k, 0) / skipRows(k, -5) across unresolved, resolved, exact, mid-frame, and 0-skip.
                {
                    try (TrackingInexactDecoder decoder = new TrackingInexactDecoder(new int[]{30, 90}, new long[]{1_000, 20_000})) {
                        final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                            @Override
                            public PartitionFrameDecoder newPartitionFrameDecoder() {
                                return decoder;
                            }
                        };
                        final SyntheticInexactFrame[] frames = {
                                new SyntheticInexactFrame(inexactState, 0, frameRows, 0, -1, baseBuf, (long) frameRows * Long.BYTES, 0),
                                new SyntheticInexactFrame(inexactState, 0, frameRows, 0, -1, baseBuf, (long) frameRows * Long.BYTES, 1)
                        };
                        try (PageFrameRecordCursorImpl cursor = new PageFrameRecordCursorImpl(
                                cfg, metadata, new PageFrameRowCursorFactory(ORDER_DESC), true, null)) {
                            cursor.of(new SyntheticInexactFrameCursor(frames), sqlExecutionContext);

                            // Backward skipRows(10, 0) on unresolved inexact frame:
                            // skipTarget (10) < frameSize (100) && maxRowsAfterSkip == 0 ->
                            // bounded keys-only countRows(0, 10), 0 full-projection decodes, exhausted!
                            counter.set(10);
                            cursor.skipRows(counter, 0);
                            Assert.assertEquals(0, counter.get());
                            Assert.assertEquals(1, decoder.emptyProjectionLeadingCalls);
                            Assert.assertEquals(10, decoder.lastMaxRows);
                            Assert.assertEquals(0, decoder.fullProjectionLeadingCalls);
                            Assert.assertEquals(0, decoder.fullProjectionFullCalls);
                            Assert.assertFalse(cursor.hasNext());
                            sizeCounter.clear();
                            cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), sizeCounter);
                            Assert.assertEquals(0, sizeCounter.get());
                            // Repeat skipRows after exhaustion is a no-op.
                            counter.set(5);
                            cursor.skipRows(counter, 0);
                            Assert.assertEquals(5, counter.get());

                            // Backward skipRows(40, -5): frame 0 has 30 < 40 survivors (40 < frameSize=100),
                            // keys-only countRows(0, 40) returns 30, then frame 1 countRows(1, 10) returns 10 -> exhausted!
                            cursor.toTop();
                            decoder.resetCounts();
                            counter.set(40);
                            cursor.skipRows(counter, -5);
                            Assert.assertEquals(0, counter.get());
                            Assert.assertEquals(2, decoder.emptyProjectionLeadingCalls);
                            Assert.assertEquals(10, decoder.lastMaxRows);
                            Assert.assertEquals(0, decoder.fullProjectionLeadingCalls);
                            Assert.assertEquals(0, decoder.fullProjectionFullCalls);
                            Assert.assertFalse(cursor.hasNext());

                            // Backward skipRows(105, 5): frame 0 has skipTarget=105 >= 100 -> keys-only countRows(0),
                            // then frame 1 (landing, ORDER_DESC) uses full-projection navigateTo(1) and reads descending!
                            cursor.toTop();
                            decoder.resetCounts();
                            counter.set(105);
                            cursor.skipRows(counter, 5);
                            Assert.assertEquals(0, counter.get());
                            Assert.assertEquals(1, decoder.emptyProjectionFullCalls);
                            Assert.assertEquals(0, decoder.emptyProjectionLeadingCalls);
                            Assert.assertEquals(1, decoder.fullProjectionFullCalls);
                            Assert.assertEquals(0, decoder.fullProjectionLeadingCalls);
                            final Record rec = cursor.getRecord();
                            // 90 survivors [20_000..20_089], descending skips 75 rows -> starts at 20_089 - 75 = 20_014!
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(20_014L, rec.getTimestamp(0));

                            // Backward skipRows(0, 0) exhausts immediately with 0 decodes.
                            cursor.toTop();
                            decoder.resetCounts();
                            counter.set(0);
                            cursor.skipRows(counter, 0);
                            Assert.assertEquals(0, decoder.emptyProjectionFullCalls);
                            Assert.assertEquals(0, decoder.emptyProjectionLeadingCalls);
                            Assert.assertEquals(0, decoder.fullProjectionFullCalls);
                            Assert.assertFalse(cursor.hasNext());

                            // Backward mid-frame drain with maxRowsAfterSkip == 0:
                            // read 2 descending rows from frame 0, then skipRows(1, 0) -> drains 1 and exhausts.
                            cursor.toTop();
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(1_029L, rec.getTimestamp(0));
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(1_028L, rec.getTimestamp(0));
                            counter.set(1);
                            cursor.skipRows(counter, 0);
                            Assert.assertEquals(0, counter.get());
                            Assert.assertFalse(cursor.hasNext());

                            // toTop() restores full descending iteration (30 + 90 = 120 rows).
                            cursor.toTop();
                            int total = 0;
                            while (cursor.hasNext()) {
                                total++;
                            }
                            Assert.assertEquals(120, total);
                        }
                    }
                }

                // Case 3: Backward scan (ORDER_DESC) with exact + resolved inexact frames under skipRows(k, 0):
                // exits immediately with 0 decodes on exact/resolved landing frame!
                {
                    try (TrackingInexactDecoder decoder = new TrackingInexactDecoder(new int[]{5, 50}, new long[]{0, 20_000})) {
                        final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                            @Override
                            public PartitionFrameDecoder newPartitionFrameDecoder() {
                                return decoder;
                            }
                        };
                        final SyntheticInexactFrame[] frames = {
                                new SyntheticInexactFrame(0, 0, 5, 5, -1, baseBuf, 5L * Long.BYTES, 0),
                                new SyntheticInexactFrame(inexactState, 0, frameRows, 0, 50, baseBuf, (long) frameRows * Long.BYTES, 1)
                        };
                        try (PageFrameRecordCursorImpl cursor = new PageFrameRecordCursorImpl(
                                cfg, metadata, new PageFrameRowCursorFactory(ORDER_DESC), true, null)) {
                            cursor.of(new SyntheticInexactFrameCursor(frames), sqlExecutionContext);

                            // Lands inside exact frame 0 (skip=3 < 5) with maxRows=0 -> 0 decodes, exhausted.
                            counter.set(3);
                            cursor.skipRows(counter, 0);
                            Assert.assertEquals(0, counter.get());
                            Assert.assertEquals(0, decoder.fullCalls);
                            Assert.assertEquals(0, decoder.leadingCalls);
                            Assert.assertFalse(cursor.hasNext());

                            // Skips exact frame 0 (5) and lands inside resolved frame 1 (50) with maxRows=0 -> 0 decodes, exhausted.
                            cursor.toTop();
                            counter.set(10);
                            cursor.skipRows(counter, 0);
                            Assert.assertEquals(0, counter.get());
                            Assert.assertEquals(0, decoder.fullCalls);
                            Assert.assertEquals(0, decoder.leadingCalls);
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }

                // Case 4: Non-entity cursors (filter != null OR !rowCursorFactory.isEntity()) under ORDER_DESC
                // with skipRows(k, 0): postSkipMaxRows stays UNBOUNDED_ROW_COUNT so remaining rows remain readable.
                {
                    try (TrackingInexactDecoder decoder = new TrackingInexactDecoder(new int[]{10}, new long[]{5_000})) {
                        final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                            @Override
                            public PartitionFrameDecoder newPartitionFrameDecoder() {
                                return decoder;
                            }
                        };
                        final SyntheticInexactFrame[] frames = {
                                new SyntheticInexactFrame(inexactState, 0, frameRows, 0, -1, baseBuf, (long) frameRows * Long.BYTES, 0)
                        };
                        // 4a: filter != null
                        try (PageFrameRecordCursorImpl cursor = new PageFrameRecordCursorImpl(
                                cfg, metadata, new PageFrameRowCursorFactory(ORDER_DESC), false, BooleanConstant.TRUE)) {
                            cursor.of(new SyntheticInexactFrameCursor(frames), sqlExecutionContext);
                            counter.set(3);
                            cursor.skipRows(counter, 0);
                            Assert.assertEquals(0, counter.get());
                            int remaining = 0;
                            while (cursor.hasNext()) {
                                remaining++;
                            }
                            Assert.assertEquals(7, remaining);
                        }
                        // 4b: filter == null && !rowCursorFactory.isEntity()
                        try (TrackingInexactDecoder decoder4b = new TrackingInexactDecoder(new int[]{10}, new long[]{5_000})) {
                            final CairoConfiguration cfg4b = new DefaultTestCairoConfiguration(root) {
                                @Override
                                public PartitionFrameDecoder newPartitionFrameDecoder() {
                                    return decoder4b;
                                }
                            };
                            final RowCursorFactory nonEntityFactory = new PageFrameRowCursorFactory(ORDER_DESC) {
                                @Override
                                public boolean isEntity() {
                                    return false;
                                }
                            };
                            try (PageFrameRecordCursorImpl cursor = new PageFrameRecordCursorImpl(
                                    cfg4b, metadata, nonEntityFactory, false, null)) {
                                cursor.of(new SyntheticInexactFrameCursor(frames), sqlExecutionContext);
                                counter.set(3);
                                cursor.skipRows(counter, 0);
                                Assert.assertEquals(0, counter.get());
                                int remaining = 0;
                                while (cursor.hasNext()) {
                                    remaining++;
                                }
                                Assert.assertEquals(7, remaining);
                            }
                        }
                    }
                }
            } finally {
                Unsafe.free(baseBuf, (long) frameRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(inexactState, inexactFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testCalculateSizeDoesNotGrowAddressCacheAcrossWideFrames() throws Exception {
        assertMemoryLeak(() -> {
            final int frameRows = 100;
            final int colCount = 64;
            final int totalFrames = 2_000;
            final long inexactState = allocInexactFrameState(frameRows);
            final long baseBuf = Unsafe.malloc((long) frameRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try {
                for (int i = 0; i < frameRows; i++) {
                    Unsafe.getUnsafe().putLong(baseBuf + (long) i * Long.BYTES, 1_000L + i);
                }
                final GenericRecordMetadata metadata = new GenericRecordMetadata();
                metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
                metadata.setTimestampIndex(0);
                for (int c = 1; c < colCount; c++) {
                    metadata.add(new TableColumnMetadata("c" + c, ColumnType.LONG));
                }
                final RecordCursor.Counter sizeCounter = new RecordCursor.Counter();

                // 1. All-exact pushdown scan over 2,000 x 64-column frames: 0 NATIVE_DEFAULT bytes allocated.
                {
                    final SyntheticInexactFrame[] exactFrames = new SyntheticInexactFrame[totalFrames];
                    for (int i = 0; i < totalFrames; i++) {
                        exactFrames[i] = new SyntheticInexactFrame(0, 0, frameRows, frameRows, -1, baseBuf, (long) frameRows * Long.BYTES, -1);
                    }
                    final PageFrameCursor pushdownCursor = new SyntheticInexactFrameCursor(true, false, colCount, exactFrames) {
                        @Override
                        public boolean hasActivePushdownFilter() {
                            return true;
                        }
                    };
                    try (PageFrameRecordCursorImpl cursor = new PageFrameRecordCursorImpl(
                            configuration, metadata, new PageFrameRowCursorFactory(ORDER_ASC), true, null)) {
                        cursor.of(pushdownCursor, sqlExecutionContext);
                        final long memBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                        sizeCounter.clear();
                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), sizeCounter);
                        final long memDelta = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - memBefore;
                        Assert.assertEquals((long) totalFrames * frameRows, sizeCounter.get());
                        Assert.assertEquals("exact pushdown calculateSize must not allocate address cache", 0L, memDelta);
                    }
                }

                // 2. Mixed exact + resolved + unresolved inexact frames after partial hasNext() (paginated count=true),
                //    verifying O(C) scratch memory, recordAt() on pre-count rows, and clean toTop() re-scan.
                {
                    try (TrackingInexactDecoder decoder = new TrackingInexactDecoder(new int[]{30, 70}, new long[]{1_000, 20_000})) {
                        final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                            @Override
                            public PartitionFrameDecoder newPartitionFrameDecoder() {
                                return decoder;
                            }
                        };
                        final SyntheticInexactFrame[] mixedFrames = new SyntheticInexactFrame[totalFrames];
                        long expectedTotal = 0;
                        // Frame 0: unresolved inexact (window 0 -> 30 survivors)
                        mixedFrames[0] = new SyntheticInexactFrame(inexactState, 0, frameRows, 0, -1, baseBuf, (long) frameRows * Long.BYTES, 0);
                        expectedTotal += 30;
                        for (int i = 1; i < totalFrames; i++) {
                            if (i % 3 == 0) {
                                // Unresolved inexact (window 1 -> 70 survivors)
                                mixedFrames[i] = new SyntheticInexactFrame(inexactState, 0, frameRows, 0, -1, baseBuf, (long) frameRows * Long.BYTES, 1);
                                expectedTotal += 70;
                            } else if (i % 3 == 1) {
                                // Already-resolved inexact (55 survivors)
                                mixedFrames[i] = new SyntheticInexactFrame(inexactState, 0, frameRows, 0, 55, baseBuf, (long) frameRows * Long.BYTES, 1);
                                expectedTotal += 55;
                            } else {
                                // Exact frame (100 rows)
                                mixedFrames[i] = new SyntheticInexactFrame(0, 0, frameRows, frameRows, -1, baseBuf, (long) frameRows * Long.BYTES, -1);
                                expectedTotal += frameRows;
                            }
                        }

                        try (PageFrameRecordCursorImpl cursor = new PageFrameRecordCursorImpl(
                                cfg, metadata, new PageFrameRowCursorFactory(ORDER_ASC), true, null)) {
                            cursor.of(new SyntheticInexactFrameCursor(true, true, colCount, mixedFrames), sqlExecutionContext);

                            // Consume 5 rows from frame 0, mimicking paginated SELECT * with count=true.
                            final Record rec = cursor.getRecord();
                            long savedRowId = -1;
                            for (int i = 0; i < 5; i++) {
                                Assert.assertTrue(cursor.hasNext());
                                if (i == 2) {
                                    savedRowId = rec.getRowId();
                                    Assert.assertEquals(1_002L, rec.getTimestamp(0));
                                }
                            }

                            final long memBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                            sizeCounter.clear();
                            cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), sizeCounter);
                            final long memDelta = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - memBefore;
                            Assert.assertEquals(expectedTotal - 5, sizeCounter.get());
                            // Single-slot scratch cache for 64 columns is ~2.5 KiB, never O(F * C) (~5+ MiB).
                            Assert.assertTrue("expected O(C) scratch memory, got " + memDelta, memDelta <= 16_384L);

                            // Rows yielded before calculateSize() remain addressable via recordAt().
                            final Record recB = cursor.getRecordB();
                            cursor.recordAt(recB, savedRowId);
                            Assert.assertEquals(1_002L, recB.getTimestamp(0));

                            // Rewind with toTop(): frame 0 is already decoded in byFrameIndex, so bounded
                            // calculateSize() reuses it without an extra keys-only decode on frame 0.
                            cursor.toTop();
                            decoder.resetCounts();
                            final RecordCursor.Counter zeroSkip = new RecordCursor.Counter();
                            zeroSkip.set(0);
                            cursor.skipRows(zeroSkip, expectedTotal);
                            sizeCounter.clear();
                            cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), sizeCounter);
                            Assert.assertEquals(expectedTotal, sizeCounter.get());
                            final int expectedUnresolvedAfterFrame0 = (totalFrames - 1) / 3;
                            Assert.assertEquals(expectedUnresolvedAfterFrame0, decoder.emptyProjectionFullCalls);
                            Assert.assertEquals(0, decoder.fullProjectionFullCalls);
                        }
                    }
                }

                // 3. All-unresolved inexact frames (2,000 x 64 cols): scratch slot reused, O(C) memory.
                {
                    try (TrackingInexactDecoder decoder = new TrackingInexactDecoder(new int[]{30, 70}, new long[]{1_000, 20_000})) {
                        final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                            @Override
                            public PartitionFrameDecoder newPartitionFrameDecoder() {
                                return decoder;
                            }
                        };
                        final SyntheticInexactFrame[] unresolvedFrames = new SyntheticInexactFrame[totalFrames];
                        for (int i = 0; i < totalFrames; i++) {
                            unresolvedFrames[i] = new SyntheticInexactFrame(inexactState, 0, frameRows, 0, -1, baseBuf, (long) frameRows * Long.BYTES, i & 1);
                        }
                        try (PageFrameRecordCursorImpl cursor = new PageFrameRecordCursorImpl(
                                cfg, metadata, new PageFrameRowCursorFactory(ORDER_ASC), true, null)) {
                            cursor.of(new SyntheticInexactFrameCursor(false, true, colCount, unresolvedFrames), sqlExecutionContext);
                            final long memBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                            sizeCounter.clear();
                            cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), sizeCounter);
                            final long memDelta = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - memBefore;
                            Assert.assertEquals((long) (totalFrames / 2) * (30 + 70), sizeCounter.get());
                            Assert.assertEquals(totalFrames, decoder.emptyProjectionFullCalls);
                            Assert.assertTrue("expected O(C) scratch memory for all-unresolved scan, got " + memDelta, memDelta <= 16_384L);
                        }
                    }
                }
            } finally {
                Unsafe.free(baseBuf, (long) frameRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(inexactState, inexactFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testKeyOrderedCursorOnInexactCustomDecodeFrames() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('b', 1, '2024-01-01T00:00:00.000000Z'),
                    ('a', 2, '2024-01-01T00:00:01.000000Z'),
                    ('c', 3, '2024-01-01T00:00:02.000000Z')
                    """);
            try (TableWriter writer = getWriter("t")) {
                writer.getTxWriter().setPartitionDeltaActiveByTimestamp(writer.getPartitionTimestamp(0));
                writer.getTxWriter().setPartitionHasDelta(0, true);
                writer.bumpPartitionTableVersion();
            }

            // Six frames of declared span 8 (48 total) exceed MONOTONIC's 4-frame cache so gather runs in a single
            // window and 3 symbol keys exceed getDenseScanCost(8) = 2.67, driving dense gatherFrame() on all 6 frames
            // while custom decode yields 4 rows per frame (24 total).
            final int declaredRows = 8;
            final long inexactState = allocInexactFrameState(declaredRows);
            final long baseBuf = Unsafe.malloc((long) declaredRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try (
                    TableReader reader = getReader("t");
                    SymbolLongInexactDecoder decoder = new SymbolLongInexactDecoder(
                            // Even frames (window 0) survivors: ('c', 10), ('a', 20), ('b', 30), ('a', 40)
                            // Odd frames (window 1) survivors: ('b', 50), ('c', 60), ('a', 70), ('c', 80)
                            // Symbol ids in table t: 'b'=0, 'a'=1, 'c'=2
                            new int[][]{{2, 1, 0, 1}, {0, 2, 1, 2}},
                            new long[][]{{10L, 20L, 30L, 40L}, {50L, 60L, 70L, 80L}}
                    )
            ) {
                final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public PartitionFrameDecoder newPartitionFrameDecoder() {
                        return decoder;
                    }
                };
                final GenericRecordMetadata meta = new GenericRecordMetadata();
                meta.add(new TableColumnMetadata("s", ColumnType.SYMBOL, IndexType.BITMAP, 16, true, null));
                meta.add(new TableColumnMetadata("v", ColumnType.LONG));

                final int[][] symRows = {{2, 1, 0, 1}, {0, 2, 1, 2}};
                final PageFrame[] frames = new PageFrame[6];
                for (int i = 0; i < frames.length; i++) {
                    final int w = i & 1;
                    frames[i] = new SyntheticIndexedInexactFrame(
                            inexactState,
                            (long) i * declaredRows,
                            (long) (i + 1) * declaredRows,
                            0,
                            -1,
                            baseBuf,
                            (long) declaredRows * Long.BYTES,
                            w,
                            symRows[w]
                    );
                }

                // Verify KeyOrdered row cursor factories return -1 for inexact frames (even with state == 0)
                // and for exact-count frames carrying custom decode state (state != 0).
                final SortedSymbolIndexRowCursorFactory rowCursorFactory = new SortedSymbolIndexRowCursorFactory(0, true, IndexReader.DIR_FORWARD);
                final SyntheticInexactFrame exactStateInexactFrame = new SyntheticInexactFrame(0, 0, declaredRows, 0, -1, baseBuf, (long) declaredRows * Long.BYTES, -1);
                final SyntheticInexactFrame stateExactFrame = new SyntheticInexactFrame(inexactState, 0, declaredRows, 0, declaredRows, baseBuf, (long) declaredRows * Long.BYTES, 0);
                Assert.assertEquals(-1, rowCursorFactory.getRowCount(exactStateInexactFrame, 0, 1, 0, declaredRows - 1, Long.MAX_VALUE));
                Assert.assertEquals(-1, rowCursorFactory.getIndexRowCount(exactStateInexactFrame, 0, 1, 0, declaredRows - 1, Long.MAX_VALUE));
                Assert.assertEquals(-1, rowCursorFactory.getRowCount(stateExactFrame, 0, 1, 0, declaredRows - 1, Long.MAX_VALUE));
                Assert.assertEquals(-1, rowCursorFactory.getIndexRowCount(stateExactFrame, 0, 1, 0, declaredRows - 1, Long.MAX_VALUE));

                final IntList colIndexes = new IntList();
                colIndexes.add(0);
                colIndexes.add(1);
                final IntList colShifts = new IntList();
                colShifts.add(2);
                colShifts.add(3);
                final FullPartitionFrameCursorFactory dummyPfc = new FullPartitionFrameCursorFactory(
                        reader.getTableToken(),
                        reader.getMetadataVersion(),
                        new io.questdb.cairo.sql.TableDescriptor(
                                new ObjList<>(new String[]{"s", "v", "ts"}),
                                2,
                                ColumnType.TIMESTAMP,
                                false
                        ),
                        ORDER_ASC,
                        null,
                        false
                );

                final SyntheticTableInexactFrameCursor tableFrameCursor = new SyntheticTableInexactFrameCursor(reader, frames);
                try (SortedSymbolIndexRecordCursorFactory factory = new SortedSymbolIndexRecordCursorFactory(
                        cfg, meta, dummyPfc, 0, true, IndexReader.DIR_FORWARD, colIndexes, colShifts
                ) {
                    @Override
                    protected TablePageFrameCursor initPageFrameCursor(SqlExecutionContext executionContext) {
                        tableFrameCursor.toTop();
                        return tableFrameCursor;
                    }
                }) {
                    PageFrameRecordCursorImpl.isWalkCounterEnabled = true;
                    PageFrameRecordCursorImpl.testDenseScanFrames.set(0);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        // calculateSize() on unfiltered full-table key-ordered scan with inexact frames must count exact survivors (24), not declared span (48).
                        final RecordCursor.Counter counter = new RecordCursor.Counter();
                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                        Assert.assertEquals(24, counter.get());

                        // Full iteration must run dense gatherFrame() on all 6 inexact frames and read only the 4 decoded rows per frame.
                        cursor.toTop();
                        final StringSink actual = new StringSink();
                        final Record rec = cursor.getRecord();
                        while (cursor.hasNext()) {
                            actual.put(rec.getSymA(0)).put(':').put(rec.getLong(1)).put('\n');
                        }
                        Assert.assertEquals("inexact delta frames must use dense gatherFrame()", 6, PageFrameRecordCursorImpl.testDenseScanFrames.get());
                        TestUtils.assertEquals("""
                                a:20
                                a:40
                                a:70
                                a:20
                                a:40
                                a:70
                                a:20
                                a:40
                                a:70
                                b:30
                                b:50
                                b:30
                                b:50
                                b:30
                                b:50
                                c:10
                                c:60
                                c:80
                                c:10
                                c:60
                                c:80
                                c:10
                                c:60
                                c:80
                                """, actual);

                        // skipRows() must land cleanly without tripping isReadRowCountExact assertions.
                        cursor.toTop();
                        final RecordCursor.Counter skip = new RecordCursor.Counter();
                        skip.set(9);
                        cursor.skipRows(skip, RecordCursor.UNBOUNDED_ROW_COUNT);
                        Assert.assertEquals(0, skip.get());
                        actual.clear();
                        while (cursor.hasNext()) {
                            actual.put(rec.getSymA(0)).put(':').put(rec.getLong(1)).put('\n');
                        }
                        TestUtils.assertEquals("""
                                b:30
                                b:50
                                b:30
                                b:50
                                b:30
                                b:50
                                c:10
                                c:60
                                c:80
                                c:10
                                c:60
                                c:80
                                c:10
                                c:60
                                c:80
                                """, actual);
                    } finally {
                        PageFrameRecordCursorImpl.isWalkCounterEnabled = false;
                    }
                }
            } finally {
                Unsafe.free(baseBuf, (long) declaredRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(inexactState, inexactFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testPaginatedLimitCalculateSizeOverMultiFrameNativePartition() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t SELECT dateadd('m', x::int, '2024-01-01'::timestamp), x FROM long_sequence(20)");
            execute("ALTER TABLE t ADD COLUMN pad INT");
            execute("INSERT INTO t SELECT dateadd('m', (20 + x)::int, '2024-01-01'::timestamp), 20 + x, x::int FROM long_sequence(20)");

            final RecordCursor.Counter counter = new RecordCursor.Counter();
            for (String query : new String[]{
                    "SELECT * FROM t WHERE ts IN '2024-01-01' LIMIT 75",
                    "SELECT * FROM t WHERE ts IN '2024-01-01' ORDER BY ts DESC LIMIT 75"
            }) {
                try (RecordCursorFactory factory = select(query);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    for (int i = 0; i < 5; i++) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                    counter.clear();
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    Assert.assertEquals(query, 35L, counter.get());
                    Assert.assertFalse(cursor.hasNext());
                }
            }
        });
    }

    @Test
    public void testReverseLimitFetchFramesResolvedDescendingAndExactCountOnly() throws Exception {
        assertMemoryLeak(() -> {
            final int frameRows = 100;
            final long inexactState = allocInexactFrameState(frameRows);
            final long baseBuf = Unsafe.malloc((long) frameRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try {
                for (int i = 0; i < frameRows; i++) {
                    Unsafe.getUnsafe().putLong(baseBuf + (long) i * Long.BYTES, 5_000L + i);
                }
                final GenericRecordMetadata metadata = new GenericRecordMetadata();
                metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
                metadata.setTimestampIndex(0);
                final RecordCursor.Counter counter = new RecordCursor.Counter();

                // 1. Resolved inexact frames (resolved > -1): count-only, bounded ASC (trailing partial),
                //    bounded DESC (leading), and unbounded.
                final SyntheticInexactFrame[] resolvedFrames = new SyntheticInexactFrame[]{
                        new SyntheticInexactFrame(inexactState, 0, frameRows, 0, 30, baseBuf, (long) frameRows * Long.BYTES, 0),
                        new SyntheticInexactFrame(inexactState, 0, frameRows, 0, 70, baseBuf, (long) frameRows * Long.BYTES, 1)
                };

                // 1a. Count-only over resolved frames (tailSkip=32 skips frame 0 of 30, takes 5 from frame 1): 0 decodes.
                try (TrackingInexactDecoder decoder = new TrackingInexactDecoder(new int[]{30, 70}, new long[]{1_000, 20_000})) {
                    final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                        @Override
                        public PartitionFrameDecoder newPartitionFrameDecoder() {
                            return decoder;
                        }
                    };
                    try (CairoEngine customEngine = new CairoEngine(cfg);
                         SqlExecutionContextImpl customCtx = new SqlExecutionContextImpl(customEngine, 1);
                         LimitRecordCursorFactory limitFactory = new LimitRecordCursorFactory(
                                 syntheticReverseBaseFactory(cfg, metadata, RecordCursorFactory.SCAN_DIRECTION_FORWARD, resolvedFrames, true),
                                 new LimitBounds(LongConstant.newInstance(-37), LongConstant.newInstance(-32), 0),
                                 null
                         )) {
                        customCtx.with(AllowAllSecurityContext.INSTANCE);
                        try (RecordCursor cursor = limitFactory.getCursor(customCtx)) {
                            counter.clear();
                            cursor.calculateSize(customCtx.getCircuitBreaker(), counter);
                            Assert.assertEquals(5, counter.get());
                            Assert.assertEquals(0, decoder.fullCalls + decoder.leadingCalls + decoder.trailingCalls);
                        }
                    }
                }

                // 1b. Bounded ASC over resolved frame (tailSkip=32, take=5 -> needed=7 < resolved=70):
                //     uses decodeTrailingSubframe, produces trailing partial slice [20_063..20_067], supports recordAt.
                try (TrackingInexactDecoder decoder = new TrackingInexactDecoder(new int[]{30, 70}, new long[]{1_000, 20_000})) {
                    final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                        @Override
                        public PartitionFrameDecoder newPartitionFrameDecoder() {
                            return decoder;
                        }
                    };
                    try (CairoEngine customEngine = new CairoEngine(cfg);
                         SqlExecutionContextImpl customCtx = new SqlExecutionContextImpl(customEngine, 1);
                         LimitRecordCursorFactory limitFactory = new LimitRecordCursorFactory(
                                 syntheticReverseBaseFactory(cfg, metadata, RecordCursorFactory.SCAN_DIRECTION_FORWARD, resolvedFrames, true),
                                 new LimitBounds(LongConstant.newInstance(-37), LongConstant.newInstance(-32), 0),
                                 null
                         )) {
                        customCtx.with(AllowAllSecurityContext.INSTANCE);
                        try (RecordCursor cursor = limitFactory.getCursor(customCtx)) {
                            final Record rec = cursor.getRecord();
                            final long[] rowIds = new long[5];
                            for (int i = 0; i < 5; i++) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(20_063L + i, rec.getTimestamp(0));
                                rowIds[i] = rec.getRowId();
                            }
                            Assert.assertFalse(cursor.hasNext());
                            Assert.assertEquals(1, decoder.trailingCalls);

                            final Record recB = cursor.getRecordB();
                            for (int i = 0; i < 5; i++) {
                                cursor.recordAt(recB, rowIds[i]);
                                Assert.assertEquals(20_063L + i, recB.getTimestamp(0));
                            }
                        }
                    }
                }

                // 1c. Bounded DESC over resolved frame (baseDescending=true, tailSkip=32, take=5 -> needed=7 < 70):
                //     uses navigateToLeadingRows and emits descending rows [20_006..20_002].
                try (TrackingInexactDecoder decoder = new TrackingInexactDecoder(new int[]{30, 70}, new long[]{1_000, 20_000})) {
                    final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                        @Override
                        public PartitionFrameDecoder newPartitionFrameDecoder() {
                            return decoder;
                        }
                    };
                    try (CairoEngine customEngine = new CairoEngine(cfg);
                         SqlExecutionContextImpl customCtx = new SqlExecutionContextImpl(customEngine, 1);
                         LimitRecordCursorFactory limitFactory = new LimitRecordCursorFactory(
                                 syntheticReverseBaseFactory(cfg, metadata, RecordCursorFactory.SCAN_DIRECTION_BACKWARD, resolvedFrames, true),
                                 new LimitBounds(LongConstant.newInstance(-37), LongConstant.newInstance(-32), 0),
                                 null
                         )) {
                        customCtx.with(AllowAllSecurityContext.INSTANCE);
                        try (RecordCursor cursor = limitFactory.getCursor(customCtx)) {
                            final Record rec = cursor.getRecord();
                            for (int i = 0; i < 5; i++) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(20_006L - i, rec.getTimestamp(0));
                            }
                            Assert.assertFalse(cursor.hasNext());
                            Assert.assertEquals(1, decoder.leadingCalls);
                        }
                    }
                }

                // 1d. Unbounded over resolved frames (tailSkip=0, take=100 >= 30+70):
                //     hits the !bounded resolved branch and reads all 100 rows in ascending order.
                try (TrackingInexactDecoder decoder = new TrackingInexactDecoder(new int[]{30, 70}, new long[]{1_000, 20_000})) {
                    final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                        @Override
                        public PartitionFrameDecoder newPartitionFrameDecoder() {
                            return decoder;
                        }
                    };
                    try (CairoEngine customEngine = new CairoEngine(cfg);
                         SqlExecutionContextImpl customCtx = new SqlExecutionContextImpl(customEngine, 1);
                         LimitRecordCursorFactory limitFactory = new LimitRecordCursorFactory(
                                 syntheticReverseBaseFactory(cfg, metadata, RecordCursorFactory.SCAN_DIRECTION_FORWARD, resolvedFrames, true),
                                 new LimitBounds(LongConstant.newInstance(-100), null, 0),
                                 null
                         )) {
                        customCtx.with(AllowAllSecurityContext.INSTANCE);
                        try (RecordCursor cursor = limitFactory.getCursor(customCtx)) {
                            final Record rec = cursor.getRecord();
                            for (int i = 0; i < 70; i++) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(20_000L + i, rec.getTimestamp(0));
                            }
                            for (int i = 0; i < 30; i++) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(1_000L + i, rec.getTimestamp(0));
                            }
                            Assert.assertFalse(cursor.hasNext());
                            Assert.assertEquals(0, decoder.trailingCalls);
                            Assert.assertEquals(0, decoder.leadingCalls);
                        }
                    }
                }

                // 2. Unresolved inexact frame count-only in both DESC (countRows leading) and ASC (countRowsTrailing).
                final SyntheticInexactFrame[] unresolvedFrames = new SyntheticInexactFrame[]{
                        new SyntheticInexactFrame(inexactState, 0, frameRows, 0, -1, baseBuf, (long) frameRows * Long.BYTES, 0)
                };

                // 2a. baseDescending == true, bounded count-only -> countRows(frame, 7) (empty projection leading).
                try (TrackingInexactDecoder decoder = new TrackingInexactDecoder(new int[]{70}, new long[]{20_000})) {
                    final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                        @Override
                        public PartitionFrameDecoder newPartitionFrameDecoder() {
                            return decoder;
                        }
                    };
                    try (CairoEngine customEngine = new CairoEngine(cfg);
                         SqlExecutionContextImpl customCtx = new SqlExecutionContextImpl(customEngine, 1);
                         LimitRecordCursorFactory limitFactory = new LimitRecordCursorFactory(
                                 syntheticReverseBaseFactory(cfg, metadata, RecordCursorFactory.SCAN_DIRECTION_BACKWARD, unresolvedFrames, true),
                                 new LimitBounds(LongConstant.newInstance(-7), LongConstant.newInstance(-2), 0),
                                 null
                         )) {
                        customCtx.with(AllowAllSecurityContext.INSTANCE);
                        try (RecordCursor cursor = limitFactory.getCursor(customCtx)) {
                            counter.clear();
                            cursor.calculateSize(customCtx.getCircuitBreaker(), counter);
                            Assert.assertEquals(5, counter.get());
                            Assert.assertEquals(1, decoder.emptyProjectionLeadingCalls);
                            Assert.assertEquals(0, decoder.trailingCalls);
                        }
                    }
                }

                // 2b. baseDescending == false, bounded count-only -> countRowsTrailing(frame, 7).
                try (TrackingInexactDecoder decoder = new TrackingInexactDecoder(new int[]{70}, new long[]{20_000})) {
                    final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                        @Override
                        public PartitionFrameDecoder newPartitionFrameDecoder() {
                            return decoder;
                        }
                    };
                    try (CairoEngine customEngine = new CairoEngine(cfg);
                         SqlExecutionContextImpl customCtx = new SqlExecutionContextImpl(customEngine, 1);
                         LimitRecordCursorFactory limitFactory = new LimitRecordCursorFactory(
                                 syntheticReverseBaseFactory(cfg, metadata, RecordCursorFactory.SCAN_DIRECTION_FORWARD, unresolvedFrames, true),
                                 new LimitBounds(LongConstant.newInstance(-7), LongConstant.newInstance(-2), 0),
                                 null
                         )) {
                        customCtx.with(AllowAllSecurityContext.INSTANCE);
                        try (RecordCursor cursor = limitFactory.getCursor(customCtx)) {
                            counter.clear();
                            cursor.calculateSize(customCtx.getCircuitBreaker(), counter);
                            Assert.assertEquals(5, counter.get());
                            Assert.assertEquals(1, decoder.trailingCalls);
                            Assert.assertEquals(0, decoder.lastProjectionPairCount);
                        }
                    }
                }

                // 3. Exact non-skeleton frames under count-only reverse LIMIT: does not grow frameAddressCache,
                //    and rewind materializes the exact tail rows.
                {
                    final SyntheticInexactFrame[] exactFrames = new SyntheticInexactFrame[]{
                            new SyntheticInexactFrame(0, 0, frameRows, frameRows, -1, baseBuf, (long) frameRows * Long.BYTES, -1),
                            new SyntheticInexactFrame(0, 0, frameRows, frameRows, -1, baseBuf, (long) frameRows * Long.BYTES, -1)
                    };
                    try (CairoEngine customEngine = new CairoEngine(configuration);
                         SqlExecutionContextImpl customCtx = new SqlExecutionContextImpl(customEngine, 1);
                         LimitRecordCursorFactory limitFactory = new LimitRecordCursorFactory(
                                 syntheticReverseBaseFactory(configuration, metadata, RecordCursorFactory.SCAN_DIRECTION_FORWARD, exactFrames, false),
                                 new LimitBounds(LongConstant.newInstance(-107), LongConstant.newInstance(-102), 0),
                                 null
                         )) {
                        customCtx.with(AllowAllSecurityContext.INSTANCE);
                        try (RecordCursor cursor = limitFactory.getCursor(customCtx)) {
                            counter.clear();
                            cursor.calculateSize(customCtx.getCircuitBreaker(), counter);
                            Assert.assertEquals(5, counter.get());
                            Assert.assertFalse(cursor.hasNext());

                            cursor.toTop();
                            final Record rec = cursor.getRecord();
                            for (int i = 0; i < 5; i++) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(5_093L + i, rec.getTimestamp(0));
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }
            } finally {
                Unsafe.free(baseBuf, (long) frameRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(inexactState, inexactFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testSkipRowsAndReverseLimitDoNotGrowAddressCacheAcrossWideFrames() throws Exception {
        assertMemoryLeak(() -> {
            final int frameRows = 100;
            final int colCount = 64;
            final int totalFrames = 2_000;
            final long inexactState = allocInexactFrameState(frameRows);
            final long baseBuf = Unsafe.malloc((long) frameRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try {
                for (int i = 0; i < frameRows; i++) {
                    Unsafe.getUnsafe().putLong(baseBuf + (long) i * Long.BYTES, 1_000L + i);
                }
                final GenericRecordMetadata metadata = new GenericRecordMetadata();
                metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
                metadata.setTimestampIndex(0);
                for (int c = 1; c < colCount; c++) {
                    metadata.add(new TableColumnMetadata("c" + c, ColumnType.LONG));
                }
                final RecordCursor.Counter counter = new RecordCursor.Counter();

                // 1. Exact non-skeleton skipRows over 2,000 x 64-col frames (e.g. wide Parquet LIMIT offset, hi):
                //    only the landing frame enters frameAddressCache.
                {
                    final SyntheticInexactFrame[] exactFrames = new SyntheticInexactFrame[totalFrames];
                    for (int i = 0; i < totalFrames; i++) {
                        exactFrames[i] = new SyntheticInexactFrame(0, 0, frameRows, frameRows, -1, baseBuf, (long) frameRows * Long.BYTES, -1);
                    }
                    try (PageFrameRecordCursorImpl cursor = new PageFrameRecordCursorImpl(
                            configuration, metadata, new PageFrameRowCursorFactory(ORDER_ASC), true, null)) {
                        cursor.of(new SyntheticInexactFrameCursor(true, false, colCount, exactFrames), sqlExecutionContext);
                        final long memBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                        counter.set((long) (totalFrames - 1) * frameRows + 95);
                        cursor.skipRows(counter, 10);
                        final long memDelta = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - memBefore;
                        Assert.assertEquals(0, counter.get());
                        Assert.assertTrue("expected O(C) memory for exact skipRows, got " + memDelta, memDelta <= 16_384L);
                        int read = 0;
                        final Record rec = cursor.getRecord();
                        while (cursor.hasNext()) {
                            Assert.assertEquals(1_095L + read, rec.getTimestamp(0));
                            read++;
                        }
                        Assert.assertEquals(5, read);

                        // Count-only skipRows(N, 0) after toTop() also allocates 0 extra cache memory.
                        cursor.toTop();
                        final long memBeforeCount = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                        counter.set((long) totalFrames * frameRows - 10);
                        cursor.skipRows(counter, 0);
                        final long memDeltaCount = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - memBeforeCount;
                        Assert.assertEquals(0, counter.get());
                        Assert.assertEquals(0L, memDeltaCount);
                        Assert.assertFalse(cursor.hasNext());
                    }
                }

                // 2. Unresolved inexact skipRows (both landing and count-only maxRowsAfterSkip == 0) over 2,000 x 64-col frames.
                {
                    try (TrackingInexactDecoder decoder = new TrackingInexactDecoder(new int[]{30, 70}, new long[]{1_000, 20_000})) {
                        final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                            @Override
                            public PartitionFrameDecoder newPartitionFrameDecoder() {
                                return decoder;
                            }
                        };
                        final SyntheticInexactFrame[] unresolvedFrames = new SyntheticInexactFrame[totalFrames];
                        for (int i = 0; i < totalFrames; i++) {
                            unresolvedFrames[i] = new SyntheticInexactFrame(inexactState, 0, frameRows, 0, -1, baseBuf, (long) frameRows * Long.BYTES, i & 1);
                        }
                        final long totalSurvivors = (long) (totalFrames / 2) * (30 + 70);
                        try (PageFrameRecordCursorImpl cursor = new PageFrameRecordCursorImpl(
                                cfg, metadata, new PageFrameRowCursorFactory(ORDER_ASC), true, null)) {
                            cursor.of(new SyntheticInexactFrameCursor(false, true, colCount, unresolvedFrames), sqlExecutionContext);

                            // Count-only skipRows(totalSurvivors, 0) uses 1-slot scratch only.
                            final long memBeforeCount = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                            counter.set(totalSurvivors);
                            cursor.skipRows(counter, 0);
                            final long memDeltaCount = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - memBeforeCount;
                            Assert.assertEquals(0, counter.get());
                            Assert.assertTrue("expected O(C) memory for count-only inexact skipRows, got " + memDeltaCount, memDeltaCount <= 16_384L);
                            Assert.assertFalse(cursor.hasNext());

                            // Landing skipRows near the end: skips 1,999 frames via scratch, caches only landing frame.
                            cursor.toTop();
                            final long memBeforeLand = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                            counter.set(totalSurvivors - 5);
                            cursor.skipRows(counter, 10);
                            final long memDeltaLand = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - memBeforeLand;
                            Assert.assertEquals(0, counter.get());
                            Assert.assertTrue("expected O(C) memory for landing inexact skipRows, got " + memDeltaLand, memDeltaLand <= 16_384L);
                            final Record rec = cursor.getRecord();
                            for (int i = 0; i < 5; i++) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(20_065L + i, rec.getTimestamp(0));
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }

                // 3. ReverseLimitPageFrameRecordCursor (LIMIT -offset, -tail) over 2,000 unresolved 64-col frames:
                //    both calculateSize() and hasNext() stay O(C), and calculateSize() -> toTop() -> skipRows() -> hasNext() works.
                {
                    try (TrackingInexactDecoder decoder = new TrackingInexactDecoder(new int[]{30, 70}, new long[]{1_000, 20_000})) {
                        final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                            @Override
                            public PartitionFrameDecoder newPartitionFrameDecoder() {
                                return decoder;
                            }
                        };
                        final SyntheticInexactFrame[] reverseFrames = new SyntheticInexactFrame[totalFrames];
                        for (int i = 0; i < totalFrames; i++) {
                            reverseFrames[i] = new SyntheticInexactFrame(inexactState, 0, frameRows, 0, -1, baseBuf, (long) frameRows * Long.BYTES, i & 1);
                        }
                        final long totalSurvivors = (long) (totalFrames / 2) * (30 + 70);
                        // Skip almost all rows from the tail (1,999 frames skipped), take 5 rows from frame 1999 (window 1 -> 70 survivors).
                        final long tailSkip = totalSurvivors - 5;
                        final AbstractRecordCursorFactory baseFactory = new AbstractRecordCursorFactory(metadata) {
                            @Override
                            public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
                                final PageFrameRecordCursorImpl c = new PageFrameRecordCursorImpl(
                                        cfg, metadata, new PageFrameRowCursorFactory(ORDER_ASC), true, null);
                                c.of(new SyntheticInexactFrameCursor(false, true, colCount, reverseFrames), executionContext);
                                return c;
                            }

                            @Override
                            public PageFrameCursor getPageFrameCursor(SqlExecutionContext executionContext, int order) {
                                return new SyntheticInexactFrameCursor(false, true, colCount, reverseFrames);
                            }

                            @Override
                            public int getScanDirection() {
                                return SCAN_DIRECTION_FORWARD;
                            }

                            @Override
                            public boolean recordCursorSupportsRandomAccess() {
                                return true;
                            }

                            @Override
                            public boolean supportsPageFrameCursor() {
                                return true;
                            }

                            @Override
                            public boolean supportsReversePageFrameScan() {
                                return true;
                            }
                        };

                        try (CairoEngine customEngine = new CairoEngine(cfg);
                             SqlExecutionContextImpl customCtx = new SqlExecutionContextImpl(customEngine, 1);
                             LimitRecordCursorFactory limitFactory = new LimitRecordCursorFactory(
                                     baseFactory,
                                     new LimitBounds(LongConstant.newInstance(-(tailSkip + 5)), LongConstant.newInstance(-tailSkip), 0),
                                     null
                             )) {
                            customCtx.with(AllowAllSecurityContext.INSTANCE);
                            try (RecordCursor cursor = limitFactory.getCursor(customCtx)) {
                                // First: count-only via calculateSize()
                                final long memBeforeCount = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                                counter.clear();
                                cursor.calculateSize(customCtx.getCircuitBreaker(), counter);
                                final long memDeltaCount = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - memBeforeCount;
                                Assert.assertEquals(5, counter.get());
                                Assert.assertEquals(5, cursor.size());
                                Assert.assertFalse(cursor.hasNext());
                                Assert.assertTrue("expected O(C) memory for reverse limit calculateSize, got " + memDeltaCount, memDeltaCount <= 16_384L);

                                // Rewind after count-only, skip 2, then read remaining 3 rows.
                                cursor.toTop();
                                counter.set(2);
                                cursor.skipRows(counter, 10);
                                Assert.assertEquals(0, counter.get());
                                final long memBeforeRead = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                                final Record rec = cursor.getRecord();
                                for (int i = 0; i < 3; i++) {
                                    Assert.assertTrue(cursor.hasNext());
                                    Assert.assertEquals(20_002L + i, rec.getTimestamp(0));
                                }
                                Assert.assertFalse(cursor.hasNext());
                                final long memDeltaRead = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - memBeforeRead;
                                Assert.assertTrue("expected O(C) memory for reverse limit hasNext, got " + memDeltaRead, memDeltaRead <= 16_384L);
                            }
                        }
                    }
                }
            } finally {
                Unsafe.free(baseBuf, (long) frameRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(inexactState, inexactFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testSkipRowsRewindAfterSpeculativeUnresolvedFrameSkipped() throws Exception {
        assertMemoryLeak(() -> {
            final int frameRows = 16;
            final long inexactState = allocInexactFrameState(frameRows);
            final long baseBuf = Unsafe.malloc((long) frameRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try {
                for (int i = 0; i < frameRows; i++) {
                    Unsafe.getUnsafe().putLong(baseBuf + (long) i * Long.BYTES, 20_000L + i);
                }
                final GenericRecordMetadata metadata = new GenericRecordMetadata();
                metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
                metadata.setTimestampIndex(0);
                final RecordCursor.Counter counter = new RecordCursor.Counter();

                // 1. Whole-window resolution: F0 (declared=16, surviving=4) starts unresolved (-1) and
                //    resolves to 4 during Pass 1's speculative decode. On Pass 2, F0 is skipped via its
                //    resolved count without taking slot 0; F1 must not alias F0's 4-row buffer at slot 0.
                //    Pass 3 then reuses F1 cleanly from slot 0 with zero extra decodes.
                for (boolean exactLandingFrame : new boolean[]{false, true}) {
                    final long[] resolvedF0 = {-1L};
                    final int[] currentWindow = {-1};
                    try (TrackingInexactDecoder decoder = new TrackingInexactDecoder(new int[]{4, 16}, new long[]{1_000, 20_000}) {
                        @Override
                        public long decodeSubframe(RowGroupBuffers buffers, int rowLo, int rowHi) {
                            final long res = super.decodeSubframe(buffers, rowLo, rowHi);
                            if (currentWindow[0] == 0) {
                                resolvedF0[0] = 4;
                            }
                            return res;
                        }

                        @Override
                        public long decodeSubframe(RowGroupBuffers buffers, int rowLo, int rowHi, int maxRows) {
                            final long res = super.decodeSubframe(buffers, rowLo, rowHi, maxRows);
                            if (currentWindow[0] == 0) {
                                resolvedF0[0] = 4;
                            }
                            return res;
                        }

                        @Override
                        public void prepareWindow(
                                int windowIndex,
                                DirectIntList projectionPairs,
                                int primaryColumnCount,
                                long baseViewsAddress,
                                int baseViewCount,
                                long baseDedupSortVersion,
                                long memoryTrackerAddress
                        ) {
                            currentWindow[0] = windowIndex;
                            super.prepareWindow(
                                    windowIndex,
                                    projectionPairs,
                                    primaryColumnCount,
                                    baseViewsAddress,
                                    baseViewCount,
                                    baseDedupSortVersion,
                                    memoryTrackerAddress
                            );
                        }
                    }) {
                        final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                            @Override
                            public PartitionFrameDecoder newPartitionFrameDecoder() {
                                return decoder;
                            }
                        };
                        final PageFrame f0 = new SyntheticInexactFrame(inexactState, 0, frameRows, 0, -1, baseBuf, (long) frameRows * Long.BYTES, 0) {
                            @Override
                            public long getResolvedRowCount() {
                                return resolvedF0[0];
                            }
                        };
                        final PageFrame f1 = exactLandingFrame
                                ? new SyntheticInexactFrame(0, 0, frameRows, frameRows, -1, baseBuf, (long) frameRows * Long.BYTES, -1)
                                : new SyntheticInexactFrame(inexactState, 0, frameRows, 0, 16, baseBuf, (long) frameRows * Long.BYTES, 1);

                        try (PageFrameRecordCursorImpl cursor = new PageFrameRecordCursorImpl(
                                cfg, metadata, new PageFrameRowCursorFactory(ORDER_ASC), true, null)) {
                            cursor.of(new SyntheticInexactFrameCursor(f0, f1), sqlExecutionContext);

                            // Pass 1: F0 speculatively cached at slot 0 (resolves to 4 <= 14) and dropped;
                            // F1 lands directly at slot 0.
                            counter.set(14);
                            cursor.skipRows(counter, 2);
                            Assert.assertEquals(0, counter.get());
                            Assert.assertEquals(4L, resolvedF0[0]);
                            final Record rec = cursor.getRecord();
                            Assert.assertTrue(cursor.hasNext());
                            final long rowId0 = rec.getRowId();
                            Assert.assertEquals(20_010L, rec.getTimestamp(0));
                            Assert.assertTrue(cursor.hasNext());
                            final long rowId1 = rec.getRowId();
                            Assert.assertEquals(20_011L, rec.getTimestamp(0));
                            Assert.assertFalse(cursor.hasNext());

                            // Pass 2: F0 is skipped via its resolved count; F1 hits slot 0 with zero decodes
                            // and Pass 1 rowIds stay valid for recordAt().
                            decoder.resetCounts();
                            cursor.toTop();
                            counter.set(14);
                            cursor.skipRows(counter, 2);
                            Assert.assertEquals(0, counter.get());
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(20_010L, rec.getTimestamp(0));
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(20_011L, rec.getTimestamp(0));
                            Assert.assertFalse(cursor.hasNext());
                            Assert.assertEquals(0, decoder.fullCalls + decoder.leadingCalls);

                            final Record recB = cursor.getRecordB();
                            cursor.recordAt(recB, rowId0);
                            Assert.assertEquals(20_010L, recB.getTimestamp(0));
                            cursor.recordAt(recB, rowId1);
                            Assert.assertEquals(20_011L, recB.getTimestamp(0));

                            // Pass 3: repeat walk still reuses slot 0 with zero decodes.
                            decoder.resetCounts();
                            cursor.toTop();
                            counter.set(14);
                            cursor.skipRows(counter, 2);
                            Assert.assertEquals(0, counter.get());
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(20_010L, rec.getTimestamp(0));
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(20_011L, rec.getTimestamp(0));
                            Assert.assertFalse(cursor.hasNext());
                            Assert.assertEquals(0, decoder.fullCalls + decoder.leadingCalls);
                        }
                    }
                }

                // 2. Sub-window frame (always returns resolved == -1 across passes, e.g. interval cut):
                //    every rewind counts F0 via scratch without disturbing slot 0 (F1), and Pass 1
                //    rowIds remain valid for recordAt() across rewinds.
                try (TrackingInexactDecoder decoder = new TrackingInexactDecoder(new int[]{4, 16}, new long[]{1_000, 20_000})) {
                    final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                        @Override
                        public PartitionFrameDecoder newPartitionFrameDecoder() {
                            return decoder;
                        }
                    };
                    final PageFrame f0 = new SyntheticInexactFrame(inexactState, 0, frameRows, 0, -1, baseBuf, (long) frameRows * Long.BYTES, 0);
                    final PageFrame f1 = new SyntheticInexactFrame(inexactState, 0, frameRows, 0, 16, baseBuf, (long) frameRows * Long.BYTES, 1);
                    try (PageFrameRecordCursorImpl cursor = new PageFrameRecordCursorImpl(
                            cfg, metadata, new PageFrameRowCursorFactory(ORDER_ASC), true, null)) {
                        cursor.of(new SyntheticInexactFrameCursor(f0, f1), sqlExecutionContext);
                        final Record rec = cursor.getRecord();
                        final Record recB = cursor.getRecordB();
                        long pass1RowId0 = -1;
                        long pass1RowId1 = -1;
                        for (int pass = 0; pass < 3; pass++) {
                            if (pass > 0) {
                                decoder.resetCounts();
                                cursor.toTop();
                            }
                            counter.set(14);
                            cursor.skipRows(counter, 2);
                            Assert.assertEquals(0, counter.get());
                            Assert.assertTrue(cursor.hasNext());
                            if (pass == 0) {
                                pass1RowId0 = rec.getRowId();
                            }
                            Assert.assertEquals(20_010L, rec.getTimestamp(0));
                            Assert.assertTrue(cursor.hasNext());
                            if (pass == 0) {
                                pass1RowId1 = rec.getRowId();
                            }
                            Assert.assertEquals(20_011L, rec.getTimestamp(0));
                            Assert.assertFalse(cursor.hasNext());
                            if (pass > 0) {
                                // F0 counted via empty-projection scratch; F1 reused from slot 0 with 0 full-projection decodes.
                                Assert.assertEquals(0, decoder.fullProjectionFullCalls + decoder.fullProjectionLeadingCalls);
                                cursor.recordAt(recB, pass1RowId0);
                                Assert.assertEquals(20_010L, recB.getTimestamp(0));
                                cursor.recordAt(recB, pass1RowId1);
                                Assert.assertEquals(20_011L, recB.getTimestamp(0));
                            }
                        }
                    }
                }

                // 3. Fail-closed on mid-loop exception: throwing after F0 is added at slot 0 must force
                //    the next walk after toTop() to drop the cache rather than alias slot 0.
                {
                    final long[] resolvedF0 = {-1L};
                    final boolean[] shouldFail = {true};
                    final int[] currentWindow = {-1};
                    try (TrackingInexactDecoder decoder = new TrackingInexactDecoder(new int[]{4, 16}, new long[]{1_000, 20_000}) {
                        @Override
                        public long decodeSubframe(RowGroupBuffers buffers, int rowLo, int rowHi) {
                            if (currentWindow[0] == 0 && shouldFail[0]) {
                                shouldFail[0] = false;
                                resolvedF0[0] = 4;
                                throw CairoException.nonCritical().put("simulated decode failure");
                            }
                            return super.decodeSubframe(buffers, rowLo, rowHi);
                        }

                        @Override
                        public void prepareWindow(
                                int windowIndex,
                                DirectIntList projectionPairs,
                                int primaryColumnCount,
                                long baseViewsAddress,
                                int baseViewCount,
                                long baseDedupSortVersion,
                                long memoryTrackerAddress
                        ) {
                            currentWindow[0] = windowIndex;
                            super.prepareWindow(
                                    windowIndex,
                                    projectionPairs,
                                    primaryColumnCount,
                                    baseViewsAddress,
                                    baseViewCount,
                                    baseDedupSortVersion,
                                    memoryTrackerAddress
                            );
                        }
                    }) {
                        final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                            @Override
                            public PartitionFrameDecoder newPartitionFrameDecoder() {
                                return decoder;
                            }
                        };
                        final PageFrame f0 = new SyntheticInexactFrame(inexactState, 0, frameRows, 0, -1, baseBuf, (long) frameRows * Long.BYTES, 0) {
                            @Override
                            public long getResolvedRowCount() {
                                return resolvedF0[0];
                            }
                        };
                        final PageFrame f1 = new SyntheticInexactFrame(inexactState, 0, frameRows, 0, 16, baseBuf, (long) frameRows * Long.BYTES, 1);
                        try (PageFrameRecordCursorImpl cursor = new PageFrameRecordCursorImpl(
                                cfg, metadata, new PageFrameRowCursorFactory(ORDER_ASC), true, null)) {
                            cursor.of(new SyntheticInexactFrameCursor(f0, f1), sqlExecutionContext);
                            counter.set(14);
                            try {
                                cursor.skipRows(counter, 2);
                                Assert.fail("expected simulated decode failure");
                            } catch (CairoException expected) {
                                TestUtils.assertContains(expected.getFlyweightMessage(), "simulated decode failure");
                            }

                            cursor.toTop();
                            counter.set(14);
                            cursor.skipRows(counter, 2);
                            Assert.assertEquals(0, counter.get());
                            final Record rec = cursor.getRecord();
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(20_010L, rec.getTimestamp(0));
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(20_011L, rec.getTimestamp(0));
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }
            } finally {
                Unsafe.free(baseBuf, (long) frameRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(inexactState, inexactFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    private static final int INEXACT_HEADER_LONGS = 13;

    private static long allocInexactFrameState(long rows) {
        final long addr = Unsafe.malloc(inexactFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
        final long summaries = addr + INEXACT_HEADER_LONGS * Long.BYTES;
        Unsafe.getUnsafe().putLong(addr, summaries);
        Unsafe.getUnsafe().putLong(addr + Long.BYTES, 2);
        Unsafe.getUnsafe().putLong(addr + 2 * Long.BYTES, rows * 2);
        Unsafe.getUnsafe().putLong(addr + 3 * Long.BYTES, 1);
        Unsafe.getUnsafe().putLong(addr + 4 * Long.BYTES, rows);
        Unsafe.getUnsafe().putLong(addr + 5 * Long.BYTES, rows * 2);
        for (int cell = 6; cell < INEXACT_HEADER_LONGS; cell++) {
            Unsafe.getUnsafe().putLong(addr + cell * Long.BYTES, 0);
        }
        final long flags = PartitionFrameState.WINDOW_HAS_DELTA | PartitionFrameState.WINDOW_ROW_COUNT_INEXACT;
        for (int w = 0; w < 2; w++) {
            final long off = summaries + (long) w * PartitionFrameState.SUMMARY_LONGS * Long.BYTES;
            Unsafe.getUnsafe().putLong(off, rows);
            Unsafe.getUnsafe().putLong(off + Long.BYTES, 0);
            Unsafe.getUnsafe().putLong(off + 2 * Long.BYTES, rows);
            Unsafe.getUnsafe().putLong(off + 3 * Long.BYTES, flags);
        }
        return addr;
    }

    private static long inexactFrameStateBytes() {
        return (INEXACT_HEADER_LONGS + 2L * PartitionFrameState.SUMMARY_LONGS) * Long.BYTES;
    }

    private static AbstractRecordCursorFactory syntheticReverseBaseFactory(
            CairoConfiguration cfg,
            RecordMetadata metadata,
            int scanDirection,
            PageFrame[] frames,
            boolean hasInexact
    ) {
        final int order = scanDirection == RecordCursorFactory.SCAN_DIRECTION_BACKWARD ? ORDER_DESC : ORDER_ASC;
        return new AbstractRecordCursorFactory(metadata) {
            @Override
            public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
                final PageFrameRecordCursorImpl c = new PageFrameRecordCursorImpl(
                        cfg, metadata, new PageFrameRowCursorFactory(order), true, null);
                c.of(new SyntheticInexactFrameCursor(false, hasInexact, metadata.getColumnCount(), frames), executionContext);
                return c;
            }

            @Override
            public PageFrameCursor getPageFrameCursor(SqlExecutionContext executionContext, int frameOrder) {
                return new SyntheticInexactFrameCursor(false, hasInexact, metadata.getColumnCount(), frames);
            }

            @Override
            public int getScanDirection() {
                return scanDirection;
            }

            @Override
            public boolean recordCursorSupportsRandomAccess() {
                return true;
            }

            @Override
            public boolean supportsPageFrameCursor() {
                return true;
            }

            @Override
            public boolean supportsReversePageFrameScan() {
                return true;
            }
        };
    }

    private static class SyntheticInexactFrame implements PageFrame {
        private final long baseAddr;
        private final long baseSize;
        private final long partitionHi;
        private final long partitionLo;
        private final long resolvedRowCount;
        private final long rowCountLo;
        private final long state;
        private final int windowIndex;

        SyntheticInexactFrame(
                long state,
                long partitionLo,
                long partitionHi,
                long rowCountLo,
                long resolvedRowCount,
                long baseAddr,
                long baseSize,
                int windowIndex
        ) {
            this.state = state;
            this.partitionLo = partitionLo;
            this.partitionHi = partitionHi;
            this.rowCountLo = rowCountLo;
            this.resolvedRowCount = resolvedRowCount;
            this.baseAddr = baseAddr;
            this.baseSize = baseSize;
            this.windowIndex = windowIndex;
        }

        @Override
        public long getAuxPageAddress(int columnIndex) {
            return 0;
        }

        @Override
        public long getAuxPageSize(int columnIndex) {
            return 0;
        }

        @Override
        public int getColumnCount() {
            return 1;
        }

        @Override
        public byte getFormat() {
            return PartitionFormat.NATIVE;
        }

        @Override
        public IndexReader getIndexReader(int columnIndex, int direction) {
            return null;
        }

        @Override
        public long getPageAddress(int columnIndex) {
            return columnIndex == 0 ? baseAddr : 0;
        }

        @Override
        public long getPageSize(int columnIndex) {
            return columnIndex == 0 ? baseSize : 0;
        }

        @Override
        public int getParquetRowGroup() {
            return windowIndex;
        }

        @Override
        public int getParquetRowGroupHi() {
            return (int) partitionHi;
        }

        @Override
        public int getParquetRowGroupLo() {
            return (int) partitionLo;
        }

        @Override
        public long getPartitionFrameState() {
            return state;
        }

        @Override
        public long getPartitionHi() {
            return partitionHi;
        }

        @Override
        public int getPartitionIndex() {
            return 0;
        }

        @Override
        public long getPartitionLo() {
            return partitionLo;
        }

        @Override
        public long getResolvedRowCount() {
            return resolvedRowCount;
        }

        @Override
        public long getRowCountLo() {
            return rowCountLo;
        }
    }

    private static class SyntheticInexactFrameCursor implements PageFrameCursor {
        private final ColumnMapping columnMapping = new ColumnMapping();
        private final PageFrame[] frames;
        private final boolean hasInexact;
        private final boolean supportsSize;
        private int index;

        SyntheticInexactFrameCursor(PageFrame... frames) {
            this(false, true, frames);
        }

        SyntheticInexactFrameCursor(boolean supportsSize, boolean hasInexact, PageFrame... frames) {
            this(supportsSize, hasInexact, 1, frames);
        }

        SyntheticInexactFrameCursor(boolean supportsSize, boolean hasInexact, int columnCount, PageFrame... frames) {
            this.supportsSize = supportsSize;
            this.hasInexact = hasInexact;
            this.frames = frames;
            for (int c = 0; c < columnCount; c++) {
                columnMapping.addColumn(c, c, c);
            }
        }

        @Override
        public void calculateSize(RecordCursor.Counter counter) {
        }

        @Override
        public void close() {
        }

        @Override
        public ColumnMapping getColumnMapping() {
            return columnMapping;
        }

        @Override
        public long getRemainingRowsInInterval() {
            return 0;
        }

        @Override
        public StaticSymbolTable getSymbolTable(int columnIndex) {
            return null;
        }

        @Override
        public boolean hasCustomFrames() {
            return hasInexact;
        }

        @Override
        public boolean hasInexactFrames() {
            return hasInexact;
        }

        @Override
        public boolean isExternal() {
            return false;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return null;
        }

        @Override
        public @Nullable PageFrame next(long skipTarget) {
            if (index >= frames.length) {
                return null;
            }
            return frames[index++];
        }

        @Override
        public long size() {
            return -1;
        }

        @Override
        public boolean supportsSizeCalculation() {
            return supportsSize;
        }

        @Override
        public void toTop() {
            index = 0;
        }
    }

    private static class TrackingInexactDecoder implements PartitionFrameDecoder {
        private final long[] baseValues;
        private final long[] dataAddrs;
        private final int[] survivors;
        private final DirectLongList viewBuf = new DirectLongList(4, MemoryTag.NATIVE_DEFAULT);
        int emptyProjectionFullCalls;
        int emptyProjectionLeadingCalls;
        int fullCalls;
        int fullProjectionFullCalls;
        int fullProjectionLeadingCalls;
        int lastMaxRows;
        int lastProjectionPairCount = -1;
        int leadingCalls;
        int trailingCalls;
        private int activeWindow;
        private int lastConsumedInput = -1;
        private int lastDecodedRows;
        private long nextResource = 1;

        TrackingInexactDecoder(int[] survivors, long[] baseValues) {
            this.survivors = survivors;
            this.baseValues = baseValues;
            this.dataAddrs = new long[survivors.length];
            for (int w = 0; w < survivors.length; w++) {
                dataAddrs[w] = Unsafe.malloc((long) Math.max(1, survivors[w]) * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                for (int i = 0; i < survivors[w]; i++) {
                    Unsafe.getUnsafe().putLong(dataAddrs[w] + (long) i * Long.BYTES, baseValues[w] + i);
                }
            }
        }

        @Override
        public void bind(long state) {
        }

        @Override
        public void close() {
            viewBuf.close();
            for (int w = 0; w < dataAddrs.length; w++) {
                if (dataAddrs[w] != 0) {
                    Unsafe.free(dataAddrs[w], (long) Math.max(1, survivors[w]) * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                    dataAddrs[w] = 0;
                }
            }
        }

        @Override
        public long decodeFilteredSubframe(
                RowGroupBuffers buffers,
                int columnOffset,
                int rowLo,
                int rowHi,
                long survivorRowsAddress,
                long survivorRowCount,
                boolean fillNulls
        ) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long decodeSubframe(RowGroupBuffers buffers, int rowLo, int rowHi) {
            fullCalls++;
            if (lastProjectionPairCount == 0) {
                emptyProjectionFullCalls++;
            } else {
                fullProjectionFullCalls++;
            }
            lastDecodedRows = survivors[activeWindow];
            lastConsumedInput = -1;
            return install(buffers, lastDecodedRows);
        }

        @Override
        public long decodeSubframe(RowGroupBuffers buffers, int rowLo, int rowHi, int maxRows) {
            leadingCalls++;
            if (lastProjectionPairCount == 0) {
                emptyProjectionLeadingCalls++;
            } else {
                fullProjectionLeadingCalls++;
            }
            lastMaxRows = maxRows;
            final int requested = rowHi - rowLo;
            final int total = survivors[activeWindow];
            lastDecodedRows = Math.min(total, maxRows);
            lastConsumedInput = lastDecodedRows < maxRows ? requested : Math.min(requested, lastDecodedRows * 2);
            return install(buffers, lastDecodedRows);
        }

        @Override
        public long decodeTrailingSubframe(RowGroupBuffers buffers, int rowLo, int rowHi, int maxRows, boolean retainRuns) {
            trailingCalls++;
            final int requested = rowHi - rowLo;
            final int total = survivors[activeWindow];
            lastDecodedRows = Math.min(total, maxRows);
            lastConsumedInput = lastDecodedRows < maxRows ? requested : Math.min(requested, lastDecodedRows * 2);
            final int startIdx = total - lastDecodedRows;
            if (lastProjectionPairCount != 0) {
                final int cols = Math.max(1, lastProjectionPairCount);
                viewBuf.clear();
                for (int c = 0; c < cols; c++) {
                    viewBuf.add(lastDecodedRows > 0 ? dataAddrs[activeWindow] + (long) startIdx * Long.BYTES : 0);
                    viewBuf.add((long) lastDecodedRows * Long.BYTES);
                    viewBuf.add(0);
                    viewBuf.add(0);
                }
                buffers.installExternalColumnViews(0, viewBuf.getAddress(), cols);
            }
            return nextResource++;
        }

        @Override
        public long decodedInputRowCount(long resource) {
            return lastConsumedInput;
        }

        @Override
        public long decodedRowCount(long resource) {
            return lastDecodedRows;
        }

        @Override
        public long materializeRemaining(
                RowGroupBuffers buffers,
                int columnOffset,
                DirectIntList columns,
                int rowLo,
                int rowHi,
                long survivorRowsAddress,
                long survivorRowCount,
                boolean fillNulls
        ) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void prepareWindow(
                int windowIndex,
                DirectIntList projectionPairs,
                int primaryColumnCount,
                long baseViewsAddress,
                int baseViewCount,
                long baseDedupSortVersion,
                long memoryTrackerAddress
        ) {
            this.activeWindow = windowIndex;
            this.lastProjectionPairCount = (int) (projectionPairs.size() / 2);
        }

        @Override
        public void releaseDecodeResource(long resource) {
        }

        @Override
        public void releaseWindow() {
        }

        void resetCounts() {
            fullCalls = 0;
            leadingCalls = 0;
            trailingCalls = 0;
            emptyProjectionFullCalls = 0;
            emptyProjectionLeadingCalls = 0;
            fullProjectionFullCalls = 0;
            fullProjectionLeadingCalls = 0;
        }

        private long install(RowGroupBuffers buffers, int rows) {
            if (lastProjectionPairCount != 0) {
                final int cols = Math.max(1, lastProjectionPairCount);
                viewBuf.clear();
                for (int c = 0; c < cols; c++) {
                    viewBuf.add(rows > 0 ? dataAddrs[activeWindow] : 0);
                    viewBuf.add((long) rows * Long.BYTES);
                    viewBuf.add(0);
                    viewBuf.add(0);
                }
                buffers.installExternalColumnViews(0, viewBuf.getAddress(), cols);
            }
            return nextResource++;
        }
    }

    private static final class SymbolLongInexactDecoder implements PartitionFrameDecoder {
        private final long[] longAddrs;
        private final int[] rowCounts;
        private final long[] symAddrs;
        private final DirectLongList viewBuf = new DirectLongList(8, MemoryTag.NATIVE_DEFAULT);
        private int activeWindow;
        private int lastDecodedRows;
        private int lastProjectionPairCount = -1;
        private long nextResource = 1;

        SymbolLongInexactDecoder(int[][] symRows, long[][] longRows) {
            this.rowCounts = new int[symRows.length];
            this.symAddrs = new long[symRows.length];
            this.longAddrs = new long[symRows.length];
            for (int w = 0; w < symRows.length; w++) {
                final int n = symRows[w].length;
                rowCounts[w] = n;
                symAddrs[w] = Unsafe.malloc((long) Math.max(1, n) * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                longAddrs[w] = Unsafe.malloc((long) Math.max(1, n) * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                for (int i = 0; i < n; i++) {
                    Unsafe.getUnsafe().putInt(symAddrs[w] + (long) i * Integer.BYTES, symRows[w][i]);
                    Unsafe.getUnsafe().putLong(longAddrs[w] + (long) i * Long.BYTES, longRows[w][i]);
                }
            }
        }

        @Override
        public void bind(long state) {
        }

        @Override
        public void close() {
            viewBuf.close();
            for (int w = 0; w < rowCounts.length; w++) {
                if (symAddrs[w] != 0) {
                    Unsafe.free(symAddrs[w], (long) Math.max(1, rowCounts[w]) * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                    symAddrs[w] = 0;
                }
                if (longAddrs[w] != 0) {
                    Unsafe.free(longAddrs[w], (long) Math.max(1, rowCounts[w]) * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                    longAddrs[w] = 0;
                }
            }
        }

        @Override
        public long decodeFilteredSubframe(RowGroupBuffers buffers, int columnOffset, int rowLo, int rowHi, long survivorRowsAddress, long survivorRowCount, boolean fillNulls) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long decodeSubframe(RowGroupBuffers buffers, int rowLo, int rowHi) {
            lastDecodedRows = rowCounts[activeWindow];
            return install(buffers, lastDecodedRows);
        }

        @Override
        public long decodeSubframe(RowGroupBuffers buffers, int rowLo, int rowHi, int maxRows) {
            lastDecodedRows = Math.min(rowCounts[activeWindow], maxRows);
            return install(buffers, lastDecodedRows);
        }

        @Override
        public long decodedInputRowCount(long resource) {
            return -1;
        }

        @Override
        public long decodedRowCount(long resource) {
            return lastDecodedRows;
        }

        @Override
        public long materializeRemaining(RowGroupBuffers buffers, int columnOffset, DirectIntList columns, int rowLo, int rowHi, long survivorRowsAddress, long survivorRowCount, boolean fillNulls) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void prepareWindow(int windowIndex, DirectIntList projectionPairs, int primaryColumnCount, long baseViewsAddress, int baseViewCount, long baseDedupSortVersion, long memoryTrackerAddress) {
            activeWindow = windowIndex;
            lastProjectionPairCount = (int) (projectionPairs.size() / 2);
        }

        @Override
        public void releaseDecodeResource(long resource) {
        }

        @Override
        public void releaseWindow() {
        }

        private long install(RowGroupBuffers buffers, int rows) {
            if (lastProjectionPairCount != 0) {
                viewBuf.clear();
                viewBuf.add(rows > 0 ? symAddrs[activeWindow] : 0);
                viewBuf.add((long) rows * Integer.BYTES);
                viewBuf.add(0);
                viewBuf.add(0);
                viewBuf.add(rows > 0 ? longAddrs[activeWindow] : 0);
                viewBuf.add((long) rows * Long.BYTES);
                viewBuf.add(0);
                viewBuf.add(0);
                buffers.installExternalColumnViews(0, viewBuf.getAddress(), 2);
            }
            return nextResource++;
        }
    }

    private static final class SyntheticIndexedInexactFrame extends SyntheticInexactFrame {
        private final IndexReader indexReader;

        SyntheticIndexedInexactFrame(
                long state,
                long partitionLo,
                long partitionHi,
                long rowCountLo,
                long resolvedRowCount,
                long baseAddr,
                long baseSize,
                int windowIndex,
                int[] symRows
        ) {
            super(state, partitionLo, partitionHi, rowCountLo, resolvedRowCount, baseAddr, baseSize, windowIndex);
            this.indexReader = new IndexReader() {
                @Override
                public long getColumnTop() {
                    return 0;
                }

                @Override
                public long getColumnTxn() {
                    return 0;
                }

                @Override
                public io.questdb.cairo.sql.RowCursor getCursor(int key, long minValue, long maxValue) {
                    final int targetSymKey = key - 1;
                    final IntList matching = new IntList();
                    for (int i = 0; i < symRows.length; i++) {
                        if (symRows[i] == targetSymKey) {
                            matching.add(i);
                        }
                    }
                    return new io.questdb.cairo.sql.RowCursor() {
                        private int pos;

                        @Override
                        public boolean hasNext() {
                            return pos < matching.size();
                        }

                        @Override
                        public long next() {
                            return matching.getQuick(pos++);
                        }
                    };
                }

                @Override
                public long getKeyBaseAddress() {
                    return 0;
                }

                @Override
                public int getKeyCount() {
                    return 4;
                }

                @Override
                public long getKeyMemorySize() {
                    return 0;
                }

                @Override
                public long getPartitionTxn() {
                    return 0;
                }

                @Override
                public long getValueBaseAddress() {
                    return 0;
                }

                @Override
                public int getValueBlockCapacity() {
                    return 16;
                }

                @Override
                public long getValueMemorySize() {
                    return 0;
                }

                @Override
                public boolean isOpen() {
                    return true;
                }

                @Override
                public void of(
                        CairoConfiguration configuration,
                        io.questdb.std.str.Path path,
                        CharSequence columnName,
                        long columnNameTxn,
                        long partitionTxn,
                        long columnTop,
                        RecordMetadata metadata,
                        io.questdb.cairo.ColumnVersionReader columnVersionReader,
                        long partitionTimestamp
                ) {
                }

                @Override
                public void reloadConditionally() {
                }
            };
        }

        @Override
        public int getColumnCount() {
            return 2;
        }

        @Override
        public IndexReader getIndexReader(int columnIndex, int direction) {
            return indexReader;
        }
    }

    private static final class SyntheticTableInexactFrameCursor extends SyntheticInexactFrameCursor implements TablePageFrameCursor {
        private final TableReader reader;

        SyntheticTableInexactFrameCursor(TableReader reader, PageFrame... frames) {
            super(false, true, 2, frames);
            this.reader = reader;
        }

        @Override
        public StaticSymbolTable getSymbolTable(int columnIndex) {
            return reader.getSymbolMapReader(columnIndex);
        }

        @Override
        public TableReader getTableReader() {
            return reader;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return reader.newSymbolTable(columnIndex);
        }

        @Override
        public TablePageFrameCursor of(SqlExecutionContext executionContext, io.questdb.cairo.sql.PartitionFrameCursor partitionFrameCursor) {
            throw new UnsupportedOperationException();
        }
    }
}
