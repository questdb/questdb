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

package io.questdb.test.cairo;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;

/**
 * Cancels the first row of the partition that follows a parquet last partition of a non-WAL table.
 * <p>
 * The cancel returns the writer to the parquet partition, which has no native column files. The writer must keep
 * that partition closed: opening it for append creates native column files next to data.parquet, and fails
 * outright on a var-size column, whose append position comes from an aux file the partition does not have. The
 * tests run for every table shape, because STRING, VARCHAR and indexed SYMBOL columns each keep state that the
 * cancel has to leave consistent.
 */
@RunWith(Parameterized.class)
public class CancelRowParquetLastPartitionTest extends AbstractCairoTest {
    // Starts the 2024-01-02 partition. The tests cancel this row; its symbol value belongs to no other row.
    private static final RowValues CANCELLED_ROW = new RowValues(9, "cancelled", "2024-01-02T03:00:00.000000Z");
    // Creates the 2024-01-02 partition, which the fixture drops to leave the parquet partition last.
    private static final RowValues DROPPED_ROW = new RowValues(2, "b", "2024-01-02T01:00:00.000000Z");
    private static final RowValues FIRST_DAY_ROW_1 = new RowValues(3, "a", "2024-01-01T05:00:00.000000Z");
    private static final RowValues FIRST_DAY_ROW_2 = new RowValues(4, "b", "2024-01-01T06:00:00.000000Z");
    private static final RowValues NEXT_DAY_ROW_1 = new RowValues(5, "b", "2024-01-02T03:00:00.000000Z");
    private static final RowValues NEXT_DAY_ROW_2 = new RowValues(6, "a", "2024-01-02T04:00:00.000000Z");
    // The row the fixture converts to parquet.
    private static final RowValues PARQUET_ROW = new RowValues(1, "a", "2024-01-01T01:00:00.000000Z");
    private final Shape shape;

    public CancelRowParquetLastPartitionTest(Shape shape) {
        this.shape = shape;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> data() {
        final Collection<Object[]> shapes = new ArrayList<>();
        for (Shape shape : Shape.values()) {
            shapes.add(new Object[]{shape});
        }
        return shapes;
    }

    @Test
    public void testAutoCancelThenAppendToParquetPartition() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final String files = listParquetPartitionFiles();
            try (TableWriter writer = getWriter("t")) {
                // The row stays pending, so the next newRow() cancels it.
                putValues(writer.newRow(MicrosTimestampDriver.floor(CANCELLED_ROW.ts())), CANCELLED_ROW);
                final TableWriter.Row row = writer.newRow(MicrosTimestampDriver.floor(FIRST_DAY_ROW_1.ts()));
                Assert.assertEquals(files, listParquetPartitionFiles());
                putValues(row, FIRST_DAY_ROW_1);
                row.append();
                writer.commit();
            }
            assertTable(PARQUET_ROW, FIRST_DAY_ROW_1);
        });
    }

    @Test
    public void testCancelThenAppendToBothPartitionsInOneCommit() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            try (TableWriter writer = getWriter("t")) {
                cancelFirstRowOfNextPartition(writer);
                // The rows alternate between the two days, so one commit writes the parquet partition and
                // creates the partition of the cancelled row.
                appendRow(writer, FIRST_DAY_ROW_1);
                appendRow(writer, NEXT_DAY_ROW_1);
                appendRow(writer, FIRST_DAY_ROW_2);
                appendRow(writer, NEXT_DAY_ROW_2);
                writer.commit();
            }
            assertTable(PARQUET_ROW, FIRST_DAY_ROW_1, FIRST_DAY_ROW_2, NEXT_DAY_ROW_1, NEXT_DAY_ROW_2);
        });
    }

    @Test
    public void testCancelThenAppendToNextPartitionThenParquetPartition() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            try (TableWriter writer = getWriter("t")) {
                cancelFirstRowOfNextPartition(writer);
                appendRow(writer, NEXT_DAY_ROW_1);
                writer.commit();
                assertTable(PARQUET_ROW, NEXT_DAY_ROW_1);
                // The same writer goes back to the parquet partition.
                appendRow(writer, FIRST_DAY_ROW_1);
                writer.commit();
                assertTable(PARQUET_ROW, FIRST_DAY_ROW_1, NEXT_DAY_ROW_1);
            }
        });
    }

    @Test
    public void testCancelThenAppendToParquetPartition() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            try (TableWriter writer = getWriter("t")) {
                cancelFirstRowOfNextPartition(writer);
                appendRow(writer, FIRST_DAY_ROW_1);
                writer.commit();
            }
            assertTable(PARQUET_ROW, FIRST_DAY_ROW_1);
        });
    }

    @Test
    public void testCancelThenCommitAndReopen() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            try (TableWriter writer = getWriter("t")) {
                cancelFirstRowOfNextPartition(writer);
                writer.commit();
            }
            // The INSERT below opens a new writer on what the cancel and the commit left on disk.
            engine.releaseInactive();
            assertTable(PARQUET_ROW);
            execute("INSERT INTO t VALUES " + sqlValues(FIRST_DAY_ROW_1));
            assertTable(PARQUET_ROW, FIRST_DAY_ROW_1);
        });
    }

    @Test
    public void testFailedInsertThenInsertToParquetPartition() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final String files = listParquetPartitionFiles();
            // 'abc' fails the cast to LONG after the INSERT has started the row and filled the columns ahead of x,
            // so the INSERT cancels the first row of 2024-01-02.
            assertQuery("INSERT INTO t VALUES " + sqlValues(CANCELLED_ROW, "'abc'"))
                    .noLeakCheck()
                    .fails(0, "inconvertible value: `abc` [STRING -> LONG]");
            Assert.assertEquals(files, listParquetPartitionFiles());
            execute("INSERT INTO t VALUES " + sqlValues(FIRST_DAY_ROW_1));
            assertTable(PARQUET_ROW, FIRST_DAY_ROW_1);
        });
    }

    // The value the row has in the column. A VARCHAR value is longer than the 9 bytes its aux vector inlines, so
    // that it also takes space in the data vector.
    private static String columnValue(String column, RowValues values) {
        return switch (column) {
            case "s" -> "string value " + values.x();
            case "v" -> "varchar value " + values.x();
            case "sym", "psym" -> values.sym();
            case "x" -> Long.toString(values.x());
            default -> throw new AssertionError("unexpected column: " + column);
        };
    }

    // The names of the files in the directory of the 2024-01-01 partition, sorted.
    private static String listParquetPartitionFiles() throws NumericException {
        final TableToken token = engine.verifyTableName("t");
        final long nameTxn;
        try (TableReader reader = engine.getReader(token)) {
            nameTxn = reader.getTxFile().getPartitionNameTxn(0);
        }
        try (Path path = new Path()) {
            path.of(configuration.getDbRoot()).concat(token);
            TableUtils.setPathForNativePartition(
                    path,
                    ColumnType.TIMESTAMP,
                    PartitionBy.DAY,
                    MicrosTimestampDriver.floor("2024-01-01"),
                    nameTxn
            );
            final String[] names = new File(path.toString()).list();
            Assert.assertNotNull("no partition directory: " + path, names);
            Arrays.sort(names);
            return String.join("\n", names);
        }
    }

    private void appendRow(TableWriter writer, RowValues values) throws NumericException {
        final TableWriter.Row row = writer.newRow(MicrosTimestampDriver.floor(values.ts()));
        putValues(row, values);
        row.append();
    }

    private void assertSymbolFilter(String column, String sym, RowValues... rows) throws Exception {
        assertQuery("SELECT * FROM t WHERE " + column + " = '" + sym + "'")
                .noLeakCheck()
                .timestamp("ts")
                .returns(expected(sym, rows));
    }

    // Asserts that the table holds exactly these rows, in this order, and that 2024-01-01 is still a parquet
    // partition. A fresh reader reads the rows, so that they come from the files on disk.
    private void assertTable(RowValues... rows) throws Exception {
        engine.releaseAllReaders();
        assertQuery("SELECT * FROM t")
                .noLeakCheck()
                .timestamp("ts")
                .expectSize()
                .returns(expected(null, rows));
        for (int i = 0, n = shape.columnNames.size(); i < n; i++) {
            final String column = shape.columnNames.getQuick(i);
            if (column.equals("sym") || column.equals("psym")) {
                assertSymbolFilter(column, "a", rows);
                assertSymbolFilter(column, "b", rows);
                // The cancelled row must not leave an index entry behind.
                assertSymbolFilter(column, CANCELLED_ROW.sym(), rows);
            }
        }
        try (TableReader reader = engine.getReader(engine.verifyTableName("t"))) {
            Assert.assertTrue("2024-01-01 must stay a parquet partition", reader.getTxFile().isPartitionParquet(0));
        }
    }

    // Starts the first row of 2024-01-02, fills it and cancels it. The cancel must leave the directory of the
    // parquet partition as it found it.
    private void cancelFirstRowOfNextPartition(TableWriter writer) throws NumericException {
        final String files = listParquetPartitionFiles();
        final TableWriter.Row row = writer.newRow(MicrosTimestampDriver.floor(CANCELLED_ROW.ts()));
        putValues(row, CANCELLED_ROW);
        row.cancel();
        Assert.assertEquals(files, listParquetPartitionFiles());
    }

    // Creates a non-WAL table whose last partition, 2024-01-01, is parquet: converts it, then drops the newest
    // partition. The pooled writer that ran the drop is the one the test gets next.
    private void createTable() throws Exception {
        execute("CREATE TABLE t (" + shape.columns + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("INSERT INTO t VALUES " + sqlValues(PARQUET_ROW) + ", " + sqlValues(DROPPED_ROW));
        execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
        execute("ALTER TABLE t DROP PARTITION LIST '2024-01-02'");
        try (TableReader reader = engine.getReader(engine.verifyTableName("t"))) {
            Assert.assertEquals(1, reader.getPartitionCount());
            Assert.assertTrue(reader.getTxFile().isPartitionParquet(0));
        }
        TestUtils.assertContains(listParquetPartitionFiles(), "data.parquet");
    }

    // The output of a query that returns these rows in this order. A non-null sym keeps only the rows that have
    // this symbol value.
    private String expected(String sym, RowValues... rows) {
        final StringBuilder sb = new StringBuilder();
        for (int i = 0, n = shape.columnNames.size(); i < n; i++) {
            sb.append(shape.columnNames.getQuick(i)).append('\t');
        }
        sb.append("ts\n");
        for (RowValues values : rows) {
            if (sym == null || sym.equals(values.sym())) {
                for (int i = 0, n = shape.columnNames.size(); i < n; i++) {
                    sb.append(columnValue(shape.columnNames.getQuick(i), values)).append('\t');
                }
                sb.append(values.ts()).append('\n');
            }
        }
        return sb.toString();
    }

    private void putValues(TableWriter.Row row, RowValues values) {
        for (int i = 0, n = shape.columnNames.size(); i < n; i++) {
            final String column = shape.columnNames.getQuick(i);
            switch (column) {
                case "s" -> row.putStr(i, columnValue(column, values));
                case "v" -> row.putVarchar(i, new Utf8String(columnValue(column, values)));
                case "sym", "psym" -> row.putSym(i, columnValue(column, values));
                case "x" -> row.putLong(i, values.x());
                default -> throw new AssertionError("unexpected column: " + column);
            }
        }
    }

    private String sqlValues(RowValues values) {
        return sqlValues(values, Long.toString(values.x()));
    }

    // The row as a VALUES tuple, with xLiteral as the value of x.
    private String sqlValues(RowValues values, String xLiteral) {
        final StringBuilder sb = new StringBuilder("(");
        for (int i = 0, n = shape.columnNames.size(); i < n; i++) {
            final String column = shape.columnNames.getQuick(i);
            if (column.equals("x")) {
                sb.append(xLiteral);
            } else {
                sb.append('\'').append(columnValue(column, values)).append('\'');
            }
            sb.append(", ");
        }
        return sb.append('\'').append(values.ts()).append("')").toString();
    }

    /**
     * The columns of the table ahead of the designated timestamp. x comes last, so that an INSERT that fails on x
     * cancels a row whose other columns are already filled.
     */
    public enum Shape {
        LONG("x LONG"),
        STRING("s STRING, x LONG"),
        VARCHAR("v VARCHAR, x LONG"),
        SYMBOL_BITMAP_INDEX("sym SYMBOL INDEX, x LONG"),
        SYMBOL_POSTING_INDEX("sym SYMBOL INDEX TYPE POSTING, x LONG"),
        ALL("s STRING, v VARCHAR, sym SYMBOL INDEX, psym SYMBOL INDEX TYPE POSTING, x LONG");

        private final ObjList<String> columnNames = new ObjList<>();
        private final String columns;

        Shape(String columns) {
            this.columns = columns;
            for (String column : columns.split(", ")) {
                columnNames.add(column.substring(0, column.indexOf(' ')));
            }
        }
    }

    // The values of one row: s and v derive from x, and both symbol columns hold sym.
    private record RowValues(long x, String sym, String ts) {
    }
}
