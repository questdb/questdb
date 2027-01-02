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

package io.questdb.test.griffin.batch;

import io.questdb.Metrics;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.idx.CoveringRowCursor;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Test;

import java.util.Set;
import java.util.function.LongConsumer;
import java.util.function.Predicate;

import static org.junit.Assert.*;

/**
 * Reads of the columns that a posting index covers, which take their values from the index. The rows are checked against
 * a full scan over a copy of the table without an index plus independent expected aggregates.
 */
public class CoveredReadTest extends AbstractCairoTest {
    private static final String[] COLUMNS = {
            "bool BOOLEAN", "x % 3 = 0",
            "b BYTE", "(x % 200 - 100)::BYTE",
            "sh SHORT", "(x * 77 % 60_000 - 30_000)::SHORT",
            "ch CHAR", "rnd_char()",
            "i INT", "CASE WHEN x % 7 = 0 THEN NULL ELSE (x * 1_000_003 % 2_000_000_011)::INT END",
            "l LONG", "CASE WHEN x % 11 = 0 THEN NULL ELSE rnd_long() END",
            // near a line
            "line LONG", "x * 1_000 + x % 13",
            "one LONG", "42::LONG",
            "f FLOAT", "CASE WHEN x % 9 = 0 THEN NULL ELSE (x % 1_000 / 8.0)::FLOAT END",
            "price DOUBLE", "CASE WHEN x % 101 = 0 THEN NULL WHEN x % 97 = 0 THEN 1.0 / x ELSE (x % 10_000) / 100.0 END",
            "d DOUBLE", "rnd_double()",
            "dt DATE", "(x * 86_400_000)::DATE",
            "sym2 SYMBOL", "CASE WHEN x % 5 = 0 THEN NULL ELSE 's' || x % 17 END",
            "ip IPv4", "rnd_ipv4()",
            "u UUID", "CASE WHEN x % 6 = 0 THEN NULL ELSE rnd_uuid4() END",
            "l256 LONG256", "rnd_long256()",
            "g1 GEOHASH(1c)", "rnd_geohash(5)",
            "g2 GEOHASH(3c)", "rnd_geohash(15)",
            "g4 GEOHASH(6c)", "rnd_geohash(30)",
            "g8 GEOHASH(12c)", "rnd_geohash(60)",
            "d8 DECIMAL(2, 1)", "rnd_decimal(2, 1, 3)",
            "d16 DECIMAL(4, 2)", "rnd_decimal(4, 2, 3)",
            "d32 DECIMAL(9, 3)", "rnd_decimal(9, 3, 3)",
            "d64 DECIMAL(18, 4)", "rnd_decimal(18, 4, 3)",
            "d128 DECIMAL(38, 5)", "rnd_decimal(38, 5, 3)",
            "d256 DECIMAL(76, 5)", "rnd_decimal(76, 5, 3)",
            "s STRING", "CASE WHEN x % 8 = 0 THEN NULL WHEN x % 8 = 1 THEN '' ELSE rnd_str(1, 30, 0) END",
            "v VARCHAR", "CASE WHEN x % 8 = 0 THEN NULL WHEN x % 8 = 1 THEN ''::VARCHAR ELSE rnd_varchar(1, 30, 0) END",
            // texts that the index compresses
            "url VARCHAR", "('https://example.com/orders/' || x % 100 || '/items')::VARCHAR",
            "bin BINARY", "rnd_bin(1, 40, 4)",
            "a DOUBLE[]", "rnd_double_array(1, 5)",
    };
    // those of COLUMNS that a table has whose history a test goes through: one of each way to store values, and those that
    // assertReads names
    private static final Set<String> CHANGED_COLUMNS = Set.of("i", "l", "price", "d", "sym2", "u", "d64", "s", "v", "url", "bin", "a");
    // the columns of the table whose index a test damages, in the order of the index
    private static final String[] DAMAGED_COLUMNS = {"price", "i", "bin", "url", "a", "s"};
    // NULL, k1, k2 and k3
    private static final int DAMAGED_KEYS = 4;
    // those of the first partition, and those of each commit to the last one
    private static final int DAMAGED_ROWS = 4_000;
    private static final int DAMAGED_ROWS_OF_PART = 160;

    @Test
    public void testDamagedFile() throws Exception {
        assertMemoryLeak(() -> {
            createDamagedTable();
            final long header = PostingIndexUtils.PC_HEADER_SIZE;
            // the only stride of the first partition starts behind the file's header and the index of the strides
            final long stride = PostingIndexUtils.strideIndexSize(DAMAGED_KEYS) + header;
            // the block of the key k1, whose symbol key is 1 as NULL has 0
            final long keyOffset = stride + Long.BYTES;
            final long key = stride + (long) DAMAGED_KEYS * Long.BYTES;
            final String corrupt = "posting index is corrupt, rebuild the index or use the no_covering hint [";
            final String block = corrupt + "block of covered column=";
            final String end = corrupt + "end of the texts=";
            final String offsets = corrupt + "end of the texts' offsets=";
            final long far = Long.MAX_VALUE / 2;
            for (long damaged : new long[]{-1, far, 1 << 30}) {
                assertDamage(0, 0, header, damaged, Long.BYTES, block + 0);
                assertDamage(0, 2, header, damaged, Long.BYTES, block + 2);
                assertDamage(0, 0, keyOffset, damaged, Long.BYTES, block + 0);
                // the parts that the index has of the commits to the last partition
                assertDamage(1, 0, Long.BYTES, damaged, Long.BYTES, block + 0);
                assertDamage(1, 2, Long.BYTES, damaged, Long.BYTES, block + 2);
            }
            // DOUBLE: count, two exponents, bits of a value, count of exceptions
            final long price = key + readLong(0, 0, keyOffset);
            assertDamage(0, 0, price, 0x7fff_ffff, Integer.BYTES, block + 0);
            assertDamage(0, 0, price, -1, Integer.BYTES, block + 0);
            assertDamage(0, 0, price + 4, 19, Byte.BYTES, block + 0);
            assertDamage(0, 0, price + 5, 19, Byte.BYTES, block + 0);
            assertDamage(0, 0, price + 6, 65, Byte.BYTES, block + 0);
            assertDamage(0, 0, price + 7, -1, Integer.BYTES, block + 0);
            assertDamage(0, 0, price + 7, 1 << 20, Integer.BYTES, block + 0);
            // INT: count, bits of a value
            final long i = key + readLong(0, 1, keyOffset);
            assertDamage(0, 1, i, -1, Integer.BYTES, block + 1);
            assertDamage(0, 1, i, 1 << 30, Integer.BYTES, block + 1);
            assertDamage(0, 1, i + 4, 33, Byte.BYTES, block + 1);
            // BINARY as it is: count, offsets, length of a text; the texts of NULL come before those of k1
            final long part = readLong(1, 2, Long.BYTES);
            final long offset = part + 4 + 4L * DAMAGED_ROWS_OF_PART / DAMAGED_KEYS;
            assertDamage(1, 2, part, 0, Integer.BYTES, corrupt + "texts of a block=0");
            assertDamage(1, 2, part, 1 << 29, Integer.BYTES, offsets);
            assertDamage(1, 2, offset, -1, Integer.BYTES, end);
            assertDamage(1, 2, offset + 4, 1 << 30, Integer.BYTES, end);
            final long text = part + 4 + 4L * (DAMAGED_ROWS_OF_PART + 1) + readInt(1, 2, offset);
            for (long length : new long[]{-2, 7, 9, far}) {
                assertDamage(1, 2, text, length, Long.BYTES, "a covering index is corrupt: a block has a length that its text has not");
            }
            // arrays as they are: length of the one dimension
            final long arrays = readLong(1, 4, Long.BYTES);
            final long array = arrays + 4 + 4L * (DAMAGED_ROWS_OF_PART + 1) + readInt(1, 4, arrays + offset - part);
            assertDamage(1, 4, array, -1, Integer.BYTES, corrupt + "bytes of an array=");
            assertDamage(1, 4, array, 3, Integer.BYTES, corrupt + "bytes of an array=");
            // compressed texts: count, bytes of the table of symbols, its version, flag and counts, offsets
            assertDamage(0, 3, stride, 0xe000_0000, Integer.BYTES, offsets);
            final int tableSize = readInt(0, 3, stride + 4) & 0xffff;
            final String table = corrupt + "table of symbols=";
            assertDamage(0, 3, stride + 4, 0, Short.BYTES, table + 0);
            assertDamage(0, 3, stride + 4, tableSize + 1, Short.BYTES, table + (tableSize + 1));
            assertDamage(0, 3, stride + 6, 0, Long.BYTES, table + tableSize);
            assertDamage(0, 3, stride + 6 + 8, 1, Byte.BYTES, table + tableSize);
            assertDamage(0, 3, stride + 6 + 9, 255, Byte.BYTES, table + tableSize);
            // the chunk of the first text of k1 starts before it
            final long first = 8L * DAMAGED_ROWS / DAMAGED_KEYS;
            final long compressed = stride + 6 + tableSize;
            assertDamage(0, 3, compressed + first / 2_048 * 2_048, -1, Long.BYTES, end);
            assertDamage(0, 3, compressed + first, far, Long.BYTES, end);
            // two bytes of 255 in place of the symbols that a STRING starts with
            final long strings = stride + 6 + (readInt(0, 5, stride + 4) & 0xffff);
            assertDamage(0, 5, strings + 8L * (DAMAGED_ROWS + 1) + readLong(0, 5, strings + first), -1, Integer.BYTES,
                    "a covering index is corrupt: a block has a length that its text has not");
        });
    }

    @Test
    public void testParallelRead() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("covered-read", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> assertMatchesPlain(engine, compiler, context), configuration, LOG));
    }

    @Test
    public void testReadOfAChangedTable() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertChangedTableMatchesPlain(engine, compiler, sqlExecutionContext);
            }
        });
    }

    @Test
    public void testReadOfAChangedTableWithSeveralDrivers() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("covered-read", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> assertChangedTableMatchesPlain(engine, compiler, context), configuration, LOG));
    }

    @Test
    public void testSerialRead() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertMatchesPlain(engine, compiler, sqlExecutionContext);
            }
        });
    }

    /**
     * A reader that is open as a commit adds to the files meets a short one: it still reads the other columns, and the rows
     * alone.
     */
    @Test
    public void testShortFileFailsReadsOfItsColumnAlone() throws Exception {
        assertMemoryLeak(() -> {
            createDamagedTable();
            // the k-th row of a commit has the INT 7 * k and the key k % 4
            final int rowsOfPart = DAMAGED_ROWS_OF_PART / DAMAGED_KEYS;
            final long sumOfPart = 7L * rowsOfPart * (1 + DAMAGED_ROWS_OF_PART - DAMAGED_KEYS + 1) / 2;
            try (Path file = new Path(); TableReader reader = engine.getReader("t")) {
                reader.openPartition(1);
                final int column = reader.getMetadata().getColumnIndex("k");
                final int key = TableUtils.toIndexKey(reader.getSymbolMapReader(column).keyOf("k1"));
                for (int direction : new int[]{IndexReader.DIR_FORWARD, IndexReader.DIR_BACKWARD}) {
                    assertCovered(reader.getIndexReader(1, column, direction), key, 3 * rowsOfPart, 3 * sumOfPart, 0, 1, 2);
                }
                coveringFile(file, 1, 0);
                execute("INSERT INTO t SELECT k, price, i, bin, url, a, s, dateadd('h', 3, ts) FROM plain WHERE ts IN '1970-01-02T00'");
                final long size = PostingIndexUtils.PC_HEADER_SIZE + 16;
                writeFile(file, fd -> assertTrue(engine.getConfiguration().getFilesFacade().truncate(fd, size)));
                for (int direction : new int[]{IndexReader.DIR_FORWARD, IndexReader.DIR_BACKWARD}) {
                    final IndexReader index = reader.getIndexReader(1, column, direction);
                    // the rows of the commit as well
                    index.setPinnedTableTxn(Long.MAX_VALUE);
                    for (int i = 0; i < 2; i++) {
                        assertCovered(index, key, 4 * rowsOfPart, 0);
                        try {
                            assertCovered(index, key, 4 * rowsOfPart, 4 * sumOfPart, 0, 1);
                            fail();
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "covering file length=" + size);
                        }
                        assertCovered(index, key, 4 * rowsOfPart, 4 * sumOfPart, 1, 2);
                    }
                }
            }
        });
    }

    /**
     * The same of the queries that come after the commit.
     */
    @Test
    public void testShortFileFailsQueriesOfItsColumnAlone() throws Exception {
        assertMemoryLeak(() -> {
            createDamagedTable();
            final String where = " FROM t WHERE k = 'k1' AND ts IN '1970-01-02'";
            try (Path file = new Path(); SqlCompiler compiler = engine.getSqlCompiler()) {
                assertRowsMatchPlain("SELECT price, i, s" + where, compiler, sqlExecutionContext);
                coveringFile(file, 1, 0);
                for (String table : new String[]{"plain", "t"}) {
                    execute("INSERT INTO " + table + " SELECT k, price, i, bin, url, a, s, dateadd('h', 3, ts) FROM plain WHERE ts IN '1970-01-02T00'");
                }
                final long size = PostingIndexUtils.PC_HEADER_SIZE + 16;
                writeFile(file, fd -> assertTrue(engine.getConfiguration().getFilesFacade().truncate(fd, size)));
                final String expectedCountMax = "c\tt\n160\t1970-01-02T03:00:00.000157Z\n";
                for (int i = 0; i < 2; i++) {
                    // Repeated reads over the reader that has met the short file before.
                    assertBatchSql("SELECT count(*) c, max(ts) t" + where, expectedCountMax, compiler, sqlExecutionContext);
                    assertRowsMatchPlain("SELECT count(*) c, max(ts) t" + where, compiler, sqlExecutionContext);
                    assertRowsMatchPlain("SELECT /*+ no_covering */ price" + where, compiler, sqlExecutionContext);
                    assertCorrupt("SELECT price" + where, "covering file length=" + size, compiler);
                    assertCorrupt("SELECT i, price" + where, "covering file length=" + size, compiler);
                    assertRowsMatchPlain("SELECT i, s" + where, compiler, sqlExecutionContext);
                }
            }
        });
    }

    @Test
    public void testTruncatedFile() throws Exception {
        assertMemoryLeak(() -> {
            createDamagedTable();
            for (int partition = 0; partition < 2; partition++) {
                for (int include = 0; include < DAMAGED_COLUMNS.length; include++) {
                    final long size = PostingIndexUtils.PC_HEADER_SIZE + 16;
                    assertDamage(partition, include, "posting index is corrupt, rebuild the index or use the no_covering hint [covering file length=" + size,
                            fd -> assertTrue(engine.getConfiguration().getFilesFacade().truncate(fd, size)));
                }
            }
        });
    }

    /**
     * Reads a table that has what the life of a table brings: partitions of several commits that newer ones follow, rows
     * that came out of order, covered columns that its first rows lack, that it dropped and has again, and partitions in
     * Parquet.
     */
    private static void assertChangedTableMatchesPlain(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final String names = createTables(CHANGED_COLUMNS::contains, engine, context);
        // the third day has a part of the index for each commit, and the fourth follows it
        for (int i = 0; i < 3; i++) {
            insertRows(names, 172_800_000_000L + i * 1_000_000_000L, 300 + 200 * i, engine, context);
        }
        insertRows(names, 259_200_000_000L, 500, engine, context);
        assertReads(names, compiler, context);

        // rows before others of the first day, and behind those of the third
        insertRows(names, 1_000_000_000L, 700, engine, context);
        insertRows(names, 180_000_000_000L, 100, engine, context);
        assertReads(names, compiler, context);

        // the rows so far lack these columns
        for (String table : new String[]{"plain", "t"}) {
            engine.execute("ALTER TABLE " + table + " ADD COLUMN later LONG", context);
            engine.execute("ALTER TABLE " + table + " ADD COLUMN text VARCHAR", context);
        }
        indexColumns(names + ", later, text", engine, context);
        assertReads(names + ", later, text", compiler, context);
        for (int i = 0; i < 2; i++) {
            insertRows(names + ", l later, v text", 260_000_000_000L + i * 1_000_000_000L, 400, engine, context);
        }
        assertReads(names + ", later, text", compiler, context);

        // a column that is gone, and one of its name and another type
        for (String table : new String[]{"plain", "t"}) {
            engine.execute("ALTER TABLE " + table + " DROP COLUMN later", context);
        }
        assertReads(names + ", text", compiler, context);
        for (String table : new String[]{"plain", "t"}) {
            engine.execute("ALTER TABLE " + table + " ADD COLUMN later DOUBLE", context);
        }
        indexColumns(names + ", text, later", engine, context);
        insertRows(names + ", v text, price later", 270_000_000_000L, 400, engine, context);
        assertReads(names + ", text, later", compiler, context);

        // Parquet beside native partitions, the last one stays native
        engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01', '1970-01-03'", context);
        assertReads(names + ", text, later", compiler, context);
    }

    private static void assertBatchSql(String sql, CharSequence expected, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertCorrupt(String sql, String message, SqlCompiler compiler) throws SqlException {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            TestUtils.printSql(compiler, sqlExecutionContext, sql, new StringSink());
            fail(sql + " expects " + message);
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), message);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    /**
     * Expects {@code count} rows of the key, whose INTs, the column 1 of the index, add up to {@code sum} if it is one of the
     * columns {@code covers} that the read asks for.
     */
    private static void assertCovered(IndexReader index, int key, int count, long sum, int... covers) {
        int rows = 0;
        long actual = 0;
        try (RowCursor cursor = index.getCursor(key, 0, Long.MAX_VALUE, covers)) {
            while (cursor.hasNext()) {
                cursor.next();
                rows++;
                if (covers.length > 0) {
                    actual += ((CoveringRowCursor) cursor).getCoveredInt(1);
                }
            }
        }
        assertEquals(count, rows);
        assertEquals(sum, actual);
    }

    private static void assertDamage(int partition, int include, long offset, long value, int size, String message) throws SqlException {
        assertDamage(partition, include, message, fd -> {
            final long address = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try {
                // little endian, as the file
                Unsafe.putLong(address, value);
                assertEquals(size, engine.getConfiguration().getFilesFacade().write(fd, address, size, offset));
            } finally {
                Unsafe.free(address, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    /**
     * Damages the file that the index of a partition has of a column. Expects the error of a read, the right rows from the
     * read without the file, and those of the index again once the file is what it was.
     */
    private static void assertDamage(int partition, int include, String message, LongConsumer damage) throws SqlException {
        final FilesFacade ff = engine.getConfiguration().getFilesFacade();
        final String where = " FROM t WHERE k = 'k1' AND ts IN '1970-01-0" + (partition + 1) + "'";
        final String covered = "SELECT " + DAMAGED_COLUMNS[include] + where;
        try (Path file = new Path(); Path copy = new Path(); SqlCompiler compiler = engine.getSqlCompiler()) {
            coveringFile(file, partition, include);
            copy.of(file).put(".copy");
            engine.releaseAllReaders();
            assertEquals(0, ff.copy(file.$(), copy.$()));
            writeFile(file, damage);
            assertCorrupt(covered, message, compiler);
            // one value alone comes without the kernel
            assertCorrupt(covered + " LIMIT 1", "corrupt", compiler);
            assertRowsMatchPlain("SELECT /*+ no_covering */ " + DAMAGED_COLUMNS[include] + where, compiler, sqlExecutionContext);
            engine.releaseAllReaders();
            assertEquals(0, ff.copy(copy.$(), file.$()));
            assertTrue(ff.removeQuiet(copy.$()));
            assertRowsMatchPlain(covered, compiler, sqlExecutionContext);
        }
    }

    private static void assertMatchesPlain(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final String names = createTables(_ -> true, engine, context);
        // Independently verify deterministic aggregates over the initial 20,000 rows.
        long k9Count = 0;
        long k9LineSum = 0;
        long k9MinTs = Long.MAX_VALUE;
        long k9MaxTs = Long.MIN_VALUE;
        long nullCount = 0;
        long nullLineSum = 0;
        for (long x = 1; x <= 20_000; x++) {
            final long ts = x * 8_640_000L;
            final long line = x * 1_000L + (x % 13);
            if (x % 77 == 0) {
                nullCount++;
                nullLineSum += line;
            } else if (x % 1_000 == 0) {
                k9Count++;
                k9LineSum += line;
                k9MinTs = Math.min(k9MinTs, ts);
                k9MaxTs = Math.max(k9MaxTs, ts);
            }
        }
        final StringSink expK9 = new StringSink();
        expK9.put("c\tso\tsl\tmn\tmx\n")
                .put(k9Count).put('\t').put(k9Count * 42L).put('\t').put(k9LineSum).put('\t');
        MicrosTimestampDriver.INSTANCE.append(expK9, k9MinTs);
        expK9.put('\t');
        MicrosTimestampDriver.INSTANCE.append(expK9, k9MaxTs);
        expK9.put('\n');
        assertBatchSql("SELECT count() c, sum(one) so, sum(line) sl, min(ts) mn, max(ts) mx FROM t WHERE k = 'k9'", expK9, compiler, context);
        assertBatchSql(
                "SELECT count() c, sum(one) so, sum(line) sl FROM t WHERE k IS NULL",
                "c\tso\tsl\n" + nullCount + '\t' + (nullCount * 42L) + '\t' + nullLineSum + '\n',
                compiler,
                context
        );
        assertBatchSql(
                "SELECT count() c, sum(one) so FROM t WHERE k = 'absent'",
                "c\tso\n0\tnull\n",
                compiler,
                context
        );
        assertReads(names, compiler, context);

        // the last partition gets more commits, whose rows the index has in parts of its own
        for (int i = 0; i < 5; i++) {
            insertRows(names, 172_800_000_000L + i * 1_000_000_000L, 40 + 600 * i, engine, context);
        }
        assertReads(names, compiler, context);
    }

    private static void assertReads(String names, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            for (String keys : new String[]{"= 'k0'", "= 'k3'", "= 'k9'", "= 'absent'", "IS NULL", "IN ('k0', 'k3')", "IN ('k9', NULL)", "IN ('k1', 'k5', 'k7', 'k9', 'absent')"}) {
                final String select = "SELECT k" + names + ", ts FROM t WHERE k " + keys;
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + select, plan);
                TestUtils.assertContains(plan, "covering index");
                final StringSink plainPlan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + select.replace(" FROM t ", " FROM plain "), plainPlan);
                assertFalse("plain table scan must not use covering index:\n" + plainPlan, plainPlan.toString().contains("covering index"));
                for (String rest : new String[]{
                        "",
                        " AND ts >= '1970-01-01T05:07' AND ts < '1970-01-02T17:01:03'",
                        " ORDER BY ts DESC",
                        " LIMIT 5",
                        " LIMIT 1_000, 1_010",
                        " LIMIT -5",
                        " AND price > 99 AND i > 0",
                }) {
                    assertRowsMatchPlain(select + rest, compiler, context);
                }
                // batches that a kernel reads, and of some columns alone
                assertRowsMatchPlain("SELECT sum(l) l, max(price) p, min(v) v, max(s) s, count(u) u, sum(d64) d FROM t WHERE k " + keys, compiler, context);
                assertRowsMatchPlain("SELECT ts, d + price w, url || v x FROM t WHERE k " + keys, compiler, context);
            }
            // the newest row of each key, and the newest that a predicate keeps
            final String latest = " LATEST ON ts PARTITION BY k) ORDER BY k";
            final String keys = "SELECT * FROM (SELECT k" + names + ", ts FROM t WHERE k IN ('k0', 'k3', 'k9')";
            assertRowsMatchPlain(keys + latest, compiler, context);
            assertRowsMatchPlain(keys + " AND price < 50 AND length(url) > 30" + latest, compiler, context);
            assertRowsMatchPlain(keys + " AND v IS NULL AND l > 0" + latest, compiler, context);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Expects the rows of a full table scan over the unindexed copy {@code plain}, from two executions of {@code t}.
     */
    private static void assertRowsMatchPlain(String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            final StringSink expected = new StringSink();
            TestUtils.printSql(compiler, context, sql.replace(" FROM t ", " FROM plain "), expected);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int i = 0; i < 2; i++) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                    }
                }
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void coveringFile(Path file, int partition, int include) {
        final FilesFacade ff = engine.getConfiguration().getFilesFacade();
        final TableToken token = engine.verifyTableName("t");
        file.of(engine.getConfiguration().getDbRoot()).concat(token);
        try (TableReader reader = engine.getReader(token)) {
            TableUtils.setPathForNativePartition(file, ColumnType.TIMESTAMP, PartitionBy.DAY, partition * Micros.DAY_MICROS, reader.getTxFile().getPartitionNameTxn(partition));
        }
        final int size = file.size();
        final long sealTxn = PostingIndexUtils.readSealTxnFromKeyFile(ff, PostingIndexUtils.keyFileName(file, "k", TableUtils.COLUMN_NAME_TXN_NONE));
        PostingIndexUtils.coverDataFileName(file.trimTo(size), "k", include, TableUtils.COLUMN_NAME_TXN_NONE, TableUtils.COLUMN_NAME_TXN_NONE, sealTxn);
    }

    private static void createDamagedTable() throws SqlException {
        execute("CREATE TABLE plain (k SYMBOL, price DOUBLE, i INT, bin BINARY, url VARCHAR, a DOUBLE[], s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("CREATE TABLE t (k SYMBOL INDEX TYPE POSTING INCLUDE (price, i, bin, url, a, s), price DOUBLE, i INT, bin BINARY, url VARCHAR, a DOUBLE[], s STRING, ts TIMESTAMP)"
                + " TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        // the index has a part for each commit to the last partition, and one of all rows of the first one, whose commits come
        // out of order
        for (int hour : new int[]{0, 1, 24, 25, 26}) {
            final int rows = hour < 24 ? DAMAGED_ROWS / 2 : DAMAGED_ROWS_OF_PART;
            final long start = hour * Micros.HOUR_MICROS;
            execute("INSERT INTO plain SELECT CASE WHEN x % " + DAMAGED_KEYS + " = 0 THEN NULL ELSE 'k' || x % " + DAMAGED_KEYS + " END,"
                    + " (x % 10_000) / 100.0, (x * 7)::INT, rnd_bin(8, 8, 0), ('https://example.com/orders/' || x % 100 || '/items')::VARCHAR,"
                    + " ARRAY[rnd_double(), rnd_double()], 'text' || x, (" + start + " + x)::TIMESTAMP FROM long_sequence(" + rows + ")");
        }
        for (String hour : new String[]{"01T01", "01T00", "02T00", "02T01", "02T02"}) {
            execute("INSERT INTO t SELECT * FROM plain WHERE ts IN '1970-01-" + hour + "'");
        }
    }

    /**
     * Creates the table t, whose index covers those of {@link #COLUMNS} that {@code filter} takes, and the table plain,
     * which has the same rows and no index, and returns the names of the columns, each after a comma.
     */
    private static String createTables(Predicate<String> filter, CairoEngine engine, SqlExecutionContext context) throws SqlException {
        final StringBuilder columns = new StringBuilder();
        final StringBuilder values = new StringBuilder();
        final StringBuilder names = new StringBuilder();
        for (int i = 0; i < COLUMNS.length; i += 2) {
            final String name = COLUMNS[i].substring(0, COLUMNS[i].indexOf(' '));
            if (filter.test(name)) {
                columns.append(", ").append(COLUMNS[i]);
                values.append(", ").append(COLUMNS[i + 1]);
                names.append(", ").append(name);
            }
        }
        // most rows have the key k0, and few of them k9 or none
        final String select = "SELECT CASE WHEN x % 77 = 0 THEN NULL ELSE 'k' || (CASE WHEN x % 1_000 = 0 THEN 9 WHEN x % 2 = 0 THEN 0 ELSE x % 8 END) END::SYMBOL k"
                + values + ", (x * 8_640_000)::TIMESTAMP ts FROM long_sequence(20_000)";
        engine.execute("CREATE TABLE plain (k SYMBOL" + columns + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
        engine.execute("INSERT INTO plain " + select, context);
        engine.execute("CREATE TABLE t (k SYMBOL INDEX TYPE POSTING INCLUDE (" + names.substring(2) + ", ts)" + columns
                + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
        engine.execute("INSERT INTO t SELECT * FROM plain", context);
        return names.toString();
    }

    /**
     * Builds the index of t anew, which then covers the columns {@code names}, each after a comma.
     */
    private static void indexColumns(String names, CairoEngine engine, SqlExecutionContext context) throws SqlException {
        engine.execute("ALTER TABLE t ALTER COLUMN k DROP INDEX", context);
        engine.execute("ALTER TABLE t ALTER COLUMN k ADD INDEX TYPE POSTING INCLUDE (" + names.substring(2) + ", ts)", context);
    }

    /**
     * Adds {@code rows} rows to both tables, 1 ms apart from {@code start}, with the values {@code values} of the first rows,
     * each after a comma: a column, whose name may follow its value.
     */
    private static void insertRows(String values, long start, int rows, CairoEngine engine, SqlExecutionContext context) throws SqlException {
        final StringBuilder names = new StringBuilder();
        for (String value : values.substring(2).split(", ")) {
            names.append(", ").append(value.substring(value.indexOf(' ') + 1));
        }
        engine.execute("CREATE TABLE added AS (SELECT k" + values + ", (" + start + " + row_number() OVER () * 1_000)::TIMESTAMP ts FROM plain LIMIT " + rows + ")", context);
        for (String table : new String[]{"plain", "t"}) {
            engine.execute("INSERT INTO " + table + " (k" + names + ", ts) SELECT * FROM added", context);
        }
        engine.execute("DROP TABLE added", context);
    }

    private static int readInt(int partition, int include, long offset) {
        return (int) readLong(partition, include, offset);
    }

    private static long readLong(int partition, int include, long offset) {
        final FilesFacade ff = engine.getConfiguration().getFilesFacade();
        try (Path file = new Path()) {
            coveringFile(file, partition, include);
            final long fd = TableUtils.openRO(ff, file.$(), LOG);
            try {
                return ff.readNonNegativeLong(fd, offset);
            } finally {
                ff.close(fd);
            }
        }
    }

    private static void writeFile(Path file, LongConsumer change) {
        final FilesFacade ff = engine.getConfiguration().getFilesFacade();
        final long fd = TableUtils.openRW(ff, file.$(), LOG, CairoConfiguration.O_NONE);
        try {
            change.accept(fd);
        } finally {
            ff.close(fd);
        }
    }
}
