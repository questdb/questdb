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
import io.questdb.PropertyKey;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * A sort of all rows of a scan copies their narrow columns where these are several, as it would otherwise read each value
 * back from another place of the table, and keeps the places of the rows alone under a LIMIT and where the memory is short.
 * The LEGACY engine is the reference of the rows, and the memory of the sort tells what it kept.
 */
public class SortedScanTest extends AbstractCairoTest {
    // a quarter of it is less than the copies of the narrow columns take
    private static final long LOW_LIMIT = 8L << 20;
    private static final String NARROW = "id, k, a, b, c, d, g, s, ts";
    // of the columns of NARROW but the key: LONG, DOUBLE, LONG, SHORT, DATE, UUID, SYMBOL, TIMESTAMP
    private static final int NARROW_BYTES = 8 + 8 + 8 + 2 + 8 + 16 + 4 + 8;
    private static final int ROWS = 40_000;

    @Test
    public void testLimitKeepsPlaces() throws Exception {
        assertOnTables((compiler, context) -> {
            for (String limit : new String[]{" LIMIT 30_000", " LIMIT -30_000", " LIMIT 100_000"}) {
                // an entry for each row and its place, and no column
                final long bytes = assertRows("SELECT " + NARROW + " FROM t ORDER BY k, id" + limit, 0, compiler, context);
                Assert.assertTrue(limit + ": " + bytes, bytes < ROWS * (long) NARROW_BYTES);
            }
        });
    }

    @Test
    public void testLowMemoryKeepsPlaces() throws Exception {
        assertOnTables((compiler, context) -> {
            assertCopies("SELECT " + NARROW + " FROM t ORDER BY k, id", compiler, context);
            assertCopies("SELECT " + NARROW + " FROM t WHERE a >= 0 OR a IS NULL ORDER BY k DESC, id", compiler, context);
            assertCopies("SELECT " + NARROW + " FROM t ORDER BY s, id DESC", compiler, context);
            // the columns that are wide or of any length stay in the table
            assertCopies("SELECT " + NARROW + ", v, e, l, r FROM t ORDER BY k, id", compiler, context);
            assertCopies("SELECT v, " + NARROW + ", l FROM t ORDER BY v, id", compiler, context);
        });
    }

    @Test
    public void testOrderedInputKeepsPlaces() throws Exception {
        assertOnTables((compiler, context) -> {
            for (String order : new String[]{"ts, id", "ts, id DESC", "ts DESC, id"}) {
                final long bytes = assertRows("SELECT " + NARROW + " FROM t ORDER BY " + order, 0, compiler, context);
                Assert.assertTrue(order + ": " + bytes, bytes < ROWS * (long) NARROW_BYTES);
            }
        });
    }

    @Test
    public void testProcessLimitKeepsPlaces() throws Exception {
        assertOnTables((compiler, context) -> {
            final String sql = "SELECT " + NARROW + " FROM t ORDER BY k, id";
            final long copied = assertRows(sql, 0, compiler, context);
            final long placed = assertRows(sql, LOW_LIMIT, compiler, context);
            Assert.assertTrue(copied + ", " + placed, copied - placed > ROWS * (long) (NARROW_BYTES - 16));
        });
    }

    @Test
    public void testWideColumnsKeepPlaces() throws Exception {
        assertOnTables((compiler, context) -> {
            // one narrow column costs as much to copy as to read back, and the others are texts
            final long bytes = assertRows("SELECT v, e, l, r FROM t ORDER BY v, e", 0, compiler, context);
            Assert.assertTrue("" + bytes, bytes < ROWS * 80L);
        });
    }

    @Test
    public void testToldKeysAvoidLateReadAndCoexistWithLocatedPayloads() throws Exception {
        assertOnTables((compiler, context) -> {
            // 1 LONG, 2 LONG, BY 2 LONG, INT + LONG, LONG + VARCHAR (told key + late wide payload),
            // composite keys mixing told + non-told, NULLS FIRST/LAST, ASC/DESC, Top-K / negative LIMIT,
            // plus cursor.toTop() re-reads over native, mixed, and all-Parquet partitions.
            final String[] queries = {
                    "SELECT id FROM t ORDER BY id",
                    "SELECT id FROM t ORDER BY id DESC",
                    "SELECT k FROM t ORDER BY k ASC NULLS FIRST",
                    "SELECT k FROM t ORDER BY k ASC NULLS LAST",
                    "SELECT k FROM t ORDER BY k DESC NULLS FIRST",
                    "SELECT k FROM t ORDER BY k DESC NULLS LAST",
                    "SELECT b, id FROM t ORDER BY b",
                    "SELECT b, id FROM t ORDER BY b DESC, id",
                    "SELECT k, id FROM t ORDER BY k, id DESC",
                    "SELECT id, k, b FROM t ORDER BY k, id",
                    "SELECT id, b, c FROM t ORDER BY id",
                    "SELECT id, b, d FROM t ORDER BY id",
                    "SELECT id, v FROM t ORDER BY id DESC",
                    "SELECT k, v, e, r FROM t ORDER BY k DESC NULLS FIRST, id",
                    "SELECT id, a, s FROM t ORDER BY id, a DESC",
                    "SELECT id, v FROM t ORDER BY id DESC LIMIT 25",
                    "SELECT id, v FROM t ORDER BY id ASC LIMIT -25",
                    "SELECT k, id, v FROM t ORDER BY k DESC NULLS LAST, id LIMIT 10, 40",
                    "SELECT g, v FROM t ORDER BY g DESC",
                    "SELECT l, v FROM t ORDER BY l ASC",
                    "SELECT a, v FROM t ORDER BY a DESC NULLS FIRST",
                    "SELECT s, id, v FROM t ORDER BY s, id",
            };
            for (String sql : queries) {
                final String expected = legacyRows(sql, compiler, context);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final StringSink sink = new StringSink();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), sink, false, false);
                        TestUtils.assertEquals(sql + " (pass 1)", expected, sink);
                        cursor.toTop();
                        sink.clear();
                        CursorPrinter.println(cursor, factory.getMetadata(), sink, false, false);
                        TestUtils.assertEquals(sql + " (toTop)", expected, sink);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }

            // Naming::Locator with a told LONG key and a late-read VARCHAR payload must not allocate a
            // StoredRows buffer (only the 16-byte sort entries), keeping sort memory well below a 3-column copy.
            final long toldPlusLate = assertRows("SELECT id, v FROM t ORDER BY id DESC", 0, compiler, context);
            final long toldOnly = assertRows("SELECT id FROM t ORDER BY id DESC", 0, compiler, context);
            Assert.assertTrue("told + located VARCHAR should use Naming::Locator without StoredRows: toldPlusLate="
                            + toldPlusLate + ", toldOnly=" + toldOnly,
                    toldPlusLate < ROWS * 48L && toldOnly < ROWS * 48L);

            // Cached factory re-execution toggling memory limit across the `hasRoomForTold` threshold
            // (4 MiB -> 4 MiB / 4 / 32 = 32_768 < ROWS = 40_000, flipping `isToldUsed` true -> false -> true).
            final String toggleSql = "SELECT id, v FROM t ORDER BY id DESC";
            final String toggleExpected = legacyRows(toggleSql, compiler, context);
            final QueryEngine prevEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(toggleSql, context).getRecordCursorFactory()) {
                final StringSink sink = new StringSink();
                for (long limit : new long[]{0, 4L << 20, 0}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    try {
                        sortedBytes(factory, sink, context);
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                    TestUtils.assertEquals(toggleSql + " limit=" + limit, toggleExpected, sink);
                }
            } finally {
                context.setQueryEngine(prevEngine);
            }
        });
    }

    @Test
    public void testFloatDoubleSpecialsAndTinyTables() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("sorted-scan-edge", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    // 1. FLOAT and DOUBLE special values (-0.0, +0.0, NaN, +/-Infinity) must keep exact bit patterns.
                    engine.execute(
                            """
                                    CREATE TABLE tf (
                                        id LONG,
                                        f FLOAT,
                                        d DOUBLE,
                                        v VARCHAR,
                                        ts TIMESTAMP
                                    ) TIMESTAMP(ts) PARTITION BY HOUR""",
                            context
                    );
                    // Write raw IEEE special values directly via TableWriter (SQL `1.0 / 0.0` evaluates to NaN).
                    final float[] floats = {
                            -0.0f, 0.0f, Float.NaN, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY,
                            -1.5f, 1.5f, Float.NaN, -0.0f, 0.0f
                    };
                    final double[] doubles = {
                            -0.0, 0.0, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY,
                            -1.5, 1.5, Double.NaN, -0.0, 0.0
                    };
                    final String[] labels = {
                            "neg_zero", "pos_zero", "null_val", "pos_inf", "neg_inf",
                            "neg_fin", "pos_fin", "nan_val", "neg_zero2", "pos_zero2"
                    };
                    final long[] timestamps = {
                            1_000_000L, 2_000_000L, 3_000_000L, 4_000_000L, 5_000_000L,
                            6_000_000L, 7_000_000L, 8_000_000L, 3_601_000_000L, 3_602_000_000L
                    };
                    try (TableWriter writer = engine.getWriter(engine.verifyTableName("tf"), "test")) {
                        for (int i = 0; i < floats.length; i++) {
                            final TableWriter.Row row = writer.newRow(timestamps[i]);
                            row.putLong(0, i + 1L);
                            row.putFloat(1, floats[i]);
                            row.putDouble(2, doubles[i]);
                            row.putVarchar(3, new Utf8String(labels[i]));
                            row.append();
                        }
                        writer.commit();
                    }
                    // Exact raw bit patterns inserted for each id (1..=10); -0.0 and +0.0 tie on the sort key,
                    // and NULL, NaN, +Infinity, and -Infinity share the null sort bucket, so FLOAT/DOUBLE
                    // must NOT be treated as told keys (they must read back exact bits from storage).
                    final int[] floatBitsById = new int[floats.length + 1];
                    final long[] doubleBitsById = new long[doubles.length + 1];
                    for (int i = 0; i < floats.length; i++) {
                        floatBitsById[i + 1] = Float.floatToRawIntBits(floats[i]);
                        doubleBitsById[i + 1] = Double.doubleToRawLongBits(doubles[i]);
                    }
                    final long[] ascIds = {3, 4, 5, 8, 6, 1, 2, 9, 10, 7};
                    final long[] descIds = {7, 1, 2, 9, 10, 6, 3, 4, 5, 8};

                    for (boolean parquet : new boolean[]{false, true}) {
                        if (parquet) {
                            engine.execute("ALTER TABLE tf CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                        }
                        for (String sql : new String[]{
                                "SELECT f, id, v FROM tf ORDER BY f ASC NULLS FIRST, id",
                                "SELECT f, id, v FROM tf ORDER BY f DESC NULLS LAST, id",
                                "SELECT d, id, v FROM tf ORDER BY d ASC NULLS FIRST, id",
                                "SELECT d, id, v FROM tf ORDER BY d DESC NULLS LAST, id",
                        }) {
                            final boolean isFloat = sql.startsWith("SELECT f");
                            final long[] expectedIds = sql.contains("ASC") ? ascIds : descIds;
                            final QueryEngine prev = context.getQueryEngine();
                            try {
                                context.setQueryEngine(QueryEngine.BATCH);
                                try (
                                        RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                                        RecordCursor cursor = factory.getCursor(context)
                                ) {
                                    final Record rec = cursor.getRecord();
                                    int row = 0;
                                    while (cursor.hasNext()) {
                                        final long id = rec.getLong(1);
                                        Assert.assertEquals(sql + " parquet=" + parquet + " id row=" + row, expectedIds[row], id);
                                        if (isFloat) {
                                            final float v = rec.getFloat(0);
                                            if (Float.isNaN(Float.intBitsToFloat(floatBitsById[(int) id]))) {
                                                Assert.assertTrue(sql + " expected NaN row=" + row, Float.isNaN(v));
                                            } else {
                                                Assert.assertEquals(sql + " parquet=" + parquet + " float bits row=" + row,
                                                        floatBitsById[(int) id], Float.floatToRawIntBits(v));
                                            }
                                        } else {
                                            final double v = rec.getDouble(0);
                                            if (Double.isNaN(Double.longBitsToDouble(doubleBitsById[(int) id]))) {
                                                Assert.assertTrue(sql + " expected NaN row=" + row, Double.isNaN(v));
                                            } else {
                                                Assert.assertEquals(sql + " parquet=" + parquet + " double bits row=" + row,
                                                        doubleBitsById[(int) id], Double.doubleToRawLongBits(v));
                                            }
                                        }
                                        row++;
                                    }
                                    Assert.assertEquals(sql + " row count", expectedIds.length, row);
                                }
                            } finally {
                                context.setQueryEngine(prev);
                            }
                        }
                    }
                    engine.execute("DROP TABLE tf", context);

                    // 2. Empty (0-row) and single-row tables on told-only and told + located VARCHAR queries.
                    for (int rows : new int[]{0, 1}) {
                        engine.execute("CREATE TABLE tiny (id LONG, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", context);
                        if (rows == 1) {
                            engine.execute("INSERT INTO tiny VALUES (42, 'solo', '1970-01-01T00:00:01.000000Z')", context);
                        }
                        for (String sql : new String[]{
                                "SELECT id, v FROM tiny ORDER BY id DESC",
                                "SELECT id FROM tiny ORDER BY id DESC",
                        }) {
                            final String expected = legacyRows(sql, compiler, context);
                            final QueryEngine prev = context.getQueryEngine();
                            context.setQueryEngine(QueryEngine.BATCH);
                            try (
                                    RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                                    RecordCursor cursor = factory.getCursor(context)
                            ) {
                                final StringSink sink = new StringSink();
                                CursorPrinter.println(cursor, factory.getMetadata(), sink, false, false);
                                TestUtils.assertEquals(sql + " rows=" + rows, expected, sink);
                                cursor.toTop();
                                sink.clear();
                                CursorPrinter.println(cursor, factory.getMetadata(), sink, false, false);
                                TestUtils.assertEquals(sql + " rows=" + rows + " (toTop)", expected, sink);
                            } finally {
                                context.setQueryEngine(prev);
                            }
                        }
                        engine.execute("DROP TABLE tiny", context);
                    }
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testIndexedSymbolParquetAndMixedScanTwice() throws Exception {
        // Exercises ScanRows.Fetch.open() with isIndexRows = true (BatchIndexFetch) over native, mixed native+Parquet,
        // and all-Parquet indexed symbol scans, executed twice from one compiled factory against LEGACY.
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        for (int workers : new int[]{1, 4}) {
            assertMemoryLeak(() -> TestUtils.execute(
                    new TestWorkerPool("sorted-scan-idx", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                    (engine, compiler, context) -> {
                        engine.getBatchTestHooks().setSmallDataShared(workers > 1);
                        for (String partitions : new String[]{"", "ts < '1970-01-01T02'", "ts >= 0"}) {
                            engine.execute(
                                    """
                                            CREATE TABLE ti AS (
                                                SELECT x id, (x % 97)::INT k, ('s' || x % 7)::SYMBOL s,
                                                    ('val-' || (x * 13) % 500)::VARCHAR v,
                                                    (x * 1_000_000)::TIMESTAMP ts
                                                FROM long_sequence(12_000)
                                            ), INDEX(s) TIMESTAMP(ts) PARTITION BY HOUR""",
                                    context
                            );
                            if (!partitions.isEmpty()) {
                                engine.execute("ALTER TABLE ti CONVERT PARTITION TO PARQUET WHERE " + partitions, context);
                            }
                            for (String sql : new String[]{
                                    "SELECT s, ts, id, k, v FROM ti WHERE ts IN '1970-01-01T00' ORDER BY s, ts",
                                    "SELECT s, ts, id, k, v FROM ti WHERE ts IN '1970-01-01T01' ORDER BY s DESC, ts DESC",
                                    "SELECT s, ts, id, k, v FROM ti WHERE s = 's3' ORDER BY ts DESC, k",
                                    "SELECT s, ts, id, k, v FROM ti WHERE s IN ('s1', 's5') ORDER BY ts DESC, id",
                            }) {
                                final String expected = legacyRows(sql, compiler, context);
                                final QueryEngine previousEngine = context.getQueryEngine();
                                context.setQueryEngine(QueryEngine.BATCH);
                                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                                    final StringSink actual = new StringSink();
                                    for (int i = 0; i < 2; i++) {
                                        actual.clear();
                                        try (RecordCursor cursor = factory.getCursor(context)) {
                                            CursorPrinter.println(cursor, factory.getMetadata(), actual, false, false);
                                        }
                                        TestUtils.assertEquals(sql + ", partitions=" + partitions + ", iter=" + i, expected, actual);
                                    }
                                } finally {
                                    context.setQueryEngine(previousEngine);
                                }
                            }
                            engine.execute("DROP TABLE ti", context);
                        }
                    },
                    configuration,
                    LOG
            ));
        }
    }

    /**
     * Expects the rows of LEGACY, whether the memory of the query is low or not, and more memory by the copies of the narrow
     * columns where it is not.
     */
    private static void assertCopies(String sql, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final String expected = legacyRows(sql, compiler, context);
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final StringSink sink = new StringSink();
            // the executions of one factory differ in what they copy
            for (int i = 0; i < 2; i++) {
                final long copied = sortedBytes(factory, sink, context);
                TestUtils.assertEquals(sql, expected, sink);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, LOW_LIMIT);
                final long placed;
                try {
                    placed = sortedBytes(factory, sink, context);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                TestUtils.assertEquals(sql, expected, sink);
                // the row that is copied may have the place of the row, too, and the room for the rows doubles
                Assert.assertTrue(sql + ": " + copied + ", " + placed, copied - placed > ROWS * (long) (NARROW_BYTES - 16));
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Runs {@code test} on native partitions, on Parquet ones and on both, with one worker and with several.
     */
    private static void assertOnTables(TableTest test) throws Exception {
        // tests ScanRows copy-vs-locate policy on mapped scans (explicit io mode always copies)
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        for (int workers : new int[]{1, 4}) {
            assertMemoryLeak(() -> TestUtils.execute(
                    new TestWorkerPool("sorted-scan", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                    (engine, compiler, context) -> {
                        // the drivers of an execution share few rows too
                        engine.getBatchTestHooks().setSmallDataShared(workers > 1);
                        for (String partitions : new String[]{"", "ts < '1970-01-01T05'", "ts >= 0"}) {
                            engine.execute(
                                    """
                                            CREATE TABLE t AS (
                                                SELECT x id, CASE WHEN x % 13 = 0 THEN NULL ELSE ((x * 7_919) % 9_973)::INT END k,
                                                    CASE WHEN x % 11 = 0 THEN NULL ELSE x / 8.0 END a, -x b, (x % 1_000)::SHORT c, (x * 1_000)::DATE d,
                                                    rnd_uuid4() g, ('s' || x % 17)::SYMBOL s, ('a longer text ' || (x * 31) % 40_009)::VARCHAR v,
                                                    CASE WHEN x % 5 = 0 THEN NULL ELSE 'text ' || x END e, rnd_long256() l, ARRAY[x::DOUBLE, x / 2.0] r,
                                                    (x * 1_000_000)::TIMESTAMP ts
                                                FROM long_sequence(40_000)
                                            ) TIMESTAMP(ts) PARTITION BY HOUR""",
                                    context
                            );
                            if (!partitions.isEmpty()) {
                                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE " + partitions, context);
                            }
                            test.run(compiler, context);
                            engine.execute("DROP TABLE t", context);
                        }
                    },
                    configuration,
                    LOG
            ));
        }
    }

    /**
     * Expects the rows of LEGACY, twice from one factory, and returns the most bytes that the sort held.
     * {@code processLimit}: what the process may take beside what it has, 0 for no limit.
     */
    private static long assertRows(String sql, long processLimit, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final String expected = legacyRows(sql, compiler, context);
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        long bytes = 0;
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final StringSink sink = new StringSink();
            for (int i = 0; i < 2; i++) {
                sink.clear();
                if (processLimit > 0) {
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + processLimit);
                }
                try {
                    bytes = Math.max(bytes, sortedBytes(factory, sink, context));
                } finally {
                    Unsafe.setRssMemLimit(0);
                }
                TestUtils.assertEquals(sql, expected, sink);
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
        return bytes;
    }

    private static String legacyRows(String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final StringSink sink = new StringSink();
        context.setQueryEngine(QueryEngine.LEGACY);
        try (
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink, false, false);
        }
        return sink.toString();
    }

    /**
     * Writes the rows of {@code factory} to {@code sink}, and returns the bytes that the sort has as it puts out the first one.
     */
    private static long sortedBytes(RecordCursorFactory factory, StringSink sink, SqlExecutionContext context) throws SqlException {
        sink.clear();
        final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TREE_CHAIN);
        try (RecordCursor cursor = factory.getCursor(context)) {
            Assert.assertTrue(cursor.hasNext());
            final long bytes = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TREE_CHAIN) - before;
            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
            while (cursor.hasNext()) {
                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
            }
            return bytes;
        }
    }

    @FunctionalInterface
    private interface TableTest {
        void run(SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
