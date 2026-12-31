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
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Long256;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.Uuid;
import io.questdb.std.datetime.millitime.DateFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;

/**
 * A sort of all rows of a scan copies their narrow columns where these are several, as it would otherwise read each value
 * back from another place of the table, and keeps the places of the rows alone under a LIMIT and where the memory is short.
 * An independent Java sort over the table rows is the reference, and the memory of the sort tells what it kept.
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
        assertOnTables((compiler, context, snapshot) -> {
            for (String limit : new String[]{" LIMIT 30_000", " LIMIT -30_000", " LIMIT 100_000"}) {
                // an entry for each row and its place, and no column
                final long bytes = assertRows("SELECT " + NARROW + " FROM t ORDER BY k, id" + limit, 0, compiler, context, snapshot);
                Assert.assertTrue(limit + ": " + bytes, bytes < ROWS * (long) NARROW_BYTES);
            }
        });
    }

    @Test
    public void testLowMemoryKeepsPlaces() throws Exception {
        assertOnTables((compiler, context, snapshot) -> {
            assertCopies("SELECT " + NARROW + " FROM t ORDER BY k, id", compiler, context, snapshot);
            assertCopies("SELECT " + NARROW + " FROM t WHERE a >= 0 OR a IS NULL ORDER BY k DESC, id", compiler, context, snapshot);
            assertCopies("SELECT " + NARROW + " FROM t ORDER BY s, id DESC", compiler, context, snapshot);
            // the columns that are wide or of any length stay in the table
            assertCopies("SELECT " + NARROW + ", v, e, l, r FROM t ORDER BY k, id", compiler, context, snapshot);
            assertCopies("SELECT v, " + NARROW + ", l FROM t ORDER BY v, id", compiler, context, snapshot);
        });
    }

    @Test
    public void testOrderedInputKeepsPlaces() throws Exception {
        assertOnTables((compiler, context, snapshot) -> {
            for (String order : new String[]{"ts, id", "ts, id DESC", "ts DESC, id"}) {
                final long bytes = assertRows("SELECT " + NARROW + " FROM t ORDER BY " + order, 0, compiler, context, snapshot);
                Assert.assertTrue(order + ": " + bytes, bytes < ROWS * (long) NARROW_BYTES);
            }
        });
    }

    @Test
    public void testProcessLimitKeepsPlaces() throws Exception {
        assertOnTables((compiler, context, snapshot) -> {
            final String sql = "SELECT " + NARROW + " FROM t ORDER BY k, id";
            final long copied = assertRows(sql, 0, compiler, context, snapshot);
            final long placed = assertRows(sql, LOW_LIMIT, compiler, context, snapshot);
            Assert.assertTrue(copied + ", " + placed, copied - placed > ROWS * (long) (NARROW_BYTES - 16));
        });
    }

    @Test
    public void testWideColumnsKeepPlaces() throws Exception {
        assertOnTables((compiler, context, snapshot) -> {
            // one narrow column costs as much to copy as to read back, and the others are texts
            final long bytes = assertRows("SELECT v, e, l, r FROM t ORDER BY v, e", 0, compiler, context, snapshot);
            Assert.assertTrue("" + bytes, bytes < ROWS * 80L);
        });
    }

    @Test
    public void testToldKeysAvoidLateReadAndCoexistWithLocatedPayloads() throws Exception {
        assertOnTables((compiler, context, snapshot) -> {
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
                final String expected = snapshot.expected(sql);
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
            final long toldPlusLate = assertRows("SELECT id, v FROM t ORDER BY id DESC", 0, compiler, context, snapshot);
            final long toldOnly = assertRows("SELECT id FROM t ORDER BY id DESC", 0, compiler, context, snapshot);
            Assert.assertTrue("told + located VARCHAR should use Naming::Locator without StoredRows: toldPlusLate="
                            + toldPlusLate + ", toldOnly=" + toldOnly,
                    toldPlusLate < ROWS * 48L && toldOnly < ROWS * 48L);

            // Cached factory re-execution toggling memory limit across the `hasRoomForTold` threshold
            // (4 MiB -> 4 MiB / 4 / 32 = 32_768 < ROWS = 40_000, flipping `isToldUsed` true -> false -> true).
            final String toggleSql = "SELECT id, v FROM t ORDER BY id DESC";
            final String toggleExpected = snapshot.expected(toggleSql);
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
                        for (String[] qe : new String[][]{
                                {"SELECT id, v FROM tiny ORDER BY id DESC", rows == 0 ? "" : "42\tsolo\n"},
                                {"SELECT id FROM tiny ORDER BY id DESC", rows == 0 ? "" : "42\n"},
                        }) {
                            final String sql = qe[0];
                            final String expected = qe[1];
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
        // and all-Parquet indexed symbol scans, executed twice from one compiled factory against an independent Java reference.
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        final String[][] queryExpectations = buildIndexedSymbolExpectations();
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
                            for (String[] qe : queryExpectations) {
                                final String sql = qe[0];
                                final String expected = qe[1];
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
     * Expects the reference rows, whether the memory of the query is low or not, and more memory by the copies of the narrow
     * columns where it is not.
     */
    private static void assertCopies(String sql, SqlCompiler compiler, SqlExecutionContext context, TableSnapshot snapshot) throws Exception {
        final String expected = snapshot.expected(sql);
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
                            final TableSnapshot snapshot = TableSnapshot.capture(compiler, context);
                            if (!partitions.isEmpty()) {
                                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE " + partitions, context);
                            }
                            test.run(compiler, context, snapshot);
                            engine.execute("DROP TABLE t", context);
                        }
                    },
                    configuration,
                    LOG
            ));
        }
    }

    /**
     * Expects the reference rows, twice from one factory, and returns the most bytes that the sort held.
     * {@code processLimit}: what the process may take beside what it has, 0 for no limit.
     */
    private static long assertRows(String sql, long processLimit, SqlCompiler compiler, SqlExecutionContext context, TableSnapshot snapshot) throws Exception {
        final String expected = snapshot.expected(sql);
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

    private static String[][] buildIndexedSymbolExpectations() {
        final List<Integer> hour0 = new ArrayList<>();
        final List<Integer> hour1 = new ArrayList<>();
        final List<Integer> s3 = new ArrayList<>();
        final List<Integer> s1s5 = new ArrayList<>();
        for (int x = 1; x <= 12_000; x++) {
            final long ts = x * 1_000_000L;
            if (ts < 3_600_000_000L) {
                hour0.add(x);
            } else if (ts < 7_200_000_000L) {
                hour1.add(x);
            }
            final int sm = x % 7;
            if (sm == 3) {
                s3.add(x);
            }
            if (sm == 1 || sm == 5) {
                s1s5.add(x);
            }
        }
        hour0.sort(Comparator.<Integer, String>comparing(x -> "s" + (x % 7)).thenComparingLong(x -> x * 1_000_000L));
        hour1.sort(Comparator.<Integer, String>comparing(x -> "s" + (x % 7)).reversed().thenComparing(Comparator.comparingLong((Integer x) -> x * 1_000_000L).reversed()));
        s3.sort(Comparator.comparingLong((Integer x) -> x * 1_000_000L).reversed());
        s1s5.sort(Comparator.comparingLong((Integer x) -> x * 1_000_000L).reversed());
        return new String[][]{
                {"SELECT s, ts, id, k, v FROM ti WHERE ts IN '1970-01-01T00' ORDER BY s, ts", formatTiRows(hour0)},
                {"SELECT s, ts, id, k, v FROM ti WHERE ts IN '1970-01-01T01' ORDER BY s DESC, ts DESC", formatTiRows(hour1)},
                {"SELECT s, ts, id, k, v FROM ti WHERE s = 's3' ORDER BY ts DESC, k", formatTiRows(s3)},
                {"SELECT s, ts, id, k, v FROM ti WHERE s IN ('s1', 's5') ORDER BY ts DESC, id", formatTiRows(s1s5)},
        };
    }

    private static String formatTiRows(List<Integer> ids) {
        final StringSink sink = new StringSink();
        for (int x : ids) {
            sink.put('s').put(x % 7).put('\t');
            MicrosTimestampDriver.INSTANCE.append(sink, x * 1_000_000L);
            sink.put('\t').put(x).put('\t').put(x % 97).put("\tval-").put((x * 13) % 500).put('\n');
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

    private static final class TableSnapshot {
        private final long[] gLo = new long[ROWS];
        private final long[] gHi = new long[ROWS];
        private final String[] gStr = new String[ROWS];
        private final long[] l0 = new long[ROWS];
        private final long[] l1 = new long[ROWS];
        private final long[] l2 = new long[ROWS];
        private final long[] l3 = new long[ROWS];
        private final String[] lStr = new String[ROWS];

        static TableSnapshot capture(SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
            final TableSnapshot snap = new TableSnapshot();
            final QueryEngine prev = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory factory = compiler.compile("SELECT id, g, l FROM t", context).getRecordCursorFactory();
                    RecordCursor cursor = factory.getCursor(context)
            ) {
                final Record rec = cursor.getRecord();
                final StringSink tmp = new StringSink();
                int idx = 0;
                while (cursor.hasNext()) {
                    Assert.assertEquals(idx + 1L, rec.getLong(0));
                    snap.gLo[idx] = rec.getLong128Lo(1);
                    snap.gHi[idx] = rec.getLong128Hi(1);
                    tmp.clear();
                    CursorPrinter.printColumn(rec, factory.getMetadata(), 1, tmp, false);
                    snap.gStr[idx] = tmp.toString();

                    final Long256 lv = rec.getLong256A(2);
                    snap.l0[idx] = lv.getLong0();
                    snap.l1[idx] = lv.getLong1();
                    snap.l2[idx] = lv.getLong2();
                    snap.l3[idx] = lv.getLong3();
                    tmp.clear();
                    CursorPrinter.printColumn(rec, factory.getMetadata(), 2, tmp, false);
                    snap.lStr[idx] = tmp.toString();
                    idx++;
                }
                Assert.assertEquals(ROWS, idx);
            } finally {
                context.setQueryEngine(prev);
            }
            return snap;
        }

        String expected(String sql) {
            final int fromPos = sql.indexOf(" FROM t");
            final String[] cols = sql.substring("SELECT ".length(), fromPos).split("\\s*,\\s*");
            final int orderPos = sql.indexOf(" ORDER BY ", fromPos);
            final int limitPos = sql.indexOf(" LIMIT ", orderPos);
            final String orderClause = limitPos >= 0
                    ? sql.substring(orderPos + " ORDER BY ".length(), limitPos)
                    : sql.substring(orderPos + " ORDER BY ".length());
            final String[] orderSpecs = orderClause.split("\\s*,\\s*");
            final KeySpec[] keys = new KeySpec[orderSpecs.length];
            for (int i = 0; i < orderSpecs.length; i++) {
                final String spec = orderSpecs[i].trim();
                final String[] parts = spec.split("\\s+");
                final String col = parts[0];
                boolean isDesc = false;
                boolean hasNullsOrder = false;
                boolean isNullsFirst = true;
                for (int p = 1; p < parts.length; p++) {
                    if ("DESC".equalsIgnoreCase(parts[p])) {
                        isDesc = true;
                    } else if ("NULLS".equalsIgnoreCase(parts[p]) && p + 1 < parts.length) {
                        hasNullsOrder = true;
                        isNullsFirst = "FIRST".equalsIgnoreCase(parts[p + 1]);
                        p++;
                    }
                }
                if (!hasNullsOrder) {
                    isNullsFirst = !isDesc;
                }
                keys[i] = new KeySpec(col, isDesc, isNullsFirst);
            }

            final Integer[] order = new Integer[ROWS];
            for (int i = 0; i < ROWS; i++) {
                order[i] = i;
            }
            Arrays.sort(order, (ia, ib) -> {
                final int a = ia;
                final int b = ib;
                for (KeySpec key : keys) {
                    final int cmp = compareCol(key, a, b);
                    if (cmp != 0) {
                        return cmp;
                    }
                }
                return 0;
            });

            int lo = 0;
            int hi = ROWS;
            if (limitPos >= 0) {
                final String limitClause = sql.substring(limitPos + " LIMIT ".length()).trim().replace("_", "");
                if (limitClause.contains(",")) {
                    final String[] bounds = limitClause.split("\\s*,\\s*");
                    lo = Math.min(ROWS, Integer.parseInt(bounds[0]));
                    hi = Math.min(ROWS, Integer.parseInt(bounds[1]));
                } else {
                    final int lim = Integer.parseInt(limitClause);
                    if (lim >= 0) {
                        hi = Math.min(ROWS, lim);
                    } else {
                        lo = Math.max(0, ROWS + lim);
                    }
                }
            }

            final StringSink sink = new StringSink();
            for (int p = lo; p < hi; p++) {
                final int idx = order[p];
                for (int c = 0; c < cols.length; c++) {
                    if (c > 0) {
                        sink.put('\t');
                    }
                    appendCol(sink, cols[c], idx);
                }
                sink.put('\n');
            }
            return sink.toString();
        }

        private void appendCol(StringSink sink, String col, int idx) {
            final long x = idx + 1L;
            switch (col) {
                case "id" -> sink.put(x);
                case "k" -> sink.put(kOf(x));
                case "a" -> {
                    final double v = aOf(x);
                    if (Numbers.isFinite(v)) {
                        sink.put(v);
                    } else {
                        sink.put("null");
                    }
                }
                case "b" -> sink.put(-x);
                case "c" -> sink.put((short) (x % 1_000));
                case "d" -> DateFormatUtils.appendDateTime(sink, x * 1_000L);
                case "g" -> sink.put(gStr[idx]);
                case "s" -> sink.put('s').put(x % 17);
                case "v" -> sink.put("a longer text ").put((x * 31L) % 40_009L);
                case "e" -> {
                    if (x % 5 != 0) {
                        sink.put("text ").put(x);
                    }
                }
                case "l" -> sink.put(lStr[idx]);
                case "r" -> sink.put('[').put((double) x).put(',').put(x / 2.0).put(']');
                case "ts" -> MicrosTimestampDriver.INSTANCE.append(sink, x * 1_000_000L);
                default -> throw new IllegalArgumentException("column=" + col);
            }
        }

        private int compareCol(KeySpec key, int ia, int ib) {
            final long xa = ia + 1L;
            final long xb = ib + 1L;
            final boolean nullA;
            final boolean nullB;
            final int cmp;
            switch (key.col) {
                case "id" -> {
                    nullA = false;
                    nullB = false;
                    cmp = Long.compare(xa, xb);
                }
                case "b" -> {
                    nullA = false;
                    nullB = false;
                    cmp = Long.compare(-xa, -xb);
                }
                case "ts" -> {
                    nullA = false;
                    nullB = false;
                    cmp = Long.compare(xa * 1_000_000L, xb * 1_000_000L);
                }
                case "k" -> {
                    final int ka = kOf(xa);
                    final int kb = kOf(xb);
                    nullA = ka == Numbers.INT_NULL;
                    nullB = kb == Numbers.INT_NULL;
                    cmp = (!nullA && !nullB) ? Integer.compare(ka, kb) : 0;
                }
                case "a" -> {
                    final double da = aOf(xa);
                    final double db = aOf(xb);
                    nullA = !Numbers.isFinite(da);
                    nullB = !Numbers.isFinite(db);
                    cmp = (!nullA && !nullB) ? Double.compare(da, db) : 0;
                }
                case "s" -> {
                    nullA = false;
                    nullB = false;
                    cmp = ("s" + (xa % 17)).compareTo("s" + (xb % 17));
                }
                case "v" -> {
                    nullA = false;
                    nullB = false;
                    cmp = ("a longer text " + ((xa * 31L) % 40_009L)).compareTo("a longer text " + ((xb * 31L) % 40_009L));
                }
                case "e" -> {
                    nullA = xa % 5 == 0;
                    nullB = xb % 5 == 0;
                    cmp = (!nullA && !nullB) ? ("text " + xa).compareTo("text " + xb) : 0;
                }
                case "g" -> {
                    nullA = Uuid.isNull(gLo[ia], gHi[ia]);
                    nullB = Uuid.isNull(gLo[ib], gHi[ib]);
                    if (!nullA && !nullB) {
                        final int hiCmp = Long.compareUnsigned(gHi[ia], gHi[ib]);
                        cmp = hiCmp != 0 ? hiCmp : Long.compareUnsigned(gLo[ia], gLo[ib]);
                    } else {
                        cmp = 0;
                    }
                }
                case "l" -> {
                    nullA = l0[ia] == Numbers.LONG_NULL && l1[ia] == Numbers.LONG_NULL && l2[ia] == Numbers.LONG_NULL && l3[ia] == Numbers.LONG_NULL;
                    nullB = l0[ib] == Numbers.LONG_NULL && l1[ib] == Numbers.LONG_NULL && l2[ib] == Numbers.LONG_NULL && l3[ib] == Numbers.LONG_NULL;
                    if (!nullA && !nullB) {
                        int c = Long.compareUnsigned(l3[ia], l3[ib]);
                        if (c == 0) {
                            c = Long.compareUnsigned(l2[ia], l2[ib]);
                        }
                        if (c == 0) {
                            c = Long.compareUnsigned(l1[ia], l1[ib]);
                        }
                        if (c == 0) {
                            c = Long.compareUnsigned(l0[ia], l0[ib]);
                        }
                        cmp = c;
                    } else {
                        cmp = 0;
                    }
                }
                default -> throw new IllegalArgumentException("sort col=" + key.col);
            }
            if (nullA || nullB) {
                if (nullA && nullB) {
                    return 0;
                }
                final int nullFirst = nullA ? -1 : 1;
                return key.isNullsFirst ? nullFirst : -nullFirst;
            }
            return key.isDesc ? -cmp : cmp;
        }

        private static double aOf(long x) {
            return x % 11 == 0 ? Double.NaN : x / 8.0;
        }

        private static int kOf(long x) {
            return x % 13 == 0 ? Numbers.INT_NULL : (int) ((x * 7_919L) % 9_973L);
        }

        private record KeySpec(String col, boolean isDesc, boolean isNullsFirst) {
        }
    }

    @FunctionalInterface
    private interface TableTest {
        void run(SqlCompiler compiler, SqlExecutionContext context, TableSnapshot snapshot) throws Exception;
    }
}
