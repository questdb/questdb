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

package io.questdb.test.griffin;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.mp.WorkerPool;
import io.questdb.std.DirectIntList;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Queries over Parquet partitions that decode large VARCHAR columns a window of rows at a time. Each query runs over
 * a Parquet table and over a native table with the same rows, which is the oracle, for window sizes from the smallest
 * one to whole row groups. A counting decoder proves which queries take windows.
 */
public class ParquetWindowDecodeTest extends AbstractCairoTest {
    // Aggregates and filters that read VARCHAR columns, over the table %s.
    private static final String[] WINDOW_QUERIES = {
            // count-only filters
            "SELECT count() FROM %s WHERE v LIKE '%%77%%'",
            "SELECT count() FROM %s WHERE v IS NULL",
            "SELECT count() FROM %s WHERE v = '' OR w ILIKE 'KEY-1%%'",
            "SELECT count() FROM %s WHERE v <> 'no such value' AND was_varchar > 5_000",
            // GROUP BY without keys
            "SELECT count(), count(v), max(length(v)), min(v), max(v), first(v), last(v), count_distinct(w), sum(l) FROM %s",
            "SELECT min(v), max(w), first(v), last(w), sum(l) FROM %s WHERE v LIKE '%%9%%'",
            "SELECT min(v), max(w) FROM %s WHERE v = 'no such value'",
            "SELECT sum(l), max(length(v)), min(w), avg(i) FROM %s",
            "SELECT sum(was_varchar), max(length(v)) FROM %s",
            "SELECT max(length(v)), sum(was_varchar) FROM %s WHERE v <> 'no such value'",
            // GROUP BY with keys: a VARCHAR column, an expression over one, a pair, a SYMBOL and an INT
            "SELECT v, count(), sum(l), min(w), first(w) FROM %s ORDER BY v",
            "SELECT w, count(), min(v), max(v), first(v), last(v) FROM %s WHERE v NOT LIKE '%%5%%' ORDER BY w",
            "SELECT left(v, 9) k, count(), max(w) FROM %s ORDER BY k",
            "SELECT upper(w) k, i, count(), max(v) FROM %s ORDER BY k, i",
            "SELECT s, count(), min(v), max(v), last(v), count_distinct(v) FROM %s ORDER BY s",
            "SELECT i, first(v), last(w) FROM %s WHERE v IS NOT NULL ORDER BY i",
            "SELECT w, count() c FROM %s ORDER BY c DESC, w LIMIT 7",
            "SELECT DISTINCT w FROM %s ORDER BY w",
            "SELECT ts, min(v), max(w), count() FROM %s SAMPLE BY 1h",
            // filters that keep strings, few and many rows
            "SELECT * FROM %s WHERE v LIKE '%%777%%'",
            "SELECT * FROM %s WHERE v LIKE '%%7%%'",
            "SELECT v, w, l FROM %s WHERE v <> '' AND l %% 3 = 0",
            "SELECT l, ts FROM %s WHERE w = 'key-11'",
            "SELECT w FROM %s WHERE v LIKE '%%77%%' AND i > 2",
            "SELECT v FROM %s WHERE v = 'no such value'",
            "SELECT v, s, a FROM %s WHERE v LIKE '%%77%%' ORDER BY l DESC",
            "SELECT count(), min(v) FROM (SELECT v FROM %s WHERE w LIKE 'key-2%%')",
            // a filter without a VARCHAR column in front of late materialized strings
            "SELECT * FROM %s WHERE i = 3 AND l %% 100 = 7",
            // LIMIT from both ends, with an offset, and over a descending scan
            "SELECT * FROM %s WHERE v LIKE '%%7%%' LIMIT 10",
            "SELECT * FROM %s WHERE v LIKE '%%7%%' LIMIT -10",
            "SELECT * FROM %s WHERE v LIKE '%%7%%' LIMIT 1_000, 1_020",
            "SELECT * FROM %s WHERE v LIKE '%%7%%' LIMIT -30, -20",
            "SELECT * FROM %s WHERE v LIKE '%%7%%' LIMIT 0",
            "SELECT * FROM %s WHERE v LIKE '%%7%%' ORDER BY ts DESC LIMIT 10",
            "SELECT * FROM %s WHERE v LIKE '%%7%%' ORDER BY ts DESC LIMIT -10",
            "SELECT * FROM %s WHERE v LIKE '%%7%%' LIMIT 1_000_000",
            "SELECT * FROM %s WHERE i <> 3 LIMIT 100",
            "SELECT * FROM %s WHERE i <> 3 LIMIT -100",
            // Top K, joins and set operations over a filter
            "SELECT v, l FROM %s WHERE w <> 'key-5' ORDER BY v, l LIMIT 10",
            "SELECT a.l, a.v, b.w FROM (SELECT l, v FROM %1$s WHERE v LIKE '%%777%%') a JOIN %1$s b ON a.l = b.l",
            "SELECT v FROM %1$s WHERE v LIKE '%%777%%' UNION ALL SELECT w FROM %1$s WHERE w = 'key-3'",
            // columns with a column top and with a type that changed after the conversion to Parquet
            "SELECT count(), count(added), min(added), max(added) FROM %s",
            "SELECT added, l FROM %s WHERE added LIKE '%%7%%'",
            "SELECT count(), min(was_varchar), max(was_varchar), sum(was_varchar) FROM %s WHERE v LIKE '%%7%%'",
            "SELECT was_varchar, v FROM %s WHERE was_varchar %% 100 = 7",
            "SELECT min(was_string), max(was_string), count(was_string) FROM %s",
            "SELECT was_string, count() FROM %s WHERE was_string LIKE '%%7%%' ORDER BY was_string",
    };
    // Calls that opened a row group, and calls that continued one.
    private final AtomicLong openCalls = new AtomicLong();
    private final AtomicLong windowCalls = new AtomicLong();

    @Before
    public void setUp() {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 3_000);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 500);
        super.setUp();
    }

    @Test
    public void testCloseCursorEarly() throws Exception {
        // workers stop in the middle of a row group, and the next cursor of the factory starts over
        setProperty(PropertyKey.CAIRO_SQL_PARQUET_DECODE_WINDOW_SIZE, 1);
        assertMemoryLeak(() -> TestUtils.execute(
                new WorkerPool(() -> 4),
                (engine, compiler, ctx) -> {
                    createTables(engine, ctx);
                    try (RecordCursorFactory factory = compiler.compile("SELECT v, l FROM pq WHERE v LIKE '%7%'", ctx).getRecordCursorFactory()) {
                        for (int i = 0; i < 20; i++) {
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                for (int j = 0; j < i; j++) {
                                    Assert.assertTrue(cursor.hasNext());
                                }
                            }
                        }
                    }
                    TestUtils.assertSqlCursors(compiler, ctx, "SELECT v, l FROM nt WHERE v LIKE '%7%'", "SELECT v, l FROM pq WHERE v LIKE '%7%'", LOG);
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testCorruptPage() throws Exception {
        // the windows before the corrupt part of a page decode, the query reports the error of the one that reaches it,
        // and the same factory works again once the file is intact
        setProperty(PropertyKey.CAIRO_SQL_PARQUET_DECODE_WINDOW_SIZE, 1);
        final String[] queries = {
                "SELECT count() FROM %s WHERE v LIKE '%%77%%'",
                "SELECT count(), max(v) FROM %s",
                "SELECT count(), max(v) FROM %s WHERE w <> 'key-1'",
                "SELECT v, count() FROM %s ORDER BY v",
                "SELECT w, max(v) FROM %s WHERE v <> 'a' ORDER BY w",
                "SELECT * FROM %s WHERE v LIKE '%%777%%'",
        };
        assertMemoryLeak(() -> TestUtils.execute(
                new WorkerPool(() -> 4),
                (engine, compiler, ctx) -> {
                    createTables(engine, ctx);
                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                        ctx.setJitMode(jitMode);
                        for (String query : queries) {
                            final String expected = String.format(query, "nt");
                            final String actual = String.format(query, "pq");
                            // v is the first column of the file
                            final byte[] intact = overwriteFirstParquetFile(engine, 30_000, new byte[1_000]);
                            openCalls.set(0);
                            windowCalls.set(0);
                            try (RecordCursorFactory factory = compiler.compile(actual, ctx).getRecordCursorFactory()) {
                                for (int i = 0; i < 2; i++) {
                                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                                        //noinspection StatementWithEmptyBody
                                        while (cursor.hasNext()) {
                                        }
                                        Assert.fail(actual);
                                    } catch (CairoException e) {
                                        TestUtils.assertContains(e.getFlyweightMessage(), "could not decompress LZ4_RAW page");
                                        TestUtils.assertContains(e.getFlyweightMessage(), "could not decode page for column \"v\" in row group 0");
                                    }
                                }
                                Assert.assertTrue("windows: " + windowCalls.get(), windowCalls.get() > openCalls.get());
                                overwriteFirstParquetFile(engine, 30_000, intact);
                                try (
                                        RecordCursorFactory expectedFactory = compiler.compile(expected, ctx).getRecordCursorFactory();
                                        RecordCursor expectedCursor = expectedFactory.getCursor(ctx);
                                        RecordCursor actualCursor = factory.getCursor(ctx)
                                ) {
                                    TestUtils.assertEquals(expectedCursor, expectedFactory.getMetadata(), actualCursor, factory.getMetadata(), false);
                                }
                            }
                        }
                    }
                },
                countingConfiguration(),
                LOG
        ));
    }

    @Test
    public void testMemoryLimit() throws Exception {
        // a query that hits the limit between two windows releases its memory, and the next one runs
        setProperty(PropertyKey.CAIRO_SQL_PARQUET_DECODE_WINDOW_SIZE, 1);
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 4 * 1024L);
        setProperty(PropertyKey.CAIRO_SQL_GROUPBY_ALLOCATOR_DEFAULT_CHUNK_SIZE, 4 * 1024L);
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 3 * 1024 * 1024L);
        assertMemoryLeak(() -> TestUtils.execute(
                new WorkerPool(() -> 4),
                (engine, compiler, ctx) -> {
                    createTables(engine, ctx);
                    for (int i = 0; i < 3; i++) {
                        try (
                                RecordCursorFactory factory = compiler.compile("SELECT v || l::VARCHAR k, count() FROM pq", ctx).getRecordCursorFactory();
                                RecordCursor cursor = factory.getCursor(ctx)
                        ) {
                            cursor.hasNext();
                            Assert.fail();
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        }
                        TestUtils.assertSqlCursors(compiler, ctx, "SELECT count(), max(v) FROM nt", "SELECT count(), max(v) FROM pq", LOG);
                    }
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testQueriesMatchNativeDefaultWindow() throws Exception {
        testQueriesMatchNative(-1, 4);
    }

    @Test
    public void testQueriesMatchNativeSmallestWindow() throws Exception {
        testQueriesMatchNative(1, 4);
    }

    @Test
    public void testQueriesMatchNativeSmallestWindowSingleThread() throws Exception {
        testQueriesMatchNative(1, 0);
    }

    @Test
    public void testQueriesMatchNativeSmallWindow() throws Exception {
        testQueriesMatchNative(50_000, 4);
    }

    @Test
    public void testQueriesMatchNativeWholeRowGroups() throws Exception {
        testQueriesMatchNative(0, 4);
    }

    @Test
    public void testWindowsPerQuery() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARQUET_DECODE_WINDOW_SIZE, 1);
        assertMemoryLeak(() -> TestUtils.execute(
                new WorkerPool(() -> 4),
                (engine, compiler, ctx) -> {
                    createTables(engine, ctx);
                    // 10_000, 12_000 and 10_000 rows, up to 3_000 of them in a row group and 64 in a window
                    final long rowGroups = 12;
                    final long windows = 2 * (3 * 47 + 16) + 4 * 47;
                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                        ctx.setJitMode(jitMode);
                        assertWindows(compiler, ctx, "SELECT count() FROM pq WHERE v LIKE '%77%'", rowGroups, windows);
                        assertWindows(compiler, ctx, "SELECT max(v) FROM pq", rowGroups, windows);
                        assertWindows(compiler, ctx, "SELECT w, count() FROM pq", rowGroups, windows);
                        // no VARCHAR column to decode in windows
                        assertWindows(compiler, ctx, "SELECT s, max(l + i) FROM pq", rowGroups, rowGroups);
                        // LIMIT stops the scan in the first windows
                        drain(compiler, ctx, "SELECT v FROM pq WHERE v LIKE '%7%' LIMIT 1");
                        Assert.assertTrue("windows: " + windowCalls.get(), windowCalls.get() < windows / 2);
                    }
                },
                countingConfiguration(),
                LOG
        ));
    }

    private static void createTables(CairoEngine engine, SqlExecutionContext ctx) throws SqlException {
        // 3 days of 10_000 rows become Parquet partitions, and the last day stays native. v is wide with many
        // distinct values, NULLs, empty and non-ASCII strings, and w has few distinct values.
        engine.execute(
                """
                        CREATE TABLE nt AS (
                            SELECT
                                CASE
                                    WHEN x % 13 = 0 THEN NULL
                                    WHEN x % 17 = 0 THEN ''
                                    WHEN x % 19 = 0 THEN 'pr\u00edli\u0161 ' || (x % 1_000) || ' \ud83e\udd80'
                                    ELSE 'https://questdb.io/' || (x * 7_919 % 5_003) || rpad('/', (x % 400)::INT, 'path')
                                END::VARCHAR v,
                                CASE WHEN x % 23 = 0 THEN NULL ELSE 'key-' || (x % 37) END::VARCHAR w,
                                x l,
                                (x % 5)::INT i,
                                ('s' || (x % 3))::SYMBOL s,
                                CASE WHEN x % 11 = 0 THEN NULL ELSE x END::VARCHAR was_varchar,
                                CASE WHEN x % 11 = 0 THEN NULL ELSE 'string ' || (x % 777) END::STRING was_string,
                                ARRAY[x::DOUBLE, 1] a,
                                timestamp_sequence('2024-01-01', 8_640_000) ts
                            FROM long_sequence(31_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """,
                ctx
        );
        engine.execute("ALTER TABLE nt ADD COLUMN added VARCHAR", ctx);
        engine.execute(
                """
                        INSERT INTO nt
                        SELECT 'late ' || x, 'key-' || x, x, (x % 5)::INT, 's0', x::VARCHAR, 'string ' || x, ARRAY[1.0, 2.0],
                            timestamp_sequence('2024-01-02T23:59:00', 1_000), 'added ' || x
                        FROM long_sequence(2_000)
                        """,
                ctx
        );
        engine.execute("CREATE TABLE pq AS (SELECT * FROM nt WHERE ts < '2024-01-01') TIMESTAMP(ts) PARTITION BY DAY", ctx);
        // The same column top as in nt.
        engine.execute("ALTER TABLE pq DROP COLUMN added", ctx);
        engine.execute("INSERT INTO pq SELECT v, w, l, i, s, was_varchar, was_string, a, ts FROM nt WHERE added IS NULL", ctx);
        engine.execute("ALTER TABLE pq ADD COLUMN added VARCHAR", ctx);
        engine.execute("INSERT INTO pq SELECT v, w, l, i, s, was_varchar, was_string, a, ts, added FROM nt WHERE added IS NOT NULL", ctx);
        engine.execute("ALTER TABLE pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-04'", ctx);
        for (String table : new String[]{"nt", "pq"}) {
            engine.execute("ALTER TABLE " + table + " ALTER COLUMN was_varchar TYPE LONG", ctx);
            engine.execute("ALTER TABLE " + table + " ALTER COLUMN was_string TYPE VARCHAR", ctx);
        }
    }

    /**
     * Writes the bytes into the file of the first Parquet partition of pq and returns the ones that were there.
     */
    private static byte[] overwriteFirstParquetFile(CairoEngine engine, long offset, byte[] bytes) throws IOException {
        final TableToken token = engine.verifyTableName("pq");
        try (Path path = new Path(); TableReader reader = engine.getReader(token)) {
            path.of(engine.getConfiguration().getDbRoot()).concat(token);
            TableUtils.setPathForParquetPartition(
                    path,
                    ColumnType.TIMESTAMP,
                    PartitionBy.DAY,
                    reader.getTxFile().getPartitionTimestampByIndex(0),
                    reader.getTxFile().getPartitionNameTxn(0)
            );
            try (RandomAccessFile file = new RandomAccessFile(path.toString(), "rw")) {
                final byte[] previous = new byte[bytes.length];
                file.seek(offset);
                file.readFully(previous);
                file.seek(offset);
                file.write(bytes);
                return previous;
            }
        }
    }

    private void assertWindows(SqlCompiler compiler, SqlExecutionContext ctx, String sql, long expectedOpenCalls, long expectedWindowCalls) throws SqlException {
        drain(compiler, ctx, sql);
        Assert.assertEquals(sql, expectedOpenCalls, openCalls.get());
        Assert.assertEquals(sql, expectedWindowCalls, windowCalls.get());
    }

    private CairoConfiguration countingConfiguration() {
        return new CairoConfigurationWrapper(configuration) {
            @Override
            public ParquetPartitionDecoder newParquetPartitionDecoder() {
                return new ParquetPartitionDecoder() {
                    @Override
                    public int decodeRowGroupWindow(RowGroupBuffers rowGroupBuffers, DirectIntList columns, int rowGroupIndex, int rowLo, int rowHi, int windowLo, int windowSize) {
                        if (windowLo == rowLo) {
                            openCalls.incrementAndGet();
                        }
                        windowCalls.incrementAndGet();
                        return super.decodeRowGroupWindow(rowGroupBuffers, columns, rowGroupIndex, rowLo, rowHi, windowLo, windowSize);
                    }
                };
            }
        };
    }

    private void drain(SqlCompiler compiler, SqlExecutionContext ctx, String sql) throws SqlException {
        openCalls.set(0);
        windowCalls.set(0);
        try (
                RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(ctx)
        ) {
            //noinspection StatementWithEmptyBody
            while (cursor.hasNext()) {
            }
        }
    }

    private void testQueriesMatchNative(int windowSize, int workerCount) throws Exception {
        if (windowSize > -1) {
            setProperty(PropertyKey.CAIRO_SQL_PARQUET_DECODE_WINDOW_SIZE, windowSize);
        }
        assertMemoryLeak(() -> TestUtils.execute(
                workerCount > 0 ? new WorkerPool(() -> workerCount) : null,
                (engine, compiler, ctx) -> {
                    createTables(engine, ctx);
                    assertQuery("SELECT isParquet, count() FROM table_partitions('pq') ORDER BY 1")
                            .noLeakCheck()
                            .withEngine(engine)
                            .withCompiler(compiler)
                            .withContext(ctx)
                            .expectSize()
                            .returns("isParquet\tcount\nfalse\t1\ntrue\t3\n");
                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                        ctx.setJitMode(jitMode);
                        for (String query : WINDOW_QUERIES) {
                            final String expected = String.format(query, "nt");
                            final String actual = String.format(query, "pq");
                            try {
                                TestUtils.assertSqlCursors(compiler, ctx, expected, actual, LOG);
                                // a factory reuses its frame memory pools
                                try (
                                        RecordCursorFactory expectedFactory = compiler.compile(expected, ctx).getRecordCursorFactory();
                                        RecordCursorFactory actualFactory = compiler.compile(actual, ctx).getRecordCursorFactory()
                                ) {
                                    for (int i = 0; i < 2; i++) {
                                        try (
                                                RecordCursor expectedCursor = expectedFactory.getCursor(ctx);
                                                RecordCursor actualCursor = actualFactory.getCursor(ctx)
                                        ) {
                                            TestUtils.assertEquals(expectedCursor, expectedFactory.getMetadata(), actualCursor, actualFactory.getMetadata(), false);
                                        }
                                    }
                                }
                            } catch (Throwable th) {
                                throw new AssertionError("windowSize=" + windowSize + ", jitMode=" + jitMode + ", query=" + actual, th);
                            }
                        }
                    }
                },
                windowSize == 0 ? countingConfiguration() : configuration,
                LOG
        ));
        if (windowSize == 0) {
            Assert.assertEquals(0, windowCalls.get());
        }
    }
}
