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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TxWriter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.PlanAnalysis.Metric;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Decimals;
import io.questdb.std.DirectIntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The batch engine's scan of mapped frames keeps the addresses of the frame of the morsel it reads and no other: the
 * batches of a morsel that outlive it, which an ordered gather queues or a consumer keeps, read their own frame while
 * the scan claims the frames after it. The storages of its Parquet frames decode them through decoders of their own, on
 * every path a morsel decodes, whose decodes the columns converted since a frame became Parquet tell apart, and whose
 * failures leave no memory behind.
 * <p>
 * The tests of Parquet frames compare the batch engine over Parquet table {@code t} with its native twin
 * {@code t_native}: the same rows and the same changes, its lazy conversions converted on disk by the native ALTER,
 * alongside explicit Java-computed aggregates so a bug in both storage paths cannot hide.
 */
public class MorselSourceFrameTest extends AbstractCairoTest {
    // the Parquet days of the table of createExpiringTable()
    private static final String[] EXPIRING_DAYS = {"1970-01-01", "1970-01-02"};
    // per remote day of the table of createExpiringTable(), the count, sum(x) and max(v) of the rows of its other days,
    // and of their rows of 'a'
    private static final String[][] EXPIRING_LOCAL_ROWS = {
            {
                    "count\tsum\tmax\n1560\t3463980\tv3000\n",
                    "count\tsum\tmax\n195\t433680\tv3000\n"
            },
            {
                    "count\tsum\tmax\n1560\t1390380\tv999\n",
                    "count\tsum\tmax\n195\t174480\tv992\n"
            }
    };
    // what a query held when its memory limit refused an allocation, and the allocation
    private static final Pattern LIMIT_EXCEEDED = Pattern.compile("query memory limit exceeded \\[.*used=(\\d+), size=(\\d+)");
    // windows that the default budget sizes, and windows of a batch under a small memory limit
    private static final long[] LIMITS = {0, 4L << 20};
    private static final String NATIVE = "t_native";
    private static final String PARQUET = "t";
    // the placeholder of the table name in the statements and queries the twins share
    private static final String TABLE = "{t}";

    @Override
    @Before
    public void setUp() {
        super.setUp();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
    }

    @Test
    public void testConvertedColumnsOfEqualParquetWindows() throws Exception {
        // row groups of 32_768 rows; every 8th row is 'a', so an index read of 'a' decodes the 4_096 rows a frame selects
        // in two packed windows of a batch each, the key filter of 'b' selects the rows of windows of equal size, and so
        // does a filter of every third row
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 32_768);
        final String[] queries = {
                "SELECT count(), sum(length(i)), max(i), sum(v), min(v) FROM {t} WHERE s = 'a'",
                "SELECT count(), sum(length(i)), max(i), sum(v), min(v) FROM {t}",
                "SELECT count(), sum(length(i)), max(i), sum(v), min(v) FROM {t} WHERE x % 3 = 0",
                "SELECT count(), sum(length(i)), max(i), sum(v), min(v) FROM {t} WHERE rnd_double() < 2",
                "SELECT x, i, v FROM {t} WHERE s = 'a'",
                "SELECT x, i, v FROM {t} WHERE s = 'a' ORDER BY ts DESC",
                "SELECT x, i, v FROM {t} WHERE s = 'b'",
                "SELECT x, i, v FROM {t} WHERE x % 3 = 0"
        };
        runSerialAndParallel((engine, compiler, context) -> {
            // i and v change type after their day becomes Parquet, whose file keeps i an INT and v a VARCHAR
            createTwins(engine, context, """
                    CREATE TABLE {t} AS (
                        SELECT x, x::INT i, (x % 1_000)::VARCHAR v, CASE WHEN x % 8 = 0 THEN 'a' ELSE 'b' END::SYMBOL s,
                            timestamp_sequence('1970-01-01', 1_000_000) ts
                        FROM long_sequence(65_536)
                    ), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY""");
            executeBoth(engine, context, "INSERT INTO {t} (x, s, ts) VALUES (0, 'b', '1970-01-02')");
            convertDay(engine, context, "1970-01-01");
            executeBoth(engine, context, "ALTER TABLE {t} ALTER COLUMN i TYPE VARCHAR");
            executeBoth(engine, context, "ALTER TABLE {t} ALTER COLUMN v TYPE INT");
            assertParquetMatchesNative(engine, compiler, context, LIMITS, queries);
            assertBatchReturns(engine, context, queries[0].replace(TABLE, PARQUET), expectedConvertedAgg(0));
            assertBatchReturns(engine, context, queries[1].replace(TABLE, PARQUET), expectedConvertedAgg(1));
            assertBatchReturns(engine, context, queries[2].replace(TABLE, PARQUET), expectedConvertedAgg(2));
        });
    }

    @Test
    public void testDecodeFailuresReleaseTheirStorage() throws Exception {
        // row groups of 4_096 rows; one value of 600_000 bytes, more than a query limit of 512 KiB lets a decode take,
        // in the third frame of the Parquet day, where every path that decodes its row reads it
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4_096);
        final String[] queries = {
                // windows of the frame's rows
                "SELECT x, v FROM {t}",
                // windows of the rows an index read selects, packed
                "SELECT x, v FROM {t} WHERE s = 'a'",
                // the payload of the rows a filter keeps, beside the filter's columns and packed
                "SELECT x, v FROM {t} WHERE x % 3 = 1",
                "SELECT x, v FROM {t} WHERE x % 7 = 4",
                // whole frames
                "SELECT x, v FROM {t} WHERE rnd_double() < 2",
                // the rows a symbol pattern's index read selects among NULLs, in the whole frames that two volatile stages read
                "SELECT x + rnd_int(0, 1, 0) * 0 x, v FROM {t} WHERE s LIKE 'a%' AND rnd_double() < 2"
        };
        runSerialAndParallel((engine, compiler, context) -> {
            createTwins(engine, context, """
                    CREATE TABLE {t} AS (
                        SELECT x, CASE WHEN x = 10_000 THEN rpad('v', 600_000, 'w') ELSE 'v' || x END::VARCHAR v,
                            CASE WHEN x % 8 = 0 THEN 'a' ELSE 'b' END::SYMBOL s, timestamp_sequence('1970-01-01', 1_000_000) ts
                        FROM long_sequence(16_384)
                    ), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY""");
            executeBoth(engine, context, "INSERT INTO {t} (x, s, ts) VALUES (0, 'a', '1970-01-02')");
            convertDay(engine, context, "1970-01-01");
            final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
            for (String query : queries) {
                final String sql = query.replace(TABLE, PARQUET);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512L << 10);
                try {
                    final CairoException error = Assert.assertThrows(sql, CairoException.class, () -> drain(compiler, context, QueryEngine.BATCH, sql));
                    TestUtils.assertContains(sql, error.getFlyweightMessage(), "query memory limit exceeded");
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                Assert.assertEquals(sql, before, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER));
                // the query reads every row once the limit allows the value
                assertParquetMatchesNative(engine, compiler, context, new long[]{0}, query);
            }
            assertBatchReturns(engine, context, "SELECT count(), sum(x) FROM t WHERE s = 'a'", "count\tsum\n2049\t16785408\n");
        });
    }

    @Test
    public void testEveryAllocationFailureReleasesItsStorage() throws Exception {
        // row groups of 1_024 rows, a Parquet day and a native one; each run of a query raises the limit by the
        // allocation that failed the run before, so that each allocation of the query fails once
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_024);
        final String[] queries = {
                // windows of the frame's rows
                "SELECT x, v FROM {t}",
                // windows of the rows an index read selects, packed
                "SELECT x, v FROM {t} WHERE s = 'a'",
                // the payload of the rows a filter keeps, beside the filter's columns and packed
                "SELECT x, v FROM {t} WHERE x % 7 = 4",
                // a latest read decodes the columns of its candidate predicate, then the other columns of the rows it keeps
                "SELECT s, x, v, ts FROM {t} WHERE s IN ('a', 'b') AND x % 5 = 1 LATEST ON ts PARTITION BY s",
                // the rows a symbol pattern's index read selects among NULLs, in the whole frames that two volatile stages read
                "SELECT x + rnd_int(0, 1, 0) * 0 x, v FROM {t} WHERE s LIKE 'a%' AND rnd_double() < 2"
        };
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                createTwins(engine, sqlExecutionContext, """
                        CREATE TABLE {t} AS (
                            SELECT x, ('v' || x)::VARCHAR v, CASE WHEN x % 8 = 0 THEN 'a' ELSE 'b' END::SYMBOL s,
                                timestamp_sequence('1970-01-01', 30_000_000) ts
                            FROM long_sequence(4_096)
                        ), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY""");
                convertDay(engine, sqlExecutionContext, "1970-01-01");
                final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                for (String query : queries) {
                    final String expected = batchRows(compiler, sqlExecutionContext, query.replace(TABLE, NATIVE));
                    final String sql = query.replace(TABLE, PARQUET);
                    long limit = 1;
                    int failures = 0;
                    while (true) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        try {
                            assertBatchReturns(engine, sqlExecutionContext, sql, expected);
                        } catch (CairoException e) {
                            final Matcher refused = LIMIT_EXCEEDED.matcher(e.getFlyweightMessage());
                            Assert.assertTrue(sql + ": " + e.getFlyweightMessage(), refused.find());
                            Assert.assertEquals(sql, before, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER));
                            final long next = Long.parseLong(refused.group(1)) + Long.parseLong(refused.group(2));
                            Assert.assertTrue(sql + " limit " + limit, next > limit);
                            limit = next;
                            failures++;
                            continue;
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                        break;
                    }
                    Assert.assertTrue(sql + " failed " + failures + " times", failures > 1);
                }
                assertBatchReturns(engine, sqlExecutionContext, "SELECT count(), sum(x) FROM t WHERE s = 'a'", "count\tsum\n512\t1050624\n");
            }
        });
    }

    @Test
    public void testEveryParquetMappingFailureReleasesItsStorage() throws Exception {
        // row groups of 1_024 rows, a Parquet day and a native one; each run of a query fails the mapping of the
        // Parquet file's columns that the run before passed, so that each mapping of the query fails once: those of
        // the windows a scan measures and of every path a storage decodes the file through
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_024);
        final String[] queries = {
                // windows of the frame's rows
                "SELECT x, v FROM {t}",
                // windows of the rows an index read selects, packed
                "SELECT x, v FROM {t} WHERE s = 'a'",
                // the payload of the rows a filter keeps, beside the filter's columns and packed
                "SELECT x, v FROM {t} WHERE x % 7 = 4",
                // a latest read of the Parquet day decodes the columns of its candidate predicate, then the other columns
                // of the rows it keeps
                "SELECT s, x, v, ts FROM {t} WHERE s IN ('a', 'b') AND x % 5 = 1 AND ts IN '1970-01-01' LATEST ON ts PARTITION BY s",
                // the rows a symbol pattern's index read selects among NULLs, in the whole frames that two volatile stages read
                "SELECT x + rnd_int(0, 1, 0) * 0 x, v FROM {t} WHERE s LIKE 'a%' AND rnd_double() < 2"
        };
        final AtomicInteger mappings = new AtomicInteger();
        final AtomicInteger failedMapping = new AtomicInteger();
        final CairoConfiguration failing = new CairoConfigurationWrapper(configuration) {
            @Override
            public ParquetPartitionDecoder newParquetPartitionDecoder() {
                return new ParquetPartitionDecoder() {
                    // a resolver maps the columns of a Parquet file through a copy of the decoder of the file's frame
                    @Override
                    public void of(ParquetPartitionDecoder other) {
                        super.of(other);
                        if (mappings.incrementAndGet() == failedMapping.get()) {
                            throw CairoException.critical(0).put("cannot map the Parquet file [mapping=").put(failedMapping.get()).put(']');
                        }
                    }
                };
            }
        };
        assertMemoryLeak(() -> TestUtils.execute(null, (engine, compiler, context) -> {
            createTwins(engine, context, """
                    CREATE TABLE {t} AS (
                        SELECT x, ('v' || x)::VARCHAR v, CASE WHEN x % 8 = 0 THEN 'a' ELSE 'b' END::SYMBOL s,
                            timestamp_sequence('1970-01-01', 30_000_000) ts
                        FROM long_sequence(4_096)
                    ), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY""");
            convertDay(engine, context, "1970-01-01");
            final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
            for (String query : queries) {
                final String expected = batchRows(compiler, context, query.replace(TABLE, NATIVE));
                final String sql = query.replace(TABLE, PARQUET);
                int failures = 0;
                while (true) {
                    mappings.set(0);
                    failedMapping.set(failures + 1);
                    try {
                        assertBatchReturns(engine, context, sql, expected);
                    } catch (CairoException e) {
                        Assert.assertEquals(sql, "cannot map the Parquet file [mapping=" + (failures + 1) + ']', e.getFlyweightMessage().toString());
                        Assert.assertEquals(sql, before, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER));
                        failures++;
                        continue;
                    } finally {
                        failedMapping.set(0);
                    }
                    break;
                }
                Assert.assertTrue(sql + " failed " + failures + " times", failures > 1);
            }
            assertBatchReturns(engine, context, "SELECT count(), sum(x) FROM t WHERE s = 'a'", "count\tsum\n512\t1050624\n");
        }, failing, LOG));
    }

    @Test
    public void testLazyConversionsMatchNativeConversions() throws Exception {
        // row groups of 1_024 rows: the Parquet day is three frames; each converted column has its NULLs, and i and d
        // their negative values
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_024);
        final String[] queries = {
                // windows of the frames' rows
                "SELECT x, i, d, vs, t2 FROM {t}",
                // the payload of the rows a filter keeps, packed, and beside the filter's columns
                "SELECT x, i, d, vs, t2 FROM {t} WHERE x % 7 = 0",
                "SELECT x, i, d, vs, t2 FROM {t} WHERE x % 3 = 0",
                // windows of the rows an index read selects, packed
                "SELECT x, i, d, vs, t2 FROM {t} WHERE s = 'k1'",
                // a candidate predicate over a converted column, then the other columns of the latest rows
                "SELECT s, x, i, d, ts FROM {t} WHERE s IN ('k1', 'k2') AND length(i) > 3 LATEST ON ts PARTITION BY s ORDER BY s",
                "SELECT count(), count(i), max(i), sum(d), min(d), min(vs), max(vs), min(t2), max(t2) FROM {t}",
                "SELECT x, t2, vs FROM {t} ORDER BY t2 DESC LIMIT 20",
                // a window function in an order of its own reads its early columns first, then the converted payload of
                // its rows by row id
                "SELECT x, i, vs, row_number() OVER (ORDER BY x DESC) rn FROM {t} WHERE x % 5 != 0",
                // a window join over the converted columns of its slave
                "SELECT a.x, count(u.i) ci, sum(u.d) sd FROM ({t} WHERE x % 97 = 0) a WINDOW JOIN {t} u ON (s) "
                        + "RANGE BETWEEN 2 minutes PRECEDING AND 2 minutes FOLLOWING"
        };
        runSerialAndParallel((engine, compiler, context) -> {
            // i becomes a STRING, d a DECIMAL and vs and t2 a TIMESTAMP_NS after their day becomes Parquet
            createTwins(engine, context, """
                    CREATE TABLE {t} AS (
                        SELECT x,
                            CASE WHEN x % 10 = 0 THEN NULL ELSE (x - 2_048)::INT END i,
                            CASE WHEN x % 10 = 1 THEN NULL ELSE (x - 2_048) * 0.25 END d,
                            CASE WHEN x % 10 = 2 THEN NULL ELSE '1970-01-01T00:00:0' || (x % 10) || '.000000123Z' END::VARCHAR vs,
                            CASE WHEN x % 10 = 3 THEN NULL ELSE (x * 1_000)::TIMESTAMP END t2,
                            ('k' || (x % 4))::SYMBOL s, timestamp_sequence('1970-01-01', 30_000_000) ts
                        FROM long_sequence(4_096)
                    ), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY""");
            convertDay(engine, context, "1970-01-01");
            executeBoth(engine, context, "ALTER TABLE {t} ALTER COLUMN i TYPE STRING");
            executeBoth(engine, context, "ALTER TABLE {t} ALTER COLUMN d TYPE DECIMAL(18, 4)");
            executeBoth(engine, context, "ALTER TABLE {t} ALTER COLUMN vs TYPE TIMESTAMP_NS");
            executeBoth(engine, context, "ALTER TABLE {t} ALTER COLUMN t2 TYPE TIMESTAMP_NS");
            assertParquetMatchesNative(engine, compiler, context, LIMITS, queries);
            assertBatchReturns(engine, context, queries[5].replace(TABLE, PARQUET), expectedLazyConversionAgg());
        });
    }

    @Test
    public void testNativeBatchesOutliveTheirMorsel() throws Exception {
        final String[] queries = {
                "SELECT * FROM t",
                "SELECT * FROM t ORDER BY ts DESC",
                "SELECT * FROM t WHERE a % 3 = 0",
                "SELECT * FROM t WHERE a % 3 = 0 ORDER BY ts DESC",
                "SELECT * FROM t LIMIT 1_000, 1_500",
                "SELECT * FROM t LIMIT -25",
                "SELECT * FROM t WHERE s = 's3'",
                "SELECT * FROM t WHERE s IN ('s1', 's5') ORDER BY ts DESC",
                "SELECT * FROM t WHERE s = 's2' AND a > 10_000",
                "SELECT * FROM t LATEST ON ts PARTITION BY s ORDER BY s",
                "SELECT s, count(), sum(a), max(v), min(d) FROM t GROUP BY s ORDER BY s",
                "SELECT * FROM t ORDER BY v DESC LIMIT 30",
                // s2 joins after the rows of the first days, which read it as NULL
                "SELECT * FROM t WHERE s2 IS NULL",
                "SELECT * FROM t WHERE s2 = 'q'"
        };
        runSerialAndParallel((engine, compiler, context) -> {
            // frames of 20 rows over three days: each driver claims many frames while the batches of earlier ones wait
            context.changePageFrameSizes(10, 20);
            try {
                engine.execute("DROP TABLE IF EXISTS t", context);
                engine.execute("""
                        CREATE TABLE t AS (
                            SELECT x a, ('v' || x)::VARCHAR v, ('s' || (x % 7))::SYMBOL s, x * 0.5 d,
                                ('str' || x)::STRING str, timestamp_sequence(0, 10_000_000) ts
                            FROM long_sequence(20_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY""", context);
                engine.execute("ALTER TABLE t ALTER COLUMN s ADD INDEX", context);
                engine.execute("ALTER TABLE t ADD COLUMN s2 SYMBOL INDEX", context);
                engine.execute("INSERT INTO t (a, s2, ts) VALUES (20_001, 'q', '1970-01-03T12')", context);
                final String[] expectedQueries = expectedNativeMorselQueries();
                for (int i = 0; i < queries.length; i++) {
                    assertBatchReturns(engine, context, queries[i], expectedQueries[i]);
                }
                // an UPDATE addresses the rows it assigns by the row ids of their frames
                final String negated = expectedNegatedSum(20_000, 7, 3);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try {
                    engine.execute("UPDATE t SET d = -d WHERE s = 's3'", context);
                } finally {
                    context.setQueryEngine(previousEngine);
                }
                assertBatchReturns(engine, context, "SELECT count() c, sum(d) sd FROM t WHERE s = 's3'", negated);
                // a covering index serves the columns it includes, and the frame rows of its candidates and its updates
                engine.execute("DROP TABLE IF EXISTS c", context);
                engine.execute("""
                        CREATE TABLE c AS (
                            SELECT x, x * 0.5 d, ('k' || (x % 5))::SYMBOL s, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(10_000)
                        ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
                engine.execute("ALTER TABLE c ALTER COLUMN s ADD INDEX TYPE POSTING INCLUDE (x, d)", context);
                final String latest = "SELECT s, x, d, ts FROM c WHERE s IN ('k1', 'k3') AND x % 7 = 0 LATEST ON ts PARTITION BY s";
                assertBatchReturns(engine, context, latest, """
                        s\tx\td\tts
                        k1\t9996\t4998.0\t1970-01-01T02:46:35.000000Z
                        k3\t9968\t4984.0\t1970-01-01T02:46:07.000000Z
                        """);
                final String negatedCovered = expectedNegatedSum(10_000, 5, 2);
                final QueryEngine previousEngine2 = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try {
                    engine.execute("UPDATE c SET d = -d WHERE s = 'k2'", context);
                } finally {
                    context.setQueryEngine(previousEngine2);
                }
                assertBatchReturns(engine, context, "SELECT count() c, sum(d) sd FROM c WHERE s = 'k2'", negatedCovered);
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testParquetDecodePathsMatchNative() throws Exception {
        final String[] queries = {
                // a filter that keeps one row in 7 decodes the payload of its rows packed; n is absent from the Parquet day
                "SELECT x, v, n, arr FROM {t} WHERE x % 7 = 0",
                // a column the query reads twice decodes once
                "SELECT v, x, v FROM {t} WHERE x % 7 = 0",
                // a count of the rows a filter keeps rewinds the filter before the read of the rows
                "SELECT x, v, n FROM {t} WHERE x % 7 = 0 LIMIT -5",
                // a latest read of keys decodes the columns of its candidate predicate, then the other columns of the
                // latest rows
                "SELECT x, v, s, ts FROM {t} WHERE s IN ('k1', 'k3') AND x % 3 = 0 LATEST ON ts PARTITION BY s ORDER BY s",
                // a candidate predicate that reads every column of the scan decodes whole frames, of which the latest rows
                // read the rows they select
                "SELECT s, x, ts FROM {t} WHERE s IN ('k1', 'k3') AND ts::LONG + x > 0 AND length(s) > 0 LATEST ON ts PARTITION BY s ORDER BY s",
                // a window function in an order of its own reads its early columns first, then the payload by row id
                "SELECT x, v, row_number() OVER (ORDER BY x DESC) rn FROM {t} WHERE x % 5 != 0",
                // the first observation of a parallel sample anchors its buckets from whole frames before the drivers start
                "SELECT ts, count(), sum(x), max(v) FROM {t} WHERE x % 100 = 3 SAMPLE BY 1h ALIGN TO FIRST OBSERVATION",
                // the rows a symbol pattern's index read selects among NULLs, in the whole frames that two volatile stages read
                "SELECT x + rnd_int(0, 1, 0) * 0 x, v, n, arr FROM {t} WHERE s LIKE 'k3%' AND rnd_double() < 2",
                // a window join views the frames of its slave by index
                "SELECT a.x, sum(u.x) s FROM ({t} WHERE x % 97 = 0) a WINDOW JOIN {t} u ON (s) RANGE BETWEEN 30 seconds PRECEDING AND 30 seconds FOLLOWING",
                "SELECT count(), sum(n), max(v), min(x), sum(arr[1]), min(arr[2]) FROM {t}"
        };
        runSerialAndParallel((engine, compiler, context) -> {
            // row groups of 8_192 rows; s has 8 keys, so a latest read selects few rows of a frame
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 8_192);
            createTwins(engine, context, """
                    CREATE TABLE {t} AS (
                        SELECT x, ('v' || x)::VARCHAR v, ARRAY[x::DOUBLE, -x::DOUBLE] arr, ('k' || (x % 8))::SYMBOL s,
                            timestamp_sequence('1970-01-01', 1_000_000) ts
                        FROM long_sequence(32_768)
                    ), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY""");
            executeBoth(engine, context, "INSERT INTO {t} (x, s, ts) VALUES (0, 'k0', '1970-01-02')");
            convertDay(engine, context, "1970-01-01");
            executeBoth(engine, context, "ALTER TABLE {t} ADD COLUMN n INT");
            executeBoth(engine, context, "INSERT INTO {t} (x, v, s, n, ts) VALUES (1, 'v1', 'k1', 7, '1970-01-02T01')");
            assertParquetMatchesNative(engine, compiler, context, LIMITS, queries);
            assertBatchReturns(engine, context, queries[9].replace(TABLE, PARQUET), expectedDecodePathsAgg());
            // a volatile filter reads whole frames, of which the window function decodes its early columns; the window
            // and its whole frames take more than the small limit
            assertParquetMatchesNative(engine, compiler, context, new long[]{0}, "SELECT x, v, row_number() OVER (ORDER BY x DESC) rn FROM {t} WHERE x % 5 != 0 AND rnd_double() < 2");
            // row groups of 16 rows, each with every key twice, and a native day without the keys: the latest rows of the
            // last frame are half of it, which read the frame its candidate predicate decoded whole
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 16);
            createTwins(engine, context, """
                    CREATE TABLE {t} AS (
                        SELECT x, ('k' || (x % 8))::SYMBOL s, timestamp_sequence('1970-01-01', 1_000_000) ts FROM long_sequence(1_024)
                    ), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY""");
            executeBoth(engine, context, "INSERT INTO {t} (x, s, ts) VALUES (0, 'k9', '1970-01-02')");
            convertDay(engine, context, "1970-01-01");
            assertParquetMatchesNative(engine, compiler, context, LIMITS,
                    "SELECT s, x, ts FROM {t} WHERE s IN ('k0', 'k1', 'k2', 'k3', 'k4', 'k5', 'k6', 'k7') AND ts::LONG + x > 0 AND length(s) > 0 "
                            + "LATEST ON ts PARTITION BY s ORDER BY s");
        });
    }

    @Test
    public void testParquetMappingFailureOfExpiredSourceIsClassified() throws Exception {
        // the second or the first Parquet day is served remotely, its data.parquet gone, and the mapping of its columns
        // finds its source expired, after a mapping of the other day or as the first mapping of a resolver; the one
        // driver of a context without workers decodes the whole frames of both days through the decoder of a storage,
        // and legacy through the resolver of a page frame memory pool, which classify the failure as they do a failure
        // of a decode
        final CairoConfiguration expiring = new CairoConfigurationWrapper(configuration) {
            @Override
            public ParquetPartitionDecoder newParquetPartitionDecoder() {
                return new ParquetPartitionDecoder() {
                    @Override
                    public void of(ParquetPartitionDecoder other) {
                        super.of(other);
                        if (other.getParquetAddr() == 0) {
                            throw CairoException.critical(CairoException.ERRNO_FILE_DOES_NOT_EXIST).put("remote Parquet source expired");
                        }
                    }
                };
            }
        };
        final String[] queries = {
                // whole frames
                "SELECT count(), sum(x), max(v) FROM t WHERE rnd_double() < 2",
                // the rows a symbol pattern's index read selects among NULLs, in the whole frames that two volatile stages read
                "SELECT count(), sum(x + rnd_int(0, 1, 0) * 0), max(v) FROM t WHERE s LIKE 'a%' AND rnd_double() < 2",
                // an interval scan of the remote day maps its file to search its timestamps
                "SELECT s, x, v, ts FROM t WHERE s IN ('a', 'b') AND x % 5 = 1 AND ts IN '{day}' LATEST ON ts PARTITION BY s"
        };
        assertMemoryLeak(() -> TestUtils.execute(null, (engine, compiler, context) -> {
            for (int remoteDay = 1; remoteDay >= 0; remoteDay--) {
                createExpiringTable(engine, context, remoteDay);
                final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                for (String query : queries) {
                    final String sql = query.replace("{day}", EXPIRING_DAYS[remoteDay]);
                    final String run = "remote day " + remoteDay + ": " + sql;
                    final CairoException error = Assert.assertThrows(run, CairoException.class, () -> drain(compiler, context, QueryEngine.BATCH, sql));
                    Assert.assertEquals(run, "remote Parquet source expired", error.getFlyweightMessage().toString());
                    Assert.assertTrue(run, error.isSourceRetentionExpired());
                    Assert.assertEquals(run, before, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER));
                }
                // the local Parquet day and the native day still read
                final String local = "ts NOT IN '" + EXPIRING_DAYS[remoteDay] + "'";
                assertBatchReturns(engine, context, "SELECT count(), sum(x), max(v) FROM t WHERE " + local + " AND rnd_double() < 2",
                        EXPIRING_LOCAL_ROWS[remoteDay][0]);
                assertBatchReturns(engine, context, "SELECT count(), sum(x), max(v) FROM t WHERE " + local + " AND s LIKE 'a%' AND rnd_double() < 2",
                        EXPIRING_LOCAL_ROWS[remoteDay][1]);
            }
        }, expiring, LOG));
    }

    @Test
    public void testParquetMeasureFailureOfExpiredSourceIsClassified() throws Exception {
        // the second or the first Parquet day is served remotely, its data.parquet gone. Under a query memory limit a
        // driver measures the pages of each window of a Parquet frame before it decodes the window, through a resolver
        // of its source, and the lookup of an ASOF JOIN the pages of every frame of its table, through the resolver of
        // the pool of its cursor; the mapping of the remote day's columns finds its source expired, or a measure that
        // fetches the day's pages does, and the resolver classifies the failure as a decode does
        final AtomicBoolean isMeasureFailing = new AtomicBoolean();
        final CairoConfiguration expiring = new CairoConfigurationWrapper(configuration) {
            @Override
            public ParquetPartitionDecoder newParquetPartitionDecoder() {
                return new ParquetPartitionDecoder() {
                    @Override
                    public void of(ParquetPartitionDecoder other) {
                        super.of(other);
                        if (other.getParquetAddr() == 0 && !isMeasureFailing.get()) {
                            throw CairoException.critical(CairoException.ERRNO_FILE_DOES_NOT_EXIST).put("remote Parquet source expired");
                        }
                    }

                    @Override
                    public long windowPageBytes(long allocator, DirectIntList columns, int rowGroupIndex, int rowLo, int rowHi, ParquetDecodeProgress progress) {
                        if (getParquetAddr() == 0 && isMeasureFailing.get()) {
                            throw CairoException.critical(CairoException.ERRNO_FILE_DOES_NOT_EXIST).put("remote Parquet pages expired");
                        }
                        return super.windowPageBytes(allocator, columns, rowGroupIndex, rowLo, rowHi, progress);
                    }
                };
            }
        };
        final String[] queries = {
                // windows of the frame's rows
                "SELECT x, v FROM t",
                // windows of the rows an index read selects, packed
                "SELECT x, v FROM t WHERE s = 'a'",
                // the payload of the rows a filter keeps, beside the filter's columns
                "SELECT x, v FROM t WHERE x % 7 = 4",
                // a latest read that no row after the remote day satisfies decodes the columns of its candidate
                // predicate, then the other columns of the rows it keeps
                "SELECT s, x, v, ts FROM t WHERE s IN ('a', 'b') AND x % 5 = 1 AND x <= {lastX} LATEST ON ts PARTITION BY s",
                // the frames of the table of a lookup
                "SELECT m.ts, t.x, t.v FROM m ASOF JOIN t ON (s)"
        };
        final long limit = 4L << 20;
        assertMemoryLeak(() -> TestUtils.execute(null, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE m AS (
                        SELECT CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END::SYMBOL s, timestamp_sequence('1970-01-01T12', 86_400_000_000) ts
                        FROM long_sequence(3)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            for (int remoteDay = 1; remoteDay >= 0; remoteDay--) {
                createExpiringTable(engine, context, remoteDay);
                final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                for (boolean isMeasure : new boolean[]{false, true}) {
                    isMeasureFailing.set(isMeasure);
                    for (String query : queries) {
                        final String sql = query.replace("{lastX}", Integer.toString((remoteDay + 1) * 1_440));
                        final String run = "remote day " + remoteDay + (isMeasure ? ", measure: " : ", mapping: ") + sql;
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        try {
                            final CairoException error = Assert.assertThrows(run, CairoException.class, () -> drain(compiler, context, QueryEngine.BATCH, sql));
                            Assert.assertEquals(run, isMeasure ? "remote Parquet pages expired" : "remote Parquet source expired",
                                    error.getFlyweightMessage().toString());
                            Assert.assertTrue(run, error.isSourceRetentionExpired());
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                        Assert.assertEquals(run, before, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER));
                    }
                    // the windows of the local Parquet day and the native day still read under the limit
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    try {
                        assertBatchReturns(engine, context, "SELECT count(), sum(x), max(v) FROM t WHERE ts NOT IN '" + EXPIRING_DAYS[remoteDay] + "'",
                                EXPIRING_LOCAL_ROWS[remoteDay][0]);
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                }
            }
        }, expiring, LOG));
    }

    @Test
    public void testParquetPartitionsOfDifferentSchemas() throws Exception {
        // row groups of 512 rows; the first Parquet day keeps v a VARCHAR and lacks n, the second, which becomes Parquet
        // after both changes, has n a LONG and v an INT, n becomes a VARCHAR after that, and the one driver of a context
        // without workers reads both days through the decoder of a storage
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 512);
        final String[] queries = {
                "SELECT x, v, n FROM {t}",
                "SELECT x, v, n FROM {t} WHERE x % 7 = 0",
                "SELECT x, v, n FROM {t} WHERE v = 12",
                "SELECT count(), count(v), sum(v), count(n), max(n), min(x), max(x) FROM {t}"
        };
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // 1_440 rows a day: the first day, and 560 rows of the second
                createTwins(engine, sqlExecutionContext, """
                        CREATE TABLE {t} AS (
                            SELECT x, (x % 100)::VARCHAR v, timestamp_sequence('1970-01-01', 60_000_000) ts FROM long_sequence(2_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY""");
                convertDay(engine, sqlExecutionContext, "1970-01-01");
                executeBoth(engine, sqlExecutionContext, "ALTER TABLE {t} ADD COLUMN n LONG");
                executeBoth(engine, sqlExecutionContext, "ALTER TABLE {t} ALTER COLUMN v TYPE INT");
                executeBoth(engine, sqlExecutionContext, """
                        INSERT INTO {t} (x, v, n, ts)
                        SELECT x + 2_000, x % 50, x * 3, timestamp_sequence('1970-01-02T10', 60_000_000) FROM long_sequence(1_500)""");
                convertDay(engine, sqlExecutionContext, "1970-01-02");
                executeBoth(engine, sqlExecutionContext, "ALTER TABLE {t} ALTER COLUMN n TYPE VARCHAR");
                assertParquetMatchesNative(engine, compiler, sqlExecutionContext, LIMITS, queries);
                assertBatchReturns(engine, sqlExecutionContext, queries[3].replace(TABLE, PARQUET), expectedDifferentSchemasAgg());
            }
        });
    }

    @Test
    public void testParquetWindowsOfLaterExecutionsBuildNoStorage() throws Exception {
        // row groups of 1_024 rows: the Parquet day is three frames, each decoded in windows, and the native day after it
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_024);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x, ('v' || x)::VARCHAR v, timestamp_sequence('1970-01-01', 30_000_000) ts FROM long_sequence(4_096)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT x, v FROM t")) {
                // each execution holds every batch it reads until it ends, so that each window decodes into a storage
                // it takes anew, whose decoder the first execution builds: the first builds every storage it takes
                final PlanAnalysis first = readHoldingBatches(factory, true);
                Assert.assertTrue("windows " + first.getMetric(Metric.DECODE_WINDOWS), first.getMetric(Metric.DECODE_WINDOWS) > 1);
                Assert.assertEquals(first.getMetric(Metric.DECODE_WINDOWS), first.getMetric(Metric.FRAME_DECODERS));
                Assert.assertEquals(first.getMetric(Metric.FRESH_STORAGES), first.getMetric(Metric.BUILT_STORAGES));
                for (int execution = 2; execution <= 3; execution++) {
                    // the storages of the executions before, back without their memory, serve the windows with the
                    // decoders they kept: the execution builds neither
                    final PlanAnalysis later = readHoldingBatches(factory, true);
                    Assert.assertEquals(first.getMetric(Metric.DECODE_WINDOWS), later.getMetric(Metric.DECODE_WINDOWS));
                    Assert.assertEquals(first.getMetric(Metric.FRESH_STORAGES), later.getMetric(Metric.FRESH_STORAGES));
                    Assert.assertEquals(0, later.getMetric(Metric.FRAME_DECODERS));
                    Assert.assertEquals(0, later.getMetric(Metric.BUILT_STORAGES));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testPinnedStorageReleasedAfterCloseFreesItsMemory() throws Exception {
        // row groups of 1_024 rows: the Parquet day is three frames, each decoded in windows, and the native day after it
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_024);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x, ('v' || x)::VARCHAR v, timestamp_sequence('1970-01-01', 30_000_000) ts FROM long_sequence(4_096)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            QuietCloseable pin = null;
            try {
                try (RecordCursorFactory factory = select("SELECT x, v FROM t")) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        Assert.assertTrue(result.ensureRows());
                        pin = Objects.requireNonNull(Objects.requireNonNull(result.denseColumn(1)).retainData());
                        assertRowsFrom(result, 1);
                    }
                }
                // the source closed with its factory: the storage the pin releases frees its memory and its decoder, as
                // a storage of an ended execution does, rather than keeping them with a source that no longer reads
                pin.close();
                pin = null;
            } finally {
                Misc.free(pin);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testPinnedStorageReleasedAfterNextOpenFreesItsMemory() throws Exception {
        // row groups of 1_024 rows: the Parquet day is three frames, each decoded in windows into storage that its batches
        // keep, and the native day after it
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_024);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x, ('v' || x)::VARCHAR v, timestamp_sequence('1970-01-01', 30_000_000) ts FROM long_sequence(4_096)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            // a pin on the first batch of the execution, released while the source still holds its storage, and one
            // released after the source moved past its frame and let go of the window's storage
            for (int rowsBeforeClose : new int[]{1, 1_500}) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                QuietCloseable pin = null;
                try (RecordCursorFactory factory = select("SELECT x, v FROM t")) {
                    final MemoryTracker first;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        Assert.assertTrue(result.ensureRows());
                        pin = Objects.requireNonNull(Objects.requireNonNull(result.denseColumn(1)).retainData());
                        for (int row = 1; row <= rowsBeforeClose; row++) {
                            Assert.assertTrue(result.ensureRows());
                            Assert.assertEquals(row, result.nextRow().getLong(0));
                        }
                        first = sqlExecutionContext.getMemoryTracker();
                    }
                    // the pin keeps the decoded window of the first execution, which that execution's tracker charges
                    Assert.assertTrue("used " + first.getUsed(), first.getUsed() > 0);
                    final ObjList<QuietCloseable> held = new ObjList<>();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertNotSame(first, sqlExecutionContext.getMemoryTracker());
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        Assert.assertTrue(result.ensureRows());
                        // released while the second execution reads, the storage frees its memory before the tracker of
                        // the first returns to the pool
                        pin.close();
                        pin = null;
                        Assert.assertEquals(0, first.getUsed());
                        // the second execution holds each of its batches, so that each window decodes into a storage it
                        // takes anew, none of which the first execution's tracker charges
                        long expected = 0;
                        while (result.ensureRows()) {
                            final QuietCloseable batchPin = Objects.requireNonNull(result.denseColumn(1)).retainData();
                            if (batchPin != null) {
                                held.add(batchPin);
                            }
                            while (result.remaining() > 0) {
                                Assert.assertEquals(++expected, result.nextRow().getLong(0));
                            }
                            Assert.assertEquals(0, first.getUsed());
                        }
                        Assert.assertEquals(4_096, expected);
                    } finally {
                        Misc.freeObjList(held);
                    }
                } finally {
                    Misc.free(pin);
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testPinnedStorageReleasedAfterNextOpenOfSharedTrackerStaysCold() throws Exception {
        // a background workload runs its queries under one tracker of its own, which each query inherits, so two
        // executions of a factory share a tracker: a pin on the first batch of the first execution, released once the
        // second has read its first batch, returns a storage that tracker charges, which served the first execution
        // and keeps the decode of a window of it. It stays cold, as one released after a later open does under a tracker
        // of its own: the second execution, which holds every batch, takes as many storages without memory as an
        // execution that followed no pin
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_024);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x, ('v' || x)::VARCHAR v, timestamp_sequence('1970-01-01', 30_000_000) ts FROM long_sequence(4_096)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final MemoryTracker shared = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.MAT_VIEW_REFRESH);
            final ObjList<QuietCloseable> held = new ObjList<>();
            QuietCloseable pin = null;
            try (RecordCursorFactory factory = select("SELECT x, v FROM t")) {
                sqlExecutionContext.setMemoryTracker(shared);
                final long fresh = readHoldingBatches(factory, true).getMetric(Metric.FRESH_STORAGES);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                    Assert.assertTrue(result.ensureRows());
                    pin = Objects.requireNonNull(Objects.requireNonNull(result.denseColumn(1)).retainData());
                    assertRowsFrom(result, 1);
                    Assert.assertSame(shared, sqlExecutionContext.getMemoryTracker());
                }
                try (BatchMetrics evidence = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertSame(shared, sqlExecutionContext.getMemoryTracker());
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                    long expected = 0;
                    while (result.ensureRows()) {
                        held.add(Objects.requireNonNull(Objects.requireNonNull(result.denseColumn(1)).retainData()));
                        if (pin != null) {
                            // the source of the second execution opened as it read its first batch
                            pin.close();
                            pin = null;
                        }
                        while (result.remaining() > 0) {
                            Assert.assertEquals(++expected, result.nextRow().getLong(0));
                        }
                    }
                    Assert.assertEquals(4_096, expected);
                    Assert.assertEquals(fresh, evidence.get(Metric.FRESH_STORAGES));
                    Assert.assertEquals(0, evidence.get(Metric.BUILT_STORAGES));
                }
            } finally {
                Misc.freeObjList(held);
                Misc.free(pin);
                sqlExecutionContext.setMemoryTracker(null);
                shared.close();
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testPinnedStorageReleasedAroundNextOpenStaysCold() throws Exception {
        // row groups of 1_024 rows: the Parquet day is three frames, each decoded in windows, and the native day after it
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_024);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x, ('v' || x)::VARCHAR v, timestamp_sequence('1970-01-01', 30_000_000) ts FROM long_sequence(4_096)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            QuietCloseable pin = null;
            try (RecordCursorFactory factory = select("SELECT x, v FROM t")) {
                // the storages an execution that holds no batch takes without the memory of a window before
                final long fresh = readHoldingBatches(factory, false).getMetric(Metric.FRESH_STORAGES);
                // a pin on the first batch of an execution, released after the execution ended and before the next opens,
                // or once the next has opened, as the test thread orders them
                for (boolean isReleasedBeforeOpen : new boolean[]{true, false}) {
                    final MemoryTracker first;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        Assert.assertTrue(result.ensureRows());
                        pin = Objects.requireNonNull(Objects.requireNonNull(result.denseColumn(1)).retainData());
                        assertRowsFrom(result, 1);
                        first = sqlExecutionContext.getMemoryTracker();
                    }
                    // the pin keeps the window of the first execution, which that execution's tracker charges
                    Assert.assertTrue("used " + first.getUsed(), first.getUsed() > 0);
                    if (isReleasedBeforeOpen) {
                        pin.close();
                        pin = null;
                        Assert.assertEquals(0, first.getUsed());
                    }
                    try (BatchMetrics evidence = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        if (!isReleasedBeforeOpen) {
                            // the pin keeps the tracker of the first execution from the second
                            Assert.assertNotSame(first, sqlExecutionContext.getMemoryTracker());
                            pin.close();
                            pin = null;
                            Assert.assertEquals(0, first.getUsed());
                        }
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        Assert.assertTrue(result.ensureRows());
                        assertRowsFrom(result, 1);
                        // the window of the first execution kept no memory for the windows of this one, which take as
                        // many storages without memory as those of an execution that followed none, all of them storages
                        // of the executions before
                        Assert.assertEquals(fresh, evidence.get(Metric.FRESH_STORAGES));
                        Assert.assertEquals(0, evidence.get(Metric.BUILT_STORAGES));
                        if (!isReleasedBeforeOpen) {
                            // no window of this execution charges the tracker of the first
                            Assert.assertEquals(0, first.getUsed());
                        }
                    }
                }
            } finally {
                Misc.free(pin);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testReadParquetMatchesItsTable() throws Exception {
        // a file of row groups of 1_024 rows from the one day of a native table, which read_parquet scans in page frames
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_READ_PARQUET_ENABLED, "true");
        final String[][] queries = {
                {"SELECT x, v, d, arr, late FROM read_parquet('x.parquet')", "SELECT x, v, d, arr, late FROM src"},
                {"SELECT x, v, d, arr FROM read_parquet('x.parquet') WHERE x % 7 = 0", "SELECT x, v, d, arr FROM src WHERE x % 7 = 0"},
                {"SELECT v, x, v FROM read_parquet('x.parquet') WHERE x % 3 = 0", "SELECT v, x, v FROM src WHERE x % 3 = 0"},
                {"SELECT count(), sum(x), max(v), sum(d), sum(arr[2]) FROM read_parquet('x.parquet')", "SELECT count(), sum(x), max(v), sum(d), sum(arr[2]) FROM src"}
        };
        inputRoot = root;
        try {
            runSerialAndParallel((engine, compiler, context) -> {
                engine.execute("DROP TABLE IF EXISTS src", context);
                engine.execute("""
                        CREATE TABLE src AS (
                            SELECT x, ('v' || x)::VARCHAR v, CASE WHEN x % 10 = 0 THEN NULL ELSE x * 0.5 END d,
                                ARRAY[x::DOUBLE, -x::DOUBLE] arr, timestamp_sequence('1970-01-01', 10_000_000) ts
                            FROM long_sequence(5_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY""", context);
                // The first four row groups precede this column. The last contains both old NULLs and a value.
                engine.execute("ALTER TABLE src ADD COLUMN late LONG", context);
                engine.execute("INSERT INTO src (x, late, ts) VALUES (5001, 17, '1970-01-01T14')", context);
                try (
                        Path path = new Path();
                        PartitionDescriptor descriptor = new PartitionDescriptor();
                        TableReader reader = engine.getReader("src")
                ) {
                    path.of(root).concat("x.parquet");
                    PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
                    PartitionEncoder.encodeWithOptions(descriptor, path, ParquetCompression.COMPRESSION_UNCOMPRESSED, true, false, 1_024, 0,
                            ParquetVersion.PARQUET_VERSION_V1, 0.0);
                }
                for (String[] query : queries) {
                    final String expected = batchRows(compiler, context, query[1]);
                    for (long limit : LIMITS) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        try {
                            assertBatchReturns(engine, context, query[0], expected);
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                    }
                }
                assertBatchReturns(engine, context, queries[3][0], expectedReadParquetAgg());
            });
        } finally {
            inputRoot = null;
        }
    }

    @Test
    public void testWindowsReleasedAfterTheLastMorselKeepNoMemory() throws Exception {
        // row groups of 1_024 rows: the Parquet day is three frames, each decoded in windows, and the native day after it
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_024);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x, ('v' || x)::VARCHAR v, timestamp_sequence('1970-01-01', 30_000_000) ts FROM long_sequence(4_096)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final ObjList<QuietCloseable> held = new ObjList<>();
            try (RecordCursorFactory factory = select("SELECT x, v FROM t")) {
                // what the tracker charges once an execution that holds no batch has read every row, and its driver
                // has let go of the memory it kept for later windows, as it found no morsel left
                final long used;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                    Assert.assertTrue(result.ensureRows());
                    assertRowsFrom(result, 1);
                    used = sqlExecutionContext.getMemoryTracker().getUsed();
                }
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                    long expected = 0;
                    while (result.ensureRows()) {
                        held.add(Objects.requireNonNull(Objects.requireNonNull(result.denseColumn(1)).retainData()));
                        while (result.remaining() > 0) {
                            Assert.assertEquals(++expected, result.nextRow().getLong(0));
                        }
                    }
                    Assert.assertEquals(4_096, expected);
                    // the windows the batches held come back after the driver found no morsel left: they free their
                    // memory rather than keep it for windows no read will take
                    Misc.freeObjList(held);
                    held.clear();
                    Assert.assertEquals(used, sqlExecutionContext.getMemoryTracker().getUsed());
                }
            } finally {
                Misc.freeObjList(held);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    /**
     * Asserts that the batch engine returns {@code expected} for {@code sql}, see {@link #assertReturns}.
     */
    private void assertBatchReturns(CairoEngine engine, SqlExecutionContext context, String sql, String expected) throws Exception {
        assertReturns(engine, context, QueryEngine.BATCH, sql, expected);
    }

    /**
     * Asserts that the batch engine returns for each of {@code queries} over the Parquet table what it returns over
     * its native twin, under each query memory limit of {@code limits}, 0 for none.
     */
    private void assertParquetMatchesNative(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, long[] limits, String... queries) throws Exception {
        for (String query : queries) {
            final String expected = batchRows(compiler, context, query.replace(TABLE, NATIVE));
            for (long limit : limits) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                try {
                    assertBatchReturns(engine, context, query.replace(TABLE, PARQUET), expected);
                } catch (AssertionError e) {
                    throw new AssertionError(query + " limit " + limit, e);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }
        }
    }

    /**
     * Asserts that {@code queryEngine} returns {@code expected} for {@code sql}, reading the cursor twice and checking its
     * size, see {@link io.questdb.test.QueryAssertion#returns(CharSequence)}.
     */
    private void assertReturns(CairoEngine engine, SqlExecutionContext context, QueryEngine queryEngine, String sql, String expected) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(queryEngine);
        try {
            assertQuery(sql)
                    .withEngine(engine)
                    .withContext(context)
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .returns(expected);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Asserts that the rows of {@code result} from its next row on are those of x from {@code first} to 4_096.
     */
    private static void assertRowsFrom(ResultBatch result, long first) {
        long expected = first;
        do {
            while (result.remaining() > 0) {
                Assert.assertEquals(expected++, result.nextRow().getLong(0));
            }
        } while (result.ensureRows());
        Assert.assertEquals(4_097, expected);
    }

    private static void convertDay(CairoEngine engine, SqlExecutionContext context, String day) throws SqlException {
        engine.execute("ALTER TABLE " + PARQUET + " CONVERT PARTITION TO PARQUET LIST '" + day + "'", context);
    }

    /**
     * Creates table t anew, of 3_000 rows a minute apart, every eighth of them 'a': its first two days Parquet, whose
     * day {@code remoteDay} it serves remotely, and the native day after them.
     */
    private static void createExpiringTable(CairoEngine engine, SqlExecutionContext context, int remoteDay) throws SqlException {
        engine.execute("DROP TABLE IF EXISTS t", context);
        engine.execute("""
                CREATE TABLE t AS (
                    SELECT x, ('v' || x)::VARCHAR v, CASE WHEN x % 8 = 0 THEN 'a' ELSE 'b' END::SYMBOL s,
                        timestamp_sequence('1970-01-01', 60_000_000) ts
                    FROM long_sequence(3_000)
                ), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
        engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '" + EXPIRING_DAYS[0] + "', '" + EXPIRING_DAYS[1] + "'", context);
        serveRemotely(engine, "t", remoteDay);
    }

    /**
     * Creates the Parquet table and its native twin anew with {@code ddl}, which names the table {@value #TABLE}.
     */
    private static void createTwins(CairoEngine engine, SqlExecutionContext context, String ddl) throws SqlException {
        executeBoth(engine, context, "DROP TABLE IF EXISTS {t}");
        executeBoth(engine, context, ddl);
    }

    /**
     * Reads every row of the result of {@code sql} that {@code queryEngine} returns, which the caller expects to fail.
     */
    private static void drain(SqlCompiler compiler, SqlExecutionContext context, QueryEngine queryEngine, String sql) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(queryEngine);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            //noinspection StatementWithEmptyBody
            while (cursor.hasNext()) {
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Runs {@code sql}, which names the table {@value #TABLE}, on the Parquet table and on its native twin.
     */
    private static void executeBoth(CairoEngine engine, SqlExecutionContext context, String sql) throws SqlException {
        engine.execute(sql.replace(TABLE, PARQUET), context);
        engine.execute(sql.replace(TABLE, NATIVE), context);
    }

    /**
     * The rows that the batch engine returns for {@code sql}.
     */
    private static String batchRows(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            final StringSink sink = new StringSink();
            CursorPrinter.println(factory.getMetadata(), sink);
            while (cursor.hasNext()) {
                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
            }
            return sink.toString();
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static String expectedConvertedAgg(int filterKind) {
        long count = 0;
        long sumLen = 0;
        String maxI = null;
        long sumV = 0;
        int minV = Integer.MAX_VALUE;
        for (int x = 1; x <= 65_536; x++) {
            final boolean keep = switch (filterKind) {
                case 0 -> x % 8 == 0;
                case 2 -> x % 3 == 0;
                default -> true;
            };
            if (!keep) {
                continue;
            }
            count++;
            final String s = Integer.toString(x);
            sumLen += s.length();
            if (maxI == null || s.compareTo(maxI) > 0) {
                maxI = s;
            }
            final int v = x % 1_000;
            sumV += v;
            if (v < minV) {
                minV = v;
            }
        }
        // Row (0, NULL, NULL, 'b', '1970-01-02'): included when filterKind != 0; length(NULL) = -1.
        if (filterKind != 0) {
            count++;
            sumLen -= 1;
        }
        return "count\tsum\tmax\tsum1\tmin\n" + count + '\t' + sumLen + '\t' + maxI + '\t' + sumV + '\t' + minV + '\n';
    }

    private static String expectedDecodePathsAgg() {
        final StringSink sink = new StringSink();
        sink.put("count\tsum\tmax\tmin\tsum1\tmin1\n");
        String maxV = null;
        double sumArr1 = 0.0;
        double minArr2 = Double.POSITIVE_INFINITY;
        for (int x = 1; x <= 32_768; x++) {
            final String v = "v" + x;
            if (maxV == null || v.compareTo(maxV) > 0) {
                maxV = v;
            }
            sumArr1 += x;
            if (-x < minArr2) {
                minArr2 = -x;
            }
        }
        sink.put(32_770).put('\t').put(7).put('\t').put(maxV).put('\t').put(0).put('\t');
        Numbers.append(sink, sumArr1);
        sink.put('\t');
        Numbers.append(sink, minArr2);
        sink.put('\n');
        return sink.toString();
    }

    private static String expectedDifferentSchemasAgg() {
        long count = 0;
        long countV = 0;
        long sumV = 0;
        long countN = 0;
        String maxN = null;
        for (int x = 1; x <= 2_000; x++) {
            count++;
            countV++;
            sumV += x % 100;
        }
        for (int y = 1; y <= 1_500; y++) {
            count++;
            countV++;
            sumV += y % 50;
            countN++;
            final String nStr = Long.toString(y * 3L);
            if (maxN == null || nStr.compareTo(maxN) > 0) {
                maxN = nStr;
            }
        }
        return "count\tcount1\tsum\tcount2\tmax\tmin\tmax1\n"
                + count + '\t' + countV + '\t' + sumV + '\t' + countN + '\t' + maxN + "\t1\t3500\n";
    }

    private static String expectedLazyConversionAgg() {
        long countI = 0;
        String maxI = null;
        long sumD = 0;
        long minD = Long.MAX_VALUE;
        long minVs = Long.MAX_VALUE;
        long maxVs = Long.MIN_VALUE;
        long minT2 = Long.MAX_VALUE;
        long maxT2 = Long.MIN_VALUE;
        for (int x = 1; x <= 4_096; x++) {
            if (x % 10 != 0) {
                countI++;
                final String s = Integer.toString(x - 2_048);
                if (maxI == null || s.compareTo(maxI) > 0) {
                    maxI = s;
                }
            }
            if (x % 10 != 1) {
                final long scaled = (x - 2_048L) * 2_500L;
                sumD += scaled;
                if (scaled < minD) {
                    minD = scaled;
                }
            }
            if (x % 10 != 2) {
                final long ns = (x % 10) * 1_000_000_000L + 123L;
                if (ns < minVs) {
                    minVs = ns;
                }
                if (ns > maxVs) {
                    maxVs = ns;
                }
            }
            if (x % 10 != 3) {
                final long ns = x * 1_000_000L;
                if (ns < minT2) {
                    minT2 = ns;
                }
                if (ns > maxT2) {
                    maxT2 = ns;
                }
            }
        }
        final StringSink sink = new StringSink();
        sink.put("count\tcount1\tmax\tsum\tmin\tmin1\tmax1\tmin2\tmax2\n");
        sink.put(4_096).put('\t').put(countI).put('\t').put(maxI).put('\t');
        Decimals.append(sumD, 18, 4, sink);
        sink.put('\t');
        Decimals.append(minD, 18, 4, sink);
        sink.put('\t');
        NanosTimestampDriver.INSTANCE.append(sink, minVs);
        sink.put('\t');
        NanosTimestampDriver.INSTANCE.append(sink, maxVs);
        sink.put('\t');
        NanosTimestampDriver.INSTANCE.append(sink, minT2);
        sink.put('\t');
        NanosTimestampDriver.INSTANCE.append(sink, maxT2);
        sink.put('\n');
        return sink.toString();
    }

    private static String[] expectedNativeMorselQueries() throws Exception {
        final String header = "a\tv\ts\td\tstr\tts\ts2\n";
        final long extraTs = MicrosFormatUtils.parseTimestamp("1970-01-03T12:00:00.000000Z");
        final StringSink rowBuf = new StringSink();
        final String[] rows = new String[20_001];
        for (int x = 1; x <= 20_000; x++) {
            rowBuf.clear();
            rowBuf.put(x).put('\t').put('v').put(x).put('\t').put('s').put(x % 7).put('\t');
            Numbers.append(rowBuf, x * 0.5);
            rowBuf.put('\t').put("str").put(x).put('\t');
            MicrosTimestampDriver.INSTANCE.append(rowBuf, (x - 1) * 10_000_000L);
            rowBuf.put("\t\n");
            rows[x - 1] = rowBuf.toString();
        }
        rowBuf.clear();
        rowBuf.put("20001\t\t\tnull\t\t");
        MicrosTimestampDriver.INSTANCE.append(rowBuf, extraTs);
        rowBuf.put("\tq\n");
        rows[20_000] = rowBuf.toString();

        final String[] out = new String[14];
        final StringBuilder sb = new StringBuilder();
        // 0: SELECT * FROM t
        sb.setLength(0);
        sb.append(header);
        for (String r : rows) {
            sb.append(r);
        }
        out[0] = sb.toString();
        // 1: SELECT * FROM t ORDER BY ts DESC
        sb.setLength(0);
        sb.append(header);
        for (int i = rows.length - 1; i >= 0; i--) {
            sb.append(rows[i]);
        }
        out[1] = sb.toString();
        // 2: SELECT * FROM t WHERE a % 3 = 0
        sb.setLength(0);
        sb.append(header);
        for (int x = 1; x <= 20_001; x++) {
            if (x % 3 == 0) {
                sb.append(rows[x - 1]);
            }
        }
        out[2] = sb.toString();
        // 3: SELECT * FROM t WHERE a % 3 = 0 ORDER BY ts DESC
        sb.setLength(0);
        sb.append(header);
        for (int x = 20_001; x >= 1; x--) {
            if (x % 3 == 0) {
                sb.append(rows[x - 1]);
            }
        }
        out[3] = sb.toString();
        // 4: SELECT * FROM t LIMIT 1_000, 1_500
        sb.setLength(0);
        sb.append(header);
        for (int i = 1_000; i < 1_500; i++) {
            sb.append(rows[i]);
        }
        out[4] = sb.toString();
        // 5: SELECT * FROM t LIMIT -25
        sb.setLength(0);
        sb.append(header);
        for (int i = rows.length - 25; i < rows.length; i++) {
            sb.append(rows[i]);
        }
        out[5] = sb.toString();
        // 6: SELECT * FROM t WHERE s = 's3'
        sb.setLength(0);
        sb.append(header);
        for (int x = 1; x <= 20_000; x++) {
            if (x % 7 == 3) {
                sb.append(rows[x - 1]);
            }
        }
        out[6] = sb.toString();
        // 7: SELECT * FROM t WHERE s IN ('s1', 's5') ORDER BY ts DESC
        sb.setLength(0);
        sb.append(header);
        for (int x = 20_000; x >= 1; x--) {
            if (x % 7 == 1 || x % 7 == 5) {
                sb.append(rows[x - 1]);
            }
        }
        out[7] = sb.toString();
        // 8: SELECT * FROM t WHERE s = 's2' AND a > 10_000
        sb.setLength(0);
        sb.append(header);
        for (int x = 10_001; x <= 20_000; x++) {
            if (x % 7 == 2) {
                sb.append(rows[x - 1]);
            }
        }
        out[8] = sb.toString();
        // 9: SELECT * FROM t LATEST ON ts PARTITION BY s ORDER BY s
        sb.setLength(0);
        sb.append(header);
        sb.append(rows[20_000]); // s = NULL first
        for (int rem = 0; rem < 7; rem++) {
            int lastX = 20_000;
            while (lastX % 7 != rem) {
                lastX--;
            }
            sb.append(rows[lastX - 1]);
        }
        out[9] = sb.toString();
        // 10: SELECT s, count(), sum(a), max(v), min(d) FROM t GROUP BY s ORDER BY s
        final StringSink grp = new StringSink();
        grp.put("s\tcount\tsum\tmax\tmin\n");
        grp.put("\t1\t20001\t\tnull\n");
        for (int rem = 0; rem < 7; rem++) {
            long cnt = 0;
            long sumA = 0;
            String maxV = null;
            double minD = Double.POSITIVE_INFINITY;
            for (int x = 1; x <= 20_000; x++) {
                if (x % 7 == rem) {
                    cnt++;
                    sumA += x;
                    final String v = "v" + x;
                    if (maxV == null || v.compareTo(maxV) > 0) {
                        maxV = v;
                    }
                    final double d = x * 0.5;
                    if (d < minD) {
                        minD = d;
                    }
                }
            }
            grp.put('s').put(rem).put('\t').put(cnt).put('\t').put(sumA).put('\t').put(maxV).put('\t');
            Numbers.append(grp, minD);
            grp.put('\n');
        }
        out[10] = grp.toString();
        // 11: SELECT * FROM t ORDER BY v DESC LIMIT 30
        final List<Integer> orderByV = new ArrayList<>(20_000);
        for (int x = 1; x <= 20_000; x++) {
            orderByV.add(x);
        }
        orderByV.sort(Comparator.comparing((Integer x) -> "v" + x).reversed());
        sb.setLength(0);
        sb.append(header);
        for (int i = 0; i < 30; i++) {
            sb.append(rows[orderByV.get(i) - 1]);
        }
        out[11] = sb.toString();
        // 12: SELECT * FROM t WHERE s2 IS NULL
        sb.setLength(0);
        sb.append(header);
        for (int i = 0; i < 20_000; i++) {
            sb.append(rows[i]);
        }
        out[12] = sb.toString();
        // 13: SELECT * FROM t WHERE s2 = 'q'
        out[13] = header + rows[20_000];
        return out;
    }

    private static String expectedNegatedSum(int n, int mod, int rem) {
        long cnt = 0;
        double sum = 0.0;
        for (int x = 1; x <= n; x++) {
            if (x % mod == rem) {
                cnt++;
                sum += -x * 0.5;
            }
        }
        final StringSink sink = new StringSink();
        sink.put("c\tsd\n").put(cnt).put('\t');
        Numbers.append(sink, sum);
        sink.put('\n');
        return sink.toString();
    }

    private static String expectedReadParquetAgg() {
        long sumX = 5_001;
        String maxV = null;
        double sumD = 0.0;
        double sumArr2 = 0.0;
        for (int x = 1; x <= 5_000; x++) {
            sumX += x;
            final String v = "v" + x;
            if (maxV == null || v.compareTo(maxV) > 0) {
                maxV = v;
            }
            if (x % 10 != 0) {
                sumD += x * 0.5;
            }
            sumArr2 += -x;
        }
        final StringSink sink = new StringSink();
        sink.put("count\tsum\tmax\tsum1\tsum2\n");
        sink.put(5_001).put('\t').put(sumX).put('\t').put(maxV).put('\t');
        Numbers.append(sink, sumD);
        sink.put('\t');
        Numbers.append(sink, sumArr2);
        sink.put('\n');
        return sink.toString();
    }

    /**
     * Runs {@code runnable} with the one driver of a context without workers, then with the drivers of four workers.
     */
    /**
     * Runs an execution of {@code factory}, which reads x from 1 to 4_096, holding every batch it reads until it ends
     * when {@code isHolding}, and returns its evidence.
     */
    private static PlanAnalysis readHoldingBatches(RecordCursorFactory factory, boolean isHolding) throws SqlException {
        final ObjList<QuietCloseable> held = new ObjList<>();
        try (BatchMetrics evidence = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
            long expected = 0;
            while (result.ensureRows()) {
                if (isHolding) {
                    held.add(Objects.requireNonNull(Objects.requireNonNull(result.denseColumn(1)).retainData()));
                }
                while (result.remaining() > 0) {
                    Assert.assertEquals(++expected, result.nextRow().getLong(0));
                }
            }
            Assert.assertEquals(4_096, expected);
            return evidence.metrics();
        } finally {
            Misc.freeObjList(held);
        }
    }

    private static void runSerialAndParallel(CustomisableRunnable runnable) throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                runnable.run(engine, compiler, sqlExecutionContext);
            }
        });
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("morsel-source-frame", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                runnable,
                configuration,
                LOG
        ));
    }

    /**
     * Serves partition {@code partitionIndex} of Parquet table {@code tableName} remotely: its {@code _pm} stays on
     * local disk and its data.parquet goes.
     */
    private static void serveRemotely(CairoEngine engine, String tableName, int partitionIndex) {
        final TableToken token = engine.verifyTableName(tableName);
        final long partitionTimestamp;
        final long partitionNameTxn;
        try (TableWriter writer = engine.getWriter(token, "remote")) {
            final TxWriter tx = writer.getTxWriter();
            partitionTimestamp = tx.getPartitionTimestampByIndex(partitionIndex);
            partitionNameTxn = tx.getPartitionNameTxn(partitionIndex);
            tx.setPartitionParquetGenerated(partitionIndex, false);
            tx.setPartitionRemote(partitionIndex, true);
            tx.bumpPartitionTableVersion();
            tx.commit(writer.getDenseSymbolMapWriters());
        }
        try (Path path = new Path()) {
            path.of(engine.getConfiguration().getDbRoot()).concat(token);
            TableUtils.setPathForParquetPartition(path, ColumnType.TIMESTAMP, PartitionBy.DAY, partitionTimestamp, partitionNameTxn);
            Assert.assertTrue(engine.getConfiguration().getFilesFacade().removeQuiet(path.$()));
        }
    }
}
