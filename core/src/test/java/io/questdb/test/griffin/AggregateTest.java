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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.groupby.vect.GroupByRecordCursorFactory;
import io.questdb.mp.MCSequence;
import io.questdb.mp.RingQueue;
import io.questdb.mp.Worker;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Rosti;
import io.questdb.std.RostiAllocFacade;
import io.questdb.std.RostiAllocFacadeImpl;
import io.questdb.std.Unsafe;
import io.questdb.tasks.VectorAggregateTask;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.cairo.TableModel;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class AggregateTest extends AbstractCairoTest {
    private static final int PAGE_FRAME_MAX_ROWS = 100;
    private static final Rnd rnd = TestUtils.generateRandom(null);
    private static final String VECT_SUM_DDL = "CREATE TABLE tab AS (SELECT CASE WHEN x % 5 = 0 THEN NULL ELSE (x % 3)::INT END i, x l FROM long_sequence(1_000))";
    private static final String VECT_SUM_QUERY = "SELECT i, sum(l) FROM tab";
    private final boolean enableParallelGroupBy;
    private int timestampType;
    private String timestampTypeName;

    public AggregateTest() {
        this.enableParallelGroupBy = TestUtils.generateRandom(LOG).nextBoolean();
    }

    @Override
    @Before
    public void setUp() {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, PAGE_FRAME_MAX_ROWS);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_ENABLED, String.valueOf(enableParallelGroupBy));
        super.setUp();
        timestampType = rnd.nextBoolean() ? ColumnType.TIMESTAMP_MICRO : ColumnType.TIMESTAMP_NANO;
        this.timestampTypeName = ColumnType.nameOf(timestampType);
    }

    @Test
    public void testAggByHourReoptimization() throws Exception {
        assertQuery("""
                SELECT hour(ts), sum(amount)
                FROM trades
                WHERE symbol = 'BTC-USD' \
                AND ts > dateadd('d', -1, to_timestamp('2018-01-02T01:30:40', 'yyyy-MM-ddTHH:mm:ss') )
                ORDER BY hour ASC""").ddl("CREATE TABLE trades AS " +
                "(select 'BTC-USD'::symbol symbol, 'Buy'::symbol side, 1.0 price, 2.0 amount, to_timestamp('2018-01-01T14:11:40', 'yyyy-MM-ddTHH:mm:ss') as ts " +
                " from long_sequence(1) ) " +
                " timestamp(ts) ").expectSize().returns("""
                hour\tsum
                14\t2.0
                """);

        assertQuery("""
                SELECT hour(ts), sum(amount)
                FROM trades
                WHERE symbol = 'BTC-USD' \
                AND ts > dateadd('d', -1, to_timestamp('2018-01-02T01:30:40', 'yyyy-MM-ddTHH:mm:ss') )
                ORDER BY hour ASC""").ddl("CREATE TABLE trades_ns AS " +
                "(select 'BTC-USD'::symbol symbol, 'Buy'::symbol side, 1.0 price, 2.0 amount, to_timestamp_ns('2018-01-01T14:11:40', 'yyyy-MM-ddTHH:mm:ss') as ts " +
                " from long_sequence(1) ) " +
                " timestamp(ts) ").expectSize().returns("""
                hour\tsum
                14\t2.0
                """);
    }

    @Test
    public void testCountAggregationWithConst() throws Exception {
        TableModel tt1 = new TableModel(configuration, "tt1", PartitionBy.DAY);
        tt1.col("tts", ColumnType.LONG).timestamp("ts", timestampType);
        createPopulateTable(tt1, 100, "2020-01-01", 2);
        String expected = replaceTimestampSuffix1("""
                ts\tcount
                2020-01-01T00:28:47.990000Z:TIMESTAMP\t51:LONG
                2020-01-02T00:28:47.990000Z:TIMESTAMP\t49:LONG
                """, timestampTypeName).replaceAll("TIMESTAMP", timestampTypeName);

        String sql = "select ts, count() from tt1 SAMPLE BY d ALIGN TO FIRST OBSERVATION";

        assertSqlWithTypes(expected, sql);
    }

    @Test
    public void testCountAggregations() throws Exception {
        TableModel tt1 = new TableModel(configuration, "tt1", PartitionBy.NONE);
        tt1.col("tts", ColumnType.LONG);
        AbstractCairoTest.create(tt1);

        String expected = """
                max\tcount
                null:LONG\t0:LONG
                """;
        String sql = "select max(tts), count() from tt1";

        assertSqlWithTypes(expected, sql);
        assertSqlWithTypes(expected, sql + " where now() > '1000-01-01'");

        expected = """
                count
                0:LONG
                """;
        sql = "select count() from tt1";
        assertSqlWithTypes(expected, sql);
        assertSqlWithTypes(expected, sql + " where now() > '1000-01-01'");
    }

    @Test
    public void testCountAggregationsWithTypes() throws Exception {
        String[] aggregateFunctions = {"count"};
        TypeVal[] aggregateColTypes = {
                new TypeVal(ColumnType.INT, "0:LONG", "1:LONG"),
                new TypeVal(ColumnType.LONG, "0:LONG", "1:LONG"),
                new TypeVal(ColumnType.FLOAT, "0:LONG", "1:LONG"),
                new TypeVal(ColumnType.DOUBLE, "0:LONG", "1:LONG"),
                new TypeVal(ColumnType.STRING, "0:LONG", "1:LONG"),
                new TypeVal(ColumnType.SYMBOL, "0:LONG", "1:LONG"),
                new TypeVal(ColumnType.LONG256, "0:LONG", "1:LONG"),
                new TypeVal(ColumnType.IPv4, "0:LONG", "1:LONG"),
                new TypeVal(ColumnType.UUID, "0:LONG", "1:LONG"),
                new TypeVal(ColumnType.getGeoHashTypeWithBits(3), "0:LONG", "1:LONG"),
                new TypeVal(ColumnType.getGeoHashTypeWithBits(10), "0:LONG", "1:LONG"),
                new TypeVal(ColumnType.getGeoHashTypeWithBits(20), "0:LONG", "1:LONG"),
                new TypeVal(ColumnType.getGeoHashTypeWithBits(60), "0:LONG", "1:LONG")
        };

        testAggregations(aggregateFunctions, aggregateColTypes);
    }

    @Test
    public void testCountCaseInsensitive() throws Exception {
        TableModel tt1 = new TableModel(configuration, "tt1", PartitionBy.DAY);
        tt1.col("tts", ColumnType.LONG).timestamp("ts", timestampType)
                .col("ID", ColumnType.LONG);
        createPopulateTable(tt1, 100, "2020-01-01", 2);
        String expected = replaceTimestampSuffix1("""
                ts\tcount
                2020-01-01T00:28:47.990000Z:TIMESTAMP\t1:LONG
                2020-01-01T00:57:35.980000Z:TIMESTAMP\t1:LONG
                """, timestampTypeName).replaceAll("TIMESTAMP", timestampTypeName);
        String sql = "select ts, count() from tt1 WHERE id > 0 ORDER BY ts LIMIT 2";

        assertSqlWithTypes(expected, sql);
    }

    @Test
    public void testCountDistinctAggregationsWithTypes() throws Exception {
        String[] aggregateFunctions = {"count_distinct"};
        TypeVal[] aggregateColTypes = {
                new TypeVal(ColumnType.INT, "0:LONG", "1:LONG"),
                new TypeVal(ColumnType.LONG, "0:LONG", "1:LONG"),
                new TypeVal(ColumnType.STRING, "0:LONG", "1:LONG"),
                new TypeVal(ColumnType.SYMBOL, "0:LONG", "1:LONG"),
                new TypeVal(ColumnType.LONG256, "0:LONG", "1:LONG"),
                new TypeVal(ColumnType.IPv4, "0:LONG", "1:LONG"),
                new TypeVal(ColumnType.UUID, "0:LONG", "1:LONG")
        };

        testAggregations(aggregateFunctions, aggregateColTypes);
    }

    @Test
    public void testFirstAggregationsWithTypes() throws Exception {
        String[] aggregateFunctions = {"first"};
        TypeVal[] aggregateColTypes = {
                new TypeVal(ColumnType.SYMBOL, ":SYMBOL", ":SYMBOL"),
                new TypeVal(ColumnType.BOOLEAN, "false:BOOLEAN", "false:BOOLEAN"),
                new TypeVal(ColumnType.BYTE, "0:BYTE", "0:BYTE"),
                new TypeVal(ColumnType.CHAR, ":CHAR", ":CHAR"),
                new TypeVal(ColumnType.SHORT, "0:SHORT", "0:SHORT"),
                new TypeVal(ColumnType.INT, "null:INT", "null:INT"),
                new TypeVal(ColumnType.LONG, "null:LONG", "null:LONG"),
                new TypeVal(ColumnType.DATE, ":DATE", ":DATE"),
                new TypeVal(ColumnType.TIMESTAMP_MICRO, ":TIMESTAMP", ":TIMESTAMP"),
                new TypeVal(ColumnType.TIMESTAMP_NANO, ":TIMESTAMP_NS", ":TIMESTAMP_NS"),
                new TypeVal(ColumnType.FLOAT, "null:FLOAT", "null:FLOAT"),
                new TypeVal(ColumnType.DOUBLE, "null:DOUBLE", "null:DOUBLE"),
                new TypeVal(ColumnType.IPv4, ":IPv4", ":IPv4"),
                new TypeVal(ColumnType.UUID, ":UUID", ":UUID"),
                new TypeVal(ColumnType.getGeoHashTypeWithBits(3), ":GEOHASH(3b)", ":GEOHASH(3b)"),
                new TypeVal(ColumnType.getGeoHashTypeWithBits(10), ":GEOHASH(2c)", ":GEOHASH(2c)"),
                new TypeVal(ColumnType.getGeoHashTypeWithBits(20), ":GEOHASH(4c)", ":GEOHASH(4c)"),
                new TypeVal(ColumnType.getGeoHashTypeWithBits(60), ":GEOHASH(12c)", ":GEOHASH(12c)")
        };

        testAggregations(aggregateFunctions, aggregateColTypes);
    }

    @Test
    public void testFirstLastAggregationsNotSupported() {
        String[] aggregateFunctions = {"first"};
        TypeVal[] aggregateColTypes = {new TypeVal(ColumnType.BINARY, ":BINARY", ":BINARY")};

        try {
            testAggregations(aggregateFunctions, aggregateColTypes);
            Assert.fail();
        } catch (SqlException e) {
            Assert.assertEquals(7, e.getPosition());
            TestUtils.assertContains(e.getFlyweightMessage(), "there is no matching function `first` with the argument types: (BINARY)");
        }
    }

    @Test
    public void testFirstLastNotNullAggregationsWithTypes() throws Exception {
        String[] aggregateFunctions = {"first_not_null", "last_not_null"};
        TypeVal[] aggregateColTypes = {
                new TypeVal(ColumnType.SYMBOL, ":SYMBOL", "abc:SYMBOL"),
                new TypeVal(ColumnType.CHAR, ":CHAR", "a:CHAR"),
                new TypeVal(ColumnType.INT, "null:INT", "1:INT"),
                new TypeVal(ColumnType.LONG, "null:LONG", "1:LONG"),
                new TypeVal(ColumnType.DATE, ":DATE", "1970-01-01T00:00:00.001Z:DATE"),
                new TypeVal(ColumnType.TIMESTAMP_MICRO, ":TIMESTAMP", "1970-01-01T00:00:00.000001Z:TIMESTAMP"),
                new TypeVal(ColumnType.TIMESTAMP_NANO, ":TIMESTAMP_NS", "1970-01-01T00:00:00.000000001Z:TIMESTAMP_NS"),
                new TypeVal(ColumnType.FLOAT, "null:FLOAT", "1.0:FLOAT"),
                new TypeVal(ColumnType.DOUBLE, "null:DOUBLE", "1.0:DOUBLE"),
                new TypeVal(ColumnType.IPv4, ":IPv4", "0.0.0.1:IPv4"),
                new TypeVal(ColumnType.UUID, ":UUID", "00000000-0000-0001-0000-000000000001:UUID"),
                new TypeVal(ColumnType.getGeoHashTypeWithBits(3), ":GEOHASH(3b)", "001:GEOHASH(3b)"),
                new TypeVal(ColumnType.getGeoHashTypeWithBits(10), ":GEOHASH(2c)", "01:GEOHASH(2c)"),
                new TypeVal(ColumnType.getGeoHashTypeWithBits(20), ":GEOHASH(4c)", "0001:GEOHASH(4c)"),
                new TypeVal(ColumnType.getGeoHashTypeWithBits(60), ":GEOHASH(12c)", "000000000001:GEOHASH(12c)")
        };

        testAggregations(aggregateFunctions, aggregateColTypes);
    }

    @Test
    public void testGroupByWithIndexedSymbolKey() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("""
                    CREATE TABLE records (
                      ts #TIMESTAMP,
                      account_uuid SYMBOL INDEX,
                      requests LONG
                    ) timestamp (ts)""", timestampTypeName);

            execute("insert into records select dateadd('m',x::int,'2023-02-01T00:00:00.000000'), 's' || x/100, x/100 from long_sequence(399)");

            String query = "select account_uuid, sum(requests) request_count " +
                    "from records " +
                    "where ts > '2023-02-01' " +
                    "    and ts < '2023-02-02' " +
                    "order by 1 asc";

            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("Encode sort light\n" +
                            "  keys: [account_uuid]\n" +
                            // ORDER BY on the indexed symbol no longer compiles to an index row cursor, and a
                            // plain frame scan makes the vector aggregate path eligible again - so this line
                            // follows the randomized cairo.sql.parallel.groupby.enabled setting
                            (enableParallelGroupBy
                                    ? "    GroupBy vectorized: true workers: " + sqlExecutionContext.getSharedQueryWorkerCount() + "\n"
                                    : "    GroupBy vectorized: false\n") +
                            "      keys: [account_uuid]\n" +
                            "      values: [sum(requests)]\n" +
                            "        PageFrame\n" +
                            "            Row forward scan\n" +
                            "            Interval forward scan on: records\n" +
                            (ColumnType.isTimestampMicro(timestampType) ?
                                    "              intervals: [(\"2023-02-01T00:00:00.000001Z\",\"2023-02-01T23:59:59.999999Z\")]\n"
                                    : "              intervals: [(\"2023-02-01T00:00:00.000000001Z\",\"2023-02-01T23:59:59.999999999Z\")]\n"))
                    .withBatchPlan("----------------------------------------------\n" +
                            "| Id | Operation         | Table   | Workers |\n" +
                            "----------------------------------------------\n" +
                            "|  0 | Sort              |         |       1 |\n" +
                            "|  1 | └─Group By        |         |       1 |\n" +
                            "|* 2 |   └─Interval Scan | records |       1 |\n" +
                            "----------------------------------------------\n" +
                            "\n" +
                            "  0 - keys: [account_uuid]\n" +
                            "  1 - keys: [account_uuid]\n" +
                            "      values: [sum(requests) AS request_count]\n" +
                            (ColumnType.isTimestampMicro(timestampType)
                                    ? "  2 - intervals: ts in [2023-02-01T00:00:00.000001Z, 2023-02-02)\n"
                                    : "  2 - intervals: ts in [2023-02-01T00:00:00.000000001Z, 2023-02-02)\n"))
                    .returns("""
                            account_uuid\trequest_count
                            s0\t0
                            s1\t100
                            s2\t200
                            s3\t300
                            """);
        });
    }

    @Test
    public void testGroupByWithSymbolKey1() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE records (\n" +
                    "  ts " + timestampTypeName + ",\n" +
                    "  account_uuid SYMBOL,\n" +
                    "  requests LONG\n" +
                    ") timestamp (ts)");

            execute("insert into records select dateadd('m',x::int,'2023-02-01T00:00:00.000000'), 's' || x/100, x/100 from long_sequence(399)");

            String query = "select account_uuid, sum(requests) request_count " +
                    "from records " +
                    "where ts > '2023-02-01' " +
                    "    and ts < '2023-02-02' " +
                    "order by 1 asc";

            if (enableParallelGroupBy) {
                assertQuery(query)
                        .noLeakCheck()
                        .withBatchPlan("----------------------------------------------\n" +
                                "| Id | Operation         | Table   | Workers |\n" +
                                "----------------------------------------------\n" +
                                "|  0 | Sort              |         |       1 |\n" +
                                "|  1 | └─Group By        |         |       1 |\n" +
                                "|* 2 |   └─Interval Scan | records |       1 |\n" +
                                "----------------------------------------------\n" +
                                "\n" +
                                "  0 - keys: [account_uuid]\n" +
                                "  1 - keys: [account_uuid]\n" +
                                "      values: [sum(requests) AS request_count]\n" +
                                (ColumnType.isTimestampMicro(timestampType)
                                        ? "  2 - intervals: ts in [2023-02-01T00:00:00.000001Z, 2023-02-02)\n"
                                        : "  2 - intervals: ts in [2023-02-01T00:00:00.000000001Z, 2023-02-02)\n"))
                        .assertsPlan("Encode sort light\n" +
                                "  keys: [account_uuid]\n" +
                                "    GroupBy vectorized: true workers: 1\n" +
                                "      keys: [account_uuid]\n" +
                                "      values: [sum(requests)]\n" +
                                "        PageFrame\n" +
                                "            Row forward scan\n" +
                                "            Interval forward scan on: records\n" +
                                (ColumnType.isTimestampMicro(timestampType) ?
                                        "              intervals: [(\"2023-02-01T00:00:00.000001Z\",\"2023-02-01T23:59:59.999999Z\")]\n"
                                        : "              intervals: [(\"2023-02-01T00:00:00.000000001Z\",\"2023-02-01T23:59:59.999999999Z\")]\n"));
            }

            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            account_uuid\trequest_count
                            s0\t0
                            s1\t100
                            s2\t200
                            s3\t300
                            """);
        });
    }

    @Test
    public void testGroupByWithSymbolKey2() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("""
                    CREATE TABLE records (
                      ts #TIMESTAMP,
                      org_uuid SYMBOL,
                      account_uuid SYMBOL,
                      price DOUBLE
                    ) timestamp (ts)""", timestampTypeName);

            execute("insert into records select dateadd('m',x::int,'2023-02-01T00:00:00.000000'), 'o' || x/100, 's' || x/100, x/100 from long_sequence(399)");

            String query = "select org_uuid, account_uuid, sum(price) total_price " +
                    "from records " +
                    "where ts > '2023-02-01' " +
                    "    and ts < '2023-02-02' " +
                    "order by 1 asc";

            final String plan;
            if (enableParallelGroupBy) {
                plan = "Encode sort light\n" +
                        "  keys: [org_uuid]\n" +
                        "    Async Group By workers: 1\n" +
                        "      keys: [org_uuid,account_uuid]\n" +
                        "      values: [sum(price)]\n" +
                        "      filter: null\n" +
                        "        PageFrame\n" +
                        "            Row forward scan\n" +
                        "            Interval forward scan on: records\n" +
                        (ColumnType.isTimestampMicro(timestampType) ?
                                "              intervals: [(\"2023-02-01T00:00:00.000001Z\",\"2023-02-01T23:59:59.999999Z\")]\n"
                                : "              intervals: [(\"2023-02-01T00:00:00.000000001Z\",\"2023-02-01T23:59:59.999999999Z\")]\n");
            } else {
                plan = "Encode sort light\n" +
                        "  keys: [org_uuid]\n" +
                        "    GroupBy vectorized: false\n" +
                        "      keys: [org_uuid,account_uuid]\n" +
                        "      values: [sum(price)]\n" +
                        "        PageFrame\n" +
                        "            Row forward scan\n" +
                        "            Interval forward scan on: records\n" +
                        (ColumnType.isTimestampMicro(timestampType) ?
                                "              intervals: [(\"2023-02-01T00:00:00.000001Z\",\"2023-02-01T23:59:59.999999Z\")]\n"
                                : "              intervals: [(\"2023-02-01T00:00:00.000000001Z\",\"2023-02-01T23:59:59.999999999Z\")]\n");
            }
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .withPlan(plan)
                    .withBatchPlan("----------------------------------------------\n" +
                            "| Id | Operation         | Table   | Workers |\n" +
                            "----------------------------------------------\n" +
                            "|  0 | Sort              |         |       1 |\n" +
                            "|  1 | └─Group By        |         |       1 |\n" +
                            "|* 2 |   └─Interval Scan | records |       1 |\n" +
                            "----------------------------------------------\n" +
                            "\n" +
                            "  0 - keys: [org_uuid]\n" +
                            "  1 - keys: [org_uuid, account_uuid]\n" +
                            "      values: [sum(price) AS total_price]\n" +
                            (ColumnType.isTimestampMicro(timestampType)
                                    ? "  2 - intervals: ts in [2023-02-01T00:00:00.000001Z, 2023-02-02)\n"
                                    : "  2 - intervals: ts in [2023-02-01T00:00:00.000000001Z, 2023-02-02)\n"))
                    .returns("""
                            org_uuid\taccount_uuid\ttotal_price
                            o0\ts0\t0.0
                            o1\ts1\t100.0
                            o2\ts2\t200.0
                            o3\ts3\t300.0
                            """);
        });
    }

    @Test
    public void testHourDouble() throws Exception {
        assertQuery("select hour(ts), round(sum(val)) sum, round(ksum(val)) ksum, round(nsum(val)) nsum, min(val), max(val), round(avg(val)) avg, max(ts), min(ts) from tab order by 1").ddl("create table tab as (select timestamp_sequence(0, 100000)::" + timestampTypeName + " ts, rnd_double(2) val from long_sequence(100000))").expectSize().returns(replaceTimestampSuffix1("""
                hour\tsum\tksum\tnsum\tmin\tmax\tavg\tmax1\tmin1
                0\t15105.0\t15105.0\t15105.0\t1.8362081935174857E-5\t0.999916269120484\t1.0\t1970-01-01T00:59:59.900000Z\t1970-01-01T00:00:00.000000Z
                1\t15098.0\t15098.0\t15098.0\t3.921217994906634E-5\t0.9999575311567217\t1.0\t1970-01-01T01:59:59.900000Z\t1970-01-01T01:00:00.000000Z
                2\t11642.0\t11642.0\t11642.0\t1.8566421983501336E-5\t0.9999768905891359\t1.0\t1970-01-01T02:46:39.900000Z\t1970-01-01T02:00:00.000000Z
                """, timestampTypeName));
    }

    @Test
    public void testHourFiltered() throws Exception {
        assertQuery("select hour(ts), count() from tab where val < 0.5 order by 1").ddl("create table tab as (select timestamp_sequence(0, 100000)::" + timestampTypeName + " ts, rnd_double() val from long_sequence(100000))").expectSize().returns("""
                hour\tcount
                0\t17902
                1\t17892
                2\t14056
                """);
    }

    @Test
    public void testHourFilteredJoin() throws Exception {
        assertMemoryLeak(() -> {
            final String expected = """
                    hour\tcount
                    0\t122
                    """;

            execute("create table x as (select timestamp_sequence(0, 1000000)::" + timestampTypeName + " ts, rnd_int(0,100,0) val from long_sequence(100))");
            execute("create table y as (select timestamp_sequence(0, 1000000)::" + timestampTypeName + " ts, rnd_int(0,100,0) val from long_sequence(200))");
            execute("create table z as (select timestamp_sequence(0, 1000000)::" + timestampTypeName + " ts, rnd_int(0,100,0) val from long_sequence(300))");

            assertQuery("select hour(ts), count from " +
                    "(select z.ts, z.val from x join y on y.val = x.val join z on (val) where x.val > 50)" +
                    " where val > 70 order by 1").expectSize().returns(expected);
        });
    }

    @Test
    public void testHourFilteredUnion() throws Exception {
        assertQuery("select hour(ts), count from " +
                "(select * from tab where ts in '1970-01-01' union all select * from tab where ts in '1970-04-26')" +
                "where val < 0.5 order by 1").ddl("create table tab as (select timestamp_sequence(0, 1000000000)::" + timestampTypeName + " ts, rnd_double() val from long_sequence(100000))").expectSize().returns("""
                hour\tcount
                0\t7
                1\t2
                2\t4
                3\t1
                4\t3
                5\t4
                6\t1
                7\t4
                8\t3
                9\t3
                10\t4
                11\t2
                12\t1
                13\t3
                14\t5
                15\t4
                16\t3
                18\t3
                19\t3
                20\t5
                21\t4
                22\t1
                23\t2
                """);
    }

    @Test
    public void testHourInt() throws Exception {
        assertQuery("select hour(ts), count(), sum(val), min(val), max(val), avg(val) from tab order by 1").ddl("create table tab as (select timestamp_sequence(0, 100000)::" + timestampTypeName + " ts, rnd_int(-998, 889991, 2) val from long_sequence(100000))").expectSize().returns("""
                hour\tcount\tsum\tmin\tmax\tavg
                0\t36000\t13332495967\t-995\t889975\t445441.0466406067
                1\t36000\t13360114022\t-950\t889928\t444359.54307190847
                2\t28000\t10420189893\t-914\t889980\t444528.3858623779
                """);
    }

    @Test
    public void testHourLong() throws Exception {
        assertQuery("select hour(ts), count(), sum(val), min(val), max(val), avg(val) from tab order by 1").ddl("create table tab as (select timestamp_sequence(0, 100000)::" + timestampTypeName + " ts, rnd_long(-998, 889991, 2) val from long_sequence(100000))").expectSize().returns("""
                hour\tcount\tsum\tmin\tmax\tavg
                0\t36000\t13265789485\t-988\t889951\t443212.3712872941
                1\t36000\t13359838134\t-997\t889948\t444350.36699261627
                2\t28000\t10444993989\t-992\t889982\t445586.53594129946
                """);
    }

    @Test
    public void testHourLong256() throws Exception {
        assertQuery("select hour(ts), count(), sum(val) from tab order by 1").ddl("create table tab as (select timestamp_sequence(0, 100000) ts, cast(9223372036854775807 as long256) val from long_sequence(100000))").expectSize().returns("""
                hour\tcount\tsum
                0\t36000\t0x464fffffffffffff7360
                1\t36000\t0x464fffffffffffff7360
                2\t28000\t0x36afffffffffffff92a0
                """);
    }

    @Test
    public void testHourLongMissingFunctions() throws Exception {
        assertQuery("select hour(ts), ksum(val), nsum(val) from tab order by 1").ddl("create table tab as (select timestamp_sequence(0, 100000)::" + timestampTypeName + " ts, rnd_long(-998, 889991, 2) val from long_sequence(100000))").expectSize().returns("""
                hour\tksum\tnsum
                0\t1.3265789485E10\t1.3265789485E10
                1\t1.3359838134E10\t1.3359838134E10
                2\t1.0444993989E10\t1.0444993989E10
                """);
    }

    @Test
    public void testHourPossibleBugfix() throws Exception {
        assertQuery("select hour(ts), sum(val), ksum(val), nsum(val), min(val), max(val), avg(val) from tab order by 1").ddl("create table tab as (select timestamp_sequence(0, 100000)::" + timestampTypeName + " ts, rnd_long(-998, 889991, 2) val from long_sequence(100000))").expectSize().returns("""
                hour\tsum\tksum\tnsum\tmin\tmax\tavg
                0\t13265789485\t1.3265789485E10\t1.3265789485E10\t-988\t889951\t443212.3712872941
                1\t13359838134\t1.3359838134E10\t1.3359838134E10\t-997\t889948\t444350.36699261627
                2\t10444993989\t1.0444993989E10\t1.0444993989E10\t-992\t889982\t445586.53594129946
                """);
    }

    @Test
    public void testIntSymbolAddBothMidTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1 from long_sequence(1000000))");
            execute("alter table tab add column s2 symbol");
            execute("alter table tab add column val double");
            execute("insert into tab select null, rnd_symbol('a1','a2','a3', null), rnd_double(2) from long_sequence(1000000)");

            assertQuery("select s2, sum(val) from tab order by s2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s2\tsum
                            \t104083.77969067449
                            a1\t103982.62399952614
                            a2\t104702.89752880299
                            a3\t104299.02298329721
                            """);
        });
    }

    @Test
    public void testIntSymbolAddKeyMidTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1, rnd_double(2) val from long_sequence(1000000))");
            execute("alter table tab add column s2 symbol cache");
            execute("insert into tab select rnd_symbol('s1','s2','s3', null), rnd_double(2), rnd_symbol('a1','a2','a3', null) s2 from long_sequence(1000000)");

            Record[] expected = new Record[]{
                    new Record() {
                        @Override
                        public double getDouble(int col) {
                            return 520447.6629968713;
                        }

                        @Override
                        public CharSequence getSymA(int col) {
                            return null;
                        }
                    },
                    new Record() {
                        @Override
                        public double getDouble(int col) {
                            return 104308.65839619507;
                        }

                        @Override
                        public CharSequence getSymA(int col) {
                            return "a1";
                        }
                    },
                    new Record() {
                        @Override
                        public double getDouble(int col) {
                            return 104559.2867475151;
                        }

                        @Override
                        public CharSequence getSymA(int col) {
                            return "a2";
                        }
                    },
                    new Record() {
                        @Override
                        public double getDouble(int col) {
                            return 104044.11326997809;
                        }

                        @Override
                        public CharSequence getSymA(int col) {
                            return "a3";
                        }
                    },
            };
            assertQuery("select s2, sum(val) from tab order by s2")
                    .returnsRecords(expected);
        });
    }

    @Test
    public void testIntSymbolAddValueMidTableAvgDouble() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1 from long_sequence(1000000))");
            execute("alter table tab add column val double");
            execute("insert into tab select rnd_symbol('a1','a2','a3', null), rnd_double(2) from long_sequence(1000000)");

            String expected = """
                    s1\tavg
                    \t0.5004990367891637
                    a1\t0.5000679244171367
                    a2\t0.5009444360765845
                    a3\t0.5009102098429884
                    s1\tnull
                    s2\tnull
                    s3\tnull
                    """;
            assertQuery("select s1, avg(val) from tab order by s1")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testIntSymbolAddValueMidTableAvgInt() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1 from long_sequence(1000000))");
            execute("alter table tab add column val int");
            execute("insert into tab select rnd_symbol('a1','a2','a3', null), rnd_int(0, 100000, 2) from long_sequence(1000000)");
            String expected = """
                    s1\tavg
                    \t49985.893055775494
                    a1\t50088.55552935175
                    a2\t49983.07087654782
                    a3\t50056.666352728615
                    s1\tnull
                    s2\tnull
                    s3\tnull
                    """;

            assertQuery("select s1, avg(val) from tab order by s1")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testIntSymbolAddValueMidTableAvgLong() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1 from long_sequence(1000000))");
            execute("alter table tab add column val long");
            execute("insert into tab select rnd_symbol('a1','a2','a3', null), rnd_long(-200, 100000, 2) from long_sequence(1000000)");

            String expected = """
                    s1\tavg
                    \t49882.75926752372
                    a1\t49866.12261939713
                    a2\t49846.02279713851
                    a3\t49881.23256562667
                    s1\tnull
                    s2\tnull
                    s3\tnull
                    """;
            assertQuery("select s1, avg(val) from tab order by s1")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testIntSymbolAddValueMidTableCount() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1 from long_sequence(1000000))");
            execute("alter table tab add column val long");
            execute("insert into tab select rnd_symbol('a1','a2','a3', null), rnd_long(33, 889992, 2) from long_sequence(1000000)");
            String expected = """
                    s1\tcount
                    \t500194
                    a1\t248976
                    a2\t250638
                    a3\t250099
                    s1\t249898
                    s2\t250010
                    s3\t250185
                    """;

            assertQuery("select s1, count() from tab order by s1")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testIntSymbolAddValueMidTableKSumDouble() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1 from long_sequence(1000000))");
            execute("alter table tab add column val double");
            execute("insert into tab select rnd_symbol('a1','a2','a3', null), rnd_double(2) from long_sequence(1000000)");
            String expected = """
                    s1\tksum
                    \t104084.0
                    a1\t103983.0
                    a2\t104703.0
                    a3\t104299.0
                    s1\tnull
                    s2\tnull
                    s3\tnull
                    """;

            assertQuery("select s1, round(ksum(val)) ksum from tab order by s1")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testIntSymbolAddValueMidTableMaxDate() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1 from long_sequence(1000000))");
            execute("alter table tab add column val date");
            execute("insert into tab select rnd_symbol('a1','a2','a3', null), rnd_long(33, 889992, 2) from long_sequence(1000000)");

            String expected = """
                    s1\tmax
                    \t1970-01-01T00:14:49.988Z
                    a1\t1970-01-01T00:14:49.992Z
                    a2\t1970-01-01T00:14:49.982Z
                    a3\t1970-01-01T00:14:49.988Z
                    s1\t
                    s2\t
                    s3\t
                    """;
            assertQuery("select s1, max(val) from tab order by s1")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testIntSymbolAddValueMidTableMaxDouble() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1 from long_sequence(1000000))");
            execute("alter table tab add column val double");
            execute("insert into tab select rnd_symbol('a1','a2','a3', null), rnd_double(2) from long_sequence(1000000)");
            String expected = """
                    s1\tmax
                    \t0.9999983440839832
                    a1\t0.9999894690287568
                    a2\t0.9999985075169716
                    a3\t0.9999835673064604
                    s1\tnull
                    s2\tnull
                    s3\tnull
                    """;

            assertQuery("select s1, max(val) from tab order by s1")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testIntSymbolAddValueMidTableMaxInt() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1 from long_sequence(1000000))");
            execute("alter table tab add column val int");
            execute("insert into tab select rnd_symbol('a1','a2','a3', null), rnd_int(33, 889992, 2) from long_sequence(1000000)");

            String expected = """
                    s1\tmax
                    \t889990
                    a1\t889991
                    a2\t889988
                    a3\t889992
                    s1\tnull
                    s2\tnull
                    s3\tnull
                    """;

            assertQuery("select s1, max(val) from tab order by s1")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testIntSymbolAddValueMidTableMaxLong() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1 from long_sequence(1000000))");
            execute("alter table tab add column val long");
            execute("insert into tab select rnd_symbol('a1','a2','a3', null), rnd_long(33, 889992, 2) from long_sequence(1000000)");

            String expected = """
                    s1\tmax
                    \t889988
                    a1\t889992
                    a2\t889982
                    a3\t889988
                    s1\tnull
                    s2\tnull
                    s3\tnull
                    """;

            assertQuery("select s1, max(val) from tab order by s1")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testIntSymbolAddValueMidTableMaxTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1 from long_sequence(1000000))");
            execute("alter table tab add column val timestamp");
            execute("insert into tab select rnd_symbol('a1','a2','a3', null), rnd_long(33, 889992, 2) from long_sequence(1000000)");

            String expected = """
                    s1\tmax
                    \t1970-01-01T00:00:00.889988Z
                    a1\t1970-01-01T00:00:00.889992Z
                    a2\t1970-01-01T00:00:00.889982Z
                    a3\t1970-01-01T00:00:00.889988Z
                    s1\t
                    s2\t
                    s3\t
                    """;
            assertQuery("select s1, max(val) from tab order by s1")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testIntSymbolAddValueMidTableMinDouble() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1 from long_sequence(1000000))");
            execute("alter table tab add column val double");
            execute("insert into tab select rnd_symbol('a1','a2','a3', null), rnd_double(2) from long_sequence(1000000)");

            String expected = """
                    s1\tmin
                    \t3.2007200990724627E-6
                    a1\t1.400472531098984E-5
                    a2\t1.0686711945373517E-6
                    a3\t8.125933586233813E-6
                    s1\tnull
                    s2\tnull
                    s3\tnull
                    """;

            assertQuery("select s1, min(val) from tab order by s1")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testIntSymbolAddValueMidTableMinInt() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1 from long_sequence(1000000))");
            execute("alter table tab add column val int");
            execute("insert into tab select rnd_symbol('a1','a2','a3', null), rnd_int(33, 889992, 2) from long_sequence(1000000)");
            String expected = """
                    s1\tmin
                    \t33
                    a1\t33
                    a2\t40
                    a3\t34
                    s1\tnull
                    s2\tnull
                    s3\tnull
                    """;

            assertQuery("select s1, min(val) from tab order by s1")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testIntSymbolAddValueMidTableMinLong() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1 from long_sequence(1000000))");
            execute("alter table tab add column val long");
            execute("insert into tab select rnd_symbol('a1','a2','a3', null), rnd_long(33, 889992, 2) from long_sequence(1000000)");

            String expected = """
                    s1\tmin
                    \t36
                    a1\t35
                    a2\t39
                    a3\t39
                    s1\tnull
                    s2\tnull
                    s3\tnull
                    """;

            assertQuery("select s1, min(val) from tab order by s1")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testIntSymbolAddValueMidTableNSumDouble() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1 from long_sequence(1000000))");
            execute("alter table tab add column val double");
            execute("insert into tab select rnd_symbol('a1','a2','a3', null), rnd_double(2) from long_sequence(1000000)");
            String expected = """
                    s1\tnsum
                    \t104083.77969067496
                    a1\t103982.62399952546
                    a2\t104702.89752880397
                    a3\t104299.02298329656
                    s1\tnull
                    s2\tnull
                    s3\tnull
                    """;

            assertQuery("select s1, nsum(val) from tab order by s1")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testIntSymbolAddValueMidTableSumDouble() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1 from long_sequence(1000000))");
            execute("alter table tab add column val double");
            execute("insert into tab select rnd_symbol('a1','a2','a3', null), rnd_double(2) from long_sequence(1000000)");

            String expected = """
                    s1\tsum
                    \t104083.77969067449
                    a1\t103982.62399952614
                    a2\t104702.89752880299
                    a3\t104299.02298329721
                    s1\tnull
                    s2\tnull
                    s3\tnull
                    """;
            assertQuery("select s1, sum(val) from tab order by s1")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testIntSymbolAddValueMidTableSumInt() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1 from long_sequence(1000000))");
            execute("alter table tab add column val int");
            execute("insert into tab select rnd_symbol('a1','a2','a3', null), rnd_int(-100, 100, 2) from long_sequence(1000000)");

            String expected = """
                    s1\tsum
                    \t-2472
                    a1\t-5133
                    a2\t-18204
                    a3\t175
                    s1\tnull
                    s2\tnull
                    s3\tnull
                    """;

            assertQuery("select s1, sum(val) from tab order by s1")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testIntSymbolAddValueMidTableSumLong() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1 from long_sequence(1000000))");
            execute("alter table tab add column val long");
            execute("insert into tab select rnd_symbol('a1','a2','a3', null), rnd_long(0, 100000, 2) from long_sequence(1000000)");

            assertQuery("select s1, sum(val) from tab order by s1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s1\tsum
                            \t10422383318
                            a1\t10382596338
                            a2\t10430027313
                            a3\t10391686269
                            s1\tnull
                            s2\tnull
                            s3\tnull
                            """);
        });
    }

    @Test
    public void testIntSymbolResolution() throws Exception {
        assertQuery("select s2, sum(val) from tab order by s2").ddl("create table tab as (select rnd_symbol('s1','s2','s3', null) s1, rnd_symbol('a1','a2','a3', null) s2, rnd_double(2) val from long_sequence(1000000))").expectSize().returns("""
                s2	sum
                	104119.880948161
                a1	103804.62242300605
                a2	104433.68659571148
                a3	104341.28852517322
                """);
    }

    @Test
    public void testIntSymbolSumAddKeyPartitioned() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1, rnd_double(2) val, timestamp_sequence(0, 1000000)::" + timestampTypeName + " t from long_sequence(1000000)) timestamp(t) partition by DAY");
            execute("alter table tab add column s2 symbol cache");
            execute("insert into tab select rnd_symbol('s1','s2','s3', null), rnd_double(2), timestamp_sequence(cast('1970-01-13T00:00:00.000000Z' as timestamp), 1000000), rnd_symbol('a1','a2','a3', null) s2 from long_sequence(1000000)");

            String expected = """
                    s2\tsum
                    \t520447.6629969
                    a1\t104308.6583962
                    a2\t104559.2867475
                    a3\t104044.11327
                    """;

            // test with key falling within null columns
            assertQuery("select s2, round(sum(val), 7) sum from tab order by s2")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testIntSymbolSumAddKeyTimeRange() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1, rnd_double(2) val, timestamp_sequence(0, 1000000)::" + timestampTypeName + " t from long_sequence(1000000)) timestamp(t) partition by DAY");
            execute("alter table tab add column s2 symbol cache");
            execute("insert into tab select rnd_symbol('s1','s2','s3', null), rnd_double(2), timestamp_sequence(cast('1970-01-13T00:00:00.000000Z' as timestamp), 1000000), rnd_symbol('a1','a2','a3', null) s2 from long_sequence(1000000)");

            // test with key falling within null columns
            Record[] expected = new Record[]{
                    new Record() {
                        @Override
                        public double getDouble(int col) {
                            return 106413.99769604905;
                        }

                        @Override
                        public CharSequence getSymA(int col) {
                            return null;
                        }
                    },
            };
            assertQuery("select s2, sum(val) from tab where t >= '1970-01-04T12:01' and t < '1970-01-07T11:00' order by s2")
                    .returnsRecords(expected);

            // test key on overlap
            Record[] expectedOverlap = new Record[]{
                    new Record() {
                        @Override
                        public double getDouble(int col) {
                            return 15636.977658744854;
                        }

                        @Override
                        public CharSequence getSymA(int col) {
                            return null;
                        }
                    },
                    new Record() {
                        @Override
                        public double getDouble(int col) {
                            return 13073.816187889399;
                        }

                        @Override
                        public CharSequence getSymA(int col) {
                            return "a1";
                        }
                    },
                    new Record() {
                        @Override
                        public double getDouble(int col) {
                            return 13240.269899560482;
                        }

                        @Override
                        public CharSequence getSymA(int col) {
                            return "a2";
                        }
                    },
                    new Record() {
                        @Override
                        public double getDouble(int col) {
                            return 13223.021189180576;
                        }

                        @Override
                        public CharSequence getSymA(int col) {
                            return "a3";
                        }
                    },
            };
            assertQuery("select s2, sum(val) from tab where t >= '1970-01-12T12:01' and t < '1970-01-14T11:00' order by s2")
                    .returnsRecords(expectedOverlap);
        });
    }

    @Test
    public void testIntSymbolSumAddValueTimeRange() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1, timestamp_sequence(0, 1000000)::" + timestampTypeName + "  t from long_sequence(1000000)) timestamp(t) partition by DAY");
            execute("alter table tab add column val double ");
            execute("insert into tab select rnd_symbol('s1','s2','s3', null), timestamp_sequence(cast('1970-01-13T00:00:00.000000Z' as timestamp), 1000000), rnd_double(2) from long_sequence(1000000)");

            // test with key falling within null columns
            assertQuery("select s1, sum(val) from tab where t > '1970-01-04T12:00' and t < '1970-01-07T11:00' order by s1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s1\tsum
                            \tnull
                            s1\tnull
                            s2\tnull
                            s3\tnull
                            """);

            assertQuery("select s1, round(sum(val), 8) as sum from tab where t > '1970-01-12T12:00' and t < '1970-01-14T11:00' order by s1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s1\tsum
                            \t13168.08843159
                            s1\t12972.77827527
                            s2\t13388.11832829
                            s3\t12929.34474745
                            """);
        });
    }

    @Test
    public void testIntSymbolSumTimeRange() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1, rnd_double(2) val, timestamp_sequence(0, 1000000)::" + timestampTypeName + "  t from long_sequence(1000000)) timestamp(t) partition by DAY");
            execute("alter table tab add column s2 symbol cache");
            execute("insert into tab select rnd_symbol('s1','s2','s3', null), rnd_double(2), timestamp_sequence(cast('1970-01-13T00:00:00.000000Z' as timestamp), 1000000), rnd_symbol('a1','a2','a3', null) s2 from long_sequence(1000000)");

            // test with key falling within null columns
            Record[] expected = new Record[]{
                    new Record() {
                        @Override
                        public double getDouble(int col) {
                            return 520447.6629968692;
                        }

                        @Override
                        public CharSequence getSymA(int col) {
                            return null;
                        }
                    },
                    new Record() {
                        @Override
                        public double getDouble(int col) {
                            return 104308.65839619662;
                        }

                        @Override
                        public CharSequence getSymA(int col) {
                            return "a1";
                        }
                    },
                    new Record() {
                        @Override
                        public double getDouble(int col) {
                            return 104559.28674751727;
                        }

                        @Override
                        public CharSequence getSymA(int col) {
                            return "a2";
                        }
                    },
                    new Record() {
                        @Override
                        public double getDouble(int col) {
                            return 104044.11326997768;
                        }

                        @Override
                        public CharSequence getSymA(int col) {
                            return "a3";
                        }
                    },
            };
            assertQuery("select s2, sum(val) from tab order by s2")
                    .returnsRecords(expected);
        });
    }

    @Test
    public void testLastAggregationsWithTypes() throws Exception {
        String[] aggregateFunctions = {"last"};
        TypeVal[] aggregateColTypes = {
                new TypeVal(ColumnType.SYMBOL, ":SYMBOL", "abc:SYMBOL"),
                new TypeVal(ColumnType.BOOLEAN, "false:BOOLEAN", "true:BOOLEAN"),
                new TypeVal(ColumnType.BYTE, "0:BYTE", "1:BYTE"),
                new TypeVal(ColumnType.CHAR, ":CHAR", "a:CHAR"),
                new TypeVal(ColumnType.SHORT, "0:SHORT", "1:SHORT"),
                new TypeVal(ColumnType.INT, "null:INT", "1:INT"),
                new TypeVal(ColumnType.LONG, "null:LONG", "1:LONG"),
                new TypeVal(ColumnType.DATE, ":DATE", "1970-01-01T00:00:00.001Z:DATE"),
                new TypeVal(ColumnType.TIMESTAMP_MICRO, ":TIMESTAMP", "1970-01-01T00:00:00.000001Z:TIMESTAMP"),
                new TypeVal(ColumnType.TIMESTAMP_NANO, ":TIMESTAMP_NS", "1970-01-01T00:00:00.000000001Z:TIMESTAMP_NS"),
                new TypeVal(ColumnType.FLOAT, "null:FLOAT", "1.0:FLOAT"),
                new TypeVal(ColumnType.DOUBLE, "null:DOUBLE", "1.0:DOUBLE"),
                new TypeVal(ColumnType.IPv4, ":IPv4", "0.0.0.1:IPv4"),
                new TypeVal(ColumnType.UUID, ":UUID", "00000000-0000-0001-0000-000000000001:UUID"),
                new TypeVal(ColumnType.getGeoHashTypeWithBits(3), ":GEOHASH(3b)", "001:GEOHASH(3b)"),
                new TypeVal(ColumnType.getGeoHashTypeWithBits(10), ":GEOHASH(2c)", "01:GEOHASH(2c)"),
                new TypeVal(ColumnType.getGeoHashTypeWithBits(20), ":GEOHASH(4c)", "0001:GEOHASH(4c)"),
                new TypeVal(ColumnType.getGeoHashTypeWithBits(60), ":GEOHASH(12c)", "000000000001:GEOHASH(12c)")
        };

        testAggregations(aggregateFunctions, aggregateColTypes);
    }

    @Test
    public void testMaxAggregationsWithTypes() throws Exception {
        String[] aggregateFunctions = {"max"};
        TypeVal[] aggregateColTypes = {
                new TypeVal(ColumnType.BYTE, "0:INT", "1:INT"),
                new TypeVal(ColumnType.CHAR, ":CHAR", "a:CHAR"),
                new TypeVal(ColumnType.SHORT, "0:INT", "1:INT"),
                new TypeVal(ColumnType.INT, "null:INT", "1:INT"),
                new TypeVal(ColumnType.LONG, "null:LONG", "1:LONG"),
                new TypeVal(ColumnType.DATE, ":DATE", "1970-01-01T00:00:00.001Z:DATE"),
                new TypeVal(ColumnType.TIMESTAMP_MICRO, ":TIMESTAMP", "1970-01-01T00:00:00.000001Z:TIMESTAMP"),
                new TypeVal(ColumnType.TIMESTAMP_NANO, ":TIMESTAMP_NS", "1970-01-01T00:00:00.000000001Z:TIMESTAMP_NS"),
                new TypeVal(ColumnType.FLOAT, "null:FLOAT", "1.0:FLOAT"),
                new TypeVal(ColumnType.DOUBLE, "null:DOUBLE", "1.0:DOUBLE"),
                new TypeVal(ColumnType.IPv4, ":IPv4", "0.0.0.1:IPv4")
        };

        testAggregations(aggregateFunctions, aggregateColTypes);
    }

    @Test
    public void testMinAggregationsWithTypes() throws Exception {
        String[] aggregateFunctions = {"min"};
        TypeVal[] aggregateColTypes = {
                new TypeVal(ColumnType.BYTE, "0:INT", "0:INT"),
                new TypeVal(ColumnType.CHAR, ":CHAR", "a:CHAR"),
                new TypeVal(ColumnType.SHORT, "0:INT", "0:INT"),
                new TypeVal(ColumnType.INT, "null:INT", "1:INT"),
                new TypeVal(ColumnType.LONG, "null:LONG", "1:LONG"),
                new TypeVal(ColumnType.DATE, ":DATE", "1970-01-01T00:00:00.001Z:DATE"),
                new TypeVal(ColumnType.TIMESTAMP_MICRO, ":TIMESTAMP", "1970-01-01T00:00:00.000001Z:TIMESTAMP"),
                new TypeVal(ColumnType.TIMESTAMP_NANO, ":TIMESTAMP_NS", "1970-01-01T00:00:00.000000001Z:TIMESTAMP_NS"),
                new TypeVal(ColumnType.FLOAT, "null:FLOAT", "1.0:FLOAT"),
                new TypeVal(ColumnType.DOUBLE, "null:DOUBLE", "1.0:DOUBLE"),
                new TypeVal(ColumnType.IPv4, ":IPv4", "0.0.0.1:IPv4")
        };

        testAggregations(aggregateFunctions, aggregateColTypes);
    }

    @Test
    public void testMinMaxDesignatedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table tab as (" +
                            "select timestamp_sequence('2024-01-01', 1000000)::" + timestampTypeName + " ts, x val " +
                            "from long_sequence(10000)" +
                            ") timestamp(ts) partition by DAY"
            );

            // min(ts) should return the first value (due to optimization)
            assertQuery("select min(ts) from tab").expectSize().returns(replaceTimestampSuffix1(
                    """
                            min
                            2024-01-01T00:00:00.000000Z
                            """,
                    timestampTypeName
            ));

            // max(ts) should return the last value (due to optimization)
            assertQuery("select max(ts) from tab").expectSize().returns(replaceTimestampSuffix1(
                    """
                            max
                            2024-01-01T02:46:39.000000Z
                            """,
                    timestampTypeName
            ));

            // both min and max together
            assertQuery("select min(ts), max(ts) from tab").noRandomAccess().expectSize().returns(replaceTimestampSuffix1(
                    """
                            min\tmax
                            2024-01-01T00:00:00.000000Z\t2024-01-01T02:46:39.000000Z
                            """,
                    timestampTypeName
            ));
        });
    }

    @Test
    public void testMinMaxDesignatedTimestampAsyncNonKeyed() throws Exception {
        Assume.assumeTrue(enableParallelGroupBy);
        assertMemoryLeak(() -> {
            execute("create table tab (ts timestamp, ashort short) timestamp(ts) partition by DAY");
            execute(
                    "insert into tab values " +
                            "(0::timestamp, 5::short), " +
                            "(1::timestamp, -3::short), " +
                            "(2::timestamp, 10::short), " +
                            "(3::timestamp, -7::short), " +
                            "(4::timestamp, 32_000::short)"
            );

            // first(short) has no vector aggregate equivalent, so SqlCodeGenerator routes
            // the query to the async non-keyed factory. Both timestamp aggregates carry
            // the designated flag there and skip the per-frame column scan via Unsafe
            // loads of the first and last rows.
            final String query = "SELECT min(ts), max(ts), first(ashort) FROM tab";
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Async Group By workers: 1
                              vectorized: true
                              values: [min_designated(ts),max_designated(ts),first(ashort)]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: tab
                            """)
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | tab   |       1 |
                            ---------------------------------------
                            
                              0 - values: [min(ts), max(ts), first(ashort)]
                            """)
                    .returns("""
                            min\tmax\tfirst
                            1970-01-01T00:00:00.000000Z\t1970-01-01T00:00:00.000004Z\t5
                            """);
        });
    }

    @Test
    public void testMinMaxDesignatedTimestampEmpty() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab (" +
                    "ts " + timestampTypeName + ", val long" +
                    ") timestamp(ts) partition by DAY");

            // Empty table should return nulls
            assertQuery("select min(ts), max(ts) from tab").noRandomAccess().expectSize().returns(replaceTimestampSuffix1(
                    """
                            min\tmax
                            \t
                            """,
                    timestampTypeName
            ));
        });
    }

    @Test
    public void testMinMaxDesignatedTimestampMultiplePartitions() throws Exception {
        assertMemoryLeak(() -> {
            // Create table spanning multiple partitions (days)
            execute(
                    "create table tab as (" +
                            "select timestamp_sequence('2024-01-01', 60000000)::" + timestampTypeName + " ts, x val " +
                            "from long_sequence(10000)" +
                            ") timestamp(ts) partition by DAY"
            );

            // min(ts) should return the first value
            assertQuery("select min(ts) from tab").expectSize().returns(replaceTimestampSuffix1(
                    """
                            min
                            2024-01-01T00:00:00.000000Z
                            """,
                    timestampTypeName
            ));

            // max(ts) should return the last value
            assertQuery("select max(ts) from tab").expectSize().returns(replaceTimestampSuffix1(
                    """
                            max
                            2024-01-07T22:39:00.000000Z
                            """,
                    timestampTypeName
            ));

            // both together
            assertQuery("select min(ts), max(ts) from tab").noRandomAccess().expectSize().returns(replaceTimestampSuffix1(
                    """
                            min\tmax
                            2024-01-01T00:00:00.000000Z\t2024-01-07T22:39:00.000000Z
                            """,
                    timestampTypeName
            ));
        });
    }

    @Test
    public void testMinMaxDesignatedTimestampSingleRow() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table tab as (" +
                            "select timestamp_sequence('2024-06-15T12:30:45', 1000000)::" + timestampTypeName + " ts, x val " +
                            "from long_sequence(1)" +
                            ") timestamp(ts) partition by DAY"
            );

            // min and max should return the same value for single row
            assertQuery("select min(ts), max(ts) from tab").noRandomAccess().expectSize().returns(replaceTimestampSuffix1(
                    """
                            min\tmax
                            2024-06-15T12:30:45.000000Z\t2024-06-15T12:30:45.000000Z
                            """,
                    timestampTypeName
            ));
        });
    }

    @Test
    public void testMinMaxNonDesignatedTimestamp() throws Exception {
        // Test that non-designated timestamp columns are still scanned correctly
        assertMemoryLeak(() -> {
            execute(
                    "create table tab as (" +
                            "select timestamp_sequence('2024-01-01', 1000000)::" + timestampTypeName + " ts, " +
                            "       timestamp_sequence('2024-06-01', -500000)::" + timestampTypeName + " other_ts, " +
                            "       x val " +
                            "from long_sequence(1000)" +
                            ") timestamp(ts) partition by DAY"
            );

            // min/max on designated timestamp (ts)
            assertQuery("select min(ts), max(ts) from tab").noRandomAccess().expectSize().returns(replaceTimestampSuffix1(
                    """
                            min\tmax
                            2024-01-01T00:00:00.000000Z\t2024-01-01T00:16:39.000000Z
                            """,
                    timestampTypeName
            ));

            // min/max on non-designated timestamp (other_ts) - values are descending
            // other_ts starts at 2024-06-01 and decreases by 500000 microseconds per row
            // So min is at the end (row 1000), max is at the beginning (row 1)
            assertQuery("select min(other_ts), max(other_ts) from tab").noRandomAccess().expectSize().returns(replaceTimestampSuffix1(
                    """
                            min\tmax
                            2024-05-31T23:51:40.500000Z\t2024-06-01T00:00:00.000000Z
                            """,
                    timestampTypeName
            ));
        });
    }

    @Test
    public void testMinMaxShort() throws Exception {
        Assume.assumeTrue(enableParallelGroupBy);
        assertMemoryLeak(() -> {
            execute("create table tab (skey string, ashort short, ts timestamp) timestamp(ts)");
            execute(
                    "insert into tab values " +
                            "('a', 5::short, 0::timestamp), " +
                            "('a', -3::short, 1::timestamp), " +
                            "('b', 10::short, 2::timestamp), " +
                            "('b', -7::short, 3::timestamp), " +
                            "('c', 0::short, 4::timestamp), " +
                            "('c', 32_000::short, 5::timestamp)"
            );

            // Multi-byte string key bypasses the vect path's INT/SYMBOL-only key check,
            // so dispatch lands on the keyed Async factory. The new min(E)/max(E)
            // signatures route SHORT args directly to MinShortGroupByFunction /
            // MaxShortGroupByFunction without an implicit SHORT->INT cast.
            final String query = "SELECT skey, min(ashort), max(ashort) FROM tab ORDER BY skey";
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort light
                              keys: [skey]
                                Async Group By workers: 1
                                  keys: [skey]
                                  values: [min(ashort),max(ashort)]
                                  filter: null
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: tab
                            """)
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Sort           |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |  2 |   └─Table Scan | tab   |       1 |
                            -----------------------------------------
                            
                              0 - keys: [skey]
                              1 - keys: [skey]
                                  values: [min(ashort), max(ashort)]
                            """)
                    .returns("""
                            skey\tmin\tmax
                            a\t-3\t5
                            b\t-7\t10
                            c\t0\t32000
                            """);
        });
    }

    @Test
    public void testNonRostiWithManyAggregateFunctions1() throws Exception {
        executeWithPool(1, 32, AggregateTest::runGroupByWithAgg);
    }

    @Test
    public void testNonRostiWithManyAggregateFunctions2() throws Exception {
        executeWithPool(4, 32, AggregateTest::runGroupByWithAgg);
    }

    // Tests rosti failing to alloc in parallel aggregate computation.
    @Test
    public void testOOMInRostiAggCalcResetsAllocatedNativeMemoryToMinSizes() throws Exception {
        RostiAllocFacade rostiAllocFacade = new RostiAllocFacadeImpl() {
            @Override
            public void clear(long pRosti) {
                Rosti.enableOOMOnMalloc();
                super.clear(pRosti);
            }

            @Override
            public boolean reset(long pRosti, int toSize) {
                Rosti.disableOOMOnMalloc();
                return super.reset(pRosti, toSize);
            }
        };

        executeWithPool(
                4, 16, rostiAllocFacade, (CairoEngine engine, SqlCompiler _, SqlExecutionContext sqlExecutionContext, String _) -> {
                    engine.execute("create table tab as (select rnd_double() d, cast(x as int) i, x l from long_sequence(100000))", sqlExecutionContext);
                    String query = "select i, sum(d) from tab group by i";
                    assertRostiMemory(engine, query, sqlExecutionContext);
                }
        );
    }

    @Test
    public void testOOMInRostiInitRelasesAllocatedNativeMemory() throws Exception {
        RostiAllocFacade rostiAllocFacade = new RostiAllocFacadeImpl() {
            int counter = 0;

            @Override
            public long alloc(ColumnTypes types, long capacity) {
                if (++counter == 4) {
                    return 0;
                } else {
                    return super.alloc(types, capacity);
                }
            }
        };

        executeWithPool(
                4, 16, rostiAllocFacade, (CairoEngine engine, SqlCompiler _, SqlExecutionContext sqlExecutionContext, String _) -> {
                    engine.execute("create table tab as (select rnd_double() d, cast(x as int) i, x l from long_sequence(1000))", sqlExecutionContext);
                    long memBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI);
                    try {
                        try (
                                RecordCursorFactory factory = engine.select("select i, sum(d) from tab group by i", sqlExecutionContext);
                                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                        ) {
                            //noinspection StatementWithEmptyBody
                            while (cursor.hasNext()) {
                            }
                        }
                        Assert.fail();
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                        long memAfter = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI);
                        Assert.assertEquals(memBefore, memAfter);
                    }
                }
        );
    }

    // Test triggers OOM during merge.
    // It's complex because it has to force scheduler (via custom rosti alloc facade) to split work evenly
    // by having one thread wait until other rosti is big enough.
    // This triggers merge of two rostis that in turn forces rosti resize and only then hits OOM in native code.
    @Test
    public void testOOMInRostiMergeResetsAllocatedNativeMemoryToMinSizes() throws Exception {
        final int WORKER_COUNT = 2;
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1000); // if it's default (1mil) then rosti could create single task for whole table data

        RostiAllocFacade rostiAllocFacade = new RostiAllocFacadeImpl() {
            final long[] pRostis = new long[WORKER_COUNT];
            final AtomicInteger sizeCounter = new AtomicInteger(0);
            int rostis;

            @Override
            public long alloc(ColumnTypes types, long capacity) {
                long result = super.alloc(types, capacity);
                pRostis[rostis++] = result;
                return result;
            }

            @Override
            public long getSize(long pRosti) {
                int currentValue = sizeCounter.incrementAndGet();
                if (currentValue == WORKER_COUNT + 1) {
                    Rosti.enableOOMOnMalloc();
                }
                return super.getSize(pRosti);
            }

            @Override
            public boolean reset(long pRosti, int toSize) {
                Rosti.disableOOMOnMalloc();
                return super.reset(pRosti, toSize);
            }

            @Override
            public void updateMemoryUsage(long pRosti, long oldSize) {
                long otherProsti = pRosti == pRostis[0] ? pRostis[1] : pRostis[0];
                long sleepStart = System.currentTimeMillis();

                if (Rosti.getSize(pRosti) == 1000) {
                    while (Rosti.getSize(otherProsti) < 1000) {
                        Os.sleep(1);
                        if ((System.currentTimeMillis() - sleepStart) > 30000) {
                            throw new RuntimeException("Timed out waiting for rosti to consume data!");
                        }
                    }
                }

                super.updateMemoryUsage(pRosti, oldSize);
            }
        };

        executeWithPool(
                WORKER_COUNT, 64, rostiAllocFacade, (CairoEngine engine, SqlCompiler _, SqlExecutionContext sqlExecutionContext, String _) -> {
                    engine.execute("create table tab as (select rnd_double() d, cast(x as int) i, x l from long_sequence(2000))", sqlExecutionContext);
                    String query = "select i, sum(l) from tab group by i";

                    assertRostiMemory(engine, query, sqlExecutionContext);
                }
        );
    }

    // Each frame waits for the other in updateMemoryUsage(), so the column-top frame puts the NULL key into its own
    // rosti and the merge inserts it into the full one after OOM is armed.
    @Test
    public void testOOMInRostiMergeOfColumnTopKeyResetsAllocatedNativeMemoryToMinSizes() throws Exception {
        final int WORKER_COUNT = 2;
        final AtomicInteger sizeCounter = new AtomicInteger(0);
        final AtomicReference<CountDownLatch> frameLatch = new AtomicReference<>(new CountDownLatch(0));

        final RostiAllocFacade raf = new RostiAllocFacadeImpl() {
            @Override
            public long getSize(long pRosti) {
                int currentValue = sizeCounter.incrementAndGet();
                if (currentValue == WORKER_COUNT + 1) {
                    Rosti.enableOOMOnMalloc();
                }
                return super.getSize(pRosti);
            }

            @Override
            public boolean reset(long pRosti, int toSize) {
                Rosti.disableOOMOnMalloc();
                return super.reset(pRosti, toSize);
            }

            @Override
            public void updateMemoryUsage(long pRosti, long oldSize) {
                super.updateMemoryUsage(pRosti, oldSize);
                final CountDownLatch latch = frameLatch.get();
                if (latch.getCount() > 0) {
                    latch.countDown();
                    try {
                        if (!latch.await(30, TimeUnit.SECONDS)) {
                            throw new RuntimeException("the two frames did not reach two rostis");
                        }
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                }
            }
        };

        executeWithPool(
                WORKER_COUNT, 64, raf, (CairoEngine engine, SqlCompiler _, SqlExecutionContext sqlExecutionContext, String _) -> {
                    engine.execute(
                            "create table tab as " +
                                    "(select rnd_double() d, x, " +
                                    "rnd_int() i, " +
                                    "rnd_long() l, " +
                                    "rnd_date(to_date('2015', 'yyyy'), to_date('2022', 'yyyy'), 0) dat, " +
                                    "rnd_timestamp(to_timestamp('2015','yyyy'),to_timestamp_ns('2022','yyyy'),0)::" + timestampTypeName + " tstmp " +
                                    "from long_sequence(100))",
                            sqlExecutionContext
                    );
                    engine.execute("alter table tab add column s symbol cache", sqlExecutionContext);
                    engine.execute(
                            "insert into tab select rnd_double(), " +
                                    "x + 1000,   " +
                                    "rnd_int() i, " +
                                    "rnd_long() l, " +
                                    "rnd_date(to_date('2015', 'yyyy'), to_date('2022', 'yyyy'), 0) dat, " +
                                    "rnd_timestamp(to_timestamp('2015','yyyy'),to_timestamp('2022','yyyy'),0) tstmp, " +
                                    "cast('s' || x as symbol)  from long_sequence(896)",
                            sqlExecutionContext
                    );

                    final String[] functions = {
                            "sum(d)", "min(d)", "max(d)", "avg(d)", "nsum(d)", "ksum(d)",
                            "min(tstmp)", "max(tstmp)",
                            "sum(l)", "min(l)", "max(l)", "avg(l)",
                            "sum(i)", "min(i)", "min(i)", "avg(i)",
                            "min(dat)", "max(dat)"
                    };

                    for (String function : functions) {
                        String query = "select s, " + function + " from tab group by s";
                        LOG.infoW().$(function).$();
                        frameLatch.set(new CountDownLatch(2));
                        assertRostiMemory(engine, query, sqlExecutionContext);
                        sizeCounter.set(0);
                    }
                }
        );
    }

    @Test
    public void testOOMInRostiWithOneWorkerResetsAllocatedNativeMemoryToMinSizes() throws Exception {
        final int WORKER_COUNT = 1;

        RostiAllocFacade rostiAllocFacade = new RostiAllocFacadeImpl() {
            int memCounter;

            @Override
            public boolean reset(long pRosti, int toSize) {
                Rosti.disableOOMOnMalloc();
                return super.reset(pRosti, toSize);
            }

            @Override
            public void updateMemoryUsage(long pRosti, long oldSize) {
                memCounter++;
                super.updateMemoryUsage(pRosti, oldSize);
                if (memCounter == 1) {
                    Rosti.enableOOMOnMalloc();
                }
            }
        };

        executeWithPool(
                WORKER_COUNT, 64, rostiAllocFacade, (CairoEngine engine, SqlCompiler _, SqlExecutionContext sqlExecutionContext, String _) -> {
                    engine.execute("create table tab as (select rnd_double() d, x from long_sequence(100))", sqlExecutionContext);
                    engine.execute("alter table tab add column s symbol cache", sqlExecutionContext);
                    engine.execute("insert into tab select rnd_double(), x + 1000, cast('s' || x as symbol)  from long_sequence(896)", sqlExecutionContext);
                    assertRostiMemory(engine, "select s, sum(d) from tab group by s", sqlExecutionContext);
                }
        );
    }

    @Test
    public void testRostiAllocatedOnFirstOpenAndShrunkOnClose() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        final LongList tables = new LongList();
        final AtomicInteger freeCount = new AtomicInteger();
        final RostiAllocFacade rostiAllocFacade = new RostiAllocFacadeImpl() {
            @Override
            public long alloc(ColumnTypes types, long capacity) {
                final long pRosti = super.alloc(types, capacity);
                tables.add(pRosti);
                return pRosti;
            }

            @Override
            public void free(long pRosti) {
                freeCount.incrementAndGet();
                super.free(pRosti);
            }
        };

        executeWithPool(
                4, 16, rostiAllocFacade, (CairoEngine engine, SqlCompiler _, SqlExecutionContext sqlExecutionContext, String _) -> {
                    Assert.assertEquals(4, sqlExecutionContext.getSharedQueryWorkerCount());
                    engine.execute(VECT_SUM_DDL, sqlExecutionContext);
                    final long rostiBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI);

                    try (RecordCursorFactory factory = engine.select(VECT_SUM_QUERY, sqlExecutionContext)) {
                        assertVectorized(factory);
                        Assert.assertEquals(0, tables.size());
                        Assert.assertEquals(rostiBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI));
                    }
                    Assert.assertEquals(0, freeCount.get());

                    try (RecordCursorFactory factory = engine.select(VECT_SUM_QUERY, sqlExecutionContext)) {
                        Assert.assertEquals(0, tables.size());
                        Assert.assertEquals(rostiBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI));

                        try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertEquals(4, tables.size());
                            assertRostiCapacity(tables, engine.getConfiguration().getGroupByMapCapacity());
                        }
                        assertRostiCapacity(tables, GroupByRecordCursorFactory.ROSTI_MINIMIZED_SIZE);
                        assertRostiMemory(tables, rostiBefore);

                        for (int i = 0; i < 3; i++) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                assertVectSums(cursor);
                                cursor.toTop();
                                assertVectSums(cursor);
                            }
                            Assert.assertEquals(4, tables.size());
                            assertRostiCapacity(tables, GroupByRecordCursorFactory.ROSTI_MINIMIZED_SIZE);
                            assertRostiMemory(tables, rostiBefore);
                        }
                    }
                    Assert.assertEquals(4, freeCount.get());
                    Assert.assertEquals(rostiBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI));

                    tables.clear();
                    try (RecordCursorFactory factory = engine.select(VECT_SUM_QUERY, sqlExecutionContext)) {
                        try (RecordCursor shared = assertVectorized(factory).getSharedCursor(sqlExecutionContext, 1)) {
                            Assert.assertEquals(4, tables.size());
                            assertVectSums(shared);
                        }
                        assertRostiCapacity(tables, GroupByRecordCursorFactory.ROSTI_MINIMIZED_SIZE);
                        assertRostiMemory(tables, rostiBefore);
                    }
                    Assert.assertEquals(8, freeCount.get());
                    Assert.assertEquals(rostiBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI));
                }
        );
    }

    @Test
    public void testRostiAllocationFailureOnFirstOpenLeavesFactoryReusable() throws Exception {
        final AtomicInteger allocCount = new AtomicInteger();
        final RostiAllocFacade rostiAllocFacade = new RostiAllocFacadeImpl() {
            @Override
            public long alloc(ColumnTypes types, long capacity) {
                return allocCount.incrementAndGet() == 2 ? 0 : super.alloc(types, capacity);
            }
        };

        executeWithPool(
                4, 16, rostiAllocFacade, (CairoEngine engine, SqlCompiler _, SqlExecutionContext sqlExecutionContext, String _) -> {
                    engine.execute(VECT_SUM_DDL, sqlExecutionContext);
                    final long rostiBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI);
                    try (RecordCursorFactory factory = engine.select(VECT_SUM_QUERY, sqlExecutionContext)) {
                        assertVectorized(factory);
                        try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                            Assert.fail("rosti allocation must fail");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "could not allocate rosti hash table");
                        }
                        Assert.assertEquals(2, allocCount.get());
                        Assert.assertEquals(rostiBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI));

                        for (int i = 0; i < 2; i++) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                assertVectSums(cursor);
                            }
                        }
                        Assert.assertEquals(6, allocCount.get());
                    }
                    Assert.assertEquals(rostiBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI));
                }
        );
    }

    @Test
    public void testRostiShrunkWhenFirstOpenFailsAfterAllocation() throws Exception {
        final LongList tables = new LongList();
        final RostiAllocFacade rostiAllocFacade = new RostiAllocFacadeImpl() {
            @Override
            public long alloc(ColumnTypes types, long capacity) {
                final long pRosti = super.alloc(types, capacity);
                tables.add(pRosti);
                return pRosti;
            }
        };

        executeWithPool(
                4, 16, rostiAllocFacade, (CairoEngine engine, SqlCompiler _, SqlExecutionContext sqlExecutionContext, String _) -> {
                    engine.execute(VECT_SUM_DDL, sqlExecutionContext);
                    final TableToken tableToken = engine.verifyTableName("tab");
                    final long rostiBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI);
                    try (RecordCursorFactory factory = engine.select(VECT_SUM_QUERY, sqlExecutionContext)) {
                        assertVectorized(factory);
                        Assert.assertTrue(engine.lockReaders(tableToken));
                        try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                            Assert.fail("page frame cursor must fail while readers are locked");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "table busy [reason=unknown]");
                        } finally {
                            engine.unlockReaders(tableToken);
                        }
                        Assert.assertEquals(4, tables.size());
                        assertRostiCapacity(tables, GroupByRecordCursorFactory.ROSTI_MINIMIZED_SIZE);
                        assertRostiMemory(tables, rostiBefore);

                        for (int i = 0; i < 2; i++) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                assertVectSums(cursor);
                            }
                            Assert.assertEquals(4, tables.size());
                            assertRostiCapacity(tables, GroupByRecordCursorFactory.ROSTI_MINIMIZED_SIZE);
                            assertRostiMemory(tables, rostiBefore);
                        }
                    }
                    Assert.assertEquals(rostiBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI));
                }
        );
    }

    @Test
    public void testRostiReallocation() throws Exception {
        configOverrideRostiAllocFacade(
                new RostiAllocFacadeImpl() {
                    @Override
                    public long alloc(ColumnTypes types, long ignore) {
                        // force resize
                        return super.alloc(types, 64);
                    }
                }
        );

        assertMemoryLeak(() -> {
            String ddl = "create table tab as  (select cast(x as int) x1, cast(x as date) dt from long_sequence(1500))";
            String sql = "select distinct count, count1 from (select x1, count(*), count(*) from tab group by x1)";
            assertQuery(sql).ddl(ddl).expectSize().returns("count\tcount1\n1\t1\n");
        });
    }

    // A throw raised while a POOL WORKER aggregates a frame must fail the query. Before the
    // AsyncQueryErrorState hand-off, GroupByVectorAggregateJob logged and swallowed it, the done
    // latch still counted down, and the owner merged the rostis and returned an aggregate that
    // silently omitted that frame's rows.
    @Test
    public void testRostiWorkerAggregationErrorFailsQuery() throws Exception {
        final String workerFailureMessage = "injected worker aggregation failure";
        // Small frames so the owner publishes many entries and the pool actually gets work;
        // at the 1M default the whole table becomes a single task the owner runs itself.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1000);

        final AtomicReference<Thread> ownerThread = new AtomicReference<>();
        final AtomicInteger workerFailures = new AtomicInteger();
        final RostiAllocFacade rostiAllocFacade = new RostiAllocFacadeImpl() {
            @Override
            public void updateMemoryUsage(long pRosti, long oldSize) {
                super.updateMemoryUsage(pRosti, oldSize);
                if (Thread.currentThread() != ownerThread.get()) {
                    // Only a pool worker ever fails, so a surfaced error can only have travelled
                    // through the worker hand-off, never the owner's own work-stealing path -
                    // that path already propagated before this change and would not pin it.
                    workerFailures.incrementAndGet();
                    throw CairoException.nonCritical().put(workerFailureMessage);
                }
                // The owner reaches this only by work-stealing. Yield to the pool so the first
                // recorded error is a worker's; if no worker ever runs an entry, the assertion at
                // the end fails loudly instead of the test passing vacuously.
                final long deadlineMillis = System.currentTimeMillis() + 10_000;
                while (workerFailures.get() == 0 && System.currentTimeMillis() < deadlineMillis) {
                    Os.sleep(1);
                }
            }
        };

        executeWithPool(
                4, 64, rostiAllocFacade, (CairoEngine engine, SqlCompiler _, SqlExecutionContext sqlExecutionContext, String _) -> {
                    ownerThread.set(Thread.currentThread());
                    engine.execute(
                            "create table tab as (select cast(x % 16 as int) i, x l from long_sequence(100_000))",
                            sqlExecutionContext
                    );
                    try (RecordCursorFactory factory = engine.select("select i, sum(l) from tab group by i", sqlExecutionContext)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            //noinspection StatementWithEmptyBody
                            while (cursor.hasNext()) {
                                // Drain the whole cursor; a partial aggregate must not be reachable.
                            }
                            Assert.fail("worker aggregation failure did not fail the query");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), workerFailureMessage);
                        }
                    }
                    Assert.assertTrue("no pool worker ran a vector aggregate entry", workerFailures.get() > 0);
                }
        );
    }

    @Test
    public void testRostiFiberHostOwnerReducesWithoutConsumers() throws Exception {
        final AtomicReference<Thread> ownerThread = new AtomicReference<>();
        final CountDownLatch ownerReduced = new CountDownLatch(1);
        final RostiAllocFacade rostiAllocFacade = new RostiAllocFacadeImpl() {
            @Override
            public void updateMemoryUsage(long pRosti, long oldSize) {
                super.updateMemoryUsage(pRosti, oldSize);
                if (Thread.currentThread() == ownerThread.get()) {
                    ownerReduced.countDown();
                }
            }
        };

        executeWithPool(
                1, 2048, WorkerPoolMode.FIBER_HOST, rostiAllocFacade,
                (CairoEngine engine, SqlCompiler _, SqlExecutionContext sqlExecutionContext, String _) -> {
                    engine.execute(
                            "create table tab as (select cast(x % 16 as int) i, x l from long_sequence(100_000))",
                            sqlExecutionContext
                    );
                    Assert.assertNotNull(engine.getMessageBus().getQueryParallelFiberDispatcher());

                    final RingQueue<VectorAggregateTask> queue = engine.getMessageBus().getVectorAggregateQueue();
                    final MCSequence subSeq = engine.getMessageBus().getVectorAggregateSubSeq();
                    final long consumedBefore = subSeq.current();
                    final AtomicReference<Throwable> ownerFailure = new AtomicReference<>();
                    final AtomicInteger groupCount = new AtomicInteger();
                    final CountDownLatch ownerDone = new CountDownLatch(1);
                    final Thread owner = new Thread(() -> {
                        ownerThread.set(Thread.currentThread());
                        try (
                                RecordCursorFactory factory = engine.select("select i, sum(l) from tab group by i", sqlExecutionContext);
                                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                        ) {
                            final boolean[] isGroupSeen = new boolean[16];
                            final Record record = cursor.getRecord();
                            int count = 0;
                            while (cursor.hasNext()) {
                                final int key = record.getInt(0);
                                Assert.assertTrue("unexpected group key " + key, key >= 0 && key < 16);
                                Assert.assertFalse("duplicate group key " + key, isGroupSeen[key]);
                                isGroupSeen[key] = true;
                                final long expectedSum = key == 0
                                        ? 8L * 6_250 * 6_251
                                        : 6_250L * key + 8L * 6_249 * 6_250;
                                Assert.assertEquals("wrong sum for group " + key, expectedSum, record.getLong(1));
                                count++;
                            }
                            groupCount.set(count);
                        } catch (Throwable th) {
                            ownerFailure.set(th);
                        } finally {
                            ownerDone.countDown();
                        }
                    });
                    owner.setDaemon(true);
                    boolean isOwnerReductionObserved = false;
                    boolean isPublishedTaskConsumed = false;
                    boolean isOwnerCompleted = false;
                    InterruptedException interruptedException = null;
                    owner.start();
                    try {
                        isOwnerReductionObserved = ownerReduced.await(10, TimeUnit.SECONDS);
                        isPublishedTaskConsumed = subSeq.current() > consumedBefore;
                        if (isOwnerReductionObserved && isPublishedTaskConsumed) {
                            isOwnerCompleted = ownerDone.await(10, TimeUnit.SECONDS);
                        }
                    } catch (InterruptedException e) {
                        interruptedException = e;
                    } finally {
                        if (ownerDone.getCount() > 0) {
                            sqlExecutionContext.getCircuitBreaker().cancel();
                            while (ownerDone.getCount() > 0) {
                                final long cursor = subSeq.next();
                                if (cursor > -1) {
                                    try {
                                        queue.get(cursor).entry.run(-1, subSeq, cursor);
                                    } catch (Throwable th) {
                                        ownerFailure.compareAndSet(null, th);
                                    }
                                } else if (cursor < 0) {
                                    Os.pause();
                                }
                            }
                        }
                        while (owner.isAlive()) {
                            try {
                                owner.join();
                            } catch (InterruptedException e) {
                                if (interruptedException == null) {
                                    interruptedException = e;
                                }
                                sqlExecutionContext.getCircuitBreaker().cancel();
                            }
                        }
                        if (interruptedException != null) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    if (interruptedException != null) {
                        throw interruptedException;
                    }
                    Assert.assertTrue(
                            "fiber-host owner did not reduce a vector aggregate entry",
                            isOwnerReductionObserved
                    );
                    Assert.assertTrue("owner did not consume a published entry", isPublishedTaskConsumed);
                    Assert.assertTrue("owner did not finish after reducing a published entry", isOwnerCompleted);
                    Assert.assertFalse("owner thread did not terminate", owner.isAlive());
                    Assert.assertNull(ownerFailure.get());
                    Assert.assertEquals(16, groupCount.get());
                    Assert.assertEquals(
                            "query-pool consumer ran despite the zero-consumer fixture",
                            0,
                            engine.getMessageBus().getQueryParallelFiberDispatcher().getVectorAggregateCreatedTaskCount()
                    );
                }
        );
    }

    @Test
    public void testRostiWithColTopsAndIdleWorkers() throws Exception {
        executeWithPool(4, 16, AggregateTest::runCountTestWithColTops);
    }

    @Test
    public void testRostiWithColTopsAndManyWorkers() throws Exception {
        executeWithPool(4, 32, AggregateTest::runGroupByTest);
    }

    @Test
    public void testRostiWithColTopsAndNoWorkers() throws Exception {
        executeWithPool(0, 0, AggregateTest::runGroupByTest);
    }

    @Test
    public void testRostiWithIdleWorkers() throws Exception {
        executeWithPool(4, 16, AggregateTest::runGroupByTest);
    }

    @Test
    public void testRostiWithIdleWorkers2() throws Exception {
        executeWithPool(4, 1, AggregateTest::runGroupByTest);
    }

    @Test
    public void testRostiWithKeyColTopsAndIdleWorkers() throws Exception {
        executeWithPool(4, 16, AggregateTest::runCountTestWithKeyColTops);
    }

    @Test
    public void testRostiWithKeyColTopsAndManyWorkers() throws Exception {
        executeWithPool(4, 32, AggregateTest::runCountTestWithKeyColTops);
    }

    @Test
    public void testRostiWithKeyColTopsAndNoWorkers() throws Exception {
        executeWithPool(0, 0, AggregateTest::runCountTestWithKeyColTops);
    }

    @Test
    public void testRostiWithManyAggregateFunctions1() throws Exception {
        executeWithPool(1, 32, AggregateTest::runGroupByIntWithAgg);
    }

    @Test
    public void testRostiWithManyAggregateFunctions2() throws Exception {
        executeWithPool(2, 32, AggregateTest::runGroupByIntWithAgg);
    }

    @Test
    public void testRostiWithManyWorkers() throws Exception {
        executeWithPool(4, 32, AggregateTest::runGroupByTest);
    }

    @Test
    public void testRostiWithNoWorkers() throws Exception {
        executeWithPool(0, 0, AggregateTest::runGroupByTest);
    }

    @Test
    public void testRostiWorkerErrorIsPropagatedAfterCleanup() throws Exception {
        final AtomicBoolean isFailureInjected = new AtomicBoolean();
        final CountDownLatch workerFailed = new CountDownLatch(1);
        final RostiAllocFacade rostiAllocFacade = new RostiAllocFacadeImpl() {
            @Override
            public void updateMemoryUsage(long pRosti, long oldSize) {
                super.updateMemoryUsage(pRosti, oldSize);
                if (Worker.current() != null && isFailureInjected.compareAndSet(false, true)) {
                    workerFailed.countDown();
                    throw CairoException.critical(42)
                            .position(7)
                            .put("injected vector worker failure")
                            .setOutOfMemory(true);
                }
                if (Worker.current() == null && !isFailureInjected.get()) {
                    try {
                        if (!workerFailed.await(30, TimeUnit.SECONDS)) {
                            throw new AssertionError("timed out waiting for vector worker failure");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError("interrupted waiting for vector worker failure", e);
                    }
                }
            }
        };

        executeWithPool(
                4,
                16,
                rostiAllocFacade,
                (CairoEngine engine, SqlCompiler _, SqlExecutionContext sqlExecutionContext, String _) -> {
                    engine.execute(
                            "CREATE TABLE tab AS (SELECT rnd_double() d, (x % 16)::int i FROM long_sequence(10_000))",
                            sqlExecutionContext
                    );
                    final String query = "SELECT i, sum(d) FROM tab GROUP BY i";
                    assertQuery(query)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .withBatchPlanContaining("Group By", "keys: [i]", "values: [sum(d)]")
                            .assertsPlanContaining("GroupBy vectorized: true");

                    try (
                            RecordCursorFactory factory = engine.select(query, sqlExecutionContext);
                            RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                    ) {
                        while (cursor.hasNext()) {
                        }
                        Assert.fail("expected vector worker failure");
                    } catch (CairoException e) {
                        Assert.assertEquals(42, e.getErrno());
                        Assert.assertEquals(7, e.getPosition());
                        Assert.assertTrue(e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "injected vector worker failure");
                    }

                    Assert.assertTrue(isFailureInjected.get());
                    assertQuery("SELECT count() FROM (" + query + ")")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    count
                                    16
                                    """);
                }
        );
    }

    @Test
    public void testStrFunctionKey() throws Exception {
        // An important aspect of this test is that both replace() and count_distinct()
        // functions use the same column as the input.
        String expected = """
                replace\tcount\tcount_distinct
                foobaz\t63\t2
                bazbaz\t37\t1
                """;
        assertQuery("select replace(s, 'bar', 'baz'), count(), count_distinct(s) from tab").ddl("create table tab as (select timestamp_sequence(0, 100000)::" + timestampTypeName + " ts, rnd_str('foobar','foobaz','barbaz') s from long_sequence(100))").expectSize().returns(expected);
        assertQuery("select replace(s, 'bar', 'baz'), count(), count(distinct s) from tab")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testStrFunctionKeyReverseOrder() throws Exception {
        // An important aspect of this test is that both replace() and count_distinct()
        // functions use the same column as the input.
        String expected = """
                count_distinct\tcount\treplace
                2\t63\tfoobaz
                1\t37\tbazbaz
                """;
        assertQuery("select count_distinct(s), count(), replace(s, 'bar', 'baz') from tab").ddl("create table tab as (select timestamp_sequence(0, 100000)::" + timestampTypeName + " ts, rnd_str('foobar','foobaz','barbaz') s from long_sequence(100))").expectSize().returns(expected);
        assertQuery("select count(distinct s), count(), replace(s, 'bar', 'baz') from tab")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testSumAggregationsWithTypes() throws Exception {
        String[] aggregateFunctions = {"sum"};
        TypeVal[] aggregateColTypes = {
                new TypeVal(ColumnType.BYTE, "0:LONG", "1:LONG"),
                new TypeVal(ColumnType.SHORT, "0:LONG", "1:LONG"),
                new TypeVal(ColumnType.INT, "null:LONG", "1:LONG"),
                new TypeVal(ColumnType.LONG, "null:LONG", "1:LONG"),
                new TypeVal(ColumnType.FLOAT, "null:FLOAT", "1.0:FLOAT"),
                new TypeVal(ColumnType.DOUBLE, "null:DOUBLE", "1.0:DOUBLE"),
                new TypeVal(ColumnType.LONG256, ":LONG256", "0x01000000000000000100000000000000010000000000000001:LONG256")
        };

        testAggregations(aggregateFunctions, aggregateColTypes);
    }

    @Test
    public void testSumInTimestampRange() throws Exception {
        long step = 1000000L;
        long count = 1000000L;
        long increment = count / 10;
        assertMemoryLeak(() -> {
            execute("create table tab as (select rnd_symbol('s1','s2','s3', null) s1, 0.5 val, timestamp_sequence(0, " + step + ") t from long_sequence(" + count + ")) timestamp(t) partition by DAY");

            for (long ts = 0; ts < count; ts += increment) {
                String value = String.valueOf((ts - 1) * 0.5);
                String expected = "s\n" +
                        (ts > 0 ? value : "null") + "\n";
                assertQuery("select sum(val) s from tab where t >= CAST(" + step + " AS TIMESTAMP) AND t < CAST(" + (ts * step) + " AS TIMESTAMP)")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testSumInTimestampRangeWithColTop() throws Exception {
        final long step = 100000L;
        final long count = 1000000L;
        final long increment = count / 10;
        assertMemoryLeak(() -> {
            String createSql = "create table tab as (select rnd_symbol('s1','s2','s3', null) s1, 0.5 val, timestamp_sequence(0, " + step + ") t from long_sequence(" + count + ")) timestamp(t) partition by DAY";
            execute(createSql);
            execute("alter table tab add val2 DOUBLE");
            String insetSql = "insert into tab select rnd_symbol('s1','s2','s3', null) s1, 0.5 val, timestamp_sequence(" + count * step + ", " + step + ") t, 1 val2 from long_sequence(" + count + ")";
            execute(insetSql);

            // Move upper timestamp boundary
            // [step, ts * step)
            for (long ts = increment; ts < 2 * count; ts += increment) {
                String expected = "s1\ts2\n" +
                        ((ts - 1) * 0.5) + "\t" + (ts <= count ? "null" : (ts - count) * 1.0) + "\n";
                assertQuery("select sum(val) s1,  sum(val2) s2 from tab where t >= CAST(" + step + " AS TIMESTAMP) " +
                        "AND t < CAST(" + (ts * step) + " AS TIMESTAMP)")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            }

            // Move lower timestamp boundary
            // [ts * count, 2 * step * count - 1) time range
            for (long ts = 0; ts < 2 * count; ts += increment) {
                String expected = "s1\ts2\n" +
                        ((2 * count - ts - 1) * 0.5) + "\t" + (ts < count ? (count - 1) * 1.0 : (2 * count - ts - 1) * 1.0) + "\n";
                assertQuery("select sum(val) s1, sum(val2) s2 from tab where t >= CAST(" + (ts * step) + " AS TIMESTAMP) " +
                        "AND t < CAST(" + ((2 * count - 1) * step) + " AS TIMESTAMP)")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testSumLong256() throws Exception {
        Assume.assumeTrue(enableParallelGroupBy);
        assertMemoryLeak(() -> {
            execute("create table tab (skey string, along256 long256, ts timestamp) timestamp(ts)");
            execute(
                    "insert into tab values " +
                            "('a', cast(1 as long256), 0::timestamp), " +
                            "('a', cast(2 as long256), 1::timestamp), " +
                            "('b', cast(10 as long256), 2::timestamp), " +
                            "('b', cast(20 as long256), 3::timestamp), " +
                            "('c', cast(null as long256), 4::timestamp), " +
                            "('c', cast(5 as long256), 5::timestamp)"
            );

            // Multi-byte string key bypasses the vect path's INT/SYMBOL-only key check,
            // so dispatch lands on the keyed Async factory once sum(long256) is parallel.
            final String query = "SELECT skey, sum(along256) FROM tab ORDER BY skey";
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort light
                              keys: [skey]
                                Async Group By workers: 1
                                  keys: [skey]
                                  values: [sum(along256)]
                                  filter: null
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: tab
                            """)
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Sort           |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |  2 |   └─Table Scan | tab   |       1 |
                            -----------------------------------------
                            
                              0 - keys: [skey]
                              1 - keys: [skey]
                                  values: [sum(along256)]
                            """)
                    .returns("""
                            skey\tsum
                            a\t0x03
                            b\t0x1e
                            c\t0x05
                            """);
        });
    }

    // Query-assertion entry point for the static pool helpers, which run against the
    // executeWithPool-created engine/context rather than the test's default instance.
    // prepareForQueryAssertion() is a no-op, so a no-op hook is equivalent.
    private static QueryAssertion assertQuery(CairoEngine engine, SqlExecutionContext sqlExecutionContext, String query) {
        return new QueryAssertion(engine, sqlExecutionContext, () -> {
        }, query);
    }

    private static void assertRostiCapacity(LongList tables, int capacity) {
        for (int i = 0, n = tables.size(); i < n; i++) {
            Assert.assertEquals(Numbers.ceilPow2(capacity) - 1, Rosti.getCapacity(tables.getQuick(i)));
        }
    }

    private static void assertRostiMemory(LongList tables, long rostiBefore) {
        long tableMemory = 0;
        for (int i = 0, n = tables.size(); i < n; i++) {
            tableMemory += Rosti.getAllocMemory(tables.getQuick(i));
        }
        Assert.assertEquals(rostiBefore + tableMemory, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI));
    }

    private static RecordCursorFactory assertVectorized(RecordCursorFactory factory) {
        RecordCursorFactory f = factory;
        while (f != null && !(f instanceof GroupByRecordCursorFactory)) {
            f = f.getBaseFactory();
        }
        Assert.assertNotNull(f);
        return f;
    }

    private static void assertVectSums(RecordCursor cursor) {
        final long[] expected = new long[4];
        for (long x = 1; x <= 1_000; x++) {
            expected[x % 5 == 0 ? 3 : (int) (x % 3)] += x;
        }
        final long[] actual = new long[4];
        int rowCount = 0;
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            final int key = record.getInt(0);
            actual[key == Numbers.INT_NULL ? 3 : key] += record.getLong(1);
            rowCount++;
        }
        Assert.assertEquals(4, rowCount);
        Assert.assertArrayEquals(expected, actual);
    }

    private static String getColumnName(int type) {
        String typeStr = ColumnType.nameOf(type);
        return "c" + typeStr.replace("(", "").replace(")", "");
    }

    private static void runCountTestWithColTops(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext sqlExecutionContext, String timestampTypeName) throws Exception {
        engine.execute("create table x ( tstmp " + timestampTypeName + " ) timestamp (tstmp) partition by hour", sqlExecutionContext);
        engine.execute("insert into x values  (0::timestamp), (1::timestamp), ((3600L*1000000)::timestamp) ", sqlExecutionContext);
        engine.execute("alter table x add column k int", sqlExecutionContext);
        engine.execute("insert into x values ((1+3600L*1000000)::timestamp, 3), ((2*3600L*1000000)::timestamp, 4), ((1+2*3600L*1000000)::timestamp, 5), ((3*3600L*1000000)::timestamp, 0) ", sqlExecutionContext);
        engine.execute("alter table x add column i int, l long, d double, dat date, ts timestamp", sqlExecutionContext);
        engine.execute(
                "insert into x values ((1+3*3600L*1000000)::timestamp,1, null,null, null, null,null), " +
                        " ((2+3*3600L*1000000)::timestamp,2, 8,8, 8.0, cast(8 as date), 8::timestamp)," +
                        " ((1+4*3600L*1000000)::timestamp,3, null,null, null, null, null)," +
                        " ((2+4*3600L*1000000)::timestamp,4, 10,10, 10.0, cast(10 as date), 10::timestamp) ",
                sqlExecutionContext
        );

        assertQuery(engine, sqlExecutionContext,
                "select k, " +
                        "count(1) c1, " +
                        "count(*) cstar, " +
                        "count(i) ci, " +
                        "count(l) cl, " +
                        "count(d) cd, " +
                        "count(dat) cdat, " +
                        "count(ts) cts " +
                        "from x order by k")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        k\tc1\tcstar\tci\tcl\tcd\tcdat\tcts
                        null\t3\t3\t0\t0\t0\t0\t0
                        0\t1\t1\t0\t0\t0\t0\t0
                        1\t1\t1\t0\t0\t0\t0\t0
                        2\t1\t1\t1\t1\t1\t1\t1
                        3\t2\t2\t0\t0\t0\t0\t0
                        4\t2\t2\t1\t1\t1\t1\t1
                        5\t1\t1\t0\t0\t0\t0\t0
                        """);

        assertQuery(engine, sqlExecutionContext,
                "select hour(tstmp), " +
                        "count(1) c1, " +
                        "count(*) cstar, " +
                        "count(i) ci, " +
                        "count(l) cl " +
                        "from x " +
                        "order by 1")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        hour\tc1\tcstar\tci\tcl
                        0\t2\t2\t0\t0
                        1\t2\t2\t0\t0
                        2\t2\t2\t0\t0
                        3\t3\t3\t1\t1
                        4\t2\t2\t1\t1
                        """);
    }

    private static void runCountTestWithKeyColTops(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext sqlExecutionContext, String timestampTypeName) throws Exception {
        engine.execute("create table x ( tstmp " + timestampTypeName + " ) timestamp (tstmp) partition by hour", sqlExecutionContext);
        engine.execute("insert into x values  (0::timestamp), (1::timestamp), ((3600L*1000000)::timestamp) ", sqlExecutionContext);
        engine.execute("alter table x add column i int, l long, d double, dat date, ts timestamp", sqlExecutionContext);
        engine.execute("insert into x values ((1+3600L*1000000)::timestamp,null,null,null,null,null), ((2*3600L*1000000)::timestamp,5,5, 5.0, cast(5 as date), 5::timestamp)", sqlExecutionContext);
        engine.execute("alter table x add column k int", sqlExecutionContext);
        engine.execute("insert into x values ((1+2*3600L*1000000)::timestamp, null, null, null, null, null, 6)", sqlExecutionContext);

        assertQuery(engine, sqlExecutionContext,
                "select k, " +
                        "count(1) c1, " +
                        "count(*) cstar, " +
                        "count(i) ci, " +
                        "count(l) cl " +
                        "from x order by k")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        k\tc1\tcstar\tci\tcl
                        null\t5\t5\t1\t1
                        6\t1\t1\t0\t0
                        """);

        assertQuery(engine, sqlExecutionContext,
                "select hour(tstmp), " +
                        "count(1) c1, " +
                        "count(*) cstar, " +
                        "count(i) ci, " +
                        "count(l) cl, " +
                        "count(d) cd, " +
                        "count(dat) cdat, " +
                        "count(ts) cts " +
                        "from x " +
                        "order by 1")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        hour\tc1\tcstar\tci\tcl\tcd\tcdat\tcts
                        0\t2\t2\t0\t0\t0\t0\t0
                        1\t2\t2\t0\t0\t0\t0\t0
                        2\t2\t2\t1\t1\t1\t1\t1
                        """);
    }

    private static void runGroupByIntWithAgg(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext sqlExecutionContext, String timestampTypeName) throws Exception {
        engine.execute(
                "create table tab as " +
                        "( select cast(x as int) i, " +
                        "x as l, " +
                        "cast(x as date) dat, " +
                        "cast(x as " + timestampTypeName + ") ts, " +
                        "cast(x as double) d, " +
                        "rnd_long256() l256  " +
                        "from long_sequence(1000));",
                sqlExecutionContext
        );

        assertQuery(engine, sqlExecutionContext,
                "select count(*) cnt from " +
                        "(select i, count(*), min(i), avg(i), max(i), sum(i), " +
                        "min(l), avg(l), max(l), sum(l), " +
                        "min(dat), max(dat), " +
                        "min(ts), max(ts), " +
                        "min(d), avg(d), max(d), sum(d), nsum(d), ksum(d)," +
                        "sum(l256), count(i), count(l) from tab group by i )")
                .noLeakCheck()
                .expectSize()
                .noRandomAccess()
                .returns("cnt\n1000\n");
    }

    private static void runGroupByTest(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext sqlExecutionContext, String timestampTypename) throws Exception {
        engine.execute("create table tab as  (select cast(x as int) x1, cast(x as date) dt from long_sequence(1000000))", sqlExecutionContext);
        assertQuery(engine, sqlExecutionContext, "select count(*) cnt from (select x1, count(*), count(*) from tab group by x1)")
                .noLeakCheck()
                .expectSize()
                .noRandomAccess()
                .returns("cnt\n1000000\n");
    }

    private static void runGroupByWithAgg(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext sqlExecutionContext, String timestampTypeName) throws Exception {
        engine.execute(
                "create table tab as " +
                        "( select cast(x as int) i, " +
                        "x as l, " +
                        "cast(x as date) dat, " +
                        "cast(x as " + timestampTypeName + ") ts, " +
                        "cast(x as double) d, " +
                        "rnd_long256() l256  " +
                        "from long_sequence(1000));",
                sqlExecutionContext
        );

        assertQuery(engine, sqlExecutionContext,
                "select count(*) cnt from " +
                        "(select count(*), min(i), avg(i), max(i), sum(i), " +
                        "min(l), avg(l), max(l), sum(l), " +
                        "min(dat), max(dat), " +
                        "min(ts), max(ts), " +
                        "min(d), avg(d), max(d), sum(d), nsum(d), ksum(d)," +
                        "sum(l256), count(i), count(l) from tab )")
                .noLeakCheck()
                .expectSize()
                .noRandomAccess()
                .returns("cnt\n1\n");
    }

    private void assertGroupByQuery(
            String[] aggregateFunctions,
            TypeVal[] aggregateColTypes,
            boolean assertNonEmptyValue
    ) throws SqlException {
        StringBuilder sql = new StringBuilder();
        sql.append("select ");
        StringBuilder resultHeader = new StringBuilder();
        StringBuilder resultData = new StringBuilder();

        for (TypeVal colType : aggregateColTypes) {
            for (String func : aggregateFunctions) {
                sql.setLength(7);
                resultHeader.setLength(0);
                resultData.setLength(0);

                String typeStr = getColumnName(colType.columnType);
                sql.append(func).append("(").append(colType.funcArg).append(") ").append(func).append(typeStr);
                sql.append(" from tt1");

                resultHeader.append(func).append(typeStr);
                if (assertNonEmptyValue) {
                    resultData.append(colType.nonEmptyValue);
                } else {
                    resultData.append(colType.emptyValue);
                }

                String expected = resultHeader.append("\n").append(resultData).append("\n").toString();
                assertSqlWithTypes(expected, sql);

                // Force to go to non-vector execution
                assertSqlWithTypes(expected, sql + " where now() > '1000-01-01'");
            }
        }
    }

    private void assertRostiMemory(CairoEngine engine, String query, SqlExecutionContext sqlExecutionContext) throws SqlException {
        long memBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI);
        try (final RecordCursorFactory factory = engine.select(query, sqlExecutionContext)) {
            try {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    cursor.hasNext();
                }
                Assert.fail("Cursor should throw OOM for " + query + " !");
            } catch (CairoException e) {
                Assert.assertTrue(e.isOutOfMemory());
                long memAfter = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI);
                // rostis are minimized on OOM
                Assert.assertTrue(memAfter < memBefore + 10 * 1024);
            }
        } finally {
            Rosti.disableOOMOnMalloc();
        }
    }

    private void executeWithPool(
            int workerCount,
            int queueSize,
            RostiAllocFacade rostiAllocFacade,
            CustomisableRunnable runnable
    ) throws Exception {
        executeWithPool(workerCount, queueSize, null, rostiAllocFacade, runnable);
    }

    private void executeWithPool(
            int workerCount,
            int queueSize,
            @Nullable WorkerPoolMode workerPoolMode,
            RostiAllocFacade rostiAllocFacade,
            CustomisableRunnable runnable
    ) throws Exception {
        if (rostiAllocFacade != RostiAllocFacadeImpl.INSTANCE && sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
            // Custom RostiAllocFacade fault-injection and NATIVE_ROSTI accounting tests target the LEGACY Rosti engine only.
            return;
        }
        // we need to create entire engine
        assertMemoryLeak(() -> {
            if (workerCount > 0) {
                final CairoConfiguration configuration1 = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public @NotNull RostiAllocFacade getRostiAllocFacade() {
                        return rostiAllocFacade;
                    }

                    @Override
                    public int getSqlPageFrameMaxRows() {
                        return configuration.getSqlPageFrameMaxRows();
                    }

                    @Override
                    public int getVectorAggregateQueueCapacity() {
                        return queueSize;
                    }
                };

                final WorkerPoolConfiguration workerPoolConfiguration = new WorkerPoolConfiguration() {
                    @Override
                    public long getSleepTimeout() {
                        return 1;
                    }

                    @Override
                    public int getWorkerCount() {
                        return workerCount - 1;
                    }
                };
                final WorkerPool pool = workerPoolMode == null
                        ? TestWorkerPool.createWithRandomMode(TestUtils.generateRandom(LOG), workerPoolConfiguration)
                        : new TestWorkerPool(workerPoolConfiguration, workerPoolMode);

                execute(pool, runnable, configuration1, timestampTypeName);
            } else {
                final CairoConfiguration configuration1 = new DefaultTestCairoConfiguration(root);
                execute(null, runnable, configuration1, timestampTypeName);
            }
        });
    }

    private void executeWithPool(
            int workerCount,
            int queueSize,
            CustomisableRunnable runnable
    ) throws Exception {
        executeWithPool(workerCount, queueSize, RostiAllocFacadeImpl.INSTANCE, runnable);
    }

    private void testAggregations(String[] aggregateFunctions, TypeVal[] aggregateColTypes) throws SqlException {
        TableModel tt1 = new TableModel(configuration, "tt1", PartitionBy.NONE);
        for (TypeVal colType : aggregateColTypes) {
            tt1.col(colType.colName, colType.columnType);
        }
        AbstractCairoTest.create(tt1);

        // Insert a lot of empty rows to test function's merge correctness.
        try (TableWriter writer = TestUtils.newOffPoolWriter(engine.getConfiguration(), engine.verifyTableName("tt1"), engine)) {
            for (int i = 0; i < 2 * PAGE_FRAME_MAX_ROWS; i++) {
                TableWriter.Row row = writer.newRow();
                row.append();
            }
            writer.commit();
        }

        assertGroupByQuery(aggregateFunctions, aggregateColTypes, false);

        // Now write one more row with non-empty rows.
        try (TableWriter writer = newOffPoolWriter(engine.getConfiguration(), "tt1")) {
            TableWriter.Row row = writer.newRow();
            for (int i = 0; i < aggregateColTypes.length; i++) {
                TypeVal colType = aggregateColTypes[i];
                switch (ColumnType.tagOf(colType.columnType)) {
                    case ColumnType.STRING:
                        row.putStr(i, "abc");
                        break;
                    case ColumnType.SYMBOL:
                        row.putSym(i, "abc");
                        break;
                    case ColumnType.CHAR:
                        row.putChar(i, 'a');
                        break;
                    case ColumnType.BOOLEAN:
                        row.putBool(i, true);
                        break;
                    case ColumnType.FLOAT:
                        row.putFloat(i, 1);
                        break;
                    case ColumnType.DOUBLE:
                        row.putDouble(i, 1);
                        break;
                    case ColumnType.BYTE:
                    case ColumnType.GEOBYTE:
                        row.putByte(i, (byte) 1);
                        break;
                    case ColumnType.SHORT:
                    case ColumnType.GEOSHORT:
                        row.putShort(i, (short) 1);
                        break;
                    case ColumnType.INT:
                    case ColumnType.GEOINT:
                    case ColumnType.IPv4:
                        row.putInt(i, 1);
                        break;
                    case ColumnType.LONG:
                    case ColumnType.GEOLONG:
                    case ColumnType.TIMESTAMP:
                    case ColumnType.DATE:
                        row.putLong(i, 1);
                        break;
                    case ColumnType.LONG128:
                    case ColumnType.UUID:
                        row.putLong128(i, 1, 1);
                        break;
                    case ColumnType.LONG256:
                        row.putLong256(i, 1, 1, 1, 1);
                        break;
                    default:
                        throw new IllegalArgumentException("Unsupported column type: " + colType.columnType);
                }
            }
            row.append();
            writer.commit();
        }

        assertGroupByQuery(aggregateFunctions, aggregateColTypes, true);
    }

    protected static void execute(
            @Nullable WorkerPool pool,
            CustomisableRunnable runnable,
            CairoConfiguration configuration,
            String timestampTypeName
    ) throws Exception {
        final int workerCount = pool == null ? 1 : pool.getWorkerCount() + 1;
        try (
                final CairoEngine engine = new CairoEngine(configuration);
                final SqlCompiler compiler = engine.getSqlCompiler();
                final SqlExecutionContext sqlExecutionContext = TestUtils.createSqlExecutionCtx(engine, workerCount)
        ) {
            try {
                if (pool != null) {
                    TestUtils.setupWorkerPool(pool, engine);
                    pool.start(LOG);
                }

                runnable.run(engine, compiler, sqlExecutionContext, timestampTypeName);
                Assert.assertEquals("busy writer", 0, engine.getBusyWriterCount());
                Assert.assertEquals("busy reader", 0, engine.getBusyReaderCount());
            } finally {
                if (pool != null) {
                    pool.halt();
                }
            }
        }
    }

    @FunctionalInterface
    public interface CustomisableRunnable {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext sqlExecutionContext, String timestampType) throws Exception;
    }

    private static class TypeVal {
        public final String colName;
        public final int columnType;
        public final String emptyValue;
        public final String funcArg;
        public final String nonEmptyValue;

        public TypeVal(int columnType, String emptyValue, String nonEmptyValue) {
            this.columnType = columnType;
            this.emptyValue = emptyValue;
            this.nonEmptyValue = nonEmptyValue;
            colName = getColumnName(columnType);
            funcArg = colName;
        }
    }
}
