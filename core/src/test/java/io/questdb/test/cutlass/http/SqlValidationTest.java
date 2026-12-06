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

package io.questdb.test.cutlass.http;

import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class SqlValidationTest extends AbstractCairoTest {

    @Test
    public void testDoesNotMessUpTable() throws Exception {
        execute("create table xyz as (select rnd_int() a from long_sequence(1000))");
        Rnd rnd = TestUtils.generateRandom(LOG);
        getSimpleTester()
                .withForceRecvFragmentationChunkSize(Math.max(1, rnd.nextInt(1024)))
                .withForceSendFragmentationChunkSize(Math.max(1, rnd.nextInt(1024)))
                .run((engine, sqlExecutionContext) -> {
                    try (TestHttpClient testHttpClient = new TestHttpClient()) {
                        testHttpClient.assertGet(
                                "/api/v1/sql/validate",
                                "{\"queryType\":\"DROP\"}",
                                "drop table xyz"
                        );

                        testHttpClient.assertGet(
                                "/api/v1/sql/validate",
                                "{\"queryType\":\"RENAME TABLE\"}",
                                "rename table xyz to abc"
                        );

                        testHttpClient.assertGet(
                                "/api/v1/sql/validate",
                                "{\"queryType\":\"TRUNCATE\"}",
                                "truncate table xyz"
                        );

                        testHttpClient.assertGet(
                                "/api/v1/sql/validate",
                                "{\"queryType\":\"ALTER TABLE\"}",
                                "alter table xyz rename column a to b"
                        );

                        testHttpClient.assertGet(
                                "/api/v1/sql/validate",
                                "{\"query\":\"alter table abc resume wal\",\"error\":\"table does not exist [table=abc]\",\"position\":12}",
                                "alter table abc resume wal"
                        );

                        testHttpClient.assertGet(
                                "/api/v1/sql/validate",
                                "{\"query\":\"alter table abc suspend wal\",\"error\":\"table does not exist [table=abc]\",\"position\":12}",
                                "alter table abc suspend wal"
                        );


                        testHttpClient.assertGet(
                                "/api/v1/sql/validate",
                                "{\"query\":\"alter table abc set type wal\",\"error\":\"table does not exist [table=abc]\",\"position\":12}",
                                "alter table abc set type wal"
                        );

                        testHttpClient.assertGet(
                                "/api/v1/sql/validate",
                                "{\"query\":\"vacuum table abc\",\"error\":\"table does not exist [table=abc]\",\"position\":13}",
                                "vacuum table abc"
                        );

                        // cancel query should not error out, it doesn't cancel anything actually
                        testHttpClient.assertGet(
                                "/api/v1/sql/validate",
                                "{\"queryType\":\"CANCEL QUERY\"}",
                                "cancel query 1111"
                        );

                        testHttpClient.assertGet(
                                "/api/v1/sql/validate",
                                "{\"queryType\":\"CHECKPOINT RELEASE\"}",
                                "checkpoint release"
                        );

                        testHttpClient.assertGet(
                                "/api/v1/sql/validate",
                                "{\"queryType\":\"CHECKPOINT CREATE\"}",
                                "checkpoint create"
                        );

                        // make sure checkpoint is not in progress
                        testHttpClient.assertGet(
                                "/exec",
                                "{\"query\":\"SELECT * FROM checkpoint_status();\",\"columns\":[{\"name\":\"in_progress\",\"type\":\"BOOLEAN\"},{\"name\":\"started_at\",\"type\":\"TIMESTAMP\"}],\"timestamp\":-1,\"dataset\":[[false,null]],\"count\":1}",
                                "SELECT * FROM checkpoint_status();"
                        );

                        // we should not be able to create mat view
                        testHttpClient.assertGet(
                                "/api/v1/sql/validate",
                                "{\"queryType\":\"CREATE MAT VIEW\"}",
                                """
                                        CREATE MATERIALIZED VIEW 'trades_OHLC_15m'
                                        WITH BASE 'trades' REFRESH IMMEDIATE AS
                                                SELECT
                                        timestamp, symbol,
                                                first(price) AS open,
                                        max(price) as high,
                                        min(price) as low,
                                        last(price) AS close,
                                        sum(amount) AS volume
                                        FROM trades
                                        SAMPLE BY 15m;
                                        """
                        );

                        // check that mat view does not exist
                        TestUtils.assertException(
                                engine,
                                sqlExecutionContext,
                                "select * from trades_OHLC_15m",
                                "table does not exist [table=trades_OHLC_15m]",
                                14,
                                sink
                        );

                        testHttpClient.assertGet(
                                "/api/v1/sql/validate",
                                "{\"query\":\"backup database\",\"error\":\"incremental backup is supported in QuestDB enterprise version only, please use SNAPSHOT backup\",\"position\":0}",
                                "backup database"
                        );

                        testHttpClient.assertGet(
                                "/api/v1/sql/validate",
                                "{\"queryType\":\"CREATE TABLE\"}",
                                "create table should_not_exist(a int, ts timestamp) timestamp(ts) partition by hour"
                        );

                        // check that table is still exists
                        assertQuery("select count(a) from xyz")
                                .withEngine(engine)
                                .withContext(sqlExecutionContext)
                                .noLeakCheck()
                                .returnsOnce("""
                                        count
                                        1000
                                        """);

                        TestUtils.assertException(
                                engine,
                                sqlExecutionContext,
                                "select * from should_not_exist",
                                "table does not exist [table=should_not_exist]",
                                14,
                                sink
                        );

                        testHttpClient.assertGet(
                                "/api/v1/sql/validate",
                                "{\"queryType\":\"CREATE VIEW\"}",
                                "create view xyz_count as (select count() from xyz)"
                        );

                        // The CREATE VIEW above was only validated, not executed, so xyz_count does
                        // not exist; validation of ALTER VIEW now resolves the view and reports it.
                        testHttpClient.assertGet(
                                "/api/v1/sql/validate",
                                "{\"query\":\"alter view xyz_count as (select 1)\",\"error\":\"view does not exist [view=xyz_count]\",\"position\":11}",
                                "alter view xyz_count as (select 1)"
                        );

                        // check that no views exist
                        assertQuery("views")
                                .withEngine(engine)
                                .withContext(sqlExecutionContext)
                                .noLeakCheck()
                                .returnsOnce("view_name\tview_sql\tview_table_dir_name\tinvalidation_reason\tview_status\tview_status_update_time\n");
                    }
                });
    }

    @Test
    public void testFullFuzz() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        getSimpleTester()
                .withForceRecvFragmentationChunkSize(Math.max(1, rnd.nextInt(1024)))
                .withForceSendFragmentationChunkSize(Math.max(1, rnd.nextInt(1024)))
                // send buffer has to be large enough for the error message and the http header (maybe we should truncate the message if it doesn't fit?)
                .withSendBufferSize(Math.max(1024, rnd.nextInt(4099)))
                .run((engine, _) -> {
                            engine.execute("create table xyz as (select rnd_int() a, rnd_double() b, timestamp_sequence(0,1000) ts from long_sequence(1000)) timestamp(ts) partition by hour");

                            var requestResponse = new Object[][]{
                                    {"select count() from xyz", "{\"query\":\"select count() from xyz\",\"columns\":[{\"name\":\"count\",\"type\":\"LONG\"}],\"timestamp\":-1}"},
                                    {"select a from xyz limit 1", "{\"query\":\"select a from xyz limit 1\",\"columns\":[{\"name\":\"a\",\"type\":\"INT\"}],\"timestamp\":-1}"},
                                    {"select b from xyz limit 5", "{\"query\":\"select b from xyz limit 5\",\"columns\":[{\"name\":\"b\",\"type\":\"DOUBLE\"}],\"timestamp\":-1}"},
                                    {"select ts, b from xyz limit 15", "{\"query\":\"select ts, b from xyz limit 15\",\"columns\":[{\"name\":\"ts\",\"type\":\"TIMESTAMP\"},{\"name\":\"b\",\"type\":\"DOUBLE\"}],\"timestamp\":0}"},
                                    {"select a, z from xyz", "{\"query\":\"select a, z from xyz\",\"error\":\"Invalid column: z\",\"position\":10}"},
                                    {"create table abc(x int)", "{\"queryType\":\"CREATE TABLE\"}"},
                                    {"select \"µ\" from xyz", "{\"query\":\"select \\\"µ\\\" from xyz\",\"error\":\"Invalid column: µ\",\"position\":7}"},
                                    {new Utf8StringSink().put("select").putAny((byte) 0xC3).putAny((byte) 0x28), "{\"query\":\"selectￃ(\",\"error\":\"Bad UTF8 encoding in query text\",\"position\":0}"},
                                    // empty query
                                    {"", "{\"error\":\"empty query\",\"query\":\"\",\"position\":\"0\"}"}
                            };

                            var candidateCount = requestResponse.length;
                            try (TestHttpClient testHttpClient = new TestHttpClient()) {
                                testHttpClient.setKeepConnection(true);
                                int iterCount = rnd.nextInt(10);
                                for (int i = 0; i < iterCount; i++) {
                                    int index = rnd.nextInt(candidateCount);
                                    if (requestResponse[index][0] instanceof Utf8Sequence utf8Sql) {
                                        testHttpClient.assertGet(
                                                "/api/v1/sql/validate",
                                                requestResponse[index][1].toString(),
                                                utf8Sql
                                        );
                                    } else {
                                        testHttpClient.assertGet(
                                                "/api/v1/sql/validate",
                                                requestResponse[index][1].toString(),
                                                requestResponse[index][0].toString()
                                        );
                                    }
                                }
                            }
                        }
                );
    }

    @Test
    public void testValidationAllColumnTypes() throws Exception {
        execute("""
                create table xyz as (
                  select
                    rnd_boolean() col_boolean,
                    rnd_byte(0, 127) col_byte,
                    rnd_short(0, 1000) col_short,
                    rnd_int(0, 1000000, 0) col_int,
                    rnd_long(0, 1000000, 0) col_long,
                    rnd_float(0) col_float,
                    rnd_double(0) col_double,
                    rnd_long256() col_long256,
                    rnd_varchar(1, 40, 1) col_varchar,
                    rnd_str(5, 20, 1) col_string,
                    rnd_char() col_char,
                    rnd_symbol('AAPL', 'GOOGL', 'MSFT', 'AMZN') col_symbol,
                    rnd_date(to_date('2020', 'yyyy'), to_date('2024', 'yyyy'), 0) col_date,
                    rnd_timestamp(to_timestamp('2020', 'yyyy'), to_timestamp('2024', 'yyyy'), 0) col_timestamp,
                    rnd_bin(10, 100, 1) col_binary,
                    rnd_ipv4() col_ipv4,
                    rnd_uuid4() col_uuid,
                    rnd_geohash(8) col_geohash_byte,
                    rnd_geohash(16) col_geohash_short,
                    rnd_geohash(32) col_geohash_int,
                    array[rnd_double(), rnd_double(), rnd_double()] col_array,
                    rnd_decimal(7,1,2) col_decimal,
                  from long_sequence(1000)
                ) timestamp(col_timestamp) partition by month
                """
        );
        Rnd rnd = TestUtils.generateRandom(LOG);
        getSimpleTester()
                .withForceRecvFragmentationChunkSize(Math.max(1, rnd.nextInt(1024)))
                .withForceSendFragmentationChunkSize(Math.max(1, rnd.nextInt(1024)))
                .run((_, _) -> {
                            try (TestHttpClient testHttpClient = new TestHttpClient()) {
                                testHttpClient.assertGet(
                                        "/api/v1/sql/validate",
                                        "{\"query\":\"select * from xyz limit 10\"," +
                                                "\"columns\":[" +
                                                "{\"name\":\"col_boolean\",\"type\":\"BOOLEAN\"}," +
                                                "{\"name\":\"col_byte\",\"type\":\"BYTE\"}," +
                                                "{\"name\":\"col_short\",\"type\":\"SHORT\"}," +
                                                "{\"name\":\"col_int\",\"type\":\"INT\"}," +
                                                "{\"name\":\"col_long\",\"type\":\"LONG\"}," +
                                                "{\"name\":\"col_float\",\"type\":\"FLOAT\"}," +
                                                "{\"name\":\"col_double\",\"type\":\"DOUBLE\"}," +
                                                "{\"name\":\"col_long256\",\"type\":\"LONG256\"}," +
                                                "{\"name\":\"col_varchar\",\"type\":\"VARCHAR\"}," +
                                                "{\"name\":\"col_string\",\"type\":\"STRING\"}," +
                                                "{\"name\":\"col_char\",\"type\":\"CHAR\"}," +
                                                "{\"name\":\"col_symbol\",\"type\":\"SYMBOL\"}," +
                                                "{\"name\":\"col_date\",\"type\":\"DATE\"}," +
                                                "{\"name\":\"col_timestamp\",\"type\":\"TIMESTAMP\"}," +
                                                "{\"name\":\"col_binary\",\"type\":\"BINARY\"}," +
                                                "{\"name\":\"col_ipv4\",\"type\":\"IPv4\"}," +
                                                "{\"name\":\"col_uuid\",\"type\":\"UUID\"}," +
                                                "{\"name\":\"col_geohash_byte\",\"type\":\"GEOHASH(8b)\"}," +
                                                "{\"name\":\"col_geohash_short\",\"type\":\"GEOHASH(16b)\"}," +
                                                "{\"name\":\"col_geohash_int\",\"type\":\"GEOHASH(32b)\"}," +
                                                "{\"name\":\"col_array\",\"type\":\"ARRAY\",\"dim\":1,\"elemType\":\"DOUBLE\"}," +
                                                "{\"name\":\"col_decimal\",\"type\":\"DECIMAL(7,1)\"}" +
                                                "],\"timestamp\":13}",
                                        "select * from xyz limit 10"
                                );
                            }
                        }
                );
    }

    @Test
    public void testValidateTickDateVariableAlterPartitionAndLimit() throws Exception {
        final long now1200 = MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z");
        final long now0300 = MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z");
        execute("CREATE TABLE t_wal (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY HOUR WAL");
        execute("""
                INSERT INTO t_wal VALUES
                ('2024-01-02T08:00:00.000000Z', 1),
                ('2024-01-02T10:00:00.000000Z', 2),
                ('2024-01-02T11:00:00.000000Z', 3),
                ('2024-01-02T13:00:00.000000Z', 4)
                """);
        execute("CREATE TABLE t_wal_ns (ts TIMESTAMP_NS, v INT) TIMESTAMP(ts) PARTITION BY HOUR WAL");
        execute("""
                INSERT INTO t_wal_ns VALUES
                ('2024-01-02T08:00:00.000000000Z', 1),
                ('2024-01-02T10:00:00.000000000Z', 2)
                """);
        execute("CREATE TABLE t_nonwal (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
        execute("""
                INSERT INTO t_nonwal VALUES
                ('2024-01-02T08:00:00.000000Z', 1),
                ('2024-01-02T10:00:00.000000Z', 2)
                """);
        execute("CREATE TABLE t_lim (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("""
                INSERT INTO t_lim
                SELECT timestamp_sequence('2024-01-02T00:00:00.000000Z', 60_000_000L), x::int
                FROM long_sequence(15)
                """);
        drainWalQueue();

        final String lim1 = "SELECT ts, v FROM t_lim ORDER BY ts DESC, v ASC LIMIT CASE WHEN now() IN '$today + 570m..$now' THEN 10 ELSE 5 END";
        final String lim2 = "SELECT ts, v FROM t_lim ORDER BY ts DESC, v ASC LIMIT CASE WHEN now() IN '$today + 60m..$now - 6h' THEN 10 ELSE 5 END";
        final String lim3 = "SELECT ts, v FROM t_lim ORDER BY ts DESC, v ASC LIMIT CASE WHEN now() IN '[$now..$today + 1024d]T09:00' THEN 10 ELSE 5 END";
        final String limSignFlip = "SELECT ts, v FROM t_lim ORDER BY ts DESC, v ASC LIMIT CASE WHEN now() IN '$today + 570m..$now' THEN -5 ELSE 10 END";
        final String badAlter = "ALTER TABLE t_wal DROP PARTITION WHERE ts IN '$today;1x'";
        final String badLimit = "SELECT ts, v FROM t_lim ORDER BY ts DESC, v ASC LIMIT CASE WHEN now() IN '$today;1x' THEN 10 ELSE 5 END";
        final String overLimitAlter = "ALTER TABLE t_wal DROP PARTITION WHERE ts IN '[$today..$today + 2000d]T09:00'";

        // At 03:00 (validation clock before range start), time-dependent reversed ranges in WAL
        // ALTER PARTITION, non-WAL validation, and multi-key ORDER BY ... LIMIT still validate
        // cleanly, while syntax and live-clock interval-limit errors still fail validation.
        getSimpleTester()
                .withMicrosecondClock(() -> now0300)
                .withNanosClock(() -> now0300 * 1_000L)
                .run((_, _) -> {
                    try (TestHttpClient client = new TestHttpClient()) {
                        for (String sql : new String[]{
                                "ALTER TABLE t_wal DROP PARTITION WHERE ts IN '$today + 570m..$now'",
                                "ALTER TABLE t_wal CONVERT PARTITION TO PARQUET WHERE ts IN '$today + 570m..$now'",
                                "ALTER TABLE t_wal CONVERT PARTITION TO NATIVE WHERE ts IN '$today + 570m..$now'",
                                "ALTER TABLE t_wal DETACH PARTITION WHERE ts IN '$today + 570m..$now'",
                                "ALTER TABLE t_wal_ns DROP PARTITION WHERE ts IN '$today + 570m..$now'",
                                "ALTER TABLE t_nonwal DROP PARTITION WHERE ts NOT IN '$today + 570m..$now'"
                        }) {
                            client.assertGet("/api/v1/sql/validate", "{\"queryType\":\"ALTER TABLE\"}", sql);
                        }

                        // Non-WAL validation runs filterPartitions with empty intervals at 03:00,
                        // reporting no matched partitions rather than failing with Invalid date range.
                        client.assertGet(
                                "/api/v1/sql/validate",
                                "{\"query\":\"ALTER TABLE t_nonwal DROP PARTITION WHERE ts IN '$today + 570m..$now'\",\"error\":\"no partitions matched WHERE clause\",\"position\":42}",
                                "ALTER TABLE t_nonwal DROP PARTITION WHERE ts IN '$today + 570m..$now'"
                        );

                        for (String sql : new String[]{lim1, lim2, limSignFlip}) {
                            client.assertGet(
                                    "/api/v1/sql/validate",
                                    "{\"query\":\"" + sql + "\",\"columns\":[{\"name\":\"ts\",\"type\":\"TIMESTAMP\"},{\"name\":\"v\",\"type\":\"INT\"}],\"timestamp\":0}",
                                    sql
                            );
                        }

                        client.assertGet(
                                "/api/v1/sql/validate",
                                "{\"query\":\"" + badAlter + "\",\"error\":\"Invalid duration unit: x\",\"position\":" + badAlter.indexOf('\'') + "}",
                                badAlter
                        );
                        client.assertGet(
                                "/api/v1/sql/validate",
                                "{\"query\":\"" + badLimit + "\",\"error\":\"Invalid duration unit: x\",\"position\":" + badLimit.indexOf('\'') + "}",
                                badLimit
                        );
                        client.assertGet(
                                "/api/v1/sql/validate",
                                "{\"query\":\"" + overLimitAlter + "\",\"error\":\"Date range expansion produces too many intervals (max 1024)\",\"position\":" + overLimitAlter.indexOf('\'') + "}",
                                overLimitAlter
                        );
                        final String maxAt0300 = "ALTER TABLE t_wal DROP PARTITION WHERE ts IN '[$now..$today + 1024d]T09:00'";
                        client.assertGet(
                                "/api/v1/sql/validate",
                                "{\"query\":\"" + maxAt0300 + "\",\"error\":\"Date range expansion produces too many intervals (max 1024)\",\"position\":" + maxAt0300.indexOf('\'') + "}",
                                maxAt0300
                        );

                        // Malformed, invalid-timezone, and over-limit runtime-constant partition
                        // filters fail /api/v1/sql/validate while a valid reversed runtime-const
                        // range still validates cleanly at 03:00.
                        final String badRuntimeWal = "ALTER TABLE t_wal DROP PARTITION WHERE ts NOT IN to_str(now(), 'yyyy/MM/dd')";
                        client.assertGet(
                                "/api/v1/sql/validate",
                                "{\"query\":\"" + badRuntimeWal + "\",\"error\":\"Invalid date: 2024/01/02\",\"position\":" + badRuntimeWal.indexOf("to_str") + "}",
                                badRuntimeWal
                        );
                        final String badRuntimeNonWal = "ALTER TABLE t_nonwal DROP PARTITION WHERE ts NOT IN to_str(now(), 'yyyy/MM/dd')";
                        client.assertGet(
                                "/api/v1/sql/validate",
                                "{\"query\":\"" + badRuntimeNonWal + "\",\"error\":\"Invalid date: 2024/01/02\",\"position\":" + badRuntimeNonWal.indexOf("to_str") + "}",
                                badRuntimeNonWal
                        );
                        final String badTzRuntimeWal = "ALTER TABLE t_wal DROP PARTITION WHERE ts NOT IN concat(to_str(now(), 'yyyy-MM-dd'), '@Invalid/Zone')";
                        client.assertGet(
                                "/api/v1/sql/validate",
                                "{\"query\":\"" + badTzRuntimeWal + "\",\"error\":\"invalid timezone: Invalid/Zone\",\"position\":" + badTzRuntimeWal.indexOf("concat") + "}",
                                badTzRuntimeWal
                        );
                        final String overLimitRuntimeWal = "ALTER TABLE t_wal DROP PARTITION WHERE ts NOT IN concat('[$today..$today + ', to_str(now(), 'yyyy'), 'd]T09:00')";
                        client.assertGet(
                                "/api/v1/sql/validate",
                                "{\"query\":\"" + overLimitRuntimeWal + "\",\"error\":\"Date range expansion produces too many intervals (max 1024)\",\"position\":" + overLimitRuntimeWal.indexOf("concat") + "}",
                                overLimitRuntimeWal
                        );
                        client.assertGet(
                                "/api/v1/sql/validate",
                                "{\"queryType\":\"ALTER TABLE\"}",
                                "ALTER TABLE t_wal DROP PARTITION WHERE ts NOT IN concat('$today + 570m..', CASE WHEN now() > 0 THEN '$now' ELSE '$now' END)"
                        );
                    }
                });

        // At 12:00 (live clock after range start), all valid ALTER PARTITION and LIMIT statements
        // validate cleanly, including [$now..$today + 1024d]T09:00 and non-WAL IN matching 10:00.
        getSimpleTester()
                .withMicrosecondClock(() -> now1200)
                .withNanosClock(() -> now1200 * 1_000L)
                .run((_, _) -> {
                    try (TestHttpClient client = new TestHttpClient()) {
                        for (String sql : new String[]{
                                "ALTER TABLE t_wal DROP PARTITION WHERE ts IN '$today + 570m..$now'",
                                "ALTER TABLE t_wal DROP PARTITION WHERE ts IN '[$now..$today + 1024d]T09:00'",
                                "ALTER TABLE t_nonwal DROP PARTITION WHERE ts IN '$today + 570m..$now'",
                                "ALTER TABLE t_nonwal DROP PARTITION WHERE ts NOT IN '$today + 570m..$now'"
                        }) {
                            client.assertGet("/api/v1/sql/validate", "{\"queryType\":\"ALTER TABLE\"}", sql);
                        }
                        for (String sql : new String[]{lim1, lim2, lim3, limSignFlip}) {
                            client.assertGet(
                                    "/api/v1/sql/validate",
                                    "{\"query\":\"" + sql + "\",\"columns\":[{\"name\":\"ts\",\"type\":\"TIMESTAMP\"},{\"name\":\"v\",\"type\":\"INT\"}],\"timestamp\":0}",
                                    sql
                            );
                        }
                    }
                });

        // Validation must not modify t_nonwal.
        assertQuery("SELECT v FROM t_nonwal ORDER BY ts")
                .expectSize()
                .returns("""
                        v
                        1
                        2
                        """);
    }

    @Test
    public void testValidationDynamicPivotNowAndToday() throws Exception {
        final long day1Noon = MicrosFormatUtils.parseTimestamp("2026-06-14T12:00:00.000000Z");
        final long day2Noon = MicrosFormatUtils.parseTimestamp("2026-06-15T12:00:00.000000Z");
        setCurrentMicros(day2Noon);
        execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO t VALUES
                ('2026-06-14T10:00:00.000000Z', 'day1', 10),
                ('2026-06-15T10:00:00.000000Z', 'day2', 20)
                """);
        final String nowSql = "SELECT * FROM t PIVOT (sum(v) FOR sym IN (SELECT sym FROM t WHERE ts <= now()))";
        final String notInTodaySql = "SELECT * FROM t PIVOT (sum(v) FOR sym IN (SELECT sym FROM t WHERE ts NOT IN '$today'))";
        final String inTodaySql = "SELECT * FROM t PIVOT (sum(v) FOR sym IN (SELECT sym FROM t WHERE ts IN '$today'))";
        final String expectedNow = "{\"query\":\"" + nowSql + "\",\"columns\":[{\"name\":\"day1\",\"type\":\"LONG\"},{\"name\":\"day2\",\"type\":\"LONG\"}],\"timestamp\":-1}";
        final String expectedNotInToday = "{\"query\":\"" + notInTodaySql + "\",\"columns\":[{\"name\":\"day1\",\"type\":\"LONG\"}],\"timestamp\":-1}";
        final String expectedInToday = "{\"query\":\"" + inTodaySql + "\",\"columns\":[{\"name\":\"day2\",\"type\":\"LONG\"}],\"timestamp\":-1}";

        getSimpleTester().withMicrosecondClock(() -> currentMicros).run((_, _) -> {
            // Fresh connection with no prior /exec (nowMicros would be 0 without initNow()).
            try (TestHttpClient client = new TestHttpClient()) {
                client.assertGet("/api/v1/sql/validate", expectedNow, nowSql);
            }
            try (TestHttpClient client = new TestHttpClient()) {
                client.assertGet("/api/v1/sql/validate", expectedNotInToday, notInTodaySql);
            }

            // Reused keep-alive connection whose prior request ran on day 1.
            try (TestHttpClient client = new TestHttpClient()) {
                client.setKeepConnection(true);
                currentMicros = day1Noon;
                client.assertGet(
                        "/exec",
                        "{\"query\":\"SELECT 1\",\"columns\":[{\"name\":\"1\",\"type\":\"INT\"}],\"timestamp\":-1,\"dataset\":[[1]],\"count\":1}",
                        "SELECT 1"
                );
                currentMicros = day2Noon;
                client.assertGet("/api/v1/sql/validate", expectedNow, nowSql);
                client.assertGet("/api/v1/sql/validate", expectedNotInToday, notInTodaySql);
                client.assertGet("/api/v1/sql/validate", expectedInToday, inTodaySql);
            }
        });
    }

    @Test
    public void testValidationOk() throws Exception {
        execute("create table xyz as (select rnd_int() a from long_sequence(1000))");
        Rnd rnd = TestUtils.generateRandom(LOG);
        getSimpleTester()
                .withForceRecvFragmentationChunkSize(Math.max(1, rnd.nextInt(1024)))
                .withForceSendFragmentationChunkSize(Math.max(1, rnd.nextInt(1024)))
                .run((_, _) -> {
                    try (TestHttpClient testHttpClient = new TestHttpClient()) {
                        testHttpClient.assertGet(
                                "/api/v1/sql/validate",
                                "{\"query\":\"select count() from xyz\",\"columns\":[{\"name\":\"count\",\"type\":\"LONG\"}],\"timestamp\":-1}",
                                "select count() from xyz"
                        );
                    }
                });
    }

    @Test
    public void testValidationPivotInSubqueryDateVarTickRanges() throws Exception {
        final long now0300 = MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z");
        final long now1200 = MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z");
        setCurrentMicros(now1200);
        execute("CREATE TABLE t_pivot (ts TIMESTAMP, sym SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("""
                INSERT INTO t_pivot VALUES
                ('2024-01-02T08:00:00.000000Z', 'early', 10),
                ('2024-01-02T09:00:00.000000Z', 'd0_09', 15),
                ('2024-01-02T10:00:00.000000Z', 'midday', 25),
                ('2024-01-02T13:00:00.000000Z', 'late', 20),
                ('2024-01-03T09:00:00.000000Z', 'd1_09', 30)
                """);
        drainWalQueue();

        final String notInSql = "SELECT * FROM t_pivot PIVOT (sum(v) FOR sym IN (SELECT sym FROM t_pivot WHERE ts NOT IN '$today + 570m..$now'))";
        final String bareInSql = "SELECT * FROM t_pivot PIVOT (sum(v) FOR sym IN (SELECT sym FROM t_pivot WHERE ts IN '$today + 570m..$now'))";
        final String limitSql = "SELECT * FROM t_pivot PIVOT (sum(v) FOR sym IN (SELECT sym FROM t_pivot WHERE ts IN '[$now..$today + 1024d]T09:00'))";
        final String nonPivotSql = "SELECT ts, v FROM t_pivot WHERE ts IN '$today + 570m..$now' AND v > 0";

        final String expectedNotIn = "{\"query\":\"" + notInSql + "\","
                + "\"columns\":[{\"name\":\"early\",\"type\":\"LONG\"},{\"name\":\"d0_09\",\"type\":\"LONG\"},"
                + "{\"name\":\"late\",\"type\":\"LONG\"},{\"name\":\"d1_09\",\"type\":\"LONG\"}],\"timestamp\":-1}";
        final String expectedBareIn = "{\"query\":\"" + bareInSql + "\","
                + "\"columns\":[{\"name\":\"midday\",\"type\":\"LONG\"}],\"timestamp\":-1}";
        final String expectedLimit = "{\"query\":\"" + limitSql + "\","
                + "\"columns\":[{\"name\":\"d1_09\",\"type\":\"LONG\"}],\"timestamp\":-1}";
        final String expectedNonPivot = "{\"query\":\"" + nonPivotSql + "\","
                + "\"columns\":[{\"name\":\"ts\",\"type\":\"TIMESTAMP\"},{\"name\":\"v\",\"type\":\"INT\"}],\"timestamp\":0}";

        getSimpleTester()
                .withMicrosecondClock(testMicrosClock)
                .run((_, _) -> {
                    // Fresh HTTP connections at 12:00 (nowMicros == 0 before validate)
                    currentMicros = now1200;
                    try (TestHttpClient client = new TestHttpClient()) {
                        client.assertGet("/api/v1/sql/validate", expectedNotIn, notInSql);
                        client.assertGet("/api/v1/sql/validate", expectedBareIn, bareInSql);
                        client.assertGet("/api/v1/sql/validate", expectedLimit, limitSql);
                    }

                    // Keep-alive HTTP connection after /exec at 03:00 -> /validate at 12:00
                    try (TestHttpClient client = new TestHttpClient()) {
                        client.setKeepConnection(true);
                        currentMicros = now0300;
                        client.assertGet(
                                "/exec",
                                "{\"query\":\"SELECT 1\",\"columns\":[{\"name\":\"1\",\"type\":\"INT\"}],\"timestamp\":-1,\"dataset\":[[1]],\"count\":1}",
                                "SELECT 1"
                        );
                        currentMicros = now1200;
                        client.assertGet("/api/v1/sql/validate", expectedNotIn, notInSql);
                        client.assertGet("/api/v1/sql/validate", expectedLimit, limitSql);

                        // At wall clock 03:00, PIVOT ranges genuinely fail while non-PIVOT validation still succeeds
                        currentMicros = now0300;
                        client.assertGet(
                                "/api/v1/sql/validate",
                                "{\"query\":\"" + notInSql + "\",\"error\":\"Invalid date range: start is after end\",\"position\":" + notInSql.indexOf('\'') + "}",
                                notInSql
                        );
                        client.assertGet(
                                "/api/v1/sql/validate",
                                "{\"query\":\"" + limitSql + "\",\"error\":\"Date range expansion produces too many intervals (max 1024)\",\"position\":" + limitSql.indexOf('\'') + "}",
                                limitSql
                        );
                        client.assertGet("/api/v1/sql/validate", expectedNonPivot, nonPivotSql);

                        // Connection keeps answering cleanly after validation errors
                        currentMicros = now1200;
                        client.assertGet("/api/v1/sql/validate", expectedNotIn, notInSql);
                    }
                });
    }

    @Test
    public void testAlterPartitionReversedNotInOnReadOnlyPartitionOverHttp() throws Exception {
        final long nowNoon = MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z");
        setCurrentMicros(nowNoon);
        try {
            execute("CREATE TABLE t_ro_http (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t_ro_http VALUES ('2024-01-01T12:00:00.000000Z', 1), ('2024-01-02T12:00:00.000000Z', 2)");
            drainWalQueue();
            final TableToken tt = engine.verifyTableName("t_ro_http");
            try (TableWriter w = getWriter("t_ro_http")) {
                w.getTxWriter().setPartitionReadOnly(0, true);
                w.bumpPartitionTableVersion();
                w.commit();
            }
            engine.releaseAllWriters();
            engine.releaseAllReaders();

            final String bracketLit = "ALTER TABLE t_ro_http DETACH PARTITION WHERE ts NOT IN '[$tomorrow..$yesterday]T[00..01]:00'";
            final String runtimeConst = "ALTER TABLE t_ro_http DETACH PARTITION WHERE ts NOT IN concat('[$tomorrow..$yesterday]', left(to_str(now(), 'yyyy'), 0))";
            final String validNotIn = "ALTER TABLE t_ro_http DETACH PARTITION WHERE ts NOT IN '2024-01-02'";

            getSimpleTester()
                    .withMicrosecondClock(() -> nowNoon)
                    .withNanosClock(() -> nowNoon * 1_000L)
                    .run((_, _) -> {
                        try (TestHttpClient client = new TestHttpClient()) {
                            for (String endpoint : new String[]{"/exec", "/api/v1/sql/validate"}) {
                                client.assertGet(
                                        endpoint,
                                        "{\"query\":\"" + bracketLit + "\",\"error\":\"Invalid date range: start is after end\",\"position\":" + bracketLit.indexOf('\'') + "}",
                                        bracketLit
                                );
                                client.assertGet(
                                        endpoint,
                                        "{\"query\":\"" + runtimeConst + "\",\"error\":\"Invalid date range: start is after end\",\"position\":" + runtimeConst.indexOf("concat") + "}",
                                        runtimeConst
                                );
                                client.assertGet(
                                        endpoint,
                                        "{\"query\":\"" + validNotIn + "\",\"error\":\"cannot detach partition, partition is read-only [table=t_ro_http, partition=2024-01-01]\",\"position\":" + validNotIn.indexOf("ts NOT IN") + "}",
                                        validNotIn
                                );
                            }
                        }
                    });
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tt));
        } finally {
            setCurrentMicros(-1);
        }
    }

    @Test
    public void testValidationSyntaxError() throws Exception {
        execute("create table xyz as (select rnd_int() a from long_sequence(1000))");
        Rnd rnd = TestUtils.generateRandom(LOG);
        getSimpleTester()
                .withForceRecvFragmentationChunkSize(Math.max(1, rnd.nextInt(1024)))
                .withForceSendFragmentationChunkSize(Math.max(1, rnd.nextInt(1024)))
                .run((_, _) -> {
                            try (TestHttpClient testHttpClient = new TestHttpClient()) {
                                testHttpClient.assertGet(
                                        "/api/v1/sql/validate",
                                        "{\"query\":\"select a, b from xyz\",\"error\":\"Invalid column: b\",\"position\":10}",
                                        "select a, b from xyz"
                                );
                            }
                        }
                );
    }
}
