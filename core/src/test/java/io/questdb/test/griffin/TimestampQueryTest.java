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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.std.Chars;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TableModel;
import org.junit.Assert;
import org.junit.Test;

import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.TimeZone;
import java.util.function.LongPredicate;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;

public class TimestampQueryTest extends AbstractCairoTest {

    @Test
    public void testCast2AsValidColumnNameTouchFunction() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table xyz(time timestamp, cast2 geohash(8c)) timestamp(time) partition by DAY;");
            execute("INSERT INTO xyz VALUES(1609459199000000, #u33d8b12)");
            String expected = "touch\n{\"data_pages\": 2, \"index_key_pages\":0, \"index_values_pages\": 0}\n";
            String query = "select touch(select time, cast2 from xyz);";
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testCastAsValidColumnNameSelectTest() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table xyz(time timestamp, \"cast\" geohash(8c)) timestamp(time) partition by DAY;");
            execute("INSERT INTO xyz VALUES(1609459199000000, #u33d8b12)");
            String expected = """
                    time\tcast
                    2020-12-31T23:59:59.000000Z\tu33d8b12
                    """;
            String query = "select time, \"cast\" from xyz;";
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("time")
                    .returns(expected);
        });
    }

    @Test
    public void testConstantFunctionExtractionNanos() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab(i int, ts timestamp_ns) timestamp(ts) partition by DAY;");
            execute("INSERT INTO tab VALUES(0, '2000-01-01T00:00:00.000000000Z')");


            String expected = """
                    i\tts
                    0\t2000-01-01T00:00:00.000000000Z
                    """;
            // constant function
            String query = "select * from tab where ts = 946684800000000000 + 0;";

            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(expected);
        });
    }

    @Test
    public void testDesignatedTimestampOpSymbolColumns() throws Exception {
        assertQuery("select a, dk, k from x where dk < cast(a as timestamp)")
                .ddl("create table x as (select cast(concat('1970-01-01T00:00:00.0', (case when x > 3 then x else x - 1 end), '0000Z') as symbol) a, timestamp_sequence(0, 10000) dk, timestamp_sequence(0, 10000) k from long_sequence(5)) timestamp(k)")
                .timestamp("k")
                .returns("""
                        a\tdk\tk
                        1970-01-01T00:00:00.040000Z\t1970-01-01T00:00:00.030000Z\t1970-01-01T00:00:00.030000Z
                        1970-01-01T00:00:00.050000Z\t1970-01-01T00:00:00.040000Z\t1970-01-01T00:00:00.040000Z
                        """);
    }

    @Test
    public void testEqualityTimestampFormatYearAndMonthNegativeTest() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("timestamp")
                    .returns(expected);
            // test where ts ='2021-01'
            expected = "symbol\tme_seq_num\ttimestamp\n";
            query = "SELECT * FROM ob_mem_snapshot where timestamp ='2021-01'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
            // test where ts ='2020-11'
            expected = "symbol\tme_seq_num\ttimestamp\n";
            query = "SELECT * FROM ob_mem_snapshot where timestamp ='2020-11'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testEqualityTimestampFormatYearAndMonthPositiveTest() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("timestamp")
                    .returns(expected);
            // test where ts ='2020-12'
            expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            query = "SELECT * FROM ob_mem_snapshot where timestamp IN '2020-12'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testEqualityTimestampFormatYearOnlyNegativeTest() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("timestamp")
                    .returns(expected);
            // test where ts ='2021'
            expected = "symbol\tme_seq_num\ttimestamp\n";
            query = "SELECT * FROM ob_mem_snapshot where timestamp ='2021'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testEqualityTimestampFormatYearOnlyPositiveTest() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // test where ts ='2020'
            expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            query = "SELECT * FROM ob_mem_snapshot where timestamp IN '2020'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testEqualsToTimestampFormatYearMonthDay() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // test
            expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            query = "SELECT * FROM ob_mem_snapshot where timestamp IN '2020-12-31'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testEqualsToTimestampFormatYearMonthDayHour() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // test
            expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            query = "SELECT * FROM ob_mem_snapshot where timestamp IN '2020-12-31T23'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testEqualsToTimestampFormatYearMonthDayHourMinute() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // test
            expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            query = "SELECT * FROM ob_mem_snapshot where timestamp IN '2020-12-31T23:59'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testEqualsToTimestampFormatYearMonthDayHourMinuteSecond() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // test
            expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            query = "SELECT * FROM ob_mem_snapshot where timestamp = '2020-12-31T23:59:59'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testEqualsToTimestampWithMicrosecond() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000001)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000001Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // test
            expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000001Z
                    """;
            query = "SELECT * FROM ob_mem_snapshot where timestamp = '2020-12-31T23:59:59.000001Z'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testInsertAsSelectTimestampVarcharCast() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (l long, t timestamp) timestamp(t) partition by DAY");
            execute("insert into x select 1, '2024-02-27T00:00:00'::varchar");
            assertQuery("select * from x")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("t")
                    .returns("l\tt\n1\t2024-02-27T00:00:00.000000Z\n");
        });
    }

    @Test
    public void testIntervalEquality() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE interval_test_micro(id INT, micro_time TIMESTAMP) TIMESTAMP(micro_time) PARTITION BY DAY");
            execute("INSERT INTO interval_test_micro VALUES(1, '2021-01-01T09:00:00.000100Z'::TIMESTAMP)");
            execute("INSERT INTO interval_test_micro VALUES(2, '2021-01-01T10:00:00.000200Z'::TIMESTAMP)");
            execute("INSERT INTO interval_test_micro VALUES(3, '2021-01-02T09:00:00.000300Z'::TIMESTAMP)");

            // Test ConstCheckFunc with microsecond intervals - comparing interval function to constant interval
            String expected = """
                    id\tmicro_time\tis_constant_interval
                    1\t2021-01-01T09:00:00.000100Z\ttrue
                    2\t2021-01-01T10:00:00.000200Z\ttrue
                    3\t2021-01-02T09:00:00.000300Z\tfalse
                    """;
            String query = "SELECT id, micro_time, " +
                    "interval(date_trunc('day', micro_time), dateadd('d', 1, date_trunc('day', micro_time))) = " +
                    "interval('2021-01-01T00:00:00.000000Z'::TIMESTAMP, '2021-01-02T00:00:00.000000Z'::TIMESTAMP) as is_constant_interval " +
                    "FROM interval_test_micro ORDER BY micro_time";
            assertQuery(query)
                    .timestamp("micro_time")
                    .expectSize()
                    .returns(expected);

            // Test NullCheckFunc with microsecond intervals - comparing interval function to null interval
            String expected2 = """
                    id\tmicro_time\tis_null_interval
                    1\t2021-01-01T09:00:00.000100Z\tfalse
                    2\t2021-01-01T10:00:00.000200Z\tfalse
                    3\t2021-01-02T09:00:00.000300Z\tfalse
                    """;
            String query2 = "SELECT id, micro_time, " +
                    "interval(date_trunc('day', micro_time), dateadd('d', 1, date_trunc('day', micro_time))) = " +
                    "null::interval as is_null_interval " +
                    "FROM interval_test_micro ORDER BY micro_time";
            assertQuery(query2)
                    .timestamp("micro_time")
                    .expectSize()
                    .returns(expected2);

            String expected3 = """
                    id\tmicro_time\tis_not_null_interval
                    1\t2021-01-01T09:00:00.000100Z\ttrue
                    2\t2021-01-01T10:00:00.000200Z\ttrue
                    3\t2021-01-02T09:00:00.000300Z\ttrue
                    """;
            String query3 = "SELECT id, micro_time, " +
                    "interval(date_trunc('day', micro_time), dateadd('d', 1, date_trunc('day', micro_time))) != " +
                    "null::interval as is_not_null_interval " +
                    "FROM interval_test_micro ORDER BY micro_time";
            assertQuery(query3)
                    .timestamp("micro_time")
                    .expectSize()
                    .returns(expected3);
        });
    }

    @Test
    public void testLMoreThanOrEqualsToTimestampFormatYearOnlyPositiveTest1() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // test
            expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            query = "SELECT * FROM ob_mem_snapshot where timestamp >= '2020'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testLMoreThanTimestampFormatYearOnlyPositiveTest1() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // test
            expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            query = "SELECT * FROM ob_mem_snapshot where timestamp > '2019'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testLessThanOrEqualsToTimestampFormatYearOnlyNegativeTest1() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // test
            expected = "symbol\tme_seq_num\ttimestamp\n";
            query = "SELECT * FROM ob_mem_snapshot where timestamp <= '2019'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testLessThanOrEqualsToTimestampFormatYearOnlyNegativeTest2() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // test
            expected = "symbol\tme_seq_num\ttimestamp\n";
            query = "SELECT * FROM ob_mem_snapshot where '2021' <=  timestamp";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testLessThanOrEqualsToTimestampFormatYearOnlyPositiveTest1() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // test
            expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            query = "SELECT * FROM ob_mem_snapshot where timestamp <= '2021'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testLessThanOrEqualsToTimestampFormatYearOnlyPositiveTest2() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // test
            expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            query = "SELECT * FROM ob_mem_snapshot where '2020' <=  timestamp";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testLessThanTimestampFormatYearOnlyNegativeTest1() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // test
            expected = "symbol\tme_seq_num\ttimestamp\n";
            query = "SELECT * FROM ob_mem_snapshot where timestamp <'2020'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testLessThanTimestampFormatYearOnlyNegativeTest2() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // test
            expected = "symbol\tme_seq_num\ttimestamp\n";
            query = "SELECT * FROM ob_mem_snapshot where '2021' <  timestamp";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testLessThanTimestampFormatYearOnlyPositiveTest1() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // test
            expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            query = "SELECT * FROM ob_mem_snapshot where timestamp <'2021'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testLessThanTimestampFormatYearOnlyPositiveTest2() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // test
            expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            query = "SELECT * FROM ob_mem_snapshot where '2019' <  timestamp";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testMicrosecondVsNanosecondTimestampAsOfJoin() throws Exception {
        assertMemoryLeak(() -> {
            // Create tables for AS OF JOIN test
            execute("create table micro_events (id int, ts_micro timestamp, value int) timestamp(ts_micro)");
            execute("create table nano_events (id int, ts_nano timestamp_ns, price double) timestamp(ts_nano)");

            // Insert test data with various timestamp precisions
            long baseMicros = 1_577_836_800_123_456L; // 2020-01-01T00:00:00.123456
            long baseNanos = baseMicros * 1000; // 2020-01-01T00:00:00.123456000

            execute("insert into micro_events values (1, " + baseMicros + ", 100)");
            execute("insert into micro_events values (2, " + (baseMicros + 1000) + ", 200)"); // +1ms

            execute("insert into nano_events values (1, " + baseNanos + ", 10.5)");
            execute("insert into nano_events values (2, " + (baseNanos + 500_000) + ", 20.5)"); // +500µs
            execute("insert into nano_events values (3, " + (baseNanos + 1_000_123) + ", 30.5)"); // +1ms+123ns

            // Test AS OF JOIN with mixed timestamp precisions
            assertQuery("select * from micro_events m asof join nano_events n")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .timestamp("ts_micro")
                    .returns("""
                            id\tts_micro\tvalue\tid1\tts_nano\tprice
                            1\t2020-01-01T00:00:00.123456Z\t100\t1\t2020-01-01T00:00:00.123456000Z\t10.5
                            2\t2020-01-01T00:00:00.124456Z\t200\t2\t2020-01-01T00:00:00.123956000Z\t20.5
                            """);
        });
    }

    @Test
    public void testMicrosecondVsNanosecondTimestampAsOfJoinSaturatesOverflow() throws Exception {
        // A micros timestamp past ~year 2262 overflows Long when scaled to nanos in a mixed-resolution
        // ASOF join (AbstractAsOfJoinFastRecordCursor.scaleTimestamp, applied at ~270 join call sites).
        // It must saturate towards +infinity (Long.MAX_VALUE) so the row stays LATER than any in-range
        // master row, rather than wrapping or saturating the other way - which would invert the ASOF
        // ordering and wrongly match it as a predecessor. ScaleTimestampTest pins the helper directly;
        // this exercises the same saturation through the actual fast ASOF join cursor. The negative arm
        // (a pre-1677 timestamp overflowing towards -infinity) is unreachable here: a designated
        // timestamp cannot be stored before 1970, so it stays pinned only at the helper level.
        assertMemoryLeak(() -> {
            execute("create table master_nanos (mid int, ts timestamp_ns) timestamp(ts)");
            execute("insert into master_nanos values (10, 1577836800000000000)"); // 2020

            // The slave's only row is past 2262: scaled micros->nanos it overflows and saturates to
            // Long.MAX_VALUE (latest), so it is NOT an ASOF predecessor of the 2020 master row and the
            // slave columns are NULL. The wrong saturation direction (MIN) would make it earliest and
            // wrongly match it.
            execute("create table slave_over (sid int, ts timestamp) timestamp(ts)");
            execute("insert into slave_over values (1, 9300000000000000)"); // ~year 2264 micros
            assertQuery("select mid, sid from master_nanos m asof join slave_over s")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("mid\tsid\n10\tnull\n");

            // Control: an in-range 2019 slave scales without overflow and IS the ASOF predecessor,
            // confirming the NULL above is the saturation excluding the row, not a broken join.
            execute("create table slave_ok (sid int, ts timestamp) timestamp(ts)");
            execute("insert into slave_ok values (2, 1546300800000000)"); // 2019
            assertQuery("select mid, sid from master_nanos m asof join slave_ok s")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("mid\tsid\n10\t2\n");
        });
    }

    @Test
    public void testMicrosecondVsNanosecondTimestampJoin() throws Exception {
        assertMemoryLeak(() -> {
            // Create tables for JOIN test
            execute("create table micro_table (id int, ts_micro timestamp) timestamp(ts_micro)");
            execute("create table nano_table (id int, ts_nano timestamp_ns) timestamp(ts_nano)");

            // Insert test data: one microsecond value, two nanosecond values (one matching, one with extra precision)
            long micros = 1577836800123456L; // 2020-01-01T00:00:00.123456
            long nanosMatching = micros * 1000; // 2020-01-01T00:00:00.123456000 (matching)
            long nanosWithExtra = nanosMatching + 789; // 2020-01-01T00:00:00.123456789 (extra precision)

            execute("insert into micro_table values (1, " + micros + ")");
            execute("insert into nano_table values (1, " + nanosMatching + "), (2, " + nanosWithExtra + ")");

            // Test 1: JOIN with explicit nanos->micros cast (should work with both nano rows)
            assertQuery("select * from micro_table m join nano_table n on m.ts_micro = CAST(n.ts_nano as timestamp)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts_micro")
                    .returns("""
                            id\tts_micro\tid1\tts_nano
                            1\t2020-01-01T00:00:00.123456Z\t1\t2020-01-01T00:00:00.123456000Z
                            1\t2020-01-01T00:00:00.123456Z\t2\t2020-01-01T00:00:00.123456789Z
                            """);

            // Test 2: JOIN without explicit cast (should succeed with implicit casting)
            // Only the matching precision row should join
            assertQuery("select * from micro_table m join nano_table n on m.ts_micro = n.ts_nano")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tts_micro\tid1\tts_nano
                            1\t2020-01-01T00:00:00.123456Z\t1\t2020-01-01T00:00:00.123456000Z
                            """);
        });
    }

    @Test
    public void testMicrosecondVsNanosecondTimestampLtJoin() throws Exception {
        assertMemoryLeak(() -> {
            // Create tables for LT JOIN test
            execute("create table micro_orders (order_id int, ts_micro timestamp, amount int) timestamp(ts_micro)");
            execute("create table nano_trades (trade_id int, ts_nano timestamp_ns, quantity double) timestamp(ts_nano)");

            // Insert test data
            long orderTime = 1_577_836_800_123_456L; // 2020-01-01T00:00:00.123456
            long tradeTime1 = orderTime * 1000 - 1_000_000; // 1ms before order
            long tradeTime2 = orderTime * 1000 + 500_000; // 500µs after order

            execute("insert into micro_orders values (1, " + orderTime + ", 1000)");
            execute("insert into nano_trades values (1, " + tradeTime1 + ", 100.0)");
            execute("insert into nano_trades values (2, " + tradeTime2 + ", 200.0)");

            // Test LT JOIN with mixed timestamp precisions
            assertQuery("select * from micro_orders m lt join nano_trades t")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .timestamp("ts_micro")
                    .returns("""
                            order_id\tts_micro\tamount\ttrade_id\tts_nano\tquantity
                            1\t2020-01-01T00:00:00.123456Z\t1000\t1\t2020-01-01T00:00:00.122456000Z\t100.0
                            """);
        });
    }

    @Test
    public void testMicrosecondVsNanosecondTimestampSpliceJoin() throws Exception {
        assertMemoryLeak(() -> {
            // Create tables for SPLICE JOIN test
            execute("create table micro_base (id int, ts_micro timestamp, status symbol) timestamp(ts_micro)");
            execute("create table nano_updates (id int, ts_nano timestamp_ns, flag symbol) timestamp(ts_nano)");

            // Insert test data with correct timestamp arithmetic
            long baseTime = 1_577_836_800_000_000L; // 2020-01-01T00:00:00.000000 (microseconds)
            execute("insert into micro_base values (1, " + baseTime + ", 'A')");
            execute("insert into micro_base values (2, " + (baseTime + 2_000) + ", 'B')"); // +2ms

            execute("insert into nano_updates values (1, " + (baseTime * 1000 + 1_000_000) + ", 'X')"); // +1ms
            execute("insert into nano_updates values (2, " + (baseTime * 1000 + 3_000_000) + ", 'Y')"); // +3ms

            // Test SPLICE JOIN with mixed timestamp precisions (no ON clause - true SPLICE JOIN semantics)
            // SPLICE JOIN returns all records from both tables with prevailing records
            // Expected: 4 rows total (2 from each table with their prevailing counterparts)
            assertQuery("select * from micro_base m splice join nano_updates n")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tts_micro\tstatus\tid1\tts_nano\tflag
                            1\t2020-01-01T00:00:00.000000Z\tA\tnull\t\t
                            1\t2020-01-01T00:00:00.000000Z\tA\t1\t2020-01-01T00:00:00.001000000Z\tX
                            2\t2020-01-01T00:00:00.002000Z\tB\t1\t2020-01-01T00:00:00.001000000Z\tX
                            2\t2020-01-01T00:00:00.002000Z\tB\t2\t2020-01-01T00:00:00.003000000Z\tY
                            """);
        });
    }

    @Test
    public void testMicrosecondVsNanosecondTimestampWhereClause() throws Exception {
        assertMemoryLeak(() -> {
            // Create table for WHERE clause test
            execute("create table ts_table (id int, ts_micro timestamp, ts_nano timestamp_ns)");

            // Insert test data: one microsecond value, two nanosecond values (one matching, one with extra precision)
            long micros = 1577836800123456L; // 2020-01-01T00:00:00.123456
            long nanosMatching = micros * 1000; // 2020-01-01T00:00:00.123456000 (matching)
            long nanosWithExtra = nanosMatching + 789; // 2020-01-01T00:00:00.123456789 (extra precision)

            execute("insert into ts_table values (1, " + micros + ", " + nanosMatching + ")");
            execute("insert into ts_table values (2, " + micros + ", " + nanosWithExtra + ")");

            // Test 1: WHERE clause with explicit nanos->micros cast (should work with both rows)
            assertQuery("select * from ts_table where ts_micro = CAST(ts_nano as timestamp)")
                    .noLeakCheck()
                    .returns("""
                            id\tts_micro\tts_nano
                            1\t2020-01-01T00:00:00.123456Z\t2020-01-01T00:00:00.123456000Z
                            2\t2020-01-01T00:00:00.123456Z\t2020-01-01T00:00:00.123456789Z
                            """);

            // Test 2: WHERE clause without explicit cast
            // Row 1 has matching precision: microseconds convert to same nanoseconds
            assertQuery("select * from ts_table where ts_micro = ts_nano")
                    .noLeakCheck()
                    .returns("""
                            id\tts_micro\tts_nano
                            1\t2020-01-01T00:00:00.123456Z\t2020-01-01T00:00:00.123456000Z
                            """);
        });
    }

    @Test
    public void testMinOnTimestampEmptyResutlSetIsNull() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tt (dts timestamp, nts timestamp) timestamp(dts)");
            // insert same values to dts (designated) as nts (non-designated) timestamp
            execute("insert into tt " +
                    "select timestamp_sequence(1577836800000000L, 60*60*1000000L), timestamp_sequence(1577836800000000L, 60*60*1000000L) " +
                    "from long_sequence(48L)");

            String expected = "min\tmax\tcount\n\t\t0\n";
            assertTimestampTtQuery(expected, "select min(nts), max(nts), count() from tt where nts < '2020-01-01'");
            assertTimestampTtQuery(expected, "select min(nts), max(nts), count() from tt where '2020-01-01' > nts");
        });
    }

    @Test
    public void testMoreThanOrEqualsToTimestampFormatYearOnlyNegativeTest1() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // test
            expected = "symbol\tme_seq_num\ttimestamp\n";
            query = "SELECT * FROM ob_mem_snapshot where timestamp >= '2021'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testMoreThanOrEqualsToTimestampFormatYearOnlyNegativeTest2() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // test
            expected = "symbol\tme_seq_num\ttimestamp\n";
            query = "SELECT * FROM ob_mem_snapshot where '2019' >=  timestamp";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testMoreThanOrEqualsToTimestampFormatYearOnlyPositiveTest2() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // test
            expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            query = "SELECT * FROM ob_mem_snapshot where '2021-01-01' >=  timestamp";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testMoreThanTimestampFormatYearOnlyNegativeTest1() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // test
            expected = "symbol\tme_seq_num\ttimestamp\n";
            query = "SELECT * FROM ob_mem_snapshot where timestamp >= '2021'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testMoreThanTimestampFormatYearOnlyNegativeTest2() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // test
            expected = "symbol\tme_seq_num\ttimestamp\n";
            query = "SELECT * FROM ob_mem_snapshot where '2020' > timestamp";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testMoreThanTimestampFormatYearOnlyPositiveTest2() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            //insert
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // test
            expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            query = "SELECT * FROM ob_mem_snapshot where '2021' >  timestamp";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testNonContinuousPartitions() throws Exception {
        setCurrentMicros(0);
        assertMemoryLeak(() -> {
            // Create table
            // One-hour step timestamps from epoch for 32 then skip 48 etc for 10 iterations
            final int count = 32;
            final int skip = 48;
            final int iterations = 10;
            final long hour = Micros.HOUR_MICROS;

            String createStmt = "create table xts (ts Timestamp) timestamp(ts) partition by DAY";
            execute(createStmt);
            long start = 0;
            List<Object[]> datesArr = new ArrayList<>();
            SimpleDateFormat formatter = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss'.000000Z'");
            formatter.setTimeZone(TimeZone.getTimeZone("UTC"));

            for (int i = 0; i < iterations; i++) {
                String insert = "insert into xts " +
                        "select timestamp_sequence(" + start + "L, 3600L * 1000 * 1000) ts from long_sequence(" + count + ")";
                execute(insert);
                for (long ts = 0; ts < count; ts++) {
                    long nextTs = start + ts * hour;
                    datesArr.add(new Object[]{nextTs, formatter.format(nextTs / 1000L)});
                }
                start += (count + skip) * hour;
            }
            final long end = start;

            // Search with 3-hour window every 22 hours
            int min = Integer.MAX_VALUE;
            int max = Integer.MIN_VALUE;
            for (long micros = 0; micros < end; micros += 22 * hour) {
                setCurrentMicros(micros);
                int results = compareNowRange(
                        "select ts FROM xts WHERE ts <= dateadd('h', 2, now()) and ts >= dateadd('h', -1, now())",
                        datesArr,
                        ts -> ts >= (currentMicros - hour) && (ts <= currentMicros + 2 * hour)
                );
                min = Math.min(min, results);
                max = Math.max(max, results);
            }

            Assert.assertEquals(0, min);
            Assert.assertEquals(4, max);
        });
    }

    @Test
    public void testNowIsSameForAllQueryParts() throws Exception {
        setCurrentMicros(0);
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    now1\tnow2\tsymbol\ttimestamp
                    1970-01-01T00:00:00.000000Z\t1970-01-01T00:00:00.000000Z\t1\t2020-12-31T23:59:59.000000Z
                    """;

            String query1 = "select now() as now1, now() as now2, symbol, timestamp FROM ob_mem_snapshot WHERE now() = now()";
            assertQuery(query1)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);

            expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot where timestamp > now()";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testNowPerformsBinarySearchOnTimestamp() throws Exception {
        setCurrentMicros(0);
        assertMemoryLeak(() -> {
            // One-hour step timestamps from epoch for 2000 steps
            final int count = 200;
            String createStmt = "create table xts as (select timestamp_sequence(0, 3600L * 1000 * 1000) ts from long_sequence(" + count + ")) timestamp(ts) partition by DAY";
            SimpleDateFormat formatter = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss'.000000Z'");
            execute(createStmt);

            formatter.setTimeZone(TimeZone.getTimeZone("UTC"));
            Stream<Object[]> dates = LongStream.rangeClosed(0, count - 1)
                    .map(i -> i * 3600L * 1000)
                    .mapToObj(ts -> new Object[]{ts * 1000L, formatter.format(new Date(ts))});

            List<Object[]> datesArr = dates.collect(Collectors.toList());

            final long hour = Micros.HOUR_MICROS;
            final long day = 24 * hour;
            compareNowRange("select * FROM xts WHERE ts >= '1970' and ts <= '2021'", datesArr, _ -> true);

            // Scroll now to the end
            setCurrentMicros(200L * hour);
            compareNowRange("select ts FROM xts WHERE ts >= now() - 3600 * 1000 * 1000L", datesArr, ts -> ts >= currentMicros - hour);
            compareNowRange("select ts FROM xts WHERE ts >= now() + 3600 * 1000 * 1000L", datesArr, ts -> ts >= currentMicros + hour);

            for (long micros = hour; micros < count * hour; micros += day) {
                setCurrentMicros(micros);
                compareNowRange("select ts FROM xts WHERE ts < now()", datesArr, ts -> ts < currentMicros);
            }

            for (long micros = hour; micros < count * hour; micros += 12 * hour) {
                setCurrentMicros(micros);
                compareNowRange("select ts FROM xts WHERE ts >= now()", datesArr, ts -> ts >= currentMicros);
            }

            for (long micros = 0; micros < count * hour + 4 * day; micros += 5 * hour) {
                setCurrentMicros(micros);
                compareNowRange(
                        "select ts FROM xts WHERE ts <= dateadd('d', -1, now()) and ts >= dateadd('d', -2, now())",
                        datesArr,
                        ts -> ts >= (currentMicros - 2 * day) && (ts <= currentMicros - day)
                );
            }

            setCurrentMicros(100L * hour);
            compareNowRange("WITH temp AS (SELECT ts FROM xts WHERE ts > dateadd('y', -1, now())) " +
                    "SELECT ts FROM temp WHERE ts < now()", datesArr, ts -> ts < currentMicros);
        });
    }

    @Test
    public void testTextBindConvertsAsLiteral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE d (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY YEAR");
            execute("""
                    INSERT INTO d VALUES
                        ('2022-01-03T12:00:00.000000Z', 1),
                        ('2024-01-02T00:00:00.123456Z', 2),
                        ('2024-01-02T00:00:00.123457Z', 3),
                        ('2350-01-01T00:00:00.000000Z', 4)
                    """);
            execute("CREATE TABLE p (ts TIMESTAMP, k INT)");
            execute("INSERT INTO p SELECT * FROM d");
            for (String table : new String[]{"d", "p"}) {
                final String from = "SELECT k FROM " + table + " WHERE ";
                for (int textType : new int[]{ColumnType.STRING, ColumnType.VARCHAR}) {
                    assertTextBind(from + "ts > $1", textType, "2300-01-01", "k\n4\n");
                    assertTextBind(from + "ts BETWEEN '1970-01-01' AND $1", textType, "2300-01-01", "k\n1\n2\n3\n");
                    assertTextBind(from + "dateadd('h', 1, ts) > $1", textType, "1600-01-01", "k\n1\n2\n3\n4\n");
                    assertTextBind(from + "timestamp_floor('d', ts) < $1", textType, "2300-01-01", "k\n1\n2\n3\n");
                    assertTextBind(from + "ts = $1", textType, "2024-01-02T00:00:00.123456789Z", "k\n");
                    assertTextBind(from + "ts < $1", textType, "2024-01-02T00:00:00.123456789Z", "k\n1\n2\n");
                    assertTextBind(from + "ts >= $1", textType, "2024-01-02T00:00:00.123456789Z", "k\n3\n4\n");
                    assertTextBind(from + "ts BETWEEN $1 AND '2024-01-02T00:00:00.123456Z'", textType, "2024-01-02T00:00:00.123456789Z", "k\n2\n");
                    assertTextBindFails(from + "ts > $1", 27, textType, "garbage");
                    assertTextBindFails(from + "dateadd('h', 1, ts) > $1", 44, textType, "1641211200000000x");
                    // an epoch number of microseconds: 2022-01-03T12:00
                    assertTextBind(from + "dateadd('h', 1, ts) > $1", textType, "1641211200000000", "k\n1\n2\n3\n4\n");
                    assertTextBind(from + "ts > $1", textType, "1641211200000000", "k\n2\n3\n4\n");
                    assertTextBind(from + "ts <= $1", textType, "2022-01-03 UTC", "k\n");
                }
            }
        });
    }

    @Test
    public void testTimestampConversion() throws Exception {
        assertMemoryLeak(() -> {
            TableModel m = new TableModel(configuration, "tt", PartitionBy.DAY);
            m.timestamp("dts")
                    .col("ts", ColumnType.TIMESTAMP);
            createPopulateTable(m, 31, "2021-03-14", 31);
            String expected = """
                    dts\tts
                    2021-04-02T23:59:59.354820Z\t2021-04-02T23:59:59.354820Z
                    """;

            assertQuery("tt where dts > '2021-04-02T13:45:49.207Z' and dts < '2021-04-03 13:45:49.207'")
                    .timestamp("dts")
                    .returns(expected);

            assertQuery("tt where ts > '2021-04-02T13:45:49.207Z' and ts < '2021-04-03 13:45:49.207'")
                    .timestamp("dts")
                    .returns(expected);
        });
    }

    @Test
    public void testTimestampDifferentThanFixedValue() throws Exception {
        assertQuery("select t from x where t != to_timestamp('1970-01-01:00:00:00', 'yyyy-MM-dd:HH:mm:ss') ")
                .ddl("create table x as (select timestamp_sequence(0, 1000000) t from long_sequence(3)) timestamp(t)")
                .timestamp("t")
                .returns("""
                        t
                        1970-01-01T00:00:01.000000Z
                        1970-01-01T00:00:02.000000Z
                        """);
    }

    @Test
    public void testTimestampDifferentThanNonFixedValue() throws Exception {
        assertQuery("select t from x where t != to_timestamp('201' || rnd_long(0,9,0),'yyyy')")
                .ddl("create table x as (select timestamp_sequence(0, 1000000) t from long_sequence(2)) timestamp(t)")
                .timestamp("t")
                .returns("""
                        t
                        1970-01-01T00:00:00.000000Z
                        1970-01-01T00:00:01.000000Z
                        """);
    }

    @Test
    public void testTimestampInDay1orDay2() throws Exception {
        assertQuery("select min(nts), max(nts) from tt where nts IN '2020-01-01' or nts IN '2020-01-02'")
                .ddl("create table tt (dts timestamp, nts timestamp) timestamp(dts)")
                .mutateWith("insert into tt " +
                        "select timestamp_sequence(1577836800000000L, 60*60*1000000L), timestamp_sequence(1577836800000000L, 60*60*1000000L) " +
                        "from long_sequence(48L)")
                .noRandomAccess()
                .expectSize()
                .returns("min\tmax\n\t\n", """
                        min\tmax
                        2020-01-01T00:00:00.000000Z\t2020-01-02T23:00:00.000000Z
                        """);
    }

    @Test
    public void testTimestampIntervalPartitionDay() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table interval_test(seq_num long, timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("insert into interval_test select x, timestamp_sequence(" +
                    "'2022-11-19T00:00:00', " +
                    Micros.DAY_MICROS + ") FROM long_sequence(5)");
            String expected = """
                    seq_num\ttimestamp
                    1\t2022-11-19T00:00:00.000000Z
                    2\t2022-11-20T00:00:00.000000Z
                    3\t2022-11-21T00:00:00.000000Z
                    4\t2022-11-22T00:00:00.000000Z
                    5\t2022-11-23T00:00:00.000000Z
                    """;
            String query = "select * from interval_test";
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("timestamp")
                    .returns(expected);
            // test mid-case
            expected = """
                    seq_num\ttimestamp
                    3\t2022-11-21T00:00:00.000000Z
                    """;
            query = "SELECT * FROM interval_test where timestamp IN '2022-11-21'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testTimestampIntervalPartitionMonth() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table interval_test(seq_num long, timestamp timestamp) timestamp(timestamp) partition by MONTH");
            execute("insert into interval_test select x, timestamp_sequence(" +
                    "'2022-11-19T00:00:00', " +
                    Micros.DAY_MICROS * 30 + ") FROM long_sequence(5)");
            String expected = """
                    seq_num\ttimestamp
                    1\t2022-11-19T00:00:00.000000Z
                    2\t2022-12-19T00:00:00.000000Z
                    3\t2023-01-18T00:00:00.000000Z
                    4\t2023-02-17T00:00:00.000000Z
                    5\t2023-03-19T00:00:00.000000Z
                    """;
            String query = "select * from interval_test";
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("timestamp")
                    .returns(expected);
            // test mid-case
            expected = """
                    seq_num\ttimestamp
                    3\t2023-01-18T00:00:00.000000Z
                    """;
            query = "SELECT * FROM interval_test where timestamp IN '2023-01'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testTimestampIntervalPartitionWeek() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table interval_test(seq_num long, timestamp timestamp) timestamp(timestamp) partition by WEEK");
            execute("insert into interval_test select x, timestamp_sequence(" +
                    "'2022-11-19T00:00:00', " +
                    Micros.WEEK_MICROS + ") FROM long_sequence(5)");
            String expected = """
                    seq_num\ttimestamp
                    1\t2022-11-19T00:00:00.000000Z
                    2\t2022-11-26T00:00:00.000000Z
                    3\t2022-12-03T00:00:00.000000Z
                    4\t2022-12-10T00:00:00.000000Z
                    5\t2022-12-17T00:00:00.000000Z
                    """;
            String query = "select * from interval_test";
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("timestamp")
                    .returns(expected);
            // test mid-case
            expected = """
                    seq_num\ttimestamp
                    3\t2022-12-03T00:00:00.000000Z
                    """;
            query = "SELECT * FROM interval_test where timestamp IN '2022-12-03'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testTimestampIntervalPartitionYear() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table interval_test(seq_num long, timestamp timestamp) timestamp(timestamp) partition by YEAR");
            execute("insert into interval_test select x, timestamp_sequence(" +
                    "'2022-11-19T00:00:00', " +
                    Micros.DAY_MICROS * 365 + ") FROM long_sequence(5)");
            String expected = """
                    seq_num\ttimestamp
                    1\t2022-11-19T00:00:00.000000Z
                    2\t2023-11-19T00:00:00.000000Z
                    3\t2024-11-18T00:00:00.000000Z
                    4\t2025-11-18T00:00:00.000000Z
                    5\t2026-11-18T00:00:00.000000Z
                    """;
            String query = "select * from interval_test";
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("timestamp")
                    .returns(expected);
            // test mid-case
            expected = """
                    seq_num\ttimestamp
                    3\t2024-11-18T00:00:00.000000Z
                    """;
            query = "SELECT * FROM interval_test where timestamp IN '2024'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testTimestampMin() throws Exception {
        assertQuery("select 'nts', min(nts) from tt where nts > '2020-01-01T00:00:00.000000Z'")
                .ddl("create table tt (dts timestamp, nts timestamp) timestamp(dts)")
                .mutateWith("insert into tt " +
                        "select timestamp_sequence(1577836800000000L, 10L), timestamp_sequence(1577836800000000L, 10L) " +
                        "from long_sequence(2L)")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        nts\tmin
                        nts\t
                        """, """
                        nts\tmin
                        nts\t2020-01-01T00:00:00.000010Z
                        """);
    }

    @Test
    public void testTimestampNanoWithTimezone() throws Exception {
        // with constant
        assertQuery("select '2020-01-01T00:00:00.000000001Z'::timestamp_ns with time zone ts")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        ts
                        2020-01-01T00:00:00.000000001Z
                        """);

        // with function
        assertQuery("select concat('2020-01-01T','01:02:03.123456789Z')::timestamp_ns with time zone ts")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        ts
                        2020-01-01T01:02:03.123456789Z
                        """);

        // with column
        assertMemoryLeak(() -> {
            execute("create table tt (vch varchar, ts timestamp_ns)");
            execute("insert into tt values ('2020-01-01T00:00:00.000000123Z', '2020-01-01T00:00:00.000000123Z'::timestamp_ns with time zone)");

            assertQuery("select vch::timestamp_ns with time zone ts from tt")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ts
                            2020-01-01T00:00:00.000000123Z
                            """);
        });
    }

    @Test
    public void testTimestampOpSymbolColumns() throws Exception {
        assertQuery("select a, k from x where k < cast(a as timestamp)")
                .ddl("create table x as (select cast(concat('1970-01-01T00:00:00.0', (case when x > 3 then x else x - 1 end), '0000Z') as symbol) a, timestamp_sequence(0, 10000) k from long_sequence(5)) timestamp(k)")
                .timestamp("k")
                .returns("""
                        a\tk
                        1970-01-01T00:00:00.040000Z\t1970-01-01T00:00:00.030000Z
                        1970-01-01T00:00:00.050000Z\t1970-01-01T00:00:00.040000Z
                        """);
    }

    @Test
    public void testTimestampParseWithYearMonthDayTHourMinuteSecondAndIncompleteMillisTimeZone() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            // 2 ms characters
            expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            query = "SELECT * FROM ob_mem_snapshot where timestamp IN '2020-12-31T23:59:59.00Z'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
            // 1 ms character
            expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            query = "SELECT * FROM ob_mem_snapshot where timestamp IN '2020-12-31T23:59:59.0Z'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testTimestampParseWithYearMonthDayTHourMinuteSecondTimeZone() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ob_mem_snapshot (symbol int,  me_seq_num long,  timestamp timestamp) timestamp(timestamp) partition by DAY");
            execute("INSERT INTO ob_mem_snapshot  VALUES(1, 1, 1609459199000000)");
            String expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            String query = "select * from ob_mem_snapshot";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
            expected = """
                    symbol\tme_seq_num\ttimestamp
                    1\t1\t2020-12-31T23:59:59.000000Z
                    """;
            query = "SELECT * FROM ob_mem_snapshot where timestamp ='2020-12-31T23:59:59Z'";
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns(expected);
        });
    }

    @Test
    public void testTimestampStringComparison() throws Exception {
        assertQuery("select min(nts), max(nts) from tt where nts = '2020-01-01'")
                .ddl("create table tt (dts timestamp, nts timestamp) timestamp(dts)")
                .mutateWith("insert into tt " +
                        "select timestamp_sequence(1577836800000000L, 60*60*1000000L), timestamp_sequence(1577836800000000L, 60*60*1000000L) " +
                        "from long_sequence(48L)")
                .noRandomAccess()
                .expectSize()
                .returns("min\tmax\n\t\n", """
                        min\tmax
                        2020-01-01T00:00:00.000000Z\t2020-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testTimestampStringComparisonBetween() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tt (dts timestamp, nts timestamp) timestamp(dts)");
            // insert same values to dts (designated) as nts (non-designated) timestamp
            execute("insert into tt " +
                    "select timestamp_sequence(1577836800000000L, 60*60*1000000L), timestamp_sequence(1577836800000000L, 60*60*1000000L) " +
                    "from long_sequence(48L)");

            String expected;
            // between constants
            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-02T00:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts between '2020-01-01' and '2020-01-02' ");
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts between '2020-01-02' and '2020-01-01' ");

            // Between non-constants
            expected = """
                    min\tmax
                    2020-01-01T12:00:00.000000Z\t2020-01-02T00:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts between '2020-01-02' and dateadd('d', -1, '2020-01-01') and nts >= '2020-01-01T12:00'");

            // NOT between constants
            expected = """
                    min\tmax
                    2020-01-02T01:00:00.000000Z\t2020-01-02T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts not between '2020-01-01' and '2020-01-02' ");

            // NOT between non-constants
            expected = """
                    min\tmax
                    2020-01-01T01:00:00.000000Z\t2020-01-02T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts not between dateadd('d', -1, '2020-01-01') and '2020-01-01'");

            // Non constant
            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-02T00:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts between '2020-01-' || '02' and dateadd('d', -1, nts)");

            // Runtime constant TernaryFunction
            expected = """
                    min\tmax
                    2020-01-02T00:00:00.000000Z\t2020-01-02T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts between '2020-01-02' and dateadd(CAST(rnd_str('s', 's') as CHAR), rnd_short(0, 1), now())");

            // NOT between Non constant
            expected = """
                    min\tmax
                    2020-01-02T01:00:00.000000Z\t2020-01-02T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts not between '2020-01-' || '02' and dateadd('d', -1, nts)");

            // NOT between in case
            expected = """
                    sum
                    0
                    """;
            assertTimestampTtQuery(expected, "select sum(case when nts not between now() and '2020-01-01' then 1 else 0 end) from tt");

            // Between runtime constant inside case
            expected = """
                    min\tmax
                    2020-01-02T00:00:00.000000Z\t2020-01-02T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts between '2020-01-02' and case when 1=1 then now() else now() end");

            // Between with NULL and NULL
            expected = "dts\tnts\n";
            assertTimestampTtQuery(expected, "select * from tt where nts between NULL and NULL");

            // Not between with NULL and NULL
            expected = """
                    dts\tnts
                    2020-01-01T00:00:00.000000Z\t2020-01-01T00:00:00.000000Z
                    2020-01-01T01:00:00.000000Z\t2020-01-01T01:00:00.000000Z
                    2020-01-01T02:00:00.000000Z\t2020-01-01T02:00:00.000000Z
                    2020-01-01T03:00:00.000000Z\t2020-01-01T03:00:00.000000Z
                    2020-01-01T04:00:00.000000Z\t2020-01-01T04:00:00.000000Z
                    2020-01-01T05:00:00.000000Z\t2020-01-01T05:00:00.000000Z
                    2020-01-01T06:00:00.000000Z\t2020-01-01T06:00:00.000000Z
                    2020-01-01T07:00:00.000000Z\t2020-01-01T07:00:00.000000Z
                    2020-01-01T08:00:00.000000Z\t2020-01-01T08:00:00.000000Z
                    2020-01-01T09:00:00.000000Z\t2020-01-01T09:00:00.000000Z
                    2020-01-01T10:00:00.000000Z\t2020-01-01T10:00:00.000000Z
                    2020-01-01T11:00:00.000000Z\t2020-01-01T11:00:00.000000Z
                    2020-01-01T12:00:00.000000Z\t2020-01-01T12:00:00.000000Z
                    2020-01-01T13:00:00.000000Z\t2020-01-01T13:00:00.000000Z
                    2020-01-01T14:00:00.000000Z\t2020-01-01T14:00:00.000000Z
                    2020-01-01T15:00:00.000000Z\t2020-01-01T15:00:00.000000Z
                    2020-01-01T16:00:00.000000Z\t2020-01-01T16:00:00.000000Z
                    2020-01-01T17:00:00.000000Z\t2020-01-01T17:00:00.000000Z
                    2020-01-01T18:00:00.000000Z\t2020-01-01T18:00:00.000000Z
                    2020-01-01T19:00:00.000000Z\t2020-01-01T19:00:00.000000Z
                    2020-01-01T20:00:00.000000Z\t2020-01-01T20:00:00.000000Z
                    2020-01-01T21:00:00.000000Z\t2020-01-01T21:00:00.000000Z
                    2020-01-01T22:00:00.000000Z\t2020-01-01T22:00:00.000000Z
                    2020-01-01T23:00:00.000000Z\t2020-01-01T23:00:00.000000Z
                    2020-01-02T00:00:00.000000Z\t2020-01-02T00:00:00.000000Z
                    2020-01-02T01:00:00.000000Z\t2020-01-02T01:00:00.000000Z
                    2020-01-02T02:00:00.000000Z\t2020-01-02T02:00:00.000000Z
                    2020-01-02T03:00:00.000000Z\t2020-01-02T03:00:00.000000Z
                    2020-01-02T04:00:00.000000Z\t2020-01-02T04:00:00.000000Z
                    2020-01-02T05:00:00.000000Z\t2020-01-02T05:00:00.000000Z
                    2020-01-02T06:00:00.000000Z\t2020-01-02T06:00:00.000000Z
                    2020-01-02T07:00:00.000000Z\t2020-01-02T07:00:00.000000Z
                    2020-01-02T08:00:00.000000Z\t2020-01-02T08:00:00.000000Z
                    2020-01-02T09:00:00.000000Z\t2020-01-02T09:00:00.000000Z
                    2020-01-02T10:00:00.000000Z\t2020-01-02T10:00:00.000000Z
                    2020-01-02T11:00:00.000000Z\t2020-01-02T11:00:00.000000Z
                    2020-01-02T12:00:00.000000Z\t2020-01-02T12:00:00.000000Z
                    2020-01-02T13:00:00.000000Z\t2020-01-02T13:00:00.000000Z
                    2020-01-02T14:00:00.000000Z\t2020-01-02T14:00:00.000000Z
                    2020-01-02T15:00:00.000000Z\t2020-01-02T15:00:00.000000Z
                    2020-01-02T16:00:00.000000Z\t2020-01-02T16:00:00.000000Z
                    2020-01-02T17:00:00.000000Z\t2020-01-02T17:00:00.000000Z
                    2020-01-02T18:00:00.000000Z\t2020-01-02T18:00:00.000000Z
                    2020-01-02T19:00:00.000000Z\t2020-01-02T19:00:00.000000Z
                    2020-01-02T20:00:00.000000Z\t2020-01-02T20:00:00.000000Z
                    2020-01-02T21:00:00.000000Z\t2020-01-02T21:00:00.000000Z
                    2020-01-02T22:00:00.000000Z\t2020-01-02T22:00:00.000000Z
                    2020-01-02T23:00:00.000000Z\t2020-01-02T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select * from tt where nts not between NULL and NULL");

            // Between with NULL
            expected = "dts\tnts\n";
            assertTimestampTtQuery(expected, "select * from tt where nts between CAST(NULL as TIMESTAMP) and '2020-01-01'");
            assertTimestampTtQuery(expected, "select * from tt where nts between NULL and '2020-01-01'");
            assertTimestampTtQuery(expected, "select * from tt where nts between '2020-01-01' and NULL");

            // NOT Between with NULL
            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-02T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts not between CAST(NULL as TIMESTAMP) and '2020-01-01'");
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts not between NULL and '2020-01-01'");
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts not between '2020-01-01' and NULL");

            // Between with NULL and now()
            expected = "dts\tnts\n";
            assertTimestampTtQuery(expected, "select * from tt where nts between CAST(NULL as TIMESTAMP) and now()");
            assertTimestampTtQuery(expected, "select * from tt where nts between NULL and now()");

            // Between with now() and NULL
            expected = "dts\tnts\n";
            assertTimestampTtQuery(expected, "select * from tt where nts between now() and CAST(NULL as TIMESTAMP)");
            assertTimestampTtQuery(expected, "select * from tt where nts between now() and NULL");

            // NOT Between with NULL and now()
            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-02T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts not between CAST(NULL as TIMESTAMP) and now()");
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts not between NULL and now()");

            // NOT Between with now() and NULL
            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-02T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts not between now() and CAST(NULL as TIMESTAMP)");
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts not between now() and NULL");

            // Between runtime const evaluating to NULL
            expected = "dts\tnts\n";
            assertTimestampTtQuery(expected, "select * from tt where nts between (now() + CAST(NULL AS LONG)) and now()");

            // NOT Between runtime const evaluating to NULL
            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-02T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts not between (now() + CAST(NULL AS LONG)) and now()");

            // NOT Between runtime const evaluating to invalid string
            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-02T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts not between cast((to_str(now(), 'yyyy-MM-dd') || '-222') as timestamp) and now()");

            // Between columns
            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-02T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts between nts and dts");
        });
    }

    @Test
    public void testTimestampStringComparisonBetweenInvalidValue() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tt (dts timestamp, nts timestamp) timestamp(dts)");
            // insert same values to dts (designated) as nts (non-designated) timestamp
            execute("insert into tt " +
                    "select timestamp_sequence(1577836800000000L, 60*60*1000000L), timestamp_sequence(1577836800000000L, 60*60*1000000L) " +
                    "from long_sequence(48L)");

            assertTimestampTtFailedQuery("select min(nts), max(nts) from tt where nts between 'invalid' and '2020-01-01'", 52, "Invalid date");
            assertTimestampTtFailedQuery("select min(nts), max(nts) from tt where nts between '2020-01-01' and 'invalid'", 69, "Invalid date");
            assertTimestampTtFailedQuery("select min(nts), max(nts) from tt where nts between '2020-01-01' and 'invalid' || 'dd'", 79, "Invalid date");
            assertTimestampTtFailedQuery("select min(nts), max(nts) from tt where invalidCol not between '2020-01-01' and '2020-01-02'", 40, "Invalid column: invalidCol");
            assertTimestampTtFailedQuery("select min(nts), max(nts) from tt where nts in ('2020-01-01', 'invalid')", 62, "Invalid date");
            assertTimestampTtInSubqueryFails();
        });
    }

    @Test
    public void testTimestampStringComparisonInString() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tt (dts timestamp, nts timestamp) timestamp(dts)");
            // insert same values to dts (designated) as nts (non-designated) timestamp
            execute("insert into tt " +
                    "select timestamp_sequence(1577836800000000L, 60*60*1000000L), timestamp_sequence(1577836800000000L, 60*60*1000000L) " +
                    "from long_sequence(48L)");

            String expected;
            // not in period
            expected = """
                    min\tmax
                    2020-01-02T00:00:00.000000Z\t2020-01-02T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts not in '2020-01-01'");

            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-01T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts in '2020-01-01'");

            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-01T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts not in ('2020-01' || '-02')");

            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-01T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts in ('2020-01-' || rnd_str('01', '01'))");

            expected = """
                    min	max
                    2020-01-01T00:00:00.000000Z	2020-01-01T12:00:00.000000Z
                    """;
            assertTimestampTtQuery(
                    expected,
                    "select min(nts), max(nts) from tt where nts in ('2020-01-01T12:00', '2020-01-01')");

            expected = """
                    min	max
                    2020-01-01T12:00:00.000000Z	2020-01-01T12:00:00.000000Z
                    """;
            assertTimestampTtQuery(
                    expected,
                    "select min(nts), max(nts) from tt where nts = '2020-01-01T12:00'");

            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-01T00:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where dts in ('2020-01-01', '2020-01-03') ");

            expected = """
                    min\tmax
                    2020-01-02T00:00:00.000000Z\t2020-01-02T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts in '2020-01' || '-02'");

            expected = """
                    dts\tnts
                    2020-01-02T00:00:00.000000Z\t2020-01-02T00:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select * from tt where nts in (NULL, cast('2020-01-05' as TIMESTAMP), '2020-01-02', NULL)");

            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-02T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts in (now(),'2020-01-01',1234567,1234567L,CAST('2020-01-01' as TIMESTAMP),NULL,nts)");

            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-01T00:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts in (now(),'2020-01-01')");

            expected = "dts\tnts\n";
            assertTimestampTtQuery(expected, "select * from tt where CAST(NULL as TIMESTAMP) in ('2020-01-02', now())");

            expected = "dts\tnts\n";
            assertTimestampTtQuery(expected, "select * from tt where CAST(NULL as TIMESTAMP) in ('2020-01-02', '2020-01-01')");

            expected = "dts\tnts\n";
            assertTimestampTtQuery(expected, "select * from tt where nts in now()");
        });
    }

    @Test
    public void testTimestampStringComparisonInVarchar() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tt (dts timestamp, nts timestamp) timestamp(dts)");
            // insert same values to dts (designated) as nts (non-designated) timestamp
            execute("insert into tt " +
                    "select timestamp_sequence(1577836800000000L, 60*60*1000000L), timestamp_sequence(1577836800000000L, 60*60*1000000L) " +
                    "from long_sequence(48L)");

            String expected;
            // not in period
            expected = """
                    min\tmax
                    2020-01-02T00:00:00.000000Z\t2020-01-02T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts not in '2020-01-01'::varchar");

            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-01T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts in '2020-01-01'::varchar");

            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-01T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts not in cast(('2020-01' || '-02') as varchar)");

            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-01T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts in cast(('2020-01-' || rnd_str('01', '01')) as varchar)");

            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-01T12:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts in ('2020-01-01T12:00'::varchar, '2020-01-01'::varchar)");

            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-01T00:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where dts in ('2020-01-01'::varchar, '2020-01-03'::varchar) ");

            expected = """
                    min\tmax
                    2020-01-02T00:00:00.000000Z\t2020-01-02T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts in cast('2020-01' || '-02' as varchar)");

            expected = """
                    dts\tnts
                    2020-01-02T00:00:00.000000Z\t2020-01-02T00:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select * from tt where nts in (NULL, cast('2020-01-05' as TIMESTAMP), '2020-01-02'::varchar, NULL)");

            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-02T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts in (now(),'2020-01-01'::varchar,1234567,1234567L,CAST('2020-01-01' as TIMESTAMP),NULL::varchar,nts)");

            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-01T00:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts in (now(),'2020-01-01'::varchar)");

            expected = "dts\tnts\n";
            assertTimestampTtQuery(expected, "select * from tt where CAST(NULL as TIMESTAMP) in ('2020-01-02'::varchar, now())");

            expected = "dts\tnts\n";
            assertTimestampTtQuery(expected, "select * from tt where CAST(NULL as TIMESTAMP) in ('2020-01-02'::varchar, '2020-01-01'::varchar)");
        });
    }

    @Test
    public void testTimestampStringComparisonInvalidValue() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tt (dts timestamp, nts timestamp) timestamp(dts)");
            // insert same values to dts (designated) as nts (non-designated) timestamp
            execute("insert into tt " +
                    "select timestamp_sequence(1577836800000000L, 60*60*1000000L), timestamp_sequence(1577836800000000L, 60*60*1000000L) " +
                    "from long_sequence(48L)");

            assertTimestampTtFailedQuery("select min(nts), max(nts) from tt where nts > 'invalid'", 46, "Invalid date");
            assertTimestampTtFailedQuery("select min(nts), max(nts) from tt where '2020-01-01' in (0.34)", 57, "cannot compare STRING with type DOUBLE");
        });
    }

    @Test
    public void testTimestampStringComparisonNonConst() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tt (dts timestamp, nts timestamp) timestamp(dts)");
            // insert same values to dts (designated) as nts (non-designated) timestamp
            execute("insert into tt " +
                    "select timestamp_sequence(1577836800000000L, 60*60*1000000L), timestamp_sequence(1577836800000000L, 60*60*1000000L) " +
                    "from long_sequence(48L)");

            String expected;
            // between constants
            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-02T00:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts = cast( to_str(nts,'yyyy-MM-dd') as timestamp)");
        });
    }

    @Test
    public void testTimestampStringComparisonWithString() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tt (dts timestamp, nts timestamp) timestamp(dts)");
            // insert same values to dts (designated) as nts (non-designated) timestamp
            execute("insert into tt " +
                    "select timestamp_sequence(1577836800000000L, 60*60*1000000L), timestamp_sequence(1577836800000000L, 60*60*1000000L) " +
                    "from long_sequence(48L)");

            String expected;
            // >
            expected = """
                    min\tmax
                    2020-01-01T01:00:00.000000Z\t2020-01-02T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts > '2020-01-01'");
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where '2020-01-01' < nts");

            // >=
            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-02T23:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts >= '2020-01-01'");
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where '2020-01-01' <= nts");

            // <
            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-01T00:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts < '2020-01-01T01:00:00'");
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where '2020-01-01T01:00:00' > nts");

            // <=
            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-01T01:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts <= '2020-01-01T01:00:00'");
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where '2020-01-01T01:00:00' >= nts");

            expected = """
                    min\tmax
                    2020-01-01T00:00:00.000000Z\t2020-01-01T11:00:00.000000Z
                    """;
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where nts < dateadd('d',-1, '2020-01-02T12:00:00')");
            assertTimestampTtQuery(expected, "select min(nts), max(nts) from tt where dateadd('d', -1, '2020-01-02T12:00:00') > nts");

            expected = "dts\tnts\n";
            assertTimestampTtQuery(expected, "select * from tt where nts > (case when 1=1 THEN dts else now() end)");
        });
    }

    @Test
    public void testTimestampStringDateAdd() throws Exception {
        assertQuery("select dateadd('d', 1, '2020-01-01')")
                .ddl(null)
                .expectSize()
                .returns("""
                        dateadd
                        2020-01-02T00:00:00.000000Z
                        """);
    }

    @Test
    public void testTimestampSymbolComparison() throws Exception {
        assertQuery("select min(nts), max(nts) from tt where nts = cast('2020-01-01' as symbol)")
                .ddl("create table tt (dts timestamp, nts timestamp) timestamp(dts)")
                .mutateWith("insert into tt " +
                        "select timestamp_sequence(1577836800000000L, 60*60*1000000L), timestamp_sequence(1577836800000000L, 60*60*1000000L) " +
                        "from long_sequence(48L)")
                .noRandomAccess()
                .expectSize()
                .returns("min\tmax\n\t\n", """
                        min\tmax
                        2020-01-01T00:00:00.000000Z\t2020-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testTimestampSymbolComparisonBetweenInvalidValue() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tt (dts timestamp, nts timestamp) timestamp(dts)");
            // insert same values to dts (designated) as nts (non-designated) timestamp
            execute("insert into tt " +
                    "select timestamp_sequence(1577836800000000L, 60*60*1000000L), timestamp_sequence(1577836800000000L, 60*60*1000000L) " +
                    "from long_sequence(48L)");

            assertTimestampTtFailedQuery("select min(nts), max(nts) from tt where nts between cast('invalid' as symbol) and cast('2020-01-01' as symbol)", 52, "Invalid date");
            assertTimestampTtFailedQuery("select min(nts), max(nts) from tt where nts between cast('2020-01-01' as symbol) and cast('invalid' as symbol)", 85, "Invalid date");
            assertTimestampTtFailedQuery("select min(nts), max(nts) from tt where nts between cast('2020-01-01' as symbol) and cast('invalid' as symbol) || cast('dd' as symbol)", 111, "Invalid date");
            assertTimestampTtFailedQuery("select min(nts), max(nts) from tt where invalidCol not between cast('2020-01-01' as symbol) and cast('2020-01-02' as symbol)", 40, "Invalid column: invalidCol");
            assertTimestampTtFailedQuery("select min(nts), max(nts) from tt where nts in (cast('2020-01-01' as symbol), cast('invalid' as symbol))", 78, "Invalid date");
            assertTimestampTtInSubqueryFails();
        });
    }

    @Test
    public void testTimestampSymbolComparisonInvalidValue() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tt (dts timestamp, nts timestamp) timestamp(dts)");
            // insert same values to dts (designated) as nts (non-designated) timestamp
            execute("insert into tt " +
                    "select timestamp_sequence(1577836800000000L, 60*60*1000000L), timestamp_sequence(1577836800000000L, 60*60*1000000L) " +
                    "from long_sequence(48L)");

            assertTimestampTtFailedQuery("select min(nts), max(nts) from tt where nts > cast('invalid' as symbol)", 46, "Invalid date");
            assertTimestampTtFailedQuery("select min(nts), max(nts) from tt where cast('2020-01-01' as symbol) in (3.14)", 73, "STRING constant expected");
        });
    }

    @Test
    public void testTimestampSymbolConversion() throws Exception {
        assertMemoryLeak(() -> {
            TableModel m = new TableModel(configuration, "tt", PartitionBy.DAY)
                    .timestamp("dts")
                    .col("ts", ColumnType.TIMESTAMP);

            createPopulateTable(m, 31, "2021-03-14", 31);
            String expected = """
                    dts\tts
                    2021-04-02T23:59:59.354820Z\t2021-04-02T23:59:59.354820Z
                    """;

            assertQuery("tt where dts > cast('2021-04-02T13:45:49.207Z' as symbol) and dts < cast('2021-04-03 13:45:49.207' as symbol)")
                    .noLeakCheck()
                    .timestamp("dts")
                    .returns(expected);

            assertQuery("tt where ts > cast('2021-04-02T13:45:49.207Z' as symbol) and ts < cast('2021-04-03 13:45:49.207' as symbol)")
                    .noLeakCheck()
                    .timestamp("dts")
                    .returns(expected);
        });
    }

    @Test
    public void testTimestampSymbolDateAdd() throws Exception {
        assertQuery("select dateadd('d', 1, cast('2020-01-01' as symbol))")
                .ddl(null)
                .expectSize()
                .returns("""
                        dateadd
                        2020-01-02T00:00:00.000000Z
                        """);
    }

    @Test
    public void testTimestampWithTimezone() throws Exception {
        // with constant
        assertQuery("select '2020-01-01T00:00:00.000000Z'::timestamp with time zone ts")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        ts
                        2020-01-01T00:00:00.000000Z
                        """);

        // with function
        assertQuery("select concat('2020-01-01T','01:02:03.123456Z')::timestamp with time zone ts")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        ts
                        2020-01-01T01:02:03.123456Z
                        """);

        // with column
        assertMemoryLeak(() -> {
            execute("create table tt (vch varchar, ts timestamp)");
            execute("insert into tt values ('2020-01-01T00:00:00.000000Z', '2020-01-01T00:00:00.000000Z'::timestamp with time zone)");

            assertQuery("select vch::timestamp with time zone ts from tt")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ts
                            2020-01-01T00:00:00.000000Z
                            """);
        });
    }

    private static void bindText(int textType, String text) throws SqlException {
        bindVariableService.clear();
        if (textType == ColumnType.STRING) {
            bindVariableService.setStr(0, text);
        } else {
            bindVariableService.setVarchar(0, new Utf8String(text));
        }
    }

    private void assertQueryWithConditions(String query, String expected, String columnName) throws Exception {
        assertQuery(query).noLeakCheck().returnsOnce(expected);

        String joining = query.indexOf("where") > 0 ? " and " : " where ";

        // Non-impacting additions to WHERE
        assertQuery(query + joining + columnName + " not between now() and CAST(NULL as TIMESTAMP)").noLeakCheck().returnsOnce(expected);
        assertQuery(query + joining + columnName + " between '2200-01-01' and dateadd('y', -10000, now())").noLeakCheck().returnsOnce(expected);
        assertQuery(query + joining + columnName + " > dateadd('y', -1000, now())").noLeakCheck().returnsOnce(expected);
        assertQuery(query + joining + columnName + " <= dateadd('y', 1000, now())").noLeakCheck().returnsOnce(expected);
        assertQuery(query + joining + columnName + " not in '1970-01-01'").noLeakCheck().returnsOnce(expected);
    }

    private void assertTextBind(String sql, int textType, String text, String expected) throws Exception {
        bindText(textType, text);
        assertQuery(sql).noLeakCheck().returns(expected);
    }

    private void assertTextBindFails(String sql, int position, int textType, String text) throws Exception {
        bindText(textType, text);
        assertQuery(sql).noLeakCheck().fails(position, "inconvertible value: `" + text + "` [" + ColumnType.nameOf(textType) + " -> TIMESTAMP]");
    }

    private void assertTimestampTtFailedQuery(String sql, int errorPos, String expectedError) throws Exception {
        assertTimestampTtFailedQuery0(sql, errorPos, expectedError);
        String dtsQuery = sql.replace("nts", "dts");
        assertTimestampTtFailedQuery0(dtsQuery, errorPos, expectedError);
    }

    private void assertTimestampTtFailedQuery0(String sql, int errorPos, String contains) throws Exception {
        assertQuery(sql)
                .noLeakCheck()
                .fails(errorPos, contains);
    }

    private void assertTimestampTtInSubqueryFails() throws Exception {
        if (!isBatchEngine()) {
            for (String column : new String[]{"nts", "dts"}) {
                // the batch engine runs it as a semi join
                assertQuery("select min(" + column + "), max(" + column + ") from tt where " + column + " in (select " + column + " from tt)")
                        .noLeakCheck()
                        .fails(48, "cannot compare TIMESTAMP with type CURSOR");
            }
        }
    }

    private void assertTimestampTtQuery(String expected, String query) throws Exception {
        assertQueryWithConditions(query, expected, "nts");
        String dtsQuery = query.replace("nts", "dts");
        assertQueryWithConditions(dtsQuery, expected, "dts");
    }

    private int compareNowRange(String query, List<Object[]> dates, LongPredicate filter) throws Exception {
        StringSink text = getPlanSink(query).getSink();
        // BATCH renders interval-pruned scans as "Interval Scan" rather than LEGACY "Interval forward scan on: xts".
        if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
            Assert.assertTrue(text.toString(), Chars.contains(text, "Interval Scan") && Chars.contains(text, "xts"));
        } else {
            Assert.assertTrue(text.toString(), Chars.contains(text, "Interval forward scan on: xts"));
        }

        long expectedCount = dates.stream().filter(arr -> filter.test((long) arr[0])).count();
        String expected = "ts\n"
                + dates.stream().filter(arr -> filter.test((long) arr[0]))
                .map(arr -> arr[1] + "\n")
                .collect(Collectors.joining());
        assertQuery(query)
                .noLeakCheck()
                .timestamp("ts")
                .returns(expected);
        return (int) expectedCount;
    }
}
