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

package io.questdb.test.griffin.engine.functions.date;

import io.questdb.std.datetime.nanotime.StationaryNanosClock;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.StationaryMicrosClock;
import org.junit.BeforeClass;
import org.junit.Test;

public class TimestampSequenceFunctionFactoryTest extends AbstractCairoTest {

    @BeforeClass
    public static void setUpStatic() throws Exception {
        testMicrosClock = StationaryMicrosClock.INSTANCE;
        testNanoClock = StationaryNanosClock.INSTANCE;
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testInitCall() throws Exception {
        final String expected = """
                ts
                2021-04-25T00:00:00.000000Z
                2021-04-25T00:00:00.300000Z
                2021-04-25T00:00:00.600000Z
                2021-04-25T00:00:01.100000Z
                2021-04-25T00:00:01.800000Z
                2021-04-25T00:00:02.000000Z
                2021-04-25T00:00:02.600000Z
                2021-04-25T00:00:02.900000Z
                2021-04-25T00:00:03.300000Z
                2021-04-25T00:00:03.800000Z
                """;

        assertQuery("""
                        SELECT timestamp_sequence(
                                 to_timestamp('2021-04-25T00:00:00', 'yyyy-MM-ddTHH:mm:ss'),
                                 rnd_long(1,10,0) * 100000L
                ) ts from long_sequence(10, 900, 800)""")
                .noLeakCheck()
                .returnsOnce(expected);
    }

    @Test
    public void testInitCallNano() throws Exception {
        final String expected = """
                ts
                2021-04-25T00:00:00.000000000Z
                2021-04-25T00:00:00.300000000Z
                2021-04-25T00:00:00.600000000Z
                2021-04-25T00:00:01.100000000Z
                2021-04-25T00:00:01.800000000Z
                2021-04-25T00:00:02.000000000Z
                2021-04-25T00:00:02.600000000Z
                2021-04-25T00:00:02.900000000Z
                2021-04-25T00:00:03.300000000Z
                2021-04-25T00:00:03.800000000Z
                """;

        assertQuery("""
                        SELECT timestamp_sequence_ns(
                                 to_timestamp_ns('2021-04-25T00:00:00', 'yyyy-MM-ddTHH:mm:ss'),
                                 rnd_long(1,10,0) * 100000000L
                ) ts from long_sequence(10, 900, 800)""")
                .noLeakCheck()
                .returnsOnce(expected);
    }

    @Test
    public void testNanoTimestampSequenceWithZeroStartValue() throws Exception {
        final String expected = """
                ac\tts
                1\t1970-01-01T00:00:00.000000000Z
                2\t1970-01-01T00:00:00.000001000Z
                3\t1970-01-01T00:00:00.000002000Z
                4\t1970-01-01T00:00:00.000003000Z
                5\t1970-01-01T00:00:00.000004000Z
                6\t1970-01-01T00:00:00.000005000Z
                7\t1970-01-01T00:00:00.000006000Z
                8\t1970-01-01T00:00:00.000007000Z
                9\t1970-01-01T00:00:00.000008000Z
                10\t1970-01-01T00:00:00.000009000Z
                """;

        assertQuery("select x ac, timestamp_sequence_ns(0, 1000) ts from long_sequence(10)")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testNestedInMultiArgFunctionJoinSides() throws Exception {
        // A projection nesting timestamp_sequence() in a function of several arguments cannot be evaluated out of
        // sequence either, so the joins treat it as they treat the bare sequence: SPLICE JOIN rejects it, and ASOF
        // JOIN reads its rows in sequence and matches each row of m with the row of the same timestamp. The server
        // memoizes the projection, so each row reads the sequence once.
        allowFunctionMemoization();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x, timestamp_sequence(0, 10) ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY");
            final String bare = "(SELECT * FROM (SELECT x, timestamp_sequence(0, 10) ts FROM long_sequence(5)) TIMESTAMP(ts))";
            final String nested = "(SELECT * FROM (SELECT x, coalesce(timestamp_sequence(0, 10), 0::TIMESTAMP, 0::TIMESTAMP) ts FROM long_sequence(5)) TIMESTAMP(ts))";
            assertExceptionNoLeakCheck("SELECT * FROM m SPLICE JOIN " + bare + " b", 16, "right side of splice join doesn't support random access");
            assertExceptionNoLeakCheck("SELECT * FROM m SPLICE JOIN " + nested + " b", 16, "right side of splice join doesn't support random access");
            assertQuery("SELECT * FROM m ASOF JOIN " + nested + " b")
                    .noLeakCheck()
                    .timestamp("ts")
                    .inferRandomAccess()
                    .expectSize()
                    .returns("""
                            x\tts\tx1\tts1
                            1\t1970-01-01T00:00:00.000000Z\t1\t1970-01-01T00:00:00.000000Z
                            2\t1970-01-01T00:00:00.000010Z\t2\t1970-01-01T00:00:00.000010Z
                            3\t1970-01-01T00:00:00.000020Z\t3\t1970-01-01T00:00:00.000020Z
                            4\t1970-01-01T00:00:00.000030Z\t4\t1970-01-01T00:00:00.000030Z
                            5\t1970-01-01T00:00:00.000040Z\t5\t1970-01-01T00:00:00.000040Z
                            """);
            assertSqlCursors("SELECT * FROM m ASOF JOIN " + bare + " b", "SELECT * FROM m ASOF JOIN " + nested + " b");
        });
    }

    @Test
    public void testNestedInMultiArgFunctionKeepsSequence() throws Exception {
        // timestamp_sequence(0, 10) returns (x - 1) * 10 us on its x-th call. Nested in coalesce(), CASE, concat() or
        // an IN list, functions of several arguments, it still cannot be evaluated out of sequence, so the projection
        // reports no random access and ORDER BY x DESC copies the values in the order the projection computed them.
        // The server memoizes the projection, so each row reads the sequence once.
        allowFunctionMemoization();
        assertMemoryLeak(() -> {
            final String timestamps = """
                    x\tt
                    5\t1970-01-01T00:00:00.000040Z
                    4\t1970-01-01T00:00:00.000030Z
                    3\t1970-01-01T00:00:00.000020Z
                    2\t1970-01-01T00:00:00.000010Z
                    1\t1970-01-01T00:00:00.000000Z
                    """;
            final String[][] projections = {
                    {"coalesce(timestamp_sequence(0, 10), 0::TIMESTAMP, 0::TIMESTAMP)", timestamps},
                    {"CASE WHEN x > 0 THEN timestamp_sequence(0, 10) END", timestamps},
                    {"concat(timestamp_sequence(0, 10)::STRING, '', '')", timestamps},
                    // 20 us is the value of the third call only
                    {"20::TIMESTAMP IN (timestamp_sequence(0, 10), 0::TIMESTAMP)", "x\tt\n5\tfalse\n4\tfalse\n3\ttrue\n2\tfalse\n1\tfalse\n"},
            };
            for (String[] projection : projections) {
                final String inner = "SELECT x, " + projection[0] + " t FROM long_sequence(5)";
                final String descending = projection[1];
                final StringSink ascending = new StringSink();
                final String[] lines = descending.split("\n");
                ascending.put(lines[0]).put('\n');
                for (int i = lines.length - 1; i > 0; i--) {
                    ascending.put(lines[i]).put('\n');
                }
                assertQuery(inner)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(ascending);
                assertQuery("SELECT * FROM (" + inner + ") ORDER BY x DESC")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns(descending);
            }
            // a function of several arguments over arguments that can be evaluated out of sequence still can
            assertQuery("SELECT x, coalesce(x, 1, 2) c FROM long_sequence(3)")
                    .noLeakCheck()
                    .expectSize()
                    .returns("x\tc\n1\t1\n2\t2\n3\t3\n");
        });
    }

    @Test
    public void testStableProjection() throws Exception {
        // test that output of timestamp_sequence() does not change
        // within the same row.
        // in other words: timestamps on the same row must differ exactly by 1 hour due to the dateadd()

        allowFunctionMemoization();

        String expected = """
                ts\tdateadd
                2021-04-25T00:00:00.000000Z\t2021-04-25T01:00:00.000000Z
                2021-04-25T00:05:00.000000Z\t2021-04-25T01:05:00.000000Z
                2021-04-25T00:10:00.000000Z\t2021-04-25T01:10:00.000000Z
                2021-04-25T00:15:00.000000Z\t2021-04-25T01:15:00.000000Z
                2021-04-25T00:20:00.000000Z\t2021-04-25T01:20:00.000000Z
                2021-04-25T00:25:00.000000Z\t2021-04-25T01:25:00.000000Z
                2021-04-25T00:30:00.000000Z\t2021-04-25T01:30:00.000000Z
                2021-04-25T00:35:00.000000Z\t2021-04-25T01:35:00.000000Z
                2021-04-25T00:40:00.000000Z\t2021-04-25T01:40:00.000000Z
                2021-04-25T00:45:00.000000Z\t2021-04-25T01:45:00.000000Z
                """;

        assertQuery("""
                SELECT timestamp_sequence(
                         to_timestamp('2021-04-25T00:00:00', 'yyyy-MM-ddTHH:mm:ss'),
                         300_000_000L
                ) ts, dateadd('h', 1, ts) from long_sequence(10)""")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns(expected);

        expected = """
                ts\tdateadd
                2021-04-25T00:00:00.000000000Z\t2021-04-25T01:00:00.000000000Z
                2021-04-25T00:05:00.000000000Z\t2021-04-25T01:05:00.000000000Z
                2021-04-25T00:10:00.000000000Z\t2021-04-25T01:10:00.000000000Z
                2021-04-25T00:15:00.000000000Z\t2021-04-25T01:15:00.000000000Z
                2021-04-25T00:20:00.000000000Z\t2021-04-25T01:20:00.000000000Z
                2021-04-25T00:25:00.000000000Z\t2021-04-25T01:25:00.000000000Z
                2021-04-25T00:30:00.000000000Z\t2021-04-25T01:30:00.000000000Z
                2021-04-25T00:35:00.000000000Z\t2021-04-25T01:35:00.000000000Z
                2021-04-25T00:40:00.000000000Z\t2021-04-25T01:40:00.000000000Z
                2021-04-25T00:45:00.000000000Z\t2021-04-25T01:45:00.000000000Z
                """;

        assertQuery("""
                SELECT timestamp_sequence_ns(
                         to_timestamp_ns('2021-04-25T00:00:00', 'yyyy-MM-ddTHH:mm:ss'),
                         300_000_000_000L
                ) ts, dateadd('h', 1, ts) from long_sequence(10)""")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testTimestampSequenceWithSystimestampCall() throws Exception {
        String expected = """
                ac\tts
                1\t1970-01-01T00:00:00.000000Z
                2\t1970-01-01T00:00:00.001000Z
                3\t1970-01-01T00:00:00.002000Z
                4\t1970-01-01T00:00:00.003000Z
                5\t1970-01-01T00:00:00.004000Z
                6\t1970-01-01T00:00:00.005000Z
                7\t1970-01-01T00:00:00.006000Z
                8\t1970-01-01T00:00:00.007000Z
                9\t1970-01-01T00:00:00.008000Z
                10\t1970-01-01T00:00:00.009000Z
                """;

        assertQuery("select x ac, timestamp_sequence(systimestamp(), 1000) ts from long_sequence(10)")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns(expected);

        expected = """
                ac\tts
                1\t1970-01-01T00:00:00.000000000Z
                2\t1970-01-01T00:00:00.000001000Z
                3\t1970-01-01T00:00:00.000002000Z
                4\t1970-01-01T00:00:00.000003000Z
                5\t1970-01-01T00:00:00.000004000Z
                6\t1970-01-01T00:00:00.000005000Z
                7\t1970-01-01T00:00:00.000006000Z
                8\t1970-01-01T00:00:00.000007000Z
                9\t1970-01-01T00:00:00.000008000Z
                10\t1970-01-01T00:00:00.000009000Z
                """;

        assertQuery("select x ac, timestamp_sequence_ns(systimestamp_ns(), 1000) ts from long_sequence(10)")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testTimestampSequenceWithZeroStartValue() throws Exception {
        final String expected = """
                ac\tts
                1\t1970-01-01T00:00:00.000000Z
                2\t1970-01-01T00:00:00.001000Z
                3\t1970-01-01T00:00:00.002000Z
                4\t1970-01-01T00:00:00.003000Z
                5\t1970-01-01T00:00:00.004000Z
                6\t1970-01-01T00:00:00.005000Z
                7\t1970-01-01T00:00:00.006000Z
                8\t1970-01-01T00:00:00.007000Z
                9\t1970-01-01T00:00:00.008000Z
                10\t1970-01-01T00:00:00.009000Z
                """;

        assertQuery("select x ac, timestamp_sequence(0, 1000) ts from long_sequence(10)")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns(expected);
    }
}