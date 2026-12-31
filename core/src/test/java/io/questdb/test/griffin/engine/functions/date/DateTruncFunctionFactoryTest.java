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

import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

public class DateTruncFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testIdentityUnitKeepsNonTimestampArgument() throws Exception {
        assertTimestamp("SELECT DATE_TRUNC('microsecond', null) as truncated", "null");
        assertTimestamp("SELECT DATE_TRUNC('microsecond', 7) as truncated", "7");
        assertTimestamp("SELECT DATE_TRUNC('microsecond', '2020-01-01'::date) as truncated", "2020-01-01T00:00:00.000Z");
        assertTimestamp("SELECT DATE_TRUNC('nanosecond', 7) as truncated", "1970-01-01T00:00:00.000007Z");
    }

    @Test
    public void testIdentityUnitOnNonTimestampColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (sym SYMBOL, s STRING, vc VARCHAR, dt DATE, i INT, l LONG)");
            execute("""
                    INSERT INTO t VALUES
                        (null, null, null, null, null, null),
                        ('abc', 'abc', 'abc', '2020-01-01'::date, 7, 9L),
                        ('xyz', 'xyz', 'xyz', '2021-01-01'::date, -1, 0L)
                    """);
            assertQuery("""
                    SELECT
                        DATE_TRUNC('nanosecond', sym) AS sym_t,
                        DATE_TRUNC('nanosecond', s) AS s_t,
                        DATE_TRUNC('nanosecond', vc) AS vc_t,
                        DATE_TRUNC('microsecond', dt) AS dt_t,
                        DATE_TRUNC('microsecond', i) AS i_t,
                        DATE_TRUNC('microsecond', l) AS l_t
                    FROM t
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym_t\ts_t\tvc_t\tdt_t\ti_t\tl_t
                            \t\t\t\tnull\tnull
                            abc\tabc\tabc\t2020-01-01T00:00:00.000Z\t7\t9
                            xyz\txyz\txyz\t2021-01-01T00:00:00.000Z\t-1\t0
                            """);
        });
    }

    @Test
    public void testInvalidKind() throws Exception {
        assertQuery("select DATE_TRUNC('invalid', TIMESTAMP '2000-12-17T02:09:30.111111Z') as truncated")
                .fails(18, "invalid unit 'invalid'");

        assertQuery("select DATE_TRUNC('invalid', TIMESTAMP_NS '2000-12-17T02:09:30.111111Z') as truncated")
                .fails(18, "invalid unit 'invalid'");
    }

    @Test
    public void testNullKind() throws Exception {
        assertQuery("select DATE_TRUNC(null,    TIMESTAMP '2000-12-17T02:09:30.111111Z') as truncated")
                .fails(18, "invalid unit 'null'");
    }

    @Test
    public void testNullUpstream() throws Exception {
        assertTimestamp("SELECT DATE_TRUNC('month', null) as truncated", "");
    }

    @Test
    public void testSimple() throws Exception {
        // this could be moved to a single query as it's in the TimestampCeilFloorFunctionFactoryTest
        // the test would likely run faster. the price would be decreased clarity in the case of a failure
        assertTimestamp("SELECT DATE_TRUNC('nanoseconds',  TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2017-03-17T02:09:30.111111Z");
        assertTimestamp("SELECT DATE_TRUNC('nanoseconds',  TIMESTAMP '2017-03-17T02:09:30.000000Z') as truncated", "2017-03-17T02:09:30.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('microseconds',  TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2017-03-17T02:09:30.111111Z");
        assertTimestamp("SELECT DATE_TRUNC('microseconds',  TIMESTAMP '2017-03-17T02:09:30.000000Z') as truncated", "2017-03-17T02:09:30.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('milliseconds',  TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2017-03-17T02:09:30.111000Z");
        assertTimestamp("SELECT DATE_TRUNC('second',        TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2017-03-17T02:09:30.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('minute',        TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2017-03-17T02:09:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('hour',          TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2017-03-17T02:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('day',           TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2017-03-17T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('week',          TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2017-03-13T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('week',          TIMESTAMP '2017-03-13T02:09:30.111111Z') as truncated", "2017-03-13T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('week',          TIMESTAMP '2020-01-01T02:09:30.111111Z') as truncated", "2019-12-30T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('month',         TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2017-03-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('quarter',       TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2017-01-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('quarter',       TIMESTAMP '2017-04-17T02:09:30.111111Z') as truncated", "2017-04-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('quarter',       TIMESTAMP '2017-07-17T02:09:30.111111Z') as truncated", "2017-07-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('quarter',       TIMESTAMP '2017-10-17T02:09:30.111111Z') as truncated", "2017-10-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('quarter',       TIMESTAMP '2017-12-31T02:09:30.111111Z') as truncated", "2017-10-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('year',          TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2017-01-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('decade',        TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2010-01-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('decade',        TIMESTAMP '2000-03-17T02:09:30.111111Z') as truncated", "2000-01-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('century',       TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2001-01-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('century',       TIMESTAMP '2000-03-17T02:09:30.111111Z') as truncated", "1901-01-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('millennium',    TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2001-01-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('millennium',    TIMESTAMP '2000-12-17T02:09:30.111111Z') as truncated", "1001-01-01T00:00:00.000000Z");

        //plural unit
        assertTimestamp("SELECT DATE_TRUNC('nanosecond',  TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2017-03-17T02:09:30.111111Z");
        assertTimestamp("SELECT DATE_TRUNC('nanosecond',  TIMESTAMP '2017-03-17T02:09:30.000000Z') as truncated", "2017-03-17T02:09:30.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('microsecond',  TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2017-03-17T02:09:30.111111Z");
        assertTimestamp("SELECT DATE_TRUNC('microsecond',  TIMESTAMP '2017-03-17T02:09:30.000000Z') as truncated", "2017-03-17T02:09:30.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('millisecond',  TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2017-03-17T02:09:30.111000Z");
        assertTimestamp("SELECT DATE_TRUNC('seconds',        TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2017-03-17T02:09:30.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('minutes',        TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2017-03-17T02:09:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('hours',          TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2017-03-17T02:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('days',           TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2017-03-17T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('weeks',          TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2017-03-13T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('weeks',          TIMESTAMP '2017-03-13T02:09:30.111111Z') as truncated", "2017-03-13T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('weeks',          TIMESTAMP '2020-01-01T02:09:30.111111Z') as truncated", "2019-12-30T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('months',         TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2017-03-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('quarters',       TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2017-01-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('quarters',       TIMESTAMP '2017-04-17T02:09:30.111111Z') as truncated", "2017-04-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('quarters',       TIMESTAMP '2017-07-17T02:09:30.111111Z') as truncated", "2017-07-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('quarters',       TIMESTAMP '2017-10-17T02:09:30.111111Z') as truncated", "2017-10-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('quarters',       TIMESTAMP '2017-12-31T02:09:30.111111Z') as truncated", "2017-10-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('years',          TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2017-01-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('decades',        TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2010-01-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('decades',        TIMESTAMP '2000-03-17T02:09:30.111111Z') as truncated", "2000-01-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('centuries',       TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2001-01-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('centuries',       TIMESTAMP '2000-03-17T02:09:30.111111Z') as truncated", "1901-01-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('millenniums',    TIMESTAMP '2017-03-17T02:09:30.111111Z') as truncated", "2001-01-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('millenniums',    TIMESTAMP '2000-12-17T02:09:30.111111Z') as truncated", "1001-01-01T00:00:00.000000Z");
    }

    @Test
    public void testSimpleOnNanos() throws Exception {
        assertTimestamp("SELECT DATE_TRUNC('nanoseconds',  TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2017-03-17T02:09:30.111111111Z");
        assertTimestamp("SELECT DATE_TRUNC('nanoseconds',  TIMESTAMP_NS '2017-03-17T02:09:30.000000000Z') as truncated", "2017-03-17T02:09:30.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('microseconds',  TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2017-03-17T02:09:30.111111000Z");
        assertTimestamp("SELECT DATE_TRUNC('microseconds',  TIMESTAMP_NS '2017-03-17T02:09:30.000000000Z') as truncated", "2017-03-17T02:09:30.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('milliseconds',  TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2017-03-17T02:09:30.111000000Z");
        assertTimestamp("SELECT DATE_TRUNC('second',        TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2017-03-17T02:09:30.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('minute',        TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2017-03-17T02:09:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('hour',          TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2017-03-17T02:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('day',           TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2017-03-17T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('week',          TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2017-03-13T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('week',          TIMESTAMP_NS '2017-03-13T02:09:30.111111111Z') as truncated", "2017-03-13T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('week',          TIMESTAMP_NS '2020-01-01T02:09:30.111111111Z') as truncated", "2019-12-30T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('month',         TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2017-03-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('quarter',       TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2017-01-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('quarter',       TIMESTAMP_NS '2017-04-17T02:09:30.111111111Z') as truncated", "2017-04-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('quarter',       TIMESTAMP_NS '2017-07-17T02:09:30.111111111Z') as truncated", "2017-07-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('quarter',       TIMESTAMP_NS '2017-10-17T02:09:30.111111111Z') as truncated", "2017-10-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('quarter',       TIMESTAMP_NS '2017-12-31T02:09:30.111111111Z') as truncated", "2017-10-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('year',          TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2017-01-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('decade',        TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2010-01-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('decade',        TIMESTAMP_NS '2000-03-17T02:09:30.111111111Z') as truncated", "2000-01-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('century',       TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2001-01-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('century',       TIMESTAMP_NS '2000-03-17T02:09:30.111111111Z') as truncated", "1901-01-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('millennium',    TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2001-01-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('millennium',    TIMESTAMP_NS '2001-12-17T02:09:30.111111111Z') as truncated", "2001-01-01T00:00:00.000000000Z");

        //plural unit
        assertTimestamp("SELECT DATE_TRUNC('nanosecond',  TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2017-03-17T02:09:30.111111111Z");
        assertTimestamp("SELECT DATE_TRUNC('nanosecond',  TIMESTAMP_NS '2017-03-17T02:09:30.000000000Z') as truncated", "2017-03-17T02:09:30.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('microsecond',  TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2017-03-17T02:09:30.111111000Z");
        assertTimestamp("SELECT DATE_TRUNC('microsecond',  TIMESTAMP_NS '2017-03-17T02:09:30.000000000Z') as truncated", "2017-03-17T02:09:30.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('millisecond',  TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2017-03-17T02:09:30.111000000Z");
        assertTimestamp("SELECT DATE_TRUNC('seconds',        TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2017-03-17T02:09:30.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('minutes',        TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2017-03-17T02:09:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('hours',          TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2017-03-17T02:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('days',           TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2017-03-17T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('weeks',          TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2017-03-13T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('weeks',          TIMESTAMP_NS '2017-03-13T02:09:30.111111111Z') as truncated", "2017-03-13T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('weeks',          TIMESTAMP_NS '2020-01-01T02:09:30.111111111Z') as truncated", "2019-12-30T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('months',         TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2017-03-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('quarters',       TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2017-01-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('quarters',       TIMESTAMP_NS '2017-04-17T02:09:30.111111111Z') as truncated", "2017-04-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('quarters',       TIMESTAMP_NS '2017-07-17T02:09:30.111111111Z') as truncated", "2017-07-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('quarters',       TIMESTAMP_NS '2017-10-17T02:09:30.111111111Z') as truncated", "2017-10-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('quarters',       TIMESTAMP_NS '2017-12-31T02:09:30.111111111Z') as truncated", "2017-10-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('years',          TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2017-01-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('decades',        TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2010-01-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('decades',        TIMESTAMP_NS '2000-03-17T02:09:30.111111111Z') as truncated", "2000-01-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('centuries',       TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2001-01-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('centuries',       TIMESTAMP_NS '2000-03-17T02:09:30.111111111Z') as truncated", "1901-01-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('millenniums',    TIMESTAMP_NS '2017-03-17T02:09:30.111111111Z') as truncated", "2001-01-01T00:00:00.000000000Z");
        assertTimestamp("SELECT DATE_TRUNC('millenniums',    TIMESTAMP_NS '2001-12-17T02:09:30.111111111Z') as truncated", "2001-01-01T00:00:00.000000000Z");
    }

    @Test
    public void testWithFunctionUpstream() throws Exception {
        assertTimestamp("SELECT DATE_TRUNC('millennium', concat('2001','-01-01T00:00:00.000000Z')) as truncated", "2001-01-01T00:00:00.000000Z");
        assertTimestamp("SELECT DATE_TRUNC('millennium', concat('2001','-01-01T00:00:00.000000000Z')) as truncated", "2001-01-01T00:00:00.000000000Z");
    }

    private void assertTimestamp(String sql, String expected) throws Exception {
        assertMemoryLeak(() -> assertQuery(sql)
                .noLeakCheck()
                .expectSize()
                .returns("truncated\n" +
                        expected + "\n"));
    }

}
