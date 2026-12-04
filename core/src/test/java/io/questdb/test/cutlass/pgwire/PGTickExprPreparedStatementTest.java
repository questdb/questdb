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

package io.questdb.test.cutlass.pgwire;

import io.questdb.DefaultFactoryProvider;
import io.questdb.cairo.TickCalendarService;
import io.questdb.cairo.TickCalendarServiceFactory;
import io.questdb.jit.JitUtil;
import io.questdb.std.Chars;
import io.questdb.std.LongList;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.cairo.TestTickCalendarService;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;
import org.postgresql.util.PSQLException;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;

/**
 * The extended protocol compiles a statement at Parse using the "now" of Parse, and sets "now"
 * again at the Execute that runs it. A tick expression whose date variables resolve against an
 * earlier Parse-time "now" fails nothing as the statement compiles, and the statement runs against
 * the "now" of each Execute.
 */
public class PGTickExprPreparedStatementTest extends BasePGTest {
    private static final long NOW_0300 = MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z");
    private static final long NOW_1200 = MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z");

    @Test
    public void testPivotInSubqueryDateVarTickRangesRefreshNow() throws Exception {
        // Reused and pooled connections whose prior statement or connect-time SET ran at 03:00
        // refresh "now" at Parse so dynamic PIVOT IN subqueries with time-of-day-reversible
        // ('$today + 570m..$now') and 1024-vs-1025 ('[$now..$today + 1024d]T09:00') TICK ranges
        // evaluate against 12:00 instead of failing on stale 03:00 or leaking wrong columns.
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            setCurrentMicros(NOW_1200);
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE t_pivot (ts TIMESTAMP, sym SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                statement.execute("""
                        INSERT INTO t_pivot VALUES
                        ('2024-01-02T08:00:00.000000Z', 'early', 10),
                        ('2024-01-02T09:00:00.000000Z', 'd0_09', 15),
                        ('2024-01-02T10:00:00.000000Z', 'midday', 25),
                        ('2024-01-02T13:00:00.000000Z', 'late', 20),
                        ('2024-01-03T09:00:00.000000Z', 'd1_09', 30)
                        """);
            }
            drainWalQueue();

            final String notInSubSql = "SELECT * FROM (SELECT ts, sym, v FROM t_pivot) PIVOT (sum(v) FOR sym IN (SELECT sym FROM t_pivot WHERE ts NOT IN '$today + 570m..$now'))";
            final String notInDirectSql = "SELECT * FROM t_pivot PIVOT (sum(v) FOR sym IN (SELECT sym FROM t_pivot WHERE ts NOT IN '$today + 570m..$now'))";
            final String bareInSql = "SELECT * FROM (SELECT ts, sym, v FROM t_pivot) PIVOT (sum(v) FOR sym IN (SELECT sym FROM t_pivot WHERE ts IN '$today + 570m..$now'))";
            final String limitRangeSql = "SELECT * FROM (SELECT ts, sym, v FROM t_pivot) PIVOT (sum(v) FOR sym IN (SELECT sym FROM t_pivot WHERE ts IN '[$now..$today + 1024d]T09:00'))";

            final String expectedNotIn = "early[BIGINT],d0_09[BIGINT],late[BIGINT],d1_09[BIGINT]\n10,15,20,30\n";
            final String expectedBareIn = "midday[BIGINT]\n25\n";
            final String expectedLimit = "d1_09[BIGINT]\n30\n";

            // Default pgjdbc connection opened before 09:30 (no user query at 03:00), running
            // Statement.executeQuery() at 12:00.
            currentMicros = NOW_0300;
            Properties defaultProps = new Properties();
            defaultProps.setProperty("user", "admin");
            defaultProps.setProperty("password", "quest");
            defaultProps.setProperty("sslmode", "disable");
            try (Connection pooled = DriverManager.getConnection("jdbc:postgresql://127.0.0.1:" + port + "/qdb", defaultProps)) {
                currentMicros = NOW_1200;
                try (Statement st = pooled.createStatement(); ResultSet rs = st.executeQuery(notInDirectSql)) {
                    sink.clear();
                    assertResultSet(expectedNotIn, sink, rs);
                }
            }

            // Reused connection last used at 03:00 across Statement and PreparedStatement.
            runSelect1At0300(connection);
            try (Statement st = connection.createStatement(); ResultSet rs = st.executeQuery(notInSubSql)) {
                sink.clear();
                assertResultSet(expectedNotIn, sink, rs);
            }

            runSelect1At0300(connection);
            try (PreparedStatement ps = connection.prepareStatement(bareInSql)) {
                assertRows(ps, expectedBareIn);
            }

            runSelect1At0300(connection);
            try (PreparedStatement ps = connection.prepareStatement(limitRangeSql)) {
                assertRows(ps, expectedLimit);
            }

            // At wall clock 03:00, both PIVOT queries genuinely fail and the connection keeps answering.
            currentMicros = NOW_0300;
            try (PreparedStatement ps = connection.prepareStatement(notInSubSql)) {
                assertFails(ps, "Invalid date range: start is after end", notInSubSql.indexOf('\'') + 1);
            }
            try (PreparedStatement ps = connection.prepareStatement(limitRangeSql)) {
                assertFails(ps, "Date range expansion produces too many intervals (max 1024)", limitRangeSql.indexOf('\'') + 1);
            }
            currentMicros = NOW_1200;
            try (PreparedStatement ps = connection.prepareStatement(notInSubSql)) {
                assertRows(ps, expectedNotIn);
            }
        });
    }

    @Test
    public void testPreparedAndCachedOverflowingShiftAcrossEmptyCompileDay() throws Exception {
        // Across both PG extended prepared statements (reused PreparedStatement and fresh
        // statements hitting the PG select cache) and PG simple-protocol cached selects,
        // overflowing monotonic shifts compiled on a day where the TICK literal is empty
        // ($today#Sat on Friday, $today#workday / $today#XNYS on Sunday) must keep their
        // residual filter and succeed on the next matching day.
        final long friday = MicrosFormatUtils.parseTimestamp("2026-04-10T12:00:00.000000Z");
        final long saturday = MicrosFormatUtils.parseTimestamp("2026-04-11T12:00:00.000000Z");
        final long sunday = MicrosFormatUtils.parseTimestamp("2026-04-12T12:00:00.000000Z");
        final long monday = MicrosFormatUtils.parseTimestamp("2026-04-13T12:00:00.000000Z");
        final LongList xnys2026 = new LongList();
        xnys2026.add(
                MicrosFormatUtils.parseTimestamp("2026-04-13T13:30:00.000000Z"),
                MicrosFormatUtils.parseTimestamp("2026-04-13T19:59:59.999999Z")
        );
        final TickCalendarService calendar = exchange -> Chars.equalsIgnoreCase("XNYS", exchange) ? xnys2026 : null;

        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            setCurrentMicros(friday);
            try (Statement st = connection.createStatement()) {
                st.execute("CREATE TABLE t_ns (ts TIMESTAMP_NS, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                st.execute("INSERT INTO t_ns VALUES ('2026-04-10T12:00:00.000000000Z', 1), ('2026-04-13T15:00:00.000000000Z', 2)");
            }
            drainWalQueue();

            // 1. Reused PreparedStatement: $today#Sat compiled on Friday -> reused on Saturday
            final String sqlSat = "SELECT count() FROM t_ns WHERE dateadd('d', -87000, ts) IN '$today#Sat'";
            try (PreparedStatement ps = connection.prepareStatement(sqlSat)) {
                currentMicros = friday;
                assertRows(ps, "count[BIGINT]\n0\n");
                currentMicros = saturday;
                assertRows(ps, "count[BIGINT]\n0\n");
            }

            // 2. Fresh PreparedStatement hitting PG select cache (tasCache): $today#workday Sunday -> Monday
            final String sqlWorkday = "SELECT count() FROM t_ns WHERE dateadd('d', -86200, ts) IN '$today#workday'";
            currentMicros = sunday;
            try (PreparedStatement ps1 = connection.prepareStatement(sqlWorkday)) {
                assertRows(ps1, "count[BIGINT]\n0\n");
            }
            currentMicros = monday;
            try (PreparedStatement ps2 = connection.prepareStatement(sqlWorkday)) {
                assertRows(ps2, "count[BIGINT]\n0\n");
            }

            // 3. Reused PreparedStatement: $today#XNYS compiled on Sunday -> reused on Monday
            final String sqlXnys = "SELECT count() FROM t_ns WHERE dateadd('d', -86200, ts) IN '$today#XNYS'";
            try (PreparedStatement ps = connection.prepareStatement(sqlXnys)) {
                currentMicros = sunday;
                assertRows(ps, "count[BIGINT]\n0\n");
                currentMicros = monday;
                assertRows(ps, "count[BIGINT]\n0\n");
            }
        }, () -> factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> calendar;
            }
        });
    }

    @Test
    public void testPreparedAndSimpleMonotonicChainFollowsDayChangeAndRejectsMalformed() throws Exception {
        // Across both PG extended prepared statements and the PG simple-protocol select cache,
        // monotonic g(ts) IN parser-accepted date-variable literals (.000Z, Z, +01:00, #XNYS)
        // follow each run's day instead of freezing Friday's rows for Monday, while rejected
        // date-variable literals such as '$now - 1h ', trailing empty time-list slots, and
        // shadowed invalid timezones fail at compile time instead of falling back to static parse.
        final long friday = MicrosFormatUtils.parseTimestamp("2025-01-24T12:00:00.000000Z");
        final long monday = MicrosFormatUtils.parseTimestamp("2025-01-27T12:00:00.000000Z");
        final String[][] dynamicCases = {
                {
                        "dateadd('h', 1, ts) IN '$todayT15:00:00Z;1h'",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-24 14:00:00.0,2025-01-24 14:59:00.0\n",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-27 14:00:00.0,2025-01-27 14:59:00.0\n"
                },
                {
                        "dateadd('h', 1, ts) IN '$todayT15:00:00.000Z;1h'",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-24 14:00:00.0,2025-01-24 14:59:00.0\n",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-27 14:00:00.0,2025-01-27 14:59:00.0\n"
                },
                {
                        "dateadd('h', 1, ts) IN '$todayT15:00:00+01:00;1h'",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-24 13:00:00.0,2025-01-24 13:59:00.0\n",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-27 13:00:00.0,2025-01-27 13:59:00.0\n"
                },
                {
                        "dateadd('h', 1, ts) IN '$todayT15:00:00Z#XNYS;1h'",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n61,2025-01-24 14:00:00.0,2025-01-24 15:00:00.0\n",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n61,2025-01-27 14:00:00.0,2025-01-27 15:00:00.0\n"
                },
                {
                        "ts + 3600000000L IN '$todayT15:00:00Z;1h'",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-24 14:00:00.0,2025-01-24 14:59:00.0\n",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-27 14:00:00.0,2025-01-27 14:59:00.0\n"
                },
                {
                        "timestamp_floor('m', ts) IN '$todayT15:00:00Z;1h'",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-24 15:00:00.0,2025-01-24 15:59:00.0\n",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-27 15:00:00.0,2025-01-27 15:59:00.0\n"
                },
                {
                        "to_timezone(ts, 'UTC') IN '$todayT15:00:00Z;1h'",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-24 15:00:00.0,2025-01-24 15:59:00.0\n",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-27 15:00:00.0,2025-01-27 15:59:00.0\n"
                },
                {
                        "ts::timestamp_ns IN '$todayT15:00:00Z;1h'",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-24 15:00:00.0,2025-01-24 15:59:00.0\n",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-27 15:00:00.0,2025-01-27 15:59:00.0\n"
                }
        };
        final String[][] malformedCases = {
                {"dateadd('h', 1, ts)", "$now - 1h ", "Unexpected characters after unit", "10"},
                {"ts + 3600000000L", "$now - 1h ", "Unexpected characters after unit", "10"},
                {"timestamp_floor('m', ts)", "$now - 1h ", "Unexpected characters after unit", "10"},
                {"to_timezone(ts, 'UTC')", "$now - 1h ", "Unexpected characters after unit", "10"},
                {"ts::timestamp_ns", "$now - 1h ", "Unexpected characters after unit", "10"},
                {"dateadd('h', 1, ts)", "$todayT[15:00,];1h", "Empty element in time list", "1"},
                {"dateadd('h', 1, ts)", "$todayT[15:00@UTC]@Bogus;1h", "invalid timezone: Bogus", "1"}
        };
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            setCurrentMicros(friday);
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE base (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                statement.execute("INSERT INTO base SELECT timestamp_sequence('2025-01-24T00:00:00.000000Z', 60_000_000L), 1 FROM long_sequence(5_760)");
            }
            drainWalQueue();
            for (String[] tc : dynamicCases) {
                final String sql = "SELECT count(), min(ts), max(ts) FROM base WHERE " + tc[0];
                try (PreparedStatement ps = connection.prepareStatement(sql)) {
                    for (int i = 0; i < 2; i++) {
                        currentMicros = friday;
                        assertRows(ps, tc[1]);
                        currentMicros = monday;
                        assertRows(ps, tc[2]);
                    }
                }
            }
            currentMicros = friday;
            for (String[] tc : malformedCases) {
                final String sql = "SELECT count(), min(ts), max(ts) FROM base WHERE " + tc[0] + " IN '" + tc[1] + "'";
                final int errorPos = sql.indexOf("'$") + Integer.parseInt(tc[3]);
                try (PreparedStatement ps = connection.prepareStatement(sql)) {
                    assertFails(ps, tc[2], errorPos);
                }
            }
        }, () -> factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> TestTickCalendarService.INSTANCE;
            }
        });
    }

    @Test
    public void testPreparedBareDateVariableTickCalendarDurationFollowsNowOfEachRun() throws Exception {
        // A statement prepared once with a bind variable that holds a bare date variable expression
        // with a tick calendar and a duration selects, on the day of each run, the minutes at 15:00
        // and 16:00, each an hour longer: the 121 minutes from 15:00 to 17:00 on Friday 2025-01-24
        // and on Monday 2025-01-27, which XNYS trades on from 14:30 to 21:00Z. Each mode of the server
        // sets the engine up anew, with the test tick calendars.
        assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
            final long friday = MicrosFormatUtils.parseTimestamp("2025-01-24T12:00:00.000000Z");
            final long monday = MicrosFormatUtils.parseTimestamp("2025-01-27T12:00:00.000000Z");
            setCurrentMicros(friday);
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE base (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                // a row every minute of the four days from 2025-01-24 to 2025-01-27
                statement.execute("INSERT INTO base SELECT timestamp_sequence('2025-01-24T00:00:00.000000Z', 60_000_000L), 1 FROM long_sequence(5_760)");
            }
            drainWalQueue();
            try (
                    PreparedStatement bind = connection.prepareStatement("SELECT count(), min(ts), max(ts) FROM base WHERE ts IN ?");
                    PreparedStatement isoZ = connection.prepareStatement("SELECT count(), min(ts), max(ts) FROM base WHERE dateadd('h', 1, ts) IN '$todayT15:00:00Z#XNYS;1h'");
                    PreparedStatement repeating = connection.prepareStatement("SELECT count(), min(ts), max(ts) FROM base WHERE dateadd('h', 1, ts) IN '$todayT15:00;1h;1d;1'")
            ) {
                bind.setString(1, "$todayT[15:00,16:00]#XNYS;1h");
                for (int i = 0; i < 2; i++) {
                    currentMicros = friday;
                    assertRows(bind, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n121,2025-01-24 15:00:00.0,2025-01-24 17:00:00.0\n");
                    assertRows(isoZ, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n61,2025-01-24 14:00:00.0,2025-01-24 15:00:00.0\n");
                    assertRows(repeating, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-24 14:00:00.0,2025-01-24 14:59:00.0\n");
                    currentMicros = monday;
                    assertRows(bind, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n121,2025-01-27 15:00:00.0,2025-01-27 17:00:00.0\n");
                    assertRows(isoZ, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n61,2025-01-27 14:00:00.0,2025-01-27 15:00:00.0\n");
                    assertRows(repeating, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-27 14:00:00.0,2025-01-27 14:59:00.0\n");
                }
            }
            // Malformed bare date-variable literals fail instead of freezing a cached plan
            final String trailingEmptySql = "SELECT count(), min(ts), max(ts) FROM base WHERE dateadd('h', 1, ts) IN '$todayT[15:00,];1h'";
            try (PreparedStatement malformed = connection.prepareStatement(trailingEmptySql)) {
                assertFails(malformed, "Empty element in time list", trailingEmptySql.indexOf("'$") + 1);
            }
            final String shadowedBogusSql = "SELECT count(), min(ts), max(ts) FROM base WHERE dateadd('h', 1, ts) IN '$todayT[15:00@UTC]@Bogus;1h'";
            try (PreparedStatement malformed = connection.prepareStatement(shadowedBogusSql)) {
                assertFails(malformed, "invalid timezone: Bogus", shadowedBogusSql.indexOf("'$") + 1);
            }
        }, () -> factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> TestTickCalendarService.INSTANCE;
            }
        });
    }

    @Test
    public void testPreparedMonotonicChainFollowsClockChangeOfEachRun() throws Exception {
        // A statement prepared once with a function of the designated timestamp IN a date variable
        // literal, which the interval scan selects the rows of without a row filter, selects the rows
        // of the day of each run in London: the 24 hours from 23:00Z the day before on Saturday
        // 2024-10-26, and the 25 hours from 23:00Z on Sunday 2024-10-27, when the clocks go back from
        // 02:00 BST to 01:00 GMT. timestamp_floor() selects the rows of the UTC day. A row every ten
        // minutes.
        assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
            final long saturday = MicrosFormatUtils.parseTimestamp("2024-10-26T12:00:00.000000Z");
            final long sunday = MicrosFormatUtils.parseTimestamp("2024-10-27T12:00:00.000000Z");
            setCurrentMicros(saturday);
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE base (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                // the four days from 2024-10-25 to 2024-10-28
                statement.execute("INSERT INTO base SELECT timestamp_sequence('2024-10-25T00:00:00.000000Z', 600_000_000L), 1 FROM long_sequence(576)");
            }
            drainWalQueue();
            try (
                    PreparedStatement zone = connection.prepareStatement("SELECT count(), min(ts), max(ts) FROM base WHERE to_timezone(ts, 'Europe/London') IN '$today'");
                    PreparedStatement floor = connection.prepareStatement("SELECT count(), min(ts), max(ts) FROM base WHERE timestamp_floor('h', ts) IN '$today'")
            ) {
                for (int i = 0; i < 2; i++) {
                    currentMicros = saturday;
                    assertRows(zone, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n144,2024-10-25 23:00:00.0,2024-10-26 22:50:00.0\n");
                    assertRows(floor, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n144,2024-10-26 00:00:00.0,2024-10-26 23:50:00.0\n");
                    currentMicros = sunday;
                    assertRows(zone, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n150,2024-10-26 23:00:00.0,2024-10-27 23:50:00.0\n");
                    assertRows(floor, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n144,2024-10-27 00:00:00.0,2024-10-27 23:50:00.0\n");
                }
            }
        });
    }

    @Test
    public void testPreparedPointInTimeRangeElementSuffixFollowsNowOfEachRun() throws Exception {
        // A statement prepared once applies the day filter of the element of a range between two
        // points in time on the day of each run, with the literal and with a bind variable: #Mon
        // holds no row on Sunday 2025-01-19, and the rows from 10:00 to 12:00 on Monday. A timezone
        // of the element before its day filter is an offset: 10:00 to 12:00 at UTC+05 is 05:00 to
        // 07:00Z.
        assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
            final long sunday = MicrosFormatUtils.parseTimestamp("2025-01-19T12:00:00.000000Z");
            final long monday = MicrosFormatUtils.parseTimestamp("2025-01-20T12:00:00.000000Z");
            setCurrentMicros(sunday);
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE base (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                statement.execute("""
                        INSERT INTO base VALUES
                        ('2025-01-19T05:00:00.000000Z', 1),
                        ('2025-01-19T06:00:00.000000Z', 1),
                        ('2025-01-19T11:00:00.000000Z', 1),
                        ('2025-01-20T11:00:00.000000Z', 1)
                        """);
            }
            drainWalQueue();
            final String none = "ts[TIMESTAMP],v[INTEGER]\n";
            final String mondayRow = "ts[TIMESTAMP],v[INTEGER]\n2025-01-20 11:00:00.0,1\n";
            try (
                    PreparedStatement literal = connection.prepareStatement("SELECT ts, v FROM base WHERE ts IN '[$now - 2h..$now#Mon]'");
                    PreparedStatement bind = connection.prepareStatement("SELECT ts, v FROM base WHERE ts IN ?")
            ) {
                bind.setString(1, "[$now - 2h..$now#Mon]");
                for (int i = 0; i < 2; i++) {
                    currentMicros = sunday;
                    assertRows(literal, none);
                    assertRows(bind, none);
                    currentMicros = monday;
                    assertRows(literal, mondayRow);
                    assertRows(bind, mondayRow);
                }
                currentMicros = sunday;
                bind.setString(1, "[$now - 2h..$now@UTC+05#Sun]");
                for (int i = 0; i < 2; i++) {
                    assertRows(bind, "ts[TIMESTAMP],v[INTEGER]\n2025-01-19 05:00:00.0,1\n2025-01-19 06:00:00.0,1\n");
                }
            }
        });
    }

    @Test
    public void testPreparedReadOfExpiringViewFollowsNowOfEachRun() throws Exception {
        // A read of a materialized view evaluates its EXPIRE ROWS policy, which the reader cannot
        // change. Statements prepared once read the views at 03:00, when the range of the policies
        // starts after it ends and expires no row, and at 12:00, when it expires the rows from midnight
        // to 06:00, twice each. A value of a row that does not parse acts as null in the policy of mvs.
        // The range that a statement writes itself still fails at 03:00, at its literal, and the
        // connection keeps answering.
        sharedQueryWorkerCount = 2;
        try {
            assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
                setCurrentMicros(NOW_1200);
                try (Statement statement = connection.createStatement()) {
                    statement.execute("CREATE TABLE base (ts TIMESTAMP, v INT, s STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    statement.execute("""
                            INSERT INTO base VALUES
                            ('2024-01-02T01:00:00.000000Z', 1, '$today..$now - 6h'),
                            ('2024-01-02T05:00:00.000000Z', 2, 'garbage'),
                            ('2024-01-02T10:00:00.000000Z', 3, '$today..$now - 6h')
                            """);
                }
                drainWalQueue();
                try (Statement statement = connection.createStatement()) {
                    statement.execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN ts IN '$today..$now - 6h' AND v > 0");
                    statement.execute("CREATE MATERIALIZED VIEW mvs AS (SELECT * FROM base) EXPIRE ROWS WHEN ts IN s");
                }
                drainWalAndMatViewQueues();
                final String rangeSql = "SELECT v FROM mv WHERE ts IN '$today + 570m..$now'";
                try (
                        PreparedStatement read = connection.prepareStatement("SELECT v FROM mv");
                        PreparedStatement readValues = connection.prepareStatement("SELECT v FROM mvs");
                        PreparedStatement range = connection.prepareStatement(rangeSql)
                ) {
                    for (int i = 0; i < 2; i++) {
                        currentMicros = NOW_0300;
                        assertRows(read, "v[INTEGER]\n1\n2\n3\n");
                        assertRows(readValues, "v[INTEGER]\n1\n2\n3\n");
                        assertFails(range, "Invalid date range: start is after end", rangeSql.indexOf('\'') + 1);
                        currentMicros = NOW_1200;
                        assertRows(read, "v[INTEGER]\n3\n");
                        assertRows(readValues, "v[INTEGER]\n2\n3\n");
                        assertRows(range, "v[INTEGER]\n3\n");
                    }
                }
            });
        } finally {
            sharedQueryWorkerCount = 0;
        }
    }

    @Test
    public void testPreparedReadOfWindowExpiringViewMonotonicTickAcrossOverflow() throws Exception {
        // Reusing a PGWire prepared statement or cached select over a window EXPIRE ROWS MV
        // whose self-subquery filters on g(ts) IN '<date-var>' must keep succeeding after the
        // clock crosses into an uninvertible monotonic boundary instead of throwing with an
        // internal windowSql position.
        final long t1 = MicrosFormatUtils.parseTimestamp("2026-04-09T12:00:00.000000Z");
        final long t2 = MicrosFormatUtils.parseTimestamp("2026-04-10T12:00:00.000000Z");
        final long t3 = MicrosFormatUtils.parseTimestamp("2030-01-01T12:00:00.000000Z");
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            setCurrentMicros(t1);
            try (Statement st = connection.createStatement()) {
                st.execute("CREATE TABLE base_ns (k SYMBOL, v INT, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");
                st.execute("""
                        INSERT INTO base_ns VALUES
                        ('a', 1, '2026-04-01T00:00:00.000000000Z'),
                        ('a', 2, '2026-04-02T00:00:00.000000000Z'),
                        ('b', 3, '2026-04-03T00:00:00.000000000Z')
                        """);
                st.execute("CREATE MATERIALIZED VIEW mv_tz AS (SELECT * FROM base_ns)");
                st.execute("CREATE MATERIALIZED VIEW mv_da AS (SELECT * FROM base_ns)");
            }
            drainWalAndMatViewQueues();
            try (Statement st = connection.createStatement()) {
                st.execute("ALTER MATERIALIZED VIEW mv_tz SET EXPIRE ROWS WHEN v < max(v) OVER (PARTITION BY k)"
                        + " AND k IN (SELECT k FROM mv_tz WHERE to_timezone(ts, 'Europe/London') IN '$today + 236y')");
                st.execute("ALTER MATERIALIZED VIEW mv_da SET EXPIRE ROWS WHEN v < max(v) OVER (PARTITION BY k)"
                        + " AND k IN (SELECT k FROM mv_da WHERE dateadd('d', -86198, ts) IN '$today')");
            }
            drainWalAndMatViewQueues();

            final String expected = "v[INTEGER]\n1\n2\n3\n";
            // 1. Reused PreparedStatement across T1 -> T2 (and T3 for dateadd).
            try (
                    PreparedStatement psTz = connection.prepareStatement("SELECT v FROM mv_tz ORDER BY v");
                    PreparedStatement psDa = connection.prepareStatement("SELECT v FROM mv_da ORDER BY v")
            ) {
                currentMicros = t1;
                assertRows(psTz, expected);
                assertRows(psDa, expected);
                currentMicros = t2;
                assertRows(psTz, expected);
                assertRows(psDa, expected);
                currentMicros = t3;
                assertRows(psDa, expected);
            }

            // 2. Fresh PreparedStatement hitting PG select cache (tasCache) across T1 -> T2.
            currentMicros = t1;
            try (PreparedStatement ps1 = connection.prepareStatement("SELECT v FROM mv_tz ORDER BY v")) {
                assertRows(ps1, expected);
            }
            currentMicros = t2;
            try (PreparedStatement ps2 = connection.prepareStatement("SELECT v FROM mv_tz ORDER BY v")) {
                assertRows(ps2, expected);
            }
        });
    }

    @Test
    public void testPreparedStaticDateTickCalendarDurationFollowsNowOfEachRun() throws Exception {
        // A statement prepared once with a literal with a fixed date, a date variable, a tick calendar
        // and a duration selects, on the day of each run, the session of the fixed date, Friday
        // 2025-01-24, and of the day of the run, from 14:30 to 21:00Z each, an hour longer: 900 minutes on
        // Monday 2025-01-27 and on Tuesday 2025-01-28. A fixed date whose own extents alone exceed the
        // interval limit, the 1,440 seconds at the minutes of the Monday, parses as its bind variable on
        // each run: today holds them on the Monday, which selects the 391 minutes from 14:30 to 21:00, and
        // nothing holds them on the Tuesday, which fails at the literal. Each mode of the server sets the
        // engine up anew, with the test tick calendars.
        assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
            final long monday = MicrosFormatUtils.parseTimestamp("2025-01-27T12:00:00.000000Z");
            final long tuesday = MicrosFormatUtils.parseTimestamp("2025-01-28T12:00:00.000000Z");
            setCurrentMicros(monday);
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE base (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                // a row every minute of the five days from 2025-01-24 to 2025-01-28
                statement.execute("INSERT INTO base SELECT timestamp_sequence('2025-01-24T00:00:00.000000Z', 60_000_000L), 1 FROM long_sequence(7_200)");
            }
            drainWalQueue();
            try (PreparedStatement literal = connection.prepareStatement("SELECT count(), min(ts), max(ts) FROM base WHERE ts IN '[$today, 2025-01-24]#XNYS;1h'")) {
                for (int i = 0; i < 2; i++) {
                    currentMicros = monday;
                    assertRows(literal, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n900,2025-01-24 14:30:00.0,2025-01-27 21:59:00.0\n");
                    currentMicros = tuesday;
                    assertRows(literal, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n900,2025-01-24 14:30:00.0,2025-01-28 21:59:00.0\n");
                }
            }
            currentMicros = monday;
            final String overflowSql = "SELECT count(), min(ts), max(ts) FROM base WHERE ts IN '[$today, 2025-01-27T[00..23]:[00..59]:00]#XNYS;1m'";
            try (PreparedStatement overflow = connection.prepareStatement(overflowSql)) {
                for (int i = 0; i < 2; i++) {
                    currentMicros = monday;
                    assertRows(overflow, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n391,2025-01-27 14:30:00.0,2025-01-27 21:00:00.0\n");
                    currentMicros = tuesday;
                    assertFails(overflow, "Bracket expansion produces too many intervals (max 1024)", overflowSql.indexOf('\'') + 1);
                }
            }
        }, () -> factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> TestTickCalendarService.INSTANCE;
            }
        });
    }

    @Test
    public void testStatementPreparedBeforeRangeStartRunsAfterIt() throws Exception {
        // At 03:00 the range from 09:30 to "now" starts after it ends, and from "now" to 1024 days
        // after today, 09:00 comes 1025 times, one more than the limit. Parsing and describing the
        // reversed-range statement and its EXPLAIN at 03:00 triggers the JIT compile probe at 03:00
        // without failing, and the statements then run at 12:00 every time. Preparing the limit
        // statement at 12:00 runs at 12:00, and both fail when run at 03:00 on the next day while
        // the connection keeps answering.
        sharedQueryWorkerCount = 2;
        try {
            assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
                setCurrentMicros(NOW_0300);
                try (Statement statement = connection.createStatement()) {
                    statement.execute("CREATE TABLE base (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    statement.execute("""
                            INSERT INTO base VALUES
                            ('2024-01-02T08:00:00.000000Z', 1),
                            ('2024-01-02T10:00:00.000000Z', 1),
                            ('2024-01-03T09:00:00.000000Z', 1),
                            ('2024-01-03T10:00:00.000000Z', 1)
                            """);
                }
                drainWalQueue();
                final String rangeSql = "SELECT ts, v FROM base WHERE ts IN '$today + 570m..$now' AND v > 0";
                final String limitSql = "SELECT count() FROM base WHERE ts IN '[$now..$today + 1024d]T09:00' AND v > 0";

                try (PreparedStatement range = connection.prepareStatement(rangeSql)) {
                    describeAt0300ThenAdvanceTo1200(range);
                    for (int i = 0; i < 2; i++) {
                        assertRows(range, "ts[TIMESTAMP],v[INTEGER]\n2024-01-02 10:00:00.0,1\n");
                    }
                    try (PreparedStatement limit = connection.prepareStatement(limitSql)) {
                        // 09:00 on 2024-01-03
                        for (int i = 0; i < 2; i++) {
                            assertRows(limit, "count[BIGINT]\n1\n");
                        }

                        currentMicros = MicrosFormatUtils.parseTimestamp("2024-01-03T03:00:00.000000Z");
                        assertFails(range, "Invalid date range: start is after end", rangeSql.indexOf('\'') + 1);
                        assertFails(limit, "Date range expansion produces too many intervals (max 1024)", limitSql.indexOf('\'') + 1);
                    }
                    currentMicros = MicrosFormatUtils.parseTimestamp("2024-01-03T12:00:00.000000Z");
                    assertRows(range, "ts[TIMESTAMP],v[INTEGER]\n2024-01-03 10:00:00.0,1\n");
                }

                try (PreparedStatement explain = connection.prepareStatement("EXPLAIN " + rangeSql)) {
                    describeAt0300ThenAdvanceTo1200(explain);
                    try (ResultSet rs = explain.executeQuery()) {
                        final StringSink plan = new StringSink();
                        while (rs.next()) {
                            plan.put(rs.getString(1)).put('\n');
                        }
                        TestUtils.assertContains(plan, JitUtil.isJitSupported() ? "Async JIT Filter" : "Async Filter");
                    }
                }
            });
        } finally {
            sharedQueryWorkerCount = 0;
        }
    }

    private static void assertFails(PreparedStatement statement, String error, int position) throws SQLException {
        try (ResultSet ignore = statement.executeQuery()) {
            Assert.fail("the query should fail");
        } catch (PSQLException e) {
            Assert.assertNotNull(e.getServerErrorMessage());
            TestUtils.assertEquals(error, e.getServerErrorMessage().getMessage());
            Assert.assertEquals(position, e.getServerErrorMessage().getPosition());
        }
    }

    private static void assertRows(PreparedStatement statement, String expected) throws SQLException {
        try (ResultSet rs = statement.executeQuery()) {
            sink.clear();
            assertResultSet(expected, sink, rs);
        }
    }

    /**
     * Triggers Parse + Describe at 03:00 so the compiler probes the statement at 03:00, then moves
     * the clock to 12:00 for Execute.
     */
    private static void describeAt0300ThenAdvanceTo1200(PreparedStatement statement) throws SQLException {
        currentMicros = NOW_0300;
        Assert.assertNotNull(statement.getMetaData());
        currentMicros = NOW_1200;
    }

    private static void runSelect1At0300(Connection connection) throws SQLException {
        currentMicros = NOW_0300;
        try (Statement statement = connection.createStatement()) {
            statement.execute("SELECT 1");
        }
        currentMicros = NOW_1200;
    }
}
