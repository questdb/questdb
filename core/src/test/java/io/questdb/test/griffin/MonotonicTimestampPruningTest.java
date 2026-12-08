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

import io.questdb.DefaultFactoryProvider;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TickCalendarServiceFactory;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.std.Chars;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TestTickCalendarService;
import io.questdb.test.tools.MutationStep;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

public class MonotonicTimestampPruningTest extends AbstractCairoTest {

    private static final char[] ADD_UNITS = {'s', 'm', 'h', 'd', 'w', 'M', 'y'};
    private static final String[] ANCHORS = {
            "2022-03-27T01:00:00.000000Z", // Europe/London spring-forward gap
            "2022-10-30T01:00:00.000000Z", // Europe/London fall-back overlap
            "2005-03-27T00:00:00.000000Z", // Antarctica/Troll first-ever DST transition
            "2011-12-31T00:00:00.000000Z", // Pacific/Apia date-line skip
            "2021-01-01T00:00:00.000000Z", // year boundary
            "2024-02-29T12:00:00.000000Z", // leap day
            "2008-06-15T08:30:00.000000Z"  // far from any transition
    };
    private static final String[] DATE_TRUNC_UNITS = {"second", "minute", "hour", "day", "week", "month", "quarter", "year"};
    // TICK literals that resolve against the clock, the anchor, which sits at a change of the clocks of
    // some zones, so their local times may repeat, or be skipped, at the ends of the intervals
    private static final String[] DATE_VARIABLE_TICKS = {
            "$today",
            "$yesterday",
            "$tomorrow",
            "$now",
            "$now - 1h..$now",
            "$now - 3h..$now + 1h",
            "$today..$now",
            "$yesterday..$tomorrow",
            "$todayT00:30;3h",
            "$todayT01:30;15m",
            "$todayT01:30:00Z;15m",
            "$todayT01:30:00+01:00;15m",
            "$todayT01:30;15m;1d;2",
            "$todayT[01:15,01:45];10m",
            "[$yesterday..$tomorrow]T01:30;1h",
            "[$yesterday, $tomorrow]",
            "$today#Sun",
            "$today@Europe/London",
            "$todayT01:30@America/New_York;1h",
            "$today + 90m..$today + 150m"
    };
    private static final String[] ORIGIN_POOL = {"2020-01-01T00:00:00.000000Z", "2022-01-01T03:00:00.000000Z", "2000-06-15T12:00:00.000000Z"};
    private static final int OUT_LONG = 2;
    private static final int OUT_TS = 0;
    private static final int OUT_YEAR = 1;
    private static final char[] STRIDE_UNITS_ALL = {'U', 'T', 's', 'm', 'h', 'd', 'w', 'M', 'y', 'n'};
    private static final char[] STRIDE_UNITS_TIME = {'U', 'T', 's', 'm', 'h', 'd'};
    private static final String[] TZ_POOL = {
            "Europe/London", "Antarctica/Troll", "Pacific/Apia", "America/New_York",
            "Australia/Lord_Howe", "+00:00", "+02:00", "-05:30", "+05:30"
    };

    @Test
    public void testAddLongConstant() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // both bounds prune via the interval scan: micros are capped at 9999-12-31, so a one-day
            // shift cannot reach the overflow region and the open-upper inverse stays exact
            assertQuery("SELECT * FROM trades WHERE timestamp + 86_400_000_000 >= '2022-01-03' AND timestamp + 86_400_000_000 < '2022-01-05'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            150.0\t2022-01-02T12:00:00.000000Z
                            200.0\t2022-01-03T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testAddLongMicroNearMaxOverflow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tmax (price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("INSERT INTO tmax VALUES " +
                    "(1, '2022-01-01T00:00:00.000000Z')," +
                    "(2, '9999-12-31T23:59:59.999999Z');");
            // a shift of 9e18 us exceeds the micros gap to Long.MAX, so a stored value near year 9999
            // overflows to a negative value that satisfies the open upper bound; the predicate must keep
            // the filter and must not prune, or the year-9999 row is silently dropped
            assertQuery("SELECT * FROM tmax WHERE ts + 9_000_000_000_000_000_000 < '2022-06-01'")
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .withPlanNotContaining("Interval forward scan")
                    .returns("""
                            price\tts
                            2.0\t9999-12-31T23:59:59.999999Z
                            """);
        });
    }

    @Test
    public void testAddLongNanoNearMaxOverflow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tn (price DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY;");
            execute("INSERT INTO tn VALUES " +
                    "(1, '2024-06-15T12:00:00.000000000Z')," +
                    "(2, '2261-12-31T23:00:00.000000000Z');");
            // ts + 200 days overflows the nano domain for the 2261 row (the storable ceiling leaves
            // only ~101 days of headroom), so its shifted value wraps below the bound; the EXACT
            // inverse must cap the open upper end at MAX - shift, not leave it open
            assertQuery("SELECT * FROM tn WHERE ts + 17_280_000_000_000_000 >= '2024-01-01'")
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: tn")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\tts
                            1.0\t2024-06-15T12:00:00.000000000Z
                            """);
        });
    }

    @Test
    public void testAddLongRuntimeNow() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(1_641_168_000_000_000L); // 2022-01-03T00:00:00Z
            try {
                createTrades();
                assertQuery("SELECT * FROM trades WHERE timestamp + 86_400_000_000 >= now()")
                        .timestamp("timestamp")
                        .withPlanContaining("Interval forward scan on: trades")
                        .returns("""
                                price\ttimestamp
                                150.0\t2022-01-02T12:00:00.000000Z
                                200.0\t2022-01-03T12:00:00.000000Z
                                250.0\t2022-01-04T12:00:00.000000Z
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testAddLongRuntimeOverflowBound() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, -300_000_000_000_000_000L);
            // ts + k >= bound holds for every row; the lower-bound inverse underflows at runtime,
            // so the inverter must impose no interval rather than collapse the result to empty
            assertQuery("SELECT * FROM trades WHERE timestamp + 9_000_000_000_000_000_000 >= $1")
                    .timestamp("timestamp")
                    .withPlan("""
                            Async JIT Filter workers: 1
                              filter: timestamp+9000000000000000000L>=$0::timestamp
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: trades
                                      intervals: [("MIN","MAX")]
                            """)
                    .returns("""
                            price\ttimestamp
                            100.0\t2022-01-01T12:00:00.000000Z
                            150.0\t2022-01-02T12:00:00.000000Z
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testBetweenBothRuntime() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 1_641_081_600_000_000L); // 2022-01-02T00:00:00Z
            bindVariableService.setTimestamp(1, 1_641_254_400_000_000L); // 2022-01-04T00:00:00Z
            assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) BETWEEN $1 AND $2")
                    .timestamp("timestamp")
                    .withPlan("""
                            Async Filter workers: 1
                              filter: timestamp_floor('day',timestamp) between $0::timestamp and $1::timestamp
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: trades
                                      intervals: [("2022-01-02T00:00:00.000000Z","2022-01-04T23:59:59.999999Z")]
                            """)
                    .returns("""
                            price\ttimestamp
                            150.0\t2022-01-02T12:00:00.000000Z
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testBetweenConstAndRuntime() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(1_641_297_600_000_000L); // 2022-01-04T12:00:00Z
            try {
                createTrades();
                assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) BETWEEN '2022-01-02' AND now()")
                        .timestamp("timestamp")
                        .withPlanContaining("Interval forward scan on: trades")
                        .returns("""
                                price\ttimestamp
                                150.0\t2022-01-02T12:00:00.000000Z
                                200.0\t2022-01-03T12:00:00.000000Z
                                250.0\t2022-01-04T12:00:00.000000Z
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testBetweenReversedConstant() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // reversed constant bounds are normalized rather than collapsed to empty
            assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) BETWEEN '2022-01-04' AND '2022-01-02'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            150.0\t2022-01-02T12:00:00.000000Z
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testBetweenReversedMixed() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 1_641_254_400_000_000L); // 2022-01-04T00:00:00Z
            // mixed runtime/constant bounds resolve reversed at scan open: the inverter prunes
            // nothing and the retained row filter returns the normalized range
            assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) BETWEEN $1 AND '2022-01-02'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            150.0\t2022-01-02T12:00:00.000000Z
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testBetweenReversedRuntime() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 1_641_254_400_000_000L); // 2022-01-04T00:00:00Z
            bindVariableService.setTimestamp(1, 1_641_081_600_000_000L); // 2022-01-02T00:00:00Z
            // both bounds are full runtime values, so the inverter normalizes (swaps) and still prunes
            assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) BETWEEN $1 AND $2")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            150.0\t2022-01-02T12:00:00.000000Z
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testCalendarDateAddMultiIntervalTickWraparound() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(parseMicros("2024-06-12T12:00:00.000000Z"));
            try {
                // 1. Legal TIMESTAMP rows widened via ts::TIMESTAMP_NS sit near Long.MAX_VALUE:
                //    multi-interval date-variable TICK predicates over calendar dateadd (with or
                //    without timezone) must not prune wrapped rows.
                execute("CREATE TABLE t_cast (id INT, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR;");
                execute("""
                        INSERT INTO t_cast VALUES
                            (1, '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z'),
                            (2, '2262-04-11T23:00:00.000000Z', '2262-04-11T23:00:00.000000Z')
                        """);
                final String castRow2 = """
                        id\tts
                        2\t2262-04-11T23:00:00.000000Z
                        """;
                for (String predicate : new String[]{
                        "dateadd('y', 1, {col}::TIMESTAMP_NS, 'Pacific/Kiritimati') IN '[1678-09-21, $today]'",
                        "dateadd('y', 1, {col}::TIMESTAMP_NS, '+14:00') IN '[1678-09-20, $today]'",
                        "dateadd('y', 300, {col}::TIMESTAMP_NS) IN '[1977-09-21;48h, $today]'",
                        "dateadd('y', 300, {col}::TIMESTAMP_NS, 'Pacific/Kiritimati') IN '[1977-09-21;48h, $today]'",
                        "dateadd('M', 3_600, {col}::TIMESTAMP_NS) IN '[1977-09-21;48h, $today]'",
                        "dateadd('y', 0, {col}::TIMESTAMP_NS, 'Pacific/Kiritimati') IN '[1677-09-21T18:00;6h, $today]'"
                }) {
                    final String sql = "SELECT id, ts FROM t_cast WHERE " + predicate.replace("{col}", "ts");
                    assertSqlCursors("SELECT id, ts FROM t_cast WHERE " + predicate.replace("{col}", "ts2"), sql);
                    assertQuery(sql)
                            .noLeakCheck()
                            .timestamp("ts")
                            .withPlanContaining("filter:")
                            .returns(castRow2);
                }
                // Negative calendar dateadd clamps underflow to NULL instead of shifting Long.MIN_VALUE by -firstWall.
                final String manilaNegSql = "SELECT id, ts FROM t_cast WHERE dateadd('y', -1, ts::TIMESTAMP_NS, 'Asia/Manila') IN '[1677-09-21T12:00;12h, $today]'";
                assertSqlCursors(
                        "SELECT id, ts FROM t_cast WHERE dateadd('y', -1, ts2::TIMESTAMP_NS, 'Asia/Manila') IN '[1677-09-21T12:00;12h, $today]'",
                        manilaNegSql
                );
                assertQuery(manilaNegSql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("filter:")
                        .returns("id\tts\n");

                // 2. Ordinary TIMESTAMP_NS rows under full-cycle calendar strides and multi-interval
                //    date-variable TICK predicates.
                execute("CREATE TABLE t_ns (id INT, ts TIMESTAMP_NS, ts2 TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY YEAR;");
                execute("""
                        INSERT INTO t_ns VALUES
                            (1, '1970-01-01T00:00:00.000000000Z', '1970-01-01T00:00:00.000000000Z'),
                            (2, '2024-01-01T00:00:00.000000000Z', '2024-01-01T00:00:00.000000000Z'),
                            (3, '2261-12-31T23:59:59.999999999Z', '2261-12-31T23:59:59.999999999Z')
                        """);
                final String nsRow2 = """
                        id\tts
                        2\t2024-01-01T00:00:00.000000000Z
                        """;
                final String nsRow3 = """
                        id\tts
                        3\t2261-12-31T23:59:59.999999999Z
                        """;
                final String[][] nsCases = {
                        {"dateadd('y', 347, {col}, 'Pacific/Kiritimati') IN '[$today, 2025-01-01]'", nsRow3},
                        {"dateadd('y', 347, {col}, 'UTC') IN '[$today, 2025-01-01]'", nsRow3},
                        {"dateadd('y', 347, {col}) IN '[$today, 2025-01-01]'", nsRow3},
                        {"dateadd('M', 4_164, {col}, 'Pacific/Kiritimati') IN '[$today, $today + 2d]'", nsRow3},
                        {"dateadd('y', 585, {col}) IN '[$today, $today + 2d]'", nsRow2},
                };
                for (String[] c : nsCases) {
                    final String sql = "SELECT id, ts FROM t_ns WHERE " + c[0].replace("{col}", "ts");
                    assertSqlCursors("SELECT id, ts FROM t_ns WHERE " + c[0].replace("{col}", "ts2"), sql);
                    assertQuery(sql)
                            .noLeakCheck()
                            .timestamp("ts")
                            .withPlanContaining("filter:")
                            .returns(c[1]);
                }
                // Bounded calendar strides keep interval pruning on modern multi-interval TICK targets.
                assertQuery("SELECT id, ts FROM t_ns WHERE dateadd('y', 1, ts, 'Pacific/Kiritimati') IN '[$today, $today + 2d]'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_ns", "filter:")
                        .returns("id\tts\n");
                assertQuery("SELECT id, ts FROM t_ns WHERE dateadd('y', 100, ts) IN '[$today, $today + 2d]'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_ns", "filter:")
                        .returns("id\tts\n");

                // 3. Ordinary default TIMESTAMP (micros) rows under full-cycle positive and negative
                //    calendar strides.
                execute("CREATE TABLE t_us (id INT, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR;");
                execute("""
                        INSERT INTO t_us VALUES
                            (1, '1970-01-01T00:00:00.000000Z', '1970-01-01T00:00:00.000000Z'),
                            (2, '2023-06-30T12:00:00.000000Z', '2023-06-30T12:00:00.000000Z'),
                            (3, '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z')
                        """);
                final String usRow2 = """
                        id\tts
                        2\t2023-06-30T12:00:00.000000Z
                        """;
                final String[][] usCases = {
                        {"dateadd('y', 584_555, {col}) IN '[$today, $today + 2d]'", usRow2},
                        {"dateadd('M', 7_014_660, {col}) IN '[$today, $today + 2d]'", usRow2},
                        {"dateadd('y', -292_300, {col}, 'Asia/Tokyo') >= '1900-01-01'", "id\tts\n"},
                };
                for (String[] c : usCases) {
                    final String sql = "SELECT id, ts FROM t_us WHERE " + c[0].replace("{col}", "ts");
                    assertSqlCursors("SELECT id, ts FROM t_us WHERE " + c[0].replace("{col}", "ts2"), sql);
                    assertQuery(sql)
                            .noLeakCheck()
                            .timestamp("ts")
                            .withPlanContaining("filter:")
                            .returns(c[1]);
                }
                assertQuery("SELECT id, ts FROM t_us WHERE dateadd('y', 1, ts, 'Pacific/Kiritimati') IN '[$today, $today + 2d]'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_us", "filter:")
                        .returns("id\tts\n");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testCastToLongBetween() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE timestamp::long BETWEEN 1_641_211_200_000_000 AND 1_641_297_599_999_999")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testCastToLongComparison() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE timestamp::long >= 1_641_211_200_000_000")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testCastToLongDoubleBoundFallsBack() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // a DOUBLE bound cannot be read via getLong(); the predicate stays a row filter
            // rather than throwing, and the result is the same as a plain long comparison
            assertQuery("SELECT * FROM trades WHERE timestamp::long >= cast(1_641_211_200_000_000 AS double)")
                    .timestamp("timestamp")
                    .withPlanContaining("Frame forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testCastToLongRuntimeDoubleBoundFallsBack() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            bindVariableService.clear();
            bindVariableService.setDouble(0, 1_641_211_200_000_000.0);
            // a runtime DOUBLE bind cannot be read via getLong() at scan open; it stays a row filter
            assertQuery("SELECT * FROM trades WHERE timestamp::long >= $1")
                    .timestamp("timestamp")
                    .withPlanContaining("Frame forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testChainOnRightHandSide() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE '2022-01-03' <= date_trunc('day', timestamp)")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testChainedShiftOverflowKeepsFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tmax (price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("INSERT INTO tmax VALUES " +
                    "(1, '2022-01-01T00:00:00.000000Z')," +
                    "(2, '9999-12-31T23:59:59.999999Z');");
            // each 4.5e18 us shift stays under the single-shift overflow gap, but their sum (9e18)
            // overflows the micros domain for the year-9999 row. Only the innermost shift may use the
            // domain ceiling; the outer shift stays conservative, so the chain keeps its filter and the
            // year-9999 row (whose composed value wraps negative below the bound) is preserved
            assertQuery("SELECT * FROM tmax WHERE dateadd('h', 1250000000, dateadd('h', 1250000000, ts)) < '2022-06-01'")
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .withPlanNotContaining("Interval forward scan")
                    .returns("""
                            price\tts
                            2.0\t9999-12-31T23:59:59.999999Z
                            """);
        });
    }

    @Test
    public void testDateAddDayExact() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE dateadd('d', 1, timestamp) >= '2022-01-04'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testDateAddDayLessThanExact() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // micros are capped at 9999-12-31, so a one-day shift cannot reach the overflow region:
            // the open-upper comparison inverts exactly and drops the residual filter
            assertQuery("SELECT * FROM trades WHERE dateadd('d', 1, timestamp) < '2022-01-04'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            100.0\t2022-01-01T12:00:00.000000Z
                            150.0\t2022-01-02T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testDateAddMonthRuntimeSuperset() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 1_643_846_400_000_000L); // 2022-02-03T00:00:00Z
            // SUPERSET + runtime bound: the inverter prunes (widened interval) but the predicate
            // stays a residual filter, so the excluded Jan rows prove the filter is retained
            assertQuery("SELECT * FROM trades WHERE dateadd('M', 1, timestamp) >= $1")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testDateAddMonthSuperset() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (price DOUBLE, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY;");
            execute("INSERT INTO t VALUES " +
                    "(10, '2022-02-15T00:00:00.000000Z')," +
                    "(20, '2022-02-28T00:00:00.000000Z')," +
                    "(30, '2022-03-01T00:00:00.000000Z')," +
                    "(40, '2022-03-15T00:00:00.000000Z');");
            assertQuery("SELECT * FROM t WHERE dateadd('M', 1, timestamp) >= '2022-03-30'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("""
                            price\ttimestamp
                            30.0\t2022-03-01T00:00:00.000000Z
                            40.0\t2022-03-15T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testDateAddTimezoneFixedOffsetBoundaryExact() throws Exception {
        assertMemoryLeak(() -> {
            // Nanosecond boundary: ts = '1970-01-01T00:12:43.145224192Z' (763_145_224_192L) shifted
            // by -106749d then -3d hits Long.MIN_VALUE (SQL NULL) and must not satisfy <=, < or IN.
            execute("CREATE TABLE t_ns (id INT, ts TIMESTAMP_NS, ts2 TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY;");
            execute("""
                    INSERT INTO t_ns VALUES
                        (1, '1970-01-01T00:12:43.145224191Z', '1970-01-01T00:12:43.145224191Z'),
                        (2, '1970-01-01T00:12:43.145224192Z', '1970-01-01T00:12:43.145224192Z'),
                        (3, '1970-01-01T00:12:43.145224193Z', '1970-01-01T00:12:43.145224193Z')
                    """);
            final String expectedNsRow3 = """
                    id\tts
                    3\t1970-01-01T00:12:43.145224193Z
                    """;
            for (String tz : new String[]{"UTC", "Etc/UTC", "-05:00", "+05:00"}) {
                final String sql = "SELECT id, ts FROM t_ns WHERE dateadd('d', -3, dateadd('d', -106749, ts), '" + tz + "') <= -9000000000000000000L::TIMESTAMP_NS";
                assertSqlCursors(
                        "SELECT id, ts FROM t_ns WHERE dateadd('d', -3, dateadd('d', -106749, ts2), '" + tz + "') <= -9000000000000000000L::TIMESTAMP_NS",
                        sql
                );
                assertQuery(sql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_ns")
                        .withPlanNotContaining("filter:")
                        .returns(expectedNsRow3);
            }
            assertQuery("SELECT id, ts FROM t_ns WHERE dateadd('d', -3, dateadd('d', -106749, ts), 'UTC') < -9000000000000000000L::TIMESTAMP_NS")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_ns")
                    .withPlanNotContaining("filter:")
                    .returns(expectedNsRow3);
            assertQuery("SELECT id, ts FROM t_ns WHERE timestamp_floor('1d', dateadd('d', -3, dateadd('d', -106749, ts), 'UTC'), '1969-01-01T00:00:00.000000000Z') IN '1969-01-01'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_ns")
                    .withPlanNotContaining("filter:")
                    .returns(expectedNsRow3);
            // Direct TIMESTAMP_NS with a positive fixed offset and negative stride cancels identically
            // and keeps filter-free pruning; an overflowing stride declines safely.
            assertQuery("SELECT id, ts FROM t_ns WHERE dateadd('d', -3, ts, '+05:00') <= '2025-01-05T00:00:00.000000000Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_ns")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            id\tts
                            1\t1970-01-01T00:12:43.145224191Z
                            2\t1970-01-01T00:12:43.145224192Z
                            3\t1970-01-01T00:12:43.145224193Z
                            """);
            // 2_000_000_000 * WEEK_NANOS wraps signed 64-bit to -8_349_145_356_428_115_968, so all 3 rows <= 2025.
            assertSqlCursors(
                    "SELECT id, ts FROM t_ns WHERE dateadd('w', 2000000000, ts2, 'UTC') <= '2025-01-05T00:00:00.000000000Z'",
                    "SELECT id, ts FROM t_ns WHERE dateadd('w', 2000000000, ts, 'UTC') <= '2025-01-05T00:00:00.000000000Z'"
            );
            assertQuery("SELECT id, ts FROM t_ns WHERE dateadd('w', 2000000000, ts, 'UTC') <= '2025-01-05T00:00:00.000000000Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .returns("""
                            id\tts
                            1\t1970-01-01T00:12:43.145224191Z
                            2\t1970-01-01T00:12:43.145224192Z
                            3\t1970-01-01T00:12:43.145224193Z
                            """);

            // Microsecond equivalent: ts = '1970-01-01T19:59:05.224192Z' shifted by -106751989d
            // then -3d hits Long.MIN_VALUE (SQL NULL).
            execute("CREATE TABLE t_us (id INT, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY;");
            execute("""
                    INSERT INTO t_us VALUES
                        (1, '1970-01-01T19:59:05.224191Z', '1970-01-01T19:59:05.224191Z'),
                        (2, '1970-01-01T19:59:05.224192Z', '1970-01-01T19:59:05.224192Z'),
                        (3, '1970-01-01T19:59:05.224193Z', '1970-01-01T19:59:05.224193Z')
                    """);
            final String expectedUsRow3 = """
                    id\tts
                    3\t1970-01-01T19:59:05.224193Z
                    """;
            for (String tz : new String[]{"UTC", "-05:00", "+05:00"}) {
                final String sql = "SELECT id, ts FROM t_us WHERE dateadd('d', -3, dateadd('d', -106751989, ts), '" + tz + "') <= -9000000000000000000L::TIMESTAMP";
                assertSqlCursors(
                        "SELECT id, ts FROM t_us WHERE dateadd('d', -3, dateadd('d', -106751989, ts2), '" + tz + "') <= -9000000000000000000L::TIMESTAMP",
                        sql
                );
                assertQuery(sql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_us")
                        .withPlanNotContaining("filter:")
                        .returns(expectedUsRow3);
            }
            // Direct microsecond column with a small positive shift stays exact for fixed offsets;
            // sub-microsecond 'n' stride and calendar 'M' stay filtered.
            assertQuery("SELECT id, ts FROM t_us WHERE dateadd('d', 1, ts, 'UTC') <= '1970-01-03T00:00:00.000000Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_us")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            id\tts
                            1\t1970-01-01T19:59:05.224191Z
                            2\t1970-01-01T19:59:05.224192Z
                            3\t1970-01-01T19:59:05.224193Z
                            """);
            assertQuery("SELECT id, ts FROM t_us WHERE dateadd('n', 500, ts, 'UTC') >= '1970-01-01T19:59:05.224192Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .returns("""
                            id\tts
                            2\t1970-01-01T19:59:05.224192Z
                            3\t1970-01-01T19:59:05.224193Z
                            """);
            assertQuery("SELECT id, ts FROM t_us WHERE dateadd('M', 1, ts, 'UTC') >= '1970-02-01T19:59:05.224192Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .returns("""
                            id\tts
                            2\t1970-01-01T19:59:05.224192Z
                            3\t1970-01-01T19:59:05.224193Z
                            """);
        });
    }

    @Test
    public void testDateAddTimezoneNamedZoneUpperOverflowBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Named non-DST negative-tail zones whose historic LMT differs from their tail offset:
            //    America/Phoenix wraps rows into year 2262 and shifts the NULL point;
            //    America/Costa_Rica keeps 00:00:00Z in 1677. Normal direct queries stay exact.
            execute("CREATE TABLE t_lmt (id INT, ts TIMESTAMP_NS, ts2 TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY;");
            execute("""
                    INSERT INTO t_lmt VALUES
                        (1, '1970-01-01T00:00:00.000000000Z', '1970-01-01T00:00:00.000000000Z'),
                        (2, '1970-01-01T00:12:43.145224192Z', '1970-01-01T00:12:43.145224192Z'),
                        (3, '1970-01-01T00:12:43.145224193Z', '1970-01-01T00:12:43.145224193Z'),
                        (4, '1970-01-01T00:30:00.000000000Z', '1970-01-01T00:30:00.000000000Z'),
                        (5, '1970-01-01T00:41:01.145224192Z', '1970-01-01T00:41:01.145224192Z'),
                        (6, '1970-01-01T01:00:00.000000000Z', '1970-01-01T01:00:00.000000000Z')
                    """);
            final String phoenixSql = "SELECT id, ts FROM t_lmt WHERE dateadd('d', -3, dateadd('d', -106749, ts), 'America/Phoenix') <= -9000000000000000000L::TIMESTAMP_NS";
            assertSqlCursors(
                    "SELECT id, ts FROM t_lmt WHERE dateadd('d', -3, dateadd('d', -106749, ts2), 'America/Phoenix') <= -9000000000000000000L::TIMESTAMP_NS",
                    phoenixSql
            );
            assertQuery(phoenixSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_lmt")
                    .withPlanContaining("filter:")
                    .returns("""
                            id\tts
                            6\t1970-01-01T01:00:00.000000000Z
                            """);

            final String costaRicaSql = "SELECT id, ts FROM t_lmt WHERE dateadd('d', -3, dateadd('d', -106749, ts), 'America/Costa_Rica') <= -9000000000000000000L::TIMESTAMP_NS";
            assertSqlCursors(
                    "SELECT id, ts FROM t_lmt WHERE dateadd('d', -3, dateadd('d', -106749, ts2), 'America/Costa_Rica') <= -9000000000000000000L::TIMESTAMP_NS",
                    costaRicaSql
            );
            assertQuery(costaRicaSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_lmt")
                    .withPlanContaining("filter:")
                    .returns("""
                            id\tts
                            1\t1970-01-01T00:00:00.000000000Z
                            2\t1970-01-01T00:12:43.145224192Z
                            3\t1970-01-01T00:12:43.145224193Z
                            4\t1970-01-01T00:30:00.000000000Z
                            5\t1970-01-01T00:41:01.145224192Z
                            6\t1970-01-01T01:00:00.000000000Z
                            """);

            assertQuery("SELECT id, ts FROM t_lmt WHERE dateadd('d', -3, ts, 'America/Phoenix') <= '2025-01-05T00:00:00.000000000Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_lmt")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            id\tts
                            1\t1970-01-01T00:00:00.000000000Z
                            2\t1970-01-01T00:12:43.145224192Z
                            3\t1970-01-01T00:12:43.145224193Z
                            4\t1970-01-01T00:30:00.000000000Z
                            5\t1970-01-01T00:41:01.145224192Z
                            6\t1970-01-01T01:00:00.000000000Z
                            """);
            assertQuery("SELECT id, ts FROM t_lmt WHERE dateadd('h', 0, ts, 'America/Phoenix') <= '2025-01-05T00:00:00.000000000Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_lmt")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            id\tts
                            1\t1970-01-01T00:00:00.000000000Z
                            2\t1970-01-01T00:12:43.145224192Z
                            3\t1970-01-01T00:12:43.145224193Z
                            4\t1970-01-01T00:30:00.000000000Z
                            5\t1970-01-01T00:41:01.145224192Z
                            6\t1970-01-01T01:00:00.000000000Z
                            """);
            assertQuery("SELECT id, ts FROM t_lmt WHERE dateadd('d', -3, ts, 'America/Phoenix') >= '1969-12-29T00:30:00.000000000Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_lmt")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            id\tts
                            4\t1970-01-01T00:30:00.000000000Z
                            5\t1970-01-01T00:41:01.145224192Z
                            6\t1970-01-01T01:00:00.000000000Z
                            """);
            assertQuery("SELECT id, ts FROM t_lmt WHERE dateadd('s', -1, ts, 'Pacific/Kiritimati') >= '1970-01-01T00:59:59.000000000Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_lmt")
                    .withPlanContaining("filter:")
                    .returns("""
                            id\tts
                            6\t1970-01-01T01:00:00.000000000Z
                            """);

            // 2. Direct TIMESTAMP (micros) extreme positive stride: local time wraps past Long.MAX
            //    into historic LMT; Asia/Tokyo keeps 04:10:00Z above 9e18 while Pacific/Kiritimati
            //    wraps all rows negative. Both must keep the residual filter.
            execute("CREATE TABLE tu_hi (id INT, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("""
                    INSERT INTO tu_hi VALUES
                        (1, '9999-12-31T00:00:00.000000Z', '9999-12-31T00:00:00.000000Z'),
                        (2, '9999-12-31T03:50:00.000000Z', '9999-12-31T03:50:00.000000Z'),
                        (3, '9999-12-31T04:10:00.000000Z', '9999-12-31T04:10:00.000000Z'),
                        (4, '9999-12-31T05:00:00.000000Z', '9999-12-31T05:00:00.000000Z')
                    """);
            final String tokyoSql = "SELECT id, ts FROM tu_hi WHERE dateadd('d', 103819095, ts, 'Asia/Tokyo') >= 9000000000000000000L::TIMESTAMP";
            assertSqlCursors(
                    "SELECT id, ts FROM tu_hi WHERE dateadd('d', 103819095, ts2, 'Asia/Tokyo') >= 9000000000000000000L::TIMESTAMP",
                    tokyoSql
            );
            assertQuery(tokyoSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: tu_hi")
                    .withPlanContaining("filter:")
                    .returns("""
                            id\tts
                            1\t9999-12-31T00:00:00.000000Z
                            2\t9999-12-31T03:50:00.000000Z
                            3\t9999-12-31T04:10:00.000000Z
                            """);

            final String kiritimatiHiSql = "SELECT id, ts FROM tu_hi WHERE dateadd('d', 103819095, ts, 'Pacific/Kiritimati') >= 9000000000000000000L::TIMESTAMP";
            assertSqlCursors(
                    "SELECT id, ts FROM tu_hi WHERE dateadd('d', 103819095, ts2, 'Pacific/Kiritimati') >= 9000000000000000000L::TIMESTAMP",
                    kiritimatiHiSql
            );
            assertQuery(kiritimatiHiSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: tu_hi")
                    .withPlanContaining("filter:")
                    .returns("id\tts\n");

            // Benign direct microsecond positive shift stays exact; overflowing non-fixed stride
            // and calendar 'y' keep the filter.
            assertQuery("SELECT id, ts FROM tu_hi WHERE dateadd('h', 5, ts, 'Europe/London') >= '9999-12-31T09:10:00.000000Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: tu_hi")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            id\tts
                            3\t9999-12-31T04:10:00.000000Z
                            4\t9999-12-31T05:00:00.000000Z
                            """);
            assertSqlCursors(
                    "SELECT id, ts FROM tu_hi WHERE dateadd('w', 2000000000, ts2, 'Europe/London') >= '2025-01-01T00:00:00.000000Z'",
                    "SELECT id, ts FROM tu_hi WHERE dateadd('w', 2000000000, ts, 'Europe/London') >= '2025-01-01T00:00:00.000000Z'"
            );
            assertQuery("SELECT id, ts FROM tu_hi WHERE dateadd('w', 2000000000, ts, 'Europe/London') >= '2025-01-01T00:00:00.000000Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .returns("id\tts\n");
            assertQuery("SELECT id, ts FROM tu_hi WHERE dateadd('y', -1, ts, 'Europe/London') >= '9998-12-31T04:10:00.000000Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .returns("""
                            id\tts
                            3\t9999-12-31T04:10:00.000000Z
                            4\t9999-12-31T05:00:00.000000Z
                            """);

            // 3. Zero-tail zone with positive historic LMT (Africa/Sao_Tome: tail 0, LMT +00:26:56)
            //    and finite BETWEEN near Long.MIN + k (Pacific/Kiritimati) on ts::TIMESTAMP_NS.
            execute("CREATE TABLE t_sao (id INT, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("""
                    INSERT INTO t_sao VALUES
                        (1, '2262-04-10T23:47:00.000000Z', '2262-04-10T23:47:00.000000Z'),
                        (2, '2262-04-10T23:48:00.000000Z', '2262-04-10T23:48:00.000000Z'),
                        (3, '2262-04-11T23:47:00.000000Z', '2262-04-11T23:47:00.000000Z')
                    """);
            final String saoTomeSql = "SELECT id, ts FROM t_sao WHERE dateadd('d', 1, ts::TIMESTAMP_NS, 'Africa/Sao_Tome') >= '2025-01-01T00:00:00.000000000Z'";
            assertSqlCursors(
                    "SELECT id, ts FROM t_sao WHERE dateadd('d', 1, ts2::TIMESTAMP_NS, 'Africa/Sao_Tome') >= '2025-01-01T00:00:00.000000000Z'",
                    saoTomeSql
            );
            assertQuery(saoTomeSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .returns("""
                            id\tts
                            1\t2262-04-10T23:47:00.000000Z
                            2\t2262-04-10T23:48:00.000000Z
                            """);

            final String kiritimatiBetweenSql = "SELECT id, ts FROM t_sao WHERE dateadd('d', 1, ts::TIMESTAMP_NS, 'Pacific/Kiritimati') BETWEEN -9223200000000000000L::TIMESTAMP_NS AND -9223190000000000000L::TIMESTAMP_NS";
            assertSqlCursors(
                    "SELECT id, ts FROM t_sao WHERE dateadd('d', 1, ts2::TIMESTAMP_NS, 'Pacific/Kiritimati') BETWEEN -9223200000000000000L::TIMESTAMP_NS AND -9223190000000000000L::TIMESTAMP_NS",
                    kiritimatiBetweenSql
            );
            assertQuery(kiritimatiBetweenSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .returns("""
                            id\tts
                            3\t2262-04-11T23:47:00.000000Z
                            """);
        });
    }

    @Test
    public void testDateAddTimezoneNonPositiveAndCalendarWrapBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Positive-tail zones with negative historic firstWall (Pacific/Kiritimati, Asia/Manila,
            //    Europe/London): even with stride <= 0 or calendar units, timestamp + offset wraps past
            //    Long.MAX_VALUE and subtracting firstWall pushes the output past Long.MIN_VALUE + zoneMaxPos.
            execute("CREATE TABLE t_hi (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("INSERT INTO t_hi VALUES ('9999-12-31T23:59:59.999999Z', '9999-12-31T23:59:59.999999Z');");
            final String expectedHi = """
                    ts
                    9999-12-31T23:59:59.999999Z
                    """;
            final String[] microWrapPredicates = {
                    // Fixed stride <= 0 wrapping via x + offset into negative firstWall
                    "dateadd('h', -1, dateadd('d', 103_819_094, {c}), 'Pacific/Kiritimati') BETWEEN (-9_223_371_972_054_775_808L)::timestamp AND '2024-01-01'",
                    "dateadd('h', 0, dateadd('d', 103_819_094, {c}), 'Pacific/Kiritimati') BETWEEN (-9_223_371_972_054_775_808L)::timestamp AND '2024-01-01'",
                    "dateadd('h', 0, dateadd('d', 103_819_094, {c}), 'Asia/Manila') BETWEEN (-9_223_372_000_000_000_000L)::timestamp AND '2024-01-01'",
                    // Calendar stride == 0 wrapping via x + offset into negative firstWall
                    "dateadd('y', 0, dateadd('d', 103_819_094, {c}), 'Pacific/Kiritimati') BETWEEN (-9_223_371_972_054_775_808L)::timestamp AND '2024-01-01'",
                    // Calendar stride > 0 with finite lo near Long.MIN_VALUE + stride
                    "dateadd('y', 1, dateadd('d', 103_819_094, {c}), 'Pacific/Kiritimati') BETWEEN (-9_223_340_497_254_775_808L)::timestamp AND '2024-01-01'",
                    "dateadd('M', 1, dateadd('d', 103_819_094, {c}), 'Pacific/Kiritimati') BETWEEN (-9_223_369_315_254_775_808L)::timestamp AND '2024-01-01'"
            };
            for (String predicate : microWrapPredicates) {
                final String sql = "SELECT ts FROM t_hi WHERE " + predicate.replace("{c}", "ts");
                assertSqlCursors("SELECT ts FROM t_hi WHERE " + predicate.replace("{c}", "ts2"), sql);
                assertQuery(sql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Frame forward scan on: t_hi")
                        .withPlanContaining("filter:")
                        .returns(expectedHi);
            }
            // Negative calendar stride clamps underflow to NULL rather than shifting Long.MIN_VALUE by -firstWall.
            final String manilaMicroNegSql = "SELECT ts FROM t_hi WHERE dateadd('y', -1, dateadd('d', 103_819_094, ts), 'Asia/Manila') BETWEEN (-9_223_371_993_654_775_808L)::timestamp AND '2024-01-01'";
            assertSqlCursors(
                    "SELECT ts FROM t_hi WHERE dateadd('y', -1, dateadd('d', 103_819_094, ts2), 'Asia/Manila') BETWEEN (-9_223_371_993_654_775_808L)::timestamp AND '2024-01-01'",
                    manilaMicroNegSql
            );
            assertQuery(manilaMicroNegSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Frame forward scan on: t_hi")
                    .withPlanContaining("filter:")
                    .returns("ts\n");

            // Runtime bind variable exercises TimestampMonotonicInverter on the same non-positive wrap.
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, -9_223_371_972_054_775_808L);
            assertQuery("SELECT ts FROM t_hi WHERE dateadd('h', -1, dateadd('d', 103_819_094, ts), 'Pacific/Kiritimati') BETWEEN $1 AND '2024-01-01'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .returns(expectedHi);

            // Europe/London in April 2262 (BST +1h, firstWall -75s) wraps via ts::TIMESTAMP_NS with stride 0.
            execute("CREATE TABLE t_cast (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("INSERT INTO t_cast VALUES ('2262-04-11T23:47:16.000000Z', '2262-04-11T23:47:16.000000Z');");
            final String londonCastSql = "SELECT ts FROM t_cast WHERE dateadd('s', 0, ts::TIMESTAMP_NS, 'Europe/London') BETWEEN (-9_223_368_426_854_775_808L)::timestamp_ns AND '2024-01-01'";
            assertSqlCursors(
                    "SELECT ts FROM t_cast WHERE dateadd('s', 0, ts2::TIMESTAMP_NS, 'Europe/London') BETWEEN (-9_223_368_426_854_775_808L)::timestamp_ns AND '2024-01-01'",
                    londonCastSql
            );
            assertQuery(londonCastSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Frame forward scan on: t_cast")
                    .withPlanContaining("filter:")
                    .returns("""
                            ts
                            2262-04-11T23:47:16.000000Z
                            """);

            // 2. Direct TIMESTAMP_NS calendar underflow (negative stride clamping to NULL rather than
            //    wrapping via -firstWall, plus positive stride and_offset pushdown).
            execute("CREATE TABLE t_ns_cal (ts TIMESTAMP_NS, ts2 TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("""
                    INSERT INTO t_ns_cal VALUES
                        ('1970-09-21T12:00:00.000000000Z', '1970-09-21T12:00:00.000000000Z'),
                        ('2024-01-01T00:00:00.000000000Z', '2024-01-01T00:00:00.000000000Z'),
                        ('2261-12-31T23:59:59.999999999Z', '2261-12-31T23:59:59.999999999Z')
                    """);
            final String[][] nsNegativeCalendarCases = {
                    {
                            "dateadd('y', -350, {c}, 'Asia/Tokyo') >= '1900-01-01'",
                            "ts\n2261-12-31T23:59:59.999999999Z\n"
                    },
                    {
                            "dateadd('y', -350, {c}, 'Asia/Tokyo') BETWEEN '1900-01-01' AND (9_223_372_036_854_775_806L)::timestamp_ns",
                            "ts\n2261-12-31T23:59:59.999999999Z\n"
                    },
                    {
                            "dateadd('y', -350, {c}, 'America/New_York') BETWEEN '1677-09-21T03:00:00.000000000Z' AND '1900-01-01'",
                            "ts\n"
                    },
                    {
                            "dateadd('y', -293, {c}, 'America/Sitka') >= '1960-01-01'",
                            "ts\n2261-12-31T23:59:59.999999999Z\n"
                    },
                    // Multi-wrap positive -stride on hi/lo (> 584y span) declines cleanly for both TZ and 3-arg forms
                    {
                            "dateadd('y', -585, {c}, 'America/New_York') BETWEEN '2000-01-01' AND '2020-01-01'",
                            "ts\n"
                    },
                    {
                            "dateadd('y', -585, {c}) BETWEEN '2000-01-01' AND '2020-01-01'",
                            "ts\n"
                    },
                    // Calendar lo within margin of Long.MIN_VALUE after subtracting stride + 1 unit declines for finite hi
                    {
                            "dateadd('y', 1, {c}, 'America/New_York') BETWEEN '1679-09-22T00:00:00.000000000Z' AND '2024-01-01'",
                            "ts\n1970-09-21T12:00:00.000000000Z\n"
                    }
            };
            for (String[] tc : nsNegativeCalendarCases) {
                final String sql = "SELECT ts FROM t_ns_cal WHERE " + tc[0].replace("{c}", "ts");
                assertSqlCursors("SELECT ts FROM t_ns_cal WHERE " + tc[0].replace("{c}", "ts2"), sql);
                assertQuery(sql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Frame forward scan on: t_ns_cal")
                        .withPlanContaining("filter:")
                        .returns(tc[1]);
            }

            // Open-upper calendar query whose inverted lo sits within margin of Long.MIN_VALUE clamps lo to MIN
            // and still scans every matching row.
            final String openUpperNearMin = "SELECT ts FROM t_ns_cal WHERE dateadd('y', 1, ts, 'America/New_York') >= '1679-09-22T00:00:00.000000000Z'";
            assertSqlCursors(
                    "SELECT ts FROM t_ns_cal WHERE dateadd('y', 1, ts2, 'America/New_York') >= '1679-09-22T00:00:00.000000000Z'",
                    openUpperNearMin
            );
            assertQuery(openUpperNearMin)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .returns("""
                            ts
                            1970-09-21T12:00:00.000000000Z
                            2024-01-01T00:00:00.000000000Z
                            """);

            // Subquery and_offset pushdown for 3-arg calendar dateadd must decline when applyOffset clamps to LONG_NULL
            // or multi-wraps, instead of dropping legal 2261-12-31 rows.
            final String andOffsetWrapSql = "SELECT count() FROM (SELECT dateadd('y', 1, ts) tt FROM t_ns_cal) WHERE tt IN '1678-06'";
            assertSqlCursors(
                    "SELECT count() FROM (SELECT dateadd('y', 1, ts2) tt FROM t_ns_cal) WHERE tt IN '1678-06'",
                    andOffsetWrapSql
            );
            assertQuery(andOffsetWrapSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Frame forward scan on: t_ns_cal")
                    .returns("count\n1\n");

            final String andOffsetMultiWrapSql = "SELECT count() FROM (SELECT dateadd('y', -585, ts) tt FROM t_ns_cal) WHERE tt IN '2020-01'";
            assertSqlCursors(
                    "SELECT count() FROM (SELECT dateadd('y', -585, ts2) tt FROM t_ns_cal) WHERE tt IN '2020-01'",
                    andOffsetMultiWrapSql
            );
            assertQuery(andOffsetMultiWrapSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Frame forward scan on: t_ns_cal")
                    .returns("count\n0\n");

            // Nested calendar queries exercising minTimestamp < Long.MIN_VALUE + margin and minShifted < Long.MIN_VALUE + margin
            final String nestedLowMinSql = "SELECT ts FROM t_ns_cal WHERE dateadd('y', 1, dateadd('d', -106_751, ts), 'America/New_York') >= '1970-01-01'";
            assertSqlCursors(
                    "SELECT ts FROM t_ns_cal WHERE dateadd('y', 1, dateadd('d', -106_751, ts2), 'America/New_York') >= '1970-01-01'",
                    nestedLowMinSql
            );
            assertQuery(nestedLowMinSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .returns("""
                            ts
                            2261-12-31T23:59:59.999999999Z
                            """);

            final String minShiftedClampSql = "SELECT ts FROM t_ns_cal WHERE dateadd('M', -3_507, dateadd('d', -9, ts), 'Asia/Tokyo') >= '1900-01-01'";
            assertSqlCursors(
                    "SELECT ts FROM t_ns_cal WHERE dateadd('M', -3_507, dateadd('d', -9, ts2), 'Asia/Tokyo') >= '1900-01-01'",
                    minShiftedClampSql
            );
            assertQuery(minShiftedClampSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Frame forward scan on: t_ns_cal")
                    .withPlanContaining("filter:")
                    .returns("""
                            ts
                            2261-12-31T23:59:59.999999999Z
                            """);

            final String minShiftedNearMinSql = "SELECT ts FROM t_ns_cal WHERE dateadd('M', -3_507, dateadd('d', -8, ts), 'Asia/Tokyo') >= '1900-01-01'";
            assertSqlCursors(
                    "SELECT ts FROM t_ns_cal WHERE dateadd('M', -3_507, dateadd('d', -8, ts2), 'Asia/Tokyo') >= '1900-01-01'",
                    minShiftedNearMinSql
            );
            assertQuery(minShiftedNearMinSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Frame forward scan on: t_ns_cal")
                    .withPlanContaining("filter:")
                    .returns("""
                            ts
                            2261-12-31T23:59:59.999999999Z
                            """);

            // 3. Calendar and fixed-unit bound-widening overflow/underflow guards on both lo and hi.
            final String allNsRows = """
                    ts
                    1970-09-21T12:00:00.000000000Z
                    2024-01-01T00:00:00.000000000Z
                    2261-12-31T23:59:59.999999999Z
                    """;
            final String[][] boundOverflowCases = {
                    // 3-arg calendar lo: m = add(lo, -1) in range, w = add(m, -1) underflows to LONG_NULL
                    {
                            "dateadd('y', 1, {c}) BETWEEN '1679-01-01' AND '2025-01-01'",
                            """
                                    ts
                                    1970-09-21T12:00:00.000000000Z
                                    2024-01-01T00:00:00.000000000Z
                                    """
                    },
                    // 3-arg calendar hi: m = add(hi, +1) overflows directly
                    {
                            "dateadd('y', -1, {c}) <= '2262-01-01'",
                            allNsRows
                    },
                    // 3-arg calendar hi: m = add(hi, +1) in range, w = add(m, +1) overflows
                    {
                            "dateadd('y', -1, {c}) <= '2261-01-01'",
                            allNsRows
                    },
                    // 4-arg calendar hi: w = add(hi, +1) in range, c = add(w, +1) overflows
                    {
                            "dateadd('y', -1, {c}, 'America/New_York') BETWEEN '2024-01-01' AND '2261-01-01'",
                            """
                                    ts
                                    2261-12-31T23:59:59.999999999Z
                                    """
                    },
                    // 4-arg fixed lo and hi: addOverflows on non-calendar SUPERSET widening
                    {
                            "dateadd('d', -100, {c}, 'America/New_York') >= '2262-02-01'",
                            "ts\n"
                    },
                    {
                            "dateadd('d', -100, {c}, 'America/New_York') BETWEEN '2024-01-01' AND '2262-02-01'",
                            """
                                    ts
                                    2261-12-31T23:59:59.999999999Z
                                    """
                    }
            };
            for (String[] tc : boundOverflowCases) {
                final String sql = "SELECT ts FROM t_ns_cal WHERE " + tc[0].replace("{c}", "ts");
                assertSqlCursors("SELECT ts FROM t_ns_cal WHERE " + tc[0].replace("{c}", "ts2"), sql);
                assertQuery(sql)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Frame forward scan on: t_ns_cal")
                        .withPlanContaining("filter:")
                        .returns(tc[1]);
            }

            // Positive fixed timezone shift with canOverflow == true declines on open-upper bound.
            final String posFixedOverflowSql = "SELECT ts FROM t_hi WHERE dateadd('h', 1, dateadd('d', 103_819_094, ts), 'Pacific/Kiritimati') >= '2024-01-01'";
            assertSqlCursors(
                    "SELECT ts FROM t_hi WHERE dateadd('h', 1, dateadd('d', 103_819_094, ts2), 'Pacific/Kiritimati') >= '2024-01-01'",
                    posFixedOverflowSql
            );
            assertQuery(posFixedOverflowSql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Frame forward scan on: t_hi")
                    .withPlanContaining("filter:")
                    .returns("ts\n");

            // 4. Plan-preservation checks: normal fixed shifts (including DST SUPERSET and non-calendar /
            //    non-positive-calendar lo clamping near Long.MIN_VALUE), normal calendar queries, and
            //    safe subquery and_offset shapes keep Interval forward scan.
            assertQuery("SELECT ts FROM t_hi WHERE dateadd('h', -1, ts, 'Pacific/Kiritimati') BETWEEN '2024-01-01' AND '2024-06-01'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_hi")
                    .withPlanNotContaining("filter:")
                    .returns("ts\n");
            assertQuery("SELECT ts FROM t_hi WHERE dateadd('h', 1, ts, 'America/New_York') BETWEEN '2024-03-01' AND '2024-04-01'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_hi")
                    .withPlanContaining("filter:")
                    .returns("ts\n");
            assertQuery("SELECT ts FROM t_hi WHERE dateadd('h', 1, ts, 'America/New_York') BETWEEN (-9_223_371_900_000_000_000L)::timestamp AND '2024-01-01'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_hi")
                    .withPlanContaining("filter:")
                    .returns("ts\n");
            assertQuery("SELECT ts FROM t_hi WHERE dateadd('M', 0, ts, 'America/New_York') BETWEEN (-9_223_369_272_054_775_808L)::timestamp AND '2024-01-01'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_hi")
                    .withPlanContaining("filter:")
                    .returns("ts\n");
            assertQuery("SELECT ts FROM t_ns_cal WHERE dateadd('y', 1, ts) BETWEEN '2024-01-01' AND '2026-01-01'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_ns_cal")
                    .returns("""
                            ts
                            2024-01-01T00:00:00.000000000Z
                            """);
            assertQuery("SELECT ts FROM t_ns_cal WHERE dateadd('y', 1, ts, 'America/New_York') BETWEEN '2024-01-01' AND '2026-01-01'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_ns_cal")
                    .returns("""
                            ts
                            2024-01-01T00:00:00.000000000Z
                            """);
            assertQuery("SELECT ts FROM t_ns_cal WHERE dateadd('y', -350, ts, 'Asia/Tokyo') BETWEEN '1800-01-01' AND '1950-01-01'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Frame forward scan on: t_ns_cal")
                    .returns("""
                            ts
                            2261-12-31T23:59:59.999999999Z
                            """);
            assertQuery("SELECT ts FROM t_ns_cal WHERE dateadd('y', -350, ts, 'Asia/Tokyo') BETWEEN '1800-01-01' AND '1910-01-01'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: t_ns_cal")
                    .returns("ts\n");
            assertQuery("SELECT count() FROM (SELECT dateadd('y', 1, ts) tt FROM t_ns_cal) WHERE tt IN '2025-01'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: t_ns_cal")
                    .returns("count\n1\n");
            assertQuery("SELECT count() FROM (SELECT dateadd('y', -1, ts) tt FROM t_ns_cal) WHERE tt IN '2023-01'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: t_ns_cal")
                    .returns("count\n1\n");
            assertQuery("SELECT count() FROM (SELECT dateadd('y', 1, ts) tt FROM t_ns_cal) WHERE tt >= '1678-09-22'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: t_ns_cal")
                    .returns("count\n2\n");
        });
    }

    @Test
    public void testDateAddTimezoneSpringForwardSuperset() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tz (price DOUBLE, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY;");
            // adding 2h in local time across the 2022-03-27T01:00Z spring-forward shifts the rows by
            // different amounts; the constant-shift inverse is invalid, so it must stay SUPERSET
            execute("INSERT INTO tz VALUES " +
                    "(1, '2022-03-27T00:00:00.000000Z')," +
                    "(2, '2022-03-27T03:00:00.000000Z');");
            assertQuery("SELECT * FROM tz WHERE dateadd('h', 2, timestamp, 'Europe/London') >= '2022-03-27T02:00:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            2.0\t2022-03-27T03:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testDateAddTimezoneSummerExact() throws Exception {
        assertMemoryLeak(() -> {
            createTzSummer();
            // BST is +1h on both ends and July is far from any transition, so dateadd reduces to a
            // constant shift and inverts exactly: the filter is dropped
            assertQuery("SELECT * FROM tz WHERE dateadd('h', 5, timestamp, 'Europe/London') >= '2022-07-15T18:00:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: tz")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            3.0\t2022-07-15T20:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testDateAddTimezoneWinterExact() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // January is far from any London transition (offset 0), so the inverse is exact
            assertQuery("SELECT * FROM trades WHERE dateadd('h', 5, timestamp, 'Europe/London') >= '2022-01-03T17:00:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testDateAddYearNegativeStrideNanoOverflow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE yn (price DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("INSERT INTO yn VALUES " +
                    "(1, '2024-06-15T12:00:00.000000000Z')," +
                    "(2, '2260-06-15T12:00:00.000000000Z');");
            // dateadd('y',-5,bound) of '2260' rounds the inverse up past the nano domain max (~2262);
            // the wrapped SUPERSET interval must not prune, so it falls back to a row filter
            assertQuery("SELECT * FROM yn WHERE dateadd('y', -5, ts) <= '2260-01-01'")
                    .timestamp("ts")
                    .withPlanContaining("Frame forward scan on: yn")
                    .returns("""
                            price\tts
                            1.0\t2024-06-15T12:00:00.000000000Z
                            2.0\t2260-06-15T12:00:00.000000000Z
                            """);
        });
    }

    @Test
    public void testDateAddYearSuperset() throws Exception {
        assertMemoryLeak(() -> {
            createYears();
            // calendar add clamps day-of-month, so the year inverse stays SUPERSET (filter kept)
            assertQuery("SELECT * FROM y WHERE dateadd('y', 1, timestamp) >= '2023-01-03'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: y")
                    .returns("""
                            price\ttimestamp
                            2.0\t2022-06-01T00:00:00.000000Z
                            3.0\t2023-06-01T00:00:00.000000Z
                            4.0\t2024-06-01T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testDateTruncDayBetween() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) BETWEEN '2022-01-02' AND '2022-01-03'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            150.0\t2022-01-02T12:00:00.000000Z
                            200.0\t2022-01-03T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testDateTruncDayBoundAtDomainMaxStrict() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tn (price DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY;");
            execute("INSERT INTO tn VALUES " +
                    "(1, '2024-06-15T12:00:00.000000000Z')," +
                    "(2, '2261-12-31T08:00:00.000000000Z');");
            // a strict bound at the exact nano domain max matches nothing; the strictness +1 must not
            // wrap to the open-lower sentinel and turn the predicate into a full-range scan
            assertQuery("SELECT * FROM tn WHERE date_trunc('day', ts) > 9223372036854775807")
                    .timestamp("ts")
                    .returns("price\tts\n");
        });
    }

    @Test
    public void testDateTruncDayEquals() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) = '2022-01-03'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testDateTruncDayIn() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) IN '2022-01-03'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testDateTruncDayInMonth() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // 'IN <partial date>' is interval membership: a whole month, not a single point
            assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) IN '2022-01'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            100.0\t2022-01-01T12:00:00.000000Z
                            150.0\t2022-01-02T12:00:00.000000Z
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testDateTruncDayLower() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) >= '2022-01-03'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testDateTruncDayNanoNearMaxOverflow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tn (price DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY;");
            execute("INSERT INTO tn VALUES " +
                    "(1, '2024-06-15T12:00:00.000000000Z')," +
                    "(2, '2261-12-31T08:00:00.000000000Z');");
            // the '2262-04-11' bound sits within one day of the nano domain max (2262-04-11T23:47:16Z),
            // so rounding it up to the next day overflows; both rows satisfy the predicate, so a
            // wrapped interval must not drop them
            assertQuery("SELECT * FROM tn WHERE date_trunc('day', ts) <= '2262-04-11'")
                    .timestamp("ts")
                    .withPlanContaining("Frame forward scan on: tn")
                    .returns("""
                            price\tts
                            1.0\t2024-06-15T12:00:00.000000000Z
                            2.0\t2261-12-31T08:00:00.000000000Z
                            """);
        });
    }

    @Test
    public void testDateTruncDayOverflowLower() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // a bound a hair below the type maximum overflows the floor inverse; it must fall
            // back to a row filter rather than prune with a wrapped interval
            assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) >= 9223372036854775806")
                    .timestamp("timestamp")
                    .withPlanContaining("Frame forward scan on: trades")
                    .returns("price\ttimestamp\n");
        });
    }

    @Test
    public void testDateTruncDayOverflowUpper() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // the predicate is true for every row; a wrapped inverse must not silently drop them
            assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) < 9223372036854775806")
                    .timestamp("timestamp")
                    .withPlanContaining("Frame forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            100.0\t2022-01-01T12:00:00.000000Z
                            150.0\t2022-01-02T12:00:00.000000Z
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testDateTruncMonthOverflowUpper() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE date_trunc('month', timestamp) < 9223372036854775806")
                    .timestamp("timestamp")
                    .withPlanContaining("Frame forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            100.0\t2022-01-01T12:00:00.000000Z
                            150.0\t2022-01-02T12:00:00.000000Z
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testDateTruncDayUpper() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) < '2022-01-03'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            100.0\t2022-01-01T12:00:00.000000Z
                            150.0\t2022-01-02T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testDateTruncHourInDay() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // the IN-string spans a whole day, wider than the hour buckets it floors to
            assertQuery("SELECT * FROM trades WHERE date_trunc('hour', timestamp) IN '2022-01-03'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testDateTruncHourNonAligned() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE date_trunc('hour', timestamp) >= '2022-01-03T12:30:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testEqualsNonAlignedEmpty() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) = '2022-01-03T12:00:00.000000Z'")
                    .timestamp("timestamp")
                    .returns("price\ttimestamp\n");
        });
    }

    @Test
    public void testExactInversionDropsFilter() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // an EXACT inversion captures the predicate fully, so no residual row filter remains
            assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) = '2022-01-03'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFloorMicrosecondBoundary() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // flooring to the column's own resolution is the identity, so the boundary row must match
            assertQuery("SELECT * FROM trades WHERE timestamp_floor('U', timestamp) = '2022-01-03T12:00:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFloorNanoStrideOnMicroPost2262Fallback() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01T12:00:00.000000Z"));
            try {
                sqlExecutionContext.initNow();
                execute("CREATE TABLE t (id INT, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR;");
                // Row 2 holds legal microsecond timestamp 2608-07-21T23:34:33.709552Z, whose
                // ts * 1000L signed 64-bit product wraps into 2024-01-01T00:00:00.000000384Z.
                execute("""
                        INSERT INTO t VALUES
                            (1, '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z'),
                            (2, 20_150_811_273_709_552L::TIMESTAMP, 20_150_811_273_709_552L::TIMESTAMP)""");

                final String bothRows = """
                        id\tts
                        1\t2024-01-01T00:00:00.000000Z
                        2\t2608-07-21T23:34:33.709552Z
                        """;
                final String row1Only = """
                        id\tts
                        1\t2024-01-01T00:00:00.000000Z
                        """;

                // 1000n on microsecond columns must not trip the bucketWidth > 1 assertion.
                assertQuery("SELECT id, timestamp_floor('1000n', ts) AS floored FROM t")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                id\tfloored
                                1\t2024-01-01T00:00:00.000000Z
                                2\t2024-01-01T00:00:00.000000Z
                                """);

                // All strided nanosecond floors on microsecond columns must stay row filters across
                // exact, offset, fixed-offset, named-zone, and superset (non-multiple-of-1000 / UTC) paths.
                final String[] predicates = {
                        "timestamp_floor('1000n', {c}) IN '[$today, $today+2d]'",
                        "timestamp_floor('2000n', {c}) IN '[$today, $today+2d]'",
                        "timestamp_floor('2000n', {c}) IN '$today'",
                        "timestamp_floor('2000n', {c}) IN '2024-01-01'",
                        "timestamp_floor('2000n', {c}) = '2024-01-01T00:00:00.000000Z'",
                        "timestamp_floor('1000n', {c}, null) IN '[$today, $today+2d]'",
                        "timestamp_floor('2000n', {c}, '1970-01-01T00:00:00.000002Z') IN '[$today, $today+2d]'",
                        "timestamp_floor('2000n', {c}, null, '00:00', '+01:00') IN '[$today, $today+2d]'",
                        "timestamp_floor('1500n', {c}, null, '00:00', '+01:00') IN '[$today, $today+2d]'",
                        "timestamp_floor_utc('2000n', {c}, null, '00:00', '+01:00') IN '[$today, $today+2d]'",
                        "timestamp_floor('2000n', {c}, null, '00:00', 'America/New_York') IN '[$yesterday, $today+2d]'",
                        "timestamp_floor('1500n', {c}, null, '00:00', 'America/New_York') IN '[$yesterday, $today+2d]'",
                        "timestamp_floor_utc('2000n', {c}, null, '00:00', 'America/New_York') IN '[$today, $today+2d]'"
                };
                for (String predicate : predicates) {
                    final String designatedSql = "SELECT id, ts FROM t WHERE " + predicate.replace("{c}", "ts");
                    final String nonDesignatedSql = "SELECT id, ts FROM t WHERE " + predicate.replace("{c}", "ts2");
                    assertSqlCursors(nonDesignatedSql, designatedSql);
                    assertQuery(designatedSql)
                            .noLeakCheck()
                            .timestamp("ts")
                            .withPlanContaining("Frame forward scan on: t")
                            .withPlanContaining("filter:")
                            .returns(bothRows);
                }

                // Non-fixed calendar strides also stay row filters across both floor factories.
                for (String calendarPred : new String[]{
                        "timestamp_floor('2M', ts) IN '[$today, $today+2d]'",
                        "timestamp_floor('2M', ts, null, '00:00', '+01:00') IN '[$today, $today+2d]'"
                }) {
                    assertQuery("SELECT id, ts FROM t WHERE " + calendarPred)
                            .noLeakCheck()
                            .timestamp("ts")
                            .withPlanContaining("Frame forward scan on: t")
                            .withPlanContaining("filter:")
                            .returns(row1Only);
                }

                // Microsecond-resolution strides and single-unit identity nanosecond floor keep exact pruning.
                for (String exactPred : new String[]{
                        "timestamp_floor('2U', ts) IN '[$today, $today+2d]'",
                        "timestamp_floor('n', ts) IN '[$today, $today+2d]'",
                        "date_trunc('nanosecond', ts) IN '[$today, $today+2d]'"
                }) {
                    assertQuery("SELECT id, ts FROM t WHERE " + exactPred)
                            .noLeakCheck()
                            .timestamp("ts")
                            .withPlanContaining("Interval forward scan on: t")
                            .withPlanNotContaining("filter:")
                            .returns(row1Only);
                }

                // Nanosecond strides on TIMESTAMP_NS columns keep exact and superset pruning.
                execute("CREATE TABLE t_ns (id INT, ts_ns TIMESTAMP_NS) TIMESTAMP(ts_ns) PARTITION BY YEAR;");
                execute("INSERT INTO t_ns VALUES (1, '2024-01-01T00:00:00.000000000Z');");
                final String nsRow = """
                        id\tts_ns
                        1\t2024-01-01T00:00:00.000000000Z
                        """;
                for (String exactNsPred : new String[]{
                        "timestamp_floor('2000n', ts_ns) IN '[$today, $today+2d]'",
                        "timestamp_floor('2000n', ts_ns, null, '00:00', '+01:00') IN '[$today, $today+2d]'"
                }) {
                    assertQuery("SELECT id, ts_ns FROM t_ns WHERE " + exactNsPred)
                            .noLeakCheck()
                            .timestamp("ts_ns")
                            .withPlanContaining("Interval forward scan on: t_ns")
                            .withPlanNotContaining("filter:")
                            .returns(nsRow);
                }
                assertQuery("SELECT id, ts_ns FROM t_ns WHERE timestamp_floor_utc('2000n', ts_ns, null, '00:00', 'America/New_York') IN '[$today, $today+2d]'")
                        .noLeakCheck()
                        .timestamp("ts_ns")
                        .withPlanContaining("Interval forward scan on: t_ns")
                        .withPlanContaining("filter:")
                        .returns(nsRow);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testFloorSubMicroStrideFallback() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // a 500ns stride is finer than the micro column resolution, so the arithmetic
            // inverse would collapse; the inverter must fall back and keep the row filter
            assertQuery("SELECT * FROM trades WHERE timestamp_floor('500n', timestamp) = '2022-01-03T12:00:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("Frame forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFloorTimezoneFixedOffsetExact() throws Exception {
        assertMemoryLeak(() -> {
            createTzSummer();
            // a fixed-offset zone is a constant shift with no DST, so the local-hour floor is exact
            assertQuery("SELECT * FROM tz WHERE timestamp_floor('1h', timestamp, null, '00:00', '+01:00') >= '2022-07-15T13:00:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: tz")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            2.0\t2022-07-15T12:30:00.000000Z
                            3.0\t2022-07-15T20:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFloorTimezoneFixedOffsetNanoNearMaxOverflow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tn (price DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY;");
            execute("INSERT INTO tn VALUES " +
                    "(1, '2024-06-15T12:00:00.000000000Z')," +
                    "(2, '2261-12-31T10:00:00.000000000Z');");
            // rounding the '2262-04-11T20:00' bound up to the next 10h bucket overflows the nano domain
            // max (2262-04-11T23:47:16Z); the EXACT floor inverse must detect the wrap and keep a
            // residual filter rather than prune with a wrapped interval that drops both matching rows
            assertQuery("SELECT * FROM tn WHERE timestamp_floor('10h', ts, null, '00:00', '+01:00') <= '2262-04-11T20:00:00.000000000Z'")
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .returns("""
                            price\tts
                            1.0\t2024-06-15T12:00:00.000000000Z
                            2.0\t2261-12-31T10:00:00.000000000Z
                            """);
        });
    }

    @Test
    public void testFloorTimezoneSpringForwardSuperset() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tz (price DOUBLE, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY;");
            // the bound's window straddles the 2022-03-27T01:00Z spring-forward, so the local floor
            // is not a constant shift here and the inversion must stay SUPERSET with the filter kept
            execute("INSERT INTO tz VALUES " +
                    "(1, '2022-03-27T00:30:00.000000Z')," +
                    "(2, '2022-03-27T03:30:00.000000Z');");
            assertQuery("SELECT * FROM tz WHERE timestamp_floor('1h', timestamp, null, '00:00', 'Europe/London') >= '2022-03-27T03:00:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            2.0\t2022-03-27T03:30:00.000000Z
                            """);
        });
    }

    @Test
    public void testFloorTimezoneSummerExact() throws Exception {
        assertMemoryLeak(() -> {
            createTzSummer();
            // BST +1h, far from any transition: the local-hour floor reduces to a constant shift
            assertQuery("SELECT * FROM tz WHERE timestamp_floor('1h', timestamp, null, '00:00', 'Europe/London') >= '2022-07-15T13:00:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: tz")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            2.0\t2022-07-15T12:30:00.000000Z
                            3.0\t2022-07-15T20:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFloorTimezoneUtcSuperset() throws Exception {
        assertMemoryLeak(() -> {
            createTzSummer();
            // timestamp_floor_utc (returnUtc) is a different output domain and is never graded EXACT;
            // it must stay SUPERSET with the filter kept even far from any transition
            assertQuery("SELECT * FROM tz WHERE timestamp_floor_utc('1h', timestamp, null, '00:00', 'Europe/London') >= '2022-07-15T12:00:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            2.0\t2022-07-15T12:30:00.000000Z
                            3.0\t2022-07-15T20:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFloorTimezoneWinterExact() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // January is far from any London transition (offset 0), so the inverse is exact
            assertQuery("SELECT * FROM trades WHERE timestamp_floor('1h', timestamp, null, '00:00', 'Europe/London') >= '2022-01-03T13:00:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFloorWithOriginComparison() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE timestamp_floor('6h', timestamp, '2022-01-01T03:00:00.000000Z') >= '2022-01-03T10:00:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFloorWithOriginPreOrigin() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // rows before the origin floor to the origin, so they satisfy a bound at the origin
            // and must not be pruned away
            assertQuery("SELECT * FROM trades WHERE timestamp_floor('6h', timestamp, '2022-01-03T03:00:00.000000Z') >= '2022-01-03T03:00:00.000000Z'")
                    .timestamp("timestamp")
                    .returns("""
                            price\ttimestamp
                            100.0\t2022-01-01T12:00:00.000000Z
                            150.0\t2022-01-02T12:00:00.000000Z
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFloorWithOffsetOverflow() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE timestamp_floor('6h', timestamp, '2020-01-01T03:00:00.000000Z') < 9223372036854775806")
                    .timestamp("timestamp")
                    .withPlanContaining("Frame forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            100.0\t2022-01-01T12:00:00.000000Z
                            150.0\t2022-01-02T12:00:00.000000Z
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFloorWithStrideComparison() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE timestamp_floor('6h', timestamp) >= '2022-01-03T13:00:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFloorWithStrideOverflow() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE timestamp_floor('6h', timestamp) < 9223372036854775806")
                    .timestamp("timestamp")
                    .withPlanContaining("Frame forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            100.0\t2022-01-01T12:00:00.000000Z
                            150.0\t2022-01-02T12:00:00.000000Z
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFunctionOnBothSidesFallsBack() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // a bound that is itself a function of the timestamp cannot be inverted, so the
            // predicate stays a plain row filter (this one is always true)
            assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) <= dateadd('d', 1, timestamp)")
                    .timestamp("timestamp")
                    .withPlanContaining("Frame forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            100.0\t2022-01-01T12:00:00.000000Z
                            150.0\t2022-01-02T12:00:00.000000Z
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFuzzDifferentialPushdown() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final StringSink sink = new StringSink();
            final int tables = 12;
            final int queriesPerTable = 40;
            int sampledPlans = 0;
            int intervalScanHits = 0;
            // predicates with a date variable TICK literal, and those that keep no row filter
            int dateVariableTicks = 0;
            int dateVariableTicksWithoutFilter = 0;
            try {
                for (int t = 0; t < tables; t++) {
                    final boolean nano = rnd.nextBoolean();
                    final TimestampDriver driver = ColumnType.getTimestampDriver(
                            nano ? ColumnType.TIMESTAMP_NANO : ColumnType.TIMESTAMP_MICRO);
                    final long anchorMicros = parseMicros(ANCHORS[rnd.nextInt(ANCHORS.length)]);
                    setCurrentMicros(anchorMicros);
                    final long[] data = createFuzzTable(rnd, nano, anchorMicros, driver, sink);

                    sink.clear();
                    sink.put('\'');
                    driver.append(sink, data[data.length / 2]);
                    sink.put('\'');
                    final String midBound = sink.toString();
                    final String canonPush = "SELECT i, ts FROM x WHERE date_trunc('day', ts) >= " + midBound;
                    assertSqlCursors("SELECT i, ts FROM x WHERE date_trunc('day', ts2) >= " + midBound, canonPush);
                    Assert.assertTrue(
                            "canonical pushdown did not engage the interval scan [nano=" + nano + ']',
                            Chars.contains(getPlanSink(canonPush).getSink(), "Interval forward scan"));

                    for (int q = 0; q < queriesPerTable; q++) {
                        final int wrap = rnd.nextInt(10);
                        final String tsExpr = randomTsExpr(rnd, 2);
                        final String expr;
                        final int outKind;
                        if (wrap == 0) {
                            expr = "year(" + tsExpr + ")";
                            outKind = OUT_YEAR;
                        } else if (wrap == 1) {
                            expr = rnd.nextBoolean() ? "cast(" + tsExpr + " AS long)" : tsExpr + "::long";
                            outKind = OUT_LONG;
                        } else {
                            expr = tsExpr;
                            outKind = OUT_TS;
                        }
                        final String predicate = buildPredicate(rnd, outKind, expr, data, nano, driver, sink);
                        // 'ts' is the designated timestamp (pushed down); 'ts2' an identical copy the optimizer leaves as a row filter
                        final String pushSql = "SELECT i, ts FROM x WHERE " + predicate.replace("{ts}", "ts");
                        final String baseSql = "SELECT i, ts FROM x WHERE " + predicate.replace("{ts}", "ts2");
                        try {
                            assertSqlCursors(baseSql, pushSql);
                        } catch (Throwable th) {
                            throw new AssertionError(
                                    "differential check failed [nano=" + nano + "]\n  push: " + pushSql + "\n  base: " + baseSql, th);
                        }
                        if ((q & 3) == 0) {
                            sampledPlans++;
                            if (Chars.contains(getPlanSink(pushSql).getSink(), "Interval forward scan")) {
                                intervalScanHits++;
                            }
                        }
                        if (Chars.contains(predicate, " IN '$") || Chars.contains(predicate, " IN '[$")) {
                            dateVariableTicks++;
                            if (!Chars.contains(getPlanSink(pushSql).getSink(), "ilter")) {
                                dateVariableTicksWithoutFilter++;
                            }
                        }
                    }
                    execute("DROP TABLE x");
                }
            } finally {
                setCurrentMicros(-1);
                bindVariableService.clear();
            }
            LOG.info().$("monotonic pushdown fuzz done [tables=").$(tables)
                    .$(", queriesPerTable=").$(queriesPerTable)
                    .$(", sampledPlans=").$(sampledPlans)
                    .$(", intervalScanHits=").$(intervalScanHits)
                    .$(", dateVariableTicks=").$(dateVariableTicks)
                    .$(", dateVariableTicksWithoutFilter=").$(dateVariableTicksWithoutFilter).$(']').$();
            Assert.assertTrue("the fuzz never engaged the timestamp-function pushdown", intervalScanHits > 0);
            Assert.assertTrue("the fuzz never dropped the row filter of a date variable TICK literal", dateVariableTicksWithoutFilter > 0);
            Assert.assertTrue("the fuzz never kept the row filter of a date variable TICK literal", dateVariableTicksWithoutFilter < dateVariableTicks);
        });
    }

    @Test
    public void testInBareTickCalendarLiteralParsedOnEvaluationInEveryContext() throws Exception {
        // A bare date-variable literal with a parser-accepted ISO 'Z' time parses on every
        // evaluation (single duration, matching bind variables) and inverts dynamically across every
        // SQL context: on Friday 2025-01-24, XNYS trades 14:30-21:00Z, so 15:00:00Z#XNYS;1h selects
        // [15:00:00Z, 16:00:00Z], which dateadd('h', 1, ts) inverts to [14:00:00Z, 15:00:00Z] (61
        // minutes: 30 of 'a' and 31 of 'b'). A two-slot literal selects two intervals (122 minutes).
        // A malformed literal such as a trailing empty slot or a shadowed invalid timezone fails in
        // every context instead of falling back to a frozen compile-time parse.
        useTickCalendar();
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE ctx AS (
                        SELECT timestamp_sequence('2025-01-24T00:00:00.000000Z', 60_000_000L) ts,
                               (CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END)::SYMBOL s,
                               x v
                        FROM long_sequence(2_880)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("CREATE TABLE ctxi (ts TIMESTAMP, s SYMBOL INDEX, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ctxi SELECT ts, s, v FROM ctx");
            setCurrentMicros(parseMicros("2025-01-24T12:00:00.000000Z"));
            try {
                // ? stands for the predicate; [1] is expected for oneInterval, [2] for twoIntervals
                final String[][] contexts = {
                        {"WITH c AS (SELECT * FROM ctx WHERE ?) SELECT count() FROM c", "count\n61\n", "count\n122\n"},
                        {"SELECT count() FROM (SELECT * FROM ctx WHERE ?)", "count\n61\n", "count\n122\n"},
                        {"SELECT count() FROM (SELECT * FROM ctx WHERE ?) a JOIN ctx b ON a.s = b.s", "count\n87840\n", "count\n175680\n"},
                        {"SELECT count() FROM ctx a JOIN (SELECT * FROM ctx WHERE ?) b ON a.s = b.s", "count\n87840\n", "count\n175680\n"},
                        {"SELECT count(), max(b.ts) FROM (SELECT * FROM ctx WHERE ?) a ASOF JOIN ctx b", "count\tmax\n61\t2025-01-24T15:00:00.000000Z\n", "count\tmax\n122\t2025-01-24T18:00:00.000000Z\n"},
                        {"SELECT count(), max(b.ts) FROM ctx a ASOF JOIN (SELECT * FROM ctx WHERE ?) b", "count\tmax\n2880\t2025-01-24T15:00:00.000000Z\n", "count\tmax\n2880\t2025-01-24T18:00:00.000000Z\n"},
                        {"SELECT count() FROM (SELECT ts FROM ctx WHERE ? UNION ALL SELECT ts FROM ctx)", "count\n2941\n", "count\n3002\n"},
                        {"SELECT ts, count() FROM ctx WHERE ? SAMPLE BY 1h", "ts\tcount\n2025-01-24T14:00:00.000000Z\t60\n2025-01-24T15:00:00.000000Z\t1\n", "ts\tcount\n2025-01-24T14:00:00.000000Z\t60\n2025-01-24T15:00:00.000000Z\t1\n2025-01-24T17:00:00.000000Z\t60\n2025-01-24T18:00:00.000000Z\t1\n"},
                        {"SELECT s, ts FROM (SELECT * FROM ctx WHERE ? LATEST ON ts PARTITION BY s) ORDER BY s", "s\tts\na\t2025-01-24T14:59:00.000000Z\nb\t2025-01-24T15:00:00.000000Z\n", "s\tts\na\t2025-01-24T17:59:00.000000Z\nb\t2025-01-24T18:00:00.000000Z\n"},
                        {"SELECT count(), max(rn) FROM (SELECT ts, row_number() OVER (ORDER BY ts) rn FROM ctx WHERE ?)", "count\tmax\n61\t61\n", "count\tmax\n122\t122\n"},
                        {"SELECT ts FROM ctx WHERE ? ORDER BY ts LIMIT -1", "ts\n2025-01-24T15:00:00.000000Z\n", "ts\n2025-01-24T18:00:00.000000Z\n"},
                        // a symbol without an index, and one with an index
                        {"SELECT count() FROM ctx WHERE s = 'a' AND ?", "count\n30\n", "count\n60\n"},
                        {"SELECT count() FROM ctxi WHERE s = 'a' AND ?", "count\n30\n", "count\n60\n"}
                };
                final String oneInterval = "$todayT15:00:00Z#XNYS;1h";
                final String twoIntervals = "$todayT[15:00:00Z,18:00:00Z]#XNYS;1h";
                final String trailingEmpty = "$todayT[15:00,]#XNYS;1h";
                final String shadowedBogus = "$todayT[15:00@UTC]@Bogus#XNYS;1h";
                for (String[] context : contexts) {
                    assertQuery(context[0].replace("?", "dateadd('h', 1, ts) IN '" + oneInterval + "'"))
                            .noLeakCheck()
                            .inferRandomAccess()
                            .inferTimestamp()
                            .sizeMayVary()
                            .returns(context[1]);
                    assertQuery(context[0].replace("?", "dateadd('h', 1, ts) IN '" + twoIntervals + "'"))
                            .noLeakCheck()
                            .inferRandomAccess()
                            .inferTimestamp()
                            .sizeMayVary()
                            .returns(context[2]);
                    final String failingTrailing = context[0].replace("?", "dateadd('h', 1, ts) IN '" + trailingEmpty + "'");
                    assertExceptionNoLeakCheck(failingTrailing, failingTrailing.indexOf("'" + trailingEmpty), "Empty element in time list");
                    final String failingBogus = context[0].replace("?", "dateadd('h', 1, ts) IN '" + shadowedBogus + "'");
                    assertExceptionNoLeakCheck(failingBogus, failingBogus.indexOf("'" + shadowedBogus), "invalid timezone: Bogus");
                }
                // the scan of the symbol filter, and of the index, reads the inverted interval only
                for (String table : new String[]{"ctx", "ctxi"}) {
                    assertQuery("SELECT * FROM " + table + " WHERE s = 'a' AND dateadd('h', 1, ts) IN '" + oneInterval + "'")
                            .noLeakCheck()
                            .assertsPlanContaining("intervals: [(\"2025-01-24T14:00:00.000000Z\",\"2025-01-24T15:00:00.000000Z\")]");
                }
                // EXPLAIN compiles the query without running it
                final String explain = "EXPLAIN SELECT * FROM ctx WHERE dateadd('h', 1, ts) IN '" + trailingEmpty + "'";
                assertExceptionNoLeakCheck(explain, explain.indexOf("'$"), "Empty element in time list");
                // intersection of [14:30:00, 15:30:59.999999] and [14:00:00, 15:00:00]
                assertQuery("SELECT count(), min(ts), max(ts) FROM ctx WHERE ts IN '$todayT[14:30@UTC]#XNYS;1h' AND dateadd('h', 1, ts) IN '" + oneInterval + "'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\tmin\tmax\n31\t2025-01-24T14:30:00.000000Z\t2025-01-24T15:00:00.000000Z\n");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testInBareTickCalendarLiteralParsedOnEvaluationInView() throws Exception {
        // A view holding a parser-accepted ISO 'Z' literal (one or two intervals) evaluates against
        // the clock of each run: 61 minutes on Friday, 0 on Saturday (no XNYS session), 61 on Monday.
        // A view with a malformed literal (trailing empty slot or shadowed invalid timezone) fails
        // to create.
        useTickCalendar();
        assertMemoryLeak(() -> {
            createMinuteTables();
            setCurrentMicros(parseMicros("2025-01-24T12:00:00.000000Z"));
            try {
                execute("CREATE VIEW vc AS (SELECT * FROM m WHERE dateadd('h', 1, ts) IN '$todayT15:00:00Z#XNYS;1h')");
                execute("CREATE VIEW vc2 AS (SELECT * FROM m WHERE dateadd('h', 1, ts) IN '$todayT[15:00:00Z,18:00:00Z]#XNYS;1h')");
                drainViewQueue();
                final String friday = "count\tmin\tmax\n61\t2025-01-24T14:00:00.000000Z\t2025-01-24T15:00:00.000000Z\n";
                final String fridayTwo = "count\tmin\tmax\n122\t2025-01-24T14:00:00.000000Z\t2025-01-24T18:00:00.000000Z\n";
                assertMinuteRows("SELECT count(), min(ts), max(ts) FROM vc", friday);
                assertMinuteRows("SELECT count(), min(ts), max(ts) FROM vc2", fridayTwo);
                engine.releaseInactive();
                assertMinuteRows("SELECT count(), min(ts), max(ts) FROM vc", friday);
                setCurrentMicros(parseMicros("2025-01-25T12:00:00.000000Z"));
                assertMinuteRows("SELECT count(), min(ts), max(ts) FROM vc", "count\tmin\tmax\n0\t\t\n");
                assertMinuteRows("SELECT count(), min(ts), max(ts) FROM vc2", "count\tmin\tmax\n0\t\t\n");
                setCurrentMicros(parseMicros("2025-01-27T12:00:00.000000Z"));
                assertMinuteRows("SELECT count(), min(ts), max(ts) FROM vc", "count\tmin\tmax\n61\t2025-01-27T14:00:00.000000Z\t2025-01-27T15:00:00.000000Z\n");
                assertMinuteRows("SELECT count(), min(ts), max(ts) FROM vc2", "count\tmin\tmax\n122\t2025-01-27T14:00:00.000000Z\t2025-01-27T18:00:00.000000Z\n");
                setCurrentMicros(parseMicros("2025-01-24T12:00:00.000000Z"));
                final String createTrailing = "CREATE VIEW vc_bad1 AS (SELECT * FROM m WHERE dateadd('h', 1, ts) IN '$todayT[15:00,]#XNYS;1h')";
                assertExceptionNoLeakCheck(createTrailing, createTrailing.indexOf("'$"), "Empty element in time list");
                final String createBogus = "CREATE VIEW vc_bad2 AS (SELECT * FROM m WHERE dateadd('h', 1, ts) IN '$todayT[15:00@UTC]@Bogus#XNYS;1h')";
                assertExceptionNoLeakCheck(createBogus, createBogus.indexOf("'$"), "invalid timezone: Bogus");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testInBareTickCalendarLiteralParsedOnEvaluationInvertsDynamically() throws Exception {
        // g(ts) IN a date-variable literal with a parser-accepted time override (ISO 'Z', 'UTC'
        // with duration, numeric offset) or a repeating interval suffix parses on every evaluation
        // and inverts dynamically via TimestampMonotonicInverter: exact chains eliminate the
        // residual filter, apply the tick calendar duration once, and match bind variables on every
        // chain and precision.
        useTickCalendar();
        assertMemoryLeak(() -> {
            createMinuteTables();
            setCurrentMicros(parseMicros("2025-01-24T12:00:00.000000Z"));
            try {
                // literal, first timestamp, last timestamp, row count (unshifted)
                final String[][] cases = {
                        {"$todayT15:00:00Z#XNYS;1h", "2025-01-24T15:00", "2025-01-24T16:00", "61"},
                        {"$todayT15:00:00.000Z#XNYS;1h", "2025-01-24T15:00", "2025-01-24T16:00", "61"},
                        {"$todayT15:00:00UTC#XNYS;1h", "2025-01-24T15:00", "2025-01-24T16:00", "61"},
                        // 16:00:00+01:00 = 15:00:00Z (in XNYS session)
                        {"$todayT16:00:00+01:00#XNYS;1h", "2025-01-24T15:00", "2025-01-24T16:00", "61"},
                        {"$todayT15:00:00Z#XNYS;30m", "2025-01-24T15:00", "2025-01-24T15:30", "31"},
                        // after midnight
                        {"$todayT20:30:00Z#XNYS;4h", "2025-01-24T20:30", "2025-01-25T00:30", "241"},
                        // two separate intervals
                        {"$todayT[15:00:00Z,17:00:00Z]#XNYS;1h", "2025-01-24T15:00", "2025-01-24T18:00", "122"},
                        {"$todayT[15:00:00Z,18:00:00Z]#XNYS;1h", "2025-01-24T15:00", "2025-01-24T19:00", "122"},
                        // the weekend after Friday has no session
                        {"$today..$today+2dT15:00:00Z#XNYS;1h", "2025-01-24T15:00", "2025-01-24T16:00", "61"},
                        // without a tick calendar, as a date list, without a duration, and with a day filter
                        {"$todayT15:00:00Z;1h", "2025-01-24T15:00", "2025-01-24T15:59", "60"},
                        {"$todayT15:00:00.000Z;1h", "2025-01-24T15:00", "2025-01-24T15:59", "60"},
                        {"$todayT15:00:00+01:00;1h", "2025-01-24T14:00", "2025-01-24T14:59", "60"},
                        {"[$today]T15:00:00Z#XNYS;1h", "2025-01-24T15:00", "2025-01-24T16:00", "61"},
                        {"$todayT15:00:00Z#XNYS", "2025-01-24T15:00", "2025-01-24T15:00", "1"},
                        {"$todayT15:00:00Z#Fri;1h", "2025-01-24T15:00", "2025-01-24T15:59", "60"},
                        // zero/empty duration keeps the point itself
                        {"$todayT15:00:00Z#XNYS;0h", "2025-01-24T15:00", "2025-01-24T15:00", "1"},
                        {"$todayT15:00:00Z#XNYS;", "2025-01-24T15:00", "2025-01-24T15:00", "1"},
                        // repeating intervals
                        {"$todayT15:00;1h;1d;1", "2025-01-24T15:00", "2025-01-24T15:59", "60"},
                        {"$todayT15:00;1h;1d;2", "2025-01-24T15:00", "2025-01-25T15:59", "120"},
                        {"[$today]T15:00;1h;1d;2", "2025-01-24T15:00", "2025-01-25T15:59", "120"},
                        {"$todayT15:00:00Z;1h;1d;2", "2025-01-24T15:00", "2025-01-25T15:59", "120"}
                };
                for (String[] c : cases) {
                    final long first = parseMicros(c[1] + ":00.000000Z");
                    final long last = parseMicros(c[2] + ":00.000000Z");
                    final String unshifted = "count\tmin\tmax\n" + c[3] + '\t' + formatMicros(first) + '\t' + formatMicros(last) + '\n';
                    final String shifted = "count\tmin\tmax\n" + c[3] + '\t' + formatMicros(first - 3_600_000_000L) + '\t' + formatMicros(last - 3_600_000_000L) + '\n';
                    final String query = "SELECT count(), min(ts), max(ts) FROM m WHERE dateadd('h', 1, ts) IN '" + c[0] + "'";
                    assertQuery(query)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("filter: null", "Interval forward scan on: m")
                            .returns(shifted);
                    bindVariableService.clear();
                    bindVariableService.setStr(0, c[0]);
                    assertMinuteRows("SELECT count(), min(ts), max(ts) FROM m WHERE dateadd('h', 1, ts) IN $1", shifted);
                    assertMinuteRows("SELECT count(), min(ts), max(ts) FROM m WHERE ts + 3_600_000_000L IN '" + c[0] + "'", shifted);
                    for (String chain : new String[]{"timestamp_floor('m', ts)", "to_timezone(ts, 'UTC')", "ts::timestamp_ns", "ts"}) {
                        assertMinuteRows("SELECT count(), min(ts), max(ts) FROM m WHERE " + chain + " IN '" + c[0] + "'", unshifted);
                    }
                    assertMinuteRows(
                            "SELECT count(), min(ts), max(ts) FROM mn WHERE dateadd('h', 1, ts) IN '" + c[0] + "'",
                            shifted.replace(":00.000000Z", ":00.000000000Z")
                    );
                }
                bindVariableService.clear();
                // the inverted interval of 15:00:00Z#XNYS;1h moves back an hour
                assertQuery("SELECT * FROM m WHERE dateadd('h', 1, ts) IN '$todayT15:00:00Z#XNYS;1h'")
                        .noLeakCheck()
                        .assertsPlanContaining("intervals: [(\"2025-01-24T14:00:00.000000Z\",\"2025-01-24T15:00:00.000000Z\")]");
                // points outside the XNYS session and negative durations return 0 rows dynamically
                for (String literal : new String[]{
                        "$todayT15:00:00+01:00#XNYS;1h",
                        "$todayT14:00:00Z#XNYS;1h",
                        "$todayT09:00:00Z#XNYS;1h",
                        "$todayT15:00:00Z#XNYS;-1h"
                }) {
                    assertQuery("SELECT count(), min(ts), max(ts) FROM m WHERE dateadd('h', 1, ts) IN '" + literal + "'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("filter: null", "Interval forward scan on: m")
                            .returns("count\tmin\tmax\n0\t\t\n");
                    bindVariableService.clear();
                    bindVariableService.setStr(0, literal);
                    assertMinuteRows("SELECT count(), min(ts), max(ts) FROM m WHERE dateadd('h', 1, ts) IN $1", "count\tmin\tmax\n0\t\t\n");
                }
                bindVariableService.clear();
                // non-exact inversion, NOT IN, and OR work with parser-accepted literals too
                assertMinuteRows(
                        "SELECT count(), min(ts), max(ts) FROM m WHERE dateadd('M', 1, ts) IN '$todayT15:00:00Z#XNYS;1h'",
                        "count\tmin\tmax\n0\t\t\n"
                );
                assertMinuteRows(
                        "SELECT count(), min(ts), max(ts) FROM m WHERE dateadd('h', 1, ts) NOT IN '$todayT15:00:00Z#XNYS;1h'",
                        "count\tmin\tmax\n7139\t2025-01-24T00:00:00.000000Z\t2025-01-28T23:59:00.000000Z\n"
                );
                assertMinuteRows(
                        "SELECT count(), min(ts), max(ts) FROM m WHERE dateadd('h', 1, ts) IN '$todayT15:00:00Z#XNYS;1h' OR v = -1",
                        "count\tmin\tmax\n61\t2025-01-24T14:00:00.000000Z\t2025-01-24T15:00:00.000000Z\n"
                );
                // a filter beside the inverted predicate, with the JIT on and off
                final int jitMode = sqlExecutionContext.getJitMode();
                try {
                    for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(mode);
                        assertMinuteRows(
                                "SELECT count(), min(ts), max(ts) FROM m WHERE dateadd('h', 1, ts) IN '$todayT15:00:00Z#XNYS;1h' AND v > 0",
                                "count\tmin\tmax\n61\t2025-01-24T14:00:00.000000Z\t2025-01-24T15:00:00.000000Z\n"
                        );
                        assertMinuteRows(
                                "SELECT count(), min(ts), max(ts) FROM m WHERE dateadd('h', 1, ts) IN '$todayT15:00;1h;1d;2' AND v > 0",
                                "count\tmin\tmax\n120\t2025-01-24T14:00:00.000000Z\t2025-01-25T14:59:00.000000Z\n"
                        );
                    }
                } finally {
                    sqlExecutionContext.setJitMode(jitMode);
                }
                // an empty table
                execute("CREATE TABLE e (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                assertMinuteRows("SELECT count(), min(ts), max(ts) FROM e WHERE dateadd('h', 1, ts) IN '$todayT15:00:00Z#XNYS;1h'", "count\tmin\tmax\n0\t\t\n");
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testInMalformedDateVariableLiteralNeverFallsBackToStaticInversion() throws Exception {
        // A date-variable literal that compileTickExpr() rejects must NEVER fall back to
        // compile-time static parsing in analyzeMonotonicTimestampInInterval(): returning false
        // leaves it to the residual in() filter so every monotonic wrapper fails at compile time
        // with the same error as plain ts IN, rather than silently freezing a cached plan.
        useTickCalendar();
        assertMemoryLeak(() -> {
            createMinuteTables();
            setCurrentMicros(parseMicros("2025-01-24T12:00:00.000000Z"));
            try {
                final String select = "SELECT count(), min(ts), max(ts) FROM m WHERE ";
                final String[][] malformedCases = {
                        // trailing empty slots in time lists
                        {"$todayT[15:00,];1h", "Empty element in time list"},
                        {"$todayT[15:00, ];1h", "Empty element in time list"},
                        {"$todayT[15:00,]#XNYS;1h", "Empty element in time list"},
                        {"$todayT[15:00,16:30,]#XNYS;1h", "Empty element in time list"},
                        {"[$today]T[15:00,];1h", "Empty element in time list"},
                        {"$todayT[15:00:00Z,];1h", "Empty element in time list"},
                        // shadowed invalid global timezone
                        {"$todayT[15:00@UTC]@Bogus;1h", "invalid timezone: Bogus"},
                        {"$todayT[15:00@UTC]@Bogus#XNYS;1h", "invalid timezone: Bogus"},
                        {"$todayT[15:00@UTC,16:30@UTC]@Bogus#XNYS;1h", "invalid timezone: Bogus"},
                        {"$todayT[15:00@UTC,16:00@UTC]:[00,30]@Bogus#XNYS;1h", "invalid timezone: Bogus"},
                        {"$todayT[15..16]:00@Bogus#XNYS;1h", "invalid timezone: Bogus"},
                        {"[$today@UTC]@Bogus", "invalid timezone: Bogus"},
                        // space-separated time after date list
                        {"[$today] 15:00", "Expected 'T' time override"},
                        // invalid times and durations
                        {"$todayT25:00:00Z#XNYS;1h", "Invalid time override: 25:00:00Z"},
                        {"$todayT15:00:00Z#XNYS;1x", "Invalid duration unit: x"},
                        {"$todayT15:00:00UTC", "Invalid time override: 15:00:00UTC"},
                        {"[$today]T15:00:00UTC#XNYS;1h", "Invalid time override: 15:00:00UTC"},
                        {"$today;1h;1d", "Invalid interval format: 2025-01-24;1h;1d"}
                };
                final String[] wrappers = {
                        "dateadd('h', 1, ts)",
                        "ts + 3_600_000_000L",
                        "timestamp_floor('m', ts)",
                        "to_timezone(ts, 'UTC')",
                        "ts::timestamp_ns",
                        "dateadd('M', 1, ts)",
                        "ts"
                };
                final String healthy = select + "dateadd('h', 1, ts) IN '$todayT15:00:00Z#XNYS;1h'";
                final String friday = "count\tmin\tmax\n61\t2025-01-24T14:00:00.000000Z\t2025-01-24T15:00:00.000000Z\n";
                for (String[] c : malformedCases) {
                    for (String wrapper : wrappers) {
                        final String sql = select + wrapper + " IN '" + c[0] + "'";
                        assertExceptionNoLeakCheck(sql, sql.indexOf("'" + c[0]), c[1]);
                    }
                    final String nanoSql = "SELECT count(), min(ts), max(ts) FROM mn WHERE dateadd('h', 1, ts) IN '" + c[0] + "'";
                    assertExceptionNoLeakCheck(nanoSql, nanoSql.indexOf("'" + c[0]), c[1]);
                    assertMinuteRows(healthy, friday);
                }
                // trailing whitespace after an offset unit fails across every wrapper instead of freezing
                final String trailingSpace = "$now - 1h ";
                for (String wrapper : wrappers) {
                    final String sql = select + wrapper + " IN '" + trailingSpace + "'";
                    assertExceptionNoLeakCheck(sql, sql.indexOf("'" + trailingSpace) + 9, "Unexpected characters after unit");
                }
                final String trailingSpaceNano = "SELECT count(), min(ts), max(ts) FROM mn WHERE dateadd('h', 1, ts) IN '" + trailingSpace + "'";
                assertExceptionNoLeakCheck(trailingSpaceNano, trailingSpaceNano.indexOf("'" + trailingSpace) + 9, "Unexpected characters after unit");
                assertMinuteRows(healthy, friday);
                // Saturday 2025-01-25 has no XNYS session, so the valid ISO 'Z' literal returns 0 rows
                setCurrentMicros(parseMicros("2025-01-25T12:00:00.000000Z"));
                assertMinuteRows(healthy, "count\tmin\tmax\n0\t\t\n");
                setCurrentMicros(parseMicros("2025-01-24T12:00:00.000000Z"));
                assertMinuteRows(healthy, friday);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testInBareTickCalendarLiteralParsedOnEvaluationNearDst() throws Exception {
        // A parser-accepted ISO 'Z' time in a time list near a DST boundary (Pacific/Auckland at
        // UTC+13 on 2025-04-04, moving to UTC+12 on 2025-04-06) inverts dynamically and matches the
        // bind variable: on Friday 2025-04-04, XNYS trades 13:30-20:00Z, the hour 13 holds the point
        // 13:30:00Z, cut at 13:30 and extended by 10m -> [13:30:00, 14:09:59.999999] -> 240 rows.
        useTickCalendar();
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE a AS (
                        SELECT timestamp_sequence('2025-04-03T00:00:00.000000Z', 10_000_000L) ts, x v
                        FROM long_sequence(25_920)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            setCurrentMicros(parseMicros("2025-04-04T12:00:00.000000Z"));
            try {
                final String literal = "$todayT[13,13:30:00Z]#XNYS;10m";
                final String expectedToTz = "count\tmin\tmax\n240\t2025-04-04T00:30:00.000000Z\t2025-04-04T01:09:50.000000Z\n";
                assertQuery("SELECT count(), min(ts), max(ts) FROM a WHERE to_timezone(ts, 'Pacific/Auckland') IN '" + literal + "'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("filter: null", "intervals: [(\"2025-04-04T00:30:00.000000Z\",\"2025-04-04T01:09:59.999999Z\")]")
                        .returns(expectedToTz);
                assertMinuteRows(
                        "SELECT count(), min(ts), max(ts) FROM a WHERE to_utc(ts, 'Pacific/Auckland') IN '" + literal + "'",
                        "count\tmin\tmax\n240\t2025-04-05T02:30:00.000000Z\t2025-04-05T03:09:50.000000Z\n"
                );
                bindVariableService.clear();
                bindVariableService.setStr(0, literal);
                assertMinuteRows(
                        "SELECT count(), min(ts), max(ts) FROM a WHERE to_timezone(ts, 'Pacific/Auckland') IN $1",
                        expectedToTz
                );
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testInBareTickCalendarLiteralParsedOnEvaluationFollowsDayChange() throws Exception {
        // Held factories for parser-accepted ISO 'Z' literals, repeating interval literals, and
        // per-slot timezone literals all re-evaluate against the clock on every run across day
        // boundaries (Friday -> Saturday -> Monday) instead of freezing to the compile-time day.
        useTickCalendar();
        assertMemoryLeak(() -> {
            createMinuteTables();
            setCurrentMicros(parseMicros("2025-01-24T12:00:00.000000Z"));
            try (
                    RecordCursorFactory isoZ = select("SELECT count(), min(ts), max(ts) FROM m WHERE dateadd('h', 1, ts) IN '$todayT15:00:00Z#XNYS;1h'");
                    RecordCursorFactory isoMillisZ = select("SELECT count(), min(ts), max(ts) FROM m WHERE dateadd('h', 1, ts) IN '$todayT15:00:00.000Z;1h'");
                    RecordCursorFactory isoOffset = select("SELECT count(), min(ts), max(ts) FROM m WHERE dateadd('h', 1, ts) IN '$todayT15:00:00+01:00;1h'");
                    RecordCursorFactory isoZList = select("SELECT count(), min(ts), max(ts) FROM m WHERE dateadd('h', 1, ts) IN '$todayT[15:00:00Z,17:00:00Z]#XNYS;1h'");
                    RecordCursorFactory slotTz = select("SELECT count(), min(ts), max(ts) FROM m WHERE dateadd('h', 1, ts) IN '$todayT[15:00@UTC]#XNYS;1h'");
                    RecordCursorFactory repeating = select("SELECT count(), min(ts), max(ts) FROM m WHERE dateadd('h', 1, ts) IN '$todayT15:00;1h;1d;1'")
            ) {
                final String[][] days = {
                        // now, isoZ / slotTz, isoZList, repeating / isoMillisZ, isoOffset
                        {
                                "2025-01-24T12:00:00.000000Z",
                                "count\tmin\tmax\n61\t2025-01-24T14:00:00.000000Z\t2025-01-24T15:00:00.000000Z\n",
                                "count\tmin\tmax\n122\t2025-01-24T14:00:00.000000Z\t2025-01-24T17:00:00.000000Z\n",
                                "count\tmin\tmax\n60\t2025-01-24T14:00:00.000000Z\t2025-01-24T14:59:00.000000Z\n",
                                "count\tmin\tmax\n60\t2025-01-24T13:00:00.000000Z\t2025-01-24T13:59:00.000000Z\n"
                        },
                        {
                                "2025-01-25T12:00:00.000000Z",
                                "count\tmin\tmax\n0\t\t\n",
                                "count\tmin\tmax\n0\t\t\n",
                                "count\tmin\tmax\n60\t2025-01-25T14:00:00.000000Z\t2025-01-25T14:59:00.000000Z\n",
                                "count\tmin\tmax\n60\t2025-01-25T13:00:00.000000Z\t2025-01-25T13:59:00.000000Z\n"
                        },
                        {
                                "2025-01-27T12:00:00.000000Z",
                                "count\tmin\tmax\n61\t2025-01-27T14:00:00.000000Z\t2025-01-27T15:00:00.000000Z\n",
                                "count\tmin\tmax\n122\t2025-01-27T14:00:00.000000Z\t2025-01-27T17:00:00.000000Z\n",
                                "count\tmin\tmax\n60\t2025-01-27T14:00:00.000000Z\t2025-01-27T14:59:00.000000Z\n",
                                "count\tmin\tmax\n60\t2025-01-27T13:00:00.000000Z\t2025-01-27T13:59:00.000000Z\n"
                        }
                };
                for (String[] day : days) {
                    setCurrentMicros(parseMicros(day[0]));
                    assertFactory(isoZ).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns(day[1]);
                    assertFactory(isoMillisZ).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns(day[3]);
                    assertFactory(isoOffset).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns(day[4]);
                    assertFactory(isoZList).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns(day[2]);
                    assertFactory(slotTz).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns(day[1]);
                    assertFactory(repeating).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns(day[3]);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testInBareTickCalendarLiteralWithoutIrAppliesDurationOnce() throws Exception {
        // g(ts) IN a bare date variable literal with a tick calendar and a duration that SQL parses
        // when the query runs, as it has no IR, inverts the intervals of each run: each time slot
        // keeps its own extent, the tick calendar keeps what its sessions hold of it, and the
        // duration extends that by an hour, once. On Friday 2025-01-24, XNYS trades from 14:30 to
        // 21:00Z. dateadd('h', 1, ts) selects the rows an hour before the intervals: the scan reads
        // the intervals an hour earlier, also two of them, and no filter remains. Literals and bind
        // variables select the exact same rows, and shadowed invalid timezones fail on both.
        useTickCalendar();
        assertMemoryLeak(() -> {
            createMinuteTables();
            setCurrentMicros(parseMicros("2025-01-24T12:00:00.000000Z"));
            try {
                final String select = "SELECT count(), min(ts), max(ts) FROM m WHERE dateadd('h', 1, ts) IN ";
                // literal, rows, and the intervals that the scan reads, an hour before those of the
                // literal, for the minutes
                final String[][] literals = {
                        // the minute at 15:00, an hour longer
                        {
                                "$todayT[15:00@UTC]#XNYS;1h",
                                "count\tmin\tmax\n61\t2025-01-24T14:00:00.000000Z\t2025-01-24T15:00:00.000000Z\n",
                                "[(\"2025-01-24T14:00:00.000000Z\",\"2025-01-24T15:00:59.999999Z\")]"
                        },
                        // the minutes at 15:00 and 16:00, an hour longer, join
                        {
                                "$todayT[15..16]:00#XNYS;1h",
                                "count\tmin\tmax\n121\t2025-01-24T14:00:00.000000Z\t2025-01-24T16:00:00.000000Z\n",
                                "[(\"2025-01-24T14:00:00.000000Z\",\"2025-01-24T16:00:59.999999Z\")]"
                        },
                        {"$todayT[15..16]:00:00Z#XNYS;1h", "count\tmin\tmax\n121\t2025-01-24T14:00:00.000000Z\t2025-01-24T16:00:00.000000Z\n", null},
                        // 14:00Z lies before the session, 15:00Z in it
                        {"$todayT[15..16]:00:00+01:00#XNYS;1h", "count\tmin\tmax\n61\t2025-01-24T14:00:00.000000Z\t2025-01-24T15:00:00.000000Z\n", null},
                        // two intervals
                        {
                                "$todayT[15:00@UTC,17:00@UTC]#XNYS;1h",
                                "count\tmin\tmax\n122\t2025-01-24T14:00:00.000000Z\t2025-01-24T17:00:00.000000Z\n",
                                "[(\"2025-01-24T14:00:00.000000Z\",\"2025-01-24T15:00:59.999999Z\"),(\"2025-01-24T16:00:00.000000Z\",\"2025-01-24T17:00:59.999999Z\")]"
                        },
                        // ISO 'Z' and numeric offset forms apply the duration once, matching bind variables
                        {
                                "$todayT15:00:00Z#XNYS;1h",
                                "count\tmin\tmax\n61\t2025-01-24T14:00:00.000000Z\t2025-01-24T15:00:00.000000Z\n",
                                "[(\"2025-01-24T14:00:00.000000Z\",\"2025-01-24T15:00:00.000000Z\")]"
                        },
                        {"$todayT15:00:00+01:00#XNYS;1h", "count\tmin\tmax\n0\t\t\n", null},
                        {
                                "$todayT[15:00:00Z,17:00:00Z]#XNYS;1h",
                                "count\tmin\tmax\n122\t2025-01-24T14:00:00.000000Z\t2025-01-24T17:00:00.000000Z\n",
                                "[(\"2025-01-24T14:00:00.000000Z\",\"2025-01-24T15:00:00.000000Z\"),(\"2025-01-24T16:00:00.000000Z\",\"2025-01-24T17:00:00.000000Z\")]"
                        },
                        // the point and nothing after it
                        {
                                "$todayT15:00:00Z#XNYS;0h",
                                "count\tmin\tmax\n1\t2025-01-24T14:00:00.000000Z\t2025-01-24T14:00:00.000000Z\n",
                                "[(\"2025-01-24T14:00:00.000000Z\",\"2025-01-24T14:00:00.000000Z\")]"
                        }
                };
                for (String[] literal : literals) {
                    assertQuery(select + "'" + literal[0] + "'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("filter: null", literal[2] != null ? "intervals: " + literal[2] : "Interval forward scan on: m")
                            .returns(literal[1]);
                    bindVariableService.clear();
                    bindVariableService.setStr(0, literal[0]);
                    assertMinuteRows(select + "$1", literal[1]);
                }
                // a shadowed invalid timezone fails both as a literal and as a bind variable
                final String shadowedBogus = "$todayT[15:00@UTC,16:30@UTC]@Bogus#XNYS;1h";
                assertExceptionNoLeakCheck(select + "'" + shadowedBogus + "'", select.length(), "invalid timezone: Bogus");
                bindVariableService.clear();
                bindVariableService.setStr(0, shadowedBogus);
                assertExceptionNoLeakCheck(select + "$1", select.length(), "invalid timezone: Bogus");
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testInDateVariableBareTimeListFollowsDayChange() throws Exception {
        // '$todayT[09:00,14:30]' holds a date variable, the same as '[$today]T[09:00,14:30]', so the
        // held factory must move the slots to Wednesday rather than keep the ones of Tuesday
        setCurrentMicros(parseMicros("2024-01-02T10:00:00.000000Z"));
        try {
            final ObjList<MutationStep> steps = new ObjList<>();
            steps.add(MutationStep.of(
                    insertEveryTenMinutes("2024-01-02T00:00:00.000000Z", 144),
                    """
                            count\tmin\tmax
                            2\t2024-01-02T09:00:00.000000Z\t2024-01-02T14:30:00.000000Z
                            """
            ));
            steps.add(MutationStep.of(
                    () -> setCurrentMicros(parseMicros("2024-01-03T10:00:00.000000Z")),
                    insertEveryTenMinutes("2024-01-03T00:00:00.000000Z", 144),
                    """
                            count\tmin\tmax
                            2\t2024-01-03T09:00:00.000000Z\t2024-01-03T14:30:00.000000Z
                            """
            ));
            assertHeldFactory("SELECT count(), min(ts), max(ts) FROM t WHERE to_timezone(ts, 'UTC') IN '$todayT[09:00,14:30]'", steps);
        } finally {
            setCurrentMicros(-1);
        }
    }

    @Test
    public void testInDateVariableDayFilterFollowsDayChange() throws Exception {
        // '$today#Tue' is a whole day on Tuesday and no interval at all on Wednesday, when the held
        // factory must match nothing rather than keep scanning Tuesday
        setCurrentMicros(parseMicros("2024-01-02T10:00:00.000000Z"));
        try {
            final ObjList<MutationStep> steps = new ObjList<>();
            steps.add(MutationStep.of(
                    insertEveryTenMinutes("2024-01-02T00:00:00.000000Z", 61),
                    """
                            count\tmin\tmax
                            62\t2024-01-02T00:00:00.000000Z\t2024-01-02T23:00:00.000000Z
                            """
            ));
            steps.add(MutationStep.of(
                    () -> setCurrentMicros(parseMicros("2024-01-03T10:00:00.000000Z")),
                    insertEveryTenMinutes("2024-01-03T00:00:00.000000Z", 61),
                    """
                            count\tmin\tmax
                            0\t\t
                            """
            ));
            assertHeldFactory("SELECT count(), min(ts), max(ts) FROM t WHERE to_timezone(ts, 'UTC') IN '$today#Tue'", steps);
        } finally {
            setCurrentMicros(-1);
        }
    }

    @Test
    public void testInDateVariableListFollowsDayChange() throws Exception {
        // the expression resolves to two intervals, one a day, and the scan reads both, with no
        // residual filter
        setCurrentMicros(parseMicros("2024-01-02T10:00:00.000000Z"));
        try {
            final ObjList<MutationStep> steps = new ObjList<>();
            steps.add(MutationStep.of(
                    insertEveryTenMinutes("2024-01-02T00:00:00.000000Z", 61),
                    """
                            count\tmin\tmax
                            3\t2024-01-02T09:00:00.000000Z\t2024-01-02T09:20:00.000000Z
                            """
            ));
            steps.add(MutationStep.of(
                    () -> setCurrentMicros(parseMicros("2024-01-03T10:00:00.000000Z")),
                    insertEveryTenMinutes("2024-01-03T00:00:00.000000Z", 61),
                    """
                            count\tmin\tmax
                            6\t2024-01-02T09:00:00.000000Z\t2024-01-03T09:20:00.000000Z
                            """
            ));
            assertHeldFactory("SELECT count(), min(ts), max(ts) FROM t WHERE to_timezone(ts, 'UTC') IN '$yesterday..$todayT09:00;30m'", steps);
        } finally {
            setCurrentMicros(-1);
        }
    }

    @Test
    public void testInDateVariableNanoRangeFollowsNow() throws Exception {
        // the cast makes the chain output nanoseconds, so the expression must resolve in nanoseconds
        setCurrentMicros(parseMicros("2024-01-02T10:00:00.000000Z"));
        try {
            final ObjList<MutationStep> steps = new ObjList<>();
            steps.add(MutationStep.of(
                    insertEveryTenMinutes("2024-01-02T00:00:00.000000Z", 61),
                    """
                            count\tmin\tmax
                            61\t2024-01-02T00:00:00.000000Z\t2024-01-02T10:00:00.000000Z
                            """
            ));
            steps.add(MutationStep.of(
                    () -> setCurrentMicros(parseMicros("2024-01-02T15:00:00.000000Z")),
                    insertEveryTenMinutes("2024-01-02T10:10:00.000000Z", 30),
                    """
                            count\tmin\tmax
                            91\t2024-01-02T00:00:00.000000Z\t2024-01-02T15:00:00.000000Z
                            """
            ));
            assertHeldFactory("SELECT count(), min(ts), max(ts) FROM t WHERE ts::timestamp_ns IN '$today..$now'", steps);
        } finally {
            setCurrentMicros(-1);
        }
    }

    @Test
    public void testInDateVariableRangeFollowsNow() throws Exception {
        // to_timezone(ts, '+02:00') shifts by two hours, so '$today..$now' selects ts from 22:00 the
        // day before up to two hours before $now
        setCurrentMicros(parseMicros("2024-01-02T10:00:00.000000Z"));
        try {
            final ObjList<MutationStep> steps = new ObjList<>();
            steps.add(MutationStep.of(
                    insertEveryTenMinutes("2024-01-02T00:00:00.000000Z", 61),
                    """
                            count\tmin\tmax
                            50\t2024-01-01T23:00:00.000000Z\t2024-01-02T08:00:00.000000Z
                            """
            ));
            steps.add(MutationStep.of(
                    () -> setCurrentMicros(parseMicros("2024-01-02T15:00:00.000000Z")),
                    insertEveryTenMinutes("2024-01-02T10:10:00.000000Z", 30),
                    """
                            count\tmin\tmax
                            80\t2024-01-01T23:00:00.000000Z\t2024-01-02T13:00:00.000000Z
                            """
            ));
            assertHeldFactory("SELECT count(), min(ts), max(ts) FROM t WHERE to_timezone(ts, '+02:00') IN '$today..$now'", steps);

            // the scan still prunes, to the window of the time it runs at
            assertQuery("SELECT * FROM t WHERE to_timezone(ts, '+02:00') IN '$today..$now'")
                    .assertsPlanContaining(
                            "Interval forward scan on: t",
                            "intervals: [(\"2024-01-01T22:00:00.000000Z\",\"2024-01-02T13:00:00.000000Z\")]"
                    );
        } finally {
            setCurrentMicros(-1);
        }
    }

    @Test
    public void testInDateVariableElementTimezoneFollowsDayChange() throws Exception {
        // A timezone on an element inside brackets compiles too, by parsing the expression when the
        // scan opens, so the inversion follows the day like any other date variable. At +02:00,
        // 2024-01-02 runs from 2024-01-01T22:00Z to 2024-01-02T21:59:59.999999Z. Each day holds 144
        // rows every ten minutes, plus one of the rows assertHeldFactory() creates.
        setCurrentMicros(parseMicros("2024-01-02T10:00:00.000000Z"));
        try {
            final ObjList<MutationStep> steps = new ObjList<>();
            steps.add(MutationStep.of(
                    insertEveryTenMinutes("2024-01-01T00:00:00.000000Z", 432),
                    """
                            count\tmin\tmax
                            145\t2024-01-01T22:00:00.000000Z\t2024-01-02T21:50:00.000000Z
                            """
            ));
            steps.add(MutationStep.of(
                    () -> setCurrentMicros(parseMicros("2024-01-03T10:00:00.000000Z")),
                    insertEveryTenMinutes("2024-01-04T00:00:00.000000Z", 1),
                    """
                            count\tmin\tmax
                            145\t2024-01-02T22:00:00.000000Z\t2024-01-03T21:50:00.000000Z
                            """
            ));
            assertHeldFactory("SELECT count(), min(ts), max(ts) FROM t WHERE to_timezone(ts, 'UTC') IN '[$today@+02:00]'", steps);
        } finally {
            setCurrentMicros(-1);
        }
    }

    @Test
    public void testInStaticDateTickCalendarLiteralAppliesDurationOnce() throws Exception {
        // g(ts) IN a literal with a fixed date, a date variable, a tick calendar and a duration inverts
        // the intervals of each run: the fixed date keeps its own extent, the tick calendar keeps what its
        // sessions hold of it, and the duration extends what they keep, once. On Monday 2025-01-27, XNYS
        // trades from 14:30 to 21:00Z, as on Friday 2025-01-24. dateadd('h', 1, ts) selects the minutes an
        // hour before the intervals, on a microsecond and a nanosecond timestamp, which the scan reads with
        // no filter. A fixed date with a ';' of
        // its own and the duration of the list fails the query as it compiles, at the literal, after the
        // inversion as the query compiles declines it.
        useTickCalendar();
        assertMemoryLeak(() -> {
            createMinuteTables();
            setCurrentMicros(parseMicros("2025-01-27T12:00:00.000000Z"));
            try {
                // literal, rows, first and last minute, and the first and last instant of each interval
                // that the scan reads, an hour before those of the literal
                final String[][] literals = {
                        // each session, an hour longer
                        {
                                "[$today, 2025-01-24]#XNYS;1h", "900", "2025-01-24T13:30:00.000000", "2025-01-27T20:59:00.000000",
                                "2025-01-24T13:30:00.000000", "2025-01-24T20:59:59.999999", "2025-01-27T13:30:00.000000", "2025-01-27T20:59:59.999999"
                        },
                        // the hour from 15:00 of the fixed date, its own duration, and the session of the Monday
                        {
                                "[$today, 2025-01-24T15:00;1h]#XNYS", "450", "2025-01-24T14:00:00.000000", "2025-01-27T19:59:00.000000",
                                "2025-01-24T14:00:00.000000", "2025-01-24T14:59:59.999999", "2025-01-27T13:30:00.000000", "2025-01-27T19:59:59.999999"
                        },
                        // the minute at 15:00Z as it is, and the session of the Monday
                        {
                                "[$today, 2025-01-24T[15:00@UTC]]#XNYS;0h", "391", "2025-01-24T14:00:00.000000", "2025-01-27T19:59:00.000000",
                                "2025-01-24T14:00:00.000000", "2025-01-24T14:00:59.999999", "2025-01-27T13:30:00.000000", "2025-01-27T19:59:59.999999"
                        }
                };
                for (String[] literal : literals) {
                    for (String table : new String[]{"m", "mn"}) {
                        final boolean isNano = table.equals("mn");
                        final String fraction = isNano ? "000Z" : "Z";
                        final String intervals = "intervals: [(\"" + literal[4] + fraction + "\",\"" + literal[5] + (isNano ? "999Z" : "Z")
                                + "\"),(\"" + literal[6] + fraction + "\",\"" + literal[7] + (isNano ? "999Z" : "Z") + "\")]";
                        assertQuery("SELECT count(), min(ts), max(ts) FROM " + table + " WHERE dateadd('h', 1, ts) IN '" + literal[0] + "'")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .withPlanContaining("filter: null", intervals)
                                .returns("count\tmin\tmax\n" + literal[1] + '\t' + literal[2] + fraction + '\t' + literal[3] + fraction + '\n');
                    }
                }
                final String sql = "SELECT count(), min(ts), max(ts) FROM m WHERE dateadd('h', 1, ts) IN '[$today, 2025-01-24;1h;1d]#XNYS;1h'";
                assertExceptionNoLeakCheck(sql, sql.indexOf("'["), "Count not a number");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testNanoColumnRuntimeMicroBound() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tn (price DOUBLE, timestamp TIMESTAMP_NS) TIMESTAMP(timestamp) PARTITION BY DAY;");
            execute("INSERT INTO tn VALUES " +
                    "(100, '2022-01-01T12:00:00.000000000Z')," +
                    "(150, '2022-01-02T12:00:00.000000000Z')," +
                    "(200, '2022-01-03T12:00:00.000000000Z')," +
                    "(250, '2022-01-04T12:00:00.000000000Z');");
            bindVariableService.clear();
            bindVariableService.setTimestampWithType(0, ColumnType.TIMESTAMP_MICRO, 1_641_168_000_000_000L); // 2022-01-03T00:00:00Z
            // a micro-typed runtime bound on a nanosecond column is normalized to nanos by the inverter
            assertQuery("SELECT * FROM tn WHERE date_trunc('day', timestamp) >= $1")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: tn")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000000Z
                            250.0\t2022-01-04T12:00:00.000000000Z
                            """);
        });
    }

    @Test
    public void testNarrowingCastConstant() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades_ns (price DOUBLE, timestamp TIMESTAMP_NS) TIMESTAMP(timestamp) PARTITION BY DAY;");
            execute("INSERT INTO trades_ns VALUES " +
                    "(100, '2022-01-01T12:00:00.000000Z')," +
                    "(150, '2022-01-02T12:00:00.000000Z')," +
                    "(200, '2022-01-03T12:00:00.000000Z')," +
                    "(250, '2022-01-04T12:00:00.000000Z');");
            assertQuery("SELECT * FROM trades_ns WHERE cast(timestamp AS timestamp) >= '2022-01-03'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades_ns")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000000Z
                            250.0\t2022-01-04T12:00:00.000000000Z
                            """);
        });
    }

    @Test
    public void testNoopCastBetween() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE cast(timestamp AS timestamp) BETWEEN '2022-01-02' AND '2022-01-03T23:59:59.999999Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            150.0\t2022-01-02T12:00:00.000000Z
                            200.0\t2022-01-03T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testNoopCastComparison() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE cast(timestamp AS timestamp) >= '2022-01-02' AND cast(timestamp AS timestamp) < '2022-01-04'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            150.0\t2022-01-02T12:00:00.000000Z
                            200.0\t2022-01-03T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testNoopCastEquals() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE cast(timestamp AS timestamp) IN '2022-01-03'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testNoopCastEqualsIsPoint() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // `=` is a single point for any timestamp expression (the partial-date-as-interval form
            // is IN-only); '2022-01-03' is midnight, which no row sits on -- both the no-op cast and
            // the bare column return nothing
            assertQuery("SELECT * FROM trades WHERE cast(timestamp AS timestamp) = '2022-01-03'")
                    .timestamp("timestamp")
                    .returns("price\ttimestamp\n");
            assertQuery("SELECT * FROM trades WHERE timestamp = '2022-01-03'")
                    .timestamp("timestamp")
                    .returns("price\ttimestamp\n");
            // a full instant matches the point exactly
            assertQuery("SELECT * FROM trades WHERE cast(timestamp AS timestamp) = '2022-01-03T12:00:00.000000Z'")
                    .timestamp("timestamp")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testNoopCastInToday() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(1_641_211_200_000_000L); // 2022-01-03T12:00:00Z
            try {
                createTrades();
                assertQuery("SELECT * FROM trades WHERE cast(timestamp AS timestamp) IN today()")
                        .timestamp("timestamp")
                        .withPlanContaining("Interval forward scan on: trades")
                        .returns("""
                                price\ttimestamp
                                200.0\t2022-01-03T12:00:00.000000Z
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testNoopCastNested() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE cast(cast(timestamp AS timestamp) AS timestamp) IN '2022-01-03'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testNarrowingCastSubMicroPreserved() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades_ns (price DOUBLE, timestamp TIMESTAMP_NS) TIMESTAMP(timestamp) PARTITION BY DAY;");
            execute("INSERT INTO trades_ns VALUES " +
                    "(100, '2022-01-02T23:59:59.999999500Z')," +
                    "(200, '2022-01-03T00:00:00.000000500Z');");
            // narrowing nano -> micro truncates the sub-microsecond bits, so the inverse is SUPERSET
            // and keeps the filter: the row just below midnight is scanned but filtered out, the one
            // just above is kept
            assertQuery("SELECT * FROM trades_ns WHERE cast(timestamp AS timestamp) >= '2022-01-03'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades_ns")
                    .withPlanContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T00:00:00.000000500Z
                            """);
        });
    }

    @Test
    public void testNotBetweenFallback() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // a negated BETWEEN is not pushed onto the timestamp axis; it stays a row filter
            assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) NOT BETWEEN '2022-01-02' AND '2022-01-03'")
                    .timestamp("timestamp")
                    .withPlanContaining("Frame forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            100.0\t2022-01-01T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testNotEqualsFallback() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // a negated predicate is not pushed onto the timestamp axis; it stays a row filter
            assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) != '2022-01-03'")
                    .timestamp("timestamp")
                    .withPlanContaining("Frame forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            100.0\t2022-01-01T12:00:00.000000Z
                            150.0\t2022-01-02T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testNotInFallback() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // a negated IN is not pushed onto the timestamp axis; it stays a row filter
            assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) NOT IN '2022-01-03'")
                    .timestamp("timestamp")
                    .withPlanContaining("Frame forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            100.0\t2022-01-01T12:00:00.000000Z
                            150.0\t2022-01-02T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testNullBound() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) >= null")
                    .timestamp("timestamp")
                    .returns("price\ttimestamp\n");
        });
    }

    @Test
    public void testNullBoundWithSiblingConjunct() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // the null bound makes the whole conjunction empty even alongside a matchable sibling
            assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) >= null AND price > 0")
                    .timestamp("timestamp")
                    .returns("price\ttimestamp\n");
        });
    }

    @Test
    public void testPgCastComparison() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE timestamp::timestamp >= '2022-01-02' AND timestamp::timestamp < '2022-01-04'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            150.0\t2022-01-02T12:00:00.000000Z
                            200.0\t2022-01-03T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testRuntimeBoundWithFalseSibling() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(1_641_168_000_000_000L); // 2022-01-03T00:00:00Z
            try {
                createTrades();
                // the runtime predicate registers a deferred inverter, then the always-false
                // sibling makes the model empty before it is built; the inverter must be freed,
                // not leaked, and the result must be empty
                assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) >= now() AND timestamp::long = null")
                        .timestamp("timestamp")
                        .returns("price\ttimestamp\n");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testRuntimeNullBoundIsEmpty() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, Numbers.LONG_NULL);
            assertQuery("SELECT * FROM trades WHERE date_trunc('day', timestamp) >= $1")
                    .timestamp("timestamp")
                    .returns("price\ttimestamp\n");
        });
    }

    @Test
    public void testSubLongConstant() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE timestamp - 86_400_000_000 >= '2022-01-03'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testSubLongRuntimeNow() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(1_641_081_600_000_000L); // 2022-01-02T00:00:00Z
            try {
                createTrades();
                assertQuery("SELECT * FROM trades WHERE timestamp - 86_400_000_000 >= now()")
                        .timestamp("timestamp")
                        .withPlanContaining("Interval forward scan on: trades")
                        .returns("""
                                price\ttimestamp
                                200.0\t2022-01-03T12:00:00.000000Z
                                250.0\t2022-01-04T12:00:00.000000Z
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testTimestampCeilDay() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE timestamp_ceil('d', timestamp) >= '2022-01-04'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testTimestampCeilMonthFallsBack() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // ceil by month is not epoch-aligned, so the arithmetic inverse cannot apply
            assertQuery("SELECT * FROM trades WHERE timestamp_ceil('M', timestamp) >= '2022-02-01'")
                    .timestamp("timestamp")
                    .withPlanContaining("Frame forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            100.0\t2022-01-01T12:00:00.000000Z
                            150.0\t2022-01-02T12:00:00.000000Z
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testTimestampCeilHour() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE timestamp_ceil('h', timestamp) >= '2022-01-03T13:00:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testTimestampCeilNearMaxBound() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // A bare TIMESTAMP (micros) designated column is capped at 9999-12-31, well below
            // topBucket (year 294247), so open-lower predicates prune filter-free.
            assertQuery("SELECT * FROM trades WHERE timestamp_ceil('d', timestamp) <= 9223372036854775806")
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            100.0\t2022-01-01T12:00:00.000000Z
                            150.0\t2022-01-02T12:00:00.000000Z
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);

            assertQuery("SELECT * FROM trades WHERE timestamp_ceil('d', timestamp) <= '2022-01-03'")
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            100.0\t2022-01-01T12:00:00.000000Z
                            150.0\t2022-01-02T12:00:00.000000Z
                            """);

            assertQuery("SELECT * FROM trades WHERE timestamp_ceil('d', timestamp) < '2022-01-03'")
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            100.0\t2022-01-01T12:00:00.000000Z
                            """);

            assertQuery("SELECT * FROM trades WHERE timestamp_ceil('d', timestamp) >= '2022-01-03' AND timestamp_ceil('d', timestamp) <= '2022-01-04'")
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            150.0\t2022-01-02T12:00:00.000000Z
                            200.0\t2022-01-03T12:00:00.000000Z
                            """);

            // Runtime upper bound on bare micros prunes with the inverter and keeps the residual filter.
            setCurrentMicros(MicrosTimestampDriver.floor("2022-01-03T12:00:00.000000Z"));
            try {
                assertQuery("SELECT * FROM trades WHERE timestamp_ceil('d', timestamp) <= now()")
                        .noLeakCheck()
                        .timestamp("timestamp")
                        .withPlanContaining("Interval forward scan on: trades")
                        .withPlanContaining("intervals: [(\"MIN\",\"2022-01-02T23:59:59.999999Z\")]")
                        .returns("""
                                price\ttimestamp
                                100.0\t2022-01-01T12:00:00.000000Z
                                150.0\t2022-01-02T12:00:00.000000Z
                                """);
            } finally {
                setCurrentMicros(-1);
            }

            // Extreme negative bound whose floorDiv overflows falls back cleanly to a residual filter.
            assertQuery("SELECT * FROM trades WHERE timestamp_ceil('d', timestamp) <= (-9223372036854775807L)::TIMESTAMP")
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .withPlanContaining("Frame forward scan on: trades")
                    .withPlanContaining("filter:")
                    .returns("price\ttimestamp\n");
        });
    }

    @Test
    public void testTimestampCeilNegativeShiftAndComposedMicrosWrap() throws Exception {
        assertMemoryLeak(() -> {
            // Regression for Nanos.ceilDD / Micros.ceilDD / getYear on negative-shifted designated
            // timestamps: monotonic pruning must agree with a non-designated twin column both near
            // Long.MIN_VALUE and at pre-1970 year-end boundaries (e.g. 1964-12-31).
            execute("CREATE TABLE t_neg_ns (id INT, ts TIMESTAMP_NS, ts2 TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY YEAR");
            execute("""
                    INSERT INTO t_neg_ns VALUES
                        (1, '1970-01-01T00:00:00.000000000Z', '1970-01-01T00:00:00.000000000Z'),
                        (2, '1970-01-01T23:00:00.000000000Z', '1970-01-01T23:00:00.000000000Z'),
                        (3, '1970-01-02T23:00:00.000000000Z', '1970-01-02T23:00:00.000000000Z')
                    """);
            for (String pred : new String[]{
                    "timestamp_ceil('d', {col} - 9223372036854775807L) = (-9223286400000000000L)::TIMESTAMP_NS",
                    "timestamp_ceil('d', dateadd('d', -106751, {col})) = (-9223200000000000000L)::TIMESTAMP_NS",
                    "timestamp_ceil('d', dateadd('d', -1827, {col})) = '1965-01-01T00:00:00.000000000Z'::TIMESTAMP_NS",
                    "timestamp_ceil('d', dateadd('d', -1827, {col})) = '1965-01-02T00:00:00.000000000Z'::TIMESTAMP_NS",
                    "date_trunc('day', dateadd('d', -1827, {col})) = '1964-12-31T00:00:00.000000000Z'::TIMESTAMP_NS",
                    "year(dateadd('d', -1827, {col})) = 1964"
            }) {
                assertSqlCursors(
                        "SELECT id FROM t_neg_ns WHERE " + pred.replace("{col}", "ts2"),
                        "SELECT id FROM t_neg_ns WHERE " + pred.replace("{col}", "ts")
                );
            }
            assertQuery("SELECT id FROM t_neg_ns WHERE timestamp_ceil('d', dateadd('d', -1827, ts)) = '1965-01-01T00:00:00.000000000Z'::TIMESTAMP_NS")
                    .noLeakCheck()
                    .withPlanContaining("Interval forward scan on: t_neg_ns")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            id
                            1
                            2
                            """);

            execute("CREATE TABLE t_neg_us (id INT, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR");
            execute("""
                    INSERT INTO t_neg_us VALUES
                        (1, '1970-01-01T00:00:00.000000Z', '1970-01-01T00:00:00.000000Z'),
                        (2, '1970-01-01T23:00:00.000000Z', '1970-01-01T23:00:00.000000Z'),
                        (3, '1970-01-02T23:00:00.000000Z', '1970-01-02T23:00:00.000000Z'),
                        (4, '2262-04-11T23:47:00.000000Z', '2262-04-11T23:47:00.000000Z')
                    """);
            for (String pred : new String[]{
                    "timestamp_ceil('d', {col} - 9223372036854775807L) = (-9223372022400000000L)::TIMESTAMP",
                    "timestamp_ceil('d', dateadd('d', -1827, {col})) = '1965-01-01T00:00:00.000000Z'::TIMESTAMP",
                    "timestamp_ceil('d', dateadd('d', -1827, {col})) = '1965-01-02T00:00:00.000000Z'::TIMESTAMP",
                    "year(dateadd('d', -1827, {col})) = 1964",
                    // Composed expressions over a micros column can still reach topBucket and wrap,
                    // so open-lower predicates on them must keep the residual filter and match wrapped rows.
                    "timestamp_ceil('d', {col} + 9223372032000000000L) <= '1970-01-01'",
                    "timestamp_ceil('m', {col}::TIMESTAMP_NS) <= '1970-01-01'"
            }) {
                assertSqlCursors(
                        "SELECT id FROM t_neg_us WHERE " + pred.replace("{col}", "ts2"),
                        "SELECT id FROM t_neg_us WHERE " + pred.replace("{col}", "ts")
                );
            }
            assertQuery("SELECT id FROM t_neg_us WHERE timestamp_ceil('d', ts + 9223372032000000000L) <= '1970-01-01'")
                    .noLeakCheck()
                    .withPlanContaining("filter:")
                    .returns("""
                            id
                            1
                            2
                            3
                            4
                            """);
            assertQuery("SELECT id FROM t_neg_us WHERE timestamp_ceil('m', ts::TIMESTAMP_NS) <= '1970-01-01'")
                    .noLeakCheck()
                    .withPlanContaining("filter:")
                    .returns("""
                            id
                            4
                            """);
        });
    }

    @Test
    public void testTimestampCeilWrappedBoundsAndNestedOpenUpper() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_ceil (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("""
                    INSERT INTO t_ceil VALUES
                    ('2022-01-02T12:00:00.000000Z', '2022-01-02T12:00:00.000000Z'),
                    ('2262-04-11T23:47:00.000000Z', '2262-04-11T23:47:00.000000Z')
                    """);
            // For fixedSize = 60_000_000_000L (1m in nanos), timestamp_ceil wraps the top partial
            // bucket [2262-04-11T23:47:00Z, Long.MAX_VALUE] to wrapped = -9_223_371_993_709_551_616L.
            // A finite BETWEEN bracketing wrapped must keep the residual filter and match that row.
            final String bracketSql = "SELECT count() FROM t_ceil WHERE timestamp_ceil('m', ts::TIMESTAMP_NS) "
                    + "BETWEEN -9_223_372_019_999_999_999L::TIMESTAMP_NS AND '2026-12-02T00:00:00.000000000Z'::TIMESTAMP_NS";
            final String bracketControlSql = "SELECT count() FROM t_ceil WHERE timestamp_ceil('m', ts2::TIMESTAMP_NS) "
                    + "BETWEEN -9_223_372_019_999_999_999L::TIMESTAMP_NS AND '2026-12-02T00:00:00.000000000Z'::TIMESTAMP_NS";
            assertQuery(bracketControlSql).noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");
            assertQuery(bracketSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("filter:")
                    .returns("count\n2\n");

            // A finite BETWEEN strictly below wrapped (lo <= wrapped && wrapped > hi) cannot match
            // the wrapped top bucket, so timestamp_ceil inverts it to an exact filter-free scan.
            assertQuery("SELECT count() FROM t_ceil WHERE timestamp_ceil('m', ts::TIMESTAMP_NS) "
                    + "BETWEEN -9_223_372_019_999_999_999L::TIMESTAMP_NS AND -9_223_372_000_000_000_000L::TIMESTAMP_NS")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanNotContaining("filter:")
                    .returns("count\n0\n");

            // A finite BETWEEN above wrapped (lo > wrapped) cannot match the wrapped top bucket,
            // so timestamp_ceil inverts it to an exact filter-free interval scan.
            assertQuery("SELECT count() FROM t_ceil WHERE timestamp_ceil('m', ts::TIMESTAMP_NS) BETWEEN '2022-01-01' AND '2022-01-03'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: t_ceil")
                    .withPlanNotContaining("filter:")
                    .returns("count\n1\n");

            // A nested timestamp_ceil without an inner widening cast keeps filter-free open-upper pruning.
            assertQuery("SELECT count() FROM t_ceil WHERE timestamp_ceil('m', dateadd('h', 1, ts)) >= '2022-01-01'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: t_ceil")
                    .withPlanNotContaining("filter:")
                    .returns("count\n2\n");

            // On a nested widening cast, an open upper bound on timestamp_ceil must keep hi open
            // and grade SUPERSET so an out-of-range row still throws ImplicitCastException.
            execute("CREATE TABLE t_ceil_ovf (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("""
                    INSERT INTO t_ceil_ovf VALUES
                    ('2022-01-02T12:00:00.000000Z'),
                    ('2300-01-01T00:00:00.000000Z')
                    """);
            assertExceptionNoLeakCheck(
                    "SELECT count() FROM t_ceil_ovf WHERE timestamp_ceil('m', ts::TIMESTAMP_NS) >= '2026-12-02T00:00:00.000000000Z'",
                    -1,
                    "inconvertible value"
            );
            assertExceptionNoLeakCheck(
                    "SELECT count() FROM t_ceil_ovf WHERE timestamp_floor('1d', timestamp_ceil('m', ts::TIMESTAMP_NS), '2026-12-02T00:00:00.000000000Z') >= '2026-12-01T00:00:00.000000000Z'",
                    -1,
                    "inconvertible value"
            );

            // An open-upper predicate with lo <= wrapped must decline (NONE) instead of capping
            // hi to topBucket - 1 and excluding the wrapping top partial bucket [topBucket, Long.MAX_VALUE].
            execute("CREATE TABLE t_ceil_ns (price DOUBLE, ts TIMESTAMP_NS, ts2 TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("""
                    INSERT INTO t_ceil_ns VALUES
                        (1, '2024-01-01T12:00:00.000000000Z', '2024-01-01T12:00:00.000000000Z'),
                        (2, '2024-01-02T12:00:00.000000000Z', '2024-01-02T12:00:00.000000000Z'),
                        (3, '2261-12-31T23:47:05.000000000Z', '2261-12-31T23:47:05.000000000Z')
                    """);
            final String allThreeRows = """
                    price\tts
                    1.0\t2024-01-01T12:00:00.000000000Z
                    2.0\t2024-01-02T12:00:00.000000000Z
                    3.0\t2261-12-31T23:47:05.000000000Z
                    """;
            for (String predicate : new String[]{
                    "timestamp_ceil('m', {col}) >= (-9_223_372_019_999_999_999L)::TIMESTAMP_NS",
                    "timestamp_ceil('m', {col} + 8_726_400_000_000_000L) >= (-9_223_372_019_999_999_999L)::TIMESTAMP_NS"
            }) {
                assertSqlCursors(
                        "SELECT price, ts FROM t_ceil_ns WHERE " + predicate.replace("{col}", "ts2"),
                        "SELECT price, ts FROM t_ceil_ns WHERE " + predicate.replace("{col}", "ts")
                );
                assertQuery("SELECT price, ts FROM t_ceil_ns WHERE " + predicate.replace("{col}", "ts"))
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("filter:")
                        .returns(allThreeRows);
            }

            // Open-lower finite-upper predicate and lo == -topBucket overflow decline to residual filter.
            assertQuery("SELECT price, ts FROM t_ceil_ns WHERE timestamp_ceil('m', ts) <= '2024-01-02T00:00:00.000000000Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .returns("""
                            price\tts
                            1.0\t2024-01-01T12:00:00.000000000Z
                            """);
            assertQuery("SELECT count() FROM t_ceil_ns WHERE timestamp_ceil('m', ts) BETWEEN (-9_223_372_020_000_000_000L)::TIMESTAMP_NS AND (-9_223_372_000_000_000_000L)::TIMESTAMP_NS")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("filter:")
                    .returns("count\n0\n");

            // Double-open probe in TimestampCeilFunction must not clip hi and break runtime pruning
            // of inner positive shifts on TIMESTAMP_NS.
            setCurrentMicros(MicrosTimestampDriver.floor("2024-01-02T00:00:00.000000Z"));
            try {
                assertQuery("SELECT price, ts FROM t_ceil_ns WHERE timestamp_ceil('h', dateadd('h', 1, ts)) >= now()")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_ceil_ns")
                        .returns("""
                                price\tts
                                2.0\t2024-01-02T12:00:00.000000000Z
                                3.0\t2261-12-31T23:47:05.000000000Z
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testTimestampFloorUnderflowPruningAndOpenLower() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Static single-interval IN, =, and >= over underflowing zero-origin floors must
            //    keep the residual filter and match the non-designated oracle.
            execute("CREATE TABLE t_ns (price DOUBLE, ts TIMESTAMP_NS, ts2 TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("INSERT INTO t_ns VALUES (1, '2026-01-01T00:00:00.000000000Z', '2026-01-01T00:00:00.000000000Z');");
            final String nsRow = """
                    price\tts
                    1.0\t2026-01-01T00:00:00.000000000Z
                    """;
            for (String predicate : new String[]{
                    "timestamp_floor('96356d', dateadd('d', 90000, {c})) IN '2026-12-04'",
                    "timestamp_floor('96356d', dateadd('d', 90000, {c})) = '2026-12-04T23:34:33.709551616Z'::TIMESTAMP_NS",
                    "timestamp_floor('96356d', dateadd('d', 90000, {c})) >= '2026-12-04'",
                    "timestamp_floor('96356d', dateadd('d', 90000, {c}), null, '00:00', 'Europe/London') IN '2026-12-04'",
                    "timestamp_floor('2315555h', dateadd('d', 90000, {c}), null, '00:00', 'Europe/London') IN '1970-01-01'",
                    "timestamp_floor_utc('96356d', dateadd('d', 90000, {c}), null, '00:00', '+02:00') IN '2026-12-04'"
            }) {
                assertSqlCursors(
                        "SELECT price, ts FROM t_ns WHERE " + predicate.replace("{c}", "ts2"),
                        "SELECT price, ts FROM t_ns WHERE " + predicate.replace("{c}", "ts")
                );
                assertQuery("SELECT price, ts FROM t_ns WHERE " + predicate.replace("{c}", "ts"))
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("filter:")
                        .returns(nsRow);
            }

            // 2. Fixed-offset +02:00 and named-TZ Europe/London on ts::TIMESTAMP_NS (shiftInputFloor == 0),
            //    plus negRem == -1 ('7n') where localTimestamp == Long.MIN_VALUE hits floor(Long.MIN_VALUE) directly.
            execute("CREATE TABLE t_easy (price DOUBLE, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("""
                    INSERT INTO t_easy VALUES
                        (1, '2262-04-11T21:47:16.854775Z', '2262-04-11T21:47:16.854775Z'),
                        (2, '2262-04-11T23:00:00.000000Z', '2262-04-11T23:00:00.000000Z')""");
            final String row2 = """
                    price\tts
                    2.0\t2262-04-11T23:00:00.000000Z
                    """;
            for (String predicate : new String[]{
                    "timestamp_floor('5d', {c}::TIMESTAMP_NS, null, '00:00', '+02:00') IN '2262-04-08'",
                    "timestamp_floor('5d', {c}::TIMESTAMP_NS, null, '00:00', '+02:00') = '2262-04-08T23:34:33.709551616Z'::TIMESTAMP_NS",
                    "timestamp_floor('5d', {c}::TIMESTAMP_NS, null, '00:00', 'Europe/London') IN '2262-04-08'"
            }) {
                assertSqlCursors(
                        "SELECT price, ts FROM t_easy WHERE " + predicate.replace("{c}", "ts2"),
                        "SELECT price, ts FROM t_easy WHERE " + predicate.replace("{c}", "ts")
                );
                assertQuery("SELECT price, ts FROM t_easy WHERE " + predicate.replace("{c}", "ts"))
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("filter:")
                        .returns(row2);
            }
            // Row 1: 2262-04-11T21:47:16.854775Z * 1000 + 808ns + 2h == Long.MIN_VALUE;
            // floorNS(Long.MIN_VALUE, 7) wraps to Long.MAX_VALUE - 5 = 9_223_372_036_854_775_802L.
            final String negRem1Pred = "timestamp_floor('7n', {c}::TIMESTAMP_NS + 808L, null, '00:00', '+02:00') = 9_223_372_036_854_775_802L::TIMESTAMP_NS";
            assertSqlCursors(
                    "SELECT price, ts FROM t_easy WHERE " + negRem1Pred.replace("{c}", "ts2"),
                    "SELECT price, ts FROM t_easy WHERE " + negRem1Pred.replace("{c}", "ts")
            );
            assertQuery("SELECT price, ts FROM t_easy WHERE " + negRem1Pred.replace("{c}", "ts"))
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .returns("""
                            price\tts
                            1.0\t2262-04-11T21:47:16.854775Z
                            """);

            // 3. Open-lower <= over underflowing floors must cap lo at firstValidBucket so rows that
            //    wrap positive (> hi) or clamp to LONG_NULL (SQL NULL) are never returned as false positives.
            execute("CREATE TABLE t_micro (price DOUBLE, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("INSERT INTO t_micro VALUES (1, '1970-01-01T00:00:00.000000Z', '1970-01-01T00:00:00.000000Z');");
            final String empty = "price\tts\n";
            for (String predicate : new String[]{
                    "timestamp_floor('106741595d', dateadd('d', -106750000, {c})) <= '1969-12-31'",
                    "timestamp_floor('106741595d', dateadd('d', -106750000, {c}), null) <= '1969-12-31'",
                    "timestamp_floor('106741595d', dateadd('d', -106750000, {c}), null, '00:00', '-02:00') <= '1969-12-31'",
                    "timestamp_floor('y', dateadd('d', -106751991, {c})) <= '1969-12-31'",
                    "date_trunc('month', dateadd('d', -106751991, {c})) <= '1969-12-31'",
                    "timestamp_floor('8U', dateadd('d', -106751991, {c}) - 14_454_775_807L) <= '1969-12-31'"
            }) {
                assertSqlCursors(
                        "SELECT price, ts FROM t_micro WHERE " + predicate.replace("{c}", "ts2"),
                        "SELECT price, ts FROM t_micro WHERE " + predicate.replace("{c}", "ts")
                );
                assertQuery("SELECT price, ts FROM t_micro WHERE " + predicate.replace("{c}", "ts"))
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanNotContaining("filter:")
                        .returns(empty);
            }
            // Open-lower <= on a wrapping positive-offset or named-TZ floor over negative-shifted micros keeps the residual filter.
            for (String predicate : new String[]{
                    "timestamp_floor('106741595d', dateadd('d', -106750000, {c}), null, '00:00', '+02:00') <= '1969-12-31'",
                    "timestamp_floor('106741595d', dateadd('d', -106750000, {c}), null, '00:00', 'Europe/London') <= '1969-12-31'",
                    // America/New_York has maxTailOffset <= 0 so shiftWrapsIntoRange stays false and the
                    // open-lower floor-underflow guard disables tryFloorNamedTzExact directly.
                    "timestamp_floor('106741595d', dateadd('d', -106750000, {c}), null, '00:00', 'America/New_York') <= '1969-12-31'"
            }) {
                assertSqlCursors(
                        "SELECT price, ts FROM t_micro WHERE " + predicate.replace("{c}", "ts2"),
                        "SELECT price, ts FROM t_micro WHERE " + predicate.replace("{c}", "ts")
                );
                assertQuery("SELECT price, ts FROM t_micro WHERE " + predicate.replace("{c}", "ts"))
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("filter:")
                        .returns(empty);
            }

            // 4. Open-lower <= over an inner widening cast that underflows must keep lo open (SUPERSET
            //    or NONE) so out-of-range micro rows still throw ImplicitCastException.
            for (String predicate : new String[]{
                    "timestamp_floor('d', (ts - 10_000_000_000_000_000L)::TIMESTAMP_NS) <= '2026-01-01'",
                    "timestamp_floor('y', (ts - 10_000_000_000_000_000L)::TIMESTAMP_NS) <= '2026-01-01'",
                    "timestamp_floor('5d', (ts - 10_000_000_000_000_000L)::TIMESTAMP_NS) <= '2026-01-01'",
                    "timestamp_floor('5d', (ts - 10_000_000_000_000_000L)::TIMESTAMP_NS, null) <= '2026-01-01'",
                    "timestamp_floor('5d', (ts - 10_000_000_000_000_000L)::TIMESTAMP_NS, null, '00:00', '+02:00') <= '2026-01-01'"
            }) {
                assertExceptionNoLeakCheck(
                        "SELECT count() FROM t_micro WHERE " + predicate,
                        -1,
                        "inconvertible value"
                );
            }
            // Fixed negative shift with hasOpenLowerCastUnderflow() and floor-only underflow (no shift
            // underflow) declines floorPreimageShifted to SUPERSET and keeps the residual filter.
            final String castNegShiftPred = "timestamp_floor('50000d', dateadd('d', -106750, timestamp_floor('1m', {c})::TIMESTAMP_NS), null, '00:00', '-02:00') <= '1969-12-31'";
            assertSqlCursors(
                    "SELECT price, ts FROM t_micro WHERE " + castNegShiftPred.replace("{c}", "ts2"),
                    "SELECT price, ts FROM t_micro WHERE " + castNegShiftPred.replace("{c}", "ts")
            );
            assertQuery("SELECT price, ts FROM t_micro WHERE " + castNegShiftPred.replace("{c}", "ts"))
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .returns(empty);
            // Non-underflowing named-TZ exact inversion (single DST segment) and stacked non-negative
            // floor/ceil chains stay filter-free.
            final String rowMicro = """
                    price\tts
                    1.0\t1970-01-01T00:00:00.000000Z
                    """;
            for (String predicate : new String[]{
                    "timestamp_floor('5d', {c}, null, '00:00', 'Europe/London') = '1970-01-01T00:00:00.000000Z'",
                    // In 1970-01-01 Europe/London observed UTC+1 (British Standard Time), so local 01:00 floors to 00:56 for 7m.
                    "timestamp_floor('7m', {c}, null, '00:00', 'Europe/London') = '1970-01-01T00:56:00.000000Z'",
                    "timestamp_floor('1h', timestamp_floor('1m', timestamp_ceil('h', {c})), '2026-01-01') <= '2026-01-01'"
            }) {
                assertSqlCursors(
                        "SELECT price, ts FROM t_micro WHERE " + predicate.replace("{c}", "ts2"),
                        "SELECT price, ts FROM t_micro WHERE " + predicate.replace("{c}", "ts")
                );
                assertQuery("SELECT price, ts FROM t_micro WHERE " + predicate.replace("{c}", "ts"))
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanNotContaining("filter:")
                        .returns(rowMicro);
            }
        });
    }

    @Test
    public void testTimestampFloorComposedMinOutputPreservesPruning() throws Exception {
        // Non-wrapping inner shifts, fixed/named timezones, and non-underflowing inner floors
        // report tight lower bounds via minOutputTimestamp() so outer zero-origin floors do not
        // fall back to full table scans on open-lower <= predicates, while wrapping or non-const
        // inner shifts remain conservative.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_micro (price DOUBLE, ts TIMESTAMP, ts2 TIMESTAMP, k LONG) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("""
                    INSERT INTO t_micro VALUES
                        (1, '2025-06-15T12:00:00.000000Z', '2025-06-15T12:00:00.000000Z', 7_200_000_000L),
                        (2, '2026-06-15T12:00:00.000000Z', '2026-06-15T12:00:00.000000Z', 7_200_000_000L);""");
            final String row2025 = """
                    price\tts
                    1.0\t2025-06-15T12:00:00.000000Z
                    """;
            for (String predicate : new String[]{
                    "timestamp_floor('15m', to_timezone({c}, '+02:00')) <= '2026-01-01'",
                    "timestamp_floor('15m', to_timezone({c}, '-02:00')) <= '2026-01-01'",
                    "timestamp_floor('15m', to_timezone({c}, 'Europe/Berlin')) <= '2026-01-01'",
                    "timestamp_floor('15m', to_utc({c}, 'Europe/London')) <= '2026-01-01'",
                    "timestamp_floor('15m', {c} + 7_200_000_000L) <= '2026-01-01'",
                    "timestamp_floor('15m', {c} - 7_200_000_000L) <= '2026-01-01'",
                    "timestamp_floor('d', date_trunc('hour', dateadd('h', -1, {c}))) <= '2026-01-01'",
                    "timestamp_floor('1d', timestamp_floor('15m', dateadd('h', -1, {c}))) <= '2026-01-01'",
                    "timestamp_floor('1d', timestamp_floor('15m', dateadd('h', -1, {c}), null)) <= '2026-01-01'",
                    "timestamp_floor('1d', timestamp_floor('1U', dateadd('h', -1, {c}), null)) <= '2026-01-01'"
            }) {
                assertSqlCursors(
                        "SELECT price, ts FROM t_micro WHERE " + predicate.replace("{c}", "ts2"),
                        "SELECT price, ts FROM t_micro WHERE " + predicate.replace("{c}", "ts")
                );
                assertQuery("SELECT price, ts FROM t_micro WHERE " + predicate.replace("{c}", "ts"))
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_micro")
                        .withPlanNotContaining("filter:")
                        .returns(row2025);
            }

            // Non-constant, runtime-constant bind, and null +/- operands stay conservative and keep the residual filter.
            bindVariableService.clear();
            bindVariableService.setLong(0, 7_200_000_000L);
            for (String predicate : new String[]{
                    "timestamp_floor('15m', {c} + k) <= '2026-01-01'",
                    "timestamp_floor('15m', {c} - k) <= '2026-01-01'",
                    "timestamp_floor('15m', {c} + $1) <= '2026-01-01'",
                    "timestamp_floor('15m', {c} - $1) <= '2026-01-01'",
                    "timestamp_floor('15m', {c} + null::long) <= '2026-01-01'",
                    "timestamp_floor('15m', {c} - null::long) <= '2026-01-01'"
            }) {
                assertSqlCursors(
                        "SELECT price, ts FROM t_micro WHERE " + predicate.replace("{c}", "ts2"),
                        "SELECT price, ts FROM t_micro WHERE " + predicate.replace("{c}", "ts")
                );
                assertQuery("SELECT price, ts FROM t_micro WHERE " + predicate.replace("{c}", "ts"))
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("filter:")
                        .returns(predicate.contains("null") ? "price\tts\n" : row2025);
            }

            // Inputs within 24h of Long.MIN_VALUE into to_timezone/to_utc remain conservative
            // (shiftedZoneFloor returns Long.MIN_VALUE + 1) and keep wrapped rows.
            execute("CREATE TABLE t_epoch (price DOUBLE, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("INSERT INTO t_epoch VALUES (1, '1970-01-01T00:00:00.000000Z', '1970-01-01T00:00:00.000000Z');");
            final String rowEpoch = """
                    price\tts
                    1.0\t1970-01-01T00:00:00.000000Z
                    """;
            for (String predicate : new String[]{
                    "timestamp_floor('106741595d', to_timezone(dateadd('d', -106751991, {c}), 'Europe/London')) IN '2026-12-05'",
                    "timestamp_floor('106741595d', to_utc(dateadd('d', -106751991, {c}), 'Europe/London')) IN '2026-12-05'"
            }) {
                assertSqlCursors(
                        "SELECT price, ts FROM t_epoch WHERE " + predicate.replace("{c}", "ts2"),
                        "SELECT price, ts FROM t_epoch WHERE " + predicate.replace("{c}", "ts")
                );
                assertQuery("SELECT price, ts FROM t_epoch WHERE " + predicate.replace("{c}", "ts"))
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("filter:")
                        .returns(rowEpoch);
            }

            // On TIMESTAMP_NS, non-positive tail forward shifts stay filter-free on open-lower <=,
            // while positive tail forward shifts (which can wrap Long.MAX_VALUE) stay conservative.
            execute("CREATE TABLE t_ns (price DOUBLE, ts TIMESTAMP_NS, ts2 TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("""
                    INSERT INTO t_ns VALUES
                        (1, '2025-06-15T12:00:00.000000000Z', '2025-06-15T12:00:00.000000000Z'),
                        (2, '2026-06-15T12:00:00.000000000Z', '2026-06-15T12:00:00.000000000Z');""");
            final String row2025Ns = """
                    price\tts
                    1.0\t2025-06-15T12:00:00.000000000Z
                    """;
            for (String predicate : new String[]{
                    "timestamp_floor('15m', to_timezone({c}, '-02:00')) <= '2026-01-01'",
                    "timestamp_floor('15m', to_timezone({c}, 'America/New_York')) <= '2026-01-01'",
                    "timestamp_floor('15m', to_utc({c}, 'Europe/London')) <= '2026-01-01'"
            }) {
                assertSqlCursors(
                        "SELECT price, ts FROM t_ns WHERE " + predicate.replace("{c}", "ts2"),
                        "SELECT price, ts FROM t_ns WHERE " + predicate.replace("{c}", "ts")
                );
                assertQuery("SELECT price, ts FROM t_ns WHERE " + predicate.replace("{c}", "ts"))
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t_ns")
                        .withPlanNotContaining("filter:")
                        .returns(row2025Ns);
            }
            for (String predicate : new String[]{
                    "timestamp_floor('15m', to_timezone({c}, 'Europe/Berlin')) <= '2026-01-01'",
                    "timestamp_floor('15m', to_utc({c}, 'America/Los_Angeles')) <= '2026-01-01'"
            }) {
                assertSqlCursors(
                        "SELECT price, ts FROM t_ns WHERE " + predicate.replace("{c}", "ts2"),
                        "SELECT price, ts FROM t_ns WHERE " + predicate.replace("{c}", "ts")
                );
                assertQuery("SELECT price, ts FROM t_ns WHERE " + predicate.replace("{c}", "ts"))
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("filter:")
                        .returns(row2025Ns);
            }
        });
    }

    @Test
    public void testTimezoneOpenLowerWraparoundKeepsFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("INSERT INTO t VALUES (1, '2262-04-11T20:00:00.000000Z');");
            setCurrentMicros(parseMicros("2026-12-02T12:00:00.000000Z"));
            try {
                final String expected = """
                        price\tts
                        1.0\t2262-04-11T20:00:00.000000Z
                        """;
                final String[] predicates = {
                        "to_timezone(ts::TIMESTAMP_NS, 'Australia/Sydney') <= '2026-12-04T00:00:00.000000000Z'",
                        "to_timezone(ts::TIMESTAMP_NS, 'Australia/Sydney') <= now()",
                        "to_utc(ts::TIMESTAMP_NS, 'America/Los_Angeles') <= '2026-12-04T00:00:00.000000000Z'",
                        "dateadd('s', -1, ts::TIMESTAMP_NS, 'Pacific/Kiritimati') <= '2026-12-04T00:00:00.000000000Z'",
                        "timestamp_floor('1h', ts::TIMESTAMP_NS, null, '00:00', 'Australia/Sydney') <= '2026-12-04T00:00:00.000000000Z'",
                        "timestamp_floor('7m', ts::TIMESTAMP_NS, null, '00:00', 'Australia/Sydney') <= '2026-12-04T00:00:00.000000000Z'",
                        "timestamp_floor('1h', ts::TIMESTAMP_NS, null, '00:00', '+10:00') <= '2026-12-04T00:00:00.000000000Z'",
                        "timestamp_floor('1d', to_timezone(ts::TIMESTAMP_NS, 'Australia/Sydney'), '2026-12-02T00:00:00.000000000Z') IN '2026-12-02;2d'",
                        "timestamp_floor('1d', ts::TIMESTAMP_NS, '2026-12-02T00:00:00.000000000Z', '00:00', '+10:00') IN '2026-12-02;2d'",
                        "timestamp_floor('1d', ts::TIMESTAMP_NS, '2026-12-02T00:00:00.000000000Z', '00:00', 'Australia/Sydney') IN '2026-12-02;2d'",
                        "timestamp_floor_utc('1d', ts::TIMESTAMP_NS, '2026-12-02T00:00:00.000000000Z', '00:00', '+10:00') IN '2026-12-01;3d'"
                };
                for (String predicate : predicates) {
                    assertQuery("SELECT * FROM t WHERE " + predicate)
                            .noLeakCheck()
                            .timestamp("ts")
                            .withPlanContaining("filter:")
                            .returns(expected);
                }
                // Direct TIMESTAMP (micros) cannot wrap under a named zone: stays EXACT and
                // filter-free for sub-second microsecond units, and falls back to a filter when
                // the upper bound overflows floorPreimageShifted.
                assertQuery("SELECT * FROM t WHERE timestamp_floor('500000U', ts, null, '00:00', 'Australia/Sydney') >= '2026-12-02T00:00:00.000000Z'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: t")
                        .withPlanNotContaining("filter:")
                        .returns(expected);
                assertQuery("SELECT * FROM t WHERE timestamp_floor('1h', ts, null, '00:00', 'Australia/Sydney') <= 9223372036854775806")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("filter:")
                        .returns(expected);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testTimezoneNanoNonWrappingZonesKeepPruning() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tn (price DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY;");
            execute("""
                    INSERT INTO tn VALUES
                        (1, '2026-12-01T12:00:00.000000000Z'),
                        (2, '2026-12-02T12:00:00.000000000Z'),
                        (3, '2026-12-05T12:00:00.000000000Z')""");
            setCurrentMicros(parseMicros("2026-12-02T12:00:00.000000Z"));
            try {
                final String expectedRow1 = """
                        price\tts
                        1.0\t2026-12-01T12:00:00.000000000Z
                        """;
                final String expectedRows12 = """
                        price\tts
                        1.0\t2026-12-01T12:00:00.000000000Z
                        2.0\t2026-12-02T12:00:00.000000000Z
                        """;
                // Zones whose tail forward shift near Long.MAX_VALUE is <= 0 cannot wrap past
                // Long.MAX_VALUE on a direct TIMESTAMP_NS column (ts >= 0), so open-lower
                // predicates stay EXACT and filter-free.
                final String[] exactRow1Predicates = {
                        "to_timezone(ts, 'America/New_York') <= '2026-12-02T00:00:00.000000000Z'",
                        "to_timezone(ts, 'Etc/UTC') <= '2026-12-02T00:00:00.000000000Z'",
                        "to_utc(ts, 'Europe/London') <= '2026-12-02T00:00:00.000000000Z'",
                        "to_utc(ts, 'Australia/Sydney') <= '2026-12-02T00:00:00.000000000Z'",
                        "timestamp_floor('1h', ts, null, '00:00', 'America/New_York') <= '2026-12-02T00:00:00.000000000Z'"
                };
                for (String predicate : exactRow1Predicates) {
                    assertQuery("SELECT * FROM tn WHERE " + predicate)
                            .noLeakCheck()
                            .timestamp("ts")
                            .withPlanContaining("Interval forward scan on: tn")
                            .withPlanNotContaining("filter:")
                            .returns(expectedRow1);
                }
                final String[] exactOriginPredicates = {
                        "timestamp_floor('1d', to_timezone(ts, 'America/New_York'), '2026-12-02T00:00:00.000000000Z') IN '2026-12-02'",
                        "timestamp_floor('1d', to_utc(ts, 'Europe/London'), '2026-12-02T00:00:00.000000000Z') IN '2026-12-02'",
                        "timestamp_floor('1d', to_utc(ts, 'Australia/Sydney'), '2026-12-02T00:00:00.000000000Z') IN '2026-12-02'",
                        "timestamp_floor('1d', timestamp_floor('1h', ts, null, '00:00', 'America/New_York'), '2026-12-02T00:00:00.000000000Z') IN '2026-12-02'"
                };
                for (String predicate : exactOriginPredicates) {
                    assertQuery("SELECT * FROM tn WHERE " + predicate)
                            .noLeakCheck()
                            .timestamp("ts")
                            .withPlanContaining("Interval forward scan on: tn")
                            .withPlanNotContaining("filter:")
                            .returns(expectedRows12);
                }
                // Direct TIMESTAMP_NS open-upper >= on a non-wrapping zone stays EXACT and filter-free.
                assertQuery("SELECT * FROM tn WHERE timestamp_floor('1h', ts, null, '00:00', 'America/New_York') >= '2026-12-02T00:00:00.000000000Z'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: tn")
                        .withPlanNotContaining("filter:")
                        .returns("""
                                price\tts
                                2.0\t2026-12-02T12:00:00.000000000Z
                                3.0\t2026-12-05T12:00:00.000000000Z
                                """);
                // timestamp_floor_utc on TIMESTAMP_NS: sub-day uses standardOffset (-5h <= 0) and
                // keeps interval pruning, while day-or-larger subtracts a potentially different DST
                // offset (+1h net shift) and declines open-lower interval pruning to guard wraparound.
                assertQuery("SELECT * FROM tn WHERE timestamp_floor_utc('1h', ts, null, '00:00', 'America/New_York') <= '2026-12-02T00:00:00.000000000Z'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: tn")
                        .withPlanContaining("filter:")
                        .returns(expectedRow1);
                assertQuery("SELECT * FROM tn WHERE timestamp_floor_utc('1d', ts, null, '00:00', 'America/New_York') <= '2026-12-02T00:00:00.000000000Z'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanNotContaining("Interval forward scan on: tn")
                        .withPlanContaining("filter:")
                        .returns(expectedRow1);
                // Runtime bound on non-wrapping zone still prunes partitions via Interval forward scan
                // while retaining the residual filter.
                assertQuery("SELECT * FROM tn WHERE to_timezone(ts, 'America/New_York') <= now()")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: tn")
                        .withPlanContaining("filter:")
                        .returns(expectedRows12);
                assertQuery("SELECT * FROM tn WHERE to_timezone(ts, 'America/New_York') <= (SELECT min(ts) FROM tn)")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: tn")
                        .withPlanContaining("filter:")
                        .returns(expectedRow1);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testTimezoneOpenUpperSeasonAndFloorWraparound() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Open-upper >= on ts::TIMESTAMP_NS where ref's season differs from Long.MAX_VALUE's
            //    season (2262-04-11): Australia/Sydney is +11h in Dec vs +10h in Apr 2262;
            //    America/Los_Angeles is -8h in Jan vs -7h in Apr 2262.
            execute("CREATE TABLE t (price DOUBLE, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("""
                    INSERT INTO t VALUES
                        (1, '2262-04-11T13:17:16.000000Z', '2262-04-11T13:17:16.000000Z'),
                        (2, '2262-04-11T16:17:16.000000Z', '2262-04-11T16:17:16.000000Z')""");
            assertQuery("SELECT price, ts FROM t WHERE to_timezone(ts::TIMESTAMP_NS, 'Australia/Sydney') >= '2026-12-02T00:00:00.000000000Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .returns("""
                            price\tts
                            1.0\t2262-04-11T13:17:16.000000Z
                            """);
            assertQuery("SELECT price, ts FROM t WHERE to_utc(ts::TIMESTAMP_NS, 'America/Los_Angeles') >= '2026-01-15T00:00:00.000000000Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .returns("""
                            price\tts
                            1.0\t2262-04-11T13:17:16.000000Z
                            2.0\t2262-04-11T16:17:16.000000Z
                            """);

            // Nested ts::TIMESTAMP_NS with a non-wrapping zone (America/New_York, maxTailOffset = -4h)
            // takes the isNested && !hasUpperWrapRisk arm in tryZoneOffsetExact, while CastTimestampToTimestamp
            // still retains the filter for hi == Long.MAX_VALUE so out-of-range micros still throw.
            assertQuery("SELECT price, ts FROM t WHERE to_timezone(ts::TIMESTAMP_NS, 'America/New_York') >= '2026-12-02T00:00:00.000000000Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .returns("""
                            price\tts
                            1.0\t2262-04-11T13:17:16.000000Z
                            2.0\t2262-04-11T16:17:16.000000Z
                            """);

            // Adding a row beyond year 2262 must still surface the cast overflow error instead of
            // truncating hi and silently pruning the row away.
            execute("INSERT INTO t VALUES (3, '3000-01-01T00:00:00.000000Z', '3000-01-01T00:00:00.000000Z');");
            assertExceptionNoLeakCheck(
                    "SELECT price, ts FROM t WHERE to_timezone(ts::TIMESTAMP_NS, 'Australia/Sydney') >= '2026-12-02T00:00:00.000000000Z'",
                    0,
                    "inconvertible value:"
            );
            execute("DROP TABLE t;");

            // 2. Open-upper >= on timestamp_floor over dateadd('d', 103819094, ts) wraps
            //    '9999-12-31T23:59:59Z' negative; floorPreimageShifted must not leave hi open as
            //    EXACT and falsely return the wrapped row.
            execute("CREATE TABLE t (price DOUBLE, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("INSERT INTO t VALUES (1, '9999-12-31T23:59:59.000000Z', '9999-12-31T23:59:59.000000Z');");
            final String empty = "price\tts\n";
            for (String predicate : new String[]{
                    "timestamp_floor('1h', dateadd('d', 103819094, ts), null, '00:00', 'Australia/Sydney') >= '2026-12-02T00:00:00.000000Z'",
                    "timestamp_floor('1h', dateadd('d', 103819094, ts), null, '00:00', '+10:00') >= '2026-12-02T00:00:00.000000Z'"
            }) {
                assertQuery("SELECT price, ts FROM t WHERE " + predicate)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("filter:")
                        .returns(empty);
            }
        });
    }

    @Test
    public void testTimezoneNestedNegativeUnderflowKeepsFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (price DOUBLE, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("""
                    INSERT INTO t VALUES
                        (1, '1970-01-01T00:00:00.000000Z', '1970-01-01T00:00:00.000000Z'),
                        (2, '1970-01-01T00:30:00.000000Z', '1970-01-01T00:30:00.000000Z'),
                        (3, '1970-01-01T00:56:00.000000Z', '1970-01-01T00:56:00.000000Z')""");
            // dateadd('d', -106751991, '1970-01-01T00:00:00Z') = Long.MIN_VALUE + 4h0m54.775808s.
            // An outer negative shift > 4h0m54.775808s underflows Long.MIN_VALUE and wraps near
            // Long.MAX_VALUE, satisfying >= '1969-12-31T00:00:00Z'.
            final String[] underflowPredicates = {
                    "to_timezone(dateadd('d', -106751991, {col}), 'America/Los_Angeles') >= '1969-12-31T00:00:00.000000Z'",
                    "to_timezone(dateadd('d', -106751991, {col}), '-08:00') >= '1969-12-31T00:00:00.000000Z'",
                    "to_utc(dateadd('d', -106751991, {col}), 'Australia/Sydney') >= '1969-12-31T00:00:00.000000Z'",
                    "timestamp_floor('1h', dateadd('d', -106751991, {col}), null, '00:00', 'America/Los_Angeles') >= '1969-12-31T00:00:00.000000Z'",
                    "timestamp_floor('1h', dateadd('d', -106751991, {col}), null, '00:00', '-08:00') >= '1969-12-31T00:00:00.000000Z'",
                    "dateadd('h', -8, dateadd('d', -106751991, {col})) >= '1969-12-31T00:00:00.000000Z'",
                    "dateadd('s', -1, dateadd('d', -106751991, {col}), 'Pacific/Kiritimati') >= '1969-12-31T00:00:00.000000Z'",
                    "dateadd('s', 0, dateadd('d', -106751991, {col}), 'Pacific/Kiritimati') >= '1969-12-31T00:00:00.000000Z'",
                    "dateadd('d', -106751991, {col}) - 28_800_000_000 >= '1969-12-31T00:00:00.000000Z'",
                    "dateadd('d', -106751991, {col}) + (-28_800_000_000) >= '1969-12-31T00:00:00.000000Z'"
            };
            for (String predicate : underflowPredicates) {
                assertSqlCursors(
                        "SELECT price, ts FROM t WHERE " + predicate.replace("{col}", "ts2"),
                        "SELECT price, ts FROM t WHERE " + predicate.replace("{col}", "ts")
                );
                assertQuery("SELECT count() FROM t WHERE " + predicate.replace("{col}", "ts"))
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("filter:")
                        .returns("count\n3\n");
            }
            // Calendar negative add on a nested chain also declines open-upper inversion and keeps
            // the filter rather than extrapolating past Long.MIN_VALUE.
            assertSqlCursors(
                    "SELECT price, ts FROM t WHERE dateadd('M', -1, dateadd('d', -106751991, ts2)) >= '1969-12-31T00:00:00.000000Z'",
                    "SELECT price, ts FROM t WHERE dateadd('M', -1, dateadd('d', -106751991, ts)) >= '1969-12-31T00:00:00.000000Z'"
            );
            assertQuery("SELECT count() FROM t WHERE dateadd('M', -1, dateadd('d', -106751991, ts)) >= '1969-12-31T00:00:00.000000Z'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("filter:")
                    .returns("count\n0\n");
            // Nested and_offset pushdown (two stacked subqueries) must match the row-filter
            // spelling for both >= (declining negative underflow) and <= (keeping lo finite when
            // lo > minTimestamp so rows that wrapped near Long.MAX_VALUE are excluded).
            assertQuery("""
                    SELECT price FROM (
                        SELECT price, dateadd('h', -8, t1) t2 FROM (
                            SELECT price, dateadd('d', -106751991, ts) t1 FROM t
                        )
                    ) WHERE t2 >= '1969-12-31T00:00:00.000000Z'""")
                    .noLeakCheck()
                    .withPlanContaining("filter:")
                    .returns("""
                            price
                            1.0
                            2.0
                            3.0
                            """);
            assertQuery("""
                    SELECT price FROM (
                        SELECT price, dateadd('h', -8, t1) t2 FROM (
                            SELECT price, dateadd('d', -106751991, ts) t1 FROM t
                        )
                    ) WHERE t2 <= '1969-12-31T00:00:00.000000Z'""")
                    .noLeakCheck()
                    .withPlanContaining("1970-01-01T03:59:05.224193Z")
                    .returns("price\n");
            // Re-entrant WhereClauseParser.extract() via a scalar subquery saves and restores
            // andOffsetInputFloor while the inner table scan evaluates nested and_offset underflow.
            assertQuery("""
                    SELECT price, ts FROM t
                    WHERE ts <= (
                        SELECT t2 FROM (
                            SELECT price, dateadd('h', -8, t1) t2 FROM (
                                SELECT price, dateadd('d', -106751991, ts) t1 FROM t
                            )
                        ) WHERE t2 >= '1969-12-31T00:00:00.000000Z' AND price = 1
                    )""")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            price\tts
                            1.0\t1970-01-01T00:00:00.000000Z
                            2.0\t1970-01-01T00:30:00.000000Z
                            3.0\t1970-01-01T00:56:00.000000Z
                            """);

            // Exact LONG_NULL hit on row 1: (Long.MIN_VALUE + 14_454_775_808) - 14_454_775_808 == LONG_NULL,
            // which is SQL NULL and must NOT satisfy <= '2026-12-02'.
            assertQuery("SELECT price, ts FROM t WHERE dateadd('d', -106751991, ts) - 14_454_775_808 <= '2026-12-02T00:00:00.000000Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            price\tts
                            2.0\t1970-01-01T00:30:00.000000Z
                            3.0\t1970-01-01T00:56:00.000000Z
                            """);
            // Nested negative shift on fixed-offset floor open-lower: all 3 rows underflow to
            // positive values near Long.MAX_VALUE and must NOT satisfy <= '1969-12-31'.
            assertQuery("SELECT price, ts FROM t WHERE timestamp_floor('1h', dateadd('d', -106751991, ts), null, '00:00', '-08:00') <= '1969-12-31T00:00:00.000000Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .returns("price\tts\n");

            // Nested LMT trap: America/New_York has tail offset <= 0 (-4h), but near Long.MIN_VALUE
            // its LMT offset is -4h56m02s (not -5h EST or -4h EDT). Only row 3 ('00:56:00Z') stays
            // non-underflowed (Long.MIN_VALUE + 52s <= bound); rows 1 and 2 underflow past Long.MIN_VALUE.
            for (String bound : new String[]{"'2026-01-15T00:00:00.000000Z'", "'2026-07-15T00:00:00.000000Z'"}) {
                assertQuery("SELECT price, ts FROM t WHERE to_timezone(dateadd('d', -106751991, ts), 'America/New_York') <= " + bound)
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("filter:")
                        .returns("""
                                price\tts
                                3.0\t1970-01-01T00:56:00.000000Z
                                """);
            }
        });
    }

    @Test
    public void testDateAddWithTimezoneUnderflowAndWrapBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            // 1. TIMESTAMP_NS: Pacific/Honolulu LMT (-10:31:26) vs tail (-10:00) wraps 00:00:00Z
            //    to year 2262 while 01:00:00Z stays negative. Both 2-layer <= and static TICK
            //    IN '1969-01-01' must keep the row filter and exclude the wrapped row.
            execute("CREATE TABLE tn (price DOUBLE, ts TIMESTAMP_NS, ts2 TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tn VALUES
                        (1, '1970-01-01T00:00:00.000000000Z', '1970-01-01T00:00:00.000000000Z'),
                        (2, '1970-01-01T01:00:00.000000000Z', '1970-01-01T01:00:00.000000000Z'),
                        (3, '2025-01-01T12:00:00.000000000Z', '2025-01-01T12:00:00.000000000Z')""");
            final String expectedRows23 = """
                    price\tts
                    2.0\t1970-01-01T01:00:00.000000000Z
                    3.0\t2025-01-01T12:00:00.000000000Z
                    """;
            for (String predicate : new String[]{
                    "dateadd('s', -517300, dateadd('d', -106746, {col}), 'Pacific/Honolulu') <= '1969-01-01'",
                    "timestamp_floor('1d', dateadd('s', -517300, dateadd('d', -106746, {col}), 'Pacific/Honolulu'), '1969-01-01') IN '1969-01-01'"
            }) {
                assertSqlCursors(
                        "SELECT price, ts FROM tn WHERE " + predicate.replace("{col}", "ts2"),
                        "SELECT price, ts FROM tn WHERE " + predicate.replace("{col}", "ts")
                );
                assertQuery("SELECT price, ts FROM tn WHERE " + predicate.replace("{col}", "ts"))
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("filter:")
                        .returns(expectedRows23);
            }

            // Negative shift wrapping into a finite BETWEEN bound near Long.MAX_VALUE + shift
            // must decline interval pruning instead of dropping the matching epoch-0 row.
            final String wrappedBetween = "dateadd('d', -6, dateadd('s', -85300, dateadd('d', -106751, {col})), 'Pacific/Honolulu') BETWEEN '1678-01-01T00:00:00.000000000Z' AND '2262-04-05T23:40:00.000000000Z'";
            assertSqlCursors(
                    "SELECT price, ts FROM tn WHERE " + wrappedBetween.replace("{col}", "ts2"),
                    "SELECT price, ts FROM tn WHERE " + wrappedBetween.replace("{col}", "ts")
            );
            assertQuery("SELECT price, ts FROM tn WHERE " + wrappedBetween.replace("{col}", "ts"))
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Frame forward scan on: tn")
                    .withPlanContaining("filter:")
                    .returns("""
                            price\tts
                            1.0\t1970-01-01T00:00:00.000000000Z
                            3.0\t2025-01-01T12:00:00.000000000Z
                            """);

            // Direct TIMESTAMP_NS negative shift near Long.MIN_VALUE + 48h can wrap epoch-0
            // through a negative zone offset (-5h EST -> +4h EDT) to 2262-04-11, so open-upper >=
            // must decline interval pruning instead of dropping the wrapped row.
            final String directNegWrapGe = "dateadd('h', -2_562_047, {col}, 'America/New_York') >= '1970-01-01'";
            assertSqlCursors(
                    "SELECT price, ts FROM tn WHERE " + directNegWrapGe.replace("{col}", "ts2"),
                    "SELECT price, ts FROM tn WHERE " + directNegWrapGe.replace("{col}", "ts")
            );
            assertQuery("SELECT price, ts FROM tn WHERE " + directNegWrapGe.replace("{col}", "ts"))
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Frame forward scan on: tn")
                    .withPlanContaining("filter:")
                    .returns("""
                            price\tts
                            1.0\t1970-01-01T00:00:00.000000000Z
                            """);

            // Overflowing fixed stride on TIMESTAMP_NS (-200_000 days overflows long) keeps the filter.
            final String overflowingStride = "dateadd('d', -200000, {col}, 'UTC') <= '2025-01-01'";
            assertSqlCursors(
                    "SELECT price, ts FROM tn WHERE " + overflowingStride.replace("{col}", "ts2"),
                    "SELECT price, ts FROM tn WHERE " + overflowingStride.replace("{col}", "ts")
            );
            assertQuery("SELECT price, ts FROM tn WHERE " + overflowingStride.replace("{col}", "ts"))
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .returns("""
                            price\tts
                            1.0\t1970-01-01T00:00:00.000000000Z
                            2.0\t1970-01-01T01:00:00.000000000Z
                            """);

            // Positive shift saturating shift + zoneMaxPos at Long.MAX_VALUE keeps the filter,
            // while a benign positive UTC shift with >= stays EXACT and filter-free.
            final String saturatingPos = "dateadd('m', 153722867, {col}, 'America/New_York') >= '2025-01-01'";
            assertSqlCursors(
                    "SELECT price, ts FROM tn WHERE " + saturatingPos.replace("{col}", "ts2"),
                    "SELECT price, ts FROM tn WHERE " + saturatingPos.replace("{col}", "ts")
            );
            assertQuery("SELECT price, ts FROM tn WHERE " + saturatingPos.replace("{col}", "ts"))
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .returns("""
                            price\tts
                            1.0\t1970-01-01T00:00:00.000000000Z
                            2.0\t1970-01-01T01:00:00.000000000Z
                            """);

            assertQuery("SELECT price, ts FROM tn WHERE dateadd('h', 1, ts, 'UTC') >= '2025-01-01'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: tn")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\tts
                            3.0\t2025-01-01T12:00:00.000000000Z
                            """);

            // 2. TIMESTAMP (micros): direct column with shift <= Long.MIN_VALUE + 48h falls back
            //    out of tryExactShift (keeps the filter); Pacific/Apia (-11h in 1970 vs +13h tail)
            //    wraps row 1 to year 294247 while row 2 stays negative.
            execute("CREATE TABLE tm (price DOUBLE, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR");
            execute("""
                    INSERT INTO tm VALUES
                        (1, '1970-01-01T00:00:00.000000Z', '1970-01-01T00:00:00.000000Z'),
                        (2, '1970-01-02T00:00:00.000000Z', '1970-01-02T00:00:00.000000Z')""");
            assertQuery("SELECT price, ts FROM tm WHERE dateadd('d', -106751991, ts, 'Pacific/Apia') <= '1967-01-01'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("filter:")
                    .returns("""
                            price\tts
                            2.0\t1970-01-02T00:00:00.000000Z
                            """);
            for (String predicate : new String[]{
                    "dateadd('d', -106751991, {col}, 'Pacific/Honolulu') <= '1967-01-01'",
                    "dateadd('h', 1, dateadd('d', -106751991, {col}), 'Australia/Sydney') <= '2025-01-01'",
                    "dateadd('M', -1, {col}, 'Pacific/Honolulu') >= '1969-12-01'",
                    "dateadd('y', -1, {col}, 'Pacific/Honolulu') >= '1969-01-01'"
            }) {
                assertSqlCursors(
                        "SELECT price, ts FROM tm WHERE " + predicate.replace("{col}", "ts2"),
                        "SELECT price, ts FROM tm WHERE " + predicate.replace("{col}", "ts")
                );
                assertQuery("SELECT count() FROM tm WHERE " + predicate.replace("{col}", "ts"))
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("filter:")
                        .returns("count\n2\n");
            }
            // Direct TIMESTAMP (micros) benign open-upper and open-lower shifts stay EXACT.
            assertQuery("SELECT price, ts FROM tm WHERE dateadd('h', 1, ts, 'America/New_York') >= '1970-01-02T00:00:00.000000Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: tm")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\tts
                            2.0\t1970-01-02T00:00:00.000000Z
                            """);
            assertQuery("SELECT price, ts FROM tm WHERE dateadd('h', -1, ts, 'Pacific/Honolulu') <= '1970-01-01T00:00:00.000000Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: tm")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\tts
                            1.0\t1970-01-01T00:00:00.000000Z
                            """);
            assertQuery("SELECT price, ts FROM tm WHERE dateadd('h', 0, ts, 'Pacific/Honolulu') <= '1970-01-01T00:00:00.000000Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: tm")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\tts
                            1.0\t1970-01-01T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testToTimezoneFallBackOverlapSuperset() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tz (price DOUBLE, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY;");
            // London falls back at 2022-10-30T01:00Z: local 01:30 occurs twice (BST then GMT),
            // so both rows map to the same wall-clock value. A wrong EXACT would keep only one;
            // the transition inside the window forces SUPERSET, the filter stays, both rows match
            execute("INSERT INTO tz VALUES " +
                    "(1, '2022-10-30T00:30:00.000000Z')," +
                    "(2, '2022-10-30T01:30:00.000000Z');");
            assertQuery("SELECT * FROM tz WHERE to_timezone(timestamp, 'Europe/London') = '2022-10-30T01:30:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            1.0\t2022-10-30T00:30:00.000000Z
                            2.0\t2022-10-30T01:30:00.000000Z
                            """);
        });
    }

    @Test
    public void testToTimezoneFirstTransitionSuperset() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tz (price DOUBLE, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY;");
            // Antarctica/Troll's first-ever DST transition is 2005-03-27 (+0 -> +2); the bound's window
            // straddles it, so the offset is not constant and the inversion must stay SUPERSET
            execute("INSERT INTO tz VALUES " +
                    "(1, '2005-03-27T00:30:00.000000Z')," +
                    "(2, '2005-03-27T01:30:00.000000Z');");
            assertQuery("SELECT * FROM tz WHERE to_timezone(timestamp, 'Antarctica/Troll') BETWEEN '2005-03-27T00:00:00.000000Z' AND '2005-03-27T02:00:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            1.0\t2005-03-27T00:30:00.000000Z
                            """);
        });
    }

    @Test
    public void testToTimezoneFixedOffset() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE to_timezone(timestamp, '+02:00') >= '2022-01-03T14:00:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testToTimezoneNamedZoneRuntime() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 1_641_211_200_000_000L); // 2022-01-03T12:00:00Z
            // a runtime bound defers inversion to scan open and probes with an open interval, so it
            // stays SUPERSET: the interval prunes while the row filter is kept
            assertQuery("SELECT * FROM trades WHERE to_timezone(timestamp, 'Europe/London') >= $1")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .withPlanContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testToTimezoneNamedZoneWinterExact() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // January is far from any London DST transition, so the offset is provably constant
            // (0) across the preimage: the inversion is exact and the row filter is dropped
            assertQuery("SELECT * FROM trades WHERE to_timezone(timestamp, 'Europe/London') >= '2022-01-03T12:00:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testToTimezoneNanoSummerExact() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tzn (price DOUBLE, timestamp TIMESTAMP_NS) TIMESTAMP(timestamp) PARTITION BY DAY;");
            execute("INSERT INTO tzn VALUES " +
                    "(1, '2022-07-15T10:00:00.000000000Z')," +
                    "(2, '2022-07-15T12:30:00.000000000Z')," +
                    "(3, '2022-07-15T20:00:00.000000000Z');");
            // BST is +1h and July is far from any transition, so the inverse is exact
            assertQuery("SELECT * FROM tzn WHERE to_timezone(timestamp, 'Europe/London') >= '2022-07-15T13:30:00.000000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: tzn")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            2.0\t2022-07-15T12:30:00.000000000Z
                            3.0\t2022-07-15T20:00:00.000000000Z
                            """);
        });
    }

    @Test
    public void testToTimezoneSpringForwardSuperset() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tz (price DOUBLE, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY;");
            // London springs forward at 2022-03-27T01:00Z; the bound's window straddles it, so the
            // offset is not constant and the inversion must stay SUPERSET with the filter retained
            execute("INSERT INTO tz VALUES " +
                    "(1, '2022-03-27T00:30:00.000000Z')," +
                    "(2, '2022-03-27T01:30:00.000000Z');");
            assertQuery("SELECT * FROM tz WHERE to_timezone(timestamp, 'Europe/London') >= '2022-03-27T02:00:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            2.0\t2022-03-27T01:30:00.000000Z
                            """);
        });
    }

    @Test
    public void testToTimezoneSummerBetweenExact() throws Exception {
        assertMemoryLeak(() -> {
            createTzSummer();
            // BST +1h, far from any transition: two-sided bound inverts exactly, filter dropped
            assertQuery("SELECT * FROM tz WHERE to_timezone(timestamp, 'Europe/London') BETWEEN '2022-07-15T13:00:00.000000Z' AND '2022-07-15T22:00:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: tz")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            2.0\t2022-07-15T12:30:00.000000Z
                            3.0\t2022-07-15T20:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testToTimezoneSummerEqualsExact() throws Exception {
        assertMemoryLeak(() -> {
            createTzSummer();
            // ts 12:30Z maps to 13:30 BST; the exact inverse pins exactly that row, filter dropped
            assertQuery("SELECT * FROM tz WHERE to_timezone(timestamp, 'Europe/London') = '2022-07-15T13:30:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: tz")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            2.0\t2022-07-15T12:30:00.000000Z
                            """);
        });
    }

    @Test
    public void testToUtcFixedOffset() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE to_utc(timestamp, '+02:00') >= '2022-01-03T10:00:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testToUtcNamedZoneWinterExact() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // January is far from any London DST transition, so the offset is provably constant
            // (0) across the preimage: the inversion is exact and the row filter is dropped
            assertQuery("SELECT * FROM trades WHERE to_utc(timestamp, 'Europe/London') >= '2022-01-03T12:00:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testToUtcSummerEqualsExact() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tzu (price DOUBLE, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY;");
            // to_utc treats the column as local time; BST 13:30 maps to 12:30Z
            execute("INSERT INTO tzu VALUES " +
                    "(1, '2022-07-15T11:00:00.000000Z')," +
                    "(2, '2022-07-15T13:30:00.000000Z')," +
                    "(3, '2022-07-15T21:00:00.000000Z');");
            assertQuery("SELECT * FROM tzu WHERE to_utc(timestamp, 'Europe/London') = '2022-07-15T12:30:00.000000Z'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: tzu")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            2.0\t2022-07-15T13:30:00.000000Z
                            """);
        });
    }

    @Test
    public void testUnsupportedUnitFallback() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE date_trunc('week', timestamp) >= '2022-01-03'")
                    .timestamp("timestamp")
                    .withPlanContaining("Frame forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testWideningCastConstant() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("SELECT * FROM trades WHERE cast(timestamp AS timestamp_ns) >= '2022-01-03'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: trades")
                    .returns("""
                            price\ttimestamp
                            200.0\t2022-01-03T12:00:00.000000Z
                            250.0\t2022-01-04T12:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testWideningCastFiniteUpperExcludesOverflow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tm (price DOUBLE, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY YEAR;");
            execute("INSERT INTO tm VALUES " +
                    "(1, '2022-06-01T00:00:00.000000Z')," +
                    "(2, '2300-06-01T00:00:00.000000Z');");
            // a finite upper bound below the nano domain stays EXACT: the year-2300 row provably does
            // not satisfy the predicate, so pruning it (and dropping the filter) is correct
            assertQuery("SELECT * FROM tm WHERE cast(timestamp AS timestamp_ns) <= '2261-12-31'")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: tm")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            1.0\t2022-06-01T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testWideningCastOpenLowerOnInnerExpressionPreservesOverflowError() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tm (price DOUBLE, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY YEAR;");
            execute("INSERT INTO tm VALUES (1, '2026-06-06T12:00:00.000000Z');");
            // When cast(expr AS timestamp_ns) wraps an inner monotonic expression rather than the
            // bare non-negative designated timestamp, an open lower bound can admit negative micros
            // below Long.MIN_VALUE / 1000 that throw ImplicitCastException at runtime; keeping the
            // residual filter preserves that error instead of silently returning the row.
            assertExceptionNoLeakCheck(
                    "SELECT count() FROM tm WHERE (timestamp - 12_000_000_000_000_000L)::timestamp_ns <= '2000-01-01'",
                    -1,
                    "inconvertible value"
            );
            assertExceptionNoLeakCheck(
                    "SELECT count() FROM tm WHERE ((timestamp - 12_000_000_000_000_000L)::timestamp_ns + 9_222_335_236_854_775_808L) IN '1969-12-20'",
                    -1,
                    "inconvertible value"
            );
            assertExceptionNoLeakCheck(
                    "SELECT count() FROM tm WHERE year((timestamp - 12_000_000_000_000_000L)::timestamp_ns) <= 2000",
                    -1,
                    "inconvertible value"
            );
            // Finite bounds on a wrapped widening cast still prune cleanly without a row filter.
            assertQuery("SELECT count() FROM tm WHERE (timestamp - 12_000_000_000_000_000L)::timestamp_ns BETWEEN '2000-01-01' AND '2000-01-02'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: tm")
                    .withPlanNotContaining("filter:")
                    .returns("count\n0\n");
        });
    }

    @Test
    public void testWideningCastOpenUpperPreservesOverflowError() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tm (price DOUBLE, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY YEAR;");
            execute("INSERT INTO tm VALUES " +
                    "(1, '2022-06-01T00:00:00.000000Z')," +
                    "(2, '2300-06-01T00:00:00.000000Z');");
            // an open upper bound stays SUPERSET so the filter is kept: the year-2300 micro value
            // overflows the nano domain when cast, so the query surfaces that error rather than
            // silently pruning the row
            assertExceptionNoLeakCheck(
                    "SELECT * FROM tm WHERE cast(timestamp AS timestamp_ns) >= '2022-01-01'",
                    -1,
                    "inconvertible value"
            );
        });
    }

    @Test
    public void testWideningCastNestedShiftOpenBoundsAndNullUnderflow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tm (price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("""
                    INSERT INTO tm VALUES
                    (1, '2022-06-01T00:00:00.000000Z'),
                    (2, '2300-06-01T00:00:00.000000Z')
                    """);
            // Positive shifts wrapping a widening cast must keep hi open and grade SUPERSET so the
            // year-2300 row still throws ImplicitCastException instead of being pruned away.
            final String[] openUpperQueries = {
                    "SELECT count() FROM tm WHERE dateadd('h', 1, ts::TIMESTAMP_NS) >= '2022-01-01T00:00:00.000000000Z'",
                    "SELECT count() FROM tm WHERE dateadd('h', 1, ts::TIMESTAMP_NS, 'UTC') >= '2022-01-01T00:00:00.000000000Z'",
                    "SELECT count() FROM tm WHERE to_timezone(ts::TIMESTAMP_NS, '+02:00') >= '2022-01-01T00:00:00.000000000Z'",
                    "SELECT count() FROM tm WHERE (ts::TIMESTAMP_NS + 3_600_000_000_000L) >= '2022-01-01T00:00:00.000000000Z'",
                    "SELECT count() FROM tm WHERE (ts::TIMESTAMP_NS - (-3_600_000_000_000L)) >= '2022-01-01T00:00:00.000000000Z'",
                    "SELECT count() FROM tm WHERE dateadd('h', 1, timestamp_floor('1m', ts::TIMESTAMP_NS)) >= '2022-01-01T00:00:00.000000000Z'",
                    "SELECT count() FROM tm WHERE dateadd('h', 1, (ts::TIMESTAMP_NS)::TIMESTAMP) >= '2022-01-01T00:00:00.000000Z'"
            };
            for (String sql : openUpperQueries) {
                assertExceptionNoLeakCheck(sql, -1, "inconvertible value");
            }

            // Direct and safe nested dateadd(..., 'UTC') bounds still take the exact filter-free path.
            execute("CREATE TABLE t_safe (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("INSERT INTO t_safe VALUES ('2022-06-01T00:00:00.000000Z');");
            assertQuery("SELECT count() FROM t_safe WHERE dateadd('h', -1, ts, 'UTC') <= '2026-12-02T00:00:00.000000Z'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: t_safe")
                    .withPlanNotContaining("filter:")
                    .returns("count\n1\n");
            assertQuery("SELECT count() FROM t_safe WHERE dateadd('h', 1, ts, 'UTC') >= '2022-01-01T00:00:00.000000Z'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: t_safe")
                    .withPlanNotContaining("filter:")
                    .returns("count\n1\n");
            assertQuery("SELECT count() FROM t_safe WHERE dateadd('h', -1, ts::TIMESTAMP_NS, 'UTC') <= '2026-12-02T00:00:00.000000000Z'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: t_safe")
                    .withPlanNotContaining("filter:")
                    .returns("count\n1\n");
            assertQuery("SELECT count() FROM t_safe WHERE dateadd('h', -1, ts::TIMESTAMP_NS, 'America/Phoenix') <= '2026-12-02T00:00:00.000000000Z'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: t_safe")
                    .withPlanNotContaining("filter:")
                    .returns("count\n1\n");

            // Negative shift in dateadd(..., 'UTC') or narrowing-over-widening cast preserves
            // ImplicitCastException from an inner underflowing widening cast.
            execute("CREATE TABLE t_1970 (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR;");
            execute("INSERT INTO t_1970 VALUES ('1970-01-01T00:00:00.000000Z');");
            assertExceptionNoLeakCheck(
                    "SELECT count() FROM t_1970 WHERE timestamp_floor('1d', dateadd('h', -1, (ts - 10_000_000_000_000_000L)::TIMESTAMP_NS, 'UTC'), '2026-12-02T00:00:00.000000000Z') <= '2026-12-04T00:00:00.000000000Z'",
                    -1,
                    "inconvertible value"
            );
            assertExceptionNoLeakCheck(
                    "SELECT count() FROM t_1970 WHERE timestamp_floor('1d', dateadd('h', -1, ((ts - 10_000_000_000_000_000L)::TIMESTAMP_NS)::TIMESTAMP), '2026-12-02T00:00:00.000000Z') <= '2026-12-04T00:00:00.000000Z'",
                    -1,
                    "inconvertible value"
            );

            // Pure nested negative shifts without a widening cast exclude rows hitting Long.MIN_VALUE
            // (SQL NULL) or wrapping past Long.MIN_VALUE cleanly.
            execute("CREATE TABLE t_ns (ts TIMESTAMP_NS, ts2 TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY;");
            execute("INSERT INTO t_ns VALUES ('1970-01-01T00:00:00.000000000Z', '1970-01-01T00:00:00.000000000Z');");
            final String nullUnderflowSql = "SELECT count() FROM t_ns WHERE timestamp_floor('1d', dateadd('h', -1, ts - 9_223_368_436_854_775_808L), '1700-01-01T00:00:00.000000000Z') <= '1700-01-02T00:00:00.000000000Z'";
            final String nullUnderflowControl = "SELECT count() FROM t_ns WHERE timestamp_floor('1d', dateadd('h', -1, ts2 - 9_223_368_436_854_775_808L), '1700-01-01T00:00:00.000000000Z') <= '1700-01-02T00:00:00.000000000Z'";
            assertQuery(nullUnderflowControl).noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            assertQuery(nullUnderflowSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanNotContaining("filter:")
                    .returns("count\n0\n");

            // Narrowing cast without an inner widening cast reports no cast overflow/underflow.
            assertQuery("SELECT count() FROM t_ns WHERE dateadd('h', -1, ts::TIMESTAMP) <= '2026-12-02T00:00:00.000000Z'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("filter:")
                    .returns("count\n1\n");
            assertQuery("SELECT count() FROM t_ns WHERE dateadd('h', 1, ts::TIMESTAMP) >= '1969-01-01T00:00:00.000000Z'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("filter:")
                    .returns("count\n1\n");

            final String tzUnderflowWrapSql = "SELECT count() FROM t_ns WHERE dateadd('d', -55_000, dateadd('d', -55_000, ts), 'America/Phoenix') <= '1900-01-01T00:00:00.000000000Z'";
            final String tzUnderflowWrapControl = "SELECT count() FROM t_ns WHERE dateadd('d', -55_000, dateadd('d', -55_000, ts2), 'America/Phoenix') <= '1900-01-01T00:00:00.000000000Z'";
            assertQuery(tzUnderflowWrapControl).noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            assertQuery(tzUnderflowWrapSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("filter:")
                    .returns("count\n0\n");
        });
    }

    @Test
    public void testYearBelowNanoRangeIsEmpty() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE yn (price DOUBLE, timestamp TIMESTAMP_NS) TIMESTAMP(timestamp) PARTITION BY YEAR;");
            execute("INSERT INTO yn VALUES " +
                    "(1, '2021-06-01T00:00:00.000000000Z')," +
                    "(2, '2022-06-01T00:00:00.000000000Z');");
            // a nanosecond column cannot represent any year <= 1676, so the predicate matches
            // nothing -- the bound is below the range, not above it
            assertQuery("SELECT * FROM yn WHERE year(timestamp) <= 1676")
                    .timestamp("timestamp")
                    .returns("price\ttimestamp\n");
        });
    }

    @Test
    public void testYearComparison() throws Exception {
        assertMemoryLeak(() -> {
            createYears();
            assertQuery("SELECT * FROM y WHERE year(timestamp) >= 2023")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: y")
                    .withPlanNotContaining("filter:")
                    .returns("""
                            price\ttimestamp
                            3.0\t2023-06-01T00:00:00.000000Z
                            4.0\t2024-06-01T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testYearDoubleBoundFallsBack() throws Exception {
        assertMemoryLeak(() -> {
            createYears();
            // a DOUBLE bound on year() cannot be read via getLong(); the predicate stays a row
            // filter rather than throwing, and still returns the correct rows
            assertQuery("SELECT * FROM y WHERE year(timestamp) >= cast(2023 AS double)")
                    .timestamp("timestamp")
                    .withPlanContaining("Frame forward scan on: y")
                    .returns("""
                            price\ttimestamp
                            3.0\t2023-06-01T00:00:00.000000Z
                            4.0\t2024-06-01T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testYearEquals() throws Exception {
        assertMemoryLeak(() -> {
            createYears();
            assertQuery("SELECT * FROM y WHERE year(timestamp) = 2023")
                    .timestamp("timestamp")
                    .withPlanContaining("Interval forward scan on: y")
                    .returns("""
                            price\ttimestamp
                            3.0\t2023-06-01T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testYearRuntimeBoundOutOfRange() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(1_641_168_000_000_000L); // 2022-01-03T00:00:00Z
            try {
                createYears();
                assertQuery("SELECT * FROM y WHERE year(timestamp) <= year(now()) + 999999")
                        .timestamp("timestamp")
                        .withPlanContaining("Interval forward scan on: y")
                        .returns("""
                                price\ttimestamp
                                1.0\t2021-06-01T00:00:00.000000Z
                                2.0\t2022-06-01T00:00:00.000000Z
                                3.0\t2023-06-01T00:00:00.000000Z
                                4.0\t2024-06-01T00:00:00.000000Z
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    private static String buildPredicate(
            Rnd rnd, int outKind, String expr, long[] data, boolean nano, TimestampDriver driver, StringSink sink
    ) throws SqlException {
        bindVariableService.clear();
        final int[] bindIdx = {0};
        final boolean canIn = outKind == OUT_TS;
        final int roll = rnd.nextInt(100);
        if (canIn && roll >= 70) {
            final int form = rnd.nextInt(15);
            if (form >= 10) {
                // a literal that resolves against the clock when the scan opens
                return expr + " IN '" + DATE_VARIABLE_TICKS[rnd.nextInt(DATE_VARIABLE_TICKS.length)] + "'";
            }
            if (form < 6) {
                // a quoted partial date is an interval: g(ts) IN '2022-03' spans the whole month
                return expr + " IN " + randomIntervalString(rnd, data[rnd.nextInt(data.length)], driver, sink);
            }
            if (form < 8) {
                return expr + " IN now()";
            }
            final int i = bindIdx[0]++;
            bindVariableService.setTimestampWithType(
                    i, nano ? ColumnType.TIMESTAMP_NANO : ColumnType.TIMESTAMP_MICRO, data[rnd.nextInt(data.length)]);
            return expr + " IN $" + (i + 1);
        }
        if (roll >= 55) {
            final long b1 = jitterBound(rnd, data[rnd.nextInt(data.length)], nano);
            final long b2 = jitterBound(rnd, data[rnd.nextInt(data.length)], nano);
            final String lo = scalarBound(rnd, outKind, b1, nano, driver, sink, bindIdx);
            final String hi = scalarBound(rnd, outKind, b2, nano, driver, sink, bindIdx);
            // drawn order is kept (not sorted) so reversed bounds exercise normalization
            return expr + " BETWEEN " + lo + " AND " + hi;
        }
        final long b = jitterBound(rnd, data[rnd.nextInt(data.length)], nano);
        final String bound = scalarBound(rnd, outKind, b, nano, driver, sink, bindIdx);
        final String[] ops = {">=", ">", "<=", "<", "="};
        final String[] mirrored = {"<=", "<", ">=", ">", "="};
        final int oi = rnd.nextInt(ops.length);
        return rnd.nextBoolean()
                ? bound + " " + mirrored[oi] + " " + expr
                : expr + " " + ops[oi] + " " + bound;
    }

    private static long[] createFuzzTable(Rnd rnd, boolean nano, long anchorMicros, TimestampDriver driver, StringSink sink) throws Exception {
        final int rows = 40 + rnd.nextInt(40);
        final long anchor = nano ? anchorMicros * 1000 : anchorMicros;
        final long sec = nano ? 1_000_000_000L : 1_000_000L;
        final long[] data = new long[rows];
        for (int i = 0; i < rows; i++) {
            final long off;
            final int r = rnd.nextInt(10);
            if (r < 6) {
                off = (rnd.nextLong(6L * 24 * 3600) - 3L * 24 * 3600) * sec + rnd.nextLong(sec);
            } else if (r < 8) {
                // tightly straddling the anchor transition
                off = (rnd.nextLong(4L * 3600) - 2L * 3600) * sec + rnd.nextLong(sec);
            } else {
                off = (rnd.nextLong(400L * 24 * 3600) - 200L * 24 * 3600) * sec;
            }
            data[i] = anchor + off;
        }
        Arrays.sort(data);
        // designated timestamp must be strictly increasing
        for (int i = 1; i < rows; i++) {
            if (data[i] <= data[i - 1]) {
                data[i] = data[i - 1] + 1;
            }
        }
        final String type = nano ? "TIMESTAMP_NS" : "TIMESTAMP";
        execute("CREATE TABLE x (i INT, ts " + type + ", ts2 " + type + ") TIMESTAMP(ts) PARTITION BY MONTH");
        final StringBuilder insert = new StringBuilder("INSERT INTO x VALUES ");
        for (int i = 0; i < rows; i++) {
            if (i > 0) {
                insert.append(',');
            }
            sink.clear();
            driver.append(sink, data[i]);
            final String iso = sink.toString();
            insert.append('(').append(i).append(",'").append(iso).append("','").append(iso).append("')");
        }
        execute(insert.toString());
        return data;
    }

    /**
     * Creates table m with a row every minute from 2025-01-24 to 2025-01-28, 7,200 rows, and table mn
     * with the same rows in a nanosecond timestamp.
     */
    private static void createMinuteTables() throws Exception {
        execute("""
                CREATE TABLE m AS (
                    SELECT timestamp_sequence('2025-01-24T00:00:00.000000Z', 60_000_000L) ts, x v
                    FROM long_sequence(7_200)
                ) TIMESTAMP(ts) PARTITION BY DAY
                """);
        execute("CREATE TABLE mn (ts TIMESTAMP_NS, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO mn SELECT ts::TIMESTAMP_NS, v FROM m");
    }

    private static void createTrades() throws Exception {
        execute("CREATE TABLE trades (price DOUBLE, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY;");
        execute("INSERT INTO trades VALUES " +
                "(100, '2022-01-01T12:00:00.000000Z')," +
                "(150, '2022-01-02T12:00:00.000000Z')," +
                "(200, '2022-01-03T12:00:00.000000Z')," +
                "(250, '2022-01-04T12:00:00.000000Z');");
    }

    private static void createTzSummer() throws Exception {
        execute("CREATE TABLE tz (price DOUBLE, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY;");
        execute("INSERT INTO tz VALUES " +
                "(1, '2022-07-15T10:00:00.000000Z')," +
                "(2, '2022-07-15T12:30:00.000000Z')," +
                "(3, '2022-07-15T20:00:00.000000Z');");
    }

    private static void createYears() throws Exception {
        execute("CREATE TABLE y (price DOUBLE, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY YEAR;");
        execute("INSERT INTO y VALUES " +
                "(1, '2021-06-01T00:00:00.000000Z')," +
                "(2, '2022-06-01T00:00:00.000000Z')," +
                "(3, '2023-06-01T00:00:00.000000Z')," +
                "(4, '2024-06-01T00:00:00.000000Z');");
    }

    private static String formatMicros(long micros) {
        final StringSink sink = new StringSink();
        MicrosTimestampDriver.INSTANCE.append(sink, micros);
        return sink.toString();
    }

    private static String insertEveryTenMinutes(String from, int count) {
        return "INSERT INTO t SELECT '" + from + "'::timestamp + (x - 1) * 600_000_000 FROM long_sequence(" + count + ")";
    }

    private static long jitterBound(Rnd rnd, long base, boolean nano) {
        final long sec = nano ? 1_000_000_000L : 1_000_000L;
        return switch (rnd.nextInt(10)) {
            case 0 -> base;
            case 1 -> base + 1;
            case 2 -> base - 1;
            case 3 -> base + sec;
            case 4 -> base + 60 * sec;
            case 5 -> base + 3600 * sec;
            case 6 -> base + 24L * 3600 * sec;
            case 7 -> base + (rnd.nextLong(7L * 24 * 3600) - 3L * 24 * 3600) * sec;
            // within ~1 year of the nano domain max, where the EXACT round-up inverse can wrap past
            // Long.MAX; micro's overflow point lies beyond any literal, so only nano probes the edge
            case 8 -> nano ? Long.MAX_VALUE - rnd.nextLong(366L * 24 * 3600) * sec - rnd.nextLong(sec)
                    : base + (rnd.nextLong(400L * 24 * 3600) - 200L * 24 * 3600) * sec;
            default -> base + (rnd.nextLong(400L * 24 * 3600) - 200L * 24 * 3600) * sec; // far, often empty
        };
    }

    private static long parseMicros(String iso) {
        try {
            return MicrosTimestampDriver.INSTANCE.parseFloorLiteral(iso);
        } catch (NumericException e) {
            throw new AssertionError("bad anchor literal: " + iso, e);
        }
    }

    private static String randomIntervalString(Rnd rnd, long value, TimestampDriver driver, StringSink sink) {
        sink.clear();
        driver.append(sink, value);
        final String full = sink.toString();
        // cut the ISO string to year/month/day/hour/minute/second granularity
        final int[] cuts = {4, 7, 10, 13, 16, 19};
        final int cut = Math.min(cuts[rnd.nextInt(cuts.length)], full.length());
        return "'" + full.substring(0, cut) + "'";
    }

    private static String randomStride(Rnd rnd, char[] units) {
        return (1 + rnd.nextInt(12)) + String.valueOf(units[rnd.nextInt(units.length)]);
    }

    private static String randomTsExpr(Rnd rnd, int depth) {
        if (depth <= 0 || rnd.nextInt(100) < 35) {
            return "{ts}";
        }
        final String inner = randomTsExpr(rnd, depth - 1);
        return switch (rnd.nextInt(10)) {
            case 0 -> "date_trunc('" + DATE_TRUNC_UNITS[rnd.nextInt(DATE_TRUNC_UNITS.length)] + "', " + inner + ")";
            case 1 -> "timestamp_floor('" + randomStride(rnd, STRIDE_UNITS_ALL) + "', " + inner + ")";
            case 2 -> "timestamp_floor('" + randomStride(rnd, STRIDE_UNITS_TIME) + "', " + inner
                    + ", '" + ORIGIN_POOL[rnd.nextInt(ORIGIN_POOL.length)] + "')";
            case 3 -> (rnd.nextInt(4) == 0 ? "timestamp_floor_utc('" : "timestamp_floor('")
                    + randomStride(rnd, STRIDE_UNITS_TIME) + "', " + inner
                    + ", null, '00:00', '" + TZ_POOL[rnd.nextInt(TZ_POOL.length)] + "')";
            // timestamp_ceil takes a bare unit char, not a stride multiplier
            case 4 -> "timestamp_ceil('" + STRIDE_UNITS_ALL[rnd.nextInt(STRIDE_UNITS_ALL.length)] + "', " + inner + ")";
            case 5 ->
                    "dateadd('" + ADD_UNITS[rnd.nextInt(ADD_UNITS.length)] + "', " + (rnd.nextInt(73) - 36) + ", " + inner + ")";
            case 6 -> "dateadd('" + ADD_UNITS[rnd.nextInt(ADD_UNITS.length)] + "', " + (rnd.nextInt(49) - 24)
                    + ", " + inner + ", '" + TZ_POOL[rnd.nextInt(TZ_POOL.length)] + "')";
            case 7 ->
                    (rnd.nextBoolean() ? "to_timezone(" : "to_utc(") + inner + ", '" + TZ_POOL[rnd.nextInt(TZ_POOL.length)] + "')";
            case 8 -> {
                final long shift = (1L + rnd.nextInt(1_000_000)) * 1_000_000L;
                yield "(" + inner + (rnd.nextBoolean() ? " + " : " - ") + shift + ")";
            }
            default -> {
                final String castType = rnd.nextBoolean() ? "timestamp" : "timestamp_ns";
                yield rnd.nextBoolean() ? "cast(" + inner + " AS " + castType + ")" : inner + "::" + castType;
            }
        };
    }

    private static String scalarBound(
            Rnd rnd, int outKind, long value, boolean nano, TimestampDriver driver, StringSink sink, int[] bindIdx
    ) throws SqlException {
        final int kind = rnd.nextInt(100);
        if (outKind == OUT_TS && kind < 8) {
            return "null";
        }
        if (outKind == OUT_TS && kind < 18) {
            return "now()";
        }
        if (kind < 33) {
            final int i = bindIdx[0]++;
            if (outKind == OUT_TS && kind < 22) {
                bindVariableService.setTimestampWithType(
                        i, nano ? ColumnType.TIMESTAMP_NANO : ColumnType.TIMESTAMP_MICRO, Numbers.LONG_NULL);
            } else if (outKind == OUT_TS) {
                bindVariableService.setTimestampWithType(
                        i, nano ? ColumnType.TIMESTAMP_NANO : ColumnType.TIMESTAMP_MICRO, value);
            } else if (outKind == OUT_YEAR) {
                bindVariableService.setLong(i, driver.getYear(value));
            } else {
                bindVariableService.setLong(i, value);
            }
            return "$" + (i + 1);
        }
        if (outKind == OUT_TS) {
            sink.clear();
            sink.put('\'');
            driver.append(sink, value);
            sink.put('\'');
            return sink.toString();
        }
        if (outKind == OUT_YEAR) {
            return Integer.toString(driver.getYear(value));
        }
        return Long.toString(value);
    }

    /**
     * Makes the engine use the test tick calendars, XNYS and XHKG, see {@link TestTickCalendarService}.
     */
    private static void useTickCalendar() {
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> TestTickCalendarService.INSTANCE;
            }
        };
    }

    /**
     * Compiles the query once, then runs the same factory after each step. Besides the rows the steps
     * write, the table holds rows at 21:00 and 23:00 the day before and at 23:00 on 2024-01-02.
     */
    private void assertHeldFactory(String query, ObjList<MutationStep> steps) throws Exception {
        assertQuery(query)
                .noRandomAccess()
                .expectSize()
                .ddl(
                        "CREATE TABLE t (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                        """
                                INSERT INTO t VALUES
                                    ('2024-01-01T21:00:00.000000Z'),
                                    ('2024-01-01T23:00:00.000000Z'),
                                    ('2024-01-02T23:00:00.000000Z')
                                """
                )
                .mutateStepwise(steps);
    }

    /**
     * Asserts the count, first and last timestamp that the query selects.
     */
    private void assertMinuteRows(String query, String expected) throws Exception {
        assertQuery(query)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns(expected);
    }
}
