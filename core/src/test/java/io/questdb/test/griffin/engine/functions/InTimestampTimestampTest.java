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

package io.questdb.test.griffin.engine.functions;

import com.sun.management.ThreadMXBean;
import io.questdb.DefaultFactoryProvider;
import io.questdb.FactoryProvider;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TickCalendarService;
import io.questdb.cairo.TickCalendarServiceFactory;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.PerWorkerLocks;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.model.CompiledTickExpression;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.jit.JitUtil;
import io.questdb.mp.WorkerPool;
import io.questdb.std.Chars;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TestTickCalendarService;
import io.questdb.test.cairo.sql.async.SlotGatedWorkStealingStrategy;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.MutationStep;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.lang.ref.WeakReference;
import java.time.DayOfWeek;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class InTimestampTimestampTest extends AbstractCairoTest {
    // a Friday that XNYS trades on from 14:30 to 21:00Z
    private static final long FRIDAY_NOON = MicrosFormatUtils.parseTimestamp("2025-01-24T12:00:00.000000Z");
    // the Monday after FRIDAY_NOON, which XNYS trades on from 14:30 to 21:00Z too
    private static final long MONDAY_NOON = MicrosFormatUtils.parseTimestamp("2025-01-27T12:00:00.000000Z");
    // 2024-01-02, before the range from 09:30 to "now" starts, and after
    private static final long NOW_0300 = MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z");
    private static final long NOW_1200 = MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z");
    private static final String RANGE_ORDER_ERROR = "Invalid date range: start is after end";

    @Test
    public void testBareDateVariableTickCalendarDurationErrorsFailQuery() throws Exception {
        // A bare date variable expression with a tick calendar and a duration that does not parse
        // fails the query: a bind variable as the query runs, at the bind variable, and a literal
        // that SQL parses when the query runs as the query compiles, at the literal. One-second
        // time slots from 00:00 to 12:59:30 are 1,560 intervals that do not join, more than the
        // 1,024 of the interval limit, before the tick calendar keeps what its sessions hold of
        // them, so they fail the query wherever it holds them, as their date list spelling does.
        useTickCalendar();
        assertMemoryLeak(() -> {
            createContextTables();
            setCurrentMicros(FRIDAY_NOON);
            try {
                bindVariableService.clear();
                bindVariableService.setStr(0, "$todayT[15:00,16:00]#XNYS;1x");
                final String bindSql = "SELECT count() FROM t WHERE ts IN $1";
                assertExceptionNoLeakCheck(bindSql, bindSql.indexOf("$1"), "Invalid duration unit: x");
                bindVariableService.clear();
                final String literalSql = "SELECT count() FROM t WHERE ts IN '$todayT[15:00@UTC]#XNYS;1x'";
                assertExceptionNoLeakCheck(literalSql, literalSql.indexOf('\''), "Invalid duration unit: x");
                // a '#' in a bracket that does not close is no tick calendar: the IR fails the literal
                // on the time list as the query compiles, and the parser the bind variable on the bracket
                final String unclosed = "$todayT[15:00#XNYS;1h";
                final String unclosedSql = "SELECT count() FROM t WHERE ts IN '" + unclosed + "'";
                assertExceptionNoLeakCheck(unclosedSql, unclosedSql.indexOf('\''), "Unclosed '[' in time list");
                bindVariableService.setStr(0, unclosed);
                assertExceptionNoLeakCheck(bindSql, bindSql.indexOf("$1"), "Unclosed '[' in interval");
                bindVariableService.clear();
                final String overLimit = "$todayT[00..12]:[00..59]:[00,30]#XNYS;30s";
                final String limitError = "Bracket expansion produces too many intervals (max 1024)";
                assertTickExprFailsInEveryContext(overLimit, limitError, overLimit, limitError);
                // the table keeps answering
                assertIntrinsicRows("ts IN '[2024-01-02]T[09:00,10:00]'", "2\t2024-01-02T09:00:00.000000Z\t2024-01-02T10:00:00.000000Z");
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testBareDateVariableTickCalendarDurationInEveryContext() throws Exception {
        // A bare date variable expression with a tick calendar and a duration selects the same rows
        // wherever a query holds it, as a literal that SQL parses when the query runs, the time list
        // slot at 15:00 with a timezone of its own, and as a bind variable, the slots at 15:00 and
        // 16:00. On Friday 2025-01-24, XNYS trades from 14:30 to 21:00Z, so the literal selects the
        // half hours from 15:00 to 16:00, three rows, one of them of symbol 'a', and the bind
        // variable those from 15:00 to 17:00, five rows, two of them 'a'. The table has the 48 half
        // hours of that day, 24 of each symbol.
        useTickCalendar();
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2025-01-24T00:00:00.000000Z', 1_800_000_000L) ts,
                               (CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END)::SYMBOL s
                        FROM long_sequence(48)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("CREATE TABLE ti (ts TIMESTAMP, s SYMBOL INDEX) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ti SELECT ts, s FROM t");
            setCurrentMicros(FRIDAY_NOON);
            try {
                // ? stands for the tick expression; the rows of the literal, then of the bind variable
                final String[][] contexts = {
                        {"WITH c AS (SELECT * FROM t WHERE ts IN ?) SELECT count() FROM c", "count\n3\n", "count\n5\n"},
                        {"SELECT count() FROM (SELECT * FROM t WHERE ts IN ?)", "count\n3\n", "count\n5\n"},
                        {"SELECT count() FROM (SELECT * FROM t WHERE ts IN ?) a JOIN t b ON a.s = b.s", "count\n72\n", "count\n120\n"},
                        {"SELECT count() FROM t a JOIN (SELECT * FROM t WHERE ts IN ?) b ON a.s = b.s", "count\n72\n", "count\n120\n"},
                        {"SELECT count() FROM (SELECT * FROM t WHERE ts IN ?) a LEFT JOIN t b ON a.s = b.s", "count\n72\n", "count\n120\n"},
                        {"SELECT count() FROM t a LEFT JOIN (SELECT * FROM t WHERE ts IN ?) b ON a.s = b.s", "count\n72\n", "count\n120\n"},
                        {
                                "SELECT count(), max(b.ts) FROM (SELECT * FROM t WHERE ts IN ?) a ASOF JOIN t b",
                                "count\tmax\n3\t2025-01-24T16:00:00.000000Z\n",
                                "count\tmax\n5\t2025-01-24T17:00:00.000000Z\n"
                        },
                        {
                                "SELECT count(), max(b.ts) FROM t a ASOF JOIN (SELECT * FROM t WHERE ts IN ?) b",
                                "count\tmax\n48\t2025-01-24T16:00:00.000000Z\n",
                                "count\tmax\n48\t2025-01-24T17:00:00.000000Z\n"
                        },
                        {"SELECT count() FROM (SELECT * FROM t WHERE ts IN ?) a CROSS JOIN t b", "count\n144\n", "count\n240\n"},
                        {"SELECT count() FROM t a CROSS JOIN (SELECT * FROM t WHERE ts IN ?) b", "count\n144\n", "count\n240\n"},
                        // the two rows before 01:00 and the rows of the expression
                        {"SELECT count() FROM (SELECT ts FROM t WHERE ts IN ? UNION SELECT ts FROM t WHERE ts < '2025-01-24T01:00')", "count\n5\n", "count\n7\n"},
                        {"SELECT count() FROM (SELECT ts FROM t WHERE ts < '2025-01-24T01:00' UNION SELECT ts FROM t WHERE ts IN ?)", "count\n5\n", "count\n7\n"},
                        // the rows of the expression from 16:00 on
                        {"SELECT count() FROM (SELECT ts FROM t WHERE ts IN ? EXCEPT SELECT ts FROM t WHERE ts < '2025-01-24T16:00')", "count\n1\n", "count\n3\n"},
                        // the nine rows from 14:00 to 18:00 but those of the expression
                        {
                                "SELECT count() FROM (SELECT ts FROM t WHERE ts BETWEEN '2025-01-24T14:00' AND '2025-01-24T18:00' EXCEPT SELECT ts FROM t WHERE ts IN ?)",
                                "count\n6\n",
                                "count\n4\n"
                        },
                        {"SELECT count() FROM (SELECT ts FROM t WHERE ts IN ? INTERSECT SELECT ts FROM t WHERE ts >= '2025-01-24T16:00')", "count\n1\n", "count\n3\n"},
                        {"SELECT count() FROM (SELECT ts FROM t WHERE ts >= '2025-01-24T16:00' INTERSECT SELECT ts FROM t WHERE ts IN ?)", "count\n1\n", "count\n3\n"},
                        {"SELECT s, count() FROM t WHERE ts IN ? ORDER BY s", "s\tcount\na\t1\nb\t2\n", "s\tcount\na\t2\nb\t3\n"},
                        {
                                "SELECT ts, count() FROM t WHERE ts IN ? SAMPLE BY 1h",
                                "ts\tcount\n2025-01-24T15:00:00.000000Z\t2\n2025-01-24T16:00:00.000000Z\t1\n",
                                "ts\tcount\n2025-01-24T15:00:00.000000Z\t2\n2025-01-24T16:00:00.000000Z\t2\n2025-01-24T17:00:00.000000Z\t1\n"
                        },
                        {
                                "SELECT s, ts FROM (SELECT * FROM t WHERE ts IN ? LATEST ON ts PARTITION BY s) ORDER BY s",
                                "s\tts\na\t2025-01-24T15:30:00.000000Z\nb\t2025-01-24T16:00:00.000000Z\n",
                                "s\tts\na\t2025-01-24T16:30:00.000000Z\nb\t2025-01-24T17:00:00.000000Z\n"
                        },
                        {
                                "SELECT ts, s, row_number() OVER (PARTITION BY s ORDER BY ts) FROM t WHERE ts IN ?",
                                "ts\ts\trow_number\n2025-01-24T15:00:00.000000Z\tb\t1\n2025-01-24T15:30:00.000000Z\ta\t1\n2025-01-24T16:00:00.000000Z\tb\t2\n",
                                "ts\ts\trow_number\n2025-01-24T15:00:00.000000Z\tb\t1\n2025-01-24T15:30:00.000000Z\ta\t1\n2025-01-24T16:00:00.000000Z\tb\t2\n"
                                        + "2025-01-24T16:30:00.000000Z\ta\t2\n2025-01-24T17:00:00.000000Z\tb\t3\n"
                        },
                        {
                                "SELECT ts, s FROM t WHERE ts IN ? ORDER BY ts LIMIT -1",
                                "ts\ts\n2025-01-24T16:00:00.000000Z\tb\n",
                                "ts\ts\n2025-01-24T17:00:00.000000Z\tb\n"
                        },
                        // a symbol without an index, and one with an index
                        {"SELECT count() FROM t WHERE s = 'a' AND ts IN ?", "count\n1\n", "count\n2\n"},
                        {"SELECT count() FROM ti WHERE s = 'a' AND ts IN ?", "count\n1\n", "count\n2\n"}
                };
                for (String[] context : contexts) {
                    bindVariableService.clear();
                    assertQuery(context[0].replace("?", "'$todayT[15:00@UTC]#XNYS;1h'"))
                            .noLeakCheck()
                            .inferRandomAccess()
                            .inferTimestamp()
                            .sizeMayVary()
                            .returns(context[1]);
                    bindVariableService.setStr(0, "$todayT[15:00,16:00]#XNYS;1h");
                    assertQuery(context[0].replace("?", "$1"))
                            .noLeakCheck()
                            .inferRandomAccess()
                            .inferTimestamp()
                            .sizeMayVary()
                            .returns(context[2]);
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testBareDateVariableTickCalendarDurationInEveryFilterPath() throws Exception {
        // A bare date variable expression with a tick calendar and a duration takes each time slot,
        // or the day, with its own extent, the tick calendar keeps what its sessions hold of them,
        // and the duration extends what they keep by an hour, once. On Friday 2025-01-24, XNYS trades
        // from 14:30 to 21:00Z: the minutes at 15:00 and 16:00 an hour longer hold the half hours
        // from 15:00 to 17:00, the minute at 15:00 those from 15:00 to 16:00, and the session those
        // from 14:30 to 21:30.
        useTickCalendar();
        assertMemoryLeak(() -> {
            createHalfHourTables();
            setCurrentMicros(FRIDAY_NOON);
            try {
                assertTickExprInEveryFilterPath("$todayT[15:00,16:00]#XNYS;1h", 5, "2025-01-24T15:00", "2025-01-24T17:00");
                assertTickExprInEveryFilterPath("$todayT[15:00@UTC]#XNYS;1h", 3, "2025-01-24T15:00", "2025-01-24T16:00");
                assertTickExprInEveryFilterPath("$todayT[15..16]:00#XNYS;1h", 5, "2025-01-24T15:00", "2025-01-24T17:00");
                assertTickExprInEveryFilterPath("$todayT15:00#XNYS;1h", 3, "2025-01-24T15:00", "2025-01-24T16:00");
                assertTickExprInEveryFilterPath("$today#XNYS;1h", 15, "2025-01-24T14:30", "2025-01-24T21:30");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testBareDateVariableTickCalendarDurationInView() throws Exception {
        // A view stores the literal and parses it again for each query, before and after the
        // engine releases what it holds: the minute at 15:00, which the session of Friday
        // 2025-01-24 from 14:30 to 21:00Z holds, an hour longer, holds the half hours from 15:00 to
        // 16:00.
        useTickCalendar();
        assertMemoryLeak(() -> {
            createHalfHourTables();
            setCurrentMicros(FRIDAY_NOON);
            try {
                execute("CREATE VIEW v AS (SELECT * FROM t WHERE ts IN '$todayT[15:00@UTC]#XNYS;1h')");
                drainViewQueue();
                final String expected = "count\tmin\tmax\n3\t2025-01-24T15:00:00.000000Z\t2025-01-24T16:00:00.000000Z\n";
                assertQuery("SELECT count(), min(ts), max(ts) FROM v")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
                engine.releaseInactive();
                assertQuery("SELECT count(), min(ts), max(ts) FROM v")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testBareDateVariableTickCalendarDurationPerMinute() throws Exception {
        // A bare date variable expression with a tick calendar and a duration, as a bind variable
        // and as the value of each row, over the minutes of 2025-01-24 to 2025-01-28, 7,200 rows. On
        // Friday 2025-01-24, XNYS trades from 14:30 to 21:00Z: the minutes at 15:00 and 16:00 an
        // hour longer hold the 121 minutes from 15:00 to 17:00, and the minute at 20:30 four hours
        // longer the 241 minutes from 20:30 to 00:30 on the next day, in its partition. The
        // Saturday has no session, and an empty table no row.
        useTickCalendar();
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m AS (
                        SELECT timestamp_sequence('2025-01-24T00:00:00.000000Z', 60_000_000L) ts,
                               '$todayT[15:00,16:00]#XNYS;1h' tick_str,
                               '$todayT[15:00,16:00]#XNYS;1h'::VARCHAR tick_vc,
                               x v
                        FROM long_sequence(7_200)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("CREATE TABLE e (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            setCurrentMicros(FRIDAY_NOON);
            try {
                final String slots = "count\tmin\tmax\n121\t2025-01-24T15:00:00.000000Z\t2025-01-24T17:00:00.000000Z\n";
                bindVariableService.clear();
                bindVariableService.setStr(0, "$todayT[15:00,16:00]#XNYS;1h");
                assertCountMinMax("m", "ts IN $1", slots);
                assertCountMinMax("m", "ts NOT IN $1", "count\tmin\tmax\n7079\t2025-01-24T00:00:00.000000Z\t2025-01-28T23:59:00.000000Z\n");
                assertCountMinMax("e", "ts IN $1", "count\tmin\tmax\n0\t\t\n");
                bindVariableService.setStr(0, "$todayT20:30#XNYS;4h");
                assertCountMinMax("m", "ts IN $1", "count\tmin\tmax\n241\t2025-01-24T20:30:00.000000Z\t2025-01-25T00:30:00.000000Z\n");
                bindVariableService.clear();
                assertCountMinMax("m", "ts IN tick_str", slots);
                assertCountMinMax("m", "ts IN tick_vc", slots);

                // the minutes at 15:00 and at 17:00, each an hour longer, from both literals of an OR,
                // which the interval scan unites, and from both bind variables, in the row filter
                final String orSlots = "count\tmin\tmax\n122\t2025-01-24T15:00:00.000000Z\t2025-01-24T18:00:00.000000Z\n";
                assertQuery("SELECT count(), min(ts), max(ts) FROM m WHERE ts IN '$todayT[15:00@UTC]#XNYS;1h' OR ts IN '$todayT[17:00@UTC]#XNYS;1h'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining(
                                "Interval forward scan on: m",
                                "intervals: [(\"2025-01-24T15:00:00.000000Z\",\"2025-01-24T16:00:59.999999Z\"),(\"2025-01-24T17:00:00.000000Z\",\"2025-01-24T18:00:59.999999Z\")]"
                        )
                        .returns(orSlots);
                bindVariableService.setStr(0, "$todayT[15:00@UTC]#XNYS;1h");
                bindVariableService.setStr(1, "$todayT[17:00@UTC]#XNYS;1h");
                assertQuery("SELECT count(), min(ts), max(ts) FROM m WHERE ts IN $1 OR ts IN $2")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("filter: (ts in $0::string or ts in $1::string)")
                        .returns(orSlots);

                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-25T12:00:00.000000Z"));
                bindVariableService.clear();
                bindVariableService.setStr(0, "$todayT[15:00,16:00]#XNYS;1h");
                assertCountMinMax("m", "ts IN $1", "count\tmin\tmax\n0\t\t\n");
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testBindVarRuntimeConstantsWithConstant() throws Exception {
        final ObjList<BindVarTuple> cases = new ObjList<>();
        cases.add(BindVarTuple.ok(
                "runtime constants",
                "participantId\tparticipantIdType\n",
                bindVariableService -> {
                    bindVariableService.setDate(0, 1000L);
                    bindVariableService.setTimestamp(1, 2000L);
                    bindVariableService.setTimestamp(2, 3000L);
                }
        ));

        assertQuery("""
                SELECT DISTINCT initParticipantId AS participantId, initParticipantIdType AS participantIdType
                FROM 'MovementLog'
                WHERE movementBusinessDate=$1 AND slotId IN ($2, '1970-01-01T00:00:00.005000Z', $3)
                ORDER BY participantId
                LIMIT 0,6""")
                .ddl("""
                        create table MovementLog(
                        ts timestamp,
                        initParticipantId long,
                        initParticipantIdType symbol,
                        movementBusinessDate date,
                        slotId timestamp
                        ) timestamp(ts) partition by day wal
                        """)
                .assertBinds(cases);
    }

    @Test
    public void testBindVarTypeChange() throws Exception {
        // when more than one argument supplied, the function will match exact values from the list
        final ObjList<BindVarTuple> cases = new ObjList<>();
        cases.add(BindVarTuple.ok(
                "simple",
                """
                        a\tts
                        -1148479920\t1970-01-01T00:00:00.000000Z
                        315515118\t1970-01-01T00:00:00.001000Z
                        -948263339\t1970-01-01T00:00:00.005000Z
                        """,
                bindVariableService -> {
                    bindVariableService.setInt(0, 0);
                    bindVariableService.setInt(1, 1000);
                    bindVariableService.setStr(2, "1970-01-01T00:00:00.005000Z");
                }
        ));

        cases.add(BindVarTuple.ok(
                "type change",
                """
                        a\tts
                        1326447242\t1970-01-01T00:00:00.006000Z
                        592859671\t1970-01-01T00:00:00.007000Z
                        -1191262516\t1970-01-01T00:00:00.010000Z
                        """,
                bindVariableService -> {
                    bindVariableService.setLong(0, 6000);
                    bindVariableService.setStr(1, "1970-01-01T00:00:00.007000Z");
                    bindVariableService.setInt(2, 10_000);
                }
        ));

        cases.add(BindVarTuple.ok(
                "type change with varchar",
                """
                        a\tts
                        1326447242\t1970-01-01T00:00:00.006000Z
                        -1191262516\t1970-01-01T00:00:00.010000Z
                        -2041844972\t1970-01-01T00:00:00.011000Z
                        """,
                bindVariableService -> {
                    bindVariableService.setLong(0, 6000);
                    bindVariableService.setVarchar(1, new Utf8String("1970-01-01T00:00:00.011000Z"));
                    bindVariableService.setInt(2, 10_000);
                }
        ));

        assertQuery("test where ts in ($1,$2,$3)")
                .ddl("create table test as (select rnd_int() a, timestamp_sequence(0, 1000) ts from long_sequence(100))")
                .assertBinds(cases);
    }

    @Test
    public void testBindVariableDateVariableResolvesAgainstQueryClock() throws Exception {
        // A date variable in a bind variable resolves against the time the query started, as one in
        // a literal does, even when the clock moves on to the next day before the query parses the
        // bind variable. WAL apply relies on it: it fixes that time to the commit time.
        assertMemoryLeak(() -> {
            createHourlyTable();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T23:30:00.000000Z"));
            try {
                // the clock moves on, the query keeps the time it started at
                currentMicros = MicrosFormatUtils.parseTimestamp("2024-01-03T00:30:00.000000Z");
                final String day = "24\t2024-01-02T00:00:00.000000Z\t2024-01-02T23:00:00.000000Z";
                bindVariableService.clear();
                bindVariableService.setStr(0, "$today");
                // the interval scan and the row filter
                assertIntrinsicRows("ts IN $1", day);
                assertIntrinsicRows("ts IN $1 OR ts > '2030-01-01'", day);
                // and the literal
                assertIntrinsicRows("ts IN '$today'", day);
                assertIntrinsicRows("ts IN '$today' OR ts > '2030-01-01'", day);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testCompileProbeRestoredAfterJitOpen() throws Exception {
        // The JIT compiler opens the interval scan of a filter to read symbol tables as the query
        // compiles, at the "now" that the statement compiles at. The range from 09:30 to "now"
        // fails nothing there, and once the open is over, a query fails on the range when it runs
        // at 03:00: after a compile that keeps the JIT, after an open that fails with an error that
        // makes the query take the Java filter, and after an open that fails the compile, here on a
        // file of the table that a sub-query in the interval scan reads.
        final AtomicBoolean isOpenFailing = new AtomicBoolean();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (isOpenFailing.get() && Utf8s.containsAscii(name, "t2~") && Utf8s.endsWithAscii(name, "ts2.d")) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        final int jitMode = sqlExecutionContext.getJitMode();
        assertMemoryLeak(ff, () -> {
            createContextTables();
            execute("CREATE TABLE t2 (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t2 VALUES ('2024-01-02T09:00:00.000000Z', '2024-01-02T09:30:00.000000Z')");
            final String jitFilter = JitUtil.isJitSupported() ? "Async JIT Filter" : "Async Filter";
            try {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                // the context keeps 03:00, and the clock says 12:00
                setCurrentMicros(NOW_0300);
                currentMicros = NOW_1200;
                assertRangeQueryCompiles(jitFilter);

                final String multiRowSql = "SELECT count() FROM t WHERE ts > (SELECT ts FROM t) AND s = 'a'";
                try (RecordCursorFactory factory = select(multiRowSql)) {
                    Assert.assertFalse(sqlExecutionContext.isCompileProbe());
                    assertPlanContains(factory, "Async Filter");
                    assertRunFails(factory, multiRowSql, multiRowSql.indexOf("(SELECT") + 1, "scalar sub-query returned more than one row");
                }
                setCurrentMicros(NOW_0300);
                assertRangeQueryCompiles(jitFilter);

                final String fileSql = "SELECT count() FROM t WHERE ts > (SELECT min(ts2) FROM t2) AND s = 'a'";
                engine.releaseAllReaders();
                isOpenFailing.set(true);
                try {
                    try (RecordCursorFactory ignore = select(fileSql)) {
                        Assert.fail("compiled: " + fileSql);
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "could not open, file does not exist: ");
                        TestUtils.assertContains(e.getFlyweightMessage(), "ts2.d");
                    }
                    Assert.assertFalse(sqlExecutionContext.isCompileProbe());
                    // the Java filter opens nothing as the query compiles
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    try (RecordCursorFactory ignore = select(fileSql)) {
                        Assert.assertFalse(sqlExecutionContext.isCompileProbe());
                    }
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                } finally {
                    isOpenFailing.set(false);
                }
                engine.releaseAllReaders();
                setCurrentMicros(NOW_1200);
                try (RecordCursorFactory factory = select(fileSql)) {
                    assertPlanContains(factory, jitFilter);
                    // the rows with s = 'a', on odd hours, after 09:30 on 2024-01-02: 7 on that day, and
                    // 12 on each of the two days after
                    assertFactory(factory)
                            .withContext(sqlExecutionContext)
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n31\n");
                }
                setCurrentMicros(NOW_0300);
                assertRangeQueryCompiles(jitFilter);
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testCompileProbeRestoredAfterMultiKeyOrderByLimitProbe() throws Exception {
        // SqlOptimiser.isPositiveLimitLo() evaluates the LIMIT expression of an unfiltered
        // multi-key ORDER BY ts DESC query at compile time. The probe must tolerate stale "now",
        // restore isCompileProbe on every exit (preserving nested probes), free parsed functions,
        // keep O(K) partiallySorted plans for bind-variable limits, and keep execution strict.
        assertMemoryLeak(() -> {
            setCurrentMicros(NOW_1200);
            execute("CREATE TABLE t_lim (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_lim
                    SELECT timestamp_sequence('2024-01-02T00:00:00.000000Z', 60_000_000L), x::int
                    FROM long_sequence(15)
                    """);
            try {
                // Stale 03:00 in context, live clock at 12:00.
                setCurrentMicros(NOW_0300);
                currentMicros = NOW_1200;

                final String tickLimitSql = "SELECT ts, v FROM t_lim ORDER BY ts DESC, v ASC LIMIT CASE WHEN now() IN '$today + 570m..$now' THEN 10 ELSE 5 END";
                try (RecordCursorFactory factory = select(tickLimitSql)) {
                    Assert.assertFalse(sqlExecutionContext.isCompileProbe());
                    sqlExecutionContext.initNow();
                    assertFactory(factory)
                            .withContext(sqlExecutionContext)
                            .expectSize()
                            .returns("""
                                    ts\tv
                                    2024-01-02T00:14:00.000000Z\t15
                                    2024-01-02T00:13:00.000000Z\t14
                                    2024-01-02T00:12:00.000000Z\t13
                                    2024-01-02T00:11:00.000000Z\t12
                                    2024-01-02T00:10:00.000000Z\t11
                                    2024-01-02T00:09:00.000000Z\t10
                                    2024-01-02T00:08:00.000000Z\t9
                                    2024-01-02T00:07:00.000000Z\t8
                                    2024-01-02T00:06:00.000000Z\t7
                                    2024-01-02T00:05:00.000000Z\t6
                                    """);
                    setCurrentMicros(NOW_0300);
                    assertRunFails(factory, tickLimitSql, tickLimitSql.indexOf('\''), RANGE_ORDER_ERROR);
                }

                // Dynamic string TICK expression (EqTimestampStrFunction) in LIMIT evaluates in
                // getLong(), so isCompileProbe must cover both init() and getLong().
                setCurrentMicros(NOW_0300);
                currentMicros = NOW_1200;
                final String dynStrLimitSql = "SELECT ts, v FROM t_lim ORDER BY ts DESC, v ASC LIMIT CASE WHEN now() IN concat('$today + 570m..', CASE WHEN now() > 0 THEN '$now' ELSE '$now' END) THEN 10 ELSE 5 END";
                try (RecordCursorFactory factory = select(dynStrLimitSql)) {
                    Assert.assertFalse(sqlExecutionContext.isCompileProbe());
                    sqlExecutionContext.initNow();
                    assertFactory(factory)
                            .withContext(sqlExecutionContext)
                            .expectSize()
                            .returns("""
                                    ts\tv
                                    2024-01-02T00:14:00.000000Z\t15
                                    2024-01-02T00:13:00.000000Z\t14
                                    2024-01-02T00:12:00.000000Z\t13
                                    2024-01-02T00:11:00.000000Z\t12
                                    2024-01-02T00:10:00.000000Z\t11
                                    2024-01-02T00:09:00.000000Z\t10
                                    2024-01-02T00:08:00.000000Z\t9
                                    2024-01-02T00:07:00.000000Z\t8
                                    2024-01-02T00:06:00.000000Z\t7
                                    2024-01-02T00:05:00.000000Z\t6
                                    """);
                    setCurrentMicros(NOW_0300);
                    assertRunFails(factory, dynStrLimitSql, dynStrLimitSql.indexOf("concat"), RANGE_ORDER_ERROR);
                }

                // CREATE VIEW with multi-key ORDER BY ts DESC and TICK LIMIT succeeds at 03:00.
                setCurrentMicros(NOW_0300);
                execute("CREATE VIEW v_lim AS (" + tickLimitSql + ")");
                Assert.assertFalse(sqlExecutionContext.isCompileProbe());
                setCurrentMicros(NOW_1200);
                assertQuery("SELECT count() FROM v_lim")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n10\n");
                setCurrentMicros(NOW_0300);
                assertExceptionNoLeakCheck("SELECT count() FROM v_lim", tickLimitSql.indexOf('\''), RANGE_ORDER_ERROR);

                // Bound runtime-constant bind variable preserves partiallySorted limited sort plan.
                setCurrentMicros(NOW_1200);
                bindVariableService.clear();
                bindVariableService.setLong(0, 3);
                try {
                    assertQuery("SELECT ts, v FROM t_lim ORDER BY ts DESC, v ASC LIMIT $1")
                            .noLeakCheck()
                            .timestampDesc("ts")
                            .expectSize()
                            .withPlanContaining("partiallySorted: true")
                            .returns("""
                                    ts\tv
                                    2024-01-02T00:14:00.000000Z\t15
                                    2024-01-02T00:13:00.000000Z\t14
                                    2024-01-02T00:12:00.000000Z\t13
                                    """);
                    bindVariableService.setLong(0, -2);
                    assertQuery("SELECT ts, v FROM t_lim ORDER BY ts DESC, v ASC LIMIT $1")
                            .noLeakCheck()
                            .timestampDesc("ts")
                            .expectSize()
                            .returns("""
                                    ts\tv
                                    2024-01-02T00:01:00.000000Z\t2
                                    2024-01-02T00:00:00.000000Z\t1
                                    """);
                } finally {
                    bindVariableService.clear();
                }

                // Non-constant LIMIT returns false before init() without leaking and lets
                // SqlCodeGenerator reject it with the expected error; native-memory-owning ARRAY
                // LIMIT frees its probe function without leaking; invalid LIMIT types and
                // malformed TICK literals still fail with the exact error and restore isCompileProbe.
                final String nonConstLimitSql = "SELECT ts, v FROM t_lim ORDER BY ts DESC, v ASC LIMIT CASE WHEN rnd_long(1, 2, 0) > 0 THEN 2 ELSE 2 END";
                assertExceptionNoLeakCheck(nonConstLimitSql, nonConstLimitSql.indexOf("CASE"), "LIMIT expressions must be convertible to INT");
                Assert.assertFalse(sqlExecutionContext.isCompileProbe());
                // Constant positive LIMIT still pushes into the multi-key sort.
                assertQuery("SELECT ts, v FROM t_lim ORDER BY ts DESC, v ASC LIMIT 2")
                        .noLeakCheck()
                        .timestampDesc("ts")
                        .expectSize()
                        .withPlanContaining("partiallySorted: true")
                        .returns("""
                                ts\tv
                                2024-01-02T00:14:00.000000Z\t15
                                2024-01-02T00:13:00.000000Z\t14
                                """);

                // Native-memory-owning runtime-constant LIMIT frees its compile-time probe
                // function without leaking NATIVE_ND_ARRAY while still pushing the positive limit.
                try (RecordCursorFactory factory = select(
                        "SELECT ts, v FROM t_lim ORDER BY ts DESC, v ASC LIMIT dim_length(ARRAY[1.0, CASE WHEN now() > 0 THEN 2.0 ELSE 3.0 END] + 1.0, 1)"
                )) {
                    Assert.assertFalse(sqlExecutionContext.isCompileProbe());
                    assertPlanContains(factory, "partiallySorted: true");
                }

                final String badTypeSql = "SELECT ts, v FROM t_lim ORDER BY ts DESC, v ASC LIMIT 'abc'";
                assertExceptionNoLeakCheck(badTypeSql, badTypeSql.indexOf("'abc'"), "invalid type: STRING");
                Assert.assertFalse(sqlExecutionContext.isCompileProbe());

                final String badTickSql = "SELECT ts, v FROM t_lim ORDER BY ts DESC, v ASC LIMIT CASE WHEN now() IN '$today;1x' THEN 10 ELSE 5 END";
                assertExceptionNoLeakCheck(badTickSql, badTickSql.indexOf('\''), "Invalid duration unit: x");
                Assert.assertFalse(sqlExecutionContext.isCompileProbe());

                // Nested compile probe survives both normal and throwing LIMIT probes.
                sqlExecutionContext.setCompileProbe(true);
                try {
                    try (RecordCursorFactory ignore = select(tickLimitSql)) {
                        Assert.assertTrue(sqlExecutionContext.isCompileProbe());
                    }
                    try (RecordCursorFactory ignore = select(badTickSql)) {
                        Assert.fail("malformed literal must fail");
                    } catch (SqlException expected) {
                        Assert.assertTrue(sqlExecutionContext.isCompileProbe());
                    }
                } finally {
                    sqlExecutionContext.setCompileProbe(false);
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testCompiledTickExprIsNonDeterministic() throws Exception {
        // EqTimestampCompiledTickExprFunction reports isNonDeterministic() == true so
        // RecordCursorFactory determinism propagation, SAMPLE BY FILL validation, and
        // live view ANCHOR EXPRESSION purity checks treat date-variable TICK literals
        // as non-deterministic while static TICK literals remain deterministic.
        final int jitMode = sqlExecutionContext.getJitMode();
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        ts TIMESTAMP,
                        tm TIMESTAMP,
                        tm_ns TIMESTAMP_NS,
                        b BOOLEAN,
                        sym SYMBOL,
                        x LONG
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            execute("""
                    INSERT INTO t VALUES
                        ('2025-01-01T00:00:00.000000Z', '2025-01-01T00:00:00.000000Z', '2025-01-01T00:00:00.000000000Z', false, 'a', 1L),
                        ('2025-01-01T02:00:00.000000Z', '2025-01-01T02:00:00.000000Z', '2025-01-01T02:00:00.000000000Z', false, 'a', 2L)
                    """);
            drainWalQueue();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-01T12:00:00.000000Z"));
            try {
                for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(mode);
                    // QueryProgress wraps top-level factories and keeps the interface default;
                    // unwrap it so the assertion exercises EqTimestampCompiledTickExprFunction.isNonDeterministic().
                    assertFactoryNonDeterministic("SELECT * FROM t WHERE tm IN '$today'", true, mode);
                    assertFactoryNonDeterministic("SELECT * FROM t WHERE tm NOT IN '$today'", true, mode);
                    assertFactoryNonDeterministic("SELECT * FROM t WHERE tm_ns IN '$today'", true, mode);
                    assertFactoryNonDeterministic("SELECT * FROM t WHERE tm IN '2025-01-01'", false, mode);
                    assertFactoryNonDeterministic("SELECT * FROM t WHERE tm_ns IN '2025-01-01'", false, mode);
                    assertFactoryNonDeterministic("SELECT '2025-01-01T00:00:00.000000Z'::timestamp IN '$today'", true, mode);
                    assertFactoryNonDeterministic("SELECT '2025-01-01T00:00:00.000000Z'::timestamp IN '2025-01-01'", false, mode);
                    assertFactoryNonDeterministic("SELECT * FROM t WHERE '2025-01-01T00:00:00.000000Z'::timestamp IN '$today'", true, mode);
                }

                // SAMPLE BY FILL rejects date-variable TICK expressions as non-deterministic
                final String fillSql = "SELECT ts, first(b) FROM t SAMPLE BY 1h FILL('2025-01-01T00:00:00.000000Z'::timestamp IN '$today')";
                assertQuery(fillSql)
                        .noLeakCheck()
                        .fails(fillSql.indexOf("IN"), "fill value must be a constant expression");
                final String fillNotInSql = "SELECT ts, first(b) FROM t SAMPLE BY 1h FILL('2025-01-01T00:00:00.000000Z'::timestamp NOT IN '$today')";
                assertQuery(fillNotInSql)
                        .noLeakCheck()
                        .fails(fillNotInSql.indexOf("NOT"), "fill value must be a constant expression");

                // Static TICK literal in SAMPLE BY FILL folds and fills the gap bucket
                assertQuery("SELECT ts, first(b) FROM t SAMPLE BY 1h FILL('2025-01-01T00:00:00.000000Z'::timestamp IN '2025-01-01')")
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .returns("""
                                ts\tfirst
                                2025-01-01T00:00:00.000000Z\tfalse
                                2025-01-01T01:00:00.000000Z\ttrue
                                2025-01-01T02:00:00.000000Z\tfalse
                                """);

                // Live view ANCHOR EXPRESSION rejects date-variable TICK expressions as non-deterministic
                final String lvSql = """
                        CREATE LIVE VIEW lv_tick FLUSH EVERY 1s START FROM NOW AS
                        SELECT ts, tm, sym, sum(x) OVER w AS s FROM t
                        WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION switch(tm IN '$today', true, 1L, 0L))
                        """;
                assertExceptionNoLeakCheck(
                        lvSql,
                        lvSql.indexOf("ANCHOR"),
                        "ANCHOR EXPRESSION must be deterministic"
                );

                // Static TICK literal in live view ANCHOR EXPRESSION compiles cleanly
                execute("""
                        CREATE LIVE VIEW lv_static FLUSH EVERY 1s START FROM NOW AS
                        SELECT ts, tm, sym, sum(x) OVER w AS s FROM t
                        WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION switch(tm IN '2025-01-01', true, 1L, 0L))
                        """);
                execute("DROP LIVE VIEW lv_static");

                // Table remains usable after rejected queries and DDL
                assertQuery("SELECT count() FROM t")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n2\n");
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testCompiledTickExprParallelFilterSharedStateAdvancesWithClock() throws Exception {
        // Verifies both shared read-only execution (standalone thread-safe tick filter) and
        // offerStateTo() state sharing (compound filter with a non-thread-safe regex sibling)
        // on a started multi-worker pool across clock changes on the same compiled factory.
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            TestUtils.execute(
                    pool,
                    (engine, compiler, context) -> {
                        engine.execute("CREATE TABLE t (x LONG, sym SYMBOL INDEX, s STRING, ts2 TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
                        engine.execute("""
                                INSERT INTO t
                                SELECT x,
                                       CASE WHEN x % 2 = 0 THEN 'alpha' ELSE 'beta' END::SYMBOL,
                                       CASE WHEN x % 2 = 0 THEN 'alpha' ELSE 'beta' END::STRING,
                                       timestamp_sequence('2025-01-20T00:00:00.000000Z', 3_600_000_000L),
                                       timestamp_sequence('2025-01-20T00:00:00.000000Z', 3_600_000_000L)
                                FROM long_sequence(120)
                                """, context);
                        final long day1 = MicrosFormatUtils.parseTimestamp("2025-01-21T12:00:00.000000Z");
                        final long day2 = MicrosFormatUtils.parseTimestamp("2025-01-23T12:00:00.000000Z");
                        final int savedJitMode = context.getJitMode();
                        try {
                            final String[][] queries = {
                                    // standalone contiguous (JIT-eligible)
                                    {
                                            "SELECT count(), min(ts2), max(ts2) FROM t WHERE ts2 IN '$today'",
                                            "count\tmin\tmax\n24\t2025-01-21T00:00:00.000000Z\t2025-01-21T23:00:00.000000Z\n",
                                            "count\tmin\tmax\n24\t2025-01-23T00:00:00.000000Z\t2025-01-23T23:00:00.000000Z\n"
                                    },
                                    // standalone range with time override (Java parallel filter, no per-worker clones)
                                    {
                                            "SELECT count(), min(ts2), max(ts2) FROM t WHERE ts2 IN '[$today-1d..$today]T09:00;1h'",
                                            "count\tmin\tmax\n2\t2025-01-20T09:00:00.000000Z\t2025-01-21T09:00:00.000000Z\n",
                                            "count\tmin\tmax\n2\t2025-01-22T09:00:00.000000Z\t2025-01-23T09:00:00.000000Z\n"
                                    },
                                    // indexed symbol pattern + thread-safe tick residual (exercises AdaptiveSymbolPattern)
                                    {
                                            "SELECT count(), min(ts2), max(ts2) FROM t WHERE sym ~ '^a.*' AND ts2 IN '$today'",
                                            "count\tmin\tmax\n12\t2025-01-21T01:00:00.000000Z\t2025-01-21T23:00:00.000000Z\n",
                                            "count\tmin\tmax\n12\t2025-01-23T01:00:00.000000Z\t2025-01-23T23:00:00.000000Z\n"
                                    },
                                    // compound with non-thread-safe regex sibling (forces per-worker clones + offerStateTo)
                                    {
                                            "SELECT count(), min(ts2), max(ts2) FROM t WHERE s ~ '^a.*' AND ts2 IN '$today'",
                                            "count\tmin\tmax\n12\t2025-01-21T01:00:00.000000Z\t2025-01-21T23:00:00.000000Z\n",
                                            "count\tmin\tmax\n12\t2025-01-23T01:00:00.000000Z\t2025-01-23T23:00:00.000000Z\n"
                                    },
                                    // compound range with time override + regex sibling
                                    {
                                            "SELECT count(), min(ts2), max(ts2) FROM t WHERE s ~ '^a.*' AND ts2 IN '[$today-1d..$today]T09:00;2h'",
                                            "count\tmin\tmax\n2\t2025-01-20T09:00:00.000000Z\t2025-01-21T09:00:00.000000Z\n",
                                            "count\tmin\tmax\n2\t2025-01-22T09:00:00.000000Z\t2025-01-23T09:00:00.000000Z\n"
                                    }
                            };
                            final StringSink out = new StringSink();
                            for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                                context.setJitMode(mode);
                                for (String[] q : queries) {
                                    setCurrentMicros(day1);
                                    context.initNow();
                                    try (RecordCursorFactory factory = compiler.compile(q[0], context).getRecordCursorFactory()) {
                                        final long expectedOpenEvals = factory.usesCompiledFilter() ? 2 : 1;

                                        long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                                        try (RecordCursor cursor = factory.getCursor(context)) {
                                            CursorPrinter.println(cursor, factory.getMetadata(), out);
                                        }
                                        Assert.assertEquals(
                                                "day1 open evals for " + q[0] + " [jitMode=" + mode + ']',
                                                expectedOpenEvals,
                                                CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore
                                        );
                                        TestUtils.assertEquals(q[1], out);
                                        assertFactory(factory)
                                                .withContext(context)
                                                .noLeakCheck()
                                                .noRandomAccess()
                                                .expectSize()
                                                .returns(q[1]);

                                        // Re-execute the same compiled factory on a later day to confirm worker
                                        // clones refresh their inherited intervals rather than keeping stale state.
                                        setCurrentMicros(day2);
                                        context.initNow();
                                        evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                                        try (RecordCursor cursor = factory.getCursor(context)) {
                                            CursorPrinter.println(cursor, factory.getMetadata(), out);
                                        }
                                        Assert.assertEquals(
                                                "day2 open evals for " + q[0] + " [jitMode=" + mode + ']',
                                                expectedOpenEvals,
                                                CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore
                                        );
                                        TestUtils.assertEquals(q[2], out);
                                        assertFactory(factory)
                                                .withContext(context)
                                                .noLeakCheck()
                                                .noRandomAccess()
                                                .expectSize()
                                                .returns(q[2]);
                                    }
                                }
                            }
                        } finally {
                            context.setJitMode(savedJitMode);
                            setCurrentMicros(-1);
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testCompiledTickExprValidatedAndEvaluatedOnceAcrossParallelWorkers() throws Exception {
        // Compiling a parallel filter, filter-stealing aggregate/TopK, parallel group-by inner
        // projection, or compound filter with a non-thread-safe sibling must validate each
        // compiled tick expression once rather than (W + 1) or (2W + 1) times, and cursor open
        // must evaluate it once per filter tree rather than once per worker clone.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x,
                               rnd_symbol('a', 'b', 'c') sym,
                               rnd_str('aa', 'bb') s,
                               timestamp_sequence('2025-01-20T00:00:00.000000Z', 60_000_000L) ts2,
                               timestamp_sequence('2025-01-20T00:00:00.000000Z', 60_000_000L) ts
                        FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String[] queries = {
                    // standalone range row filter (Java parallel filter)
                    "SELECT * FROM t WHERE ts2 IN '[$today-1000d..$today]T09:00;1h'",
                    // standalone contiguous range row filter (JIT-eligible)
                    "SELECT * FROM t WHERE ts2 IN '$today-10000d..$today'",
                    // filter-stealing parallel unkeyed aggregates
                    "SELECT sum(x) FROM t WHERE ts2 IN '[$today-1000d..$today]T09:00;1h'",
                    "SELECT sum(x) FROM t WHERE ts2 IN '$today-10000d..$today'",
                    // filter-stealing parallel keyed aggregate
                    "SELECT sym, sum(x) FROM t WHERE ts2 IN '[$today-1000d..$today]T09:00;1h'",
                    // filter-stealing parallel TopK
                    "SELECT * FROM t WHERE ts2 IN '[$today-1000d..$today]T09:00;1h' ORDER BY x LIMIT 10",
                    // parallel group-by inner projection
                    "SELECT sum(CASE WHEN ts2 IN '[$today-1000d..$today]T09:00;1h' THEN x ELSE 0 END) FROM t",
                    // compound filter with non-thread-safe regex sibling (forces per-worker filter cloning)
                    "SELECT * FROM t WHERE s ~ 'a.*' AND ts2 IN '[$today-1000d..$today]T09:00;1h'",
                    "SELECT sum(x) FROM t WHERE s ~ 'a.*' AND ts2 IN '[$today-1000d..$today]T09:00;1h'",
                    "SELECT sum(CASE WHEN s ~ 'a.*' AND ts2 IN '[$today-1000d..$today]T09:00;1h' THEN x ELSE 0 END) FROM t",
                    // subqueries inside non-thread-safe cloned filter (exercises WhereClauseParser guard)
                    "SELECT * FROM t WHERE s ~ '^a.*' AND x = (SELECT max(x) FROM t WHERE ts IN '[$today-1000d..$today]T09:00;1h')",
                    // non-designated timestamp expression inside non-thread-safe cloned filter
                    "SELECT * FROM t WHERE s ~ '^a.*' AND dateadd('h', 1, ts2) IN '[$today-1000d..$today]T09:00;1h'"
            };
            final String[] invalidQueries = {
                    "SELECT * FROM t WHERE ts2 IN '[$today-2000d..$today]T09:00;1h'",
                    "SELECT sum(x) FROM t WHERE ts2 IN '[$today-2000d..$today]T09:00;1h'",
                    "SELECT sum(CASE WHEN ts2 IN '[$today-2000d..$today]T09:00;1h' THEN x ELSE 0 END) FROM t",
                    "SELECT * FROM t WHERE s ~ 'a.*' AND ts2 IN '[$today-2000d..$today]T09:00;1h'",
                    "SELECT * FROM t WHERE s ~ 'a.*' AND x = (SELECT max(x) FROM t WHERE ts IN '[$today-2000d..$today]T09:00;1h')"
            };
            try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, 8)) {
                for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    ctx.setJitMode(mode);
                    for (String sql : queries) {
                        final long valBefore = CompiledTickExpression.getValidateCallCountForTesting();
                        try (RecordCursorFactory factory = select(sql, ctx)) {
                            Assert.assertFalse(ctx.isCompilingWorkerClone());
                            Assert.assertEquals(
                                    "compile validate() count for " + sql + " [jitMode=" + mode + ']',
                                    1,
                                    CompiledTickExpression.getValidateCallCountForTesting() - valBefore
                            );
                            final long expectedOpenEvals = factory.usesCompiledFilter() ? 2 : 1;
                            final long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                //noinspection StatementWithEmptyBody
                                while (cursor.hasNext()) {
                                    // drain
                                }
                            }
                            Assert.assertEquals(
                                    "cursor open evaluate() count for " + sql + " [jitMode=" + mode + ']',
                                    expectedOpenEvals,
                                    CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore
                            );
                        }
                    }

                    for (String badSql : invalidQueries) {
                        final long valBefore = CompiledTickExpression.getValidateCallCountForTesting();
                        try (RecordCursorFactory ignored = select(badSql, ctx)) {
                            Assert.fail("expected SqlException for " + badSql);
                        } catch (SqlException expected) {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "Date range expansion produces too many intervals (max 1024)");
                            Assert.assertFalse(ctx.isCompilingWorkerClone());
                            Assert.assertEquals(
                                    "error-path validate() count for " + badSql,
                                    1,
                                    CompiledTickExpression.getValidateCallCountForTesting() - valBefore
                            );
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testCompiledTickExprLazyWorkerFallbackWithoutOfferStateTo() throws Exception {
        // Functions that initialize child expressions manually without propagating offerStateTo()
        // leave worker EqTimestampCompiledTickExprFunction clones with isStateInherited == false.
        // UnaryFunction, BinaryFunction and MultiArgFunction propagate it to their args, so each
        // case puts the TICK expression in an argument that its parent initializes on its own: a
        // regex pattern, a regexp_replace() pattern and a value of a symbol IN list.
        // Worker clones must still skip eager compileTickExpr() during SQL compilation, compile
        // lazily on the first cursor open, preserve EXPIRE ROWS leniency, reuse the lazily
        // compiled expression on later opens, and return exact results across clock changes.
        final AtomicLong xnysLookups = new AtomicLong();
        final FactoryProvider previousFactoryProvider = factoryProvider;
        useCountingTickCalendar(xnysLookups);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 8);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 16);
        try {
            assertMemoryLeak(() -> {
                final int workerCount = 4;
                final WorkerPool pool = new TestWorkerPool(workerCount, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
                TestUtils.execute(
                        pool,
                        (eng, compiler, context) -> {
                            setCurrentMicros(MONDAY_NOON);
                            try {
                                createWorkerCloneTickTable(eng, context, false);

                                // {sql, fridayExpectedCount, mondayExpectedCount}
                                final String[][] calendarCases = {
                                        {
                                                "SELECT count() FROM t WHERE s ~ CASE WHEN '2025-01-27T15:00:00.000000Z'::timestamp IN '$today#XNYS;1h'::VARCHAR THEN 'abc' ELSE 'zzz' END",
                                                "0",
                                                "42"
                                        },
                                        {
                                                "SELECT count() FROM t WHERE regexp_replace(s, CASE WHEN '2025-01-27T15:00:00.000000Z'::timestamp IN concat('$today', '#XNYS;1h') THEN 'abc' ELSE 'zzz' END, 'x') = 'x1'",
                                                "0",
                                                "42"
                                        },
                                        {
                                                "SELECT count() FROM t WHERE sym_plain IN ('zzz', CASE WHEN '2025-01-27T15:00:00.000000Z'::timestamp IN '$today#XNYS;1h' THEN 'abc1' ELSE 'yyy' END) AND s ~ 'abc'",
                                                "0",
                                                "42"
                                        }
                                };

                                for (String[] c : calendarCases) {
                                    setCurrentMicros(FRIDAY_NOON);
                                    context.initNow();
                                    xnysLookups.set(0);
                                    final long valBefore = CompiledTickExpression.getValidateCallCountForTesting();
                                    try (RecordCursorFactory factory = compiler.compile(c[0], context).getRecordCursorFactory()) {
                                        Assert.assertEquals("compile xnys lookups for " + c[0], 1, xnysLookups.get());
                                        Assert.assertEquals("compile validate() count for " + c[0], 1, CompiledTickExpression.getValidateCallCountForTesting() - valBefore);

                                        // First open lazily compiles the worker clones once.
                                        xnysLookups.set(0);
                                        try (RecordCursor cursor = factory.getCursor(context)) {
                                            Assert.assertTrue(cursor.hasNext());
                                            Assert.assertEquals("friday count for " + c[0], Long.parseLong(c[1]), cursor.getRecord().getLong(0));
                                        }
                                        Assert.assertEquals("first open lazy xnys lookups for " + c[0], workerCount, xnysLookups.get());

                                        // Second open on a different day reuses the lazily compiled worker expressions.
                                        setCurrentMicros(MONDAY_NOON);
                                        context.initNow();
                                        xnysLookups.set(0);
                                        try (RecordCursor cursor = factory.getCursor(context)) {
                                            Assert.assertTrue(cursor.hasNext());
                                            Assert.assertEquals("monday count for " + c[0], Long.parseLong(c[2]), cursor.getRecord().getLong(0));
                                        }
                                        Assert.assertEquals("second open xnys lookups for " + c[0], 0, xnysLookups.get());
                                    }
                                }
                            } finally {
                                setCurrentMicros(-1);
                            }
                        },
                        configuration,
                        LOG
                );

                // EXPIRE ROWS combined with a non-propagating wrapper on a WAL materialized view:
                // at 12:00Z, '$today + 18h..$now' is reversed and throws unless lazy worker
                // compilation replays setExpiryPolicy(true). The policy of mv_exp_in puts the TICK
                // expression in a symbol IN list value, which the worker clones compile lazily, and
                // expires every row with sym_plain = 'abc1', the rows that s ~ 'abc' matches, once
                // the range holds 19:00. within_box() of mv_exp_wb hands the lenient intervals of
                // the primary down to the worker clones instead.
                final long mondayEvening = MicrosFormatUtils.parseTimestamp("2025-01-27T20:00:00.000000Z");
                setCurrentMicros(MONDAY_NOON);
                try {
                    createWorkerCloneTickTable(engine, sqlExecutionContext, true);
                    execute(
                            "CREATE MATERIALIZED VIEW mv_exp_in AS (SELECT * FROM t_wal) " +
                                    "EXPIRE ROWS WHEN sym_plain IN ('zzz', CASE WHEN '2025-01-27T19:00:00.000000Z'::timestamp IN '$today + 18h..$now' THEN 'abc1' ELSE 'yyy' END)"
                    );
                    execute(
                            "CREATE MATERIALIZED VIEW mv_exp_wb AS (SELECT * FROM t_wal) " +
                                    "EXPIRE ROWS WHEN within_box(CASE WHEN tm IN '$today + 18h..$now' THEN 1.0 ELSE 999.0 END, 1.0, 0.0, 0.0, 10.0, 10.0)"
                    );
                    drainWalAndMatViewQueues();
                    try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, workerCount)) {
                        // {view, mondayNoonExpectedCount, mondayEveningExpectedCount}
                        for (Object[] c : new Object[][]{{"mv_exp_in", 42L, 0L}, {"mv_exp_wb", 42L, 37L}}) {
                            setCurrentMicros(MONDAY_NOON);
                            ctx.initNow();
                            try (RecordCursorFactory factory = select("SELECT count() FROM " + c[0] + " WHERE s ~ 'abc'", ctx)) {
                                Assert.assertEquals("monday noon count for " + c[0], (long) c[1], executeCountOrRowCount(factory, ctx, false));

                                setCurrentMicros(mondayEvening);
                                ctx.initNow();
                                Assert.assertEquals("monday evening count for " + c[0], (long) c[2], executeCountOrRowCount(factory, ctx, false));
                            }
                        }
                    }
                } finally {
                    setCurrentMicros(-1);
                }
            });
        } finally {
            factoryProvider = previousFactoryProvider;
        }
    }

    @Test
    public void testCompiledTickExprWorkerClonesDoNotRecompile() throws Exception {
        // Compound non-thread-safe parallel filters, parallel group-by inner projections, and
        // EXPIRE ROWS compound reads clone the filter AST W times for workers. Worker clones
        // inherit intervals via offerStateTo() and must skip eager compileTickExpr() during
        // SQL compilation rather than compiling the TICK expression W + 1 times.
        final AtomicLong xnysLookups = new AtomicLong();
        final FactoryProvider previousFactoryProvider = factoryProvider;
        useCountingTickCalendar(xnysLookups);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 8);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 16);
        try {
            assertMemoryLeak(() -> {
                final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
                TestUtils.execute(
                        pool,
                        (eng, compiler, context) -> {
                            setCurrentMicros(MONDAY_NOON);
                            final int savedJitMode = context.getJitMode();
                            try {
                                createWorkerCloneTickTable(eng, context, false);

                                // {sql, fridayExpectedCount, mondayExpectedCount, isRowCountQuery}
                                final String[][] singleCompileQueries = {
                                        {
                                                "SELECT count() FROM t WHERE tm IN '[$today, 2025-01-24T[00..12]:[00..59]:00]#XNYS;1m' AND s ~ 'abc'",
                                                "5", "10", "false"
                                        },
                                        {
                                                "SELECT x FROM t WHERE tm IN '[$today, 2025-01-24T[00..12]:[00..59]:00]#XNYS;1m' AND s ~ 'abc'",
                                                "5", "10", "true"
                                        },
                                        {
                                                "SELECT count() FROM t WHERE tm NOT IN '$today#XNYS;1h' AND s ~ 'abc'",
                                                "37", "32", "false"
                                        },
                                        {
                                                "SELECT count() FROM t WHERE tn IN '$today#XNYS;1h' AND s ~ 'abc'",
                                                "5", "10", "false"
                                        },
                                        {
                                                "SELECT count() FROM t WHERE dt IN '$today#XNYS;1h' AND s ~ 'abc'",
                                                "5", "10", "false"
                                        },
                                        {
                                                "SELECT count() FROM t WHERE tm IN '$today#XNYS;1h'::VARCHAR AND s ~ 'abc'",
                                                "5", "10", "false"
                                        },
                                        {
                                                "SELECT count() FROM t WHERE tm IN concat('$today', '#XNYS;1h') AND s ~ 'abc'",
                                                "5", "10", "false"
                                        },
                                        {
                                                "SELECT count() FROM t WHERE to_timestamp(s_ts, 'yyyy-MM-ddTHH:mm:ss') IN '$today#XNYS;1h'",
                                                "10", "20", "false"
                                        },
                                        {
                                                "SELECT sum(CASE WHEN tm IN '$today#XNYS;1h' AND s ~ 'abc' THEN 1 ELSE 0 END) FROM t",
                                                "5", "10", "false"
                                        },
                                        {
                                                "SELECT count() FROM t WHERE '2025-01-27T15:00:00.000000Z'::timestamp IN '$today#XNYS;1h' AND s ~ 'abc'",
                                                "0", "42", "false"
                                        },
                                        {
                                                "SELECT count() FROM t WHERE within_box(CASE WHEN tm IN '$today#XNYS;1h' THEN 1.0 ELSE 999.0 END, 1.0, 0.0, 0.0, 10.0, 10.0) AND s ~ 'abc'",
                                                "5", "10", "false"
                                        },
                                        {
                                                "SELECT count() FROM t WHERE within_radius(CASE WHEN tm IN '$today#XNYS;1h' THEN 1.0 ELSE 999.0 END, 1.0, 0.0, 0.0, 10.0) AND s ~ 'abc'",
                                                "5", "10", "false"
                                        }
                                };

                                for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                                    context.setJitMode(mode);
                                    for (String[] q : singleCompileQueries) {
                                        final String sql = q[0];
                                        final long friExpected = Long.parseLong(q[1]);
                                        final long monExpected = Long.parseLong(q[2]);
                                        final boolean isRowCount = Boolean.parseBoolean(q[3]);

                                        setCurrentMicros(FRIDAY_NOON);
                                        context.initNow();
                                        xnysLookups.set(0);
                                        final long valBefore = CompiledTickExpression.getValidateCallCountForTesting();
                                        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                                            Assert.assertFalse(context.isCompilingWorkerClone());
                                            Assert.assertEquals("compile xnys lookups for " + sql + " [jit=" + mode + ']', 1, xnysLookups.get());
                                            Assert.assertEquals("compile validate() count for " + sql + " [jit=" + mode + ']', 1, CompiledTickExpression.getValidateCallCountForTesting() - valBefore);

                                            xnysLookups.set(0);
                                            long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                                            long actual = executeCountOrRowCount(factory, context, isRowCount);
                                            Assert.assertEquals("friday result for " + sql + " [jit=" + mode + ']', friExpected, actual);
                                            Assert.assertEquals("friday exec xnys lookups for " + sql, 0, xnysLookups.get());
                                            Assert.assertEquals("friday eval count for " + sql, 1, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);

                                            // Re-execute on Monday to verify lazy worker clones stay uncompiled and refresh intervals.
                                            setCurrentMicros(MONDAY_NOON);
                                            context.initNow();
                                            xnysLookups.set(0);
                                            evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                                            actual = executeCountOrRowCount(factory, context, isRowCount);
                                            Assert.assertEquals("monday result for " + sql + " [jit=" + mode + ']', monExpected, actual);
                                            Assert.assertEquals("monday exec xnys lookups for " + sql, 0, xnysLookups.get());
                                            Assert.assertEquals("monday eval count for " + sql, 1, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);
                                        }
                                    }
                                }

                                // Verify compile count stays constant across worker counts (W = 1, 4, 16)
                                // including PreparedSymbolPatternFilter (covering posting index + non-thread-safe
                                // sibling residual) and dynamic WINDOW JOIN RANGE BETWEEN bounds.
                                eng.execute("CREATE TABLE t_wj (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
                                eng.execute("""
                                        INSERT INTO t_wj VALUES
                                        ('2025-01-24T14:59:59.500000Z'),
                                        ('2025-01-27T14:59:59.500000Z'),
                                        ('2025-01-27T18:59:59.500000Z')
                                        """, context);
                                final String compoundSql = "SELECT count() FROM t WHERE tm IN '[$today, 2025-01-24T[00..12]:[00..59]:00]#XNYS;1m' AND s ~ 'abc'";
                                final String symPatternSql = "SELECT sym, tm FROM t WHERE sym ~ '^abc' AND s ~ 'abc' AND tm IN '[$today, 2025-01-24T[00..12]:[00..59]:00]#XNYS;1m'";
                                final String symPatternCountSql = "SELECT count() FROM t WHERE sym ~ '^abc' AND s ~ 'abc' AND tm IN '[$today, 2025-01-24T[00..12]:[00..59]:00]#XNYS;1m'";
                                final String dynamicWindowJoinSql = """
                                        SELECT sum(cnt) FROM (
                                            SELECT count(q.ts) cnt
                                            FROM t
                                            WINDOW JOIN t_wj q
                                            RANGE BETWEEN (CASE WHEN t.tm IN '[$today, 2025-01-24T[00..12]:[00..59]:00]#XNYS;1m' AND t.s ~ 'abc' THEN 1 ELSE 0 END) second PRECEDING
                                                      AND 0 second FOLLOWING EXCLUDE PREVAILING
                                        )""";
                                for (int w : new int[]{1, 4, 16}) {
                                    try (SqlExecutionContext wCtx = TestUtils.createSqlExecutionCtx(eng, w)) {
                                        wCtx.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                                        setCurrentMicros(FRIDAY_NOON);
                                        wCtx.initNow();

                                        xnysLookups.set(0);
                                        try (RecordCursorFactory ignored = compiler.compile(compoundSql, wCtx).getRecordCursorFactory()) {
                                            Assert.assertEquals("compound compile xnys lookups at W=" + w, 1, xnysLookups.get());
                                        }

                                        final StringSink plan = new StringSink();
                                        TestUtils.printSql(compiler, wCtx, "EXPLAIN " + symPatternSql, plan);
                                        TestUtils.assertContains("symPatternSql plan at W=" + w, plan, "Async Filter");
                                        TestUtils.assertContains("symPatternSql plan at W=" + w, plan, "AdaptiveSymbolPattern");
                                        TestUtils.assertContains("symPatternSql plan at W=" + w, plan, "CoveringIndex");

                                        for (boolean isRowCount : new boolean[]{true, false}) {
                                            final String patSql = isRowCount ? symPatternSql : symPatternCountSql;
                                            setCurrentMicros(FRIDAY_NOON);
                                            wCtx.initNow();
                                            xnysLookups.set(0);
                                            final long valBefore = CompiledTickExpression.getValidateCallCountForTesting();
                                            try (RecordCursorFactory factory = compiler.compile(patSql, wCtx).getRecordCursorFactory()) {
                                                Assert.assertFalse(wCtx.isCompilingWorkerClone());
                                                Assert.assertEquals("sym pattern compile xnys lookups at W=" + w, 1, xnysLookups.get());
                                                Assert.assertEquals("sym pattern compile validate() count at W=" + w, 1, CompiledTickExpression.getValidateCallCountForTesting() - valBefore);
                                                xnysLookups.set(0);
                                                long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                                                Assert.assertEquals(5L, executeCountOrRowCount(factory, wCtx, isRowCount));
                                                Assert.assertEquals(0, xnysLookups.get());
                                                Assert.assertEquals(1, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);

                                                setCurrentMicros(MONDAY_NOON);
                                                wCtx.initNow();
                                                xnysLookups.set(0);
                                                evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                                                Assert.assertEquals(10L, executeCountOrRowCount(factory, wCtx, isRowCount));
                                                Assert.assertEquals(0, xnysLookups.get());
                                                Assert.assertEquals(1, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);
                                            }
                                        }

                                        plan.clear();
                                        setCurrentMicros(FRIDAY_NOON);
                                        wCtx.initNow();
                                        TestUtils.printSql(compiler, wCtx, "EXPLAIN " + dynamicWindowJoinSql, plan);
                                        TestUtils.assertContains("dynamicWindowJoinSql plan at W=" + w, plan, "Async Window Join");

                                        xnysLookups.set(0);
                                        final long wjValBefore = CompiledTickExpression.getValidateCallCountForTesting();
                                        try (RecordCursorFactory factory = compiler.compile(dynamicWindowJoinSql, wCtx).getRecordCursorFactory()) {
                                            Assert.assertFalse(wCtx.isCompilingWorkerClone());
                                            Assert.assertEquals("dynamic window join compile xnys lookups at W=" + w, 1, xnysLookups.get());
                                            Assert.assertEquals("dynamic window join compile validate() count at W=" + w, 1, CompiledTickExpression.getValidateCallCountForTesting() - wjValBefore);
                                            xnysLookups.set(0);
                                            long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                                            Assert.assertEquals(5L, executeCountOrRowCount(factory, wCtx, false));
                                            Assert.assertEquals(0, xnysLookups.get());
                                            Assert.assertEquals(1, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);

                                            setCurrentMicros(MONDAY_NOON);
                                            wCtx.initNow();
                                            xnysLookups.set(0);
                                            evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                                            Assert.assertEquals(10L, executeCountOrRowCount(factory, wCtx, false));
                                            Assert.assertEquals(0, xnysLookups.get());
                                            Assert.assertEquals(1, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);
                                        }
                                    }
                                }

                                // Verify nested PreparedSymbolPatternFilter and dynamic WINDOW JOIN subqueries
                                // preserve an outer isCompilingWorkerClone == true flag for trailing conjuncts.
                                final String nestedSymPatternSql = "SELECT count() FROM t WHERE s ~ 'abc'"
                                        + " AND x > (SELECT count() FROM t WHERE sym ~ '^abc' AND s ~ 'abc')"
                                        + " AND tm IN '[$today, 2025-01-24T[00..12]:[00..59]:00]#XNYS;1m'";
                                final String nestedDynamicWindowJoinSql = """
                                        SELECT count() FROM t WHERE s ~ 'abc'
                                          AND x > (SELECT sum(cnt) FROM (
                                              SELECT count(q.ts) cnt
                                              FROM t
                                              WINDOW JOIN t_wj q
                                              RANGE BETWEEN (CASE WHEN t.s ~ 'abc' THEN 1 ELSE 0 END) second PRECEDING
                                                        AND 0 second FOLLOWING EXCLUDE PREVAILING
                                          ))
                                          AND tm IN '[$today, 2025-01-24T[00..12]:[00..59]:00]#XNYS;1m'""";
                                try (SqlExecutionContext wCtx = TestUtils.createSqlExecutionCtx(eng, 4)) {
                                    wCtx.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                                    for (Object[] nested : new Object[][]{
                                            {"nested sym pattern", nestedSymPatternSql, 0L, 10L},
                                            {"nested dynamic window join", nestedDynamicWindowJoinSql, 5L, 10L}
                                    }) {
                                        final String label = (String) nested[0];
                                        final String sql = (String) nested[1];
                                        setCurrentMicros(FRIDAY_NOON);
                                        wCtx.initNow();
                                        xnysLookups.set(0);
                                        final long valBefore = CompiledTickExpression.getValidateCallCountForTesting();
                                        try (RecordCursorFactory factory = compiler.compile(sql, wCtx).getRecordCursorFactory()) {
                                            Assert.assertFalse(wCtx.isCompilingWorkerClone());
                                            Assert.assertEquals(label + " compile xnys lookups", 1, xnysLookups.get());
                                            Assert.assertEquals(label + " compile validate() count", 1, CompiledTickExpression.getValidateCallCountForTesting() - valBefore);
                                            Assert.assertEquals(label + " friday count", (long) nested[2], executeCountOrRowCount(factory, wCtx, false));
                                            setCurrentMicros(MONDAY_NOON);
                                            wCtx.initNow();
                                            Assert.assertEquals(label + " monday count", (long) nested[3], executeCountOrRowCount(factory, wCtx, false));
                                        }
                                    }
                                }
                            } finally {
                                context.setJitMode(savedJitMode);
                                setCurrentMicros(-1);
                            }
                        },
                        configuration,
                        LOG
                );

                // WAL materialized view with EXPIRE ROWS + non-thread-safe reader filter: exercises
                // setExpiryPolicy(true) on both primary (compiledExpr != null) and worker clones
                // (compiledExpr == null), and verifies MV DDL error precedence stays unchanged.
                setCurrentMicros(MONDAY_NOON);
                try {
                    createWorkerCloneTickTable(engine, sqlExecutionContext, true);
                    execute("CREATE MATERIALIZED VIEW mv_exp AS (SELECT * FROM t_wal) EXPIRE ROWS WHEN tm NOT IN '$today#XNYS;1h'");
                    drainWalAndMatViewQueues();
                    try (SqlExecutionContext wCtx = TestUtils.createSqlExecutionCtx(engine, 8)) {
                        setCurrentMicros(FRIDAY_NOON);
                        wCtx.initNow();
                        xnysLookups.set(0);
                        final long valBefore = CompiledTickExpression.getValidateCallCountForTesting();
                        try (RecordCursorFactory factory = select("SELECT count() FROM mv_exp WHERE s ~ 'abc'", wCtx)) {
                            Assert.assertEquals("EXPIRE ROWS compile xnys lookups", 1, xnysLookups.get());
                            Assert.assertEquals("EXPIRE ROWS compile validate() count", 1, CompiledTickExpression.getValidateCallCountForTesting() - valBefore);

                            xnysLookups.set(0);
                            long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                            Assert.assertEquals(5L, executeCountOrRowCount(factory, wCtx, false));
                            Assert.assertEquals(0, xnysLookups.get());
                            Assert.assertEquals(1, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);

                            setCurrentMicros(MONDAY_NOON);
                            wCtx.initNow();
                            xnysLookups.set(0);
                            evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                            Assert.assertEquals(10L, executeCountOrRowCount(factory, wCtx, false));
                            Assert.assertEquals(0, xnysLookups.get());
                            Assert.assertEquals(1, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);
                        }
                    }

                    // WAL UPDATE exercises isBackgroundJob() == true during WAL apply on a compound filter.
                    setCurrentMicros(FRIDAY_NOON);
                    sqlExecutionContext.initNow();
                    execute("UPDATE t_wal SET x = x + 1000 WHERE tm IN '$today#XNYS;1h' AND s ~ 'abc'");
                    drainWalQueue();
                    assertQuery("SELECT count() FROM t_wal WHERE x > 1000")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n5\n");

                    // Primary compile error precedence must stay unchanged when non-deterministic functions are disallowed.
                    try {
                        execute("CREATE MATERIALIZED VIEW mv_bad AS (SELECT ts, count() cnt FROM t_wal WHERE tm IN '$today#BADCAL' SAMPLE BY 1h)");
                        Assert.fail("expected SqlException");
                    } catch (SqlException expected) {
                        TestUtils.assertContains(expected.getFlyweightMessage(), "Invalid day name: BADCAL");
                    }
                } finally {
                    setCurrentMicros(-1);
                }
            });
        } finally {
            factoryProvider = previousFactoryProvider;
        }
    }

    @Test
    public void testConstantLhsDateVariableTickExprEvaluatesAtRuntime() throws Exception {
        // Constant-LHS date-variable TICK IN must not fold at compile time before init() populates
        // intervals: it is a runtime constant that evaluates against the query clock on each run.
        final long jan01Noon = MicrosFormatUtils.parseTimestamp("2026-01-01T12:00:00.000000Z");
        final long jan02Noon = MicrosFormatUtils.parseTimestamp("2026-01-02T12:00:00.000000Z");
        final int jitMode = sqlExecutionContext.getJitMode();
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x::INT x,
                               timestamp_sequence('2026-01-01T00:00:00.000000Z', 3_600_000_000L) ts
                        FROM long_sequence(3)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            setCurrentMicros(jan01Noon);
            try {
                // Direct SELECT projections across constant temporal LHS shapes
                assertQuery("SELECT '2026-01-01'::timestamp IN '$today'").noLeakCheck().expectSize().returns("column\ntrue\n");
                assertQuery("SELECT '2026-01-01'::timestamp NOT IN '$today'").noLeakCheck().expectSize().returns("column\nfalse\n");
                assertQuery("SELECT NOT ('2026-01-01'::timestamp IN '$today')").noLeakCheck().expectSize().returns("column\nfalse\n");
                assertQuery("SELECT '2026-01-02'::timestamp IN '$today'").noLeakCheck().expectSize().returns("column\nfalse\n");
                assertQuery("SELECT '2026-01-01'::timestamp_ns IN '$today'").noLeakCheck().expectSize().returns("column\ntrue\n");
                assertQuery("SELECT '2026-01-01'::date IN '$today'").noLeakCheck().expectSize().returns("column\ntrue\n");
                assertQuery("SELECT '2026-01-01'::timestamp IN '$today'::varchar").noLeakCheck().expectSize().returns("column\ntrue\n");
                assertQuery("SELECT '2026-01-01T12:00:00.000000Z'::timestamp IN '$now-1h..$now+1h'").noLeakCheck().expectSize().returns("column\ntrue\n");
                assertQuery("SELECT dateadd('d', 1, '2025-12-31'::timestamp) IN '$today'").noLeakCheck().expectSize().returns("column\ntrue\n");
                assertQuery("SELECT NULL::timestamp IN '$today'").noLeakCheck().expectSize().returns("column\nfalse\n");
                assertQuery("SELECT NULL::timestamp NOT IN '$today'").noLeakCheck().expectSize().returns("column\ntrue\n");

                // Plans must keep the runtime predicate rather than folding to constant false / Empty table
                assertQuery("SELECT '2026-01-01'::timestamp IN '$today'")
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining("2026-01-01T00:00:00.000000Z in [")
                        .returns("column\ntrue\n");
                assertQuery("SELECT count() FROM t WHERE '2026-01-01'::timestamp IN '$today'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Filter filter: 2026-01-01T00:00:00.000000Z in [")
                        .returns("count\n3\n");

                // WHERE, boolean combinators, CASE, ASOF JOIN, GROUP BY, and subquery with JIT on and off
                for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(mode);
                    assertQuery("SELECT count() FROM t WHERE '2026-01-01'::timestamp IN '$today'").noLeakCheck().noRandomAccess().expectSize().returns("count\n3\n");
                    assertQuery("SELECT count() FROM t WHERE '2026-01-01'::timestamp NOT IN '$today'").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
                    assertQuery("SELECT count() FROM t WHERE x > 1 AND '2026-01-01'::timestamp IN '$today'").noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");
                    assertQuery("SELECT count() FROM t WHERE '2026-01-01'::timestamp IN '$today' OR x = 1").noLeakCheck().noRandomAccess().expectSize().returns("count\n3\n");
                    assertQuery("SELECT count() FROM t WHERE x > 1 AND '2026-01-01'::timestamp NOT IN '$today'").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
                    assertQuery("SELECT count() FROM t WHERE '2026-01-01'::timestamp IN '$today' AND '2026-01-01'::timestamp NOT IN '$yesterday'").noLeakCheck().noRandomAccess().expectSize().returns("count\n3\n");
                    assertQuery("SELECT CASE WHEN '2026-01-01'::timestamp IN '$today' THEN x ELSE -1 END FROM t").noLeakCheck().expectSize().returns("case\n1\n2\n3\n");
                    assertQuery("SELECT count() FROM t a ASOF JOIN (SELECT * FROM t WHERE '2026-01-01'::timestamp IN '$today') b").noLeakCheck().noRandomAccess().expectSize().returns("count\n3\n");
                    assertQuery("SELECT x, count() FROM t WHERE '2026-01-01'::timestamp IN '$today' GROUP BY x ORDER BY x").noLeakCheck().expectSize().returns("x\tcount\n1\t1\n2\t1\n3\t1\n");
                    assertQuery("SELECT * FROM (SELECT x, count() FROM t GROUP BY x) WHERE '2026-01-01'::timestamp IN '$today' ORDER BY x").noLeakCheck().expectSize().returns("x\tcount\n1\t1\n2\t1\n3\t1\n");
                }

                // Re-evaluation across day changes on a cached SELECT factory
                try (RecordCursorFactory factory = select("SELECT '2026-01-01'::timestamp IN '$today'")) {
                    setCurrentMicros(jan01Noon);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertTrue(cursor.getRecord().getBool(0));
                    }
                    setCurrentMicros(jan02Noon);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertFalse(cursor.getRecord().getBool(0));
                    }
                    setCurrentMicros(jan01Noon);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertTrue(cursor.getRecord().getBool(0));
                    }
                }

                // Re-evaluation across day changes on a cached WHERE runtime-const gate factory
                try (RecordCursorFactory factory = select("SELECT count() FROM t WHERE '2026-01-01'::timestamp IN '$today'")) {
                    setCurrentMicros(jan01Noon);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(3L, cursor.getRecord().getLong(0));
                    }
                    setCurrentMicros(jan02Noon);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(0L, cursor.getRecord().getLong(0));
                    }
                    setCurrentMicros(jan01Noon);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(3L, cursor.getRecord().getLong(0));
                    }
                }

                // Runtime date-range order error must not be swallowed by compile-time folding
                setCurrentMicros(jan01Noon);
                final String invertedSql = "SELECT '2026-01-01'::timestamp IN '$today+1d..$today'";
                try (RecordCursorFactory factory = select(invertedSql)) {
                    assertRunFails(factory, invertedSql, invertedSql.indexOf("'$today"), RANGE_ORDER_ERROR);
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testConstantLhsDateVariableTickExprParallelAndWindowJoin() throws Exception {
        // Parallel filters/aggregates (including offerStateTo across cloned worker filters with a
        // non-thread-safe sibling) and WINDOW JOIN batch deduplication must keep distinct
        // date-variable TICK expressions independent on both constant and column LHS.
        final long jan01Noon = MicrosFormatUtils.parseTimestamp("2026-01-01T12:00:00.000000Z");
        final long jan02Noon = MicrosFormatUtils.parseTimestamp("2026-01-02T12:00:00.000000Z");
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 16);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            TestUtils.execute(
                    pool,
                    (engine, compiler, context) -> {
                        engine.execute("""
                                CREATE TABLE t AS (
                                    SELECT (x % 4)::INT k,
                                           x::INT x,
                                           CASE WHEN x % 2 = 0 THEN 'alpha' ELSE 'beta' END::STRING s,
                                           timestamp_sequence('2026-01-01T00:00:00.000000Z', 60_000_000L) ts
                                    FROM long_sequence(1000)
                                ) TIMESTAMP(ts) PARTITION BY DAY
                                """, context);
                        engine.execute("""
                                CREATE TABLE a AS (
                                    SELECT timestamp_sequence('2026-01-01T00:00:00.000000Z', 3_600_000_000L) ts
                                    FROM long_sequence(2)
                                ) TIMESTAMP(ts) PARTITION BY DAY
                                """, context);
                        engine.execute("""
                                CREATE TABLE b AS (
                                    SELECT timestamp_sequence('2026-01-01T00:00:00.000000Z', 3_600_000_000L) ts
                                    FROM long_sequence(2)
                                ) TIMESTAMP(ts) PARTITION BY DAY
                                """, context);
                        setCurrentMicros(jan01Noon);
                        try {
                            context.initNow();
                            assertQuery("SELECT count() FROM t WHERE '2026-01-01'::timestamp IN '$today'")
                                    .withEngine(engine).withContext(context).noLeakCheck().noRandomAccess().expectSize().returns("count\n1000\n");
                            assertQuery("SELECT count() FROM t WHERE x > 100 AND '2026-01-01'::timestamp IN '$today'")
                                    .withEngine(engine).withContext(context).noLeakCheck().noRandomAccess().expectSize().returns("count\n900\n");
                            assertQuery("SELECT k, sum(CASE WHEN '2026-01-01'::timestamp IN '$today' THEN 1 ELSE 0 END) s FROM t GROUP BY k ORDER BY k")
                                    .withEngine(engine).withContext(context).noLeakCheck().expectSize().returns("k\ts\n0\t250\n1\t250\n2\t250\n3\t250\n");
                            assertQuery("SELECT k, mode('2026-01-01'::timestamp IN '$today') m FROM t GROUP BY k ORDER BY k")
                                    .withEngine(engine).withContext(context).noLeakCheck().expectSize().returns("k\tm\n0\ttrue\n1\ttrue\n2\ttrue\n3\ttrue\n");
                            assertQuery("SELECT a.k, count() FROM t a JOIN t b ON a.k = b.k WHERE '2026-01-01'::timestamp IN '$today' GROUP BY a.k ORDER BY a.k")
                                    .withEngine(engine).withContext(context).noLeakCheck().expectSize().returns("k\tcount\n0\t62500\n1\t62500\n2\t62500\n3\t62500\n");

                            // Compound parallel filter with non-thread-safe regex sibling + offerStateTo across day changes
                            try (RecordCursorFactory factory = compiler.compile(
                                    "SELECT count() FROM t WHERE s ~ '^a.*' AND '2026-01-01'::timestamp IN '$today'",
                                    context
                            ).getRecordCursorFactory()) {
                                setCurrentMicros(jan01Noon);
                                context.initNow();
                                long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                                try (RecordCursor cursor = factory.getCursor(context)) {
                                    Assert.assertTrue(cursor.hasNext());
                                    Assert.assertEquals(500L, cursor.getRecord().getLong(0));
                                }
                                Assert.assertEquals(1, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);

                                setCurrentMicros(jan02Noon);
                                context.initNow();
                                evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                                try (RecordCursor cursor = factory.getCursor(context)) {
                                    Assert.assertTrue(cursor.hasNext());
                                    Assert.assertEquals(0L, cursor.getRecord().getLong(0));
                                }
                                Assert.assertEquals(1, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);

                                setCurrentMicros(jan01Noon);
                                context.initNow();
                                evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                                try (RecordCursor cursor = factory.getCursor(context)) {
                                    Assert.assertTrue(cursor.hasNext());
                                    Assert.assertEquals(500L, cursor.getRecord().getLong(0));
                                }
                                Assert.assertEquals(1, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);
                            }

                            // Distinct TICK expressions over the same LHS must not be deduplicated in WINDOW JOIN
                            final String expectedWj = """
                                    ts\tf1\tf2
                                    2026-01-01T00:00:00.000000Z\ttrue\tfalse
                                    2026-01-01T01:00:00.000000Z\ttrue\tfalse
                                    """;
                            assertQuery("SELECT a.ts, first('2026-01-01'::timestamp IN '$today') f1, first('2026-01-01'::timestamp IN '$yesterday') f2 "
                                    + "FROM a WINDOW JOIN b RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING")
                                    .withEngine(engine).withContext(context).noLeakCheck().timestamp("ts").noRandomAccess().returns(expectedWj);
                            assertQuery("SELECT a.ts, first(b.ts IN '$today') f1, first(b.ts IN '$yesterday') f2 "
                                    + "FROM a WINDOW JOIN b RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING")
                                    .withEngine(engine).withContext(context).noLeakCheck().timestamp("ts").noRandomAccess().returns(expectedWj);
                        } finally {
                            setCurrentMicros(-1);
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testDateListElementWithTimeListAndListTimeFailsAsLiteralAndAsBindVariable() throws Exception {
        // a month element with a time list of its own, in a date list with a time part: the literal
        // selected 10:00 of every day in January
        assertMalformedTickExprFails("[2024-01T[09:00,10:00], $today]T10:00", "Invalid date");
    }

    @Test
    public void testDateListElementWithTimeListAndListTimeFailsInEveryContext() throws Exception {
        // A static element with a time part of its own that starts with a bracket, under a time of
        // the list, fails the query as it compiles, wherever the query holds the literal, at the
        // position of the literal, with the error that a bind variable with the expression fails the
        // query with as it runs. The literal selected 10:00 on every day of January.
        assertMemoryLeak(() -> {
            createContextTables();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            try {
                final String tickExpr = "[2024-01T[09:00,10:00], $today]T10:00";
                final String error = "Invalid date: 2024-01-01T09:00T10:00";
                assertTickExprFailsInEveryContext(tickExpr, error, tickExpr, error);
                // NOT IN
                final String notIn = "SELECT count() FROM t WHERE ts NOT IN ";
                assertExceptionNoLeakCheck(notIn + "'" + tickExpr + "'", notIn.length(), error);
                bindVariableService.clear();
                bindVariableService.setStr(0, tickExpr);
                assertExceptionNoLeakCheck(notIn + "$1", notIn.length(), error);
                bindVariableService.clear();
                // a monotonic function of the designated timestamp, whose interval the scan inverts
                // as it opens: the element on a month, and the one on days, which the IR rejected
                for (String[] literal : new String[][]{
                        {tickExpr, error},
                        {"[2024-01-[01..03]T[09:00], $today]T10:00", "Invalid date: 2024-01-01T09:00T10:00"}
                }) {
                    final String sql = "SELECT count() FROM t WHERE to_timezone(ts, 'UTC') IN '" + literal[0] + "'";
                    assertExceptionNoLeakCheck(sql, sql.indexOf("'" + literal[0]), literal[1]);
                }
                // the table keeps answering: 10:00 on each day of January, of which it has four
                assertIntrinsicRows("ts IN '[2024-01, $today]T10:00'", "4\t2024-01-01T10:00:00.000000Z\t2024-01-04T10:00:00.000000Z");
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDateListElementWithTimeListAndListTimeFailsOnEveryTimestampType() throws Exception {
        // A static element with a time part of its own that starts with a bracket, under a time of
        // the list, fails the query on a designated nanosecond timestamp, a nullable timestamp, and a
        // DATE, which IN compares as a microsecond timestamp: as a literal as the query compiles, and
        // as a bind variable as it runs. A month element without a time part of its own selects the
        // time of the list on each of its days.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tn (ts TIMESTAMP_NS, ts2 TIMESTAMP, d DATE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tn VALUES
                    ('2024-01-02T10:00:00.000000000Z', '2024-01-02T10:00:00.000000Z', '2024-01-02T10:00:00.000Z'),
                    ('2024-01-05T10:00:30.000000000Z', '2024-01-05T10:00:30.000000Z', '2024-01-05T10:00:30.000Z'),
                    ('2024-01-05T11:00:00.000000000Z', NULL, NULL)
                    """);
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            try {
                final String tickExpr = "[2024-01T[09:00,10:00], $today]T10:00";
                final String error = "Invalid date: 2024-01-01T09:00T10:00";
                // the minute of 10:00 holds the rows at 10:00 and at 10:00:30, and neither the row at
                // 11:00 nor the NULL
                for (String[] column : new String[][]{
                        {"ts", "2\t2024-01-02T10:00:00.000000000Z\t2024-01-05T10:00:30.000000000Z"},
                        {"ts2", "2\t2024-01-02T10:00:00.000000Z\t2024-01-05T10:00:30.000000Z"},
                        {"d", "2\t2024-01-02T10:00:00.000Z\t2024-01-05T10:00:30.000Z"}
                }) {
                    final String query = "SELECT count(), min(" + column[0] + "), max(" + column[0] + ") FROM tn WHERE " + column[0] + " IN ";
                    assertExceptionNoLeakCheck(query + "'" + tickExpr + "'", query.length(), error);
                    for (boolean isVarchar : new boolean[]{false, true}) {
                        setTickExprBindVariable(tickExpr, isVarchar);
                        assertExceptionNoLeakCheck(query + "$1", query.length(), error);
                    }
                    bindVariableService.clear();
                    assertQuery(query + "'[2024-01, $today]T10:00'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\tmin\tmax\n" + column[1] + "\n");
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDateListWithDenseTimeExpansionAndDayFilter() throws Exception {
        // The minute expansion emits 1440 intervals per date, past the incremental merge
        // threshold (256). 2024-01-03 is a Wednesday and 2024-01-04 a Thursday, so #Wed keeps
        // 2024-01-03 only.
        assertMemoryLeak(() -> {
            createHourlyTable();
            final String expectedRow = "24\t2024-01-03T00:00:00.000000Z\t2024-01-03T23:00:00.000000Z";
            // the hour expansion stays below the threshold
            assertTickExprMatches("[2024-01-03,2024-01-04]T[00..23]#Wed", expectedRow);
            assertTickExprMatches("[2024-01-03,2024-01-04]T[00..23]:[00..59]#Wed", expectedRow);
            assertTickExprBindVariableMatches("[2024-01-03,2024-01-04]T[00..23]:[00..59]#Wed", expectedRow);
        });
    }

    @Test
    public void testDateListWithDenseTimeExpansionAndTimezone() throws Exception {
        // The minute expansion emits 1440 intervals per date, past the incremental merge
        // threshold (256). +02:00 shifts both dates two hours back, so the list covers
        // 2024-01-01T22:00Z to 2024-01-03T21:59:59.999999Z.
        assertMemoryLeak(() -> {
            createHourlyTable();
            final String expectedRow = "48\t2024-01-01T22:00:00.000000Z\t2024-01-03T21:00:00.000000Z";
            // the hour expansion stays below the threshold
            assertTickExprMatches("[2024-01-02,2024-01-03]T[00..23]@+02:00", expectedRow);
            assertTickExprMatches("[2024-01-02,2024-01-03]T[00..23]:[00..59]@+02:00", expectedRow);
            assertTickExprBindVariableMatches("[2024-01-02,2024-01-03]T[00..23]:[00..59]@+02:00", expectedRow);
        });
    }

    @Test
    public void testDateVariableBareTimeListInCachedPlanFollowsDayChange() throws Exception {
        // A bare date variable takes a bracketed time part, as in $todayT[09:00,14:30], the same way
        // as [$today]T[09:00,14:30]. A cached plan must move the slots to the next day along with
        // $today wherever it evaluates them: in the interval scan, for IN, NOT IN and the second IN
        // of an OR, and in the row filter, with the JIT on and off. The compiled form represents the
        // first time part and parses the second one on every execution.
        assertMemoryLeak(() -> {
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (String slots : new String[]{"$todayT[09:00,14:30]", "$todayT[09,14]:[00,30]"}) {
                    for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(mode);
                        // ts is the designated timestamp, so its IN narrows the interval scan, and ts2
                        // is not, so the row filter evaluates its IN
                        for (String column : new String[]{"ts", "ts2"}) {
                            final String select = "SELECT count(), min(" + column + "), max(" + column + ") FROM t WHERE ";
                            assertHeldFactoryFollowsDayChange(
                                    select + column + " IN '" + slots + "'",
                                    "2\t2024-01-02T09:00:00.000000Z\t2024-01-02T14:30:00.000000Z",
                                    "2\t2024-01-03T09:00:00.000000Z\t2024-01-03T14:30:00.000000Z"
                            );
                            assertHeldFactoryFollowsDayChange(
                                    select + column + " NOT IN '" + slots + "'",
                                    "1\t2024-01-02T10:30:00.000000Z\t2024-01-02T10:30:00.000000Z",
                                    "4\t2024-01-02T09:00:00.000000Z\t2024-01-03T10:30:00.000000Z"
                            );
                        }
                        assertHeldFactoryFollowsDayChange(
                                "SELECT count(), min(ts), max(ts) FROM t WHERE ts IN '2024-01-05' OR ts IN '" + slots + "'",
                                "2\t2024-01-02T09:00:00.000000Z\t2024-01-02T14:30:00.000000Z",
                                "2\t2024-01-03T09:00:00.000000Z\t2024-01-03T14:30:00.000000Z"
                        );
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testDateVariableBareTimeListParseErrorFails() throws Exception {
        // A bare date variable with a time part that does not parse fails the query with the
        // parser's message, at the position of the expression, the same as its bracketed form
        assertMemoryLeak(() -> {
            createHourlyTable();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z"));
            try {
                for (String tickExpr : new String[]{"$todayT[09,14]:[00,99]", "[$today]T[09,14]:[00,99]"}) {
                    final String error = "Invalid date: 2024-01-02T09:99";
                    // the interval scan
                    assertExceptionNoLeakCheck("SELECT count() FROM t WHERE ts IN '" + tickExpr + "'", 34, error);
                    assertExceptionNoLeakCheck("SELECT count() FROM t WHERE ts NOT IN '" + tickExpr + "'", 38, error);
                    // the row filter
                    assertExceptionNoLeakCheck("SELECT count() FROM t WHERE ts IN '" + tickExpr + "' OR ts = 0", 34, error);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDateVariableImpreciseDateNegativeDurationDayFilter() throws Exception {
        // Imprecise month + time override + day filter + negative duration crossing midnight must
        // return the same rows for compiled literals (interval scan and JIT/non-JIT row filters),
        // bind variables, and static literals.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY MONTH");
            execute("""
                    INSERT INTO t VALUES
                        ('2025-01-02T23:00:00.000000Z', '2025-01-02T23:00:00.000000Z'),
                        ('2025-01-03T23:00:00.000000Z', '2025-01-03T23:00:00.000000Z'),
                        ('2025-01-09T23:00:00.000000Z', '2025-01-09T23:00:00.000000Z'),
                        ('2025-01-10T23:00:00.000000Z', '2025-01-10T23:00:00.000000Z'),
                        ('2025-01-16T23:00:00.000000Z', '2025-01-16T23:00:00.000000Z'),
                        ('2025-01-17T23:00:00.000000Z', '2025-01-17T23:00:00.000000Z'),
                        ('2025-01-23T23:00:00.000000Z', '2025-01-23T23:00:00.000000Z'),
                        ('2025-01-24T23:00:00.000000Z', '2025-01-24T23:00:00.000000Z')
                    """);
            // Monday clock so $today does not match #Fri;-2h
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2026-06-15T12:00:00.000000Z"));
            try {
                final String expectedRow = "4\t2025-01-03T23:00:00.000000Z\t2025-01-24T23:00:00.000000Z";
                final String expected = "count\tmin\tmax\n" + expectedRow + "\n";

                // Compiled literals: interval scan, JIT row filter, and non-JIT row filter
                assertTickExprMatches("[$today, 2025-01]T00:30#Fri;-2h", expectedRow);
                assertTickExprMatches("[$today, 2025-01]T00:30#Fri;1h-3h", expectedRow);
                assertTickExprMatches("[$today, 2025-01]T00:30#workday;-2h", "8\t2025-01-02T23:00:00.000000Z\t2025-01-24T23:00:00.000000Z");

                // Non-designated timestamp literal + bind variable parity
                assertQuery("SELECT count(), min(ts2), max(ts2) FROM t WHERE ts2 IN '[$today, 2025-01]T00:30#Fri;-2h'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
                setTickExprBindVariable("[$today, 2025-01]T00:30#Fri;-2h", false);
                assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE ts IN $1")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
                assertQuery("SELECT count(), min(ts2), max(ts2) FROM t WHERE ts2 IN $1")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDateVariableInCachedCountFilterFollowsNow() throws Exception {
        // count() takes the count-only filter, which the JIT compiles apart from the row filter
        assertCachedFilterFollowsNow(
                "SELECT count() FROM t WHERE ts2 IN '$today..$now'",
                """
                        count
                        61
                        """,
                """
                        count
                        91
                        """
        );
    }

    @Test
    public void testDateVariableInCachedFilterFollowsDayChange() throws Exception {
        // A cached plan must move to the next day along with $today, rather than keep matching
        // the day it compiled on
        setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
        try {
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            final ObjList<MutationStep> steps = new ObjList<>();
            steps.add(MutationStep.of(
                    insertEveryTenMinutes("2024-01-02T00:00:00.000000Z", 61),
                    """
                            count\tmin\tmax
                            61\t2024-01-02T00:00:00.000000Z\t2024-01-02T10:00:00.000000Z
                            """
            ));
            steps.add(MutationStep.of(
                    () -> setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-03T10:00:00.000000Z")),
                    insertEveryTenMinutes("2024-01-03T00:00:00.000000Z", 61),
                    """
                            count\tmin\tmax
                            61\t2024-01-03T00:00:00.000000Z\t2024-01-03T10:00:00.000000Z
                            """
            ));
            assertQuery("SELECT count(), min(ts2), max(ts2) FROM t WHERE ts2 IN '$today'")
                    .noRandomAccess()
                    .expectSize()
                    .ddl("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY")
                    .mutateStepwise(steps);
        } finally {
            setCurrentMicros(-1);
        }
    }

    @Test
    public void testDateVariableInCachedFilterFollowsNow() throws Exception {
        // ts2 is not the designated timestamp, so the IN stays in the row filter
        assertCachedFilterFollowsNow(
                "SELECT count(), max(ts2) FROM t WHERE ts2 IN '$today..$now'",
                """
                        count\tmax
                        61\t2024-01-02T10:00:00.000000Z
                        """,
                """
                        count\tmax
                        91\t2024-01-02T15:00:00.000000Z
                        """
        );
    }

    @Test
    public void testDateVariableInCachedOrFilterFollowsNow() throws Exception {
        // the OR keeps the IN on the designated timestamp out of the interval scan, in the row filter
        assertCachedFilterFollowsNow(
                "SELECT count(), max(ts) FROM t WHERE ts IN '$today..$now' OR ts > '2030-01-01'",
                """
                        count\tmax
                        61\t2024-01-02T10:00:00.000000Z
                        """,
                """
                        count\tmax
                        91\t2024-01-02T15:00:00.000000Z
                        """
        );
    }

    @Test
    public void testDateVariableIntervalLimit() throws Exception {
        // A literal with a date variable evaluates its IR when the query runs, and must stop at the
        // interval limit where the parser stops
        assertMemoryLeak(() -> {
            createHourlyTable();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:30:00.000000Z"));
            try {
                final String tickExpr = "[$today..$today + 2000d]T09:00";
                final String error = "Date range expansion produces too many intervals (max 1024)";
                assertExceptionNoLeakCheck("SELECT count() FROM t WHERE ts IN '" + tickExpr + "'", 34, error);
                // the OR keeps the IN in the row filter
                assertExceptionNoLeakCheck("SELECT count() FROM t WHERE ts IN '" + tickExpr + "' OR ts = 0", 34, error);
                // a bind variable fails in the row filter too
                bindVariableService.clear();
                bindVariableService.setStr(0, tickExpr);
                assertExceptionNoLeakCheck("SELECT count() FROM t WHERE ts IN $1 OR ts = 0", -1, error);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDateVariableLiteralTimeShapes() throws Exception {
        // A literal with a date variable compiles to a form that re-evaluates for every query. Time
        // brackets and element suffixes must evaluate the same way as in a bind variable.
        assertMemoryLeak(() -> {
            // a row every ten minutes on 2024-01-02
            execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2024-01-02T00:00:00.000000Z', 600_000_000L) ts
                        FROM long_sequence(144)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z"));
            // the minutes 01:30 and 02:30
            assertTickExprMatches("[$today]T[01,02]:30", "2\t2024-01-02T01:30:00.000000Z\t2024-01-02T02:30:00.000000Z");
            // the minutes 01:00, 01:30, 02:00 and 02:30
            assertTickExprMatches("[$today]T[01..02]:[00,30]", "4\t2024-01-02T01:00:00.000000Z\t2024-01-02T02:30:00.000000Z");
            // 10:30 at +02:00 is 08:30Z
            assertTickExprMatches("[$today]T[10:30@+02:00,11:00]", "2\t2024-01-02T08:30:00.000000Z\t2024-01-02T11:00:00.000000Z");
            // 2024-01-02 is a Tuesday
            assertTickExprMatches("[$today#Tue]", "144\t2024-01-02T00:00:00.000000Z\t2024-01-02T23:50:00.000000Z");
            assertTickExprMatches("[$today#Mon, $yesterday]", "0\t\t");
        });
    }

    @Test
    public void testDateVariableNowAtMidnight() throws Exception {
        // https://github.com/questdb/questdb/issues/8083
        // $now and expressions on it stay points in time when they land exactly on midnight
        assertMemoryLeak(() -> {
            createHourlyTable();

            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T01:00:00.000000Z"));
            assertTickExprMatches("$now - 1h..$now", "2\t2024-01-02T00:00:00.000000Z\t2024-01-02T01:00:00.000000Z");

            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z"));
            assertTickExprMatches("$now - 2h..$now", "3\t2024-01-01T22:00:00.000000Z\t2024-01-02T00:00:00.000000Z");
            assertTickExprMatches("$now", "1\t2024-01-02T00:00:00.000000Z\t2024-01-02T00:00:00.000000Z");
        });
    }

    @Test
    public void testDateVariableRangeAddingNoIntervalWithMalformedElementSuffixFailsAsLiteral() throws Exception {
        // A date variable range that adds no interval when the query compiles, one that starts
        // after it ends or a range of business days that holds no business day, with a timezone or
        // day filter of its element that does not parse, fails a literal as the query compiles,
        // wherever the query holds it, at the position of the literal
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            try {
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
                assertLiteralFailsWhenQueryCompiles("[$tomorrow..$today@Bogus/Zone]", "invalid timezone: Bogus/Zone");
                assertLiteralFailsWhenQueryCompiles("[$tomorrow..$today#Xyz]", "Invalid day name: Xyz");
                assertLiteralFailsWhenQueryCompiles("[$now..$now - 1h@Bogus/Zone]", "invalid timezone: Bogus/Zone");
                // a Saturday
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-06T10:00:00.000000Z"));
                assertLiteralFailsWhenQueryCompiles("[$today..$today + 0bd@Bogus/Zone]", "invalid timezone: Bogus/Zone");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDateVariableRangeAddingNoIntervalWithMalformedElementSuffixFailsInEveryContext() throws Exception {
        // A date variable range that adds no interval, with a timezone of its element that does not
        // parse, fails the query wherever the query holds it, at the position of the expression: a
        // literal as the query compiles, and a bind variable as it runs, which fails on the order
        // of a range that starts after it ends first. At 03:00 the range from 09:30 to "now" starts
        // after it ends, and on Saturday 2024-01-06 the range of business days of the day holds
        // none.
        assertMemoryLeak(() -> {
            createContextTables();
            try {
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
                assertTickExprFailsInEveryContext(
                        "[$today + 570m..$now@Bogus/Zone]",
                        "invalid timezone: Bogus/Zone",
                        "[$today + 570m..$now@Bogus/Zone]",
                        "Invalid date range: start is after end"
                );
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-06T10:00:00.000000Z"));
                assertTickExprFailsInEveryContext(
                        "[$today..$today + 0bd@Bogus/Zone]",
                        "invalid timezone: Bogus/Zone",
                        "[$today..$today + 0bd@Bogus/Zone]",
                        "invalid timezone: Bogus/Zone"
                );
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDateVariableRangeAddingNoIntervalWithMalformedElementSuffixFailsOnEveryTimestampType() throws Exception {
        // A date variable range that adds no interval, with a timezone of its element that does not
        // parse, fails the query on a designated nanosecond timestamp, a nullable timestamp, and a
        // DATE, which IN compares as a microsecond timestamp: as a literal as the query compiles,
        // and as a bind variable, in the interval scan and in the row filter, and as a value of a
        // row as it runs. At 03:00 the range from 09:30 to "now" starts after it ends, and on
        // Saturday 2024-01-06 the range of business days of the day holds none. With a timezone
        // that parses, the first range selects the rows from 09:30 to 12:00 when the query runs at
        // 12:00, the second none, and the range of business days from the Saturday to the next one
        // the rows of Monday 2024-01-08, NULL aside.
        assertMemoryLeak(() -> {
            final String noDay = "[$today..$today + 0bd@Bogus/Zone]";
            execute("CREATE TABLE tn (ts TIMESTAMP_NS, ts2 TIMESTAMP, d DATE, s STRING, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tn VALUES "
                    + "('2024-01-02T09:30:00.000000000Z', '2024-01-02T09:30:00.000000Z', '2024-01-02T09:30:00.000Z', '" + noDay + "', '" + noDay + "'), "
                    + "('2024-01-08T09:30:00.000000000Z', '2024-01-08T09:30:00.000000Z', '2024-01-08T09:30:00.000Z', '" + noDay + "', '" + noDay + "'), "
                    + "('2024-01-08T11:00:00.000000000Z', NULL, NULL, '" + noDay + "', '" + noDay + "')");
            try {
                for (String[] column : new String[][]{
                        {"ts", "1\t2024-01-02T09:30:00.000000000Z\t2024-01-02T09:30:00.000000000Z", "2\t2024-01-08T09:30:00.000000000Z\t2024-01-08T11:00:00.000000000Z"},
                        {"ts2", "1\t2024-01-02T09:30:00.000000Z\t2024-01-02T09:30:00.000000Z", "1\t2024-01-08T09:30:00.000000Z\t2024-01-08T09:30:00.000000Z"},
                        {"d", "1\t2024-01-02T09:30:00.000Z\t2024-01-02T09:30:00.000Z", "1\t2024-01-08T09:30:00.000Z\t2024-01-08T09:30:00.000Z"}
                }) {
                    final String query = "SELECT count(), min(" + column[0] + "), max(" + column[0] + ") FROM tn WHERE " + column[0] + " IN ";
                    setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
                    final String reversed = query + "'[$today + 570m..$now@Bogus/Zone]'";
                    assertExceptionNoLeakCheck(reversed, reversed.indexOf('\''), "invalid timezone: Bogus/Zone");
                    try (RecordCursorFactory factory = select(query + "'[$today + 570m..$now@+00:00]'")) {
                        setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z"));
                        assertFactory(factory)
                                .withContext(sqlExecutionContext)
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\tmin\tmax\n" + column[1] + "\n");
                    }

                    setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-06T10:00:00.000000Z"));
                    final String literal = query + "'" + noDay + "'";
                    assertExceptionNoLeakCheck(literal, literal.indexOf('\''), "invalid timezone: Bogus/Zone");
                    for (boolean isVarchar : new boolean[]{false, true}) {
                        setTickExprBindVariable(noDay, isVarchar);
                        assertExceptionNoLeakCheck(query + "$1", query.length(), "invalid timezone: Bogus/Zone");
                        assertExceptionNoLeakCheck(query + "$1 OR " + column[0] + " > '2030-01-01'", query.length(), "invalid timezone: Bogus/Zone");
                        setTickExprBindVariable("[$today..$today + 0bd@+00:00]", isVarchar);
                        assertQuery(query + "$1")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\tmin\tmax\n0\t\t\n");
                        setTickExprBindVariable("[$today..$today + 1bd@+00:00]", isVarchar);
                        assertQuery(query + "$1")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\tmin\tmax\n" + column[2] + "\n");
                    }
                    bindVariableService.clear();
                }
                for (String column : new String[]{"s", "vc"}) {
                    final String sql = "SELECT count() FROM tn WHERE ts IN " + column;
                    assertExceptionNoLeakCheck(sql, sql.lastIndexOf(' ') + 1, "invalid timezone: Bogus/Zone");
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDateVariableRangeAddingNoIntervalWithMalformedElementSuffixFailsWhateverTheData() throws Exception {
        // A date variable range that adds no interval, with a timezone of its element that does not
        // parse, fails a literal as the query compiles, without reading data, on an empty table and
        // on one of a single row. A prepared query fails on the run that binds such an expression
        // on a Saturday, and keeps working on the runs before and after it, where the range of
        // business days from the Saturday to the next one selects Monday 2024-01-08.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE empty_table (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE single_row (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO single_row VALUES ('2024-01-08T09:30:00.000000Z')");
            // hourly rows from Saturday 2024-01-06 to Monday 2024-01-08
            execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2024-01-06T00:00:00.000000Z', 3_600_000_000L) ts
                        FROM long_sequence(72)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-06T10:00:00.000000Z"));
            try {
                for (String table : new String[]{"empty_table", "single_row"}) {
                    for (String tickExpr : new String[]{"[$today..$today + 0bd@Bogus/Zone]", "[$tomorrow..$today@Bogus/Zone]"}) {
                        final String sql = "SELECT count() FROM " + table + " WHERE ts IN '" + tickExpr + "'";
                        assertExceptionNoLeakCheck(sql, sql.indexOf('\''), "invalid timezone: Bogus/Zone");
                    }
                }
                final String monday = "count\tmin\tmax\n24\t2024-01-08T00:00:00.000000Z\t2024-01-08T23:00:00.000000Z\n";
                final String prepared = "SELECT count(), min(ts), max(ts) FROM t WHERE ts IN $1";
                bindVariableService.clear();
                bindVariableService.setStr(0, "[$today..$today + 1bd]");
                try (RecordCursorFactory factory = select(prepared)) {
                    assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns(monday);
                    bindVariableService.setStr(0, "[$today..$today + 0bd@Bogus/Zone]");
                    try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("the run with [$today..$today + 0bd@Bogus/Zone] should fail");
                    } catch (SqlException | CairoException e) {
                        TestUtils.assertEquals("invalid timezone: Bogus/Zone", e.getFlyweightMessage());
                        Assert.assertEquals(prepared.indexOf("$1"), e.getPosition());
                    }
                    bindVariableService.setStr(0, "[$today..$today + 1bd]");
                    assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns(monday);
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDateVariableRangeElementDayFilterBindVariable() throws Exception {
        // the range's own day filter keeps the Mondays: 2024-01-01 and 2024-01-08
        setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-01T12:00:00.000000Z"));
        final ObjList<BindVarTuple> cases = new ObjList<>();
        cases.add(BindVarTuple.ok(
                "range with its own day filter",
                """
                        count\tmin\tmax
                        48\t2024-01-01T00:00:00.000000Z\t2024-01-08T23:00:00.000000Z
                        """,
                bindVariableService -> bindVariableService.setStr(0, "[$today..$today+7d#Mon]")
        ));
        assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE ts IN $1")
                .noRandomAccess()
                .expectSize()
                // hourly rows from 2024-01-01T00:00 to 2024-01-14T23:00
                .ddl("""
                        CREATE TABLE t AS (
                            SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts
                            FROM long_sequence(336)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """)
                .assertBinds(cases);
    }

    @Test
    public void testDateVariableRangeElementSuffixInRowValueWithParallelFilterOnAndOff() throws Exception {
        // A value of a row with a range and a timezone and day filter of its element selects what
        // the literal selects, whether the filter runs in parallel, on a copy of the function for
        // each worker, or on the thread of the query. On Sunday 2025-01-19 at 12:00,
        // [$now - 2h..$now#Sun] holds the rows from 10:00 to 12:00, [$now - 2h..$now#Mon] none, and
        // [$today..$tomorrow@UTC+05#Sun] the Sunday at UTC+05, from 2025-01-18T19:00Z on. The queries
        // run on a started worker pool: its workers evaluate the frames they take with their own
        // copies of the filter, and the thread of the query the frames it takes with its filter.
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            TestUtils.execute(
                    pool,
                    (engine, compiler, context) -> {
                        // a row every 30 minutes from 2025-01-15T00:00 to 2025-01-27T23:30
                        engine.execute("""
                                CREATE TABLE t AS (
                                    SELECT timestamp_sequence('2025-01-15T00:00:00.000000Z', 1_800_000_000L) ts,
                                           '[$now - 2h..$now#Sun]'::STRING s1,
                                           '[$now - 2h..$now#Sun]'::VARCHAR vc1,
                                           '[$now - 2h..$now#Mon]'::STRING s2,
                                           '[$now - 2h..$now#Mon]'::VARCHAR vc2,
                                           '[$today..$tomorrow@UTC+05#Sun]'::STRING s3,
                                           '[$today..$tomorrow@UTC+05#Sun]'::VARCHAR vc3
                                    FROM long_sequence(624)
                                ) TIMESTAMP(ts) PARTITION BY DAY
                                """, context);
                        setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-19T12:00:00.000000Z"));
                        final boolean isParallelFilterEnabled = context.isParallelFilterEnabled();
                        try {
                            context.initNow();
                            for (boolean isParallel : new boolean[]{true, false}) {
                                context.setParallelFilterEnabled(isParallel);
                                for (String[] column : new String[][]{
                                        {"s1", "5\t2025-01-19T10:00:00.000000Z\t2025-01-19T12:00:00.000000Z"},
                                        {"vc1", "5\t2025-01-19T10:00:00.000000Z\t2025-01-19T12:00:00.000000Z"},
                                        {"s2", "0\t\t"},
                                        {"vc2", "0\t\t"},
                                        {"s3", "48\t2025-01-18T19:00:00.000000Z\t2025-01-19T18:30:00.000000Z"},
                                        {"vc3", "48\t2025-01-18T19:00:00.000000Z\t2025-01-19T18:30:00.000000Z"}
                                }) {
                                    assertQuery("SELECT ts FROM t WHERE ts IN " + column[0])
                                            .withEngine(engine)
                                            .withContext(context)
                                            .noLeakCheck()
                                            .assertsPlanContaining(isParallel ? "Async Filter workers: 4" : "Filter filter: ts in " + column[0]);
                                    assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE ts IN " + column[0])
                                            .withEngine(engine)
                                            .withContext(context)
                                            .noLeakCheck()
                                            .noRandomAccess()
                                            .expectSize()
                                            .withPlanContaining(isParallel ? "workers: 4" : "Filter filter: ts in " + column[0])
                                            .returns("count\tmin\tmax\n" + column[1] + "\n");
                                }
                            }
                        } finally {
                            context.setParallelFilterEnabled(isParallelFilterEnabled);
                            setCurrentMicros(-1);
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testDateVariableRangeElementZoneBeforeDayFilterInEveryFilterPath() throws Exception {
        // The timezone of a date variable range element ends at the day filter of the element:
        // UTC+05 is an offset rather than UTC, and +05 parses, for both kinds of range, in every
        // path that a query takes. On Sunday 2025-01-19 at 12:00, 10:00 to 12:00 at UTC+05 is 05:00
        // to 07:00Z, and the Sunday at UTC+05 runs from 2025-01-18T19:00Z to 2025-01-19T19:00Z.
        assertMemoryLeak(() -> {
            createHalfHourTables();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-19T12:00:00.000000Z"));
            try {
                assertTickExprInEveryFilterPath("[$now - 2h..$now@UTC+05#Sun]", 5, "2025-01-19T05:00", "2025-01-19T07:00");
                assertTickExprInEveryFilterPath("[$today..$tomorrow@UTC+05#Sun]", 48, "2025-01-18T19:00", "2025-01-19T18:30");
                assertTickExprInEveryFilterPath("[$today..$tomorrow@+05#Sun]", 48, "2025-01-18T19:00", "2025-01-19T18:30");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDateVariableRangeKeepsEndpointTimeOfDay() throws Exception {
        // https://github.com/questdb/questdb/issues/8083
        // A range endpoint keeps its time of day when the other endpoint is a whole day
        assertMemoryLeak(() -> {
            createHourlyTable();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.123456Z"));

            // both endpoints have a time of day
            assertTickExprMatches("$today + 6h..$today + 23h", "18\t2024-01-02T06:00:00.000000Z\t2024-01-02T23:00:00.000000Z");
            assertTickExprMatches("$now - 2h..$now", "2\t2024-01-02T09:00:00.000000Z\t2024-01-02T10:00:00.000000Z");

            // only one endpoint has a time of day
            assertTickExprMatches("$today + 18h..$tomorrow", "30\t2024-01-02T18:00:00.000000Z\t2024-01-03T23:00:00.000000Z");
            assertTickExprMatches("$now - 2h..$tomorrow", "39\t2024-01-02T09:00:00.000000Z\t2024-01-03T23:00:00.000000Z");
            assertTickExprMatches("$yesterday + 12h..$today", "36\t2024-01-01T12:00:00.000000Z\t2024-01-02T23:00:00.000000Z");
            assertTickExprMatches("$today + 6h..$today + 24h", "19\t2024-01-02T06:00:00.000000Z\t2024-01-03T00:00:00.000000Z");
            assertTickExprMatches("$today..$now", "11\t2024-01-02T00:00:00.000000Z\t2024-01-02T10:00:00.000000Z");
        });
    }

    @Test
    public void testDateVariableRangeMalformedZoneWithSlotZoneFailsInEveryContext() throws Exception {
        // A slot of a time list with a timezone of its own converts the clip of its range of days,
        // which "now" clips, with the timezone of the range first, which does not parse here. The
        // query fails at the position of the expression wherever it holds it, a prepared query fails
        // on every run that binds the expression and keeps working on the runs after them, and no
        // failure keeps pooled objects of the parser.
        assertMemoryLeak(() -> {
            createContextTables();
            final String malformed = "[$now..$tomorrow@Bogus/Zone]T[09:00@UTC]";
            // London keeps UTC in January: the slots at 09:00 of the day of "now" and of the next day
            final String wellFormed = "[$now..$tomorrow@Europe/London]T[09:00@UTC]";
            try {
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
                final int inUseCount = IntervalUtils.getPooledObjectsInUseCountForTesting();
                assertTickExprFailsInEveryContext(malformed, "invalid timezone: Bogus/Zone", malformed, "invalid timezone: Bogus/Zone");
                Assert.assertEquals(inUseCount, IntervalUtils.getPooledObjectsInUseCountForTesting());

                final String expected = "count\tmin\tmax\n2\t2024-01-02T09:00:00.000000Z\t2024-01-03T09:00:00.000000Z\n";
                final String prepared = "SELECT count(), min(ts), max(ts) FROM t WHERE ts IN $1";
                bindVariableService.clear();
                bindVariableService.setStr(0, wellFormed);
                try (RecordCursorFactory factory = select(prepared)) {
                    assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns(expected);
                    bindVariableService.setStr(0, malformed);
                    for (int i = 0; i < 2; i++) {
                        try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                            Assert.fail("the run with " + malformed + " should fail");
                        } catch (SqlException | CairoException e) {
                            TestUtils.assertEquals("invalid timezone: Bogus/Zone", e.getFlyweightMessage());
                            Assert.assertEquals(prepared.indexOf("$1"), e.getPosition());
                        }
                    }
                    bindVariableService.setStr(0, wellFormed);
                    assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns(expected);
                }
                Assert.assertEquals(inUseCount, IntervalUtils.getPooledObjectsInUseCountForTesting());
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDateVariableRangeWithDenseTimeExpansion() throws Exception {
        // The minute expansion emits 1440 intervals per day, past the incremental merge
        // threshold (256). A literal with a date variable compiles to a CompiledTickExpression,
        // which rejects a numeric expansion in the time of day, so a bind variable carries
        // these expressions to the parser.
        assertMemoryLeak(() -> {
            createHourlyTable();
            // $yesterday is Tuesday 2024-01-02 and $today Wednesday 2024-01-03
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-03T10:00:00.000000Z"));
            try {
                // the hour expansion stays below the threshold
                assertTickExprBindVariableMatches(
                        "[$yesterday..$today]T[00..23]#Tue",
                        "24\t2024-01-02T00:00:00.000000Z\t2024-01-02T23:00:00.000000Z"
                );
                assertTickExprBindVariableMatches(
                        "[$yesterday..$today]T[00..23]:[00..59]#Tue",
                        "24\t2024-01-02T00:00:00.000000Z\t2024-01-02T23:00:00.000000Z"
                );
                // +02:00 shifts both days two hours back
                assertTickExprBindVariableMatches(
                        "[$yesterday..$today]T[00..23]:[00..59]@+02:00",
                        "48\t2024-01-01T22:00:00.000000Z\t2024-01-03T21:00:00.000000Z"
                );
                // $now ends the range at 10:00 today
                assertTickExprBindVariableMatches(
                        "[$yesterday..$now]T[00..23]:[00..59]",
                        "35\t2024-01-02T00:00:00.000000Z\t2024-01-03T10:00:00.000000Z"
                );
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDateVariableRangeWithTickCalendarLazyFlush() throws Exception {
        // Compiled date-variable ranges with a list tick calendar lazily flush raw range intervals
        // through the calendar (and monotone forward fixed duration) when the raw count exceeds the
        // interval cap. Verifies end-to-end SQL execution across designated and non-designated
        // timestamp columns, literal and bind variable forms, JIT enabled/disabled, and TIMESTAMP /
        // TIMESTAMP_NS.
        useTickCalendar();
        assertMemoryLeak(() -> {
            for (String tsType : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                final boolean isNano = "TIMESTAMP_NS".equals(tsType);
                final String suffix = isNano ? ".000000000Z" : ".000000Z";
                execute("DROP TABLE IF EXISTS cal_range");
                execute("CREATE TABLE cal_range AS ("
                        + "SELECT dateadd('h', ((x - 1) % 2)::INT * 6, dateadd('d', ((x - 1) / 2)::INT, '2025-01-01T10:00:00.000000Z'::"
                        + tsType + ")) ts, "
                        + "dateadd('h', ((x - 1) % 2)::INT * 6, dateadd('d', ((x - 1) / 2)::INT, '2025-01-01T10:00:00.000000Z'::"
                        + tsType + ")) ts_nd "
                        + "FROM long_sequence(730)"
                        + ") TIMESTAMP(ts) PARTITION BY MONTH");
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-12-31T12:00:00.000000Z"));
                try {
                    final String yearHourly = "[$today-365d..$today]T[14:30,15:30,16:30,17:30,18:30,19:30,20:30]#XNYS;1h";
                    final String yearHourlyBare = "$today-365d..$todayT[14:30,15:30,16:30,17:30,18:30,19:30,20:30]#XNYS;1h";
                    final String preMarketEmpty = "[$today-200d..$today]T[09:00,09:30,10:00,10:30,11:00,11:30,12:00]#XNYS;30m";
                    final String nyThreeSlots = "[$today-1y..$today]T[09:30,12:00,15:30]@America/New_York#XNYS;30m";
                    // 250 XNYS trading days in 2025 have a 16:00Z row inside [14:30, 21:30) / [14:30, 20:30).
                    final String expected250 = "count\tmin\tmax\n250\t2025-01-02T16:00:00" + suffix + "\t2025-12-31T16:00:00" + suffix + "\n";
                    final String expectedEmpty = "count\tmin\tmax\n0\t\t\n";
                    // 165 XNYS trading days during EDT (2025-03-10..2025-10-31) have a 16:00Z row inside
                    // 12:00-12:30 EDT = 16:00-16:30Z; EST trading days match 0 rows.
                    final String expectedNyThreeSlots = "count\tmin\tmax\n165\t2025-03-10T16:00:00" + suffix + "\t2025-10-31T16:00:00" + suffix + "\n";

                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(jitMode);
                        for (String col : new String[]{"ts", "ts_nd"}) {
                            // Literal (list and bare)
                            assertQuery("SELECT count(), min(" + col + "), max(" + col + ") FROM cal_range WHERE " + col + " IN '" + yearHourly + "'")
                                    .noLeakCheck().noRandomAccess().expectSize().returns(expected250);
                            assertQuery("SELECT count(), min(" + col + "), max(" + col + ") FROM cal_range WHERE " + col + " IN '" + yearHourlyBare + "'")
                                    .noLeakCheck().noRandomAccess().expectSize().returns(expected250);
                            assertQuery("SELECT count(), min(" + col + "), max(" + col + ") FROM cal_range WHERE " + col + " IN '" + preMarketEmpty + "'")
                                    .noLeakCheck().noRandomAccess().expectSize().returns(expectedEmpty);
                            assertQuery("SELECT count(), min(" + col + "), max(" + col + ") FROM cal_range WHERE " + col + " IN '" + nyThreeSlots + "'")
                                    .noLeakCheck().noRandomAccess().expectSize().returns(expectedNyThreeSlots);

                            // Bind variable parity
                            bindVariableService.clear();
                            bindVariableService.setStr(0, yearHourly);
                            assertQuery("SELECT count(), min(" + col + "), max(" + col + ") FROM cal_range WHERE " + col + " IN $1")
                                    .noLeakCheck().noRandomAccess().expectSize().returns(expected250);
                            bindVariableService.setStr(0, preMarketEmpty);
                            assertQuery("SELECT count(), min(" + col + "), max(" + col + ") FROM cal_range WHERE " + col + " IN $1")
                                    .noLeakCheck().noRandomAccess().expectSize().returns(expectedEmpty);
                            bindVariableService.setStr(0, nyThreeSlots);
                            assertQuery("SELECT count(), min(" + col + "), max(" + col + ") FROM cal_range WHERE " + col + " IN $1")
                                    .noLeakCheck().noRandomAccess().expectSize().returns(expectedNyThreeSlots);
                        }
                    }
                    // Genuinely over-cap post-calendar range still fails SQL validation.
                    assertExceptionNoLeakCheck(
                            "SELECT count() FROM cal_range WHERE ts IN '[$today-365d..$today]T[14:30,15:30,16:30,17:30,18:30,19:30,20:30]#XNYS;1m'",
                            42,
                            "Date range expansion produces too many intervals (max 1024)"
                    );
                } finally {
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                    bindVariableService.clear();
                    setCurrentMicros(-1);
                }
            }
        });
    }

    @Test
    public void testDateVariableRangeWithTickCalendarLazyFlushTailNonEarlyDuration() throws Exception {
        // Verifies end-to-end SQL execution for lazy-calendar ranges followed by trailing elements
        // under non-early durations: negative-duration pre-duration union preserves touching rows
        // (count = 4, not 2), and multi-year ';1M' lists enforce identical pre-duration caps for
        // literals, bind variables, and element orders while keeping ';30d' and whole-day ';1M' working.
        final LongList multiYearSchedule = new LongList();
        for (LocalDate d = LocalDate.of(2022, 1, 1); !d.isAfter(LocalDate.of(2026, 12, 31)); d = d.plusDays(1)) {
            if (d.getDayOfWeek() != DayOfWeek.SATURDAY && d.getDayOfWeek() != DayOfWeek.SUNDAY) {
                final long dayStart = d.toEpochDay() * Micros.DAY_MICROS;
                multiYearSchedule.add(
                        dayStart + 14 * Micros.HOUR_MICROS + 30 * Micros.MINUTE_MICROS,
                        dayStart + 21 * Micros.HOUR_MICROS - 1
                );
            }
        }
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> exchange -> Chars.equalsIgnoreCase("XMULTI", exchange)
                        ? multiYearSchedule
                        : TestTickCalendarService.INSTANCE.getSchedule(exchange);
            }
        };
        assertMemoryLeak(() -> {
            for (String tsType : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                execute("DROP TABLE IF EXISTS cal_neg");
                execute("CREATE TABLE cal_neg (ts " + tsType + ", ts_nd " + tsType + ") TIMESTAMP(ts) PARTITION BY MONTH");
                execute("""
                        INSERT INTO cal_neg VALUES
                        ('2025-12-26T15:00:10.000000Z', '2025-12-26T15:00:10.000000Z'),
                        ('2025-12-26T15:00:45.000000Z', '2025-12-26T15:00:45.000000Z'),
                        ('2025-12-26T15:00:55.000000Z', '2025-12-26T15:00:55.000000Z'),
                        ('2025-12-26T15:01:10.000000Z', '2025-12-26T15:01:10.000000Z')
                        """);
                execute("DROP TABLE IF EXISTS cal_cap");
                execute("CREATE TABLE cal_cap (ts " + tsType + ", ts_nd " + tsType + ") TIMESTAMP(ts) PARTITION BY YEAR");
                execute("""
                        INSERT INTO cal_cap VALUES
                        ('2024-06-03T15:00:00.000000Z', '2024-06-03T15:00:00.000000Z'),
                        ('2026-06-03T15:00:00.000000Z', '2026-06-03T15:00:00.000000Z')
                        """);
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-12-31T12:00:00.000000Z"));
                try {
                    final String negExpr = "[$today-200d..$today, $today - 6299m..$today - 6298m]T[01:00,02:00,03:00,04:00,05:00,06:00,15:00]#XNYS;-30s";
                    final String capBracketFwd = "[$today-1200d..$today, 2026-[01..12]-[01..28]]T15:00#XMULTI;1M";
                    final String capBracketRev = "[2026-[01..12]-[01..28], $today-1200d..$today]T15:00#XMULTI;1M";
                    final String capDynamicFwd = "[$today-1433d..$today, $today+2d]T15:00#XMULTI;1M";
                    final String capDynamicRev = "[$today+2d, $today-1433d..$today]T15:00#XMULTI;1M";
                    final String earlyOkFwd = "[$today-1200d..$today, 2026-[01..12]-[01..28]]T15:00#XMULTI;30d";
                    final String wholeDayOk = "[$today-1500d..$today]#XMULTI;1M";

                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(jitMode);
                        for (String col : new String[]{"ts", "ts_nd"}) {
                            // Touching interval under negative duration preserves all 4 rows.
                            assertQuery("SELECT count() FROM cal_neg WHERE " + col + " IN '" + negExpr + "'")
                                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n4\n");
                            bindVariableService.clear();
                            bindVariableService.setStr(0, negExpr);
                            assertQuery("SELECT count() FROM cal_neg WHERE " + col + " IN $1")
                                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n4\n");

                            // Over-cap non-early ';1M' fails consistently for literal and bind $1.
                            for (String expr : new String[]{capBracketFwd, capDynamicFwd}) {
                                final String litSql = "SELECT count() FROM cal_cap WHERE " + col + " IN '" + expr + "'";
                                assertExceptionNoLeakCheck(litSql, litSql.indexOf('\''), "Bracket expansion produces too many intervals (max 1024)");
                                bindVariableService.clear();
                                bindVariableService.setStr(0, expr);
                                final String bindSql = "SELECT count() FROM cal_cap WHERE " + col + " IN $1";
                                assertExceptionNoLeakCheck(bindSql, bindSql.indexOf("$1"), "Bracket expansion produces too many intervals (max 1024)");
                            }
                            for (String expr : new String[]{capBracketRev, capDynamicRev}) {
                                final String litSql = "SELECT count() FROM cal_cap WHERE " + col + " IN '" + expr + "'";
                                assertExceptionNoLeakCheck(litSql, litSql.indexOf('\''), "Date range expansion produces too many intervals (max 1024)");
                                bindVariableService.clear();
                                bindVariableService.setStr(0, expr);
                                final String bindSql = "SELECT count() FROM cal_cap WHERE " + col + " IN $1";
                                assertExceptionNoLeakCheck(bindSql, bindSql.indexOf("$1"), "Date range expansion produces too many intervals (max 1024)");
                            }

                            // Non-regression: early-eligible ';30d' and whole-day ';1M' keep succeeding.
                            assertQuery("SELECT count() FROM cal_cap WHERE " + col + " IN '" + earlyOkFwd + "'")
                                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");
                            bindVariableService.clear();
                            bindVariableService.setStr(0, earlyOkFwd);
                            assertQuery("SELECT count() FROM cal_cap WHERE " + col + " IN $1")
                                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");
                            assertQuery("SELECT count() FROM cal_cap WHERE " + col + " IN '" + wholeDayOk + "'")
                                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
                            bindVariableService.clear();
                            bindVariableService.setStr(0, wholeDayOk);
                            assertQuery("SELECT count() FROM cal_cap WHERE " + col + " IN $1")
                                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
                        }
                    }
                } finally {
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                    bindVariableService.clear();
                    setCurrentMicros(-1);
                }
            }
        });
    }

    @Test
    public void testDateVariableRangeWithTrailingNonRangeBindParity() throws Exception {
        // Multi-element date-variable range lists followed by non-range elements must produce the
        // same results (or exact same cap error) for bind variables ($1) and literals across
        // designated and non-designated columns, JIT on/off, and TIMESTAMP / TIMESTAMP_NS.
        useTickCalendar();
        assertMemoryLeak(() -> {
            for (String tsType : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                execute("DROP TABLE IF EXISTS range_tail");
                execute("CREATE TABLE range_tail (ts " + tsType + ", ts_nd " + tsType + ") TIMESTAMP(ts) PARTITION BY YEAR");
                execute("""
                        INSERT INTO range_tail VALUES
                        ('2025-01-24T09:00:00.000000Z', '2025-01-24T09:00:00.000000Z'),
                        ('2025-01-24T14:30:00.000000Z', '2025-01-24T14:30:00.000000Z'),
                        ('2025-01-24T17:00:00.000000Z', '2025-01-24T17:00:00.000000Z'),
                        ('2025-06-16T14:30:00.000000Z', '2025-06-16T14:30:00.000000Z'),
                        ('2025-06-16T17:00:00.000000Z', '2025-06-16T17:00:00.000000Z'),
                        ('2025-12-31T14:30:00.000000Z', '2025-12-31T14:30:00.000000Z'),
                        ('2027-10-20T14:30:00.000000Z', '2027-10-20T14:30:00.000000Z')
                        """);
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-24T12:00:00.000000Z"));
                try {
                    final String xnysDynamic = "[$today..$today + 340d, $today + 1000d]T[09:00,14:30,17:00]#XNYS";
                    final String xnysStatic = "[$today..$today + 340d, 2025-12-31]T[09:00,14:30,17:00]#XNYS";
                    final String coverDynamic = "[$today..$today + 340d, $today + 1000d, $now - 30000h..$now + 30000h]T[09:00,14:30,17:00];1h";
                    final String coverStatic = "[$today..$today + 340d, 2027-01-01, $now - 30000h..$now + 30000h]T[09:00,14:30,17:00];1h";
                    final String overCapTrailingRange = "[$today - 273d..$today + 205d, $today - 359d, $today - 1054d..$today - 1036d]T[09:00,14:30,01:30]#workday;30m";
                    final String expected4 = "count\n4\n";
                    final String expected5 = "count\n5\n";
                    final String expected7 = "count\n7\n";

                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(jitMode);
                        for (String col : new String[]{"ts", "ts_nd"}) {
                            for (String[] pair : new String[][]{
                                    {xnysDynamic, expected4},
                                    {xnysStatic, expected5},
                                    {coverDynamic, expected7},
                                    {coverStatic, expected7}
                            }) {
                                assertQuery("SELECT count() FROM range_tail WHERE " + col + " IN '" + pair[0] + "'")
                                        .noLeakCheck().noRandomAccess().expectSize().returns(pair[1]);
                                bindVariableService.clear();
                                bindVariableService.setStr(0, pair[0]);
                                assertQuery("SELECT count() FROM range_tail WHERE " + col + " IN $1")
                                        .noLeakCheck().noRandomAccess().expectSize().returns(pair[1]);
                            }
                            final String litOverCap = "SELECT count() FROM range_tail WHERE " + col + " IN '" + overCapTrailingRange + "'";
                            assertExceptionNoLeakCheck(litOverCap, litOverCap.indexOf('\''), "Date range expansion produces too many intervals (max 1024)");
                            bindVariableService.clear();
                            bindVariableService.setStr(0, overCapTrailingRange);
                            final String bindOverCap = "SELECT count() FROM range_tail WHERE " + col + " IN $1";
                            assertExceptionNoLeakCheck(bindOverCap, bindOverCap.indexOf("$1"), "Date range expansion produces too many intervals (max 1024)");
                        }
                    }
                } finally {
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                    bindVariableService.clear();
                    setCurrentMicros(-1);
                }
            }
        });
    }

    @Test
    public void testDateVariableRangeWithTimeListInDstGap() throws Exception {
        // On 2024-03-31 London clocks skip from 01:00 to 02:00 local time, and $now - 2h = 01:40
        // local falls in that hour. The range compares the slots with it in local time: today's
        // 01:30 is before it, 02:30 BST (01:30Z) after it. The literal compiles to a
        // CompiledTickExpression, while the parser evaluates the bind variable, and both must
        // select the same rows.
        assertMemoryLeak(() -> {
            // rows every 30 minutes from 2024-03-30T00:00 to 2024-04-01T23:30
            execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2024-03-30T00:00:00.000000Z', 1_800_000_000L) ts
                        FROM long_sequence(144)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-03-31T03:40:00.000000Z"));
            try {
                // today's 02:30 BST, and tomorrow's 00:30, 01:30 and 02:30 BST
                final String expectedRow = "4\t2024-03-31T01:30:00.000000Z\t2024-04-01T01:30:00.000000Z";
                final String tickExpr = "[$now - 2h..$tomorrow]T[00:30,01:30,02:30]@Europe/London";
                assertTickExprMatches(tickExpr, expectedRow);
                assertTickExprBindVariableMatches(tickExpr, expectedRow);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDenseTickExprBindVariable() throws Exception {
        // A bind variable goes through the parse path, which merges the expanded intervals
        // once they reach the incremental merge threshold (256 intervals). The merge must not
        // move the intervals that the clip to $now, or the timezone of an element, has yet
        // to process.
        assertMemoryLeak(() -> {
            createHourlyTable();
            // only an interval made of stale values would match this row
            execute("INSERT INTO t VALUES ('1970-01-01T00:40:00.000000Z')");
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:30:00.000000Z"));

            final ObjList<BindVarTuple> cases = new ObjList<>();
            addTickExprBindCase(cases, "[$now..$tomorrow]T[00..23]:[00..59]", "37\t2024-01-02T11:00:00.000000Z\t2024-01-03T23:00:00.000000Z");
            addTickExprBindCase(cases, "[$yesterday..$now]T[00..23]:[00..59]", "35\t2024-01-01T00:00:00.000000Z\t2024-01-02T10:00:00.000000Z");
            // the first second of every minute from 09:00 to 12:59, which matches the rows at 09:00 to 12:00
            addTickExprBindCase(cases, "[$tomorrow, $yesterday..$now]T[09..12]:[00..59]:00", "10\t2024-01-01T09:00:00.000000Z\t2024-01-03T12:00:00.000000Z");
            // 2024-01-01 at +02:00 runs from 2023-12-31T22:00Z to 2024-01-01T21:59:59.999999Z
            addTickExprBindCase(cases, "[2024-01-03, 2024-01-01@+02:00]T[00..23]:[00..59]", "46\t2024-01-01T00:00:00.000000Z\t2024-01-03T23:00:00.000000Z");
            // the five minutes are 06:00Z to 10:00Z
            addTickExprBindCase(cases, "2024-01-02T[10:00,09:00,08:00,11:00,12:00]:[00..59]@+02:00", "5\t2024-01-02T06:00:00.000000Z\t2024-01-02T10:00:00.000000Z");

            // the IN on the designated timestamp becomes an interval scan
            assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE ts IN $1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .assertBinds(cases);
            // the OR keeps the IN in the row filter
            assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE ts IN $1 OR ts = 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .assertBinds(cases);
        });
    }

    @Test
    public void testDstGapIntervalBindVariable() throws Exception {
        // London springs forward from 01:00 GMT to 02:00 BST on 2024-03-31, so local times from
        // 01:00 to 01:59 do not exist: the interval starts at the transition, 01:00 UTC, and keeps
        // the five minutes from 02:00 BST that exist
        final ObjList<BindVarTuple> cases = new ObjList<>();
        cases.add(BindVarTuple.ok(
                "starts in the gap",
                "count\tmin\tmax\n5\t2024-03-31T01:00:00.000000Z\t2024-03-31T01:04:00.000000Z\n",
                bindVariableService -> bindVariableService.setStr(0, "2024-03-31T01:10@Europe/London;55m")
        ));
        assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE ts IN $1")
                .noRandomAccess()
                .expectSize()
                .ddl("""
                        CREATE TABLE t AS (
                            SELECT timestamp_sequence('2024-03-31T00:00:00.000000Z', 60_000_000L) ts
                            FROM long_sequence(180)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """)
                .assertBinds(cases);
    }

    @Test
    public void testDstOverlapTickExpr() throws Exception {
        // On 2024-10-27 Berlin clocks fall back from 03:00 CEST to 02:00 CET at 01:00Z, so local
        // times from 02:00 to 02:59 happen twice; on 2024-11-03 New York clocks fall back from
        // 02:00 EDT to 01:00 EST at 06:00Z. A literal, which compiles, and a bind variable, which
        // the parser evaluates, must both select the rows of both occurrences, including a range
        // end or point in time at the start of the repeated hour.
        assertMemoryLeak(() -> {
            // a row every ten minutes from 2024-10-26T20:00Z to 2024-10-28T01:50Z, and on 2024-11-03
            execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2024-10-26T20:00:00.000000Z', 600_000_000L) ts
                        FROM long_sequence(180)
                        UNION ALL
                        SELECT timestamp_sequence('2024-11-03T00:00:00.000000Z', 600_000_000L) ts
                        FROM long_sequence(72)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-10-27T12:00:00.000000Z"));
            try {
                // 02:30 local time is 00:30Z in CEST and 01:30Z in CET
                final String minute = "2\t2024-10-27T00:30:00.000000Z\t2024-10-27T01:30:00.000000Z";
                assertTickExprMatches("[$today]T02:30@Europe/Berlin", minute);
                assertTickExprBindVariableMatches("[$today]T02:30@Europe/Berlin", minute);
                assertTickExprMatches("2024-10-27T02:30@Europe/Berlin", minute);
                // 02:00 local time occurs at 00:00Z in CEST and again right at 01:00Z in CET
                final String berlinRange = "14\t2024-10-26T22:00:00.000000Z\t2024-10-27T01:00:00.000000Z";
                assertTickExprMatches("[$today..$today + 2h]@Europe/Berlin", berlinRange);
                assertTickExprBindVariableMatches("[$today..$today + 2h]@Europe/Berlin", berlinRange);
                final String berlinPoint = "2\t2024-10-27T00:00:00.000000Z\t2024-10-27T01:00:00.000000Z";
                assertTickExprMatches("$today + 2h@Europe/Berlin", berlinPoint);
                assertTickExprBindVariableMatches("$today + 2h@Europe/Berlin", berlinPoint);
                // every minute of the day covers its 25 hours, the same as the day itself
                final String day = "150\t2024-10-26T22:00:00.000000Z\t2024-10-27T22:50:00.000000Z";
                assertTickExprMatches("[$today]T[00..23]:[00..59]@Europe/Berlin", day);
                assertTickExprBindVariableMatches("[$today]T[00..23]:[00..59]@Europe/Berlin", day);
                assertTickExprMatches("$today@Europe/Berlin", day);

                // 01:00 New York time occurs at 05:00Z in EDT and again right at 06:00Z in EST
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-11-03T12:00:00.000000Z"));
                final String nyRange = "8\t2024-11-03T04:00:00.000000Z\t2024-11-03T06:00:00.000000Z";
                assertTickExprMatches("[$today..$today + 1h]@America/New_York", nyRange);
                assertTickExprBindVariableMatches("[$today..$today + 1h]@America/New_York", nyRange);
                final String nyPoint = "2\t2024-11-03T05:00:00.000000Z\t2024-11-03T06:00:00.000000Z";
                assertTickExprMatches("$today + 1h@America/New_York", nyPoint);
                assertTickExprBindVariableMatches("$today + 1h@America/New_York", nyPoint);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testInStrColumnParsesEachRow() throws Exception {
        // The tick string of each row gives the intervals that t must fall in. 2024-01-15 is a
        // Monday, so the day filter of row 5 drops the only day. A NULL string (row 7) and a NULL
        // timestamp (row 8) match nothing, so NOT IN holds for them. A malformed string (row 6)
        // fails the query at the column, as a malformed literal fails it, and the table keeps
        // answering.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (k INT, t TIMESTAMP, s STRING, v VARCHAR)");
            execute("""
                    INSERT INTO x VALUES
                        (1, '2024-01-15T10:00:00.000000Z', '2024-01-15', '2024-01-15'),
                        (2, '2024-01-15T10:00:00.000000Z', '2024-01-16', '2024-01-16'),
                        (3, '2024-01-15T10:00:59.999999Z', '2024-01-[14,15]T10:00', '2024-01-[14,15]T10:00'),
                        (4, '2024-01-15T10:01:00.000000Z', '2024-01-[14,15]T10:00', '2024-01-[14,15]T10:00'),
                        (5, '2024-01-15T10:00:00.000000Z', '2024-01-15#tue', '2024-01-15#tue'),
                        (7, '2024-01-15T10:00:00.000000Z', NULL, NULL),
                        (8, NULL, '2024-01-15', '2024-01-15')
                    """);
            final String sql = "SELECT k, t IN s AS in_s, t NOT IN s AS not_in_s, t IN v AS in_v, t NOT IN v AS not_in_v FROM x";
            final String expected = """
                    k\tin_s\tnot_in_s\tin_v\tnot_in_v
                    1\ttrue\tfalse\ttrue\tfalse
                    2\tfalse\ttrue\tfalse\ttrue
                    3\ttrue\tfalse\ttrue\tfalse
                    4\tfalse\ttrue\tfalse\ttrue
                    5\tfalse\ttrue\tfalse\ttrue
                    7\tfalse\ttrue\tfalse\ttrue
                    8\tfalse\ttrue\tfalse\ttrue
                    """;
            assertQuery(sql).noLeakCheck().expectSize().returns(expected);
            execute("INSERT INTO x VALUES (6, '2024-01-15T10:00:00.000000Z', '2024-01-[15', '2024-01-[15')");
            for (String column : new String[]{"s", "v"}) {
                for (String in : new String[]{" IN ", " NOT IN "}) {
                    final String filter = "SELECT k FROM x WHERE t" + in + column;
                    assertExceptionNoLeakCheck(filter, filter.length() - 1, "Unclosed '[' in interval");
                }
            }
            // a NULL string in row 6, inserted last, matches nothing
            execute("UPDATE x SET s = NULL, v = NULL WHERE k = 6");
            assertQuery(sql).noLeakCheck().expectSize().returns(expected + "6\tfalse\ttrue\tfalse\ttrue\n");
        });
    }

    @Test
    public void testIntervalBindVariable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test as (select rnd_int() a, timestamp_sequence(0, 1000) ts from long_sequence(10000))");

            // baseline
            assertQuery("select timestamp_floor('1s', ts), count() from test where ts in '1970-01-01T00:00:02'")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            timestamp_floor\tcount
                            1970-01-01T00:00:02.000000Z\t1000
                            """);

            final ObjList<BindVarTuple> cases = new ObjList<>();
            cases.add(BindVarTuple.ok(
                    "2s",
                    """
                            timestamp_floor\tcount
                            1970-01-01T00:00:02.000000Z\t1000
                            """,
                    bindVariableService -> bindVariableService.setStr(0, "1970-01-01T00:00:02")
            ));

            cases.add(BindVarTuple.fails(
                    "int interval",
                    64,
                    "unsupported bind variable type [INT] expected one of [STRING or VARCHAR]",
                    bindVariableService -> bindVariableService.setInt(0, 10)
            ));

            cases.add(BindVarTuple.ok(
                    "2s",
                    """
                            timestamp_floor\tcount
                            1970-01-01T00:00:03.000000Z\t1000
                            """,
                    bindVariableService -> bindVariableService.setStr(0, "1970-01-01T00:00:03")
            ));

            assertQuery("select timestamp_floor('1s', ts), count() from test where ts in $1")
                    .noLeakCheck()
                    .expectSize()
                    .assertBinds(cases);
        });
    }

    @Test
    public void testIntervalLimitAtStaleNowCompilesAndFailsWhenQueryRuns() throws Exception {
        // From "now" to 1024 days after today, 09:00 comes 1025 times at 03:00, one more than the
        // limit, and 1024 times at 12:00, after today's 09:00. SQL checks the limit as the query
        // compiles, against the clock, and again every time the query runs. A statement that
        // compiles at a stale "now", as a PostgreSQL Parse does, opens the interval scan of its
        // filter at that "now" for the JIT, and the limit does not fail it there.
        final int jitMode = sqlExecutionContext.getJitMode();
        assertMemoryLeak(() -> {
            createContextTables();
            final String sql = "SELECT count() FROM t WHERE ts IN '[$now..$today + 1024d]T09:00' AND s = 'a'";
            try {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                // the context keeps 03:00, and the clock says 12:00
                setCurrentMicros(NOW_0300);
                currentMicros = NOW_1200;
                try (RecordCursorFactory factory = select(sql)) {
                    sqlExecutionContext.initNow();
                    assertPlanContains(factory, JitUtil.isJitSupported() ? "Async JIT Filter" : "Async Filter");
                    // 09:00 on 2024-01-03 and on 2024-01-04
                    assertFactory(factory)
                            .withContext(sqlExecutionContext)
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n2\n");
                    setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-03T03:00:00.000000Z"));
                    assertRunFails(factory, sql, sql.indexOf('\''), "Date range expansion produces too many intervals (max 1024)");
                }
                // compiled with the clock at 03:00
                setCurrentMicros(NOW_0300);
                try (RecordCursorFactory ignore = select(sql)) {
                    Assert.fail("compiled: " + sql);
                } catch (SqlException e) {
                    TestUtils.assertEquals("Date range expansion produces too many intervals (max 1024)", e.getFlyweightMessage());
                    Assert.assertEquals(sql.indexOf('\''), e.getPosition());
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testIntervalLiteralCompilesToOver255Elements() throws Exception {
        // The literal compiles to 481 elements: $today and 480 half-hourly intervals that do not
        // merge, more than the compiled expression could once count
        setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-03-01T12:00:00.000000Z"));
        assertQuery("SELECT count() FROM t WHERE ts IN '[$today,2024-01-[01..10]T[00..23]:[00,30]]'")
                .noRandomAccess()
                .expectSize()
                // rows every 30 minutes from 2024-01-01T00:00 to 2024-01-10T23:30
                .ddl("""
                        CREATE TABLE t AS (
                            SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_800_000_000L) ts
                            FROM long_sequence(480)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """)
                .returns("""
                        count
                        480
                        """);
    }

    @Test
    public void testInvalidDurationUnitFailsAsLiteralAndAsBindVariable() throws Exception {
        // the literal selected every row before $today
        assertMalformedTickExprFails("$today;1x", "Invalid duration unit: x");
    }

    @Test
    public void testInvertedRangeLiteralCompilesAndFailsWhenQueryRuns() throws Exception {
        // Whether a range starts after it ends depends on the time the query runs, so it fails then,
        // and not when the query compiles: a statement prepared at 03:00, when the range runs from
        // 09:30 to 03:00, runs at 12:00. With the JIT on, compiling a filter opens its interval scan
        // to read the symbol tables, which evaluates the range at 03:00: the filter keeps the JIT. A
        // dateadd() of the designated timestamp by a fixed unit leaves no filter of its own, as the
        // interval scan selects its rows exactly, so the rest of the filter keeps the JIT too. The
        // serial filter opens nothing as it compiles. The interval scan evaluates the range at every
        // open, also on a table without rows.
        final int jitMode = sqlExecutionContext.getJitMode();
        final boolean isParallelFilterEnabled = sqlExecutionContext.isParallelFilterEnabled();
        assertMemoryLeak(() -> {
            createContextTables();
            execute("CREATE TABLE e (ts TIMESTAMP, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            try {
                for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(mode);
                    for (boolean isParallel : new boolean[]{true, false}) {
                        sqlExecutionContext.setParallelFilterEnabled(isParallel);
                        final String javaFilter = isParallel ? "Async Group By" : "Filter filter: ";
                        final String jitFilter = isParallel && mode == SqlJitMode.JIT_MODE_ENABLED && JitUtil.isJitSupported()
                                ? "Async JIT Group By"
                                : javaFilter;
                        // the condition, its rows at 12:00, and the plan of the query
                        for (String[] condition : new String[][]{
                                {"ts IN '$today + 570m..$now'", "3\t2024-01-02T10:00:00.000000Z\t2024-01-02T12:00:00.000000Z", "Interval forward scan"},
                                {"ts IN '$today + 570m..$now' OR ts = 0", "3\t2024-01-02T10:00:00.000000Z\t2024-01-02T12:00:00.000000Z", "Interval forward scan"},
                                // 08:30 to 11:00, an hour earlier
                                {"dateadd('h', 1, ts) IN '$today + 570m..$now'", "3\t2024-01-02T09:00:00.000000Z\t2024-01-02T11:00:00.000000Z", "Interval forward scan"},
                                // s is 'a' on odd hours
                                {"ts IN '$today + 570m..$now' AND s = 'a'", "1\t2024-01-02T11:00:00.000000Z\t2024-01-02T11:00:00.000000Z", jitFilter},
                                {"dateadd('h', 1, ts) IN '$today + 570m..$now' AND s = 'a'", "2\t2024-01-02T09:00:00.000000Z\t2024-01-02T11:00:00.000000Z", jitFilter}
                        }) {
                            final String sql = "SELECT count(), min(ts), max(ts) FROM t WHERE " + condition[0];
                            setCurrentMicros(NOW_0300);
                            try (RecordCursorFactory factory = select(sql)) {
                                assertRunFails(factory, sql, sql.indexOf("'$today"), RANGE_ORDER_ERROR);
                                setCurrentMicros(NOW_1200);
                                assertPlanContains(factory, condition[2]);
                                assertFactory(factory)
                                        .withContext(sqlExecutionContext)
                                        .noRandomAccess()
                                        .expectSize()
                                        .returns("count\tmin\tmax\n" + condition[1] + "\n");
                            }
                        }
                        final String emptyTableSql = "SELECT count() FROM e WHERE ts IN '$today + 570m..$now' AND s = 'a'";
                        setCurrentMicros(NOW_0300);
                        try (RecordCursorFactory factory = select(emptyTableSql)) {
                            assertRunFails(factory, emptyTableSql, emptyTableSql.indexOf('\''), RANGE_ORDER_ERROR);
                            setCurrentMicros(NOW_1200);
                            assertFactory(factory)
                                    .withContext(sqlExecutionContext)
                                    .noRandomAccess()
                                    .expectSize()
                                    .returns("count\n0\n");
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
                sqlExecutionContext.setParallelFilterEnabled(isParallelFilterEnabled);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testIsoWeekElementWithBracketedTimeLiteralMatchesBindVariable() throws Exception {
        // The parser takes an ISO week with a time part of its own that starts with a bracket, under
        // a time of the list. A literal returns the rows of a bind variable with the expression, in
        // the interval scan and in the row filter.
        assertMemoryLeak(() -> {
            createHourlyTable();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            try {
                final String tickExpr = "[2024-W01T[09:00], $today]T10:00";
                bindVariableService.clear();
                bindVariableService.setStr(0, tickExpr);
                assertSqlCursors("SELECT * FROM t WHERE ts IN $1", "SELECT * FROM t WHERE ts IN '" + tickExpr + "'");
                assertSqlCursors(
                        "SELECT * FROM t WHERE ts IN $1 OR ts > '2030-01-01'",
                        "SELECT * FROM t WHERE ts IN '" + tickExpr + "' OR ts > '2030-01-01'"
                );
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testListOfTimestamps() throws Exception {
        assertQuery("test where ts in ('1970-01-01T00:00:00.070000Z', 77000, '1970-01-01'::date)")
                .ddl("create table test as (select rnd_int() a, timestamp_sequence(0, 1000) ts from long_sequence(100))")
                .returns("""
                        a\tts
                        -1148479920\t1970-01-01T00:00:00.000000Z
                        -2144581835\t1970-01-01T00:00:00.070000Z
                        -296610933\t1970-01-01T00:00:00.077000Z
                        """);
    }

    @Test
    public void testListOfTimestampsInvalidInput() throws Exception {
        execute("create table test as (select rnd_int() a, timestamp_sequence(0, 1000) ts from long_sequence(100))");

        assertQuery("test where ts in ('1970-01-01T00:00:0.070000Z', 'abc')")
                .fails(18, "Invalid date [str=1970-01-01T00:00:0.070000Z]");
    }

    @Test
    public void testListOfTimestampsUnsupportedType() throws Exception {
        execute("create table test as (select rnd_int() a, timestamp_sequence(0, 1000) ts from long_sequence(100))");

        assertQuery("test where ts in ('1970-01-01T00:00:00.070000Z', true)")
                .fails(49, "cannot compare TIMESTAMP with type BOOLEAN");
    }

    @Test
    public void testLongTickDateRangeInEveryFilterPath() throws Exception {
        // Date ranges of 1,001 days, whose days merge into the intervals so far once there are 256 of
        // them: in order, and as 500 later days first, then the 501 days before them. The table has a
        // row at 09:30 and one at 10:30 of each day from 2022-04-01 to 2026-07-01, and "now" is
        // 2025-01-24T12:00Z: the ranges select 2022-04-30 to 2025-01-24, and 2023-09-12 to 2026-06-08.
        assertMemoryLeak(() -> {
            for (String timestampType : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                execute("DROP TABLE IF EXISTS t");
                createLongRangeTable(timestampType);
                final String fraction = "TIMESTAMP_NS".equals(timestampType) ? "000000000" : "000000";
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-24T12:00:00.000000Z"));
                try {
                    assertLongTickDateRangeRows("[$today-1000d..$today]T09:00;1h", "2022-04-30", "2025-01-24", fraction);
                    assertLongTickDateRangeRows("[$today+1d..$today+500d, $today-500d..$today]T09:00;1h", "2023-09-12", "2026-06-08", fraction);
                } finally {
                    setCurrentMicros(-1);
                }
            }
        });
    }

    @Test
    public void testLongTickDateRangeInParallelFilter() throws Exception {
        // The row filter of each worker evaluates a copy of the expression of its own, whose date
        // ranges merge their days into the intervals so far. Every worker must select the rows that
        // the filter of the query thread selects. The query assertions share the leak check of the
        // wrapper, which spans the engine and the worker pool.
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            TestUtils.execute(
                    pool,
                    (engine, compiler, context) -> {
                        engine.execute(longRangeTableDdl("TIMESTAMP"), context);
                        setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-24T12:00:00.000000Z"));
                        final boolean isParallelFilterEnabled = context.isParallelFilterEnabled();
                        try {
                            context.initNow();
                            for (String[] range : new String[][]{
                                    {"[$today-1000d..$today]T09:00;1h", "2022-04-30", "2025-01-24"},
                                    {"[$today+1d..$today+500d, $today-500d..$today]T09:00;1h", "2023-09-12", "2026-06-08"}
                            }) {
                                final String expected = "count\tmin\tmax\n1001\t" + range[1] + "T09:30:00.000000Z\t" + range[2] + "T09:30:00.000000Z\n";
                                for (boolean isParallel : new boolean[]{true, false}) {
                                    context.setParallelFilterEnabled(isParallel);
                                    assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE ts IN '" + range[0] + "' OR v = -1")
                                            .withEngine(engine)
                                            .withContext(context)
                                            .noLeakCheck()
                                            .noRandomAccess()
                                            .expectSize()
                                            .withPlanContaining(isParallel ? "workers: 4" : "Filter filter: (ts in [")
                                            .returns(expected);
                                }
                            }
                        } finally {
                            context.setParallelFilterEnabled(isParallelFilterEnabled);
                            setCurrentMicros(-1);
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testLongTickDateRangeAtMinimumMergeThresholdWithDroppedFirstDays() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_INTERVAL_INCREMENTAL_MERGE_THRESHOLD, 1);
        setProperty(PropertyKey.CAIRO_SQL_INTERVAL_MAX_INTERVALS_AFTER_MERGE, 16);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('1970-01-01T00:00:00.000000Z', '1970-01-01T00:00:00.000000Z', 0),
                    ('2025-01-14T09:00:00.000000Z', '2025-01-14T09:00:00.000000Z', 1),
                    ('2025-01-21T09:00:00.000000Z', '2025-01-21T09:00:00.000000Z', 2),
                    ('2025-01-22T09:00:00.000000Z', '2025-01-22T09:00:00.000000Z', 3),
                    ('2025-01-24T09:00:00.000000Z', '2025-01-24T09:00:00.000000Z', 4),
                    ('2025-01-25T09:00:00.000000Z', '2025-01-25T09:00:00.000000Z', 5),
                    ('2025-01-27T09:00:00.000000Z', '2025-01-27T09:00:00.000000Z', 6)
                    """);
            final long saturdayNoon = MicrosFormatUtils.parseTimestamp("2025-01-25T12:00:00.000000Z");
            setCurrentMicros(FRIDAY_NOON);
            try {
                assertQuery("SELECT ts, v FROM t WHERE ts IN '[$today-3d..$today]#Sat'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("ts\tv\n");

                assertQuery("SELECT count() FROM t WHERE ts NOT IN '[$today-3d..$today]#Sat'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n7\n");

                // Compile on Friday (day 1 kept), then re-run the same factory on Saturday (day 1 dropped)
                try (RecordCursorFactory factory = select("SELECT ts, v FROM t WHERE ts IN '[$today..$today + 5d]#workday;12h'")) {
                    assertFactory(factory)
                            .withContext(sqlExecutionContext)
                            .timestamp("ts")
                            .returns("""
                                    ts\tv
                                    2025-01-24T09:00:00.000000Z\t4
                                    2025-01-27T09:00:00.000000Z\t6
                                    """);
                    setCurrentMicros(saturdayNoon);
                    assertFactory(factory)
                            .withContext(sqlExecutionContext)
                            .timestamp("ts")
                            .returns("""
                                    ts\tv
                                    2025-01-27T09:00:00.000000Z\t6
                                    """);
                }

                // OR with preceding interval (outStart > 0) re-run across Friday -> Saturday
                setCurrentMicros(FRIDAY_NOON);
                try (RecordCursorFactory factory = select("SELECT ts, v FROM t WHERE ts IN '2025-01-14' OR ts IN '[$today..$today + 5d]#workday;12h'")) {
                    assertFactory(factory)
                            .withContext(sqlExecutionContext)
                            .timestamp("ts")
                            .returns("""
                                    ts\tv
                                    2025-01-14T09:00:00.000000Z\t1
                                    2025-01-24T09:00:00.000000Z\t4
                                    2025-01-27T09:00:00.000000Z\t6
                                    """);
                    setCurrentMicros(saturdayNoon);
                    assertFactory(factory)
                            .withContext(sqlExecutionContext)
                            .timestamp("ts")
                            .returns("""
                                    ts\tv
                                    2025-01-14T09:00:00.000000Z\t1
                                    2025-01-27T09:00:00.000000Z\t6
                                    """);
                }

                // Row-filter literal on non-designated column (JIT off and on) re-run across Friday -> Saturday
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jitMode);
                    setCurrentMicros(FRIDAY_NOON);
                    try (RecordCursorFactory factory = select("SELECT ts, v FROM t WHERE ts2 IN '[$today..$today + 5d]#workday;12h'")) {
                        assertFactory(factory)
                                .withContext(sqlExecutionContext)
                                .timestamp("ts")
                                .returns("""
                                        ts\tv
                                        2025-01-24T09:00:00.000000Z\t4
                                        2025-01-27T09:00:00.000000Z\t6
                                        """);
                        setCurrentMicros(saturdayNoon);
                        assertFactory(factory)
                                .withContext(sqlExecutionContext)
                                .timestamp("ts")
                                .returns("""
                                        ts\tv
                                        2025-01-27T09:00:00.000000Z\t6
                                        """);
                    }
                }

                // Bind variable re-run twice on the same factory (reused interval list)
                setCurrentMicros(FRIDAY_NOON);
                bindVariableService.clear();
                bindVariableService.setStr(0, "[$today-3d..$today]#Sat");
                try (RecordCursorFactory factory = select("SELECT ts, v FROM t WHERE ts IN $1")) {
                    assertFactory(factory).withContext(sqlExecutionContext).timestamp("ts").returns("ts\tv\n");
                    assertFactory(factory).withContext(sqlExecutionContext).timestamp("ts").returns("ts\tv\n");
                }
                setCurrentMicros(saturdayNoon);
                bindVariableService.setStr(0, "[$today..$today + 5d]#workday;12h");
                try (RecordCursorFactory factory = select("SELECT ts, v FROM t WHERE ts IN $1")) {
                    assertFactory(factory)
                            .withContext(sqlExecutionContext)
                            .timestamp("ts")
                            .returns("""
                                    ts\tv
                                    2025-01-27T09:00:00.000000Z\t6
                                    """);
                    assertFactory(factory)
                            .withContext(sqlExecutionContext)
                            .timestamp("ts")
                            .returns("""
                                    ts\tv
                                    2025-01-27T09:00:00.000000Z\t6
                                    """);
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            }
        });
    }

    @Test
    public void testLongTickDateRangeMergingEveryTwoIntervals() throws Exception {
        // With a merge after every 2 intervals, the days of 3 later days, then of the 4 days before
        // them, merge into the intervals so far. EXPLAIN shows the 7 intervals, a factory that the
        // query holds follows the day it runs on, and a bind variable selects the same rows.
        setProperty(PropertyKey.CAIRO_SQL_INTERVAL_INCREMENTAL_MERGE_THRESHOLD, 2);
        setProperty(PropertyKey.CAIRO_SQL_INTERVAL_MAX_INTERVALS_AFTER_MERGE, 16);
        final String tickExpr = "[$today+1d..$today+3d, $today-3d..$today]T09:00;1h";
        final String query = "SELECT count(), min(ts), max(ts) FROM t WHERE ts IN '" + tickExpr + "'";
        assertMemoryLeak(() -> {
            createLongRangeTable("TIMESTAMP");
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-24T12:00:00.000000Z"));
            try {
                final StringBuilder intervals = new StringBuilder("intervals: [");
                for (int day = 21; day <= 27; day++) {
                    intervals.append(day > 21 ? "," : "")
                            .append("(\"2025-01-").append(day).append("T09:00:00.000000Z\",\"2025-01-").append(day).append("T09:59:59.999999Z\")");
                }
                assertQuery(query).noLeakCheck().assertsPlanContaining(intervals.append(']'));

                // the same factory runs a day later, after a row outside the ranges arrives each time
                final ObjList<MutationStep> steps = new ObjList<>();
                steps.add(MutationStep.of(
                        "INSERT INTO t VALUES ('2026-12-01T09:30:00.000000Z', -2)",
                        "count\tmin\tmax\n7\t2025-01-21T09:30:00.000000Z\t2025-01-27T09:30:00.000000Z\n"
                ));
                steps.add(MutationStep.of(
                        () -> setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-25T12:00:00.000000Z")),
                        "INSERT INTO t VALUES ('2026-12-02T09:30:00.000000Z', -3)",
                        "count\tmin\tmax\n7\t2025-01-22T09:30:00.000000Z\t2025-01-28T09:30:00.000000Z\n"
                ));
                assertQuery(query)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .mutateStepwise(steps);

                bindVariableService.clear();
                bindVariableService.setStr(0, tickExpr);
                assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE ts IN $1")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\tmin\tmax\n7\t2025-01-22T09:30:00.000000Z\t2025-01-28T09:30:00.000000Z\n");
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testTickDateListAndNestedTimeListIncrementalFinalMerge() throws Exception {
        // Descending bracketed date lists and shuffled nested time lists reuse the incremental
        // merge watermark for the final union and amortize bracket-element merges with mergeWorkDebt
        // across SQL literals, bind variables (re-executed twice), NOT IN, and string columns.
        setProperty(PropertyKey.CAIRO_SQL_INTERVAL_INCREMENTAL_MERGE_THRESHOLD, 16);
        setProperty(PropertyKey.CAIRO_SQL_INTERVAL_MAX_INTERVALS_AFTER_MERGE, 1_024);

        final StringSink descDatesBrk = new StringSink();
        descDatesBrk.put('[');
        final LocalDate baseDay = LocalDate.of(2025, 1, 1);
        final int dateCount = 120;
        for (int i = dateCount - 1; i >= 0; i--) {
            if (i < dateCount - 1) {
                descDatesBrk.put(',');
            }
            descDatesBrk.put(baseDay.plusDays(i * 2L).toString());
        }
        descDatesBrk.put("]T[09,11]:00");
        final String dateListExpr = descDatesBrk.toString();

        // 24 shuffled hours x 6 non-adjacent minutes = 144 intervals (merges every 16 -> small tail)
        final String nestedTimeListExpr = "2025-01-01T[23:,02:,18:,05:,14:,00:,11:,20:,07:,16:,03:,09:,22:,01:,13:,06:,19:,04:,15:,08:,21:,10:,17:,12:][50:00,10:00,30:00,00:00,40:00,20:00]";

        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (ts TIMESTAMP, expr STRING) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO t VALUES
                    ('2025-01-01T09:00:00.500000Z', 'match'),
                    ('2025-01-01T10:15:00.000000Z', 'miss'),
                    ('2025-01-01T11:00:00.500000Z', 'match'),
                    ('2025-01-02T09:00:00.500000Z', 'miss'),
                    ('2025-01-03T09:00:00.500000Z', 'match')
                    """);
            execute("CREATE TABLE exprs (ts TIMESTAMP, expr STRING)");
            execute("INSERT INTO exprs VALUES "
                    + "('2025-01-01T09:00:00.500000Z', '" + dateListExpr + "'),"
                    + "('2025-01-01T10:15:00.000000Z', '" + dateListExpr + "'),"
                    + "('2025-01-01T11:00:00.500000Z', '" + nestedTimeListExpr + "'),"
                    + "('2025-01-01T11:05:00.500000Z', '" + nestedTimeListExpr + "')");

            try {
                // Constant literal IN and NOT IN for both expressions
                final long unionBefore = IntervalUtils.getUnionRangeMergeIntervalCountForTesting();
                final long finalBefore = IntervalUtils.getFinalMergeSortedIntervalCountForTesting();
                assertQuery("SELECT ts FROM t WHERE ts IN '" + dateListExpr + "'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("""
                                ts
                                2025-01-01T09:00:00.500000Z
                                2025-01-01T11:00:00.500000Z
                                2025-01-03T09:00:00.500000Z
                                """);
                final long unionOps = IntervalUtils.getUnionRangeMergeIntervalCountForTesting() - unionBefore;
                final long finalSorted = IntervalUtils.getFinalMergeSortedIntervalCountForTesting() - finalBefore;
                Assert.assertTrue("expected bounded unionRange ops (<= 1,500), got " + unionOps, unionOps <= 1_500L);
                Assert.assertTrue("expected tail-only final sort (< 240), got " + finalSorted, finalSorted < 240L);

                assertQuery("SELECT ts FROM t WHERE ts NOT IN '" + dateListExpr + "'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("""
                                ts
                                2025-01-01T10:15:00.000000Z
                                2025-01-02T09:00:00.500000Z
                                """);

                final long ntlFinalBefore = IntervalUtils.getFinalMergeSortedIntervalCountForTesting();
                assertQuery("SELECT ts FROM t WHERE ts IN '" + nestedTimeListExpr + "'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("""
                                ts
                                2025-01-01T09:00:00.500000Z
                                2025-01-01T11:00:00.500000Z
                                """);
                final long ntlFinalSorted = IntervalUtils.getFinalMergeSortedIntervalCountForTesting() - ntlFinalBefore;
                Assert.assertTrue("expected tail-only nested time-list sort (< 144), got " + ntlFinalSorted, ntlFinalSorted < 144L);

                // Bind variable executed twice on the same compiled factory
                bindVariableService.clear();
                bindVariableService.setStr(0, dateListExpr);
                try (RecordCursorFactory factory = select("SELECT ts FROM t WHERE ts IN $1")) {
                    for (int pass = 0; pass < 2; pass++) {
                        assertFactory(factory)
                                .withContext(sqlExecutionContext)
                                .timestamp("ts")
                                .returns("""
                                        ts
                                        2025-01-01T09:00:00.500000Z
                                        2025-01-01T11:00:00.500000Z
                                        2025-01-03T09:00:00.500000Z
                                        """);
                    }
                }

                // String column filter (ts IN expr) with JIT off and on
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jitMode);
                    assertQuery("SELECT ts FROM exprs WHERE ts IN expr")
                            .noLeakCheck()
                            .returns("""
                                    ts
                                    2025-01-01T09:00:00.500000Z
                                    2025-01-01T11:00:00.500000Z
                                    """);
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            }
        });
    }

    @Test
    public void testTickAppendedUnionAndPostRangeDebtAmortization() throws Exception {
        // End-to-end SQL coverage for:
        // 1. HDR_PARSE_FIRST_BIT descending #XNYS calendar+duration literal vs bind variable (1A)
        // 2. Leading debt-building date-variable range followed by a small bracketed element (1B)
        // 3. Multi-element descending static list with repeated earliest entries during compile (2A)
        // across designated and non-designated TIMESTAMP / TIMESTAMP_NS columns, JIT on/off,
        // and prepared bind re-execution.
        setProperty(PropertyKey.CAIRO_SQL_INTERVAL_INCREMENTAL_MERGE_THRESHOLD, 8);
        setProperty(PropertyKey.CAIRO_SQL_INTERVAL_MAX_INTERVALS_AFTER_MERGE, 2_048);

        // On Monday 2025-01-27, XNYS trades 14:30..21:00Z on Fri 2025-01-24 and Mon 2025-01-27.
        // 2025-01-27T[00..23]:[00..59]:[00,30] has 2,880 own extents (> 2,048 -> HDR_PARSE_FIRST_BIT),
        // merges to 1 window under ;30s in fallback, and is absorbed by $today at runtime;
        // descending 2025-01-24T[23..00]:[59..00]:00 adds 1,440 disjoint slots in descending order.
        final StringBuilder descDay = new StringBuilder("2025-01-24T[");
        for (int h = 23; h >= 0; h--) {
            if (h < 23) {
                descDay.append(',');
            }
            descDay.append(String.format("%02d", h));
        }
        descDay.append("]:[");
        for (int m = 59; m >= 0; m--) {
            if (m < 59) {
                descDay.append(',');
            }
            descDay.append(String.format("%02d", m));
        }
        descDay.append("]:00");
        final String parseFirstExpr = "[$today,2025-01-27T[00..23]:[00..59]:[00,30]," + descDay + "]#XNYS;30s";
        final String rangeThenBracketExpr = "[$today..$today,2025-01-[24..24]T15:00:00]T[07,06,05,04,03,02,01,00]:[07,06,05,04,03,02,01,00]:00";

        // 2,040 descending disjoint 1-second intervals spaced by 2s from 15:00:00 down to 13:52:02
        // (includes 14:29:00 and 15:00:00, excludes 15:00:45), followed by 400 duplicates of the
        // earliest timestamp so compileStaticMerge amortizes via compileMergeRange.
        final StringBuilder staticDupBuilder = new StringBuilder("[$today");
        final int baseSec = 15 * 3_600;
        for (int i = 0; i < 2_040; i++) {
            final int sec = baseSec - i * 2;
            staticDupBuilder.append(",2025-01-24T")
                    .append(String.format("%02d:%02d:%02d", sec / 3_600, (sec % 3_600) / 60, sec % 60));
        }
        for (int i = 0; i < 400; i++) {
            staticDupBuilder.append(",2025-01-24T13:52:02");
        }
        staticDupBuilder.append(']');
        final String staticDupExpr = staticDupBuilder.toString();

        useTickCalendar();
        assertMemoryLeak(() -> {
            setCurrentMicros(MONDAY_NOON);
            try {
                for (String tsType : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                    execute("DROP TABLE IF EXISTS t_m3");
                    execute("CREATE TABLE t_m3 (ts " + tsType + ", ts2 " + tsType + ", id INT) TIMESTAMP(ts) PARTITION BY DAY");
                    execute("""
                            INSERT INTO t_m3 VALUES
                            ('2025-01-24T14:29:00.000000Z', '2025-01-24T14:29:00.000000Z', 1),
                            ('2025-01-24T15:00:00.000000Z', '2025-01-24T15:00:00.000000Z', 2),
                            ('2025-01-24T15:00:45.000000Z', '2025-01-24T15:00:45.000000Z', 3),
                            ('2025-01-27T00:00:00.000000Z', '2025-01-27T00:00:00.000000Z', 4),
                            ('2025-01-27T07:07:00.000000Z', '2025-01-27T07:07:00.000000Z', 5),
                            ('2025-01-27T15:00:00.000000Z', '2025-01-27T15:00:00.000000Z', 6)
                            """);

                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                        sqlExecutionContext.setJitMode(jitMode);
                        for (String col : new String[]{"ts", "ts2"}) {
                            final long compileStart = IntervalUtils.getUnionRangeMergeIntervalCountForTesting();
                            final long literalEvalOps;
                            try (RecordCursorFactory factory = select("SELECT id FROM t_m3 WHERE " + col + " IN '" + parseFirstExpr + "' ORDER BY id")) {
                                final long compileOps = IntervalUtils.getUnionRangeMergeIntervalCountForTesting() - compileStart;
                                Assert.assertTrue("expected amortized SQL literal compile ops (< 40,000), got " + compileOps, compileOps < 40_000L);
                                final long evalStart = IntervalUtils.getUnionRangeMergeIntervalCountForTesting();
                                for (int pass = 0; pass < 2; pass++) {
                                    assertFactory(factory)
                                            .withContext(sqlExecutionContext)
                                            .returns("""
                                                    id
                                                    2
                                                    6
                                                    """);
                                }
                                literalEvalOps = IntervalUtils.getUnionRangeMergeIntervalCountForTesting() - evalStart;
                            }

                            bindVariableService.clear();
                            bindVariableService.setStr(0, parseFirstExpr);
                            final long bindEvalOps;
                            try (RecordCursorFactory factory = select("SELECT id FROM t_m3 WHERE " + col + " IN $1 ORDER BY id")) {
                                final long evalStart = IntervalUtils.getUnionRangeMergeIntervalCountForTesting();
                                for (int pass = 0; pass < 2; pass++) {
                                    assertFactory(factory)
                                            .withContext(sqlExecutionContext)
                                            .returns("""
                                                    id
                                                    2
                                                    6
                                                    """);
                                }
                                bindEvalOps = IntervalUtils.getUnionRangeMergeIntervalCountForTesting() - evalStart;
                            }
                            // Literal evaluation must do no more merge work than the bind path and stay well below
                            // unamortized work (without 1A, each evaluation shifted > 130,000 intervals).
                            Assert.assertTrue(
                                    "expected literalEvalOps <= bindEvalOps, got literal=" + literalEvalOps + " bind=" + bindEvalOps,
                                    literalEvalOps > 0L && literalEvalOps <= bindEvalOps
                            );
                            Assert.assertTrue(
                                    "expected amortized SQL eval ops (< 70,000), got " + literalEvalOps,
                                    literalEvalOps < 70_000L
                            );

                            // 1B: range building mergeWorkDebt followed by small bracketed element
                            assertQuery("SELECT id FROM t_m3 WHERE " + col + " IN '" + rangeThenBracketExpr + "' ORDER BY id")
                                    .noLeakCheck()
                                    .returns("""
                                            id
                                            2
                                            4
                                            5
                                            """);

                            // 2A: static list compile amortization with repeated earliest timestamps
                            final long c0 = IntervalUtils.getCompileStaticMergeIntervalCountForTesting();
                            assertQuery("SELECT id FROM t_m3 WHERE " + col + " IN '" + staticDupExpr + "' ORDER BY id")
                                    .noLeakCheck()
                                    .returns("""
                                            id
                                            1
                                            2
                                            4
                                            5
                                            6
                                            """);
                            final long compileOps = IntervalUtils.getCompileStaticMergeIntervalCountForTesting() - c0;
                            // Without 2A, ~23 full quicksorts of 2,057 intervals ran (> 45,000 ops).
                            Assert.assertTrue(
                                    "expected amortized compile-static SQL ops (< 12,000), got " + compileOps,
                                    compileOps > 0L && compileOps < 12_000L
                            );
                        }
                    }
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            }
        });
    }

    @Test
    public void testLongTickDateRangeOverIntervalLimitFailsAsQueryCompilesAndRuns() throws Exception {
        // 10 later days, then the 7 days before them up to "now", with a merge after every 8
        // intervals and a limit of 16. At 08:00 the range holds 16 intervals, as 09:00 today is still
        // to come; at 12:00 it holds 17: a query that compiled at 08:00 fails when it runs at 12:00,
        // and one that compiles at 12:00 fails as it compiles.
        setProperty(PropertyKey.CAIRO_SQL_INTERVAL_INCREMENTAL_MERGE_THRESHOLD, 8);
        setProperty(PropertyKey.CAIRO_SQL_INTERVAL_MAX_INTERVALS_AFTER_MERGE, 16);
        final String sql = "SELECT count(), min(ts), max(ts) FROM t WHERE ts IN '[$today+1d..$today+10d, $today-6d..$now]T09:00;1h'";
        final String error = "Date range expansion produces too many intervals (max 16)";
        assertMemoryLeak(() -> {
            createLongRangeTable("TIMESTAMP");
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-24T08:00:00.000000Z"));
            try {
                try (RecordCursorFactory factory = select(sql)) {
                    assertFactory(factory)
                            .withContext(sqlExecutionContext)
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\tmin\tmax\n16\t2025-01-18T09:30:00.000000Z\t2025-02-03T09:30:00.000000Z\n");
                    setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-24T12:00:00.000000Z"));
                    assertRunFails(factory, sql, sql.indexOf('\''), error);
                }
                assertExceptionNoLeakCheck(sql, sql.indexOf('\''), error);
                // the table keeps answering
                assertQuery("SELECT count() FROM t")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n3106\n");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testMalformedLiteralFailsWhenQueryCompiles() throws Exception {
        // SQL parses a literal that the compiled form cannot represent every time the query runs, and
        // once as the query compiles, so a malformed one fails before a prepared statement or a WAL
        // UPDATE is acknowledged, as it did before such literals were parsed at every execution
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            try {
                assertLiteralFailsWhenQueryCompiles("[$today,garbage]T[09:00,10:00]", "Invalid date: garbage");
                assertLiteralFailsWhenQueryCompiles("$todayT[09,14]:[00,99]", "Invalid date: 2024-01-02T09:99");
                assertLiteralFailsWhenQueryCompiles("[$today]T[09,14]:[00,99]", "Invalid date: 2024-01-02T09:99");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testNestedDateAndTimeLists() throws Exception {
        assertQuery("""
                SELECT
                    '2024-01-15T09:00:00'::TIMESTAMP IN '[2024-01-15,2024-01-16]T[09:00,14:30]:[00,30]' AS micro,
                    '2024-01-16T14:30:30.999999999'::TIMESTAMP_NS IN '[2024-01-15,2024-01-16]T[09:00,14:30]:[00,30]' AS nano,
                    '2024-01-16T14:30:31'::TIMESTAMP IN '[2024-01-15,2024-01-16]T[09:00,14:30]:[00,30]' AS outside
                """).expectSize().returns("""
                micro	nano	outside
                true	true	false
                """);
    }

    @Test
    public void testNotInTickExprThatExpandsToNothing() throws Exception {
        // A tick expression that expands to no interval excludes no row. 2024-01-02 is a Tuesday,
        // and $today, 2024-01-01, is a Monday.
        assertMemoryLeak(() -> {
            createJanuaryAndSpringTable();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-01T12:00:00.000000Z"));
            try {
                final String everyRow = "408\t2024-01-01T00:00:00.000000Z\t2024-04-03T23:00:00.000000Z";
                assertIntrinsicRows("ts NOT IN '2024-01-02#Mon'", everyRow);
                assertIntrinsicRows("ts NOT IN '$today#Sat'", everyRow);
                assertIntrinsicRows("NOT (ts IN '2024-01-02#Mon')", everyRow);
                final String firstThreeDays = "72\t2024-01-01T00:00:00.000000Z\t2024-01-03T23:00:00.000000Z";
                assertIntrinsicRowsInBothOrders("ts NOT IN '$today#Sat'", " AND ", "ts IN '2024-01-[01..03]'", firstThreeDays);
                assertIntrinsicRowsInBothOrders("ts NOT IN '2024-01-02#Mon'", " AND ", "ts IN '$today..$today+2d'", firstThreeDays);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testNowInTickExprWithDateVariableReevaluatesOnCachedExecution() throws Exception {
        assertMemoryLeak(() -> {
            // T1 = 1_000_000_000 micros (1000 seconds since epoch)
            long t1 = 1_000_000_000L;
            setCurrentMicros(t1);

            // Compile the query once; the factory will be reused (cached)
            try (RecordCursorFactory factory = select(
                    "SELECT 1 AS v FROM long_sequence(1) WHERE now() IN '$now-100s..$now'"
            )) {
                // First execution: now() == T1, interval is [T1-100s, T1] — should match
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue("first execution should return a row", cursor.hasNext());
                }

                // Advance now by 200 seconds (well past the first interval)
                long t2 = t1 + 200_000_000L;
                setCurrentMicros(t2);

                // Second execution with the same factory: now() == T2,
                // interval must re-evaluate to [T2-100s, T2] — should still match
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue("second execution should return a row after now() advances", cursor.hasNext());
                }
            }
        });
    }

    @Test
    public void testOffsetTimestampTickExprLiteral() throws Exception {
        // The optimiser pushes a static tick expression on a dateadd() of the designated timestamp
        // below the dateadd() as an offset of the interval scan, and keeps one with a date variable
        // in the row filter, which SQL validates as it compiles. Both select the same rows.
        assertMemoryLeak(() -> {
            createHourlyTable();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            try {
                // the rows from 01:00 on 2024-01-02 to midnight, an hour later
                final String expected = "count\tmin\tmax\n24\t2024-01-02T00:00:00.000000Z\t2024-01-02T23:00:00.000000Z\n";
                for (String tickExpr : new String[]{"2024-01-02", "$today"}) {
                    assertQuery("SELECT count(), min(tt), max(tt) FROM (SELECT dateadd('h', -1, ts) tt FROM t) WHERE tt IN '" + tickExpr + "'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns(expected);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testOuterJoinScanFilterCompiledAtStaleNow() throws Exception {
        // A RIGHT or FULL OUTER JOIN filters the scan of the side that it extends with nulls by a
        // WHERE conjunct that reads that side and a bind variable, behind a guard. The JIT compiler
        // of that filter opens the interval scan below it as the statement compiles, to read the
        // symbol tables that the filter reads, at the stale "now" of a PostgreSQL Parse, where the
        // range from 09:30 to "now" starts after it ends. The statement compiles all the same, and
        // without opening the scan when the filter reads no symbol. At 12:00 it returns the rows of
        // the same query over the range without date variables, and at 03:00 it fails on the range.
        final int jitMode = sqlExecutionContext.getJitMode();
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE tv AS (
                        SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts,
                               (CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END)::SYMBOL s,
                               x v
                        FROM long_sequence(96)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String tickExpr = "$today + 570m..$now";
            final String reference = "BETWEEN '2024-01-02T09:30:00.000000Z' AND '2024-01-02T12:00:00.000000Z'";
            final String jitFilter = JitUtil.isJitSupported() ? "Async JIT Filter" : "Async Filter";
            try {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                bindVariableService.clear();
                bindVariableService.setStr(0, "a");
                bindVariableService.setLong(1, 36);
                for (String join : new String[]{"RIGHT", "FULL OUTER"}) {
                    // {the filter, the evaluations of the range as the statement compiles}: validate()
                    // evaluates it once, and the open of the scan for the symbol tables once more
                    for (Object[] c : new Object[][]{{"a.s = $1", 2L}, {"a.v = $2", 1L}}) {
                        final String query = "SELECT a.v, b.v FROM (SELECT * FROM tv WHERE ts IN ?) a " + join
                                + " JOIN tv b ON a.ts = b.ts WHERE " + c[0];
                        final String sql = query.replace("?", "'" + tickExpr + "'");
                        // the context keeps 03:00, and the clock says 12:00
                        setCurrentMicros(NOW_0300);
                        currentMicros = NOW_1200;
                        final long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                        try (RecordCursorFactory factory = select(sql)) {
                            Assert.assertEquals(
                                    "compile evaluations for " + sql,
                                    (long) c[1],
                                    CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore
                            );
                            // the plan renders the intervals of the scan at the "now" of the context
                            sqlExecutionContext.initNow();
                            assertPlanContains(factory, "Conditional Filter");
                            assertPlanContains(factory, jitFilter);
                            try (RecordCursorFactory referenceFactory = select(query.replace("IN ?", reference))) {
                                assertSameRows(referenceFactory, factory, sql);
                            }
                            setCurrentMicros(NOW_0300);
                            assertRunFails(factory, sql, sql.indexOf('\'' + tickExpr), RANGE_ORDER_ERROR);
                        }
                    }
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(jitMode);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testOverIntervalLimitLiteralFailsWhenQueryCompiles() throws Exception {
        // SQL checks the interval limit once as the query compiles, against the time it compiles at,
        // as a WAL apply does not, and again every time the query runs
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            try {
                // the compiled form
                assertLiteralFailsWhenQueryCompiles("[$today..$today + 2000d]T09:00", "Date range expansion produces too many intervals (max 1024)");
                // the form that SQL parses on every evaluation
                assertLiteralFailsWhenQueryCompiles("[$today..$today + 600d, 2024-01-01]T[09:00,10:00]", "produces too many intervals (max 1024)");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPerRowDateVariableExpressionsWithStringAndVarchar() throws Exception {
        final boolean isParallelFilterEnabled = sqlExecutionContext.isParallelFilterEnabled();
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE t ("
                            + "ts TIMESTAMP, ts2 TIMESTAMP, ts_ns TIMESTAMP_NS, "
                            + "str_col STRING, vc_col VARCHAR, tier SYMBOL, tz_col STRING"
                            + ") TIMESTAMP(ts) PARTITION BY DAY"
            );
            execute(
                    "INSERT INTO t VALUES "
                            + "('2025-01-23T15:00:00.000000Z', '2025-01-23T15:00:00.000000Z', '2025-01-23T15:00:00.000000000Z', '$today', '$today', 'cold', 'UTC'),"
                            + "('2025-01-24T00:00:00.000000Z', '2025-01-24T00:00:00.000000Z', '2025-01-24T00:00:00.000000000Z', '$today + 0h', '$today + 0h', 'cold', 'UTC'),"
                            + "('2025-01-24T10:00:00.000000Z', '2025-01-24T10:00:00.000000Z', '2025-01-24T10:00:00.000000000Z', '$now - 1h..$now', '$now - 1h..$now', 'hot', 'UTC'),"
                            + "('2025-01-24T15:00:00.000000Z', '2025-01-24T15:00:00.000000Z', '2025-01-24T15:00:00.000000000Z', '$now - 1h..$now', '$now - 1h..$now', 'hot', 'UTC'),"
                            + "('2025-01-24T15:15:00.000000Z', '2025-01-24T15:15:00.000000Z', '2025-01-24T15:15:00.000000000Z', '$today', '$today', 'cold', 'UTC')"
            );
            execute("CREATE TABLE t_nul (ts TIMESTAMP, s STRING, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_nul VALUES ('2025-01-24T15:00:00.000000Z', '$today + 1\u0000', '$today + 1\u0000')");
            try {
                for (boolean isParallel : new boolean[]{true, false}) {
                    sqlExecutionContext.setParallelFilterEnabled(isParallel);

                    // Mid-day "now"
                    setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-24T15:30:00.000000Z"));
                    for (String col : new String[]{"ts", "ts2", "ts_ns"}) {
                        final String suffix = "ts_ns".equals(col) ? "000Z" : "Z";
                        final String expectedThree = "count\tmin\tmax\n3\t2025-01-24T00:00:00.000000" + suffix + "\t2025-01-24T15:15:00.000000" + suffix + "\n";
                        final String expectedTwo = "count\tmin\tmax\n2\t2025-01-23T15:00:00.000000" + suffix + "\t2025-01-24T10:00:00.000000" + suffix + "\n";
                        final String expectedFour = "count\tmin\tmax\n4\t2025-01-24T00:00:00.000000" + suffix + "\t2025-01-24T15:15:00.000000" + suffix + "\n";

                        assertQuery("SELECT count(), min(" + col + "), max(" + col + ") FROM t WHERE " + col + " IN str_col")
                                .noLeakCheck().noRandomAccess().expectSize().returns(expectedThree);
                        assertQuery("SELECT count(), min(" + col + "), max(" + col + ") FROM t WHERE " + col + " IN vc_col")
                                .noLeakCheck().noRandomAccess().expectSize().returns(expectedThree);
                        assertQuery("SELECT count(), min(" + col + "), max(" + col + ") FROM t WHERE " + col + " NOT IN str_col")
                                .noLeakCheck().noRandomAccess().expectSize().returns(expectedTwo);
                        assertQuery("SELECT count(), min(" + col + "), max(" + col + ") FROM t WHERE " + col + " IN CASE WHEN tier = 'hot' THEN '$now - 1h..$now' ELSE '$today' END")
                                .noLeakCheck().noRandomAccess().expectSize().returns(expectedThree);
                        assertQuery("SELECT count(), min(" + col + "), max(" + col + ") FROM t WHERE " + col + " IN concat('$today@', tz_col)")
                                .noLeakCheck().noRandomAccess().expectSize().returns(expectedFour);
                    }

                    // Exact midnight "now": $now and $today + 0h must stay points in time, not full days.
                    setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-24T00:00:00.000000Z"));
                    assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE ts IN str_col")
                            .noLeakCheck().noRandomAccess().expectSize()
                            .returns("count\tmin\tmax\n2\t2025-01-24T00:00:00.000000Z\t2025-01-24T15:15:00.000000Z\n");
                    assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE ts IN CASE WHEN tier = 'hot' THEN '$now' ELSE '$today + 0h' END")
                            .noLeakCheck().noRandomAccess().expectSize()
                            .returns("count\tmin\tmax\n1\t2025-01-24T00:00:00.000000Z\t2025-01-24T00:00:00.000000Z\n");

                    // NUL char unit must fail consistently as literal, bind variable, STRING column, and VARCHAR column.
                    final String literalSql = "SELECT count() FROM t_nul WHERE ts IN '$today + 1\u0000'";
                    assertExceptionNoLeakCheck(literalSql, literalSql.indexOf('\'') + 10, "Invalid time unit: \u0000");
                    for (boolean isVarchar : new boolean[]{false, true}) {
                        setTickExprBindVariable("$today + 1\u0000", isVarchar);
                        assertExceptionNoLeakCheck("SELECT count() FROM t_nul WHERE ts IN $1", 38, "Invalid time unit: \u0000");
                    }
                    bindVariableService.clear();
                    assertExceptionNoLeakCheck("SELECT count() FROM t_nul WHERE ts IN s", 38, "Invalid time unit: \u0000");
                    assertExceptionNoLeakCheck("SELECT count() FROM t_nul WHERE ts IN vc", 38, "Invalid time unit: \u0000");
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setParallelFilterEnabled(isParallelFilterEnabled);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPointInTimeRangeElementDayFilterFollowsNowOfEachRun() throws Exception {
        // A query that holds a range between two points in time with a day filter of its element
        // applies the day filter on the day of each run: compiled on Sunday 2025-01-19, the query
        // with #Mon selects no row, then the rows of the range when it runs on Monday, as a literal
        // and with a bind variable, which the query binds anew to #Sun after that
        assertMemoryLeak(() -> {
            createHalfHourTables();
            final String none = "count\tmin\tmax\n0\t\t\n";
            final String monday = "count\tmin\tmax\n5\t2025-01-20T10:00:00.000000Z\t2025-01-20T12:00:00.000000Z\n";
            try {
                for (String sql : new String[]{
                        "SELECT count(), min(ts), max(ts) FROM t WHERE ts IN '[$now - 2h..$now#Mon]'",
                        "SELECT count(), min(ts), max(ts) FROM t WHERE ts IN $1",
                        "SELECT count(), min(ts), max(ts) FROM t WHERE ts2 IN $1"
                }) {
                    setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-19T12:00:00.000000Z"));
                    setTickExprBindVariable("[$now - 2h..$now#Mon]", false);
                    try (RecordCursorFactory factory = select(sql)) {
                        assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns(none);
                        setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-20T12:00:00.000000Z"));
                        assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns(monday);
                        if (sql.contains("$1")) {
                            setTickExprBindVariable("[$now - 2h..$now#Sun]", true);
                            assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns(none);
                        }
                    }
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPointInTimeRangeElementDayFilterInEveryContext() throws Exception {
        // A range between two points in time with a day filter of its element selects, wherever a
        // query holds it, the rows of the same query over the range when the range starts on the
        // day of the filter, and no row otherwise, as a literal and as a bind variable of STRING
        // and VARCHAR type. day_of_week() counts from Monday as 1. On Sunday 2025-01-19 at 12:00,
        // [$now - 2h..$now#Sun] holds the rows from 10:00 to 12:00, and [$now - 2h..$now#Mon] none.
        assertMemoryLeak(() -> {
            // a row every 30 minutes from 2025-01-15T00:00 to 2025-01-27T23:30, with a symbol,
            // without an index in t and with one in ti
            execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2025-01-15T00:00:00.000000Z', 1_800_000_000L) ts,
                               (CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END)::SYMBOL s
                        FROM long_sequence(624)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("CREATE TABLE ti (ts TIMESTAMP, s SYMBOL INDEX) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ti SELECT ts, s FROM t");
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-19T12:00:00.000000Z"));
            final String sundayReference = "BETWEEN dateadd('h', -2, now()) AND now() AND day_of_week(dateadd('h', -2, now())) = 7";
            try {
                assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE ts " + sundayReference)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\tmin\tmax\n5\t2025-01-19T10:00:00.000000Z\t2025-01-19T12:00:00.000000Z\n");
                for (String[] dayFilter : new String[][]{{"#Sun", "7"}, {"#Mon", "1"}}) {
                    final String tickExpr = "[$now - 2h..$now" + dayFilter[0] + "]";
                    final String reference = "BETWEEN dateadd('h', -2, now()) AND now() AND day_of_week(dateadd('h', -2, now())) = " + dayFilter[1];
                    // ? stands for the tick expression
                    for (String query : new String[]{
                            "WITH c AS (SELECT * FROM t WHERE ts IN ?) SELECT count() FROM c",
                            "SELECT count() FROM (SELECT * FROM t WHERE ts IN ?)",
                            "SELECT count() FROM (SELECT * FROM t WHERE ts IN ?) a JOIN t b ON a.s = b.s",
                            "SELECT count() FROM t a JOIN (SELECT * FROM t WHERE ts IN ?) b ON a.s = b.s",
                            "SELECT count() FROM (SELECT * FROM t WHERE ts IN ?) a LEFT JOIN t b ON a.s = b.s",
                            "SELECT count() FROM t a LEFT JOIN (SELECT * FROM t WHERE ts IN ?) b ON a.s = b.s",
                            "SELECT count() FROM (SELECT * FROM t WHERE ts IN ?) a ASOF JOIN t b",
                            "SELECT count() FROM t a ASOF JOIN (SELECT * FROM t WHERE ts IN ?) b",
                            "SELECT count() FROM (SELECT * FROM t WHERE ts IN ?) a CROSS JOIN t b",
                            "SELECT count() FROM t a CROSS JOIN (SELECT * FROM t WHERE ts IN ?) b",
                            "SELECT ts FROM t WHERE ts IN ? UNION SELECT ts FROM t WHERE ts < '2025-01-16'",
                            "SELECT ts FROM t WHERE ts < '2025-01-16' UNION SELECT ts FROM t WHERE ts IN ?",
                            "SELECT ts FROM t WHERE ts IN ? EXCEPT SELECT ts FROM t WHERE ts < '2025-01-19T11:00'",
                            "SELECT ts FROM t WHERE ts < '2025-01-19T11:00' EXCEPT SELECT ts FROM t WHERE ts IN ?",
                            "SELECT ts FROM t WHERE ts IN ? INTERSECT SELECT ts FROM t",
                            "SELECT ts FROM t INTERSECT SELECT ts FROM t WHERE ts IN ?",
                            "SELECT s, count() FROM t WHERE ts IN ? GROUP BY s ORDER BY s",
                            "SELECT * FROM t WHERE ts IN ? LATEST ON ts PARTITION BY s ORDER BY s",
                            "SELECT ts, count() FROM t WHERE ts IN ? SAMPLE BY 1h",
                            "SELECT ts, row_number() OVER (PARTITION BY s ORDER BY ts) FROM t WHERE ts IN ?",
                            "SELECT * FROM t WHERE ts IN ? ORDER BY ts LIMIT -1",
                            // a symbol without an index, and one with an index
                            "SELECT count() FROM t WHERE s = 'a' AND ts IN ?",
                            "SELECT count() FROM ti WHERE s = 'a' AND ts IN ?"
                    }) {
                        final String referenceSql = query.replace("IN ?", reference);
                        // the literal, and a bind variable of STRING and of VARCHAR type
                        for (int holder = 0; holder < 3; holder++) {
                            final String sql;
                            if (holder == 0) {
                                bindVariableService.clear();
                                sql = query.replace("?", "'" + tickExpr + "'");
                            } else {
                                setTickExprBindVariable(tickExpr, holder == 2);
                                sql = query.replace("?", "$1");
                            }
                            try (
                                    RecordCursorFactory factory = select(sql);
                                    RecordCursorFactory referenceFactory = select(referenceSql)
                            ) {
                                assertSameRows(referenceFactory, factory, sql);
                            }
                        }
                    }
                }
                bindVariableService.clear();
                // EXPLAIN shows the intervals of the range that the day filter keeps, in the row
                // filter, where 1737280800000000 is 2025-01-19T10:00Z, 20,107 days and 10 hours
                // after 1970 in microseconds, and in the interval scan
                assertQuery("SELECT * FROM t WHERE ts IN '[$now - 2h..$now#Mon]' OR s = 'z'")
                        .noLeakCheck()
                        .assertsPlanContaining("filter: (ts in [] or s='z')");
                assertQuery("SELECT * FROM t WHERE ts IN '[$now - 2h..$now#Sun]' OR s = 'z'")
                        .noLeakCheck()
                        .assertsPlanContaining("filter: (ts in [1737280800000000,1737288000000000] or s='z')");
                assertQuery("SELECT * FROM t WHERE ts IN '[$now - 2h..$now#Sun]'")
                        .noLeakCheck()
                        .assertsPlanContaining("intervals: [(\"2025-01-19T10:00:00.000000Z\",\"2025-01-19T12:00:00.000000Z\")]");
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPointInTimeRangeElementDayFilterInEveryFilterPath() throws Exception {
        // A range between two points in time with a day filter of its element selects the rows of
        // the range where the range starts on a day of the filter, and no row otherwise, in every
        // path that a query takes, and NOT IN the other rows. 2025-01-19 is a Sunday.
        // https://github.com/questdb/questdb/issues/8225
        assertMemoryLeak(() -> {
            createHalfHourTables();
            try {
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-19T12:00:00.000000Z"));
                assertTickExprInEveryFilterPath("[$now - 2h..$now#Sun]", 5, "2025-01-19T10:00", "2025-01-19T12:00");
                assertTickExprInEveryFilterPath("[$now - 2h..$now#Mon]", 0, null, null);
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-20T12:00:00.000000Z"));
                assertTickExprInEveryFilterPath("[$now - 2h..$now#Mon]", 5, "2025-01-20T10:00", "2025-01-20T12:00");
                assertTickExprInEveryFilterPath("[$now - 2h..$now#Sun]", 0, null, null);
                // a range across the partitions of the Sunday and the Monday, which starts on the
                // Sunday
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-20T01:00:00.000000Z"));
                assertTickExprInEveryFilterPath("[$now - 2h..$now#Sun]", 5, "2025-01-19T23:00", "2025-01-20T01:00");
                assertTickExprInEveryFilterPath("[$now - 2h..$now#Mon]", 0, null, null);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPointInTimeRangeElementDayFilterKeepsBothEnds() throws Exception {
        // A range between two points in time with a day filter of its element that holds its first
        // day keeps both of its ends: on Sunday 2025-01-19 at 12:00, [$now - 2h..$now#Sun] holds
        // 10:00 and 12:00, not the microsecond before 10:00 or the one after 12:00, and
        // [$now - 2h..$now#Mon] none of them. An empty table has no row in either.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE empty_table (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2025-01-19T09:59:59.999999Z'),
                    ('2025-01-19T10:00:00.000000Z'),
                    ('2025-01-19T12:00:00.000000Z'),
                    ('2025-01-19T12:00:00.000001Z')
                    """);
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-19T12:00:00.000000Z"));
            try {
                for (String[] dayFilter : new String[][]{{"#Sun", "2\t2025-01-19T10:00:00.000000Z\t2025-01-19T12:00:00.000000Z"}, {"#Mon", "0\t\t"}}) {
                    final String tickExpr = "'[$now - 2h..$now" + dayFilter[0] + "]'";
                    assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE ts IN " + tickExpr)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\tmin\tmax\n" + dayFilter[1] + "\n");
                    assertQuery("SELECT count(), min(ts), max(ts) FROM empty_table WHERE ts IN " + tickExpr)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\tmin\tmax\n0\t\t\n");
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPointInTimeRangeElementDayFilterUnderTimestampFunction() throws Exception {
        // A range between two points in time with a day filter of its element, below a function
        // of the designated timestamp that the interval scan inverts: on Sunday 2025-01-19 at
        // 12:00, the range from 09:00 to 11:00 holds the rows from 08:00 to 10:00 an hour before,
        // with #Sun and none with #Mon
        assertMemoryLeak(() -> {
            createHalfHourTables();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-19T12:00:00.000000Z"));
            try {
                for (String[] dayFilter : new String[][]{{"#Sun", "5\t2025-01-19T08:00:00.000000Z\t2025-01-19T10:00:00.000000Z"}, {"#Mon", "0\t\t"}}) {
                    final String tickExpr = "[$now - 3h..$now - 1h" + dayFilter[0] + "]";
                    assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE dateadd('h', 1, ts) IN '" + tickExpr + "'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\tmin\tmax\n" + dayFilter[1] + "\n");
                    setTickExprBindVariable(tickExpr, false);
                    assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE dateadd('h', 1, ts) IN $1")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\tmin\tmax\n" + dayFilter[1] + "\n");
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPointInTimeRangeElementTickCalendarInEveryFilterPath() throws Exception {
        // A range between two points in time with a tick calendar of its element selects the rows
        // of the range in the sessions, which the duration of the list extends, in every path that
        // a query takes, and NOT IN the other rows. On Friday 2025-01-24, XNYS trades from 14:30 to
        // 21:00Z, and 13:30 to 15:30 at UTC-05 is 18:30 to 20:30Z.
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> TestTickCalendarService.INSTANCE;
            }
        };
        assertMemoryLeak(() -> {
            createHalfHourTables();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-24T15:30:00.000000Z"));
            try {
                assertTickExprInEveryFilterPath("[$now - 2h..$now#XNYS]", 3, "2025-01-24T14:30", "2025-01-24T15:30");
                assertTickExprInEveryFilterPath("[$now - 2h..$now#XNYS];1h", 5, "2025-01-24T14:30", "2025-01-24T16:30");
                assertTickExprInEveryFilterPath("[$now - 2h..$now@UTC-05#XNYS]", 5, "2025-01-24T18:30", "2025-01-24T20:30");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPointInTimeRangeElementUnknownDayFilterFailsInEveryContext() throws Exception {
        // A day filter of the element of a range between two points in time that does not parse
        // fails the query wherever the query holds the range, with or without a timezone of the
        // element before it: a literal as the query compiles, and a bind variable as it runs
        assertMemoryLeak(() -> {
            createContextTables();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            try {
                for (String tickExpr : new String[]{"[$now - 2h..$now#Xyz]", "[$now - 2h..$now@UTC+05#Xyz]"}) {
                    assertTickExprFailsInEveryContext(tickExpr, "Invalid day name: Xyz", tickExpr, "Invalid day name: Xyz");
                }
                // the table keeps answering, and 2024-01-02 is a Tuesday
                assertIntrinsicRows("ts IN '[$now - 2h..$now#Tue]'", "3\t2024-01-02T08:00:00.000000Z\t2024-01-02T10:00:00.000000Z");
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPointInTimeRangeWithMalformedDurationFailsAsLiteralAndAsBindVariable() throws Exception {
        // a range between points in time ignores the duration, which still has to be well-formed,
        // and the day filter goes before it: the bind variable selected the range
        assertMalformedTickExprFails("$now - 1h..$now;1h#Tue", "Expected number before unit '#'");
    }

    @Test
    public void testPointInTimeRangeWithMalformedDurationFailsInEveryContext() throws Exception {
        // A range between two points in time ignores its duration, but a duration that does not
        // parse fails the query as it compiles, wherever the query holds the literal, at the
        // position of the literal. A bind variable with such an expression fails the query the
        // same way when it runs.
        assertMemoryLeak(() -> {
            createContextTables();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            try {
                assertTickExprFailsInEveryContext(
                        "$now - 1h..$now;1x",
                        "Invalid duration unit: x",
                        "$now - 1h..$now;1h#Tue",
                        "Expected number before unit '#'"
                );
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPointInTimeRangeWithMalformedDurationFailsOnEveryTimestampType() throws Exception {
        // A range between two points in time with a duration that does not parse fails the query on
        // a designated nanosecond timestamp, a nullable timestamp, and a DATE, which IN compares as a
        // microsecond timestamp: as a literal when the query compiles, and as a bind variable and a
        // value of a row when it runs. The bind variable and the value of a row selected the rows of
        // the range.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tn (ts TIMESTAMP_NS, ts2 TIMESTAMP, d DATE, s STRING, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tn VALUES
                    ('2024-01-02T09:30:00.000000000Z', '2024-01-02T09:30:00.000000Z', '2024-01-02T09:30:00.000Z', '$now - 1h..$now;1h#Tue', '$now - 1h..$now;1h#Tue'),
                    ('2024-01-02T10:30:00.000000000Z', '2024-01-02T10:30:00.000000Z', '2024-01-02T10:30:00.000Z', '$now - 1h..$now;1h#Tue', '$now - 1h..$now;1h#Tue'),
                    ('2024-01-02T11:00:00.000000000Z', NULL, NULL, '$now - 1h..$now;1h#Tue', '$now - 1h..$now;1h#Tue')
                    """);
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            try {
                // 09:00 to 10:00 holds the row at 09:30, and not the NULL
                for (String[] column : new String[][]{
                        {"ts", "1\t2024-01-02T09:30:00.000000000Z\t2024-01-02T09:30:00.000000000Z"},
                        {"ts2", "1\t2024-01-02T09:30:00.000000Z\t2024-01-02T09:30:00.000000Z"},
                        {"d", "1\t2024-01-02T09:30:00.000Z\t2024-01-02T09:30:00.000Z"}
                }) {
                    final String query = "SELECT count(), min(" + column[0] + "), max(" + column[0] + ") FROM tn WHERE " + column[0] + " IN ";
                    final String literal = query + "'$now - 1h..$now;1x'";
                    assertExceptionNoLeakCheck(literal, literal.indexOf('\''), "Invalid duration unit: x");
                    assertQuery(query + "'$now - 1h..$now;1h'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\tmin\tmax\n" + column[1] + "\n");
                    for (boolean isVarchar : new boolean[]{false, true}) {
                        setTickExprBindVariable("$now - 1h..$now;1h#Tue", isVarchar);
                        assertExceptionNoLeakCheck(query + "$1", query.length(), "Expected number before unit '#'");
                        setTickExprBindVariable("$now - 1h..$now;1h", isVarchar);
                        assertQuery(query + "$1")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\tmin\tmax\n" + column[1] + "\n");
                    }
                    bindVariableService.clear();
                }
                for (String column : new String[]{"s", "vc"}) {
                    final String sql = "SELECT count() FROM tn WHERE ts IN " + column;
                    assertExceptionNoLeakCheck(sql, sql.lastIndexOf(' ') + 1, "Expected number before unit '#'");
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPointInTimeRangeWithMalformedDurationFailsWhateverTheData() throws Exception {
        // A range between two points in time with a duration that does not parse fails a literal as
        // the query compiles, without reading data, on an empty table and on one of a single row. A
        // prepared query fails on the run that binds such an expression, and keeps working on the
        // runs before and after it.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE empty_table (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE single_row (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO single_row VALUES ('2024-01-02T09:30:00.000000Z')");
            createHourlyTable();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            try {
                for (String table : new String[]{"empty_table", "single_row"}) {
                    final String sql = "SELECT count() FROM " + table + " WHERE ts IN '$now - 1h..$now;1x'";
                    assertExceptionNoLeakCheck(sql, sql.indexOf('\''), "Invalid duration unit: x");
                }
                // 09:00 to 10:00
                final String range = "2\t2024-01-02T09:00:00.000000Z\t2024-01-02T10:00:00.000000Z";
                final String prepared = "SELECT count(), min(ts), max(ts) FROM t WHERE ts IN $1";
                bindVariableService.clear();
                bindVariableService.setStr(0, "$now - 1h..$now;1h");
                try (RecordCursorFactory factory = select(prepared)) {
                    assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns("count\tmin\tmax\n" + range + "\n");
                    bindVariableService.setStr(0, "$now - 1h..$now;1h#Tue");
                    try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("the run with $now - 1h..$now;1h#Tue should fail");
                    } catch (SqlException | CairoException e) {
                        TestUtils.assertEquals("Expected number before unit '#'", e.getFlyweightMessage());
                        Assert.assertEquals(prepared.indexOf("$1"), e.getPosition());
                    }
                    bindVariableService.setStr(0, "$now - 1h..$now;1h");
                    assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns("count\tmin\tmax\n" + range + "\n");
                }
                bindVariableService.clear();
                assertIntrinsicRows("ts IN '$now - 1h..$now;1h'", range);
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPointInTimeRangeWithMalformedDurationFailsWhenQueryCompiles() throws Exception {
        // A range between two points in time ignores its duration, but a duration that does not
        // parse fails a literal as the query compiles, whether the IR represents the literal or SQL
        // parses it on every evaluation, and a bind variable as the query runs, with the error of
        // the parser. The literal on a dateadd() of the designated timestamp, and the bind variable,
        // selected the rows of the range. The repeating interval of the parser, a duration, a period
        // and a count, repeats nothing after the range, and the table keeps answering.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts,
                               timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts2
                        FROM long_sequence(96)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                // 09:00 to 10:00
                final String range = "2\t2024-01-02T09:00:00.000000Z\t2024-01-02T10:00:00.000000Z";
                for (String[] tickExpr : new String[][]{
                        {"$now - 1h..$now;1h#Tue", "Expected number before unit '#'"},
                        {"$now - 1h..$now;1x", "Invalid duration unit: x"},
                        {"$NOW - 1h..$NOW;1H", "Invalid duration unit: H"},
                        // SQL parses these on every evaluation
                        {"[$now - 1h..$now@+00:00];1h#Tue", "Expected number before unit '#'"},
                        {"[$now - 1h..$now]T[09..10]:30;1h-", "Missing unit at end of duration"},
                        {"[$now - 1h..$now@+00:00];1h;1d", "Invalid interval format: ;1h;1d"}
                }) {
                    for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(mode);
                        // the interval scan, NOT IN, an OR that the scan takes, another timestamp
                        // column, and a dateadd() of the designated timestamp, above it and below it
                        assertLiteralFailsWhenQueryCompiles(tickExpr[0], tickExpr[1]);
                        // an OR that leaves the IN in the row filter
                        final String sql = "SELECT count() FROM t WHERE ts IN '" + tickExpr[0] + "' OR ts > '2030-01-01'";
                        try (RecordCursorFactory ignore = select(sql)) {
                            Assert.fail("compiled: " + sql);
                        } catch (SqlException e) {
                            TestUtils.assertEquals(sql, tickExpr[1], e.getFlyweightMessage());
                            Assert.assertEquals(sql, sql.indexOf('\''), e.getPosition());
                        }
                    }
                    sqlExecutionContext.setJitMode(jitMode);
                    assertIntrinsicRows("ts IN '$now - 1h..$now;1h'", range);
                }
                // any second ';' parses on evaluation and fails with the parser's error
                assertLiteralFailsWhenQueryCompiles("$now - 1h..$now;1h;1d", "Invalid interval format: ;1h;1d");
                for (String[] tickExpr : new String[][]{
                        {"$now - 1h..$now;1h#Tue", "Expected number before unit '#'"},
                        {"$now - 1h..$now;1x", "Invalid duration unit: x"},
                        {"$NOW - 1h..$NOW;1H", "Invalid duration unit: H"},
                        {"[$now - 1h..$now]T[09..10]:30;1h-", "Missing unit at end of duration"},
                        {"$now - 1h..$now;1h;1d", "Invalid interval format: ;1h;1d"}
                }) {
                    for (boolean isVarchar : new boolean[]{false, true}) {
                        setTickExprBindVariable(tickExpr[0], isVarchar);
                        for (String sql : new String[]{
                                "SELECT count() FROM t WHERE ts IN $1",
                                "SELECT count() FROM t WHERE ts IN $1 OR ts > '2030-01-01'",
                                "SELECT count() FROM t WHERE ts2 IN $1",
                                "SELECT count() FROM t WHERE dateadd('h', 1, ts) IN $1"
                        }) {
                            assertExceptionNoLeakCheck(sql, sql.indexOf("$1"), tickExpr[1]);
                        }
                    }
                    bindVariableService.clear();
                }
                // repeating intervals parse on every evaluation both as literals and as bind variables
                assertTickExprMatches("$now - 1h..$now;1h;1d;3", range);
                assertTickExprMatches("[$now - 1h..$now@+00:00];1h;1d;3", range);
                assertIntrinsicRows("ts IN '$now - 1h..$now;1h'", range);
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(jitMode);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testRepeatingIntervalsIsoOffsetTimesAndShadowedInvalidTimezones() throws Exception {
        // Repeating intervals (";dur;period;count") and parser-accepted ISO 'Z'/offset time
        // overrides compile to parse-on-evaluation expressions matching bind variables across
        // interval scan, non-designated column, monotonic wrapper, NOT IN, and JIT on/off.
        // Shadowed invalid timezones fail consistently both as literals and as bind variables.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts,
                               timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts2
                        FROM long_sequence(96)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(mode);
                    // repeating intervals on $today (hourly rows on 2024-01-02 and 2024-01-03)
                    assertTickExprMatches("$today;1h;1d;2", "2\t2024-01-02T00:00:00.000000Z\t2024-01-03T00:00:00.000000Z");
                    assertTickExprMatches("$todayT09:00;1h;1d;2", "2\t2024-01-02T09:00:00.000000Z\t2024-01-03T09:00:00.000000Z");
                    assertTickExprMatches("[$today]T09:00;2h;1d;2", "4\t2024-01-02T09:00:00.000000Z\t2024-01-03T10:00:00.000000Z");
                    // ISO 'Z' and numeric offset time overrides
                    assertTickExprMatches("$todayT09:00:00Z", "1\t2024-01-02T09:00:00.000000Z\t2024-01-02T09:00:00.000000Z");
                    assertTickExprMatches("$todayT09:00:00Z;2h", "2\t2024-01-02T09:00:00.000000Z\t2024-01-02T10:00:00.000000Z");
                    assertTickExprMatches("$todayT10:00:00+01:00;2h", "2\t2024-01-02T09:00:00.000000Z\t2024-01-02T10:00:00.000000Z");
                    assertTickExprMatches("$todayT[09:00:00Z,14:00:00Z];1h", "2\t2024-01-02T09:00:00.000000Z\t2024-01-02T14:00:00.000000Z");
                    // shadowed invalid timezones fail across every literal and bind-variable path
                    for (String bad : new String[]{
                            "2024-01-02T[09:00@UTC]@Bogus",
                            "$todayT[09:00@UTC]@Bogus",
                            "$todayT[09:00@UTC]@Bogus;1h",
                            "[$today@UTC]@Bogus",
                            "[$today@Bogus]T[09:00@UTC]"
                    }) {
                        assertLiteralFailsWhenQueryCompiles(bad, "invalid timezone: Bogus");
                        for (boolean isVarchar : new boolean[]{false, true}) {
                            setTickExprBindVariable(bad, isVarchar);
                            for (String sql : new String[]{
                                    "SELECT count() FROM t WHERE ts IN $1",
                                    "SELECT count() FROM t WHERE ts2 IN $1",
                                    "SELECT count() FROM t WHERE dateadd('h', 1, ts) IN $1"
                            }) {
                                assertExceptionNoLeakCheck(sql, sql.indexOf("$1"), "invalid timezone: Bogus");
                            }
                        }
                        bindVariableService.clear();
                    }
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(jitMode);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPointInTimeRangeWithMalformedDurationInRowFailsWithParallelFilterOnAndOff() throws Exception {
        // A value of a row, a range between two points in time with a duration that does not parse,
        // fails the query at the column, whether the filter runs in parallel, on a copy of the
        // function for each worker, or on the thread of the query. The row sits in the last of
        // four partitions, and also in a single-partition table where SlotGatedWorkStealingStrategy
        // holds the owner until a worker takes the sole frame. The table keeps answering after the
        // query fails.
        assertMalformedRowTickExprFailsWithParallelFilterOnAndOff(
                "$now - 1h..$now;1h",
                "$now - 1h..$now;1h#Tue",
                "Expected number before unit '#'"
        );
    }

    @Test
    public void testPointInTimeWithMalformedTimeFailsAsLiteralAndAsBindVariable() throws Exception {
        // a point in time ignores the time part, which still has to be well-formed: the bind variable
        // selected the row at $now
        assertMalformedTickExprFails("[$now]T[25:00]", "25:00");
    }

    @Test
    public void testPointInTimeWithMalformedTimeFailsInEveryContext() throws Exception {
        // An element that keeps its own time ignores the time part of the list, but a time part that
        // does not parse fails the query wherever the query holds it: a literal that SQL parses on
        // every evaluation as the query compiles, and a bind variable as the query runs, at the
        // position of the expression.
        assertMemoryLeak(() -> {
            createContextTables();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            try {
                assertTickExprFailsInEveryContext(
                        "[$now@+00:00]T[25:00]",
                        "Invalid date: 2024-01-02T25:00",
                        "[$now]T[25:00]",
                        "Invalid date: 2024-01-02T25:00"
                );
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPointInTimeWithMalformedTimeFailsOnEveryTimestampType() throws Exception {
        // A range between two points in time with a time part that does not parse fails the query on
        // a designated nanosecond timestamp, a nullable timestamp, and a DATE, which IN compares as a
        // microsecond timestamp: as a literal that SQL parses on every evaluation when the query
        // compiles, and as a bind variable and a value of a row when it runs. The literal, the bind
        // variable and the value of a row selected the rows of the range.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tn (ts TIMESTAMP_NS, ts2 TIMESTAMP, d DATE, s STRING, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tn VALUES
                    ('2024-01-02T09:30:00.000000000Z', '2024-01-02T09:30:00.000000Z', '2024-01-02T09:30:00.000Z', '[$now - 1h..$now]T[25:00]', '[$now - 1h..$now]T[25:00]'),
                    ('2024-01-02T10:30:00.000000000Z', '2024-01-02T10:30:00.000000Z', '2024-01-02T10:30:00.000Z', '[$now - 1h..$now]T[25:00]', '[$now - 1h..$now]T[25:00]'),
                    ('2024-01-02T11:00:00.000000000Z', NULL, NULL, '[$now - 1h..$now]T[25:00]', '[$now - 1h..$now]T[25:00]')
                    """);
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            try {
                // 09:00 to 10:00 holds the row at 09:30, and not the NULL
                for (String[] column : new String[][]{
                        {"ts", "1\t2024-01-02T09:30:00.000000000Z\t2024-01-02T09:30:00.000000000Z"},
                        {"ts2", "1\t2024-01-02T09:30:00.000000Z\t2024-01-02T09:30:00.000000Z"},
                        {"d", "1\t2024-01-02T09:30:00.000Z\t2024-01-02T09:30:00.000Z"}
                }) {
                    final String query = "SELECT count(), min(" + column[0] + "), max(" + column[0] + ") FROM tn WHERE " + column[0] + " IN ";
                    final String literal = query + "'[$now - 1h..$now@+00:00]T[25:00]'";
                    assertExceptionNoLeakCheck(literal, literal.indexOf('\''), "Invalid date: 2024-01-02T25:00");
                    assertQuery(query + "'[$now - 1h..$now@+00:00]T[09:00]'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\tmin\tmax\n" + column[1] + "\n");
                    for (boolean isVarchar : new boolean[]{false, true}) {
                        setTickExprBindVariable("[$now - 1h..$now]T[25:00]", isVarchar);
                        assertExceptionNoLeakCheck(query + "$1", query.length(), "Invalid date: 2024-01-02T25:00");
                        setTickExprBindVariable("[$now - 1h..$now]T[09:00]", isVarchar);
                        assertQuery(query + "$1")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\tmin\tmax\n" + column[1] + "\n");
                    }
                    bindVariableService.clear();
                }
                for (String column : new String[]{"s", "vc"}) {
                    final String sql = "SELECT count() FROM tn WHERE ts IN " + column;
                    assertExceptionNoLeakCheck(sql, sql.lastIndexOf(' ') + 1, "Invalid date: 2024-01-02T25:00");
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPointInTimeWithMalformedTimeFailsWhenQueryCompiles() throws Exception {
        // An element that keeps its own time ignores the time part of the list, but a time part that
        // does not parse fails a literal as the query compiles, whether SQL parses the literal on
        // every evaluation or the IR represents it, and a bind variable as the query runs, with the
        // error of the parser. The literal that SQL parses on every evaluation, and the bind
        // variable, selected the rows of the element. A prepared query fails on the run that binds
        // such a time part, and keeps working on the runs before and after it.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts,
                               timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts2
                        FROM long_sequence(96)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                // 09:00 to 10:00
                final String range = "2\t2024-01-02T09:00:00.000000Z\t2024-01-02T10:00:00.000000Z";
                for (String[] tickExpr : new String[][]{
                        // SQL parses these on every evaluation
                        {"[$now@+00:00]T[25:00]", "Invalid date: 2024-01-02T25:00"},
                        {"[$now]T[09..10]:99", "Invalid date: 2024-01-02T09:99"},
                        {"[$now - 1h..$now@+00:00]T25:00;1h", "Invalid date: 2024-01-02T25:00"},
                        {"[2024-01-02T09:00, $now]T[09:00,25:00]", "Invalid date: 2024-01-02T25:00"},
                        // the IR represents these, and fails on the time part with an error of its own
                        {"[$now]T[25:00]", "Invalid time in time list: 25:00"},
                        {"$now - 1h..$nowT25:00", "Invalid time override: 25:00"}
                }) {
                    for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(mode);
                        // the interval scan, NOT IN, an OR that the scan takes, another timestamp
                        // column, and a dateadd() of the designated timestamp, above it and below it
                        assertLiteralFailsWhenQueryCompiles(tickExpr[0], tickExpr[1]);
                    }
                }
                sqlExecutionContext.setJitMode(jitMode);
                for (String[] tickExpr : new String[][]{
                        {"[$now]T[25:00]", "Invalid date: 2024-01-02T25:00"},
                        {"$nowT09:99", "Invalid date: 2024-01-02T09:99"},
                        {"[$now - 1h..$now]T[25:00]@+02:00;1h", "Invalid date: 2024-01-02T25:00"},
                        {"$now - 1h..$nowT[0900,1430]", "Military time format not supported in bracket expansion. Use colons: [09:00,14:30] instead of [0900,1430]"},
                        {"[2024-01-02T09:00, $now]T25:00", "Invalid date: 2024-01-02T25:00"}
                }) {
                    for (boolean isVarchar : new boolean[]{false, true}) {
                        setTickExprBindVariable(tickExpr[0], isVarchar);
                        for (String sql : new String[]{
                                "SELECT count() FROM t WHERE ts IN $1",
                                "SELECT count() FROM t WHERE ts NOT IN $1",
                                "SELECT count() FROM t WHERE ts IN $1 OR ts > '2030-01-01'",
                                "SELECT count() FROM t WHERE ts2 IN $1",
                                "SELECT count() FROM t WHERE dateadd('h', 1, ts) IN $1"
                        }) {
                            assertExceptionNoLeakCheck(sql, sql.indexOf("$1"), tickExpr[1]);
                        }
                    }
                    bindVariableService.clear();
                }
                // a time part that parses leaves the range as it is
                assertTickExprBindVariableMatches("[$now - 1h..$now]T[09:00,14:30]", range);
                assertTickExprMatches("[$now - 1h..$now@+00:00]T[09..10]:30", range);
                final String prepared = "SELECT count(), min(ts), max(ts) FROM t WHERE ts IN $1";
                bindVariableService.clear();
                bindVariableService.setStr(0, "[$now - 1h..$now]T10:00");
                try (RecordCursorFactory factory = select(prepared)) {
                    assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns("count\tmin\tmax\n" + range + "\n");
                    bindVariableService.setStr(0, "[$now - 1h..$now]T25:00");
                    try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("the run with [$now - 1h..$now]T25:00 should fail");
                    } catch (SqlException | CairoException e) {
                        TestUtils.assertEquals("Invalid date: 2024-01-02T25:00", e.getFlyweightMessage());
                        Assert.assertEquals(prepared.indexOf("$1"), e.getPosition());
                    }
                    bindVariableService.setStr(0, "[$now - 1h..$now]T10:00");
                    assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns("count\tmin\tmax\n" + range + "\n");
                }
                bindVariableService.clear();
                assertIntrinsicRows("ts IN '$now - 1h..$now'", range);
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(jitMode);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPointInTimeWithMalformedTimeInRowFailsWithParallelFilterOnAndOff() throws Exception {
        // A value of a row, a range between two points in time with a time part that does not parse,
        // fails the query at the column, whether the filter runs in parallel, on a copy of the
        // function for each worker, or on the thread of the query. The row sits in the last of
        // four partitions, and also in a single-partition table where SlotGatedWorkStealingStrategy
        // holds the owner until a worker takes the sole frame. The table keeps answering after the
        // query fails.
        assertMalformedRowTickExprFailsWithParallelFilterOnAndOff(
                "[$now - 1h..$now]T[09:00]",
                "[$now - 1h..$now]T[25:00]",
                "Invalid date: 2024-01-02T25:00"
        );
    }

    @Test
    public void testPointInTimeWithBracketedDateAndIgnoredTimeSuffix() throws Exception {
        // Bracketed static dates with their own time must not expand the Cartesian product with an
        // ignored list-level time suffix or combine their bracket depths inside validateTimeSuffix().
        assertMemoryLeak(() -> {
            final String expr336 = "[2024-[01..12]-[01..28]T09:00]T[00..03]:00:00";
            final String expr31 = "[2024-01-[01..31]T09:00]T[00..00]:[00..33]:00";
            final String expr1d = "[[2020..2023]-[01..12]-[01..28]T09:00]T10:00;1d";
            final String exprDepth8 = "[2024-01-[01]T09:00]T[09]:[00]:[00].[0][0][0][0][0]";
            final String exprDepth9 = "[2024-01-[01]T09:00]T[09]:[00]:[00].[0][0][0][0][0][0]";
            final String exprWeekend = "[2024-[01..12]-[01..28]T09:30, $today..$today + 0bd]T[09:30,11:00,14:00,16:00]";

            execute("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP, s336 STRING, vc336 VARCHAR, s31 STRING, vc31 VARCHAR, s1d STRING, s8 STRING, sw STRING) TIMESTAMP(ts) PARTITION BY YEAR");
            execute("CREATE TABLE tn (ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY YEAR");
            execute("INSERT INTO t VALUES ('2020-01-15T12:00:00.000000Z', '2020-01-15T12:00:00.000000Z', '" + expr336 + "', '" + expr336 + "', '" + expr31 + "', '" + expr31 + "', '" + expr1d + "', '" + exprDepth8 + "', '" + exprWeekend + "')");
            execute("INSERT INTO t VALUES ('2023-12-28T12:00:00.000000Z', '2023-12-28T12:00:00.000000Z', '" + expr336 + "', '" + expr336 + "', '" + expr31 + "', '" + expr31 + "', '" + expr1d + "', '" + exprDepth8 + "', '" + exprWeekend + "')");
            for (int m = 1; m <= 12; m++) {
                final int maxDay = m == 1 ? 31 : 28;
                for (int d = 1; d <= maxDay; d++) {
                    final String ts0900 = String.format("2024-%02d-%02dT09:00:00.000000Z", m, d);
                    execute("INSERT INTO t VALUES ('" + ts0900 + "', '" + ts0900 + "', '" + expr336 + "', '" + expr336 + "', '" + expr31 + "', '" + expr31 + "', '" + expr1d + "', '" + exprDepth8 + "', '" + exprWeekend + "')");
                    execute("INSERT INTO tn VALUES ('" + String.format("2024-%02d-%02dT09:00:00.000000000Z", m, d) + "')");
                    if (d <= 28) {
                        final String ts0930 = String.format("2024-%02d-%02dT09:30:00.000000Z", m, d);
                        execute("INSERT INTO t VALUES ('" + ts0930 + "', '" + ts0930 + "', '" + expr336 + "', '" + expr336 + "', '" + expr31 + "', '" + expr31 + "', '" + expr1d + "', '" + exprDepth8 + "', '" + exprWeekend + "')");
                    }
                }
            }
            for (String slot : new String[]{"09:30", "11:00", "14:00", "16:00"}) {
                final String ts = "2025-01-06T" + slot + ":00.000000Z";
                execute("INSERT INTO t VALUES ('" + ts + "', '" + ts + "', '" + expr336 + "', '" + expr336 + "', '" + expr31 + "', '" + expr31 + "', '" + expr1d + "', '" + exprDepth8 + "', '" + exprWeekend + "')");
            }

            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                // Static Cartesian-product triggers: literal (with SQL plan), bind STRING/VARCHAR, row STRING/VARCHAR, non-designated ts2, TIMESTAMP_NS
                assertQuery("SELECT count() FROM t WHERE ts IN '" + expr336 + "'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining(
                                "Interval forward scan on: t",
                                "(\"2024-01-01T09:00:00.000000Z\",\"2024-01-01T09:00:59.999999Z\")",
                                "(\"2024-12-28T09:00:00.000000Z\",\"2024-12-28T09:00:59.999999Z\")"
                        )
                        .returns("count\n336\n");
                assertQuery("SELECT count() FROM tn WHERE ts IN '" + expr336 + "'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining(
                                "Interval forward scan on: tn",
                                "(\"2024-01-01T09:00:00.000000000Z\",\"2024-01-01T09:00:59.999999999Z\")",
                                "(\"2024-12-28T09:00:00.000000000Z\",\"2024-12-28T09:00:59.999999999Z\")"
                        )
                        .returns("count\n336\n");
                assertQuery("SELECT count() FROM t WHERE ts2 IN '" + expr336 + "'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n336\n");
                for (boolean isVarchar : new boolean[]{false, true}) {
                    setTickExprBindVariable(expr336, isVarchar);
                    assertQuery("SELECT count() FROM t WHERE ts IN $1")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n336\n");
                }
                bindVariableService.clear();
                assertQuery("SELECT count() FROM t WHERE ts IN s336")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n336\n");
                assertQuery("SELECT count() FROM t WHERE ts IN vc336")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n336\n");

                assertQuery("SELECT count() FROM t WHERE ts IN '" + expr31 + "'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining(
                                "Interval forward scan on: t",
                                "(\"2024-01-01T09:00:00.000000Z\",\"2024-01-01T09:00:59.999999Z\")",
                                "(\"2024-01-31T09:00:00.000000Z\",\"2024-01-31T09:00:59.999999Z\")"
                        )
                        .returns("count\n31\n");
                for (boolean isVarchar : new boolean[]{false, true}) {
                    setTickExprBindVariable(expr31, isVarchar);
                    assertQuery("SELECT count() FROM t WHERE ts IN $1")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n31\n");
                }
                bindVariableService.clear();
                assertQuery("SELECT count() FROM t WHERE ts IN s31")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n31\n");
                assertQuery("SELECT count() FROM t WHERE ts IN vc31")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n31\n");

                // Unbracketed time suffix with ;1d duration: plan reflects merged multi-day intervals
                assertQuery("SELECT count() FROM t WHERE ts IN '" + expr1d + "'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining(
                                "Interval forward scan on: t",
                                "(\"2020-01-01T09:00:00.000000Z\",\"2020-01-29T08:59:59.999999Z\")",
                                "(\"2021-02-01T09:00:00.000000Z\",\"2021-03-29T08:59:59.999999Z\")",
                                "(\"2023-12-01T09:00:00.000000Z\",\"2023-12-29T08:59:59.999999Z\")"
                        )
                        .returns("count\n2\n");
                setTickExprBindVariable(expr1d, false);
                assertQuery("SELECT count() FROM t WHERE ts IN $1")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n2\n");
                bindVariableService.clear();
                assertQuery("SELECT count() FROM t WHERE ts IN s1d")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n2\n");

                // Exact SQL plan: bracketed date + 8 time brackets keeps only the element's 09:00 interval
                assertQuery("SELECT count() FROM t WHERE ts IN '" + exprDepth8 + "'")
                        .noLeakCheck()
                        .assertsPlan("""
                                Count
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: t
                                          intervals: [("2024-01-01T09:00:00.000000Z","2024-01-01T09:00:59.999999Z")]
                                """);
                assertQuery("SELECT count() FROM t WHERE ts IN '" + exprDepth8 + "'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n1\n");
                setTickExprBindVariable(exprDepth8, false);
                assertQuery("SELECT count() FROM t WHERE ts IN $1")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n1\n");
                bindVariableService.clear();
                assertQuery("SELECT count() FROM t WHERE ts IN s8")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n1\n");
                // 9 time brackets still fails the depth cap
                assertExceptionNoLeakCheck(
                        "SELECT count() FROM t WHERE ts IN '" + exprDepth9 + "'",
                        34,
                        "Too many bracket groups (max 8)"
                );

                // Exact SQL plans for deferred validation (Mon includes $today slots; Sat keeps only static 09:30 intervals)
                final long monday = MicrosFormatUtils.parseTimestamp("2025-01-06T12:00:00.000000Z");
                final String exprCompactWeekend = "[2024-01-[01..02]T09:30, $today..$today + 0bd]T[09:30,11:00,14:00,16:00]";
                setCurrentMicros(monday);
                assertQuery("SELECT count() FROM t WHERE ts IN '" + exprCompactWeekend + "'")
                        .noLeakCheck()
                        .assertsPlan("""
                                Count
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: t
                                          intervals: [("2024-01-01T09:30:00.000000Z","2024-01-01T09:30:59.999999Z"),("2024-01-02T09:30:00.000000Z","2024-01-02T09:30:59.999999Z"),("2025-01-06T09:30:00.000000Z","2025-01-06T09:30:59.999999Z"),("2025-01-06T11:00:00.000000Z","2025-01-06T11:00:59.999999Z"),("2025-01-06T14:00:00.000000Z","2025-01-06T14:00:59.999999Z"),("2025-01-06T16:00:00.000000Z","2025-01-06T16:00:59.999999Z")]
                                """);
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-04T12:00:00.000000Z"));
                assertQuery("SELECT count() FROM t WHERE ts IN '" + exprCompactWeekend + "'")
                        .noLeakCheck()
                        .assertsPlan("""
                                Count
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: t
                                          intervals: [("2024-01-01T09:30:00.000000Z","2024-01-01T09:30:59.999999Z"),("2024-01-02T09:30:00.000000Z","2024-01-02T09:30:59.999999Z")]
                                """);
                assertQuery("SELECT count() FROM t WHERE ts IN '" + exprWeekend + "'")
                        .noLeakCheck()
                        .assertsPlanNotContaining("2025-01-04", "11:00:00", "14:00:00", "16:00:00");
                assertQuery("SELECT count() FROM t WHERE ts IN '" + expr336 + "'")
                        .noLeakCheck()
                        .assertsPlanNotContaining("T00:00:00", "T01:00:00", "T02:00:00", "T03:00:00");

                // Deferred validation across weekday (Mon) and weekend (Sat/Sun), with SQL plans and JIT on/off
                setCurrentMicros(monday);
                assertQuery("SELECT count() FROM t WHERE ts IN '" + exprWeekend + "'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining(
                                "Interval forward scan on: t",
                                "(\"2024-01-01T09:30:00.000000Z\",\"2024-01-01T09:30:59.999999Z\")",
                                "(\"2025-01-06T09:30:00.000000Z\",\"2025-01-06T09:30:59.999999Z\")",
                                "(\"2025-01-06T16:00:00.000000Z\",\"2025-01-06T16:00:59.999999Z\")"
                        )
                        .returns("count\n340\n");

                for (String weekendTs : new String[]{"2025-01-04T12:00:00.000000Z", "2025-01-05T12:00:00.000000Z"}) {
                    setCurrentMicros(MicrosFormatUtils.parseTimestamp(weekendTs));
                    assertQuery("SELECT count() FROM t WHERE ts IN '" + exprWeekend + "'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining(
                                    "Interval forward scan on: t",
                                    "(\"2024-01-01T09:30:00.000000Z\",\"2024-01-01T09:30:59.999999Z\")",
                                    "(\"2024-12-28T09:30:00.000000Z\",\"2024-12-28T09:30:59.999999Z\")"
                            )
                            .returns("count\n336\n");
                    for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(mode);
                        assertQuery("SELECT count() FROM t WHERE ts IN '" + exprWeekend + "' OR ts > '2030-01-01'")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .withPlanContaining("Frame forward scan", "filter: (ts in [")
                                .returns("count\n336\n");
                    }
                    setTickExprBindVariable(exprWeekend, false);
                    assertQuery("SELECT count() FROM t WHERE ts IN $1")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n336\n");
                    bindVariableService.clear();
                    assertQuery("SELECT count() FROM t WHERE ts IN sw")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n336\n");
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(jitMode);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPointInTimeWithManyDistinctDatesValidatesTimeSuffixOnce() throws Exception {
        // Point-in-time date lists with many distinct or alternating dates under an ignored time
        // suffix must validate the suffix once per parse across SQL literals, bind variables, and
        // per-row EqTimestampStrFunction evaluations on both TIMESTAMP and TIMESTAMP_NS tables.
        assertMemoryLeak(() -> {
            final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
            final String suffix1020 = "T[00..16]:[00..59]:00";
            final StringBuilder distinct1000 = new StringBuilder("[");
            final LocalDate startDate = LocalDate.of(2024, 1, 1);
            for (int i = 0; i < 1_000; i++) {
                if (i > 0) {
                    distinct1000.append(',');
                }
                distinct1000.append(startDate.plusDays(i)).append("T09:00");
            }
            distinct1000.append(']').append(suffix1020);
            final String distinctExpr = distinct1000.toString();

            final StringBuilder alt2000 = new StringBuilder("[");
            for (int i = 0; i < 2_000; i++) {
                if (i > 0) {
                    alt2000.append(',');
                }
                alt2000.append((i & 1) == 0 ? "2024-01-01T09:00" : "2024-01-02T09:00");
            }
            alt2000.append(']').append(suffix1020);
            final String altExpr = alt2000.toString();

            try {
                for (String tsType : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                    execute("DROP TABLE IF EXISTS t_d10");
                    execute("CREATE TABLE t_d10 (ts " + tsType + ", expr STRING) TIMESTAMP(ts) PARTITION BY YEAR");
                    bindVariableService.clear();
                    bindVariableService.setStr(0, distinctExpr);
                    execute(
                            "INSERT INTO t_d10 SELECT timestamp_sequence('2024-01-01T09:00:00.000000Z', 86400000000L), $1 FROM long_sequence(50)"
                    );
                    bindVariableService.clear();

                    // 1. SQL literal (distinct 1,000 dates and alternating 2,000 elements)
                    long callsBefore = IntervalUtils.getTimeSuffixValidateCallCountForTesting();
                    try (RecordCursorFactory factory = select("SELECT count() FROM t_d10 WHERE ts IN '" + distinctExpr + "'");
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(50L, cursor.getRecord().getLong(0));
                    }
                    Assert.assertEquals(1L, IntervalUtils.getTimeSuffixValidateCallCountForTesting() - callsBefore);

                    callsBefore = IntervalUtils.getTimeSuffixValidateCallCountForTesting();
                    try (RecordCursorFactory factory = select("SELECT count() FROM t_d10 WHERE ts IN '" + altExpr + "'");
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(2L, cursor.getRecord().getLong(0));
                    }
                    Assert.assertEquals(1L, IntervalUtils.getTimeSuffixValidateCallCountForTesting() - callsBefore);

                    // 2. Bind variable open
                    bindVariableService.setStr(0, distinctExpr);
                    try (RecordCursorFactory factory = select("SELECT count() FROM t_d10 WHERE ts IN $1")) {
                        callsBefore = IntervalUtils.getTimeSuffixValidateCallCountForTesting();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(50L, cursor.getRecord().getLong(0));
                        }
                        Assert.assertEquals(1L, IntervalUtils.getTimeSuffixValidateCallCountForTesting() - callsBefore);
                    }
                    bindVariableService.clear();

                    // 3. Per-row EqTimestampStrFunction over 50 rows (1 validation per row, not 50,000)
                    try (RecordCursorFactory factory = select("SELECT count() FROM t_d10 WHERE ts IN expr")) {
                        callsBefore = IntervalUtils.getTimeSuffixValidateCallCountForTesting();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(50L, cursor.getRecord().getLong(0));
                        }
                        Assert.assertEquals(50L, IntervalUtils.getTimeSuffixValidateCallCountForTesting() - callsBefore);
                    }
                }
            } finally {
                bindVariableService.clear();
            }

            Assert.assertTrue(IntervalUtils.getTimeSuffixIntervalsCapacityForTesting() <= 4_096);
            Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
        });
    }

    @Test
    public void testPointInTimeWithOverLimitTimePartFailsFast() throws Exception {
        // Point-in-time elements must enforce the interval cap on their ignored time suffix so
        // disjoint numeric-bracket and large time-list suffixes reject immediately at compile/eval
        // time instead of hanging or retaining megabytes in tlTimeSuffixIntervals.
        assertMemoryLeak(() -> {
            createContextTables();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            try {
                final String limitError = "Bracket expansion produces too many intervals (max 1024)";
                for (String expr : new String[]{
                        "$nowT[00..23,99]:[00..59]:[00..59].[8,6,4,2,0]",
                        "$nowT[00..23]:[00..59]:[00..59].[0..9][0,2,4,6,8]",
                        "[$now]T[00..23]:[00..59]:[00..59].[8,6,4,2,0]",
                        "[2024-01-01T10:00]T[00..23]:[00..59]:[00..59].[8,6,4,2,0]"
                }) {
                    final String sql = "SELECT 0::TIMESTAMP IN '" + expr + "'";
                    assertExceptionNoLeakCheck(sql, sql.indexOf('\''), limitError);
                    Assert.assertTrue(expr, IntervalUtils.getTimeSuffixIntervalsCapacityForTesting() <= 4_096);
                }

                assertTickExprFailsInEveryContext(
                        "$nowT[00..23]:[00..59]:[00..59].[8,6,4,2,0]",
                        limitError,
                        "[$now]T[00..23]:[00..59]:[00..59].[8,6,4,2,0]",
                        limitError
                );
                Assert.assertTrue(IntervalUtils.getTimeSuffixIntervalsCapacityForTesting() <= 4_096);
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testCompileScratchCapacityBoundedSql() throws Exception {
        // End-to-end SQL compilation through designated (ts) and non-designated (ts2) columns must
        // release oversized tlCompileTmp and tlCompileStaticIntervals buffers on both SqlException
        // and valid parse-on-evaluation fallback exits.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY MONTH
                    """);
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-15T00:00:00.000000Z', '2024-01-15T00:00:00.000000Z'),
                    ('2024-01-15T00:30:00.000000Z', '2024-01-15T00:30:00.000000Z'),
                    ('2024-01-15T23:00:00.000000Z', '2024-01-15T23:00:00.000000Z')
                    """);
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-02-10T10:00:00.000000Z"));
            try {
                final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
                final String limitError = "Bracket expansion produces too many intervals (max 1024)";

                final StringBuilder disjoint = new StringBuilder("[$today, 2024-01T[");
                for (int i = 0; i < 4_500; i++) {
                    if (i > 0) {
                        disjoint.append(',');
                    }
                    final int sec = i * 2;
                    disjoint.append(String.format("%02d:%02d:%02d", sec / 3_600, (sec / 60) % 60, sec % 60));
                }
                disjoint.append("]]");
                for (String col : new String[]{"ts", "ts2"}) {
                    final String errSql = "SELECT count() FROM t WHERE " + col + " IN '" + disjoint + "'";
                    assertExceptionNoLeakCheck(errSql, errSql.indexOf('\''), limitError);
                    Assert.assertTrue(col, IntervalUtils.getCompileTmpCapacityForTesting() <= 4_096);
                    Assert.assertTrue(col, IntervalUtils.getCompileStaticIntervalsCapacityForTesting() <= 4_096);
                }

                final StringBuilder collapsingSeg = new StringBuilder("2024-01T[");
                for (int i = 0; i < 4_500; i++) {
                    if (i > 0) {
                        collapsingSeg.append(',');
                    }
                    final int slot = i < 20 ? i : 0;
                    collapsingSeg.append(String.format("%02d:%02d", slot / 2, (slot % 2) * 30));
                }
                collapsingSeg.append(']');
                final String seg = collapsingSeg.toString();
                final String fallbackLiteral = "[" + seg + ", $today..$today+1d, " + seg + "]";
                for (String col : new String[]{"ts", "ts2"}) {
                    assertQuery("SELECT count() FROM t WHERE " + col + " IN '" + fallbackLiteral + "'")
                            .noLeakCheck()
                            .expectSize()
                            .noRandomAccess()
                            .returns("count\n2\n");
                    Assert.assertTrue(col, IntervalUtils.getCompileTmpCapacityForTesting() <= 4_096);
                    Assert.assertTrue(col, IntervalUtils.getCompileStaticIntervalsCapacityForTesting() <= 4_096);
                }

                Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testEmptyDayLevelRangeCalendarAndOverflowSql() throws Exception {
        // End-to-end SQL parity across designated timestamp (ts), non-designated timestamp (ts2),
        // literals, STRING/VARCHAR bind variables, JIT on/off, TIMESTAMP and TIMESTAMP_NS for
        // weekend-empty business-day ranges with tick calendars and overflowing durations.
        useTickCalendar();
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2025-01-24T00:00:00.000000Z', 3_600_000_000L) ts,
                               timestamp_sequence('2025-01-24T00:00:00.000000Z', 3_600_000_000L) ts2
                        FROM long_sequence(120)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    CREATE TABLE tn AS (
                        SELECT timestamp_sequence('2025-01-24T00:00:00.000000Z', 3_600_000_000L)::TIMESTAMP_NS ts,
                               timestamp_sequence('2025-01-24T00:00:00.000000Z', 3_600_000_000L)::TIMESTAMP_NS ts2
                        FROM long_sequence(120)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final long saturday = MicrosFormatUtils.parseTimestamp("2025-01-25T12:00:00.000000Z");
            final long monday = MicrosFormatUtils.parseTimestamp("2025-01-27T12:00:00.000000Z");
            final String microOverflow = "Date expression timestamp is outside valid TIMESTAMP range [-290308-12-21T19:59:05.224193Z, 294247-01-10T04:00:54.775807Z]";
            final String nanoOverflow = "Date expression timestamp is outside valid TIMESTAMP_NS range [1677-09-21T00:12:43.145224193Z, 2262-04-11T23:47:16.854775807Z]";
            final String limitError = "Bracket expansion produces too many intervals (max 1024)";
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                final String[][] microCases = {
                        {"[$today..$today + 0bd];1000000y", microOverflow},
                        {"[$today..$today + 0bd]T10:00;1000000y", microOverflow},
                        {"[$today..$today + 0bd]#XNYS;1x", "Invalid duration unit: x"},
                        {"[$today..$today + 0bd]#XNYS;1h;bad;1", "Expected number before unit ';'"},
                        {"[$today..$today + 0bd#XNYS]T[00..23]:[00..59]:00;1h", limitError},
                        {"[2025-01-27, $today..$today + 0bd#XNYS]T[00..23]:[00..59]:00;1h", limitError}
                };
                for (long clock : new long[]{saturday, monday}) {
                    setCurrentMicros(clock);
                    for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(mode);
                        for (String[] c : microCases) {
                            for (String col : new String[]{"ts", "ts2"}) {
                                final String litSql = "SELECT count() FROM t WHERE " + col + " IN '" + c[0] + "'";
                                assertExceptionNoLeakCheck(litSql, litSql.indexOf('\''), c[1]);
                                for (boolean isVarchar : new boolean[]{false, true}) {
                                    setTickExprBindVariable(c[0], isVarchar);
                                    final String bindSql = "SELECT count() FROM t WHERE " + col + " IN $1";
                                    assertExceptionNoLeakCheck(bindSql, bindSql.indexOf("$1"), c[1]);
                                }
                                bindVariableService.clear();
                            }
                        }
                    }
                    // TIMESTAMP_NS overflow parity (literal and bind variable)
                    for (String expr : new String[]{"[$today..$today + 0bd];1000y", "[$today..$today + 0bd]T10:00;1000y"}) {
                        for (String col : new String[]{"ts", "ts2"}) {
                            final String litSql = "SELECT count() FROM tn WHERE " + col + " IN '" + expr + "'";
                            assertExceptionNoLeakCheck(litSql, litSql.indexOf('\''), nanoOverflow);
                            setTickExprBindVariable(expr, false);
                            final String bindSql = "SELECT count() FROM tn WHERE " + col + " IN $1";
                            assertExceptionNoLeakCheck(bindSql, bindSql.indexOf("$1"), nanoOverflow);
                            bindVariableService.clear();
                        }
                    }
                }

                // Prepared query re-execution: valid bind on Saturday -> failing bind -> valid bind on Monday
                final String prepared = "SELECT count() FROM t WHERE ts2 IN $1";
                setCurrentMicros(saturday);
                bindVariableService.clear();
                bindVariableService.setStr(0, "[$today..$today + 0bd]#XNYS;1h");
                try (RecordCursorFactory factory = select(prepared)) {
                    assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns("count\n0\n");
                    bindVariableService.setStr(0, "[$today..$today + 0bd]#XNYS;1x");
                    try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("should fail on invalid duration unit");
                    } catch (SqlException e) {
                        TestUtils.assertEquals("Invalid duration unit: x", e.getFlyweightMessage());
                        Assert.assertEquals(prepared.indexOf("$1"), e.getPosition());
                    }
                    setCurrentMicros(monday);
                    bindVariableService.setStr(0, "[$today..$today + 0bd]#XNYS;1h");
                    // XNYS Monday session 14:30..20:59:59.999999 + 1h = 14:30..21:59:59.999999 -> 15:00..21:00 (7 hourly rows)
                    assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns("count\n7\n");
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(jitMode);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testEmptyDayLevelRangeMixedDurationOverflowParity() throws Exception {
        // End-to-end SQL parity between literals and STRING/VARCHAR bind variables across
        // designated (ts) and non-designated (ts2) columns, IN and NOT IN, JIT on and off, and
        // both TIMESTAMP and TIMESTAMP_NS when point-in-time ranges, sub-day $now variables, or
        // day-filtered static dates share a list with a weekend-empty 0bd range near timestamp limits.
        useTickCalendar();
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR
                    """);
            execute("""
                    INSERT INTO t VALUES
                        ('2025-12-06T12:00:00.000000Z', '2025-12-06T12:00:00.000000Z'),
                        ('2026-01-01T00:00:00.000000Z', '2026-01-01T00:00:00.000000Z'),
                        ('2027-01-15T18:00:00.000000Z', '2027-01-15T18:00:00.000000Z')
                    """);
            execute("""
                    CREATE TABLE tn (ts TIMESTAMP_NS, ts2 TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY YEAR
                    """);
            execute("""
                    INSERT INTO tn VALUES
                        ('2025-12-06T12:00:00.000000000Z', '2025-12-06T12:00:00.000000000Z'),
                        ('2026-01-01T00:00:00.000000000Z', '2026-01-01T00:00:00.000000000Z'),
                        ('2027-04-20T18:00:00.000000000Z', '2027-04-20T18:00:00.000000000Z'),
                        ('2261-04-04T12:00:00.000000000Z', '2261-04-04T12:00:00.000000000Z')
                    """);

            final long sun2026 = MicrosFormatUtils.parseTimestamp("2026-12-06T12:00:00.000000Z");
            final long sat2026Apr = MicrosFormatUtils.parseTimestamp("2026-04-04T12:00:00.000000Z");
            final long sat2026Apr11 = MicrosFormatUtils.parseTimestamp("2026-04-11T00:00:00.000001Z");
            final String microOverflow = "Date expression timestamp is outside valid TIMESTAMP range [-290308-12-21T19:59:05.224193Z, 294247-01-10T04:00:54.775807Z]";
            final String nanoOverflow = "Date expression timestamp is outside valid TIMESTAMP_NS range [1677-09-21T00:12:43.145224193Z, 2262-04-11T23:47:16.854775807Z]";
            final int jitMode = sqlExecutionContext.getJitMode();
            final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
            try {
                // Succeeding parity cases: {table, clock, expr, expectedInCount, expectedNotInCount}
                final Object[][] okCases = {
                        // TIMESTAMP_NS Case B (primary)
                        {"tn", sun2026, "[$now + 135d..$now + 136d, $today..$today + 0bd]T09:00:00;235y", 1, 3},
                        // TIMESTAMP_NS Case B (short duration)
                        {"tn", sat2026Apr, "[$now + 235y..$now + 235y, $today..$today + 0bd]T09:00:00;2y", 1, 3},
                        // TIMESTAMP_NS partial boundary day with no duration
                        {"tn", sat2026Apr11, "[$now + 236y..$now + 236y, $today..$today + 0bd]T23:59:00", 0, 4},
                        {"tn", sat2026Apr11, "[$now + 236y, $today..$today + 0bd]T23:59:00", 0, 4},
                        // TIMESTAMP_NS dropped static element under #mon
                        {"tn", sun2026, "[2025-12-06, $today..$today + 0bd]T09:00:00#mon;236y", 0, 4},
                        {"tn", sun2026, "[2025-12-06, $today..$today + 0bd]#mon;236y", 0, 4},
                        // TIMESTAMP (micros) Case B
                        {"t", sun2026, "[$now + 40d..$now + 41d, $today..$today + 0bd]T09:00:00;292220y", 1, 2},
                        // TIMESTAMP (micros) dropped static element under #mon
                        {"t", sun2026, "[2025-12-06, $today..$today + 0bd]T09:00:00#mon;292221y", 0, 3},
                        // Static element + empty 0bd range under tick calendar (no duration)
                        {"t", sun2026, "[2025-12-06, $today..$today + 0bd]#XNYS", 0, 3}
                };
                for (Object[] c : okCases) {
                    final String table = (String) c[0];
                    setCurrentMicros((Long) c[1]);
                    final String expr = (String) c[2];
                    final String expectedIn = "count\n" + c[3] + "\n";
                    final String expectedNotIn = "count\n" + c[4] + "\n";
                    for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(mode);
                        for (String col : new String[]{"ts", "ts2"}) {
                            for (boolean negated : new boolean[]{false, true}) {
                                final String op = negated ? " NOT IN " : " IN ";
                                final String expected = negated ? expectedNotIn : expectedIn;
                                assertQuery("SELECT count() FROM " + table + " WHERE " + col + op + "'" + expr + "'")
                                        .noLeakCheck()
                                        .expectSize()
                                        .noRandomAccess()
                                        .returns(expected);
                                for (boolean isVarchar : new boolean[]{false, true}) {
                                    setTickExprBindVariable(expr, isVarchar);
                                    assertQuery("SELECT count() FROM " + table + " WHERE " + col + op + "$1")
                                            .noLeakCheck()
                                            .expectSize()
                                            .noRandomAccess()
                                            .returns(expected);
                                }
                                bindVariableService.clear();
                            }
                        }
                    }
                }

                // Failing overflow parity cases: {table, clock, expr, expectedError}
                final Object[][] errCases = {
                        // TIMESTAMP_NS Case A
                        {"tn", sun2026, "[$now - 1y..$now - 1y, $today..$today + 0bd]T09:00:00;236y", nanoOverflow},
                        // TIMESTAMP_NS active sub-day $now + empty 0bd + T...;dur (both orders)
                        {"tn", sun2026, "[$today..$today + 0bd, $now - 1y]T09:00:00;236y", nanoOverflow},
                        {"tn", sat2026Apr11, "[$now, $today..$today + 0bd]T23:59:00;236y", nanoOverflow},
                        // TIMESTAMP (micros) Case A and active $now
                        {"t", sun2026, "[$now - 1y..$now - 1y, $today..$today + 0bd]T09:00:00;292221y", microOverflow},
                        {"t", sun2026, "[$today..$today + 0bd, $now - 1y]T09:00:00;292221y", microOverflow}
                };
                for (Object[] c : errCases) {
                    final String table = (String) c[0];
                    setCurrentMicros((Long) c[1]);
                    final String expr = (String) c[2];
                    final String expectedError = (String) c[3];
                    for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(mode);
                        for (String col : new String[]{"ts", "ts2"}) {
                            for (boolean negated : new boolean[]{false, true}) {
                                final String op = negated ? " NOT IN " : " IN ";
                                final String litSql = "SELECT count() FROM " + table + " WHERE " + col + op + "'" + expr + "'";
                                assertExceptionNoLeakCheck(litSql, litSql.indexOf('\''), expectedError);
                                for (boolean isVarchar : new boolean[]{false, true}) {
                                    setTickExprBindVariable(expr, isVarchar);
                                    final String bindSql = "SELECT count() FROM " + table + " WHERE " + col + op + "$1";
                                    assertExceptionNoLeakCheck(bindSql, bindSql.indexOf("$1"), expectedError);
                                }
                                bindVariableService.clear();
                            }
                        }
                    }
                }

                // Prepared query re-execution: Case B succeeds -> Case A fails cleanly -> Case B succeeds again
                setCurrentMicros(sun2026);
                final String prepared = "SELECT count() FROM tn WHERE ts IN $1";
                final String caseB = "[$now + 135d..$now + 136d, $today..$today + 0bd]T09:00:00;235y";
                final String caseA = "[$now - 1y..$now - 1y, $today..$today + 0bd]T09:00:00;236y";
                bindVariableService.clear();
                bindVariableService.setStr(0, caseB);
                try (RecordCursorFactory factory = select(prepared)) {
                    assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns("count\n1\n");
                    bindVariableService.setStr(0, caseA);
                    try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("Case A should overflow on fallback day");
                    } catch (SqlException e) {
                        TestUtils.assertEquals(nanoOverflow, e.getFlyweightMessage());
                        Assert.assertEquals(prepared.indexOf("$1"), e.getPosition());
                    }
                    bindVariableService.setStr(0, caseB);
                    assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns("count\n1\n");
                }

                Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(jitMode);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testEmptyDayLevelRangeTimeAndDurationValidation() throws Exception {
        // Zero-day weekend business-day ranges and reversed day-level ranges must reject malformed
        // time/duration suffixes and >1,024 disjoint slots at compile time for literals (and at
        // evaluation time for bind variables on weekend 0bd ranges) across every SQL context.
        assertMemoryLeak(() -> {
            createContextTables();
            final long saturday = MicrosFormatUtils.parseTimestamp("2024-01-06T12:00:00.000000Z");
            final long earlyMorning = MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z");
            final String limitError = "Bracket expansion produces too many intervals (max 1024)";
            final StringBuilder disjoint1100 = new StringBuilder("T[");
            for (int i = 0; i < 1_100; i++) {
                if (i > 0) {
                    disjoint1100.append(',');
                }
                final int sec = i * 2;
                disjoint1100.append(String.format("%02d:%02d:%02d", sec / 3600, (sec / 60) % 60, sec % 60));
            }
            disjoint1100.append(']');

            try {
                setCurrentMicros(saturday);
                final String[][] weekendCases = {
                        {"$today..$today + 0bd;1h;bad;1", "Period not a number"},
                        {"[$today..$today + 0bd]T[09:00@InvalidTz,10:00]", "invalid timezone: InvalidTz"},
                        {"$today..$today + 0bdT[00..23]:[00..59]:00", limitError},
                        {"$today..$today + 0bd" + disjoint1100, limitError}
                };
                for (String[] c : weekendCases) {
                    assertTickExprFailsInEveryContext(c[0], c[1], c[0], c[1]);
                    Assert.assertTrue(c[0], IntervalUtils.getTimeSuffixIntervalsCapacityForTesting() <= 4_096);
                }

                // Reversed mixed ranges at 03:00 fail at compile time on literals (where
                // validate() omits TICK_CHECK_RANGE_ORDER), and on range order for bind variables.
                setCurrentMicros(earlyMorning);
                final String[][] reversedCases = {
                        {"[$today..$now - 6h]T[99:99@UTC]", "Invalid date: 2024-01-02T99:99"},
                        {"[$today..$now - 6h]T[09:00@InvalidTz,10:00]", "invalid timezone: InvalidTz"},
                        {"$today..$now - 6h;1H", "Invalid duration unit: H"},
                        {"$today..$now - 6h" + disjoint1100, limitError}
                };
                for (String[] c : reversedCases) {
                    final String sql = "SELECT count() FROM t WHERE ts IN '" + c[0] + "'";
                    assertExceptionNoLeakCheck(sql, sql.indexOf('\''), c[1]);
                    final String sql2 = "SELECT 0::TIMESTAMP IN '" + c[0] + "'";
                    assertExceptionNoLeakCheck(sql2, sql2.indexOf('\''), c[1]);
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testRowValueDateVariableResolvesAgainstQueryClock() throws Exception {
        // a date variable in a value of a row resolves against the time the query started, as one in
        // a literal does, even when the clock moves on to the next day while the query runs
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts, '$today' s, '$today'::varchar vc
                        FROM long_sequence(96)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T23:30:00.000000Z"));
            try {
                currentMicros = MicrosFormatUtils.parseTimestamp("2024-01-03T00:30:00.000000Z");
                assertIntrinsicRows("ts IN s", "24\t2024-01-02T00:00:00.000000Z\t2024-01-02T23:00:00.000000Z");
                assertIntrinsicRows("ts IN vc", "24\t2024-01-02T00:00:00.000000Z\t2024-01-02T23:00:00.000000Z");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testStatementCompiledAtStaleNowRunsInEveryContext() throws Exception {
        // A PostgreSQL Parse compiles a statement at the "now" of the last statement that the
        // connection ran, or at 1970-01-01 if it ran none, and the Execute that runs the statement
        // sets "now" first. At such a "now" the range from 09:30 to "now" starts after it ends, and
        // the JIT compiler evaluates it there, as it opens the interval scan of a filter. The
        // statement compiles all the same wherever the query holds the range, and at 12:00 it
        // returns the rows of the same query over the range without date variables. Run at 03:00,
        // the same statement fails on the range.
        final int jitMode = sqlExecutionContext.getJitMode();
        final boolean isParallelHorizonJoinEnabled = sqlExecutionContext.isParallelHorizonJoinEnabled();
        final boolean isParallelWindowJoinEnabled = sqlExecutionContext.isParallelWindowJoinEnabled();
        assertMemoryLeak(() -> {
            createContextTables();
            final String tickExpr = "$today + 570m..$now";
            final String reference = "BETWEEN '2024-01-02T09:30:00.000000Z' AND '2024-01-02T12:00:00.000000Z'";
            try {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                // the parallel HORIZON JOIN and WINDOW JOIN bind the filters they take when they
                // read their first row, and the serial ones when they open
                for (boolean isParallel : new boolean[]{true, false}) {
                    sqlExecutionContext.setParallelHorizonJoinEnabled(isParallel);
                    sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                    // ? stands for the tick expression, which the filter s = 'a' comes with
                    for (String query : new String[]{
                            "WITH c AS (SELECT * FROM t WHERE ts IN ? AND s = 'a') SELECT count() FROM c",
                            "SELECT count() FROM (SELECT * FROM t WHERE ts IN ? AND s = 'a')",
                            "SELECT count() FROM (SELECT * FROM t WHERE ts IN ? AND s = 'a') a JOIN t b ON a.s = b.s",
                            "SELECT count() FROM t a JOIN (SELECT * FROM t WHERE ts IN ? AND s = 'a') b ON a.s = b.s",
                            "SELECT count() FROM (SELECT * FROM t WHERE ts IN ? AND s = 'a') a LEFT JOIN t b ON a.s = b.s",
                            "SELECT count() FROM t a LEFT JOIN (SELECT * FROM t WHERE ts IN ? AND s = 'a') b ON a.s = b.s",
                            "SELECT count() FROM (SELECT * FROM t WHERE ts IN ? AND s = 'a') a RIGHT JOIN t b ON a.s = b.s",
                            "SELECT count() FROM t a RIGHT JOIN (SELECT * FROM t WHERE ts IN ? AND s = 'a') b ON a.s = b.s",
                            "SELECT count() FROM (SELECT * FROM t WHERE ts IN ? AND s = 'a') a FULL OUTER JOIN t b ON a.s = b.s",
                            "SELECT count() FROM t a FULL OUTER JOIN (SELECT * FROM t WHERE ts IN ? AND s = 'a') b ON a.s = b.s",
                            "SELECT count() FROM (SELECT * FROM t WHERE ts IN ? AND s = 'a') a ASOF JOIN t b",
                            "SELECT count() FROM t a ASOF JOIN (SELECT * FROM t WHERE ts IN ? AND s = 'a') b",
                            "SELECT count() FROM (SELECT * FROM t WHERE ts IN ? AND s = 'a') a LT JOIN t b",
                            "SELECT count() FROM t a LT JOIN (SELECT * FROM t WHERE ts IN ? AND s = 'a') b",
                            "SELECT count() FROM (SELECT * FROM t WHERE ts IN ? AND s = 'a') a SPLICE JOIN t b",
                            "SELECT count() FROM t a SPLICE JOIN (SELECT * FROM t WHERE ts IN ? AND s = 'a') b",
                            "SELECT count() FROM (SELECT * FROM t WHERE ts IN ? AND s = 'a') a CROSS JOIN t b",
                            "SELECT count() FROM t a CROSS JOIN (SELECT * FROM t WHERE ts IN ? AND s = 'a') b",
                            "SELECT a.ts, count() c FROM (SELECT * FROM t WHERE ts IN ? AND s = 'a') a WINDOW JOIN t b ON (a.s = b.s) RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING",
                            // the right side of a WINDOW JOIN takes an interval scan, but no filter
                            "SELECT a.ts, count() c FROM t a WINDOW JOIN (SELECT * FROM t WHERE ts IN ?) b ON (a.s = b.s) RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING",
                            "SELECT a.ts, count() c FROM t a WINDOW JOIN t b ON (a.s = b.s AND (b.ts IN ? OR b.s = 'z')) RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING",
                            "SELECT count() c FROM (SELECT * FROM t WHERE ts IN ? AND s = 'a') a HORIZON JOIN t b ON (a.s = b.s) RANGE FROM 0s TO 0s STEP 1s AS h",
                            "SELECT count() c, max(b.ts) m FROM t a HORIZON JOIN (SELECT * FROM t WHERE ts IN ? AND s = 'a') b ON (a.s = b.s) RANGE FROM 0s TO 0s STEP 1s AS h",
                            "SELECT ts FROM t WHERE ts IN ? AND s = 'a' UNION SELECT ts FROM t",
                            "SELECT ts FROM t UNION SELECT ts FROM t WHERE ts IN ? AND s = 'a'",
                            "SELECT ts FROM t WHERE ts IN ? AND s = 'a' EXCEPT SELECT ts FROM t",
                            "SELECT ts FROM t EXCEPT SELECT ts FROM t WHERE ts IN ? AND s = 'a'",
                            "SELECT ts FROM t WHERE ts IN ? AND s = 'a' INTERSECT SELECT ts FROM t",
                            "SELECT ts FROM t INTERSECT SELECT ts FROM t WHERE ts IN ? AND s = 'a'",
                            "SELECT s, count() FROM t WHERE ts IN ? AND s = 'a' GROUP BY s",
                            "SELECT * FROM t WHERE ts IN ? AND s = 'a' LATEST ON ts PARTITION BY s",
                            "SELECT ts, count() FROM t WHERE ts IN ? AND s = 'a' SAMPLE BY 1h",
                            "SELECT ts, row_number() OVER (PARTITION BY s ORDER BY ts) FROM t WHERE ts IN ? AND s = 'a'",
                            "SELECT * FROM t WHERE ts IN ? AND s = 'a' ORDER BY ts LIMIT -1",
                            // a symbol without an index, and one with an index
                            "SELECT count() FROM t WHERE s = 'a' AND ts IN ?",
                            "SELECT count() FROM ti WHERE s = 'a' AND ts IN ?"
                    }) {
                        final String referenceSql = query.replace("IN ?", reference);
                        // a connection that ran no statement, one that ran its last at 03:00, and one
                        // that ran it just before the range starts
                        for (String compileNow : new String[]{"1970-01-01T00:00:00.000000Z", "2024-01-02T03:00:00.000000Z", "2024-01-02T09:29:59.999999Z"}) {
                            // the literal, and a bind variable of STRING and of VARCHAR type
                            for (int holder = 0; holder < 3; holder++) {
                                final String sql;
                                final int position;
                                if (holder == 0) {
                                    bindVariableService.clear();
                                    sql = query.replace("?", "'" + tickExpr + "'");
                                    position = sql.indexOf('\'' + tickExpr);
                                } else {
                                    setTickExprBindVariable(tickExpr, holder == 2);
                                    sql = query.replace("?", "$1");
                                    // the parallel WINDOW JOIN binds its join filter as it reads its
                                    // first row, and the error that a bind variable raises there
                                    // carries no position
                                    position = isParallel && query.contains("b.ts IN ?") ? -1 : sql.indexOf("$1");
                                }
                                // the context keeps the stale "now", and the clock says 12:00
                                setCurrentMicros(MicrosFormatUtils.parseTimestamp(compileNow));
                                currentMicros = NOW_1200;
                                try (RecordCursorFactory factory = select(sql)) {
                                    sqlExecutionContext.initNow();
                                    try (RecordCursorFactory referenceFactory = select(referenceSql)) {
                                        assertSameRows(referenceFactory, factory, sql + " compiled at " + compileNow);
                                    }
                                    setCurrentMicros(NOW_0300);
                                    assertRunFails(factory, sql, position, RANGE_ORDER_ERROR);
                                }
                            }
                        }
                    }
                }
                bindVariableService.clear();

                // EXPLAIN compiles the query, and renders its plan when it runs
                final String explain = "EXPLAIN SELECT * FROM t WHERE ts IN '" + tickExpr + "' AND s = 'a'";
                setCurrentMicros(NOW_0300);
                currentMicros = NOW_1200;
                try (RecordCursorFactory factory = select(explain)) {
                    sqlExecutionContext.initNow();
                    final StringSink plan = new StringSink();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), plan);
                    }
                    TestUtils.assertContains(plan, JitUtil.isJitSupported() ? "Async JIT Filter" : "Async Filter");
                    TestUtils.assertContains(plan, "intervals: [(\"2024-01-02T09:30:00.000000Z\",\"2024-01-02T12:00:00.000000Z\")]");
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(jitMode);
                sqlExecutionContext.setParallelHorizonJoinEnabled(isParallelHorizonJoinEnabled);
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallelWindowJoinEnabled);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testStaticDateTickCalendarDurationInEveryContext() throws Exception {
        // A literal with a fixed date, a date variable, a tick calendar and a duration selects the same
        // rows wherever a query holds it, as does its bind variable: on Monday 2025-01-27, the sessions of
        // Friday 2025-01-24 and of the Monday, from 14:30 to 21:00Z, each an hour longer, which hold the
        // 15 half hours from 14:30 to 21:30 of each day, 8 of symbol 'a' and 7 of symbol 'b'. The table
        // has the 192 half hours of 2025-01-24 to 2025-01-27, 96 of each symbol.
        useTickCalendar();
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2025-01-24T00:00:00.000000Z', 1_800_000_000L) ts,
                               (CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END)::SYMBOL s
                        FROM long_sequence(192)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("CREATE TABLE ti (ts TIMESTAMP, s SYMBOL INDEX) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ti SELECT ts, s FROM t");
            setCurrentMicros(MONDAY_NOON);
            try {
                final String tickExpr = "[$today, 2025-01-24]#XNYS;1h";
                // ? stands for the tick expression
                final String[][] contexts = {
                        {"WITH c AS (SELECT * FROM t WHERE ts IN ?) SELECT count() FROM c", "count\n30\n"},
                        {"SELECT count() FROM (SELECT * FROM t WHERE ts IN ?)", "count\n30\n"},
                        {"SELECT count() FROM (SELECT * FROM t WHERE ts IN ?) a JOIN t b ON a.s = b.s", "count\n2880\n"},
                        {"SELECT count() FROM t a JOIN (SELECT * FROM t WHERE ts IN ?) b ON a.s = b.s", "count\n2880\n"},
                        {"SELECT count() FROM (SELECT * FROM t WHERE ts IN ?) a LEFT JOIN t b ON a.s = b.s", "count\n2880\n"},
                        {"SELECT count() FROM t a LEFT JOIN (SELECT * FROM t WHERE ts IN ?) b ON a.s = b.s", "count\n2880\n"},
                        {"SELECT count(), max(b.ts) FROM (SELECT * FROM t WHERE ts IN ?) a ASOF JOIN t b", "count\tmax\n30\t2025-01-27T21:30:00.000000Z\n"},
                        {"SELECT count(), max(b.ts) FROM t a ASOF JOIN (SELECT * FROM t WHERE ts IN ?) b", "count\tmax\n192\t2025-01-27T21:30:00.000000Z\n"},
                        {"SELECT count() FROM (SELECT * FROM t WHERE ts IN ?) a CROSS JOIN t b", "count\n5760\n"},
                        {"SELECT count() FROM t a CROSS JOIN (SELECT * FROM t WHERE ts IN ?) b", "count\n5760\n"},
                        // the two rows before 01:00 and the rows of the expression
                        {"SELECT count() FROM (SELECT ts FROM t WHERE ts IN ? UNION SELECT ts FROM t WHERE ts < '2025-01-24T01:00')", "count\n32\n"},
                        {"SELECT count() FROM (SELECT ts FROM t WHERE ts < '2025-01-24T01:00' UNION SELECT ts FROM t WHERE ts IN ?)", "count\n32\n"},
                        // the rows of the expression from 16:00 on 2025-01-24 on
                        {"SELECT count() FROM (SELECT ts FROM t WHERE ts IN ? EXCEPT SELECT ts FROM t WHERE ts < '2025-01-24T16:00')", "count\n27\n"},
                        // the nine rows from 14:00 to 18:00 but those of the expression
                        {
                                "SELECT count() FROM (SELECT ts FROM t WHERE ts BETWEEN '2025-01-24T14:00' AND '2025-01-24T18:00' EXCEPT SELECT ts FROM t WHERE ts IN ?)",
                                "count\n1\n"
                        },
                        {"SELECT count() FROM (SELECT ts FROM t WHERE ts IN ? INTERSECT SELECT ts FROM t WHERE ts >= '2025-01-24T16:00')", "count\n27\n"},
                        {"SELECT count() FROM (SELECT ts FROM t WHERE ts >= '2025-01-24T16:00' INTERSECT SELECT ts FROM t WHERE ts IN ?)", "count\n27\n"},
                        {"SELECT s, count() FROM t WHERE ts IN ? ORDER BY s", "s\tcount\na\t16\nb\t14\n"},
                        {
                                "SELECT ts, count() FROM t WHERE ts IN ? SAMPLE BY 1h",
                                """
                                        ts\tcount
                                        2025-01-24T14:00:00.000000Z\t1
                                        2025-01-24T15:00:00.000000Z\t2
                                        2025-01-24T16:00:00.000000Z\t2
                                        2025-01-24T17:00:00.000000Z\t2
                                        2025-01-24T18:00:00.000000Z\t2
                                        2025-01-24T19:00:00.000000Z\t2
                                        2025-01-24T20:00:00.000000Z\t2
                                        2025-01-24T21:00:00.000000Z\t2
                                        2025-01-27T14:00:00.000000Z\t1
                                        2025-01-27T15:00:00.000000Z\t2
                                        2025-01-27T16:00:00.000000Z\t2
                                        2025-01-27T17:00:00.000000Z\t2
                                        2025-01-27T18:00:00.000000Z\t2
                                        2025-01-27T19:00:00.000000Z\t2
                                        2025-01-27T20:00:00.000000Z\t2
                                        2025-01-27T21:00:00.000000Z\t2
                                        """
                        },
                        {
                                "SELECT s, ts FROM (SELECT * FROM t WHERE ts IN ? LATEST ON ts PARTITION BY s) ORDER BY s",
                                "s\tts\na\t2025-01-27T21:30:00.000000Z\nb\t2025-01-27T21:00:00.000000Z\n"
                        },
                        {
                                "SELECT count(), max(rn) FROM (SELECT ts, s, row_number() OVER (PARTITION BY s ORDER BY ts) rn FROM t WHERE ts IN ?)",
                                "count\tmax\n30\t16\n"
                        },
                        {"SELECT ts, s FROM t WHERE ts IN ? ORDER BY ts LIMIT -1", "ts\ts\n2025-01-27T21:30:00.000000Z\ta\n"},
                        // a symbol without an index, and one with an index
                        {"SELECT count() FROM t WHERE s = 'a' AND ts IN ?", "count\n16\n"},
                        {"SELECT count() FROM ti WHERE s = 'a' AND ts IN ?", "count\n16\n"}
                };
                for (String[] context : contexts) {
                    bindVariableService.clear();
                    assertQuery(context[0].replace("?", "'" + tickExpr + "'"))
                            .noLeakCheck()
                            .inferRandomAccess()
                            .inferTimestamp()
                            .sizeMayVary()
                            .returns(context[1]);
                    bindVariableService.setStr(0, tickExpr);
                    assertQuery(context[0].replace("?", "$1"))
                            .noLeakCheck()
                            .inferRandomAccess()
                            .inferTimestamp()
                            .sizeMayVary()
                            .returns(context[1]);
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testStaticDateTickCalendarDurationInEveryFilterPath() throws Exception {
        // A literal with a fixed date, a date variable, a tick calendar and a duration takes the fixed
        // date with its own extent, the tick calendar keeps what its sessions hold of it, and the duration
        // extends what they keep, once, in every filter path, as its bind variable does. On Monday
        // 2025-01-27, XNYS trades from 14:30 to 21:00Z, as on Friday 2025-01-24: each session an hour
        // longer holds the half hours from 14:30 to 21:30, the minute at 15:00 an hour longer those from
        // 15:00 to 16:00, and the minute at 15:00Z alone the half hour at 15:00.
        useTickCalendar();
        assertMemoryLeak(() -> {
            createHalfHourTables();
            setCurrentMicros(MONDAY_NOON);
            try {
                assertTickExprInEveryFilterPath("[$today, 2025-01-24]#XNYS;1h", 30, "2025-01-24T14:30", "2025-01-27T21:30");
                assertTickExprInEveryFilterPath("[2025-01-24, $today]@America/New_York#XNYS;1h", 30, "2025-01-24T14:30", "2025-01-27T21:30");
                assertTickExprInEveryFilterPath("[$today, 2025-01-24T15:00]#XNYS;1h", 18, "2025-01-24T15:00", "2025-01-27T21:30");
                assertTickExprInEveryFilterPath("[$today, 2025-01-24T[09:30@America/New_York]]@Europe/Paris#XNYS;1h", 18, "2025-01-24T14:30", "2025-01-27T21:30");
                assertTickExprInEveryFilterPath("[$today, 2025-01-24T[15:00@UTC]]#XNYS;0h", 14, "2025-01-24T15:00", "2025-01-27T20:30");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testStaticDateTickCalendarDurationInView() throws Exception {
        // A view stores the literal and parses it again for each query, before and after the engine
        // releases what it holds, and EXPLAIN shows its intervals: on Monday 2025-01-27, the sessions of
        // Friday 2025-01-24 and of the Monday, from 14:30 to 21:00Z, each an hour longer.
        useTickCalendar();
        assertMemoryLeak(() -> {
            createMinuteTables();
            setCurrentMicros(MONDAY_NOON);
            try {
                execute("CREATE VIEW v AS (SELECT * FROM m WHERE ts IN '[$today, 2025-01-24]#XNYS;1h')");
                drainViewQueue();
                final String expected = "count\tmin\tmax\n900\t2025-01-24T14:30:00.000000Z\t2025-01-27T21:59:00.000000Z\n";
                assertQuery("SELECT count(), min(ts), max(ts) FROM v")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
                engine.releaseInactive();
                assertQuery("SELECT count(), min(ts), max(ts) FROM v")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
                try (RecordCursorFactory factory = select("SELECT * FROM m WHERE ts IN '[$today, 2025-01-24]#XNYS;1h'")) {
                    assertPlanContains(
                            factory,
                            "intervals: [(\"2025-01-24T14:30:00.000000Z\",\"2025-01-24T21:59:59.999999Z\"),(\"2025-01-27T14:30:00.000000Z\",\"2025-01-27T21:59:59.999999Z\")]"
                    );
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testStaticDateTickCalendarDurationPerMinute() throws Exception {
        // A literal with a fixed date, a date variable, a tick calendar and a duration, over the minutes
        // of 2025-01-24 to 2025-01-27, 5,760 rows, in the interval scan, the row filter with the JIT on
        // and off, on another timestamp column, under NOT IN, on a nanosecond timestamp, and through a
        // dateadd() of the designated timestamp, which selects the minutes an hour before. On Monday
        // 2025-01-27, XNYS trades from 14:30 to 21:00Z, as on Friday 2025-01-24: a session holds 390
        // minutes, and an hour longer 450. Where the parser reads the list alike, its bind variable selects
        // the same rows, also where a fixed date holds another, as the tick calendar unites the intervals
        // before it cuts them; the parser does not take the duration of a fixed date in a list with a tick
        // calendar, see bug-date-list-calendar-cut-inside-list.
        useTickCalendar();
        assertMemoryLeak(() -> {
            createMinuteTables();
            execute("CREATE TABLE e (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            setCurrentMicros(MONDAY_NOON);
            try {
                // each session, an hour longer
                assertMinuteRowsInEveryFilterPath("[$today, 2025-01-24]#XNYS;1h", 900, "2025-01-24T14:30", "2025-01-27T21:59", 900);
                // the minute at 15:00, an hour longer, and the session of the Monday, an hour longer
                assertMinuteRowsInEveryFilterPath("[$today, 2025-01-24T15:00]#XNYS;1h", 511, "2025-01-24T15:00", "2025-01-27T21:59", 511);
                // the hour of the fixed date from 15:00, its own duration, and the session of the Monday;
                // 15:00 in New York is 20:00Z, and 15:00 in New York on the days of the first 24 of January
                // and of the Monday, which the parser does not read either
                assertMinuteRowsInEveryFilterPath("[$today, 2025-01-24T15:00;1h]#XNYS", 450, "2025-01-24T15:00", "2025-01-27T20:59", -1);
                assertMinuteRowsInEveryFilterPath("[$today, 2025-01-24T15:00;1h]@America/New_York#XNYS", 450, "2025-01-24T20:00", "2025-01-27T20:59", -1);
                assertMinuteRowsInEveryFilterPath("[$today, 2025-01;24d]T15:00@America/New_York#XNYS", 2, "2025-01-24T20:00", "2025-01-27T20:00", -1);
                // each session as it is
                assertMinuteRowsInEveryFilterPath("[$today, 2025-01-24]#XNYS;", 780, "2025-01-24T14:30", "2025-01-27T20:59", 780);
                // 09:30 in New York is 14:30Z, and today in Paris holds the session of the Monday
                assertMinuteRowsInEveryFilterPath("[$today, 2025-01-24T[09:30@America/New_York]]@Europe/Paris#XNYS;1h", 511, "2025-01-24T14:30", "2025-01-27T21:59", 511);
                assertMinuteRowsInEveryFilterPath("[$today, 2025-01-24T[09:30@America/New_York]]@Europe/Paris#XNYS;1h1m", 513, "2025-01-24T14:30", "2025-01-27T22:00", 513);
                // 15:00:00Z in Paris is 14:00Z, before the session
                assertMinuteRowsInEveryFilterPath("[$today, 2025-01-24T15:00:00Z]@Europe/Paris#XNYS;1h", 450, "2025-01-27T14:30", "2025-01-27T21:59", 450);
                // today in Hong Kong ends at 16:00Z and holds its minute at 23:00, 15:00Z
                assertMinuteRowsInEveryFilterPath("[$today, 2025-01-27T23:00]@Asia/Hong_Kong#XNYS;1h", 150, "2025-01-27T14:30", "2025-01-27T16:59", 150);
                assertMinuteRowsInEveryFilterPath("[$today, 2025-01-27T23:00]@Asia/Hong_Kong#XNYS;", 90, "2025-01-27T14:30", "2025-01-27T15:59", 90);
                // the minute at 15:00Z, or at 09:30 in New York, as it is
                assertMinuteRowsInEveryFilterPath("[$today, 2025-01-24T[15:00@UTC]]#XNYS;0h", 391, "2025-01-24T15:00", "2025-01-27T20:59", 391);
                assertMinuteRowsInEveryFilterPath("[$today, 2025-01-24T[15:00@UTC]]#XNYS;", 391, "2025-01-24T15:00", "2025-01-27T20:59", 391);
                assertMinuteRowsInEveryFilterPath("[$today, 2025-01-24T[09:30@America/New_York]]#XNYS;0h", 391, "2025-01-24T14:30", "2025-01-27T20:59", 391);
                // an empty table
                assertCountMinMax("e", "ts IN '[$today, 2025-01-24]#XNYS;1h'", "count\tmin\tmax\n0\t\t\n");
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testStaticDateTickCalendarFixedDateSemicolonFailsInEveryPath() throws Exception {
        // A fixed date with a ';' of its own before the ';' of the list makes its parse read a
        // repeating interval, so the literal fails as the query compiles, at its position, wherever the
        // query holds it, as it always has; its bind variable fails on the list, which the parser takes
        // to the first ';' under a tick calendar.
        useTickCalendar();
        assertMemoryLeak(() -> {
            createMinuteTables();
            setCurrentMicros(MONDAY_NOON);
            try {
                final String tickExpr = "[$today, 2025-01-24;1h;1d]#XNYS;1h";
                for (String condition : new String[]{
                        "ts IN '" + tickExpr + "'",
                        "ts2 IN '" + tickExpr + "'",
                        "ts NOT IN '" + tickExpr + "'",
                        "dateadd('h', 1, ts) IN '" + tickExpr + "'"
                }) {
                    final String sql = "SELECT count() FROM m WHERE " + condition;
                    assertExceptionNoLeakCheck(sql, sql.indexOf("'["), "Count not a number");
                }
                bindVariableService.clear();
                bindVariableService.setStr(0, tickExpr);
                final String bindSql = "SELECT count() FROM m WHERE ts IN $1";
                assertExceptionNoLeakCheck(bindSql, bindSql.indexOf("$1"), "Unclosed '[' in date list");
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testStaticDateCarriedTickCalendarAfterOtherCondition() throws Exception {
        // Exercises pre-merged static runs in CompiledTickExpression end-to-end through SQL
        // interval scans on both TIMESTAMP and TIMESTAMP_NS tables, standalone and combined with
        // another range condition in either AND order (covering outStart == 0 and outStart > 0).
        useTickCalendar();
        assertMemoryLeak(() -> {
            createMinuteTables();
            setCurrentMicros(MONDAY_NOON);
            try {
                final String carried780 = "ts IN '[$today, 2025-01-24T[00..12]:[00..59]:00]#XNYS;1m'";
                final String carried1020 = "ts IN '[$today, 2025-01-24T[00..16]:[00..59]:00]#XNYS;1m'";
                final String carried1020NoDur = "ts IN '[$today, 2025-01-24T[00..16]:[00..59]:00]#XNYS'";
                final String twoUnsorted = "ts IN '[$today, 2025-01-24T[00..04]:[00..59]:00, 2025-01-22T[00..04]:[00..59]:00]#XNYS;1m'";
                final String manyDays = "ts IN '[$today, 2025-[01..03]-[01..28]]#XNYS;1h'";
                final String manyDaysNoDur = "ts IN '[$today, 2025-[01..03]-[01..28]]#XNYS'";
                // On Monday 2025-01-27:
                // - carried780 and twoUnsorted have no static slots inside XNYS sessions -> Monday 14:30..21:00 (391 rows)
                // - carried1020 has 150 Friday slots (14:30..16:59, +1m -> 14:30..17:00 = 151 rows) + Monday (391 rows) = 542 rows
                // - carried1020NoDur has 150 Friday 1-second slots (14:30..16:59 = 150 rows) + Monday 14:30..20:59 (390 rows) = 540 rows
                // - manyDays covers Friday 14:30..21:59 (450 rows) + Monday 14:30..21:59 (450 rows) in the 2-day minute table = 900 rows
                // - manyDaysNoDur covers Friday 14:30..20:59 (390 rows) + Monday 14:30..20:59 (390 rows) = 780 rows
                final String[][] cases = {
                        {carried780, "ts >= '2025-01-24'", "391", "2025-01-27T14:30", "2025-01-27T21:00"},
                        {twoUnsorted, "ts >= '2025-01-24'", "391", "2025-01-27T14:30", "2025-01-27T21:00"},
                        {carried1020, "ts >= '2025-01-24'", "542", "2025-01-24T14:30", "2025-01-27T21:00"},
                        {carried1020, "ts >= '2025-01-27'", "391", "2025-01-27T14:30", "2025-01-27T21:00"},
                        {carried1020NoDur, "ts >= '2025-01-24'", "540", "2025-01-24T14:30", "2025-01-27T20:59"},
                        {manyDays, "ts >= '2025-01-24'", "900", "2025-01-24T14:30", "2025-01-27T21:59"},
                        {manyDaysNoDur, "ts >= '2025-01-24'", "780", "2025-01-24T14:30", "2025-01-27T20:59"}
                };
                for (String[] c : cases) {
                    for (String condition : new String[]{c[0] + " AND " + c[1], c[1] + " AND " + c[0]}) {
                        for (String[] table : new String[][]{{"m", ":00.000000Z"}, {"mn", ":00.000000000Z"}}) {
                            assertQuery("SELECT count(), min(ts), max(ts) FROM " + table[0] + " WHERE " + condition)
                                    .noLeakCheck()
                                    .noRandomAccess()
                                    .expectSize()
                                    .withPlanContaining("Interval forward scan")
                                    .returns("count\tmin\tmax\n" + c[2] + '\t' + c[3] + table[1] + '\t' + c[4] + table[1] + '\n');
                        }
                    }
                }
                // Lenient (compile-probe) post-calendar duration overflow on a pre-intersected static run:
                // 2025-01-24 + 237y fits in TIMESTAMP_NS (<= 2262-04-11), while 2025-07-03 + 237y overflows
                // during evaluate(), rolling back cleanly without throwing and keeping the outIntervals prefix.
                final TimestampDriver nanoDriver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_NANO);
                final String nanoDurOverflow = "[$today, 2025-01-24T[14..16]:[00..59]:00]#XNYS;237y";
                final long july3Nano = nanoDriver.parseFloorLiteral("2025-07-03T12:00:00.000000Z");
                try (
                        CompiledTickExpression compiled = IntervalUtils.compileTickExpr(nanoDriver, configuration, nanoDurOverflow, 0, nanoDurOverflow.length(), 0);
                        SqlExecutionContextImpl probeCtx = new SqlExecutionContextImpl(engine, 1) {
                            @Override
                            public boolean isCompileProbe() {
                                return true;
                            }
                        }
                ) {
                    Assert.assertTrue(compiled.hasPreIntersectedStaticForTesting());
                    probeCtx.setNowAndFixClock(july3Nano, ColumnType.TIMESTAMP_NANO);
                    compiled.init(null, probeCtx);
                    final LongList out = new LongList();
                    out.add(3L, 4L);
                    compiled.evaluate(out);
                    Assert.assertEquals(2, out.size());
                    Assert.assertEquals(3L, out.getQuick(0));
                    Assert.assertEquals(4L, out.getQuick(1));
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testMixedStaticAndRangeTickCalendarSql() throws Exception {
        // Exercises pre-merged and pre-intersected static segments alongside date ranges end-to-end
        // through SQL interval scans and non-designated row filters (with JIT on/off), bind-variable
        // parity, and both AND orders (outStart == 0 and outStart > 0) on TIMESTAMP and TIMESTAMP_NS.
        useTickCalendar();
        assertMemoryLeak(() -> {
            createMinuteTables();
            setCurrentMicros(MONDAY_NOON);
            try {
                final String[][] cases = {
                        // Leading and trailing carried-780 (all out-of-session) + 2-day range -> Mon 14:30..21:00 (391 rows)
                        {"[2025-01-24T[00..12]:[00..59]:00, $today-1d..$today]#XNYS;1m", "391", "2025-01-27T14:30", "2025-01-27T21:00"},
                        {"[$today-1d..$today, 2025-01-24T[00..12]:[00..59]:00]#XNYS;1m", "391", "2025-01-27T14:30", "2025-01-27T21:00"},
                        // Leading and trailing carried-1020 (150 in-session Friday slots + Mon session) -> 542 rows
                        {"[2025-01-24T[00..16]:[00..59]:00, $today-1d..$today]#XNYS;1m", "542", "2025-01-24T14:30", "2025-01-27T21:00"},
                        {"[$today-1d..$today, 2025-01-24T[00..16]:[00..59]:00]#XNYS;1m", "542", "2025-01-24T14:30", "2025-01-27T21:00"},
                        // 1,024 leading Saturday slots (triggers L3-a raw cap overflow on day 1) and
                        // 1,020 trailing Saturday slots (within 1,024 bracket cap with 2-day range) -> Mon 14:30..21:59 (450 rows)
                        {"[2025-01-25T[00..15]:[00..15]:[00,15,30,45], $today-1d..$today]#XNYS;1h", "450", "2025-01-27T14:30", "2025-01-27T21:59"},
                        {"[$today-1d..$today, 2025-01-25T[00..16]:[00..59]:00]#XNYS;1h", "450", "2025-01-27T14:30", "2025-01-27T21:59"},
                        // Multi-segment [S1, R, S2] with negative duration: adjacent Fri 15..16 union to 15:00..16:59 then -30m -> 90 + Mon 360 = 450
                        {"[2025-01-24T[15,16], $today-1d..$today, 2025-01-22T[00..05]:[00..59]:00]#XNYS;-30m", "450", "2025-01-24T15:00", "2025-01-27T20:29"},
                        // Non-calendar leading and trailing static + range -> Fri 2025-01-24 (1440) + Sun 2025-01-26 (1440) + Mon 2025-01-27 (1440) = 4320
                        {"[2024-01-01, 2024-01-02, 2025-01-24, $today-1d..$today]", "4320", "2025-01-24T00:00", "2025-01-27T23:59"},
                        {"[$today-1d..$today, 2025-01-24, 2024-01-02, 2024-01-01]", "4320", "2025-01-24T00:00", "2025-01-27T23:59"}
                };
                for (String[] c : cases) {
                    final String tickExpr = c[0];
                    final String cond = "ts IN '" + tickExpr + "'";
                    for (String[] table : new String[][]{{"m", ":00.000000Z"}, {"mn", ":00.000000000Z"}}) {
                        final String expected = "count\tmin\tmax\n" + c[1] + '\t' + c[2] + table[1] + '\t' + c[3] + table[1] + '\n';
                        for (String where : new String[]{
                                cond,
                                cond + " AND ts >= '2025-01-24'",
                                "ts >= '2025-01-24' AND " + cond
                        }) {
                            assertQuery("SELECT count(), min(ts), max(ts) FROM " + table[0] + " WHERE " + where)
                                    .noLeakCheck()
                                    .noRandomAccess()
                                    .expectSize()
                                    .withPlanContaining("Interval forward scan")
                                    .returns(expected);
                        }
                        // Bind variable parity
                        bindVariableService.clear();
                        bindVariableService.setStr(0, tickExpr);
                        assertQuery("SELECT count(), min(ts), max(ts) FROM " + table[0] + " WHERE ts IN $1")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns(expected);
                    }
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testStaticDateTickCalendarOverflowAfterOtherCondition() throws Exception {
        // The interval scan applies the conditions of an AND from the last one: it evaluates a literal
        // listed first into the intervals of the condition after it, and a literal listed last into no
        // intervals. A literal whose fixed date alone has more own extents than the interval limit
        // parses as its bind variable on each run, which merges only the intervals that it adds. On
        // Monday 2025-01-27, today holds the 1,440 seconds at the minutes of the day, the session of
        // XNYS, from 14:30 to 21:00Z, holds none of the 840 seconds at the minutes from 00:00 to 13:59 of
        // Friday 2025-01-24, and the duration extends the session of the Monday by a minute: the 391
        // minutes from 14:30 to 21:00, which the days from 2025-01-24 on and today hold, and the 361 of
        // them from 15:00 on.
        useTickCalendar();
        assertMemoryLeak(() -> {
            createMinuteTables();
            setCurrentMicros(MONDAY_NOON);
            try {
                final String literal = "ts IN '[$today, 2025-01-27T[00..23]:[00..59]:00, 2025-01-24T[00..13]:[00..59]:00]#XNYS;1m'";
                // the condition, then the count and the first minute of the rows
                final String[][] cases = {
                        {"ts >= '2025-01-24'", "391", "2025-01-27T14:30"},
                        {"ts IN '$today'", "391", "2025-01-27T14:30"},
                        {"ts >= '2025-01-27T15:00'", "361", "2025-01-27T15:00"}
                };
                for (String[] c : cases) {
                    for (String condition : new String[]{c[0] + " AND " + literal, literal + " AND " + c[0]}) {
                        // the table, and the seconds and fraction of a second that it prints
                        for (String[] table : new String[][]{{"m", ":00.000000Z"}, {"mn", ":00.000000000Z"}}) {
                            assertQuery("SELECT count(), min(ts), max(ts) FROM " + table[0] + " WHERE " + condition)
                                    .noLeakCheck()
                                    .noRandomAccess()
                                    .expectSize()
                                    .withPlanContaining("Interval forward scan")
                                    .returns("count\tmin\tmax\n" + c[1] + '\t' + c[2] + table[1] + "\t2025-01-27T21:00" + table[1] + '\n');
                        }
                    }
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testStaticDateTickCalendarOverflowFailsInEveryContext() throws Exception {
        // A fixed date whose own extents alone exceed the interval limit, the 1,440 seconds at the
        // minutes of 2025-01-24, which nothing else in the list holds on Monday 2025-01-27, fails a query
        // wherever it holds the list: the literal as the query compiles, and its bind variable as the
        // query runs, each at its position. The table keeps answering.
        useTickCalendar();
        assertMemoryLeak(() -> {
            createContextTables();
            setCurrentMicros(MONDAY_NOON);
            try {
                final String overLimit = "[$today, 2025-01-24T[00..23]:[00..59]:00]#XNYS;1m";
                final String limitError = "Bracket expansion produces too many intervals (max 1024)";
                assertTickExprFailsInEveryContext(overLimit, limitError, overLimit, limitError);
                assertIntrinsicRows("ts IN '[2024-01-02]T[09:00,10:00]'", "2\t2024-01-02T09:00:00.000000Z\t2024-01-02T10:00:00.000000Z");
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testStaticDateTickCalendarOverflowRangeOrderFailsAsBindVariable() throws Exception {
        // Every form of a reversed date-variable range fails at its SQL token position: literals
        // (IR, parse-first on static overflow, bound-only per-slot time zone, probe-only repeating
        // duration, and parse-on-evaluation per-element time zone as first or later element) report
        // the opening quote, constant-folded concat() reports concat (never overshooting sql.length()),
        // and bind variables report $1. Compiled at 14:00Z on Monday 2025-01-27, $today..$now-13h
        // ends at 01:00Z and validates; at 12:00Z it ends on the Sunday before.
        useTickCalendar();
        assertMemoryLeak(() -> {
            createHalfHourTables();
            final String[] tickExprs = {
                    "$today..$now-13h#XNYS;1m",
                    "[$today..$now-13h, $today, 2025-01-24]#XNYS;1h",
                    "[$today..$now-13h, $today, 2025-01-27T[00..23]:[00..59]:00]#XNYS;1m",
                    "[$today..$now-13h, $today]T[15:00@UTC]#XNYS;1m",
                    "[$today..$now-13h@UTC, $today]",
                    "[$today, $today..$now-13h@UTC]",
                    "$today..$now-13h;1h;1d;2"
            };
            final long twoPm = MicrosFormatUtils.parseTimestamp("2025-01-27T14:00:00.000000Z");
            final int savedJit = sqlExecutionContext.getJitMode();
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jitMode);
                    for (String tickExpr : tickExprs) {
                        for (String sql : new String[]{
                                "SELECT count() FROM t WHERE ts IN '" + tickExpr + "'",
                                "SELECT count() FROM t WHERE ts NOT IN '" + tickExpr + "'",
                                "SELECT count() FROM t WHERE ts2 IN '" + tickExpr + "'",
                                "SELECT count() FROM t WHERE ts2 NOT IN '" + tickExpr + "'",
                                "SELECT ts IN '" + tickExpr + "' FROM t",
                                "SELECT count() FROM t WHERE dateadd('h', 1, ts) IN '" + tickExpr + "'",
                                "SELECT count() FROM tn WHERE ts IN '" + tickExpr + "'"
                        }) {
                            setCurrentMicros(twoPm);
                            try (RecordCursorFactory factory = select(sql)) {
                                setCurrentMicros(MONDAY_NOON);
                                assertRunFails(factory, sql, sql.indexOf('\'', sql.indexOf("IN ")), RANGE_ORDER_ERROR);
                            }
                        }
                    }

                    // Constant-folded expression whose folded start exceeds sql.length() must
                    // report concat, never an out-of-bounds offset into the folded string.
                    setCurrentMicros(MONDAY_NOON);
                    for (String foldSql : new String[]{
                            "SELECT count() FROM t WHERE ts IN concat('[$today+', lpad('1d', 52, '00'), '..$today@UTC]')",
                            "SELECT count() FROM t WHERE ts2 IN concat('[$today+', lpad('1d', 52, '00'), '..$today@UTC]')",
                            "SELECT count() FROM tn WHERE ts IN concat('[$today+', lpad('1d', 52, '00'), '..$today@UTC]')"
                    }) {
                        assertExceptionNoLeakCheck(foldSql, foldSql.indexOf("concat"), RANGE_ORDER_ERROR);
                    }
                }

                setCurrentMicros(MONDAY_NOON);
                for (String bindVal : new String[]{
                        "[$today..$now-13h, $today, 2025-01-27T[00..23]:[00..59]:00]#XNYS;1m",
                        "[$today..$now-13h, $today]T[15:00@UTC]#XNYS;1m",
                        "[$today+10000d..$today]"
                }) {
                    bindVariableService.clear();
                    bindVariableService.setStr(0, bindVal);
                    for (String bindSql : new String[]{
                            "SELECT count() FROM t WHERE ts IN $1",
                            "SELECT count() FROM t WHERE ts NOT IN $1",
                            "SELECT count() FROM t WHERE ts2 IN $1",
                            "SELECT count() FROM t WHERE ts2 NOT IN $1",
                            "SELECT count() FROM tn WHERE ts IN $1"
                    }) {
                        assertExceptionNoLeakCheck(bindSql, bindSql.indexOf("$1"), RANGE_ORDER_ERROR);
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(savedJit);
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testStaticNestedTimeListTimezoneAndDayFilter() throws Exception {
        // A static element with a nested per-slot timezone inside a mixed date list must convert
        // once with its slot timezone and day-filter once in local time across every execution path:
        // designated interval scan, non-designated row filter (JIT on and off), monotonic inversion,
        // and bind variable.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    (1, '2024-01-01T00:00:30.000000Z', '2024-01-01T00:00:30.000000Z'),
                    (2, '2024-01-01T05:00:30.000000Z', '2024-01-01T05:00:30.000000Z'),
                    (3, '2024-01-01T14:00:30.000000Z', '2024-01-01T14:00:30.000000Z'),
                    (4, '2024-01-02T03:00:30.000000Z', '2024-01-02T03:00:30.000000Z'),
                    (5, '2025-01-24T00:00:30.000000Z', '2025-01-24T00:00:30.000000Z')""");

            final int jitMode = sqlExecutionContext.getJitMode();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-24T12:00:00.000000Z"));
            try {
                final String tzExpr = "[$today, 2024-01-01T[09:00@America/New_York]]@Asia/Tokyo";
                final String expectedTz = """
                        id\tts
                        3\t2024-01-01T14:00:30.000000Z
                        5\t2025-01-24T00:00:30.000000Z
                        """;

                // Designated timestamp interval scan (literal, bind variable, and static-only parity).
                assertQuery("SELECT id, ts FROM t WHERE ts IN '" + tzExpr + "'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan")
                        .returns(expectedTz);
                bindVariableService.clear();
                bindVariableService.setStr(0, tzExpr);
                assertQuery("SELECT id, ts FROM t WHERE ts IN $1")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan")
                        .returns(expectedTz);
                assertQuery("SELECT id, ts FROM t WHERE ts IN '[2025-01-24, 2024-01-01T[09:00@America/New_York]]@Asia/Tokyo'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns(expectedTz);

                // Monotonic expression inversion on designated timestamp.
                assertQuery("SELECT id, ts FROM t WHERE date_trunc('minute', ts) IN '" + tzExpr + "'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns(expectedTz);

                // Non-designated row filter with JIT enabled and disabled.
                for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(mode);
                    assertQuery("SELECT id, ts2 AS ts FROM t WHERE ts2 IN '" + tzExpr + "'")
                            .noLeakCheck()
                            .returns(expectedTz);
                }

                // Global #dayFilter without global @tz: Monday 22:00 EST -> Tuesday 03:00Z (id=4).
                final String dayFilterExpr = "[$today, 2024-01-01T[22:00@America/New_York]]#Mon";
                final String expectedDayFilter = """
                        id\tts
                        4\t2024-01-02T03:00:30.000000Z
                        """;
                assertQuery("SELECT id, ts FROM t WHERE ts IN '" + dayFilterExpr + "'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns(expectedDayFilter);
                bindVariableService.clear();
                bindVariableService.setStr(0, dayFilterExpr);
                assertQuery("SELECT id, ts FROM t WHERE ts IN $1")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns(expectedDayFilter);
                for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(mode);
                    assertQuery("SELECT id, ts2 AS ts FROM t WHERE ts2 IN '" + dayFilterExpr + "'")
                            .noLeakCheck()
                            .returns(expectedDayFilter);
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(jitMode);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDateRangeOverflowFailsActionablyOnMicroAndNano() throws Exception {
        // Regression test for A1: date variable ranges reaching the partial boundary day
        // (294247-01-10 on TIMESTAMP, 2262-04-11 on TIMESTAMP_NS) or overflowing timestamp bounds
        // must fail cleanly with an actionable error across compile-time literals, bind variables,
        // row filters (JIT on/off), NOT IN, and cached factories when the clock advances.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_micro (id INT, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_micro VALUES (1, '2026-06-28T01:00:00.000000Z', '2026-06-28T01:00:00.000000Z')");
            execute("CREATE TABLE t_nano (id INT, ts TIMESTAMP_NS, ts2 TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_nano VALUES (1, '2026-06-28T01:00:00.000000000Z', '2026-06-28T01:00:00.000000000Z')," +
                    " (2, '2261-12-31T00:30:00.000000000Z', '2262-04-10T00:30:00.000000000Z')," +
                    " (3, '2261-12-31T12:00:00.000000000Z', '2262-04-10T12:00:00.000000000Z')");

            final long nowMicros = MicrosFormatUtils.parseTimestamp("2026-06-28T01:00:00.000000Z");
            final long todayMicros = MicrosFormatUtils.parseTimestamp("2026-06-28T00:00:00.000000Z");
            final long microDay = 86_400_000_000L;
            final long microDaysToPartialLast = ((Long.MAX_VALUE / microDay) * microDay - todayMicros) / microDay;
            final String microA1Expr = "$today + " + (microDaysToPartialLast - 1) + "d..$now + " + microDaysToPartialLast + "d";
            final String microDayErr = "Date expression day is outside valid full-day TIMESTAMP range [-290308-12-22, 294247-01-09]";

            final long nanoDay = 86_400_000_000_000L;
            final long nanoDaysToPartialLast = ((Long.MAX_VALUE / nanoDay) * nanoDay - todayMicros * 1000L) / nanoDay;
            final String nanoA1Expr = "$today + " + (nanoDaysToPartialLast - 1) + "d..$now + " + nanoDaysToPartialLast + "d";
            final String nanoLastFullExpr = "$today + " + (nanoDaysToPartialLast - 2) + "d..$now + " + (nanoDaysToPartialLast - 1) + "d";
            final String nanoDayErr = "Date expression day is outside valid full-day TIMESTAMP_NS range [1677-09-22, 2262-04-10]";

            final int jitMode = sqlExecutionContext.getJitMode();
            setCurrentMicros(nowMicros);
            try {
                for (String[] tc : new String[][]{
                        {"t_micro", microA1Expr, microDayErr},
                        {"t_nano", nanoA1Expr, nanoDayErr}
                }) {
                    final String table = tc[0];
                    final String expr = tc[1];
                    final String err = tc[2];

                    // Compile-time literal rejection on interval scan, row filter (JIT on/off), non-designated column, NOT IN
                    for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(mode);
                        for (String sql : new String[]{
                                "SELECT id, ts FROM " + table + " WHERE ts IN '" + expr + "'",
                                "SELECT id, ts FROM " + table + " WHERE ts NOT IN '" + expr + "'",
                                "SELECT id, ts FROM " + table + " WHERE ts2 IN '" + expr + "'",
                                "SELECT id, ts FROM " + table + " WHERE ts IN '" + expr + "' OR id = -1"
                        }) {
                            assertExceptionNoLeakCheck(sql, sql.indexOf('\''), err);
                        }
                    }

                    // Bind variable (STRING and VARCHAR) fails with the exact same error at $1
                    for (boolean isVarchar : new boolean[]{false, true}) {
                        setTickExprBindVariable(expr, isVarchar);
                        for (String sql : new String[]{
                                "SELECT id, ts FROM " + table + " WHERE ts IN $1",
                                "SELECT id, ts FROM " + table + " WHERE ts2 IN $1"
                        }) {
                            assertExceptionNoLeakCheck(sql, sql.indexOf("$1"), err);
                        }
                    }
                    bindVariableService.clear();
                }

                // Cached factory: compiled while valid (ending on 2262-04-10), succeeds on that day
                // (interval scan on ts returns 0 rows; row filter on ts2 matches row 2),
                // then fails cleanly at execution time when the clock advances by 1 day onto 2262-04-11.
                final String cachedScanSql = "SELECT id FROM t_nano WHERE ts IN '" + nanoLastFullExpr + "'";
                try (RecordCursorFactory factory = select(cachedScanSql)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertFalse(cursor.hasNext());
                    }
                    setCurrentMicros(nowMicros + microDay);
                    try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("expected execution overflow after clock advanced onto 2262-04-11");
                    } catch (CairoException e) {
                        TestUtils.assertEquals(nanoDayErr, e.getFlyweightMessage());
                        Assert.assertEquals(cachedScanSql.indexOf('\''), e.getPosition());
                    }
                }
                setCurrentMicros(nowMicros);
                final String cachedFilterSql = "SELECT id FROM t_nano WHERE ts2 IN '" + nanoLastFullExpr + "'";
                try (RecordCursorFactory factory = select(cachedFilterSql)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(2, cursor.getRecord().getInt(0));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    setCurrentMicros(nowMicros + microDay);
                    try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("expected execution overflow in row filter after clock advanced onto 2262-04-11");
                    } catch (CairoException e) {
                        TestUtils.assertEquals(nanoDayErr, e.getFlyweightMessage());
                        Assert.assertEquals(cachedFilterSql.indexOf('\''), e.getPosition());
                    }
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(jitMode);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testTickCalendarZeroDurationInsideDstFallBackReturnsNoRows() throws Exception {
        // An inner ;0h interval inside a DST fall-back repeat must not split into two inverted UTC
        // intervals or survive calendar intersection to be extended by an outer duration.
        final LongList schedule = new LongList();
        schedule.add(
                MicrosFormatUtils.parseTimestamp("2024-10-01T00:00:00.000000Z"),
                MicrosFormatUtils.parseTimestamp("2024-10-31T23:59:59.999999Z")
        );
        final TickCalendarService calendarService = exchange -> Chars.equalsIgnoreCase("CAL", exchange) ? schedule : null;
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> calendarService;
            }
        };
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2024-10-25T00:00:00.000000Z', 900_000_000L) ts,
                               timestamp_sequence('2024-10-25T00:00:00.000000Z', 900_000_000L) ts2
                        FROM long_sequence(384)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String[] expressions = {
                    "2024-10-27T[01:30;0h]@Europe/London#CAL;30m",
                    "2024-10-27T[01:30;0h]@Europe/London#CAL;1h",
                    "2024-10-[01..31]T[01:30;0h]@Europe/London#CAL;30m",
                    "[2024-10-27T01:30;0h#CAL]@Europe/London;30m",
                    "2024-10-27T[01:30;0h]@UTC#CAL;30m",
                    "2024-10-27T[01:30;0h]@+00:00#CAL;30m",
                    "2024-10-27T[01:30;0h]#CAL;30m",
                    "2024-10-27T01:30@Europe/London;0h"
            };
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(mode);
                    for (String expr : expressions) {
                        assertFilterRows("ts IN '" + expr + "'", "Empty table", "0\t\t");
                        assertFilterRows("ts2 IN '" + expr + "'", "Empty table", "0\t\t");
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testTickExprAfterDynamicInterval() throws Exception {
        // An interval scan combines its conditions in the order the query lists them, so a static
        // tick expression can follow a condition that only resolves when the query runs. The
        // expression must still select the same rows as when it comes first.
        assertMemoryLeak(() -> {
            createJanuaryAndSpringTable();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-01T12:00:00.000000Z"));
            try {
                // a tick expression with several intervals intersects as one set: none of the
                // 08:00s of 2024-01-02 and 2024-01-03 falls on $today
                assertIntrinsicRowsInBothOrders("ts IN '[2024-01-02,2024-01-03]T08:00'", " AND ", "ts IN '$today'", "0\t\t");
                assertIntrinsicRowsInBothOrders(
                        "ts IN '[2024-01-01,2024-01-03]T08:00'",
                        " AND ",
                        "ts IN '$today'",
                        "1\t2024-01-01T08:00:00.000000Z\t2024-01-01T08:00:00.000000Z"
                );
                // 08:00 on 2024-01-02 at +09:00 is 2024-01-01T23:00Z, on $today
                assertIntrinsicRowsInBothOrders(
                        "ts IN '2024-01-[02..03]T08:00@+09:00'",
                        " AND ",
                        "ts IN '$today'",
                        "1\t2024-01-01T23:00:00.000000Z\t2024-01-01T23:00:00.000000Z"
                );
                // a day filter keeps the Tuesday, 2024-01-02, in local time
                assertIntrinsicRowsInBothOrders(
                        "ts IN '2024-01-[01..07]T08:00#Tue'",
                        " AND ",
                        "ts IN '$today..$today+10d'",
                        "1\t2024-01-02T08:00:00.000000Z\t2024-01-02T08:00:00.000000Z"
                );
                // 08:00 in Tokyo on Tuesday 2024-01-02 is 2024-01-01T23:00Z
                assertIntrinsicRowsInBothOrders(
                        "ts IN '2024-01-[01..07]T08:00@Asia/Tokyo#Tue'",
                        " AND ",
                        "ts IN '$today..$today+10d'",
                        "1\t2024-01-01T23:00:00.000000Z\t2024-01-01T23:00:00.000000Z"
                );
                // 20:00 in New York on Monday 2024-01-01 is 2024-01-02T01:00Z
                assertIntrinsicRowsInBothOrders(
                        "ts IN '2024-01-[01..07]T20:00@America/New_York#Mon'",
                        " AND ",
                        "ts IN '$today..$today+10d'",
                        "1\t2024-01-02T01:00:00.000000Z\t2024-01-02T01:00:00.000000Z"
                );
                // 2024-01-02 is not a Monday, so the expression selects nothing
                assertIntrinsicRowsInBothOrders("ts IN '2024-01-02#Mon'", " AND ", "ts IN '$today..$today+10d'", "0\t\t");
                // a repeating interval keeps the days that the day filter keeps
                assertIntrinsicRowsInBothOrders(
                        "ts IN '2024-01-01T09:00#Tue;1h;1d;7'",
                        " AND ",
                        "ts IN '$today..$today+10d'",
                        "1\t2024-01-02T09:00:00.000000Z\t2024-01-02T09:00:00.000000Z"
                );
                // a subtraction removes 08:00 in Tokyo on Tuesday 2024-01-02, 2024-01-01T23:00Z
                assertIntrinsicRowsInBothOrders(
                        "ts NOT IN '2024-01-02T08:00@Asia/Tokyo#Tue'",
                        " AND ",
                        "ts IN '$today..$today+3d'",
                        "95\t2024-01-01T00:00:00.000000Z\t2024-01-04T23:00:00.000000Z"
                );
                assertIntrinsicRowsInBothOrders(
                        "ts NOT IN '[2024-01-02,2024-01-03]'",
                        " AND ",
                        "ts IN '$today..$today+3d'",
                        "48\t2024-01-01T00:00:00.000000Z\t2024-01-04T23:00:00.000000Z"
                );
                // a union adds 08:00 in Tokyo on Wednesday 2024-01-03, 2024-01-02T23:00Z
                assertIntrinsicRowsInBothOrders(
                        "ts IN '2024-01-03T08:00@Asia/Tokyo#Wed'",
                        " OR ",
                        "ts IN '$today'",
                        "25\t2024-01-01T00:00:00.000000Z\t2024-01-02T23:00:00.000000Z"
                );
                assertIntrinsicRowsInBothOrders(
                        "ts IN '[2024-01-02,2024-01-03]T08:00'",
                        " OR ",
                        "ts IN '$today'",
                        "26\t2024-01-01T00:00:00.000000Z\t2024-01-03T08:00:00.000000Z"
                );

                // London clocks spring forward on 2024-03-31: the daily 09:00 is 09:00Z, then 08:00Z
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-03-30T12:00:00.000000Z"));
                assertIntrinsicRowsInBothOrders(
                        "ts IN '2024-03-30T09:00@Europe/London;1h;1d;3'",
                        " AND ",
                        "ts IN '$today..$today+10d'",
                        "3\t2024-03-30T09:00:00.000000Z\t2024-04-01T08:00:00.000000Z"
                );
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testTickExprBracketDepthAndMaxExpandedLeavesSql() throws Exception {
        assertMemoryLeak(() -> {
            final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
            final int savedJitMode = sqlExecutionContext.getJitMode();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-01T12:00:00.000000Z"));
            try {
                final String deepExpr = "2024-01-01T" + "[@+00:00]".repeat(8) + "[09:00]";
                final String overLeavesStatic = "2024-01-01T[00..23]:[00..59]:[00..01]";
                final String overLeavesDynamic = "$today..$today+2000d";
                final String overLeavesMultiSlot = "[$today..$today+699d]T[09:00,09:00,09:00];24h";
                final String overLeavesRepeatBracket = "2024-01-01T00:00:00.[0..0];2s;1s;50000000";
                final String overLeavesRepeatPlain = "2024-01-01T00:00:00;1s;0s;50000000";
                execute("""
                        CREATE TABLE t_limits AS (
                            SELECT
                                timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts,
                                timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts2,
                                '%s'::STRING deep_s,
                                '%s'::STRING leaves_s
                            FROM long_sequence(24)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """.formatted(deepExpr, overLeavesStatic));

                // 1. Default maxBracketDepth (8) rejects 9 chained time-list brackets across all SQL paths.
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(jitMode);
                    for (String col : new String[]{"ts", "ts2"}) {
                        final String litSql = "SELECT count() FROM t_limits WHERE " + col + " IN '" + deepExpr + "'";
                        assertExceptionNoLeakCheck(litSql, litSql.indexOf('\''), "Too many bracket groups (max 8)");

                        bindVariableService.clear();
                        bindVariableService.setStr(0, deepExpr);
                        final String bindSql = "SELECT count() FROM t_limits WHERE " + col + " IN $1";
                        assertExceptionNoLeakCheck(bindSql, bindSql.indexOf("$1"), "Too many bracket groups (max 8)");
                    }
                    final String monoSql = "SELECT count() FROM t_limits WHERE dateadd('h', 1, ts) IN '" + deepExpr + "'";
                    assertExceptionNoLeakCheck(monoSql, monoSql.indexOf("IN '") + 3, "Too many bracket groups (max 8)");
                    final String colSql = "SELECT count() FROM t_limits WHERE ts IN deep_s";
                    assertExceptionNoLeakCheck(colSql, colSql.indexOf("deep_s"), "Too many bracket groups (max 8)");
                }

                // 2. Lowered cairo.sql.interval.max.expanded.leaves (2,000) bounds static, dynamic,
                // bind, row-filter (JIT on/off), column, and monotonic inversion paths.
                setProperty(PropertyKey.CAIRO_SQL_INTERVAL_MAX_EXPANDED_LEAVES, 2_000);
                final String expectedLeafErr = "Interval expansion exceeds maximum leaf count (max 2000)";
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(jitMode);
                    for (String expr : new String[]{
                            overLeavesStatic,
                            overLeavesDynamic,
                            overLeavesMultiSlot,
                            overLeavesRepeatBracket,
                            overLeavesRepeatPlain
                    }) {
                        for (String col : new String[]{"ts", "ts2"}) {
                            final String litSql = "SELECT count() FROM t_limits WHERE " + col + " IN '" + expr + "'";
                            assertExceptionNoLeakCheck(litSql, litSql.indexOf('\''), expectedLeafErr);

                            bindVariableService.clear();
                            bindVariableService.setStr(0, expr);
                            final String bindSql = "SELECT count() FROM t_limits WHERE " + col + " IN $1";
                            assertExceptionNoLeakCheck(bindSql, bindSql.indexOf("$1"), expectedLeafErr);
                        }
                        final String monoSql = "SELECT count() FROM t_limits WHERE dateadd('h', 1, ts) IN '" + expr + "'";
                        assertExceptionNoLeakCheck(monoSql, monoSql.indexOf("IN '") + 3, expectedLeafErr);
                    }
                    final String colSql = "SELECT count() FROM t_limits WHERE ts IN leaves_s";
                    assertExceptionNoLeakCheck(colSql, colSql.indexOf("leaves_s"), expectedLeafErr);
                }

                // Exact boundary (2,000 days: $today..$today+1999d) succeeds after all failures.
                bindVariableService.clear();
                assertQuery("SELECT count() FROM t_limits WHERE ts IN '$today..$today+1999d'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n24\n");

                // Lenient evaluation (compile probe / background job) returns empty instead of throwing
                // when a date-variable range (plain or multi-slot) exceeds maxExpandedLeaves.
                for (String lenientOverExpr : new String[]{overLeavesDynamic, overLeavesMultiSlot}) {
                    try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(
                            ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_MICRO),
                            configuration, lenientOverExpr, 0, lenientOverExpr.length(), 0);
                         SqlExecutionContextImpl lenientCtx = new SqlExecutionContextImpl(engine, 0)) {
                        lenientCtx.with(sqlExecutionContext.getSecurityContext(), null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                        lenientCtx.setCompileProbe(true);
                        compiled.init(null, lenientCtx);
                        final LongList lenientOut = new LongList();
                        lenientOut.add(5L, 6L);
                        compiled.evaluate(lenientOut);
                        Assert.assertEquals(lenientOverExpr, 2, lenientOut.size());
                        Assert.assertEquals(5L, lenientOut.getQuick(0));
                        Assert.assertEquals(6L, lenientOut.getQuick(1));
                    }
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(savedJitMode);
                setCurrentMicros(-1);
            }
            Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
        });
    }

    @Test
    public void testTickExprPeriodicRepeatCapsAndWrappingSql() throws Exception {
        assertMemoryLeak(() -> {
            final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
            final int savedJitMode = sqlExecutionContext.getJitMode();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-08T12:00:00.000000Z"));
            try {
                execute("""
                        CREATE TABLE t_repeat_caps (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY
                        """);
                execute("""
                        INSERT INTO t_repeat_caps VALUES
                            ('2018-01-10T10:30:00.000000Z', '2018-01-10T10:30:00.000000Z'),
                            ('2024-01-08T10:30:00.000000Z', '2024-01-08T10:30:00.000000Z')
                        """);

                final String[][] rejectedCases = {
                        {"2018-01-10T10:30;1s;1d;1025", "Interval expansion produces too many intervals (max 1024)"},
                        {"2018-01-10T10:30;1s;1d;1000000", "Interval expansion produces too many intervals (max 1024)"},
                        {"2018-01-10T10:30;1s;1d;4194304", "Interval expansion produces too many intervals (max 1024)"},
                        {"2018-01-10T10:30;1s;1d;16777216", "Interval expansion produces too many intervals (max 1024)"},
                        {"2018-01-10T10:30;1s;1d;20971520", "Interval expansion produces too many intervals (max 1024)"},
                        {"2018-01-10T10:30;2s;1s;20971520", "Interval expansion exceeds maximum leaf count (max 4194304)"},
                        {"[$today, 2018-01-10T10:30;1s;1d;4194304]", "Bracket expansion produces too many intervals (max 1024)"},
                        {"[$today, 2018-01-10T10:30;1s;1d;20971519]", "Bracket expansion produces too many intervals (max 1024)"},
                        {"[2025, 2018-01-10T10:30;1s;2s;4194302]", "Bracket expansion produces too many intervals (max 1024)"},
                        {"[$today, 2024-01;1s;1d;16777215]T09:30", "Invalid date: 2024-01;1s;1d;16777215"}
                };

                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(jitMode);
                    for (String[] c : rejectedCases) {
                        for (String col : new String[]{"ts", "ts2"}) {
                            final String litSql = "SELECT count() FROM t_repeat_caps WHERE " + col + " IN '" + c[0] + "'";
                            assertExceptionNoLeakCheck(litSql, litSql.indexOf('\''), c[1]);

                            bindVariableService.clear();
                            bindVariableService.setStr(0, c[0]);
                            final String bindSql = "SELECT count() FROM t_repeat_caps WHERE " + col + " IN $1";
                            assertExceptionNoLeakCheck(bindSql, bindSql.indexOf("$1"), c[1]);
                        }
                    }

                    // Valid exact-boundary bare repeat and genuinely covered repeat still match across both columns.
                    bindVariableService.clear();
                    for (String col : new String[]{"ts", "ts2"}) {
                        assertQuery("SELECT count() FROM t_repeat_caps WHERE " + col + " IN '2018-01-10T10:30;1s;1d;1024'")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\n1\n");
                        assertQuery("SELECT count() FROM t_repeat_caps WHERE " + col + " IN '[2018, 2018-01-10T10:30;1s;2s;100000]'")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\n1\n");
                        assertQuery("SELECT count() FROM t_repeat_caps WHERE " + col + " IN '[$today, 2018, 2018-01-10T10:30;1s;2s;100000]'")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\n2\n");
                    }
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(savedJitMode);
                setCurrentMicros(-1);
            }
            Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
        });
    }

    @Test
    public void testTickExprRepeatingDropAllowanceSql() throws Exception {
        assertMemoryLeak(() -> {
            final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
            final int savedJitMode = sqlExecutionContext.getJitMode();
            try {
                execute("""
                        CREATE TABLE t_repeat_drops (ts TIMESTAMP, ts2 TIMESTAMP, v INT, expr STRING)
                        TIMESTAMP(ts) PARTITION BY DAY
                        """);
                execute("""
                        INSERT INTO t_repeat_drops VALUES
                            ('2024-03-10T00:00:00.000000Z', '2024-03-10T00:00:00.000000Z', 1, '[$today..$now]T00:00:00;1s;2s;1500'),
                            ('2024-03-10T00:01:00.000000Z', '2024-03-10T00:01:00.000000Z', 2, '$today..$nowT00:00:00;30s;1m;1440'),
                            ('2024-03-10T06:59:58.000000Z', '2024-03-10T06:59:58.000000Z', 3, '2024-03-10T01:59:58@America/New_York;1s;2s;1500'),
                            ('2024-03-10T07:00:00.000000Z', '2024-03-10T07:00:00.000000Z', 4, '2024-03-[10]T02:00:00@America/New_York;1s;2s;1500'),
                            ('2024-03-11T12:00:00.000000Z', '2024-03-11T12:00:00.000000Z', 5, '[$today, 2024-03-10T01:59:58;1s;2s;1280]@America/New_York')
                        """);

                final String[][] cases = {
                        {"2024-03-10T00:01:00.000000Z", "[$today..$now]T00:00:00;1s;2s;1500", "v\n1\n2\n", "v\n3\n4\n5\n"},
                        {"2024-03-10T10:00:00.000000Z", "$today..$nowT00:00:00;30s;1m;1440", "v\n1\n2\n4\n", "v\n3\n5\n"},
                        {"2024-03-10T12:00:00.000000Z", "2024-03-10T01:59:58@America/New_York;1s;2s;1500", "v\n3\n", "v\n1\n2\n4\n5\n"},
                        {"2024-03-10T12:00:00.000000Z", "2024-03-[10]T02:00:00@America/New_York;1s;2s;1500", "v\n", "v\n1\n2\n3\n4\n5\n"},
                        {"2024-03-11T12:00:00.000000Z", "[$today, 2024-03-10T01:59:58;1s;2s;1280]@America/New_York", "v\n3\n5\n", "v\n1\n2\n4\n"},
                        {"2024-03-11T12:00:00.000000Z", "[$today, 2024-03-[10]T02:00:00;1s;2s;1500]@America/New_York", "v\n5\n", "v\n1\n2\n3\n4\n"}
                };

                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(jitMode);
                    for (String[] c : cases) {
                        setCurrentMicros(MicrosFormatUtils.parseTimestamp(c[0]));
                        for (String col : new String[]{"ts", "ts2"}) {
                            final boolean isEmptyIn = "v\n".equals(c[2]);
                            assertQuery("SELECT v FROM t_repeat_drops WHERE " + col + " IN '" + c[1] + "'")
                                    .noLeakCheck()
                                    .returns(c[2]);
                            if ("ts2".equals(col) && isEmptyIn) {
                                // Empty IN constant-folds ts2 NOT IN to TRUE, turning the plan into a full scan (size 5).
                                assertQuery("SELECT v FROM t_repeat_drops WHERE " + col + " NOT IN '" + c[1] + "'")
                                        .noLeakCheck()
                                        .expectSize()
                                        .returns(c[3]);
                            } else {
                                assertQuery("SELECT v FROM t_repeat_drops WHERE " + col + " NOT IN '" + c[1] + "'")
                                        .noLeakCheck()
                                        .returns(c[3]);
                            }

                            bindVariableService.clear();
                            bindVariableService.setStr(0, c[1]);
                            assertQuery("SELECT v FROM t_repeat_drops WHERE " + col + " IN $1")
                                    .noLeakCheck()
                                    .returns(c[2]);
                            assertQuery("SELECT v FROM t_repeat_drops WHERE " + col + " NOT IN $1")
                                    .noLeakCheck()
                                    .returns(c[3]);
                        }
                    }

                    // String column predicate exercises all 5 row expressions in one scan.
                    setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-03-10T00:01:00.000000Z"));
                    for (String col : new String[]{"ts", "ts2"}) {
                        assertQuery("SELECT v FROM t_repeat_drops WHERE " + col + " IN expr")
                                .noLeakCheck()
                                .returns("v\n1\n2\n3\n");
                        assertQuery("SELECT v FROM t_repeat_drops WHERE " + col + " NOT IN expr")
                                .noLeakCheck()
                                .returns("v\n4\n5\n");
                    }

                    // At 17:04:00Z, 1,025 intervals survive clipping and both literal and bind reject.
                    setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-03-10T17:04:00.000000Z"));
                    final String overLit = "SELECT v FROM t_repeat_drops WHERE ts IN '$today..$nowT00:00:00;30s;1m;1440'";
                    assertExceptionNoLeakCheck(overLit, overLit.indexOf('\''), "Date range expansion produces too many intervals (max 1024)");
                    bindVariableService.clear();
                    bindVariableService.setStr(0, "$today..$nowT00:00:00;30s;1m;1440");
                    final String overBind = "SELECT v FROM t_repeat_drops WHERE ts IN $1";
                    assertExceptionNoLeakCheck(overBind, overBind.indexOf("$1"), "Date range expansion produces too many intervals (max 1024)");
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(savedJitMode);
                setCurrentMicros(-1);
            }
            Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
        });
    }

    @Test
    public void testTickExprCircuitBreakerInterruptionSql() throws Exception {
        assertMemoryLeak(() -> {
            final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
            final long nowMicros = MicrosFormatUtils.parseTimestamp("2024-01-01T12:00:00.000000Z");
            setCurrentMicros(nowMicros);
            final String staticExpr = "2024-01-01T[00..23]:[00..59]";
            final String dynamicExpr = "$today..$today+1500d";
            final String boundOnlyExpr = "$todayT[09:00@+05:00]:[00..59].[00..24]";
            final StringBuilder slots600 = new StringBuilder("[$today..$today+2d]T[");
            for (int s = 0; s < 600; s++) {
                if (s > 0) {
                    slots600.append(',');
                }
                slots600.append("09:00");
            }
            slots600.append("];24h");
            final String multiSlotDynamicExpr = slots600.toString();
            final String repeatStaticExpr = "2024-01-01T00:00:00;2s;1s;1024";
            execute("""
                    CREATE TABLE t_cb AS (
                        SELECT
                            timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts,
                            timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts2,
                            '%s'::STRING expr_s
                        FROM long_sequence(24)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """.formatted(staticExpr));

            final AtomicLong clockMillis = new AtomicLong(0);
            final DefaultSqlExecutionCircuitBreakerConfiguration cbConfig = new DefaultSqlExecutionCircuitBreakerConfiguration() {
                @Override
                public int getCircuitBreakerThrottle() {
                    // Use the high server default to prove statefulThrowExceptionIfTrippedTimeThrottled()
                    // trips at 1,024 work units instead of waiting 2,000,000 calls.
                    return 2_000_000;
                }

                @Override
                public MillisecondClock getClock() {
                    return clockMillis::get;
                }

                @Override
                public long getQueryTimeout() {
                    return 60_000;
                }
            };

            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 0)) {
                for (boolean isCancel : new boolean[]{true, false}) {
                    try (NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(engine, cbConfig)) {
                        ctx.with(sqlExecutionContext.getSecurityContext(), bindVariableService, null, -1, breaker);
                        // Arm breaker in either cancelled or timed-out state
                        final Runnable armBreaker = () -> {
                            breaker.clear();
                            breaker.clearCancelSentinel();
                            clockMillis.set(0);
                            breaker.resetTimer();
                            if (isCancel) {
                                breaker.cancel();
                            } else {
                                clockMillis.set(120_000);
                            }
                        };

                        // 1. Direct CompiledTickExpression.validate(ctx) and init(ctx)+evaluate()+close()
                        for (String expr : new String[]{dynamicExpr, boundOnlyExpr, multiSlotDynamicExpr}) {
                            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(
                                    ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_MICRO),
                                    configuration, expr, 0, expr.length(), 0)) {
                                armBreaker.run();
                                try {
                                    compiled.validate(ctx);
                                    Assert.fail("Expected interruption from validate(ctx) for " + expr);
                                } catch (CairoException e) {
                                    Assert.assertTrue(expr, e.isInterruption());
                                    Assert.assertEquals(expr, isCancel, e.isCancellation());
                                }

                                armBreaker.run();
                                compiled.init(null, ctx);
                                final LongList evalOut = new LongList();
                                evalOut.add(3L, 4L);
                                try {
                                    compiled.evaluate(evalOut);
                                    Assert.fail("Expected interruption from evaluate() for " + expr);
                                } catch (CairoException e) {
                                    Assert.assertTrue(expr, e.isInterruption());
                                    Assert.assertEquals(expr, isCancel, e.isCancellation());
                                }
                                Assert.assertEquals(expr + " must unwind out", 2, evalOut.size());
                                Assert.assertEquals(3L, evalOut.getQuick(0));
                                Assert.assertEquals(4L, evalOut.getQuick(1));

                                // close() must reset circuitBreaker to NOOP so direct evaluate(out, now) works
                                compiled.close();
                                evalOut.clear();
                                compiled.evaluate(evalOut, nowMicros);
                                Assert.assertTrue(expr, evalOut.size() >= 2);
                            }
                        }

                        // 2. End-to-end SQL paths: static literal, NOT IN, OR IN, dynamic literal,
                        // bind var, row filter (JIT on/off), string column, and monotonic inversion.
                        for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                            ctx.setJitMode(jitMode);
                            for (String sql : new String[]{
                                    "SELECT count() FROM t_cb WHERE ts IN '" + staticExpr + "'",
                                    "SELECT count() FROM t_cb WHERE ts IN '" + repeatStaticExpr + "'",
                                    "SELECT count() FROM t_cb WHERE ts IN '" + multiSlotDynamicExpr + "'",
                                    "SELECT count() FROM t_cb WHERE ts NOT IN '" + staticExpr + "'",
                                    "SELECT count() FROM t_cb WHERE ts = '2024-01-02' OR ts IN '" + staticExpr + "'",
                                    "SELECT count() FROM t_cb WHERE ts IN '" + dynamicExpr + "'",
                                    "SELECT count() FROM t_cb WHERE ts2 IN '" + staticExpr + "'",
                                    "SELECT count() FROM t_cb WHERE ts2 IN '" + dynamicExpr + "'",
                                    "SELECT count() FROM t_cb WHERE ts IN expr_s",
                                    "SELECT count() FROM t_cb WHERE dateadd('h', 1, ts) IN '" + staticExpr + "'",
                                    "SELECT count() FROM t_cb WHERE dateadd('h', 1, ts) IN '" + dynamicExpr + "'"
                            }) {
                                bindVariableService.clear();
                                assertQueryInterrupted(sql, ctx, armBreaker, isCancel);
                            }

                            // Bind variable path
                            bindVariableService.clear();
                            bindVariableService.setStr(0, staticExpr);
                            assertQueryInterrupted("SELECT count() FROM t_cb WHERE ts IN $1", ctx, armBreaker, isCancel);
                            assertQueryInterrupted("SELECT count() FROM t_cb WHERE ts2 IN $1", ctx, armBreaker, isCancel);
                        }
                    }

                    // Worker-clone lazy compilation path (EqTimestampCompiledTickExprFunction.init)
                    try (NetworkSqlExecutionCircuitBreaker workerBreaker = new NetworkSqlExecutionCircuitBreaker(engine, cbConfig)) {
                        ctx.with(sqlExecutionContext.getSecurityContext(), bindVariableService, null, -1, workerBreaker);
                        bindVariableService.clear();
                        clockMillis.set(0);
                        workerBreaker.resetTimer();
                        ctx.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                        ctx.setCompilingWorkerClone(true);
                        try {
                            final String workerSql = "SELECT count() FROM t_cb WHERE ts2 IN '[$today," + staticExpr + "]'";
                            try (RecordCursorFactory factory = select(workerSql, ctx)) {
                                if (isCancel) {
                                    workerBreaker.cancel();
                                } else {
                                    clockMillis.set(120_000);
                                }
                                try (RecordCursor ignored = factory.getCursor(ctx)) {
                                    Assert.fail("Expected worker-clone interruption");
                                } catch (CairoException e) {
                                    Assert.assertTrue(e.isInterruption());
                                    Assert.assertEquals(isCancel, e.isCancellation());
                                }
                            }
                        } finally {
                            ctx.setCompilingWorkerClone(false);
                        }
                    }
                }

                // Fresh disarmed breaker: verify subsequent SQL execution succeeds cleanly across
                // interval scan and JIT/scalar row filters.
                try (NetworkSqlExecutionCircuitBreaker cleanBreaker = new NetworkSqlExecutionCircuitBreaker(engine, cbConfig)) {
                    bindVariableService.clear();
                    clockMillis.set(0);
                    cleanBreaker.resetTimer();
                    ctx.with(sqlExecutionContext.getSecurityContext(), bindVariableService, null, -1, cleanBreaker);
                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        ctx.setJitMode(jitMode);
                        for (String col : new String[]{"ts", "ts2"}) {
                            assertQuery("SELECT count() FROM t_cb WHERE " + col + " IN '" + staticExpr + "'")
                                    .noLeakCheck()
                                    .noRandomAccess()
                                    .expectSize()
                                    .withContext(ctx)
                                    .returns("count\n24\n");
                        }
                    }
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
            Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
        });
    }

    @Test
    public void testTickExprInSlotDurationAndPaddedBracketsSql() throws Exception {
        assertMemoryLeak(() -> {
            final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-15T12:00:00.000000Z"));
            execute("""
                    CREATE TABLE t_slot AS (
                        SELECT
                            timestamp_sequence('2025-01-15T00:00:00.000000Z', 3_600_000_000L) ts,
                            timestamp_sequence('2025-01-15T00:00:00.000000Z', 3_600_000_000L) ts2
                        FROM long_sequence(24)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);

            final String inSlotMultiPart = "[2020..2029]-[01..12]-[01..28]T[09:00;" + "1d".repeat(2_000) + "]";
            final String inSlotZeros = "[2020..2029]-[01..12]-[01..28]T[09:00;" + "0".repeat(4_000) + "4d]";
            final String paddedNumeric = "[2020..2029]-[01..12]-[01..28]T[" + "0".repeat(4_000) + "9]:00;4d";
            final String paddedTimeList = "[2020..2029]-[01..12]-[01..28]T[09:00" + " ".repeat(4_000) + "];4d";
            final String compiledStatic = "[$today," + inSlotMultiPart + "]";

            try {
                for (String expr : new String[]{inSlotMultiPart, inSlotZeros, paddedNumeric, paddedTimeList, compiledStatic}) {
                    assertQuery("SELECT count() FROM t_slot WHERE ts IN '" + expr + "'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Interval forward scan")
                            .returns("count\n24\n");
                    final int savedJit = sqlExecutionContext.getJitMode();
                    try {
                        for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                            sqlExecutionContext.setJitMode(jitMode);
                            assertQuery("SELECT count() FROM t_slot WHERE ts2 IN '" + expr + "'")
                                    .noLeakCheck()
                                    .noRandomAccess()
                                    .expectSize()
                                    .returns("count\n24\n");
                        }
                    } finally {
                        sqlExecutionContext.setJitMode(savedJit);
                    }
                }

                // Bind variables (STRING and VARCHAR)
                for (boolean isVarchar : new boolean[]{false, true}) {
                    setTickExprBindVariable(inSlotMultiPart, isVarchar);
                    assertQuery("SELECT count() FROM t_slot WHERE ts IN $1")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n24\n");
                    assertQuery("SELECT count() FROM t_slot WHERE ts2 IN $1")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n24\n");
                }

                // Per-row expression using rpad (in-slot ;duration under outer date brackets)
                assertQuery("""
                        SELECT count() FROM long_sequence(3)
                        WHERE '2025-01-15T12:00:00Z'::timestamp IN concat(
                            rpad(concat('[2020..2029]-[01..12]-[01..28]T[09:00;', left(x::string, 0)), 40_038, '1d'),
                            ']'
                        )
                        """)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n3\n");

                // Brackets after ';' inside a time-list slot fail on leaf 1
                assertExceptionNoLeakCheck(
                        "SELECT count() FROM t_slot WHERE ts IN '[2020..2029]-[01..12]-[01..28]T[09:00;1d][1..1]d'",
                        39,
                        "Expected number before unit '['"
                );
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
            Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
        });
    }

    @Test
    public void testTickExprSplitDurationPerRowZeroAllocation() throws Exception {
        assertMemoryLeak(() -> {
            final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
            final int rows = 10_000;
            final String shortSplit = "2025-01-01T[09:00;1h]30m";
            final String eightSlotSplit = "2025-01-01T[09:00;1h,10:00;1h,11:00;1h,12:00;1h,13:00;1h,14:00;1h,15:00;1h,16:00;1h]30m";
            final String long200Split = "2025-01-01T[09:00;" + "1m".repeat(90) + "]30m";
            final String repeatSplit = "2025-01-01T[09:00;1h]30m;1d;2";
            final String multiDateSplit = "2025-01-[01..02]T[09:00;1h]30m";

            execute("CREATE TABLE t_split_alloc AS ("
                    + "SELECT "
                    + "timestamp_sequence('2025-01-01T09:00:00.000000Z', 1_000L) ts, "
                    + "'" + shortSplit + "'::STRING s_short, "
                    + "'" + shortSplit + "'::VARCHAR v_short, "
                    + "'" + eightSlotSplit + "'::STRING s_8slot, "
                    + "'" + long200Split + "'::STRING s_200c, "
                    + "'" + repeatSplit + "'::STRING s_repeat, "
                    + "'" + multiDateSplit + "'::STRING s_2day "
                    + "FROM long_sequence(" + rows + "))");

            final String[] queries = {
                    "SELECT count() FROM t_split_alloc WHERE ts IN s_short",
                    "SELECT count() FROM t_split_alloc WHERE ts IN v_short",
                    "SELECT count() FROM t_split_alloc WHERE ts IN s_8slot",
                    "SELECT count() FROM t_split_alloc WHERE ts IN s_200c",
                    "SELECT count() FROM t_split_alloc WHERE ts IN s_repeat",
                    "SELECT count() FROM t_split_alloc WHERE ts IN s_2day"
            };

            try (TestUtils.ThreadMetricsScope<ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final ThreadMXBean bean = scope.getBean();
                final long tid = Thread.currentThread().threadId();
                for (String sql : queries) {
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int i = 0; i < 3; i++) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(rows, cursor.getRecord().getLong(0));
                                Assert.assertFalse(cursor.hasNext());
                            }
                        }
                        long leastAllocated = Long.MAX_VALUE;
                        for (int round = 0; round < 5; round++) {
                            final long before = bean.getThreadAllocatedBytes(tid);
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(rows, cursor.getRecord().getLong(0));
                                Assert.assertFalse(cursor.hasNext());
                            }
                            leastAllocated = Math.min(leastAllocated, bean.getThreadAllocatedBytes(tid) - before);
                            if (leastAllocated == 0L) {
                                break;
                            }
                        }
                        Assert.assertTrue(
                                sql + " allocated at least " + leastAllocated + " bytes across " + rows + " rows",
                                leastAllocated < 4_096
                        );
                    }
                }
            }
            Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
        });
    }

    @Test
    public void testTickExprLongDurationSuffixSqlAndCircuitBreaker() throws Exception {
        assertMemoryLeak(() -> {
            final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-15T12:00:00.000000Z"));
            execute("""
                    CREATE TABLE t_suf AS (
                        SELECT
                            timestamp_sequence('2025-01-15T00:00:00.000000Z', 3_600_000_000L) ts,
                            timestamp_sequence('2025-01-15T00:00:00.000000Z', 3_600_000_000L) ts2
                        FROM long_sequence(24)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);

            final String prefix = "2025-01-[01..28]T[00..23]:[00..59]";
            final String multiPartExpr = prefix + ";" + "1s".repeat(2_000);
            final String singlePartZerosExpr = prefix + ";" + "0".repeat(4_000) + "2000s";
            final String repeatPaddedExpr = prefix + ";2000s;" + "0".repeat(4_000) + "1d;1";

            try {
                // 1. Literal (designated interval scan + non-designated JIT/scalar row filters)
                for (String expr : new String[]{multiPartExpr, singlePartZerosExpr, repeatPaddedExpr}) {
                    assertQuery("SELECT count() FROM t_suf WHERE ts IN '" + expr + "'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Interval forward scan")
                            .returns("count\n24\n");
                    final int savedJit = sqlExecutionContext.getJitMode();
                    try {
                        for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                            sqlExecutionContext.setJitMode(jitMode);
                            assertQuery("SELECT count() FROM t_suf WHERE ts2 IN '" + expr + "'")
                                    .noLeakCheck()
                                    .noRandomAccess()
                                    .expectSize()
                                    .returns("count\n24\n");
                        }
                    } finally {
                        sqlExecutionContext.setJitMode(savedJit);
                    }
                }

                // 2. Bind variables (STRING and VARCHAR)
                for (boolean isVarchar : new boolean[]{false, true}) {
                    for (String expr : new String[]{multiPartExpr, singlePartZerosExpr}) {
                        setTickExprBindVariable(expr, isVarchar);
                        assertQuery("SELECT count() FROM t_suf WHERE ts IN $1")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\n24\n");
                        assertQuery("SELECT count() FROM t_suf WHERE ts2 IN $1")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\n24\n");
                    }
                }

                // 3. Per-row STRING expressions using rpad (1,023 leaves x ~100 KB suffix per row)
                assertQuery("""
                        SELECT count() FROM long_sequence(5)
                        WHERE '2025-01-15T00:10:00Z'::timestamp IN rpad(
                            concat('2025-01-[01..31]T00:[00..32];', left(x::string, 0)),
                            99_999,
                            '1s'
                        )
                        """)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n5\n");

                assertQuery("""
                        SELECT count() FROM long_sequence(5)
                        WHERE '2025-01-15T00:10:00Z'::timestamp IN concat(
                            rpad(concat('2025-01-[01..31]T00:[00..32];', left(x::string, 0)), 99_990, '0'),
                            '2000s'
                        )
                        """)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n5\n");

                // 4. Circuit breaker interrupts long durations below 1,024 leaves (including compiled calendar M runs).
                final AtomicLong clockMillis = new AtomicLong(0);
                final DefaultSqlExecutionCircuitBreakerConfiguration cbConfig = new DefaultSqlExecutionCircuitBreakerConfiguration() {
                    @Override
                    public int getCircuitBreakerThrottle() {
                        return 2_000_000;
                    }

                    @Override
                    public MillisecondClock getClock() {
                        return clockMillis::get;
                    }

                    @Override
                    public long getQueryTimeout() {
                        return 60_000;
                    }
                };
                final String belowLeafMaskExpr = "2025-01-[01..10]T00:00;" + "1s".repeat(2_048);
                final String compiledCalendarExpr = "$today;" + "1M".repeat(2_048);
                try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 0)) {
                    for (boolean isCancel : new boolean[]{true, false}) {
                        try (NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(engine, cbConfig)) {
                            ctx.with(sqlExecutionContext.getSecurityContext(), bindVariableService, null, -1, breaker);
                            final Runnable armBreaker = () -> {
                                breaker.clear();
                                breaker.clearCancelSentinel();
                                clockMillis.set(0);
                                breaker.resetTimer();
                                if (isCancel) {
                                    breaker.cancel();
                                } else {
                                    clockMillis.set(120_000);
                                }
                            };
                            assertQueryInterrupted("SELECT count() FROM t_suf WHERE ts IN '" + belowLeafMaskExpr + "'", ctx, armBreaker, isCancel);
                            // CompiledTickExpression.applyVariableDuration on calendar units completes cleanly when
                            // untripped and interrupts cleanly when tripped.
                            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(
                                    ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_MICRO),
                                    configuration, compiledCalendarExpr, 0, compiledCalendarExpr.length(), 0)) {
                                final LongList evalOut = new LongList();
                                if (isCancel) {
                                    breaker.clear();
                                    breaker.clearCancelSentinel();
                                    clockMillis.set(0);
                                    breaker.resetTimer();
                                    ctx.initNow();
                                    compiled.init(null, ctx);
                                    compiled.evaluate(evalOut);
                                    Assert.assertEquals(2, evalOut.size());
                                    final long todayStart = MicrosFormatUtils.parseTimestamp("2025-01-15T00:00:00.000000Z");
                                    Assert.assertEquals(todayStart, evalOut.getQuick(0));
                                    Assert.assertEquals(
                                            ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_MICRO).addMonths(todayStart, 2_048) - 1L,
                                            evalOut.getQuick(1)
                                    );
                                    evalOut.clear();
                                }
                                armBreaker.run();
                                compiled.init(null, ctx);
                                try {
                                    compiled.evaluate(evalOut);
                                    Assert.fail("Expected interruption from CompiledTickExpression.applyVariableDuration");
                                } catch (CairoException e) {
                                    Assert.assertTrue(e.isInterruption());
                                    Assert.assertEquals(isCancel, e.isCancellation());
                                }
                            }
                        }
                    }
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
            Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
        });
    }

    @Test
    public void testTickExprCalendarDurationWorkBudgetAndProbeBoundsBreaker() throws Exception {
        assertMemoryLeak(() -> {
            final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-15T12:00:00.000000Z"));
            execute("""
                    CREATE TABLE t_cal_dur AS (
                        SELECT
                            timestamp_sequence('2025-01-15T00:00:00.000000Z', 3_600_000_000L) ts,
                            timestamp_sequence('2025-01-15T00:00:00.000000Z', 3_600_000_000L) ts2
                        FROM long_sequence(24)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            try {
                // 1. Short rpad() and literal calendar durations exceeding maxExpandedLeaves fail fast with leaf-budget error.
                assertExceptionNoLeakCheck(
                        "SELECT count() FROM t_cal_dur WHERE ts IN rpad('2020-01-[01..28]T[00..23]:[00..59];2d', 100037, '1M-1M')",
                        42,
                        "Interval expansion exceeds maximum leaf count"
                );
                assertExceptionNoLeakCheck(
                        "SELECT count() FROM t_cal_dur WHERE ts IN '[$today..$today+4000000d];5d" + "1M-1M".repeat(2_000) + "'",
                        42,
                        "Interval expansion exceeds maximum leaf count"
                );

                // 2. Mixed calendar + long fixed tail folds fixed run in CompiledTickExpression and succeeds across JIT modes.
                final String mixedDyn = "[$today..$today+10d];1M" + "1s".repeat(4_000);
                final int savedJit = sqlExecutionContext.getJitMode();
                try {
                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(jitMode);
                        assertQuery("SELECT count() FROM t_cal_dur WHERE ts IN '" + mixedDyn + "'")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\n24\n");
                        assertQuery("SELECT count() FROM t_cal_dur WHERE ts2 IN '" + mixedDyn + "'")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\n24\n");
                    }
                } finally {
                    sqlExecutionContext.setJitMode(savedJit);
                }

                // 3. Monotonic inversion computeProbeBounds fails closed over budget and respects circuit breaker.
                final StringBuilder probeOnlyDup = new StringBuilder("[");
                for (int i = 0; i < 200; i++) {
                    if (i > 0) {
                        probeOnlyDup.append(',');
                    }
                    probeOnlyDup.append("$today");
                }
                probeOnlyDup.append("];").append("1s".repeat(2_000)).append(";1d;2");
                // Row 0 (2025-01-15T00:00:00 + 1s = 00:00:01) falls inside [00:00:00, 00:33:20).
                assertQuery("SELECT count() FROM t_cal_dur WHERE dateadd('s', 1, ts) IN '" + probeOnlyDup + "'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n1\n");

                final AtomicLong clockMillis = new AtomicLong(0);
                final DefaultSqlExecutionCircuitBreakerConfiguration cbConfig = new DefaultSqlExecutionCircuitBreakerConfiguration() {
                    @Override
                    public int getCircuitBreakerThrottle() {
                        return 2_000_000;
                    }

                    @Override
                    public MillisecondClock getClock() {
                        return clockMillis::get;
                    }

                    @Override
                    public long getQueryTimeout() {
                        return 60_000;
                    }
                };
                // Verify JIT serializer calls getMaxIntervalCount(maxCap, circuitBreaker) on an untripped query too.
                assertQuery("SELECT count() FROM t_cal_dur WHERE ts2 IN '$todayT[00:00,01:00]@America/New_York;1M-1M1h'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n2\n");

                final String zonedJitCalSql = "SELECT count() FROM t_cal_dur WHERE ts2 IN '$todayT[00:00,01:00]@America/New_York;"
                        + "1M-1M".repeat(1_024) + "'";
                final String monoProbeCalSql = "SELECT count() FROM t_cal_dur WHERE dateadd('s', 1, ts) IN '$today;"
                        + "1M-1M".repeat(1_024) + "'";
                try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 0)) {
                    // Deferred breaker: lets compileDurationParts() (2 checks for 2048 parts) finish and trips
                    // inside CompiledFilterIRSerializer -> getMaxIntervalCount() and WhereClauseParser -> computeProbeBounds().
                    final int[] deferredCalls = new int[1];
                    final SqlExecutionCircuitBreaker deferredBreaker = new NetworkSqlExecutionCircuitBreaker(engine, cbConfig) {
                        @Override
                        public void statefulThrowExceptionIfTripped() {
                            if (++deferredCalls[0] >= 3) {
                                throw CairoException.queryCancelled();
                            }
                        }

                        @Override
                        public void statefulThrowExceptionIfTrippedNoThrottle() {
                            statefulThrowExceptionIfTripped();
                        }

                        @Override
                        public void statefulThrowExceptionIfTrippedTimeThrottled() {
                            statefulThrowExceptionIfTripped();
                        }
                    };
                    try (NetworkSqlExecutionCircuitBreaker closeable = (NetworkSqlExecutionCircuitBreaker) deferredBreaker) {
                        ctx.with(sqlExecutionContext.getSecurityContext(), bindVariableService, null, -1, closeable);
                        for (String deferredSql : new String[]{zonedJitCalSql, monoProbeCalSql}) {
                            deferredCalls[0] = 0;
                            try {
                                try (RecordCursorFactory factory = select(deferredSql, ctx)) {
                                    factory.getCursor(ctx).close();
                                }
                                Assert.fail("Expected deferred compile-time interruption for: " + deferredSql);
                            } catch (CairoException e) {
                                Assert.assertTrue(e.isInterruption());
                                Assert.assertTrue(e.isCancellation());
                            }
                        }
                    }

                    for (boolean isCancel : new boolean[]{true, false}) {
                        try (NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(engine, cbConfig)) {
                            ctx.with(sqlExecutionContext.getSecurityContext(), bindVariableService, null, -1, breaker);
                            final Runnable armBreaker = () -> {
                                breaker.clear();
                                breaker.clearCancelSentinel();
                                clockMillis.set(0);
                                breaker.resetTimer();
                                if (isCancel) {
                                    breaker.cancel();
                                } else {
                                    clockMillis.set(120_000);
                                }
                            };
                            assertQueryInterrupted(zonedJitCalSql, ctx, armBreaker, isCancel);
                            assertQueryInterrupted(monoProbeCalSql, ctx, armBreaker, isCancel);
                        }
                    }
                }
            } finally {
                setCurrentMicros(-1);
            }
            Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
        });
    }

    @Test
    public void testTickExprOrWithEmptyFirstBranch() throws Exception {
        // A union starts from its first branch. When that branch selects nothing, the union is
        // the rest of the branches. 2024-01-02 is a Tuesday, not a Monday.
        assertMemoryLeak(() -> {
            createJanuaryAndSpringTable();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-01T12:00:00.000000Z"));
            try {
                final String january3 = "24\t2024-01-03T00:00:00.000000Z\t2024-01-03T23:00:00.000000Z";
                assertIntrinsicRowsInBothOrders("ts IN '2024-01-02#Mon'", " OR ", "ts IN '2024-01-03'", january3);
                assertIntrinsicRowsInBothOrders("ts IN '$today#Sat'", " OR ", "ts IN '2024-01-03'", january3);
                assertIntrinsicRowsInBothOrders(
                        "ts IN '2024-01-02#Mon'",
                        " OR ",
                        "ts IN '$today'",
                        "24\t2024-01-01T00:00:00.000000Z\t2024-01-01T23:00:00.000000Z"
                );
                assertIntrinsicRowsInBothOrders(
                        "ts IN '2024-01-02#Mon'",
                        " OR ",
                        "ts = '2024-01-03T05:00:00.000000Z'",
                        "1\t2024-01-03T05:00:00.000000Z\t2024-01-03T05:00:00.000000Z"
                );
                assertIntrinsicRowsInBothOrders(
                        "ts IN '2024-01-02#Mon'",
                        " OR ",
                        "ts = now()",
                        "1\t2024-01-01T12:00:00.000000Z\t2024-01-01T12:00:00.000000Z"
                );
                // a condition that selects nothing after the union still empties it
                assertIntrinsicRows("(ts IN '2024-01-02#Mon' OR ts IN '2024-01-03') AND ts IN '2024-01-04'", "0\t\t");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testTickExprParseErrorFails() throws Exception {
        // A tick expression that does not parse fails the query with the parser's message, at the
        // position of the expression, whether it comes as a literal, as a bind variable or as a
        // value of each row, rather than matching no row
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2024-01-02T00:00:00.000000Z', 3_600_000_000L) ts,
                               '2024-01-02T08:00@Bogus/Zone' s
                        FROM long_sequence(24)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String tickExpr = "2024-01-02T08:00@Bogus/Zone";
            final String error = "invalid timezone: Bogus/Zone";
            assertExceptionNoLeakCheck("SELECT count() FROM t WHERE ts IN '" + tickExpr + "'", 34, error);
            bindVariableService.clear();
            bindVariableService.setStr(0, tickExpr);
            // the interval scan
            assertExceptionNoLeakCheck("SELECT count() FROM t WHERE ts IN $1", 34, error);
            assertExceptionNoLeakCheck("SELECT count() FROM t WHERE ts NOT IN $1", 38, error);
            // the row filter
            assertExceptionNoLeakCheck("SELECT count() FROM t WHERE ts IN $1 OR ts = 0", 34, error);
            // a value of each row
            assertExceptionNoLeakCheck("SELECT count() FROM t WHERE ts IN s", 34, error);
            // An error that the parser places inside the value points at the bind variable, since the
            // value is not part of the SQL text
            final String rangeError = "Invalid date range: start is after end";
            assertExceptionNoLeakCheck("SELECT count() FROM t WHERE ts IN '[$tomorrow..$today]'", 34, rangeError);
            bindVariableService.setStr(0, "[$tomorrow..$today]");
            assertExceptionNoLeakCheck("SELECT count() FROM t WHERE ts IN $1", 34, rangeError);
            assertExceptionNoLeakCheck("SELECT count() FROM t WHERE ts IN $1 OR ts = 0", 34, rangeError);
            // A null bind variable is not an error, and matches no row. Neither is an expression that
            // selects nothing: 2024-01-02 is a Tuesday.
            for (String value : new String[]{null, "2024-01-02#Mon"}) {
                bindVariableService.setStr(0, value);
                for (String sql : new String[]{"SELECT count() FROM t WHERE ts IN $1", "SELECT count() FROM t WHERE ts IN $1 OR ts = 0"}) {
                    assertQuery(sql)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n0\n");
                }
            }
            // and excluding nothing keeps every row
            bindVariableService.setStr(0, "2024-01-02#Mon");
            assertQuery("SELECT count() FROM t WHERE ts NOT IN $1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n24\n");
        });
    }

    @Test
    public void testTickExprThatExpandsToNothingInRowFilter() throws Exception {
        // A tick expression with no interval at all, here a day filter that drops its only day,
        // never matches: IN folds to false and NOT IN to true, and the enclosing OR folds around
        // them, with the JIT on and off. IN alone leaves no row to scan, NOT IN and the OR of NOT IN
        // no filter, and the OR of IN only the other condition in the row filter.
        assertMemoryLeak(() -> {
            // hourly rows from 2024-01-01T00:00 to 2024-01-04T23:00, in ts and in ts2
            execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts,
                               timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts2
                        FROM long_sequence(96)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(mode);
                    assertFilterRows("ts IN '2024-01-02#Mon' OR ts > '2030-01-01'", "filter: 2030-01-01T00:00:00.000000Z<ts", "0\t\t");
                    assertFilterRows("ts NOT IN '2024-01-02#Mon' OR ts > '2030-01-01'", "filter: null", "96\t2024-01-01T00:00:00.000000Z\t2024-01-04T23:00:00.000000Z");
                    assertFilterRows("ts2 IN '2024-01-02#Mon'", "Empty table", "0\t\t");
                    assertFilterRows("ts2 NOT IN '2024-01-02#Mon'", "filter: null", "96\t2024-01-01T00:00:00.000000Z\t2024-01-04T23:00:00.000000Z");
                    assertFilterRows(
                            "(ts IN '2024-01-02#Mon' OR ts IN '2024-01-03') AND ts IN '2024-01-[03..04]'",
                            "Interval forward scan",
                            "24\t2024-01-03T00:00:00.000000Z\t2024-01-03T23:00:00.000000Z"
                    );
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testTickRangeBetweenFixedDatesSelectsAsBindVariable() throws Exception {
        // With a merge after every 8 intervals and a limit of 16, a literal with a range of date
        // variables between two fixed dates selects the rows that the same text selects as a bind
        // variable, and fails where it fails, with the same error. On 2025-01-10 the ten days of the
        // range to today hold the 15 minutes of 2025-01-10, so 2024-12-01 and the range keep 22 rows.
        // On 2025-01-20 the range holds none of them, and 2024-12-01, the range and the 15 minutes
        // are 17 intervals once the parser reaches the minutes, after the range. The literal counted
        // the minutes with the range, at the check after its first day, and failed on both days.
        setProperty(PropertyKey.CAIRO_SQL_INTERVAL_INCREMENTAL_MERGE_THRESHOLD, 8);
        setProperty(PropertyKey.CAIRO_SQL_INTERVAL_MAX_INTERVALS_AFTER_MERGE, 16);
        final String tickExpr = "[2024-12-01, $today-9d..$today, 2025-01-10T[00..14]:00]";
        final String sql = "SELECT count(), min(ts), max(ts) FROM t WHERE ts IN '" + tickExpr + "'";
        final String bindSql = "SELECT count(), min(ts), max(ts) FROM t WHERE ts IN $1";
        final String expected = "count\tmin\tmax\n22\t2024-12-01T09:30:00.000000Z\t2025-01-10T10:30:00.000000Z\n";
        final String error = "Bracket expansion produces too many intervals (max 16)";
        assertMemoryLeak(() -> {
            createLongRangeTable("TIMESTAMP");
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-10T12:00:00.000000Z"));
            try {
                try (RecordCursorFactory factory = select(sql)) {
                    assertFactory(factory)
                            .withContext(sqlExecutionContext)
                            .noRandomAccess()
                            .expectSize()
                            .returns(expected);
                    // the factory runs ten days later
                    setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-20T12:00:00.000000Z"));
                    assertRunFails(factory, sql, sql.indexOf('\''), error);
                }
                assertExceptionNoLeakCheck(sql, sql.indexOf('\''), error);
                bindVariableService.clear();
                bindVariableService.setStr(0, tickExpr);
                assertExceptionNoLeakCheck(bindSql, -1, error);
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-10T12:00:00.000000Z"));
                assertQuery(bindSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns(expected);
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testTickValueThatFailsWhenQueryCompilesKeepsJit() throws Exception {
        // The JIT compiler opens the interval scan of a filter as the query compiles, which parses a
        // bind variable that is set by then, and runs a scalar sub-query, with the filters of its
        // own. A value that does not parse, one with more intervals than the limit, and a range that
        // starts after it ends at the "now" of the compile fail nothing there, and the filter keeps
        // the JIT. The query fails on such a value when it runs, and returns the rows of the value
        // it runs with.
        final int jitMode = sqlExecutionContext.getJitMode();
        assertMemoryLeak(() -> {
            createContextTables();
            final String jitFilter = JitUtil.isJitSupported() ? "Async JIT Filter" : "Async Filter";
            final String sql = "SELECT count() FROM t WHERE ts IN $1 AND s = 'a'";
            final String subQuerySql = "SELECT count() FROM t WHERE ts > (SELECT min(ts) FROM t WHERE now() IN $1) AND s = 'a'";
            try {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                for (boolean isVarchar : new boolean[]{false, true}) {
                    // the value at the compile, the error of the query that runs with it at 12:00, if
                    // any, and the count at 12:00 with the value, or after the error, with the range
                    // from 09:30 to "now", which holds 11:00, on an odd hour
                    for (String[] value : new String[][]{
                            {"garbage", "Invalid date: garbage", "1"},
                            {"[$today..$today + 2000d]T09:00", "Date range expansion produces too many intervals (max 1024)", "1"},
                            {"$today + 570m..$now", null, "1"},
                            {null, null, "0"}
                    }) {
                        setTickExprBindVariable(value[0], isVarchar);
                        // the context keeps 03:00, and the clock says 12:00
                        setCurrentMicros(NOW_0300);
                        currentMicros = NOW_1200;
                        try (RecordCursorFactory factory = select(sql)) {
                            sqlExecutionContext.initNow();
                            if (value[1] != null) {
                                assertRunFails(factory, sql, sql.indexOf("$1"), value[1]);
                                setTickExprBindVariable("$today + 570m..$now", isVarchar);
                            }
                            assertFactory(factory)
                                    .withContext(sqlExecutionContext)
                                    .noRandomAccess()
                                    .expectSize()
                                    .returns("count\n" + value[2] + "\n");
                            assertPlanContains(factory, jitFilter);
                        }
                    }

                    // the sub-query runs as the JIT compiler opens the interval scan
                    for (String value : new String[]{"garbage", "$today + 570m..$now"}) {
                        setTickExprBindVariable(value, isVarchar);
                        setCurrentMicros(NOW_0300);
                        currentMicros = NOW_1200;
                        try (RecordCursorFactory factory = select(subQuerySql)) {
                            sqlExecutionContext.initNow();
                            setTickExprBindVariable("$today + 570m..$now", isVarchar);
                            assertPlanContains(factory, jitFilter);
                            // "now" is in the range at 12:00, so the sub-query returns the first
                            // row, at 00:00 with s = 'b', and the query counts every row with
                            // s = 'a', one on each odd hour of the four days
                            assertFactory(factory)
                                    .withContext(sqlExecutionContext)
                                    .noRandomAccess()
                                    .expectSize()
                                    .returns("count\n48\n");
                        }
                    }
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(jitMode);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testTimeListWithTimezoneAndDayFilter() throws Exception {
        // The day filter judges the slots of a time list by their local day. 2024-01-02 is a
        // Tuesday, and 08:00 in Tokyo on that day is 2024-01-01T23:00Z, a Monday.
        assertMemoryLeak(() -> {
            createHourlyTable();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z"));
            try {
                final String expectedRow = "1\t2024-01-01T23:00:00.000000Z\t2024-01-01T23:00:00.000000Z";
                // without a date variable, the literal goes through the parser too
                assertTickExprMatches("2024-01-[02..04]T[08:00]@Asia/Tokyo#Tue", expectedRow);
                assertTickExprBindVariableMatches("2024-01-[02..04]T[08:00]@Asia/Tokyo#Tue", expectedRow);
                // $today is Tuesday 2024-01-02
                assertTickExprMatches("[$today..$today+2d]T[08:00]@Asia/Tokyo#Tue", expectedRow);
                assertTickExprBindVariableMatches("[$today..$today+2d]T[08:00]@Asia/Tokyo#Tue", expectedRow);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testUnknownDurationUnitFailsInEveryContext() throws Exception {
        // A literal with a duration unit that the timestamp drivers do not add fails the query as it
        // compiles, wherever the query holds it, at the position of the literal. A bind variable
        // with the expression fails the query the same way when it runs.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts,
                               (CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END)::SYMBOL s
                        FROM long_sequence(96)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            try {
                // ? stands for the tick expression
                for (String query : new String[]{
                        "WITH c AS (SELECT * FROM t WHERE ts IN ?) SELECT count() FROM c",
                        "SELECT count() FROM (SELECT * FROM t WHERE ts IN ?)",
                        "SELECT count() FROM (SELECT * FROM t WHERE ts IN ?) a JOIN t b ON a.s = b.s",
                        "SELECT count() FROM t a JOIN (SELECT * FROM t WHERE ts IN ?) b ON a.s = b.s",
                        "SELECT ts FROM t WHERE ts IN ? UNION SELECT ts FROM t",
                        "SELECT ts FROM t UNION SELECT ts FROM t WHERE ts IN ?",
                        "SELECT * FROM t WHERE ts IN ? LATEST ON ts PARTITION BY s",
                        "SELECT ts, count() FROM t WHERE ts IN ? SAMPLE BY 1h",
                        "SELECT ts, row_number() OVER (PARTITION BY s ORDER BY ts) FROM t WHERE ts IN ?",
                        "SELECT * FROM t WHERE ts IN ? ORDER BY ts LIMIT -1"
                }) {
                    final String literal = query.replace("?", "'$today;1x'");
                    assertExceptionNoLeakCheck(literal, literal.indexOf('\''), "Invalid duration unit: x");
                    final String bind = query.replace("?", "$1");
                    bindVariableService.clear();
                    bindVariableService.setStr(0, "$today;1x");
                    assertExceptionNoLeakCheck(bind, bind.indexOf("$1"), "Invalid duration unit: x");
                    bindVariableService.clear();
                }
                // EXPLAIN compiles the query without running it
                final String explain = "EXPLAIN SELECT * FROM t WHERE ts IN '$today;1x'";
                assertExceptionNoLeakCheck(explain, explain.indexOf('\''), "Invalid duration unit: x");
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testUnknownDurationUnitFailsOnEveryTimestampType() throws Exception {
        // A literal with a duration unit that the timestamp drivers do not add fails the query on a
        // designated nanosecond timestamp, a nullable timestamp, and a DATE, which IN compares as a
        // microsecond timestamp. The literal matched every row before $today, and the rows where
        // the nullable column is NULL, which a timestamp stores as its smallest value. A bind
        // variable, and a value of a row, with the expression fail the query when it runs.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tn (ts TIMESTAMP_NS, ts2 TIMESTAMP, d DATE, s STRING, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tn VALUES
                    ('2024-01-01T09:00:00.000000000Z', '2024-01-01T09:00:00.000000Z', '2024-01-01T09:00:00.000Z', '$today;1x', '$today;1x'),
                    ('2024-01-02T00:30:00.000000000Z', '2024-01-02T00:30:00.000000Z', '2024-01-02T00:30:00.000Z', '$today;1x', '$today;1x'),
                    ('2024-01-02T09:00:00.000000000Z', NULL, NULL, '$today;1x', '$today;1x')
                    """);
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            try {
                // the first hour of $today holds the row at 00:30, and not the NULL
                for (String[] column : new String[][]{
                        {"ts", "1\t2024-01-02T00:30:00.000000000Z\t2024-01-02T00:30:00.000000000Z"},
                        {"ts2", "1\t2024-01-02T00:30:00.000000Z\t2024-01-02T00:30:00.000000Z"},
                        {"d", "1\t2024-01-02T00:30:00.000Z\t2024-01-02T00:30:00.000Z"}
                }) {
                    final String query = "SELECT count(), min(" + column[0] + "), max(" + column[0] + ") FROM tn WHERE " + column[0] + " IN ";
                    final String literal = query + "'$today;1x'";
                    assertExceptionNoLeakCheck(literal, literal.indexOf('\''), "Invalid duration unit: x");
                    assertQuery(query + "'$today;1h'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\tmin\tmax\n" + column[1] + "\n");
                    for (boolean isVarchar : new boolean[]{false, true}) {
                        setTickExprBindVariable("$today;1x", isVarchar);
                        assertExceptionNoLeakCheck(query + "$1", query.length(), "Invalid duration unit: x");
                        setTickExprBindVariable("$today;1h", isVarchar);
                        assertQuery(query + "$1")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\tmin\tmax\n" + column[1] + "\n");
                    }
                    bindVariableService.clear();
                }
                for (String column : new String[]{"s", "vc"}) {
                    final String sql = "SELECT count() FROM tn WHERE ts IN " + column;
                    assertExceptionNoLeakCheck(sql, sql.lastIndexOf(' ') + 1, "Invalid duration unit: x");
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testUnknownDurationUnitFailsWhateverTheData() throws Exception {
        // A literal with a duration unit that the timestamp drivers do not add fails the query as it
        // compiles, without reading data, on an empty table and on one of a single row, and before
        // the interval limit. A prepared query fails on the run that binds such an expression, and
        // keeps working on the runs before and after it.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE empty_table (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE single_row (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO single_row VALUES ('2024-01-01T09:00:00.000000Z')");
            createHourlyTable();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            try {
                for (String table : new String[]{"empty_table", "single_row"}) {
                    final String sql = "SELECT count() FROM " + table + " WHERE ts IN '$today;1x'";
                    assertExceptionNoLeakCheck(sql, sql.indexOf('\''), "Invalid duration unit: x");
                }
                // 09:00 on 2,001 days, more intervals than the limit of 1,024
                final String overLimit = "[$today..$today + 2000d]T09:00;1x";
                assertQueryFails("SELECT count() FROM t WHERE ts IN '" + overLimit + "'", overLimit, "Invalid duration unit: x");
                bindVariableService.clear();
                bindVariableService.setStr(0, overLimit);
                assertQueryFails("SELECT count() FROM t WHERE ts IN $1", overLimit, "Invalid duration unit: x");

                final String firstHour = "count\tmin\tmax\n1\t2024-01-02T00:00:00.000000Z\t2024-01-02T00:00:00.000000Z\n";
                final String prepared = "SELECT count(), min(ts), max(ts) FROM t WHERE ts IN $1";
                bindVariableService.setStr(0, "$today;1h");
                try (RecordCursorFactory factory = select(prepared)) {
                    assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns(firstHour);
                    bindVariableService.setStr(0, "$today;1x");
                    try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("the run with $today;1x should fail");
                    } catch (SqlException | CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "Invalid duration unit: x");
                        Assert.assertEquals(prepared.indexOf("$1"), e.getPosition());
                    }
                    bindVariableService.setStr(0, "$today;1h");
                    assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns(firstHour);
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testUnknownDurationUnitLiteralFailsWhenQueryCompiles() throws Exception {
        // A duration unit that the timestamp drivers do not add, such as a typo of one that they do,
        // fails a literal as the query compiles, with the error that a bind variable with the same
        // expression fails the query with when it runs. The literal selected every row before the
        // start of its time part. The units that the drivers add keep their meaning, and the table
        // keeps answering after each failure.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts,
                               timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts2
                        FROM long_sequence(96)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                // h is hours, d days, M months and m minutes, s seconds
                final String firstHour = "1\t2024-01-02T00:00:00.000000Z\t2024-01-02T00:00:00.000000Z";
                for (String[] known : new String[][]{
                        {"$today;1h", firstHour},
                        {"$today;2d", "48\t2024-01-02T00:00:00.000000Z\t2024-01-03T23:00:00.000000Z"},
                        {"$today;1M", "72\t2024-01-02T00:00:00.000000Z\t2024-01-04T23:00:00.000000Z"},
                        {"$today;1m", firstHour},
                        {"$NOW;1s", "1\t2024-01-02T10:00:00.000000Z\t2024-01-02T10:00:00.000000Z"}
                }) {
                    assertTickExprMatches(known[0], known[1]);
                    assertTickExprBindVariableMatches(known[0], known[1]);
                }
                for (String[] tickExpr : new String[][]{
                        {"$today;1x", "x"},
                        {"$now;1H", "H"},
                        {"$today;2D", "D"},
                        {"[$today]T09:00;1x", "x"},
                        {"$today@Europe/London;1x", "x"},
                        {"$today#Tue;1x", "x"},
                        {"[$yesterday..$today];1x", "x"},
                        {"$NOW;1S", "S"}
                }) {
                    final String expectedError = "Invalid duration unit: " + tickExpr[1];
                    for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(mode);
                        // the interval scan, NOT IN, an OR that the scan takes, another timestamp
                        // column, and a dateadd() of the designated timestamp, above it and below it
                        assertLiteralFailsWhenQueryCompiles(tickExpr[0], expectedError);
                        // an OR that leaves the IN in the row filter
                        final String sql = "SELECT count() FROM t WHERE ts IN '" + tickExpr[0] + "' OR ts > '2030-01-01'";
                        try (RecordCursorFactory ignore = select(sql)) {
                            Assert.fail("compiled: " + sql);
                        } catch (SqlException e) {
                            TestUtils.assertEquals(sql, expectedError, e.getFlyweightMessage());
                            Assert.assertEquals(sql, sql.indexOf('\''), e.getPosition());
                        }
                    }
                    sqlExecutionContext.setJitMode(jitMode);
                    for (boolean isVarchar : new boolean[]{false, true}) {
                        setTickExprBindVariable(tickExpr[0], isVarchar);
                        for (String sql : new String[]{
                                "SELECT count() FROM t WHERE ts IN $1",
                                "SELECT count() FROM t WHERE ts IN $1 OR ts > '2030-01-01'",
                                "SELECT count() FROM t WHERE ts2 IN $1"
                        }) {
                            assertExceptionNoLeakCheck(sql, sql.indexOf("$1"), expectedError);
                        }
                    }
                    bindVariableService.clear();
                    assertIntrinsicRows("ts IN '$today;1h'", firstHour);
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(jitMode);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testUnknownOffsetUnitFailsInEveryContext() throws Exception {
        // A literal with a date variable offset unit that the timestamp drivers do not add fails the
        // query as it compiles, wherever the query holds it, at the position of the unit, and EXPLAIN
        // fails the same way without running the query. A bind variable with the expression fails the
        // query when it runs.
        assertMemoryLeak(() -> {
            createContextTables();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            try {
                assertTickExprFailsInEveryContext(
                        "$now - 1H", 8, "Invalid time unit: H", "$now - 1H", "Invalid time unit: H"
                );
                assertTickExprFailsInEveryContext(
                        "[$today, $tomorrow + 1x]", 13, "Invalid time unit: x",
                        "[$today, $tomorrow + 1x]", "Invalid time unit: x"
                );
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testUnknownOffsetUnitFailsOnEveryTimestampType() throws Exception {
        // A literal with a date variable offset unit that the timestamp drivers do not add fails the
        // query on a designated nanosecond timestamp, a nullable microsecond or nanosecond timestamp,
        // and a nullable DATE, with parallel filtering on and off. The literal previously evaluated to
        // [LONG_NULL, LONG_NULL], so IN matched NULL rows and NOT IN dropped them. A bind variable, and
        // a STRING or VARCHAR column value, fail the query when it runs.
        final boolean isParallelFilterEnabled = sqlExecutionContext.isParallelFilterEnabled();
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE tn (ts TIMESTAMP_NS, ts2 TIMESTAMP, ts2_ns TIMESTAMP_NS,"
                            + " d DATE, s STRING, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY"
            );
            execute(
                    "INSERT INTO tn VALUES"
                            + " ('2024-01-01T09:00:00.000000000Z', '2024-01-01T09:00:00.000000Z',"
                            + " '2024-01-01T09:00:00.000000000Z', '2024-01-01T09:00:00.000Z',"
                            + " '$now - 1H', '$now - 1H'),"
                            + " ('2024-01-02T09:00:00.000000000Z', '2024-01-02T09:00:00.000000Z',"
                            + " '2024-01-02T09:00:00.000000000Z', '2024-01-02T09:00:00.000Z',"
                            + " '$now - 1H', '$now - 1H'),"
                            + " ('2024-01-02T10:00:00.000000000Z', NULL, NULL, NULL, '$now - 1H', '$now - 1H')"
            );
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            try {
                for (boolean isParallel : new boolean[]{true, false}) {
                    sqlExecutionContext.setParallelFilterEnabled(isParallel);
                    for (String[] column : new String[][]{
                            {"ts", "1\t2024-01-02T09:00:00.000000000Z\t2024-01-02T09:00:00.000000000Z"},
                            {"ts2", "1\t2024-01-02T09:00:00.000000Z\t2024-01-02T09:00:00.000000Z"},
                            {"ts2_ns", "1\t2024-01-02T09:00:00.000000000Z\t2024-01-02T09:00:00.000000000Z"},
                            {"d", "1\t2024-01-02T09:00:00.000Z\t2024-01-02T09:00:00.000Z"}
                    }) {
                        final String col = column[0];
                        final String query = "SELECT count(), min(" + col + "), max(" + col + ") FROM tn WHERE " + col;
                        final String inLiteral = query + " IN '$now - 1H'";
                        assertExceptionNoLeakCheck(inLiteral, inLiteral.indexOf('\'') + 8, "Invalid time unit: H");
                        final String notIn = query + " NOT IN '$now - 1H'";
                        assertExceptionNoLeakCheck(notIn, notIn.indexOf('\'') + 8, "Invalid time unit: H");
                        assertQuery(query + " IN '$now - 1h'")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\tmin\tmax\n" + column[1] + "\n");
                        for (boolean isVarchar : new boolean[]{false, true}) {
                            setTickExprBindVariable("$now - 1H", isVarchar);
                            assertExceptionNoLeakCheck(query + " IN $1", query.length() + 4, "Invalid time unit: H");
                            setTickExprBindVariable("$now - 1h", isVarchar);
                            assertQuery(query + " IN $1")
                                    .noLeakCheck()
                                    .noRandomAccess()
                                    .expectSize()
                                    .returns("count\tmin\tmax\n" + column[1] + "\n");
                        }
                        bindVariableService.clear();
                    }
                    for (String column : new String[]{"s", "vc"}) {
                        final String sql = "SELECT count() FROM tn WHERE ts IN " + column;
                        assertExceptionNoLeakCheck(sql, sql.lastIndexOf(' ') + 1, "Invalid time unit: H");
                        final String sqlTs2 = "SELECT count() FROM tn WHERE ts2 IN " + column;
                        assertExceptionNoLeakCheck(sqlTs2, sqlTs2.lastIndexOf(' ') + 1, "Invalid time unit: H");
                    }
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setParallelFilterEnabled(isParallelFilterEnabled);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testUnknownOffsetUnitFailsWhateverTheData() throws Exception {
        // A literal with a date variable offset unit that the timestamp drivers do not add fails the
        // query as it compiles, without reading data, on an empty table and on one of a single row, and
        // before a runtime range expansion limit. A prepared query fails on the run that binds such an
        // expression, and keeps working on the runs before and after it.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE empty_table (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE single_row (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO single_row VALUES ('2024-01-01T09:00:00.000000Z', NULL)");
            createHourlyTable();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            try {
                for (String table : new String[]{"empty_table", "single_row"}) {
                    for (String column : new String[]{"ts", "ts2"}) {
                        final String sql = "SELECT count() FROM " + table + " WHERE " + column + " IN '$now - 1H'";
                        assertExceptionNoLeakCheck(sql, sql.indexOf('\'') + 8, "Invalid time unit: H");
                    }
                }
                final String overLimit = "[$now - 1H, $today..$today + 2000d]T09:00";
                final String overLimitSql = "SELECT count() FROM t WHERE ts IN '" + overLimit + "'";
                assertExceptionNoLeakCheck(overLimitSql, overLimitSql.indexOf('\'') + 8, "Invalid time unit: H");
                bindVariableService.clear();
                bindVariableService.setStr(0, overLimit);
                assertQueryFails("SELECT count() FROM t WHERE ts IN $1", overLimit, "Invalid time unit: H");

                final String nineAm = "count\tmin\tmax\n1\t2024-01-02T09:00:00.000000Z\t2024-01-02T09:00:00.000000Z\n";
                final String prepared = "SELECT count(), min(ts), max(ts) FROM t WHERE ts IN $1";
                bindVariableService.setStr(0, "$now - 1h");
                try (RecordCursorFactory factory = select(prepared)) {
                    assertFactory(factory)
                            .withContext(sqlExecutionContext)
                            .noRandomAccess()
                            .expectSize()
                            .returns(nineAm);
                    bindVariableService.setStr(0, "$now - 1H");
                    try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("the run with $now - 1H should fail");
                    } catch (SqlException | CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "Invalid time unit: H");
                        Assert.assertEquals(prepared.indexOf("$1"), e.getPosition());
                    }
                    bindVariableService.setStr(0, "$now - 1h");
                    assertFactory(factory)
                            .withContext(sqlExecutionContext)
                            .noRandomAccess()
                            .expectSize()
                            .returns(nineAm);
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testUnknownOffsetUnitLiteralFailsWhenQueryCompiles() throws Exception {
        // A date variable offset unit that the timestamp drivers do not add, such as an uppercase or
        // typo'd unit (H, Y, S, W, x), fails a literal as the query compiles, with the error that a bind
        // variable with the same expression fails the query with when it runs. Previously, the literal
        // evaluated to [LONG_NULL, LONG_NULL], so IN matched NULL rows on nullable timestamp columns and
        // NOT IN dropped them, while a range like $now - 1H..$now matched every row up to now. Known
        // uppercase units (D, BD, M, T) keep their meaning, and the table keeps answering after failure.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts,
                               CASE WHEN x <= 2 THEN NULL::TIMESTAMP
                                    ELSE timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L)
                               END ts2
                        FROM long_sequence(96)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                // D is days, BD business days, M months, T milliseconds, h hours
                final String nineAm = "1\t2024-01-02T09:00:00.000000Z\t2024-01-02T09:00:00.000000Z";
                for (String[] known : new String[][]{
                        {"$now - 1h", nineAm},
                        {"$today + 1D", "24\t2024-01-03T00:00:00.000000Z\t2024-01-03T23:00:00.000000Z"},
                        {"$today + 1BD", "24\t2024-01-03T00:00:00.000000Z\t2024-01-03T23:00:00.000000Z"},
                        {"$today..$today + 1M", "72\t2024-01-02T00:00:00.000000Z\t2024-01-04T23:00:00.000000Z"},
                        {"$NOW - 0T", "1\t2024-01-02T10:00:00.000000Z\t2024-01-02T10:00:00.000000Z"}
                }) {
                    assertTickExprMatches(known[0], known[1]);
                    assertTickExprBindVariableMatches(known[0], known[1]);
                }
                // On ts2 (which has 2 NULL rows), known '$now - 1h' matches 1 row under IN and 95 under NOT IN
                assertQuery("SELECT count() FROM t WHERE ts2 IN '$now - 1h'")
                        .noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
                assertQuery("SELECT count() FROM t WHERE ts2 NOT IN '$now - 1h'")
                        .noLeakCheck().noRandomAccess().expectSize().returns("count\n95\n");

                for (String[] tickExpr : new String[][]{
                        {"$now - 1H", "H", "8"},
                        {"$today + 1Y", "Y", "10"},
                        {"$NOW - 1S", "S", "8"},
                        {"$today - 1W", "W", "10"},
                        {"$today + 1x", "x", "10"},
                        {"$now - 0H", "H", "8"},
                        {"[$now - 1H]T09:00", "H", "8"},
                        {"$today + 1x@Europe/London", "x", "10"},
                        {"$today + 1x#Tue", "x", "10"},
                        {"$now - 1H..$now", "H", "8"},
                        {"[$yesterday..$today + 1x]", "x", "10"},
                        {"[$today, $now - 1H]", "H", "8"}
                }) {
                    final String expectedError = "Invalid time unit: " + tickExpr[1];
                    final int offset = Integer.parseInt(tickExpr[2]);
                    for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(mode);
                        assertLiteralFailsWhenQueryCompiles(tickExpr[0], offset, expectedError);
                        for (String sql : new String[]{
                                "SELECT count() FROM t WHERE ts2 NOT IN '" + tickExpr[0] + "'",
                                "SELECT count() FROM t WHERE ts2 IN '" + tickExpr[0] + "' OR ts > '2030-01-01'",
                                "SELECT count() FROM t WHERE ts IN '" + tickExpr[0] + "' OR ts > '2030-01-01'"
                        }) {
                            try (RecordCursorFactory ignore = select(sql)) {
                                Assert.fail("compiled: " + sql);
                            } catch (SqlException e) {
                                TestUtils.assertEquals(sql, expectedError, e.getFlyweightMessage());
                                Assert.assertEquals(sql, sql.indexOf('\'') + offset, e.getPosition());
                            }
                        }
                    }
                    sqlExecutionContext.setJitMode(jitMode);
                    for (boolean isVarchar : new boolean[]{false, true}) {
                        setTickExprBindVariable(tickExpr[0], isVarchar);
                        for (String sql : new String[]{
                                "SELECT count() FROM t WHERE ts IN $1",
                                "SELECT count() FROM t WHERE ts IN $1 OR ts > '2030-01-01'",
                                "SELECT count() FROM t WHERE ts2 IN $1",
                                "SELECT count() FROM t WHERE ts2 NOT IN $1"
                        }) {
                            assertExceptionNoLeakCheck(sql, sql.indexOf("$1"), expectedError);
                        }
                    }
                    bindVariableService.clear();
                    assertIntrinsicRows("ts IN '$now - 1h'", nineAm);
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(jitMode);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testCalendarDurationValidatesOncePerSqlQuery() throws Exception {
        // Multi-slot TICK calendar expressions with a duration must validate the duration once per
        // expansion (and 0 times in Phase 6 compilation after Phase 3c compileDurationParts()) across
        // SQL literals, reused factories, and bind variables on TIMESTAMP and TIMESTAMP_NS tables.
        useTickCalendar();
        assertMemoryLeak(() -> {
            final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
            final long fridayNoon = MicrosFormatUtils.parseTimestamp("2025-01-24T12:00:00.000000Z");
            final String parseFirstExpr = "[$today, 2025-01-24T[00..23]:[00..59]:00]#XNYS;1h30m15s";
            final String ownExtentExpr = "[2025-01-24T[00..23]:[00..59], $today]#XNYS;1h30m15s";
            final String bareMultiSlotExpr = "$todayT[14..20]:[00..59]#XNYS;1h30m15s";
            setCurrentMicros(fridayNoon);
            try {
                for (String tsType : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                    execute("DROP TABLE IF EXISTS t_cal_dur");
                    execute("""
                            CREATE TABLE t_cal_dur AS (
                                SELECT timestamp_sequence('2025-01-24T00:00:00.000000Z', 60_000_000L)::%s ts
                                FROM long_sequence(1440)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """.formatted(tsType));

                    // 1. parseFirst literal: compile-time validate() runs parseFirst() once (1 call,
                    // not 1,441), and each subsequent open runs 1 call (not 1,441).
                    long callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
                    try (RecordCursorFactory factory = select("SELECT count() FROM t_cal_dur WHERE ts IN '" + parseFirstExpr + "'")) {
                        Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

                        for (int open = 0; open < 2; open++) {
                            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                Assert.assertTrue(cursor.hasNext());
                                // XNYS Friday session 14:30..20:59:59.999999 + 1h30m15s = 14:30..22:30:14.999999 (481 minutes).
                                Assert.assertEquals(481L, cursor.getRecord().getLong(0));
                            }
                            Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);
                        }
                    }

                    // 2. Compiled own-extent literal: 0 validateDuration() calls at compile and open.
                    callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
                    try (RecordCursorFactory factory = select("SELECT count() FROM t_cal_dur WHERE ts IN '" + ownExtentExpr + "'")) {
                        Assert.assertEquals(0L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(481L, cursor.getRecord().getLong(0));
                        }
                        Assert.assertEquals(0L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);
                    }

                    // 3. Bare multi-slot bind variable: 1 validateDuration() call per open (not 420).
                    bindVariableService.clear();
                    bindVariableService.setStr(0, bareMultiSlotExpr);
                    try (RecordCursorFactory factory = select("SELECT count() FROM t_cal_dur WHERE ts IN $1")) {
                        callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(481L, cursor.getRecord().getLong(0));
                        }
                        Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);
                    }
                    bindVariableService.clear();

                    // 4. Non-calendar multi-slot duration literal keeps normal addDuration() semantics.
                    callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
                    try (RecordCursorFactory factory = select("SELECT count() FROM t_cal_dur WHERE ts IN '2025-01-24T[15..16]:00;1h'");
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(120L, cursor.getRecord().getLong(0));
                    }
                    Assert.assertEquals(0L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
            Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
        });
    }

    @Test
    public void testTickCalendarMalformedDurationFailsOnNonTradingDaySql() throws Exception {
        // SQL SELECT queries with tick-calendar literals and bind variables (STRING and VARCHAR)
        // must reject malformed and repeating durations on non-trading days across TIMESTAMP and
        // TIMESTAMP_NS columns, with JIT enabled and disabled, while keeping 0 validateDuration()
        // calls on trading-day queries and 1 call on non-trading multi-day queries.
        useTickCalendar();
        assertMemoryLeak(() -> {
            final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
            final long saturday = MicrosFormatUtils.parseTimestamp("2025-01-25T12:00:00.000000Z");
            final long monday = MicrosFormatUtils.parseTimestamp("2025-01-27T12:00:00.000000Z");
            final int savedJitMode = sqlExecutionContext.getJitMode();
            try {
                for (String tsType : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                    execute("DROP TABLE IF EXISTS t_cal_malformed");
                    execute("""
                            CREATE TABLE t_cal_malformed AS (
                                SELECT
                                    timestamp_sequence('2025-01-27T00:00:00.000000Z', 3_600_000_000L)::%s ts,
                                    timestamp_sequence('2025-01-27T00:00:00.000000Z', 3_600_000_000L)::%s ts2
                                FROM long_sequence(24)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """.formatted(tsType, tsType));

                    final String[][] cases = {
                            {"[$today#XNYS];1h-", "Missing unit at end of duration"},
                            {"[$today..$today#XNYS];1h-", "Missing unit at end of duration"},
                            {"[$today]T[15..16]:00#XNYS;1h-", "Missing unit at end of duration"},
                            {"[$today]T[08..09]:00#XNYS;1h-", "Missing unit at end of duration"},
                            {"[$today]T[15:00@UTC,16:00]#XNYS;1h-", "Missing unit at end of duration"},
                            {"[$today]#XNYS;1h;1d;3", "Expected number before unit ';'"},
                            {"[$today#XNYS];1h;1d;3", "Expected number before unit ';'"},
                            {"$todayT15:00#XNYS;1h;1d;2", "Expected number before unit ';'"}
                    };
                    setCurrentMicros(saturday);
                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(jitMode);
                        for (String[] tc : cases) {
                            for (String col : new String[]{"ts", "ts2"}) {
                                final String litSql = "SELECT count() FROM t_cal_malformed WHERE " + col + " IN '" + tc[0] + "'";
                                assertExceptionNoLeakCheck(litSql, litSql.indexOf('\''), tc[1]);

                                for (boolean isVarchar : new boolean[]{false, true}) {
                                    bindVariableService.clear();
                                    if (isVarchar) {
                                        bindVariableService.setVarchar(0, new Utf8String(tc[0]));
                                    } else {
                                        bindVariableService.setStr(0, tc[0]);
                                    }
                                    try {
                                        final String bindSql = "SELECT count() FROM t_cal_malformed WHERE " + col + " IN $1";
                                        assertExceptionNoLeakCheck(bindSql, bindSql.indexOf("$1"), tc[1]);
                                    } finally {
                                        bindVariableService.clear();
                                    }
                                }
                            }
                        }
                    }

                    // Valid controls: 0 validateDuration() calls on trading Monday for [$today#XNYS];1h,
                    // 1 call on non-trading Saturday for [$today - 1d..$today#XNYS]T08:00;1h.
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                    setCurrentMicros(monday);
                    long callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
                    assertQuery("SELECT count() FROM t_cal_malformed WHERE ts IN '[$today#XNYS];1h'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    count
                                    7
                                    """);
                    Assert.assertEquals(0L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

                    setCurrentMicros(saturday);
                    callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
                    try (RecordCursorFactory factory = select("SELECT count() FROM t_cal_malformed WHERE ts IN '[$today - 1d..$today#XNYS]T08:00;1h'")) {
                        // Compile-time validate() runs once
                        Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);
                        callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(0L, cursor.getRecord().getLong(0));
                        }
                        Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);
                    }
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(savedJitMode);
                setCurrentMicros(-1);
            }
            Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
        });
    }

    @Test
    public void testOwnExtentCalendarListCompilesStaticOnceInSql() throws Exception {
        // Compiling a fixed-date calendar list whose duration covers each leaf extent (1,020 slots
        // with @America/New_York#XNYS;1m) must invoke compileStaticElement() once per compile
        // (skipping Phase 4) and match bind-variable execution across TIMESTAMP/TIMESTAMP_NS and JIT modes.
        useTickCalendar();
        assertMemoryLeak(() -> {
            final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
            final long mondayNoon = MicrosFormatUtils.parseTimestamp("2025-01-27T12:00:00.000000Z");
            final String expr = "[$today, 2025-01-24T[00..16]:[00..59]:00]@America/New_York#XNYS;1m";
            setCurrentMicros(mondayNoon);
            final int savedJitMode = sqlExecutionContext.getJitMode();
            try {
                for (String tsType : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                    execute("DROP TABLE IF EXISTS t_cal_once");
                    execute("""
                            CREATE TABLE t_cal_once AS (
                                SELECT timestamp_sequence('2025-01-24T14:00:00.000000Z', 60_000_000L)::%s ts
                                FROM long_sequence(500)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """.formatted(tsType));

                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(jitMode);
                        final long staticCallsBefore = IntervalUtils.getStaticElementCompileCallCountForTesting();
                        final long literalCount;
                        try (RecordCursorFactory factory = select("SELECT count() FROM t_cal_once WHERE ts IN '" + expr + "'");
                             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertEquals(
                                    tsType + " jitMode=" + jitMode,
                                    1L,
                                    IntervalUtils.getStaticElementCompileCallCountForTesting() - staticCallsBefore
                            );
                            Assert.assertTrue(cursor.hasNext());
                            literalCount = cursor.getRecord().getLong(0);
                        }
                        // On Fri 2025-01-24, XNYS opens at 14:30Z (= 09:30 ET) and the last slot 16:59 ET
                        // is 21:59Z, past XNYS close 21:00Z, so 14:30Z..21:00Z + 1m holds 14:30Z..21:00Z = 391 minutes.
                        Assert.assertEquals(tsType + " jitMode=" + jitMode, 391L, literalCount);

                        bindVariableService.clear();
                        bindVariableService.setStr(0, expr);
                        try (RecordCursorFactory factory = select("SELECT count() FROM t_cal_once WHERE ts IN $1");
                             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(tsType + " bind jitMode=" + jitMode, literalCount, cursor.getRecord().getLong(0));
                        }
                        bindVariableService.clear();
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(savedJitMode);
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
            Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
        });
    }

    @Test
    public void testCalendarLiteralAcceptsOverflowingNonTradingFixedDate() throws Exception {
        // Bracketed tick-calendar literals mixing a date variable with a non-trading fixed date
        // whose date + duration overflows timestamp bounds must match bind variables across
        // designated interval scans, non-designated row filters (JIT on/off), monotonic inversions,
        // and subqueries on both TIMESTAMP and TIMESTAMP_NS tables.
        useTickCalendar();
        assertMemoryLeak(() -> {
            final int savedJitMode = sqlExecutionContext.getJitMode();
            final long fridayNoon = MicrosFormatUtils.parseTimestamp("2025-01-24T12:00:00.000000Z");
            final long saturdayNoon = MicrosFormatUtils.parseTimestamp("2025-01-25T12:00:00.000000Z");
            execute("CREATE TABLE tn (ts TIMESTAMP_NS, ts2 TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tn VALUES
                        ('2025-01-24T15:00:00.000000000Z', '2025-01-24T15:00:00.000000000Z'),
                        ('2025-01-24T21:30:00.000000000Z', '2025-01-24T21:30:00.000000000Z'),
                        ('2025-01-25T15:00:00.000000000Z', '2025-01-25T15:00:00.000000000Z')
                    """);
            execute("CREATE TABLE tm (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tm VALUES
                        ('2025-01-24T15:00:00.000000Z', '2025-01-24T15:00:00.000000Z'),
                        ('2025-01-24T21:30:00.000000Z', '2025-01-24T21:30:00.000000Z'),
                        ('2025-01-25T15:00:00.000000Z', '2025-01-25T15:00:00.000000Z')
                    """);
            try {
                final String[][] cases = {
                        // {table, clock, expr, expectedCount}
                        {"tn", "fri", "[$today, 2262-04-01]#XNYS;30d", "3"},
                        {"tn", "sat", "[$today, 2262-04-01]#XNYS;30d", "0"},
                        {"tn", "fri", "[$today, 2262-04-11]#XNYS;1d", "3"},
                        {"tn", "fri", "[$today, 2262-04-01T15:00]#XNYS;30d", "3"},
                        {"tn", "fri", "[$today, 1677-09-22]#XNYS;-10d", "0"},
                        {"tn", "sat", "[$today, 2025-01-25]#XNYS;2147483647y", "0"},
                        {"tn", "fri", "[$today, 2025-01-24T[00..23]:[00..59]:00, 2262-04-01]#XNYS;30d", "3"},
                        {"tm", "fri", "[$today, 9999-12-31]#XNYS;290000y", "3"},
                        {"tm", "sat", "[$today, 9999-12-31]#XNYS;290000y", "0"},
                        {"tm", "sat", "[$today, 2025-01-25]#XNYS;2147483647y", "0"}
                };
                for (String[] c : cases) {
                    final String table = c[0];
                    setCurrentMicros("fri".equals(c[1]) ? fridayNoon : saturdayNoon);
                    final String expr = c[2];
                    final String expected = "count\n" + c[3] + "\n";
                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(jitMode);
                        for (String col : new String[]{"ts", "ts2"}) {
                            assertQuery("SELECT count() FROM " + table + " WHERE " + col + " IN '" + expr + "'")
                                    .noLeakCheck().noRandomAccess().expectSize().returns(expected);
                            bindVariableService.clear();
                            bindVariableService.setStr(0, expr);
                            assertQuery("SELECT count() FROM " + table + " WHERE " + col + " IN $1")
                                    .noLeakCheck().noRandomAccess().expectSize().returns(expected);
                        }
                    }
                }

                // Monotonic inversion and CTE subquery with overflowing non-trading fixed date.
                setCurrentMicros(fridayNoon);
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                assertQuery("SELECT count() FROM tn WHERE dateadd('h', 1, ts) IN '[$today, 2262-04-01]#XNYS;30d'")
                        .noLeakCheck().noRandomAccess().expectSize().returns("count\n3\n");
                assertQuery("SELECT count() FROM tn WHERE dateadd('h', 1, ts) IN '[$today, 2025-01-24T[00..23]:[00..59]:00, 2262-04-01]#XNYS;30d'")
                        .noLeakCheck().noRandomAccess().expectSize().returns("count\n3\n");
                assertQuery("WITH q AS (SELECT ts FROM tn WHERE ts IN '[$today, 2262-04-01]#XNYS;30d') SELECT count() FROM q")
                        .noLeakCheck().noRandomAccess().expectSize().returns("count\n3\n");

                // Invalid duration unit on an overflowing non-trading fixed date still fails at compile time.
                final String badUnitSql = "SELECT count() FROM tn WHERE ts IN '[$today, 2262-04-01]#XNYS;1x'";
                assertExceptionNoLeakCheck(badUnitSql, badUnitSql.indexOf('\''), "Invalid duration unit: x");
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(savedJitMode);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPointInTimeAndEmptyRangeDurationAnyFormatTimeSuffixSql() throws Exception {
        // Point-in-time TICK expressions (no day element) and empty repeating or bare-calendar day
        // ranges must accept UTC/z time-suffix spellings when a duration is present and reject them
        // without one, agreeing across SQL literals, STRING/VARCHAR bind variables, row-value filters,
        // JIT on/off, CTEs, NOT IN, and both TIMESTAMP and TIMESTAMP_NS tables.
        useTickCalendar();
        assertMemoryLeak(() -> {
            final int savedJitMode = sqlExecutionContext.getJitMode();
            final long fridayNoon = MicrosFormatUtils.parseTimestamp("2025-01-24T12:00:00.000000Z");
            final long fridayTrading = MicrosFormatUtils.parseTimestamp("2025-01-24T15:30:00.000000Z");
            final long saturdayNoon = MicrosFormatUtils.parseTimestamp("2025-01-25T12:00:00.000000Z");
            execute("CREATE TABLE tm (ts TIMESTAMP, ts2 TIMESTAMP, expr STRING) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tm VALUES
                        ('2025-01-24T10:30:00.000000Z', '2025-01-24T10:30:00.000000Z', '[2025-01-24T10:00]T15:00:00UTC;1h'),
                        ('2025-01-24T11:30:00.000000Z', '2025-01-24T11:30:00.000000Z', '[$now - 1h..$now]T15:00:00UTC;1h'),
                        ('2025-01-24T12:00:00.000000Z', '2025-01-24T12:00:00.000000Z', '[$now]T15:00:00UTC;1h'),
                        ('2025-01-24T15:30:00.000000Z', '2025-01-24T15:30:00.000000Z', '$nowT15:00:00z;1h'),
                        ('2025-01-25T15:30:00.000000Z', '2025-01-25T15:30:00.000000Z', '[$today..$today + 0bd]T15:00:00UTC;1h;1d;2')
                    """);
            execute("CREATE TABLE tn (ts TIMESTAMP_NS, ts2 TIMESTAMP_NS, expr VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tn VALUES
                        ('2025-01-24T10:30:00.000000000Z', '2025-01-24T10:30:00.000000000Z', '[2025-01-24T10:00]T15:00:00UTC;1h'),
                        ('2025-01-24T11:30:00.000000000Z', '2025-01-24T11:30:00.000000000Z', '[$now - 1h..$now]T15:00:00UTC;1h'),
                        ('2025-01-24T12:00:00.000000000Z', '2025-01-24T12:00:00.000000000Z', '[$now]T15:00:00UTC;1h'),
                        ('2025-01-24T15:30:00.000000000Z', '2025-01-24T15:30:00.000000000Z', '$nowT15:00:00z;1h'),
                        ('2025-01-25T15:30:00.000000000Z', '2025-01-25T15:30:00.000000000Z', '[$today..$today + 0bd]T15:00:00UTC;1h;1d;2')
                    """);
            try {
                final String[][] cases = {
                        // {clock, expr, expectedCount}
                        {"fri", "[$now]T15:00:00UTC;1h", "1"},
                        {"fri", "$nowT15:00:00UTC;1h", "1"},
                        {"fri", "$nowT15:00:00z;1h", "1"},
                        {"fri", "[$now - 1h..$now]T15:00:00UTC;1h", "2"},
                        {"fri", "[2025-01-24T10:00]T15:00:00UTC;1h", "1"},
                        {"fri", "[2025-01-24T10:00]T[15:00:00UTC,16:00:00z];1h", "1"},
                        {"fri", "[2025-01-24T10:00, 2025-01-25]T15:00:00UTC;1h", "2"},
                        {"fri", "[$now, $today]T15:00:00UTC;1h", "2"},
                        {"fri", "[$today..$today + 0bd]T15:00:00UTC;1h;1d;2", "2"},
                        {"sat", "[$today..$today + 0bd]T15:00:00UTC;1h;1d;2", "0"},
                        {"sat", "[$now, $today..$today + 0bd]T15:00:00UTC;1h;1d;2", "0"},
                        {"fri", "$today..$today + 0bdT15:00:00UTC#XNYS;1h", "1"},
                        {"sat", "$today..$today + 0bdT15:00:00UTC#XNYS;1h", "0"},
                        {"trade", "$nowT15:00:00UTC#XNYS;1h", "1"}
                };
                for (String table : new String[]{"tm", "tn"}) {
                    for (String[] c : cases) {
                        final long now = switch (c[0]) {
                            case "fri" -> fridayNoon;
                            case "trade" -> fridayTrading;
                            default -> saturdayNoon;
                        };
                        setCurrentMicros(now);
                        final String expr = c[1];
                        final int expectedCount = Integer.parseInt(c[2]);
                        final String expectedIn = "count\n" + expectedCount + "\n";
                        final String expectedNotIn = "count\n" + (5 - expectedCount) + "\n";
                        for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                            sqlExecutionContext.setJitMode(jitMode);
                            for (String col : new String[]{"ts", "ts2"}) {
                                assertQuery("SELECT count() FROM " + table + " WHERE " + col + " IN '" + expr + "'")
                                        .noLeakCheck().noRandomAccess().expectSize().returns(expectedIn);
                                assertQuery("SELECT count() FROM " + table + " WHERE " + col + " NOT IN '" + expr + "'")
                                        .noLeakCheck().noRandomAccess().expectSize().returns(expectedNotIn);
                                for (boolean isVarchar : new boolean[]{false, true}) {
                                    setTickExprBindVariable(expr, isVarchar);
                                    assertQuery("SELECT count() FROM " + table + " WHERE " + col + " IN $1")
                                            .noLeakCheck().noRandomAccess().expectSize().returns(expectedIn);
                                }
                            }
                        }
                    }

                    // Row-value filter and CTE evaluation.
                    setCurrentMicros(fridayNoon);
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                    assertQuery("SELECT count() FROM " + table + " WHERE ts2 IN expr")
                            .noLeakCheck().noRandomAccess().expectSize().returns("count\n4\n");
                    assertQuery("WITH q AS (SELECT ts FROM " + table + " WHERE ts IN '[$now]T15:00:00UTC;1h') SELECT count() FROM q")
                            .noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");

                    // Without duration, UTC suffix stays rejected across literal and bind variable.
                    final String noDurLit = "SELECT count() FROM " + table + " WHERE ts IN '[$now]T15:00:00UTC'";
                    assertExceptionNoLeakCheck(noDurLit, noDurLit.indexOf('\''), "Invalid time override: 15:00:00UTC");
                    setTickExprBindVariable("[$now]T15:00:00UTC", false);
                    final String noDurBind = "SELECT count() FROM " + table + " WHERE ts IN $1";
                    assertExceptionNoLeakCheck(noDurBind, noDurBind.indexOf("$1"), "Invalid date: 2025-01-24T15:00:00UTC");

                    // Malformed date-list prefixes with three semicolons before T<digit> reject cleanly
                    // across literals, STRING/VARCHAR bind variables, and runtime row expressions.
                    for (String[] badCase : new String[][]{
                            {"[2024-01-01;1h;1d;2 2024-01-05T10:00]T09:00;1h", "Count not a number"},
                            {"[2024-01-01;1h;1d;2T10:00]T[09:00,10:00];1h", "Count not a number"},
                            {"[;;;T0]T09:00;1h", "Period not a number"}
                    }) {
                        final String badLit = "SELECT count() FROM " + table + " WHERE ts IN '" + badCase[0] + "'";
                        assertExceptionNoLeakCheck(badLit, badLit.indexOf('\''), badCase[1]);
                        for (boolean isVarchar : new boolean[]{false, true}) {
                            setTickExprBindVariable(badCase[0], isVarchar);
                            final String badBind = "SELECT count() FROM " + table + " WHERE ts IN $1";
                            assertExceptionNoLeakCheck(badBind, badBind.indexOf("$1"), badCase[1]);
                        }
                        final String badCaseExpr = "SELECT count() FROM " + table
                                + " WHERE ts IN CASE WHEN ts > 0 THEN '" + badCase[0] + "' ELSE '' END";
                        assertExceptionNoLeakCheck(badCaseExpr, badCaseExpr.indexOf("CASE"), badCase[1]);
                    }
                }

                // On TIMESTAMP (micros), 9-digit fractional seconds with a duration stay rejected on both
                // literal and bind variable (matching a day).
                setCurrentMicros(fridayNoon);
                final String nanoFracLit = "SELECT count() FROM tm WHERE ts IN '[$now]T15:00:00.123456789Z;1h'";
                assertExceptionNoLeakCheck(nanoFracLit, nanoFracLit.indexOf('\''), "Invalid time override: 15:00:00.123456789Z");
                setTickExprBindVariable("[$now]T15:00:00.123456789Z;1h", false);
                final String nanoFracBind = "SELECT count() FROM tm WHERE ts IN $1";
                assertExceptionNoLeakCheck(nanoFracBind, nanoFracBind.indexOf("$1"), "Invalid date: 2025-01-24T15:00:00.123456789Z");
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(savedJitMode);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPooledTickScratchReleasesEngineReaderAndQueryStrings() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Closed CairoEngine + NetworkSqlExecutionCircuitBreaker must not remain pinned in
            //    buried tlMergeRanges slots >= 1 (compileStaticElement, expandDateVariableRange,
            //    validateTimeSuffix, tailMergeRange).
            runOnCleanThread(() -> {
                final String[] sqlCases = {
                        "SELECT 1 FROM long_sequence(1) WHERE '2024-01-01T09:00:00.000000Z'::timestamp IN '[2024-01-[01,02],$today]T09:00'",
                        "SELECT 1 FROM long_sequence(1) WHERE '2024-01-01T09:00:00.000000Z'::timestamp IN '[2024-01-01#Tue]T[09,10]:00'",
                        "SELECT 1 FROM long_sequence(1) WHERE '2024-01-01T09:00:00.000000Z'::timestamp IN '[$today..$today+1d, 2024-01-01, $today..$today+2d]T09:00'"
                };
                for (int i = 0; i < sqlCases.length; i++) {
                    final WeakReference<?>[] refs = executeTickWithNetworkBreakerAndCloseEngine(
                            temp.newFolder("tick_eng_" + i).getAbsolutePath(),
                            sqlCases[i]
                    );
                    overwriteTickPoolSlot0(new DefaultCairoConfiguration(temp.newFolder("tick_eng_s0_" + i).getAbsolutePath()));
                    Assert.assertTrue("Closed CairoEngine must be collectible [case=" + i + ']', waitUntilCollected(refs[0]));
                    Assert.assertTrue("Closed NetworkSqlExecutionCircuitBreaker must be collectible [case=" + i + ']', waitUntilCollected(refs[1]));
                }
            });

            // 2. Dropped-table TableReader must not remain pinned via DirectString in buried
            //    tlPendingSteps slots >= 1 or tlExchangeCs after WHERE ts IN str_col.
            runOnCleanThread(() -> {
                final CairoConfiguration cfg = new DefaultCairoConfiguration(temp.newFolder("tick_reader").getAbsolutePath());
                try (CairoEngine localEngine = new CairoEngine(cfg)) {
                    final String[] readerExprs = {"2024-01-01T[09:00,10:00@UTC];1h", "2024-01-01#Mon"};
                    for (int i = 0; i < readerExprs.length; i++) {
                        final String expr = readerExprs[i];
                        final WeakReference<TableReader> readerRef = runWhereInStrColAndDropTable(localEngine, expr);
                        overwriteTickPoolSlot0(new DefaultCairoConfiguration(temp.newFolder("tick_reader_s0_" + i).getAbsolutePath()));
                        Assert.assertTrue("Dropped TableReader must be collectible [expr=" + expr + ']', waitUntilCollected(readerRef));
                    }
                }
            });

            // 3. 1.5 MB SQL query string must not remain pinned via GenericLexer.FloatingSequence
            //    in buried tlPendingSteps slots >= 1.
            runOnCleanThread(() -> {
                final WeakReference<String> sqlRef = runLargeTickLiteralSqlAndCloseEngine(
                        temp.newFolder("tick_big_sql").getAbsolutePath()
                );
                overwriteTickPoolSlot0(new DefaultCairoConfiguration(temp.newFolder("tick_big_sql_s0").getAbsolutePath()));
                Assert.assertTrue("1.5 MB SQL string must be collectible", waitUntilCollected(sqlRef));
            });
        });
    }

    @Test
    public void testPointInTimeRangeMalformedSpaceSeparatedHeadSuffixFailsSql() throws Exception {
        // Point-in-time TICK date-variable ranges with whitespace-separated trailing text after ']'
        // must fail with SqlException across designated timestamps, non-designated timestamps,
        // constant LHS, literals, STRING/VARCHAR bind variables, JIT on/off, and both TIMESTAMP and
        // TIMESTAMP_NS, while valid '@TZ' and active-day space-separated lists continue working.
        useTickCalendar();
        assertMemoryLeak(() -> {
            final int savedJitMode = sqlExecutionContext.getJitMode();
            final long mondayNoon = MicrosFormatUtils.parseTimestamp("2025-01-27T12:00:00.000000Z");
            final long mondayMidnight = MicrosFormatUtils.parseTimestamp("2025-01-27T00:00:00.000000Z");
            final long saturdayNoon = MicrosFormatUtils.parseTimestamp("2025-01-25T12:00:00.000000Z");
            execute("CREATE TABLE tm (id INT, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tm VALUES
                        (1, '2025-01-27T00:30:00.000000Z', '2025-01-27T00:30:00.000000Z'),
                        (2, '2025-01-27T10:00:00.000000Z', '2025-01-27T10:00:00.000000Z'),
                        (3, '2025-01-27T12:30:00.000000Z', '2025-01-27T12:30:00.000000Z'),
                        (4, '2025-01-27T15:00:00.000000Z', '2025-01-27T15:00:00.000000Z'),
                        (5, '2025-01-27T19:00:00.000000Z', '2025-01-27T19:00:00.000000Z')
                    """);
            execute("CREATE TABLE tn (id INT, ts TIMESTAMP_NS, ts2 TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tn VALUES
                        (1, '2025-01-27T00:30:00.000000000Z', '2025-01-27T00:30:00.000000000Z'),
                        (2, '2025-01-27T10:00:00.000000000Z', '2025-01-27T10:00:00.000000000Z'),
                        (3, '2025-01-27T12:30:00.000000000Z', '2025-01-27T12:30:00.000000000Z'),
                        (4, '2025-01-27T15:00:00.000000000Z', '2025-01-27T15:00:00.000000000Z'),
                        (5, '2025-01-27T19:00:00.000000000Z', '2025-01-27T19:00:00.000000000Z')
                    """);
            try {
                final String[][] literalCases = {
                        {"[$now..$now+1h#Mon] garbage", "Invalid date: 2025-01-27 garbage"},
                        {"[$now..$now+1h#Mon] T99:99", "Invalid date: 2025-01-27 T99:99"},
                        {"[$now..$now+1h@UTC] garbage", "Invalid date: 2025-01-27 garbage"},
                        {"[$now..$now+1h] T[99:99]", "Invalid date: 2025-01-27 T99:99"},
                        {"[$now..$now+1h] T[09:00,10:00]", "Invalid date: 2025-01-27 T09:00"},
                        {"[$now..$now+1h] garbage[x]", "Expected number in bracket expansion"},
                        {"[$now..$now+1h] garbage;1h;1d;3", "Invalid date: 2025-01-27 garbage"},
                        {"[$today+9h..$today+17h#workday] America/New_York", "Invalid date: 2025-01-27 America/New_York"},
                        {"[$now..$now+1h#Mon] @UTC", "Invalid date: 2025-01-27 "},
                        {"[$now..$now+1h#Mon] ", "Invalid date: 2025-01-27 "}
                };
                final String[][] bindCases = {
                        {"noon", "[$today+0h..$today+1h] garbage", "Invalid date: 2025-01-27 garbage"},
                        {"noon", "[$today+18h..$today+24h] America/New_York", "Invalid date: 2025-01-27 America/New_York"},
                        {"midnight", "[$now..$now+1h] garbage", "Invalid date: 2025-01-27 garbage"}
                };
                final String[][] tables = {
                        {"tm", "'2025-01-27T12:30:00.000000Z'::TIMESTAMP"},
                        {"tn", "'2025-01-27T12:30:00.000000000Z'::TIMESTAMP_NS"}
                };
                for (String[] table : tables) {
                    setCurrentMicros(mondayNoon);
                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(jitMode);
                        for (String[] c : literalCases) {
                            for (String col : new String[]{"ts", "ts2"}) {
                                final String sql = "SELECT id FROM " + table[0] + " WHERE " + col + " IN '" + c[0] + "'";
                                assertExceptionNoLeakCheck(sql, sql.indexOf('\''), c[1]);
                            }
                            final String constSql = "SELECT " + table[1] + " IN '" + c[0] + "'";
                            assertExceptionNoLeakCheck(constSql, constSql.indexOf("IN '") + 3, c[1]);
                        }
                        for (String[] c : bindCases) {
                            setCurrentMicros("midnight".equals(c[0]) ? mondayMidnight : mondayNoon);
                            for (boolean isVarchar : new boolean[]{false, true}) {
                                setTickExprBindVariable(c[1], isVarchar);
                                for (String col : new String[]{"ts", "ts2"}) {
                                    final String sql = "SELECT id FROM " + table[0] + " WHERE " + col + " IN $1";
                                    assertExceptionNoLeakCheck(sql, sql.indexOf("$1"), c[2]);
                                }
                                final String constSql = "SELECT " + table[1] + " IN $1";
                                assertExceptionNoLeakCheck(constSql, constSql.indexOf("$1"), c[2]);
                            }
                        }
                    }

                    // Tables keep answering valid '@TZ' and active-day space-separated lists cleanly.
                    setCurrentMicros(mondayNoon);
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                    bindVariableService.clear();
                    assertQuery("SELECT id FROM " + table[0] + " WHERE ts IN '[$today+9h..$today+17h#workday]@America/New_York'")
                            .noLeakCheck().returns("id\n4\n5\n");
                    assertQuery("SELECT id FROM " + table[0] + " WHERE ts IN '[$now..$now+1h#Mon, $today] [00..17]:[00..59]:00.000Z;1h'")
                            .noLeakCheck().returns("id\n1\n2\n3\n4\n");

                    // Per-element calendar active day with non-'T' head marks hasSuffixTimeWithoutDuration
                    // while a non-calendar active day with ';1h' still triggers empty calendar cap validation.
                    setCurrentMicros(saturdayNoon);
                    final long callsBefore = IntervalUtils.getTimeSuffixValidateCallCountForTesting();
                    assertQuery("SELECT id FROM " + table[0] + " WHERE ts IN '[$today..$today + 0bd#XNYS, $today#XNYS] 15:00;1h'")
                            .noLeakCheck().returns("id\n");
                    Assert.assertEquals(0L, IntervalUtils.getTimeSuffixValidateCallCountForTesting() - callsBefore);
                    final String calCapSql = "SELECT id FROM " + table[0] + " WHERE ts IN '[$today..$today + 0bd#XNYS, $today] [00..17]:[00..59]:00.000Z;1h'";
                    assertExceptionNoLeakCheck(calCapSql, calCapSql.indexOf('\''), "Bracket expansion produces too many intervals (max 1024)");
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(savedJitMode);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testTickScratchRetentionSqlQueries() throws Exception {
        final LongList xnys12y = new LongList();
        for (LocalDate d = LocalDate.of(2014, 1, 1); !d.isAfter(LocalDate.of(2026, 12, 31)); d = d.plusDays(1)) {
            final DayOfWeek dow = d.getDayOfWeek();
            if (dow != DayOfWeek.SATURDAY && dow != DayOfWeek.SUNDAY) {
                final long dayUs = d.atStartOfDay(ZoneOffset.UTC).toEpochSecond() * 1_000_000L;
                xnys12y.add(dayUs + 14L * 3_600_000_000L + 30L * 60_000_000L, dayUs + 21L * 3_600_000_000L - 1L);
            }
        }
        final TickCalendarService svc = exchange -> Chars.equalsIgnoreCase("XNYS", exchange) ? xnys12y : null;
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> svc;
            }
        };
        assertMemoryLeak(() -> {
            final long nowMicros = MicrosFormatUtils.parseTimestamp("2026-01-05T12:00:00.000000Z");
            final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
            execute("CREATE TABLE tm (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR");
            execute("CREATE TABLE tn (ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY YEAR");
            execute("""
                    INSERT INTO tm VALUES
                        ('2016-01-04T15:00:00.000000Z'),
                        ('2016-01-05T15:00:00.000000Z'),
                        ('2016-01-08T15:00:00.000000Z'),
                        ('2026-01-03T09:00:30.000000Z'),
                        ('2026-01-05T15:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO tn VALUES
                        ('2016-01-04T15:00:00.000000000Z'),
                        ('2016-01-05T15:00:00.000000000Z'),
                        ('2016-01-08T15:00:00.000000000Z'),
                        ('2026-01-03T09:00:30.000000000Z'),
                        ('2026-01-05T15:00:00.000000000Z')
                    """);
            setCurrentMicros(nowMicros);
            try {
                for (String table : new String[]{"tm", "tn"}) {
                    assertQuery("SELECT count() FROM " + table + " WHERE ts IN '[$today-365d..$today]T[09:00,10:00,11:00,12:00,13:00,14:00,15:00,16:00]#Sat'")
                            .noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
                    Assert.assertTrue(IntervalUtils.getDroppedIntervalsCapacityForTesting() <= 32_768);

                    assertQuery("SELECT count() FROM " + table + " WHERE ts IN '[$today-3650d, $today]#XNYS' AND ts >= '2015-01-01'")
                            .noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");
                    Assert.assertTrue(IntervalUtils.getExchangeFilterTempCapacityForTesting() <= 4_096);

                    assertQuery("SELECT count() FROM " + table + " WHERE ts >= '2015-01-01' AND ts IN '[$today-3650d, $today]#XNYS' AND ts <= '2026-12-31'")
                            .noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");
                    Assert.assertTrue(IntervalUtils.getExchangeFilterTempCapacityForTesting() <= 4_096);

                    assertQuery("SELECT count() FROM " + table + " WHERE ts IN '[2016-01-04, 2016-01-05, $today-3650d, $today]#XNYS'")
                            .noLeakCheck().noRandomAccess().expectSize().returns("count\n4\n");
                    Assert.assertTrue(IntervalUtils.getExchangeFilterTempCapacityForTesting() <= 4_096);
                }
            } finally {
                setCurrentMicros(-1);
            }
            Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
        });
    }

    @Test
    public void testBracketCacheRetentionCompactReadOnlySql() throws Exception {
        assertMemoryLeak(() -> {
            final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
            // Saturday 2026-12-05 so $today..$today+0bd is empty and exercises post-loop validateTimeSuffix().
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2026-12-05T12:00:00.000000Z"));
            try {
                final String tl32Expr = "concat('[',rpad('',51057,concat('00:00;',rpad('',1640,'0M0s'),',')),'00:00;',rpad('',1640,'0M0s'),']')";
                final StringBuilder tmplA = new StringBuilder("'[");
                for (int d = 1; d < 8; d++) {
                    if (d > 1) {
                        tmplA.append(',');
                    }
                    tmplA.append("2025-01-[01..02]T").append("[@+00:00]".repeat(d - 1)).append('#');
                }
                tmplA.append("]'");

                final StringBuilder tmplB = new StringBuilder("'[2025-01-01,2025-01-02");
                for (int d = 1; d < 8; d++) {
                    tmplB.append(",2025-01-[01..02]T09:").append("[@+00:00]".repeat(d - 1)).append('#');
                }
                tmplB.append("]T[09:00]'");

                for (String tsType : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                    // Compact read-only tableless SQL targeting 2 caches x 8 revisited depths x 32 slots x 4096-long variableParts.
                    final String compactSql = "SELECT count() FROM long_sequence(1) WHERE cast('2025-01-01' AS " + tsType
                            + ") IN concat(replace(" + tmplB + ",'#'," + tl32Expr
                            + ")) AND cast('2025-01-01' AS " + tsType
                            + ") IN concat(replace(" + tmplA + ",'#'," + tl32Expr + "))"
                            + " AND cast('2025-01-01' AS " + tsType
                            + ") IN '[2025-01-01,2025-01-02]T[01:00,01:01,01:02,01:03,01:04,01:05,01:06,01:07,"
                            + "01:08,01:09,01:10,01:11,01:12,01:13,01:14,01:15,"
                            + "01:16,01:17,01:18,01:19,01:20,01:21,01:22,01:23,"
                            + "01:24,01:25,01:26,01:27,01:28,01:29,01:30,01:31]'";
                    assertQuery(compactSql)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n0\n");

                    // Compile-only validation path (/api/v1/sql/validate).
                    try (SqlCompiler compiler = engine.getSqlCompiler();
                         SqlExecutionContextImpl validateCtx = new SqlExecutionContextImpl(engine, 1)) {
                        validateCtx.with(AllowAllSecurityContext.INSTANCE);
                        validateCtx.initNow();
                        validateCtx.setValidationOnly(true);
                        final CompiledQuery cq = compiler.compile(compactSql, validateCtx);
                        try (RecordCursorFactory ignored = cq.getRecordCursorFactory()) {
                            Assert.assertEquals(CompiledQuery.SELECT, cq.getType());
                        }
                    }

                    // Empty weekend business-day range + non-sharing revisited bracketed element + 2049-entry numeric suffix.
                    final String weekendSql = "SELECT count() FROM long_sequence(1) WHERE cast('2025-01-01T09:00:00Z' AS " + tsType
                            + ") IN concat('[$today..$today+0bd,2025-01-[01..02]T09:00]T[@+00:00][@+00:00][',rpad('',4096,'1,'),'1]:00')";
                    assertQuery(weekendSql)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n1\n");

                    Assert.assertEquals("tlBracketCaches must stay at pool size 2", 2, IntervalUtils.getBracketCachePoolSizeForTesting());
                    Assert.assertTrue(
                            "retained bracket levels must be <= 8, got " + IntervalUtils.getMaxRetainedBracketLevelsForTesting(),
                            IntervalUtils.getMaxRetainedBracketLevelsForTesting() <= 8
                    );
                    Assert.assertTrue(
                            "retained slot variableParts capacity must be <= 16, got " + IntervalUtils.getMaxRetainedBracketSlotVariablePartsCapacityForTesting(),
                            IntervalUtils.getMaxRetainedBracketSlotVariablePartsCapacityForTesting() <= 16
                    );
                    Assert.assertTrue(
                            "total retained numericRanges capacity per cache must be <= 512, got " + IntervalUtils.getMaxRetainedBracketNumericRangesCapacityForTesting(),
                            IntervalUtils.getMaxRetainedBracketNumericRangesCapacityForTesting() <= 512
                    );
                    Assert.assertTrue(
                            "total retained time-list slots per cache must be <= 256, got " + IntervalUtils.getMaxRetainedBracketTimeListSlotsForTesting(),
                            IntervalUtils.getMaxRetainedBracketTimeListSlotsForTesting() <= 256
                    );
                }
            } finally {
                setCurrentMicros(-1);
            }
            Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
        });
    }

    @Test
    public void testEqTimestampStrLargeBracketZeroAllocation() throws Exception {
        assertMemoryLeak(() -> {
            final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-15T12:00:00.000000Z"));
            try {
                final StringBuilder slots48 = new StringBuilder("[");
                final StringBuilder slots48Dur = new StringBuilder("[");
                final StringBuilder slots48Tz = new StringBuilder("[");
                final StringBuilder slots48DurTz = new StringBuilder("[");
                for (int i = 0; i < 48; i++) {
                    if (i > 0) {
                        slots48.append(',');
                        slots48Dur.append(',');
                        slots48Tz.append(',');
                        slots48DurTz.append(',');
                    }
                    final String hm = String.format("%02d:%02d", (i * 30) / 60, (i * 30) % 60);
                    slots48.append(hm);
                    slots48Dur.append(hm).append(";15m");
                    slots48Tz.append(hm).append("@America/New_York");
                    slots48DurTz.append(hm).append(";15m@America/New_York");
                }
                slots48.append(']');
                slots48Dur.append(']');
                slots48Tz.append(']');
                slots48DurTz.append(']');

                final StringBuilder slots96 = new StringBuilder("[");
                for (int i = 0; i < 96; i++) {
                    if (i > 0) {
                        slots96.append(',');
                    }
                    slots96.append(String.format("%02d:%02d", (i * 15) / 60, (i * 15) % 60));
                }
                slots96.append(']');

                final StringBuilder slots300 = new StringBuilder("[");
                for (int i = 0; i < 300; i++) {
                    if (i > 0) {
                        slots300.append(',');
                    }
                    slots300.append(String.format("%02d:%02d", (i * 2) / 60, (i * 2) % 60));
                }
                slots300.append(']');

                final StringBuilder slots33 = new StringBuilder("[");
                for (int i = 0; i < 33; i++) {
                    if (i > 0) {
                        slots33.append(',');
                    }
                    slots33.append(String.format("%02d:%02d", (i * 30) / 60, (i * 30) % 60));
                }
                slots33.append(']');

                final StringBuilder num65Yr = new StringBuilder("[");
                for (int i = 0; i < 65; i++) {
                    if (i > 0) {
                        num65Yr.append(',');
                    }
                    num65Yr.append(2000 + i);
                }
                num65Yr.append("]-01-15");

                final int rows = 480;
                for (String tsType : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                    final String tbl = "t_d1_" + tsType.toLowerCase();
                    final String dimTbl = "t_d1_dim_" + tsType.toLowerCase();
                    final String tsExpr = tsType.equals("TIMESTAMP_NS")
                            ? "'2025-01-15T00:00:00.000000000Z'::TIMESTAMP_NS + ((x - 1) % 48) * 1_800_000_000_000L"
                            : "'2025-01-15T00:00:00.000000Z'::TIMESTAMP + ((x - 1) % 48) * 1_800_000_000L";
                    final String rotTsExpr = tsType.equals("TIMESTAMP_NS")
                            ? "'2025-01-01T00:00:00.000000000Z'::TIMESTAMP_NS + ((x - 1) % 28) * 86_400_000_000_000L"
                            : "'2025-01-01T00:00:00.000000Z'::TIMESTAMP + ((x - 1) % 28) * 86_400_000_000L";
                    execute("CREATE TABLE " + tbl + " ("
                            + "ts " + tsType
                            + ", rot_ts " + tsType
                            + ", sched_id INT"
                            + ", tl48 STRING"
                            + ", tl48_v VARCHAR"
                            + ", tl48_rot STRING"
                            + ", tl48_dur STRING"
                            + ", tl48_tz STRING"
                            + ", tl48_dur_tz STRING"
                            + ", tl96 STRING"
                            + ", tl96_v VARCHAR"
                            + ", tl300 STRING"
                            + ", num65 STRING"
                            + ", md5x48 STRING"
                            + ", md5x96 STRING"
                            + ", feb33 STRING"
                            + ", list5x48 STRING"
                            + ", range5x48 STRING"
                            + ", range1x48 STRING"
                            + ", depth8 STRING"
                            + ", depth8_rev STRING"
                            + ")");
                    execute("INSERT INTO " + tbl + " SELECT "
                            + tsExpr + ", "
                            + rotTsExpr + ", "
                            + "1, "
                            + "'2025-01-15T" + slots48 + "', "
                            + "'2025-01-15T" + slots48 + "'::VARCHAR, "
                            + "concat('2025-01-', CASE WHEN ((x - 1) % 28) < 9 THEN '0' ELSE '' END, ((x - 1) % 28) + 1, 'T" + slots48 + "'), "
                            + "'2025-01-15T" + slots48Dur + "', "
                            + "'2025-01-15T" + slots48Tz + "', "
                            + "'2025-01-15T" + slots48DurTz + "', "
                            + "'2025-01-15T" + slots96 + "', "
                            + "'2025-01-15T" + slots96 + "'::VARCHAR, "
                            + "'2025-01-15T" + slots300 + "', "
                            + "'" + num65Yr + "', "
                            + "'2025-01-[13..17]T" + slots48 + "', "
                            + "'2025-01-[13..17]T" + slots96 + "', "
                            + "'2025-02T" + slots33 + "', "
                            + "'[2025-01-13,2025-01-14,2025-01-15,2025-01-16,2025-01-17]T" + slots48 + "', "
                            + "'[$today..$today+4d]T" + slots48 + "', "
                            + "'[$today..$today]T" + slots48 + "', "
                            + "'[2025]-[01]-[15]T[00]:[00]:[00].[000][000]', "
                            + "'[2025..2026]-[01]-[15]T[00]:[00]:[00].[000][000]' "
                            + "FROM long_sequence(" + rows + ")");
                    execute("CREATE TABLE " + dimTbl + " (id INT, expr STRING)");
                    execute("INSERT INTO " + dimTbl + " VALUES (1, '2025-01-15T" + slots48 + "')");

                    // 48 half-hour slots starting at 00:00 UTC: in EST (UTC-5), 00:00..18:30 EST map to 05:00..23:30 UTC (38 of 48 slots = 380 rows).
                    // 300 2-min slots span 00:00..09:58 UTC, matching 20 of the 48 half-hour timestamps (00:00..09:30 = 200 rows).
                    // depth8 matches only 00:00:00.000000 (1 of 48 = 10 rows).
                    final String[] queries = {
                            "SELECT count() FROM " + tbl + " WHERE ts IN tl48",
                            "SELECT count() FROM " + tbl + " WHERE ts NOT IN tl48",
                            "SELECT count() FROM " + tbl + " WHERE ts IN tl48_v",
                            "SELECT count() FROM " + tbl + " WHERE rot_ts IN tl48_rot",
                            "SELECT count() FROM " + tbl + " WHERE ts IN tl48_dur",
                            "SELECT count() FROM " + tbl + " WHERE ts IN tl48_tz",
                            "SELECT count() FROM " + tbl + " WHERE ts IN tl48_dur_tz",
                            "SELECT count() FROM " + tbl + " WHERE ts IN tl96",
                            "SELECT count() FROM " + tbl + " WHERE ts IN tl96_v",
                            "SELECT count() FROM " + tbl + " WHERE ts IN tl300",
                            "SELECT count() FROM " + tbl + " WHERE ts IN num65",
                            "SELECT count() FROM " + tbl + " WHERE ts IN md5x48",
                            "SELECT count() FROM " + tbl + " WHERE ts IN md5x96",
                            "SELECT count() FROM " + tbl + " WHERE ts IN feb33",
                            "SELECT count() FROM " + tbl + " WHERE ts IN list5x48",
                            "SELECT count() FROM " + tbl + " WHERE ts IN range5x48",
                            "SELECT count() FROM " + tbl + " WHERE ts IN range1x48",
                            "SELECT count() FROM " + tbl + " WHERE ts IN depth8",
                            "SELECT count() FROM " + tbl + " WHERE ts IN depth8_rev",
                            "SELECT count() FROM " + tbl + " e JOIN " + dimTbl + " s ON e.sched_id = s.id WHERE e.ts IN s.expr"
                    };
                    final long[] expectedCounts = {
                            480L, 0L, 480L, 480L, 480L, 380L, 380L, 480L, 480L, 200L,
                            480L, 480L, 480L, 0L, 480L, 480L, 480L, 10L, 10L, 480L
                    };

                    try (TestUtils.ThreadMetricsScope<ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                        final ThreadMXBean bean = scope.getBean();
                        final long tid = Thread.currentThread().threadId();
                        for (int q = 0; q < queries.length; q++) {
                            final String sql = queries[q];
                            final long expected = expectedCounts[q];
                            try (RecordCursorFactory factory = select(sql)) {
                                for (int i = 0; i < 3; i++) {
                                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                        Assert.assertTrue(cursor.hasNext());
                                        Assert.assertEquals(sql, expected, cursor.getRecord().getLong(0));
                                        Assert.assertFalse(cursor.hasNext());
                                    }
                                }
                                long leastAllocated = Long.MAX_VALUE;
                                for (int round = 0; round < 5; round++) {
                                    final long before = bean.getThreadAllocatedBytes(tid);
                                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                        Assert.assertTrue(cursor.hasNext());
                                        Assert.assertEquals(sql, expected, cursor.getRecord().getLong(0));
                                        Assert.assertFalse(cursor.hasNext());
                                    }
                                    leastAllocated = Math.min(leastAllocated, bean.getThreadAllocatedBytes(tid) - before);
                                    if (leastAllocated == 0L) {
                                        break;
                                    }
                                }
                                Assert.assertTrue(
                                        sql + " allocated at least " + leastAllocated + " bytes across " + rows + " rows",
                                        leastAllocated < 4_096
                                );
                            }
                        }
                    }

                    Assert.assertEquals(2, IntervalUtils.getBracketCachePoolSizeForTesting());
                    Assert.assertTrue(IntervalUtils.getMaxRetainedBracketLevelsForTesting() <= 8);
                    Assert.assertTrue(IntervalUtils.getMaxRetainedBracketTimeListSlotsForTesting() <= 256);
                    Assert.assertTrue(IntervalUtils.getMaxRetainedBracketNumericRangesCapacityForTesting() <= 512);
                }
            } finally {
                setCurrentMicros(-1);
            }
            Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
        });
    }

    @Test
    public void testTickExprFallBackUpperBoundOverflowSql() throws Exception {
        // A fall-back start (2024-11-03T01:30@America/New_York, slowOffset=-4h) whose duration
        // lands in (Long.MAX_VALUE - 4h, Long.MAX_VALUE) must keep both UTC pieces and clamp the
        // upper bound to Long.MAX_VALUE instead of wrapping hi - slowOffset past Long.MAX_VALUE.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tn (id INT, ts TIMESTAMP_NS, ts2 TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tn VALUES
                        (1, '2024-11-03T05:29:59.999999999Z', '2024-11-03T05:29:59.999999999Z'),
                        (2, '2024-11-03T05:30:00.000000000Z', '2024-11-03T05:30:00.000000000Z'),
                        (3, '2024-11-03T05:59:59.999999999Z', '2024-11-03T05:59:59.999999999Z'),
                        (4, '2024-11-03T06:00:00.000000000Z', '2024-11-03T06:00:00.000000000Z'),
                        (5, '2024-11-03T06:29:59.999999999Z', '2024-11-03T06:29:59.999999999Z'),
                        (6, '2024-11-03T06:30:00.000000000Z', '2024-11-03T06:30:00.000000000Z'),
                        (7, '2261-12-31T23:59:59.999999999Z', 9_223_372_036_854_775_807L::TIMESTAMP_NS)
                    """);
            execute("CREATE TABLE tm (id INT, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tm VALUES
                        (1, '2024-11-03T05:29:59.999999Z', '2024-11-03T05:29:59.999999Z'),
                        (2, '2024-11-03T05:30:00.000000Z', '2024-11-03T05:30:00.000000Z'),
                        (3, '2024-11-03T05:59:59.999999Z', '2024-11-03T05:59:59.999999Z'),
                        (4, '2024-11-03T06:00:00.000000Z', '2024-11-03T06:00:00.000000Z'),
                        (5, '2024-11-03T06:29:59.999999Z', '2024-11-03T06:29:59.999999Z'),
                        (6, '2024-11-03T06:30:00.000000Z', '2024-11-03T06:30:00.000000Z'),
                        (7, '9999-12-31T23:59:59.999999Z', 9_223_372_036_854_775_807L::TIMESTAMP)
                    """);

            final String expected = """
                    id
                    2
                    3
                    6
                    7
                    """;
            final long fallDayNoon = MicrosFormatUtils.parseTimestamp("2024-11-03T12:00:00.000000Z");
            final int savedJitMode = sqlExecutionContext.getJitMode();
            setCurrentMicros(fallDayNoon);
            try {
                final String[][] cases = {
                        {"tn", "2024-11-03T01:30@America/New_York;237y5M8d21h", "$todayT01:30@America/New_York;237y5M8d21h"},
                        {"tm", "2024-11-03T01:30@America/New_York;292222y2M7d2h", "$todayT01:30@America/New_York;292222y2M7d2h"}
                };
                for (String[] c : cases) {
                    final String table = c[0];
                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(jitMode);
                        for (int e = 1; e <= 2; e++) {
                            final String expr = c[e];
                            for (String col : new String[]{"ts", "ts2"}) {
                                assertQuery("SELECT id FROM " + table + " WHERE " + col + " IN '" + expr + "'")
                                        .noLeakCheck().returns(expected);
                            }
                            for (boolean isVarchar : new boolean[]{false, true}) {
                                setTickExprBindVariable(expr, isVarchar);
                                for (String col : new String[]{"ts", "ts2"}) {
                                    assertQuery("SELECT id FROM " + table + " WHERE " + col + " IN $1")
                                            .noLeakCheck().returns(expected);
                                }
                            }
                            bindVariableService.clear();
                        }
                    }
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(savedJitMode);
                setCurrentMicros(-1);
            }
        });
    }

    private static void addTickExprBindCase(ObjList<BindVarTuple> cases, String tickExpr, String expectedRow) {
        cases.add(BindVarTuple.ok(
                tickExpr,
                "count\tmin\tmax\n" + expectedRow + "\n",
                bindVariableService -> bindVariableService.setStr(0, tickExpr)
        ));
    }

    private static void assertRowFilterQueryFails(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expectedError,
            boolean isParallel
    ) throws SqlException {
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final PerWorkerLocks locks = isParallel ? TestUtils.findPerWorkerLocks(factory, sql) : null;
            // Execute the compiled factory twice so we also verify clean recovery and reuse
            // after a worker or owner filter failure.
            for (int run = 0; run < 2; run++) {
                final CountDownLatch acquired = isParallel ? new CountDownLatch(1) : null;
                if (locks != null) {
                    locks.setTestAcquireLatch(acquired);
                }
                try (RecordCursor cursor = factory.getCursor(context)) {
                    //noinspection StatementWithEmptyBody
                    while (cursor.hasNext()) {
                        // Drain rows until the malformed row fails the filter.
                    }
                    Assert.fail("expected error for: " + sql);
                } catch (CairoException e) {
                    TestUtils.assertEquals(sql, expectedError, e.getFlyweightMessage());
                    Assert.assertEquals(sql, sql.lastIndexOf(' ') + 1, e.getPosition());
                } finally {
                    if (locks != null) {
                        locks.setTestAcquireLatch(null);
                    }
                }
                if (isParallel) {
                    Assert.assertEquals("worker must acquire a per-worker filter slot for: " + sql, 0, acquired.getCount());
                    TestUtils.assertNoSlotLeak(factory, sql);
                }
            }
        }
    }

    private static void assertFactoryNonDeterministic(String sql, boolean expected, int jitMode) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            final RecordCursorFactory inner = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;
            Assert.assertNotNull(sql, inner);
            Assert.assertEquals(
                    sql + " [" + inner.getClass().getSimpleName() + ", jitMode=" + jitMode + "]",
                    expected,
                    inner.isNonDeterministic()
            );
        }
    }

    private static void assertPlanContains(RecordCursorFactory factory, String expected) {
        planSink.of(factory, sqlExecutionContext);
        TestUtils.assertContains(planSink.getSink(), expected);
    }

    /**
     * Asserts that the query fails when it runs, with the error at the position, unless that is -1.
     */
    private static void assertRunFails(RecordCursorFactory factory, String sql, int position, String error) {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            TestUtils.drainCursor(cursor);
            Assert.fail("the query should fail: " + sql);
        } catch (CairoException | SqlException e) {
            TestUtils.assertEquals(sql, error, e.getFlyweightMessage());
            if (position != -1) {
                Assert.assertEquals(sql, position, e.getPosition());
            }
        }
    }

    private static void assertSameRows(RecordCursorFactory expected, RecordCursorFactory actual, String message) throws SqlException {
        try (
                RecordCursor expectedCursor = expected.getCursor(sqlExecutionContext);
                RecordCursor actualCursor = actual.getCursor(sqlExecutionContext)
        ) {
            TestUtils.assertEquals(expectedCursor, expected.getMetadata(), actualCursor, actual.getMetadata(), false);
        } catch (AssertionError e) {
            throw new AssertionError(message, e);
        }
    }

    /**
     * Creates table t with a row every hour from 2024-01-01T00:00 to 2024-01-04T23:00 and a symbol
     * column, and table ti with the same rows and an indexed symbol column.
     */
    private static void createContextTables() throws SqlException {
        execute("""
                CREATE TABLE t AS (
                    SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts,
                           (CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END)::SYMBOL s
                    FROM long_sequence(96)
                ) TIMESTAMP(ts) PARTITION BY DAY
                """);
        execute("CREATE TABLE ti (ts TIMESTAMP, s SYMBOL INDEX) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO ti SELECT ts, s FROM t");
    }

    /**
     * Creates table t with a row every 30 minutes from 2025-01-15T00:00 to 2025-01-27T23:30, 624
     * rows, in the designated timestamp ts, in timestamp ts2 and in DATE d, and v of 1 to 624, table
     * tn with the same rows in a designated nanosecond timestamp, and table tu with them in a table
     * without partitions.
     */
    private static void createHalfHourTables() throws SqlException {
        execute("""
                CREATE TABLE t AS (
                    SELECT timestamp_sequence('2025-01-15T00:00:00.000000Z', 1_800_000_000L) ts,
                           timestamp_sequence('2025-01-15T00:00:00.000000Z', 1_800_000_000L) ts2,
                           timestamp_sequence('2025-01-15T00:00:00.000000Z', 1_800_000_000L)::DATE d,
                           x v
                    FROM long_sequence(624)
                ) TIMESTAMP(ts) PARTITION BY DAY
                """);
        execute("CREATE TABLE tn (ts TIMESTAMP_NS, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO tn SELECT ts::TIMESTAMP_NS, v FROM t");
        execute("CREATE TABLE tu (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY NONE");
        execute("INSERT INTO tu SELECT ts, v FROM t");
    }

    private static void createHourlyTable() throws SqlException {
        // hourly rows from 2024-01-01T00:00 to 2024-01-04T23:00
        execute("""
                CREATE TABLE t AS (
                    SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts
                    FROM long_sequence(96)
                ) TIMESTAMP(ts) PARTITION BY DAY
                """);
    }

    /**
     * Creates table m with a row every minute of 2025-01-24 to 2025-01-27, 5,760 rows, in the
     * designated timestamp ts and in timestamp ts2, and v of 1 to 5,760, and table mn with the same rows
     * in a designated nanosecond timestamp.
     */
    private static void createMinuteTables() throws SqlException {
        execute("""
                CREATE TABLE m AS (
                    SELECT timestamp_sequence('2025-01-24T00:00:00.000000Z', 60_000_000L) ts,
                           timestamp_sequence('2025-01-24T00:00:00.000000Z', 60_000_000L) ts2,
                           x v
                    FROM long_sequence(5_760)
                ) TIMESTAMP(ts) PARTITION BY DAY
                """);
        execute("CREATE TABLE mn (ts TIMESTAMP_NS, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO mn SELECT ts::TIMESTAMP_NS, v FROM m");
    }

    private static void createJanuaryAndSpringTable() throws SqlException {
        // hourly rows from 2024-01-01T00:00 to 2024-01-10T23:00, and from 2024-03-28T00:00 to
        // 2024-04-03T23:00, across the London spring-forward change on 2024-03-31
        execute("""
                CREATE TABLE t AS (
                    SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts
                    FROM long_sequence(240)
                ) TIMESTAMP(ts) PARTITION BY DAY
                """);
        execute("INSERT INTO t SELECT timestamp_sequence('2024-03-28T00:00:00.000000Z', 3_600_000_000L) ts FROM long_sequence(168)");
    }

    /**
     * Creates table t of {@link #longRangeTableDdl}.
     */
    private static void createLongRangeTable(String timestampType) throws SqlException {
        execute(longRangeTableDdl(timestampType));
    }

    private static String insertEveryTenMinutes(String from, int count) {
        return "INSERT INTO t SELECT ts, ts FROM (SELECT '" + from + "'::timestamp + (x - 1) * 600_000_000 ts FROM long_sequence(" + count + "))";
    }

    /**
     * Returns an INSERT of rows at 09:00, 10:30 and 14:30 of the day, in ts and in ts2.
     */
    private static String insertSlotRows(String day) {
        return "INSERT INTO t VALUES ('" + day + "T09:00:00.000000Z', '" + day + "T09:00:00.000000Z'), ('"
                + day + "T10:30:00.000000Z', '" + day + "T10:30:00.000000Z'), ('"
                + day + "T14:30:00.000000Z', '" + day + "T14:30:00.000000Z')";
    }

    /**
     * Returns the DDL of table t, with a row at 09:30 and one at 10:30 of each day from 2022-04-01 to
     * 2026-07-01, 3,106 rows, in a designated timestamp of the type, and a column v of 1 to 3,106.
     */
    private static String longRangeTableDdl(String timestampType) {
        return "CREATE TABLE t AS (SELECT dateadd('h', ((x - 1) % 2)::INT, dateadd('d', ((x - 1) / 2)::INT, '2022-04-01T09:30:00.000000Z'::"
                + timestampType + ")) ts, x v FROM long_sequence(3_106)) TIMESTAMP(ts) PARTITION BY MONTH";
    }

    private static void createWorkerCloneTickTable(CairoEngine eng, SqlExecutionContext ctx, boolean wal) throws SqlException {
        final String tableName = wal ? "t_wal" : "t";
        eng.execute("CREATE TABLE " + tableName + """
                 (
                    x LONG,
                    s STRING,
                    sym SYMBOL INDEX TYPE POSTING INCLUDE (s, tm),
                    sym_plain SYMBOL,
                    s_ts STRING,
                    tm TIMESTAMP,
                    tn TIMESTAMP_NS,
                    dt DATE,
                    ts TIMESTAMP
                ) TIMESTAMP(ts) PARTITION BY DAY""" + (wal ? " WAL" : ""), ctx);
        eng.execute("INSERT INTO " + tableName + """
                 SELECT x,
                       CASE WHEN x % 2 = 0 THEN 'abc1' ELSE 'def2' END::STRING,
                       CASE WHEN x % 2 = 0 OR x IN (21, 51) THEN 'abc1' ELSE 'def2' END::SYMBOL,
                       CASE WHEN x % 2 = 0 THEN 'abc1' ELSE 'def2' END::SYMBOL,
                       CASE
                           WHEN x <= 20 THEN '2025-01-24T10:00:00'
                           WHEN x <= 30 THEN '2025-01-24T15:00:00'
                           WHEN x <= 40 THEN '2025-01-24T23:00:00'
                           WHEN x <= 50 THEN '2025-01-27T10:00:00'
                           WHEN x <= 60 THEN '2025-01-27T15:00:00'
                           WHEN x <= 70 THEN '2025-01-27T19:00:00'
                           ELSE '2025-01-27T23:00:00'
                       END::STRING,
                       CASE
                           WHEN x <= 20 THEN '2025-01-24T10:00:00.000000Z'
                           WHEN x <= 30 THEN '2025-01-24T15:00:00.000000Z'
                           WHEN x <= 40 THEN '2025-01-24T23:00:00.000000Z'
                           WHEN x <= 50 THEN '2025-01-27T10:00:00.000000Z'
                           WHEN x <= 60 THEN '2025-01-27T15:00:00.000000Z'
                           WHEN x <= 70 THEN '2025-01-27T19:00:00.000000Z'
                           ELSE '2025-01-27T23:00:00.000000Z'
                       END::TIMESTAMP,
                       CASE
                           WHEN x <= 20 THEN '2025-01-24T10:00:00.000000000Z'
                           WHEN x <= 30 THEN '2025-01-24T15:00:00.000000000Z'
                           WHEN x <= 40 THEN '2025-01-24T23:00:00.000000000Z'
                           WHEN x <= 50 THEN '2025-01-27T10:00:00.000000000Z'
                           WHEN x <= 60 THEN '2025-01-27T15:00:00.000000000Z'
                           WHEN x <= 70 THEN '2025-01-27T19:00:00.000000000Z'
                           ELSE '2025-01-27T23:00:00.000000000Z'
                       END::TIMESTAMP_NS,
                       CASE
                           WHEN x <= 20 THEN '2025-01-24T10:00:00.000Z'
                           WHEN x <= 30 THEN '2025-01-24T15:00:00.000Z'
                           WHEN x <= 40 THEN '2025-01-24T23:00:00.000Z'
                           WHEN x <= 50 THEN '2025-01-27T10:00:00.000Z'
                           WHEN x <= 60 THEN '2025-01-27T15:00:00.000Z'
                           WHEN x <= 70 THEN '2025-01-27T19:00:00.000Z'
                           ELSE '2025-01-27T23:00:00.000Z'
                       END::DATE,
                       CASE
                           WHEN x <= 20 THEN '2025-01-24T10:00:00.000000Z'
                           WHEN x <= 30 THEN '2025-01-24T15:00:00.000000Z'
                           WHEN x <= 40 THEN '2025-01-24T23:00:00.000000Z'
                           WHEN x <= 50 THEN '2025-01-27T10:00:00.000000Z'
                           WHEN x <= 60 THEN '2025-01-27T15:00:00.000000Z'
                           WHEN x <= 70 THEN '2025-01-27T19:00:00.000000Z'
                           ELSE '2025-01-27T23:00:00.000000Z'
                       END::TIMESTAMP
                FROM long_sequence(80)
                """, ctx);
        eng.execute("INSERT INTO " + tableName + """
                 VALUES
                (81, 'abc1', 'abc1', 'abc1', NULL, NULL, NULL, NULL, '2025-01-27T23:30:00.000000Z'),
                (82, 'abc1', 'abc1', 'abc1', NULL, NULL, NULL, NULL, '2025-01-27T23:30:00.000000Z')
                """, ctx);
        if (wal) {
            drainWalQueue(eng);
        }
    }

    private static long executeCountOrRowCount(RecordCursorFactory factory, SqlExecutionContext ctx, boolean isRowCount) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            if (isRowCount) {
                long rows = 0;
                while (cursor.hasNext()) {
                    rows++;
                }
                return rows;
            }
            Assert.assertTrue(cursor.hasNext());
            return cursor.getRecord().getLong(0);
        }
    }

    private static void useCountingTickCalendar(AtomicLong xnysLookups) {
        final TickCalendarService countingService = exchange -> {
            if (Chars.equalsIgnoreCase("XNYS", exchange)) {
                xnysLookups.incrementAndGet();
            }
            return TestTickCalendarService.INSTANCE.getSchedule(exchange);
        };
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> countingService;
            }
        };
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
     * Compiles the query once at 10:00, runs it, then runs the same factory again at 15:00 after more rows
     * arrive. The table also holds a row at 23:00 that $now never reaches.
     */
    private void assertCachedFilterFollowsNow(String query, String expectedAt10, String expectedAt15) throws Exception {
        setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
        try {
            // The JIT is the path that compiles the filter to native code, so pin it on
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            final ObjList<MutationStep> steps = new ObjList<>();
            // a row every 10 minutes from midnight to 10:00
            steps.add(MutationStep.of(insertEveryTenMinutes("2024-01-02T00:00:00.000000Z", 61), expectedAt10));
            // and from 10:10 to 15:00, written after the factory compiled
            steps.add(MutationStep.of(
                    () -> setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T15:00:00.000000Z")),
                    insertEveryTenMinutes("2024-01-02T10:10:00.000000Z", 30),
                    expectedAt15
            ));
            assertQuery(query)
                    .noRandomAccess()
                    .expectSize()
                    .ddl(
                            "CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                            "INSERT INTO t VALUES ('2024-01-02T23:00:00.000000Z', '2024-01-02T23:00:00.000000Z')"
                    )
                    .mutateStepwise(steps);
        } finally {
            setCurrentMicros(-1);
        }
    }

    /**
     * Asserts the count, first and last timestamp of the rows of the table that the condition
     * selects.
     */
    private void assertCountMinMax(String table, String condition, String expected) throws Exception {
        assertQuery("SELECT count(), min(ts), max(ts) FROM " + table + " WHERE " + condition)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns(expected);
    }

    private void assertFilterRows(String condition, String expectedPlan, String expectedRow) throws Exception {
        assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE " + condition)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .withPlanContaining(expectedPlan)
                .returns("count\tmin\tmax\n" + expectedRow + "\n");
    }

    /**
     * Compiles the query on 2024-01-02 and runs it over the rows of that day, then runs the same
     * factory again on 2024-01-03, after the rows of that day arrive. Each day has rows at 09:00,
     * 10:30 and 14:30, see {@link #insertSlotRows}.
     */
    private void assertHeldFactoryFollowsDayChange(String query, String expectedRowOnDay1, String expectedRowOnDay2) throws Exception {
        execute("DROP TABLE IF EXISTS t");
        setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z"));
        try {
            final ObjList<MutationStep> steps = new ObjList<>();
            steps.add(MutationStep.of(insertSlotRows("2024-01-02"), "count\tmin\tmax\n" + expectedRowOnDay1 + "\n"));
            steps.add(MutationStep.of(
                    () -> setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-03T12:00:00.000000Z")),
                    insertSlotRows("2024-01-03"),
                    "count\tmin\tmax\n" + expectedRowOnDay2 + "\n"
            ));
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .ddl("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY")
                    .mutateStepwise(steps);
        } finally {
            setCurrentMicros(-1);
        }
    }

    private void assertIntrinsicRows(String condition, String expectedRow) throws Exception {
        assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE " + condition)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("count\tmin\tmax\n" + expectedRow + "\n");
    }


    /**
     * Asserts the rows of {@code a join b} and of {@code b join a}. Both conditions narrow the
     * interval scan, which reads no partition at all when they select nothing.
     */
    private void assertIntrinsicRowsInBothOrders(String a, String join, String b, String expectedRow) throws Exception {
        for (String condition : new String[]{a + join + b, b + join + a}) {
            assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE " + condition)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining(expectedRow.startsWith("0\t") ? "" : "Interval forward scan")
                    .returns("count\tmin\tmax\n" + expectedRow + "\n");
        }
    }

    /**
     * Asserts that a query with the tick expression fails when it compiles, before it runs, at the
     * position of the expression: in the interval scan, under NOT IN, in the row filter, on another
     * timestamp column, through a function of the designated timestamp, and below a dateadd() of it.
     */
    private void assertLiteralFailsWhenQueryCompiles(String tickExpr, String expectedError) {
        assertLiteralFailsWhenQueryCompiles(tickExpr, 0, expectedError);
    }

    private void assertLiteralFailsWhenQueryCompiles(String tickExpr, int literalErrorOffset, String expectedError) {
        for (String sql : new String[]{
                "SELECT count() FROM t WHERE ts IN '" + tickExpr + "'",
                "SELECT count() FROM t WHERE ts NOT IN '" + tickExpr + "'",
                "SELECT count() FROM t WHERE ts IN '" + tickExpr + "' OR ts = 0",
                "SELECT count() FROM t WHERE ts2 IN '" + tickExpr + "'",
                "SELECT count() FROM t WHERE dateadd('h', 1, ts) IN '" + tickExpr + "'",
                // the optimiser pushes the condition below the dateadd() as an offset of the scan
                "SELECT count() FROM (SELECT dateadd('h', -1, ts) tt FROM t) WHERE tt IN '" + tickExpr + "'"
        }) {
            try (RecordCursorFactory ignore = select(sql)) {
                Assert.fail("compiled: " + sql);
            } catch (SqlException e) {
                TestUtils.assertContains(sql, e.getFlyweightMessage(), expectedError);
                Assert.assertEquals(sql, sql.indexOf("'" + tickExpr) + literalErrorOffset, e.getPosition());
            }
        }
    }

    /**
     * Asserts the 1,001 rows at 09:30 that the tick expression selects from table t of
     * {@link #longRangeTableDdl}, from the first day to the last, in the interval scan, in the row
     * filter with the JIT on and off, through an offset of the designated timestamp, and with a bind
     * variable, and the 2,105 other rows under NOT IN. The fraction of a second has the digits of the
     * timestamp type.
     */
    private void assertLongTickDateRangeRows(String tickExpr, String firstDay, String lastDay, String fraction) throws Exception {
        final String selected = "count\tmin\tmax\n1001\t" + firstDay + "T09:30:00." + fraction + "Z\t" + lastDay + "T09:30:00." + fraction + "Z\n";
        assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE ts IN '" + tickExpr + "'")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .withPlanContaining("Interval forward scan")
                .returns(selected);
        final int jitMode = sqlExecutionContext.getJitMode();
        try {
            for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(mode);
                assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE ts IN '" + tickExpr + "' OR v = -1")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("filter: (ts in [")
                        .returns(selected);
            }
        } finally {
            sqlExecutionContext.setJitMode(jitMode);
        }
        // the rows outside the ranges, from the first row to the last
        assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE ts NOT IN '" + tickExpr + "'")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("count\tmin\tmax\n2105\t2022-04-01T09:30:00." + fraction + "Z\t2026-07-01T10:30:00." + fraction + "Z\n");
        // an hour before the rows at 10:30
        assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE dateadd('h', -1, ts) IN '" + tickExpr + "'")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("count\tmin\tmax\n1001\t" + firstDay + "T10:30:00." + fraction + "Z\t" + lastDay + "T10:30:00." + fraction + "Z\n");
        // the parser, which a bind variable takes
        bindVariableService.clear();
        bindVariableService.setStr(0, tickExpr);
        try {
            assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE ts IN $1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(selected);
        } finally {
            bindVariableService.clear();
        }
    }

    /**
     * Asserts the count, first and last minute of the rows of the tables of {@link #createMinuteTables}
     * that the literal selects, in the interval scan, in the row filter of an OR with the JIT on and
     * off, on ts2, on the nanosecond timestamp, and an hour earlier through dateadd('h', 1, ts); the
     * other rows under NOT IN; and the count of the rows of its STRING bind variable, which fails on the
     * list where bindCount is -1.
     */
    private void assertMinuteRowsInEveryFilterPath(String tickExpr, int count, String first, String last, int bindCount) throws Exception {
        final String literal = "'" + tickExpr + "'";
        final String rows = count + "\t" + first + ":00.000000Z\t" + last + ":00.000000Z";
        final String expected = "count\tmin\tmax\n" + rows + "\n";
        assertCountMinMax("m", "ts IN " + literal, expected);
        assertCountMinMax("m", "ts2 IN " + literal, expected);
        final int jitMode = sqlExecutionContext.getJitMode();
        try {
            for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(mode);
                assertCountMinMax("m", "ts IN " + literal + " OR v = -1", expected);
            }
        } finally {
            sqlExecutionContext.setJitMode(jitMode);
        }
        assertCountMinMax("m", "ts NOT IN " + literal, "count\tmin\tmax\n" + (5_760 - count) + "\t2025-01-24T00:00:00.000000Z\t2025-01-27T23:59:00.000000Z\n");
        assertCountMinMax("mn", "ts IN " + literal, "count\tmin\tmax\n" + count + "\t" + first + ":00.000000000Z\t" + last + ":00.000000000Z\n");
        final long hour = 3_600_000_000L;
        final StringSink shifted = new StringSink();
        shifted.put("count\tmin\tmax\n").put(count).put('\t');
        MicrosFormatUtils.appendDateTimeUSec(shifted, MicrosFormatUtils.parseTimestamp(first + ":00.000000Z") - hour);
        shifted.put('\t');
        MicrosFormatUtils.appendDateTimeUSec(shifted, MicrosFormatUtils.parseTimestamp(last + ":00.000000Z") - hour);
        shifted.put('\n');
        assertCountMinMax("m", "dateadd('h', 1, ts) IN " + literal, shifted.toString());
        bindVariableService.clear();
        bindVariableService.setStr(0, tickExpr);
        try {
            final String bindSql = "SELECT count() FROM m WHERE ts IN $1";
            if (bindCount < 0) {
                assertExceptionNoLeakCheck(bindSql, bindSql.indexOf("$1"), "Unclosed '[' in date list");
            } else {
                assertQuery(bindSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n" + bindCount + "\n");
            }
        } finally {
            bindVariableService.clear();
        }
    }

    /**
     * Asserts that a malformed tick expression stored in a STRING or VARCHAR column fails the
     * query at the column position both with parallel filtering on (on a started worker pool, with
     * a worker copy of the filter executing) and off, across row-filter, count-only, and fused
     * group-by paths. Runs against both a four-partition table with the malformed row in the last
     * partition and a single-partition table where {@link SlotGatedWorkStealingStrategy} holds the
     * owner until a worker takes the sole frame, and verifies that no per-worker slots leak and
     * the table keeps answering after the failures.
     */
    private void assertMalformedRowTickExprFailsWithParallelFilterOnAndOff(
            String validExpr,
            String malformedExpr,
            String expectedError
    ) throws Exception {
        final FactoryProvider previousFactoryProvider = factoryProvider;
        factoryProvider = SlotGatedWorkStealingStrategy.newFactoryProvider();
        try {
            assertMemoryLeak(() -> {
                final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
                TestUtils.execute(
                        pool,
                        (engine, compiler, context) -> {
                            engine.execute(
                                    "CREATE TABLE t AS ("
                                            + " SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts,"
                                            + " (CASE WHEN x = 80 THEN '" + malformedExpr + "' ELSE '" + validExpr + "' END) s,"
                                            + " (CASE WHEN x = 80 THEN '" + malformedExpr + "' ELSE '" + validExpr + "' END)::VARCHAR vc"
                                            + " FROM long_sequence(96)"
                                            + ") TIMESTAMP(ts) PARTITION BY DAY",
                                    context
                            );
                            engine.execute(
                                    "CREATE TABLE t_single AS ("
                                            + " SELECT timestamp_sequence('2024-01-02T00:00:00.000000Z', 3_600_000_000L) ts,"
                                            + " (CASE WHEN x = 12 THEN '" + malformedExpr + "' ELSE '" + validExpr + "' END) s,"
                                            + " (CASE WHEN x = 12 THEN '" + malformedExpr + "' ELSE '" + validExpr + "' END)::VARCHAR vc"
                                            + " FROM long_sequence(24)"
                                            + ") TIMESTAMP(ts) PARTITION BY DAY",
                                    context
                            );
                            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
                            final boolean isParallelFilterEnabled = context.isParallelFilterEnabled();
                            try {
                                context.initNow();
                                for (boolean isParallel : new boolean[]{true, false}) {
                                    context.setParallelFilterEnabled(isParallel);
                                    for (String table : new String[]{"t", "t_single"}) {
                                        for (String column : new String[]{"s", "vc"}) {
                                            final String selectSql = "SELECT ts FROM " + table + " WHERE ts IN " + column;
                                            final String countSql = "SELECT count() FROM " + table + " WHERE ts IN " + column;
                                            final String aggSql = "SELECT count(), min(ts), max(ts) FROM " + table + " WHERE ts IN " + column;

                                            assertQuery(selectSql)
                                                    .withEngine(engine)
                                                    .withContext(context)
                                                    .noLeakCheck()
                                                    .assertsPlanContaining(isParallel ? "Async Filter workers: 4" : "Filter filter: ts in " + column);
                                            assertQuery(countSql)
                                                    .withEngine(engine)
                                                    .withContext(context)
                                                    .noLeakCheck()
                                                    .assertsPlanContaining(isParallel ? "Async Filter workers: 4" : "Filter filter: ts in " + column);
                                            assertQuery(aggSql)
                                                    .withEngine(engine)
                                                    .withContext(context)
                                                    .noLeakCheck()
                                                    .assertsPlanContaining(isParallel ? "Async Group By workers: 4" : "Filter filter: ts in " + column);

                                            for (String sql : new String[]{selectSql, countSql, aggSql}) {
                                                assertRowFilterQueryFails(compiler, context, sql, expectedError, isParallel);
                                            }
                                        }
                                    }
                                }
                                assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE ts IN '" + validExpr + "'")
                                        .withEngine(engine)
                                        .withContext(context)
                                        .noLeakCheck()
                                        .noRandomAccess()
                                        .expectSize()
                                        .withPlanContaining("Interval forward scan")
                                        .returns("count\tmin\tmax\n2\t2024-01-02T09:00:00.000000Z\t2024-01-02T10:00:00.000000Z\n");
                            } finally {
                                context.setParallelFilterEnabled(isParallelFilterEnabled);
                                setCurrentMicros(-1);
                            }
                        },
                        configuration,
                        LOG
                );
            });
        } finally {
            factoryProvider = previousFactoryProvider;
        }
    }

    /**
     * Asserts that the tick expression fails the query at its position, in the interval scan and in
     * the row filter, both as a literal and as a bind variable. SQL compiles a literal with a date
     * variable and parses a bind variable, so a malformed expression must fail on both paths rather
     * than select rows on one of them. The table has a row every hour from 2024-01-01 to 2024-01-04,
     * and "now" is 2024-01-02T10:00Z.
     */
    private void assertMalformedTickExprFails(String tickExpr, String expectedError) throws Exception {
        assertMemoryLeak(() -> {
            createHourlyTable();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            try {
                assertQueryFails("SELECT count() FROM t WHERE ts IN '" + tickExpr + "'", tickExpr, expectedError);
                assertQueryFails("SELECT count() FROM t WHERE ts IN '" + tickExpr + "' OR ts = 0", tickExpr, expectedError);
                bindVariableService.clear();
                bindVariableService.setStr(0, tickExpr);
                assertQueryFails("SELECT count() FROM t WHERE ts IN $1", tickExpr, expectedError);
                assertQueryFails("SELECT count() FROM t WHERE ts IN $1 OR ts = 0", tickExpr, expectedError);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    private void assertQueryFails(String sql, String tickExpr, String expectedError) throws Exception {
        try {
            assertExceptionNoLeakCheck(sql, 34, expectedError);
        } catch (AssertionError e) {
            throw new AssertionError(sql + " with tick expression " + tickExpr, e);
        }
    }

    /**
     * Compiles a query with the range from 09:30 to "now" at the "now" of the context, and asserts
     * that the compile leaves the compile probe flag down, that the query fails on the range when
     * it runs at 03:00, and that it counts the row at 11:00, with the filter, when it runs at 12:00.
     * It runs on the tables of {@link #createContextTables}.
     */
    private void assertRangeQueryCompiles(String expectedFilter) throws Exception {
        final String sql = "SELECT count() FROM t WHERE ts IN '$today + 570m..$now' AND s = 'a'";
        try (RecordCursorFactory factory = select(sql)) {
            Assert.assertFalse(sqlExecutionContext.isCompileProbe());
            setCurrentMicros(NOW_0300);
            assertRunFails(factory, sql, sql.indexOf('\''), RANGE_ORDER_ERROR);
            setCurrentMicros(NOW_1200);
            assertPlanContains(factory, expectedFilter);
            assertFactory(factory)
                    .withContext(sqlExecutionContext)
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n1\n");
        }
    }

    private void assertTickExprBindVariableMatches(String tickExpr, String expectedRow) throws Exception {
        final String expected = "count\tmin\tmax\n" + expectedRow + "\n";
        bindVariableService.clear();
        bindVariableService.setStr(0, tickExpr);
        // the interval scan parses the bind variable when the query executes
        assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE ts IN $1")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .withPlanContaining("Interval forward scan")
                .returns(expected);
        // the OR keeps the IN in the row filter, which parses the bind variable on its own
        assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE ts IN $1 OR ts > '2030-01-01'")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .withPlanContaining("Frame forward scan")
                .returns(expected);
    }

    /**
     * Asserts that a query fails at the position of the tick expression wherever it holds it: with
     * the literal as it compiles, and with a bind variable of the bind value as it runs. It runs on
     * the tables of {@link #createContextTables}.
     */
    private void assertTickExprFailsInEveryContext(String literal, String literalError, String bindValue, String bindError) throws Exception {
        assertTickExprFailsInEveryContext(literal, 0, literalError, bindValue, bindError);
    }

    private void assertTickExprFailsInEveryContext(
            String literal,
            int literalErrorOffset,
            String literalError,
            String bindValue,
            String bindError
    ) throws Exception {
        // ? stands for the tick expression
        for (String query : new String[]{
                "WITH c AS (SELECT * FROM t WHERE ts IN ?) SELECT count() FROM c",
                "SELECT count() FROM (SELECT * FROM t WHERE ts IN ?)",
                "SELECT count() FROM (SELECT * FROM t WHERE ts IN ?) a JOIN t b ON a.s = b.s",
                "SELECT count() FROM t a JOIN (SELECT * FROM t WHERE ts IN ?) b ON a.s = b.s",
                "SELECT count() FROM (SELECT * FROM t WHERE ts IN ?) a LEFT JOIN t b ON a.s = b.s",
                "SELECT count() FROM t a LEFT JOIN (SELECT * FROM t WHERE ts IN ?) b ON a.s = b.s",
                "SELECT count() FROM (SELECT * FROM t WHERE ts IN ?) a ASOF JOIN t b",
                "SELECT count() FROM t a ASOF JOIN (SELECT * FROM t WHERE ts IN ?) b",
                "SELECT count() FROM (SELECT * FROM t WHERE ts IN ?) a CROSS JOIN t b",
                "SELECT count() FROM t a CROSS JOIN (SELECT * FROM t WHERE ts IN ?) b",
                "SELECT ts FROM t WHERE ts IN ? UNION SELECT ts FROM t",
                "SELECT ts FROM t UNION SELECT ts FROM t WHERE ts IN ?",
                "SELECT ts FROM t WHERE ts IN ? EXCEPT SELECT ts FROM t",
                "SELECT ts FROM t EXCEPT SELECT ts FROM t WHERE ts IN ?",
                "SELECT ts FROM t WHERE ts IN ? INTERSECT SELECT ts FROM t",
                "SELECT ts FROM t INTERSECT SELECT ts FROM t WHERE ts IN ?",
                "SELECT s, count() FROM t WHERE ts IN ? GROUP BY s",
                "SELECT * FROM t WHERE ts IN ? LATEST ON ts PARTITION BY s",
                "SELECT ts, count() FROM t WHERE ts IN ? SAMPLE BY 1h",
                "SELECT ts, row_number() OVER (PARTITION BY s ORDER BY ts) FROM t WHERE ts IN ?",
                "SELECT * FROM t WHERE ts IN ? ORDER BY ts LIMIT -1",
                // a symbol without an index, and one with an index
                "SELECT count() FROM t WHERE s = 'a' AND ts IN ?",
                "SELECT count() FROM ti WHERE s = 'a' AND ts IN ?"
        }) {
            final String literalSql = query.replace("?", "'" + literal + "'");
            final int literalPos = literalSql.indexOf("'" + literal) + literalErrorOffset;
            assertExceptionNoLeakCheck(literalSql, literalPos, literalError);
            final String bindSql = query.replace("?", "$1");
            bindVariableService.clear();
            bindVariableService.setStr(0, bindValue);
            assertExceptionNoLeakCheck(bindSql, bindSql.indexOf("$1"), bindError);
            bindVariableService.clear();
        }
        // EXPLAIN compiles the query without running it
        final String explain = "EXPLAIN SELECT * FROM t WHERE ts IN '" + literal + "'";
        assertExceptionNoLeakCheck(explain, explain.indexOf('\'') + literalErrorOffset, literalError);
    }

    /**
     * Asserts that the tick expression selects the given number of rows of the tables of
     * {@link #createHalfHourTables}, from the first minute to the last, and NOT IN the other rows,
     * on the designated timestamp, which takes the interval scan, on another timestamp, on a DATE,
     * on a designated nanosecond timestamp and in a table without partitions, in the row filter of
     * an OR with the JIT on and off, as a literal, and as a bind variable of STRING and of VARCHAR
     * type.
     */
    private void assertTickExprInEveryFilterPath(String tickExpr, int count, String firstMinute, String lastMinute) throws Exception {
        // the column, its table, and the seconds and fraction of a second that it prints
        final String[][] columns = {
                {"ts", "t", ":00.000000Z"},
                {"ts2", "t", ":00.000000Z"},
                {"d", "t", ":00.000Z"},
                {"ts", "tn", ":00.000000000Z"},
                {"ts", "tu", ":00.000000Z"}
        };
        final int jitMode = sqlExecutionContext.getJitMode();
        try {
            for (String[] column : columns) {
                final String in = "count\tmin\tmax\n" + count + '\t'
                        + (count > 0 ? firstMinute + column[2] : "") + '\t'
                        + (count > 0 ? lastMinute + column[2] : "") + '\n';
                final String notIn = "count\tmin\tmax\n" + (624 - count) + "\t2025-01-15T00:00" + column[2] + "\t2025-01-27T23:30" + column[2] + '\n';
                final String select = "SELECT count(), min(" + column[0] + "), max(" + column[0] + ") FROM " + column[1] + " WHERE " + column[0];
                for (int holder = 0; holder < 3; holder++) {
                    final String operand;
                    if (holder == 0) {
                        bindVariableService.clear();
                        operand = "'" + tickExpr + "'";
                    } else {
                        setTickExprBindVariable(tickExpr, holder == 2);
                        operand = "$1";
                    }
                    for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(mode);
                        final String context = tickExpr + " in " + column[1] + '.' + column[0] + " [holder=" + holder + ", jitMode=" + mode + ']';
                        for (String[] query : new String[][]{
                                {select + " IN " + operand, in},
                                {select + " IN " + operand + " OR v = -1", in},
                                {select + " NOT IN " + operand, notIn}
                        }) {
                            try {
                                assertQuery(query[0])
                                        .noLeakCheck()
                                        .noRandomAccess()
                                        .expectSize()
                                        .returns(query[1]);
                            } catch (AssertionError e) {
                                throw new AssertionError(context, e);
                            }
                        }
                    }
                }
            }
        } finally {
            bindVariableService.clear();
            sqlExecutionContext.setJitMode(jitMode);
        }
    }

    private void assertTickExprMatches(String tickExpr, String expectedRow) throws Exception {
        final String expected = "count\tmin\tmax\n" + expectedRow + "\n";
        // the IN on the designated timestamp becomes an interval scan
        assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE ts IN '" + tickExpr + "'")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .withPlanContaining("Interval forward scan")
                .returns(expected);
        // WhereClauseParser folds an OR of IN and = on the designated timestamp into the interval scan,
        // but not an OR with a range, so this IN stays in the row filter and the scan reads every row.
        // The JIT serializes the filter on its own, so check with the JIT on and off.
        final String filterQuery = "SELECT count(), min(ts), max(ts) FROM t WHERE ts IN '" + tickExpr + "' OR ts > '2030-01-01'";
        final int jitMode = sqlExecutionContext.getJitMode();
        try {
            for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(mode);
                assertQuery(filterQuery)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("filter: (ts in [", "Frame forward scan")
                        .returns(expected);
            }
        } finally {
            sqlExecutionContext.setJitMode(jitMode);
        }
    }

    @Test
    public void testCompiledPerSlotZoneTimeListSql() throws Exception {
        assertMemoryLeak(() -> {
            final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2026-06-15T12:00:00.000000Z"));
            try {
                for (String tsType : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                    execute("DROP TABLE IF EXISTS t_slot_tz");
                    execute("CREATE TABLE t_slot_tz (ts " + tsType + ", ts2 " + tsType + ", k INT) TIMESTAMP(ts) PARTITION BY DAY");
                    execute("""
                            INSERT INTO t_slot_tz VALUES
                                ('2025-12-15T09:00:30.000000Z', '2025-12-15T09:00:30.000000Z', 1),
                                ('2025-12-15T19:30:30.000000Z', '2025-12-15T19:30:30.000000Z', 2),
                                ('2026-06-15T08:00:30.000000Z', '2026-06-15T08:00:30.000000Z', 3),
                                ('2026-06-15T18:30:30.000000Z', '2026-06-15T18:30:30.000000Z', 4),
                                ('2026-06-15T19:30:30.000000Z', '2026-06-15T19:30:30.000000Z', 5),
                                ('2026-06-16T03:00:30.000000Z', '2026-06-16T03:00:30.000000Z', 6)
                            """);

                    // 400-day IANA range matches winter (09:00Z, 19:30Z) and summer (08:00Z, 18:30Z): k=1,2,3,4
                    final String iana400 = "[$today-400d..$today]T[09:00@Europe/London, 14:30@America/New_York]";
                    // 400-day fixed numeric range matches 08:00Z and 19:30Z: k=2,3,5
                    final String fixed400 = "[$today-400d..$today]T[09:00@+01:00,14:30@-05:00]";
                    // Single-day fixed numeric matches 2026-06-15T08:00Z: k=3
                    final String fixed1d = "[$today]T[09:00@+01:00]";
                    // Single-day opposite-sign global + per-slot offset: 2026-06-15T09:00@-18:00 = 2026-06-16T03:00Z: k=6
                    final String oppSign = "[$today]T[09:00@-18:00]@+18:00";

                    final String[][] cases = {
                            {iana400, "count\n4\n"},
                            {fixed400, "count\n3\n"},
                            {fixed1d, "count\n1\n"},
                            {oppSign, "count\n1\n"}
                    };
                    final int savedJit = sqlExecutionContext.getJitMode();
                    try {
                        for (String[] c : cases) {
                            final String expr = c[0];
                            final String expected = c[1];
                            assertQuery("SELECT count() FROM t_slot_tz WHERE ts IN '" + expr + "'")
                                    .noLeakCheck()
                                    .noRandomAccess()
                                    .expectSize()
                                    .withPlanContaining("Interval forward scan")
                                    .returns(expected);

                            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                                sqlExecutionContext.setJitMode(jitMode);
                                final var check = assertQuery("SELECT count() FROM t_slot_tz WHERE ts2 IN '" + expr + "'")
                                        .noLeakCheck()
                                        .noRandomAccess()
                                        .expectSize();
                                if (jitMode == SqlJitMode.JIT_MODE_ENABLED && !expr.contains("400d")) {
                                    check.withPlanContaining("Async JIT Filter");
                                }
                                check.returns(expected);
                            }

                            // Bind variable parity (STRING and VARCHAR)
                            for (boolean isVarchar : new boolean[]{false, true}) {
                                setTickExprBindVariable(expr, isVarchar);
                                assertQuery("SELECT count() FROM t_slot_tz WHERE ts IN $1")
                                        .noLeakCheck()
                                        .noRandomAccess()
                                        .expectSize()
                                        .returns(expected);
                                assertQuery("SELECT count() FROM t_slot_tz WHERE ts2 IN $1")
                                        .noLeakCheck()
                                        .noRandomAccess()
                                        .expectSize()
                                        .returns(expected);
                            }
                        }

                        // Monotonic timestamp inversion with opposite-sign global/per-slot offsets:
                        // dateadd('h', 0, ts) IN oppSign must match k=6 without dropping rows on probe bounds.
                        assertQuery("SELECT count() FROM t_slot_tz WHERE dateadd('h', 0, ts) IN '" + oppSign + "'")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\n1\n");
                        assertQuery("SELECT count() FROM t_slot_tz WHERE dateadd('h', 0, ts) IN '" + iana400 + "'")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\n4\n");

                        // Cached factory re-evaluated across clock change (winter -> summer DST).
                        sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                        try (RecordCursorFactory factory = select("SELECT count() FROM t_slot_tz WHERE ts IN '[$today]T[09:00@Europe/London,14:30@America/New_York]'")) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(2L, cursor.getRecord().getLong(0));
                            }
                            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-12-15T12:00:00.000000Z"));
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(2L, cursor.getRecord().getLong(0));
                            }
                            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2026-06-15T12:00:00.000000Z"));
                        }
                    } finally {
                        sqlExecutionContext.setJitMode(savedJit);
                        bindVariableService.clear();
                    }
                }
            } finally {
                setCurrentMicros(-1);
            }
            Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
        });
    }

    @Test
    public void testValidateWithExecutionContextZeroAllocAndSqlCompilePaths() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_val (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_val VALUES
                    ('2024-01-10T09:30:00.000000Z', '2024-01-10T09:30:00.000000Z'),
                    ('2025-01-24T09:30:00.000000Z', '2025-01-24T09:30:00.000000Z'),
                    ('2025-01-24T15:00:00.000000Z', '2025-01-24T15:00:00.000000Z')
                    """);
            final long nowMicros = MicrosFormatUtils.parseTimestamp("2025-01-24T12:00:00.000000Z");
            setCurrentMicros(nowMicros);
            try {
                final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
                final String expr = "[$today-1000d..$today]T09:00;1h";

                // 1. Direct validate(SqlExecutionContext) allocates zero heap bytes in steady state
                // for both microsecond and nanosecond timestamp drivers.
                try (TestUtils.ThreadMetricsScope<ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                    final ThreadMXBean bean = scope.getBean();
                    final long tid = Thread.currentThread().threadId();
                    for (int tsType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
                        final TimestampDriver driver = ColumnType.getTimestampDriver(tsType);
                        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expr, 0, expr.length(), 0)) {
                            for (int i = 0; i < 100; i++) {
                                compiled.validate(sqlExecutionContext);
                            }
                            long leastAlloc = Long.MAX_VALUE;
                            for (int round = 0; round < 5; round++) {
                                final long before = bean.getThreadAllocatedBytes(tid);
                                for (int i = 0; i < 50; i++) {
                                    compiled.validate(sqlExecutionContext);
                                }
                                leastAlloc = Math.min(leastAlloc, bean.getThreadAllocatedBytes(tid) - before);
                                if (leastAlloc == 0L) {
                                    break;
                                }
                            }
                            Assert.assertEquals("50 validate(sqlExecutionContext) calls allocated bytes", 0L, leastAlloc);
                            final int cap = IntervalUtils.getCompileTmpCapacityForTesting();
                            Assert.assertTrue("tlCompileTmp capacity out of expected range: " + cap, cap >= 2_002 && cap <= 4_096);
                        }
                    }
                }

                // 2. End-to-end SQL compile & execution through RuntimeIntervalModelBuilder (ts)
                // and InTimestampTimestampFunctionFactory (ts2), including cap-overflow cleanup.
                for (String col : new String[]{"ts", "ts2"}) {
                    assertQuery("SELECT count() FROM t_val WHERE " + col + " IN '" + expr + "'")
                            .noLeakCheck()
                            .expectSize()
                            .noRandomAccess()
                            .returns("count\n2\n");
                    Assert.assertTrue(col, IntervalUtils.getCompileTmpCapacityForTesting() <= 4_096);

                    final String errSql = "SELECT count() FROM t_val WHERE " + col + " IN '[$today-1050d..$today]T09:00;1h'";
                    assertExceptionNoLeakCheck(
                            errSql,
                            errSql.indexOf('\''),
                            "Date range expansion produces too many intervals (max 1024)"
                    );
                    Assert.assertTrue(col, IntervalUtils.getCompileTmpCapacityForTesting() <= 4_096);

                    // Table and compiler remain healthy after validation failure.
                    assertQuery("SELECT count() FROM t_val WHERE " + col + " IN '" + expr + "'")
                            .noLeakCheck()
                            .expectSize()
                            .noRandomAccess()
                            .returns("count\n2\n");
                }

                Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testBindAndColumnNamedTzTickCachingSql() throws Exception {
        assertMemoryLeak(() -> {
            final long nowMicros = MicrosFormatUtils.parseTimestamp("2025-09-26T12:00:00.000000Z");
            setCurrentMicros(nowMicros);
            try {
                final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
                execute("CREATE TABLE t_tz (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR");
                execute("""
                        INSERT INTO t_tz VALUES
                        ('2022-12-31T23:59:59.999999Z', '2022-12-31T23:59:59.999999Z'),
                        ('2023-01-01T00:00:00.000000Z', '2023-01-01T00:00:00.000000Z'),
                        ('2024-03-31T01:30:00.000000Z', '2024-03-31T01:30:00.000000Z'),
                        ('2024-10-27T00:30:00.000000Z', '2024-10-27T00:30:00.000000Z'),
                        ('2024-10-27T01:30:00.000000Z', '2024-10-27T01:30:00.000000Z'),
                        ('2025-09-26T22:59:59.999999Z', '2025-09-26T22:59:59.999999Z'),
                        ('2025-09-26T23:00:00.000000Z', '2025-09-26T23:00:00.000000Z')
                        """);
                execute("CREATE TABLE t_tz_ns (ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY YEAR");
                execute("""
                        INSERT INTO t_tz_ns VALUES
                        ('2023-01-01T00:00:00.000000000Z'),
                        ('2025-09-26T22:59:59.999999999Z'),
                        ('2025-09-26T23:00:00.000000000Z')
                        """);

                final StringBuilder datesSb = new StringBuilder("[");
                LocalDate d = LocalDate.of(2023, 1, 1);
                for (int i = 0; i < 1_000; i++) {
                    if (i > 0) {
                        datesSb.append(',');
                    }
                    datesSb.append(d);
                    d = d.plusDays(1);
                }
                final String dates1000London = datesSb.append("]@Europe/London").toString();
                final String range1000London = "$today-1000d..$today@Europe/London";
                final String springTz = "[2024-03-30,2024-03-31,2024-04-01]T01:30@Europe/London;30m";
                final String fallBackTz = "[2024-10-26,2024-10-27,2024-10-28]T01:30@Europe/London;30m";

                // 1. Bind variable queries across STRING/VARCHAR, designated/non-designated columns,
                // reusing one compiled query across different zones and after an invalid-zone error.
                for (boolean jit : new boolean[]{true, false}) {
                    sqlExecutionContext.setJitMode(jit ? SqlJitMode.JIT_MODE_ENABLED : SqlJitMode.JIT_MODE_DISABLED);
                    for (boolean isVarchar : new boolean[]{false, true}) {
                        for (String col : new String[]{"ts", "ts2"}) {
                            final String bindSql = "SELECT count() FROM t_tz WHERE " + col + " IN $1";
                            setTickExprBindVariable(dates1000London, isVarchar);
                            assertQuery(bindSql)
                                    .noLeakCheck()
                                    .expectSize()
                                    .noRandomAccess()
                                    .returns("count\n5\n");

                            setTickExprBindVariable(range1000London, isVarchar);
                            assertQuery(bindSql)
                                    .noLeakCheck()
                                    .expectSize()
                                    .noRandomAccess()
                                    .returns("count\n6\n");

                            setTickExprBindVariable(fallBackTz, isVarchar);
                            assertQuery(bindSql)
                                    .noLeakCheck()
                                    .expectSize()
                                    .noRandomAccess()
                                    .returns("count\n2\n");

                            setTickExprBindVariable(springTz, isVarchar);
                            assertQuery(bindSql)
                                    .noLeakCheck()
                                    .expectSize()
                                    .noRandomAccess()
                                    .returns("count\n0\n");

                            setTickExprBindVariable("[2023-01-01,2025-09-26]@+02:00", isVarchar);
                            assertQuery(bindSql)
                                    .noLeakCheck()
                                    .expectSize()
                                    .noRandomAccess()
                                    .returns("count\n2\n");

                            setTickExprBindVariable("[2023-01-01,2025-09-26]@UTC", isVarchar);
                            assertQuery(bindSql)
                                    .noLeakCheck()
                                    .expectSize()
                                    .noRandomAccess()
                                    .returns("count\n3\n");

                            // Error recovery: bad TZ followed by valid TZ reuse.
                            setTickExprBindVariable("[2023-01-01]@Bad/Zone", isVarchar);
                            assertExceptionNoLeakCheck(bindSql, bindSql.indexOf("$1"), "invalid timezone: Bad/Zone");

                            setTickExprBindVariable(dates1000London, isVarchar);
                            assertQuery(bindSql)
                                    .noLeakCheck()
                                    .expectSize()
                                    .noRandomAccess()
                                    .returns("count\n5\n");
                        }
                    }

                    setTickExprBindVariable(dates1000London, false);
                    assertQuery("SELECT count() FROM t_tz_ns WHERE ts IN $1")
                            .noLeakCheck()
                            .expectSize()
                            .noRandomAccess()
                            .returns("count\n2\n");
                }

                // 2. Column RHS mixing STRING and VARCHAR expressions, different zones, overrides, and NULL.
                execute("CREATE TABLE t_tz_col (id INT, ts TIMESTAMP, expr_str STRING, expr_vc VARCHAR) TIMESTAMP(ts) PARTITION BY YEAR");
                execute("INSERT INTO t_tz_col VALUES "
                        + "(1, '2024-06-01T00:00:00.000000Z', '" + dates1000London + "', '" + dates1000London + "'),"
                        + "(2, '2024-06-01T13:00:00.000000Z', '" + range1000London + "', '" + range1000London + "'),"
                        + "(3, '2024-06-01T13:00:00.000000Z', '[2024-06-01@America/New_York,2024-06-02]T[09:00,10:00]@Europe/London;15m', '[2024-06-01@America/New_York,2024-06-02]T[09:00,10:00]@Europe/London;15m'),"
                        + "(4, '2024-06-02T08:00:00.000000Z', '[2024-06-01@America/New_York,2024-06-02]T[09:00,10:00]@Europe/London;15m', '[2024-06-01@America/New_York,2024-06-02]T[09:00,10:00]@Europe/London;15m'),"
                        + "(5, '2024-10-27T01:30:00.000000Z', '" + fallBackTz + "', '" + fallBackTz + "'),"
                        + "(6, '2024-03-31T01:30:00.000000Z', '" + springTz + "', '" + springTz + "'),"
                        + "(7, '2025-09-26T23:00:00.000000Z', '" + dates1000London + "', '" + dates1000London + "'),"
                        + "(8, '2025-09-26T23:00:00.000000Z', '[2025-09-26]@UTC', '[2025-09-26]@UTC'),"
                        + "(9, '2025-09-26T23:00:00.000000Z', NULL, NULL)");
                for (String rhs : new String[]{"expr_str", "expr_vc"}) {
                    assertQuery("SELECT id FROM t_tz_col WHERE ts IN " + rhs + " ORDER BY id")
                            .noLeakCheck()
                            .returns("id\n1\n2\n3\n4\n5\n8\n");
                }

                Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
            } finally {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testAtCapDroppedIntervalsSqlPaths() throws Exception {
        assertMemoryLeak(() -> {
            final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
            final String repeat2024 = repeatTickToken("2024", 25);
            final String repeat01 = repeatTickToken("01", 20);
            final String repeat02 = repeatTickToken("02", 38);
            final String repeat03 = repeatTickToken("03", 20);
            final String repeat10 = repeatTickToken("10", 38);

            // L = 50,288 (12,288 disjoint dropped intervals + 19,000 x 2 spanning repeats).
            final String mon50k = "[2024-01-02T00:00:[00..23].[0..9][0..9][0,2,4,6,8],"
                    + "2024-01-02T00:00:24.[0..4][0..9][0,2,4,6,8],"
                    + "2024-01-02T00:00:24.5[0..6][0,2,4,6,8],"
                    + "2024-01-02T00:00:24.57[0,2,4],"
                    + repeat2024 + '-' + repeat01 + '-' + repeat02 + "T[00:00:][00,24].000]#mon";
            final String tz = "@America/New_York";
            final String dynDst50k = "[2024-03-10T02:00:[00..23].[0..9][0..9][0,2,4,6,8]" + tz + ','
                    + "2024-03-10T02:00:24.[0..4][0..9][0,2,4,6,8]" + tz + ','
                    + "2024-03-10T02:00:24.5[0..6][0,2,4,6,8]" + tz + ','
                    + "2024-03-10T02:00:24.57[0,2,4]" + tz + ','
                    + repeat2024 + '-' + repeat03 + '-' + repeat10 + "T[02:00:][00,24].000" + tz + ",$today]";

            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z"));
            try {
                // 1. Tableless static literal IN (constant-folded to FALSE with zero dropped-interval merges).
                long mergeBefore = IntervalUtils.getDroppedMergeIntervalCountForTesting();
                assertQuery("SELECT '2024-01-01'::timestamp IN '" + mon50k + "' AS m")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                m
                                false
                                """);
                Assert.assertEquals(0L, IntervalUtils.getDroppedMergeIntervalCountForTesting() - mergeBefore);
                Assert.assertEquals(32_768, IntervalUtils.getMaxRetainedDroppedIntervalsCapacityForTesting());

                // 2. Tableless per-element DST fallback with ,$today (re-evaluated on every cursor pass).
                mergeBefore = IntervalUtils.getDroppedMergeIntervalCountForTesting();
                assertQuery("SELECT '2024-01-01'::timestamp IN '" + dynDst50k + "' AS m")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                m
                                false
                                """);
                assertQuery("SELECT '2024-01-02T15:00:00'::timestamp IN '" + dynDst50k + "' AS m")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                m
                                true
                                """);
                Assert.assertEquals(0L, IntervalUtils.getDroppedMergeIntervalCountForTesting() - mergeBefore);

                // 3. Bind variables (STR and VARCHAR) executed twice without re-merging droppedIntervals.
                for (boolean isVarchar : new boolean[]{false, true}) {
                    setTickExprBindVariable(mon50k, isVarchar);
                    mergeBefore = IntervalUtils.getDroppedMergeIntervalCountForTesting();
                    assertQuery("SELECT '2024-01-01'::timestamp IN $1 AS m")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    m
                                    false
                                    """);
                    Assert.assertEquals(0L, IntervalUtils.getDroppedMergeIntervalCountForTesting() - mergeBefore);
                }

                // 4. WHERE pushdown across designated TIMESTAMP and TIMESTAMP_NS columns.
                execute("CREATE TABLE t_drop_us (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO t_drop_us VALUES ('2024-01-01T00:00:00.000000Z'), ('2024-01-02T00:00:00.000000Z')");
                execute("CREATE TABLE t_drop_ns (ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO t_drop_ns VALUES ('2024-01-01T00:00:00.000000000Z'), ('2024-01-02T00:00:00.000000000Z')");
                for (String tbl : new String[]{"t_drop_us", "t_drop_ns"}) {
                    mergeBefore = IntervalUtils.getDroppedMergeIntervalCountForTesting();
                    assertQuery("SELECT count() FROM " + tbl + " WHERE ts IN '" + mon50k + "'")
                            .noLeakCheck()
                            .expectSize()
                            .noRandomAccess()
                            .returns("""
                                    count
                                    0
                                    """);
                    Assert.assertEquals(0L, IntervalUtils.getDroppedMergeIntervalCountForTesting() - mergeBefore);
                }

                // 5. Retained droppedIntervals capacity remains bounded and pool is balanced.
                Assert.assertEquals(32_768, IntervalUtils.getMaxRetainedDroppedIntervalsCapacityForTesting());
                Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPlainTimeListRepeatingCapAndConcatSql() throws Exception {
        assertMemoryLeak(() -> {
            final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
            final String compactMicro = "SELECT count() FROM long_sequence(1) WHERE '2024-01-01'::TIMESTAMP IN "
                    + "concat('2024-01-01T[',rpad('',130880,'00:00;0s;1s;256,'),"
                    + "'00:00;1s;2s;256,00:00;1s;2s;86,',"
                    + "rpad('',51100,'12:00;1s;106751991d;1025,'),"
                    + "'12:00;1s;106751991d;1025]')";
            final String compactNano = "SELECT count() FROM long_sequence(1) WHERE '2024-01-01'::TIMESTAMP_NS IN "
                    + "concat('2024-01-01T[',rpad('',130880,'00:00;0s;1s;256,'),"
                    + "'00:00;1s;2s;256,00:00;1s;2s;86,',"
                    + "rpad('',44968,'12:00;1s;106751d;1025,'),"
                    + "'12:00;1s;106751d;1025]')";

            // 1. Default config rejects both compact TIMESTAMP and TIMESTAMP_NS payloads in <= 1_024 cap scans.
            long scansBefore = IntervalUtils.getRepeatCapScanIterationCountForTesting();
            assertExceptionNoLeakCheck(compactMicro, 70, "Bracket expansion produces too many intervals (max 1024)");
            long scanned = IntervalUtils.getRepeatCapScanIterationCountForTesting() - scansBefore;
            Assert.assertTrue("micro scanned=" + scanned, scanned > 0 && scanned <= 1_024);

            scansBefore = IntervalUtils.getRepeatCapScanIterationCountForTesting();
            assertExceptionNoLeakCheck(compactNano, 73, "Bracket expansion produces too many intervals (max 1024)");
            scanned = IntervalUtils.getRepeatCapScanIterationCountForTesting() - scansBefore;
            Assert.assertTrue("nano scanned=" + scanned, scanned > 0 && scanned <= 1_024);

            // 2. Compile-only /api/v1/sql/validate path rejects cleanly with the same position and bounded scans.
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 SqlExecutionContextImpl validateCtx = new SqlExecutionContextImpl(engine, 1)) {
                validateCtx.with(AllowAllSecurityContext.INSTANCE);
                validateCtx.initNow();
                validateCtx.setValidationOnly(true);
                scansBefore = IntervalUtils.getRepeatCapScanIterationCountForTesting();
                try {
                    final CompiledQuery cq = compiler.compile(compactMicro, validateCtx);
                    try (RecordCursorFactory ignored = cq.getRecordCursorFactory()) {
                        Assert.fail("Expected validation cap error");
                    }
                } catch (SqlException e) {
                    Assert.assertEquals("Bracket expansion produces too many intervals (max 1024)", e.getFlyweightMessage().toString());
                    Assert.assertEquals(70, e.getPosition());
                }
                scanned = IntervalUtils.getRepeatCapScanIterationCountForTesting() - scansBefore;
                Assert.assertTrue("validate scanned=" + scanned, scanned > 0 && scanned <= 1_024);
            }

            // 3. Bind variable and raw literal also reject cleanly.
            final String literal = "2024-01-01T["
                    + "00:00;0s;1s;256,".repeat(400)
                    + "00:00;1s;2s;256,00:00;1s;2s;86,"
                    + "12:00;1s;106751991d;1025,".repeat(19)
                    + "12:00;1s;106751991d;1025]";
            try {
                setTickExprBindVariable(literal, false);
                scansBefore = IntervalUtils.getRepeatCapScanIterationCountForTesting();
                assertExceptionNoLeakCheck(
                        "SELECT count() FROM long_sequence(1) WHERE '2024-01-01'::TIMESTAMP IN $1",
                        70,
                        "Bracket expansion produces too many intervals (max 1024)"
                );
                scanned = IntervalUtils.getRepeatCapScanIterationCountForTesting() - scansBefore;
                Assert.assertTrue("bind scanned=" + scanned, scanned > 0 && scanned <= 1_024);
            } finally {
                bindVariableService.clear();
            }

            // 3b. Per-row dynamic concat() expression fails on row 1 with bounded cap scans, and engine stays usable.
            final String perRowMicro = "SELECT count() FROM long_sequence(5) WHERE '2024-01-01'::TIMESTAMP IN "
                    + "concat('2024-01-01T[',rpad('',130880,'00:00;0s;1s;256,'),"
                    + "'00:00;1s;2s;256,00:00;1s;2s;86,',"
                    + "rpad('',51100,'12:00;1s;106751991d;1025,'),"
                    + "'12:00;1s;106751991d;1025]',left(x::string,0))";
            scansBefore = IntervalUtils.getRepeatCapScanIterationCountForTesting();
            assertExceptionNoLeakCheck(perRowMicro, 70, "Bracket expansion produces too many intervals (max 1024)");
            scanned = IntervalUtils.getRepeatCapScanIterationCountForTesting() - scansBefore;
            Assert.assertTrue("per-row scanned=" + scanned, scanned > 0 && scanned <= 1_024);

            // 4. Multi-rpad concat() with non-repeating duplicate empty slots and negative-year clamping
            //    succeeds with linear scan count across JIT on and off, and table stays healthy.
            execute("CREATE TABLE t_plain_cap (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_plain_cap VALUES ('2024-01-01T00:00:00.000000Z'), ('2024-01-02T00:00:00.000000Z')");
            final String clampSql = "SELECT count() FROM t_plain_cap WHERE ts IN "
                    + "concat('2024-01-01T[',rpad('',90000,'00:00;0s,'),rpad('',90000,'00:00;0s,'),"
                    + "'00:00;1s;2s;256,00:00;1s;2s;86,',rpad('',2300,'12:00;1s;-100000y;1025,'),'12:00;1s;-100000y;1025]')";
            final int prevJit = sqlExecutionContext.getJitMode();
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(jitMode);
                    scansBefore = IntervalUtils.getRepeatCapScanIterationCountForTesting();
                    assertQuery(clampSql)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n1\n");
                    scanned = IntervalUtils.getRepeatCapScanIterationCountForTesting() - scansBefore;
                    Assert.assertTrue("clamp jit=" + jitMode + " scanned=" + scanned, scanned > 0 && scanned <= 100_000);
                }
            } finally {
                sqlExecutionContext.setJitMode(prevJit);
            }

            // 5. Lowered valid config (M=2, T=1) rejects multi-rpad concat() wrapped payload with 1 cap scan.
            final CairoConfiguration smallCfg = new DefaultCairoConfiguration(temp.newFolder("small_cap").getAbsolutePath()) {
                @Override
                public int getSqlIntervalIncrementalMergeThreshold() {
                    return 1;
                }

                @Override
                public int getSqlIntervalMaxIntervalsAfterMerge() {
                    return 2;
                }
            };
            final String smallSql = "SELECT count() FROM long_sequence(1) WHERE '2024-01-01'::TIMESTAMP IN "
                    + "concat('2024-01-01T[',rpad('',90000,'00:00;0s,'),rpad('',90000,'00:00;0s,'),"
                    + "'00:00;1s,',rpad('',2200,'12:00;1s;106751991d;3,'),'12:00;1s;106751991d;3]')";
            try (CairoEngine smallEngine = new CairoEngine(smallCfg);
                 SqlCompiler compiler = smallEngine.getSqlCompiler();
                 SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(smallEngine, 1)) {
                ctx.with(AllowAllSecurityContext.INSTANCE);
                ctx.initNow();
                scansBefore = IntervalUtils.getRepeatCapScanIterationCountForTesting();
                try {
                    final CompiledQuery cq = compiler.compile(smallSql, ctx);
                    try (RecordCursorFactory ignored = cq.getRecordCursorFactory()) {
                        Assert.fail("Expected M=2, T=1 cap error");
                    }
                } catch (SqlException e) {
                    Assert.assertEquals("Bracket expansion produces too many intervals (max 2)", e.getFlyweightMessage().toString());
                    Assert.assertEquals(70, e.getPosition());
                }
                Assert.assertEquals(1L, IntervalUtils.getRepeatCapScanIterationCountForTesting() - scansBefore);
            }

            Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
        });
    }

    private static String repeatTickToken(String token, int count) {
        final StringBuilder sb = new StringBuilder(count * (token.length() + 1) + 2);
        sb.append('[');
        for (int i = 0; i < count; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(token);
        }
        sb.append(']');
        return sb.toString();
    }

    private void assertQueryInterrupted(
            String sql,
            SqlExecutionContextImpl ctx,
            Runnable armBreaker,
            boolean isCancel
    ) throws Exception {
        armBreaker.run();
        try (RecordCursorFactory factory = select(sql, ctx)) {
            try (RecordCursor cursor = factory.getCursor(ctx)) {
                while (cursor.hasNext()) {
                    // consume until interrupted
                }
            }
            Assert.fail("Expected CairoException interruption for: " + sql + " [isCancel=" + isCancel + ']');
        } catch (CairoException e) {
            Assert.assertTrue(sql + ": expected interruption, got: " + e.getFlyweightMessage(), e.isInterruption());
            Assert.assertEquals(sql + ": isCancellation mismatch", isCancel, e.isCancellation());
        }
    }

    private static void overwriteTickPoolSlot0(CairoConfiguration freshCfg) throws SqlException {
        final LongList out = new LongList();
        final StringSink sink = new StringSink();
        final long monday = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
        final String depth1 = "2024-01-[01,02]";
        IntervalUtils.parseTickExpr(MicrosTimestampDriver.INSTANCE, freshCfg, depth1, 0, depth1.length(), 0, out, sink, monday);
    }

    private static void runOnCleanThread(TestUtils.CheckedRunnable action) throws Exception {
        final AtomicReference<Throwable> err = new AtomicReference<>();
        final Thread t = new Thread(() -> {
            try {
                action.run();
            } catch (Throwable th) {
                err.set(th);
            } finally {
                Path.clearThreadLocals();
            }
        }, "tick-pool-gc-test");
        t.start();
        t.join();
        if (err.get() != null) {
            if (err.get() instanceof Exception ex) {
                throw ex;
            }
            if (err.get() instanceof Error e) {
                throw e;
            }
            throw new AssertionError(err.get());
        }
    }

    private static boolean waitUntilCollected(WeakReference<?> ref) {
        for (int i = 0; i < 15; i++) {
            if (ref.get() == null) {
                return true;
            }
            byte[][] pressure = new byte[32][];
            for (int j = 0; j < pressure.length; j++) {
                pressure[j] = new byte[64 * 1024];
            }
            System.gc();
            try {
                Thread.sleep(15);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        return ref.get() == null;
    }

    private WeakReference<?>[] executeTickWithNetworkBreakerAndCloseEngine(String rootPath, String sql) throws Exception {
        final CairoConfiguration cfg = new DefaultCairoConfiguration(rootPath);
        final CairoEngine localEngine = new CairoEngine(cfg);
        final NetworkSqlExecutionCircuitBreaker cb = new NetworkSqlExecutionCircuitBreaker(
                localEngine,
                new DefaultSqlExecutionCircuitBreakerConfiguration()
        );
        final WeakReference<CairoEngine> engineRef = new WeakReference<>(localEngine);
        final WeakReference<NetworkSqlExecutionCircuitBreaker> cbRef = new WeakReference<>(cb);
        try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(localEngine, 1)) {
            ctx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, cb);
            try (SqlCompiler compiler = localEngine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile(sql, ctx);
                try (RecordCursorFactory factory = cq.getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(ctx)) {
                    while (cursor.hasNext()) {
                        cursor.getRecord().getInt(0);
                    }
                }
            }
        } finally {
            cb.close();
            localEngine.close();
        }
        return new WeakReference<?>[]{engineRef, cbRef};
    }

    private WeakReference<String> runLargeTickLiteralSqlAndCloseEngine(String rootPath) throws Exception {
        final CairoConfiguration cfg = new DefaultCairoConfiguration(rootPath);
        try (CairoEngine localEngine = new CairoEngine(cfg);
             SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(localEngine, 1)) {
            ctx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, null);
            localEngine.execute("CREATE TABLE t_big (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
            final StringBuilder sb = new StringBuilder(1_600_000);
            sb.append("SELECT /* ");
            for (int i = 0; i < 1_500_000; i++) {
                sb.append('x');
            }
            sb.append(" */ ts FROM t_big WHERE ts IN '2024-01-01T[09:00,10:00@UTC];1h'");
            final String bigSql = sb.toString();
            final WeakReference<String> sqlRef = new WeakReference<>(bigSql);
            try (SqlCompiler compiler = localEngine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile(bigSql, ctx);
                try (RecordCursorFactory factory = cq.getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(ctx)) {
                    while (cursor.hasNext()) {
                        cursor.getRecord().getTimestamp(0);
                    }
                }
            }
            return sqlRef;
        }
    }

    private WeakReference<TableReader> runWhereInStrColAndDropTable(CairoEngine localEngine, String tickExpr) throws Exception {
        try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(localEngine, 1)) {
            ctx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, null);
            localEngine.execute("CREATE TABLE drop_me (ts TIMESTAMP, str_col STRING) TIMESTAMP(ts) PARTITION BY DAY", ctx);
            localEngine.execute("INSERT INTO drop_me VALUES ('2024-01-01T09:30:00.000000Z', '" + tickExpr + "')", ctx);
            final WeakReference<TableReader> readerRef;
            try (TableReader reader = localEngine.getReader("drop_me")) {
                readerRef = new WeakReference<>(reader);
            }
            try (SqlCompiler compiler = localEngine.getSqlCompiler()) {
                final CompiledQuery sel = compiler.compile("SELECT ts FROM drop_me WHERE ts IN str_col", ctx);
                int rows = 0;
                try (RecordCursorFactory factory = sel.getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(ctx)) {
                    while (cursor.hasNext()) {
                        Assert.assertEquals(
                                MicrosFormatUtils.parseTimestamp("2024-01-01T09:30:00.000000Z"),
                                cursor.getRecord().getTimestamp(0)
                        );
                        rows++;
                    }
                }
                Assert.assertEquals(1, rows);
            }
            localEngine.execute("DROP TABLE drop_me", ctx);
            localEngine.releaseAllReaders();
            return readerRef;
        }
    }

    private void setTickExprBindVariable(String tickExpr, boolean isVarchar) throws SqlException {
        bindVariableService.clear();
        if (isVarchar) {
            bindVariableService.setVarchar(0, tickExpr != null ? new Utf8String(tickExpr) : null);
        } else {
            bindVariableService.setStr(0, tickExpr);
        }
    }
}
