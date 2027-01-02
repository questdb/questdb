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

import io.questdb.DefaultFactoryProvider;
import io.questdb.FactoryProvider;
import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TickCalendarServiceFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.griffin.model.IntervalSearch;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.millitime.DateFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TestTickCalendarService;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.time.ZoneId;
import java.time.zone.ZoneOffsetTransition;
import java.time.zone.ZoneOffsetTransitionRule;
import java.time.zone.ZoneRules;
import java.util.Arrays;
import java.util.Objects;
import java.util.TreeSet;
import java.util.function.BiPredicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Compares the Rust expression engine with LEGACY's functions over time. Each case is a projection of the
 * table {@code t}: LEGACY runs it, and the engine runs the expressions the binder made of it, lowered as a
 * consumer would, over the columns the batch engine scans, whose rows it reads in order, backwards, through an index
 * and as one row for all.
 * <p>
 * The columns {@code t} and {@code o} hold microseconds, {@code n} and {@code m} nanoseconds and {@code d} and {@code e}
 * dates: the ends of the 64-bit range, the ends of the units of time around them and around 1970, the changes of the
 * offsets of zones, and instants drawn from the whole range. The columns {@code s} and {@code v} hold the instants of the
 * row's other columns as text, to more or fewer digits than the instant has, and text of every other form that spells a
 * time or fails to.
 */
public class NativeTimeExpressionTest extends AbstractCairoTest {
    /**
     * Tick expressions that an exchange filters.
     */
    private static final String[] CALENDAR_TICKS = {
            "2025#XNYS", "2025-W05#XNYS", "2025-W06#XHKG", "2025-01-24T03:59#XHKG", "2025-01-24T04:00#XHKG", "2025-01-24T14:29:59.999999999#XNYS", "2025-01-24T14:30:00.000000001#XNYS",
            "2025-01-24T21:00:00.000000000#XNYS", "2025-01-24T20:59:59.999999#XNYS", "2025-01-24@-05:00#XNYS;1h", "2025-01-[24..28]T15:00@-05:00#XNYS;1h", "2025-01-25#XNYS;1h", "2025-01-24#XNYS;-1h",
            "2025-01-[02..8,10..19,21..31]T09:30@America/New_York#XNYS;6h30m", "[$today - 20d..$today + 20d]#XNYS", "$today#XNYS;1h", "$now - 90m..$now#XHKG", "[$today#XNYS,2025-02-03@+08:00#XHKG];15m",
            "[2025-01-24T15,2025-01-24T15:30]#XNYS", "[2025-01-24T15#XNYS,2025-01-24T15:30]", "2025-01-02T[00..19]:[00..49]:00#XNYS", "2025-01-02T[14:00,14:45]#XNYS;1h", "2025-01#XNYS;25h", "2025-01-24#XNYS;1x",
            "2024#XNYS", "2026-01#XHKG", "2024-12-31#XNYS;1h", "[2025-01-24T14:30:00.1234567,2025-01-24]#XNYS", "2025-01-24T14:30:00.1234567#XNYS", "2025-01T09:30#XNYS", "2025-01;1h#XNYS", "[2025-01]T15:00#XNYS;1m",
            "[2025-01#XNYS]", "[2025-01#XNYS];1h", "[2025-01#XNYS]T15:00;1h", "2025#XNYS;1h;1d;3", "2025-01-24#XNYS;1h;1d;3", "2025-01-24#XNYS#Fri", "2025-01-24#XNYS,XHKG", "2025-01-24# XNYS"
    };
    private static final String COLUMNS = "t, o, n, m, d, e, l, i, c, z, y, p, s, v";
    private static final long DAY = 86_400_000_000L;
    /**
     * The rows of each tick expression, with another key.
     */
    private static final int TICK_PROBES = 12;
    /**
     * Characters DATEADD and DATEDIFF take for a unit, and others.
     */
    private static final String UNITS = "nuUTsmhHdwMyYDx \u0000\u00e9\u016d";
    /**
     * Tick expressions with the parts and the errors that the random ones have rarely.
     */
    private static final String[] TICKS = {
            "2024", "2024-02", "2024-02-29", "2024-02-29T10", "2024-02-29T10:11:12.5", "2024-02-29T10:11:12.123456001Z", "2024-02-29T10:11:12.123456789Z", "0", "1709201472000000", " 0", "-1",
            "9223372036854775807", "", " ", "[]", "[ ]", "[2024", "2024]", "2024-[01", "[2024-01-01,]", "[,2024-01-01]", "2024-[]", "2024-[02..01]", "2024-[a]", "2024-[1.2]", "2024-[1,,2]",
            "2024-[01,02]T[09:00]", "2024-01T[09:00]", "2024-02T09:00", "2024-02;1h", "2024T09:00", "[2024]T09:00", "[2024-02]T09:00:00;1h", "2024-[02]T09", "2024-02T[09:00,10:00@+01:00]@+02:00;30m",
            "[2024-01-15T08:00,2024-02-15,2024-W09]T10:00@Europe/Berlin#workday;1h", "[2024-02-29@+01:00#Thu, 2024-03-01#Mon]T09:[00,30]", "[2024-02-29#XNYS,2024-02-28#XHKG];1h",
            "2024-02#XNYS", "2024-02-[26..29]#XNYS;1h", "2024-02-29T15:00#XNYS;2h", "2024-02-29T10@-05:00#XNYS", "[2024-02-29#XNYS]@-05:00;-1h", "1677-[1..3]-[01..05]@-05:30#wd", "1677#wd", "1677-01-01#Tue", "2024#XHKG", "2024-02-29#XNYS;x", "2024-02-24#XNYS;x",
            "2024-03-10T02:30@America/New_York", "2024-03-31T02:30@Europe/Berlin;1h", "2024-03-31T[01:30,02:30]@Europe/Berlin;1h", "2024-10-27T02:30@Europe/Berlin", "2024-10-27T01:30@Europe/Berlin;2h",
            "2024-03-31@Europe/Berlin", "2024-03@Europe/Berlin", "2024@America/New_York", "[$today - 200d..$today + 200d]T09:30@America/New_York;6h30m", "[$today..$today+300d]#wd",
            "$now - 1h..$now@+05:30", "[$now - 26h..$now#Wed]", "[$now-1h..$now@+01:00#Thu]", "[$today..$tomorrow@+01:00#Thu]", "$today, $tomorrow", "[$today,$yesterday]T10:00;5m", "$todayT10:00",
            "$today T10:00", "$today;1h", "$now;1h", "$now@+01:00", "$today..", "$today..$", "$today.", "[$today.]", "$today + 0bd", "$today + 5bd", "$today - 5bd", "$today - 1000bd", "$today*2", "$",
            "$today + 2147483647d", "$today + 100000M", "2024-02-29;1h;1d;1000", "2024-02-29;1h;30m;3", "2024-02-29;2147483647y", "2024-02-29;3d;-1d;3", "2024-02-29;-1h",
            "2024-02-29;1h30m15s250T100u", "2024-02-29;1", "2024-02-29;h", "2024-02-29 10:11:12.123Z;1h", "2024-2-9;1h", "2024-02-29T10:11:12.1234567;1u", "2024-[01..12]-[01..31]T10", "2024-[01..12]-[01..28]",
            "[2023..2025]-[01..12]-[01..28]T[09,15]", "[2023..2025]-[01..12]-[01..28]T[09,15]#wd", "[2024-[01..12]-[01..28]@+01:00,2023-[01..12]-[01..28]#Mon]T[09,15]", "[[[[[[[[[[1]]]]]]]]]]",
            "2024-02-29T[10:[1[1]]]", "2300-01-01T00:00:00.0000001Z", "1500-01-01T00:00:00.0000001Z", "[1500,2024]-01-01T00:00:00.0000001", "2024-02-29T10:11:12.[1234567,123]", "[2024-02-29T10:11:12.1234567]",
            "2024-02-29T10:11:12.123456[1..3]", "[2024-02-29T10:11:12.123456789,2024-03-01]T10:00", "$now - 100n..$now", "2024-02-29\u20ac", "[2024-02-29]\u00a0", "\u0662\u0660\u0662\u0664", "2024-02-29#\ud83d\ude00",
            "2024-02-29@Europe/Berlin;1h;1d;2", "[2024-02-29@Europe/Berlin];1h;1d;2", "\t2024-02-29\n", "[ 2024-02-29 ,\t2024-03-01 ]", "2024-02-29 #Thu", "2024-W09", "2024-W[01..53]", "2024-W09-[1..5]T09:30"
    };
    private static final String[] TIMES = {
            null, "", " ", "2024", "2024-02", "2024-02-29", "2024-02-30", "2023-02-29", "2024-13-01", "2024-W01", "2024-W01-1", "2024-W53-1", "2020-W53-7",
            "2024-W01-1T10", "2024-02-29T10", "2024-02-29 10:11", "2024-02-29T10:11:12", "2024-02-29T10:11:12Z", "2024-02-29T10:11:12.1", "2024-02-29T10:11:12.12",
            "2024-02-29T10:11:12.123", "2024-02-29T10:11:12.1234", "2024-02-29T10:11:12.123456", "2024-02-29T10:11:12.1234567", "2024-02-29T10:11:12.123456789",
            "2024-02-29T10:11:12.1234567891", "2024-02-29T10:11:12.123456001Z", "2024-02-29T10:11:12.", "2024-02-29T10:11:12+02:00", "2024-02-29T10:11:12.5-0530",
            "2024-02-29T10:11:12+02", "2024-02-29T10:11:12.123+24:00", "2024-02-29T24:00:00", "2024-02-29T10:60:00", "2024-02-29T10:11:60", "2024-02-29T10:11:12 ",
            "2024-02-29T10:11:12Europe/Berlin", "2024-02-29 CET", "2024-02-29 10:11:12 CET", "2024-02-29 10:11:12CET", "2024-02-29 10:11:12.5 Europe/Berlin",
            "2024-02-29 10:11:12.123456 PST", "2024-2-9 EST", "0", "1", "-1", "12", "123", "12345", "1709201472000000", "-9223372036854775808", "9223372036854775807",
            "9223372036854775808", "1_000", "1000L", "+5", "0001-01-01", "0000-01-01", "-0001-01-01", "9999-12-31T23:59:59.999999Z", "292278-01-01", "1677-09-21T00:12:43.145224193Z",
            "1677-09-21", "1677", "2262-04-11T23:47:16.854775807Z", "2262-04-11T23:47:16.854775808Z", "2262", "2300-01-01T00:00:00.000000001Z", "1969-12-31T23:59:59.999999999Z",
            "1500-06-15T12:00:00.0000001Z", "null", "no time", "2024-02-29X", "2024-02-29T10:11:12.x", "\u0662\u0660\u0662\u0664", "2024\u20ac", "\ud83d\ude00", "2024/02/29",
            "20240229", "24-02-29", "12024-02-29", "2024-02-29T1", "2024-02-29T10:1", "2024-02-29T10:11:1", "2024-", "2024-0", "2024-02-", "2024-02-2", "2024-02-29T", "T10:11", "5 July 1999", "5 JULI 1999", "5 juli 1999",
            "5 juil. 1999", "5 AO\u00dbT 1999", "5 \u043b\u0438\u043f\u043d\u044f 1999", "5 \u041b\u0418\u041f. 1999", "5 Temmuz 1999", "5 EK\u0130M 1999", "5 7\u6708 1999"
    };
    private static final String[] ZONES = {
            "Europe/Berlin", "America/New_York", "Australia/Lord_Howe", "Asia/Kolkata", "UTC", "+02:00", "-05:30", "Europe/Dublin",
            "Africa/Casablanca", "America/St_Johns", "Asia/Tehran", "Pacific/Apia", "EST", "PST8PDT", null, "", "no zone", "+99:99", "GMT+3",
            "Antarctica/Troll", "+0200", "Z", "europe/berlin", "Europe/London and more", "+23:59", "-7", "CET", "America/Sao_Paulo"
    };

    @Test
    public void testArithmetic() throws Exception {
        compareAll(
                "t + 1, t + l, l + t, t - l, n + l, n - l, t + NULL::LONG, t - i, d::TIMESTAMP + l",
                "dateadd('n', i, t), dateadd('u', i, t), dateadd('U', i, t), dateadd('T', i, t), dateadd('s', i, t), dateadd('m', i, t)",
                "dateadd('h', i, t), dateadd('H', i, t), dateadd('d', i, t), dateadd('w', i, t), dateadd('M', i, t), dateadd('y', i, t)",
                "dateadd('n', i, n), dateadd('u', i, n), dateadd('U', i, n), dateadd('T', i, n), dateadd('s', i, n), dateadd('m', i, n)",
                "dateadd('h', i, n), dateadd('H', i, n), dateadd('d', i, n), dateadd('w', i, n), dateadd('M', i, n), dateadd('y', i, n)",
                "dateadd('M', 1, t), dateadd('M', -13, t), dateadd('y', -1, t), dateadd('y', 0, t), dateadd('M', 1, n), dateadd('y', 1, n), dateadd('d', 1, d)",
                "dateadd('M', 2_147_483_636, t), dateadd('y', -2_147_483_647, t), dateadd('M', -2_147_483_647, n)",
                // the months from January of the year wrap; Java fails where they are 2^31, from February
                "CASE WHEN month(t) != 2 THEN dateadd('M', 2_147_483_647, t) END, CASE WHEN month(n) != 2 THEN dateadd('M', 2_147_483_647, n) END",
                "dateadd(c, i, t)", "dateadd(c, i, n)", "dateadd(c, 3, t)", "dateadd(c, i, d)"
        );
    }

    @Test
    public void testBetween() throws Exception {
        final ObjList<String> projections = new ObjList<>();
        for (String key : new String[]{"t", "n", "d", "s", "l::TIMESTAMP"}) {
            final boolean isNanos = "n".equals(key) || "s".equals(key);
            for (String range : new String[]{
                    "o AND t", "m AND n", "o AND m", "e AND d", "l AND i", "NULL AND t", "t AND NULL", "NULL::TIMESTAMP AND s", "'2024-02' AND '2000'", "'2000-01-01' AND '2024-02-29T10:11:12.1234567'",
                    "'1677-09-22' AND '2262'", "o AND '2024'", "'2024-02-29T10:11:12.123456001Z' AND '2024-02-29T10:11:12.123456999Z'", "s AND v", "s AND o", "t AND v", "z AND v", "0 AND 1_709_201_472_000_000",
                    "'0' AND '1709201472000000'", "'2024-02-29'::DATE AND '2024-03-01'::TIMESTAMP_NS", "p AND s", "NULL AND NULL"
            }) {
                // LEGACY fails the whole query for an endpoint out of the range of nanoseconds
                String projection = key + " BETWEEN " + range + ", " + key + " NOT BETWEEN " + range;
                if (isNanos && (range.contains("o") || range.contains("t") || range.contains("e AND d"))) {
                    projection = "CASE WHEN o BETWEEN '1678' AND '2262' AND t BETWEEN '1678' AND '2262' AND d BETWEEN '1678' AND '2262' AND e BETWEEN '1678' AND '2262' THEN "
                            + key + " BETWEEN " + range + " END";
                }
                projections.add(projection);
            }
        }
        compareAll(projections);
    }

    @Test
    public void testBinds() throws Exception {
        final String[] texts = {
                null, "2024", "2024-02-29", "2024-02-29T10:11:12.1234567", "2024-02-29T10:11:12.123456789Z", "2024-02-29 10:11:12 CET", "0", "-1", "no time", "", "2024-W09",
                "1677-09-21", "2300-01-01", "2024-02-29T10:11:12.123456999+02:00"
        };
        assertMemoryLeak(() -> {
            createTable();
            final StringSink failures = new StringSink();
            for (String text : texts) {
                for (int i = 0; i < 2; i++) {
                    bindVariableService.clear();
                    if (i == 0) {
                        bindVariableService.setStr(0, text);
                    } else {
                        bindVariableService.setVarchar(0, text == null ? null : new Utf8String(text));
                    }
                    bindVariableService.setTimestamp(1, 1_709_201_472_123_456L);
                    bindVariableService.setTimestampNano(2, 1_709_201_472_123_456_789L);
                    bindVariableService.setDate(3, 1_709_201_472_123L);
                    for (String projection : new String[]{
                            "t = $1", "t != $1, $1 = t", "n = $1", "n != $1", "d = $1", "d != $1", "t < $1", "t <= $1", "t > $1, $1 > t", "n < $1", "n >= $1", "d < $1", "d >= $1",
                            "t = $2, n = $2, d = $2, t < $3, n < $3, d < $3, t >= $4, n >= $4, d >= $4",
                            "t BETWEEN $1 AND '2024'", "n BETWEEN '2024' AND $1", "d BETWEEN $1 AND $1", "t BETWEEN $2 AND $3, n BETWEEN $2 AND $3, d BETWEEN $4 AND $2",
                            "t IN $1", "n IN $1", "d IN $1", "t IN ($1, '2024-02')", "n IN ($1, $2, $3, NULL)", "d IN ($1, $4)", "t IN ($2, $3, $4)", "t IN ($2, o, $1)",
                            "dateadd('d', 1, $1::TIMESTAMP)", "$1::TIMESTAMP, $1::TIMESTAMP_NS, $1::DATE", "year($1)", "$2::STRING, $3::VARCHAR, $4::STRING",
                            "interval($1, '2024-03-01')", "interval($2, $3), interval($4, $2) = interval($4, $2), interval_end(interval($4, $3))", "interval($3, $4)",
                            "t IN interval($4, $2), n IN interval($4, $2), d IN interval($4, $2)", "CASE WHEN o > $2 THEN interval($2, o) END"
                    }) {
                        try {
                            compare(projection);
                        } catch (AssertionError e) {
                            failures.put("\n[$1=").put(text).put("] ").put(e.getMessage()).put(e.getCause() == null ? "" : ": " + e.getCause().getMessage());
                        }
                    }
                }
            }
            bindVariableService.clear();
            Assert.assertEquals("", failures.toString());
        });
    }

    @Test
    public void testComparisons() throws Exception {
        final ObjList<String> projections = new ObjList<>();
        for (String column : new String[]{"t", "n", "d"}) {
            for (String other : new String[]{"s", "v", "z", "'2024-02-29T10:11:12.123456001Z'", "'2024-02-29'", "'2024'", "'1970-01-01T00:00:00.0000005Z'", "'0'", "'2024-W09'", "'1500'",
                    "NULL::STRING", "c", "p", "p::VARCHAR", "'2024-02-29 10:11:12 CET'"}) {
                projections.add(column + " = " + other + ", " + column + " != " + other + ", " + other + " = " + column);
                projections.add(column + " < " + other + ", " + column + " <= " + other);
                projections.add(column + " > " + other + ", " + column + " >= " + other);
                projections.add(other + " > " + column + ", " + other + " <= " + column);
            }
            projections.add(column + " = 'no time'");
            projections.add(column + " < '2024-02-30'");
        }
        projections.add("s::TIMESTAMP = v::TIMESTAMP, s::TIMESTAMP_NS < v::TIMESTAMP, s::DATE >= v::DATE");
        projections.add("NULL::TIMESTAMP = t, d != NULL::DATE, n = NULL::STRING");
        compareAll(projections);
    }

    @Test
    public void testDifference() throws Exception {
        final ObjList<String> projections = new ObjList<>();
        for (String pair : new String[]{"t, o", "n, m", "t, m", "n, o", "d, e", "t, e", "d, m", "t, t", "n, n"}) {
            // LEGACY fails the whole query for an instant out of the range of nanoseconds
            final String guard = !pair.contains("n") && !pair.contains("m") || "n, m".equals(pair) || "n, n".equals(pair) ? ""
                    : "CASE WHEN x > '1678-01-01'::TIMESTAMP AND x < '2262-01-01'::TIMESTAMP THEN ".replace('x', pair.charAt(pair.startsWith("n") ? 3 : 0));
            for (String units : new String[]{"nuTsmh", "dwMyxU"}) {
                final StringSink sink = new StringSink();
                for (int i = 0; i < units.length(); i++) {
                    sink.put(i > 0 ? ", " : "").put(guard).put("datediff('").put(units.charAt(i)).put("', ").put(pair).put(guard.isEmpty() ? ")" : ") END");
                }
                projections.add(sink.toString());
            }
            projections.add(guard + "datediff(c, " + pair + (guard.isEmpty() ? ")" : ") END"));
        }
        projections.add("datediff('d', NULL, t), datediff('d', t, NULL::TIMESTAMP), datediff('M', t, '2024-02-29T23:59:59.999999Z'::TIMESTAMP)");
        compareAll(projections);
    }

    /**
     * LEGACY reads a DATE as microseconds before it reads those as nanoseconds: one so far from 1970 that its
     * microseconds need more than 64 bits becomes another instant, which wins or fails under a number that is not the
     * date's. The batch engine reads a DATE as nanoseconds at once, and fails with the date that has none.
     */
    @Test
    public void testExtremesOfDatesOutOfRange() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE dates (d DATE, n TIMESTAMP_NS)");
            // 2^63 - 1 ms are -1000 us in 64 bits, and the second date has microseconds but no nanoseconds
            execute("INSERT INTO dates VALUES (9_223_372_036_854_775_807::DATE, 0::TIMESTAMP_NS)");
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                for (String projection : new String[]{"least(d, n)", "least(n, d)"}) {
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    assertQuery("SELECT " + projection + " x FROM dates").noLeakCheck().expectSize().returns("x\n1969-12-31T23:59:59.999000000Z\n");
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    assertQuery("SELECT " + projection + " x FROM dates").noLeakCheck().fails(-1, "inconvertible value: 9223372036854775807 [DATE -> TIMESTAMP_NS]");
                }
                execute("TRUNCATE TABLE dates");
                execute("INSERT INTO dates VALUES (10_000_000_000_000::DATE, 0::TIMESTAMP_NS)");
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                assertQuery("SELECT greatest(d, n) FROM dates").noLeakCheck().fails(-1, "inconvertible value: 10000000000000000 [TIMESTAMP -> TIMESTAMP_NS]");
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                assertQuery("SELECT greatest(d, n) FROM dates").noLeakCheck().fails(-1, "inconvertible value: 10000000000000 [DATE -> TIMESTAMP_NS]");
                // the greatest and the least dates that nanoseconds reach
                execute("TRUNCATE TABLE dates");
                execute("INSERT INTO dates VALUES (9_223_372_036_854::DATE, 0::TIMESTAMP_NS), ((-9_223_372_036_854)::DATE, 0::TIMESTAMP_NS), (NULL, 0::TIMESTAMP_NS), (NULL, NULL)");
                final String expectedExtremes = """
                        g\tl
                        2262-04-11T23:47:16.854000000Z\t1970-01-01T00:00:00.000000000Z
                        1970-01-01T00:00:00.000000000Z\t1677-09-21T00:12:43.146000000Z
                        1970-01-01T00:00:00.000000000Z\t1970-01-01T00:00:00.000000000Z
                        \t
                        """;
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                assertQuery("SELECT greatest(d, n) g, least(n, d) l FROM dates").noLeakCheck().expectSize().returns(expectedExtremes);
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                assertQuery("SELECT greatest(d, n) g, least(n, d) l FROM dates").noLeakCheck().noRandomAccess().sizeMayVary().returns(expectedExtremes);
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testFormats() throws Exception {
        final ObjList<String> projections = new ObjList<>();
        for (String column : new String[]{"t", "n", "d"}) {
            for (String pattern : new String[]{"yyyy-MM-ddTHH:mm:ss.SSSUUUz", "yyyy-MM-ddTHH:mm:ss.SSSz", "yyyy-MM-ddTHH:mm:ss.SSSUUUNNNZ", "y-M-d H:m:s.S",
                    "yy MMM d, EE", "yyy MMMM dd E u", "YYYY-ww w D", "G y yyyy", "a h:m KK kk k K hh", "ss.U+z", "ss.N+", "ss U+N+ U UUU N NNN", "W", "D", "w",
                    "yyyyMMddHHmmssSSS", "'T'yyyy", "x xx xxx", "zz zzz Z", "\u00e9\u20ac y", "", "no'h", "\"d\"d`m`m", "'it''s' y", "y'", "'", "SS SSSS UU NN", "MMMMM yyyyy"}) {
                // the compiled format of a DATE keeps w and D in one variable
                if (!"d".equals(column) || !"YYYY-ww w D".equals(pattern)) {
                    projections.add("to_str(" + column + ", '" + pattern.replace("'", "''") + "')");
                }
            }
        }
        projections.add("to_str(t, 'G'), to_str(d, 'yyyy'), to_str('2024-02-29T10:00:00Z'::TIMESTAMP, 'y-MMM'), to_str(NULL::TIMESTAMP, 'y'), to_str(d::TIMESTAMP, 'y')");
        projections.add("to_date(to_str(d, 'yyyy-MM-ddTHH:mm:ss.SSSz'), 'yyyy-MM-ddTHH:mm:ss.SSSz')");
        projections.add("to_timestamp(to_str(t, 'yyyy-MM-dd HH:mm:ss.SSSUUUz'), 'yyyy-MM-dd HH:mm:ss.SSSUUUz')");
        projections.add("to_timestamp(to_str(t, 'EE, d MMMM yyyy hh:mm:ss.U+ a G')::VARCHAR, 'EE, d MMMM yyyy hh:mm:ss.U+ a G')");
        projections.add("to_timestamp_ns(to_str(n, 'yyyy-MM-dd HH:mm:ss.N+z'), 'yyyy-MM-dd HH:mm:ss.N+z')");
        projections.add("to_timestamp(to_str(t, 'YYYY-ww'), 'YYYY-ww'), to_timestamp_ns(to_str(n, 'YYYY-ww'), 'YYYY-ww')");
        projections.add("to_timestamp(p), to_timestamp_ns(p::VARCHAR), to_timestamp(s), to_timestamp(v), to_timestamp(z), to_timestamp(c)");
        compareAll(projections);
    }

    @Test
    public void testIn() throws Exception {
        final ObjList<String> projections = new ObjList<>();
        for (String key : new String[]{"t", "n", "d"}) {
            for (String list : new String[]{
                    "'2024'", "'2024-02'", "'2024-02-29T10:11'", "'2024-02-29;1h'", "'2024-[01,02]-[01..05]'", "'2024-02-29T10:11:12.123456789Z'", "'[2024-01-01..2024-03-01]#workday'", "'0'",
                    "'2024-02-29 10:11:12 CET'", "('2024-02-29', '2000-01-01')", "('2024-02-29T10:11:12.123456001Z', '2024-01-01;1d')", "(NULL, '2024')", "(NULL)", "(NULL::TIMESTAMP, NULL)", "s", "v", "z", "(s, NULL)", "(v, o)", "('2000', p, m, y, '2024-02;1d')", "(NULL::STRING, v, 0)", "'[2024-[01,02],1677]@+02:00'",
                    "('2024-02-29T10:11:12Z'::TIMESTAMP, '2024-02-29T10:11:12.123456789Z'::TIMESTAMP_NS, 0, '2024-02-29'::DATE)", "(0, 1, -1, 1_709_201_472_000_000)", "'$today - 1d..$today'",
                    "'$now - 100d..$now'", "(o, t)", "(m, n)", "(e, d)", "(l, i)", "(o, NULL)", "('2000', o, '2024-01;1d', m)", "(0, l, t)", "(now(), o)", "(now(), '2024-02-29')"
            }) {
                projections.add(key + " IN " + list + ", " + key + " NOT IN " + list);
            }
        }
        // LEGACY fails the whole query for an element out of the range of nanoseconds
        projections.add("CASE WHEN o BETWEEN '1678' AND '2262' AND e BETWEEN '1678' AND '2262' THEN n IN (o, e, 5) END");
        projections.add("s IN ('2024', '2000-01-01'), s::TIMESTAMP IN (t, o)");
        compareAll(projections);
    }

    @Test
    public void testIntervals() throws Exception {
        setCurrentMicros(1_709_201_472_123_456L);
        final ObjList<String> projections = new ObjList<>();
        for (String pair : new String[]{"t, o", "d, e", "n, m", "o, NULL", "l, t", "NULL, NULL"}) {
            final String[] ends = pair.split(", ");
            projections.add("interval(" + pair + ")");
            projections.add("CASE WHEN " + ends[0] + " <= " + ends[1] + " THEN interval(" + pair + ") END");
            projections.add("interval_start(CASE WHEN " + ends[0] + " <= " + ends[1] + " THEN interval(" + pair + ") END), interval_end(CASE WHEN " + ends[0] + " <= " + ends[1]
                    + " THEN interval(" + pair + ") END)");
            projections.add("CASE WHEN " + ends[0] + " <= " + ends[1] + " THEN interval(" + pair + ")::STRING END, CASE WHEN " + ends[0] + " <= " + ends[1] + " THEN interval(" + pair + ")::VARCHAR END");
            projections.add("t IN (CASE WHEN " + ends[0] + " <= " + ends[1] + " THEN interval(" + pair + ") END), d IN (CASE WHEN " + ends[0] + " <= " + ends[1] + " THEN interval(" + pair + ") END)");
            projections.add("CASE WHEN o BETWEEN '1678' AND '2262' AND t BETWEEN '1678' AND '2262' AND d BETWEEN '1678' AND '2262' AND e BETWEEN '1678' AND '2262' AND l::TIMESTAMP BETWEEN '1678' AND '2262' AND "
                    + ends[0] + " <= " + ends[1] + " THEN n IN interval(" + pair + ") END");
        }
        projections.add("interval('2024-01-01', '2024-03-01'), interval('2024-01-01'::TIMESTAMP, '2024-03-01'::TIMESTAMP_NS), interval('2024-01-01', NULL)");
        projections.add("interval('2024-03-01', '2024-01-01')");
        projections.add("interval('2024-01-01', '2024-03-01') = interval('2024-01-01', '2024-03-01'), interval('2024-01-01', '2024-03-01') != interval('2024-01-01', '2024-04-01')");
        projections.add("interval('2024-01-01'::TIMESTAMP, '2024-03-01'::TIMESTAMP) = interval('2024-01-01'::TIMESTAMP_NS, '2024-03-01'::TIMESTAMP_NS)");
        projections.add("CASE WHEN t <= o THEN interval(t, o) = interval(t, t) END, CASE WHEN t <= o THEN interval(t, o) != interval(t, o) END, NULL::INTERVAL = today()");
        for (String day : new String[]{"today", "tomorrow", "yesterday"}) {
            projections.add(day + "(), interval_start(" + day + "()), interval_end(" + day + "('Europe/Berlin')), " + day + "('-05:30'), " + day + "('no zone'), " + day + "(NULL)");
            projections.add(day + "(z)");
            projections.add(day + "(y)");
            projections.add("t IN " + day + "(), n IN " + day + "(), d IN " + day + "()");
            projections.add("t IN " + day + "(z), n IN " + day + "(z), d IN " + day + "(y), n IN " + day + "('America/New_York')");
            projections.add(day + "()::STRING, " + day + "(z)::VARCHAR, " + day + "() = " + day + "(z)");
        }
        compareAll(projections);
    }

    /**
     * The names of months, days and halves of the day in the locale of the server.
     */
    @Test
    public void testLocales() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final StringSink failures = new StringSink();
            for (String locale : new String[]{"uk", "de", "fr", "ja", "ar", "tr", "en-US"}) {
                setProperty(PropertyKey.CAIRO_DATE_LOCALE, locale);
                for (String projection : new String[]{
                        "to_str(t, 'EE, d MMMM yyyy h a G'), to_str(n, 'E MMM'), to_str(d, 'E EE MMM MMMM a')",
                        "to_timestamp(to_str(t, 'd MMMM yyyy HH:mm'), 'd MMMM yyyy HH:mm'), to_timestamp_ns(to_str(n, 'd MMM yyyy'), 'd MMM yyyy')",
                        "to_date(to_str(d, 'd MMM yyyy h a')::VARCHAR, 'd MMM yyyy h a'), to_timestamp(s, 'd MMMM y'), to_timestamp_ns(v, 'd MMM y')",
                        "t IN s, t::STRING, s::TIMESTAMP"
                }) {
                    try {
                        compare(projection);
                    } catch (AssertionError e) {
                        failures.put('\n').put(locale).put(": ").put(e.getMessage());
                    }
                }
            }
            Assert.assertEquals("", failures.toString());
        });
    }

    /**
     * Microseconds meet nanoseconds as nanoseconds in every operation that compares, whichever side has them.
     */
    @Test
    public void testMixedPrecisions() throws Exception {
        final long micro = 1_709_201_472_123_456L;
        final Long[] micros = {null, 0L, -1L, micro, micro + 1, -9_223_372_036_854_775L, 9_223_372_036_854_775L};
        final Long[] nanos = {null, 0L, 1L, -1L, -1_000L, micro * 1_000, micro * 1_000 + 1, micro * 1_000 + 999, Long.MAX_VALUE, Long.MIN_VALUE + 1};
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pairs (t TIMESTAMP, n TIMESTAMP_NS)");
            final ObjList<Long> left = new ObjList<>();
            final ObjList<Long> right = new ObjList<>();
            try (TableWriter writer = getWriter("pairs")) {
                for (Long t : micros) {
                    for (Long n : nanos) {
                        final TableWriter.Row row = writer.newRow();
                        row.putTimestamp(0, t == null ? Numbers.LONG_NULL : t);
                        row.putTimestamp(1, n == null ? Numbers.LONG_NULL : n);
                        row.append();
                        left.add(t == null ? null : Long.valueOf(t * 1_000));
                        right.add(n);
                    }
                }
                writer.commit();
            }
            final NativeExpressionComparison x = new NativeExpressionComparison(sqlExecutionContext, "t, n", "pairs");
            final BiPredicate<Long, Long> isEqual = Objects::equals;
            // a NULL is neither less nor greater, and equals NULL
            final BiPredicate<Long, Long> isLess = (a, b) -> a != null && b != null && a < b;
            for (boolean isSwapped : new boolean[]{false, true}) {
                final String a = isSwapped ? "n" : "t";
                final String b = isSwapped ? "t" : "n";
                final ObjList<Long> as = isSwapped ? right : left;
                final ObjList<Long> bs = isSwapped ? left : right;
                final BiPredicate<Long, Long> isWithin = (key, end) -> key != null && end != null && Math.min(end, 0) <= key && key <= Math.max(end, 0);
                assertPairs(x, a + " = " + b, as, bs, isEqual);
                assertPairs(x, a + " != " + b, as, bs, isEqual.negate());
                assertPairs(x, a + " < " + b, as, bs, isLess);
                assertPairs(x, a + " > " + b, as, bs, (p, q) -> isLess.test(q, p));
                assertPairs(x, a + " <= " + b, as, bs, (p, q) -> isLess.test(p, q) || isEqual.test(p, q));
                assertPairs(x, a + " >= " + b, as, bs, (p, q) -> isLess.test(q, p) || isEqual.test(p, q));
                assertPairs(x, a + " BETWEEN " + b + " AND 0::TIMESTAMP", as, bs, isWithin);
                assertPairs(x, a + " BETWEEN 0::TIMESTAMP_NS AND " + b, as, bs, isWithin);
                assertPairs(x, a + " NOT BETWEEN " + b + " AND 0::TIMESTAMP", as, bs, isWithin.negate());
                assertPairs(x, a + " IN (" + b + ", NULL)", as, bs, (p, q) -> p == null || p.equals(q));
                assertPairs(x, a + " NOT IN (" + b + ")", as, bs, isEqual.negate());
                assertPairs(x, "greatest(" + a + ", " + b + ") = " + a, as, bs, (p, q) -> p == null ? q == null : q == null || p >= q);
                assertPairs(x, "least(" + a + ", " + b + ") = " + a, as, bs, (p, q) -> p == null ? q == null : q == null || p <= q);
                assertPairs(x, "coalesce(" + a + ", " + b + ") = " + b, as, bs, (p, q) -> p == null || p.equals(q));
            }
            for (Long key : new Long[]{0L, micro * 1_000, micro * 1_000 + 1}) {
                final BiPredicate<Long, Long> isKey = (value, ignore) -> key.equals(value);
                assertPairs(x, "CASE t WHEN " + key + "::TIMESTAMP_NS THEN true ELSE false END", left, right, isKey);
                assertPairs(x, "CASE n WHEN " + key / 1_000 + "::TIMESTAMP THEN true ELSE false END", right, left, (value, ignore) -> value != null && value == key / 1_000 * 1_000);
            }
            // NULLIF has no overload for instants: it compares the LONGs, each in its own unit
            x.compare("nullif(t, n), nullif(n, t)");
            // a value the other precision holds none of fails where it is compared, and nowhere else
            execute("CREATE TABLE late (t TIMESTAMP, n TIMESTAMP_NS)");
            execute("INSERT INTO late VALUES ('2300-01-01', 0), (0, 0), ('2300-01-01', NULL)");
            final NativeExpressionComparison late = new NativeExpressionComparison(sqlExecutionContext, "t, n", "late");
            for (String comparison : new String[]{"t = n", "n = t", "t < n", "n >= t", "t BETWEEN n AND n", "n BETWEEN t AND t", "t IN (n)", "n IN (t)", "greatest(t, n)",
                    "CASE WHEN t < '2262' THEN t = n END"}) {
                late.compare(comparison);
            }
        });
    }

    @Test
    public void testParts() throws Exception {
        final ObjList<String> projections = new ObjList<>();
        for (String column : new String[]{"t", "n", "d", "'2024-12-30T10:11:12.123456789Z'::TIMESTAMP_NS"}) {
            projections.add(call(column, "year", "month", "day", "hour", "minute", "second"));
            projections.add(call(column, "millis", "micros", "nanos", "week_of_year", "days_in_month"));
            projections.add(call(column, "day_of_week", "day_of_week_sunday_first", "is_leap_year"));
            for (String parts : new String[]{"century, day, decade, dow, doy, epoch, hour", "isodow, isoyear, microseconds, millennium, milliseconds, minute",
                    "month, quarter, second, week, year"}) {
                final StringSink sink = new StringSink();
                for (String part : parts.split(", ")) {
                    sink.put(sink.isEmpty() ? "" : ", ").put("extract(").put(part).put(" FROM ").put(column).put(')');
                }
                projections.add(sink.toString());
            }
        }
        compareAll(projections);
    }

    /**
     * A symbol equals an instant that its text spells in the type of the instant, and no other.
     */
    @Test
    public void testSymbols() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE k (y SYMBOL, t TIMESTAMP, n TIMESTAMP_NS, d DATE)");
            execute("""
                    INSERT INTO k VALUES
                    ('2024-02-29', '2024-02-29', '2024-02-29', '2024-02-29'),
                    ('2024-02-29T10:11:12.123456789Z', '2024-02-29T10:11:12.123456Z', '2024-02-29T10:11:12.123456789Z', '2024-02-29T10:11:12.123Z'),
                    ('2024-02-29T10:11:12.123Z', '2024-02-29T10:11:12.123Z', '2024-02-29T10:11:12.123Z', '2024-02-29T10:11:12.123Z'),
                    ('5', 5, 5, 5),
                    (NULL, NULL, NULL, NULL),
                    (NULL, 0, 0, 0),
                    ('0', NULL, NULL, NULL)
                    """);
            final NativeExpressionComparison x = new NativeExpressionComparison(sqlExecutionContext, "y, t, n, d", "k");
            for (String[] type : new String[][]{
                    {"t", "true", "false", "true", "true", "true", "false", "false"},
                    {"n", "true", "true", "true", "true", "true", "false", "false"},
                    {"d", "true", "false", "true", "true", "true", "false", "false"},
            }) {
                final String[] equal = Arrays.copyOfRange(type, 1, type.length);
                final String[] unequal = new String[equal.length];
                for (int i = 0; i < unequal.length; i++) {
                    unequal[i] = "true".equals(equal[i]) ? "false" : "true";
                }
                x.assertValues("y = " + type[0], equal);
                x.assertValues(type[0] + " = y", equal);
                x.assertValues("y != " + type[0], unequal);
                x.assertValues(type[0] + " != y", unequal);
            }
            x.assertValues("y = NULL::TIMESTAMP", "false", "false", "false", "false", "true", "true", "false");
            x.assertValues("y = '2024-02-29'::TIMESTAMP", "true", "false", "false", "false", "false", "false", "false");
            x.assertValues("NULL::SYMBOL = t", "false", "false", "false", "false", "true", "false", "true");
            x.assertValues("CASE WHEN y = t THEN 1 WHEN y = n THEN 2 ELSE 3 END", "1", "2", "1", "1", "1", "3", "3");
            // a text that spells no instant fails its row
            execute("INSERT INTO k VALUES ('no time', 0, 0, 0), ('', NULL, NULL, NULL)");
            for (String type : new String[]{"t", "n", "d"}) {
                x.compare("y = " + type);
                x.compare(type + " != y");
                x.compare("CASE WHEN y != 'no time' AND y != '' THEN y = " + type + " END");
            }
        });
    }

    @Test
    public void testText() throws Exception {
        final ObjList<String> projections = new ObjList<>();
        for (String type : new String[]{"TIMESTAMP", "TIMESTAMP_NS", "DATE"}) {
            projections.add("s::" + type);
            projections.add("v::" + type);
            projections.add("p::" + type + ", z::" + type + ", NULL::STRING::" + type);
        }
        for (String type : new String[]{"STRING", "VARCHAR"}) {
            projections.add("t::" + type);
            projections.add("n::" + type);
            projections.add("d::" + type);
            projections.add("'2024-02-29T10:11:12.123456789Z'::TIMESTAMP_NS::" + type + ", NULL::TIMESTAMP::" + type + ", s::TIMESTAMP_NS::" + type);
        }
        // operations that read text as a timestamp
        for (String text : new String[]{"s", "v", "p", "z"}) {
            projections.add("year(" + text + ")");
            projections.add("dateadd('d', 1, " + text + ")");
            projections.add("to_timezone(" + text + ", 'Europe/Berlin')");
            projections.add("date_trunc('month', " + text + ")");
        }
        compareAll(projections);
    }

    /**
     * The text of an IN that changes from row to row, against {@link IntervalUtils}: tick expressions of every form and
     * of a random one, with keys at and around the ends of the ranges they spell.
     */
    @Test
    public void testTickExpressions() throws Exception {
        setCurrentMicros(1_709_201_472_123_456L);
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final ObjList<String> texts = new ObjList<>(TICKS);
            for (int i = 0; i < 1_000; i++) {
                texts.add(tickExpression(rnd));
            }
            compareTicks(rnd, texts);
        });
    }

    /**
     * The exchanges that a tick expression names, of a service that knows two.
     */
    @Test
    public void testTickCalendars() throws Exception {
        setCurrentMicros(1_737_727_872_123_456L);
        final FactoryProvider previousFactoryProvider = factoryProvider;
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> TestTickCalendarService.INSTANCE;
            }
        };
        try {
            assertMemoryLeak(() -> {
                final Rnd rnd = TestUtils.generateRandom(LOG);
                final ObjList<String> texts = new ObjList<>(CALENDAR_TICKS);
                while (texts.size() < 500) {
                    final String text = tickExpression(rnd);
                    if (text.indexOf('#') > 0) {
                        texts.add(text.replace("2024", "2025"));
                    }
                }
                compareTicks(rnd, texts);
            });
        } finally {
            factoryProvider = previousFactoryProvider;
        }
    }

    @Test
    public void testTruncation() throws Exception {
        final ObjList<String> projections = new ObjList<>();
        for (String column : new String[]{"t", "n"}) {
            for (String units : new String[]{"nanosecond, microsecond, milliseconds, second, minutes, hour", "day, week, months, quarter, years",
                    "decade, century, centuries, millennium"}) {
                final StringSink sink = new StringSink();
                for (String unit : units.split(", ")) {
                    sink.put(sink.isEmpty() ? "" : ", ").put("date_trunc('").put(unit).put("', ").put(column).put(')');
                }
                projections.add(sink.toString());
            }
            for (String units : new String[]{"nUTsm", "hdwMy"}) {
                final StringSink floor = new StringSink();
                final StringSink ceil = new StringSink();
                final StringSink strides = new StringSink();
                final StringSink from = new StringSink();
                for (int i = 0; i < units.length(); i++) {
                    final char unit = units.charAt(i);
                    final String separator = i > 0 ? ", " : "";
                    floor.put(separator).put("timestamp_floor('").put(unit).put("', ").put(column).put(')');
                    ceil.put(separator).put("timestamp_ceil('").put(unit).put("', ").put(column).put(')');
                    strides.put(separator).put("timestamp_floor('7").put(unit).put("', ").put(column).put("), timestamp_floor('1300").put(unit)
                            .put("', ").put(column).put(')');
                    for (String origin : new String[]{"NULL", "'2024-01-31T10:00:00.5Z'::TIMESTAMP", "'1604-02-29T23:59:59.999999Z'::TIMESTAMP"}) {
                        if ("n".equals(column) && origin.contains("1604")) {
                            origin = "'1804-02-29T23:59:59.999999999Z'::TIMESTAMP_NS";
                        }
                        from.put(from.isEmpty() ? "" : ", ").put("timestamp_floor('").put(5).put(unit).put("', ").put(column).put(", ").put(origin).put(')');
                    }
                }
                projections.add(floor.toString());
                projections.add(ceil.toString());
                projections.add(strides.toString());
                projections.add(from.toString());
            }
            projections.add("timestamp_floor('1M', " + column + ", '2024-01-31T10:00:00.5Z'::TIMESTAMP), timestamp_floor('1y', " + column
                    + ", '2024-02-29T10:00:00.5Z'::TIMESTAMP), timestamp_floor('1n', " + column + ", '2024-02-29T10:00:00.5Z'::TIMESTAMP)");
        }
        projections.add("date_trunc('day', d), date_trunc('month', d), date_trunc('nanosecond', d), timestamp_floor('3h', d), timestamp_ceil('M', d)");
        compareAll(projections);
    }

    @Test
    public void testZones() throws Exception {
        final ObjList<String> projections = new ObjList<>();
        for (String column : new String[]{"t", "n"}) {
            projections.add("to_timezone(" + column + ", z), to_utc(" + column + ", z), to_timezone(" + column + ", y), to_utc(" + column + ", y)");
            projections.add("dateadd('d', 1, CASE WHEN z NOT IN ('', 'no zone', '+99:99', '-7') THEN " + column + " END, z)");
            projections.add("dateadd('h', i, " + column + ", z)");
            projections.add("dateadd(c, 1, " + column + ", z)");
            projections.add("dateadd(c, i, " + column + ", 'Europe/Berlin')");
            projections.add("dateadd('M', i, " + column + ", 'Europe/Berlin')");
            for (String zone : ZONES) {
                if (zone == null || zone.isEmpty() || "no zone".equals(zone) || "+99:99".equals(zone) || "-7".equals(zone)) {
                    continue;
                }
                final String name = "'" + zone + "'";
                projections.add("to_timezone(" + column + ", " + name + "), to_utc(" + column + ", " + name + ")");
                projections.add("dateadd('d', 1, " + column + ", " + name + "), dateadd('M', -1, " + column + ", " + name + "), dateadd('s', 1801, "
                        + column + ", " + name + ")");
                for (String unit : new String[]{"1h", "15m", "7s", "1d", "3d", "1w", "1M", "5y"}) {
                    projections.add("timestamp_floor('" + unit + "', " + column + ", NULL, '00:00', " + name + "), timestamp_floor_utc('" + unit
                            + "', " + column + ", NULL, '00:00', " + name + "), timestamp_floor('" + unit + "', " + column
                            + ", '2020-01-31T01:30:00Z'::TIMESTAMP, '-05:30', " + name + "), timestamp_floor_utc('" + unit + "', " + column
                            + ", '2020-01-31T01:30:00Z'::TIMESTAMP, '+01:00', " + name + ")");
                }
            }
            projections.add("timestamp_floor('5m', " + column + ", NULL, NULL, NULL), timestamp_floor('5m', " + column + ", NULL, '00:07', NULL)");
        }
        projections.add("to_timezone(d, 'Europe/Berlin'), to_utc(d, z), to_timezone('2024-06-01T00:00:00Z'::TIMESTAMP, z)");
        compareAll(projections);
    }

    /**
     * Every zone, around the changes of its offset and in years that only its rules know.
     */
    @Test
    public void testZoneTransitions() throws Exception {
        assertMemoryLeak(() -> {
            createEmptyTable();
            final Rnd rnd = TestUtils.generateRandom(LOG);
            try (TableWriter writer = getWriter("t")) {
                for (String name : new TreeSet<>(ZoneId.getAvailableZoneIds())) {
                    final ZoneRules rules = ZoneId.of(name).getRules();
                    final ObjList<ZoneOffsetTransition> transitions = new ObjList<>();
                    for (ZoneOffsetTransition transition : rules.getTransitions()) {
                        transitions.add(transition);
                    }
                    for (int year : new int[]{2030, 2038, 2100, 2261, 2400, 9999}) {
                        for (ZoneOffsetTransitionRule rule : rules.getTransitionRules()) {
                            transitions.add(rule.createTransition(year));
                        }
                    }
                    for (int i = 0, n = Math.max(transitions.size(), 1); i < n && i < 60; i++) {
                        long second = rnd.nextLong(8_000_000_000L) - 4_000_000_000L;
                        if (transitions.size() > 0) {
                            final ZoneOffsetTransition transition = transitions.getQuick(n > 60 ? rnd.nextInt(n) : i);
                            // the instant of the change, or a local time at an end of the gap or the overlap
                            second = transition.toEpochSecond() + switch (rnd.nextInt(4)) {
                                case 0 -> transition.getOffsetBefore().getTotalSeconds();
                                case 1 -> transition.getOffsetAfter().getTotalSeconds();
                                default -> 0;
                            };
                        }
                        final long micros = second * 1_000_000 + rnd.nextInt(3) - 1;
                        final TableWriter.Row row = writer.newRow();
                        row.putTimestamp(0, micros);
                        // beyond the range of the nanoseconds a time of the same zone within it
                        row.putTimestamp(2, (Math.abs(second) < 9_000_000_000L ? micros : rnd.nextLong(9_000_000_000_000_000L)) * 1_000 + rnd.nextInt(3));
                        row.putStr(9, name);
                        row.putVarchar(10, new Utf8String(name));
                        row.append();
                    }
                }
                writer.commit();
            }
            compare("to_timezone(t, z), to_utc(t, z), to_timezone(n, y), to_utc(n, y)");
            compare("dateadd('h', 1, t, z), dateadd('d', 1, n, z), dateadd('M', -1, t, z)");
        });
    }

    /**
     * Checks that {@code expression} is what {@code predicate} tells of the values of each row.
     */
    private static void assertPairs(NativeExpressionComparison x, String expression, ObjList<Long> left, ObjList<Long> right, BiPredicate<Long, Long> predicate) throws Exception {
        final String[] expected = new String[left.size()];
        for (int i = 0; i < expected.length; i++) {
            expected[i] = Boolean.toString(predicate.test(left.getQuick(i), right.getQuick(i)));
        }
        x.assertValues(expression, expected);
    }

    private static String call(String argument, String... functions) {
        final StringSink sink = new StringSink();
        for (String function : functions) {
            sink.put(sink.isEmpty() ? "" : ", ").put(function).put('(').put(argument).put(')');
        }
        return sink.toString();
    }

    /**
     * Compares the engine with the batch engine's kernels on {@code SELECT <projection> FROM t}.
     */
    private static void compare(String projection) throws Exception {
        comparison().compare(projection);
    }

    private static void compareAll(ObjList<String> projections) throws Exception {
        final String[] array = new String[projections.size()];
        for (int i = 0; i < array.length; i++) {
            array[i] = projections.getQuick(i);
        }
        compareAll(array);
    }

    /**
     * Compares every projection, and reports each that differs.
     */
    private static void compareAll(String... projections) throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final StringSink failures = new StringSink();
            int count = 0;
            for (String projection : projections) {
                try {
                    compare(projection);
                } catch (AssertionError e) {
                    count++;
                    failures.put('\n').put(e.getMessage()).put(e.getCause() == null ? "" : ": " + e.getCause().getMessage());
                }
            }
            if (count > 0) {
                Assert.fail(count + " of " + projections.length + " projections differ" + failures);
            }
        });
    }

    private static NativeExpressionComparison comparison() {
        return new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "t").withLazyBounds();
    }

    private static void createEmptyTable() throws Exception {
        execute("CREATE TABLE t (t TIMESTAMP, o TIMESTAMP, n TIMESTAMP_NS, m TIMESTAMP_NS, d DATE, e DATE, l LONG, i INT, c CHAR, z STRING, y VARCHAR, p STRING, s STRING, v VARCHAR)");
    }

    private static void createTable() throws Exception {
        createEmptyTable();
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final LongList micros = instants(rnd, 1);
        final LongList nanos = instants(rnd, 1_000);
        final LongList dates = new LongList();
        for (int i = 0, n = micros.size(); i < n; i++) {
            final long value = micros.getQuick(i);
            // dates beyond the range of the timestamps too
            dates.add(value == Numbers.LONG_NULL || i % 5 == 0 ? value : Math.floorDiv(value, 1_000L));
        }
        final int[] ints = {Numbers.INT_NULL, Numbers.INT_NULL + 1, -100_000, -1_201, -13, -12, -1, 0, 1, 2, 11, 12, 25, 999, 1_000, 4_801, 2_000_000, Integer.MAX_VALUE - 11};
        final int count = Math.max(micros.size(), nanos.size());
        try (TableWriter writer = getWriter("t")) {
            for (int i = 0; i < 3 * count; i++) {
                final TableWriter.Row row = writer.newRow();
                putTime(row, 0, micros, i);
                putTime(row, 1, micros, i / count == 0 ? i + 1 : i * 31 + 7);
                putTime(row, 2, nanos, i);
                putTime(row, 3, nanos, i / count == 0 ? i + 1 : i * 31 + 7);
                row.putDate(4, dates.getQuick(i % dates.size()));
                row.putDate(5, dates.getQuick((i * 37 + 11) % dates.size()));
                row.putLong(6, micros.getQuick((i * 41 + 3) % micros.size()));
                row.putInt(7, ints[i * 7 % ints.length]);
                row.putChar(8, UNITS.charAt(i % UNITS.length()));
                row.putStr(9, ZONES[i % ZONES.length]);
                final String zone = ZONES[i / 3 % ZONES.length];
                row.putVarchar(10, zone == null ? null : new Utf8String(zone));
                row.putStr(11, i % 3 == 0 ? null : Integer.toString(ints[i % ints.length]));
                final String text = time(rnd, i, micros.getQuick(i % micros.size()), nanos.getQuick(i % nanos.size()), dates.getQuick(i % dates.size()));
                row.putStr(12, text);
                final String other = i % 4 == 0 ? text : TIMES[(i * 13 + 5) % TIMES.length];
                row.putVarchar(13, other == null ? null : new Utf8String(other));
                row.append();
            }
            writer.commit();
        }
    }

    /**
     * Compares each text of {@code texts} as the element of an IN.
     */
    private static void compareTicks(Rnd rnd, ObjList<String> texts) throws Exception {
        createEmptyTable();
        final String[] keys = {"t", "n", "d"};
        final int[] types = {ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO, ColumnType.DATE};
        final ObjList<ObjList<String>> expected = new ObjList<>();
        for (int i = 0; i < keys.length; i++) {
            expected.add(new ObjList<>());
        }
        final LongList[] ranges = {new LongList(), new LongList(), new LongList()};
        final StringSink sink = new StringSink();
        try (TableWriter writer = getWriter("t")) {
            for (int i = 0, n = texts.size(); i < n; i++) {
                final String text = texts.getQuick(i);
                final String[] errors = new String[keys.length];
                for (int j = 0; j < keys.length; j++) {
                    errors[j] = parseTicks(types[j], text, ranges[j], sink);
                }
                for (int probe = 0; probe < TICK_PROBES; probe++) {
                    final TableWriter.Row row = writer.newRow();
                    for (int j = 0; j < keys.length; j++) {
                        final long key = tickKey(rnd, probe, types[j], ranges[j]);
                        // both kinds of columns store 64 bits
                        row.putTimestamp(j == 2 ? 4 : j * 2, key);
                        final long instant = key != Numbers.LONG_NULL && types[j] == ColumnType.DATE ? key * 1_000 : key;
                        expected.getQuick(j).add(errors[j] != null ? errors[j] : IntervalUtils.isInIntervals(ranges[j], instant) ? "true" : "false");
                    }
                    row.putStr(12, text);
                    row.putVarchar(13, new Utf8String(text));
                    row.append();
                }
            }
            writer.commit();
        }
        final StringSink failures = new StringSink();
        for (int i = 0; i < keys.length; i++) {
            final ObjList<ObjList<String>> values = new ObjList<>();
            values.add(expected.getQuick(i));
            for (String text : new String[]{"s", "v"}) {
                try {
                    comparison().compare(keys[i] + " IN " + text, values);
                } catch (AssertionError e) {
                    putTickFailure(failures, e.getMessage(), texts);
                }
                try {
                    // the text of an element, not of an interval
                    compare(keys[i] + " IN (" + text + ", NULL)");
                } catch (AssertionError e) {
                    putTickFailure(failures, e.getMessage(), texts);
                }
            }
        }
        Assert.assertEquals("", failures.toString());
    }

    /**
     * The instants of {@code micros} instants a microsecond: NULL, the ends of the range, the starts of days, months and
     * years and those around them, and random ones.
     */
    private static LongList instants(Rnd rnd, int unit) {
        final LongList result = new LongList();
        result.add(Numbers.LONG_NULL);
        for (int i = 1; i < 4; i++) {
            result.add(Numbers.LONG_NULL + i);
            result.add(Long.MAX_VALUE + 1 - i);
        }
        final LongList around = new LongList();
        for (long day : new long[]{
                // 1970, 1972, the leap days and new years of 2000, 2024 and 1900, 0001, 0000, -0001, 1677 and 2262
                0, 1, -1, 3, 4, 365, 789, 790, 10_956, 10_957, 11_015, 11_016, 11_017, 19_782, 19_783, 19_787, -25_567, -25_509, -25_508,
                -719_162, -719_163, -719_468, -719_527, -719_528, -720_000, -106_752, -106_751, 106_751, 106_752, -135_140, 93_350, 2_932_896, 2_932_897
        }) {
            around.add(day * DAY);
        }
        // the changes of the offsets of zones, in seconds
        for (long second : new long[]{
                1_711_846_800, 1_729_990_800, 1_710_054_000, 1_730_613_600, 1_712_415_600, 1_728_142_200, 1_325_239_200, 4_110_321_600L, 4_131_201_600L,
                -1_633_273_200, -2_717_650_800L, 954_032_400, 1_300_000_000
        }) {
            around.add(second * 1_000_000);
        }
        for (long scale = 1; scale < DAY * 366; scale *= 10) {
            around.add(scale);
            around.add(-scale);
        }
        for (int i = 0, n = around.size(); i < n; i++) {
            final long value = around.getQuick(i);
            if (Math.abs(value) > Long.MAX_VALUE / unit) {
                continue;
            }
            for (long distance : new long[]{0, 1, -1, 1_800_000_000L * unit, 3_600_000_000L * unit}) {
                result.add(value * unit + distance);
            }
        }
        // near the ends of the range, and in the years 1700 to 2200
        for (int i = 0; i < 100; i++) {
            result.add(Numbers.LONG_NULL + 1 + rnd.nextLong(DAY * unit * 800));
            result.add(Long.MAX_VALUE - rnd.nextLong(DAY * unit * 800));
            result.add(rnd.nextLong());
            result.add((rnd.nextLong(DAY * 365 * 500) - DAY * 365 * 270) * unit + rnd.nextInt(unit));
        }
        return result;
    }

    /**
     * The ranges that {@code text} spells for a key of {@code type}, or the error that ends the query; none for text that
     * spells no range.
     */
    private static String parseTicks(int type, String text, LongList out, StringSink sink) {
        out.clear();
        try {
            if (text.indexOf('$') < 0) {
                IntervalSearch.parseIntervals(type, configuration, text, 0, new ComparedInstant(), out, sink);
            } else {
                // the batch engine's kernel gives date variables the time it reads the row at
                final int timestampType = ColumnType.getImplicitTimestampType(type);
                IntervalUtils.parseTickExpr(ColumnType.getTimestampDriver(timestampType), configuration, text, 0, text.length(), 0, out, sink,
                        sqlExecutionContext.getNow(timestampType), type);
            }
        } catch (ImplicitCastException e) {
            out.clear();
            return NativeExpressionComparison.message(e);
        } catch (SqlException e) {
            out.clear();
        }
        return null;
    }

    private static String pick(Rnd rnd, String... values) {
        return values[rnd.nextInt(values.length)];
    }

    private static void putTickFailure(StringSink failures, String message, ObjList<String> texts) {
        failures.put('\n').put(message);
        final Matcher row = Pattern.compile("row (\\d+)").matcher(message);
        if (row.find()) {
            failures.put(" of ").put(texts.getQuick(Integer.parseInt(row.group(1)) / TICK_PROBES));
        }
    }

    private static void putTime(TableWriter.Row row, int column, LongList values, int i) {
        row.putTimestamp(column, values.getQuick(i % values.size()));
    }

    /**
     * A tick expression of random parts, and at times with a character that does not belong there.
     */
    private static String tickExpression(Rnd rnd) {
        while (true) {
            final StringSink sink = new StringSink();
            if (rnd.nextInt(3) == 0) {
                sink.put(pick(rnd, "[", "[", "[", " [ "));
                for (int i = 0, n = 1 + rnd.nextInt(4); i < n; i++) {
                    sink.put(i > 0 ? pick(rnd, ",", ",", ", ", " ,") : "").put(tickDate(rnd)).put(rnd.nextInt(4) == 0 ? tickTime(rnd) : "")
                            .put(rnd.nextInt(4) == 0 ? tickZone(rnd) : "").put(rnd.nextInt(5) == 0 ? tickFilter(rnd) : "");
                }
                sink.put(']');
            } else {
                sink.put(tickDate(rnd));
            }
            sink.put(rnd.nextInt(2) == 0 ? tickTime(rnd) : "").put(rnd.nextInt(3) == 0 ? tickZone(rnd) : "").put(rnd.nextInt(3) == 0 ? tickFilter(rnd) : "");
            sink.put(rnd.nextInt(3) == 0 ? pick(rnd, ";1h", ";1h30m", ";-2d", ";1h;1d;3", ";2h;-1d;4", ";1M", ";1d;1M;3", ";30m;-1M;2", ";1y;1y;2", ";90s;1h;25", ";0h", ";1h;1x;2",
                    ";1h;1d", ";5T", ";1_0u", ";1h;1d;0", ";25h;1d;3", ";3n", ";1d;-1y;2", ";1h;", ";;") : "");
            if (rnd.nextInt(4) == 0) {
                final int at = rnd.nextInt(sink.length());
                final String text = sink.toString();
                sink.clear(at);
                switch (rnd.nextInt(3)) {
                    case 0 -> sink.put(text, at + 1, text.length());
                    case 1 -> sink.put(text.charAt(rnd.nextInt(text.length()))).put(text, at, text.length());
                    default -> sink.put("[]T@;#,.-: $1".charAt(rnd.nextInt(13))).put(text, at + 1, text.length());
                }
            }
            final String text = sink.toString();
            // a change to a number can make a list that takes Java hours to expand
            long size = 1;
            final Matcher ranges = Pattern.compile("(\\d+)\\s*\\.\\.\\s*(\\d+)").matcher(text);
            while (ranges.find()) {
                size *= Math.max(1, Long.parseLong(ranges.group(2)) - Long.parseLong(ranges.group(1)));
            }
            if (size < 2_000) {
                return text;
            }
        }
    }

    private static String tickDate(Rnd rnd) {
        if (rnd.nextInt(6) == 0) {
            return pick(rnd, "$today", "$yesterday", "$TOMORROW", "$now", "$now - 90m", "$today + 3bd", "$today-2bd", "$today + 1M", "$today..$today+4d", "$today - 3d .. $tomorrow",
                    "$today..$today + 5bd", "$now-1h..$now", "$now..$today+3d", "$now - 26h..$now", "$tomorrow..$today", "$today+1D", "$now+5u", "$now + 7n", "$week", "$today + 3");
        }
        final String year = pick(rnd, "2024", "2024", "2024", "2023", "[2023,2024]", "[2023..2025]", "[2024]", "1970", "1677", "2262", "0001", "-0001", "[ 2024 , 2022 ]", "20240229");
        return year + switch (rnd.nextInt(9)) {
            case 0 -> "";
            case 1 -> pick(rnd, "-W01", "-W[01..03]", "-W[51..53]", "-W[9]", "-W54");
            case 2 -> pick(rnd, "-W01-1", "-W09-[1..7]", "-W[01,53]-[2,4]", "-W10-[6..8]");
            case 3, 4 -> pick(rnd, "-02", "-[01,02]", "-[01..12]", "-2", "-13", "-[3,1]", "-[02]");
            default ->
                    pick(rnd, "-02", "-02", "-[01,02]", "-[1..3]", "-12") + pick(rnd, "-29", "-29", "-[01..05]", "-[28..31]", "-[5,1,3]", "-[1 .. 4, 7]", "-1", "-30", "-[27..29]", "-[29]");
        };
    }

    private static String tickFilter(Rnd rnd) {
        return pick(rnd, "#workday", "#wd", "#Weekend", "#Mon", "#Tue,Thu", "#sunday,sat", "#XNYS", "#XHKG", "#xnys", "#none", "#", "#Mon,");
    }

    /**
     * A key of {@code type} at or next to an end of one of the {@code ranges}, or within the years of the texts, for probe
     * {@code probe} of a text.
     */
    private static long tickKey(Rnd rnd, int probe, int type, LongList ranges) {
        final long unit = type == ColumnType.TIMESTAMP_NANO ? 1_000 : 1;
        if (probe == 0) {
            return rnd.nextInt(8) == 0 ? Numbers.LONG_NULL : sqlExecutionContext.getNow(ColumnType.getImplicitTimestampType(type)) / (type == ColumnType.DATE ? 1_000 : 1);
        }
        if (probe > 9 || ranges.size() == 0) {
            final long day = 1_640_995_200_000_000L + rnd.nextInt(4 * 366) * DAY;
            final long micros = day + pickLong(rnd, 0, -1, 1, 36_672_000_000L, 34_200_000_000L, rnd.nextLong(DAY));
            return type == ColumnType.DATE ? Math.floorDiv(micros, 1_000) : micros * unit;
        }
        // the first and the last range, and others
        final int size = ranges.size() / 2;
        final int range = probe < 3 ? 0 : probe < 5 ? size - 1 : rnd.nextInt(size);
        final long end = ranges.getQuick(range * 2 + (probe & 1));
        final long key = type == ColumnType.DATE ? Math.floorDiv(end, 1_000) : end;
        return key + rnd.nextInt(3) - 1;
    }

    private static String tickTime(Rnd rnd) {
        return pick(rnd, "T10", "T10:11", "T10:11:12", "T10:11:12.123456", "T10:11:12.1234567", "T10:11:12.123456789Z", "T[09,14]:30", "T10:[00,30]", "T10:[00..59]", "T[09:30]",
                "T[09:30,14:30]", "T[09:00@+02:00,14:30@Europe/Berlin]", "T[09:[00,30],12:00]", "T[10:15:30.5,9:00]", "T10:11:[10..12].[1,2]", "T09:30:00.[100,200]", "T[9..11]", "T[0930]",
                "T[02:30@America/New_York, 03:15]", "T[]", "T24:00", " 10:11", " [10,11]:15", "T00:00@Europe/Berlin");
    }

    private static String tickZone(Rnd rnd) {
        return pick(rnd, "@+02:00", "@-05:30", "@Europe/Berlin", "@America/New_York", "@UTC", "@nowhere", "@", "@Asia/Kolkata");
    }

    private static long pickLong(Rnd rnd, long... values) {
        return values[rnd.nextInt(values.length)];
    }

    /**
     * A text of row {@code row}: that of an instant of the row to some number of digits, or one of {@link #TIMES}.
     */
    private static String time(Rnd rnd, int row, long micros, long nanos, long millis) {
        final StringSink sink = new StringSink();
        switch (row % 5) {
            case 0 -> ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_MICRO).append(sink, micros);
            case 1 -> ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_NANO).append(sink, nanos);
            case 2 -> DateFormatUtils.appendDateTime(sink, millis);
            default -> {
                return TIMES[row % TIMES.length];
            }
        }
        final String text = sink.toString();
        // the Z, or some digits, and none of the parts of the time of some
        return switch (rnd.nextInt(4)) {
            case 0 -> text;
            case 1 -> text.substring(0, Math.max(0, text.length() - rnd.nextInt(5)));
            case 2 -> text.replace("Z", "001Z");
            default -> text.substring(0, Math.min(text.length(), 10));
        };
    }
}
